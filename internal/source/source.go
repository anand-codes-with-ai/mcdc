// Package source reads MongoDB change events in batches.
package source

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// HistoryLost is the server error code for a resume token that is no longer
// in the oplog (ChangeStreamHistoryLost, src/mongo/base/error_codes.yml).
const HistoryLost = 286

// Images resolves the images setting to "pre_post" or "update_lookup".
// "auto" picks pre_post only when every collection has
// changeStreamPreAndPostImages enabled, since one stream serves them all.
func Images(ctx context.Context, db *mongo.Database, collections []string, images string) (string, error) {
	if images != "auto" {
		return images, nil
	}
	specs, err := db.ListCollectionSpecifications(ctx, bson.D{{Key: "name", Value: bson.D{{Key: "$in", Value: collections}}}})
	if err != nil {
		return "", fmt.Errorf("list collections: %w", err)
	}
	enabled := 0
	for _, s := range specs {
		if on, ok := s.Options.Lookup("changeStreamPreAndPostImages", "enabled").BooleanOK(); ok && on {
			enabled++
		}
	}
	if enabled == len(collections) {
		return "pre_post", nil
	}
	return "update_lookup", nil
}

// SplitSupported reports whether the server has $changeStreamSplitLargeEvent
// (MongoDB 7.0+, and 6.0.9+ on the 6.0 line).
func SplitSupported(ctx context.Context, db *mongo.Database) (bool, error) {
	var info struct {
		Version []int32 `bson:"versionArray"`
	}
	if err := db.Client().Database("admin").RunCommand(ctx, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&info); err != nil {
		return false, fmt.Errorf("buildInfo: %w", err)
	}
	return splitSupported(info.Version), nil
}

func splitSupported(v []int32) bool {
	if len(v) < 3 {
		return false
	}
	return v[0] > 6 || (v[0] == 6 && v[1] == 0 && v[2] >= 9) || (v[0] == 6 && v[1] > 0)
}

// Start is where a stream starts: after Token, else at At, else now.
type Start struct {
	Token bson.Raw
	At    *bson.Timestamp
}

// Open starts one database-level change stream for the given collections,
// filtered to document changes plus invalidate. With split, events over
// 16 MB come in fragments, which Read joins back together.
func Open(ctx context.Context, db *mongo.Database, collections []string, images string, start Start, maxAwait time.Duration, split bool) (*mongo.ChangeStream, error) {
	// invalidate must pass the filter: if $match drops it, the server just
	// closes the cursor and the caller cannot tell why.
	pipeline := mongo.Pipeline{{{Key: "$match", Value: bson.D{{Key: "$or", Value: bson.A{
		bson.D{
			{Key: "ns.coll", Value: bson.D{{Key: "$in", Value: collections}}},
			{Key: "operationType", Value: bson.D{{Key: "$in", Value: bson.A{"insert", "update", "replace", "delete"}}}},
		},
		bson.D{{Key: "operationType", Value: "invalidate"}},
	}}}}}}
	if split {
		// Must be the last stage.
		pipeline = append(pipeline, bson.D{{Key: "$changeStreamSplitLargeEvent", Value: bson.D{}}})
	}
	opts := options.ChangeStream().SetMaxAwaitTime(maxAwait)
	switch images {
	case "pre_post":
		opts.SetFullDocument(options.WhenAvailable).SetFullDocumentBeforeChange(options.WhenAvailable)
	case "update_lookup":
		opts.SetFullDocument(options.UpdateLookup)
	default:
		return nil, fmt.Errorf("unknown images mode %q", images)
	}
	switch {
	case start.Token != nil:
		opts.SetStartAfter(start.Token)
	case start.At != nil:
		opts.SetStartAtOperationTime(start.At)
	}
	return db.Watch(ctx, pipeline, opts)
}

// Batch is a run of change events and the resume token that covers them all.
type Batch struct {
	Events []bson.Raw
	Token  bson.Raw // resume after this to continue past every event in Events
}

// Limits bound one batch. A batch ends at whichever limit it reaches first,
// or when the stream goes idle.
type Limits struct {
	Events int           // max events
	Bytes  int           // max total BSON bytes, bounds memory and transaction size
	Wait   time.Duration // max time since the first event
}

// Read collects one batch. An empty batch still carries the latest token (the
// server's post-batch resume token), which lets idle pipelines move their
// saved position forward.
//
// A batch never ends inside a split event: a fragment's token resumes at the
// next fragment, so saving it would lose the fragments before it. Fragments
// are joined into one event.
func Read(ctx context.Context, cs *mongo.ChangeStream, lim Limits) (Batch, error) {
	var b Batch
	var deadline time.Time
	var frags []bson.Raw
	size := 0
	for len(frags) > 0 || (len(b.Events) < lim.Events && size < lim.Bytes) {
		if !cs.TryNext(ctx) {
			if err := cs.Err(); err != nil {
				return Batch{}, err
			}
			if cs.ID() == 0 {
				// Closed by the server, e.g. right after an invalidate event.
				// Return what was read so the caller sees that event; the
				// next Read reports the close.
				if len(b.Events) > 0 && len(frags) == 0 {
					break
				}
				return Batch{}, errors.New("change stream closed by the server")
			}
			if len(frags) > 0 {
				if err := ctx.Err(); err != nil {
					return Batch{}, err
				}
				continue // the rest of the split event is on its way
			}
			break // idle: one empty getMore, which waited up to maxAwaitTime
		}
		ev := append(bson.Raw(nil), cs.Current...)
		if frag, of, ok := fragment(ev); ok {
			if frag != int32(len(frags)+1) {
				return Batch{}, fmt.Errorf("split change event: got fragment %d of %d after %d fragments", frag, of, len(frags))
			}
			frags = append(frags, ev)
			if frag < of {
				continue
			}
			var err error
			if ev, err = join(frags); err != nil {
				return Batch{}, err
			}
			frags = nil
		}
		b.Events = append(b.Events, ev)
		size += len(ev)
		if deadline.IsZero() {
			deadline = time.Now().Add(lim.Wait)
		} else if time.Now().After(deadline) {
			break
		}
	}
	b.Token = append(bson.Raw(nil), cs.ResumeToken()...)
	return b, nil
}

// fragment returns the splitEvent fields of a fragment of a split event.
func fragment(ev bson.Raw) (frag, of int32, ok bool) {
	se, err := ev.LookupErr("splitEvent")
	if err != nil {
		return 0, 0, false
	}
	frag, ok1 := se.Document().Lookup("fragment").Int32OK()
	of, ok2 := se.Document().Lookup("of").Int32OK()
	return frag, of, ok1 && ok2
}

// join rebuilds a split event from its fragments: the fields of all of them,
// without splitEvent, and the last fragment's _id, which resumes after the
// whole event. The result can exceed MongoDB's 16 MB document limit.
func join(frags []bson.Raw) (bson.Raw, error) {
	var d bson.D
	for i, f := range frags {
		elems, err := f.Elements()
		if err != nil {
			return nil, fmt.Errorf("split change event: %w", err)
		}
		for _, e := range elems {
			switch k := e.Key(); {
			case k == "splitEvent":
			case k == "_id":
				if i == 0 {
					d = append(d, bson.E{Key: k, Value: frags[len(frags)-1].Lookup("_id")})
				}
			default:
				d = append(d, bson.E{Key: k, Value: e.Value()})
			}
		}
	}
	return bson.Marshal(d)
}

// IsTooLarge reports whether err is BSONObjectTooLarge (10334): a change
// event over 16 MB that the server could not split.
func IsTooLarge(err error) bool {
	var se mongo.ServerError
	return errors.As(err, &se) && se.HasErrorCode(10334)
}

// IsSnapshotTooOld reports whether err means a point-in-time read is past
// MongoDB's snapshot history window (SnapshotTooOld 239, SnapshotUnavailable
// 246).
func IsSnapshotTooOld(err error) bool {
	var se mongo.ServerError
	return errors.As(err, &se) && (se.HasErrorCode(239) || se.HasErrorCode(246))
}

// After returns the timestamp right after t. A stream started at After(T)
// skips the write at T, which a snapshot at T already contains.
func After(t bson.Timestamp) bson.Timestamp {
	if t.I == ^uint32(0) {
		return bson.Timestamp{T: t.T + 1}
	}
	return bson.Timestamp{T: t.T, I: t.I + 1}
}

// IsHistoryLost reports whether err means the resume point fell off the oplog.
func IsHistoryLost(err error) bool {
	var se mongo.ServerError
	return errors.As(err, &se) && se.HasErrorCode(HistoryLost)
}
