package pipeline

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/anand-codes-with-ai/mcdc/internal/envelope"
	"github.com/anand-codes-with-ai/mcdc/internal/offsets"
	"github.com/anand-codes-with-ai/mcdc/internal/source"
)

var byID = bson.D{{Key: "_id", Value: 1}}

// snapshot copies every configured collection into Kafka as read events and
// returns the state to stream from: right after the snapshot time T.
//
// Reads use a MongoDB snapshot session at T, so the copy is the exact state
// at T and the stream continues with the first change after it: no overlap.
// If the snapshot outlives MongoDB's snapshot history window, reads continue
// without the session from the last _id. Then documents changed during the
// snapshot can show up as a read event and again as change events; the final
// state per _id is still right, because the stream replays every change
// after T.
//
// Each chunk of documents is committed with the snapshot's progress in one
// Kafka transaction, so a restart resumes the snapshot exactly where it was.
func (p *pipeline) snapshot(ctx context.Context, kc *kgo.Client, sn *offsets.Snapshot) (offsets.State, error) {
	var sess *mongo.Session
	endSession := func() {
		if sess != nil {
			sess.EndSession(context.WithoutCancel(ctx))
			sess = nil
		}
	}
	defer endSession()
	if sn.PointInTime {
		o := options.Session().SetSnapshot(true)
		if sn.ClusterTime != (bson.Timestamp{}) {
			o.SetSnapshotTime(sn.ClusterTime)
		}
		var err error
		if sess, err = p.db.Client().StartSession(o); err != nil {
			return offsets.State{}, err
		}
	}
	readCtx := func() context.Context {
		if sess != nil {
			return mongo.NewSessionContext(ctx, sess)
		}
		return ctx
	}

	p.log.Info("snapshot", "resuming", sn.ClusterTime != (bson.Timestamp{}), "point_in_time", sn.PointInTime,
		"done", sn.Done, "collection", sn.Collection)
	for _, coll := range p.cfg.Mongo.Collections {
		if slices.Contains(sn.Done, coll) {
			continue
		}
		if sn.Collection != coll {
			sn.Collection, sn.LastID = coll, nil
		}
		started, count := time.Now(), 0
		for {
			docs, done, err := p.readChunk(readCtx(), coll, sn.LastID)
			if err != nil && sn.PointInTime && source.IsSnapshotTooOld(err) {
				p.log.Warn("snapshot outlived MongoDB's snapshot history window (minSnapshotHistoryWindowInSeconds): "+
					"continuing without point-in-time reads; documents changed during the snapshot may appear in "+
					"both read and change events, and the final state per _id stays correct", "err", err)
				sn.PointInTime = false
				endSession()
				continue
			}
			if err != nil {
				return offsets.State{}, err
			}
			if sess != nil && sn.ClusterTime == (bson.Timestamp{}) {
				sn.ClusterTime = sess.SnapshotTime()
			}

			next := offsets.State{Snapshot: sn}
			if done {
				sn.Done, sn.Collection, sn.LastID = append(sn.Done, coll), "", nil
				if len(sn.Done) == len(p.cfg.Mongo.Collections) {
					next = offsets.State{StartAt: new(source.After(sn.ClusterTime))}
				}
			} else {
				if sn.LastID, err = bson.Marshal(bson.D{{Key: "_id", Value: docs[len(docs)-1].Lookup("_id")}}); err != nil {
					return offsets.State{}, err
				}
			}
			recs, err := p.readRecords(coll, docs, next)
			if err != nil {
				return offsets.State{}, err
			}
			cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
			err = p.commit(cctx, kc, recs)
			cancel()
			if err != nil {
				return offsets.State{}, err
			}
			count += len(docs)
			if done {
				p.log.Info("snapshot collection done", "collection", coll, "documents", count,
					"seconds", int(time.Since(started).Seconds()), "point_in_time", sn.PointInTime)
				break
			}
			if ctx.Err() != nil {
				return offsets.State{}, ctx.Err()
			}
		}
	}
	if sn.ClusterTime == (bson.Timestamp{}) {
		// Every collection was already done, or the window ran out before
		// the first read: no T to hand over from.
		return offsets.State{}, fmt.Errorf("snapshot has no cluster time")
	}
	p.log.Info("snapshot done", "cluster_time", sn.ClusterTime, "point_in_time", sn.PointInTime)
	return offsets.State{StartAt: new(source.After(sn.ClusterTime))}, nil
}

// readChunk reads up to one batch of documents of coll in _id order, after
// last ({"_id": v}) if set. It uses hint+min rather than {_id: {$gt: v}}
// because $gt only matches _ids of the same BSON type. done reports that the
// collection has no more documents.
func (p *pipeline) readChunk(ctx context.Context, coll string, last bson.Raw) (docs []bson.Raw, done bool, err error) {
	opts := options.Find().SetSort(byID).SetHint(byID).SetBatchSize(batchMaxEvents + 1)
	var lastID bson.RawValue
	if last != nil {
		opts.SetMin(last) // inclusive: the first document may be last itself
		lastID = last.Lookup("_id")
	}
	cur, err := p.db.Collection(coll).Find(ctx, bson.D{}, opts)
	if err != nil {
		return nil, false, err
	}
	defer cur.Close(context.WithoutCancel(ctx))
	first, size := true, 0
	for len(docs) < batchMaxEvents && size < batchMaxBytes {
		if !cur.Next(ctx) {
			return docs, cur.Err() == nil, cur.Err()
		}
		if first && last != nil && cur.Current.Lookup("_id").Equal(lastID) {
			first = false
			continue
		}
		first = false
		docs = append(docs, append(bson.Raw(nil), cur.Current...))
		size += len(cur.Current)
	}
	return docs, false, nil
}

// readRecords encodes snapshot documents and appends the offsets record for next.
func (p *pipeline) readRecords(coll string, docs []bson.Raw, next offsets.State) ([]*kgo.Record, error) {
	recs := make([]*kgo.Record, 0, len(docs)+1)
	for _, doc := range docs {
		key, val, err := envelope.RawRead(p.cfg.Mongo.Database, coll, doc)
		if err != nil {
			return nil, err
		}
		if n := len(key) + len(val); n > maxRecordBytes {
			return nil, fatalf("document in %s _id %s is %d bytes, over the %d byte limit", coll, key, n, maxRecordBytes)
		}
		recs = append(recs, &kgo.Record{Topic: p.topic(coll), Key: key, Value: val})
	}
	off, err := offsets.Record(p.cfg.ID, next, time.Now())
	if err != nil {
		return nil, err
	}
	return append(recs, off), nil
}
