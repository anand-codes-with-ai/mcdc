package pipeline

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/anand-codes-with-ai/mcdc/internal/envelope"
	"github.com/anand-codes-with-ai/mcdc/internal/metrics"
	"github.com/anand-codes-with-ai/mcdc/internal/offsets"
	"github.com/anand-codes-with-ai/mcdc/internal/source"
)

var byID = bson.D{{Key: "_id", Value: 1}}

// snapshot copies collections into Kafka as read events and returns the
// state to stream from.
//
// The initial snapshot (st has no stream position) copies every configured
// collection, then streaming starts right after the snapshot time T.
// Otherwise it copies only collections added to the config since st was
// written: streaming then continues from st's position, and change events
// of the added collections at or before T are skipped, since the snapshot
// already holds them.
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
// The collections to copy are worked out again on every run, so config
// changes during a snapshot are picked up.
func (p *pipeline) snapshot(ctx context.Context, kc *kgo.Client, st offsets.State) (offsets.State, error) {
	sn := st.Snapshot
	initial := st.Token == nil && st.StartAt == nil
	targets := p.cfg.Mongo.Collections
	if !initial {
		targets = added(p.cfg.Mongo.Collections, st.Collections)
	}
	allDone := func() bool {
		for _, c := range targets {
			if !slices.Contains(sn.Done, c) {
				return false
			}
		}
		return true
	}
	final := func() offsets.State {
		if initial {
			return offsets.State{StartAt: new(source.After(sn.ClusterTime)), Database: p.cfg.Mongo.Database, Collections: p.cfg.Mongo.Collections}
		}
		skip := maps.Clone(st.Skip)
		if skip == nil {
			skip = map[string]bson.Timestamp{}
		}
		for _, c := range targets {
			skip[c] = sn.ClusterTime
		}
		return offsets.State{Token: st.Token, StartAt: st.StartAt, Database: p.cfg.Mongo.Database, Collections: p.cfg.Mongo.Collections, Skip: skip}
	}

	var sess *mongo.Session
	endSession := func() {
		if sess != nil {
			sess.EndSession(context.WithoutCancel(ctx))
			sess = nil
		}
	}
	defer endSession()
	if sn.ClusterTime == (bson.Timestamp{}) {
		// Pick T up front. Taking it from the session after the first read
		// fails when that collection does not exist yet: MongoDB then
		// returns no snapshot time.
		t, err := majorityTime(ctx, p.db.Client())
		if err != nil {
			return offsets.State{}, err
		}
		sn.ClusterTime = t
	}
	if sn.PointInTime {
		var err error
		if sess, err = p.db.Client().StartSession(options.Session().SetSnapshot(true).SetSnapshotTime(sn.ClusterTime)); err != nil {
			return offsets.State{}, err
		}
	}
	readCtx := func() context.Context {
		if sess != nil {
			return mongo.NewSessionContext(ctx, sess)
		}
		return ctx
	}

	metrics.SnapshotInProgress.WithLabelValues(p.cfg.ID).Set(1)
	defer metrics.SnapshotInProgress.WithLabelValues(p.cfg.ID).Set(0)
	p.log.Info("snapshot", "initial", initial, "collections", targets, "resuming", sn.ClusterTime != (bson.Timestamp{}),
		"point_in_time", sn.PointInTime, "done", sn.Done, "collection", sn.Collection)
	for _, coll := range targets {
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

			next := st
			next.Snapshot = sn
			if done {
				sn.Done, sn.Collection, sn.LastID = append(sn.Done, coll), "", nil
			} else {
				if sn.LastID, err = bson.Marshal(bson.D{{Key: "_id", Value: docs[len(docs)-1].Lookup("_id")}}); err != nil {
					return offsets.State{}, err
				}
			}
			lastOfSnapshot := done && allDone()
			if lastOfSnapshot {
				next = final()
			}
			recs, err := p.readRecords(coll, docs, next, lastOfSnapshot)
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
			metrics.SnapshotDocuments.WithLabelValues(p.cfg.ID, coll).Add(float64(len(docs)))
			metrics.Events.WithLabelValues(p.cfg.ID, coll, "read").Add(float64(len(docs)))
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
	p.log.Info("snapshot done", "cluster_time", sn.ClusterTime, "point_in_time", sn.PointInTime)
	return final(), nil
}

// added returns the collections in config that are not in covered, in config order.
func added(config, covered []string) []string {
	var out []string
	for _, c := range config {
		if !slices.Contains(covered, c) {
			out = append(out, c)
		}
	}
	return out
}

// majorityTime returns the newest majority-committed cluster time: a snapshot
// read at it sees every acknowledged write and never waits.
func majorityTime(ctx context.Context, mc *mongo.Client) (bson.Timestamp, error) {
	var hello struct {
		LastWrite struct {
			MajorityOpTime struct {
				TS bson.Timestamp `bson:"ts"`
			} `bson:"majorityOpTime"`
		} `bson:"lastWrite"`
	}
	if err := mc.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
		return bson.Timestamp{}, err
	}
	if hello.LastWrite.MajorityOpTime.TS == (bson.Timestamp{}) {
		return bson.Timestamp{}, fmt.Errorf("hello has no lastWrite.majorityOpTime: is this a replica set?")
	}
	return hello.LastWrite.MajorityOpTime.TS, nil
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
	// Full chunk: peek so a collection that ends exactly here is reported
	// done now (its last document is then known). The peeked document is
	// read again by the next chunk.
	if cur.Next(ctx) {
		return docs, false, nil
	}
	return docs, cur.Err() == nil, cur.Err()
}

// readRecords encodes snapshot documents and appends the offsets record for next.
// last marks the chunk that ends the whole snapshot: its final document is
// Debezium's snapshot "last".
func (p *pipeline) readRecords(coll string, docs []bson.Raw, next offsets.State, last bool) ([]*kgo.Record, error) {
	recs := make([]*kgo.Record, 0, len(docs)+1)
	for i, doc := range docs {
		var key, val []byte
		var err error
		if p.cfg.Format == "debezium" {
			marker := "true"
			if last && i == len(docs)-1 {
				marker = "last"
			}
			key, val, err = p.debezium().Read(coll, doc, marker, time.Now())
		} else {
			key, val, err = envelope.RawRead(p.cfg.Mongo.Database, coll, doc)
		}
		if err != nil {
			return nil, err
		}
		rec, err := p.dataRecord(coll, "read", nil, key, val)
		if err != nil {
			return nil, err
		}
		recs = append(recs, rec)
	}
	off, err := offsets.Record(p.cfg.ID, next, time.Now())
	if err != nil {
		return nil, err
	}
	return append(recs, off), nil
}
