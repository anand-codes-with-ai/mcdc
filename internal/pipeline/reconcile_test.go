package pipeline

import (
	"io"
	"log/slog"
	"reflect"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/anand-codes-with-ai/mcdc/internal/config"
	"github.com/anand-codes-with-ai/mcdc/internal/offsets"
	"github.com/anand-codes-with-ai/mcdc/internal/source"
)

func testPipeline(snapshot string, colls ...string) *pipeline {
	var cfg config.Pipeline
	cfg.ID, cfg.Format, cfg.Snapshot, cfg.OnOversize = "p", "raw", snapshot, "fail"
	cfg.Mongo.Database, cfg.Mongo.Collections = "shop", colls
	cfg.Kafka.TopicPrefix, cfg.Kafka.MaxRecordBytes = "t", 1_000_000
	return &pipeline{cfg: cfg, log: slog.New(slog.NewTextHandler(io.Discard, nil))}
}

func TestReconcile(t *testing.T) {
	tok := bson.Raw{5, 0, 0, 0, 0}
	ts := bson.Timestamp{T: 100, I: 1}
	streaming := func(colls ...string) *offsets.State {
		return &offsets.State{Token: tok, Database: "shop", Collections: colls}
	}
	for _, tc := range []struct {
		name     string
		snapshot string
		config   []string
		in       *offsets.State
		snap     bool     // want a snapshot to run
		colls    []string // want st.Collections
		err      string
	}{
		{"fresh", "initial", []string{"a"}, nil, true, nil, ""},
		{"fresh never", "never", []string{"a"}, nil, false, []string{"a"}, ""},
		{"unchanged", "initial", []string{"a", "b"}, streaming("a", "b"), false, []string{"a", "b"}, ""},
		{"added", "initial", []string{"a", "b"}, streaming("a"), true, []string{"a"}, ""},
		{"added never", "never", []string{"a", "b"}, streaming("a"), false, []string{"a", "b"}, ""},
		{"removed", "initial", []string{"a"}, streaming("a", "b"), false, []string{"a"}, ""},
		{"v0.1 offset", "initial", []string{"a", "b"}, &offsets.State{Token: tok}, false, []string{"a", "b"}, ""},
		{"other database", "initial", []string{"a"}, &offsets.State{Token: tok, Database: "other", Collections: []string{"a"}}, false, nil, "use a new pipeline id"},
		{"initial in progress", "initial", []string{"a", "c"}, &offsets.State{Snapshot: &offsets.Snapshot{ClusterTime: ts, Done: []string{"a"}}}, true, nil, ""},
		{"added snapshot cancelled", "initial", []string{"a"},
			&offsets.State{Token: tok, Database: "shop", Collections: []string{"a"}, Snapshot: &offsets.Snapshot{ClusterTime: ts}}, false, []string{"a"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inProgress := tc.in != nil && tc.in.Snapshot != nil
			got, err := testPipeline(tc.snapshot, tc.config...).reconcile(tc.in)
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("err = %v, want %q", err, tc.err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if (got.Snapshot != nil) != tc.snap || !reflect.DeepEqual(got.Collections, tc.colls) {
				t.Fatalf("snapshot %v collections %v, want %v %v", got.Snapshot != nil, got.Collections, tc.snap, tc.colls)
			}
			if inProgress && got.Snapshot != nil && got.Snapshot.ClusterTime != ts {
				t.Fatal("a snapshot in progress must keep its time")
			}
		})
	}
}

func event(t *testing.T, coll string, ts bson.Timestamp, id int32) bson.Raw {
	t.Helper()
	b, err := bson.Marshal(bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "x"}}},
		{Key: "operationType", Value: "insert"},
		{Key: "clusterTime", Value: ts},
		{Key: "ns", Value: bson.D{{Key: "db", Value: "shop"}, {Key: "coll", Value: coll}}},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: id}}},
		{Key: "fullDocument", Value: bson.D{{Key: "_id", Value: id}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// Events of an added collection up to its snapshot time are dropped; the
// skip entry goes once the stream is past it.
func TestRecordsSkip(t *testing.T) {
	p := testPipeline("initial", "a", "b")
	t2 := bson.Timestamp{T: 100, I: 5}
	skip := map[string]bson.Timestamp{"b": t2}
	b := source.Batch{Token: bson.Raw{5, 0, 0, 0, 0}, Events: []bson.Raw{
		event(t, "b", bson.Timestamp{T: 100, I: 4}, 1), // in the snapshot: dropped
		event(t, "a", bson.Timestamp{T: 100, I: 5}, 2), // other collection: kept
		event(t, "b", t2, 3),                           // at T2, in the snapshot: dropped
	}}
	recs, next, err := p.records(b, skip)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 || recs[0].Topic != "t.shop.a" || recs[1].Topic != offsets.Topic {
		t.Fatalf("records: %v", recs)
	}
	if !reflect.DeepEqual(next, skip) {
		t.Fatalf("stream not past T2 yet, skip = %v", next)
	}
	if !strings.Contains(string(recs[1].Value), `"skip":{"b":{"t":100,"i":5}}`) {
		t.Fatalf("offsets record must keep the skip: %s", recs[1].Value)
	}

	b.Events = []bson.Raw{event(t, "b", bson.Timestamp{T: 100, I: 6}, 4)}
	recs, next, err = p.records(b, skip)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 || recs[0].Topic != "t.shop.b" || next != nil || strings.Contains(string(recs[1].Value), "skip") {
		t.Fatalf("past T2: records %v skip %v", recs, next)
	}
	if skip["b"] != t2 {
		t.Fatal("records must not modify the caller's skip map")
	}
}
