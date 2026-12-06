//go:build integration

package integration

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/anand-codes-with-ai/mcdc/internal/offsets"
)

// A collection added to the config of a streaming pipeline gets a snapshot
// of its own, then its changes stream with no gap and no duplicate, while
// writes to it keep going across the restart.
func TestAddedCollectionIsSnapshotted(t *testing.T) {
	e := newEnv(t, "a", "b")
	e.createTopics()
	ids := e.seed("b", 2000) // 6,000 docs
	e.cfg.Mongo.Collections = []string{"a"}
	r := e.start()
	e.waitStreaming()
	if err := r.stop(); err != nil {
		t.Fatal(err)
	}

	// Change a while stopped: the stream replays it from the saved token.
	if _, err := e.db.Collection("a").InsertOne(context.Background(), bson.D{{Key: "_id", Value: "while-stopped"}, {Key: "seq", Value: int32(1)}}); err != nil {
		t.Fatal(err)
	}
	// Writers bump seq on 200 documents of b before, during and after the
	// restart that adds b, so some changes land at or before the snapshot
	// time and some after it.
	const writers, rounds = 4, 40
	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for s := int32(1); s <= rounds; s++ {
				for i := w; i < 200; i += writers {
					if _, err := e.db.Collection("b").UpdateByID(context.Background(), ids[i*30], bson.D{{Key: "$set", Value: bson.D{{Key: "seq", Value: s}}}}); err != nil {
						t.Error(err)
						return
					}
				}
				time.Sleep(20 * time.Millisecond)
			}
		}()
	}
	time.Sleep(200 * time.Millisecond)
	e.cfg.Mongo.Collections = []string{"a", "b"}
	r = e.start()
	defer r.stop()
	wg.Wait()
	e.waitStreaming()

	got := byKey(e.consume(func(evs []event) bool {
		return len(byKey(evs)) >= len(ids)+1 && len(evs) >= len(ids)+1+200
	}))
	time.Sleep(2 * time.Second) // let any duplicate arrive before the final read
	got = byKey(e.consume(func(evs []event) bool { return len(byKey(evs)) >= len(ids)+1 }))

	if fmt.Sprint(got["while-stopped"]) != "[insert1]" {
		t.Errorf("a/while-stopped: got %v, want [insert1]", got["while-stopped"])
	}
	updated := map[string]bool{}
	for i := range 200 {
		k := fmt.Sprint(ids[i*30])
		updated[k] = true
		ops := got[k]
		var j int
		if len(ops) == 0 || !strings.HasPrefix(ops[0], "read") {
			t.Errorf("%s: no read event first: %v", k, ops)
			continue
		}
		fmt.Sscanf(ops[0], "read%d", &j)
		want := []string{ops[0]}
		for s := j + 1; s <= rounds; s++ {
			want = append(want, fmt.Sprintf("update%d", s))
		}
		if fmt.Sprint(ops) != fmt.Sprint(want) {
			t.Errorf("%s:\n got %v\nwant %v", k, ops, want)
		}
	}
	for _, id := range ids {
		if k := fmt.Sprint(id); !updated[k] && fmt.Sprint(got[k]) != "[read0]" {
			t.Errorf("b/%s: got %v, want [read0]", k, got[k])
		}
	}
	if !strings.Contains(e.logs.String(), "collections added to the config") {
		t.Errorf("want the added-collections log line")
	}
}

// Regression: changing the collection list during the initial snapshot.
// mcdc v0.1 counted finished collections, so with [a] done and the config
// changed to [b c], finishing b looked like 2 of 2 and c was never copied.
func TestCollectionsChangedDuringSnapshot(t *testing.T) {
	e := newEnv(t, "b", "c")
	e.createTopics()
	idsB := e.seed("b", 10)
	idsC := e.seed("c", 10)
	e.saveState(offsets.State{Snapshot: &offsets.Snapshot{ClusterTime: e.majorityTime(), PointInTime: true, Done: []string{"a"}}})
	r := e.start()
	defer r.stop()

	// b and c share _ids, so check each topic on its own.
	for coll, ids := range map[string][]any{"b": idsB, "c": idsC} {
		sub := &env{t: t, cfg: e.cfg, kopts: e.kopts}
		sub.cfg.Mongo.Collections = []string{coll}
		got := byKey(sub.consume(func(evs []event) bool { return len(evs) >= len(ids) }))
		for _, id := range ids {
			if ops := got[fmt.Sprint(id)]; fmt.Sprint(ops) != "[read0]" {
				t.Errorf("%s/%v: got %v, want [read0]", coll, id, ops)
			}
		}
	}
}

// An offset written by mcdc v0.1 (no collections recorded) is taken to cover
// the configured collections: no new snapshot, streaming resumes.
func TestVersion1OffsetResumes(t *testing.T) {
	e := newEnv(t, "a")
	e.createTopics()
	e.seed("a", 10) // must not be snapshotted
	ts := e.majorityTime()
	if err := offsets.EnsureTopic(context.Background(), e.adm); err != nil {
		t.Fatal(err)
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(e.cfg.Kafka.Brokers...))
	if err != nil {
		t.Fatal(err)
	}
	v1 := fmt.Sprintf(`{"v":1,"start_at":{"t":%d,"i":%d},"updated_at":"2026-11-29T12:00:00Z"}`, ts.T, ts.I+1)
	if err := cl.ProduceSync(context.Background(), &kgo.Record{Topic: offsets.Topic, Key: []byte(e.cfg.ID), Value: []byte(v1)}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	cl.Close()

	r := e.start()
	defer r.stop()
	if _, err := e.db.Collection("a").InsertOne(context.Background(), bson.D{{Key: "_id", Value: "after"}, {Key: "seq", Value: int32(1)}}); err != nil {
		t.Fatal(err)
	}
	got := byKey(e.consume(func(evs []event) bool { return len(evs) >= 1 }))
	if len(got) != 1 || fmt.Sprint(got["after"]) != "[insert1]" {
		t.Fatalf("got %v, want only after: [insert1]", got)
	}
	if !strings.Contains(e.logs.String(), "offset from mcdc v0.1") {
		t.Error("want the v0.1 offset log line")
	}
}

// Pointing an existing pipeline at another database is refused.
func TestDatabaseChangedIsFatal(t *testing.T) {
	e := newEnv(t, "a")
	e.createTopics()
	e.saveState(offsets.State{StartAt: new(e.majorityTime()), Database: "other", Collections: []string{"a"}})
	err := e.start().wait(t)
	if err == nil || !strings.Contains(err.Error(), "use a new pipeline id") {
		t.Fatalf("got %v", err)
	}
}
