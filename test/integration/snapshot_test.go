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

// seed inserts n documents per _id type (int32, string, ObjectId) into coll.
func (e *env) seed(coll string, n int) []any {
	e.t.Helper()
	var ids []any
	var docs []any
	for i := range n {
		for _, id := range []any{int32(i), fmt.Sprintf("s%05d", i), bson.NewObjectID()} {
			ids = append(ids, id)
			docs = append(docs, bson.D{{Key: "_id", Value: id}, {Key: "seq", Value: int32(0)}})
		}
	}
	if _, err := e.db.Collection(coll).InsertMany(context.Background(), docs); err != nil {
		e.t.Fatal(err)
	}
	return ids
}

// byKey groups events by _id, as ops: "read<seq>", "insert<seq>", "update<seq>", "delete".
func byKey(evs []event) map[string][]string {
	m := map[string][]string{}
	for _, ev := range evs {
		k := fmt.Sprint(ev.Key.ID)
		switch ev.Op {
		case "read", "insert":
			m[k] = append(m[k], fmt.Sprintf("%s%v", ev.Op, ev.Full["seq"]))
		case "update":
			m[k] = append(m[k], fmt.Sprintf("update%v", ev.Update.Fields["seq"]))
		default:
			m[k] = append(m[k], ev.Op)
		}
	}
	return m
}

// Existing documents of every _id type are copied exactly once, across
// several chunks, then streaming continues.
func TestSnapshotThenStream(t *testing.T) {
	e := newEnv(t, "a", "b")
	e.createTopics()
	idsA := e.seed("a", 4000) // 12,000 docs: three chunks of up to 5000
	idsB := e.seed("b", 10)
	r := e.start()
	defer r.stop()
	e.waitStreaming()
	if _, err := e.db.Collection("b").InsertOne(context.Background(), bson.D{{Key: "_id", Value: "new"}, {Key: "seq", Value: int32(1)}}); err != nil {
		t.Fatal(err)
	}

	for coll, ids := range map[string][]any{"a": idsA, "b": idsB} {
		sub := &env{t: t, cfg: e.cfg, kopts: e.kopts}
		sub.cfg.Mongo.Collections = []string{coll}
		want := len(ids)
		if coll == "b" {
			want++
		}
		got := byKey(sub.consume(func(evs []event) bool { return len(evs) >= want }))
		for _, id := range ids {
			if ops := got[fmt.Sprint(id)]; len(ops) != 1 || ops[0] != "read0" {
				t.Errorf("%s/%v: got %v, want [read0]", coll, id, ops)
			}
		}
		if coll == "b" && fmt.Sprint(got["new"]) != "[insert1]" {
			t.Errorf("b/new: got %v, want [insert1]", got["new"])
		}
	}
	if !strings.Contains(e.logs.String(), `msg="snapshot done"`) || strings.Contains(e.logs.String(), "outlived") {
		t.Errorf("want a point-in-time snapshot; logs:\n%s", e.logs.String())
	}
}

// Writes during a point-in-time snapshot: each document gets a read event
// with its state at T, then exactly the changes after T. No overlap.
func TestSnapshotPointInTimeNoOverlap(t *testing.T) {
	e := newEnv(t, "a")
	e.createTopics()
	ids := e.seed("a", 10000) // 30,000 docs, so writes overlap the snapshot
	r := e.start()
	defer r.stop()

	// Each writer bumps seq on its own documents while the snapshot runs.
	const writers, rounds = 4, 30
	var wg sync.WaitGroup
	coll := e.db.Collection("a")
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for s := int32(1); s <= rounds; s++ {
				for i := w; i < 200; i += writers {
					if _, err := coll.UpdateByID(context.Background(), ids[i*150], bson.D{{Key: "$set", Value: bson.D{{Key: "seq", Value: s}}}}); err != nil {
						t.Error(err)
						return
					}
				}
			}
		}()
	}
	wg.Wait()
	e.waitStreaming()

	got := byKey(e.consume(func(evs []event) bool { return len(evs) >= len(ids) }))
	time.Sleep(2 * time.Second)
	got = byKey(e.consume(func(evs []event) bool { return len(evs) >= len(ids)+200*rounds/2 && len(byKey(evs)) >= len(ids) }))
	checked := 0
	for i := 0; i < 200; i++ {
		k := fmt.Sprint(ids[i*150])
		ops := got[k]
		// Want read<j>, then update<j+1> ... update<rounds>.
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
		checked++
	}
	if strings.Contains(e.logs.String(), "outlived") {
		t.Fatal("snapshot fell back to non point-in-time reads; the test did not check point-in-time")
	}
	t.Logf("checked %d documents updated during the snapshot", checked)
}

// majorityTime returns the latest majority-committed cluster time.
func (e *env) majorityTime() bson.Timestamp {
	e.t.Helper()
	var hello struct {
		LastWrite struct {
			Majority struct {
				TS bson.Timestamp `bson:"ts"`
			} `bson:"majorityOpTime"`
		} `bson:"lastWrite"`
	}
	if err := e.db.Client().Database("admin").RunCommand(context.Background(), bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
		e.t.Fatal(err)
	}
	return hello.LastWrite.Majority.TS
}

// saveState commits st as the pipeline's offset, as if an earlier run had.
func (e *env) saveState(st offsets.State) {
	e.t.Helper()
	ctx := context.Background()
	if err := offsets.EnsureTopic(ctx, e.adm); err != nil {
		e.t.Fatal(err)
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(e.cfg.Kafka.Brokers...))
	if err != nil {
		e.t.Fatal(err)
	}
	defer cl.Close()
	rec, err := offsets.Record(e.cfg.ID, st, time.Now())
	if err != nil {
		e.t.Fatal(err)
	}
	if err := cl.ProduceSync(ctx, rec).FirstErr(); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) setSnapshotWindow(seconds int) {
	e.t.Helper()
	if err := e.db.Client().Database("admin").RunCommand(context.Background(),
		bson.D{{Key: "setParameter", Value: 1}, {Key: "minSnapshotHistoryWindowInSeconds", Value: seconds}}).Err(); err != nil {
		e.t.Fatal(err)
	}
}

// A snapshot resumed after MongoDB's history window has passed falls back to
// ordinary reads from the last _id, and the stream still starts after T.
func TestSnapshotFallsBackAfterHistoryWindow(t *testing.T) {
	e := newEnv(t, "a")
	e.createTopics()
	e.setSnapshotWindow(1)
	t.Cleanup(func() { e.setSnapshotWindow(300) })

	docs := make([]any, 1000)
	for i := range docs {
		docs[i] = bson.D{{Key: "_id", Value: int32(i)}, {Key: "seq", Value: int32(0)}}
	}
	if _, err := e.db.Collection("a").InsertMany(context.Background(), docs); err != nil {
		t.Fatal(err)
	}
	T := e.majorityTime()
	if _, err := e.db.Collection("a").UpdateByID(context.Background(), int32(5), bson.D{{Key: "$set", Value: bson.D{{Key: "seq", Value: int32(1)}}}}); err != nil {
		t.Fatal(err)
	}
	// MongoDB drops old history only as its clock moves: keep writing
	// elsewhere until T is older than the 1s window.
	for range 15 {
		if _, err := e.db.Collection("other").InsertOne(context.Background(), bson.D{}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(200 * time.Millisecond)
	}

	last, _ := bson.Marshal(bson.D{{Key: "_id", Value: int32(99)}})
	e.saveState(offsets.State{Snapshot: &offsets.Snapshot{ClusterTime: T, PointInTime: true, Collection: "a", LastID: last}})
	r := e.start()
	defer r.stop()

	got := byKey(e.consume(func(evs []event) bool { return len(byKey(evs)) >= 901 }))
	for i := 0; i < 1000; i++ {
		ops := got[fmt.Sprint(i)]
		switch {
		case i < 100 && i != 5 && len(ops) != 0:
			t.Errorf("_id %d was before the saved position but got %v", i, ops)
		case i >= 100 && fmt.Sprint(ops) != "[read0]":
			t.Errorf("_id %d: got %v, want [read0]", i, ops)
		}
	}
	if fmt.Sprint(got["5"]) != "[update1]" {
		t.Errorf("_id 5 (updated after T): got %v, want [update1]", got["5"])
	}
	if !strings.Contains(e.logs.String(), "outlived") {
		t.Error("want the history window warning in the logs")
	}
}

// Snapshotting a collection that does not exist yet still records a real
// snapshot time T (MongoDB returns no snapshot time for a read of a missing
// collection, so T must not come from the read), and streaming starts after it.
func TestSnapshotOfMissingCollection(t *testing.T) {
	e := newEnv(t, "ghost")
	e.createTopics()
	r := e.start()
	defer r.stop()
	e.waitStreaming()
	logs := e.logs.String()
	if !strings.Contains(logs, `msg="snapshot done"`) || strings.Contains(logs, "{T:0 ") {
		t.Fatalf("want a snapshot with a real cluster time; logs:\n%s", logs)
	}
}
