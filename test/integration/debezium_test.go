//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// The pipeline in Debezium format: snapshot reads ("last" on the final one),
// then create, update, delete and a tombstone, with the schema wrapper.
func TestDebeziumFormatEndToEnd(t *testing.T) {
	e := newEnv(t, "a")
	e.cfg.Format = "debezium"
	yes := true
	e.cfg.Debezium.Schemas, e.cfg.Debezium.Tombstones = &yes, &yes
	e.createTopics()
	ctx := context.Background()
	coll := e.db.Collection("a")
	if _, err := coll.InsertMany(ctx, []any{bson.D{{Key: "_id", Value: int32(1)}}, bson.D{{Key: "_id", Value: int32(2)}}}); err != nil {
		t.Fatal(err)
	}
	r := e.start()
	defer r.stop()

	// Wait for the snapshot, then change one document through its life.
	want := []string{"r 1 true", "r 2 last", "c 3", "u 3", "d 3", "tombstone 3"}
	got := e.debeziumEvents(2)
	if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(3)}, {Key: "v", Value: int32(1)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := coll.UpdateByID(ctx, int32(3), bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: int32(2)}}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := coll.DeleteOne(ctx, bson.D{{Key: "_id", Value: int32(3)}}); err != nil {
		t.Fatal(err)
	}
	got = e.debeziumEvents(len(want))
	// Order is only guaranteed per key (per partition): compare per _id.
	if perKey(got) != perKey(want) {
		t.Fatalf("got  %v\nwant %v", got, want)
	}
}

// debeziumEvents reads the data topic until n records, as "op id [snapshot]".
func (e *env) debeziumEvents(n int) []string {
	e.t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(e.cfg.Kafka.Brokers...), kgo.ConsumeTopics(e.topic("a")),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.FetchMaxWait(200*time.Millisecond))
	if err != nil {
		e.t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var out []string
	for len(out) < n {
		f := cl.PollFetches(ctx)
		if err := f.Err0(); err != nil {
			e.t.Fatalf("consume: %v (got %v)", err, out)
		}
		f.EachRecord(func(r *kgo.Record) {
			var key struct {
				Schema  struct{ Name string } `json:"schema"`
				Payload struct{ ID string }   `json:"payload"`
			}
			if err := json.Unmarshal(r.Key, &key); err != nil {
				e.t.Fatalf("key %s: %v", r.Key, err)
			}
			if want := e.topic("a") + ".Key"; key.Schema.Name != want {
				e.t.Errorf("key schema name %q, want %q", key.Schema.Name, want)
			}
			if r.Value == nil {
				out = append(out, "tombstone "+key.Payload.ID)
				return
			}
			var v struct {
				Schema  struct{ Name string } `json:"schema"`
				Payload struct {
					Op     string
					Source struct{ Name, Snapshot string }
				} `json:"payload"`
			}
			if err := json.Unmarshal(r.Value, &v); err != nil {
				e.t.Fatalf("value %s: %v", r.Value, err)
			}
			if v.Payload.Source.Name != e.cfg.Kafka.TopicPrefix || v.Schema.Name != e.topic("a")+".Envelope" {
				e.t.Errorf("source.name %q schema %q", v.Payload.Source.Name, v.Schema.Name)
			}
			s := v.Payload.Op + " " + key.Payload.ID
			if v.Payload.Op == "r" {
				s += " " + v.Payload.Source.Snapshot
			}
			out = append(out, s)
		})
	}
	return out
}

// perKey groups "op id ..." events by id, keeping their order within an id.
func perKey(evs []string) string {
	m := map[string][]string{}
	for _, ev := range evs {
		id := strings.Fields(ev)[1]
		m[id] = append(m[id], ev)
	}
	return fmt.Sprint(m) // fmt sorts map keys
}
