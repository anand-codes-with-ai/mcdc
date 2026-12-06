//go:build integration

package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/anand-codes-with-ai/mcdc/internal/source"
)

// createWithImages creates coll with changeStreamPreAndPostImages enabled.
func createWithImages(t *testing.T, db *mongo.Database, coll string) {
	t.Helper()
	if err := db.RunCommand(context.Background(), bson.D{{Key: "create", Value: coll},
		{Key: "changeStreamPreAndPostImages", Value: bson.D{{Key: "enabled", Value: true}}}}).Err(); err != nil {
		t.Fatal(err)
	}
}

// bigUpdate inserts a document with a 9 MB field and replaces the field: the
// update event, with pre- and post-images and updatedFields, is about 27 MB.
func bigUpdate(t *testing.T, coll *mongo.Collection, id string) {
	t.Helper()
	ctx := context.Background()
	if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: id}, {Key: "blob", Value: strings.Repeat("a", 9<<20)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := coll.UpdateByID(ctx, id, bson.D{{Key: "$set", Value: bson.D{{Key: "blob", Value: strings.Repeat("b", 9<<20)}}}}); err != nil {
		t.Fatal(err)
	}
}

// Read never ends a batch inside a split event, even with a one-event limit,
// and each batch token resumes right after a whole event: never at a later
// fragment of an event already returned.
func TestSplitEventsAreJoined(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	client, err := mongo.Connect(options.Client().ApplyURI(mongoURI))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Disconnect(ctx)
	db := client.Database(fmt.Sprintf("split%d", time.Now().UnixNano()))
	defer db.Drop(ctx)
	createWithImages(t, db, "a")
	split, err := source.SplitSupported(ctx, db)
	if err != nil || !split {
		t.Fatalf("this test needs MongoDB 7.0+ or 6.0.9+: %v %v", split, err)
	}

	open := func(start source.Start) *mongo.ChangeStream {
		cs, err := source.Open(ctx, db, []string{"a"}, "pre_post", start, 100*time.Millisecond, true)
		if err != nil {
			t.Fatal(err)
		}
		return cs
	}
	cs := open(source.Start{})
	bigUpdate(t, db.Collection("a"), "x")
	bigUpdate(t, db.Collection("a"), "y")

	lim := source.Limits{Events: 1, Bytes: 1, Wait: time.Millisecond}
	var got []string
	var tokens []bson.Raw
	for len(got) < 4 {
		b, err := source.Read(ctx, cs, lim)
		if err != nil {
			t.Fatal(err)
		}
		for _, ev := range b.Events {
			if _, err := ev.LookupErr("splitEvent"); err == nil {
				t.Fatal("event still has splitEvent")
			}
			op := ev.Lookup("operationType").StringValue()
			id := ev.Lookup("documentKey", "_id").StringValue()
			got = append(got, op+":"+id)
			if op == "update" {
				post := ev.Lookup("fullDocument", "blob").StringValue()
				pre := ev.Lookup("fullDocumentBeforeChange", "blob").StringValue()
				upd := ev.Lookup("updateDescription", "updatedFields", "blob").StringValue()
				if len(post) != 9<<20 || post[0] != 'b' || len(pre) != 9<<20 || pre[0] != 'a' || upd != post {
					t.Fatalf("update %s not joined whole: post %d pre %d upd %d", id, len(post), len(pre), len(upd))
				}
			}
			tokens = append(tokens, b.Token)
		}
	}
	cs.Close(ctx)
	if fmt.Sprint(got) != "[insert:x update:x insert:y update:y]" {
		t.Fatalf("events: %v", got)
	}

	// Resuming after the first update's token gives the next insert, whole.
	cs = open(source.Start{Token: tokens[1]})
	defer cs.Close(ctx)
	b, err := source.Read(ctx, cs, lim)
	for err == nil && len(b.Events) == 0 {
		b, err = source.Read(ctx, cs, lim)
	}
	if err != nil {
		t.Fatal(err)
	}
	if op, id := b.Events[0].Lookup("operationType").StringValue(), b.Events[0].Lookup("documentKey", "_id").StringValue(); op+":"+id != "insert:y" {
		t.Fatalf("resumed at %s:%s, want insert:y", op, id)
	}
}

// End to end: a 27 MB event goes to the DLQ with on_oversize: dlq instead of
// jamming the pipeline, and the stream continues.
func TestLargeEventGoesToDLQ(t *testing.T) {
	e := newEnv(t, "a")
	e.cfg.OnOversize = "dlq"
	e.cfg.DLQTopic = e.cfg.Kafka.TopicPrefix + ".dlq"
	e.createTopics()
	resp, err := e.adm.CreateTopics(context.Background(), 1, 1, nil, e.cfg.DLQTopic)
	if err == nil {
		err = resp.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.adm.DeleteTopics(context.Background(), e.cfg.DLQTopic) })
	createWithImages(t, e.db, "a")

	r := e.start()
	defer r.stop()
	e.waitStreaming()
	bigUpdate(t, e.db.Collection("a"), "big")
	if _, err := e.db.Collection("a").InsertOne(context.Background(), bson.D{{Key: "_id", Value: "small"}}); err != nil {
		t.Fatal(err)
	}
	got := byKey(e.consume(func(evs []event) bool { return len(byKey(evs)["small"]) > 0 }))
	if len(got["big"]) != 0 {
		t.Errorf("oversize events reached the data topic: %v", got["big"])
	}

	cl, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumeTopics(e.cfg.DLQTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.FetchMaxWait(200*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var ops []string
	for len(ops) < 2 {
		fetches := cl.PollFetches(ctx)
		if err := fetches.Err0(); err != nil {
			t.Fatalf("dlq: %v (got %v)", err, ops)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			v := string(r.Value)
			for _, op := range []string{"insert", "update"} {
				if strings.Contains(v, `"operation":"`+op+`"`) {
					ops = append(ops, op)
				}
			}
		})
	}
	if fmt.Sprint(ops) != "[insert update]" {
		t.Fatalf("dlq operations: %v", ops)
	}
}
