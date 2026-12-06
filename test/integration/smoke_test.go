//go:build integration

// Package integration checks the assumptions mcdc is built on against the real
// docker-compose stack (deploy/docker-compose.yml). Run with:
//
//	go test -tags integration ./test/integration/
package integration

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/anand-codes-with-ai/mcdc/internal/source"
)

// Override with MCDC_MONGO_URI when the compose stack runs on another port.
var mongoURI = cmp.Or(os.Getenv("MCDC_MONGO_URI"), "mongodb://localhost:27017/?replicaSet=rs0")

var broker = cmp.Or(os.Getenv("MCDC_BROKER"), "localhost:19092")

// A database-level change stream filtered by ns sees inserts, and a stream
// reopened with startAfter(token) continues right after that event.
func TestMongoChangeStreamStartAfter(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	client, err := mongo.Connect(options.Client().ApplyURI(mongoURI))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Disconnect(ctx)

	var info bson.M
	if err := client.Database("admin").RunCommand(ctx, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&info); err != nil {
		t.Fatal(err)
	}
	t.Logf("MongoDB %v", info["version"])

	db := client.Database("mcdc_smoke")
	collName := fmt.Sprintf("c%d", time.Now().UnixNano())
	coll := db.Collection(collName)
	filter := mongo.Pipeline{{{Key: "$match", Value: bson.D{{Key: "ns.coll", Value: collName}}}}}

	cs, err := db.Watch(ctx, filter)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: 1}}); err != nil {
		t.Fatal(err)
	}
	if !cs.Next(ctx) {
		t.Fatalf("no event: %v", cs.Err())
	}
	token := cs.ResumeToken()
	cs.Close(ctx)

	if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: 2}}); err != nil {
		t.Fatal(err)
	}
	cs, err = db.Watch(ctx, filter, options.ChangeStream().SetStartAfter(token))
	if err != nil {
		t.Fatal(err)
	}
	defer cs.Close(ctx)
	if !cs.Next(ctx) {
		t.Fatalf("no event after startAfter: %v", cs.Err())
	}
	var ev struct {
		OperationType string `bson:"operationType"`
		DocumentKey   bson.M `bson:"documentKey"`
	}
	if err := cs.Decode(&ev); err != nil {
		t.Fatal(err)
	}
	if ev.OperationType != "insert" || ev.DocumentKey["_id"] != int32(2) {
		t.Fatalf("got %+v, want insert of _id 2", ev)
	}
}

// The broker supports transactions, and a read_committed consumer sees
// committed records but never aborted ones.
func TestKafkaTransactionReadCommitted(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	topic := fmt.Sprintf("mcdc-smoke-%d", time.Now().UnixNano())

	admin, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	adm := kadm.NewClient(admin)
	if _, err := adm.CreateTopic(ctx, 1, 1, nil, topic); err != nil {
		t.Fatal(err)
	}
	defer adm.DeleteTopics(context.Background(), topic)

	producer, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		kgo.TransactionalID(topic),
		kgo.DefaultProduceTopic(topic),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	for _, step := range []struct {
		value  string
		commit kgo.TransactionEndTry
	}{{"one", kgo.TryCommit}, {"aborted", kgo.TryAbort}, {"two", kgo.TryCommit}} {
		if err := producer.BeginTransaction(); err != nil {
			t.Fatal(err)
		}
		if err := producer.ProduceSync(ctx, kgo.StringRecord(step.value)).FirstErr(); err != nil {
			t.Fatal(err)
		}
		if err := producer.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		if err := producer.EndTransaction(ctx, step.commit); err != nil {
			t.Fatalf("end transaction (%s): %v", step.value, err)
		}
	}

	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()

	var got []string
	for !slices.Contains(got, "two") {
		fetches := consumer.PollFetches(ctx)
		if err := fetches.Err0(); err != nil {
			t.Fatalf("poll: %v (got so far %v)", err, got)
		}
		fetches.EachRecord(func(r *kgo.Record) { got = append(got, string(r.Value)) })
	}
	if want := []string{"one", "two"}; !slices.Equal(got, want) {
		t.Fatalf("read_committed got %v, want %v", got, want)
	}
}

// An idle stream still moves its resume token forward (the server's
// post-batch resume token), which is what heartbeat offsets rely on.
func TestIdleStreamTokenAdvances(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	client, err := mongo.Connect(options.Client().ApplyURI(mongoURI))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Disconnect(ctx)
	db := client.Database("mcdc_smoke")
	watched := fmt.Sprintf("w%d", time.Now().UnixNano())

	cs, err := source.Open(ctx, db, []string{watched}, "update_lookup", source.Start{}, 100*time.Millisecond, true)
	if err != nil {
		t.Fatal(err)
	}
	defer cs.Close(ctx)
	first, err := source.Read(ctx, cs, source.Limits{Events: 10, Bytes: 1 << 20, Wait: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}

	// Writes to an unwatched collection advance the oplog but are filtered out.
	if _, err := db.Collection(watched+"-other").InsertOne(ctx, bson.D{}); err != nil {
		t.Fatal(err)
	}
	for range 50 {
		b, err := source.Read(ctx, cs, source.Limits{Events: 10, Bytes: 1 << 20, Wait: 100 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		if len(b.Events) != 0 {
			t.Fatalf("got %d events from an unwatched collection", len(b.Events))
		}
		if b.Token != nil && !bytes.Equal(b.Token, first.Token) {
			return
		}
	}
	t.Fatal("resume token did not advance on an idle stream")
}
