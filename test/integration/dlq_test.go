//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/anand-codes-with-ai/mcdc/internal/envelope"
)

// With on_oversize: dlq, documents too large for Kafka (one in the snapshot,
// one streamed) go to the DLQ topic as small records, in the same
// transactions, and the pipeline keeps running.
func TestOversizeGoesToDLQ(t *testing.T) {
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

	ctx := context.Background()
	coll := e.db.Collection("a")
	big := strings.Repeat("x", 1_100_000)
	if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "big-snap"}, {Key: "blob", Value: big}}); err != nil {
		t.Fatal(err)
	}
	r := e.start()
	defer r.stop()
	e.waitStreaming()
	if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "big-stream"}, {Key: "blob", Value: big}}); err != nil {
		t.Fatal(err)
	}
	if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "small"}}); err != nil {
		t.Fatal(err)
	}

	got := byKey(e.consume(func(evs []event) bool { return len(byKey(evs)["small"]) > 0 }))
	if len(got["big-snap"])+len(got["big-stream"]) != 0 {
		t.Errorf("oversize documents reached the data topic: %v", got)
	}

	cl, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumeTopics(e.cfg.DLQTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.FetchMaxWait(200*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	var dlq []map[string]any
	pctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for len(dlq) < 2 {
		f := cl.PollFetches(pctx)
		if err := f.Err0(); err != nil {
			t.Fatalf("DLQ: %v (got %v)", err, dlq)
		}
		f.EachRecord(func(rec *kgo.Record) {
			var v map[string]any
			if err := json.Unmarshal(rec.Value, &v); err != nil {
				t.Fatalf("DLQ value %s: %v", rec.Value, err)
			}
			dlq = append(dlq, v)
		})
	}
	if dlq[0]["operation"] != "read" || !strings.Contains(dlq[0]["key"].(string), "big-snap") || dlq[0]["cluster_time"] != nil {
		t.Errorf("snapshot DLQ record: %v", dlq[0])
	}
	if dlq[1]["operation"] != "insert" || !strings.Contains(dlq[1]["key"].(string), "big-stream") || dlq[1]["cluster_time"] == nil {
		t.Errorf("stream DLQ record: %v", dlq[1])
	}
	select {
	case <-r.done:
		t.Fatalf("pipeline stopped: %v", r.err)
	default:
	}
}

// A record exactly at the limit (max_record_bytes minus the framing
// allowance) is produced: the allowance covers franz-go's batch framing.
func TestRecordAtLimitIsProduced(t *testing.T) {
	e := newEnv(t, "a")
	e.cfg.Kafka.MaxRecordBytes = 200_000
	e.createTopics()
	doc := func(n int) bson.Raw {
		b, _ := bson.Marshal(bson.D{{Key: "_id", Value: "edge"}, {Key: "blob", Value: strings.Repeat("x", n)}})
		return b
	}
	// Size the blob so the raw read event is exactly at the limit.
	size := func(n int) int {
		k, v, err := envelope.RawRead(e.cfg.Mongo.Database, "a", doc(n))
		if err != nil {
			t.Fatal(err)
		}
		return len(k) + len(v)
	}
	n := 200_000 - 256 - (size(0))
	if got := size(n); got != 200_000-256 {
		t.Fatalf("sizing: %d", got)
	}
	if _, err := e.db.Collection("a").InsertOne(context.Background(), doc(n)); err != nil {
		t.Fatal(err)
	}
	r := e.start()
	defer r.stop()
	got := byKey(e.consume(func(evs []event) bool { return len(byKey(evs)["edge"]) > 0 }))
	if len(got["edge"]) != 1 {
		t.Fatalf("edge document: %v", got["edge"])
	}
}
