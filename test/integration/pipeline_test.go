//go:build integration

package integration

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/anand-codes-with-ai/mcdc/internal/config"
	"github.com/anand-codes-with-ai/mcdc/internal/pipeline"
)

// env is one test's isolated pipeline: its own ID, database and topics.
type env struct {
	t     *testing.T
	cfg   config.Pipeline
	db    *mongo.Database
	adm   *kadm.Client
	probe int
	logs  syncBuffer // pipeline log output, also copied to stderr
	kopts []kgo.Opt  // connect to the env's brokers (TLS, SASL)
}

// client returns a Kafka client for the env's brokers with extra options.
func (e *env) client(extra ...kgo.Opt) *kgo.Client {
	e.t.Helper()
	cl, err := kgo.NewClient(append(slices.Clip(e.kopts), extra...)...)
	if err != nil {
		e.t.Fatal(err)
	}
	return cl
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func newEnv(t *testing.T, collections ...string) *env {
	t.Helper()
	return newEnvOn(t, []string{broker}, collections...)
}

// newEnvOn is newEnv against other Kafka brokers, such as a kfake cluster.
func newEnvOn(t *testing.T, brokers []string, collections ...string) *env {
	t.Helper()
	return newEnvKafka(t, config.Kafka{Brokers: brokers}, collections...)
}

// newEnvKafka is newEnv with Kafka connection settings (brokers, TLS, SASL).
func newEnvKafka(t *testing.T, k config.Kafka, collections ...string) *env {
	t.Helper()
	name := fmt.Sprintf("%s-%d", strings.ReplaceAll(strings.ToLower(t.Name()), "/", "-"), time.Now().UnixNano())
	mc, err := mongo.Connect(options.Client().ApplyURI(mongoURI))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { mc.Disconnect(context.Background()) })
	k.TopicPrefix, k.MaxRecordBytes, k.ClientID = name, 1_000_000, "mcdc-test"
	kopts, err := pipeline.KafkaOpts(context.Background(), k)
	if err != nil {
		t.Fatal(err)
	}
	kc, err := kgo.NewClient(kopts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(kc.Close)

	cfg := config.Pipeline{
		ID:            name,
		Mongo:         config.Mongo{URI: mongoURI, Database: "db" + fmt.Sprint(time.Now().UnixNano()), Collections: collections},
		Kafka:         k,
		Format:        "raw",
		Images:        "auto",
		OnHistoryLost: "fail",
		OnOversize:    "fail",
		Snapshot:      "initial",
	}
	return &env{t: t, cfg: cfg, db: mc.Database(cfg.Mongo.Database), adm: kadm.NewClient(kc), kopts: kopts}
}

func (e *env) topic(coll string) string {
	return e.cfg.Kafka.TopicPrefix + "." + e.cfg.Mongo.Database + "." + coll
}

// createTopics creates the data topics and deletes them when the test ends:
// a dev-mode Redpanda has a small partition budget.
func (e *env) createTopics() {
	e.t.Helper()
	topics := make([]string, len(e.cfg.Mongo.Collections))
	for i, c := range e.cfg.Mongo.Collections {
		topics[i] = e.topic(c)
	}
	resp, err := e.adm.CreateTopics(context.Background(), 3, 1, nil, topics...)
	if err == nil {
		err = resp.Error()
	}
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(func() { e.adm.DeleteTopics(context.Background(), topics...) })
}

// run is a pipeline running in the background.
type run struct {
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

func (e *env) start() *run {
	ctx, cancel := context.WithCancel(context.Background())
	r := &run{cancel: cancel, done: make(chan struct{})}
	go func() {
		r.err = pipeline.Run(ctx, e.cfg, slog.New(slog.NewTextHandler(io.MultiWriter(os.Stderr, &e.logs), nil)))
		close(r.done)
	}()
	return r
}

// stop cancels the pipeline and returns Run's error.
func (r *run) stop() error { r.cancel(); <-r.done; return r.err }

// wait returns Run's error once it stops on its own.
func (r *run) wait(t *testing.T) error {
	t.Helper()
	select {
	case <-r.done:
		return r.err
	case <-time.After(30 * time.Second):
		t.Fatal("pipeline did not stop")
		return nil
	}
}

type event struct {
	Op  string `bson:"operationType"`
	Key struct {
		ID any `bson:"_id"`
	} `bson:"documentKey"`
	Full   bson.M `bson:"fullDocument"`
	Update struct {
		Fields bson.M `bson:"updatedFields"`
	} `bson:"updateDescription"`
}

// consume reads all topics of the env from the start until done returns true.
func (e *env) consume(done func([]event) bool) []event {
	e.t.Helper()
	topics := make([]string, len(e.cfg.Mongo.Collections))
	for i, c := range e.cfg.Mongo.Collections {
		topics[i] = e.topic(c)
	}
	cl := e.client(kgo.ConsumeTopics(topics...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchIsolationLevel(kgo.ReadCommitted()), kgo.FetchMaxWait(200*time.Millisecond))
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	var evs []event
	for !done(evs) {
		fetches := cl.PollFetches(ctx)
		if err := fetches.Err0(); err != nil {
			e.t.Fatalf("consume: %v (got %d events)", err, len(evs))
		}
		fetches.EachRecord(func(r *kgo.Record) {
			var ev event
			if err := bson.UnmarshalExtJSON(r.Value, true, &ev); err != nil {
				e.t.Fatalf("decode %s: %v", r.Value, err)
			}
			if !isProbe(ev) {
				evs = append(evs, ev)
			}
		})
	}
	return evs
}

func isProbe(ev event) bool { s, ok := ev.Key.ID.(string); return ok && strings.HasPrefix(s, "probe") }

// waitStreaming inserts probe documents until one comes out of Kafka, which
// proves the change stream is open. Probes are filtered out of consume.
func (e *env) waitStreaming() {
	e.t.Helper()
	coll := e.db.Collection(e.cfg.Mongo.Collections[0])
	cl := e.client(kgo.ConsumeTopics(e.topic(e.cfg.Mongo.Collections[0])),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchIsolationLevel(kgo.ReadCommitted()), kgo.FetchMaxWait(200*time.Millisecond))
	defer cl.Close()
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		e.probe++
		if _, err := coll.InsertOne(context.Background(), bson.D{{Key: "_id", Value: fmt.Sprintf("probe%d", e.probe)}}); err != nil {
			e.t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		fetches := cl.PollFetches(ctx)
		cancel()
		if fetches.NumRecords() > 0 {
			return
		}
	}
	e.t.Fatal("pipeline did not start streaming")
}

// Every insert, update and delete across two collections arrives, and each
// document's events keep their order.
func TestPipelineEndToEnd(t *testing.T) {
	e := newEnv(t, "a", "b")
	e.createTopics()
	r := e.start()
	defer r.stop()
	e.waitStreaming()

	ctx := context.Background()
	want := map[string][]string{} // "coll/_id" -> ops, updates as "u<seq>"
	for _, c := range []string{"a", "b"} {
		coll := e.db.Collection(c)
		for id := int32(0); id < 20; id++ {
			k := fmt.Sprintf("%s/%d", c, id)
			if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: id}, {Key: "seq", Value: int32(0)}}); err != nil {
				t.Fatal(err)
			}
			want[k] = append(want[k], "insert")
			for s := int32(1); s <= 5; s++ {
				if _, err := coll.UpdateByID(ctx, id, bson.D{{Key: "$set", Value: bson.D{{Key: "seq", Value: s}}}}); err != nil {
					t.Fatal(err)
				}
				want[k] = append(want[k], fmt.Sprintf("u%d", s))
			}
			if id%2 == 0 {
				if _, err := coll.DeleteOne(ctx, bson.D{{Key: "_id", Value: id}}); err != nil {
					t.Fatal(err)
				}
				want[k] = append(want[k], "delete")
			}
		}
	}
	total := 0
	for _, ops := range want {
		total += len(ops)
	}

	// One consumer per collection: the collection is in the topic name.
	got := map[string][]string{}
	for _, c := range []string{"a", "b"} {
		sub := &env{t: t, cfg: e.cfg, kopts: e.kopts}
		sub.cfg.Mongo.Collections = []string{c}
		for _, ev := range sub.consume(func(evs []event) bool { return len(evs) >= total/2 }) {
			k := fmt.Sprintf("%s/%v", c, ev.Key.ID)
			op := ev.Op
			if op == "update" {
				op = fmt.Sprintf("u%v", ev.Update.Fields["seq"])
			}
			got[k] = append(got[k], op)
		}
	}
	for k, ops := range want {
		if !slices.Equal(got[k], ops) {
			t.Errorf("%s: got %v, want %v", k, got[k], ops)
		}
	}
	if err := r.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
}

// Writes made while mcdc is down are delivered after restart: the pipeline
// resumes from the saved offset, not from "now".
func TestPipelineRestartResumes(t *testing.T) {
	e := newEnv(t, "a")
	e.createTopics()
	coll := e.db.Collection("a")
	ctx := context.Background()
	insert := func(from, to int32) {
		for id := from; id < to; id++ {
			if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: id}}); err != nil {
				t.Fatal(err)
			}
		}
	}
	seen := func(evs []event) map[any]bool {
		m := map[any]bool{}
		for _, ev := range evs {
			m[ev.Key.ID] = true
		}
		return m
	}

	r := e.start()
	e.waitStreaming()
	insert(0, 50)
	e.consume(func(evs []event) bool { return len(seen(evs)) >= 50 })
	if err := r.stop(); err != nil {
		t.Fatalf("first run: %v", err)
	}

	insert(50, 100) // mcdc is down
	r = e.start()
	defer r.stop()
	evs := e.consume(func(evs []event) bool { return len(seen(evs)) >= 100 })
	if n := len(evs) - 100; n > 0 {
		t.Logf("%d duplicate events after restart (allowed: at-least-once)", n)
	}
}

// A document too large for one Kafka record stops the pipeline with a fatal
// error instead of retrying forever.
func TestPipelineOversizeIsFatal(t *testing.T) {
	e := newEnv(t, "a")
	e.createTopics()
	r := e.start()
	defer r.stop()
	e.waitStreaming()
	if _, err := e.db.Collection("a").InsertOne(context.Background(),
		bson.D{{Key: "_id", Value: "big"}, {Key: "blob", Value: strings.Repeat("x", 1_100_000)}}); err != nil {
		t.Fatal(err)
	}
	err := r.wait(t)
	if _, ok := errors.AsType[*pipeline.Fatal](err); !ok || !strings.Contains(err.Error(), "max_record_bytes") {
		t.Fatalf("want fatal size error, got %v", err)
	}
}

// Missing data topics stop the pipeline at startup.
func TestPipelineMissingTopicIsFatal(t *testing.T) {
	e := newEnv(t, "a")
	err := pipeline.Run(context.Background(), e.cfg, slog.New(slog.NewTextHandler(os.Stderr, nil)))
	if _, ok := errors.AsType[*pipeline.Fatal](err); !ok || !strings.Contains(err.Error(), "missing Kafka topics") {
		t.Fatalf("want fatal missing topic error, got %v", err)
	}
}

// Dropping the database invalidates the stream; the pipeline stops instead of
// restarting into the same invalidate event forever.
func TestPipelineDatabaseDropIsFatal(t *testing.T) {
	e := newEnv(t, "a")
	e.createTopics()
	r := e.start()
	defer r.stop()
	e.waitStreaming()
	if err := e.db.Drop(context.Background()); err != nil {
		t.Fatal(err)
	}
	err := r.wait(t)
	if _, ok := errors.AsType[*pipeline.Fatal](err); !ok || !strings.Contains(err.Error(), "invalidated") {
		t.Fatalf("want fatal invalidate error, got %v", err)
	}
}

// A zombie producer with the pipeline's transactional ID leaves a transaction
// open. The pipeline must not hang behind it, the zombie's records must never
// be visible to read_committed, and the zombie must be fenced.
func TestPipelineFencesZombie(t *testing.T) {
	e := newEnv(t, "a")
	e.createTopics()
	ctx := context.Background()
	zombie, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.TransactionalID(pipeline.TransactionalID(e.cfg.ID)))
	if err != nil {
		t.Fatal(err)
	}
	defer zombie.Close()
	if err := zombie.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	// Not JSON: consume fails the test if this record ever becomes visible.
	if err := zombie.ProduceSync(ctx, &kgo.Record{Topic: e.topic("a"), Value: []byte("zombie")}).FirstErr(); err != nil {
		t.Fatal(err)
	}

	r := e.start()
	defer r.stop()
	e.waitStreaming()
	if _, err := e.db.Collection("a").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}}); err != nil {
		t.Fatal(err)
	}
	e.consume(func(evs []event) bool { return len(evs) >= 1 })

	if err := zombie.EndTransaction(ctx, kgo.TryCommit); err == nil {
		t.Fatal("zombie commit succeeded; want it fenced")
	} else {
		t.Logf("zombie commit failed as expected: %v", err)
	}
}

// Two instances of one pipeline: the newer fences the older, which stops with
// a fatal error instead of fighting over the transactional ID.
func TestPipelineSecondInstanceFencesFirst(t *testing.T) {
	e := newEnv(t, "a")
	e.createTopics()
	first := e.start()
	defer first.stop()
	e.waitStreaming()
	second := e.start()
	defer second.stop()

	coll := e.db.Collection("a")
	for i := int32(0); ; i++ {
		select {
		case <-first.done:
			if _, ok := errors.AsType[*pipeline.Fatal](first.err); !ok || !strings.Contains(first.err.Error(), "fenced") {
				t.Fatalf("first instance: want fatal fenced error, got %v", first.err)
			}
			select {
			case <-second.done:
				t.Fatalf("second instance stopped too: %v", second.err)
			default:
			}
			return
		case <-time.After(200 * time.Millisecond):
		}
		if i > 150 {
			t.Fatal("first instance was not fenced")
		}
		if _, err := coll.InsertOne(context.Background(), bson.D{{Key: "_id", Value: i}}); err != nil {
			t.Fatal(err)
		}
	}
}
