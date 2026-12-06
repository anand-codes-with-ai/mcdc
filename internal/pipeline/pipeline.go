// Package pipeline runs one MongoDB to Kafka pipeline with exactly-once
// delivery into Kafka, for consumers that read with isolation.level=read_committed.
//
// Each run of the pipeline:
//  1. creates a transactional producer and commits a marker record. This
//     fences any older producer with the same transactional ID (a zombie) and
//     aborts its open transaction.
//  2. reads the latest committed resume token from the offsets topic, up to
//     the marker.
//  3. opens the change stream after that token, and for each batch commits the
//     data records and the batch's token in one Kafka transaction.
//
// Any Kafka error, including a commit whose outcome is unknown, ends the run.
// The next run starts again at step 1, so the stream always restarts from
// what Kafka actually committed, never from memory.
package pipeline

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/anand-codes-with-ai/mcdc/internal/config"
	"github.com/anand-codes-with-ai/mcdc/internal/envelope"
	"github.com/anand-codes-with-ai/mcdc/internal/metrics"
	"github.com/anand-codes-with-ai/mcdc/internal/offsets"
	"github.com/anand-codes-with-ai/mcdc/internal/source"
)

// ponytail: fixed tuning values; move to config when someone needs to change them.
const (
	// One transaction per batch. Under a burst, batches fill to these limits,
	// which spreads the commit cost over many events. The byte limit bounds
	// memory and keeps a commit well inside the 40s transaction timeout.
	batchMaxEvents = 5000
	batchMaxBytes  = 8 << 20 // BSON bytes; canonical JSON is up to about twice that
	batchMaxWait   = 100 * time.Millisecond
	heartbeat      = 10 * time.Second
	progressEvery  = 30 * time.Second
	// recordOverhead is room for Kafka's record and batch framing: a record
	// that passes the size check also fits in a batch of max_record_bytes.
	recordOverhead = 256
	backoffMin     = time.Second
	backoffMax     = 30 * time.Second
	commitTimeout  = 30 * time.Second
)

// Fatal marks errors that restarting cannot fix. Run returns them.
type Fatal struct{ Err error }

func (f *Fatal) Error() string { return f.Err.Error() }
func (f *Fatal) Unwrap() error { return f.Err }

func fatalf(format string, args ...any) error { return &Fatal{fmt.Errorf(format, args...)} }

// Version is mcdc's version, set by main. Debezium events carry it as
// source.version.
var Version = "dev"

func (p *pipeline) debezium() envelope.Debezium {
	return envelope.Debezium{Prefix: p.cfg.Kafka.TopicPrefix, DB: p.cfg.Mongo.Database,
		Schemas: *p.cfg.Debezium.Schemas, Version: "mcdc-" + Version}
}

// TransactionalID is the Kafka transactional.id of a pipeline. Renaming a
// pipeline therefore makes it a new pipeline with no saved offset.
func TransactionalID(pipelineID string) string { return "mcdc-" + pipelineID }

// Run runs the pipeline until ctx is done or a fatal error happens. Other
// errors restart it from the committed offset with backoff.
func Run(ctx context.Context, cfg config.Pipeline, log *slog.Logger) error {
	log = log.With("pipeline", cfg.ID)

	mc, err := mongo.Connect(options.Client().ApplyURI(cfg.Mongo.URI))
	if err != nil {
		return &Fatal{fmt.Errorf("mongo: %w", err)}
	}
	defer mc.Disconnect(context.WithoutCancel(ctx))

	kopts, err := KafkaOpts(ctx, cfg.Kafka)
	if err != nil {
		return &Fatal{fmt.Errorf("kafka: %w", err)}
	}
	admin, err := kgo.NewClient(kopts...)
	if err != nil {
		return &Fatal{fmt.Errorf("kafka: %w", err)}
	}
	defer admin.Close()

	p := &pipeline{cfg: cfg, log: log, db: mc.Database(cfg.Mongo.Database), adm: kadm.NewClient(admin), kopts: kopts}
	metrics.Start(cfg.ID)
	backoff := backoffMin
	for {
		progressed, err := p.runOnce(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if msg := authError(err); msg != "" {
			return &Fatal{fmt.Errorf("kafka: %s: %w", msg, err)}
		}
		if _, ok := errors.AsType[*Fatal](err); ok {
			return err
		}
		if progressed {
			backoff = backoffMin
		}
		metrics.Restarts.WithLabelValues(cfg.ID).Inc()
		log.Warn("pipeline error, restarting from committed offset", "err", err, "backoff", backoff)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, backoffMax)
	}
}

type pipeline struct {
	cfg config.Pipeline
	log *slog.Logger
	db  *mongo.Database
	adm *kadm.Client
	// kopts connect to the brokers (TLS, SASL); every Kafka client uses them.
	kopts []kgo.Opt
}

func (p *pipeline) topic(coll string) string {
	return p.cfg.Kafka.TopicPrefix + "." + p.cfg.Mongo.Database + "." + coll
}

// checkTopics fails if a data topic is missing. Creating topics here would
// pick partition counts for the user, and partitions decide key ordering.
func (p *pipeline) checkTopics(ctx context.Context) error {
	topics := make([]string, len(p.cfg.Mongo.Collections))
	for i, c := range p.cfg.Mongo.Collections {
		topics[i] = p.topic(c)
	}
	if p.cfg.OnOversize == "dlq" {
		topics = append(topics, p.cfg.DLQTopic)
	}
	details, err := p.adm.ListTopics(ctx, topics...)
	if err != nil {
		return fmt.Errorf("list topics: %w", err)
	}
	var missing []string
	for _, t := range topics {
		if !details.Has(t) {
			missing = append(missing, t)
		}
	}
	if len(missing) > 0 {
		return fatalf("missing Kafka topics %v: create them first (mcdc does not choose partition counts)", missing)
	}
	return nil
}

// runOnce runs from the committed offset until an error. progressed reports
// whether at least one transaction was committed after the startup marker.
func (p *pipeline) runOnce(ctx context.Context) (progressed bool, err error) {
	if err := offsets.EnsureTopic(ctx, p.adm); err != nil {
		return false, err
	}
	if err := p.checkTopics(ctx); err != nil {
		return false, err
	}

	// A new producer for every run: its InitProducerID bumps the epoch, which
	// fences older producers and aborts any transaction left open by a
	// crashed or failed run. Abort errors on the old producer don't matter.
	kc, err := kgo.NewClient(append(slices.Clip(p.kopts),
		kgo.TransactionalID(TransactionalID(p.cfg.ID)),
		// Batches must fit the broker's limit, which is what max_record_bytes is.
		kgo.ProducerBatchMaxBytes(int32(p.cfg.Kafka.MaxRecordBytes)),
		// ProduceSync hands over a whole batch at once, so lingering only
		// adds latency to every transaction (franz-go defaults to 10ms).
		kgo.ProducerLinger(0),
	)...)
	if err != nil {
		return false, &Fatal{fmt.Errorf("kafka: %w", err)}
	}
	defer kc.Close()

	marker := offsets.Marker(p.cfg.ID, time.Now())
	// Bounded: a broker that cannot host transactions makes franz-go wait
	// for a transaction coordinator forever, with nothing in the logs.
	mctx, cancel := context.WithTimeout(ctx, commitTimeout)
	err = p.commit(mctx, kc, []*kgo.Record{marker})
	cancel()
	if err != nil {
		if ctx.Err() == nil && (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, kerr.CoordinatorNotAvailable)) {
			err = fmt.Errorf("%w; Kafka did not provide a transaction coordinator. On a cluster with fewer than 3 brokers, "+
				"set transaction.state.log.replication.factor and transaction.state.log.min.isr on the brokers to at most "+
				"the broker count; also check the brokers allow transactions for transactional.id %s", err, TransactionalID(p.cfg.ID))
		}
		return false, fmt.Errorf("startup transaction: %w", err)
	}
	st, err := offsets.Load(ctx, p.kopts, p.cfg.ID, marker.Offset)
	if err != nil {
		return false, err
	}
	st, err = p.reconcile(st)
	if err != nil {
		return false, err
	}
	if st.Snapshot != nil {
		next, err := p.snapshot(ctx, kc, *st)
		if err != nil {
			return progressed, p.classify(err)
		}
		st, progressed = &next, true
	}

	err = p.stream(ctx, kc, *st, &progressed)
	if source.IsHistoryLost(err) && p.cfg.OnHistoryLost == "resnapshot" {
		p.log.Warn("resume point is no longer in the oplog (ChangeStreamHistoryLost): resetting the offset and snapshotting again", "err", err)
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
		defer cancel()
		if err := p.commit(cctx, kc, []*kgo.Record{offsets.Reset(p.cfg.ID)}); err != nil {
			return progressed, err
		}
		return progressed, errors.New("offset reset for a new snapshot")
	}
	return progressed, p.classify(err)
}

// reconcile compares the committed state with the config and returns what to
// do: a nil state starts the initial snapshot (or streams from now), and
// collections added to the config since the state was written get a
// snapshot of their own. Removed collections are simply no longer streamed.
func (p *pipeline) reconcile(st *offsets.State) (*offsets.State, error) {
	cfg := p.cfg.Mongo
	if st == nil {
		if p.cfg.Snapshot == "initial" {
			return &offsets.State{Snapshot: &offsets.Snapshot{PointInTime: true}}, nil
		}
		p.log.Warn("no committed offset and snapshot: never: streaming from now")
		return &offsets.State{Database: cfg.Database, Collections: cfg.Collections}, nil
	}
	if st.Database != "" && st.Database != cfg.Database {
		return nil, fatalf("pipeline %q streamed database %q and the config now says %q: "+
			"use a new pipeline id for a different database", p.cfg.ID, st.Database, cfg.Database)
	}
	if st.Token == nil && st.StartAt == nil {
		return st, nil // initial snapshot in progress: it reads the config itself
	}
	if st.Collections == nil {
		// Written by mcdc v0.1, which did not record its collections.
		p.log.Info("offset from mcdc v0.1: assuming it covers the configured collections", "collections", cfg.Collections)
		st.Database, st.Collections = cfg.Database, cfg.Collections
		return st, nil
	}
	if gone := added(st.Collections, cfg.Collections); len(gone) > 0 {
		p.log.Info("collections removed from the config: no longer streamed", "collections", gone)
	}
	add := added(cfg.Collections, st.Collections)
	switch {
	case len(add) == 0:
		if st.Snapshot != nil {
			p.log.Info("collections being snapshotted were removed from the config: snapshot cancelled")
			st.Snapshot = nil
		}
		st.Collections = cfg.Collections
	case p.cfg.Snapshot == "never":
		p.log.Warn("collections added to the config; snapshot: never, so their existing documents are not copied", "collections", add)
		st.Snapshot, st.Collections = nil, cfg.Collections
	case st.Snapshot == nil:
		p.log.Info("collections added to the config: snapshotting them, then streaming continues", "collections", add)
		st.Snapshot = &offsets.Snapshot{PointInTime: true}
	}
	return st, nil
}

// stream reads the change stream from st's position and commits each batch
// with its resume token. It sets *progressed after each commit.
func (p *pipeline) stream(ctx context.Context, kc *kgo.Client, st offsets.State, progressed *bool) error {
	start := source.Start{Token: st.Token, At: st.StartAt}
	skip := st.Skip
	images, err := source.Images(ctx, p.db, p.cfg.Mongo.Collections, p.cfg.Images)
	if err != nil {
		return err
	}
	split, err := source.SplitSupported(ctx, p.db)
	if err != nil {
		return err
	}
	cs, err := source.Open(ctx, p.db, p.cfg.Mongo.Collections, images, start, batchMaxWait, split)
	if err != nil {
		return err
	}
	defer cs.Close(context.WithoutCancel(ctx))
	p.log.Info("streaming", "images", images, "split_large_events", split, "resumed", start.Token != nil, "after_snapshot", start.At != nil,
		"transactional_id", TransactionalID(p.cfg.ID))

	// Read ahead: the next batch is read from Mongo while the current one is
	// encoded and committed, so a burst is not limited by the sum of both.
	// If a commit fails, the batch read ahead is discarded with the rest of
	// the run; the next run restarts from what Kafka committed.
	batches := make(chan readResult, 1)
	rctx, stopReading := context.WithCancel(ctx)
	defer func() {
		stopReading()
		for range batches { // wait for the reader to stop using cs
		}
	}()
	go readBatches(rctx, cs, batches)

	saved, savedAt := start.Token, time.Now()
	prog := progress{since: time.Now()}
	for r := range batches {
		b, err := r.batch, r.err
		if err != nil {
			return err
		}
		if len(b.Events) == 0 && (b.Token == nil || bytes.Equal(b.Token, saved) || time.Since(savedAt) < heartbeat) {
			continue
		}
		recs, nextSkip, err := p.records(b, skip)
		if err != nil {
			return err
		}
		// Finish the batch even during shutdown: an aborted batch is replayed
		// on restart, so this only saves work.
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
		err = p.commit(cctx, kc, recs)
		cancel()
		if err != nil {
			return err
		}
		saved, savedAt, skip, *progressed = b.Token, time.Now(), nextSkip, true
		p.observe(b.Events)
		prog.add(p.log, b.Events)
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return ctx.Err()
}

type readResult struct {
	batch source.Batch
	err   error
}

// readBatches reads batches into out until an error or ctx is done, then
// closes out. It is the only user of cs while it runs.
func readBatches(ctx context.Context, cs *mongo.ChangeStream, out chan<- readResult) {
	defer close(out)
	lim := source.Limits{Events: batchMaxEvents, Bytes: batchMaxBytes, Wait: batchMaxWait}
	for {
		b, err := source.Read(ctx, cs, lim)
		select {
		case out <- readResult{b, err}:
		case <-ctx.Done():
			return
		}
		if err != nil {
			return
		}
	}
}

// commit produces recs in one transaction and commits it. On any error it
// aborts on a best-effort basis and returns the error; the caller then
// discards the producer.
func (p *pipeline) commit(ctx context.Context, kc *kgo.Client, recs []*kgo.Record) (err error) {
	start := time.Now()
	defer func() {
		result := "committed"
		if err != nil {
			result = "failed"
		} else {
			metrics.CommitSeconds.WithLabelValues(p.cfg.ID).Observe(time.Since(start).Seconds())
			metrics.Committed(p.cfg.ID)
		}
		metrics.Transactions.WithLabelValues(p.cfg.ID, result).Inc()
	}()
	if err := kc.BeginTransaction(); err != nil {
		return kafkaErr("begin transaction", err)
	}
	// ProduceSync waits for every record, so all are flushed before the
	// commit (EndTransaction does not flush).
	if err := kc.ProduceSync(ctx, recs...).FirstErr(); err != nil {
		abort(ctx, kc)
		return kafkaErr("produce", err)
	}
	crashPoint()
	if err := kc.EndTransaction(ctx, kgo.TryCommit); err != nil {
		// The outcome may be unknown. That is safe: the next run fences this
		// producer and reads what was actually committed.
		abort(ctx, kc)
		return kafkaErr("commit", err)
	}
	return nil
}

func abort(ctx context.Context, kc *kgo.Client) {
	_ = kc.AbortBufferedRecords(ctx)
	_ = kc.EndTransaction(ctx, kgo.TryAbort)
}

// authError names errors that retrying cannot fix: bad credentials or a
// broker certificate that is not trusted. "" for anything else.
func authError(err error) string {
	var cv *tls.CertificateVerificationError
	switch {
	case err == nil:
		return ""
	case errors.Is(err, kerr.SaslAuthenticationFailed):
		return "SASL authentication failed: check kafka.sasl"
	case errors.As(err, &cv):
		return "the broker's TLS certificate is not trusted: check kafka.tls.ca_file"
	}
	return ""
}

func kafkaErr(op string, err error) error {
	switch {
	case errors.Is(err, kerr.MessageTooLarge):
		return &Fatal{fmt.Errorf("%s: %w", op, err)}
	case errors.Is(err, kerr.ProducerFenced), errors.Is(err, kerr.InvalidProducerEpoch):
		return &Fatal{fmt.Errorf("%s: fenced by a newer producer with the same transactional ID; "+
			"is another mcdc running this pipeline? %w", op, err)}
	}
	return fmt.Errorf("%s: %w", op, err)
}

// records encodes a batch and appends the batch's offsets record. Events of a
// collection in skip at or before its time are dropped: a snapshot already
// holds them. It returns skip without the entries the stream has passed.
func (p *pipeline) records(b source.Batch, skip map[string]bson.Timestamp) ([]*kgo.Record, map[string]bson.Timestamp, error) {
	recs := make([]*kgo.Record, 0, len(b.Events)+1)
	for _, ev := range b.Events {
		// A database-level stream is invalidated only when the database is
		// dropped or renamed. Restarting would hit the same event again.
		if op, _ := ev.Lookup("operationType").StringValueOK(); op == "invalidate" {
			return nil, nil, fatalf("change stream invalidated: database %q was dropped or renamed", p.cfg.Mongo.Database)
		}
		coll, _ := ev.Lookup("ns", "coll").StringValueOK()
		if !slices.Contains(p.cfg.Mongo.Collections, coll) {
			return nil, nil, fmt.Errorf("event for unexpected collection %q", coll)
		}
		var key, val []byte
		var err error
		if p.cfg.Format == "debezium" {
			key, val, err = p.debezium().Change(ev, time.Now())
		} else {
			key, val, err = envelope.Raw(ev)
		}
		if err != nil {
			return nil, nil, err
		}
		op, _ := ev.Lookup("operationType").StringValueOK()
		t, i, _ := ev.Lookup("clusterTime").TimestampOK()
		if at, ok := skip[coll]; ok && !(bson.Timestamp{T: t, I: i}).After(at) {
			continue
		}
		rec, err := p.dataRecord(coll, op, &bson.Timestamp{T: t, I: i}, key, val)
		if err != nil {
			return nil, nil, err
		}
		recs = append(recs, rec)
		if op == "delete" && p.cfg.Format == "debezium" && *p.cfg.Debezium.Tombstones {
			// A tombstone lets log compaction drop the deleted document's records.
			recs = append(recs, &kgo.Record{Topic: p.topic(coll), Key: key})
		}
	}
	// Events come in cluster time order, so once one is past a skip time no
	// later event is at or before it.
	if n := len(b.Events); n > 0 && len(skip) > 0 {
		t, i, _ := b.Events[n-1].Lookup("clusterTime").TimestampOK()
		last := bson.Timestamp{T: t, I: i}
		skip = maps.Clone(skip)
		maps.DeleteFunc(skip, func(_ string, at bson.Timestamp) bool { return last.After(at) })
		if len(skip) == 0 {
			skip = nil
		}
	}
	st := offsets.State{Token: b.Token, Database: p.cfg.Mongo.Database, Collections: p.cfg.Mongo.Collections, Skip: skip}
	off, err := offsets.Record(p.cfg.ID, st, time.Now())
	if err != nil {
		return nil, nil, err
	}
	return append(recs, off), skip, nil
}

// dlqValue is the record sent to dlq_topic in place of an event too large for
// Kafka. It names the document; the event itself is what did not fit.
type dlqValue struct {
	Pipeline    string   `json:"pipeline"`
	Database    string   `json:"database"`
	Collection  string   `json:"collection"`
	Operation   string   `json:"operation"`
	Key         string   `json:"key"`
	ClusterTime *dlqTime `json:"cluster_time,omitempty"`
	Bytes       int      `json:"bytes"`
	Limit       int      `json:"limit"`
	Reason      string   `json:"reason"`
}

type dlqTime struct {
	T uint32 `json:"t"`
	I uint32 `json:"i"`
}

// dataRecord returns the record for an encoded event. If it does not fit in
// max_record_bytes it either fails (on_oversize: fail) or returns a small
// record for dlq_topic instead, committed in the same transaction.
// clusterTime is nil for snapshot reads.
func (p *pipeline) dataRecord(coll, op string, clusterTime *bson.Timestamp, key, val []byte) (*kgo.Record, error) {
	n, limit := len(key)+len(val), p.cfg.Kafka.MaxRecordBytes
	if n+recordOverhead <= limit {
		return &kgo.Record{Topic: p.topic(coll), Key: key, Value: val}, nil
	}
	if p.cfg.OnOversize != "dlq" {
		return nil, fatalf("%s event in %s for key %s is %d bytes, over kafka.max_record_bytes (%d) minus %d bytes of framing; "+
			"raise the limit or set on_oversize: dlq", op, coll, key, n, limit, recordOverhead)
	}
	dv := dlqValue{
		Pipeline: p.cfg.ID, Database: p.cfg.Mongo.Database, Collection: coll, Operation: op, Key: string(key),
		Bytes: n, Limit: limit, Reason: "event larger than kafka.max_record_bytes",
	}
	if clusterTime != nil {
		dv.ClusterTime = &dlqTime{clusterTime.T, clusterTime.I}
	}
	v, err := json.Marshal(dv)
	if err != nil {
		return nil, err
	}
	metrics.DLQRecords.WithLabelValues(p.cfg.ID, coll).Inc()
	p.log.Warn("event too large for Kafka: sent to the DLQ topic", "collection", coll, "op", op, "key", string(key), "bytes", n, "dlq_topic", p.cfg.DLQTopic)
	return &kgo.Record{Topic: p.cfg.DLQTopic, Key: key, Value: v}, nil
}

// observe records committed change events in the metrics.
func (p *pipeline) observe(evs []bson.Raw) {
	if len(evs) == 0 {
		metrics.Lag.WithLabelValues(p.cfg.ID).Set(0) // a heartbeat: caught up
		return
	}
	for _, ev := range evs {
		coll, _ := ev.Lookup("ns", "coll").StringValueOK()
		op, _ := ev.Lookup("operationType").StringValueOK()
		metrics.Events.WithLabelValues(p.cfg.ID, coll, op).Inc()
	}
	metrics.BatchEvents.WithLabelValues(p.cfg.ID).Observe(float64(len(evs)))
	if wall, ok := evs[len(evs)-1].Lookup("wallTime").DateTimeOK(); ok {
		metrics.Lag.WithLabelValues(p.cfg.ID).Set(time.Since(time.UnixMilli(wall)).Seconds())
	}
}

func (p *pipeline) classify(err error) error {
	if err == nil {
		return nil
	}
	if source.IsTooLarge(err) {
		return &Fatal{fmt.Errorf("a change event is over MongoDB's 16 MB limit and could not be split "+
			"(splitting needs MongoDB 7.0+ or 6.0.9+, and no single field over 16 MB); "+
			"images: update_lookup makes events smaller: %w", err)}
	}
	if source.IsHistoryLost(err) {
		return &Fatal{fmt.Errorf("committed resume token is no longer in the oplog (ChangeStreamHistoryLost); "+
			"run `mcdc offsets reset -pipeline %s` to start over (with snapshot: initial it copies everything again), "+
			"or set on_history_lost: resnapshot: %w", p.cfg.ID, err)}
	}
	return err
}

// progress logs throughput and lag every progressEvery. Lag is the age of the
// last committed event, so it grows when mcdc falls behind a burst.
type progress struct {
	since  time.Time
	events int
}

func (pr *progress) add(log *slog.Logger, evs []bson.Raw) {
	pr.events += len(evs)
	elapsed := time.Since(pr.since)
	if elapsed < progressEvery {
		return
	}
	attrs := []any{"events", pr.events, "events_per_sec", int(float64(pr.events) / elapsed.Seconds())}
	if len(evs) > 0 {
		if t, _, ok := evs[len(evs)-1].Lookup("clusterTime").TimestampOK(); ok {
			attrs = append(attrs, "lag", time.Since(time.Unix(int64(t), 0)).Round(time.Second))
		}
	}
	log.Info("progress", attrs...)
	*pr = progress{since: time.Now()}
}
