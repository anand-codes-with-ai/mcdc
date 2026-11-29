// Package pipeline runs one MongoDB to Kafka pipeline with at-least-once delivery.
//
// Loop: load the saved resume token, open the change stream after it, read a
// batch, produce it and wait for every ack, then save the batch's token. A
// crash between produce and save replays the batch: duplicates, never loss.
package pipeline

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/anand-codes-with-ai/mcdc/internal/config"
	"github.com/anand-codes-with-ai/mcdc/internal/envelope"
	"github.com/anand-codes-with-ai/mcdc/internal/offsets"
	"github.com/anand-codes-with-ai/mcdc/internal/source"
)

// ponytail: fixed tuning values; move to config when someone needs to change them.
const (
	batchMaxEvents = 1000
	batchMaxWait   = 100 * time.Millisecond
	heartbeat      = 10 * time.Second
	// maxRecordBytes stays under franz-go's default ProducerBatchMaxBytes
	// (1,000,012) and the common 1 MiB broker limit.
	maxRecordBytes = 1_000_000
	backoffMin     = time.Second
	backoffMax     = 30 * time.Second
	flushTimeout   = 30 * time.Second
)

// Fatal marks errors that restarting cannot fix. Run returns them.
type Fatal struct{ Err error }

func (f *Fatal) Error() string { return f.Err.Error() }
func (f *Fatal) Unwrap() error { return f.Err }

func fatalf(format string, args ...any) error { return &Fatal{fmt.Errorf(format, args...)} }

// Run runs the pipeline until ctx is done or a fatal error happens. Other
// errors restart it from the saved offset with backoff.
func Run(ctx context.Context, cfg config.Pipeline, log *slog.Logger) error {
	log = log.With("pipeline", cfg.ID)

	mc, err := mongo.Connect(options.Client().ApplyURI(cfg.Mongo.URI))
	if err != nil {
		return &Fatal{fmt.Errorf("mongo: %w", err)}
	}
	defer mc.Disconnect(context.WithoutCancel(ctx))

	kc, err := kgo.NewClient(kgo.SeedBrokers(cfg.Kafka.Brokers...))
	if err != nil {
		return &Fatal{fmt.Errorf("kafka: %w", err)}
	}
	defer kc.Close()

	p := &pipeline{cfg: cfg, log: log, db: mc.Database(cfg.Mongo.Database), kc: kc, adm: kadm.NewClient(kc)}
	backoff := backoffMin
	for {
		progressed, err := p.runOnce(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if _, ok := errors.AsType[*Fatal](err); ok {
			return err
		}
		if progressed {
			backoff = backoffMin
		}
		log.Warn("pipeline error, restarting from saved offset", "err", err, "backoff", backoff)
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
	kc  *kgo.Client
	adm *kadm.Client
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

// runOnce runs from the saved offset until an error. progressed reports
// whether at least one batch or heartbeat was saved.
func (p *pipeline) runOnce(ctx context.Context) (progressed bool, err error) {
	if err := offsets.EnsureTopic(ctx, p.adm); err != nil {
		return false, err
	}
	if err := p.checkTopics(ctx); err != nil {
		return false, err
	}
	token, err := offsets.Load(ctx, p.adm, p.cfg.Kafka.Brokers, p.cfg.ID)
	if err != nil {
		return false, err
	}
	images, err := source.Images(ctx, p.db, p.cfg.Mongo.Collections, p.cfg.Images)
	if err != nil {
		return false, err
	}
	if token == nil {
		p.log.Warn("no saved offset: starting from now (initial snapshot is not implemented yet)")
	}
	cs, err := source.Open(ctx, p.db, p.cfg.Mongo.Collections, images, token, batchMaxWait)
	if err != nil {
		return false, p.classify(err)
	}
	defer cs.Close(context.WithoutCancel(ctx))
	p.log.Info("streaming", "images", images, "resumed", token != nil)

	saved, savedAt := token, time.Now()
	for {
		b, err := source.Read(ctx, cs, batchMaxEvents, batchMaxWait)
		if err != nil {
			return progressed, p.classify(err)
		}
		if len(b.Events) == 0 && (b.Token == nil || bytes.Equal(b.Token, saved) || time.Since(savedAt) < heartbeat) {
			continue
		}
		recs, err := p.records(b)
		if err != nil {
			return progressed, err
		}
		// Finish the batch even during shutdown: fewer duplicates on restart.
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), flushTimeout)
		err = p.produce(fctx, recs)
		cancel()
		if err != nil {
			return progressed, err
		}
		saved, savedAt, progressed = b.Token, time.Now(), true
		if ctx.Err() != nil {
			return progressed, ctx.Err()
		}
	}
}

// records encodes a batch and appends the offsets record last.
func (p *pipeline) records(b source.Batch) ([]*kgo.Record, error) {
	recs := make([]*kgo.Record, 0, len(b.Events)+1)
	for _, ev := range b.Events {
		// A database-level stream is invalidated only when the database is
		// dropped or renamed. Restarting would hit the same event again.
		if op, _ := ev.Lookup("operationType").StringValueOK(); op == "invalidate" {
			return nil, fatalf("change stream invalidated: database %q was dropped or renamed", p.cfg.Mongo.Database)
		}
		coll, _ := ev.Lookup("ns", "coll").StringValueOK()
		if !slices.Contains(p.cfg.Mongo.Collections, coll) {
			return nil, fmt.Errorf("event for unexpected collection %q", coll)
		}
		key, val, err := envelope.Raw(ev)
		if err != nil {
			return nil, err
		}
		if n := len(key) + len(val); n > maxRecordBytes {
			return nil, fatalf("event for %s _id %s is %d bytes, over the %d byte limit", coll, key, n, maxRecordBytes)
		}
		recs = append(recs, &kgo.Record{Topic: p.topic(coll), Key: key, Value: val})
	}
	off, err := offsets.Record(p.cfg.ID, b.Token, time.Now())
	if err != nil {
		return nil, err
	}
	return append(recs, off), nil
}

// produce sends the data records, waits for every ack, and only then sends
// the offsets record. The offset never gets ahead of the data.
func (p *pipeline) produce(ctx context.Context, recs []*kgo.Record) error {
	data, off := recs[:len(recs)-1], recs[len(recs)-1]
	if err := p.kc.ProduceSync(ctx, data...).FirstErr(); err != nil {
		if errors.Is(err, kerr.MessageTooLarge) {
			return &Fatal{fmt.Errorf("produce: %w", err)}
		}
		return fmt.Errorf("produce: %w", err)
	}
	if err := p.kc.ProduceSync(ctx, off).FirstErr(); err != nil {
		return fmt.Errorf("save offset: %w", err)
	}
	return nil
}

func (p *pipeline) classify(err error) error {
	if source.IsHistoryLost(err) {
		return &Fatal{fmt.Errorf("saved resume token is no longer in the oplog (ChangeStreamHistoryLost); "+
			"delete the offset for pipeline %q to restart from now, or re-snapshot: %w", p.cfg.ID, err)}
	}
	return err
}
