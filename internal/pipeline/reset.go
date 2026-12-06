package pipeline

import (
	"context"
	"fmt"
	"slices"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/anand-codes-with-ai/mcdc/internal/config"
	"github.com/anand-codes-with-ai/mcdc/internal/offsets"
)

// ResetOffset deletes the pipeline's committed position, so its next run
// starts like a new pipeline (snapshot: initial copies everything again).
//
// It writes the tombstone with the pipeline's own transactional ID: that
// fences an mcdc still running the pipeline (it stops with a fenced error)
// and aborts its open transaction, so nothing it does later can overwrite
// the reset.
func ResetOffset(ctx context.Context, cfg config.Pipeline) error {
	kopts, err := KafkaOpts(ctx, cfg.Kafka)
	if err != nil {
		return err
	}
	admin, err := kgo.NewClient(kopts...)
	if err != nil {
		return err
	}
	defer admin.Close()
	if err := offsets.EnsureTopic(ctx, kadm.NewClient(admin)); err != nil {
		return err
	}
	kc, err := kgo.NewClient(append(slices.Clip(kopts), kgo.TransactionalID(TransactionalID(cfg.ID)))...)
	if err != nil {
		return err
	}
	defer kc.Close()
	if err := kc.BeginTransaction(); err != nil {
		return err
	}
	if err := kc.ProduceSync(ctx, offsets.Reset(cfg.ID)).FirstErr(); err != nil {
		_ = kc.EndTransaction(ctx, kgo.TryAbort)
		return fmt.Errorf("write tombstone: %w", err)
	}
	if err := kc.EndTransaction(ctx, kgo.TryCommit); err != nil {
		return fmt.Errorf("commit tombstone: %w", err)
	}
	return nil
}
