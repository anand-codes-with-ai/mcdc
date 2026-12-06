//go:build integration

package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/anand-codes-with-ai/mcdc/internal/offsets"
	"github.com/anand-codes-with-ai/mcdc/internal/pipeline"
)

// offsets show reads the committed position without disturbing a running
// pipeline; offsets reset fences the running pipeline and makes the next run
// start over with a new snapshot.
func TestOffsetsShowAndReset(t *testing.T) {
	e := newEnv(t, "a")
	e.createTopics()
	ids := e.seed("a", 5)
	ctx := context.Background()

	r := e.start()
	e.waitStreaming()
	got, err := offsets.Peek(ctx, e.kopts, []string{e.cfg.ID})
	if err != nil {
		t.Fatal(err)
	}
	if v := string(got[e.cfg.ID]); !strings.Contains(v, `"resume_token"`) && !strings.Contains(v, `"start_at"`) {
		t.Fatalf("show: got %q", v)
	}
	select {
	case <-r.done:
		t.Fatalf("show disturbed the running pipeline: %v", r.err)
	default:
	}

	if err := pipeline.ResetOffset(ctx, e.cfg); err != nil {
		t.Fatal(err)
	}
	if err := r.wait(t); err == nil || !strings.Contains(err.Error(), "fenced") {
		t.Fatalf("running pipeline: got %v, want fenced", err)
	}
	got, err = offsets.Peek(ctx, e.kopts, []string{e.cfg.ID})
	if err != nil {
		t.Fatal(err)
	}
	if v, ok := got[e.cfg.ID]; !ok || v != nil {
		t.Fatalf("after reset: got %q (present %v), want a tombstone", v, ok)
	}

	r = e.start()
	defer r.stop()
	byID := byKey(e.consume(func(evs []event) bool { return len(evs) >= 2*len(ids) }))
	for _, id := range ids {
		if ops := byID[fmt.Sprint(id)]; fmt.Sprint(ops) != "[read0 read0]" {
			t.Errorf("%v: got %v, want a read from each snapshot", id, ops)
		}
	}
}
