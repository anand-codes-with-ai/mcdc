//go:build integration

package integration

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// Commits that fail are aborted and replayed from the committed offset:
// read_committed consumers see every event exactly once. Uses franz-go's fake
// Kafka cluster to fail every third EndTxn commit with UNKNOWN_SERVER_ERROR,
// the "outcome unknown" case.
func TestPipelineFailedCommitsAreReplayedOnce(t *testing.T) {
	c, err := kfake.NewCluster(kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var commits, failed atomic.Int32
	c.ControlKey(int16(kmsg.EndTxn), func(req kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		r := req.(*kmsg.EndTxnRequest)
		if !r.Commit || commits.Add(1)%3 != 0 {
			return nil, nil, false
		}
		failed.Add(1)
		resp := r.ResponseKind().(*kmsg.EndTxnResponse)
		resp.Version = r.Version
		resp.ErrorCode = kerr.UnknownServerError.Code
		return resp, nil, true
	})

	e := newEnvOn(t, c.ListenAddrs(), "a")
	e.createTopics()
	r := e.start()
	defer r.stop()
	e.waitStreaming()

	const n = 40
	coll := e.db.Collection("a")
	for id := int32(0); id < n; id++ {
		if _, err := coll.InsertOne(context.Background(), bson.D{{Key: "_id", Value: id}}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond) // spread over several batches
	}
	evs := e.consume(func(evs []event) bool { return len(evs) >= n })
	time.Sleep(3 * time.Second) // give duplicates, if any, time to show up
	evs = e.consume(func(got []event) bool { return len(got) >= len(evs) })

	seen := map[string]int{}
	for _, ev := range evs {
		seen[fmt.Sprint(ev.Key.ID)]++
	}
	for id := 0; id < n; id++ {
		if c := seen[fmt.Sprint(id)]; c != 1 {
			t.Errorf("_id %d seen %d times, want exactly 1", id, c)
		}
	}
	if len(evs) != n {
		t.Errorf("got %d events, want %d", len(evs), n)
	}
	if failed.Load() == 0 {
		t.Fatal("no commit was failed; the test did not exercise the abort path")
	}
	t.Logf("%d of %d commits failed and were replayed", failed.Load(), commits.Load())
}

// A broker that never provides a transaction coordinator (a single broker
// left at the default transaction.state.log.replication.factor=3) makes
// mcdc log why within the startup timeout, instead of waiting silently.
func TestNoTransactionCoordinatorIsExplained(t *testing.T) {
	c, err := kfake.NewCluster(kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.ControlKey(int16(kmsg.FindCoordinator), func(req kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		r := req.(*kmsg.FindCoordinatorRequest)
		if r.CoordinatorType != 1 { // transaction coordinators only
			return nil, nil, false
		}
		resp := r.ResponseKind().(*kmsg.FindCoordinatorResponse)
		resp.Version = r.Version
		resp.ErrorCode = kerr.CoordinatorNotAvailable.Code
		for _, k := range r.CoordinatorKeys {
			resp.Coordinators = append(resp.Coordinators, kmsg.FindCoordinatorResponseCoordinator{Key: k, ErrorCode: kerr.CoordinatorNotAvailable.Code})
		}
		return resp, nil, true
	})

	e := newEnvOn(t, c.ListenAddrs(), "a")
	e.createTopics()
	r := e.start()
	defer r.stop()
	deadline := time.Now().Add(90 * time.Second)
	for !strings.Contains(e.logs.String(), "transaction.state.log.replication.factor") {
		if time.Now().After(deadline) {
			t.Fatalf("no coordinator hint in the logs:\n%s", e.logs.String())
		}
		time.Sleep(time.Second)
	}
}
