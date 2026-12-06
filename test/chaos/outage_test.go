//go:build chaos

package chaos

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// pause freezes a compose service (docker pause) and returns a function
// that resumes it; the test cleanup resumes it too.
func pause(t *testing.T, service string) (resume func()) {
	t.Helper()
	compose := func(args ...string) {
		out, err := exec.Command("docker", append([]string{"compose", "-f", "../../deploy/docker-compose.yml"}, args...)...).CombinedOutput()
		if err != nil {
			t.Fatalf("docker compose %v: %v\n%s", args, err, out)
		}
	}
	compose("pause", service)
	paused := true
	resume = func() {
		if paused {
			compose("unpause", service)
			paused = false
		}
	}
	t.Cleanup(resume)
	return resume
}

// mustBeRunning fails the test if mcdc exited during an outage.
func (s *setup) mustBeRunning(p *proc) {
	s.t.Helper()
	select {
	case err := <-p.done:
		s.t.Fatalf("mcdc exited during the outage: %v\n%s", err, s.logTail())
	default:
	}
}

// TestKafkaOutage pauses Redpanda for 40s (longer than mcdc's 30s commit
// timeout) while writers keep MongoDB busy. mcdc must keep running, back off
// and recover, and deliver every mutation exactly once and in order.
func TestKafkaOutage(t *testing.T) {
	s := newSetup(t, "a", "b")
	p := s.start()
	s.waitStreaming()
	stopWriters := s.startWriters()
	time.Sleep(3 * time.Second)
	resume := pause(t, cmp.Or(os.Getenv("MCDC_BROKER_SERVICE"), "redpanda"))
	time.Sleep(40 * time.Second)
	resume()
	time.Sleep(5 * time.Second)
	want := stopWriters()

	total := 0
	for _, ops := range want {
		total += len(ops)
	}
	got, _ := s.readAll(kgo.ReadCommitted(), total, 5*time.Minute)
	s.mustBeRunning(p)
	_, body := s.get("/metrics")
	s.stop(p)
	lost, dup, reordered := compare(t, want, got)
	t.Logf("OUTAGE RESULT: kafka_paused=40s mutations=%d restarts=%v lost=%d duplicated=%d reordered_docs=%d",
		total, metricSum(body, "mcdc_restarts_total"), lost, dup, reordered)
}

// TestMongoOutage pauses MongoDB for 20s between two rounds of writes. mcdc
// must keep running and deliver both rounds exactly once.
func TestMongoOutage(t *testing.T) {
	s := newSetup(t, "a")
	p := s.start()
	s.waitStreaming()
	ctx := context.Background()
	coll := s.mdb.Collection("a")
	const n = 1000
	docs := make([]any, n)
	want := map[string][]string{}
	for i := range n {
		docs[i] = bson.D{{Key: "_id", Value: int32(i)}, {Key: "seq", Value: int32(0)}}
		want[fmt.Sprintf("a/%d", i)] = []string{"i0", "u1"}
	}
	if _, err := coll.InsertMany(ctx, docs); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Second)
	resume := pause(t, "mongo")
	time.Sleep(20 * time.Second)
	resume()
	if _, err := coll.UpdateMany(ctx, bson.D{}, bson.D{{Key: "$set", Value: bson.D{{Key: "seq", Value: int32(1)}}}}); err != nil {
		t.Fatal(err)
	}

	got, _ := s.readAll(kgo.ReadCommitted(), 2*n, 3*time.Minute)
	s.mustBeRunning(p)
	_, body := s.get("/metrics")
	s.stop(p)
	lost, dup, reordered := compare(t, want, got)
	t.Logf("OUTAGE RESULT: mongo_paused=20s mutations=%d restarts=%v lost=%d duplicated=%d reordered_docs=%d",
		2*n, metricSum(body, "mcdc_restarts_total"), lost, dup, reordered)
}
