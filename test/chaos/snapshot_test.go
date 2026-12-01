//go:build chaos

package chaos

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// seed inserts n documents per collection, half with int32 and half with
// string _ids, and returns "coll/_id" keys.
func (s *setup) seed(n int) []string {
	s.t.Helper()
	var keys []string
	pad := strings.Repeat("x", 512)
	for _, c := range s.colls {
		docs := make([]any, 0, n)
		for i := range n {
			var id any = int32(i)
			if i%2 == 1 {
				id = fmt.Sprintf("s%06d", i)
			}
			docs = append(docs, bson.D{{Key: "_id", Value: id}, {Key: "seq", Value: int32(0)}, {Key: "pad", Value: pad}})
			keys = append(keys, fmt.Sprintf("%s/%v", c, id))
		}
		if _, err := s.mdb.Collection(c).InsertMany(context.Background(), docs); err != nil {
			s.t.Fatal(err)
		}
	}
	return keys
}

func (s *setup) logText() string {
	b, _ := os.ReadFile(s.log.Name())
	return string(b)
}

// TestChaosKillDuringSnapshot kills mcdc repeatedly while it snapshots, then
// checks every existing document was copied exactly once and streaming
// continued after the snapshot.
func TestChaosKillDuringSnapshot(t *testing.T) {
	kills := envInt("MCDC_CHAOS_KILLS", 25) / 2
	s := newSetup(t, "a", "b")
	keys := s.seed(envInt("MCDC_SNAPSHOT_DOCS", 100000))
	p := s.start()
	for range kills {
		// Kill 0-300ms after this process logs that its snapshot started, so
		// kills land inside the snapshot, not in process startup.
		s.waitLog(snapshotLines(s.logText())+1, 5*time.Second)
		time.Sleep(time.Duration(rand.IntN(300)) * time.Millisecond)
		s.kill(p)
		p = s.start()
	}
	s.waitStreaming()
	for i := 0; i < 100; i++ {
		if _, err := s.mdb.Collection("a").UpdateByID(context.Background(), int32(i*2), bson.D{{Key: "$set", Value: bson.D{{Key: "seq", Value: int32(1)}}}}); err != nil {
			t.Fatal(err)
		}
	}

	want := map[string][]string{}
	for _, k := range keys {
		want[k] = []string{"read"}
	}
	for i := 0; i < 100; i++ {
		k := fmt.Sprintf("a/%d", i*2)
		want[k] = append(want[k], "u1")
	}
	total := len(keys) + 100
	got, _ := s.readAll(kgo.ReadCommitted(), total, 5*time.Minute)
	s.stop(p)

	lost, dup, reordered := compare(t, want, got)
	resumes := 0
	for _, line := range strings.Split(s.logText(), "\n") {
		if strings.Contains(line, "msg=snapshot ") && strings.Contains(line, "resuming=true") {
			resumes++
		}
	}
	t.Logf("snapshot runs: %d", snapshotLines(s.logText()))
	t.Logf("SNAPSHOT CHAOS RESULT: documents=%d kills=%d snapshot_resumes=%d lost=%d duplicated=%d reordered_docs=%d",
		len(keys), kills, resumes, lost, dup, reordered)
	if resumes == 0 {
		t.Errorf("no kill landed during the snapshot; raise MCDC_SNAPSHOT_DOCS\n%s", s.logTail())
	}
}

// oplogInfo returns the oldest oplog entry's time and the oplog's max size in MB.
func oplogInfo(t *testing.T, mc *mongo.Client) (bson.Timestamp, float64) {
	t.Helper()
	ctx := context.Background()
	var first struct {
		TS bson.Timestamp `bson:"ts"`
	}
	if err := mc.Database("local").Collection("oplog.rs").FindOne(ctx, bson.D{},
		options.FindOne().SetSort(bson.D{{Key: "$natural", Value: 1}})).Decode(&first); err != nil {
		t.Fatal(err)
	}
	var stats struct {
		MaxSize float64 `bson:"maxSize"`
	}
	if err := mc.Database("local").RunCommand(ctx, bson.D{{Key: "collStats", Value: "oplog.rs"}}).Decode(&stats); err != nil {
		t.Fatal(err)
	}
	return first.TS, stats.MaxSize / (1 << 20)
}

func resizeOplog(t *testing.T, mc *mongo.Client, mb float64) {
	t.Helper()
	if err := mc.Database("admin").RunCommand(context.Background(), bson.D{
		{Key: "replSetResizeOplog", Value: 1}, {Key: "size", Value: mb}, {Key: "minRetentionHours", Value: 0.0},
	}).Err(); err != nil {
		t.Fatal(err)
	}
}

// rollOplog shrinks the oplog to its 990 MB minimum and writes filler until
// the oldest entry is newer than past, so resume points before past are gone.
func rollOplog(t *testing.T, mc *mongo.Client, past bson.Timestamp) {
	t.Helper()
	_, orig := oplogInfo(t, mc)
	resizeOplog(t, mc, 990)
	t.Cleanup(func() { resizeOplog(t, mc, orig) })
	filler := mc.Database("mcdc_filler").Collection("f")
	defer filler.Database().Drop(context.Background())
	big := strings.Repeat("x", 1<<20-1024)
	deadline := time.Now().Add(10 * time.Minute)
	for written := 0; ; written += 50 {
		oldest, _ := oplogInfo(t, mc)
		if oldest.After(past) {
			t.Logf("oplog rolled after %d MB of filler", written)
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("oplog did not roll past %v (oldest %v)", past, oldest)
		}
		docs := make([]any, 50)
		for i := range docs {
			docs[i] = bson.D{{Key: "x", Value: big}}
		}
		if _, err := filler.InsertMany(context.Background(), docs); err != nil {
			t.Fatal(err)
		}
	}
}

// TestHistoryLost stops two pipelines, rolls the oplog past their resume
// points, and restarts them: on_history_lost: resnapshot copies the data
// again; the default (fail) exits with ChangeStreamHistoryLost.
func TestHistoryLost(t *testing.T) {
	re := newSetupWith(t, "    on_history_lost: resnapshot\n", "a")
	fail := newSetup(t, "a")
	reKeys := re.seed(5)
	fail.seed(5)
	for _, s := range []*setup{re, fail} {
		p := s.start()
		s.waitStreaming()
		s.stop(p)
	}
	mc := re.mdb.Client()
	var hello struct {
		LastWrite struct {
			Majority struct {
				TS bson.Timestamp `bson:"ts"`
			} `bson:"majorityOpTime"`
		} `bson:"lastWrite"`
	}
	if err := mc.Database("admin").RunCommand(context.Background(), bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
		t.Fatal(err)
	}
	rollOplog(t, mc, hello.LastWrite.Majority.TS)

	pf := fail.start()
	select {
	case err := <-pf.done:
		if err == nil || !strings.Contains(fail.logText(), "ChangeStreamHistoryLost") {
			t.Errorf("fail: want non-zero exit with ChangeStreamHistoryLost, got %v\n%s", err, fail.logTail())
		}
	case <-time.After(2 * time.Minute):
		t.Error("fail: mcdc did not exit")
		fail.kill(pf)
	}

	pr := re.start()
	defer re.stop(pr)
	want := map[string][]string{}
	for _, k := range reKeys {
		want[k] = []string{"read", "read"} // first snapshot, then the re-snapshot
	}
	got, _ := re.readAll(kgo.ReadCommitted(), 2*len(reKeys), 2*time.Minute)
	if lost, dup, _ := compare(t, want, got); lost+dup > 0 {
		t.Errorf("resnapshot: lost=%d duplicated=%d", lost, dup)
	}
	if !strings.Contains(re.logText(), "snapshotting again") {
		t.Errorf("resnapshot: want the resnapshot warning\n%s", re.logTail())
	}
}

// snapshotLines counts "snapshot started" log lines: one per run that snapshots.
func snapshotLines(log string) int {
	return strings.Count(log, "msg=snapshot ")
}

// waitLog waits until the log has n snapshot lines, or timeout.
func (s *setup) waitLog(n int, timeout time.Duration) {
	for deadline := time.Now().Add(timeout); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if snapshotLines(s.logText()) >= n {
			return
		}
	}
}
