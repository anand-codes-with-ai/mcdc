//go:build chaos

// Package chaos runs the real mcdc binary against the docker-compose stack and
// checks exactly-once delivery under kill -9 and under bursts of writes.
//
//	docker compose -f deploy/docker-compose.yml up -d --wait
//	go test -tags chaos -v -timeout 30m ./test/chaos/
//
// Sizes: MCDC_CHAOS_N (mutations, default 10000), MCDC_CHAOS_KILLS (default
// 25), MCDC_BURST_DOCS (documents per burst, default 50000).
package chaos

import (
	"bufio"
	"cmp"
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var (
	mongoURI = cmp.Or(os.Getenv("MCDC_MONGO_URI"), "mongodb://localhost:27017/?replicaSet=rs0")
	broker   = cmp.Or(os.Getenv("MCDC_BROKER"), "localhost:19092")
	bin      string // path of the mcdc binary built by TestMain
)

const partitions = 6

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "mcdc-chaos")
	if err != nil {
		panic(err)
	}
	bin = filepath.Join(dir, "mcdc")
	// -tags chaos enables the crash point (MCDC_CRASH_BEFORE_COMMIT).
	build := exec.Command("go", "build", "-tags", "chaos", "-o", bin, "github.com/anand-codes-with-ai/mcdc/cmd/mcdc")
	build.Stdout, build.Stderr = os.Stdout, os.Stderr
	if err := build.Run(); err != nil {
		panic(err)
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return def
}

// setup is one test's isolated pipeline: database, topics and config file.
type setup struct {
	t      *testing.T
	id, db string
	colls  []string
	mdb    *mongo.Database
	cfg    string
	log    *os.File
	http   string // host:port of /metrics and /healthz
}

func newSetup(t *testing.T, colls ...string) *setup {
	t.Helper()
	return newSetupWith(t, "", colls...)
}

// newSetupWith is newSetup with extra pipeline config lines (4-space indented).
func newSetupWith(t *testing.T, extra string, colls ...string) *setup {
	t.Helper()
	id := fmt.Sprintf("%s-%d", strings.ReplaceAll(strings.ToLower(t.Name()), "/", "-"), time.Now().UnixNano())
	s := &setup{t: t, id: id, db: "db" + strconv.FormatInt(time.Now().UnixNano(), 10), colls: colls}

	mc, err := mongo.Connect(options.Client().ApplyURI(mongoURI))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { mc.Disconnect(context.Background()) })
	s.mdb = mc.Database(s.db)

	kc, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(kc.Close)
	adm := kadm.NewClient(kc)
	resp, err := adm.CreateTopics(context.Background(), partitions, 1, nil, s.topics()...)
	if err == nil {
		err = resp.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
	// A dev-mode Redpanda has a small partition budget: clean up.
	t.Cleanup(func() { adm.DeleteTopics(context.Background(), s.topics()...) })

	dir := t.TempDir()
	s.cfg = filepath.Join(dir, "mcdc.yaml")
	s.http = freeAddr(t)
	cfg := fmt.Sprintf(`pipelines:
  - id: %s
    mongo: {uri: %q, database: %s, collections: [%s]}
    kafka: {brokers: [%q], topic_prefix: %s}
    format: raw
%shttp: {addr: %q}
`, id, mongoURI, s.db, strings.Join(colls, ", "), broker, id, extra, s.http)
	if err := os.WriteFile(s.cfg, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	if s.log, err = os.Create(filepath.Join(dir, "mcdc.log")); err != nil {
		t.Fatal(err)
	}
	return s
}

func (s *setup) topics() []string {
	ts := make([]string, len(s.colls))
	for i, c := range s.colls {
		ts[i] = s.id + "." + s.db + "." + c
	}
	return ts
}

// proc is a running mcdc process.
type proc struct {
	cmd  *exec.Cmd
	done chan error
}

func (s *setup) start() *proc {
	s.t.Helper()
	return s.startCrashingAt(0)
}

// startCrashingAt starts mcdc so that it kills itself on its nth commit,
// between produce and commit (0: never).
func (s *setup) startCrashingAt(n int) *proc {
	s.t.Helper()
	cmd := exec.Command(bin, "-config", s.cfg)
	cmd.Env = append(os.Environ(), fmt.Sprintf("MCDC_CRASH_BEFORE_COMMIT=%d", n))
	cmd.Stdout, cmd.Stderr = s.log, s.log
	if err := cmd.Start(); err != nil {
		s.t.Fatal(err)
	}
	p := &proc{cmd: cmd, done: make(chan error, 1)}
	go func() { p.done <- cmd.Wait() }()
	return p
}

// kill sends SIGKILL. It fails the test if mcdc had already exited by itself.
func (s *setup) kill(p *proc) {
	s.t.Helper()
	select {
	case err := <-p.done:
		s.t.Fatalf("mcdc exited by itself: %v\n%s", err, s.logTail())
	default:
	}
	_ = p.cmd.Process.Signal(syscall.SIGKILL)
	<-p.done
}

// stop sends SIGTERM and waits for a clean exit.
func (s *setup) stop(p *proc) {
	s.t.Helper()
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case err := <-p.done:
		if err != nil {
			s.t.Errorf("mcdc exit: %v\n%s", err, s.logTail())
		}
	case <-time.After(60 * time.Second):
		_ = p.cmd.Process.Kill()
		s.t.Errorf("mcdc did not stop on SIGTERM")
	}
}

func (s *setup) logTail() string {
	b, _ := os.ReadFile(s.log.Name())
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	return strings.Join(lines[max(0, len(lines)-20):], "\n")
}

// waitStreaming inserts probe documents until one is visible to a
// read_committed consumer. Probes have string _ids starting with "probe".
func (s *setup) waitStreaming() {
	s.t.Helper()
	cl := s.consumer(kgo.ReadCommitted())
	defer cl.Close()
	for i := 0; i < 120; i++ {
		if _, err := s.mdb.Collection(s.colls[0]).InsertOne(context.Background(), bson.D{{Key: "_id", Value: fmt.Sprintf("probe%d", i)}}); err != nil {
			s.t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		f := cl.PollFetches(ctx)
		cancel()
		if f.NumRecords() > 0 {
			return
		}
	}
	s.t.Fatalf("mcdc did not start streaming\n%s", s.logTail())
}

func (s *setup) consumer(iso kgo.IsolationLevel) *kgo.Client {
	s.t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumeTopics(s.topics()...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchIsolationLevel(iso),
		kgo.FetchMaxWait(200*time.Millisecond))
	if err != nil {
		s.t.Fatal(err)
	}
	return cl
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

// readAll consumes every topic from the start until want non-probe events are
// seen (or timeout), then keeps reading until quiet so extras show up too.
// It returns "coll/_id" -> ops in topic order.
func (s *setup) readAll(iso kgo.IsolationLevel, want int, timeout time.Duration) (map[string][]string, int) {
	got, records, _ := s.readAllAt(iso, want, timeout)
	return got, records
}

// readAllAt is readAll that also returns when the want-th event was read.
func (s *setup) readAllAt(iso kgo.IsolationLevel, want int, timeout time.Duration) (map[string][]string, int, time.Time) {
	s.t.Helper()
	cl := s.consumer(iso)
	defer cl.Close()
	got := map[string][]string{}
	n, records := 0, 0
	var reached time.Time
	deadline := time.Now().Add(timeout)
	quietSince := time.Time{}
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		f := cl.PollFetches(ctx)
		cancel()
		if f.NumRecords() == 0 {
			if n >= want {
				if quietSince.IsZero() {
					quietSince = time.Now()
				} else if time.Since(quietSince) > 3*time.Second {
					break
				}
			}
			continue
		}
		quietSince = time.Time{}
		f.EachRecord(func(r *kgo.Record) {
			records++
			var ev event
			if err := bson.UnmarshalExtJSON(r.Value, true, &ev); err != nil {
				s.t.Fatalf("decode %s: %v", r.Value, err)
			}
			if id, ok := ev.Key.ID.(string); ok && strings.HasPrefix(id, "probe") {
				return
			}
			coll := r.Topic[strings.LastIndex(r.Topic, ".")+1:]
			k := fmt.Sprintf("%s/%v", coll, ev.Key.ID)
			got[k] = append(got[k], opString(ev))
			if n++; n == want {
				reached = time.Now()
			}
		})
	}
	return got, records, reached
}

func opString(ev event) string {
	switch ev.Op {
	case "insert":
		return fmt.Sprintf("i%v", ev.Full["seq"])
	case "update":
		return fmt.Sprintf("u%v", ev.Update.Fields["seq"])
	case "delete":
		return "d"
	}
	return ev.Op
}

// compare reports lost, duplicated and out-of-order events per document.
func compare(t *testing.T, want, got map[string][]string) (lost, dup, reordered int) {
	t.Helper()
	for k, w := range want {
		g := got[k]
		if strings.Join(g, ",") == strings.Join(w, ",") {
			continue
		}
		wc, gc := map[string]int{}, map[string]int{}
		for _, op := range w {
			wc[op]++
		}
		for _, op := range g {
			gc[op]++
		}
		for op, c := range wc {
			lost += max(0, c-gc[op])
		}
		for op, c := range gc {
			dup += max(0, c-wc[op])
		}
		if lost == 0 && dup == 0 {
			reordered++
		}
		if lost+dup+reordered <= 5 {
			t.Errorf("%s:\n got %v\nwant %v", k, g, w)
		}
	}
	for k, g := range got {
		if _, ok := want[k]; !ok {
			dup += len(g)
			t.Errorf("%s: unexpected events %v", k, g)
		}
	}
	return lost, dup, reordered
}

// TestChaosKill9 kills mcdc with SIGKILL at random points while writers keep
// the database busy, then checks every mutation arrived exactly once and in
// order per document. Writers send ordered bulk writes so transactions are
// large and kills land inside them.
func TestChaosKill9(t *testing.T) {
	kills := envInt("MCDC_CHAOS_KILLS", 25)
	s := newSetup(t, "a", "b")
	p := s.start()
	s.waitStreaming()

	start := time.Now()
	stopWriters := s.startWriters()

	// Half the restarts: kill -9 at a random point 0.1s to 3s after start.
	// The other half: mcdc kills itself between produce and commit of a
	// random transaction, so some kills always land inside a transaction.
	external, injected := 0, 0
	for i := range kills {
		if i%2 == 0 {
			time.Sleep(time.Duration(100+rand.IntN(2900)) * time.Millisecond)
			s.kill(p)
			external++
		} else {
			select {
			case <-p.done:
				injected++
			case <-time.After(30 * time.Second):
				s.kill(p)
				external++
			}
		}
		if i%2 == 0 {
			p = s.startCrashingAt(2 + rand.IntN(20))
		} else {
			p = s.start()
		}
	}
	want := stopWriters()
	writeTime := time.Since(start)
	// The last process may be one set to crash itself at a later commit. It
	// would then stop before catching up, and nothing would restart it.
	select {
	case <-p.done:
	default:
		s.kill(p)
	}
	p = s.start()

	total := 0
	for _, ops := range want {
		total += len(ops)
	}
	got, committedRecords := s.readAll(kgo.ReadCommitted(), total, 5*time.Minute)
	s.stop(p)
	_, uncommittedRecords := s.readAll(kgo.ReadUncommitted(), 0, 2*time.Minute)

	lost, dup, reordered := compare(t, want, got)
	aborted := uncommittedRecords - committedRecords
	t.Logf("CHAOS RESULT: mutations=%d kills=%d (random=%d, between_produce_and_commit=%d) lost=%d duplicated=%d "+
		"reordered_docs=%d aborted_records_seen_by_read_uncommitted=%d write_time=%s",
		total, external+injected, external, injected, lost, dup, reordered, aborted, writeTime.Round(time.Second))
	if injected == 0 || aborted == 0 {
		t.Errorf("no kill landed inside a transaction (injected=%d, aborted records=%d)", injected, aborted)
	}
	if os.Getenv("MCDC_CHAOS_DEBUG") != "" {
		t.Log(s.logText())
	}
}

// TestBurst writes as fast as Mongo accepts: bulk inserts from parallel
// writers, then an updateMany and a deleteMany that each touch many documents
// in one operation. Every event must arrive exactly once; throughput is logged.
func TestBurst(t *testing.T) {
	docs := envInt("MCDC_BURST_DOCS", 50000)
	s := newSetup(t, "a", "b")
	p := s.start()
	defer s.stop(p)
	s.waitStreaming()

	want := map[string][]string{}
	for _, c := range s.colls {
		for id := range docs / len(s.colls) {
			k := fmt.Sprintf("%s/%d", c, id)
			want[k] = []string{"i0", "u1"}
			if id%2 == 0 {
				want[k] = append(want[k], "d")
			}
		}
	}
	total := 0
	for _, ops := range want {
		total += len(ops)
	}

	start := time.Now()
	ctx := context.Background()
	var wg sync.WaitGroup
	const writers, chunk = 8, 1000
	for _, c := range s.colls {
		coll := s.mdb.Collection(c)
		per := docs / len(s.colls)
		for w := range writers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for from := w * chunk; from < per; from += writers * chunk {
					batch := make([]any, 0, chunk)
					for id := from; id < min(from+chunk, per); id++ {
						batch = append(batch, bson.D{{Key: "_id", Value: int32(id)}, {Key: "seq", Value: int32(0)}, {Key: "pad", Value: strings.Repeat("x", 200)}})
					}
					if _, err := coll.InsertMany(ctx, batch, options.InsertMany().SetOrdered(false)); err != nil {
						t.Error(err)
					}
				}
			}()
		}
	}
	wg.Wait()
	for _, c := range s.colls {
		if _, err := s.mdb.Collection(c).UpdateMany(ctx, bson.D{}, bson.D{{Key: "$set", Value: bson.D{{Key: "seq", Value: int32(1)}}}}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.mdb.Collection(c).DeleteMany(ctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$mod", Value: bson.A{2, 0}}}}}); err != nil {
			t.Fatal(err)
		}
	}
	writeTime := time.Since(start)

	got, _, reached := s.readAllAt(kgo.ReadCommitted(), total, 10*time.Minute)
	elapsed := reached.Sub(start)
	lost, dup, reordered := compare(t, want, got)
	t.Logf("BURST RESULT: events=%d lost=%d duplicated=%d reordered_docs=%d write_time=%s end_to_end=%s events_per_sec=%d",
		total, lost, dup, reordered, writeTime.Round(time.Millisecond), elapsed.Round(time.Millisecond),
		int(float64(total)/elapsed.Seconds()))
	logProgress(t, s.log.Name())

	// The real binary's metrics agree with what the consumer saw.
	if code, body := s.get("/healthz"); code != 200 {
		t.Errorf("/healthz: %d %s", code, body)
	}
	_, body := s.get("/metrics")
	t.Logf("METRICS: mcdc_events_total=%v mcdc_transactions_total=%v mcdc_lag_seconds=%v",
		metricSum(body, "mcdc_events_total"), metricSum(body, "mcdc_transactions_total"), metricSum(body, "mcdc_lag_seconds"))
	if n := metricSum(body, "mcdc_events_total"); n < float64(total) {
		t.Errorf("mcdc_events_total = %v, want at least %d", n, total) // probes add a few
	}
	for _, m := range []string{"mcdc_lag_seconds", "mcdc_commit_duration_seconds_count", "mcdc_last_commit_timestamp_seconds", "go_goroutines"} {
		if !strings.Contains(body, m) {
			t.Errorf("/metrics has no %s", m)
		}
	}
}

// logProgress copies mcdc's progress lines (throughput and lag) into the test log.
func logProgress(t *testing.T, path string) {
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if strings.Contains(sc.Text(), "msg=progress") {
			t.Log(sc.Text())
		}
	}
}

// freeAddr returns a free localhost address for mcdc's HTTP server.
func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

// get fetches a path from mcdc's HTTP server.
func (s *setup) get(path string) (int, string) {
	s.t.Helper()
	resp, err := http.Get("http://" + s.http + path)
	if err != nil {
		s.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// metricSum adds up every sample of a metric in Prometheus text format.
func metricSum(body, name string) float64 {
	var sum float64
	for _, line := range strings.Split(body, "\n") {
		if strings.HasPrefix(line, name+"{") || strings.HasPrefix(line, name+" ") {
			f := strings.Fields(line)
			v, _ := strconv.ParseFloat(f[len(f)-1], 64)
			sum += v
		}
	}
	return sum
}

// startWriters starts writers that keep MongoDB busy with ordered bulk
// writes (inserts, $set seq updates, deletes) on their own documents, so
// the expected ops per document are known. stop ends them and returns the
// expected ops per "coll/_id".
func (s *setup) startWriters() (stop func() map[string][]string) {
	const writers, docsPerColl, bulk = 4, 2000, 100
	var (
		mu   sync.Mutex
		want = map[string][]string{}
		wg   sync.WaitGroup
	)
	stopWriting := make(chan struct{})
	start := time.Now()
	t := s.t
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(w), uint64(start.UnixNano())))
			exists, seq := map[string]bool{}, map[string]int32{}
			local := map[string][]string{}
			defer func() {
				mu.Lock()
				for k, ops := range local {
					want[k] = ops
				}
				mu.Unlock()
			}()
			for {
				select {
				case <-stopWriting:
					return
				default:
				}
				coll := s.colls[rng.IntN(len(s.colls))]
				var models []mongo.WriteModel
				var ops []func() // expectations, applied only if the bulk write succeeds
				for range bulk {
					id := int32(rng.IntN(docsPerColl/writers)*writers + w) // this writer's docs only
					k := fmt.Sprintf("%s/%d", coll, id)
					seq[k]++
					sq := seq[k]
					switch {
					case !exists[k]:
						models = append(models, mongo.NewInsertOneModel().SetDocument(bson.D{{Key: "_id", Value: id}, {Key: "seq", Value: sq}}))
						ops = append(ops, func() { local[k] = append(local[k], fmt.Sprintf("i%d", sq)) })
						exists[k] = true
					case rng.IntN(5) == 0:
						models = append(models, mongo.NewDeleteOneModel().SetFilter(bson.D{{Key: "_id", Value: id}}))
						ops = append(ops, func() { local[k] = append(local[k], "d") })
						exists[k] = false
					default:
						models = append(models, mongo.NewUpdateOneModel().SetFilter(bson.D{{Key: "_id", Value: id}}).
							SetUpdate(bson.D{{Key: "$set", Value: bson.D{{Key: "seq", Value: sq}}}}))
						ops = append(ops, func() { local[k] = append(local[k], fmt.Sprintf("u%d", sq)) })
					}
				}
				if _, err := s.mdb.Collection(coll).BulkWrite(context.Background(), models, options.BulkWrite().SetOrdered(true)); err != nil {
					t.Error(err)
					return
				}
				for _, op := range ops {
					op()
				}
				time.Sleep(50 * time.Millisecond)
			}
		}()
	}

	return func() map[string][]string {
		close(stopWriting)
		wg.Wait()
		return want
	}
}
