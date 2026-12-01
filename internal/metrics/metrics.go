// Package metrics holds mcdc's Prometheus metrics and its health check.
package metrics

import (
	"encoding/json"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var registry = prometheus.NewRegistry()

var f = promauto.With(registry)

var (
	Events = f.NewCounterVec(prometheus.CounterOpts{
		Name: "mcdc_events_total",
		Help: "Events committed to Kafka, by collection and operation type (insert, update, replace, delete, read).",
	}, []string{"pipeline", "collection", "op"})
	Transactions = f.NewCounterVec(prometheus.CounterOpts{
		Name: "mcdc_transactions_total",
		Help: "Kafka transactions by result (committed, failed).",
	}, []string{"pipeline", "result"})
	CommitSeconds = f.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "mcdc_commit_duration_seconds",
		Help:    "Time to produce and commit one Kafka transaction.",
		Buckets: prometheus.ExponentialBuckets(0.001, 2, 15), // 1ms to 16s
	}, []string{"pipeline"})
	BatchEvents = f.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "mcdc_batch_events",
		Help:    "Change events per committed batch.",
		Buckets: prometheus.ExponentialBuckets(1, 4, 8), // 1 to 16384
	}, []string{"pipeline"})
	Lag = f.NewGaugeVec(prometheus.GaugeOpts{
		Name: "mcdc_lag_seconds",
		Help: "Age of the last committed change event (its MongoDB wallTime); 0 when caught up. Alert before it nears the oplog window.",
	}, []string{"pipeline"})
	LastCommit = f.NewGaugeVec(prometheus.GaugeOpts{
		Name: "mcdc_last_commit_timestamp_seconds",
		Help: "Unix time of the last committed transaction (data, snapshot chunk or heartbeat).",
	}, []string{"pipeline"})
	SnapshotInProgress = f.NewGaugeVec(prometheus.GaugeOpts{
		Name: "mcdc_snapshot_in_progress",
		Help: "1 while the initial snapshot runs.",
	}, []string{"pipeline"})
	SnapshotDocuments = f.NewCounterVec(prometheus.CounterOpts{
		Name: "mcdc_snapshot_documents_total",
		Help: "Snapshot documents committed to Kafka.",
	}, []string{"pipeline", "collection"})
	DLQRecords = f.NewCounterVec(prometheus.CounterOpts{
		Name: "mcdc_dlq_records_total",
		Help: "Events too large for Kafka, sent to dlq_topic instead (on_oversize: dlq).",
	}, []string{"pipeline", "collection"})
	Restarts = f.NewCounterVec(prometheus.CounterOpts{
		Name: "mcdc_restarts_total",
		Help: "Pipeline restarts after an error (each restarts from the committed offset).",
	}, []string{"pipeline"})
)

func init() {
	registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
}

// Stale is how long a pipeline may go without a commit before /healthz
// fails. Streaming pipelines commit a heartbeat every 10s when idle, and a
// snapshot commits every chunk, so only a stuck or failing pipeline gets here.
const Stale = 2 * time.Minute

var health = struct {
	sync.Mutex
	last map[string]time.Time
}{last: map[string]time.Time{}}

// Start registers a pipeline with the health check; it gets Stale to
// make its first commit.
func Start(pipeline string) {
	health.Lock()
	defer health.Unlock()
	health.last[pipeline] = time.Now()
}

// Committed records a committed transaction.
func Committed(pipeline string) {
	now := time.Now()
	LastCommit.WithLabelValues(pipeline).Set(float64(now.UnixNano()) / 1e9)
	health.Lock()
	defer health.Unlock()
	health.last[pipeline] = now
}

// Handler serves /metrics and /healthz.
func Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{Registry: registry}))
	mux.HandleFunc("/healthz", healthz)
	return mux
}

func healthz(w http.ResponseWriter, _ *http.Request) {
	type status struct {
		Pipeline           string  `json:"pipeline"`
		SecondsSinceCommit float64 `json:"seconds_since_commit"`
		Healthy            bool    `json:"healthy"`
	}
	var out []status
	ok := true
	health.Lock()
	for p, t := range health.last {
		age := time.Since(t)
		out = append(out, status{p, age.Round(time.Millisecond).Seconds(), age < Stale})
		ok = ok && age < Stale
	}
	health.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Pipeline < out[j].Pipeline })
	w.Header().Set("Content-Type", "application/json")
	if !ok {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	_ = json.NewEncoder(w).Encode(out)
}
