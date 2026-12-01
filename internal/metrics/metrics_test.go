package metrics

import (
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestHealthz(t *testing.T) {
	srv := httptest.NewServer(Handler())
	defer srv.Close()
	get := func(path string) (int, string) {
		t.Helper()
		resp, err := srv.Client().Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}

	Start("a")
	Committed("a")
	if code, body := get("/healthz"); code != 200 || !strings.Contains(body, `"pipeline":"a"`) {
		t.Fatalf("fresh commit: %d %s", code, body)
	}

	health.Lock()
	health.last["a"] = time.Now().Add(-Stale - time.Second)
	health.Unlock()
	if code, body := get("/healthz"); code != 503 || !strings.Contains(body, `"healthy":false`) {
		t.Fatalf("stale pipeline: %d %s", code, body)
	}

	Events.WithLabelValues("a", "c", "insert").Add(3)
	if _, body := get("/metrics"); !strings.Contains(body, `mcdc_events_total{collection="c",op="insert",pipeline="a"} 3`) ||
		!strings.Contains(body, "go_goroutines") {
		t.Fatalf("metrics missing:\n%s", body)
	}
}
