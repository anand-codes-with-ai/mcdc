package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const minimal = `
pipelines:
  - id: p1
    mongo: {uri: "mongodb://localhost:27017", database: db, collections: [a]}
    kafka: {brokers: ["localhost:9092"], topic_prefix: pre}
`

func load(t *testing.T, yml string) (*Config, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "mcdc.yaml")
	if err := os.WriteFile(path, []byte(yml), 0o600); err != nil {
		t.Fatal(err)
	}
	return Load(path)
}

func TestExampleConfigIsValid(t *testing.T) {
	if _, err := Load("../../mcdc.example.yaml"); err != nil {
		t.Fatal(err)
	}
}

func TestDefaults(t *testing.T) {
	c, err := load(t, minimal)
	if err != nil {
		t.Fatal(err)
	}
	p := c.Pipelines[0]
	if c.HTTP.Addr != ":9090" || p.Format != "debezium" || p.Images != "auto" ||
		p.OnHistoryLost != "fail" || p.OnOversize != "fail" || p.Snapshot != "initial" || p.Kafka.MaxRecordBytes != 1_000_000 ||
		!*p.Debezium.Schemas || !*p.Debezium.Tombstones {
		t.Fatalf("unexpected defaults: %+v http=%+v", p, c.HTTP)
	}
}

func TestExplicitFalseIsKept(t *testing.T) {
	c, err := load(t, minimal+"    debezium: {schemas: false, tombstones: false}\n")
	if err != nil {
		t.Fatal(err)
	}
	if d := c.Pipelines[0].Debezium; *d.Schemas || *d.Tombstones {
		t.Fatalf("explicit false overwritten: %+v", d)
	}
}

func TestInvalid(t *testing.T) {
	tests := []struct {
		name, yml string
		want      []string // substrings that must all appear in the error
	}{
		{"empty file", "", []string{"empty config"}},
		{"no pipelines", "pipelines: []\n", []string{"pipelines: at least one pipeline"}},
		{"unknown field", minimal + "    colections: [x]\n", []string{"colections"}},
		{"unknown top-level field", minimal + "metrics: {}\n", []string{"metrics"}},
		{"missing required", "pipelines:\n  - id: p1\n", []string{
			"pipelines[0].mongo.uri: required",
			"pipelines[0].mongo.database: required",
			"pipelines[0].mongo.collections",
			"pipelines[0].kafka.brokers",
			"pipelines[0].kafka.topic_prefix: required",
		}},
		{"bad id", strings.Replace(minimal, "id: p1", "id: \"p 1\"", 1), []string{"pipelines[0].id"}},
		{"duplicate id", minimal + strings.TrimPrefix(minimal, "\npipelines:\n"), []string{"pipelines[1].id: duplicate"}},
		{"duplicate collection", strings.Replace(minimal, "[a]", "[a, a]", 1), []string{"collections[1]: duplicate"}},
		{"bad enum", minimal + "    format: avro\n    images: both\n", []string{
			"pipelines[0].format", "pipelines[0].images",
		}},
		{"dlq without topic", minimal + "    on_oversize: dlq\n", []string{"pipelines[0].dlq_topic"}},
		{"tiny max_record_bytes", strings.Replace(minimal, "topic_prefix: pre}", "topic_prefix: pre, max_record_bytes: 100}", 1), []string{"pipelines[0].kafka.max_record_bytes"}},
		{"bad snapshot", minimal + "    snapshot: sometimes\n", []string{"pipelines[0].snapshot"}},
		{"resnapshot without snapshot", minimal + "    snapshot: never\n    on_history_lost: resnapshot\n", []string{"resnapshot needs snapshot: initial"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := load(t, tt.yml)
			if err == nil {
				t.Fatal("expected error")
			}
			for _, w := range tt.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("error %q does not contain %q", err, w)
				}
			}
		})
	}
}
