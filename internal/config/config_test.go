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

func TestEnvExpansion(t *testing.T) {
	t.Setenv("MCDC_TEST_URI", "mongodb://u:p@h:27017")
	t.Setenv("MCDC_TEST_MAX", "2000000")
	t.Setenv("MCDC_TEST_EMPTY", "")
	yml := `
# a comment with ${NOT_SET} is ignored
pipelines:
  - id: p1
    mongo: {uri: "${MCDC_TEST_URI}/?replicaSet=rs0", database: "${MCDC_TEST_DB:-shop}", collections: [a]}
    kafka:
      brokers: ["${MCDC_TEST_EMPTY:-localhost:9092}"]
      topic_prefix: "cost$$"
      max_record_bytes: ${MCDC_TEST_MAX}
      sasl: {mechanism: plain, username: u, password: "pa$$${MCDC_TEST_MAX}"}
`
	c, err := load(t, yml)
	if err != nil {
		t.Fatal(err)
	}
	p := c.Pipelines[0]
	if p.Mongo.URI != "mongodb://u:p@h:27017/?replicaSet=rs0" || p.Mongo.Database != "shop" ||
		p.Kafka.Brokers[0] != "localhost:9092" || p.Kafka.TopicPrefix != "cost$" ||
		p.Kafka.MaxRecordBytes != 2_000_000 || p.Kafka.SASL.Password != "pa$2000000" {
		t.Fatalf("got %+v", p)
	}

	_, err = load(t, strings.Replace(minimal, "database: db", `database: "${MCDC_TEST_UNSET}"`, 1))
	if err == nil || !strings.Contains(err.Error(), "MCDC_TEST_UNSET is not set") {
		t.Fatalf("want unset variable error, got %v", err)
	}
}

func TestKafkaAuth(t *testing.T) {
	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	kafka := func(extra string) string {
		return strings.Replace(minimal, `kafka: {brokers: ["localhost:9092"], topic_prefix: pre}`,
			`kafka: {brokers: ["localhost:9092"], topic_prefix: pre, `+extra+`}`, 1)
	}
	for _, ok := range []string{
		`tls: {enabled: true}`,
		`tls: {enabled: true, ca_file: "` + ca + `"}`,
		`sasl: {mechanism: scram-sha-512, username: u, password: p}`,
		`tls: {enabled: true}, sasl: {mechanism: aws-msk-iam}`,
	} {
		if _, err := load(t, kafka(ok)); err != nil {
			t.Errorf("%s: %v", ok, err)
		}
	}
	for bad, want := range map[string]string{
		`tls: {ca_file: "` + ca + `"}`:                                      "tls.enabled: must be true",
		`tls: {enabled: true, cert_file: "` + ca + `"}`:                     "cert_file and key_file go together",
		`tls: {enabled: true, ca_file: /nope.pem}`:                          "tls.ca_file",
		`sasl: {mechanism: plain, username: u}`:                             "plain needs username and password",
		`sasl: {username: u, password: p}`:                                  "sasl.mechanism: required",
		`sasl: {mechanism: gssapi}`:                                         "sasl.mechanism",
		`sasl: {mechanism: aws-msk-iam}`:                                    "aws-msk-iam needs tls",
		`tls: {enabled: true}, sasl: {mechanism: aws-msk-iam, username: u}`: "not username/password",
	} {
		_, err := load(t, kafka(bad))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %q", bad, err, want)
		}
	}
}
