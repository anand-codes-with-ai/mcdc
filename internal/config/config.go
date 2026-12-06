// Package config loads and validates the mcdc YAML configuration.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"

	"go.yaml.in/yaml/v4"
)

type Config struct {
	Pipelines []Pipeline `yaml:"pipelines"`
	HTTP      HTTP       `yaml:"http"`
}

type HTTP struct {
	Addr string `yaml:"addr"`
}

type Pipeline struct {
	// ID is stable for the life of the pipeline: it is the Kafka
	// transactional.id and the key in the offsets topic.
	ID            string   `yaml:"id"`
	Mongo         Mongo    `yaml:"mongo"`
	Kafka         Kafka    `yaml:"kafka"`
	Format        string   `yaml:"format"`          // debezium | raw
	Debezium      Debezium `yaml:"debezium"`        // used when Format is debezium
	Images        string   `yaml:"images"`          // auto | pre_post | update_lookup
	Snapshot      string   `yaml:"snapshot"`        // initial | never
	OnHistoryLost string   `yaml:"on_history_lost"` // fail | resnapshot
	OnOversize    string   `yaml:"on_oversize"`     // fail | dlq
	DLQTopic      string   `yaml:"dlq_topic"`
}

type Mongo struct {
	URI         string   `yaml:"uri"`
	Database    string   `yaml:"database"`
	Collections []string `yaml:"collections"`
}

type Kafka struct {
	Brokers     []string `yaml:"brokers"`
	TopicPrefix string   `yaml:"topic_prefix"`
	ClientID    string   `yaml:"client_id"` // default "mcdc"
	TLS         TLS      `yaml:"tls"`
	SASL        SASL     `yaml:"sasl"`
	// MaxRecordBytes is the largest record mcdc produces; set it to the
	// broker's (or topic's) max message size. Default 1,000,000.
	MaxRecordBytes int `yaml:"max_record_bytes"`
}

type TLS struct {
	Enabled            bool   `yaml:"enabled"`
	CAFile             string `yaml:"ca_file"`   // default: system roots
	CertFile           string `yaml:"cert_file"` // client certificate, with key_file
	KeyFile            string `yaml:"key_file"`
	InsecureSkipVerify bool   `yaml:"insecure_skip_verify"`
}

type SASL struct {
	Mechanism string `yaml:"mechanism"` // plain | scram-sha-256 | scram-sha-512 | aws-msk-iam
	Username  string `yaml:"username"`
	Password  string `yaml:"password"`
}

type Debezium struct {
	Schemas    *bool `yaml:"schemas"`    // wrap events in {schema, payload}; default true
	Tombstones *bool `yaml:"tombstones"` // null-value record after each delete; default true
}

// validID keeps pipeline IDs safe to use as a Kafka transactional.id and record key.
var validID = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

// Load reads the file at path, rejects unknown fields, applies defaults and validates.
func Load(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if b, err = expandEnv(b); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}

	dec := yaml.NewDecoder(bytes.NewReader(b))
	dec.KnownFields(true)
	var c Config
	if err := dec.Decode(&c); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("%s: empty config", path)
		}
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	c.setDefaults()
	if err := c.Validate(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return &c, nil
}

func (c *Config) setDefaults() {
	if c.HTTP.Addr == "" {
		c.HTTP.Addr = ":9090"
	}
	for i := range c.Pipelines {
		p := &c.Pipelines[i]
		p.Format = orDefault(p.Format, "debezium")
		p.Images = orDefault(p.Images, "auto")
		p.Snapshot = orDefault(p.Snapshot, "initial")
		p.Kafka.ClientID = orDefault(p.Kafka.ClientID, "mcdc")
		if p.Kafka.MaxRecordBytes == 0 {
			p.Kafka.MaxRecordBytes = 1_000_000
		}
		p.OnHistoryLost = orDefault(p.OnHistoryLost, "fail")
		p.OnOversize = orDefault(p.OnOversize, "fail")
		if p.Debezium.Schemas == nil {
			p.Debezium.Schemas = ptr(true)
		}
		if p.Debezium.Tombstones == nil {
			p.Debezium.Tombstones = ptr(true)
		}
	}
}

// Validate returns every problem found, joined, so users fix them in one pass.
func (c *Config) Validate() error {
	var errs []error
	bad := func(field, msg string, args ...any) {
		errs = append(errs, fmt.Errorf("%s: "+msg, append([]any{field}, args...)...))
	}

	if len(c.Pipelines) == 0 {
		bad("pipelines", "at least one pipeline is required")
	}
	seen := map[string]bool{}
	for i, p := range c.Pipelines {
		at := fmt.Sprintf("pipelines[%d]", i)
		switch {
		case p.ID == "":
			bad(at+".id", "required")
		case !validID.MatchString(p.ID):
			bad(at+".id", "%q may only contain letters, digits, '.', '_' and '-'", p.ID)
		case seen[p.ID]:
			bad(at+".id", "duplicate id %q", p.ID)
		}
		seen[p.ID] = true

		if p.Mongo.URI == "" {
			bad(at+".mongo.uri", "required")
		}
		if p.Mongo.Database == "" {
			bad(at+".mongo.database", "required")
		}
		if len(p.Mongo.Collections) == 0 {
			bad(at+".mongo.collections", "at least one collection is required")
		}
		for j, coll := range p.Mongo.Collections {
			if coll == "" {
				bad(fmt.Sprintf("%s.mongo.collections[%d]", at, j), "empty name")
			} else if slices.Index(p.Mongo.Collections, coll) != j {
				bad(fmt.Sprintf("%s.mongo.collections[%d]", at, j), "duplicate collection %q", coll)
			}
		}

		if len(p.Kafka.Brokers) == 0 {
			bad(at+".kafka.brokers", "at least one broker is required")
		}
		if p.Kafka.TopicPrefix == "" {
			bad(at+".kafka.topic_prefix", "required")
		}
		if p.Kafka.MaxRecordBytes < 4096 {
			bad(at+".kafka.max_record_bytes", "%d is too small (minimum 4096)", p.Kafka.MaxRecordBytes)
		}

		validateKafkaAuth(bad, at+".kafka", p.Kafka)

		oneOf(bad, at+".format", p.Format, "debezium", "raw")
		oneOf(bad, at+".images", p.Images, "auto", "pre_post", "update_lookup")
		oneOf(bad, at+".snapshot", p.Snapshot, "initial", "never")
		oneOf(bad, at+".on_history_lost", p.OnHistoryLost, "fail", "resnapshot")
		if p.OnHistoryLost == "resnapshot" && p.Snapshot == "never" {
			bad(at+".on_history_lost", "resnapshot needs snapshot: initial")
		}
		oneOf(bad, at+".on_oversize", p.OnOversize, "fail", "dlq")
		if p.OnOversize == "dlq" && p.DLQTopic == "" {
			bad(at+".dlq_topic", "required when on_oversize is dlq")
		}
	}
	return errors.Join(errs...)
}

func validateKafkaAuth(bad func(string, string, ...any), at string, k Kafka) {
	t := k.TLS
	if !t.Enabled && (t.CAFile != "" || t.CertFile != "" || t.KeyFile != "" || t.InsecureSkipVerify) {
		bad(at+".tls.enabled", "must be true when other tls settings are set")
	}
	if (t.CertFile == "") != (t.KeyFile == "") {
		bad(at+".tls", "cert_file and key_file go together")
	}
	for field, f := range map[string]string{"ca_file": t.CAFile, "cert_file": t.CertFile, "key_file": t.KeyFile} {
		if f == "" {
			continue
		}
		if _, err := os.Stat(f); err != nil {
			bad(at+".tls."+field, "%v", err)
		}
	}

	s := k.SASL
	switch s.Mechanism {
	case "":
		if s.Username != "" || s.Password != "" {
			bad(at+".sasl.mechanism", "required when username or password is set")
		}
	case "plain", "scram-sha-256", "scram-sha-512":
		if s.Username == "" || s.Password == "" {
			bad(at+".sasl", "%s needs username and password", s.Mechanism)
		}
	case "aws-msk-iam":
		if s.Username != "" || s.Password != "" {
			bad(at+".sasl", "aws-msk-iam takes credentials from the AWS SDK (environment, profile, IAM role), not username/password")
		}
		if !t.Enabled {
			bad(at+".tls.enabled", "aws-msk-iam needs tls")
		}
	default:
		oneOf(bad, at+".sasl.mechanism", s.Mechanism, "plain", "scram-sha-256", "scram-sha-512", "aws-msk-iam")
	}
}

func oneOf(bad func(string, string, ...any), field, v string, allowed ...string) {
	if !slices.Contains(allowed, v) {
		bad(field, "%q is not one of %v", v, allowed)
	}
}

func orDefault(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

func ptr[T any](v T) *T { return &v }
