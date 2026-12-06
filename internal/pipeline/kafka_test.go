package pipeline

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/anand-codes-with-ai/mcdc/internal/config"
)

func TestKafkaOpts(t *testing.T) {
	bad := filepath.Join(t.TempDir(), "bad.pem")
	if err := os.WriteFile(bad, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	k := config.Kafka{Brokers: []string{"b:9092"}, ClientID: "mcdc"}
	for _, m := range []string{"plain", "scram-sha-256", "scram-sha-512"} {
		k.SASL = config.SASL{Mechanism: m, Username: "u", Password: "p"}
		if _, err := KafkaOpts(context.Background(), k); err != nil {
			t.Errorf("%s: %v", m, err)
		}
	}
	k.SASL = config.SASL{}
	k.TLS = config.TLS{Enabled: true, CAFile: bad}
	if _, err := KafkaOpts(context.Background(), k); err == nil || !strings.Contains(err.Error(), "no PEM certificates") {
		t.Fatalf("got %v", err)
	}
}
