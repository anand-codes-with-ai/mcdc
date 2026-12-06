//go:build integration

package integration

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/anand-codes-with-ai/mcdc/internal/config"
)

// selfSigned returns a certificate for 127.0.0.1 and the path of its PEM file,
// to use as the CA.
func selfSigned(t *testing.T) (tls.Certificate, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(time.Now().UnixNano()),
		Subject:               pkix.Name{CommonName: "mcdc test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:              []string{"localhost"},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, path
}

// A pipeline runs end to end over TLS with SASL/SCRAM-SHA-512, and wrong
// credentials or an untrusted certificate stop it with a clear error instead
// of retrying forever.
func TestKafkaTLSAndSASL(t *testing.T) {
	cert, ca := selfSigned(t)
	c, err := kfake.NewCluster(kfake.NumBrokers(1),
		kfake.TLS(&tls.Config{Certificates: []tls.Certificate{cert}}),
		kfake.EnableSASL(), kfake.Superuser("SCRAM-SHA-512", "mcdc", "s3cret"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	good := config.Kafka{
		Brokers: c.ListenAddrs(),
		TLS:     config.TLS{Enabled: true, CAFile: ca},
		SASL:    config.SASL{Mechanism: "scram-sha-512", Username: "mcdc", Password: "s3cret"},
	}
	e := newEnvKafka(t, good, "a")
	e.createTopics()
	r := e.start()
	e.waitStreaming()
	if _, err := e.db.Collection("a").InsertOne(context.Background(), bson.D{{Key: "_id", Value: "x"}}); err != nil {
		t.Fatal(err)
	}
	if evs := e.consume(func(evs []event) bool { return len(evs) >= 1 }); evs[0].Key.ID != "x" {
		t.Fatalf("got %+v", evs[0])
	}
	if err := r.stop(); err != nil {
		t.Fatal(err)
	}

	_, otherCA := selfSigned(t)
	for name, tc := range map[string]struct {
		change func(*config.Kafka)
		want   string
	}{
		"wrong password":   {func(k *config.Kafka) { k.SASL.Password = "nope" }, "SASL"},
		"untrusted server": {func(k *config.Kafka) { k.TLS.CAFile = otherCA }, "certificate"},
	} {
		t.Run(name, func(t *testing.T) {
			bad := &env{t: t, cfg: e.cfg, db: e.db, adm: e.adm, kopts: e.kopts}
			tc.change(&bad.cfg.Kafka)
			err := bad.start().wait(t)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want an error about %s", err, tc.want)
			}
		})
	}
}
