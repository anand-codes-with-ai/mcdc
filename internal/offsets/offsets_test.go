package offsets

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestRecordRoundTrip(t *testing.T) {
	token, err := bson.Marshal(bson.D{{Key: "_data", Value: "8265F1C2A1000000012B0229296E04"}})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	r, err := Record("orders", token, now)
	if err != nil {
		t.Fatal(err)
	}
	if r.Topic != Topic || string(r.Key) != "orders" {
		t.Fatalf("topic/key = %s/%s", r.Topic, r.Key)
	}
	want := `{"v":1,"resume_token":{"_data":"8265F1C2A1000000012B0229296E04"},"updated_at":"2026-11-29T12:00:00Z"}`
	if string(r.Value) != want {
		t.Fatalf("value\n got %s\nwant %s", r.Value, want)
	}
	got, err := decode(r.Value)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, token) {
		t.Fatalf("token round trip: got %v want %v", got, bson.Raw(token))
	}
}

func TestDecode(t *testing.T) {
	if tok, err := decode(nil); tok != nil || err != nil {
		t.Fatalf("tombstone: %v %v", tok, err)
	}
	if _, err := decode([]byte(`{"v":2,"resume_token":{}}`)); err == nil || !strings.Contains(err.Error(), "version 2") {
		t.Fatalf("want version error, got %v", err)
	}
	if _, err := decode([]byte(`not json`)); err == nil {
		t.Fatal("want error for bad json")
	}
}
