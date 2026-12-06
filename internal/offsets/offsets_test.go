package offsets

import (
	"bytes"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func raw(t *testing.T, d bson.D) bson.Raw {
	t.Helper()
	b, err := bson.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

var now = time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)

func TestRecordStreaming(t *testing.T) {
	token := raw(t, bson.D{{Key: "_data", Value: "8265F1C2A1000000012B0229296E04"}})
	r, err := Record("orders", State{Token: token}, now)
	if err != nil {
		t.Fatal(err)
	}
	if r.Topic != Topic || string(r.Key) != "orders" {
		t.Fatalf("topic/key = %s/%s", r.Topic, r.Key)
	}
	want := `{"v":2,"resume_token":{"_data":"8265F1C2A1000000012B0229296E04"},"updated_at":"2026-11-29T12:00:00Z"}`
	if string(r.Value) != want {
		t.Fatalf("value\n got %s\nwant %s", r.Value, want)
	}
	st, err := decode(r.Value)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(st.Token, token) || st.StartAt != nil || st.Snapshot != nil {
		t.Fatalf("round trip: %+v", st)
	}
}

func TestRecordSnapshotRoundTrip(t *testing.T) {
	in := State{Snapshot: &Snapshot{
		ClusterTime: bson.Timestamp{T: 1795936257, I: 8},
		PointInTime: true,
		Done:        []string{"a"},
		Collection:  "b",
		LastID:      raw(t, bson.D{{Key: "_id", Value: int64(42)}}), // int64 must stay int64
	}}
	r, err := Record("p", in, now)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"v":2,"snapshot":{"cluster_time":{"t":1795936257,"i":8},"point_in_time":true,"done":["a"],"collection":"b","last_id":{"_id":{"$numberLong":"42"}}},"updated_at":"2026-11-29T12:00:00Z"}`
	if string(r.Value) != want {
		t.Fatalf("value\n got %s\nwant %s", r.Value, want)
	}
	out, err := decode(r.Value)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(*out.Snapshot, *in.Snapshot) {
		t.Fatalf("round trip\n got %+v\nwant %+v", *out.Snapshot, *in.Snapshot)
	}

	start := State{StartAt: &bson.Timestamp{T: 1795936257, I: 9}}
	r, _ = Record("p", start, now)
	out, err = decode(r.Value)
	if err != nil || *out.StartAt != *start.StartAt {
		t.Fatalf("start_at round trip: %+v %v", out, err)
	}
}

func TestDecode(t *testing.T) {
	if st, err := decode(nil); st != nil || err != nil {
		t.Fatalf("tombstone: %v %v", st, err)
	}
	if Reset("p").Value != nil {
		t.Fatal("Reset must be a tombstone")
	}
	if _, err := decode([]byte(`{"v":3,"resume_token":{}}`)); err == nil || !strings.Contains(err.Error(), "version 3") {
		t.Fatalf("want version error, got %v", err)
	}
	if _, err := decode([]byte(`{"v":1,"updated_at":"2026-11-29T12:00:00Z"}`)); err == nil {
		t.Fatal("want error for a record with no state")
	}
	if _, err := decode([]byte(`not json`)); err == nil {
		t.Fatal("want error for bad json")
	}
}

// Records written by mcdc v0.1 keep working after an upgrade.
func TestDecodeVersion1(t *testing.T) {
	st, err := decode([]byte(`{"v":1,"resume_token":{"_data":"8265F1C2A1000000012B0229296E04"},"updated_at":"2026-11-29T12:00:00Z"}`))
	if err != nil {
		t.Fatal(err)
	}
	want := raw(t, bson.D{{Key: "_data", Value: "8265F1C2A1000000012B0229296E04"}})
	if !bytes.Equal(st.Token, want) || st.Database != "" || st.Collections != nil || st.Skip != nil {
		t.Fatalf("got %+v", st)
	}
}

func TestRecordCollectionsAndSkip(t *testing.T) {
	in := State{
		StartAt:     &bson.Timestamp{T: 1795936257, I: 9},
		Database:    "shop",
		Collections: []string{"a", "b"},
		Skip:        map[string]bson.Timestamp{"b": {T: 1795936300, I: 2}},
	}
	r, err := Record("p", in, now)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"v":2,"start_at":{"t":1795936257,"i":9},"database":"shop","collections":["a","b"],"skip":{"b":{"t":1795936300,"i":2}},"updated_at":"2026-11-29T12:00:00Z"}`
	if string(r.Value) != want {
		t.Fatalf("value\n got %s\nwant %s", r.Value, want)
	}
	out, err := decode(r.Value)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(*out, in) {
		t.Fatalf("round trip\n got %+v\nwant %+v", *out, in)
	}
}
