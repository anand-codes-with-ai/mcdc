package source

import (
	"bytes"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestSplitSupported(t *testing.T) {
	for v, want := range map[[3]int32]bool{
		{6, 0, 8}: false, {6, 0, 9}: true, {6, 0, 20}: true, {7, 0, 0}: true, {8, 0, 4}: true, {9, 0, 0}: true, {5, 0, 30}: false,
	} {
		if got := splitSupported(v[:]); got != want {
			t.Errorf("%v: got %v, want %v", v, got, want)
		}
	}
}

func marshal(t *testing.T, d bson.D) bson.Raw {
	t.Helper()
	b, err := bson.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// Fragments as in the MongoDB manual's example: context and fullDocument
// first, then the pre-image, then updateDescription.
func TestJoin(t *testing.T) {
	big := strings.Repeat("a", 9<<20)
	split := func(n int32) bson.D { return bson.D{{Key: "fragment", Value: n}, {Key: "of", Value: int32(3)}} }
	tok := func(s string) bson.D { return bson.D{{Key: "_data", Value: s}} }
	frags := []bson.Raw{
		marshal(t, bson.D{{Key: "_id", Value: tok("t1")}, {Key: "splitEvent", Value: split(1)},
			{Key: "operationType", Value: "update"}, {Key: "fullDocument", Value: bson.D{{Key: "x", Value: big}}}}),
		marshal(t, bson.D{{Key: "_id", Value: tok("t2")}, {Key: "splitEvent", Value: split(2)},
			{Key: "fullDocumentBeforeChange", Value: bson.D{{Key: "x", Value: big}}}}),
		marshal(t, bson.D{{Key: "_id", Value: tok("t3")}, {Key: "splitEvent", Value: split(3)},
			{Key: "updateDescription", Value: bson.D{{Key: "updatedFields", Value: bson.D{{Key: "x", Value: big}}}}}}),
	}
	for i, f := range frags {
		if n, of, ok := fragment(f); !ok || n != int32(i+1) || of != 3 {
			t.Fatalf("fragment %d: %d %d %v", i, n, of, ok)
		}
	}
	ev, err := join(frags)
	if err != nil {
		t.Fatal(err)
	}
	if len(ev) < 27<<20 {
		t.Fatalf("joined event is %d bytes, want over 27 MB", len(ev))
	}
	keys := []string{}
	elems, _ := ev.Elements()
	for _, e := range elems {
		keys = append(keys, e.Key())
	}
	if got := strings.Join(keys, ","); got != "_id,operationType,fullDocument,fullDocumentBeforeChange,updateDescription" {
		t.Fatalf("keys: %s", got)
	}
	if d, _ := ev.Lookup("_id", "_data").StringValueOK(); d != "t3" {
		t.Fatalf("_id must be the last fragment's token, got %q", d)
	}
	if !bytes.Equal(ev.Lookup("fullDocumentBeforeChange").Value, frags[1].Lookup("fullDocumentBeforeChange").Value) {
		t.Fatal("pre-image changed")
	}
	if _, _, ok := fragment(ev); ok {
		t.Fatal("joined event still has splitEvent")
	}
}
