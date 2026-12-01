package envelope

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// Golden files come from test/golden/capture.sh: Debezium 3.7.1.Final and
// mcdc in raw mode captured the same writes. Each Debezium record is paired
// with mcdc's raw event for the same document and change, the raw event is
// encoded with the Debezium encoder, and the results must match: structure,
// schema, and every JSON string byte for byte. Only fields that depend on
// processing time are copied over before comparing.

type goldenRecord struct {
	Topic string  `json:"topic"`
	Key   *string `json:"key"`
	Value *string `json:"value"`
}

func readGolden(t *testing.T, name string) []goldenRecord {
	t.Helper()
	f, err := os.Open("../../test/golden/" + name)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []goldenRecord
	sc := bufio.NewScanner(f)
	sc.Buffer(nil, 1<<20)
	for sc.Scan() {
		var r goldenRecord
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	return out
}

func parseJSON(t *testing.T, s string) any {
	t.Helper()
	d := json.NewDecoder(strings.NewReader(s))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		t.Fatalf("parse %s: %v", s, err)
	}
	return v
}

type rawEvent struct {
	coll, op, id string
	wall         int64
	ev           bson.Raw
}

func TestDebeziumGolden(t *testing.T) {
	var raws []rawEvent
	for _, r := range readGolden(t, "raw.jsonl") {
		var ev bson.Raw
		if err := bson.UnmarshalExtJSON([]byte(*r.Value), true, &ev); err != nil {
			t.Fatal(err)
		}
		id, err := keyJSON.value(ev.Lookup("documentKey", "_id"))
		if err != nil {
			t.Fatal(err)
		}
		wall, _ := ev.Lookup("wallTime").DateTimeOK()
		op, _ := ev.Lookup("operationType").StringValueOK()
		raws = append(raws, rawEvent{coll: r.Topic[strings.LastIndex(r.Topic, ".")+1:], op: op, id: id, wall: wall, ev: ev})
	}

	ops := map[string][]string{"r": {"read"}, "c": {"insert"}, "u": {"update", "replace"}, "d": {"delete"}}
	checked := map[string]int{}
	var lastKey *string
	for i, g := range readGolden(t, "debezium.jsonl") {
		prefix := g.Topic[:strings.Index(g.Topic, ".")]
		enc := Debezium{Prefix: prefix, DB: "golden", Schemas: true, Version: "3.7.1.Final"}
		if g.Value == nil { // tombstone: same key as the delete before it
			if lastKey == nil || *lastKey != *g.Key {
				t.Errorf("record %d: tombstone key %s does not follow its delete", i, *g.Key)
			}
			checked["tombstone"]++
			continue
		}
		lastKey = g.Key
		want := parseJSON(t, *g.Value).(map[string]any)
		wp := want["payload"].(map[string]any)
		ws := wp["source"].(map[string]any)
		op := wp["op"].(string)
		coll := ws["collection"].(string)
		wantKey := parseJSON(t, *g.Key)
		id := wantKey.(map[string]any)["payload"].(map[string]any)["id"].(string)

		var match *rawEvent
		for j := range raws {
			r := &raws[j]
			if r.coll == coll && r.id == id && contains(ops[op], r.op) &&
				(op == "r" || fmt.Sprint(r.wall) == fmt.Sprint(ws["wallTime"])) {
				match = r
				break
			}
		}
		if match == nil {
			t.Errorf("record %d (%s %s %s): no matching raw event", i, op, coll, id)
			continue
		}

		var key, value []byte
		var err error
		if op == "r" {
			doc, _ := match.ev.Lookup("fullDocument").DocumentOK()
			key, value, err = enc.Read(coll, doc, ws["snapshot"].(string), time.Now())
		} else {
			key, value, err = enc.Change(match.ev, time.Now())
		}
		if err != nil {
			t.Errorf("record %d: %v", i, err)
			continue
		}
		got := parseJSON(t, string(value)).(map[string]any)
		gp := got["payload"].(map[string]any)
		gs := gp["source"].(map[string]any)
		// Processing time differs by run.
		gp["ts_ms"] = wp["ts_ms"]
		if op == "r" {
			for _, f := range []string{"ts_ms", "ts_us", "ts_ns"} {
				gs[f] = ws[f]
			}
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("record %d (%s %s %s) value differs:\n%s", i, op, coll, id, diff("", want, got))
		}
		if gk := parseJSON(t, string(key)); !reflect.DeepEqual(gk, wantKey) {
			t.Errorf("record %d key:\n got %s\nwant %s", i, key, *g.Key)
		}
		checked[op]++
	}
	t.Logf("checked against Debezium 3.7.1.Final: %v", checked)
	for _, op := range []string{"r", "c", "u", "d", "tombstone"} {
		if checked[op] == 0 {
			t.Errorf("no %q events checked", op)
		}
	}
}

func contains(s []string, v string) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

// diff lists the paths where want and got differ.
func diff(path string, want, got any) string {
	wm, ok1 := want.(map[string]any)
	gm, ok2 := got.(map[string]any)
	if ok1 && ok2 {
		var out []string
		for k := range wm {
			out = append(out, diff(path+"."+k, wm[k], gm[k]))
		}
		for k := range gm {
			if _, ok := wm[k]; !ok {
				out = append(out, fmt.Sprintf("%s.%s: unexpected %v\n", path, k, gm[k]))
			}
		}
		return strings.Join(out, "")
	}
	if !reflect.DeepEqual(want, got) {
		return fmt.Sprintf("%s:\n   got %v\n  want %v\n", path, got, want)
	}
	return ""
}
