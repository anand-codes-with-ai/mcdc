package envelope

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// Debezium encodes events like the Debezium MongoDB connector 3.7.1.Final with
// its defaults (capture.mode change_streams_update_full, json.serialization.mode
// legacy) behind Kafka Connect's JsonConverter. The structure, field names,
// schema and JSON string formats come from events captured from a real
// Debezium run (test/golden), not from the docs.
//
// Differences from Debezium: source.version is mcdc's version.
type Debezium struct {
	Prefix  string // topic prefix: source.name and schema name prefix
	DB      string
	Schemas bool   // wrap in {"schema", "payload"} as JsonConverter schemas.enable=true does
	Version string // source.version
}

//go:embed debezium_schema.json
var valueSchema string

type dbzPayload struct {
	Before            *string        `json:"before"`
	After             *string        `json:"after"`
	UpdateDescription *dbzUpdateDesc `json:"updateDescription"`
	Source            dbzSource      `json:"source"`
	Op                string         `json:"op"`
	TsMs              int64          `json:"ts_ms"`
	Transaction       *struct{}      `json:"transaction"`
}

type dbzUpdateDesc struct {
	RemovedFields   []string            `json:"removedFields"`
	UpdatedFields   *string             `json:"updatedFields"`
	TruncatedArrays []dbzTruncatedArray `json:"truncatedArrays"`
}

type dbzTruncatedArray struct {
	Field string `json:"field"`
	Size  int32  `json:"size"`
}

type dbzSource struct {
	Version    string  `json:"version"`
	Connector  string  `json:"connector"`
	Name       string  `json:"name"`
	TsMs       int64   `json:"ts_ms"`
	Snapshot   string  `json:"snapshot"`
	DB         string  `json:"db"`
	Sequence   *string `json:"sequence"`
	TsUs       int64   `json:"ts_us"`
	TsNs       int64   `json:"ts_ns"`
	Collection string  `json:"collection"`
	Ord        int32   `json:"ord"`
	Lsid       *string `json:"lsid"`
	TxnNumber  *int64  `json:"txnNumber"`
	WallTime   *int64  `json:"wallTime"`
}

// Change encodes a change stream event (insert, update, replace or delete).
func (d Debezium) Change(ev bson.Raw, now time.Time) (key, value []byte, err error) {
	coll, _ := ev.Lookup("ns", "coll").StringValueOK()
	id, err := ev.LookupErr("documentKey", "_id")
	if err != nil {
		return nil, nil, errors.New("change event has no documentKey._id")
	}
	if key, err = d.Key(coll, id); err != nil {
		return nil, nil, err
	}

	p := dbzPayload{TsMs: now.UnixMilli()}
	opType, _ := ev.Lookup("operationType").StringValueOK()
	switch opType {
	case "insert":
		p.Op = "c"
	case "update", "replace":
		p.Op = "u"
	case "delete":
		p.Op = "d"
	default:
		return nil, nil, fmt.Errorf("cannot encode %q event", opType)
	}
	if opType != "delete" {
		if p.After, err = d.optionalDoc(ev, "fullDocument"); err != nil {
			return nil, nil, err
		}
	}
	if p.Before, err = d.optionalDoc(ev, "fullDocumentBeforeChange"); err != nil {
		return nil, nil, err
	}
	if opType == "update" {
		if p.UpdateDescription, err = updateDescription(ev); err != nil {
			return nil, nil, err
		}
	}

	wall, ok := ev.Lookup("wallTime").DateTimeOK()
	if !ok {
		return nil, nil, errors.New("change event has no wallTime (needs MongoDB 6.0+)")
	}
	_, ord, _ := ev.Lookup("clusterTime").TimestampOK()
	p.Source = d.source(coll, "false", wall, int32(ord))
	p.Source.WallTime = &wall
	if lsid, ok := ev.Lookup("lsid").DocumentOK(); ok {
		s, err := docJSON.document(lsid)
		if err != nil {
			return nil, nil, err
		}
		p.Source.Lsid = &s
	}
	if n, ok := ev.Lookup("txnNumber").AsInt64OK(); ok {
		p.Source.TxnNumber = &n
	}
	value, err = d.envelope(coll, p)
	return key, value, err
}

// Read encodes a snapshot document. snapshot is "true", or "last" for the
// final document of the whole snapshot.
func (d Debezium) Read(coll string, doc bson.Raw, snapshot string, now time.Time) (key, value []byte, err error) {
	id, err := doc.LookupErr("_id")
	if err != nil {
		return nil, nil, errors.New("document has no _id")
	}
	if key, err = d.Key(coll, id); err != nil {
		return nil, nil, err
	}
	after, err := docJSON.document(doc)
	if err != nil {
		return nil, nil, err
	}
	p := dbzPayload{After: &after, Op: "r", TsMs: now.UnixMilli()}
	p.Source = d.source(coll, snapshot, now.UnixMilli(), -1)
	p.Source.TsUs, p.Source.TsNs = now.UnixMicro(), now.UnixNano()
	value, err = d.envelope(coll, p)
	return key, value, err
}

// Key encodes the record key for a document _id.
func (d Debezium) Key(coll string, id bson.RawValue) ([]byte, error) {
	s, err := keyJSON.value(id)
	if err != nil {
		return nil, err
	}
	payload := map[string]string{"id": s}
	if !d.Schemas {
		return marshal(payload)
	}
	return marshal(struct {
		Schema  json.RawMessage   `json:"schema"`
		Payload map[string]string `json:"payload"`
	}{
		json.RawMessage(`{"type":"struct","fields":[{"type":"string","optional":false,"field":"id"}],"optional":false,"name":` +
			quote(d.Prefix+"."+d.DB+"."+coll+".Key") + `}`),
		payload,
	})
}

func (d Debezium) source(coll, snapshot string, tsMs int64, ord int32) dbzSource {
	return dbzSource{
		Version: d.Version, Connector: "mongodb", Name: d.Prefix,
		TsMs: tsMs, TsUs: tsMs * 1000, TsNs: tsMs * 1000_000,
		Snapshot: snapshot, DB: d.DB, Collection: coll, Ord: ord,
	}
}

func (d Debezium) envelope(coll string, p dbzPayload) ([]byte, error) {
	if !d.Schemas {
		return marshal(p)
	}
	schema := strings.Replace(valueSchema, `"__ENVELOPE__"`, quote(d.Prefix+"."+d.DB+"."+coll+".Envelope"), 1)
	return marshal(struct {
		Schema  json.RawMessage `json:"schema"`
		Payload dbzPayload      `json:"payload"`
	}{json.RawMessage(strings.TrimSpace(schema)), p})
}

// optionalDoc returns the field as a strict JSON string, or nil if it is
// missing or null.
func (d Debezium) optionalDoc(ev bson.Raw, field string) (*string, error) {
	doc, ok := ev.Lookup(field).DocumentOK()
	if !ok {
		return nil, nil
	}
	s, err := docJSON.document(doc)
	return &s, err
}

func updateDescription(ev bson.Raw) (*dbzUpdateDesc, error) {
	ud, ok := ev.Lookup("updateDescription").DocumentOK()
	if !ok {
		return nil, nil
	}
	var out dbzUpdateDesc
	if fields, ok := ud.Lookup("updatedFields").DocumentOK(); ok {
		s, err := updatedJSON.document(fields)
		if err != nil {
			return nil, err
		}
		out.UpdatedFields = &s
	}
	if arr, ok := ud.Lookup("removedFields").ArrayOK(); ok {
		vals, _ := arr.Values()
		for _, v := range vals {
			out.RemovedFields = append(out.RemovedFields, v.StringValue())
		}
	}
	if arr, ok := ud.Lookup("truncatedArrays").ArrayOK(); ok {
		vals, _ := arr.Values()
		for _, v := range vals {
			t := v.Document()
			field, _ := t.Lookup("field").StringValueOK()
			size, _ := t.Lookup("newSize").AsInt64OK()
			out.TruncatedArrays = append(out.TruncatedArrays, dbzTruncatedArray{field, int32(size)})
		}
	}
	return &out, nil
}

// marshal is json.Marshal without HTML escaping, like Kafka's JsonConverter.
func marshal(v any) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(b.Bytes(), []byte("\n")), nil
}

func quote(s string) string {
	b, _ := marshal(s)
	return string(b)
}
