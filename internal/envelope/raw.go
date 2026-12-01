// Package envelope encodes MongoDB change events into Kafka record keys and values.
package envelope

import (
	"errors"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// Raw encodes a change event in raw mode. The value is the whole change event
// and the key is {"_id": <document _id>}, both as canonical Extended JSON so
// no BSON type information is lost. Keying by _id keeps per-document order.
func Raw(ev bson.Raw) (key, value []byte, err error) {
	id, err := ev.LookupErr("documentKey", "_id")
	if err != nil {
		return nil, nil, errors.New("change event has no documentKey._id")
	}
	key, err = bson.MarshalExtJSON(bson.D{{Key: "_id", Value: id}}, true, false)
	if err != nil {
		return nil, nil, fmt.Errorf("encode key: %w", err)
	}
	value, err = bson.MarshalExtJSON(ev, true, false)
	if err != nil {
		return nil, nil, fmt.Errorf("encode value: %w", err)
	}
	return key, value, nil
}

// RawRead encodes a snapshot document in raw mode, shaped like a change event
// with operationType "read" (not a MongoDB operation type: mcdc's own, like
// Debezium's op "r").
func RawRead(db, coll string, doc bson.Raw) (key, value []byte, err error) {
	id, err := doc.LookupErr("_id")
	if err != nil {
		return nil, nil, errors.New("document has no _id")
	}
	ev, err := bson.Marshal(bson.D{
		{Key: "operationType", Value: "read"},
		{Key: "ns", Value: bson.D{{Key: "db", Value: db}, {Key: "coll", Value: coll}}},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: id}}},
		{Key: "fullDocument", Value: doc},
	})
	if err != nil {
		return nil, nil, err
	}
	return Raw(ev)
}
