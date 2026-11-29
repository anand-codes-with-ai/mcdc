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
