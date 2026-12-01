package envelope

import (
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func event(t *testing.T, d bson.D) bson.Raw {
	t.Helper()
	b, err := bson.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestRaw(t *testing.T) {
	oid, _ := bson.ObjectIDFromHex("65f1c2a1e4b0a1b2c3d4e5f6")
	ts := bson.Timestamp{T: 1700000000, I: 3}
	ns := bson.D{{Key: "db", Value: "shop"}, {Key: "coll", Value: "orders"}}

	tests := []struct {
		name      string
		ev        bson.D
		key, want string
	}{
		{
			name: "insert with ObjectId and int64",
			ev: bson.D{
				{Key: "_id", Value: bson.D{{Key: "_data", Value: "T1"}}},
				{Key: "operationType", Value: "insert"},
				{Key: "clusterTime", Value: ts},
				{Key: "ns", Value: ns},
				{Key: "documentKey", Value: bson.D{{Key: "_id", Value: oid}}},
				{Key: "fullDocument", Value: bson.D{{Key: "_id", Value: oid}, {Key: "qty", Value: int64(5)}, {Key: "price", Value: 1.5}}},
			},
			key:  `{"_id":{"$oid":"65f1c2a1e4b0a1b2c3d4e5f6"}}`,
			want: `{"_id":{"_data":"T1"},"operationType":"insert","clusterTime":{"$timestamp":{"t":1700000000,"i":3}},"ns":{"db":"shop","coll":"orders"},"documentKey":{"_id":{"$oid":"65f1c2a1e4b0a1b2c3d4e5f6"}},"fullDocument":{"_id":{"$oid":"65f1c2a1e4b0a1b2c3d4e5f6"},"qty":{"$numberLong":"5"},"price":{"$numberDouble":"1.5"}}}`,
		},
		{
			name: "update with int32 _id",
			ev: bson.D{
				{Key: "_id", Value: bson.D{{Key: "_data", Value: "T2"}}},
				{Key: "operationType", Value: "update"},
				{Key: "documentKey", Value: bson.D{{Key: "_id", Value: int32(7)}}},
				{Key: "updateDescription", Value: bson.D{
					{Key: "updatedFields", Value: bson.D{{Key: "qty", Value: int32(6)}}},
					{Key: "removedFields", Value: bson.A{"note"}},
				}},
			},
			key:  `{"_id":{"$numberInt":"7"}}`,
			want: `{"_id":{"_data":"T2"},"operationType":"update","documentKey":{"_id":{"$numberInt":"7"}},"updateDescription":{"updatedFields":{"qty":{"$numberInt":"6"}},"removedFields":["note"]}}`,
		},
		{
			name: "delete with string _id",
			ev: bson.D{
				{Key: "_id", Value: bson.D{{Key: "_data", Value: "T3"}}},
				{Key: "operationType", Value: "delete"},
				{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "a<b"}}},
			},
			key:  `{"_id":"a<b"}`,
			want: `{"_id":{"_data":"T3"},"operationType":"delete","documentKey":{"_id":"a<b"}}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			key, val, err := Raw(event(t, tt.ev))
			if err != nil {
				t.Fatal(err)
			}
			if string(key) != tt.key {
				t.Errorf("key\n got %s\nwant %s", key, tt.key)
			}
			if string(val) != tt.want {
				t.Errorf("value\n got %s\nwant %s", val, tt.want)
			}
		})
	}
}

func TestRawWithoutDocumentKey(t *testing.T) {
	if _, _, err := Raw(event(t, bson.D{{Key: "operationType", Value: "invalidate"}})); err == nil {
		t.Fatal("want error for event without documentKey")
	}
}

func TestRawRead(t *testing.T) {
	key, val, err := RawRead("shop", "orders", event(t, bson.D{{Key: "_id", Value: int64(9)}, {Key: "qty", Value: int32(1)}}))
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"_id":{"$numberLong":"9"}}`; string(key) != want {
		t.Errorf("key %s, want %s", key, want)
	}
	want := `{"operationType":"read","ns":{"db":"shop","coll":"orders"},"documentKey":{"_id":{"$numberLong":"9"}},"fullDocument":{"_id":{"$numberLong":"9"},"qty":{"$numberInt":"1"}}}`
	if string(val) != want {
		t.Errorf("value\n got %s\nwant %s", val, want)
	}
}
