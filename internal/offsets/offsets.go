// Package offsets stores each pipeline's position (snapshot progress or
// MongoDB resume token) in a compacted Kafka topic, keyed by pipeline ID.
package offsets

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// Topic holds the offsets of every pipeline.
// ponytail: fixed name, make it configurable when two mcdc fleets share a cluster.
const Topic = "__mcdc_offsets"

// loadTimeout bounds Load; above the 40s default transaction timeout, after
// which brokers abort a transaction left open.
const loadTimeout = 2 * time.Minute

// State is where a pipeline is.
//   - Token != nil: streaming; resume after Token.
//   - StartAt != nil: start streaming at StartAt (a snapshot just finished).
//   - Snapshot != nil: a snapshot is in progress. With neither Token nor
//     StartAt it is the initial snapshot; otherwise it copies collections
//     added to the config, and streaming then continues from Token/StartAt.
type State struct {
	Token    bson.Raw
	StartAt  *bson.Timestamp
	Snapshot *Snapshot

	// Database and Collections are what the stream position covers. They
	// are empty in records written by mcdc v0.1.
	Database    string
	Collections []string
	// Skip holds collections whose documents were copied by a snapshot at
	// the given time while the stream was behind it: their change events at
	// or before that time are already in the snapshot and are dropped.
	Skip map[string]bson.Timestamp
}

// Snapshot is the progress of an initial snapshot.
type Snapshot struct {
	// ClusterTime is the snapshot time T. Streaming starts right after it.
	ClusterTime bson.Timestamp
	// PointInTime is true while every read so far came from the snapshot at
	// ClusterTime. It turns false when the snapshot outlives MongoDB's
	// history window and mcdc continues with ordinary reads.
	PointInTime bool
	Done        []string // collections finished
	Collection  string   // collection in progress, if any
	LastID      bson.Raw // {"_id": <last _id emitted>} in Collection
}

// version 2 adds database, collections and skip. Version 1 records still
// decode; mcdc v0.1 refuses version 2 records instead of misreading them.
const version = 2

type value struct {
	V           int                  `json:"v"`
	ResumeToken json.RawMessage      `json:"resume_token,omitempty"` // canonical Extended JSON
	StartAt     *timestamp           `json:"start_at,omitempty"`
	Snapshot    *snapshotValue       `json:"snapshot,omitempty"`
	Database    string               `json:"database,omitempty"`
	Collections []string             `json:"collections,omitempty"`
	Skip        map[string]timestamp `json:"skip,omitempty"`
	UpdatedAt   time.Time            `json:"updated_at"`
}

type timestamp struct {
	T uint32 `json:"t"`
	I uint32 `json:"i"`
}

type snapshotValue struct {
	ClusterTime timestamp       `json:"cluster_time"`
	PointInTime bool            `json:"point_in_time"`
	Done        []string        `json:"done"`
	Collection  string          `json:"collection,omitempty"`
	LastID      json.RawMessage `json:"last_id,omitempty"` // canonical Extended JSON keeps the _id type exact
}

// Record builds the offsets record that stores st for pipelineID.
func Record(pipelineID string, st State, now time.Time) (*kgo.Record, error) {
	v := value{V: version, Database: st.Database, Collections: st.Collections, UpdatedAt: now.UTC()}
	for coll, t := range st.Skip {
		if v.Skip == nil {
			v.Skip = map[string]timestamp{}
		}
		v.Skip[coll] = timestamp{t.T, t.I}
	}
	var err error
	if st.Token != nil {
		if v.ResumeToken, err = bson.MarshalExtJSON(st.Token, true, false); err != nil {
			return nil, fmt.Errorf("encode resume token: %w", err)
		}
	}
	if st.StartAt != nil {
		v.StartAt = &timestamp{st.StartAt.T, st.StartAt.I}
	}
	if sn := st.Snapshot; sn != nil {
		v.Snapshot = &snapshotValue{
			ClusterTime: timestamp{sn.ClusterTime.T, sn.ClusterTime.I},
			PointInTime: sn.PointInTime,
			Done:        sn.Done,
			Collection:  sn.Collection,
		}
		if sn.LastID != nil {
			if v.Snapshot.LastID, err = bson.MarshalExtJSON(sn.LastID, true, false); err != nil {
				return nil, fmt.Errorf("encode snapshot position: %w", err)
			}
		}
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return &kgo.Record{Topic: Topic, Key: []byte(pipelineID), Value: b}, nil
}

// Reset builds a tombstone for pipelineID: the next run behaves as if the
// pipeline never ran (and snapshots again if configured to).
func Reset(pipelineID string) *kgo.Record {
	return &kgo.Record{Topic: Topic, Key: []byte(pipelineID)}
}

// decode returns the state in an offsets record value. A nil or empty value
// is a tombstone and means no state.
func decode(b []byte) (*State, error) {
	if len(b) == 0 {
		return nil, nil
	}
	var v value
	if err := json.Unmarshal(b, &v); err != nil {
		return nil, fmt.Errorf("decode offsets record: %w", err)
	}
	if v.V != 1 && v.V != version {
		return nil, fmt.Errorf("offsets record version %d is not supported", v.V)
	}
	st := &State{Database: v.Database, Collections: v.Collections}
	for coll, t := range v.Skip {
		if st.Skip == nil {
			st.Skip = map[string]bson.Timestamp{}
		}
		st.Skip[coll] = bson.Timestamp{T: t.T, I: t.I}
	}
	if v.ResumeToken != nil {
		if err := bson.UnmarshalExtJSON(v.ResumeToken, true, &st.Token); err != nil {
			return nil, fmt.Errorf("decode resume token: %w", err)
		}
	}
	if v.StartAt != nil {
		st.StartAt = &bson.Timestamp{T: v.StartAt.T, I: v.StartAt.I}
	}
	if sv := v.Snapshot; sv != nil {
		st.Snapshot = &Snapshot{
			ClusterTime: bson.Timestamp{T: sv.ClusterTime.T, I: sv.ClusterTime.I},
			PointInTime: sv.PointInTime,
			Done:        sv.Done,
			Collection:  sv.Collection,
		}
		if sv.LastID != nil {
			if err := bson.UnmarshalExtJSON(sv.LastID, true, &st.Snapshot.LastID); err != nil {
				return nil, fmt.Errorf("decode snapshot position: %w", err)
			}
		}
	}
	if st.Token == nil && st.StartAt == nil && st.Snapshot == nil {
		return nil, errors.New("offsets record has no resume token, start time or snapshot")
	}
	return st, nil
}

// EnsureTopic creates the offsets topic if missing and refuses to run on one
// that is not compacted: time-based retention would delete resume tokens.
func EnsureTopic(ctx context.Context, adm *kadm.Client) error {
	compact := "compact"
	_, err := adm.CreateTopic(ctx, 1, -1, map[string]*string{"cleanup.policy": &compact}, Topic)
	if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
		return fmt.Errorf("create %s: %w", Topic, err)
	}
	cfgs, err := adm.DescribeTopicConfigs(ctx, Topic)
	if err != nil {
		return fmt.Errorf("describe %s: %w", Topic, err)
	}
	rc, err := cfgs.On(Topic, nil)
	if err != nil {
		return fmt.Errorf("describe %s: %w", Topic, err)
	}
	if rc.Err != nil {
		return fmt.Errorf("describe %s: %w", Topic, rc.Err)
	}
	for _, c := range rc.Configs {
		if c.Key == "cleanup.policy" && (c.Value == nil || *c.Value != "compact") {
			return fmt.Errorf("%s must have cleanup.policy=compact, has %v", Topic, deref(c.Value))
		}
	}
	return nil
}

// Marker builds a record for the startup barrier. The pipeline commits it in
// a transaction, then calls Load with its offset. The '#' cannot appear in a
// pipeline ID, so the marker never overwrites a stored token.
func Marker(pipelineID string, now time.Time) *kgo.Record {
	return &kgo.Record{Topic: Topic, Key: []byte(pipelineID + "#start"), Value: []byte(now.UTC().Format(time.RFC3339Nano))}
}

// Load returns the latest committed state for pipelineID, or nil if none. It
// reads with read_committed until it has seen offset until, the offset of a
// committed marker. Stopping at a committed record we wrote ourselves always
// ends: stopping at the last stable offset can hang when the log ends in
// aborted records or transaction markers, which read_committed never returns.
// opts connect to the brokers.
func Load(ctx context.Context, opts []kgo.Opt, pipelineID string, until int64) (*State, error) {
	// A transaction the broker has not resolved can hold read_committed
	// reads back. Give up and let the caller retry rather than hang.
	ctx, cancel := context.WithTimeout(ctx, loadTimeout)
	defer cancel()
	cl, err := kgo.NewClient(append(opts[:len(opts):len(opts)],
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		// A read_committed fetch can wait the full fetch.max.wait (default
		// 5s) for the last stable offset to move; keep startup quick.
		kgo.FetchMaxWait(200*time.Millisecond),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{Topic: {0: kgo.NewOffset().AtStart()}}),
	)...)
	if err != nil {
		return nil, err
	}
	defer cl.Close()

	var latest []byte
	found := false
	for last := int64(-1); last < until; {
		fetches := cl.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			return nil, fmt.Errorf("read %s: %w", Topic, err)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			last = r.Offset
			if string(r.Key) == pipelineID {
				latest, found = r.Value, true
			}
		})
	}
	if !found {
		return nil, nil
	}
	return decode(latest)
}

func deref(s *string) string {
	if s == nil {
		return "<nil>"
	}
	return *s
}

// Peek returns the latest committed record value for each of pipelineIDs
// that has one (nil for a tombstone). It reads the whole topic with
// read_committed and stops at the first empty poll, so it does not fence
// or wait for a running pipeline; that pipeline may have moved on since.
func Peek(ctx context.Context, opts []kgo.Opt, pipelineIDs []string) (map[string][]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, loadTimeout)
	defer cancel()
	cl, err := kgo.NewClient(append(opts[:len(opts):len(opts)],
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.FetchMaxWait(500*time.Millisecond),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{Topic: {0: kgo.NewOffset().AtStart()}}),
	)...)
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	want := map[string]bool{}
	for _, id := range pipelineIDs {
		want[id] = true
	}
	out := map[string][]byte{}
	for {
		pctx, pcancel := context.WithTimeout(ctx, 2*time.Second)
		fetches := cl.PollFetches(pctx)
		pcancel()
		if ctx.Err() != nil {
			return nil, fmt.Errorf("read %s: %w", Topic, ctx.Err())
		}
		if err := fetches.Err0(); err != nil && !errors.Is(err, context.DeadlineExceeded) {
			return nil, fmt.Errorf("read %s: %w", Topic, err)
		}
		if fetches.NumRecords() == 0 {
			return out, nil
		}
		fetches.EachRecord(func(r *kgo.Record) {
			if want[string(r.Key)] {
				out[string(r.Key)] = r.Value
			}
		})
	}
}
