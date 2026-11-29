// Package offsets stores each pipeline's MongoDB resume token in a compacted
// Kafka topic, keyed by pipeline ID.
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

type value struct {
	V           int             `json:"v"`
	ResumeToken json.RawMessage `json:"resume_token"` // canonical Extended JSON
	UpdatedAt   time.Time       `json:"updated_at"`
}

// Record builds the offsets record that stores token for pipelineID.
func Record(pipelineID string, token bson.Raw, now time.Time) (*kgo.Record, error) {
	tok, err := bson.MarshalExtJSON(token, true, false)
	if err != nil {
		return nil, fmt.Errorf("encode resume token: %w", err)
	}
	v, err := json.Marshal(value{V: 1, ResumeToken: tok, UpdatedAt: now.UTC()})
	if err != nil {
		return nil, err
	}
	return &kgo.Record{Topic: Topic, Key: []byte(pipelineID), Value: v}, nil
}

// decode returns the token stored in an offsets record value. A nil or empty
// value is a tombstone and means no stored token.
func decode(v []byte) (bson.Raw, error) {
	if len(v) == 0 {
		return nil, nil
	}
	var val value
	if err := json.Unmarshal(v, &val); err != nil {
		return nil, fmt.Errorf("decode offsets record: %w", err)
	}
	if val.V != 1 {
		return nil, fmt.Errorf("offsets record version %d is not supported", val.V)
	}
	var token bson.Raw
	if err := bson.UnmarshalExtJSON(val.ResumeToken, true, &token); err != nil {
		return nil, fmt.Errorf("decode resume token: %w", err)
	}
	return token, nil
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

// Load returns the latest token stored for pipelineID, or nil if none.
// It reads the whole topic; compaction keeps that small.
func Load(ctx context.Context, adm *kadm.Client, seeds []string, pipelineID string) (bson.Raw, error) {
	ends, err := adm.ListEndOffsets(ctx, Topic)
	if err != nil {
		return nil, fmt.Errorf("list %s end offsets: %w", Topic, err)
	}
	end, ok := ends.Lookup(Topic, 0)
	if !ok || end.Err != nil {
		return nil, fmt.Errorf("list %s end offsets: %v", Topic, end.Err)
	}
	if end.Offset == 0 {
		return nil, nil
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(seeds...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{Topic: {0: kgo.NewOffset().AtStart()}}),
	)
	if err != nil {
		return nil, err
	}
	defer cl.Close()

	var latest []byte
	found := false
	for last := int64(-1); last < end.Offset-1; {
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
