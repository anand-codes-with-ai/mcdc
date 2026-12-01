# mcdc

Lightweight MongoDB to Kafka/Redpanda change data capture in a single Go binary.

> **Status: early development (milestone 4 of 5). Exactly-once, initial snapshot, Debezium and raw formats; no metrics yet. Not production ready.**

Goals for v0.1:

- One static binary, one YAML file. No Kafka Connect, no JVM, no external cache.
- Exactly-once delivery into Kafka for consumers using `isolation.level=read_committed`.
- Debezium-compatible MongoDB event envelope, plus a raw Extended JSON mode.
- MongoDB 6.0+ replica sets. CI tests 7.0, 8.0 and 9.0.

## Delivery guarantee

Each change event is written to Kafka exactly once, **as seen by consumers that
read with `isolation.level=read_committed`**. mcdc commits every batch of
events together with its MongoDB resume token in one Kafka transaction, and on
restart resumes from the last committed token.

- Consumers using `read_uncommitted` (the Kafka default) also see records from
  aborted transactions, which are later replayed. Set `read_committed`.
- With `images: update_lookup`, `fullDocument` is the document when mcdc read
  the event, not when it changed. A replayed batch can carry a newer one.
- One MongoDB transaction can be split across several Kafka transactions.
- Run one mcdc instance per pipeline. A second instance fences the first,
  which stops with an error.

The chaos tests (`test/chaos`) check this by killing mcdc with SIGKILL while
writers keep MongoDB busy: at random moments, and inside transactions (a
chaos-only build of mcdc kills itself between producing a batch and
committing it). A `read_committed` consumer must then see every mutation
exactly once and in order per document. Another chaos test kills mcdc during
a 200,000-document snapshot.

## Initial snapshot

With `snapshot: initial` (the default), a new pipeline first copies the
existing documents of its collections, as events with `operationType: "read"`
(mcdc's own type, like Debezium's `op: "r"`), then streams changes.

- **Point in time.** mcdc reads every collection from one MongoDB snapshot at
  cluster time T, and starts the change stream right after T. Each change is
  then delivered exactly once: either inside a document's read event or as a
  change event, never both.
- **Resumable.** Snapshot progress is committed with the read events in the
  same Kafka transaction. After a crash the snapshot continues from the last
  committed document, with no duplicates.
- **Long snapshots.** MongoDB keeps snapshot history only for
  `minSnapshotHistoryWindowInSeconds` (300 s by default). If the snapshot
  takes longer, mcdc logs a warning and continues with ordinary reads. Then a
  document changed during the snapshot can appear in its read event *and* in
  change events after it. The final state per `_id` is still correct, because
  every change after T is replayed in order. Raise the window for exact
  snapshots of large collections (it costs disk), or accept this.
- **Oplog.** The oplog must still contain T when the snapshot ends, or the
  stream cannot start (`ChangeStreamHistoryLost`).
- `snapshot: never` starts streaming from "now" with no copy.
- `on_history_lost: resnapshot` deletes the pipeline's offset and snapshots
  again when its resume point has left the oplog. Consumers then receive read
  events for every document again. The default, `fail`, stops mcdc.
- Collections added to the config later are not snapshotted.

## Event formats

### `format: debezium` (default)

Events match the Debezium MongoDB connector **3.7.1.Final** with its
defaults (`capture.mode: change_streams_update_full`,
`json.serialization.mode: legacy`, `tombstones.on.delete: true`) behind Kafka
Connect's `JsonConverter`, so existing Debezium consumers keep working:

- Same topics (`<topic_prefix>.<database>.<collection>`), key
  (`{"id": "<_id>"}`), envelope (`op` `r`/`c`/`u`/`d`, `before`, `after`,
  `updateDescription`, `source`, `ts_ms`) and schemas.
- `after`, `before`, `updatedFields` and the key `id` are JSON strings in the
  Java driver's format; mcdc produces them byte for byte.
- A tombstone (null value) follows each delete (`debezium.tombstones`).
- `debezium.schemas: false` drops the `{schema, payload}` wrapper, like
  `value.converter.schemas.enable=false`.

This is checked against events captured from a real Debezium 3.7.1.Final run
on the same writes (`test/golden/capture.sh`), not against the docs, which
describe newer versions in places.

Known differences:

- `source.version` is `mcdc-<version>`.
- `images: pre_post` gives `after` as MongoDB's post-image. Debezium 3.7.1
  (`change_streams_update_full_with_pre_image`) looks the document up instead.
- No transaction metadata topic (`transaction` is always null) and no heartbeat
  topic.
- Only the `legacy` JSON serialization mode.
- If the last configured collection is empty, no snapshot event carries
  `snapshot: "last"`.
- `_id`s of type binary or regex are written in the relaxed forms that
  updatedFields uses; Debezium's form for them was not captured.

### `format: raw`

The change stream event as canonical Extended JSON, keyed by
`{"_id": ...}`. Snapshot documents use `operationType: "read"`.

## Load and scaling

- **Bursts.** Batches grow with load, up to 5000 events or 8 MiB, one Kafka
  transaction each, and mcdc reads the next batch while it commits the current
  one. Measured on a laptop (Docker Desktop, single-node MongoDB 7.0 and
  Redpanda): a burst of 250,000 events (bulk inserts, one `updateMany`, one
  `deleteMany`) was delivered in about 5 s, about 50,000 events/s.
- **Backpressure.** mcdc reads only as fast as it commits; MongoDB holds the
  backlog in the oplog. If mcdc falls behind by more than the oplog window, the
  resume token is lost (`ChangeStreamHistoryLost`) and mcdc stops. Size the
  oplog for your worst burst or outage. mcdc logs throughput and lag every 30 s.
- **One pipeline is one change stream.** Its throughput has a ceiling set by
  MongoDB's single cursor and the Kafka commit loop. To go further, split
  collections across pipelines; each has its own stream and transactional ID.
- **Update-heavy loads.** `update_lookup` makes MongoDB look up the full
  document for every update. Enable `changeStreamPreAndPostImages` on the
  collections (`images: auto` then uses them) to avoid that cost.
- **Memory** stays bounded: at most about three batches in memory.
- **Redpanda latency.** A `read_committed` fetch can wait up to the consumer's
  `fetch.max.wait` (default 500 ms in the Java client, 5 s in franz-go) before
  it sees a commit. Lower it for latency-sensitive consumers.

## Failure handling

| Failure | What mcdc does | Tested by |
|---|---|---|
| mcdc crashes (`kill -9`) | Restarts from the last committed batch; aborted batches are replayed | `TestChaosKill9`, `TestChaosKillDuringSnapshot` |
| Kafka unavailable | Retries with backoff (1 s to 30 s); nothing advances without a commit | `TestKafkaOutage` (Redpanda paused 40 s) |
| MongoDB unavailable | The driver waits or mcdc restarts from the committed offset | `TestMongoOutage` (MongoDB paused 20 s) |
| A commit fails or its outcome is unknown | Aborts, then restarts from what Kafka committed | `TestPipelineFailedCommitsAreReplayedOnce` |
| Event larger than `kafka.max_record_bytes` | `on_oversize: fail` (default) stops mcdc; `dlq` writes a small record to `dlq_topic` instead, in the same transaction | `TestOversizeGoesToDLQ` |
| Resume point gone from the oplog | `on_history_lost: fail` (default) stops mcdc; `resnapshot` snapshots again | `TestHistoryLost` (real oplog rollover) |
| Database dropped or renamed | Stops mcdc | `TestPipelineDatabaseDropIsFatal` |
| A second mcdc runs the same pipeline | The newer one fences the older, which stops | `TestPipelineSecondInstanceFencesFirst` |

**Record size.** Set `kafka.max_record_bytes` to your broker's (or topic's)
max message size; the default is 1,000,000. mcdc keeps 256 bytes of it for
Kafka's framing. With `on_oversize: dlq`, the DLQ record holds the pipeline,
database, collection, operation, key, cluster time and size, not the
document (that is what did not fit). The DLQ topic must exist. Oversize
events count in `mcdc_dlq_records_total`.

## Monitoring

mcdc serves Prometheus metrics at `/metrics` and a health check at `/healthz`
on `http.addr` (default `:9090`).

| Metric | Meaning |
|---|---|
| `mcdc_lag_seconds` | Age of the last committed change event; 0 when caught up. Alert well before it nears your oplog window. |
| `mcdc_events_total{collection,op}` | Events committed to Kafka (`op`: insert, update, replace, delete, read) |
| `mcdc_transactions_total{result}` | Kafka transactions, `committed` or `failed` |
| `mcdc_commit_duration_seconds` | Produce and commit time per transaction |
| `mcdc_batch_events` | Change events per batch |
| `mcdc_last_commit_timestamp_seconds` | Time of the last commit, including idle heartbeats |
| `mcdc_snapshot_in_progress`, `mcdc_snapshot_documents_total{collection}` | Initial snapshot progress |
| `mcdc_restarts_total` | Restarts after errors |
| `mcdc_dlq_records_total{collection}` | Events sent to `dlq_topic` |

Every metric has a `pipeline` label. Go runtime and process metrics are
included.

`/healthz` returns 200 while every pipeline has committed in the last 2
minutes (idle pipelines commit a heartbeat every 10 s), else 503, with a JSON
body listing each pipeline.

## Development

```sh
go test ./...                                          # unit tests
docker compose -f deploy/docker-compose.yml up -d --wait
go test -tags integration ./test/integration/          # needs the compose stack
go test -tags chaos -v ./test/chaos/                   # kill -9 and burst tests
go run ./cmd/mcdc -check -config mcdc.example.yaml     # validates the config
```

## License

Apache-2.0
