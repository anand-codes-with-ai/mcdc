# mcdc — Lightweight MongoDB -> Kafka/Redpanda CDC (single Go binary)

## What this is
An open-source (Apache-2.0) single static binary that streams MongoDB change
streams into Kafka or Redpanda, with exactly-once delivery into Kafka and a
Debezium-compatible event envelope.

## Positioning (keep README honest)
- Debezium / MongoDB Kafka Connector: require a Kafka Connect (JVM) cluster.
  Debezium Server runs the Debezium connector standalone (one JVM process,
  Kafka sink, own offset store); Red Hat's build calls it a developer preview.
- Redpanda Connect `mongodb_cdc`: single Go binary, but CDC inputs require a paid
  Enterprise license when self-managed; checkpoints via an external cache (e.g. Redis).
- Conduit Mongo connector: requires the Conduit platform.
- README makes no claims about other tools' delivery guarantees (unverified).
- mcdc: free, one binary, one YAML file, exactly-once into Kafka, drop-in for
  Debezium consumers.

## Core design

### Event flow
```
MongoDB change stream --> mcdc --> data topic(s)
        ^                   |
        +-- resume token ---+--> offsets topic (compacted), same Kafka transaction
```

### Exactly-once into Kafka (headline feature)
- Each pipeline has a stable `transactional.id` (zombie fencing).
- Loop: read a batch of change events -> begin txn -> produce events -> produce
  offset record {pipeline_id: resume_token} to compacted `__mcdc_offsets` ->
  commit txn.
- On start: read latest offset record for pipeline_id from `__mcdc_offsets`
  (read_committed) and resume the change stream with `startAfter`.
- Guarantee scope: exactly-once INTO Kafka for consumers using
  `isolation.level=read_committed`. Document this precisely — no overclaiming.

### Initial snapshot -> stream handover
- Record cluster time T, snapshot collection(s), then open change stream at
  `startAtOperationTime = T`.
- Overlap can produce duplicate events for docs changed during snapshot; events
  are keyed by `_id` so downstream upserts are idempotent. Evaluate whether we can
  do better and propose; document whatever guarantee we actually give.
- Snapshot events use op = "r" (read), Debezium-style.

### Ordering & partitioning
- Kafka message key = document `_id` -> per-document ordering.

### Failure handling
- `ChangeStreamHistoryLost` (resume token fell off the oplog) -> configurable:
  fail loudly (default) or auto re-snapshot.
- Kafka unavailable -> back off, never advance resume token without commit.
- Messages over broker max size -> configurable: fail or route to DLQ topic.

### Event format
- Debezium MongoDB-compatible envelope (op, before/after, source block, ts_ms).
  VERIFY the exact Debezium MongoDB change-stream event format against Debezium
  docs before implementing — do not guess field names.
- Also a "raw" mode emitting the change stream document as Extended JSON.

## MVP scope (v0.1)
- Replica sets (MongoDB 6.0+, needed for pre/post images); one or more collections.
  CI matrix: 7.0, 8.0, 9.0 (supported lines as of 2026-11; 6.0 is EOL since
  2025-07-31, kept as floor because it is still widely deployed)
- Debezium-compatible JSON + raw mode
- Pre/post images if collection has `changeStreamPreAndPostImages` enabled,
  else `fullDocument: updateLookup` (configurable)
- Single YAML config, Prometheus `/metrics`, `/healthz`

## Verified design decisions (checked against official docs, 2026-11-29)
Sources: Debezium 3.7 MongoDB connector docs, franz-go kgo v1.22.3 / kadm v1.20.0
docs, MongoDB manual (change streams).

### Debezium envelope (verified against captured Debezium 3.7.1.Final events)
- Captured with test/golden/capture.sh; envelope tests pair each Debezium
  record with mcdc's raw event for the same change. Docs describe newer
  versions (e.g. capture.mode.pre.image, json.serialization.mode docs, `rs`,
  `h`, resume_token) and are NOT what 3.7.1 emits.
- 3.7.1 settings: `capture.mode` change_streams | change_streams_update_full
  (default) | ..._with_pre_image variants; json.serialization.mode legacy.
- Payload fields: before, after, updateDescription, source, op, ts_ms,
  transaction. Source: version, connector, name, ts_ms, snapshot (string
  enum "true"/"last"/"false"), db, sequence, ts_us, ts_ns, collection, ord,
  lsid, txnNumber, wallTime. Change events: source.ts_ms = wallTime ms,
  ord = clusterTime increment. Reads: ord -1, processing time.
- replace is op "u" with updateDescription null; removedFields/truncatedArrays
  null when empty; tombstone after each delete.
- JSON strings follow the Java driver: after/before/lsid strict v1 with ","
  separators; updatedFields relaxed v2 with ", "; key id relaxed with ",".
  Names are followed by ": ". Doubles = Java Double.toString with "E+".
  Escapes = Java (UTF-16 surrogates, lowercase hex). See envelope/javajson.go.

### Kafka transactions (franz-go)
- Startup order: new transactional client per run, commit a marker record
  (`<id>#start`) in a transaction (InitProducerID fences zombies and aborts
  their open txn), THEN read `__mcdc_offsets` with read_committed until the
  marker's offset. Do NOT stop at the last stable offset: read_committed never
  returns aborted records or txn markers, so a log ending in them hangs.
- Fencing shows up as `ProducerFenced` or `InvalidProducerEpoch` (a zombie's
  late commit gets the latter). Both are fatal.
- `ProducerLinger(0)`: ProduceSync hands over the whole batch; the 10ms
  default linger only delays every transaction and shrinks the kill window.
- read_committed fetches can wait the full `FetchMaxWait` (franz-go default
  5s) on Redpanda before seeing a commit; use short waits in tests/loaders.
- `EndTransaction` does not flush: `Flush` before it.
- Any failed or uncertain `EndTransaction`: retry with `TryAbort`, drop the
  in-memory resume token, re-read offsets from Kafka, reopen the change stream.
  The offsets topic is the only source of truth.
- Default `TransactionTimeout` is 40s, counted from the first produced record.
  Bound batches by count, bytes and time well under it.
- Check record size before producing: an oversize record inside a txn fails
  the whole txn. Route to DLQ or fail before produce.
- `__mcdc_offsets`: compacted, single partition, key = pipeline_id.

### Change streams
- `startAfter` and `resumeAfter` behave the same except `startAfter` can resume
  after an invalidate event. Use `startAfter`. Both need the token in the oplog.
- One database-level change stream per pipeline, `$match` on `ns` for the
  configured collections: one resume token per pipeline, and a collection drop
  does not invalidate the stream.
- Heartbeat: periodically commit the post-batch resume token so idle pipelines
  do not fall off the oplog (Debezium has `heartbeat.interval.ms` for this).
  Verify Go driver v2 `ChangeStream.ResumeToken()` behavior on empty batches.
- `updateLookup` returns the current document, not the state at change time.
  Document this.
- Events over 16 MB fail with BSONObjectTooLarge (10334) unless the stream
  ends with `$changeStreamSplitLargeEvent` (7.0+, 6.0.9+). Fragments carry
  `splitEvent {fragment, of}` and each has a token; a middle fragment's
  token resumes at the next fragment, so only commit tokens after the last.

### Snapshot (verified 2026-11-29 with probes against MongoDB 7.0)
- Snapshot session (`SetSnapshot(true)`): `SnapshotTime()` is set after the
  first read of an existing (even empty) collection, but NOT for a collection
  that does not exist. So mcdc picks T from `hello` lastWrite.majorityOpTime
  and opens the session with `SetSnapshotTime(T)`.
- A snapshot at T includes the write at exactly T, and a stream with
  `startAtOperationTime = T` returns it too: start the stream at T+1.
- `find().hint({_id:1}).min({_id: last})` works inside snapshot sessions
  across mixed _id types; `min` is inclusive. `$gt` would skip other types.
- `SnapshotTooOld` (239) / `SnapshotUnavailable` (246): history window ran out.
  MongoDB drops history only while its clock moves (writes happening).
- `ChangeStreamHistoryLost` (286) needs a truncated oplog. An oplog still
  starting at "initiating set" accepts any old start time. Tests must shrink
  (`replSetResizeOplog`, min 990 MB) and roll it.
- Dev-mode Redpanda has a small partition budget: tests delete their topics,
  and must check `CreateTopics` per-topic errors.

## Explicit non-goals for v0.1
- Sharded clusters
- Avro / Schema Registry (later)
- Sinks other than Kafka-protocol brokers
- Any UI

## Tech
- Latest stable Go, `CGO_ENABLED=0` static builds
- Official MongoDB Go driver (v2)
- franz-go (kgo) for Kafka — pure Go, supports transactions
- prometheus/client_golang
- goreleaser + Docker image (later milestone)

## Suggested layout (propose changes if you disagree)
```
cmd/mcdc/              main
internal/config/       YAML config + validation
internal/source/       change stream reader, snapshotter
internal/offsets/      offsets topic read/write
internal/sink/         transactional Kafka producer
internal/envelope/     debezium + raw encoders
internal/metrics/
deploy/                docker-compose: Mongo replica set + Redpanda
test/chaos/            crash/restart correctness tests
```

## Testing strategy (correctness is the product)
- Unit tests for envelope encoding against golden Debezium-format events.
- Integration via docker-compose (Mongo replica set + Redpanda).
- CHAOS TEST (headline of README): run a writer producing N known mutations,
  `kill -9` mcdc at random points repeatedly, restart, then verify with a
  read_committed consumer: every mutation present exactly once, per-_id order
  preserved. Publish these results.
- Test ChangeStreamHistoryLost by shrinking oplog in test env.

## Milestones
1. Skeleton, CI, docker-compose (Mongo RS + Redpanda), config loading
2. Change stream -> Kafka, at-least-once, raw mode
3. Transactional producer + offsets topic -> exactly-once; chaos test harness
4. Snapshot + handover, Debezium envelope
5. Metrics, failure modes, README with chaos-test results, goreleaser, v0.1.0

## Working rules for Claude
- ALWAYS propose a plan and wait for my explicit approval before writing code.
- One milestone at a time; small, reviewable commits.
- Tests alongside code; run them before declaring done.
- Branches and pull requests for every change. Never commit or push to `main`
  directly. Work on a branch (`feat/...`, `fix/...`, `docs/...`, `test/...`,
  `ci/...`), push the branch, open a PR with `gh pr create`. I review and merge;
  never merge a PR yourself.
- Verify MongoDB/Kafka/Debezium behavior against official docs when uncertain;
  never assume transaction or change-stream semantics.
- Be direct; flag bad design choices, including mine.
