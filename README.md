# mcdc

MongoDB change data capture into Kafka or Redpanda: one static binary, one
YAML file, exactly-once into Kafka, Debezium-compatible events.

- **Exactly-once into Kafka.** Each batch of change events and its MongoDB
  resume position are committed in one Kafka transaction. Consumers that read
  with `isolation.level=read_committed` see every change once, even when mcdc
  is killed mid-transaction ([chaos results](#chaos-test-results)).
- **Drop-in for Debezium consumers.** The default output matches the Debezium
  MongoDB connector 3.7.1.Final, down to the bytes of its JSON strings,
  checked against a real Debezium run.
- **Initial snapshot without overlap.** Existing documents are copied from one
  point-in-time MongoDB snapshot, and streaming starts right after it.
- **Nothing else to run.** No Kafka Connect, no JVM, no external checkpoint
  store: positions live in a compacted Kafka topic.
- **Observable.** Prometheus `/metrics` (including lag) and `/healthz`.

**Status:** v0.1.0, the first release. MongoDB 6.0+ replica sets; CI tests
MongoDB 7.0, 8.0 and 9.0 against Redpanda, and MongoDB 8.0 against Apache
Kafka 4.3 (KRaft). Sharded clusters are not
supported yet ([limitations](#limitations)).

## Quick start

You need a MongoDB 6.0+ **replica set** (change streams need the oplog) and
Kafka or Redpanda with transactions enabled, which is the default for both.
On Apache Kafka with fewer than 3 brokers, set
`transaction.state.log.replication.factor` and
`transaction.state.log.min.isr` to at most the broker count: the defaults (3
and 2) leave transactions without a coordinator. mcdc then logs that hint
after about a minute and keeps retrying.
The MongoDB user needs the `read` role on the database.

**1. Install** a binary from the
[releases page](https://github.com/anand-codes-with-ai/mcdc/releases) or use
the image:

```sh
curl -L https://github.com/anand-codes-with-ai/mcdc/releases/download/v0.1.0/mcdc_0.1.0_linux_amd64.tar.gz | tar xz
# or
docker pull ghcr.io/anand-codes-with-ai/mcdc:v0.1.0
```

**2. Create one topic per collection**, named
`<topic_prefix>.<database>.<collection>`. mcdc does not create data topics:
the partition count decides how keys spread, so it is your choice. mcdc
creates its own offsets topic, `__mcdc_offsets` (compacted).

```sh
rpk topic create shop.shop.orders shop.shop.customers -p 6
# or: kafka-topics.sh --bootstrap-server localhost:9092 --create --topic shop.shop.orders --partitions 6
```

**3. Write `mcdc.yaml`:**

```yaml
pipelines:
  - id: shop
    mongo:
      uri: "mongodb://user:pass@mongo1:27017/?replicaSet=rs0"
      database: shop
      collections: [orders, customers]
    kafka:
      brokers: ["localhost:9092"]
      topic_prefix: shop
```

**4. Run it:**

```sh
./mcdc -config mcdc.yaml          # -check only validates the config
# or
docker run -v "$PWD/mcdc.yaml:/etc/mcdc/mcdc.yaml:ro" -p 9090:9090 ghcr.io/anand-codes-with-ai/mcdc:v0.1.0
```

mcdc snapshots the existing documents, then streams changes. Stop it with
SIGINT or SIGTERM; it finishes the current batch first.

**5. Consume with `read_committed`:**

```sh
kcat -C -b localhost:9092 -t shop.shop.orders -X isolation.level=read_committed
```

## Configuration

Every option, with its default:

```yaml
pipelines:                      # one or more; each has its own change stream
  - id: shop                    # required. Stable: Kafka transactional.id is
                                # mcdc-<id> and offsets are keyed by it.
                                # Renaming a pipeline starts it from scratch.
    mongo:
      uri: "mongodb://..."      # required; must reach a replica set
      database: shop            # required
      collections: [orders]     # required; one stream covers them all
    kafka:
      brokers: ["host:9092"]    # required
      topic_prefix: shop        # required; topics are <prefix>.<db>.<collection>
      max_record_bytes: 1000000 # your broker's or topic's max message size
      client_id: mcdc
      tls:
        enabled: false
        ca_file: ""             # PEM; default: the system's trusted roots
        cert_file: ""           # client certificate (mTLS), with key_file
        key_file: ""
        insecure_skip_verify: false # never in production
      sasl:
        mechanism: ""           # plain | scram-sha-256 | scram-sha-512 | aws-msk-iam
        username: ""
        password: ""            # use ${ENV_VAR}, see below
    format: debezium            # debezium | raw
    debezium:
      schemas: true             # {schema, payload} wrapper, like JsonConverter schemas.enable
      tombstones: true          # null-value record after each delete
    images: auto                # auto: pre/post images if every collection has
                                #   changeStreamPreAndPostImages enabled, else update_lookup
                                # pre_post | update_lookup
    snapshot: initial           # initial | never
    on_history_lost: fail       # fail | resnapshot
    on_oversize: fail           # fail | dlq
    dlq_topic: ""               # required with on_oversize: dlq; must exist
http:
  addr: ":9090"                 # /metrics and /healthz
```

Unknown keys are rejected, and mcdc reports every config error at once.

**Secrets from the environment.** Any value can use `${NAME}` or
`${NAME:-default}`; mcdc expands them when it loads the file. A variable that
is not set and has no default is an error, never an empty string. Write `$$`
for a literal `$`. Inside `{ }` flow mappings, quote the value:
`{password: "${KAFKA_PASSWORD}"}`.

```yaml
    mongo:
      uri: "mongodb://mcdc:${MONGO_PASSWORD}@mongo1:27017/?replicaSet=rs0"
    kafka:
      tls: {enabled: true}
      sasl:
        mechanism: scram-sha-512
        username: mcdc
        password: ${KAFKA_PASSWORD}
```

**Kafka authentication.** TLS and SASL PLAIN / SCRAM are tested end to end
(`TestKafkaTLSAndSASL`). `aws-msk-iam` takes credentials from the AWS SDK's
default chain (environment, shared profile, EKS web identity, container or
instance role) and needs `tls.enabled: true`; it is **untested** against
real MSK so far. Wrong credentials or an untrusted broker certificate stop
mcdc at once with an error naming the setting, instead of retrying.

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

## Chaos test results

Correctness is the product, so every pull request runs these against the real
mcdc binary and MongoDB 8.0 in CI, once against Redpanda and once against
Apache Kafka 4.3. Numbers from the Redpanda CI run of the last change before
v0.1.0:

| Test | What happens | Volume | Lost | Duplicated | Reordered |
|---|---|---|---|---|---|
| `TestChaosKill9` | 25 `kill -9`s while writers run; 12 land between produce and commit | 125,700 mutations, 4,720 aborted records seen by a `read_uncommitted` reader | 0 | 0 | 0 |
| `TestChaosKillDuringSnapshot` | 12 kills during a snapshot | 200,000 documents, 13 snapshot resumes | 0 | 0 | 0 |
| `TestKafkaOutage` | Redpanda paused 40 s under load | 185,100 mutations | 0 | 0 | 0 |
| `TestMongoOutage` | MongoDB paused 20 s | 2,000 mutations | 0 | 0 | 0 |
| `TestHistoryLost` | Oplog rolled past stopped pipelines | `resnapshot` copies again, `fail` stops | | | |
| `TestBurst` | Bulk inserts, one `updateMany`, one `deleteMany` | 125,000 events at about 37,000 events/s on a CI runner | 0 | 0 | 0 |

A consumer reading with `read_committed` checks every mutation: present
exactly once, in order per document. The tests also fail if they stop
proving anything, for example if no kill landed inside a transaction. Run
them yourself:

```sh
docker compose -f deploy/docker-compose.yml up -d --wait
go test -tags chaos -v -timeout 30m ./test/chaos/
```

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

### Changing the collection list

You can edit `collections` and restart mcdc; the pipeline keeps its offset.

- **Added collections** get a snapshot of their own at a new time T2: their
  documents arrive as read events, and their changes at or before T2 are
  dropped because the snapshot already holds them. The other collections
  pause while it runs, then continue from their saved position, so nothing
  is lost or repeated. This also works while the initial snapshot is still
  running.
- **Removed collections** are no longer streamed. Adding one back later
  snapshots it again.
- With `snapshot: never`, added collections only stream changes from their
  saved position onwards.
- **Changing `database`** is refused: use a new pipeline `id`.

The saved stream position does not move during an added-collection
snapshot, so, as with the initial snapshot, the oplog must still hold it
when the snapshot ends.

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

## Failure handling

| Failure | What mcdc does | Tested by |
|---|---|---|
| mcdc crashes (`kill -9`) | Restarts from the last committed batch; aborted batches are replayed | `TestChaosKill9`, `TestChaosKillDuringSnapshot` |
| Kafka unavailable | Retries with backoff (1 s to 30 s); nothing advances without a commit | `TestKafkaOutage` (Redpanda paused 40 s) |
| MongoDB unavailable | The driver waits or mcdc restarts from the committed offset | `TestMongoOutage` (MongoDB paused 20 s) |
| A commit fails or its outcome is unknown | Aborts, then restarts from what Kafka committed | `TestPipelineFailedCommitsAreReplayedOnce` |
| Event larger than `kafka.max_record_bytes` | `on_oversize: fail` (default) stops mcdc; `dlq` writes a small record to `dlq_topic` instead, in the same transaction | `TestOversizeGoesToDLQ` |
| Change event over MongoDB's 16 MB limit (e.g. pre- and post-images of a 9 MB document) | Read in fragments with `$changeStreamSplitLargeEvent` and joined, then handled like any event (DLQ or fail when over `max_record_bytes`). Without split support (MongoDB before 6.0.9) mcdc stops with a clear error | `TestSplitEventsAreJoined`, `TestLargeEventGoesToDLQ` |
| Resume point gone from the oplog | `on_history_lost: fail` (default) stops mcdc; `resnapshot` snapshots again | `TestHistoryLost` (real oplog rollover) |
| Database dropped or renamed | Stops mcdc | `TestPipelineDatabaseDropIsFatal` |
| A second mcdc runs the same pipeline | The newer one fences the older, which stops | `TestPipelineSecondInstanceFencesFirst` |

**Record size.** Set `kafka.max_record_bytes` to your broker's (or topic's)
max message size; the default is 1,000,000. mcdc keeps 256 bytes of it for
Kafka's framing. With `on_oversize: dlq`, the DLQ record holds the pipeline,
database, collection, operation, key, cluster time and size, not the
document (that is what did not fit). The DLQ topic must exist. Oversize
events count in `mcdc_dlq_records_total`.

**Events over 16 MB.** On MongoDB 7.0+ and 6.0.9+ mcdc adds
`$changeStreamSplitLargeEvent` to the change stream. A batch never ends
inside a split event, so a saved offset always points after a whole event.
MongoDB cannot split a single field over 16 MB. `images: update_lookup`
makes events smaller, since it carries no pre-image.

### Inspecting and resetting a pipeline's offset

```sh
mcdc offsets show  -config mcdc.yaml [-pipeline shop]   # read-only
mcdc offsets reset -config mcdc.yaml  -pipeline shop -yes
```

`show` prints the committed position of each pipeline (the offsets record:
resume token, or snapshot progress). It does not disturb a running mcdc.

`reset` deletes one pipeline's position: its next run starts like a new
pipeline, and with `snapshot: initial` sends every document again as read
events. Use it after `ChangeStreamHistoryLost` with `on_history_lost: fail`.
Stop mcdc first. If it is still running, the reset fences it (same
transactional ID) and it stops with a fenced error, so it cannot overwrite
the reset. Without `-yes`, `reset` only says what it would do.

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

## How it compares

| | Runs as | Also needs | Where the resume position is stored |
|---|---|---|---|
| **mcdc** | One Go binary | Nothing | Kafka topic, in the same transaction as the events |
| Debezium MongoDB connector | Kafka Connect (JVM) | A Kafka Connect cluster | Kafka Connect offsets |
| Debezium Server | One JVM process | Nothing (Red Hat's build is a developer preview) | Its own offset store |
| MongoDB Kafka Connector | Kafka Connect (JVM) | A Kafka Connect cluster | Kafka Connect offsets |
| Redpanda Connect `mongodb_cdc` | One Go binary | An Enterprise license when self-managed; a cache (e.g. Redis) for checkpoints | The external cache |

mcdc's exactly-once claim is the one tested above; check each project's docs
for its own delivery guarantees.

## Limitations

- **Sharded clusters** are not supported.
- **One change stream per pipeline**, so one pipeline has a throughput
  ceiling; split collections across pipelines to scale out.
- **DDL events are ignored.** Dropping a collection produces no delete
  events; dropping or renaming the database stops mcdc.
- **Kafka-protocol brokers only**, JSON only (no Avro or Schema Registry).
- **Debezium compatibility** has the known differences listed
  [above](#format-debezium-default).

## Upgrading

- **From v0.1:** existing offsets keep working. The first restart assumes
  the saved offset covers the collections in the config. New offsets
  records use version 2, which v0.1 refuses to read, so after upgrading
  you cannot go back to v0.1 without resetting the offset.

## Development

```sh
go test ./...                                          # unit tests
docker compose -f deploy/docker-compose.yml up -d --wait
go test -tags integration ./test/integration/          # needs the compose stack
go test -tags chaos -v -timeout 30m ./test/chaos/      # kill -9, outage, snapshot, burst
test/golden/capture.sh                                 # re-capture Debezium golden events
go run ./cmd/mcdc -check -config mcdc.example.yaml     # validates the config
```

## License

Apache-2.0
