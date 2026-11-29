# mcdc

Lightweight MongoDB to Kafka/Redpanda change data capture in a single Go binary.

> **Status: early development (milestone 3 of 5). Exactly-once raw mode; no snapshot, no metrics yet. Not production ready.**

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
- With no committed offset, a pipeline starts from "now" (no initial snapshot
  yet).

The chaos test (`test/chaos`) kills mcdc with `kill -9` 25 times while writers
keep MongoDB busy, then checks that every mutation arrived exactly once and in
order per document.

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
