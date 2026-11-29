# mcdc

Lightweight MongoDB to Kafka/Redpanda change data capture in a single Go binary.

> **Status: early development (milestone 1 of 5). Not usable yet.**

Goals for v0.1:

- One static binary, one YAML file. No Kafka Connect, no JVM, no external cache.
- Exactly-once delivery into Kafka for consumers using `isolation.level=read_committed`.
- Debezium-compatible MongoDB event envelope, plus a raw Extended JSON mode.
- MongoDB 6.0+ replica sets. CI tests 7.0, 8.0 and 9.0.

## Development

```sh
go test ./...                                          # unit tests
docker compose -f deploy/docker-compose.yml up -d --wait
go test -tags integration ./test/integration/          # needs the compose stack
go run ./cmd/mcdc -config mcdc.example.yaml            # validates the config
```

## License

Apache-2.0
