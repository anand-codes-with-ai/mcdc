#!/usr/bin/env bash
# Records golden events. Debezium 3.7.1.Final and mcdc (raw mode) capture the
# same fixture writes (fixtures.js); the envelope tests pair each Debezium
# event with mcdc's raw event and check mcdc's Debezium encoder against it.
#
# Needs the dev stack:  docker compose -f deploy/docker-compose.yml up -d --wait
# Usage:                MONGO_PORT=27017 test/golden/capture.sh
# Output:               test/golden/debezium.jsonl, test/golden/raw.jsonl,
#                       test/golden/debezium-snapshot-two-collections.jsonl
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
port=${MONGO_PORT:-27017}
run=$(date +%s)
dc() { docker compose -f "$root/deploy/docker-compose.yml" "$@"; }
fixtures() { dc exec -T mongo mongosh --quiet --port "$port" --eval "var phase='$1';$(cat "$here/fixtures.js")"; }
rpk() { dc exec -T redpanda rpk "$@"; }
consume() { # topic count -> JSON lines {topic,key,value}
  rpk topic consume "$1" -o start -n "$2" -f '%t %k{base64} %v{base64}\n' | python3 -c '
import base64, json, sys
for line in sys.stdin:
    topic, k, v = (line.rstrip("\n").split(" ") + ["", ""])[:3]
    dec = lambda b: base64.b64decode(b).decode() if b else None
    print(json.dumps({"topic": topic, "key": dec(k), "value": dec(v)}, ensure_ascii=False))'
}

echo "== clean"
docker compose -f "$here/docker-compose.yml" down -v >/dev/null 2>&1 || true
rpk topic delete -r '^(dbz|dbzimg|mcdcg|mcdc_golden_).*' >/dev/null 2>&1 || true
rpk topic create mcdcg.golden.lookup mcdcg.golden.images -p 1 >/dev/null

echo "== seed"
fixtures seed

echo "== start Debezium"
docker compose -f "$here/docker-compose.yml" up -d --wait
register() { # name prefix collection extra-json
  docker compose -f "$here/docker-compose.yml" exec -T connect curl -sf -X PUT -H 'Content-Type: application/json' \
    "localhost:8083/connectors/$1/config" -d "{
    \"connector.class\": \"io.debezium.connector.mongodb.MongoDbConnector\",
    \"mongodb.connection.string\": \"mongodb://localhost:$port/?replicaSet=rs0\",
    \"topic.prefix\": \"$2\",
    \"collection.include.list\": \"golden.$3\",
    \"snapshot.mode\": \"initial\" $4 }" >/dev/null
}
register dbz-lookup dbz lookup ''
# Debezium 3.7.1 property; newer docs use capture.mode.pre.image/post.image.
register dbz-images dbzimg images ', "capture.mode": "change_streams_update_full_with_pre_image"'
# Both collections in one connector: shows snapshot markers across collections.
register dbz-all dbzall '.*' ''

echo "== start mcdc"
go build -o "$here/.mcdc" "$root/cmd/mcdc"
cat > "$here/.mcdc.yaml" <<YAML
pipelines:
  - id: golden-lookup-$run
    mongo: {uri: "mongodb://localhost:$port/?replicaSet=rs0", database: golden, collections: [lookup]}
    kafka: {brokers: ["localhost:19092"], topic_prefix: mcdcg}
    format: raw
    images: update_lookup
  - id: golden-images-$run
    mongo: {uri: "mongodb://localhost:$port/?replicaSet=rs0", database: golden, collections: [images]}
    kafka: {brokers: ["localhost:19092"], topic_prefix: mcdcg}
    format: raw
    images: pre_post
YAML
"$here/.mcdc" -config "$here/.mcdc.yaml" 2>"$here/.mcdc.log" &
mcdc=$!
trap 'kill $mcdc 2>/dev/null; docker compose -f "$here/docker-compose.yml" down -v >/dev/null 2>&1; rm -f "$here/.mcdc" "$here/.mcdc.yaml"' EXIT

wait_topic() { # topic: wait until it exists, failing early if a connector failed
  for _ in $(seq 120); do
    rpk topic describe "$1" >/dev/null 2>&1 && return
    for c in dbz-lookup dbz-images dbz-all; do
      if docker compose -f "$here/docker-compose.yml" exec -T connect curl -s "localhost:8083/connectors/$c/status" | grep -q FAILED; then
        docker compose -f "$here/docker-compose.yml" exec -T connect curl -s "localhost:8083/connectors/$c/status"
        exit 1
      fi
    done
    sleep 1
  done
  echo "topic $1 never appeared" >&2; exit 1
}

echo "== wait for snapshots (9 documents per collection)"
for t in dbz.golden.lookup dbzimg.golden.images dbzall.golden.lookup dbzall.golden.images mcdcg.golden.lookup mcdcg.golden.images; do
  wait_topic "$t"
  consume "$t" 9 >/dev/null
done

echo "== changes"
fixtures changes

echo "== collect"
# Per collection: 9 snapshot reads + 13 changes; Debezium adds 2 tombstones.
{ consume dbz.golden.lookup 24; consume dbzimg.golden.images 24; } >"$here/debezium.jsonl"
{ consume dbzall.golden.lookup 9; consume dbzall.golden.images 9; } >"$here/debezium-snapshot-two-collections.jsonl"
{ consume mcdcg.golden.lookup 22; consume mcdcg.golden.images 22; } >"$here/raw.jsonl"
wc -l "$here/debezium.jsonl" "$here/raw.jsonl"
