#!/usr/bin/env bash
# Measure shapeshift's memory and CPU over a session (profile.sh), against a Postgres and a Kafka
# cluster of BROKERS nodes started here, on a network of their own. Run it from shapeshift's
# workspace root:
#
#   examples/bench/session/run.sh                         # the baseline
#   PARTITIONS=6 BROKERS=3 examples/bench/session/run.sh   # a wider feed
#   SCENARIOS=sync CHUNK=10000 examples/bench/session/run.sh
#
# profile.sh lists the parameters; this script adds:
#   BROKERS       Kafka nodes, each a broker and a controller (1)
#   PARTITIONS    partitions of the feed topic (1)
#   ENGINE        docker or podman (whichever is found first)
#   IMAGE         the image profile.sh runs in (shapeshift-lab:dev, the workshop's lab shell,
#                 built from this checkout when it is missing; LAB_REBUILD=1 rebuilds it)
#   OUT           where results go on the host (examples/bench/session/results)
#   KEEP=1        leave the containers running afterwards
#
# Every result is one JSON line in $OUT/session.jsonl, with the parameters it ran with, so runs
# with different parameters compare line by line.
set -euo pipefail
export MSYS_NO_PATHCONV=1   # Git Bash: pass container paths (/opt/...) through as written
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../.." && pwd)
ENGINE=${ENGINE:-$(command -v docker || command -v podman)}   # may carry flags: "podman --connection x"
IMAGE=${IMAGE:-shapeshift-lab:dev}
BROKERS=${BROKERS:-1}; PARTITIONS=${PARTITIONS:-1}
OUT=${OUT:-$here/results}; mkdir -p "$OUT"
NET=ssbench; SUBNET=${SUBNET:-10.213.74}   # clear of Podman's 10.88/16 and its 10.89.x/24 networks; set it if it clashes
KAFKA_IMAGE=docker.io/apache/kafka:3.9.2
PG_IMAGE=docker.io/library/postgres:16-bookworm
e() { $ENGINE "$@"; }
# A host path as the engine wants it (a Windows path under Git Bash).
hostpath() { if command -v cygpath > /dev/null; then cygpath -m "$1"; else printf '%s' "$1"; fi; }

down() {
  [ "${KEEP:-}" = 1 ] && return
  e rm -f ssbench-pg $(seq -f 'ssbench-kafka-%g' 1 "$BROKERS") ssbench-profile > /dev/null 2>&1 || true
  e network rm "$NET" > /dev/null 2>&1 || true
}
trap down EXIT

if [ "${LAB_REBUILD:-}" = 1 ] || ! e image inspect "$IMAGE" > /dev/null 2>&1; then
  echo "building $IMAGE from $root (about ten minutes the first time)"
  e build -f "$(hostpath "$root")/workshop/kit/lab.Dockerfile" -t "$IMAGE" "$(hostpath "$root")"
fi

down
e network create --subnet "$SUBNET.0/24" "$NET" > /dev/null

e run -d --name ssbench-pg --network "$NET" -e POSTGRES_USER=bench -e POSTGRES_PASSWORD=bench \
  -e POSTGRES_DB=bench "$PG_IMAGE" > /dev/null

# Each node is a broker and a controller; the quorum is every node.
voters=$(seq 1 "$BROKERS" | awk -v s="$SUBNET" '{printf "%s%d@%s.%d:9093", (NR > 1 ? "," : ""), $1, s, 49 + $1}')
rf=$((BROKERS < 3 ? BROKERS : 3))
for i in $(seq 1 "$BROKERS"); do
  ip="$SUBNET.$((49 + i))"
  e run -d --name "ssbench-kafka-$i" --network "$NET" --ip "$ip" \
    -e KAFKA_NODE_ID="$i" -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
    -e KAFKA_ADVERTISED_LISTENERS="PLAINTEXT://$ip:9092" \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS="$voters" -e CLUSTER_ID=c3NiZW5jaC1zZXNzaW9uMQ \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR="$rf" -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR="$rf" \
    -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
    "$KAFKA_IMAGE" > /dev/null
done
KAFKA="$SUBNET.50:9092"
TOPIC=pg.public.orders

echo "waiting for Postgres and $BROKERS Kafka node(s)"
until e exec ssbench-pg pg_isready -U bench -d bench -q; do sleep 1; done
until e exec ssbench-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$KAFKA" --create \
    --topic "$TOPIC" --partitions "$PARTITIONS" --replication-factor "$rf" > /dev/null 2>&1; do sleep 2; done
echo "topic $TOPIC: $PARTITIONS partition(s), replication $rf"

# The profile runs in Postgres's network namespace, so Postgres is localhost (the source allows
# plaintext only to a local host) and Kafka is reached on the bench network.
e run --rm --name ssbench-profile --network container:ssbench-pg \
  -v "$(hostpath "$here"):/bench:ro" -v "$(hostpath "$OUT"):/results" \
  -e KAFKA="$KAFKA" -e TOPIC="$TOPIC" -e BROKERS="$BROKERS" -e PARTITIONS="$PARTITIONS" \
  -e SHAPESHIFT_POSTGRES_PASSWORD=bench \
  $(for v in WORK SCENARIOS ROWS POSTS POST_RECORDS FLUSH_BYTES FLUSH_SECONDS INGEST_WAIT POST_EVERY_MS SEED_ROWS CHANGES CHUNK FOLLOW_SECONDS CHANGE_RATE SYNC_EVERY; do
      [ -n "${!v:-}" ] && printf -- '-e %s=%s ' "$v" "${!v}"; done) \
  --entrypoint bash "$IMAGE" /bench/profile.sh
