#!/usr/bin/env bash
# Track 03 checkpoints. From your machine (not the lab shell), with the kit up as
# `./workshop/kit/up.sh db` (modules 2 and 6 start Kafka, Connect and Polaris themselves):
#
#   ./workshop/03-streams/verify.sh          # every module's checkpoint
#   ./workshop/03-streams/verify.sh 3        # one module's (with --run, modules 1-3 run first)
#   ./workshop/03-streams/verify.sh --run    # start clean (the work directory, both databases,
#                                            # Kafka, Connect and Polaris, any console), run every
#                                            # command block of the README as written, check
source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"
TRACK_DIR="$WORKSHOP_DIR/03-streams"
need_lab
[ "$LAB_LOCAL" = 1 ] && die "track 03 needs the kit's services (the databases, Kafka, Connect): run it without LAB_LOCAL"

RUN=0; MODULES=()
for a in "$@"; do case "$a" in --run) RUN=1 ;; [1-6]) MODULES+=("$a") ;; *) die "usage: verify.sh [--run] [1-6]..." ;; esac; done
[ ${#MODULES[@]} -gt 0 ] || MODULES=(1 2 3 4 5 6)
PRE='T=$WORKSHOP/03-streams; D=$T/data; cd "$LAB_HOME"'

running() { compose ps --services --status running 2>/dev/null | grep -qx "$1"; }
for svc in postgres mysql; do
  running "$svc" || die "the kit's $svc is not running: ./workshop/kit/up.sh db"
done

# The databases answer over TCP once their first start (the seed, then a restart) is done.
wait_dbs() {
  local i
  for i in $(seq 1 120); do
    lab 'PGPASSWORD=lab-pg psql -h postgres -U lab -d shop -Atqc "SELECT 1" && MYSQL_PWD=lab-my mysql -h mysql -u lab shop -Ne "SELECT 1"' \
      >/dev/null 2>&1 && return 0
    sleep 1
  done
  die "Postgres or MySQL did not come back"
}

if [ "$RUN" = 1 ]; then
  step "starting clean"
  lab 'pkill -f "^shapeshift serve" || true; find "${LAB_HOME:?}" -mindepth 1 -maxdepth 1 -exec rm -rf {} +'
  # Fresh databases (their seeds again, so their anonymous volumes go too) and no Kafka, Connect
  # or Polaris: the README starts them.
  compose --profile '*' rm -sfv kafka connect polaris postgres mysql >/dev/null 2>&1 || true
  compose --profile db up -d postgres mysql >/dev/null 2>&1
  wait_dbs
fi

rows() { duck "SELECT count(*) FROM $1"; }
pg() { lab "PGPASSWORD=lab-pg psql -h postgres -U lab -d shop -At -F'|' -c $(printf '%q' "$1")" | tr -d '\r'; }
my() { lab "MYSQL_PWD=lab-my mysql -h mysql -u lab shop -N -B -e $(printf '%q' "$1") | tr '\t' '|'" | tr -d '\r'; }
ORDERS='SELECT id, customer_id, amount, status FROM orders WHERE id < 200 ORDER BY id'
table_orders() { duck "SELECT id, customer_id, amount, status FROM iceberg_scan('$1') ORDER BY id"; }

m1() {
  step "Checkpoint 1 — change feeds"
  check "tables/outbox" "3|Linus|shipped|99.99,4|Hedy|new|45.0" \
    "$(duck "SELECT string_agg(concat_ws('|', id, customer, status, amount), ',' ORDER BY id) FROM iceberg_scan('tables/outbox')")"
  check "its rejects" 2 "$(lab 'grep -c . tables/outbox.rejects.jsonl' | tr -d '\r')"
  check "tables/dbz_orders" "102|paid,105|new" \
    "$(duck "SELECT string_agg(concat_ws('|', id, status), ',' ORDER BY id) FROM iceberg_scan('tables/dbz_orders')")"
  check "tables/dbz_shuffled, the same" "102|paid,105|new" \
    "$(duck "SELECT string_agg(concat_ws('|', id, status), ',' ORDER BY id) FROM iceberg_scan('tables/dbz_shuffled')")"
  check "the preset added cdc_lsn" 26844232 "$(duck "SELECT cdc_lsn FROM iceberg_scan('tables/dbz_orders') WHERE id = 102")"
}

m2() {
  step "Checkpoint 2 — Debezium, the handoff, sync"
  local want; want="$(pg "$ORDERS")"
  check "Postgres holds the four orders" "101|1|20.00|new 102|2|3.00|paid 103|3|99.99|shipped 105|2|8.00|paid" "$(printf '%s' "$want" | tr '\n' ' ')"
  check "tables/pg_cdc is Postgres's orders" "$want" "$(table_orders tables/pg_cdc)"
  check "tables/my_cdc is MySQL's orders" "$(my "$ORDERS")" "$(table_orders tables/my_cdc)"
  check "the replay left 4 rows" 4 "$(rows "iceberg_scan('tables/pg_cdc')")"
  check "ordered by the LSN alone, order 2 came back" 1 "$(duck "SELECT count(*) FROM iceberg_scan('tables/handoff_lsn') WHERE id = 2")"
  check "with the preset, the handoff is the database's" "1|inflight|999,3|seed|31,4|seed|40,5|seed|50,1000|inflight-new|1" \
    "$(duck "SELECT string_agg(concat_ws('|', id, status, amount), ',' ORDER BY id) FROM iceberg_scan('tables/handoff')")"
  check "tables/customers is Postgres's customers" "$(pg 'SELECT id, name, country FROM customers ORDER BY id')" \
    "$(duck "SELECT id, name, country FROM iceberg_scan('tables/customers') ORDER BY id")"
  check_contains "the sync is level" "customers: level" "$(lab "shapeshift sync status --spec \$WORKSHOP/03-streams/customers-sync.spec.yaml" | tr -d '\r')"
  check "sync.json says level" level "$(lab 'jq -r .sync.state sync.json' | tr -d '\r')"
  check_contains "the metrics file has the state" 'shapeshift_sync_state{dataset="customers",command="sync",state="level"} 1' "$(lab 'cat metrics/sync.prom')"
  if running polaris; then
    check "lake.shop.customers is Postgres's customers" "$(pg 'SELECT id, name, country FROM customers ORDER BY id')" \
      "$(lab ". /lab/.polaris.env && duck \"SELECT id, name, country FROM lake.shop.customers ORDER BY id\"" | tr -d '\r')"
  else
    skip "lake.shop.customers (Polaris is not running: module 3 stops it)"
  fi
}

m3() {
  step "Checkpoint 3 — versions, tombstones, plan, changelogs, Flink CDC"
  check "tables/outbox_v" "2|new|4.5,3|shipped|99.99,4|new|45.0" \
    "$(duck "SELECT string_agg(concat_ws('|', id, status, amount), ',' ORDER BY id) FROM iceberg_scan('tables/outbox_v')")"
  check "plan of the unordered spec: breaking" breaking \
    "$(lab 'shapeshift plan --spec $WORKSHOP/03-streams/outbox.spec.yaml --table tables/outbox_v --summary-json | jq -r .verdict' | tr -d '\r')"
  check "tables/outbox_log changes" 9 "$(rows "iceberg_scan('tables/outbox_log')")"
  check "of them deletes" 2 "$(duck "SELECT count(*) FROM iceberg_scan('tables/outbox_log') WHERE _op = 'delete'")"
  check "tables/flink_orders" "1|paid,3|new" \
    "$(duck "SELECT string_agg(concat_ws('|', id, status), ',' ORDER BY id) FROM iceberg_scan('tables/flink_orders')")"
}

m4() {
  step "Checkpoint 4 — pulls on a schedule"
  check "Postgres has 19 orders" 19 "$(pg 'SELECT count(*) FROM orders')"
  check "tables/pulled_orders is Postgres's orders" "$(pg 'SELECT id, customer_id, amount, status FROM orders ORDER BY id')" \
    "$(table_orders tables/pulled_orders)"
  check_contains "metrics/pull.prom has the position" 'shapeshift_source_last_position_timestamp_seconds{dataset="pulled_orders",command="shape"}' "$(lab 'cat metrics/pull.prom')"
}

m5() {
  step "Checkpoint 5 — push"
  check "console/outputs/clicks rows" 2 "$(rows "iceberg_scan('console/outputs/clicks')")"
  check "the connector's batch landed" "connector|ok|2" "$(lab "jq -s -r '[.[] | select(.dataset == \"clicks\" and .outcome == \"ok\")] | last | \"\(.via)|\(.outcome)|\(.summary.rows_out)\"' console/runs.jsonl" | tr -d '\r')"
  check "it counted 1 duplicate" 1 "$(lab 'jq ".connectors[0].stats.duplicates" connectors-now.json' | tr -d '\r')"
}

m6() {
  step "Checkpoint 6 — the Kafka source, lag, transition"
  check "tables/clicks rows" 10 "$(rows "iceberg_scan('tables/clicks')")"
  check "each record once" 10 "$(duck "SELECT count(DISTINCT (kafka_partition, kafka_offset)) FROM iceberg_scan('tables/clicks')")"
  check "tables/pg_stream is tables/pg_cdc" "$(table_orders tables/pg_cdc)" "$(table_orders tables/pg_stream)"
  check "lag.json: 3 behind" "3|false" "$(lab "jq -r '\"\(.lag)|\(.no_offsets)\"' lag.json" | tr -d '\r')"
  check "transition.json: fenced, 1 behind" "fenced|1" "$(lab "jq -r '.transition | \"\(.state)|\(.behind_records)\"' transition.json" | tr -d '\r')"
}

# A module builds on the ones before it, and --run starts from nothing: it runs the blocks of every
# module up to the last one asked for, and checks the ones asked for.
last=0; for m in "${MODULES[@]}"; do [ "$m" -gt "$last" ] && last=$m; done
for m in $(seq 1 "$last"); do
  want=0; for s in "${MODULES[@]}"; do [ "$s" = "$m" ] && want=1; done
  if [ "$RUN" = 1 ]; then step "Module $m — running the README's commands"; run_readme "$TRACK_DIR/README.md" "$m" "$PRE"; fi
  if [ "$want" = 1 ]; then "m$m"; fi
done
[ "$RUN" = 1 ] && lab 'pkill -f "^shapeshift serve" || true'
summary
