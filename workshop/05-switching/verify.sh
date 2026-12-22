#!/usr/bin/env bash
# Track 05 checkpoints. From your machine (not the lab shell), with the kit up as
# `./workshop/kit/up.sh catalog` (each module starts the services it compares):
#
#   ./workshop/05-switching/verify.sh          # every module's checkpoint
#   ./workshop/05-switching/verify.sh 3        # one module's (with --run, modules 1-3 run first)
#   ./workshop/05-switching/verify.sh --run    # start clean (the work directory, Polaris and the
#                                              # warehouse, the services track 05 starts), run every
#                                              # command block of the README as written, check
#
# The numbers compare.sh measures are this machine's, and differ on every machine and every run:
# no check here reads one. The checks are the facts that hold everywhere: both sides' tables hold
# the same rows, the scorecard has every field, the row counts, the verdicts.
source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"
TRACK_DIR="$WORKSHOP_DIR/05-switching"
need_lab
[ "$LAB_LOCAL" = 1 ] && die "track 05 needs the kit's services (Polaris, Kafka, Connect, Spark, Flink): run it without LAB_LOCAL"

RUN=0; MODULES=()
for a in "$@"; do case "$a" in --run) RUN=1 ;; [1-6]) MODULES+=("$a") ;; *) die "usage: verify.sh [--run] [1-6]..." ;; esac; done
[ ${#MODULES[@]} -gt 0 ] || MODULES=(1 2 3 4 5 6)
PRE='T=$WORKSHOP/05-switching; cd "$LAB_HOME"; . /lab/.polaris.env 2>/dev/null || true'
CMP="$TRACK_DIR/compare.sh"

running() { compose ps --services --status running 2>/dev/null | grep -qx "$1"; }

if [ "$RUN" = 1 ]; then
  step "starting clean"
  lab 'touch /tmp/.stop-loop; find "${LAB_HOME:?}" -mindepth 1 -maxdepth 1 -exec rm -rf {} +'
  # No track 05 service, and a Polaris with no tables: the README starts what each module needs.
  compose --profile '*' rm -sfv polaris kafka kafka-new connect connect-iceberg spark \
    flink-jobmanager flink-taskmanager postgres mysql >/dev/null 2>&1 || true
  lab 'rm -rf /warehouse/lake/*'
  "$WORKSHOP_DIR/kit/up.sh" catalog >/dev/null
fi
running polaris || die "the kit's Polaris is not running: ./workshop/kit/up.sh catalog"

pduck() { lab ". /lab/.polaris.env && duck $(printf '%q' "$1")" | tr -d '\r'; }
# recs <module> <jq filter over the module's records> — e.g. the count of a kind of record.
recs() { lab "jq -s -r $(printf '%q' "$2") /lab/compare/$1.jsonl 2>/dev/null" | tr -d '\r'; }
same() { local out; if out="$("$CMP" same "$1" "$2" "$3" 2>&1)"; then pass "module $1: $2 and $3 hold the same rows ($out)"; else fail "module $1: $2 and $3 — $out"; fi; }
card_has() { # module, then every field the card must show
  local m="$1" card f; shift
  card="$("$CMP" card "$m" 2>&1)"
  for f in "$@"; do check_contains "the card of module $m shows" "$f" "$card"; done
}

m1() {
  step "Checkpoint 1 — the harness"
  same 1 duckdb shapeshift
  check "rows in the table compared" 100000 "$(recs 1 '[.[] | select(.kind == "table" and .side == "shapeshift")] | last | .rows')"
  card_has 1 "wall time" "CPU time" "peak memory" "containers" "image bytes" "config lines written" \
    "steps to the first row" "table" "the same rows on every side" "measured on:" "not a benchmark"
}

m2() {
  step "Checkpoint 2 — Debezium and Kafka Connect"
  same 2 connect shapeshift
  # The shop's orders after changes.sql; order 103's status is the last lag probe's, shapeshift's.
  check "lake.shapeshift.cdc_orders holds the shop's orders" "101|1|20.00|new 102|2|3.00|paid 103|3|99.99|probe 105|2|8.00|paid" \
    "$(pduck "SELECT id, customer_id, amount, CASE WHEN status LIKE 'shapeshift-%' THEN 'probe' ELSE status END FROM lake.shapeshift.cdc_orders ORDER BY id" | tr '\n' ' ' | sed 's/ $//')"
  check "Connect's table is a changelog (a delete is a row)" 2 "$(pduck "SELECT count(*) FROM lake.connect.orders WHERE _cdc.op = 'D'")"
  check "a lag measured for both sides" "connect shapeshift" "$(recs 2 '[.[] | select(.kind == "lag") | .side] | unique | join(" ")')"
  card_has 2 "lag (median / max)" "CPU over the window" "connect-iceberg" "shared by both sides"
}

m3() {
  step "Checkpoint 3 — Spark"
  same 3 spark shapeshift
  for s in spark shapeshift; do
    check "$s: start-up and both days at three sizes measured" 7 \
      "$(recs 3 "[.[] | select(.kind == \"run\" and .side == \"$s\") | .label] | unique | length")"
  done
  check "the 1,000,000 tables: 1,500,000 rows each" "1500000|1500000" \
    "$(pduck "SELECT (SELECT count(*) FROM lake.spark.orders_1000000) || '|' || (SELECT count(*) FROM lake.shapeshift.orders_1000000)")"
  check "Spark dropped day 2's coupon, and shapeshift did too" "0|0" \
    "$(pduck "SELECT (SELECT count(*) FROM (DESCRIBE lake.spark.orders_10000) WHERE column_name = 'coupon') || '|' || (SELECT count(*) FROM (DESCRIBE lake.shapeshift.orders_10000) WHERE column_name = 'coupon')")"
  card_has 3 "[1 row (start-up)] wall time" "[day 2, 1000000 rows] peak memory" "spark" "shapeshift"
}

m4() {
  step "Checkpoint 4 — Flink"
  same 4 flink shapeshift
  for s in flink shapeshift; do
    check "$s: lag at both intervals" "every 10 s|every 30 s" \
      "$(recs 4 "[.[] | select(.kind == \"lag\" and .side == \"$s\") | .label] | unique | join(\"|\")")"
  done
  check "the 30 s tables: every event once" 0 \
    "$(pduck "SELECT count(*) - count(DISTINCT (kafka_partition, kafka_offset)) FROM lake.flink.events_30")"
  card_has 4 "[every 10 s] lag (median / max)" "[every 30 s] lag (median / max)" "flink-jobmanager, flink-taskmanager"
}

m5() {
  step "Checkpoint 5 — footprint, monitoring, a cluster move"
  check "transition.json: proven, 0 behind" "proven|0" "$(lab "jq -r '.transition | \"\(.state)|\(.behind_records)\"' transition.json" | tr -d '\r')"
  check "the group dash was checked on the new side" true "$(lab "jq -r '.transition.groups.checked > 0' transition.json" | tr -d '\r')"
  check_contains "metrics/events.prom has the source's lag" 'shapeshift_sync_lag_records{dataset="events"' "$(lab 'cat metrics/events.prom')"
  check "Flink's idle cluster measured" 1 "$(recs 5 '[.[] | select(.kind == "lag" and .side == "flink" and .label == "idle")] | length')"
}

m6() {
  step "Checkpoint 6 — a switch"
  same 6 spark shapeshift
  check "check-1.json: ok" "true|15000" "$(lab "jq -r '\"\(.ok)|\(.rows.read)\"' check-1.json" | tr -d '\r')"
  check "check-2.json: a breach of 1 row" "false|true|1" "$(lab "jq -r '\"\(.ok)|\(.breach)|\(.quality.rows_breaching)\"' check-2.json" | tr -d '\r')"
  check_contains "metrics/check.prom has the check's numbers" 'shapeshift_check_last' "$(lab 'cat metrics/check.prom')"
  check "prod.orders (Spark's again) and prod.orders_next: days 1 to 4" "15001|15001" \
    "$(pduck "SELECT (SELECT count(*) FROM lake.prod.orders) || '|' || (SELECT count(*) FROM lake.prod.orders_next)")"
  check "shipped on both, after day 4" "4000|4000" \
    "$(pduck "SELECT (SELECT count(*) FROM lake.prod.orders WHERE status = 'shipped') || '|' || (SELECT count(*) FROM lake.prod.orders_next WHERE status = 'shipped')")"
  card_has 6 "spark" "shapeshift" "the same rows on every side"
}

# A module builds on the ones before it, and --run starts from nothing: it runs the blocks of every
# module up to the last one asked for, and checks the ones asked for.
last=0; for m in "${MODULES[@]}"; do [ "$m" -gt "$last" ] && last=$m; done
for m in $(seq 1 "$last"); do
  want=0; for s in "${MODULES[@]}"; do [ "$s" = "$m" ] && want=1; done
  if [ "$RUN" = 1 ]; then step "Module $m — running the README's commands"; run_readme "$TRACK_DIR/README.md" "$m" "$PRE"; fi
  if [ "$want" = 1 ]; then "m$m"; fi
done
[ "$RUN" = 1 ] && lab 'touch /tmp/.stop-loop'
summary
