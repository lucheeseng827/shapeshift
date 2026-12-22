#!/usr/bin/env bash
# Track 01 checkpoints. From your machine (not the lab shell):
#
#   ./workshop/01-beginner/verify.sh          # every module's checkpoint
#   ./workshop/01-beginner/verify.sh 3        # one module's (with --run, modules 1-3 run first)
#   ./workshop/01-beginner/verify.sh --run    # empty workshop/work, run every command block of
#                                             # the README as written, then check: the dry run
source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"
TRACK_DIR="$WORKSHOP_DIR/01-beginner"
need_lab

RUN=0; MODULES=()
for a in "$@"; do case "$a" in --run) RUN=1 ;; [1-6]) MODULES+=("$a") ;; *) die "usage: verify.sh [--run] [1-6]..." ;; esac; done
[ ${#MODULES[@]} -gt 0 ] || MODULES=(1 2 3 4 5 6)
PRE='D=$WORKSHOP/01-beginner/data; cd "$LAB_HOME"'

if [ "$RUN" = 1 ]; then
  lab 'pkill -f "^shapeshift serve" || true; find "${LAB_HOME:?}" -mindepth 1 -maxdepth 1 -exec rm -rf {} +'
fi

# rows <sql-from> — the row count DuckDB sees.
rows() { duck "SELECT count(*) FROM $1"; }

m1() {
  step "Checkpoint 1 — the lab shell's shapeshift"
  check_contains "shapeshift --version" "shapeshift " "$(lab 'shapeshift --version')"
  check_contains "a build with the console" "serve" "$(lab 'shapeshift --help')"
}

m2() {
  step "Checkpoint 2 — JSON Lines to Parquet"
  check "orders.parquet rows" 7 "$(rows "'orders.parquet'")"
  check "the sidecar holds line 5" 5 "$(lab "jq -r .line orders.parquet.rejects.jsonl" | tr -d '\r')"
  check "the dotted column reads back" "Ada" "$(duck "SELECT \"customer.name\" FROM 'orders.parquet' WHERE id = 1001")"
  check "piped.parquet rows" 7 "$(rows "'piped.parquet'")"
}

m3() {
  step "Checkpoint 3 — an Iceberg table"
  # Module 4 adds 4 rows in a third snapshot; checkpoint 3 reads the second snapshot.
  local snaps; snaps="$(duck "SELECT snapshot_id FROM iceberg_snapshots('tables/orders') ORDER BY sequence_number")"
  check "at least 2 snapshots" 1 "$([ "$(printf '%s\n' "$snaps" | grep -c .)" -ge 2 ] && echo 1 || echo 0)"
  local s2; s2="$(printf '%s\n' "$snaps" | sed -n 2p)"
  check "10 rows at the second snapshot" 10 "$(rows "iceberg_scan('tables/orders', snapshot_from_id = $s2)")"
  check "customer.vip was added" 1 "$(duck "SELECT count(\"customer.vip\") FROM iceberg_scan('tables/orders') WHERE \"customer.vip\"")"
  check "no day2.parquet was written" 0 "$(lab 'ls day2.parquet 2>/dev/null | wc -l' | tr -d ' \r')"
}

m4() {
  step "Checkpoint 4 — a spec, lenient and strict"
  check "tables/orders rows" 14 "$(rows "iceberg_scan('tables/orders')")"
  check "messy amounts coerced (non-null)" 3 "$(duck "SELECT count(amount) FROM iceberg_scan('tables/orders') WHERE day = DATE '2026-07-15'")"
  check "\"45.00\" is 45.0" 45.0 "$(duck "SELECT amount FROM iceberg_scan('tables/orders') WHERE id = 1011")"
  check "tables/orders_checked rows" 3 "$(rows "iceberg_scan('tables/orders_checked')")"
  check_contains "its sidecar names id" 'required column `id`' "$(lab 'cat tables/orders_checked.rejects.jsonl')"
  check "no strict table, and no directory left" 0 "$(lab 'test -e tables/orders_strict && echo 1 || echo 0' | tr -d '\r')"
  check "your spec exists (orders.yaml)" 1 "$(lab 'test -s orders.yaml && echo 1 || echo 0' | tr -d '\r')"
}

m5() {
  step "Checkpoint 5 — CSV, TSV, XML, JSON arrays"
  check "xml.parquet rows" 2 "$(rows "'xml.parquet'")"
  check "an @id column" 4001 "$(duck "SELECT \"@id\" FROM 'xml.parquet' ORDER BY 1 LIMIT 1")"
  check "bad.parquet rows" 2 "$(rows "'bad.parquet'")"
  check "its sidecar names line 3" 3 "$(lab 'jq -r .line bad.parquet.rejects.jsonl' | tr -d '\r')"
  check "tsv.jsonl records" 2 "$(lab 'grep -c . tsv.jsonl' | tr -d '\r')"
}

m6() {
  step "Checkpoint 6 — the console"
  if ! wait_url http://127.0.0.1:8087/api/health 10; then fail "the console does not answer on :8087 (is it running in a second lab shell?)"; return; fi
  pass "the console answers"
  local run; run="$(lab "curl -s localhost:8087/api/runs | jq -c '[.runs[] | select(.dataset == \"orders\" and .outcome == \"ok\")][0] | {o: .summary.rows_out}'" | tr -d '\r')"
  check "a successful run of orders, 7 rows out" '{"o":7}' "$run"
  check_contains "console/outputs/orders is an Iceberg table" "iceberg table" "$(lab 'shapeshift inspect console/outputs/orders' 2>&1)"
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
