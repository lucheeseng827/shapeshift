#!/usr/bin/env bash
# Track 02 checkpoints. From your machine (not the lab shell), with the kit up as
# `./workshop/kit/up.sh s3 catalog api db`:
#
#   ./workshop/02-developer/verify.sh          # every module's checkpoint
#   ./workshop/02-developer/verify.sh 4        # one module's (with --run, modules 1-4 run first)
#   ./workshop/02-developer/verify.sh --run    # start clean (work directory, the catalog's shop
#                                              # tables, the S3 bucket, the stub API), run every
#                                              # command block of the README as written, check
source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"
TRACK_DIR="$WORKSHOP_DIR/02-developer"
need_lab
[ "$LAB_LOCAL" = 1 ] && die "track 02 needs the kit's services (S3, Polaris, the shop API, the databases): run it without LAB_LOCAL"

RUN=0; MODULES=()
for a in "$@"; do case "$a" in --run) RUN=1 ;; [1-8]) MODULES+=("$a") ;; *) die "usage: verify.sh [--run] [1-8]..." ;; esac; done
[ ${#MODULES[@]} -gt 0 ] || MODULES=(1 2 3 4 5 6 7 8)
PRE='T=$WORKSHOP/02-developer; D=$T/data; cd "$LAB_HOME"'

for svc in s3 polaris api postgres mysql; do
  compose ps --services --status running 2>/dev/null | grep -qx "$svc" \
    || die "the kit's $svc is not running: ./workshop/kit/up.sh s3 catalog api db"
done

if [ "$RUN" = 1 ]; then
  step "starting clean"
  lab 'find "${LAB_HOME:?}" -mindepth 1 -maxdepth 1 -exec rm -rf {} +'
  lab 'bash /workshop/kit/polaris-init.sh reset' >&2
  lab 'curl -fsS -X POST api:8080/admin/reset' >/dev/null
  compose --profile s3 up -d --force-recreate s3 >/dev/null 2>&1   # a new S3 stand-in, empty
  wait_url http://s3:9090/lake 60 || die "the S3 stand-in did not come back"
fi

rows() { duck "SELECT count(*) FROM $1"; }
# In the catalog: duck attaches it when the lab's credentials are in the environment.
cat_duck() { lab ". /lab/.polaris.env && duck $(printf '%q' "$1")" | tr -d '\r'; }

m1() {
  step "Checkpoint 1 — columns"
  check "signups.parquet rows" 4 "$(rows "'signups.parquet'")"
  check "Ada's price in cents" 1250 "$(duck "SELECT price_cents FROM 'signups.parquet' WHERE id = 101")"
  check "the email lowercased" "ada@example.com" "$(duck "SELECT email FROM 'signups.parquet' WHERE id = 101")"
  check "an offset applied (09:15+08:00)" "2026-11-02 01:15:00" "$(duck "SELECT signed_up FROM 'signups.parquet' WHERE id = 101")"
  check "epoch-days to a date" "2026-12-13" "$(duck "SELECT trial_ends FROM 'signups.parquet' WHERE id = 101")"
  check "lenient.parquet rows" 2 "$(rows "'lenient.parquet'")"
  check_contains "its sidecar names id" 'column `id`' "$(lab 'cat lenient.parquet.rejects.jsonl')"
}

m2() {
  step "Checkpoint 2 — drift"
  check "rescued fields" newsletter "$(duck "SELECT json_extract_string(_rescued, '\$.referrer') FROM 'd-rescue.parquet' WHERE id = 201")"
  check "--rescue-column names the column" 1 "$(duck "SELECT count(*) FROM (DESCRIBE SELECT * FROM 'd-extras.parquet') WHERE column_name = 'extras'")"
  check "quarantine kept the row that fits" 1 "$(rows "'d-quarantine.parquet'")"
  check "quarantined rows sidecarred" 2 "$(lab 'grep -c . d-quarantine.parquet.rejects.jsonl' | tr -d '\r')"
  check "tables/signups rows" 7 "$(rows "iceberg_scan('tables/signups')")"
  check "referrer added" 2 "$(duck "SELECT count(referrer) FROM iceberg_scan('tables/signups')")"
}

m3() {
  step "Checkpoint 3 — where, partitions, compression"
  check "payments.parquet rows" 7 "$(rows "'payments.parquet'")"
  check "paid.parquet rows" 4 "$(rows "'paid.parquet'")"
  check "tables/payments rows" 7 "$(rows "iceberg_scan('tables/payments')")"
  check "a day/region directory" 1 "$(lab 'test -d tables/payments/data/at_day=2026-11-01/region=eu && echo 1 || echo 0' | tr -d '\r')"
  check "z.parquet is zstd" ZSTD "$(duck "SELECT DISTINCT compression FROM parquet_metadata('z.parquet')")"
  check "row groups of 3 rows" 4 "$(duck "SELECT count(DISTINCT row_group_id) FROM parquet_metadata('small-groups.parquet')")"
  check "tables/by_day rows" 6 "$(rows "iceberg_scan('tables/by_day')")"
  check "1 November rebuilt" "1|3" "$(duck "SELECT string_agg(id::VARCHAR, '|' ORDER BY id) FROM iceberg_scan('tables/by_day') WHERE CAST(\"at\" AS DATE) = DATE '2026-11-01'")"
}

m4() {
  step "Checkpoint 4 — upserts"
  check "keys 1..500000, once each" "500000|500000" "$(duck "SELECT count(id), count(DISTINCT id) FROM iceberg_scan('tables/orders')")"
  check "order 1 is paid" paid "$(duck "SELECT status FROM iceberg_scan('tables/orders') WHERE id = 1")"
  check "tables/daily has one snapshot" 1 "$(duck "SELECT count(*) FROM iceberg_snapshots('tables/daily')")"
  check "tables/daily rows" 4 "$(rows "iceberg_scan('tables/daily')")"
}

m5() {
  step "Checkpoint 5 — S3"
  check "s3://lake/orders live rows" 5 "$(rows "iceberg_scan('s3://lake/orders')")"
}

m6() {
  step "Checkpoint 6 — the catalog"
  check "lake.shop.orders rows" 5 "$(cat_duck "SELECT count(*) FROM lake.shop.orders")"
  check "order 1 is paid" paid "$(cat_duck "SELECT status FROM lake.shop.orders WHERE id = 1")"
  check "lake.shop.fx currencies" "EUR,GBP,MYR" "$(cat_duck "SELECT string_agg(currency, ',' ORDER BY currency) FROM lake.shop.fx")"
  check "GBP upserted" 0.8 "$(cat_duck "SELECT per_usd FROM lake.shop.fx WHERE currency = 'GBP'")"
  check "lake.shop.legacy rows" 3 "$(cat_duck "SELECT count(*) FROM lake.shop.legacy")"
}

m7() {
  step "Checkpoint 7 — pulled sources"
  check "tables/api_orders rows" 8 "$(rows "iceberg_scan('tables/api_orders')")"
  check "a position in the table" 1 "$(lab "grep -l 'shapeshift.source.http' tables/api_orders/metadata/*.metadata.json | wc -l | awk '{print (\$1 > 0)}'" | tr -d '\r ')"
  check "tables/soap_orders rows" 8 "$(rows "iceberg_scan('tables/soap_orders')")"
  check "tables/pg_orders rows" 5 "$(rows "iceberg_scan('tables/pg_orders')")"
  check "order 102 arrived paid" paid "$(duck "SELECT status FROM iceberg_scan('tables/pg_orders') WHERE id = 102")"
  check "tables/my_orders rows" 4 "$(rows "iceberg_scan('tables/my_orders')")"
}

m8() {
  step "Checkpoint 8 — scripting"
  check "run.json ok" true "$(lab 'jq -r .ok run.json' | tr -d '\r')"
  check "failed.json not ok" false "$(lab 'jq -r .ok failed.json' | tr -d '\r')"
}

# A module builds on the ones before it, and --run starts from nothing: it runs the blocks of every
# module up to the last one asked for, and checks the ones asked for.
last=0; for m in "${MODULES[@]}"; do [ "$m" -gt "$last" ] && last=$m; done
for m in $(seq 1 "$last"); do
  want=0; for s in "${MODULES[@]}"; do [ "$s" = "$m" ] && want=1; done
  if [ "$RUN" = 1 ]; then step "Module $m — running the README's commands"; run_readme "$TRACK_DIR/README.md" "$m" "$PRE"; fi
  if [ "$want" = 1 ]; then "m$m"; fi
done
summary
