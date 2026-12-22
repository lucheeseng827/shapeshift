#!/usr/bin/env bash
# Track 04 checkpoints. From your machine (not the lab shell), with the kit up as
# `./workshop/kit/up.sh catalog api monitoring rust`:
#
#   ./workshop/04-operator/verify.sh          # every module's checkpoint
#   ./workshop/04-operator/verify.sh 3        # one module's (with --run, modules 1-3 run first)
#   ./workshop/04-operator/verify.sh --run    # start clean (work directory, the catalog's shop
#                                             # tables, the stub API, any console), run every
#                                             # command block of the README as written, check
source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"
TRACK_DIR="$WORKSHOP_DIR/04-operator"
need_lab
[ "$LAB_LOCAL" = 1 ] && die "track 04 needs the kit's services (Polaris, the shop API, Prometheus, Grafana, the Rust shell): run it without LAB_LOCAL"

RUN=0; MODULES=()
for a in "$@"; do case "$a" in --run) RUN=1 ;; [1-6]) MODULES+=("$a") ;; *) die "usage: verify.sh [--run] [1-6]..." ;; esac; done
[ ${#MODULES[@]} -gt 0 ] || MODULES=(1 2 3 4 5 6)
PRE='T=$WORKSHOP/04-operator; D=$T/data; cd "$LAB_HOME"'

for svc in polaris api prometheus node-exporter grafana rust; do
  compose ps --services --status running 2>/dev/null | grep -qx "$svc" \
    || die "the kit's $svc is not running: ./workshop/kit/up.sh catalog api monitoring rust"
done

if [ "$RUN" = 1 ]; then
  step "starting clean"
  lab 'pkill -f "^shapeshift serve" || true; find "${LAB_HOME:?}" -mindepth 1 -maxdepth 1 -exec rm -rf {} +'
  lab 'bash /workshop/kit/polaris-init.sh reset' >&2
  lab 'curl -fsS -X POST api:8080/admin/reset' >/dev/null
fi

rows() { duck "SELECT count(*) FROM $1"; }
cat_duck() { lab ". /lab/.polaris.env && duck $(printf '%q' "$1")" | tr -d '\r'; }
# Live files of a table, by content (DATA, POSITION_DELETES), as `content|count` lines.
live_files() { duck "SELECT content, count(*) FROM iceberg_metadata('$1') WHERE status <> 'DELETED' GROUP BY 1 ORDER BY 1"; }
uuid_of() { lab "shapeshift inspect $1 | awk '/table-uuid/ {print \$2}'" | tr -d '\r'; }

m1() {
  step "Checkpoint 1 — compact and expire"
  check "tables/orders rows" 1000 "$(rows "iceberg_scan('tables/orders')")"
  check "one snapshot left" 1 "$(duck "SELECT count(*) FROM iceberg_snapshots('tables/orders')")"
  check "one live data file, no delete files" "DATA|1" "$(live_files tables/orders)"
  check "the compacted file is zstd" ZSTD "$(duck "SELECT DISTINCT compression FROM parquet_metadata('tables/orders/data/*.parquet')")"
  check "lake.shop.orders rows" 1000 "$(cat_duck "SELECT count(*) FROM lake.shop.orders")"
  check "lake.shop.orders has no delete files" 0 "$(cat_duck "SELECT count(*) FROM iceberg_metadata(lake.shop.orders) WHERE status <> 'DELETED' AND content = 'POSITION_DELETES'")"
}

m2() {
  step "Checkpoint 2 — relocate"
  check "orders_copy reads" 1000 "$(rows "iceberg_scan('orders_copy')")"
  check "orders_twin reads" 1000 "$(rows "iceberg_scan('orders_twin')")"
  local orig twin arch
  orig="$(uuid_of tables/orders)"; twin="$(uuid_of orders_twin)"; arch="$(uuid_of archive/orders)"
  if [ -n "$twin" ] && [ "$twin" != "$orig" ]; then pass "orders_twin has a uuid of its own"; else fail "orders_twin's uuid ($twin) should differ from the original's ($orig)"; fi
  check "archive/orders kept the original's uuid" "$orig" "$arch"
}

m3() {
  step "Checkpoint 3 — metrics"
  check_contains "metrics/orders.prom: exit 0" 'shapeshift_run_last_exit_status{dataset="base",command="shape"} 0' "$(lab 'cat metrics/orders.prom')"
  check_contains "metrics/bad.prom: exit 1" 'shapeshift_run_last_exit_status{dataset="bad",command="shape"} 1' "$(lab 'cat metrics/bad.prom')"
  check_contains "metrics/compact.prom: labelled by its table" 'shapeshift_run_last_exit_status{table="tables/orders",command="compact"} 0' "$(lab 'cat metrics/compact.prom')"
  check_contains "Prometheus fires ShapeshiftRunFailing for bad" '"alertname":"ShapeshiftRunFailing"' \
    "$(lab "curl -s prometheus:9090/api/v1/alerts | jq -c '.data.alerts[] | select(.labels.dataset == \"bad\") | .labels'")"
  check "the console counted one ok run of base" 1 \
    "$(lab "curl -s localhost:9187/metrics | awk '/^shapeshift_runs_total\\{dataset=\"base\",via=\"dataset\",outcome=\"ok\"\\}/ {print \$2}'" | tr -d '\r')"
  search="$(lab 'curl -s grafana:3000/api/search')"
  check_contains "Grafana has the dashboard" "shapeshift — runs, console, connectors" "$search"
  for d in "shapeshift — sync" "shapeshift — migration" "shapeshift — parity and quality checks" "shapeshift — performance"; do
    check_contains "Grafana has $d" "$d" "$search"
  done
  check "a run's metrics file holds its peak memory" 1 \
    "$(lab "awk '/^shapeshift_run_last_peak_memory_bytes/ && \$2 > 1000000 {n++} END {print (n > 0)}' metrics/orders.prom" | tr -d '\r')"
}

m4() {
  step "Checkpoint 4 — the console"
  check "tables/orders_checked rows" 5 "$(rows "iceberg_scan('tables/orders_checked')")"
  check "one row quarantined" 1 "$(lab 'jq .quality.rows_quarantined tables/orders_checked.quality.json' | tr -d '\r')"
  check "no tables/orders_strict" 0 "$(lab 'test -e tables/orders_strict && echo 1 || echo 0' | tr -d '\r')"
  check "rates ran, 3 rows" 3 "$(lab "curl -s localhost:8087/api/runs | jq '[.runs[] | select(.dataset == \"rates\" and .outcome == \"ok\")][0].summary.rows_out'" | tr -d '\r')"
  check_contains "elsewhere refused on --source-hosts" "not among the hosts its runner allows (--source-hosts)" \
    "$(lab "curl -s localhost:8087/api/runs | jq -r '[.runs[] | select(.dataset == \"elsewhere\")][0].error.message'")"
  check_contains "an incident fired for elsewhere" '"subject":"elsewhere","state":"firing"' \
    "$(lab "curl -s localhost:8087/api/alerts | jq -c '.incidents[] | {subject, state}'")"
  check_contains "the webhook got the notice" "FIRING a run failed: elsewhere" "$(lab 'curl -s api:8080/admin/hooks')"
  check_contains "api_orders refused on --allow-env" "serve --allow-env ORDERS_API_TOKEN" \
    "$(lab "curl -s localhost:8087/api/runs | jq -r '[.runs[] | select(.dataset == \"api_orders\")][0].error.message'")"
}

m5() {
  step "Checkpoint 5 — shapeshift mcp"
  check_contains "the local server lists its tools" "shapeshift_preview" "$(lab "jq -r 'select(.id == 2) | .result.tools[].name' mcp-local.out")"
  check_contains "the preview is marked as data" '"untrusted_content": true' "$(lab "jq -r 'select(.id == 4) | .result.content[0].text' mcp-local.out")"
  check_contains "/etc/passwd refused" "outside the root this server reads" "$(lab "jq -r 'select(.id == 5) | .result.content[0].text' mcp-local.out")"
  check_contains "the console server names elsewhere" "run_failed elsewhere" \
    "$(lab "jq -r 'select(.id == 2) | .result.content[0].text | fromjson | .data.attention[] | \"\(.kind) \(.subject)\"' mcp-console.out")"
  check "the write tier's compact answered" true "$(lab "jq -r 'select(.id == 2) | .result.content[0].text | fromjson | .ok' mcp-write.out" | tr -d '\r')"
  check_contains "the destructive tier's dry run gave a token" "dry-" "$(lab "jq -r 'select(.id == 3) | .result.content[0].text | fromjson | .token' mcp-write.out")"
}

m6() {
  step "Checkpoint 6 — your own program"
  check "embed.parquet rows" 3 "$(rows "'embed.parquet'")"
  check "Grace's user.name" Grace "$(duck "SELECT \"user.name\" FROM 'embed.parquet' WHERE id = 2")"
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
