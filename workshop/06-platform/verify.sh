#!/usr/bin/env bash
# Track 06 checkpoints. From your machine (not the lab shell), with the kit up as
# `./workshop/kit/up.sh platform backstage`:
#
#   ./workshop/06-platform/verify.sh          # every module's checkpoint
#   ./workshop/06-platform/verify.sh 3        # one module's (with --run, modules 1-3 run first)
#   ./workshop/06-platform/verify.sh --run    # start clean (a new cluster, a new Backstage, the
#                                             # work directory emptied), run every command block
#                                             # of the README as written, check (about 2 hours)
source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"
TRACK_DIR="$WORKSHOP_DIR/06-platform"
need_lab
[ "$LAB_LOCAL" = 1 ] && die "track 06 needs the kit's cluster: run it without LAB_LOCAL"

RUN=0; MODULES=()
for a in "$@"; do case "$a" in --run) RUN=1 ;; [1-8]) MODULES+=("$a") ;; *) die "usage: verify.sh [--run] [1-8]..." ;; esac; done
[ ${#MODULES[@]} -gt 0 ] || MODULES=(1 2 3 4 5 6 7 8)
PRE='T=$WORKSHOP/06-platform; . $T/platform.sh; cd "$LAB_HOME"'

for svc in k3s backstage; do
  compose --profile '*' ps --services --status running 2>/dev/null | grep -qx "$svc" \
    || die "the kit's $svc is not running: ./workshop/kit/up.sh platform backstage"
done

if [ "$RUN" = 1 ]; then
  step "starting clean: a new cluster, a new Backstage, an empty work directory"
  # The cluster's volume belongs to the compose project that runs the cluster, whatever named it
  # (the kit's file, COMPOSE_PROJECT_NAME, a -p in WORKSHOP_COMPOSE_CMD): read it off the container.
  project="$("$(engine_cmd)" inspect shapeshift-lab-k3s --format '{{ index .Config.Labels "com.docker.compose.project" }}')" \
    && [ -n "$project" ] || die "cannot tell which compose project runs the cluster"
  compose --profile platform --profile backstage rm -sf k3s backstage >&2
  vols="$("$(engine_cmd)" volume ls -q --filter label=com.docker.compose.volume=k3s-data \
    --filter "label=com.docker.compose.project=$project")"
  [ -n "$vols" ] || die "no k3s-data volume of the compose project $project"
  "$(engine_cmd)" volume rm $vols >/dev/null || die "cannot remove the cluster's volume: $vols"
  lab 'find "${LAB_HOME:?}" -mindepth 1 -maxdepth 1 -exec rm -rf {} +'
  "$KIT_DIR/up.sh" platform backstage
fi

kc()  { lab "kubectl $1" 2>/dev/null | tr -d '\r'; }
tbx() { lab "toolbox $(printf '%q' "$1")" 2>/dev/null | tr -d '\r'; }
app() { kc "-n argocd get application $1 -o jsonpath='{.status.sync.status} {.status.health.status}'"; }
raw() { lab "curl -fsS http://gitea:3300/streams/$1/raw/branch/main/$2" 2>/dev/null | tr -d '\r'; }
lake() { tbx "duck $(printf '%q' "$1")"; }
# absent <check> <kubectl get args> — passes only when the lookup worked and found nothing: a
# failed request prints nothing too, and is not an absence.
absent() {
  local out
  if out="$(lab "kubectl $2 --ignore-not-found -o name" 2>/dev/null)"; then
    check "$1" "" "$(tr -d '\r' <<<"$out")"
  else fail "$1: the lookup failed"; fi
}

m1() {
  step "Checkpoint 1 — the platform from git"
  check "platform" "Synced Healthy" "$(app platform)"
  check "data-services" "Synced Healthy" "$(app data-services)"
  for d in statefulset/postgres statefulset/kafka deploy/connect deploy/s3 deploy/toolbox; do
    check "$d ready" 1 "$(kc "-n data get $d -o jsonpath='{.status.readyReplicas}'")"
  done
}

m2() {
  step "Checkpoint 2 — a stream by hand"
  check "stream-orders" "Synced Healthy" "$(app stream-orders)"
  check "s3://lake/streams/orders rows" 500 "$(lake "select count(*) from iceberg_scan('s3://lake/streams/orders')")"
  check "order 1001 shipped" shipped "$(lake "select status from iceberg_scan('s3://lake/streams/orders') where id = 1001")"
}

m3() {
  step "Checkpoint 3 — a stream from Backstage"
  check "stream-customers" "Synced Healthy" "$(app stream-customers)"
  check "s3://lake/streams/customers rows" 200 "$(lake "select count(*) from iceberg_scan('s3://lake/streams/customers')")"
  check_contains "Backstage's catalog has the Component" '"name":"stream-customers"' \
    "$(lab 'T=$(curl -fsS -X POST backstage:7007/api/auth/guest/refresh | jq -r .backstageIdentity.token); curl -fsS -H "Authorization: Bearer $T" backstage:7007/api/catalog/entities/by-name/component/default/stream-customers | jq -c .metadata')"
}

m4() {
  step "Checkpoint 4 — changing a stream safely"
  local spec; spec="$(raw orders stream.spec.yaml)"
  check_contains "orders keeps channel" "{ name: channel, type: string }" "$spec"
  check_contains "amount is still a string" "{ name: amount, type: string }" "$spec"
  check "the lake's order 1002 has its channel" app "$(lake "select channel from iceberg_scan('s3://lake/streams/orders') where id = 1002")"
  check "the pull request is merged" true "$(lab "curl -fsS -u workshop:workshop-pass http://gitea:3300/api/v1/repos/streams/orders/pulls/1 | jq .merged" | tr -d '\r')"
  check "stream-orders" "Synced Healthy" "$(app stream-orders)"
  check "the sync CronJob runs" false "$(kc "-n stream-orders get cronjob sync -o jsonpath='{.spec.suspend}'")"
}

m5() {
  step "Checkpoint 5 — debugging and troubleshooting"
  check "ticket 3 reopened, its whole body" "reopened|$(tbx 'psql -Atc "select length(body) from tickets where id = 3"')" \
    "$(lake "select status || '|' || length(body) from iceberg_scan('s3://lake/streams/tickets') where id = 3")"
  check "customer 7 is in NZ" NZ "$(lake "select country from iceberg_scan('s3://lake/streams/customers') where id = 7")"
  check "tickets has REPLICA IDENTITY FULL" f "$(tbx "psql -Atc \"select relreplident from pg_class where relname = 'tickets'\"")"
}

m6() {
  step "Checkpoint 6 — maintaining"
  check_contains "orders names the base v2" "?ref=v2" "$(raw orders kustomization.yaml)"
  check_contains "customers stays on v1" "?ref=v1" "$(raw customers kustomization.yaml)"
  check "stream-orders runs maintain" maintain "$(kc "-n stream-orders get cronjob maintain -o jsonpath='{.metadata.name}'")"
  absent "stream-customers does not" "-n stream-customers get cronjob maintain"
  check_contains "orders' capture has the heartbeat" "public.debezium_heartbeat" "$(raw orders connector.json)"
  if lab 'toolbox '\''shapeshift sync slot --spec $(spec orders) --max-retained 8MiB --insecure-source'\''' >/dev/null 2>&1; then
    pass "orders' slot keeps under 8 MiB"
  else fail "orders' slot keeps more than 8 MiB"; fi
}

m7() {
  step "Checkpoint 7 — upgrading"
  check_contains "Connect runs Debezium 3.0.8" "connect:3.0.8.Final" "$(kc "-n data get deploy connect -o jsonpath='{.spec.template.spec.containers[0].image}'")"
  check_contains "Kafka 3.9.1" "kafka:3.9.1" "$(kc "-n data get statefulset kafka -o jsonpath='{.spec.template.spec.containers[0].image}'")"
  check_contains "metadata.version 3.9" "FinalizedVersionLevel: 3.9-IV0" \
    "$(kc "-n data exec kafka-0 -- /opt/kafka/bin/kafka-features.sh --bootstrap-server localhost:9092 describe")"
  check "orders, customers and tickets RUNNING on the first worker" true \
    "$(tbx 'curl -fsS "connect:8083/connectors?expand=status" | jq "([\"orders\", \"customers\", \"tickets\"] - keys | length == 0) and all(.[].status; .connector.state == \"RUNNING\" and (.tasks | length > 0) and all(.tasks[]; .state == \"RUNNING\"))"')"
}

m8() {
  step "Checkpoint 8 — migrating"
  local spec; spec="$(raw orders stream.spec.yaml)"
  check_contains "orders reads the new cluster" "brokers: [kafka-new.data.svc.cluster.local:9092]" "$spec"
  check_contains "orders' table is in lake-eu" "path: s3://lake-eu/streams/orders" "$spec"
  if lab 'toolbox '\''shapeshift sync verify --spec $(spec orders) --settle position --settle-timeout 5m --insecure-source'\''' >/dev/null 2>&1; then
    pass "orders verifies against the shop"
  else fail "orders does not verify against the shop"; fi
  absent "stream-tickets is gone" "-n argocd get application stream-tickets"
  check "its slot is dropped" 0 "$(tbx "psql -Atc \"select count(*) from pg_replication_slots where slot_name = 'stream_tickets'\"")"
  check "its table is kept" 20 "$(lake "select count(*) from iceberg_scan('s3://lake/streams/tickets')")"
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
