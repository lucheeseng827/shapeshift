# shellcheck shell=bash
#
# Track 06's helpers, for the lab shell: `. /workshop/06-platform/platform.sh`.
#
# They only wait and print. Every change in the track is still yours: a git commit, a kubectl or
# a psql line in the README. What they wait for is what you would watch by hand: Argo CD's view
# of an Application, the next step of a stream's CronJob.

GITEA=http://gitea:3300
BACKSTAGE=http://backstage:7007

# gitea_api <METHOD> <path> [curl args] — Gitea's API, as the workshop's admin.
gitea_api() {
  local method="$1" path="$2"; shift 2
  curl -fsS -u workshop:workshop-pass -X "$method" -H 'Content-Type: application/json' \
    "$GITEA/api/v1$path" "$@"
}

# app_state <app> — one line: sync status, health, the last operation's phase and message.
app_state() {
  kubectl -n argocd get application "$1" -o json 2>/dev/null | jq -r \
    '"\(.metadata.name): \(.status.sync.status // "?") \(.status.health.status // "?"), last operation \(.status.operationState.phase // "none")\(if .status.operationState.message then ": " + .status.operationState.message else "" end)"'
}

# wait_app <app> [<clone>] — until Argo CD has synced the Application and it is Healthy (or
# Suspended: a paused stream, its CronJob suspended). With a
# clone, at that clone's commit (what you just pushed), no operation running, and none failed at
# that commit: a commit whose manifests are what already runs (a revert of a refused change) is
# Synced with no operation of its own, so the last one can be the refused commit's Failed.
# Without one, once its first operation Succeeded. 10 minutes (a new cluster pulls its images).
wait_app() {
  local app="$1" dir="${2:-}" want="" j
  [ -n "$dir" ] && want="$(git -C "$dir" rev-parse HEAD)"
  for _ in $(seq 1 200); do
    j="$(kubectl -n argocd get application "$app" -o json 2>/dev/null || true)"
    if [ -n "$j" ] && jq -e --arg want "$want" '
        .status.sync.status == "Synced" and (.status.health.status | IN("Healthy", "Suspended"))
        and (if $want == "" then .status.operationState.phase == "Succeeded"
             else .status.sync.revision == $want and .status.operationState.phase != "Running"
               and ((.status.operationState.phase | IN("Failed", "Error"))
                    and .status.operationState.operation.sync.revision == $want | not) end)' <<<"$j" >/dev/null; then
      app_state "$app"; return 0
    fi
    sleep 3
  done
  echo "wait_app: $app is not synced after 10 minutes" >&2; app_state "$app" >&2; return 1
}

# wait_failed <app> [<clone>] — until the Application's last operation, at the clone's commit,
# has Failed (and given up retrying). 5 minutes.
wait_failed() {
  local app="$1" dir="${2:-}" want="" j
  [ -n "$dir" ] && want="$(git -C "$dir" rev-parse HEAD)"
  for _ in $(seq 1 100); do
    j="$(kubectl -n argocd get application "$app" -o json 2>/dev/null || true)"
    if [ -n "$j" ] && jq -e --arg want "$want" '
        .status.operationState.phase == "Failed"
        and ($want == "" or .status.operationState.operation.sync.revision == $want)' <<<"$j" >/dev/null; then
      app_state "$app"; return 0
    fi
    sleep 3
  done
  echo "wait_failed: $app has no failed operation after 5 minutes" >&2; app_state "$app" >&2; return 1
}

# wait_gone <app> — until the Application is deleted (its PostDelete hook done). 5 minutes.
# Only an answer of "not found" counts: a failed lookup is not a deletion.
wait_gone() {
  local out
  for _ in $(seq 1 100); do
    if out="$(kubectl -n argocd get application "$1" --ignore-not-found -o name)" && [ -z "$out" ]; then
      echo "$1: deleted"; return 0
    fi
    sleep 3
  done
  echo "wait_gone: $1 is still there after 5 minutes" >&2; app_state "$1" >&2; return 1
}

# wait_step <stream> — the next step of the stream's `sync` CronJob that finishes: its log.
# Fails when the step failed (its log says why). 5 minutes.
wait_step() {
  local ns="stream-$1" since job="" state=""
  since="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  for _ in $(seq 1 150); do
    read -r job state < <(kubectl -n "$ns" get jobs -o json | jq -r --arg since "$since" '
      [.items[] | select(.metadata.name | startswith("sync-"))
        | select(.metadata.creationTimestamp > $since)
        | select(.status.succeeded == 1 or .status.failed == 1)]
      | sort_by(.metadata.creationTimestamp) | first // empty
      | "\(.metadata.name) \(if .status.succeeded == 1 then "ok" else "failed" end)"') || true
    [ -n "$job" ] && break
    sleep 2
  done
  [ -n "$job" ] || { echo "wait_step: no step of $1 finished in 5 minutes" >&2; return 1; }
  echo "── $ns, job $job ($state)"
  kubectl -n "$ns" logs "job/$job" 2>&1 | grep -v -- '--insecure-source' || true
  [ "$state" = ok ]
}

# wait_paused <stream> — until the CronJobs that write the stream's table, `sync` and (from base
# v2) `maintain`, are suspended and no Job of theirs is still running, so nothing writes the
# table. 5 minutes.
wait_paused() {
  local ns="stream-$1" j
  for _ in $(seq 1 100); do
    j="$(kubectl -n "$ns" get cronjobs -o json 2>/dev/null || true)"
    if [ -n "$j" ] && jq -e '[.items[] | select(.metadata.name | IN("sync", "maintain"))]
        | any(.metadata.name == "sync")
          and all(.spec.suspend == true and ((.status.active // []) | length) == 0)' <<<"$j" >/dev/null; then
      echo "$1: paused, no step running"; return 0
    fi
    sleep 3
  done
  echo "wait_paused: $1 is not paused after 5 minutes" >&2; return 1
}

# wait_change <stream> — steps until one applies a change from the feed (or fails): the step
# that carries what you just changed in the shop. The first step after a change can start before
# Debezium has delivered it, and find nothing new. 5 steps.
wait_change() {
  local out
  for _ in $(seq 1 5); do
    out="$(wait_step "$1" 2>&1)" || { printf '%s\n' "$out"; return 1; }
    case "$out" in *"changes: "*) printf '%s\n' "$out"; return 0 ;; esac
  done
  printf '%s\n' "$out"; echo "wait_change: no step of $1 applied a change in 5 steps" >&2; return 1
}

# wait_connectors [<worker>] — until every connector of the Connect worker (default `connect`),
# and each of its tasks, is RUNNING; then prints them. After a restart of Connect, or of the
# Kafka cluster it keeps its state in, they are UNASSIGNED for a while. 10 minutes.
wait_connectors() {
  local worker="${1:-connect}" s=""
  for _ in $(seq 1 120); do
    s="$(kubectl -n data exec deploy/toolbox -- curl -fsS "$worker:8083/connectors?expand=status" 2>/dev/null || true)"
    if jq -e 'length > 0 and all(.[].status; .connector.state == "RUNNING" and (.tasks | length > 0) and all(.tasks[]; .state == "RUNNING"))' <<<"$s" >/dev/null 2>&1; then
      jq -r 'to_entries[] | "\(.key): \(.value.status.connector.state)"' <<<"$s"; return 0
    fi
    sleep 5
  done
  echo "wait_connectors: not every connector of $worker is RUNNING after 10 minutes" >&2
  jq -c 'to_entries[] | [.key, .value.status.connector.state]' <<<"$s" >&2 || true
  return 1
}

# wait_level <stream> — steps until one says the table is level with its seed done. 10 minutes.
wait_level() {
  local out
  for _ in $(seq 1 10); do
    out="$(wait_step "$1" 2>&1)" || { printf '%s\n' "$out"; return 1; }
    case "$out" in *"sync: level;"*"done"*) printf '%s\n' "$out" | tail -4; return 0 ;; esac
  done
  printf '%s\n' "$out"; echo "wait_level: $1 is not level after 10 steps" >&2; return 1
}

# new_stream <json values> — what Backstage's form does on Create: run the template
# `shapeshift-stream` with these values, as the guest. Prints each step, fails if a step does.
new_stream() {
  local token id status=""
  token="$(curl -fsS -X POST "$BACKSTAGE/api/auth/guest/refresh" | jq -r .backstageIdentity.token)"
  id="$(curl -fsS -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
    -X POST "$BACKSTAGE/api/scaffolder/v2/tasks" \
    -d "$(jq -nc --argjson v "$1" '{templateRef: "template:default/shapeshift-stream", values: $v}')" | jq -r .id)"
  for _ in $(seq 1 90); do
    status="$(curl -fsS -H "Authorization: Bearer $token" "$BACKSTAGE/api/scaffolder/v2/tasks/$id" | jq -r .status)"
    case "$status" in completed|failed|cancelled) break ;; esac
    sleep 2
  done
  curl -fsS -H "Authorization: Bearer $token" "$BACKSTAGE/api/scaffolder/v2/tasks/$id/events" \
    | jq -r '.[] | select(.type == "log") | .body.message' | grep -E '^(Beginning|Finished|Error|Skipping)' || true
  echo "task $id: $status"
  [ "$status" = completed ]
}
