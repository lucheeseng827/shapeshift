# shellcheck shell=bash
#
# Shared helpers for the shapeshift workshop.
#
#   source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"
#
# The commands of every module run in the kit's lab shell (kit/lab.Dockerfile): shapeshift with
# every feature the workshop teaches, DuckDB, psql, mysql, kcat, curl and jq. `lab '<shell>'` runs a
# line there, in /lab, which is workshop/work on your machine.
#
# Already have a shapeshift built with those features, and DuckDB, on a Linux or macOS machine?
# Set LAB_LOCAL=1 and the same lines run on your machine, in workshop/work ($LAB_HOME is that
# directory there, /lab in the lab shell). Track 01 runs and verifies the same either way; later
# tracks need the kit's services and refuse LAB_LOCAL.

set -euo pipefail

WORKSHOP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MODULE_DIR="$(cd "$WORKSHOP_DIR/.." && pwd)"
KIT_DIR="$WORKSHOP_DIR/kit"
WORK_DIR="$WORKSHOP_DIR/work"
LAB_LOCAL="${LAB_LOCAL:-0}"
# Git Bash rewrites /lab into C:/Program Files/Git/lab before the engine sees it.
export MSYS_NO_PATHCONV=1

if [ -t 2 ] && [ -z "${NO_COLOR:-}" ]; then
  _C_RED=$'\033[31m'; _C_GREEN=$'\033[32m'; _C_YELLOW=$'\033[33m'
  _C_BOLD=$'\033[1m'; _C_OFF=$'\033[0m'
else
  _C_RED=''; _C_GREEN=''; _C_YELLOW=''; _C_BOLD=''; _C_OFF=''
fi

_FAILURES=0

say()  { printf '%s\n' "$*" >&2; }
step() { printf '\n%s==> %s%s\n' "$_C_BOLD" "$*" "$_C_OFF" >&2; }
warn() { printf '%sWARN%s %s\n' "$_C_YELLOW" "$_C_OFF" "$*" >&2; }
die()  { printf '%sFATAL%s %s\n' "$_C_RED" "$_C_OFF" "$*" >&2; exit 1; }
pass() { printf '%sPASS%s %s\n' "$_C_GREEN" "$_C_OFF" "$*" >&2; }
fail() { printf '%sFAIL%s %s\n' "$_C_RED" "$_C_OFF" "$*" >&2; _FAILURES=$((_FAILURES + 1)); }
skip() { printf '%sSKIP%s %s\n' "$_C_YELLOW" "$_C_OFF" "$*" >&2; }

check() {
  local what="$1" want="$2" got="$3"
  if [ "$want" = "$got" ]; then pass "$what (= $got)"; else fail "$what — expected '$want', got '$got'"; fi
}

check_contains() {
  local what="$1" needle="$2" hay="$3"
  case "$hay" in
    *"$needle"*) pass "$what (found '$needle')" ;;
    *)           fail "$what — '$needle' not in: $(printf '%.300s' "$hay")" ;;
  esac
}

check_absent() {
  local what="$1" needle="$2" hay="$3"
  case "$hay" in
    *"$needle"*) fail "$what — '$needle' should not be in: $(printf '%.300s' "$hay")" ;;
    *)           pass "$what ('$needle' absent)" ;;
  esac
}

summary() {
  if [ "$_FAILURES" -eq 0 ]; then
    printf '\n%sALL CHECKS PASSED%s\n' "$_C_GREEN$_C_BOLD" "$_C_OFF" >&2
    exit 0
  fi
  printf '\n%s%d CHECK(S) FAILED%s\n' "$_C_RED$_C_BOLD" "$_FAILURES" "$_C_OFF" >&2
  exit 1
}

need() {
  local cmd
  for cmd in "$@"; do
    # type -P: an executable on PATH, not a function of this file's (`duck` is both).
    type -P "$cmd" >/dev/null 2>&1 || die "'$cmd' is required and not on PATH"
  done
}

# The container engine: docker, podman, or podman.exe (Windows/WSL). WORKSHOP_ENGINE overrides.
engine_cmd() {
  if [ -n "${WORKSHOP_ENGINE:-}" ]; then printf '%s' "$WORKSHOP_ENGINE"; return; fi
  # A compose override names its engine: `podman compose`, `podman-compose`, `docker compose`.
  if [ -n "${WORKSHOP_COMPOSE_CMD:-}" ]; then
    case "${WORKSHOP_COMPOSE_CMD%% *}" in
      podman-compose) printf 'podman' ;;
      docker-compose) printf 'docker' ;;
      *) printf '%s' "${WORKSHOP_COMPOSE_CMD%% *}" ;;
    esac
    return
  fi
  # The engine the compose command below drives: Docker only with Docker Compose, so a machine
  # with a `docker` CLI but Podman's compose never mixes the two.
  if command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then printf 'docker'
  elif command -v podman >/dev/null 2>&1; then printf 'podman'
  elif command -v docker >/dev/null 2>&1; then printf 'docker'
  elif command -v podman.exe >/dev/null 2>&1; then printf 'podman.exe'
  else die "no container engine found (need docker or podman)"; fi
}

# Both overrides set must name one engine: the kit is started by one and exec'd into by the other.
if [ -n "${WORKSHOP_ENGINE:-}" ] && [ -n "${WORKSHOP_COMPOSE_CMD:-}" ] \
   && [ "$(WORKSHOP_ENGINE='' engine_cmd)" != "$WORKSHOP_ENGINE" ]; then
  die "WORKSHOP_ENGINE=$WORKSHOP_ENGINE and WORKSHOP_COMPOSE_CMD=$WORKSHOP_COMPOSE_CMD name different engines; set one of them, or both to the same engine"
fi

# The compose command, run against the kit's file. WORKSHOP_COMPOSE_CMD overrides; with only
# WORKSHOP_ENGINE set, it is that engine's own compose, so the two never disagree.
compose() {
  local cmd
  if [ -n "${WORKSHOP_COMPOSE_CMD:-}" ]; then cmd="$WORKSHOP_COMPOSE_CMD"
  elif [ -n "${WORKSHOP_ENGINE:-}" ]; then cmd="$WORKSHOP_ENGINE compose"
  elif command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then cmd='docker compose'
  elif command -v podman >/dev/null 2>&1 && podman compose version >/dev/null 2>&1; then cmd='podman compose'
  elif command -v podman-compose >/dev/null 2>&1; then cmd='podman-compose'
  else die "no compose provider (need docker compose, podman compose or podman-compose)"; fi
  local file="$KIT_DIR/compose.yaml"
  # A Windows compose binary cannot read Git Bash's /c/... paths.
  command -v cygpath >/dev/null 2>&1 && file="$(cygpath -m "$file")"
  # shellcheck disable=SC2086
  $cmd -f "$file" "$@"
}

# lab '<shell line>' — run it in the lab shell, in /lab. Its stdout and exit status are the line's.
lab() {
  if [ "$LAB_LOCAL" = 1 ]; then
    mkdir -p "$WORK_DIR"
    (cd "$WORK_DIR" && WORKSHOP=$WORKSHOP_DIR LAB_HOME=$WORK_DIR bash -c "$1")
  else
    "$(engine_cmd)" exec -i -e WORKSHOP=/workshop -e LAB_HOME=/lab shapeshift-lab bash -c "$1"
  fi
}

# lab_ok '<what>' '<shell line>' — PASS when the line exits 0, FAIL with its output otherwise.
lab_ok() {
  local out
  if out="$(lab "$2" 2>&1)"; then pass "$1"; else fail "$1 — $(printf '%.400s' "$out")"; fi
}

# lab_fails '<what>' '<shell line>' '<text>' — PASS when the line fails AND says <text>.
lab_fails() {
  local out
  if out="$(lab "$2" 2>&1)"; then
    fail "$1 — the command succeeded; it should have failed"
  else
    check_contains "$1" "$3" "$out"
  fi
}

# duck "<SQL>" — DuckDB in the lab shell, one row a line, columns joined by `|`.
duck() { lab "duck $(printf '%q' "$1")" | tr -d '\r'; }

# The lab shell has to be up, unless LAB_LOCAL=1.
need_lab() {
  if [ "$LAB_LOCAL" = 1 ]; then need shapeshift duck; return; fi
  "$(engine_cmd)" exec shapeshift-lab true >/dev/null 2>&1 \
    || die "the lab shell is not running: ./workshop/kit/up.sh"
}

# wait_url <url> [timeout-secs] — poll from the lab shell until the URL answers 2xx.
wait_url() {
  local url="$1" budget="${2:-60}" waited=0
  until lab "curl -fsS -o /dev/null '$url'" >/dev/null 2>&1; do
    [ "$waited" -lt "$budget" ] || return 1
    sleep 1; waited=$((waited + 1))
  done
}

# run_readme <README> <module> <preamble> — run the module's command blocks, as written.
#
# A fenced block whose first line is `# in the lab shell` runs in the lab shell, in /lab, after
# <preamble>, and must succeed; `# in the lab shell — this one fails on purpose` must fail;
# `# in a second lab shell — keep it running` is started in the background (and its output
# goes to /lab/.bg-<module>.log); `# on your machine` runs on this machine, from the workspace
# root, and must succeed. A block starts with the exports, sources and plain assignments
# of the blocks before it, as a learner's shell would. Running a module's README this way proves the
# workshop's text works, not a copy of it.
run_readme() {
  local readme="$1" module="$2" preamble="$3" n=0 kind out
  local blocks; blocks="$(mktemp -d)"
  awk -v m="$module" -v dir="$blocks" '
    /^## Module / { on = ($3 == m) ; next }
    /^## / { on = 0 }
    on && /^```sh$/ { inb = 1; first = 1; n++; next }
    inb && /^```$/ { inb = 0; close(f); next }
    inb {
      if (first) {
        first = 0
        if ($0 ~ /^# in the lab shell — this one fails on purpose/) k = "fail"
        else if ($0 ~ /^# in a second lab shell/) k = "bg"
        else if ($0 ~ /^# in the lab shell/) k = "ok"
        else if ($0 ~ /^# on your machine/) k = "host"
        else { k = "skip" }
        f = sprintf("%s/%02d.%s", dir, n, k)
      }
      print > f
    }' "$readme"
  local carry=""
  for b in "$blocks"/*; do
    [ -e "$b" ] || continue
    n=$((n + 1)); kind="${b##*.}"
    local body; body="$carry"$'\n'"$(cat "$b")"
    case "$kind" in
      skip) continue ;;
      bg)
        lab "$preamble; nohup bash -c $(printf '%q' "$body") >\"\$LAB_HOME/.bg-$module.log\" 2>&1 &"
        sleep 2; pass "module $module block $n started in the background" ;;
      ok)
        if out="$(lab "set -e; $preamble; $body" 2>&1)"; then pass "module $module block $n runs"
        else fail "module $module block $n — $(printf '%.600s' "$out")"; fi ;;
      host)
        # Not the lab shell's: no preamble and no carried lines, from the workspace root.
        if out="$(cd "$MODULE_DIR" && bash -c "set -e; $(cat "$b")" 2>&1)"; then pass "module $module block $n runs (on your machine)"
        else fail "module $module block $n (on your machine) — $(printf '%.600s' "$out")"; fi
        continue ;;
      fail)
        if out="$(lab "set -e; $preamble; $body" 2>&1)"; then fail "module $module block $n should fail, and succeeded"
        else pass "module $module block $n fails as the text says: $(printf '%s' "$out" | tail -1 | cut -c1-120)"; fi ;;
    esac
    # What a learner's shell keeps from this block: its exports, sources and plain assignments.
    carry+="$(grep -E "^(export [A-Za-z_]|\. |source |[A-Za-z_][A-Za-z0-9_]*=('[^']*'|\"[^\"]*\"|[^ ]*)$)" "$b" || true)"$'\n'
  done
  rm -rf "$blocks"
}
