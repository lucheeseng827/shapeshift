#!/usr/bin/env bash
# compare.sh — measure the same job done two ways, on this machine, and print a scorecard (track 05).
# Run it on your machine (not in the lab shell): it reads the containers through the engine.
#
#   compare.sh run <module> <side> [opts] -- <shell line>
#       One bounded job, run in a kit container (--in, default the lab shell) under a measuring
#       wrapper: wall time, CPU time, and the peak resident memory of the job's largest process.
#   compare.sh lag <module> <side> --probe <line> --seen <SQL> [opts] [--loop <secs> -- <line>]
#       A pipeline that keeps a table fresh: write a probe record, time until the table shows it,
#       a few times, while the side's containers are sampled for memory and CPU. With --loop, the
#       side is shapeshift's way: compare.sh runs <line> in the lab shell every <secs> seconds for
#       the window, as a scheduler would, and measures each run.
#   compare.sh table <module> <side> <SQL>
#       Count the rows the SQL returns (DuckDB, in the lab shell) and digest them.
#   compare.sh same <module> <side-a> <side-b>     exit 0 when the two tables hold the same rows
#   compare.sh card [<module>...]                  print the scorecard
#   compare.sh reset [<module>]                    forget what was measured
#
# Options for run and lag:
#   --in <service>        where `run` runs its line (lab, spark, …); it needs python3 there
#   --env <NAME>          pass this environment variable to the line (a credential, never on it)
#   --services <a,b>      the kit services this side needs: counted, and their images sized
#   --shared <a,b>        services both sides need (Kafka, Postgres): named on the card, not counted
#   --config <f,g>        files written for this side, relative to workshop/05-switching (or /lab/…);
#                         `none` when the side needs none
#   --steps <file>        this side's steps to the first row, one a line (same paths)
#   --label <text>        what this measurement is (a data size, an interval)
#   --probes <n>          lag: probes to time (3)
#   --spread <secs>       lag: each probe waits a random 0 to <secs> after the one before (3), so
#                         probes land at random points of an interval, not just after a commit
#   --idle <secs>         lag: no probes; sample the side's containers for this long, doing nothing
source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"
need_lab
[ "$LAB_LOCAL" = 1 ] && die "compare.sh reads the kit's containers: run it without LAB_LOCAL"
CMP=/workshop/05-switching/compare.py
ENGINE="$(engine_cmd)"

usage() { sed -n '2,37p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//' >&2; exit 2; }
[ $# -ge 1 ] || usage
sub="$1"; shift

q() { printf '%q' "$1"; }

# The container a kit service runs in.
container_of() {
  if [ "$1" = lab ]; then printf 'shapeshift-lab'; return; fi
  local id; id="$(compose --profile "*" ps -q "$1" 2>/dev/null | head -1)"
  [ -n "$id" ] || die "the kit's $1 is not running: ./workshop/kit/up.sh <its profile>"
  printf '%s' "$id"
}

# JSON for the services: {"<image>": {"bytes": N, "versions": "…"}}, and the list of services.
services_json() {
  local svc id img ref bytes ver first=1 out='{'
  for svc in $(tr ',' ' ' <<<"$1"); do
    id="$(container_of "$svc")"
    img="$("$ENGINE" inspect -f '{{.Image}}' "$id")"
    ref="$("$ENGINE" inspect -f '{{.Config.Image}}' "$id")"
    bytes="$("$ENGINE" image inspect -f '{{.Size}}' "$img")"
    ver="$("$ENGINE" image inspect -f '{{if .Config.Labels}}{{index .Config.Labels "lab.versions"}}{{end}}' "$img" 2>/dev/null || true)"
    case "$ver" in '<no value>') ver='' ;; esac
    if [ "$svc" = lab ]; then ver="$(lab 'shapeshift --version' | tr -d '\r')"; fi
    [ -n "$ver" ] || ver="${ref##*/}"; ver="${ver%%@*}"
    [ $first = 1 ] || out+=','
    first=0
    out+="\"${ref%%@*}\": {\"bytes\": ${bytes:-0}, \"versions\": \"${ver//\"/}\"}"
  done
  printf '%s}' "$out"
}

list_json() { # a,b → ["a","b"]
  local x first=1 out='['
  for x in $(tr ',' ' ' <<<"$1"); do [ $first = 1 ] || out+=','; first=0; out+="\"$x\""; done
  printf '%s]' "$out"
}

# What the scorecard prints the numbers with.
machine() {
  local lab_info
  lab_info="$(lab 'echo "$(nproc) CPUs, $(awk "/MemTotal/ {printf \"%.1f GiB\", \$2 / 1048576}" /proc/meminfo) memory, $(sed -n "s/^model name\s*: //p" /proc/cpuinfo | head -1), Linux $(uname -r)"' | tr -d '\r')"
  printf '%s; host %s, %s %s' "$lab_info" "$(uname -s)" "$ENGINE" \
    "$("$ENGINE" version --format '{{.Server.Version}}' 2>/dev/null || "$ENGINE" version --format '{{.Client.Version}}' 2>/dev/null)"
}

# Lines written: not blank, not a comment (#, --, //).
config_count() { # files → "<lines> <json list>"
  [ -n "$1" ] || { printf 'null []'; return; }
  [ "$1" = none ] && { printf '0 []'; return; }
  local files=() f
  for f in $(tr ',' ' ' <<<"$1"); do case "$f" in /*) files+=("$f") ;; *) files+=("/workshop/05-switching/$f") ;; esac; done
  local n
  n="$(lab "cat $(printf '%q ' "${files[@]}") | grep -cvE '^\s*(\$|#|--|//)'" | tr -d '\r')" || die "a --config file is missing: ${files[*]}"
  printf '%s %s' "$n" "$(list_json "$(IFS=,; echo "${files[*]}")")"
}
steps_count() {
  [ -n "$1" ] || { printf 'null'; return; }
  local f="$1"; case "$f" in /*) ;; *) f="/workshop/05-switching/$f" ;; esac
  lab "grep -cvE '^\s*(\$|#)' $(q "$f")" | tr -d '\r' || die "the --steps file is missing: $f"
}

# Each process of a container: the sum of VmHWM (the high-water mark of its resident memory, kB)
# and of its CPU ticks (its own and its reaped children's), the clock rate, and the cgroup's
# memory.peak (bytes) when there is one. The sampler leaves its own two processes out.
SAMPLER='self=$$; awk -v self="$self" '\''
  FNR == 1 { pid = ""; ppid = "" }
  /^Pid:/ { pid = $2 } /^PPid:/ { ppid = $2 }
  /^VmHWM:/ { if (pid != self && ppid != self) hwm += $2 }
  END { printf "%d", hwm }'\'' /proc/[0-9]*/status 2>/dev/null
printf " "
awk -v self="$self" '\''{ p = $1; line = $0; sub(/.*\) /, "", line); split(line, f, " ");
  if (p != self && f[2] != self) t += f[12] + f[13] + f[14] + f[15] } END { printf "%d", t }'\'' /proc/[0-9]*/stat 2>/dev/null
printf " %s %s\n" "$(getconf CLK_TCK 2>/dev/null || echo 100)" "$(cat /sys/fs/cgroup/memory.peak 2>/dev/null || echo -)"'
sample() { "$ENGINE" exec "$(container_of "$1")" sh -c "$SAMPLER" | tr -d '\r'; }

# stop_loop: stop this measurement's `lag --loop` scheduler and wait until it has exited, the run
# in flight included, so its log is complete and no loop outlives its measurement. Each
# measurement's loop has its own stop file and PID file (LOOP_ID). The stop file is left in
# place, so a loop that starts only after its measurement gave up on it exits at once.
stop_loop() {
  lab "touch /tmp/.stop-loop-$LOOP_ID; p=\$(cat /tmp/.loop-$LOOP_ID.pid 2>/dev/null)
       while [ -n \"\$p\" ] && [ -e \"/proc/\$p\" ]; do sleep 0.2; done; rm -f /tmp/.loop-$LOOP_ID.pid"
}

# --- options ---
IN=lab ENVS=() SERVICES='' SHARED='' CONFIG='' STEPS='' LABEL='' PROBES=3 SPREAD=3 LOOP="" PROBE="" SEEN="" CMD="" IDLE=""
parse() {
  while [ $# -gt 0 ]; do
    case "$1" in
      --in) IN="$2"; shift 2 ;;
      --env) ENVS+=("$2"); shift 2 ;;
      --services) SERVICES="$2"; shift 2 ;;
      --shared) SHARED="$2"; shift 2 ;;
      --config) CONFIG="$2"; shift 2 ;;
      --steps) STEPS="$2"; shift 2 ;;
      --label) LABEL="$2"; shift 2 ;;
      --probes) PROBES="$2"; shift 2 ;;
      --spread) SPREAD="$2"; shift 2 ;;
      --probe) PROBE="$2"; shift 2 ;;
      --seen) SEEN="$2"; shift 2 ;;
      --loop) LOOP="$2"; shift 2 ;;
      --idle) IDLE="$2"; shift 2 ;;
      --) shift; CMD="$*"; return ;;
      *) die "unknown option $1 (compare.sh with no arguments lists them)" ;;
    esac
  done
}

common_json() { # the fields every run and lag record has
  local cfg; cfg="$(config_count "$CONFIG")"
  printf '"label": "%s", "services": %s, "shared": %s, "images": %s, "config_lines": %s, "config_files": %s, "steps": %s, "machine": "%s"' \
    "${LABEL//\"/}" "$(list_json "$SERVICES")" "$(list_json "$SHARED")" "$(services_json "$SERVICES")" \
    "${cfg%% *}" "${cfg#* }" "$(steps_count "$STEPS")" "$(machine)"
}

case "$sub" in
  run)
    [ $# -ge 2 ] || usage
    module="$1" side="$2"; shift 2; parse "$@"
    [ -n "$CMD" ] || die "run: no command after --"
    [ -n "$SERVICES" ] || SERVICES="$IN"
    ctr="$(container_of "$IN")"
    envs=(-e WORKSHOP=/workshop -e LAB_HOME=/lab)
    for v in "${ENVS[@]+"${ENVS[@]}"}"; do envs+=(-e "$v"); done
    step "$side: $CMD"
    out="$("$ENGINE" exec -i "${envs[@]}" "$ctr" python3 "$CMP" measure -- bash -c ". /lab/.polaris.env 2>/dev/null; cd /lab && $CMD")" \
      || die "$side's command failed (exit $?): nothing recorded"
    out="$(tr -d '\r' <<<"$out" | tail -1)"
    json="${out%\}}, $(common_json)}"
    lab "python3 $CMP record $(q "$module") $(q "$side") run $(q "$json")"
    say "$side: $out" ;;

  lag)
    [ $# -ge 2 ] || usage
    module="$1" side="$2"; shift 2; parse "$@"
    [ -n "$IDLE" ] || { [ -n "$PROBE" ] && [ -n "$SEEN" ]; } || die "lag: --probe and --seen are required (or --idle <secs>)"
    [ -n "$SERVICES" ] || SERVICES=lab
    # The probes run in the lab: sampling the lab container would count them as the side's cost.
    # A side that runs in the lab is measured through --loop, from its runs' own rusage.
    if [ -z "$LOOP" ] && [[ ",$SERVICES," == *",lab,"* ]]; then
      die "lag: a side in the lab needs --loop (its runs are measured themselves; sampling the lab would count the probes)"
    fi
    log=""
    if [ -n "$LOOP" ]; then
      [ -n "$CMD" ] || die "lag --loop: no command after --"
      # The window runs from the scheduler's start to its stop, so it holds every run whose
      # CPU the log sums, the one stop_loop waits for included.
      t0=$(date +%s)
      log="/lab/compare/.loop-$module-$side.jsonl"
      envs=""; for v in "${ENVS[@]+"${ENVS[@]}"}"; do envs+=" -e $v"; done
      LOOP_ID="$$-$(date +%s%N)"   # this measurement's loop, apart from any other's
      # However this measurement ends from here (a failed sample, a failed probe, an error under
      # set -e), its loop is stopped and waited for. stop_loop is idempotent, so the normal path's
      # own call before reading the log is harmless here.
      trap stop_loop EXIT
      stop="/tmp/.stop-loop-$LOOP_ID"
      lab "mkdir -p /lab/compare; rm -f $log"
      # A scheduler's stand-in: a run every LOOP seconds, on the clock, each one measured. It
      # checks its own stop file first, so if it starts after its measurement gave up, it runs
      # nothing.
      # shellcheck disable=SC2086
      "$ENGINE" exec -d $envs -e WORKSHOP=/workshop -e LAB_HOME=/lab shapeshift-lab bash -c \
        ". /lab/.polaris.env 2>/dev/null; cd /lab; echo \$\$ > /tmp/.loop-$LOOP_ID.pid; while [ ! -e $stop ]; do next=\$(( \$(date +%s) + $LOOP )); python3 $CMP measure --log $log -- bash -c $(q "$CMD") >>/lab/compare/.loop-$module-$side.log 2>&1 || true; while [ \$(date +%s) -lt \$next ] && [ ! -e $stop ]; do sleep 0.2; done; done"
      step "$side: a run every $LOOP s ($CMD)"
      # The loop starts detached: wait until it has written its PID, so stop_loop has a process
      # to wait for. If it has not by then, stop_loop still holds: the loop writes its PID before
      # it checks its stop file, and stop_loop sets the stop file before it reads the PID. So
      # either stop_loop sees the PID and waits for the loop, its run in flight included, or the
      # loop sees the stop file at its first check and runs nothing.
      lab "for i in \$(seq 1 100); do [ -s /tmp/.loop-$LOOP_ID.pid ] && exit 0; sleep 0.1; done; exit 1" \
        || { stop_loop; die "lag --loop: the loop did not start within 10 s"; }
    fi
    before=()
    for s in $(tr ',' ' ' <<<"$SERVICES"); do before+=("$(sample "$s")"); done
    [ -n "$LOOP" ] || t0=$(date +%s)
    if [ -n "$IDLE" ]; then
      step "$side: $IDLE s with nothing to do"
      sleep "$IDLE"; res='{"lags_s": []}'
    else
      step "$side: $PROBES probe(s): $PROBE"
      res="$(lab ". /lab/.polaris.env 2>/dev/null; python3 $CMP probe $(q "$module") $(q "$side") --probe-cmd $(q "$PROBE") --seen $(q "$SEEN") --probes $PROBES --spread $SPREAD")" \
        || { [ -n "$LOOP" ] && stop_loop; die "$side: a probe failed"; }
    fi
    window=$(( $(date +%s) - t0 ))
    peak=0 cpu=0 how=VmHWM
    if [ -n "$LOOP" ]; then
      stop_loop
      window=$(( $(date +%s) - t0 ))
      # The loop's runs: the largest one's peak, and their CPU summed.
      read -r peak cpu runs < <(lab "jq -s -r '[(map(.peak_kb) | max // 0), (map(.cpu_s) | add // 0), length] | @tsv' $log" | tr -d '\r')
      how="rusage, largest of $runs runs"
    else
      i=0 how="VmHWM, summed"
      for s in $(tr ',' ' ' <<<"$SERVICES"); do
        read -r h1 t1 clk mp <<<"$(sample "$s")"
        read -r _ t0s _ _ <<<"${before[$i]}"; i=$((i + 1))
        peak=$(( peak + h1 ))
        cpu="$(awk -v a="$cpu" -v t="$t1" -v s="$t0s" -v c="$clk" 'BEGIN { printf "%.2f", a + (t - s) / c }')"
        # The cgroup's own peak, where the engine gives the container one: since it started.
        [ "${mp:--}" != - ] && how+="; memory.peak of $s $(( mp / 1048576 )) MiB"
      done
    fi
    lags="$(tr -d '\r' <<<"$res" | tail -1)"
    json="${lags%\}}, \"window_s\": $window, \"cpu_s\": $cpu, \"peak_kb\": $peak, \"peak_how\": \"$how\", $(common_json)}"
    lab "python3 $CMP record $(q "$module") $(q "$side") lag $(q "$json")"
    say "$side: lags $lags over ${window}s; CPU ${cpu}s; peak $(( peak / 1024 )) MiB ($how)" ;;

  table)
    [ $# -eq 3 ] || usage
    lab ". /lab/.polaris.env 2>/dev/null; python3 $CMP table $(q "$1") $(q "$2") $(q "$3")" | tr -d '\r' ;;
  same)
    [ $# -eq 3 ] || usage
    lab "python3 $CMP same $(q "$1") $(q "$2") $(q "$3")" | tr -d '\r' ;;
  card)
    lab "python3 $CMP card $(printf '%q ' "$@")" | tr -d '\r' ;;
  reset)
    if [ $# -eq 0 ]; then lab 'rm -rf /lab/compare'; else lab "rm -f /lab/compare/$(q "$1").jsonl"; fi ;;
  *) usage ;;
esac
