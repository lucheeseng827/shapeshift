#!/usr/bin/env bash
# Check this machine can run the workshop, before the first module.
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

step "tools"
for c in bash curl; do
  if type -P "$c" >/dev/null 2>&1; then pass "$c"; else fail "$c is not on PATH"; fi
done

if [ "$LAB_LOCAL" = 1 ]; then
  step "your own binary (LAB_LOCAL=1)"
  if type -P shapeshift >/dev/null 2>&1; then
    v="$(shapeshift --version)"; pass "$v"
    help="$(shapeshift --help)"
    check_contains "built with the console (feature serve)" "serve" "$help"
  else
    fail "shapeshift is not on PATH"
  fi
  if type -P duck >/dev/null 2>&1; then pass "duck"; else fail "duck is not on PATH (workshop/kit/duck, with Python's duckdb)"; fi
  summary
fi

step "container engine"
eng="$(engine_cmd)"; pass "engine: $eng"
if "$eng" info >/dev/null 2>&1; then pass "$eng answers"; else fail "$eng is installed but does not answer (is the machine/daemon running?)"; fi
if compose version >/dev/null 2>&1; then pass "compose: $(compose version 2>/dev/null | tail -1)"; else fail "no compose provider"; fi
# Track 06 runs k3s in a privileged container, which rootless Podman cannot give its cgroups.
case "$eng" in
  podman*)
    if [ "$("$eng" info --format "{{.Host.Security.Rootless}}" 2>/dev/null)" = true ]; then
      warn "rootless Podman: tracks 01-05 run; track 06 (k3s) needs Podman as root, or Docker"
    else pass "Podman as root: track 06 can run its cluster"; fi ;;
esac

step "memory"
mem_kb=""
if [ -r /proc/meminfo ]; then mem_kb="$(awk '/MemTotal/ {print $2}' /proc/meminfo)"
elif command -v sysctl >/dev/null 2>&1; then mem_kb="$(( $(sysctl -n hw.memsize 2>/dev/null || echo 0) / 1024 ))"; fi
if [ -n "$mem_kb" ] && [ "$mem_kb" -gt 0 ]; then
  gb=$((mem_kb / 1024 / 1024))
  if [ "$gb" -ge 12 ]; then pass "${gb} GB (track 06 wants about 8 GB free, 10 GB at its end)"
  elif [ "$gb" -ge 8 ]; then pass "${gb} GB (track 03 starts Kafka: about 6 GB with it up; track 06 wants 8-10 GB free)"
  else warn "${gb} GB: tracks 01, 02 and 04 fit; track 03 (Kafka) wants about 6 GB free"; fi
else
  skip "memory not readable here; track 03 wants about 6 GB free"
fi

step "ports (127.0.0.1)"
for p in 8087 8088 9090 8181 8080 5432 3306 3300 8090 7007; do
  if (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null; then
    if "$eng" ps --format '{{.Names}}' 2>/dev/null | grep -q '^shapeshift-lab'; then pass "$p (the kit's own)"
    else warn "$p is taken by something else: the kit service on it will not start"; fi
  else pass "$p free"; fi
done
summary
