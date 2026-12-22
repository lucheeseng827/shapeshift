#!/usr/bin/env bash
# Run a command in one of the kit's service containers (not the lab shell: ./workshop/kit/shell.sh
# is that). With no command, a shell there.
#
#   ./workshop/kit/exec.sh spark /opt/spark/bin/spark-sql --version
#   ./workshop/kit/exec.sh flink-jobmanager
#
source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"
[ $# -gt 0 ] || die "usage: exec.sh <service> [command...] (for example: spark, flink-jobmanager, connect-iceberg)"
svc="$1"; shift
id="$(compose --profile "*" ps -q "$svc" 2>/dev/null | head -1)"
[ -n "$id" ] || die "the kit's $svc is not running: ./workshop/kit/up.sh <its profile>"
tty=(-i); [ -t 0 ] && [ $# -eq 0 ] && tty=(-it)
exec "$(engine_cmd)" exec "${tty[@]}" "$id" "${@:-bash}"
