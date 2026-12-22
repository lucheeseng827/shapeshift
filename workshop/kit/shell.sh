#!/usr/bin/env bash
# A shell in the lab, in /lab (workshop/work on your machine). With arguments, runs them there.
#
#   ./workshop/kit/shell.sh
#   ./workshop/kit/shell.sh shapeshift --help
source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"
need_lab
if [ "$LAB_LOCAL" = 1 ]; then cd "$WORK_DIR"; WORKSHOP=$WORKSHOP_DIR exec "${@:-bash}"; fi
tty=(-i); [ -t 0 ] && tty=(-it)
exec "$(engine_cmd)" exec "${tty[@]}" -e WORKSHOP=/workshop shapeshift-lab "${@:-bash}"
