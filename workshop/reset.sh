#!/usr/bin/env bash
# Empty the work directory, so a module starts from nothing. Deleted from inside the lab shell,
# because the files it wrote may belong to root on a Linux machine.
#
#   ./workshop/reset.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"
need_lab
lab 'find "${LAB_HOME:?}" -mindepth 1 -maxdepth 1 -exec rm -rf {} +' 2>/dev/null \
  || { [ "$LAB_LOCAL" = 1 ] && find "$WORK_DIR" -mindepth 1 -maxdepth 1 -exec rm -rf {} +; }
pass "workshop/work is empty"
