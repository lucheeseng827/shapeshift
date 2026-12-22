#!/usr/bin/env bash
# Start the lab kit: the lab shell always, plus the profiles named (s3, db, ...).
#
#   ./workshop/kit/up.sh            # track 01
#   ./workshop/kit/up.sh s3 db      # track 02
#
# The first run builds the lab shell from this repository (about ten minutes); later runs reuse
# it. SHAPESHIFT_LAB_IMAGE=<image> uses a prebuilt one instead.
source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"
mkdir -p "$WORK_DIR"
args=()
for p in "$@"; do args+=(--profile "$p"); done
step "starting the lab kit${*:+ with: $*}"
# The lab shell is built when its image is missing; LAB_REBUILD=1 rebuilds it from this checkout.
build=(); [ "${LAB_REBUILD:-0}" = 1 ] && build=(--build)
compose "${args[@]+"${args[@]}"}" up -d "${build[@]+"${build[@]}"}"
"$(engine_cmd)" exec shapeshift-lab shapeshift --version >&2
pass "the lab shell is up: run a line in it with ./workshop/kit/shell.sh"
for p in "$@"; do
  if [ "$p" = catalog ]; then
    step "provisioning Polaris"
    lab 'bash /workshop/kit/polaris-init.sh' >&2
  fi
done
