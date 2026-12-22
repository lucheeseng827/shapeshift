#!/usr/bin/env bash
# A shell with a Rust toolchain (track 04.6), in /lab (workshop/work on your machine), with the
# workspace read-only at /src. With arguments, runs them there. Start it with
# `./workshop/kit/up.sh rust`.
#
#   ./workshop/kit/rust.sh
#   ./workshop/kit/rust.sh cargo --version
source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"
"$(engine_cmd)" exec shapeshift-lab-rust true >/dev/null 2>&1 \
  || die "the Rust shell is not running: ./workshop/kit/up.sh rust"
tty=(-i); [ -t 0 ] && tty=(-it)
exec "$(engine_cmd)" exec "${tty[@]}" -e WORKSHOP=/src/workshop shapeshift-lab-rust "${@:-bash}"
