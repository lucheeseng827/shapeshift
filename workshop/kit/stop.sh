#!/usr/bin/env bash
# Stop some of the kit's services and keep the rest running, to free their memory. A stopped
# service keeps what it holds (Kafka its topics); ./workshop/kit/up.sh <profile> starts it again.
#
#   ./workshop/kit/stop.sh connect kafka
source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"
[ $# -gt 0 ] || die "usage: stop.sh <service>... (for example: connect kafka polaris)"
compose --profile '*' stop "$@"
