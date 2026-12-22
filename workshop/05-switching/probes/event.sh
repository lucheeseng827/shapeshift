#!/usr/bin/env bash
# A lag probe for module 4 (compare.sh lag runs it in the lab shell, with $PROBE set): one event,
# whose id is the probe's name, written to the `events` topic.
set -euo pipefail
printf '{"id": "%s", "user": "probe", "page": "/probe", "at": "%s"}\n' "$PROBE" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  | kcat -b kafka:9092 -P -t events
