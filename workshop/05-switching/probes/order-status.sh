#!/usr/bin/env bash
# A lag probe for module 2 (compare.sh lag runs it in the lab shell, with $PROBE set): order 103's
# status becomes the probe's name in Postgres, and Debezium carries the change to Kafka.
set -euo pipefail
PGPASSWORD=lab-pg psql -h postgres -U lab -d shop -qc "UPDATE orders SET status = '$PROBE', updated_at = now() WHERE id = 103"
