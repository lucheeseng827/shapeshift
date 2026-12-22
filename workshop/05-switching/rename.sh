#!/usr/bin/env bash
# Rename a table in the kit's Polaris, within its namespace (track 05.6): a cut-over moves a name
# from one table to another, and nothing else. Run it in the lab shell, with the catalog's
# credentials loaded (. /lab/.polaris.env):
#
#   bash $T/rename.sh prod orders orders_spark
#
# Readers that name the table find whichever table holds the name now; the files of both stay
# where they are. Polaris keeps a table's files under its namespace, so a rename stays in it.
set -euo pipefail
[ $# -eq 3 ] || { echo "usage: rename.sh <namespace> <from> <to>" >&2; exit 2; }
: "${SHAPESHIFT_CATALOG_CREDENTIAL:?load the catalog credentials first: . /lab/.polaris.env}"
P=${POLARIS:-http://polaris:8181}/api/catalog
token=$(curl -fsS "$P/v1/oauth/tokens" -d grant_type=client_credentials \
  --data-urlencode "client_id=${SHAPESHIFT_CATALOG_CREDENTIAL%%:*}" \
  --data-urlencode "client_secret=${SHAPESHIFT_CATALOG_CREDENTIAL#*:}" -d scope=PRINCIPAL_ROLE:ALL | jq -r .access_token)
body=$(jq -nc --arg ns "$1" --arg from "$2" --arg to "$3" \
  '{source: {namespace: [$ns], name: $from}, destination: {namespace: [$ns], name: $to}}')
code=$(curl -sS -o /tmp/rename.out -w '%{http_code}' -H "Authorization: Bearer $token" \
  -H 'Content-Type: application/json' "$P/v1/lake/tables/rename" -d "$body")
case "$code" in
  2??) echo "lake.$1.$2 is now lake.$1.$3" ;;
  *) echo "Polaris refused the rename ($code): $(jq -r '.error.message // .' /tmp/rename.out)" >&2; exit 1 ;;
esac
