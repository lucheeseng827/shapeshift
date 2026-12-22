#!/usr/bin/env bash
# Drop a table from the kit's Polaris, keeping its files (track 05.5): before a Flink job is
# submitted again into a table it alone fills. Run it in the lab shell, with the catalog's
# credentials loaded (. /lab/.polaris.env):
#
#   bash $T/drop.sh flink events
#
# Only the catalog's entry goes. Flink's own DROP TABLE asks the catalog to purge the files too,
# which the kit's Polaris refuses.
set -euo pipefail
[ $# -eq 2 ] || { echo "usage: drop.sh <namespace> <table>" >&2; exit 2; }
: "${SHAPESHIFT_CATALOG_CREDENTIAL:?load the catalog credentials first: . /lab/.polaris.env}"
P=${POLARIS:-http://polaris:8181}/api/catalog
token=$(curl -fsS "$P/v1/oauth/tokens" -d grant_type=client_credentials \
  --data-urlencode "client_id=${SHAPESHIFT_CATALOG_CREDENTIAL%%:*}" \
  --data-urlencode "client_secret=${SHAPESHIFT_CATALOG_CREDENTIAL#*:}" -d scope=PRINCIPAL_ROLE:ALL | jq -r .access_token)
code=$(curl -sS -o /tmp/drop.out -w '%{http_code}' -X DELETE -H "Authorization: Bearer $token" \
  "$P/v1/lake/namespaces/$1/tables/$2?purgeRequested=false")
case "$code" in
  2??) echo "lake.$1.$2 is dropped; its files stay" ;;
  404) echo "lake.$1.$2 is not there: nothing to drop" ;;
  *) echo "Polaris refused the drop ($code): $(jq -r '.error.message // .' /tmp/drop.out)" >&2; exit 1 ;;
esac
