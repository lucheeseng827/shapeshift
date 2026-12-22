#!/usr/bin/env bash
# Provision the kit's Polaris for track 02.6, from inside the lab shell (up.sh runs it when the
# `catalog` profile starts): a catalog `lake` keeping its tables under /warehouse/lake, a
# principal `lab` allowed to manage its content, and a namespace `shop`. The principal's
# credentials go to /lab/.polaris.env, for `source /lab/.polaris.env`. Running it again keeps
# what exists; a lost credential file is replaced by making the principal again (only a principal
# may rotate its own secret, and that needs the secret that was lost).
set -euo pipefail
P=${POLARIS:-http://polaris:8181}
M=$P/api/management/v1
J='Content-Type: application/json'

READY=${P%:*}:8182/q/health/ready
for _ in $(seq 1 120); do curl -fsS -o /dev/null "$READY" 2>/dev/null && break; sleep 1; done
curl -fsS -o /dev/null "$READY" || { echo "Polaris did not become ready" >&2; exit 1; }

token() { # client_id client_secret
  curl -fsS "$P/api/catalog/v1/oauth/tokens" -d grant_type=client_credentials \
    --data-urlencode "client_id=$1" --data-urlencode "client_secret=$2" -d scope=PRINCIPAL_ROLE:ALL | jq -r .access_token
}
ROOT=$(token root lab-polaris-root)
A="Authorization: Bearer $ROOT"
# post <url> <json> — 201/200 or 409 (exists) are both fine.
post() { local c; c=$(curl -sS -o /tmp/polaris.out -w '%{http_code}' -X "${3:-POST}" -H "$A" -H "$J" "$1" -d "$2")
  case "$c" in 20?|409) ;; *) echo "Polaris refused ${3:-POST} $1 ($c): $(cat /tmp/polaris.out)" >&2; exit 1 ;; esac; }

mkdir -p /warehouse/lake
post "$M/catalogs" '{"catalog":{"name":"lake","type":"INTERNAL","properties":{"default-base-location":"file:///warehouse/lake"},
  "storageConfigInfo":{"storageType":"FILE","allowedLocations":["file:///warehouse/lake"]}}}'
post "$M/principal-roles" '{"principalRole":{"name":"lab_role"}}'
post "$M/catalogs/lake/catalog-roles" '{"catalogRole":{"name":"lake_admin"}}'
post "$M/catalogs/lake/catalog-roles/lake_admin/grants" '{"grant":{"type":"catalog","privilege":"CATALOG_MANAGE_CONTENT"}}' PUT
post "$M/principal-roles/lab_role/catalog-roles/lake" '{"catalogRole":{"name":"lake_admin"}}' PUT

# A credential file from an earlier Polaris (the kit was taken down, or Polaris restarted: it keeps
# no state) names a principal this one never issued. Keep the file only if its secret still works.
if [ -s /lab/.polaris.env ]; then
  # shellcheck disable=SC1091
  ( . /lab/.polaris.env && token "${SHAPESHIFT_CATALOG_CREDENTIAL%%:*}" "${SHAPESHIFT_CATALOG_CREDENTIAL#*:}" ) \
    >/dev/null 2>&1 || rm -f /lab/.polaris.env
fi
if [ ! -s /lab/.polaris.env ]; then
  code=$(curl -sS -o /tmp/polaris.out -w '%{http_code}' -H "$A" -H "$J" "$M/principals" \
    -d '{"principal":{"name":"lab"},"credentialRotationRequired":false}')
  case "$code" in
    201) ;;
    409) curl -fsS -o /dev/null -X DELETE -H "$A" "$M/principals/lab"
         curl -fsS -o /tmp/polaris.out -H "$A" -H "$J" "$M/principals" \
           -d '{"principal":{"name":"lab"},"credentialRotationRequired":false}' ;;
    *) echo "Polaris refused the principal ($code)" >&2; exit 1 ;;
  esac
  id=$(jq -r .credentials.clientId /tmp/polaris.out); secret=$(jq -r .credentials.clientSecret /tmp/polaris.out)
  printf 'export SHAPESHIFT_CATALOG_CREDENTIAL=%s:%s\nexport SHAPESHIFT_CATALOG_SCOPE=PRINCIPAL_ROLE:ALL\n' "$id" "$secret" > /lab/.polaris.env
  chmod 600 /lab/.polaris.env
fi
rm -f /tmp/polaris.out
post "$M/principals/lab/principal-roles" '{"principalRole":{"name":"lab_role"}}' PUT

# The namespace, with the principal's own token: proof its credentials work.
# shellcheck disable=SC1091
. /lab/.polaris.env
LAB=$(token "${SHAPESHIFT_CATALOG_CREDENTIAL%%:*}" "${SHAPESHIFT_CATALOG_CREDENTIAL#*:}")
code=$(curl -sS -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $LAB" -H "$J" \
  "$P/api/catalog/v1/lake/namespaces" -d '{"namespace":["shop"]}')
case "$code" in 200|409) ;; *) echo "the lab principal could not create the namespace ($code)" >&2; exit 1 ;; esac

# `polaris-init.sh reset`: drop every table in `shop` (and its files), so a module starts again.
if [ "${1:-}" = reset ]; then
  L="Authorization: Bearer $LAB"
  T=$P/api/catalog/v1/lake/namespaces/shop/tables
  # The inventory first, checked: a listing that fails must not lead to deleting files.
  listing=$(curl -fsS -H "$L" "$T") || { echo "Polaris: could not list lake.shop's tables" >&2; exit 1; }
  # An empty or malformed body is not an empty inventory: only a real `identifiers` array is.
  # Slurped, so an empty body is `[]` (length 0) and fails, as a body without the array does.
  jq -se 'length == 1 and (.[0].identifiers | type) == "array"' <<<"$listing" >/dev/null 2>&1 \
    || { echo "Polaris: the table list was empty or unreadable; no file was deleted" >&2; exit 1; }
  tables=$(jq -r '.identifiers[].name' <<<"$listing")
  # drop <table> [query] — 2xx dropped it, 404 says it is gone already; anything else is a failure.
  drop() { local c; c=$(curl -sS -o /dev/null -w '%{http_code}' -X DELETE -H "$L" "$T/$1${2:-}") || return 1
    case "$c" in 2??|404) return 0 ;; *) return 1 ;; esac; }
  for t in $tables; do
    # Purge drops the files too; a catalog that will not purge (its files gone already) is
    # dropped without, and the files are removed below.
    drop "$t" '?purgeRequested=true' || drop "$t" \
      || { echo "Polaris: could not drop lake.shop.$t; the warehouse cleanup was skipped (a purge before it may have removed its own table's files)" >&2; exit 1; }
  done
  rm -rf /warehouse/lake/shop/*
  echo "Polaris: every table in lake.shop dropped"
fi
echo "Polaris: catalog lake, namespace shop, principal lab (credentials in /lab/.polaris.env)"
