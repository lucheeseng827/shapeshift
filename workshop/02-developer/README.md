# Track 02 — Developer: shaping the data (one day)

**Who:** you finished track 01, or you already know what `shape`, a spec and an Iceberg table
are. **You arrive asking:** "My sources are messier than a file of orders, and my tables live in
S3 and a catalog. How much of that does shapeshift handle?" **You leave with:** specs that pick,
type and fix columns; a drift policy chosen on purpose; filtered, partitioned and upserted
tables; tables on S3 and in a REST catalog; rows pulled from an API, a SOAP service, Postgres
over TLS and MySQL, a little at a time; and a script that reads what a run did.

| # | Module | Time |
|---|---|---|
| 1 | Columns: paths, types, coercion, transforms | 50 min |
| 2 | Schema drift: the five policies | 40 min |
| 3 | Rows and files: `where`, partitions, compression | 45 min |
| 4 | Upserts: `--merge-on`, `--run-id`, two writers | 50 min |
| 5 | Iceberg on S3 | 25 min |
| 6 | A REST catalog, and tables other engines made | 50 min |
| 7 | Pulled sources: HTTP, SOAP, Postgres, MySQL | 75 min |
| 8 | Scripting: `--summary-json`, `cost` | 25 min |

## Before you start

This track uses four more kit services: an S3 stand-in, Apache Polaris (a REST catalog), a stub
shop API (REST and SOAP), and Postgres and MySQL holding the same small `shop` database.

```bash
./workshop/kit/up.sh s3 catalog api db    # about 3 GB; also provisions Polaris
./workshop/kit/shell.sh
```

In the lab shell, as in track 01:

```sh
# in the lab shell
T=$WORKSHOP/02-developer
D=$T/data
```

Check a module with `./workshop/02-developer/verify.sh <module>`. `--run` resets the work
directory, the catalog's `shop` tables and the stub API before running the README.

## Module 1 — Columns: paths, types, coercion, transforms

[`signups.spec.yaml`](signups.spec.yaml) picks every column by hand. Read it beside
`$D/signups.jsonl`, then run it:

```sh
# in the lab shell
shapeshift shape -s $T/signups.spec.yaml -i $D/signups.jsonl
duck "SELECT id, name, email, plan, price_cents, first_sku, signed_up, trial_ends, last_seen, coupon, adjust FROM 'signups.parquet' ORDER BY id"
```

What each column shows:

- **`from` is a path.** `user.name` descends into an object; `$.user.email` is the same with
  JSONPath's prefix; `items.0.sku` indexes an array; `$` alone is the whole record (`raw`). A
  path that does not resolve is null, never an error. Without `from`, the column's `name` is the
  path.
- **`type` is one of eight:** `bool`, `int64`, `float64`, `string`, `date`, `timestamp`, `json`, `binary` (bytes, given as base64).
  `json` keeps any nested value as JSON text and never fails.
- **Coercion** turns the value into the type. `"101"` and `103.0` are both the integer 101 and
  103; `12.50` would not be. A timestamp's offset is applied and then dropped (`+08:00` became
  01:15 UTC). An integer is **epoch-days** for a `date` (20800 is 2026-12-13) and
  **epoch-milliseconds** for a `timestamp`. A zone-less timestamp is read as UTC.
- **A `transform` runs before coercion**, and passes through any value it does not apply to:
  `trim`, `lowercase`, `uppercase`, `dollars_to_cents` (12.5 → 1250), `abs`, `empty_to_null`
  (`""` → null; `"  "` is not empty, so Linus's coupon stays), `to_string`, `json_encode`. One
  transform a column.

`schema: strict` writes only these columns, and **any** value that will not coerce stops the run.
Three more signups arrive, each wrong in its own way:

```sh
# in the lab shell — this one fails on purpose
shapeshift shape -s $T/signups.spec.yaml -i $D/signups-bad.jsonl -o bad.parquet
```

```text
Error: record error: column `price_cents`: string "19.99" is not an int64
```

`dollars_to_cents` works on numbers; `"19.99"` is a string, so it reached coercion unchanged.
In **lenient** mode (`schema: infer`) the same rows load: a bad optional value becomes null and
is reported, and a bad **required** value rejects its row into the sidecar.

```sh
# in the lab shell
sed 's/^schema: strict .*/schema: infer/' $T/signups.spec.yaml > lenient.yaml
shapeshift shape -s lenient.yaml -i $D/signups-bad.jsonl -o lenient.parquet
cat lenient.parquet.rejects.jsonl
```

`106.5` is not an integer, and `id` is required: that row is rejected. `"yesterday"` is no
timestamp, and `signed_up` is optional: it is written as null.

**Checkpoint 1:** `signups.parquet` has 4 rows (`price_cents` 1250 for Ada); `lenient.parquet`
has 2, and its sidecar names `id`.

## Module 2 — Schema drift: the five policies

Sources change under you. `$D/signups-v2.jsonl` has two fields your spec has never heard of:
`referrer`, and a nested `user.country`. A **drift** is such a field, or a column whose values
stopped coercing. What a run does about it is a policy: `ignore`, `warn` (the default),
`rescue`, `quarantine` or `error`.

First, take the `raw` column out of the spec: it reads the whole record (`from: $`), so every
field counts as read and nothing can drift.

```sh
# in the lab shell
grep -v 'name: raw' $T/signups.spec.yaml > core.yaml
shapeshift shape -s core.yaml -i $D/signups-v2.jsonl -o d-warn.parquet
```

`warn` writes every row as it would have, and says what the spec drops, with a paste-ready
`columns:` block. The full report is `d-warn.parquet.drift.json`.

```sh
# in the lab shell
shapeshift shape -s core.yaml -i $D/signups-v2.jsonl -o d-rescue.parquet --on-drift rescue
duck "SELECT id, _rescued FROM 'd-rescue.parquet' ORDER BY id"
shapeshift shape -s core.yaml -i $D/signups-v2.jsonl -o d-extras.parquet --on-drift rescue --rescue-column extras
shapeshift shape -s core.yaml -i $D/signups-v2.jsonl -o d-quarantine.parquet --on-drift quarantine
cat d-quarantine.parquet.rejects.jsonl
shapeshift shape -s core.yaml -i $D/signups-v2.jsonl -o d-ignore.parquet --on-drift ignore
```

- `rescue` keeps what the schema drops in a JSON column (`_rescued`, or `--rescue-column`).
- `quarantine` writes only the rows that fit, and rejects the others into the sidecar.
- `ignore` does not look at all: the fastest, and blind.
- `error` fails the run at the first drift:

```sh
# in the lab shell — this one fails on purpose
shapeshift shape -s core.yaml -i $D/signups-v2.jsonl -o d-error.parquet --on-drift error
```

A failed run never finishes its output: `d-error.parquet` has no footer, and no reader opens it.
Delete it.

In a spec the policy is a block of its own:

```yaml
drift:
  policy: rescue          # ignore | warn | rescue | quarantine | error
  rescue_column: _rescued
  max_examples: 3         # example values per field in the report
```

**Keeping a new field** is an edit: add it to `columns:`. On an Iceberg table that adds a
column, which an append allows (older rows read it as null):

```sh
# in the lab shell
sed 's|format: parquet, path: signups.parquet|format: iceberg, path: tables/signups|' core.yaml > core-ice.yaml
shapeshift shape -s core-ice.yaml -i $D/signups.jsonl
printf '  - { name: referrer, type: string }\n' >> core-ice.yaml
shapeshift shape -s core-ice.yaml -i $D/signups-v2.jsonl --append
shapeshift inspect tables/signups
```

**Checkpoint 2:** `d-rescue.parquet` holds `newsletter` in `_rescued`; `d-quarantine.parquet`
has 1 row; `tables/signups` has 7 rows and a `referrer` column.

## Module 3 — Rows and files: `where`, partitions, compression

`$D/events.jsonl` mixes three kinds of record: payments, refunds and heartbeats. A table should
hold one kind. `where` keeps the records it is true for, **before** shaping, and counts the rest
as `filtered` (not rejected):

```sh
# in the lab shell
shapeshift shape -i $D/events.jsonl -o payments.parquet --where "kind = 'payment'"
shapeshift shape -i $D/events.jsonl -o paid.parquet --where "kind = 'payment' and status = 200"
```

It is SQL's `WHERE`: `=`, `!=`, `<`, `>=`, `in (...)`, `is null`, `and`, `or`, `not`, strings in
single quotes, paths as in `from`. And SQL's nulls: the payment with no `status` is dropped by
`status = 200`, and by `status != 200` too (`or status is null` keeps it). One payment has
`"status": "200"`, a string: comparing it with a number is never true, and the run says so:

```text
note: in 1 record(s) `where` compared values of different kinds, which is never true; the first: `status = 200` compares a string with a number, which is never true
```

A mistake in the expression stops the run before anything is read, pointing at it:

```sh
# in the lab shell — this one fails on purpose
shapeshift shape -i $D/events.jsonl -o x.parquet --where "kind == 'payment'"
```

`infer --where` proposes a spec for the kept records only, and writes the filter into it:

```sh
# in the lab shell
shapeshift infer -i $D/events.jsonl --where "kind = 'payment'" | head -3
```

**Partitions** split an Iceberg table's files by a column's value, or by a transform of it, so a
query on that column reads only what it needs. `--partition-by` (in a spec, `output.partition_by`)
takes columns and `year(...)`, `month(...)`, `day(...)`, `hour(...)`, `bucket(N, ...)`,
`truncate(W, ...)`:

```sh
# in the lab shell
shapeshift shape -i $D/events.jsonl -o tables/payments --to iceberg --where "kind = 'payment'" --partition-by "day(at),region"
find tables/payments/data -type d | sort
shapeshift shape -i $D/events.jsonl -o tables/hashed --to iceberg --partition-by "bucket(4, id),truncate(2, region)"
```

Partition on something with few values (a day, a region); a partition per user makes a file per
user.

**Rebuilding a day.** A daily job that loads a day again, corrected, should replace that day and
leave the others alone: neither an append (the day twice) nor a full replace (the other days
gone). `output.overwrite: partitions` replaces the partitions a run writes rows to and keeps
every other partition as it was, in one Iceberg `overwrite` snapshot.
[`payments-by-day.spec.yaml`](payments-by-day.spec.yaml) partitions the payments by `day(at)`;
`$D/payments-nov01.jsonl` is 1 November again, as the payment provider corrected it:

```sh
# in the lab shell
shapeshift shape -s $T/payments-by-day.spec.yaml -i $D/events.jsonl 2>&1 | grep rows_in
shapeshift shape -s $T/payments-by-day.spec.yaml -i $D/payments-nov01.jsonl 2>&1 | grep overwrote
duck "SELECT id, region, status FROM iceberg_scan('tables/by_day') ORDER BY id"
```

```text
rows_in=10 rows_out=7 filtered=3 rejected=0 parse_errors=0 row_groups=1 bytes=7366
overwrote 1 partition(s): 1 data file(s) of 3 row(s) removed, with 0 delete file(s); 2 data file(s) elsewhere kept
1|eu|200
3|eu|200
4|apac|200
5|us|
6|eu|200
8|apac|200
```

1 November now holds exactly what the second run wrote: payment 3 is paid, and payment 2, which
the correction no longer lists, is gone with the rest of that day's file. 2 and 3 November are
as they were. A run with no rows writes no partition and removes nothing. It is refused with
`merge_on`, a change feed or a pulled source, and an unpartitioned table is one partition.

**Compression** (`--compression`; in a spec `output.compression`) is per Parquet page: `snappy`
(the default), `zstd` (smaller, in a build with the
`zstd` feature, which the lab has; the release binary does not) or `uncompressed`.
`options.row_group_rows` sets how many rows a row group holds (50,000 by default), which is also
how many a run keeps in memory:

```sh
# in the lab shell
shapeshift shape -i $D/events.jsonl -o z.parquet --compression zstd
duck "SELECT DISTINCT compression FROM parquet_metadata('z.parquet')"
printf 'dataset: events\noutput: { format: parquet, path: small-groups.parquet }\noptions: { row_group_rows: 3 }\n' > rg.yaml
shapeshift shape -s rg.yaml -i $D/events.jsonl
shapeshift inspect small-groups.parquet
```

On ten rows zstd's file is no smaller than uncompressed: a codec pays off on volume, so measure
on your own data.

**Checkpoint 3:** `payments.parquet` has 7 rows, `paid.parquet` 4; `tables/payments` has 7 rows
in day/region directories; `tables/by_day` has 6, two of them on 1 November; `z.parquet` is ZSTD;
`small-groups.parquet` has 4 row groups.

## Module 4 — Upserts: `--merge-on`, `--run-id`, two writers

An append keeps one row per **version** of an order; a merge keeps one per **key**. Monday's
orders, then Tuesday's: order 1 is paid, order 4 arrives twice, and one row has no id at all.

```sh
# in the lab shell
shapeshift shape -i $D/orders-mon.jsonl -o tables/orders --to iceberg --merge-on id
shapeshift shape -i $D/orders-tue.jsonl -o tables/orders --to iceberg --merge-on id
shapeshift inspect tables/orders
duck "SELECT id, status FROM iceberg_scan('tables/orders') ORDER BY id"
```

```text
merged on (id): 2 key(s) — 1 updated, 1 inserted; 1 prior row(s) replaced
  1 earlier occurrence(s) of a repeated key in the input were dropped (the last one wins)
  warning: 1 row(s) have a null key — appended, but they match nothing and can never be updated by a later merge
```

A replaced row is removed with an Iceberg **position delete**, a small file every reader applies;
`inspect` shows how many rows they hide (`compact`, in track 04, pays them back). Keys may be
several columns (`--merge-on region,id`; in a spec `output.merge_on`) of integer, string, date,
timestamp or bool type, never a float:

```sh
# in the lab shell — this one fails on purpose
shapeshift shape -i $D/orders-tue.jsonl -o tables/by-amount --to iceberg --merge-on amount
```

**Retries.** An orchestrator may run the same job twice: a retry, or a second worker taking over
from one that went quiet. Name the run, and the table keeps it once:

```sh
# in the lab shell
shapeshift shape -i $D/orders-tue.jsonl -o tables/daily --to iceberg --append --run-id nightly-2026-11-03
shapeshift shape -i $D/orders-tue.jsonl -o tables/daily --to iceberg --append --run-id nightly-2026-11-03
```

```text
run `nightly-2026-11-03` is already in tables/daily: an earlier attempt committed snapshot … (sequence number 1). Nothing was read or written.
```

**Two writers.** A commit succeeds only if no other writer committed since the version it built
on. Here a slow merge of 500,000 orders starts, and once it is under way a quick one starts too.
The quick one commits while the slow one is still shaping, so the slow one finds the table has
moved on and is refused, with nothing of it published:

```sh
# in the lab shell
seq 1 500000 | awk '{printf "{\"id\": %d, \"region\": \"eu\", \"status\": \"paid\", \"amount\": 1.0, \"updated_at\": \"2026-11-04T00:00:00Z\"}\n", $1}' > big.jsonl
( rc=0; shapeshift shape -i big.jsonl -o tables/orders --to iceberg --merge-on id > slow.log 2>&1 || rc=$?; echo "slow: exit $rc" >> slow.log ) &
sleep 1   # the slow writer has loaded the table's current version and is shaping
( rc=0; shapeshift shape -i $D/orders-tue.jsonl -o tables/orders --to iceberg --merge-on id > quick.log 2>&1 || rc=$?; echo "quick: exit $rc" >> quick.log ) &
wait
tail -n 2 slow.log quick.log
```

```text
Error: commit conflict: another writer committed version 4 of the table while this one ran; nothing of this write was published, and its files were removed. Run it again
slow: exit 75
```

Timing decides who loses, not the order the writers start in: whichever commits second, having
built on a version that is no longer current, is refused. On a machine fast enough for the slow
merge to finish within that second, both succeed one after the other (no race happened): try
again with more rows.

Exit status **75** means exactly that: run it again. Anything else is another failure. A retry
loop that knows the difference:

```sh
# in the lab shell
until shapeshift shape -i big.jsonl -o tables/orders --to iceberg --merge-on id; do
  [ $? -eq 75 ] || exit 1; echo "another writer won; again"
done
```

**Checkpoint 4:** `tables/orders` holds keys 1 to 500,000, once each, and order 1 is `paid`. It also
holds a row with no id for every Tuesday load that committed (a null key matches nothing, so each
load appends its own); `tables/daily` has one snapshot.

## Module 5 — Iceberg on S3

An output that is a URL goes to an object store: `s3://`, `gs://` (Google Cloud Storage) or
`az://` (Azure Blob), in a build with the `object_store` feature. Credentials and the endpoint
come from the environment, as the cloud's own tools read them. The lab sets them for the kit's S3
stand-in (try `env | grep AWS_`); against AWS you would set `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY` and `AWS_REGION`, and no endpoint.

```sh
# in the lab shell
shapeshift shape -i $D/orders-mon.jsonl -o s3://lake/orders --to iceberg --merge-on id
shapeshift shape -i $D/orders-tue.jsonl -o s3://lake/orders --to iceberg --merge-on id
shapeshift inspect s3://lake/orders
duck "SELECT count(*) FROM iceberg_scan('s3://lake/orders')"
```

Everything from module 4 works the same on a store: a merge reads only the key columns of the
files it must, eight at a time; the commit guard is a conditional write, so two writers are as
safe as on disk. The rejects sidecar and drift report are written **locally**, beside where you
ran it (`orders.rejects.jsonl` here), not in the bucket.

The kit's S3 accepts any key. Real S3 does not: a wrong key fails the run naming the request,
never printing the key.

**Checkpoint 5:** `s3://lake/orders` has 5 live rows.

## Module 6 — A REST catalog, and tables other engines made

A **catalog** keeps the list of tables and decides each one's current version: Spark, Trino,
Flink and DuckDB all find tables through it. shapeshift commits through an Iceberg REST catalog
(Polaris here; Lakekeeper, Nessie, Unity and the clouds' own speak the same protocol). The
catalog names where the files go, and is the commit point.

The kit made a principal for you; its credentials are in `/lab/.polaris.env`. Like every
credential, they go in the **environment**, never in a spec:

```sh
# in the lab shell
. /lab/.polaris.env
env | grep SHAPESHIFT_CATALOG_SCOPE
C="--catalog http://polaris:8181/api/catalog --warehouse lake"
```

`--catalog` is the catalog's URL, `--warehouse` which of its warehouses, `--table` a
`<namespace>.<name>`. Credentials over plain http to another machine are refused:

```sh
# in the lab shell — this one fails on purpose
shapeshift shape -i $D/orders-mon.jsonl $C --table shop.orders --merge-on id
```

```text
Error: spec error: refusing to send catalog credentials over plain http to polaris:8181, where anyone on the path could read them: use https (only on a network trusted on its own terms, --insecure-catalog allows it)
```

The kit's network is such a network, so `--insecure-catalog` (it warns, every run). In
production the catalog is https, and the flag stays off.

```sh
# in the lab shell
C="$C --insecure-catalog"
shapeshift shape -i $D/orders-mon.jsonl $C --table shop.orders --merge-on id
shapeshift shape -i $D/orders-tue.jsonl $C --table shop.orders --merge-on id
duck "SELECT id, status FROM lake.shop.orders ORDER BY id"
```

(`duck` attaches the catalog as `lake` when the credentials are set.) A table the catalog lacks
is created; one that holds data takes `--append` or `--merge-on`. An append another writer beat
to the commit is rebuilt on the new head and committed again; a merge is refused (exit 75).

In a spec the same is `output: { format: iceberg, catalog: { uri: http://polaris:8181/api/catalog,
table: shop.orders, warehouse: lake } }`, with no `path`: the spec's `catalog` names the table,
the environment holds the credentials. The console browses a catalog too, read-only:
`shapeshift serve --catalog http://polaris:8181/api/catalog --warehouse lake --insecure-catalog`
adds a Catalog page listing its namespaces, tables and snapshots.

**A table another engine made.** DuckDB creates a table and writes a row; shapeshift appends to
it and upserts into it; DuckDB writes again. (DuckDB does not create directories on a local
warehouse, so make them first; an object store has none to make.)

```sh
# in the lab shell
mkdir -p /warehouse/lake/shop/fx/data /warehouse/lake/shop/fx/metadata
duck "CREATE TABLE lake.shop.fx (currency VARCHAR, per_usd DOUBLE)"
duck "INSERT INTO lake.shop.fx VALUES ('GBP', 0.79)"
printf '{"currency": "EUR", "per_usd": 0.92}\n' > eur.jsonl
shapeshift shape -i eur.jsonl $C --table shop.fx --append
printf '{"currency": "GBP", "per_usd": 0.80}\n' > gbp.jsonl
shapeshift shape -i gbp.jsonl $C --table shop.fx --merge-on currency
duck "INSERT INTO lake.shop.fx VALUES ('MYR', 4.46)"
duck "SELECT * FROM lake.shop.fx ORDER BY 1"
```

**Register a table you already have.** A table written to a directory records absolute paths, so
a copy still names the original. `relocate` re-anchors a copied or moved table where it now is,
and `--catalog --table` registers it in the same run:

```sh
# in the lab shell
shapeshift shape -i $D/orders-mon.jsonl -o tables/legacy --to iceberg
cp -r tables/legacy /warehouse/lake/shop/legacy
shapeshift relocate /warehouse/lake/shop/legacy --dry-run
shapeshift relocate /warehouse/lake/shop/legacy --copy $C --table shop.legacy
duck "SELECT count(*) FROM lake.shop.legacy"
```

The dry run asks the question only you can answer: the original still answers at its old place,
so is this a copy (`--copy`: both live on, the copy gets its own identity) or a move (`--moved`:
the original is being retired)? Track 04 covers `relocate` on its own.

**Checkpoint 6:** `lake.shop.orders` has 5 rows with order 1 `paid`; `lake.shop.fx` has 3
currencies, GBP at 0.80; `lake.shop.legacy` has 3 rows.

## Module 7 — Pulled sources: HTTP, SOAP, Postgres, MySQL

So far a file arrived and shapeshift read it. A **pulled source** is read by shapeshift itself,
a little at a time: an HTTP endpoint (`http` feature), a SOAP service, a MySQL or Postgres table
or query (`mysql`, `postgres` features). Each run reads what is new since the last, and the
**table is the checkpoint**: the position is written in the snapshot the rows commit in. No
state file; a failed run commits neither rows nor position.

Start the stub shop from its seed:

```sh
# in the lab shell
curl -s -X POST api:8080/admin/reset
```

**One request, no spec.** `--from` a URL reads its JSON body as the records; `--records` says
where they are in it:

```sh
# in the lab shell
shapeshift shape --from http://api:8080/v1/public/rates --records data -o rates.parquet
```

**An endpoint, incrementally.** [`api-orders.spec.yaml`](api-orders.spec.yaml) reads the orders
endpoint: a bearer token named by `auth` (the **variable**, never the value), the records at
`data.items`, the next page's URL at `links.next`, and `incremental`: send the position as
`updated_since`, read the cursor from `updated_at`, records arrive in ascending order with `id`
breaking ties. Every run needs `merge_on` (or a strictly growing cursor), because records at the
position are read again on purpose.

```sh
# in the lab shell — this one fails on purpose
shapeshift shape -s $T/api-orders.spec.yaml
```

```text
Error: spec error: `source.http.auth.bearer_env` names the environment variable ORDERS_API_TOKEN, which is not set (or is empty)
```

```sh
# in the lab shell
export ORDERS_API_TOKEN=lab-api-token
```

```sh
# in the lab shell — this one fails on purpose
shapeshift shape -s $T/api-orders.spec.yaml
```

```text
Error: source error: http://api:8080/v1/orders is plain http to another machine, and the request carries a credential, which anyone on the way could read: use https, or pass --insecure-source to send it anyway
```

A credential goes over https, or over plain http only to this machine. The kit's API is another
container on a private network, so `--insecure-source` (it warns). Read it in bounded runs of two
records, as a cron job taking small bites would:

```sh
# in the lab shell
for i in 1 2 3 4 5; do shapeshift shape -s $T/api-orders.spec.yaml --insecure-source --max-records 2 2>&1 | grep 'source http'; done
```

```text
  source http: 2 new, 0 re-read, 0 already read; position none → {"after":2,"inside":"2026-11-01T09:00:00Z"} (stopped at a bound: the next run goes on from there)
  ...
  source http: 0 new, 1 re-read, 0 already read; position {"at":"2026-11-01T13:45:00Z"} → {"at":"2026-11-01T13:45:00Z"} (nothing new)
```

Three orders share 09:00: with the `id` tiebreak a run can stop inside that group
(`"inside"`, `"after": 2`) and the next starts after order 2. `--max-pages` and `--max-wait 30s`
bound a run the same way; bounds count new records only. Now the shop takes a new order and
changes an old one:

```sh
# in the lab shell
curl -s -X POST api:8080/admin/orders -d '[{"id": 8, "customer": "Hedy", "amount": 5.75}, {"id": 2, "status": "paid"}]'
shapeshift shape -s $T/api-orders.spec.yaml --insecure-source --max-pages 10 2>&1 | grep 'source http\|merged'
```

Two new (stamped now), and the one at the position re-read: merged onto themselves.

**Hold a run to known hosts.** A spec names where it connects; a runner that runs other
people's specs can hold every run to a list of its own, checked on the first URL, each page and
each redirect:

```sh
# in the lab shell — this one fails on purpose
shapeshift shape -s $T/api-orders.spec.yaml --insecure-source --source-hosts api.example.com
```

```sh
# in the lab shell
shapeshift shape -s $T/api-orders.spec.yaml --insecure-source --source-hosts api:8080 --max-wait 30s
```

Other `source.http` fields: `method` and `body` (a POST), `headers` and `query` (anything but a
credential, which is refused by name), `timeout`, `retries` (429 and 5xx, honouring
`Retry-After`), `allow_other_origins` (follow a link to another origin, without the credential),
`format` (a body of JSON, JSON Lines, CSV, TSV or XML), and four paging styles: `next`, `link`
(the `Link` header), `page`/`size`, `offset`/`limit`, `cursor`/`cursor_param`.

**A SOAP service.** [`soap-orders.spec.yaml`](soap-orders.spec.yaml) reads the same orders from
the shop's SOAP endpoint: an envelope built around `body_template` (each `{{name}}` filled from
the paging and cursor parameters), a WS-Security username token from two variables, the response
read as XML at `source.xml.record`, attributes as `@id`. A fault fails the run with its text:

```sh
# in the lab shell — this one fails on purpose
SHOP_SOAP_USER=lab-soap SHOP_SOAP_PASSWORD=wrong shapeshift shape -s $T/soap-orders.spec.yaml --insecure-source
```

```sh
# in the lab shell
export SHOP_SOAP_USER=lab-soap SHOP_SOAP_PASSWORD=lab-soap-password
shapeshift shape -s $T/soap-orders.spec.yaml --insecure-source
duck "SELECT id, customer, amount FROM iceberg_scan('tables/soap_orders') ORDER BY id LIMIT 3"
```

**Postgres, over TLS.** A database off this machine needs TLS. The kit's Postgres has a
certificate from the kit's own CA, which [`pg-orders.spec.yaml`](pg-orders.spec.yaml) names in
`ca_file`. The password comes from `SHAPESHIFT_POSTGRES_PASSWORD` (or a file named by
`SHAPESHIFT_POSTGRES_PASSWORD_FILE`), never the URL.

```sh
# in the lab shell
export SHAPESHIFT_POSTGRES_PASSWORD=lab-pg
grep -v ca_file $T/pg-orders.spec.yaml > pg-no-ca.yaml
```

```sh
# in the lab shell — this one fails on purpose
shapeshift shape -s pg-no-ca.yaml
```

```text
Error: source error: source error: postgres: error performing TLS handshake
```

Without `ca_file` the certificate is checked against the public roots, and no public CA signed
the kit's. With it:

```sh
# in the lab shell
shapeshift shape -s $T/pg-orders.spec.yaml 2>&1 | grep 'source postgres\|merged'
PGPASSWORD=lab-pg psql "host=postgres user=lab dbname=shop sslmode=require" -qc "INSERT INTO orders VALUES (105, 2, 8.00, 'paid', now()) ON CONFLICT (id) DO UPDATE SET status = 'paid', updated_at = now(); UPDATE orders SET status = 'paid', updated_at = now() WHERE id = 102"
shapeshift shape -s $T/pg-orders.spec.yaml 2>&1 | grep 'source postgres\|merged'
```

A table is read by its `cursor` and primary key, in one consistent snapshot, streaming. A row
whose `updated_at` is set when it is written but whose transaction commits later can land behind
the position: `lookback` (5 minutes here) re-reads that far back. Set it to your longest
transaction plus clock skew; there is no default. A hard `DELETE` is invisible to a query (track
03's change feeds carry deletes).

A **query** instead of a table, from the command line: `:cursor` is the lower bound, and the
first run needs `--start`:

```sh
# in the lab shell
shapeshift shape --from postgres://lab@postgres/shop --query "SELECT id, amount::float8 AS amount, updated_at FROM orders WHERE updated_at >= :cursor ORDER BY updated_at" --watermark updated_at --start 2026-01-01 --merge-on id --to iceberg -o tables/pg_query --insecure-source
```

(`--insecure-source` here connects without TLS, which the kit's Postgres also accepts. The spec
file is the better habit.)

**MySQL** is the same, with `SHAPESHIFT_MYSQL_PASSWORD`. `--source-table` and `--watermark` are
the spec's `table` and `cursor`:

```sh
# in the lab shell
export SHAPESHIFT_MYSQL_PASSWORD=lab-my
shapeshift shape --from mysql://lab@mysql/shop --source-table orders --watermark updated_at --merge-on id --to iceberg -o tables/my_orders --insecure-source
duck "SELECT id, amount, updated_at FROM iceberg_scan('tables/my_orders') ORDER BY id"
```

A `DECIMAL` (and Postgres's `numeric`) arrives as exact text, `12.50`: declare the column's type
if you want a number. Other source fields: `tiebreak` (a query's unique column), `strict` (a
cursor that only grows: no replay), `max_tie`, `start`.

**The fields, in one place.** `source.http`: `url`, `method`, `body`, `headers`, `query`, `auth`
(`bearer_env`, `basic_env`, `header_env`, `query_env`), `format`, `records`, `paging`,
`incremental` (`param`, `from`, `order`, `tiebreak`, `lookback`, `strict`), `soap`, `timeout`,
`allow_other_origins`, `retries`; `soap` takes `body_template`, `action`, `version` (`1.1` or
`1.2`), `username_env` and `password_env`. `source.mysql` and `source.postgres`: `url`, `query` or
`table`, `cursor`, `start`, `tiebreak`, `lookback`, `strict`, `max_tie`, `ca_file`.

**In the console.** `shapeshift serve --allow-sources` lets the console's datasets pull from the
sources their specs name; without it a dataset with a `source.http`, `source.mysql` or
`source.postgres` is refused, since the console has no login and a spec names hosts and the
variables whose values go there.

**Checkpoint 7:** `tables/api_orders` has 8 orders; `tables/soap_orders` 8; `tables/pg_orders`
5 with order 102 `paid`; `tables/my_orders` 4.

## Module 8 — Scripting: `--summary-json`, `cost`

A script should not parse prose. `--summary-json` prints one JSON document instead of the report
(`summary_version: 1` is the contract), on success and on failure, with the exit status as
usual:

```sh
# in the lab shell
shapeshift shape -i $D/orders-tue.jsonl -o tables/scripted --to iceberg --merge-on id --summary-json > run.json
jq -c '{ok, rows, inserted: .merge.keys_inserted, snapshot: .table.snapshot_id}' run.json
```

```sh
# in the lab shell — this one fails on purpose
shapeshift shape -i missing.jsonl -o x.parquet --summary-json > failed.json
```

```sh
# in the lab shell
jq -c '{ok, error}' failed.json
```

Snapshot ids are strings (64-bit numbers overflow JavaScript). `compact`, `expire` and
`relocate` take it too.

`--pipeline` (`auto`, `on`, `off`) overlaps compressing one row group with shaping the next, on a
second thread. It is on by default and never changes the output; `--pipeline off` is for a
machine with one core to spare.

**What a managed connector would have cost.** Vendors bill by monthly active rows (MAR).
`cost` puts your plan's price against what running shapeshift cost you; it never guesses a price:

```sh
# in the lab shell
shapeshift cost --rows 50000000 --vendor-per-million 600 --self-host-cost 2
shapeshift cost --input $D/events.jsonl --vendor-per-million 600 --self-host-cost 0.01
shapeshift cost -i $WORKSHOP/01-beginner/data/orders.csv --format csv --delimiter , --vendor-per-million 600
```

`--input` counts a file's parseable records, with the same reading flags as `shape` (`--format`,
`--delimiter`, `--no-header`, `--columns`, `--all-strings`, `--xml-record`). A small job can come
out negative; it says so.

**Checkpoint 8:** `run.json` says `ok: true`; `failed.json` says `ok: false`.

## Errors you will meet

| You see | Why | Fix |
|---|---|---|
| ``column `x`: string "19.99" is not an int64`` | strict mode, and a value that will not coerce | fix the data, a transform, or use lenient mode |
| `schema drift: record N: new field` | `--on-drift error` | add the field to `columns:`, or pick another policy |
| ``use `=`, not `==` `` | `where` is SQL | the operator it names |
| `a floating-point value is not a reliable key` | `--merge-on` a float | key on an id, a string or a date |
| `commit conflict … Run it again` (exit 75) | another writer committed first | run it again; nothing was published |
| `refusing to send catalog credentials over plain http` | the catalog is http and not this machine | https; `--insecure-catalog` on a network you trust |
| `names the environment variable X, which is not set` | a spec names a credential's variable | `export X=…` |
| `plain http to another machine, and the request carries a credential` | as it says | https; `--insecure-source` on a network you trust |
| `postgres: error performing TLS handshake` | the server's certificate is not signed by a CA it trusts | `ca_file` in the spec |
| `postgres: invalid configuration` | `SHAPESHIFT_POSTGRES_PASSWORD` is not set | set it |
| `which this run may not reach … (--source-hosts)` | the host is not on the run's list | add it, or fix the spec |
| `answered a SOAP fault: …` | the service refused the request | what the fault string says |

## Next

Track 03 turns sources into streams: change feeds from Debezium, changelogs, incremental pulls
on a schedule, and records pushed to the console.
