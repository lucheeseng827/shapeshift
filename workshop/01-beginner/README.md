# Track 01 — Beginner: a file to a table (half a day)

**Who:** anyone meeting shapeshift for the first time. **You arrive asking:** "I have JSON (or
CSV, or XML) files. How do they become a typed table that DuckDB, Spark or Trino reads?"
**You leave with:** a Parquet file and an Iceberg table built from the same orders, a spec you
wrote, a table with three snapshots, the reject sidecar read and understood, and the local
console running a dataset.

Six modules, each ending in a checkpoint that `verify.sh` checks:

| # | Module | Time |
|---|---|---|
| 1 | Install, and the lab shell | 15 min |
| 2 | A JSON Lines file to Parquet | 30 min |
| 3 | Iceberg: a table, appends, snapshots | 40 min |
| 4 | A spec: `infer`, edit, `--spec`; lenient and strict | 50 min |
| 5 | CSV, TSV, XML and JSON arrays; `convert` | 35 min |
| 6 | The local console | 30 min |

## Before you start

From the shapeshift directory (the repository root in the public mirror):

```bash
./workshop/preflight.sh       # tools, container engine, memory, ports
./workshop/kit/up.sh          # the lab shell; the first run builds it (about ten minutes)
./workshop/kit/shell.sh       # a shell inside it, in /lab
```

Every command below runs **in the lab shell**, in `/lab`. That directory is `workshop/work` on
your machine, so you can open what you write in your own editor too. The workshop itself is at
`$WORKSHOP` (read-only). Start each session in the lab shell with:

```sh
# in the lab shell
D=$WORKSHOP/01-beginner/data
```

Check a module with `./workshop/01-beginner/verify.sh <module>` from your machine (not the lab
shell), or every module with no argument. Start over with `./workshop/reset.sh`, which empties
`workshop/work`.

## Module 1 — Install, and the lab shell

shapeshift is one static binary. There are three ways to have it:

- **The release binary** (Linux x86-64 and arm64, macOS, Windows) from the
  [release page](https://github.com/lucheeseng827/shapeshift/releases): download, `chmod +x`,
  put it on your `PATH`. This is the **lean build**: files in, Parquet and Iceberg out, Snappy
  compression, nothing else linked.
- **The image**, the same lean build on `scratch`:
  `docker run --rm -i -v "$PWD:/data" mancube/shapeshift --help`.
- **A build with features**, from source:
  `cargo build --release -p shapeshift-cli --features "serve http mysql postgres object_store zstd"`.
  Each feature adds one thing: `serve` the console, `http` / `mysql` / `postgres` pulled
  sources, `object_store` S3, GCS, Azure and REST catalogs, `zstd` the zstd codec.

The lab shell is that last one, so every track works in it. Look around:

```sh
# in the lab shell
shapeshift --version
shapeshift --help
shapeshift shape --help | head -20
```

`--help` works on every subcommand. `-v` / `--verbose` (repeat it: `-vv`) logs more on standard
error, on any subcommand. Ten subcommands: `infer`, `shape`, `inspect`, `convert` and `serve`
are this track; `cost` is 02.8, `compact` / `expire` / `relocate` are track 04, and `mcp` is
04.5.

**Checkpoint 1:** `shapeshift --version` prints a version, and `shapeshift --help` lists `serve`
(a lean build would not).

## Module 2 — A JSON Lines file to Parquet

`$D/orders.jsonl` holds seven orders, one JSON object a line. Open it: an eighth line is not JSON at
all (a truncated export left it there), and the customer is a nested object.

```sh
# in the lab shell
shapeshift shape --input $D/orders.jsonl --output orders.parquet
```

```text
shaped `orders` → orders.parquet (Parquet)
rows_in=7 rows_out=7 rejected=0 parse_errors=1 row_groups=1 bytes=3060
malformed / rejected rows → orders.parquet.rejects.jsonl (1 parse, 0 shaped-out)
```

With no spec, shapeshift **inferred** the schema from the records. The bad line did not stop the
run: it was counted (`parse_errors=1`) and kept, raw, in the **rejects sidecar**:

```sh
# in the lab shell
cat orders.parquet.rejects.jsonl
shapeshift inspect orders.parquet
```

`inspect` reads only the file's footer: the rows, the row groups and the columns. Nested
`customer.name` became a dotted column, `items` (an array) became a JSON string, `day` a date
and `ordered_at` a timestamp. The dataset is named after the file (`orders`); `--dataset <name>`
names it otherwise.

Read it back with DuckDB. `duck` (in the lab shell) runs one SQL statement and prints the rows:

```sh
# in the lab shell
duck "SELECT id, \"customer.name\", amount, paid FROM 'orders.parquet' ORDER BY id"
```

A pipe works too: `-` is standard input, read once, so a pipe shapes exactly what the file would.
Name the dataset, because standard input has no file name:

```sh
# in the lab shell
cat $D/orders.jsonl | shapeshift shape -i - -o piped.parquet --dataset orders
```

**Checkpoint 2:** `orders.parquet` has 7 rows, and its sidecar holds line 5.

## Module 3 — Iceberg: a table, appends, snapshots

A Parquet file is one file. An **Iceberg table** is a directory of data files plus metadata that
records every version (a **snapshot**), so readers see a whole write or nothing, and you can look
back. shapeshift writes the table itself: no catalog server, no JVM.

```sh
# in the lab shell
shapeshift shape -i $D/orders.jsonl -o tables/orders --to iceberg
shapeshift inspect tables/orders
find tables/orders -type f | sort
```

Day 2's orders arrive. `--append` adds them as a new snapshot:

```sh
# in the lab shell
shapeshift shape -i $D/orders-day2.jsonl -o tables/orders --to iceberg --append
shapeshift inspect tables/orders
```

`total-records` is now 10, and there is a new column: one of day 2's customers is a `vip`.
**Columns may be added** by an append (older rows read it as null); they may not be dropped,
renamed or retyped.

DuckDB reads the current snapshot, and lists them all:

```sh
# in the lab shell
duck "SELECT count(*), count(\"customer.vip\") FROM iceberg_scan('tables/orders')"
duck "SELECT sequence_number, snapshot_id FROM iceberg_snapshots('tables/orders') ORDER BY 1"
```

Without `--append`, a write to an existing table **replaces** its contents as the next version
(the history stays, the rows are the new ones). That is what you want for a full refresh, and
what you do not want for a daily load. Leave it for now: the next modules need all ten rows.

`--append` is for Iceberg only; on a Parquet output it is an error:

```sh
# in the lab shell — this one fails on purpose
shapeshift shape -i $D/orders-day2.jsonl -o day2.parquet --append
```

```text
Error: --append applies only to Iceberg tables (--to iceberg)
```

**Checkpoint 3:** `tables/orders` has 10 rows in 2 snapshots, with a `customer.vip` column.

## Module 4 — A spec: `infer`, edit, `--spec`; lenient and strict

A third file arrives from another system, `$D/orders-messy.jsonl`. Its `amount` is sometimes a
string (`"45.00"`, and once `"n/a"`), one order has no `id`, and nobody is a `vip`. Try to
append it:

```sh
# in the lab shell — this one fails on purpose
shapeshift shape -i $D/orders-messy.jsonl -o tables/orders --to iceberg --append
```

```text
Error: sink error: cannot append: column `amount` changed type from `double` to `string` (type changes are not supported)
```

Inference saw strings and made `amount` a string; the table says double. The fix is to stop
guessing and say what the columns are: a **spec**. `infer` writes one to start from:

```sh
# in the lab shell
shapeshift infer --input $D/orders-messy.jsonl --dataset orders --out orders.yaml
cat orders.yaml
```

The spec's parts: `dataset` (the name), `source` (`format` and an optional `path`), `output`
(`format`, `path`), `schema` (`infer` or `strict`), `columns` (each a `name`, a `type`, whether
it is `required`) and `options` (`flatten` nested objects, `infer_sample` records to look at).
`infer` takes `--sample <n>` (records to read, `0` for all) and `--no-flatten` (keep each nested
object as one JSON column); try `shapeshift infer -i $D/orders.jsonl --no-flatten --sample 3`.

Now edit `workshop/work/orders.yaml` in your editor:

1. Set `output` to `format: iceberg` and `path: tables/orders`.
2. Make `amount` a `float64`.
3. Add a column `customer.vip`, `type: bool`, `required: false` (the table has it).
4. Delete the other columns: under `schema: infer`, columns you do not declare are inferred as
   before, so the spec need only hold what you mean.

Compare yours with [`orders.spec.yaml`](orders.spec.yaml), then run it:

```sh
# in the lab shell
shapeshift shape --spec $WORKSHOP/01-beginner/orders.spec.yaml -i $D/orders-messy.jsonl --append
```

```text
schema drift (policy: warn): 1 column(s) no longer coercing in 1 of 4 rows
  column `amount` (float64) — 1 value(s) written as null, first at record 2, now looks like string, e.g. "n/a"
```

`"45.00"` was **coerced** to 45.0. `"n/a"` cannot be, and `amount` is optional, so it was written
as null, and the run says so (that is a **drift** warning: track 02 shows the other policies).
That is **lenient** mode, the default.

The order with no `id` went in, with a null id. To refuse such rows, make the column
**required**. A required column is part of the table's schema, so it is set when a table is
created; appending a write whose `id` is required to `tables/orders` (where it is not) is
refused. Write a new table:

```sh
# in the lab shell
shapeshift shape --spec $WORKSHOP/01-beginner/orders-required.spec.yaml -i $D/orders-messy.jsonl
cat tables/orders_checked.rejects.jsonl
```

`rejected=1`: the row was dropped, counted, and kept in the sidecar with the reason
(``required column `id` is null/missing``). Rows are never lost silently.

**Strict** mode (`schema: strict`) writes only the declared columns and treats any bad value as
fatal: the run stops and commits nothing.

```sh
# in the lab shell — this one fails on purpose
sed 's/^schema: infer/schema: strict/' $WORKSHOP/01-beginner/orders-required.spec.yaml > strict.yaml
shapeshift shape -s strict.yaml -i $D/orders-messy.jsonl -o tables/orders_strict
```

```text
Error: record error: column `amount`: string "n/a" is not a float64
```

No table was made, and nothing of one is left: the run removed the data file it had written
before it stopped, and the `tables/orders_strict` directory it had made for it
(`ls tables` shows no `orders_strict`). Only the drift report beside
it stays, since it says what the run saw.

Lenient or strict? Lenient when a bad row should be set aside and the rest should land (most
feeds); strict when one bad value means the whole batch is wrong (a ledger, a contract).

**Checkpoint 4:** `tables/orders` has 14 rows, three of them from the messy file with a
non-null `amount`; `tables/orders_checked` has 3 rows and a sidecar naming `id`; there is no
`tables/orders_strict` table.

## Module 5 — CSV, TSV, XML and JSON arrays; `convert`

shapeshift reads five formats: `jsonl` (the default), `json-array`, `csv`, `tsv` and `xml`. Each
record becomes a JSON-shaped object first, and the same spec applies. `convert` shows you
exactly which object, as JSON Lines:

```sh
# in the lab shell
shapeshift convert --input $D/orders.csv --format csv
```

```text
{"amount":12.5,"country":"GB","id":2001,"name":"Ada","paid":true,"zip":"02139"}
{"amount":3,"country":"US","id":2002,"name":"Grace","paid":false,"zip":10001}
```

Plain numbers and booleans arrive typed. A ZIP code with a leading zero stays a string, which
is right for `02139` and wrong for the column: two types in one column. `--all-strings` reads
every field as a string and lets the spec's types decide:

```sh
# in the lab shell
shapeshift convert -i $D/orders.csv --format csv --all-strings --limit 1
```

Other CSV shapes: `--delimiter ';'` (any one character), `--no-header` (the first row is data;
columns are then `column_1`, `column_2`, …) and `--columns id,name,...` to name them:

```sh
# in the lab shell
shapeshift convert -i $D/orders.tsv --format tsv
shapeshift convert -i $D/orders.tsv --format csv --delimiter "$(printf '\t')" --output tsv.jsonl
tail -n +2 $D/orders.csv | shapeshift convert -i - --format csv --no-header --columns id,name,country,amount,zip,paid
```

In a spec these are `source.csv`: `header`, `columns` (the names, in order), `delimiter`, `quote`
(the quote character), `null_values` (fields read as null; by default the empty one) and `types` (`auto` or `strings`).

A row with the wrong number of fields stops `convert`; `--skip-bad` leaves it out and says so.
`shape` never stops for it: the row goes to the sidecar.

```sh
# in the lab shell — this one fails on purpose
shapeshift convert -i $D/orders-bad.csv --format csv
```

```sh
# in the lab shell
shapeshift convert -i $D/orders-bad.csv --format csv --skip-bad
shapeshift shape -i $D/orders-bad.csv --format csv -o bad.parquet
cat bad.parquet.rejects.jsonl
```

**XML:** name the element that is one record with `--xml-record` (`/Orders/Order` from the
root, or `Order` at any depth; in a spec, `source.xml` `record`). Attributes become `@name`
fields, child elements become fields, and every value is a string until a spec types it. A
document with a `<!DOCTYPE>` is refused, so no external entity is ever read.

```sh
# in the lab shell
shapeshift convert -i $D/orders.xml --format xml --xml-record /Orders/Order
shapeshift shape -i $D/orders.xml --format xml --xml-record /Orders/Order -o xml.parquet
shapeshift inspect xml.parquet
```

**A JSON array** (one top-level `[...]`) is streamed an element at a time:

```sh
# in the lab shell
shapeshift convert -i $D/orders.json --format json-array
```

`infer` and `shape` take the same reading flags (`--format`, `--delimiter`, `--no-header`,
`--columns`, `--all-strings`, `--xml-record`), so `shapeshift infer -i $D/orders.csv --format
csv --all-strings` writes the spec for a CSV feed.

**Checkpoint 5:** `xml.parquet` has 2 rows with an `@id` column; `bad.parquet` has 2 rows and a
sidecar naming line 3; `tsv.jsonl` has 2 records.

## Module 6 — The local console

`shapeshift serve` is a web console over the same engine, on your machine: datasets, Run now,
the runs log, the tables it wrote. It has **no login**, so by default it listens on loopback
only. In the lab it must listen on the container's network for your browser to reach it, so
start it like this, in a **second** lab shell (`./workshop/kit/shell.sh`), and leave it running:

```sh
# in a second lab shell — keep it running
shapeshift serve --addr 0.0.0.0:8087 --data-dir console
```

`--data-dir` is where its datasets, runs and outputs live. Open <http://localhost:8087/> on your
machine.

1. **Datasets → New dataset.** Name `orders`, input file `orders.jsonl`, output Iceberg. An
   input path is relative to the data dir, so first copy the file there (back in your first lab
   shell): `mkdir -p console && cp $D/orders.jsonl console/`.
2. **Run now.** The run appears in **Runs** with its phases, row counts and the one rejected
   line. **Rejects** shows it.
3. **Tables** lists `outputs/orders`: its snapshots, data files and rows.

Everything the page does is an HTTP API you can script; this is what the steps above do:

```sh
# in the lab shell
mkdir -p console && cp $D/orders.jsonl console/
J='content-type: application/json'
curl -s -H "$J" localhost:8087/api/dataset/save -d '{"name":"orders","input_path":"orders.jsonl","to":"iceberg"}'
curl -s -H "$J" localhost:8087/api/dataset/run -d '{"name":"orders"}'
curl -s localhost:8087/api/runs | jq '.runs[0] | {outcome, rows_in: .summary.rows_in, rows_out: .summary.rows_out}'
curl -s localhost:8087/api/tables | jq '.tables[] | {path, rows, snapshots}'
```

**The Host check.** A page on another site could make your browser send requests to
`localhost:8087`, so the console answers only requests addressed to a name it expects: loopback
names and the address it is bound to. Behind a proxy, at a name of your own, it refuses:

```sh
# in the lab shell
curl -s -H 'Host: lab.example:8087' localhost:8087/api/health
```

```text
{"error":"request rejected: unrecognised Host header (pass --allow-host to permit it)"}
```

`--allow-host lab.example:8087` (repeatable) accepts that name. `--allow-any-host` turns the check
off: only behind a proxy you trust, that does its own authentication.

Stop the console with Ctrl-C in its shell.

**Checkpoint 6:** the console answered, the `orders` dataset ran once and succeeded with 7 rows
out, and `console/outputs/orders` is an Iceberg table.

## Errors you will meet

| You see | Why | Fix |
|---|---|---|
| `--append applies only to Iceberg tables (--to iceberg)` | Parquet output is one file; there is nothing to append to | add `--to iceberg`, or write a new file |
| ``cannot append: column `x` changed type from `double` to `string` `` | the write inferred another type than the table has | declare the column's type in a spec |
| ``cannot append: the table's column `x` is missing from this write`` | columns are never dropped by an append | declare it in the spec (`required: false`): the rows get null |
| ``cannot append: column `x` changed required-ness`` | `required` is part of the table's schema | keep the table's; to change it, write a new table |
| ``record error: required column `id` is null/missing`` | strict mode, a required value missing | fix the data, or use lenient mode and read the sidecar |
| `no Iceberg table at <path>` | nothing was committed there (or a typo) | check the path; a failed run leaves no table |
| `unrecognised Host header` | the console's Host check | `--allow-host <name:port>` |
| `the lab shell is not running` (from a workshop script) | the kit is down | `./workshop/kit/up.sh` |

## Next

Track 02 shapes the data itself: column paths and transforms, drift policies, filters,
partitions, upserts, object storage, a REST catalog and pulled sources.
