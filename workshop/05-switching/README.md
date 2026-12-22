# Track 05 — Switching: coming from Debezium, Kafka, Spark or Flink (one day)

**Who:** you already move data with Debezium and Kafka Connect, with Spark or Flink, or you run
the Kafka clusters under them; tracks 01 and 03 help. **You arrive asking:** "Would shapeshift do
this job of mine, and what would I give up?" **You leave with:** the same jobs done both ways in
the kit, on the same data, measured on your own machine by `compare.sh`; the places each tool is
the better choice; a Kafka cluster move refereed; and a switch rehearsed end to end, with the old
pipeline's table checked by `shapeshift check`, a cut-over and a way back.

| # | Module | Time |
|---|---|---|
| 1 | The harness: `compare.sh`, what it measures and what it cannot | 40 min |
| 2 | From Debezium and Kafka Connect | 90 min |
| 3 | From Spark (batch) | 75 min |
| 4 | From Flink (streaming SQL) | 75 min |
| 5 | For DevOps: footprint, monitoring, a Kafka cluster move | 60 min |
| 6 | Deciding: the scorecard, what to keep, a switch | 60 min |

**What this track claims, and what it does not.** Every number in it is yours: `compare.sh`
measures both sides on your machine and prints the machine, the data size and the versions with
them. The track publishes no figures of its own, and the outputs below are examples from one
machine, marked so. The kit runs every tool with its defaults and one small machine's worth of
memory, and tunes neither side: a team that runs Spark, Flink or Connect in production runs them
on more hardware, tuned, and would measure differently. Each module says where the other tool is
the better choice, next to where shapeshift is.

**What shapeshift is, and is not.** shapeshift writes tables in **runs**: a file, a drain of a
topic, a pull from a database, each bounded, each one commit. It keeps no consumer running
between runs and computes no joins, aggregates or windows. A table it keeps is as fresh as its
schedule. Spark, Flink and Kafka Connect are other kinds of tool: an engine for SQL over a
cluster, a stream processor with state, a framework of always-running connectors.

## Before you start

The other tools come in their own projects' images, with the jars each needs added when the kit
builds them (Iceberg's runtime for Spark and for Flink, Flink's Kafka connector, Iceberg's Kafka
Connect sink), every jar pinned by version and checked by its SHA-256. The first `up.sh` of each
profile builds its image: about 3 GB to download, once.

Memory: about 6 GB free with Kafka up. **One comparison runs at a time**: each module starts its
side's services and the next module stops them (`./workshop/kit/stop.sh`). Every table lives in
the kit's Polaris catalog, so DuckDB reads both sides' tables the same way.

```bash
./workshop/kit/up.sh catalog    # the lab shell and Polaris; each module adds its own
./workshop/kit/shell.sh
```

In the lab shell:

```sh
# in the lab shell
T=$WORKSHOP/05-switching
. /lab/.polaris.env
```

`compare.sh` and `./workshop/kit/exec.sh` (a command in one of the kit's containers) run **on
your machine**, from the workspace root, in a second terminal. Check a module with
`./workshop/05-switching/verify.sh <module>`; `--run` starts clean (the work directory, Polaris
and the warehouse, the kit's track 05 services) and runs the README.

## Module 1 — The harness: `compare.sh`, what it measures and what it cannot

`compare.sh` runs one side of a comparison and records what it measured; `compare.sh card` prints
the scorecard of every side recorded. A first comparison, small enough to read: the same orders
file to Parquet, with DuckDB (its `COPY`, from [`duckdb/to-parquet.sql`](duckdb/to-parquet.sql))
and with shapeshift. Make the file in the lab, 100,000 orders:

```sh
# in the lab shell
seq 1 100000 | awk '{printf "{\"id\": %d, \"customer\": \"c%d\", \"amount\": %.2f, \"status\": \"new\", \"updated_at\": \"2026-11-02T09:00:00Z\"}\n", $1, $1 % 97, ($1 % 500) / 4}' > orders-100k.jsonl
wc -l orders-100k.jsonl
```

Then, on your machine, run each side under the harness. `--config` names the files written for
the side (`none` for shapeshift, which needs no spec for this), `--steps` a file listing the steps
to the first row, and `--label` what was measured. The line after `--` runs in the lab shell, in
`/lab`:

```sh
# on your machine
C=./workshop/05-switching/compare.sh
$C reset 1
$C run 1 duckdb --config duckdb/to-parquet.sql --steps steps/duckdb.txt --label "100000 rows" -- 'duck "$(grep -v "^--" $WORKSHOP/05-switching/duckdb/to-parquet.sql)"'
$C run 1 shapeshift --config none --steps steps/shapeshift-file.txt --label "100000 rows" -- 'shapeshift shape -i orders-100k.jsonl -o shapeshift.parquet'
$C table 1 duckdb "SELECT id, customer, amount, status FROM 'duckdb.parquet'"
$C table 1 shapeshift "SELECT id, customer, amount, status FROM 'shapeshift.parquet'"
$C same 1 duckdb shapeshift
$C card 1
```

```text
duckdb: 100000 rows, digest e68ccaba1efd7aa5
shapeshift: 100000 rows, digest e68ccaba1efd7aa5
same rows: 100000 on both sides, digest e68ccaba1efd7aa5

Module 1 — The harness
                              duckdb                     shapeshift
  [100000 rows] wall time     384 ms                     440 ms
  [100000 rows] CPU time      504 ms                     196 ms
  [100000 rows] peak memory   167.7 MiB (rusage)         17.5 MiB (rusage)
  containers                  1: lab                     1: lab
  image bytes                 473.8 MiB                  473.8 MiB
  config lines written        1 in 1 file(s)             0 in 0 file(s)
  steps to the first row      3                          2
  table                       100000 rows, e68ccaba1efd  100000 rows, e68ccaba1efd
  tables: the same rows on every side
  versions: shapeshift 0.7.0-dev

measured on: 16 CPUs, 39.2 GiB memory, AMD Ryzen 9 8945HS w/ Radeon 780M Graphics, Linux 6.18.58.1-microsoft-standard-WSL2; host MINGW64_NT-10.0-26300, podman 6.0.2
one machine, the kit's defaults, no tuning on either side: these numbers are this machine's, not a benchmark
```

(An example from one machine, Windows with Podman: your numbers will differ. On this machine
the work directory is a Windows folder shared into the containers, which is slow to read and
write, so a run spends some of its wall time waiting on it. What holds everywhere is the line
`same rows`.)

**What each number measures, and what it cannot.**

| Number | What it is | What it is not |
|---|---|---|
| wall time | the command, from its start to its exit: a JVM's start-up, a catalog's round trips and the commit included | the container's start, which `up.sh` did before |
| CPU time | user and system time of the command's processes | a measure of speed: many cores make CPU time larger than wall time |
| peak memory (`rusage`) | the largest resident set of any one process of the command, from the kernel's accounting of it (`ru_maxrss`) | the sum of all its processes; memory the kernel caches for files |
| peak memory (`VmHWM, summed`) | for a service that keeps running (Connect, Flink), the high-water mark of each of its containers' processes, read from `/proc/<pid>/status` and summed | a process that came and went between two reads |
| containers, image bytes | the services the side needs beyond what both share, and their images' size as the engine reports it (uncompressed) | layers two images share, counted once: they are counted twice |
| config lines written | lines of the files listed with `--config`, blanks and comments left out | how hard those lines were to write |
| steps to the first row | the lines of the side's `--steps` file: what a person does, from nothing, before the table has a row | a measure the harness takes: the steps files are written by hand, and you may count differently |
| table | the rows a query returns, every column as text, sorted, then counted and hashed (SHA-256) | a check of the types: a column read as text on one side and a number on the other can look the same |

**How memory is read.** Where the engine gives each container a cgroup with a `memory.peak`
file (Docker on Linux, rootful Podman), `compare.sh lag` reports it beside the processes' own
high-water marks, for the services it samples. Rootless Podman under WSL (Windows) delegates no
memory controller, so `podman stats` shows 0 B there; the per-process numbers above are what is
left, and what this track compares. They count resident memory, not the page cache a cgroup's
peak also holds, so the two are not the same number.

**What the harness cannot tell you.** One machine, small data, the defaults, no tuning, and every
service on one host network: no number here is a cluster's. A JVM pays its start-up on every run
and its JIT warms over a long one, so short runs favour a native binary and long ones less so.
Repeat a measurement and it moves: run shapeshift's side again and compare.

```sh
# on your machine
./workshop/05-switching/compare.sh run 1 shapeshift --config none --steps steps/shapeshift-file.txt --label "100000 rows, again" -- 'shapeshift shape -i orders-100k.jsonl -o shapeshift.parquet'
./workshop/05-switching/compare.sh card 1
```

**Where DuckDB is the better choice:** a query, a join or an aggregate over the file, which it is
built for and shapeshift does not do. shapeshift's work starts where a spec, drift, merges and
Iceberg commits do: the next modules.

**Checkpoint 1:** `compare.sh same 1 duckdb shapeshift` says `same rows`; `compare.sh card 1`
prints wall time, CPU time, peak memory, containers, image bytes, config lines, steps and the
tables for both sides, and the machine it measured.

## Module 2 — From Debezium and Kafka Connect

The job: the shop's Postgres `orders`, captured by Debezium into Kafka, landed in an Iceberg
table. Both sides read the same Debezium topic; what differs is what lands it.

- **Their way:** a Kafka Connect worker running the Apache Iceberg sink.
- **shapeshift's way:** the Kafka source draining the topic in a run, with the `changes:`
  Debezium preset, applied as a merge.

Start Postgres, Kafka, Connect with Debezium, and the second Connect worker with the Iceberg sink
(its first start builds its image):

```sh
# on your machine
./workshop/kit/up.sh catalog db kafka connect iceberg-sink
```

Debezium first, as in track 03 ([`connect/pg-orders.json`](connect/pg-orders.json)): it
snapshots the four orders and then streams the log. Both sides get the tables' namespaces too:

```sh
# in the lab shell
duck "CREATE SCHEMA IF NOT EXISTS lake.connect"
duck "CREATE SCHEMA IF NOT EXISTS lake.shapeshift"
until curl -sf connect:8083/connectors > /dev/null; do sleep 2; done
curl -s -o reg.json -w '%{http_code}' -X PUT -H 'Content-Type: application/json' --data @$T/connect/pg-orders.json connect:8083/connectors/pg-orders/config | grep -qE '^20[01]$' && jq -r .name reg.json || { cat reg.json; false; }
until [ "$(kcat -b kafka:9092 -C -t pg.public.orders -o beginning -e -q 2>/dev/null | wc -l)" -ge 4 ]; do sleep 1; done
```

**Their way: the Iceberg sink.** [`connect/iceberg-orders.json`](connect/iceberg-orders.json)
reads `pg.public.orders`, passes each record through the sink's `DebeziumTransform` (the row from
`after`, or `before` for a delete, and the change's kind in `_cdc.op`) and writes `connect.orders`
through the catalog. Two settings to know:

- `iceberg.control.commit.interval-ms` is how often the sink commits, and so how stale its table
  may be: the default is 300000 (5 minutes); the kit sets 10000.
- `iceberg.catalog.credential` is `${file:/lab/.polaris.properties:credential}`: the worker's
  file config provider reads it from your work directory when the connector starts, so it is
  never written in the config. Make that file from the catalog's credentials:

```sh
# in the lab shell
sed -n 's/^export SHAPESHIFT_CATALOG_CREDENTIAL=/credential=/p' /lab/.polaris.env > /lab/.polaris.properties
until curl -sf connect-iceberg:8083/connectors > /dev/null; do sleep 2; done
curl -s -o reg.json -w '%{http_code}' -X PUT -H 'Content-Type: application/json' --data @$T/connect/iceberg-orders.json connect-iceberg:8083/connectors/iceberg-orders/config | grep -qE '^20[01]$' && jq -r .name reg.json || { cat reg.json; false; }
until [ "$(duck "SELECT count(*) FROM lake.connect.orders" 2>/dev/null)" -ge 4 ] 2>/dev/null; do sleep 3; done
duck "SELECT id, status, _cdc.op, _cdc.offset FROM lake.connect.orders ORDER BY _cdc.offset"
```

```text
iceberg-orders
101|paid|I|0
102|pending|I|1
103|paid|I|2
104|refunded|I|3
```

The sink's workers answer its coordinator only when Connect calls them: when records arrive, or
when Connect flushes offsets, every `offset.flush.interval.ms` (60 s by default). On a quiet topic
a new worker took minutes to answer its first commits, and Connect's log (`podman logs
shapeshift-lab-connect-iceberg`, or `docker logs`) showed `Commit timeout reached` each 30 s
until it did, so the kit's worker flushes every 5 s (`OFFSET_FLUSH_INTERVAL_MS` in
`kit/compose.yaml`). That is a setting of the worker, not of the connector: every connector on
the worker shares it.

**shapeshift's way.** [`orders-cdc.spec.yaml`](orders-cdc.spec.yaml) is track 03's
`pg-stream.spec.yaml` with the catalog as its output. One run drains what the topic holds now
and commits it:

```sh
# in the lab shell
shapeshift shape -s $T/orders-cdc.spec.yaml --insecure-catalog 2>&1 | grep -E 'source kafka|changes:'
```

Now make the shop busy, as track 03 does: a new order, a payment, a refund removed, a shipment,
and order 101 deleted and created again. Wait for the sink's next commit, and run shapeshift
again:

```sh
# in the lab shell
cat > changes.sql <<'EOF'
INSERT INTO orders VALUES (105, 2, 8.00, 'new', now());
UPDATE orders SET status = 'paid', updated_at = now() WHERE id = 102;
DELETE FROM orders WHERE id = 104;
UPDATE orders SET status = 'shipped', updated_at = now() WHERE id = 103;
DELETE FROM orders WHERE id = 101;
INSERT INTO orders VALUES (101, 1, 20.00, 'new', now());
UPDATE orders SET status = 'paid', updated_at = now() WHERE id = 105;
EOF
PGPASSWORD=lab-pg psql -h postgres -U lab -d shop -q -v ON_ERROR_STOP=1 -f changes.sql
until [ "$(duck "SELECT count(*) FROM lake.connect.orders")" -ge 11 ]; do sleep 3; done
shapeshift shape -s $T/orders-cdc.spec.yaml --insecure-catalog 2>&1 | grep 'changes:'
duck "SELECT id, status, _cdc.op FROM lake.connect.orders ORDER BY _cdc.offset" | tail -7
duck "SELECT id, customer_id, amount, status FROM lake.shapeshift.cdc_orders ORDER BY id"
```

```text
changes: 2 insert(s), 3 update(s), 2 delete(s)
105|new|I
102|paid|U
104||D
103|shipped|U
101||D
101|new|I
105|paid|U
101|1|20.00|new
102|2|3.00|paid
103|3|99.99|shipped
105|2|8.00|paid
```

(A delete's row is Debezium's `before`, which holds only the key while the table's replica
identity is the default.)

**The two tables are not the same kind of table.** The Apache Iceberg sink appends: every change
is a row, deletes included, with its kind in `_cdc.op`. Its configuration (version 1.12.0) has no
upsert or delete mode, so the table is the changelog, and each order's current state is a query
over it: the latest change per key, unless it was a delete. shapeshift applied the changes as a
merge, so its table holds the current state, with the delete applied. A reader of Connect's table
writes that query (a view), or a second job merges the changelog into a table of its own. Compare
the current state each way:

```sh
# on your machine
C=./workshop/05-switching/compare.sh
$C reset 2
$C table 2 connect "SELECT id, customer_id, amount, status FROM lake.connect.orders QUALIFY row_number() OVER (PARTITION BY id ORDER BY _cdc.offset DESC) = 1 AND _cdc.op <> 'D'"
$C table 2 shapeshift "SELECT id, customer_id, amount, status FROM lake.shapeshift.cdc_orders"
$C same 2 connect shapeshift
```

```text
connect: 4 rows, digest 4fbebf5102dccb38
shapeshift: 4 rows, digest 4fbebf5102dccb38
same rows: 4 on both sides, digest 4fbebf5102dccb38
```

(Ordering by `_cdc.offset` is right here because Debezium keys each record by the row's primary
key, so a key's changes stay in one partition, in order.)

**The lag, and what each side costs while it waits.** A probe ([`probes/order-status.sh`](probes/order-status.sh))
sets order 103's status to a new value in Postgres; `compare.sh lag` times how long until the
table shows it, three times, each probe at a random point (`--spread`, seconds), while it samples the side's containers. Connect's side is its worker;
shapeshift's side is a run every 10 seconds, which `--loop` stands in for (a scheduler, a cron
line). Postgres, Kafka, Debezium's worker and Polaris serve both, and are named, not counted:

```sh
# on your machine
C=./workshop/05-switching/compare.sh
$C lag 2 connect --services connect-iceberg --shared postgres,kafka,connect,polaris --config connect/iceberg-orders.json --steps steps/connect.txt --label "every 10 s" --spread 10 --probe 'bash $WORKSHOP/05-switching/probes/order-status.sh' --seen "SELECT count(*) FROM lake.connect.orders WHERE status = '\$PROBE'"
$C lag 2 shapeshift --loop 10 --services lab --shared postgres,kafka,connect,polaris --config orders-cdc.spec.yaml --steps steps/shapeshift-cdc.txt --label "every 10 s" --spread 10 --probe 'bash $WORKSHOP/05-switching/probes/order-status.sh' --seen "SELECT count(*) FROM lake.shapeshift.cdc_orders WHERE status = '\$PROBE'" -- 'shapeshift shape -s $WORKSHOP/05-switching/orders-cdc.spec.yaml --insecure-catalog'
```

Both sides still read every change, so once Connect commits the last probe they agree again:

```sh
# in the lab shell
want() { duck "SELECT status FROM lake.shapeshift.cdc_orders WHERE id = 103"; }
until [ "$(duck "SELECT status FROM lake.connect.orders WHERE id = 103 ORDER BY _cdc.offset DESC LIMIT 1")" = "$(want)" ]; do sleep 3; done
want
```

```sh
# on your machine
C=./workshop/05-switching/compare.sh
$C table 2 connect "SELECT id, customer_id, amount, status FROM lake.connect.orders QUALIFY row_number() OVER (PARTITION BY id ORDER BY _cdc.offset DESC) = 1 AND _cdc.op <> 'D'"
$C table 2 shapeshift "SELECT id, customer_id, amount, status FROM lake.shapeshift.cdc_orders"
$C same 2 connect shapeshift
$C card 2
```

```text
Module 2 — From Debezium and Kafka Connect
                                    connect                    shapeshift
  [every 10 s] lag (median / max)   2.0 / 8.4 s                7.0 / 7.1 s
  [every 10 s] CPU over the window  1.5 s in 18 s              0.2 s in 29 s
  [every 10 s] peak memory          624.4 MiB (VmHWM, summed)  15.9 MiB (rusage, largest of 4 runs)
  containers                        1: connect-iceberg         1: lab
  image bytes                       1.4 GiB                    473.8 MiB
  config lines written              16 in 1 file(s)            16 in 1 file(s)
  steps to the first row            7                          3
  table                             4 rows, 4fbebf5102dc       4 rows, 4fbebf5102dc
  tables: the same rows on every side
  shared by both sides (not counted above): connect, kafka, polaris, postgres
  versions: Kafka Connect (Debezium 3.0.8 image), Iceberg sink 1.12.0; shapeshift 0.7.0-dev
```

(An example from one machine: your numbers will differ.) Read the moving parts too, which the
card counts only in part. Connect's side is a worker (a JVM) that runs all the time, its three
storage topics, a control topic the sink commits through, a consumer group, and a plugin of 46
jars built into its image. shapeshift's side is a process that starts on a schedule, drains, commits
the rows and the offsets it reached in one snapshot, and exits: no topic, no group, no state
outside the table.

**Where Connect is the better choice:** a sink that runs all the time. Its lag is bounded by its
commit interval, with nothing to schedule; a run every interval adds a process start, the catalog's
round trips and the drain each time. It writes many topics to many tables from one worker
(`iceberg.tables.route-field`), and scales out across workers; a team that runs Connect already
adds a connector, not a tool. Where shapeshift's way is: the current state applied (deletes
included) with no second job or view, fewer moving parts, and memory only while a run runs.

Stop Connect's workers and the databases before the next module:

```sh
# on your machine
./workshop/kit/stop.sh connect-iceberg connect postgres mysql
```

**Checkpoint 2:** `compare.sh same 2 connect shapeshift` says `same rows`;
`lake.shapeshift.cdc_orders` holds Postgres's orders; the card shows a lag for both sides.

## Module 3 — From Spark (batch)

The job: a day's orders, as JSON Lines, merged into an Iceberg table on `id`; the next day's file
carries a field nobody planned for (`coupon`). Start Spark (its first start builds its image):

```sh
# on your machine
./workshop/kit/up.sh catalog spark
```

Make the days at three sizes, in the lab, as track 02 makes its big file. Day 2 changes the second
half of day 1's orders to `paid`, adds as many new ones, and has the new field:

```sh
# in the lab shell
duck "CREATE SCHEMA IF NOT EXISTS lake.spark"
duck "CREATE SCHEMA IF NOT EXISTS lake.shapeshift"
for N in 10000 100000 1000000; do
  seq 1 $N | awk '{printf "{\"id\": %d, \"customer\": \"c%d\", \"amount\": %.2f, \"status\": \"new\", \"updated_at\": \"2026-11-02T09:00:00Z\"}\n", $1, $1 % 97, ($1 % 500) / 4}' > day1-$N.jsonl
  seq $((N / 2 + 1)) $((N + N / 2)) | awk -v n=$N '{printf "{\"id\": %d, \"customer\": \"c%d\", \"amount\": %.2f, \"status\": \"%s\", \"coupon\": \"C%d\", \"updated_at\": \"2026-11-03T09:00:00Z\"}\n", $1, $1 % 97, ($1 % 500) / 4, ($1 > n ? "new" : "paid"), $1 % 7}' > day2-$N.jsonl
done
head -1 day1-10000.jsonl day2-10000.jsonl
```

**Their way: spark-sql.** [`spark/lake.conf`](spark/lake.conf) gives Spark Iceberg's SQL
extensions (for `MERGE INTO`) and the kit's Polaris as the catalog `lake`; the credential is added
with `--conf` when Spark starts, from the environment. [`spark/merge.sql`](spark/merge.sql) creates
the table if it is missing, reads the day's file with its schema written out, and merges. Run day 1
and day 2 into `spark.orders`:

```sh
# on your machine
for d in 1 2; do
  ./workshop/kit/exec.sh spark bash -c ". /lab/.polaris.env && /opt/spark/bin/spark-sql --properties-file /workshop/05-switching/spark/lake.conf --conf spark.sql.catalog.lake.credential=\$SHAPESHIFT_CATALOG_CREDENTIAL -d src=/lab/day$d-10000.jsonl -d table=lake.spark.orders -f /workshop/05-switching/spark/merge.sql" 2>&1 | grep 'Time taken'
done
```

```text
Time taken: 1.9 seconds
Time taken: 0.2 seconds
Time taken: 3.4 seconds
…
```

The schema written out is how the job copes with drift: day 2's `coupon` is not in it, so Spark
reads the day without it and the MERGE goes on. Spark says nothing about the field: with a schema
given, its JSON reader drops what the schema lacks. Without it, the inferred schema would carry
`coupon`, and the MERGE would still ignore it, as silently: `UPDATE SET *` and `INSERT *` set the
table's columns, so the table gains `coupon` only through an `ALTER TABLE … ADD COLUMN` (or schema
evolution turned on).

**shapeshift's way.** [`orders.spec.yaml`](orders.spec.yaml) is the same job: `schema: strict`
keeps the table to its columns, `drift: warn` writes the rows without the new field and reports it,
and `output.merge_on` merges on `id`. The spec names its table in the catalog; `--catalog` and
`--table` on the command line override it, which the sizes below use:

```sh
# in the lab shell
C="--catalog http://polaris:8181/api/catalog --warehouse lake --insecure-catalog"
shapeshift shape -s $T/orders.spec.yaml -i day1-10000.jsonl $C --table shapeshift.orders 2>&1 | grep merged
shapeshift shape -s $T/orders.spec.yaml -i day2-10000.jsonl $C --table shapeshift.orders 2>&1 | grep -E 'merged|drift|new field'
```

```text
merged on (id): 10000 key(s) — 0 updated, 10000 inserted; 0 prior row(s) replaced
merged on (id): 10000 key(s) — 5000 updated, 5000 inserted; 5000 prior row(s) replaced
schema drift (policy: warn): 1 undeclared field(s) in 10000 of 10000 rows
  new field `coupon` — 10000 row(s), first at record 1, suggest type string, e.g. "C5"
```

To keep the field, add it to `columns:`, and the table gains the column on the next run (track
02, module 2). Leave out `schema: strict` and shapeshift infers the rest of each record: it would
have added `coupon` itself.

**The same rows?** Spark stores `updated_at` as a timestamp with a time zone, shapeshift as one
without, so the query reads both as microseconds since the epoch:

```sh
# on your machine
C=./workshop/05-switching/compare.sh
$C reset 3
$C table 3 spark "SELECT id, customer, amount, status, epoch_us(updated_at) FROM lake.spark.orders"
$C table 3 shapeshift "SELECT id, customer, amount, status, epoch_us(updated_at) FROM lake.shapeshift.orders"
$C same 3 spark shapeshift
```

**Start-up, and three sizes.** A one-row day first: what a job costs before it does any work (the
process, the catalog, a commit). Then day 1 and day 2 at each size, each side into a table of its
own per size, each run measured, and the tables compared at every size:

```sh
# on your machine
C=./workshop/05-switching/compare.sh
SPARK='. /lab/.polaris.env && /opt/spark/bin/spark-sql --properties-file /workshop/05-switching/spark/lake.conf --conf spark.sql.catalog.lake.credential=$SHAPESHIFT_CATALOG_CREDENTIAL -f /workshop/05-switching/spark/merge.sql'
SS='shapeshift shape -s $WORKSHOP/05-switching/orders.spec.yaml --catalog http://polaris:8181/api/catalog --warehouse lake --insecure-catalog'
./workshop/kit/shell.sh bash -c 'head -1 day1-10000.jsonl > one.jsonl'
$C run 3 spark --in spark --config spark/merge.sql,spark/lake.conf --steps steps/spark.txt --label "1 row (start-up)" -- "$SPARK -d src=/lab/one.jsonl -d table=lake.spark.startup"
$C run 3 shapeshift --config orders.spec.yaml --steps steps/shapeshift-batch.txt --label "1 row (start-up)" -- "$SS -i one.jsonl --table shapeshift.startup"
for N in 10000 100000 1000000; do
  for d in 1 2; do
    $C run 3 spark --in spark --config spark/merge.sql,spark/lake.conf --steps steps/spark.txt --label "day $d, $N rows" -- "$SPARK -d src=/lab/day$d-$N.jsonl -d table=lake.spark.orders_$N"
    $C run 3 shapeshift --config orders.spec.yaml --steps steps/shapeshift-batch.txt --label "day $d, $N rows" -- "$SS -i day$d-$N.jsonl --table shapeshift.orders_$N"
  done
  $C table 3 spark "SELECT id, customer, amount, status, epoch_us(updated_at) FROM lake.spark.orders_$N"
  $C table 3 shapeshift "SELECT id, customer, amount, status, epoch_us(updated_at) FROM lake.shapeshift.orders_$N"
  $C same 3 spark shapeshift
done
$C card 3
```

```text
Module 3 — From Spark (batch)
                                     spark                       shapeshift
  [1 row (start-up)] wall time       12.5 s                      102 ms
  [1 row (start-up)] CPU time        27.9 s                      33 ms
  [1 row (start-up)] peak memory     717.0 MiB (rusage)          15.9 MiB (rusage)
  [day 1, 10000 rows] wall time      12.2 s                      133 ms
  [day 1, 10000 rows] CPU time       31.2 s                      55 ms
  [day 1, 10000 rows] peak memory    722.7 MiB (rusage)          15.4 MiB (rusage)
  [day 2, 10000 rows] wall time      13.4 s                      139 ms
  [day 2, 10000 rows] CPU time       35.8 s                      63 ms
  [day 2, 10000 rows] peak memory    773.3 MiB (rusage)          15.9 MiB (rusage)
  [day 1, 100000 rows] wall time     12.3 s                      484 ms
  [day 1, 100000 rows] CPU time      35.2 s                      242 ms
  [day 1, 100000 rows] peak memory   964.4 MiB (rusage)          26.5 MiB (rusage)
  [day 2, 100000 rows] wall time     13.7 s                      539 ms
  [day 2, 100000 rows] CPU time      42.5 s                      305 ms
  [day 2, 100000 rows] peak memory   894.7 MiB (rusage)          38.4 MiB (rusage)
  [day 1, 1000000 rows] wall time    13.8 s                      3.6 s
  [day 1, 1000000 rows] CPU time     54.1 s                      2.6 s
  [day 1, 1000000 rows] peak memory  1.5 GiB (rusage)            153.5 MiB (rusage)
  [day 2, 1000000 rows] wall time    16.4 s                      4.5 s
  [day 2, 1000000 rows] CPU time     80.6 s                      3.3 s
  [day 2, 1000000 rows] peak memory  1.6 GiB (rusage)            158.6 MiB (rusage)
  containers                         1: spark                    1: lab
  image bytes                        1.3 GiB                     473.8 MiB
  config lines written               16 in 2 file(s)             14 in 1 file(s)
  steps to the first row             4                           3
  table                              1500000 rows, 3a0cd119082b  1500000 rows, 3a0cd119082b
  tables: the same rows on every side
  versions: Spark 4.1.4, Iceberg 1.12.0; shapeshift 0.7.0-dev
```

(An example from one machine: your numbers will differ.) Look at how each side's time grows with
the data, not only at one size: a JVM's start-up is paid once a run, so the larger the day, the
smaller its share. In the example, most of Spark's wall time is its start-up, and grows little with
the data, while shapeshift's grows with it; Spark's CPU time is several times its wall time, its
work spread over the machine's cores. Add the sizes your own days have (`seq` makes them) before
reading anything into the trend. Each side merges differently, too: Spark's MERGE here rewrites the data files it
touches (copy-on-write: `shapeshift check` below shows it as an `overwrite`), shapeshift writes the
new rows and a position-delete file for the old ones (merge-on-read), which readers pay for until
compaction (track 04, module 1).

**Where Spark is the better choice:** joins, aggregates and any SQL over the data (shapeshift
shapes records one at a time, and filters them with `where`); data larger than one machine, which
Spark spreads over a cluster; and MERGE's richer clauses (`WHEN MATCHED AND … THEN DELETE`, a
condition per clause). Where shapeshift is: a day's file merged with no cluster or JVM, drift
reported rather than dropped in silence, and one file of config.

**Checkpoint 3:** `compare.sh same 3 spark shapeshift` says `same rows` at every size; the card
shows wall time, CPU time and peak memory for the start-up and for both days at all three sizes.

## Module 4 — From Flink (streaming SQL)

The job: a Kafka topic of events into an Iceberg table, kept fresh. Stop Spark, and start Kafka
and a Flink session cluster (a job manager and a task manager; its first start builds its image):

```sh
# on your machine
./workshop/kit/stop.sh spark
./workshop/kit/up.sh catalog kafka flink
```

A thousand events on the `events` topic, made in the lab:

```sh
# in the lab shell
duck "CREATE SCHEMA IF NOT EXISTS lake.flink"
duck "CREATE SCHEMA IF NOT EXISTS lake.shapeshift"
until kcat -b kafka:9092 -L > /dev/null 2>&1; do sleep 1; done
seq 1 1000 | awk '{u = ($1 % 3 == 0) ? "ada" : ($1 % 3 == 1 ? "grace" : "linus"); printf "%s\t{\"id\": \"e-%d\", \"user\": \"%s\", \"page\": \"/p/%d\", \"at\": \"2026-11-02T10:%02d:%02d.000Z\"}\n", u, $1, u, $1 % 5, ($1 / 60) % 60, $1 % 60}' | kcat -b kafka:9092 -P -t events -K '\t'
kcat -b kafka:9092 -C -t events -o beginning -e -q | wc -l
```

**Their way: Flink SQL.** [`flink/catalog.sql`](flink/catalog.sql) makes the kit's Polaris the
catalog `lake`; its credential is filled in from the environment as the SQL client starts, into a
file inside the container that is removed after, and the client's init file (`-i`) is not echoed.
[`flink/events.sql`](flink/events.sql) declares the topic as a table (the record's partition and
offset as metadata columns), the Iceberg table, and an `INSERT` that runs until it is cancelled.
Iceberg's Flink sink commits at each checkpoint, so `execution.checkpointing.interval` (10 s) is how
stale the table may be. Submit it:

```sh
# on your machine
until ./workshop/kit/shell.sh curl -sf flink-jobmanager:8081/overview > /dev/null; do sleep 2; done
./workshop/kit/exec.sh flink-jobmanager bash -c '. /lab/.polaris.env && sed "s|@CREDENTIAL@|$SHAPESHIFT_CATALOG_CREDENTIAL|" /workshop/05-switching/flink/catalog.sql > /tmp/catalog.sql && /opt/flink/bin/sql-client.sh -i /tmp/catalog.sql -f /workshop/05-switching/flink/events.sql; rc=$?; rm -f /tmp/catalog.sql; exit $rc' | grep -E 'Job ID|ERROR'
```

```text
Job ID: 75cc583f003bf5e993e07683f915c6ba
```

Flink's web UI is at <http://localhost:8081>: the job, its checkpoints, its back pressure. Wait
for its first checkpoints to land the thousand events:

```sh
# in the lab shell
curl -s flink-jobmanager:8081/jobs/overview | jq -c '.jobs[] | {name, state}'
until [ "$(duck "SELECT count(*) FROM lake.flink.events" 2>/dev/null)" -ge 1000 ] 2>/dev/null; do sleep 3; done
duck "SELECT count(*) FROM lake.flink.events"
```

**shapeshift's way.** [`events.spec.yaml`](events.spec.yaml) drains the same topic: every
partition from the offsets the table records up to where it ended when the run began, the rows and
the offsets committed in one snapshot (track 03, module 6). On a schedule it is a near-stream;
here, three runs ten seconds apart, as a cron line or a loop would make them:

```sh
# in the lab shell
for i in 1 2 3; do shapeshift shape -s $T/events.spec.yaml --insecure-catalog 2>&1 | grep -E 'source kafka|nothing new'; [ $i = 3 ] || sleep 10; done
```

```text
  source kafka: 1000 new, 0 re-read, 0 already read; position none → {"at":{"offsets":{"0":…,"1":…},"turn":0}}
nothing new from kafka://kafka:9092/events: shapeshift.events is unchanged
nothing new from kafka://kafka:9092/events: shapeshift.events is unchanged
```

```sh
# on your machine
C=./workshop/05-switching/compare.sh
$C reset 4
$C table 4 flink "SELECT id, \"user\", page, epoch_us(\"at\"), kafka_partition, kafka_offset FROM lake.flink.events"
$C table 4 shapeshift "SELECT id, \"user\", page, epoch_us(\"at\"), kafka_partition, kafka_offset FROM lake.shapeshift.events"
$C same 4 flink shapeshift
```

**Resources against lag, at two intervals.** A probe ([`probes/event.sh`](probes/event.sh)) writes
one event; `compare.sh lag` times how long until each side's table shows it, while it samples
Flink's two containers, or measures each of shapeshift's runs. First at 10 s: Flink's checkpoint
interval, and a run every 10 s:

```sh
# on your machine
C=./workshop/05-switching/compare.sh
$C lag 4 flink --services flink-jobmanager,flink-taskmanager --shared kafka,polaris --config flink/catalog.sql,flink/events.sql --steps steps/flink.txt --label "every 10 s" --spread 10 --probe 'bash $WORKSHOP/05-switching/probes/event.sh' --seen "SELECT count(*) FROM lake.flink.events WHERE id = '\$PROBE'"
$C lag 4 shapeshift --loop 10 --services lab --shared kafka,polaris --config events.spec.yaml --steps steps/shapeshift-stream.txt --label "every 10 s" --spread 10 --probe 'bash $WORKSHOP/05-switching/probes/event.sh' --seen "SELECT count(*) FROM lake.shapeshift.events WHERE id = '\$PROBE'" -- 'shapeshift shape -s $WORKSHOP/05-switching/events.spec.yaml --insecure-catalog'
```

Then at 30 s. Flink's interval is the job's, so cancel it and submit the same job with 30 s, into a
table of its own (the job is rewritten with `sed` into your work directory); shapeshift's is the
schedule's, into a table of its own too:

```sh
# on your machine
./workshop/kit/shell.sh bash -c 'curl -s -X PATCH "flink-jobmanager:8081/jobs/$(curl -s flink-jobmanager:8081/jobs/overview | jq -r ".jobs[] | select(.state == \"RUNNING\") | .jid")?mode=cancel"'
./workshop/kit/shell.sh bash -c "sed 's/10s/30s/; s/lake\.flink\.events/lake.flink.events_30/g; s/flink-events/flink-events-30/' \$WORKSHOP/05-switching/flink/events.sql > /lab/events-30.sql"
./workshop/kit/exec.sh flink-jobmanager bash -c '. /lab/.polaris.env && sed "s|@CREDENTIAL@|$SHAPESHIFT_CATALOG_CREDENTIAL|" /workshop/05-switching/flink/catalog.sql > /tmp/catalog.sql && /opt/flink/bin/sql-client.sh -i /tmp/catalog.sql -f /lab/events-30.sql; rc=$?; rm -f /tmp/catalog.sql; exit $rc' | grep -E 'Job ID|ERROR'
C=./workshop/05-switching/compare.sh
$C lag 4 flink --services flink-jobmanager,flink-taskmanager --shared kafka,polaris --config flink/catalog.sql,flink/events.sql --steps steps/flink.txt --label "every 30 s" --spread 30 --probe 'bash $WORKSHOP/05-switching/probes/event.sh' --seen "SELECT count(*) FROM lake.flink.events_30 WHERE id = '\$PROBE'"
$C lag 4 shapeshift --loop 30 --services lab --shared kafka,polaris --config events.spec.yaml --steps steps/shapeshift-stream.txt --label "every 30 s" --spread 30 --probe 'bash $WORKSHOP/05-switching/probes/event.sh' --seen "SELECT count(*) FROM lake.shapeshift.events_30 WHERE id = '\$PROBE'" -- 'shapeshift shape -s $WORKSHOP/05-switching/events.spec.yaml --catalog http://polaris:8181/api/catalog --warehouse lake --insecure-catalog --table shapeshift.events_30'
```

Every side read the whole topic, the probes included. Once each has caught up (Flink at its next
checkpoint, shapeshift at one more run), the 30 s tables hold the same rows:

```sh
# in the lab shell
shapeshift shape -s $T/events.spec.yaml --catalog http://polaris:8181/api/catalog --warehouse lake --insecure-catalog --table shapeshift.events_30 > /dev/null 2>&1
want=$(duck "SELECT count(*) FROM lake.shapeshift.events_30")
until [ "$(duck "SELECT count(*) FROM lake.flink.events_30")" = "$want" ]; do sleep 3; done
echo "both hold $want events"
```

```sh
# on your machine
C=./workshop/05-switching/compare.sh
$C table 4 flink "SELECT id, \"user\", page, epoch_us(\"at\"), kafka_partition, kafka_offset FROM lake.flink.events_30"
$C table 4 shapeshift "SELECT id, \"user\", page, epoch_us(\"at\"), kafka_partition, kafka_offset FROM lake.shapeshift.events_30"
$C same 4 flink shapeshift
$C card 4
```

```text
Module 4 — From Flink (streaming SQL)
                                    flink                                   shapeshift
  [every 10 s] lag (median / max)   5.7 / 9.3 s                             10.4 / 10.4 s
  [every 10 s] CPU over the window  2.1 s in 27 s                           0.3 s in 48 s
  [every 10 s] peak memory          1012.8 MiB (VmHWM, summed)              15.9 MiB (rusage, largest of 6 runs)
  [every 30 s] lag (median / max)   13.5 / 15.9 s                           12.3 / 19.5 s
  [every 30 s] CPU over the window  3.5 s in 82 s                           0.3 s in 87 s
  [every 30 s] peak memory          1.1 GiB (VmHWM, summed)                 15.7 MiB (rusage, largest of 4 runs)
  containers                        2: flink-jobmanager, flink-taskmanager  1: lab
  image bytes                       865.1 MiB                               473.8 MiB
  config lines written              32 in 2 file(s)                         18 in 1 file(s)
  steps to the first row            6                                       3
  table                             1012 rows, f6875d2636e7                 1012 rows, f6875d2636e7
  tables: the same rows on every side
  shared by both sides (not counted above): kafka, polaris
  versions: Flink 1.20.5, Iceberg 1.12.0, Kafka SQL connector 3.4.0; shapeshift 0.7.0-dev
```

(An example from one machine: your numbers will differ.) Each side's lag is about its interval
(half of it on average, all of it at worst) plus the time to commit; what changes with the
interval is the cost. Flink's cluster holds its memory between checkpoints whatever the interval;
a run every 30 s does a third of the starts a run every 10 s does, and between runs nothing of
shapeshift is running.

**Where Flink is the better choice:** anything that keeps state across records: windows,
aggregates over time, joins across streams. shapeshift computes none of these. A Flink job processes each record as it arrives, so a sink that
takes records as they come (another Kafka topic, say) can see results in under a second; an
Iceberg table, on either side, changes only at a commit. Where shapeshift is: a topic into a table
with no cluster to run, memory only while a run runs, and the offsets kept in the table, so a run
that failed is simply run again.

Leave Flink's 30 s job running: module 5 reads its metrics.

**Checkpoint 4:** `compare.sh same 4 flink shapeshift` says `same rows`; the card shows a lag
for both sides at both intervals.

## Module 5 — For DevOps: footprint, monitoring, a Kafka cluster move

**Footprint and upgrades.** shapeshift is one binary (or one image with it), and what a run needs
is its spec. The others are JVM services whose plugins are built for one version of their host:
Iceberg's runtime jar names the Flink version it is for, Flink's Kafka connector too, and Spark's
names Spark's version and Scala's:

```sh
# on your machine
./workshop/kit/exec.sh flink-jobmanager bash -c 'ls /opt/flink/lib | grep -E "iceberg|kafka|hadoop"'
grep -o 'iceberg-spark-runtime-[^ ]*\.jar' workshop/kit/spark/Dockerfile | head -1
./workshop/kit/shell.sh bash -c 'ls -l "$(command -v shapeshift)" | awk "{print \$5, \$9}"; shapeshift --version'
```

```text
flink-sql-connector-kafka-3.4.0-1.20.jar
hadoop-client-api-3.4.3.jar
hadoop-client-runtime-3.4.3.jar
iceberg-flink-runtime-1.20-1.12.0.jar
iceberg-spark-runtime-4.1_2.13-1.12.0.jar
17711720 /usr/local/bin/shapeshift
shapeshift 0.7.0-dev
```

An upgrade of Flink to another minor version is a new Iceberg runtime and a new Kafka connector,
each a release of its own project, and the jobs restarted (from a savepoint, to keep their state);
of Spark, a new runtime jar per Spark and Scala version. An upgrade of shapeshift is the binary
replaced: a run in progress finishes on the old one, the next starts on the new, and the table
and its recorded positions are the same files. (The lab's binary is built with every feature the
workshop teaches, so it is larger than the released one.)

**Monitoring.** Each run writes its numbers with `--metrics-file`, in the Prometheus text format,
which track 04's dashboard reads (module 3 there). The Kafka source's series say how far behind
the table is:

```sh
# in the lab shell
mkdir -p metrics
shapeshift shape -s $T/events.spec.yaml --insecure-catalog --metrics-file metrics/events.prom > /dev/null 2>&1
grep -E '^shapeshift_(run_last_(exit_status|duration_seconds|rows_out)|sync_(lag_records|lag_seconds|headroom_seconds))' metrics/events.prom
```

```text
shapeshift_run_last_duration_seconds{dataset="events",command="shape"} 0.118261025
shapeshift_run_last_exit_status{dataset="events",command="shape"} 0
shapeshift_run_last_rows_out{dataset="events",command="shape"} 6
shapeshift_sync_headroom_seconds{dataset="events",command="shape",budget="retention"} 604800
shapeshift_sync_lag_records{dataset="events",command="shape"} 0
shapeshift_sync_lag_seconds{dataset="events",command="shape"} 0
```

Flink's are in its REST API (and its metric reporters, JMX or Prometheus, when configured): the
jobs, and each one's checkpoints, whose last completion says how stale its table is. Connect's are
JMX beans (an exporter turns them into Prometheus series) and its REST API's connector status.
The consumer groups the JVM side commits are a third view, which `shapeshift lag` reads without
joining them: Flink commits the 30 s job's offsets at each checkpoint, to `flink-events-30`:

```sh
# in the lab shell
curl -s flink-jobmanager:8081/jobs/overview | jq -c '.jobs[] | {name, state}'
shapeshift lag --spec $T/events.spec.yaml --group flink-events-30
```

```text
{"name":"events-to-iceberg","state":"RUNNING"}
{"name":"events-to-iceberg","state":"CANCELED"}
events, group flink-events-30 on cluster 5L6g3nShT-eMCtK--X86sw: 0 offset(s) behind in 0 of 2 partition(s)
```

What a cluster costs with nothing to do: stop the job and sample Flink's containers for 30 s.
Between runs, shapeshift has nothing running to sample.

```sh
# on your machine
./workshop/kit/shell.sh bash -c 'for j in $(curl -s flink-jobmanager:8081/jobs/overview | jq -r ".jobs[] | select(.state == \"RUNNING\") | .jid"); do curl -s -X PATCH "flink-jobmanager:8081/jobs/$j?mode=cancel"; done'
./workshop/05-switching/compare.sh lag 5 flink --services flink-jobmanager,flink-taskmanager --idle 30 --label idle
./workshop/05-switching/compare.sh card 5
```

A session cluster with no high availability keeps its jobs only while its job manager runs: a
restart of the container (`stop.sh` and `up.sh`) leaves it with none, and each is submitted again.
The job's progress was in its checkpoints, and they went with it. The group's offsets in Kafka do
not stand in for them: Flink commits those after a checkpoint, apart from Iceberg's commit, so
resuming from them can read a record twice or not at all. So drop the table first, and the job
submitted again replays the topic into it whole (`scan.startup.mode` is `earliest-offset`). In
the lab shell, `bash $T/drop.sh flink events` drops the 10-second job's table, and
`bash $T/drop.sh flink events_30` the 30-second job's ([`drop.sh`](drop.sh): one call to the
catalog, the files kept; Flink's own `DROP TABLE` asks for a purge, which the kit's Polaris
refuses).
A replay rebuilds the table only from what the topic still holds: the kit's broker keeps seven
days (Kafka's default), plenty here, but a topic whose retention has dropped records cannot
rebuild a table that held them. A production job keeps its state instead: it is stopped with a savepoint and started from it,
or restored from a retained checkpoint on durable storage, and Iceberg's sink restores its own
commit state with it.

**A Kafka cluster move.** A second cluster, `kafka-new`, is the new side. MirrorMaker 2 (in
Kafka's own image, [`mm2.properties`](mm2.properties)) copies the topic `clicks` to it as
`old.clicks`, keeps each record's timestamp, and writes the group `dash`'s offsets there,
translated. `shapeshift transition check` reads both sides and rules whether the copy is sound,
copying nothing itself (track 03, module 6). Stop Flink and start the new cluster:

```sh
# on your machine
./workshop/kit/stop.sh flink-jobmanager flink-taskmanager
./workshop/kit/up.sh kafka kafka-new
```

Ten clicks on the old cluster, read to the end by a consumer group `dash`, then MirrorMaker 2
started in the new cluster's container:

```sh
# in the lab shell
until kcat -b kafka-new:9092 -L > /dev/null 2>&1; do sleep 1; done
seq 1 10 | awk '{u = ($1 % 3 == 0) ? "ada" : ($1 % 3 == 1 ? "grace" : "linus"); printf "%s\t{\"user\": \"%s\", \"page\": \"/p/%d\"}\n", u, u, $1}' | kcat -b kafka:9092 -P -t clicks -K '\t'
kcat -b kafka:9092 -G dash -o beginning -e -q clicks > /dev/null
```

```sh
# on your machine
./workshop/kit/exec.sh kafka-new bash -c 'nohup /opt/kafka/bin/connect-mirror-maker.sh /workshop/05-switching/mm2.properties > /tmp/mm2.log 2>&1 &'
```

The check keeps a journal beside its spec, so copy the spec into your work directory. Until the
copy is complete and the group's offsets are there, the verdict is not `proven`; check again until
it is:

```sh
# in the lab shell
cp $T/transition.yaml .
until rm -f transition.journal && shapeshift transition check --spec transition.yaml --require proven > /dev/null 2>&1; do sleep 5; done
rm -f transition.journal
shapeshift transition check --spec transition.yaml --summary-json > transition.json
jq -c '.transition | {state, behind_records}' transition.json
rm -f transition.journal
shapeshift transition check --spec transition.yaml
```

```text
{"state":"proven","behind_records":0}
transition: proven
  behind: 0 record(s) over 2 partition(s); old side fenced
  records: 2 range(s); every record both sides hold was compared (10), all equal
  groups: 2 position(s) checked; 8 record(s) will be read again; 0 not yet judged
  …
```

`8 record(s) will be read again`: MirrorMaker 2 translates a group's offset through the offset
syncs it records, which it writes only every so often, so the translated position on the new
side can be behind the group's on the old one. A consumer moved now reads those records again:
fine for an idempotent consumer (a shapeshift table keyed by partition and offset is one), not for
one that is not. The check says how many, before anything moves. Stop the new cluster:

```sh
# on your machine
./workshop/kit/stop.sh kafka-new
```

**Where the JVM side is the better choice:** a platform already run by people who know it, with
its metrics, dashboards and on-call runbooks; Connect's and Flink's own scaling and failover
across many workers; and MirrorMaker 2 itself, which copies, while `transition check` only
referees.

**Checkpoint 5:** `transition.json` says `proven`, 0 behind; the card shows Flink's idle cluster.

## Module 6 — Deciding: the scorecard, what to keep, a switch

**The scorecard.** Every side you measured, every module:

```sh
# on your machine
./workshop/05-switching/compare.sh card
```

Read it with the module each part came from. Then decide, per pipeline, with your own numbers:

| Keep the old tool when | Consider shapeshift when |
|---|---|
| The job joins, aggregates or windows (Spark, Flink) | The job is records to a table: shaping, drift, merges, deletes |
| Results must change within seconds, continuously (Connect, Flink) | A table fresh to its schedule is enough |
| The data outgrows one machine (Spark) | A run's data fits one machine |
| A platform team runs the JVM services already, and well | Each JVM service exists only for this job |
| The pipeline fans many topics to many tables from one worker (Connect) | Each table has its own spec and schedule |

**A switch, rehearsed.** The batch job of module 3 moves from Spark to shapeshift. Readers read
`lake.prod.orders`, which Spark keeps; shapeshift runs beside it, on the same days, into
`lake.prod.orders_next`. The two are compared until you trust them, then the name moves. Start
Spark again, and make a third and a fourth day: day 3 ships 2,000 orders and has one order with a
negative amount (a bad record from the source); day 4 ships 2,000 more.

```sh
# on your machine
./workshop/kit/up.sh catalog spark
```

```sh
# in the lab shell
duck "CREATE SCHEMA IF NOT EXISTS lake.prod"
seq 1 2000 | awk '{printf "{\"id\": %d, \"customer\": \"c%d\", \"amount\": %.2f, \"status\": \"shipped\", \"updated_at\": \"2026-11-04T09:00:00Z\"}\n", $1, $1 % 97, ($1 % 500) / 4}' > day3.jsonl
printf '{"id": 20001, "customer": "c7", "amount": -5.00, "status": "new", "updated_at": "2026-11-04T09:30:00Z"}\n' >> day3.jsonl
seq 2001 4000 | awk '{printf "{\"id\": %d, \"customer\": \"c%d\", \"amount\": %.2f, \"status\": \"shipped\", \"updated_at\": \"2026-11-05T09:00:00Z\"}\n", $1, $1 % 97, ($1 % 500) / 4}' > day4.jsonl
cp day1-10000.jsonl day1.jsonl; cp day2-10000.jsonl day2.jsonl
```

**1. Both, on the same source.** Days 1 and 2 on each side:

```sh
# on your machine
for d in 1 2; do
  ./workshop/kit/exec.sh spark bash -c ". /lab/.polaris.env && /opt/spark/bin/spark-sql --properties-file /workshop/05-switching/spark/lake.conf --conf spark.sql.catalog.lake.credential=\$SHAPESHIFT_CATALOG_CREDENTIAL -d src=/lab/day$d.jsonl -d table=lake.prod.orders -f /workshop/05-switching/spark/merge.sql" > /dev/null 2>&1
done
```

```sh
# in the lab shell
C="--catalog http://polaris:8181/api/catalog --warehouse lake --insecure-catalog"
for d in 1 2; do shapeshift shape -s $T/orders.spec.yaml -i day$d.jsonl $C --table prod.orders_next > /dev/null 2>&1; done
```

**2. Compare the tables with DuckDB.**

```sh
# on your machine
C=./workshop/05-switching/compare.sh
$C reset 6
$C table 6 spark "SELECT id, customer, amount, status, epoch_us(updated_at) FROM lake.prod.orders"
$C table 6 shapeshift "SELECT id, customer, amount, status, epoch_us(updated_at) FROM lake.prod.orders_next"
$C same 6 spark shapeshift
```

**3. Check the old pipeline's table with the rules you will keep.** `shapeshift check` runs a
spec's quality rules (track 04, module 4) against a table another engine writes, and reads it
without writing. [`orders-rules.yaml`](orders-rules.yaml) holds the rules: a customer on every
order, a known status, no negative amount (`quarantine`: a row a shapeshift run would keep out),
one row per id. The table is Spark's, through the catalog: `--catalog`, `--warehouse`, and the
table as `<namespace>.<name>`. Over plain http to another machine the credentials are refused:

```sh
# in the lab shell — this one fails on purpose
shapeshift check prod.orders --spec $T/orders-rules.yaml --catalog http://polaris:8181/api/catalog --warehouse lake
```

```text
Error: spec error: refusing to send catalog credentials over plain http to polaris:8181, where anyone on the path could read them: use https (only on a network trusted on its own terms, --insecure-catalog allows it)
```

The kit's network is one to trust on its own terms, so `--insecure-catalog`. `--event-time` names
the column the table's freshness is read from; `--summary-json` prints the report as JSON, and
`--metrics-file` writes its numbers for the dashboard:

```sh
# in the lab shell
mkdir -p metrics
shapeshift check prod.orders --spec $T/orders-rules.yaml $C --event-time updated_at --metrics-file metrics/check.prom 2>/dev/null
shapeshift check prod.orders --spec $T/orders-rules.yaml $C --event-time updated_at --summary-json 2>/dev/null > check-1.json
jq -c '{ok, rows_read: .rows.read, snapshot_id}' check-1.json
grep -c '^shapeshift_check_last' metrics/check.prom
```

```text
checked prod.orders at snapshot 3634545622089892243: 15000 row(s) in 1 data file(s) from 2 snapshot(s)
quality: 15000 row(s) checked against 4 rule(s): all held
volume: 2 snapshot(s), 25000 row(s) added
  … append +10000 at …
  … overwrite +15000 -10000 at …
freshness: the newest `updated_at` read is 2026-11-03T09:00:00Z (…)
last commit: … (…)
next: --since 3634545622089892243
{"ok":true,"rows_read":15000,"snapshot_id":"3634545622089892243"}
11
```

Day 3 on both sides. A scheduled check reads only what came since the last one: `--since` the
`snapshot_id` it reported. Spark's MERGE rewrote the files it touched, so those are read whole,
and the report says so. The negative amount is a breach, so the check exits 1:

```sh
# on your machine
./workshop/kit/exec.sh spark bash -c ". /lab/.polaris.env && /opt/spark/bin/spark-sql --properties-file /workshop/05-switching/spark/lake.conf --conf spark.sql.catalog.lake.credential=\$SHAPESHIFT_CATALOG_CREDENTIAL -d src=/lab/day3.jsonl -d table=lake.prod.orders -f /workshop/05-switching/spark/merge.sql" > /dev/null 2>&1
```

```sh
# in the lab shell
shapeshift shape -s $T/orders.spec.yaml -i day3.jsonl $C --table prod.orders_next > /dev/null 2>&1
SINCE="$(jq -r .snapshot_id check-1.json)"
```

```sh
# in the lab shell — this one fails on purpose
shapeshift check prod.orders --spec $T/orders-rules.yaml $C --since $SINCE --event-time updated_at 2>/dev/null
```

```text
checked prod.orders at snapshot 3075942777941265304 since 3634545622089892243: 15001 row(s) in 1 data file(s) from 1 snapshot(s)
quality: 15001 row(s) checked against 4 rule(s): 1 broke a rule, 1 a quarantine or error rule
  range(amount): 1 of 15001 failed (quarantine); first in file:/warehouse/lake/prod/orders/data/00000-….parquet at 15000: -5.0
volume: 1 snapshot(s), 15001 row(s) added
  3075942777941265304 overwrite +15001 -15000 at …
…
```

```sh
# in the lab shell
shapeshift check prod.orders --spec $T/orders-rules.yaml $C --since $SINCE --summary-json 2>/dev/null > check-2.json || true
jq -c '{ok, breach, rows_breaching: .quality.rows_breaching}' check-2.json
```

```text
{"ok":false,"breach":true,"rows_breaching":1}
```

The old pipeline wrote a row the rules would keep out. shapeshift's shadow table has it too (its
spec has no rules yet), so the two still agree; once you trust the rules, put them in the spec's
`quality:` and a run keeps such rows out of the table, in its rejects. Compare again:

```sh
# on your machine
C=./workshop/05-switching/compare.sh
$C table 6 spark "SELECT id, customer, amount, status, epoch_us(updated_at) FROM lake.prod.orders"
$C table 6 shapeshift "SELECT id, customer, amount, status, epoch_us(updated_at) FROM lake.prod.orders_next"
$C same 6 spark shapeshift
```

**4. Cut over.** Take Spark's job out of the scheduler (here: stop running it). Then move the
name: Spark's table is kept as `prod.orders_spark`, and shapeshift's becomes `prod.orders`
([`rename.sh`](rename.sh): one call to the catalog for each; the files of both stay where they
are). Readers that name `lake.prod.orders` now read shapeshift's table, and day 4 is shapeshift's:

```sh
# in the lab shell
bash $T/rename.sh prod orders orders_spark
bash $T/rename.sh prod orders_next orders
shapeshift shape -s $T/orders.spec.yaml -i day4.jsonl $C --table prod.orders 2>&1 | grep merged
duck "SELECT status, count(*) FROM lake.prod.orders GROUP BY 1 ORDER BY 1"
```

```text
lake.prod.orders is now lake.prod.orders_spark
lake.prod.orders_next is now lake.prod.orders
merged on (id): 2000 key(s) — 2000 updated, 0 inserted; 2000 prior row(s) replaced
new|6001
paid|5000
shipped|4000
```

**5. A way back.** Keep it until the new side has run long enough to trust: Spark's table, its job,
and the days since the cut-over. Going back is the same two renames the other way, then Spark's
job run for each day since (its MERGE gives the same result run again). Rehearse it now:

```sh
# in the lab shell
bash $T/rename.sh prod orders orders_next
bash $T/rename.sh prod orders_spark orders
```

```sh
# on your machine
./workshop/kit/exec.sh spark bash -c ". /lab/.polaris.env && /opt/spark/bin/spark-sql --properties-file /workshop/05-switching/spark/lake.conf --conf spark.sql.catalog.lake.credential=\$SHAPESHIFT_CATALOG_CREDENTIAL -d src=/lab/day4.jsonl -d table=lake.prod.orders -f /workshop/05-switching/spark/merge.sql" > /dev/null 2>&1
C=./workshop/05-switching/compare.sh
$C table 6 spark "SELECT id, customer, amount, status, epoch_us(updated_at) FROM lake.prod.orders"
$C table 6 shapeshift "SELECT id, customer, amount, status, epoch_us(updated_at) FROM lake.prod.orders_next"
$C same 6 spark shapeshift
```

Both tables hold days 1 to 4, the same rows: the cut-over can be made again whenever you choose.
A streaming switch goes the same way, with one more thing to move: the consumer's position. Run
both on the same topic (each keeps its own: Connect and Flink in a consumer group, shapeshift in
its table), compare, stop the old, and keep its group's offsets as the way back.

When you are done, `./workshop/kit/down.sh` (on your machine) stops the kit and keeps nothing but
`workshop/work`.

**Checkpoint 6:** `compare.sh same 6 spark shapeshift` says `same rows`; `check-1.json` is `ok`;
`check-2.json` is a breach of 1 row; `lake.prod.orders` and `lake.prod.orders_next` hold days 1 to 4.

## Errors you will meet

| You see | Why | Fix |
|---|---|---|
| `compare.sh reads the kit's containers: run it without LAB_LOCAL` | `compare.sh` runs on your machine and needs the engine | Run it from the workspace root, in a terminal on your machine |
| `the kit's spark is not running: ./workshop/kit/up.sh <its profile>` | The side's service is stopped (each module stops the last one's) | `./workshop/kit/up.sh spark` (or `flink`, `iceberg-sink`, `kafka-new`) |
| `<side>'s command failed (exit N): nothing recorded` | The measured line failed; its output is above | Run the line by hand in the lab shell (or `exec.sh`) and fix it |
| `DIFFERENT: … has N rows (…), … has M (…)` (exit 1) | The two tables hold different rows, or one side has not caught up | Wait for the side's commit (Connect, Flink) or run it once more; compare the queries |
| `probe … not seen after 600 s` | The side is not running: a job cancelled, a connector failed, the loop's command failing | Check the job, the connector's status, or `workshop/work/compare/.loop-*.log` |
| `Commit timeout reached` (Connect's log) | The sink's coordinator did not hear from every partition's worker within 30 s | Wait: the first commits of a new worker can take a round or two |
| `cannot append: the table's column `…` is missing from this write` | A table that gained a column (a spec without `schema: strict` inferred a new field) written by a spec that lacks it | Add the column to `columns:`, or write a new table |
| `refusing to send catalog credentials over plain http` | The catalog is http and not this machine | https; `--insecure-catalog` on a network you trust |
| `Unable to make field private final java.lang.Object[] java.util.Arrays$ArrayList.a accessible` (Flink's log, the job restarting) | A Flink configuration without the JDK `--add-opens` options the image ships | Keep `env.java.opts.all` from Flink's own `config.yaml` (the kit's has it) |
| `is not in the list of allowed locations` (403, renaming) | Polaris keeps a table's files under its namespace, so it renames within one namespace only | Rename inside the namespace |
| `Required module 'pytz' failed to import` (`duck`) | A lab shell built before `pytz` was added: its DuckDB client cannot print a `TIMESTAMP WITH TIME ZONE` value, which Spark and Flink write | Rebuild the lab shell (`LAB_REBUILD=1 ./workshop/kit/up.sh`), or read the column as text in the SQL: `CAST(updated_at AS VARCHAR)` |
| `quality: … breached` (exit 1, `check`) | A row of the table breaks a `quarantine` or `error` rule | Fix the source, or the rule; a shapeshift run with the rule keeps such rows out |

## Next

The scorecard is yours: run it again on the machine you would run the job on, with your own data
and your own settings for the other tool, before you decide.
