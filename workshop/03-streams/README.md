# Track 03 — Streams: change feeds and pushed records (one day)

**Who:** you finished track 01, and track 02's modules 4 (upserts) and 7 (pulled sources) help.
**You arrive asking:** "My data does not arrive as files of rows. It arrives as changes from a
database, as records on a Kafka topic, as posts from an app. Can shapeshift keep a table level
with that?" **You leave with:** change feeds applied by hand and with the presets; a real
Debezium feed from Postgres and from MySQL, through Kafka Connect, applied out of order and
replayed; the snapshot handoff understood; a table seeded and followed with `shapeshift sync`;
versions, tombstones and changelogs; a pull on a schedule and its lag; records pushed to the
console; and a Kafka topic read into a table, a consumer group's lag, and a copied topic
refereed.

| # | Module | Time |
|---|---|---|
| 1 | Change feeds: `changes:` by hand, then the presets | 45 min |
| 2 | Debezium from Postgres and MySQL; the snapshot handoff; `sync` | 120 min |
| 3 | Versions and tombstones; `plan`; changelogs; Flink CDC | 60 min |
| 4 | Incremental pulls as a near-stream | 40 min |
| 5 | Push: connectors and the ingest listener | 40 min |
| 6 | The Kafka source, `lag` and `transition` | 60 min |

**What shapeshift is here, and what it is not.** Every stream in this track is applied in
**runs**: a feed of changes applied as a merge, a batch of pushed records sealed and landed, a
topic drained up to where it ended when the run began. A run is bounded and commits once; the
next run goes on from where it stopped. shapeshift is not a stream processor: it keeps no
consumer running between runs, and it computes no windows or joins. A table is as fresh as its
schedule.

## Before you start

This track uses Postgres and MySQL (the same small `shop` database as track 02), and in modules
2 and 6 Kafka, Kafka Connect with Debezium and, briefly, Polaris. Kafka and Connect are the
kit's heaviest services (the track wants about 6 GB of memory free with them up), so they start
only in the modules that need them, and module 3 stops them.

```bash
./workshop/kit/up.sh db    # Postgres and MySQL; the lab shell has kcat, a Kafka client
./workshop/kit/shell.sh
```

In the lab shell:

```sh
# in the lab shell
T=$WORKSHOP/03-streams
D=$T/data
```

Check a module with `./workshop/03-streams/verify.sh <module>`. `--run` starts clean (the work
directory, both databases, Kafka, Connect and Polaris) before running the README.

## Module 1 — Change feeds: `changes:` by hand, then the presets

A file of rows says what a table holds. A **change feed** says what happened to it: this order
was created, that one changed, this one was removed. Apply it to a table and the table keeps the
current state, deletes included. The shop's app writes such a feed, an outbox, one change a line:

```sh
# in the lab shell
cat $D/outbox-mon.jsonl
```

```text
{"action": "created", "at": "2026-11-02T09:00:00Z", "order": {"id": 1, "customer": "Ada", "status": "new", "amount": 12.5}}
...
{"action": "heartbeat", "at": "2026-11-02T09:15:00Z"}
{"action": "changed", "at": "2026-11-02T09:20:00Z", "order": {"id": 1, "customer": "Ada", "status": "paid", "amount": 12.5}}
{"action": "removed", "at": "2026-11-02T09:25:00Z", "key": {"id": 2}}
...
```

[`outbox.spec.yaml`](outbox.spec.yaml) says how to read it, in `changes:`:

- `op` names the field that says what happened, and `insert`, `update`, `delete` and `skip`
  list its values for each kind. A value in `skip` is counted and ignored; a record whose `op`
  is in no list is a reject.
- `row` is where the row is (`order`); without it, the record itself is the row. Columns read
  their `from` paths against the row.
- `key_from` is where a delete's key is (`key`); without it, the row.
- `output.merge_on` is the key the changes apply on. `output.apply` is `upsert`, the default:
  the table holds the current state.

```sh
# in the lab shell
shapeshift shape -s $T/outbox.spec.yaml -i $D/outbox-mon.jsonl
duck "SELECT * FROM iceberg_scan('tables/outbox') ORDER BY id"
```

```text
shaped `orders` → tables/outbox (Iceberg)
rows_in=7 rows_out=6 rejected=0 parse_errors=0 row_groups=1 bytes=1758
changes: 3 insert(s), 2 update(s), 1 delete(s), 1 skipped
iceberg table metadata → tables/outbox/metadata/v1.metadata.json
merged on (id): 3 key(s) — 0 updated, 2 inserted; 0 prior row(s) replaced
  1 key(s) deleted; 0 live row(s) removed
  3 earlier occurrence(s) of a repeated key in the input were dropped (the last one wins)
  scanned 0 data file(s), pruned 0 by key bounds; 3 position delete(s) in 1 delete file(s)
1|Ada|paid|12.5
3|Linus|paid|99.99
```

Order 2 was created and removed, so the table never shows it. The next day's feed holds a
delete with no key, and an action the spec does not know:

```sh
# in the lab shell
shapeshift shape -s $T/outbox.spec.yaml -i $D/outbox-tue.jsonl
duck "SELECT * FROM iceberg_scan('tables/outbox') ORDER BY id"
jq -r .error tables/outbox.rejects.jsonl
```

```text
shaped `orders` → tables/outbox (Iceberg)
rows_in=5 rows_out=3 rejected=2 parse_errors=0 row_groups=1 bytes=1753
changes: 1 insert(s), 1 update(s), 1 delete(s)
malformed / rejected rows → tables/outbox.rejects.jsonl (0 parse, 2 shaped-out)
...
merged on (id): 3 key(s) — 1 updated, 1 inserted; 1 prior row(s) replaced
  1 key(s) deleted; 1 live row(s) removed
...
3|Linus|shipped|99.99
4|Hedy|new|45.0
the delete has no row at `order`
`action` is "refunded", which is none of the ops the spec names ("created", "changed", "removed", "heartbeat")
```

A delete that would match nothing by accident is refused, not applied; the rest of the run
lands. Without a version, a run applies its changes **in the order they arrive**, and within a
run each key's last change wins. That is right only for a feed that is already in order, which
module 3 comes back to.

**The presets.** A known feed needs only `changes.preset`. Debezium, from Postgres, writes each
change as an envelope: `op` (`c` create, `r` a row read by its snapshot, `u` update, `d`
delete), the row in `after`, the row before in `before`, and where the change was in the
database's log in `source`. [`debezium.spec.yaml`](debezium.spec.yaml) says only
`preset: debezium-postgres`:

```sh
# in the lab shell
head -1 $D/debezium-orders.jsonl | jq -c '{op, after, source: {snapshot: .source.snapshot, lsn: .source.lsn}}'
shapeshift shape -s $T/debezium.spec.yaml -i $D/debezium-orders.jsonl
duck "SELECT * FROM iceberg_scan('tables/dbz_orders') ORDER BY id"
```

```text
{"op":"r","after":{"id":101,"status":"paid","amount":"12.50"},"source":{"snapshot":"true","lsn":26843544}}
shaped `orders` → tables/dbz_orders (Iceberg)
rows_in=5 rows_out=5 rejected=0 parse_errors=0 row_groups=1 bytes=2155
changes: 3 insert(s), 1 update(s), 1 delete(s)
...
  1 key(s) deleted; 0 live row(s) removed
  tombstones: 1 written, 0 retired, 0 trimmed past the retention; 1 remembered
...
102|paid|3.00|26844232|1793869320000
105|new|8.00|26844016|1793869260000
```

The preset filled in `op`, the four lists, `row: after` and `key_from: before`, and it added two
columns: `cdc_lsn` (from `$.source.lsn`, the log sequence number) and `cdc_ts_ms` (when the
change was made). It orders the changes by `cdc_lsn`, so the order they arrive in no longer
matters. Shuffle the feed and apply it to another table:

```sh
# in the lab shell
shuf --random-source=<(yes) $D/debezium-orders.jsonl > shuffled.jsonl
shapeshift shape -s $T/debezium.spec.yaml -i shuffled.jsonl -o tables/dbz_shuffled 2>&1 | grep 'changes:'
duck "SELECT id, status, cdc_lsn FROM iceberg_scan('tables/dbz_shuffled') ORDER BY id"
```

```text
changes: 3 insert(s), 1 update(s), 1 delete(s)
102|paid|26844232
105|new|26844016
```

The same two rows. The presets, with what each reads and adds:

| Preset | Reads | Adds | Orders by |
|---|---|---|---|
| `debezium-postgres` | Debezium's envelope (the JSON converter with schemas off) | `cdc_lsn`, `cdc_ts_ms` | `[cdc_lsn]` |
| `debezium-mysql` | the same envelope from MySQL | `cdc_file`, `cdc_pos`, `cdc_row`, `cdc_ts_ms` | `[cdc_file, cdc_pos, cdc_row]` |
| `flink-cdc` | Flink CDC's changelog JSON, `{data, op}` (module 3) | nothing | arrival order |

A spec that sets a field itself keeps it; the preset fills in only what it leaves out. A change
feed runs from the command line; the console refuses a spec with `changes:`.

**Checkpoint 1:** `tables/outbox` holds orders 3 (`shipped`) and 4, with 2 rows in its rejects
file; `tables/dbz_orders` and `tables/dbz_shuffled` hold orders 102 (`paid`) and 105, with a
`cdc_lsn` column.

## Module 2 — Debezium from Postgres and MySQL; the snapshot handoff; `sync`

Now a real feed. Debezium runs inside Kafka Connect, reads the database's log (Postgres's
logical replication, MySQL's binlog) and writes every change to a Kafka topic, one per table.
The kit's Postgres runs with `wal_level=logical`, and MySQL writes a row binlog by default.
Start Kafka and Connect (Connect takes a minute or so to answer):

```sh
# on your machine
./workshop/kit/up.sh db kafka connect
```

**A connector for Postgres.** [`connect/pg-orders.json`](connect/pg-orders.json) asks Connect for
Debezium's Postgres connector on the shop's `orders`. Two settings are for shapeshift:
`tombstones.on.delete: false` (a delete's key comes from `before`, so Kafka's own null
tombstones are not needed) and `decimal.handling.mode: string` (a `numeric` as exact text). The
password is `${env:LAB_POSTGRES_PASSWORD}`, which Connect reads from its environment, so it is
never written in a connector's config. Registering prints the connector's name. If Connect
refuses the config, it prints Connect's answer instead and stops, so nothing waits for records
that will never come.

```sh
# in the lab shell
until curl -sf connect:8083/connectors > /dev/null; do sleep 2; done
curl -s -o reg.json -w '%{http_code}' -X PUT -H 'Content-Type: application/json' --data @$T/connect/pg-orders.json connect:8083/connectors/pg-orders/config | grep -qE '^20[01]$' && jq -r .name reg.json || { cat reg.json; false; }
until [ "$(kcat -b kafka:9092 -C -t pg.public.orders -o beginning -e -q 2>/dev/null | wc -l)" -ge 4 ]; do sleep 1; done
curl -s connect:8083/connectors/pg-orders/status | jq -c '[.connector.state, .tasks[].state]'
```

```text
pg-orders
["RUNNING","RUNNING"]
```

The connector began with a **snapshot**: it read the table's four orders as they stood and
wrote each as `op: r`. From here it streams the log. Make the shop busy: a new order, a payment,
a refund removed, a shipment, and order 101 deleted and created again. Then **drain** the topic
to JSON Lines, one change a line:

```sh
# in the lab shell
export PGPASSWORD=lab-pg MYSQL_PWD=lab-my
cat > changes.sql <<'EOF'
INSERT INTO orders VALUES (105, 2, 8.00, 'new', now());
UPDATE orders SET status = 'paid', updated_at = now() WHERE id = 102;
DELETE FROM orders WHERE id = 104;
UPDATE orders SET status = 'shipped', updated_at = now() WHERE id = 103;
DELETE FROM orders WHERE id = 101;
INSERT INTO orders VALUES (101, 1, 20.00, 'new', now());
UPDATE orders SET status = 'paid', updated_at = now() WHERE id = 105;
EOF
psql -h postgres -U lab -d shop -q -v ON_ERROR_STOP=1 -f changes.sql
until [ "$(kcat -b kafka:9092 -C -t pg.public.orders -o beginning -e -q | wc -l)" -ge 11 ]; do sleep 1; done
kcat -b kafka:9092 -C -t pg.public.orders -o beginning -e -q > pg-feed.jsonl
jq -c '[.op, (.after // .before).id, .source.lsn]' pg-feed.jsonl
```

```text
["r",101,26759944]
["r",102,26759944]
["r",103,26759944]
["r",104,26759944]
["c",105,26759984]
["u",102,26760888]
["d",104,26761040]
["u",103,26761152]
["d",101,26761304]
["c",101,26761416]
["u",105,26761672]
```

**Applied out of order.** [`pg-cdc.spec.yaml`](pg-cdc.spec.yaml) applies it with
`preset: debezium-postgres`. A feed is delivered late, retried and split in real life, so
shuffle it and apply it in three writes:

```sh
# in the lab shell
shuf --random-source=<(yes) pg-feed.jsonl > pg-shuffled.jsonl
split -n l/3 -d pg-shuffled.jsonl pg-part-
for p in pg-part-00 pg-part-01 pg-part-02; do shapeshift shape -s $T/pg-cdc.spec.yaml -i $p 2>&1 | grep -E 'changes:|stale|tombstones'; done
```

```text
changes: 2 insert(s), 1 update(s), 1 delete(s)
  tombstones: 1 written, 0 retired, 0 trimmed past the retention; 1 remembered
changes: 2 insert(s), 1 update(s), 1 delete(s)
  tombstones: 1 written, 0 retired, 0 trimmed past the retention; 2 remembered
changes: 2 insert(s), 1 update(s), 0 delete(s)
  1 change(s) were stale (not newer than the row by cdc_lsn), and the table kept its row
  tombstones: 0 written, 1 retired, 0 trimmed past the retention; 1 remembered
```

Some changes arrived after a newer one for their key: they were **stale** (not newer than the
key's row by `cdc_lsn`) and the table kept its row. A delete is remembered as a **tombstone**,
so a change for that key that arrives after it, as the snapshot row of order 104 may, does not
bring it back. Compare the table with the database:

```sh
# in the lab shell
duck "SELECT id, customer_id, amount, status FROM iceberg_scan('tables/pg_cdc') ORDER BY id" > pg-table.txt
psql -h postgres -U lab -d shop -At -F'|' -c "SELECT id, customer_id, amount, status FROM orders ORDER BY id" > pg-db.txt
diff pg-db.txt pg-table.txt && cat pg-table.txt
```

```text
101|1|20.00|new
102|2|3.00|paid
103|3|99.99|shipped
105|2|8.00|paid
```

**A replay changes nothing.** A run that failed is run again; a connector restarted from an
older offset sends what it sent before. Apply the whole feed once more:

```sh
# in the lab shell
shapeshift shape -s $T/pg-cdc.spec.yaml -i pg-feed.jsonl 2>&1 | grep -E 'changes:|stale|merged'
```

```text
changes: 6 insert(s), 3 update(s), 2 delete(s)
merged on (id): 5 key(s) — 0 updated, 0 inserted; 0 prior row(s) replaced
  5 change(s) were stale (not newer than the row by cdc_lsn), and the table kept its row
```

Every change was stale, and the rows are as they were.

**MySQL** is the same with [`connect/my-orders.json`](connect/my-orders.json): its connector
also needs a server id of its own and a topic for the schema history, and `time.precision.mode:
connect` writes a `DATETIME` as epoch milliseconds, which a `timestamp` column reads. The same
changes, the same three shuffled writes, with [`my-cdc.spec.yaml`](my-cdc.spec.yaml) and
`preset: debezium-mysql`, which orders by the binlog file, the position and the row within the
event:

```sh
# in the lab shell
curl -s -o reg.json -w '%{http_code}' -X PUT -H 'Content-Type: application/json' --data @$T/connect/my-orders.json connect:8083/connectors/my-orders/config | grep -qE '^20[01]$' && jq -r .name reg.json || { cat reg.json; false; }
until [ "$(kcat -b kafka:9092 -C -t my.shop.orders -o beginning -e -q 2>/dev/null | wc -l)" -ge 4 ]; do sleep 1; done
mysql -h mysql -u lab shop < changes.sql
until [ "$(kcat -b kafka:9092 -C -t my.shop.orders -o beginning -e -q | wc -l)" -ge 11 ]; do sleep 1; done
kcat -b kafka:9092 -C -t my.shop.orders -o beginning -e -q > my-feed.jsonl
jq -c '[.op, (.after // .before).id, .source.file, .source.pos, .source.row]' my-feed.jsonl | head -6
shuf --random-source=<(yes) my-feed.jsonl > my-shuffled.jsonl
split -n l/3 -d my-shuffled.jsonl my-part-
for p in my-part-00 my-part-01 my-part-02; do shapeshift shape -s $T/my-cdc.spec.yaml -i $p > /dev/null 2>&1; done
duck "SELECT id, customer_id, amount, status FROM iceberg_scan('tables/my_cdc') ORDER BY id" > my-table.txt
mysql -h mysql -u lab shop -N -B -e "SELECT id, customer_id, amount, status FROM orders ORDER BY id" | tr '\t' '|' > my-db.txt
diff my-db.txt my-table.txt && cat my-table.txt
```

```text
my-orders
["r",101,"binlog.000002",158,0]
["r",102,"binlog.000002",158,0]
["r",103,"binlog.000002",158,0]
["r",104,"binlog.000002",158,0]
["c",105,"binlog.000002",386,0]
["u",102,"binlog.000002",715,0]
101|1|20.00|new
102|2|3.00|paid
103|3|99.99|shipped
105|2|8.00|paid
```

What the MySQL order assumes: the binlog file names compare as strings, which holds while the
server keeps one basename and six-digit numbering. A changed `log_bin` basename, or a failover
to another server (whose binlog positions are its own), breaks it: rebuild the table from a new
snapshot then.

**The snapshot handoff.** A connector's snapshot and the stream after it meet at a point, and a
transaction open across that point belongs cleanly to neither. On Postgres it commits after the
snapshot was read, with log positions **below** the snapshot's. [`data/handoff-pg.jsonl`](data/handoff-pg.jsonl)
is a real feed taken that way (Debezium 2.7, Postgres 16): five rows snapshotted at LSN
22487464, while transaction 748 (update order 1, delete order 2, insert order 1000) was open; it
committed after, at LSNs 22487064 to 22487216.

```sh
# in the lab shell
jq -c '[.op, .source.txId, .source.lsn, (.after // .before).id, .after.status]' $D/handoff-pg.jsonl
```

```text
["r",749,22487464,1,"seed"]
["r",749,22487464,2,"seed"]
["r",749,22487464,3,"seed"]
["r",749,22487464,4,"seed"]
["r",749,22487464,5,"seed"]
["u",748,22487064,1,"inflight"]
["d",748,22487152,2,null]
["c",748,22487216,1000,"inflight-new"]
["u",750,22487664,3,"seed"]
```

Ordered by the LSN alone ([`handoff-lsn.spec.yaml`](handoff-lsn.spec.yaml): the same envelope by
hand, `order_by: [lsn]`, the snapshot's `r` an insert like any other), the transaction's update
and delete lose to the snapshot rows. With the preset ([`handoff.spec.yaml`](handoff.spec.yaml))
they win:

```sh
# in the lab shell
shapeshift shape -s $T/handoff-lsn.spec.yaml -i $D/handoff-pg.jsonl > /dev/null 2>&1
duck "SELECT id, status, amount FROM iceberg_scan('tables/handoff_lsn') ORDER BY id"
shapeshift shape -s $T/handoff.spec.yaml -i $D/handoff-pg.jsonl > /dev/null 2>&1
duck "SELECT id, status, amount, cdc_lsn FROM iceberg_scan('tables/handoff') ORDER BY id"
```

```text
1|seed|10
2|seed|20
3|seed|31
4|seed|40
5|seed|50
1000|inflight-new|1
1|inflight|999|22487064
3|seed|31|22487664
4|seed|40|0
5|seed|50|0
1000|inflight-new|1|22487216
```

The first table is wrong: order 1 is still `seed` and order 2, deleted, is back. The second is
what the database held. **Snapshot rows are older than every change**: the presets give a row
the connector read from the table as it stood (`op: r`) the lowest version, `cdc_lsn` 0 (on
MySQL an empty `cdc_file`, `cdc_pos` and `cdc_row` 0). A change to a key wins over its snapshot
row whatever order they arrive in, and a snapshot row only fills a key no change has touched; one
that arrives after its key's delete is refused by the tombstone. So writes need not stop while a
snapshot is taken. On MySQL the binlog is in commit order, so the transaction comes after the
snapshot anyway, and the rule changes nothing there.

**`shapeshift sync`: a table seeded while its changes follow.** A connector's snapshot holds a
long read of the whole table. `sync` does without it: the connector captures changes only
(`snapshot.mode: no_data`), and shapeshift reads the rows the table already holds itself, in
short chunks by primary key, the **seed**. Each `shapeshift sync --spec` is one bounded step:
the next seed chunk while chunks remain, then the feed drained from Kafka, committed with both
positions in one snapshot. A seed row goes in as a snapshot row (`op: r`), so it can never
overwrite a change, and nothing is held open between steps.

[`customers-sync.spec.yaml`](customers-sync.spec.yaml) keeps the shop's `customers` level:
`source.kafka` is the feed, `changes.preset: debezium-postgres`, and `sync.seed` the table to
seed from (`postgres`, as track 02.7's source takes it) and `chunk`, the rows a step reads (3
here, to see the steps; the default is 50,000). The rules: **start the capture first**, so no
change falls between a chunk and the feed; one table, one sync.
[`connect/pg-customers.json`](connect/pg-customers.json) captures `customers` with
`snapshot.mode: no_data`, under a `topic.prefix` of its own, `sync`: two connectors of one kind
with one prefix clash in Connect.

```sh
# in the lab shell
export SHAPESHIFT_POSTGRES_PASSWORD=lab-pg
curl -s -o reg.json -w '%{http_code}' -X PUT -H 'Content-Type: application/json' --data @$T/connect/pg-customers.json connect:8083/connectors/pg-customers/config | grep -qE '^20[01]$' && jq -r .name reg.json || { cat reg.json; false; }
until psql -h postgres -U lab -d shop -Atc "SELECT active FROM pg_replication_slots WHERE slot_name = 'lab_customers'" | grep -qx t; do sleep 1; done
psql -h postgres -U lab -d shop -qc "UPDATE customers SET country = 'IE', updated_at = now() WHERE id = 1; INSERT INTO customers VALUES (4, 'Hedy', 'AT', now())"
until [ "$(kcat -b kafka:9092 -C -t sync.public.customers -o beginning -e -q 2>/dev/null | wc -l)" -ge 2 ]; do sleep 1; done
shapeshift sync --spec $T/customers-sync.spec.yaml
shapeshift sync status --spec $T/customers-sync.spec.yaml
```

```text
pg-customers
shaped `customers` → tables/customers (Iceberg)
rows_in=5 rows_out=5 rejected=0 parse_errors=0 row_groups=1 bytes=2574
  source kafka: 2 new, 0 re-read, 0 already read; position none → {"at":{"offsets":{"0":2,"1":0},"turn":1}}
  feed: level; lag 0.0 s, 0 waiting; newest record 0.9 s old; headroom 7.0 d (retention)
  sync: seeding; seed 3 row(s) this step, 3 in all, more to read
changes: 4 insert(s), 1 update(s), 0 delete(s)
...
customers: seeding
  seed: 3 row(s) so far from `public.customers` of database `shop` (server 7713612689289941026), more to read
  feed: at {"offsets":{"0":2,"1":0},"turn":1}
```

The first step read customers 1 to 3 and the feed's two changes: `seeding`, more to read.
`sync status` prints what the table records and reaches neither source. Change the table again,
and take steps: the first held to one feed record with `--max-records`, the next with
`--max-wait` (it stops reading the feed after that long) and `--summary-json`:

```sh
# in the lab shell
psql -h postgres -U lab -d shop -qc "DELETE FROM customers WHERE id = 4; UPDATE customers SET name = 'Linus T.', updated_at = now() WHERE id = 3"
until [ "$(kcat -b kafka:9092 -C -t sync.public.customers -o beginning -e -q | wc -l)" -ge 4 ]; do sleep 1; done
shapeshift sync --spec $T/customers-sync.spec.yaml --max-records 1 2>&1 | grep -E 'source kafka|feed:|sync:'
shapeshift sync --spec $T/customers-sync.spec.yaml --max-wait 30s --summary-json > sync.json
jq -c '.sync | {state, seed, lag}' sync.json
```

```text
  source kafka: 1 new, 0 re-read, 0 already read; position {"at":{"offsets":{"0":2,"1":0},"turn":1}} → {"at":{"offsets":{"0":2,"1":1},"turn":0}} (stopped at a bound: the next run goes on from there)
  feed: catching-up; lag 0.6 s, 1 waiting; newest record 0.6 s old; headroom 7.0 d (retention)
  sync: catching-up; seed 0 row(s) this step, 3 in all, done
{"state":"level","seed":{"remaining":false,"rows":0,"rows_total":3},"lag":{"records":0,"seconds":0}}
```

`catching-up`: the bound left a record waiting. Then `level`: the seed is done and the step
applied every change the feed held. The `feed:` line and `sync` say how far behind the table is
(`lag`), how old the newest record is (`capture.age_seconds`: what grows when a capture stops)
and how long before the topic's retention lets go of a record the table has not read
(`headroom`). Run it in a loop or from cron; a step with nothing new commits nothing.

```sh
# in the lab shell
duck "SELECT id, name, country FROM iceberg_scan('tables/customers') ORDER BY id" > sync-table.txt
psql -h postgres -U lab -d shop -At -F'|' -c "SELECT id, name, country FROM customers ORDER BY id" > sync-db.txt
diff sync-db.txt sync-table.txt && cat sync-table.txt
```

```text
1|Ada|IE
2|Grace|US
3|Linus T.|FI
```

**The flags for a runner.** `sync` takes the run flags `shape` does. `--source-hosts` holds the
step to a list of hosts (the brokers, each broker the cluster names, the seed's database);
`--metrics-file` writes the step's numbers for Prometheus (track 04.3):

```sh
# in the lab shell — this one fails on purpose
shapeshift sync --spec $T/customers-sync.spec.yaml --source-hosts kafka:9092
```

```text
Error: source error: the source would connect to postgres:5432, which this run may not reach: it is not among the hosts its runner allows (--source-hosts)
```

```sh
# in the lab shell
mkdir -p metrics
shapeshift sync --spec $T/customers-sync.spec.yaml --source-hosts kafka:9092,postgres:5432 --metrics-file metrics/sync.prom > /dev/null 2>&1
grep '^shapeshift_sync_state' metrics/sync.prom
```

```text
shapeshift_sync_state{dataset="customers",command="sync",state="catching-up"} 0
shapeshift_sync_state{dataset="customers",command="sync",state="level"} 1
shapeshift_sync_state{dataset="customers",command="sync",state="seeding"} 0
```

`--insecure-source` lets the seed connect to Postgres without the certificate check that
`ca_file` gives, as in track 02.7:

```sh
# in the lab shell
grep -v ca_file $T/customers-sync.spec.yaml > customers-no-ca.yaml
shapeshift sync --spec customers-no-ca.yaml --insecure-source 2>&1 | head -2
```

```text
warning: --insecure-source: the source's credentials may go over the network unencrypted
nothing new from kafka://kafka:9092/sync.public.customers: tables/customers is unchanged
```

**Into a REST catalog.** A sync commits through a catalog like any merge (track 02.6), and
`--insecure-catalog` lets its credentials go over the kit's plain http. Start Polaris, and seed
a second table, `lake.shop.customers`, from the same table and feed with
[`customers-lake.spec.yaml`](customers-lake.spec.yaml). It reads two rows a step, and its
`level_within` is `5m`: a step that leaves records waiting is `level` all the same while they are
less than five minutes old, for a table whose readers can live with that much lag.

```sh
# on your machine
./workshop/kit/up.sh catalog
```

```sh
# in the lab shell
. /lab/.polaris.env
```

```sh
# in the lab shell — this one fails on purpose
shapeshift sync --spec $T/customers-lake.spec.yaml
```

```text
Error: spec error: refusing to send catalog credentials over plain http to polaris:8181, where anyone on the path could read them: use https (only on a network trusted on its own terms, --insecure-catalog allows it)
```

```sh
# in the lab shell
for step in 1 2; do shapeshift sync --spec $T/customers-lake.spec.yaml --insecure-catalog --max-records 1 2>&1 | grep -E 'feed:|sync:'; done
shapeshift sync --spec $T/customers-lake.spec.yaml --insecure-catalog 2>&1 | grep -E 'feed:|sync:'
duck "SELECT id, name, country FROM lake.shop.customers ORDER BY id"
```

```text
  feed: catching-up; lag 19.1 s, 3 waiting; newest record 16.6 s old; headroom 7.0 d (retention)
  sync: seeding; seed 2 row(s) this step, 2 in all, more to read
  feed: catching-up; lag 19.4 s, 2 waiting; newest record 16.9 s old; headroom 7.0 d (retention)
  sync: level; seed 1 row(s) this step, 3 in all, done
  feed: level; lag 0.0 s, 0 waiting; newest record 17.2 s old; headroom 7.0 d (retention)
  sync: level; seed 0 row(s) this step, 3 in all, done
1|Ada|IE
2|Grace|US
3|Linus T.|FI
```

The second step left records waiting and is `level` all the same, by `level_within`. `plan`
(module 3) reads a catalog's table the same way, and takes `--insecure-catalog` too:

```sh
# in the lab shell
shapeshift plan --spec $T/customers-lake.spec.yaml --insecure-catalog 2>&1 | grep -v WARN
```

```text
plan for `customers` → : unchanged
  safe: the table takes this write as it is: same columns, same partitioning
  safe: `schema: infer`: a run adds the columns it finds in its input as well; the plan judges the declared ones
```

**Checkpoint 2:** `tables/pg_cdc` and `tables/my_cdc` each hold the database's four orders (101
`new` at 20.00, 102 `paid`, 103 `shipped`, 105 `paid`); `tables/handoff_lsn` still shows order
2, `tables/handoff` does not; `tables/customers` holds customers 1, 2 and 3 as Postgres does, in
state `level`; and `lake.shop.customers` the same.

## Module 3 — Versions and tombstones; `plan`; changelogs; Flink CDC

Kafka, Connect and Polaris are not needed until module 6. Stop them to free their memory
(Kafka keeps its topics):

```sh
# on your machine
./workshop/kit/stop.sh connect kafka polaris
```

**A version of your own.** Module 1's outbox had no version, so its changes applied in arrival
order. Its envelope carries `at`, the time the app made the change.
[`outbox-ordered.spec.yaml`](outbox-ordered.spec.yaml) reads it into a column, `changed_at`
(`from: $.at`: a path that starts with `$` reads the whole record, not the row), and names it in
`order_by`:

- within a run, the change with the greatest version wins;
- against the table, a change applies only if it is **newer than the key's row**, else it is
  stale and the table keeps its row;
- a delete leaves a **tombstone**, the key and the version that deleted it, for
  `tombstone_retention` (30 days here; the default is 7): a change for that key that is not
  newer than its tombstone is stale too.

`order_by` columns are `int64`, `date`, `timestamp` or `string` (compared by bytes: zero-pad
numbers), written to the table like any column. With `key_from`, the version must come from the
envelope (`$.…`): a delete's key is the row before it changed, whose version is the live row's
own, so a version read from it would make every delete stale. Such a spec is refused.

```sh
# in the lab shell
for f in outbox-mon outbox-tue; do shapeshift shape -s $T/outbox-ordered.spec.yaml -i $D/$f.jsonl > /dev/null 2>&1; done
cat $D/outbox-late.jsonl
shapeshift shape -s $T/outbox-ordered.spec.yaml -i $D/outbox-late.jsonl 2>&1 | grep -E 'stale|tombstones'
```

```text
{"action": "changed", "at": "2026-11-02T09:15:00Z", "order": {"id": 3, "customer": "Linus", "status": "packed", "amount": 99.99}}
{"action": "changed", "at": "2026-11-02T09:22:00Z", "order": {"id": 2, "customer": "Grace", "status": "paid", "amount": 3.0}}
  2 change(s) were stale (not newer than the row by changed_at), and the table kept its row
  tombstones: 0 written, 0 retired, 0 trimmed past the retention; 2 remembered
```

Two late changes, both older than what the table knows: order 3's `packed` is older than its
`shipped` row, and order 2's `paid` is older than the delete that removed it. Without the
tombstone, that late update would have brought order 2 back. A newer change re-creates a deleted
key and retires its tombstone:

```sh
# in the lab shell
shapeshift shape -s $T/outbox-ordered.spec.yaml -i $D/outbox-wed.jsonl 2>&1 | grep -E 'stale|tombstones'
duck "SELECT id, status, amount, changed_at FROM iceberg_scan('tables/outbox_v') ORDER BY id"
```

```text
  tombstones: 0 written, 1 retired, 0 trimmed past the retention; 1 remembered
2|new|4.5|2026-11-04 09:00:00
3|shipped|99.99|2026-11-03 08:10:00
4|new|45.0|2026-11-03 08:00:00
```

The tombstones live in one small file under `metadata/` (an Iceberg Puffin file), named by every
snapshot; `compact` and `expire` (track 04.1) keep them. Set the retention longer than the
feed's worst delay: a change later than that, for a key deleted before it, brings the key back.

**`plan`: what a spec would do to a table, before it runs.** The table records its order, and a
later write that orders changes another way, or not at all, is refused before it writes a row,
since it could bring deleted rows back. `shapeshift plan` says so first, reading the table's
metadata and nothing else, so a CI job can run it on a pull request that edits a spec.
`--table` plans against a table other than the spec's own `output.path`:

```sh
# in the lab shell — this one fails on purpose
shapeshift plan --spec $T/outbox.spec.yaml --table tables/outbox_v
```

```text
plan for `orders` → tables/outbox_v: breaking
  breaking: the table's changes are ordered by `changed_at`; this spec has no `changes.order_by`
    instead: `changes.order_by: [changed_at]`
  breaking: the table remembers 1 deleted key(s), and a write that does not order its changes would ignore them and could bring those rows back
    instead: keep the change feed's `changes.order_by`
  safe: `schema: infer`: the table's columns this spec does not declare (changed_at) are judged as the table has them. A run reads them from its input: one whose input lacks one, or carries it as another type, is refused before it writes
plan: a run of this spec would be refused by the table (2 breaking change(s))
```

```sh
# in the lab shell
shapeshift plan --spec $T/outbox-ordered.spec.yaml
shapeshift plan --spec $T/outbox-ordered.spec.yaml --summary-json | jq -c '{verdict, ok, write}'
```

```text
plan for `orders` → tables/outbox_v: unchanged
  safe: the table takes this write as it is: same columns, same partitioning
  safe: `schema: infer`: a run adds the columns it finds in its input as well; the plan judges the declared ones
{"verdict":"unchanged","ok":true,"write":"merge"}
```

The verdicts: `create`, `unchanged`, `evolving` (a change a run accepts, such as a new optional
column), `replace` (the run would replace the table) and `breaking` (exit 1). `--append` plans
the write as `shape --append` runs it. [`outbox-extra.spec.yaml`](outbox-extra.spec.yaml) writes
plain rows, not changes, into module 1's `tables/outbox`, with one column more:

```sh
# in the lab shell
shapeshift plan --spec $T/outbox-extra.spec.yaml
shapeshift plan --spec $T/outbox-extra.spec.yaml --append
```

```text
plan for `orders` → tables/outbox: replace
  evolving: the run replaces the table: its rows are this run's alone (with `--append`, or `output.merge_on`, it would write onto them)
  ...
plan for `orders` → tables/outbox: evolving
  evolving: new column `channel` (string, optional): the next run adds it to the table's schema, in the snapshot of its own rows; the table's earlier rows read it as null
  ...
```

Without `--append` the run would replace the table's rows with its own; with it, it adds rows and
a column. `--insecure-catalog` lets a plan read a catalog's table over plain http, as module 2's
did.

**A changelog: the history, not the state.** `output.apply: changelog` keeps every change: each
is appended with a column `_op` (`insert`, `update` or `delete`; a delete's row is its key),
nothing is removed, and each run adds to the table. It takes no `merge_on` and no `order_by`.
[`outbox-log.spec.yaml`](outbox-log.spec.yaml):

```sh
# in the lab shell
for f in outbox-mon outbox-tue; do shapeshift shape -s $T/outbox-log.spec.yaml -i $D/$f.jsonl 2>&1 | grep 'changes:'; done
duck "SELECT _op, id, status, changed_at FROM iceberg_scan('tables/outbox_log') ORDER BY changed_at"
```

```text
changes: 3 insert(s), 2 update(s), 1 delete(s), 1 skipped
changes: 1 insert(s), 1 update(s), 1 delete(s)
insert|1|new|2026-11-02 09:00:00
insert|2|new|2026-11-02 09:05:00
insert|3|new|2026-11-02 09:10:00
update|1|paid|2026-11-02 09:20:00
delete|2||2026-11-02 09:25:00
update|3|paid|2026-11-02 09:30:00
insert|4|new|2026-11-03 08:00:00
update|3|shipped|2026-11-03 08:10:00
delete|1||2026-11-03 08:20:00
```

A changelog suits an audit trail, or an engine downstream that replays changes itself. Read from
Kafka (module 6), it needs a topic that is not compacted: compaction keeps only each key's latest
record, and a changelog of it misses the changes it removed.

**Flink CDC's changelog JSON** is `{data, op}`: `+I` insert, `+U` update, `-D` delete, and `-U`
(the row before an update), which is skipped. `preset: flink-cdc` reads it
([`flink.spec.yaml`](flink.spec.yaml)):

```sh
# in the lab shell
cat $D/flink-orders.jsonl
shapeshift shape -s $T/flink.spec.yaml -i $D/flink-orders.jsonl 2>&1 | grep 'changes:'
duck "SELECT * FROM iceberg_scan('tables/flink_orders') ORDER BY id"
```

```text
{"data": {"id": 1, "customer": "Ada", "status": "new", "amount": 12.5}, "op": "+I"}
{"data": {"id": 2, "customer": "Grace", "status": "new", "amount": 3.0}, "op": "+I"}
{"data": {"id": 1, "customer": "Ada", "status": "new", "amount": 12.5}, "op": "-U"}
{"data": {"id": 1, "customer": "Ada", "status": "paid", "amount": 12.5}, "op": "+U"}
{"data": {"id": 2, "customer": "Grace", "status": "new", "amount": 3.0}, "op": "-D"}
{"data": {"id": 3, "customer": "Linus", "status": "new", "amount": 99.99}, "op": "+I"}
changes: 3 insert(s), 1 update(s), 1 delete(s), 1 skipped
1|Ada|paid|12.5
3|Linus|new|99.99
```

The feed carries no version, so it applies in arrival order: right for a feed read in order, as
one Kafka partition is. Read from a topic, a record's offset is a version from the envelope
(`source.kafka.metadata`, module 6), which `order_by` may name.

**Checkpoint 3:** `tables/outbox_v` holds orders 2 (`new`, 4.5), 3 (`shipped`) and 4; the plan
against it was `breaking`; `tables/outbox_log` holds 9 changes, 2 of them deletes;
`tables/flink_orders` holds orders 1 (`paid`) and 3.

## Module 4 — Incremental pulls as a near-stream

Not every source has a log to capture. Track 02.7 pulled the shop's Postgres `orders` by its
`updated_at`; run that pull **on a schedule** and the table follows the database, a few minutes
behind, with nothing running between runs. It cannot see a hard `DELETE` (a feed can), and it
sees only a row's latest state, not each change.

[`pull.spec.yaml`](pull.spec.yaml) is a pulled source with `merge_on`, since rows at the
position are read again on purpose (`lookback`). In a second lab shell, a writer adds an order a
second for fifteen seconds:

```sh
# in a second lab shell — keep it running
for id in $(seq 201 215); do PGPASSWORD=lab-pg psql -h postgres -U lab -d shop -qc "INSERT INTO orders VALUES ($id, 3, 1.00, 'new', now())"; sleep 1; done
```

In the first, the puller: a run every three seconds, each taking at most five records, as a cron
job taking small bites would:

```sh
# in the lab shell
export SHAPESHIFT_POSTGRES_PASSWORD=lab-pg
for run in 1 2 3 4 5 6; do shapeshift shape -s $T/pull.spec.yaml --max-records 5 2>&1 | grep 'source postgres'; sleep 3; done
```

```text
  source postgres: 5 new, 0 re-read, 0 already read; position none → {"after":201,"inside":"2026-11-29T15:18:16.949712Z"} (stopped at a bound: the next run goes on from there)
  source postgres: 5 new, 4 re-read, 0 already read; position {"after":201,"inside":"2026-11-29T15:18:16.949712Z"} → {"at":"2026-11-29T15:18:22.154072Z"}
  source postgres: 3 new, 10 re-read, 0 already read; position {"at":"2026-11-29T15:18:22.154072Z"} → {"at":"2026-11-29T15:18:25.272189Z"}
  source postgres: 3 new, 9 re-read, 0 already read; position {"at":"2026-11-29T15:18:25.272189Z"} → {"at":"2026-11-29T15:18:28.392125Z"}
  source postgres: 3 new, 12 re-read, 0 already read; position {"at":"2026-11-29T15:18:28.392125Z"} → {"at":"2026-11-29T15:18:31.508045Z"}
  source postgres: 0 new, 15 re-read, 0 already read; position {"at":"2026-11-29T15:18:31.508045Z"} → {"at":"2026-11-29T15:18:31.508045Z"} (nothing new)
```

`re-read` counts the rows at or after the position less `lookback` (a minute here), read again
on purpose and merged onto themselves, so a row whose transaction committed late is not missed.

**Positions live in the table.** Each run commits its rows and the position it reached in one
snapshot, so a failed run moves nothing, and two runners of the same spec never skip a row
between them. Read it from the table's current metadata:

```sh
# in the lab shell
m=$(ls tables/pulled_orders/metadata/*.metadata.json | sort -V | tail -1)
jq -r '.snapshots[-1].summary["shapeshift.source.postgres"]' $m
```

```text
{"at":"2026-11-29T15:18:31.508045Z","of":"postgres://postgres/shop as lab table public.orders updated_at"}
```

**Lag** is how far behind the source the table is. For a pull it is the time since the position
(the newest `updated_at` the table has read), which `--metrics-file` writes as
`shapeshift_source_last_position_timestamp_seconds`, beside the run's end:

```sh
# in the lab shell
sleep 16
shapeshift shape -s $T/pull.spec.yaml --metrics-file metrics/pull.prom 2>&1 | grep 'source postgres'
awk '/^shapeshift_source_last_position_timestamp_seconds/ {p = $2} /^shapeshift_run_last_end_timestamp_seconds/ {e = $2} END {printf "lag at the end of the run: %.0f s\n", e - p}' metrics/pull.prom
```

```text
  source postgres: 0 new, 15 re-read, 0 already read; position {"at":"2026-11-29T15:18:31.508045Z"} → {"at":"2026-11-29T15:18:31.508045Z"} (nothing new)
lag at the end of the run: 25 s
```

The lag is the age of the newest row the table holds, so it grows while the source is quiet
too: alert on it against how often the source changes. On a real schedule the loop is a cron
line, or a Kubernetes CronJob:

```text
*/5 * * * * cd /srv/shapeshift && shapeshift shape -s pull.spec.yaml --max-wait 4m --metrics-file /var/lib/node_exporter/pull.prom
```

`--max-wait` stops a run before the next is due, and the next goes on from its position.

**Checkpoint 4:** `tables/pulled_orders` holds every order Postgres does (19), and
`metrics/pull.prom` has the position's timestamp.

## Module 5 — Push: connectors and the ingest listener

Some producers cannot be pulled from: an app, a webhook, a device. They **push**. The console
takes pushed records through a **connector**: with `--ingest-addr`, a second listener serves
`POST /v1/ingest/<connector>` and nothing else, and every post carries the connector's token.
Records are appended to the connector's spool and synced to disk before the answer; the spool is
**sealed into a batch** at `flush_bytes` or after `flush_seconds`, and each batch is landed by
the connector's Iceberg dataset as one run.

Start a console with an ingest listener, in a second lab shell:

```sh
# in a second lab shell — keep it running
shapeshift serve --addr 0.0.0.0:8087 --data-dir console --ingest-addr 0.0.0.0:8088
```

```text
shapeshift serve — console at http://127.0.0.1:8087/
  data dir : console
  bound to : 0.0.0.0:8087  (Ctrl-C to stop)
  ingest   : http://0.0.0.0:8088/v1/ingest/<connector>  (a connector's token on every post)
  note     : the ingest listener speaks plain HTTP: tokens and records cross the network unencrypted. Put a TLS-terminating proxy in front of it, or keep it on a network you trust.
  note     : this server has no authentication — do not expose it directly; front it with your own auth/proxy.
```

A dataset for the records, and a connector feeding it, sealing a batch every 5 seconds. Its token
is in the answer, once; the console keeps only its SHA-256:

```sh
# in the lab shell
J='content-type: application/json'
until curl -sf localhost:8087/api/health > /dev/null; do sleep 1; done
curl -s -H "$J" localhost:8087/api/dataset/save -d '{"name":"clicks","to":"iceberg"}' | jq -c .output
curl -s -H "$J" localhost:8087/api/connector/save -d '{"name":"web","dataset":"clicks","flush_bytes":1048576,"flush_seconds":5}' > connector.json
jq -c '.connector | {name, path, flush_seconds, token_hint}' connector.json
export TOKEN="$(jq -r .token connector.json)"
```

```text
"outputs/clicks"
{"name":"web","path":"/v1/ingest/web","flush_seconds":5,"token_hint":"93b6"}
```

**Post NDJSON.** A body is NDJSON, a JSON array of objects, or one object, up to 4 MiB, taken
whole or refused. A post that names itself (`Idempotency-Key`) and is sent again is taken once:

```sh
# in the lab shell
printf '%s\n' '{"user": "ada", "page": "/pricing", "at": "2026-11-02T09:00:00Z"}' '{"user": "grace", "page": "/docs", "at": "2026-11-02T09:00:05Z"}' > clicks-1.jsonl
curl -s -w ' %{http_code}\n' -H "Authorization: Bearer $TOKEN" -H 'Idempotency-Key: clicks-1' --data-binary @clicks-1.jsonl localhost:8088/v1/ingest/web
curl -s -w ' %{http_code}\n' -H "Authorization: Bearer $TOKEN" -H 'Idempotency-Key: clicks-1' --data-binary @clicks-1.jsonl localhost:8088/v1/ingest/web
curl -s -w ' %{http_code}\n' -H 'Authorization: Bearer ssi_wrong' --data-binary @clicks-1.jsonl localhost:8088/v1/ingest/web
printf '{"user": "linus"\n' | curl -s -w ' %{http_code}\n' -H "Authorization: Bearer $TOKEN" --data-binary @- localhost:8088/v1/ingest/web
curl -s -w ' %{http_code}\n' localhost:8088/api/connectors
```

```text
{"accepted":2} 202
{"accepted":0,"duplicate":true} 200
{"error":"this URL needs its connector's token: Authorization: Bearer ssi_…"} 401
{"error":"line 1 is not a JSON object"} 400
{"error":"not found"} 404
```

`202` taken, `200` a duplicate, `401` no or a wrong token, `400` a body that does not parse
(naming its line), and `404` for anything but the ingest path: the listener serves nothing else,
so it is the one port meant to be reached from elsewhere. It speaks **plain HTTP**: off
loopback, put a TLS-terminating proxy in front of it.

**Batches sealed into runs.** After `flush_seconds` the spool is sealed and landed (or now, with
`/api/connector/flush`):

```sh
# in the lab shell
curl -s -H "$J" localhost:8087/api/connector/flush -d '{"name":"web"}' > /dev/null
sleep 2
curl -s localhost:8087/api/connectors > connectors-now.json
jq -c '.connectors[] | {name, waiting_batches, stats: (.stats | {posts, records, duplicates, refused, batches, runs_ok})}' connectors-now.json
curl -s localhost:8087/api/runs | jq -c '.runs[] | select(.dataset == "clicks") | {via, outcome, rows_out: .summary.rows_out}'
duck "SELECT * FROM iceberg_scan('console/outputs/clicks') ORDER BY page"
```

```text
{"name":"web","waiting_batches":0,"stats":{"posts":1,"records":2,"duplicates":1,"refused":2,"batches":1,"runs_ok":1}}
{"via":"connector","outcome":"ok","rows_out":2}
2026-11-02 09:00:05|/docs|grace
2026-11-02 09:00:00|/pricing|ada
```

Each batch appends under its own run id, so a batch run again after it landed adds nothing. A
batch that fails is kept and tried again a minute later; past four times `flush_bytes` waiting,
posts get `503` with `Retry-After`, and a producer backs off. `/api/connector/rotate` gives a
new token and retires the old one.

Stop the console:

```sh
# in the lab shell
pkill -f '^shapeshift serve' || true
```

**Checkpoint 5:** `console/outputs/clicks` holds 2 rows; the connector counted 1 duplicate and
landed its batch in a run `via` `connector`.

## Module 6 — The Kafka source, `lag` and `transition`

Module 2 drained topics to files. `source.kafka` reads a topic straight into a table, as a
**bounded drain**: each run reads every partition from the offsets the table records up to where
the partition ended when the run began, and commits the rows and the offsets it reached as one
snapshot. Records that arrive during a run are the next run's. No consumer group holds the
offsets: the table does. Start Kafka again:

```sh
# on your machine
./workshop/kit/up.sh kafka
```

A topic of clicks, keyed by user, written with `kcat` (two partitions, as the kit's broker makes
every new topic):

```sh
# in the lab shell
until kcat -b kafka:9092 -L > /dev/null 2>&1; do sleep 1; done
seq 1 10 | awk '{u = ($1 % 3 == 0) ? "ada" : ($1 % 3 == 1 ? "grace" : "linus"); printf "%s\t{\"user\": \"%s\", \"page\": \"/p/%d\", \"at\": \"2026-11-02T10:%02d:00Z\"}\n", u, u, $1, $1}' | kcat -b kafka:9092 -P -t clicks -K '\t'
kcat -b kafka:9092 -C -t clicks -o beginning -e -q -f '%p %o %k %s\n' | head -3
```

```text
0 0 ada {"user": "ada", "page": "/p/3", "at": "2026-11-02T10:03:00Z"}
0 1 ada {"user": "ada", "page": "/p/6", "at": "2026-11-02T10:06:00Z"}
0 2 ada {"user": "ada", "page": "/p/9", "at": "2026-11-02T10:09:00Z"}
```

[`clicks.spec.yaml`](clicks.spec.yaml) names `brokers`, `topic` and `start` (`earliest`: every
record the topic holds; `latest`: only what arrives after the first run), and `metadata` adds
each record's partition and offset as fields, which columns read. A record's partition and
offset say where it was, once, so they are its key: `merge_on` them, and a run that is ever
repeated adds nothing. Drain it in a bounded run, then the rest:

```sh
# in the lab shell
shapeshift shape -s $T/clicks.spec.yaml --max-records 4
shapeshift shape -s $T/clicks.spec.yaml 2>&1 | grep -E 'source kafka|feed:'
shapeshift shape -s $T/clicks.spec.yaml 2>&1 | grep -E 'nothing new|feed:'
duck "SELECT kafka_partition, count(*) FROM iceberg_scan('tables/clicks') GROUP BY 1 ORDER BY 1"
```

```text
shaped `clicks` → tables/clicks (Iceberg)
rows_in=4 rows_out=4 rejected=0 parse_errors=0 row_groups=1 bytes=2193
  source kafka: 4 new, 0 re-read, 0 already read; position none → {"at":{"offsets":{"0":2,"1":2},"turn":0}} (stopped at a bound: the next run goes on from there)
  feed: catching-up; lag 2.3 s, 6 waiting; newest record 2.3 s old; headroom 7.0 d (retention)
iceberg table metadata → tables/clicks/metadata/v1.metadata.json
merged on (kafka_partition, kafka_offset): 4 key(s) — 0 updated, 4 inserted; 0 prior row(s) replaced
  scanned 0 data file(s), pruned 0 by key bounds; 0 position delete(s) in 0 delete file(s)
  source kafka: 6 new, 0 re-read, 0 already read; position {"at":{"offsets":{"0":2,"1":2},"turn":0}} → {"at":{"offsets":{"0":3,"1":7},"turn":0}}
  feed: level; lag 0.0 s, 0 waiting; newest record 2.4 s old; headroom 7.0 d (retention)
nothing new from kafka://kafka:9092/clicks: tables/clicks is unchanged
  feed: level; lag 0.0 s, 0 waiting; newest record 2.4 s old; headroom 7.0 d (retention)
0|3
1|7
```

`--max-records` is shared between the partitions that had records, at least one each, and the
next run goes on from where this one stopped in each. The `feed:` line is the same as `sync`'s:
`catching-up` when a bound left records, `level` when the run read all the topic held when it
began; the lag, in records and seconds; the newest record's age; the headroom before retention.
A run with nothing new commits nothing. `shape --from kafka://kafka:9092/clicks` reads a topic
with no spec.

**A Debezium topic, with no file between.** Module 2's topic is still on the broker. Read it
with the preset, and the table is module 2's, with no drained file in between
([`pg-stream.spec.yaml`](pg-stream.spec.yaml)):

```sh
# in the lab shell
shapeshift shape -s $T/pg-stream.spec.yaml 2>&1 | grep -E 'source kafka|changes:'
duck "SELECT id, customer_id, amount, status FROM iceberg_scan('tables/pg_stream') ORDER BY id" > stream-table.txt
diff pg-table.txt stream-table.txt && echo "the same rows as tables/pg_cdc"
```

```text
  source kafka: 11 new, 0 re-read, 0 already read; position none → {"at":{"offsets":{"0":11,"1":0},"turn":1}}
changes: 6 insert(s), 3 update(s), 2 delete(s)
the same rows as tables/pg_cdc
```

Debezium keys its records by the row's primary key, so a key's changes stay in one partition,
in order; the preset orders by the LSN in any case. A recorded offset the topic no longer holds
(retention let it go before the table read it) fails the run as `position_lost`, rather than
skip what was lost: keep the headroom positive.

**Credentials.** A cluster with authentication takes `sasl` (`plain`, `scram-sha-256` or
`scram-sha-512`, the password from the variable `password_env` names) and `tls` (`{}`, or
`{ ca_file: … }` for a private CA). `sasl` without `tls` is refused, since the password would
cross the network as it is:

```sh
# in the lab shell
sed 's/    start: earliest/    start: earliest\n    sasl: { mechanism: scram-sha-512, username: reader, password_env: SHAPESHIFT_KAFKA_PASSWORD }/' $T/clicks.spec.yaml > clicks-sasl.yaml
sed 's/    start: earliest/    start: earliest\n    tls: {}/' $T/clicks.spec.yaml > clicks-tls.yaml
export SHAPESHIFT_KAFKA_PASSWORD=lab-kafka
```

```sh
# in the lab shell — this one fails on purpose
shapeshift shape -s clicks-sasl.yaml -o tables/clicks_sasl
```

```text
Error: spec error: `source.kafka.sasl` without `tls` authenticates over plaintext: add `tls: {}` (or `tls: { ca_file: … }`), or pass --insecure-source
```

`--insecure-source` sends it anyway. The kit's broker is plaintext with no authentication, so
the run gets as far as the broker, which offers no mechanism:

```sh
# in the lab shell — this one fails on purpose
shapeshift shape -s clicks-sasl.yaml -o tables/clicks_sasl --insecure-source
```

```text
warning: --insecure-source: the source's credentials may go over the network unencrypted
Error: source error: kafka: SaslHandshake failed with ILLEGAL_SASL_STATE (34): SCRAM-SHA-512 asked for; the broker offers 
```

And `tls: {}` against a listener that speaks plaintext ends at the first exchange, the broker
closing a connection that opened with a TLS hello:

```sh
# in the lab shell — this one fails on purpose
shapeshift shape -s clicks-tls.yaml -o tables/clicks_tls
```

```text
Error: source error: kafka: kafka:9092 (ApiVersions): unexpected end of file
```

A real cluster names its TLS listener's port in `brokers`, often 9093 or 9096.

**`lag`: any consumer group's.** The table's own lag is in its `feed:` line. Other readers of a
topic (a Flink job, Kafka Connect, any consumer) keep their offsets in a consumer group, and
`shapeshift lag` reads how far one is behind: per partition, the end against the group's
committed offset, and the age of the oldest record it has not read. It joins no group and
commits nothing. A group `dash` reads the topic to its end, then three more clicks arrive:

```sh
# in the lab shell
kcat -b kafka:9092 -G dash -o beginning -e -q clicks > /dev/null
printf 'ada\t{"user": "ada", "page": "/p/%d", "at": "2026-11-02T11:00:00Z"}\n' 11 12 13 | kcat -b kafka:9092 -P -t clicks -K '\t'
shapeshift lag --spec $T/clicks.spec.yaml --group dash --source-hosts kafka:9092
shapeshift lag --spec $T/clicks.spec.yaml --group dash --max-lag 10 --summary-json > lag.json
jq -c '{ok, lag, no_offsets, age_seconds: (.age_seconds | floor)}' lag.json
```

```text
clicks, group dash on cluster 5L6g3nShT-eMCtK--X86sw: 3 offset(s) behind in 1 of 2 partition(s); the oldest unread record is 0s old
  partition 0: 3 behind (committed 3, end 6)
{"ok":true,"lag":3,"no_offsets":false,"age_seconds":0}
```

`--max-lag` exits 1 past that many offsets, so a scheduler can alert on it; so does a group that
has committed nothing at all (a name misspelled, or offsets the broker expired), since its lag
cannot be told:

```sh
# in the lab shell — this one fails on purpose
shapeshift lag --spec $T/clicks.spec.yaml --group dahs --max-lag 10
```

```text
clicks, group dahs on cluster 5L6g3nShT-eMCtK--X86sw: 0 offset(s) behind in 0 of 2 partition(s)
  no committed offset in partition(s) 0, 1: where the group starts there is its reset policy's
lag: the group has committed no offset on the topic
```

`--source-hosts` holds the look to a list of hosts, the bootstrap brokers and every broker and
coordinator the cluster names, as it holds a run. A spec with `sasl` and no `tls` is refused
here too, unless `--insecure-source`:

```sh
# in the lab shell — this one fails on purpose
shapeshift lag --spec clicks-sasl.yaml --group dash --insecure-source
```

```text
warning: --insecure-source: the cluster's credentials may go unencrypted
Error: source error: kafka: SaslHandshake failed with ILLEGAL_SASL_STATE (34): SCRAM-SHA-512 asked for; the broker offers 
```

**`transition`: a copied topic, refereed.** When a topic moves to a new cluster (MirrorMaker 2,
a replicator, a producer of your own), something has to say when the copy is sound and the old
side can go. `shapeshift transition check` reads both sides and rules; it copies nothing and
changes nothing. Copy `clicks` to `copy.clicks` on the same broker, partition by partition, so
each record keeps its partition and offset:

```sh
# in the lab shell
for p in 0 1; do kcat -b kafka:9092 -C -t clicks -p $p -o beginning -e -q -K '\t' | kcat -b kafka:9092 -P -t copy.clicks -p $p -K '\t'; done
cp $T/transition.yaml .
cat transition.yaml
shapeshift transition check --spec transition.yaml --require proven
```

```text
# Referee `clicks`, copied on the same cluster to `copy.clicks` by a producer of our own. The
...
transition:
  old: { brokers: [kafka:9092] }
  new: { brokers: [kafka:9092], prefix: copy. }
  topics: [clicks]
  groups: []            # no consumer group: a group's position is moved separately
  timestamps: false
  sample: { records: all }
  fence_wait: 2s
transition: proven
  behind: 0 record(s) over 2 partition(s); old side fenced
  records: 2 range(s); every record both sides hold was compared (13), all equal
  groups: 0 position(s) checked; 0 record(s) will be read again; 0 not yet judged
  schemas: 0 id(s) seen, 0 checked, 0 unresolved, 0 subject(s) compared; settings: 0 differ
  journal: transition.journal (6 entries), head 6ed2fcfb7b7871c7258b157009df6496e637c4b65338989f474aae303891102f; seed 8679668112075379731
```

[`transition.yaml`](transition.yaml) names the two sides (here one broker; a copy on another
cluster names its brokers, with `tls` and `sasl`), the `prefix` the new side names the topic
with, and compares every record (`sample.records: all`; by default a sample, and the report
says what the sample bounds). `timestamps: false`, since a copy that produces again stamps new
times. `groups: []` checks no consumer group: a group's position must be moved to the new side
too, and the check would find `dash` has none there. The states, in order: `copying`, `level`,
`fenced` (level, and the old side's ends held still for `fence_wait`), `proven` (fenced, and the
new side has everything). Write one more click to the old side only:

```sh
# in the lab shell
printf 'ada\t{"user": "ada", "page": "/p/14", "at": "2026-11-02T11:05:00Z"}\n' | kcat -b kafka:9092 -P -t clicks -K '\t'
rm transition.journal
shapeshift transition check --spec transition.yaml --summary-json > transition.json
jq -c '.transition | {state, behind_records, findings_by_kind}' transition.json
```

```text
{"state":"fenced","behind_records":1,"findings_by_kind":{}}
```

One record behind: `fenced`, not `proven`. The check keeps a journal (`transition.journal`),
one hash-chained line a step, so an interrupted check carries on and a finished one prints its
verdict again without reading anything; `shapeshift transition journal verify` checks it.
shapeshift-transition's README has every field, the drill (`--drill`) and the outputs.

When you are done, `./workshop/kit/down.sh` (on your machine) stops the kit and keeps nothing
but `workshop/work`.

**Checkpoint 6:** `tables/clicks` holds the 10 clicks; `tables/pg_stream` the same orders as
`tables/pg_cdc`; `lag.json` says 3 behind; `transition.json` says `fenced`, 1 behind.

## Errors you will meet

| You see | Why | Fix |
|---|---|---|
| ``the delete has no row at `order` `` | A delete with neither a key at `key_from` nor a row: it would match nothing | The producer must send the key; the rest of the run lands |
| `` `action` is "…", which is none of the ops the spec names `` | A value of `op` in no list | Add it to a list, or to `skip` |
| `` the table's changes are ordered by `…` (shapeshift.changes.order-by); this write is a plain merge `` | A spec without the `order_by` the table recorded (`plan` says it first, as breaking) | Keep `changes.order_by`; a new order needs a new table |
| `` `changes.tombstone_retention` says how long a delete is remembered against `order_by`, and the spec has none `` | A retention with no order | Set `order_by`, or drop the retention |
| `` the cluster has no topic `…` `` | Debezium makes a table's topic with its first record; with `snapshot.mode: no_data` that is the first change | Make a change, or wait for one |
| `Unable to register metrics as an old set with the same name exists` (in Connect's log; the connector writes nothing) | Two connectors of one kind with the same `topic.prefix` | Give each connector its own prefix |
| `invalid peer certificate: UnknownIssuer` | The seed's Postgres has a certificate from a private CA | `ca_file` in `sync.seed.postgres` |
| `refusing to send catalog credentials over plain http` | The catalog is http and not this machine | https; `--insecure-catalog` on a network you trust |
| `which this run may not reach: it is not among the hosts its runner allows (--source-hosts)` | A broker, a coordinator or the seed's database is not on the list | Add it, or fix the spec |
| `` `source.kafka.sasl` without `tls` authenticates over plaintext `` | The password would cross the network as it is | `tls: {}`; `--insecure-source` on a network you trust |
| `SaslHandshake failed with ILLEGAL_SASL_STATE (34): … the broker offers` | The listener takes no SASL, or not that mechanism | The cluster's SASL port and mechanism |
| `kafka:9092 (ApiVersions): unexpected end of file` | `tls` against a listener that speaks plaintext | The cluster's TLS port |
| `lag: the group has committed no offset on the topic` (exit 1) | A group name misspelled, or offsets the broker expired | The group's name: `kcat -b … -L` lists topics, Kafka's own tools list groups |
| `` GroupMissing at …: the group `…` has no position on the new side `` | A consumer group of the old topic has none on the copy | Move the group's offsets (MirrorMaker 2's checkpoints do), or name the groups to check in `groups` |
| `this URL needs its connector's token` (401) | No token, a wrong one, or one rotated away | The connector's current token: `/api/connector/rotate` gives a new one |
| `line N is not a JSON object` (400) | A post's body does not parse; nothing of it was taken | Send NDJSON, an array of objects, or one object |

## Next

Track 04 runs all of this: compaction for the delete files merges leave, metrics and alerts on
every run's numbers, and the console's policies.
