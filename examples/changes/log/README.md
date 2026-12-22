# A change feed pushed to a console connector, landed from its log

For changes that are **pushed** and no broker is run: a producer POSTs them to a console
connector made with `log: true`, which seals them into a log of segments on its disk, and
`shapeshift shape` reads that log with `source.log` (SPEC §2.10), from the record its table has
reached, as a change feed. Each record lands once; a record missing from the log fails the run;
the segments the table has passed are pruned (`retain`).

| File | What it is |
|---|---|
| `orders.yaml` | the spec: the connector's log, applied with `changes:` ordered by each change's `seq` |
| `verify_connector.py` | an end-to-end check through a running console, killed between rounds |
| `debezium.properties` | Debezium Server posting a Postgres table's changes to the connector, signed |
| `debezium.yaml` | the spec for those changes: `changes: {preset: debezium-postgres}` |
| `verify_debezium.py` | an end-to-end check with Debezium Server, killed and started again |

Make the connector (the console started with `--ingest-addr`):

    curl -s localhost:8087/api/connector/save -H 'Content-Type: application/json' \
        -d '{"name": "orders", "log": true}'

The answer holds its token (shown once) and `connector.log.path`, the spec's `source.log.path`.
A producer posts NDJSON to `/v1/ingest/orders` on the ingest listener with
`Authorization: Bearer <token>`; here each change is

    {"seq": 41, "op": "u", "row": {"id": 7, "status": "shipped", "amount": 120}}

`seq` versions the change (`order_by`), so a change posted twice, or an older one posted late,
is stale and leaves the row as it is. Then, as often as wanted (it reads what is new, and a run
with nothing new commits nothing):

    shapeshift shape --spec orders.yaml

Run the check (after `cargo build -p shapeshift-cli --features serve,log`, with `duckdb`
installed):

    python examples/changes/log/verify_connector.py --bin target/debug/shapeshift

It posts three rounds of inserts, updates and deletes. The console is killed once after a seal
and once with posts acknowledged but not sealed, and started again. After each round the
Iceberg table, read by DuckDB's Iceberg reader, must be the changes' end state, row for row,
and the log must be pruned behind it and number its records on across the restarts. It works in
a directory of its own and removes it at the end.

## From Debezium Server

Debezium Server reads a database's changes and its HTTP sink posts each one, signed as Standard
Webhooks sign one, to the connector: no broker between them. Give the connector a signing
secret (shown once):

    curl -s localhost:8087/api/connector/webhook -H 'Content-Type: application/json' \
        -d '{"name": "orders"}'

and put it in Debezium Server's `config/application.properties` (`debezium.properties` here,
its UPPER_CASE words filled in) as `debezium.sink.http.authentication.webhook.secret`, with
`authentication.type=standard-webhooks` and the connector's ingest URL as
`debezium.sink.http.url`. The console takes a post signed with the secret in place of the token
(the timestamp within five minutes of its clock), and takes a post sent again with the same
`webhook-id` (and body) once. A delete is posted alone (`tombstones.on.delete=false`): a
tombstone is no record. Read it with `debezium.yaml`, whose `changes: {preset:
debezium-postgres}` orders the changes by their LSN, so a change Debezium Server sends again
(after a restart, under whatever id) leaves the row as it is.

Run the check (Java 21 or later, an unpacked `debezium-server-dist` 3.x from Maven Central,
`psql`, and a Postgres with `wal_level=logical`):

    python examples/changes/log/verify_debezium.py --bin target/debug/shapeshift \
        --debezium ~/debezium-server --pg postgres://postgres@127.0.0.1:5432/postgres

`--pg` may carry `sslmode` and `sslrootcert` (`?sslmode=verify-full&sslrootcert=ca.pem`), and
Debezium Server connects as `psql` does: the same `sslmode` (`prefer` where the URL names
none), the root certificate as an absolute path. Any other parameter is refused.

It makes a table, Debezium Server snapshots it and follows its changes into the connector, and
after each round of inserts, updates and deletes the Iceberg table must be the database's rows,
row for row, every post taken signed. Between rounds Debezium Server is killed and started
again, changes made while it is down. It drops its table, slot and publication at the end.
