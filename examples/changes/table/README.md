# A table of changes, read to its settled horizon (Postgres)

For a database whose log shapeshift cannot read (no replication privilege, a managed tier, a
policy), or an application that writes an outbox already: a table in the source database that
holds one row per change, written in the change's own transaction, and read to its settled
horizon (`source.postgres.horizon: true`, Postgres 13 or later; SPEC §2.8).

| File | What it is |
|---|---|
| `trigger.sql` | `orders_changes`, kept by an `AFTER ROW` trigger on `orders` |
| `outbox.sql` | the same table, written by the application after each change it makes |
| `orders.yaml` | the spec: read to the horizon, applied with `changes:` ordered by `seq` |
| `verify_duckdb.py` | an end-to-end check against a Postgres server and DuckDB's Iceberg reader |

Why the horizon: `seq` is drawn when a change is written, not when its transaction commits, so a
transaction that commits late leaves a row behind a cursor that has already read past it. A run
reads only rows whose transaction is below the oldest still running, every one of which has
ended. A transaction held open after it has written holds the read back (lag, not loss): any
such transaction on the server does, in any database, so keep them short. One that has only
read holds nothing back. A prepared transaction (`PREPARE TRANSACTION`) holds it until it is
committed or rolled back: a forgotten one holds the read back for good. Each run logs the
horizon it read to and how many changes wait past it. A run that reads nothing while changes
wait warns that it is held back, and gives the query that finds the transaction:

    select pid, state, xact_start from pg_stat_activity where backend_xid = '<xmin>'::xid8::xid;
    select * from pg_prepared_xacts where transaction = '<xmin>'::xid8::xid;

A database restored from a dump, or moved to a new server, starts its transaction ids again,
below the position the table records: a run refuses that position (its changes since would
never be read), and the table is read again into a new one.

The trigger runs as the role that changes `orders`: each such role needs `INSERT` on
`orders_changes`, or make `orders_changed()` `security definer`, owned by the table's owner
(its `search_path` is already pinned). `TRUNCATE` fires no row trigger: it writes no change,
and the Iceberg table keeps the rows. Delete instead, or read the table again into a new one.

The table is indexed on `(txid, seq)`: a run reads a range of it, and counts what waits past
the horizon in another.

Run the check (after `cargo build -p shapeshift-cli --features postgres`, with `duckdb` and
`psycopg` installed):

    SHAPESHIFT_POSTGRES_PASSWORD=… python examples/changes/table/verify_duckdb.py \
        --bin target/debug/shapeshift --url postgres://postgres@127.0.0.1:5432/ssdb

It works in a schema of its own and drops it at the end. The horizon is the whole server's, so
a transaction that has written elsewhere on it holds the check's runs back too: each
comparison is tried again for up to 30 seconds before it reports a mismatch. Leave out
`SHAPESHIFT_POSTGRES_PASSWORD` for a server that asks for none.
