#!/usr/bin/env python3
"""Check a table of changes read to its settled horizon (`source.postgres.horizon`), end to end.

Against a Postgres server (13 or later; its password, if it asks for one, in
SHAPESHIFT_POSTGRES_PASSWORD), in a schema of its own: `orders` with the trigger of trigger.sql
keeping `orders_changes`, applied to an Iceberg table with orders.yaml (bounded runs,
`--max-records`, repeated until one reads nothing new). Each round inserts, updates and deletes; one transaction is held open across a
round while later ones commit. Until it commits, the table must be Postgres as it was before it
began (nothing at or past its transaction is read); once it commits, the table must be
Postgres's own, row for row, read by DuckDB's Iceberg reader. A run that reads nothing while
that transaction is open must say it is held back.

The horizon is the whole server's: a transaction that has written elsewhere on it holds the
runs back too. Each check drains and compares again for up to 30 seconds before it reports a
mismatch.

Usage (from the workspace root, after `cargo build -p shapeshift-cli --features postgres`):

    .venv/bin/python examples/changes/table/verify_duckdb.py --bin target/debug/shapeshift \\
        --url postgres://postgres@127.0.0.1:5432/ssdb
"""

import argparse
import atexit
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time

import duckdb
import psycopg

HERE = os.path.dirname(os.path.abspath(__file__))


# None on a server that asks for none (trust); shapeshift reads the same variable.
PASSWORD = os.environ.get("SHAPESHIFT_POSTGRES_PASSWORD") or None


def drain(binary, spec, bound):
    """Bounded runs until one reads nothing new: each run's count, and that last run's log."""
    news = []
    for _ in range(300):
        p = subprocess.run(
            [binary, "shape", "--spec", spec, "--max-records", str(bound), "--summary-json"],
            capture_output=True,
            text=True,
        )
        if p.returncode != 0:
            sys.exit(f"a run failed:\n{p.stdout}{p.stderr}")
        if PASSWORD and PASSWORD in p.stdout + p.stderr:
            sys.exit("MISMATCH: the password appeared in shapeshift's output")
        n = json.loads(p.stdout)["source"]["new"]
        news.append(n)
        if n == 0:
            return news, p.stderr
    sys.exit(f"MISMATCH: the runs never ran dry: {news}")


def settle(binary, spec, bound, duck, table, want, what):
    """Drain and compare with `want`, again for up to 30 s while they differ (a transaction that
    has written elsewhere on the server holds the horizon back): the last run's log."""
    deadline = time.monotonic() + 30
    runs = []
    while True:
        news, log = drain(binary, spec, bound)
        runs.append(news)
        got = rows_of_table(duck, table)
        if got == want or time.monotonic() > deadline:
            break
        time.sleep(1)
    print(f"    {what}: runs of {' then '.join(map(str, runs))}")
    same(got, want, what)
    return log


def rows_of_table(duck, table):
    return duck.sql(
        f"select id, status, amount from iceberg_scan('{table}') order by id"
    ).fetchall()


def rows_of_pg(pg):
    return pg.execute("select id, status, amount from orders order by id").fetchall()


def same(got, want, what):
    if got != want:
        missing = sorted(set(want) - set(got))[:5]
        extra = sorted(set(got) - set(want))[:5]
        sys.exit(f"MISMATCH ({what}): {len(got)} rows, want {len(want)}; "
                 f"missing {missing}, extra {extra}")
    print(f"    {what}: {len(got)} rows, row for row")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default="target/debug/shapeshift")
    ap.add_argument("--url", default="postgres://postgres@127.0.0.1:5432/ssdb")
    a = ap.parse_args()
    pg = psycopg.connect(a.url, password=PASSWORD, autocommit=True)
    # A schema of this run's own: nothing of the database's is touched or dropped.
    schema = f"ss_changes_{os.getpid()}"
    pg.execute(f"create schema {schema}")

    def drop_scratch():
        try:
            with psycopg.connect(a.url, password=PASSWORD, autocommit=True) as c:
                # Bounded: a lock still held on the schema's tables fails the drop, not hangs it.
                c.execute("set lock_timeout = '10s'")
                c.execute(f"drop schema if exists {schema} cascade")
        except Exception as e:  # noqa: BLE001
            print(f"note: could not drop schema {schema}: {e}", file=sys.stderr)

    atexit.register(drop_scratch)
    pg.execute(f"set search_path to {schema}")
    pg.execute("create table orders (id bigint primary key, status text not null, amount int not null)")
    with open(os.path.join(HERE, "trigger.sql")) as f:
        pg.execute(f.read())

    root = tempfile.mkdtemp(prefix="ss-changes-verify-")
    atexit.register(lambda: shutil.rmtree(root, ignore_errors=True))
    table = os.path.join(root, "orders")
    spec = os.path.join(root, "orders.yaml")
    with open(os.path.join(HERE, "orders.yaml")) as f:
        text = f.read()
    text = text.replace("url: postgres://reader@db.internal:5432/shop", f"url: {a.url}")
    text = text.replace("table: orders_changes", f"table: {schema}.orders_changes")
    text = text.replace("path: PATH", f"path: {table}")
    with open(spec, "w") as f:
        f.write(text)
    duck = duckdb.connect()
    duck.sql("INSTALL iceberg; LOAD iceberg;")
    print(f"duckdb {duckdb.__version__}, table at {table}")

    # The first rows, each in a transaction of its own.
    for i in range(1, 401):
        pg.execute("insert into orders values (%s, 'new', %s)", (i, i % 97))
    settle(a.bin, spec, 150, duck, table, rows_of_pg(pg), "initial load")

    for r in range(1, 4):
        before = rows_of_pg(pg)
        # A transaction held open: its changes draw `seq` now, and commit after later ones.
        slow = psycopg.connect(a.url, password=PASSWORD)
        try:
            slow.execute(f"set search_path to {schema}")
            slow.execute("update orders set status = 'slow', amount = amount + 1000 "
                         "where id %% 10 = %s", (r,))
            slow.execute("insert into orders values (%s, 'slow', 1)", (1000 + r,))
            # Later transactions, committed first: updates, deletes, inserts, one key twice.
            # None touches a row the open one holds (it would wait for it).
            pg.execute("update orders set status = 'shipped', amount = amount + 1 "
                       "where id %% 7 = %s and id %% 10 <> %s", (r, r))
            pg.execute("delete from orders where id %% 11 = %s and id %% 10 <> %s", (r, r))
            for i in range(10):
                pg.execute("insert into orders values (%s, 'new', %s)", (2000 + 100 * r + i, i))
            pg.execute("update orders set status = 'twice' where id = %s", (2000 + 100 * r,))
            pg.execute("update orders set status = 'thrice' where id = %s", (2000 + 100 * r,))
            # Nothing at or past the open transaction is read: the table is Postgres as it was.
            log = settle(a.bin, spec, 37, duck, table, before,
                         f"round {r}, before the late commit")
            # The last run read nothing while the later transactions' changes wait: held back.
            if "nothing read, while" not in log:
                sys.exit("MISMATCH: a run held back by an open transaction did not say so:\n"
                         + log)
            slow.commit()
        finally:
            # On a failed check, closing rolls it back: its locks and its hold on the server's
            # horizon end here, before the schema is dropped.
            slow.close()
        settle(a.bin, spec, 37, duck, table, rows_of_pg(pg), f"round {r}, after the late commit")
    print("all checks passed")


if __name__ == "__main__":
    main()
