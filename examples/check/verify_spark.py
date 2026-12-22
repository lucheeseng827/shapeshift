#!/usr/bin/env python3
"""Check `shapeshift check` against a table Spark writes (Iceberg's Java writer).

Spark writes what PyIceberg does not: position-delete files (a merge-on-read DELETE or
UPDATE), and compactions (`rewrite_data_files`, a `replace` snapshot whose files keep the
sequence number the compaction started at). This script has Spark create a table in the
Hadoop layout, append to it, delete from it, update it, compact it and append again, and
after each step runs `shapeshift check` on it. Every check must find exactly what a
plain-Python model of the rules finds in the rows it should have read: the table's live
rows as Spark reads them, or, with `--since`, the rows written after that snapshot (a
compaction that rewrote only older files is not read again; one that rewrote a newer file is
read whole).

It is not run in CI (Spark and the Iceberg runtime are ~450 MB); run it by hand when the
reading of foreign tables changes:

    cargo build -p shapeshift-cli --features zstd
    python3 -m venv .spark && .spark/bin/pip install 'pyspark>=4.1,<4.2'
    curl -sSLO https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/iceberg-spark-runtime-4.1_2.13-1.12.0.jar
    .spark/bin/python examples/check/verify_spark.py --bin target/debug/shapeshift \\
        --jar iceberg-spark-runtime-4.1_2.13-1.12.0.jar

Exit status 0 means every check matched.
"""

import argparse
import datetime as dt
import json
import os
import subprocess
import sys
import tempfile

from pyspark.sql import SparkSession

NOW = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)
RECENT = NOW - dt.timedelta(hours=1)
LATE = NOW - dt.timedelta(days=10)
ACCEPTED = {"new", "paid", "shipped"}

RULES = """\
quality:
  - { rule: not_null, column: status }
  - { rule: range, column: amount, min: 0, max: 1000, policy: quarantine }
  - { rule: accepted_values, column: status, values: [new, paid, shipped] }
  - { rule: unique, columns: [id] }
  - { rule: max_lateness, column: at, lateness: 2d }
"""
RULE_NAMES = ["not_null(status)", "range(amount)", "accepted_values(status)", "unique(id)",
              "max_lateness(at)"]


class Mismatch(Exception):
    """shapeshift's report disagrees with the model."""


def model(rows):
    failed = {n: 0 for n in RULE_NAMES}
    seen = set()
    broke = breaching = 0
    for r in rows:
        bad = {
            "not_null(status)": r["status"] is None,
            "range(amount)": r["amount"] is not None and not 0 <= r["amount"] <= 1000,
            "accepted_values(status)": r["status"] is not None and r["status"] not in ACCEPTED,
            "unique(id)": r["id"] is not None and r["id"] in seen,
            "max_lateness(at)": r["at"] is not None and r["at"] < NOW - dt.timedelta(days=2),
        }
        if r["id"] is not None:
            seen.add(r["id"])
        for n, b in bad.items():
            failed[n] += b
        broke += any(bad.values())
        breaching += bad["range(amount)"]
    ats = [r["at"] for r in rows if r["at"] is not None]
    return failed, broke, breaching, max(ats) if ats else None


def sql_row(i, amount, status, at):
    s = "NULL" if status is None else f"'{status}'"
    a = "NULL" if at is None else f"TIMESTAMP '{at.strftime('%Y-%m-%d %H:%M:%S')}'"
    return f"({i}, CAST({amount} AS FLOAT), {s}, {a})"


def as_rows(values):
    return [{"id": i, "amount": a, "status": s, "at": t} for i, a, s, t in values]


class Table:
    def __init__(self, spark, binary, work):
        self.spark, self.binary, self.work = spark, binary, work
        self.dir = os.path.join(work, "wh", "db", "t")
        self.rules = os.path.join(work, "rules.yaml")
        with open(self.rules, "w") as f:
            f.write(RULES)
        spark.sql(
            "CREATE TABLE local.db.t (id INT, amount FLOAT, status STRING, at TIMESTAMP) "
            "USING iceberg PARTITIONED BY (status) TBLPROPERTIES ("
            "'format-version'='2', 'write.delete.mode'='merge-on-read', "
            "'write.update.mode'='merge-on-read', 'write.merge.mode'='merge-on-read')"
        )

    def insert(self, values):
        self.spark.sql("INSERT INTO local.db.t VALUES " + ", ".join(sql_row(*v) for v in values))
        return self.snapshot()

    def metadata(self):
        with open(os.path.join(self.dir, "metadata", "version-hint.text")) as f:
            v = f.read().strip()
        with open(os.path.join(self.dir, "metadata", f"v{v}.metadata.json")) as f:
            return json.load(f)

    def snapshot(self):
        return self.metadata()["current-snapshot-id"]

    def summary(self):
        """The current snapshot's summary: what Spark says it wrote."""
        meta = self.metadata()
        return next(s["summary"] for s in meta["snapshots"]
                    if s["snapshot-id"] == meta["current-snapshot-id"])

    def live(self):
        out = []
        for r in self.spark.sql("SELECT id, amount, status, at FROM local.db.t").collect():
            # PySpark collects a TIMESTAMP as a naive datetime in this machine's zone.
            at = r["at"].astimezone(dt.timezone.utc) if r["at"] else None
            out.append({"id": r["id"], "amount": r["amount"], "status": r["status"], "at": at})
        return out

    def check(self, *flags):
        out = subprocess.run(
            [self.binary, "check", self.dir, "--spec", self.rules, "--summary-json", *flags],
            capture_output=True, text=True,
        )
        doc = json.loads(out.stdout) if out.stdout.strip() else {}
        if out.returncode not in (0, 1) or "error" in doc or not doc:
            sys.exit(f"shapeshift check failed:\n{out.stdout}{out.stderr}")
        return out.returncode, doc


def expect(name, rows, code, doc, snapshot, **files):
    failed, broke, breaching, newest = model(rows)
    q = doc["quality"]
    got = {r["name"]: r["failed"] for r in q["rules"]}
    problems = []
    if doc["rows"]["read"] != len(rows):
        problems.append(f"read {doc['rows']['read']} rows, the model {len(rows)}")
    if got != failed:
        problems.append(f"failures {got}, the model {failed}")
    if (q["rows_failed"], q["rows_breaching"]) != (broke, breaching):
        problems.append(f"rows failed/breaching {q['rows_failed']}/{q['rows_breaching']}, the "
                        f"model {broke}/{breaching}")
    if code != (1 if breaching else 0):
        problems.append(f"exit {code} with {breaching} breaching row(s)")
    want = newest.strftime("%Y-%m-%dT%H:%M:%SZ") if newest else None
    if doc["freshness"]["newest"] != want:
        problems.append(f"newest {doc['freshness']['newest']}, the model {want}")
    if doc["snapshot_id"] != str(snapshot):
        problems.append(f"snapshot {doc['snapshot_id']}, the table's {snapshot}")
    for k, v in files.items():
        if doc["files"][k] != v:
            problems.append(f"files {k} {doc['files'][k]}, expected {v}")
    if problems:
        raise Mismatch(f"[{name}] " + "; ".join(problems))
    print(f"ok: {name}: {len(rows)} row(s), {broke} broke a rule")


def scenario(spark, binary, work):
    t = Table(spark, binary, work)
    first = [
        (1, 10.0, "new", RECENT),
        (2, -3.5, "paid", LATE),        # negative; late
        (3, 20.0, "lost", RECENT),      # not accepted
        (4, 5.0, None, None),           # null status
        (10, 8.0, "paid", RECENT),
    ]
    s1 = t.insert(first)
    code, doc = t.check()
    expect("first insert", t.live(), code, doc, s1)

    second = [
        (1, 7.0, "shipped", RECENT),     # id 1 again
        (5, 2000.0, "new", RECENT + dt.timedelta(minutes=30)),
        (6, 1.5, "paid", RECENT),
    ]
    s2 = t.insert(second)
    code, doc = t.check("--since", str(s1))
    expect("since the first insert", as_rows(second), code, doc, s2)
    code, doc = t.check()
    expect("two inserts", t.live(), code, doc, s2)

    # Merge-on-read DELETE: a position-delete file; no data file is added.
    t.spark.sql("DELETE FROM local.db.t WHERE id = 2")
    s3 = t.snapshot()
    if t.summary().get("added-position-delete-files") != "1":
        raise Mismatch(f"[delete] Spark wrote no position-delete file: {t.summary()}")
    code, doc = t.check()
    expect("after a merge-on-read delete", t.live(), code, doc, s3)
    code, doc = t.check("--since", str(s2))
    expect("since the second insert, after the delete", [], code, doc, s3)

    # Merge-on-read UPDATE: a position delete of the old row, and a data file with the new.
    t.spark.sql("UPDATE local.db.t SET amount = -1.0 WHERE id = 10")
    s4 = t.snapshot()
    updated = [r for r in t.live() if r["id"] == 10]
    code, doc = t.check("--since", str(s3))
    expect("since the delete, after an update", updated, code, doc, s4)
    code, doc = t.check()
    expect("after an update", t.live(), code, doc, s4)

    # A compaction of every file: a `replace`. Since the update, it rewrote only files added
    # no later than the update, so it is not read again.
    t.spark.sql("CALL local.system.rewrite_data_files(table => 'db.t', "
                "options => map('rewrite-all', 'true'))")
    s5 = t.snapshot()
    if t.summary().get("operation") != "replace":
        raise Mismatch(f"[compaction] not a replace: {t.summary()}")
    code, doc = t.check("--since", str(s4))
    expect("since the update, after a compaction", [], code, doc, s5, reread=0)
    if doc["files"]["rewritten"] == 0:
        raise Mismatch(f"[since the update, after a compaction] no file counted as rewritten: "
                       f"{doc['files']}")
    code, doc = t.check()
    expect("after a compaction", t.live(), code, doc, s5)

    third = [(11, 3.0, "new", RECENT), (12, 4.0, "lost", RECENT)]
    s6 = t.insert(third)
    code, doc = t.check("--since", str(s4))
    expect("since the update, a compaction and an insert later", as_rows(third), code, doc, s6,
           reread=0)
    # Since the delete: the compaction rewrote the update's file, added since, so what it
    # wrote is read whole: every row live after it, and the insert's.
    code, doc = t.check("--since", str(s3))
    expect("since the delete, a compaction later", t.live(), code, doc, s6)
    if doc["files"]["reread"] == 0:
        raise Mismatch(f"[since the delete, a compaction later] no file counted as read again: "
                       f"{doc['files']}")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--bin", required=True, help="the shapeshift binary (with `zstd`)")
    ap.add_argument("--jar", required=True, help="iceberg-spark-runtime for this Spark")
    args = ap.parse_args()
    binary = os.path.abspath(args.bin)
    with tempfile.TemporaryDirectory(prefix="ss-check-spark-") as work:
        spark = (
            SparkSession.builder.master("local[1]")
            .config("spark.jars", os.path.abspath(args.jar))
            .config("spark.sql.extensions",
                    "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.local.type", "hadoop")
            .config("spark.sql.catalog.local.warehouse", os.path.join(work, "wh"))
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")
        try:
            scenario(spark, binary, work)
        except Mismatch as e:
            sys.exit(f"MISMATCH {e}")
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
