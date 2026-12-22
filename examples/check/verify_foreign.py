#!/usr/bin/env python3
"""Check `shapeshift check` against tables another engine wrote (PyIceberg).

PyIceberg writes as Iceberg's Java writers do: deflate-compressed manifests, zstd Parquet,
its own Arrow types (32-bit ints and floats, large strings, `timestamptz`), and, for a
delete or an overwrite, copy-on-write rewrites. This script makes such a table, has
PyIceberg append to it, delete from it, overwrite part of it and add a column, and after
each step runs `shapeshift check` on it; a second table is partitioned by its `float` column. Every check must find exactly what a plain-Python
model of the rules finds in the rows it should have read: the table's live rows as PyIceberg
reads them, or, with `--since`, the rows written after that snapshot.

Each scenario runs three ways: naming the table's current metadata file (a catalog's layout,
no version hint), its directory in the Hadoop layout (`version-hint.text`), and through a
`file://` URL (the object-store reader: ranged GETs).

Usage (from the workspace root; PyIceberg's data files are zstd, and `file://` tables need
`object_store`):

    cargo build -p shapeshift-cli --features object_store,zstd
    python3 -m venv .venv && .venv/bin/pip install -r examples/merge/requirements.txt
    .venv/bin/python examples/check/verify_foreign.py --bin target/debug/shapeshift

Exit status 0 means every check matched.
"""

import argparse
import datetime as dt
import json
import os
import shutil
import subprocess
import sys
import tempfile

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.expressions import EqualTo, In
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import (
    DateType,
    FloatType,
    IntegerType,
    NestedField,
    StringType,
    TimestamptzType,
)

SCHEMA = Schema(
    NestedField(1, "id", IntegerType(), required=False),
    NestedField(2, "amount", FloatType(), required=False),
    NestedField(3, "status", StringType(), required=False),
    NestedField(4, "at", TimestamptzType(), required=False),
    NestedField(5, "day", DateType(), required=False),
)
BY_STATUS = PartitionSpec(
    PartitionField(source_id=3, field_id=1000, transform=IdentityTransform(), name="status")
)
# Identity on a `float`: the manifests hold each file's value as an Avro float.
BY_AMOUNT = PartitionSpec(
    PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="amount")
)

NOW = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)
RECENT = NOW - dt.timedelta(hours=1)
LATE = NOW - dt.timedelta(days=10)
ACCEPTED = {"new", "paid", "shipped"}
FLOOR = dt.date(2026, 1, 1)

RULES = """\
quality:
  - { rule: not_null, column: status }
  - { rule: range, column: amount, min: 0, max: 1000, policy: quarantine }
  - { rule: accepted_values, column: status, values: [new, paid, shipped] }
  - { rule: unique, columns: [id] }
  - { rule: max_lateness, column: at, lateness: 2d }
  - { rule: range, column: day, min: '2026-01-01', name: recent_day }
"""
RULE_NAMES = [
    "not_null(status)", "range(amount)", "accepted_values(status)", "unique(id)",
    "max_lateness(at)", "recent_day",
]


class Mismatch(Exception):
    """shapeshift's report disagrees with the model."""


def row(i, amount, status, at, day, **extra):
    return {"id": i, "amount": amount, "status": status, "at": at, "day": day, **extra}


def arrow(rows, schema):
    """`rows` as the Arrow table PyIceberg appends, in the table's own types."""
    fields = {
        "id": pa.int32(), "amount": pa.float32(), "status": pa.large_string(),
        "at": pa.timestamp("us", tz="UTC"), "day": pa.date32(), "email": pa.large_string(),
    }
    names = [f.name for f in schema.fields]
    return pa.table({n: pa.array([r.get(n) for r in rows], fields[n]) for n in names})


def model(rows):
    """What the rules find in `rows`: failures per rule, rows breaking any, rows breaching
    (a `quarantine` rule), and the newest event time."""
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
            "recent_day": r["day"] is not None and r["day"] < FLOOR,
        }
        if r["id"] is not None:
            seen.add(r["id"])
        for n, b in bad.items():
            failed[n] += b
        broke += any(bad.values())
        breaching += bad["range(amount)"]
    ats = [r["at"] for r in rows if r["at"] is not None]
    return failed, broke, breaching, max(ats) if ats else None


class Table:
    """One PyIceberg-made table, the rows each of its snapshots wrote, and the ways
    shapeshift is pointed at it."""

    def __init__(self, binary, work, how, spec=BY_STATUS):
        self.binary, self.work, self.how = binary, work, how
        self.catalog = SqlCatalog(
            "foreign", uri=f"sqlite:///{work}/catalog.db", warehouse=f"file://{work}/wh"
        )
        self.catalog.create_namespace("lake")
        self.table = self.catalog.create_table(
            "lake.t", schema=SCHEMA, partition_spec=spec,
            properties={"format-version": "2"},
        )
        self.dir = f"{work}/wh/lake/t"
        self.version = 0
        self.rules = os.path.join(work, "rules.yaml")
        with open(self.rules, "w") as f:
            f.write(RULES)

    def live(self):
        """The table's live rows, as PyIceberg reads them."""
        got = self.table.scan().to_arrow().to_pylist()
        for r in got:
            r.setdefault("email", None)
        return got

    def snapshot(self):
        return self.table.metadata.current_snapshot_id

    def target(self):
        """Where shapeshift reads the table: its metadata file, or the Hadoop layout."""
        meta = self.table.metadata_location.removeprefix("file://")
        if self.how == "metadata-file":
            return meta
        self.version += 1
        shutil.copy(meta, f"{self.dir}/metadata/v{self.version}.metadata.json")
        with open(f"{self.dir}/metadata/version-hint.text", "w") as f:
            f.write(str(self.version))
        return f"file://{self.dir}" if self.how == "file-url" else self.dir

    def check(self, *flags, rules=None):
        out = subprocess.run(
            [self.binary, "check", self.target(), "--spec", rules or self.rules,
             "--summary-json", *flags],
            capture_output=True, text=True,
        )
        if out.returncode not in (0, 1) or not out.stdout.strip():
            sys.exit(f"shapeshift check failed:\n{out.stdout}{out.stderr}")
        doc = json.loads(out.stdout)
        if "error" in doc:
            sys.exit(f"shapeshift check failed: {doc['error']}\n{out.stderr}")
        return out.returncode, doc


def expect(name, rows, code, doc, snapshot):
    """The check read exactly `rows`, and found in them what the model does."""
    failed, broke, breaching, newest = model(rows)
    q = doc["quality"]
    got = {r["name"]: r["failed"] for r in q["rules"]}
    problems = []
    if doc["rows"]["read"] != len(rows):
        problems.append(f"read {doc['rows']['read']} rows, the model {len(rows)}")
    if got != failed:
        problems.append(f"failures {got}, the model {failed}")
    if (q["rows_failed"], q["rows_breaching"]) != (broke, breaching):
        problems.append(f"rows failed/breaching {q['rows_failed']}/{q['rows_breaching']}, "
                        f"the model {broke}/{breaching}")
    if code != (1 if breaching else 0):
        problems.append(f"exit {code} with {breaching} breaching row(s)")
    want_newest = newest.strftime("%Y-%m-%dT%H:%M:%SZ") if newest else None
    if doc["freshness"]["newest"] != want_newest:
        problems.append(f"newest {doc['freshness']['newest']}, the model {want_newest}")
    if doc["snapshot_id"] != str(snapshot):
        problems.append(f"snapshot {doc['snapshot_id']}, the table's {snapshot}")
    if problems:
        raise Mismatch(f"[{name}] " + "; ".join(problems))


def scenario(binary, work, how):
    t = Table(binary, work, how)

    # An empty table: nothing to read, no snapshot.
    code, doc = t.check()
    if (code, doc["rows"]["read"], doc["snapshot_id"]) != (0, 0, None):
        raise Mismatch(f"[{how}] empty table: {doc}")

    first = [
        row(1, 10.0, "new", RECENT, dt.date(2026, 3, 1)),
        row(2, -3.5, "paid", LATE, dt.date(2026, 3, 1)),        # negative; late
        row(3, 20.0, "lost", RECENT, dt.date(2025, 12, 31)),    # not accepted; old day
        row(4, 5.0, None, None, None),                          # null status
        row(10, 8.0, "paid", RECENT, dt.date(2026, 3, 1)),      # shares id 2's file
    ]
    t.table.append(arrow(first, t.table.schema()))
    s1 = t.snapshot()
    code, doc = t.check()
    expect(f"{how}: first append", t.live(), code, doc, s1)

    second = [
        row(1, 7.0, "shipped", RECENT, dt.date(2026, 3, 2)),    # id 1 again
        row(5, 2000.0, "new", RECENT + dt.timedelta(minutes=30), dt.date(2026, 3, 2)),
        row(6, 1.25, "paid", RECENT, dt.date(2026, 3, 2)),
    ]
    t.table.append(arrow(second, t.table.schema()))
    s2 = t.snapshot()
    # Since the first: the second append's rows alone (id 1 is no repeat among them).
    code, doc = t.check("--since", str(s1))
    expect(f"{how}: since the first append", second, code, doc, s2)
    if doc["volume"]["snapshots"] != 1 or doc["volume"]["rows_added"] != 3:
        raise Mismatch(f"[{how}] volume since the first append: {doc['volume']}")
    # The whole table: both, id 1 repeated.
    code, doc = t.check()
    expect(f"{how}: two appends", t.live(), code, doc, s2)

    # PyIceberg deletes id 6, the only row of its file, which goes, and id 2, whose file (the
    # first append's) it rewrites without it: copy-on-write.
    t.table.delete(In("id", [2, 6]))
    s3 = t.snapshot()
    code, doc = t.check()
    expect(f"{how}: after a delete", t.live(), code, doc, s3)
    # Since the second append: the delete's rewritten files are read whole, the rows of the
    # first append among them again.
    rewritten = [r for r in t.live() if r["status"] == "paid"]
    if [r["id"] for r in rewritten] != [10]:
        raise Mismatch(f"[{how}] the delete left {rewritten}")
    code, doc = t.check("--since", str(s2))
    expect(f"{how}: since the second append, after the delete", rewritten, code, doc, s3)

    # An overwrite of one partition: `shipped` rows replaced by one new row.
    t.table.overwrite(
        arrow([row(7, 3.0, "shipped", RECENT, dt.date(2026, 3, 3))], t.table.schema()),
        overwrite_filter=EqualTo("status", "shipped"),
    )
    s4 = t.snapshot()
    code, doc = t.check()
    expect(f"{how}: after an overwrite", t.live(), code, doc, s4)

    # A column added: files written before it have none, and read as null.
    with t.table.update_schema() as u:
        u.add_column("email", StringType())
    third = [
        row(8, 4.0, "new", RECENT, dt.date(2026, 3, 4), email="a@x.io"),
        row(9, 6.0, "new", RECENT, dt.date(2026, 3, 4), email=None),
    ]
    t.table.append(arrow(third, t.table.schema()))
    s5 = t.snapshot()
    email = os.path.join(work, "email.yaml")
    with open(email, "w") as f:
        f.write("quality:\n  - { rule: not_null, column: email }\n")
    code, doc = t.check(rules=email)
    live = t.live()
    nulls = sum(r["email"] is None for r in live)
    if (code, doc["rows"]["read"], doc["quality"]["rules"][0]["failed"]) != (0, len(live), nulls):
        raise Mismatch(f"[{how}] after a column was added: read {doc['rows']['read']} of "
                       f"{len(live)}, {doc['quality']['rules'][0]['failed']} null email(s) of "
                       f"{nulls}")
    code, doc = t.check("--since", str(s4))
    expect(f"{how}: since the overwrite, after a column was added", third, code, doc, s5)

    # A snapshot the table never had is refused, and says so.
    out = subprocess.run([binary, "check", t.target(), "--spec", t.rules, "--since", "7"],
                         capture_output=True, text=True)
    if out.returncode != 2 or "snapshot 7 is not in the table's metadata" not in out.stderr:
        raise Mismatch(f"[{how}] an unknown --since: exit {out.returncode}\n{out.stderr}")
    print(f"ok: {how}: 5 snapshots, 10 checks matched the model")


def float_partitioned(binary, work):
    """A table partitioned by its `float` column: its manifests' partition values are Avro
    floats, which the check reads to plan its files."""
    t = Table(binary, work, "metadata-file", spec=BY_AMOUNT)
    first = [
        row(1, 0.1, "new", RECENT, dt.date(2026, 3, 1)),
        row(2, -3.5, "paid", RECENT, dt.date(2026, 3, 1)),      # negative
        row(3, 0.1, "paid", RECENT, dt.date(2026, 3, 1)),       # 0.1's file again
        row(4, None, "new", RECENT, dt.date(2026, 3, 1)),       # the null partition
    ]
    t.table.append(arrow(first, t.table.schema()))
    s1 = t.snapshot()
    code, doc = t.check()
    expect("float partition: first append", t.live(), code, doc, s1)
    second = [row(5, 2000.0, "new", RECENT, dt.date(2026, 3, 2))]
    t.table.append(arrow(second, t.table.schema()))
    code, doc = t.check("--since", str(s1))
    expect("float partition: since the first append", second, code, doc, t.snapshot())
    print("ok: a table partitioned by a float column, 2 checks matched the model")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--bin", required=True, help="the shapeshift binary")
    args = ap.parse_args()
    binary = os.path.abspath(args.bin)
    try:
        for how in ("metadata-file", "directory", "file-url"):
            with tempfile.TemporaryDirectory(prefix="ss-check-foreign-") as work:
                scenario(binary, work, how)
        with tempfile.TemporaryDirectory(prefix="ss-check-foreign-") as work:
            float_partitioned(binary, work)
    except Mismatch as e:
        sys.exit(f"MISMATCH {e}")


if __name__ == "__main__":
    main()
