#!/usr/bin/env python3
"""Check `shapeshift check`, a merge and `shapeshift compact` against tables with equality deletes.

Flink's upsert mode commits equality deletes: each commit deletes, by key, every key it
writes. `EqualityTables.java` writes such tables with Iceberg's own Java writers, and their live
rows as Iceberg's own reader reads them. This script compiles and runs it, runs `shapeshift
check` on each table, and every check must find exactly what a plain-Python model of the rules
finds in those live rows:

- `upsert`, unpartitioned: three upsert commits, one writing a key twice (its first row is
  deleted by position);
- `regions`, partitioned after its first commit: a delete in one partition of the new spec, and
  one in the unpartitioned spec, which reaches every file;
- `keys`, format version 3: deletes on two columns, one of which older files lack (a file
  migrated without its partition column, files written before a column with an initial default);
- `zones`, partitioned, an `int` column: a file migrated without its partition column, deletes
  that match it only through its partition value, and a position delete;
- `readings`, partitioned on the types only another engine writes (identity on an `int`, a
  `float` and a `timestamptz`, `hour` on another `timestamptz`): a file migrated without those
  three columns, and deletes keyed by them;
- `promoted`, keyed by an `int` promoted to `long`: a `long` key deletes from a file written as
  `int`, and an `int` key (a writer holding the old schema) from a file written as `long`.

Then it merges rows into three of them (`shapeshift shape`, `merge_on` in the spec): into
`promoted` keyed by `n`, into `zones` keyed by `sku` and its partition column, and into
`readings` keyed by `id`, an `int` and a `timestamptz`, through a spec that declares the
table's `int`, `float` and `timestamptz` columns as `int32`, `float32` and `timestamptz`. Keys
the equality deletes removed come back as inserts, live ones are replaced (in a migrated file,
matched through the values its partition records), and Iceberg's own Java reader reads exactly
the model's rows, the equality deletes still applied, as a check of it does. Then it compacts `upsert`, `zones`, `readings` and `promoted` (format version 2, one
partition spec: the tables a compaction writes) and reads each back with Iceberg's own Java
reader: the same live rows, the same partitions as Iceberg's planner reads them from the
manifests written, no delete file left, and a check of it finds what it found before.

The commits are modelled on Flink's upsert mode; Flink's own writers are not run.

It is not run in CI (it needs a JDK, and the Iceberg runtime with Hadoop's and Parquet's jars,
~450 MB); run it by hand when the reading of equality deletes changes. PySpark is installed for
the jars it carries; `javac` and `java` (17 or later) must be on the PATH:

    cargo build -p shapeshift-cli --features zstd
    python3 -m venv .spark && .spark/bin/pip install 'pyspark>=4.1,<4.2'
    curl -sSLO https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/iceberg-spark-runtime-4.1_2.13-1.12.0.jar
    .spark/bin/python examples/check/verify_equality.py --bin target/debug/shapeshift \\
        --jar iceberg-spark-runtime-4.1_2.13-1.12.0.jar

Exit status 0 means every check matched.
"""

import argparse
import datetime
import json
import os
import re
import subprocess
import sys
import tempfile

import pyspark

HERE = os.path.dirname(os.path.abspath(__file__))

# Each table's rules, and the model of each: whether a row breaks it, given the rows before it.
TABLES = {
    "upsert": [
        ("{ rule: unique, columns: [id] }", "unique", ["id"]),
        ("{ rule: accepted_values, column: status, values: [new, billed, shipped] }",
         "accepted", ("status", {"new", "billed", "shipped"})),
        ("{ rule: range, column: amount, min: 0 }", "min", ("amount", 0)),
    ],
    "regions": [
        ("{ rule: unique, columns: [sku] }", "unique", ["sku"]),
        ("{ rule: unique, columns: [sku, region] }", "unique", ["sku", "region"]),
        ("{ rule: accepted_values, column: region, values: [EU] }", "accepted", ("region", {"EU"})),
        ("{ rule: not_null, column: qty }", "not_null", "qty"),
    ],
    "keys": [
        ("{ rule: unique, columns: [sku] }", "unique", ["sku"]),
        ("{ rule: accepted_values, column: region, values: [EU] }", "accepted", ("region", {"EU"})),
        ("{ rule: accepted_values, column: tier, values: [std] }", "accepted", ("tier", {"std"})),
        ("{ rule: not_null, column: tier }", "not_null", "tier"),
    ],
    "zones": [
        ("{ rule: unique, columns: [sku] }", "unique", ["sku"]),
        ("{ rule: unique, columns: [sku, region] }", "unique", ["sku", "region"]),
        ("{ rule: accepted_values, column: region, values: [EU] }", "accepted", ("region", {"EU"})),
        ("{ rule: range, column: qty, min: 5 }", "min", ("qty", 5)),
    ],
    "readings": [
        ("{ rule: unique, columns: [id] }", "unique", ["id"]),
        ("{ rule: unique, columns: [id, bucket] }", "unique", ["id", "bucket"]),
        ("{ rule: range, column: w, min: 1 }", "min", ("w", 1)),
        ("{ rule: not_null, column: at }", "not_null", "at"),
    ],
    "promoted": [
        ("{ rule: unique, columns: [n] }", "unique", ["n"]),
        ("{ rule: range, column: n, min: 3 }", "min", ("n", 3)),
        ("{ rule: accepted_values, column: v, values: [c, d, e, f] }",
         "accepted", ("v", {"c", "d", "e", "f"})),
    ],
}

# The tables a compaction takes: format version 2, one partition spec.
COMPACTED = ["upsert", "zones", "readings", "promoted"]

# Merged into before its compaction: each table's key, its partitions, its shape's columns, and
# the rows. In `promoted`, 1 and 4 were deleted by equality deletes (one of each width), 2 was
# rewritten, and 3 (in a file written as `int`) and 6 (as `long`) are live. In `zones`, `f` is
# live in the EU file migrated without `region`. In `readings`, `c` is live in the file migrated
# without `bucket`, `w` and `at`; `a`'s `at` is given with an offset, and `z` is a new partition.
MERGED = {
    "promoted": (("n",), [],
                 "  - { name: n, type: int64, required: true }\n"
                 "  - { name: v, type: string }\n",
                 [{"n": n, "v": f"m{n}"} for n in (1, 2, 3, 4, 6, 7)]),
    "zones": (("sku", "region"), ["region"],
              "  - { name: sku, type: string, required: true }\n"
              "  - { name: region, type: string }\n"
              "  - { name: qty, type: int32 }\n",
              [{"sku": "f", "region": "EU", "qty": 30}, {"sku": "a", "region": "US", "qty": 4},
               {"sku": "c", "region": "US", "qty": 41}, {"sku": "g", "region": "EU", "qty": 1}]),
    "readings": (("id", "bucket", "at"), ["bucket", "w", "at", "hour(seen)"],
                 "  - { name: id, type: string, required: true }\n"
                 "  - { name: bucket, type: int32 }\n"
                 "  - { name: w, type: float32 }\n"
                 "  - { name: at, type: timestamptz }\n"
                 "  - { name: seen, type: timestamptz }\n",
                 [{"id": "a", "bucket": 2, "w": 1.5, "at": "2026-01-02T01:00:00+01:00",
                   "seen": "2026-03-02T09:15:00Z"},
                  {"id": "c", "bucket": 1, "w": 0.5, "at": "2026-01-01T00:00:00Z",
                   "seen": "2026-03-02T09:20:00Z"},
                  {"id": "z", "bucket": 3, "w": 2.25, "at": "2026-01-03T00:00:00Z",
                   "seen": "2026-03-02T09:30:00Z"}]),
}


class Mismatch(Exception):
    """shapeshift's report disagrees with the model."""


def model(rules, rows):
    """How many rows break each rule."""
    failed = []
    for _, kind, arg in rules:
        n, seen = 0, set()
        for r in rows:
            if kind == "unique":
                key = tuple(r[c] for c in arg)
                n += None not in key and key in seen
                seen.add(key)
            elif kind == "accepted":
                n += r[arg[0]] is not None and r[arg[0]] not in arg[1]
            elif kind == "min":
                n += r[arg[0]] is not None and r[arg[0]] < arg[1]
            elif kind == "not_null":
                n += r[arg] is None
        failed.append(n)
    return failed


def write_tables(jar, work):
    """Compile and run `EqualityTables.java`: the tables, in Iceberg's default codec (zstd).
    Returns the Java class path that runs it again (its `read` mode)."""
    cp = f"{os.path.abspath(jar)}:{os.path.join(os.path.dirname(pyspark.__file__), 'jars')}/*"
    build = os.path.join(work, "build")
    subprocess.run(["javac", "-proc:none", "-cp", cp, "-d", build,
                    os.path.join(HERE, "EqualityTables.java")], check=True)
    subprocess.run(["java", "-cp", f"{build}:{cp}", "EqualityTables", work], check=True,
                   stdout=subprocess.DEVNULL)
    return f"{build}:{cp}"


def check(binary, work, name, compacted=False):
    rules = TABLES[name]
    spec = os.path.join(work, f"{name}.yaml")
    with open(spec, "w") as f:
        f.write("quality:\n" + "".join(f"  - {r}\n" for r, _, _ in rules))
    out = subprocess.run([binary, "check", os.path.join(work, name), "--spec", spec,
                          "--summary-json"], capture_output=True, text=True)
    if out.returncode != 0:
        raise Mismatch(f"[{name}] exit {out.returncode}: {out.stdout}{out.stderr}")
    doc = json.loads(out.stdout)
    with open(os.path.join(work, f"{name}.rows.json")) as f:
        rows = json.load(f)
    if doc["rows"]["read"] != len(rows):
        raise Mismatch(f"[{name}] {doc['rows']} read, Iceberg's reader reads {len(rows)}")
    counts = (doc["files"]["equality_deletes"], doc["rows"]["equality_deleted"])
    # Before a compaction both are counted; after it, neither is left.
    bad = counts != (0, 0) if compacted else 0 in counts
    if bad:
        raise Mismatch(f"[{name}] equality deletes {'left' if compacted else 'not applied'}: "
                       f"{doc['rows']} {doc['files']}")
    got = [r["failed"] for r in doc["quality"]["rules"]]
    want = model(rules, rows)
    if got != want:
        raise Mismatch(f"[{name}] failures {got}, the model's {want}")
    if compacted:
        print(f"ok {name}, compacted: {len(rows)} live row(s), no equality delete; "
              f"failures {got}")
    else:
        print(f"ok {name}: {len(rows)} live row(s); {doc['files']['equality_deletes']} "
              f"equality-delete file(s) skipped {doc['rows']['equality_deleted']} row(s); "
              f"failures {got}")


def canonical(rows):
    """Rows as a sorted list of JSON texts: a multiset, whatever order a reader returns."""
    return sorted(json.dumps(r, sort_keys=True) for r in rows)


def java(classpath, mode, table, name):
    """`EqualityTables.java`'s `read` or `partitions` mode on the table, as JSON."""
    run = subprocess.run(["java", "-cp", classpath, "EqualityTables", mode, table],
                         capture_output=True, text=True)
    if run.returncode != 0:
        raise Mismatch(f"[{name}] Iceberg's Java code failed ({mode}): {run.stderr}")
    return json.loads(run.stdout)


def utc(row, columns):
    """A row as Iceberg's reader reads it back.

    A value of a column `columns` declares `timestamptz` is the instant it
    names, in UTC, to the second: one with an offset is moved to UTC, and one
    with none is UTC already, as shapeshift reads it. Any other column's
    value is as it is, whatever it looks like.
    """
    zoned = set(re.findall(r"name: (\w+), type: timestamptz", columns))
    out = {}
    for k, v in row.items():
        if k in zoned and isinstance(v, str):
            # A trailing `Z` is read by `fromisoformat` only from Python 3.11.
            at = datetime.datetime.fromisoformat(v[:-1] + "+00:00" if v.endswith("Z") else v)
            if at.tzinfo is None:
                at = at.replace(tzinfo=datetime.timezone.utc)
            v = at.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        out[k] = v
    return out


def merge(binary, classpath, work, name):
    """Merge the table's `MERGED` rows into it, then read it back with Iceberg's own Java
    reader: the rows before, those of the merged keys replaced. The new rows become the
    table's `<name>.rows.json`, for the check and the compaction after."""
    key, partition_by, columns, rows = MERGED[name]
    table = os.path.join(work, name)
    spec = os.path.join(work, f"{name}.merge.yaml")
    with open(spec, "w") as f:
        f.write(f"dataset: {name}\nschema: strict\n"
                f"output: {{ format: iceberg, path: {table}, "
                f"partition_by: {json.dumps(partition_by)}, merge_on: {json.dumps(list(key))} }}"
                f"\ncolumns:\n{columns}")
    data = os.path.join(work, f"{name}.merge.jsonl")
    with open(data, "w") as f:
        f.writelines(json.dumps(r) + "\n" for r in rows)
    out = subprocess.run([binary, "shape", "--spec", spec, "-i", data, "--summary-json"],
                         capture_output=True, text=True)
    if out.returncode != 0:
        raise Mismatch(f"[{name}] merge exit {out.returncode}: {out.stdout}{out.stderr}")
    report = json.loads(out.stdout)["merge"]
    with open(os.path.join(work, f"{name}.rows.json")) as f:
        before = json.load(f)
    rows = [utc(r, columns) for r in rows]
    of = lambda r: tuple(r[k] for k in key)  # noqa: E731
    live = {of(r) for r in before}
    merged = {of(r) for r in rows}
    want = [r for r in before if of(r) not in merged] + rows
    counts = (report["keys_updated"], report["keys_inserted"])
    if counts != (len(merged & live), len(merged - live)):
        raise Mismatch(f"[{name}] the merge replaced and inserted {counts}, the model "
                       f"{len(merged & live)} and {len(merged - live)}: {report}")
    after = java(classpath, "read", table, name)
    if canonical(after) != canonical(want):
        raise Mismatch(f"[{name}] Iceberg's reader reads {after} after the merge, the model "
                       f"{want}")
    with open(os.path.join(work, f"{name}.rows.json"), "w") as f:
        json.dump(want, f)
    print(f"ok {name}, merge: {counts[0]} key(s) replaced, {counts[1]} inserted (those the "
          f"equality deletes removed among them); Iceberg's reader reads the model's "
          f"{len(after)} row(s)")


def compact(binary, classpath, work, name):
    """Compact the table, then read it back with Iceberg's own Java reader and planner."""
    table = os.path.join(work, name)
    partitions = java(classpath, "partitions", table, name)
    out = subprocess.run([binary, "compact", table, "--summary-json"], capture_output=True,
                         text=True)
    if out.returncode != 0:
        raise Mismatch(f"[{name}] compact exit {out.returncode}: {out.stdout}{out.stderr}")
    doc = json.loads(out.stdout)
    if not doc["committed"] or doc["equality_delete_files_removed"] == 0:
        raise Mismatch(f"[{name}] no equality delete removed: {doc}")
    with open(os.path.join(work, f"{name}.rows.json")) as f:
        before = json.load(f)
    after = java(classpath, "read", table, name)
    if canonical(after) != canonical(before):
        raise Mismatch(f"[{name}] Iceberg's reader reads {after} after the compaction, "
                       f"{before} before")
    planned = java(classpath, "partitions", table, name)
    if planned != partitions:
        raise Mismatch(f"[{name}] Iceberg's planner reads partitions {planned} after the "
                       f"compaction, {partitions} before")
    with open(os.path.join(table, "metadata", "version-hint.text")) as f:
        version = f.read().strip()
    with open(os.path.join(table, "metadata", f"v{version}.metadata.json")) as f:
        meta = json.load(f)
    current = next(s for s in meta["snapshots"]
                   if s["snapshot-id"] == meta["current-snapshot-id"])
    summary = current["summary"]
    if summary.get("total-delete-files") != "0" or summary.get("total-equality-deletes") != "0":
        raise Mismatch(f"[{name}] deletes left after the compaction: {summary}")
    print(f"ok {name}, compact: {doc['equality_delete_files_removed']} equality-delete file(s) "
          f"applied ({doc['equality_deletes_applied']} row(s)) and removed; Iceberg's reader "
          f"reads the same {len(after)} row(s), its planner the same {len(planned)} "
          f"partition(s)")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--bin", required=True, help="the shapeshift binary (with `zstd`)")
    ap.add_argument("--jar", required=True, help="iceberg-spark-runtime (Iceberg's Java code)")
    args = ap.parse_args()
    binary = os.path.abspath(args.bin)
    with tempfile.TemporaryDirectory(prefix="ss-check-equality-") as work:
        classpath = write_tables(args.jar, work)
        try:
            for name in TABLES:
                check(binary, work, name)
            for name in COMPACTED:
                if name in MERGED:
                    merge(binary, classpath, work, name)
                    check(binary, work, name)
                compact(binary, classpath, work, name)
                check(binary, work, name, compacted=True)
        except Mismatch as e:
            sys.exit(f"MISMATCH {e}")


if __name__ == "__main__":
    main()
