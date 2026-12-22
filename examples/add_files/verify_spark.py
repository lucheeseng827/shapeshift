#!/usr/bin/env python3
"""Check `shapeshift add-files` against Iceberg's own Spark reader and its own `add_files`.

Spark writes plain Parquet files (no Iceberg field ids, timestamps as microseconds) and creates
Iceberg tables in the Hadoop layout. Then:

- `flat`, unpartitioned: `shapeshift add-files` adds four files to it, and Spark's own
  `add_files` procedure adds the same four to its twin `twin`. For each file, the two tables'
  manifests must record the same rows, value counts, null counts and bounds. One file's
  `amount` holds NaN, whose bounds Iceberg leaves out. Spark reads the model's rows, and a query
  at each bound's edge (an id, an amount, a time, a null, a NaN) finds what Spark finds reading
  the same Parquet files without Iceberg: a wrong bound or null count would have it skip a file.
- `parts`, partitioned by `region` and `days(ts)`: one file per (region, day), which `shapeshift
  add-files` adds. Spark finds each file's partition as the model's, reads the model's rows, and
  prunes by partition to the model's counts. A file whose rows span two days is refused, and the
  table is left as it was.
- Both are then compacted by `shapeshift compact`, and Spark reads the same rows again.

It is not run in CI (Spark and the Iceberg runtime are ~450 MB); run it by hand when
`add-files` changes:

    cargo build -p shapeshift-cli
    python3 -m venv .spark && .spark/bin/pip install 'pyspark>=4.1,<4.2'
    curl -sSLO https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/iceberg-spark-runtime-4.1_2.13-1.12.0.jar
    .spark/bin/python examples/add_files/verify_spark.py --bin target/debug/shapeshift \\
        --jar iceberg-spark-runtime-4.1_2.13-1.12.0.jar

Exit status 0 means every check matched.
"""

import argparse
import glob
import json
import math
import os
import shutil
import subprocess
import sys
import tempfile

from pyspark.sql import SparkSession

DAY_US = 86_400_000_000
BASE_DAY = 20_400  # 2025-11-07
SCHEMA = "id bigint, region string, amount double, us bigint"
DDL = "(id bigint, region string, amount double, ts timestamp)"
PROPS = (
    "TBLPROPERTIES ('format-version'='2', 'write.metadata.metrics.default'='full', "
    "'write.parquet.compression-codec'='snappy')"
)

failures = []


def check(ok, what):
    print(("ok   " if ok else "FAIL ") + what)
    if not ok:
        failures.append(what)


def rows_for(first_id, n, region, day, nulls=True, nans=False):
    """`n` rows of one region and day: amounts spread around zero, an occasional null, and with
    `nans` an occasional NaN."""
    out = []
    for i in range(n):
        amount = None if nulls and i % 7 == 3 else (i - n // 2) * 1.25
        if nans and i % 5 == 1:
            amount = float("nan")
        out.append((first_id + i, region, amount, (BASE_DAY + day) * DAY_US + i * 1_000_003))
    return out


def norm(rows):
    """Rows with NaN as a string, so that two NaNs compare equal."""
    return [
        tuple("NaN" if isinstance(v, float) and math.isnan(v) else v for v in r) for r in rows
    ]


def write_file(spark, rows, out_dir):
    """`rows` as one Parquet file, as Spark writes one: returns its path."""
    df = spark.createDataFrame(rows, SCHEMA).selectExpr(
        "id", "region", "amount", "timestamp_micros(us) AS ts"
    )
    df.coalesce(1).write.mode("overwrite").parquet(out_dir)
    (path,) = glob.glob(os.path.join(out_dir, "part-*.parquet"))
    return path


def table_rows(spark, table):
    got = spark.sql(
        f"SELECT id, region, amount, unix_micros(ts) AS us FROM local.db.{table}"
    ).collect()
    return norm(sorted(tuple(r) for r in got))


def plain(path):
    for prefix in ("file://", "file:"):
        if path.startswith(prefix):
            return path[len(prefix):]
    return path


def files_of(spark, table):
    got = spark.sql(
        f"SELECT file_path, record_count, value_counts, null_value_counts, lower_bounds, "
        f"upper_bounds FROM local.db.{table}.files"
    ).collect()
    return {plain(r.file_path): r for r in got}


def shapeshift(args, *argv):
    return subprocess.run([args.bin, *argv], capture_output=True, text=True)


def count(spark, table, where):
    return spark.sql(f"SELECT count(*) FROM local.db.{table} WHERE {where}").collect()[0][0]


def model_count(model, pred):
    return sum(1 for r in model if pred(r))


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--bin", required=True, help="the shapeshift binary")
    ap.add_argument("--jar", required=True, help="iceberg-spark-runtime-4.1_2.13-1.12.0.jar")
    args = ap.parse_args()
    args.bin = os.path.abspath(args.bin)
    work = tempfile.mkdtemp(prefix="ss-add-files-")
    wh = os.path.join(work, "wh")
    spark = (
        SparkSession.builder.master("local[1]")
        .config("spark.jars", os.path.abspath(args.jar))
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", wh)
        .config("spark.sql.catalog.local.cache-enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        flat_and_twin(spark, args, work, wh)
        partitioned(spark, args, work, wh)
    finally:
        spark.stop()
        shutil.rmtree(work, ignore_errors=True)
    if failures:
        print(f"{len(failures)} check(s) failed")
        sys.exit(1)
    print("every check matched")


def seed(spark, table, partitioned_by=""):
    spark.sql(f"CREATE TABLE local.db.{table} {DDL} USING iceberg {partitioned_by} {PROPS}")
    spark.sql(
        f"INSERT INTO local.db.{table} VALUES "
        f"(0, 'eu', 1.0, timestamp_micros({BASE_DAY * DAY_US}))"
    )


def flat_and_twin(spark, args, work, wh):
    seed(spark, "flat")
    seed(spark, "twin")
    src = os.path.join(work, "src_flat")
    os.makedirs(src)
    model = [(0, "eu", 1.0, BASE_DAY * DAY_US)]
    paths = []
    for k, (region, day) in enumerate([("eu", 0), ("us", 1), ("eu", 2), ("us", 3)]):
        rows = rows_for(100 * (k + 1), 40, region, day, nans=k == 3)
        model += rows
        written = write_file(spark, rows, os.path.join(work, f"out_flat_{k}"))
        path = os.path.join(src, f"f{k}.parquet")
        shutil.move(written, path)
        paths.append(path)
    model.sort(key=lambda r: (r[0], r[1], r[2] is None, r[2] or 0.0, r[3]))

    out = shapeshift(args, "add-files", os.path.join(wh, "db", "flat"), *paths, "--summary-json")
    doc = json.loads(out.stdout or "{}")
    check(
        out.returncode == 0 and doc.get("committed") and doc["files"]["added"] == 4,
        f"flat: shapeshift added the four files ({out.stderr.strip() or doc})",
    )
    spark.sql(f"CALL local.system.add_files(table => 'db.twin', source_table => '`parquet`.`{src}`')")

    ours, theirs = files_of(spark, "flat"), files_of(spark, "twin")
    for path in paths:
        o, t = ours.get(path), theirs.get(path)
        if o is None or t is None:
            check(False, f"flat/twin: {os.path.basename(path)} in both tables")
            continue
        name = os.path.basename(path)
        check(o.record_count == t.record_count, f"{name}: record_count {o.record_count}")
        check(o.value_counts == t.value_counts, f"{name}: value_counts")
        check(o.lower_bounds == t.lower_bounds, f"{name}: lower_bounds")
        check(o.upper_bounds == t.upper_bounds, f"{name}: upper_bounds")
        check(
            o.null_value_counts == t.null_value_counts,
            f"{name}: null_value_counts {dict(o.null_value_counts)} against {dict(t.null_value_counts)}",
        )

    props = {r[0]: r[1] for r in spark.sql("SHOW TBLPROPERTIES local.db.flat").collect()}
    check("schema.name-mapping.default" in props, "flat: the name mapping is a table property")
    check(table_rows(spark, "flat") == norm(sorted(model)), "flat: Spark reads the model's rows")
    check(table_rows(spark, "twin") == norm(sorted(model)), "twin: Spark reads the model's rows")
    # What a query finds, as Spark reads the same files with no Iceberg (no file skipped), and
    # the seed row, which the model holds.
    spark.read.parquet(src).createOrReplaceTempView("raw")
    seed_row = model[0]
    finite = [r for r in model[1:] if r[2] is not None and not math.isnan(r[2])]
    probes = [
        ("id = 100", lambda r: r[0] == 100),
        (f"id = {max(r[0] for r in model)}", lambda r: r[0] == max(x[0] for x in model)),
        (
            f"amount >= {max(r[2] for r in finite)}",
            lambda r: r[2] is not None and r[2] >= max(x[2] for x in finite),
        ),
        (
            f"amount > {max(r[2] for r in finite)}",
            lambda r: r[2] is not None and r[2] > max(x[2] for x in finite),
        ),
        (
            f"amount <= {min(r[2] for r in finite)}",
            lambda r: r[2] is not None and r[2] <= min(x[2] for x in finite),
        ),
        ("isnan(amount)", lambda r: False),
        ("amount = double('NaN')", lambda r: False),
        ("amount = 0.0", lambda r: r[2] == 0.0),
        ("amount IS NULL", lambda r: r[2] is None),
        ("region = 'us'", lambda r: r[1] == "us"),
        (
            f"ts >= timestamp_micros({max(r[3] for r in model)})",
            lambda r: r[3] >= max(x[3] for x in model),
        ),
    ]
    for where, pred in probes:
        # The seed row by the model (it has no NaN); the files' rows as Spark reads them raw.
        raw = spark.sql(f"SELECT count(*) FROM raw WHERE {where}").collect()[0][0]
        want = raw + model_count([seed_row], pred)
        got, twin = count(spark, "flat", where), count(spark, "twin", where)
        check(
            got == want and twin == want,
            f"flat: WHERE {where}: {got} row(s), Iceberg's own add_files {twin}, the files {want}",
        )

    out = shapeshift(args, "compact", os.path.join(wh, "db", "flat"))
    check(out.returncode == 0, f"flat: compacted ({out.stderr.strip()})")
    check(
        table_rows(spark, "flat") == norm(sorted(model)),
        "flat, compacted: Spark reads the model's rows",
    )


def partitioned(spark, args, work, wh):
    seed(spark, "parts", "PARTITIONED BY (region, days(ts))")
    model = [(0, "eu", 1.0, BASE_DAY * DAY_US)]
    expect = {}
    paths = []
    for k, (region, day) in enumerate([("eu", 0), ("eu", 1), ("us", 1), ("us", 3)]):
        rows = rows_for(1000 * (k + 1), 25, region, day)
        model += rows
        path = write_file(spark, rows, os.path.join(work, f"out_parts_{k}"))
        paths.append(path)
        expect[path] = (region, BASE_DAY + day)
    table = os.path.join(wh, "db", "parts")
    out = shapeshift(args, "add-files", table, *paths, "--summary-json")
    doc = json.loads(out.stdout or "{}")
    check(
        out.returncode == 0 and doc.get("committed") and doc.get("partitions") == 4,
        f"parts: shapeshift added four files in four partitions ({out.stderr.strip() or doc})",
    )
    got = spark.sql(
        "SELECT file_path, partition.region AS region, "
        "datediff(partition.ts_day, date'1970-01-01') AS day FROM local.db.parts.files"
    ).collect()
    by_path = {plain(r.file_path): (r.region, r.day) for r in got}
    for path, want in expect.items():
        check(by_path.get(path) == want, f"parts: {os.path.basename(path)} is in {want}, as Spark reads its partition")
    check(table_rows(spark, "parts") == norm(sorted(model)), "parts: Spark reads the model's rows")
    for where, pred in [
        ("region = 'us'", lambda r: r[1] == "us"),
        (
            f"ts >= timestamp_micros({(BASE_DAY + 1) * DAY_US}) AND ts < timestamp_micros({(BASE_DAY + 2) * DAY_US})",
            lambda r: (BASE_DAY + 1) * DAY_US <= r[3] < (BASE_DAY + 2) * DAY_US,
        ),
        (
            f"region = 'eu' AND ts < timestamp_micros({(BASE_DAY + 1) * DAY_US})",
            lambda r: r[1] == "eu" and r[3] < (BASE_DAY + 1) * DAY_US,
        ),
    ]:
        got, want = count(spark, "parts", where), model_count(model, pred)
        check(got == want, f"parts: WHERE {where}: {got} row(s), the model {want}")

    # A file whose rows span two days: refused, the table as it was.
    snapshots = spark.sql("SELECT count(*) FROM local.db.parts.snapshots").collect()[0][0]
    span = rows_for(9000, 2, "eu", 0) + rows_for(9100, 2, "eu", 1)
    bad = write_file(spark, span, os.path.join(work, "out_span"))
    out = shapeshift(args, "add-files", table, bad)
    check(
        out.returncode == 1 and "more than one partition" in out.stderr,
        f"parts: a file spanning two days is refused ({out.stderr.strip()[:200]})",
    )
    after = spark.sql("SELECT count(*) FROM local.db.parts.snapshots").collect()[0][0]
    check(after == snapshots, "parts: nothing committed")

    out = shapeshift(args, "compact", table)
    check(out.returncode == 0, f"parts: compacted ({out.stderr.strip()})")
    check(
        table_rows(spark, "parts") == norm(sorted(model)),
        "parts, compacted: Spark reads the model's rows",
    )


if __name__ == "__main__":
    main()
