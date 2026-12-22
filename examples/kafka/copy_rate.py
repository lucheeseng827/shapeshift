#!/usr/bin/env python3
"""How fast a topic is copied as it is (`source.kafka.format: raw`), and what the copy costs on
disk: the `load` producer writes RECORDS records to a new topic, then `shapeshift shape` copies
it in runs of at most MAX_RECORDS, one after another, until a run finds nothing new.

Printed: one JSON line, with the records copied, the runs, their time in all, the records and
the records' own bytes (key and value, as the producer counted them) a second of run time, the
largest any one run's process grew to, and the copy's size on disk against the records' own
bytes. The copy must hold as many rows as were produced, the runs' new records must add up to
that, and `shapeshift check` must find every row's identity present, no identity twice, and each
within bounds. For `--format json` that proves every record once: N distinct ids below N are the
N produced. For a raw copy (`partition`, `offset`) it is a bound, not a proof: the partition
among the partitions and the offset within the largest partition's admit identities no record
has when the partitions hold unequal counts. Equal totals alone would not show even that: a lost
record and a doubled one cancel out. `unique` keeps at most 1,000,000 keys, so a run past that
is refused rather than checked in part.

`--format json` lands the same topic the usual way, each value a row, for comparison.
`--keep DIR` leaves the copy in DIR, for a reader to be measured on it; DIR must not exist, so
a second run never adds to a first's copy.

Usage (from the workspace root, with a broker; the release build is what the rates are of):

    cargo build --release -p shapeshift-cli --features kafka
    cargo build --release -p shapeshift-kafka --features write --example load
    python3 examples/kafka/copy_rate.py --bin target/release/shapeshift \\
        --load target/release/examples/load --brokers 127.0.0.1:9092 \\
        --records 1000000 --value-bytes 200 --max-records 100000
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time


def run_measured(args):
    """Run `args` to its end: its stdout, stderr, exit status, and the most memory that one
    process held (its own peak resident set, in MiB), where the platform says (`wait4`, which
    Linux and macOS have; None elsewhere). Measured per process, so a producer's or another
    run's peak is never taken for this one's."""
    p = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if not hasattr(os, "wait4"):
        out, err = p.communicate()
        return out, err, p.returncode, None
    # Both pipes are read to their end at once (stderr on a thread): a run that fills one while
    # the other is waited on would stop. Then the process is reaped here, which hands back its
    # resource use (`communicate` would reap it and lose that).
    errs = []
    reader = threading.Thread(target=lambda: errs.append(p.stderr.read()))
    reader.start()
    out = p.stdout.read()
    reader.join()
    _, status, usage = os.wait4(p.pid, 0)
    p.returncode = os.waitstatus_to_exitcode(status)
    # Linux reports kilobytes, macOS bytes.
    peak = usage.ru_maxrss / (2**20 if sys.platform == "darwin" else 2**10)
    return out, errs[0], p.returncode, peak


def tree_bytes(path):
    total = 0
    for root, _, files in os.walk(path):
        for f in files:
            total += os.path.getsize(os.path.join(root, f))
    return total


def identity_check(bin, table, columns, ranges, work):
    """Rows that break each record's identity, by `shapeshift check` over every row: `unique` on
    `columns` (a record held twice), `not_null` on each of them (a row with no identity, which
    `unique` and `range` both let pass), and `range` on each (column, low, high) of `ranges` (an
    identity out of bounds). Returns (repeated, missing or outside)."""
    rules = f"{work}/identity.yaml"
    with open(rules, "w") as f:
        f.write("quality:\n  - {rule: unique, columns: " + json.dumps(columns) + "}\n")
        for column in columns:
            f.write(f"  - {{rule: not_null, column: {column}}}\n")
        for column, low, high in ranges:
            f.write(f"  - {{rule: range, column: {column}, min: {low}, max: {high}}}\n")
    o = subprocess.run([bin, "check", "--spec", rules, table, "--summary-json"],
                       capture_output=True, text=True)
    doc = json.loads(o.stdout)
    if not doc.get("ok"):
        sys.exit(f"the identity check failed: {o.stdout.strip()} {o.stderr.strip()}")
    rules_found = doc["quality"]["rules"]
    # `unique` keeps at most a million keys and checks no row past them: a check cut short
    # proves nothing of the rows it did not reach.
    if any(r.get("truncated") for r in rules_found):
        sys.exit(f"the identity check stopped at its limit of keys after "
                 f"{rules_found[0]['checked']} rows: copy fewer records (at most 1,000,000) for "
                 "every one to be checked")
    return rules_found[0]["failed"], sum(r["failed"] for r in rules_found[1:])


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--bin", required=True, help="the shapeshift binary, built with kafka")
    ap.add_argument("--load", required=True, help="shapeshift-kafka's load example")
    ap.add_argument("--brokers", required=True)
    ap.add_argument("--records", type=int, default=1_000_000)
    ap.add_argument("--partitions", type=int, default=3)
    ap.add_argument("--value-bytes", type=int, default=200)
    ap.add_argument("--compression", default="none", help="the producer's: none, gzip or snappy")
    ap.add_argument("--max-records", type=int, default=100_000, help="each run's bound")
    ap.add_argument("--format", choices=["raw", "json"], default="raw")
    ap.add_argument("--keep", help="leave the copy in this directory (it must not exist)")
    a = ap.parse_args()
    if a.keep and os.path.exists(a.keep):
        sys.exit(f"--keep {a.keep} exists: a run would add to the copy there; name a new one")

    topic = f"copy-rate-{int(time.time())}"
    work = tempfile.mkdtemp(prefix="shapeshift-copy-rate-")
    table = a.keep or f"{work}/table"
    load = subprocess.run(
        [a.load, a.brokers, str(a.partitions), str(a.records), str(a.value_bytes),
         a.compression, topic],
        capture_output=True, text=True,
    )
    if load.returncode != 0:
        sys.exit(f"the producer failed: {load.stderr.strip()}")
    # The value bytes the producer wrote, as it counted them (a small `--value-bytes` is
    # rounded up to the value's envelope).
    value_bytes = json.loads(load.stdout.strip().splitlines()[-1])["value_bytes"]
    url = f"kafka://{a.brokers}/{topic}"
    spec = f"{work}/copy.yaml"
    # The path as a JSON string, which YAML reads as it is: a `: ` or a `#` in it stays the path.
    with open(spec, "w") as f:
        f.write("dataset: copy\nsource:\n  kafka: {brokers: ['localhost:9092'], topic: t, "
                f"format: {a.format}}}\noutput: {{format: iceberg, path: {json.dumps(table)}}}\n")
    runs, new, took, peak = 0, 0, 0.0, None
    while True:
        started = time.monotonic()
        out, err, code, run_peak = run_measured(
            [a.bin, "shape", "--spec", spec, "--from", url, "--output", table, "--to", "iceberg",
             "--append", "--max-records", str(a.max_records), "--summary-json"]
        )
        took += time.monotonic() - started
        if code != 0:
            sys.exit(f"a run failed ({code}): {err.strip()}")
        if run_peak is not None:
            peak = max(peak or 0, run_peak)
        n = json.loads(out)["source"]["new"]
        runs += 1
        new += n
        if n == 0:
            break
    inspect = subprocess.run([a.bin, "inspect", table], capture_output=True, text=True)
    m = re.search(r"total-records: (\d+)", inspect.stdout)
    landed = int(m.group(1)) if m else None
    # Record n is the value's `id` n, in partition n % P at offset n // P (the producer writes
    # each partition's records in order, from offset 0). As many distinct identities as records,
    # each one produced, are the records produced: a JSON row's `id` in [0, N), exactly; a raw
    # row's partition and offset within the partitions and the largest partition's offsets,
    # exactly when the partitions hold as many each.
    if a.format == "raw":
        identity = ["partition", "offset"]
        ranges = [("partition", 0, a.partitions - 1),
                  ("offset", 0, -(-a.records // a.partitions) - 1)]
    else:
        identity, ranges = ["id"], [("id", 0, a.records - 1)]
    doubled, outside = identity_check(a.bin, table, identity, ranges, work)
    # Each record's own bytes: its key (`k<n>`) and its value.
    own = sum(len(f"k{n}") for n in range(a.records)) + value_bytes
    size = tree_bytes(table)
    print(json.dumps({
        "format": a.format,
        "topic": topic,
        "records": a.records,
        "value_bytes": a.value_bytes,
        "partitions": a.partitions,
        "max_records": a.max_records,
        "runs": runs,
        "seconds": round(took, 2),
        "records_per_second": round(new / took) if took else None,
        "own_mib_per_second": round(own / took / 2**20, 1) if took else None,
        "peak_rss_mib": round(peak) if peak is not None else None,
        "copy_bytes": size,
        "copy_to_own": round(size / own, 3),
        "repeated": doubled,
        "missing_or_out_of_bounds": outside,
    }), flush=True)
    # The spec and the rules; the copy too, unless it is kept (elsewhere).
    shutil.rmtree(work, ignore_errors=True)
    # As many rows as records, each with an identity, none twice, each within bounds.
    if landed != a.records or new != a.records or doubled != 0 or outside != 0:
        sys.exit(f"lost or doubled: produced {a.records}, the copy holds {landed}, the runs read "
                 f"{new} new, {doubled} row(s) repeat a record already there, {outside} hold no "
                 "identity or one out of bounds")


if __name__ == "__main__":
    main()
