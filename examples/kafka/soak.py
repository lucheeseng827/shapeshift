#!/usr/bin/env python3
"""A table that follows a Kafka topic, under a steady load with a burst ten times that:
the lag rises and comes back, and the table ends with as many rows as were produced (each
record once, where its identity can show it: below).

The `steady` producer (an example of shapeshift-kafka) appends RATE records a second for
SECONDS, and from BURST_AT, for BURST_FOR seconds, enough more to make ten times RATE.
Meanwhile `shapeshift shape --from kafka://…` runs every EVERY seconds, as a scheduler would,
each run bounded by `--max-records` when given, and each run's `--summary-json` is kept: the
records new to the table, how long the run took, and its `sync` report (the state, the lag
in seconds and in records). Once the producer has stopped, the runs go on until one is
level with nothing waiting.

Then `shapeshift inspect` must count as many rows as were produced, the runs' new records must
add up to it, and `shapeshift check` must find every row's identity present and none twice: a
value's `id`, all below the count (so every record once, exactly); or a raw copy's `partition`
and `offset`, its partition among the topic's. A raw run's offsets are checked for repeats
only, with no range (the producer gives no per-partition count), so it shows no record twice,
not that every record landed.

Printed: a line a run, then one JSON line of what was found: the lag before the burst, its
peak in records and seconds, how long after the burst ended the lag was back to where it
was before it, and the rate runs applied records at while behind.

Usage (from the workspace root, with a broker; the release build is what the rates are of):

    cargo build --release -p shapeshift-cli --features kafka
    cargo build --release -p shapeshift-kafka --features write --example steady
    python3 examples/kafka/soak.py --bin target/release/shapeshift \\
        --steady target/release/examples/steady --brokers 127.0.0.1:9092 \\
        --max-records 5000 --every 5

With `--max-records 5000 --every 5` a table can take 1,000 records a second: the steady rate
(200) is a fifth of that, and the burst (2,000) twice it, so a backlog builds while the burst
lasts and drains after. Without `--max-records` each run takes what it finds, and the lag is
how long a run takes.

`--raw` copies the topic as it is (`source.kafka.format: raw`): every record a row, its key,
value and headers as bytes.
"""

import argparse
import json
import re
import shutil
import statistics
import subprocess
import sys
import tempfile
import time


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--bin", required=True, help="the shapeshift binary, built with kafka")
    ap.add_argument("--steady", required=True, help="the steady producer example")
    ap.add_argument("--brokers", required=True)
    ap.add_argument("--topic", help="default: a new one, named for this run")
    ap.add_argument("--partitions", type=int, default=3)
    ap.add_argument("--rate", type=float, default=200.0, help="records a second, steadily")
    ap.add_argument("--seconds", type=float, default=240.0, help="how long the producer runs")
    ap.add_argument("--burst-at", type=float, default=60.0)
    ap.add_argument("--burst-for", type=float, default=60.0)
    ap.add_argument("--every", type=float, default=5.0, help="seconds from one run's start to the next's")
    ap.add_argument("--max-records", type=int, help="each run's bound")
    ap.add_argument("--out", help="write each run's line here too (JSON lines)")
    ap.add_argument("--raw", action="store_true",
                    help="copy the topic as it is (source.kafka.format: raw), every record a row")
    a = ap.parse_args()

    topic = a.topic or f"soak-{int(time.time())}"
    work = tempfile.mkdtemp(prefix="shapeshift-soak-")
    table = f"{work}/table"
    url = f"kafka://{a.brokers}/{topic}"
    # A raw copy is a spec's `format: raw`; `--from` keeps it and names the brokers and topic.
    # The path as a JSON string, which YAML reads as it is.
    spec = None
    if a.raw:
        spec = f"{work}/raw.yaml"
        with open(spec, "w") as f:
            f.write("dataset: copy\nsource:\n  kafka: {brokers: ['localhost:9092'], topic: t, "
                    "format: raw}\noutput: {format: iceberg, path: " + json.dumps(table) + "}\n")
    burst_extra = a.rate * 9  # ten times the steady rate, in all
    # Its output goes to files, read once it has exited: a pipe nobody reads meanwhile would
    # fill with its once-a-second lines and stop it.
    producer_out = open(f"{work}/producer.out", "w+")
    producer_err = open(f"{work}/producer.err", "w+")
    producer = subprocess.Popen(
        [a.steady, a.brokers, topic, str(a.partitions), str(a.rate), str(a.seconds),
         str(burst_extra), str(a.burst_at), str(a.burst_for)],
        stdout=producer_out, stderr=producer_err, text=True,
    )
    t0 = time.monotonic()
    burst_end = a.burst_at + a.burst_for
    out = open(a.out, "w") if a.out else None
    runs = []
    try:
        time.sleep(1.0)  # the producer creates the topic first
        while True:
            # Done before this run began: the run reads every record it produced.
            producer_done = producer.poll() is not None
            started = time.monotonic()
            args = [a.bin, "shape", "--from", url, "--output", table, "--to", "iceberg",
                    "--append", "--summary-json"]
            if a.max_records:
                args += ["--max-records", str(a.max_records)]
            if spec:
                args += ["--spec", spec]
            o = subprocess.run(args, capture_output=True, text=True)
            took = time.monotonic() - started
            if o.returncode != 0:
                sys.exit(f"a run failed ({o.returncode}): {o.stderr.strip()}")
            doc = json.loads(o.stdout)
            sync = doc.get("sync") or {}
            run = {
                "t": round(started - t0, 2),
                "took": round(took, 3),
                "new": doc["source"]["new"],
                "state": sync.get("state"),
                "lag_records": (sync.get("lag") or {}).get("records"),
                "lag_seconds": (sync.get("lag") or {}).get("seconds"),
                "capture_age_seconds": (sync.get("capture") or {}).get("age_seconds"),
            }
            runs.append(run)
            print(json.dumps(run), flush=True)
            if out:
                out.write(json.dumps(run) + "\n")
            if producer_done and run["state"] == "level" and run["lag_records"] == 0:
                break
            time.sleep(max(0.0, a.every - took))
    finally:
        if out:
            out.close()
        # A run that failed leaves no producer behind.
        if producer.poll() is None:
            producer.terminate()
            producer.wait()
    producer_out.seek(0)
    producer_err.seek(0)
    stdout, stderr = producer_out.read(), producer_err.read()
    if producer.returncode != 0:
        sys.exit(f"the producer failed: {stderr.strip()}")
    produced = json.loads(stdout.strip().splitlines()[-1])["produced"]

    inspect = subprocess.run([a.bin, "inspect", table], capture_output=True, text=True)
    m = re.search(r"total-records: (\d+)", inspect.stdout)
    landed = int(m.group(1)) if m else None
    new = sum(r["new"] for r in runs)
    # Each row's identity present, none twice, within bounds (a raw copy's partition and offset;
    # a value's id): equal totals alone would not show it, as a lost record and a doubled one
    # cancel out. A value's `id` counts from 0, so as many distinct ids as records, all below
    # that count, are the records produced; a raw copy's offsets are each partition's own, and
    # only its partition is bounded, so for it this is a bound, not a proof.
    rules = f"{work}/identity.yaml"
    with open(rules, "w") as f:
        columns = ["partition", "offset"] if a.raw else ["id"]
        f.write("quality:\n  - {rule: unique, columns: " + json.dumps(columns) + "}\n")
        # A null identity is no repeat of another and in no range's way: held apart.
        for column in columns:
            f.write(f"  - {{rule: not_null, column: {column}}}\n")
        if a.raw:
            f.write(f"  - {{rule: range, column: partition, min: 0, max: {a.partitions - 1}}}\n")
        else:
            f.write(f"  - {{rule: range, column: id, min: 0, max: {produced - 1}}}\n")
    check = subprocess.run([a.bin, "check", "--spec", rules, table, "--summary-json"],
                           capture_output=True, text=True)
    checked = json.loads(check.stdout)
    if not checked.get("ok"):
        sys.exit(f"the identity check failed: {check.stdout.strip()} {check.stderr.strip()}")
    rules_found = checked["quality"]["rules"]
    # `unique` keeps at most a million keys and checks no row past them: a check cut short
    # proves nothing of the rows it did not reach.
    if any(r.get("truncated") for r in rules_found):
        sys.exit("the identity check stopped at its limit of keys after "
                 f"{rules_found[0]['checked']} "
                 "rows: produce fewer records (at most 1,000,000) for every one to be checked")
    doubled = rules_found[0]["failed"]
    outside = sum(r["failed"] for r in rules_found[1:])

    before = [r["lag_records"] for r in runs if r["t"] < a.burst_at and r["lag_records"] is not None]
    usual = max(before) if before else 0
    peak = max(runs, key=lambda r: r["lag_records"] or 0)
    peak_s = max((r["lag_seconds"] or 0) for r in runs)
    back = next((r for r in runs if r["t"] > burst_end and (r["lag_records"] or 0) <= usual), None)
    behind = [r for r in runs if (r["lag_records"] or 0) > usual and r["took"] > 0]
    found = {
        "produced": produced,
        "landed": landed,
        "runs_new": new,
        "repeated": doubled,
        "missing_or_out_of_bounds": outside,
        "runs": len(runs),
        "lag_records_before_burst_max": usual,
        "lag_records_peak": peak["lag_records"],
        "lag_records_peak_at": peak["t"],
        "lag_seconds_peak": round(peak_s, 1),
        "lag_back_seconds_after_burst": round(back["t"] - burst_end, 1) if back else None,
        "apply_records_per_run_second_while_behind": (
            round(sum(r["new"] for r in behind) / sum(r["took"] for r in behind))
            if behind else None
        ),
        "run_seconds_median": round(statistics.median(r["took"] for r in runs), 3),
    }
    print(json.dumps(found), flush=True)
    shutil.rmtree(work, ignore_errors=True)
    # As many rows as records, each with an identity, none twice, each within bounds.
    if landed != produced or new != produced or doubled != 0 or outside != 0:
        sys.exit(f"lost or doubled: produced {produced}, the table holds {landed}, "
                 f"the runs read {new} new, {doubled} row(s) repeat a record already there, "
                 f"{outside} hold no identity or one out of bounds")


if __name__ == "__main__":
    main()
