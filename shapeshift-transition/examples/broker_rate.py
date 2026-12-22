#!/usr/bin/env python3
"""How fast `shapeshift transition check` reads a real broker: a topic and an exact copy of
it that keeps its offsets, checked by sample and in full, each run timed and its peak memory
taken from the operating system (os.wait4, per child).

The `load` example (shapeshift-kafka) writes the same records to `rate-<t>` and
`copy.rate-<t>`. Then each configuration is a spec with a journal of its own, run once with
`--summary-json`; its records compared, ranges and verdict come from the summary. A last run
asks a finished journal again. The broker and the referee share the machine, so the times
are both of them.

With `--new-brokers`, the copy is written to another cluster instead (the same records,
from the same first time), so the check reads two clusters, as in a real move.

Usage (from the workspace root, a broker at 127.0.0.1:9092, the release builds):

    cargo build --release -p shapeshift-cli --features transition
    cargo build --release -p shapeshift-kafka --features write --example load
    python3 shapeshift-transition/examples/broker_rate.py --bin target/release/shapeshift \\
        --load target/release/examples/load --brokers 127.0.0.1:9092 --records 1000000
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time


def run(args):
    """Run `args` to its end: its exit status, stdout, stderr and seconds."""
    started = time.monotonic()
    p = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    out, err = p.communicate()
    took = time.monotonic() - started
    return p.returncode, out.decode(), err.decode(), took


def peak_mib(args):
    """Run `args` and return (status, stdout, stderr, seconds, peak MiB) via wait4."""
    started = time.monotonic()
    p = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    # Both pipes read at once: a child that fills one while the other is read would wait.
    got = {}
    readers = [threading.Thread(target=lambda k=k, f=f: got.__setitem__(k, f.read()))
               for k, f in (("out", p.stdout), ("err", p.stderr))]
    for t in readers:
        t.start()
    _, status, usage = os.wait4(p.pid, 0)
    for t in readers:
        t.join()
    out, err = got["out"], got["err"]
    took = time.monotonic() - started
    p.returncode = os.waitstatus_to_exitcode(status)
    return p.returncode, out.decode(), err.decode(), took, usage.ru_maxrss / 1024


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--bin", required=True)
    ap.add_argument("--load", required=True)
    ap.add_argument("--brokers", required=True)
    ap.add_argument("--records", type=int, default=1_000_000)
    ap.add_argument("--partitions", type=int, default=3)
    ap.add_argument("--value-bytes", type=int, default=200)
    ap.add_argument("--compression", default="none", choices=["none", "gzip", "snappy"])
    ap.add_argument("--new-brokers",
                    help="the copy on another cluster (default: beside the topic, on --brokers)")
    a = ap.parse_args()
    new_brokers = a.new_brokers or a.brokers

    topic = f"rate-{int(time.time())}"
    def load(brokers, *topics):
        code, out, err, _ = run([a.load, brokers, str(a.partitions), str(a.records),
                                 str(a.value_bytes), a.compression, *topics])
        return code, out, err

    if new_brokers == a.brokers:
        loads = [load(a.brokers, topic, f"copy.{topic}")]
    else:
        # Two clusters: the same records written to each, from the same first time.
        os.environ["LOAD_BASE_MS"] = str(int(time.time() * 1000) - 3_600_000)
        loads = [load(a.brokers, topic), load(new_brokers, f"copy.{topic}")]
    for code, out, err in loads:
        if code != 0:
            sys.exit(f"load failed: {err}")
    loaded = json.loads(loads[0][1].strip().splitlines()[-1])
    print(json.dumps({"loaded": loaded, "topic": topic, "partitions": a.partitions,
                      "compression": a.compression,
                      "clusters": 1 if new_brokers == a.brokers else 2}), flush=True)

    work = tempfile.mkdtemp(prefix="shapeshift-transition-rate-")
    configs = [
        ("sample 300,000, range 1,000", "{ records: 300000, range: 1000 }"),
        ("all, range 1,000", "{ records: all, range: 1000 }"),
        ("all, range 10,000", "{ records: all, range: 10000 }"),
    ]
    finished_spec = None
    for name, sample in configs:
        spec = os.path.join(work, f"{len(os.listdir(work))}.yaml")
        with open(spec, "w") as f:
            f.write(
                f"transition:\n  old: {{ brokers: [{a.brokers}] }}\n"
                f"  new: {{ brokers: [{new_brokers}], prefix: copy. }}\n"
                f"  topics: [{topic}]\n  sample: {sample}\n  fence_wait: 0s\n"
            )
        code, out, err, took, mib = peak_mib(
            [a.bin, "transition", "check", "--spec", spec, "--summary-json"]
        )
        if code != 0:
            sys.exit(f"{name}: exit {code}: {out}{err}")
        t = json.loads(out)["transition"]
        journal = os.path.getsize(spec[:-5] + ".journal")
        compared = t["equal_records"]
        print(json.dumps({
            "run": name,
            "state": t["state"],
            "compared": compared,
            "ranges": t["ranges"],
            "seconds": round(took, 2),
            "records_per_second": round(compared / took),
            "peak_mib": round(mib, 1),
            "journal_kib": round(journal / 1024),
        }), flush=True)
        finished_spec = spec
    code, out, err, took, mib = peak_mib(
        [a.bin, "transition", "check", "--spec", finished_spec, "--summary-json"]
    )
    if code != 0:
        # The journals stay, to see why.
        sys.exit(f"a finished journal, asked again: exit {code}: {out}{err} (kept in {work})")
    print(json.dumps({"run": "a finished journal, asked again", "seconds": round(took, 3),
                      "peak_mib": round(mib, 1)}), flush=True)
    shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()
