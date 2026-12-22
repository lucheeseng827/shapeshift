#!/usr/bin/env python3
"""Check a console connector's log, read by `source.log` as a change feed, end to end.

A console (`shapeshift serve`) is started with an ingest listener, and a connector made with
`log: true`. Changes to `orders` (inserts, updates, deletes, one key changed many times) are
posted to it in rounds. Between them the console is killed (SIGKILL) and started again: once
after a seal, and once with posts acknowledged but not yet sealed (the spool must survive). After
each round, bounded runs of `shapeshift shape` (orders.yaml, `--max-records`) read the log until
one reads nothing new, and the Iceberg table, read by DuckDB's Iceberg reader, must be the
changes' end state row for row. The log is pruned behind the table (`retain: 0s` here), and its
segments must number on across the restarts. Before one restart the spool is torn by hand (a
post cut off mid-line, as a power loss leaves it): the console must cut it back, so the next
post does not run on from it into a line no segment may hold.

Usage (from the workspace root, after `cargo build -p shapeshift-cli --features serve,log`):

    .venv/bin/python examples/changes/log/verify_connector.py --bin target/debug/shapeshift

With `--store` the connector's log is in an object store (a `file://` URL), shared with the
reader, and the same rounds run against it (a build with `--features serve,log,object_store`).
"""

import argparse
import atexit
import json
import os
import random
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request

import duckdb

HERE = os.path.dirname(os.path.abspath(__file__))


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


# Each console's output, across its restarts: its tail is printed if a check fails.
CONSOLE_LOG = None


class Console:
    def __init__(self, binary, data_dir, extra=()):
        self.binary, self.data_dir, self.extra = binary, data_dir, list(extra)
        self.port, self.ingest = free_port(), free_port()
        self.proc = None

    def start(self):
        with open(CONSOLE_LOG, "ab") as out:
            self.proc = subprocess.Popen(
                [self.binary, "serve", "--addr", f"127.0.0.1:{self.port}",
                 "--ingest-addr", f"127.0.0.1:{self.ingest}", "--data-dir", self.data_dir,
                 *self.extra],
                stdout=out, stderr=subprocess.STDOUT,
            )
        for _ in range(200):
            try:
                self.api("GET", "/api/health")
                return
            except OSError:
                time.sleep(0.05)
        sys.exit("the console did not start")

    def kill(self):
        self.proc.send_signal(signal.SIGKILL)
        self.proc.wait()

    def api(self, method, path, body=None):
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}", method=method,
            data=None if body is None else json.dumps(body).encode(),
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=10) as r:
            return json.loads(r.read())

    def post(self, token, records):
        body = "".join(json.dumps(r) + "\n" for r in records).encode()
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.ingest}/v1/ingest/orders", method="POST", data=body,
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/x-ndjson"},
        )
        with urllib.request.urlopen(req, timeout=10) as r:
            if r.status != 202:
                sys.exit(f"a post was answered {r.status}")


def drain(binary, spec, bound):
    news = []
    for _ in range(500):
        p = subprocess.run(
            [binary, "shape", "--spec", spec, "--max-records", str(bound), "--summary-json"],
            capture_output=True, text=True,
        )
        if p.returncode != 0:
            sys.exit(f"a run failed:\n{p.stdout}{p.stderr}")
        n = json.loads(p.stdout)["source"]["new"]
        news.append(n)
        if n == 0:
            return news
    sys.exit(f"MISMATCH: the runs never ran dry: {news}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default="target/debug/shapeshift")
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--store", action="store_true",
                    help="keep the log in an object store (file://), shared with the reader: "
                         "needs a build with --features object_store")
    a = ap.parse_args()
    binary = os.path.abspath(a.bin)
    rng = random.Random(a.seed)
    root = tempfile.mkdtemp(prefix="ss-log-verify-")
    atexit.register(lambda: shutil.rmtree(root, ignore_errors=True))
    global CONSOLE_LOG
    CONSOLE_LOG = os.path.join(root, "console.log")
    store = os.path.join(root, "store")
    # A log in a store is kept only under a prefix the console is started with.
    extra = ["--log-urls", f"file://{store}"] if a.store else []
    console = Console(binary, os.path.join(root, "console"), extra)
    console.start()
    atexit.register(lambda: console.proc.poll() is None and console.kill())
    body = {"name": "orders", "log": True, "flush_seconds": 3600}
    if a.store:
        # The log under a prefix of a store the reader reaches by URL, not the console's own
        # directory; the spool stays on the console's disk.
        log_dir = os.path.join(store, "orders")
        os.makedirs(store)
        body["log_url"] = f"file://{log_dir}"
    made = console.api("POST", "/api/connector/save", body)
    token = made["token"]
    log_path = made["connector"]["log"]["path"]
    if not a.store:
        log_dir = log_path
    spool = os.path.join(root, "console", "spool", "orders", "spool.jsonl")
    table = os.path.join(root, "orders")
    spec = os.path.join(root, "orders.yaml")
    with open(os.path.join(HERE, "orders.yaml")) as f:
        text = f.read()
    text = text.replace("path: LOG", f"path: {log_path}").replace("retain: 1h", "retain: 0s")
    with open(spec, "w") as f:
        f.write(text.replace("path: PATH", f"path: {table}"))
    duck = duckdb.connect()
    duck.sql("INSTALL iceberg; LOAD iceberg;")
    print(f"duckdb {duckdb.__version__}, log at {log_path}")

    want, seq = {}, 0

    def change(op, id_, row):
        nonlocal seq
        seq += 1
        return {"seq": seq, "op": op, "row": row}

    def round_of_changes(n):
        out = []
        for _ in range(n):
            id_ = rng.randrange(1, 300)
            if id_ in want and rng.random() < 0.25:
                out.append(change("d", id_, {"id": id_, **want.pop(id_)}))
            else:
                row = {"status": rng.choice(["new", "packed", "shipped"]), "amount": rng.randrange(1000)}
                out.append(change("u" if id_ in want else "c", id_, {"id": id_, **row}))
                want[id_] = row
        return out

    def flush():
        console.api("POST", "/api/connector/flush", {"name": "orders"})

    def check(what):
        news = drain(binary, spec, 97)
        got = duck.sql(
            f"select id, status, amount from iceberg_scan('{table}') order by id").fetchall()
        exp = sorted((k, v["status"], v["amount"]) for k, v in want.items())
        if got != exp:
            sys.exit(f"MISMATCH ({what}): {len(got)} rows, want {len(exp)}; "
                     f"missing {sorted(set(exp) - set(got))[:5]}, extra {sorted(set(got) - set(exp))[:5]}")
        print(f"    {what}: runs of {news}, {len(got)} rows, row for row")

    # Round 1: several posts, one seal.
    for _ in range(5):
        console.post(token, round_of_changes(40))
    flush()
    check("round 1")
    # Round 2: sealed, then the console killed and started again before the reader runs.
    for _ in range(4):
        console.post(token, round_of_changes(40))
    flush()
    console.kill()
    console.start()
    check("round 2, a kill after the seal")
    # Round 3: posts acknowledged and not sealed when the console is killed: the spool keeps
    # them, and the next seal numbers on from the log's end.
    for _ in range(4):
        console.post(token, round_of_changes(40))
    console.kill()
    # A post the console never acknowledged, cut off where the disk stopped: no newline.
    with open(spool, "a") as f:
        f.write('{"seq": 999999, "op": "c", "row": {"id": 1, "sta')
    console.start()
    console.post(token, round_of_changes(40))
    flush()
    check("round 3, a kill before the seal and a torn post")

    segments = sorted(
        tuple(int(x) for x in n[:-len(".jsonl")].split("-"))
        for n in os.listdir(log_dir) if n.endswith(".jsonl"))
    if segments[-1][1] != seq:
        sys.exit(f"MISMATCH: the log ends at {segments[-1][1]}, and {seq} changes were posted")
    if len(segments) != 1:
        sys.exit(f"MISMATCH: the table passed every segment, and {len(segments)} are left: {segments}")
    print(f"    the log ends at record {seq}; pruned to its newest segment {segments[0]}")
    print("all checks passed")


if __name__ == "__main__":
    try:
        main()
    except SystemExit as e:
        if e.code not in (0, None) and CONSOLE_LOG and os.path.exists(CONSOLE_LOG):
            with open(CONSOLE_LOG, errors="replace") as f:
                tail = f.readlines()[-40:]
            print("--- the console's output, last lines ---", file=sys.stderr)
            sys.stderr.writelines(tail)
        raise
