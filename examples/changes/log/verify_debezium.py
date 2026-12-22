#!/usr/bin/env python3
"""Check Debezium Server posting a Postgres table's changes to a console connector, end to end.

Debezium Server reads a Postgres table (its snapshot, then its changes by logical decoding), and
its HTTP sink posts each change, signed with the connector's signing secret (Standard Webhooks,
`authentication.type=standard-webhooks`: debezium.properties), to a console connector made with
`log: true`. `shapeshift shape` reads the connector's log with `source.log` and
`changes: {preset: debezium-postgres}` (debezium.yaml). Between two rounds of inserts, updates
and deletes, Debezium Server is killed (SIGKILL) and started again: it goes on from its offsets,
sending again what it had not recorded as sent. After each round the Iceberg table, read by
DuckDB's Iceberg reader, must be the Postgres table's rows, row for row, and every post must
have been taken signed (none refused).

Needs a Debezium Server distribution (3.x, with its HTTP sink: `debezium-server-dist` from Maven
Central, unpacked), Java 21 or later, `psql`, DuckDB's Python package, and a Postgres with
`wal_level=logical` that a superuser may reach from here. Usage (from the workspace root, after
`cargo build -p shapeshift-cli --features serve,log`):

    python examples/changes/log/verify_debezium.py --bin target/debug/shapeshift \\
        --debezium ~/debezium-server --pg postgres://postgres@127.0.0.1:5432/postgres

`--pg` may carry `sslmode` and `sslrootcert` (`?sslmode=verify-full&sslrootcert=ca.pem`), read
as psql reads them; Debezium Server is given the same (`database.sslmode`, and the root
certificate as an absolute path), and `sslmode=prefer` where the URL names none. Any other
parameter is refused.

It makes a table, a replication slot and a publication of its own (named with its process id),
and drops them, and its working directory, at the end.
"""

import argparse
import atexit
import glob
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request

import duckdb

HERE = os.path.dirname(os.path.abspath(__file__))
LOGS = []  # (what, path): their tails are printed if a check fails


def props_escaped(v):
    r"""`v` as a .properties value reads it back: `\`, `:`, `=`, `#`, `!` and line breaks
    escaped, and whitespace it begins with kept."""
    v = re.sub(r"([\\:=#!])", r"\\\1", v).replace("\n", "\\n").replace("\r", "\\r")
    return "\\" + v if v[:1] in (" ", "\t") else v


def expr_escaped(v):
    r"""`v`, already a .properties value, as Debezium Server's configuration reads it back: it
    reads `${…}` as an expression unless its `$` is escaped, `\$` in the file."""
    return v.replace("$", "\\\\$")


def escaped(v):
    """`v` as Debezium Server reads it back from its application.properties."""
    return expr_escaped(props_escaped(v))


assert escaped("a$b\\ c") == "a\\\\$b\\\\ c", escaped("a$b\\ c")
assert escaped(" ${X}") == "\\ \\\\${X}", escaped(" ${X}")


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def pg_target(url):
    """The URL without its password, and an environment with it (PGPASSWORD): not on a command
    line, where `ps` shows it."""
    u = urllib.parse.urlparse(url)
    env = dict(os.environ)
    if u.password is not None:
        env["PGPASSWORD"] = urllib.parse.unquote(u.password)
        host = u.hostname + (f":{u.port}" if u.port else "")
        user = urllib.parse.unquote(u.username or "")
        u = u._replace(netloc=f"{urllib.parse.quote(user)}@{host}" if user else host)
    return urllib.parse.urlunparse(u), env


def psql(pg, sql, check=True):
    url, env = pg_target(pg)
    p = subprocess.run(["psql", url, "-v", "ON_ERROR_STOP=1", "-tAc", sql],
                       capture_output=True, text=True, env=env)
    if check and p.returncode != 0:
        sys.exit(f"psql: {p.stderr.strip()}")
    return p.stdout.strip()


class Console:
    def __init__(self, binary, data_dir, log):
        self.binary, self.data_dir, self.log = binary, data_dir, log
        self.port, self.ingest = free_port(), free_port()
        self.proc = None

    def start(self):
        with open(self.log, "ab") as out:
            self.proc = subprocess.Popen(
                [self.binary, "serve", "--addr", f"127.0.0.1:{self.port}",
                 "--ingest-addr", f"127.0.0.1:{self.ingest}", "--data-dir", self.data_dir],
                stdout=out, stderr=subprocess.STDOUT)
        for _ in range(200):
            try:
                self.api("GET", "/api/health")
                return
            except OSError:
                time.sleep(0.05)
        sys.exit("the console did not start")

    def api(self, method, path, body=None):
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}", method=method,
            data=None if body is None else json.dumps(body).encode(),
            headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=10) as r:
            return json.loads(r.read())

    def connector(self, name):
        return next(c for c in self.api("GET", "/api/connectors")["connectors"]
                    if c["name"] == name)


class Debezium:
    def __init__(self, dist, work, log):
        runner = glob.glob(os.path.join(dist, "debezium-server-*runner.jar"))
        if not runner:
            sys.exit(f"no Debezium Server at {dist} (its *-runner.jar)")
        self.cp = os.pathsep.join(
            [runner[0], os.path.join(dist, "config", "lib"), os.path.join(dist, "lib", "*")])
        self.work, self.log, self.proc = work, log, None

    def start(self):
        # Run where its `config/application.properties` is. The Kubernetes client it carries
        # refuses to start on a NO_PROXY with wildcard entries (`*.example.com`): left out.
        env = dict(os.environ)
        for k in ("NO_PROXY", "no_proxy"):
            if k in env:
                env[k] = ",".join(e for e in env[k].split(",") if not e.strip().startswith("*"))
        with open(self.log, "ab") as out:
            self.proc = subprocess.Popen(
                ["java", "-cp", self.cp, "io.debezium.server.Main"], cwd=self.work, env=env,
                stdout=out, stderr=subprocess.STDOUT)

    def kill(self):
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGKILL)
            self.proc.wait()


def drain(binary, spec):
    news = []
    for _ in range(200):
        p = subprocess.run([binary, "shape", "--spec", spec, "--max-records", "50",
                            "--summary-json"], capture_output=True, text=True)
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
    ap.add_argument("--debezium", required=True, help="an unpacked Debezium Server distribution")
    ap.add_argument("--pg", required=True, help="postgres://user[:password]@host:port/db")
    ap.add_argument("--wait", type=float, default=180, help="seconds a round may take to arrive")
    a = ap.parse_args()
    binary = os.path.abspath(a.bin)
    pg = urllib.parse.urlparse(a.pg)
    # TLS as the URL asks for it, checked before anything is made: sslmode and sslrootcert are
    # carried over to Debezium Server, sslmode `prefer` (psql's own default) where the URL names
    # none, so it never connects more weakly than the check's own psql; any other parameter is
    # refused rather than dropped.
    tls_keys = {"sslmode": "debezium.source.database.sslmode",
                "sslrootcert": "debezium.source.database.sslrootcert"}
    tls = {"sslmode": "prefer"}
    # Decoded as libpq decodes them: by percent only (a `+` is a `+`), the last of a name's
    # values the one taken.
    for pair in filter(None, pg.query.split("&")):
        k, _, v = pair.partition("=")
        k, v = urllib.parse.unquote(k), urllib.parse.unquote(v)
        if k not in tls_keys:
            sys.exit(f"--pg: `{k}` is not passed to Debezium Server by this check "
                     f"(it takes {', '.join(tls_keys)})")
        tls[k] = v
    # Debezium Server runs in a directory of its own: a root certificate named from here is
    # given to it as an absolute path (`system`, libpq's word for the system's store, as it is).
    if tls.get("sslrootcert") not in (None, "", "system"):
        tls["sslrootcert"] = os.path.abspath(tls["sslrootcert"])
    # The template, read before anything is made: TLS is set from `--pg` alone, and a template
    # that set it too would give Debezium Server two values.
    with open(os.path.join(HERE, "debezium.properties")) as f:
        props = f.read()
    for key in tls_keys.values():
        if re.search(rf"^\s*{re.escape(key)}\s*[=:]", props, re.M):
            sys.exit(f"debezium.properties sets {key}, which this check sets from --pg")
    if psql(a.pg, "show wal_level") != "logical":
        sys.exit("Postgres needs wal_level=logical for Debezium Server to read its changes")
    root = tempfile.mkdtemp(prefix="ss-dbz-verify-")
    atexit.register(lambda: shutil.rmtree(root, ignore_errors=True))
    tag = f"dbz_{os.getpid()}"
    table, slot, publication = f"{tag}_orders", tag, tag
    work = os.path.join(root, "debezium")
    dbz_log = os.path.join(root, "debezium.log")
    # The distribution looked at before anything is made.
    dbz = Debezium(os.path.abspath(a.debezium), work, dbz_log)
    console = None

    def cleanup():
        # Whatever was made by the time it stopped.
        dbz.kill()
        if console and console.proc and console.proc.poll() is None:
            console.proc.send_signal(signal.SIGKILL)
        # The slot's walsender may outlive Debezium Server a moment: ended, then the slot
        # dropped, so that it pins no WAL.
        for _ in range(20):
            psql(a.pg, f"SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots "
                       f"WHERE slot_name = '{slot}' AND active_pid IS NOT NULL", check=False)
            psql(a.pg, f"SELECT pg_drop_replication_slot('{slot}') FROM pg_replication_slots "
                       f"WHERE slot_name = '{slot}' AND NOT active", check=False)
            if psql(a.pg, f"SELECT count(*) FROM pg_replication_slots "
                          f"WHERE slot_name = '{slot}'", check=False) in ("0", ""):
                break
            time.sleep(0.5)
        else:
            print(f"the replication slot {slot} could not be dropped: drop it by hand",
                  file=sys.stderr)
        psql(a.pg, f"DROP PUBLICATION IF EXISTS {publication}", check=False)
        psql(a.pg, f"DROP TABLE IF EXISTS {table}", check=False)
    atexit.register(cleanup)

    # The table, its first rows (Debezium Server's snapshot reads them), dropped at the end
    # with the slot and publication Debezium Server made.
    psql(a.pg, f"CREATE TABLE {table} (id bigint PRIMARY KEY, status text NOT NULL, "
               f"amount bigint NOT NULL); "
               f"INSERT INTO {table} SELECT n, 'new', n * 10 FROM generate_series(1, 40) n")

    console_log = os.path.join(root, "console.log")
    LOGS.extend([("the console", console_log), ("Debezium Server", dbz_log)])
    console = Console(binary, os.path.join(root, "console"), console_log)
    console.start()
    made = console.api("POST", "/api/connector/save",
                       {"name": "pg", "log": True, "flush_seconds": 3600})
    log_path = made["connector"]["log"]["path"]
    secret = console.api("POST", "/api/connector/webhook", {"name": "pg"})["webhook_secret"]

    os.makedirs(os.path.join(work, "config"))
    fill = {
        "INGEST_URL": f"http://127.0.0.1:{console.ingest}/v1/ingest/pg",
        "WEBHOOK_SECRET": secret, "OFFSETS_FILE": os.path.join(work, "offsets.dat"),
        "PG_HOST": pg.hostname or "127.0.0.1", "PG_PORT": str(pg.port or 5432),
        "PG_USER": urllib.parse.unquote(pg.username or "postgres"),
        "PG_PASSWORD": urllib.parse.unquote(pg.password or ""),
        "PG_DB": pg.path.lstrip("/"), "PG_TABLE": table, "PG_SLOT": slot,
        "PG_PUBLICATION": publication, "HEALTH_PORT": str(free_port()),
    }
    # In one pass, so that no value is read again for a word to fill in.
    props = re.sub(r"\b(" + "|".join(sorted(fill, key=len, reverse=True)) + r")\b",
                   lambda m: escaped(fill[m.group(1)]), props)
    for k, v in tls.items():
        props += f"\n{tls_keys[k]}={escaped(v)}\n"
    with open(os.path.join(work, "config", "application.properties"), "w") as f:
        f.write(props)

    spec = os.path.join(root, "orders.yaml")
    out = os.path.join(root, "orders")
    with open(os.path.join(HERE, "debezium.yaml")) as f:
        text = f.read()
    with open(spec, "w") as f:
        f.write(text.replace("path: LOG", f"path: {log_path}").replace("path: PATH", f"path: {out}"))
    duck = duckdb.connect()
    duck.sql("INSTALL iceberg; LOAD iceberg;")

    def check(what):
        # Until the table is the database's rows (what Debezium Server has yet to post, it posts).
        want = sorted(tuple(int(x) if i != 1 else x for i, x in enumerate(r.split("|")))
                      for r in psql(a.pg, f"SELECT id, status, amount FROM {table}").splitlines())
        deadline = time.time() + a.wait
        while True:
            console.api("POST", "/api/connector/flush", {"name": "pg"})
            news = drain(binary, spec)
            got = sorted(duck.sql(f"select id, status, amount from iceberg_scan('{out}')")
                         .fetchall()) if os.path.isdir(os.path.join(out, "metadata")) else []
            if got == want:
                break
            if time.time() > deadline:
                sys.exit(f"MISMATCH ({what}): {len(got)} rows, want {len(want)}; "
                         f"missing {sorted(set(want) - set(got))[:5]}, "
                         f"extra {sorted(set(got) - set(want))[:5]}")
            time.sleep(2)
        stats = console.connector("pg")["stats"]
        if stats["refused"]:
            sys.exit(f"MISMATCH ({what}): {stats['refused']} post(s) refused: {stats}")
        print(f"    {what}: {len(got)} rows, row for row; posts {stats['posts']}, records "
              f"{stats['records']}, retries taken once {stats['duplicates']}, refused 0")

    dbz.start()
    check("the snapshot")
    # Round 1: inserts, updates (one row many times), deletes.
    psql(a.pg, f"INSERT INTO {table} SELECT n, 'new', n FROM generate_series(41, 60) n; "
               f"UPDATE {table} SET status = 'packed', amount = amount + 1 WHERE id % 3 = 0; "
               f"DELETE FROM {table} WHERE id % 7 = 0")
    for i in range(10):
        psql(a.pg, f"UPDATE {table} SET amount = {i} WHERE id = 1")
    check("round 1")
    # Round 2: Debezium Server killed and started again, changes made while it was down.
    dbz.kill()
    psql(a.pg, f"UPDATE {table} SET status = 'shipped' WHERE id % 5 = 0; "
               f"DELETE FROM {table} WHERE id BETWEEN 50 AND 55; "
               f"INSERT INTO {table} VALUES (1000, 'late', 1)")
    dbz.start()
    psql(a.pg, f"UPDATE {table} SET amount = amount * 2 WHERE id > 30")
    check("round 2, Debezium Server killed and started again")
    print("all checks passed")


def print_tails():
    for what, path in LOGS:
        if os.path.exists(path):
            with open(path, errors="replace") as f:
                tail = f.readlines()[-30:]
            print(f"--- {what}'s output, last lines ---", file=sys.stderr)
            sys.stderr.writelines(tail)


if __name__ == "__main__":
    try:
        main()
    except SystemExit as e:
        if e.code not in (0, None):
            print_tails()
        raise
    except Exception:
        print_tails()
        raise
