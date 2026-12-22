#!/usr/bin/env python3
"""The in-container half of compare.sh (track 05). compare.sh runs on your machine and calls this
in the lab shell (and `measure` in another tool's container). Standard library only, but `table`
and `lag` need DuckDB, which the lab shell has.

    compare.py measure [--log FILE] -- <command...>   run it; print wall, CPU and peak memory as JSON
    compare.py table <module> <side> <SQL>            count and digest a query's rows; record them
    compare.py probe <module> <side> ...              lag probes against a table (compare.sh lag)
    compare.py record <module> <side> <kind> <json>   append a measurement (compare.sh does this)
    compare.py same <module> <side-a> <side-b>        exit 0 when both sides' tables hold the same rows
    compare.py card [<module>...]                     print the scorecard

Records are JSON lines in $LAB_HOME/compare/<module>.jsonl.
"""
import hashlib
import json
import os
import random
import resource
import statistics
import subprocess
import sys
import time

HOME = os.environ.get("LAB_HOME", "/lab")
DIR = os.path.join(HOME, "compare")
WORKSHOP = os.environ.get("WORKSHOP", "/workshop")
TRACK = os.path.join(WORKSHOP, "05-switching")


def die(msg):
    print(f"compare: {msg}", file=sys.stderr)
    sys.exit(2)


def records(module):
    path = os.path.join(DIR, f"{module}.jsonl")
    if not os.path.exists(path):
        return []
    with open(path) as f:
        return [json.loads(line) for line in f if line.strip()]


def append(module, rec):
    os.makedirs(DIR, exist_ok=True)
    rec.setdefault("module", str(module))
    rec.setdefault("at", time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))
    with open(os.path.join(DIR, f"{module}.jsonl"), "a") as f:
        f.write(json.dumps(rec, sort_keys=True) + "\n")


# --- measure: one bounded command ---------------------------------------------------------------

def measure(argv):
    log = None
    if argv[:1] == ["--log"]:
        log, argv = argv[1], argv[2:]
    if argv[:1] == ["--"]:
        argv = argv[1:]
    if not argv:
        die("measure: no command")
    t0 = time.monotonic()
    # The command's own output goes to stderr, so stdout carries only the JSON line.
    rc = subprocess.run(argv, stdout=sys.stderr).returncode
    wall = time.monotonic() - t0
    ru = resource.getrusage(resource.RUSAGE_CHILDREN)
    out = {
        "wall_s": round(wall, 3),
        "cpu_s": round(ru.ru_utime + ru.ru_stime, 3),
        # ru_maxrss: the largest resident set of any process of the command, in KiB on Linux.
        "peak_kb": ru.ru_maxrss,
        "peak_how": "rusage",
        "exit": rc,
    }
    line = json.dumps(out)
    if log:
        with open(log, "a") as f:
            f.write(line + "\n")
    else:
        print(line)
    sys.exit(rc)


# --- tables: count and digest, read back with DuckDB --------------------------------------------

def duck_connect():
    import duckdb  # the lab shell's

    con = duckdb.connect()
    for ext in ("iceberg", "httpfs"):
        con.sql(f"LOAD {ext}")
    cred = os.environ.get("SHAPESHIFT_CATALOG_CREDENTIAL", "")
    if ":" in cred:
        cid, secret = cred.split(":", 1)
        polaris = os.environ.get("POLARIS", "http://polaris:8181")
        con.sql(
            f"""CREATE SECRET kit_polaris (TYPE iceberg, CLIENT_ID '{cid}', CLIENT_SECRET '{secret}',
                OAUTH2_SERVER_URI '{polaris}/api/catalog/v1/oauth/tokens', OAUTH2_SCOPE 'PRINCIPAL_ROLE:ALL')"""
        )
        con.sql(f"ATTACH 'lake' AS lake (TYPE iceberg, SECRET kit_polaris, ENDPOINT '{polaris}/api/catalog')")
    return con


def digest_rows(sql):
    con = duck_connect()
    # Every column as text, so a digest never depends on how a client renders a type.
    rows = con.sql(f"SELECT COLUMNS(*)::VARCHAR FROM ({sql})").fetchall()
    # Each row as a JSON array: a value holding `|` or a newline cannot pass for two values, and
    # NULL stays apart from the empty string.
    lines = sorted(json.dumps(list(r), ensure_ascii=False, separators=(",", ":")) for r in rows)
    h = hashlib.sha256("\n".join(lines).encode()).hexdigest()
    return len(lines), h


def table(module, side, sql):
    n, h = digest_rows(sql)
    append(module, {"side": side, "kind": "table", "rows": n, "digest": h, "sql": sql})
    print(f"{side}: {n} rows, digest {h[:16]}")


def latest_table(module, side):
    t = [r for r in records(module) if r["side"] == side and r["kind"] == "table"]
    return t[-1] if t else None


def same(module, a, b):
    ta, tb = latest_table(module, a), latest_table(module, b)
    if not ta or not tb:
        die(f"module {module}: no table recorded for {a if not ta else b} (compare.sh table)")
    if (ta["rows"], ta["digest"]) == (tb["rows"], tb["digest"]):
        print(f"same rows: {ta['rows']} on both sides, digest {ta['digest'][:16]}")
        return 0
    print(f"DIFFERENT: {a} has {ta['rows']} rows ({ta['digest'][:16]}), {b} has {tb['rows']} ({tb['digest'][:16]})")
    return 1


# --- lag probes ---------------------------------------------------------------------------------

def probe(module, side, argv):
    opts = {"--probes": "3", "--spread": "3", "--timeout": "600"}
    i = 0
    while i < len(argv):
        opts[argv[i]] = argv[i + 1]
        i += 2
    cmd, seen = opts.get("--probe-cmd"), opts.get("--seen")
    if not cmd or not seen:
        die("probe: --probe-cmd and --seen are required")
    lags = []
    for n in range(int(opts["--probes"])):
        # A random wait first, so a probe lands anywhere in a side's interval, not always just
        # after the commit that showed the one before.
        time.sleep(random.uniform(0, float(opts["--spread"])))
        tag = f"{side}-{int(time.time() * 1000) % 10**9}-{n}"
        env = dict(os.environ, PROBE=tag)
        subprocess.run(["bash", "-c", cmd], env=env, check=True, stdout=subprocess.DEVNULL)
        t0 = time.monotonic()
        q = seen.replace("$PROBE", tag)
        err = ""
        while True:
            try:
                hit = duck_connect().sql(q).fetchall()[0][0]
            except Exception as e:  # a table not made yet reads as "not yet"
                hit, err = 0, str(e).splitlines()[0]
            if hit:
                break
            if time.monotonic() - t0 > float(opts["--timeout"]):
                die(f"probe {tag} not seen after {opts['--timeout']} s ({seen}){'; the last read failed: ' + err if err else ''}")
            time.sleep(0.5)
        lags.append(round(time.monotonic() - t0, 1))
        print(f"  probe {n + 1}: seen after {lags[-1]} s", file=sys.stderr)
    print(json.dumps({"lags_s": lags}))


# --- the scorecard ------------------------------------------------------------------------------

def human_bytes(n):
    for unit in ("B", "KiB", "MiB", "GiB"):
        if n < 1024 or unit == "GiB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024.0


def fmt_s(s):
    return f"{s:.1f} s" if s >= 1 else f"{s * 1000:.0f} ms"


TITLES = {
    "1": "The harness",
    "2": "From Debezium and Kafka Connect",
    "3": "From Spark (batch)",
    "4": "From Flink (streaming SQL)",
    "5": "Running it",
    "6": "Deciding",
}


def card(modules):
    if not modules:
        modules = sorted(f[:-6] for f in os.listdir(DIR) if f.endswith(".jsonl")) if os.path.isdir(DIR) else []
    if not modules:
        die("nothing measured yet (compare.sh run / lag / table)")
    machine = None
    for m in modules:
        recs = records(m)
        if not recs:
            print(f"\nModule {m}: nothing measured yet")
            continue
        sides = []
        for r in recs:
            if r["side"] not in sides:
                sides.append(r["side"])
        rows = []  # (label, cells per side)

        def row(label, fn):
            cells = [fn([r for r in recs if r["side"] == s]) for s in sides]
            if any(c for c in cells):
                rows.append((label, [c or "-" for c in cells]))

        labels = []
        for r in recs:
            if r["kind"] in ("run", "lag") and r.get("label", "") not in labels:
                labels.append(r.get("label", ""))
        for lab in labels:
            pre = f"[{lab}] " if lab else ""

            def last(rs, kind, lab=lab):
                x = [r for r in rs if r["kind"] == kind and r.get("label", "") == lab]
                return x[-1] if x else None

            row(pre + "wall time", lambda rs: (lambda r: r and fmt_s(r["wall_s"]))(last(rs, "run")))
            row(pre + "CPU time", lambda rs: (lambda r: r and fmt_s(r["cpu_s"]))(last(rs, "run")))
            row(pre + "peak memory", lambda rs: (lambda r: r and f"{human_bytes(r['peak_kb'] * 1024)} ({r['peak_how']})")(last(rs, "run")))
            row(pre + "lag (median / max)", lambda rs: (lambda r: r and r['lags_s'] and f"{statistics.median(r['lags_s']):.1f} / {max(r['lags_s']):.1f} s")(last(rs, "lag")))
            row(pre + "CPU over the window", lambda rs: (lambda r: r and f"{r['cpu_s']:.1f} s in {r['window_s']:.0f} s")(last(rs, "lag")))
            row(pre + "peak memory", lambda rs: (lambda r: r and f"{human_bytes(r['peak_kb'] * 1024)} ({r['peak_how']})")(last(rs, "lag")))

        def latest_any(rs):
            x = [r for r in rs if r["kind"] in ("run", "lag")]
            return x[-1] if x else None

        row("containers", lambda rs: (lambda r: r and f"{len(r['services'])}: {', '.join(r['services']) or '-'}")(latest_any(rs)))
        row("image bytes", lambda rs: (lambda r: r and human_bytes(sum(i['bytes'] for i in r['images'].values())))(latest_any(rs)))
        row("config lines written", lambda rs: (lambda r: r and r.get("config_lines") is not None and f"{r['config_lines']} in {len(r['config_files'])} file(s)")(latest_any(rs)))
        row("steps to the first row", lambda rs: (lambda r: r and r.get("steps") is not None and str(r["steps"]))(latest_any(rs)))
        row("table", lambda rs: (lambda t: t and f"{t['rows']} rows, {t['digest'][:12]}")((lambda x: x[-1] if x else None)([r for r in rs if r["kind"] == "table"])))

        print(f"\nModule {m} — {TITLES.get(m, '')}")
        w0 = max([len(r[0]) for r in rows] + [10])
        widths = [max([len(s)] + [len(r[1][i]) for r in rows]) for i, s in enumerate(sides)]
        print(("  " + " " * w0 + "  " + "  ".join(s.ljust(widths[i]) for i, s in enumerate(sides))).rstrip())
        for label, cells in rows:
            print(("  " + label.ljust(w0) + "  " + "  ".join(c.ljust(widths[i]) for i, c in enumerate(cells))).rstrip())
        tabs = [latest_table(m, s) for s in sides]
        tabs = [t for t in tabs if t]
        if len(tabs) >= 2:
            ok = len({(t["rows"], t["digest"]) for t in tabs}) == 1
            print("  tables: " + ("the same rows on every side" if ok else "DIFFERENT rows: see compare.sh table"))
        shared = sorted({s for r in recs for s in r.get("shared", [])})
        if shared:
            print(f"  shared by both sides (not counted above): {', '.join(shared)}")
        versions = {}
        for r in recs:
            for img, info in r.get("images", {}).items():
                versions[img] = info.get("versions") or img
        if versions:
            print("  versions: " + "; ".join(sorted(set(versions.values()))))
        for r in recs:
            if r.get("machine"):
                machine = r["machine"]
    if machine:
        print(f"\nmeasured on: {machine}")
    print("one machine, the kit's defaults, no tuning on either side: these numbers are this machine's, not a benchmark")


def main():
    if len(sys.argv) < 2:
        die(__doc__)
    sub, args = sys.argv[1], sys.argv[2:]
    if sub == "measure":
        measure(args)
    elif sub == "table" and len(args) == 3:
        table(*args)
    elif sub == "same" and len(args) == 3:
        sys.exit(same(*args))
    elif sub == "probe" and len(args) >= 2:
        probe(args[0], args[1], args[2:])
    elif sub == "record" and len(args) == 4:
        rec = json.loads(args[3])
        rec.update({"side": args[1], "kind": args[2]})
        append(args[0], rec)
    elif sub == "card":
        card(args)
    else:
        die(__doc__)


if __name__ == "__main__":
    main()
