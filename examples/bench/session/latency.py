#!/usr/bin/env python3
"""latency.py TABLE KEY ORIGIN_MS [WHERE] [EXPECTED]: how long each record took to be readable.

For each snapshot of the Iceberg table at TABLE, oldest first, the rows matching WHERE are read
as of that snapshot. A key seen there for the first time became readable at that snapshot's
commit, so its latency is the commit time less ORIGIN_MS, an SQL expression giving the record's
own start in milliseconds since the epoch (when it was posted, or when the change was made).

Prints one JSON object: the records measured, the snapshots read, the minimum, median, 90th and
99th percentile, and maximum latency in milliseconds, and, given EXPECTED, how many never showed.

    latency.py tables/orders id "epoch_ms(updated_at)" "status = 'shipped'" 6000
"""
import json
import sys

import duckdb

if not 4 <= len(sys.argv) <= 6:
    sys.exit(__doc__)
table, key, origin = sys.argv[1:4]
where = sys.argv[4] if len(sys.argv) > 4 and sys.argv[4] else "true"
expected = int(sys.argv[5]) if len(sys.argv) > 5 else None

con = duckdb.connect()
con.sql("LOAD iceberg")
snapshots = con.sql(
    f"SELECT snapshot_id, epoch_ms(timestamp_ms) FROM iceberg_snapshots('{table}') ORDER BY timestamp_ms"
).fetchall()
con.sql("CREATE TABLE seen (k BIGINT PRIMARY KEY, latency_ms BIGINT)")
for snapshot, committed in snapshots:
    con.sql(f"""
        INSERT INTO seen
        SELECT k, {committed} - o FROM (
            SELECT {key} AS k, {origin} AS o
            FROM iceberg_scan('{table}', snapshot_from_id => {snapshot}) WHERE {where}
        ) s
        WHERE NOT EXISTS (SELECT 1 FROM seen WHERE seen.k = s.k)""")
n, lo, p50, p90, p99, hi = con.sql("""
    SELECT count(*), min(latency_ms), quantile_cont(latency_ms, 0.5), quantile_cont(latency_ms, 0.9),
           quantile_cont(latency_ms, 0.99), max(latency_ms) FROM seen""").fetchall()[0]
out = {"records": n, "snapshots": len(snapshots), "min_ms": lo,
       "p50_ms": None if p50 is None else round(p50), "p90_ms": None if p90 is None else round(p90),
       "p99_ms": None if p99 is None else round(p99), "max_ms": hi}
if expected is not None:
    out["missing"] = expected - n
print(json.dumps(out))
