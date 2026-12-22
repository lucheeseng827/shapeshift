# Demo 5 — parallel multi-writer: scaling shapeshift across cores & hosts

**Goal:** run **many shapeshift instances at once** to write faster, and do it *correctly*.
This demo shows the patterns that scale (~linearly), the one atomic-commit pattern that lands
parallel output in a **single** table, and, measured, what happens when concurrent writers
race on one table instead: the commit guard refuses all but one of them, nothing is lost, and
the refused ones must run again.

## shapeshift's write model: share-nothing

Each `shape` run is a **self-contained writer**: it produces its own data Parquet, its own
Avro manifests, and its own snapshot commit, sharing *no* mutable state with any other run.
That is what makes horizontal scale-out trivial. A shapeshift append commits like a
server-less Hadoop catalog, with a guard on the commit:

```text
read metadata/version-hint.text  →  N           (and any later version past it)
create metadata/v{N+1}.metadata.json            ← only if no other writer created it: the commit
write metadata/version-hint.text = N+1          ← a hint, written after the commit
```

The commit is the creation of the next metadata file, and it succeeds **only if no other
writer created it first** (locally a hard link that refuses to replace, on S3, GCS and Azure a
conditional put). Of two writers that built on the same version, one commits; the other is
refused with exit status 75, nothing of it published and its files removed, and running it
again builds on the new version (see the README's "Concurrent writers — the commit guard").

So concurrent writers into one table are safe, but they do not scale: each version takes one
commit, and every writer that loses a round redoes its whole write. The rule:

> **Parallelise across disjoint commit targets.** Land parallel output in *one* table with a
> single commit (Pattern B), or commit independently and retry on 75 (Pattern C), which
> serialises the commits.

## Pattern A — parallel writers → shard tables → union at read *(recommended)*

Give each instance its own table; present them as one dataset at read time. Nothing is
shared, so there is nothing to race. [`scripts/parallel_write.sh`](./scripts/parallel_write.sh)
splits an input round-robin and launches one instance per shard:

```sh
INPUT=events.jsonl SHARDS=4 OUT=warehouse/events PARTITION_BY=region \
  ./scripts/parallel_write.sh
```

```text
writing events.jsonl across 4 parallel shapeshift instances → warehouse/events_shard0..3
parallel wall-clock: 0.37s   shard totals sum=120000   input rows=120000   OK — no rows lost
```

**Measured scaling** (120k–200k rows, 4-core box, local Iceberg output):

| writers | wall-clock | vs sequential |
|--------:|-----------:|--------------:|
| 1 (sequential, 4 shards) | 2.24s | 1.0× |
| 4 (parallel) | 0.61s | **~3.7×** |

Near-linear to core count — because the writers never touch each other's files. On a
cluster the same idea scales across **hosts**: each host writes shards to a shared bucket
prefix (`--features object_store`, `-o s3://lake/db/events_shardK`).

**Read the shards as one dataset** — register each in a catalog namespace and let the engine
union them, or a view:

```sql
-- DuckDB: one logical view over all shards
CREATE VIEW events AS
  SELECT * FROM iceberg_scan('s3://lake/db/events_shard0') UNION ALL
  SELECT * FROM iceberg_scan('s3://lake/db/events_shard1') UNION ALL
  SELECT * FROM iceberg_scan('s3://lake/db/events_shard2') UNION ALL
  SELECT * FROM iceberg_scan('s3://lake/db/events_shard3');
-- Trino/Spark: register each shard in the catalog and UNION ALL by name, or use a
-- table with per-writer partitions so the engine sees one table.
```

## Pattern B — parallel data production → one atomic catalog commit

When you want the output in a **single** governed table (not N shards), keep the *shaping*
parallel but do the *commit* once. This is how Spark and Flink write a lake: many tasks emit
data files concurrently, and one commit registers them all. N shapeshift instances shape N
Parquet files in parallel, then `shapeshift add-files` commits them into the table in one
snapshot:

```sh
split -n l/4 events.jsonl shard.                       # four inputs
mkdir -p parts
for f in shard.*; do                                   # shaped in parallel, by one spec
  shapeshift shape --spec events.yaml -i "$f" -o "parts/$f.parquet" --to parquet &
done; wait
shapeshift add-files warehouse/events parts/*.parquet  # one snapshot
```

`add-files` adds to a table that exists: here `warehouse/events`, made with the same spec
(`shapeshift shape --spec events.yaml -i first.jsonl -o warehouse/events --to iceberg`), so the
files shaped by it have the table's types and its required columns (the rules a file must
meet are in SPEC §7f).

Through a REST catalog, the files are URLs in the table's store, listed one per line:
`shapeshift add-files analytics.events --catalog "$CATALOG_URI" --from-list parts.txt` (a build
with `--features object_store`).

The expensive step (shaping bytes) is parallel; the commit is a fast metadata operation.
`add-files` copies **no data**: it checks each file against the table, describes it from its
footer, and registers it in place, writing the table's name mapping so files with no field ids
are read by their columns' names (SPEC §7f). A file the table could not read refuses the commit,
every problem named, and nothing lands. [`scripts/commit_parallel_add_files.py`](./scripts/commit_parallel_add_files.py)
does the same with PyIceberg's `add_files`, for a catalog shapeshift does not reach.

## Pattern C — concurrent commits into one table (optimistic concurrency)

If writers must commit **independently and concurrently** to the same table (e.g. long-lived
per-source jobs), have each **retry on conflict**. Each round, exactly one commit wins, and the
losers retry against the new version; no data is lost. With PyIceberg through a catalog:

```python
from pyiceberg.exceptions import CommitFailedException
for attempt in range(10):
    try:
        tbl.refresh()
        tbl.add_files(file_paths=my_parquet_files)   # atomic CAS commit
        break
    except CommitFailedException:
        continue      # another writer committed first; refresh + retry
```

shapeshift's own append gives the same guarantee, on a table directory or a bucket prefix as
through a catalog: a writer that lost a round exits 75 with nothing of it published, so a
retry loop around it is safe. `--run-id` makes a retry that follows a commit whose answer was
lost report that commit instead of appending twice:

```sh
until shapeshift shape -i part.jsonl -o warehouse/events --to iceberg --append --run-id "$RUN"; do
  [ $? -eq 75 ] || exit 1     # anything but a conflict is a real failure
done
```

Through a REST catalog (`--catalog`), shapeshift rebuilds a refused append onto the new head
itself, up to 16 times, before it exits 75 (see the [README](../../README.md)).

## Concurrent `--append` to one table dir — refused, not lost

To see the guard, point several concurrent `--append` runs at the **same** table dir. The
script's `--race` mode does exactly this on purpose:

```sh
./scripts/parallel_write.sh --race INPUT=events.jsonl SHARDS=4
```

```text
RACE MODE: seed + 3 concurrent --append into a single table './warehouse/events'
appenders: 1 committed, 2 refused by the commit guard (exit 75), 0 failed
after the race:   input rows=120000   table total-records=60000
after re-running the 2 refused: input rows=120000   table total-records=120000
```

**What happened** (the same in each of three runs, 120,000 rows over 4 shards): the script
writes shard 0 synchronously as the **seed** (a fresh table, version 1), then races the
remaining three writers as concurrent `--append`s. All three built on version 1, and each
tried to create `v2.metadata.json`. One did, and committed its 30,000 rows. The other two
were refused:

```text
Error: commit conflict: another writer committed version 2 of the table while this one ran;
nothing of this write was published, and its files were removed. Run it again
```

So after the race the table holds the seed and the one winner (60,000 rows), and nothing else
is on disk: the two refused writers removed their Parquet (the data directory holds two
files, the seed's and the winner's). The script then runs the two refused shards again, one
after the other; each builds on the version before it and commits, and the table holds all
120,000 rows in four data files, every row once.

Nothing was lost, but two of the three appenders shaped their shard twice. With N writers
racing, each round commits one of them, so the work grows with N: for throughput, use
Pattern A or B.

```text
same dir:  seed  ──▶ v1                 shard / one commit:
           appender1 ─┐ all build on v1    each writer → disjoint target,
           appender2 ─┤ one creates v2     or one commit of every file →
           appender3 ─┘ the others exit 75 every row lands once, the first time
                        and run again
```

## Which pattern to use

| You want… | Use | Safe? | Scaling |
|---|---|---|---|
| Max write throughput, union at read | **A** — shard tables | ✅ share-nothing | ~linear to cores/hosts |
| One governed table, batch load | **B** — parallel shape + one `add-files` | ✅ single commit | parallel shaping |
| Independent concurrent committers, one table | **C** — commit guard + retry on 75 | ✅ optimistic concurrency | serialised commits |
| (anything) concurrent `--append`, same dir, no retry | — | ⚠️ nothing lost; the refused writers' rows land only when they run again | serialised, work repeated |

**Rule of thumb:** parallelise the *shaping* freely; commit once, or let the commit guard
serialise the commits and retry on 75. shapeshift makes shaping embarrassingly parallel.

---

Back to the [index](./README.md) · why a multi-writer catalog is out of scope:
[ROADMAP](../../ROADMAP.md).
