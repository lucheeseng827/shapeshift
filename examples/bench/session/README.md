# Memory, CPU and latency over a session

How much memory and CPU shapeshift takes, and how long a record takes to be readable, across
the three things a session does:

- **shape**: a file into an Iceberg table, appended and merged by key;
- **push ingest**: records posted to `serve --ingest-addr`, sealed into batches and committed;
- **sync**: a Postgres table seeded in chunks while its changes arrive through Kafka, step by
  step until the table is level with the feed.

Each shapeshift process runs under a shell that only waits for it and reads the kernel's
accounting when it ends (`times`): its CPU time and wall time over its whole life. Its memory is
sampled every 200 ms from `/proc`: the resident memory, and the peak (`VmHWM`, which the kernel
keeps, so a short spike between samples is still counted). The peak CPU is the highest rate
between two samples, an estimate.

A record's latency runs from its own start to the commit of the first snapshot that holds it.
[latency.py](./latency.py) reads the table as of each snapshot, oldest first. The start is when
the run began (`shape`), when the record's post was first sent (ingest, stamped into the record
as `sent_ms`), or when the change was made in Postgres (sync, its `updated_at`). Each result
gives the minimum, median, 90th and 99th percentile and maximum, and how many records never
showed. The baseline and what it shows are in [BENCHMARKS.md](../../../BENCHMARKS.md#memory-and-cpu-over-a-session-shape-push-ingest-sync).

```bash
examples/bench/session/run.sh                          # the baseline
PARTITIONS=6 examples/bench/session/run.sh              # the feed over six partitions
BROKERS=3 PARTITIONS=6 examples/bench/session/run.sh    # and over three Kafka nodes
SCENARIOS=sync CHUNK=10000 examples/bench/session/run.sh
ENGINE="podman --connection my-machine" examples/bench/session/run.sh
```

Run it from shapeshift's workspace root, with Docker or Podman. It starts a Postgres 16 and
`BROKERS` Apache Kafka 3.9.2 nodes (KRaft, each a broker and a controller) on a network of their
own, creates the feed topic with `PARTITIONS` partitions, and runs [profile.sh](./profile.sh) in
the workshop's lab image (shapeshift with `serve`, `postgres` and `kafka`, beside psql, kcat and
DuckDB), which it builds from this checkout when it is missing. Everything it started is removed
at the end (`KEEP=1` leaves it running).

| Parameter | Default | |
|---|---|---|
| `SCENARIOS` | `shape,ingest,sync` | which to run |
| `ROWS` | 1000000 | records shaped |
| `POSTS`, `POST_RECORDS` | 100, 5000 | posts to the ingest listener, and records in each |
| `FLUSH_BYTES`, `FLUSH_SECONDS` | 4194304, 5 | when the connector seals a batch |
| `POST_EVERY_MS` | 0 | a pause between posts (0: as fast as they are taken) |
| `SEED_ROWS` | 500000 | rows of the Postgres table |
| `CHANGES` | 50000 | updates made during the seed and fed through Kafka, keyed by id |
| `CHUNK` | 30000 | `sync.seed.chunk` |
| `FOLLOW_SECONDS` | 30 | once the table is level, changes keep coming for this long (0 skips it) |
| `CHANGE_RATE` | 200 | changes a second while following, to rows in order from id 1 |
| `SYNC_EVERY` | 5 | seconds from one following step's start to the next: the schedule |
| `PARTITIONS` | 1 | partitions of the feed topic |
| `BROKERS` | 1 | Kafka nodes; replication is the smaller of this and 3 |

Every result goes to `results/session.jsonl` as one line: the scenario, its parameters, the
version and the machine, and the peak and mean memory (MiB), the mean and peak CPU (100% is one
core), the CPU seconds and the wall time (for a sync session, the steps' own, summed; its
`params.elapsed_s` is the session by the clock, the feed and the work between steps included).
The network is 10.213.74.0/24 unless `SUBNET` (three octets) names another. Runs with
different parameters compare line by line:

```bash
jq -r '[.scenario, (.params | tostring), .peak_mib, .cpu_mean_pct, .wall_s, .latency.p50_ms, .latency.p99_ms] | @tsv' \
  examples/bench/session/results/session.jsonl
```

After the seed, `sync-follow` measures a table kept level. Changes arrive at `CHANGE_RATE` a
second for `FOLLOW_SECONDS`, and a step runs every `SYNC_EVERY` seconds. The phase ends at the
first level step that started after the last change, and it checks every change is in the table.
`WORK=/results/work` keeps the work directory (each step's summary, samples and accounting)
beside the results.

A sync session is several processes, one per step; `sync-session` sums their CPU time and wall
time and takes the highest peak, and `sync-step-first` is the first step alone (the first chunk
of the seed); the changes are made and fed once that step is done, so they arrive while the
seed is under way. Push ingest is one process from its start until every posted record is in
the table (`INGEST_WAIT` seconds at most); posts that met a full spool (HTTP 503) were sent
again, and the result counts them. Each of the two records whether it came out `complete`: every
record landed, or every seeded row and every change in the table.
