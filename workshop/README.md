# The shapeshift workshop

Hands-on, self-paced, free. Six tracks take you from one JSON file to tables fed by databases,
APIs and change streams, and to running all of it, by hand and as a platform. Every feature of the `shapeshift` command line
and the dataset spec is taught somewhere: [COVERAGE.md](COVERAGE.md) says where.

| Track | You learn | Time |
|---|---|---|
| [01 Beginner](01-beginner/README.md) | a file to Parquet and to an Iceberg table; specs; CSV, TSV, XML; the console | half a day |
| [02 Developer](02-developer/README.md) | shaping: paths, transforms, drift, filters, partitions, upserts, S3, a REST catalog, pulled sources (HTTP, SOAP, MySQL, Postgres) | one day |
| [03 Streams](03-streams/README.md) | change feeds (Debezium from Postgres and MySQL through Kafka), `sync`, changelogs, incremental pulls, pushed records, the Kafka source, `lag`, `transition` | one day |
| [04 Operator](04-operator/README.md) | compaction, expiry, relocation, metrics and dashboards, alerts, quality rules, the console's source policy, the MCP server, the library | half a day to a day |
| [05 Switching](05-switching/README.md) | the same jobs done with Debezium and Kafka Connect, Spark, Flink and MirrorMaker 2, and with shapeshift, measured on your machine by `compare.sh`; where each is the better choice; a switch with `check`, a cut-over and a way back | one day |
| [06 Platform](06-platform/README.md) | streams in git: one repository each, run by Argo CD, made from a Backstage form; a change planned on its pull request and a breaking one refused; two failures debugged; upkeep, upgrades of Debezium and Kafka, a move to a new Kafka cluster and a new bucket, a stream retired | one day |

All six tracks are ready.

## What you need

- A container engine: Docker (Desktop or Engine) or Podman, with compose.
- Bash: Linux and macOS have it; on Windows, Git Bash or WSL.
- About 4 GB of memory free for tracks 01, 02 and 04; about 6 GB for tracks 03 and 05, which run Kafka (track 05 also runs Spark, Flink and a second Connect worker, one at a time).
- Track 06 runs a Kubernetes cluster (k3s) in a privileged container: Docker, or Podman as root
  (rootless Podman cannot run it), and about 8 GB free, 10 GB at its last module.
- Network the first time only, to pull images and build the lab shell. After that the kit runs
  offline.

## How it works

Everything runs in the **lab kit** ([kit/compose.yaml](kit/compose.yaml)): a **lab shell** with
shapeshift (built from this repository with every feature), DuckDB to read tables back, psql,
the mysql client, kcat (a Kafka client), curl and jq; and, per track, an S3 stand-in, a REST
catalog (Apache Polaris), a stub shop API, Postgres, MySQL, Kafka, Kafka Connect with Debezium,
and more. You type commands in the lab shell, and your files appear in `workshop/work` on your
machine.

```bash
./workshop/preflight.sh          # can this machine run it?
./workshop/kit/up.sh             # start the lab shell (add profiles, e.g. `s3 db`, for later tracks)
./workshop/kit/shell.sh          # a shell in the lab, in /lab
./workshop/01-beginner/verify.sh # check your checkpoints
./workshop/reset.sh              # empty workshop/work and start over
./workshop/kit/down.sh           # stop the kit
```

Running Linux or macOS, with your own shapeshift (built with the features above), Python 3 and
DuckDB's Python package (`pip install duckdb==2.0.0`)? For **track 01**, `LAB_LOCAL=1` runs every
command and check on your machine instead, in `workshop/work`; put [kit/duck](kit/duck) on your
`PATH`. The later tracks need the kit's services (S3, the catalog, the shop API, the databases),
which they reach by their names on the kit's network, so they run in the lab shell.

Each module ends in a **checkpoint**; `verify.sh <module>` checks it and prints PASS or FAIL.
`verify.sh --run` empties `workshop/work` and runs every command block of the track's README,
exactly as written, then checks every checkpoint: how the workshop itself is tested.

## When it goes wrong

Each track ends with the errors you will meet, their exact text, and the fix. The kit's own:

| You see | Fix |
|---|---|
| `the lab shell is not running` | `./workshop/kit/up.sh` |
| a port is taken (`preflight.sh` warns) | stop what uses it, or edit the port in `kit/compose.yaml` |
| `/lab` became `C:/Program Files/Git/lab` (Git Bash) | the scripts set `MSYS_NO_PATHCONV=1`; set it yourself for your own commands |
| files in `workshop/work` belong to root (Linux) | `./workshop/reset.sh` deletes them from inside the lab |
