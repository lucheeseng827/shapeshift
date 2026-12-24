# Changelog

All notable changes to `shapeshift` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

`shapeshift` is a streaming JSON/JSONL → Parquet/Iceberg shaper. Copyright © 2026
Nicholas Lu Chee Seng and the shapeshift contributors. Licensed under Apache-2.0.

## [Unreleased]

## [0.7.3] - 2026-12-24

One fix, to `sync verify`. Upgrade if you run it on a table whose source is written to meanwhile,
above all a MySQL one: 0.7.0 to 0.7.2 have the bug. No command, spec or table format changes.

### Fixed

- **`sync verify` no longer reports a row that keeps changing as different.** A row changed after each
  of its two reads of the source differed twice, and was a finding (exit 1), though the table was
  right: on a busy MySQL table settled by a duration (`--settle 2m`), dozens of them. On Postgres, a
  row deleted and made again at that moment could be `missing`. The keys still found are now read
  from the source once more (as those `missing` were), and one whose row has changed since the
  second read is counted as `moved`. Under `--no-keys`, a key only the table holds is not sent to
  the source this third time, and is reported as before. Reference: SPEC §5c.

## [0.7.2] - 2026-12-23

A security release: dependencies with published advisories, updated. Upgrade if shapeshift reads
Avro, Kafka or XML you do not control, or if you build it with a TLS source or `object_store`. No
command, spec or table format changes.

### Upgrading

- **Building from source needs Rust 1.89** (`rust-version` said 1.85). The locked dependencies of
  0.7.0 and 0.7.1 needed 1.89 already, so neither built on 1.85. The release binary and the image
  need no Rust.

### Security

- **`ruzstd` 0.9.1** (RUSTSEC-2026-0344): a zstd block of under 128 KB could expand to gigabytes
  and exhaust memory. It decodes zstd-compressed Avro files, in every build, and Kafka batches, in a
  build with `kafka`. shapeshift's own limit is on what a block has inflated to, so it did not
  prevent this.
- **`quick-xml` 0.41** (RUSTSEC-2026-0194 and 0195): a crafted XML start tag could take quadratic
  time, and namespace declarations unbounded memory.
- **`rustls` 0.23.47 and `rustls-webpki` 0.103.17** (RUSTSEC-2026-0285, 0346, 0348, 0349 and 0382),
  and **`webpki-root-certs` 1.0.12** (0383): TLS, in a build with a TLS source, the console's
  alerts or `object_store`.
- **`serde_json` 1.0.157** (RUSTSEC-2026-0649, 0650 and 0659). shapeshift does not use the features
  these are in.
- **`h2` 0.4.21** (RUSTSEC-2026-0258), **`tokio` 1.54.2** (0386), **`url` 2.5.9** (0592), and
  **`zstd` 0.13.6 with `zstd-safe` 7.4.2 and `zstd-sys` 2.2.0** (0391, 0398, 0403 and 0410).

`rustls-pemfile` (RUSTSEC-2025-0134) and `chrono` (RUSTSEC-2026-0543) are reported as unmaintained.
Neither has a known vulnerability or a newer version to move to.

## [0.7.1] - 2026-12-23

Fixes a change feed writing Debezium's placeholder over real values. Upgrade from 0.6.0 or 0.7.0 if
a `changes:` table follows Postgres.

### Upgrading

- **A change feed with a large Postgres value now stops on Debezium's placeholder.** When an
  update leaves a large (TOASTed) column unchanged, Debezium sends `__debezium_unavailable_value`
  in its place, and 0.6.0 and 0.7.0 wrote that text over the column's value, with exit 0. The run
  now fails, naming where, and commits nothing. A table an earlier version kept from such a feed
  may hold the placeholder: look for it (`WHERE col = '__debezium_unavailable_value'`), give the
  source table `ALTER TABLE … REPLICA IDENTITY FULL`, and rebuild the table (with `sync:`, a
  resync).

### Fixed

- **Debezium's placeholder is no longer written as data**, in a column, an array's elements or a
  nested value, as text or as bytes (base64 or hex). Reference: SPEC §5b.
- **`sync verify` settles on a Kafka feed.** It could not read the position as the table records
  it, so it never found the table caught up.
- **`sync verify` does not report a row deleted while it ran.** A key still missing from the table
  is read from the source once more; one deleted since is counted as `moved`. Reference: SPEC §5c.
- **The console reads a spec's CA certificate file once, when it is checked** (a regular file of at
  most 4 MiB), and the source reads a copy of it in the data dir's `.pinned/`: a file changed or
  replaced by a link after the check is not read. Reference: shapeshift-serve's README.

## [0.7.0] - 2026-12-22

### Added

- **`sync verify` reports a checksum another tool can check** (`checksum` in `--summary-json`):
  each side's row count and the sum of its rows' digests, under a written spec that a database
  can compute in its own SQL (60 bits of MD5 over one canonical text per row;
  `shapeshift-iceberg/src/row_digest`). The hash verify compares rows by is this build's own and
  is as it was, as is every other field. `checksum.columns` says how each column was compared,
  which another tool must match for its number to mean the same. It is of the first read of each
  side, so where `moved` is over 0 the two can differ and `ok` be true. A column of a type with no
  digest (a list, a struct, binary) gives `checksum.refused`, a reason, in place of the numbers.

- **A Kafka topic as a source** (`source.kafka`, `shape --from kafka://host:port/topic`). A bounded
  drain: each run reads every partition from the offsets the table recorded up to where it ended
  when the run began (or less, by `--max-records` and `--max-wait`), and commits the rows and the
  offsets it reached as one snapshot (`shapeshift.source.kafka`). No consumer group holds the
  offsets: run it in a loop or on a schedule for a continuous feed. What is read is what a
  `read_committed` consumer reads. A record's value is the row: a JSON object, or (the entries
  below) a registered Avro, JSON Schema or Protobuf record, or the record as it is. Debezium and
  Flink CDC topics combine with the `changes:` presets. TLS, and SASL `plain`, `scram-sha-256` and
  `scram-sha-512`, with the password from the environment. Each run reports where the topic stands:
  each partition's end, the records waiting past the run, the age of the oldest of them, and the
  headroom left before the topic's retention lets go of them (a `feed:` line, `--summary-json`'s
  `sync`, `--metrics-file`, the console's `/metrics`). The client is shapeshift's own, in pure Rust
  (`shapeshift-kafka`); behind the CLI's `kafka` feature, so the default binary links no network
  client. Checked against Apache Kafka 3.9.2 and 4.4.0 (KRaft) by hand, TLS and all three mechanisms
  included. Reference: SPEC §2.9.

- **Parquet that already exists, added to a table in place** (`shapeshift add-files TABLE
  FILE...`, `--from-list`). One `append` snapshot lists the files; no row is rewritten and no
  file is copied, moved or deleted.
  - **Checked first.** Every file is checked against the table before any is added: flat, each
    column one of the table's fields (by field id, or by name), of its field's type by both its
    Parquet type and the Arrow type it reads as (or one Iceberg promotes to it), every required
    field present in a required column. For a partitioned table, every row must be in one
    partition, read from the columns it partitions by. One the table could not read refuses the
    run, every problem named, and nothing is committed.
  - **Described from its footer:** rows, size, value counts, and null counts where the footer
    gives them (an optional column's where every row group gives one). Bounds are recorded
    where they are bounds Iceberg can use: none where a float bound is NaN; zeros in Iceberg's
    order; a string's or a boolean's only under the type-defined column order and not from the
    deprecated statistics fields.
  - **The name mapping.** The run writes the table's name mapping, or adds each current field's
    name to it, so files with no field ids are read by their columns' names. A mapping that gives
    one name to two fields is refused.
  - **Whose files they are.** A file under the table's location becomes the table's; one
    elsewhere is read where it is and never deleted.
  - **The commit** is guarded: a refused one removes only the manifests it wrote. `--run-id`
    makes a retry report the commit that landed, and `--dry-run` checks and commits nothing.
  - **Where it runs.** On an object-store URL and through a REST catalog (`--catalog`, the name
    mapping set as a table property) too, the files then in the table's own store; a catalog's
    commit is not rebuilt onto a newer head. A catalog run that writes or extends the name
    mapping refuses (exit 75; run it again) if another writer changed the mapping since its load.
  - Checked against tables Iceberg's own reader reads, by hand (`examples/add_files/verify_spark.py`;
    not in CI).
    Reference: SPEC §7f.

- **A topic's Protobuf records, typed by their schemas.** `source.kafka.format: protobuf` reads
  what a registry-aware Protobuf serializer writes: the schema's id, the message indexes that
  say which message of the `.proto` file the value is (counting the messages the text declares,
  as Confluent's Java serializer and deserializer do: a `map<K, V>` field's entry only where the
  text writes it out), then the message. The files a schema imports are read from the registry
  by the subject and version its `references` name, each once a run (two that give one name
  different files are refused); Google's well-known types, Confluent's own and four of Google's
  common types (`google/type`: `date`, `timeofday`, `latlng`, `money`) need none, and a file
  that only re-exports another (`import public`) is read as that file. A schema's files declare
  at most 65,536 messages and enums and 1,048,576 fields in all. proto2 and proto3 are read (an
  `edition` file, a `group` and an `import` listed twice are refused). The message is an object
  of its fields by their names (the columns it declares in the file's order): an absent field is
  proto3's default, or null where it has presence; an enum its value's name; a proto2 file's
  `string` that is not UTF-8 with U+FFFD for what is no character (a proto3 file's fails the
  run); `bytes` base64; a `Timestamp` RFC 3339 and a `Duration` `"1.500s"` (one with no such
  form, outside the years 1 to 9999 or of two signs, is its `seconds` and `nanos`, which
  `schema` treats as any value that does not fit its column); a wrapper its value;
  a `Struct` an object. The columns take their types from the messages the sampled records were,
  each message of a file its own version: every integer `int64`, `float` and `double` `float64`,
  `bytes` `binary`, a `Timestamp` `timestamptz`. A Protobuf key is decoded with `registry.keys`
  too. A record decodes to at most `registry.values_per_byte` values (64 unless it says, up to
  4,096) and 16 times as many bytes of text for each byte of it (at 64, 65,536 values and 1 MiB
  whatever its length), as a topic's Avro record does (also new in this release), and the
  refusal names the setting: messages of a wide type, a field or two of each written, can want
  it raised. Checked against records Confluent's Python serializer framed, read as Google's own
  parser reads the same bytes
  (`shapeshift-source-kafka/tests/fixtures/registry/write_protobuf.py`). Reference: SPEC §2.9.

- **A schema registry that fails for now is asked again.** A read it may answer on another try
  (a name lookup or a connection that failed, one that broke off, or a 429, 500, 502, 503 or
  504) is asked twice more, after half a second and a second and a half (each wait logged as a
  warning), before the run fails with the last answer. One schema's reads, with the files it
  imports, are asked again four times in all, and take 2 minutes at most: a read is cut short at
  what is left of them, and then the run fails. Reference: SPEC §2.9.

- **One side of a spec, opened alone** (`shapeshift-transition`, `run::with_side`): the
  named side (old or new) with its topic prefix, the other not opened. For a tool that reads one
  cluster, such as one that checks a new cluster after the old one is gone.

- **`sample.records: none`** (`shapeshift transition check`): a run that compares no record,
  for when the records are checked elsewhere. It reads the ends, the fence, groups, schemas and
  settings, and no range: not even each partition's first and last, which `records: 0` still
  reads. Having compared nothing, it is never `proven`: at most `fenced`, with "no record
  compared by this run" in its report and `records_not_compared: true` in `--summary-json`.

- **A rebuild's start is held before its first commit.** A rebuild's first step over a log
  (`sync --into`) writes where it starts, the log's head as its source opens, to `log-start.json`
  beside it before it reads anything, and the table's prune keeps from there until that step
  commits its position. Before, a prune during a long first step (its first seed chunk) could
  delete what the rebuild started at, and it was made again. The step's note that a `retain`
  under an hour could prune it is gone. The rebuild's next step removes the file, and so does
  `sync adopt` once the rebuild is the table's. SPEC §5c.

- **A signed post's id is remembered as long as a copy of it could be taken.** Past the 4,096
  ids a connector remembers, a signed post's id is kept for ten minutes whatever the count (its
  timestamp is good five minutes either side of the clock), up to 262,144 ids: a copy of a busy
  connector's signed post, sent again within its time, is acknowledged and not added.

- **A post journal is kept before the posts a shortened spool lost are forgotten.** The journal
  as it was is copied beside it (`posts.jsonl.<ms>.bak`, synced) first, and the loss is said as
  an error, not a warning: should the spool come back whole (a volume mounted late), the copy
  can be put back. A copy that cannot be written stops the recovery, and the connector takes no
  post.

- **Debezium Server posts straight to a connector.** A connector may be given a signing secret
  (`POST /api/connector/webhook`, shown once; `off` takes it away): a post with no token is
  then taken when it is signed as Standard Webhooks sign one (`webhook-id`,
  `webhook-timestamp` within five minutes, `webhook-signature`: the HMAC-SHA256 of
  `<id>.<timestamp>.<body>`), which is what Debezium Server's HTTP sink sends with
  `authentication.type=standard-webhooks`. A signed post is named by its `webhook-id` for its
  retries. `connectors.json`, which keeps the secret, is written owner-only. Checked end to end
  with Debezium Server 3.7 reading a Postgres table into a connector with a log, killed and
  started again between rounds (`examples/changes/log/verify_debezium.py`). SPEC §2.10,
  shapeshift-serve's README.

- **A second stream is refused on a log another stream prunes.** A stream with
  `source.log.retain` is refused beside another stream on the same log, at plan, at apply and
  through the API, as a prune follows the one table that reads its log; two streams that keep
  every segment may share one. Readers the check cannot see (another table, a link to the same
  directory) are not refused.

- **`sync.verify.settle` checked when a stream is saved through the API** (`position`, `none` or
  a duration), as a manifest's is, not first at the verify's run. A loss met during schema
  inference on a resumed run is a conflict to run again when the table's position moved, as one
  met in the run's own pass is.

- **A retried post is taken once across a console restart.** A connector's post journal
  (`spool/<connector>/posts.jsonl`) gets each post's id (`Idempotency-Key`, `ce-id` or
  `x-dagron-event-id`, with its body) before its records, with where they go in the spool: a post
  retried after the console restarts is acknowledged and not added (the last 4096 per connector,
  as before within one process). A post the console was writing when it stopped, never
  acknowledged, is cut back whole when it starts, so the producer's retry lands it once, named or
  not; before, its whole lines stayed and landed twice. For a connector with a log as for one
  with a dataset. A spool cut short outside the console, so that it no longer holds posts it
  acknowledged, has those posts forgotten when it starts, so their retries are taken. SPEC
  §2.10, shapeshift-serve's README.

- **A translated range compared from a known anchor** (`shapeshift-transition`,
  `check::compare_from_anchor`). The walk a run does over a range of a copy that doesn't keep
  offsets (repeats, losses, differences and foreign records one by one, past a repeat longer
  than it looks ahead), for an embedder that already knows where the range starts on the new
  side. `Compared::next_new` says where the walk ended there.

- **MirrorMaker 2's offset syncs, read** (`shapeshift-transition`, `offsetsync`). A reader of
  the `mm2-offset-syncs.<alias>.internal` topic, through any `Log`: for one old-side topic, the
  old-side offsets MirrorMaker 2 recorded with the new-side offset the same record landed at.
  A sync is exact for the offset it names, and nothing between two syncs is guessed. A topic
  holding anything else fails the read, naming where.

- **A log of sealed segments, and `source.log`** (`--features log`). A console connector made
  with `log: true` seals its spool into a segment of a log instead of a batch: one file of
  records, named by their sequence numbers, renamed in whole and never changed. `shapeshift
  shape` reads the log with `source.log` from the position its table records, as a change feed
  (`changes:`) or appended, each record once, and prunes the segments the table has passed
  (`retain`). A record missing between the position and the log's end fails the run. So a
  pushed feed (an outbox's poster, a trigger's table read out) can land as the table's current
  state; a post cut off mid-line by a crash is cut back when the console starts, and a spool
  with a line that is not a JSON object is never sealed. SPEC §2.10.

- **A log in an object store: the shared log** (`--features log,object_store`).
  `source.log.path` can be an `s3://`, `gs://`, `az://` or `file://` URL, and a console
  connector made with `log: true` and `log_url` seals into that prefix, under one the console
  was started with (`serve --log-urls`; none given, none). So the machine that takes the posts
  and the one that applies them need not be the same. A log has one writer, which claims it
  once, on a store shown to refuse a second conditional create; each seal checks the claim just
  before its put, so nothing posted after it was removed is put. Segments and `log.json` are put
  once with a conditional create, never replaced. A run reads segments in ranged reads and checks
  the log's id at its start and end, and a prune deletes passed segments there as on a disk. A
  seal puts a staged copy of the spool with no lock held, posts going on meanwhile; one cut
  short is finished within a tick of the console starting, posts or none, and never put twice.
  A post never makes a request to the store: the flusher lists the log on a thread of its own.
  SPEC §2.10, shapeshift-serve's README.

- **A run reads the log it pinned, its listing included.** On a disk the log's directory is
  held open and its segments listed through it, so a directory swapped in at the path, even one
  swapped back before the run checks, is never listed or taken for the log's head (`sync
  verify`'s mark and a rebuild's start included). A segment is a regular file: a directory or a
  link named as one is refused, and the log is not read until it is put back as a file (restore
  a log's segments as files, not links). In an object store, the log's id is read again after each
  listing. A table's prune keeps what a rebuild beside it (under its `resync/`, at
  any depth) has yet to read, and says so (`source.pruned.held`); a rebuild over a log is made beside
  the others, never inside one, and one that cannot be read stops the prune, said as
  `source.pruned.held.error`. `sync adopt` refuses a rebuild over a log that no longer holds
  every record from the rebuild's position on, or whose log was made again. A rebuild's first step over a log notes that
  the capture must have posted past the hole and the connector flushed. A log that no longer
  holds what a table has yet to read (records missing, its start pruned first, a position past
  its end) fails the run as `position_lost`, as a topic's retention does; met while the table's
  own position moved (another run of it committed and pruned), it is a conflict to run again.
  SPEC §2.10, §5c.

- **`shapeshift sync` follows a log** (`--features log,postgres`). A spec with `sync:` can
  follow `source.log` (on a disk or in an object store) as it follows `source.kafka`: a seed
  read in chunks while the table changes, then the changes a capture posted to a console
  connector, applied from the log. `sync status` reads the table's position in the log. A
  rebuild (`sync --into`) starts at the log's head, as a topic's starts at its end, and prunes
  nothing of the log. `sync verify` settles against a log by a duration
  longer than the connector's `flush_seconds` (a change past the capture's slot may still be in
  its spool), and refuses to settle by position. SPEC §5c.

- **A Postgres table of changes, read to its settled horizon** (`source.postgres.horizon: true`,
  Postgres 13 or later). A table a trigger or the application's outbox fills with one row per
  change (`seq` the change's version, `txid xid8 default pg_current_xact_id()` its
  transaction) is read only below the oldest transaction still running, so a transaction that
  commits late is read when it does, never skipped as it is under a plain cursor. Rows come in
  transaction order and then by key; a bounded run goes on from where it stopped. Each run
  logs the horizon and how many changes wait past it, and warns when it reads nothing while
  changes wait (held back by a transaction still open that has written, or a prepared one),
  with the query that finds it. A position past the server's horizon (a database restored
  from a dump, or moved to a new server) is refused. `xid8` columns are read as numbers; an
  `xid8` cursor is refused without `horizon`, as a plain cursor on it skips a late commit.
  Recipes (the trigger, the outbox, the spec) and an end-to-end check against DuckDB:
  `examples/changes/table/`. SPEC §2.8.

- **`shapeshift transition`, a referee for a topic copied to a new cluster** (a basic version,
  for 0.7). `transition check --spec transition.yaml` reads both sides, two Kafka clusters (TLS,
  SASL PLAIN or SCRAM) or two directories of topic dumps, compares a sample of their records,
  their consumer groups' positions, topic settings and schemas, and rules `copying`, `level`,
  `fenced`, `proven` or `diverged`. A side's schema registry is read over HTTP (`registry:`,
  the API Confluent's Schema Registry, Karapace, Redpanda and Apicurio serve; basic auth or a
  bearer token from the environment, over HTTPS): every schema id the compared records carry
  must name the same schema on both sides, and each topic's `-key` and `-value` subjects the
  same versions. It
  changes nothing on either side; its journal makes it resumable, and shows a change against the
  head a run printed (`transition journal verify`). `--require level|proven` sets the
  exit status; `--summary-json` and `--metrics-file` as for the other commands. A build with
  `--features transition` (its own feature: `kafka` no longer brings it); the lean release and
  image are unchanged. Reference: `shapeshift-transition/README.md`; an example:
  `examples/transition/`.

- **lz4 and zstd Kafka topics.** The Kafka source and `transition check` read lz4 (LZ4's frame
  format, as Kafka writes it) and zstd batches, as they read gzip and snappy: in pure Rust
  (`lz4_flex`, `ruzstd`), no C codec, each batch inflated to 256 MiB at most. A zstd frame whose
  header asks for a window past 128 MiB (the most any zstd level writes) is refused before it
  inflates. They were refused by name. Checked against topics Kafka's own producer compressed,
  on Kafka 3.9.2 and 4.4.0. Reference: SPEC §2.9.

- **Quality rules (`quality:`).** Rules a run checks on every row it writes, as the rows
  stream: `not_null`, `unique` (by default on `output.merge_on`), `range`, `accepted_values`,
  `matches` (a regular expression) and `max_lateness` (an event time against the run's start).
  Each is `warn` (the default), `quarantine` (the row goes to the rejects sidecar with the rule)
  or `error` (the run fails, committing nothing). Each rule's checked and failed rows, first
  failure and examples go to `<output>.quality.json` and `--summary-json`'s `quality`, the
  console shows them, and an Iceberg write records the counts in its snapshot
  (`shapeshift.quality.*`). SPEC §7a.
- **Where a Kafka record was, as columns, and arrival as a version.** `source.kafka.metadata`
  adds each record's partition, offset, key and timestamp as fields, for columns to read
  (`from: $.kafka_offset`). A feed that carries no version of its own (Flink's
  `debezium-json`) can be ordered by the offset (`changes.order_by`), and `preset: flink-cdc`
  now takes such a version from the envelope. A table ordered by the offset refuses a topic
  whose partitions are not the ones it recorded, since a key may have moved.

- **`shapeshift check`: quality rules on a table another engine writes.** A spec's `quality:`
  rules, run against an Iceberg table Spark, Flink or PyIceberg writes: only the columns the rules
  name, only from the data files the snapshots since `--since` added, with the rows a position
  delete removed skipped. A compaction since then that rewrote only older rows is not read
  again. A column a file holds no id of reads, in Iceberg's order, as its identity partition
  value, the column the table's name mapping names, or its initial default. It reports each rule as `shape` does, each first failure by its data file and position,
  the table's freshness (the newest event time read) and what each snapshot added, and exits 1
  when a `quarantine` or `error` rule broke (2 when it could not run). The table is a directory,
  its current `.metadata.json` (a catalog's table, with no version hint), an object-store URL or
  a REST catalog's table; `--summary-json` and `--metrics-file` (`shapeshift_check_last_*`,
  labelled by the table, and three alert rules in `docs/monitoring/`). Read-only. Checked
  against PyIceberg's tables in CI and Spark's by hand (`examples/check/`). Reference: SPEC §7b.

- **A merge's key map spills to disk.** Past `SHAPESHIFT_MERGE_MEMORY` (1 GiB of keys by default),
  a merge writes its keys to partition files and still scans the table once, through a Bloom
  filter of the write's keys, then judges a partition at a time, as an in-memory merge does: same
  deletes, same tombstones, same report (tested so). A merge of 2,000,000 changes peaked at 105 MiB instead
  of 239 MiB with a 64 MiB budget, in the same time. `SHAPESHIFT_SPILL_DIR` says where (the
  spill is readable by its owner alone); the summary's `merge.key_map_spilled_bytes` says how
  much. Reference: BENCHMARKS §7, CONFIG.

- **A merge reads one large file with every reader.** A data file of 16 MiB or more is read a row
  group per reader, so a table compacted into one large file no longer merges at one reader's
  pace: 100,000 changes into a 10,000,000-row, one-file table took 0.37 s instead of 1.05 s on 4
  cores. Reference: BENCHMARKS §7.

- **`shapeshift sync`: seed and follow a database table.** A `sync:` block seeds a table from
  Postgres in chunks by its primary key (any type: composite, text in its collation, uuid), while
  the dataset's `source.kafka` follows the changes Debezium writes. `shapeshift sync --spec` is
  one bounded step of both, committed in one snapshot with both positions and the state
  (`seeding`, `catching-up`, `level`); `sync status` prints what the table records. A seed row
  goes in as a Debezium snapshot read (`op: r`), so a change to its key wins in either order of
  arrival. A seed is kept to its table (schema-qualified, of its database and server), not the
  host or role that reaches it, so a failover or a rotated role reads on. Checked against a real
  Postgres and Kafka 3.9.2 and 4.4.0. Not yet: a MySQL seed, the
  replica check, `--replay-from`. Reference: SPEC §5c.

- **`shapeshift plan`: what a changed spec would do to the live table.** It reads the table's
  metadata alone. Its verdict is `create`, `unchanged`, `evolving` (a new optional column),
  `replace` or `breaking`. A breaking change exits 1: a dropped or retyped column, another
  partitioning, a merge key the table lacks, another change order, an unordered feed onto
  remembered deletes, or another source's table. Each breaking finding says what would work
  instead. `--table` plans against another location, and `--summary-json` is available.
  Reference: SPEC §7c.

- **`explode:` one row per element of an array.** An order's line items become a row per line,
  the record's other fields repeated on each. Each element's row is filtered, checked by the
  quality rules and rejected on its own; a rejected element goes to the sidecar with its whole
  record and its index. `keep_empty` keeps one row for a record with no element. The record is
  read in place, not copied. Reference: SPEC §6b.

- **`output.overwrite: partitions` replaces the partitions a run writes.** A run that rebuilds
  one day leaves every other day as it was. One Iceberg `overwrite` snapshot removes the table's
  files in the written partitions (their delete files with them) and keeps every other file,
  delete files included; a manifest with nothing in a written partition is carried unchanged.
  An unpartitioned table is one partition. Local, object-store and catalog tables; a catalog
  commit another writer beats is refused, not rebuilt. `plan` reports the write as
  `overwrite-partitions`. Read back by PyIceberg, DuckDB and Spark, and Spark commits onto it.
  Reference: SPEC §2.3.

- **Avro and Parquet input.** `--format avro` reads an Avro Object Container File with the schema
  it carries (null, deflate, snappy and zstandard blocks, pure Rust), and `--format parquet` a
  Parquet file a batch of rows at a time. Records, arrays, maps, enums and unions read as JSON,
  and the logical types as what they mean: dates, times and timestamps (Spark's INT96 included)
  as ISO text, decimals as numbers, a `float` as the decimal its writer meant, bytes as base64.
  `infer`, `shape`, `convert` and `cost` read both. A Parquet or Avro file read as JSON by mistake
  is named, with the flag that reads it. Checked record for record against fastavro's reading of
  its own files, and against files pyarrow and Spark wrote. A malformed file is refused, never
  read on past what it declares: a sized array or map block (a negative count with its size in
  bytes) is read within that size, and one whose items would run past it is an error.
  Reference: SPEC §2.2.3.

- **`shapeshift mcp --allow-write` and `--allow-destructive`.** The write tier adds
  `shapeshift_shape` and `shapeshift_compact` under `--root` (in console mode
  `shapeshift_run_dataset`, `_save_dataset`, `_flush_connector`, `_resolve_incident`); the
  destructive tier adds `shapeshift_expire` and `shapeshift_relocate`, each a dry run that returns
  a token, then the call with it. The token is good once, for 10 minutes, for the same call,
  and only while the table is unchanged; an expiry expires before its dry run's own instant.
  Each tool runs the command itself, so it does what the command does. A spec an agent gives
  reads the file it names: one that pulls from a source, follows a feed or commits to a catalog
  is refused, and a table is written only when every file its snapshots name is under the root.
  A shape writes a new file or table, or onto a table (`append`, a merge or an overwrite of
  partitions), never over a file and never replacing a table; a console dataset saved by a tool
  appends, and a Parquet one is not saved over its file; a dry run cut to fit a result gets no
  token; and a tool's run past `--call-timeout` (default 30m) is stopped.
  Reference: docs/MCP.md.

- **`shapeshift check --since latest`, and a lost position named.** `--since latest` starts
  from the table's current snapshot: it reads nothing and reports that snapshot as where the next
  check reads on from, so a scheduler's first check of a table skips its history. A `--since`
  snapshot the table no longer leads back to (expired, rolled back past, on another branch) is
  its own error, `since_lost` in the JSON summary, so a scheduler can start that check over
  instead of retrying it. Reference: SPEC §7b.

- **`shapeshift lag`: a consumer group's lag on a Kafka topic** (`--features kafka`), whichever
  engine reads it. Per partition, the high watermark against the group's committed offset, the
  partitions it has committed nothing in, those whose offset retention has passed, and the age
  of the oldest record it has yet to read (or the partitions where that could not be read). It
  joins no group and commits nothing. `--max-lag` exits 1 past a bound, and for a group with no
  committed offset in any partition (its lag cannot be told); a look it could not make exits 2.
  The topic and how to reach it are a spec's
  `source.kafka`, TLS and SASL included. For library users, `shapeshift-source-kafka`'s
  `group_lag` does the look and `lag_of` the arithmetic. Its arithmetic is unit-tested; its live
  test against a broker (`tests/live.rs`, with `SS_KAFKA_BROKERS`) has not run yet.
  Reference: SPEC §7d.

- **A feed that let go of what a table never read is its own error.** A Kafka source whose
  recorded offset the topic no longer holds (retention let it go before the table read it, or
  while a run read it) fails with `position_lost` in the JSON summary, so a scheduler can tell a
  table that must be read from its source again (for `sync`, a resync) from a run worth
  retrying. And a pulled source's error that ends a run part-way through its records keeps its
  kind in the summary, where it was `other`. Reference: SPEC §2.9.

- **`shapeshift transition check --drill SHARE`: a drill.** The check alters a share of the
  records it reads from the new side (0.001 is one in a thousand) as it reads them, chosen by
  `--seed`, and writes nothing to either side.
  - It shows that a fault at that rate is caught on this stream, at the rate the sample's
    bound gives, or, read in full, exactly.
  - The report, `--summary-json` (`drill`) and the metrics file
    (`shapeshift_transition_drill`) say it is a drill.
  - A drill is never `proven` (one that would be says `fenced`), always exits 1, and is not
    given with `--require`.
  - Its journal is its own: a check never carries on a drill's journal, or a drill a check's.
  Reference: `shapeshift-transition/README.md`.

- **`shapeshift job`: a Flink job's health in one look** (`--features http`), from its
  JobManager's REST API: its state, its checkpoints (counts, the latest's age and duration, the
  latest failure), its restarts, and each operator's backpressure and records in and out. By
  name, the job is the one running. It changes nothing on the cluster. It exits 1 when the job
  is not running, or past `--max-checkpoint-age`; 2 when it could not look. Its requests are an
  HTTP source's (credential from the environment, `--source-hosts`). For library users,
  `shapeshift-source-http`'s `JsonClient` reads one endpoint's JSON documents that way. Tested
  against a fake JobManager. Reference: SPEC §7e.

- **A sync step says when its table is due a compaction.** Its report gains
  `sync.deletes_since_compaction`, the deletes its current snapshot carries (the rows the
  table's merges removed since its last compaction, and another engine's equality deletes),
  which every step and every reader pays for, and
  `sync.compaction_due`, set once they reach `sync.compact_after` (default 1,000,000). Run
  `shapeshift compact` on it from your loop. Reference: SPEC §5c.
- **A sync step reads the capture's replication slot.** With `sync.slot.name` (Debezium's
  `slot.name`), each step reports `sync.slot`: whether the seed's server has the slot, whether a
  reader is attached, its `wal_status`, the WAL it keeps, and what the server may write before it
  is lost under `max_slot_wal_keep_size`. That is the one budget the feed cannot show. New
  metrics: `shapeshift_sync_slot_retained_bytes` and `shapeshift_sync_slot_safe_wal_size_bytes`.
  `shapeshift sync slot --spec … [--max-retained SIZE]` reads it alone, and exits 1 for a slot
  gone, lost, past its cap or past `--max-retained`, or not on a seed server that is a standby.
  Postgres 13 or later. Reference: SPEC §5c.
- **Sizes take `T`/`TiB` too.** Every flag that takes a size (`--target-file-size`,
  `--max-retained`) reads `K`, `M`, `G` and now `T`, and a size printed past 1024 GiB is given in
  TiB.
- **`shapeshift sync verify`: a synced table against its database.** It reads the source as
  the seed does (by primary key, a chunk at a time, each row shaped by the spec) and the table's
  live rows, and compares them by key and by a hash of each row: `missing`, `extra` and
  `differ`, with a row changed after the read counted as `moved`. A difference counts once the
  table has applied what the database held (`--settle position`, by the capture's slot and the
  topic's end; a duration; or `none`) and a second read finds it again. `--sample N` and
  `--limit N` bound it. It reports keys, never rows, and exits 1 on a confirmed finding.
  `--no-keys` leaves the keys out of the report, and only the report: the second read still
  asks the source for each difference by its key, an `extra`'s included, and a warning on stderr
  says so when an `extra`'s key is sent. `--summary-json`'s `extra_keys_sent` counts those
  keys (0 when none is sent), so a run whose stderr is not kept can tell. Reference: SPEC §5c.

- **`shapeshift job` reads a Spark Structured Streaming query** (`job.spark`), from its
  checkpoint, as Spark's REST API does not give a structured query's progress: the batches it
  planned and committed, when its latest committed, a batch in flight, and where each source
  stands; with `kafka:`, a Kafka source's lag against the topic's end (`--features kafka`). A
  local checkpoint needs no feature; one in object storage, `--features object_store`. Under
  `--max-checkpoint-age` it exits 1 when the latest batch is older, unless its Kafka sources hold
  nothing it has not read. For library users, `shapeshift_core::parse_spark_offsets` reads a
  batch's offsets file, `shapeshift_source_kafka::offsets_lag` a reader's lag from offsets it
  keeps itself, and `shapeshift_objstore::list_files` and `read_file` a directory's files.
  Tested on checkpoints Spark 4.0.1 wrote and on a query as it ran; a Kafka source's lag against
  a live broker has not been run. Reference: SPEC §7e.

- **Remembered deletes cost a merge a tenth of what they did.** A change-feed table's tombstone
  file is now written as `shapeshift-tombstones-v2`: the tombstones in 64 runs by a hash of the
  key, each sorted by key. A merge looks up the keys it changes by a search of their runs, and
  writes the new file by streaming each run beside its changes, copying a run it does not change
  as its bytes. Before, every merge decoded every tombstone into a map and wrote them all
  again. Now it holds the file as read and decodes only the runs its keys fall in, and any run
  holding a tombstone past the retention, which it rewrites; it copies every other run as its
  bytes. The run measured below is the worst case for that: 100,000 changes to random keys fall
  in all 64 runs.
  A run of 100,000 changes on a 1,000,000-row table holding 5,000,000 tombstones took 1.4 s and
  226 MiB, against 12.7 s and 1,374 MiB: each million tombstones now adds 0.13 to 0.19 s and
  about 30 MiB to a run, against 2.5 s and 260 MiB. Reference: SPEC §5b.

- **A dashboard for each kind of work, and what a run costs.** `docs/monitoring/` gains four
  Grafana dashboards beside the overview, each linked to the others:
  - sync: a table's state, its lag, the seed, the capture's headroom and its slot's WAL;
  - migration: a topic's move refereed by `transition check`, and `relocate`;
  - parity and quality checks: `sync verify` and `check`;
  - performance: each run's time, CPU, memory and throughput, and the console's.
  On Unix, every `--metrics-file` now holds the run's CPU time and peak memory
  (`shapeshift_run_last_cpu_seconds`, `shapeshift_run_last_peak_memory_bytes`, from
  `getrusage`), and `serve --metrics-addr` serves the standard `process_cpu_seconds_total` and
  its peak memory; `process_resident_memory_bytes` on Linux only. `process_start_time_seconds`
  is served everywhere. Windows has none of the others.
  `sync verify --metrics-file` writes its comparison: `shapeshift_sync_verify_last_*`, for keys
  missing, extra and differing. The alert rules gain six: a synced table lagging, its feed's
  headroom or its slot's WAL running out, a verify finding differences, and a moved topic
  diverging or a transition check finding problems. The workshop kit's Grafana loads every
  dashboard. Reference: docs/METRICS.md.
- **`shapeshift-mcp`: a tool named when its server is made.** `Tool::named` takes an owned name
  and description, for a server that names a tool after what it acts on (one tool per table,
  say). `Tool::name` and `Tool::description` are now `Cow<'static, str>`; `Tool::new` is
  unchanged.
- **A `binary` column type: bytes as they are.** A value arrives as a base64 string, as Avro
  `bytes` and Parquet binary already do, and lands decoded. Arrow writes it as `Binary`,
  Parquet as `BYTE_ARRAY` and Iceberg as `binary`, and DuckDB reads it back as a `BLOB`, byte
  for byte. Every byte value lands, invalid UTF-8 included, and null stays apart from empty.
  - A value that isn't base64 fails coercion.
  - A `binary` column is never inferred: declare it.
  - It is refused as a merge key or partition column.
  - `check` reads it with `not_null` and `unique`, and refuses `range`, `accepted_values` and
    `matches` on it.

  Reference: SPEC §3.
- **`source.kafka.format: raw`: a topic copied as it is.** Each record lands as a row of a
  fixed schema, with no columns to declare: `partition`, `offset`, `timestamp_ms`, the `key` and
  `value` as `binary`, and the `headers` as `json` (`[{"name", "value"}]`, values base64, in
  order). The table is partitioned by `partition`, and each run appends.
  - A tombstone is a row, its value null, where `format: json` skips it: a copy of a compacted
    topic keeps them.
  - Offsets retention lets go of before the copy reads them are a hole, not a failure. The run
    records `{"partition", "from", "to"}` and reads on from what the topic still holds. The
    hole is reported in a `hole:` line, in `--summary-json`'s `source.holes`, and in the
    commit's `shapeshift.copy.holes`. A `json` source still fails there.
  - Each commit records how its records were timestamped, `shapeshift.copy.timestamp-types`.
  - DuckDB reads the keys, values and headers back byte for byte.

  Reference: SPEC §2.9.
- **Resync: a table rebuilt beside itself, and adopted in one snapshot.** A synced table whose
  changes have a hole the feed cannot fill (a failover that lost changes, a truncate, a feed
  that outran its retention) is rebuilt without stopping its readers.
  `shapeshift sync --spec s.yaml --into <table>/resync/<name>` steps a rebuild in a new
  directory under the table's `resync/` (a seed from the start, the same feed) until it is
  `level`. `shapeshift sync adopt --spec s.yaml --from <table>/resync/<name>` then commits to
  the table one `overwrite` snapshot: the table's live files out, the rebuild's in. The
  rebuild's feed position, seed, state, change order and tombstones become the table's on that
  snapshot, so nothing comes back from the history with the hole. Readers see the old rows up
  to it and the new from it, and the table's steps go on from the rebuild's position. The files
  the rebuild's metadata names and no snapshot of the table names are deleted; the directory
  then holds the table's files, so keep it. Refused: a rebuild not `level` or not of the
  table's seed or feed, outside the table's `resync/`, or of another schema, partitioning or
  change order; a second adoption of the same rebuild while one runs, and a step's commit to a
  rebuild once its adoption has begun (the adoption claims the rebuild's next version, so a
  step racing it lands nothing); exit 75 when another writer committed meanwhile (pause the
  table's steps while `adopt` runs, and step the rebuild just before it). A marker in the
  rebuild lets `adopt` run again after one stopped short, to finish it or begin it again.
  Local tables for now. A rebuild without tombstones leaves the table none, recorded as an
  empty `shapeshift.tombstones`: an older build refuses to merge onto it, and its `expire`
  reports the empty key as one file it could not delete (the table's own directory, which it
  does not remove). Checked on tables the tests make; a run against a live Postgres and Kafka
  is still to come. Reference: SPEC §5c.
- **`sync --replay-from <snapshot>` reads a table's feed again from an earlier snapshot's
  position**, for changes a step rejected once the spec is fixed: those the table applied pass
  as stale, a deleted key's tombstone refuses its older changes, and the rejected ones land.
  Refused, writing nothing: a snapshot the table no longer holds or that is off its current
  history, one with no position of the feed, one whose position is past the table's (a
  topic's partition by partition, a log's by record), and with `--into`. Reference: SPEC §5c.
- **A seed from a standby waits until it has replayed past where the capture started.** The
  table records the lowest WAL position of a change it has read (`from_lsn` in
  `shapeshift.sync.seed`), and a step reads a seed chunk from a server in recovery only once
  its replay is at or past it, read on the chunk's own connection before its snapshot.
  Meanwhile the step follows its feed, and `sync.seed.waiting` says why it read no chunk. A
  primary is read at once. Checked by hand against a streaming standby whose replay the test
  pauses (`SS_POSTGRES_STANDBY_URL`); CI runs no standby, and skips that test.
  `shapeshift_source_postgres::PostgresSource::seed_chunk_past` and `Seeded` are the library's
  form of it.
- **A seed from MySQL (`sync.seed.mysql`, with `changes.preset: debezium-mysql`).** A table is
  seeded from a MySQL table as from a Postgres one: in chunks by its primary key, composite or not,
  while its changes are followed from a topic or a log. Each key column is compared by MySQL in its
  own type: integers (to 2^64), decimals, dates, datetimes and timestamps (in UTC), and text
  (`CHAR`, `VARCHAR`) in its character set and collation. A key of another type (a float, a time, a
  binary string, an enum, a set, a bit, JSON), a key on a column's prefix (which cannot order the
  seed), a zero date in a date key (which MySQL binds back as NULL), a table with no primary key
  and a key changed while the seed pages are refused. The seed records the table by its database
  and name. A server that looks like a replica (`read_only` or `super_read_only` on, or a row of
  `SHOW REPLICA STATUS`) is read only with `sync.seed.from_replica: true`, set once the replica is
  past where the capture started; until then the seed waits, saying why, and the step follows its
  feed. `sync.slot`, a Postgres replication slot, is refused with a MySQL seed. Checked against
  MySQL 8.4 with the capture played by the test into a log while the seed pages; the checks that
  set the server's `read_only` and time zone (a replica held off, timestamp keys across a
  daylight-saving change) run only with `SS_MYSQL_ALLOW_GLOBAL_CHANGES`, on a server the run has
  alone. `shapeshift_source_mysql::MysqlSource::seed_chunk`, `seed_chunk_checked` and
  `seed_identity` are the library's form of it. Reference: SPEC §5c.
- **`sync verify` of a table seeded from MySQL.** It reads the MySQL table as its seed does,
  compares it key by key with the table, reads each candidate again by its key (each part bound
  in its column's own type), and counts only those that differ again. It settles by a duration
  or `none` (a MySQL capture has no slot, and `--settle position` or none given is refused,
  saying so). A MySQL read states no source position, so no row is counted `moved`: the second
  read is what tells a change since the first from a difference, and `source_lsn` is null. Its
  key is of integers or `CHAR`/`VARCHAR` text. `shapeshift_source_mysql::MysqlSource::rows_by_key`
  is the library's second read. Reference: SPEC §5c.
- **`sync verify` of a table in a REST catalog** (`output.catalog`). It reads the table's live
  rows through the catalog, loading the table for each read, so the second read sees it as it
  then is; `--insecure-catalog` is as for `shape`. `sync status` names such a table by its name
  in the catalog (it printed an empty one), never the catalog's URI. Checked against Iceberg's
  own REST catalog and a live Postgres. Reference: SPEC §5c.
- **`sync verify --from KEY --to KEY`: a range of the key.** It compares only the keys from one
  (included) to before the other (not included), either left out: the source reads only the range,
  and the table's rows are kept to the same keys, so a key only the table has inside it is still
  `extra`. A bound is the key's columns, comma-separated (`--from 7,1000`), and `--from` and `--to`
  name the same number of columns. Keys of integers only for now: a key with a text column orders by
  its collation, which the table does not hold, and it and any other key not of integers are
  refused. The report gives `range`. The Postgres and MySQL sources' `seed_chunk_between` is the
  library's ranged read. Reference: SPEC §5c.
- **A MySQL seed from a replica waits until the replica has applied where the capture
  started.** The table records the GTID of the first change it reads (Debezium's `source.gtid`,
  `from_gtid` in `shapeshift.sync.seed`), and a step reads a chunk from a server that looks like
  a replica only once its `gtid_executed` holds every transaction of that source through it
  (`GTID_SUBSET`), asked on the chunk's own connection, and only where it applies its source's
  transactions in their order (one applier, or `replica_preserve_commit_order` ON, the default
  since 8.0.27): a source numbers each GTID tag apart, so out of order a replica could hold
  that set and lack an earlier transaction of another tag. Meanwhile the step follows its
  feed, and `sync.seed.waiting` says through what. Before the table's first change, with a
  capture that records no GTID (or one that is not a MySQL GTID), on a server with no
  `GTID_SUBSET` (MariaDB), or on a replica that does not keep its source's order, it waits for
  `sync.seed.from_replica` as before, saying which. Reference: SPEC §5c.
- **A table in an object store is resynced as one on a disk is** (`sync --into`, `sync adopt`,
  in a build with `--features object_store`). Reference: SPEC §5c.
  - **Where.** The rebuild is `<url>/resync/<name>`, the table's URL as the spec writes it and a
    plain name, and one name deep as the store keys it, where the table's prune looks. A table
    named by a URL with a `#` or a `?`, which a store's key drops, is refused: its rebuild would
    be keyed to the table itself. So is a rebuild's name with one: two names, one rebuild.
  - **The adoption.** One `overwrite` snapshot, with the same checks and the same files: the
    lock, the marker and the claim are made with the store's conditional create.
  - **Commits to a rebuild.** Every commit to a rebuild in a store (a step's, a compaction's, an
    expiry's) now looks for an adoption's marker first (one more request per commit, and one as
    a step's write opens, retried by the store's client as any), and refuses to land while one
    is there, or while whether one is there cannot be told (see Upgrading). A table elsewhere is
    never adopted, and its commits make no such look.
  - **An outcome not told.** A commit whose outcome cannot be told keeps the adoption's marker
    and files: `adopt` run again finishes it or begins it again, keeping the marker while the
    first commit may land yet (and finishing it should that commit land late, taking the version
    its own wanted, its record naming that commit's claim).
  - **Once adopted.** A rebuild keeps its record (`adopted.json`): `sync adopt` run again says it
    finished, on a disk too (it said there was no rebuild), and `sync --into` refuses it.
  - **A commit after the adoption.** A commit to a rebuild that lands after its adoption finished
    (a step stalled across it) finds that record just after its create. It is taken back when
    the adoption did not read it: it came at or past the adoption's claim, is another table's,
    or was made at the version the adoption read once the clean-up had removed the commit there
    (the record names the version the claim took, the rebuild's `table-uuid`, and a digest of
    the commit read's metadata file). It is kept as committed when it is the commit the
    adoption read. It fails keeping its files and metadata file when the record cannot tell (a
    commit below the version read) or cannot be read, on a disk and in a store. On a disk
    without hard links, a commit whose metadata file was written whole and whose sync then
    failed keeps its files too, though the file is removed: an adoption may have read it while
    it was there.
  - **Over a log.** The table's prune holds for each rebuild under `<url>/resync/`, as on a disk,
    reading several at once: one listing of `resync/`, then for each rebuild a look for its
    record and, for one not adopted, a read of its marker, then of its version and metadata or,
    before its first commit, of its start.
    - **A rebuild's start.** A first step writes its start only where none is, on a disk and in
      a store: one there already, another first step's, is kept, not moved on past what that
      step reads. One that holds nothing of the log (part-written, as a step stopped as it wrote
      it on a disk without links leaves it, or another log's, one made again at the same path)
      is mended by the next first step, moved back to the log's first record. A start is read
      as the prune reads it, 64 KiB at most on a disk as in a store: one past that, which no
      first step writes, holds the prune back until the next first step mends it.
    - **What the prune deletes.** Nothing past the log's head as it read it before the
      rebuilds, so a rebuild begun after that read keeps every segment it reads, whatever the
      segments' times say (to the second on S3). It tells a segment's age at a time taken then
      too, and a segment whose time reads at that time or after is never old, even with
      `retain` 0: on S3 one sealed just after it can read as older, and it is the head that
      keeps it.
  - **The library.** `shapeshift_objstore::adopt_in_store_checked` is its entry.
    `check_rebuild_place` refuses a rebuild the store would not key as `<table>/resync/<name>`,
    `create_file` writes a file only where none is (a conditional create), and
    `read_file_within` reads a file up to a size, telling one past it by its size. The parts both
    adoptions share (`adoption_shape`, `adoption_artifacts`, `AdoptionMarker`, …) are exposed by
    `shapeshift-iceberg` for `shapeshift-objstore` only, hidden from its docs: they are no
    stable API, and change with that crate.
- **Resync of a table in a REST catalog** (`output.catalog`). `sync --into` and `sync adopt`
  load the table from the catalog and take its rebuild under the location the catalog gives it,
  `<location>/resync/<name>`: a table at that URL, in no catalog, which its steps write as a
  table in an object store. Everything on the rebuild's side is as for a table in an object store
  (the marker, the lock, the claim, the record, the take-back); the table's side goes through the
  catalog.
  - **Made with the table's schema.** A catalog may number a new table's columns its own way, so
    a rebuild's first step makes its table from the table's current schema, partition spec and
    sort order, with no snapshot and a `table-uuid` of its own, only where none is, before its
    source opens. Its writes take the table's columns by name, and the adoption's schema check
    holds.
  - **One catalog commit.** The adoption's manifests, manifest list and tombstone file are put
    under the table's `metadata/`, and it commits through the catalog asserting the table's
    `table-uuid` and its `main` as loaded. A step of the table's that committed meanwhile has the
    catalog refuse it (exit 75), and what it put is taken back. A lost answer is settled as every
    catalog commit's is, the commit sent again while `main` has not moved.
  - **Run again**, the earlier attempt is judged by the `main` and `table-uuid` its marker records
    (`base_main`, `base_uuid`) in place of a version: landed (the clean-up is finished), begun
    again as the same snapshot (`main` not moved), or begun afresh (`main` moved on another
    line). A table made again, or a history that no longer reaches back to that `main`, is
    refused.
  - **The report** names the table as `namespace.name` and gives no version (`"version": null`),
    in the text summary as in `--summary-json`. `sync adopt` takes `--insecure-catalog`.
  - **Over a log**, the table's prune loads the location from the catalog and holds for each
    rebuild under it; a catalog that cannot be read leaves the log unpruned, saying why.
  - **A location of `file:/…`** (one slash, as Iceberg's Java catalog gives a local warehouse's)
    is taken as the `file://` URL of the same path where an output, a rebuild or a log is named
    (`--output`, `output.path`, `source.log.path`), as it is parsed. A table whose location is a
    plain path is refused for a resync.
  - **The library.** `shapeshift_objstore::adopt_in_catalog_checked` adopts, `make_rebuild_like`
    makes a rebuild's table with a table's schema, `rebuilds_in_catalog` reads a catalog table's
    rebuilds for its prune, and `for_each_live_batch_in_catalog` reads a catalog table's live
    rows. A table made with no snapshot yet is written onto by a step as one with a snapshot is.
    `AdoptSummary.version` is an `Option`: none for a table in a catalog, as a compaction's is.
  - **What an attempt that never lands leaves.** Of two attempts at one adoption (an answer lost,
    then a run again), the one that never lands leaves its manifest list, manifests and tombstone
    file in the table's `metadata/`, named by no snapshot, in a catalog and in a store alike.
    `sync adopt` warns once it knows; an orphan-file clean of the table removes them, and
    `expire` does not.
  - **The catalog is trusted with the place**: the location it gives decides where the run writes
    and an adoption's clean-up deletes, with the run's store credentials. A location that is not a
    URL is refused by the prune too. `--insecure-catalog` is refused for a table in no catalog, by
    `sync --into` and `sync adopt` as by `shape`.
- **The log's `retain`, as it is measured** (SPEC §5c, the `retain` row). A segment's age is
  from the time its store gives it (the file's modification time on a disk, the object's
  last-modified time in a store, to the second on S3), and with `retain` 0 the newest segments
  sealed may wait for the next run. The prune measures as it did before this release; the row,
  reworded with the resync of a catalog's table above, is where that is written down.
- **Where a catalog's tables may be** (`SHAPESHIFT_CATALOG_LOCATIONS`, SPEC §5a). The variable
  takes the URLs of directories, separated by commas. Set, a table whose location the catalog
  gives under none of them is refused as it is loaded or made, before anything is read, written
  or deleted there, by every command that reaches a catalog. It bounds where a run writes and
  deletes; a table under a place can still name files elsewhere in its store, and those are
  read, so store credentials scoped to the warehouse remain what bounds reads. A place matches
  the same directory or one under it, both read as the store opens them (a `..` resolved
  however it is spelled, `%2e%2e` and a `file:` URL's `..\` too), and a location that cannot be
  read so matches none.
  A place that is not the URL of a directory in a store, written as it is meant, is refused
  before any request; a bucket on its own is a place, a `file:` URL with a host is not. A table
  the catalog makes elsewhere stays in the catalog, empty, and the error says to drop it; one
  found after a create that said nothing of it may be another writer's, so the error says that
  only if it is empty and nothing else uses it, and never of one holding data. Unset,
  the catalog is trusted with the place, as before; set to nothing (empty, or only commas), the
  variable is refused rather than read as unset.
  `CatalogConnection` gains a `locations` field, and `shapeshift_objstore::locations_from_vars`
  reads the variable.
- **An adoption into a catalog's table made again under its name deletes nothing** (SPEC §5c).
  Its clean-up keeps what the table names, so it now runs only on the table the adoption
  committed to (the `table-uuid` its marker records): one made again after the commit stops it,
  with nothing deleted and the marker kept, and a run again refuses. A commit whose answer was
  lost, its snapshot then found under another table by that name, is not taken as landed.
- **`shapeshift check` applies equality deletes** (SPEC §7b). A table Flink writes in upsert mode
  carries them, and `check` refused it; it now skips the rows they delete, as Iceberg's readers
  do: a row whose values in the delete's columns equal one of its rows (a null equal to a null),
  in a file committed before the delete, of the delete's partition or anywhere for a delete of an
  unpartitioned spec. Only the deletes that can reach a file read are read (of its partition, and
  newer than it), so a check since a recent snapshot reads few. A data file that lacks a delete's
  column takes its identity partition value, its initial default, or null. The keys are held in
  memory up to 512 MiB; a table past that is refused, with the advice to compact it first with an
  engine that applies them in parts. The report counts the delete files read and the rows they
  removed (`files.equality_deletes`, `rows.equality_deleted`). Checked against tables Iceberg's
  own Java writers made, their commits modelled on Flink's upsert mode: with a partition spec that
  evolved, and in format version 3 with two-column keys that older files lack a column of. Each is
  held to the rows Iceberg's own reader reads (`examples/check/verify_equality.py`, by hand; a
  copy in the tests). A merge and a compaction apply them too (below).
- **`shapeshift compact` applies equality deletes.** A table Flink writes in upsert mode collects
  an equality-delete file every commit, and `compact` refused it. It now applies them as `check`
  does, with the same code: every data file one can reach is rewritten without the rows it
  deletes, and the `replace` snapshot removes every delete file, position and equality ones. The
  table it leaves has none. The report and `--summary-json` add `equality_delete_files_removed`
  and `equality_deletes_applied` (the rows they removed that no position delete had); the snapshot
  summary adds `removed-equality-delete-files` and `removed-equality-deletes`, and its delete
  manifest lists each as an equality delete (with its `equality_ids`). A compaction now also
  writes back another engine's `int`, `float` and `timestamptz` columns as they are, reads an
  `int` or `float` column since promoted to `long` or `double`, and takes a table with an identity
  partition on one of them or a year, month, day or hour partition on a `timestamptz`. The keys
  are held within the same 512 MiB as `check`'s. Checked against tables Iceberg's own Java writers
  made, one partitioned with a migrated file and an `int` column, and one partitioned on an `int`,
  a `float` and a `timestamptz` (identity) and on another `timestamptz` (hour), with a file
  migrated without the first three, and one keyed by an `int` promoted to `long`, with deletes of
  either width reaching files of the other: the files written hold exactly the rows Iceberg's
  reader reads, Iceberg's own Java reader reads them back, and its planner reads from the
  manifests written the partitions it read before (`examples/check/verify_equality.py`, by hand; a
  copy in the tests).
- **A merge applies another engine's equality deletes.** A table Flink writes in upsert mode
  carries them, and a merge (`--merge-on`, a change feed, a sync step) refused it. It now applies
  them as `check` does, with the same code: a row one deletes is not live, so the merge neither
  matches it nor deletes it again, a key Flink deleted comes back as an insert, and a change is
  judged stale against live rows only. The deletes stay until `shapeshift compact` removes them,
  and their keys are held within the same 512 MiB, beside the key map's budget
  (`SHAPESHIFT_MERGE_MEMORY`), which a spill does not lower; a `debug` log line says how many
  delete files and keys it holds, and their bytes. A key column promoted from `int` to
  `long` is matched in a file written before the promotion, and that file's bounds prune it. A
  sync step's `deletes_since_compaction` counts both kinds of delete, and `compaction_due` follows
  the count. Checked against a table Iceberg's own Java writers made: its own reader reads exactly
  the merged rows (`examples/check/verify_equality.py`, by hand; a copy in the tests). Reference:
  SPEC §2.3 (`merge_on`), §5c.
- **Column types `int32`, `float32` and `timestamptz`.** Another engine's tables often have
  `int`, `float` and `timestamptz` columns (Flink's `INT`, `FLOAT` and `TIMESTAMP_LTZ`), and an
  append or a merge into one was refused: a spec could only write `long`, `double` and
  `timestamp`. A spec can now declare the narrower type. Each reads as its wider type does, then
  must fit: a value past `int32`'s range, or a finite one that would round to an infinity as a
  `float32`, is a bad value (`number 2147483648 out of int32 range`). A `float32` is rounded to
  the nearest `float` as it is read, so quality rules judge the value written (a rule's bound
  is rounded the same way), and one too small for a `float` is its nearest, a subnormal or
  zero; a `timestamptz` is the instant, labelled UTC. An
  `int32` or `timestamptz` column is a merge key and a change's version (`changes.order_by`); a
  `float32` is no key, as a `float64` is not. A partition buckets an `int32` or a `timestamptz`
  and truncates an `int32`, with the spec's arithmetic; a `timestamptz` is an event time for
  `max_lateness` and `check --event-time`. A spec that declares such a column `int64`, `float64`
  or `timestamp` is still refused as a type change, and the message names the type to declare.
  Inference never picks them. Checked against tables Iceberg's own Java writers made: a merge
  into one with an `int` column, and one partitioned on an `int`, a `float` and a `timestamptz`,
  is read back by Iceberg's own reader as the model's rows (`examples/check/verify_equality.py`,
  by hand; a copy in the tests). Reference: SPEC §3, §4.
- **A topic's Avro and JSON Schema records, typed by their schemas.** `source.kafka.format:
  avro` and `json-schema` read what a registry-aware serializer writes: a zero byte, the
  schema's id, then an Avro datum or a JSON document. `source.kafka.registry` names the schema
  registry (Confluent Schema Registry's API: `url`, basic auth or a bearer token from the
  environment, `ca_file`); each id is looked up once a run, and a datum reads to the values an
  Avro file's does (a schema of `bytes` alone is its payload, with no length, as the serializer
  writes it). An inferred schema takes its columns' types from the schemas the sampled
  records (those inference read and `where` kept) were written with, not from what the values
  look like: bytes are `binary`, a
  timestamp `timestamptz` (a `local-` one `timestamp`), a string stays a string, and a field
  null throughout the sample still has its type. A field a version leaves open (a union of
  several types), and every field within it, is still inferred from its values, and so is the
  whole row where a version leaves the row open. Each version adds its columns; Avro's `int`
  and `long` are both `int64`, so a version that widens a field keeps its column. With
  `registry.keys: true`, the key `metadata.key` asks for is framed too and decoded with its own
  schema's type; without it, a key is read as with `json`. A value that is not
  framed, an id the registry has not got, or an Avro datum that does not fit its schema (an
  `int` past 32 bits among them) fails the run, naming its partition and offset, as does a
  datum that decodes to more than `registry.values_per_byte` values (64 unless it says) or 16
  times as many bytes of text for each byte of it (at 64, any datum may decode to 65,536 values
  and 1 MiB). A JSON
  Schema document is not validated against its schema (a `minimum` is not checked): its values
  are coerced to the types the schema declares, and one that cannot be is a bad value, as any
  is. `--max-wait` also stops a batch before a record whose schema the registry would be asked
  for. The registry's host is asked of `--source-hosts`, a registry with a credential over
  plain HTTP fails the run unless `--insecure-source`, and no redirect is followed. A proxy
  the environment names (`HTTPS_PROXY`, `HTTP_PROXY` or `ALL_PROXY`, and `NO_PROXY`) carries
  the registry's requests, except to `localhost` or a loopback address (one this machine serves
  at another address goes through it unless `NO_PROXY` names it); one set to what is not a
  proxy URL fails the run, naming it, rather than being passed over (unless the registry is on
  this machine or `NO_PROXY` names it). Checked against datums Apache
  Avro's own Java writer framed (`shapeshift-source-kafka/tests/fixtures/registry`), shaped as
  a run shapes them. Reference: SPEC §2.9.

- **Epoch-unit transforms**: `epoch_s`, `epoch_ms`, `epoch_us` and `epoch_ns` read a count since
  the Unix epoch in that unit as the instant it is, RFC 3339 text in UTC that a `timestamp`,
  `timestamptz` or `date` column reads (`1700000000` under `epoch_s` is `2023-11-14T22:13:20Z`).
  An integer with no transform is still read as milliseconds. A number or a string holding one
  (as CSV, TSV and XML give one, `-12` or `1.5`) is read exactly, a fraction in the same unit: a
  string to a nanosecond (finer digits go to the earlier one), and a number with a fraction by
  the digits it prints as, so `1700000000.123` is `.123` to the microsecond. Anything else
  passes through. A count outside the years 1 to 9999 becomes its own text, which such a column
  refuses rather than reading it as milliseconds. Reference: SPEC §5.

- **A column's `default:`**: the value a row holds when its own is missing or null once the
  column's transform has run (`empty_to_null`'s null among them). It is coerced to the column's
  type but not transformed, and checked when the spec is read: one the type does not take fails
  there, naming the column. A present value that does not coerce is not replaced; the schema mode
  decides it, as before. Quality rules see the default, and a merge key with one matches a record
  that lacks it, so that record is replaced on the next run instead of written again beside a
  null key. Under `changes:`, a merge key or `changes.order_by` column takes no default, and the
  spec is refused: each change's key and version come from the change. Reference: SPEC §2.4.

- **A registry's Avro and JSON Schema references.** A schema whose `references` name other
  schemas is read with them, as a Protobuf file's imports already were: each by subject and
  version, once a run, of the schema's own type. An Avro schema's references define the named
  types it names but does not define, each read before the ones that name its types, whatever
  order the registry lists them in. A JSON Schema's `$ref` to another document names one of
  the references of the document it is in, by the reference's name, as written or as both
  resolve (as RFC 3986 resolves URIs) against that document's base, its `$id` or else the name
  it was reached by; a `$ref` within that document names a part of it. One to a document no
  reference gives stays open. A run keeps referenced schemas for the next schema that refers to
  them, up to 64 MiB, then reads them again; it keeps every schema its records were written
  with, at most 256 MiB of text (with an Avro or Protobuf schema's references, which its parse
  keeps a copy of, and the property names a JSON Schema's declarations keep), and past it fails,
  naming it. Reference: SPEC §2.9.

### Changed

- **The console reads only the files a spec may name** (`serve --allow-sources`). A CA
  certificate a pulled spec names (`source.kafka.tls.ca_file`, `source.kafka.registry.ca_file`,
  a database's `ca_file`) must be a file in the console's data dir, or in a directory the new
  `--allow-file DIR` names (repeatable); any other, a link or `..` out of them included, is
  refused, in the same words whether or not a file is there, and a listed path that is not a
  directory stops the console from starting. `--allow-file` is taken only with
  `--allow-sources`, and a program that starts the console through the crate (`ServeConfig`'s
  `allow_files` without `allow_sources`) is refused the same way. The console has no login, so a
  spec could otherwise have it read any file on its machine. Reference: shapeshift-serve's README.
- **An Avro file is read straight onto the tape: about 1.5× faster, the same output.** Each datum
  was built as a JSON value, written out as text and parsed onto the tape the shaper reads; it is
  now decoded onto that tape itself, no value built and no text parsed, its strings pointing into
  the block they were read from. 1M rows into Parquet by a strict spec: 1.91 s →
  1.23 s on one machine (JSON Lines: 0.97 s), memory unchanged (BENCHMARKS §7). The Parquet it
  writes is byte for byte what it wrote before (the same files shaped by release builds before
  and after).
- **A Parquet file is read straight onto the tape too: about 1.5× faster, the same output.** A
  row was built as a JSON value from its batch, written out and parsed onto the tape; it is now
  written onto the tape from the batch's columns, its strings pointing into the batch. 1M rows
  into Parquet by a strict spec: 1.73 s → 1.16 s on one machine (JSON Lines: 1.01 s), memory as
  before (BENCHMARKS §7). The Parquet it writes is byte for byte what it wrote before, checked
  the same way.

### Upgrading

- **A console whose datasets name a CA certificate outside its data dir** refuses them now: move
  the file into the data dir, or start the console with `--allow-file <its directory>`.
- **Rust 1.85, and arrow and parquet 58.** The crates build on arrow-rs and parquet 58, which
  need Rust 1.85, so the workspace's `rust-version` is 1.85 (it was 1.80); the release binary
  and image are built with stable Rust, as before. A program that links the crates and hands
  them Arrow arrays or record batches builds them with arrow 58, as the crates' types are its.
  shapeshift's own code still keeps to Rust 1.80's standard library, which clippy checks
  (`clippy.toml`).
- **An Avro file holding a value its type cannot hold is refused.** An `int` (a `date`, a
  `time-millis`) past 32 bits, or a `boolean` byte other than 0 or 1, was read as the wider
  number or as `true`; no writer that keeps to the format writes either, and a topic's datums
  are read by the same decoder, so the read now fails there.
- **The console sends a pulled source's credentials only where it is told.** With
  `--allow-sources`, a spec may name only credential variables named `SHAPESHIFT_…`, or ones
  the console is started with `--allow-env NAME` for; and a source that would send a credential
  the console holds needs `--source-hosts host[:port],…`, to which every connection is then
  held. A console that pulled with credentials in other variables, or without a host list,
  refuses those datasets until it is started with the flags (or the variables are renamed).
  `shapeshift shape` is unchanged: whoever runs it owns its environment.

- **`SourceSpec::credential_env()` lists a Kafka source's SASL variables** (`sasl.username_env`,
  `sasl.password_env`); it left them out. A program that checks the variables a spec names
  before running it now sees them.

- **A Kafka-fed table's position gains its turn.** A table written by this build records
  `{"at": {"offsets": {…}, "turn": p}}`; this build reads the plain offset map earlier builds
  wrote, but an earlier build refuses the new shape. Upgrade every writer of a table before its
  next run, and do not roll one back once this build has committed to the table (SPEC §2.9).

- **`compact`, `expire` and `relocate` label their `--metrics-file` series by table**
  (`{table="…",command="compact"}`, the table as given without a URL's credentials, as `check`
  already did). Before, every table's file carried `{command="compact"}` alone, so two tables'
  files in one textfile directory were one series twice, which node_exporter refuses. A query
  or alert that matched these series by `command` alone still matches; one that expects no
  `table` label, or sums across files, sees a series per table. The shipped alert rules name
  the table in their summaries.

- **Library users of `shapeshift-core` and `shapeshift-iceberg`:** `ShapeError` has a new
  variant, `SinceLost` (a check's `--since` snapshot the table no longer leads back to), and
  `CheckOptions` a new field, `latest` (`--since latest`). An exhaustive `match` on `ShapeError`
  needs an arm for it, and a `CheckOptions { … }` literal sets `latest: false` for what it did
  before. The CLI's JSON names the new error `since_lost`. `Exploded::reject_line` takes the
  record as a closure, called only when there is a line: pass `|| record`.
- **`ShapeError::PositionLost`** is new too (a feed's recorded position no longer held): an
  exhaustive `match` on `ShapeError` needs an arm for it. A script that read `error.kind` of a
  pulled run that failed part-way through its records as `other` now reads the engine's kind
  (`source`, `position_lost`, …), and its `error.message` is the engine's own, without the
  `read error:` before it.
- **A change-feed table's tombstones are written in a new format.** This build reads the
  `shapeshift-tombstones-v1` file 0.6 wrote, and writes `shapeshift-tombstones-v2` the next time
  a merge changes the tombstones. A 0.6 merge refuses a table once that has happened (the file
  holds no `v1` blob), so upgrade every writer of a change-feed table together, and do not roll
  one back after this build has merged into it. 0.6's appends, compactions, `expire` and
  `relocate` do not read the file, and keep it as before. The table's `statistics` entry for
  the file names its blob type as the table records it for that file, at the newest version
  recorded (a 0.6 write labels any file it carries `v1`). The first merge that rewrites a `v1`
  file decodes it whole, as a 0.6 merge did, so it needs about the memory a 0.6 merge of that
  table did; the merges after it, the new rate. To other engines the file is what it was, one
  statistics file the current snapshot names; their snapshot expiry and orphan-file cleanup
  were checked against the `v1` file and have not been run again against `v2`. As with `v1`,
  PyIceberg 0.12 refuses a change-feed table's `statistics` list over the blob type, which it
  does not know.
- **`shapeshift_iceberg::TOMBSTONES_KEY` is no longer public.** A snapshot's
  `shapeshift.tombstones` may now be empty, saying the table has no tombstones from it on (a
  resync of a table that had none), and read raw an empty key names the table's own location.
  Read a table's tombstones through `shapeshift_iceberg::table_tombstones`, which reads it so.
  (Only that key: the count, size and footer keys beside it hold numbers, and are read as
  before.)
  `SnapshotTags` gains `tombstones_none`: a caller building it as a whole literal sets it
  `false` to write as before (`true` writes that empty key, for a write that leaves the table
  none).

- **`shapeshift_core::FollowReport` gains `retention_ms`** (the feed's, from its `Head`), which a
  caller building it as a literal sets; `FollowReport::new` fills it.
- **`shapeshift_core::SeedSpec` gains `mysql`** (the seed's MySQL table, beside `postgres`) and
  `from_replica`, which a caller building it as a literal sets (`None` and `false` for a
  Postgres seed).
- **A `sync:` spec's preset must be its seed's.** A spec seeding from `seed.postgres` needs
  `changes.preset: debezium-postgres`, and one seeding from `seed.mysql` needs
  `debezium-mysql`. Before, any preset whose seed rows rank lowest passed, so a spec pairing
  `seed.postgres` with `debezium-mysql` validated, and now is refused: name the preset of the
  database the capture reads. (`flink-cdc` was refused before as now: its seed rows would take
  no version below a change's.)
- **`shapeshift_iceberg::MergeWriter::order_by` refuses an empty order.** Only a change feed
  orders a merge, and it makes the merge the feed's; a caller passing none called it for a
  plain merge, which it must not.
- **A `sync:` step is refused when its tombstones last less than its feed keeps a change.** A
  spec that ran before, with `changes.tombstone_retention` (default 7 days) shorter than its
  topic's `retention.ms` or its log's `retain`, now fails each step, writing nothing: set
  `changes.tombstone_retention` to at least the feed's (the message names the least that
  covers it) before upgrading a loop that runs it.
- **`source.postgres.horizon` refuses a table whose recorded position is not a transaction id.**
  Such a table was read without `horizon`; the run now fails at the guard rather than past it.
  Read it into a new table.
- **A resync of a table in an object store reads under the table's `resync/` too.** A table's
  own commits look for nothing new; a rebuild's (`<table>/resync/<name>`) do. On S3:
  - each write to a rebuild looks for its `metadata/adoption.json` as it opens and before its
    commit (one `HEAD` each, most often answered "not there"): `s3:GetObject` on that key, and
    `s3:ListBucket` for its 404 (403 without). A look refused fails the step before it commits;
  - each commit to a rebuild looks for its `adopted.json` just after its create:
    `s3:GetObject` on `<table>/resync/<name>/adopted.json`, and `s3:ListBucket` for its 404.
    A look refused keeps the commit and fails the step;
  - the table's prune over a log lists `<table>/resync/` and reads, for each rebuild, its
    `adopted.json`, its `metadata/adoption.json`, and its metadata or its `log-start.json`:
    `s3:ListBucket` on that prefix and `s3:GetObject` under it. A read refused leaves the log
    unpruned, and the step's report says why (`source.pruned.held.error`).

  These take two grants, to be checked apart: `s3:GetObject` under the table's prefix, and
  `s3:ListBucket`, which is granted on the bucket (for the prune, over `<table>/resync/`), not
  on the table's keys. Access to every object under the table's prefix does not give it, and
  without it a key not there is answered 403, so a look for the marker fails every write to a
  rebuild. A role scoped to the table's `metadata/` and `data/` needs `<table>/resync/` added
  to both before a resync of it starts, and before upgrading
  a loop whose table follows a log with `retain`: its prune lists `resync/` on every step,
  resync or not, and leaves the log unpruned while it may not. A rebuild is told by its key
  alone: any table directly under a directory named `resync` (`s3://bucket/resync/orders`
  too) is taken for one, and makes both looks. Upgrading such a table, give its role
  `s3:GetObject` on those two keys and `s3:ListBucket` on the bucket first, or move it: a
  look refused fails every write to it. Each adopted rebuild kept beside a table (as it must
  be, its files the table's) adds one request to that table's every prune over a log: the look
  for its record.
- **A table's prune holds its log for a rebuild in an object store only from this version on.**
  Upgrade what runs the table's own steps (its prune) before a rebuild of it in a store starts
  over a log, and do not roll it back while one runs: an earlier version sees only rebuilds on a
  disk, and may prune what such a rebuild has yet to read.
- **A rebuild's first step on a disk stages its start under a name of its own**
  (`log-start.json.<id>.tmp`) before linking it into place. An earlier version neither reads
  such a staged copy (left by a step stopped as it wrote it) as a start nor removes it. Beside a
  rebuild with a commit it is a harmless orphan, removed by this version's next step of that
  rebuild. In a rebuild with no commit yet, an earlier version takes it for a file of its own
  and refuses the rebuild's first step there: delete the copy, or the rebuild's directory
  (it holds no commit), and run the step again.
- **A rebuild's first step in an object store writes its start with a conditional create**, as
  the rebuild's commits are written; an earlier version put it over whatever was there. A store
  with conditional creates turned off (S3 with `AWS_CONDITIONAL_PUT=disabled`) refuses that
  step, saying so, as it refuses the rebuild's commits.
- **A table in a REST catalog that follows a log now prunes as a table in a store does.** Its
  prune loads the table's location from the catalog and lists `<location>/resync/` on every
  step that prunes, resync or not, where an earlier version read no rebuilds of a catalog's
  table. Its store credentials need to list that prefix and read under it (on S3,
  `s3:ListBucket` on it and `s3:GetObject` under it), as a store table's do: a read refused
  leaves the log unpruned, and the report says why (`source.pruned.held.error`).
- **A REST catalog that gives a table's location as a plain path now holds that table's log.**
  A location that is a path on this machine (`/warehouse/ns/t`), not a URL (`file:/…`,
  `s3://…`), is refused by the prune over the log, which then leaves the log unpruned and says
  why (`source.pruned.held.error`), as it is by `sync --into` and `sync adopt`. An earlier
  version pruned such a log without reading the table's rebuilds. Have the catalog give its
  tables' locations as URLs.
- **A compaction reads a column of a file with no field ids by the table's name mapping.** In a
  table with `schema.name-mapping.default`, a field the mapping does not name is read from such
  a file as null, as Iceberg's readers read it, where an earlier version took the file's column
  of the field's current name; a required one refuses the compaction, naming the file and the
  field. A table whose mapping leaves out a field such files hold: add the field's names to the
  mapping before compacting it.
- **A table 0.6 appended or merged onto after another engine's equality deletes** says
  `total-equality-deletes: 0` in that snapshot's summary, and counts those deletes in
  `total-position-deletes`. This version carries the count it finds, so the miscount lasts until
  a compaction, which removes every delete. The total of the two, and so a sync step's
  `deletes_since_compaction`, is right either way. Run `shapeshift compact` to set the counts
  right at once.
- **For library users, `ColumnSpec` has a field `default`, and `Transform` four variants.** A
  `ColumnSpec` written as a struct literal sets `default: None`, and a `match` on `Transform` that
  names every variant adds `EpochS`, `EpochMs`, `EpochUs` and `EpochNs` (or uses
  `Transform::as_str`). A spec file is unchanged: `default` is optional.

### Fixed

- **`sync verify` reads a table with a `timestamptz` column.** It stopped with `Invalid timezone
  "UTC"` on any such table, before comparing a row. A `timestamptz` in the key is still refused,
  as it was.

- **A CA certificate file that does not parse is refused without quoting it.** Kafka's TLS
  (`source.kafka.tls.ca_file`), the Postgres source and the MySQL source passed on the PEM
  parser's own words, which can quote a line of the file; each now says the file is not PEM
  certificates, as the schema registry's already did. A read of the file that fails (a
  directory named as one, say) keeps the system's words. A MySQL CA with no PEM in it is still
  read as one DER certificate.
- **A catalog `add-files` run no longer refuses a name mapping written again in other JSON.**
  The re-check before the commit compared the property's text, so another writer's same
  mapping with other spacing or key order refused the run (exit 75); it now compares the JSON
  it holds. Reference: SPEC §7f.
- **A damaged Parquet input is an error naming its column, not a panic.** A list's or a map's
  offsets past their items, or a dictionary key past its values, were read as indexes, which a
  damaged file could put out of range; both are now refused as the input's error, as any value
  with no reading is.
- **`add-files` records no null count where a file's footer claims more nulls than a count can
  hold.** Summed over the row groups, such counts wrapped to a wrong number (or stopped a debug
  build); the file's null count is now not known, as where a row group gives none.
- **A local table reads a file recorded as a local `file:` URL** (`file:///p`, or `file:/p` as
  Spark records one) at the path it names, rather than looking for a file of that name.
- **A run recorded to a tape compares the sides' schema registries as the run itself does**
  (`shapeshift-transition`, `tape`). A recorded side now passes on `subject`,
  `resolves_schemas` and `lists_subjects`, and the tape holds their answers. Before, a run
  through a tape, and its replay, compared no subjects, and counted a schema id the new side
  lacks as unresolved rather than as a finding. A tape is now of version 3; one of version 2 is
  still read, its sides answering as sides without a registry, as when it was made.
  `Recorder::side` returns a `Result`: it writes the side's answers before the first call.
- **A console connector's spool is cut back to its last whole line when the console starts.** A
  post the console was writing when it stopped (never acknowledged) could leave half a line, and
  the next post ran on from it into one line that no batch could read.
- **A change feed ordered by `changes.order_by` whose run reads no change** (its source caught
  up) no longer fails as "a plain merge" against the table's recorded order: it commits as the
  feed's merge.
- **A pulled source without `merge_on` kept only its last run's rows.** This affects a
  source that reads on from the table's position into an Iceberg table:
  - a Kafka topic;
  - a database with a `cursor` (`strict: true`, since a `lookback` already needs `merge_on`);
  - an endpoint with `incremental`.
  Each such run read only what was new since the last, then replaced the table with it. The
  position had moved past the earlier rows, so they were never read again. A run with nothing
  new left the table empty. Such a run now adds to the table. A run with nothing new writes in
  the table's own columns and leaves its rows as they are. A pull without a position re-reads
  everything each run, and still replaces the table.
- **`inspect` of a path that is not there names the path**, not a bare "No such file or
  directory".
- **`compact` or `expire` of a catalog's `<namespace>.<name>` without `--catalog`** says the
  flag is needed, not only that the directory has no `metadata/version-hint.text`.
- **A broken quality rule whose policy is `error` says "quality" once**:
  `quality rule broken: record 2: rule …`, not `… record 2: quality: rule …`.
- **A pulled run whose table's position moved while it read commits nothing.** An incremental
  run (a topic, a database's table) resumes from the position its table records; if another
  writer commits a different one before this run's commit (a resync's adoption, another run),
  this run's rows, read from the old position, would have landed on a table that no longer
  records it. It now exits 75, writing nothing, to be run again. (The check reads the table's
  metadata once more before the commit: on an object store or a catalog, one more request.)
- **A local commit whose metadata file could not be removed after a failed write keeps the
  files it names.** On a file system without hard links a commit makes its metadata file, then
  writes it; when that write or its sync failed, the commit removed its manifests and manifest
  list and left the metadata file, which a reader could take for the table's, naming files
  gone. It now removes that file. When it cannot, it keeps its manifests (the file may name
  them) and says which file is left: whole, whether the version is published cannot be told;
  part-written, the table cannot be read past it until it is removed by hand.
- **A sync step's tombstones last as long as its feed keeps a change, or it is refused.** A
  change read again for a key deleted before it is refused only while the key's tombstone
  lasts, so a step whose `changes.tombstone_retention` (default 7 days) is shorter than the
  topic's `retention.ms` (read with its head) or the log's `retain` now writes nothing and
  names the least retention that covers it. A feed kept for good is held to nothing.
- **`source.postgres.horizon` fails closed on a position it cannot compare.** A table's position
  that is not a transaction id, or a horizon that does not read as one, stops the run instead
  of skipping the check that a restored or moved database would otherwise pass. A server older
  than Postgres 13 is refused by its version, and a table with no index that starts with its
  `xid8` column is said in the run's log (each run then reads the whole table).
- **A connector's signed ids sent early by the cap are counted, per connector.** The console's
  log says which connector, and how many, once a minute.
- **A prune that reads a rebuild as its first commit lands holds for it.** The prune reads a
  rebuild's commit and, with none, its start; the rebuild's next step removes the start once a
  commit names its position. A prune whose two reads crossed that commit and that step found
  neither, held for nothing, and could delete what the rebuild had yet to read. Finding neither,
  it now reads the rebuild's commit again, on a disk and in a store. SPEC §5c.
- **A rebuild's first step that stops as it stages its start leaves no copy.** The start is
  written under a name of its own and then linked into place. A write or sync of it that failed
  (a full disk, say) left that copy beside the rebuild until the next step cleared it; the step
  now removes it before it stops.
- **A catalog commit whose answer was lost, its table made again meanwhile, keeps its files.**
  Loaded again, the catalog's table by that name was another (another `table-uuid`), and the
  commit was taken as refused: its files were deleted (an append's data files, an adoption's
  manifests, tombstone file and marker), though the table it was sent to, renamed or dropped
  with its files kept, may hold it. It is now an outcome that cannot be told: nothing is
  deleted, nothing sent again, and the error says the table is another now. A run again of an
  adoption whose own commit is refused by such a table keeps the earlier attempt's marker too.
- **A compaction keeps the partition value of a file that left its partition column out.** A
  file migrated into a table (from Hive, whose files keep their partition values in directory
  names) often has no column for an identity partition field. A compaction rewrote its rows
  with that column null, though Iceberg's readers read the value the file's manifest entry
  records, and refused it outright when the column was required. It now writes that value, as
  `check` and Iceberg's readers read it; so does `sync verify`'s read of the table's rows.
- **A compaction finds a column of a file written with no field ids by the name mapping.** In
  a file imported from Hive (no field ids), a compaction found a column only by its current
  name, so one renamed since the import, which the table's name mapping records, was rewritten
  as nulls; and in a file with ids, it took a column of the same name but another id (one
  dropped and added again) for the field. It now places each column as `check` and Iceberg's
  readers do: by id, else the partition value, else, in a file with no ids, by the names the
  mapping gives (or the current name, with no mapping). So does `sync verify`'s read.
- **A `double` column's bounds put `-0.0` before `0.0`.** A data file that held both recorded
  whichever came first as both its lower and its upper bound, where Iceberg's spec orders
  `-0.0` first, so a reader that prunes on `x = -0.0` could skip the file. The bounds now
  follow IEEE 754's total order, as the spec has them.
- **A snapshot onto a table with equality deletes counts them apart.** An append or a merge onto a
  table another engine had written equality deletes into recorded `total-equality-deletes` as 0,
  and counted those deletes in `total-position-deletes`. Each snapshot now carries its prior's
  equality-delete count, and counts the rest of its delete manifests' deletes as position deletes.
  A prior count past what the manifests hold (another writer's summary gone wrong) is warned of on
  stderr, and taken as all of them; so is a prior summary that does not count them at all, whose
  deletes are then all counted as position deletes. A table an earlier version wrote such a
  snapshot onto keeps the count it wrote (the two totals still add up to every delete) until a
  compaction, which removes them all.
- **A merge matches a row in a file migrated without its partition columns.** A file migrated
  into a table (from Hive, say) often leaves out its identity partition's columns, whose values
  its manifest entry records. A merge keyed on such a column took the file for one that predates
  it, with every key null, and skipped it: the merged row was written beside the one it should
  have replaced. It now takes the column's value from the file's partition, as Iceberg's readers
  do. A table merged into this way holds both rows: merge them again, or remove the older with
  another engine.

### Known limitations

- **`sync verify --no-keys` keeps keys out of the report, not out of the source's reach.** To
  confirm a difference, the second read asks the source for it by its key, an `extra`'s
  included: a key the table holds and the source did not return. A source that logs statements
  with their parameters records that key. A warning on stderr says so before it is sent, the
  report's `extra_keys_sent` counts it, and no flag skips that read.

## [0.6.0] - 2026-11-29

Cut from 0.6.0-rc.1, unchanged but for the version: what follows is what the release candidate
held. The image is tagged `0.6.0` and `latest`. What is under [Unreleased] above came after the
candidate, and is 0.7's.

### Upgrading

Specs and command lines that worked in 0.5 work unchanged. What to know before upgrading:

- **Every writer of a `changes:` table must be 0.6 or later.** 0.5 knows nothing of tombstones
  and cannot be made to refuse a table that has them:
  - a 0.5 **merge** into such a table ignores them, so a late change can bring a deleted row back;
  - a 0.5 append or compaction is harmless while the snapshot that names the tombstones stays in
    the history (0.6 finds them on the nearest ancestor that names them);
  - a 0.5 **`expire`** can remove that snapshot. 0.6 finds tombstones only through the snapshot
    summaries, so a later merge then finds none, and a late change can bring a deleted row back.
    The tombstone file itself is left behind, read by nothing; the next 0.6 expiry removes it.
    Run `expire` on a `changes:` table with 0.6 only.

  From 0.6 the guard exists: a `changes:` table carries the property
  `shapeshift.changes.format = 1`, and a binary that does not know the value refuses to write the
  table, naming the version it needs.
- **A pulled source's position lives in the snapshot summary** (`shapeshift.source.http`,
  `shapeshift.source.mysql`, `shapeshift.source.postgres`) and is carried forward by every later
  snapshot shapeshift writes. A tool that rewrites snapshots without their summary resets it: the
  next run starts again from the source's first record.
- **A run that fails before its commit now removes what it wrote** to an Iceberg table's
  directory: its data files, and the directory itself when the run made it. 0.5 left them, as
  files no snapshot named. A table that was already there keeps every file it had.
- **The lean binary and image** gain the CSV, TSV and XML readers, `convert`, change feeds,
  `--metrics-file` and `shapeshift mcp` (6.03 MiB, from 5.18 MiB; [BENCHMARKS](./BENCHMARKS.md)).
  The pulled sources, the console, object storage and zstd stay behind features (`http`,
  `mysql`, `postgres`, `serve`, `object_store`, `zstd`), so the lean binary still links no
  network client and no database driver.

For code that embeds the crates:

- `DatasetSpec` gained `changes: Option<ChangesSpec>`; `SourceSpec` gained `csv`, `xml`,
  `http`, `mysql` and `postgres` (each an `Option`); `OutputSpec` gained `apply:
  Option<ApplyMode>`. A struct literal needs them, or `..Default::default()`.
- `SourceFormat` gained `Csv`, `Tsv` and `Xml`, and `expire`'s `FileKind` gained `Statistics`:
  an exhaustive `match` needs the new arms.
- `MergeSummary` gained `keys_deleted`, `rows_deleted`, `changes_stale`, `order_by` and
  `tombstones_written`, `_retired`, `_trimmed`, `_live`; `ExpireSummary` gained
  `statistics_files_deleted`; `MetadataBuild` gained `snapshot_id: Option<i64>`.
- `Sink` gained `set_source_position`, with a default that refuses: a sink that does not
  record a position cannot take an incremental source. `IcebergSink` and the object-store sink
  record it.

### Added

- **`shapeshift mcp`**: shapeshift's tools for an AI agent, over the Model Context Protocol on
  stdio, in the default binary. Read-only. Local mode (`--root`) offers infer, validate a spec,
  convert a sample, inspect, a table's history and a preview, on files under the root; console
  mode (`--console`) offers a running console's runs, datasets, Overview, alerts, connectors,
  catalog and tables. No tool takes a URL or a credential; paths stay under the root (links
  included); results read from data are marked and capped; calls are limited and logged. The
  spec reference is a resource, and three prompts are offered. `--root` is always named;
  `--console` takes an IP address or `localhost`, never a hostname (a lookup has no deadline).
  `docs/MCP.md` lists it all.
- **Monitoring, ready made** (`docs/METRICS.md`, `docs/monitoring/`): a Grafana dashboard for
  runs, the console, connectors and sources, and Prometheus alert rules (plain and as a
  `PrometheusRule`) for a failing run, a stale dataset, the Overview, a connector backed up and
  a source behind; the rules pass `promtool check rules`.
- **`serve --metrics-addr <addr>`**: the console's metrics at `GET /metrics` on a listener of
  its own, in the Prometheus text format. Runs by dataset, way and outcome, with their
  durations and rows; datasets' last success and freshness window; what the Overview lists;
  alert incidents and deliveries; connectors' posts, records, spools and batch runs; pulls
  and their positions; requests by listener. Off unless given; nothing is sent anywhere.
- **`--metrics-file <path>`** on `shape`, `compact`, `expire` and `relocate`: on exit, the run's
  numbers in the Prometheus text format, written whole, for node_exporter's textfile
  collector or any file scraper. Exit status, end time, the last success time (carried over by
  a failed run), duration, `shape`'s row and byte counts, and a pulled source's new and
  re-read records and its position's time. Off unless given; nothing is sent anywhere.
- **Postgres source (`source.postgres`, `shape --from postgres://…`).** MySQL's twin, with the
  same fields and position rules: a query naming `:cursor` or a table by `--watermark` and its
  primary key. Each run reads one snapshot in a read-only transaction through a server-side
  portal, so a run that stops at its bound fetches no more; types map as SPEC §2.8 says
  (numeric exactly, as text; timestamps as UTC; jsonb as JSON; a uuid key is a tiebreak).
  The password comes from `SHAPESHIFT_POSTGRES_PASSWORD`; TLS off this machine. Behind the
  CLI's `postgres` feature (the new crate `shapeshift-source-postgres`, over rustls); the
  console pulls it too.

- **Sources in the console.** A dataset's input may be a source its spec names (`source.http`,
  `source.mysql` or `source.postgres`) instead of a file; **Run now** pulls from the position its table records
  and commits the new position with the rows. The dataset page shows what it reads, the
  position, and what the last pull read; a run's line says how many records were new. In
  builds with the CLI's `http`, `mysql` or `postgres` feature (with `serve`), and only when the
  console is started with `--allow-sources`: a spec names a host and the environment variables
  whose values it sends there, and the console has no login.

- **SOAP sources (`source.http.soap`).** A SOAP 1.1 or 1.2 service is an HTTP source: each
  request POSTs an envelope shapeshift builds around `soap.body_template`, whose `{{name}}`
  placeholders take the request's parameters (the incremental lower bound, the page or offset)
  XML-escaped; `action` sets `SOAPAction`; `username_env` and `password_env` add a WS-Security
  username token, sent to the service's own origin only. The response is read as XML from
  `source.xml.record`, incrementally by the same position rules, and a `Fault` (on a 500 or a
  200) fails the run at once, naming its fault code and string, without retries.

- **MySQL source (`source.mysql`, `shape --from mysql://…`).** A query (`--query`, naming
  `:cursor`) or a table (`--source-table`, by `--watermark` and its primary key), read
  incrementally by the same position rules as the HTTP source, its position kept in the
  snapshot as `shapeshift.source.mysql`. A table's primary key, when it is one integer or temporal
  column, is the tiebreak, so a bounded run stops inside a group of any size and the next
  resumes there (a composite or text key orders the rows but is no tiebreak, nor is a key that
  is the cursor itself or under `strict`). Each run reads one consistent
  snapshot in a read-only transaction; rows stream (a million at flat memory), and a run that
  stops early ends the server's read. Types map as SPEC §2.7 says (DECIMAL as an exact string,
  DATETIME/TIMESTAMP as UTC timestamps, TINYINT(1) as boolean, JSON as JSON; binary columns are
  refused, naming the cast). Soft deletes work through `changes:`; hard deletes need a change
  feed. The password comes from `SHAPESHIFT_MYSQL_PASSWORD` (or `_FILE`), never the URL; TLS
  off this machine unless `--insecure-source`, with `ca_file` for a private CA. Behind the CLI's
  `mysql` feature (the new crate `shapeshift-source-mysql`, pure Rust over rustls).

- **HTTP source (`source.http`, `shape --from <url>`).** A REST endpoint, read a page at a time:
  credentials from environment variables (`bearer_env`, `basic_env`, `header_env`,
  `query_env`), a record path, five paging styles (a next link in the body, the `Link` header,
  page numbers, offsets, a cursor token), JSON, JSON Lines, CSV, TSV or XML bodies, and retries
  on 429 and 5xx that honour `Retry-After`. With `incremental` it reads only what is new since
  the position the table records in its snapshot (`shapeshift.source.http`), committed with
  the rows: no state file, and a failed run lands nothing twice. `--max-records`,
  `--max-pages` and `--max-wait` bound a run, counting new records only, and a loop of bounded
  runs always reaches the end (`docs/SPEC.md` §2.6 states the seven rules, including what a
  late record needs). Credentials go only to the URL's own origin, never over plain http to
  another machine without `--insecure-source`, and appear in no message. Behind the CLI's
  `http` feature (the new crate `shapeshift-source-http`, on the rustls client the console
  already links); the default binary is unchanged.

- **Change feeds (`changes:`).** A spec can read a feed of inserts, updates and deletes: which
  field says what happened (`op`, with its values per kind), where the row is (`row`), where a
  delete's key is (`key_from`), and which output columns version a change (`order_by`). With
  `output.apply: upsert` (the default, on `merge_on`) the table keeps the current state: a
  delete removes the key's row with a position delete, and with `order_by` the newest change to
  a key wins whatever order it arrives in, while one not newer than the key's live row is
  counted stale and changes nothing (so a replayed feed is harmless). A table records its order
  and refuses merges ordered another way. `apply: changelog` appends every change with an `_op`
  column instead. A column whose path starts with `$` reads the envelope (`$.source.ts_ms`). The
  report and `--summary-json` gain `changes`, `rows.deleted`, `rows.stale` and `rows.skipped`.
  Checked against DuckDB with random out-of-order feeds, flat and as Debezium envelopes
  (`examples/changes/verify_duckdb.py`). Command line only for now: the console refuses
  `changes:`.

- **Change-feed presets.** `changes.preset: debezium-postgres`, `debezium-mysql` or `flink-cdc`
  fills in the op values, the row, where a delete's key is and the order, and adds the version
  columns (`cdc_lsn`; or `cdc_file`, `cdc_pos`, `cdc_row`; and `cdc_ts_ms`). Checked against
  real Debezium feeds from Postgres 16 and MySQL 8, shuffled into four writes: the table matched
  the database, and a replay changed nothing (`examples/changes/debezium/`).
  A row the connector read from the table as it stood (`op: r`, its initial and incremental
  snapshots) is older than every change: it takes the lowest version (`cdc_lsn` 0; an empty
  `cdc_file` with position 0), so writes need not stop while a snapshot is taken. On Postgres a
  transaction open across the snapshot commits after it with lower LSNs, and its updates and
  deletes used to lose to the snapshot rows, unreported. Kept as a test on feeds captured
  from real databases with such a transaction open (`examples/changes/debezium/handoff/`).

- **Tombstones.** With `order_by`, a delete is remembered once its row is gone, so a late or
  replayed change for a deleted key is stale rather than bringing the row back. Kept for
  `changes.tombstone_retention` (default 7 days) in one Puffin file under `metadata/`, named by
  every snapshot and in the table's `statistics` list: appends, compaction, `expire`,
  `relocate` and REST catalog commits (`set-statistics`, `remove-statistics`) all carry it.
  The table records the format of its change-feed state (`shapeshift.changes.format`), and a
  build that finds a newer one refuses to write. shapeshift 0.5 does not know tombstones:
  every writer of a change-feed table must be 0.6 or later. `expire` reports tombstone files
  it deleted (`deleted.statistics_files`).

- **CSV, TSV and XML sources.** `source.format` takes `csv`, `tsv` and `xml`, with their options
  in `source.csv` (header, columns, delimiter, quote, null values, and whether plain numbers and
  booleans are typed) and `source.xml` (`record`, the element that is one record). They stream
  with bounded RAM like the JSON formats (2M CSV rows shaped in 17 MB), and a row or record that
  does not parse is counted and sidecarred with its line. An XML document that is not well formed
  fails the run, since nothing after the break can be read. XML refuses a document type
  declaration, so no external entity is read; namespace prefixes are dropped (in the record path
  too), attributes become `@name` and text beside them `#text`. Every command that reads an input takes `--format csv|tsv|xml`, and
  `--delimiter`, `--no-header`, `--columns`, `--all-strings` and `--xml-record` when there is no
  spec; `infer` writes them into the spec. `shapeshift-json` gains `open_source`, `CsvReader`,
  `XmlReader` and `OwnedTape`.

- **`shapeshift convert`.** Any input format to JSON Lines, to a file (written whole once the input
  is read, so a failed run leaves nothing) or standard output. A record that does not parse stops it,
  naming its line, unless `--skip-bad`; `--limit` stops early.

- **`shapeshift serve`: Catalog.** `serve --catalog <uri>` (with `--warehouse`,
  `--insecure-catalog`, and the catalog's credentials from the environment as for
  `shape --catalog`) lists a REST catalog's namespaces, nested ones included, and their tables,
  following its pages, and shows a table's history from the metadata the catalog loads, with
  snippets to read it from DuckDB, Spark and PyIceberg. Read-only: it creates, commits and
  registers nothing (with client credentials, getting a token is a POST to the token endpoint).
  A listing is kept for 30 s (Refresh lists again), stops after 2 minutes, and says when it shows
  only the first 1000 namespaces. In a build with `object_store`. `shapeshift-objstore` gains
  `browse_catalog` and `catalog_table_metadata`.

- **`shapeshift serve`: Datasets and an Overview.** A dataset is a spec with a name, kept in
  the data dir (`datasets/<name>.json`): the file it reads, how it lands (Parquet, or an
  Iceberg table it appends to by default), and an optional freshness window. **Run now** runs
  it in the console, through the same code as the Shape form, one run of a dataset at a time
  (a second request gets 409). Its page lists its runs, the latest run's rejected rows and
  snippets to read what it landed. The **Overview**, now the first page, counts datasets, runs
  and tables and lists what needs a look: a dataset whose latest run failed (`run_failed`),
  lost a race to another writer (`run_conflict`, exit 75), or had no successful run within its
  freshness window (`table_stale`). There is still no scheduler and no queue.
- **`shapeshift serve`: Alerts.** A rule picks a condition (`run_failed`, `run_conflict`,
  `table_stale`, or `rejects_over` with a threshold of rejected rows), every dataset or one,
  and the targets to tell. Each dataset that meets it is an incident, which notifies once when it
  opens and once when it resolves. One resolved by hand stays quiet until its condition clears.
  A target is a webhook URL: JSON with a `text` field (Slack, Teams or a paging service take it
  as is) and the details under `shapeshift`, with a Test button and its last delivery shown.
  Rules run after every run and once a minute. HTTPS goes through rustls with Mozilla's roots
  bundled, so delivery needs no CA store on the box. Rules, targets and incidents are
  `alerts.json` in the data dir, owner-only on Unix; a webhook URL is never shown after it is
  saved, and is not encrypted. The `serve` build now links ring (C), for that TLS.
- **`shapeshift serve`: push connectors.** `--ingest-addr` starts a second listener that serves
  `POST /v1/ingest/<connector>` and nothing else. A connector has its own token (`ssi_…`,
  shown once, kept as a SHA-256) and feeds one Iceberg dataset. A post is NDJSON, a JSON array
  of objects or one object, up to 4 MiB, taken whole or refused (400 names the line). A retry
  that names itself (`Idempotency-Key`, `ce-id`, `x-dagron-event-id`) with the same id and
  the same body is taken once; each connector remembers its last 4096 such posts, in memory, so
  a restart forgets them. Records are
  synced to the connector's spool before the `202`, sealed into a batch at `flush_bytes` or
  `flush_seconds`, and landed by the dataset as a run (`via: connector`). A batch that fails
  is kept and tried again; each batch has its own run id in the snapshot, so one run again after
  it landed adds nothing. Past four times `flush_bytes` waiting, posts get `503` with
  `Retry-After`. The ingest listener speaks plain HTTP: off loopback, put a TLS-terminating
  proxy in front of it.

### Fixed

- **A MySQL source over TLS panicked** in a build that also has `object_store` (such as
  `--features object_store,http,mysql,postgres`): two TLS providers were linked
  and the MySQL client found no default (`Could not automatically determine the process-level
  CryptoProvider`). The source installs ring, the provider it is built for, unless the process
  chose one. Postgres and HTTP sources were not affected.
- **A Postgres connection error names its cause**: `postgres: invalid configuration: password
  missing`, with the variable to set, instead of `invalid configuration`; a certificate no
  trusted CA signed names `source.postgres.ca_file`.
- **A run that fails before its commit leaves nothing in an Iceberg table's directory**: the
  data files it had flushed are removed, and so is a table directory the run made (a strict
  coercion, `drift.policy: error` and a source error all failed this way). A table that was
  already there keeps every file it had.
- `cost` prints `$0.00`, not `$-0.00`, for a loss under a cent.
- SPEC §2.1 lists the `drift` block.

## [0.5.0] - 2026-11-26

### Upgrading

Specs and command lines that worked in 0.4 work unchanged. Two things are new to look for:
`output.path` may now be left out when `output.catalog` names the table (without either,
validation reports it instead of the parser), and `--summary-json` gains `output.catalog`.

- `OutputSpec` gained `catalog: Option<CatalogSpec>`; a struct literal needs `catalog: None`.
  `CatalogSpec` gained `warehouse: Option<String>`.
- `shapeshift-objstore`'s catalog functions (`ObjectStoreIcebergSink::create_in_catalog`,
  `create_merge_in_catalog`, `find_run_in_catalog`, `compact_in_catalog`, `expire_in_catalog`)
  take a `&CatalogConnection` (URI, warehouse, `CatalogAuth`) where they took the URI;
  `CatalogConnection::new(uri)` is the old behaviour, and `CatalogAuth::from_env()` reads the
  credentials the CLI uses. `--summary-json` gains `output.catalog.warehouse`, and `warehouse`
  for `compact` and `expire`.
- `SinkSummary` gained `rebases` (0 for every sink but a catalog commit) and
  `earlier_attempt`; a struct literal needs them, or `..Default::default()`.
- `MetadataBuild` gained `tags: SnapshotTags` (`SnapshotTags::default()` records only the
  version), and `metadata::{MetadataInput, AppendInput}` gained `tags: &SnapshotTags`.
- A moved table's paths resolve through `Anchors` (`Anchors::of(&metadata)`):
  `LocalTableFiles::new` and `StoreFiles::open` take them where they took the `location`, and
  `LocalTableFiles::resolve` returns a `Result`; `plan_expiry` takes `&Anchors` after the table;
  `current_manifest_list_key` takes only the metadata. `IcebergInfo` gained `location` and
  `moved`.
- Every snapshot shapeshift writes now carries `shapeshift.version` in its summary (an
  ordinary summary property; readers show it and ignore it).
- The console's `POST /api/inspect` returns an Iceberg table's `current_snapshot_id` as a
  string, like every other snapshot id its API returns (it was a JSON number).
- `shapeshift-objstore` depends on `reqwest` directly: the same version and features
  `object_store` already links, so no crate is added to the object-store build.
- `DatasetSpec` gained `filter: Option<String>` (the spec's `where`); a struct literal needs
  `filter: None`. `PushOutcome` gained `Filtered`, so a `match` on it needs that arm, and
  `RunReport` gained `rows_filtered` and `filter`. `DatasetSpec::decode` reads a spec without
  validating it, for a caller that changes it first.
- **A record nested more than 512 levels deep** (objects and arrays together) is now a parse
  error: counted in `parse_errors=`, sidecarred, and skipped, as an unparseable line is. Nothing
  real nests that deep. `MAX_RECORD_DEPTH` is the limit.
- A path has at most as many segments as a record may nest (512, `MAX_PATH_SEGMENTS`). A
  column's `from:` path longer than that is refused when the spec loads, and so is a `where`
  path. A longer path could never resolve, and the drift tracker handled paths recursively, so
  a long enough one (a spec's text alone, sent to `serve`) aborted the process.
- `--summary-json` for `shape` gains `rows.filtered` (0 without a filter) and `where`
  (null without one). The text report adds `filtered=` only when the run has a `where`.
- `ManifestFileEntry` gained `partitions: Option<Vec<FieldSummary>>` (the manifest's partition
  summaries; `ManifestFileEntry::added` sets `None`), and is `PartialEq`; a struct literal needs
  the field. The manifest lists shapeshift writes carry the optional `partitions` field (null
  for its own manifests), which every Iceberg reader accepts.
- `shapeshift-iceberg` depends on `miniz_oxide` (pure Rust, with `adler2`) to inflate
  `deflate` manifests, and on `snap` directly (parquet already linked it). The lean binary
  stays free of C code.
- A write onto an existing table of format version 1 or 3 is now refused before anything is
  written (it used to fail late, or graft version 2 snapshots onto it).

### Added

- **Commits through an Iceberg REST catalog.** `shape … --catalog <uri> --table
  <namespace>.<name>` (or `output.catalog: { uri, table }` in a spec, with no `path`) writes to
  a table the catalog names, in a build with the `object_store` feature. The catalog decides
  the table's location (any store the object-store build writes to, or a local `file:` path)
  and is the commit point: the run asks it to add its snapshot only if the table is still the
  one it loaded and `main` has not moved (`assert-table-uuid`, `assert-ref-snapshot-id`). A
  table the catalog lacks is created empty, with the run's schema and partitioning, in a
  namespace that must exist; a table that already holds data needs `--append`. Added columns
  travel in the same commit (`add-schema`, asserting the schema and last field id they evolved
  from).
- **`shapeshift relocate` (S2).** A table copied or moved to a new place (any tool: `cp -r`, `aws s3
  sync`) is re-anchored there, so any Iceberg reader opens it with no flag, and a copy reads its own
  files rather than the original's. One new metadata version names a rewritten manifest list and
  manifest for each one that named a moved file (transcoded: decoded against its own schema and
  written back with every field another engine wrote kept), and a rewritten position delete file for
  each one whose rows name a moved data file (paths replaced, rows re-sorted; its size, bounds,
  column sizes and split offsets recorded anew). Data files are never touched, every snapshot is
  kept, nothing is overwritten (the commit guard; exit 75), and the superseded files are removed
  after the commit. Every file a snapshot reads is checked against one listing first: an incomplete
  copy is refused, naming what is missing, before anything is written. A move keeps the
  `table-uuid`; when a table still answers where this one was written, or that cannot be checked, it
  asks for `--moved` or `--copy` (a new `table-uuid`). `--dry-run` and `--summary-json`; local
  tables and object stores (`relocate_table`, `relocate_iceberg`, `plan_relocation`). Running it
  again does nothing. Checked by `verify_duckdb.py` after every scenario on local paths, `file://`
  and S3 (a moved table fails DuckDB's default read until relocated, then reads every snapshot;
  merges go on; moved, written to and moved again; a copy gets its own identity while the original
  reads as before) and by `verify_foreign.py` (a table PyIceberg and shapeshift wrote, relocated,
  read and appended to by PyIceberg, its partition summaries intact); a build that skips the
  delete-file rewrite is caught by deleted rows coming back. The docs no longer say a REST catalog
  re-anchors a moved table: none does.
- **`relocate --catalog <uri> --table <namespace>.<name>` (S2, R3).** After relocating, the table's
  metadata file is registered with the REST catalog (`POST …/register`), and `shape`, `compact` and
  `expire` then write through the catalog onto it, a local table at its plain path included (the
  catalog write path opens an absolute path as `file://`). A name the catalog already has is never
  overwritten: the same metadata file again is already done, so a run that relocated but failed to
  register is repeated, and so is a later version of it written through the catalog since (its
  metadata log names the file); any other table is refused, this one at its old place included. `--warehouse`, `--insecure-catalog` and the
  environment's credentials work as for `shape --catalog`; a dry run registers nothing. A
  `--catalog` URI that carries `user:password@` is refused before anything runs, a dry run
  included, since the URI is printed. A catalog's table at an `s3a://` or `s3n://` location
  (Spark's spellings, which a relocation keeps) now opens as S3 for `shape`, `compact` and
  `expire` through the catalog.
  `--summary-json` gains `metadata` and `catalog`. Checked against a stand-in catalog and, in CI,
  against Iceberg's reference REST fixture (plain path, `file://`, S3).
- **Catalog credentials, from the environment (S1).** A catalog that asks for credentials gets a
  bearer token from `SHAPESHIFT_CATALOG_TOKEN`, or OAuth2 client credentials from
  `SHAPESHIFT_CATALOG_CREDENTIAL` (`client_id:client_secret`), exchanged with the
  `client_credentials` grant at the catalog's `{uri}/v1/oauth/tokens` (or
  `SHAPESHIFT_CATALOG_OAUTH2_SERVER_URI`), scope `catalog` unless `SHAPESHIFT_CATALOG_SCOPE` says
  otherwise (`PRINCIPAL_ROLE:ALL` for Polaris). The token is fetched again once nine tenths of its
  life have passed. `--warehouse` (or `output.catalog.warehouse`) is sent as `?warehouse=` with `GET
  /v1/config`, for catalogs that hold several (Polaris, Lakekeeper); `shape`, `compact` and `expire`
  take it. Credentials never come from a spec: a `token:` there is refused with where it goes
  instead. A 401 or 403 names the variable to set, or says the one set was refused. No token or
  secret appears in an error, a log or `--summary-json`: a token endpoint's refusal is reported by
  status and a known OAuth error code only, and a catalog URI or token endpoint carrying
  `user:password@` is refused. Credentials are not sent over plain `http://` to another machine
  unless the run passes `--insecure-catalog` (a compose network; warned about, and never set by a
  variable or a spec); without credentials plain http is fine, and a catalog or token endpoint on
  this machine is never reached through an `HTTP_PROXY`. `expires_in` is read as a number or a
  numeric string, as some providers send it, and counted from before the token was asked for.
  Checked against a stand-in catalog that demands a token, issues short-lived ones and refuses
  expired ones; six mutants (a token never refreshed, a commit sent without one, a token request
  that follows a 307 and so re-sends the secret to its target, credentials sent over plain http, a
  loopback catalog reached through the proxy, `--insecure-catalog` ignored) are caught.
- **A commit's outcome is settled, never guessed.** A 409 is a refusal: exit 75, the run's
  files removed. A 5xx, a timeout or a dropped connection can hide a commit that landed, so the
  table is loaded again: this run's snapshot in it means committed; `main` moved elsewhere
  means refused (75, files removed); `main` unmoved without it means the commit may still be
  applied: the same commit is sent again (up to 3 times; every copy asserts the same head and
  adds the same snapshot, so at most one can apply), and if that never settles it, the run
  fails with an ordinary error that leaves its files in place. A copy that is refused is
  checked against the table, since the first attempt may have landed after all. A create
  whose answer was lost is settled the same way, by loading the table.
- **Appends retry instead of exiting 75.** An append the catalog refuses because another
  writer committed first is built again on the new head and committed again, up to 16 times,
  with a short random pause between: its data files are reused, and only its small manifest
  and manifest list are written again (the refused attempt's are removed). A table whose
  schema, partitioning, location or identity changed meanwhile is not rebased onto: that run
  still exits 75. Against Apache Iceberg's reference REST server, 12 writers starting
  together three times over all committed (up to 5 rebases each); without rebasing, 24 of 30
  runs of a 6-writer race exited 75.
- **Merge, compaction and expiry through the catalog.** `shape --catalog … --merge-on <key>`
  upserts into the catalog's table (creating it if the catalog has none), and `compact
  --catalog <uri> <namespace>.<name>` and `expire --catalog <uri> <namespace>.<name>` maintain
  it. A merge's delete files and a compaction's rewritten files go to the table's location like
  an append's, and their snapshot is committed with the same requirements. An expiry commits
  `remove-snapshots`, asserting `main` and every other branch and tag where it found them (it
  keeps the snapshots they point at), and deletes the files only the expired snapshots read once
  the catalog has taken it. None of the three is rebuilt when another writer commits first, since
  each was planned against the head it loaded: they exit 75, with nothing published and a merge's
  or compaction's files removed. A lost answer is settled by loading the table, as for an append;
  an expiry whose outcome stays unknown deletes nothing. A merge that cannot read a file because
  another writer moved `main` meanwhile (a compaction and an expiry remove files) exits 75 too.
- **Row filter `where`.** A spec's `where:` (or `shape --where`) names the source records the
  run takes, so one spec can take one kind of record out of a mixed stream: `where:
  record_type = 'gate'`. The expression is a subset of SQL's `WHERE` (`=`, `!=`, `<`, `<=`, `>`,
  `>=`, `in`, `not in`, `is [not] null`, `and`, `or`, `not`, single-quoted strings) over the paths
  `from:` takes, with SQL's three-valued logic. It is tested on the source record before
  shaping: a record it does not keep is counted as filtered (`filtered=` in the report,
  `rows.filtered` in `--summary-json`), never rejected, never seen by drift detection or
  inference, and a strict spec no longer aborts on another kind's row. The fields it reads are
  not reported as drift. A comparison of different kinds (`status = '500'` against a number) is
  never true, and the run counts and describes it. Mistakes are refused when the spec loads,
  naming the character and what to write instead (`==`, `<>`, `= null`, …). `infer --where`
  samples only the kept records and writes the filter into the spec. CI holds it to DuckDB's
  answer for the same text (`examples/where/verify_duckdb.py`, 300 generated expressions); it
  costs 2–5% on a run that keeps every row (BENCHMARKS).
- `shapeshift-core`: `Predicate` (parse, `test`, `explain_mismatch`), `Tested`,
  `MAX_WHERE_BYTES`, `FilterReport`, `Shaper::with_where` and `Shaper::filter_report`.
- **Writing into tables other engines made.** Manifests and manifest lists compressed with
  Avro `deflate` (Iceberg's `gzip`, the default of Iceberg's Java writers and of PyIceberg) or
  `snappy` are read; manifest lists are read by the schema they carry, so other engines'
  extra fields (`partitions`, `key_metadata`) and v1's field names read right, and the partition
  summaries are kept on every manifest carried into a new snapshot. Appending to, merging into,
  compacting and expiring a table PyIceberg made all work, with PyIceberg writing to it in
  between; DuckDB and PyIceberg read exactly the expected rows after every step
  (`examples/merge/verify_foreign.py`, in CI). Merging into or compacting a table whose data
  files are zstd (PyIceberg's and Java's default) needs `--features zstd`, and the lean build
  says so instead of "Disabled feature at compile time". `zstandard` manifests, encrypted
  manifests and format version 1 and 3 tables are refused by name.
- **Run ids: a retry never appends twice.** `shape --run-id <id>` names the run, for an
  orchestrator that may start it more than once (a retry, or another worker taking over from
  one that went quiet while it may still be running). The id is recorded in the snapshot
  (`shapeshift.run-id`), and checked three times: before anything is read (a run the table
  already holds is reported as done, with its snapshot, and nothing is written); when the sink
  finishes (an attempt that began after the run committed keeps nothing); and whenever a commit
  is refused (the snapshot that won may be an earlier attempt of the same run: then that is the
  run's commit, and this attempt's files are removed instead of rebased, refused or appended
  again). Local tables, tables in object stores and tables in a REST catalog. Against Apache
  Iceberg's reference REST server, 20 runs started as 4 concurrent attempts each, beside one
  another, landed exactly once each (60 attempts found an earlier one), late retries of every
  run read nothing, and DuckDB read each run's rows once. Parquet output refuses `--run-id`.
- Snapshot summaries record `shapeshift.version`, and `shapeshift.rebases` when a catalog append
  was rebuilt before it landed.
- **`shapeshift serve` shows what happened.** A **Runs** view lists every run the console
  started, drawn as its phases with its outcome (committed, conflict 75, failed 1) and counts,
  kept in `runs.jsonl` in the data dir; each run's id is recorded in the snapshot it commits.
  A **Tables** view reads a local table's history from its own metadata: every snapshot an
  event (append, overwrite, replace), schema changes, expiries (expired snapshots stay listed,
  marked), rows and files in and out, and the data files after each snapshot, each linked to
  the run that wrote it. New endpoints `GET /api/runs`, `GET /api/tables`, `POST /api/table`.
  The console now takes the look of the product site (its palette, square ruled panels, mono
  headings, a light theme), and lays out on a phone.
- `shapeshift-iceberg`: `table_events` (a table's history as events, from its current and
  earlier metadata), `TableEvent`, `EventCounts`, `Writer`, `SchemaChange`, `RemovedSnapshot`,
  and `read_local_history`.
- `--summary-json`: `run_id` (or null), and `table.earlier_attempt` (true when an earlier attempt
  of the run had committed `table.snapshot_id`; `version` and `metadata` are then null).
- `--summary-json`: `output.catalog` (`{uri, table}`, or null), and `table.rebases`. For a
  catalog commit `table` is present with `version` null (the catalog numbers its own metadata
  files), `metadata` the file the catalog wrote, and `rebases` how many times the append was
  built again onto a newer head (0 everywhere else). The text report says so too. `compact` and
  `expire` report `catalog` (the `--catalog` URI, or null), with `version` null for a catalog
  commit.
- `shapeshift-iceberg`: `TableIdent`, `catalog_commit`, `create_table_request`,
  `judge_reload`, `main_snapshot`, `rebase_blocked`. `PartitionDataFile` and `Stats` are
  `Clone`. For merge, compaction and expiry: `CatalogCommit` carries a `CommitEffect`
  (`AddsSnapshot` or `RemovesSnapshots`) and judges itself (`CatalogCommit::judge`), with
  `expiry_commit` and `judge_removal`. `shapeshift-objstore`:
  `ObjectStoreIcebergSink::create_in_catalog`, `ObjectStoreIcebergSink::create_merge_in_catalog`,
  `compact_in_catalog` and `expire_in_catalog`.
- Run ids in the crates: `shapeshift-iceberg` has `SnapshotTags`, `RunSnapshot`,
  `snapshot_of_run`, `validate_run_id`, `find_run_local`, `run_in`, `earlier_attempt_summary`,
  the `RUN_ID_KEY` / `VERSION_KEY` / `REBASES_KEY` names, and `IcebergSink::set_run_id`;
  `shapeshift-objstore` has `ObjectStoreIcebergSink::set_run_id`, `find_run` and
  `find_run_in_catalog`.

### Removed

- **The console's Cost page** and its `POST /api/cost`. Pricing a run is a one-off question,
  not part of shaping: `shapeshift cost` stays on the CLI, and the website has the same
  arithmetic as [a calculator](https://shapeshift.mancube.net/#cost).

### Fixed

- **A table moved, written to and moved again could no longer be merged into or compacted.** A
  write into a moved table records its files under the new directory and keeps the old
  `location`, so the table holds paths written at two places; only paths under `location` were
  re-anchored, and after a second move a merge or a compaction failed with "No such file". Every
  reader now resolves a path under any directory the table has been written at (its
  `location`, and the directory of every manifest list and logged metadata file) at the same
  key where the table is now, cut on a path-component boundary (`orders-archive/` is no longer
  taken for `orders/`); a recorded path that climbs out of the table (`..`) is refused.
  `expire` deletes the files written at every one of those places as the table's own: a copy's
  expired files are deleted in the copy (never the original's), where they used to be counted
  as outside the table and left behind. `inspect` now says when a table has moved, and a write
  into a moved table warns, since other engines' default readers still look for its files at
  the recorded place (0.5 S2, phase R1).
- **A deeply nested record crashed the run.** One line nested some tens of thousands of levels
  deep (a few thousand on a 2 MiB thread, as serve's workers have) overflowed the stack and
  aborted the whole process, instead of being reported as a bad line. Building the record,
  converting it, inferring from it and freeing it all recurse once per level. The readers now
  refuse a record past 512 levels before any of that runs, as a parse error the rest of the run
  survives. The check does not show in a run's time (BENCHMARKS, "The nesting limit").
- **Console: an Iceberg table's snapshot id read wrong in Inspect.** A 64-bit id sent as a JSON
  number lost its last digits in the browser (`…521819` shown as `…521800`), the id an engine's
  time travel needs. It is sent as a string now.
- **Console: the spec editor showed settings the run would not use.** The console's controls
  (dataset, source and output format, compression; the path is managed) win over the spec, but
  an inferred spec still said `format: parquet` after Output was set to Iceberg. The editor now
  follows the controls, after Infer and as they change.
- **An `object_store` build on a system without CA certificates** (an image on `scratch`,
  distroless-static or a slim base) failed every catalog and object-store call with only
  "builder error". It now says that no CA certificates were found, that they are needed even for
  plain http, and to install `ca-certificates` or point `SSL_CERT_FILE` at a PEM bundle. Any other
  client that cannot start shows its whole cause, not only "builder error".
- **`shapeshift serve` in a build without the console** said "unrecognized subcommand" and
  suggested `expire`. It now says the release binary and image are the lean build and how to
  build the console, and exits 2.
- A snapshot appended onto a table with no snapshot yet (`current-snapshot-id: -1`, as a
  catalog writes a table it created empty) recorded `parent-snapshot-id: -1`; it now records
  no parent.

## [0.4.0] - 2026-11-24

### Upgrading

YAML/JSON specs are unchanged. The CLI changes in two places: a run refused by the commit
guard exits 75, and a write without `--append` onto an existing table lands as its next
version. Its text reports are unchanged; scripts that parse them can move to
`--summary-json`. The rest affects Rust embedders.

- `ManifestEntry` gained `value_counts` and `null_counts` (read back so a rewritten
  manifest keeps every statistic), and `SnapshotCounts` gained the `removed_*` counts and
  `replace`; build either with `..Default::default()` where you can.
- A new snapshot no longer carries forward a manifest with no live file in it (the
  record a compaction leaves of the delete files it removed).
- **`ShapeError` gained `Conflict`** (the commit guard refused a commit; safe to retry).
  An exhaustive `match` on `ShapeError` needs an arm for it. `MetadataArtifacts` gained
  `version`, `MetadataBuild` gained `replaces` (`None` unless a fresh table replaces an
  existing one), and `ExpireCommit` gained `version`. An object-store caller that
  persists `MetadataArtifacts` itself must now create the metadata file only if absent
  (`PutMode::Create`) to keep the guard.
- **`TableFiles` now requires `Sync`** (several threads read through it at once) and
  gained `readers()`, how many files to read at once (default 1). `StoreFiles::new(store,
  base_key, location)` is now `StoreFiles::open(url, location)`: it builds an HTTP client of
  its own that only its own runtime drives. (A pooled keep-alive connection belongs to the
  runtime that opened it; reused from another runtime while that one is idle, its request
  is never sent and waits for the client's timeout.)
- `SinkSummary` gained `table_version` and `snapshot_id` (what a table sink committed;
  `None` for Parquet), and `CompactSummary` and `ExpireSummary` gained `version` (the
  table version committed). Struct literals need the new fields; the latter two derive
  `Default`.
- **CLI: a run refused by the commit guard exits with status 75** (`EX_TEMPFAIL`), not 1.
- **A write without `--append` onto an existing table** now commits a fresh table as the
  table's next version, instead of rewriting `v1.metadata.json` in place. Readers see the
  same result; nothing is overwritten. A table that 0.3 or earlier rewrote that way can
  carry older `v2…` files that do not continue from its `v1`; they are ignored on read,
  and the next write reports them with the steps to move them aside.

### Added

- **A table write can say where its rows came from, in each data file's footer.**
  `IcebergSink::set_footer` (and `PartitionedWriter::set_footer`, `IcebergDataWriter::set_footer`)
  takes a `FileFooter`: a function from a file's row count to key-value pairs, which every data
  file the write produces carries in its Parquet footer, made as that file closes. Any Parquet
  reader sees them. A merge's delete files carry none, and a compaction writes its new files
  without them: a compacted file holds rows of many writes. Nothing changes for a write that
  does not set one.
- **Compactions read ahead of their writer, and a small file is one request.** A compaction read
  every file it rewrites — footer, then each row group — one request after another. Up to 8
  readers (`SHAPESHIFT_READERS` overrides; local tables use up to 4) now each take the next file
  and fetch it ahead of the one writer, which still writes the rows in table order, so the files
  written are the same; about 16 MiB of fetched bytes waits for it (the row group it needs next is
  always fetched). A column chunk the footer's read already holds is not fetched again: that read
  takes a file's last 64 KiB, so a smaller file is one request, for merges too. **Measured**
  through `s3_proxy.py` at 20 ms per request on a 336-file partitioned table: compact 54.5 s →
  6.8 s (1,473 requests → 769), merge 11.8 s → 6.4 s (1,374 → 718); unpartitioned, compact
  3.29 s → 1.24 s. Peak RSS unchanged on those tables; up to 16 MiB more with big files (a
  19 MiB file: 31.9 → 44.1 MiB locally).
- **Object-store writes: one request per file, 8 in flight, and bulk deletes.** A table write
  uploaded every data and delete file as a multipart upload (create, part, complete) one after
  another. A file that fits in a part (8 MiB) is now one `PUT`, and the data files, delete files,
  manifests and manifest list go up 8 at a time — at most 16 MiB of file bytes in memory, what one
  multipart upload held before — then the guarded metadata file. A Parquet `--output` under 8 MiB
  is one `PUT` too. Expiry hands every key to the store's many-delete call (S3: one
  `DeleteObjects` request per thousand keys) and retries what it did not confirm one by one.
  **Measured** through `s3_proxy.py` at 20 ms per request on a 336-file partitioned table: append
  3.12 → 0.50 s, merge 18.2 → 12.7 s, expire of 771 files 58.5 → 5.2 s (773 requests → 3); peak RSS
  unchanged.
- **Merges read an object-store table several files at a time, and without `HEAD`s.** A
  merge waited on the store once per request: for every manifest, delete file and data file it
  read, one after another. The manifests, the delete files and the data files to scan are now
  each read 8 at a time (`SHAPESHIFT_READERS` overrides; local tables use up to 4), and every
  result is used in table order, so the delete files are the same whichever read finishes
  first. A file is opened at the size its manifest records, so its footer is the first request
  (a wrong recorded size costs one size lookup, then reads at the true one). **Measured**
  through a proxy adding 20 ms to every request (see BENCHMARKS): a merge into a 21-file table
  9.31 s → 1.84 s with 41 fewer requests; into a 336-file partitioned table 116.5 s → 18.0 s.
  Same rows replaced, same peak RSS. Compaction reads its manifests and delete files through
  the same pool, and expiry's planning its manifest lists and manifests (each once, however
  many snapshots carry it; the plan is the same whatever the reader count): expiring 771
  files of the 336-file table 5.11 s → 1.02 s, its plan 4.97 s → 0.87 s. CI's S3 checks now run through
  `examples/merge/s3_proxy.py`, which keeps connections open as S3 does (the S3 mock closes
  them, which once hid a compaction that stalled 30 s on a reused connection), and the
  DuckDB model-check fails any run that had to retry a request.
- **`--summary-json` on `shape`, `compact` and `expire`.** stdout carries one JSON
  document on one line in place of the text report: for `shape` the row counts, the
  rejects sidecar, the table version, snapshot and metadata file committed, and the merge
  and drift summaries; for `compact` and `expire` their counts and the version committed
  (null when there was nothing to do). A failed run prints
  `{"ok": false, "error": {"kind", "message"}}` instead, with the exit status unchanged —
  75 and `kind: "conflict"` when the commit guard refused it. Snapshot ids are strings (they
  overflow a double); every document carries `summary_version: 1`, which only a renamed,
  removed or redefined field bumps. **Verified** beyond its CLI tests: the DuckDB
  model-check now runs every write with it and fails when a summary disagrees with the table
  (the snapshot it names is not the newest, a merge's key counts differ from the model, an
  expiry names other snapshots than the ones that went — each caught with a deliberately
  wrong summary), and `race_writers.py` fails unless the versions concurrent runs report are
  1..N, each claimed by exactly one run.
- **The commit guard: concurrent writers can no longer lose each other's snapshots.**
  A commit creates `metadata/v{N+1}.metadata.json` only if no other writer has — locally a
  temp file hard-linked into place (which refuses to replace), on S3/GCS/Azure a
  conditional put (`If-None-Match: *`). Of two writers that built on the same version,
  the second gets `ShapeError::Conflict` (CLI exit 75), having removed every file it
  staged; running it again builds on the winner. An object-store commit that errors is
  checked against the stored metadata first — a 5xx or timeout can hide a put that landed —
  so a write never takes back files its own committed snapshot names; when the outcome
  stays unknown, its files are left in place. A write that fails because a compaction
  and an expiry removed the files it was reading is reported the same way. The hint is
  replaced atomically (temp + rename) after the commit and never moved backwards, and
  readers and writers follow committed versions past a stale hint — but only true
  successors, whose `metadata-log` names the version before. `append`, `--merge-on`,
  `compact` and `expire` are all guarded. **Verified** by
  [`examples/merge/race_writers.py`](./examples/merge/race_writers.py): writers merging
  into one table while a janitor compacts and expires it, retrying on exit 75 — DuckDB
  reads exactly what every writer's last round says, on local disk, `file://` and S3
  (moto honours `If-None-Match`), across seeds with up to 6 writers and 200 retries. The
  same race on a build without the guard lost 400-odd of ~580 rows whose writers had
  exited 0, and some runs crashed reading a half-written version hint. 6 crate tests (a
  two-writer race; merges racing a compaction and an expiry; a stale hint; a leftover
  file; a rewrite without `--append`), each guard rule shown to fail without it.
- **`shapeshift expire <table>`: let old snapshots go, and the files only they read.**
  Every commit keeps the table's whole history on disk, and a compaction keeps its inputs
  for the snapshots before it. `expire` drops the snapshots older than `--older-than`
  (default `5d`, Iceberg's own; `s`/`m`/`h`/`d`/`w`), except the current one, any a ref
  names, and the newest `--retain-last` (default 1) of the current history. It publishes
  the shorter history first, then deletes every manifest list, manifest, data and delete
  file only the expired snapshots referenced — never a file a retained snapshot reads as
  live, and never one whose path is outside the table's location (a copied table can name
  the original's files; those are counted and left). `--dry-run` reports and changes
  nothing. Works on object-store URLs too (`shapeshift_objstore::expire_iceberg`; the
  library entry points are `expire_table` and `plan_expiry`). Old `metadata.json` files are
  kept. **Verified**: the DuckDB model-check expires after every compaction, keeping the
  newest 1-3 snapshots, and time-travels every snapshot before it goes and every one left
  after, on local, `file://` and S3 (moto); a build that deletes files a retained snapshot
  needs fails it on a missing manifest. **Measured**: 30 merges and a compaction left a
  1M-row table at 27.1 MiB in 190 files; one expiry (0.01 s) brought it to 10.3 MiB in 38.
- **`shapeshift compact <table>`: apply every delete and pack small files, in one
  snapshot.** Every merge leaves a table more expensive to read: one more data file, one
  more delete file every reader must apply, one more manifest. Compaction rewrites
  **every data file that carries a delete** without its deleted rows, so afterwards the
  table has **no delete files**, and packs **small files** together per partition into
  files of up to `--target-file-size` (default `512MiB`, Iceberg's own; `0` only applies
  deletes). The commit is one Iceberg **`replace`** snapshot whose manifest list names a
  **single data manifest**: the files it wrote (ADDED), the ones it kept (EXISTING, with
  the sequence numbers they were first committed with), and the ones it removed
  (DELETED), plus a manifest recording the delete files it removed. Earlier snapshots are
  untouched, so time travel reads exactly what it did. Columns a file predates (additive
  schema evolution) are written as null. Nothing to do commits nothing. Reads go through
  the same seam as a merge, so `compact s3://…` (with `--features object_store`) runs the
  same code; the library entry points are `compact_table` and
  `shapeshift_objstore::compact_iceberg`.
  **Verified against DuckDB 2.0**: the model-check now compacts after every second merge
  and after the last, at a random target (pack everything, deletes only, or 16 KiB bins),
  and requires the same rows, no live delete file, merges that keep working on the
  compacted files, and time travel to every snapshot before and after — on local,
  `file://` and S3 (moto) tables. A build that kept the deleted rows fails it at the
  first compaction. **Measured**: after 30 daily merges into a 1M-row table, a DuckDB
  scan took 71 ms (31 data files, 30 delete files, 61 manifests); after a 0.7 s
  compaction that peaked at 23 MiB, 9 ms (7 ms before any merge), and the next merge
  0.15 s instead of 0.28 s.

### Fixed

- **A failed object-store upload no longer leaves the files already sent behind.** A write
  whose upload fails, or whose commit the guard refuses, removes every object it put.

## [0.3.0] - 2026-10-28

### Upgrading

Only Rust embedders are affected; YAML/JSON specs and the CLI are unchanged unless you
opt into the new flag.

- `SinkSummary` gained `merge: Option<MergeSummary>`, and `OutputSpec` gained
  `merge_on` (serde-defaulted, so specs on disk still parse). Struct literals need
  `merge: None` / `merge_on: Vec::new()`.
- `IcebergInfo` gained `total_position_deletes`, `MetadataBuild` gained `delete_files`,
  and `MetadataArtifacts` gained `delete_manifest` — an object-store caller of
  `build_metadata_artifacts` must persist it before the manifest list.
- **`current_data_files` now errors on a table that has delete files.** Listing a merged
  table's data files alone would resurrect the rows its deletes removed; use the new
  `current_scan_files`, which returns each data file with its deleted positions.

### Added

- **Upsert into an Iceberg table: `--merge-on <cols>` / `output.merge_on`.** Each row
  written replaces any row already in the table with the same key, so a source with
  updates — a daily snapshot, a change feed reshaped to JSONL — lands once per key instead
  of once per version. Within one write a repeated key keeps its **last** occurrence. A
  row with a null key is appended and matches nothing (SQL `MERGE` semantics), and the
  run warns about it. Composite keys (`--merge-on region,id`) work, the merge creates the
  table if there is none, and it composes with partitioning (a key may move between
  partitions) and with additive schema evolution.
  It is **merge-on-read**: the delta is appended as new data files, and the rows it
  supersedes are removed with Iceberg v2 **position deletes** — one small
  `(file_path, pos)` Parquet file per partition that lost rows, in a delete manifest. No
  existing data file is rewritten. Finding the superseded rows reads only the **key
  columns** of existing files, and a file whose manifest key bounds rule out every
  incoming key is never opened. A row already deleted by an earlier merge is neither
  matched nor deleted twice, so the delete counts stay exact.
  The run prints what the merge did — keys updated vs inserted, prior rows replaced,
  duplicates dropped, null-key rows, files scanned vs pruned — and embedders read it as
  `SinkSummary.merge`. `inspect` reports `live-records` once a table has deletes.
  **Verified against DuckDB 2.0's `iceberg_scan`** by
  [`examples/merge/verify_duckdb.py`](./examples/merge/verify_duckdb.py): six randomized
  scenarios (unpartitioned; identity partitions with keys moving between them; hidden
  partitions with a composite key; files of many row groups; climbing keys that prune;
  files past 64 KiB with a composite key whose columns are adjacent and delete files of
  tens of thousands of rows, read back by the next merge),
  each checked against a plain-Python model after every merge and time-travelled to every
  snapshot — with a negative control (`--append` in place of the merge fails it). Measured
  on one machine (see [BENCHMARKS.md §7](./BENCHMARKS.md#7-performance-measured)): a
  100,000-row delta with 50,000 updates merges into a 1M-row table in **0.37 s** against
  **0.14 s** to append it, peak RSS 33 MiB against 14 MiB; when the updates touch only
  the newest rows of a 10-file table, 9 of the 10 files are pruned (0.24 s).
  Single writer, like `--append`. Delete files accumulate until a compaction command
  exists — `inspect` shows how many rows they hide. The local console (`serve`) merges
  too when a submitted spec sets `output.merge_on`, and its inspect reports live rows.
- **Merge into an object-store table** (`--merge-on` with an `s3://` / `gs://` / `az://` /
  `file://` `--output`, in a build with `--features object_store`). Same semantics and the
  same code as a local merge: only the source of the bytes differs. The existing table
  is read with as few requests as the work allows: the manifests and delete files whole,
  and for each data file the merge must scan one `HEAD`, one ranged `GET` for the
  footer, and then **one ranged `GET` per row group for the key columns' chunks only** —
  never the other columns, and never a request per page. The delete files are staged
  and uploaded with the data files, before the manifest that lists them, so the
  snapshot still becomes visible only when `version-hint.text` lands last.
  **Verified over the S3 protocol**: `verify_duckdb.py --tables s3://…` runs all six
  scenarios against an S3-compatible server (moto), with DuckDB reading the tables back
  through `httpfs`, time travel included; the negative control fails there too. A merge
  into a 1M-row, 20-row-group table sent exactly 1 `HEAD` + 21 ranged `GET`s for the
  existing data file. How much of the file those GETs carry depends on how wide the table
  is: 6.0 of 8.7 MB on that narrow benchmark table (unique `int64` ids barely compress;
  its other columns are near-constant), under a quarter on a table with one wide column.
  `inspect <url>` reports the live row count.
- **`TableFiles`** (`shapeshift-iceberg`): the read seam a merge goes through —
  whole-file reads, sizes, and byte ranges of a table's existing files —
  with `LocalTableFiles` (local disk) and `StoreFiles` (`shapeshift-objstore`). The merge
  write path is `MergeWriter`, shared by both sinks; `ObjectStoreIcebergSink::create_merge`
  is the object-store constructor.
- **`current_scan_files`** (`shapeshift-iceberg`): a table's live data files, each with
  the positions its delete files remove — what a reader needs to return exactly the live
  rows.

### Changed

- **Manifests are read against the schema they carry.** The manifest reader used to
  assume shapeshift's unpartitioned byte layout; it now parses the Avro schema in each
  manifest's own header and decodes against it, so a partition tuple reads correctly for
  any partition spec. `current_data_files` therefore lists a **partitioned** table's
  committed files exactly, where it used to report a mismatch and leave the caller to scan
  the directory. A compressed manifest (another engine's `deflate`) is refused by name
  rather than misread.
- Snapshot summaries count data and delete files apart, as the Iceberg spec's keys do:
  `total-records` is every row in a live data file, `total-position-deletes` the rows
  deleted out of them, and a snapshot that deletes rows is an `overwrite`.

## [0.2.0] - 2026-09-12

### Upgrading from 0.1.x

Three changes can break an existing setup; everything else is additive.

- **Drift detection is on by default.** `drift.policy` defaults to `warn`: every `shape` run now
  prints a drift summary and writes `<output>.drift.json` beside its output. The rows written are
  identical to 0.1.x. To keep the old behaviour exactly, set `drift.policy: ignore` in the spec or
  pass `--on-drift ignore`.
- **Unknown spec keys are rejected.** A spec with a misspelled or extra key (`colums:`) used to
  run on pure inference and report success; it now fails, naming the key, its line, and the valid
  names. Fix the key.
- **Library: `RunReport` changed.** It gained a public `drift` field and no longer derives `Eq`.
  Code that builds a `RunReport` with a struct literal, or compares reports with `Eq`, needs
  updating. `Shaper::new` and `Shaper::push(&value)` are unchanged.

### Added

- **`json-array` input parses onto a tape too, and doubles on the shipped binary.** The array
  reader already framed each element into a reusable buffer, exactly as the line reader framed
  lines — so the framing was factored out of the `Value` iterator (one implementation of the
  array's state machine, shared by both readers, the same split JSONL uses) and a
  `TapeJsonArrayReader` built on it. A new `TapeSource` trait keeps the shape loop to one tape
  path instead of one per input format. Streaming, the element scanner, and the error semantics
  are untouched: a bad element is still recoverable and still reports its 1-based element index,
  a malformed array is still reported once and ends iteration. Measured on one machine, 1M rows
  → Parquet, three interleaved reps, median: **151,268 → 308,298 rows/s (+103.8%) on musl**,
  318,094 → 436,462 (+37.2%) on glibc, peak RSS unmoved. That leaves `json-array` at **93.5% of
  JSONL's rate on musl**, against 46% before. Output is byte-identical — the same Parquet md5 as
  the JSONL framing of the same records, on both targets.
- **`shapeshift-core` reads records through a `Record` trait.** The engine only ever *reads* a
  record, so it no longer names a concrete type to do it. **The `serde_json::Value` contract is
  unchanged** — `&Value` implements the trait, `Shaper::push(&value)` behaves exactly as before,
  and `core` still names no parser. This is what let a second, cheaper record model exist beside
  the first rather than replace it. Both run the same coercion code, and a conformance test
  asserts the two answer identically on every accessor.
- **`shapeshift-json/examples/parsebench.rs`** — the parse-cost measurement behind the change,
  runnable on your own data and against either allocator.

- **`--pipeline` — overlap encoding a row group with shaping the next one.** Finished row
  groups are handed to a writer thread, so Parquet encoding and Snappy compression stop
  taking turns with shaping on one core. The output is byte-identical with it on or off.
  Measured on one machine, 1M rows → Parquet: **+13.5% on a glibc build** (226,947 →
  257,628 rows/s; **+16.4%** over the 8M-row sweep, with peak RSS *falling* 138.5 → 61.5
  MiB), and **−5.3% on musl**, whose malloc takes a single global lock so a second
  allocating thread contends rather than scales. *(That made the default `auto` — on,
  except on musl. The tape reader below removed the contention, and the default is now on
  everywhere; see the Changed entry.)* `--pipeline on|off` overrides it either way. Memory stays bounded
  by the row group (at most two batches at once), and the thread is spawned lazily on the
  *second* row group so small runs and the ~3 ms cold start are untouched.
  See [`BENCHMARKS.md` §7](./BENCHMARKS.md#7-performance-measured), which also records the
  discarded first design — putting the *source* on the far thread and passing
  `serde_json::Value`s measured **~2× slower** on both targets — and the standing
  finding that parsing alone is **6.2× slower on musl than glibc**, which is what bounds
  further threading.

- **Standard input (`-i -`).** A shape composes in a pipeline now —
  `producer | shapeshift shape -i - -o out.parquet` — the usual shell convention, on `shape`,
  `infer`, and `cost`. Previously `-i -` failed with `opening -: No such file or directory`,
  and the only documented pipe recipe (`-i /dev/stdin`) was the data-loss bug fixed below.

- **Schema drift detection and mitigation (`drift` in the spec, `--on-drift` on the CLI).** A spec is
  written once per source *shape*, but sources move — and until now two kinds of movement passed
  **silently**: a field the spec has no column for (its values were never selected; nothing counted,
  nothing sidecarred) and a value that stopped coercing in an *optional* column under the lenient
  policy (written as null, uncounted). Both showed `rows_in == rows_out` and looked like a clean run.
  They are now detected per record and reported: for each drifted path, how many rows carried it, the
  record it first appeared in, example values, and the type inference would give it — i.e. the
  `columns:` block to paste into the spec to keep it. `shape` prints a summary and writes the full
  report to `<output>.drift.json`; the console returns it on `/api/shape` and renders it; embedders
  read `RunReport.drift` / `Shaper::drift_report()`.
  Five policies decide what a drift *does*: `ignore` (v0.1 behaviour, no detection),
  **`warn` (the new default** — count and report; the rows written are identical to `ignore`),
  `rescue` (a `json` catch-all column, appended after every real column so enabling it is an additive
  Iceberg schema change, holding whatever the row would have lost), `quarantine` (a drifted row is
  rejected into the existing reject sidecar, so the table holds only exactly-on-schema rows), and
  `error` (fail the run at the first event — and since a failed run never finalizes its sink, there
  is no footer-less Parquet file or new Iceberg metadata to half-consume).
  Detection is bounded like the rest of the engine (at most 1,000 distinct paths and
  `drift.max_examples` values per path, then the report says `truncated`) and measured: **~6% of wall
  time on a clean 1M-row run, peak RSS unchanged** — see [BENCHMARKS.md §7](./BENCHMARKS.md). A
  column merely *absent* from a record is deliberately not tracked; that loss is already visible as a
  null in the output.

### Fixed

- **The `json-array` reader built an owned `String` of every element before parsing**, so the
  raw text would be available if the parse failed — while the JSONL reader had been switched to
  a scratch copy precisely so the raw line is materialized only on the error path. The array
  reader now does the same. On glibc this measured as nothing (one small alloc/free against a
  3.2 µs row budget); it is corrected for consistency with the path it was modelled on.

- **A piped source shaped only its inference sample, and reported success.** `shape` read the
  input twice — once to sample for inference, once to shape it. That is harmless for a regular
  file and destroys any non-seekable input, because the sampling pass consumes bytes the shaping
  pass never sees. Piping 2,000 records through `-i /dev/stdin` (the recipe
  `examples/catalog-demos/02` gave) shaped **542** of them and exited **0** — `rows_in` simply
  reported the truncated count, so nothing looked wrong. The source is now read **once**: the
  head is sampled for inference and chained back in front of the remainder, so a pipe shapes
  exactly what a file would. Parse errors met while sampling ride along in the prefix, so they
  are still counted and sidecarred with their original line numbers. This also drops a redundant
  re-parse of the first `infer_sample` records from every inferred run.
- **An unknown key in a spec was silently ignored.** `colums:` (the classic typo) parsed cleanly
  and the run proceeded on pure inference — every type pin, `required` flag, and transform
  silently not applied, reported as a clean run. The spec model now rejects unknown fields with
  the offending key, its line, and the list of valid names.

### Changed

- **JSONL parses onto a reusable tape instead of building a `serde_json::Value` per record
  — ~1.7× faster shaping on the shipped binary.** The record model was a tree of small heap
  allocations, built and discarded for every row; that was the largest remaining cost, and it
  fell hardest on the musl-static build, whose allocator takes one global lock. The JSONL
  reader now parses onto a flat simd-json tape, reused between records, whose strings point
  back into the read buffer — nothing is allocated per record in the steady state. Measured on
  one machine, 1M rows → Parquet, three interleaved reps, median: **143,557 → 241,211 rows/s
  (+68.0%) on musl**, 238,817 → 351,486 (+47.2%) on glibc. Over the 8M-row sweep the shipped
  binary now does **273,495 rows/s**, against 144,745 before and 121,185 before any of this
  release's performance work. Peak RSS is unchanged and the flat-RSS check still passes;
  `json-array` input followed shortly after (below).
- **The `--pipeline` default is now on everywhere.** It was off on musl because a second
  allocating thread contended on that allocator's global lock. The tape reader removed the
  allocation, and with it the contention: the same A/B now reads **+10.0% on musl** and +22.3%
  on glibc. The earlier reasoning was not wrong; its premise is gone.

- **~26% faster shaping, same output, same bounded RAM.** Three per-row allocations that did no
  work are gone: the column's dotted path is compiled to segments once instead of being re-split
  every row; coercion reads the record by reference (`Cell::Str` holds a `Cow`) instead of cloning
  every selected value, so a string, date, timestamp, or json column no longer copies bytes it
  only reads; and `JsonlReader` no longer materializes each line's raw text for the error path on
  rows that parse fine. Measured on one machine (Xeon 2.80GHz, 4 cores), 1M rows, three
  interleaved A/B reps, median: **119,276 → 150,815 rows/s** on the shipped musl-static binary
  (glibc: 172,706 → 227,508). Peak RSS is unchanged (marginally lower) and the flat-RSS check
  still passes; the shaped Parquet is byte-identical to the previous binary's on both the Parquet
  and Iceberg paths. See [`BENCHMARKS.md` §7](./BENCHMARKS.md#7-performance-measured).

- `RunReport` gained a `drift` field (and dropped its `Eq` derive, which a report carrying JSON
  example values cannot have). `Shaper::new` is unchanged and does no drift work; `Shaper::from_spec`
  honours the spec's `drift` block, and `Shaper::with_drift` is the explicit constructor.

## [0.1.2] - 2026-07-18

### Fixed

- **Object-store multipart uploads no longer fail with `EntityTooSmall`.** The S3
  writer sized each multipart part by a single `read()` — which returns short for a
  regular file — instead of filling the 8 MiB buffer, so any `-o s3://…` (or
  `gs://` / `az://`) table larger than a few MB emitted non-final parts below S3's
  5 MiB minimum and the upload was rejected (400). Parts are now filled to
  `PART_SIZE` before upload, so every part but the last is a full 8 MiB.

### Added

- **`examples/catalog-demos/` — wiring shapeshift into a lakehouse.** Five
  copy-pasteable demos (streaming and databases → Iceberg → REST catalog; Iceberg →
  database sink; parallel multi-writer) with a fully local Redpanda + Postgres +
  Nessie + MinIO stack and reusable glue scripts (`stream_drain`, `pg_to_jsonl`,
  `register_catalog`, `parallel_write`, `read_back`). Validated end-to-end on EC2 —
  see [`examples/catalog-demos/VALIDATION.md`](./examples/catalog-demos/VALIDATION.md).

## [0.1.1] - 2026-07-18

### Added

- **Prebuilt static binary via a tag→release workflow.** Pushing a `shapeshift-v*`
  tag now builds the single `shapeshift` CLI for `x86_64-unknown-linux-musl` from the
  default (Snappy-only, C-free) build, asserts it is statically linked and boots, and
  attaches it — with a `.sha256` — to the GitHub Release. The install artifact behind
  the README's "single relocatable binary, no runtime deps" line is now real, not
  build-from-source-only. The tag namespace is distinct from the `shapeshift-oss-v*`
  source-mirror tag.
- **`shapeshift serve` — a local web console (new `shapeshift-serve` crate).** A
  browser UI over the shaper's four verbs: infer a `DatasetSpec` from pasted sample
  JSON, edit it, shape to Parquet or an Iceberg v2 table (compression, hidden/identity
  partitioning, `--append`), read the run report + a sample of rejected rows, inspect
  the output, and price a run against MAR. True to the single-binary ethos: the HTTP
  server is **hand-rolled on `std::net`** (a fixed thread pool over a shared listener —
  **no async runtime, no web framework, no C code**) and the UI is three static files
  **embedded** into the binary (`include_str!`), so `serve` stays one relocatable
  static binary with no Node/JVM/Python at runtime. Compiled out of the default build:
  it lives behind the CLI's off-by-default **`serve`** feature, so the lean
  musl-static `shapeshift` binary is byte-for-byte unchanged. Local & single-user by
  design (no scheduler, run queue, catalog server, connectors, metering, or auth —
  those belong to an orchestrator); binds to `127.0.0.1` with a
  DNS-rebinding `Host` allow-list and a JSON-only/no-CORS gate on POSTs. Verified
  end-to-end (unit + an over-TCP integration test, plus a headless-browser run of the
  full infer→shape→inspect→cost flow).
- **Additive schema evolution on append.** `--append` no longer requires an identical
  schema: a write may **add optional columns**. Existing columns keep their field-ids
  (matched by *name*, never position — type and required-ness must be unchanged); new
  columns get fresh ids continuing from the table's `last-column-id`; the metadata gains
  a new schema object with the next `schema-id` while `schemas` keeps the old ones, so
  prior snapshots stay readable and readers fill the new column with null for old rows.
  An unchanged schema is carried forward, never re-added (schemas are compared as sets of
  `(id, name, type, required)`). Non-additive changes — dropping, renaming, or re-typing
  a column, or adding a *required* column — are refused fail-fast at `create`, before any
  data is written. The evolved field-ids flow end-to-end: the data Parquet's
  `PARQUET:field_id` stamps, the manifest's per-column statistics keys, and the partition
  spec's source-ids all use them (`build_metadata_artifacts` re-runs the idempotent
  evolution as a safety net). Works for local and object-store tables and composes with
  identity + hidden partitioning. DuckDB-verified: old rows read the new column as null,
  new rows carry values, and partition pruning stays correct across evolved snapshots.
- **Hidden (transform) partitioning — `--partition-by 'day(event_at), bucket(16, id)'`.**
  `partition_by` entries may now be Iceberg transform expressions alongside identity
  columns: `bucket(N, col)` (long/string/date/timestamp; the spec-mandated Murmur3
  x86-32 bucketing, verified against the Iceberg spec's Appendix B test vectors),
  `truncate(W, col)` (long floors to a multiple of W, string keeps the first W code
  points), and temporal `year|month|day|hour(col)` (date/timestamp; exact for pre-1970
  values via floor division and proleptic-Gregorian civil-date math). Queries prune
  without the consumer knowing the physical layout. The table's partition spec records
  the real transform strings (`day`, `bucket[16]`, …); the manifest's partition tuple
  stores the transform's **result** type (int for bucket/temporal, source type for
  identity/truncate); partition field names follow the Java convention
  (`event_at_day`, `id_bucket`, `name_trunc`); temporal data directories render
  human-readable (`data/event_at_day=2026-01-01/`). Composes with `--append` — the
  existing spec must match exactly, transform included, checked fail-fast at create.
  Type applicability is validated at resolve time with clear errors (e.g. bucket over
  a double is refused). The CLI flag splits entries on top-level commas only, so the
  comma in `bucket(16, id)` does not split; strict-mode spec validation checks the
  transform's *source* column against the declared columns. DuckDB-verified
  end-to-end: full scans, predicates, and appends across snapshots for day-, bucket-,
  and multi-transform tables.

- **Measured benchmark suite — `benchmarks/bench.py`.** A reproducible harness (python3
  stdlib + cargo; datasets generated by a deterministic formula in the shape of
  `examples/events.jsonl`, every child measured with per-child `wait4` `ru_maxrss`) that
  measures bounded RAM across input sizes, rows/s + MB/s for JSONL→Parquet and
  JSONL→Iceberg, the streamed json-array path, cold-start wall time, and Snappy-vs-zstd
  on a fat build. Committed numbers (Intel Xeon 2.80 GHz, shipped musl-static binary):
  peak RSS **flat at 9.8 → 13.3 MiB across a 1.5 MB → 1.26 GB (~820×) input spread** — verifying
  the row-group==batch bounded-RAM design — at ~140k rows/s on both output paths
  (within ~1% of each other), 3 ms cold start, zstd 1.85× smaller than Snappy. The
  harness also surfaced and documents the **allocator trade**: glibc builds run ~1.6×
  faster but glibc malloc retains the freed batch buffers (RSS appears to grow; not a
  leak — `MALLOC_MMAP_THRESHOLD_=65536` or the musl binary shows the flat curve).
  `BENCHMARKS.md` §7 is now *measured* instead of "intended methodology", and the
  "illustrative / to be measured" labels across the docs point at the harness.
- **True streaming json-array input.** `JsonArrayReader` no longer reads the whole
  document: a small depth- and string-aware scanner finds element boundaries (`{`/`[`
  nest; strings may contain `,`/`]`/escapes), buffering **one element at a time** under
  the same per-record byte cap as JSONL — a multi-GB array streams with bounded RAM.
  Error semantics now mirror JSONL: an invalid or oversized *element* is a recoverable
  per-record reject (counted, raw bytes sidecarred, the 1-based element index reported
  as the reject's `line`) and the reader continues at the next boundary; *structural*
  problems (input that isn't an array, a truncated array, a trailing comma, trailing
  content after `]`) are reported once. Non-array input still fails eagerly at open
  with the "use --format jsonl?" hint.
- **Opt-in zstd "fat build" — `--features zstd`.** A `zstd` cargo feature on
  `shapeshift-parquet`, `shapeshift-iceberg`, and the CLI links the zstd codec, so
  `--compression zstd` works for **both** Parquet output and Iceberg data files
  (`cargo build -p shapeshift-cli --features zstd`; zstd level 3). DuckDB-verified: the
  written files' footers report `ZSTD` and read back correctly, Iceberg partition
  pruning intact. The musl-static **default build is unchanged** — its dependency graph
  contains no zstd at all (`cargo tree` verified) and `--compression zstd` still returns
  the clear error, which now points at the fat build.

- **Identity partitioning — `shape … --to iceberg --partition-by <cols>`.** `partition_by`
  is now physically applied instead of only validated and recorded: the table metadata
  carries a non-empty identity partition spec (`source-id`, transform `identity`, partition
  field-ids from 1000), and rows fan out to one data file per distinct partition tuple under
  Hive-style `data/<col>=<value>/` directories. Each data file's partition tuple is written
  into the manifest via a dynamic, per-spec Avro `partition` record (element field-ids
  preserved), and `partition-spec` / `partition-specs` / `default-spec-id` /
  `last-partition-id` are set in `metadata.json`. Works for **local and object-store** tables
  and composes with `--append` (an append must match the existing spec, or it is refused).
  Verified end-to-end with DuckDB, including partition **predicate pruning** — `WHERE
  region = …` reads only the matching files. The fan-out writer keeps one open writer per
  live partition (bounded-RAM per distinct value in a batch). Hidden (transform) partitioning
  shipped later in this release — see the entry above. In `infer` mode a `partition_by` column
  need not be pre-declared — the sink resolves it against the inferred schema.
- **Per-column statistics in Iceberg manifests.** Every data file now records
  `value_counts`, `null_value_counts`, and `lower_bounds` / `upper_bounds` per column —
  min/max computed while the data is written and serialized in Iceberg's little-endian
  single-value encoding (bool / long / double / date / timestamp / string; all-null
  columns emit no bound; NaN is excluded from float bounds). Readers skip whole files by
  predicate: verified with DuckDB, whose predicate queries return correct rows across a
  multi-file table (a wrong bound would drop rows, so correctness is the test). The
  manifest's `data_file` Avro schema gained the four optional `map<int, …>` stat fields
  with the spec's element field-ids.
- **Append-to-existing / multi-snapshot Iceberg — `shape … --to iceberg --append`.**
  Instead of only writing a fresh single-snapshot table, `--append` commits a new snapshot
  onto an existing one: it reads the current `metadata.json` and manifest list, carries the
  prior snapshot's `manifest_file` records forward, bumps the snapshot id + sequence number,
  chains `parent-snapshot-id`, and writes `v{N+1}.metadata.json` with `version-hint` → N+1.
  A full scan then reads every snapshot's rows; time-travel to an earlier snapshot reads only
  its rows (both DuckDB-verified). Works for **local and object-store** tables. At the time this
  landed, the schema had to match the existing table exactly; **additive schema evolution**
  shipped later in this release — see the entry above.
  This adds a small hand-rolled Avro **reader** to `shapeshift-iceberg` (the inverse of the
  manifest writer), the append-aware `build_metadata_artifacts` / `append_snapshot`, and an
  `append` flag on both Iceberg sinks. The CLI's "iceberg table metadata →" line now reports
  the actual metadata version written.
- **`shapeshift-objstore` — object-store Parquet sink (sixth crate).**
  `ObjectStoreParquetSink` wraps `shapeshift-parquet`'s `ParquetSink`: it shapes to a
  local temp Parquet file, then on `finish()` streams that file to S3 / GCS / Azure as a
  bounded-RAM **multipart upload** (8 MiB parts, on a current-thread tokio runtime).
  Built on `object_store` 0.14; stores are constructed from the destination URL with
  credentials from the environment (`s3://`, `gs://` / `gcs://`, `az://` / `azure://` /
  `abfs[s]://` / `adl://`, and `file://`). Aborts the upload and cleans up the temp file
  on any error.
- **CLI `object_store` feature (off by default).** `shapeshift shape --to parquet -o
  s3://bucket/key.parquet` routes through `ObjectStoreParquetSink` when built with
  `--features object_store`. The default musl-static binary links **no** cloud SDKs and
  refuses an object-store URL with a clear "needs a build with `--features object_store`"
  error.
- **Object-store Iceberg tables — `ObjectStoreIcebergSink`.** A URL `--output` with
  `--to iceberg` now lands a whole self-contained Iceberg v2 table (data Parquet +
  manifest + manifest-list + `metadata.json` + `version-hint.text`) in S3 / GCS / Azure:
  the data file streams up as a multipart upload, the metadata blobs go via `put`, and
  `version-hint.text` is written **last** so a snapshot only becomes visible once every
  file it references is in place. Every embedded path is **location-anchored** at the
  destination URI, so DuckDB `iceberg_scan` reads the table back at its location. Verified
  via a `file://` object-store backend — byte-identical to the local path; S3 / GCS /
  Azure share the same write path (not exercised in CI, which has no cloud credentials).
  `shapeshift inspect <url>` summarizes an object-store table. To support this, `shapeshift-iceberg` grew a backend-agnostic table
  builder (`IcebergDataWriter` + `build_metadata_artifacts`) that both the local and
  object-store sinks reuse; local tables now embed their real location rather than a
  `canonicalize`d path. A hosted **REST** catalog (catalog-managed relocation,
  multi-writer commits) is left to an external catalog.

### Changed

- **Append compatibility is validated up front (fail-fast).** An incompatible
  `--append` (schema or partition-spec mismatch) is now refused at sink `create()`,
  **before any data file is written or uploaded**, instead of after the full write — so
  a rejected append no longer leaves an orphaned Parquet under `data/`. Both the local
  and object-store sinks read + validate the prior table once at creation and reuse it at
  `finish()`.

### Notes / limits

- **Appends are single-writer.** `version-hint.text` is published with no lock, so
  concurrent `--append` writers to the same table can clobber each other's snapshot;
  multi-writer commits need a catalog (the roadmap REST catalog). Documented in
  `docs/SPEC.md` and the iceberg crate README.
- **A partitioned table needs at least one row.** A zero-row input with `--partition-by`
  has no partition to write and is refused with a clear error (an unpartitioned zero-row
  table still writes a valid empty table).

### Documentation

- **Relocating a table (copy-anywhere).** Embedded paths are absolute (location-anchored),
  so a moved/copied table fails a *default* reader — but DuckDB reads it in place with
  `iceberg_scan('<new path>', allow_moved_paths=true)`. Verified end-to-end for partitioned
  and multi-snapshot tables (predicate pruning still works). This is the OSS "copy-anywhere"
  story; writer-embedded *relative* paths are deliberately not pursued (non-standard in
  Iceberg, not read by default across engines), and **catalog-managed** relocation (any
  engine, no reader flag, plus multi-writer commits) is left to an external Iceberg REST catalog.
  Documented across README, ARCHITECTURE, SPEC, DESIGN, ROADMAP, SECURITY,
  and the crate READMEs.

## [0.1.0] - 2026-07-13

Initial public release. A standalone Cargo workspace (its own `Cargo.lock`) of five
crates, Rust edition 2021, `rust-version = 1.80`, Apache-2.0. Snappy-only Parquet
(`parquet` with `default-features = false`, features `["arrow", "snap"]`) keeps the
build musl-static and ships as a single binary.

### Added

- **Five-crate workspace.**
  - `shapeshift-core` — the engine, with no I/O backend dependencies: the dataset
    transform `Spec` model, JSON schema inference, the named `Transform` library, the
    `Shaper` (JSON value → Arrow `RecordBatch`), the `Sink` trait, and the MAR cost
    arithmetic.
  - `shapeshift-json` — streaming JSON source built on the simd-json SIMD lexer (via
    its serde bridge → `serde_json::Value`): `JsonlReader` (one object per line, bounded
    RAM, skips blank lines, preserves the raw bad line on a parse error) and
    `JsonArrayReader` (whole-document, non-streaming in v0.1).
  - `shapeshift-parquet` — `ParquetSink` (Arrow `RecordBatch` → Parquet, one row group
    flushed per batch for bounded RAM, Snappy default) plus `inspect()` read-back.
  - `shapeshift-iceberg` — `IcebergSink`, writing a self-contained Apache Iceberg v2
    table with no catalog server: `data/<uuid>.parquet` (carrying `PARQUET:field_id`),
    `metadata/<uuid>-m0.avro` (manifest), `metadata/snap-<id>-1-<uuid>.avro` (manifest
    list), `metadata/v1.metadata.json`, and `metadata/version-hint.text`. One
    unpartitioned append snapshot per run, plus `inspect()`.
  - `shapeshift-cli` — the single `shapeshift` binary.

- **`shapeshift infer`** — infer a `DatasetSpec` from a sample and print it (or write it
  with `-o`). Flags: `-i <input>`, `--format jsonl|json-array`, `--sample N` (default
  1000, `0` = all), `--no-flatten`, `--dataset NAME`, `-o spec.yaml`. Emits a
  ready-to-edit YAML `DatasetSpec`.

- **`shapeshift shape`** — shape a source into Parquet or Iceberg. Flags: `-s spec.yaml`,
  `-i input`, `-o output`, `--to parquet|iceberg`, `--format jsonl|json-array`,
  `--compression snappy|zstd|uncompressed`, `--dataset NAME`. With no `--spec` it infers
  on the fly (then `--input` and `--output` are required). Source parse errors are
  counted and sidecarred to `<output>.rejects.jsonl` (one JSON object per line:
  `{"line","error","raw"}`); the run never aborts on a bad line. Prints
  `rows_in=.. rows_out=.. rejected=.. parse_errors=.. row_groups=.. bytes=..`.

- **`shapeshift inspect <path>`** — auto-detects and summarizes either a Parquet file
  (rows / row-groups / columns) or an Iceberg table directory (format-version /
  table-uuid / current-snapshot-id / total-records / columns).

- **`shapeshift cost`** — MAR economics. Flags: `--rows N` or `-i input`,
  `--vendor-per-million P`, `--self-host-cost C`. Prints billable rows, vendor cost
  (`rows / 1e6 * P`), self-host cost, and dollars saved (with percent). Never guesses a
  price — you supply your plan's effective $/million MAR. Honest by design: a tiny job
  that doesn't amortize reports negative savings.

- **Global verbosity** `-v` / `-vv`. Logs go to stderr; command output to stdout.

- **Dataset transform Spec** (YAML or JSON) — the product boundary: write once per source
  shape, then shape unbounded rows. Covers `dataset`, `source`, `output`
  (`format`, `path`, `compression`, `partition_by`), `schema` (`infer` | `strict`,
  default `infer`), `columns` (`name`, `from`, `type`, `transform`, `required`), and
  `options` (`flatten` default true, `row_group_rows` default 50000, `infer_sample`
  default 1000).

- **Logical type system** — `bool` → Arrow `Boolean` → Iceberg `boolean`; `int64` →
  `Int64` → `long`; `float64` → `Float64` → `double`; `string` → `Utf8` → `string`;
  `date` → `Date32` → `date`; `timestamp` → `Timestamp(µs, no zone)` → `timestamp`;
  `json` → `Utf8` → `string` (a nested value kept as a JSON-encoded string).

- **Transforms** (value → value, applied before coercion): `lowercase`, `uppercase`,
  `trim`, `json_encode`, `to_string`, `dollars_to_cents` (number × 100 → int), `abs`,
  `empty_to_null`.

- **Path selection** — dotted (`user.name`), optional leading `$` / `$.`, a numeric
  segment as an array index (`tags.0`), `$` for the whole record; an unresolved path
  resolves to null.

- **Schema inference** — samples the first `infer_sample` records; `flatten` (default on)
  expands nested objects into dotted columns and makes arrays `json` leaves; detects
  `YYYY-MM-DD` → `date` and RFC3339 → `timestamp`; int + float in one field widen to
  `float64`; mixed scalar shapes widen to `string`; nested / array → `json`.

- **Coercion policy.**
  - _lenient_ (default) — a missing / null or uncoercible value in an optional column
    becomes null; a required column that is missing / null / uncoercible causes a soft
    row reject (row dropped and counted).
  - _strict_ — a required miss or any coercion failure aborts the run.
  - Coercion rules: int from an integral float or a numeric string; float from a number
    or numeric string; string stringifies scalars; date parses `YYYY-MM-DD` / RFC3339 (or
    an integer epoch-day); timestamp parses RFC3339 / zone-less ISO as UTC (or an integer
    epoch-millisecond).

- **Reject sidecar** — bad source lines are streamed to `<output>.rejects.jsonl` rather
  than aborting the run, so a single malformed record never fails a batch.

- **Hand-rolled field-id Avro encoder** (~150 LOC) — `shapeshift` emits the Iceberg Avro
  Object Container File itself (zig-zag varint longs, length-prefixed strings, unions,
  empty records) so the exact `field-id`-carrying schema JSON is preserved in the file
  header. The general Rust Avro crate drops those custom schema attributes on
  serialization, producing a table Iceberg readers cannot map (DuckDB fails with "No
  default expression in FieldId Map"). Emitting the container directly also removes a
  dependency, in keeping with the single-binary ethos.

- **DuckDB-verified round-trip** (DuckDB 1.5.4).
  - Parquet output reads via `read_parquet()` — types, dates / timestamps,
    nested-flattened columns, and nulls all correct.
  - The Iceberg v2 table reads via `iceberg_scan('<table dir>')` end-to-end, returning
    the same rows and aggregates as the Parquet path (verified identical: 4 rows,
    `sum(amount) = 115.49` on the sample).
  - The data Parquet carries `PARQUET:field_id` `1..N`, and the manifest's embedded Avro
    schema carries `field-id`.

- **Dependency floor** — `arrow-array` / `arrow-schema` 54, `parquet` 54, `simd-json`
  0.14, `chrono` 0.4 without the `clock` feature (the engine never reads the wall clock;
  all time is derived from the data, the sole wall-clock read being the Iceberg snapshot
  timestamp in the sink), `uuid` v4, `clap` 4 (derive), `serde`, `serde_json`,
  `serde_yaml`.

- **Quality gates** — ~3,400 Rust LOC across the five crates; 27 tests pass (25 `#[test]`
  + 2 doctests); `cargo clippy --workspace --all-targets -- -D warnings` is clean;
  `cargo fmt --check` is clean.

### Known limitations

- **Iceberg:** one unpartitioned append snapshot per run — no append-to-existing or
  multi-snapshot support yet. `partition_by` is validated and recorded but not applied (a
  warning states this). No per-column statistics in the manifest (optional in the spec).
  Table file paths are absolute, so the table is not yet relocatable (a catalog solves
  this).
- **Compression:** zstd is not compiled (musl-static build); `--compression zstd` returns
  a clear error — use `snappy` or `uncompressed`.
- **JSON array input** is whole-document (not streaming); JSONL is the unbounded,
  bounded-RAM path.
- **Output** is local filesystem only; object-store (S3 / GCS / Azure) output is roadmap.
- **Temporal integers:** integer timestamps read as epoch-milliseconds and integer dates
  as epoch-days; `timestamp` is zone-less (Iceberg `timestamp`, not `timestamptz`).
- **Not in the engine:** no incremental / CDC, no scheduling, and no connectors — those
  belong to an orchestrator.

[Unreleased]: https://github.com/lucheeseng827/shapeshift/compare/v0.7.3...HEAD
[0.7.3]: https://github.com/lucheeseng827/shapeshift/compare/v0.7.2...v0.7.3
[0.7.2]: https://github.com/lucheeseng827/shapeshift/compare/v0.7.1...v0.7.2
[0.7.1]: https://github.com/lucheeseng827/shapeshift/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/lucheeseng827/shapeshift/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/lucheeseng827/shapeshift/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/lucheeseng827/shapeshift/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/lucheeseng827/shapeshift/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/lucheeseng827/shapeshift/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/lucheeseng827/shapeshift/compare/v0.1.2...v0.2.0
[0.1.2]: https://github.com/lucheeseng827/shapeshift/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/lucheeseng827/shapeshift/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/lucheeseng827/shapeshift/releases/tag/v0.1.0
