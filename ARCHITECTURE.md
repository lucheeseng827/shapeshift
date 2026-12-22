# shapeshift — Architecture

The internal design of record for **shapeshift**, a streaming shaper from JSON, CSV, TSV and
XML (files, or pulled from an endpoint or a database, or drained from a Kafka topic or a log) to
Parquet and Iceberg. This document describes how the engine is split into crates, how a record flows from
bytes to a columnar file, and the correctness-critical choices (the transactional per-row
append, the field-id chain, and the hand-rolled Avro encoder) that are easy to get wrong and
expensive to get wrong.

Scope: this is the **OSS engine** (Apache-2.0) — fully self-hostable, no row cap, no telemetry.
Scheduling, run history, and per-vendor connectors sit outside it, behind the boundary described
in §14; nothing in this document depends on them. The generic pulled sources of 0.6 (§10b) are
in it, each behind an off-by-default feature. So are 0.7's Kafka and log sources (§10c–§10d),
synced tables, their rebuilds and adoptions (§8i–§8j), where a catalog's tables may be (§8k),
and the referee behind `shapeshift transition` (§15).

---

## 1. Design goals (the invariants everything else serves)

1. **Write the transform once, shape unbounded rows for free.** The product boundary is a
   declarative *dataset transform Spec* (§6). Everything downstream is deterministic execution
   of that spec. This is the direct answer to MAR (Monthly Active Rows) billing: a managed ELT
   vendor charges again every time the same rows are touched; shapeshift charges the CPU once.
2. **Bounded RAM regardless of input size.** A 100M-row JSONL file must shape in the memory
   footprint of a single row group. This constrains the whole pipeline to be pull-based and
   flush-per-batch (§5, §7).
3. **Single static binary.** The dependency set is chosen so the whole thing links musl-static:
   Snappy-only Parquet (no zstd/brotli C codecs), a hand-rolled Avro encoder instead of a
   general Avro crate, and `chrono` without the `clock` feature. One file, no runtime.
4. **The engine has no I/O backend.** `shapeshift-core` knows nothing about Parquet, Iceberg,
   or files. It speaks Arrow `RecordBatch` in and `Sink` out. Physical formats are drivers.
5. **Honesty over flattery.** Bad input lines are counted and sidecarred, never silently
   dropped and never fatal by default. The `cost` command never guesses a vendor price and will
   happily print a *negative* saving for a job too small to amortize.

---

## 2. The crate split

shapeshift is a standalone Cargo workspace with its own `Cargo.lock` (the heavy Arrow / parquet
/ simd-json stack resolves independently of the shared monorepo workspace, the same pattern as
sibling modules forge/recall/evald). Six crates make the engine. Five more came in 0.5–0.6: the
console, the MCP server and the pulled sources. Four came in 0.7: shapeshift's own Kafka client,
the Kafka source, the log source, and the referee behind `shapeshift transition` (§15). The CLI
links each of these nine only behind a feature, with two exceptions: `mcp` is in the default
binary and depends on `serde_json` alone, and `shapeshift-source-log` is linked by `serve` and
`objstore` whenever either is built (the console's connectors write logs, and a store can hold
one), adding nothing from outside the workspace but `uuid` and, on Unix, `libc`:

| Crate | Responsibility | Notable deps | I/O backend? |
|---|---|---|---|
| `shapeshift-core` | The engine. Spec model, JSON schema inference, the named Transform library, the Shaper (JSON value → Arrow `RecordBatch`), the `Sink` trait, MAR cost arithmetic. | arrow-array/arrow-schema 54, serde/serde_json/serde_yaml, chrono (no `clock`) | **none — by design** |
| `shapeshift-json` | The file readers. JSON over the simd-json SIMD lexer: `JsonlReader` (one object/line, bounded RAM) and `JsonArrayReader` (streamed element-at-a-time, bounded RAM); and, from 0.6, `CsvReader` (CSV and TSV) and `XmlReader`, each yielding one record a row or element (§10a); and, for a topic's registered records, `AvroDatum` (one Avro datum) and `ProtoSchema` (a `.proto` file and the messages it declares, and one message's bytes). | simd-json 0.14, csv, quick-xml | read |
| `shapeshift-parquet` | `ParquetSink` (RecordBatch → Parquet, one row group per batch, Snappy default) + `inspect()` read-back. | parquet 54 `["arrow","snap"]` | write |
| `shapeshift-iceberg` | `IcebergSink`: a self-contained Apache **Iceberg v2** table (no catalog server), **append-to-existing / multi-snapshot** (`--append`) + `inspect()`. Owns the hand-rolled Avro encoder **and reader** (the reader carries a prior snapshot's manifests forward on append), and a **backend-agnostic table builder** (`IcebergDataWriter` + `build_metadata_artifacts`, paths anchored at a base location) the object-store sink reuses. From 0.7, a rebuild's adoption into a table on a disk (§8j). | parquet 54, uuid v4; sha2 and libc (the adoption, 0.7) | write |
| `shapeshift-objstore` | `ObjectStoreParquetSink` **and** `ObjectStoreIcebergSink`: land a Parquet file / a whole Iceberg v2 table (data + manifests + metadata, put 8 at a time) in S3/GCS/Azure — data via a bounded-RAM multipart upload, metadata via `put`, paths anchored at the destination. The driver that reuses other drivers (`parquet`, `iceberg`); opt-in behind the CLI's `object_store` feature. Also: the REST catalog client (§8e); from 0.7, a rebuild's adoption into a store's or a catalog's table (§8j), a log kept in a store (§10d), and the bound on where a catalog's tables may be (§8k). | object_store 0.14, tokio (current-thread for writes; one worker for a log in a store), reqwest 0.13 (the REST catalog, §8e), `shapeshift-source-log` | write (remote) |
| `shapeshift-cli` | The single `shapeshift` binary. Orchestrates source → shaper → sink and owns the CLI surface. | clap 4 (derive), anyhow, tracing | driver |
| `shapeshift-source-http` | A REST or SOAP endpoint as a `Source` (§10b): paging, the incremental cursor, credentials from the environment, redirects followed by hand. Feature `http`. | ureq 3 (rustls) | read (remote) |
| `shapeshift-source-mysql` | A MySQL query or table as a `Source`, in one consistent snapshot. Feature `mysql`. | mysql 28 (rustls, ring) | read (remote) |
| `shapeshift-source-postgres` | The same for Postgres, through a server-side portal. Feature `postgres`. | postgres 0.19, tokio-postgres-rustls (ring) | read (remote) |
| `shapeshift-serve` | `shapeshift serve`, the local console: a hand-rolled HTTP server on `std::net` (no async runtime), datasets, runs, alerts, push connectors, a read-only catalog browser. Feature `serve`. | ureq 3 (alert webhooks), `shapeshift-source-log` (its connectors write logs) | driver |
| `shapeshift-mcp` | `shapeshift mcp`'s core: JSON-RPC on stdio, the read-only tool tier, a path sandbox, capped results. | serde_json | none |
| `shapeshift-kafka` | shapeshift's own Kafka client, for the reads a consumer makes: metadata, offsets, fetches of record batches (message format v2), topic settings, groups and their offsets. Synchronous, one thread, no async runtime; each request at a version with no tagged fields. TLS on rustls with ring; SASL `PLAIN` and `SCRAM-SHA-256`/`-512`. Reads none, gzip, snappy, lz4 and zstd batches, all in pure Rust, each inflated to 256 MiB at most. Reached through the CLI's `kafka` feature (by way of `shapeshift-source-kafka`) and its `transition` feature. Its own `write` feature (produce, create topics) is for tests only. | flate2 (`rust_backend`), snap, lz4_flex 0.11, ruzstd, rustls 0.23 (ring), webpki-roots 1, rustls-pemfile 2, ring 0.17, base64 | read (remote) |
| `shapeshift-source-kafka` | A topic as a `Source` (§10c): a bounded drain from the offsets the table records to where each partition ended when the run began, as a `read_committed` reader sees it. The offsets and the turn are the position. Records framed with a schema registry's id (`format: avro`, `json-schema`, `protobuf`) are decoded with the schema the registry gives, each id read once a run (a Protobuf schema with the files its `references` name), and the schemas of the records inference sampled type the inferred columns (`Source::declared`, told which of the records handed on were sampled; the drain notes what each value was read with as it buffers it: its schema id, and for Protobuf the message of it). A read the registry may answer on another try is asked twice more. Feature `kafka`. | `shapeshift-core`, `shapeshift-kafka` (reads only), `shapeshift-json` (an Avro datum, a Protobuf message), ureq 3 (the registry), serde_json, base64, tracing | read (remote) |
| `shapeshift-source-log` | The log of sealed segments (§10d): its layout, the seal a console connector writes with, the reader behind `source.log` (from the sequence number the table records), and the prune. Its `LogStore` trait lets `shapeshift-objstore` keep the same log in a store. Feature `log` for reading; `shapeshift-serve` and `shapeshift-objstore` link it in every build. | `shapeshift-core`, serde_json, uuid; libc (Unix) | read and write (local disk; a store through `shapeshift-objstore`) |
| `shapeshift-transition` | The referee (`shapeshift transition`, §15): reads the old and the new side of a topic copy through one read-only trait (`Log`), compares a sample of the records, the consumer groups, the schemas and the settings, and rules `copying`, `level`, `fenced`, `proven` or `diverged`. Its only state is one hash-chained journal file. Feature `transition`, which turns on its `kafka`. | serde/serde_json/serde_yaml, sha2, base64, ureq 3 (a side's schema registry); `shapeshift-kafka` behind `kafka` | read (remote); writes its journal, and a tape or `--keep`'s dumps only when asked |

**Why this shape.** `core` is the I/O-free brain: it can be inference-tested, coercion-tested,
and cost-tested with no filesystem and no format crate on the dependency graph. `json`,
`parquet`, and `iceberg` are *drivers* — each depends on `core` (for the `Sink` trait, the error
type, and the compression enum) but never on each other. `objstore` is the one exception to
"never on each other": it reuses `parquet`'s `ParquetSink` and `iceberg`'s backend-agnostic table
builder and adds a remote-upload tail, so it depends on `core`, `parquet`, and `iceberg` (and,
from 0.7, on `shapeshift-source-log`, whose `LogStore` trait it implements for a log in a store) — the
composition pattern for a new backend that reuses existing writers instead of reimplementing them.
`cli` is the only crate that knows they all exist; it wires a concrete source iterator into the
`Shaper` into a concrete `Sink`. The record model that crosses every seam is `serde_json::Value`
on the way in and Arrow `RecordBatch` on the way out — two well-understood, backend-neutral types.
`shapeshift-objstore` is the proof of the claim: adding object-store output for **both** formats
was a new crate implementing `Sink` (by wrapping the existing writers) with **nothing in `core`
changed**, and it is opt-in behind the CLI's `object_store` feature so the default binary links
no cloud SDKs.

The pulled sources of 0.6 follow the same pattern from the other end. `core` owns the `Source`
trait and every rule about positions (§10b); each source crate depends on `core` and implements
the trait (the Kafka source also on `shapeshift-kafka`, the client it shares with the referee), and the CLI links it only behind its feature, so the lean binary links no
network client and no database driver. `serve` is the second crate that composes others: behind
the same features it opens a dataset's source and browses a catalog, so a feature turned on in
the CLI turns on its console half too.

---

## 3. Component / flow diagram

```text
                          shapeshift-cli  (the `shapeshift` binary, clap)
                                   │  orchestrates; logs → stderr, output → stdout
        ┌──────────────────────────┼───────────────────────────────────────────┐
        │                          │                                            │
        ▼                          ▼                                            ▼
 shapeshift-json           shapeshift-core  (I/O-free engine)          shapeshift-parquet
 ┌───────────────┐        ┌────────────────────────────────┐         ┌──────────────────┐
 │ JsonlReader   │        │ infer   : sample → DatasetSpec  │         │ ParquetSink      │
 │  (stream,     │        │ spec    : DatasetSpec model     │         │  one row group   │
 │   bounded RAM)│        │ transform: value→value library  │         │  per batch       │
 │ JsonArray-    │  Value │ shaper  : Value → RecordBatch   │ Record  │  Snappy default  │
 │  Reader       ├───────►│   (2-phase transactional push)  ├──Batch─►│  + inspect()     │
 │               │  iter  │ types/coerce: logical→Arrow     │  per    └──────────────────┘
 │ simd-json     │        │ sink    : the Sink trait ◄──────┼── row_group_rows           │
 │  SIMD lexer   │        │ mar     : MAR cost arithmetic   │         shapeshift-iceberg
 └───────────────┘        └────────────────────────────────┘         ┌──────────────────┐
        ▲                                                             │ IcebergSink      │
        │ raw bad line preserved                                      │  data + manifest │
        │ → <output>.rejects.jsonl                                    │  + metadata json │
        │   {"line","error","raw"}                                    │  hand-rolled Avro │
        └────────────────────────────────────────────────────────────│  + inspect()     │
                                                                      └──────────────────┘

   Sink trait (in core):  write_batch(&RecordBatch)  ·  finish() -> SinkSummary
   Both sinks are driven ONLY through this trait; the engine never names a format.
```

Not drawn: the object-store sink (§2), and the pulled sources and feeds (§10b–§10d), which enter
the shaper as the file readers do, as a stream of `serde_json::Value`.

---

## 4. End-to-end data flow

A `shapeshift shape` run is a single pass:

1. **Source.** The CLI opens a source iterator: `JsonlReader` for `jsonl` (one `serde_json::Value`
   per non-blank line, bounded RAM) or `JsonArrayReader` for `json-array` (streamed: a depth- and
   string-aware scanner yields one element at a time, bounded RAM). Each item is
   `Result<Value, JsonError>` carrying its 1-based source line (element index in array mode) so a
   downstream reject can be attributed back to the input.
2. **Spec.** Either a spec is supplied with `--spec`, or one is inferred on the fly (in which case
   `--input` and `--output` are required). Inference samples the first `infer_sample` records
   (default 1000; `--sample 0` = all), flattens nested objects into dotted columns, makes arrays
   `json` leaves, detects `YYYY-MM-DD` → date and RFC3339 → timestamp, widens int+float → float64
   and mixed scalar shapes → string. The result is a `DatasetSpec`.
3. **Compile.** The `Shaper` compiles the effective column list (declared columns win over
   inferred ones of the same name; strict mode uses declared columns only) into one `Compiled`
   struct per output column — name, source path, logical type, optional transform, required flag —
   and constructs one typed Arrow builder per column. The Arrow schema is fixed here and every
   emitted batch carries it.
4. **Shape loop.** For each source `Value`, `Shaper::push` produces `Appended` or `Rejected` (§5).
   Parse errors from the source and shaping rejects are both counted; both are written, one JSON
   object per line, to `<output>.rejects.jsonl` — `{"line","error","raw"}` — and neither aborts the
   run (lenient policy).
5. **Batch → Sink.** Whenever `pending` reaches `row_group_rows` (default 50000), `Shaper::flush`
   finalizes the builders into a `RecordBatch` and resets them; the CLI hands that batch to the
   `Sink` via `write_batch`. A final `flush` drains the tail.
6. **Finish.** `Sink::finish` writes footers / table metadata and returns a `SinkSummary`
   (files, rows, bytes). The CLI prints:
   `rows_in=.. rows_out=.. rejected=.. parse_errors=.. row_groups=.. bytes=..`.

---

## 5. The transactional per-row append (correctness-critical)

The Shaper holds one Arrow builder per column and appends **transactionally per row**. Because
column builders are independent, a naive "append each cell as you compute it" loop would, on a
mid-row failure, leave some builders with N+1 values and others with N — permanently misaligning
every subsequent column. `Shaper::push` avoids this with two strict phases:

- **Phase 1 — compute & validate, append nothing.** For each column: select the value at the
  column's path, apply the transform (if any), then coerce to the target type. Results go into a
  local `Vec<Cell>`. If a **required** column resolves to null/missing/uncoercible, the row is
  rejected *before any builder is touched*: in lenient mode `push` returns `Rejected(reason)`; in
  strict mode a required miss or *any* coercion failure returns `Err` and aborts the run. An
  optional column that is null or holds an uncoercible value becomes `Cell::Null`.
- **Phase 2 — commit.** Only once every cell for the row exists does the loop zip the cells into
  the builders and append them, then bump `pending`. Commit cannot half-happen.

The invariant: **every builder always has exactly `pending` values.** A rejected row leaves the
column state untouched, so `flush` can call `finish()` on all builders and `RecordBatch::try_new`
can never fail on a length mismatch. This is the mechanism that makes "the run never aborts on a
bad line" safe rather than merely permissive.

### Coercion policy

| Policy | Optional column | Required column |
|---|---|---|
| **lenient** (default) | missing / null / uncoercible → `null` | missing / null / uncoercible → **soft row reject** (row dropped, counted) |
| **strict** | — | a required miss **or any coercion failure anywhere** → **abort run** |

Coercion rules (value → logical type): int from an integral float or numeric string; float from
a number or numeric string; string stringifies scalars; date parses `YYYY-MM-DD`/RFC3339 (or an
integer epoch-day); timestamp parses RFC3339 / zone-less ISO as UTC (or an integer
epoch-millisecond). Transforms run **before** coercion.

---

## 6. The dataset transform Spec (the product boundary)

The spec is the durable artifact — write it once per source shape, then shape unbounded rows.
It is YAML or JSON:

```yaml
dataset: <name>
where:   <predicate>               # optional row filter (0.5): which source records the run takes
source:  { format: jsonl|json-array, path: <optional> }
output:  { format: parquet|iceberg, path: <path>, compression: snappy|zstd|uncompressed,
           partition_by: [<cols>] }
schema:  infer | strict            # default infer
columns:
  - { name, from: <dotted/$ path, default = name>, type, transform: <optional>, required: <bool> }
options: { flatten: <bool, default true>, row_group_rows: <default 50000>, infer_sample: <default 1000> }
```

### Path selection

The `from` path selects a value out of the record: dotted (`user.name`), an optional leading `$`
or `$.`, a numeric segment as an array index (`tags.0`), and a bare `$` for the whole record. An
**unresolved path is null** (which then follows the coercion policy above).

### Row filter (`where`, 0.5)

`where` is a subset of SQL's `WHERE` over the same paths (`shapeshift-core::predicate`). It is
parsed once when the spec loads, into a tree whose paths are compiled like a column's, and
evaluated first thing in `Shaper::push`, before drift detection and the per-row append: a record it
does not keep returns `PushOutcome::Filtered` and touches no builder, no drift counter and no
rejects sidecar. Evaluation runs on the `Record` trait, so it reads the simd-json tape as cheaply as
an owned value, and allocates nothing unless it has to describe a type mismatch.

- **SQL's three-valued logic.** Null, missing, and a comparison across kinds are unknown; a record
  is kept only on true. Cross-kind comparisons are counted, and the first is described, because the
  likeliest mistake (`status = '500'` against a number) otherwise keeps nothing in silence.
- **Its paths count as read by the spec**, so a field the filter tests but no column keeps
  (`record_type` in a table of one record type) is not drift.
- **Inference samples through it**, so an inferred schema is the kept records' alone. On a stream,
  dropped records are buffered for replay under the same bound as malformed ones.
- **Checked against DuckDB**: the grammar is SQL's, so CI runs generated expressions in both and
  requires the same rows (`examples/where/verify_duckdb.py`). It is also what 0.6's change-feed
  deletes need (`delete_when:`), so it is a module of its own.

### Type mapping (logical → Arrow → Parquet → Iceberg)

| Spec type | Arrow | Parquet | Iceberg |
|---|---|---|---|
| `bool` | `Boolean` | BOOLEAN | `boolean` |
| `int64` | `Int64` | INT64 | `long` |
| `float64` | `Float64` | DOUBLE | `double` |
| `string` | `Utf8` | BYTE_ARRAY (UTF8) | `string` |
| `date` | `Date32` | INT32 (DATE) | `date` |
| `timestamp` | `Timestamp(µs, no zone)` | INT64 (TIMESTAMP) | `timestamp` (not `timestamptz`) |
| `json` | `Utf8` | BYTE_ARRAY (UTF8) | `string` (nested value kept as a JSON-encoded string) |
| `binary` | `Binary` | BYTE_ARRAY | `binary` (bytes as they are; the value arrives as base64) |
| `int32` | `Int32` | INT32 | `int` |
| `float32` | `Float32` | FLOAT | `float` |
| `timestamptz` | `Timestamp(µs, "UTC")` | INT64 (TIMESTAMP, adjusted to UTC) | `timestamptz` |

The logical type set is deliberately small — the scalar spine plus two temporal types, a JSON
escape hatch and bytes (`binary`, given as base64), and three narrower types for another engine's
tables — because that is exactly what a JSON→columnar shaper needs and every member maps
cleanly to both Parquet and Iceberg. `date` is days-since-epoch; `timestamp` is
microseconds-since-epoch, zone-less.

The last three exist for another engine's tables, whose columns are often narrower (Flink's `INT`,
`FLOAT`, `TIMESTAMP_LTZ`): a table's types are compared by their Iceberg names, so an append or a
merge into an `int` column must write an `int`. Each reuses its wider type's coercion and cell
(`Cell::I64`, `Cell::F64`, `Cell::Ts`), so a quality rule, a key and a version read it as they
read the wider one; only the column builder differs. `int32` refuses a value past its range, and
`float32` a finite one that would round to an infinity (the builder rounds the rest). Inference
never picks them.

### Transforms (value → value, applied before coercion)

| Transform | Effect |
|---|---|
| `lowercase` / `uppercase` | ASCII/Unicode case fold on strings |
| `trim` | strip surrounding whitespace |
| `json_encode` | serialize the value to a JSON string |
| `to_string` | stringify a scalar |
| `dollars_to_cents` | number × 100 → integer |
| `abs` | absolute value |
| `empty_to_null` | empty string → null |
| `epoch_s` / `epoch_ms` / `epoch_us` / `epoch_ns` | a count since the Unix epoch in that unit → the instant as RFC 3339 text, for a `timestamp`, `timestamptz` or `date` column |

---

## 7. Bounded RAM

Two independent mechanisms keep memory flat:

- **Source side.** `JsonlReader` reads one line at a time into a reused buffer (with SIMD slack
  past the line length so simd-json's chunked reads never touch memory outside the allocation)
  and yields one `Value`. Nothing accumulates. `JsonArrayReader` does the same per array
  *element* — a depth- and string-aware scanner finds each element's boundary, so only one
  element (under the same per-record byte cap) is buffered at a time. Both formats are
  bounded-RAM streaming paths.
- **Sink side.** The Shaper flushes a `RecordBatch` every `row_group_rows` and resets its
  builders. `ParquetSink::write_batch` writes the batch and immediately `flush()`es the writer,
  closing that batch's row group so the Parquet writer never buffers more than one row group. So
  peak memory is bounded by one row group's worth of column builders plus one in-flight batch,
  regardless of whether the input is 4 rows or 100M.

**Row group == batch.** The one-row-group-per-batch identity is the load-bearing decision: it is
simultaneously the RAM bound and the unit of streaming progress.

---

## 8. The Iceberg v2 sink

`IcebergSink` writes a **self-contained** Iceberg v2 table — no catalog server. One shape
produces exactly one atomic append snapshot (unpartitioned by default; `--partition-by` fans
rows out to one data file per partition under `data/<col>=<value>/`) with this on-disk layout:

```text
<table>/
  data/<uuid>.parquet                 data file (Parquet, carrying PARQUET:field_id)
  metadata/<uuid>-m0.avro             manifest       (lists data files)
  metadata/snap-<id>-1-<uuid>.avro    manifest list  (lists manifests)
  metadata/v1.metadata.json           table metadata (format-version 2)
  metadata/version-hint.text          → 1
```

`inspect` reads this back and reports format-version, table-uuid, current-snapshot-id,
total-records, and columns. The snapshot timestamp written here is the only wall-clock time
written into a table's rows or files. Other reads of the clock (a feed's lag, a log's prune, an
adoption's lock, the freshness rules of a check, a fresh name for a metrics file) report, decide
or name; none changes what a row holds.

### The field-id chain (why the table is genuinely readable)

Iceberg readers do **not** match manifest and data columns by name — they match by **field-id**.
shapeshift threads one consistent id space, `1..=N`, through four layers:

```text
Arrow field metadata            Parquet                Iceberg schema        Manifest Avro schema
PARQUET:field_id = 1..N   ──►   field_id on each  ──►  "id": 1..N in    ◄──   "field-id": … on the
(stamped by the sink)           Parquet column         v1.metadata.json       manifest_entry fields
```

Concretely: `schema_with_field_ids` clones the Arrow schema and stamps
`PARQUET:field_id = i+1` into each field's metadata before the data file is written, so
`parquet-rs` emits `field_id` on every Parquet column. `v1.metadata.json` assigns the same ids
`1..=N` in the Iceberg schema. The two Avro manifest schemas carry Iceberg's fixed `field-id`
attributes on their own fields. A reader (DuckDB `iceberg_scan`) joins the whole thing by id.

> Note: the plain `ParquetSink` (the `--to parquet` path) writes whatever Arrow schema it is
> given and does **not** stamp `PARQUET:field_id` — field-ids are an Iceberg concern and are
> stamped only by `IcebergSink`.

### Why hand-rolled Avro (correctness-critical)

The manifest and manifest-list are Avro Object Container Files. We **do not** use the general Rust
Avro crate (`apache-avro`) for them, and this is not a stylistic choice — it is a correctness
requirement:

- Iceberg readers map manifest columns by the `field-id` attributes embedded in the manifest's
  Avro **schema JSON** in the file header.
- `apache-avro` **drops those custom attributes** when it serializes the schema into the header.
- The resulting table is then unreadable: DuckDB fails with the internal error
  **"No default expression in FieldId Map"** — the reader can't map the manifest columns without
  the ids.

So `shapeshift-iceberg` emits the Object Container File itself (~150 LOC in `avro.rs`): magic
`Obj\x01`, a `map<string,bytes>` metadata block carrying the exact `field-id`-carrying
`avro.schema` JSON verbatim plus `avro.codec = null`, a sync marker, then one data block of
pre-encoded records. The binary encoding needed is small — zig-zag varint longs, length-prefixed
strings, unions, and (empty) records — and the two manifest schemas
(`manifest_entry`, `manifest_file`) are fixed constants with their Iceberg field-ids baked in.
Emitting it ourselves preserves the schema JSON byte-for-byte **and** drops a dependency, which
keeps the single-static-binary ethos intact.

**Reading is schema-driven, and takes other engines' files (0.5).** The reader parses the schema
each file carries and decodes against it, so it reads manifests and manifest lists whatever
fields and order the writer chose: other engines add `partitions` summaries and `key_metadata`
to the list, and v1 tables name the counts differently. Blocks are decompressed per the header's
`avro.codec`: `null` (ours), `deflate` (Iceberg's `gzip`, the Java and PyIceberg default; raw
RFC 1951 through `miniz_oxide`, pure Rust) and `snappy` (with its CRC-32 checked); a block must
decode to exactly its objects, and a decompressed block over 256 MiB is refused. `zstandard`
would need the C library and is refused by name. The `partitions` summaries are carried on
every manifest written back into a new list (`ManifestFileEntry::partitions`), so readers keep
pruning other engines' manifests. Those engines also write zstd **data** files, which only the
`zstd` build decodes; a merge or compaction in the lean build names the file and the build
(`batch_err`) instead of parquet's "Disabled feature at compile time". Writes onto format
version 1 or 3 tables are refused where every write checks the table's partition spec.

---

## 8a. Merge — row-level upsert (`--merge-on`)

`IcebergSink::create_merge` turns a write into an upsert on key columns. It is **merge-on-read**
with Iceberg v2 **position deletes**, chosen over copy-on-write so a merge's cost follows the size of
the *delta*, not the table: no existing data file is rewritten.

```text
write phase (streaming; memory follows the delta's keys and the rows it supersedes)
  batch ──► PartitionedWriter ──► data/<partition>/<uuid>.parquet     (exactly as an append)
              │ placement of every row: (file slot, position)
              ▼
            MergeTracker: key bytes ──► latest (slot, pos)    a repeat of a key → the earlier
                          per-key-column min/max              (slot, pos) is "superseded"

finish phase
  prior manifests ──► live data files + their already-deleted positions
                      + another engine's equality deletes that reach them (§8n)
     for each live data file:
       manifest key bounds disjoint from the write's key range? ──► skip (pruned)
       else read ONLY the key columns (and those a delete matches on); a live row whose key
       the write carries ──► delete (file, pos)
  superseded positions in this write's own files ──► delete (file, pos)
  group by partition ──► data/<partition>/delete-<uuid>.parquet   (file_path, pos), sorted
  delete manifest (content = deletes) + data manifest ──► one snapshot, operation `overwrite`
```

The decisions that make it correct:

- **Placement is recorded at write time.** The partitioned writer reports where each row landed —
  its file's slot and its 0-based position in that file. That is exactly what a position delete
  names, so a key repeated within one write is resolved without re-reading anything: the earlier
  occurrence's `(slot, pos)` becomes a delete, and the last occurrence wins.
- **Deletes carry the deleted file's partition.** A reader applies a position delete only to data
  files in the delete file's own partition, so a delete written into the wrong partition is
  silently never applied. That is why the manifest reader decodes against the Avro schema each
  manifest carries (the partition record's layout depends on the spec) instead of assuming one.
- **Sequence numbers do the scoping.** The delete files and the new data files share the snapshot's
  sequence number, and a position delete applies to data files with a sequence number less than or
  equal to its own — so one snapshot's deletes reach both the old files and the ones it just wrote.
- **Never delete a dead row twice.** Before scanning a file, the merge reads the table's existing
  position-delete files; a row an earlier merge already removed is neither matched nor deleted
  again, so `total-position-deletes` stays exact and `inspect`'s live count is
  `total-records − total-position-deletes`.
- **Pruning only ever errs toward reading.** A file is skipped only when, for some key column, its
  manifest `[lower, upper]` bounds cannot overlap the write's `[min, max]`. Missing or malformed
  bounds never prune.
- **Null keys match nothing** (SQL `MERGE` semantics) and are appended, counted, and warned about.
- **Keys are compared exactly.** `int64`, `string`, `date`, `timestamp`, and `bool` keys are encoded
  to bytes (strings length-prefixed, so composite keys are unambiguous); `float64` is refused.

Memory is the trade: an append holds one row group, but a merge also holds **one entry per distinct
key in the delta** (the key's bytes plus a few dozen bytes) and the positions it deletes: one per
earlier repeat of a key in the input, one per prior row it replaces. It also loads the positions
earlier merges deleted, to skip them; those pile up until the table is compacted (§8b). It never
holds anything per live table row. A merge that loses a race to another writer is refused by the
commit guard (§8d) and run again.

**Where the table lives does not change the merge.** Every read of the existing table goes through
one trait, `TableFiles` — a whole file, a file's size, byte ranges of a file — implemented for local
disk (`LocalTableFiles`) and for an object store (`StoreFiles`, in `shapeshift-objstore`), and the
write half (`MergeWriter`) is shared by both sinks. Parquet is never read straight from the source:
the merge fetches a data file's footer, then — one row group at a time — exactly the byte ranges of
the key columns' chunks, and parquet decodes from that in-memory `RangeCache`. The file's size comes
from its manifest entry (`file_size_in_bytes`), so against an object store a data file costs one
footer `GET` and one coalesced ranged `GET` per row group — no `HEAD`, unless the recorded size
proves wrong and the footer cannot be found at it — where parquet's own sync reader would issue a
request per page header. The footer's read takes the file's last 64 KiB, so a smaller file arrives
whole with it, and a column chunk that read already holds is not fetched again: a small file is
one `GET`.

**Reads overlap.** A store answers each request in tens of milliseconds however many are in flight,
so reading one file after another leaves the merge waiting. The manifests, the delete files, and the
data files the merge must scan are each read by a small pool of threads — `TableFiles::readers`: 8
for an object store, up to 4 for local disk, `SHAPESHIFT_READERS` to override — and every result is
used in table order, so the delete files a merge writes do not depend on which read finished first.
Memory is bounded by one row group's key chunks *per reader*. The threads share `StoreFiles`' one
current-thread tokio runtime (whichever blocks on it first drives the I/O for all), and `StoreFiles`
has an HTTP client of its own that nothing else uses: a pooled keep-alive connection belongs to the
runtime it was opened on, and one reused from another runtime while its own is idle never sends its
request.

**Writes overlap too.** The object-store sink stages its delete files beside its data files, and
puts them, the manifests and the manifest list as one batch — 8 requests in flight, at most 16 MiB
of file bytes in memory (two 8 MiB parts, what one multipart upload held when uploads went one at a
time) — since nothing names those objects until the metadata file does. A file that fits in a part
is one `PUT`; a larger one is a multipart upload. Then the guarded metadata file, then
`version-hint.text`. If any put fails or the commit is refused, every object of the batch is
deleted again, so a failed write leaves nothing behind. Expiry deletes the same way, 8 at a time.

## 8b. Compaction — `shapeshift compact`

Merge-on-read makes every merge cheap and every read a little dearer: one more data file, one more
delete file every reader loads and applies, one more manifest (two, with the delete manifest).
`compact` (the `compact` module of `shapeshift-iceberg`) pays that back in one snapshot.

```text
current snapshot ──► live data files + the positions their delete files remove
                     + the equality deletes that reach each (another engine's, §8m)
  group by partition, in manifest order
    a file carrying a delete ─────────────► always rewritten (a position delete, or an
                                            equality delete that reaches it)
    a clean file below the target size ───► packed, if its partition has another to pack it with
    any other file ───────────────────────► kept
  bins of up to --target-file-size (by each input's live share of its bytes)
    each bin ──► read every column, one row group at a time; drop the deleted positions
                 and the rows an equality delete deletes; lay the rows out as the current
                 schema (a column a file lacks → its identity partition value, else null;
                 an int or float since promoted → long or double)
             ──► data/<partition>/<uuid>.parquet   (a bin with no live row writes nothing)
  (readers fetch the bins' files ahead of the one writer, in order — see below)
one data manifest:   ADDED (new files) · EXISTING (kept, original sequence numbers) · DELETED (inputs)
one delete manifest: DELETED (every delete file, an equality delete as one: content 2, its
                     equality_ids)                    ──► one snapshot, operation `replace`
```

The decisions that make it correct:

- **Every file carrying a delete is rewritten, so every delete file can go.** A delete file names
  the data files it applies to by path; once each of them is rewritten, the delete file applies to
  nothing live. The table ends with **no delete files**, `total-position-deletes` is 0, and
  `current_data_files` lists the table again.
- **Kept files keep their sequence numbers.** An entry a snapshot carries rather than adds must
  state its data sequence number explicitly (only an ADDED entry may inherit the manifest's). A
  delete written by a later merge applies to data files at or below its own number, and the kept
  files' numbers are below any later delete's, so later merges still reach them. The new files take
  the compaction's own number.
- **The snapshot is a `replace`.** The rows are unchanged; only the files holding them change. Its
  summary records what it removed (`deleted-data-files`, `removed-delete-files`,
  `removed-position-deletes`, and `removed-equality-delete-files` and
  `removed-equality-deletes` for another engine's) beside the usual totals.
- **One data manifest, whatever came before.** Every live entry is rewritten into it, so a reader
  of the new snapshot opens one data manifest however many merges built the table. The delete
  manifest records the delete files the snapshot removed and holds nothing live, so the next write
  does not carry it forward.
- **Earlier snapshots are left alone.** Their manifests and files are not touched, so time travel
  reads what it read before. Deleting the files only they read is snapshot expiry (§8c), a
  separate operation.
- **A file is checked as it is rewritten.** The rows read from a file must equal its manifest's
  `record_count`, and a column it stores must have the type the table says, or one Iceberg
  promotes to it (`int` to `long`, `float` to `double`). A mismatch stops the compaction before
  anything is committed, and the files it already wrote are removed.
- **A column a file lacks takes its partition's value.** A file migrated into a table often
  leaves out its identity partition columns (Hive keeps them in the directory names). The
  rewritten file holds the value the file's manifest entry records, as Iceberg's readers read
  it; a column with no such value, which the file predates, is null.

**Reads ahead, writes in order.** One writer copies the bins' files in table order, so the files it
writes do not depend on how the reads were scheduled. Ahead of it, `TableFiles::readers` readers (8
against an object store) each take the next file, across bins: its footer, then its row groups in
order. What they fetch waits for the writer in table order, about 16 MiB of it (`read_ahead` in
the `files` module), and the row group the writer needs next is always fetched, however large, so
the budget can slow reading but never stop it. A failed read is returned when the writer reaches
it; a reader that panics stops the others rather than leaving the writer waiting.

Memory is one output row group, the row group being copied, about 16 MiB of fetched bytes read
ahead, and the deleted positions of the table (the same list a merge loads). Reads go through
`TableFiles`, as a merge's do, so a local table and an object-store table compact with the same
code; the object-store variant stages the new files and uploads them before the metadata that names
them, `version-hint.text` last. A compaction runs longest of any commit, so it is the likeliest to
lose a race; the commit guard (§8d) refuses it and its files are removed.

## 8c. Snapshot expiry — `shapeshift expire`

Every commit keeps the whole history: each snapshot's manifest list, its manifests, and every file
they name stay on disk, so any snapshot can be time-travelled to. A compaction makes that
expensive: it rewrites the table's live rows and keeps its inputs for the snapshots before it.
`expire` (the `expire` module of `shapeshift-iceberg`) lets the old history go.

```text
keep: the current snapshot · every snapshot a ref names · the newest N of the current
      snapshot's ancestry (--retain-last) · every snapshot at or after the cutoff (--older-than)
read every snapshot's manifest list, then every manifest they name (once each; no data file)
needed  = retained snapshots' manifest lists + their manifests + the files those list as live
delete  = everything expired snapshots reference − needed − anything outside the table
publish v{N+1}.metadata.json without the expired snapshots, then version-hint.text
then    delete, one file at a time (a file already gone counts as deleted)
```

The decisions that make it safe:

- **Needed means live in a retained snapshot.** A file a retained snapshot lists only as removed
  (a DELETED entry, as a compaction writes) is not read by it, so it can go. A file listed as live
  by any retained snapshot stays, whichever snapshot wrote it. Paths are compared exactly as
  recorded: shapeshift writes each file's path once and carries it verbatim.
- **Never outside the table.** A file is deleted only if its recorded path lies under one of
  the table's anchors (below) or under where the table is now, and it is deleted at its key
  under where the table is now. A copy's paths name the original's directory: they are the
  copy's own files, deleted in the copy, never in the original. A path under no anchor (an
  engine's `write.data.path` elsewhere) is counted and left.
- **Anchors: where a moved table's paths point.** Paths are absolute, and a table that was
  moved, written to and moved again holds paths written at several directories. Every reader
  (append, merge, compact, expire, scan) resolves a path the same way: the table's anchors are
  its `location` plus the directory above `metadata/` of every snapshot's manifest list and
  every `metadata-log` entry (except files under the table's own `write.metadata.path`, which
  an engine keeps there wherever the table is); a path under one, cut at the longest on a path-component
  boundary, is read at that key where the table is now; a key with a `.` or `..` segment is
  refused; any other path is read where it says. A catalog's table has one anchor, its
  location, since its recorded paths are where its files are.
- **Commit first, delete after.** The metadata without the expired snapshots is published before
  any file is deleted. A crash in between leaves files nothing references, never a table that
  names a missing file.
- **The metadata keeps its shape.** The current snapshot and sequence numbers are unchanged;
  `refs` keep the references whose snapshot survives; `snapshot-log` keeps its newest entries up
  to the first expired one, so it stays the current snapshot's unbroken history; the superseded
  metadata file goes into `metadata-log`. Retained snapshots can still name an expired parent, as
  Iceberg allows.
- **Old `metadata.json` files are kept.** Each commit leaves one; they are small, and deleting
  them is a separate retention setting in Iceberg as well.

Memory is the manifest entries of the table's history, read once; no data file is opened. The
reads go through the merge's reader pool (§8a: 8 at a time against an object store, where they are
what planning costs), and the plan is built from them in table order, so it does not depend on which
read finished first. Against an object store the metadata is put, then the files go to the store's many-delete call (on S3 one
`DeleteObjects` request per thousand keys; any key it does not confirm is retried alone). If another
writer commits after the plan is made, the commit guard (§8d) refuses the expiry before anything is
deleted. A reader still on an expired snapshot loses its files.

## 8d. Concurrent writers — the commit guard

Every commit — an append, a merge, a compaction, an expiry — builds on the version it loaded and
publishes the next one. Without a guard, two writers that loaded version N both write
`v{N+1}.metadata.json`, and the second silently replaces the first: its snapshot, and every row in
it, is gone, while its writer reported success. Measured, not assumed: four writers merging into one
table while a janitor compacted and expired it lost 400-odd of ~580 rows their writers had been
told were committed, and other runs crashed on a half-written `version-hint.text`.

```text
commit(N+1):
  data files, delete files, manifests, manifest list      fresh names; nothing can collide
  create metadata/v{N+1}.metadata.json — only if absent   THE commit point
      local:  write .v{N+1}.<uuid>.tmp, fsync, hard_link → the name (fails if it exists)
      store:  put with PutMode::Create (S3: If-None-Match: *; GCS, Azure: their preconditions)
      taken by a successor of N  → ShapeError::Conflict, everything above is removed, CLI exit 75
      taken by anything else     → a leftover from an earlier table: an error that says how to clear it
  version-hint.text := N+1 — atomically (temp + rename), and only if no N+2 exists yet
read(version):
  hint (0 if missing), then v+1, v+2, … while each file exists and its metadata-log names the one before
```

The decisions that make it hold:

- **The metadata file is the commit, the hint is a hint.** Creating `v{N+1}` is atomic and
  exclusive, so exactly one writer wins each version. The hint is written after, so a crash or a
  slower writer can leave it behind; readers and writers walk forward past it, so a committed
  snapshot is never lost behind a stale hint and a writer never wedges on one.
- **Only successors count.** A later file is followed only if its `metadata-log` names the version
  before it. shapeshift 0.3 and earlier rewrote `v1` in place on a write without `--append`,
  leaving older `v2`… beside it; those never continue from the rewritten `v1`, so they are not
  mistaken for commits. A write without `--append` now replaces the table *as the next version*,
  recording its predecessor, so it never needs to overwrite anything.
- **The loser leaves nothing.** A refused writer deletes the data, delete and manifest files it
  staged (locally, or in one many-delete call in a store). Its run reported nothing as committed,
  and running it again rebuilds it on the winner's version.
- **An error is not a refusal.** On a store a commit's error can hide a put that landed: a 5xx
  after the store applied it is retried and the retry fails as "already exists", and a timeout
  can come back for a put that went through. So the metadata key is read back; holding this
  write's exact bytes, the commit stands. Holding another writer's, it is refused as above. If the
  outcome stays unknown, the error is returned and the staged files are left in place: an orphan
  costs storage, a deleted file of a committed snapshot breaks every reader.
- **A failure after the table moved on is a conflict.** A merge reads the files of the version it
  loaded; a compaction plus an expiry committed meanwhile can delete them. The resulting
  missing-file error is reported as `Conflict` — the retry, not the I/O, is the remedy.
- **Retrying is the caller's job.** The engine refuses rather than serialises: exit status 75
  (`EX_TEMPFAIL`) tells an orchestrator to run the step again. Serialising writers belongs to a
  catalog.
- **The store must honour the precondition.** AWS S3 (since 2024), GCS, Azure, MinIO and R2 do;
  a store that ignores `If-None-Match` accepts both puts and cannot be guarded.

`examples/merge/race_writers.py` checks it end to end with real processes, on local disk and over
the S3 protocol, and its `--negative-control` mode demonstrates the loss on a build without it.

## 8e. Catalog commits — `--catalog` (0.5)

A table an Iceberg REST catalog names has another commit point: not the next metadata file, but
the catalog's pointer to the table's current metadata. shapeshift is a client here. The catalog
checks each commit against the table as it stands and applies it or refuses it.

Credentials come from the environment (SPEC §5a): a bearer token sent as is, or OAuth2 client
credentials exchanged at the token endpoint (`{uri}/v1/oauth/tokens`, or the one named) for a
token. One `RestCatalog` serves a whole run across several short-lived runtimes, so it holds the
token behind a plain mutex and fetches a fresh one before any request once nine tenths of its life
have passed; a commit that cannot get a token is refused, since it never left. Headers carrying a
token are marked sensitive, and `CatalogAuth`'s `Debug` prints none of the secrets.

```text
auth:   POST {token endpoint}  grant_type=client_credentials  (with a credential; again near expiry)
open:   GET  /v1/config[?warehouse=]                   the catalog's prefix, if it has one
        GET  …/namespaces/{ns}/tables/{t}             metadata, location, main's snapshot
             404 → POST …/namespaces/{ns}/tables       create it empty (this run's schema + spec)
                   409 → load the one another writer created
        evolve fields against its schema; partitioning must match; data without --append → refuse
write:  data files, manifests, manifest list          under the table's location, any store
commit: POST …/namespaces/{ns}/tables/{t}
          requirements  assert-table-uuid, assert-ref-snapshot-id (main as loaded)
                        + assert-current-schema-id, assert-last-assigned-field-id (new schema)
          updates       [add-schema, set-current-schema -1,] add-snapshot, set-snapshot-ref main
        200                              committed
        409                              refused by another writer → rebase (below)
        other 4xx, connection never made refused (never applied) → error, files removed
        5xx, timeout, dropped connection → load the table again:
            this snapshot in it                  committed
            main moved, this snapshot absent     refused by another writer → rebase
            main unmoved, this snapshot absent   send the same commit again (≤ 3 times);
                                                 a refused copy → load: this snapshot in it = committed
            no table to load, load failed        unknown → error, files stay
rebase (an append, ≤ 16 times, after a random pause of up to 20 ms × 2ⁿ):
        load the table; table-uuid, location, schema and partition spec as loaded? else Conflict
        remove the refused attempt's manifest + manifest list   (data files stay)
        build a new snapshot on the new head over the same data files, put its manifest + list
        commit again                                             past the bound → Conflict, exit 75

merge (--merge-on): open as above; at finish read the head's key columns and delete files
        write:  data files + delete files, manifests (+ delete manifest), manifest list
        commit: as above; 409 / main moved → Conflict, exit 75, every file removed (no rebase)
        a read that fails after main moved → Conflict (another writer's compaction or expiry)
compact --catalog: load (must exist); read the head; write the rewritten files at its location
        commit: a `replace` snapshot, as above, no rebase
expire --catalog:  load (must exist); plan against the head as loaded
        commit: POST …/tables/{t}
          requirements  assert-table-uuid, assert-ref-snapshot-id for main AND every other ref
          updates       remove-snapshots [the expired ids]
        lost answer → load: none of the ids left = committed; some left and a ref moved =
                      refused; some left, nothing moved = send it again (≤ 3), else unknown
        committed → delete the files only the expired snapshots read; else delete nothing
```

- **The snapshot is built as for any append.** `build_metadata_artifacts` runs against the
  metadata the catalog returned; `catalog_commit` reads the new snapshot (and, when columns were
  added, the new schema) out of the result and sends them as updates. The metadata file it built
  is never written: the catalog writes its own, so a catalog commit has no `vN`.
- **The requirement is the guard.** `assert-ref-snapshot-id` is the catalog's form of "create
  `v{N+1}` only if absent": of two writers that loaded the same `main`, the catalog applies one.
  The table's uuid is asserted too, so a table dropped and recreated under the same name refuses
  a commit built for the old one.
- **An unanswered commit is judged by the table** (`judge_reload`). A timeout does not cancel a
  request the catalog is still applying, so a table whose `main` has not moved may yet take it.
  The same commit can then be sent again: every copy asserts the same head and adds the same
  snapshot id, so at most one copy ever applies, and the table shows which outcome happened. A
  copy that is refused is checked against the table before anything is deleted or rebuilt, since
  the refusal may be because the first copy landed. Once `main` has moved to another snapshot,
  no copy's requirement can hold again, so the attempt's files can go.
- **An append rebases; a planned write would not.** An append's data files do not depend on what
  the table holds, so after another writer's commit only its manifest list (and the snapshot
  over it) is built again, on the new head, with a fresh snapshot id; the refused attempt's
  manifest and list are removed, the data files reused. The rebuild is refused
  (`rebase_blocked`) if the table's identity, location, schema or partition spec moved, since
  the files were written for those. A merge, compaction or expiry was planned against the head
  it read, so through the catalog none of them rebases: a merge found the rows it replaces in
  that head (another writer may have added rows with the same keys), a compaction rewrote files
  another writer may have deleted rows from, and an expiry chose which files only the old
  snapshots read. They are sent with `max_rebases` 0 and exit 75 on a refusal.
- **An expiry is a commit with no snapshot** (`expiry_commit`, `CommitEffect::RemovesSnapshots`).
  It asserts `main` and every other ref as loaded, since its plan kept every snapshot a ref
  pointed at and a ref moved onto an expired one would be left naming deleted files. A lost
  answer is judged by `judge_removal`: snapshot ids are never reused, so an expired id still in
  the table means the commit has not applied, and it never can once an asserted ref has moved.
  Files are deleted only after the commit is known to have landed; an expiry that stays unknown
  deletes nothing, and running it again is safe (the files it would have deleted are left
  unreferenced). A ref created while it runs cannot be asserted: the protocol has no "no other
  ref" requirement, and a catalog may drop a ref left pointing at a removed snapshot.
- **A table holding data needs `--append`.** Replacing a catalog table's contents is an overwrite
  snapshot, a separate feature; a write without `--append` onto data is refused before anything
  is staged. An empty table, just created or made by DDL in another engine, is written to.
- **No new dependency.** The client uses the `reqwest` that `object_store` already links, without
  a connection pool, so each call gets a connection opened for it.

Verified three ways: a stand-in catalog in `shapeshift-objstore`'s tests applies commits like a
real one and can fail each in every way a client can see (409, 5xx before or after applying, a
dropped connection, an answer after the client gave up); Apache Iceberg's reference REST server
(SQLite-backed), with DuckDB attaching the same catalog and reading every table back; and real
concurrent writers against that server, where every run commits (12 writers starting together
needed up to 5 rebases each), every snapshot is claimed by one run, no refused attempt's files
remain, and DuckDB reads exactly the committed runs' rows. Merge, compaction and expiry through
the catalog are covered by the stand-in: every refusal they meet (another writer's commit, a ref
moved under an expiry, an earlier attempt of the run) leaves nothing behind and is never
rebuilt, a lost answer settles by the table, and an expiry deletes exactly the files its dry run
named once its commit lands.

## 8f. Run ids — retries that never append twice (0.5)

An orchestrator retries a failed run, and hands a run to another worker when the first stops
answering. Losing contact is not proof the first attempt stopped: it may still be committing. Two
attempts of one append would then both land, and the table would hold the rows twice. A run id
closes that. The caller gives every attempt of a run the same id (`shape --run-id`), and the
table's own history records which run each snapshot came from.

```text
snapshot summary  shapeshift.run-id   the caller's id (when given)
                  shapeshift.version  the engine that wrote it (always)
                  shapeshift.rebases  rebuilds before it landed (a catalog append, when > 0)

before reading    the table holds a snapshot with this run id → report it, write nothing
at finish         the table the sink loaded holds it           → remove this attempt's files
on a refusal      reload; the head's history holds it         → remove this attempt's files,
                  (guard or catalog, before any rebase)           report that snapshot (exit 0)
                  otherwise                                    → as before: rebase, or exit 75
```

- **The table is the record.** No ledger beside the table, no lock: an attempt reads the same
  metadata a reader does. `snapshot_of_run` scans the snapshots still in the history, so the
  record lasts as long as the snapshot does (an expiry that removes it removes the record).
- **Every path checks it.** A path table's guard refusal (`moved_on` for a merge that found the
  table moved), an object-store guard refusal, and a catalog 409 all reload and look before
  failing or rebuilding. The catalog loop does so even when no rebuild is left, so the bound on
  rebases never turns an earlier attempt's success into an exit 75.
- **Ids are opaque and caller-owned.** shapeshift checks their shape (`validate_run_id`) and
  compares them byte for byte. One id per run, shared by its attempts; two runs given one id
  would be taken for one.

Verified by deterministic races in each crate (two attempts built on one version, local, object
store and the stand-in catalog, plus an attempt that begins after the run committed), mutants of
every check, and the reference REST server: 20 runs started as 4 concurrent attempts each landed
exactly once, every late retry read nothing, no attempt left a file, and DuckDB read each run's
rows once.

## 8g. Relocation — `shapeshift relocate` (0.5)

A table records absolute paths, and a write into a moved table records its files under the new
place while `location` keeps the old one, so a table can hold paths written at several
directories. Every reader finds a recorded path the same way, through the table's **anchors**:
its `location` plus the directory above `metadata/` of every snapshot's manifest list and every
`metadata-log` entry, except those under the table's own `write.metadata.path`. A path under one
(cut at the longest, on a path-component boundary) is read
at that key where the table is now; a key with `.` or `..` is refused; any other path is read
where it says. `relocate` uses the same keys to write the new paths.

```text
read   metadata (current version N)          anchors = location + every place it was written at
check  manifest lists, then manifests, then every live file a snapshot reads, against ONE listing
       of the table: anything missing → refused, naming it, nothing written
ask    each anchor that is not here: a table still answers there (or cannot be checked)
       → refused unless --moved (same table-uuid) or --copy (a new one); none answers → a move
write  (new names, beside the old)
       position delete files whose rows name a moved data file: paths replaced, rows re-sorted
         by (file_path, pos); other columns carried; size, file_path bounds, column sizes and
         split offsets read back from the new file
       manifests naming a moved or rewritten file: transcoded (decoded against their own schema,
         every other value written back as it was), one uncompressed block
       manifest lists naming a moved or rewritten manifest: transcoded, its new path and length
commit v{N+1}.metadata.json through the guard: location, every manifest-list, metadata-log,
       statistics paths, the table's own path properties; table-uuid if a copy
then   version-hint.text; then the superseded files (the rewritten ones' old copies) removed
with --catalog: POST …/namespaces/{ns}/register {name, metadata-location} (never overwrite)
       409, 5xx or a lost answer → load the name: at this file = already registered;
       at another = refused (the relocation stands; nothing in the catalog changed)
```

- **Transcoded, not re-modelled.** A manifest another engine wrote carries fields shapeshift
  never writes (column sizes, split offsets, sort order ids, `referenced_data_file`, partition
  summaries in a list). Decoding into shapeshift's own entry model would drop them, so the file is
  decoded into values that keep everything (floats and fixed values as their bytes, an enum's
  index, a union's branch) and encoded back against the same schema. The header keeps every key
  but the codec.
- **Delete files are rewritten, not just re-pointed.** A reader applies a position delete only to
  the data file whose path it names exactly. A relocation that rewrote the manifests but not the
  delete files would bring every deleted row back; the tests catch a build that skips them.
- **Data files are never touched**, and nothing is overwritten: a refused commit (another writer
  first: exit 75) removes what the relocation wrote, and the table is as it was.
- **The reader contract is `expire`'s.** A reader that loaded the previous version can find a
  superseded file gone and fails rather than reading wrong rows; relocate before pointing readers
  at the new place. A writer that loaded it loses the commit guard to the relocation (exit 75):
  a table at a path has no rebase, so nothing republishes a superseded file.
- **Registering is last, and never replaces.** The catalog records where the metadata file is,
  so it is registered only once every path names where the table is. A local table registers
  by its plain path, and the catalog write path opens a plain absolute location as `file://`.
  An unclear answer is settled by loading the name. It is done when the catalog holds this
  file, or a later version whose `metadata-log` names it (written through the catalog since,
  until the catalog trims the log). The table's uuid is not enough: a move keeps it, so the
  same table still held at its old place would pass.
- **`s3a://` is S3.** A table Spark recorded as `s3a://` and reached as `s3://` is not "moved",
  and a relocation keeps its spelling, so its other readers keep their client.

## 8h. Change feeds — `changes:` (0.6)

A change feed is a merge whose rows say what happened. The spec's `changes:` block names the
field that says it (`op`, with its values per kind: insert, update, delete, skip), where the row
is in each record (`row`), where a delete's key is (`key_from`), and which output columns version
a change (`order_by`). A preset (`debezium-postgres`, `debezium-mysql`, `flink-cdc`) fills these in
and adds the version columns. The shaper classifies each record before shaping it, and the merge
writer of §8a takes the kind with the row:

- **An upsert** is §8a's merge: the row replaces the key's live row, with a position delete.
- **A delete** writes only the position delete: the key's live row goes, and nothing is
  appended.
- **With `order_by`**, a change wins only if it is newer than the key's live row (compared on
  the order columns, as the table records them), so a feed delivered out of order, or replayed,
  ends in the same state, for a deleted key while its tombstone is kept (below). A change that
  is not newer is counted *stale* and changes nothing. A
  table records its order (`shapeshift.changes.order-by`) and refuses a merge ordered another way.
- **`apply: changelog`** skips all of this and appends every change with an `_op` column.

**Tombstones.** With `order_by`, a deleted key leaves no row to compare a late change against,
so the delete itself is remembered: its key and version, for `changes.tombstone_retention`
(default 7 days). They are kept in one Puffin file under `metadata/`, named twice: in every
snapshot's summary (`shapeshift.tombstones`, with its count, size and the snapshot that wrote
it) and in the table's `statistics` list (Iceberg's place for a snapshot's statistics files).
The current
tombstones are those the nearest snapshot in the current snapshot's ancestry names, since a write
by another engine names none. A merge with `order_by` reads them, drops the ones a newer change
superseded (the key was re-created) and the ones past retention, adds its own deletes, and
writes a new file whole: its size is the deletes of the retention window, not the table. Every
other shapeshift write (an append, `compact`) names the same file again, unchanged. If the file
a snapshot names cannot be read, a merge with `order_by` is refused with the path and the
reason: nothing is merged on a guess. `expire` deletes a tombstone file only when no kept
snapshot names it, and a REST catalog commit sends `set-statistics` / `remove-statistics`. The format of this state is the table property
`shapeshift.changes.format`; a build that does not know the value refuses to write the table.

**Debezium's snapshot rows.** A row the connector read from the table as it stood (`op: r`) is
given the lowest version of its preset (`cdc_lsn` 0; an empty `cdc_file` at position 0), so
every change outranks it: a transaction open across the initial snapshot commits after it with
lower LSNs, and its updates and deletes must still win.

## 8i. Synced tables — `sync` (0.7)

`shapeshift sync --spec …` keeps an Iceberg table level with one database table. It has two
inputs. The **seed** is the database table, read in chunks by primary key. The **feed** is a
topic (§10c) or a log (§10d) of that table's changes, as a capture such as Debezium writes them.
A step is one `shape` run of the spec with `sync_step` set: the next seed chunk, then the feed
drained, all committed in one snapshot. Nothing is kept between steps but the table, and a step
is bounded: running it again and again is the orchestrator's job (§14).

```text
sync step  (a shape run, sync_step = true)
  table metadata ──► shapeshift.sync.seed ──► next chunk:  WHERE (key) > (after)
                                                            ORDER BY key LIMIT chunk
                     each row as a snapshot read: op = r, source.lsn = 0
                 ──► shapeshift.source.<kafka|log> ──► open the feed there; drain to its end
  records = seed chunk, then the feed's changes          one iterator, the seed first
  shaper ──► merge writer (§8a, §8h)
  table's position moved since the run opened?  ──► conflict (exit 75)
  Sink::set_source_position(kind, {"at", "of"})
  no row, position unchanged, seed unchanged?   ──► commit nothing
  tombstone retention covers the topic's retention.ms?   else refused
  state = seeding | level | catching-up
  Sink::set_summary(shapeshift.sync.seed, shapeshift.sync.state)
  finish()  ──  one snapshot: rows, feed position, seed position, state
  then: prune the log, if the feed is one (§10d)
```

**What the table records.** Three snapshot-summary keys, all in the commit that lands the rows:

| Key | Value |
|---|---|
| `shapeshift.source.kafka` or `shapeshift.source.log` | `{"at": <position>, "of": <identity>}` (§10c, §10d) |
| `shapeshift.sync.seed` | `{"of": {system, database, table}, "after": [last key read, as text], "key": [columns], "key_types": [...], "done", "rows", "from_lsn", "from_gtid"}` |
| `shapeshift.sync.state` | `seeding`, `level` or `catching-up` |

Every snapshot written onto the table carries these keys forward, and a reader takes each from
the nearest snapshot in the current snapshot's ancestry that has it (`carried`). So an append by
another writer, a `compact`, or an `expire` of the snapshot that wrote them loses nothing. A
table records the position of one feed kind only, and a position of another kind is refused.

**The seed.** For Postgres, a chunk is `WHERE (k1, k2, …) > ($after) ORDER BY k1, k2, … LIMIT
chunk`, a row comparison on the primary key, one short read each (default chunk 50,000). A
MySQL seed pages by its primary key in the same way, through `shapeshift-source-mysql`. The
chunk is read whole before the feed opens and chained ahead of it. Each row is written as Debezium writes a read of its snapshot (`op: r`,
`source.lsn` 0), so the preset gives it the lowest version, and every change to its key
outranks it (§8h): a change wins whether it lands before the seed row or after. `after` is
recorded with the key's columns and their types, so a later step compares keys the same way. A
key recorded without its types reads as none, and a recorded seed of another table is refused:
seeding on would mix two tables in one.

**A seed from a replica.** The step watches the changes it drains for the lowest `source.lsn`
(Postgres) and the first `source.gtid` (MySQL) and records them (`from_lsn`, `from_gtid`). A
seed read from a standby or a replica waits until it has replayed past that point: a row read
before then could be older than every change the feed holds for it. A waiting step reads no
chunk; its feed still drains.

**State.** `seeding` while chunks remain. Then `level` when the step applied every change its
feed held (the head read after the drain shows nothing waiting), or the lag left is within
`sync.level_within`, and it rejected none; `catching-up` otherwise (`state_of`). The head is
read before the commit, so the state committed is the state judged.

**Invariants.**

- **A step is safe to run again.** The rows, the feed's position and the seed's position are one
  commit. A step that fails commits none of them, and the next step starts from the last commit.
- **A step is never rebased.** Before it sets the position, a resumed run reads the table's
  position again. If another writer (another step, an adoption) moved it, the run is a conflict
  (exit 75) and nothing is written. A commit after that read is caught by the commit guard: a
  write that carries a position is never rebuilt onto another writer's commit, on a disk, in a
  store or through a catalog.
- **A lost position is told from a moved one.** A feed's `PositionLost` (records gone between the
  position and the end) is re-judged by reading the table's position again: moved, it is a
  conflict to run again; unmoved, the records are gone, and only a resync (§8j) mends the table
  (`lost_or_moved`).
- **A step with nothing new commits nothing**: no row, the feed's position unchanged, and the
  seed unchanged. It still reports the state, and still prunes a log.
- **Tombstones outlast the feed.** `changes.tombstone_retention` must be at least as long as the
  feed keeps a change: a log's `retain`, checked before the step reads, or a topic's
  `retention.ms`, read from the head before the commit. Otherwise a change read again (a replay,
  or a capture sending it again) for a key deleted earlier would bring the row back. Shorter is
  refused. A feed that keeps changes for good holds the tombstones to nothing.

**Bounded memory.** One seed chunk (at most `sync.seed.chunk` rows, held as `Vec<Value>`), one
feed batch (a topic's 500 records) or one line (a log's), and what the merge itself holds
(§8a).

## 8j. A rebuild and its adoption (0.7)

A synced table whose changes have a hole the feed cannot fill (a failover that lost changes, a
truncate, the feed's retention outrun) is **rebuilt beside itself**, and the rebuild is made the
table in one commit, so no reader of the table stops.

```text
<table>/                            the table: a directory, a store URL, or a catalog's location
<table>/resync/<name>/              the rebuild: an ordinary table, stepped by `sync --into`
    log-start.json                  over a log, from its first step until its first commit
    metadata/adoption.lock          while `sync adopt` runs
    metadata/adoption.json          the marker: from before the adoption reads, to the end
    adopted.json                    the record: written by the clean-up, kept after it
```

**The rebuild.** `sync --into <table>/resync/<name>` is an ordinary step with the rebuild as its
output and three settings changed: a topic starts at its end, whatever `source.kafka.start`
says; a log starts at its head; and a rebuild never prunes the log. Its seed reads the database
from then on, so no change from before the hole is replayed over a seeded row. A rebuild whose
seed is recorded with no feed position is refused, since its feed would start at the end again,
past changes to rows already seeded. A rebuild must lie under the table's `resync/`, so its
files become the table's to expire. For a catalog's table, the rebuild is a table at
`<location>/resync/<name>` with no catalog, made once by `make_rebuild_like` from the table's
current schema, partition spec and sort order, with a `table-uuid` of its own and no snapshot.
The catalog may number columns its own way; made like this, the rebuild keeps the table's field
ids.

**The log is held for a rebuild.** The table's prune (§10d) must not delete what a rebuild has
yet to read. A rebuild that has committed records its position. Before that it has none, so its
first step writes `log-start.json`, `{"at": <the log's head>, "of": "log <id>"}`, before its
source opens:

- It is staged under a name of its own, synced, then hard-linked into place, which succeeds only
  where no file is. Where links are not available, it is created in place with create-new. In a
  store, it is one conditional put.
- One already there (another first step's, running or stopped) is kept, never moved forward. One
  that holds nothing of this log (part-written, or another log's) is mended back to record 0.
- The first step that finds a committed position removes it.

The prune reads each rebuild under `resync/`, walking at most 10,000 directories: its committed
position; else its start; else its commit, read again (`start_or_commit`). A step removes the
start only once a commit names its position, so a reader that sees neither has raced a commit,
and the second read finds it. An adopted rebuild holds nothing.

**The adoption.** `sync adopt --from <table>/resync/<name>` commits one `overwrite` snapshot to
the table: every live file of the table removed, every live file of the rebuild added. The
rebuild's feed position, seed, state, change order and tombstones become the table's, recorded
on that snapshot, so nothing comes back from the table's history with its hole. Files keep
their content and their paths. They are added with the new snapshot's sequence number (the
table's last plus one), so a position delete still reaches only the data file it names. The
steps, in order:

```text
finished before?  adopted.json beside the rebuild, its snapshot in the table ──► report it, stop
lock              metadata/adoption.lock, create-new; there already ──► refused
read the table, then the marker:
   its snapshot is in the table         ──► clean-up only
   table version ≠ marker's base        ──► refused: whether it landed cannot be told
   table version = marker's base        ──► begin again with the marker's snapshot id
   no marker                            ──► a fresh snapshot id
marker            metadata/adoption.json: create (or replace, begun again)
claim             publish the rebuild's version v+1, the same state, create-if-absent
                  marker += claimed = v+1, claimed_uuid, claimed_from = sha256 of v's metadata file
read the rebuild (v); the caller's checks (`sync adopt`):
                  state level · seed done · seed's table = table's · feed's `of` = table's
                  · over a log, every record from its position to the head still there
shape             same fields and ids · same partitioning · the table's carried keys ⊆ the
                  rebuild's · same change order
files             both tables' live files (an equality delete is refused) · every added file
                  lies under the rebuild, links resolved, and is no link itself
tombstones        written again as metadata/tombstones-<fresh uuid>.puffin in the table
snapshot          overwrite, sequence number = last + 1
rebuild still v?  else conflict (exit 75)
commit            the table's guarded commit
   error: read the table back ── landed: go on · not landed: undo, conflict · unknown: keep all
clean-up          delete what the rebuild's metadata names and no snapshot of the table names
                  marker: files_dropped · write adopted.json · remove metadata/, marker last
```

**Why each part is there.**

- **The lock** makes one adoption of a rebuild run at a time. A run that crashes leaves it, and
  the next is refused until someone deletes it. It records the process id, the host and the time
  it was taken, for that judgment; a run removes it on exit only while it still holds what this
  run wrote.
- **The marker comes before the read.** From then on every local commit to the rebuild is
  refused just before it publishes (`refuse_if_adopted`), and `sync --into` refuses to start a
  step. So the rebuild the adoption reads is the rebuild it adopts.
- **The claim closes the gap** between a step's look for the marker and its publish. A step that
  looked before the marker and publishes after finds version v+1 taken, and lands nothing (exit
  75). A step that published first makes the claim the conflict instead, and the adoption is run
  again. The claim stays whatever happens: removed, a writer that read it could publish past a
  hole.
- **A lost answer.** A commit whose call fails is judged by reading the table back: its snapshot
  there is landed; absent, nothing landed, and the run undoes what it made (its tombstone file
  and its marker; the claim stays); unreadable, the marker and the files are kept. A run again
  reads the marker as above. Begun again, it uses the same snapshot id onto the same base, so at
  most one of the two commits can land.
- **Run again after it finished.** The clean-up writes `adopted.json` (the marker's content)
  beside the rebuild's files before it removes any metadata. A run again finds it and the
  snapshot in the table's history, and reports the earlier result.
- **A late commit to the rebuild.** A step that looked before the marker can stall until the
  clean-up has removed the rebuild's metadata (the claim among it), and then publish. So every
  local commit, after it publishes, reads `adopted.json` if there is one (`take_back_if_adopted`,
  `read_by_adoption`):

  | The commit | Verdict | What happens |
  |---|---|---|
  | at or past `claimed`, or of another `table-uuid` | not read | its metadata file is removed; it fails |
  | at the version the claim was made from, its metadata file's SHA-256 = `claimed_from` | read | kept; its files are the table's |
  | at that version, another SHA-256 | not read | removed; it fails |
  | below that version, or a record with no `claimed_from` | unknown | kept, and it fails |

- **Only names it made.** The tombstone file goes under a name the run makes fresh, created only
  where none is. A name in a marker proves nothing (anyone who can write the rebuild can write a
  marker), so nothing a marker names is written or deleted.
- **The clean-up never deletes a table's file.** It deletes only what the rebuild's metadata
  names and no snapshot of the table names; nothing is found by walking a directory. Before it
  removes `metadata/`, it checks the directory is still the one it checked (device and inode on
  Unix), so one put in its place is not emptied. A clean-up that stops short is reported
  (`clean_up_stopped`); the adoption stands, and a run again finishes it.

**In an object store.** The same rules and the same snapshot, in `shapeshift-objstore`'s
`adopt`. The lock, the marker, the claim and every metadata file are created with the store's
conditional create (`If-None-Match: *` on S3). Only a table directly under a `resync/` makes the
two looks, one `HEAD` for the marker before its commit and one `GET` for the record after
(`is_rebuild`), so other tables pay nothing. A store may apply a write after it answered, so a
commit whose answer was lost is never taken as not landed from a read just after it: the marker
and files are kept for a run again.

**Through a REST catalog.** The catalog names its own metadata files, so the marker records what
the adoption was built on in place of a version: the snapshot `main` named and the table's
`table-uuid` (`CatalogBase`). A run again judges the earlier attempt from the table as loaded:

| What the table shows | Verdict | Next |
|---|---|---|
| the attempt's snapshot is in it | landed | clean-up only |
| `main` where it was | may land | begun again as the same snapshot onto the same base |
| `main` moved past it on another line | never | begun afresh |
| history no longer reaches the base, or another `table-uuid` | cannot be told | refused |

A table made again under the same name (another `table-uuid`) names none of the rebuild's files,
while the one adopted into may still hold them: the clean-up stops, deleting nothing, and keeps
the marker. When a commit was refused and an earlier attempt of the same snapshot id may have
landed, the snapshot's manifest-list file name, made fresh by each attempt, tells whose commit
the table holds (`whose`).

**Bounded memory.** The adoption holds both tables' live-file lists and the file names their
metadata name, never their data. A rebuild's start is read to 64 KiB at most.

## 8k. Where a catalog's tables may be (0.7)

A REST catalog says where a table is (its `location`). A run writes the table's files there with
this machine's store credentials, and deletes only what it wrote there. A catalog that can give
a table any location therefore points those credentials at whatever they reach.
`SHAPESHIFT_CATALOG_LOCATIONS` bounds the location.

- **Read once**, with the catalog's other variables, into `CatalogConnection.locations`
  (`locations_from_vars`). It is a comma-separated list of directory URLs in a store (`s3://`,
  `gs://`, `az://`, `file:/`). A place with a `.` or `..` part, or with `%2e`, `%2f` or `%5c` in
  a part, is refused, so the place matched is the one written. A store with no bucket (`s3://`)
  and `file:/` alone are not places. Set to nothing (blank, or only commas) is refused, not read
  as unset, which would trust the catalog with every place. A value that is not UTF-8 is refused.
- **Matched as the store opens it.** `within(place, location)` reads both with `StorePlace::of`,
  resolved and decoded as the store client opens them. A location is under a place when the
  scheme, user, host and port are the same (the bucket, or the container and account) and the
  place's key is a prefix of the location's, part by part. So `file:///x` and `file:/x` are one,
  and `…/wh/%2e%2e/etc` is `…/etc`, under no place `…/wh`. A location that does not read so
  matches none.
- **Applied where a table enters a run.** `RestCatalog::placed` runs on every load, on a
  create's answer, and on the load after a create whose answer said nothing, before anything of
  the table is read, written or deleted. Every command that reaches a catalog comes through
  those calls: a write, `compact`, `expire`, `check`, a resync's rebuild and adoption, and the
  prune over a log. A refused table stays in the catalog. The error says to drop it only when
  this run made it, or when it is empty and nothing else uses it; a table that holds data is
  another writer's and is left.
- **What it does not bound: reads.** A table under a place can name files elsewhere in the same
  store, and a run reads them. Store credentials scoped to the warehouse bound reads, in the
  store itself.
- **Unset**, the catalog is trusted with the place, as its own writers trust it.

## 8l. Equality deletes in `check` (0.7)

`check` (SPEC §7b) reads tables other engines write, and Flink's upsert mode writes equality
deletes: files of key values, their columns named by field id (`equality_ids`), each deleting
every older row with those values. `check` only reads, so it applies them
(`shapeshift-iceberg/src/equality.rs`); a compaction applies them as it rewrites, and removes them
(§8m), and a merge applies them to the rows it matches (§8n).

```text
manifests ─▶ live data files to read ──────────▶ the lowest data sequence number, of all of
         │                                     them and of each partition
         └─▶ live equality-delete files ──▶ load: only those above it in their scope
                                             (columns, spec + partition | everywhere)
                                             key ─▶ highest sequence number listing it
data file ─▶ for_file(spec, partition, seq): the scopes that reach it, with a key above seq
batch     ─▶ deleted_rows: each row's key per set of columns ─▶ with the position deletes ─▶ rules
```

- **Which delete reaches which row.** Iceberg's rule: the delete file's data sequence number is
  above the data file's (each upsert commit deletes the keys it writes, and must not delete the
  rows it writes with them), and the delete file is of the data file's spec and partition, or
  of a spec that partitions nothing (no field, or only `void` ones), which reaches every file.
  A key is held once per scope with the highest sequence number of a file listing it, so a key
  deleted, written again and deleted again deletes up to its last listing.
- **Keys by Iceberg's types, not Arrow's.** A key is each column's kind, then its value: an
  `int` promoted to `long` and a `float` to `double` compare as one, a timestamp in any unit as
  nanoseconds, NaN equal to NaN and `-0.0` apart from `0.0` (as Iceberg's Java readers compare
  them), a null equal to a null. Strings and binaries carry their length, so two columns never
  run together.
- **A column a data file lacks** takes its value as a rule's column does: the file's column by
  field id, else its identity partition value from the manifest, else a column the name mapping
  finds, else the field's initial default, else null. A value from the metadata is encoded once
  per file (`value_key`), as the same value read from a file would be.
- **Bounded memory.** Only the delete files that can reach a file read are opened: of a
  partition a file read is of (or of every partition), above the lowest sequence number among
  those files. Only their key columns are read, and a data file reads its key columns only
  where a delete reaches it. A check since a recent snapshot reads few. The keys count against
  512 MiB (`MAX_KEY_BYTES`, an estimate: each key's bytes and 112 for its slot in the map and
  its allocation; while the map grows it briefly holds both tables); past it the check is
  refused and says to compact the table first with an engine that applies them in parts.
- **No value guessed.** A delete's column that the caller did not place for a file is an
  error, not a null that would delete every null-keyed row.
- **Counted, never guessed.** A manifest's row count includes the rows a delete removes, so a
  table with equality deletes reads their columns even when no rule reads any. The report counts
  the delete files read and the rows they removed that no position delete had.
- **Checked against Iceberg itself.** `examples/check/EqualityTables.java` writes tables with
  Iceberg's own Java writers, their commits modelled on Flink's upsert mode (Flink's own
  writers are not run), and their live rows by Iceberg's own reader: one with a partition spec
  that evolved, and one in format version 3 whose two-column keys older files lack a column
  of (a migrated file without its partition column, files from before a column with an initial
  default). `shapeshift-iceberg/tests/equality.rs` checks a
  copy of them; `verify_equality.py` writes them afresh (zstd, Iceberg's default) and checks
  them, by hand.

## 8m. Equality deletes in `compact` (0.7)

A table Flink writes in upsert mode collects an equality-delete file every commit, and every
reader applies each to every older file in its scope. A compaction (§8b) applies them the way
`check` does (§8l), with the same code, and removes them: the table it leaves has no delete file
of either kind.

```text
live data files ──▶ (spec, partition, data sequence number) of each
live equality-delete files ──▶ EqualityDeletes::load: those that can reach one of them
data file ──▶ for_file: the deletes that reach it ──▶ none: kept, or packed as usual
                                                 └▶ some: rewritten
bin ──▶ each batch: Placement::place (its columns, or its partition value) ──▶ deleted_rows
                    ∪ its position deletes ──▶ dropped ──▶ conform ──▶ the bin's file
replace snapshot ──▶ DELETED: every position-delete and equality-delete file
```

- **Every file a delete reaches is rewritten,** even one that loses no row to it. Whether a
  key matches is only known by reading the file, and the plan is made before any is read. Once
  each file a delete reaches is rewritten, the delete reaches nothing live, so every
  equality-delete file can go, the ones that reach no file at all (a commit's own delete,
  no newer than the files it wrote) included. The cost follows: in an unpartitioned table a
  delete reaches every older file, so each compaction of one Flink upserts rewrites all of it
  (`bytes.rewritten` in `--summary-json`). Compact such a table as often as rewriting it whole
  allows, or partition it, so that a delete reaches its own partition only.
- **The files written are out of every delete's reach.** They take the compaction's sequence
  number, above every delete's. A file kept keeps its own, and no delete reaches it.
- **Bins are sized before any file is read.** A file's live share of its bytes counts its
  position deletes only: how many rows an equality delete removes is known once the file is
  read. So a bin of files equality deletes reach is planned as if they lost none, and the file
  it writes comes out smaller than planned, not larger.
- **The same placement as `check`.** `equality::Placement` holds the rule of §8l for a column a
  file lacks (by field id, else the identity partition value, else the name mapping, else the
  initial default, else null), shared by `check`, `compact` and a merge (§8n); the helpers it
  reads the metadata with are in `columns.rs`, `FileNames` among them (the names a file with no
  ids holds a field by). A file is placed only for the columns the deletes that reach it match on,
  so a value no delete of its own compares with cannot refuse it. The columns a compaction writes
  (`column_map`) follow the same order, with the same names, but for the initial default: a
  compaction refuses format version 3, the only one with initial defaults, so it writes none. A
  compaction of a version 3 table would have to add that step first.
- **Removed as what they are.** The delete manifest lists each equality-delete file as one:
  content 2, with its `equality_ids` (field 135 is added to the manifest's schema only when it
  lists one). Each entry written carries the content its file was read with, never one
  inferred from its other fields. The summary counts them apart from position deletes.
- **Another engine's column types.** Flink's tables have `int`, `float` and `timestamptz`
  columns, which a shape never writes; a compaction writes them back as they are (4-byte bounds
  for `int` and `float`), and an identity partition on one, or a year, month, day or hour
  partition on a `timestamptz`, is read as the table records it. A `decimal`, `time`, `uuid`
  or nested column is still refused by name.
- **Keys by kind, not by width.** A key is encoded by its Iceberg kind: every integer as an
  8-byte `i64`, `float` and `double` as an `f64`, a timestamp as its instant in nanoseconds.
  So a key a delete file holds as an `int` matches a row a data file holds as a `long`, and
  the reverse (a column promoted from `int` to `long` between the two, or a writer still on
  the schema from before), and a compaction writes the column as the `long` it is.
- **Partition values by kind too.** A manifest written before a column's promotion records an
  identity partition's value as the narrower kind, and one written after as the wider. An `int`
  and a `long` of one value are one partition, and so are a `float` and the `double` it widens
  to; every NaN is one value, and `-0.0` stays apart from `0.0`, as Iceberg's readers compare a
  partition tuple. So a delete file listed after the promotion reaches the data files listed
  before it, and a manifest the compaction writes encodes each value as its field's type now (a
  `float` under a `double` field as the eight-byte `double`).
- **Bounded as `check` is.** The keys count against the same 512 MiB, and only the delete
  files that can reach a live file are read. Past it, the compaction is refused before any file
  is written, and the error says to compact with an engine that applies them in parts first.
- **A Flink job that commits meanwhile** makes the commit guard (§8d) refuse the compaction, as
  any writer that commits during one does: stop the job, or compact between its commits.
- **Checked against Iceberg itself.** `shapeshift-iceberg/tests/equality.rs` compacts copies of
  four tables Iceberg's Java writers made and reads the files written: exactly the rows
  Iceberg's reader reads. They are `upsert`; `zones`, partitioned, with a migrated file that
  left out its partition column and an `int` column; `readings`, partitioned by identity on an
  `int`, a `float` and a `timestamptz` and by hour on another `timestamptz`, with a file
  migrated without the first three; and `promoted`, keyed by an `int` promoted to `long`, with
  a delete of each width reaching a file of the other. The manifests written record each
  partition as Iceberg's did. `verify_equality.py` compacts fresh zstd copies and reads them
  back with Iceberg's own Java reader, and its planner reads the same partitions from the
  manifests written.

## 8n. Equality deletes in a merge (0.7)

A table Flink writes in upsert mode carries equality deletes, and a merge (§8a) onto it refused
the table. It now applies them in its scan, the one place the plain and the spilled key map both
read the table's rows: a row one deletes is not live, so it is not matched, not deleted again,
and, with `order_by`, judges no change's version. A key Flink deleted is then an insert, and a
change older than the deleted row is not taken for stale.

```text
live files (with equality) ──▶ candidates (may_hold: the key bounds)
                           └─▶ EqScan::load: the equality deletes that reach a candidate
open_keys(file) ──▶ for_file: those that reach it ──▶ none: the key columns only
                                                 └▶ some: + Placement::roots, Placement::place
scan_rows(batch) ──▶ position-deleted rows ∪ deleted_rows(Placed::column) ──▶ skipped
                 └─▶ the rest: encode_row ──▶ the key map (in memory or spilled)
```

- **The same code as `check` and `compact`.** `EqualityDeletes::load` reads only the delete files
  that can reach a candidate (of its partition or of every partition, and newer than it), within
  the same 512 MiB, held for the whole scan beside the key map's budget (a spill does not shrink
  them); `Placement` places each column a delete matches on in a projected batch, or gives its
  partition value or default (§8l). The projection adds those columns to the key and version
  columns; a file no delete reaches reads as before.
- **Left in the table.** The merge's data files take its sequence number, above every delete,
  so no delete reaches them, and the delete files are carried as they were. `compact` removes
  them (§8m).
- **Keys by kind.** A key column promoted from `int` to `long` is read from an older file as the
  `int` it holds and encoded as the `long` it widens to (`KeyArr::I32AsI64`), and the file's
  4-byte bounds prune it as `long`s. An `int32` or `timestamptz` key is a `long` key the same way.
- **A key column a file lacks.** A file migrated into the table (Hive's) often leaves out its
  identity partition's columns. `open_keys` gives such a column the file's partition value
  (`Absent`, from the table's partition specs), and the scan builds it a constant array per
  batch, so the file's rows are matched as Iceberg's readers read them. Every scan loads the
  values with its equality deletes (`ScanTable`), so no file is opened without them. A file whose
  every key is given, with no version or delete column to read, projects no column at all: each
  batch counts the rows its footer gives. A column with no partition
  value is null, and the file is skipped, as before: it predates the column. (An initial default,
  the other value a reader fills in, is format version 3's; a merge writes version 2 tables.)
- **Counted apart.** A delete manifest's counts do not tell equality deletes from position
  deletes, and a snapshot adds or removes no equality delete but a compaction's. So every snapshot
  carries its prior's `total-equality-deletes`, and `total-position-deletes` is the rest of what
  its delete manifests count. A prior count past what the manifests hold, but for the snapshot's
  own position deletes, is a warning, and is capped there, so the two totals add up to every
  delete. A prior summary without the count is a warning too: its deletes are all counted as
  position deletes from then on, until a compaction. A sync step's `deletes_since_compaction`
  counts both kinds (SPEC §5c).
- **Checked against Iceberg itself.** `shapeshift-iceberg/tests/equality.rs` merges onto a copy of
  `promoted` (an `int` key promoted to `long`, deletes of each width): the keys deleted come back
  as inserts, the live ones are replaced once, a change feed's stale change is judged against the
  live row only, and a compaction after it leaves exactly the model's rows. The scan finds the
  same rows read whole, a row group per reader, and with the key map spilled. `verify_equality.py`
  merges through `shapeshift shape --merge-on` into a fresh copy, whose files Iceberg's writers
  wrote in zstd (the merge writes its own in the default codec), and reads it back with Iceberg's
  own Java reader.

## 9. The Parquet sink

`ParquetSink` streams RecordBatches to one file via `parquet::arrow::ArrowWriter`, one row group
per batch (§7). Compression maps the spec's choice onto the codecs actually compiled in:
`snappy` → SNAPPY (default), `uncompressed` → UNCOMPRESSED, and `zstd` → ZSTD when built with the
opt-in `zstd` feature, otherwise a **clear error**, not a silent surprise — zstd is not linked by
default because it would pull a C codec and break the musl-static build (the crate is built
`default-features = false, features = ["arrow","snap"]`; `--features zstd` is the sanctioned
fat build).
`inspect()` reads the file back and reports rows / row-groups / columns; it doubles as a
self-contained round-trip check.

---

## 10. The JSON source & the simd-json serde bridge

`shapeshift-json` drives the **simd-json** SIMD lexer, but exposes plain `serde_json::Value` to
the rest of the system rather than simd-json's borrowed/tape types. This is a deliberate seam:

- The fast SIMD parse happens on the hot path (per line), where it matters.
- The record that crosses into `core` is an owned `serde_json::Value` — the same type inference,
  path selection, transforms, and coercion are written against. `core` never depends on simd-json;
  the whole engine could be fed from any `Iterator<Item = Result<Value, _>>`.
- `JsonlReader` preserves the **raw bad line** on a parse error so the CLI can write it verbatim
  into `<output>.rejects.jsonl`. Blank / whitespace-only lines are skipped, not errored.

The cost is one owned `Value` allocation per record; the benefit is a clean, backend-neutral
record model and a `core` crate that is trivially testable without any parser at all.

## 10a. CSV, TSV and XML readers (0.6)

Both readers keep that seam: each turns its format into the same stream of `serde_json::Value`
records, so inference, paths, transforms, drift and `where` apply unchanged, and `convert` prints
exactly what a spec will see. Both are pure Rust (`csv`, `quick-xml`), so they are in the lean
binary.

- **`CsvReader`** (CSV and TSV): a row becomes an object keyed by the column names (from the
  header, or `source.csv.columns`, or `column_N`). Quoting is RFC 4180's; a byte-order mark is
  skipped. With `types: auto` a field that is plainly a boolean, an integer or a decimal arrives
  as one, so inference sees types; `strings` leaves every field text for the spec to coerce. A
  row with the wrong number of fields is a reject, kept with its line and its text re-quoted, as
  a bad JSON line is.
- **`XmlReader`**: each element at `source.xml.record` becomes a record: attributes as `@name`,
  children by name (a repeated one an array), text alone as the value or beside them as
  `#text`, every value a string. Namespace prefixes are dropped. A document with a
  `<!DOCTYPE>` is refused, so no entity is ever fetched or expanded, and one that is not well
  formed fails the run there: nothing after the break can be read, so it is not one bad record.

Both stream one record at a time, and one record may be no larger than a JSON one (256 MiB): a
quote that never closes, or a record path that matches the whole document, fails the run there
instead of filling memory.

## 10b. Pulled sources (0.6)

A pulled source is read by the engine itself, a little at a time, and the **table is its
checkpoint**. `core` defines the `Source` trait and every rule about positions; a source crate
(`shapeshift-source-http`, `-mysql`, `-postgres`) implements it:

- `kind()` names it (`http`, `mysql`, `postgres`); its position is recorded in the snapshot
  summary as `shapeshift.source.<kind>`.
- `identity()` says what the position is a position *in* (the endpoint without its query and the
  cursor field; a database's URL, table or query digest, and cursor). It is recorded beside the
  position, and `resume_from` refuses a run whose source says otherwise: a table never resumes
  another source's position.
- `open(start, bounds)` starts from the table's recorded position (`None` on the first run) and
  returns a streaming iterator of records: a source holds one page, or one batch of rows, at a
  time. `outcome()`, once the records are drained, gives the position to commit and what the
  run read (new, re-read, already read).

The CLI reads the position from the table, opens the source, shapes its records as any input,
and hands the new position to the sink (`Sink::set_source_position`), which writes it **in the
same commit as the rows**. A run that fails commits neither, so the next one starts from the last
commit. A sink that cannot record a position refuses an incremental source. The rules a position
follows (an `at v` or `inside v, after k` position; records at `v` re-read on purpose, so a source
needs `merge_on` or a strictly growing cursor; bounds counting new records only; `lookback`;
`max_tie`) are SPEC §2.6's, implemented once in `core` and shared by every source.

What each source owns is its protocol and its safety:

- **HTTP** holds each page whole (at most 64 MiB), follows the paging style the spec names,
  and checks the declared order as records arrive (a record out of order fails the run, since a
  position past it could skip one). Credentials come from environment variables the spec names,
  go only to the URL's own origin, and over plain http only to this machine unless
  `--insecure-source`; redirects are followed by the source (at most 5), never by the client, so
  a credential is never sent on. A SOAP service is the same source with an envelope built around
  a template and a WS-Security token; a `Fault` fails the run.
- **MySQL and Postgres** read in one `REPEATABLE READ`, `READ ONLY` transaction in UTC, so a run
  sees one state of the database, streaming (a queue of a few hundred rows; a Postgres portal,
  500 a fetch). The password comes from the environment; TLS is required off this machine,
  checked against the bundled public roots and any `ca_file`.
- **`--source-hosts`** holds a run to a list of hosts whatever the spec says, checked on the
  first URL, every redirect and page, and the database hosts as the driver parses them.

## 10c. The Kafka source (0.7)

A topic is a pulled source (§10b) that is also a **feed**: a run at its end reads nothing, and
an offset once committed is never read again. No consumer group holds the offsets; the table
does. Two crates hold it:

- `shapeshift-kafka` is the client. It is synchronous: one thread, no async runtime, each call
  waiting for its answer. It speaks request versions that have no tagged fields, agreed with
  each broker as a connection opens.
- `shapeshift-source-kafka` implements `Source` on it. `kind()` is `kafka`. `identity()` is
  `topic <T> in cluster <C>`, with the id the cluster reports for itself (`unnamed` where it
  reports none). The brokers a spec names are not part of it, so they may change.

**A bounded drain.** `open` asks each partition for the first offset it holds and its end, both
as a `read_committed` reader sees them (the end is the last stable offset). The run reads from
the recorded offset up to that end, and no further: what arrives during the run is the next
run's. Where each partition starts:

| The table records `o` | The run starts at |
|---|---|
| nothing (a first run) | `start: earliest`, the first offset (default); `start: latest`, the end |
| nothing for this partition (added since) | the first offset |
| `first ≤ o ≤ end` | `o` |
| `o < first` (retention let records go) | refused, `PositionLost`; `format: raw` records the hole `[o, first)` and starts at `first` |
| `o > end` (the topic made again, or its log cut back) | refused, a `Source` error |

**Turns.** Partitions are read in turn, one batch a turn (`BATCH`, 500 records). `--max-records`
is shared: each partition with records to read takes an equal share, at least one record. A
bound smaller than one record each reaches only some partitions in a run, so the position also
records the **turn**, the partition the next run begins with. `--max-wait` stops before the next
batch. `--max-pages` is refused: a topic has no pages. However a run stops, the next one goes on
from the exact offset in each partition.

**The position.** `{"offsets": {"<partition>": <next offset>, …}, "turn": <partition>}`,
recorded as `{"at": …, "of": "topic T in cluster C"}` under `shapeshift.source.kafka`. A run that
moved no offset and no turn hands back the position it was given, unchanged. A position written
as the offsets alone (an earlier build's) is read as one with no turn. A feed ordered by the
offset (arrival order, `changes.order_by`) refuses a topic whose partitions are not the ones the
table recorded: a key's changes are in offset order only within one partition. A run with no row
whose position moved (past tombstones, transaction markers or an aborted transaction) commits an
empty snapshot that records the new position, so those offsets are never read again.

**What a fetch gives.** Message format v2 batches, each checked by its CRC-32C. The codecs are
none, gzip, snappy, lz4 and zstd, all in pure Rust, so no C codec is linked. A batch is inflated
to 256 MiB at most; a zstd frame that asks for a window past 128 MiB is refused from its header,
before it inflates. A response is at most 256 MiB. With `read_committed`, a transactional batch
of a producer in the fetch's aborted list is left out until that producer's abort marker, and
control batches never show (`visible`). A record whose value is null (a tombstone) is no row and
is counted; a value that is not a JSON object fails the run, naming its partition and offset.
`format: raw` keeps every record, its key, value and headers as bytes.

**Records lost while reading.** `read_exact` hands back what it read with a `lost` flag when the
partition stops holding the next offset part way; an `OffsetOutOfRange` at the start of a read is
the same case. The run fails with `PositionLost` before its position can pass the lost offsets,
and nothing of it is committed. `format: raw` records the hole and goes on.

**Bounded memory.** One partition's batch is in memory at a time: at most 500 rows, as
`Vec<Value>`, and the fetch that produced them. A fetch asks for what the partition's records
took on the wire in its last fetch, times the records still wanted, plus a quarter, between
16 KiB and `fetch_bytes` (1 MiB by default). A broker sends a batch larger than asked for whole,
so asking for little never stalls a read.

**Security.** TLS on rustls with the ring provider, checked against the bundled public roots and
an optional `ca_file`. SASL `PLAIN` and `SCRAM-SHA-256`/`-512`; SASL without TLS is refused
unless `--insecure-source`. `--source-hosts` is checked against every broker the run connects
to, the bootstrap list and each broker the cluster names. Not yet: mutual TLS, OAUTHBEARER, AWS
IAM.

**The head.** `Source::head` is new in 0.7, for feeds (a default `None` for the others). Once a
run is drained it gives each partition's end, the offsets waiting past the run's position, the
timestamp of the oldest waiting record and of the newest record (looked for in the last 32,768
offsets of a partition, `NEWEST_LOOKBACK`), and `retention.ms` where the topic's cleanup policy
deletes. `core::follow` turns it into lag and headroom (retention minus lag), and `sync` judges
`level` from it (§8i). A time the cluster will not give is left unknown with a warning; the
counts are still reported.

## 10d. The log source (0.7)

A log is shapeshift's own feed: a directory, or with `object_store` a prefix in a store, of
**sealed segments**. A console connector made with `log: true` writes it, and `source.log`
reads it. `shapeshift-source-log` holds the layout, the seal, the reader and the prune;
`shapeshift-objstore` implements its `LogStore` trait for a store.

```text
<log>/log.json                                         {"id": "<uuid>"}, made once with the log
<log>/00000000000000000000-00000000000000000250.jsonl  records 0 to 249, one JSON object a line
<log>/00000000000000000250-00000000000000000731.jsonl  records 250 to 730
<log>/writer.json                                      in a store: the one writer's claim
```

**Segments.** A segment is named by its first record's sequence number and the one after its
last, 20 digits each. It is made whole outside the log (the connector's spool), then sealed. On
Unix the seal is a hard link into the log, which fails where the name is taken, then the old name
removed. Elsewhere, or on a file system with no hard links, it is a rename after looking. A crash
between link and removal leaves the file under both names; `recover` sees the spool is the newest
segment and removes the old name before anything appends to the spool again. A segment is never
changed once sealed. The head is where the newest ends. Overlapping segments are refused as
damage. One writer seals a log: nothing in the crate locks, and a second writer's seal of a taken
name is refused. In a store, `log.json` and every segment are put with a conditional create, and
the writer claims the log once (`writer.json`); each seal checks the claim just before its put.
A store segment is put in one request, so it is at most 256 MiB.

**The id.** `log.json` holds a UUID made with the log. The source's identity is `log <id>`, and
the position is `{"at": <next sequence number>, "of": "log <id>"}` under `shapeshift.source.log`.
A log made again at the same path numbers from 0 again; its id differs, so `resume_from` refuses
it.

**One log per run.** `open` pins the log. On a disk (Linux, Android, macOS, iOS, FreeBSD) the
directory is held open, and listed and read through it with `openat`, so a directory put at the
path meanwhile is never read. In a store there is nothing to hold, so the id is read again after
each listing. The pinned id must be the source's, and `Reader::finish` reads it again: a log made
again while the run read fails the run.

**What fails a run, before a row is read.**

- A gap between the position and the head, or a position past the head (`unheld_from`: `Missing`,
  `PastEnd`). Both are `PositionLost`.
- A table with no position reading a log whose first segment begins after record 0: pruned before
  this table read it. Also `PositionLost`.

During the read: a segment with more or fewer records than its name says, a line that is not a
JSON object, a line past 256 MiB, and a segment gone part way (a `NotFound` is a lost position).
As for a topic, a lost position is a conflict instead when the table's own position moved
meanwhile (§8i).

**Reading.** From the segment that holds the position, one line at a time. Lines before the
position in that segment are skipped as bytes, not decoded or parsed. A line is read through
`take(MAX_LINE + 1)`, so no line past 256 MiB is held. In a store, a segment is read in ranged
GETs of 8 MiB, never whole. The run always ends with a position (record 0 on an empty log), so a
new table is that log's from its first run. `--max-records` bounds the records, `--max-pages` the
segments opened, and `--max-wait` the time.

**The head.** The log's end, the records waiting, and the newest segment's modification time. A
segment knows when its newest record arrived, not its oldest, so the lag in time is not given.
`retention_ms` is none: a prune never deletes a record the table has not read.

**Prune** (`source.log.retain`). After the commit, or after a run with nothing new, the CLI's
`prune_log` deletes segments the table has passed that are older than `retain`. Its order is what
keeps an adoption or a rebuild's first step from losing a record:

1. The table must record a log position. One that records none prunes nothing.
2. Pin the log; read its id and head. Take `aged_at` from the wall clock.
3. Read every rebuild's position beside the table (§8j). If one cannot be read, nothing is pruned,
   and the report says why (`source.pruned.held.error`).
4. Read the table's position again. Its `of` must be `log <id>` for the log at the path, and the
   head of step 2 must have been read in that log.
5. The bound is the lowest of: the table's position, the lowest rebuild position in this log, and
   the head of step 2.
6. `shapeshift_source_log::prune` deletes each segment that ends at or below the bound, is not the
   newest, and whose modification time is before `aged_at` and at least `retain` old. It reads
   the log's id again before each deletion and stops if the log was made again. Segments deleted
   before a failure are counted all the same.

Rebuilds are read before the table's position, so an adoption that lands between the two reads
leaves the bound at or below the adopted position: either the rebuild's position was read, or
the table's now is it. A rebuild begun after step 2 opens its source at that head or later, and
the bound never passes that head. The newest segment is always kept: it carries the head. A
failed prune is a warning; the run has committed and succeeds.

One gap is known and not closed: the id check and the delete are two calls, and a log made again
between them can lose that one segment (only with `retain` passed, and only if it numbers that
far). Closing it needs one lock shared by the log's writer and its pruners, which is not taken.
A prune follows the one table that reads the log; a second table reading the same log would find
records missing, and fail.

---

## 11. MAR cost arithmetic

`shapeshift cost` turns a row count into the honest "why self-host" comparison. Given billable
rows (from `--rows N` or counted from `--input`), the vendor's effective `$/million MAR`
(`--vendor-per-million`, which **you** supply from your own plan — it is never guessed), and an
optional `--self-host-cost`, it computes `vendor_cost = rows/1e6 × price`,
`saved = vendor_cost − self_host_cost`, and `saved_fraction = saved / vendor_cost`. It is honest
by construction: a tiny job whose self-host cost exceeds the vendor cost prints a **negative**
saving. This lives in `core` (`mar.rs`) with no I/O, so it is unit-tested as pure arithmetic.

---

## 12. Error handling & the rejects sidecar

The pipeline distinguishes two failure classes and treats both non-fatally under the default
lenient policy:

- **Source parse errors** — a malformed JSON line. Counted as `parse_errors`; the raw line is
  written to the sidecar.
- **Shaping rejects** — a required column resolved to null/missing/uncoercible. Counted as
  `rejected`; the offending record is written to the sidecar.

Both are appended to `<output>.rejects.jsonl` as one JSON object per line —
`{"line","error","raw"}` — keyed by source line. The run completes and the summary line reports
the counts. Strict mode (`schema: strict`) converts these into aborts. Logs go to stderr at the
`-v`/`-vv` level; the summary and command output go to stdout — as text, or under
`--summary-json` (`shape`, `compact`, `expire`) as one versioned JSON document built from the
`SinkSummary` / `CompactSummary` / `ExpireSummary` and the shaper's drift report, which also
carries a failed run's error and its kind.

### Schema drift — the third loss channel

Parse errors and rejects are *loud*: both are counted and both keep the row. There is a third way a
run loses data, and until the `drift` block existed it was **silent**:

- A **new field** the spec has no column for. `schema: infer` builds columns from the first
  `infer_sample` records, so a field a producer adds at record 100,000 has no column; `schema:
  strict` writes only declared columns by construction. Either way the values are simply never
  selected — `rows_in == rows_out`, nothing counted, nothing sidecarred.
- A **type mismatch** in an *optional* column under the lenient policy: `"12.50"` arriving in a
  `float64` column is not coercible, so the cell is written as null. A required column would have
  rejected the row and counted it; an optional one just… nulls.

Both are now detected by `drift.policy` (anything but `ignore`) and reported: per path, the count,
the record it first appeared in, example values, and the type inference would give it — i.e. the
column declaration that would keep it. The CLI prints a summary and writes the full report to
`<output>.drift.json`; the engine returns it as `RunReport.drift`.

**How detection works.** The effective columns' source paths are compiled once into a small trie
(sorted children, binary search — a schema has a handful of paths per level and this runs per
record, so comparing a few short strings beats hashing one, and it adds no dependency). Each record
is walked against it: a key whose trie node is *terminal* is consumed (including a `json` column
over a whole subtree); a key with a deeper node is descended into; a key with **no** node at all is
uncovered, and its leaves are reported the way `flatten` would have named the columns. A column that
reaches *into* a value (`tags.0` into an array) counts as covering it — the trie has a node there,
so only paths nothing reads at all are reported. The path string is built lazily, on a miss, so a
run whose source has not drifted does one lookup per key and no string work.

Deliberately **not** tracked: a declared column simply *absent* from a record. That loss is already
visible as a null in the output, and counting it per row would spend throughput to report what the
data already says.

**What a policy does** — `ignore` (no detection at all, the v0.1 hot loop), `warn` (default: count
and report; the rows written are byte-identical to `ignore`), `rescue` (a `json` catch-all column,
appended *after* every real column so enabling it is an additive Iceberg schema change, holding
whatever the row would have lost), `quarantine` (a drifted row is rejected — counted and sidecarred
— so the table holds only exactly-on-schema rows), and `error` (fail the run at the first event).
`error` fails *before* the row reaches the builders, and a run that aborts never calls `finish()` on
its sink: a Parquet file without its footer is unreadable and an Iceberg table without its new
`metadata.json` is unchanged, so a failed contract run cannot be half-consumed. This holds however
many batches were already flushed — verified with `row_group_rows: 1`, where twenty clean rows reach
the writer before the drifted one: the 3 KB Parquet file left behind is rejected outright
(*"Invalid Parquet file. Corrupt footer"*), and an aborted `--append` leaves the table on its
previous snapshot with the new data files referenced by no manifest. Those bytes *do* stay on disk —
a footer-less file, or Iceberg orphan files — but they are leftovers to delete, not data any reader
can see.

**Bounded, like everything else.** At most `MAX_TRACKED_PATHS` (1,000) distinct paths are tracked
per run, and at most `drift.max_examples` values per path; past that the counts stop and the report
says `truncated`. A source that uses UUIDs as keys must not turn a bounded-RAM run unbounded.

Measured cost of the default (`warn` vs `ignore`, 1M-row 7-column nested JSONL, release build):
**~6% wall time, peak RSS unchanged**. A pathological run where *every* row drifts on six uncovered
fields is 1.47×, and `rescue` on that same run 2.44× (it builds and serializes a JSON object per
row) — see [BENCHMARKS.md §7](./BENCHMARKS.md#7-performance-measured).

This is drift detection *within one run*. A schema registry, drift history across runs, or alerting
is orchestration — §14's line, not the engine's.

---

## 13. Limits & roadmap (architectural)

Stated honestly; the layout is chosen so each is additive rather than a rewrite.

- **Iceberg**: **append-to-existing / multi-snapshot** works — `--append` chains a new snapshot
  onto an existing table, with **additive schema evolution**: new optional columns get fresh field-ids and a new schema object in the metadata (old snapshots stay readable; old rows read the new column as null), while drops/renames/type-changes are refused. Each data file
  records **per-column statistics** (value / null counts + min/max bounds), so readers prune files
  by predicate. **Partitioning** is applied — identity and **hidden transforms**
  (`bucket(N, col)` with spec-exact Murmur3, `truncate(W, col)`, temporal
  `year|month|day|hour(col)`): `--partition-by` writes the partition spec with the real transform
  strings and fans rows out to one data file per **transformed** value under Hive-style
  directories, each file's partition tuple recorded in the manifest with the transform's result
  type. Paths are
  **location-anchored** (absolute): a table is valid at the location it was written to (a bucket
  prefix or a local dir), so it reads back in place. A moved or copied table is still
  **readable** — DuckDB resolves it with `iceberg_scan('<new path>', allow_moved_paths=true)`
  (verified for partitioned and multi-snapshot tables), and `shapeshift relocate` re-anchors it
  so any engine reads it with no flag (§8g). A catalog does not do that: it records where a
  table's metadata is, and the paths inside stay as written.
- **zstd** is off by default (musl-static); in the lean binary `--compression zstd` is a clear
  error (the opt-in `--features zstd` fat build enables it) — otherwise use
  `snappy`/`uncompressed`.
- Every input streams with bounded RAM — **JSONL** a line at a time, **json-array** an element
  at a time (per-element rejects recover; structural errors report once), CSV/TSV a row and XML
  a record at a time (§10a), a pulled source a page or a batch (§10b), a topic a batch of 500
  records a partition and a log a line (§10c–§10d).
- **Object-store output** — **both Parquet and a whole Iceberg v2 table** now write straight to
  S3 / GCS / Azure via a URL `--output`, through `shapeshift-objstore` (a new `Sink` crate reusing
  `ParquetSink` and the Iceberg table builder; data via a bounded-RAM multipart upload, metadata
  via `put`), opt-in behind the CLI's off-by-default `object_store` feature so the default binary
  links no cloud SDKs. `inspect <url>` reads an object-store Iceberg table back. Verified with
  DuckDB `iceberg_scan('file://…')`, identical to the local path.
- **Temporal edge cases**: integer timestamps read as epoch-milliseconds, integer dates as
  epoch-days; `timestamp` is zone-less (Iceberg `timestamp`, not `timestamptz`).
- **Schema drift** is detected and mitigated **within a run**: undeclared fields and
  silently-nulled coercions are counted and reported (`<output>.drift.json`, carrying the column
  declarations that would keep them), and `drift.policy` chooses what happens — `warn` (the
  default), `rescue`, `quarantine`, `error`, or `ignore`. What is *not* here is the stateful half:
  remembering a dataset's shape between runs, propagating a new column into the destination on the
  next run, drift history, alerting. Those need memory and a schedule — an orchestrator's job.
- **Upsert** (`--merge-on`, §8a) works on local and object-store tables, refuses (rather than
  serialises) a concurrent writer (§8d), and leaves position-delete files in place, so read cost grows with every merge until the table
  is compacted (`compact`, §8b). Compaction keeps every earlier snapshot's files until
  `expire` (§8c) lets the old snapshots go; old `metadata.json` files are kept.
- **No CDC log capture, no scheduling, no per-vendor connectors** — deliberately kept out of the
  engine (next section). Applying a change feed it is handed (§8h), reading what is new from an
  endpoint or a table by its cursor (§10b), draining a topic or a log by the position the table
  records (§10c–§10d), and seeding a synced table from a database by its key (§8i), are the
  engine's job; reading a database's log (WAL, binlog) to find what changed is Debezium's or
  Flink CDC's: `sync` reads a capture's output, never the WAL or the binlog. A query sees what a query
  sees: a hard `DELETE` needs the change feed.

---

## 14. The deliberate boundary: engine vs. orchestrator

shapeshift is a **shaper**, not an orchestrator. It has no scheduler, no state store, no metering,
and no connector registry — and that omission is intentional. Scheduling, retries, run history,
and metering are the job of an orchestrator (such as **dagron**),
which composes tools like shapeshift as steps. Keeping that boundary sharp is what lets the engine
stay a pure, I/O-free-core, single static binary that anyone can self-host with no row cap and no
telemetry.

The engine's contract to an orchestrator is exactly the CLI surface — its flags, its exit
statuses (75: refused by the commit guard, run it again) and the `--summary-json` document it
prints; nothing more couples them, so capability added at the orchestration layer never needs to
change — or cap — the engine.

A pulled source (§10b) does not change this. Its position is not engine state: it is written in
the table, in the commit that lands the rows, so an orchestrator that runs the same spec on a
cadence needs to remember nothing between runs, and two runs of it can never both advance it.

A synced table (§8i) does not change it either. Its feed's position, its seed's position and its
state are written in the table too, so a `sync` step is one more bounded run an orchestrator
repeats, and a rebuild and its adoption (§8j) are two more.

The referee (§15) keeps this boundary from the other side: it rules on a copy and changes
nothing. Its one state, a journal, is a file the caller names, and anything else it writes is
asked for by name: `--keep`'s dumps, `--metrics-file`'s numbers, a tape.

---

## 15. The referee — `shapeshift transition` (0.7)

When a topic is copied to a new cluster (or to a new version of the same one), something has to
say when the copy is sound and the old side can go. `shapeshift-transition` is that. It copies
nothing and serves no client: it reads both sides and rules. `shapeshift transition check` runs
it, in a build of the CLI with its `transition` feature; the lean release binary and the image do
not link it.

What it will not do:

- **Write.** A side is read through `Log`, which has no method that writes: the referee cannot
  produce, commit an offset or change a setting. On a cluster it uses shapeshift's own Kafka
  client, whose writes sit behind a feature this crate does not turn on (its tests do, to put
  records on a broker). On this machine it writes its journal, and anything else only when
  asked by name: `--keep`'s dumps, `--metrics-file`'s numbers, a tape through the crate's API.
- **Print data.** A report and a journal name topics, partitions, offsets, groups and schema ids,
  never a key or a value. The one exception is asked for by name: `--only RANGE --keep DIR`
  writes one range's records to dumps, and says they are in the clear.
- **Claim more than it read.** A clean sample says how sure it is ("300,000 records compared,
  all equal: fewer than 1 in 100,000 differ, at 95%"). It says "every record" only when its
  ranges covered every record both sides hold.
- **Mix runs.** A journal written for another spec or another seed is refused, and so is a
  drill's journal for a check, a check's for a drill, and another drill's.
- **Take silence for absence.** A cluster lists only what a user may describe. A topic or group
  the spec names in full that the old side does not list stops the check. A side that cannot
  resolve schema ids leaves them unresolved, not missing.
- **Send a credential in the clear.** SASL without TLS, and a registry's credentials over
  `http://`, are refused unless `--insecure-source`. A registry is never followed through a
  redirect.

```text
  old side ──┐                              ┌── new side
             ▼                              ▼
          [ Log ]                        [ Log ]        read-only: no method writes
             └──────────────┬───────────────┘
                            ▼
  begin ─▶ ranges ─▶ groups ─▶ schemas ─▶ fence and mark ─▶ verdict
    │        │          │         │             │              │
    └────────┴──────────┴────┬────┴─────────────┴──────────────┘
                             ▼
                        [ Journal ]                     the only state: one file,
                                                        each entry synced before the next
```

### The seam: `Log`

```rust
pub trait Log {
    fn name(&self) -> &str;
    fn topics(&self) -> Result<Vec<String>>;
    fn partitions(&self, topic: &str) -> Result<Vec<i32>>;          // ascending; none for an unknown topic
    fn bounds(&self, tp: &TopicPartition) -> Result<Bounds>;         // first offset held, offset after the last
    fn fetch(&self, tp: &TopicPartition, from: i64, max: usize) -> Result<Vec<Record>>;
    fn offset_for_time(&self, tp: &TopicPartition, timestamp_ms: i64) -> Result<Option<i64>>;
    fn groups(&self) -> Result<Vec<String>>;
    fn committed(&self, group: &str, tp: &TopicPartition) -> Result<Option<i64>>;
    fn settings(&self, topic: &str) -> Result<BTreeMap<String, String>>;
    fn schema(&self, _id: u32) -> Result<Option<String>> { Ok(None) }
    fn subject(&self, _subject: &str) -> Result<Option<Subject>> { Ok(None) }
    fn resolves_schemas(&self) -> bool { false }
    fn lists_subjects(&self) -> bool { false }
}
```

A side is read as a `read_committed` consumer reads it: an aborted transaction's records never
come back. `fetch` returns fewer than `max` records only at the end of the partition, and a
`from` below the first offset held reads from that offset, since a live side lets go of records
between two reads. The last four methods have defaults, for a side with no registry:
`resolves_schemas` and `lists_subjects` say whether "not there" can mean "missing".

| Side | What it reads | Built |
|---|---|---|
| `MemLog` | Records in memory. It can let go of its first records, compact, lose its tail, keep a producer going, hold offsets with no record (a marker), and hold a registry's ids and subjects: what the tests need | always |
| `FileLog` | A directory of topic dumps: `topics/<topic>/<partition>.jsonl`, one record a line as `kcat -J` prints them (`key_b64`, `value_b64` for bytes that are not text), and optionally `settings.json`, `groups.json` and `schemas.json`. A sparse index (one entry every 256 lines) finds a range, and only that range is read | always |
| `KafkaLog` | A Kafka-compatible cluster, through `shapeshift-kafka`, with TLS and SASL. A partition's end is its last stable offset. Kafka's own topics are left out. `settings` is what was set on the topic itself, and `cleanup.policy` always: broker defaults differ between two clusters by design | feature `kafka` |

A wrapper is a `Log` over a `Log`:

| Wrapper | What it changes |
|---|---|
| `Prefixed` | Topic names. A copy made by MirrorMaker 2's default policy names `orders` as `<source>.orders`: the prefix is added on the way in and taken off on the way out. Groups and registry subjects keep their names |
| `Registered` | `schema` and `subject`, from the side's schema registry over HTTP; `resolves_schemas` and `lists_subjects` are true |
| `Drilled` | `fetch` only: the records a drill chooses come back altered (see "The drill") |
| `Taped`, `Played` | Nothing. The first writes every call and its answer to a tape; the second answers from one (see "The tape") |

`run` opens each side (`dir` or `brokers`), puts `Prefixed` on it when the spec gives a `prefix`,
then `Registered` when it names a `registry`. `check` takes two `&dyn Log` and opens nothing; the
one wrapper it puts on itself is `Drilled`.

**The registry.** `Registry` makes three reads of the API Confluent's Schema Registry serves
(and Karapace, Redpanda and Apicurio's compatibility API with it), all `GET`: `/schemas/ids/<id>`,
`/subjects/<subject>/versions` and `/subjects/<subject>/versions/latest`. Nothing is registered.
An answer is held to 8 MiB and a read to 30 seconds. A 404 with a registry's `error_code` means
"not here"; a 404 without one is an error (a wrong path, a proxy's page). A registry on this
machine is never reached through a proxy. A credential comes from the environment variable the
spec names, and goes only over HTTPS unless `--insecure-source`.

**The contract.** `contract::check` takes a side and what a test put on it, asks every question
the referee asks, and names each clause the side breaks. A new kind of side is built against it
before it referees anything.

| Clause | What it says |
|---|---|
| C1 | `topics` names the topic |
| C2 | `partitions` are the topic's, ascending; a topic not there has none |
| C3 | `bounds` are the first offset held and the offset after the last |
| C4 | `fetch` from the start returns every record, in order, each as it was put |
| C5 | `fetch` returns fewer than `max` only at the end, from any offset: a record's, a gap's |
| C6 | a `fetch` from below the start reads from the start |
| C7 | a `fetch` from the end, or past it, returns nothing, and is not an error |
| C8 | `offset_for_time` gives the first offset at or after a time; past the last record, none, or an offset past every record (a marker's) |
| C9 | `groups` names each group, and `committed` gives where each stands; none for a group not there |
| C10 | `settings` holds the settings the topic was given |

`MemLog` and `FileLog` keep it with no broker, and `KafkaLog` keeps it on a broker. Ten logs,
each made wrong in one way on purpose, each break the clause that names that way.

### A run, step by step

`check(old, new, spec, options)` does the following. Each step that counts is one journal
entry, synced before the next step.

1. **The journal.** It is opened, or created. A torn last line is cut off; a line that does not
   follow the one before is refused. A journal that holds a `verdict` returns it, and nothing is
   read. One that holds a `begin` is carried on: it must be this spec's (by its digest), with
   this seed, and the same drill or none.
2. **Begin.** The old side's topics that the spec selects (names, `prefix*`, or `*`). For each
   topic, both sides' partitions and settings. Another partition count is a finding, and so is
   a topic compacted on one side and not the other; every other setting that differs is
   printed. For each partition both sides hold, both sides' bounds. A copy that keeps offsets
   (`offsets: preserved`) is checked for a hole (the old side let go of records the copy had
   not reached) and for records past the old side's end; history only the new side holds is
   unverified, and the offsets both hold are what the run compares. For a copy at other
   offsets (`offsets: translated`), where the two sides first meet is found, and the offset
   gap there (new offset less old) is kept. The seed is drawn, unless given. All of it is one
   `begin` entry.
3. **The plan.** Each partition's overlap is cut into chunks of `sample.range` offsets (1,000 by
   default). Its first and last chunk are always read: where the copy began, and where it is
   still arriving. The budget is `sample.records / sample.range` chunks in all, rounded up
   (300,000 records by default); the rest are drawn without repeats by SplitMix64 from the
   seed. A budget that covers every chunk makes the plan complete. `sample.records: all` is
   that budget at any size. `sample.records: none` plans no range at all, for a copy whose
   records are checked by other means. The plan is a pure function of what `begin` holds, so
   a run carried on draws the same plan.
4. **The ranges.** Each planned range the journal does not hold is read on both sides and
   compared ("Comparing a range", and "A side that moves under a read"), and written as a
   `range` entry.
5. **Groups.** For each group the old side lists that the spec selects (every group when it
   names none), and each partition the group has a position in on the old side: where it
   stands on the new side. No position there is `group_missing`. A position past the same next
   record is `group_ahead`: the group would skip records. A position before it is counted as
   records the group will read again. For a translated copy, "the same next record" is found
   by looking the old record up on the new side; where it cannot be found, the position is
   counted as not judged. One `groups` entry.
6. **Schemas and subjects.** Every schema id the compared records carry (a value framed as a
   registry's serializers frame it: a zero byte, then the id in four bytes) is looked up on
   both sides. Two schemas are the same when their text is, or when they read as the same JSON
   whatever the spacing or the order of keys; Protobuf's text is compared as it is. An id the
   old side does not resolve is unresolved. One it resolves must resolve on the new side to the
   same schema; another schema is a finding, and so is none on a side that resolves ids. When
   the old side lists subjects, each checked topic's `<topic>-key` and `<topic>-value` must hold
   the same versions on both sides, the latest naming the same id; with no registry on the new
   side they are counted as not compared. One run looks up at most 1,000 ids and 2,000
   subjects; the rest are unresolved. One `schemas` entry.
7. **Offset syncs.** A run does not read them. A translated copy is lined up by its records,
   so a copy made by any tool is checked the same way. The crate also has `offsetsync`, a
   reader of MirrorMaker 2's `mm2-offset-syncs.<alias>.internal` topic through any `Log`
   (`exact`, `at_or_after`); `check` does not use it.
8. **The fence and the mark.** The old side's ends are read, `fence_wait` passes (none by
   default), and they are read again. If none moved, the old side is **fenced**, and its ends
   are the **mark**. Behind is counted in records, not offsets, from where the copy has reached
   to the mark: offsets that hold no record (a transaction's marker) are not behind. If the old
   side is fenced and nothing is behind:
   - the new side must hold nothing past the mark: past the old side's end for a copy that
     keeps offsets, past the copy of the old side's last record for one that does not;
   - the last `sample.range` offsets before the mark are compared, the parts no range has read
     (`mark` ranges), so no record there is missed and none is counted twice;
   - the old side's end is read once more. If it moved, the partition is not fenced, and what
     was found past the mark is dropped.
9. **The verdict.** For a translated copy, the offset gaps of the ranges are compared ("The
   offset gap"). Every finding is counted by kind, and the first `max_findings` (100) are kept
   in full. The state and the bound are set, and the report is the `verdict` entry.

| State | When (in this order) |
|---|---|
| `diverged` | Something was found |
| `copying` | A partition is behind by more than `level_within` records (1,000 by default) |
| `proven` | Fenced, nothing behind, the new side's end never read lower than before, records compared (not `records: none`), and not a drill |
| `fenced` | Fenced, and not proven: a little behind, a drill, `records: none`, or a new end that went back |
| `level` | Otherwise: within `level_within`, nothing found, the old side not fenced |

`--require level` is met by `level`, `fenced` and `proven`; `--require proven` by `proven` only.

**The bound.** A run that found nothing, compared records, and whose plan was not complete says
how sure it is: with at least *R* records compared, all equal, fewer than 1 in *R*/3 differ, at
95%. If one record in *M* were wrong, a sample of *R* records would hold a wrong one with
probability 1 − e^(−*R*/*M*), which is 95% at *R* = 3*M*. Ranges are drawn whole, so the bound
is for faults spread over a topic, not for one bad block in a place the plan did not draw; for
a translated copy, a block lost or repeated between two ranges still shows in the offset gap.
A test draws 400 seeded samples of 3,000 records from 20,000 with one wrong record in 1,000,
each in a range of its own, and checks that about 95 in 100 of them find one. A complete plan
with nothing unverified says "every record both sides hold was compared". `records: none` says
that no record was compared.

### Comparing a range

Every record is compared by what a copy must keep: its key, its value, its headers in order, and
its timestamp unless `timestamps: false`. Its digest (SHA-256) tags and length-prefixes every
field and tells null from empty. A finding names the part that differs (key, value, headers,
timestamp), never the contents.

**A copy that keeps offsets.** A range is read from the later of its first offset and both
sides' starts as they are when it is read; what is below is unverified. Both sides' records are
walked together by offset. On both sides: equal, or `differs`. On one side only: `missing_on_new`
or `missing_on_old`, unless the topic is compacted, where it is unverified (each side's cleaner
runs at its own pace). Old records at or past the new side's end, as read before the range, are
not copied yet: lag, which the ends report, not a loss.

**A copy at other offsets.** The same records in the same order, at other offsets: a copy that
produced every record again.

1. **The anchor.** The range's first old record is looked for on the new side: the time index
   gives a place, and up to `sample.window` records from there (10,000 by default) are compared
   by digest. Where the window ends without it, the new record at its end is found on the old
   side; if that is an earlier record, the copy went back there, and the anchor is looked for
   that far on. If the first record is not there, the next ones are tried, 16 at most, and those
   before the one found are `lost`. No anchor at all is `no_anchor`; in a compacted topic it is
   unverified instead.
2. **The walk.** From the anchor the two sides are walked together. Where they stop matching,
   the old record is looked for up to 64 records further on the new side (what stands before it
   is `repeated` if the copy already held it, else `foreign`); then the new record up to 64
   further on the old side (what stands before it was `lost`). Failing both, the new record is
   found on the old side: if it is an earlier one, the copy went back and repeats a block longer
   than the walk looks ahead. The block is compared, a batch at a time, with the old records it
   repeats, and counted in records. Failing all three, the record at that place `differs`.
3. **The offset gap.** Each range keeps the gap (new offset less old) at its start and at its
   end, after what it found itself. Where one range's ending gap is not the next range's
   starting gap, records were lost or repeated between them, where no range read: `drift`, and
   the difference says how many. This is how a sample of a few ranges still finds a loss
   anywhere in a partition. Where offsets have gaps of their own, the difference is counted but
   is not a finding.
4. **A compacted topic.** The records both sides still hold are in the same order on both, so
   they are matched by digest, in order; every other record is unverified.

| Finding | Means |
|---|---|
| `differs` | The record is on both sides, and a part of it differs |
| `missing_on_new` | The old side has the record and the new side does not |
| `missing_on_old` | The new side has a record the old side does not |
| `no_anchor` | Translated: the old records were not found on the new side at all |
| `lost` | Translated: records the old side has are absent from the sequence |
| `repeated` | Translated: records appear again |
| `foreign` | Translated: records the old side does not have at that place |
| `drift` | Translated: the offset gap changed between two ranges |
| `hole` | The old side let go of records the copy had not reached |
| `group_ahead` | A group stands past where it stood on the old side: it would skip records |
| `group_missing` | A group has no position on the new side |
| `partitions` | The topic has another number of partitions |
| `cleanup_policy` | The topic is compacted on one side and not on the other |
| `schema` | A schema id resolves to another schema, or to none; a subject's versions differ |

### A side that moves under a read

A live side lets go of records while it is read, and a new side can lose records it held (a
leader elected uncleanly). A range is therefore read between two readings of both sides' starts
and the new side's end:

1. If neither start moved and the new end is not lower, the read **held**. If not, the range is
   read again from the starts as they now are: four reads at most.
2. A read that held and found nothing stands. One that found something stands only when a
   second read that held finds the same findings at the same places: a fault of the copy is
   there when asked again, a moment is not.
3. When no two reads agree, the last read that held is what is said, never hidden. When none
   held, the range is unverified, whole.

Every read of the new side's end is watched. A higher end, or the first drop, is journaled as a
`new_end` entry before the run reads on, so a run stopped and carried on after the new side
changed again still knows. A run that saw the new end go back is never `proven`.

`--only RANGE` asks one range again, now, as a run reads it, and writes no journal: a finding
that stays is in the copy, one that is gone was the copy not there yet. With `--keep DIR` it
also writes both sides' records of that range as dumps, and a spec that referees them offline.

### The journal

The journal is the run's only state: one append-only file, one JSON line an entry.

| Entry | Written | Holds |
|---|---|---|
| `begin` | Once, first | The spec's digest; the seed; for each partition both sides' bounds, the offsets both hold, whether it is compacted, and (translated) the offset gap where the sides meet; what was found while beginning; history only the new side holds; settings that differ; a drill's share and seed |
| `range` | Once a range | Its partition and offsets; why it was read (`head`, `tail`, `sample`, `mark`); records equal, unverified, and not yet copied; whether offsets had gaps; findings counted by kind, the first in full; a digest over the equal records' digests; the schema ids seen; (translated) the offset gap into and out of the range |
| `new_end` | When the new side's end was read higher than before, or lower for the first time | The highest end read, and the first drop |
| `groups` | Once | Positions checked, records to be read again, positions not judged, findings |
| `schemas` | Once | Ids seen, checked, unresolved; subjects compared and not compared; findings |
| `verdict` | Once, last | The whole report |

- **Durable before it counts.** An append returns once the line is synced (`sync_data`). A new
  file's directory is synced too. Nothing is skipped on a later run unless its entry was
  synced.
- **A hash chain.** Each entry carries its number and the SHA-256 of the line before it (the
  first, a line of zeros). The last line's hash, the **head**, stands for the whole run; a run
  prints it.
- **Resume.** A check that is killed resumes where its journal ends, with the same plan, and
  reads nothing twice: a range whose entry is in the journal is not read again, and only the
  range being read when the run stopped is. A test kills a run after eight reads and checks
  that the carried-on run reads only the rest.
- **A torn end.** A line is written whole, newline last, so a process killed mid-write leaves at
  most one last line with no newline. It was never acknowledged, and it is cut off on open.
- **A changed journal is refused.** Any other line that does not follow the one before means
  the file was changed or damaged. `shapeshift transition journal verify FILE [HEAD]` checks a
  journal without changing it; given the head a run printed, it also checks that the journal
  still ends there. Without the head, a journal rewritten from some line on, its hashes made
  again, still passes: keep the head where the journal's writer cannot change it.
- **No lock.** Nothing stops two runs from opening one journal at once: give each run its own.
  A drill needs a journal of its own in any case.

### The tape

A live stream gives no second look, and the referee prints no record. A tape makes a run happen
again: `Recorder` wraps each side (`Recorder::side`) and writes every call and its answer, an
error included, to a file; `Tape` answers a later run from it (`Tape::side`). The run then rules
as it ruled, on any machine. The tape is the crate's API; the command does not record one.

- **What it holds.** Names, offsets, timestamps, settings, and records as `Keep` says. By
  default (`Keep::Digests`), HMAC-SHA256 digests of each key, value and header value, never
  their bytes; a value's schema id is kept. The key is drawn when the recording starts and never
  written down, so a value with few possible contents cannot be found by hashing each
  candidate. Two records of one tape are equal exactly when their digests are, so a replay rules
  as the run did. `Keep::Bytes` keeps the bytes: such a tape holds the data.
- **Evidence.** A tape is written as a journal is, starting with a line that gives its version
  (3) and what it keeps, and it is created only where nothing is. A change to any line but the
  last is refused; the last is vouched for by the head its recorder gives, which
  `Tape::open_at` checks.
- **Asked in another order.** A replay answers by what is asked, at the point the run has
  reached: the next recorded answer to the same call, or failing that the last one before it.
  A later version of the referee may ask in another order, or more often.
- **A side's registry.** Whether a side resolves schema ids and lists subjects is written once,
  when it starts being recorded; each schema and subject asked for is a call like any other. A
  replay compares the schemas and subjects the run compared, and finds what it found. A tape of
  version 2, made before the registry was recorded, is still read: its sides answer as sides
  without a registry, as they did when it was made.

`tests/tapes/` holds one tape recorded on a Kafka 3.9.2 broker (two partitions of 60 records, a
value changed, a group five ahead), of version 2, in digests, with its head, its spec and its ruling. A test
replays every tape there and compares the ruling with the one stored beside it.

### The drill

A clean check does not show that it would have caught a fault on this stream, at this size. A
drill does. `--drill SHARE` alters that share of the records the check reads from the new side,
as they are read; `Drilled` wraps the new side from the first read, `begin` included.

- **Nothing is written.** A record is altered in the check's memory: the byte `0xd5` is added
  to its value, or a null value becomes that one byte.
- **Known in advance.** `drill::altered(seed, partition, offset, share)` decides each record: a
  64-bit hash of the seed, the topic, the partition and the offset (FNV-1a over the topic's
  name, then SplitMix64's mix) below the share × 2^64. The share is counted in whole parts per
  billion, so a drill read back from its journal alters the same records. `--seed` is the
  drill's seed and the sample's.
- **How often a sample catches it.** A drill misses every altered record with the chance
  (1 − share)^(records read): at one in a thousand and a sample of 3,000, about 5 runs in 100.
- **Never proven.** A drill that would be proven is `fenced`. It always exits 1, and is refused
  with `--require` and with `--only`.
- **It says so.** The journal's `begin` holds the drill, and its spec digest is a digest of the
  spec's digest with the share and the seed, so a check refuses a drill's journal and a drill a
  check's. The report's first line, `--summary-json` (`drill`), the metrics file
  (`shapeshift_transition_drill`) and `journal verify` all say it is a drill.

### Bounded memory

- **Two ranges at a time.** A range is read whole from each side (`fetch`, 1,000 records a
  call), compared, and let go: the records held are one range from each side, whatever the size
  of the topic, and what a translated walk reads to line the sides up again. A dump is never
  loaded whole.
- **What grows.** One range entry for each range read (its counts, its first findings, its
  schema ids, a digest), kept until the verdict, and read back from the journal when a run is
  carried on. With `records: all` that is one entry every `sample.range` offsets.
- **One thread.** No thread pool, no async runtime, no listener, no database. The run waits in
  one place of its own, `fence_wait` between the two reads of the old side's ends; the Kafka
  client also waits between its retries.
- **Caps.** A registry answer is held to 8 MiB, and a read to 30 seconds. One run looks up at
  most 1,000 schema ids and 2,000 subjects.

### Modules

| Module | Uses | Reads a side? |
|---|---|---|
| `record` | nothing | No: records, digests, a schema id |
| `log` | `record` | Defines `Log`; `MemLog` |
| `plan` | `log` (`TopicPartition` only) | No |
| `journal` | `record` (SHA-256) | No |
| `spec` | `record` (the spec's digest) | No |
| `compare` | `log`, `record` | Its comparisons take records, and are pure; `find_anchor` reads the new side through `Log` |
| `filelog`, `kafkalog` | `log`, `record` | Each is a side |
| `prefixed`, `drill`, `contract` | `log`, `record` | Through `Log` |
| `registry` | `log`, `record`, `spec` | `Registered` wraps a side; `Registry` reads HTTP |
| `offsetsync` | `log` | Through `Log` |
| `tape` | `filelog` (its line format), `journal`, `log`, `record` | Through `Log` |
| `check` | `compare`, `drill`, `filelog` (for `--keep`), `journal`, `log`, `plan`, `record`, `registry` (`same_schema`), `spec` | Through `Log`; it opens none |
| `run` | `check`, `drill`, `filelog`, `journal`, `kafkalog`, `log`, `prefixed`, `registry`, `spec` | It opens both |

`run` is the only module that depends on `check`, and nothing depends on `run`. Only `kafkalog`
reaches a cluster and only `registry` makes an HTTP request. `record`, `plan`, `journal` and
`spec` take no `Log` at all, which is why most of the tests need no cluster: unit tests of each
module, end-to-end runs over `MemLog` and dumps, a pair of logs that move on a clock of the
referee's own calls, the contract, one range asked again, registries served on this machine over
HTTP and HTTPS, the committed tape and the example. Two suites need brokers and are skipped
without them: one broker (`SS_KAFKA_BROKERS`: the contract, the referee, the run that made the
tape), and two (`SS_KAFKA_OLD`, `SS_KAFKA_NEW`: a seeded producer and a copier faulty on
purpose).

### The command

| Command | What it does |
|---|---|
| `shapeshift transition check --spec FILE` | Runs the check against its journal (`--journal`, or beside the spec: `transition.yaml` → `transition.journal`). `--require level\|proven`, `--seed`, `--drill SHARE`, `--summary-json`, `--metrics-file PATH`, `--insecure-source` |
| `shapeshift transition check --spec FILE --only RANGE [--keep DIR]` | Asks one range again (`topic[partition]:from..to`, or a journal's `topic/partition/from-to`); writes no journal |
| `shapeshift transition journal verify FILE [HEAD]` | Checks the chain, and that the journal ends at `HEAD` |

Exit 0 when the state asked for was reached (with no `--require`: when nothing was found wrong);
1 when it was not, or the check could not be made (`--summary-json`'s `ok` tells which); 2 for a
usage error. A drill always exits 1. A build without the `transition` feature still knows the
word, hides it from `--help`, and says how to get it.

**Not in this version:** subjects named by another strategy than the topic's name; mutual TLS,
OAUTHBEARER and AWS IAM; proof of every record without reading them all (`records: all` reads
both sides in full).

---

*shapeshift — © 2026 Nicholas Lu Chee Seng and the shapeshift contributors. Apache-2.0.
Repository: https://github.com/lucheeseng827/shapeshift*
