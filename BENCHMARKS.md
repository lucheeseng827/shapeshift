# Benchmarks — shapeshift

This is a **correctness proof, not a performance sheet.** For v0.1 the number that matters
is not throughput — it is *"does the file shapeshift writes actually read back, byte-for-byte
correct, in an engine we did not write?"* The answer is yes, and this document is the evidence:
a full round-trip of one deliberately-messy sample through both output paths (Parquet and a
self-contained Iceberg v2 table), read back with **DuckDB 1.5.4**, returning the **same rows and
the same aggregates**.

> **Why correctness first.** A JSON→columnar shaper that produces a file only *its own* reader can
> open is worthless — the whole point is to hand a Parquet/Iceberg dataset to the rest of the data
> ecosystem. Iceberg in particular has a sharp correctness edge (the `field-id` chain, §5) where a
> plausible-looking table is silently unreadable. So the acceptance gate for v0.1 is an **external
> engine**, not a self-round-trip. Performance is now **measured** with a reproducible harness —
> see [§7](#7-performance-measured) and [`benchmarks/`](./benchmarks/).

---

## 1. The sample

[`examples/events.jsonl`](./examples/events.jsonl) — **5 lines, one of them deliberately
un-parseable** (line 4). It exercises nested objects (`user.name`, `user.plan`), a missing nested
field (Linus has no `plan`), an array (`tags`, including an empty one), a missing top-level field
(Edsger has no `tags`), a mix of integer and fractional `amount`, an RFC3339 timestamp, a
`YYYY-MM-DD` date, and a boolean.

```jsonl
{"id": 1, "user": {"name": "Ada", "plan": "pro"}, "amount": 12.50, "event_at": "2026-07-13T09:15:00Z", "day": "2026-07-13", "tags": ["a","b"], "active": true}
{"id": 2, "user": {"name": "Grace", "plan": "free"}, "amount": 3, "event_at": "2026-07-13T10:00:00Z", "day": "2026-07-13", "tags": [], "active": false}
{"id": 3, "user": {"name": "Linus"}, "amount": 99.99, "event_at": "2026-07-12T23:59:59Z", "day": "2026-07-12", "tags": ["x"], "active": true}
not-json-a-bad-line
{"id": 4, "user": {"name": "Edsger", "plan": "pro"}, "amount": 0, "event_at": "2026-07-11T08:00:00Z", "day": "2026-07-11", "active": true}
```

**The invariant the whole round-trip checks:** 4 valid rows survive, line 4 is rejected (not
fatal), and

```text
sum(amount) = 12.50 + 3 + 99.99 + 0 = 115.49
```

must come out **identical** from the Parquet reader and the Iceberg reader.

---

## 2. Shape it (both output paths)

No `--spec` is passed, so shapeshift infers the spec on the fly (the inferred spec is shown in the
[README quickstart](./README.md#quickstart); it yields eight columns: `active bool`,
`amount float64`, `day date`, `event_at timestamp`, `id int64`, `tags json`, `user.name string`,
`user.plan string`). The two commands differ only in `--to`:

```bash
# Parquet
shapeshift shape -i examples/events.jsonl -o ./out/events.parquet --to parquet

# Iceberg v2 table directory
shapeshift shape -i examples/events.jsonl -o ./out/events_ice   --to iceberg
```

Real summary output (`shapeshift 0.1.0`, paths normalized to `./out`):

```text
shaped `events` → ./out/events.parquet (Parquet)
rows_in=4 rows_out=4 rejected=0 parse_errors=1 row_groups=1 bytes=2588
malformed / rejected rows → ./out/events.parquet.rejects.jsonl (1 parse, 0 shaped-out)
```

```text
shaped `events` → ./out/events_ice (Iceberg)
rows_in=4 rows_out=4 rejected=0 parse_errors=1 row_groups=1 bytes=3212
malformed / rejected rows → ./out/events_ice.rejects.jsonl (1 parse, 0 shaped-out)
iceberg table metadata → ./out/events_ice/metadata/v1.metadata.json
```

Both agree on the counts that matter: **`rows_in=4 rows_out=4 rejected=0 parse_errors=1`**. The one
un-parseable line was counted, sidecarred, and did **not** abort the run — exactly the honesty
contract.

---

## 3. The reject sidecar (the bad line is preserved, not swallowed)

The single parse error is written verbatim to `<output>.rejects.jsonl`, one JSON object per line.
Real content of `./out/events.parquet.rejects.jsonl`:

```jsonl
{"error":"ExpectedNull at character 0 ('n')","line":4,"raw":"not-json-a-bad-line"}
```

The record carries the three logical fields — the 1-based source `line`, the parser's `error`
message (here from the simd-json lexer, which read `n…` and tried to parse `null`), and the `raw`
line byte-for-byte so nothing is lost. Shaping rejects (a required column that resolves to
null/missing/uncoercible) land in the same sidecar; here there are none because inference makes
every column optional. This is what "the run never aborts on a bad line" looks like on disk: the
line is auditable, re-runnable, and counted, never silently dropped.

---

## 4. Read it back with DuckDB 1.5.4 (the external-engine gate)

`inspect` is shapeshift's own read-back (a self round-trip). The *acceptance* read is DuckDB — a
reader we did not write.

### 4a. shapeshift `inspect` (self round-trip)

```text
$ shapeshift inspect ./out/events.parquet
parquet file: ./out/events.parquet
  rows: 4
  row-groups: 1
  columns (8):
    active: Boolean
    amount: Float64
    day: Date32
    event_at: Timestamp(Microsecond, None)
    id: Int64
    tags: Utf8
    user.name: Utf8
    user.plan: Utf8

$ shapeshift inspect ./out/events_ice
iceberg table: ./out/events_ice
  format-version: 2
  table-uuid: 0db916c9-72c2-48c7-806b-9496574bce47
  current-snapshot-id: 2549659052819107110
  total-records: 4
  columns (8):
    active: boolean
    amount: double
    day: date
    event_at: timestamp
    id: long
    tags: string
    user.name: string
    user.plan: string
```

The logical → Arrow → Iceberg type mapping lands exactly as documented: `Float64`/`double`,
`Date32`/`date`, `Timestamp(µs, no zone)`/`timestamp`, the nested `tags` array kept as a JSON
string (`Utf8`/`string`), and the flattened `user.name` / `user.plan` columns.

### 4b. DuckDB `read_parquet()` and `iceberg_scan()` — same rows, same aggregate

```sql
-- Parquet path
SELECT count(*) AS rows, round(sum(amount), 2) AS total
FROM read_parquet('./out/events.parquet');
--  rows=4   total=115.49

-- Iceberg path (catalog-less; version-hint.text points at the current metadata)
INSTALL iceberg; LOAD iceberg;
SELECT count(*) AS rows, round(sum(amount), 2) AS total
FROM iceberg_scan('./out/events_ice');
--  rows=4   total=115.49
```

Verified with **DuckDB 1.5.4**: both paths return **4 rows** and **`sum(amount) = 115.49`** —
identical. Types, the `YYYY-MM-DD` → `DATE` and RFC3339 → `TIMESTAMP` conversions, the
nested-flattened `user.name` / `user.plan` columns, and the nulls (Linus's absent `user.plan`,
Edsger's absent `tags`) all read back correct in both engines. The Iceberg table is read
**end-to-end from the table directory with no catalog server** — DuckDB follows
`metadata/version-hint.text` → `metadata/v1.metadata.json` → the manifest list → the manifest →
the data Parquet, and joins the columns by field-id (§5).

> These DuckDB results are stated as **verified** (DuckDB 1.5.4). DuckDB is not installed in the
> build/CI image, so the SQL above is the reproduction recipe, not a captured CI log — run it
> locally against the two outputs from §2 to confirm.

---

## 5. The field-id chain (why the Iceberg table is *genuinely* readable)

Iceberg readers match manifest columns to data columns by **field-id**, never by name. shapeshift
threads one id space `1..=N` through four layers; this is the correctness edge that a hand-rolled
Avro encoder exists to protect (full rationale in [ARCHITECTURE.md §8](./ARCHITECTURE.md)).

**Evidence from the table written in §2** (`./out/events_ice`):

- **Iceberg schema (`metadata/v1.metadata.json`)** assigns ids `1..=8`:

  ```
  (1, active, boolean)  (2, amount, double)  (3, day, date)  (4, event_at, timestamp)
  (5, id, long)  (6, tags, string)  (7, user.name, string)  (8, user.plan, string)
  ```

- **Manifest Avro (`metadata/<uuid>-m0.avro`)** — its embedded schema JSON carries the
  `field-id` attributes on the `manifest_entry` fields (`grep -c` over the file's strings finds the
  `field-id` markers present in the header schema). These are the ids DuckDB uses to map manifest
  columns; if they were missing the scan fails with the internal error **"No default expression in
  FieldId Map."**
- **Data Parquet (`data/<uuid>.parquet`)** carries `PARQUET:field_id = 1..N` stamped onto each
  column before the file is written (verified: the ids appear on the Parquet columns).

The general Rust Avro crate (`apache-avro`) **drops** the custom `field-id` attributes when it
serializes the schema into the OCF header — which is precisely why shapeshift emits the Avro Object
Container File itself (~150 LOC) and preserves the field-id-carrying schema JSON byte-for-byte. The
successful `iceberg_scan()` in §4b **is** the end-to-end proof that this chain is intact: DuckDB
could not have joined manifest to data without it.

### Iceberg table layout produced

```text
out/events_ice/
  data/f7eb70a1-….parquet                       data (Parquet, PARQUET:field_id 1..8)
  metadata/da49769d-…-m0.avro                    manifest      (hand-rolled Avro, field-ids)
  metadata/snap-2549659052819107110-1-….avro     manifest list (hand-rolled Avro)
  metadata/v1.metadata.json                       table metadata (format-version 2)
  metadata/version-hint.text                      → 1
```

One append snapshot per run — unpartitioned here, since this run set no `--partition-by`
(identity partitioning would fan the data out under `data/<col>=<value>/`). `total-records=4`
and the single `current-snapshot-id` match the summary line from §2.

---

## 6. The `cost` command is honest by construction

Not a benchmark, but part of the same "no flattery" acceptance surface: `cost` **never guesses a
vendor price** (you supply your plan's effective `$/million MAR`), and it will print a **negative**
saving for a job too small to amortize. Both are real outputs.

A tiny job (the 4-row sample) against a self-host cost of one cent — honestly negative:

```text
$ shapeshift cost -i examples/events.jsonl --vendor-per-million 0.75 --self-host-cost 0.01
billable rows (MAR-equivalent): 4
vendor:     $0.00  (@ $0.75/million MAR)
self-host:  $0.01
saved:      $-0.01  (-333233.3%)
```

The same arithmetic at a realistic monthly volume (50M rows), where self-hosting amortizes:

```text
$ shapeshift cost --rows 50000000 --vendor-per-million 0.75 --self-host-cost 12.00
billable rows (MAR-equivalent): 50000000
vendor:     $37.50  (@ $0.75/million MAR)
self-host:  $12.00
saved:      $25.50  (68.0%)
```

`vendor_cost = rows/1e6 × price`, `saved = vendor_cost − self_host_cost`. The tiny-job case is not a
bug — it is the whole point: shapeshift shows you when self-hosting does *not* pay, instead of
selling you a number.

---

## 7. Performance: measured

**Measured with the reproducible harness in [`benchmarks/bench.py`](./benchmarks/bench.py)**
(python3 stdlib + cargo, no other deps — run it on your hardware and compare). Datasets are
generated by a deterministic formula in the shape of `examples/events.jsonl` (no RNG, no wall
clock); every child process is measured with `os.wait4` per-child `ru_maxrss`. These numbers are
from **one stated machine** — they are evidence the design properties hold, not a promise for
yours; the harness exists so you never have to extrapolate.

**Machine:** Intel Xeon @ 2.80 GHz (4 cores), 15.7 GiB RAM · rustc 1.94.1 · release build.
**Binary:** the shipped **musl-static** lean binary (`--target x86_64-unknown-linux-musl`,
~4.0 MB, stripped, when these runs were made).

**Its size since.** Built the same way with rustc 1.100.0 (release profile, stripped,
`static-pie`, no dynamic library): **0.5.0 is 5,433,992 bytes (5.18 MiB)** and **0.6 is
6,318,792 bytes (6.03 MiB)** (main on 28 Nov 2026), +16%. 0.6 adds to the lean binary the CSV,
TSV and XML readers, `convert`, change feeds (`changes:`, tombstones), `--metrics-file` and
`shapeshift mcp` (stdio JSON-RPC, no new dependency). Its pulled sources (`http`, `mysql`,
`postgres`), the console (`serve`), object storage and zstd stay behind off-by-default features:
the lean binary links no network client and no database driver.

**0.7 (main on 6 Dec 2026), with rustc 1.97.0:** 8,924,160 bytes (8.51 MiB) against 0.6.0's
6,359,616 bytes (6.07 MiB) built the same way, **+40%**: still `static-pie` with no program
interpreter, and still no network client, database driver or C code in it. Its dependency tree
has 123 crates, shapeshift's own six among them, against 114. Thirteen are new, all pure Rust:
`regex-lite` for `matches`, `ruzstd` for reading zstd-compressed Avro files, `arrow-ord`;
`sha2` (which names a table's commits) with the six crates it depends on (`block-buffer`,
`cpufeatures`, `crypto-common`, `digest`, `generic-array`, `typenum`); and `md-5` (the row
digest of `sync verify`'s checksum) with `hybrid-array` and `const-oid`. Re-measured with them
on 22 Dec, from a fresh `--locked` build of the release's code, the release binary is the same
8,924,160 bytes: that digest is reached only by `sync verify`, whose code is compiled only with
the `postgres` or `mysql` feature, so the linker drops it. Four are gone (`num`, `num-iter`,
`num-rational`, `static_assertions`). Most of the growth is 0.7's own code in the default build:
Avro and Parquet input, quality rules, and the `check`, `plan`, `add-files` and `sync` commands.
The sources `sync` reads (Postgres, MySQL, Kafka), the log source and the referee stay behind
their features.

**The runs.** They were measured on the earlier, ~4.0 MB build named above, and have not been
re-run since; the sizes in the paragraphs above are later builds':

| bench | rows | input | wall | rows/s | input MB/s | peak RSS |
|---|---|---|---|---|---|---|
| jsonl→parquet | 10,000 | 1.5 MB | 0.06s | 157,980 | 24.3 | 9.9 MiB |
| jsonl→iceberg | 10,000 | 1.5 MB | 0.06s | 163,567 | 25.1 | 9.9 MiB |
| jsonl→parquet | 1,000,000 | 157 MB | 3.85s | 259,769 | 40.7 | 12.3 MiB |
| jsonl→iceberg | 1,000,000 | 157 MB | 3.84s | 260,646 | 40.8 | 12.4 MiB |
| jsonl→parquet | 8,000,000 | 1,260 MB | 29.3s | 273,495 | 43.1 | **14.1 MiB** |
| jsonl→iceberg | 8,000,000 | 1,260 MB | 29.7s | 269,506 | 42.4 | **14.1 MiB** |
| json-array→parquet | 1,000,000 | 157 MB | 8.15s | 122,752 | 19.2 | 12.0 MiB |

> The `json-array` row above is **pre-tape** and is kept for the record. That path now
> parses onto a tape as well — see [json-array on the tape too](#json-array-on-the-tape-too),
> measured separately because it was measured on a different machine.

- **Bounded RAM: verified.** Peak RSS goes 9.9 → 12.3 → 14.1 MiB while the input grows
  1.54 MB → 157 MB → 1,260 MB (**~820×**, exact byte counts from the harness's JSON output) —
  the flat curve the row-group==batch design promises, and the streamed json-array path sits on
  the same line. (Row-group == batch: the Shaper flushes a `RecordBatch` every `row_group_rows`,
  default 50,000, and the sink closes that row group immediately.)
- **Throughput: ~260–275k rows/s (~43 MB/s of input) on this machine**, steady from 1M to 8M
  rows, Parquet and Iceberg within a couple of percent of each other — the Iceberg path costs
  almost nothing over Parquet because it *is* the Parquet writer plus a metadata tail.
- **`json-array` input used to be the exception**, at ~123k rows/s in this sweep, because it
  still built an owned `serde_json::Value` per element while JSONL parsed onto a tape. That
  gap is now closed — see [json-array on the tape too](#json-array-on-the-tape-too). The row
  above is left as measured so the before/after is legible rather than quietly restated.
- **This number has moved a lot, in three steps.** The same sweep on the same machine measured
  121,185 rows/s at 8M rows before any of it. Removing the per-row allocations took it to
  149,649; overlapping the writer added nothing on musl at that point; parsing onto a tape took
  it to 273,495. Each step is A/B'd below.
- **Cold start: 3.0 ms** median (binary exec → 4 rows shaped → exit) — no JVM, no interpreter,
  no warm-up.
- **Snappy vs zstd** (glibc `--features zstd` fat build, same 1M rows): zstd wrote **11 MB vs
  Snappy's 20 MB (1.85× smaller)** at ~2% more wall time.
- **The allocator trade, much smaller than it was.** On a **glibc** (host) build the same
  engine runs ~1.34× faster (367k rows/s at 8M rows on this machine, against musl's 273k).
  That gap used to be ~2× on the parse path alone; the tape reader closed most of it by
  removing what there was to allocate. glibc malloc still *retains* the freed batch buffers
  (its dynamically rising mmap threshold), so its peak RSS appears to grow with input — 67 MiB
  at 8M rows against musl's flat 14 MiB. That is allocator retention, **not a leak**: `MALLOC_MMAP_THRESHOLD_=65536` on the same
  glibc binary is flat at 16 MiB, and the shipped musl binary is flat at 13 MiB. Pick your
  binary by what you're optimizing for; the harness measures both.

### Where the per-row cost went

The gap between the glibc and musl numbers above is the tell: a build that differs only in
its allocator should not differ in throughput unless the hot loop is *allocating*. Three
allocations per row were doing no work, and removing them is what moved the table above.

| removed | was | now |
|---|---|---|
| path re-split | `select()` split the column's dotted path into a fresh `Vec<&str>` per column, per row (8/row on this shape) | compiled once at build time into `Segment`s; the loop selects through them with no allocation |
| value clone | `coerce` took an owned `Value`, so every cell cloned out of the record — a heap allocation per string, a deep clone per array, including for `date`/`timestamp` columns that only parse the text and drop it | `coerce` reads `&Value`; `Cell::Str` holds a `Cow`, so a value that survives as-is borrows the record's bytes. Only a synthesized value (a transform's output, a stringified number, a serialized nested value) allocates |
| raw line copy | `JsonlReader` built the raw line `String` for **every** row, because simd-json parses destructively and the original bytes had to be saved before parsing — but they are only read on a reject | the parse runs on a reused scratch copy and `buf` keeps the pristine line, so a clean run never builds the string |

Bounded RAM is unaffected — the flat-RSS check still passes, and peak RSS came out marginally
lower. Output is unchanged: the shaped Parquet is byte-identical to the previous binary's for
both the Parquet and Iceberg paths, and the reject sidecar matches.

What is *not* done yet, and would be the next step change: the pipeline is still single-
threaded (parse, shape, encode, compress all on one core), and the per-row `Vec<Cell>` is the
one allocation left in `push`.

### Overlapping the writer with the shaper (`--pipeline`)

Encoding and compressing a row group used to take turns with shaping the next one on a
single core. `--pipeline` hands finished row groups to a writer thread so the two overlap.
It never changes the output — the shaped Parquet is byte-identical with it on and off, on
both targets — only who is idle.

**Same machine, 1M rows / 157 MB → Parquet, three interleaved reps, median:**

| build | `--pipeline off` | `--pipeline on` | |
|---|---|---|---|
| glibc | 226,947 rows/s (29.3 MiB) | **257,628 rows/s** (21.6 MiB) | **+13.5%** |
| musl (shipped) | 149,182 rows/s (11.7 MiB) | 141,298 rows/s (12.0 MiB) | **−5.3%** |

Over the full 8M-row sweep the glibc gain is **+16.4%** (222,833 → 259,380 rows/s), and peak
RSS *falls* (138.5 → 61.5 MiB) because the batch buffers turn over faster.

**The default was `auto`: on, except on musl — and the tape reader below changed that.**
musl's malloc takes a single global lock, so at the time a second allocating thread contended
with the first instead of scaling. What changed is not the allocator but how much the shaper
asks of it: parsing onto a reusable tape stopped allocating per record, so there is no longer
a lock to fight over. Re-measured after that change, five interleaved reps:

| build | `--pipeline off` | `--pipeline on` | |
|---|---|---|---|
| glibc | 281,649 rows/s | **344,550 rows/s** | **+22.3%** |
| musl (shipped) | 238,850 rows/s | **262,779 rows/s** | **+10.0%** |

So `auto` is now simply **on**, on both. `--pipeline on|off` overrides it either direction.
The earlier reasoning was not wrong; its premise was removed.

Memory stays bounded by the row group, not the input — at most two batches exist at once —
and the writer thread is spawned lazily on the *second* row group, so a single-row-group
run (every small input, including the 4-row cold-start case) never pays for a thread it
would have nothing to overlap with. Cold start is unchanged at ~3 ms.

**The negative result is the useful half.** The first attempt put the *source* on the far
thread instead, handing `serde_json::Value`s across. That measured **~2× slower** than
single-threaded on *both* glibc (0.47×) and musl (0.54×). A `Value` is a tree of small heap
allocations, so shipping one to another thread means every record is allocated on one core
and freed on another — cross-arena frees fight the allocator, and the consumer chases
pointers into memory another core just wrote. An Arrow `RecordBatch` is the opposite shape:
a few large contiguous buffers behind an `Arc`. *What* crosses the boundary mattered far
more than whether anything did.

### Not building a `Value` per record (the tape reader)

The engine's record model was `serde_json::Value` — a tree of small heap allocations, one map
per object and a `String` per key and per string value, built and thrown away for every record.
That was the single largest remaining cost, and it fell hardest on the shipped musl binary.

`shapeshift-json` now parses JSONL onto a **reusable simd-json tape**: a flat `Vec` of nodes,
reused between records, whose strings point back into the read buffer. Nothing is allocated per
record in the steady state. Parse only, 1M records of the benchmark shape
([`shapeshift-json/examples/parsebench.rs`](./shapeshift-json/examples/parsebench.rs) — run it
yourself):

| record model | glibc | musl |
|---|---|---|
| owned `serde_json::Value` | 540k rec/s | 256k rec/s |
| borrowed value | 855k rec/s | 488k rec/s |
| **tape, reused buffers** | **1,849k rec/s** | **1,592k rec/s** |

Read the *gap* as well as the rows: the owned model is 2.1× slower on musl than on glibc, the
tape only 1.16×. With nearly nothing to allocate, the allocator nearly stops mattering — which
is why this, and not a different allocator, was the answer to the section below.

End to end, 1M rows → Parquet, three interleaved reps, median:

| build | value model | tape | |
|---|---|---|---|
| **musl (shipped)** | 143,557 rows/s (11.6 MiB) | **241,211 rows/s** (11.7 MiB) | **+68.0%** |
| glibc | 238,817 rows/s (20.1 MiB) | **351,486 rows/s** (21.4 MiB) | **+47.2%** |

**The `serde_json::Value` contract did not change.** `shapeshift-core` reads records through a
`Record` trait that `&Value` implements, so `Shaper::push(&value)` behaves exactly as before and
an embedder sees no difference. Both models run the same coercion code, and
`tape_and_serde_agree_on_every_accessor` asserts they answer identically — it caught two real
divergences during development: simd-json's `as_f64` refuses an integer node (so `3` in a
`float64` column would have been written as **null**), and `u64` past `i64::MAX` converted to
null. Text rendering goes through serde_json rather than simd-json's encoder for the same
reason: the two disagree (`1.79e308` vs `1.79e+308`), and a column's bytes must not depend on
which reader produced them.

`json-array` input now takes the same path — see below.

### json-array on the tape too

The array reader already framed each element into a reusable buffer, exactly as the line
reader framed lines. So the only thing between `json-array` and the tape was that nothing had
been written to use it: the framing was factored out of the `Value` iterator (one
implementation of the array's state machine, shared, the same split JSONL uses), and a
`TapeJsonArrayReader` was built on top of it. A `TapeSource` trait lets the shape loop keep one
tape path rather than growing one per input format.

The element scanner, the streaming behaviour, and the error semantics are untouched: a bad
element is still recoverable and still reports its 1-based element index, a malformed array is
still reported once and ends iteration.

1M rows / 157 MB, three interleaved reps, median. **Different machine from the table above**
(Xeon @ 2.10 GHz, 4 cores, 16 GiB, rustc 1.94.1), so read the deltas, not the absolutes:

| build | before | after | |
|---|---|---|---|
| **musl (shipped)** | 151,268 rows/s | **308,298 rows/s** | **+103.8%** |
| glibc | 318,094 rows/s | **436,462 rows/s** | +37.2% |

Peak RSS is unmoved (11.9 → 12.2 MiB on musl).

musl doubling while glibc gains a third is the [allocator story](#the-allocator-was-the-standing-bottleneck-on-musl)
again, from the other end: an owned `Value` per element costs most where malloc takes a global
lock, so removing it is worth most there. On the same machine `json-array` now runs at **93.5%
of JSONL's rate on musl** (308,298 vs 329,779) against 46% before. What is left is the element
scanner — a byte-at-a-time depth/string walk, where JSONL splits lines with `memchr` — and that
is the next thing to look at if this path ever matters more.

**A second, smaller thing was fixed on the way.** The array reader materialized an owned
`String` of every element *before* parsing, so the raw text would be available if the parse
failed — while JSONL had been switched to a scratch copy months earlier precisely so the raw
line is built only on the error path. Bringing the array reader across removes an allocation
per element. On glibc it measured as **nothing** (312,385 vs 312,299 rows/s — one small
alloc/free against a 3.2 µs row budget is below noise); it is kept for consistency and because
the same class of allocation is what musl charges for, not because it showed up in a number.

### The allocator was the standing bottleneck on musl

Two independent measurements on this machine pointed at the same thing. Kept here because it
is what led to the tape reader above, and because the shape of the argument generalizes:

| workload (1M rows / 157 MB) | glibc | musl | musl penalty |
|---|---|---|---|
| `cost -i` (parse only — build a `Value` per record, drop it) | 1.96s | 12.06s | **6.2×** |
| `shape -i -o` (parse + shape + write) | 4.59s | 6.74s | 1.5× |

Parsing in isolation is **six times** slower on the shipped binary, because that workload is
almost pure allocate-and-free and musl serializes it. It is diluted to 1.5× in a full run
only because the rest of the work is not allocation-bound. This is also why the writer
thread loses on musl while winning on glibc.

The lever it pointed at was the allocator itself, not more threads — but every well-known
drop-in (mimalloc, snmalloc, rpmalloc) is C or C++, which the lean musl build deliberately does
not link. **Reducing allocation was the portable alternative, and it is the one taken above.**
The tape reader removed the `Value` tree, and with it most of the gap: the parse-only penalty
fell from 6.2× to 1.16×, and the end-to-end one from 1.5× to ~1.34×. The `json-array` source
was the last holdout on the owned model and has since been brought across too — where it
promptly doubled on musl and gained a third on glibc, which is this same argument arriving a
second time.

### Schema-drift detection: the cost of the default

`drift.policy` defaults to `warn`, so every run scans each record against the schema's consumed
paths. That is not free, and this is what it costs. **Same machine as above; glibc release build
(`cargo build --release -p shapeshift-cli`), 1,000,000 rows / 157 MB of the same
`examples/events.jsonl` shape → Parquet.** Runs are interleaved A/B/A/B so machine drift hits both
arms equally; the figure is the median of 6.

| run | policy | median wall | vs `ignore` | peak RSS |
|---|---|---|---|---|
| clean (schema covers the source) | `ignore` | 4.47s | 1.00× | 28.3 MiB |
| clean (schema covers the source) | `warn` | 4.75s | **1.06×** | 28.1 MiB |
| every row drifts (6 uncovered fields) | `ignore` | 2.30s | 1.00× | 11.1 MiB |
| every row drifts (6 uncovered fields) | `warn` | 3.38s | 1.47× | 11.1 MiB |
| every row drifts (6 uncovered fields) | `rescue` | 5.61s | 2.44× | 30.9 MiB |

- **On a run that has not drifted — the case that matters, because it is every healthy run — the
  default costs ~6% of wall time and nothing measurable in RAM.** The scan does one trie lookup per
  record key and only builds a path string on a miss, so a covered key costs a few short string
  comparisons and no allocation.
- **A run where every row drifts costs 1.47×**, and `rescue` on that same run 2.44× — it builds and
  serializes a JSON object per row. That is the price of not losing the data; it is also a spec
  that is badly out of date, and the report tells you exactly which columns to add.
- `--on-drift ignore` restores the v0.1 hot loop exactly: no tracker is constructed and `push` does
  no drift work at all.
- The drifting rows here are cheaper in absolute terms because that spec declares one column
  (`id`) instead of eight — compare down the `vs ignore` column, not across the rows.

### Quality rules: what a typical rule set costs

`quality:` checks every row a run writes against the spec's rules. **A different machine from the
tables above: Intel Xeon @ 2.10 GHz (4 cores), rustc 1.97.0, the lean glibc release build
(`cargo build --release -p shapeshift-cli`), 1,000,000 rows / 157 MB of the
`benchmarks/bench.py` shape → Parquet, `schema: strict` with seven declared columns.** The run is
clean: every row passes every rule, the case every healthy run is. Runs are interleaved A/B/A/B,
the figure is the median of 6, peak RSS by `wait4` (29 Nov 2026).

| run | median wall | vs no rules | peak RSS |
|---|---|---|---|
| no rules | 1.93s | 1.00× | 21.5 MiB |
| six rules: `not_null`, `range`, `accepted_values`, `matches`, `unique`, `max_lateness` | 2.80s | **1.45×** | 48.6 MiB |

Each rule alone, the median of 4:

| rule | vs no rules | peak RSS |
|---|---|---|
| `not_null(id)` | 1.02× | 21.4 MiB |
| `range(amount)` (`min: 0, max: 1000`) | 1.04× | 22.6 MiB |
| `accepted_values(plan)` (three values) | 1.02× | 21.0 MiB |
| `max_lateness(event_at)` | 1.03× | 21.7 MiB |
| `unique(id)` | 1.14× | 48.9 MiB |
| `matches(name)` (`^[A-Z][a-z]+$`) | 1.29× | 21.5 MiB |

- **Four of the six cost a few percent each**, near the noise: a rule compares a cell the shaper
  has already coerced, and allocates nothing.
- **`unique` costs about 10–14% and 27 MiB** (another round of the same runs gave 1.10×): it
  hashes each key once (seeded afresh each run) into a set of at most 1,000,000 keys, which holds
  18 MiB and briefly 27 MiB as it last grows. Past a million keys it checks no more rows, and says
  so.
- **`matches` costs about 22–29%** (the other round gave 1.22×). Its engine is `regex-lite`, which
  has no lazy DFA: about 0.27 µs to match a five-letter name, 1 µs an email address. The full
  `regex` crate matched the same in 21 ns and 37 ns in a micro-benchmark, and would add 0.64 MiB to
  the lean binary, where `regex-lite` and the rest of `quality:` add 108 KiB (6,317,504 → 6,428,400
  bytes). The lean binary's size won; a spec that needs fast patterns on every row should know
  the price.
- With no `quality:`, the hot loop does no quality work at all: the shaper holds no rules.

### Checking a table (`check`): the rules without the parsing

`check` runs the same rules over a table's rows as Parquet holds them, with no JSON to parse in
front of them. **The machine of the quality table above (Intel Xeon @ 2.10 GHz, 4 cores), the
lean release build, an Iceberg table of the same 1,000,000 rows (one 20 MB data file, written by
`shape`).** Median of 5, peak RSS by `wait4`, process start included (29 Nov 2026).

| check | median wall | peak RSS |
|---|---|---|
| no rules, freshness only (`event_at`) | 0.043s | 14.0 MiB |
| `not_null(id)` | 0.042s | 14.2 MiB |
| `range(amount)` | 0.044s | 14.2 MiB |
| `accepted_values(plan)` | 0.039s | 14.2 MiB |
| `max_lateness(event_at)` | 0.043s | 14.2 MiB |
| `unique(id)` | 0.160s | 35.6 MiB |
| `matches(name)` | 0.463s | 14.2 MiB |
| the six together | 0.731s | 38.2 MiB |

- **A cheap rule costs what reading its column costs**: one column of a million rows in about
  40 ms, near the process's own start. Only the columns the rules name are fetched.
- **`unique` and `matches` are the whole of the rest**, as in a run: `unique` hashes each key
  into its bounded set (21 MiB more), and `matches` is `regex-lite` at about 0.42 µs a name.
- A check of the whole table reads every live row. `--since` reads only the files the newer
  snapshots added, so a check every few minutes reads what those minutes wrote.

### Row filter (`where`): what testing every record costs

`where` is tested on every record before it is shaped. **A different machine from the tables above
(Intel Xeon @ 2.30 GHz, 4 vCPU, glibc release build); compare down the ratio column.** 1,000,000
rows / 156 MB of the `benchmarks/bench.py` shape → Parquet, the four arms interleaved, median of
6.

| run | median wall | vs no filter | peak RSS | rows out |
|---|---|---|---|---|
| no filter | 1.71s | 1.00× | 22.9 MiB | 1,000,000 |
| keeps every row, one test (`id is not null`) | 1.74s | **1.02×** | 21.3 MiB | 1,000,000 |
| keeps every row, compound (`id >= 0 and (user.plan in (…) or user.plan is null) and active is not null`) | 1.80s | **1.05×** | 21.4 MiB | 1,000,000 |
| keeps a quarter (`user.plan = 'pro'`) | 0.85s | 0.50× | 19.3 MiB | 250,000 |

- **A filter costs 2–5% on a run that keeps every row**, the case where it does nothing useful: each
  test is a path walk and a comparison on the parser's tape, with no copy and no allocation.
- **A filter that drops rows pays for itself:** the dropped ones are never shaped, so keeping a
  quarter of the rows halves the run.
- Memory does not move: the filter holds nothing per row.

### The nesting limit: what checking every record costs

A record nested deeper than 512 levels is refused before anything recurses over it (CHANGELOG,
Fixed). The tape readers read the depth off the parsed tape, stepping over every subtree too
small to matter; the owned readers decide from the bytes, counting brackets with `memchr` only
for a record over 1 KiB. **Intel Xeon @ 2.10 GHz, 4 vCPU, glibc release build (`opt-level = "z"`,
as shipped)**, the binary before and after the check, interleaved, median of the last 5 of 6:

| input → Parquet | before | after | change |
|---|---|---|---|
| 1,000,000 rows / 157 MB, the `benchmarks/bench.py` shape (157 B a row) | 2.500s | 2.489s | −0.4% |
| 100,000 rows / 238 MB, 40 nested fields a row (2.4 KB, ~520 tape nodes: the walk runs) | 8.670s | 8.309s | −4.2% |

- **Within run-to-run noise either way** (single runs varied by ±5%). Per record, measured
  directly: the tape check is one step for a record under 512 nodes and about 3% of the tape
  parse for a wide one; the owned check is free under 1 KiB and 2–10% of building the `Value`
  above it.
- The same input with one line nested 50,000 deep: before, `stack overflow, aborting`; after,
  `parse_errors=1` and the other rows land.

### Avro and Parquet input: what a binary format costs

The same 1,000,000 rows (an id, two strings, a float, a timestamp) as JSON Lines (108 MB), as
Parquet from pyarrow (Snappy, 20 MB) and as an Avro container file from fastavro (Snappy, 18 MB),
each shaped by the same strict spec into Parquet. **The machine of the quality tables (Intel
Xeon @ 2.10 GHz, 4 cores), the lean release build, a local disk.** Median of 3 (29 Nov 2026).

| input | wall | peak RSS |
|---|---|---|
| JSON Lines | 1.02 s | 27 MiB |
| Parquet | 1.95 s | 32 MiB |
| Avro | 1.96 s | 25 MiB |

- **Memory is bounded the same way:** a Parquet input is read 8,192 rows at a time, an Avro one a
  block at a time (a block may inflate to 256 MiB at most).
- **The binary formats are slower than JSON for now.** A record from either is built as a JSON
  value, written out and taped, as a CSV or XML row is, while JSON Lines are taped as they are
  read. Decoding alone (`convert … -o /dev/null`) takes 1.07 s for the Parquet file and 1.11 s for
  the Avro one, against 1.36 s for the JSON Lines. Writing each record straight onto the tape, with
  no value in between, is the next step: taken for Avro and for Parquet (below).

**Avro straight onto the tape (5 Dec 2026).** An Avro datum is now decoded onto the tape itself:
no value is built and no text parsed, and its strings point into the block they were read from.
The same shape of files, made again by the same recipe (fastavro, Snappy: 20.6 MB of Avro, 115 MB
of JSON Lines), the same strict spec into Parquet. **Another machine: Intel Xeon @ 2.30 GHz, 4
cores, the lean release build, a local disk.** Median of 3; the binaries before and after are
built from consecutive commits.

| input | wall | peak RSS |
|---|---|---|
| JSON Lines | 0.97 s | 27 MiB |
| Avro, a value written out and taped (before) | 1.91 s | 25 MiB |
| **Avro, straight onto the tape** | **1.23 s** | **25 MiB** |

- **The same output, byte for byte.** The Parquet each binary shaped from this file is the same
  file, and so it is for a file of every Avro type (records within records, maps with their keys
  out of order and one given twice, arrays, unions, enums, decimals, dates, times, timestamps,
  bytes), shaped by a spec and inferred.
- **What is left between Avro and JSON Lines** is building the tape as the value path left it:
  each object's entries in key order (a record's fields are reordered for every datum, from an
  order worked out once from its schema), and a timestamp's text, which the reader makes.

**Parquet straight onto the tape (5 Dec 2026).** A Parquet row is now written onto the tape from
its batch's columns: no value is built, and its strings point into the batch. The same rows as a
Parquet file (pyarrow, Snappy, 18.4 MB), the same strict spec, the same machine as the Avro run
above; median of 3, the binaries before and after built from consecutive commits.

| input | wall | peak RSS |
|---|---|---|
| JSON Lines | 1.01 s | 25 MiB |
| Parquet, a value written out and taped (before) | 1.73 s | 30 MiB |
| **Parquet, straight onto the tape** | **1.16 s** | **31 MiB** |

- **The same output, byte for byte**, again: this file, and a file of every kind of column (structs
  with their fields out of order and structs within them, lists, maps with their keys out of
  order and maps of integer keys, a dictionary, decimals, dates, times, timestamps, binary,
  unsigned integers past `i64::MAX`), shaped by a spec and inferred.

### Upsert (`--merge-on`): what a merge costs over an append

A merge does everything an append does, then finds the rows the delta supersedes — reading only
the **key column** of existing data files that could hold one — and writes their position deletes.
This measures that extra work. **A different machine from the runs above: 4 vCPU Intel Xeon @
2.10 GHz, glibc release build (`cargo build --release -p shapeshift-cli`).** Each run starts from
a fresh copy of the same base table; the figure is the median of 3. The delta is 100,000 JSONL
rows (10 MB): 50,000 updates to keys already in the table and 50,000 new keys. The base is
1,000,000 rows of the same five-column shape.

| base table | delta's updates | `--append` | `--merge-on id` | peak RSS (append → merge) | what the merge read |
|---|---|---|---|---|---|
| one data file | at random keys | 0.144 s | 0.368 s | 14.1 → 33.3 MiB | 1 file's key column (1M keys) |
| ten data files, ids ascending | the newest 100,000 keys | 0.149 s | 0.242 s | 14.9 → 33.2 MiB | 1 file; **9 pruned** by key bounds |

- **The merge's extra cost is reading keys, not rewriting data.** 0.22 s on top of the append to
  read a million keys and write 50,000 deletes; no existing data file is rewritten.
- **Pruning is what keeps it from scaling with the table.** When the updated keys cluster (recent
  rows, ascending ids), a file whose manifest key bounds miss the delta is never opened. Updates at
  random keys across every file read every file's key column. Partitioning by the key keeps
  those reads local, but pruning by partition is not implemented yet.
- **Memory follows the delta.** The merge peaks 19 MiB above the append: on top of one row group it
  holds an entry per distinct key in the delta (here 100,000), the positions it deletes (here
  50,000), and the key-column batch it is reading. It holds nothing per live *table* row; the one
  table-sized cost is the positions earlier merges deleted (none here), loaded so they are skipped.
- Read back with DuckDB 2.0 `iceberg_scan`: 1,050,000 rows, every id distinct, 50,000 carrying the
  update.
- **On an object store the cost is requests, so this counts them** (timings against a local S3 mock
  would say nothing about S3; the next section adds S3-like latency). The same merge into the same
  1M-row table, stored on an S3-compatible server (moto), read the existing data file with exactly
  **21 ranged `GET`s**: the footer, then one per row group (20 groups of 50,000 rows), each carrying
  only the `id` column's chunk. (It also cost a `HEAD` until the file's size was taken from its
  manifest.) That was 6.0 MB of the 8.7 MB file — on this narrow table the key column
  *is* most of the bytes (unique `int64` ids barely compress; the other four columns are
  near-constant). On a table with a wide payload column the same read fetched under a quarter of
  the file (`files::tests` in `shapeshift-iceberg`).
- Reading through the range-prefetching path instead of parquet's own file reader cost nothing
  measurable locally: interleaved A/B, 8 runs each, 0.387 s → 0.390 s (one file) and
  0.286 s → 0.281 s (ten files).
- Correctness is checked separately, by
  [`examples/merge/verify_duckdb.py`](./examples/merge/verify_duckdb.py) (randomized deltas against a
  plain-Python model, every snapshot time-travelled through DuckDB).

### A merge whose keys outgrow memory: the key map spilled

A merge holds an entry for each distinct key its write changes. Past `SHAPESHIFT_MERGE_MEMORY`
(1 GiB of keys by default), it writes them to 64 partition files by key hash. Its one scan of the
table then sends the rows a Bloom filter of the write's keys may hold to their key's partition,
and the partitions are judged one at a time. **The machine of the quality tables (Intel Xeon @
2.10 GHz, 4 cores), the lean release build, a local disk: 2,000,000 changes at random keys
(1,460,160 distinct, 973,198 of them in the table) merged into a 2,000,000-row table.** Median of
3, a fresh copy of the table each run, peak RSS by `wait4` (29 Nov 2026).

| `SHAPESHIFT_MERGE_MEMORY` | wall | peak RSS | spilled |
|---|---|---|---|
| default (1 GiB): held in memory | 3.44 s | 239 MiB | 0 |
| 256 MiB: still under it | 3.38 s | 240 MiB | 0 |
| 64 MiB | 3.32 s | **105 MiB** | 75 MB |

- **The same merge, in less than half the memory, in the same time.** The spilled run reported the
  same counts (the tests below hold the deletes themselves to the in-memory result). What it still holds is the write path's own row
  groups, the filter (10 bits a change), one partition at a time, and the positions it deletes
  (8 bytes each).
- **The spill costs a write and two reads of its own files**, sequential and on local disk; here
  that cost no measurable time.
- Checked by running every merge test, and both DuckDB model-checks
  (`examples/merge/verify_duckdb.py`, `examples/changes/verify_duckdb.py`), with
  `SHAPESHIFT_MERGE_MEMORY=0`, which spills from the first key. A unit test also holds a
  spilled change feed (deletes, repeated keys, stale versions, tombstones) to the in-memory result,
  spilled from the first key and part-way through the write.

### One large file, read by every reader

A merge reads the table's key columns a file per reader, so a table compacted into one large file
was read by one reader while the others waited. A file its manifest records at 16 MiB or more is
now read a row group per reader: its footer first, then each row group a piece of work, each
starting at its own position in the file and skipping the positions already deleted there. **The
machine of the quality tables (Intel Xeon @ 2.10 GHz, 4 cores), the lean release build, a local
disk: a 10,000,000-row table in one 63 MB data file, merged with 100,000 changes at random keys
(99,489 of them in the table).** Median of 5, a fresh copy each run (29 Nov 2026).

| readers | wall | peak RSS |
|---|---|---|
| 1 (`SHAPESHIFT_READERS=1`: the old reading of one file) | 1.046 s | 37 MiB |
| 4 (the local default), a row group each | **0.366 s** | 44 MiB |

- **2.9× on 4 cores**, for 7 MiB: each reader holds one row group's key chunks.
- The same rows replaced either way. A test holds the deletes of a file read in pieces (a row
  group each, by 3, 4 and 8 readers, in memory and spilled) to one reader's; a mutant that starts
  each piece at position 0 fails it.
- Smaller files are read whole, as before: opening every footer first would hold one per file.

### Merging into an object-store table: reads in parallel

Against a store every request waits for a round trip, whatever else is in flight, and a merge used
to make its requests one after another: every manifest, every delete file, every data file it had
to scan. It now reads each of those three groups **8 at a time**, and opens a file at the size its
manifest records instead of asking the store first. This measures both against an S3-compatible
server (moto) behind [`examples/merge/s3_proxy.py`](./examples/merge/s3_proxy.py), which adds
**20 ms to every request** — roughly the first-byte latency of a small in-region S3 GET — keeps connections
open as S3 does, and counts the requests. Same machine as above, release builds of the commit
before and the commit with the change.

Each run builds a fresh table directly against moto: 100,000 rows, then 20 merges of 5,000 rows
(4,000 updates at random keys, 1,000 new). The measured merge is a 21st of the same shape, through
the proxy. Every file holds keys from across the whole range, so the merge scans all of them.

| table | before | 1 reader, no `HEAD`s | 8 readers (default) | 16 readers | requests (before → after) |
|---|---|---|---|---|---|
| unpartitioned: 21 data files, 20 delete files, 41 manifests | 9.31 s | 8.28 s | **1.84 s** | — | 181 → 140: 41 `HEAD`s gone |
| `bucket(16, id)`: 336 data files, 320 delete files, 41 manifests | 116.5 s | — | **18.0 s** | 12.2 s | 2,131 → 1,475: 656 `HEAD`s gone |

(Unpartitioned: median of 3 runs each, alternating, all within 0.1 s. Partitioned: one run each.)

- **The waiting overlaps.** With 8 requests in flight, a merge waits on the store once per eight
  reads instead of once per read: 5× faster on the small table, 6.5× on the large one. The writes
  were still made one at a time here; the next section overlaps them too.
- **Peak RSS did not move** (46.1 MiB in every configuration): a reader holds one row group's key
  chunks, and a delta file's are small. On tables with very large row groups, eight readers hold
  eight of them; `SHAPESHIFT_READERS` lowers (or raises) the count.
- **The same rows.** Every run replaced the same 3,926 rows; the DuckDB model-check passes with 1
  reader and with 8, locally, over `file://` and over S3 through the proxy, and a crate test checks
  that 1, 2, 3, 8 and 64 readers write identical delete files.
- **Local tables gain less**, since a local read does not wait: the same 100,000-row merge into the
  1M-row table, interleaved, median of 3 — one data file 0.436 → 0.447 s (one file cannot be split
  across readers; within noise), eight `bucket(8, id)` files 0.435 → 0.349 s with 4 readers
  (+1.8 MiB RSS).

### Writing to an object-store table: one request per file, 8 in flight

A table write used to upload every file — data files, delete files — as a multipart upload (three
requests: create, the part, complete) one after another, and an expiry deleted one object per
request. Now a file that fits in a part (8 MiB) is one `PUT`; the data files, delete files,
manifests and manifest list go up **8 at a time**, with at most 16 MiB of file bytes in memory (what
one multipart upload held before: its part buffer and a copy); and an expiry hands every key to the
store's many-delete call — on S3 one `DeleteObjects` request per thousand keys. Same harness as
above (moto behind `s3_proxy.py` at 20 ms per request, the 20-merge table built fresh for each
binary), now timing each write path in turn on the same table: one more merge, an append of 5,000
new rows, a compaction, then `expire --older-than 0s`. Before = the commit with the parallel reads.

| `bucket(16, id)` table | before | after | write requests (before → after) |
|---|---|---|---|
| merge (336 files scanned) | 18.2 s | **12.7 s** | 101 → 37 |
| append (16 data files) | 3.12 s | **0.50 s** | 52 → 20 |
| compact | 60.9 s | 58.2 s | 53 → 21 |
| expire (771 files) | 58.5 s | **5.2 s** | 773 → 3 |

| unpartitioned table | before | after | write requests (before → after) |
|---|---|---|---|
| merge | 1.85 s | **1.54 s** | 11 → 7 |
| append | 0.55 s | **0.41 s** | 7 → 5 |
| compact | 3.77 s | 3.60 s | 8 → 6 |
| expire (111 files) | 12.7 s | **5.2 s** | 113 → 3 |

- **A small file is one request, not three,** and the requests overlap: the partitioned append's
  52 writes in a row became 20, 8 at a time.
- **An expiry's deletes collapse into one request** for up to a thousand files. What is left of its
  5 s is planning — reading the manifest list and manifests of every snapshot, still one after
  another here (75 reads); the next section overlaps those too.
- **Compaction is bound by reading what it rewrites**: every live data file, row group by row
  group, one file after another (1,473 reads on the partitioned table). Its uploads were never the
  cost. The compaction section below reads ahead of its writer.
- **Memory**: peak RSS was identical in every row above (45.3 MiB partitioned, 45.4 MiB
  unpartitioned) — those files are small. With large files (three 16.9 MiB data files, so
  multipart uploads), 10 runs each to `file://`: median 45.8 → 46.6 MiB, within a run-to-run spread
  of 37–60 MiB that shaping dominates.
- **A failed write leaves nothing behind**: if an upload fails, everything the write put is
  deleted again (before, only a refused commit cleaned up; a failed upload left the files already
  sent).

### Planning an expiry on an object store: reads in parallel

Planning reads every snapshot's manifest list, then every manifest they name; the expiry above
made those reads one after another, and they were 5 s of its 5.2. They now go through the merge's
reader pool: **8 at a time**, each file once, however many snapshots carry it. Same harness (moto
behind `s3_proxy.py` at 20 ms per request), each binary on a fresh copy of the table the section
above ends on — 100,000 rows, 21 merges, an append and a compaction (24 snapshots), built directly
against moto — then through the proxy, `expire --older-than 0s --dry-run` (the plan alone) and the
real `expire --older-than 0s`. Before = the commit with the parallel writes.

| table | plan (`--dry-run`) | `expire` | `expire` requests (both builds) | files deleted |
|---|---|---|---|---|
| `bucket(16, id)` (2 runs each) | 4.97, 4.99 s → **0.87, 0.86 s** | 5.11, 5.12 s → **1.02, 1.05 s** | 75 reads + 3 writes | 771 |
| unpartitioned (median of 3) | 5.08 s → **0.88 s** | 5.23 s → **1.06 s** | 75 reads + 3 writes | 111 |

- **The same requests, overlapped**: both builds made the same 74 reads to plan (75 for the real
  run), up to 8 in flight after against 1 before, and deleted the same files. A crate test requires
  an identical plan from 1, 2, 3, 8 and 64 readers, every manifest list and manifest read exactly
  once.
- **An expiry is now about a second at this latency**: its commit and bulk delete take 0.15–0.2 s,
  the rest is planning reads, 8 at a time. Peak RSS was identical (45.0 MiB partitioned, 45.1 MiB
  unpartitioned): the plan already held every manifest's entries.
- **Local tables** plan through the same pool (up to 4 readers); their expiry took 0.01 s already.

### Compacting an object-store table: reading ahead of the writer

A compaction reads every file it rewrites — footer, then each row group — and writes the live rows
in table order. It made those reads one after another, so against a store it spent its time
waiting: 1,473 requests, 55 s on the partitioned table above. Now up to 8 readers each take the next
file, across bins, and fetch its footer and row groups ahead of the one writer, which still writes
in table order; about 16 MiB of fetched bytes waits for it. And a column chunk the footer's read already holds (it
takes a file's last 64 KiB) is not fetched again, so a file smaller than that is one request — for
merges too. Same harness: moto behind `s3_proxy.py` at 20 ms per request, each binary on a fresh
copy of the 20-merge table, timing each write path in turn. Before = `main` with the parallel
expiry planning; two runs each, alternating.

| `bucket(16, id)` table | before | after | reads (before → after) |
|---|---|---|---|
| compact (336 files rewritten) | 54.5, 55.0 s | **6.8, 6.7 s** | 1,473 → 769 |
| merge (336 files scanned) | 11.8, 11.9 s | **6.4, 6.4 s** | 1,374 → 718 |
| append | 0.43, 0.43 s | 0.44, 0.42 s | 5 → 5 |
| expire | 0.96, 0.98 s | 0.97, 1.00 s | 75 → 75 |

| unpartitioned table | before | after | reads (before → after) |
|---|---|---|---|
| compact (21 files into one) | 3.29, 3.33 s | **1.24, 1.27 s** | 138 → 114 |
| merge | 1.37, 1.41 s | **1.22, 1.22 s** | 129 → 107 |

- **The waiting overlaps, and the small files cost one request.** The partitioned table's delta
  files and delete files are a few KiB each; a footer read now brings the whole file, which takes
  704 requests off the compaction and 656 off the merge. The compaction's remaining 769 reads go 8 at a time: 8×
  faster in all. The unpartitioned table compacts into one file, so the gain there is the reading
  ahead within that one bin.
- **The files written are the same.** One writer copies the rows in table order whatever the
  readers do; a crate test compacts one table with 1, 2, 3, 8 and 64 readers, into one file and
  into many bins, and requires identical files. The DuckDB model-check passes locally, over
  `file://` and over S3 through the proxy, and the concurrent-writer race over S3 (2 compactions
  and 3 expiries among 4 writers) loses no row.
- **Memory**: peak RSS did not move on these tables (45.0 MiB partitioned, 45.2 MiB
  unpartitioned) — their files are small. With a big file it does, by up to the 16 MiB read-ahead:
  a 1M-row table (one 19.3 MiB data file) after 10 merges of 20,000 rows, 11 files rewritten —
  locally 31.9 → 44.1 MiB (median of 3; 0.60 → 0.54 s, within run-to-run noise), over S3 at
  20 ms 36.1 → 42.0 MiB, 2.55 → 1.73 s for the same 87 reads.

### Compaction (`compact`): what merges cost readers, and what compacting gives back

Merge-on-read makes each merge cheap and each read dearer. This measures both halves on the
machine above (4 vCPU Intel Xeon @ 2.10 GHz, glibc release build). The table starts as the same
1,000,000-row, one-file table and takes **30 daily merges** of 20,000 rows each: 15,000 updates at
random existing keys and 5,000 new keys. The read is DuckDB 2.0's
`select count(*), sum(amount) from iceberg_scan('t')`, median of 5.

| table state | live rows | live data files | live delete files | manifests | DuckDB scan |
|---|---|---|---|---|---|
| base | 1,000,000 | 1 | 0 | 1 | 7 ms |
| after 10 merges | 1,050,000 | 11 | 10 | 21 | 30 ms |
| after 20 merges | 1,100,000 | 21 | 20 | 41 | 41 ms |
| after 30 merges | 1,150,000 | 31 | 30 | 61 | 71 ms |
| **after `compact`** | 1,150,000 | **1** | **0** | **2** | **9 ms** |

- **A merged table's read cost grows with its merge count, not its size.** 15% more rows made the
  scan ten times slower: each merge adds a data file, a delete file every reader must load and
  apply, and two manifests.
- **One compaction takes it back to where it started.** It rewrote all 31 data files
  (13.9 MiB, 450,000 deleted positions applied) into one 9.7 MiB file in **0.72 s** (median of
  3) at a **peak RSS of 23 MiB**: memory is an input row group, an output row group, and the list
  of deleted positions, never the table. The two manifests left are the new data manifest and
  the record of the removed delete files, which the next write drops.
- **It pays the writers back too.** The same 20,000-row merge took 0.28 s against the 30-merge
  table, which it has to read all 31 files' keys and 30 delete files for, and 0.15 s against the
  compacted one.
- (Peak RSS is measured from a small parent process. A child forked from a process that already
  holds DuckDB reports the parent's pages as its own until `exec`, which once showed this
  compaction as 139 MiB.)
- Correctness is checked by the same model-check, which compacts after every second merge
  (§ above): same rows, no live delete file, time travel to every snapshot.

### Expiry (`expire`): what history costs on disk

Same machine, same workload, but the table is built in place (a fresh 1M-row shape, then the 30
merges) so every file it names lives under it. Sizes are every file under the table directory.

| step | on disk | files | what changed |
|---|---|---|---|
| fresh table, 1M rows | 8.3 MiB | 5 | one data file |
| after 30 merges | 17.4 MiB | 185 | 30 data files, 30 delete files, 60 manifests, 30 manifest lists, 30 more metadata files |
| after `compact` | 27.1 MiB | 190 | the rewritten 9.7 MiB file is *added*; every earlier snapshot still reads its own files |
| **after `expire --older-than 0s`** | **10.3 MiB** | **38** | 31 snapshots expired; 31 data files, 30 delete files, 61 manifests and 31 manifest lists deleted (16.6 MiB) |

- **Compaction alone costs storage; compaction then expiry returns it.** What is left is the one
  9.7 MiB data file the table's 1,150,000 rows live in, its manifest and manifest list, and the
  33 `metadata.json` files the commits wrote (about 0.6 MiB here), which expiry keeps.
- **Expiry is a metadata walk.** 0.01 s and 12.5 MiB peak: it reads every snapshot's manifest list
  and every manifest once, opens no data file, and deletes one file per call.
- DuckDB read the expired table back: 1,150,000 rows, every id distinct.
- **A merge-only history frees little.** Merges carry their manifests forward and the newest
  snapshot still reads every data and delete file, so expiring merge snapshots deletes only
  their manifest lists; the rows the deletes hide are freed only after a `compact`.
- The model-check expires after every compaction (keeping the newest 1-3 snapshots), time-travels
  every snapshot before it goes and every one left after, on local, `file://` and S3 (moto).
  A build that deletes files a retained snapshot still reads fails it with a missing manifest.

### Following a Kafka topic: lag under a burst

A table follows a topic the way a scheduler runs it: `shape --from kafka://…` every 5 s, while
[`examples/kafka/soak.py`](./examples/kafka/soak.py) produces 200 records a second for 300 s,
and 2,000 a second from 60 s to 180 s (shapeshift-kafka's `steady` example: 3 partitions,
JSON records of about 60 bytes, uncompressed). Each run's `sync` report gives the lag. The
machine above (4 vCPU Intel Xeon @ 2.10 GHz, local disk), the glibc release build with the
`kafka` feature, rustc 1.97.0; one Apache Kafka 3.9.2 broker (KRaft) on the same machine.

| runs | produced, and in the table | lag before the burst | lag at its peak | lag back where it was | one run, steady / in the burst |
|---|---|---|---|---|---|
| bounded: `--max-records 5000`, so 1,000 records a second at most | 276,000; 276,000, each once | ≤ 21 records, 0.0 s | **118,556 records, 122 s** | **146 s** after the burst ended | 1,000 records in 0.019 s / 5,000 in 0.14 s |
| unbounded | 276,000; 276,000, each once | ≤ 20 records, 0.0 s | 207 records, 0.1 s | at the next run | 1,000 records in 0.022 s / 10,000 in 0.062 s |

- **A bound is a capacity, and the lag says when the load passes it.** At 1,000 records a
  second, the burst's 2,000 built a backlog of 1,000 a second for 120 s, and the 800 a second
  left after it drained that in 146 s, as the arithmetic says (150 s). The lag in seconds went
  on rising after the backlog peaked: runs read oldest first, so the burst's last records
  waited longest.
- **Unbounded, a run takes what it finds, and the lag is about one run's length.** At the
  burst's height a run took 10,000 records in 0.062 s: about 150,000 records a second of run
  time, with the process start, the topic's head and the commit in it. The bounded runs, at
  5,000 records each, applied about 40,000 a second of their run time.
- **Nothing lost or doubled:** in both, the table held each record produced once
  (`shapeshift inspect`'s count, and the runs' new records added up).
- **The newest record's age** stayed under 0.11 s while the producer ran, and grew by the
  second once it stopped. That is what tells a stopped capture from a quiet source: with
  nothing waiting, the lag reads 0 either way.
- **Not measured here:** an object store or a catalog (each run is one commit there too), a
  change feed merged by key (`changes:`), a broker across a network, and hours of load.

```bash
cargo build --release -p shapeshift-cli --features kafka
cargo build --release -p shapeshift-kafka --features write --example steady
python3 examples/kafka/soak.py --bin target/release/shapeshift \
    --steady target/release/examples/steady --brokers 127.0.0.1:9092 \
    --rate 200 --seconds 300 --burst-at 60 --burst-for 120 --every 5 --max-records 5000
```

### Refereeing a copied topic (`transition check`): two clusters

How fast `shapeshift transition check` compares a topic with its copy on another cluster, as in
a move from one Kafka cluster to another. Two Apache Kafka 3.9.2 brokers (KRaft), one for each
side. shapeshift-kafka's `load` example writes the same records to both: 3 partitions, 200-byte
JSON values, one millisecond apart. So the copy is exact and keeps its offsets. Each
configuration runs once, with every journal entry synced, through
[`shapeshift-transition/examples/broker_rate.py`](./shapeshift-transition/examples/broker_rate.py),
which takes the peak memory from the operating system.

The machine: 16 threads of an AMD Ryzen 9 8945HS, 39 GiB, a local disk, Podman on
Windows (WSL 2). The release build with the `transition` feature, rustc 1.100.0. Both brokers
and the referee share the machine, so the times are all of them. Every run was `proven`.

| Records | Compression | Run | Ranges | Time | Records a second | Peak memory | Journal |
|---|---|---|---|---|---|---|---|
| 1,000,000 | none | a sample of 300,000 | 302 | 1.6 s | 187,000 | 12 to 14 MiB | 136 KiB |
| 1,000,000 | none | all, `range: 1000` | 1,002 | 5.3 s | 189,000 | 15 to 17 MiB | 447 KiB |
| 1,000,000 | none | all, `range: 10000` | 102 | 3.4 to 3.6 s | 280,000 to 291,000 | 17 MiB | 47 KiB |
| 1,000,000 | snappy | a sample of 300,000 | 302 | 1.3 s | 228,000 to 233,000 | 28 MiB | 136 KiB |
| 1,000,000 | snappy | all, `range: 1000` | 1,002 | 4.0 to 4.2 s | 241,000 to 249,000 | 28 MiB | 447 KiB |
| 1,000,000 | snappy | all, `range: 10000` | 102 | 2.3 to 2.4 s | 422,000 to 437,000 | 31 MiB | 47 KiB |
| 10,000,000 | snappy | all, `range: 1000` | 10,002 | 40.7 s | 246,000 | 64 MiB | 4.4 MiB |
| 10,000,000 | snappy | all, `range: 10000` | 1,002 | 22.2 s | 450,000 | 31 MiB | 452 KiB |
| — | — | a finished journal, asked again | — | 0.004 to 0.012 s | — | 12 MiB | — |

The 1,000,000-record rows ran twice each, and ranges show both runs.

- **Two clusters cost about what one does.** The same runs with the topic and its copy on one
  broker, in the same session, were within 7% of these: on one machine, a second cluster is
  a second client and its own fetches.
- **Snappy reads faster than plain:** fewer bytes cross for the same records.
- **A full read of a large topic wants a larger `range`.** At 10,000,000 records, `range: 10000`
  read twice as fast as `range: 1000` and held a flat 31 MiB, where `range: 1000` held 64 MiB.
  A run keeps each range's entry until its verdict, so memory grows with the ranges read, not
  with the records.
- **A sample's time hardly moves with the topic:** 300,000 records took 1.3 s from a topic of
  1,000,000 and 1.35 s from one of 10,000,000.
- **Not measured here:** brokers across a network (each range is at least two round trips),
  TLS, hundreds of partitions, larger records, and a copy that does not keep its offsets.

```bash
cargo build --release -p shapeshift-cli --features transition
cargo build --release -p shapeshift-kafka --features write --example load
python3 shapeshift-transition/examples/broker_rate.py --bin target/release/shapeshift \
    --load target/release/examples/load --brokers old-0:9092 --new-brokers new-0:9092 \
    --records 1000000 --compression snappy
```

### Copying a topic as it is (`source.kafka.format: raw`)

What a copy of a topic costs (SPEC §2.9), against landing the same topic the usual way, each
value a row. [`examples/kafka/copy_rate.py`](./examples/kafka/copy_rate.py) produces 1,000,000
records with shapeshift-kafka's `load` example: 3 partitions, keys `k<n>`, 200-byte JSON
values, uncompressed. It then copies them in runs of at most 100,000, one after another, until
a run finds nothing new. Two kinds of value: padded with `x` (compresses to almost nothing),
and padded with letters and digits that hardly compress (`LOAD_PAD=random`).
[`examples/kafka/soak.py`](./examples/kafka/soak.py) `--raw` measures the lag. Same machine as
above (16 threads of an AMD Ryzen 9 8945HS, Podman on Windows), the release build with the
`kafka` feature, rustc 1.100.0, one Apache Kafka 3.9.2 broker (KRaft) on the same machine. Each
row ran four times (the JSON rows five), in sessions of the same day, and gives the range. The peak is the
largest any one copy run reached, each run measured on its own. The machine is a laptop shared
with other work, and its rates moved between sessions by up to three times (most for the raw
copy of values that hardly compress), so the lower end is the one to plan by.

| Values | Landed as | Runs | Time | Records a second | Records' bytes a second | Peak memory | On disk |
|---|---|---|---|---|---|---|---|
| padded with `x` | `raw` | 11 | 8.2 to 10.2 s | 98,000 to 121,000 | 19.4 to 23.9 MiB | 61 to 65 MiB | 33 MB, 0.16 of the records' bytes |
| padded with `x` | `json` | 11 | 4.1 to 5.8 s | 171,000 to 242,000 | 33.8 to 47.8 MiB | 33 to 34 MiB | 6 MB |
| hardly compressible | `raw` | 11 | 8.8 to 26.0 s | 38,000 to 114,000 | 7.6 to 22.5 MiB | 60 to 64 MiB | 208 MB: **0.96 of the topic's 218 MB log** |
| hardly compressible | `json` | 11 | 4.6 to 6.3 s | 160,000 to 217,000 | 31.5 to 42.7 MiB | 45 to 46 MiB | 189 MB |

- **A copy keeps up with a busy topic.** Under a steady 10,000 records a second
  (`soak.py --raw --rate 10000 --burst-for 0 --every 5 --max-records 100000`), for 120 s twice
  and 90 s twice, a run took a median of 0.36 to 0.43 s for its 41,000 to 50,000 records. The
  copy was `level` after every run, the lag peaked at 4,109 to 5,285 records (0.4 to 0.5 s),
  and the copy held as many rows as were produced (1,200,000 twice, 900,000 twice); in the
  900,000-record soaks, no identity twice and every partition the topic's (what that shows,
  below).
- **A raw record costs one and a half to nearly six times a JSON one:** its key and value
  cross as base64 and are decoded back to bytes, and its headers are a JSON column; the more
  of the value there is to carry as bytes, the more it costs. At 38,000 to 121,000 records a
  second it still has four to twelve times the 10,000 a second asked of it, so the copy goes
  through the shaper as it is: building the batch straight from the records is not needed for
  this.
- **On disk, a copy is about the topic.** Values that hardly compress land at 0.96 of the
  topic's log segments: Parquet's columns and Snappy against Kafka's uncompressed batches with
  their per-record headers. Values that compress land smaller, as Parquet finds the repeats.
- **What each run's check shows,** in the last two sessions' copies and in the 90 s soaks:
  - the table held as many rows as were produced, and the runs' new records added up to that;
  - `shapeshift check` found no identity twice (`unique` on a raw copy's `partition` and
    `offset`, on a JSON row's `id`);
  - in the last session it also found every identity within bounds (`range`): a JSON row's `id`
    below the count; in the raw copies, the partition among the topic's and the offset within
    the largest partition's; in the raw soak, the partition only (its producer does not say
    how many records each partition got, so there is no offset bound to give). The JSON copies
    were checked again with every `id` present (`not_null`). A raw copy's `partition` and
    `offset` are required columns, never null.

  For JSON rows that proves every record landed once: N present, distinct ids below N are the N
  produced. For a raw copy it is a bound, not a proof that every record landed: no identity
  twice, and none out of the bounds checked; with partitions of unequal counts (or, in the
  soak, no offset bound at all) the bounds admit identities no record has. Equal totals
  alone would not show even that, as a lost record and a doubled one cancel out. `unique` keeps
  at most 1,000,000 keys, and the scripts refuse a check it cut short, so a run checked this way
  holds at most 1,000,000 records: hence the 90 s soaks. The first two sessions, and the 120 s
  soaks, checked the totals only.
- **Not measured here:** a producer's compressed batches (the copy reads them decompressed),
  larger records, many partitions, an object store, and a broker across a network.

```bash
cargo build --release -p shapeshift-cli --features kafka
cargo build --release -p shapeshift-kafka --features write --example load --example steady
LOAD_PAD=random python3 examples/kafka/copy_rate.py --bin target/release/shapeshift \
    --load target/release/examples/load --brokers 127.0.0.1:9092 \
    --records 1000000 --value-bytes 200 --max-records 100000 --format raw
python3 examples/kafka/soak.py --bin target/release/shapeshift \
    --steady target/release/examples/steady --brokers 127.0.0.1:9092 \
    --rate 10000 --seconds 90 --burst-for 0 --every 5 --max-records 100000 --raw
```

### Memory and CPU over a session: shape, push ingest, sync

What one session asks of the machine, process by process. This is the baseline that later runs
change one parameter at a time against: partitions, topics, Kafka nodes, chunk sizes, record
counts. [`examples/bench/session/`](./examples/bench/session/) runs it: one Postgres 16, one
Apache Kafka 3.9.2 node (KRaft) and the feed topic with one partition, all on the same machine.
CPU time and wall time are each process's whole life, from the kernel's accounting (`times`
in a shell that only waits for it); mean CPU is the one over the other, and 100% is one core.
Memory is sampled every 200 ms from `/proc`. Peak is the kernel's `VmHWM`, so a spike between
two samples still counts; the mean RSS is over the samples. The peak CPU (~) is the highest
rate between two samples, an estimate.

The machine: 16 threads of an AMD Ryzen 9 8945HS, 39 GiB, a local disk, Podman on Windows
(WSL 2). The glibc release build with `serve`, `postgres` and `kafka` (the workshop's lab image),
0.7.0-dev. One run, checked as it ends: every posted record in the table, and the table's rows
and changed rows as many as were seeded and fed. Earlier runs of `shape` held the same memory
to within 1 MiB.

| Scenario | Peak memory | Mean memory | CPU mean / peak (~) | CPU time | Wall |
|---|---|---|---|---|---|
| `shape`, 1,000,000 records, appended | 21 MiB | 17 MiB | 132% / 144% | 1.09 s | 0.82 s |
| `shape --merge-on id`, 1,000,000 new keys | 156 MiB | 74 MiB | 150% / 197% | 1.95 s | 1.30 s |
| `shape --merge-on id`, the same 1,000,000 keys updated | 173 MiB | 97 MiB | 138% / 197% | 2.34 s | 1.70 s |
| `serve --ingest-addr`: 100 posts of 5,000 records (500,000), flushed at 4 MiB or 5 s | 44 MiB | 39 MiB | 37% / 106% | 1.68 s | 4.58 s (posted in 3.1 s, all in the table at 4.5 s) |
| `sync`, the first step (the first seed chunk of 30,000, before any change) | 85 MiB | 48 MiB | 85% | 0.27 s | 0.32 s |
| `sync`, the whole session: a 500,000-row table seeded in chunks of 30,000, with 50,000 changes fed after the first step, 17 steps to level | 85 to 92 MiB (each step) | 52 MiB | 87% / 97% | 4.78 s | 5.50 s in the steps; 8.9 s elapsed |

- **An append holds about 20 MiB whatever its size.** A merge holds its key map and the matched
  rows. That is the 156 to 173 MiB here, for a million keys; [the merge above](#upsert---merge-on-what-a-merge-costs-over-an-append)
  and [the spilled key map](#a-merge-whose-keys-outgrow-memory-the-key-map-spilled) give the cost
  as keys grow.
- **The ingest listener stays flat at about 44 MiB** while it takes 500,000 records in 3.2 s.
  Batches are spooled to disk and committed in the background, and the last was in the table
  1.4 s after the last post. Three posts met a full spool (HTTP 503) and were sent again with the
  same `Idempotency-Key`. All 500,000 records landed, each once. The run stops at the last
  commit, so its mean CPU includes the start and the wait for the last batch.
- **A sync session is mostly its steps' work:** 4.78 s of CPU in 5.50 s over 17 processes,
  about 0.3 s each, start and exit included. The session took 8.9 s by the clock: the rest is
  the harness making and producing the 50,000 changes, and starting each step. Sampled every 200 ms, the same steps had read as
  3.5 s; a short process does much of its work before the first sample or after the last.
- **A sync step's memory follows its chunk, not the table.** Each step reads one chunk of the
  seed and the changes that came in meanwhile, merges them, and exits. Every step held 85 to
  92 MiB. With `chunk: 50000`, each step held 131 to 137 MiB, but that session stopped at its
  eleventh step on an open bug: a seed whose last chunk is full (500,000 rows in chunks of
  50,000) is refused as a plain merge into a table ordered by `cdc_lsn`.
- **Three Kafka nodes and three partitions changed nothing at this size.** The same sync, with
  the feed over three partitions on three nodes (replication 3, changes keyed by id): 17 steps
  to level, every row and change in the table, 86 MiB at most, 4.63 s of CPU in 5.49 s. Fifty
  thousand changes are a small feed; this is the first point of that axis, not its answer.
- **Short steps are coarsely sampled.** At 200 ms, a step of 0.3 s has one or two samples, so
  its mean memory and peak CPU are rough. Its peak memory (`VmHWM`) and its CPU and wall time
  are not: the kernel keeps them over the whole process.
- **Not measured here:** more partitions or topics in the feed, more Kafka nodes, a broker
  across a network, an object store or a catalog as the target, and the seed and changes of
  several tables at once. Partitions and nodes are parameters the harness already takes, and
  the next rows to add.

```bash
examples/bench/session/run.sh                          # this baseline
BROKERS=3 PARTITIONS=6 examples/bench/session/run.sh    # one parameter at a time from here
```

#### Latency: how long a record takes to be readable

The same session's third dimension. A record's latency runs from its own start to the commit of
the first snapshot that holds it, so it is the time until a reader can see it.
[`latency.py`](./examples/bench/session/latency.py) reads the table as of each snapshot, oldest
first, and takes the commit time where each key first shows. The start is:

- **write (`shape`):** when the run began. All of a run's records become readable at its one
  commit.
- **push ingest:** when the record's post was first sent. A post sent again after a 503 counts
  the wait.
- **sync:** when the change was made in Postgres (`clock_timestamp()` in the update).

All clocks are the same machine's. One run of the baseline, the machine and build above, and
every record and change accounted for (none missing):

| Scenario | Records | Commits | p50 | p90 | p99 | Max |
|---|---|---|---|---|---|---|
| `shape`, 1,000,000 appended | 1,000,000 | 1 | 0.81 s | | | |
| `shape --merge-on id`, 1,000,000 new keys | 1,000,000 | 1 | 1.09 s | | | |
| `shape --merge-on id`, 1,000,000 keys updated | 1,000,000 | 1 | 1.51 s | | | |
| push ingest: 100 posts of 5,000, sent as fast as taken, flushed at 4 MiB or 5 s | 500,000 | 4 | 0.82 s | 1.25 s | 1.78 s | 1.80 s |
| push ingest: the same, a post every 200 ms (`POST_EVERY_MS=200`) | 500,000 | 11 | 1.22 s | 2.11 s | 5.81 s | 6.03 s |
| sync, changes made during the seed (50,000 at once after the first step; steps back to back) | 50,000 | 17 | 1.45 s | 1.61 s | 1.65 s | 1.65 s |
| sync, following once level: 200 changes a second for 30 s, a step every 5 s | 5,880 | 8 steps | 2.57 s | 4.57 s | 5.03 s | 5.04 s |
| sync, following: the same, a step every 1 s (`SYNC_EVERY=1`) | 5,880 | 31 steps | 0.54 s | 0.94 s | 1.03 s | 1.03 s |

- **A batch write's latency is its run.** `shape` makes every record readable at once, when it
  commits, so its latency is its wall time.
- **Push ingest seals on size or on time.** Posted as fast as they were taken, 4 MiB filled
  quickly: four commits, and no record waited more than 1.8 s. Spaced 200 ms apart, the batches
  were smaller and more numerous (11 commits). The tail is the last batch: nothing came after it
  to fill it, so it waited the full `flush_seconds` (5 s). `FLUSH_SECONDS` sets that tail.
- **Following, latency is the schedule.** A change waits for the next step, then for that
  step's run. With a step every 5 s, the median change waited about half the interval and the
  slowest the whole of it. With a step every 1 s, every change was readable within 1.03 s. A step
  that finds the table level and a little behind takes 0.03 to 0.2 s and about 13 MiB. It merges
  only the changes it reads, not the table.
- **A step reads up to the head it saw when it started.** A change that arrives during a step
  waits for the next one. That is why the first following step can find nothing new.

```bash
SCENARIOS=ingest POST_EVERY_MS=200 FLUSH_SECONDS=2 examples/bench/session/run.sh
SCENARIOS=sync SYNC_EVERY=1 CHANGE_RATE=2000 examples/bench/session/run.sh
```

---

## 8. Reproduce

```bash
cd shapeshift

# build the single binary
cargo build --release           # binary at target/release/shapeshift

# shape the sample both ways
./target/release/shapeshift shape -i examples/events.jsonl -o ./out/events.parquet --to parquet
./target/release/shapeshift shape -i examples/events.jsonl -o ./out/events_ice   --to iceberg

# shapeshift's own read-back
./target/release/shapeshift inspect ./out/events.parquet
./target/release/shapeshift inspect ./out/events_ice

# the bad line, preserved
cat ./out/events.parquet.rejects.jsonl

# the external-engine gate (DuckDB 1.5.4) — expect rows=4, total=115.49 from BOTH
duckdb -c "SELECT count(*), round(sum(amount),2) FROM read_parquet('./out/events.parquet');"
duckdb -c "INSTALL iceberg; LOAD iceberg;
           SELECT count(*), round(sum(amount),2) FROM iceberg_scan('./out/events_ice');"
```

The correctness suite that backs this — 91 tests (88 `#[test]` + 3 doctests), `cargo clippy
--workspace --all-targets -- -D warnings` clean, `cargo fmt --check` clean — runs with `cargo test
--workspace`.

---

*shapeshift v0.1 — © 2026 Nicholas Lu Chee Seng and the shapeshift contributors. Apache-2.0.
Repository: https://github.com/lucheeseng827/shapeshift*
