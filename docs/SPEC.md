# shapeshift — Dataset Transform Spec (reference)

The **dataset transform spec** is shapeshift's product boundary. It is one small YAML (or JSON)
document that describes how a stream of JSON records becomes exactly one columnar table: which
fields to select, what logical type each becomes, which named transform to apply on the way, and
where and how to write the result. You write it **once per source shape**; the engine then shapes
**unbounded rows for free** on your own hardware. There is no per-row rent because there is no
per-row decision left once the spec exists.

This document is the complete contract: every field with its type, default, and meaning; the full
logical→Arrow→Iceberg type table; the coercion rules; every transform with an input→output example;
path-selection syntax; the two schema modes; the lenient/strict reject policy; and the validation
errors. It is the OSS engine (Apache-2.0) — everything here runs in the single self-hostable
`shapeshift` binary with no row cap and no telemetry.

For the *why* behind these rules see [DESIGN.md](./DESIGN.md); for the internals (the
transactional per-row append, the field-id chain, the hand-rolled Avro encoder) see
[ARCHITECTURE.md](../ARCHITECTURE.md); for install and first run see the [README](../README.md).

---

## 1. Format and loading

- A spec is **YAML or JSON**. The loader auto-detects: a document whose first non-whitespace byte
  is `{` is parsed as JSON, otherwise as YAML. YAML is the canonical on-disk form.
- The spec is **validated on load** (§9). Structural errors (an empty `dataset`, strict mode with
  no columns, duplicate column names, or — when columns are declared — a `partition_by` naming an
  undeclared column) are reported before any input is read.
- `shapeshift infer …` emits a ready-to-edit YAML spec inferred from a sample; `shapeshift shape
  -s spec.yaml …` consumes one. `shape` with no `-s` infers a spec on the fly (then `-i/--input`
  and `-o/--output` are required).

### Top-level skeleton

```yaml
dataset: <name>                    # required, non-empty
where: <predicate>                 # optional; which source records the run takes (§6a)
changes:                           # optional; the records are a feed of changes (§5b)
  preset: debezium-postgres | debezium-mysql | flink-cdc   # optional; fills in the rest
  op: <path>                       # the field that says what happened
  insert: [<value>, ...]           # op values per kind (strings, numbers or booleans)
  update: [<value>, ...]
  delete: [<value>, ...]
  skip: [<value>, ...]             # optional; counted, otherwise ignored
  row: <path>                      # optional; where the row is (default: the record)
  key_from: <path>                 # optional; where a delete's key is (default: row)
  order_by: [<col>, ...]           # optional; output columns that version a change
  tombstone_retention: <duration>  # optional, with order_by; default 7d
source:                            # optional; defaults shown
  format: jsonl | json-array | csv | tsv | xml | avro | parquet   # default jsonl
  path: <input path>               # optional; CLI --input overrides
  csv:                             # csv/tsv only; every key optional (defaults shown)
    header: true                   # the first row names the columns
    columns: [<name>, ...]         # name them yourself (then a header row is skipped)
    delimiter: ","                 # "\t" for tsv
    quote: '"'
    null_values: [""]              # fields read as null
    types: auto | strings          # default auto
  xml:                             # xml only; required for xml
    record: /Orders/Order          # the element that is one record
output:                            # required
  format: parquet | iceberg        # required
  path: <output path>              # required, unless `catalog` names the table
  compression: snappy | zstd | uncompressed   # default snappy
  partition_by: [<col> | <transform(col)>, ...]  # default [] (Iceberg; identity or bucket|truncate|year|month|day|hour)
  merge_on: [<col>, ...]           # default [] (Iceberg; upsert on these key columns)
  overwrite: partitions            # optional (Iceberg; replace the partitions a run writes to)
  apply: upsert | changelog        # with `changes:`; default upsert (§5b)
  catalog:                         # optional (Iceberg; commit through a REST catalog, no path)
    uri: <http(s)://host:port>
    table: <namespace>.<name>
    warehouse: <name>              # optional; credentials come from the environment (§5a)
schema: infer | strict             # default infer
columns:                           # default [] (all inferred)
  - name: <col>
    from: <path>                   # default = name
    type: <logical type>           # required
    transform: <named transform>   # optional
    default: <value>               # optional; fills a missing or null value
    required: <bool>               # default false
options:
  flatten: <bool>                  # default true
  row_group_rows: <int>            # default 50000
  infer_sample: <int>              # default 1000 (0 = whole input)
quality:                           # optional; what every row written must be (§7a)
  - rule: not_null | unique | range | accepted_values | matches | max_lateness
    column: <col>                  # every rule but unique (which takes columns: [...])
    policy: warn | quarantine | error   # default warn
```

---

## 2. Field reference

### 2.1 `DatasetSpec` (top level)

| Field | Type | Default | Meaning |
|---|---|---|---|
| `dataset` | string | — (required) | Logical table name. Must not be empty/whitespace. Used as the Parquet file stem when `output.path` is a directory, and as the Iceberg table name. |
| `where` | string | *(none)* | Which source records the run takes: a subset of SQL's `WHERE` over source paths (§6a). A record it does not keep is counted as filtered, not rejected. `--where` overrides it. |
| `changes` | `ChangesSpec` | *(none)* | The records are a feed of inserts, updates and deletes, applied to the table (§5b). |
| `source` | `SourceSpec` | `{format: jsonl}` | How to read the input (§2.2). |
| `output` | `OutputSpec` | — (required) | How and where to write the output (§2.3). |
| `schema` | `infer` \| `strict` | `infer` | Schema strictness (§7). `infer` lets undeclared columns ride along; `strict` writes only declared columns. |
| `columns` | list of `ColumnSpec` | `[]` | Explicit column declarations (§2.4). In `infer` mode they refine/augment the inferred schema; in `strict` mode they **are** the schema. |
| `options` | `Options` | defaults | Dataset-wide shaping options (§2.5). |
| `quality` | list of rules | `[]` | What every row a run writes must be, each rule with what a broken one does (§7a). |
| `drift` | `{policy, rescue_column, max_examples}` | `{policy: warn}` | What a run does when the source's shape outgrows the schema: `policy` is `ignore`, `warn`, `rescue` (keep what the schema drops in a `json` column named `rescue_column`, default `_rescued`), `quarantine` (reject drifted rows into the sidecar) or `error` (fail at the first drift); `max_examples` (default 3) is how many example values the report keeps per field. `--on-drift` and `--rescue-column` override it. A field the spec reads (a `from` path, `where`, `$`) is never drift. |

### 2.2 `SourceSpec`

| Field | Type | Default | Meaning |
|---|---|---|---|
| `format` | `jsonl` \| `json-array` \| `csv` \| `tsv` \| `xml` \| `avro` \| `parquet` | `jsonl` | `jsonl` = one JSON object per line (streaming, bounded RAM, blank lines skipped, a bad line is counted and its raw text preserved). `json-array` = a single top-level JSON array, **streamed element-at-a-time** (bounded RAM; an invalid/oversized element is counted and its raw bytes preserved, with the 1-based element index reported as the reject's `line`; structural problems — not an array, truncated array, trailing comma/garbage — are reported once). |
| `csv` | `CsvOptions` | *(defaults)* | CSV and TSV only (§2.2.1). |
| `xml` | `XmlOptions` | *(none)* | XML only, and required for it (§2.2.2). |
| `http` | `HttpSourceSpec` | *(none)* | Pull the records from a REST endpoint instead of a file (§2.6). Not with `path`, and its body format is `http.format`, not `format`. |
| `mysql` | `MysqlSourceSpec` | *(none)* | Pull the rows from a MySQL query or table instead of a file (§2.7). Not with `path` or `http`, and no file format applies. |
| `postgres` | `PostgresSourceSpec` | *(none)* | The same from a Postgres query or table (§2.8). |
| `kafka` | `KafkaSourceSpec` | *(none)* | Drain a Kafka topic instead of reading a file (§2.9). Not with `path`, `http`, a database or `log`, and no file format applies. |
| `log` | `LogSourceSpec` | *(none)* | Read a log of sealed segments (a console connector's) from the table's position (§2.10). Not with any other source, and no file format applies. |
| `path` | string | *(none)* | Optional input path. The CLI `-i/--input` flag overrides it. Use `-` for standard input, so a shape composes in a pipeline (`producer \| shapeshift shape -i - -o out.parquet`); the source is read once, so a pipe shapes exactly what a file would. |

The other formats: `csv` and `tsv` (one record per row, §2.2.1) and `xml` (one record per
element at a path, §2.2.2). All three stream with bounded RAM, as the JSON formats do: one record at a time, and one
record may be no larger than a JSON one (256 MiB) — a CSV quote that never closes, or an XML record
path that matches the whole document, fails the run there instead of filling memory. A CSV or TSV
row that does not parse is counted and sidecarred with its line and its text (re-quoted, so it
reads back as the same fields), as a bad JSON line is. An XML document that does not parse fails
the run instead (§2.2.2). `shapeshift convert`
prints the records any of them produce as JSON Lines, to see exactly what a spec will be applied to.

The binary formats, read from a file a record at a time, each record the JSON value a column's
`from` selects into (§2.2.3):
- `avro`: an Avro Object Container File, one record per datum, read with the schema it carries
  (`null`, `deflate`, `snappy` and `zstandard` blocks). A single Avro datum, as a Kafka message
  carries one, has no schema to read it with and is refused as a file: a topic's are read with
  the schema a registry gives for their id (`source.kafka.format: avro`, §2.9), to the same
  values and within the same limits. A block may inflate to 256 MiB, and
  hold at most 1,048,576 datums when they take no bytes (records of nulls): the same records in
  smaller blocks read. The header may hold 10,000 metadata entries and 256 MiB. Strings and map
  keys must be UTF-8, and a logical type on a storage type other than its own is ignored, as
  Avro says (`date` on a `long` is the number). A value its type cannot hold is refused, as no
  writer that keeps to the format writes one: an `int` (a `date`, a `time-millis`) past 32
  bits, and a `boolean` byte other than 0 or 1.
  A datum may decode to 4,194,304 values and 512 MiB of text, counting the field names and enum
  symbols it repeats. A file past these limits is refused, so it can't ask for gigabytes from a
  few bytes.
- `parquet`: a Parquet file, one record per row, read through its footer, so it is a file, not
  standard input. Snappy and uncompressed files read in every build; zstd in a build with
  `--features zstd`.

A Parquet or Avro file named with a text format (`jsonl` by default) is refused by its magic bytes,
with the `--format` that reads it.

#### 2.2.1 `CsvOptions` (`csv`, `tsv`)

A row becomes an object keyed by the column names. Quoting is RFC 4180's: a quoted field may hold
the delimiter, a doubled quote, or a line break. A UTF-8 byte-order mark is skipped.

| Field | Type | Default | Meaning |
|---|---|---|---|
| `header` | bool | `true` | The first row names the columns. A header with an empty or repeated name is refused, naming it. |
| `columns` | list of strings | *(none)* | The column names, in order. With `header: true` the header row is then skipped. With `header: false` and no `columns`, the names are `column_1`, `column_2`, …. |
| `delimiter` | one ASCII character | `,` (csv), tab (tsv) | The field separator. |
| `quote` | one ASCII character | `"` | The quote character. Must differ from the delimiter. |
| `null_values` | list of strings | `[""]` | Fields read as null. By default an empty field is null; `[]` keeps it an empty string. |
| `types` | `auto` \| `strings` | `auto` | `auto`: a field that is plainly `true`, `false`, an integer that fits int64, or a decimal arrives as a JSON boolean or number, so inference sees types. "Plainly" means no `+`, no spaces, no exponent and no leading zero, so `02139` and `1e5` stay strings. A decimal becomes a float64, as a JSON number does, so one with more than about 15 significant digits is rounded, and `12.50` becomes `12.5`. `strings`: every field is a string, for the spec's column types to coerce (§4); use it where decimals must stay exact. |

A row with more or fewer fields than there are columns is rejected with its line, and the rows after
it are read as usual.

#### 2.2.2 `XmlOptions` (`xml`)

| Field | Type | Default | Meaning |
|---|---|---|---|
| `record` | string | *(required)* | The element that is one record, as a path of element names. `/Orders/Order` is anchored at the root; `Order` or `Orders/Order` match at any depth. A prefix in a step is dropped, as in the document (`/soap:Envelope/soap:Body` is `/Envelope/Body`). |

An element becomes JSON this way, so `from` paths (§6) reach into it as into any JSON record:

- its attributes are fields named `@name`;
- its child elements are fields by name, and a name that repeats becomes an array in document order;
- its text is the value itself when it has nothing else, or the field `#text` beside attributes and
  children; text is trimmed of the whitespace around it, and line breaks are normalised to `\n`;
- an empty element is null, or an object of its attributes;
- every value is a string (`"9.50"`): declare a column's type to coerce it, or let inference see
  strings.

Namespace prefixes are dropped (`soap:Body` is `Body`) and `xmlns` declarations are not
attributes, so a SOAP response's items are `record: /Envelope/Body/<Response>/<Item>`. Two
attributes that differ only by prefix (`a:id`, `b:id`) are both `@id`, and the last one wins.

**Safe by construction.** A document that declares a document type (`<!DOCTYPE …>`) is refused, so
no external entity is ever read and no entity expands. Only XML's five predefined entities and
character references are resolved; any other is an error. A record nested deeper than 256 elements
is refused (a repeated child adds an array level, so the JSON stays within the 512 levels a JSON
record may have). A document that is not well formed, or uses a refused entity, fails the run,
naming the record and the byte where it broke: nothing after that point can be read, so it is not
treated as one bad record, not even by `convert --skip-bad`.

#### 2.2.3 Avro and Parquet values

| Avro | Parquet (as Arrow reads it) | The value |
|---|---|---|
| record | struct | an object |
| array | list, large list, fixed-size list | an array |
| map | map | an object (an array of `{key, value}` when the keys are not strings) |
| union | (no union) | the branch's value, not Avro's `{"type": value}` |
| enum | dictionary | the symbol, the dictionary's value |
| int, long | int8 to int64, uint8 to uint64 | a number |
| float | float16, float32 | the decimal its writer meant (`0.1`, not `0.10000000149…`) |
| double | float64 | a number; NaN and infinities are null |
| string, `uuid` | utf8, large utf8, utf8 view | a string |
| bytes, fixed | binary, large binary, fixed-size binary | base64 |
| `decimal` | decimal128, decimal256 | a number up to 15 digits; past that its text, which a float cannot hold |
| `date` | date32, date64 | `2026-11-29` |
| `time-millis`, `time-micros` | time32, time64 | `13:45:00.250` |
| `timestamp-*`, `local-timestamp-*` | timestamp, any unit, INT96 | an RFC 3339 instant in UTC (one without a zone as UTC), to the nanosecond the file holds |
| | duration | a number in its unit |

A Parquet column of any other type (a union, an interval) is refused by name when the file is
opened. A Parquet date, time or timestamp that is there but cannot be written as one (a date
past any date, a time past a day) is an error for its record, never a null that a nullable
column would take without a reject.

An Avro `decimal` annotation Avro does not allow is ignored, as the Avro spec says, and the value
reads as base64: no positive precision, a scale past the precision or below zero, or a `fixed`
too small for its precision. A decimal value or scale of more than 1,000 digits is refused.

### 2.3 `OutputSpec`

| Field | Type | Default | Meaning |
|---|---|---|---|
| `format` | `parquet` \| `iceberg` | — (required) | `parquet` = one Parquet file. `iceberg` = a self-contained Apache Iceberg v2 table directory (no catalog server), one append snapshot per run (unpartitioned by default; partitioned per `partition_by` — identity or hidden transforms). |
| `path` | string | — (required unless `catalog`) | Destination. For `parquet`: a file path, or a directory (then `<path>/<dataset>.parquet` is written). For `iceberg`: the table root directory (created if absent). |
| `compression` | `snappy` \| `zstd` \| `uncompressed` | `snappy` | Parquet page compression. **`zstd` needs the opt-in fat build** (`--features zstd`); the default musl-static binary has no C codecs, so selecting it there returns a clear error — use `snappy`/`uncompressed` or rebuild with the feature. |
| `partition_by` | list of string | `[]` | Partition fields (Iceberg output). Each entry is a column name (**identity**) or a **hidden-transform expression**: `bucket(N, col)` (spec-exact Murmur3; int64/int32/string/date/timestamp/timestamptz), `truncate(W, col)` (int64/int32/string), `year(col)`/`month(col)`/`day(col)` (date/timestamp/timestamptz), `hour(col)` (timestamp/timestamptz). When columns are declared, every *source* column must be declared (§9); in `infer` mode it resolves against the inferred schema. **Applied:** the table's partition spec records the real transform strings and rows fan out to one data file per **transformed** value under Hive-style directories (temporal segments human-readable, e.g. `data/event_at_day=2026-01-01/`). Ignored for `parquet` output (a single file is still written). |
| `merge_on` | list of string | `[]` | Iceberg only: **upsert** on these key columns instead of appending. Each written row replaces any row already in the table with the same key (every key column equal); a key the input carries more than once keeps its **last** occurrence; a row with a null in any key column is appended and matches nothing. Creates the table if there is none. Key columns may be `int64`, `int32`, `string`, `json`, `date`, `timestamp`, `timestamptz`, or `bool` — `float64` and `float32` are refused. A data file that lacks a key column (a file migrated into the table without its identity partition's columns) takes its rows' value from its partition, as Iceberg's readers do. Rows are removed with Iceberg v2 position deletes (merge-on-read). Another engine's equality deletes (Flink's upsert mode writes them) are applied as `check` applies them (§7b): a row one deletes is not live, so it is neither matched nor deleted again, and judges no change's version (§5b). They stay in the table until `shapeshift compact` removes them. Their keys are held for the whole merge within the same 512 MiB, beside the key map's budget (`SHAPESHIFT_MERGE_MEMORY`), which a spill does not lower: a merge can hold both at once. Works on a local table and, in a build with the `object_store` feature, an object-store `output.path`. `--merge-on` overrides it. |
| `catalog` | `{uri, table, warehouse?}` | none | Iceberg only, in a build with the `object_store` feature: commit to the table `table` (`<namespace>.<name>`, a namespace may have several levels) that the Iceberg REST catalog at `uri` (`http(s)://host:port`) names, instead of a table directory — so leave out `path`. The catalog decides where the files go and is the commit point. A table it lacks is created empty in a namespace that must exist; one that already holds data needs `--append`. An append another writer beat to the commit is rebuilt onto the new head and committed again. With `merge_on` the merge commits through the catalog the same way, but is not rebuilt: another writer's commit refuses it (exit 75). `warehouse` names which of the catalog's warehouses holds the table (sent as `?warehouse=` with `GET /v1/config`; a Polaris catalog's name, a Lakekeeper warehouse). Credentials never go here (§5a). `--catalog` / `--table` / `--warehouse` override it. |
| `overwrite` | `partitions` | none | Iceberg only: a run **replaces the partitions it writes rows to**, and keeps every other partition as it was. For a daily job that rebuilds one day: the table then holds that day's new rows in place of its old ones, and every other day untouched. One Iceberg `overwrite` snapshot: the table's files in the written partitions are removed (their position-delete files with them, which have nothing left to apply to), every other file is kept (delete files included), and a manifest with no file in a written partition is carried as it is, so a large table is not rewritten. An unpartitioned table is one partition: a run replaces all of it, keeping its history. A partitioned run of no rows writes no partition and removes nothing. Writes onto the table as `--append` does (its schema evolved, its partitioning held), and creates it if there is none. Refused with `merge_on`, a change feed (`changes:`, `sync:`) or a pulled source (`source.log` among them). Through a catalog, a commit another writer beats is refused (exit 75), not rebuilt onto theirs. A table whose files were written under another partition spec is refused. The report's `overwrite` says what it replaced: `partitions`, `data_files_removed`, `records_removed`, `delete_files_removed`, `data_files_kept`. |
| `apply` | `upsert` \| `changelog` | `upsert` | With `changes:` only (§5b). `upsert` keeps the current state on `merge_on`; `changelog` appends every change with an `_op` column, to an Iceberg table, on every run (as with `--append`). |

### 2.4 `ColumnSpec`

| Field | Type | Default | Meaning |
|---|---|---|---|
| `name` | string | — (required) | Output column name. Must be unique within the spec (§9). |
| `from` | string | `= name` | Source path into each record (§6). Dotted, optionally `$`-prefixed; numeric segments index arrays. When omitted, the column name is used as the path. |
| `type` | logical type | — (required) | Target logical type (§3). One of `bool`, `int64`, `float64`, `string`, `date`, `timestamp`, `json`, `binary`, `int32`, `float32`, `timestamptz`. |
| `transform` | named transform | *(none)* | Optional value→value rewrite applied **before** coercion (§5). |
| `default` | any value | *(none)* | The value a row holds in this column when its own is missing or `null` once the `transform` has run (so `empty_to_null` makes an empty string take it). It is coerced to the column's `type` like any value (§4), but never transformed, and is checked when the spec is read (`default: null` is no default): one the type does not take fails there (`` column `n`: its default "zero" is no int64: … ``). A present value that does not coerce is **not** replaced: §8 decides it, so under `infer` an optional column still writes it as null, and `required` fires only on such a value. A quality rule (§7a) sees the default, and a `merge_on` key with one matches a record that lacks it (`merge_on: [id, shard]` with `default: ""` on `shard` replaces the record without a shard instead of adding a second). Under `changes:` (§5b), a merge key or a `changes.order_by` column takes no default: each change's key and version come from the change, and one without them is refused, never placed where a default would put it. |
| `required` | bool | `false` | When `true`, a missing/null (or, in lenient mode, uncoercible) value drops the row (lenient) or aborts (strict). When `false`, such a value is written as null. Also sets the Arrow field's nullability (`required: true` ⇒ non-nullable field). |

### 2.5 `Options`

| Field | Type | Default | Meaning |
|---|---|---|---|
| `flatten` | bool | `true` | **Inference only.** When on, nested objects expand into dotted columns (`{"user":{"name":…}}` → `user.name`) and arrays become `json` leaves. When off, each top-level nested object becomes a single `json` column. Explicit `columns` are never affected by this. |
| `row_group_rows` | int | `50000` | Rows buffered before a `RecordBatch` (= one Parquet row group / one Iceberg data-file batch) is flushed. Bounds RAM: a 100M-row shape never holds more than this many rows at once. Values `< 1` are treated as 1. |
| `infer_sample` | int | `1000` | Records sampled when inferring the schema. `0` = scan the whole input. Ignored when every column is declared and `schema: strict`. |

---

### 2.6 `source.http` (an endpoint)

In place of `path`, a source can be a REST endpoint, read a page at a time (a build with the
`http` feature: `cargo build -p shapeshift-cli --features http`; the default binary links no HTTP
client). `shape --from <url>` sets `url`; without a spec it is one request whose JSON body is the
records.

```yaml
source:
  http:
    url: https://api.example.com/v1/orders
    auth: { bearer_env: ORDERS_API_TOKEN }
    records: data.items
    paging: { next: links.next }
    incremental: { param: updated_since, from: updated_at, order: asc }
output:
  format: iceberg
  path: warehouse/orders
  merge_on: [id]
```

| Field | Type | Default | Meaning |
|---|---|---|---|
| `url` | string | *(required)* | The first page. `http://` or `https://`, with no user info in it. |
| `method` | `GET` \| `POST` | `GET` | `body` (a string) is sent with `POST` on every request. |
| `headers` | map | *(none)* | Sent on every request. A name that looks like a credential is refused: use `auth`. Names are matched by word, so `Authorization`, `Cookie`, `X-Api-Key`, `api_key`, `access_token` or `client_secret` are refused, and `sort_key`, `keyword` or `Idempotency-Key` are not. |
| `query` | map | *(none)* | Query parameters added to every request (a sort order, a filter). Credential-looking names are refused the same way. |
| `auth` | one of the below | *(none)* | `bearer_env: VAR` (`Authorization: Bearer …`), `basic_env: VAR` (holding `user:password`), `header_env: {name, env}` or `query_env: {name, env}`. Each names an **environment variable**; a spec never holds a secret. |
| `format` | `json` \| `jsonl` \| `csv` \| `tsv` \| `xml` | `json` | How each body reads. `source.csv` and `source.xml` apply as for a file (§2.2.1, §2.2.2). |
| `records` | path | *(none)* | Where a JSON body's records are (`data.items`). Absent: an array body is the records, an object body is one record. Absent or null in a body: no records. |
| `paging` | one style | *(one request)* | `next: <path>` (the next page's URL in the body, absolute or relative), `link: true` (the `Link: <…>; rel="next"` header), `page: <param>` with `size: <param>` and `per_page: N` (pages from `first_page`, default 1), `offset: <param>` with `limit: <param>` and `per_page: N` (the offset moves by the records each page held), or `cursor: <path>` with `cursor_param: <param>` (a token from the body). Page and offset paging end at an empty page, since a server may cap its pages below `per_page` (one request more than a short last page would take); the same page twice fails the run, as from an endpoint that ignores the parameter. The others end where the link or token is absent, null or empty. `max_pages` (default 100,000) fails a run whose paging does not end; a next page equal to the current one fails at once. |
| `incremental` | object | *(none)* | Read only what is new since the table's position (below). |
| `soap` | object | *(none)* | A SOAP service: an envelope built around a template, with a WS-Security username token (below). |
| `timeout` | duration | `60s` | One request's limit. |
| `allow_other_origins` | bool | `false` | Follow a next-page link or a redirect to another origin than `url`'s. Off, such a link fails the run: it comes from the endpoint, and could name an address on this machine's network. On, it is followed without the credential or `headers`. |
| `retries` | integer | `5` | Retries on 429, a 5xx or a broken connection (a `POST` too, so it must be a read), waiting what `Retry-After` says (seconds or a date) or backing off from 500 ms, doubling to 30 s. A `Retry-After` over 300 s fails the run, saying so. |

Every page is held whole (at most 64 MiB), one at a time, so memory follows the page, not the
endpoint. A record that does not parse fails the run: its cursor value could not be judged.

**A SOAP service (`soap`).** Each request POSTs an envelope shapeshift builds around
`body_template`, and the response is read as XML from `source.xml.record`:

```yaml
source:
  http:
    url: https://shop.example.com/ws/orders
    soap:
      action: urn:shop#GetOrders
      body_template: >-
        <GetOrders xmlns="urn:shop"><since>{{since}}</since>
        <page>{{page}}</page><size>{{size}}</size></GetOrders>
      username_env: SHOP_SOAP_USER
      password_env: SHOP_SOAP_PASSWORD
    paging: { page: page, size: size, per_page: 100 }
    incremental: { param: since, from: updatedAt, order: asc, tiebreak: id }
  xml:
    record: /Envelope/Body/GetOrdersResponse/Order
```

| `soap` field | Meaning |
|---|---|
| `body_template` | The operation element the envelope's `Body` holds. A `{{name}}` is filled with the request parameter of that name, XML-escaped: `incremental.param`, a `page`/`size` or `offset`/`limit` paging parameter, or a `query` entry. A parameter the template names goes in the body instead of the URL. A placeholder no parameter fills is refused, and an incremental source must name its `param`. On a first run (no position yet) the lower bound's placeholder is empty. |
| `action` | The `SOAPAction` header (1.1), or the content type's `action` (1.2). |
| `version` | `1.1` (the default: `text/xml`) or `1.2` (`application/soap+xml`). |
| `username_env`, `password_env` | A WS-Security `UsernameToken` (`PasswordText`) in the envelope's header, from these environment variables. It goes only to `url`'s origin, and over plain http only to this machine, as any credential. |

A `Fault` in the response, whether its status is 500 or 200, fails the run at once. The error
names the fault code and string, and the request is not retried. A SOAP source is a `POST`,
`format` is `xml`, and `Content-Type` and `SOAPAction` come from `soap`. It pages by `page`,
`offset` or the `Link` header: `next` and `cursor` read a JSON body.

**Credentials.** They go only to the origin (scheme, host and port) of `url`: a redirect or a
next-page link to another origin fails the run before anything is sent there (unless
`allow_other_origins`, which sends neither the credential nor `headers` there), and so does one
from https down to http. Over plain http they go only to this machine, unless `--insecure-source` is given.
No message prints a URL's query or a credential's value. Redirects are followed by shapeshift (at
most 5), not by the HTTP client, so a header of the API's own is never sent on.

**`incremental`.** `param` is the query parameter the run's lower bound is sent in; `from` is
the path of the cursor field in each record; `order: asc` says the endpoint returns records in
ascending cursor order (and, with `tiebreak`, ascending key within a value), which is checked:
a record out of order fails the run.

**An endpoint sorted by a field that changes while it is paged** (`sort=updated`, a record
updated mid-run) can move records in two ways, and only one of them is seen:

- A record that comes back **below** a value already read fails the order check: the run
  commits nothing, and the next one starts again from the last commit.
- A record updated **forward**, past the page being read, shifts the ones after it back by one.
  With `page`/`size` or `offset`/`limit` paging (or a `Link` header that numbers pages), the one
  that shifts across the page boundary is never requested, and nothing tells the run: its
  position can pass a record it did not read.

Against such an endpoint, keep each run short (`--max-pages`, `--max-records`), so it reads a
narrow span of cursor values, and give the cursor a `lookback` that covers that span: a skipped
record keeps its own value, below the new position, and the next run reads that span again and
finds it (it upserts onto `merge_on`). A catch-up run over a long history spans more than any
lookback, so start such a source with bounded runs. An endpoint whose next-page token resumes
after the last record it returned (keyset paging, read with `next` or `cursor`) does not skip. A
cursor is a number, an RFC 3339 timestamp, or text
(compared byte by byte); in a CSV, TSV or XML body a numeric string is a number. The position is
written in the snapshot the rows commit in, as `shapeshift.source.http` (JSON: `{"at": v}` or
`{"inside": v, "after": k}`), and carried forward by every later snapshot, so the table is the
checkpoint: a failed run commits neither rows nor position, and the next run resumes from the last
commit. The position also records which source it is a position in (`"of"`: the URL without its
query and the cursor field, or a database's URL, table or query digest, and cursor); a run reading
another source into the table is refused, since resuming there would skip or repeat rows. An
incremental source needs Iceberg output.

The position rules, which every pulled source follows (the MySQL source too):

1. **A position** is `at v` (every record below `v` was read, and the group of records at `v` as
   it stood), or `inside v, after k` (only with `tiebreak`, a unique field: also every record at
   `v` with a key up to `k`).
2. **What is new.** From `at v` a run asks for values `>= v`: those at `v` are *replay* (a
   record may have appeared at `v` since), those above are *new*. `lookback` (a duration, for a
   timestamp cursor) widens the replay down to `v - lookback`, the *replay cutoff*. From `inside
   v, after k` the records at `v` past `k`, and those above `v`, are new; with a lookback the
   records from the cutoff up to (not at) `v` are replay, as from `at v`. A run that reads
   nothing new keeps the position it started from: replay never moves it.
3. **Replay never doubles.** An incremental source needs `output.merge_on` (replayed rows upsert
   onto themselves), or `strict: true` for a field that is unique and only grows (an
   auto-increment id): a record at the position's value was read already, and is skipped. Otherwise the spec is refused. A changelog
   (`apply: changelog`) needs `strict`.
4. **Bounds count new records only.** `--max-records` counts new records; `--max-pages` and
   `--max-wait` count from the first new one. Replay is never charged.
5. **Where a bounded run stops.** A bound needs `order: asc`; without it bounds are refused, and
   a run reads to the end and commits `at` the largest value it saw. With a tiebreak a run may
   stop after any record (at a page's end too) and commits `inside v, after k`. Without one it stops only at the end
   of a group: reaching its bound inside one, it reads on to the group's end and commits `at v`,
   and a group larger than `max_tie` (default 100,000) fails the run, naming the value and the
   fix (a tiebreak, or a finer field). A run that reaches the end commits `at` the last value.
6. **Progress.** A bounded run with anything new commits a later position. A run with nothing new
   commits the same one and says so (`nothing new`).
7. **A late record** with value `w` is read by the next run when `w >= v - lookback` for the
   position that run starts from, however late it appears; below the cutoff it is **missed**. So
   `lookback` must cover the furthest a record's value can trail the newest value already read
   when it becomes visible: the longest transaction, plus clock skew between writers, plus how far
   back an edit can be dated. There is no default. A change feed (§5b) has no such gap.

A catalog commit that another writer beats is not rebased when it carries a position (theirs may
be later): it fails as a conflict, nothing of it published, and the next run starts again from the
new head.

### 2.7 `source.mysql` (a database)

In place of `path`, a source can be a MySQL query or table (a build with the `mysql` feature:
`cargo build -p shapeshift-cli --features mysql`; the default binary links no database client).
`shape --from mysql://user@host/db` sets `url`, with `--query` or `--source-table`, and
`--watermark` for the cursor.

```yaml
source:
  mysql:
    url: mysql://app@db.example.com/shop
    table: orders                # or: query: select … where updated_at >= :cursor order by updated_at
    cursor: updated_at
    lookback: 5m
output:
  format: iceberg
  path: warehouse/orders
  merge_on: [id]
```

| Field | Type | Default | Meaning |
|---|---|---|---|
| `url` | string | *(required)* | `mysql://user@host[:port]/database`. A password in it is refused: it comes from `SHAPESHIFT_MYSQL_PASSWORD`, or the file `SHAPESHIFT_MYSQL_PASSWORD_FILE` names. |
| `query` | string | *(one of these)* | A `SELECT`. With `cursor` it names `:cursor`, bound to the run's lower bound, and orders by the cursor (the order is checked: a row out of order fails the run). |
| `table` | string | *(one of these)* | A table (`orders`, `db.orders`), read by `cursor` and its primary key. |
| `cursor` | column | *(none)* | The column the position follows (a watermark like `updated_at`, or an id). Set, the source is incremental (rules of §2.6). An integer, `FLOAT`/`DOUBLE`, `DATE`, `DATETIME` or `TIMESTAMP`: text sorts by its collation and a `DECIMAL` arrives as text, so neither can carry a position (refused). |
| `start` | string | *(none)* | The first run's lower bound (`2020-01-01`, `0`). A query's first run needs it, to bind `:cursor`; a table's first run reads every row without it. |
| `tiebreak` | column | *(none)* | A query's unique column ordering rows within one cursor value: an integer or temporal column (refused otherwise). A table's is its primary key, when the key is one such column. |
| `lookback` | duration | *(none)* | How far below the position the next run re-reads (a `DATETIME` or `TIMESTAMP` cursor). |
| `strict` | bool | `false` | The cursor is unique and only grows (an auto-increment id): no replay. |
| `max_tie` | integer | `100000` | As in §2.6. |
| `ca_file` | path | *(none)* | A PEM file of CA certificates the server's is checked against, beside the bundled public roots (Amazon RDS's, a private CA's). |

**One run, one snapshot.** A run opens one connection, sets its time zone to UTC, and reads in a
`REPEATABLE READ`, `READ ONLY` transaction started `WITH CONSISTENT SNAPSHOT`: it sees one state
of the database, and cannot change it. Rows stream through a queue of a few hundred, so memory does
not follow the result's size. A bounded run that stops early ends the server's read
(`KILL QUERY`) rather than drain it. Over the network the connection needs TLS (checked against
the bundled public roots and `ca_file`), unless `--insecure-source`; to this machine it is plain.
A `ca_file` always means TLS, even to this machine and even with `--insecure-source`: a CA named
is a CA to check. `--max-wait` ends a run even while the server is slow to send, and a
connection that goes quiet is found by TCP keepalive; a slow query is never cut.

**A table read.** The statement is
`SELECT * FROM t WHERE cursor IS NOT NULL [AND …] ORDER BY cursor, key`: from `at v`, `cursor >= v`
(`> v` when `strict`, `>= v - lookback` with a lookback); from `inside v, after k`,
`cursor > v OR (cursor = v AND key > k)`, so a bounded run over a group of any size stops inside it
and the next resumes there. **A row whose cursor is NULL is not read**: `COALESCE` it in a query if
it must be. A composite or text primary key orders the rows but is no tiebreak (`max_tie` applies). Column
names are quoted as identifiers, a backtick in one doubled. The session's `net_write_timeout` is
an hour, so a pause while the run writes does not end the server's read.

**Types.**

| MySQL | Record |
|---|---|
| `TINYINT(1)`, `BIT(1)` | boolean |
| other integers, `YEAR`, `BIT(n)` | number (`BIGINT UNSIGNED` exactly) |
| `FLOAT`, `DOUBLE` | number (a `FLOAT` as the shortest decimal that is the same `FLOAT`: `1.1`) |
| `DECIMAL` | string (`"12.50"`, exact): declare the column's type to coerce it |
| `DATETIME`, `TIMESTAMP` | `2026-11-01T06:39:00Z` (UTC; a `DATETIME` is read as UTC), microseconds when there are any; a zero date is null |
| `DATE` | `2026-11-01` |
| `TIME` | `[-]HH:MM:SS[.ffffff]` |
| `JSON` | the JSON value |
| `CHAR`, `VARCHAR`, `TEXT`, `ENUM`, `SET` | string |
| `BLOB`, `BINARY`, `VARBINARY`, geometry, `VECTOR` | refused before any row is read, naming the column and the cast (`HEX(…)`, `ST_AsText(…)`) |

Two columns of one name are refused: alias one.

**Deletes, and what a query cannot see.** A soft delete is a change (§5b): `changes: { op:
is_deleted, update: [false], delete: [true], order_by: [updated_at] }` on a query that returns the
column removes the row from the table. A **hard** `DELETE` leaves nothing for a query to read, and
is invisible to this source: it does not read the binlog. A change feed (Debezium, §5b) carries
hard deletes.

**What `lookback` must cover here.** `updated_at` is set when a row is written, not when its
transaction commits, so a row written by a transaction that commits after a run has read past its
stamp turns up late, behind the position (§2.6, rule 7). `lookback` must be at least the longest
transaction that writes the table, plus the clock skew between the servers that stamp it. A row
updated without moving its `updated_at`, or stamped in the past, is missed outright.

### 2.8 `source.postgres` (a database)

The Postgres twin of §2.7, in a build with the `postgres` feature (`--features postgres`).
`source.postgres` takes the same fields as `source.mysql`, and `shape --from
postgres://user@host/db` (or `postgresql://`) with `--query` or `--source-table` and
`--watermark` sets them. Where it differs:

- **The password** comes from `SHAPESHIFT_POSTGRES_PASSWORD`, or the file
  `SHAPESHIFT_POSTGRES_PASSWORD_FILE` names. TLS is needed off this machine, unless
  `--insecure-source`, and `ca_file` adds a CA.
- **A query** names `:cursor` as a MySQL query does; it is sent as the statement's `$1`, typed as
  Postgres infers it from the query. A `:cursor` inside a string literal, a quoted name, a
  comment or a dollar-quoted body is left alone, as is a `::` cast.
- **Names resolve through the role's search path**, which can change between runs, so a position
  names how they resolved: a table given without its schema as the schema it was found in
  (`table shop.orders`), a query with the search path it ran under, and the role. The read runs
  with that same search path and in that schema, so it reads the relation its position names.
  A table not on the search path is refused before anything is read. A position recorded under
  another resolution is refused, as for another source. A query's text is not parsed, so its
  position names the search path, not the tables its names find on it: a table created later
  in an earlier schema on the path shadows the one it read. Name the schema in a query
  (`FROM shop.orders`) to rule that out.
- **The URL** may set `connect_timeout`, `application_name` and `target_session_attrs` in its
  query, and nothing else: a password, a `passfile`, a `hostaddr`, `options` or an `sslmode` is
  refused, since the password comes from the environment and TLS from where the host is.
- **A table** is `orders` or `schema.orders`. Its names are quoted as written, so they match as
  Postgres stores them (lowercase, unless created quoted).
- **One run, one snapshot.** A run reads in a `REPEATABLE READ`, `READ ONLY` transaction in UTC,
  through a server-side portal, 500 rows a fetch. A run that stops at its bound stops fetching,
  and the rest is never sent.
- **Cursors and tiebreaks.** A cursor is an integer, a float, or a `date`, `timestamp` or
  `timestamptz`. A tiebreak is an integer, one of those dates, or a `uuid`, whose text sorts
  as its bytes do. `text` sorts by its collation and `numeric` arrives as text, so neither is
  either (refused). A table's one-column primary key of such a type is its tiebreak; a
  composite or text key only orders the rows.
- **A table of changes, read to its settled horizon** (`horizon: true`, Postgres 13 or later).
  For a database whose log cannot be read (no replication privilege, a managed tier, a policy),
  or an application that writes an outbox: a table a trigger or the application fills with one
  row per change, in the change's transaction (recipes in `examples/changes/table/`).

  ```yaml
  source:
    postgres:
      url: postgres://reader@db.internal:5432/shop
      table: orders_changes   # seq bigint identity primary key, txid xid8 default pg_current_xact_id(), op, id, row
      cursor: txid
      horizon: true
  ```

  A plain cursor misses a transaction that commits late: its row's `seq` (or timestamp) was
  drawn when it was written, below where a cursor that read later rows has already passed.
  `lookback` only guesses how late. Under `horizon`, a run reads only rows whose transaction is
  below the oldest still running in its snapshot (`pg_snapshot_xmin(pg_current_snapshot())`):
  every one of those has ended, so no row can appear there later. Rows are read in the order
  of their transaction id and then their key, so a bounded run stops anywhere and the next
  goes on from there; a transaction read whole is passed for good. `cursor` is the table's
  `xid8` column, and its one-column integer primary key orders one transaction's rows (refused
  otherwise, as are `query`, `strict`, `lookback` and `max_tie`; MySQL has no such horizon).
  An `xid8` cursor without `horizon` is refused: it would skip a transaction that commits late.
  Its version, for `changes.order_by`, is `seq`, drawn while the changed row is locked (an
  `AFTER ROW` trigger, or an outbox row written after its change): two changes to one key then
  have their `seq` in commit order. Keep the sequence's `CACHE` at 1, and index
  `(txid, seq)`: a run reads a range of it. Without an index that starts with the `xid8`
  column, each run reads the whole table, and its log says so. A server older than 13 is
  refused by its version. **The horizon is the whole server's**: the oldest
  transaction still open that holds a transaction id (one that has written, to any table of
  any database on the server) holds every reader back until it ends, and a prepared one
  (`PREPARE TRANSACTION`) until it is committed or rolled back, which a forgotten one never
  is. A transaction that has only read holds nothing back. That is lag, not loss, and a run
  says which: it logs the horizon it read to and how many changes wait past it, and a run that
  reads nothing while changes wait warns that it is held back, naming the transaction and the
  query that finds it (`pg_stat_activity.backend_xid`, or `pg_prepared_xacts`). A position at
  or past the horizon is refused: no run under `horizon` reads one, so the server's
  transaction ids are not those it was read under (the database restored from a dump, or
  moved to a new server), and its changes since would sort below it. So is a position that is
  not a transaction id. The table's retention is
  its owner's: delete only rows whose `txid` is below the position's.

**Types.**

| Postgres | Record |
|---|---|
| `boolean` | boolean |
| `smallint`, `integer`, `bigint`, `oid`, `xid8`, `real`, `double precision` | number (a `real` as its shortest decimal); `NaN`, `Infinity` and `-Infinity` as those strings, as a `numeric` prints them |
| `numeric` | string, exact (`"12.50"`) |
| `date` | `2026-11-01` |
| `timestamp`, `timestamptz` | `2026-11-01T06:39:00Z` (UTC), microseconds when there are any |
| `time` | `HH:MM:SS[.ffffff]` |
| `json`, `jsonb` | the JSON value |
| `text`, `varchar`, `char`, `"char"`, `name`, an enum | string |
| `uuid` | its text |
| `bytea`, arrays, anything else | refused before any row is read, naming the cast (`encode(…, 'hex')`, `to_json(…)`, `…::text`) |

What §2.7 says of deletes and `lookback` holds here too: a soft delete is a change (§5b), a hard
`DELETE` needs a change feed, and `lookback` must cover the longest transaction that writes the
table.

### 2.9 `source.kafka` (a topic)

*In a build with the `kafka` feature (`--features kafka`).* A **bounded
drain** of one topic: each run reads every partition from the offsets the table recorded up to
where the partition ended when the run began (or less, where a bound stops it: **Bounds**,
below), and commits the rows and the offsets it reached
as one snapshot (`shapeshift.source.kafka`). Records that arrive during a run are the next
run's. No consumer group holds the offsets: run it in a loop or on a schedule for a continuous
feed. `shape --from kafka://host:port[,host:port]/topic` sets it.

```yaml
source:
  kafka:
    brokers: [kafka-0:9092, kafka-1:9092]   # bootstrap; one that answers is enough
    topic: pg.public.orders
    start: earliest                          # or latest: where a table with no position starts
output:
  format: iceberg                            # the offsets live in the snapshot
```

| Field | Type | Default | Meaning |
|---|---|---|---|
| `brokers` | list of `host:port` | *(required)* | Bootstrap brokers. The cluster names the rest. |
| `topic` | string | *(required)* | The topic: letters, digits, `.`, `_` and `-`. |
| `format` | `json` \| `avro` \| `json-schema` \| `protobuf` \| `raw` | `json` | What a record is: its value a JSON object, the row; its value framed with a schema registry's id, an Avro datum, a JSON object or a Protobuf message, the row (**Registered records**, below); or the record itself, every one, in a fixed schema (**Raw records**, below). |
| `registry` | `{ url, username or username_env, password_env }` or `{ url, bearer_env }`, and `ca_file`, `keys` and `values_per_byte` | *(none)* | The schema registry a framed record's id is looked up in: required by `avro`, `json-schema` and `protobuf`, refused with any other format. `url` is the registry's base, `https://` (or `http://`: a registry with a credential over `http://` fails the run as it opens, unless `--insecure-source`; `validate` cannot tell, since the flag is the run's), with no user, query or fragment, and a host of letters, digits, `-`, `.` and `_` (or an IPv6 literal in brackets). Basic auth (a hosted registry's API key and secret) reads the password from the variable `password_env` names, and the user is `username`, or read from `username_env`; a bearer token is read from `bearer_env`'s. `ca_file` (PEM) takes the place of the bundled public roots, a path as `tls.ca_file`'s is. `keys: true` says the topic's keys are framed with the registry's ids too (**The key**, below). `values_per_byte` (64 unless it says, from 1 to 4,096; not with `json-schema`) bounds what an Avro or Protobuf record may decode to (**Registered records**, below). The host has at most one `:`, before the port, and one that reads as a number is four decimal numbers (`127.0.0.1`, not `2130706433` or `0x7f.1`, which URL parsers read differently). |
| `start` | `earliest` \| `latest` | `earliest` | Where a table with no position yet starts: every record the topic holds, or only what arrives after the first run. A first run at `latest` reads nothing, so a new table needs `columns` to be made in (it is refused without them). |
| `tls` | `{}` or `{ ca_file: path }` | *(none: plaintext)* | TLS on every connection: the broker's certificate is checked against the bundled public roots, and the CA certificates in `ca_file` (PEM) when given, and must name the host connected to. `ca_file` is a path as given, from the working directory, like every path in a dataset spec (a transition spec's paths are from its own directory). |
| `sasl` | `{ mechanism, username or username_env, password_env }` | *(none)* | Authenticate on every connection: `mechanism` is `plain`, `scram-sha-256` or `scram-sha-512`; the password is read from the environment variable `password_env` names, and the user is `username`, or read from `username_env`. |
| `metadata` | `{ partition, offset, key, timestamp }`, each a field name | *(none)* | Fields added to each record, for columns to read (**Where a record was**, below): its partition, its offset, its key, its timestamp in milliseconds. Name any of the four. Not with `format: raw`, whose columns are these already. |

- **A record's value is the row** (`format: json`): a JSON object. A null value (a
  tombstone) is no row, and is counted as already read. A value that is not a JSON object fails the run, naming its
  partition and offset. Debezium and Flink CDC topics combine with `changes:` presets (§5b).
  Two things the topic must get right, which a run cannot check: records keyed by the row's
  primary key, as Debezium keys them by default, so that a key's changes stay in one
  partition, in order; and, for `apply: changelog`, a topic that is not compacted, since
  compaction keeps only each key's latest record and a changelog of it misses the changes it
  removed (a compacted topic suits `apply: upsert`).
- **Registered records.** `format: avro`, `json-schema` and `protobuf` read what a
  registry-aware serializer (Confluent's, and every one that writes its wire format) writes: a
  zero byte, the id of the schema the value was written with in four bytes, big-endian, then
  the payload, an Avro datum, a JSON document's UTF-8, or a Protobuf message after its message
  indexes (**Protobuf**, below). Each id is looked up once a run, `GET <url>/schemas/ids/<id>`
  (Confluent Schema Registry's API; a registry that serves it, as Karapace, Redpanda and
  Apicurio's compatibility API mean to, is expected to read the same, though only that API's
  answers are tested here), and the schema reads every value framed with it: a datum to the value an Avro
  file's datum reads to (§2.2.3), a JSON document to itself. A schema of `bytes` alone is its
  payload as it is, with no length before it, as the serializer writes one. The value is the
  row, a record (an object). A tombstone is no row, as with `json`. A value that is not framed,
  an id the registry has not got, a schema of another type than the format (an Avro id under
  `json-schema`), a datum with bytes left over or too few for its schema, a value its type
  cannot hold (an `int` past 32 bits, a `boolean` byte other than 0 or 1), and a value that is
  not a record each fail the run, naming the partition and offset. So does an Avro or Protobuf
  record that decodes to more than `registry.values_per_byte` values (64 unless it says) for
  each byte it is, or 16 times as many bytes of text: a value can take no bytes (a default, an
  empty message), so a few bytes would otherwise ask for millions of them. Any record may decode
  to as much as one of 1,024 bytes (at 64, 65,536 values and 1 MiB of text), and none to more
  than 4,194,304 values and 512 MiB, whatever the setting. The refusal names it. Messages of a
  wide type, a field or two of each written, can be more than 64 values a byte, each field not
  written being its default: such a topic wants it raised. Nothing is registered or changed: a
  registry is only read. A read the registry may answer on another try (looking its name up or
  connecting failed, the connection broke off, or it answered 429, 500, 502, 503 or 504) is
  asked twice more, after half a second and a second and a half (each wait logged as a warning,
  naming the read and why), and the run fails with the last answer; any other refusal (a 401, a
  404), a name with no address, and a read that took its 30 seconds, fail it at once. One
  schema's reads, with the files it imports, are asked again four times in all: a registry that
  fails them one after another fails the run rather than stall it a file at a time. They take 2
  minutes at most, with the waits to ask again: a read is cut short at what is left of them,
  none is asked past it, and the run fails. A schema that refers to other schemas (`references`)
  has them read by subject and version (`GET <url>/subjects/<subject>/versions/<version>`), with
  theirs in turn, each once a run, and each of the schema's own type: one of another type is
  refused, by the reference that names it. At most 256 of them, and 16 MiB of their text. A run
  keeps the schemas referred to for the next schema that refers to them, and drops them, before it
  reads a schema, once they hold more than 64 MiB; each is then read again as a schema refers to
  it. It keeps every schema its records were written with (they type the columns), at most 256 MiB
  of text in all: each one's own, and an Avro or Protobuf schema's references too, which its parse
  keeps a copy of (a JSON Schema keeps its declarations: the property names they hold count,
  wherever they came from, and the rest of the documents it read does not). Past it, the run
  fails, naming it. An **Avro** schema's references define the named types (records, enums, fixed)
  it names but does not define, as Confluent's serializers read them: each is read before the ones
  that name its types, whatever order they are listed in. A **JSON Schema**'s `$ref` to another
  document names one of the references of the document it is in, by the reference's name
  (`address.json`, `address.json#/$defs/street`), as written or as both resolve against that
  document's base: its `$id` (an empty `#` at its end aside, as draft-07 writes one), else the
  name it was referred to by, resolved against its referrer's. Names resolve as RFC 3986 resolves
  URIs (`./address.json`, `../schemas/address.json` and
  `https://shop.example/schemas/address.json` are one document against a base in `schemas/`), so
  two documents may each have a `child.json` of their own; where two of one document's references
  give one name, the first listed is it. A name that resolves to a document's own base is that
  document. Within a document, a `#…` `$ref` names a part of it. A **Protobuf** file's imports are
  its references (below).
  **Not yet:** a Protobuf file of an `edition`.
  - **Protobuf.** After the id, the value names which message of the schema's `.proto` file it
    is: a count, then as many indexes, each a zigzag varint, a path through the file's
    top-level messages and the messages nested in each, in the order the file declares them
    (a lone `0` is the file's first message). They count the messages the text declares, as
    Confluent's Java serializer and deserializer count them: a `map<K, V>` field's entry is
    not one of them, though a text that writes the entry out as a message (`option map_entry
    = true`, as the registry prints a schema it was given as a descriptor) declares it there.
    (Confluent's Python and Go serializers count from the compiled message, where protoc nests
    each entry where its field is. Against a schema written with `map<K, V>`, as one
    registered by hand or normalized is, a message nested after a `map` field of the same
    message gets another index from them, which this reader, as Confluent's Java
    deserializer, reads as another message, or refuses.) The files the schema imports are the
    registry's `references`, each read by its subject and version
    (`GET <url>/subjects/<subject>/versions/<version>`), with theirs in turn: each is asked for
    once a run, whichever schemas import it and by whichever names. One name is one file: two
    references that give a name different texts are refused, naming both (two subjects holding
    one text are one file). A schema is at most 256 files, its own and the ones this reader
    knows among them, and its imports at most 16 MiB. A schema's files declare at most 65,536
    messages and enums and 1,048,576 fields in all. Google's well-known types (`google/protobuf/…`: `any`,
    `api`, `duration`, `empty`, `field_mask`, `source_context`, `struct`, `timestamp`, `type`,
    `wrappers`, and `descriptor` for the options a file extends from it, not as a field's type),
    Confluent's own (`confluent/meta.proto`, `confluent/type/decimal.proto`) and four of
    Google's common types (`google/type/date.proto`, `timeofday`, `latlng`, `money`) need none.
    Any other file comes from the schema's references; one that does not is refused, by name,
    though Confluent's registry knows the rest of `google/type` without one. A file that declares
    nothing and imports one other `public`ly (and at most `confluent/meta.proto` besides), as
    the registry keeps a schema whose message another file declares, is read as that file: the
    indexes count its messages. proto2 and proto3 are read; options, services, extensions and
    `reserved` are read past, and a `group` is refused, as is an `import` a file lists twice
    (as protoc refuses it). The message is an object of its fields, by the names the file gives
    them (an object holds them by name; the columns a message declares follow the file's order):
    a field the value does not hold is its default where proto3 gives it no presence (`0`, `""`,
    `false`, the enum's value numbered 0, `[]`, `{}`), and null where it has one (a message, a
    `oneof`'s member, an `optional` field, every singular field of a proto2 file). An enum is
    its value's name, or the number as text where a proto3 enum names none; a proto2 enum's
    unnamed number is no value, as Google's parsers keep it aside. A proto2 file's `string` that
    is not UTF-8 has each sequence that is no character read as U+FFFD, as Google's parsers take
    it (Java's reads it so); a proto3 file's fails the run, as they refuse it. `bytes` are
    base64, a `map` an object keyed by its keys' text, a `Timestamp` RFC 3339 in UTC, a
    `Duration` its seconds (`"1.500s"`), a wrapper (`Int64Value`, …) its value, a `Struct` an
    object, a `ListValue` an array and a `Value` what it holds. Google's other well-known types
    are read as the messages they are, not as their JSON forms: an `Any` is its `type_url` and
    its `value` in base64, a `FieldMask` its `paths`, an `Empty` `{}`. So is a `Timestamp` or
    `Duration` the JSON mapping has no form for (an instant outside the years 1 to 9999, `nanos`
    past their range, a `Duration` of two signs or past 10,000 years), which Google's parsers
    read and only their JSON printers refuse: it is its `seconds` and `nanos`, a value no
    `timestamptz` or `string` column takes, so `schema` decides as for any value that does not
    fit (§8: null, or the row rejected where the column is `required`; the run fails under
    `strict`). Declare the column `json` to keep it as written. As Google's parsers do,
    a field the message does not declare, or written with a wire type its type is not, is read
    past; a singular message written twice is the merge of both, and a `oneof` holds the
    member written last. A message is read to 100 deep, and to the values and text above. The records
    sampled declare only the messages they are, not the file's others.
  - **The schemas give the columns' types.** An inferred schema takes the type each column's
    schema declares, where the sample's values would only say what they look like: bytes are
    `binary` (not their base64 text), a string stays a `string` even if every value reads as a
    date, and a field null in every sampled record has its type. A field the sample never
    showed (a nested record null throughout, flattened) is a column too. Columns a spec declares
    are its own, and a field a schema leaves open (a union of several types) is inferred, with
    every field within it, even where another version gives it one type; where a version leaves
    the row itself open (or a record it lies within), every column is. A field whose schema
    is null alone declares no type: another version's stands, or the values say. A JSON
    Schema's `$ref` names a part of the same document by its JSON pointer, percent-decoded
    (`#/$defs/ship%20date`), or another document a reference gives (above); one to a document no
    reference gives is open. A JSON Schema with `properties`
    and no `type` is a record only for the value itself (a row is an object); a field's is open,
    since `properties` holds only of an object. A
    schema is read to at most 100,000 declarations (a record type used in many places counts in
    each), and 128 deep (a record's field, a union's one type and a `$ref` each a step); past
    them, the rest is inferred. A value is coerced to the type its schema declares, not checked
    against the schema: a JSON document that breaks its own schema (`"id": "abc"` under
    `integer`, a date in another form under `format: date`) fails coercion, which the spec's
    `schema` and `quality` treat as any value that does not fit its column (§8).

    | Avro | JSON Schema | Protobuf | Column |
    |---|---|---|---|
    | `int`, `long` | `integer` | every integer type (`int32`, `sint64`, `uint64`, `fixed32`, …) | `int64` (a version that widens `int` to `long` keeps the column; declare `int32` for an `int` column; a `uint64` or `fixed64` from 2^63 up fits no `int64` and is rejected, §8, so declare `string` to keep it whole) |
    | `float`, `double` | `number` | `float`, `double` | `float64` (likewise; declare `float32`; a NaN or an infinity, which JSON has no number for, is null) |
    | `boolean` | `boolean` | `bool` | `bool` |
    | `string`, `enum`, `uuid` | `string` | `string`, an enum | `string` |
    | `timestamp-millis`, `-micros`, `-nanos` | `string`, `format: date-time` | `google.protobuf.Timestamp` | `timestamptz` |
    | `local-timestamp-millis`, `-micros`, `-nanos` | | | `timestamp` |
    | `date` | `string`, `format: date` | | `date` |
    | `time-millis`, `time-micros` | | `google.protobuf.Duration` | `string` |
    | `bytes`, `fixed` | `string`, `connect.type: bytes` | `bytes` | `binary` |
    | `decimal` up to 15 digits; past them | | | `float64`; `string` (as it reads) |
    | `["null", T]` | `["T", "null"]`, or `oneOf`/`anyOf` null and one schema | a field with presence; a wrapper of `T` (`Int64Value`, …) | as `T` |
    | `record` | `object` with `properties` | a message | `json`, or with `flatten`, a column for each field (`address.city`) |
    | `array`, `map` | `array`; `object` without `properties` | `repeated`, `map`, `Struct`, `ListValue` | `json`; a map with `flatten` is inferred, a column for each key |

    A Protobuf `google.protobuf.Value` is open (inferred), and a message within itself (a tree's
    node holding nodes) is a map.

    Under `changes.row`, the columns are those of the record at that path (Debezium's `after`).
  - **Each version adds its columns.** The schemas are those of the records sampled: those
    inference read that the spec's `where` kept, not others read with them. Each version a
    sampled value was written with adds the fields it has, in the order first sampled: a
    column the sampled values show keeps its place among the inferred columns (§10), and one
    only a schema declares comes after them, an Avro record's fields and a Protobuf message's in
    the schema's order and a JSON Schema's `properties` by name, whatever order the schema
    writes them in. For Protobuf, a version is a message of a schema: records of two messages
    of one file each add their own. Where two
    versions give one field different numeric types, the column is the wider (`int64` and
    `float64` are `float64`, as Avro's own reader promotes a `long` to a `double`: an integer
    past 2^53 is its nearest `float64`); any other two are inferred. A version that first
    appears past the sample is drift (the spec's `drift`, §2.1), as any new field is, and the
    next run's sample takes it in.
  - **The key.** With `registry.keys: true` (which needs `metadata.key`), the topic's keys are
    framed the same way, and the key `metadata.key` adds is decoded with its own schema, Avro,
    JSON Schema or Protobuf whatever the format, since a topic's key and value serializers are
    each their own (a string, or a record as an object). A key that is not framed, or whose
    schema is of a type this reader does not decode, fails the run; a null key is null. Its schema adds no column.
    Without `keys`, a key is read as with `json`, whatever its first bytes: a `LongSerializer`'s
    key starts with a zero byte, as a frame does, and is no frame.
  - The registry's host is asked of `--source-hosts` (below); a redirect is never followed. A
    proxy the environment names carries the registry's requests, except to `localhost` or a
    loopback address (`127.0.0.0/8`, `::1`): the first of `ALL_PROXY`, `HTTPS_PROXY` and
    `HTTP_PROXY` (or their lowercase) that is set, with `NO_PROXY`. One set to what is not a
    proxy URL fails the run, naming it, rather than being passed over, unless the registry is
    one of those or one `NO_PROXY` names, which no proxy carries. A registry this machine
    serves at another of its addresses, or by another name, is reached through the proxy unless
    `NO_PROXY` names it. The list judges the name asked for, and the proxy decides where it
    connects. A proxy is the choice of whoever runs the engine, as the list is.
  ```yaml
  source:
    kafka:
      brokers: [kafka-0:9092]
      topic: shop.orders
      format: avro
      registry: { url: "https://registry:8081", username: reader, password_env: REGISTRY_PASSWORD }
  ```
- **Where a record was.** `metadata` adds the record's partition, offset, key and timestamp
  as fields at the top of the record, the envelope, under the names given. A column reads one
  with `from: $.<name>`, or `from: <name>` where the record is the row (no `changes.row`). A
  record that has a field of that name already fails the run, naming it, rather than lose its
  own. A name is letters, digits and `_`, not starting with a digit. The key is a JSON object
  or array as itself (Debezium's `{"id": 7}`), any other key as its text, a null key as null;
  a key that is not UTF-8 fails the run. Since that makes its type depend on the key, declare
  a column over it `json` (or `string`, for keys that are text). The timestamp is the
  producer's `CreateTime`, or the broker's under `LogAppendTime`, in milliseconds; `-1` for a
  record written with none.
  ```yaml
  source:
    kafka: { brokers: [kafka-0:9092], topic: flink.orders, metadata: { offset: kafka_offset } }
  changes: { op: op, insert: [c], update: [u], delete: [d], row: after, key_from: before,
             order_by: [kafka_offset] }
  columns:
    - { name: id, type: int64 }
    - { name: kafka_offset, type: int64, from: $.kafka_offset }
  ```
- **Arrival as a version.** A feed that carries no version of its own (Flink's
  `debezium-json`, which has no `source` block; Flink's changelog JSON) can be ordered by the
  offset: within a partition, the order the records arrived in. That holds only while each key
  stays in one partition, so a table whose `changes.order_by` reads the offset refuses a run
  on a topic whose partitions are not the ones it recorded (a topic given more partitions sends
  a key to another one): re-key the topic into a new one, or write it to a table of its own.
  That is the one rule a run checks; the keying itself is the producer's to get right.
- **What is read is what a `read_committed` consumer reads**: an aborted transaction's records
  never land, and a partition ends at its last stable offset.
- **The position** is the next offset of each partition and the turn, the partition the next
  run's turns begin at: `{"at": {"offsets": {"0": 1050, "1": 26}, "turn": 1}}` (no `turn` until a
  run has taken one). It is named for the topic and the cluster's id, so a table never resumes
  another cluster's offsets, and the brokers named to reach a cluster may change. A partition
  added since the last run is read from its start, unless `changes.order_by` reads the offset
  (**Arrival as a version**). A position written as the offsets alone,
  `{"at": {"0": 1050, "1": 26}}`, is read as having no turn, and a run that moves nothing keeps
  it as written. Nothing is read twice, so no merge key is needed to keep out repeats
  (`output.merge_on` still applies a change feed's changes, with `changes:` presets).
- **Bounds.** `--max-records` is shared between the partitions that had records to read, at
  least one record each, so a bound of a record a partition or more moves each on (unless
  `--max-wait` ends the run first, below). A bound below one record each reaches only some of
  them in a run. The turns go round: a run begins at the recorded turn, takes the partitions
  with records in order, and records the partition after the last it reached, where the next
  run begins. So a partition with records waits for the others' turns and no longer: in a
  topic of `n` partitions under a bound of `m`, at most `n / m` runs (rounded up), however
  much the others receive (fewer when fewer hold records and the others receive none; one that
  receives records just before its turn takes it). `--max-wait` stops before the next batch
  once it has passed (and, with a registered format, within one, before a record
  whose schema the registry would be asked for, though never the batch's first: the rest is the
  next run's; a schema already being asked for is read to its end, with the files it imports:
  2 minutes at most, its reads and its waits to ask again),
  so it can end a run before every partition has had a turn, whatever the
  bound; a run it ends before any turn moves the turn on by none, and the bound counts the runs
  that take turns. A topic has no pages. The next run goes on from
  where this one stopped, in each partition.
- **Raw records.** `format: raw` lands each record as it is, a copy of the topic rather than
  the rows its values hold. The schema is fixed, and a spec declares no `columns` (it is
  refused with them):

  | Column | Type | |
  |---|---|---|
  | `partition` | `int64` | |
  | `offset` | `int64` | Within a partition, the order the records arrived in |
  | `timestamp_ms` | `int64` | The producer's `CreateTime`, or the broker's under `LogAppendTime`; `-1` for none |
  | `key` | `binary` | Null for a record with no key, apart from an empty one |
  | `value` | `binary` | **Null is a tombstone, and it is a row**: a copy of a compacted topic keeps them |
  | `headers` | `json` | `[{"name": …, "value": "<base64>"}]` in order, a name repeated as often as the record has it; a null header value is `null`; `[]` for none |

  The table is partitioned by `partition` unless `output.partition_by` says otherwise, and a
  run appends: `changes:`, `sync:`, `explode`, `output.merge_on` and `output.apply` are
  refused. Offsets have gaps (transaction markers, aborted transactions), so a reader orders a
  partition's rows by `offset` and counts records, not offsets. A reader of the bytes: DuckDB
  reads `key` and `value` as `BLOB`, and a header's value with
  `from_base64(json_extract_string(headers, '$[0].value'))`. Each commit records how its
  records were timestamped, `shapeshift.copy.timestamp-types` (`CreateTime`, `LogAppendTime`
  or both, comma-separated, in the order read; empty for a run that read none).
- **A hole fails the run, or, raw, is recorded.** A raw copy goes on past offsets the topic no
  longer holds: it records each lost run of offsets as a hole, `from` the first it had not read
  to `to`, the first the partition still held (`to` is not lost; past the run's end, the hole
  ends there and the next run records the rest), reads on from there, and says so in a `hole:`
  line, in `--summary-json`'s `source.holes` (`[{"partition", "from", "to"}]`), and in the
  commit's summary, `shapeshift.copy.holes` (the same, `[]` for a run with none). A copy that
  says where it is incomplete is worth more than one that stops for good. A `json` source, as
  follows, fails instead. A recorded offset the topic no longer holds (retention let it go
  before this table read it), or offsets let go while a run reads them, fail the run, saying how
  many: it would otherwise skip them. Its JSON error's `kind` is `position_lost`: running again
  fails the same way, and only reading the source again mends the table (for a table `sync`
  keeps, a resync). So does a recorded offset past a partition's end (the topic was made again
  under its name, or its log cut back), as a `source` error. Nothing of the run is committed.
  A lost position met while the table's own position moved (another run of the table committed
  meanwhile) is a `conflict` (exit 75) instead, to run again.
- **A run with no row.** If its position did not move either, it commits nothing, says
  `nothing new` and exits 0. If it moved, past tombstones, transaction markers or an aborted
  transaction, it commits an empty snapshot that records the new position, in the table's own
  columns, so those offsets are never read again, and retention letting them go is no hole.
  A table not yet made, with no `columns` to make it in, records nothing on such a run: its
  next run reads those offsets again, and that is all it costs (`start: latest`, which would
  lose its starting point, is refused there instead).
- **`--source-hosts`** is asked of every broker the run connects to: the bootstrap list, and
  each broker and coordinator the cluster names for itself; and of `registry`'s host.
- **What a run reports of the topic.** Once a run has committed, it reads where the topic
  stands, and reports it in a `feed:` line and in `--summary-json`'s `sync` object, a run with
  nothing new included:
  - `state`: `level` when the run read every record the topic held when it began, and rejected
    none; `catching-up` when it stopped at a bound with records left, or rejected some.
    Records that arrive while a run reads are the next run's: they show as lag, not as the
    state.
  - `follow.position` and `follow.head`: the offsets the table reached, and each partition's
    end now.
  - `lag.records`: the offsets between the two, so a transaction's marker or an aborted record
    counts too (an upper bound on the records); `lag.seconds`: the age of the oldest record not
    read, by its timestamp, 0 when none waits.
  - `capture.age_seconds`: the age of the newest record the topic holds. A capture that has
    stopped leaves nothing waiting, so its lag reads 0; this is what grows.
  - `headroom.seconds.retention`: the topic's `retention.ms` less the lag. Below zero, the
    topic may already have let go of a record the table has not read, and the next run fails
    on the hole. Absent (`headroom.seconds` is `{}`) for a topic kept for good
    (`retention.ms: -1`) or compacted only, when the lag's age is not known, and where the
    table's offset in a partition is already below what the topic holds: retention let go of
    records the table never had, there is no headroom left to report, and the next run fails
    on them.
  - Ages are by the records' timestamps in Kafka (the producer's `CreateTime` by default, or
    the broker's under `LogAppendTime`; neither is when an upstream change was made) against
    this machine's clock; a timestamp ahead of it is age 0. A value the topic cannot give is
    null, never 0: the times and `retention.ms` are each left unknown, with a warning, when the
    cluster will not say (a principal that may read the topic but not describe its settings),
    and the counts are still reported. The newest record is looked for in the last 32,768
    offsets of each partition; past a tail of aborted transactions that long, its age is
    unknown. Neither look reads past the end it sampled, however much arrives meanwhile.
  - `--metrics-file` writes the same as `shapeshift_sync_state{state}` (1 for the state the
    table is in), `shapeshift_sync_lag_seconds`, `shapeshift_sync_lag_records`,
    `shapeshift_sync_capture_age_seconds` and `shapeshift_sync_headroom_seconds{budget}`, and
    the console's `/metrics` the same by dataset.
  - Reading where the topic stands takes two offset lookups a partition and a small read or
    two (more where a long aborted transaction ends the partition), and the topic's
    settings once. If the offsets cannot be read, the run has committed already: it warns,
    and reports no `sync` at all.
- **Upgrading and going back.** A table this build has written records its Kafka position as
  `{"at": {"offsets": {…}, "turn": p}}`. This build reads the plain offset map of earlier
  builds, but an earlier build cannot read the new shape and refuses the run (`a Kafka position
  this build cannot read`): upgrade every writer of a table before its next run, and do not
  roll a table's writer back once this build has committed to it.
- **Credentials go only under TLS.** `sasl` without `tls` is refused, unless
  `--insecure-source` is given: `plain` would send the password as it is. With SCRAM the
  password itself never crosses the wire, and the server proves it knows it too, but the
  records still do in the clear. A wrong password fails the run with the broker's
  `SASL_AUTHENTICATION_FAILED`; an error names a variable, never its value.
- **In the console** (`serve --allow-sources`), as for every pulled source: `sasl`'s variables
  must be named `SHAPESHIFT_…` (or given with `--allow-env`), and a set one goes only to the
  brokers `--source-hosts` lists, each broker the cluster names checked against it; and a
  `tls.ca_file` or a registry's `ca_file`, as any file a pulled spec names, must be in the
  console's data dir or a directory `--allow-file` names (shapeshift-serve's README).
- **Every codec a producer writes is read**: none, gzip, snappy, lz4 and zstd, each in pure Rust
  (the lean binary and the `kafka` build link no C codec). A batch is inflated to 256 MiB at
  most: a larger one fails the run, as does one its codec cannot read, rather than be read as
  empty. A zstd frame whose header asks for a window past 128 MiB (the most any zstd level
  writes; the decoder would hold that much before handing out a byte) is refused from its
  header, before it inflates.
- **Not yet:** mutual TLS (a client certificate), OAUTHBEARER and AWS IAM. A record's headers as
  fields.

### 2.10 `source.log` (a log of sealed segments)

*In a build with the `log` feature (`--features log`).* A log is a directory of **segments**:
files of records, one JSON object a line, each named by the sequence numbers of its first record
and of the record after its last (`00000000000000000000-00000000000000000250.jsonl` holds
records 0 to 249). A console's connector made with `log: true` writes one
(`<data>/spool/<connector>/log`, shapeshift-serve's README): each sealed spool is renamed into it
whole, numbered on from where the log ends, and never changed afterwards. A run reads from the
position its table records, the sequence number of the next record, to the log's end or a
bound, and commits the rows and that position in one snapshot (`shapeshift.source.log`). It is a
feed, as a topic is: a run at the log's end reads nothing and commits nothing.

```yaml
source:
  log:
    path: /var/lib/shapeshift/spool/orders/log
    retain: 7d          # prune what the table has passed, once it is this old
changes: { op: op, insert: [c], update: [u], delete: [d], row: row, order_by: [change_seq] }
columns:
  - { name: id, type: int64, required: true }
  - { name: status, type: string }
  - { name: change_seq, type: int64, from: $.seq }
output: { format: iceberg, path: orders, merge_on: [id] }
```

| Field | Type | Default | Meaning |
|---|---|---|---|
| `path` | string | *(required)* | The log's directory, or (in a build with `--features object_store` too) its prefix in an object store: `s3://`, `gs://`, `az://` or `file://`, with the store's credentials from the standard `AWS_*`, `GOOGLE_*` and `AZURE_*` variables. |
| `retain` | duration (`7d`, `12h`) | *(none: keep every segment)* | Once a run has committed, the segments its position has passed whose newest record is at least this old are deleted. Without it a connector's log grows until its `log_max_bytes` (1 GiB by default), and then its posts are refused (`503`) until it is pruned. A segment's age is from the time its store gives it (to the second on S3), and one whose time is the prune's own or after is not old, so with `retain` 0 the newest segments sealed may wait for the next run. |

- **A log in an object store** (the shared log): the machine whose connector writes it and the one
  that reads it need not be the same. The same files under a prefix: `log.json` and every segment
  are put once with a conditional create (`If-None-Match: *` on S3), so neither is ever replaced,
  and a second writer's segment of the same name is refused. A run reads a segment in ranged reads
  of 8 MiB, never whole, and checks the log's id at its start and its end; segments in a store are
  never replaced, so there is no directory to hold open. A prune deletes passed segments as on a
  disk. A connector seals into one with `log_url`, under a prefix its console was started with
  (`serve --log-urls`; shapeshift-serve's README); each segment is put whole, so it is at most 256
  MiB. **One writer per log:** a second writer numbering from the same head with another count would
  put overlapping segments, which every reader then refuses as damage, so the writer claims the log
  once (`writer.json`, put with a conditional create) and a console that is not its writer seals
  nothing into it. Each seal checks the claim and never makes it again: a claim removed by hand
  stops its writer. The check comes just before the put, after the spool is taken, so nothing
  posted after the claim was removed is put. The store must honour conditional creates (S3, GCS,
  Azure and `file://` do; some S3-compatible stores do not). Before a writer claims a log, it puts
  a key of its own twice and removes it: a store that takes the second put, as one that ignores
  `If-None-Match` does, is refused then, saying so, and nothing is sealed into it.
- **A change feed or an append.** With `changes:` the records are applied as any change feed is
  (§5b), merged on `merge_on`; without, each run appends what is new. Either way each record
  lands once: the position moves with the rows, in one commit.
- **The log's id.** `log.json` holds an id made with the log, recorded beside the position
  (`"of": "log <id>"`). A table never reads on in another log, nor in one made again at the same
  path (its records are numbered from 0 again): that run is refused. (Where a log cannot be
  listed through its held directory, one put at its path and taken away again during a run is
  not caught: one log per run, below.)
- **One log per run.** A run pins the log as it opens it, and reads its id, its segments and their
  records in what it pinned. On a disk (Linux, Android, macOS, iOS, FreeBSD) the directory is held
  open and listed and read through it, so a directory put at the path meanwhile, even one taken away
  again before the run looks, is never listed, read or taken for the log's head (`sync verify`'s
  mark and a rebuild's start included). On another Unix it is listed at its path and refused if
  another directory is there once listed, which does not catch one put there and taken away again in
  between; elsewhere, nothing is checked. A segment is a regular file: a directory or a link named
  as one is refused, and the log is not read until it is put back as a file (left out, it could
  make the log seem to end before it does). In an object store there is nothing to hold:
  the log's id is read again after its listing, and a log made again at its URL meanwhile is
  refused. One taken away and put back between those two reads cannot be told from one never moved,
  so give a log made again a URL of its own rather than reusing one a table follows.
- **What fails a run.** A record missing between the position and the log's end (a segment deleted
  or lost, before the run or while it read), naming the records; a position past the log's end; a
  table with no position reading a log whose first records were pruned; a segment that holds more or
  fewer records than its name says (the newest included, once read to its end), or a line that is
  not a JSON object. Nothing is written, and nothing is skipped. The first three are a lost position
  (the summary's `error.kind: position_lost`, as for a topic whose retention let go of records the
  table never read): running again fails the same way, and the table is mended only by reading its
  source again (for a table `sync` keeps, a resync). Unless the table's own position moved while the
  run read: another run of the table committed and pruned behind where this one started, and the run
  is a conflict (`error.kind: conflict`, exit 75), to run again. One writer seals a log: run one
  console per data directory. A seal puts a segment in whole. On Unix it is a hard link, then the
  old name removed, and never over a segment there already: a second writer's seal of the same name
  is refused, and two that overlap fail the run that reads them, so neither loses records without a
  word. Elsewhere, or on a file system without hard links, it is a rename after looking, which a
  writer racing it could still replace.
- **A new table on an empty log** records position 0 with the log's id on its first run (with
  declared `columns`; with none there is nothing to commit yet), so it is that log's from the
  start.
- **Prune** (`retain`). Apply first, delete after: a segment goes only once the committed position
  is past its last record and its newest record is older than `retain`. The position is the one the
  table records, read after the run commits, and is used only while the log at `path` is the one it
  names (a log made again there numbers other records). The newest segment is always kept (it
  carries the log's end). A prune follows the one table that reads the log: a second table reading
  the same log would find records missing, and fail. A prune that fails is said, and the run,
  committed already, succeeds; the segments it deleted before failing are counted all the same. A
  run that reads nothing new prunes too (segments age out once the table is caught up). What it
  deleted is in `--summary-json` (`source.pruned: {segments, bytes}`, and `held: {rebuild, at}` when
  a rebuild beside a synced table held it back, or `held: {error}` when one could not be read and
  nothing was pruned, §5c) and in the text summary (`log: pruned N segment(s), …`). A segment's age
  is its file's modification time, when its newest record arrived: a log copied or restored with new
  times is pruned later, never sooner, and a segment whose time cannot be read is kept.
- **Bounds.** `--max-records` bounds the records, `--max-pages` the segments opened, and
  `--max-wait` the time; the next run goes on from where one stopped. A run lands at least one
  record before its time is up (`--max-records 0` lands none, as for every source). A run that
  starts inside a segment reads its lines before the position again, as bytes (not decoded or
  parsed): keep `--max-records` in proportion to the connector's `flush_bytes`.
  `--insecure-source` and `--source-hosts` are refused: a log is read from this machine's disk, or
  from its object store with the store's own credentials (a sync step takes them for its seed,
  which reads its database over the network: §5c). So is `output.overwrite: partitions`, as for
  every pulled source: a run holds only what is new. The console reads no log: a spec of its with
  `source.log` is refused.
- **Lag.** The report's `sync` block counts the records past the position; a segment knows when
  its newest record arrived, not its oldest, so the lag in time is not given.
- **Retries across a restart.** A post's id (`Idempotency-Key`, `ce-id` or `x-dagron-event-id`,
  with its body) is written to the connector's post journal before its records, with where they
  go in the spool, so a post retried after the console restarts is taken once (the last 4096 per
  connector). A post the console was writing when it stopped, never acknowledged, is cut back
  whole when it starts: the producer sends it again, and it lands once, named or not. A spool
  cut short outside the console, ending before the last post began, has lost posts it
  acknowledged: those it no longer holds are forgotten, so their retries are taken, the journal
  as it was kept beside it first (`posts.jsonl.<ms>.bak`).
- **Signed posts.** A connector given a signing secret (`POST /api/connector/webhook`, shown
  once) takes a post with no token signed as Standard Webhooks sign one: `webhook-signature`
  holds `v1,` and the base64 HMAC-SHA256, under the secret's key (the base64 after `whsec_`), of
  `<webhook-id>.<webhook-timestamp>.<body>`, the timestamp within five minutes of the console's
  clock. That is what Debezium Server's HTTP sink sends with
  `authentication.type=standard-webhooks`, so it posts a database's changes straight to a
  connector, one change a post (`examples/changes/log/`). A signed post is named by its
  `webhook-id` for its retries, remembered for ten minutes whatever the count (as long as a copy
  of it could still be taken), up to 262,144 a connector (past that the oldest go sooner, said in
  the console's log with how many). Each kept id takes about 300 bytes (an estimate: a
  signed id, its `webhook-id` and its body's hash some 110 bytes, held in a queue and a set),
  so a connector at that cap holds some 75 MiB of them. A post that carries a token is held to the token.

## 3. Logical types

The closed set of logical types. Each maps cleanly onto Arrow and, downstream, onto both Parquet
and the Iceberg type system. The last three are narrower types another engine's tables often have
(Flink's `INT`, `FLOAT` and `TIMESTAMP_LTZ`): declare one to append or merge into a column of that
type. Inference never picks them.

| Logical (`type:`) | Arrow physical | Iceberg type | Notes |
|---|---|---|---|
| `bool` | `Boolean` | `boolean` | JSON `true`/`false` only. |
| `int64` | `Int64` | `long` | 64-bit signed integer. |
| `float64` | `Float64` | `double` | IEEE-754 double. |
| `string` | `Utf8` | `string` | UTF-8 text. Scalars stringify; arrays/objects do **not** (use `json`). |
| `date` | `Date32` | `date` | Days since the Unix epoch (1970-01-01), no zone. |
| `timestamp` | `Timestamp(µs, no zone)` | `timestamp` | Microseconds since the epoch, zone-less (Iceberg `timestamp`, **not** `timestamptz`: for that, `timestamptz` below). |
| `json` | `Utf8` | `string` | Lossless escape hatch: any nested value is preserved as a compact JSON-encoded string. Never fails coercion. |
| `binary` | `Binary` | `binary` | Bytes as they are. A value arrives as a **base64** string (standard alphabet, padded), as Avro `bytes` and Parquet binary already do, and lands decoded: every byte value, invalid UTF-8 included. JSON `null` is null; `""` is zero bytes. Anything else fails coercion. Never inferred: declare it. Not a merge key, not a partition column, and only `not_null` and `unique` among the quality rules. |
| `int32` | `Int32` | `int` | 32-bit signed integer. Read as `int64` is; a value outside −2³¹…2³¹−1 fails coercion. A merge key and a change's version, as `int64` is. |
| `float32` | `Float32` | `float` | IEEE-754 single. Read as `float64` is, then rounded to the nearest `float`; a finite value that would round to an infinity fails coercion, and one too small for a `float` is its nearest, a subnormal or zero. Not a merge key, as `float64` is not. |
| `timestamptz` | `Timestamp(µs, "UTC")` | `timestamptz` | Microseconds since the epoch, an instant. Read as `timestamp` is: an offset is applied, and a value with none is UTC. A merge key, a change's version and an event time, as `timestamp` is. |

---

## 4. Coercion rules

Coercion runs **after** the optional transform, on the selected JSON value, targeting the column's
logical type. A missing path or a JSON `null` (or a transform that produced `null`) is treated as
**null** and never reaches coercion — its handling is governed by the reject policy (§8). A value
that is present but cannot be represented in the target type is a **coercion failure** (also §8).

| Target | Accepts | Result / failure |
|---|---|---|
| `bool` | JSON bool | `true`/`false`. Anything else fails. |
| `int64` | JSON number; numeric string | Integer number → i64. Integral float (`fract == 0`, finite) → i64. Non-integer float (e.g. `3.5`) fails. Numeric string (`"42"`) parses to i64; a non-integer string fails. Non-numeric types fail. |
| `float64` | JSON number; numeric string | Number → f64. Numeric string (`"3.14"`) parses to f64. Non-numeric string / other types fail. |
| `string` | string, bool, number | String kept as-is; bool → `"true"`/`"false"`; number → its JSON text. Array/object **fail** (message points you to `json`). |
| `date` | date string; integer | `YYYY-MM-DD`, or the date part of an RFC3339 string → epoch-days. A bare integer is read as **epoch-days** (Date32 range). Other shapes fail. |
| `timestamp` | timestamp string; integer | RFC3339 (offset required), or a zone-less `YYYY-MM-DDThh:mm:ss[.fff]` read as **UTC** → epoch-microseconds. A bare integer is read as **epoch-milliseconds** (×1000 → µs). Other shapes fail. |
| `int32` | as `int64` | As `int64`, then a value outside the 32-bit range fails (`number 2147483648 out of int32 range`). |
| `float32` | as `float64` | As `float64`, then rounded to the nearest `float`, the value written and the one quality rules judge (a rule's bound is rounded the same way): `0.1000000016` is `0.1`'s `float`, in a `range` with `max: 0.1`, and one value with `0.1` to `unique`. A finite value that would round to an infinity fails (`out of float32 range`); one too small for a `float` (`1e-50`) is its nearest, `0`, as a value too fine for a `float64` is. |
| `timestamptz` | as `timestamp` | As `timestamp`; the column is labelled UTC, so a reader reads the instant. |
| `json` | any value | String kept as-is; any other value → compact JSON text. **Never fails.** |

Notes:
- `int64` from an integral float means `10.0` coerces but `10.5` fails.
- Integer `date` = epoch-days; integer `timestamp` = epoch-milliseconds. These are deliberately
  different units — dates are day-granular, timestamps are millisecond-granular in common JSON.
- `timestamp` is zone-less throughout; an offset in the input is applied to reach UTC, then the
  zone is dropped.

---

## 5. Transforms

A transform is a pure `value → value` rewrite applied to the selected field **before** coercion.
Every transform is **total**: a value of a type it does not apply to passes through unchanged — a
genuine mismatch surfaces later in coercion, not here. Temporal parsing is *not* a transform; it is
driven by the target `date`/`timestamp` type in coercion (§4), which keeps the transform set small
and orthogonal. The `epoch_*` transforms only say what unit a count is in: they give coercion the
instant as RFC 3339 text, which a `timestamp`, `timestamptz` or `date` column reads.

| `transform:` | Effect | Example input → output |
|---|---|---|
| `lowercase` | Lowercase a string; non-strings unchanged | `"PRO"` → `"pro"` ; `42` → `42` |
| `uppercase` | Uppercase a string; non-strings unchanged | `"pro"` → `"PRO"` |
| `trim` | Trim leading/trailing whitespace from a string | `"  ada  "` → `"ada"` |
| `json_encode` | Serialize a composite value to compact JSON text; an existing scalar string is left as-is (not re-quoted) | `{"a":1}` → `"{\"a\":1}"` ; `["x","y"]` → `"[\"x\",\"y\"]"` ; `"hi"` → `"hi"` |
| `to_string` | Stringify a scalar: numbers/bools → their JSON text, strings unchanged, `null` stays `null`, composites → JSON text | `42` → `"42"` ; `true` → `"true"` ; `null` → `null` |
| `dollars_to_cents` | Multiply a number by 100 and round to the nearest integer (dollars → integer cents); non-numbers unchanged | `12.50` → `1250` ; `3` → `300` ; `-4.2` → `-420` |
| `abs` | Absolute value of a number (int stays int, float stays float); non-numbers unchanged | `-4` → `4` ; `-3.5` → `3.5` |
| `empty_to_null` | An empty string becomes `null` (so a `required` check can fire, a `default` fills it, or the cell writes null instead of `""`); everything else unchanged | `""` → `null` ; `"x"` → `"x"` |
| `epoch_s` | A count of **seconds** since 1970-01-01T00:00:00Z, as the instant it is: RFC 3339 text in UTC, with 0, 3, 6 or 9 digits of fraction, the fewest that hold it. A number, or a string holding one (as CSV, TSV and XML give one: an optional sign, digits, an optional fraction); a fraction counts in the same unit. A string is read exactly, to a nanosecond (digits finer than that go to the earlier nanosecond, before the epoch too), and as it is: one with spaces around it passes through, as an `int64` column refuses `" 12"`; a number with a fraction is read exactly by the digits it prints as (the shortest decimal that names its float), so as written down to the microsecond at today's counts of seconds (write a finer count as a string, or as an integer of a finer unit). Anything else passes through unchanged. A count outside the years 1 to 9999 becomes its own text, which no `timestamp` or `date` column reads (left a number, coercion would read it as milliseconds) | `1700000000` → `"2023-11-14T22:13:20Z"` ; `"1700000000.25"` → `"2023-11-14T22:13:20.250Z"` ; `-1` → `"1969-12-31T23:59:59Z"` ; `253402300800` → `"253402300800"` |
| `epoch_ms` | As `epoch_s`, for a count of **milliseconds** | `1700000000123` → `"2023-11-14T22:13:20.123Z"` |
| `epoch_us` | As `epoch_s`, for a count of **microseconds** | `1700000000123456` → `"2023-11-14T22:13:20.123456Z"` |
| `epoch_ns` | As `epoch_s`, for a count of **nanoseconds** | `1700000000123456789` → `"2023-11-14T22:13:20.123456789Z"` |

An `epoch_*` transform's instant is read by the column as any RFC 3339 text is (§4): a
`timestamp` or `timestamptz` holds microseconds, so a finer fraction (`epoch_ns`'s last three
digits) is dropped toward the earlier microsecond, and a `date` holds the instant's UTC day
(`-1` under `epoch_s` is `1969-12-31`). An integer under a `timestamp` column with no transform is
still read as milliseconds.

Pattern: to keep a nested object/array losslessly, either set `type: json` (coercion stringifies it
for you) or apply `transform: json_encode` and use `type: string` — both yield the same JSON text.

---

## 5a. Catalog credentials

A REST catalog that asks for credentials gets them from the **environment**, never from the
spec: a spec is meant to be committed, and a credential in it would be too.

| Variable | Meaning |
|---|---|
| `SHAPESHIFT_CATALOG_TOKEN` | A bearer token, sent as is with every catalog request. |
| `SHAPESHIFT_CATALOG_CREDENTIAL` | OAuth2 client credentials, `client_id:client_secret` (or a secret alone), exchanged for a bearer token with the `client_credentials` grant. The token is fetched again once nine tenths of the life the endpoint gives it (`expires_in`, a number or a numeric string) have passed, so a long run never sends one past it; a token issued without `expires_in` is kept for the run. |
| `SHAPESHIFT_CATALOG_OAUTH2_SERVER_URI` | The token endpoint, when it is not the catalog's own `{uri}/v1/oauth/tokens` (an identity provider in front of the catalog). With a credential only. |
| `SHAPESHIFT_CATALOG_SCOPE` | The scope asked for; default `catalog`, as Iceberg's own clients ask. Polaris wants `PRINCIPAL_ROLE:ALL`. With a credential only. |
| `SHAPESHIFT_CATALOG_LOCATIONS` | Where the catalog's tables may be: the URLs of directories, separated by commas (`s3://lake/warehouse,s3://lake/staging`). Unset, the catalog is trusted with the place; set to nothing (empty, or only commas), it is refused. See below. |

- Setting both a token and a credential, or a token endpoint or scope without a credential, is
  refused before any request is made.
- The system's CA certificates must be installed (or `SSL_CERT_FILE` pointed at a PEM bundle):
  the HTTP client checks TLS against them, and without any it cannot start, so every catalog and
  object-store call fails, plain http included, with an error that names the missing
  certificates and what to do.
- No variable set means no credentials, which is what a catalog that asks for none (Iceberg's
  reference fixture) wants. A catalog that answers 401 or 403 is reported with which variable
  to set, or that the one set was refused.
- A catalog URI or token endpoint carrying credentials (`user:password@host`) is refused: URIs
  are printed in errors.
- A token or secret never appears in an error, a log line or `--summary-json`. A token
  endpoint's refusal is reported by its status and, when it is one of RFC 6749's, its error code
  (`invalid_client`); nothing else the endpoint wrote is shown, since it may echo the request.
- Credentials are not sent over plain `http://` to a host other than this machine: such a
  catalog or token endpoint is refused before any request. OAuth 2.0 requires TLS at the token
  endpoint. The insecure mode, `--insecure-catalog` on the command line of one run, allows it for
  a network trusted on its own terms (a compose network), and the run logs a warning; nothing in
  the environment or a spec turns it on. Without credentials, plain http is fine (Iceberg's
  reference fixture).
- A catalog or token endpoint on this machine is never reached through a proxy, whatever
  `HTTP_PROXY` / `NO_PROXY` say: no proxy can reach it, and the token would cross the network
  to the proxy in the clear. Other hosts follow the usual proxy variables. The token request never
  follows a redirect, since its body carries the secret; a catalog request that does follow one
  to another host drops the token, as `reqwest` does for any cross-host redirect.
- Object-store credentials for the table's files are separate: the same `AWS_*` / GCS / Azure
  environment as an object-store `--output`. The catalog does not vend them.
- The catalog says where a table is (its `location`), and a run writes the table's files there
  with these credentials. It deletes only what it wrote there, and an expiry deletes only files
  under the location (one an expired snapshot names elsewhere is left, and counted as
  `files_outside_table`). It reads the files the table's metadata names (manifest lists,
  manifests, data and delete files) from the store the location is in, wherever in that store
  the metadata puts them. With `SHAPESHIFT_CATALOG_LOCATIONS` set, a table whose location is
  under none of the places it names is refused when it is loaded or made, before anything of it
  is read, written or deleted. This holds for every command that reaches a catalog: a write, a
  compaction, an expiry, a `check`, a resync's rebuild and adoption, and the prune over a log.
  - **Matching.** A place matches a location that is the same directory or lies under it, both
    read as the store opens them: the same store, bucket and container, and the place's path a
    prefix of the location's, part by part, once each is resolved and decoded. So `file:///x`
    and `file:/x` are one, and `…/wh/%2e%2e/etc` (or `…/wh/..\etc` in a `file:` URL) is
    `…/etc`, under no place `…/wh`. A location that does not read so (a path the store refuses,
    a part with a `\`, a query or a fragment, a `file:` URL with a host) matches none. A
    `file:` place is matched by its path as written, not by where a symbolic link under it
    leads.
  - **What a place may be.** A place must be the URL of a directory in a store (`s3://`, `gs://`,
    `az://`, `file:/`), written as it is meant: one with a `.` or `..` part, or a `%2e`, `%2f` or
    `%5c` in one, is refused. A bucket or container on its own is a place (`s3://lake`: every
    table in that bucket, a broad one); a store with none named (`s3://`) and the root of this
    machine (`file:/`) are not, nor is a `file:` URL with a host. Naming anything else, or
    setting the variable to nothing, is refused before any request.
  - **A table the catalog makes elsewhere.** The refusal comes once the catalog has made the
    table, with nothing written to it: it stays in the catalog, and the error says to drop it or
    give it a location under a place. When the create's answer says nothing of the table (it was
    lost, or another writer made the table first), the table is loaded and may be another
    writer's: empty, the error says to drop it only if nothing else uses it; holding data, it
    says the table is left as it is.
  - **What it bounds, and what it does not.** A catalog that can give a table any location
    otherwise points this machine's credentials at whatever they reach, to write and delete
    there. The places bound the location, and with it where a run writes and what it deletes.
    They do not bound what it reads: a table under a place can still name files elsewhere in
    the same store, and a run reads them. Store credentials scoped to the catalog's warehouse
    bound reads as well, in the store itself.

---

## 5b. Change feeds (`changes:`)

A feed of changes says more than a row: what happened to it. `changes:` reads that, and
`output.apply` says what the table keeps.

```yaml
changes:
  op: op                       # the field that says what happened
  insert: [c, r]               # the values of `op` that mean each kind
  update: [u]
  delete: [d]
  row: after                   # where the row is; absent: the record itself
  key_from: before             # where a delete's key is; absent or null: `row`
  order_by: [ts]               # output columns that version a change
output:
  format: iceberg
  path: warehouse/orders
  merge_on: [id]
  apply: upsert                # the default; or changelog
columns:
  - { name: id, type: int64 }
  - { name: status, type: string }
  - { name: ts, type: int64, from: $.source.ts_ms }
```

**Reading a change.**

- `op` is read from the record. Its value is matched against the four lists (a string, a number or
  a boolean: `delete: [true]` on an `is_deleted` field works). A record with no `op`, or an `op` in
  no list, is a reject. A value in `skip` is counted (`rows.skipped`) and otherwise ignored.
- Columns read their `from` paths against the **row**: `row`, or the record when `row` is not
  set. A path that starts with `$` reads the **whole record** instead, which is how a version
  or a timestamp that lives in the envelope (`$.source.ts_ms`) becomes a column.
- A delete reads its key from `key_from` when that is present and not null, else from the row.
  In `apply: upsert`, a delete whose key is null or missing is a reject: a delete that matches
  nothing by accident is refused.
- With `row`, schema drift (§7) is checked on the row, not the envelope; inference samples the
  rows too.

**`apply: upsert`** (needs `merge_on`). The table holds the current state. An insert or update
upserts on the key; a delete removes the key's live row (a position delete) and writes nothing.
Within one run, each key's winning change is its last one, or with `order_by` its newest.

**`order_by`** names output columns (`int64`, `int32`, `date`, `timestamp`, `timestamptz` or
`string`, compared left to right; a string compares by its bytes, so zero-pad numbers) that are written to the table like
any column, since a later run compares with them:

- within a run, the change with the greatest version wins; on a tie, the later arrival;
- against the table, a change applies only if it is **newer than the key's live row**. One as
  new or older is **stale** (`rows.stale`) and the table keeps its row, so a feed replayed
  after a failure changes nothing;
- a change with a null version is a reject;
- with `key_from`, or with `preset: flink-cdc`, the version must be read from the envelope
  (`from: $.…`): a delete's `key_from` (or a Flink `-D`'s row) is the row before it changed,
  whose version is the live row's own, so a version read from it would make every delete
  stale. Such a spec is refused. A Kafka record's offset (`source.kafka.metadata`, §2.9) is a
  version from the envelope;
- the snapshot records the order (`shapeshift.changes.order-by`), and every later shapeshift
  write carries it forward (an append, a compaction), so expiring old snapshots keeps it. A
  later merge that orders changes another way, or not at all, or that is a plain `merge_on`, is
  refused. (A write by another engine records nothing: if every snapshot since the order was
  recorded comes from another engine and the one that recorded it is expired, the guard has
  nothing left to read.)

Without `order_by`, changes apply in arrival order, which is right only for a feed that is
already in order.

**Tombstones.** With `order_by`, a delete is remembered once its row is gone: the key and the
version that deleted it. A later change for that key that is not newer than its tombstone is
stale too, so a late update, or a replay of the feed, does not bring a deleted row back. A
newer change re-creates the row and retires the tombstone; a delete of a key the table never
had is remembered all the same.

- They are kept for `changes.tombstone_retention` (a duration: `7d`, `36h`; default 7 days,
  at least `1h`) and let go after it. The window counts from the merge that applied the delete,
  which stamps it seconds before its commit. A change that arrives later than that for a key deleted before it
  brings the key back: set the retention longer than the feed's worst delay.
- They live in one file under `metadata/`, about 27 bytes a tombstone (an Iceberg Puffin file,
  blob type `shapeshift-tombstones-v2`: the tombstones in 64 runs by a hash of the key, each
  sorted by key, which a merge rewrites by streaming and copies unchanged where it changes
  nothing),
  named by every snapshot's summary (`shapeshift.tombstones`) and
  in the table's `statistics` list, which keeps it for other engines' orphan-file cleanup and
  for `relocate`; a reader that follows the Puffin spec skips a blob type it does not know
  (PyIceberg 0.12 does not: it refuses the table's `statistics` list over it). Every shapeshift write
  names it again (appends and compactions included), and `expire` deletes a tombstone file
  only when no snapshot it keeps names it, in its summary or its `statistics` entry (so an
  engine's `ANALYZE` that replaces the entry does not lose the file). `expire` also keeps every
  snapshot from the current one back to the nearest that records the change-feed state, so
  another engine's writes on top cannot cut the table off from its tombstones. (Another
  engine's own expiry can; run expiry with shapeshift on a change-feed table.) Through a REST catalog it goes as `set-statistics`,
  and an expiry removes the expired snapshots' entries (`remove-statistics`).
- A merge that cannot read the table's tombstone file, or one written for another key or
  order, is refused, as is a merge without `order_by` into a table that has tombstones.
- A tombstone file of 0.6 (`shapeshift-tombstones-v1`) is read as it is, and the next merge
  that changes the tombstones writes it as `v2`. A 0.6 merge refuses a `v2` file (it finds no
  `v1` blob), and a merge of this build refuses a newer version than `v2`, saying a newer
  build wrote it: upgrade every writer of a change-feed table together.
- The table records the format of this state (`shapeshift.changes.format`, `1`). A shapeshift
  that finds a newer format refuses to write the table at all.
- **shapeshift 0.5 does not know any of this.** A 0.5 merge into a table with tombstones
  ignores them and can bring deleted rows back, and nothing in the table can stop it: every
  writer of a change-feed table must be 0.6 or later.

**`apply: changelog`** keeps the history instead: every change is appended with a column
`_op` (`insert`, `update` or `delete`; a delete's row is read from `key_from`), nothing is
removed, and every run adds to the table rather than replacing it. It takes no `merge_on` and
no `order_by`, and needs `format: iceberg`.

**Presets.** A known feed needs only `preset:`. It fills in what the spec leaves out (anything
the spec sets itself wins), and adds the columns that version a change, unless the spec
declares columns of those names:

| Preset | Reads | Adds | Orders by |
|---|---|---|---|
| `debezium-postgres` | Debezium's envelope (the JSON converter with schemas off): `op` `c`/`r` insert, `u` update, `d` delete; `row: after`, `key_from: before` | `cdc_lsn` ← `$.source.lsn`, `cdc_ts_ms` ← `$.source.ts_ms` | `[cdc_lsn]` |
| `debezium-mysql` | the same envelope from MySQL | `cdc_file` ← `$.source.file`, `cdc_pos` ← `$.source.pos`, `cdc_row` ← `$.source.row`, `cdc_ts_ms` | `[cdc_file, cdc_pos, cdc_row]` |
| `flink-cdc` | Flink CDC's changelog JSON, `{data, op}`: `+I` insert, `+U` update, `-D` delete, `-U` skipped; `row: data` | nothing | arrival order. The feed carries no version, and a `-D` carries the row as it was, so a version read from the row would make every delete stale: `order_by` takes only a version from the envelope (`$…`), such as the record's Kafka offset (§2.9) |

A spec that sets an op list keeps it; each list it leaves empty takes the preset's.

The Debezium presets want the connector's `tombstones.on.delete: false` (a delete's key comes
from `before`).

**A value the capture did not send stops the run.** Postgres leaves a large (TOASTed) value out
of a change that did not touch it, and Debezium sends `__debezium_unavailable_value` in its place
(base64 or hex of it, for a binary column; inside the list, for an array). Written, it would
replace the value the table holds, so a change that holds it anywhere in its row (a column, an
array's element, a nested or undeclared field) fails the run, naming where, whatever `schema`
says, and the run commits nothing. This holds for any `changes:` feed, preset or not; a placeholder set with the
connector's `unavailable.value.placeholder` is not recognized. Give the source table
`ALTER TABLE … REPLICA IDENTITY FULL`, so that each change carries every value. Records already in
the feed still lack it: with `sync:`, resync the table (§5c); otherwise read on from after them.

What the presets' order assumes, stated:

- **Postgres:** a change's LSN. Writes to one key are serialized by the database, so their
  LSNs follow their commits.
- **MySQL:** the binlog file name, then the position, then the row within the event. File names
  compare as strings, which holds while the server keeps one basename and six-digit numbering;
  a changed `log_bin` basename, more than 999999 files, or a failover to another server (whose
  binlog positions are its own, GTID or not) breaks the order. After any of these, rebuild the
  table: apply a new snapshot and the stream after it to a new table. A snapshot applied to the
  old one changes no row a change has set (below).
- **Snapshot rows are older than every change.** A row the connector read from the table as it
  stood (`op: r`: the initial snapshot, and incremental snapshots) is not a change, and it
  takes the lowest version: `cdc_lsn` 0, or an empty `cdc_file` with `cdc_pos` and `cdc_row`
  0. Whatever order they arrive in, a change to a key wins over its snapshot row, and a
  snapshot row only fills a key no change has touched; one that arrives after its key's
  delete is refused by the delete's tombstone. So writes need not stop while a snapshot is
  taken. On Postgres they could not before: a transaction open across the snapshot commits
  after it with LSNs below the snapshot's, and its updates and deletes were stale against the
  snapshot rows (measured on a real feed, kept in `examples/changes/debezium/handoff/`). A spec that sets its own `order_by` gets the same
  rule: a snapshot row takes the lowest value of each column's type (0001-01-01 for a date or
  a timestamp). A table shows a snapshot row's version as that lowest value; the time it was
  read stays in `cdc_ts_ms`. A change versioned at exactly that lowest value in every
  `order_by` column would tie with a snapshot row, and lose: it is rejected instead, with the
  reason. No change from Postgres or MySQL carries it; a version of the spec's own can (an
  empty string). They are checked against real feeds from Postgres and MySQL, delivered out of
order, in `examples/changes/debezium/`. A Debezium `t` (truncate) is a reject.

**Counts.** The report and `--summary-json` add `changes` (inserts, updates, deletes, skipped),
`rows.deleted` (live rows a delete removed), `rows.stale` and `rows.skipped`, and the merge
report `keys_deleted`, `rows_deleted`, `changes_stale`, `order_by` and the tombstones written,
retired (a newer change re-created the key), trimmed (past the retention) and live.

A change feed runs from the command line in this release; the console refuses a spec with
`changes:`.

---

## 5c. Sync: seed and follow (`sync:`)

A table kept level with a database table, with no lock and no long transaction: the table's
changes are followed from a topic a capture writes (Debezium), or from a log a console's
connector seals them into (§2.10), and the rows the table already holds are read in chunks by
primary key, the **seed**. `shapeshift sync --spec orders.yaml` takes one bounded step of both:
the next seed chunk while chunks remain, then the feed drained (the dataset's `source.kafka` or
`source.log`), and commits the rows, the feed's position, the seed's position and the state in
one snapshot. Run it in a loop or from cron; nothing is kept between steps but the table.

```yaml
dataset: orders
source:
  kafka: { brokers: [kafka-0:9092], topic: pg.public.orders }   # the follow
changes: { preset: debezium-postgres }
sync:
  seed:
    postgres: { url: 'postgres://reader@db.example.com/shop', table: public.orders }
    chunk: 50000                 # rows a step reads of the seed (default 50,000)
  level_within: 5m               # optional: lag within which the table is `level`
  compact_after: 1000000         # optional: deletes before a step says `compaction_due`
  slot: { name: debezium }       # optional: the capture's replication slot, read each step
output: { format: iceberg, path: s3://lake/sales/orders, merge_on: [id] }
```

**Following a log** (`source: { log: { path: … } }` in place of `source.kafka`, in a build with
`--features log`): the capture posts its changes to a console connector made with `log: true`, and
the table follows the connector's log, on a disk or in an object store (§2.10). The rules below hold
as for a topic: the connector is made, and the capture posting to it, before the first step, as that
step reads the log from its first record. `source.log.retain` prunes what the table has passed. A
rebuild (`sync --into`, below) starts at the log's head, and prunes nothing of it: the log stays the
table's until the adoption. The table's own steps go on pruning meanwhile, but never what a rebuild
beside it (under its `resync/`, at any depth, in the same log) has yet to read: a prune keeps the
records from the lowest such rebuild's position on, and says so (`source.pruned.held`, and a note).
A rebuild is made beside the others, never inside one (over a log, `--into` and `--from` refuse
a directory inside another rebuild, and say to make it directly under `resync/`); the prune looks
into a rebuild too, past its own `data/` and `metadata/`, so one put inside another by hand is
kept for as well. An adopted one holds nothing, its clean-up finished or stopped short (its
marker names a snapshot the table has). One that cannot be read stops the prune whole, said as
`source.pruned.held.error`, and so does any directory under `resync/` that cannot be listed, or
more than 10,000 directories there: one not read may hold a rebuild. Keep `resync/` for rebuilds.
A table in an object store keeps its rebuilds one name deep (`<url>/resync/<name>`, the only place
`--into` makes one there), and its prune looks there alone, as it does on a disk otherwise. A store
keys a URL by its path, without a fragment (`#…`) or a query (`?…`): a table named with either
has its rebuild keyed elsewhere (with a `#`, on the table itself), so `--into` and `--from` refuse
it before anything is read or written there.
A rebuild's first step writes where it starts (the log's head as its source opens, in
`log-start.json` beside it) before it reads anything, and the table's prune keeps from there until
that step commits its position, which holds the prune from then on (its next step removes the
file, and so does `sync adopt` once the rebuild is the table's; one left beside an adopted rebuild
holds nothing). The start is written only where none is: one there already, another first step's, is
kept, as it holds what that step reads, and what any later one reads too (each opens after the start
is there, at a head no earlier). So a first attempt that stopped holds the prune at its head until a
step commits, not at a retry's. One that holds nothing of the log (part-written, as a step stopped
as it wrote it on a disk without links leaves it, or another log's, one made again at the same path)
is replaced by the next first step with a start at the log's first record, which holds every record
until a commit. Finding neither a commit nor a start, the prune reads the rebuild's commit again:
the start goes only once a commit names its position, so its two reads crossed that commit. It reads
the rebuilds' positions before the table's own, so an adoption landing between the two reads still
has the prune keep everything from the position it adopts. It reads the log's head, and takes the
time it tells a segment's age (`retain`) at, before it reads the rebuilds: a rebuild begun after
that read, which it does not see, opened at that head or further, and reads only segments sealed
since. The prune deletes nothing past that head, whatever the segments' times say: they are the
times the store reports, to the second on S3 (where a segment sealed after that time can read as
before it), by a clock that may differ from this machine's. A segment whose time reads at that time
or after is never old, even with `retain` 0; the head, not the times, keeps what a rebuild reads. A
head that cannot be read is a prune that fails (said, and the next run prunes). A rebuild that will
not be adopted holds the prune back until its directory is deleted. And a change made before the
hole may not be in the log yet: the capture may not have posted it, or the connector may hold it in
its spool. Sealed after the rebuild takes the head, it would be replayed over the seed and outrank
it, bringing back what the hole replaced. So, after the hole and before the rebuild's first step,
first confirm that the capture has posted every change made until then: a Debezium capture confirms
a change on its slot only after its post is answered, so the slot's `confirmed_flush_lsn`
(`pg_replication_slots`; `sync.slot` reports it, below) at or past `pg_current_wal_lsn()` read after
the hole says so (with its heartbeat where its tables can be quiet). Then flush the connector
(`POST /api/connector/flush`, or wait its `flush_seconds`), so that everything posted until then is
behind the head the rebuild starts at. Waiting `flush_seconds` without that position is not enough:
a capture that is behind posts an older change later. `sync verify` settles by a duration (below).

**Why a seed row cannot overwrite a change.** A seed row goes in as Debezium writes a read of its
own snapshot (`op: r`), and the preset gives it the lowest version (§5b). A change to its key
wins whichever arrives first, a tombstone refuses a seed row whose key was deleted, and a seed
row only fills a key no change has touched. So the seed needs no snapshot of its own:
- each chunk is a short read of its own, in the key's order, after the last key read;
- the seed can stop and resume at any chunk;
- nothing is held open between steps, so nothing holds back vacuum.

**The rules for the operator:**
1. **Start the capture first**, before the first step: a change made before the capture began
   and after its key's chunk was read would be in neither. With Debezium, run the connector
   stream-only (`snapshot.mode: no_data`) and let `sync` seed.
2. **Encode values as the seed reads them**, so a column coerces alike from both: Debezium's
   `decimal.handling.mode: string` (a numeric as text, as the Postgres source reads it), and its
   time types as ISO text or epoch milliseconds. A `date` reads epoch days as Debezium writes
   them.
3. **One table, one sync.** A step refuses a table whose seed was read from another table. The
   seed records the table it reads as Postgres names it: schema-qualified, in its database, on
   its server (the system identifier a primary and its physical replicas share, where the role
   may read `pg_control_system()`). Not the host or the role: after a failover to a replica, a
   new hostname or a rotated role, the seed reads on. It records its primary key too, each
   column with its type and collation: a key changed while the seed pages (other columns, the
   same in another order, or one that now compares otherwise, such as text under another
   collation) is refused, as where the seed stopped cannot be found in it. So is a position
   recorded without its key.

**The seed** reads `seed.postgres.table` by its primary key, of any type: composite, text (in
its collation), uuid, a timestamp. The key columns are compared as Postgres compares them (a
row comparison in their own types), so no value is compared outside the database. A table with
no primary key is refused. A key's values are recorded as text in one style whatever the
session's: UTC, ISO dates, Postgres intervals, and floats in full (`extra_float_digits = 3`).
`cursor`, `start`, `strict` and `lookback` do not apply to a seed.

**A seed from a standby** keeps the seed's load off the primary, and reads only once the standby
has replayed past where the capture started: a row read from it before then could be older
than any change the feed holds to correct it. Where the capture started is known from its
changes: the table records the lowest WAL position (`source.lsn`) of a change it has read
(`from_lsn` in `shapeshift.sync.seed`), and a step reads a chunk from a server in recovery
(`pg_is_in_recovery()`) only once its `pg_last_wal_replay_lsn()` is at or past it, read on the
connection that then reads the chunk, before its snapshot. Until then the seed waits and the
step follows its feed all the same: `sync.seed.waiting` says why. Until the table has read a
change, nothing says where the capture started, so a seed from a standby waits for the
feed's first change; for a table that seldom changes, seed from the primary, or have the
capture write a heartbeat into it. A primary is read at once. Name one standby: a name that
spreads connections over several may answer from two.

**A seed from MySQL** (a build with `--features mysql`): `seed.mysql` in place of
`seed.postgres`, named as `source.mysql` names a table (§2.7: its `url`, its password from
`SHAPESHIFT_MYSQL_PASSWORD`), and `changes.preset: debezium-mysql`, whose seed rows take the
lowest version as Postgres's do (§5b).

```yaml
changes: { preset: debezium-mysql }
sync:
  seed:
    mysql: { url: 'mysql://reader@db.example.com/shop', table: orders }   # or shop.orders
```

- **The key.** The table's primary key pages it, composite or not, each column compared by
  MySQL in its own type: integers (signed or unsigned, to 2^64), `DECIMAL`, `DATE`, `DATETIME`
  and `TIMESTAMP` (read in UTC, which no daylight-saving change makes go back), and text
  (`CHAR`, `VARCHAR`) in its character set and collation. Refused:
  - a key of another type (a float, `TIME`, a binary string, `ENUM`, `SET`, `BIT`, JSON), as it
    does not page exactly;
  - a key on a column's prefix (`PRIMARY KEY (name(8))`, as a `TEXT` key must be): its index
    cannot order the seed by the whole column, and each chunk would sort the rest of the table;
  - a table with no primary key, and one with a column named `__shapeshift_seed_key_0` (and
    on), which the read adds for each row's key;
  - a zero date in a date or datetime key (`0000-00-00`, or a zero month or day, which a server
    keeps where `NO_ZERO_DATE` or `NO_ZERO_IN_DATE` was off as it was written): MySQL casts it
    to NULL when it is bound back, so a seed could not read on from it. Refused as it is
    read.
- **The values** are read as `source.mysql` reads any row (§2.7). Encode the capture's as the
  seed reads them, as for Postgres (rule 2): Debezium's `decimal.handling.mode: string`, and its
  time types as ISO text or epoch milliseconds.
- **One table, one sync.** The seed records the table as its database and name
  (`system: mysql`), and its key, each column with its type and collation (a key changed while
  the seed pages is refused, as for Postgres). MySQL gives no identifier a server and its
  replicas share, so none is recorded: a failover reads on, but the feed's order does not hold
  across one (§5b), so rebuild the table after it (`sync --into`, below).
- **A replica** is checked as a Postgres standby is, against where the capture started, where
  the capture records GTIDs. A replica that has not yet applied where the capture started gives
  rows older than any change the feed holds, and a change made in between is in neither. Past
  that point a replica's lag is harmless: a change outranks the row it updated, and a delete's
  tombstone refuses the row it deleted (while the tombstone lasts,
  `changes.tombstone_retention`).
  - **Where the capture started** is the GTID of the first change the table reads with one
    (Debezium's `source.gtid`, written with `gtid_mode` ON; a snapshot's reads, `op: r`, may
    have none): `from_gtid` in `shapeshift.sync.seed`, kept once recorded. A feed gives one
    server's changes in its order, so the first is the earliest; were a later one read first,
    the seed would wait for a later point, never read a replica sooner.
  - **A server that looks like a replica** has `read_only` or `super_read_only` on (as a
    replica is set to be), or a row of `SHOW REPLICA STATUS` where the seed's user may run it
    (asked on the connection that reads the chunk; an error asking, other than a server
    without `super_read_only` such as MariaDB, fails the step). A primary is read at once.
    This sign is a guard, not a check: a replica that is not read-only, read by a user who may
    not run `SHOW REPLICA STATUS`, is not seen as one, and is read. Set replicas read-only, as
    is usual, or give the seed's user `REPLICATION CLIENT`.
  - **Such a server is read once it has applied every transaction of the capture's source
    through `from_gtid`** (`GTID_SUBSET('<source>:1-N', @@global.gtid_executed)`: all of them,
    so a replica applying in parallel with a gap is not taken for caught up; `<source>` is
    the server's UUID with the GTID's tag, if it has one), **and only where it applies its
    source's transactions in their order**: one applier (`replica_parallel_workers` 1), or
    `replica_preserve_commit_order` ON, MySQL's default since 8.0.27 (before 8.0.26, read
    under their old names, `slave_parallel_workers` and `slave_preserve_commit_order`).
    These are read as settings, not as the applier runs now. `replica_parallel_workers` takes
    effect at the next `START REPLICA`: set while the applier runs, it is read before the
    applier uses it. `replica_preserve_commit_order` can be changed only with the applier
    stopped, on every channel: `STOP REPLICA SQL_THREAD`, set it, then `START REPLICA
    SQL_THREAD` (`STOP SLAVE` and `START SLAVE` before 8.0.22). A source numbers each
    tag's transactions, and its untagged ones, apart, so a replica committing out of order
    could hold all of that set and lack an earlier transaction of another tag; in order, it
    holds every transaction before the last it applied. Until then the seed waits and the
    step follows its feed, as for a standby behind; `sync.seed.waiting` says through what, and
    a note on stderr. A replica that will never hold the whole set (one made from a copy whose
    `gtid_purged` left out the source's earliest transactions) waits for ever: check it, then
    set `from_replica`. Only the first change's source is checked: after a failover, or with
    more than one source writing, a replica can hold all of that source's transactions and
    lack another's. A failover breaks the feed's order anyway (§5b: rebuild the table after
    one).
  - **With nothing to check against**, it waits too: before the table's first change, with a
    capture that records no GTID (`gtid_mode` OFF) or one that is not a MySQL GTID (a
    MariaDB GTID is not), on a server with no `GTID_SUBSET` (MariaDB), or on a replica that
    does not keep its source's order (or whose applier's settings cannot be read). Each says
    which in `sync.seed.waiting`. Then `sync.seed.from_replica: true` reads it: set it once
    the replica has applied the source's binlog past where the capture started (`SHOW REPLICA
    STATUS`), or for a primary kept read-only. A replica only moves forward, so that holds for
    every chunk after; point the seed at another replica and check it again. With it set,
    nothing is checked. A Postgres seed refuses the setting: it checks its standby itself.
  - **Seed from the primary** to need none of this.
- **Verified as a Postgres seed's table is** (`sync verify`, below), with three differences:
  - **It settles by a duration or `none`.** There is no slot to settle by, so `--settle` must
    say one; a duration as long as the capture's lag at most.
  - **No row is counted `moved` by its version.** A MySQL read does not say where the source
    stood (its changes are versioned by binlog file and position, which no read of the table
    states): every difference is a candidate, read again by key and settled again. A row that
    changes throughout is told by the third read (**Confirmation**, below). `source_lsn` is null.
  - **The key it reads back** is of integers (either sign) or text (`CHAR`, `VARCHAR`, in its
    collation).
- **Does not apply:** `sync.slot`, a Postgres replication slot (refused). A MySQL capture reads
  the binlog, which the server keeps for `binlog_expire_logs_seconds`.

**States** (`shapeshift.sync.state` in the snapshot, and the report's `sync.state`):
- `seeding`: chunks remain;
- `level`: the step applied every change its feed held (or, with `level_within`, the lag left
  is within it) and rejected none;
- `catching-up`: otherwise.

**What a step reports**, beside §2.9's `sync` fields:
- `sync.seed.rows`: seed rows this step;
- `sync.seed.rows_total`: all so far;
- `sync.seed.remaining`: whether chunks remain;
- `sync.seed.waiting`: why the step read no chunk while chunks remain (a standby behind where
  the capture started), or null;
- `sync.deletes_since_compaction`: the deletes the table's current snapshot carries: the rows
  its merges removed since its last compaction (`total-position-deletes`), and the equality
  deletes another engine wrote, such as Flink's upsert mode (`total-equality-deletes`). Every
  step loads them, and every reader pays for them, until `shapeshift compact` rewrites them
  away;
- `sync.compaction_due`: whether they are at least `sync.compact_after` (default 1,000,000).
  Who runs `compact` is the operator's loop: from cron, or on this flag. A summary that does
  not count its equality deletes but counts delete files (`total-delete-files`) may hold some
  the count leaves out: the step says so on stderr, whichever report it prints. A step's merge
  and `compact` hold the equality deletes' keys within 512 MiB (§7b); past it, both are
  refused, until an engine that applies them in parts (Spark's `rewrite_data_files`) compacts
  the table. `total-equality-deletes` counts delete rows, not the distinct keys held (an
  upserted key is deleted again at every commit that writes it), so this count cannot tell
  when that is near. In an unpartitioned table every equality delete reaches every older file,
  so each compaction rewrites the whole table: compact such a table on a schedule its size
  allows, or partition it, so that a delete reaches its own partition only.

Both are left out, with a warning on stderr, when the table cannot be read back after the step
or its snapshot does not count its position deletes; a table with no snapshot yet carries 0.

**The capture's slot** (`sync.slot.name`, Debezium's `slot.name`). The one budget the feed cannot
show is the source's own log: a capture that stops leaves its slot keeping WAL on the primary
until the server's `max_slot_wal_keep_size`, and then the slot is lost and the capture cannot
resume. With `slot:`, each step reads the slot on the seed's server, as the seed's role, after
its commit (one query of `pg_replication_slots`, Postgres 13 or later), and reports
`sync.slot`:
- `name`, `found` (the server has it), `standby` (the server is a standby, whose slots are its
  own: before Postgres 17 the capture's is on the primary);
- with `found`: `type` (`logical`), `active` (a reader is attached), `wal_status` (`reserved`,
  `extended`, `unreserved`: past the cap, so the WAL it needs may go at the next checkpoint, or
  `lost`), `retained_bytes` (the WAL it keeps: from its `restart_lsn` to the server's WAL now),
  `unconfirmed_bytes` (to its `confirmed_flush_lsn`), `confirmed_lsn` (that position, as the
  integer Debezium's `source.lsn` is; null for a physical slot) and `safe_wal_size_bytes` (what
  the server may write before it is lost; null with no cap, or once lost).

A slot that cannot be read leaves `sync.slot` out, with a warning: the step's own work is done. A
step waits at most 4 s to connect for it and 4 s for the answer (`sync slot`, 10 s each).
`--metrics-file` adds `shapeshift_sync_slot_retained_bytes` and
`shapeshift_sync_slot_safe_wal_size_bytes`.

`shapeshift sync slot --spec … [--max-retained 10GiB] [--summary-json]` reads it alone, from cron
or by hand, with a pulled source's access flags (`--insecure-source`, `--source-hosts`, §2.8). It
exits 1 for a slot gone from a primary, `lost` or `unreserved`, past `--max-retained`, or not on
a seed server that is a standby (its slots are its own, so the capture's goes unwatched), and 2
when it could not read it.

`--metrics-file` adds `shapeshift_sync_seed_rows` and the `seeding` state.

`shapeshift sync status --spec …` prints what the table records (the state, the seed's progress
and the feed's position) and reaches neither source.

**Verifying a table: `shapeshift sync verify --spec …`.** It compares the table with its source by
key and by a hash of each row, and reads both without writing either.
- **The source** is read as the seed reads it: by primary key, a chunk (`sync.seed.chunk`) at a
  time, each a short read, each row shaped by the spec as a seed row is. A value the spec shapes
  (a cast, a transform, a default) is compared as the table holds it.
- **The table:** its current snapshot's live rows: local, on an object store, or in a REST
  catalog (`output.catalog`), loaded through the catalog for each read, so the second read
  sees the table as it then is.
- **What is compared:** every column the spec shapes, except what only the feed gives (the
  preset's version and time columns, such as `cdc_lsn` and `cdc_ts_ms`, and columns read from
  `source.kafka.metadata`).
- **Three findings:** a key the source has and the table lacks (`missing`), a key only the
  table has (`extra`), a key whose rows differ (`differ`). A table row whose version is past the
  source's read was changed after it, and is counted as `moved`, not a finding.
- **Settling** (`--settle`): a difference counts only once the table has applied what the source
  held when read.
  - `position` (the default with `sync.slot`): the capture's slot confirmed past the read's WAL
    position, then the table at its topic's end.
  - A duration (`--settle 2m`): wait that long for the capture, then for the table.
  - `none`: compare at once (a stopped workload).

  A table that follows a log settles by a duration or `none`, never by position: a change the
  capture has posted is in the log only once its connector seals the spool it went to (each
  `flush_seconds`), which the capture's slot does not say. The duration must be longer than the
  connector's `flush_seconds` (not checked: verify does not know the console's setting); then the
  table at the log's head.

  The feed's end (a topic's ends, a log's head) is read once, after the capture is past the read,
  so it is a fixed mark. Past
  `--settle-timeout` (default `15m`, both reads' settling together) it exits 2: the table's
  sync is not keeping up. A Debezium capture confirms its slot only as it sees
  transactions, and only as often as Kafka Connect commits its offsets
  (`offset.flush.interval.ms`, a minute by default): each read waits up to about that long.
  Where the database can be quiet, the capture needs a heartbeat that writes, in a transaction:
  `heartbeat.interval.ms` alone does not move the slot past the read. Give it
  `heartbeat.action.query` as well: an upsert into a table of its own that the capture and its
  publication include, or `SELECT pg_logical_emit_message(true, 'heartbeat', now()::text)`
  (Postgres 14 or later). Without one, settle by a duration.
- **Confirmation:** each candidate is read a second time from both sides, by key, settled again,
  and counts only if it differs again in the same way. The keys still found are then read from
  the source once more: one whose row is no longer what the second read saw (updated, deleted,
  created) changed while the table was read, which may be ahead of that read, and is counted as
  `moved`, not a finding. Under `--no-keys` a key only the table holds is not read this third
  time. Past 100,000 candidates they are reported unconfirmed (`confirmed: false`).
- **The key** is read back from the source by its text: `output.merge_on` must be the source's
  primary key, column for column and in its order, each column copied as it is, of an
  integer, text or uuid type (of a MySQL seed: an integer, `CHAR` or `VARCHAR`). Another key is
  refused.
- **Bounds:** `--sample N` compares one key in N, by a hash of the key, the same on both sides.
  `--limit N` stops at the end of the chunk that reaches N sampled source rows, and then
  compares only the keys read (no `extra`).
- **A key range:** `--from KEY` and `--to KEY` compare only the keys from one (included) to
  before the other (not included), either left out. A bound is the key's columns,
  comma-separated (`--from 1000`, `--from 7,1000` for a key of two, `--from -5`), as many as the
  key has, each in its column's range; a `--from` not before `--to` is refused, as the range
  would hold no key. The source reads only the range, in its own order; the table's rows are
  kept to the same keys, so a key only the table has inside the range is `extra`, and nothing
  outside it is reported. A key of integers only, whose order is the same in the source as
  here: a key with a text column orders by its collation, which the table does not hold, and
  any key not of integers is refused. The table is still read whole (only its keys in the range
  are kept).
- **The report** (`--summary-json`): `ok`, `settled_by`, `source_lsn`, `source_rows`, `sampled`,
  `sample`, `range` (`{from, to}`, each the bound's columns as text or null; null without one),
  `whole` (the source, or its range, read to its end), `compared`, `moved`, `rejected`,
  `candidates`, `confirmed`, `extra_keys_sent` (how many keys of `extra` the second read sent
  the source: 0 without a second read), and each finding as `{count, keys}` (its first ten
  keys). Keys only, never rows; `--no-keys` leaves the keys
  out, for a key that is personal data. It governs the report alone: the second read still
  asks the source for each candidate by its key, so the key of an `extra`, which the table
  holds and the source did not return, is sent to the source as a query parameter, where a
  source that logs statements with their parameters records it. Before that read, `--no-keys`
  prints a warning on stderr (`warning: --no-keys leaves keys out of the report only: …`) with
  the number of such keys; with no `extra` to confirm, it prints none. The report's
  `extra_keys_sent` holds the same number, with or without `--no-keys`, so a run whose stderr
  is not kept can tell. It exits 1 on a finding,
  and 2 when it could not verify.
- **Not yet:** a key range over a key not of integers (a text key's order is its collation's),
  and a spec that infers its columns (it needs `schema: strict`). The
  source's access flags are a pulled source's (`--insecure-source`, `--source-hosts`, §2.8);
  `--insecure-catalog` lets a table in a REST catalog be read (its rows and its recorded
  position) with the catalog's credentials over plain `http://` to another machine, as for
  `shape`.

**Resyncing a table: `sync --into`, then `sync adopt`.** A table whose changes have a hole the
feed cannot fill (a failover that lost changes, a truncate, the feed's retention outrun, or
differences `sync verify` confirms and no replay fixes) is rebuilt beside itself, and made the
table in one commit, so that none of its readers stops.
1. `shapeshift sync --spec … --into <table>/resync/<name>` is the ordinary step against a table
   at that directory: its first step seeds from the start and follows the feed from the feed's
   end as that step begins, whatever the spec's `source.kafka.start` (a log, from its head, once
   its capture has posted past the hole and its connector is flushed: above; and a rebuild's
   steps prune nothing of it, whatever `source.log.retain`). (Its seed reads the
   database from then on. A change from before, replayed over the seed, would outrank it and
   bring back what the hole lost: a row a lost delete removed, a value a lost update replaced.)
   Step it until it reports `level`. The table's own steps may go on meanwhile; the adoption
   replaces what they write. The directory must be under the table's `resync/`, so that the
   rebuild's files become the table's to expire, and new: one holding files and no table is
   refused (an adopted rebuild's directory holds the table's files). A table in an object
   store (its `output.path` a URL, in a build with `--features object_store`) is rebuilt at
   `<url>/resync/<name>`: the table's URL as the spec writes it, and a plain name (letters,
   digits, `.`, `_` and `-`, not starting with `.`). Nothing deeper and no other spelling is
   taken, since a store's URLs are compared as written.
2. `shapeshift sync adopt --spec … --from <table>/resync/<name> [--summary-json]` commits to the
   table one `overwrite` snapshot: every live file of the table removed, every live file of the
   rebuild added. The rebuild's feed position, seed, state, change order and tombstones become
   the table's, recorded on that snapshot itself, so nothing comes back from the table's history
   with its hole (a rebuild without tombstones leaves the table none, recorded as an empty
   `shapeshift.tombstones`: a build without resync refuses to merge onto it, and its `expire`,
   once that snapshot expires, reports the empty key as one file it could not delete, the
   table's own directory, which it does not remove; run both with this build). Readers see the
   old rows up to that snapshot and the rebuilt rows from it; time travel to earlier snapshots
   reads what it read, and their files stay until `expire`. Then the files the rebuild's
   metadata names and no snapshot of the table names (what its earlier steps rewrote or
   superseded) are deleted, and its metadata removed: the files adopted are the table's now.
   Nothing is deleted that the rebuild's metadata does not name, or that the table does.
   `--summary-json` gives `table`, `rebuild`, `snapshot_id`, `version`, `data_files_removed`,
   `delete_files_removed`, `data_files_added`, `delete_files_added`, `records_added`,
   `position_deletes_added`, `tombstones`, `files_dropped`, `finished_earlier`,
   `clean_up_stopped` (why the clean-up stopped short, or null: the adoption stands, and
   `adopt` run again finishes it) and `files_left` (files the rebuild's metadata names that it
   left where they are, not knowing them for the rebuild's: recorded outside it, or under it
   only through a link; the log says which, and no snapshot names them).
3. The table's steps go on from the rebuild's position.

`adopt` refuses a rebuild that is not `level`, whose seed is not done or was read from another table
than the table's (or of a table that records no seed to compare it with), that lies outside the
table's `resync/` (through `..` or a link too), whose schema, partitioning or change order differs
from the table's, or that holds an equality delete (a sync writes none; a table that holds one is
refused too); and a table that records a sync or source key the rebuild does not; and a rebuild of
another feed: each records the source its feed position is in (its cluster and topic), and they must
be the same. A rebuild whose position names none (an older build's step) is refused; a table's that
names none (an older build's) is not compared, and the rebuild's becomes the table's, so the table's
next step refuses a source other than the one the rebuild read. Over a log, it refuses a rebuild
whose log no longer holds every record from its position to the log's end (a segment deleted or
lost: the table's own steps prune none of them, following a log, above), whose position is past the
log's end, or whose log was made again since: adopted, the table would stop at them. Make the
rebuild with the table's own spec. A path with a `..` in it is
refused, wherever it leads, and so is a rebuild whose `metadata/` is a link, whose files lie,
links resolved, outside it, or that has a file that is a link itself as it adopts (a data,
delete or tombstone file), or that lies
where the table once lived (a directory its history
names: the table would read the rebuild's paths as other files of its own).

An adoption holds `metadata/adoption.lock` in the rebuild while it runs: a second `adopt` of the
rebuild is refused (one that crashed leaves its lock: delete it if no `adopt` is running). It
makes `metadata/adoption.json` before it reads the rebuild, and from then on a commit to the
rebuild is refused, a step's included (`sync --into` refuses to start one too). It then claims
the rebuild: it publishes the rebuild's next version (the same state) as every commit publishes
one, only where there is none (a refused adoption leaves it, a version like any, which the
rebuild's steps go on from). When a step of the rebuild commits decides what happens:

- Before the claim reads the rebuild's version: the claim builds on it, and the step's rows are
  adopted with the rest (checked with the rest).
- For the version the claim takes: whichever publishes it first wins. The step that loses lands
  nothing and exits 75 (run again, it is refused, the marker being there); an adoption that
  loses exits 75, committing nothing, to be run again.
- After the marker is made, at its commit: refused, the marker being there.

Run again after one stopped short, `adopt` reads it: the adoption's snapshot in the
table's history means only the clean-up is left, which it finishes (`finished_earlier`); the
table not moved since means it did not land, and it is begun again; anything else is refused,
since it cannot be told. A step of the table's that committed meanwhile makes it exit 75: run
it again. Run again after one that finished, its clean-up and all (its report lost, say), it
finds the record the clean-up leaves beside the rebuild's files (`adopted.json`, the snapshot
it made the table) and that snapshot in the table's history, and says it finished earlier,
doing nothing. A rebuild made again in that directory is adopted as any.

**Step the rebuild just before adopting it, and pause the table's steps while `adopt` runs.**
`level` is as of the rebuild's last step, and the table is adopted at the rebuild's feed
position: a rebuild left idle takes the table back to that position until the table's next
steps catch it up (and a position the feed's retention has passed since is lost:
`position_lost`). `adopt` reads the table, rewrites the rebuild's tombstone file and then
commits: a step of the table that commits in between makes it exit 75, so a table stepped
without pause can keep it from landing.

**Adopt only a rebuild no one else can write to.** Whoever can write the rebuild chooses what
the table becomes. `adopt` checks the paths it acts on (no link out of the rebuild, its
`metadata/` the directory it found, no file a link), but between a check and the act it does
not guard against another process changing the rebuild's directories, and the table reads the
data files it adopted long after. On Unix the files it reads (its manifests, delete files and
tombstone file) are also checked as they are opened (not through a link, not waited on as a
FIFO, and the file opened is the one looked at); elsewhere each check is made just before the
file is read. Keep `resync/` writable by the table's writers alone.

**After an adoption, keep the rebuild's directory**: its data files are the table's now, and
`expire` retires them as any of the table's. Only a rebuild that was never adopted is a
directory to delete. Each one kept costs the table's every prune over a log one request (the
look for its record), and the prune refuses past 10,000 names under `resync/`. Checked on tables
the tests make, and against a live Postgres following a log, on a disk, in an object store
(`file://`) and in Iceberg's own REST catalog; and by hand following a live Debezium feed on
Kafka, the database changing throughout.

**A table in an object store** is resynced by the same steps and rules, with the store's means
in place of a disk's:
- **One at a time.** The lock, the marker and the claim are created with the store's
  conditional create (`If-None-Match: *` on S3), as a commit's metadata file is: only where
  there is none. So is a rebuild's start, where its first step over a log writes it. A store
  that refuses conditional creates (S3 with them turned off) refuses that step, saying so.
- **Every commit to a rebuild with a marker is refused**, at the commit: one look for the
  marker just before the commit's metadata file is created. The claim closes the gap between
  that look and the commit, as on a disk. A look that fails refuses the commit too: whether the
  rebuild is being adopted cannot be told. A write to a rebuild looks once more as it opens, so
  that a marker, or a look refused, stops it before it stages a file; the look at the commit is
  the one that counts. Only a rebuild looks (a table directly under a `resync/`, the only place
  one is adopted from): a table elsewhere has no marker, and its commits look for none. The
  look is at one key, `metadata/adoption.json` under the rebuild, most often missing. On S3 it
  needs `s3:GetObject` on that key, and a missing key answers 404 only to a caller allowed to
  list the bucket (`s3:ListBucket`), 403 to one that is not.
- **Reads under `resync/`.** A resync reads under the table's `resync/` too, which a role scoped
  to the table's `metadata/` and `data/` does not cover. Each write to a rebuild looks for its
  marker (above), and each commit to it for its record just after its create: on S3, `s3:GetObject` on `<table>/resync/<name>/adopted.json`,
  and `s3:ListBucket` for its 404. A look refused keeps the commit and fails the step, its
  outcome unknown. The table's prune over a log lists `<table>/resync/` and reads, for each
  rebuild, its record, its marker, and its metadata or its start: `s3:ListBucket` on that prefix
  and `s3:GetObject` under it, on every step that prunes, resync or not. A read refused leaves
  the log unpruned, and the report says why (`source.pruned.held.error`). A role over the
  table's whole prefix has all of these.
- **A commit whose outcome cannot be told** (an error after the store may have applied the
  write) keeps the marker and every file the adoption made. A store may apply a write after it
  answered, so a read just after is no proof either way: `adopt` run again reads the table, and
  finishes the adoption if its snapshot is there, or begins it again if the table has not moved,
  as the same snapshot. Such a run keeps the marker whatever stops it before its commit, as the
  first commit may land yet. Should it land late, the run's own commit is refused by it, finds
  that snapshot in the table, and finishes the adoption; a version taken by another writer
  undoes the adoption, marker and all, and one that cannot be read keeps the marker. Of two
  attempts at most one lands, and the other's manifest list, manifests and tombstone file stay
  in the table's `metadata/`, named by no snapshot (every attempt names its own afresh), as
  those of a writer whose commit's answer was lost do. `adopt` says so once it knows. An
  orphan-file clean of the table removes them (Spark's `remove_orphan_files`, say, with an age
  limit past any write still running); `expire` does not, as it deletes only what the snapshots
  it expires named.
- **After the adoption**, its record (`adopted.json`) stays beside the rebuild's files: `sync
  adopt` run again says it finished, `sync --into` refuses the place, and a marker written back
  late is removed by `adopt` run again. A commit to the rebuild that lands after the clean-up (a
  step that looked for the marker before it was made, stalled across the whole adoption) looks
  for the record just after it is made: the record is written before any of the rebuild's
  metadata is removed, so such a commit always finds it. The record names the version the
  adoption's claim took, the rebuild's `table-uuid`, and what tells the commit the adoption
  read at the version the claim was made from: a SHA-256 digest of its metadata file (two
  commits of one version differ there, even two expiries planned in the same millisecond).
  The adoption did not read a commit at or past the claim, nor one of another table, nor one
  at the version it read that is not the commit it read: a step stalled before its create can
  make that version again once the clean-up has removed the commit there. Such a commit is
  taken back, and its files deleted. The commit the adoption read is kept as committed (its
  files are the table's). One below the version read, which the record cannot tell (a later
  commit may have been built on it, or it may have been made once the clean-up had removed
  the metadata), fails and keeps its files and its metadata file. A look for the record that fails
  keeps the commit and its files too, its outcome unknown, though the clean-up may have removed
  its metadata file since. So does a commit on a disk without hard links whose metadata file
  was written whole in place and whose sync then failed: the file is removed, but an adoption
  may have read it while it was there. This holds on a disk and in a store. It costs every
  commit on a disk one more look (a read of a file not there, whatever the table's path: a
  rebuild may be written by one that names no `resync`), and in a store every commit to a
  rebuild one more request.
- **One name deep.** A rebuild in a store is adopted only at `<table>/resync/<name>`, where the
  table's prune looks for rebuilds: one deeper would have its unread log pruned. (On a disk, the
  prune holds for a rebuild at any depth under `resync/`, and one is adopted from there.)
- **No links.** A store has none, and a rebuild is taken in one form only (above). A `file://`
  URL is reached through the store's client, which follows links on the disk under it: name a
  table on a disk by its path to have links refused.
- **Over a log**, a rebuild's first step writes its start (`log-start.json`) as one conditional
  put, only where none is (one there already is kept).

**A table in a REST catalog** (`output.catalog`) is resynced by the same steps and rules, its
rebuild a table in the store as one in an object store is (above), and the adoption's commit and
every read of the table through the catalog:
- **Where.** `sync --into` and `sync adopt` load the table from the catalog and take a rebuild
  only at `<location>/resync/<name>`, the table's `location` as the catalog gives it (a local
  warehouse's `file:/…` included). The rebuild is a table at that URL, in no catalog: its steps
  write it there, not through the spec's catalog, and nothing else commits to it but `adopt`. A
  table whose location is a plain path is refused: give the catalog's warehouse as a URL. Both
  take `--insecure-catalog`, as the table's own steps do, for a catalog reached over plain
  `http://` with credentials.
- **The table's schema.** A catalog may number a new table's columns its own way, so a
  rebuild's first step makes its table with the table's current schema, partition spec and sort
  order (no snapshot, a `table-uuid` of its own), only where none is, before its source opens:
  its writes take the table's columns by name. A table whose schema or partitioning changes
  after that refuses the rebuild at its adoption (rebuild at a new name).
- **One catalog commit.** The adoption's manifests, manifest list and tombstone file are put
  under the table's `metadata/`, and it commits through the catalog, asserting the table's
  `table-uuid` and its `main` as loaded: a step of the table's that committed meanwhile has the
  catalog refuse it (exit 75), and what it put is taken back. A lost answer is settled as every
  catalog commit's is: the table loaded again, and the commit sent again while `main` has not
  moved, up to the catalog's resends; still unknown, the marker and its files are kept, and
  `adopt` is to be run again. A table made again under its name meanwhile (another
  `table-uuid`) is unknown too, not sent again: the commit can never land in it, but the table
  it was sent to, renamed or dropped with its files kept, may hold it.
- **Run again**, it judges the earlier attempt by what its marker records in place of a version:
  the snapshot `main` named as it loaded the table (`base_main`, `-1` for none) and the table's
  `table-uuid` (`base_uuid`). Its snapshot in the table, only the clean-up is left; `main` still
  there, it is begun again as the same snapshot; `main` moved on another line, it is begun afresh
  from the table as it is. A table made again (another `table-uuid`), or a history that no
  longer reaches back to `main` as it was, cannot be told, and is refused. The attempt that
  never lands leaves what it put in the table's `metadata/`, named by no snapshot, as in a
  store (above): an orphan-file clean removes it.
- **A table made again under its name after the commit.** The clean-up keeps what the table
  names, so it runs only on the table the adoption committed to (the `table-uuid` its marker
  records). Another by that name, made after the commit, names none of the rebuild's files,
  while the one committed to (renamed, or dropped with its files kept) may still hold them: the
  clean-up stops, deleting nothing, and its marker stays, so a run again refuses as above. A
  commit whose answer was lost, its snapshot then found under another table by that name, is
  not taken as landed: whether it landed cannot be told, and the marker and files are kept.
- **The report** names the table as `namespace.name`, and gives no version (`"version": null`):
  a catalog names its metadata files as it chooses.
- **Over a log**, the table's prune loads its location from the catalog and holds for each
  rebuild under it, telling an adopted one by the catalog's snapshots. A catalog that cannot be
  read leaves the log unpruned, and the report says why.
- **What it needs**: of the catalog, to load the table and commit to it, as the table's own steps
  do; of the store, the reads and writes under `<location>/resync/` above, with the run's store
  credentials (credentials a catalog vends are not asked for).
- **The catalog is trusted with the place, unless told where its tables may be.** The location it
  gives the table decides where the run writes, and where an adoption's clean-up deletes, with the
  run's store credentials, as it decides for the table's own writes. Set
  `SHAPESHIFT_CATALOG_LOCATIONS` (§5a) to the places its tables may be: a table it gives another
  location is refused before the rebuild is made, the adoption commits or the prune reads.
  Credentials scoped to where the catalog's tables should be keep a location given elsewhere from
  being written in the store itself.

**Validation.** A spec with `sync:` needs:
- `source.kafka` or `source.log` (the feed);
- a seed table: `sync.seed.postgres` or `sync.seed.mysql`, one of the two, with a `table` (no
  `query`, `cursor`, `start`, `strict` or `lookback`), and `seed.from_replica` only with
  `seed.mysql`;
- the preset that goes with it (one whose seed rows are older than every change):
  `changes.preset: debezium-postgres` with `seed.postgres`, `debezium-mysql` with `seed.mysql`;
- an Iceberg output with `merge_on`.

`shape` refuses a spec with `sync:` (it would follow without seeding), and `sync` refuses one
without it.

**Tombstones last as long as the feed keeps a change.** A change read again (a replay, or a
capture that sends it again) for a key deleted before it is refused by the key's tombstone
while the tombstone lasts. So under `sync:`, `changes.tombstone_retention` (default 7 days)
must be at least as long as the feed keeps a change: a topic's `retention.ms`, read with its
head before each step commits, and a log's `source.log.retain`, before a step reads. A step
under either is refused, writing nothing, and the message names the least retention that
covers it. A feed that keeps its changes for good (`retention.ms: -1`, a compacted topic, a
log without `retain`) is held to nothing: no duration covers it, and a replay from further
back than the tombstones shows a row deleted since until it reaches the row's delete again. A
topic lets a record go only with its segment, so it can keep one longer than `retention.ms`,
by as long as a segment stays open (`segment.ms`): a replay from that far back is the same.

**Reading the feed again: `sync --replay-from <snapshot>`.** For changes a step rejected (C5:
an op the spec did not know, a value it could not coerce, under `schema: infer`), once the spec
is fixed: the step reads the feed from the position snapshot `<snapshot>` of the table recorded
(a step's report names the snapshot it made as `table.snapshot_id`; the one before a step is
where it began). Changes the table applied are no newer than its rows and pass as stale, a
deleted key's tombstone refuses its older changes, and the rejected ones land. The step
commits where it reached, so a bounded replay moves the table's position back, and the next
steps go on from there. Refused, writing nothing:
- a snapshot the table no longer holds (expired), or one off its current history (rolled back
  from);
- one that recorded no position of the feed, or one of another feed;
- one whose position is past the table's (a topic's compared partition by partition, a log's
  by record): reading from there would skip what lies between;
- with `--into`.

A replay's start the feed no longer holds is a lost position, as any is, and says to replay
from a later snapshot.

## 6. Path selection (`from`)

`from` selects a value out of each JSON record. A path that does not resolve yields **null** (never
an error), which the reject policy (§8) turns into a written null or a row rejection.

- **Dotted** descent into objects: `user.name`, `geo.region`.
- **Optional leading `$` or `$.`** (JSON-pointer muscle memory): `$.user.name` and `$user.name`
  are the same as `user.name`.
- **`$` alone** (an empty path after the prefix is stripped) selects the **whole record** — the
  idiom for `from: $` with `type: json` to keep the entire object as one JSON column.
- A **numeric segment** indexes into an array: `tags.0` is the first element of `tags`; `items.2.sku`
  is the `sku` of the third element.
- Descent stops (→ null) when a segment is applied to a scalar, an object lacks the key, an array
  index is out of range, or a numeric segment is applied to a non-array.
- A path has at most **512 segments**, as deep as a record may nest (§8); a longer one is a
  validation error.

When `from` is omitted, the column `name` is used as the path (so `name: id` reads `id`).

---

## 6b. One row per element (`explode`)

`explode: <path>` makes one row of each element of the array at `<path>` (a dotted path of keys:
`lines`, `order.lines`). The record is read once per element, with that element in the array's
place:
- a column whose `from` goes through the path (`lines.sku`) reads the element;
- every other column (`id`, `customer.name`) reads the record, repeated on each row.

```yaml
explode: lines                       # or { path: lines, keep_empty: true }
columns:
  - { name: order_id, from: id, type: int64 }
  - { name: sku, from: lines.sku, type: string }
  - { name: qty, from: lines.qty, type: int64 }
```

**Each element's row is a row** like any other:
- `where` keeps or drops it on its own (`where: lines.qty > 0`), and the quality rules judge it.
- A rejected one goes to the rejects sidecar. A record's rejected elements make one line between
  them: the record once (`raw`), and each one's place in the array and why
  (`"elements": [{"element": 1, "error": "..."}]`). However many of its elements are rejected,
  the record is written once, and replayed once.
- Nothing is copied: the rows read the record in place.

**A record whose array is empty, null, absent or not an array** makes no row, and is counted
(`explode.empty`). With `keep_empty: true` it makes one, the element's columns null.

`--summary-json` gives `explode: {path, records, rows, empty}`; `rows.in` counts records and
`rows.out` rows. Not with `changes:` (a change is to one row). With `schema: infer`, inference
reads the records before they are exploded: declare the element's columns.

## 6a. Row filter (`where`)

`where` names the source records a run takes. One stream often carries several kinds of record
(a `record_type` field, an `op` field); a spec describes one kind, and `where` sets the others
aside:

```yaml
dataset: gate
where: record_type = 'gate' and verdict in ('pass', 'fail')
```

It is tested on each **source record, before shaping**, so it can test a field no column keeps,
and a record of another kind never reaches a required column, a strict coercion or drift
detection. A record it does not keep is **filtered**: counted (`filtered=` in the report,
`rows.filtered` in `--summary-json`), never written to the rejects sidecar, never seen by
inference or drift detection. `rows_in` is the sum of `rows_out`, `rejected` and `filtered`.
Inference (`infer`, and `shape` in `infer` mode) samples only the records the filter keeps. The
fields it reads count as read by the spec, so they are never reported as drift; a scalar where
it reads deeper (`payload` is `7`, the filter reads `payload.kind`) is read by nothing, and is.
A drift report's "first at record N" counts the filtered records too, so N is the record's
place in the input.

### Grammar

A small subset of SQL's `WHERE`, so it reads the way the table will be queried, and DuckDB runs
the same text:

```text
expr     := or
or       := and { "or" and }
and      := unary { "and" unary }
unary    := "not" unary | "(" expr ")" | test
test     := operand cmp operand
          | operand [ "not" ] "in" "(" literal { "," literal } ")"
          | operand "is" [ "not" ] "null"
cmp      := "=" | "!=" | "<" | "<=" | ">" | ">="
operand  := path | literal
literal  := 'string' ('' for a quote) | number | true | false
```

- **Paths** are `from:` paths (§6): `user.plan`, `tags.0`, an optional leading `$`. A name of
  letters, digits, `_` and `-` (not first) is written bare; any other name is double-quoted, a
  segment at a time: `"user name".first`, `"in" = 'x'` for a field called `in`. A path that does
  not resolve is null, as in `from:`.
- **Strings** take single quotes. A double-quoted word is a field, as in SQL: `kind = "gate"`
  compares two fields.
- **Keywords** (`and`, `or`, `not`, `in`, `is`, `null`, `true`, `false`) are case-insensitive;
  paths and strings are not. `and` binds tighter than `or`, and `not` tighter than `and`.
- **One spelling per operator.** `==`, `<>`, `&&`, `||` and `!` are refused, each naming the
  spelling to use; so is `= null` (use `is null`), a `null` in an `in` list, a comparison of two
  values with no field, and `<` (or `<=`, `>`, `>=`) against `true` or `false`.
- At most 64 KiB of text, 64 levels of `not` and parentheses, and 512 segments in a path. The
  expression is parsed when the spec loads; a mistake is a validation error that names the
  character, with the text and a caret. `shape --where` replaces the spec's before it is
  checked, so it can stand in for one the file gets wrong.

### What a comparison means

SQL's three-valued logic: a test is true, false or **unknown**, and a record is kept only when the
whole expression is **true**. `not unknown` is unknown; `unknown or true` is true; `unknown and
false` is false.

| Operands | Result |
|---|---|
| number, number | numeric (two integers exactly; otherwise as floats) |
| string, string | by code point |
| `true`/`false`, `true`/`false` | `=` and `!=` only |
| either side null or missing | unknown (`is null` and `is not null` say which) |
| different kinds, or an array or object | unknown, and counted as a **type mismatch** |

- `status != 200` therefore drops a record with no `status`, as every SQL engine does. To keep
  it: `status != 200 or status is null`.
- `x in (a, b)` is `x = a or x = b`; `not in` is its negation, so a null `x` is unknown either way.
- Dates and timestamps are compared as they are in the source: ISO-8601 strings in one format
  order correctly as strings, epoch numbers as numbers. There is no date type in the filter.
- **Type mismatches are reported**, because the likeliest mistake is `status = '500'` against a
  numeric field, which keeps nothing. The report says how many records met one and describes the
  first (`--summary-json`: `where.type_mismatches`, `where.first_mismatch`); a run that kept no
  record says so too. Neither changes the exit status.

---

## 7. Schema modes (`schema`)

### `infer` (default)

The schema is inferred from a sample (§10) and undeclared columns ride along. Any columns you
**do** declare win over inferred columns of the same name — they keep their declared position,
type, transform, and `required` flag — and inferred columns not shadowed by a declaration are
appended after, in first-seen order. Use `infer` to reshape a few known fields while letting the
rest of a messy source through untouched. Coercion is **lenient** here (§8).

### `strict`

Only declared columns are written; the inferred schema is not consulted for the output shape. This
is the contract mode for downstream stability: the output columns and their types are exactly what
the spec says, run after run. It requires **at least one** declared column (§9). Coercion is
**strict** here (§8).

The merge of declared + inferred columns is the *effective column list* the shaper builds its Arrow
schema from. In `strict` mode that list is exactly `columns`; in `infer` mode it is `columns`
followed by the non-shadowed inferred columns.

---

## 7a. Quality rules (`quality:`)

Rules a run checks on every row it writes, as the rows stream: in bounded memory, like drift,
and reported per rule.

```yaml
quality:
  - { rule: not_null, column: email }
  - { rule: range, column: amount, min: 0, max: 10000, policy: quarantine }
  - { rule: accepted_values, column: status, values: [new, paid, shipped] }
  - { rule: matches, column: email, pattern: '^[^@]+@[^@]+$' }
  - { rule: unique, columns: [id] }                   # default: output.merge_on
  - { rule: max_lateness, column: event_at, lateness: 1h, name: fresh }
```

| Rule | Fields | A row breaks it when |
|---|---|---|
| `not_null` | `column` | the column is null |
| `unique` | `columns` (default `output.merge_on`) | this run already wrote a row with those columns' values |
| `range` | `column`, `min` and/or `max` | the value is below `min` or above `max` (each inclusive); a number, `date`, `timestamp`, `timestamptz` or `string` (by its bytes) |
| `accepted_values` | `column`, `values` | the value is none of `values` |
| `matches` | `column`, `pattern` | a `string` does not match the regular expression `pattern`. It matches anywhere: anchor it (`^…$`) to match the whole |
| `max_lateness` | `column`, `lateness` (`15m`, `36h`, `7d`) | an event time (a `timestamp`, `timestamptz` or `date` column) is older than the run's start less `lateness` |

Every rule also takes `name` (what the report calls it; default `<rule>(<columns>)`) and
`policy`:

- `warn` (the default): counted and reported; the row is written.
- `quarantine`: the row is not written. It is rejected into the rejects sidecar (§8) with the
  rule it broke (`"error": "quality: rule `range(amount)`: amount is -3.0"`).
- `error`: the run fails at that row (`--summary-json`'s `error.kind` is `quality`), naming the
  record and the rule, and commits nothing.

**What a rule reads.** The row as it would be written: a column's value after its `from`,
transform and coercion, so a rule sees what the table would hold. A null passes every rule but
`not_null`; a `unique` key with a null in it is no repeat of another, as in SQL, and a NaN is in
no `range`. Every rule reads every row that reaches it, so a row that breaks two rules is counted
against each, and the strongest policy among them decides what happens to it. A row the run
rejects for another reason (a required column, `where`, drift's `quarantine`) reaches no rule. In
a change feed (§5b), a delete under `apply: upsert` writes no row, and no rule reads it;
`unique` is refused with `changes:`, since a key changes more than once in a run.

**Bounds.** `unique` keeps a 64-bit hash of each key written, seeded afresh for each run: at most
1,000,000 keys (18 MiB held, 27 MiB at most while the set grows). Past that it checks no later
row, and its report says `truncated`. A quarantined row's key is not kept, so a later row with
that key is no repeat. Two of a million keys hash alike in about one run in 2^25, and the later
row is then taken for a repeat. The report keeps the first failure and up to three distinct
failing values a rule, a string's first 256 characters each (then `…`); never a whole record.

**The report.** A run with rules writes `<output>.quality.json` (a clean run too) and gives the
same in `--summary-json`'s `quality`: `rows_checked`, `rows_failed` (rows that broke at least
one rule), `rows_quarantined`, `clean`, and for each rule its `name`, `rule`, `columns`, `policy`,
`checked`, `failed`, `first_failure` (`{record, value}`: the record's place among those the run
shaped, from 1, so a line that was not JSON is not counted) and `examples`. The report is
written once the run has committed: if it cannot be, the run warns and still succeeds. `shape` prints a `quality:` line, and a line for each rule a row broke:

```text
quality: 6 row(s) checked against 5 rule(s): 4 broke a rule, 2 quarantined → orders.quality.json
  range(amount): 2 of 6 failed (quarantine); first at record 2: -3.0
```

An Iceberg write records the counts in the snapshot it commits, so the table's history says
which of its writes were clean: `shapeshift.quality.checked-rows`, `.failed-rows`,
`.quarantined-rows`, and `.failed-by-rule` (a JSON object of each rule's failures by name).
Unlike a source's position, these are never carried forward: each snapshot says what its own
write held. A Parquet output has no snapshot; its report says the same. The console shows a run's
rules beside its drift.

**Validation.** A rule's fields are checked when the spec is read (a field another rule takes, a
`pattern` that does not compile, a `lateness` that is not a duration, two rules of one name), and
its columns against the run's schema (a column that is not one, a type the rule cannot read, a
`min` above its `max`, a value that is not of the column's type) before anything is read.

**Cost.** On a clean run of 1,000,000 rows, four of the rules cost a few percent each; `unique`
costs about 10–14% (and up to 27 MiB), and `matches` about 22–29%: its engine is `regex-lite`,
which keeps the lean binary small and matches a short field in about 0.3 µs. The six together
cost about 1.4×. BENCHMARKS.md has the measurement.

## 7b. Checking a table (`shapeshift check`)

`check` runs §7a's rules against an Iceberg table another engine writes (Spark, Flink,
PyIceberg), and reports its freshness and volume. It reads the table and never writes it.

```text
shapeshift check <TABLE> --spec <rules.yaml> [--since <snapshot-id>|latest] [--event-time <column>]
                 [--catalog <uri> [--warehouse <name>] [--insecure-catalog]]
                 [--summary-json] [--metrics-file <path>]
```

**The rules file** is a dataset spec, whose `quality:` is read along with `output.merge_on` (for
a `unique` that names no columns), or a file of just the rules:

```yaml
quality:
  - { rule: range, column: amount, min: 0, policy: quarantine }
  - { rule: unique, columns: [order_id] }
  - { rule: max_lateness, column: event_at, lateness: 2h }
merge_on: [order_id]        # optional: what a bare `unique` reads
```

Every other key of a dataset spec is ignored, so a spec a `shape` run uses can be the check of the
table it writes. A file with no `quality:` is refused; `quality: []` checks no rule and reports
the volume and freshness alone.

**The table** is one of these:
- a directory in the Hadoop layout (`metadata/version-hint.text`), as `shape` and Spark's
  Hadoop catalog write it;
- the table's current `metadata/<name>.metadata.json`, for a table a catalog keeps (Glue, Hive,
  a SQL catalog, PyIceberg's), which writes no version hint;
- an `s3://`, `gs://`, `az://` or `file://` URL, in a build with `--features object_store`;
- with `--catalog`, a REST catalog's `<namespace>.<name>`.

**What is read.**
- **The columns the rules name, and the event time.** The current schema says each column's
  type. A rule reads `boolean`, `int` and `long` (as `int64`), `float` and `double` (as
  `float64`), `string`, `date`, and `timestamp` or `timestamptz` (any unit: an instant). A rule
  on any other type (decimal, binary, uuid, a nested type) or on a column the table lacks is
  refused before anything is read. Each data file's column is found by its Iceberg field id. For
  a column a file holds no id of, the check follows Iceberg's order:
  1. the file's identity partition value for it, from its manifest (a null one included: the
     column reads as null);
  2. in a file written without ids (one imported from Hive), the column the table's name mapping
     (`schema.name-mapping.default`) names, its old names included, or with no mapping the
     column of its name;
  3. the field's `initial-default` (format v3): a boolean, number or string default is applied,
     and a check on a column with any other default is refused;
  4. otherwise null: a file that predates a column (an additive schema change) reads it so.
- **The live rows.** Rows a position delete removed are skipped, and so are rows an equality
  delete removed (Flink's upsert mode writes them), as Iceberg's readers apply them. A row is
  deleted when its values in the delete file's columns (its `equality_ids`) equal one of the
  file's rows, a null equal to a null, and:
  - the delete file's data sequence number is above the row's file's (a delete committed with
    its rows, as each upsert commit is, does not delete them), and
  - the delete file is of the row's file's spec and partition, or of a spec that partitions
    nothing (no field, or only `void` ones), which applies in every partition.

  A delete's column that the row's file lacks takes its value as a rule's column does (above).
  Only the delete files that can reach a file read are read: of a partition a file read is of
  (or of every partition), and above the oldest such file, so a check since a recent snapshot
  reads few. Their keys are held in memory; past an estimated 512 MiB the check is refused, and
  the error says to compact the table first with an engine that applies them in parts (Spark's
  `rewrite_data_files`). `shapeshift compact` applies them too, and removes them, within the
  same bound. A delete file in a format other than
  Parquet, one on a column inside a struct, or one on a type a check does not compare (a list,
  a map) is refused. A table with equality deletes reads their columns even with no rule: the
  manifests' row counts include the rows they delete.
- **With `--since <id>`, only what came after it.** The snapshots the current one descends
  from, back to `id`, are walked; it must be one of them. An id the table has expired is
  accepted while the oldest snapshot it keeps still names it as its parent (what came after it is
  still known), and refused once that one expires too; an id on another branch is refused. The
  data files those snapshots added that are still live are read. A manifest written at or before
  `id` is not opened: it cannot list a newer file.
  - A **compaction** (`replace`) rewrites rows already in the table. If every file it removed
    was added no later than `id` (by the sequence number in its own manifests), its files are not
    read again (`files.rewritten`). If it rewrote any newer file, its files are read whole, older
    rows with them, and the report counts them (`files.reread`).
  - A **copy-on-write** delete, update or overwrite rewrites a file without some of its rows, and
    adds the rewritten file. That file is read whole, its older rows with it.
- **With `--since latest`, nothing.** The check starts from the current snapshot: it reads no
  row, and reports the current snapshot as `snapshot_id` (and `since`), where the next check
  reads on from. A scheduler's first check of a table with years of history uses it, so nothing
  old is read. A table with no snapshot reports none, and its next check reads it from the
  beginning (no `--since`).
- **Without `--since`**, every live row of the current snapshot is read.

**Policies.** Nothing is written, so nothing is quarantined. A broken rule's policy says how bad
it is: a row whose strongest broken rule is `quarantine` or `error` is a **breach** (a row a
`shape` run would not have written), and `check` exits 1 once its report is printed. `warn`
failures are reported, and the check exits 0. A check that could not run (a table it cannot
read, a `--since` it refuses, a rule it cannot check) exits 2, so a scheduler tells trouble from
a finding. Its JSON error's `kind` is `since_lost` when the `--since` snapshot is no longer one
the table leads back to (expired, rolled back past, or on another branch): what came after it
cannot be told, and checking from it again fails the same way. A scheduler starts that check
over, from `latest` or the whole table. `unique` is checked among the rows read: since a
snapshot, those rows alone.

**The report** (`--summary-json`; the text report says the same):

| Field | What it is |
|---|---|
| `ok`, `breach` | Whether no row breached, and the opposite |
| `snapshot_id`, `since`, `committed_at` | The snapshot read up to (pass it as the next `--since`), the one read from, and when the current one was committed |
| `rows.read`, `rows.equality_deleted` | Live rows read; rows of the files read that an equality delete removed (and no position delete had) |
| `files.read`, `files.rewritten`, `files.reread`, `files.equality_deletes` | Data files read; a compaction's files not read again, and read whole; equality-delete files read (those newer than the oldest data file read) |
| `volume.snapshots`, `volume.rows_added`, `volume.per_snapshot[]` | Each snapshot covered, oldest first: `snapshot_id`, `committed_at`, `operation`, `added_records`, `deleted_records`, `added_data_files` (from its summary), and whether its files were `read` |
| `freshness` | `{column, newest, age_seconds}`: the newest event time read and its age. `null` with no event time; `newest` is `null` when no row read had one |
| `quality` | §7a's report, each `first_failure` with its `file` and `position` (from 0, as a position delete names it); `rows_quarantined` is 0; `rows_breaching` and `first_breach` |

The event time is `--event-time`, or else the column of the first `max_lateness` rule. Since a
snapshot, freshness covers the rows read: a check that reads none reports none. For a stall,
watch the commit time and the rows added, which every check reports. `--metrics-file` writes
`shapeshift_check_last_*` (the README lists them), every series labelled by the table (`table`;
a URL without its user, password or query), so two checks on one host write two sets.

**Cost.** The rules cost what they cost in a run (§7a), with no parsing in front of them: on
1,000,000 rows, a check of one cheap rule takes about 0.04 s, and the six of BENCHMARKS.md's
rule set 0.73 s, nearly all of it `matches` and `unique`.

## 7c. Planning a change (`shapeshift plan`)

`shapeshift plan --spec orders.yaml [--table <location>] [--append] [--insecure-catalog]` says
what running the spec would do to the table it writes, before it runs. It reads the table's
metadata and nothing else: no data file, no source. So a CI job can run it on a pull request
that edits a spec, against the live table (`--table`). `--insecure-catalog` lets a catalog's
credentials go over plain http, as it does for a run (§5a).

**Verdicts:**
- `create`: no table yet; the first run makes it.
- `unchanged`: the table takes the write as it is.
- `evolving`: the write changes the table in a way a run accepts (a new optional column, named
  in `schema.added`).
- `replace`: the write is neither an append nor a merge, so it replaces the table.
- `breaking`: a run would be refused before it writes a row. Exits 1.

The report's `write` is how a run would write: `overwrite-partitions` with `output.overwrite`,
else `changelog` with `output.apply: changelog` (each run's changes added, as an append), else
`merge` with `output.merge_on`, else `append` with `--append` or a pulled source (or a sync
step), else `replace`. Every one but `replace` is judged against the table as an append is.

**What is checked**, each as a run checks it before it writes:
- **The format version.** shapeshift writes v2 snapshots onto v2 tables only.
- **The schema.** Evolution is additive: a column dropped, retyped, or made required or
  optional is breaking; a new column must be optional.
- **The partitioning.** It must be the table's (`output.partition_by`); shapeshift does not
  evolve it.
- **The merge key** must resolve to the table's columns.
- **A change feed's order** must be the one the table recorded (`changes.order_by`).
- **Remembered deletes.** A table that remembers deleted keys takes only an ordered feed.
- **One source per table.** A table holds one pulled source's position: another kind's is
  breaking.

Each breaking finding says what would work instead: usually a new table backfilled from the
source, or the spec changed back. A `schema: infer` spec is judged on its declared columns and,
for the table's columns it does not declare, as the table has them: a run reads those from its
input, and one whose input lacks a column the table has, or carries it as another type, is
refused before it writes.

`--summary-json` gives:
- `verdict`, `ok` and `write`;
- `schema.columns`, `schema.added` and `partition_by`;
- `findings[]`, each `{class, what, options}`.

## 7d. A consumer group's lag (`shapeshift lag`)

`lag` says how far a consumer group is behind on a Kafka topic, whichever engine reads it (a
Flink or Spark job, Kafka Connect, any consumer). It reads offsets, and for each partition
behind one fetch from the group's offset, for the time of the first record it has not read (a
fetch returns whole record batches, so it may hold more than that record). It joins no group
and commits nothing, so the group's consumers are not disturbed. A build with
`--features kafka`.

```text
shapeshift lag --spec <stream.yaml> --group <id> [--max-lag <offsets>]
               [--source-hosts <host[:port],…>] [--insecure-source] [--summary-json]
```

**The topic and how to reach it** are the spec's `source.kafka` (§1b): its brokers, topic, `tls`
and `sasl`, the password from the variable `password_env` names. A stream's spec serves as it
is, and so does a file of just `source: {kafka: …}`. `--source-hosts` holds every broker and
coordinator the client reaches to a list, as `shape`'s does.

**What it reports**, per partition and in all:

| Field | What it is |
|---|---|
| `lag` | Offsets behind, summed over the partitions the group has committed in: each one's high watermark less its committed offset. A transaction's marker or an aborted record takes an offset too, so it is an upper bound on the records. A partition `behind_retention` counts from its committed offset too, as Kafka's own tools count it, though retention has deleted some of what it counts: the flag says which |
| `partitions[]` | Each partition: `log_start` (the first offset it still holds), `end` (the high watermark), `committed` (`null` where the group has committed none), `lag`, and `behind_retention` (the group's offset is below `log_start`: records it never read are gone) |
| `without_offset`, `no_offsets` | The partitions the group has committed no offset in. Where it starts there is its own reset policy's, which the topic cannot say, so they add nothing to `lag`. `no_offsets` is `true` when that is every partition: a group name misspelled, or offsets the broker expired after its consumers stopped. Its `lag` is then 0 with nothing read to count from, so watch `no_offsets`, not `lag` alone |
| `oldest_unread`, `age_seconds` | The time of the oldest record the group has yet to read (of those the topic still holds), and its age; `null` when it is level, or a partition behind could not be read (`age_unknown` names them). The age is this host's clock against the record's timestamp, a producer's create time, so a producer's clock skew shows in it (an age below 0 reads as 0) |
| `age_unknown` | The partitions behind whose oldest unread record could not be read: with any, the age is not known, which a level group's `null` is not |
| `behind_retention` | The partitions whose `behind_retention` is true, by number |
| `topic`, `group`, `cluster`, `at` | What was looked at, the cluster's id, and when |
| `summary_version`, `command`, `ok`, `over`, `max_lag` | The report's version (1) and `lag`; `ok` is false, and `over` true, when `--max-lag` (echoed as `max_lag`, `null` without it) fails the look |

A committed offset past the end (a topic recreated under the group) is not behind. **Exit:** 0,
or 1 with `--max-lag N` when `lag` is past N, or when `no_offsets` (the report is printed first,
`ok: false`); 2 when
it could not look (a broker that does not answer, a topic that is not there), with a JSON error
under `--summary-json`. It is the same split as `check`'s, so a scheduler tells a finding from
trouble.

## 7e. A streaming job's health (`shapeshift job`)

`shapeshift job --spec job.yaml [--max-checkpoint-age 10m]` looks at a streaming job through
its cluster's own API and changes nothing there. For a **Flink** job, its JobManager's REST API
(the web UI's): the job's state, its checkpoints, its restarts, and each operator's backpressure
and the records it has read and written. A build with `--features http`.

```yaml
job:
  flink:
    url: https://flink-jm.internal:8081   # the REST API (or a path behind a gateway)
    job: orders-enrich                    # its id (32 hex digits), or its name
    auth: {bearer_env: FLINK_TOKEN}       # optional: as source.http's, from the environment
```

By name, the job is the one of that name running; with none running, the one of that name that
started last. A `job` of 32 hex digits is always read as an id. Its requests are an HTTP
source's (§2.6): the credential `auth` names, `headers`, `timeout`, retries on 429 and 5xx, and
every request on the URL's origin. `--source-hosts` holds them to a list; a credential over plain
http to another machine needs `--insecure-source`. The URL holds no user info or query: a
credential is `auth`'s.

It reads `jobs/overview`, then the job (`jobs/<id>`), its checkpoints (`jobs/<id>/checkpoints`;
a 404 there is a job without checkpointing), its `numRestarts` metric, and, while it runs, each
operator's `backpressure`.

**What it reports:**

| Field | What it is |
|---|---|
| `found`, `job`, `state` | Whether the cluster has the job; its `id`, `name`, `started` and `duration_seconds`; its state (`RUNNING`, `RESTARTING`, `FAILED`, `CANCELED`, `FINISHED`, …, or `NOT_FOUND`) |
| `checkpointing`, `checkpoints` | Whether checkpointing is enabled, and its counts (`completed`, `failed`, `in_progress`, `restored`), the `latest` completed one (`id`, `at`, `age_seconds`, `duration_ms`, `size_bytes`) and the `latest_failed` (`id`, `at`, `message`) |
| `restarts` | The job's `numRestarts`, since it was submitted |
| `backpressure` | The operators whose backpressure is `high`, and `low` |
| `vertices[]` | Each operator: `id`, `name` (names may repeat; `backpressure` is joined by `id`), `status`, `parallelism`, `records_in`, `records_out`, `backpressure` |
| `unread` | What was asked and could not be read: its restarts, an operator's backpressure. The job's state and checkpoints are the look; an answer about the rest that fails is said here, and does not end it |
| `ok`, `unhealthy` | Whether the look passed, and why not |
| `summary_version`, `command`, `engine`, `url`, `max_checkpoint_age_seconds`, `at` | The report's version (1), `job`, `flink`, where it looked, the bound, and when |

A checkpoint's age is this host's clock against the JobManager's timestamp, so a skew between
the two shows in it. A timestamp more than 5 s ahead of this host's clock is said in `unread`
and as `clock_ahead_seconds`: the age then reads 0, which would hide a stalled job, so under
`--max-checkpoint-age` the look fails, its age not to be told. The age is as of when the
checkpoints were read, before the operators are asked.

A look asks for the backpressure of at most 50 operators, and asks no more once 30 s have passed
on it (a request in flight runs to its own `timeout`); the rest are said in `unread`. A job
listed by `jobs/overview` and gone by the time its details are read is reported as not there; a
`jobs/overview` with no `jobs` list is no JobManager's, and the look exits 2.

**Exit:** 0; 1 when the job is not `RUNNING` (or is not there), or with `--max-checkpoint-age`,
when its latest completed checkpoint is older or it has none (the report is printed first,
`ok: false`); 2 when it could not look (an API that does not answer, or is not a JobManager's),
with a JSON error under `--summary-json`.

### A Spark Structured Streaming query (`job.spark`)

A structured query's progress is not on Spark's REST API. It is in the query's checkpoint, which
every query has wherever it runs, and which is read here: nothing is written there, and no
cluster is asked.

```yaml
job:
  spark:
    checkpoint: s3://lake/checkpoints/orders_enrich   # the query's checkpointLocation
    kafka:                                           # optional: its Kafka sources' cluster
      brokers: ['kafka-0:9092']
      sasl: {mechanism: SCRAM-SHA-512, username: monitor, password_env: KAFKA_PASSWORD}
```

`checkpoint` is a local directory, or an `s3://` (Spark's `s3a://` and `s3n://` too), `gs://`,
`az://` (`abfss://`) or `file://` URL in a build with `--features object_store` (the store's
credentials from its usual variables; the URL holds no user info or query). `file:/…` is the
local path it names. An `hdfs://` or `dbfs:` checkpoint is not read: a `scheme:/…` that is not
a directory there is said so, while a directory whose name holds a colon (`orders:v2`) is a
path. `kafka` is how to reach the cluster its Kafka sources read, as
`source.kafka`'s brokers, TLS and SASL (§2.8); the topics are the checkpoint's. It reaches one
cluster: a topic that cluster does not have is said in `unread`, its lag not read. Its connections
are held to `--source-hosts`, and SASL without TLS needs `--insecure-source`. Reading a topic's
end needs `--features kafka`.

It reads the checkpoint's `metadata` (the query's `id`), lists `offsets/` and `commits/` (a file
named by its batch id each; a checksum file or anything else is no batch), and reads the latest
committed batch's offsets and commit, and the latest planned batch's offsets. A batch's offsets
are its version (`v1`), its metadata (when it was planned, its watermark), then each source's
position in the query's order: `-` for none yet, a Kafka source's `{topic: {partition: next
offset}}`, any other source's as written. A log in another version is said in `unread`, never
guessed at.

**What it reports** (as a Flink job's, where the two mean the same):

| Field | What it is |
|---|---|
| `found`, `query` | Whether there is a query's checkpoint there; its `id` |
| `batches` | The latest `planned` and `committed` batch ids, the commits the log keeps (`commits_kept`; Spark keeps 100 by default), and the batch `in_flight` (planned and not committed: its `id`, `planned_at`, `age_seconds`) |
| `checkpoints.latest` | The latest committed batch: `id`, `at` (when its commit was written, by the store's clock), `age_seconds`, `planned_at`, `clock_ahead_seconds` |
| `sources[]` | Each source of the latest committed batch, by `index`: `kind` `kafka` (each topic's `partitions`, the next `offset` read in each, and with `kafka` its `end`, `log_start`, `lag`, `behind_retention` and `new` (not in the batch's offsets: added since, read from its start), and the topic's `lag`), `other` (its `offset` as written), or `none` |
| `lag` | Records waiting in all its sources, when every source is a Kafka source whose lag was read; else `null` |
| `watermark` | The event-time watermark its latest committed batch ran with, for a query with one |
| `unread`, `ok`, `unhealthy` | As a Flink job's: what could not be read (a topic's lag, a log in another version), whether the look passed, and why not |
| `summary_version`, `command`, `engine`, `checkpoint`, `kafka`, `max_checkpoint_age_seconds`, `at` | `1`, `job`, `spark`, where it looked, the brokers, the bound, and when |

A commit's age is this host's clock against the store's time for the commit file; one more than
5 s ahead is said, and under `--max-checkpoint-age` fails the look, as a Flink checkpoint's does.

**Exit:** 0; 1 when there is no query's checkpoint there, or with `--max-checkpoint-age` when it
has committed no batch, or its latest committed longer ago and it is not known to be idle (an
idle query, whose Kafka sources hold nothing it has not read, commits no batch and passes; a
query with any other source, a source whose lag was not read, or a batch with no source line is
judged by the age alone), or a batch has been in flight longer (planned and not committed:
stuck, whatever waits; give the bound room for the longest batch the query runs, a first or a
backfill batch included, which would otherwise read as stuck); 2 when it could not look, with a JSON error under `--summary-json`.
A partition of a topic its latest batch does not name (added since) is counted from its start,
all it holds waiting, as Spark's Kafka source reads a new partition from its start (`new`). One
whose next offset is past its end (the topic recreated, or truncated: the query has lost its
place) makes the topic's lag unknown (`past_end`, and said in `unread`). A commit file whose
time the store does not give is timed by when its batch was planned (said in `unread`); with
neither, under `--max-checkpoint-age` the look fails, its age not to be told.

The checkpoint cannot tell a stopped query from an idle one: a query that stopped with nothing
waiting in its sources passes, as an idle one does, until records arrive. Pair the look with the
cluster's own view of whether the query runs where that matters.

## 7f. Adding existing Parquet (`shapeshift add-files`)

`shapeshift add-files <TABLE> <FILE>...` adds Parquet files that already exist to an Iceberg table
that exists, in place: one `append` snapshot whose manifest lists them. No row is rewritten, and
no file is copied, moved or deleted. A table in a directory takes paths; a table in a store, or
one a catalog names, takes URLs in the table's own store. A file in another store is refused, as
a table reads its files from its own.

**What a file must be.** Every file is checked before any is added. One the table could not read
refuses the run: every problem of every file is named, and nothing is committed.

| Rule | Why |
|---|---|
| Flat: every column a top-level column | The table's types are all primitive |
| Each column one of the table's current fields: by field id where its columns carry ids (all of them or none, each a current field's), else by name through the table's name mapping | A column the table has no field for is refused, not dropped: a field added later under its name would read it |
| Of its field's type, as both its Parquet type and the Arrow type it reads as say (below) | Every reader reads it as the table's, shapeshift's merge and compaction among them |
| Every required field present, in a required (non-null) column | — |
| Not already in the table, and not listed twice | It would be read twice |
| For a partitioned table, every row in one partition, read from the file's columns of the fields the table partitions by. A file without one of those columns is refused, as a Hive layout's path is not read; so is a file with no rows | A manifest records one partition per file, and a compaction writes it over the column of a file with no ids |

| Table type | Parquet column | Read as |
|---|---|---|
| `boolean` | `BOOLEAN` | Boolean |
| `int` | `INT32`, signed 32-bit or no logical type | Int32 |
| `long` | `INT64` likewise, or an `int`'s `INT32` (promoted) | Int64, or Int32 |
| `float` | `FLOAT` | Float32 |
| `double` | `DOUBLE`, or `FLOAT` (promoted) | Float64, or Float32 |
| `date` | `INT32` `DATE` | Date32 |
| `timestamp` | `INT64` `TIMESTAMP(MICROS)`, not adjusted to UTC | Timestamp(µs) |
| `timestamptz` | `INT64` `TIMESTAMP(MICROS)`, adjusted to UTC, or the legacy `TIMESTAMP_MICROS` (which is) | Timestamp(µs, a zone) |
| `string` | `BYTE_ARRAY` `STRING` | Utf8 |
| `binary` | `BYTE_ARRAY` with no logical type | Binary |

Anything else is refused, with the hint to reshape the file with `shapeshift shape`: milliseconds
or nanoseconds, `INT96`, an unsigned or narrower integer, a large or view string, a dictionary
the footer's Arrow schema asks for, decimals, nested types.

**What the manifest records** of each file comes from its footer:
- its rows and its size;
- each column's value count;
- each column's null count: 0 for a required column; for an optional one, the sum of its row
  groups' counts where every row group that holds a value gives one. Where a writer gave none, the
  file's count is not known and none is recorded: a count summed without one would be too few,
  which a reader answering `count(col)` from metadata would report, and a 0 recorded where the
  column holds nulls would have a reader skip the file for `IS NULL`;
- each column's lower and upper bounds, in its field type's form (a promoted column's widened),
  where every row group that holds a value gives both. The exceptions:
  - none where a float bound is NaN;
  - zeros are recorded in Iceberg's order (`-0.0` below `0.0`), which a writer may not have used;
  - a string's or a boolean's only where the file orders the column as its type does (Parquet
    2.4's column orders), and not from the deprecated statistics fields, which were compared
    signed;
  - a string's only as UTF-8;
  - none for a binary column.

  A truncated string bound (a prefix below, a successor above) is still a bound.

No column sizes, NaN counts or split offsets are recorded, as for shapeshift's own files. A run
reads each file's footer and, for a partitioned table, the columns it partitions by; nothing else.
A file must not change once it is added: its manifest entry records its size and statistics as
the run read them, and a reader that finds the file otherwise can fail, or skip rows by bounds
that no longer hold.

**The name mapping.** A file with no field ids is read through the table's name mapping
(`schema.name-mapping.default`), and a field the mapping does not name reads as null:
- where the table has no mapping, the snapshot writes one that names each current field by its
  current name;
- where the mapping lacks a current field's name, the snapshot adds it, keeping every other entry
  (old names, dropped fields', nested fields);
- a mapping that would give one name to two fields is refused.

Through a catalog, the mapping is set as a table property in the same commit (`set-properties`).
The catalog refuses the run's commit if `main` moved since the load (`assert-ref-snapshot-id`),
but its protocol has no requirement on a property's value. So a run that writes or extends
the mapping loads the table once more just before its commit: a mapping another writer changed
since the load, in a commit that left `main` where it was, refuses the run (exit 75; run it
again, on the mapping now there). The mapping is compared as the JSON it holds: written again
with other spacing or key order, it has not changed. A change landing between that look and the
commit is replaced by this run's mapping. That mapping names every current field, but a name the
change gave that is not a current field's (an old name kept for files written before a rename,
say) is lost: a file whose column carries only that name reads it as null until the mapping names
it again.

**Whose files they are.** A file under the table's location is recorded at its key there, as
shapeshift's own files are, and becomes the table's: a later compaction rewrites it, and an
expiry deletes it once no snapshot reads it. A file elsewhere (another directory, another place in
the table's store) is recorded at its path and read where it is. It is counted in
`files_outside_table`, and shapeshift never deletes it: an expiry deletes only files under the
table's location. A file under the table's `metadata/` or `resync/` is refused.

**The commit.** It is guarded, as every write's is. If another writer commits in between, the run
is refused (exit 75), and the refusal removes only the manifests the run wrote, never a file it
adds. Through a catalog, the commit asserts the table and `main`, and is not rebuilt onto a newer
head; run it again instead. `--run-id` is recorded in the snapshot: a run that finds its id
already committed reports that snapshot and adds nothing (`earlier_attempt`). `--dry-run` checks
every file and plans the snapshot, and commits nothing. One run adds at most 100,000 files (they
make one manifest); add more in several runs.

**`--summary-json`:** `command` `add-files`; `table`, `catalog`, `warehouse`, `run_id`;
`dry_run`, `committed`, `earlier_attempt`; `version` and `snapshot_id` (null unless committed,
or an earlier attempt's snapshot; `version` null through a catalog, which numbers its own
metadata files); `files` (`added`, `outside_table`); `rows_added`,
`bytes_added`, `partitions`; `name_mapping` (`written`, `extended` or `kept`). On a dry run,
`files`, `rows_added`, `bytes_added`, `partitions` and `name_mapping` describe the plan: what
a run would add, and do to the mapping.

## 8. Reject and coercion policy

Every cell of a row is computed and validated **before any value is appended**, so a rejected row
never leaves the column builders misaligned. The disposition of a value depends on three things:
whether it is *absent/null* vs *present-but-uncoercible*, whether its column is `required`, and the
schema mode.

### Lenient (`schema: infer`)

| Column | Missing / null | Uncoercible |
|---|---|---|
| optional (`required: false`) | written as **null** | written as **null** |
| `required: true` | **row rejected** (dropped, counted) | **row rejected** (dropped, counted) |

### Strict (`schema: strict`)

| Column | Missing / null | Uncoercible |
|---|---|---|
| optional (`required: false`) | written as **null** | **run aborts** |
| `required: true` | **run aborts** | **run aborts** |

In short: **lenient** never aborts — a bad optional value degrades to null, a required miss (or a
required bad value) drops just that row. **strict** never silently degrades a *value* — any
coercion failure on any column, or a required miss, aborts the whole run. A missing *optional*
value is always allowed and becomes null, in both modes.

### Rejects sidecar

`shapeshift shape` never aborts on a bad **source** line (a JSONL parse error). A line is bad
when it is not valid JSON, when it is larger than 256 MiB, or when it nests deeper than **512
levels** of objects and arrays together. Nothing real comes near that depth; the bound is what
keeps one deliberately deep line from exhausting the stack. Such lines are
counted and written to `<output>.rejects.jsonl`, one JSON object per line:
`{"line": <n>, "error": <message>, "raw": <original text>}`. Rows dropped by a lenient soft-reject
are counted in the run report (`rejected=…`); the report line printed by `shape` is:

```text
rows_in=.. rows_out=.. rejected=.. parse_errors=.. row_groups=.. bytes=..
```

---

## 9. Validation errors

`DatasetSpec::validate()` runs on load, after serde has checked the document shape (a missing
required field — `dataset`, `output`, `output.format`, a `catalog`'s `uri` or `table`, or a
column's `type` — fails there first). The structural checks and their messages:

| Condition | Message |
|---|---|
| `dataset` empty or whitespace | `` `dataset` must not be empty `` |
| `schema: strict` with no `columns` | `strict schema mode requires at least one declared column` |
| Two columns share a `name` | `` duplicate column name `<name>` `` |
| A column's `default` its `type` does not take | `` column `<name>`: its default <value> is no <type>: <why> `` |
| A `default` on a merge key or a `changes.order_by` column, under `changes:` | `` column `<name>` has a default, and it is a merge key: … `` (or a `changes.order_by` column) |
| `partition_by` names a column not in `columns` (declared/`strict` mode only) | `` partition column `<name>` is not a declared column (declare it to partition by it) `` |
| Neither `path` nor `catalog` | `` `output.path` is required (or `output.catalog` for an Iceberg table a REST catalog names) `` |
| `catalog` with `format: parquet` | `` `output.catalog` applies only to Iceberg tables (`format: iceberg`) `` |
| `catalog` and `path` both set | `` `output.path` and `output.catalog` both name the table: the catalog decides its location, so drop the path `` |
| `catalog` with an empty `uri` or `table` | `` `output.catalog` needs both a `uri` and a `table` `` |
| `catalog` with an empty `warehouse` | `` `output.catalog.warehouse` is empty: name the warehouse, or leave the key out `` |
| `catalog` with a `token`, `credential` or other secret | `` unknown field `token` … A catalog's credentials never go in a spec, which is meant to be committed: set SHAPESHIFT_CATALOG_TOKEN, or SHAPESHIFT_CATALOG_CREDENTIAL (client_id:client_secret), in the environment `` |
| `merge_on` with `format: parquet` | `` `output.merge_on` applies only to Iceberg tables (`format: iceberg`) `` |
| `merge_on` names a column twice | `` `output.merge_on` names `<name>` twice `` |
| `merge_on` names a column not in `columns` (`strict` mode only) | `` merge key `<name>` is not a declared column (declare it to merge on it) `` |
| `output.apply` without `changes:` | `` `output.apply` says how to apply a feed of changes: it needs a `changes:` block `` |
| `changes:` with `apply: upsert` and no `merge_on` | `` `changes:` applies each change to a key: set `output.merge_on` (or `output.apply: changelog` to keep every change instead) `` |
| `apply: changelog` with `merge_on`, `order_by`, or a Parquet output | it names the one to drop, or that a changelog needs `format: iceberg` |
| `changes.op` empty; no value under `insert`, `update` or `delete`; a value in two lists, or not a scalar | it names the field or the value |
| `changes.order_by` names a column twice, or (`strict` mode) one not declared | it names the column |
| `changes.tombstone_retention` that is not a duration, or without `order_by` | it names the field |
| `changes.preset` that is not one of the three | the serde error names the three |
| A column named `__shapeshift_change`, or `_op` with `apply: changelog` | the name is shapeshift's: rename the column |
| `source.csv` with a format other than `csv` or `tsv` | `` `source.csv` applies to csv and tsv sources, not <format> `` |
| `format: xml` with no `source.xml` | `` an xml source needs `source.xml.record`: the repeating element, like `/Orders/Order` `` |
| `source.xml` with a format other than `xml` | `` `source.xml` applies to xml sources, not <format> `` |
| `source.xml.record` empty, or with an empty step (`/a//b`) | `` `source.xml.record` "<path>" is not a path of element names `` |
| A `delimiter` or `quote` that is not one ASCII character, or is a line break | `` `source.csv.<key>` must be one ASCII character other than a line break `` |
| `delimiter` equal to `quote` | `` `source.csv.delimiter` and `quote` must differ `` |
| `source.csv.columns` with an empty or repeated name | `` `source.csv.columns` has an empty name ``, or `` … names `<name>` twice `` |
| `where` does not parse (§6a) | `` `where`: <what is wrong> (at character <n>) ``, then the text with a caret under the character |

When columns are declared, a partition column must be among them so Iceberg has a stable field-id
for it. In `infer` mode there are no declared columns; the check is deferred and the sink resolves
each `partition_by` name against the inferred schema (erroring at write time if it is not present).

---

## 10. Inference (what `infer` produces)

Inference samples the first `infer_sample` records (`0` = all), watches the JSON shape at each path,
and proposes a `ColumnSpec` per path with `from` unset (path = name), no transform, and
`required: false`. The rules are conservative and **widening** — inference never proposes a type it
cannot losslessly hold, so a `strict` spec derived from an inferred one is safe.

- **Flattening** (`options.flatten`, default on): nested objects expand into dotted columns; arrays
  and empty objects become `json` leaves. Off: only top-level keys become columns and a nested
  object becomes one `json` column. A bare non-object line (e.g. a scalar JSONL line) contributes
  no columns.
- **Column order** is first-seen across the sample.
- **Per-path type decision** (over all sampled values at that path; JSON `null` is ignored):
  - any array/object observed → `json`;
  - two or more distinct scalar *categories* (bool / number / string) → widen to `string`;
  - all-string and every value is RFC3339-with-time → `timestamp`;
  - all-string and every value is bare `YYYY-MM-DD` → `date`;
  - all-string otherwise → `string`;
  - number category with any float value → `float64` (int + float widen to `float64`); all-integer
    → `int64`;
  - all-bool → `bool`;
  - only nulls ever seen → `string` (the lossless default).
- **Date vs timestamp detection**: a value counts as a date only if it is exactly ten characters
  `YYYY-MM-DD`; as a timestamp only if it contains `T` and parses as RFC3339.

Inference must yield at least one column for a run to proceed; an all-empty or all-scalar-line
sample in `infer` mode with no declared columns produces no schema and the run errors.

---

## 11. Spec vs CLI flags

The spec is the durable authored artifact; CLI flags on `shapeshift shape` override the matching
spec field for a single run without editing the file:

- `-i/--input` overrides `source.path`; `--format` overrides `source.format`.
- With no spec, `--delimiter`, `--no-header`, `--columns a,b,c` and `--all-strings` set
  `source.csv`, and `--xml-record <path>` sets `source.xml.record`. `infer` writes them into the
  spec it prints, and `cost` and `convert` take them too. With `--spec` they are refused: the
  spec's `source.csv` and `source.xml` say how to read its input.
- `-o/--output` overrides `output.path`; `--to` overrides `output.format`; `--compression`
  overrides `output.compression`.
- `--dataset` overrides `dataset`.
- `--partition-by` overrides `output.partition_by`; `--merge-on` overrides `output.merge_on`
  (comma-separate a composite key).
- `--where <expr>` overrides `where`. `infer --where <expr>` samples only the records it keeps,
  and writes it into the spec it prints.
- `--catalog <uri> --table <ns>.<name>` (always together, never with `-o`) override
  `output.catalog`, set aside the spec's `output.path`, and make the output Iceberg unless `--to`
  says otherwise. `--warehouse <name>` overrides `output.catalog.warehouse`; it needs a catalog,
  from the flags or the spec. `--insecure-catalog` (no spec field) lets the catalog's credentials
  go over plain http to another machine (§5a); it needs a catalog too. `compact` and `expire`
  take `--catalog`, `--warehouse` and `--insecure-catalog` too.

- `--from <url>` sets `source.http.url`, or `source.mysql.url` for a `mysql://` URL, or
  `source.kafka`'s brokers and topic for a `kafka://` one (and sets aside `source.path`); `--records <path>` sets `source.http.records`; `--query`,
  `--source-table`, `--watermark` and `--start` set `source.mysql`'s `query`, `table`, `cursor`
  and `start`. `--max-records`, `--max-pages` and `--max-wait` bound one run of an
  incremental endpoint or database (§2.6, rules 4 and 5; a database has no pages), and
  `--insecure-source` lets an endpoint's credentials go over plain http, a database
  connection go without TLS to another machine, a topic's `sasl` go without `tls`, or its schema
  registry's credential go over `http://`. `--source-hosts h1,h2:5432` limits the hosts
  the source may reach, whatever the spec says: the first URL, each redirect and page (even with
  `allow_other_origins`), and a database's hosts as its driver reads them (several in one URL,
  or a `host=` parameter); a host alone takes any port. The check is on the name as written, not
  the address it resolves to: a name the list allows reaches whatever its DNS answers. It is for
  a runner that holds runs to a list of its own. None of these has a spec field, since each is
  about one run.

`--run-id <id>` has no spec field either: it names one run of a spec, not the spec. It is recorded
in the snapshot (`shapeshift.run-id`), and a run whose id the table already holds commits nothing
and reports that snapshot (Iceberg only; 1–128 letters, digits, `.`, `_`, `:` or `-`).

With no `-s/--spec`, `shape` infers a spec on the fly (then `--input` and `--output`, or
`--catalog` and `--table`, are required),
which is equivalent to running `infer` and immediately shaping with the result.

Flags that only change how a run reports, not what it writes, have no spec field: `--summary-json`
prints one JSON document (`summary_version: 1`) on stdout in place of the text report — the
counts, the table version and snapshot committed, the merge and drift summaries, or the error
and its kind. The README's "Script it" section lists its fields. `--metrics-file <path>` writes
the same run's numbers to a file in the Prometheus text format on exit, failed runs included
(the README's "Monitor it" section).

---

## 12. Example specs

### 12.1 Minimal (infer mode)

Everything defaults: JSONL in, Parquet out, schema inferred, Snappy, flatten on, 50 000-row groups,
1 000-record sample. Every column is inferred.

```yaml
dataset: events
output:
  format: parquet
  path: ./out/events.parquet
```

### 12.2 Strict billing spec (declared columns + transforms)

Writes exactly these columns; because `schema: strict`, a required miss or any coercion failure
aborts the run. Nested selection, a money normalization, case-folding, and temporal typing are all
shown. (This is the spec shipped at `examples/billing.spec.yaml`.)

```yaml
dataset: billing
source:
  format: jsonl
output:
  format: parquet          # switch to `iceberg` to write an Iceberg v2 table dir
  path: ./out/billing.parquet
  compression: snappy
schema: strict
columns:
  - name: id
    from: id
    type: int64
    required: true         # a row without an integer id aborts (strict)
  - name: plan
    from: user.plan        # nested selection
    type: string
    transform: uppercase
  - name: customer
    from: user.name
    type: string
  - name: amount_cents
    from: amount
    type: int64
    transform: dollars_to_cents   # 12.50 → 1250
  - name: day
    from: day
    type: date             # "2026-07-13" → a DATE column
  - name: event_at
    from: event_at
    type: timestamp        # RFC3339 → a TIMESTAMP column
  - name: active
    from: active
    type: bool
options:
  row_group_rows: 50000
```

### 12.3 Iceberg output (infer mode, whole-record capture, declared partition column)

Writes a self-contained Iceberg v2 table directory, identity-partitioned by `region`: rows fan out
to one data file per distinct value under `data/region=<value>/`. `region` is declared so it can
appear in `partition_by`; the whole record is also captured losslessly in a `json` column.

```yaml
dataset: orders
source:
  format: jsonl
output:
  format: iceberg
  path: ./warehouse/orders     # Iceberg table root directory (no catalog server)
  compression: snappy
  partition_by: [region]       # identity partitioning: one data file per region under data/region=<value>/
schema: infer                  # order_id/region/total_cents/payload are pinned; other fields ride along
columns:
  - name: order_id
    from: id
    type: int64
    required: true
  - name: region
    from: geo.region           # nested selection
    type: string
    transform: lowercase
  - name: total_cents
    from: total
    type: int64
    transform: dollars_to_cents
  - name: payload
    from: $                     # whole record kept losslessly as a JSON string
    type: json
options:
  row_group_rows: 50000
```

Inspect either output with `shapeshift inspect <path>` (auto-detects a Parquet file vs an Iceberg
table directory).

---

## 13. v0.1 limits that touch the spec

- `partition_by` applies **identity and hidden (transform) partitioning** — one data file per
  distinct combination of the *transformed* partition values, under nested Hive-style directories.
  Transforms: `bucket(N, col)`, `truncate(W, col)`, `year|month|day|hour(col)` (§2.3 lists the
  type-applicability rules). A partitioned table
  needs **at least one row** (a zero-row input has no partition to write and is refused). For `parquet`
  output `partition_by` is ignored (a single file is written).
- Iceberg supports **append-to-existing / multi-snapshot** (`--append`) with **additive schema
  evolution** — new *optional* columns are welcomed (existing columns keep their field-ids, old
  rows read the new column as null); dropping, renaming, or re-typing a column, or adding a
  *required* column, is refused, and the partition spec must match — all checked at `create`
  time (before any data is written). Another engine's `int`, `float` or `timestamptz` column is
  written by declaring it `int32`, `float32` or `timestamptz`; declared `int64`, `float64` or
  `timestamp` it is a re-type, and the refusal names the type to declare. Concurrent writers are **guarded**: a commit creates the
  next `metadata.json` only if no other writer did, and the loser fails with a commit conflict
  (CLI exit status 75) having published nothing — run it again. Through a REST catalog
  (`output.catalog`) the catalog checks the commit, with the same exit status for a loser. A
  pulled run that resumed from the table's position (a topic, a database's table, an endpoint)
  reads it again just before its commit, and one another writer moved meanwhile exits 75 too,
  writing nothing (one more read of the table's metadata a run).
- `compression: zstd` is **off by default** (the musl-static binary links no C codecs) — it returns
  a clear error there; use `snappy`/`uncompressed`, or build with `--features zstd` (the opt-in fat
  build) to enable it for both Parquet and Iceberg.
- Both `source.format`s stream with bounded RAM: `jsonl` a line at a time, `json-array` an element
  at a time.
- Object-store output (S3/GCS/Azure) ships behind the CLI's `object_store` feature (off the default
  musl-static binary); Iceberg tables are **location-anchored** (absolute paths, valid where
  written). A moved or copied table is still **readable** via DuckDB's
  `iceberg_scan('<new path>', allow_moved_paths=true)` (verified for partitioned and multi-snapshot
  tables), and shapeshift reads and writes it where it is, however many times it has moved: a path
  recorded under any directory the table has been written at is read at the same key where it is
  now. `inspect` says the table has moved, and a write into it warns. `shapeshift relocate`
  (0.5; no spec) re-anchors it so any engine reads it with no flag: it rewrites the metadata,
  manifests and position-delete files that name the old places, never a data file, and keeps
  every snapshot.
- `merge_on` is guarded like `--append` (of two writers on one version, the second exits 75 having
  published nothing), and leaves position-delete files in place until the table is compacted
  (`shapeshift compact`, which takes no spec). A key column's type is checked when the schema is
  known (at write time in `infer` mode).

---

*shapeshift v0.1 — © 2026 Nicholas Lu Chee Seng and the shapeshift contributors. Apache-2.0.
Repository: https://github.com/lucheeseng827/shapeshift*
