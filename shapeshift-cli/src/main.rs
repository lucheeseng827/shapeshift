//! `shapeshift` — infer a dataset spec from a sample of the input, shape JSONL, JSON, CSV, TSV or
//! XML (or a pulled source) into Parquet or an Iceberg table, inspect the output, and price a
//! run against Fivetran-style MAR billing.

use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{anyhow, bail, Context, Result};
use clap::{Parser, Subcommand, ValueEnum};
use serde_json::Value;

use shapeshift_core::{
    estimate_mar, infer_columns, CatalogSpec, ChangeReport, ColumnSpec, Compression, CsvOptions,
    CsvTypes, DatasetSpec, DriftPolicy, DriftReport, FilterReport, MarInputs, MergeSummary,
    OutputFormat, OutputSpec, Predicate, PushOutcome, Record, RecordBatch, SchemaMode, ShapeError,
    Shaper, Sink, SinkSummary, SourceFormat, SourceSpec, XmlOptions,
};
use shapeshift_iceberg::IcebergSink;
use shapeshift_json::{
    is_rereadable, is_stdin, open_source, JsonError, OwnedTape, RecordSource, TapeJsonArrayReader,
    TapeJsonlReader, TapeRecord, TapeSource,
};
use shapeshift_parquet::ParquetSink;

mod check;
mod job;
mod lag;
mod mcp;
mod plan;
mod spark_job;
mod sync;
mod verify;

/// shapeshift — a streaming JSON, CSV, XML, Avro and Parquet → Parquet/Iceberg shaper.
#[derive(Parser)]
#[command(name = "shapeshift", version, about, long_about = None)]
struct Cli {
    /// Increase log verbosity (-v = debug, -vv = trace).
    #[arg(short, long, action = clap::ArgAction::Count, global = true)]
    verbose: u8,

    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Infer a dataset spec from a sample of the input and print it (ready to edit).
    Infer(InferArgs),
    /// Shape JSONL, JSON, CSV, TSV or XML (or a pulled source) into Parquet or an Iceberg table.
    Shape(Box<ShapeArgs>),
    /// Inspect a Parquet file or Iceberg table (schema + row count).
    Inspect(InspectArgs),
    /// Compact an Iceberg table: apply every delete and pack small files, in one
    /// `replace` snapshot.
    Compact(CompactArgs),
    /// Add Parquet files that already exist to an Iceberg table, in place: one append snapshot
    /// whose manifest lists them, each described from its footer. No row is rewritten and no
    /// file is copied, moved or deleted. Every file is checked first; one the table could not
    /// read refuses the run, every problem named, and nothing is committed.
    AddFiles(AddFilesArgs),
    /// Expire old snapshots of an Iceberg table and delete the files only they read.
    Expire(ExpireArgs),
    /// Check an Iceberg table another engine writes (Spark, Flink, PyIceberg) against a
    /// spec's quality rules: only the data files added since a snapshot, with the table's
    /// freshness and the rows each snapshot added. Read-only; exits 1 on a breach.
    Check(check::CheckArgs),
    /// How far a consumer group is behind on a Kafka topic, whichever engine reads it: per
    /// partition, the high watermark against the group's committed offset, and the age of the
    /// oldest record it has yet to read. Read-only (it joins no group); exits 1 past
    /// `--max-lag`. A build with `--features kafka`.
    Lag(lag::LagArgs),
    /// A streaming job's health in one look, whichever cluster runs it: a Flink job's state,
    /// checkpoints, restarts, backpressure and records in and out, from its JobManager's REST
    /// API. Read-only; exits 1 when the job is not running or its latest checkpoint is past
    /// `--max-checkpoint-age`. A build with `--features http`.
    Job(job::JobArgs),
    /// One bounded step of keeping a table level with a database table: the next chunk of its
    /// seed (by primary key) and its change feed (`source.kafka`), committed in one snapshot
    /// with both positions and the state. `sync status` prints what the table records.
    Sync(sync::SyncArgs),
    /// What running a spec would do to the table it writes, before it runs: the schema after
    /// the change, the partitioning, and whether the write would be accepted, and if not, why
    /// and what would work instead. Reads the table's metadata only; exits 1 on a breaking
    /// change, so a CI job can run it on a pull request that edits a spec.
    Plan(plan::PlanArgs),
    /// Re-anchor an Iceberg table that was copied or moved, so every path it records names
    /// where it is now and any engine reads it with no flag.
    Relocate(RelocateArgs),
    /// Price a shape against a managed vendor's MAR (Monthly Active Rows) rate.
    Cost(CostArgs),
    /// Convert CSV, TSV, XML or a JSON array to JSON Lines: one record per line, the
    /// records shapeshift would read.
    Convert(ConvertArgs),
    /// Serve shapeshift's tools to an AI agent over the Model Context Protocol (stdio).
    /// Read-only: it looks at files under --root, or at a running console (--console).
    Mcp(McpArgs),
    /// Referee a topic copied to a new cluster: compare a sample of both sides' records, their
    /// consumer groups, schemas and settings, and rule whether the copy is level, fenced and
    /// proven. Read-only. A build with `--features transition`.
    #[cfg(feature = "transition")]
    Transition(TransitionArgs),
    /// A build without the referee still knows the word, so `transition` says how to get it.
    /// Hidden from --help: this build has no referee.
    #[cfg(not(feature = "transition"))]
    #[command(hide = true, disable_help_flag = true)]
    Transition {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, hide = true)]
        _args: Vec<String>,
    },
    /// Serve a local web console over the shaper (infer/shape/inspect/cost).
    /// Requires a build with `--features serve`.
    #[cfg(feature = "serve")]
    Serve(ServeArgs),
    /// A build without the console still knows the word, so `serve` says how to get it
    /// instead of clap suggesting `expire`. Hidden from --help: this build has no console.
    #[cfg(not(feature = "serve"))]
    #[command(hide = true, disable_help_flag = true)]
    Serve {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, hide = true)]
        _args: Vec<String>,
    },
}

#[derive(Copy, Clone, ValueEnum)]
enum CliSourceFormat {
    Jsonl,
    JsonArray,
    Csv,
    Tsv,
    Xml,
    /// An Avro Object Container File (its schema in its header).
    Avro,
    /// A Parquet file.
    Parquet,
}
impl From<CliSourceFormat> for SourceFormat {
    fn from(v: CliSourceFormat) -> Self {
        match v {
            CliSourceFormat::Jsonl => SourceFormat::Jsonl,
            CliSourceFormat::JsonArray => SourceFormat::JsonArray,
            CliSourceFormat::Csv => SourceFormat::Csv,
            CliSourceFormat::Tsv => SourceFormat::Tsv,
            CliSourceFormat::Xml => SourceFormat::Xml,
            CliSourceFormat::Avro => SourceFormat::Avro,
            CliSourceFormat::Parquet => SourceFormat::Parquet,
        }
    }
}

/// Whether the regular file at `path` ends as a Parquet file does: its footer's length, then
/// `PAR1`, after the leading `PAR1`.
/// Whether `a` and `b` are one file: the same device and inode where there are such (a hard
/// link to it is the file too), else the same canonical path. Two paths that do not both
/// resolve are not taken for one.
pub(crate) fn same_file(a: &Path, b: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if let (Ok(x), Ok(y)) = (std::fs::metadata(a), std::fs::metadata(b)) {
            return x.dev() == y.dev() && x.ino() == y.ino();
        }
        false
    }
    #[cfg(not(unix))]
    {
        matches!(
            (std::fs::canonicalize(a), std::fs::canonicalize(b)),
            (Ok(x), Ok(y)) if x == y
        )
    }
}

fn parquet_tail(path: &Path) -> bool {
    use std::io::{Read, Seek, SeekFrom};
    let Ok(mut f) = std::fs::File::open(path) else {
        return false;
    };
    // The footer's length, then `PAR1`: a length the file can hold (the leading magic, the
    // footer, its length and the trailing magic), so a text file that merely ends in `PAR1`
    // is not taken for one.
    let mut tail = [0u8; 8];
    let Ok(len) = f.metadata().map(|m| m.len()) else {
        return false;
    };
    len >= 12
        && f.seek(SeekFrom::End(-8)).is_ok()
        && f.read_exact(&mut tail).is_ok()
        && &tail[4..] == b"PAR1"
        && {
            let footer = u64::from(u32::from_le_bytes([tail[0], tail[1], tail[2], tail[3]]));
            footer > 0 && footer + 12 <= len
        }
        // And the footer is Parquet's metadata, read as a reader reads it: a text file whose
        // last bytes only look like a length is still text.
        && shapeshift_parquet::inspect(path).is_ok()
}

/// A Parquet or Avro file read as a text format: what it is, and the `--format` that reads it,
/// rather than a parse error for every line of it.
fn misread_binary(path: &Path, format: SourceFormat) -> Option<String> {
    // Only a regular file is read twice: a pipe or `/dev/stdin` would lose what the sniff read.
    if format.is_binary_file() || is_stdin(path) || !shapeshift_json::is_rereadable(path) {
        return None;
    }
    let mut head = Vec::with_capacity(4);
    std::io::Read::read_to_end(
        &mut std::io::Read::take(std::fs::File::open(path).ok()?, 4),
        &mut head,
    )
    .ok()?;
    let (what, flag) = match head.as_slice() {
        // A Parquet file ends with its magic too: a text file that starts `PAR1` (a CSV header
        // of that name) is read as the text it is.
        b"PAR1" if parquet_tail(path) => ("a Parquet file", "parquet"),
        b"Obj\x01" => ("an Avro container file", "avro"),
        _ => return None,
    };
    Some(format!(
        "{} is {what}, not {}: read it with --format {flag} (`source.format: {flag}`)",
        display_input(path),
        format.name()
    ))
}

/// An input's records, whatever its format: [`open_source`]'s, and a Parquet file's, which is
/// read through Arrow ([`shapeshift_parquet::ParquetRecords`]).
fn open_records(path: &Path, source: &SourceSpec) -> std::result::Result<RecordSource, JsonError> {
    if let Some(e) = misread_binary(path, source.format) {
        return Err(JsonError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            e,
        )));
    }
    if source.format != SourceFormat::Parquet {
        return open_source(path, source);
    }
    let rows = open_parquet(path)?;
    Ok(Box::new(rows.map(|r| r.map_err(parquet_io))))
}

/// A Parquet input's rows: a file, never standard input (it is read from its footer).
fn open_parquet(path: &Path) -> std::result::Result<shapeshift_parquet::ParquetRecords, JsonError> {
    if is_stdin(path) {
        return Err(JsonError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "a Parquet input is read from its footer, so it is a file: name it (not `-`)",
        )));
    }
    shapeshift_parquet::ParquetRecords::open(path).map_err(parquet_io)
}

fn parquet_io(e: ShapeError) -> JsonError {
    JsonError::Io(std::io::Error::other(e.to_string()))
}

/// A Parquet file's rows straight onto the tape, and as values for inference, off one reader.
struct ParquetTape(shapeshift_parquet::ParquetRecords);

impl TapeSource for ParquetTape {
    fn next_tape(&mut self) -> Option<std::result::Result<shapeshift_json::Tape<'_>, JsonError>> {
        self.0.next_tape().map(|r| r.map_err(parquet_io))
    }

    fn next_owned(&mut self) -> Option<std::result::Result<serde_json::Value, JsonError>> {
        self.0.next().map(|r| r.map_err(parquet_io))
    }
}

/// How to read a CSV, TSV or XML input when there is no spec to say (with a spec, its
/// `source.csv` / `source.xml` say it). The same flags on every command that reads one.
#[derive(clap::Args, Clone, Default)]
struct SourceOpts {
    /// CSV/TSV: the field separator (default `,` for csv, a tab for tsv).
    #[arg(long, value_name = "CHAR")]
    delimiter: Option<char>,
    /// CSV/TSV: the first row is data, not column names.
    #[arg(long)]
    no_header: bool,
    /// CSV/TSV: the column names, comma-separated, in order (instead of the header's).
    #[arg(long, value_delimiter = ',', value_name = "NAMES")]
    columns: Vec<String>,
    /// CSV/TSV: read every field as a string, with no number or boolean detection.
    #[arg(long)]
    all_strings: bool,
    /// XML: the element that is one record: `/Orders/Order` from the root, or `Order` at
    /// any depth.
    #[arg(long, value_name = "PATH")]
    xml_record: Option<String>,
}

impl SourceOpts {
    /// Whether any of these flags was given.
    fn given(&self) -> bool {
        self.delimiter.is_some()
            || self.no_header
            || !self.columns.is_empty()
            || self.all_strings
            || self.xml_record.is_some()
    }

    /// The source these flags describe, for `format`, checked as a spec's would be.
    fn spec(&self, format: SourceFormat, path: Option<String>) -> Result<SourceSpec> {
        let mut s = SourceSpec::of(format);
        s.path = path;
        if self.delimiter.is_some()
            || self.no_header
            || !self.columns.is_empty()
            || self.all_strings
        {
            s.csv = Some(CsvOptions {
                header: !self.no_header,
                columns: self.columns.clone(),
                delimiter: self.delimiter,
                types: if self.all_strings {
                    CsvTypes::Strings
                } else {
                    CsvTypes::Auto
                },
                ..CsvOptions::default()
            });
        }
        if let Some(record) = &self.xml_record {
            s.xml = Some(XmlOptions {
                record: record.clone(),
            });
        }
        s.validate().map_err(|e| {
            anyhow!(
                "{}",
                e.to_string()
                    .replace("source.xml.record", "--xml-record")
                    .replace("`source.xml`", "--xml-record")
                    .replace("source.csv.columns", "--columns")
                    .replace("source.csv.delimiter", "--delimiter")
                    .replace(
                        "`source.csv`",
                        "--delimiter, --no-header, --columns and --all-strings",
                    )
            )
        })?;
        Ok(s)
    }
}

#[derive(Parser)]
struct ConvertArgs {
    /// Input file, or `-` for standard input.
    #[arg(short, long)]
    input: PathBuf,
    /// Input format.
    #[arg(long, value_enum)]
    format: CliSourceFormat,
    #[command(flatten)]
    source: SourceOpts,
    /// Write here (replaced whole, only once every record is read); default standard output.
    #[arg(short, long)]
    output: Option<PathBuf>,
    /// Leave out a record that does not parse (reported on standard error, with its line)
    /// instead of stopping at the first.
    #[arg(long)]
    skip_bad: bool,
    /// Stop after this many records.
    #[arg(long)]
    limit: Option<u64>,
}

#[derive(Copy, Clone, ValueEnum)]
enum CliOutputFormat {
    Parquet,
    Iceberg,
}
impl From<CliOutputFormat> for OutputFormat {
    fn from(v: CliOutputFormat) -> Self {
        match v {
            CliOutputFormat::Parquet => OutputFormat::Parquet,
            CliOutputFormat::Iceberg => OutputFormat::Iceberg,
        }
    }
}

#[derive(Copy, Clone, ValueEnum)]
enum CliCompression {
    Snappy,
    Zstd,
    Uncompressed,
}
impl From<CliCompression> for Compression {
    fn from(v: CliCompression) -> Self {
        match v {
            CliCompression::Snappy => Compression::Snappy,
            CliCompression::Zstd => Compression::Zstd,
            CliCompression::Uncompressed => Compression::Uncompressed,
        }
    }
}

#[derive(Copy, Clone, ValueEnum)]
enum CliDriftPolicy {
    Ignore,
    Warn,
    Rescue,
    Quarantine,
    Error,
}
impl From<CliDriftPolicy> for DriftPolicy {
    fn from(v: CliDriftPolicy) -> Self {
        match v {
            CliDriftPolicy::Ignore => DriftPolicy::Ignore,
            CliDriftPolicy::Warn => DriftPolicy::Warn,
            CliDriftPolicy::Rescue => DriftPolicy::Rescue,
            CliDriftPolicy::Quarantine => DriftPolicy::Quarantine,
            CliDriftPolicy::Error => DriftPolicy::Error,
        }
    }
}

#[derive(Parser)]
struct InferArgs {
    /// Input file to sample, or `-` for standard input.
    #[arg(short, long)]
    input: PathBuf,
    /// Input format.
    #[arg(long, value_enum, default_value_t = CliSourceFormat::Jsonl)]
    format: CliSourceFormat,
    #[command(flatten)]
    source: SourceOpts,
    /// Records to sample (0 = whole file).
    #[arg(long, default_value_t = 1000)]
    sample: usize,
    /// Do not flatten nested objects into dotted columns.
    #[arg(long)]
    no_flatten: bool,
    /// Dataset name (defaults to the input file stem).
    #[arg(long)]
    dataset: Option<String>,
    /// Sample only the records this keeps, and write it into the spec as `where`: a
    /// subset of SQL's WHERE over source paths, e.g. `record_type = 'gate'` (see the
    /// spec reference).
    #[arg(long = "where", value_name = "EXPR")]
    filter: Option<String>,
    /// Write the spec here instead of printing it.
    #[arg(short, long)]
    out: Option<PathBuf>,
}

#[derive(Parser)]
struct ShapeArgs {
    /// Dataset spec (YAML/JSON). Optional — omit to infer from --input on the fly.
    #[arg(short, long)]
    spec: Option<PathBuf>,
    /// Input file, or `-` for standard input (overrides the spec's source path).
    #[arg(short, long)]
    input: Option<PathBuf>,
    /// Output path (overrides the spec). A file/dir for parquet; a table dir for iceberg.
    #[arg(short, long)]
    output: Option<String>,
    /// Output format (overrides the spec).
    #[arg(long, value_enum)]
    to: Option<CliOutputFormat>,
    /// Input format when inferring without a spec.
    #[arg(long, value_enum, default_value_t = CliSourceFormat::Jsonl)]
    format: CliSourceFormat,
    #[command(flatten)]
    source: SourceOpts,
    /// Compression (overrides the spec).
    #[arg(long, value_enum)]
    compression: Option<CliCompression>,
    /// Dataset name when inferring without a spec.
    #[arg(long)]
    dataset: Option<String>,
    /// Append a new Iceberg snapshot onto an existing table (schema must match) instead
    /// of writing a fresh single-snapshot table. Iceberg only.
    #[arg(long)]
    append: bool,
    /// Partition the Iceberg table (overrides the spec's `partition_by`). Each entry is
    /// a column (identity) or a hidden-transform expression: `bucket(N, col)`,
    /// `truncate(W, col)`, `year|month|day|hour(col)`. Comma-separate entries or repeat
    /// the flag — commas inside `(...)` do not split. Iceberg only; partition on
    /// low-cardinality transforms.
    #[arg(long)]
    partition_by: Vec<String>,
    /// Shape only the source records this keeps (overrides the spec's `where`): a subset
    /// of SQL's WHERE over source paths, e.g. `record_type = 'gate' and status >= 500`.
    /// A record it does not keep is counted as filtered, not rejected, and never reaches
    /// inference, drift detection or the table.
    #[arg(long = "where", value_name = "EXPR")]
    filter: Option<String>,
    /// Merge (upsert) on these key columns instead of appending (overrides the spec's
    /// `merge_on`): each row replaces any row already in the table with the same key, and
    /// a key repeated in the input keeps its last occurrence. Creates the table if there
    /// is none. Comma-separate a composite key or repeat the flag. Iceberg only (a local
    /// table, or an object-store URL in a build with the `object_store` feature).
    #[arg(long, value_delimiter = ',')]
    merge_on: Vec<String>,
    /// Commit to an Iceberg table through the REST catalog at this URI
    /// (`http(s)://host:port`) instead of writing a table directory: the catalog names the
    /// table's location and is its commit point (overrides the spec's `output.catalog`).
    /// Needs --table and implies --to iceberg. A table the catalog lacks is created empty
    /// in an existing namespace; one that holds data needs --append or --merge-on. An
    /// append another writer beat to the commit is rebuilt onto the new head and committed
    /// again; a merge is not (exit 75). A build with the `object_store` feature.
    /// SHAPESHIFT_CATALOG_LOCATIONS (the URLs of directories, comma-separated) bounds where
    /// the catalog's tables may be: one it places elsewhere is refused before anything is
    /// written there.
    #[arg(long, requires = "table", conflicts_with = "output")]
    catalog: Option<String>,
    /// The catalog's table, `<namespace>.<name>` (with --catalog).
    #[arg(long, requires = "catalog", conflicts_with = "output")]
    table: Option<String>,
    /// Which of the catalog's warehouses holds the table (overrides the spec's
    /// `output.catalog.warehouse`): a Polaris catalog's name, a Lakekeeper warehouse. The
    /// catalog's credentials come from the environment: SHAPESHIFT_CATALOG_TOKEN, or
    /// SHAPESHIFT_CATALOG_CREDENTIAL (client_id:client_secret, exchanged for a token).
    #[arg(long)]
    warehouse: Option<String>,
    /// Insecure mode: let the catalog's credentials go over plain `http://` to another
    /// machine (a compose network's `http://polaris:8181`). Without it they go only over
    /// https, or to this machine, since anyone on the path could read the token or secret.
    /// For a network trusted on its own terms; each run warns.
    #[arg(long)]
    insecure_catalog: bool,
    /// What to do when the source's shape outgrows the schema (overrides the spec's
    /// `drift.policy`): `ignore` (no detection), `warn` (default — count and report
    /// what the schema drops), `rescue` (keep the dropped values in a json catch-all
    /// column), `quarantine` (reject drifted rows so the output stays on-schema), or
    /// `error` (fail the run on the first drift).
    #[arg(long, value_enum)]
    on_drift: Option<CliDriftPolicy>,
    /// Name of the catch-all column under `--on-drift rescue` (default `_rescued`).
    #[arg(long)]
    rescue_column: Option<String>,
    /// Overlap encoding/compressing a row group with shaping the next one, on a writer
    /// thread. On by default (`auto`); never changes the output, only who waits.
    #[arg(long, value_enum, default_value_t = CliPipeline::Auto)]
    pipeline: CliPipeline,
    /// Name this run, for an orchestrator that may start it more than once (a retry, or
    /// another worker taking over from one that went quiet). The id is recorded in the
    /// snapshot (`shapeshift.run-id`). A run whose id the table already holds commits
    /// nothing and reports that snapshot, so a retry can never append the rows twice.
    /// Iceberg tables only; 1–128 letters, digits, `.`, `_`, `:` or `-`.
    #[arg(long, value_name = "ID", value_parser = parse_run_id)]
    run_id: Option<String>,
    /// Print one JSON summary to stdout instead of the text report (`summary_version: 1`;
    /// see the README). On failure stdout carries a JSON error instead; the exit status
    /// is unchanged.
    #[arg(long)]
    summary_json: bool,
    /// On exit, write the run's numbers to this file in the Prometheus text format (for
    /// node_exporter's textfile collector or any file scraper), replacing it whole. A failed
    /// run writes it too. Off unless given: nothing is kept or written otherwise.
    #[arg(long, value_name = "PATH")]
    metrics_file: Option<PathBuf>,
    /// Pull the records from this http(s) endpoint, or the rows from this
    /// `mysql://user@host/db` or `postgres://user@host/db` (`postgresql://`), instead of a
    /// file (sets the spec's `source.http.url`, `source.mysql.url` or `source.postgres.url`).
    /// An endpoint's paging, credentials and cursor come from the spec's `source.http`;
    /// without a spec it is one request whose JSON body is the records (an array, or
    /// `--records`). A database reads `--query` or `--source-table`. A build with the
    /// `http`, `mysql` or `postgres` feature.
    #[arg(long, value_name = "URL", conflicts_with = "input")]
    from: Option<String>,
    /// Where a JSON response's records are, as a path (`data.items`), with --from
    /// (overrides the spec's `source.http.records`).
    #[arg(long, value_name = "PATH")]
    records: Option<String>,
    /// The `SELECT` a database source runs (overrides `source.mysql.query` or
    /// `source.postgres.query`). With
    /// --watermark it names `:cursor`: `select … where updated_at >= :cursor order by
    /// updated_at`.
    #[arg(long, value_name = "SQL", conflicts_with = "source_table")]
    query: Option<String>,
    /// The table a database source reads, by --watermark and its primary key (overrides
    /// `source.mysql.table` or `source.postgres.table`).
    #[arg(long, value_name = "TABLE")]
    source_table: Option<String>,
    /// The column a database source's position follows (`updated_at`, an id): the run reads
    /// what is new since the table's position (overrides `source.mysql.cursor` or
    /// `source.postgres.cursor`).
    #[arg(long, value_name = "COLUMN")]
    watermark: Option<String>,
    /// A database source's first lower bound (`2020-01-01`, `0`), for when the table records
    /// no position yet (overrides `source.mysql.start` or `source.postgres.start`).
    #[arg(long, value_name = "VALUE")]
    start: Option<String>,
    /// Stop an incremental source's run after this many new records (re-read ones are
    /// not counted). Without a tiebreak the run reads on to the end of the group of
    /// records sharing the last value. The next run goes on from there.
    #[arg(long, value_name = "N")]
    max_records: Option<u64>,
    /// Stop an incremental source's run after this many pages, counted from the first
    /// with a new record (a log's pages are its segments).
    #[arg(long, value_name = "N")]
    max_pages: Option<u64>,
    /// Stop an incremental source's run once this long has passed since its first new
    /// record (`30s`, `10m`).
    #[arg(long, value_name = "DURATION")]
    max_wait: Option<String>,
    /// Insecure mode: let an endpoint's credentials go over plain `http://` to another
    /// machine, or connect to a database on another machine without TLS. Without it they go
    /// only over https (TLS), or to this machine.
    #[arg(long)]
    insecure_source: bool,
    /// The only hosts the source may connect to (`host` or `host:port`, comma-separated),
    /// whatever its spec says: the first URL, each redirect and page, a database's hosts as its
    /// driver reads them. For a runner that holds runs to a list of its own (a worker's
    /// `--allow-source`). Unset: no limit. Each is the name asked for: through a proxy the
    /// environment names, the proxy decides where the connection lands.
    #[arg(long, value_name = "HOSTS", value_delimiter = ',')]
    source_hosts: Vec<String>,
    /// Set by `shapeshift sync`: this run is a sync step (its seed, then its feed).
    #[arg(skip)]
    sync_step: bool,
    /// Set by `shapeshift sync --into`: the step is a rebuild's, whose feed starts at its end
    /// (see `cmd_shape`).
    #[arg(skip)]
    rebuild: bool,
    /// Set by `shapeshift sync --replay-from`: the step reads its feed from the position this
    /// snapshot of the table recorded.
    #[arg(skip)]
    replay_from: Option<i64>,
}

#[derive(Copy, Clone, PartialEq, Eq, ValueEnum)]
enum CliPipeline {
    /// The measured default: on.
    Auto,
    On,
    Off,
}

impl CliPipeline {
    /// On everywhere, now that the tape reader removed the reason it wasn't.
    ///
    /// This default was previously *off* on musl, and the reasoning was sound at the
    /// time: musl's malloc takes a single global lock, so a second allocating thread
    /// contended rather than scaled, and the overlap measured −9% there against +19% on
    /// glibc. What changed is not the allocator but how much the shaper asks of it —
    /// parsing onto a reusable tape stopped allocating per record, so there is no longer
    /// a lock to fight over. The same A/B now reads **+10% on musl** and +22% on glibc
    /// (BENCHMARKS.md §7).
    fn enabled(self) -> bool {
        match self {
            CliPipeline::On | CliPipeline::Auto => true,
            CliPipeline::Off => false,
        }
    }
}

#[derive(Parser)]
struct InspectArgs {
    /// A Parquet file or an Iceberg table directory.
    path: PathBuf,
}

#[derive(Parser)]
struct CompactArgs {
    /// The Iceberg table: a directory, or an `s3://` / `gs://` / `az://` / `file://` URL
    /// (in a build with `--features object_store`); with --catalog, `<namespace>.<name>`.
    table: String,
    /// Maintain the table through the REST catalog at this URI (`http(s)://host:port`);
    /// TABLE is then the catalog's `<namespace>.<name>`. The table's files are read and
    /// written where the catalog says, and the commit goes through the catalog, asserting
    /// the table and its refs are as read: another writer's commit in between refuses it
    /// (exit 75), and it is not retried. A build with the `object_store` feature.
    #[arg(long)]
    catalog: Option<String>,
    /// Which of the catalog's warehouses holds the table (with --catalog). Credentials
    /// come from the environment: SHAPESHIFT_CATALOG_TOKEN, or SHAPESHIFT_CATALOG_CREDENTIAL.
    #[arg(long, requires = "catalog")]
    warehouse: Option<String>,
    /// Insecure mode: let the catalog's credentials go over plain `http://` to another
    /// machine (with --catalog). Without it they go only over https, or to this machine.
    #[arg(long, requires = "catalog")]
    insecure_catalog: bool,
    /// Files smaller than this are packed together within their partition, into files
    /// of up to about this size (`512MiB`, `64M`, `1048576`). `0` packs nothing: only
    /// the files carrying deletes are rewritten.
    #[arg(long, default_value = "512MiB", value_parser = parse_size)]
    target_file_size: u64,
    /// Codec of the rewritten files.
    #[arg(long, value_enum, default_value_t = CliCompression::Snappy)]
    compression: CliCompression,
    /// Print one JSON summary to stdout instead of the text report (`summary_version: 1`;
    /// see the README). On failure stdout carries a JSON error instead; the exit status
    /// is unchanged.
    #[arg(long)]
    summary_json: bool,
    /// On exit, write the run's numbers to this file in the Prometheus text format (for
    /// node_exporter's textfile collector or any file scraper), replacing it whole. A failed
    /// run writes it too. Off unless given: nothing is kept or written otherwise.
    #[arg(long, value_name = "PATH")]
    metrics_file: Option<PathBuf>,
}

#[derive(Parser)]
struct AddFilesArgs {
    /// The Iceberg table: a directory, or an `s3://` / `gs://` / `az://` / `file://` URL
    /// (in a build with `--features object_store`); with --catalog, `<namespace>.<name>`.
    table: String,
    /// The Parquet files to add: paths, for a table in a directory; URLs in the table's own
    /// store, for a table in a store or a catalog. A file under the table's directory becomes
    /// the table's (a later compaction and expiry delete it); one elsewhere is read where it is
    /// and never deleted.
    files: Vec<String>,
    /// Also add the files this file lists, one per line (`-` reads them from stdin). Blank
    /// lines and lines starting with `#` are skipped.
    #[arg(long, value_name = "PATH")]
    from_list: Option<String>,
    /// Add the files through the REST catalog at this URI (`http(s)://host:port`); TABLE is
    /// then the catalog's `<namespace>.<name>`. The commit goes through the catalog, with the
    /// table's name mapping as a table property, asserting the table is as read: another
    /// writer's commit in between refuses it (exit 75), and it is not retried. A build with the
    /// `object_store` feature.
    #[arg(long)]
    catalog: Option<String>,
    /// Which of the catalog's warehouses holds the table (with --catalog). Credentials
    /// come from the environment: SHAPESHIFT_CATALOG_TOKEN, or SHAPESHIFT_CATALOG_CREDENTIAL.
    #[arg(long, requires = "catalog")]
    warehouse: Option<String>,
    /// Insecure mode: let the catalog's credentials go over plain `http://` to another
    /// machine (with --catalog). Without it they go only over https, or to this machine.
    #[arg(long, requires = "catalog")]
    insecure_catalog: bool,
    /// Name this run: recorded in its snapshot, so a retry of a run that committed (its answer
    /// lost, say) reports that commit and adds nothing twice.
    #[arg(long)]
    run_id: Option<String>,
    /// Check every file and plan the snapshot, and commit nothing.
    #[arg(long)]
    dry_run: bool,
    /// Print one JSON summary to stdout instead of the text report (`summary_version: 1`;
    /// see the README). On failure stdout carries a JSON error instead; the exit status
    /// is unchanged.
    #[arg(long)]
    summary_json: bool,
    /// On exit, write the run's numbers to this file in the Prometheus text format (for
    /// node_exporter's textfile collector or any file scraper), replacing it whole. A failed
    /// run writes it too. Off unless given: nothing is kept or written otherwise.
    #[arg(long, value_name = "PATH")]
    metrics_file: Option<PathBuf>,
}

#[derive(Parser)]
struct ExpireArgs {
    /// The Iceberg table: a directory, or an `s3://` / `gs://` / `az://` / `file://` URL
    /// (in a build with `--features object_store`); with --catalog, `<namespace>.<name>`.
    table: String,
    /// Maintain the table through the REST catalog at this URI (`http(s)://host:port`);
    /// TABLE is then the catalog's `<namespace>.<name>`. The table's files are read and
    /// written where the catalog says, and the commit goes through the catalog, asserting
    /// the table and its refs are as read: another writer's commit in between refuses it
    /// (exit 75), and it is not retried. A build with the `object_store` feature.
    #[arg(long)]
    catalog: Option<String>,
    /// Which of the catalog's warehouses holds the table (with --catalog). Credentials
    /// come from the environment: SHAPESHIFT_CATALOG_TOKEN, or SHAPESHIFT_CATALOG_CREDENTIAL.
    #[arg(long, requires = "catalog")]
    warehouse: Option<String>,
    /// Insecure mode: let the catalog's credentials go over plain `http://` to another
    /// machine (with --catalog). Without it they go only over https, or to this machine.
    #[arg(long, requires = "catalog")]
    insecure_catalog: bool,
    /// Expire snapshots committed longer ago than this (`5d`, `12h`, `30m`, `0s`).
    /// Iceberg's own default is five days.
    #[arg(long, default_value = "5d", value_parser = parse_duration_ms)]
    older_than: i64,
    /// Always keep the newest N snapshots of the current history, however old.
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..))]
    retain_last: u32,
    /// Report what would be expired and deleted, and change nothing.
    #[arg(long)]
    dry_run: bool,
    /// Print one JSON summary to stdout instead of the text report (`summary_version: 1`;
    /// see the README). On failure stdout carries a JSON error instead; the exit status
    /// is unchanged.
    #[arg(long)]
    summary_json: bool,
    /// On exit, write the run's numbers to this file in the Prometheus text format (for
    /// node_exporter's textfile collector or any file scraper), replacing it whole. A failed
    /// run writes it too. Off unless given: nothing is kept or written otherwise.
    #[arg(long, value_name = "PATH")]
    metrics_file: Option<PathBuf>,
}

#[derive(Parser)]
struct RelocateArgs {
    /// The Iceberg table where it is now, after any tool copied or moved it there: a
    /// directory, or an `s3://` / `gs://` / `az://` / `file://` URL (in a build with
    /// `--features object_store`). Its data files are not copied, read or rewritten.
    table: String,
    /// The original is being retired: the table keeps its identity (`table-uuid`). Needed
    /// only when a table still answers where this one was written, or that cannot be
    /// checked; otherwise a relocation is a move.
    #[arg(long, conflicts_with = "copy")]
    moved: bool,
    /// Both tables live on: give this one a new `table-uuid`, so the two can be told apart.
    #[arg(long)]
    copy: bool,
    /// Report what would be rewritten and removed, and change nothing.
    #[arg(long)]
    dry_run: bool,
    /// Then register the relocated table with the REST catalog at this URI
    /// (`http(s)://host:port`), as --table: the catalog records where its metadata file is.
    /// A name the catalog already has for another metadata file is refused, never
    /// overwritten; the same file again is already done. Credentials come from the
    /// environment, as for `shape --catalog`. A build with the `object_store` feature.
    #[arg(long, requires = "register_as")]
    catalog: Option<String>,
    /// The name to register the table under, `<namespace>.<name>` (with --catalog).
    #[arg(long = "table", id = "register_as", requires = "catalog")]
    register_as: Option<String>,
    /// Which of the catalog's warehouses to register it in (with --catalog).
    #[arg(long, requires = "catalog")]
    warehouse: Option<String>,
    /// Insecure mode: let the catalog's credentials go over plain `http://` to another
    /// machine (with --catalog).
    #[arg(long, requires = "catalog")]
    insecure_catalog: bool,
    /// Print one JSON summary to stdout instead of the text report (`summary_version: 1`;
    /// see the README). On failure stdout carries a JSON error instead; the exit status
    /// is unchanged.
    #[arg(long)]
    summary_json: bool,
    /// On exit, write the run's numbers to this file in the Prometheus text format (for
    /// node_exporter's textfile collector or any file scraper), replacing it whole. A failed
    /// run writes it too. Off unless given: nothing is kept or written otherwise.
    #[arg(long, value_name = "PATH")]
    metrics_file: Option<PathBuf>,
}

/// A run id (`--run-id`), checked as the snapshot will record it.
fn parse_run_id(s: &str) -> std::result::Result<String, String> {
    shapeshift_iceberg::validate_run_id(s)
        .map(|()| s.to_string())
        .map_err(|e| e.to_string())
}

/// A duration in milliseconds: a number and a unit (`s`, `m`, `h`, `d`, `w`).
fn parse_duration_ms(s: &str) -> std::result::Result<i64, String> {
    shapeshift_core::parse_duration_ms(s)
}

/// Byte sizes, read and printed as every flag and manifest key does.
use shapeshift_core::{human_bytes, parse_size};

#[cfg(feature = "serve")]
#[derive(Parser)]
struct ServeArgs {
    /// Address to bind the console. Keep it on loopback unless you front it with
    /// your own auth/proxy — the server has no authentication of its own.
    #[arg(long, default_value = "127.0.0.1:8087")]
    addr: String,
    /// Working directory for shaped output, reject sidecars, and temp input.
    #[arg(long, default_value = "shapeshift-data")]
    data_dir: PathBuf,
    /// Extra `Host` header value to accept (repeatable). Loopback names and the bind
    /// IP are always allowed; add the hostname you reach the console by behind a proxy.
    #[arg(long = "allow-host")]
    allow_host: Vec<String>,
    /// Disable the `Host`-header allow-list entirely (only behind a trusted proxy).
    #[arg(long)]
    allow_any_host: bool,
    /// Where push connectors take records: a second listener that serves only
    /// `POST /v1/ingest/<connector>`, each post with its connector's token
    /// (e.g. `0.0.0.0:8088`). The console stays where --addr puts it.
    #[arg(long)]
    ingest_addr: Option<String>,
    /// A REST catalog for the console's Catalog page to browse, read-only (a build with
    /// `object_store`). Its credentials come from the environment, as for `shape --catalog`.
    #[arg(long = "catalog")]
    catalog: Option<String>,
    /// Which of the catalog's warehouses to browse (with --catalog).
    #[arg(long, requires = "catalog")]
    warehouse: Option<String>,
    /// Let the catalog's credentials go over plain http to another machine (with --catalog).
    #[arg(long, requires = "catalog")]
    insecure_catalog: bool,
    /// Let datasets pull from the sources their specs name (an endpoint, a database). Off by
    /// default: a spec names a host and the environment variables whose values it sends
    /// there, and the console has no login, so start it only where nobody else can reach it.
    #[arg(long)]
    allow_sources: bool,
    /// The only hosts a dataset's source may connect to (`host` or `host:port`,
    /// comma-separated), with --allow-sources: every URL, redirect and page, every broker the
    /// cluster names, a database's hosts. A source that would send a credential the console
    /// holds (a variable that is set) is refused without this list.
    #[arg(
        long,
        value_name = "HOSTS",
        value_delimiter = ',',
        requires = "allow_sources"
    )]
    source_hosts: Vec<String>,
    /// A credential variable a spec may name besides those named `SHAPESHIFT_…`
    /// (repeatable), with --allow-sources. Any other is refused: a spec could otherwise send
    /// any of the console's secrets to a host.
    #[arg(long = "allow-env", value_name = "NAME", requires = "allow_sources")]
    allow_env: Vec<String>,
    /// A directory a file a dataset's spec names (a CA certificate, `ca_file`) may be in,
    /// besides the data dir (repeatable), with --allow-sources. Any other is refused: a spec
    /// could otherwise have the console read any file on this machine.
    #[arg(long = "allow-file", value_name = "DIR", requires = "allow_sources")]
    allow_file: Vec<PathBuf>,
    /// Serve the console's metrics at `GET /metrics` on this address, in the Prometheus text
    /// format (e.g. `127.0.0.1:9187`): a listener of its own that serves nothing else and asks
    /// no login, so keep it on a network you trust. Off unless given: nothing is counted.
    #[arg(long)]
    metrics_addr: Option<String>,
    /// The object-store prefixes a connector's log may be kept under (`log_url`,
    /// comma-separated, e.g. `s3://bucket/logs`), in a build with `object_store`. None: no
    /// connector keeps its log in a store, as the console has no login and whoever reaches it
    /// would otherwise choose where it writes, with the store credentials it holds.
    #[arg(long, value_name = "PREFIXES", value_delimiter = ',')]
    log_urls: Vec<String>,
}

#[cfg(feature = "transition")]
#[derive(Parser)]
struct TransitionArgs {
    #[command(subcommand)]
    cmd: TransitionCmd,
}

#[cfg(feature = "transition")]
#[derive(Subcommand)]
enum TransitionCmd {
    /// Read the two sides the spec names (topic dumps, or clusters), compare a sample of their
    /// records, their consumer groups, schemas and settings, and print what it found. It
    /// changes nothing on either side. Its journal is its only state: a check that was
    /// interrupted carries on from it, and one that finished prints its verdict again without
    /// reading anything. Exit status: 0 when the state asked for was reached (with no
    /// --require: when nothing was found wrong); 1 when it was not, or the check could not be
    /// made (--summary-json's `ok` tells which). A drill (--drill) always exits 1.
    Check(TransitionCheckArgs),
    /// Check a check's journal.
    #[command(subcommand)]
    Journal(JournalCmd),
}

#[cfg(feature = "transition")]
#[derive(Subcommand)]
enum JournalCmd {
    /// Check that every entry of a journal follows the one before; given the HEAD a run
    /// printed, that the journal still ends there (a change to the last entry shows in
    /// nothing else). Exit status 1 when it does not hold.
    Verify { file: PathBuf, head: Option<String> },
}

#[cfg(feature = "transition")]
#[derive(Parser)]
struct TransitionCheckArgs {
    /// The transition spec (`transition:` with `old`, `new` and `topics`).
    #[arg(long, value_name = "FILE")]
    spec: PathBuf,
    /// The journal's file (default: beside the spec, its name with `.journal` for its
    /// extension: `transition.yaml` → `transition.journal`).
    #[arg(long, value_name = "FILE")]
    journal: Option<PathBuf>,
    /// The state the check must reach to exit 0.
    #[arg(long, value_enum)]
    require: Option<CliRequire>,
    /// The sample's seed (default: drawn, and kept in the journal). With --drill, the drill's
    /// seed too.
    #[arg(long)]
    seed: Option<u64>,
    /// A drill: alter this share of the records read from the new side (a fraction in (0, 1]:
    /// 0.001 is one in a thousand), chosen by the seed, as they are read. Nothing is written to
    /// either side. It shows on this stream that a fault at that rate is caught. The journal
    /// and the report say it is a drill, it is never proven, and it always exits 1, so it is
    /// not given with --require. A drill needs a journal of its own.
    #[arg(
        long,
        value_name = "SHARE",
        value_parser = parse_drill_share,
        conflicts_with_all = ["require", "only"]
    )]
    drill: Option<f64>,
    /// Print one JSON document on stdout instead of the text report (`summary_version: 1`).
    #[arg(long)]
    summary_json: bool,
    /// Write the check's numbers to this file in the Prometheus text format on exit.
    #[arg(long, value_name = "PATH")]
    metrics_file: Option<PathBuf>,
    /// Ask one range again, now, instead of running the check: `topic[partition]:from..to`
    /// (old-side offsets, as a report names them) or a journal's `topic/partition/from-to`.
    /// It reads that range on both sides as a run does, prints what it finds, and writes no
    /// journal. A finding that stays is in the copy; one that is gone was the copy not there
    /// yet. Exit status 1 when it found something.
    #[arg(long, value_name = "RANGE", conflicts_with = "metrics_file")]
    only: Option<String>,
    /// With --only: also keep the range in this directory (it must not exist), both sides'
    /// records as topic dumps and a spec that referees them offline. The dumps hold the
    /// records themselves, keys and values in the clear: keep them where the data may be. The
    /// range is then checked from those dumps, so what is said is what they hold.
    #[arg(long, value_name = "DIR", requires = "only")]
    keep: Option<PathBuf>,
    /// Allow a side's `sasl` without `tls`, or its registry's credentials over `http://`:
    /// credentials over plaintext.
    #[arg(long)]
    insecure_source: bool,
}

/// A drill's share (`--drill`): a fraction in (0, 1].
#[cfg(feature = "transition")]
fn parse_drill_share(s: &str) -> std::result::Result<f64, String> {
    let share: f64 = s
        .trim()
        .parse()
        .map_err(|_| format!("`{s}` is not a fraction (try 0.001)"))?;
    shapeshift_transition::Drill::new(share, None)
        .validate()
        .map(|()| share)
        .map_err(|e| e.to_string())
}

#[cfg(feature = "transition")]
#[derive(Copy, Clone, ValueEnum)]
enum CliRequire {
    Level,
    Proven,
}

/// A check that was made, and did not reach what was asked: exit 1, its report already
/// printed, and no error to add to it.
#[cfg(feature = "transition")]
#[derive(Debug)]
struct NotReached;

#[cfg(feature = "transition")]
impl std::fmt::Display for NotReached {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the state asked for was not reached")
    }
}

#[cfg(feature = "transition")]
impl std::error::Error for NotReached {}

#[derive(Parser)]
struct McpArgs {
    /// The directory the tools read under. Every path an agent gives is resolved inside it,
    /// symlinks included; anything outside is refused. Required unless --console is given: an
    /// agent's client may start the server anywhere, `/` or a home directory among them.
    #[arg(
        long,
        value_name = "DIR",
        conflicts_with = "console",
        required_unless_present = "console"
    )]
    root: Option<PathBuf>,
    /// Front a running console instead (`http://127.0.0.1:8087`): its datasets, runs, alerts,
    /// connectors and tables, read through its API. An IP address or `localhost`, never a name
    /// to look up (a lookup could hang past the server's deadline).
    #[arg(long, value_name = "URL")]
    console: Option<String>,
    /// Also offer the write tier: tools that add data or rewrite files without losing history
    /// (shape, compact; a console's run, save, flush and resolve).
    #[arg(long)]
    allow_write: bool,
    /// Also offer the destructive tier (and the write tier): tools that delete files (expire,
    /// relocate), each a dry run first and then a call with the dry run's token.
    #[arg(long)]
    allow_destructive: bool,
    /// The longest a write or destructive tool's run (shape, compact, relocate) may take
    /// before it is stopped, so one long run does not hold every call queued behind it.
    #[arg(long, value_name = "DURATION", default_value = "30m", value_parser = parse_duration_ms)]
    call_timeout: i64,
}

#[derive(Parser)]
struct CostArgs {
    /// Count billable rows by streaming this input, or `-` for standard input
    /// (alternative to --rows).
    #[arg(short, long)]
    input: Option<PathBuf>,
    /// Input format for --input.
    #[arg(long, value_enum, default_value_t = CliSourceFormat::Jsonl)]
    format: CliSourceFormat,
    #[command(flatten)]
    source: SourceOpts,
    /// Billable row count (alternative to --input).
    #[arg(long)]
    rows: Option<u64>,
    /// The managed vendor's effective price per million MAR (from your own plan).
    #[arg(long)]
    vendor_per_million: f64,
    /// What running shapeshift cost you (compute + storage), for a net figure.
    #[arg(long, default_value_t = 0.0)]
    self_host_cost: f64,
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let level = match cli.verbose {
        0 => "info",
        1 => "debug",
        _ => "trace",
    };
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(level)),
        )
        .with_writer(std::io::stderr)
        .init();

    // Under `--summary-json`, stdout carries exactly one JSON document: the summary, or
    // the error when the run fails.
    let json_command = match &cli.cmd {
        Cmd::Shape(a) if a.summary_json => Some("shape"),
        Cmd::Compact(a) if a.summary_json => Some("compact"),
        Cmd::AddFiles(a) if a.summary_json => Some("add-files"),
        Cmd::Expire(a) if a.summary_json => Some("expire"),
        Cmd::Check(a) if a.summary_json => Some("check"),
        Cmd::Lag(a) if a.summary_json => Some("lag"),
        Cmd::Job(a) if a.summary_json => Some("job"),
        Cmd::Sync(a) if a.summary_json && a.what.is_none() => Some("sync"),
        Cmd::Sync(sync::SyncArgs {
            what: Some(sync::SyncWhat::Adopt {
                summary_json: true, ..
            }),
            ..
        }) => Some("sync adopt"),
        Cmd::Plan(a) if a.summary_json => Some("plan"),
        Cmd::Relocate(a) if a.summary_json => Some("relocate"),
        #[cfg(feature = "transition")]
        Cmd::Transition(TransitionArgs {
            cmd: TransitionCmd::Check(a),
        }) if a.summary_json => Some("transition check"),
        _ => None,
    };
    let metrics = match &cli.cmd {
        Cmd::Shape(a) => a.metrics_file.clone().map(|p| (p, "shape")),
        Cmd::Compact(a) => a.metrics_file.clone().map(|p| (p, "compact")),
        Cmd::AddFiles(a) => a.metrics_file.clone().map(|p| (p, "add-files")),
        Cmd::Expire(a) => a.metrics_file.clone().map(|p| (p, "expire")),
        Cmd::Check(a) => a.metrics_file.clone().map(|p| (p, "check")),
        Cmd::Sync(a) => match &a.what {
            Some(sync::SyncWhat::Verify(v)) => v.metrics_file.clone().map(|p| (p, "sync verify")),
            _ => a.metrics_file.clone().map(|p| (p, "sync")),
        },
        Cmd::Relocate(a) => a.metrics_file.clone().map(|p| (p, "relocate")),
        #[cfg(feature = "transition")]
        Cmd::Transition(TransitionArgs {
            cmd: TransitionCmd::Check(a),
        }) => a.metrics_file.clone().map(|p| (p, "transition check")),
        _ => None,
    };
    // A `shape` run's dataset, as far as its flags and spec file say before the run reads them:
    // a run that fails before its spec is settled still reports under its dataset.
    if let (Cmd::Shape(a), Some(_)) = (&cli.cmd, &metrics) {
        if let Some(d) = early_dataset(a) {
            report_dataset(&d);
        }
    }
    // A check's, a compaction's, an expiry's and a relocation's series are labelled by the
    // table they read, failed or not: two tables' files in one textfile directory write two
    // sets, not one series twice.
    let table = match &cli.cmd {
        Cmd::Check(a) => Some(a.table.as_str()),
        Cmd::Compact(a) => Some(a.table.as_str()),
        Cmd::AddFiles(a) => Some(a.table.as_str()),
        Cmd::Expire(a) => Some(a.table.as_str()),
        Cmd::Relocate(a) => Some(a.table.as_str()),
        _ => None,
    };
    if let (Some(t), Some(_)) = (table, &metrics) {
        report_dataset(&check::table_label(t));
    }
    // A check's and a lag's 1 is a finding; their trouble is 2.
    let checking = matches!(cli.cmd, Cmd::Check(_) | Cmd::Lag(_) | Cmd::Job(_))
        || matches!(&cli.cmd, Cmd::Sync(s) if matches!(
            s.what,
            Some(sync::SyncWhat::Slot { .. } | sync::SyncWhat::Verify(_))
        ));
    let started = std::time::Instant::now();
    let result = match cli.cmd {
        Cmd::Infer(a) => cmd_infer(a),
        Cmd::Shape(a) => cmd_shape(*a),
        Cmd::Inspect(a) => cmd_inspect(a),
        Cmd::Compact(a) => cmd_compact(a),
        Cmd::AddFiles(a) => cmd_add_files(a),
        Cmd::Expire(a) => cmd_expire(a),
        Cmd::Check(a) => check::cmd_check(a),
        Cmd::Lag(a) => lag::cmd_lag(a),
        Cmd::Job(a) => job::cmd_job(a),
        Cmd::Plan(a) => plan::cmd_plan(a),
        Cmd::Sync(a) => match a.what {
            Some(sync::SyncWhat::Status {
                spec,
                insecure_catalog,
                summary_json,
            }) => sync::status(&spec, insecure_catalog, summary_json),
            Some(sync::SyncWhat::Verify(v)) => verify::verify(v),
            Some(sync::SyncWhat::Adopt {
                spec,
                from,
                insecure_catalog,
                summary_json,
            }) => sync::adopt(&spec, &from, insecure_catalog, summary_json),
            Some(sync::SyncWhat::Slot {
                spec,
                max_retained,
                insecure_source,
                source_hosts,
                summary_json,
            }) => sync::slot(
                &spec,
                max_retained,
                &SourceAccess {
                    insecure: insecure_source,
                    hosts: source_hosts,
                },
                summary_json,
            ),
            None => sync::shape_args(&a).and_then(cmd_shape),
        },
        Cmd::Relocate(a) => cmd_relocate(a),
        Cmd::Cost(a) => cmd_cost(a),
        Cmd::Convert(a) => cmd_convert(a),
        Cmd::Mcp(a) => mcp::run(
            a.root,
            a.console,
            if a.allow_destructive {
                shapeshift_mcp::Tier::Destructive
            } else if a.allow_write {
                shapeshift_mcp::Tier::Write
            } else {
                shapeshift_mcp::Tier::Read
            },
            std::time::Duration::from_millis(a.call_timeout.max(0) as u64),
        ),
        #[cfg(feature = "transition")]
        Cmd::Transition(a) => cmd_transition(a),
        #[cfg(not(feature = "transition"))]
        Cmd::Transition { .. } => {
            eprintln!("{TRANSITION_NOT_BUILT}");
            std::process::exit(2);
        }
        #[cfg(feature = "serve")]
        Cmd::Serve(a) => cmd_serve(a),
        #[cfg(not(feature = "serve"))]
        Cmd::Serve { .. } => {
            eprintln!("{SERVE_NOT_BUILT}");
            std::process::exit(2);
        }
    };
    if let Some((path, command)) = &metrics {
        let status = exit_code(&result, checking);
        // The run's own outcome stands: a metrics file that cannot be written is said, not
        // made the run's failure.
        if let Err(e) = write_run_metrics(path, command, status, started.elapsed()) {
            eprintln!("warning: --metrics-file {}: {e}", path.display());
        }
    }
    let Err(e) = &result else {
        return result;
    };
    // A check that found a breach, or a plan a breaking change, has said so in its report.
    if e.downcast_ref::<check::Breached>().is_some()
        || e.downcast_ref::<lag::Over>().is_some()
        || e.downcast_ref::<job::Unhealthy>().is_some()
        || e.downcast_ref::<sync::SlotTrouble>().is_some()
        || e.downcast_ref::<verify::Found>().is_some()
        || e.downcast_ref::<plan::Refused>().is_some()
    {
        std::process::exit(1);
    }
    // A check that did not reach what was asked has said so in its report.
    #[cfg(feature = "transition")]
    if e.downcast_ref::<NotReached>().is_some() {
        std::process::exit(1);
    }
    // Another writer committed first: nothing of this run was published, and running it
    // again will work. Its own exit status lets an orchestrator retry it and nothing else.
    let code = exit_code(&result, checking);
    if let Some(command) = json_command {
        println!("{}", error_json(command, e));
        eprintln!("Error: {e:?}");
        std::process::exit(code);
    }
    if code == EXIT_CONFLICT || code == EXIT_CHECK_FAILED {
        eprintln!("Error: {e:?}");
        std::process::exit(code);
    }
    result
}

/// A read that failed, as the run's error: the engine's own when a pulled source raised one (it
/// rides inside the reader's I/O error), so its kind is reported and its message kept whole;
/// otherwise the I/O error's text after `what`.
fn read_failed(e: std::io::Error, what: String) -> anyhow::Error {
    let text = e.to_string();
    match e.into_inner().map(|inner| inner.downcast::<ShapeError>()) {
        Some(Ok(s)) => anyhow::Error::from(*s),
        _ => anyhow!("{what}: {text}"),
    }
}

/// The exit status a run's result gives: 0, [`EXIT_CONFLICT`] when another writer committed
/// first, 1 for any other failure — except a `check` (`checking`), where 1 is a breach and a
/// check that could not run is [`EXIT_CHECK_FAILED`]. The metrics file and the process exit
/// both read it.
fn exit_code(result: &Result<()>, checking: bool) -> i32 {
    match result {
        Ok(()) => 0,
        Err(e)
            if matches!(
                e.downcast_ref::<ShapeError>(),
                Some(ShapeError::Conflict(_))
            ) =>
        {
            EXIT_CONFLICT
        }
        Err(e)
            if checking
                && e.downcast_ref::<check::Breached>().is_none()
                && e.downcast_ref::<lag::Over>().is_none()
                && e.downcast_ref::<job::Unhealthy>().is_none()
                && e.downcast_ref::<sync::SlotTrouble>().is_none()
                && e.downcast_ref::<verify::Found>().is_none() =>
        {
            EXIT_CHECK_FAILED
        }
        Err(_) => 1,
    }
}

/// A `shape` run's dataset before its spec is parsed: `--dataset`, the spec file's `dataset`
/// key (read as plain YAML, so a spec that fails to parse whole still names it), or the input's
/// name, as the run itself would choose it.
fn early_dataset(a: &ShapeArgs) -> Option<String> {
    if let Some(d) = &a.dataset {
        return Some(d.clone());
    }
    if let Some(p) = &a.spec {
        let text = std::fs::read_to_string(p).ok()?;
        let v: serde_yaml::Value = serde_yaml::from_str(&text).ok()?;
        return v.get("dataset")?.as_str().map(str::to_string);
    }
    match (&a.input, &a.from) {
        (Some(i), _) => Some(stem_of(i)),
        (None, Some(url)) => Some(stem_of(&PathBuf::from(endpoint_name(url)))),
        _ => None,
    }
}

/// What a run leaves for `--metrics-file`: its dataset, once its spec is read, and its summary
/// document (`--summary-json`'s), once it finishes. Set only when the flag asks for it.
static RUN_REPORT: std::sync::Mutex<(Option<String>, Option<Value>)> =
    std::sync::Mutex::new((None, None));

fn report_dataset(name: &str) {
    if let Ok(mut r) = RUN_REPORT.lock() {
        r.0 = Some(name.to_string());
    }
}

fn report_summary(doc: &Value) {
    if let Ok(mut r) = RUN_REPORT.lock() {
        r.1 = Some(doc.clone());
    }
}

/// A table check's numbers: the rows it read and what the rules found of them, the rows the
/// snapshots it covered added, and the table's freshness. What the check could not say (no
/// event time, no snapshot) is left out, not written as 0.
fn check_gauges(
    r: &mut shapeshift_core::metrics::Registry,
    names: &[&str],
    values: &[&str],
    doc: &Value,
) -> Result<()> {
    let q = &doc["quality"];
    for (name, v, help) in [
        (
            "shapeshift_check_last_rows_read",
            &doc["rows"]["read"],
            "Live rows the last check read.",
        ),
        (
            "shapeshift_check_last_rows_failed",
            &q["rows_failed"],
            "Rows the last check read that broke at least one rule.",
        ),
        (
            "shapeshift_check_last_rows_breaching",
            &q["rows_breaching"],
            "Rows the last check read that broke a rule whose policy is quarantine or error.",
        ),
        (
            "shapeshift_check_last_rows_added",
            &doc["volume"]["rows_added"],
            "Rows the snapshots the last check covered added, by their summaries.",
        ),
        (
            "shapeshift_check_last_snapshots",
            &doc["volume"]["snapshots"],
            "Snapshots the last check covered.",
        ),
    ] {
        if let Some(v) = v.as_f64() {
            r.gauge(name, help, names)?;
            r.set(name, values, v)?;
        }
    }
    for (name, at, help) in [
        (
            "shapeshift_check_last_event_timestamp_seconds",
            &doc["freshness"]["newest"],
            "The newest event time the last check read, in Unix seconds.",
        ),
        (
            "shapeshift_check_last_commit_timestamp_seconds",
            &doc["committed_at"],
            "When the table's current snapshot was committed, as the last check read it, in \
             Unix seconds.",
        ),
    ] {
        if let Some(t) = at.as_str().and_then(shapeshift_core::metrics::unix_seconds) {
            r.gauge(name, help, names)?;
            r.set(name, values, t)?;
        }
    }
    // Each rule's failures, by its name.
    if let Some(rules) = q["rules"].as_array().filter(|r| !r.is_empty()) {
        let labels = [names, &["rule"]].concat();
        r.gauge(
            "shapeshift_check_last_rule_failures",
            "Rows the last check read that broke each rule.",
            &labels,
        )?;
        for rule in rules {
            let (Some(name), Some(failed)) = (rule["name"].as_str(), rule["failed"].as_f64())
            else {
                continue;
            };
            let at = [values, &[name]].concat();
            r.set("shapeshift_check_last_rule_failures", &at, failed)?;
        }
    }
    Ok(())
}

/// The run's numbers (the README's "Monitor it" lists them), written whole to `path`. A failed
/// run writes its status, end time and duration; its last success time is carried from the
/// file it replaces, so a run failing since Tuesday reads as such.
fn write_run_metrics(
    path: &Path,
    command: &str,
    status: i32,
    took: std::time::Duration,
) -> Result<()> {
    use shapeshift_core::metrics::{read_labels, read_sample, write_atomic, Registry};
    let (dataset, doc) = RUN_REPORT.lock().map(|r| r.clone()).unwrap_or_default();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0);
    let previous = std::fs::read_to_string(path).ok();
    // `shape` is labelled by its dataset and command, always the same two, so a failed run
    // replaces the series a successful one wrote rather than starting others. Its dataset is
    // the run's, else the one the file it replaces names, else empty. `check`, `compact`,
    // `add-files`, `expire` and `relocate` are labelled by the table they read and command; the
    // rest by command alone.
    let by_table = matches!(
        command,
        "check" | "compact" | "add-files" | "expire" | "relocate"
    );
    let dataset = match (command, dataset) {
        ("shape" | "sync" | "sync verify", Some(d)) => Some(d),
        ("shape" | "sync" | "sync verify", None) => Some(
            previous
                .as_deref()
                .and_then(|t| read_labels(t, "shapeshift_run_last_exit_status"))
                // The series this command wrote last, and no other command's.
                .filter(|l| l.iter().any(|(k, v)| k == "command" && v == command))
                .and_then(|l| l.into_iter().find(|(k, _)| k == "dataset").map(|(_, v)| v))
                .unwrap_or_default(),
        ),
        (_, t) if by_table => Some(t.unwrap_or_default()),
        _ => None,
    };
    let (names, values): (Vec<&str>, Vec<&str>) = match &dataset {
        Some(t) if by_table => (vec!["table", "command"], vec![t.as_str(), command]),
        Some(d) => (vec!["dataset", "command"], vec![d.as_str(), command]),
        None => (vec!["command"], vec![command]),
    };
    let pairs: Vec<(&str, &str)> = names.iter().copied().zip(values.iter().copied()).collect();
    let mut r = Registry::new();
    let gauge = |r: &mut Registry, name: &str, help: &str, v: f64| -> Result<()> {
        r.gauge(name, help, &names)?;
        r.set(name, &values, v)?;
        Ok(())
    };
    gauge(
        &mut r,
        "shapeshift_run_last_exit_status",
        "The last run's exit status: 0, 75 (another writer committed first) or 1.",
        f64::from(status),
    )?;
    gauge(
        &mut r,
        "shapeshift_run_last_end_timestamp_seconds",
        "When the last run ended, in Unix seconds.",
        now,
    )?;
    gauge(
        &mut r,
        "shapeshift_run_last_duration_seconds",
        "How long the last run took.",
        took.as_secs_f64(),
    )?;
    // A run that found its `--run-id` already committed read and wrote nothing: it succeeds,
    // but it is no news of the data, so it neither advances the success time nor counts.
    let replayed = doc.as_ref().is_some_and(|d| {
        d["table"]["earlier_attempt"] == Value::Bool(true)
            || d["earlier_attempt"] == Value::Bool(true)
    });
    let last_success = if status == 0 && !replayed {
        Some(now)
    } else {
        previous.as_deref().and_then(|text| {
            read_sample(
                text,
                "shapeshift_run_last_success_timestamp_seconds",
                &pairs,
            )
        })
    };
    if let Some(t) = last_success {
        gauge(
            &mut r,
            "shapeshift_run_last_success_timestamp_seconds",
            "When a run last succeeded, in Unix seconds.",
            t,
        )?;
    }
    // A table check's findings, breach or not: a check that could not read the table has
    // none.
    if let Some(d) = doc.as_ref().filter(|d| d["command"] == "check") {
        check_gauges(&mut r, &names, &values, d)?;
    }
    // A verify's comparison, findings or not: a verify that could not compare has none.
    if let Some(d) = doc.as_ref().filter(|d| d["command"] == "sync verify") {
        verify_gauges(&mut r, &names, &values, d)?;
    }
    // A transition check's ruling, whether or not it reached what was asked: a check that
    // could not be made has none.
    if let Some(t) = doc
        .as_ref()
        .and_then(|d| d.get("transition"))
        .filter(|t| t.is_object())
    {
        transition_gauges(&mut r, &names, &values, t)?;
    }
    if let Some(doc) = doc.filter(|_| status == 0 && !replayed) {
        let n = |v: &Value| v.as_f64().unwrap_or(0.0);
        if let Some(rows) = doc.get("rows").filter(|v| v.is_object()) {
            for (key, help) in [
                ("in", "Records the last run read."),
                ("out", "Rows the last run wrote."),
                ("rejected", "Records the last run rejected."),
                ("filtered", "Records the last run's `where` left out."),
                ("deleted", "Rows the last run's change feed deleted."),
                (
                    "stale",
                    "Changes the last run found older than the table's.",
                ),
            ] {
                // A count the summary does not give is left out, not written as 0.
                if let Some(v) = rows.get(key).and_then(Value::as_f64) {
                    gauge(&mut r, &format!("shapeshift_run_last_rows_{key}"), help, v)?;
                }
            }
        }
        if let Some(b) = doc.get("bytes").filter(|v| v.is_number()) {
            gauge(
                &mut r,
                "shapeshift_run_last_bytes_written",
                "Bytes the last run wrote.",
                n(b),
            )?;
        }
        if let Some(src) = doc.get("source").filter(|v| v.is_object()) {
            gauge(
                &mut r,
                "shapeshift_source_last_records_new",
                "Records new to the table in the last pull.",
                n(&src["new"]),
            )?;
            gauge(
                &mut r,
                "shapeshift_source_last_records_replayed",
                "Records the last pull read again (its replay).",
                n(&src["replayed"]),
            )?;
            // When the cursor is a time: the lag is now minus this.
            let at = src["position"]
                .get("at")
                .or_else(|| src["position"].get("inside"));
            if let Some(t) = at
                .and_then(|v| v.as_str())
                .and_then(shapeshift_core::metrics::unix_seconds)
            {
                gauge(&mut r, "shapeshift_source_last_position_timestamp_seconds", "The source position after the last pull, when its cursor is a time, in Unix seconds.", t)?;
            }
        }
        // A feed's state, lag, capture age and headroom. What the feed could not say is left
        // out, not written as 0.
        if let Some(sync) = doc.get("sync").filter(|v| v.is_object()) {
            let and = |label: &'static str| [names.as_slice(), &[label]].concat();
            r.gauge(
                "shapeshift_sync_state",
                "The table against its feed after the last run: 1 for the state it is in.",
                &and("state"),
            )?;
            for state in ["seeding", "level", "catching-up"] {
                let now = f64::from(u8::from(sync["state"] == state));
                let mut at = values.clone();
                at.push(state);
                r.set("shapeshift_sync_state", &at, now)?;
            }
            for (name, v, help) in [
                (
                    "shapeshift_sync_lag_seconds",
                    &sync["lag"]["seconds"],
                    "The age of the oldest record the last run left unread; 0 when none waits.",
                ),
                (
                    "shapeshift_sync_lag_records",
                    &sync["lag"]["records"],
                    "What waited in the feed after the last run, as far as the feed counts it.",
                ),
                (
                    "shapeshift_sync_capture_age_seconds",
                    &sync["capture"]["age_seconds"],
                    "The age of the newest record the feed held after the last run.",
                ),
                (
                    "shapeshift_sync_seed_rows",
                    &sync["seed"]["rows_total"],
                    "Rows the table's seed has read so far (a `sync` step).",
                ),
                (
                    "shapeshift_sync_slot_retained_bytes",
                    &sync["slot"]["retained_bytes"],
                    "The WAL the capture's replication slot keeps on the seed's server (`sync.slot`).",
                ),
                (
                    "shapeshift_sync_slot_safe_wal_size_bytes",
                    &sync["slot"]["safe_wal_size_bytes"],
                    "The WAL the seed's server may write before the slot is lost, under its cap.",
                ),
            ] {
                if let Some(v) = v.as_f64() {
                    gauge(&mut r, name, help, v)?;
                }
            }
            if let Some(h) = sync["headroom"]["seconds"]
                .as_object()
                .filter(|h| !h.is_empty())
            {
                r.gauge(
                    "shapeshift_sync_headroom_seconds",
                    "Per budget (the feed's retention): its length less the lag, after the last run.",
                    &and("budget"),
                )?;
                for (budget, s) in h {
                    if let Some(s) = s.as_f64() {
                        let mut at = values.clone();
                        at.push(budget.as_str());
                        r.set("shapeshift_sync_headroom_seconds", &at, s)?;
                    }
                }
            }
        }
    }
    // What the run cost the machine, failed or not, as the operating system counts it: its CPU
    // time (every thread) and the most memory it held. Not on a platform without getrusage.
    if let Some(u) = shapeshift_core::metrics::process_usage() {
        gauge(
            &mut r,
            "shapeshift_run_last_cpu_seconds",
            "CPU time the last run used, user and system, every thread.",
            u.cpu_seconds,
        )?;
        gauge(
            &mut r,
            "shapeshift_run_last_peak_memory_bytes",
            "The most resident memory the last run held.",
            u.peak_resident_bytes,
        )?;
    }
    r.gauge(
        "shapeshift_build_info",
        "The shapeshift build that wrote this file.",
        &["version"],
    )?;
    r.set("shapeshift_build_info", &[env!("CARGO_PKG_VERSION")], 1.0)?;
    write_atomic(path, &r.render())?;
    Ok(())
}

/// A `sync verify`'s numbers: the source rows it read and compared, and what it found of them
/// (missing from the table, extra in it, differing), counted whether or not it found any.
fn verify_gauges(
    r: &mut shapeshift_core::metrics::Registry,
    names: &[&str],
    values: &[&str],
    d: &Value,
) -> Result<()> {
    let n = |v: &Value| v.as_f64().unwrap_or(0.0);
    let count = |v: &Value| v["count"].as_f64().unwrap_or(0.0);
    let flag = |v: &Value| if v.as_bool() == Some(true) { 1.0 } else { 0.0 };
    for (name, help, v) in [
        (
            "shapeshift_sync_verify_last_source_rows",
            "Source rows the last verify read.",
            n(&d["source_rows"]),
        ),
        (
            "shapeshift_sync_verify_last_equal",
            "Keys the last verify found the same in the table and the source (of its sample).",
            n(&d["compared"]),
        ),
        (
            "shapeshift_sync_verify_last_missing",
            "Keys in the source and not the table, at the last verify.",
            count(&d["missing"]),
        ),
        (
            "shapeshift_sync_verify_last_extra",
            "Keys in the table and not the source, at the last verify.",
            count(&d["extra"]),
        ),
        (
            "shapeshift_sync_verify_last_differ",
            "Keys whose row differs between the table and the source, at the last verify.",
            count(&d["differ"]),
        ),
        (
            "shapeshift_sync_verify_last_moved",
            "Keys that changed after the last verify read them (not counted as findings).",
            n(&d["moved"]),
        ),
        (
            "shapeshift_sync_verify_last_whole",
            "1 when the last verify compared the whole table, 0 when --limit stopped it.",
            flag(&d["whole"]),
        ),
        (
            "shapeshift_sync_verify_last_confirmed",
            "1 when the last verify read every difference again to confirm it.",
            flag(&d["confirmed"]),
        ),
    ] {
        r.gauge(name, help, names)?;
        r.set(name, values, v)?;
    }
    Ok(())
}

/// A transition check's numbers, labelled as the run's are (`command`), from its summary's
/// `transition` object.
fn transition_gauges(
    r: &mut shapeshift_core::metrics::Registry,
    names: &[&str],
    values: &[&str],
    t: &Value,
) -> Result<()> {
    use shapeshift_core::metrics::Registry;
    let and = |label: &'static str| [names, &[label]].concat();
    let at = |v: &str| {
        let mut l: Vec<String> = values.iter().map(|x| x.to_string()).collect();
        l.push(v.to_string());
        l
    };
    let set = |r: &mut Registry, name: &str, labels: Vec<String>, v: f64| -> Result<()> {
        let l: Vec<&str> = labels.iter().map(String::as_str).collect();
        r.set(name, &l, v)?;
        Ok(())
    };
    r.gauge(
        "shapeshift_transition_state",
        "The last transition check's ruling: 1 for the state it found.",
        &and("state"),
    )?;
    for state in ["copying", "level", "fenced", "proven", "diverged"] {
        let now = f64::from(u8::from(t["state"] == state));
        set(r, "shapeshift_transition_state", at(state), now)?;
    }
    r.gauge(
        "shapeshift_transition_behind_records",
        "Records the new side still lacked at the last check, by topic.",
        &and("topic"),
    )?;
    let mut behind: std::collections::BTreeMap<&str, f64> = std::collections::BTreeMap::new();
    for p in t["partitions"].as_array().into_iter().flatten() {
        if let (Some(topic), Some(b)) = (p["topic"].as_str(), p["behind"].as_f64()) {
            *behind.entry(topic).or_default() += b;
        }
    }
    for (topic, b) in behind {
        set(r, "shapeshift_transition_behind_records", at(topic), b)?;
    }
    r.gauge(
        "shapeshift_transition_findings",
        "What the last check found wrong, by kind: records, or groups, schemas and settings.",
        &and("kind"),
    )?;
    for (kind, n) in t["findings_by_kind"].as_object().into_iter().flatten() {
        if let Some(n) = n.as_f64() {
            set(r, "shapeshift_transition_findings", at(kind), n)?;
        }
    }
    let gauge = |r: &mut Registry, name: &str, help: &str, v: f64| -> Result<()> {
        r.gauge(name, help, names)?;
        r.set(name, values, v)?;
        Ok(())
    };
    for (name, v, help) in [
        (
            "shapeshift_transition_records_equal",
            &t["equal_records"],
            "Records the last check compared and found equal.",
        ),
        (
            "shapeshift_transition_unverified_records",
            &t["unverified_records"],
            "Records the last check could not judge.",
        ),
        (
            "shapeshift_transition_groups_reading_again_records",
            &t["groups"]["reading_again_records"],
            "Records consumer groups would read a second time after the move.",
        ),
    ] {
        if let Some(v) = v.as_f64() {
            gauge(r, name, help, v)?;
        }
    }
    for (name, v, help) in [
        (
            "shapeshift_transition_fenced",
            t["fenced"] == true,
            "1 when the old side's ends held still at the last check.",
        ),
        (
            "shapeshift_transition_reached",
            t["reached"] == true,
            "1 when the last check reached the state asked for.",
        ),
        (
            "shapeshift_transition_drill",
            !t["drill"].is_null(),
            "1 when the last check was a drill: a share of what it read from the new side \
             altered on purpose.",
        ),
    ] {
        gauge(r, name, help, f64::from(u8::from(v)))?;
    }
    Ok(())
}

/// `shapeshift transition check` and `shapeshift transition journal verify`.
#[cfg(feature = "transition")]
fn cmd_transition(a: TransitionArgs) -> Result<()> {
    use shapeshift_transition::{run, Require};
    match a.cmd {
        TransitionCmd::Check(c) if c.only.is_some() => {
            let asked = run::run_only(
                &c.spec,
                c.only.as_deref().unwrap_or_default(),
                c.keep.as_deref(),
                c.insecure_source,
            )?;
            if c.summary_json || c.metrics_file.is_some() {
                let doc = serde_json::json!({
                    "summary_version": SUMMARY_VERSION,
                    "command": "transition check",
                    "ok": true,
                    "asked": asked.to_json(),
                });
                report_summary(&doc);
                if c.summary_json {
                    println!("{doc}");
                }
            }
            if !c.summary_json {
                print!("{}", asked.text());
            }
            if asked.clean() {
                Ok(())
            } else {
                Err(NotReached.into())
            }
        }
        TransitionCmd::Check(c) => {
            let checked = run::run_check(&run::CheckArgs {
                spec: c.spec.clone(),
                journal: c.journal.clone(),
                require: c.require.map(|r| match r {
                    CliRequire::Level => Require::Level,
                    CliRequire::Proven => Require::Proven,
                }),
                seed: c.seed,
                drill: c.drill,
                insecure: c.insecure_source,
            })?;
            if c.summary_json || c.metrics_file.is_some() {
                let doc = serde_json::json!({
                    "summary_version": SUMMARY_VERSION,
                    "command": "transition check",
                    "ok": true,
                    "transition": checked.to_json(),
                });
                report_summary(&doc);
                if c.summary_json {
                    println!("{doc}");
                }
            }
            if !c.summary_json {
                print!("{}", checked.report.text());
            }
            if checked.reached() {
                Ok(())
            } else {
                Err(NotReached.into())
            }
        }
        TransitionCmd::Journal(JournalCmd::Verify { file, head }) => {
            let (holds, words) = run::verify_journal(&file, head.as_deref())?;
            println!("{words}");
            if holds {
                Ok(())
            } else {
                Err(NotReached.into())
            }
        }
    }
}

/// What `serve` says in a build without the console (the release binary and image are lean).
#[cfg(not(feature = "serve"))]
const SERVE_NOT_BUILT: &str = "error: this shapeshift was built without the web console (`serve`).

The release binary and the container image are the lean build. To get the console, build from
source with the `serve` feature:

  git clone https://github.com/lucheeseng827/shapeshift && cd shapeshift
  cargo build --release -p shapeshift-cli --features serve
  ./target/release/shapeshift serve        # then open http://127.0.0.1:8087/

Every other command works in this build.";

/// What `transition` says in a build without the referee (the release binary and image are
/// lean).
#[cfg(not(feature = "transition"))]
const TRANSITION_NOT_BUILT: &str =
    "error: this shapeshift was built without the referee (`transition`).

The release binary and the container image are the lean build. To referee a topic copied to a
new cluster, build from source with the `transition` feature:

  git clone https://github.com/lucheeseng827/shapeshift && cd shapeshift
  cargo build --release -p shapeshift-cli --features transition
  ./target/release/shapeshift transition check --spec transition.yaml

Every other command works in this build.";

/// Exit status of a run refused by the commit guard (`EX_TEMPFAIL`: try again).
const EXIT_CONFLICT: i32 = 75;

/// `check` could not run (a table it cannot read, an unknown `--since`, a rule of a column the
/// table lacks): 2, so a scheduler tells it from a breach (1), as `grep` and `diff` tell
/// trouble from a finding.
const EXIT_CHECK_FAILED: i32 = 2;

/// Version of the `--summary-json` documents. Fields may be added within a version;
/// renaming or removing one, or changing its meaning, bumps it.
const SUMMARY_VERSION: u32 = 1;

/// The `--summary-json` document of a failed run. `kind` names the engine error
/// (`conflict` is the one worth retrying), or `other` for anything else.
fn error_json(command: &str, e: &anyhow::Error) -> Value {
    let kind = match e.downcast_ref::<ShapeError>() {
        Some(ShapeError::Spec(_)) => "spec",
        Some(ShapeError::Schema(_)) => "schema",
        Some(ShapeError::Record(_)) => "record",
        Some(ShapeError::Drift(_)) => "drift",
        Some(ShapeError::Quality(_)) => "quality",
        Some(ShapeError::Arrow(_)) => "arrow",
        Some(ShapeError::Sink(_)) => "sink",
        Some(ShapeError::Conflict(_)) => "conflict",
        Some(ShapeError::Source(_)) => "source",
        Some(ShapeError::SinceLost(_)) => "since_lost",
        Some(ShapeError::PositionLost(_)) => "position_lost",
        None => "other",
    };
    serde_json::json!({
        "summary_version": SUMMARY_VERSION,
        "command": command,
        "ok": false,
        "error": { "kind": kind, "message": format!("{e:#}") },
    })
}

#[cfg(feature = "serve")]
fn cmd_serve(a: ServeArgs) -> Result<()> {
    let cfg = shapeshift_serve::ServeConfig {
        addr: a.addr,
        data_dir: a.data_dir,
        allowed_hosts: a.allow_host,
        allow_any_host: a.allow_any_host,
        ingest_addr: a.ingest_addr,
        catalog_uri: a.catalog,
        catalog_warehouse: a.warehouse,
        insecure_catalog: a.insecure_catalog,
        allow_sources: a.allow_sources,
        source_hosts: a.source_hosts,
        allow_env: a.allow_env,
        allow_files: a.allow_file,
        metrics_addr: a.metrics_addr,
        log_urls: a.log_urls,
    };
    shapeshift_serve::serve(cfg).map_err(|e| anyhow!("{e}"))
}

/// Derive a dataset name from a file path stem.
fn stem_of(path: &Path) -> String {
    if is_stdin(path) {
        return "stdin".to_string();
    }
    path.file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("dataset")
        .to_string()
}

/// Read up to `n` well-formed records (0 = all) that `filter` keeps, for inference; parse
/// errors are skipped here and surfaced properly during the shaping pass.
fn sample_records(
    path: &Path,
    source: &SourceSpec,
    n: usize,
    filter: Option<&Predicate>,
) -> Result<Vec<Value>> {
    let reader =
        open_records(path, source).map_err(|e| anyhow!("opening {}: {e}", path.display()))?;
    let mut out = Vec::new();
    // Inference tolerates malformed *lines* — they are surfaced properly in the
    // shaping pass — but a genuine I/O error must not silently yield a partial
    // sample (which would produce a spec inferred from a truncated file).
    for item in reader {
        match item {
            Ok(v) => {
                if filter.is_some_and(|f| !f.test(&v).keep) {
                    continue;
                }
                out.push(v);
                if n != 0 && out.len() >= n {
                    break;
                }
            }
            Err(JsonError::Parse { .. }) => {}
            Err(JsonError::Io(e)) => return Err(anyhow!("reading {}: {e}", path.display())),
        }
    }
    Ok(out)
}

/// How many malformed records the streaming sampler will hold for replay while it hunts
/// for its sample. A stream whose head is mostly unparseable would otherwise grow the
/// replay buffer without bound; past this it stops sampling and infers from what it has.
/// Nothing is dropped — the reader carries on from where sampling stopped.
const MAX_REPLAY_REJECTS: usize = 10_000;

/// Infer the output columns from the head of a source **without losing the head**,
/// returning those columns plus a reader that yields every record.
///
/// `shape` used to sample by opening the input, then open it a second time to shape it.
/// That is fine for a file and silently truncated every non-seekable input — a pipe, a
/// FIFO, `/dev/stdin` (the recipe the docs themselves gave) — because the sampling pass
/// consumed bytes the shaping pass never saw, and the run still reported success.
///
/// So the two cases are served differently, and deliberately:
///
/// - **A rereadable source** (a regular file) is sampled and then reopened, exactly as
///   before. Nothing needs buffering, so nothing is: peak memory is the sample alone,
///   whatever `infer_sample` is set to.
/// - **A stream** cannot be reopened, so the head is chained back in front of the
///   remainder. That buffer is bounded — at most `infer_sample` records plus
///   [`MAX_REPLAY_REJECTS`] malformed ones — because bounded RAM is the whole promise.
///   `infer_sample: 0` ("sample every record") is the one thing that cannot be bounded
///   here, and is refused rather than quietly buffering the whole stream.
///
/// Either way, parse errors met while sampling are still counted and sidecarred by the
/// shaping pass, in their original order.
///
/// With a `filter`, inference sees only the records it keeps, so the schema is theirs
/// alone. A stream's records the filter drops are buffered for replay like malformed
/// ones (the shaping pass counts them), under the same bound.
fn infer_and_chain(
    path: &Path,
    pulled: &mut Option<RecordSource>,
    source: &SourceSpec,
    n: usize,
    flatten: bool,
    filter: Option<&Predicate>,
    row: Option<&str>,
) -> Result<(Vec<ColumnSpec>, usize, Vec<bool>, ShapeSource)> {
    // A change feed's columns are its rows', not the envelope's.
    let row_of = |v: &'_ Value| -> Option<Value> {
        match row {
            None => Some(v.clone()),
            Some(p) => shapeshift_core::select(v, p)
                .filter(|r| !r.is_null())
                .cloned(),
        }
    };
    // An endpoint's records are a stream that is already open.
    let mut pulled = pulled.take();
    let mut tape = |what: &str| -> Result<Box<dyn TapeSource + Send>> {
        if let Some(r) = pulled.take() {
            return Ok(Box::new(OwnedTape::new(r)));
        }
        open_tape_reader(path, source).map_err(|e| anyhow!("{what} {}: {e}", display_input(path)))
    };

    if !is_pulled(source) && is_rereadable(path) {
        // A file is sampled and then reopened, exactly as before — that is what keeps
        // `infer_sample: 0` bounded and lets inference scan past a malformed head. The
        // shaping pass that follows is the one that gets the tape.
        let samples = sample_records(path, source, n, filter)?;
        let rows: Vec<Value> = samples.iter().filter_map(row_of).collect();
        let columns = infer_columns(rows.iter(), flatten);
        return Ok((
            columns,
            samples.len(),
            Vec::new(),
            ShapeSource {
                reader: tape("reading")?,
                prefix: Vec::new(),
            },
        ));
    }

    if n == 0 {
        bail!(
            "`infer_sample: 0` (sample every record) cannot read from {}: a stream is read \
             once, so sampling all of it would have to buffer the whole input. Set a \
             positive `infer_sample` (the default is 1000), or shape from a file.",
            display_input(path)
        );
    }

    // A stream is read once, so the sample is taken through the same reader that will
    // shape the rest: owned values while inference needs to *keep* what it sees, then
    // the tape for everything after.
    let mut reader = tape("opening")?;

    let mut prefix: Vec<std::result::Result<Value, JsonError>> = Vec::new();
    // Which buffered records inference may use: parsed, and kept by the filter.
    let mut sampled: Vec<bool> = Vec::new();
    // Records buffered without being sampled — malformed, or dropped by the filter — are
    // bounded together, since both are held for replay.
    let (mut good, mut malformed, mut dropped) = (0usize, 0usize, 0usize);
    while good < n && malformed + dropped < MAX_REPLAY_REJECTS {
        match reader.next_owned() {
            None => break,
            Some(Ok(v)) => {
                // A record the filter drops is replayed (and counted) but not sampled.
                let keep = !filter.is_some_and(|f| !f.test(&v).keep);
                if keep {
                    good += 1;
                } else {
                    dropped += 1;
                }
                sampled.push(keep);
                prefix.push(Ok(v));
            }
            // Inference skips a malformed line; shaping still reports it, so it stays.
            Some(Err(e @ JsonError::Parse { .. })) => {
                malformed += 1;
                sampled.push(false);
                prefix.push(Err(e));
            }
            Some(Err(JsonError::Io(e))) => {
                return Err(read_failed(e, format!("reading {}", display_input(path))))
            }
        }
    }
    if good == 0 && malformed + dropped >= MAX_REPLAY_REJECTS {
        match filter {
            Some(f) if dropped > 0 => bail!(
                "`where {f}` kept none of the first {} records from {} ({dropped} filtered, \
                 {malformed} unparseable). A stream is sampled from its head, and no more than \
                 that is held back, so there is nothing to infer a schema from: declare the \
                 columns (`schema: strict`), or shape the input from a file.",
                malformed + dropped,
                display_input(path)
            ),
            _ => bail!(
                "the first {malformed} records from {} were all unparseable, so there is \
                 nothing to infer a schema from — is the input really {}? Pass a spec with \
                 `schema: strict` to shape it anyway.",
                display_input(path),
                source.format.name()
            ),
        }
    }
    // The bound stopped the hunt before the sample filled: say so, since the schema then
    // rests on fewer records than `infer_sample` asked for.
    if good < n && malformed + dropped >= MAX_REPLAY_REJECTS {
        eprintln!(
            "note: inferred the schema from {good} record(s), not the {n} `infer_sample` asks \
             for: {} more from the head of {} were held back unsampled ({dropped} filtered, \
             {malformed} unparseable), which is as many as a stream may hold. A column that \
             appears only later is not in the schema; declare it, or shape from a file.",
            malformed + dropped,
            display_input(path)
        );
    }
    // Infer straight off the buffered records — no second copy of the sample.
    let kept = prefix
        .iter()
        .zip(&sampled)
        .filter(|(_, keep)| **keep)
        .filter_map(|(r, _)| r.as_ref().ok())
        .filter_map(row_of)
        .collect::<Vec<_>>();
    let columns = infer_columns(kept.iter(), flatten);
    // Which records the source handed on were sampled, in order: a source that decodes them
    // with schemas of their own declares the columns from those alone.
    Ok((columns, good, sampled, ShapeSource { reader, prefix }))
}

/// Open the tape-backed reader for `path` (or standard input) as `source` says.
///
/// The array reader validates the opening `[` eagerly, so a document that is not an
/// array fails here — at open time, naming the file — rather than at the first record.
fn open_tape_reader(path: &Path, source: &SourceSpec) -> Result<Box<dyn TapeSource + Send>> {
    // An Avro file's datums are decoded straight onto the tape, no value built for them.
    if source.format == SourceFormat::Avro {
        let reader = shapeshift_json::open_avro(path)
            .map_err(|e| anyhow!("reading {}: {e}", display_input(path)))?;
        return Ok(Box::new(reader));
    }
    // A Parquet file's rows are written straight onto the tape from its batches.
    if source.format == SourceFormat::Parquet {
        let rows =
            open_parquet(path).map_err(|e| anyhow!("reading {}: {e}", display_input(path)))?;
        return Ok(Box::new(ParquetTape(rows)));
    }
    // CSV, TSV and XML read into owned values, which are then taped.
    if !matches!(source.format, SourceFormat::Jsonl | SourceFormat::JsonArray) {
        let records = open_records(path, source)
            .map_err(|e| anyhow!("reading {}: {e}", display_input(path)))?;
        return Ok(Box::new(OwnedTape::new(records)));
    }
    // Both failures name the input. Strict mode calls this directly, with no wrapper of
    // its own, so a missing file or a `json-array` document that is not an array would
    // otherwise print `No such file or directory` — or the array reader's complaint —
    // with nothing to say which file it meant.
    if let Some(e) = misread_binary(path, source.format) {
        bail!(e);
    }
    let inner: Box<dyn std::io::BufRead + Send> = if is_stdin(path) {
        Box::new(std::io::BufReader::new(std::io::stdin()))
    } else {
        Box::new(std::io::BufReader::new(
            std::fs::File::open(path)
                .with_context(|| format!("opening {}", display_input(path)))?,
        ))
    };
    Ok(match source.format {
        SourceFormat::JsonArray => Box::new(
            TapeJsonArrayReader::new(inner)
                .map_err(|e| anyhow!("reading {}: {e}", display_input(path)))?,
        ),
        SourceFormat::Jsonl => Box::new(TapeJsonlReader::new(inner)),
        SourceFormat::Csv
        | SourceFormat::Tsv
        | SourceFormat::Xml
        | SourceFormat::Avro
        | SourceFormat::Parquet => unreachable!("taped above"),
    })
}

/// Where a shape run's records come from: a reusable tape, whichever framing produced
/// it, plus whatever inference had to keep before the tape took over.
///
/// Every supported input is taped, so there is no second record model here to choose
/// between. If a format arrives that cannot be — one needing the whole document
/// resident, say — this grows a variant then, and the compiler will find every place
/// that has to care.
struct ShapeSource {
    reader: Box<dyn TapeSource + Send>,
    /// Owned values inference had to *keep* while sampling a stream. They replay first,
    /// so the run still sees every record exactly once, in order.
    prefix: Vec<std::result::Result<Value, JsonError>>,
}

/// The state a shape run threads through every record.
///
/// This exists so the two record models cannot drift apart: an owned `Value` and a
/// borrowed tape cursor both implement `Record`, `push` is generic over it, and every
/// other decision — rejects, drift, row-group flushing, the counters — happens here,
/// once, for both.
struct ShapeLoop<'a> {
    shaper: &'a mut Shaper,
    sink: &'a mut Box<dyn ShapeWriter>,
    rejects: &'a mut Option<std::io::BufWriter<std::fs::File>>,
    reject_path: &'a Path,
    drift_path: &'a Path,
    dataset: &'a str,
    rg: usize,
    rows_in: u64,
    rows_out: u64,
    rows_rejected: u64,
    parse_errors: u64,
    batches: u64,
}

impl ShapeLoop<'_> {
    /// Shape one record.
    fn record<'r, R: Record<'r>>(&mut self, rec: R) -> Result<()> {
        self.rows_in += 1;
        // An exploded record's rows are written as they reach a row group, so one record of
        // many elements is never held whole.
        let (sink, batches) = (&mut *self.sink, &mut self.batches);
        let pushed = self.shaper.push_flushing(rec, self.rg, |batch| {
            sink.write_batch(batch)
                .map_err(|e| shapeshift_core::ShapeError::Sink(format!("{e:#}")))?;
            *batches += 1;
            Ok(())
        });
        let outcome = match pushed {
            Ok(o) => o,
            Err(e) => {
                // A fail-closed policy (`schema: strict`, or `drift.policy: error`)
                // stops here. Persist what the run learned first — the report is how
                // you fix the spec it just failed against.
                if let Some(r) = self.shaper.drift_report() {
                    if let Err(w) = write_drift_report(self.drift_path, self.dataset, r) {
                        tracing::warn!("could not write the drift report: {w}");
                    }
                }
                return Err(e.into());
            }
        };
        match outcome {
            PushOutcome::Appended => self.rows_out += 1,
            // Counted by the shaper's filter report; nothing to keep or replay.
            PushOutcome::Filtered => {}
            // A change feed's `skip` op: counted by the shaper's change report.
            PushOutcome::Skipped => {}
            // An `explode:` record: its elements' rows, and its rejected ones kept as one line,
            // the record once with each rejected element's place in its array.
            PushOutcome::Exploded(e) => {
                self.rows_out += e.appended;
                self.rows_rejected += e.rejected.len() as u64;
                // The record is copied only when one of its elements was rejected.
                if let Some(line) = e.reject_line(|| rec.to_owned_value()) {
                    write_reject(self.rejects, self.reject_path, &line)?;
                }
            }
            PushOutcome::Rejected(reason) => {
                self.rows_rejected += 1;
                tracing::debug!(reason, "row rejected");
                // A valid JSON row that failed shaping (e.g. a required column was
                // null) is preserved for replay, like a parse error — a lenient run
                // never silently drops data. Materializing the record is confined to
                // this path, which is about to write it out anyway.
                let raw = rec.to_owned_value();
                write_reject(
                    self.rejects,
                    self.reject_path,
                    &serde_json::json!({"error": reason, "raw": raw}),
                )?;
            }
        }
        if self.shaper.pending() >= self.rg {
            if let Some(batch) = self.shaper.flush().map_err(anyhow::Error::from)? {
                self.sink.write_batch(batch)?;
                self.batches += 1;
            }
        }
        Ok(())
    }

    /// A record the source could not hand over: a malformed line is counted and
    /// sidecarred, an I/O failure ends the run.
    fn source_error(&mut self, e: JsonError) -> Result<()> {
        match e {
            JsonError::Parse { line, message, raw } => {
                self.parse_errors += 1;
                write_reject(
                    self.rejects,
                    self.reject_path,
                    &serde_json::json!({"line": line, "error": message, "raw": raw}),
                )
            }
            JsonError::Io(e) => Err(read_failed(e, "read error".into())),
        }
    }

    /// `(rows_in, rows_out, rejected, parse_errors, batches)`. Consumes the loop so the
    /// borrows it holds end before the caller finalizes the run.
    fn into_totals(self) -> (u64, u64, u64, u64, u64) {
        (
            self.rows_in,
            self.rows_out,
            self.rows_rejected,
            self.parse_errors,
            self.batches,
        )
    }
}

/// How the shape loop writes row groups: straight through, or via a writer thread. Both
/// take the batch by value, so the threaded one can hand ownership across without a copy.
trait ShapeWriter {
    fn write_batch(&mut self, batch: RecordBatch) -> Result<()>;
    fn set_source_position(&mut self, kind: &str, position: &Value) -> Result<()>;
    fn set_summary(&mut self, properties: Vec<(String, String)>) -> Result<()>;
    fn finish(&mut self) -> Result<SinkSummary>;
}

/// The single-threaded path: encode and write inline, exactly as before.
struct DirectSink(Box<dyn Sink + Send>);

impl ShapeWriter for DirectSink {
    fn write_batch(&mut self, batch: RecordBatch) -> Result<()> {
        self.0.write_batch(&batch).map_err(anyhow::Error::from)
    }
    fn set_source_position(&mut self, kind: &str, position: &Value) -> Result<()> {
        self.0
            .set_source_position(kind, position)
            .map_err(anyhow::Error::from)
    }
    fn set_summary(&mut self, properties: Vec<(String, String)>) -> Result<()> {
        self.0.set_summary(&properties).map_err(anyhow::Error::from)
    }
    fn finish(&mut self) -> Result<SinkSummary> {
        self.0.finish().map_err(anyhow::Error::from)
    }
}

impl ShapeWriter for PipelinedSink {
    fn write_batch(&mut self, batch: RecordBatch) -> Result<()> {
        PipelinedSink::write_batch(self, batch)
    }
    fn set_source_position(&mut self, kind: &str, position: &Value) -> Result<()> {
        PipelinedSink::set_source_position(self, kind, position)
    }
    fn set_summary(&mut self, properties: Vec<(String, String)>) -> Result<()> {
        PipelinedSink::set_summary(self, properties)
    }
    fn finish(&mut self) -> Result<SinkSummary> {
        PipelinedSink::finish(self)
    }
}

/// Row groups the writer may fall behind by. One in flight is enough to keep both
/// threads busy; more only raises peak memory, which is bounded by row-group size and
/// must stay that way.
const WRITER_QUEUE_DEPTH: usize = 1;

/// What the shape loop sends the writer. Finalizing is an **explicit** message, never
/// implied by the queue closing: a fail-closed run (`schema: strict`, `drift.policy:
/// error`) abandons the sink precisely so no reader can open a partial result, and a
/// writer that finalized on disconnect would hand back a complete file instead.
enum WriterMsg {
    Batch(RecordBatch),
    /// A pulled source's position, for the commit `Finish` makes.
    Position(String, Value),
    /// What the commit records about the write (its quality rules' counts).
    Summary(Vec<(String, String)>),
    Finish,
}

/// Where the sink currently lives.
enum WriterState {
    /// Still on this thread. A run with a single row group — every small input, and the
    /// 4-row cold-start case — never leaves this state, so it pays nothing for a thread
    /// it would not have overlapped anything with.
    Inline(Box<dyn Sink + Send>),
    Threaded {
        tx: Option<std::sync::mpsc::SyncSender<WriterMsg>>,
        handle: Option<std::thread::JoinHandle<Result<Option<SinkSummary>>>>,
    },
    /// Collected — `finish` (or `drop`) already took the result.
    Done,
}

/// Runs a [`Sink`] on its own thread, so encoding and compressing one row group overlaps
/// with shaping the next.
///
/// **What crosses the thread boundary matters more than that anything does.** The first
/// cut of this put the *source* on the far thread, handing `serde_json::Value`s over — a
/// tree of small heap allocations per record, allocated on one core and freed on the
/// other. That measured ~2x *slower* than single-threaded on both glibc and musl:
/// cross-thread frees fight the allocator, and the consumer chases pointers into memory
/// another core just wrote. An Arrow `RecordBatch` is the opposite shape — a handful of
/// large contiguous buffers behind an `Arc` — so it is nearly free to hand over and the
/// receiver reads it sequentially.
///
/// Memory stays bounded by the row group, not the input: at most `WRITER_QUEUE_DEPTH + 1`
/// batches exist at once.
struct PipelinedSink {
    state: WriterState,
    batches: u64,
}

impl PipelinedSink {
    /// Hold the sink; the thread is spawned on the *second* row group, once there is
    /// actually something to overlap. Spawning eagerly cost ~0.35 ms on a 3 ms cold
    /// start for no gain, since a one-row-group run has nothing to run alongside.
    fn spawn(sink: Box<dyn Sink + Send>) -> Self {
        PipelinedSink {
            state: WriterState::Inline(sink),
            batches: 0,
        }
    }

    fn start_thread(sink: Box<dyn Sink + Send>) -> WriterState {
        let (tx, rx) = std::sync::mpsc::sync_channel::<WriterMsg>(WRITER_QUEUE_DEPTH);
        let handle = std::thread::spawn(move || -> Result<Option<SinkSummary>> {
            let mut sink = sink;
            for msg in &rx {
                match msg {
                    WriterMsg::Batch(b) => sink.write_batch(&b).map_err(anyhow::Error::from)?,
                    WriterMsg::Position(kind, p) => sink
                        .set_source_position(&kind, &p)
                        .map_err(anyhow::Error::from)?,
                    WriterMsg::Summary(props) => {
                        sink.set_summary(&props).map_err(anyhow::Error::from)?
                    }
                    // Asked to commit: close the footer / write the table metadata.
                    WriterMsg::Finish => {
                        return sink.finish().map(Some).map_err(anyhow::Error::from)
                    }
                }
            }
            // The queue closed without a `Finish`: the run was abandoned. Leave the sink
            // unfinalized, and report that nothing was committed.
            Ok(None)
        });
        WriterState::Threaded {
            tx: Some(tx),
            handle: Some(handle),
        }
    }

    /// Hand over a row group. The first is written inline; from the second on it goes to
    /// the writer thread. A closed queue means the writer already failed, and its error
    /// is the real one — surface that rather than "channel closed".
    fn write_batch(&mut self, batch: RecordBatch) -> Result<()> {
        self.batches += 1;
        if let WriterState::Inline(_) = self.state {
            if self.batches == 1 {
                let WriterState::Inline(sink) = &mut self.state else {
                    unreachable!("just matched Inline")
                };
                return sink.write_batch(&batch).map_err(anyhow::Error::from);
            }
            // A second row group: there is real work to overlap now.
            let WriterState::Inline(sink) = std::mem::replace(&mut self.state, WriterState::Done)
            else {
                unreachable!("just matched Inline")
            };
            self.state = Self::start_thread(sink);
        }
        let WriterState::Threaded { tx, .. } = &self.state else {
            return Err(anyhow!("the writer was already collected"));
        };
        let tx = tx.as_ref().expect("sender live until finish");
        match tx.send(WriterMsg::Batch(batch)) {
            Ok(()) => Ok(()),
            Err(_) => Err(self
                .collect(None)
                .err()
                .unwrap_or_else(|| anyhow!("the writer stopped before the run finished"))),
        }
    }

    /// Hand over what the commit records about the write, ahead of it.
    fn set_summary(&mut self, properties: Vec<(String, String)>) -> Result<()> {
        match &mut self.state {
            WriterState::Inline(sink) => sink.set_summary(&properties).map_err(anyhow::Error::from),
            WriterState::Threaded { tx, .. } => {
                let tx = tx.as_ref().expect("sender live until finish");
                match tx.send(WriterMsg::Summary(properties)) {
                    Ok(()) => Ok(()),
                    Err(_) => Err(self
                        .collect(None)
                        .err()
                        .unwrap_or_else(|| anyhow!("the writer stopped before the run finished"))),
                }
            }
            WriterState::Done => Err(anyhow!("the writer was already collected")),
        }
    }

    /// Hand over a pulled source's position, ahead of the commit.
    fn set_source_position(&mut self, kind: &str, position: &Value) -> Result<()> {
        match &mut self.state {
            WriterState::Inline(sink) => sink
                .set_source_position(kind, position)
                .map_err(anyhow::Error::from),
            WriterState::Threaded { tx, .. } => {
                let tx = tx.as_ref().expect("sender live until finish");
                match tx.send(WriterMsg::Position(kind.to_string(), position.clone())) {
                    Ok(()) => Ok(()),
                    Err(_) => Err(self
                        .collect(None)
                        .err()
                        .unwrap_or_else(|| anyhow!("the writer stopped before the run finished"))),
                }
            }
            WriterState::Done => Err(anyhow!("the writer was already collected")),
        }
    }

    /// Commit: finalize the sink (asking the writer thread to, if there is one).
    fn finish(&mut self) -> Result<SinkSummary> {
        self.collect(Some(WriterMsg::Finish))?
            .ok_or_else(|| anyhow!("the writer stopped before it could finalize the output"))
    }

    /// Wind the sink up. `last` is `Some(Finish)` to commit and `None` to abandon —
    /// abandoning must never finalize, so a failed run leaves nothing a reader can open.
    fn collect(&mut self, last: Option<WriterMsg>) -> Result<Option<SinkSummary>> {
        match std::mem::replace(&mut self.state, WriterState::Done) {
            WriterState::Inline(mut sink) => match last {
                Some(_) => sink.finish().map(Some).map_err(anyhow::Error::from),
                None => Ok(None),
            },
            WriterState::Threaded { tx, handle } => {
                if let (Some(tx), Some(msg)) = (tx.as_ref(), last) {
                    let _ = tx.send(msg);
                }
                drop(tx);
                match handle {
                    Some(h) => h
                        .join()
                        .map_err(|_| anyhow!("the writer thread panicked"))?,
                    None => Err(anyhow!("the writer was already collected")),
                }
            }
            WriterState::Done => Err(anyhow!("the writer was already collected")),
        }
    }
}

impl Drop for PipelinedSink {
    fn drop(&mut self) {
        // Never a `Finish` here: reaching drop without an explicit commit means the run
        // was abandoned. Wind up without finalizing, and wait, so the output is left
        // unopenable rather than half-written by a detached thread racing the exit.
        let _ = self.collect(None);
    }
}

/// How an input path should read in a message: `-` is standard input.
fn display_input(path: &Path) -> String {
    if is_stdin(path) {
        "<stdin>".to_string()
    } else {
        path.display().to_string()
    }
}

fn cmd_infer(a: InferArgs) -> Result<()> {
    let dataset = a.dataset.clone().unwrap_or_else(|| stem_of(&a.input));
    let filter = a
        .filter
        .as_deref()
        .map(Predicate::parse)
        .transpose()
        .map_err(anyhow::Error::from)?;
    let source = a.source.spec(
        a.format.into(),
        Some(a.input.to_string_lossy().into_owned()),
    )?;
    let spec = infer_spec(&a.input, source, a.sample, filter, &dataset, !a.no_flatten)?;
    let yaml = spec.to_yaml().map_err(|e| anyhow!("{e}"))?;
    match a.out {
        Some(p) => {
            std::fs::write(&p, yaml).with_context(|| format!("writing {}", p.display()))?;
            eprintln!(
                "wrote spec for dataset `{dataset}` ({} columns) to {}",
                spec.columns.len(),
                p.display()
            );
        }
        None => print!("{yaml}"),
    }
    Ok(())
}

/// A spec inferred from a sample of `input`: what `shapeshift infer` prints, and the MCP
/// server's `shapeshift_infer` answers.
fn infer_spec(
    input: &Path,
    source: SourceSpec,
    sample: usize,
    filter: Option<Predicate>,
    dataset: &str,
    flatten: bool,
) -> Result<DatasetSpec> {
    let samples = sample_records(input, &source, sample, filter.as_ref())?;
    if samples.is_empty() {
        match &filter {
            Some(f) => bail!(
                "`where {f}` kept none of the records read from {}, so there is nothing to \
                 infer a schema from",
                input.display()
            ),
            None => bail!("no records read from {}", input.display()),
        }
    }
    let columns = infer_columns(samples.iter(), flatten);
    Ok(DatasetSpec {
        dataset: dataset.to_string(),
        filter: filter.map(|f| f.text().to_string()),
        changes: None,
        source,
        output: OutputSpec {
            format: OutputFormat::Parquet,
            path: format!("{dataset}.parquet"),
            compression: Compression::Snappy,
            partition_by: Vec::new(),
            merge_on: Vec::new(),
            catalog: None,
            apply: None,
            overwrite: None,
        },
        schema: SchemaMode::Infer,
        columns,
        drift: Default::default(),
        quality: Vec::new(),
        options: Default::default(),
        sync: None,
        explode: None,
    })
}

/// Split one `--partition-by` value on TOP-LEVEL commas only, so `region,tier` still
/// separates but the comma inside `bucket(16, id)` does not.
fn split_partition_entries(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut depth = 0usize;
    let mut cur = String::new();
    for ch in s.chars() {
        match ch {
            '(' => {
                depth += 1;
                cur.push(ch);
            }
            ')' => {
                depth = depth.saturating_sub(1);
                cur.push(ch);
            }
            ',' if depth == 0 => {
                if !cur.trim().is_empty() {
                    out.push(cur.trim().to_string());
                }
                cur.clear();
            }
            _ => cur.push(ch),
        }
    }
    if !cur.trim().is_empty() {
        out.push(cur.trim().to_string());
    }
    out
}

fn cmd_shape(a: ShapeArgs) -> Result<()> {
    if a.spec.is_some() && a.source.given() {
        bail!(
            "--delimiter, --no-header, --columns, --all-strings and --xml-record describe an \
             input when there is no spec; with --spec, set them in its `source.csv` or \
             `source.xml`"
        );
    }
    // 1. Assemble the effective spec (from file, or synthesized from inference).
    let mut spec = match &a.spec {
        Some(p) => {
            let text =
                std::fs::read_to_string(p).with_context(|| format!("reading {}", p.display()))?;
            // Validated below, once the flags have had their say: `--where` can stand in
            // for a `where` the file gets wrong, as `--output` can for its path.
            DatasetSpec::decode(&text).map_err(anyhow::Error::from)?
        }
        None => {
            let input = match (&a.input, &a.from) {
                (Some(i), _) => i.clone(),
                (None, Some(url)) => PathBuf::from(endpoint_name(url)),
                (None, None) => bail!("--input (or --from) is required when no --spec is given"),
            };
            // A catalog names the table's location, so it stands in for --output.
            let output = match (&a.output, &a.catalog) {
                (Some(o), _) => o.clone(),
                (None, Some(_)) => String::new(),
                (None, None) => {
                    bail!("--output (or --catalog) is required when no --spec is given")
                }
            };
            let default_format = if a.catalog.is_some() {
                OutputFormat::Iceberg
            } else {
                OutputFormat::Parquet
            };
            let dataset = a.dataset.clone().unwrap_or_else(|| stem_of(&input));
            DatasetSpec {
                dataset,
                filter: None,
                changes: None,
                source: match &a.from {
                    Some(url) if shapeshift_core::KafkaSourceSpec::is_url(url) => SourceSpec {
                        kafka: Some(
                            shapeshift_core::KafkaSourceSpec::from_url(url)
                                .map_err(anyhow::Error::from)?,
                        ),
                        ..SourceSpec::default()
                    },
                    Some(url) if shapeshift_core::DbKind::of_url(url).is_some() => {
                        let db = shapeshift_core::DbSourceSpec {
                            url: url.clone(),
                            ..Default::default()
                        };
                        match shapeshift_core::DbKind::of_url(url) {
                            Some(shapeshift_core::DbKind::Postgres) => SourceSpec {
                                postgres: Some(db),
                                ..SourceSpec::default()
                            },
                            _ => SourceSpec {
                                mysql: Some(db),
                                ..SourceSpec::default()
                            },
                        }
                    }
                    // The endpoint's body format and options: --format csv/tsv/xml with
                    // their flags; otherwise a JSON body.
                    Some(_) => {
                        let mut s = a.source.spec(a.format.into(), None)?;
                        let format = match s.format {
                            SourceFormat::Csv => shapeshift_core::HttpFormat::Csv,
                            SourceFormat::Tsv => shapeshift_core::HttpFormat::Tsv,
                            SourceFormat::Xml => shapeshift_core::HttpFormat::Xml,
                            SourceFormat::Jsonl | SourceFormat::JsonArray => {
                                shapeshift_core::HttpFormat::Json
                            }
                            SourceFormat::Avro | SourceFormat::Parquet => bail!(
                                "an endpoint's body is read as JSON, CSV, TSV or XML; a file \
                                 in {} is read with --input",
                                s.format.name()
                            ),
                        };
                        s.format = SourceFormat::Jsonl;
                        s.http = Some(shapeshift_core::HttpSourceSpec {
                            format,
                            ..Default::default()
                        });
                        s
                    }
                    None => a
                        .source
                        .spec(a.format.into(), Some(input.to_string_lossy().into_owned()))?,
                },
                output: OutputSpec {
                    format: a.to.map(Into::into).unwrap_or(default_format),
                    path: output,
                    compression: a.compression.map(Into::into).unwrap_or(Compression::Snappy),
                    partition_by: Vec::new(),
                    merge_on: Vec::new(),
                    catalog: None,
                    apply: None,
                    overwrite: None,
                },
                schema: SchemaMode::Infer,
                columns: Vec::new(),
                drift: Default::default(),
                quality: Vec::new(),
                options: Default::default(),
                sync: None,
                explode: None,
            }
        }
    };

    // 2. Apply CLI overrides onto a spec loaded from file.
    if let Some(input) = &a.input {
        if is_pulled(&spec.source) {
            bail!("--input names a file, and the spec reads an endpoint or a database: give one");
        }
        spec.source.path = Some(input.to_string_lossy().into_owned());
    }
    if let Some(url) = &a.from {
        spec.source.path = None;
        // A URL names an endpoint, a database or a topic: never a log.
        spec.source.log = None;
        if shapeshift_core::KafkaSourceSpec::is_url(url) {
            // A topic's records have no file format; where a table with no position starts
            // carries over from the spec.
            spec.source.http = None;
            spec.source.mysql = None;
            spec.source.postgres = None;
            spec.source.format = SourceFormat::Jsonl;
            spec.source.csv = None;
            spec.source.xml = None;
            // The URL names the brokers and the topic; what it cannot say (where a new table
            // starts, the format and its registry, TLS, SASL, the fields added to each record)
            // is the spec's.
            let kept = spec.source.kafka.take().unwrap_or_default();
            spec.source.kafka = Some(shapeshift_core::KafkaSourceSpec {
                start: kept.start,
                format: kept.format,
                registry: kept.registry,
                tls: kept.tls,
                sasl: kept.sasl,
                metadata: kept.metadata,
                ..shapeshift_core::KafkaSourceSpec::from_url(url).map_err(anyhow::Error::from)?
            });
        } else if let Some(kind) = shapeshift_core::DbKind::of_url(url) {
            spec.source.kafka = None;
            // A database's rows have no file format: what the spec said for a file goes.
            spec.source.http = None;
            spec.source.format = SourceFormat::Jsonl;
            spec.source.csv = None;
            spec.source.xml = None;
            // The spec's database settings carry over to the URL's kind.
            let db = spec.source.mysql.take().or(spec.source.postgres.take());
            let mut db = db.unwrap_or_default();
            db.url = url.clone();
            match kind {
                shapeshift_core::DbKind::Mysql => spec.source.mysql = Some(db),
                shapeshift_core::DbKind::Postgres => spec.source.postgres = Some(db),
            }
        } else {
            spec.source.mysql = None;
            spec.source.postgres = None;
            spec.source.kafka = None;
            spec.source.http.get_or_insert_with(Default::default).url = url.clone();
        }
    }
    let database_flags = [
        ("--query", a.query.is_some()),
        ("--source-table", a.source_table.is_some()),
        ("--watermark", a.watermark.is_some()),
        ("--start", a.start.is_some()),
    ];
    match spec.source.mysql.as_mut().or(spec.source.postgres.as_mut()) {
        Some(m) => {
            if let Some(q) = &a.query {
                m.query = Some(q.clone());
                m.table = None;
            }
            if let Some(t) = &a.source_table {
                m.table = Some(t.clone());
                m.query = None;
                // A table's tiebreak is its primary key.
                m.tiebreak = None;
            }
            if let Some(w) = &a.watermark {
                m.cursor = Some(w.clone());
            }
            if let Some(st) = &a.start {
                m.start = Some(st.clone());
            }
        }
        None => {
            if let Some((flag, _)) = database_flags.iter().find(|(_, set)| *set) {
                bail!("{flag} is for a database source: it goes with --from mysql://… or postgres://…");
            }
        }
    }
    if let Some(r) = &a.records {
        match spec.source.http.as_mut() {
            Some(h) => h.records = Some(r.clone()),
            None => bail!("--records is where an endpoint's records are: it goes with --from"),
        }
    }
    // Before anything reads the table (a sync step's seed and feed state included): a step of
    // a rebuild (`sync --into`) is given it as its `--output`.
    if let Some(output) = &a.output {
        spec.output.path = output.clone();
    }
    // A rebuild's feed starts at its end (its first step's; later ones resume where it is):
    // its seed reads the database from then on, and a change from before, replayed over the
    // seed, would outrank it and bring back what a hole in the feed lost (SPEC §5c).
    // A rebuild of a catalog's table is a table at its URL, in no catalog: its steps write it
    // there (`sync --into` made it with the table's schema, reaching the catalog to find it).
    // Read from the spec before `--catalog` below: only `sync --into` sets `rebuild`, and the
    // step's arguments it builds carry no `--catalog`, so the spec's is the table's.
    let catalogs_rebuild = a.rebuild && spec.output.catalog.is_some();
    if a.rebuild {
        spec.output.catalog = None;
        if let Some(k) = spec.source.kafka.as_mut() {
            k.start = shapeshift_core::KafkaStart::Latest;
        }
        // A log, from its head likewise. And a rebuild prunes nothing of it: the log is the
        // table's, which reads on behind the rebuild's position until it adopts it.
        if let Some(l) = spec.source.log.as_mut() {
            l.from_head = true;
            l.retain = None;
        }
    }
    if let Some(fmt) = a.to {
        spec.output.format = fmt.into();
    }
    // --catalog takes the table out of the spec's directory and into the catalog: the
    // spec's path no longer applies, and the output is an Iceberg table unless --to says
    // otherwise (which validation then refuses).
    if let (Some(uri), Some(table)) = (&a.catalog, &a.table) {
        spec.output.catalog = Some(CatalogSpec {
            uri: uri.clone(),
            table: table.clone(),
            warehouse: None,
        });
        spec.output.path.clear();
        if a.to.is_none() {
            spec.output.format = OutputFormat::Iceberg;
        }
    }
    if let Some(w) = &a.warehouse {
        match spec.output.catalog.as_mut() {
            Some(c) => c.warehouse = Some(w.clone()),
            None => bail!(
                "--warehouse names a warehouse of a REST catalog; this run writes to none (give \
                 --catalog, or `output.catalog` in the spec)"
            ),
        }
    }
    // A step of a catalog's table's rebuild is given it by `sync --into`, as the table's: the
    // step itself writes to no catalog.
    if a.insecure_catalog && spec.output.catalog.is_none() && !catalogs_rebuild {
        bail!(
            "--insecure-catalog lets a REST catalog's credentials go over plain http; this run \
             writes to no catalog (give --catalog, or `output.catalog` in the spec)"
        );
    }
    if let Some(c) = a.compression {
        spec.output.compression = c.into();
    }
    if !a.partition_by.is_empty() {
        spec.output.partition_by = a
            .partition_by
            .iter()
            .flat_map(|s| split_partition_entries(s))
            .collect();
    }
    if !a.merge_on.is_empty() {
        spec.output.merge_on = a.merge_on.iter().map(|k| k.trim().to_string()).collect();
    }
    if let Some(w) = &a.filter {
        spec.filter = Some(w.clone());
    }
    if let Some(p) = a.on_drift {
        spec.drift.policy = p.into();
    }
    if let Some(c) = &a.rescue_column {
        spec.drift.rescue_column = c.clone();
    }
    if a.metrics_file.is_some() {
        report_dataset(&spec.dataset);
    }
    spec.validate().map_err(anyhow::Error::from)?;
    // A spec with `sync:` seeds as it follows: a `shape` of it would follow only, and record
    // none of its state.
    match (&spec.sync, a.sync_step) {
        (Some(_), false) => bail!(
            "a spec with `sync:` runs with `shapeshift sync --spec …`, which reads its seed as it \
             follows its feed"
        ),
        (None, true) => bail!(
            "`shapeshift sync` runs a spec with a `sync:` block (its seed); this one has none: run \
             it with `shapeshift shape`"
        ),
        _ => {}
    }
    // A log keeps a change as long as its spec's `retain` says: the tombstones must last as
    // long, before anything is read. (A topic says its own, read with its head.)
    if let Some(log) = spec.source.log.as_ref().filter(|_| a.sync_step) {
        sync::tombstones_cover(
            &spec,
            log.retain_ms().map_err(anyhow::Error::from)?,
            "`source.log.retain`",
        )?;
    }

    // 3. Resolve the input: a path, or an endpoint (named in messages without its query).
    let database = spec.source.mysql.as_ref().or(spec.source.postgres.as_ref());
    let input = match (&spec.source.http, database, &spec.source.path) {
        _ if spec.source.kafka.is_some() => {
            let k = spec.source.kafka.as_ref().expect("checked");
            format!("kafka://{}/{}", k.brokers.join(","), k.topic)
        }
        _ if spec.source.log.is_some() => {
            format!("log {}", spec.source.log.as_ref().expect("checked").path)
        }
        (Some(h), _, _) => endpoint_name(&h.url),
        (None, Some(m), _) => endpoint_name(&m.url),
        (None, None, Some(p)) => p.clone(),
        (None, None, None) => bail!("no input path (set source.path in the spec or pass --input)"),
    };
    let input = PathBuf::from(input);
    // A local Parquet output that is the input itself would be emptied (its sink creates the
    // file) before a row of it is read: refused, before anything is written.
    if spec.output.format == OutputFormat::Parquet
        && spec.output.catalog.is_none()
        && !looks_like_url(&spec.output.path)
        && spec.source.path.is_some()
    {
        let out = resolve_parquet_path(&spec.output.path, &spec.dataset);
        if same_file(&input, &out) {
            bail!(
                "the input `{}` is the output file: writing it would empty it before it is \
                 read. Write elsewhere (and move the result over it after)",
                input.display()
            );
        }
    }
    let source = spec.source.clone();
    let bounds = shapeshift_core::Bounds {
        max_records: a.max_records,
        max_pages: a.max_pages,
        max_wait: a
            .max_wait
            .as_deref()
            .map(|w| {
                shapeshift_core::duration_ms(w)
                    .map(|ms| std::time::Duration::from_millis(ms.max(0) as u64))
            })
            .transpose()
            .map_err(anyhow::Error::from)?,
    };
    // A log is read from this machine's disk: no host, no credential. A sync step's seed reads
    // its database over the network, and `sync step` hands it these.
    if spec.source.log.is_some()
        && !a.sync_step
        && (a.insecure_source || !a.source_hosts.is_empty())
    {
        bail!(
            "--insecure-source and --source-hosts apply to a source over the network, and a log \
             (`source.log`) is read from this machine's disk"
        );
    }
    if !is_pulled(&spec.source) && (bounds.any() || a.insecure_source || !a.source_hosts.is_empty())
    {
        bail!(
            "--max-records, --max-pages, --max-wait, --insecure-source and --source-hosts apply to an endpoint, \
             a database, a topic or a log (--from, or `source.http` / `source.mysql` / `source.postgres` / \
             `source.kafka` / `source.log`)"
        );
    }

    if !spec.output.partition_by.is_empty() && spec.output.format != OutputFormat::Iceberg {
        bail!("`partition_by` applies only to Iceberg tables (--to iceberg)");
    }
    if a.append && spec.output.format != OutputFormat::Iceberg {
        bail!("--append applies only to Iceberg tables (--to iceberg)");
    }
    let merging = !spec.output.merge_on.is_empty();
    // A changelog is the table's history: each run adds to it, never replaces it.
    // An overwrite of partitions writes onto the table too, and replaces only what it writes.
    let overwrite = spec.output.overwrite.is_some();
    // A source that reads on from the table's position adds to it: each run holds only what
    // is new. (Only an Iceberg table records a position.)
    let positioned = spec.output.format == OutputFormat::Iceberg && keeps_position(&spec.source);
    let append = a.append
        || overwrite
        || positioned
        || spec.output.apply == Some(shapeshift_core::ApplyMode::Changelog);
    let run_id = a.run_id.as_deref();

    // A run that an earlier attempt already committed is done: report its snapshot and
    // read nothing. (An attempt that commits while this one runs is caught at commit.)
    if let Some(id) = run_id {
        if spec.output.format != OutputFormat::Iceberg {
            bail!(
                "--run-id applies only to Iceberg tables (--to iceberg): a Parquet file has no \
                 history to record the run in"
            );
        }
        if let Some(found) = find_run(&spec, a.insecure_catalog, id)? {
            let summary = shapeshift_iceberg::earlier_attempt_summary(&found);
            let primary = PathBuf::from(match &spec.output.catalog {
                Some(c) => &c.table,
                None => &spec.output.path,
            });
            if a.summary_json || a.metrics_file.is_some() {
                // Nothing was read, so nothing was filtered; the spec's `where` still shows.
                let filter = spec.filter.as_ref().map(|expr| FilterReport {
                    expr: expr.trim().to_string(),
                    ..FilterReport::default()
                });
                let doc = shape_json(
                    &spec,
                    &primary,
                    [0; 5],
                    &summary,
                    None,
                    None,
                    filter.as_ref(),
                    None,
                    run_id,
                );
                report_summary(&doc);
                if a.summary_json {
                    println!("{doc}");
                    return Ok(());
                }
            }
            if !a.summary_json {
                println!(
                    "run `{id}` is already in {}: an earlier attempt committed snapshot {} \
                     (sequence number {}). Nothing was read or written.",
                    primary.display(),
                    found.snapshot_id,
                    found.sequence_number
                );
            }
            return Ok(());
        }
    }

    // An endpoint: the table's recorded position, then the records from it.
    let access = SourceAccess {
        insecure: a.insecure_source,
        hosts: a.source_hosts.clone(),
    };
    // A rebuild's first step over a log: where it starts, written beside it before its source
    // opens, so the table's prune keeps what it reads from there until this step commits.
    #[cfg(feature = "log")]
    if a.rebuild && a.sync_step {
        if let Some(log) = &spec.source.log {
            mark_rebuild_start(&spec, &log.path, a.insecure_catalog)?;
        }
    }
    let mut pulled = open_pulled(&spec, &bounds, &access, a.insecure_catalog, a.replay_from)?;
    if a.rebuild {
        pause_point("rebuild-opened");
    }
    let mut records = pulled
        .as_mut()
        .map(|p| p.records.take().expect("just opened"));
    // A resumed run's source and where it began: a loss while it reads (in inference's sample
    // or the run's own pass) is a conflict when the table's position moved meanwhile.
    let resumed = pulled
        .as_ref()
        .filter(|p| p.resumed)
        .map(|p| (p.source.kind(), p.table_at.clone()));
    // A sync step: the seed's next chunk goes in ahead of the feed's changes, as the reads of
    // a snapshot (`op: r`), which every change to their keys outranks.
    let mut seed = None;
    // How many of the records ahead of the source's own are the seed's.
    let mut seed_rows = 0usize;
    let mut feed_lsn: Option<std::sync::Arc<std::sync::atomic::AtomicU64>> = None;
    let mut feed_gtid: Option<std::sync::Arc<std::sync::OnceLock<String>>> = None;
    if a.sync_step {
        let meta = table_metadata(&spec, a.insecure_catalog)?;
        // A rebuild's first step records its feed's position with its first chunk (the end,
        // where its feed starts): one with a seed and no position would start its feed at the
        // end again, past what changed since that first chunk.
        if a.rebuild {
            let positioned = match &meta {
                Some(m) => shapeshift_iceberg::table_source_position(m, spec.feed_kind())
                    .map_err(anyhow::Error::from)?
                    .is_some(),
                None => false,
            };
            if let Some(m) = &meta {
                let seeded = sync::recorded_seed(Some(m))?.is_some();
                if seeded && !positioned {
                    bail!(
                        "the rebuild at {} records its seed and no feed position: its feed would \
                         start again at the end, past changes to rows already seeded. Rebuild at \
                         a new name",
                        spec.output.path
                    );
                }
            }
            // Its first step over a log: the head it takes now is where its feed starts, so
            // what the capture posted before the hole must be sealed by now (SPEC §5c).
            if !positioned && spec.source.log.is_some() {
                eprintln!(
                    "note: this rebuild's feed starts at the log's head as it is now. Changes the \
                     capture made before the hole are behind it only once the capture has \
                     posted past the hole and its connector has sealed them (flushed): if not, \
                     they would be replayed over the seed (SPEC §5c)"
                );
            }
        }
        let mut step = sync::seed_step(&spec, meta.as_ref(), access.insecure, &access.hosts)?;
        if let Some(why) = &step.waiting {
            eprintln!("note: {why}");
        }
        let rows: Vec<Value> = std::mem::take(&mut step.records);
        seed_rows = rows.len();
        // The lowest WAL position of a change the step reads (Debezium's `source.lsn`): the
        // capture started at or before it, and a seed read from a standby waits for it.
        let lowest = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(u64::MAX));
        let seen = lowest.clone();
        // And the first GTID (Debezium for MySQL's `source.gtid`) of a change that has one
        // (a snapshot's reads, `op: r`, may have none): a seed from a replica waits until the
        // replica holds every transaction of its source through it. One feed of one server
        // gives its changes in the server's order, so the first is the earliest; were it not
        // (a later change read first), the wait would only be for a later point, never an
        // earlier one, so a replica is never read sooner for it.
        let first_gtid = std::sync::Arc::new(std::sync::OnceLock::<String>::new());
        let gtid_seen = first_gtid.clone();
        records = records.map(|feed| {
            let feed = feed.inspect(move |r| {
                let Ok(v) = r.as_ref() else { return };
                if let Some(n) = v.pointer("/source/lsn").and_then(Value::as_u64) {
                    seen.fetch_min(n, std::sync::atomic::Ordering::Relaxed);
                }
                if let Some(g) = v.pointer("/source/gtid").and_then(Value::as_str) {
                    // The first one alone is kept: later ones leave it as it is.
                    let _ = gtid_seen.set(g.to_string());
                }
            });
            Box::new(rows.into_iter().map(Ok).chain(feed)) as shapeshift_json::RecordSource
        });
        feed_lsn = Some(lowest);
        feed_gtid = Some(first_gtid);
        seed = Some(step);
    }

    // 4. Build the shaper (inferring in Infer mode). The source is opened **once**:
    // inference reads the head and hands back a reader that still yields every record,
    // so a pipe or `-` shapes the same rows a regular file would.
    // A feed (a topic, a log) reads nothing again at its position, unlike an endpoint or a
    // database.
    let feed = spec.source.kafka.is_some() || spec.source.log.is_some();
    let (mut inferred, reader) = if spec.schema == SchemaMode::Infer {
        let filter = spec
            .filter
            .as_deref()
            .map(Predicate::parse)
            .transpose()
            .map_err(anyhow::Error::from)?;
        let row = spec.changes.as_ref().and_then(|c| c.row.as_deref());
        let (columns, sampled, flags, reader) = infer_and_chain(
            &input,
            &mut records,
            &source,
            spec.options.infer_sample,
            spec.options.flatten,
            filter.as_ref(),
            row,
        )
        .map_err(|e| match &resumed {
            Some((kind, start)) => {
                lost_or_moved(e, &spec, a.insecure_catalog, kind, start.as_ref())
            }
            None => e,
        })?;
        // A source that decodes its records with their own schemas (a topic's, from its
        // registry) says the columns' types: the sample's values only show what they look like.
        // Only the records sampled say so, not others read with them or dropped by the filter;
        // a seed's rows, ahead of the source's own, are not its.
        let declared = pulled
            .as_ref()
            .map(|p| p.source.declared(&flags[seed_rows.min(flags.len())..]))
            .unwrap_or_default();
        let columns = shapeshift_core::with_declared(columns, &declared, row, spec.options.flatten);
        // Only when it kept nothing (records it kept that carry no field to infer from
        // are the same case they are without a filter), and nothing is declared either.
        // A topic with nothing new is not a filter that kept nothing: it had nothing to keep.
        let nothing_read = feed
            && pulled
                .as_ref()
                .and_then(|p| p.source.outcome())
                .is_some_and(|(_, progress)| progress.new == 0);
        if let (Some(f), 0, true, false) = (&filter, sampled, spec.columns.is_empty(), nothing_read)
        {
            bail!(
                "`where {f}` kept none of the records sampled from {} (`infer_sample` is {}), \
                 so there is no schema to infer: check the expression, or declare the \
                 columns",
                display_input(&input),
                spec.options.infer_sample
            );
        }
        (columns, Some(reader))
    } else {
        (Vec::new(), None)
    };
    // A topic's run that read no row (a topic, unlike an endpoint or a database, reads nothing
    // again at its position). If its position did not move either, there is nothing to write
    // or record: it says so, and commits nothing. If it moved (past tombstones, transaction
    // markers or an aborted transaction, or to where a new table starts), the position is
    // committed in an empty snapshot, in the table's own columns when there is nothing to
    // infer them from. Endpoints and databases are left to the path below.
    // A sync step whose seed read rows commits them, however idle its feed.
    let seed_read = seed.as_ref().is_some_and(|s: &sync::SeedStep| s.changed);
    if let Some(p) = pulled.as_ref().filter(|_| feed) {
        if let Some((end, progress)) = p.source.outcome() {
            if progress.new == 0 && progress.replayed == 0 && !seed_read {
                let no_columns = inferred.is_empty() && spec.columns.is_empty();
                let table = if end != p.start && no_columns {
                    table_metadata(&spec, a.insecure_catalog)?
                } else {
                    None
                };
                if let Some(meta) = &table {
                    inferred =
                        shapeshift_iceberg::table_columns(meta).map_err(anyhow::Error::from)?;
                } else if end != p.start
                    && no_columns
                    && p.start.is_none()
                    && spec
                        .source
                        .kafka
                        .as_ref()
                        .is_some_and(|k| k.start == shapeshift_core::KafkaStart::Latest)
                {
                    bail!(
                        "`source.kafka.start: latest` read nothing on the table's first run (it \
                         starts at the topic's end), and a new table needs columns to keep that \
                         position in: declare `columns`, and the first run creates the table"
                    );
                }
                if end == p.start || (no_columns && table.is_none()) {
                    let report: PullReport =
                        (p.source.kind(), p.start.clone(), p.start.clone(), progress);
                    let follow = follow_of(p.source.as_ref(), 0);
                    let idle = idle_sync(&spec, seed.as_ref(), follow.as_ref())?;
                    report_nothing_new(&spec, &a, &input, &report, follow.as_ref(), idle, run_id);
                    return Ok(());
                }
            }
        }
    }
    // A source that keeps a position and read nothing to infer columns from adds nothing to a
    // table it has written before: its columns are the table's own, the declared ones taking
    // precedence (`effective_columns` keeps a declared column over an inferred one).
    if positioned && inferred.is_empty() {
        if let Some(meta) = table_metadata(&spec, a.insecure_catalog)? {
            inferred = shapeshift_iceberg::table_columns(&meta).map_err(anyhow::Error::from)?;
        }
    }
    let mut shaper = Shaper::from_spec(&spec, &inferred).map_err(anyhow::Error::from)?;
    // The table's schema: a change feed's batches carry one more column, which marks the
    // deletes for the merge sink and is never written.
    let schema = shaper.table_schema();
    let order_by: &[String] = spec.changes.as_ref().map_or(&[], |c| c.order_by.as_slice());
    // How long a delete is remembered against `order_by` (`changes.tombstone_retention`).
    let retention_ms = match &spec.changes {
        Some(c) => c.retention_ms().map_err(anyhow::Error::from)?,
        None => shapeshift_iceberg::DEFAULT_TOMBSTONE_RETENTION_MS,
    };

    // 5. Resolve the output + create the sink. A catalog table counts as remote output:
    // its sidecars are named after the dataset in the working directory.
    let output_is_url = spec.output.catalog.is_some() || looks_like_url(&spec.output.path);
    let (sink, primary): (Box<dyn Sink + Send>, PathBuf) = match spec.output.format {
        OutputFormat::Iceberg if spec.output.catalog.is_some() => {
            let cat = spec.output.catalog.as_ref().expect("checked");
            let s = objstore_catalog_sink(
                CatalogTarget {
                    spec: cat,
                    insecure: a.insecure_catalog,
                },
                schema.clone(),
                spec.output.compression,
                append,
                &spec.output.partition_by,
                MergeOn {
                    keys: &spec.output.merge_on,
                    order_by,
                    retention_ms,
                    overwrite,
                },
                run_id,
            )?;
            (s, PathBuf::from(&cat.table))
        }
        OutputFormat::Parquet if output_is_url => {
            let s =
                objstore_parquet_sink(&spec.output.path, schema.clone(), spec.output.compression)?;
            (s, PathBuf::from(&spec.output.path))
        }
        OutputFormat::Parquet => {
            let file = resolve_parquet_path(&spec.output.path, &spec.dataset);
            let s = ParquetSink::create(&file, schema.clone(), spec.output.compression)
                .map_err(anyhow::Error::from)?;
            (Box::new(s), file)
        }
        OutputFormat::Iceberg if output_is_url => {
            let s = objstore_iceberg_sink(
                &spec.output.path,
                schema.clone(),
                spec.output.compression,
                append,
                &spec.output.partition_by,
                MergeOn {
                    keys: &spec.output.merge_on,
                    order_by,
                    retention_ms,
                    overwrite,
                },
                run_id,
            )?;
            (s, PathBuf::from(&spec.output.path))
        }
        OutputFormat::Iceberg => {
            let dir = PathBuf::from(&spec.output.path);
            let mut s = if merging {
                IcebergSink::create_merge(
                    &dir,
                    schema.clone(),
                    spec.output.compression,
                    &spec.output.partition_by,
                    &spec.output.merge_on,
                )
            } else {
                IcebergSink::create(
                    &dir,
                    schema.clone(),
                    spec.output.compression,
                    append,
                    &spec.output.partition_by,
                )
            }
            .map_err(anyhow::Error::from)?;
            if !order_by.is_empty() {
                s.order_changes_by(order_by, retention_ms)
                    .map_err(anyhow::Error::from)?;
            }
            if overwrite {
                s.overwrite_partitions().map_err(anyhow::Error::from)?;
            }
            if let Some(id) = run_id {
                s.set_run_id(id).map_err(anyhow::Error::from)?;
            }
            (Box::new(s), dir)
        }
    };

    // 6. Stream + shape, sidecarring source parse errors. In Infer mode the reader is
    // the one inference already started; in Strict mode nothing has read the source yet.
    let reader = match reader {
        Some(r) => r,
        // Strict mode: nothing has read the source yet, so it goes straight onto the
        // tape with no prefix to replay.
        None => ShapeSource {
            reader: match records.take() {
                Some(r) => Box::new(OwnedTape::new(r)),
                None => open_tape_reader(&input, &source)?,
            },
            prefix: Vec::new(),
        },
    };
    // The reject sidecar is always local. For a URL output, name it after the
    // dataset in the cwd (a `<url>.rejects.jsonl` local file can't be created).
    let reject_path = if output_is_url {
        PathBuf::from(format!("{}.rejects.jsonl", spec.dataset))
    } else {
        PathBuf::from(format!("{}.rejects.jsonl", spec.output.path))
    };
    // The drift report follows the same rule, and is written only if drift is seen.
    let drift_path = if output_is_url {
        PathBuf::from(format!("{}.drift.json", spec.dataset))
    } else {
        PathBuf::from(format!("{}.drift.json", spec.output.path))
    };
    // The quality report too, written whenever the spec has rules, a clean run's included.
    let quality_path = if output_is_url {
        PathBuf::from(format!("{}.quality.json", spec.dataset))
    } else {
        PathBuf::from(format!("{}.quality.json", spec.output.path))
    };
    // Start clean: a stale sidecar from a previous run must not sit beside fresh
    // output (a clean rerun would otherwise leave old rejects behind).
    for stale in [&reject_path, &drift_path, &quality_path] {
        match std::fs::remove_file(stale) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e).with_context(|| format!("removing {}", stale.display())),
        }
    }
    let mut rejects: Option<std::io::BufWriter<std::fs::File>> = None;
    let rg = spec.options.row_group_rows.max(1);

    // Encoding and compressing a row group is substantial, and it used to take turns
    // with shaping on one core. Unless asked not to, hand finished batches to a writer
    // thread so the two overlap. Row order, row-group boundaries, and the bytes written
    // are unchanged — only who is idle changes.
    let mut sink: Box<dyn ShapeWriter> = if a.pipeline.enabled() {
        Box::new(PipelinedSink::spawn(sink))
    } else {
        Box::new(DirectSink(sink))
    };

    // The per-record work lives in one place so both record models run *exactly* the
    // same logic: an owned `serde_json::Value` and a borrowed tape cursor both satisfy
    // `Record`, and `push` is generic over it.
    let mut run = ShapeLoop {
        shaper: &mut shaper,
        sink: &mut sink,
        rejects: &mut rejects,
        reject_path: &reject_path,
        drift_path: &drift_path,
        dataset: &spec.dataset,
        rg,
        rows_in: 0,
        rows_out: 0,
        rows_rejected: 0,
        parse_errors: 0,
        batches: 0,
    };

    // Records parsed onto a reusable tape, whose strings point back into the read
    // buffer: nothing is allocated per record. Whatever inference had to keep replays
    // first, as owned values — both models implement `Record`, so the loop is the same.
    let ShapeSource { mut reader, prefix } = reader;
    // A feed's lost position met part way: a conflict where the table moved meanwhile.
    let lost = |e: anyhow::Error| match &resumed {
        Some((kind, start)) => lost_or_moved(e, &spec, a.insecure_catalog, kind, start.as_ref()),
        None => e,
    };
    // A test holds a run at its first record read, nothing committed, to kill it while it reads
    // (`SHAPESHIFT_TEST_PAUSE`; a debug build's, and nothing in a release one).
    let mut read_one = false;
    for item in prefix {
        match item {
            Ok(v) => run.record(&v)?,
            Err(e) => run.source_error(e).map_err(lost)?,
        }
        if !read_one {
            read_one = true;
            pause_point("record-read");
        }
    }
    while let Some(item) = reader.next_tape() {
        match item {
            Ok(tape) => run.record(TapeRecord::new(tape.as_value()))?,
            Err(e) => run.source_error(e).map_err(lost)?,
        }
        if !read_one {
            read_one = true;
            pause_point("record-read");
        }
    }

    let (rows_in, rows_out, rows_rejected, parse_errors, mut batches) = run.into_totals();
    if let Some(batch) = shaper.flush().map_err(anyhow::Error::from)? {
        sink.write_batch(batch)?;
        batches += 1;
    }
    if let Some(mut w) = rejects {
        // Fail closed: a lost flush must not report success.
        w.flush()
            .with_context(|| format!("flushing {}", reject_path.display()))?;
    }
    // The endpoint's position goes into the same commit as the rows it read.
    let pull = match &pulled {
        Some(p) => {
            let (position, progress) = p
                .source
                .outcome()
                .ok_or_else(|| anyhow!("the endpoint was not read to the end of its run"))?;
            if let Some(pos) = &position {
                // The table's position as the run read it, still: else another writer (an
                // adoption, another step) committed since, and this run's rows and position,
                // read from the old one, would land on a table that no longer is there. A
                // commit after this read is the commit's own guard's: the sink loaded the
                // table it commits onto when it was opened, before this, and a write that
                // carries a position is never rebuilt onto another writer's commit (a local
                // table, an object store's or a catalog's), so it is a conflict.
                if p.resumed {
                    let now = source_position(&spec, a.insecure_catalog, p.source.kind())?;
                    if let Some(moved) = position_moved(p.table_at.as_ref(), now)? {
                        return Err(anyhow::Error::from(ShapeError::Conflict(format!(
                            "the table's {} position moved while this run read the source \
                             ({moved}): nothing was written. Run it again",
                            p.source.kind()
                        ))));
                    }
                }
                let recorded = shapeshift_core::recorded_position(pos, p.source.as_ref());
                sink.set_source_position(p.source.kind(), &recorded)?;
            }
            Some((p.source.kind(), p.start.clone(), position, progress))
        }
        None => None,
    };
    // A topic's run that wrote no row and whose position did not move commits nothing. (A
    // run with declared columns reaches here with its records drained; one without is
    // decided before its schema, above.)
    let seed_moved = seed.as_ref().is_some_and(|s| s.changed);
    if let Some((kind, start, end, progress)) = pull.as_ref().filter(|_| feed) {
        if rows_in == 0 && end == start && start.is_some() && !seed_moved {
            let report: PullReport = (*kind, start.clone(), start.clone(), progress.clone());
            let follow = pulled
                .as_ref()
                .and_then(|p| follow_of(p.source.as_ref(), rows_rejected + parse_errors));
            let idle = idle_sync(&spec, seed.as_ref(), follow.as_ref())?;
            report_nothing_new(&spec, &a, &input, &report, follow.as_ref(), idle, run_id);
            return Ok(());
        }
    }
    // What the quality rules found goes into the same commit: the table's history says which
    // of its writes were clean.
    let quality = shaper.quality_report();
    if let Some(q) = &quality {
        sink.set_summary(q.summary_properties())?;
    }
    // A raw copy's commit says where it is incomplete: the holes its run went past.
    if let (true, Some((_, _, _, progress))) = (spec.is_raw_kafka(), &pull) {
        sink.set_summary(progress.copy_summary())?;
    }
    // A sync step records its seed and the state it leaves the table in, which the feed's
    // head (read once its records are drained) decides.
    let mut sync_state = None;
    let mut follow_before = None;
    if let (Some(step), Some(sync)) = (&mut seed, &spec.sync) {
        let f = pulled
            .as_ref()
            .and_then(|p| follow_of(p.source.as_ref(), rows_rejected + parse_errors));
        // Refused before the commit: the sink, dropped unfinished, removes what it wrote.
        sync::feed_tombstones_cover(&spec, f.as_ref())?;
        if let Some(lowest) = &feed_lsn {
            let n = lowest.load(std::sync::atomic::Ordering::Relaxed);
            step.after.note_lsn((n != u64::MAX).then_some(n));
        }
        if let Some(first) = &feed_gtid {
            step.after.note_gtid(first.get().cloned());
        }
        let state = sync::state_of(
            step.after.done,
            f.as_ref(),
            sync.level_within_ms().map_err(anyhow::Error::from)?,
            rows_rejected + parse_errors,
        );
        sink.set_summary(sync::properties(&step.after, state))?;
        sync_state = Some(state);
        follow_before = Some(f);
    }
    // A test kills a run at either side of its commit: just before, nothing lands; just after,
    // its rows and its position both have.
    pause_point("pre-commit");
    let summary: SinkSummary = sink.finish()?;
    pause_point("committed");
    // Where the feed stands: its lag and headroom. A plain run reads them now that it has
    // committed; a sync step read them before, as the state it committed (`level` or
    // `catching-up`) is judged from them, and reports what it judged. The feed was drained by
    // then, so the two differ only by what arrived during the commit.
    let follow = match follow_before {
        Some(f) => f,
        None => pulled
            .as_ref()
            .and_then(|p| follow_of(p.source.as_ref(), rows_rejected + parse_errors)),
    };
    // A log's segments the committed position has passed, and older than `retain`: applied
    // first, deleted after.
    let pruned = pull
        .as_ref()
        .and_then(|_| prune_log(&spec, a.insecure_catalog));

    // 7. Report. The full drift report goes beside the output either way.
    let filter = shaper.filter_report().cloned();
    let explode = shaper.explode_report().cloned();
    let changes = shaper.change_report().cloned();
    let drift = shaper.into_drift_report();
    let drift_report = match &drift {
        Some(report) if !report.is_clean() => {
            write_drift_report(&drift_path, &spec.dataset, report)?;
            Some(drift_path.as_path())
        }
        _ => None,
    };
    // The run has committed: a report that cannot be written is said, and the run, whose
    // counts are in its snapshot and its summary, still succeeds.
    if let Some(q) = &quality {
        if let Err(e) = write_quality_report(&quality_path, &spec.dataset, q) {
            eprintln!("warning: the quality report was not written: {e:#}");
        }
    }
    // A sync step's compaction, read whichever report it prints, so its warning is said at
    // every step.
    let compaction = match (&seed, sync_state) {
        (Some(_), Some(_)) => compaction_read(&spec, a.insecure_catalog),
        _ => None,
    };
    if a.summary_json || a.metrics_file.is_some() {
        let rejects = (parse_errors + rows_rejected > 0).then_some(reject_path.as_path());
        let doc = shape_json(
            &spec,
            &primary,
            [rows_in, rows_out, rows_rejected, parse_errors, batches],
            &summary,
            rejects,
            drift.as_ref().map(|r| (r, drift_report)),
            filter.as_ref(),
            changes.as_ref(),
            run_id,
        );
        let mut doc = doc;
        if let Some(p) = &pull {
            doc["source"] = pull_json(p);
        }
        pruned_json(&mut doc, pruned.as_ref());
        if let Some(f) = &follow {
            doc["sync"] = f.to_json();
        }
        if let (Some(step), Some(state)) = (&seed, sync_state) {
            sync_json(&mut doc, step, state);
            compaction_json(&mut doc, compaction);
            slot_json(&mut doc, &spec, &access);
        }
        if let Some(q) = &quality {
            doc["quality"] = quality_json(q, &quality_path);
        }
        if let Some(e) = &explode {
            doc["explode"] = serde_json::json!({
                "path": e.path,
                "records": e.records,
                "rows": e.rows,
                "empty": e.empty,
            });
        }
        report_summary(&doc);
        if a.summary_json {
            println!("{doc}");
            return Ok(());
        }
    }
    println!(
        "shaped `{}` → {} ({:?})",
        spec.dataset,
        primary.display(),
        spec.output.format
    );
    // `filtered=` appears only with a `where`, so a run without one reports as it did.
    let filtered = filter
        .as_ref()
        .map(|f| format!(" filtered={}", f.filtered))
        .unwrap_or_default();
    println!(
        "rows_in={rows_in} rows_out={rows_out}{filtered} rejected={rows_rejected} \
         parse_errors={parse_errors} row_groups={batches} bytes={}",
        summary.bytes
    );
    if let Some(f) = &filter {
        print_filter(f, rows_in);
    }
    if let Some(e) = &explode {
        println!(
            "explode `{}`: {} record(s) into {} row(s){}",
            e.path,
            e.records,
            e.rows,
            if e.empty > 0 {
                format!("; {} had no element", e.empty)
            } else {
                String::new()
            }
        );
    }
    if let Some(p) = &pull {
        print_pull(p);
    }
    print_pruned(pruned.as_ref());
    if let Some(f) = &follow {
        println!("{}", f.line());
    }
    if let (Some(step), Some(state)) = (&seed, sync_state) {
        println!(
            "  sync: {state}; seed {} row(s) this step, {} in all{}",
            step.read,
            step.after.rows,
            if step.after.done {
                ", done"
            } else {
                ", more to read"
            }
        );
    }
    if let Some(c) = &changes {
        println!(
            "changes: {} insert(s), {} update(s), {} delete(s){}",
            c.inserts,
            c.updates,
            c.deletes,
            if c.skipped > 0 {
                format!(", {} skipped", c.skipped)
            } else {
                String::new()
            }
        );
    }
    if let Some(q) = &quality {
        print_quality(q, &quality_path);
    }
    if parse_errors > 0 || rows_rejected > 0 {
        println!(
            "malformed / rejected rows → {} ({} parse, {} shaped-out)",
            reject_path.display(),
            parse_errors,
            rows_rejected
        );
    }
    if spec.output.format == OutputFormat::Iceberg {
        // The sink reports the metadata file it actually wrote (v1 fresh, vN on append).
        if let Some(meta) = summary
            .files
            .iter()
            .find(|p| p.to_string_lossy().ends_with(".metadata.json"))
        {
            println!("iceberg table metadata → {}", meta.display());
        }
        if summary.earlier_attempt {
            println!(
                "an earlier attempt of run `{}` had already committed snapshot {}: this one \
                 committed nothing, and its files were removed",
                run_id.unwrap_or_default(),
                summary.snapshot_id.unwrap_or_default()
            );
        } else if summary.rebases > 0 {
            println!(
                "another writer committed first: rebuilt onto the new head {} time(s), then \
                 committed",
                summary.rebases
            );
        }
    }
    if let Some(m) = &summary.merge {
        print_merge(m);
    }
    if let Some(o) = &summary.overwrite {
        println!(
            "overwrote {} partition(s): {} data file(s) of {} row(s) removed, with {} delete \
             file(s); {} data file(s) elsewhere kept",
            o.partitions,
            o.data_files_removed,
            o.records_removed,
            o.delete_files_removed,
            o.data_files_kept
        );
    }
    if let (Some(report), Some(path)) = (&drift, drift_report) {
        print_drift(report);
        println!("full drift report → {}", path.display());
    }
    Ok(())
}

/// The `--summary-json` document of a shape run. Snapshot ids are strings: they are
/// 64-bit, past what a JSON number holds exactly in most parsers.
#[allow(clippy::too_many_arguments)]
fn shape_json(
    spec: &DatasetSpec,
    primary: &Path,
    [rows_in, rows_out, rejected, parse_errors, row_groups]: [u64; 5],
    summary: &SinkSummary,
    rejects: Option<&Path>,
    drift: Option<(&DriftReport, Option<&Path>)>,
    filter: Option<&FilterReport>,
    changes: Option<&ChangeReport>,
    run_id: Option<&str>,
) -> Value {
    // A catalog commit has a snapshot but no `vN` of its own (the catalog numbers its
    // metadata files), so `version` is null there.
    let table = summary.snapshot_id.map(|_| {
        let metadata = summary
            .files
            .iter()
            .find(|p| p.to_string_lossy().ends_with(".metadata.json"));
        serde_json::json!({
            "version": summary.table_version,
            "snapshot_id": summary.snapshot_id.map(|id| id.to_string()),
            "rebases": summary.rebases,
            "metadata": metadata.map(|p| p.display().to_string()),
            "earlier_attempt": summary.earlier_attempt,
        })
    });
    serde_json::json!({
        "summary_version": SUMMARY_VERSION,
        "command": "shape",
        "ok": true,
        "dataset": spec.dataset,
        "run_id": run_id,
        "output": {
            "format": spec.output.format,
            "path": primary.display().to_string(),
            "compression": spec.output.compression,
            "catalog": spec.output.catalog.as_ref().map(|c| serde_json::json!({
                "uri": c.uri,
                "table": c.table,
                "warehouse": c.warehouse,
            })),
        },
        "rows": {
            "in": rows_in,
            "out": rows_out,
            "rejected": rejected,
            "filtered": filter.map_or(0, |f| f.filtered),
            "parse_errors": parse_errors,
            "skipped": changes.map_or(0, |c| c.skipped),
            "deleted": summary.merge.as_ref().map_or(0, |m| m.rows_deleted),
            "stale": summary.merge.as_ref().map_or(0, |m| m.changes_stale),
        },
        // Present when the spec reads a change feed (`changes:`).
        "changes": changes.map(|c| serde_json::json!({
            "inserts": c.inserts,
            "updates": c.updates,
            "deletes": c.deletes,
            "skipped": c.skipped,
        })),
        // Present when the run had a `where`.
        "where": filter.map(|f| serde_json::json!({
            "expr": f.expr,
            "filtered": f.filtered,
            "type_mismatches": f.type_mismatches,
            "first_mismatch": f.first_mismatch,
        })),
        "row_groups": row_groups,
        "bytes": summary.bytes,
        "rejects": rejects.map(|p| serde_json::json!({
            "path": p.display().to_string(),
            "rows": rejected + parse_errors,
        })),
        "table": table,
        "merge": summary.merge.as_ref().map(merge_json),
        "overwrite": summary.overwrite.as_ref().map(|o| serde_json::json!({
            "partitions": o.partitions,
            "data_files_removed": o.data_files_removed,
            "records_removed": o.records_removed,
            "delete_files_removed": o.delete_files_removed,
            "data_files_kept": o.data_files_kept,
        })),
        // Present whenever drift was checked (any policy but `ignore`), so a clean run
        // reads differently from an unchecked one.
        "drift": drift.map(|(r, report)| serde_json::json!({
            "policy": r.policy,
            "rows_scanned": r.rows_scanned,
            "rows_with_drift": r.rows_with_drift,
            "rows_quarantined": r.rows_quarantined,
            "rows_rescued": r.rows_rescued,
            "new_fields": r.new_fields.keys().collect::<Vec<_>>(),
            "type_mismatches": r.type_mismatches.keys().collect::<Vec<_>>(),
            "truncated": r.truncated,
            "report": report.map(|p| p.display().to_string()),
        })),
    })
}

/// What the `where` did, when it needs saying: a filter that kept nothing, and
/// comparisons between values of different kinds, which are never true.
fn print_filter(f: &FilterReport, rows_in: u64) {
    if rows_in > 0 && f.filtered == rows_in {
        println!(
            "note: `where {}` kept none of the {rows_in} record(s)",
            f.expr
        );
    }
    if f.type_mismatches > 0 {
        println!(
            "note: in {} record(s) `where` compared values of different kinds, which is never \
             true; the first: {}",
            f.type_mismatches,
            f.first_mismatch.as_deref().unwrap_or("?")
        );
    }
}

fn merge_json(m: &MergeSummary) -> Value {
    serde_json::json!({
        "key_columns": m.key_columns,
        "distinct_keys": m.distinct_keys,
        "keys_updated": m.keys_updated,
        "keys_inserted": m.keys_inserted,
        "prior_rows_replaced": m.prior_rows_replaced,
        "duplicates_in_input": m.duplicates_in_input,
        "null_key_rows": m.null_key_rows,
        "data_files_scanned": m.data_files_scanned,
        "data_files_pruned": m.data_files_pruned,
        "delete_files": m.delete_files,
        "position_deletes": m.position_deletes,
        "keys_deleted": m.keys_deleted,
        "rows_deleted": m.rows_deleted,
        "changes_stale": m.changes_stale,
        "order_by": m.order_by,
        "tombstones": {
            "written": m.tombstones_written,
            "retired": m.tombstones_retired,
            "trimmed": m.tombstones_trimmed,
            "live": m.tombstones_live,
        },
        "key_map_spilled_bytes": m.key_map_spilled_bytes,
    })
}

/// Summarize a merge: what the key matched, what it replaced, and what it cost to find.
fn print_merge(m: &MergeSummary) {
    println!(
        "merged on ({}): {} key(s) — {} updated, {} inserted; {} prior row(s) replaced",
        m.key_columns.join(", "),
        m.distinct_keys,
        m.keys_updated,
        m.keys_inserted,
        m.prior_rows_replaced
    );
    if m.keys_deleted > 0 || m.rows_deleted > 0 {
        println!(
            "  {} key(s) deleted; {} live row(s) removed",
            m.keys_deleted, m.rows_deleted
        );
    }
    if m.changes_stale > 0 {
        println!(
            "  {} change(s) were stale (not newer than the row by {}), and the table kept its row",
            m.changes_stale,
            m.order_by.join(", ")
        );
    }
    if !m.order_by.is_empty() {
        println!(
            "  tombstones: {} written, {} retired, {} trimmed past the retention; {} remembered",
            m.tombstones_written, m.tombstones_retired, m.tombstones_trimmed, m.tombstones_live
        );
    }
    if m.key_map_spilled_bytes > 0 {
        println!(
            "  the key map outgrew its memory ({}) and spilled {} byte(s) to disk",
            shapeshift_iceberg::MERGE_MEMORY_ENV,
            m.key_map_spilled_bytes
        );
    }
    if m.duplicates_in_input > 0 {
        println!(
            "  {} earlier occurrence(s) of a repeated key in the input were dropped (the last one wins)",
            m.duplicates_in_input
        );
    }
    if m.null_key_rows > 0 {
        println!(
            "  warning: {} row(s) have a null key — appended, but they match nothing and can \
             never be updated by a later merge",
            m.null_key_rows
        );
    }
    println!(
        "  scanned {} data file(s), pruned {} by key bounds; {} position delete(s) in {} delete file(s)",
        m.data_files_scanned, m.data_files_pruned, m.position_deletes, m.delete_files
    );
}

/// Lines shown for individual drifted paths before the rest is left to the sidecar.
const DRIFT_LINES: usize = 5;

/// Summarize drift on the terminal: what was lost, how often, from when — and the
/// column declaration that would keep it.
fn print_drift(r: &DriftReport) {
    let mut what = Vec::new();
    if !r.new_fields.is_empty() {
        what.push(format!("{} undeclared field(s)", r.new_fields.len()));
    }
    if !r.type_mismatches.is_empty() {
        what.push(format!(
            "{} column(s) no longer coercing",
            r.type_mismatches.len()
        ));
    }
    println!(
        "schema drift (policy: {}): {} in {} of {} rows",
        r.policy,
        what.join(", "),
        r.rows_with_drift,
        r.rows_scanned
    );
    for (path, f) in r.new_fields.iter().take(DRIFT_LINES) {
        println!(
            "  new field `{path}` — {} row(s), first at record {}, suggest type {}{}",
            f.count,
            f.first_record,
            f.suggested_type,
            example_of(&f.examples)
        );
    }
    for (col, m) in r.type_mismatches.iter().take(DRIFT_LINES) {
        println!(
            "  column `{col}` ({}) — {} value(s) written as null, first at record {}, \
             now looks like {}{}",
            m.declared_type,
            m.count,
            m.first_record,
            m.suggested_type,
            example_of(&m.examples)
        );
    }
    let shown = r.new_fields.len().min(DRIFT_LINES) + r.type_mismatches.len().min(DRIFT_LINES);
    let total = r.new_fields.len() + r.type_mismatches.len();
    if total > shown {
        println!("  … and {} more (in the report)", total - shown);
    }
    if r.truncated {
        println!(
            "  (only the first {} distinct paths were tracked)",
            shapeshift_core::MAX_TRACKED_PATHS
        );
    }
    match r.policy {
        DriftPolicy::Rescue => println!(
            "  rescued into the catch-all column on {} row(s)",
            r.rows_rescued
        ),
        DriftPolicy::Quarantine => println!(
            "  {} row(s) quarantined — not written, sidecarred with the rejects",
            r.rows_quarantined
        ),
        // `warn` wrote every row exactly as `ignore` would; say so, so nobody reads a
        // drift report as "rows were dropped".
        _ => println!("  every row was written as-is; nothing was dropped for drift"),
    }
    if !r.new_fields.is_empty() {
        if let Ok(yaml) = serde_yaml::to_string(&r.suggested_columns()) {
            println!("  to keep the new fields, add to the spec's `columns:`");
            for line in yaml.lines().take(DRIFT_LINES * 3) {
                println!("    {line}");
            }
        }
    }
}

fn example_of(examples: &[Value]) -> String {
    match examples.first() {
        Some(v) => format!(", e.g. {v}"),
        None => String::new(),
    }
}

/// `<output>.quality.json`: what each quality rule found, beside the output.
fn write_quality_report(
    path: &Path,
    dataset: &str,
    report: &shapeshift_core::QualityReport,
) -> Result<()> {
    let doc = serde_json::json!({ "dataset": dataset, "quality": report });
    let text = serde_json::to_string_pretty(&doc).context("serializing the quality report")?;
    std::fs::write(path, text).with_context(|| format!("writing {}", path.display()))
}

/// `--summary-json`'s `quality`: the report, and where its file is.
fn quality_json(report: &shapeshift_core::QualityReport, path: &Path) -> Value {
    let mut v = serde_json::to_value(report).unwrap_or(Value::Null);
    v["clean"] = Value::Bool(report.is_clean());
    v["report"] = Value::String(path.display().to_string());
    v
}

/// The quality line, and a line for each rule that a row broke.
fn print_quality(r: &shapeshift_core::QualityReport, path: &Path) {
    println!(
        "quality: {} row(s) checked against {} rule(s): {}{} → {}",
        r.rows_checked,
        r.rules.len(),
        if r.is_clean() {
            "all held".to_string()
        } else {
            format!("{} broke a rule", r.rows_failed)
        },
        if r.rows_quarantined > 0 {
            format!(", {} quarantined", r.rows_quarantined)
        } else {
            String::new()
        },
        path.display()
    );
    for rule in r.rules.iter().filter(|r| r.failed > 0 || r.truncated) {
        let first = rule
            .first_failure
            .as_ref()
            .map(|f| format!("; first at record {}: {}", f.record, f.value))
            .unwrap_or_default();
        let truncated = if rule.truncated {
            format!(
                "; checked the first {} key(s) only",
                shapeshift_core::MAX_UNIQUE_KEYS
            )
        } else {
            String::new()
        };
        println!(
            "  {}: {} of {} failed ({}){first}{truncated}",
            rule.name,
            rule.failed,
            rule.checked,
            serde_json::to_value(rule.policy)
                .ok()
                .and_then(|v| v.as_str().map(str::to_string))
                .unwrap_or_default()
        );
    }
}

/// Write the full drift report beside the output, so a run's shape story outlives its
/// terminal scrollback.
fn write_drift_report(path: &Path, dataset: &str, report: &DriftReport) -> Result<()> {
    let doc = serde_json::json!({
        "dataset": dataset,
        "drift": report,
        "suggested_columns": report.suggested_columns(),
    });
    let text = serde_json::to_string_pretty(&doc).context("serializing the drift report")?;
    std::fs::write(path, text).with_context(|| format!("writing {}", path.display()))
}

/// A parquet `--output` may be a file or a directory; a directory (existing, or a
/// trailing separator) gets `<dataset>.parquet` appended.
/// Append one JSON record to the reject sidecar, creating it lazily on first use.
/// Fails closed — a write error is propagated, never swallowed.
fn write_reject(
    rejects: &mut Option<std::io::BufWriter<std::fs::File>>,
    reject_path: &Path,
    rec: &serde_json::Value,
) -> Result<()> {
    let w = match rejects.as_mut() {
        Some(w) => w,
        None => {
            let f = std::fs::File::create(reject_path)
                .with_context(|| format!("creating {}", reject_path.display()))?;
            *rejects = Some(std::io::BufWriter::new(f));
            rejects.as_mut().unwrap()
        }
    };
    writeln!(w, "{rec}").with_context(|| format!("writing {}", reject_path.display()))?;
    Ok(())
}

/// A point a test may hold a run at, to order it against another (debug builds only; nothing in
/// a release build). With `SHAPESHIFT_TEST_PAUSE=<name>:<dir>`, the run at the point `name` makes
/// `<dir>/<name>.reached`, then waits until `<dir>/<name>.go` is there, and fails if it is not
/// within a minute. For tests only: unsupported, and never set where a run matters.
#[cfg(debug_assertions)]
pub(crate) fn pause_point(name: &str) {
    let Ok(v) = std::env::var("SHAPESHIFT_TEST_PAUSE") else {
        return;
    };
    let Some((at, dir)) = v.split_once(':') else {
        return;
    };
    if at != name {
        return;
    }
    let dir = Path::new(dir);
    let _ = std::fs::write(dir.join(format!("{name}.reached")), b"");
    let until = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while !dir.join(format!("{name}.go")).exists() {
        // Never let go: the run fails, so a test cannot pass without the order it set up.
        assert!(
            std::time::Instant::now() < until,
            "the pause point {name} was not let go within a minute"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

#[cfg(not(debug_assertions))]
pub(crate) fn pause_point(_: &str) {}

/// Heuristic: does `--output` name an object-store URL (`scheme://…`) rather than a
/// local path? Feature-independent, so the default binary can still recognize a URL
/// and give a clear "rebuild with the feature" error instead of trying to create a
/// bogus local file. The `shapeshift-objstore` crate validates the actual scheme.
fn looks_like_url(s: &str) -> bool {
    // `file:/…` is how a catalog writes a local warehouse's locations (the Java catalog's
    // `file:/tmp/wh/ns/t`), and a resync names its rebuild under one.
    s.contains("://") || s.starts_with("file:/")
}

/// Build an object-store Parquet sink for a URL `--output`. Present only when built
/// `--features object_store`; the default binary errors clearly instead of linking
/// the cloud SDKs.
#[cfg(feature = "object_store")]
fn objstore_parquet_sink(
    url: &str,
    schema: shapeshift_core::SchemaRef,
    compression: Compression,
) -> Result<Box<dyn Sink + Send>> {
    let s = shapeshift_objstore::ObjectStoreParquetSink::create(url, schema, compression)
        .map_err(anyhow::Error::from)?;
    Ok(Box::new(s))
}

#[cfg(not(feature = "object_store"))]
fn objstore_parquet_sink(
    url: &str,
    _schema: shapeshift_core::SchemaRef,
    _compression: Compression,
) -> Result<Box<dyn Sink + Send>> {
    bail!(
        "object-store output ({url}) needs a build with `--features object_store` \
         (kept out of the default musl-static binary so it never links the cloud SDKs)"
    )
}

/// Build an object-store Iceberg sink for a URL `--output` (the table location) — a
/// merge when `merge_on` names key columns. Feature-gated like the Parquet variant, so the
/// default binary links no cloud SDKs.
#[cfg(feature = "object_store")]
fn objstore_iceberg_sink(
    url: &str,
    schema: shapeshift_core::SchemaRef,
    compression: Compression,
    append: bool,
    partition_by: &[String],
    merge: MergeOn<'_>,
    run_id: Option<&str>,
) -> Result<Box<dyn Sink + Send>> {
    use shapeshift_objstore::ObjectStoreIcebergSink;
    let (merge_on, order_by, retention_ms) = (merge.keys, merge.order_by, merge.retention_ms);
    let mut s = if merge_on.is_empty() {
        ObjectStoreIcebergSink::create(url, schema, compression, append, partition_by)
    } else {
        ObjectStoreIcebergSink::create_merge(url, schema, compression, partition_by, merge_on)
    }
    .map_err(anyhow::Error::from)?;
    if !order_by.is_empty() {
        s.order_changes_by(order_by, retention_ms)
            .map_err(anyhow::Error::from)?;
    }
    if merge.overwrite {
        s.overwrite_partitions().map_err(anyhow::Error::from)?;
    }
    if let Some(id) = run_id {
        s.set_run_id(id).map_err(anyhow::Error::from)?;
    }
    Ok(Box::new(s))
}

#[cfg(not(feature = "object_store"))]
fn objstore_iceberg_sink(
    url: &str,
    _schema: shapeshift_core::SchemaRef,
    _compression: Compression,
    _append: bool,
    _partition_by: &[String],
    _merge: MergeOn<'_>,
    _run_id: Option<&str>,
) -> Result<Box<dyn Sink + Send>> {
    bail!(
        "object-store Iceberg output ({url}) needs a build with `--features object_store` \
         (kept out of the default musl-static binary so it never links the cloud SDKs)"
    )
}

/// Build a sink committing to a table through a REST catalog (`--catalog`), merging on
/// `merge_on` when it names key columns. Feature-gated like the object-store sinks: the
/// catalog's tables live in object stores (or `file:`).
#[cfg(feature = "object_store")]
fn objstore_catalog_sink(
    catalog: CatalogTarget<'_>,
    schema: shapeshift_core::SchemaRef,
    compression: Compression,
    append: bool,
    partition_by: &[String],
    merge: MergeOn<'_>,
    run_id: Option<&str>,
) -> Result<Box<dyn Sink + Send>> {
    use shapeshift_objstore::ObjectStoreIcebergSink;
    let conn = catalog.connection()?;
    let (conn, table) = (&conn, &catalog.spec.table);
    let (merge_on, order_by, retention_ms) = (merge.keys, merge.order_by, merge.retention_ms);
    let mut s = if merge_on.is_empty() {
        ObjectStoreIcebergSink::create_in_catalog(
            conn,
            table,
            schema,
            compression,
            append,
            partition_by,
        )
    } else {
        ObjectStoreIcebergSink::create_merge_in_catalog(
            conn,
            table,
            schema,
            compression,
            partition_by,
            merge_on,
        )
    }
    .map_err(anyhow::Error::from)?;
    if !order_by.is_empty() {
        s.order_changes_by(order_by, retention_ms)
            .map_err(anyhow::Error::from)?;
    }
    if merge.overwrite {
        s.overwrite_partitions().map_err(anyhow::Error::from)?;
    }
    if let Some(id) = run_id {
        s.set_run_id(id).map_err(anyhow::Error::from)?;
    }
    Ok(Box::new(s))
}

#[cfg(not(feature = "object_store"))]
fn objstore_catalog_sink(
    catalog: CatalogTarget<'_>,
    _schema: shapeshift_core::SchemaRef,
    _compression: Compression,
    _append: bool,
    _partition_by: &[String],
    _merge: MergeOn<'_>,
    _run_id: Option<&str>,
) -> Result<Box<dyn Sink + Send>> {
    // The URI is not repeated: it may carry credentials, which are refused only when used.
    bail!(
        "committing {} through a REST catalog needs a build with `--features object_store`",
        catalog.spec.table
    )
}

/// What a table sink merges on: the key, and how a change feed's changes are ordered
/// (`changes.order_by`; empty for arrival order, or a plain merge).
// Read only where an object store can be written: a build with `object_store`.
#[cfg_attr(not(feature = "object_store"), allow(dead_code))]
#[derive(Clone, Copy)]
struct MergeOn<'a> {
    keys: &'a [String],
    order_by: &'a [String],
    retention_ms: i64,
    /// `output.overwrite: partitions`: replace the partitions the write holds.
    overwrite: bool,
}

/// A REST catalog as this run reaches it: the spec's `output.catalog` (or --catalog), and
/// whether --insecure-catalog lets its credentials go over plain http.
#[derive(Clone, Copy)]
struct CatalogTarget<'a> {
    spec: &'a CatalogSpec,
    // Read only where a catalog can be reached: a build with `object_store`.
    #[cfg_attr(not(feature = "object_store"), allow(dead_code))]
    insecure: bool,
}

#[cfg(feature = "object_store")]
impl CatalogTarget<'_> {
    fn connection(&self) -> Result<shapeshift_objstore::CatalogConnection> {
        catalog_connection(
            &self.spec.uri,
            self.spec.warehouse.as_deref(),
            self.insecure,
        )
    }
}

/// An endpoint as messages and default dataset names show it: no query, no user info.
fn endpoint_name(url: &str) -> String {
    let no_query = url.split(['?', '#']).next().unwrap_or(url);
    match no_query.split_once("://") {
        Some((scheme, rest)) => {
            // User info is in the authority only; a path may hold an `@` (`/users/@me`).
            let (authority, path) = rest.split_once('/').map_or((rest, ""), |(a, p)| (a, p));
            let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
            if path.is_empty() && !rest.contains('/') {
                format!("{scheme}://{host}")
            } else {
                format!("{scheme}://{host}/{path}")
            }
        }
        None => no_query.to_string(),
    }
}

/// An endpoint being read: the source, its records until the run takes them, and the
/// position it started from.
struct Pulled {
    source: Box<dyn shapeshift_core::Source>,
    records: Option<RecordSource>,
    /// Where the run reads from: the table's position, or a replay's.
    start: Option<shapeshift_core::Position>,
    /// The table's recorded position as the run began (`start`, but for a replay), checked
    /// again just before the commit (see [`position_moved`]).
    table_at: Option<shapeshift_core::Position>,
    /// The run resumes from the table's position (an incremental run).
    resumed: bool,
}

/// What a pull did: its kind, where it started, what it commits, and its counts.
type PullReport = (
    &'static str,
    Option<shapeshift_core::Position>,
    Option<shapeshift_core::Position>,
    shapeshift_core::Progress,
);

fn pull_json((kind, start, end, p): &PullReport) -> Value {
    let mut doc = serde_json::json!({
        "kind": kind,
        "from": start.as_ref().map(|s| s.to_json()),
        "position": end.as_ref().map(|e| e.to_json()),
        "new": p.new,
        "replayed": p.replayed,
        "already_read": p.skipped,
        "bounded": p.bounded,
    });
    // A raw copy's holes: the offsets it went past, which the table will never have.
    if !p.holes.is_empty() {
        doc["holes"] = serde_json::json!(p.holes);
    }
    doc
}

fn print_pull((kind, start, end, p): &PullReport) {
    let at = |x: &Option<shapeshift_core::Position>| {
        x.as_ref()
            .map_or("none".to_string(), |x| x.to_json().to_string())
    };
    // A source read whole has no position to show.
    let position = if start.is_none() && end.is_none() {
        String::new()
    } else {
        format!("; position {} → {}", at(start), at(end))
    };
    println!(
        "  source {kind}: {} new, {} re-read, {} already read{position}{}",
        p.new,
        p.replayed,
        p.skipped,
        if p.bounded {
            " (stopped at a bound: the next run goes on from there)"
        } else if start.is_some() && p.new == 0 {
            " (nothing new)"
        } else {
            ""
        }
    );
    for h in &p.holes {
        println!(
            "  hole: partition {}, offsets {}..{}: retention let them go before this table read \
             them",
            h.partition, h.from, h.to
        );
    }
}

/// A sync step's report: its command, the state it leaves the table in, and its seed.
fn sync_json(doc: &mut Value, step: &sync::SeedStep, state: &str) {
    doc["command"] = Value::from("sync");
    if !doc["sync"].is_object() {
        doc["sync"] = serde_json::json!({});
    }
    doc["sync"]["state"] = Value::from(state);
    doc["sync"]["seed"] = serde_json::json!({
        "rows": step.read,
        "rows_total": step.after.rows,
        "remaining": !step.after.done,
        "waiting": step.waiting,
    });
}

/// A sync step's compaction, read from its table ([`compaction_of`]), its warning said on
/// stderr: in a text report as in a JSON one. `None` when the spec syncs nothing.
fn compaction_read(
    spec: &DatasetSpec,
    insecure_catalog: bool,
) -> Option<Result<Compaction, String>> {
    let s = spec.sync.as_ref()?;
    let read = match table_metadata(spec, insecure_catalog) {
        Ok(Some(m)) => compaction_of(&m, s.compact_after()),
        // No table yet: nothing to compact.
        Ok(None) => Ok(Compaction::default()),
        Err(e) => Err(format!("the table was not read back: {e:#}")),
    };
    if let Ok(Compaction {
        warning: Some(w), ..
    }) = &read
    {
        eprintln!("warning: {w}");
    }
    Some(read)
}

/// A sync step's compaction ([`compaction_read`]) in its JSON report: the deletes its table's
/// current snapshot carries, which `shapeshift compact` rewrites away, and whether a compaction
/// is due. Left out, with a warning, when the table cannot be read back or its snapshot does not
/// count its position deletes.
fn compaction_json(doc: &mut Value, read: Option<Result<Compaction, String>>) {
    match read {
        Some(Ok(c)) => {
            doc["sync"]["deletes_since_compaction"] = Value::from(c.deletes);
            doc["sync"]["compaction_due"] = Value::from(c.due);
        }
        Some(Err(w)) => eprintln!("warning: this report has no compaction_due: {w}"),
        None => {}
    }
}

/// What a sync step reports of its table's compaction ([`compaction_of`]).
#[derive(Debug, Default, PartialEq)]
struct Compaction {
    /// The deletes the current snapshot carries: position deletes, and another engine's
    /// equality deletes.
    deletes: u64,
    /// Whether a compaction is due.
    due: bool,
    /// Said on stderr: the snapshot's summary does not count its equality deletes, so the count
    /// may leave some out.
    warning: Option<String>,
}

/// A sync step's capture slot (`sync.slot`): where it stands on the seed's server, read after
/// the step's commit. Left out, with a warning, when it cannot be read: the step's own work is
/// done, and the slot is what a monitor watches, not what the step needs.
#[cfg(feature = "postgres")]
fn slot_json(doc: &mut Value, spec: &DatasetSpec, access: &SourceAccess) {
    let Some(sync) = &spec.sync else {
        return;
    };
    let (Some(slot), Some(pg)) = (&sync.slot, &sync.seed.postgres) else {
        return;
    };
    let read = shapeshift_source_postgres::PostgresSource::new(
        pg,
        shapeshift_source_postgres::PostgresOptions {
            insecure: access.insecure,
            hosts: access.hosts.clone(),
        },
    )
    .and_then(|source| source.slot(&slot.name, shapeshift_source_postgres::STEP_SLOT_TIMEOUT));
    match read {
        Ok(state) => doc["sync"]["slot"] = slot_state_json(&state),
        Err(e) => eprintln!(
            "warning: the replication slot `{}` was not read, so this report has no sync.slot: {e}",
            slot.name
        ),
    }
}

/// A build without Postgres runs no sync step (its seed reads Postgres).
#[cfg(not(feature = "postgres"))]
fn slot_json(_doc: &mut Value, _spec: &DatasetSpec, _access: &SourceAccess) {}

/// A slot as a sync step reports it (SPEC §5c): `found: false` for a server without it.
#[cfg(feature = "postgres")]
fn slot_state_json(s: &shapeshift_source_postgres::SlotState) -> Value {
    let mut v = serde_json::json!({
        "name": s.name,
        "found": s.slot.is_some(),
        "standby": s.standby,
    });
    if let Some(r) = &s.slot {
        v["type"] = Value::from(r.kind.as_str());
        v["active"] = Value::from(r.active);
        v["wal_status"] = serde_json::json!(r.wal_status);
        v["retained_bytes"] = serde_json::json!(r.retained_bytes);
        v["unconfirmed_bytes"] = serde_json::json!(r.unconfirmed_bytes);
        v["safe_wal_size_bytes"] = serde_json::json!(r.safe_wal_size_bytes);
        v["confirmed_lsn"] = serde_json::json!(r.confirmed_lsn);
    }
    v
}

/// A table's compaction as a sync step reports it: the deletes its current snapshot carries, the
/// position deletes its merges wrote and another engine's equality deletes, and whether a
/// compaction is due: once they reach `compact_after`. Every merge and every reader applies both
/// kinds until `shapeshift compact` rewrites them away. `Err` when the snapshot does not count
/// its position deletes.
///
/// A summary that does not count its equality deletes, beside delete files, may hold some that
/// the count leaves out: the step says so on stderr.
fn compaction_of(meta: &Value, compact_after: u64) -> Result<Compaction, String> {
    let d = current_deletes(meta).ok_or_else(|| {
        "the table's current snapshot does not count its position deletes \
         (`total-position-deletes`)"
            .to_string()
    })?;
    let deletes = d.position.saturating_add(d.equality.unwrap_or(0));
    let warning = match (d.equality, d.files) {
        (None, Some(files)) if files > 0 => Some(format!(
            "the table's summary does not count its equality deletes \
             (`total-equality-deletes`), so the deletes a compaction is due at leave out any of \
             its {files} delete files that are another engine's equality deletes"
        )),
        _ => None,
    };
    Ok(Compaction {
        deletes,
        due: deletes >= compact_after,
        warning,
    })
}

/// The deletes an Iceberg table's current snapshot carries, from its summary.
#[derive(Debug, Default, PartialEq)]
struct Deletes {
    /// Its position deletes (`total-position-deletes`).
    position: u64,
    /// Its equality deletes (`total-equality-deletes`; another engine's), or `None` when the
    /// summary does not count them.
    equality: Option<u64>,
    /// Its delete files of both kinds (`total-delete-files`), or `None` when not counted.
    files: Option<u64>,
}

/// The deletes an Iceberg table's current snapshot carries ([`Deletes`]); a compaction removes
/// both kinds. None at all for a table with no snapshot yet, and `None` for a summary that does
/// not count its position deletes.
fn current_deletes(meta: &Value) -> Option<Deletes> {
    let id = match meta["current-snapshot-id"].as_i64() {
        None | Some(-1) => return Some(Deletes::default()),
        Some(id) => id,
    };
    let summary = &meta["snapshots"]
        .as_array()?
        .iter()
        .find(|s| s["snapshot-id"].as_i64() == Some(id))?["summary"];
    let n = |k: &str| {
        let v = &summary[k];
        v.as_str()
            .and_then(|v| v.parse::<u64>().ok())
            .or_else(|| v.as_u64())
    };
    // Iceberg's writers keep the totals together, and shapeshift writes all three on every
    // snapshot. A summary without the equality count is said of, with its delete files, in
    // `compaction_of`.
    Some(Deletes {
        position: n("total-position-deletes")?,
        equality: n("total-equality-deletes"),
        files: n("total-delete-files"),
    })
}

/// A sync step that committed nothing: its seed, and the state the table stays in.
fn idle_sync<'s>(
    spec: &DatasetSpec,
    seed: Option<&'s sync::SeedStep>,
    follow: Option<&shapeshift_core::FollowReport>,
) -> Result<Option<(&'s sync::SeedStep, &'static str)>> {
    let (Some(step), Some(s)) = (seed, &spec.sync) else {
        return Ok(None);
    };
    sync::feed_tombstones_cover(spec, follow)?;
    let within = s.level_within_ms().map_err(anyhow::Error::from)?;
    Ok(Some((
        step,
        sync::state_of(step.after.done, follow, within, 0),
    )))
}

/// Report a run that read nothing new and commits nothing. It also prunes a log the run read
/// (`source.log.retain`): the table is caught up, and its passed segments age out here.
#[allow(clippy::too_many_arguments)]
fn report_nothing_new(
    spec: &DatasetSpec,
    a: &ShapeArgs,
    input: &Path,
    report: &PullReport,
    follow: Option<&shapeshift_core::FollowReport>,
    sync_step: Option<(&sync::SeedStep, &str)>,
    run_id: Option<&str>,
) {
    let primary = PathBuf::from(match &spec.output.catalog {
        Some(c) => &c.table,
        None => &spec.output.path,
    });
    // Nothing new, and still a log's passed segments age out (its usual state, once caught up).
    let pruned = report
        .2
        .as_ref()
        .and_then(|_| prune_log(spec, a.insecure_catalog));
    // The table's compaction, read whichever report the step prints, so its warning is said
    // at every step.
    let compaction = sync_step.and_then(|_| compaction_read(spec, a.insecure_catalog));
    if a.summary_json || a.metrics_file.is_some() {
        let mut doc = shape_json(
            spec,
            &primary,
            [0; 5],
            &SinkSummary::default(),
            None,
            None,
            None,
            None,
            run_id,
        );
        doc["source"] = pull_json(report);
        pruned_json(&mut doc, pruned.as_ref());
        if let Some(f) = follow {
            doc["sync"] = f.to_json();
        }
        if let Some((step, state)) = sync_step {
            sync_json(&mut doc, step, state);
            compaction_json(&mut doc, compaction);
            slot_json(
                &mut doc,
                spec,
                &SourceAccess {
                    insecure: a.insecure_source,
                    hosts: a.source_hosts.clone(),
                },
            );
        }
        report_summary(&doc);
        if a.summary_json {
            println!("{doc}");
            return;
        }
    }
    println!(
        "nothing new from {}: {} is unchanged",
        display_input(input),
        primary.display()
    );
    print_pull(report);
    print_pruned(pruned.as_ref());
    if let Some(f) = follow {
        println!("{}", f.line());
    }
    if let Some((step, state)) = sync_step {
        println!(
            "  sync: {state}; seed {} row(s) so far{}",
            step.after.rows,
            if step.after.done {
                ", done"
            } else {
                ", more to read"
            }
        );
    }
}

/// Where a drained source's feed stands, for the report: `None` for a source that is no feed.
/// The run has committed by now, so a head that cannot be read is said, and only leaves the
/// report without its lag.
fn follow_of(
    source: &dyn shapeshift_core::Source,
    rejected: u64,
) -> Option<shapeshift_core::FollowReport> {
    match shapeshift_core::FollowReport::of(source, rejected) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("warning: the feed's head was not read, so this report has no lag: {e}");
            None
        }
    }
}

/// Whether a source is pulled (an endpoint, a database, a topic, a log) rather than read from
/// a file.
fn is_pulled(s: &SourceSpec) -> bool {
    s.http.is_some()
        || s.mysql.is_some()
        || s.postgres.is_some()
        || s.kafka.is_some()
        || s.log.is_some()
}

/// Whether a pulled source reads on from a position its table records: a topic always, a
/// database by its cursor, an endpoint by its incremental field. Each run of such a source
/// reads only what is new since the last, so the run adds it to the table; replacing the table
/// with it would lose every earlier run's rows, the position having moved past them.
fn keeps_position(s: &SourceSpec) -> bool {
    s.kafka.is_some()
        || s.log.is_some()
        || s.postgres.as_ref().is_some_and(|p| p.incremental())
        || s.mysql.as_ref().is_some_and(|m| m.incremental())
        || s.http.as_ref().is_some_and(|h| h.incremental.is_some())
}

/// What a run allows its pulled source beyond the spec: credentials over plain http or a
/// database without TLS (`--insecure-source`), and the only hosts it may reach
/// (`--source-hosts`; empty: any).
struct SourceAccess {
    insecure: bool,
    // Read by the sources, which a build without them does not have.
    #[cfg_attr(
        not(any(
            feature = "http",
            feature = "mysql",
            feature = "postgres",
            feature = "kafka",
            feature = "log"
        )),
        allow(dead_code)
    )]
    hosts: Vec<String>,
}

/// The pulled source the spec names, if any, opened from the table's recorded position.
fn open_pulled(
    spec: &DatasetSpec,
    bounds: &shapeshift_core::Bounds,
    access: &SourceAccess,
    insecure_catalog: bool,
    replay_from: Option<i64>,
) -> Result<Option<Pulled>> {
    // Only a feed is replayed (a sync step's: a topic or a log).
    if replay_from.is_some() && spec.source.kafka.is_none() && spec.source.log.is_none() {
        bail!("--replay-from reads a feed again: a topic (`source.kafka`) or a log (`source.log`)");
    }
    if access.insecure {
        eprintln!(
            "warning: --insecure-source: the source's credentials may go over the network \
             unencrypted"
        );
    }
    if let Some(h) = &spec.source.http {
        return open_endpoint(spec, h, bounds, access, insecure_catalog).map(Some);
    }
    if let Some(m) = &spec.source.mysql {
        return open_database(spec, m, bounds, access, insecure_catalog).map(Some);
    }
    if let Some(p) = &spec.source.postgres {
        return open_postgres(spec, p, bounds, access, insecure_catalog).map(Some);
    }
    if let Some(k) = &spec.source.kafka {
        return open_kafka(spec, k, bounds, access, insecure_catalog, replay_from).map(Some);
    }
    if let Some(l) = &spec.source.log {
        return open_log(spec, l, bounds, insecure_catalog, replay_from).map(Some);
    }
    Ok(None)
}

/// Where the log at `path` ends (on this machine's disk, or in an object store), and which log it
/// is (`log <id>`). A place with no id is no log.
#[cfg(feature = "log")]
pub(crate) fn log_head(path: &str) -> Result<(u64, String)> {
    let log: std::sync::Arc<dyn shapeshift_source_log::LogStore> = match store_log(path)? {
        Some(store) => store,
        None => std::sync::Arc::new(shapeshift_source_log::Log::at(path)),
    };
    if log.id().map_err(anyhow::Error::from)?.is_none() {
        bail!("there is no log at {path} (`source.log.path`): it holds no log id");
    }
    // Its id and segments read in one pinned view, as the log source reads them: on a disk, in
    // the directory held; in a store, its id read again after the listing. Another log's
    // segments, put at the place meanwhile, are never taken for its head.
    let pinned = log.pin().map_err(anyhow::Error::from)?;
    let Some(id) = pinned.id().map_err(anyhow::Error::from)? else {
        bail!("there is no log at {path} (`source.log.path`): it holds no log id");
    };
    let head = shapeshift_source_log::head_of(&pinned.segments().map_err(anyhow::Error::from)?);
    Ok((head, format!("log {id}")))
}

/// Where a rebuild over a log starts, written beside it (its directory under the table's
/// `resync/`) by its first step before its source opens: the table's prune keeps what it reads
/// from there until that step commits its position (`rebuild_positions`).
pub(crate) const REBUILD_START: &str = "log-start.json";

/// Whether a file beside a rebuild is its first step's start ([`REBUILD_START`]), or that
/// start staged and not yet linked into place (a step stopped as it wrote it): its own staged
/// copy, `log-start.json.<id>.tmp`, or an older build's, `log-start.json.tmp`.
pub(crate) fn is_rebuild_start(name: &std::ffi::OsStr) -> bool {
    name.to_str().is_some_and(|n| {
        n.strip_prefix(REBUILD_START).is_some_and(|rest| {
            rest.is_empty()
                || rest == ".tmp"
                || rest
                    .strip_prefix('.')
                    .and_then(|r| r.strip_suffix(".tmp"))
                    .is_some_and(|id| {
                        !id.is_empty() && id.chars().all(|c| c.is_ascii_alphanumeric())
                    })
        })
    })
}

/// Remove a rebuild's start ([`REBUILD_START`]) and any staged copy of it, saying (not failing)
/// when one cannot be: what is left holds the table's prune no further back than it already is.
pub(crate) fn remove_rebuild_start(dir: &Path) {
    let listed = match std::fs::read_dir(dir) {
        Ok(l) => Some(l),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => {
            eprintln!(
                "warning: {} was not listed, so no staged start there was removed: {e}",
                dir.display()
            );
            None
        }
    };
    let staged = listed
        .into_iter()
        .flatten()
        .filter_map(|e| match e {
            Ok(e) => Some(e.file_name()),
            Err(e) => {
                eprintln!("warning: listing {}: {e}", dir.display());
                None
            }
        })
        .filter(|n| n != REBUILD_START && is_rebuild_start(n))
        .map(|n| dir.join(n));
    for path in std::iter::once(dir.join(REBUILD_START)).chain(staged) {
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => eprintln!("warning: {} was not removed: {e}", path.display()),
        }
    }
}

/// [`remove_rebuild_start`] of a rebuild in an object store, at its URL (a put is whole, so no
/// staged copy is ever there).
#[cfg(feature = "object_store")]
pub(crate) fn remove_rebuild_start_in_store(rebuild: &str) {
    let url = format!("{}/{REBUILD_START}", rebuild.trim_end_matches('/'));
    if let Err(e) = shapeshift_objstore::delete_file(&url) {
        eprintln!("warning: {url} was not removed: {e}");
    }
}

/// A rebuild's first step over a log (no position committed yet): the log's head now, at or
/// before where its source opens, written to [`REBUILD_START`] beside it (synced) before the
/// source opens. A later step (a position committed) removes it, its metadata saying where it is.
/// Only where there is none: one there already (another first step's, running or stopped) is
/// kept, never moved forward. It was written before this step's source opens, at a head read
/// before it was written, and the head only moves on, so it holds what this step reads as well;
/// written over, it would let go of what an earlier first step, still running, reads. One that
/// holds nothing of this log (part-written, or another log's) is mended, moved back
/// ([`start_mended`]). A rebuild in an object store has it written as one conditional put, whole
/// or not at all. Only a rebuild's step (`sync --into`) calls it: a table's own steps neither
/// write nor remove the file. A table that is no rebuild (none of its path's directories a
/// `resync/`; in a store, not directly under one) is refused before anything is read or written,
/// whoever calls it.
#[cfg(feature = "log")]
fn mark_rebuild_start(spec: &DatasetSpec, log_path: &str, insecure_catalog: bool) -> Result<()> {
    if spec.output.catalog.is_some() {
        return Ok(());
    }
    let path = spec.output.path.trim_end_matches('/');
    let rebuild = match looks_like_url(path) {
        true => path.rsplit('/').nth(1) == Some("resync"),
        false => Path::new(path)
            .ancestors()
            .skip(1)
            .any(|d| d.file_name().is_some_and(|n| n == "resync")),
    };
    if !rebuild {
        bail!(
            "{path} is no rebuild (a table under another's `resync/`): only a rebuild's step \
             writes where it starts"
        );
    }
    if looks_like_url(&spec.output.path) {
        return mark_rebuild_start_in_store(spec, log_path, insecure_catalog);
    }
    let dir = Path::new(&spec.output.path);
    let path = dir.join(REBUILD_START);
    if source_position(spec, insecure_catalog, "log")?.is_some() {
        remove_rebuild_start(dir);
        return Ok(());
    }
    let (at, of) = log_head(log_path)?;
    let body = serde_json::json!({ "at": at, "of": of }).to_string();
    // Staged under a name of its own, then linked into place: a link is made only where no
    // file is, and shows the file whole.
    let tmp = dir.join(format!(
        "{REBUILD_START}.{}.tmp",
        uuid::Uuid::new_v4().simple()
    ));
    let written = (|| -> std::io::Result<()> {
        stage_start(&tmp, |f| {
            f.write_all(body.as_bytes())?;
            f.sync_all()
        })?;
        link_start(dir, &tmp, &path, &body, &of)?;
        // The link on disk, where the platform lets a directory be synced (Unix only).
        #[cfg(unix)]
        std::fs::File::open(dir)?.sync_all()?;
        Ok(())
    })();
    written.with_context(|| format!("writing {}", path.display()))
}

/// A first step's start staged at `tmp`, a name of its own made here, by `write` (which writes
/// and syncs it). A copy that cannot be written whole is removed here, so a step that stops as it
/// stages its start leaves nothing beside the rebuild; one written whole is removed by its link
/// ([`link_start`]).
#[cfg(feature = "log")]
fn stage_start(
    tmp: &Path,
    write: impl FnOnce(&mut std::fs::File) -> std::io::Result<()>,
) -> std::io::Result<()> {
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(tmp)?;
    let written = write(&mut f);
    drop(f);
    if written.is_err() {
        let _ = std::fs::remove_file(tmp);
    }
    written
}

/// A first step's start, staged whole at `tmp`, linked into place at `path` beside the rebuild
/// at `dir`: a link is made only where no file is. One there already is kept or mended
/// ([`keep_or_mend_start`]); a staged copy gone before its link stops the step; a disk without
/// links has it created in place, only where no file is. The staged copy is removed either way.
#[cfg(feature = "log")]
fn link_start(dir: &Path, tmp: &Path, path: &Path, body: &str, of: &str) -> std::io::Result<()> {
    let linked = std::fs::hard_link(tmp, path);
    let _ = std::fs::remove_file(tmp);
    match linked {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => keep_or_mend_start(dir, of)?,
        // Its staged copy (or the rebuild) gone as it was linked: a step of this rebuild
        // committed meanwhile, and the step after removed every start. This one stops
        // before its source opens; run again, it reads on from that commit.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(std::io::Error::new(
                e.kind(),
                format!(
                    "{} was removed before it was linked into place (a step of this \
                     rebuild committed meanwhile, or the rebuild was deleted): run the step \
                     again",
                    tmp.display()
                ),
            ))
        }
        // A disk without links: created in place only where no file is. Stopped as it is
        // written, it is left part-written, not removed (another first step may keep it
        // already): the prune holds every record while it cannot read it, and the next first
        // step mends it ([`keep_or_mend_start`]). A directory this step may not write to
        // refuses the create as it refused the link.
        Err(linking) => match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
        {
            Ok(mut f) => {
                eprintln!(
                    "note: {} was not linked into place ({linking}): written in place",
                    path.display()
                );
                f.write_all(body.as_bytes())?;
                f.sync_all()?;
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => keep_or_mend_start(dir, of)?,
            // Both said: the link's failure may be the one to act on (a directory this step
            // may not write to, a full disk), not the create's.
            Err(e) => {
                return Err(std::io::Error::new(
                    e.kind(),
                    format!("linking it into place: {linking}; and creating it in place: {e}"),
                ))
            }
        },
    }
    Ok(())
}

/// The start a first step of a rebuild over the log `of` (`log <id>`) leaves in place of `text`,
/// the one it found there: `None` to keep it, as it holds this log from where it says; or one at
/// the log's first record, for one that holds nothing of it. That is one part-written (a first
/// step stopped as it wrote one in place, on a disk without links, or before it wrote any), or
/// another log's (one made again at the same path): the prune reads neither as this log's.
/// Replaced, it holds every record the log keeps, so it holds what the step that began the one
/// replaced reads, and what any step that kept it reads. A start is moved back this way, never
/// forward.
#[cfg(feature = "log")]
fn start_mended(text: &[u8], of: &str) -> Option<String> {
    let holds = rebuild_start_of(text, REBUILD_START).is_ok_and(|v| v["of"].as_str() == Some(of));
    (!holds).then(|| serde_json::json!({ "at": 0, "of": of }).to_string())
}

/// Why a first step stops whose start, there as it began to write its own, is gone as it is
/// read: on a disk ([`keep_or_mend_start`]) as in a store.
#[cfg(feature = "log")]
fn start_gone(path: &str) -> String {
    format!(
        "{path} was removed as it was read (a step of this rebuild committed meanwhile, or the \
         rebuild was deleted): run the step again"
    )
}

/// [`start_mended`] of the start already beside a rebuild on a disk (`dir`): replaced, whole
/// (staged, then renamed over it), where it holds nothing of the log `of` (one past what is
/// read, [`START_READ_MAX`], included). Anything there that is no plain file is left as it is:
/// the prune says so. The rename may replace a start other than the one read, as the store's put
/// may ([`mark_rebuild_start_in_store`]): another first step's mend, the same bytes; or one
/// linked since the one read was removed (a step of this rebuild committed), or put back where
/// none is. Either way it only moves a start back, to the log's first record; and once a commit
/// is there, the prune reads the rebuild's commit, not its start, and the rebuild's next step
/// removes the start. On a disk without links, a first step may still be writing its start in
/// place as another mends it: that write goes on into a file no longer at the path, and the
/// mended start, at the log's first record, holds whatever the one it replaced would have.
#[cfg(feature = "log")]
fn keep_or_mend_start(dir: &Path, of: &str) -> std::io::Result<()> {
    let path = dir.join(REBUILD_START);
    let text = match std::fs::symlink_metadata(&path) {
        // One past what is read holds nothing that is: no first step writes a start that large.
        Ok(m) if m.is_file() => read_start_within(&path)?.unwrap_or_default(),
        Ok(_) => return Ok(()),
        // Removed since it was found: a step of this rebuild committed meanwhile, or the
        // rebuild was deleted. The step stops before its source opens, as one whose staged copy
        // is gone before its link does ([`link_start`]): gone with its rebuild, a start is not
        // to be written again for a rebuild made anew, which would then hold none.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(std::io::Error::new(
                e.kind(),
                start_gone(&path.display().to_string()),
            ))
        }
        Err(e) => return Err(e),
    };
    let Some(body) = start_mended(&text, of) else {
        return Ok(());
    };
    let tmp = dir.join(format!(
        "{REBUILD_START}.{}.tmp",
        uuid::Uuid::new_v4().simple()
    ));
    let mended = (|| -> std::io::Result<()> {
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)?;
        f.write_all(body.as_bytes())?;
        f.sync_all()?;
        drop(f);
        // Over the one found, whole: a rename replaces it where a link cannot.
        std::fs::rename(&tmp, &path)
    })();
    if mended.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    mended
}

/// [`mark_rebuild_start`] of a rebuild in an object store: one conditional put, whole or not at
/// all, made only where no start is. One there is kept, or, holding nothing of this log
/// (another log's, not a start at all, or past what is read), put over at the log's first record
/// ([`start_mended`]). That put is whole but not conditional, so it may land over a start other
/// than the one read: another first step's mend, the same bytes; or one written since the one
/// read was removed (a step of this rebuild committed, and a first step begun before that
/// commit wrote its own), or put back where none is. Either way it only moves a start back, to
/// the log's first record; and once a commit is there, the prune reads the rebuild's commit, not
/// its start, and the rebuild's next step removes the start. A put conditional on what was read
/// is not portable: a `file://` rebuild takes this path, and its client refuses one
/// (`PutMode::Update`).
#[cfg(all(feature = "log", feature = "object_store"))]
fn mark_rebuild_start_in_store(
    spec: &DatasetSpec,
    log_path: &str,
    insecure_catalog: bool,
) -> Result<()> {
    let rebuild = spec.output.path.trim_end_matches('/');
    if source_position(spec, insecure_catalog, "log")?.is_some() {
        remove_rebuild_start_in_store(rebuild);
        return Ok(());
    }
    let (at, of) = log_head(log_path)?;
    let url = format!("{rebuild}/{REBUILD_START}");
    let body = serde_json::json!({ "at": at, "of": of }).to_string();
    if shapeshift_objstore::create_file(&url, body.as_bytes())? {
        return Ok(());
    }
    // Read as the prune reads it (at most 64 KiB). One past that holds nothing that is read (no
    // first step writes a start that large), and is mended. One that cannot be read stops this
    // step before its source opens, as it stops the prune.
    let found = match shapeshift_objstore::read_file_within(&url, START_READ_MAX)
        .with_context(|| format!("reading {url}"))?
    {
        shapeshift_objstore::Within::Bytes(text) => text,
        shapeshift_objstore::Within::Past(_) => Vec::new(),
        // Removed since: stopped as on a disk ([`keep_or_mend_start`]).
        shapeshift_objstore::Within::Missing => bail!(start_gone(&url)),
    };
    match start_mended(&found, &of) {
        None => Ok(()),
        // Its error names the file.
        Some(mended) => Ok(shapeshift_objstore::put_file(&url, mended.as_bytes())?),
    }
}

/// Built without the store client, a table at a URL is refused where it is read or written:
/// there is no rebuild in a store to mark.
#[cfg(all(feature = "log", not(feature = "object_store")))]
fn mark_rebuild_start_in_store(_: &DatasetSpec, _: &str, _: bool) -> Result<()> {
    Ok(())
}

/// A rebuild's start as its first step wrote it ([`REBUILD_START`]), if it did: a plain file of
/// its own, never a link.
#[cfg(feature = "log")]
fn rebuild_start(dir: &Path) -> Result<Option<Value>> {
    let path = dir.join(REBUILD_START);
    match std::fs::symlink_metadata(&path) {
        Ok(m) if m.is_file() => {}
        Ok(_) => bail!("{} is not a plain file", path.display()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
    }
    let text = read_start_text(&path).with_context(|| format!("reading {}", path.display()))?;
    rebuild_start_of(&text, &path.display().to_string()).map(Some)
}

/// The most of a rebuild's start read, on a disk as in a store (`read_file`'s `max`): a start
/// is a few dozen bytes, and one past this is refused, not read whole.
#[cfg(feature = "log")]
const START_READ_MAX: u64 = 1 << 16;

/// A rebuild's start on a disk, read as in a store: [`START_READ_MAX`] bytes at most, `None` for
/// a file past them (not read whole), so the first step and the prune take the same file the same
/// way there.
#[cfg(feature = "log")]
fn read_start_within(path: &Path) -> std::io::Result<Option<Vec<u8>>> {
    use std::io::Read;
    let mut text = Vec::new();
    std::fs::File::open(path)?
        .take(START_READ_MAX + 1)
        .read_to_end(&mut text)?;
    Ok((text.len() as u64 <= START_READ_MAX).then_some(text))
}

/// [`read_start_within`] as the prune reads it: a file past the bound is refused, and the prune
/// holds the log back until the rebuild's next first step mends it.
#[cfg(feature = "log")]
fn read_start_text(path: &Path) -> std::io::Result<Vec<u8>> {
    read_start_within(path)?.ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "{} is past the {START_READ_MAX} bytes read here: no first step writes a start \
                 that large, and the rebuild's next one mends it",
                path.display()
            ),
        )
    })
}

/// Where the rebuild at `dir`, no commit of it seen, is held for: at its start (`start` reads
/// it, as its first step wrote it); or, with no start there, at the position of its commit, read
/// again. A step removes the start only once a commit names its position, so with neither seen,
/// a commit landed (and the next step began) between the two reads.
#[cfg(feature = "log")]
fn start_or_commit(
    dir: &Path,
    start: impl FnOnce(&Path) -> Result<Option<Value>>,
) -> Result<Option<Value>> {
    if let Some(at) = start(dir)? {
        return Ok(Some(at));
    }
    match shapeshift_iceberg::table_metadata_local(dir)? {
        Some(m) => Ok(shapeshift_iceberg::table_source_position(&m, "log")?),
        None => Ok(None),
    }
}

/// A rebuild's start as written ([`REBUILD_START`], at `at`): a position, `at` and `of`.
#[cfg(feature = "log")]
fn rebuild_start_of(text: &[u8], at: &str) -> Result<Value> {
    let v: Value = serde_json::from_slice(text).with_context(|| format!("reading {at}"))?;
    if v["at"].as_u64().is_none() || v["of"].as_str().is_none() {
        bail!("{at} says no position (`at`, `of`): {v}");
    }
    Ok(v)
}

/// The log `source.log.path` names in an object store (`s3://`, `gs://`, `az://`, `file://`),
/// or `None` for a directory on this machine.
#[cfg(feature = "log")]
fn store_log(path: &str) -> Result<Option<std::sync::Arc<dyn shapeshift_source_log::LogStore>>> {
    #[cfg(feature = "object_store")]
    if shapeshift_objstore::is_object_url(path) {
        let log = shapeshift_objstore::log::StoreLog::open(path)?;
        return Ok(Some(std::sync::Arc::new(log)));
    }
    if looks_like_url(path) {
        bail!("a log in an object store ({path}) needs a build with `--features object_store`");
    }
    Ok(None)
}

/// Open the log at the sequence number the table records.
#[cfg(feature = "log")]
fn open_log(
    spec: &DatasetSpec,
    log: &shapeshift_core::LogSourceSpec,
    bounds: &shapeshift_core::Bounds,
    insecure_catalog: bool,
    replay_from: Option<i64>,
) -> Result<Pulled> {
    let source = match store_log(&log.path)? {
        Some(store) => {
            log.validate().map_err(anyhow::Error::from)?;
            shapeshift_source_log::LogSource::on(store).map(|s| s.from_head(log.from_head))
        }
        None => shapeshift_source_log::LogSource::new(log),
    }
    .map_err(anyhow::Error::from)?;
    open_replayed(
        spec,
        Box::new(source),
        bounds,
        insecure_catalog,
        replay_from,
    )
}

#[cfg(not(feature = "log"))]
fn open_log(
    _spec: &DatasetSpec,
    log: &shapeshift_core::LogSourceSpec,
    _bounds: &shapeshift_core::Bounds,
    _insecure_catalog: bool,
    _replay_from: Option<i64>,
) -> Result<Pulled> {
    bail!(
        "reading a log ({}) needs a build with `--features log`",
        log.path
    )
}

/// What a log's prune did after a run: the segments and bytes it deleted, and the rebuild beside
/// the table it held back for (its directory, and the record it reads next), if one did.
#[derive(Debug, Default)]
struct Pruned {
    segments: u64,
    bytes: u64,
    held: Option<Held>,
}

/// Why a log's prune kept records the table has passed.
#[derive(Debug)]
#[cfg_attr(not(feature = "log"), allow(dead_code))]
enum Held {
    /// The rebuild there reads next from this record.
    By(RebuildAt, u64),
    /// A rebuild beside the table could not be read: nothing was pruned.
    Unknown(String),
}

/// Where a rebuild is: a directory on a disk, or a URL in an object store (a `PathBuf` would
/// fold its `//` once joined or split).
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(not(all(feature = "log", feature = "object_store")), allow(dead_code))]
enum RebuildAt {
    Dir(PathBuf),
    Url(String),
}

impl std::fmt::Display for RebuildAt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RebuildAt::Dir(dir) => write!(f, "{}", dir.display()),
            RebuildAt::Url(url) => f.write_str(url),
        }
    }
}

/// What a log's prune deleted, in the summary (`source.pruned`), and the rebuild it held back
/// for (`source.pruned.held`: `rebuild`, its directory, and `at`, the record it reads next; or
/// `error`, why a rebuild could not be read, when nothing was pruned).
fn pruned_json(doc: &mut Value, pruned: Option<&Pruned>) {
    if let Some(p) = pruned {
        doc["source"]["pruned"] = serde_json::json!({ "segments": p.segments, "bytes": p.bytes });
        match &p.held {
            Some(Held::By(dir, at)) => {
                doc["source"]["pruned"]["held"] =
                    serde_json::json!({ "rebuild": dir.to_string(), "at": at });
            }
            Some(Held::Unknown(why)) => {
                doc["source"]["pruned"]["held"] = serde_json::json!({ "error": why });
            }
            None => {}
        }
    }
}

/// What a log's prune deleted, in the text summary (when it deleted any).
fn print_pruned(pruned: Option<&Pruned>) {
    if let Some(p) = pruned.filter(|p| p.segments > 0) {
        println!(
            "  log: pruned {} segment(s), {} the table has passed",
            p.segments,
            shapeshift_core::human_bytes(p.bytes)
        );
    }
}

/// Prune the log a run read (`source.log.retain`): the segments the table's committed position
/// has passed and that are older than `retain`. The position is read from the table as it is
/// committed, not taken from this run (a run whose commit was an earlier attempt's committed
/// nothing of its own), and only when it is a position in the log now at the path (one made
/// again there meanwhile numbers other records). What was deleted, counted even when a later
/// deletion failed, or `None` (no log, no `retain`, no position of this log). A prune that
/// fails is said, and the run, committed already, still succeeds: the next one prunes.
#[cfg(feature = "log")]
fn prune_log(spec: &DatasetSpec, insecure_catalog: bool) -> Option<Pruned> {
    let log = spec.source.log.as_ref()?;
    let retain = match log.retain_ms() {
        Ok(r) => r?,
        Err(e) => {
            eprintln!("warning: the log was not pruned: `source.log.retain`: {e}");
            return None;
        }
    };
    let warn = |why: String| {
        eprintln!("warning: the log was not pruned: {why}");
        None
    };
    // A table that records no position in the log prunes nothing: said before the rebuilds
    // beside it are looked at, so one that cannot be read says nothing then. Its value is not
    // kept: the position is read again after the rebuilds are (below), which an adoption between
    // the two reads needs.
    match source_position(spec, insecure_catalog, "log") {
        Ok(Some(_)) => {}
        Ok(None) => return None,
        Err(e) => return warn(format!("the table's position could not be read: {e:#}")),
    }
    let store: std::sync::Arc<dyn shapeshift_source_log::LogStore> = match store_log(&log.path) {
        Ok(Some(store)) => store,
        Ok(None) => std::sync::Arc::new(shapeshift_source_log::Log::at(&log.path)),
        Err(e) => return warn(format!("{e:#}")),
    };
    // The log's head, and the time a segment's age is told at, both taken before the rebuilds
    // are read. A rebuild begun after that read is not among them, and the table's position,
    // read after, may be past what it reads next. But its source opened after the read, at the
    // log's head then or further, so all it reads is past this head: the prune deletes nothing
    // past it, whatever the segments' times say. Those are the times the store reports, not when
    // a segment was sealed: to the second on S3, where one sealed after this time can read as
    // before it, and by a clock that may be behind this one. A segment whose time reads at this
    // time or after is young, `retain` 0 too; the head, not the times, keeps what a rebuild
    // reads.
    let head = match store.pin().and_then(|p| {
        let id = p.id()?;
        Ok((id, shapeshift_source_log::head_of(&p.segments()?)))
    }) {
        Ok(h) => h,
        Err(e) => return warn(format!("its head could not be read: {e}")),
    };
    let aged_at = shapeshift_source_log::now_ms();
    // What a rebuild beside the table (under its `resync/`) has yet to read is kept: adopted,
    // its position becomes the table's (SPEC §5c). Read before the table's own position, so an
    // adoption that lands between the two reads leaves this prune below the rebuild's position
    // either way: the rebuild's still read here, or the table's read at it.
    let rebuilds = match rebuild_positions(spec, insecure_catalog) {
        Ok(r) => r,
        // What it would hold back for cannot be told: nothing is pruned, and the report says
        // why (`source.pruned.held.error`), as the log keeps every record until it can be.
        Err(e) => {
            let why = format!("a rebuild beside the table could not be read: {e:#}");
            eprintln!("warning: the log was not pruned: {why}");
            return Some(Pruned {
                held: Some(Held::Unknown(why)),
                ..Pruned::default()
            });
        }
    };
    pause_point("prune-rebuilds-read");
    let recorded = match source_position(spec, insecure_catalog, "log") {
        Ok(Some(v)) => v,
        Ok(None) => return None,
        Err(e) => return warn(format!("the table's position could not be read: {e:#}")),
    };
    let Some(at) = recorded["at"].as_u64() else {
        return warn(format!(
            "the table's log position has no record number: {recorded}"
        ));
    };
    let of = recorded["of"].as_str().unwrap_or_default();
    let id = match store.id() {
        Ok(Some(id)) if of == format!("log {id}") => id,
        Ok(_) => {
            return warn(format!(
                "the table's position is in `{of}`, and the log at {} is another",
                log.path
            ))
        }
        Err(e) => return warn(e.to_string()),
    };
    // The head was read in another log (one there before this one was made again at the path):
    // it bounds nothing here. The next step prunes.
    if head.0.as_ref() != Some(&id) {
        return warn(format!(
            "the log at {} was made again while it was read: the next step prunes it",
            log.path
        ));
    }
    let (upto, held) = prune_upto(at, &format!("log {id}"), &rebuilds);
    let upto = upto.min(head.1);
    if let Some((r, dir)) = held {
        eprintln!(
            "note: the log is pruned only up to record {r}, which the rebuild at {} reads next: \
             delete a rebuild that will not be adopted",
            dir
        );
    }
    let held = held.map(|(r, dir)| Held::By(dir.clone(), r));
    pause_point("prune-bounded");
    // What was deleted is reported even when a later deletion failed. The log's id is checked
    // again before each deletion.
    let (p, failed) = shapeshift_source_log::prune(store.as_ref(), &id, upto, retain, aged_at);
    if let Err(e) = failed {
        match p.segments {
            0 => eprintln!("warning: the log was not pruned: {e}"),
            n => eprintln!("warning: the log was pruned only in part ({n} segment(s)): {e}"),
        }
    }
    Some(Pruned {
        segments: p.segments,
        bytes: p.bytes,
        held,
    })
}

#[cfg(not(feature = "log"))]
fn prune_log(_spec: &DatasetSpec, _insecure_catalog: bool) -> Option<Pruned> {
    None
}

/// How far a log's prune may go: below the table's position `at`, read after the rebuilds'
/// positions (`rebuilds`, of the log `of`), and below the lowest of those behind it, with the
/// rebuild that holds it there. An adoption makes its rebuild's position the table's: landing
/// before both reads, the table's is the rebuild's already; between them, the rebuild's was read;
/// after both, the rebuild's bounds it. So the prune never passes the position adopted.
#[cfg(feature = "log")]
fn prune_upto<'a>(
    at: u64,
    of: &str,
    rebuilds: &'a [(RebuildAt, Value)],
) -> (u64, Option<(u64, &'a RebuildAt)>) {
    let held = rebuilds
        .iter()
        .filter(|(_, p)| p["of"].as_str() == Some(of))
        .filter_map(|(dir, p)| p["at"].as_u64().map(|r| (r, dir)))
        .min_by_key(|(r, _)| *r)
        .filter(|(r, _)| *r < at);
    (held.map_or(at, |(r, _)| r), held)
}

/// The log positions the rebuilds beside a table record (each directory under its `resync/`, at
/// any depth, with a table in it: `sync --into` takes any directory under it), and their
/// directories. For a table in an object store, or in a catalog (under the location it gives
/// the table), see [`rebuild_positions_in_store`]. A
/// rebuild whose first step has not committed is held for at where it starts, as that step wrote
/// it before its source opened ([`REBUILD_START`]); an adopted one holds nothing, its clean-up
/// finished or not. A link is not followed
/// (a rebuild is never one). A rebuild is looked into too, past its own `data/` and `metadata/`:
/// one put inside another by hand (`--into` refuses to make one there) is kept for as well.
#[cfg(feature = "log")]
fn rebuild_positions(
    spec: &DatasetSpec,
    insecure_catalog: bool,
) -> Result<Vec<(RebuildAt, Value)>> {
    if let Some(cat) = &spec.output.catalog {
        #[cfg(feature = "object_store")]
        {
            let conn = CatalogTarget {
                spec: cat,
                insecure: insecure_catalog,
            }
            .connection()?;
            let read =
                shapeshift_objstore::rebuilds_in_catalog(&conn, &cat.table, REBUILD_START, 10_000)?;
            return rebuild_positions_read(read);
        }
        // A build without the stores reaches no catalog, nor a rebuild of a table in one.
        #[cfg(not(feature = "object_store"))]
        {
            let _ = (cat, insecure_catalog);
            return Ok(Vec::new());
        }
    }
    if looks_like_url(&spec.output.path) {
        #[cfg(feature = "object_store")]
        return rebuild_positions_in_store(spec.output.path.trim_end_matches('/'));
        // A build without the stores never wrote to the table, nor to a rebuild of it.
        #[cfg(not(feature = "object_store"))]
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    // Each directory to list, and whether it is a rebuild (whose `data/` and `metadata/` are its
    // own table's, and hold none).
    let mut pending = vec![(Path::new(&spec.output.path).join("resync"), false)];
    // A bound on what one prune walks: past it, the prune stops and says so, as for a rebuild
    // that cannot be read. Counted as each directory is found, before anything is read of it, so
    // one directory with very many under it stops the walk as soon as the bound is passed.
    let mut walked = 0usize;
    while let Some((dir, rebuild)) = pending.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(e) => e,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => bail!("listing {}: {e}", dir.display()),
        };
        for e in entries {
            let e = e.map_err(|e| anyhow!("listing {}: {e}", dir.display()))?;
            let kind = e
                .file_type()
                .map_err(|x| anyhow!("reading {}: {x}", e.path().display()))?;
            if !kind.is_dir()
                || rebuild && matches!(e.file_name().to_str(), Some("data" | "metadata"))
            {
                continue;
            }
            walked += 1;
            if walked > 10_000 {
                bail!(
                    "{} holds more than 10,000 directories: move what is not a rebuild out of it",
                    Path::new(&spec.output.path).join("resync").display()
                );
            }
            let sub = e.path();
            let has_metadata = sub.join("metadata").is_dir();
            if has_metadata {
                // Adopted already: its position is (or was) the table's, and it holds nothing.
                // Its clean-up may have stopped short, leaving metadata that no longer reads; a
                // run of `sync adopt` again finishes it.
                if shapeshift_iceberg::adoption_landed(&spec.output.path, &sub)
                    .with_context(|| format!("the rebuild at {}", sub.display()))?
                {
                    pending.push((sub, true));
                    continue;
                }
            } else if std::fs::symlink_metadata(sub.join(shapeshift_iceberg::ADOPTED_RECORD))
                .is_ok()
            {
                // Adopted, its clean-up finished (its metadata gone, its record left): a start
                // its first step wrote that `sync adopt` did not get to remove holds nothing.
                pending.push((sub, true));
                continue;
            }
            // Named in what fails, so that the warning (and `held.error`) says which to look at.
            let table = if has_metadata {
                shapeshift_iceberg::table_metadata_local(&sub)
                    .map_err(anyhow::Error::from)
                    .with_context(|| format!("the rebuild at {}", sub.display()))?
            } else {
                None
            };
            let position = match &table {
                Some(m) => {
                    shapeshift_iceberg::table_source_position(m, "log").map_err(anyhow::Error::from)
                }
                // No commit yet (no metadata, or the first one under way): where its first step
                // starts, as it wrote before its source opened; or its commit, read again.
                None => start_or_commit(&sub, rebuild_start),
            }
            .with_context(|| format!("the rebuild at {}", sub.display()))?;
            let rebuild = has_metadata || position.is_some();
            if let Some(p) = position {
                out.push((RebuildAt::Dir(sub.clone()), p));
            }
            pending.push((sub, rebuild));
        }
    }
    Ok(out)
}

/// [`rebuild_positions`] of a table in an object store (`table`, its URL): each rebuild under
/// its `resync/`, one name deep (the only place `sync --into` makes one in a store, and the only
/// one `sync adopt` takes), all read through one client
/// ([`shapeshift_objstore::rebuilds_in_store`]). As on a disk: an adopted one holds nothing, its
/// clean-up finished or not, and one whose first step has not committed (made with no snapshot,
/// as a catalog's table's rebuild is, or not made yet) is held for at where it starts.
#[cfg(all(feature = "log", feature = "object_store"))]
fn rebuild_positions_in_store(table: &str) -> Result<Vec<(RebuildAt, Value)>> {
    rebuild_positions_read(shapeshift_objstore::rebuilds_in_store(
        table,
        REBUILD_START,
        10_000,
    )?)
}

/// The positions of the rebuilds read in a store ([`rebuild_positions_in_store`]), or under a
/// catalog's table's location.
#[cfg(all(feature = "log", feature = "object_store"))]
fn rebuild_positions_read(
    read: Vec<(String, shapeshift_objstore::RebuildInStore)>,
) -> Result<Vec<(RebuildAt, Value)>> {
    use shapeshift_objstore::RebuildInStore;
    let mut out = Vec::new();
    for (rebuild, read) in read {
        let position = match read {
            RebuildInStore::Adopted | RebuildInStore::NotCommitted(None) => None,
            RebuildInStore::Table(m) => shapeshift_iceberg::table_source_position(&m, "log")
                .with_context(|| format!("the rebuild at {rebuild}"))?,
            // No commit yet: where its first step starts, as it wrote before its source opened.
            RebuildInStore::NotCommitted(Some(text)) => Some(rebuild_start_of(
                &text,
                &format!("{rebuild}/{REBUILD_START}"),
            )?),
        };
        if let Some(p) = position {
            out.push((RebuildAt::Url(rebuild), p));
        }
    }
    Ok(out)
}

/// Open the topic at the offsets the table records.
#[cfg(feature = "kafka")]
fn open_kafka(
    spec: &DatasetSpec,
    kafka: &shapeshift_core::KafkaSourceSpec,
    bounds: &shapeshift_core::Bounds,
    access: &SourceAccess,
    insecure_catalog: bool,
    replay_from: Option<i64>,
) -> Result<Pulled> {
    // Every broker the run connects to must be a host it may reach: the bootstrap list, and
    // each broker and coordinator the cluster names for itself.
    let source = shapeshift_source_kafka::KafkaSource::with_options(
        kafka,
        shapeshift_source_kafka::KafkaOptions {
            hosts: access.hosts.clone(),
            insecure: access.insecure,
            ordered_by_offset: spec.orders_by_kafka_offset(),
        },
    )
    .map_err(anyhow::Error::from)?;
    open_replayed(
        spec,
        Box::new(source),
        bounds,
        insecure_catalog,
        replay_from,
    )
}

#[cfg(not(feature = "kafka"))]
fn open_kafka(
    _spec: &DatasetSpec,
    kafka: &shapeshift_core::KafkaSourceSpec,
    _bounds: &shapeshift_core::Bounds,
    _access: &SourceAccess,
    _insecure_catalog: bool,
    _replay_from: Option<i64>,
) -> Result<Pulled> {
    bail!(
        "draining a Kafka topic ({}) needs a build with `--features kafka` (kept out of the \
         default binary so it links no Kafka client)",
        kafka.topic
    )
}

/// Read the table's position for `source`, and open it from there.
#[cfg(any(
    feature = "http",
    feature = "mysql",
    feature = "postgres",
    feature = "kafka",
    feature = "log"
))]
fn open_from_position(
    spec: &DatasetSpec,
    source: Box<dyn shapeshift_core::Source>,
    incremental: bool,
    bounds: &shapeshift_core::Bounds,
    insecure_catalog: bool,
) -> Result<Pulled> {
    let recorded = match incremental {
        true => source_position(spec, insecure_catalog, source.kind())?,
        false => None,
    };
    // A position is a position in one source: another one's would skip or repeat rows.
    let start =
        shapeshift_core::resume_from(recorded, source.as_ref()).map_err(anyhow::Error::from)?;
    open_at(
        spec,
        source,
        incremental,
        bounds,
        insecure_catalog,
        start.clone(),
        start,
        None,
    )
}

/// A feed opened at the table's position, or, with `replay_from`, at the position that
/// snapshot of the table recorded: of the same source, on the table's history, and at or
/// before where the table is ([`sync::replay_not_past`]).
#[cfg(any(feature = "kafka", feature = "log"))]
fn open_replayed(
    spec: &DatasetSpec,
    source: Box<dyn shapeshift_core::Source>,
    bounds: &shapeshift_core::Bounds,
    insecure_catalog: bool,
    replay_from: Option<i64>,
) -> Result<Pulled> {
    let Some(snapshot) = replay_from else {
        return open_from_position(spec, source, true, bounds, insecure_catalog);
    };
    let kind = source.kind();
    let table_at = shapeshift_core::resume_from(
        source_position(spec, insecure_catalog, kind)?,
        source.as_ref(),
    )
    .map_err(anyhow::Error::from)?;
    let Some(meta) = table_metadata(spec, insecure_catalog)? else {
        bail!(
            "--replay-from {snapshot}: there is no table at {}",
            spec.output.path
        );
    };
    let then = shapeshift_iceberg::snapshot_source_position(&meta, snapshot, kind)
        .map_err(anyhow::Error::from)
        .with_context(|| format!("--replay-from {snapshot}"))?;
    let then = shapeshift_core::resume_from(then, source.as_ref())
        .map_err(anyhow::Error::from)
        .with_context(|| format!("--replay-from {snapshot}"))?;
    sync::replay_not_past(snapshot, then.as_ref(), table_at.as_ref())?;
    eprintln!(
        "note: the feed is read again from snapshot {snapshot}'s position ({}): changes the \
         table has applied pass as stale",
        then.as_ref().map_or(Value::Null, |p| p.to_json())
    );
    open_at(
        spec,
        source,
        true,
        bounds,
        insecure_catalog,
        then,
        table_at,
        Some(snapshot),
    )
}

/// `source` opened at `start`, the table standing at `table_at` (the same, but for a replay
/// from snapshot `replay`).
#[allow(clippy::too_many_arguments)]
#[cfg(any(
    feature = "http",
    feature = "mysql",
    feature = "postgres",
    feature = "kafka",
    feature = "log"
))]
fn open_at(
    spec: &DatasetSpec,
    mut source: Box<dyn shapeshift_core::Source>,
    incremental: bool,
    bounds: &shapeshift_core::Bounds,
    insecure_catalog: bool,
    start: Option<shapeshift_core::Position>,
    table_at: Option<shapeshift_core::Position>,
    replay: Option<i64>,
) -> Result<Pulled> {
    let records = match source.open(start.clone(), bounds.clone()) {
        Ok(r) => r,
        Err(e) if incremental => {
            let e = anyhow::Error::from(e);
            let lost = matches!(
                e.downcast_ref::<ShapeError>(),
                Some(ShapeError::PositionLost(_))
            );
            let e = lost_or_moved(e, spec, insecure_catalog, source.kind(), table_at.as_ref());
            return Err(match replay {
                // A replay's start that is gone is no hole in the table: a later one may hold.
                Some(n) if lost => e.context(format!(
                    "--replay-from {n}: the feed no longer holds what snapshot {n}'s position \
                     reads next. Replay from a later snapshot"
                )),
                _ => e,
            });
        }
        Err(e) => return Err(e.into()),
    };
    // The engine's error rides inside the reader's: [`read_failed`] takes it out again, so a
    // run that ends on it reports its kind.
    let records: RecordSource =
        Box::new(records.map(|r| r.map_err(|e| JsonError::Io(std::io::Error::other(e)))));
    Ok(Pulled {
        source,
        records: Some(records),
        start,
        table_at,
        resumed: incremental,
    })
}

/// A feed's lost position (records gone between the run's start and the feed's end), or another
/// writer's commit: a run of the same table (a lease taken twice, say) that committed and pruned
/// behind where this run started makes the records this run reads look gone. The table's
/// position is read again: moved since this run read it, it is a conflict, run again as the
/// commit's guard would say; still where it was, the records are lost. Any other error is
/// itself.
fn lost_or_moved(
    e: anyhow::Error,
    spec: &DatasetSpec,
    insecure_catalog: bool,
    kind: &str,
    start: Option<&shapeshift_core::Position>,
) -> anyhow::Error {
    if !matches!(
        e.downcast_ref::<ShapeError>(),
        Some(ShapeError::PositionLost(_))
    ) {
        return e;
    }
    let moved =
        source_position(spec, insecure_catalog, kind).and_then(|now| position_moved(start, now));
    lost_or_conflict(e, kind, moved)
}

/// [`lost_or_moved`]'s choice, given whether the table's position moved (`Ok(Some(..))`). One
/// that cannot be read leaves the loss as it is.
fn lost_or_conflict(e: anyhow::Error, kind: &str, moved: Result<Option<String>>) -> anyhow::Error {
    match moved {
        Ok(Some(moved)) => anyhow::Error::from(ShapeError::Conflict(format!(
            "the table's {kind} position moved while this run read the source ({moved}), so \
             the records it would read next are another run's to have pruned: nothing was \
             written. Run it again: if it fails again as a lost position, the records are gone \
             ({e:#})"
        ))),
        _ => e,
    }
}

/// Whether the table's recorded position (`now`) is no longer the one a run resumed from: what
/// it moved from and to, if so. Both are compared as read (`Position::from_json`, which takes
/// the offsets and not `of`): a position of another source is `resume_from`'s refusal, at the
/// start of the next run, not a move.
fn position_moved(
    from: Option<&shapeshift_core::Position>,
    now: Option<Value>,
) -> Result<Option<String>> {
    let now = now
        .map(|v| shapeshift_core::Position::from_json(&v))
        .transpose()
        .map_err(anyhow::Error::from)?;
    let shown = |p: Option<&shapeshift_core::Position>| {
        p.map_or_else(|| "none".to_string(), |p| p.to_json().to_string())
    };
    Ok((from != now.as_ref()).then(|| format!("from {} to {}", shown(from), shown(now.as_ref()))))
}

/// Open the database at the table's position.
#[cfg(feature = "mysql")]
fn open_database(
    spec: &DatasetSpec,
    mysql: &shapeshift_core::MysqlSourceSpec,
    bounds: &shapeshift_core::Bounds,
    access: &SourceAccess,
    insecure_catalog: bool,
) -> Result<Pulled> {
    let source = shapeshift_source_mysql::MysqlSource::new(
        mysql,
        shapeshift_source_mysql::MysqlOptions {
            insecure: access.insecure,
            hosts: access.hosts.clone(),
        },
    )
    .map_err(anyhow::Error::from)?;
    open_from_position(
        spec,
        Box::new(source),
        mysql.incremental(),
        bounds,
        insecure_catalog,
    )
}

/// Open the Postgres database at the table's position.
#[cfg(feature = "postgres")]
fn open_postgres(
    spec: &DatasetSpec,
    pg: &shapeshift_core::PostgresSourceSpec,
    bounds: &shapeshift_core::Bounds,
    access: &SourceAccess,
    insecure_catalog: bool,
) -> Result<Pulled> {
    let source = shapeshift_source_postgres::PostgresSource::new(
        pg,
        shapeshift_source_postgres::PostgresOptions {
            insecure: access.insecure,
            hosts: access.hosts.clone(),
        },
    )
    .map_err(anyhow::Error::from)?;
    open_from_position(
        spec,
        Box::new(source),
        pg.incremental(),
        bounds,
        insecure_catalog,
    )
}

#[cfg(not(feature = "postgres"))]
fn open_postgres(
    _spec: &DatasetSpec,
    pg: &shapeshift_core::PostgresSourceSpec,
    _bounds: &shapeshift_core::Bounds,
    _access: &SourceAccess,
    _insecure_catalog: bool,
) -> Result<Pulled> {
    bail!(
        "reading a Postgres database ({}) needs a build with `--features postgres` (kept out \
         of the default binary so it links no database client)",
        endpoint_name(&pg.url)
    )
}

#[cfg(not(feature = "mysql"))]
fn open_database(
    _spec: &DatasetSpec,
    mysql: &shapeshift_core::MysqlSourceSpec,
    _bounds: &shapeshift_core::Bounds,
    _access: &SourceAccess,
    _insecure_catalog: bool,
) -> Result<Pulled> {
    bail!(
        "reading a database ({}) needs a build with `--features mysql` (kept out of the \
         default binary so it links no database client)",
        endpoint_name(&mysql.url)
    )
}

/// Open the endpoint at the table's position.
#[cfg(feature = "http")]
fn open_endpoint(
    spec: &DatasetSpec,
    http: &shapeshift_core::HttpSourceSpec,
    bounds: &shapeshift_core::Bounds,
    access: &SourceAccess,
    insecure_catalog: bool,
) -> Result<Pulled> {
    let source = shapeshift_source_http::HttpSource::new(
        http,
        spec.source.csv.clone(),
        spec.source.xml.clone(),
        shapeshift_source_http::HttpOptions {
            insecure: access.insecure,
            backoff: None,
            hosts: access.hosts.clone(),
        },
    )
    .map_err(anyhow::Error::from)?;
    open_from_position(
        spec,
        Box::new(source),
        http.incremental.is_some(),
        bounds,
        insecure_catalog,
    )
}

#[cfg(not(feature = "http"))]
fn open_endpoint(
    _spec: &DatasetSpec,
    http: &shapeshift_core::HttpSourceSpec,
    _bounds: &shapeshift_core::Bounds,
    _access: &SourceAccess,
    _insecure_catalog: bool,
) -> Result<Pulled> {
    bail!(
        "reading an endpoint ({}) needs a build with `--features http` (kept out of the \
         default binary so it links no HTTP client)",
        endpoint_name(&http.url)
    )
}

/// The position the table records for a `kind` source, wherever the table is.
#[cfg_attr(
    not(any(
        feature = "http",
        feature = "mysql",
        feature = "postgres",
        feature = "kafka",
        feature = "log"
    )),
    allow(dead_code)
)]
fn source_position(
    spec: &DatasetSpec,
    insecure_catalog: bool,
    kind: &str,
) -> Result<Option<Value>> {
    if let Some(cat) = &spec.output.catalog {
        let target = CatalogTarget {
            spec: cat,
            insecure: insecure_catalog,
        };
        return objstore_source_position_in_catalog(target, kind);
    }
    if looks_like_url(&spec.output.path) {
        return objstore_source_position(&spec.output.path, kind);
    }
    shapeshift_iceberg::source_position_local(&spec.output.path, kind).map_err(anyhow::Error::from)
}

#[cfg(feature = "object_store")]
fn objstore_source_position(url: &str, kind: &str) -> Result<Option<Value>> {
    shapeshift_objstore::source_position(url, kind).map_err(anyhow::Error::from)
}

#[cfg(not(feature = "object_store"))]
#[cfg_attr(
    not(any(
        feature = "http",
        feature = "mysql",
        feature = "postgres",
        feature = "kafka",
        feature = "log"
    )),
    allow(dead_code)
)]
fn objstore_source_position(url: &str, _kind: &str) -> Result<Option<Value>> {
    bail!(
        "object-store Iceberg output ({url}) needs a build with `--features object_store` \
         (kept out of the default musl-static binary so it never links the cloud SDKs)"
    )
}

#[cfg(feature = "object_store")]
fn objstore_source_position_in_catalog(
    catalog: CatalogTarget<'_>,
    kind: &str,
) -> Result<Option<Value>> {
    let conn = catalog.connection()?;
    shapeshift_objstore::source_position_in_catalog(&conn, &catalog.spec.table, kind)
        .map_err(anyhow::Error::from)
}

#[cfg(not(feature = "object_store"))]
#[cfg_attr(
    not(any(
        feature = "http",
        feature = "mysql",
        feature = "postgres",
        feature = "kafka",
        feature = "log"
    )),
    allow(dead_code)
)]
fn objstore_source_position_in_catalog(
    catalog: CatalogTarget<'_>,
    _kind: &str,
) -> Result<Option<Value>> {
    bail!(
        "a REST catalog ({}) needs a build with `--features object_store`",
        catalog.spec.uri
    )
}

/// The current metadata of the spec's Iceberg output, wherever it is; `None` when there is
/// no table yet.
#[cfg_attr(not(feature = "kafka"), allow(dead_code))]
fn table_metadata(spec: &DatasetSpec, insecure_catalog: bool) -> Result<Option<Value>> {
    if let Some(cat) = &spec.output.catalog {
        let target = CatalogTarget {
            spec: cat,
            insecure: insecure_catalog,
        };
        return objstore_table_metadata_in_catalog(target);
    }
    if looks_like_url(&spec.output.path) {
        return objstore_table_metadata(&spec.output.path);
    }
    shapeshift_iceberg::table_metadata_local(&spec.output.path).map_err(anyhow::Error::from)
}

#[cfg(feature = "object_store")]
fn objstore_table_metadata(url: &str) -> Result<Option<Value>> {
    shapeshift_objstore::table_metadata(url).map_err(anyhow::Error::from)
}

#[cfg(not(feature = "object_store"))]
#[cfg_attr(not(feature = "kafka"), allow(dead_code))]
fn objstore_table_metadata(url: &str) -> Result<Option<Value>> {
    bail!(
        "object-store Iceberg output ({url}) needs a build with `--features object_store` \
         (kept out of the default musl-static binary so it never links the cloud SDKs)"
    )
}

#[cfg(feature = "object_store")]
fn objstore_table_metadata_in_catalog(catalog: CatalogTarget<'_>) -> Result<Option<Value>> {
    let conn = catalog.connection()?;
    shapeshift_objstore::table_metadata_in_catalog(&conn, &catalog.spec.table)
        .map_err(anyhow::Error::from)
}

#[cfg(not(feature = "object_store"))]
#[cfg_attr(not(feature = "kafka"), allow(dead_code))]
fn objstore_table_metadata_in_catalog(catalog: CatalogTarget<'_>) -> Result<Option<Value>> {
    bail!(
        "a REST catalog ({}) needs a build with `--features object_store`",
        catalog.spec.uri
    )
}

/// The snapshot run `run_id` already committed to the spec's Iceberg output, if any: a
/// local table, a table in an object store, or one a REST catalog names.
fn find_run(
    spec: &DatasetSpec,
    insecure_catalog: bool,
    run_id: &str,
) -> Result<Option<shapeshift_iceberg::RunSnapshot>> {
    if let Some(cat) = &spec.output.catalog {
        let target = CatalogTarget {
            spec: cat,
            insecure: insecure_catalog,
        };
        return objstore_find_run_in_catalog(target, run_id);
    }
    if looks_like_url(&spec.output.path) {
        return objstore_find_run(&spec.output.path, run_id);
    }
    shapeshift_iceberg::find_run_local(&spec.output.path, run_id).map_err(anyhow::Error::from)
}

#[cfg(feature = "object_store")]
fn objstore_find_run(url: &str, run_id: &str) -> Result<Option<shapeshift_iceberg::RunSnapshot>> {
    shapeshift_objstore::find_run(url, run_id).map_err(anyhow::Error::from)
}

#[cfg(not(feature = "object_store"))]
fn objstore_find_run(url: &str, _run_id: &str) -> Result<Option<shapeshift_iceberg::RunSnapshot>> {
    bail!(
        "object-store Iceberg output ({url}) needs a build with `--features object_store` \
         (kept out of the default musl-static binary so it never links the cloud SDKs)"
    )
}

#[cfg(feature = "object_store")]
fn objstore_find_run_in_catalog(
    catalog: CatalogTarget<'_>,
    run_id: &str,
) -> Result<Option<shapeshift_iceberg::RunSnapshot>> {
    let conn = catalog.connection()?;
    shapeshift_objstore::find_run_in_catalog(&conn, &catalog.spec.table, run_id)
        .map_err(anyhow::Error::from)
}

/// The catalog at `uri`, its `warehouse`, the credentials the environment names
/// (`SHAPESHIFT_CATALOG_TOKEN`, or `SHAPESHIFT_CATALOG_CREDENTIAL`), and whether
/// --insecure-catalog lets them go over plain http to another machine.
#[cfg(feature = "object_store")]
fn catalog_connection(
    uri: &str,
    warehouse: Option<&str>,
    insecure: bool,
) -> Result<shapeshift_objstore::CatalogConnection> {
    let mut conn =
        shapeshift_objstore::CatalogConnection::from_env(uri, warehouse.map(str::to_string))
            .map_err(anyhow::Error::from)?;
    conn.allow_plain_http = insecure;
    Ok(conn)
}

#[cfg(not(feature = "object_store"))]
fn objstore_find_run_in_catalog(
    catalog: CatalogTarget<'_>,
    _run_id: &str,
) -> Result<Option<shapeshift_iceberg::RunSnapshot>> {
    // The URI is not repeated: it may carry credentials, which are refused only when used.
    bail!(
        "committing {} through a REST catalog needs a build with `--features object_store`",
        catalog.spec.table
    )
}

/// Summarize an Iceberg table living in an object store (`inspect <url>`). Feature-gated
/// like the sinks.
#[cfg(feature = "object_store")]
fn objstore_inspect_iceberg(url: &str) -> Result<shapeshift_iceberg::IcebergInfo> {
    shapeshift_objstore::inspect_iceberg(url).map_err(anyhow::Error::from)
}

#[cfg(not(feature = "object_store"))]
fn objstore_inspect_iceberg(url: &str) -> Result<shapeshift_iceberg::IcebergInfo> {
    bail!(
        "inspecting an object-store table ({url}) needs a build with `--features object_store` \
         (kept out of the default musl-static binary so it never links the cloud SDKs)"
    )
}

/// Compact an Iceberg table living in an object store. Feature-gated like the sinks.
#[cfg(feature = "object_store")]
fn objstore_compact_iceberg(
    url: &str,
    options: &shapeshift_iceberg::CompactOptions,
) -> Result<shapeshift_iceberg::CompactSummary> {
    shapeshift_objstore::compact_iceberg(url, options).map_err(anyhow::Error::from)
}

#[cfg(not(feature = "object_store"))]
fn objstore_compact_iceberg(
    url: &str,
    _options: &shapeshift_iceberg::CompactOptions,
) -> Result<shapeshift_iceberg::CompactSummary> {
    bail!(
        "compacting an object-store table ({url}) needs a build with `--features object_store` \
         (kept out of the default musl-static binary so it never links the cloud SDKs)"
    )
}

/// Add files to an Iceberg table living in an object store. Feature-gated like the sinks.
#[cfg(feature = "object_store")]
fn objstore_add_files_iceberg(
    url: &str,
    files: &[String],
    options: &shapeshift_iceberg::AddFilesOptions,
) -> Result<shapeshift_iceberg::AddFilesSummary> {
    shapeshift_objstore::add_files_iceberg(url, files, options).map_err(anyhow::Error::from)
}

#[cfg(not(feature = "object_store"))]
fn objstore_add_files_iceberg(
    url: &str,
    _files: &[String],
    _options: &shapeshift_iceberg::AddFilesOptions,
) -> Result<shapeshift_iceberg::AddFilesSummary> {
    bail!(
        "adding files to an object-store table ({url}) needs a build with `--features \
         object_store` (kept out of the default musl-static binary so it never links the cloud \
         SDKs)"
    )
}

/// Add files through a REST catalog (`add-files --catalog`). Feature-gated like the sinks.
#[cfg(feature = "object_store")]
fn objstore_add_files_in_catalog(
    uri: &str,
    warehouse: Option<&str>,
    insecure: bool,
    table: &str,
    files: &[String],
    options: &shapeshift_iceberg::AddFilesOptions,
) -> Result<shapeshift_iceberg::AddFilesSummary> {
    let conn = catalog_connection(uri, warehouse, insecure)?;
    shapeshift_objstore::add_files_in_catalog(&conn, table, files, options)
        .map_err(anyhow::Error::from)
}

#[cfg(not(feature = "object_store"))]
fn objstore_add_files_in_catalog(
    _uri: &str,
    _warehouse: Option<&str>,
    _insecure: bool,
    _table: &str,
    _files: &[String],
    _options: &shapeshift_iceberg::AddFilesOptions,
) -> Result<shapeshift_iceberg::AddFilesSummary> {
    bail!("adding files through a REST catalog needs a build with `--features object_store`")
}

/// Compact a table through a REST catalog (`compact --catalog`). Feature-gated like the
/// sinks.
#[cfg(feature = "object_store")]
fn objstore_compact_in_catalog(
    uri: &str,
    warehouse: Option<&str>,
    insecure: bool,
    table: &str,
    options: &shapeshift_iceberg::CompactOptions,
) -> Result<shapeshift_iceberg::CompactSummary> {
    let conn = catalog_connection(uri, warehouse, insecure)?;
    shapeshift_objstore::compact_in_catalog(&conn, table, options).map_err(anyhow::Error::from)
}

#[cfg(not(feature = "object_store"))]
fn objstore_compact_in_catalog(
    _uri: &str,
    _warehouse: Option<&str>,
    _insecure: bool,
    _table: &str,
    _options: &shapeshift_iceberg::CompactOptions,
) -> Result<shapeshift_iceberg::CompactSummary> {
    bail!("compacting through a REST catalog needs a build with `--features object_store`")
}

/// Expire snapshots through a REST catalog (`expire --catalog`). Feature-gated like the
/// sinks.
#[cfg(feature = "object_store")]
fn objstore_expire_in_catalog(
    uri: &str,
    warehouse: Option<&str>,
    insecure: bool,
    table: &str,
    options: &shapeshift_iceberg::ExpireOptions,
) -> Result<shapeshift_iceberg::ExpireSummary> {
    let conn = catalog_connection(uri, warehouse, insecure)?;
    shapeshift_objstore::expire_in_catalog(&conn, table, options).map_err(anyhow::Error::from)
}

#[cfg(not(feature = "object_store"))]
fn objstore_expire_in_catalog(
    _uri: &str,
    _warehouse: Option<&str>,
    _insecure: bool,
    _table: &str,
    _options: &shapeshift_iceberg::ExpireOptions,
) -> Result<shapeshift_iceberg::ExpireSummary> {
    bail!("expiring through a REST catalog needs a build with `--features object_store`")
}

/// Expire snapshots of an Iceberg table living in an object store. Feature-gated like the
/// sinks.
#[cfg(feature = "object_store")]
fn objstore_expire_iceberg(
    url: &str,
    options: &shapeshift_iceberg::ExpireOptions,
) -> Result<shapeshift_iceberg::ExpireSummary> {
    shapeshift_objstore::expire_iceberg(url, options).map_err(anyhow::Error::from)
}

#[cfg(not(feature = "object_store"))]
fn objstore_expire_iceberg(
    url: &str,
    _options: &shapeshift_iceberg::ExpireOptions,
) -> Result<shapeshift_iceberg::ExpireSummary> {
    bail!(
        "expiring an object-store table ({url}) needs a build with `--features object_store` \
         (kept out of the default musl-static binary so it never links the cloud SDKs)"
    )
}

/// Relocate an Iceberg table living in an object store. Feature-gated like the sinks.
#[cfg(feature = "object_store")]
fn objstore_relocate_iceberg(
    url: &str,
    options: &shapeshift_iceberg::RelocateOptions,
) -> Result<shapeshift_iceberg::RelocateSummary> {
    shapeshift_objstore::relocate_iceberg(url, options).map_err(anyhow::Error::from)
}

#[cfg(not(feature = "object_store"))]
fn objstore_relocate_iceberg(
    url: &str,
    _options: &shapeshift_iceberg::RelocateOptions,
) -> Result<shapeshift_iceberg::RelocateSummary> {
    bail!(
        "relocating an object-store table ({url}) needs a build with `--features object_store` \
         (kept out of the default musl-static binary so it never links the cloud SDKs)"
    )
}

fn resolve_parquet_path(out: &str, dataset: &str) -> PathBuf {
    let p = PathBuf::from(out);
    let is_dir = out.ends_with('/') || out.ends_with(std::path::MAIN_SEPARATOR) || p.is_dir();
    if is_dir {
        p.join(format!("{dataset}.parquet"))
    } else {
        p
    }
}

fn print_iceberg_info(label: &str, info: &shapeshift_iceberg::IcebergInfo) {
    println!("iceberg table: {label}");
    println!("  format-version: {}", info.format_version);
    println!("  table-uuid: {}", info.table_uuid);
    if info.moved {
        // shapeshift reads it where it is; other engines look where the metadata says.
        println!(
            "  moved: its metadata says it is at {}; shapeshift reads and writes it here, but \
             other engines' default readers look for its files there",
            info.location
        );
    }
    println!("  current-snapshot-id: {}", info.current_snapshot_id);
    if info.total_position_deletes > 0 {
        println!(
            "  live-records: {} ({} written, {} removed by position deletes)",
            info.live_records(),
            info.total_records,
            info.total_position_deletes
        );
    } else {
        println!("  total-records: {}", info.total_records);
    }
    println!("  columns ({}):", info.fields.len());
    for (n, t) in &info.fields {
        println!("    {n}: {t}");
    }
}

fn cmd_inspect(a: InspectArgs) -> Result<()> {
    let path_str = a.path.to_string_lossy();
    if looks_like_url(&path_str) {
        // A URL points at an object-store Iceberg table (read via version-hint).
        let info = objstore_inspect_iceberg(&path_str)?;
        print_iceberg_info(&path_str, &info);
    } else if a.path.is_dir() {
        let info = shapeshift_iceberg::inspect(&a.path).map_err(anyhow::Error::from)?;
        print_iceberg_info(&a.path.display().to_string(), &info);
    } else if !a.path.exists() {
        // Said with the path: the reader's own error would be a bare "No such file".
        bail!(
            "{}: no such file or directory (inspect takes an Iceberg table's directory, a \
             Parquet file or a table's URL)",
            a.path.display()
        );
    } else {
        let info = shapeshift_parquet::inspect(&a.path).map_err(anyhow::Error::from)?;
        println!("parquet file: {}", a.path.display());
        println!("  rows: {}", info.rows);
        println!("  row-groups: {}", info.row_groups);
        println!("  columns ({}):", info.columns.len());
        for (n, t) in &info.columns {
            println!("    {n}: {t}");
        }
    }
    Ok(())
}

/// TABLE named a directory that holds no Iceberg table. A name shaped like a catalog's
/// `<namespace>.<name>` that is no directory here is most likely a catalog table given
/// without --catalog: a command that takes the catalog flags says so.
fn no_local_table(table: &str, takes_catalog: bool) -> anyhow::Error {
    let dir = Path::new(table);
    let catalog_shaped = !dir.exists()
        && !table.contains(['/', '\\'])
        && table.split('.').filter(|p| !p.is_empty()).count() >= 2;
    if takes_catalog && catalog_shaped {
        anyhow!(
            "no Iceberg table at {table}: no such directory here. A catalog table's \
             <namespace>.<name> needs --catalog <uri> (and --warehouse, if the catalog has more \
             than one)"
        )
    } else {
        anyhow!(
            "no Iceberg table at {} (no metadata/version-hint.text)",
            dir.display()
        )
    }
}

fn cmd_compact(a: CompactArgs) -> Result<()> {
    let options = shapeshift_iceberg::CompactOptions {
        target_file_size: a.target_file_size,
        compression: a.compression.into(),
        ..shapeshift_iceberg::CompactOptions::default()
    };
    let s = if let Some(uri) = &a.catalog {
        objstore_compact_in_catalog(
            uri,
            a.warehouse.as_deref(),
            a.insecure_catalog,
            &a.table,
            &options,
        )?
    } else if looks_like_url(&a.table) {
        objstore_compact_iceberg(&a.table, &options)?
    } else {
        let dir = PathBuf::from(&a.table);
        if !dir.join("metadata/version-hint.text").exists() {
            return Err(no_local_table(&a.table, true));
        }
        shapeshift_iceberg::compact_table(&dir, &options).map_err(anyhow::Error::from)?
    };
    let doc = compact_json(&a, &s);
    report_summary(&doc);
    if a.summary_json {
        println!("{doc}");
    } else {
        print_compact(&a.table, &s);
    }
    Ok(())
}

fn cmd_add_files(a: AddFilesArgs) -> Result<()> {
    let mut files = a.files.clone();
    if let Some(list) = &a.from_list {
        let text = if list == "-" {
            let mut t = String::new();
            std::io::Read::read_to_string(&mut std::io::stdin(), &mut t)
                .context("reading the list of files from stdin")?;
            t
        } else {
            std::fs::read_to_string(list).with_context(|| format!("reading {list}"))?
        };
        // Each line as written (a path may begin or end with a space), less a Windows line end.
        files.extend(
            text.lines()
                .map(|l| l.strip_suffix('\r').unwrap_or(l))
                .filter(|l| !l.trim().is_empty() && !l.trim_start().starts_with('#'))
                .map(str::to_string),
        );
    }
    if files.is_empty() {
        bail!("add-files was given no file to add: name them, or list them with --from-list");
    }
    let options = shapeshift_iceberg::AddFilesOptions {
        dry_run: a.dry_run,
        run_id: a.run_id.clone(),
    };
    let s = if let Some(uri) = &a.catalog {
        objstore_add_files_in_catalog(
            uri,
            a.warehouse.as_deref(),
            a.insecure_catalog,
            &a.table,
            &files,
            &options,
        )?
    } else if looks_like_url(&a.table) {
        objstore_add_files_iceberg(&a.table, &files, &options)?
    } else {
        let dir = PathBuf::from(&a.table);
        if !dir.join("metadata/version-hint.text").exists() {
            return Err(no_local_table(&a.table, true));
        }
        let paths: Vec<PathBuf> = files.iter().map(PathBuf::from).collect();
        shapeshift_iceberg::add_files_local(&dir, &paths, &options).map_err(anyhow::Error::from)?
    };
    let doc = add_files_json(&a, &s);
    report_summary(&doc);
    if a.summary_json {
        println!("{doc}");
    } else {
        print_add_files(&a, &s);
    }
    Ok(())
}

fn add_files_json(a: &AddFilesArgs, s: &shapeshift_iceberg::AddFilesSummary) -> Value {
    serde_json::json!({
        "summary_version": SUMMARY_VERSION,
        "command": "add-files",
        "ok": true,
        "table": a.table,
        "catalog": a.catalog,
        "warehouse": a.warehouse,
        "run_id": a.run_id,
        "dry_run": s.dry_run,
        "committed": s.committed,
        "earlier_attempt": s.earlier_attempt,
        "version": s.version,
        "snapshot_id": s.snapshot_id.map(|id| id.to_string()),
        "files": {
            "added": s.files_added,
            "outside_table": s.files_outside_table,
        },
        "rows_added": s.rows,
        "bytes_added": s.bytes,
        "partitions": s.partitions,
        "name_mapping": s.name_mapping.as_str(),
    })
}

fn print_add_files(a: &AddFilesArgs, s: &shapeshift_iceberg::AddFilesSummary) {
    let table = &a.table;
    if s.earlier_attempt {
        println!(
            "an earlier attempt of run {} already added its files to {table} (snapshot {}); \
             nothing added again",
            a.run_id.as_deref().unwrap_or_default(),
            s.snapshot_id.unwrap_or_default()
        );
        return;
    }
    if s.dry_run {
        println!(
            "checked {} file(s) for {table}: every one can be added; nothing committed (--dry-run)",
            s.files_added
        );
    } else {
        println!(
            "added {} file(s) to {table} → snapshot {} (append)",
            s.files_added,
            s.snapshot_id.unwrap_or_default()
        );
    }
    println!(
        "  {} row(s), {}, in {} partition(s)",
        s.rows,
        human_bytes(s.bytes),
        s.partitions
    );
    if s.files_outside_table > 0 {
        println!(
            "  {} file(s) outside the table: it reads them where they are, and shapeshift never \
             deletes them",
            s.files_outside_table
        );
    }
    match s.name_mapping {
        shapeshift_iceberg::NameMappingChange::Kept => {}
        change => println!(
            "  name mapping {}{}: a file with no field ids is read by its columns' names",
            if s.dry_run { "would be " } else { "" },
            change.as_str()
        ),
    }
}

fn compact_json(a: &CompactArgs, s: &shapeshift_iceberg::CompactSummary) -> Value {
    serde_json::json!({
        "summary_version": SUMMARY_VERSION,
        "command": "compact",
        "ok": true,
        "table": a.table,
        "catalog": a.catalog,
        "warehouse": a.warehouse,
        "committed": s.snapshot_id.is_some(),
        "version": s.version,
        "snapshot_id": s.snapshot_id.map(|id| id.to_string()),
        "data_files": {
            "rewritten": s.data_files_rewritten,
            "written": s.data_files_written,
            "kept": s.data_files_kept,
        },
        "delete_files_removed": s.delete_files_removed,
        "position_deletes_applied": s.position_deletes_applied,
        "equality_delete_files_removed": s.equality_delete_files_removed,
        "equality_deletes_applied": s.equality_deletes_applied,
        "rows_rewritten": s.rows_rewritten,
        "bytes": { "rewritten": s.bytes_rewritten, "written": s.bytes_written },
        "partitions_compacted": s.partitions_compacted,
        "options": {
            "target_file_size": a.target_file_size,
            "compression": Compression::from(a.compression),
        },
    })
}

fn print_compact(table: &str, s: &shapeshift_iceberg::CompactSummary) {
    let Some(id) = s.snapshot_id else {
        println!(
            "nothing to compact in {table}: no delete files, and no partition with two or \
             more files below the target size ({} data file(s) left as they are)",
            s.data_files_kept
        );
        return;
    };
    println!("compacted {table} → snapshot {id} (replace)");
    println!(
        "  rewrote {} data file(s) ({}) into {} ({}); kept {} as they were",
        s.data_files_rewritten,
        human_bytes(s.bytes_rewritten),
        s.data_files_written,
        human_bytes(s.bytes_written),
        s.data_files_kept
    );
    if s.equality_delete_files_removed == 0 {
        println!(
            "  applied {} position delete(s) from {} delete file(s) — the table has none left",
            s.position_deletes_applied, s.delete_files_removed
        );
    } else {
        println!(
            "  applied {} position delete(s), and equality deletes (another engine's) that \
             removed {} row(s): {} delete file(s) removed, {} of them of equality deletes — the \
             table has none left",
            s.position_deletes_applied,
            s.equality_deletes_applied,
            s.delete_files_removed,
            s.equality_delete_files_removed
        );
    }
    println!(
        "  {} live row(s) rewritten across {} partition(s); earlier snapshots still read their own files",
        s.rows_rewritten, s.partitions_compacted
    );
}

fn cmd_expire(a: ExpireArgs) -> Result<()> {
    let options = shapeshift_iceberg::ExpireOptions {
        older_than_ms: shapeshift_iceberg::snapshot_timestamp_ms().saturating_sub(a.older_than),
        retain_last: a.retain_last as usize,
        dry_run: a.dry_run,
    };
    let s = if let Some(uri) = &a.catalog {
        objstore_expire_in_catalog(
            uri,
            a.warehouse.as_deref(),
            a.insecure_catalog,
            &a.table,
            &options,
        )?
    } else if looks_like_url(&a.table) {
        objstore_expire_iceberg(&a.table, &options)?
    } else {
        let dir = PathBuf::from(&a.table);
        if !dir.join("metadata/version-hint.text").exists() {
            return Err(no_local_table(&a.table, true));
        }
        shapeshift_iceberg::expire_table(&dir, &options).map_err(anyhow::Error::from)?
    };
    let doc = expire_json(&a, &s);
    report_summary(&doc);
    if a.summary_json {
        println!("{doc}");
    } else {
        print_expire(&a, &s);
    }
    Ok(())
}

/// Whether a URI names a user (`user:password@host`) in its authority.
fn uri_has_userinfo(uri: &str) -> bool {
    let rest = uri.split_once("://").map_or(uri, |(_, r)| r);
    let authority = rest.split(['/', '?', '#']).next().unwrap_or(rest);
    authority.contains('@')
}

fn cmd_relocate(a: RelocateArgs) -> Result<()> {
    // The catalog URI is printed (errors, a dry run, the summary), so one that carries
    // credentials is refused before anything runs, as the catalog client refuses it.
    if a.catalog.as_deref().is_some_and(uri_has_userinfo) {
        bail!(
            "the catalog URI carries credentials (`user:password@`); put them in \
             SHAPESHIFT_CATALOG_TOKEN or SHAPESHIFT_CATALOG_CREDENTIAL instead"
        );
    }
    let options = shapeshift_iceberg::RelocateOptions {
        identity: match (a.moved, a.copy) {
            (true, _) => Some(shapeshift_iceberg::Identity::Moved),
            (_, true) => Some(shapeshift_iceberg::Identity::Copy),
            _ => None,
        },
        dry_run: a.dry_run,
    };
    let s = if looks_like_url(&a.table) {
        objstore_relocate_iceberg(&a.table, &options)?
    } else {
        let dir = PathBuf::from(&a.table);
        if !dir.join("metadata/version-hint.text").exists() {
            bail!(
                "no Iceberg table at {} (no metadata/version-hint.text)",
                dir.display()
            );
        }
        shapeshift_iceberg::relocate_table(&dir, &options).map_err(anyhow::Error::from)?
    };
    // Registered once the table is where its metadata says (never in a dry run): the
    // catalog then reads paths that are the table's own.
    let registered = match (&a.catalog, &a.register_as, a.dry_run) {
        (Some(uri), Some(name), false) => Some(
            objstore_register_in_catalog(
                uri,
                a.warehouse.as_deref(),
                a.insecure_catalog,
                name,
                &s.metadata,
            )
            .with_context(|| {
                format!(
                    "registering {name} with the catalog at {uri} (the relocation itself {}; run \
                     relocate again with --catalog to register it)",
                    if s.committed {
                        "is committed"
                    } else {
                        "had nothing to do"
                    }
                )
            })?,
        ),
        _ => None,
    };
    let doc = relocate_json(&a, &s, registered);
    report_summary(&doc);
    if a.summary_json {
        println!("{doc}");
    } else {
        print_relocate(&a, &s, registered);
    }
    Ok(())
}

/// Register a relocated table with a REST catalog: `true` if this run registered it, `false`
/// if the catalog already named it at the same metadata file. Feature-gated like the sinks.
#[cfg(feature = "object_store")]
fn objstore_register_in_catalog(
    uri: &str,
    warehouse: Option<&str>,
    insecure: bool,
    table: &str,
    metadata: &str,
) -> Result<bool> {
    let conn = catalog_connection(uri, warehouse, insecure)?;
    Ok(
        shapeshift_objstore::register_in_catalog(&conn, table, metadata)
            .map_err(anyhow::Error::from)?
            == shapeshift_objstore::Registration::Registered,
    )
}

#[cfg(not(feature = "object_store"))]
fn objstore_register_in_catalog(
    _uri: &str,
    _warehouse: Option<&str>,
    _insecure: bool,
    _table: &str,
    _metadata: &str,
) -> Result<bool> {
    bail!("registering with a REST catalog needs a build with `--features object_store`")
}

/// In a dry run, the counts are what a real run would rewrite and remove.
fn relocate_json(
    a: &RelocateArgs,
    s: &shapeshift_iceberg::RelocateSummary,
    registered: Option<bool>,
) -> Value {
    serde_json::json!({
        "summary_version": SUMMARY_VERSION,
        "command": "relocate",
        "ok": true,
        "table": a.table,
        "dry_run": a.dry_run,
        "committed": s.committed,
        "version": s.version,
        "already_anchored": s.already_anchored,
        "from": s.from,
        "to": s.to,
        "table_uuid": s.table_uuid,
        "new_uuid": s.new_uuid,
        "undecided": s.undecided,
        "snapshots": s.snapshots,
        "rewritten": {
            "manifest_lists": s.manifest_lists_rewritten,
            "manifests": s.manifests_rewritten,
            "delete_files": s.delete_files_rewritten,
        },
        "data_files": s.data_files,
        "files_outside_table": s.files_outside_table,
        "superseded": {
            "files": s.superseded,
            "deleted": s.superseded_deleted,
            "not_deleted": s.superseded_not_deleted,
        },
        "metadata": s.metadata,
        "catalog": a.catalog.as_ref().map(|uri| serde_json::json!({
            "uri": uri,
            "table": a.register_as,
            "warehouse": a.warehouse,
            // null in a dry run: nothing was registered.
            "registered": registered,
        })),
    })
}

fn print_relocate(
    a: &RelocateArgs,
    s: &shapeshift_iceberg::RelocateSummary,
    registered: Option<bool>,
) {
    let catalog = || {
        let (Some(uri), Some(name)) = (&a.catalog, &a.register_as) else {
            return;
        };
        match registered {
            Some(true) => println!(
                "  registered {name} with the catalog at {uri} ({})",
                s.metadata
            ),
            Some(false) => println!(
                "  {name} was already registered with the catalog at {uri}, at {}",
                s.metadata
            ),
            None => println!(
                "  would register {name} with the catalog at {uri} ({})",
                s.metadata
            ),
        }
    };
    if s.already_anchored {
        println!(
            "{} is already anchored where it is ({}): nothing to relocate",
            a.table, s.to
        );
        catalog();
        return;
    }
    let (relocate, rewrite, remove) = if a.dry_run {
        ("would relocate", "would rewrite", "would remove")
    } else {
        ("relocated", "rewrote", "removed")
    };
    println!(
        "{relocate} {}: {} → {} ({} snapshot(s) kept{}){}",
        a.table,
        s.from,
        s.to,
        s.snapshots,
        if s.new_uuid {
            format!("; a copy, new table-uuid {}", s.table_uuid)
        } else {
            String::new()
        },
        if a.dry_run {
            " (dry run: nothing changed)"
        } else {
            ""
        }
    );
    println!(
        "  {rewrite} {} manifest list(s), {} manifest(s), {} delete file(s); {} data file(s) \
         unchanged",
        s.manifest_lists_rewritten, s.manifests_rewritten, s.delete_files_rewritten, s.data_files
    );
    let removed = if a.dry_run {
        s.superseded
    } else {
        s.superseded_deleted
    };
    if removed > 0 {
        println!("  {remove} {removed} superseded metadata and delete file(s)");
    }
    if s.files_outside_table > 0 {
        println!(
            "  left {} file(s) as recorded: their paths are outside every place the table \
             was written at",
            s.files_outside_table
        );
    }
    if s.superseded_not_deleted > 0 {
        println!(
            "  warning: {} superseded file(s) could not be removed; nothing names them any \
             more",
            s.superseded_not_deleted
        );
    }
    catalog();
    if let Some(why) = &s.undecided {
        println!(
            "  note: {why}; a real run needs --moved (the original is being retired) or \
             --copy (both live on)"
        );
    }
}

/// In a dry run, `deleted` counts what a real run would delete.
fn expire_json(a: &ExpireArgs, s: &shapeshift_iceberg::ExpireSummary) -> Value {
    serde_json::json!({
        "summary_version": SUMMARY_VERSION,
        "command": "expire",
        "ok": true,
        "table": a.table,
        "catalog": a.catalog,
        "warehouse": a.warehouse,
        "dry_run": a.dry_run,
        "committed": s.committed,
        "version": s.version,
        "snapshots": {
            "expired": s.expired_snapshots.iter().map(i64::to_string).collect::<Vec<_>>(),
            "retained": s.retained_snapshots,
        },
        "deleted": {
            "data_files": s.data_files_deleted,
            "delete_files": s.delete_files_deleted,
            "manifests": s.manifests_deleted,
            "manifest_lists": s.manifest_lists_deleted,
            "statistics_files": s.statistics_files_deleted,
            "bytes": s.bytes_deleted,
        },
        "files_outside_table": s.files_outside_table,
        "files_not_deleted": s.files_not_deleted,
        "options": { "older_than_ms": a.older_than, "retain_last": a.retain_last },
    })
}

fn print_expire(a: &ExpireArgs, s: &shapeshift_iceberg::ExpireSummary) {
    if s.expired_snapshots.is_empty() {
        println!(
            "nothing to expire in {}: {} snapshot(s), none older than {} outside the newest {}",
            a.table,
            s.retained_snapshots,
            human_duration(a.older_than),
            a.retain_last
        );
        return;
    }
    let (expire, delete) = if a.dry_run {
        ("would expire", "would delete")
    } else {
        ("expired", "deleted")
    };
    println!(
        "{expire} {} snapshot(s) of {}; kept {}{}",
        s.expired_snapshots.len(),
        a.table,
        s.retained_snapshots,
        if a.dry_run {
            " (dry run: nothing changed)"
        } else {
            ""
        }
    );
    println!(
        "  {delete} {} data file(s), {} delete file(s), {} manifest(s), {} manifest list(s) — {}",
        s.data_files_deleted,
        s.delete_files_deleted,
        s.manifests_deleted,
        s.manifest_lists_deleted,
        human_bytes(s.bytes_deleted)
    );
    if s.statistics_files_deleted > 0 {
        println!(
            "  {delete} {} tombstone file(s) only expired snapshots named",
            s.statistics_files_deleted
        );
    }
    if s.files_outside_table > 0 {
        println!(
            "  left {} file(s) in place: their paths are outside the table's location",
            s.files_outside_table
        );
    }
    if s.files_not_deleted > 0 {
        println!(
            "  warning: {} file(s) could not be deleted; no snapshot references them any more",
            s.files_not_deleted
        );
    }
}

fn human_duration(ms: i64) -> String {
    for (unit, size) in [
        ("w", 7 * 86_400_000),
        ("d", 86_400_000),
        ("h", 3_600_000),
        ("m", 60_000),
    ] {
        if ms >= size && ms % size == 0 {
            return format!("{}{unit}", ms / size);
        }
    }
    format!("{}s", ms / 1000)
}

/// `shapeshift convert`: the input's records as JSON Lines.
///
/// A record that does not parse stops the run, naming its line, unless `--skip-bad`; an
/// I/O error always does. Written to a file, the output appears only when the whole input
/// has been read (a temporary file renamed into place), so a failed run leaves nothing
/// half-written behind.
fn cmd_convert(a: ConvertArgs) -> Result<()> {
    let source = a.source.spec(a.format.into(), None)?;
    // What a parse error's number counts, in this format.
    let unit = match source.format {
        SourceFormat::Jsonl | SourceFormat::Csv | SourceFormat::Tsv => "line",
        SourceFormat::JsonArray => "element",
        SourceFormat::Xml | SourceFormat::Avro | SourceFormat::Parquet => "record",
    };
    let records = open_records(&a.input, &source)
        .map_err(|e| anyhow!("opening {}: {e}", display_input(&a.input)))?;
    let dest = a.output.as_ref().filter(|p| p.as_os_str() != "-");
    let (mut out, tmp): (Box<dyn Write>, Option<PathBuf>) = match dest {
        None => (
            Box::new(std::io::BufWriter::new(std::io::stdout().lock())),
            None,
        ),
        Some(p) => {
            let name = p
                .file_name()
                .ok_or_else(|| anyhow!("--output {} names no file", p.display()))?;
            let mut tmp_name = std::ffi::OsString::from(".");
            tmp_name.push(name);
            tmp_name.push(format!(".{}.tmp", std::process::id()));
            let tmp = p.with_file_name(tmp_name);
            // A new file only: never write through something already at that name.
            let file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp)
                .with_context(|| format!("creating {}", tmp.display()))?;
            (Box::new(std::io::BufWriter::new(file)), Some(tmp))
        }
    };
    let result = (|| -> Result<(u64, u64)> {
        let (mut written, mut skipped) = (0u64, 0u64);
        for item in records {
            if a.limit.is_some_and(|l| written >= l) {
                break;
            }
            match item {
                Ok(v) => {
                    serde_json::to_writer(&mut out, &v)?;
                    out.write_all(b"\n")?;
                    written += 1;
                }
                Err(JsonError::Parse { line, message, .. }) if a.skip_bad => {
                    eprintln!(
                        "skipped: {}: {unit} {line}: {message}",
                        display_input(&a.input)
                    );
                    skipped += 1;
                }
                Err(JsonError::Parse { line, message, .. }) => bail!(
                    "{}: {unit} {line}: {message} (--skip-bad leaves such records out)",
                    display_input(&a.input)
                ),
                Err(e) => bail!("reading {}: {e}", display_input(&a.input)),
            }
        }
        out.flush()?;
        Ok((written, skipped))
    })();
    drop(out);
    let (written, skipped) = match result {
        Ok(counts) => counts,
        Err(e) => {
            if let Some(tmp) = tmp {
                let _ = std::fs::remove_file(tmp);
            }
            return Err(e);
        }
    };
    if let (Some(tmp), Some(dest)) = (tmp, dest) {
        if let Err(e) = std::fs::rename(&tmp, dest) {
            let _ = std::fs::remove_file(&tmp);
            return Err(e).with_context(|| format!("moving the output into {}", dest.display()));
        }
    }
    eprintln!(
        "converted {written} record{} from {}{}",
        if written == 1 { "" } else { "s" },
        display_input(&a.input),
        if skipped > 0 {
            format!(", left out {skipped} that did not parse")
        } else {
            String::new()
        }
    );
    Ok(())
}

fn cmd_cost(a: CostArgs) -> Result<()> {
    let rows = match (a.rows, &a.input) {
        (Some(r), _) => r,
        (None, Some(input)) => {
            let source = a.source.spec(a.format.into(), None)?;
            let reader = open_records(input, &source).map_err(|e| anyhow!("{e}"))?;
            let mut n = 0u64;
            // Skip malformed lines, but never price from a truncated/failed read.
            for item in reader {
                match item {
                    Ok(_) => n += 1,
                    Err(JsonError::Parse { .. }) => {}
                    Err(JsonError::Io(e)) => {
                        return Err(anyhow!("reading {}: {e}", input.display()))
                    }
                }
            }
            n
        }
        (None, None) => bail!("pass either --rows or --input"),
    };
    let report = estimate_mar(MarInputs {
        rows,
        vendor_per_million: a.vendor_per_million,
        self_host_cost: a.self_host_cost,
    });
    println!("billable rows (MAR-equivalent): {}", report.rows);
    println!(
        "vendor:     ${:.2}  (@ ${:.2}/million MAR)",
        report.vendor_cost, a.vendor_per_million
    );
    println!("self-host:  ${:.2}", report.self_host_cost);
    match report.saved_fraction {
        Some(frac) => println!(
            "saved:      ${}  ({:.1}%)",
            cents(report.saved),
            frac * 100.0
        ),
        None => println!("saved:      ${}", cents(report.saved)),
    }
    Ok(())
}

/// Dollars to two places, with no sign on an amount that rounds to zero (`-0.004` is `0.00`,
/// not `-0.00`); a loss of a cent or more keeps its minus (`-2.00`).
fn cents(dollars: f64) -> String {
    let s = format!("{dollars:.2}");
    if s == "-0.00" {
        "0.00".into()
    } else {
        s
    }
}

#[cfg(test)]
mod endpoint_name_tests {
    #[test]
    fn user_info_and_query_are_dropped_and_a_path_keeps_its_at() {
        let n = super::endpoint_name;
        assert_eq!(
            n("https://api.example.com/users/@me?key=1"),
            "https://api.example.com/users/@me"
        );
        assert_eq!(
            n("https://u:p@api.example.com/v1#x"),
            "https://api.example.com/v1"
        );
        assert_eq!(n("https://api.example.com"), "https://api.example.com");
    }
}

#[cfg(test)]
mod looks_like_url_tests {
    #[test]
    fn a_file_url_with_one_slash_is_a_url_and_a_path_is_not() {
        let u = super::looks_like_url;
        assert!(u("s3://bucket/t"));
        assert!(u("file:///tmp/wh/t"));
        assert!(u("file:/tmp/wh/t"));
        assert!(!u("/tmp/wh/t"));
        assert!(!u("wh/t"));
        assert!(!u("file:t"));
    }
}

#[cfg(test)]
mod cents_tests {
    use super::cents;

    #[test]
    fn a_loss_under_a_cent_has_no_minus_and_a_real_one_keeps_it() {
        assert_eq!(cents(-0.004), "0.00");
        assert_eq!(cents(-0.0), "0.00");
        assert_eq!(cents(0.0), "0.00");
        assert_eq!(cents(-2.0), "-2.00");
        assert_eq!(cents(29998.0), "29998.00");
        assert_eq!(cents(-0.005001), "-0.01");
    }
}

#[cfg(test)]
mod compaction_tests {
    use super::{compaction_of, current_deletes, Compaction, Deletes};
    use serde_json::json;

    #[test]
    fn a_tables_deletes_are_its_current_snapshots_deletes_of_both_kinds() {
        let meta = |current: i64| {
            json!({ "current-snapshot-id": current, "snapshots": [
                { "snapshot-id": 1, "summary": { "total-position-deletes": "900",
                                                 "total-equality-deletes": "0",
                                                 "total-delete-files": "3" } },
                { "snapshot-id": 2, "summary": { "total-position-deletes": "1200",
                                                 "total-equality-deletes": "30",
                                                 "total-delete-files": "5" } },
                // A compaction rewrote them away.
                { "snapshot-id": 3, "summary": { "total-position-deletes": "0",
                                                 "total-equality-deletes": "0",
                                                 "total-delete-files": "0" } },
            ] })
        };
        let d = |position, equality, files| Deletes {
            position,
            equality,
            files,
        };
        assert_eq!(current_deletes(&meta(1)), Some(d(900, Some(0), Some(3))));
        assert_eq!(current_deletes(&meta(2)), Some(d(1200, Some(30), Some(5))));
        assert_eq!(current_deletes(&meta(3)), Some(d(0, Some(0), Some(0))));
        assert_eq!(current_deletes(&meta(4)), None, "no such snapshot");
        assert_eq!(
            current_deletes(&json!({})),
            Some(Deletes::default()),
            "no snapshot yet"
        );
        assert_eq!(
            current_deletes(&meta(-1)),
            Some(Deletes::default()),
            "no snapshot yet"
        );
        let bare = json!({ "current-snapshot-id": 1, "snapshots": [
            { "snapshot-id": 1, "summary": { "operation": "append",
                                             "total-equality-deletes": "5" } } ] });
        assert_eq!(
            current_deletes(&bare),
            None,
            "a summary that does not count them"
        );
        // Counts as JSON numbers read as strings do.
        let numbers = json!({ "current-snapshot-id": 1, "snapshots": [
            { "snapshot-id": 1, "summary": { "total-position-deletes": 40,
                                             "total-equality-deletes": 2 } } ] });
        assert_eq!(current_deletes(&numbers), Some(d(40, Some(2), None)));

        let c = |deletes, due| Compaction {
            deletes,
            due,
            warning: None,
        };
        // Due once the deletes reach compact_after.
        assert_eq!(compaction_of(&meta(1), 1000), Ok(c(900, false)));
        assert_eq!(compaction_of(&meta(1), 900), Ok(c(900, true)));
        assert_eq!(compaction_of(&meta(3), 1), Ok(c(0, false)));
        // Equality deletes (another engine's) count with the position deletes: a merge and
        // every reader applies both, and a compaction removes both.
        assert_eq!(compaction_of(&meta(2), 1231), Ok(c(1230, false)));
        assert_eq!(compaction_of(&meta(2), 1230), Ok(c(1230, true)));
        assert_eq!(compaction_of(&numbers, 42), Ok(c(42, true)));
        assert!(compaction_of(&bare, 1).is_err());
    }

    #[test]
    fn a_summary_without_the_equality_count_is_said_of_with_its_delete_files() {
        let meta = |summary: serde_json::Value| {
            json!({ "current-snapshot-id": 1,
                    "snapshots": [ { "snapshot-id": 1, "summary": summary } ] })
        };
        // Delete files and no equality count: some may be equality deletes the count leaves
        // out, and the step says so; the count it has decides.
        for (position, after, due) in [("0", 1000, false), ("500", 1000, false), ("500", 100, true)]
        {
            let read = compaction_of(
                &meta(json!({ "total-position-deletes": position, "total-delete-files": "4" })),
                after,
            )
            .unwrap();
            assert_eq!((read.deletes, read.due), (position.parse().unwrap(), due));
            let warning = read.warning.unwrap();
            assert!(warning.contains("any of its 4 delete files"), "{warning}");
        }
        // No delete files, or none counted: nothing to say.
        let none = |summary| compaction_of(&meta(summary), 1000).unwrap();
        let quiet = Compaction {
            deletes: 0,
            due: false,
            warning: None,
        };
        assert_eq!(
            none(json!({ "total-position-deletes": "0", "total-delete-files": "0" })),
            quiet
        );
        assert_eq!(none(json!({ "total-position-deletes": "0" })), quiet);
    }
}

#[cfg(all(test, feature = "log"))]
mod prune_upto_tests {
    use super::{prune_upto, RebuildAt};
    use serde_json::json;
    use std::path::PathBuf;

    /// Wherever an adoption of the rebuild at record 40 lands among a prune's two reads (the
    /// rebuilds' positions, then the table's), and after the adoption's own check, the prune
    /// stops at or below 40: what the adopted table reads next is kept.
    #[test]
    fn a_prune_never_passes_the_position_an_adoption_makes_the_tables() {
        let log = "log a1";
        let rebuild = |at: u64| {
            vec![(
                RebuildAt::Dir(PathBuf::from("/t/resync/r1")),
                json!({ "at": at, "of": log }),
            )]
        };
        // Before both reads: the rebuild's metadata is gone, the table is at 40.
        assert_eq!(prune_upto(40, log, &[]).0, 40);
        // Between them: the rebuild was read at 40, the table read at 40 since.
        assert_eq!(prune_upto(40, log, &rebuild(40)).0, 40);
        // After both, or after the adoption's check and before its commit: the table at 90,
        // the rebuild at 40 still.
        let at_40 = rebuild(40);
        let (upto, held) = prune_upto(90, log, &at_40);
        assert_eq!(upto, 40);
        assert_eq!(
            held.map(|(r, d)| (r, d.clone())),
            Some((40, RebuildAt::Dir(PathBuf::from("/t/resync/r1"))))
        );
        // A rebuild of another log, or ahead of the table, holds nothing back.
        let other = vec![(
            RebuildAt::Dir(PathBuf::from("/t/resync/r2")),
            json!({ "at": 10, "of": "log b2" }),
        )];
        assert_eq!(prune_upto(90, log, &other), (90, None));
        assert_eq!(prune_upto(30, log, &rebuild(40)), (30, None));
        // The lowest of several.
        let two = vec![
            (
                RebuildAt::Dir(PathBuf::from("/t/resync/r1")),
                json!({ "at": 60, "of": log }),
            ),
            (
                RebuildAt::Dir(PathBuf::from("/t/resync/b/r2")),
                json!({ "at": 45, "of": log }),
            ),
        ];
        assert_eq!(prune_upto(90, log, &two).0, 45);
    }
}

#[cfg(test)]
mod read_failed_tests {
    use super::{error_json, lost_or_conflict, read_failed, ShapeError};

    /// A lost position is a conflict where the table's position moved while the run read (another
    /// run of it committed and pruned behind this one's start), and stays a loss where it did
    /// not, or could not be read. Another error is itself.
    #[test]
    fn a_lost_position_is_a_conflict_where_the_table_moved_meanwhile() {
        let lost = || anyhow::Error::from(ShapeError::PositionLost("records 4 to 5".into()));
        let kind = |e: &anyhow::Error| error_json("sync", e)["error"]["kind"].clone();
        let moved = lost_or_conflict(lost(), "log", Ok(Some("from 4 to 9".into())));
        assert_eq!(kind(&moved), "conflict");
        assert!(moved.to_string().contains("from 4 to 9"), "{moved}");
        assert_eq!(
            kind(&lost_or_conflict(lost(), "log", Ok(None))),
            "position_lost"
        );
        assert_eq!(
            kind(&lost_or_conflict(
                lost(),
                "log",
                Err(anyhow::anyhow!("unreadable"))
            )),
            "position_lost"
        );
    }

    #[test]
    fn a_pulled_sources_error_keeps_its_kind_through_the_reader() {
        // As a pulled record's error rides in the reader: the engine's, kept whole.
        let lost = ShapeError::PositionLost("orders/0: the records are gone".into());
        let e = read_failed(std::io::Error::other(lost), "read error".into());
        let j = error_json("sync", &e);
        assert_eq!(j["error"]["kind"], "position_lost", "{j}");
        assert_eq!(
            j["error"]["message"],
            "feed position lost: orders/0: the records are gone"
        );
        // Any other I/O error: its text, after what was being read.
        let e = read_failed(
            std::io::Error::other("connection reset"),
            "read error".into(),
        );
        let j = error_json("shape", &e);
        assert_eq!(
            (j["error"]["kind"].as_str(), j["error"]["message"].as_str()),
            (Some("other"), Some("read error: connection reset"))
        );
    }
}

#[cfg(all(test, feature = "log"))]
mod rebuild_start_tests {
    use super::{
        is_rebuild_start, keep_or_mend_start, link_start, mark_rebuild_start, rebuild_positions,
        rebuild_start, remove_rebuild_start, stage_start, start_or_commit, DatasetSpec, RebuildAt,
        REBUILD_START,
    };
    use serde_json::json;

    /// Where a step starts is written for a rebuild only: a table that is no rebuild is refused
    /// before its log is read, and nothing is written beside it.
    #[test]
    fn only_a_rebuild_has_its_start_written() {
        let d = std::env::temp_dir().join(format!("ss-rebuild-mark-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let table = d.join("t");
        std::fs::create_dir_all(&table).unwrap();
        for output in [
            table.display().to_string(),
            format!("file://{}", table.display()),
        ] {
            let spec = DatasetSpec::parse(&format!(
                "dataset: t\nsource: {{ log: {{ path: {} }} }}\ncolumns:\n  - {{ name: id, type: int64 }}\n\
                 output: {{ format: iceberg, path: '{output}' }}\n",
                d.join("log").display(),
            ))
            .unwrap();
            let e = format!(
                "{:#}",
                mark_rebuild_start(&spec, "/no/such/log", false).unwrap_err()
            );
            assert!(e.contains("is no rebuild"), "{output}: {e}");
            assert!(!table.join(REBUILD_START).exists(), "{output}");
        }
        let _ = std::fs::remove_dir_all(&d);
    }

    /// A rebuild read as its start goes: no commit seen, then no start (its first commit
    /// landed, and its next step removed the start). Its commit is read again, and the rebuild
    /// held for at the position it names. With a start there, it is held there, as before.
    #[test]
    fn a_rebuild_whose_start_goes_as_it_is_read_is_held_at_its_commit() {
        let d = std::env::temp_dir().join(format!("ss-rebuild-handoff-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(d.join("metadata")).unwrap();
        let at = json!({ "at": 9, "of": "log x" });
        let meta = json!({
            "current-snapshot-id": 1,
            "snapshots": [{ "snapshot-id": 1, "summary": { "shapeshift.source.log": at.to_string() } }],
        });
        let held = start_or_commit(&d, |dir| {
            std::fs::write(dir.join("metadata/v1.metadata.json"), meta.to_string()).unwrap();
            std::fs::write(dir.join("metadata/version-hint.text"), "1").unwrap();
            Ok(None)
        })
        .unwrap();
        assert_eq!(held, Some(at));
        let start = json!({ "at": 7, "of": "log x" });
        assert_eq!(
            start_or_commit(&d, |_| Ok(Some(start.clone()))).unwrap(),
            Some(start.clone())
        );
        let _ = std::fs::remove_dir_all(&d);
        assert_eq!(start_or_commit(&d, |_| Ok(None)).unwrap(), None);
    }

    /// A rebuild with no commit yet (no metadata, or its first commit under way) is held for at
    /// where its first step wrote it starts. An adopted one holds nothing, a start left beside it
    /// or not. A start that is not a plain file saying `at` and `of` stops the prune, the
    /// rebuild named; one only staged (its step stopped as it wrote it) holds nothing.
    #[test]
    fn a_rebuild_with_no_commit_is_held_at_its_start() {
        let d = std::env::temp_dir().join(format!("ss-rebuild-start-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let table = d.join("t");
        let resync = table.join("resync");
        let spec = DatasetSpec::parse(&format!(
            "dataset: t\nsource: {{ log: {{ path: {} }} }}\ncolumns:\n  - {{ name: id, type: int64 }}\n\
             output: {{ format: iceberg, path: {} }}\n",
            d.join("log").display(),
            table.display()
        ))
        .unwrap();
        let start = json!({ "at": 7, "of": "log x" });
        assert!(rebuild_positions(&spec, false).unwrap().is_empty());
        let r1 = resync.join("r1");
        std::fs::create_dir_all(&r1).unwrap();
        std::fs::write(r1.join(REBUILD_START), start.to_string()).unwrap();
        let held = vec![(RebuildAt::Dir(r1.clone()), start.clone())];
        assert_eq!(rebuild_positions(&spec, false).unwrap(), held);
        // Its first commit under way: `metadata/` made, no table in it yet.
        std::fs::create_dir_all(r1.join("metadata")).unwrap();
        assert_eq!(rebuild_positions(&spec, false).unwrap(), held);
        // Adopted, its clean-up finished (its metadata gone, its record left).
        std::fs::remove_dir(r1.join("metadata")).unwrap();
        std::fs::write(r1.join(shapeshift_iceberg::ADOPTED_RECORD), b"{}").unwrap();
        assert!(rebuild_positions(&spec, false).unwrap().is_empty());

        let r2 = resync.join("r2");
        std::fs::create_dir_all(&r2).unwrap();
        std::fs::write(r2.join(REBUILD_START), br#"{"at":"soon","of":"log x"}"#).unwrap();
        let e = format!("{:#}", rebuild_positions(&spec, false).unwrap_err());
        assert!(e.contains("r2") && e.contains("says no position"), "{e}");
        std::fs::write(r2.join(REBUILD_START), b"not json").unwrap();
        let e = format!("{:#}", rebuild_positions(&spec, false).unwrap_err());
        assert!(e.contains("r2"), "{e}");
        #[cfg(unix)]
        {
            std::fs::remove_file(r2.join(REBUILD_START)).unwrap();
            let elsewhere = d.join("elsewhere.json");
            std::fs::write(&elsewhere, start.to_string()).unwrap();
            std::os::unix::fs::symlink(&elsewhere, r2.join(REBUILD_START)).unwrap();
            let e = format!("{:#}", rebuild_positions(&spec, false).unwrap_err());
            assert!(e.contains("not a plain file"), "{e}");
        }
        std::fs::remove_file(r2.join(REBUILD_START)).unwrap();
        std::fs::write(r2.join(format!("{REBUILD_START}.tmp")), b"{").unwrap();
        assert!(rebuild_positions(&spec, false).unwrap().is_empty());

        assert!(is_rebuild_start(REBUILD_START.as_ref()));
        assert!(is_rebuild_start(format!("{REBUILD_START}.tmp").as_ref()));
        assert!(is_rebuild_start(
            format!("{REBUILD_START}.0f3a9c.tmp").as_ref()
        ));
        assert!(!is_rebuild_start(format!("{REBUILD_START}..tmp").as_ref()));
        assert!(!is_rebuild_start(
            format!("{REBUILD_START}.a-b.tmp").as_ref()
        ));
        assert!(!is_rebuild_start("log-start.json.bak".as_ref()));
        assert!(!is_rebuild_start("log-start.jsonx".as_ref()));
        assert!(!is_rebuild_start("data".as_ref()));
        let _ = std::fs::remove_dir_all(&d);
    }

    /// A first step writes where it starts only where no start is: one there already (another
    /// first step's, which may be reading from it) is kept as it is, not moved on, and nothing
    /// staged is left beside it. Removed, the start goes with every staged copy of it.
    #[test]
    fn a_first_step_keeps_a_start_already_written() {
        let d = std::env::temp_dir().join(format!("ss-rebuild-keep-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let log = d.join("log");
        shapeshift_source_log::Log::create(&log).unwrap();
        let log = log.display().to_string();
        let mut outputs = vec![false];
        if cfg!(feature = "object_store") {
            outputs.push(true);
        }
        for in_store in outputs {
            let rebuild = d.join(format!("t/resync/r{}", in_store as u8));
            std::fs::create_dir_all(&rebuild).unwrap();
            let output = match in_store {
                true => format!("file://{}", rebuild.display()),
                false => rebuild.display().to_string(),
            };
            let spec = DatasetSpec::parse(&format!(
                "dataset: t\nsource: {{ log: {{ path: {log} }} }}\ncolumns:\n  - {{ name: id, type: int64 }}\n\
                 output: {{ format: iceberg, path: '{output}' }}\n",
            ))
            .unwrap();
            mark_rebuild_start(&spec, &log, false).unwrap();
            let start = rebuild.join(REBUILD_START);
            let first: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&start).unwrap()).unwrap();
            assert_eq!(first["at"], json!(0), "{output}: {first}");
            assert!(first["of"].as_str().unwrap().starts_with("log "), "{first}");

            let earlier = json!({ "at": 0, "of": first["of"], "by": "another first step" });
            std::fs::write(&start, earlier.to_string()).unwrap();
            mark_rebuild_start(&spec, &log, false).unwrap();
            assert_eq!(
                std::fs::read(&start).unwrap(),
                earlier.to_string().into_bytes(),
                "{output}: the start there is kept"
            );
            let beside: Vec<_> = std::fs::read_dir(&rebuild)
                .unwrap()
                .map(|e| e.unwrap().file_name())
                .collect();
            assert_eq!(
                beside,
                vec![std::ffi::OsString::from(REBUILD_START)],
                "{output}"
            );
        }

        let r = d.join("t/resync/r0");
        for staged in [
            format!("{REBUILD_START}.tmp"),
            format!("{REBUILD_START}.0f3a9c.tmp"),
        ] {
            std::fs::write(r.join(staged), b"{").unwrap();
        }
        std::fs::write(r.join("data"), b"kept").unwrap();
        remove_rebuild_start(&r);
        let left: Vec<_> = std::fs::read_dir(&r)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(left, vec![std::ffi::OsString::from("data")]);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// A start that holds nothing of the log (part-written, as a first step stopped as it wrote
    /// one in place on a disk without links leaves it; or another log's, one made again at the
    /// same path) is mended by the next first step: replaced, whole, by one at the log's first
    /// record, not at the head that step reads (which could let go of what a step that kept it
    /// reads). Mended, it reads as a start where the prune reads it, and is kept. On a disk and
    /// in a store alike.
    #[test]
    fn a_first_step_mends_a_start_that_holds_nothing_of_its_log() {
        let d = std::env::temp_dir().join(format!("ss-rebuild-mend-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let log_dir = d.join("log");
        let log = shapeshift_source_log::Log::create(&log_dir).unwrap();
        let spool = d.join("spool.jsonl");
        std::fs::write(&spool, "{\"n\":1}\n{\"n\":2}\n{\"n\":3}\n").unwrap();
        log.seal(&spool).unwrap().unwrap();
        let log_path = log_dir.display().to_string();
        let mut outputs = vec![false];
        if cfg!(feature = "object_store") {
            outputs.push(true);
        }
        for in_store in outputs {
            let rebuild = d.join(format!("t/resync/r{}", in_store as u8));
            std::fs::create_dir_all(&rebuild).unwrap();
            let output = match in_store {
                true => format!("file://{}", rebuild.display()),
                false => rebuild.display().to_string(),
            };
            let spec = DatasetSpec::parse(&format!(
                "dataset: t\nsource: {{ log: {{ path: {log_path} }} }}\ncolumns:\n  - {{ name: id, type: int64 }}\n\
                 output: {{ format: iceberg, path: '{output}' }}\n",
            ))
            .unwrap();
            let start = rebuild.join(REBUILD_START);
            mark_rebuild_start(&spec, &log_path, false).unwrap();
            let fresh: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&start).unwrap()).unwrap();
            assert_eq!(fresh["at"], json!(3), "{output}: at the head: {fresh}");

            let first = json!({ "at": 0, "of": fresh["of"] });
            let another = json!({ "at": 2, "of": "log another" }).to_string();
            for found in [
                &b""[..],
                b"{\"at\":",
                b"{\"at\":3,\"of\"",
                another.as_bytes(),
            ] {
                std::fs::write(&start, found).unwrap();
                mark_rebuild_start(&spec, &log_path, false).unwrap();
                let mended: serde_json::Value =
                    serde_json::from_slice(&std::fs::read(&start).unwrap()).unwrap();
                assert_eq!(
                    mended,
                    first,
                    "{output}: {:?} mended at the first record",
                    String::from_utf8_lossy(found)
                );
                assert_eq!(rebuild_start(&rebuild).unwrap(), Some(first.clone()));
                let beside: Vec<_> = std::fs::read_dir(&rebuild)
                    .unwrap()
                    .map(|e| e.unwrap().file_name())
                    .collect();
                assert_eq!(
                    beside,
                    vec![std::ffi::OsString::from(REBUILD_START)],
                    "{output}"
                );
            }
            // Mended, it is a start like any other: kept, not moved on to the head.
            mark_rebuild_start(&spec, &log_path, false).unwrap();
            assert_eq!(
                std::fs::read(&start).unwrap(),
                first.to_string().into_bytes(),
                "{output}"
            );
        }
        let _ = std::fs::remove_dir_all(&d);
    }

    /// A first step whose staged start is gone before it is linked into place (a step of the
    /// rebuild committed meanwhile, and the step after removed every start) stops before its
    /// source opens, nothing written: run again, it reads on from that commit. So does one whose
    /// start, there as it linked, is gone as it is read.
    #[test]
    fn a_first_step_whose_staged_start_is_gone_stops() {
        let d = std::env::temp_dir().join(format!("ss-rebuild-gone-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let tmp = d.join(format!("{REBUILD_START}.gone.tmp"));
        let path = d.join(REBUILD_START);
        let e = link_start(&d, &tmp, &path, r#"{"at":0,"of":"log x"}"#, "log x").unwrap_err();
        assert_eq!(e.kind(), std::io::ErrorKind::NotFound, "{e}");
        assert!(
            e.to_string()
                .contains("was removed before it was linked into place"),
            "{e}"
        );
        assert_eq!(std::fs::read_dir(&d).unwrap().count(), 0, "nothing written");

        // One whose start, found there as it linked its own, is gone as it is read (a commit
        // meanwhile, or the rebuild deleted) stops alike, writing nothing.
        let e = keep_or_mend_start(&d, "log x").unwrap_err();
        assert_eq!(e.kind(), std::io::ErrorKind::NotFound, "{e}");
        assert!(e.to_string().contains("was removed as it was read"), "{e}");
        assert_eq!(std::fs::read_dir(&d).unwrap().count(), 0, "nothing written");
        let _ = std::fs::remove_dir_all(&d);
    }

    /// A first step that stops as it stages its start (the disk full, say) leaves no staged copy
    /// beside the rebuild: one part-written is removed, and the error is the write's. One written
    /// whole is left for its link, which removes it.
    #[test]
    fn a_start_that_cannot_be_staged_leaves_no_copy() {
        use std::io::Write;
        let d = std::env::temp_dir().join(format!("ss-rebuild-stage-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let tmp = d.join(format!("{REBUILD_START}.stage.tmp"));
        let e = stage_start(&tmp, |f| {
            f.write_all(b"{\"at\":")?;
            Err(std::io::Error::other("no space left on the disk"))
        })
        .unwrap_err();
        assert!(e.to_string().contains("no space left"), "{e}");
        assert_eq!(std::fs::read_dir(&d).unwrap().count(), 0, "no staged copy");

        stage_start(&tmp, |f| f.write_all(br#"{"at":0,"of":"log x"}"#)).unwrap();
        assert_eq!(
            std::fs::read_to_string(&tmp).unwrap(),
            r#"{"at":0,"of":"log x"}"#
        );
        let _ = std::fs::remove_dir_all(&d);
    }

    /// A start is read as the prune reads it, on a disk as in a store: 64 KiB at most. One at the
    /// bound is read, and kept; one past it, which no first step writes, holds the prune back
    /// until the next first step, which mends it at the log's first record.
    #[test]
    fn a_start_past_64_kib_holds_the_prune_back_until_a_first_step_mends_it() {
        let d = std::env::temp_dir().join(format!("ss-rebuild-big-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let log_dir = d.join("log");
        let log = shapeshift_source_log::Log::create(&log_dir).unwrap();
        let spool = d.join("spool.jsonl");
        std::fs::write(&spool, "{\"n\":1}\n").unwrap();
        log.seal(&spool).unwrap().unwrap();
        let log_path = log_dir.display().to_string();
        let mut outputs = vec![false];
        if cfg!(feature = "object_store") {
            outputs.push(true);
        }
        for in_store in outputs {
            let table = d.join(format!("t{}", in_store as u8));
            let rebuild = table.join("resync").join("r");
            std::fs::create_dir_all(&rebuild).unwrap();
            let spec_at = |at: &std::path::Path| {
                let output = match in_store {
                    true => format!("file://{}", at.display()),
                    false => at.display().to_string(),
                };
                DatasetSpec::parse(&format!(
                    "dataset: t\nsource: {{ log: {{ path: {log_path} }} }}\ncolumns:\n  - {{ name: id, type: int64 }}\n\
                     output: {{ format: iceberg, path: '{output}' }}\n",
                ))
                .unwrap()
            };
            let (spec, table_spec) = (spec_at(&rebuild), spec_at(&table));
            let start = rebuild.join(REBUILD_START);
            mark_rebuild_start(&spec, &log_path, false).unwrap();
            let fresh: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&start).unwrap()).unwrap();
            let body = fresh.to_string();
            let padded = |n: usize| format!("{body}{}", " ".repeat(n - body.len())).into_bytes();
            std::fs::write(&start, padded(1 << 16)).unwrap();
            mark_rebuild_start(&spec, &log_path, false).unwrap();
            assert_eq!(
                std::fs::read(&start).unwrap(),
                padded(1 << 16),
                "{in_store}"
            );
            let held = rebuild_positions(&table_spec, false).unwrap();
            assert_eq!(held.len(), 1, "{in_store}: {held:?}");
            assert_eq!(held[0].1, fresh, "{in_store}");
            std::fs::write(&start, padded((1 << 16) + 1)).unwrap();
            let e = format!("{:#}", rebuild_positions(&table_spec, false).unwrap_err());
            assert!(
                e.contains("past the 65536") || e.contains("past the 64 KiB"),
                "{in_store}: {e}"
            );
            mark_rebuild_start(&spec, &log_path, false).unwrap();
            let first = json!({ "at": 0, "of": fresh["of"] });
            assert_ne!(
                fresh["at"], first["at"],
                "the head is past the first record"
            );
            assert_eq!(
                std::fs::read(&start).unwrap(),
                first.to_string().into_bytes(),
                "{in_store}: mended at the log's first record"
            );
            let held = rebuild_positions(&table_spec, false).unwrap();
            assert_eq!(held.len(), 1, "{in_store}: {held:?}");
            assert_eq!(held[0].1, first, "{in_store}");
        }
        let _ = std::fs::remove_dir_all(&d);
    }

    /// Past 10,000 directories under `resync/`, the walk stops, said: one not read may hold a
    /// rebuild. At the bound, it reads them all.
    #[test]
    fn a_prune_stops_past_ten_thousand_directories_under_resync() {
        let d = std::env::temp_dir().join(format!("ss-rebuild-many-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let table = d.join("t");
        let spec = DatasetSpec::parse(&format!(
            "dataset: t\nsource: {{ log: {{ path: {} }} }}\ncolumns:\n  - {{ name: id, type: int64 }}\n\
             output: {{ format: iceberg, path: {} }}\n",
            d.join("log").display(),
            table.display()
        ))
        .unwrap();
        let many = table.join("resync").join("many");
        std::fs::create_dir_all(&many).unwrap();
        // `many` itself, and 9,999 under it.
        for i in 0..9_999 {
            std::fs::create_dir(many.join(i.to_string())).unwrap();
        }
        assert!(rebuild_positions(&spec, false).unwrap().is_empty());
        std::fs::create_dir(many.join("one-more")).unwrap();
        let e = format!("{:#}", rebuild_positions(&spec, false).unwrap_err());
        assert!(e.contains("holds more than 10,000 directories"), "{e}");
        let _ = std::fs::remove_dir_all(&d);
    }
}
