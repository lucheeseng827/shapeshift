//! `shapeshift sync`: one bounded step of keeping a table level with a database table. A step
//! reads the next chunk of the table's **seed** (by its primary key) while chunks remain, and
//! drains the change feed the dataset's `source` follows, and commits both, with the seed's
//! position, the feed's and the state, in one snapshot. The table is the only memory: a step
//! keeps nothing between runs.
//!
//! A seed row goes in as Debezium writes a read of its own snapshot (`op: r`), so the preset
//! gives it the lowest version: a change to its key wins whichever arrives first, and a seed row
//! only fills a key no change has touched.

use std::path::PathBuf;

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use serde_json::{json, Value};

use shapeshift_core::DatasetSpec;

/// The snapshot summary keys a step records.
pub(crate) const SEED_KEY: &str = "shapeshift.sync.seed";
pub(crate) const STATE_KEY: &str = "shapeshift.sync.state";

#[derive(Parser)]
#[command(args_conflicts_with_subcommands = true)]
pub(crate) struct SyncArgs {
    #[command(subcommand)]
    pub what: Option<SyncWhat>,
    /// The dataset spec, with its `sync:` block, its feed (`source.kafka`) and its table.
    #[arg(short, long)]
    pub spec: Option<PathBuf>,
    /// Step a rebuild of the table at this directory instead of the table (a resync, SPEC
    /// §5c): a seed from the start and the same feed, kept under the table's
    /// directory (`<table>/resync/<name>`) so that `sync adopt` can make it the table.
    #[arg(long, value_name = "DIR")]
    pub into: Option<PathBuf>,
    /// Read the feed again from where the table stood at this snapshot (its id: a step's
    /// report names the snapshot it made, and the one before a step is where it began): for
    /// changes a step rejected, once the spec is fixed. Those the table applied are no newer
    /// than its rows and pass as stale, and a deleted key's tombstone refuses its older
    /// changes (SPEC §5c). The snapshot must be on the table's history, and its position at
    /// or before the table's.
    #[arg(long, value_name = "SNAPSHOT", conflicts_with = "into")]
    pub replay_from: Option<i64>,
    /// Read at most this many records of the feed this step (the seed's chunk is
    /// `sync.seed.chunk`).
    #[arg(long, value_name = "N")]
    pub max_records: Option<u64>,
    /// Stop reading the feed after this long (`30s`, `5m`).
    #[arg(long, value_name = "DURATION")]
    pub max_wait: Option<String>,
    /// Let the sources' credentials go over plain connections to another machine.
    #[arg(long)]
    pub insecure_source: bool,
    /// The only hosts the sources may reach (`host[:port]`, comma-separated).
    #[arg(long, value_name = "HOSTS", value_delimiter = ',')]
    pub source_hosts: Vec<String>,
    /// Let a REST catalog's credentials go over plain `http://` to another machine.
    #[arg(long)]
    pub insecure_catalog: bool,
    /// Print one JSON summary to stdout instead of the text report.
    #[arg(long)]
    pub summary_json: bool,
    /// On exit, write the step's numbers to this file in the Prometheus text format.
    #[arg(long, value_name = "PATH")]
    pub metrics_file: Option<PathBuf>,
}

#[derive(Subcommand)]
pub(crate) enum SyncWhat {
    /// Print the table's sync state, its seed and its feed's position, as the table records
    /// them. Changes nothing and reaches neither source.
    Status {
        #[arg(short, long)]
        spec: PathBuf,
        #[arg(long)]
        insecure_catalog: bool,
        #[arg(long)]
        summary_json: bool,
    },
    /// Read where the capture's replication slot (`sync.slot`) stands on the seed's server: the
    /// WAL it keeps, against the server's `max_slot_wal_keep_size`. Exit 1 when the slot is gone,
    /// lost, past the cap or past `--max-retained`, or not on a seed server that is a standby;
    /// 2 when it could not be read.
    Slot {
        #[arg(short, long)]
        spec: PathBuf,
        /// Exit 1 when the slot keeps more WAL than this (`10GiB`, `512M`).
        #[arg(long, value_name = "SIZE", value_parser = crate::parse_size)]
        max_retained: Option<u64>,
        /// Connect to another machine without TLS.
        #[arg(long)]
        insecure_source: bool,
        /// The only hosts it may connect to (`host` or `host:port`, comma-separated).
        #[arg(long, value_name = "HOSTS", value_delimiter = ',')]
        source_hosts: Vec<String>,
        #[arg(long)]
        summary_json: bool,
    },
    /// Make the table the rebuild at `--from` (made by `shapeshift sync --into`), in one
    /// snapshot: its rows, its feed's position, its seed and its tombstones become the table's.
    /// Refused unless the rebuild is `level`, its seed done and of the table's source, under the
    /// table's directory, and of its schema. Exit 75 when another writer committed meanwhile:
    /// pause the table's steps while it runs, and step the rebuild just before it.
    Adopt {
        #[arg(short, long)]
        spec: PathBuf,
        /// The rebuild: a directory under the table's (`<table>/resync/<name>`); for a table in
        /// an object store or a catalog, its URL (`<table's URL or location>/resync/<name>`).
        #[arg(long, value_name = "DIR")]
        from: PathBuf,
        /// Let a REST catalog's credentials go over plain `http://` to another machine.
        #[arg(long)]
        insecure_catalog: bool,
        #[arg(long)]
        summary_json: bool,
    },
    /// Compare the table with its source, by key and by a hash of each row as the spec shapes
    /// it: keys missing from the table, keys only it has, rows that differ. A difference counts
    /// once the table has applied what the source held when read (`--settle`), and only if a
    /// second read finds it again. Exit 1 on a confirmed finding; 2 when it could not verify.
    Verify(crate::verify::VerifyArgs),
}

/// The slot is gone, or past its cap or `--max-retained`: its report is printed, and there is
/// no error to add to it.
#[derive(Debug)]
pub(crate) struct SlotTrouble(pub String);

impl std::fmt::Display for SlotTrouble {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for SlotTrouble {}

/// `--into`'s rebuild, checked (and, on a disk, its directory made): under the table's `resync/`,
/// new or a rebuild's already, not being adopted. Returns the step's `--output`: the directory's
/// canonical path, or the rebuild's URL in a store (under a catalog's table's location, the
/// rebuild's table made there with the table's schema).
fn prepare_rebuild(
    spec: &std::path::Path,
    into: &std::path::Path,
    insecure_catalog: bool,
) -> Result<String> {
    let (table, feed, _) = resync_table(spec)?;
    no_catalog_to_trust(&table, insecure_catalog)?;
    match table {
        TableAt::Dir(table) => {
            let into = prepare_rebuild_dir(spec, &table, feed, into)?;
            // As it is, or refused: a path not UTF-8 would reach the step changed, a directory
            // these checks never saw.
            match into.to_str() {
                Some(output) => Ok(output.to_string()),
                None => bail!(
                    "--into {} is not a UTF-8 path: name the rebuild's directory in UTF-8",
                    into.display()
                ),
            }
        }
        TableAt::Store(table) => prepare_rebuild_in_store(spec, &table, into),
        TableAt::Catalog(cat) => prepare_rebuild_in_catalog(spec, &cat, insecure_catalog, into),
    }
}

/// `--insecure-catalog` given for a table in no catalog is refused, as `shape` refuses it for a
/// run that writes to none: before anything is made.
fn no_catalog_to_trust(table: &TableAt, insecure_catalog: bool) -> Result<()> {
    if insecure_catalog && !matches!(table, TableAt::Catalog(_)) {
        bail!(
            "--insecure-catalog lets a REST catalog's credentials go over plain http; this \
             table is in no catalog (`output.catalog` in the spec)"
        );
    }
    Ok(())
}

/// [`prepare_rebuild`] of a table on this machine's disk: the directory's canonical path.
fn prepare_rebuild_dir(
    spec: &std::path::Path,
    table: &std::path::Path,
    feed: &str,
    into: &std::path::Path,
) -> Result<PathBuf> {
    let resync = resync_dir(table)?;
    if !is_under(into, &resync) {
        bail!(
            "--into {} is not under the table's directory's `resync/` ({}){}: a rebuild is \
             made at `{}/<name>`, a directory of its own, so that `sync adopt` can make its \
             files the table's",
            into.display(),
            resync.display(),
            climbs_note(into),
            resync.display()
        );
    }
    // Over a log, a rebuild is made beside the others: the table's prune keeps what each has
    // yet to read (`prune_log`).
    if feed == "log" {
        if let Some(outer) = rebuild_holding(into, &resync)? {
            bail!(
                "--into {} lies inside the rebuild at {}: over a log, a rebuild is made beside \
                 the others under `resync/`, never inside one. Make it at `{}/<name>`",
                into.display(),
                outer.display(),
                resync.display()
            );
        }
    }
    // An adopted rebuild (its record there): its files are the table's, whatever else is there
    // (a table again, should a step stalled across the adoption have committed after it).
    let record = into.join(shapeshift_iceberg::ADOPTED_RECORD);
    if std::fs::symlink_metadata(&record).is_ok() {
        bail!(
            "--into {} was adopted into the table (its record {} is there): its files are the \
             table's. Rebuild at a new name",
            into.display(),
            record.display()
        );
    }
    // A directory with files and no table in it is not a rebuild: an adopted one's (its
    // files the table's now), or anything else. A new rebuild there would share it.
    // A table there is one with metadata that reads as one: a `metadata/` left empty (an
    // adoption's removal that stopped short) is none.
    // A first step's start ([`crate::REBUILD_START`]), written before it read anything (or
    // staged, the step stopped as it wrote it), is not a file of its own: that step is made again.
    let has_files = std::fs::read_dir(into).is_ok_and(|d| {
        d.flatten()
            .any(|e| !crate::is_rebuild_start(&e.file_name()))
    });
    let is_table = match shapeshift_iceberg::table_metadata_local(into) {
        Ok(found) => found.is_some(),
        // Metadata that cannot be read is not "no table": said as it is, nothing suggested.
        Err(e) => bail!(
            "--into {}: its table's metadata cannot be read ({e}). Look at it before stepping \
             or deleting it",
            into.display()
        ),
    };
    if has_files
        && !is_table
        && !into
            .join("metadata")
            .join(shapeshift_iceberg::ADOPTION_MARKER)
            .exists()
    {
        bail!(
            "--into {} holds files and no table: it is not a rebuild (an adopted one keeps \
             the table's files there). Rebuild at a new name; or, if it is a first step's \
             that stopped before its commit, and no `sync adopt` ever ran there, delete it",
            into.display()
        );
    }
    // A rebuild being adopted (its marker written): another step would race the adoption.
    if into
        .join("metadata")
        .join(shapeshift_iceberg::ADOPTION_MARKER)
        .exists()
    {
        bail!(
            "--into {} is being adopted (or its adoption stopped short): run `shapeshift sync \
             adopt --spec {} --from {}` to finish it, not another step",
            into.display(),
            spec.display(),
            into.display()
        );
    }
    // Made, and passed as its canonical path: the rebuild records its location as that, the
    // same form `sync adopt` compares (a link or a relative prefix resolved once, here).
    std::fs::create_dir_all(into)
        .with_context(|| format!("--into {} cannot be made", into.display()))?;
    let into = std::fs::canonicalize(into)
        .with_context(|| format!("--into {} cannot be resolved", into.display()))?;
    if !is_under(&into, &resync) {
        bail!(
            "--into {} is not under the table's directory's `resync/` ({}) once resolved",
            into.display(),
            resync.display()
        );
    }
    Ok(into)
}

/// The `shape` arguments a step runs with.
pub(crate) fn shape_args(a: &SyncArgs) -> Result<crate::ShapeArgs> {
    let Some(spec) = &a.spec else {
        bail!("`shapeshift sync` takes `--spec <file>`");
    };
    let mut argv: Vec<String> = vec!["shape".into(), "--spec".into(), spec.display().to_string()];
    if let Some(n) = a.max_records {
        argv.extend(["--max-records".into(), n.to_string()]);
    }
    if let Some(d) = &a.max_wait {
        argv.extend(["--max-wait".into(), d.clone()]);
    }
    if a.insecure_source {
        argv.push("--insecure-source".into());
    }
    if !a.source_hosts.is_empty() {
        argv.extend(["--source-hosts".into(), a.source_hosts.join(",")]);
    }
    if a.insecure_catalog {
        argv.push("--insecure-catalog".into());
    }
    if a.summary_json {
        argv.push("--summary-json".into());
    }
    if let Some(p) = &a.metrics_file {
        argv.extend(["--metrics-file".into(), p.display().to_string()]);
    }
    let mut args = crate::ShapeArgs::try_parse_from(argv)?;
    args.sync_step = true;
    args.replay_from = a.replay_from;
    // The rebuild's directory made once the step's arguments are known good: a refusal before
    // leaves none behind.
    if let Some(into) = &a.into {
        args.output = Some(prepare_rebuild(spec, into, a.insecure_catalog)?);
        args.rebuild = true;
    }
    Ok(args)
}

/// The primary key a seed's position is of: its columns in order, and each one's type and
/// collation (as `shapeshift_source_postgres::SeedKey` reads them).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SeedKey {
    pub columns: Vec<String>,
    pub types: Vec<String>,
}

/// The seed as a table records it ([`SEED_KEY`]): which table, where the next chunk starts,
/// whether it is done, and the rows read so far.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SeedState {
    /// The table read: `{system, database, table}` (see
    /// `shapeshift_source_postgres::SeedIdentity`).
    pub of: Value,
    pub after: Option<Vec<String>>,
    /// The primary key `after` is a position of: its columns in order, and each one's type and
    /// collation (`key` and `key_types` in the table's record).
    pub key: Option<SeedKey>,
    pub done: bool,
    pub rows: u64,
    /// The lowest WAL position (Debezium's `source.lsn`) of a change the table has read from
    /// its feed: the capture started at or before it. A seed read from a standby waits until
    /// the standby has replayed past it (SPEC §5c). `None` until a change is read.
    pub from_lsn: Option<u64>,
    /// The GTID (Debezium for MySQL's `source.gtid`) of the first change the table read from
    /// its feed: the capture started at or before its transaction. A MySQL seed from a replica
    /// waits until the replica has applied every transaction of its source through it (SPEC
    /// §5c). `None` until a change with one is read (a capture without `gtid_mode` has none).
    pub from_gtid: Option<String>,
}

impl SeedState {
    /// With the changes a step read, whose lowest WAL position was `lsn`: the lower of it and
    /// what the table had.
    pub(crate) fn note_lsn(&mut self, lsn: Option<u64>) {
        self.from_lsn = match (self.from_lsn, lsn) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
    }

    /// With the first GTID of the changes a step read: kept where the table had none. The
    /// feed's order makes the first the earliest; a later one taken for it would make a seed
    /// wait for a later point, never read a replica sooner.
    pub(crate) fn note_gtid(&mut self, gtid: Option<String>) {
        if self.from_gtid.is_none() {
            self.from_gtid = gtid;
        }
    }

    pub(crate) fn to_json(&self) -> Value {
        json!({
            "of": self.of, "after": self.after,
            "key": self.key.as_ref().map(|k| &k.columns),
            "key_types": self.key.as_ref().map(|k| &k.types),
            "done": self.done, "rows": self.rows, "from_lsn": self.from_lsn,
            "from_gtid": self.from_gtid,
        })
    }

    fn from_json(v: &Value) -> Option<SeedState> {
        Some(SeedState {
            of: Some(v["of"].clone()).filter(Value::is_object)?,
            after: match &v["after"] {
                Value::Null => None,
                a => Some(
                    a.as_array()?
                        .iter()
                        .map(|k| k.as_str().map(str::to_string))
                        .collect::<Option<_>>()?,
                ),
            },
            // A key without its types reads as none: a position of it is refused, as it could
            // compare otherwise than it was read.
            key: {
                let strings = |k: &Value| -> Option<Vec<String>> {
                    k.as_array()?
                        .iter()
                        .map(|c| c.as_str().map(str::to_string))
                        .collect()
                };
                match (strings(&v["key"]), strings(&v["key_types"])) {
                    (Some(columns), Some(types)) if columns.len() == types.len() => {
                        Some(SeedKey { columns, types })
                    }
                    _ => None,
                }
            },
            done: v["done"].as_bool()?,
            rows: v["rows"].as_u64()?,
            // Recorded since the replica check: a seed of an earlier build has none yet.
            from_lsn: v["from_lsn"].as_u64(),
            // Recorded since the MySQL replica's GTID check.
            from_gtid: v["from_gtid"].as_str().map(str::to_string),
        })
    }
}

/// The table a recorded seed read, as a person reads it.
fn seed_of(of: &Value) -> String {
    let field = |k: &str| of[k].as_str().unwrap_or("?").to_string();
    match of["system"].as_str() {
        Some("mysql") => format!(
            "`{}` of MySQL database `{}`",
            field("table"),
            field("database")
        ),
        Some(sys) => format!(
            "`{}` of database `{}` (server {sys})",
            field("table"),
            field("database")
        ),
        None => format!("`{}` of database `{}`", field("table"), field("database")),
    }
}

/// The table's recorded seed, read from its metadata.
pub(crate) fn recorded_seed(meta: Option<&Value>) -> Result<Option<SeedState>> {
    let Some(raw) = meta.and_then(|m| shapeshift_iceberg::table_sync_value(m, SEED_KEY)) else {
        return Ok(None);
    };
    let v: Value = serde_json::from_str(&raw).map_err(|_| {
        anyhow::anyhow!("the table records its seed ({SEED_KEY}) as {raw:?}, which is not JSON")
    })?;
    SeedState::from_json(&v).map(Some).ok_or_else(|| {
        anyhow::anyhow!(
            "the table records its seed ({SEED_KEY}) as {v}, which this build cannot read"
        )
    })
}

/// What a step read of its seed: the rows (as `op: r` records), and the seed after them.
pub(crate) struct SeedStep {
    pub records: Vec<Value>,
    pub read: u64,
    pub after: SeedState,
    /// The seed's state moved (rows read, or its end found).
    pub changed: bool,
    /// Why it read no chunk this step though chunks remain: a standby behind the capture's
    /// start. The step reads its feed all the same.
    pub waiting: Option<String>,
}

/// A WAL position as Postgres writes one (`0/16B3748`).
#[cfg_attr(not(feature = "postgres"), allow(dead_code))]
pub(crate) fn lsn_text(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xffff_ffff)
}

/// A seed row as Debezium writes a read of its snapshot: `op: r`, the row as `after`, and a
/// source block whose position is the lowest (the preset gives a seed row the lowest version
/// whatever it says).
#[cfg(feature = "postgres")]
pub(crate) fn as_seed_record(row: Value, table: &str, now_ms: i64) -> Value {
    json!({
        "op": "r",
        "before": null,
        "after": row,
        "source": { "lsn": 0, "ts_ms": now_ms, "snapshot": "shapeshift", "table": table },
        "ts_ms": now_ms,
    })
}

/// The table's recorded seed, or a fresh one of `of` (the seed now read, `named` as a person
/// reads it). A recorded seed of another table (`same` says whether it is this one) is refused:
/// seeding on from it would mix two tables in one.
#[cfg(any(feature = "postgres", feature = "mysql"))]
fn prior_seed(
    meta: Option<&Value>,
    of: &Value,
    named: &str,
    same: impl Fn(&Value) -> bool,
) -> Result<SeedState> {
    match recorded_seed(meta)? {
        Some(p) if !same(&p.of) => bail!(
            "the table's seed was read from {}, and this spec seeds from {named}: seeding on from \
             there would mix two tables. Sync this source into a table of its own",
            seed_of(&p.of)
        ),
        Some(p) => Ok(p),
        None => Ok(SeedState {
            of: of.clone(),
            after: None,
            key: None,
            done: false,
            rows: 0,
            from_lsn: None,
            from_gtid: None,
        }),
    }
}

/// Read the step's seed chunk, if any remains, from the seed's database.
pub(crate) fn seed_step(
    spec: &DatasetSpec,
    meta: Option<&Value>,
    insecure: bool,
    hosts: &[String],
) -> Result<SeedStep> {
    let sync = spec.sync.as_ref().expect("a sync step's spec has `sync:`");
    if sync.seed.mysql.is_some() {
        mysql_seed_step(spec, meta, insecure, hosts)
    } else {
        postgres_seed_step(spec, meta, insecure, hosts)
    }
}

/// A Postgres seed's step (`sync.seed.postgres`).
#[cfg(feature = "postgres")]
fn postgres_seed_step(
    spec: &DatasetSpec,
    meta: Option<&Value>,
    insecure: bool,
    hosts: &[String],
) -> Result<SeedStep> {
    let sync = spec.sync.as_ref().expect("a sync step's spec has `sync:`");
    let pg = sync
        .seed
        .postgres
        .as_ref()
        .expect("validated: `sync.seed.postgres`");
    let source = shapeshift_source_postgres::PostgresSource::new(
        pg,
        shapeshift_source_postgres::PostgresOptions {
            insecure,
            hosts: hosts.to_vec(),
        },
    )?;
    let identity = source.seed_identity()?;
    let of = identity.to_json();
    // A MySQL seed's record is never a Postgres table's, whatever its names.
    let prior = prior_seed(meta, &of, &identity.to_string(), |theirs| {
        theirs["system"].as_str() != Some("mysql")
            && shapeshift_source_postgres::SeedIdentity::from_json(theirs)
                .is_some_and(|t| t.same_table(&identity))
    })?;
    if prior.done {
        return Ok(SeedStep {
            records: Vec::new(),
            read: 0,
            after: prior,
            changed: false,
            waiting: None,
        });
    }
    let was = prior
        .key
        .as_ref()
        .map(|k| shapeshift_source_postgres::SeedKey {
            columns: k.columns.clone(),
            types: k.types.clone(),
        });
    // From a standby, only once it has replayed past where the capture started: a row read
    // from it before then could be older than every change the feed holds for it.
    let chunk = match source.seed_chunk_past(
        prior.after.as_deref(),
        was.as_ref(),
        sync.chunk(),
        prior.from_lsn,
    )? {
        shapeshift_source_postgres::Seeded::Chunk(c) => c,
        shapeshift_source_postgres::Seeded::Waiting { replayed } => {
            let why = match prior.from_lsn {
                None => format!(
                    "the seed reads a standby (replayed to {}), and waits for the table's first \
                     change from its feed, whose position the standby must pass: where the \
                     capture started is not known before it",
                    lsn_text(replayed)
                ),
                Some(from) => format!(
                    "the seed reads a standby that has replayed to {}, behind the feed's first \
                     change at {}: it waits until the standby passes it",
                    lsn_text(replayed),
                    lsn_text(from)
                ),
            };
            return Ok(SeedStep {
                records: Vec::new(),
                read: 0,
                after: SeedState { of, ..prior },
                changed: false,
                waiting: Some(why),
            });
        }
    };
    let now_ms = shapeshift_iceberg::snapshot_timestamp_ms();
    let table = pg.table.clone().unwrap_or_default();
    let read = chunk.rows.len() as u64;
    let after = SeedState {
        of,
        key: Some(SeedKey {
            columns: chunk.key.columns,
            types: chunk.key.types,
        }),
        after: chunk.last.or(prior.after),
        done: chunk.done,
        rows: prior.rows + read,
        from_lsn: prior.from_lsn,
        from_gtid: prior.from_gtid,
    };
    Ok(SeedStep {
        records: chunk
            .rows
            .into_iter()
            .map(|r| as_seed_record(r, &table, now_ms))
            .collect(),
        read,
        changed: read > 0 || after.done,
        after,
        waiting: None,
    })
}

#[cfg(not(feature = "postgres"))]
fn postgres_seed_step(
    _spec: &DatasetSpec,
    _meta: Option<&Value>,
    _insecure: bool,
    _hosts: &[String],
) -> Result<SeedStep> {
    bail!(
        "`shapeshift sync` seeds from Postgres here, which needs a build with \
         `--features postgres`"
    )
}

/// A seed row of MySQL as Debezium writes a read of its snapshot: `op: r`, the row as `after`,
/// and a source block at the lowest binlog position (the preset gives a seed row the lowest
/// version whatever it says), naming its database and table apart, as Debezium does.
#[cfg(feature = "mysql")]
pub(crate) fn as_mysql_seed_record(
    row: Value,
    of: &shapeshift_source_mysql::SeedIdentity,
    now_ms: i64,
) -> Value {
    json!({
        "op": "r",
        "before": null,
        "after": row,
        "source": {
            "file": "", "pos": 0, "row": 0, "ts_ms": now_ms, "snapshot": "shapeshift",
            "db": of.database, "table": of.name(),
        },
        "ts_ms": now_ms,
    })
}

/// A MySQL seed's step (`sync.seed.mysql`): the table read by its primary key, a chunk at a
/// time. A server that looks like a replica is read only with `seed.from_replica`: how far it
/// has applied is not checked against where the capture started (rule 5.4 is Postgres's so
/// far), so its user says so.
#[cfg(feature = "mysql")]
fn mysql_seed_step(
    spec: &DatasetSpec,
    meta: Option<&Value>,
    insecure: bool,
    hosts: &[String],
) -> Result<SeedStep> {
    let sync = spec.sync.as_ref().expect("a sync step's spec has `sync:`");
    let my = sync
        .seed
        .mysql
        .as_ref()
        .expect("validated: `sync.seed.mysql`");
    let source = shapeshift_source_mysql::MysqlSource::new(
        my,
        shapeshift_source_mysql::MysqlOptions {
            insecure,
            hosts: hosts.to_vec(),
        },
    )?;
    let identity = source.seed_identity()?;
    let of = identity.to_json();
    let prior = prior_seed(meta, &of, &identity.to_string(), |theirs| {
        shapeshift_source_mysql::SeedIdentity::from_json(theirs)
            .is_some_and(|t| t.same_table(&identity))
    })?;
    if prior.done {
        return Ok(SeedStep {
            records: Vec::new(),
            read: 0,
            after: prior,
            changed: false,
            waiting: None,
        });
    }
    let was = prior
        .key
        .as_ref()
        .map(|k| shapeshift_source_mysql::SeedKey {
            columns: k.columns.clone(),
            types: k.types.clone(),
        });
    let held = |why: String| {
        Ok(SeedStep {
            records: Vec::new(),
            read: 0,
            after: SeedState {
                of: of.clone(),
                ..prior.clone()
            },
            changed: false,
            waiting: Some(why),
        })
    };
    let chunk = match source.seed_chunk_checked(
        prior.after.as_deref(),
        was.as_ref(),
        sync.chunk(),
        sync.seed.from_replica,
        prior.from_gtid.as_deref(),
    )? {
        shapeshift_source_mysql::Seeded::Chunk(c) => c,
        shapeshift_source_mysql::Seeded::Behind { why, through } => {
            return held(format!(
                "the seed's server is a replica ({why}) that has not applied every transaction of \
                 the capture's source through its first change ({through}): read before then, a \
                 row could be older than any change the feed holds. It waits until it has. A \
                 replica that will never hold the whole set (made from a copy whose `gtid_purged` \
                 left out the source's earliest transactions, say) waits for ever: seed from the \
                 primary, or set `sync.seed.from_replica: true` once you have checked the \
                 replica is past where the capture started"
            ));
        }
        shapeshift_source_mysql::Seeded::Replica { why, unchecked } => {
            use shapeshift_source_mysql::Unchecked;
            let until = match unchecked {
                Unchecked::NoGtid => "the table has read no change with a GTID (Debezium's \
                     `source.gtid`). With `gtid_mode` ON, the feed's first change gives one, and \
                     the seed waits for it; a capture without `gtid_mode` gives none, and the seed \
                     waits until `sync.seed.from_replica: true` says it may read the replica"
                    .to_string(),
                Unchecked::Malformed(gtid) => format!(
                    "the GTID the table recorded of its first change ({gtid:?}) is not a MySQL \
                     GTID (`uuid:N` or `uuid:tag:N`; a MariaDB GTID is not), and the seed waits \
                     until `sync.seed.from_replica: true` says it may read the replica"
                ),
                Unchecked::NoGtidSubset => "the server cannot compare GTIDs (no `GTID_SUBSET`, \
                     as MariaDB), and the seed waits until `sync.seed.from_replica: true` says it \
                     may read the replica"
                    .to_string(),
                Unchecked::Unordered(how) => format!(
                    "{how}, so its holding the capture's first transaction does not say it holds \
                     every earlier one (of another tag, or none). The seed waits until the \
                     replica keeps its source's order (`replica_preserve_commit_order` ON, \
                     applied when its replication starts again) or `sync.seed.from_replica: \
                     true` says it may read it"
                ),
            };
            return held(format!(
                "the seed's server looks like a replica ({why}), and it cannot be checked against \
                 where the capture started: {until}. Seed from the primary, or set \
                 `from_replica` once the replica is past where the capture started"
            ));
        }
    };
    let now_ms = shapeshift_iceberg::snapshot_timestamp_ms();
    let read = chunk.rows.len() as u64;
    let after = SeedState {
        of,
        key: Some(SeedKey {
            columns: chunk.key.columns,
            types: chunk.key.types,
        }),
        after: chunk.last.or(prior.after),
        done: chunk.done,
        rows: prior.rows + read,
        from_lsn: prior.from_lsn,
        from_gtid: prior.from_gtid,
    };
    Ok(SeedStep {
        records: chunk
            .rows
            .into_iter()
            .map(|r| as_mysql_seed_record(r, &identity, now_ms))
            .collect(),
        read,
        changed: read > 0 || after.done,
        after,
        waiting: None,
    })
}

#[cfg(not(feature = "mysql"))]
fn mysql_seed_step(
    _spec: &DatasetSpec,
    _meta: Option<&Value>,
    _insecure: bool,
    _hosts: &[String],
) -> Result<SeedStep> {
    bail!("`shapeshift sync` seeds from MySQL here, which needs a build with `--features mysql`")
}

/// Under `sync:`, a delete's tombstone lasts at least as long as the feed keeps a change
/// (`kept_ms`, as `kept_by` sets it): a change read again within that time (`--replay-from`, or
/// a capture that sends it again) is then refused by its key's tombstone, never a deleted row
/// brought back. A feed that keeps its changes for good (`None`) is held to nothing: no duration
/// covers it, and a replay from further back than the tombstones shows a row deleted since until
/// the replay reaches its delete again (SPEC §5c).
pub(crate) fn tombstones_cover(
    spec: &DatasetSpec,
    kept_ms: Option<i64>,
    kept_by: &str,
) -> Result<()> {
    let (Some(_), Some(kept)) = (&spec.sync, kept_ms) else {
        return Ok(());
    };
    let tombstones = match &spec.changes {
        Some(c) => c.retention_ms().map_err(anyhow::Error::from)?,
        None => return Ok(()),
    };
    if tombstones >= kept {
        return Ok(());
    }
    // The least that covers it, as a duration the spec takes: whole hours, rounded up.
    let hours = (kept + 3_599_999) / 3_600_000;
    let least = if hours % 24 == 0 {
        format!("{}d", hours / 24)
    } else {
        format!("{hours}h")
    };
    let said = |ms: i64| shapeshift_core::follow::duration(ms as f64 / 1000.0);
    bail!(
        "`changes.tombstone_retention` is {}, and the feed keeps a change for {} ({kept_by}): a \
         change read again within that time (`sync --replay-from`, or a capture sending it again) \
         for a key deleted more than {} before would bring the deleted row back. Set \
         `changes.tombstone_retention: {least}` or longer, or keep the feed's changes for less \
         (SPEC §5c)",
        said(tombstones),
        said(kept),
        said(tombstones)
    )
}

/// A replay's start (`then`, snapshot `snapshot`'s position) is at or before the table's
/// (`now`): one past it would skip what lies between, a hole no step fills. A topic's is
/// compared partition by partition, a log's by its record's number.
#[cfg(any(feature = "kafka", feature = "log"))]
pub(crate) fn replay_not_past(
    snapshot: i64,
    then: Option<&shapeshift_core::Position>,
    now: Option<&shapeshift_core::Position>,
) -> Result<()> {
    use shapeshift_core::Position;
    let Some(then) = then else {
        bail!(
            "snapshot {snapshot} records no position of this feed: the table did not follow it \
             yet. Replay from a later snapshot"
        );
    };
    let Some(now) = now else {
        bail!("the table records no position of this feed now, so no replay can start before it");
    };
    let past = || {
        anyhow::anyhow!(
            "snapshot {snapshot}'s position ({}) is past the table's ({}): reading from there \
             would skip what lies between. A replay starts at or before where the table is",
            then.to_json(),
            now.to_json()
        )
    };
    let offsets = |v: &Value| -> Option<std::collections::BTreeMap<String, i64>> {
        v.get("offsets")
            .unwrap_or(v)
            .as_object()?
            .iter()
            .map(|(p, o)| Some((p.clone(), o.as_i64()?)))
            .collect()
    };
    match (then, now) {
        (Position::At(a), Position::At(b)) => match (a.as_u64(), b.as_u64()) {
            // A log's: the next record's number.
            (Some(a), Some(b)) => (a <= b).then_some(()).ok_or_else(past),
            // A topic's: each partition's next offset. A partition the table holds now and
            // the snapshot did not is read from its start, which is before.
            _ => match (offsets(a), offsets(b)) {
                (Some(a), Some(b)) => a
                    .iter()
                    .all(|(p, o)| b.get(p).is_some_and(|n| o <= n))
                    .then_some(())
                    .ok_or_else(past),
                _ => bail!(
                    "snapshot {snapshot}'s position ({}) and the table's ({}) cannot be compared",
                    then.to_json(),
                    now.to_json()
                ),
            },
        },
        _ => bail!(
            "snapshot {snapshot}'s position ({}) and the table's ({}) cannot be compared",
            then.to_json(),
            now.to_json()
        ),
    }
}

/// [`tombstones_cover`] for a step's feed, once its head is read: a topic's `retention.ms`. (A
/// log's `retain` is the spec's, checked before the step reads.)
pub(crate) fn feed_tombstones_cover(
    spec: &DatasetSpec,
    follow: Option<&shapeshift_core::FollowReport>,
) -> Result<()> {
    match (follow, &spec.source.kafka) {
        (Some(f), Some(_)) => tombstones_cover(spec, f.retention_ms, "the topic's `retention.ms`"),
        _ => Ok(()),
    }
}

/// The table's state after a step: `seeding` while seed chunks remain; then `level` when the
/// step applied every change its feed held (or, with `sync.level_within`, the lag left is within
/// it) and rejected none, and `catching-up` otherwise.
pub(crate) fn state_of(
    seed_done: bool,
    follow: Option<&shapeshift_core::FollowReport>,
    level_within_ms: Option<i64>,
    rejected: u64,
) -> &'static str {
    if !seed_done {
        return "seeding";
    }
    match (follow, level_within_ms) {
        (Some(f), Some(w)) if rejected == 0 => {
            if f.state == "level" || f.lag_seconds.is_some_and(|l| l * 1000.0 <= w as f64) {
                "level"
            } else {
                "catching-up"
            }
        }
        (Some(f), _) => f.state,
        (None, _) => "catching-up",
    }
}

/// The summary properties a step records.
pub(crate) fn properties(seed: &SeedState, state: &str) -> Vec<(String, String)> {
    vec![
        (SEED_KEY.to_string(), seed.to_json().to_string()),
        (STATE_KEY.to_string(), state.to_string()),
    ]
}

/// `sync status`: what the table records, printed.
pub(crate) fn status(
    spec_path: &PathBuf,
    insecure_catalog: bool,
    summary_json: bool,
) -> Result<()> {
    let text = std::fs::read_to_string(spec_path)
        .map_err(|e| anyhow::anyhow!("reading {}: {e}", spec_path.display()))?;
    let spec = DatasetSpec::decode(&text)?;
    spec.validate()?;
    let meta = crate::table_metadata(&spec, insecure_catalog)?;
    let seed = recorded_seed(meta.as_ref())?;
    let state = meta
        .as_ref()
        .and_then(|m| shapeshift_iceberg::table_sync_value(m, STATE_KEY));
    let follow = meta
        .as_ref()
        .map(|m| shapeshift_iceberg::table_source_position(m, spec.feed_kind()))
        .transpose()?
        .flatten();
    let committed = meta.as_ref().and_then(|m| {
        let id = m["current-snapshot-id"].as_i64()?;
        m["snapshots"]
            .as_array()?
            .iter()
            .find(|s| s["snapshot-id"].as_i64() == Some(id))?["timestamp-ms"]
            .as_i64()
    });
    // A table in a catalog by its name there (the catalog's URI is not repeated: it may carry
    // credentials), any other by its path or URL.
    let table = spec
        .output
        .catalog
        .as_ref()
        .map_or(spec.output.path.as_str(), |c| c.table.as_str());
    let doc = json!({
        "summary_version": crate::SUMMARY_VERSION,
        "command": "sync status",
        "dataset": spec.dataset,
        "table": table,
        "exists": meta.is_some(),
        "state": state,
        "seed": seed.as_ref().map(|s| json!({ "rows": s.rows, "remaining": !s.done, "of": s.of })),
        "follow": { "position": follow },
        "committed_at_ms": committed,
    });
    if summary_json {
        println!("{doc}");
        return Ok(());
    }
    if meta.is_none() {
        println!(
            "{}: no table yet at {table}: the first `shapeshift sync` seeds it",
            spec.dataset
        );
        return Ok(());
    }
    println!(
        "{}: {}",
        spec.dataset,
        state.as_deref().unwrap_or("no sync step has committed yet")
    );
    match &seed {
        Some(s) if s.done => println!("  seed: done, {} row(s) from {}", s.rows, seed_of(&s.of)),
        Some(s) => println!(
            "  seed: {} row(s) so far from {}, more to read",
            s.rows,
            seed_of(&s.of)
        ),
        None => println!("  seed: not begun"),
    }
    match &follow {
        Some(p) => println!("  feed: at {}", p.get("at").unwrap_or(p)),
        None => println!("  feed: no position yet"),
    }
    Ok(())
}

/// `sync slot`: the capture's slot on the seed's server, read and printed.
#[cfg(feature = "postgres")]
pub(crate) fn slot(
    spec_path: &PathBuf,
    max_retained: Option<u64>,
    access: &crate::SourceAccess,
    summary_json: bool,
) -> Result<()> {
    let text = std::fs::read_to_string(spec_path)
        .map_err(|e| anyhow::anyhow!("reading {}: {e}", spec_path.display()))?;
    let spec = DatasetSpec::decode(&text)?;
    spec.validate()?;
    let Some(sync) = &spec.sync else {
        bail!("the spec keeps no table level (`sync:`): there is no capture slot to read");
    };
    let Some(slot) = &sync.slot else {
        bail!(
            "the spec names no slot: give `sync.slot.name`, the replication slot the capture reads \
             (Debezium's `slot.name`)"
        );
    };
    let Some(pg) = sync.seed.postgres.as_ref() else {
        bail!(
            "a replication slot is read on the Postgres server the table seeds from \
             (`sync.seed.postgres`); a MySQL capture has none"
        );
    };
    let source = shapeshift_source_postgres::PostgresSource::new(
        pg,
        shapeshift_source_postgres::PostgresOptions {
            insecure: access.insecure,
            hosts: access.hosts.clone(),
        },
    )?;
    let state = source.slot(&slot.name, shapeshift_source_postgres::SLOT_TIMEOUT)?;
    let trouble = slot_trouble(&state, max_retained);
    if summary_json {
        let mut doc = json!({
            "summary_version": crate::SUMMARY_VERSION,
            "command": "sync slot",
            "dataset": spec.dataset,
            "ok": trouble.is_none(),
            "slot": crate::slot_state_json(&state),
        });
        if let Some(t) = &trouble {
            doc["trouble"] = Value::from(t.as_str());
        }
        println!("{doc}");
    } else {
        match &state.slot {
            Some(r) => {
                // A lost slot keeps nothing, and has no size left: the server says neither.
                let kept = match (r.wal_status.as_deref(), r.retained_bytes) {
                    (Some("lost"), _) | (_, None) => "keeps none of the WAL it needs".to_string(),
                    (_, Some(b)) => format!(
                        "keeps {} of WAL{}",
                        crate::human_bytes(b),
                        match r.safe_wal_size_bytes {
                            Some(n) if n > 0 =>
                                format!(", {} more before it is lost", crate::human_bytes(n as u64)),
                            Some(_) => ", none more before it is lost".into(),
                            None => ", with no cap (`max_slot_wal_keep_size = -1`)".into(),
                        }
                    ),
                };
                println!(
                    "slot `{}`: {}, {}, {}; {kept}",
                    state.name,
                    r.kind,
                    if r.active {
                        "active"
                    } else {
                        "no reader attached"
                    },
                    r.wal_status.as_deref().unwrap_or("status unknown"),
                );
                if let Some(u) = r.unconfirmed_bytes {
                    println!("  its reader has yet to confirm {}", crate::human_bytes(u));
                }
            }
            None => println!("slot `{}`: not on the server", state.name),
        }
        if let Some(t) = &trouble {
            eprintln!("{t}");
        }
    }
    match trouble {
        Some(t) => Err(SlotTrouble(t).into()),
        None => Ok(()),
    }
}

/// A build without Postgres reads no slot.
#[cfg(not(feature = "postgres"))]
pub(crate) fn slot(
    _spec_path: &PathBuf,
    _max_retained: Option<u64>,
    _access: &crate::SourceAccess,
    _summary_json: bool,
) -> Result<()> {
    bail!("`sync slot` reads Postgres: build with `--features postgres`")
}

/// What is wrong with a slot, if anything ([`shapeshift_core::slot_finding`]): any finding is
/// `sync slot`'s exit 1.
#[cfg(feature = "postgres")]
pub(crate) fn slot_trouble(
    state: &shapeshift_source_postgres::SlotState,
    max_retained: Option<u64>,
) -> Option<String> {
    shapeshift_core::slot_finding(
        &crate::slot_state_json(state),
        max_retained.map(|m| (m, "--max-retained")),
    )
    .map(|(_, message)| message)
}

#[cfg(all(test, feature = "postgres"))]
mod slot_tests {
    use super::slot_trouble;
    use shapeshift_source_postgres::{SlotReading, SlotState};

    fn reading(status: &str, kept: Option<u64>) -> SlotReading {
        SlotReading {
            kind: "logical".into(),
            active: true,
            wal_status: Some(status.into()),
            retained_bytes: kept,
            unconfirmed_bytes: kept,
            safe_wal_size_bytes: None,
            confirmed_lsn: None,
        }
    }

    fn state(standby: bool, slot: Option<SlotReading>) -> SlotState {
        SlotState {
            name: "debezium".into(),
            standby,
            slot,
        }
    }

    #[test]
    fn a_slot_gone_lost_or_past_its_cap_is_a_finding_and_a_reserved_one_is_not() {
        let mib = 1 << 20;
        let ok = state(false, Some(reading("reserved", Some(5 * mib))));
        assert_eq!(slot_trouble(&ok, None), None);
        assert_eq!(slot_trouble(&ok, Some(10 * mib)), None);
        // `extended`: past `wal_keep_size`, still kept: no finding of its own.
        let extended = state(false, Some(reading("extended", Some(5 * mib))));
        assert_eq!(slot_trouble(&extended, None), None);
        let over = slot_trouble(&ok, Some(mib)).unwrap();
        assert!(over.contains("past --max-retained 1.0 MiB"), "{over}");
        let unreserved = state(false, Some(reading("unreserved", Some(90 * mib))));
        assert!(slot_trouble(&unreserved, None)
            .unwrap()
            .contains("max_slot_wal_keep_size"));
        let lost = state(false, Some(reading("lost", None)));
        assert!(slot_trouble(&lost, None).unwrap().contains("resync"));
        let gone = slot_trouble(&state(false, None), None).unwrap();
        assert!(
            gone.contains("dropped") && gone.contains("resync"),
            "{gone}"
        );
        // On a standby, its own slots: the capture's is on the primary, not gone.
        let standby = slot_trouble(&state(true, None), None).unwrap();
        assert!(
            standby.contains("on the primary") && !standby.contains("resync"),
            "{standby}"
        );
    }
}

/// Where a resynced table is: a directory on this machine, a URL in an object store (as the
/// spec writes it, with no trailing `/`), or a table in a REST catalog (its rebuild under the
/// location the catalog gives it).
enum TableAt {
    Dir(PathBuf),
    Store(String),
    Catalog(shapeshift_core::CatalogSpec),
}

/// The spec's table for a resync (`--into` and `adopt`), the kind of feed its sync follows
/// (`kafka` or `log`), and its log's path.
fn resync_table(spec_path: &std::path::Path) -> Result<(TableAt, &'static str, Option<String>)> {
    let text = std::fs::read_to_string(spec_path)
        .map_err(|e| anyhow::anyhow!("reading {}: {e}", spec_path.display()))?;
    let spec = DatasetSpec::decode(&text)?;
    spec.validate()?;
    if spec.sync.is_none() {
        bail!("a resync is of a synced table: the spec has no `sync:` block");
    }
    let log = spec.source.log.as_ref().map(|l| l.path.clone());
    let at = if let Some(cat) = &spec.output.catalog {
        TableAt::Catalog(cat.clone())
    } else if crate::looks_like_url(&spec.output.path) {
        TableAt::Store(spec.output.path.trim_end_matches('/').to_string())
    } else {
        TableAt::Dir(PathBuf::from(&spec.output.path))
    };
    Ok((at, spec.feed_kind(), log))
}

/// A rebuild's URL as `--into` or `--from` (`flag`) names it: `<table>/resync/<name>`, the table's
/// URL as the spec writes it (a catalog's table's location as the catalog gives it) and a plain
/// name (letters, digits, `.`, `_` and `-`, not starting with `.`). A store has no links to
/// resolve and its URLs are compared as written, so a rebuild is taken in this one form only: the
/// one its steps record as its location, and the adoption compares its files with.
#[cfg_attr(not(feature = "object_store"), allow(dead_code))]
fn rebuild_url(table: &str, given: &std::path::Path, flag: &str) -> Result<String> {
    let Some(given) = given.to_str() else {
        bail!(
            "{flag} {} is not UTF-8: name the rebuild in UTF-8",
            given.display()
        );
    };
    let given = given.trim_end_matches('/');
    let plain = |n: &str| {
        !n.is_empty()
            && !n.starts_with('.')
            && n.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
    };
    match given.strip_prefix(&format!("{table}/resync/")) {
        Some(name) if plain(name) => Ok(given.to_string()),
        _ => bail!(
            "{flag} {given} is not a rebuild's place under the table's `resync/` \
             ({table}/resync): a rebuild of a table in an object store or a catalog is made at \
             `{table}/resync/<name>`, the table's URL as the spec writes it (or its location as \
             the catalog gives it) and a plain name of its own (letters, digits, `.`, `_`, `-`)"
        ),
    }
}

/// [`prepare_rebuild`] of a table in an object store: the rebuild's URL, checked. Nothing is made
/// (a store has no directories): its first step writes its files.
#[cfg(feature = "object_store")]
fn prepare_rebuild_in_store(
    spec: &std::path::Path,
    table: &str,
    into: &std::path::Path,
) -> Result<String> {
    let rebuild = rebuild_url(table, into, "--into")?;
    // And as the store keys it: a table named with a `#` or a `?` (dropped from a key) would
    // have its rebuild's steps write on the table itself.
    shapeshift_objstore::check_rebuild_place(table, &rebuild)
        .with_context(|| format!("--into {rebuild}"))?;
    // An adopted rebuild (its record there): its files are the table's, whatever else is there
    // (a table again, should a step stalled across the adoption have committed after it).
    let record = format!("{rebuild}/{}", shapeshift_iceberg::ADOPTED_RECORD);
    if shapeshift_objstore::read_file(&record, 1 << 16)?.is_some() {
        bail!(
            "--into {rebuild} was adopted into the table (its record {record} is there): its \
             files are the table's. Rebuild at a new name"
        );
    }
    // A rebuild being adopted (its marker made): another step would race the adoption (and its
    // commit is refused at the store).
    if shapeshift_objstore::adoption_marked(&rebuild)? {
        bail!(
            "--into {rebuild} is being adopted (or its adoption stopped short): run `shapeshift \
             sync adopt --spec {} --from {rebuild}` to finish it, not another step",
            spec.display()
        );
    }
    let is_table = match shapeshift_objstore::table_metadata(&rebuild) {
        Ok(found) => found.is_some(),
        Err(e) => bail!(
            "--into {rebuild}: its table's metadata cannot be read ({e}). Look at it before \
             stepping or deleting it"
        ),
    };
    // Files and no table there: not a rebuild (an adopted one keeps the table's files there,
    // and its record). A first step's start ([`crate::REBUILD_START`]) is not a file of its own:
    // that step is made again. Two keys are enough to tell: at most one of them is the start.
    if !is_table
        && shapeshift_objstore::objects_under(&rebuild, 2)?
            .iter()
            .any(|k| k != crate::REBUILD_START)
    {
        bail!(
            "--into {rebuild} holds files and no table: it is not a rebuild (an adopted one keeps \
             the table's files there). Rebuild at a new name; or, if it is a first step's that \
             stopped before its commit, and no `sync adopt` ever ran there, delete it"
        );
    }
    Ok(rebuild)
}

#[cfg(not(feature = "object_store"))]
fn prepare_rebuild_in_store(
    _spec: &std::path::Path,
    table: &str,
    _into: &std::path::Path,
) -> Result<String> {
    bail!(
        "a resync of a table in an object store ({table}) needs a build with `--features \
         object_store`"
    )
}

/// The table `cat` names, loaded from its catalog for a resync: its metadata and its location (no
/// trailing `/`). A table not there, or with a location no store's client opens as a URL, is
/// refused before anything is read or written under it.
#[cfg(feature = "object_store")]
fn catalog_table(
    conn: &shapeshift_objstore::CatalogConnection,
    cat: &shapeshift_core::CatalogSpec,
    spec: &std::path::Path,
) -> Result<(serde_json::Value, String)> {
    let Some(table) = shapeshift_objstore::table_metadata_in_catalog(conn, &cat.table)? else {
        bail!(
            "the catalog at {} has no table {}: a resync rebuilds a table that is there (the \
             table's own first step, `shapeshift sync --spec {}`, makes it)",
            cat.uri,
            cat.table,
            spec.display()
        );
    };
    let Some(location) = table["location"].as_str() else {
        bail!("the catalog's {} has no location", cat.table);
    };
    let location = location.trim_end_matches('/').to_string();
    // A plain path would make the rebuild's steps write a directory on this disk, with a local
    // table's rules, not the store's the adoption reads it by.
    if !crate::looks_like_url(&location) {
        bail!(
            "the catalog gives {} the location {location}, a path on this machine: a rebuild of a \
             catalog's table is made under a location that is a URL (`s3://`, `gs://`, `az://`, \
             `file:/`) in this build",
            cat.table
        );
    }
    Ok((table, location))
}

/// [`prepare_rebuild`] of a table in a REST catalog: the rebuild's URL under the location the
/// catalog gives the table, checked as a store's ([`prepare_rebuild_in_store`]), and the rebuild's
/// table made there with the table's schema, where none is yet
/// ([`shapeshift_objstore::make_rebuild_like`]). The step writes it as a table at that URL, in no
/// catalog.
#[cfg(feature = "object_store")]
fn prepare_rebuild_in_catalog(
    spec: &std::path::Path,
    cat: &shapeshift_core::CatalogSpec,
    insecure_catalog: bool,
    into: &std::path::Path,
) -> Result<String> {
    let conn = crate::CatalogTarget {
        spec: cat,
        insecure: insecure_catalog,
    }
    .connection()?;
    let (table, location) = catalog_table(&conn, cat, spec)?;
    let rebuild = prepare_rebuild_in_store(spec, &location, into)?;
    // Made before the step's source opens, only where no table is (one there, made by an
    // earlier first step, is left as it is: its schema is the table's as it was then, and an
    // adoption refuses a rebuild whose schema the table no longer has).
    shapeshift_objstore::make_rebuild_like(&rebuild, &table)
        .with_context(|| format!("making the rebuild's table at {rebuild}"))?;
    Ok(rebuild)
}

#[cfg(not(feature = "object_store"))]
fn prepare_rebuild_in_catalog(
    _spec: &std::path::Path,
    cat: &shapeshift_core::CatalogSpec,
    _insecure_catalog: bool,
    _into: &std::path::Path,
) -> Result<String> {
    bail!(
        "a resync of a table in a REST catalog ({}) needs a build with `--features object_store`",
        cat.uri
    )
}

/// The table's `resync/`, a directory of its own: one that is a link would put every rebuild
/// made under it outside the table (and `sync adopt` would refuse each).
fn resync_dir(table: &std::path::Path) -> Result<PathBuf> {
    let resync = table.join("resync");
    if std::fs::symlink_metadata(&resync).is_ok_and(|m| m.file_type().is_symlink()) {
        bail!(
            "{} is a link: a rebuild under it would lie outside the table. Make it a directory \
             of the table's own",
            resync.display()
        );
    }
    Ok(resync)
}

/// The rebuild (a table under `resync/`) that `path` would lie inside, if one: a directory with a
/// `metadata/` between `resync/` and it, as the path resolves (links followed, so a link under
/// `resync/` into another rebuild is seen through; a part not made yet is taken as written). A
/// path that cannot be resolved is an error, never taken for one inside none.
fn rebuild_holding(path: &std::path::Path, resync: &std::path::Path) -> Result<Option<PathBuf>> {
    let resync = match std::fs::canonicalize(resync) {
        Ok(r) => r,
        // No `resync/` yet: no rebuild to lie inside.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => bail!("resolving {}: {e}", resync.display()),
    };
    // The deepest part that exists, resolved, and the rest after it as written.
    let mut existing = path.to_path_buf();
    let mut rest = Vec::new();
    let resolved = loop {
        match std::fs::canonicalize(&existing) {
            Ok(c) => break rest.iter().rev().fold(c, |p: PathBuf, part| p.join(part)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => bail!("resolving {}: {e}", existing.display()),
        }
        // No last part to set aside (a `..`, which `is_under` refuses first): refused.
        let Some(name) = existing.file_name() else {
            bail!(
                "{} cannot be resolved: name it without a `..`",
                path.display()
            );
        };
        rest.push(name.to_os_string());
        existing = match existing.parent() {
            Some(p) if !p.as_os_str().is_empty() => p.to_path_buf(),
            _ => PathBuf::from("."),
        };
    };
    let mut at = resolved.parent();
    while let Some(dir) = at {
        if dir == resync || !dir.starts_with(&resync) {
            return Ok(None);
        }
        if dir.join("metadata").is_dir() {
            return Ok(Some(dir.to_path_buf()));
        }
        at = dir.parent();
    }
    Ok(None)
}

/// Said of a path `is_under` refused for its `..`: any is refused, wherever it leads.
fn climbs_note(p: &std::path::Path) -> &'static str {
    if p.components()
        .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        " (a path with a `..` in it is refused, wherever it leads: name it without)"
    } else {
        ""
    }
}

/// Whether `inner` lies strictly under `outer`, as paths (`..` and links resolved where they
/// exist).
fn is_under(inner: &std::path::Path, outer: &std::path::Path) -> bool {
    // A `..` anywhere is refused before anything is resolved: through a directory that does not
    // exist yet, it could not be resolved, and would be compared as written.
    if inner
        .components()
        .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return false;
    }
    let absolute = |p: &std::path::Path| {
        let p = if p.is_absolute() {
            p.to_path_buf()
        } else {
            // No working directory to resolve it against: refused, not resolved against "".
            std::env::current_dir().ok()?.join(p)
        };
        // The longest part that exists, resolved; the rest as written, with `..` refused. A link
        // counts as existing, and one that leads nowhere is refused: compared as written, it
        // could be made to lead elsewhere later.
        let mut found = p.clone();
        let mut rest = Vec::new();
        while std::fs::symlink_metadata(&found).is_err() {
            match (found.file_name(), found.parent()) {
                (Some(n), Some(parent)) => {
                    rest.push(n.to_os_string());
                    found = parent.to_path_buf();
                }
                _ => break,
            }
        }
        let mut out = std::fs::canonicalize(&found).ok()?;
        for n in rest.into_iter().rev() {
            if n == ".." {
                return None;
            }
            out.push(n);
        }
        Some(out)
    };
    match (absolute(inner), absolute(outer)) {
        (Some(i), Some(o)) => i != o && i.starts_with(&o),
        _ => false,
    }
}

/// `shapeshift sync adopt`: make the table the rebuild at `from`, in one snapshot.
pub(crate) fn adopt(
    spec_path: &std::path::Path,
    from: &std::path::Path,
    insecure_catalog: bool,
    summary_json: bool,
) -> Result<()> {
    let (table, feed, log) = resync_table(spec_path)?;
    no_catalog_to_trust(&table, insecure_catalog)?;
    // A catalog's table has no version of its own to say (`s.version` is none): its metadata
    // files are named as the catalog chooses.
    let (table, from, s) = match table {
        TableAt::Dir(table) => {
            let s = adopt_dir(spec_path, &table, from, feed, log.as_deref())?;
            (table.display().to_string(), from.display().to_string(), s)
        }
        TableAt::Store(table) => {
            let (rebuild, s) = adopt_in_store(spec_path, &table, from, feed, log.as_deref())?;
            (table, rebuild, s)
        }
        TableAt::Catalog(cat) => {
            let (rebuild, s) = adopt_in_catalog(
                spec_path,
                &cat,
                insecure_catalog,
                from,
                feed,
                log.as_deref(),
            )?;
            (cat.table.clone(), rebuild, s)
        }
    };
    let version = s.version;
    if summary_json {
        println!(
            "{}",
            json!({
                "summary_version": crate::SUMMARY_VERSION,
                "command": "sync adopt",
                "table": table,
                "rebuild": from,
                "snapshot_id": s.snapshot_id,
                "version": version,
                "data_files_removed": s.data_files_removed,
                "delete_files_removed": s.delete_files_removed,
                "data_files_added": s.data_files_added,
                "delete_files_added": s.delete_files_added,
                "records_added": s.records_added,
                "position_deletes_added": s.position_deletes_added,
                "tombstones": s.tombstones,
                "files_dropped": s.files_dropped,
                "finished_earlier": s.finished_earlier,
                "clean_up_stopped": s.clean_up_stopped,
                "files_left": s.files_left,
            })
        );
        return Ok(());
    }
    if s.files_left > 0 {
        println!(
            "  {} file(s) the rebuild named were left where they are, not known for the \
             rebuild's (the log says which): no snapshot names them now",
            s.files_left
        );
    }
    let stopped = |why: &Option<String>| {
        if let Some(why) = why {
            println!(
                "  its clean-up stopped short ({why}): run `shapeshift sync adopt --spec {} \
                 --from {from}` again to finish it",
                spec_path.display()
            );
        }
    };
    if s.finished_earlier {
        if s.clean_up_stopped.is_none() {
            println!(
                "the rebuild at {from} was adopted into {table} before: its clean-up is finished \
                 now ({} of its file(s) no snapshot of the table names deleted, its metadata \
                 removed)",
                s.files_dropped
            );
        } else {
            println!(
                "the rebuild at {from} was adopted into {table} before: its clean-up is not \
                 finished yet ({} of its file(s) no snapshot of the table names deleted so far)",
                s.files_dropped
            );
        }
        stopped(&s.clean_up_stopped);
        return Ok(());
    }
    println!(
        "adopted the rebuild at {from} into {table}: {} data file(s) and {} delete file(s) in \
         place of {} and {}, {} tombstone(s); snapshot {}{}; {} of the rebuild's file(s) it did \
         not adopt deleted",
        s.data_files_added,
        s.delete_files_added,
        s.data_files_removed,
        s.delete_files_removed,
        s.tombstones,
        s.snapshot_id,
        version.map_or_else(String::new, |v| format!(" (version {v})")),
        s.files_dropped
    );
    stopped(&s.clean_up_stopped);
    println!(
        "  keep {from}: its data files are the table's now (`shapeshift expire` retires them as \
         any of the table's). The table's earlier files stay for its earlier snapshots until \
         expiry"
    );
    Ok(())
}

/// [`adopt`] of a table on this machine's disk.
fn adopt_dir(
    spec_path: &std::path::Path,
    table: &std::path::Path,
    from: &std::path::Path,
    feed: &str,
    log: Option<&str>,
) -> Result<shapeshift_iceberg::AdoptSummary> {
    let resync = resync_dir(table)?;
    if !is_under(from, &resync) {
        bail!(
            "--from {} is not under the table's directory's `resync/` ({}){}: only a rebuild \
             there can be made the table's",
            from.display(),
            resync.display(),
            climbs_note(from)
        );
    }
    if feed == "log" {
        if let Some(outer) = rebuild_holding(from, &resync)? {
            bail!(
                "--from {} lies inside the rebuild at {}: over a log, a rebuild is made beside \
                 the others under `resync/`, never inside one. Make it again at `{}/<name>` \
                 (`sync --into`) and adopt that",
                from.display(),
                outer.display(),
                resync.display()
            );
        }
    }
    // No `metadata/`, and no adoption's record: no rebuild there. One adopted (its clean-up
    // removes its `metadata/`, its record kept) is the adoption's to say: finished before, so a
    // run again whose first answer was lost says so too.
    if !from.join("metadata").is_dir()
        && std::fs::symlink_metadata(from.join(shapeshift_iceberg::ADOPTED_RECORD)).is_err()
    {
        bail!(
            "no rebuild at {}: make one with `shapeshift sync --spec {} --into {}`",
            from.display(),
            spec_path.display(),
            from.display()
        );
    }
    let shown = from.display().to_string();
    // Checked by the adoption on what it adopts, once its marker keeps steps out (and not on a
    // clean-up it finishes: the rebuild may be partly removed by then).
    let check = |rebuilt: &serde_json::Value, current: &serde_json::Value| {
        check_rebuild(spec_path, &shown, feed, log, rebuilt, current)
            .map_err(|e| format!("{e:#}"))?;
        crate::pause_point("adopt-checked");
        Ok(())
    };
    let s = shapeshift_iceberg::adopt_local_checked(table, from, &check)?;
    // A first step's start, beside the rebuild: removed once the rebuild is the table's, not
    // before (a step under way keeps it until it commits). One left (not removed, or the run
    // stopped first) holds nothing: the prune takes a rebuild with an adoption's record for one
    // adopted.
    crate::remove_rebuild_start(from);
    Ok(s)
}

/// [`adopt`] of a table in an object store: the rebuild's URL, and what the adoption did.
#[cfg(feature = "object_store")]
fn adopt_in_store(
    spec_path: &std::path::Path,
    table: &str,
    from: &std::path::Path,
    feed: &str,
    log: Option<&str>,
) -> Result<(String, shapeshift_iceberg::AdoptSummary)> {
    adopt_at_url(spec_path, table, from, feed, log, |rebuild, check| {
        Ok(shapeshift_objstore::adopt_in_store_checked(
            table, rebuild, check,
        )?)
    })
}

/// [`adopt`] of a table in a REST catalog: its rebuild under the location the catalog gives it,
/// checked as a store's, and adopted through the catalog
/// ([`shapeshift_objstore::adopt_in_catalog_checked`]).
#[cfg(feature = "object_store")]
fn adopt_in_catalog(
    spec_path: &std::path::Path,
    cat: &shapeshift_core::CatalogSpec,
    insecure_catalog: bool,
    from: &std::path::Path,
    feed: &str,
    log: Option<&str>,
) -> Result<(String, shapeshift_iceberg::AdoptSummary)> {
    let conn = crate::CatalogTarget {
        spec: cat,
        insecure: insecure_catalog,
    }
    .connection()?;
    let (_, location) = catalog_table(&conn, cat, spec_path)?;
    adopt_at_url(spec_path, &location, from, feed, log, |rebuild, check| {
        Ok(shapeshift_objstore::adopt_in_catalog_checked(
            &conn, &cat.table, rebuild, check,
        )?)
    })
}

#[cfg(not(feature = "object_store"))]
fn adopt_in_catalog(
    _spec_path: &std::path::Path,
    cat: &shapeshift_core::CatalogSpec,
    _insecure_catalog: bool,
    _from: &std::path::Path,
    _feed: &str,
    _log: Option<&str>,
) -> Result<(String, shapeshift_iceberg::AdoptSummary)> {
    bail!(
        "adopting a rebuild of a table in a REST catalog ({}) needs a build with `--features \
         object_store`",
        cat.uri
    )
}

/// The rebuild at `from` under the table at `table` (its URL, or a catalog's table's location),
/// checked and adopted by `adopt` (given the rebuild's URL and the check the adoption runs): the
/// rebuild's URL, and what the adoption did.
#[cfg(feature = "object_store")]
fn adopt_at_url(
    spec_path: &std::path::Path,
    table: &str,
    from: &std::path::Path,
    feed: &str,
    log: Option<&str>,
    adopt: impl FnOnce(
        &str,
        shapeshift_iceberg::AdoptCheck<'_>,
    ) -> Result<shapeshift_iceberg::AdoptSummary>,
) -> Result<(String, shapeshift_iceberg::AdoptSummary)> {
    let rebuild = rebuild_url(table, from, "--from")?;
    shapeshift_objstore::check_rebuild_place(table, &rebuild)
        .with_context(|| format!("--from {rebuild}"))?;
    // Nothing under its `metadata/`, and no adoption's record: no rebuild there. One adopted
    // (its clean-up removes its `metadata/` whole, its record kept) is the adoption's to say:
    // finished before, so a run again whose first answer was lost says so too.
    let record = format!("{rebuild}/{}", shapeshift_iceberg::ADOPTED_RECORD);
    if shapeshift_objstore::objects_under(&format!("{rebuild}/metadata"), 1)?.is_empty()
        && shapeshift_objstore::read_file(&record, 1 << 16)?.is_none()
    {
        bail!(
            "no rebuild at {rebuild}: make one with `shapeshift sync --spec {} --into {rebuild}`",
            spec_path.display()
        );
    }
    let check = |rebuilt: &serde_json::Value, current: &serde_json::Value| {
        check_rebuild(spec_path, &rebuild, feed, log, rebuilt, current)
            .map_err(|e| format!("{e:#}"))?;
        crate::pause_point("adopt-checked");
        Ok(())
    };
    let s = adopt(&rebuild, &check)?;
    // A first step's start, as on a disk: removed once the rebuild is the table's.
    crate::remove_rebuild_start_in_store(&rebuild);
    Ok((rebuild, s))
}

#[cfg(not(feature = "object_store"))]
fn adopt_in_store(
    _spec_path: &std::path::Path,
    table: &str,
    _from: &std::path::Path,
    _feed: &str,
    _log: Option<&str>,
) -> Result<(String, shapeshift_iceberg::AdoptSummary)> {
    bail!(
        "adopting a rebuild of a table in an object store ({table}) needs a build with \
         `--features object_store`"
    )
}

/// What `sync adopt` checks of a rebuild before adopting it: a sync's, level, its seed done and
/// of the table's source, and, over a log (`log`, its path), its next records still in it. Given
/// the rebuild's metadata and the table's.
fn check_rebuild(
    spec_path: &std::path::Path,
    from: &str,
    feed: &str,
    log: Option<&str>,
    rebuilt: &serde_json::Value,
    current: &serde_json::Value,
) -> Result<()> {
    let state = shapeshift_iceberg::table_sync_value(rebuilt, STATE_KEY);
    if state.as_deref() != Some("level") {
        bail!(
            "the rebuild at {} is {}: step it until `level` (`shapeshift sync --spec {} --into \
             {}`), then adopt it",
            from,
            state.map_or("not yet a sync's".to_string(), |s| format!("`{s}`")),
            spec_path.display(),
            from
        );
    }
    let seed = recorded_seed(Some(rebuilt))?;
    let Some(seed) = seed.filter(|s| s.done) else {
        bail!(
            "the rebuild at {} has not finished its seed: step it on until it is `level`",
            from
        );
    };
    // The rebuild's seed must be of the table's: a table that records none gives nothing to
    // compare it with, and adopting the rebuild would make its source the table's unchecked.
    let Some(theirs) = recorded_seed(Some(current))? else {
        bail!(
            "the table records no seed, so the rebuild's ({}) cannot be checked against it: \
             only a synced table, seeded by `shapeshift sync`, is resynced",
            seed_of(&seed.of)
        );
    };
    if theirs.of != seed.of {
        bail!(
            "the rebuild was seeded from {}, and the table from {}: it is not a rebuild of this \
             table",
            seed_of(&seed.of),
            seed_of(&theirs.of)
        );
    }
    // Its feed must be the table's: each records the source its position is in (`of`: a topic's
    // cluster and name, or a log's id). A rebuild's step records it (this build's does, every
    // commit); one that names none is refused, as nothing would show which feed it read. A table's
    // position an older build recorded names none: not compared, and the rebuild's becomes the
    // table's, so its next step refuses a running source other than the one the rebuild read.
    let feed_of = |meta: &serde_json::Value| -> Result<Option<String>> {
        Ok(shapeshift_iceberg::table_source_position(meta, feed)?
            .and_then(|p| p["of"].as_str().map(str::to_string)))
    };
    match (feed_of(rebuilt)?, feed_of(current)?) {
        (Some(ours), Some(theirs)) if ours != theirs => bail!(
            "the rebuild follows `{ours}`, and the table `{theirs}`: it is not a rebuild of this \
             table's feed. Rebuild with the table's own spec"
        ),
        (None, _) => bail!(
            "the rebuild records no feed source with its position (an older build's step?): \
             which feed it read cannot be told. Rebuild it with this build"
        ),
        _ => {}
    }
    if let Some(path) = log {
        let at = shapeshift_iceberg::table_source_position(rebuilt, feed)?.unwrap_or_default();
        log_holds(path, &at, from)?;
    }
    Ok(())
}

/// Whether the log at `path` still holds what the rebuild at `from` reads next: every record from
/// the rebuild's position (`at`) to the log's end, in the log the rebuild read. Adopted
/// otherwise, the table's next step would stop at the records gone. The table's own steps prune
/// nothing a rebuild beside it has yet to read (`prune_log`), so what this refuses is a log
/// whose segments were deleted or lost otherwise, or made again.
#[cfg(feature = "log")]
fn log_holds(path: &str, at: &serde_json::Value, from: &str) -> Result<()> {
    let Some(next) = at["at"].as_u64() else {
        bail!(
            "the rebuild at {} records no record number with its log position: it cannot be \
             told what of the log it reads next",
            from
        );
    };
    let log: std::sync::Arc<dyn shapeshift_source_log::LogStore> = match crate::store_log(path)? {
        Some(store) => store,
        None => std::sync::Arc::new(shapeshift_source_log::Log::at(path)),
    };
    let pinned = log.pin()?;
    // A store's pin of a place with no log does not fail: no id is no log, and a position that
    // names none is not taken for the log's.
    let Some(id) = pinned.id()?.map(|id| format!("log {id}")) else {
        bail!("there is no log at {path} (`source.log.path`): it holds no log id");
    };
    if Some(id.as_str()) != at["of"].as_str() {
        bail!(
            "the log at {path} is `{id}`, and the rebuild at {} read `{}`: the log was made \
             again since. Rebuild from the log that is there",
            from,
            at["of"].as_str().unwrap_or("?")
        );
    }
    let segments = pinned.segments()?;
    match shapeshift_source_log::unheld_from(&segments, next) {
        None => Ok(()),
        Some(shapeshift_source_log::Unheld::Missing { from: a, to: b }) => bail!(
            "the log at {path} no longer holds records {a} to {b}, which the rebuild at {} reads \
             from record {next} on (a segment deleted or lost): adopted, the table would stop at \
             them. Make the rebuild again (SPEC §5c)",
            from
        ),
        Some(shapeshift_source_log::Unheld::PastEnd { head }) => bail!(
            "the rebuild at {} reads next from record {next}, past the end of the log at {path} \
             (record {head}): the log is not the one it read. Make the rebuild again",
            from
        ),
    }
}

#[cfg(not(feature = "log"))]
fn log_holds(path: &str, _at: &serde_json::Value, _from: &str) -> Result<()> {
    bail!("adopting a rebuild of a log ({path}) needs a build with `--features log`")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A rebuild of a table in a store is named in one form only: `<table>/resync/<name>`, the
    /// table's URL as the spec writes it, and a plain name.
    #[test]
    fn a_rebuild_in_a_store_is_a_plain_name_under_the_tables_resync() {
        let table = "s3://b/w/orders";
        let ok = |s: &str| rebuild_url(table, std::path::Path::new(s), "--into");
        assert_eq!(
            ok("s3://b/w/orders/resync/r1").unwrap(),
            "s3://b/w/orders/resync/r1"
        );
        // A trailing `/` is the same place.
        assert_eq!(
            ok("s3://b/w/orders/resync/r-2.x_y/").unwrap(),
            "s3://b/w/orders/resync/r-2.x_y"
        );
        for bad in [
            "s3://b/w/orders/resync",
            "s3://b/w/orders/resync/",
            "s3://b/w/orders/resync/a/b",
            "s3://b/w/orders/resync/..",
            "s3://b/w/orders/resync/.r1",
            "s3://b/w/orders/resync/r%2F1",
            "s3://b/w/orders/resync/r 1",
            "s3://b/w/orders/resync/r1#a",
            "s3://b/w/orders/resync/r1?a",
            "s3://b/w/orders//resync/r1",
            "s3://b/w/orders2/resync/r1",
            "s3://b/w/other/resync/r1",
            "S3://b/w/orders/resync/r1",
            "/tmp/orders/resync/r1",
        ] {
            let e = ok(bad).unwrap_err().to_string();
            assert!(e.contains("s3://b/w/orders/resync/<name>"), "{bad}: {e}");
        }
    }

    /// A table named with a fragment or a query, which a store's key drops: its rebuild as
    /// written (`<table>/resync/<name>`) keys to the table itself, so `--into` and `--from`
    /// refuse it before anything there is read or written.
    #[cfg(feature = "object_store")]
    #[test]
    fn a_rebuild_of_a_table_named_with_a_fragment_or_a_query_is_refused() {
        // Not made here: a write through the store (which drops the `#…` or `?…`) would make
        // it, at `<d>/orders`.
        let d = std::env::temp_dir().join(format!("ss-rebuild-odd-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        for odd in ["#x", "?x"] {
            let table = format!("file://{}/orders{odd}", d.display());
            let rebuild = format!("{table}/resync/r1");
            let into = std::path::Path::new(&rebuild);
            let spec = std::path::Path::new("s.yaml");
            let e = format!(
                "{:#}",
                prepare_rebuild_in_store(spec, &table, into).unwrap_err()
            );
            assert!(e.contains("with no `#` or `?`"), "{table}: {e}");
            let e = format!(
                "{:#}",
                adopt_in_store(spec, &table, into, "log", None).unwrap_err()
            );
            assert!(e.contains("with no `#` or `?`"), "{table}: {e}");
        }
        assert!(!d.exists(), "nothing written");
    }

    /// Under `sync:` the tombstones last as long as the feed keeps a change, or the step is
    /// refused, naming the least that does; a feed kept for good, or a spec without `sync:`,
    /// is held to nothing.
    #[test]
    fn tombstones_shorter_than_the_feed_keeps_a_change_are_refused_under_sync() {
        let spec = |tombstones: &str, sync: bool| {
            DatasetSpec::decode(&format!(
                "dataset: orders
source: {{ kafka: {{ brokers: [k:9092], topic: pg.public.orders }} }}
changes: {{ preset: debezium-postgres{tombstones} }}
{}output: {{ format: iceberg, path: /tmp/orders, merge_on: [id] }}
",
                if sync {
                    "sync: { seed: { postgres: { url: 'postgres://r@db/shop', table: orders } } }\n"
                } else {
                    ""
                }
            ))
            .unwrap()
        };
        const DAY: i64 = 86_400_000;
        let refused = |s: &DatasetSpec, kept: i64| {
            tombstones_cover(s, Some(kept), "the topic's `retention.ms`")
                .unwrap_err()
                .to_string()
        };
        // The default, 7 days, against a topic kept 14: refused, with the setting that covers it.
        let e = refused(&spec("", true), 14 * DAY);
        assert!(
            e.contains("tombstone_retention: 14d")
                && e.contains("7.0 d")
                && e.contains("the topic's `retention.ms`"),
            "{e}"
        );
        // Rounded up to the hour.
        let e = refused(&spec("", true), 7 * DAY + 1);
        assert!(e.contains("tombstone_retention: 169h"), "{e}");
        // As long as the feed keeps a change, or longer: taken.
        tombstones_cover(&spec("", true), Some(7 * DAY), "").unwrap();
        tombstones_cover(
            &spec(", tombstone_retention: 30d", true),
            Some(14 * DAY),
            "",
        )
        .unwrap();
        // Kept for good: no duration covers it, and none is asked for.
        tombstones_cover(&spec("", true), None, "").unwrap();
        // Without `sync:`, a plain `changes:` spec is as it was.
        tombstones_cover(&spec("", false), Some(14 * DAY), "").unwrap();
    }

    /// Over a log, a rebuild is never made, or adopted from, inside another. One nested under a
    /// plain directory is beside the others. A path that cannot be resolved is refused.
    #[test]
    fn a_rebuild_inside_another_is_found() {
        let d = std::env::temp_dir().join(format!("ss-rebuild-in-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let resync = d.join("resync");
        std::fs::create_dir_all(resync.join("r1").join("metadata")).unwrap();
        std::fs::create_dir_all(resync.join("b")).unwrap();
        let r1 = std::fs::canonicalize(resync.join("r1")).unwrap();
        assert_eq!(
            rebuild_holding(&resync.join("r1").join("r2"), &resync).unwrap(),
            Some(r1.clone())
        );
        assert_eq!(
            rebuild_holding(&resync.join("r1").join("x").join("r3"), &resync).unwrap(),
            Some(r1)
        );
        assert_eq!(
            rebuild_holding(&resync.join("b").join("r2"), &resync).unwrap(),
            None
        );
        assert_eq!(rebuild_holding(&resync.join("r4"), &resync).unwrap(), None);
        // Through a file: not resolved, so refused rather than taken for lying inside none.
        std::fs::write(resync.join("f"), b"").unwrap();
        assert!(rebuild_holding(&resync.join("f").join("r5"), &resync).is_err());
        // No `resync/` yet: inside none.
        assert_eq!(
            rebuild_holding(&d.join("none").join("r6"), &d.join("none")).unwrap(),
            None
        );
        // Through a link under `resync/` into a rebuild: seen through, made or not.
        #[cfg(unix)]
        {
            std::fs::create_dir_all(resync.join("r1").join("x")).unwrap();
            std::os::unix::fs::symlink(resync.join("r1").join("x"), resync.join("link")).unwrap();
            let r1 = std::fs::canonicalize(resync.join("r1")).unwrap();
            assert_eq!(
                rebuild_holding(&resync.join("link").join("r2"), &resync).unwrap(),
                Some(r1.clone())
            );
            assert_eq!(
                rebuild_holding(&resync.join("link").join("y").join("r2"), &resync).unwrap(),
                Some(r1)
            );
        }
        std::fs::remove_dir_all(&d).ok();
    }

    /// A step with `--into` reads and writes the rebuild, not the table: its `--output` is the
    /// rebuild's canonical path, which `cmd_shape` puts in place of the spec's `output.path`
    /// before anything reads a table (the seed's state and the feed's position included).
    #[test]
    fn a_step_into_a_rebuild_has_the_rebuild_as_its_output() {
        let dir = std::env::temp_dir().join(format!("ss-into-output-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let table = dir.join("orders");
        std::fs::create_dir_all(&table).unwrap();
        let spec = dir.join("spec.yaml");
        std::fs::write(
            &spec,
            format!(
                "dataset: orders
source: {{ kafka: {{ brokers: ['127.0.0.1:9'], topic: pg.public.orders }} }}
changes: {{ preset: debezium-postgres }}
sync:
  seed:
    postgres: {{ url: 'postgres://u@127.0.0.1:9/shop', table: orders }}
schema: strict
columns:
  - {{ name: id, type: int64 }}
  - {{ name: v, type: string }}
  - {{ name: ver, type: int64 }}
output: {{ format: iceberg, path: '{}', merge_on: [id] }}
",
                table.display()
            ),
        )
        .unwrap();
        let into = table.join("resync").join("r1");
        let a = SyncArgs::try_parse_from([
            "sync",
            "--spec",
            spec.to_str().unwrap(),
            "--into",
            into.to_str().unwrap(),
        ])
        .unwrap();
        let args = shape_args(&a).unwrap();
        assert!(args.sync_step);
        assert!(args.rebuild, "its feed starts at its end");
        let canonical = std::fs::canonicalize(&into).unwrap();
        assert_eq!(args.output.as_deref(), canonical.to_str());
        // Without `--into`, the step is the table's: no `--output`, the spec's path.
        let a = SyncArgs::try_parse_from(["sync", "--spec", spec.to_str().unwrap()]).unwrap();
        let args = shape_args(&a).unwrap();
        assert_eq!(args.output, None);
        assert!(!args.rebuild);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A run that resumed from the table's position commits only while the table still records
    /// it: one another writer moved (an adoption rewinding it, another step) is a conflict.
    #[test]
    fn a_position_the_table_no_longer_records_is_said_to_have_moved() {
        let p = |o: i64| shapeshift_core::Position::from_json(&json!({ "at": { "0": o } }));
        let at = |o: i64| json!({ "at": { "0": o }, "of": "kafka:b/t" });
        let from = p(100).unwrap();
        assert_eq!(
            crate::position_moved(Some(&from), Some(at(100))).unwrap(),
            None
        );
        assert!(crate::position_moved(Some(&from), Some(at(80)))
            .unwrap()
            .is_some());
        assert!(crate::position_moved(Some(&from), None).unwrap().is_some());
        assert_eq!(crate::position_moved(None, None).unwrap(), None);
        assert!(crate::position_moved(None, Some(at(80))).unwrap().is_some());
        // A position as a Kafka step records it (several partitions, the turn the next run
        // begins at, the source): read back as it was, it has not moved.
        let kafka = json!({
            "at": { "offsets": { "0": 7, "1": 0, "2": 12 }, "turn": 1 },
            "of": "kafka:b/t"
        });
        let from = shapeshift_core::Position::from_json(&kafka).unwrap();
        assert_eq!(
            crate::position_moved(Some(&from), Some(kafka.clone())).unwrap(),
            None
        );
    }

    /// `sync adopt` returns the engine's error through `?`: a conflict keeps its kind, and the
    /// command exits 75.
    #[test]
    fn an_adoption_that_another_writers_commit_beat_exits_75() {
        let adopt = || -> Result<()> {
            Err(shapeshift_core::ShapeError::Conflict(
                "the table moved".into(),
            ))?;
            Ok(())
        };
        assert_eq!(crate::exit_code(&adopt(), false), 75);
    }

    #[test]
    fn a_seed_reads_back_as_recorded_and_a_key_without_its_types_as_none() {
        let s = SeedState {
            of: json!({"database": "shop", "table": "public.orders"}),
            after: Some(vec!["7".into(), "B".into()]),
            key: Some(SeedKey {
                columns: vec!["id".into(), "code".into()],
                types: vec!["bigint".into(), "text COLLATE pg_catalog.\"C\"".into()],
            }),
            done: false,
            rows: 7,
            from_lsn: Some(0x16B_3748),
            from_gtid: Some("3e11fa47-71ca-11e1-9e33-c80aa9429562:5".into()),
        };
        assert_eq!(SeedState::from_json(&s.to_json()), Some(s.clone()));
        // One recorded before the replica check reads with no position yet.
        let mut old = s.to_json();
        old.as_object_mut().unwrap().remove("from_lsn");
        assert_eq!(SeedState::from_json(&old).unwrap().from_lsn, None);
        // A table's first GTID is kept: a later step's is not the capture's start.
        let mut g = s.clone();
        g.note_gtid(Some("3e11fa47-71ca-11e1-9e33-c80aa9429562:9".into()));
        assert_eq!(g.from_gtid, s.from_gtid);
        let mut none = SeedState {
            from_gtid: None,
            ..s.clone()
        };
        none.note_gtid(Some("u:9".into()));
        assert_eq!(none.from_gtid.as_deref(), Some("u:9"));
        assert_eq!(lsn_text(0x1_0000_0002), "1/2");
        // A position recorded with its key's names alone: the key reads as none, and so the
        // source refuses to page on from it.
        let mut v = s.to_json();
        v.as_object_mut().unwrap().remove("key_types");
        let read = SeedState::from_json(&v).unwrap();
        assert_eq!((read.key, read.after), (None, s.after));
    }
}
