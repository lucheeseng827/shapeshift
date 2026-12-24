//! `shapeshift sync verify` (SYNC-IMPLEMENTATION §6): the table against its source, by key and by
//! a hash of each row as the spec shapes it. It reads both and writes neither, and answers with
//! counts and keys, never rows.
//!
//! The source is read as the seed reads it (by primary key, a chunk a short read), each row
//! shaped by the spec's own shaper as a seed row is. The table's live rows are read as they are.
//! A difference counts once the table has applied everything committed before the source was
//! read (`--settle`), and the key differs again on a second read.

use std::path::PathBuf;

#[derive(clap::Args)]
pub(crate) struct VerifyArgs {
    #[arg(short, long)]
    pub spec: PathBuf,
    /// Stop once this many sampled source rows are read (at the end of the chunk that reaches
    /// it): the table is then compared on the keys the source read alone (no `extra` finding).
    #[arg(long, value_name = "N")]
    pub limit: Option<u64>,
    /// Compare one key in N, by a hash of the key, the same on both sides.
    #[arg(long, value_name = "N", default_value_t = 1)]
    pub sample: u64,
    /// Compare only the keys from this one on (included), as the source orders its key: the
    /// key's columns, comma-separated (`--from 1000`, `--from 7,1000`, `--from -5`). A key of
    /// integers only.
    #[arg(long, value_name = "KEY", allow_hyphen_values = true)]
    pub from: Option<String>,
    /// Compare only the keys before this one (not included), written as for --from.
    #[arg(long, value_name = "KEY", allow_hyphen_values = true)]
    pub to: Option<String>,
    /// How the table is known to have applied what the source held when read: `position`
    /// (the capture's slot past the read, then the table at the topic's end as it was then:
    /// needs `sync.slot`), a duration to wait for the capture (`2m`), or `none` (compare at
    /// once: a stopped workload). Default: `position` with `sync.slot`, else it must be given.
    /// A table that follows a log (`source.log`) settles by a duration, longer than its
    /// connector's `flush_seconds`, or `none`: never by position. So does a MySQL seed's table
    /// (a MySQL capture has no slot).
    #[arg(long, value_name = "HOW")]
    pub settle: Option<String>,
    /// The longest settling may take, both reads' settling together; past it, verify exits 2.
    #[arg(long, value_name = "DURATION", default_value = "15m")]
    pub settle_timeout: String,
    /// Name no key in the report: the counts alone (for a key that is personal data). The
    /// report only: the second read still asks the source for each difference by its key, and
    /// a warning on stderr says so when an `extra`'s key is among them (the report's
    /// `extra_keys_sent` counts them, with or without this flag).
    #[arg(long)]
    pub no_keys: bool,
    /// Connect to another machine without TLS.
    #[arg(long)]
    pub insecure_source: bool,
    /// The only hosts it may connect to (`host` or `host:port`, comma-separated).
    #[arg(long, value_name = "HOSTS", value_delimiter = ',')]
    pub source_hosts: Vec<String>,
    /// Read a table in a REST catalog (its rows, and its recorded position) without TLS: its
    /// credentials may then go over plain `http://` to another machine.
    #[arg(long)]
    pub insecure_catalog: bool,
    #[arg(long)]
    pub summary_json: bool,
    /// On exit, write the comparison's numbers to this file in the Prometheus text format.
    #[arg(long, value_name = "PATH")]
    pub metrics_file: Option<PathBuf>,
}

/// A confirmed finding: the report, printed already, says what it is; this is what exits 1.
#[derive(Debug)]
pub(crate) struct Found(pub String);

impl std::fmt::Display for Found {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Found {}

/// `sync verify` reads its source as a seed does: a build with no database client cannot.
#[cfg(not(any(feature = "postgres", feature = "mysql")))]
pub(crate) fn verify(_a: VerifyArgs) -> anyhow::Result<()> {
    anyhow::bail!(
        "`sync verify` reads the seed's table: build with `--features postgres` (or `mysql`, for \
         a seed from MySQL)"
    )
}

#[cfg(any(feature = "postgres", feature = "mysql"))]
pub(crate) use imp::verify;

#[cfg(any(feature = "postgres", feature = "mysql"))]
mod imp {
    use super::{Found, VerifyArgs};
    use std::collections::{BTreeMap, HashSet};
    use std::time::{Duration, Instant};

    use anyhow::{anyhow, bail, Result};
    use serde_json::{json, Value};
    use shapeshift_core::{DatasetSpec, RecordBatch, SchemaMode, Shaper};
    use shapeshift_iceberg::digest::{digest_rows, key_hash, DataType, DigestColumns, SpecDigests};

    /// The source's primary key as its seed reads it: its columns in key order, and each one's
    /// type (with its collation for text), which together decide how a key's text compares.
    #[derive(Debug, Clone, PartialEq)]
    struct SeedKey {
        columns: Vec<String>,
        types: Vec<String>,
    }

    /// One chunk of the source, as either database's seed gives it.
    struct Chunk {
        rows: Vec<Value>,
        key: SeedKey,
        last: Option<Vec<String>>,
        done: bool,
        /// The WAL position the read saw (Postgres): what a later change is past.
        head_lsn: Option<u64>,
    }

    /// The seed's database, read as its seed reads it.
    enum Src {
        /// The table, as `as_seed_record` names it.
        #[cfg(feature = "postgres")]
        Postgres(Box<shapeshift_source_postgres::PostgresSource>, String),
        #[cfg(feature = "mysql")]
        Mysql(
            Box<shapeshift_source_mysql::MysqlSource>,
            shapeshift_source_mysql::SeedIdentity,
        ),
    }

    impl Src {
        fn open(spec: &DatasetSpec, access: &crate::SourceAccess) -> Result<Src> {
            let seed = &spec
                .sync
                .as_ref()
                .expect("a verify's spec has `sync:`")
                .seed;
            match (&seed.mysql, &seed.postgres) {
                (Some(my), _) => open_mysql(my, access),
                (None, Some(pg)) => open_postgres(pg, access),
                (None, None) => bail!(
                    "the spec's `sync:` names no seed table (`sync.seed.postgres` or \
                     `sync.seed.mysql`)"
                ),
            }
        }

        /// The key types whose text either side writes alike, so a key is read back by it.
        fn key_types(&self) -> &'static [&'static str] {
            match self {
                #[cfg(feature = "postgres")]
                Src::Postgres(..) => KEY_TYPES,
                #[cfg(feature = "mysql")]
                Src::Mysql(..) => MYSQL_KEY_TYPES,
            }
        }

        /// The Postgres seed, for its slot (a MySQL capture has none).
        #[cfg(feature = "postgres")]
        fn postgres(&self) -> Option<&shapeshift_source_postgres::PostgresSource> {
            match self {
                Src::Postgres(s, _) => Some(s.as_ref()),
                #[cfg(feature = "mysql")]
                Src::Mysql(..) => None,
            }
        }

        /// Whether a read says where the source stood (Postgres's WAL position), against which
        /// the table's version tells a row changed since. A MySQL read does not: its version is
        /// a binlog file and position, which no read of the table states.
        fn positioned(&self) -> bool {
            match self {
                #[cfg(feature = "postgres")]
                Src::Postgres(..) => true,
                #[cfg(feature = "mysql")]
                Src::Mysql(..) => false,
            }
        }

        /// The next chunk in key order after `after` (else from the range's start), kept to the
        /// range.
        fn chunk(
            &self,
            after: Option<&[String]>,
            range: &KeyRange,
            key: Option<&SeedKey>,
            n: u64,
        ) -> Result<Chunk> {
            let (from, to) = (range.lower_text(), range.upper_text());
            let (from, to) = (from.as_deref(), to.as_deref());
            match self {
                #[cfg(feature = "postgres")]
                Src::Postgres(s, _) => {
                    let was = key.map(|k| shapeshift_source_postgres::SeedKey {
                        columns: k.columns.clone(),
                        types: k.types.clone(),
                    });
                    let c = s.seed_chunk_between(after, from, to, was.as_ref(), n)?;
                    Ok(Chunk {
                        rows: c.rows,
                        key: SeedKey {
                            columns: c.key.columns,
                            types: c.key.types,
                        },
                        last: c.last,
                        done: c.done,
                        head_lsn: c.head_lsn,
                    })
                }
                #[cfg(feature = "mysql")]
                Src::Mysql(s, _) => {
                    let was = key.map(|k| shapeshift_source_mysql::SeedKey {
                        columns: k.columns.clone(),
                        types: k.types.clone(),
                    });
                    let c = s.seed_chunk_between(after, from, to, was.as_ref(), n)?;
                    Ok(Chunk {
                        rows: c.rows,
                        key: SeedKey {
                            columns: c.key.columns,
                            types: c.key.types,
                        },
                        last: c.last,
                        done: c.done,
                        head_lsn: None,
                    })
                }
            }
        }

        /// The rows of `keys`, read again a batch at a time, each batch's rows handed to `each`
        /// as read; and where the source stood when read (the latest of the batches').
        fn rows_by_key(
            &self,
            keys: &[Vec<String>],
            key: &SeedKey,
            each: &mut dyn FnMut(Vec<Value>) -> Result<()>,
        ) -> Result<Option<u64>> {
            match self {
                #[cfg(feature = "postgres")]
                Src::Postgres(s, _) => {
                    let was = shapeshift_source_postgres::SeedKey {
                        columns: key.columns.clone(),
                        types: key.types.clone(),
                    };
                    let mut head = None;
                    for batch in keys.chunks(SECOND_READ_KEYS) {
                        let c = s.rows_by_key(batch, &was)?;
                        head = head.max(c.head_lsn);
                        each(c.rows)?;
                    }
                    Ok(head)
                }
                // One connection for them all, its key read once, a statement a batch.
                #[cfg(feature = "mysql")]
                Src::Mysql(s, _) => {
                    let was = shapeshift_source_mysql::SeedKey {
                        columns: key.columns.clone(),
                        types: key.types.clone(),
                    };
                    s.rows_by_key_each(keys, &was, &mut |rows| {
                        each(rows)
                            .map_err(|e| shapeshift_core::ShapeError::Source(format!("{e:#}")))
                    })?;
                    Ok(None)
                }
            }
        }

        /// A row as the seed writes it, so the spec shapes it as it shapes a seed row.
        fn record(&self, row: Value, now_ms: i64) -> Value {
            match self {
                #[cfg(feature = "postgres")]
                Src::Postgres(_, table) => crate::sync::as_seed_record(row, table, now_ms),
                #[cfg(feature = "mysql")]
                Src::Mysql(_, id) => crate::sync::as_mysql_seed_record(row, id, now_ms),
            }
        }
    }

    #[cfg(feature = "mysql")]
    fn open_mysql(
        my: &shapeshift_core::MysqlSourceSpec,
        access: &crate::SourceAccess,
    ) -> Result<Src> {
        let s = shapeshift_source_mysql::MysqlSource::new(
            my,
            shapeshift_source_mysql::MysqlOptions {
                insecure: access.insecure,
                hosts: access.hosts.clone(),
            },
        )?;
        let id = s.seed_identity()?;
        Ok(Src::Mysql(Box::new(s), id))
    }

    #[cfg(not(feature = "mysql"))]
    fn open_mysql(
        _my: &shapeshift_core::MysqlSourceSpec,
        _access: &crate::SourceAccess,
    ) -> Result<Src> {
        bail!("`sync verify` reads the seed's MySQL table: build with `--features mysql`")
    }

    #[cfg(feature = "postgres")]
    fn open_postgres(
        pg: &shapeshift_core::PostgresSourceSpec,
        access: &crate::SourceAccess,
    ) -> Result<Src> {
        let s = shapeshift_source_postgres::PostgresSource::new(
            pg,
            shapeshift_source_postgres::PostgresOptions {
                insecure: access.insecure,
                hosts: access.hosts.clone(),
            },
        )?;
        Ok(Src::Postgres(
            Box::new(s),
            pg.table.clone().unwrap_or_default(),
        ))
    }

    #[cfg(not(feature = "postgres"))]
    fn open_postgres(
        _pg: &shapeshift_core::PostgresSourceSpec,
        _access: &crate::SourceAccess,
    ) -> Result<Src> {
        bail!("`sync verify` reads the seed's Postgres table: build with `--features postgres`")
    }

    /// Keys a second read asks a Postgres source for at once.
    #[cfg(feature = "postgres")]
    const SECOND_READ_KEYS: usize = 1000;
    /// First keys of each finding the report names.
    const KEYS_SHOWN: usize = 10;
    /// How often settling looks again.
    const SETTLE_POLL: Duration = Duration::from_secs(3);
    /// Candidates past this many are not read again one by one: so many differences are the
    /// finding (the table is far from its source), and they are reported unconfirmed.
    const MAX_CANDIDATES: usize = 100_000;

    /// The warning `--no-keys` gets before the second read sends the source the keys of
    /// `extra` differences: keys the table holds and the source did not return, which a source
    /// logging statements with their parameters records. `--no-keys` leaves keys out of the
    /// report and nothing else; `missing` and `differ` keys are ones the source returned.
    fn no_keys_warning(no_keys: bool, extra: usize) -> Option<String> {
        (no_keys && extra > 0).then(|| {
            format!(
                "warning: --no-keys leaves keys out of the report only: to confirm {extra} \
                 extra key(s), the table's and not returned by the source, the second read \
                 sends them to the source, and a source that logs statements with their \
                 parameters records them"
            )
        })
    }

    /// The key types a key is read back from the source by its text, as either side writes it.
    #[cfg(feature = "postgres")]
    const KEY_TYPES: &[&str] = &[
        "smallint",
        "integer",
        "bigint",
        "text",
        "character varying",
        "character",
        "uuid",
    ];
    /// The same, of a MySQL key as its seed describes it (an integer's sign aside): integers,
    /// and text compared in its column's collation.
    #[cfg(feature = "mysql")]
    const MYSQL_KEY_TYPES: &[&str] = &[
        "tinyint",
        "smallint",
        "mediumint",
        "int",
        "bigint",
        "char",
        "varchar",
    ];

    /// How the table is known to have caught up with a read of the source.
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Settle {
        Position,
        Time(Duration),
        None,
    }

    impl Settle {
        fn name(self) -> &'static str {
            match self {
                Settle::Position => "position",
                Settle::Time(_) => "time",
                Settle::None => "none",
            }
        }
    }

    /// How to settle: `--settle`, or by position where the spec names the capture's slot. A
    /// table that follows a log (`log`) settles by a duration: its change is in the log only
    /// once its connector seals the spool it was posted to, which the capture's slot does not
    /// say.
    fn settle_of(s: Option<&str>, has_slot: bool, log: bool) -> Result<Settle> {
        let without_slot =
            "give --settle: `position` reads the capture's slot (`sync.slot`, which \
                            this spec does not name), a duration waits for the capture (`2m`), \
                            and `none` compares at once";
        match s.map(str::trim) {
            None | Some("position") if log => bail!(
                "this table follows a log (`source.log`), which holds a change only once its \
                 connector seals the spool it was posted to (each `flush_seconds`): settle by a \
                 duration longer than that (`--settle 2m`), or `--settle none`"
            ),
            None if has_slot => Ok(Settle::Position),
            None => bail!("{without_slot}"),
            Some("position") if !has_slot => bail!(
                "--settle position reads the capture's slot past the read: name it in \
                 `sync.slot.name`, or settle by a duration (`--settle 2m`)"
            ),
            Some("position") => Ok(Settle::Position),
            Some("none") => Ok(Settle::None),
            Some(d) => {
                let ms = shapeshift_core::duration_ms(d).map_err(|e| anyhow!("--settle: {e}"))?;
                Ok(Settle::Time(Duration::from_millis(ms.max(0) as u64)))
            }
        }
    }

    /// What a side holds of a key: its row's hash and its version.
    #[derive(Debug, Clone, Copy, PartialEq)]
    struct Entry {
        hash: u64,
        version: Option<i64>,
        /// The row's digest under the row-digest spec, where it has one: for the report's
        /// checksum alone, never for the comparison.
        spec: Option<u64>,
    }

    /// One side's rows, by key (the key's columns as text, joined by `\u{1f}`).
    type Side = BTreeMap<String, Entry>;

    /// A key's columns, from its joined text.
    fn key_parts(key: &str) -> Vec<String> {
        key.split('\u{1f}').map(str::to_string).collect()
    }

    /// The keys a verify keeps to (`--from`, `--to`): `[from, to)` in the key's order, either
    /// left out. Each bound is a key of integers, which order alike in the source and here, so
    /// the table's rows are kept to the range exactly.
    #[derive(Debug, Clone, Default, PartialEq)]
    struct KeyRange {
        from: Option<Vec<i128>>,
        to: Option<Vec<i128>>,
    }

    impl KeyRange {
        fn parse(from: Option<&str>, to: Option<&str>) -> Result<KeyRange> {
            let bound = |flag: &str, text: &str| -> Result<Vec<i128>> {
                text.split(',')
                    .map(|p| {
                        p.trim().parse::<i128>().map_err(|_| {
                            anyhow!(
                                "{flag} {text:?}: a bound is the key's columns, comma-separated, \
                                 each an integer (a key range keeps to integer keys)"
                            )
                        })
                    })
                    .collect()
            };
            let r = KeyRange {
                from: from.map(|t| bound("--from", t)).transpose()?,
                to: to.map(|t| bound("--to", t)).transpose()?,
            };
            if let (Some(f), Some(t)) = (&r.from, &r.to) {
                // Both name the key's columns, so they name as many; refused before anything
                // is read, as one of them is wrong for any key.
                if f.len() != t.len() {
                    bail!(
                        "--from names {} column(s) and --to {}: each names the key's columns",
                        f.len(),
                        t.len()
                    );
                }
                if f >= t {
                    bail!("--from is not before --to: the range holds no key");
                }
            }
            Ok(r)
        }

        fn is_set(&self) -> bool {
            self.from.is_some() || self.to.is_some()
        }

        fn lower_text(&self) -> Option<Vec<String>> {
            self.from
                .as_ref()
                .map(|b| b.iter().map(i128::to_string).collect())
        }

        fn upper_text(&self) -> Option<Vec<String>> {
            self.to
                .as_ref()
                .map(|b| b.iter().map(i128::to_string).collect())
        }

        /// The range for a key of these columns and types: each bound names every column, and
        /// every column is an integer.
        fn check(&self, key: &SeedKey) -> Result<()> {
            if !self.is_set() {
                return Ok(());
            }
            for (flag, b) in [("--from", &self.from), ("--to", &self.to)] {
                if let Some(b) = b.as_ref().filter(|b| b.len() != key.columns.len()) {
                    bail!(
                        "{flag} names {} column(s), and the key has {} ({}): a bound names each, \
                         comma-separated",
                        b.len(),
                        key.columns.len(),
                        key.columns.join(", ")
                    );
                }
            }
            for (i, (c, ty)) in key.columns.iter().zip(&key.types).enumerate() {
                let base = ty.split(['(', ' ']).next().unwrap_or(ty);
                let Some((least, most)) = integer_range(base, ty.contains("unsigned")) else {
                    bail!(
                        "key column `{c}` is {ty}: a key range keeps to keys of integers, whose \
                         order is the same here as in the source. A text key orders by its \
                         collation, which the table does not hold (not yet)"
                    );
                };
                // A bound the column cannot hold is refused here, in these words, rather than
                // by the database's cast of it.
                for (flag, b) in [("--from", &self.from), ("--to", &self.to)] {
                    if let Some(v) = b.as_ref().map(|b| b[i]).filter(|v| *v < least || *v > most) {
                        bail!(
                            "{flag}: {v} is out of the range of key column `{c}` ({ty}: \
                             {least} to {most})"
                        );
                    }
                }
            }
            Ok(())
        }

        /// Whether a key (its joined text) is in the range. A key that is not integers is not.
        fn holds(&self, key: &str) -> bool {
            let Ok(k) = key_parts(key)
                .iter()
                .map(|p| p.parse::<i128>())
                .collect::<std::result::Result<Vec<_>, _>>()
            else {
                return false;
            };
            self.from.as_ref().map_or(true, |f| &k >= f)
                && self.to.as_ref().map_or(true, |t| &k < t)
        }

        fn to_json(&self) -> Value {
            if !self.is_set() {
                return Value::Null;
            }
            json!({ "from": self.lower_text(), "to": self.upper_text() })
        }
    }

    /// The values a key column of an integer type holds (`unsigned`: a MySQL column's), or none
    /// for a type that is not an integer's. A range keeps to integer keys, whose order is the
    /// same in the source as here.
    fn integer_range(base: &str, unsigned: bool) -> Option<(i128, i128)> {
        let bits = match base {
            "tinyint" => 8,
            "smallint" => 16,
            "mediumint" => 24,
            "integer" | "int" => 32,
            "bigint" => 64,
            _ => return None,
        };
        Some(if unsigned {
            (0, (1i128 << bits) - 1)
        } else {
            (-(1i128 << (bits - 1)), (1i128 << (bits - 1)) - 1)
        })
    }

    /// What a comparison found, before or after the second read.
    #[derive(Debug, Default)]
    struct Findings {
        missing: Vec<String>,
        extra: Vec<String>,
        differ: Vec<String>,
        moved: u64,
        compared: u64,
    }

    impl Findings {
        fn is_empty(&self) -> bool {
            self.missing.is_empty() && self.extra.is_empty() && self.differ.is_empty()
        }

        fn count(&self) -> usize {
            self.missing.len() + self.extra.len() + self.differ.len()
        }
    }

    /// Compare `source` (read at `lsn`) with `table`. `extra` only where `whole`: the source was
    /// read to its end (or the whole of a sample).
    fn compare(source: &Side, table: &Side, lsn: Option<u64>, whole: bool) -> Findings {
        // A row changed after the read: the table is ahead for that key, not wrong.
        let moved = |t: &Entry| match (t.version, lsn) {
            (Some(v), Some(l)) => v > l as i64,
            _ => false,
        };
        let mut f = Findings::default();
        for (k, s) in source {
            match table.get(k) {
                None => f.missing.push(k.clone()),
                Some(t) if t.hash != s.hash => {
                    if moved(t) {
                        f.moved += 1;
                    } else {
                        f.differ.push(k.clone());
                    }
                }
                Some(_) => f.compared += 1,
            }
        }
        if whole {
            for (k, t) in table {
                if !source.contains_key(k) {
                    if moved(t) {
                        f.moved += 1;
                    } else {
                        f.extra.push(k.clone());
                    }
                }
            }
        }
        f
    }

    /// Of the first read's candidates, those the second read (of the candidates' keys alone)
    /// finds again in the same way. The second read's keys are the candidates, which the first
    /// counted as none of `moved`, so its `moved` adds no key twice.
    fn confirm(first: &Findings, source: &Side, table: &Side, lsn: Option<u64>) -> Findings {
        let again = compare(source, table, lsn, true);
        let keep = |was: &[String], now: &[String]| -> Vec<String> {
            let now: HashSet<&String> = now.iter().collect();
            was.iter().filter(|k| now.contains(k)).cloned().collect()
        };
        Findings {
            missing: keep(&first.missing, &again.missing),
            extra: keep(&first.extra, &again.extra),
            differ: keep(&first.differ, &again.differ),
            moved: first.moved + again.moved,
            compared: first.compared,
        }
    }

    /// Of the keys still found, those whose row in the source is not what it was at the second
    /// read (`then`; `now` is a read made after the table's) changed while the table was read
    /// again: the table may be ahead of `then` for them, not wrong. Counted as `moved`, not as
    /// findings. (A change since writes the whole row, so it leaves none of them wrong.)
    fn changed_since(found: &mut Findings, then: &Side, now: &Side) {
        let before = found.count();
        let row = |side: &Side, k: &String| side.get(k).map(|e| e.hash);
        for keys in [&mut found.missing, &mut found.extra, &mut found.differ] {
            keys.retain(|k| row(then, k) == row(now, k));
        }
        found.moved += (before - found.count()) as u64;
    }

    /// A key verify can read back from the source by its text: the table's `merge_on` is the
    /// source's primary key, column for column and in its order, each column copied as it is
    /// (no `from` of its own, no transform) and of a type whose text both sides write alike.
    fn check_key(spec: &DatasetSpec, key: &SeedKey, types: &[&str]) -> Result<()> {
        if spec.output.merge_on != key.columns {
            bail!(
                "`sync verify` reads a key back from the source by its text: it needs \
                 `output.merge_on` to be the source's primary key, column for column and in its \
                 order ({}); the spec's is ({})",
                key.columns.join(", "),
                spec.output.merge_on.join(", ")
            );
        }
        for (c, ty) in key.columns.iter().zip(&key.types) {
            let base = ty
                .split(" COLLATE ")
                .next()
                .unwrap_or(ty)
                .split('(')
                .next()
                .unwrap_or(ty)
                .trim()
                .trim_end_matches(" unsigned");
            if !types.contains(&base) {
                bail!(
                    "key column `{c}` is {base}: `sync verify` reads back keys of these types, \
                     whose text either side writes alike: {} (not yet {base})",
                    types.join(", ")
                );
            }
            if let Some(col) = spec.columns.iter().find(|x| &x.name == c) {
                let copied = col.from.as_deref().map_or(true, |f| f == format!("$.{c}"))
                    && col.transform.is_none();
                if !copied {
                    bail!(
                        "key column `{c}` is shaped from the source's (a `from` or a transform of \
                         its own): `sync verify` reads a key back by the source's own text"
                    );
                }
            }
        }
        Ok(())
    }

    /// The columns compared: every column the spec shapes, except what only the feed gives (the
    /// preset's version and time columns, the op and change columns, the topic's own metadata).
    fn compared_columns(
        spec: &DatasetSpec,
        shaped: &shapeshift_core::SchemaRef,
    ) -> Vec<(String, DataType)> {
        // The op column (a changelog's), and the column a merge reads each change's kind from and
        // drops before writing.
        let mut feed_only: Vec<String> = vec![
            shapeshift_core::OP_COLUMN.to_string(),
            shapeshift_core::CHANGE_COLUMN.to_string(),
        ];
        if let Some(p) = spec.changes.as_ref().and_then(|c| c.preset) {
            feed_only.extend(p.columns().iter().map(|(n, _, _)| n.to_string()));
        }
        // A column that reads what the topic adds to each record (`source.kafka.metadata`): a seed
        // row has none of it.
        if let Some(m) = spec.source.kafka.as_ref().and_then(|k| k.metadata.as_ref()) {
            for field in [&m.partition, &m.offset, &m.key, &m.timestamp]
                .into_iter()
                .flatten()
            {
                let path = format!("$.{field}");
                for c in &spec.columns {
                    if c.from.as_deref() == Some(path.as_str())
                        || (c.from.is_none() && &c.name == field)
                    {
                        feed_only.push(c.name.clone());
                    }
                }
            }
        }
        shaped
            .fields()
            .iter()
            .filter(|f| !feed_only.iter().any(|n| n == f.name()))
            .map(|f| (f.name().clone(), f.data_type().clone()))
            .collect()
    }

    /// The source's rows, shaped as a seed's are, digested.
    struct Shaping<'a> {
        spec: &'a DatasetSpec,
        source: &'a Src,
        keys: Vec<String>,
        compared: Vec<(String, DataType)>,
        digests: &'a SpecDigests,
        sample: u64,
        rejected: u64,
    }

    impl Shaping<'_> {
        fn digest(&mut self, rows: Vec<Value>, into: &mut Side) -> Result<()> {
            let mut shaper = Shaper::from_spec(self.spec, &[]).map_err(anyhow::Error::from)?;
            let now = shapeshift_iceberg::snapshot_timestamp_ms();
            for row in rows {
                let rec = self.source.record(row, now);
                if let shapeshift_core::PushOutcome::Rejected(_) =
                    shaper.push(&rec).map_err(anyhow::Error::from)?
                {
                    self.rejected += 1;
                }
            }
            let Some(batch) = shaper.flush().map_err(anyhow::Error::from)? else {
                return Ok(());
            };
            let cols = DigestColumns {
                keys: &self.keys,
                compared: &self.compared,
                version: None,
            };
            let rows = digest_rows(&batch, &cols).map_err(anyhow::Error::from)?;
            for (d, spec) in rows.into_iter().zip(spec_digests(self.digests, &batch)) {
                if sampled(&d.key, self.sample) {
                    into.insert(
                        d.key,
                        Entry {
                            hash: d.hash,
                            version: None,
                            spec,
                        },
                    );
                }
            }
            Ok(())
        }
    }

    /// Every row's digest under the spec, or none for any where it was refused.
    fn spec_digests(digests: &SpecDigests, batch: &RecordBatch) -> Vec<Option<u64>> {
        match digests.of(batch) {
            Some(d) => d.into_iter().map(Some).collect(),
            None => vec![None; batch.num_rows()],
        }
    }

    fn sampled(key: &str, n: u64) -> bool {
        n <= 1 || key_hash(key) % n == 0
    }

    /// The table's live rows, digested: every sampled key, or those `only` names. A table in a
    /// REST catalog is loaded through it on each read, so a second read sees it as it then is.
    fn read_table(
        spec: &DatasetSpec,
        keys: &[String],
        (compared, digests): (&[(String, DataType)], &SpecDigests),
        version: Option<&str>,
        sample: u64,
        only: Option<&dyn Fn(&str) -> bool>,
        insecure_catalog: bool,
    ) -> Result<Side> {
        let cols = DigestColumns {
            keys,
            compared,
            version,
        };
        let mut side = Side::new();
        let mut each = |b: RecordBatch| -> shapeshift_core::Result<()> {
            for (d, spec) in digest_rows(&b, &cols)?
                .into_iter()
                .zip(spec_digests(digests, &b))
            {
                let wanted = match only {
                    Some(keep) => keep(&d.key),
                    None => true,
                };
                if wanted && sampled(&d.key, sample) {
                    side.insert(
                        d.key,
                        Entry {
                            hash: d.hash,
                            version: d.version,
                            spec,
                        },
                    );
                }
            }
            Ok(())
        };
        if let Some(cat) = &spec.output.catalog {
            let target = crate::CatalogTarget {
                spec: cat,
                insecure: insecure_catalog,
            };
            live_batches_in_catalog(target, &mut each)?;
        } else if crate::looks_like_url(&spec.output.path) {
            live_batches_in_store(&spec.output.path, &mut each)?;
        } else {
            shapeshift_iceberg::for_each_live_batch_local(&spec.output.path, &mut each)
                .map_err(anyhow::Error::from)?;
        }
        Ok(side)
    }

    /// The live rows of the table a REST catalog names, as the catalog has it now.
    #[cfg(feature = "object_store")]
    fn live_batches_in_catalog(
        catalog: crate::CatalogTarget<'_>,
        each: &mut dyn FnMut(RecordBatch) -> shapeshift_core::Result<()>,
    ) -> Result<()> {
        let conn = catalog.connection()?;
        shapeshift_objstore::for_each_live_batch_in_catalog(&conn, &catalog.spec.table, each)
            .map(|_| ())
            .map_err(anyhow::Error::from)
    }

    #[cfg(not(feature = "object_store"))]
    fn live_batches_in_catalog(
        catalog: crate::CatalogTarget<'_>,
        _each: &mut dyn FnMut(RecordBatch) -> shapeshift_core::Result<()>,
    ) -> Result<()> {
        // The URI is not repeated: it may carry credentials.
        bail!(
            "reading {} through a REST catalog needs a build with `--features object_store`",
            catalog.spec.table
        )
    }

    #[cfg(feature = "object_store")]
    fn live_batches_in_store(
        url: &str,
        each: &mut dyn FnMut(RecordBatch) -> shapeshift_core::Result<()>,
    ) -> Result<()> {
        shapeshift_objstore::for_each_live_batch_iceberg(url, each)
            .map(|_| ())
            .map_err(anyhow::Error::from)
    }

    #[cfg(not(feature = "object_store"))]
    fn live_batches_in_store(
        url: &str,
        _each: &mut dyn FnMut(RecordBatch) -> shapeshift_core::Result<()>,
    ) -> Result<()> {
        bail!("reading the table at {url} needs a build with `--features object_store`")
    }

    /// Wait until the table has applied what the source held when read at `lsn`: the capture
    /// past it (by its slot, or by a wait), then the table at its feed's end as it stood then
    /// (a topic's ends, or a log's head), read once (a mark, which a busy feed does not move).
    fn settle(
        how: Settle,
        spec: &DatasetSpec,
        source: &Src,
        lsn: Option<u64>,
        deadline: Instant,
        access: &crate::SourceAccess,
        insecure_catalog: bool,
    ) -> Result<()> {
        let late = |what: &str| {
            anyhow!(
                "{what} within --settle-timeout: is the table's sync running? A difference now \
                 would be only lag, so none is counted"
            )
        };
        match how {
            Settle::None => return Ok(()),
            Settle::Time(d) => {
                if Instant::now() + d > deadline {
                    bail!(
                        "--settle {} s is longer than what --settle-timeout leaves for it: settling \
                         for less would count lag as a difference",
                        d.as_secs()
                    );
                }
                std::thread::sleep(d);
            }
            #[cfg(not(feature = "postgres"))]
            Settle::Position => {
                let _ = (source, lsn);
                bail!("--settle position reads a Postgres capture's slot, which this build cannot")
            }
            #[cfg(feature = "postgres")]
            Settle::Position => {
                let Some(source) = source.postgres() else {
                    bail!(
                        "--settle position reads a Postgres capture's slot: a MySQL seed settles \
                         by a duration (`--settle 2m`) or `none`"
                    );
                };
                let slot = spec
                    .sync
                    .as_ref()
                    .and_then(|s| s.slot.as_ref())
                    .expect("settle_of: position needs a slot");
                let lsn = lsn.ok_or_else(|| {
                    anyhow!(
                        "the seed's server did not say its WAL position when read, so the read \
                         cannot be settled by position: settle by a duration (`--settle 2m`)"
                    )
                })?;
                loop {
                    let state = source
                        .slot(&slot.name, shapeshift_source_postgres::SLOT_TIMEOUT)
                        .map_err(anyhow::Error::from)?;
                    let Some(r) = state.slot else {
                        bail!(
                            "no slot `{}` on the seed's server to settle by: see `shapeshift sync \
                             slot`",
                            slot.name
                        );
                    };
                    let Some(confirmed) = r.confirmed_lsn else {
                        bail!(
                            "slot `{}` confirms no position (a physical slot?): settle by a \
                             duration (`--settle 2m`)",
                            slot.name
                        );
                    };
                    if confirmed >= lsn {
                        break;
                    }
                    if Instant::now() >= deadline {
                        return Err(late(
                            "the capture did not confirm its slot past the read (a capture with \
                             no heartbeat confirms only when its own tables change)",
                        ));
                    }
                    std::thread::sleep(SETTLE_POLL);
                }
            }
        }
        // Everything before the read is in the feed now: its end, read once, is the mark the
        // table must reach.
        let ends = feed_ends(spec, access, insecure_catalog)?;
        loop {
            if table_behind(spec, &ends, insecure_catalog)? == 0 {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(late("the table did not apply its feed to where it stood"));
            }
            std::thread::sleep(SETTLE_POLL);
        }
    }

    /// Where the table's feed ends: a topic's ends, or a log's head (its next record's number).
    enum FeedEnds {
        Topic(TopicEnds),
        /// The log's head, and its id (`log <id>`, as the table's position names it).
        Log {
            head: u64,
            of: String,
        },
    }

    /// The table's feed's end now. A log's is checked to be the table's: its position, read
    /// first, is in this log and not past its head, which never goes back.
    fn feed_ends(
        spec: &DatasetSpec,
        access: &crate::SourceAccess,
        insecure_catalog: bool,
    ) -> Result<FeedEnds> {
        match &spec.source.log {
            Some(log) => {
                let before = table_position(spec, insecure_catalog)?;
                let (head, of) = log_head(&log.path)?;
                log_mark_checked(before.as_ref(), head, &of)?;
                Ok(FeedEnds::Log { head, of })
            }
            None => topic_ends(spec, access).map(FeedEnds::Topic),
        }
    }

    /// The position the table records now, of its feed's kind.
    fn table_position(spec: &DatasetSpec, insecure_catalog: bool) -> Result<Option<Value>> {
        let meta = crate::table_metadata(spec, insecure_catalog)?;
        Ok(meta
            .as_ref()
            .map(|m| shapeshift_iceberg::table_source_position(m, spec.feed_kind()))
            .transpose()
            .map_err(anyhow::Error::from)?
            .flatten())
    }

    /// What of a log, up to the mark `head`, waits past the table's position `at` (`{"at": n,
    /// "of": "log <id>"}`: the number of the record after the last the table holds). None once
    /// the table is at the mark or past it: the log grows on while the table catches up. A
    /// position in another log (`of`) is refused.
    fn log_behind(head: u64, of: &str, at: Option<&Value>) -> Result<u64> {
        if let Some(theirs) = at.and_then(|p| p["of"].as_str()).filter(|t| *t != of) {
            bail!(
                "the table's position is in `{theirs}`, and `source.log` is `{of}`: is it the \
                 log the table follows?"
            );
        }
        Ok(head.saturating_sub(at.and_then(|p| p["at"].as_u64()).unwrap_or(0)))
    }

    /// Whether the table's position `before`, read before the log's head was, is in this log:
    /// in it by its id, and not past `head` (a log's head never goes back, so a position past it
    /// is another log's, one made again at the path, say).
    fn log_mark_checked(before: Option<&Value>, head: u64, of: &str) -> Result<()> {
        // The id is checked by `log_behind`, so that it is checked in one place.
        log_behind(head, of, before)?;
        let at = before.and_then(|p| p["at"].as_u64()).unwrap_or(0);
        if at > head {
            bail!(
                "the table's position, record {at}, is past the head of its log (record {head}): \
                 is `source.log` the log the table follows?"
            );
        }
        Ok(())
    }

    /// Where the log at `path` ends (on this machine's disk, or in an object store), and which
    /// log it is (`log <id>`). A place with no id is no log.
    #[cfg(feature = "log")]
    fn log_head(path: &str) -> Result<(u64, String)> {
        crate::log_head(path)
    }

    #[cfg(not(feature = "log"))]
    fn log_head(path: &str) -> Result<(u64, String)> {
        bail!(
            "settling against the table's log ({path}) needs a build with `--features log` (or \
             `--settle none`)"
        )
    }

    /// What of `ends` waits past the position the table records now.
    fn table_behind(spec: &DatasetSpec, ends: &FeedEnds, insecure_catalog: bool) -> Result<u64> {
        let at = table_position(spec, insecure_catalog)?;
        match ends {
            FeedEnds::Log { head, of } => log_behind(*head, of, at.as_ref()),
            FeedEnds::Topic(ends) => topic_behind(ends, at),
        }
    }

    #[cfg(feature = "kafka")]
    type TopicEnds = shapeshift_source_kafka::TopicEnds;
    /// A build without Kafka reads no topic: `topic_ends` refuses before one is needed.
    #[cfg(not(feature = "kafka"))]
    struct TopicEnds;

    /// The table's topic's ends now.
    #[cfg(feature = "kafka")]
    fn topic_ends(spec: &DatasetSpec, access: &crate::SourceAccess) -> Result<TopicEnds> {
        let kafka = spec
            .source
            .kafka
            .as_ref()
            .ok_or_else(|| anyhow!("a sync's feed is a topic (`source.kafka`)"))?;
        shapeshift_source_kafka::topic_ends(
            kafka,
            shapeshift_source_kafka::KafkaOptions {
                hosts: access.hosts.clone(),
                insecure: access.insecure,
                ordered_by_offset: spec.orders_by_kafka_offset(),
            },
        )
        .map_err(anyhow::Error::from)
    }

    #[cfg(not(feature = "kafka"))]
    fn topic_ends(_spec: &DatasetSpec, _access: &crate::SourceAccess) -> Result<TopicEnds> {
        bail!(
            "settling against the table's topic needs a build with `--features kafka` (or \
             `--settle none`)"
        )
    }

    /// What of a topic's `ends` waits past the position `at` the table records.
    #[cfg(feature = "kafka")]
    fn topic_behind(ends: &TopicEnds, at: Option<Value>) -> Result<u64> {
        // As the table records it, `{"at": …, "of": …}`: the position is inside.
        let at = at
            .map(|v| shapeshift_core::Position::from_json(&v))
            .transpose()
            .map_err(anyhow::Error::from)?;
        shapeshift_source_kafka::waiting_at(ends, at.as_ref()).map_err(anyhow::Error::from)
    }

    #[cfg(not(feature = "kafka"))]
    fn topic_behind(_ends: &TopicEnds, _at: Option<Value>) -> Result<u64> {
        Ok(0)
    }

    /// `sync verify`.
    pub(crate) fn verify(a: VerifyArgs) -> Result<()> {
        let text = std::fs::read_to_string(&a.spec)
            .map_err(|e| anyhow!("reading {}: {e}", a.spec.display()))?;
        let spec = DatasetSpec::decode(&text)?;
        spec.validate()?;
        // A metrics file is labelled by the dataset, whether or not the comparison is made.
        if a.metrics_file.is_some() {
            crate::report_dataset(&spec.dataset);
        }
        let Some(sync) = &spec.sync else {
            bail!("the spec keeps no table level (`sync:`): there is nothing to verify it against");
        };
        if spec.schema != SchemaMode::Strict {
            bail!(
                "`sync verify` compares the columns the spec declares: it needs `schema: strict` \
                 (a spec that infers its columns is not verified yet)"
            );
        }
        if a.sample == 0 {
            bail!("--sample is at least 1 (every key)");
        }
        let range = KeyRange::parse(a.from.as_deref(), a.to.as_deref())?;
        // A MySQL capture has no slot (`sync.slot` is refused with a MySQL seed): its table
        // settles by a duration or not at all, which a topic's settling must be told.
        let mysql_seed = sync.seed.mysql.is_some();
        if mysql_seed
            && spec.source.log.is_none()
            && matches!(a.settle.as_deref().map(str::trim), None | Some("position"))
        {
            bail!(
                "a MySQL seed's table settles by a duration (`--settle 2m`, the capture's lag at \
                 most) or `--settle none`: a MySQL capture has no slot to settle by"
            );
        }
        let how = settle_of(
            a.settle.as_deref(),
            sync.slot.is_some(),
            spec.source.log.is_some(),
        )?;
        let timeout = shapeshift_core::duration_ms(&a.settle_timeout)
            .map_err(|e| anyhow!("--settle-timeout: {e}"))?;
        let access = crate::SourceAccess {
            insecure: a.insecure_source,
            hosts: a.source_hosts.clone(),
        };
        let source = Src::open(&spec, &access)?;
        if range.is_set() {
            // The key's columns and types, from a row read without the range, so a range the
            // key cannot take is refused in these words before a bound is cast to it.
            let first = source.chunk(None, &KeyRange::default(), None, 1)?;
            check_key(&spec, &first.key, source.key_types())?;
            range.check(&first.key)?;
        }
        let keys = spec.output.merge_on.clone();
        let shaped_schema = Shaper::from_spec(&spec, &[])
            .map_err(anyhow::Error::from)?
            .schema();
        let compared = compared_columns(&spec, &shaped_schema);
        let digests = SpecDigests::new(&compared);
        // The table's version, against where the read stood: only where a read says where.
        let version = spec
            .changes
            .as_ref()
            .and_then(|c| c.order_by.first().cloned())
            .or_else(|| {
                spec.changes
                    .as_ref()
                    .and_then(|c| c.preset)
                    .and_then(|p| p.defaults().order_by.first().map(|s| s.to_string()))
            })
            .filter(|_| source.positioned());
        let mut shaping = Shaping {
            spec: &spec,
            source: &source,
            keys: keys.clone(),
            compared: compared.clone(),
            digests: &digests,
            sample: a.sample,
            rejected: 0,
        };

        // 1. The source, in key order, a chunk at a time.
        let mut src = Side::new();
        let (mut after, mut key, mut lsn) = (None::<Vec<String>>, None::<SeedKey>, None::<u64>);
        let (mut read, mut whole) = (0u64, false);
        loop {
            let chunk = source.chunk(after.as_deref(), &range, key.as_ref(), sync.chunk())?;
            if key.is_none() {
                check_key(&spec, &chunk.key, source.key_types())?;
            }
            lsn = lsn.max(chunk.head_lsn);
            read += chunk.rows.len() as u64;
            key = Some(chunk.key.clone());
            after = chunk.last.clone().or(after);
            shaping.digest(chunk.rows, &mut src)?;
            if chunk.done {
                whole = true;
                break;
            }
            if a.limit.is_some_and(|n| src.len() as u64 >= n) {
                break;
            }
        }
        let key = key.expect("a seed chunk names its key");

        // 2. Settled, the table.
        let deadline = Instant::now() + Duration::from_millis(timeout.max(0) as u64);
        settle(
            how,
            &spec,
            &source,
            lsn,
            deadline,
            &access,
            a.insecure_catalog,
        )?;
        // The table's keys: those the source read, where it stopped short (`--limit`); else
        // those in the range, which the source read to its end.
        let only_read = |k: &str| src.contains_key(k);
        let in_range = |k: &str| range.holds(k);
        let only: Option<&dyn Fn(&str) -> bool> = if !whole {
            Some(&only_read)
        } else if range.is_set() {
            Some(&in_range)
        } else {
            None
        };
        let table = read_table(
            &spec,
            &keys,
            (&compared, &digests),
            version.as_deref(),
            a.sample,
            only,
            a.insecure_catalog,
        )?;
        let first = compare(&src, &table, lsn, whole);
        // Of the first read of each side, whatever the second one settles.
        let checksum = digests.report(
            src.values().filter_map(|e| e.spec),
            table.values().filter_map(|e| e.spec),
        );
        let candidates = first.count();

        // 3. A second read of each candidate, settled again; past MAX_CANDIDATES, the
        // differences are reported as found, unconfirmed.
        let confirmed = candidates <= MAX_CANDIDATES;
        // How many keys of `extra` (the table's, which the source did not return) the second
        // read sends the source: reported, so a run whose stderr is not kept can tell.
        let mut extra_keys_sent = 0;
        let found = if first.is_empty() || !confirmed {
            first
        } else {
            let wanted: HashSet<String> = first
                .missing
                .iter()
                .chain(&first.differ)
                .chain(&first.extra)
                .cloned()
                .collect();
            let parts: Vec<Vec<String>> = wanted.iter().map(|k| key_parts(k)).collect();
            // The count is of keys this read sends. This branch is the second read itself:
            // past `MAX_CANDIDATES` it is not entered, and nothing is sent or warned of. And
            // `wanted` is every candidate, unfiltered: `compare` puts each key in exactly one
            // of `missing`, `differ` and `extra`, so `wanted` holds all `first.extra.len()`
            // keys of `extra`, each once, and `rows_by_key` sends them all.
            extra_keys_sent = first.extra.len();
            if let Some(w) = no_keys_warning(a.no_keys, extra_keys_sent) {
                eprintln!("{w}");
            }
            let mut src2 = Side::new();
            let mut lsn2 = lsn;
            let head =
                source.rows_by_key(&parts, &key, &mut |rows| shaping.digest(rows, &mut src2))?;
            lsn2 = lsn2.max(head);
            src2.retain(|k, _| wanted.contains(k));
            settle(
                how,
                &spec,
                &source,
                lsn2,
                deadline,
                &access,
                a.insecure_catalog,
            )?;
            let only = |k: &str| wanted.contains(k);
            let table2 = read_table(
                &spec,
                &keys,
                (&compared, &digests),
                version.as_deref(),
                a.sample,
                Some(&only),
                a.insecure_catalog,
            )?;
            let mut found = confirm(&first, &src2, &table2, lsn2);
            // A row may have changed in the source while the table was settled and read again:
            // the table is then right to differ from the second read. (Postgres says where a
            // read stood, which excuses most; MySQL does not.) The source is read once more, and
            // a key whose row is not the same now is not a finding. Under `--no-keys` the keys of
            // `extra`, the table's own, are not sent a second time: those stay as found.
            let extra: &[String] = if a.no_keys { &[] } else { &found.extra };
            let parts: Vec<Vec<String>> = (found.missing.iter())
                .chain(&found.differ)
                .chain(extra)
                .map(|k| key_parts(k))
                .collect();
            if !parts.is_empty() {
                let mut src3 = Side::new();
                // A third read that fails leaves the findings as the second read confirmed them.
                match source.rows_by_key(&parts, &key, &mut |rows| shaping.digest(rows, &mut src3))
                {
                    Ok(_) => changed_since(&mut found, &src2, &src3),
                    Err(e) => tracing::warn!(
                        "the source could not be read a third time for the keys still found \
                         ({e:#}): reported as the second read found them"
                    ),
                }
            }
            found
        };

        let shown = |v: &[String]| -> Value {
            if a.no_keys {
                json!({ "count": v.len() })
            } else {
                json!({
                    "count": v.len(),
                    "keys": v.iter().take(KEYS_SHOWN).collect::<Vec<_>>(),
                })
            }
        };
        let doc = json!({
            "summary_version": crate::SUMMARY_VERSION,
            "command": "sync verify",
            "dataset": spec.dataset,
            "ok": found.is_empty(),
            "settled_by": how.name(),
            "source_lsn": lsn,
            "source_rows": read,
            "sampled": src.len(),
            "sample": a.sample,
            "range": range.to_json(),
            "whole": whole,
            "compared": found.compared,
            "moved": found.moved,
            "rejected": shaping.rejected,
            "candidates": candidates,
            "confirmed": confirmed,
            "missing": shown(&found.missing),
            "extra": shown(&found.extra),
            "extra_keys_sent": extra_keys_sent,
            "differ": shown(&found.differ),
            "checksum": checksum,
        });
        if a.metrics_file.is_some() {
            crate::report_summary(&doc);
        }
        if a.summary_json {
            println!("{doc}");
        } else {
            println!(
                "{}: {} source row(s) read, {} compared ({} sampled, one in {}), settled by {}",
                spec.dataset,
                read,
                found.compared,
                src.len(),
                a.sample,
                how.name()
            );
            if range.is_set() {
                let show = |b: Option<Vec<String>>| b.map_or("…".to_string(), |b| b.join(","));
                println!(
                    "  keys in [{}, {}) alone",
                    show(range.lower_text()),
                    show(range.upper_text())
                );
            }
            for (what, v) in [
                ("missing from the table", &found.missing),
                ("in the table, not the source", &found.extra),
                ("differ", &found.differ),
            ] {
                if v.is_empty() {
                    continue;
                }
                if a.no_keys {
                    println!("  {} key(s) {what}", v.len());
                } else {
                    println!(
                        "  {} key(s) {what}: {}",
                        v.len(),
                        v.iter()
                            .take(KEYS_SHOWN)
                            .cloned()
                            .collect::<Vec<_>>()
                            .join(", ")
                    );
                }
            }
            if !confirmed {
                println!(
                    "  {candidates} differences, too many to read again one by one: reported as \
                     found on the first read"
                );
            }
            if found.moved > 0 {
                println!(
                    "  {} key(s) changed after the read (not counted)",
                    found.moved
                );
            }
            if !whole {
                println!("  stopped at --limit: keys past it, and extra keys, were not compared");
            }
        }
        if found.is_empty() {
            Ok(())
        } else {
            Err(Found(format!(
                "{} {}finding(s): the table differs from its source",
                found.count(),
                if confirmed {
                    "confirmed "
                } else {
                    "unconfirmed "
                }
            ))
            .into())
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn no_keys_warns_only_when_an_extras_key_is_sent() {
            // Without --no-keys, or with no extra to read again: nothing to warn of.
            assert_eq!(no_keys_warning(false, 3), None);
            assert_eq!(no_keys_warning(true, 0), None);
            let w = no_keys_warning(true, 2).unwrap();
            assert!(w.starts_with("warning: --no-keys leaves keys out of the report only"));
            assert!(w.contains("to confirm 2 extra key(s)"), "{w}");
            assert!(w.contains("sends them to the source"), "{w}");
        }

        fn e(hash: u64, version: Option<i64>) -> Entry {
            let spec = None;
            Entry {
                hash,
                version,
                spec,
            }
        }

        fn side(rows: &[(&str, Entry)]) -> Side {
            rows.iter().map(|(k, v)| (k.to_string(), *v)).collect()
        }

        #[test]
        fn a_key_range_keeps_to_integer_keys_from_one_and_before_the_other() {
            let r = KeyRange::parse(Some("10"), Some("20")).unwrap();
            assert!(r.holds("10") && r.holds("19") && !r.holds("20") && !r.holds("9"));
            assert_eq!(r.to_json(), json!({ "from": ["10"], "to": ["20"] }));
            // Either bound left out; a negative key; a key not of integers is outside.
            let from = KeyRange::parse(Some("-5"), None).unwrap();
            assert!(from.holds("-5") && from.holds("999") && !from.holds("-6"));
            assert!(!from.holds("abc"));
            let to = KeyRange::parse(None, Some(" 3 ")).unwrap();
            assert!(to.holds("-100") && !to.holds("3"));
            // A composite key, compared column by column (its parts joined as a key's are).
            let r = KeyRange::parse(Some("7,1000"), Some("8,0")).unwrap();
            assert!(r.holds("7\u{1f}1000") && r.holds("7\u{1f}99999"));
            assert!(!r.holds("7\u{1f}999") && !r.holds("8\u{1f}0"));
            assert_eq!(KeyRange::parse(None, None).unwrap().to_json(), Value::Null);
            // Refused: a part that is not an integer, an empty part, a range that holds nothing,
            // bounds of different widths.
            for (f, t) in [
                (Some("a"), None),
                (Some("1,"), None),
                (Some("5"), Some("5")),
                (Some("1"), Some("2,0")),
            ] {
                assert!(KeyRange::parse(f, t).is_err(), "{f:?} {t:?}");
            }
        }

        #[test]
        fn a_key_range_needs_a_key_of_integers_named_column_by_column() {
            let key = |types: &[&str]| SeedKey {
                columns: (0..types.len()).map(|i| format!("c{i}")).collect(),
                types: types.iter().map(|t| t.to_string()).collect(),
            };
            let r = KeyRange::parse(Some("1,2"), None).unwrap();
            r.check(&key(&["integer", "bigint"])).unwrap();
            r.check(&key(&["int", "bigint unsigned"])).unwrap();
            let e = r.check(&key(&["bigint"])).unwrap_err().to_string();
            assert!(e.contains("names 2 column(s), and the key has 1"), "{e}");
            let e = r
                .check(&key(&["integer", "text COLLATE pg_catalog.\"default\""]))
                .unwrap_err()
                .to_string();
            assert!(e.contains("keeps to keys of integers"), "{e}");
            assert!(r.check(&key(&["bigint", "varchar(20)"])).is_err());
            // No range: any key.
            KeyRange::default().check(&key(&["uuid"])).unwrap();
            // A bound the column cannot hold, refused in these words, not by the database.
            let big = KeyRange::parse(None, Some("9223372036854775808")).unwrap();
            let e = big.check(&key(&["bigint"])).unwrap_err().to_string();
            assert!(
                e.contains("--to: 9223372036854775808 is out of the range"),
                "{e}"
            );
            big.check(&key(&["bigint unsigned"])).unwrap();
            let neg = KeyRange::parse(Some("-1"), None).unwrap();
            assert!(neg.check(&key(&["int unsigned"])).is_err());
            neg.check(&key(&["integer"])).unwrap();
            let small = KeyRange::parse(Some("0,32768"), None).unwrap();
            assert!(small.check(&key(&["bigint", "smallint"])).is_err());
        }

        #[test]
        fn a_key_missing_extra_or_differing_is_a_finding_and_one_changed_after_the_read_is_not() {
            let source = side(&[
                ("1", e(10, None)),
                ("2", e(20, None)),
                ("3", e(30, None)),
                ("5", e(50, None)),
            ]);
            let table = side(&[
                ("1", e(10, Some(90))),  // the same
                ("2", e(21, Some(95))),  // differs, applied before the read
                ("3", e(31, Some(150))), // differs, changed after the read (at 100): moved
                ("4", e(40, Some(80))),  // the source has no such key
                ("6", e(60, Some(200))), // inserted after the read: moved
            ]);
            let f = compare(&source, &table, Some(100), true);
            assert_eq!(f.missing, ["5"]);
            assert_eq!(f.differ, ["2"]);
            assert_eq!(f.extra, ["4"]);
            assert_eq!((f.moved, f.compared), (2, 1));
            // A bounded read sees no extra key.
            let f = compare(&source, &table, Some(100), false);
            assert!(f.extra.is_empty());
            assert_eq!(f.moved, 1);
            // No position: nothing is moved, every difference a candidate.
            let f = compare(&source, &table, None, true);
            assert_eq!((f.differ.len(), f.moved), (2, 0));
        }

        #[test]
        fn only_a_candidate_found_again_the_same_way_is_confirmed() {
            let first = Findings {
                missing: vec!["5".into(), "7".into()],
                extra: vec!["4".into()],
                differ: vec!["2".into(), "8".into()],
                moved: 1,
                compared: 10,
            };
            // Second read: 5 still missing; 7 now in the table; 4 deleted from the table since;
            // 2 still differs; 8 now changed past the second read.
            let source = side(&[
                ("5", e(50, None)),
                ("7", e(70, None)),
                ("2", e(20, None)),
                ("8", e(80, None)),
            ]);
            let table = side(&[
                ("7", e(70, Some(10))),
                ("2", e(22, Some(10))),
                ("8", e(81, Some(500))),
            ]);
            let c = confirm(&first, &source, &table, Some(300));
            assert_eq!(c.missing, ["5"]);
            assert!(c.extra.is_empty());
            assert_eq!(c.differ, ["2"]);
            assert_eq!(c.moved, 2);
        }

        #[test]
        fn a_row_the_source_changed_since_the_second_read_is_no_finding() {
            // At the second read: 5 and 6 missing from the table, 7 only the table's, 2 and 3
            // differing.
            let then = side(&[
                ("5", e(50, None)),
                ("6", e(60, None)),
                ("2", e(20, None)),
                ("3", e(30, None)),
            ]);
            let found = || Findings {
                missing: vec!["5".into(), "6".into()],
                extra: vec!["7".into()],
                differ: vec!["2".into(), "3".into()],
                moved: 2,
                ..Default::default()
            };
            // Nothing changed since: all of them stay.
            let mut same = found();
            changed_since(&mut same, &then, &then);
            assert_eq!((same.count(), same.moved), (5, 2));
            // 5 deleted, 6 deleted and made again, 7 inserted, 2 updated: the table was right.
            let now = side(&[
                ("6", e(61, None)),
                ("7", e(70, None)),
                ("2", e(21, None)),
                ("3", e(30, None)),
            ]);
            let mut f = found();
            changed_since(&mut f, &then, &now);
            assert!(f.missing.is_empty() && f.extra.is_empty());
            assert_eq!((f.differ, f.moved), (vec!["3".to_string()], 6));
        }

        #[test]
        fn settling_is_by_position_with_a_slot_and_must_be_said_without_one() {
            assert_eq!(settle_of(None, true, false).unwrap(), Settle::Position);
            assert!(settle_of(None, false, false).is_err());
            assert!(settle_of(Some("position"), false, false).is_err());
            assert_eq!(settle_of(Some("none"), false, false).unwrap(), Settle::None);
            assert_eq!(
                settle_of(Some("2m"), false, false).unwrap(),
                Settle::Time(Duration::from_secs(120))
            );
            assert!(settle_of(Some("soon"), true, false).is_err());
            // A table that follows a log settles by a duration, slot or none.
            for s in [None, Some("position")] {
                let e = settle_of(s, true, true).unwrap_err().to_string();
                assert!(e.contains("flush_seconds"), "{e}");
            }
            assert_eq!(
                settle_of(Some("2m"), true, true).unwrap(),
                Settle::Time(Duration::from_secs(120))
            );
            assert_eq!(settle_of(Some("none"), true, true).unwrap(), Settle::None);
        }

        /// A topic's mark, against the position as a table records it: its offsets, the turn, and
        /// the topic they are of.
        #[cfg(feature = "kafka")]
        #[test]
        fn a_topic_is_caught_up_by_the_position_as_the_table_records_it() {
            let ends = TopicEnds::from([(0, (0, 10)), (1, (0, 5))]);
            let at = |o: Value| Some(json!({ "at": o, "of": "topic t in cluster c" }));
            let offsets = |a: i64, b: i64| json!({ "offsets": { "0": a, "1": b }, "turn": 0 });
            assert_eq!(topic_behind(&ends, at(offsets(10, 5))).unwrap(), 0);
            assert_eq!(topic_behind(&ends, at(offsets(7, 5))).unwrap(), 3);
            // As first written: the offsets alone, with no turn and no topic.
            let old = json!({ "at": { "0": 10, "1": 1 } });
            assert_eq!(topic_behind(&ends, Some(old)).unwrap(), 4);
            assert_eq!(topic_behind(&ends, None).unwrap(), 15);
        }

        /// A log's mark: the table at it or past it is caught up (the log grows on while it
        /// catches up); in another log, or past the head when the mark is read, it is not the
        /// log the table follows.
        #[test]
        fn a_log_is_caught_up_at_its_mark_or_past_it_and_only_in_its_own_log() {
            let at = |n: u64, of: &str| json!({ "at": n, "of": of });
            assert_eq!(log_behind(10, "log a", Some(&at(4, "log a"))).unwrap(), 6);
            assert_eq!(log_behind(10, "log a", Some(&at(10, "log a"))).unwrap(), 0);
            assert_eq!(log_behind(10, "log a", Some(&at(14, "log a"))).unwrap(), 0);
            assert_eq!(log_behind(10, "log a", None).unwrap(), 10);
            let e = log_behind(10, "log a", Some(&at(4, "log b"))).unwrap_err();
            assert!(e.to_string().contains("the log the table follows"), "{e}");
            log_mark_checked(Some(&at(10, "log a")), 10, "log a").unwrap();
            log_mark_checked(None, 0, "log a").unwrap();
            for (before, head) in [(at(11, "log a"), 10), (at(3, "log b"), 10)] {
                let e = log_mark_checked(Some(&before), head, "log a").unwrap_err();
                assert!(e.to_string().contains("the log the table follows"), "{e}");
            }
        }

        #[test]
        fn a_sample_keeps_one_key_in_n_and_every_key_at_one() {
            assert!(sampled("anything", 1));
            let kept = (0..10_000).filter(|i| sampled(&i.to_string(), 10)).count();
            assert!((800..1200).contains(&kept), "{kept}");
        }

        #[cfg(feature = "postgres")]
        #[test]
        fn a_key_is_read_back_only_where_it_is_the_sources_primary_key_as_it_is() {
            let spec = |merge_on: &str, extra: &str| {
                DatasetSpec::decode(&format!(
                    "dataset: t
source: {{kafka: {{brokers: ['b:9092'], topic: t}}}}
changes: {{preset: debezium-postgres}}
sync: {{seed: {{postgres: {{url: 'postgres://u@db/x', table: t}}}}}}
schema: strict
columns:
  - {{name: region, type: string}}
  - {{name: id, type: int64{extra}}}
output: {{format: iceberg, path: /tmp/t, merge_on: [{merge_on}]}}
"
                ))
                .unwrap()
            };
            let key = |types: [&str; 2]| SeedKey {
                columns: vec!["region".into(), "id".into()],
                types: types.iter().map(|t| t.to_string()).collect(),
            };
            let ok = key(["text COLLATE pg_catalog.\"default\"", "bigint"]);
            assert!(check_key(&spec("region, id", ""), &ok, KEY_TYPES).is_ok());
            assert!(check_key(
                &spec("region, id", ""),
                &key(["character varying(20)", "integer"]),
                KEY_TYPES
            )
            .is_ok());
            // Another order, a key the spec shapes, a type whose text may differ: refused.
            let e = check_key(&spec("id, region", ""), &ok, KEY_TYPES)
                .unwrap_err()
                .to_string();
            assert!(e.contains("column for column and in its order"), "{e}");
            let e = check_key(&spec("region, id", ", from: $.other"), &ok, KEY_TYPES)
                .unwrap_err()
                .to_string();
            assert!(e.contains("shaped from the source's"), "{e}");
            let e = check_key(
                &spec("region, id", ""),
                &key(["text", "timestamp with time zone"]),
                KEY_TYPES,
            )
            .unwrap_err()
            .to_string();
            assert!(e.contains("not yet timestamp with time zone"), "{e}");
        }

        /// A MySQL key is read back as its seed describes it: integers of either sign, and text
        /// in its collation; a date, a decimal or a datetime is not (its text may be written
        /// otherwise on each side).
        #[cfg(feature = "mysql")]
        #[test]
        fn a_mysql_key_is_read_back_where_its_text_is_written_alike() {
            let spec = DatasetSpec::decode(
                "dataset: t
source: {kafka: {brokers: ['b:9092'], topic: t}}
changes: {preset: debezium-mysql}
sync: {seed: {mysql: {url: 'mysql://u@db/x', table: t}}}
schema: strict
columns:
  - {name: region, type: string}
  - {name: id, type: int64}
output: {format: iceberg, path: /tmp/t, merge_on: [region, id]}
",
            )
            .unwrap();
            let key = |types: [&str; 2]| SeedKey {
                columns: vec!["region".into(), "id".into()],
                types: types.iter().map(|t| t.to_string()).collect(),
            };
            for ok in [
                ["varchar(8) COLLATE utf8mb4_0900_ai_ci", "bigint unsigned"],
                ["char(2) COLLATE utf8mb4_bin", "int"],
            ] {
                check_key(&spec, &key(ok), MYSQL_KEY_TYPES).unwrap();
            }
            for (types, base) in [
                (
                    ["varchar(8) COLLATE utf8mb4_bin", "datetime(6)"],
                    "datetime",
                ),
                (
                    ["varchar(8) COLLATE utf8mb4_bin", "decimal(10,2)"],
                    "decimal",
                ),
                (["date", "int"], "date"),
            ] {
                let e = check_key(&spec, &key(types), MYSQL_KEY_TYPES)
                    .unwrap_err()
                    .to_string();
                assert!(e.contains(&format!("not yet {base}")), "{e}");
            }
        }
    }
}
