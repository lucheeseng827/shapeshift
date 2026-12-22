//! A table's seed: its rows read by its primary key, a chunk at a time (`sync.seed.mysql`).
//!
//! As the Postgres seed does, a chunk is one short read of its own, in the key's order, after
//! the last key an earlier chunk read; nothing is held open between steps. The key's values are
//! recorded as text and bound back each in the column's own type (an integer sent as a number
//! of its sign, a decimal cast at its precision, a date or datetime at its fraction, text
//! converted to its character set and collation): MySQL compares a column with a bare string by
//! converting both to a double, which loses an integer past 2^53 and orders text by the
//! connection's collation, not the column's. A datetime or timestamp is read and bound in the
//! session's time zone, UTC, which no daylight-saving change makes go back. The comparison is
//! written out (`a > ? OR (a = ? AND b > ?)`) so that the server can read it as a range of the
//! key's index.

use mysql::prelude::Queryable;
use mysql::{Params, Row};
use serde_json::{Map, Value};
use shapeshift_core::{Result, ShapeError};

use crate::types::Meta;
use crate::{err, sql, MysqlSource};

/// What a seed's position is a position *in*: the table, qualified by its database. Not the
/// host or the user: a failover, a new hostname or a rotated user reads the same table. (MySQL
/// gives no identifier that a server and its replicas share, so none is recorded.)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeedIdentity {
    pub database: String,
    /// `database.table`.
    pub table: String,
}

impl SeedIdentity {
    pub fn to_json(&self) -> Value {
        serde_json::json!({ "system": "mysql", "database": self.database, "table": self.table })
    }

    /// One recorded by a MySQL seed (`system: mysql`); `None` for any other.
    pub fn from_json(v: &Value) -> Option<SeedIdentity> {
        (v["system"].as_str() == Some("mysql")).then_some(())?;
        Some(SeedIdentity {
            database: v["database"].as_str()?.to_string(),
            table: v["table"].as_str()?.to_string(),
        })
    }

    /// A seed of `other` reads on from where one of `self` stopped.
    pub fn same_table(&self, other: &SeedIdentity) -> bool {
        self == other
    }

    /// The table's own name, without its database (as Debezium's `source.table` is).
    pub fn name(&self) -> &str {
        self.table
            .strip_prefix(&format!("{}.", self.database))
            .unwrap_or(&self.table)
    }
}

impl std::fmt::Display for SeedIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "`{}` of MySQL database `{}`", self.name(), self.database)
    }
}

/// A table's primary key as a seed's position is of it: its columns in key order, and each
/// one's type (with ` COLLATE <collation>` for text), which together decide how a position
/// compares.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeedKey {
    pub columns: Vec<String>,
    pub types: Vec<String>,
}

impl SeedKey {
    fn described(&self) -> String {
        self.columns
            .iter()
            .zip(&self.types)
            .map(|(c, t)| format!("{c} {t}"))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

/// One step's chunk of a table's seed ([`MysqlSource::seed_chunk`]).
#[derive(Debug, Clone, PartialEq)]
pub struct SeedChunk {
    /// The rows, as the source reads any row.
    pub rows: Vec<Value>,
    /// The table's primary key: its columns in key order, and how each compares.
    pub key: SeedKey,
    /// The last row's key, each column as text: where the next chunk starts. `None` when the
    /// chunk is empty.
    pub last: Option<Vec<String>>,
    /// The chunk was short of what was asked: the table held no row past it when read.
    pub done: bool,
}

/// What a seed's read gave ([`MysqlSource::seed_chunk_checked`]).
#[derive(Debug, Clone, PartialEq)]
pub enum Seeded {
    Chunk(SeedChunk),
    /// The server looks like a replica (`why`), the seed was not told it may read one, and
    /// nothing says where the capture started to check it against (`unchecked`, why not). Read
    /// from a replica that has not applied where the capture started, a row could be older
    /// than any change the feed holds to correct it. Nothing was read.
    Replica {
        why: String,
        unchecked: Unchecked,
    },
    /// The server is a replica (`why`) that has not applied every transaction of the
    /// capture's source through its first change (`through`, a GTID set): nothing was read,
    /// until it has.
    Behind {
        why: String,
        through: String,
    },
}

/// Why a server that looks like a replica cannot be checked against where the capture started.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unchecked {
    /// The table has read no change with a GTID: none yet, or a capture that writes none
    /// (`gtid_mode` OFF). The first waits for the feed's first change; the second, for the
    /// seed to be told it may read the replica.
    NoGtid,
    /// The GTID the table recorded (as given) is not one: a server UUID of 8-4-4-4-12 hex
    /// digits, an optional tag, a transaction from 1. MariaDB's `domain-server-sequence` is
    /// not. Kept once recorded, so only the seed told it may read the replica reads it.
    Malformed(String),
    /// The server cannot compare GTIDs (no `GTID_SUBSET`, as MariaDB): only the seed told it
    /// may read the replica reads it.
    NoGtidSubset,
    /// The replica applies in parallel without keeping its source's commit order (what its
    /// settings say, or that they cannot be read): holding a transaction says nothing of those
    /// before it, of another tag or none. Only the seed told it may read the replica reads it.
    Unordered(String),
}

/// Keys a read by key binds in one statement. The server's range optimizer reads `(k0 = ? AND
/// k1 = ?) OR …` as ranges of the key's index while its plan fits `range_optimizer_max_mem_size`
/// (8 MiB by default, a few hundred bytes a predicate): 500 keys of a few columns stay far
/// under it, where past it the server would scan the table instead.
const BY_KEY_BATCH: usize = 500;

/// The columns a seed's read adds for each row's key (`…_0`, `…_1`); refused in a table that
/// has one.
const SEED_KEY_COLUMN: &str = "__shapeshift_seed_key";

/// One key column: how it is described in a position, read as text, and bound back.
struct KeyColumn {
    name: String,
    /// How it compares, as a position records it (its type, and a text column's collation).
    described: String,
    /// A date or a time: a zero date in it (`0000-00-00`, `2026-00-15`) binds back as NULL, and
    /// is refused.
    dated: bool,
    /// The column as text, as a position records it.
    text: String,
    /// A position's text as the column's own type, with one `?`.
    bind: String,
    /// What the `?` is sent as.
    param: Param,
}

/// How a position's text is sent for a key column's `?`. An integer goes as a number: a string
/// cast in a prepared statement (`CAST(? AS UNSIGNED)`) clamps to the signed range on MySQL
/// 8.4, so an unsigned key past 2^63 would compare above every row.
#[derive(Clone, Copy)]
enum Param {
    Signed,
    Unsigned,
    Text,
}

impl Param {
    fn of(self, text: &str, column: &str) -> Result<mysql::Value> {
        let bad = || {
            ShapeError::Source(format!(
                "the seed's position holds `{text}` for the integer key column `{column}`"
            ))
        };
        Ok(match self {
            Param::Signed => mysql::Value::Int(text.parse().map_err(|_| bad())?),
            Param::Unsigned => mysql::Value::UInt(text.parse().map_err(|_| bad())?),
            Param::Text => mysql::Value::Bytes(text.as_bytes().to_vec()),
        })
    }
}

/// A name information_schema gave for a character set or a collation, checked before it is
/// written into a statement.
fn plain(name: &str) -> Option<&str> {
    (!name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'))
        .then_some(name)
}

/// How a key column of this type is read as text and bound back, or why it cannot page a seed.
#[allow(clippy::too_many_arguments)]
fn key_column(
    name: &str,
    data_type: &str,
    column_type: &str,
    charset: Option<&str>,
    collation: Option<&str>,
    precision: Option<u64>,
    scale: Option<u64>,
    fraction: Option<u64>,
) -> Result<KeyColumn> {
    let col = sql::column(name);
    let as_text = format!("CAST({col} AS CHAR)");
    // Each kind says how it is read, bound and described, and whether it holds a date. An
    // integer is described without its display width (`int(11)` before MySQL 8.0.19, `int`
    // since), which changes nothing of how it compares: a server upgraded under a seed reads on.
    let (text, bind, param, described, dated) = match data_type {
        "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint" => {
            let unsigned = column_type.contains("unsigned");
            let (param, described) = if unsigned {
                (Param::Unsigned, format!("{data_type} unsigned"))
            } else {
                (Param::Signed, data_type.to_string())
            };
            (as_text, "?".to_string(), param, described, false)
        }
        "year" => (
            as_text,
            "?".to_string(),
            Param::Unsigned,
            column_type.to_string(),
            false,
        ),
        "decimal" | "numeric" => {
            let (p, s) = (precision.unwrap_or(10), scale.unwrap_or(0));
            let bind = format!("CAST(? AS DECIMAL({p},{s}))");
            (as_text, bind, Param::Text, column_type.to_string(), false)
        }
        "date" => (
            as_text,
            "CAST(? AS DATE)".to_string(),
            Param::Text,
            column_type.to_string(),
            true,
        ),
        "datetime" | "timestamp" => {
            let bind = format!("CAST(? AS DATETIME({}))", fraction.unwrap_or(0));
            (as_text, bind, Param::Text, column_type.to_string(), true)
        }
        "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" => {
            match (charset.and_then(plain), collation.and_then(plain)) {
                (Some(cs), Some(co)) if cs != "binary" => (
                    format!("CONVERT({col} USING utf8mb4)"),
                    format!("CONVERT(? USING {cs}) COLLATE {co}"),
                    Param::Text,
                    format!("{column_type} COLLATE {co}"),
                    false,
                ),
                _ => {
                    return Err(ShapeError::Source(format!(
                        "mysql: the seed's key column `{name}` is {column_type} with no character \
                         set and collation to compare it in"
                    )))
                }
            }
        }
        _ => {
            return Err(ShapeError::Source(format!(
                "mysql: the seed's key column `{name}` is {column_type}: a seed pages by a key of \
                 integers, decimals, dates and datetimes, and text, compared in the column's own \
                 type (a float, a time, a binary string, an enum, a set, a bit or JSON does not \
                 page exactly)"
            )))
        }
    };
    Ok(KeyColumn {
        name: name.to_string(),
        described,
        dated,
        text,
        bind,
        param,
    })
}

/// A table's primary key, each column with how it is read as text, bound back and described:
/// refused where it has none, or holds a column's prefix (its index cannot order by the column).
fn primary_key(
    conn: &mut mysql::Conn,
    db: &str,
    name: &str,
    table: &str,
) -> Result<Vec<KeyColumn>> {
    type Described = (
        String,
        String,
        String,
        Option<String>,
        Option<String>,
        Option<u64>,
        Option<u64>,
        Option<u64>,
        Option<u64>,
    );
    // The primary key's index, column by column, with how much of each it holds
    // (`SUB_PART`: a prefix's length, or null for the whole column).
    let described: Vec<Described> = conn
        .exec(
            "SELECT c.COLUMN_NAME, c.DATA_TYPE, c.COLUMN_TYPE, c.CHARACTER_SET_NAME, \
             c.COLLATION_NAME, c.NUMERIC_PRECISION, c.NUMERIC_SCALE, c.DATETIME_PRECISION, \
             s.SUB_PART FROM information_schema.STATISTICS s \
             JOIN information_schema.COLUMNS c ON c.TABLE_SCHEMA = s.TABLE_SCHEMA \
             AND c.TABLE_NAME = s.TABLE_NAME AND c.COLUMN_NAME = s.COLUMN_NAME \
             WHERE s.TABLE_SCHEMA = ? AND s.TABLE_NAME = ? AND s.INDEX_NAME = 'PRIMARY' \
             ORDER BY s.SEQ_IN_INDEX",
            (db, name),
        )
        .map_err(err)?;
    if described.is_empty() {
        return Err(ShapeError::Source(format!(
            "mysql: {table} has no primary key (or is not there), and a seed reads a \
             table by its primary key"
        )));
    }
    // A key on a column's prefix orders rows by the prefix alone: the seed's order by the
    // whole column could not be read from it, and each chunk would sort the rest of the
    // table.
    if let Some((n, .., Some(part))) = described.iter().find(|d| d.8.is_some()) {
        return Err(ShapeError::Source(format!(
            "mysql: {table}'s primary key holds the first {part} characters of `{n}`, \
             not the whole column: its index cannot order a seed by the column, and each \
             chunk would sort the rest of the table. A seed reads a table whose primary \
             key holds its columns whole"
        )));
    }
    described
        .iter()
        .map(|(n, dt, ct, cs, co, p, s, f, _)| {
            key_column(
                n,
                &dt.to_ascii_lowercase(),
                &ct.to_ascii_lowercase(),
                cs.as_deref(),
                co.as_deref(),
                *p,
                *s,
                *f,
            )
        })
        .collect::<Result<_>>()
}

/// A date's text (`YYYY-MM-DD`, then any time) whose month or day is zero: MySQL keeps one where
/// `NO_ZERO_DATE` or `NO_ZERO_IN_DATE` was off as it was written, and under the default mode
/// casts it to NULL, which no key compares above.
fn zero_date(text: &str) -> bool {
    matches!(text.get(5..7), Some("00")) || matches!(text.get(8..10), Some("00"))
}

/// A range of the key a seed's read keeps to ([`MysqlSource::seed_chunk_between`]): from `from`
/// (included) to `to` (not), either left out.
#[derive(Debug, Clone, Copy, Default)]
struct Range<'a> {
    from: Option<&'a [String]>,
    to: Option<&'a [String]>,
}

/// Which side of a key a bound keeps.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Bound {
    /// Past it (a seed's position).
    Past,
    /// At or past it (a range's `from`).
    AtOrPast,
    /// Before it (a range's `to`).
    Before,
}

/// The key compared with `values` as one row, written out column by column for the server to
/// read as a range of its index: `k0 > v0 OR (k0 = v0 AND k1 > v1) OR …` (with `<` for
/// [`Bound::Before`]), and for [`Bound::AtOrPast`] the key equal to `values` too. Each value is
/// bound in its column's type, pushed onto `params` in the order the text names it.
fn key_bound(
    key: &[KeyColumn],
    values: &[String],
    bound: Bound,
    params: &mut Vec<mysql::Value>,
) -> Result<String> {
    let op = match bound {
        Bound::Past | Bound::AtOrPast => ">",
        Bound::Before => "<",
    };
    let mut terms = Vec::new();
    let mut ends = key.len();
    if bound == Bound::AtOrPast {
        ends += 1;
    }
    for i in 0..ends {
        let mut parts = Vec::new();
        for (j, k) in key.iter().enumerate().take(i + 1) {
            let this = if j == i { op } else { "=" };
            parts.push(format!("{} {this} {}", sql::column(&k.name), k.bind));
            params.push(k.param.of(&values[j], &k.name)?);
        }
        terms.push(format!("({})", parts.join(" AND ")));
    }
    Ok(format!("({})", terms.join(" OR ")))
}

impl MysqlSource {
    /// The database and table the seed reads: `database.table` as written, or the URL's
    /// database's `table`.
    fn seed_table(&self, conn: &mut mysql::Conn) -> Result<(String, String)> {
        let Some(table) = &self.spec.table else {
            return Err(ShapeError::Spec("a seed reads a table, not a query".into()));
        };
        Ok(match table.split_once('.') {
            Some((db, t)) => (db.to_string(), t.to_string()),
            None => {
                let db: Option<String> = conn.query_first("SELECT DATABASE()").map_err(err)?;
                let db = db
                    .ok_or_else(|| ShapeError::Spec("`seed.mysql.url` names no database".into()))?;
                (db, table.clone())
            }
        })
    }

    /// What a seed's position is a position *in*: the table, qualified by its database.
    pub fn seed_identity(&self) -> Result<SeedIdentity> {
        let mut conn = self.connect().map_err(|e| self.scrub(e))?;
        let (database, table) = self.seed_table(&mut conn).map_err(|e| self.scrub(e))?;
        Ok(SeedIdentity {
            table: format!("{database}.{table}"),
            database,
        })
    }

    /// Read the next chunk of the table's seed: at most `chunk` rows, in its primary key's
    /// order, after `after` (the key of the last row an earlier chunk read, each column as
    /// text), compared as MySQL compares the key's columns in their own types and collations.
    /// One short read, in a snapshot of its own; nothing stays open between steps.
    ///
    /// `key_was` is the key `after` was read under. A key changed since is refused, as `after`
    /// would be compared otherwise than it was read: other columns, the same in another order,
    /// or another type or collation. So is a position without its key.
    ///
    /// It reads whatever the server is: [`MysqlSource::seed_chunk_checked`] reads a replica
    /// only when told it may.
    pub fn seed_chunk(
        &self,
        after: Option<&[String]>,
        key_was: Option<&SeedKey>,
        chunk: u64,
    ) -> Result<SeedChunk> {
        self.seed_chunk_between(after, None, None, key_was, chunk)
    }

    /// [`MysqlSource::seed_chunk`] within a range of the key, `[from, to)` as the server orders
    /// it: with no `after`, the first rows from `from` on (that key included); in any case none
    /// at or past `to`. Each bound is a key's columns as text, as `after` is, each part bound in
    /// its column's own type. A range that leaves out `from` starts at the table's first key;
    /// one that leaves out `to` reads to its last.
    pub fn seed_chunk_between(
        &self,
        after: Option<&[String]>,
        from: Option<&[String]>,
        to: Option<&[String]>,
        key_was: Option<&SeedKey>,
        chunk: u64,
    ) -> Result<SeedChunk> {
        let range = Range { from, to };
        match self.read_seed(after, range, key_was, chunk, true, None)? {
            Seeded::Chunk(c) => Ok(c),
            // A read told it may read a replica never stops at one.
            Seeded::Replica { why, .. } | Seeded::Behind { why, .. } => {
                Err(ShapeError::Source(format!(
                    "mysql: the seed's read stopped at a replica though told it may read one \
                     ({why})"
                )))
            }
        }
    }

    /// [`MysqlSource::seed_chunk`], from a server that looks like a replica only once it has
    /// applied where the capture started, or when `from_replica` says it may (its user has
    /// checked). A server looks like one with `read_only` or `super_read_only` on, as a replica
    /// is set to be, or with a row of `SHOW REPLICA STATUS` where the user may read it.
    ///
    /// `from_gtid` is the GTID of the first change the table read from its feed (Debezium's
    /// `source.gtid`): the capture started at or before it. Such a server is read once its
    /// `gtid_executed` holds every transaction of that source through it (`GTID_SUBSET`), so a
    /// replica applying in parallel with gaps is not taken for caught up. Without one, it is
    /// not read ([`Seeded::Replica`]). Asked on the connection that then reads the chunk.
    pub fn seed_chunk_checked(
        &self,
        after: Option<&[String]>,
        key_was: Option<&SeedKey>,
        chunk: u64,
        from_replica: bool,
        from_gtid: Option<&str>,
    ) -> Result<Seeded> {
        self.read_seed(
            after,
            Range::default(),
            key_was,
            chunk,
            from_replica,
            from_gtid,
        )
    }

    /// The rows of `keys` (each a key's columns as text, as a seed's position records them),
    /// each part bound in its column's own type as a seed's position is: a verify's second read
    /// of the keys it found to differ. A key not in the table gives no row. `key_was` is the key
    /// they were read under: a key changed since is refused, as the text would be compared
    /// otherwise than it was read. ([`MysqlSource::rows_by_key_each`], gathered.)
    pub fn rows_by_key(&self, keys: &[Vec<String>], key_was: &SeedKey) -> Result<Vec<Value>> {
        let mut out = Vec::new();
        self.rows_by_key_each(keys, key_was, &mut |rows| {
            out.extend(rows);
            Ok(())
        })?;
        Ok(out)
    }

    /// [`MysqlSource::rows_by_key`], on one connection (its key read once), [`BY_KEY_BATCH`]
    /// keys to a statement, each statement's rows handed to `each` as read: as many keys as a
    /// verify finds, with none of them held longer than its statement.
    pub fn rows_by_key_each(
        &self,
        keys: &[Vec<String>],
        key_was: &SeedKey,
        each: &mut dyn FnMut(Vec<Value>) -> Result<()>,
    ) -> Result<()> {
        if keys.is_empty() {
            return Ok(());
        }
        let mut run = || -> Result<()> {
            let mut conn = self.connect()?;
            conn.query_drop("SET time_zone = '+00:00'").map_err(err)?;
            let (db, name) = self.seed_table(&mut conn)?;
            let table = format!("{db}.{name}");
            let key = primary_key(&mut conn, &db, &name, &table)?;
            let now = SeedKey {
                columns: key.iter().map(|k| k.name.clone()).collect(),
                types: key.iter().map(|k| k.described.clone()).collect(),
            };
            if &now != key_was {
                return Err(ShapeError::Source(format!(
                    "{table}'s primary key was ({}) when read, and is now ({}): its keys cannot be \
                     read again as they were",
                    key_was.described(),
                    now.described()
                )));
            }
            for batch in keys.chunks(BY_KEY_BATCH) {
                // `(k0 = ? AND k1 = ?) OR …`, one term a key.
                let mut terms = Vec::with_capacity(batch.len());
                let mut params = Vec::with_capacity(batch.len() * key.len());
                for parts in batch {
                    if parts.len() != key.len() {
                        return Err(ShapeError::Source(format!(
                            "a key of {} part(s) is not one of {table}'s, whose primary key has {}",
                            parts.len(),
                            key.len()
                        )));
                    }
                    let mut term = Vec::with_capacity(key.len());
                    for (k, v) in key.iter().zip(parts) {
                        term.push(format!("{} = {}", sql::column(&k.name), k.bind));
                        params.push(k.param.of(v, &k.name)?);
                    }
                    terms.push(format!("({})", term.join(" AND ")));
                }
                let statement = format!(
                    "SELECT * FROM {} WHERE {}",
                    sql::quote(&table),
                    terms.join(" OR ")
                );
                let stmt = conn.prep(&statement).map_err(|e| {
                    ShapeError::Source(format!("mysql: preparing a read by key: {e}"))
                })?;
                let metas: Vec<Meta> = stmt.columns().iter().map(Meta::of).collect();
                for m in &metas {
                    m.check()?;
                }
                let rows: Vec<Row> = conn.exec(&stmt, Params::Positional(params)).map_err(err)?;
                let mut out = Vec::with_capacity(rows.len());
                for row in rows {
                    let mut rec = Map::with_capacity(metas.len());
                    for (m, v) in metas.iter().zip(row.unwrap()) {
                        rec.insert(m.name.clone(), crate::types::json_of(m, v)?);
                    }
                    out.push(Value::Object(rec));
                }
                // (Full batches share one statement's text, which the client's statement cache
                // prepares once.)
                each(out)?;
            }
            Ok(())
        };
        run().map_err(|e| self.scrub(e))
    }

    fn read_seed(
        &self,
        after: Option<&[String]>,
        range: Range<'_>,
        key_was: Option<&SeedKey>,
        chunk: u64,
        from_replica: bool,
        from_gtid: Option<&str>,
    ) -> Result<Seeded> {
        // `LIMIT 0` reads nothing and is never short of what was asked: a seed of 0-row chunks
        // would never end.
        if chunk == 0 {
            return Err(ShapeError::Spec(
                "a seed reads at least 1 row a chunk".into(),
            ));
        }
        let run = || -> Result<Seeded> {
            let mut conn = self.connect()?;
            // The key's datetimes and timestamps are read and bound in UTC, which no daylight-
            // saving change makes go back: said here, where the paging depends on it, whatever
            // the connection was opened with.
            conn.query_drop("SET time_zone = '+00:00'").map_err(err)?;
            if !from_replica {
                let signs = replica_signs(&mut conn)?;
                if let Some(held) = hold(signs, from_gtid, &mut conn)? {
                    return Ok(held);
                }
            }
            let (db, name) = self.seed_table(&mut conn)?;
            let table = format!("{db}.{name}");
            let key = primary_key(&mut conn, &db, &name, &table)?;
            let seed_key = SeedKey {
                columns: key.iter().map(|k| k.name.clone()).collect(),
                types: key.iter().map(|k| k.described.clone()).collect(),
            };
            if let Some(after) = after {
                // A position alone cannot say which columns its values are of, and read under
                // another key it would skip rows.
                let Some(was) = key_was else {
                    return Err(ShapeError::Source(format!(
                        "the seed's position does not record which of {table}'s key columns it was \
                         read under, so where the seed stopped cannot be found safely. Seed into a \
                         new table"
                    )));
                };
                if seed_key.columns != was.columns {
                    return Err(ShapeError::Source(format!(
                        "the seed's position is of {table}'s primary key ({}), and its key is now \
                         ({}): the key changed since the seed began, so where the seed stopped \
                         cannot be found in it. Seed into a new table",
                        was.columns.join(", "),
                        seed_key.columns.join(", ")
                    )));
                }
                if seed_key.types != was.types {
                    return Err(ShapeError::Source(format!(
                        "the seed's position is of {table}'s primary key as ({}), and it now \
                         compares as ({}): the key changed since the seed began, so where the \
                         seed stopped cannot be found in it. Seed into a new table",
                        was.described(),
                        seed_key.described()
                    )));
                }
                if after.len() != key.len() {
                    return Err(ShapeError::Source(format!(
                        "the seed's position names {} key column(s), and {table}'s primary key has \
                         {}: the key changed since the seed began",
                        after.len(),
                        key.len()
                    )));
                }
            }
            if let Some(k) = range
                .from
                .into_iter()
                .chain(range.to)
                .find(|k| k.len() != key.len())
            {
                return Err(ShapeError::Source(format!(
                    "a bound of the range to read names {} key column(s), and {table}'s primary \
                     key has {}",
                    k.len(),
                    key.len()
                )));
            }
            // Past the position (else at or past `from`), and before `to`: each a comparison of
            // the key written out column by column, each value bound in its column's type, so
            // the server reads it as a range of the key.
            let mut conds = Vec::new();
            let mut params = Vec::new();
            match (after, range.from) {
                (Some(after), _) => conds.push(key_bound(&key, after, Bound::Past, &mut params)?),
                (None, Some(from)) => {
                    conds.push(key_bound(&key, from, Bound::AtOrPast, &mut params)?)
                }
                (None, None) => {}
            }
            if let Some(to) = range.to {
                conds.push(key_bound(&key, to, Bound::Before, &mut params)?);
            }
            let cond = if conds.is_empty() {
                String::new()
            } else {
                format!(" WHERE {}", conds.join(" AND "))
            };
            let order = key
                .iter()
                .map(|k| sql::column(&k.name))
                .collect::<Vec<_>>()
                .join(", ");
            let texts = key
                .iter()
                .enumerate()
                .map(|(i, k)| format!("{} AS `{SEED_KEY_COLUMN}_{i}`", k.text))
                .collect::<Vec<_>>()
                .join(", ");
            let statement = format!(
                "SELECT *, {texts} FROM {}{cond} ORDER BY {order} LIMIT {chunk}",
                sql::quote(&table)
            );
            let stmt = conn.prep(&statement).map_err(|e| {
                ShapeError::Source(format!("mysql: preparing the seed's read: {e}"))
            })?;
            let metas: Vec<Meta> = stmt.columns().iter().map(Meta::of).collect();
            let key_at = metas.len() - key.len();
            if let Some(m) = metas[..key_at]
                .iter()
                .find(|m| m.name.starts_with(SEED_KEY_COLUMN))
            {
                return Err(ShapeError::Source(format!(
                    "mysql: {table} has a column named `{}`, which a seed's read adds",
                    m.name
                )));
            }
            for m in &metas[..key_at] {
                m.check()?;
            }
            let params = if params.is_empty() {
                Params::Empty
            } else {
                Params::Positional(params)
            };
            let rows: Vec<Row> = conn.exec(&stmt, params).map_err(err)?;
            let mut out = Vec::with_capacity(rows.len());
            let mut last = None;
            for row in rows {
                let values = row.unwrap();
                let mut rec = Map::with_capacity(key_at);
                let mut keys = Vec::with_capacity(key.len());
                for (i, v) in values.into_iter().enumerate() {
                    if i < key_at {
                        rec.insert(metas[i].name.clone(), crate::types::json_of(&metas[i], v)?);
                    } else {
                        let k = &key[i - key_at];
                        let text = match v {
                            mysql::Value::Bytes(b) => String::from_utf8(b).map_err(|_| {
                                ShapeError::Source(format!(
                                    "mysql: a key of {table} is not UTF-8 as text"
                                ))
                            })?,
                            other => {
                                return Err(ShapeError::Source(format!(
                                    "mysql: a key of {table} read as {other:?}, not as text"
                                )))
                            }
                        };
                        if k.dated && zero_date(&text) {
                            return Err(ShapeError::Source(format!(
                                "mysql: {table}'s key column `{}` holds a zero date ({text}), \
                                 which MySQL casts to NULL when it is bound back: a seed could \
                                 not read on from it, and would end there without a word. Seed \
                                 a table whose key holds no zero date",
                                k.name
                            )));
                        }
                        keys.push(text);
                    }
                }
                out.push(Value::Object(rec));
                last = Some(keys);
            }
            let done = (out.len() as u64) < chunk;
            Ok(Seeded::Chunk(SeedChunk {
                rows: out,
                key: seed_key,
                last,
                done,
            }))
        };
        run().map_err(|e| self.scrub(e))
    }
}

/// Why the server looks like a replica, or `None`. `read_only` and `super_read_only` any user
/// may read; `SHOW REPLICA STATUS` needs a privilege a reader may not have (and a server before
/// 8.0.22 names it otherwise), and where it cannot be run says nothing. So it is best effort: a replica that is
/// not read-only, read by a user who may not run the statement, is not seen as one.
fn replica_signs(conn: &mut mysql::Conn) -> Result<Option<String>> {
    let read_only: Option<i64> = conn
        .query_first::<Option<i64>, _>("SELECT @@global.read_only")
        .map_err(err)?
        .flatten();
    // A server without it (MariaDB has none) is read-only by `read_only` alone.
    let super_read_only: Option<i64> =
        match conn.query_first::<Option<i64>, _>("SELECT @@global.super_read_only") {
            Ok(v) => v.flatten(),
            // A server without it (MariaDB has none) is read-only by `read_only` alone; any
            // other error fails the read, as one reading `read_only` does.
            Err(e) if unknown_variable(&e) => None,
            Err(e) => return Err(err(e)),
        };
    let replicates = || {
        matches!(
            conn.query_first::<Row, _>("SHOW REPLICA STATUS"),
            Ok(Some(_))
        )
    };
    Ok(replica_why(read_only, super_read_only, replicates))
}

/// The server has no such system variable (`ER_UNKNOWN_SYSTEM_VARIABLE`, 1193).
pub(crate) fn unknown_variable(e: &mysql::Error) -> bool {
    matches!(e, mysql::Error::MySqlError(m) if m.code == 1193)
}

/// What [`hold`] asks of a server that looks like a replica.
trait Asked {
    /// Whether it has applied every transaction in `set` ([`gtid_applied`]).
    fn applied(&mut self, set: &str) -> Result<Option<bool>>;
    /// Whether it applies a source's transactions in their order ([`applier_order`]).
    fn ordered(&mut self) -> Result<std::result::Result<(), String>>;
}

impl Asked for mysql::Conn {
    fn applied(&mut self, set: &str) -> Result<Option<bool>> {
        gtid_applied(self, set)
    }
    fn ordered(&mut self) -> Result<std::result::Result<(), String>> {
        applier_order(self)
    }
}

/// Whether a server that looks like a replica (`signs`) is held off. It is read once it has
/// applied every transaction of the capture's source through `from_gtid`, as `GTID_SUBSET` of
/// its `gtid_executed` says, and only where it applies a source's transactions in their order:
/// a source numbers each tag's transactions (and the untagged ones) apart, so that one set
/// holds says nothing of an earlier transaction of another tag unless the replica commits in
/// the source's order. Not while nothing says where the capture started, or it cannot be
/// checked. `None`: read it.
fn hold(
    signs: Option<String>,
    from_gtid: Option<&str>,
    server: &mut impl Asked,
) -> Result<Option<Seeded>> {
    let Some(why) = signs else {
        return Ok(None);
    };
    let unchecked = |why, unchecked| Ok(Some(Seeded::Replica { why, unchecked }));
    let Some(gtid) = from_gtid else {
        return unchecked(why, Unchecked::NoGtid);
    };
    let Some(through) = through_set(gtid) else {
        return unchecked(why, Unchecked::Malformed(gtid.trim().to_string()));
    };
    // `GTID_SUBSET` first: a server without it (MariaDB) says so, whatever its applier.
    let Some(applied) = server.applied(&through)? else {
        return unchecked(why, Unchecked::NoGtidSubset);
    };
    // Then the order, behind or not: a replica that does not keep it is never read unasked, so
    // the seed says so at once rather than once it has caught up.
    if let Err(how) = server.ordered()? {
        return unchecked(why, Unchecked::Unordered(how));
    }
    Ok((!applied).then_some(Seeded::Behind { why, through }))
}

/// Whether the server applies a source's transactions in the source's commit order, so that
/// holding one says it holds every one before it (of that source, through one channel): one
/// applier (`replica_parallel_workers` 1 or less), or `replica_preserve_commit_order` ON
/// (MySQL's default since 8.0.27). `Err` says which, or that they cannot be read; a server
/// before 8.0.26 names them `slave_…`. The server's settings, as a channel started since takes
/// them.
fn applier_order(conn: &mut mysql::Conn) -> Result<std::result::Result<(), String>> {
    for (workers, preserve) in [
        ("replica_parallel_workers", "replica_preserve_commit_order"),
        ("slave_parallel_workers", "slave_preserve_commit_order"),
    ] {
        let read = conn.query_first::<(Option<i64>, Option<i64>), _>(format!(
            "SELECT @@global.{workers}, @@global.{preserve}"
        ));
        match read {
            Ok(Some((w, p))) => return Ok(in_order((workers, w), (preserve, p))),
            Ok(None) => break,
            Err(e) if unknown_variable(&e) => continue,
            Err(e) => return Err(err(e)),
        }
    }
    Ok(Err(
        "its applier's settings (`replica_parallel_workers`, `replica_preserve_commit_order`) \
         cannot be read"
            .into(),
    ))
}

/// [`applier_order`]'s rule, on the settings read (each with its name).
fn in_order(
    (workers, w): (&str, Option<i64>),
    (preserve, p): (&str, Option<i64>),
) -> std::result::Result<(), String> {
    if w.is_some_and(|w| w <= 1) || p == Some(1) {
        return Ok(());
    }
    let w = w.map_or_else(|| "unset".to_string(), |w| w.to_string());
    let p = match p {
        Some(0) => "OFF".to_string(),
        Some(v) => v.to_string(),
        None => "unset".to_string(),
    };
    Err(format!(
        "it applies in parallel without keeping its source's commit order (`{workers}` {w}, \
         `{preserve}` {p})"
    ))
}

/// A GTID (`uuid:N`, or `uuid:tag:N`) as the set of its source's transactions through it
/// (`uuid:1-N`): what a replica must hold to have applied up to it, gaps and all. `None` for
/// what is not one (a server UUID of 8-4-4-4-12 hex digits, a tag of a letter or `_` then up
/// to 31 letters, digits or `_`, a transaction from 1): nothing to check against, rather than
/// a set the server would refuse at every step.
fn through_set(gtid: &str) -> Option<String> {
    let (source, n) = gtid.trim().rsplit_once(':')?;
    let n: u64 = n.parse().ok().filter(|n| *n >= 1)?;
    let (uuid, tag) = match source.split_once(':') {
        Some((u, t)) => (u, Some(t)),
        None => (source, None),
    };
    let groups: Vec<&str> = uuid.split('-').collect();
    let uuid_ok = groups.len() == 5
        && groups
            .iter()
            .zip([8, 4, 4, 4, 12])
            .all(|(g, len)| g.len() == len && g.chars().all(|c| c.is_ascii_hexdigit()));
    let tag_ok = tag.map_or(true, |t| {
        let mut c = t.chars();
        c.next()
            .is_some_and(|f| f.is_ascii_alphabetic() || f == '_')
            && t.len() <= 32
            && c.all(|x| x.is_ascii_alphanumeric() || x == '_')
    });
    (uuid_ok && tag_ok).then(|| format!("{source}:1-{n}"))
}

/// Whether the server has applied every transaction in `set`: `GTID_SUBSET` of its
/// `gtid_executed`. `None` for a server with no such function (MariaDB, error 1305).
fn gtid_applied(conn: &mut mysql::Conn, set: &str) -> Result<Option<bool>> {
    match conn
        .exec_first::<Option<i64>, _, _>("SELECT GTID_SUBSET(?, @@global.gtid_executed)", (set,))
    {
        Ok(v) => Ok(Some(v.flatten() == Some(1))),
        Err(mysql::Error::MySqlError(e)) if e.code == 1305 => Ok(None),
        Err(e) => Err(err(e)),
    }
}

/// What [`replica_signs`] reads, said: the read-only flags first, and only without them whether
/// the server replicates (a statement more, which may be refused).
fn replica_why(
    read_only: Option<i64>,
    super_read_only: Option<i64>,
    replicates: impl FnOnce() -> bool,
) -> Option<String> {
    if super_read_only == Some(1) {
        Some("its `super_read_only` is on".into())
    } else if read_only == Some(1) {
        Some("its `read_only` is on".into())
    } else if replicates() {
        Some("it replicates from a source (`SHOW REPLICA STATUS`)".into())
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_bound_is_the_key_compared_as_one_row_column_by_column() {
        let col = |name: &str| {
            key_column(name, "bigint", "bigint", None, None, None, None, None).unwrap()
        };
        let key = [col("a"), col("b")];
        let v = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        let mut params = Vec::new();
        let past = key_bound(&key, &v(&["1", "2"]), Bound::Past, &mut params).unwrap();
        assert_eq!(past, "((`a` > ?) OR (`a` = ? AND `b` > ?))");
        assert_eq!(
            params,
            [
                mysql::Value::Int(1),
                mysql::Value::Int(1),
                mysql::Value::Int(2)
            ]
        );
        // At or past: the same, and the key itself.
        let mut params = Vec::new();
        let from = key_bound(&key, &v(&["1", "2"]), Bound::AtOrPast, &mut params).unwrap();
        assert_eq!(
            from,
            "((`a` > ?) OR (`a` = ? AND `b` > ?) OR (`a` = ? AND `b` = ?))"
        );
        assert_eq!(params.len(), 5);
        let mut params = Vec::new();
        let to = key_bound(&key, &v(&["3", "0"]), Bound::Before, &mut params).unwrap();
        assert_eq!(to, "((`a` < ?) OR (`a` = ? AND `b` < ?))");
        // A bound's text that is no integer, for an integer column, is refused.
        assert!(key_bound(&key, &v(&["x", "0"]), Bound::Before, &mut Vec::new()).is_err());
    }

    #[test]
    fn a_key_column_is_bound_back_in_its_own_type_or_refused() {
        let k = |dt: &str, ct: &str| {
            key_column("k", dt, ct, None, None, Some(12), Some(3), Some(6))
                .map(|k| (k.bind, k.described))
                .map_err(|e| e.to_string())
        };
        // An integer goes as a number, no cast: a string cast to UNSIGNED clamps when prepared.
        assert_eq!(k("bigint", "bigint").unwrap().0, "?");
        assert_eq!(k("bigint", "bigint unsigned").unwrap().0, "?");
        assert_eq!(
            k("decimal", "decimal(12,3)").unwrap().0,
            "CAST(? AS DECIMAL(12,3))"
        );
        assert_eq!(
            k("datetime", "datetime(6)").unwrap().0,
            "CAST(? AS DATETIME(6))"
        );
        assert_eq!(k("date", "date").unwrap().0, "CAST(? AS DATE)");
        let text = key_column(
            "k",
            "varchar",
            "varchar(64)",
            Some("utf8mb4"),
            Some("utf8mb4_0900_ai_ci"),
            None,
            None,
            None,
        )
        .unwrap();
        assert_eq!(
            (text.bind.as_str(), text.described.as_str()),
            (
                "CONVERT(? USING utf8mb4) COLLATE utf8mb4_0900_ai_ci",
                "varchar(64) COLLATE utf8mb4_0900_ai_ci"
            )
        );
        for (dt, ct) in [
            ("double", "double"),
            ("varbinary", "varbinary(16)"),
            ("enum", "enum('a','b')"),
            ("time", "time(3)"),
        ] {
            let e = k(dt, ct).unwrap_err();
            assert!(e.contains("does not page exactly"), "{ct}: {e}");
        }
        // A collation that is not a plain name is never written into a statement.
        assert!(key_column(
            "k",
            "varchar",
            "varchar(8)",
            Some("utf8mb4"),
            Some("x; DROP"),
            None,
            None,
            None
        )
        .is_err());
    }

    #[test]
    fn a_gtid_is_the_set_of_its_sources_transactions_through_it() {
        let u = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
        assert_eq!(through_set(&format!("{u}:23")), Some(format!("{u}:1-23")));
        assert_eq!(
            through_set(&format!("{u}:orders:7")),
            Some(format!("{u}:orders:1-7"))
        );
        for not in [
            "",
            "23",
            ":23",
            &format!("{u}:0"),
            &format!("{u}:x"),
            "a b:3",
            "a';--:3",
            // Of a GTID's characters, not of its shape: a set the server would refuse.
            "foo:3",
            "3e11fa47-71ca-11e1-9e33:3",
            &format!("{u}:9tag:3"),
        ] {
            assert_eq!(through_set(not), None, "{not}");
        }
    }

    /// A server as [`hold`] asks it: its answers, and what it was asked.
    struct Server {
        applied: Option<bool>,
        ordered: std::result::Result<(), String>,
        asked: Vec<String>,
    }

    impl Server {
        fn new(applied: Option<bool>, ordered: bool) -> Self {
            Server {
                applied,
                ordered: if ordered {
                    Ok(())
                } else {
                    Err("it applies in parallel".into())
                },
                asked: Vec::new(),
            }
        }
    }

    impl Asked for Server {
        fn applied(&mut self, set: &str) -> Result<Option<bool>> {
            self.asked.push(format!("applied {set}"));
            Ok(self.applied)
        }
        fn ordered(&mut self) -> Result<std::result::Result<(), String>> {
            self.asked.push("ordered".into());
            Ok(self.ordered.clone())
        }
    }

    #[test]
    fn a_replica_is_read_once_it_has_applied_where_the_capture_started() {
        let sign = || Some("its `read_only` is on".to_string());
        let gtid = "3e11fa47-71ca-11e1-9e33-c80aa9429562:5";
        let set = "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5";
        let unchecked = |s: Option<Seeded>| match s {
            Some(Seeded::Replica { unchecked, .. }) => unchecked,
            other => panic!("{other:?}"),
        };
        // Not a replica: read, asking nothing.
        let mut s = Server::new(Some(false), false);
        assert!(hold(None, Some(gtid), &mut s).unwrap().is_none());
        assert!(s.asked.is_empty());
        // A replica, and nothing to check it against: held off, asking nothing.
        let mut s = Server::new(Some(true), true);
        assert_eq!(
            unchecked(hold(sign(), None, &mut s).unwrap()),
            Unchecked::NoGtid
        );
        // A GTID recorded that is not one (MariaDB's, say): held off, naming it.
        assert_eq!(
            unchecked(hold(sign(), Some("0-1-5"), &mut s).unwrap()),
            Unchecked::Malformed("0-1-5".into())
        );
        assert!(s.asked.is_empty());
        // A replica past the capture's start that keeps its source's order: read.
        let mut s = Server::new(Some(true), true);
        assert!(hold(sign(), Some(gtid), &mut s).unwrap().is_none());
        assert_eq!(s.asked, [format!("applied {set}"), "ordered".into()]);
        // Behind it: held, saying through what.
        match hold(sign(), Some(gtid), &mut Server::new(Some(false), true)).unwrap() {
            Some(Seeded::Behind { through, .. }) => assert_eq!(through, set),
            other => panic!("{other:?}"),
        }
        // Past it or not, applying out of its source's order: held off, saying so.
        for applied in [true, false] {
            assert_eq!(
                unchecked(
                    hold(sign(), Some(gtid), &mut Server::new(Some(applied), false)).unwrap()
                ),
                Unchecked::Unordered("it applies in parallel".into())
            );
        }
        // A server that cannot compare GTIDs: held off, saying so, its applier not asked.
        let mut s = Server::new(None, false);
        assert_eq!(
            unchecked(hold(sign(), Some(gtid), &mut s).unwrap()),
            Unchecked::NoGtidSubset
        );
        assert_eq!(s.asked, [format!("applied {set}")]);
    }

    #[test]
    fn a_replica_keeps_its_sources_order_with_one_applier_or_by_its_setting() {
        let w = |v| ("replica_parallel_workers", v);
        let p = |v| ("replica_preserve_commit_order", v);
        // One applier (0 before 8.0.27 meant the one), or the order preserved (the default).
        assert!(in_order(w(Some(0)), p(Some(0))).is_ok());
        assert!(in_order(w(Some(1)), p(Some(0))).is_ok());
        assert!(in_order(w(Some(4)), p(Some(1))).is_ok());
        // Several, not preserving it: what the settings are, said.
        let e = in_order(w(Some(4)), p(Some(0))).unwrap_err();
        assert!(
            e.contains("`replica_parallel_workers` 4")
                && e.contains("`replica_preserve_commit_order` OFF"),
            "{e}"
        );
        assert!(in_order(w(None), p(None)).is_err());
    }

    #[test]
    fn only_an_unknown_variable_counts_as_a_server_without_it() {
        let server = |code: u16| {
            mysql::Error::MySqlError(mysql::MySqlError {
                state: "HY000".into(),
                message: "m".into(),
                code,
            })
        };
        assert!(unknown_variable(&server(1193)));
        assert!(!unknown_variable(&server(1045)));
        assert!(!unknown_variable(&mysql::Error::from(
            std::io::Error::other("reset")
        )));
    }

    #[test]
    fn a_seed_of_empty_chunks_is_refused_before_it_connects() {
        let spec = shapeshift_core::MysqlSourceSpec {
            url: "mysql://reader@127.0.0.1:9/shop".into(),
            table: Some("orders".into()),
            ..Default::default()
        };
        let src = MysqlSource::new(&spec, crate::MysqlOptions::default()).unwrap();
        let e = src.seed_chunk(None, None, 0).unwrap_err().to_string();
        assert!(e.contains("at least 1 row a chunk"), "{e}");
    }

    #[test]
    fn a_zero_date_in_a_key_is_told_from_a_date() {
        for zero in [
            "0000-00-00",
            "2026-00-15",
            "2026-03-00 10:00:00",
            "0000-00-00 00:00:00.000",
        ] {
            assert!(zero_date(zero), "{zero}");
        }
        for date in ["2026-10-25", "0001-01-01", "2026-10-25 00:00:00.000000", ""] {
            assert!(!zero_date(date), "{date}");
        }
        let dated = |dt: &str, ct: &str| {
            key_column("k", dt, ct, None, None, None, None, Some(3))
                .unwrap()
                .dated
        };
        assert!(dated("date", "date") && dated("timestamp", "timestamp(3)"));
        assert!(!dated("bigint", "bigint") && !dated("decimal", "decimal(10,2)"));
    }

    #[test]
    fn a_server_looks_like_a_replica_by_its_read_only_flags_or_its_replica_status() {
        let never = || -> bool { panic!("asked whether it replicates, though read-only") };
        assert_eq!(
            replica_why(Some(1), Some(1), never).as_deref(),
            Some("its `super_read_only` is on")
        );
        assert_eq!(
            replica_why(Some(1), Some(0), never).as_deref(),
            Some("its `read_only` is on")
        );
        assert_eq!(
            replica_why(Some(0), Some(0), || true).as_deref(),
            Some("it replicates from a source (`SHOW REPLICA STATUS`)")
        );
        // A primary, or a server whose replica status the user may not read.
        assert_eq!(replica_why(Some(0), Some(0), || false), None);
        assert_eq!(replica_why(None, None, || false), None);
    }

    #[test]
    fn a_seed_identity_is_a_mysql_tables_and_no_other() {
        let id = SeedIdentity {
            database: "shop".into(),
            table: "shop.orders".into(),
        };
        assert_eq!(SeedIdentity::from_json(&id.to_json()), Some(id.clone()));
        assert_eq!(id.name(), "orders");
        assert_eq!(id.to_string(), "`orders` of MySQL database `shop`");
        // A Postgres seed's record is no MySQL table's.
        let pg =
            serde_json::json!({ "system": "7300", "database": "shop", "table": "shop.orders" });
        assert_eq!(SeedIdentity::from_json(&pg), None);
    }
}
