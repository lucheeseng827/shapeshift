//! Row-level upsert: `merge_on`.
//!
//! A merge writes the incoming rows exactly as an append does. It then removes every row
//! they supersede with Iceberg v2 **position deletes** (merge-on-read). Each partition
//! that loses rows gets one small Parquet file of `(file_path, pos)` pairs, and those
//! files are listed in a delete manifest. No existing data file is rewritten, so a
//! merge's cost tracks the size of the delta rather than the table.
//!
//! A row is superseded in two ways:
//!
//! - **By a later write.** A row already in the table loses when this write carries its
//!   key. Finding those rows means reading the **key columns only** of the existing data
//!   files that could hold one. A file whose manifest bounds rule out every incoming key
//!   is never opened.
//! - **Within the same write.** When one write carries a key more than once, the last
//!   occurrence wins and the earlier ones are deleted from the files this write produced.
//!
//! A row with a null in any key column matches nothing, as in SQL `MERGE`. It is
//! appended and counted, never deduplicated.
//!
//! **Memory:** one entry per *distinct key in the write* (the key's bytes plus a few dozen
//! bytes of bookkeeping), plus the positions being deleted. The entry count tracks the
//! delta, not the table, but unlike an append it is not constant: a merge holds its keys.
//!
//! **Wherever the table lives.** Every read of the existing table goes through
//! [`TableFiles`], and a data file's key columns are fetched one row group at a time
//! (see the `files` module). A local table and an object-store table therefore run the
//! same merge; only the byte source differs. Manifests, delete files and the data files
//! to scan are each read several at a time, and every result is used in table order, so
//! the delete files a merge writes do not depend on which read finished first.
//!
//! **Concurrent writers.** A merge builds on the version it loaded; if another writer
//! commits first, the commit guard refuses this one (see the crate root), and it is run
//! again. Serialising writers instead is a catalog's job.

use std::collections::HashMap;
use std::fs::File;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Int32Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray, UInt8Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use parquet::arrow::{ArrowWriter, ProjectionMask};
use parquet::file::properties::WriterProperties;
use uuid::Uuid;

use shapeshift_core::{
    Compression, MergeSummary, Result, ShapeError, CHANGE_COLUMN, CHANGE_DELETE,
};

use crate::avro::{read_manifest_entries, ManifestEntry, ManifestFileEntry};
use crate::columns::{identity_partitions, FileNames};
use crate::equality::{
    unpartitioned_specs, EqualityDeletes, ForFile, Placed, Placement as EqPlacement,
};
use crate::files::{batch_err, read_each, readers_for, RangedParquet, TableFiles};
use crate::metadata::{table_tombstones, TombstoneRef};
use crate::partition::{
    partition_dir, PartVal, PartitionDataFile, PartitionField, PartitionedWriter, Placement,
};
use crate::spill::{self, Bloom, Partitioned, RecordFile, SpillDir, VersionPartRef};
use crate::stats::StatsCollector;
use crate::tombstones::{encode_version, Tombstone, Tombstones, VersionValue};
use crate::{join_location, pq_compression, IceField, PriorTable};

/// Iceberg's reserved field-ids for a position-delete file's two columns.
const DELETE_FILE_PATH_ID: i32 = 2_147_483_546;
const DELETE_POS_ID: i32 = 2_147_483_545;

/// Rows per batch when writing a position-delete file.
const DELETE_BATCH_ROWS: usize = 65_536;

fn err(e: impl std::fmt::Display) -> ShapeError {
    ShapeError::Sink(e.to_string())
}

/// How a key column's values are compared. A timestamp is a `long` of microseconds and
/// compares as one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyKind {
    Bool,
    Long,
    Date,
    Str,
}

/// One column of the merge key, resolved against the table's fields.
#[derive(Debug, Clone)]
pub struct KeyColumn {
    pub name: String,
    pub field_id: i32,
    /// The column's index in the batches this write produces.
    index: usize,
    kind: KeyKind,
}

/// Resolve `merge_on` against the table's (already evolved) fields. Every key column
/// must exist and be a type whose values compare exactly. `double` and `float` are refused,
/// because a float cannot be trusted to equal itself across writers (Iceberg forbids float
/// identifier fields for the same reason). An `int` and a `timestamptz` compare as the
/// longs they are, as a `timestamp` does.
pub fn resolve_key_columns(ice_fields: &[IceField], merge_on: &[String]) -> Result<Vec<KeyColumn>> {
    if merge_on.is_empty() {
        return Err(err("merge_on names no key column"));
    }
    let mut out: Vec<KeyColumn> = Vec::with_capacity(merge_on.len());
    for name in merge_on {
        if out.iter().any(|k| &k.name == name) {
            return Err(err(format!("merge_on names `{name}` twice")));
        }
        let (index, f) = ice_fields
            .iter()
            .enumerate()
            .find(|(_, f)| &f.name == name)
            .ok_or_else(|| err(format!("merge_on column `{name}` is not in the schema")))?;
        let kind = match f.iceberg_type.as_str() {
            "boolean" => KeyKind::Bool,
            "long" | "int" | "timestamp" | "timestamptz" => KeyKind::Long,
            "date" => KeyKind::Date,
            "string" => KeyKind::Str,
            t @ ("double" | "float") => {
                return Err(err(format!(
                    "cannot merge on `{name}` ({t}): a floating-point value is not a \
                     reliable key — use an integer, string, date, or timestamp column"
                )))
            }
            other => {
                return Err(err(format!(
                    "cannot merge on `{name}`: type `{other}` is not a supported key type"
                )))
            }
        };
        out.push(KeyColumn {
            name: name.clone(),
            field_id: f.id,
            index,
            kind,
        });
    }
    Ok(out)
}

/// A key column's array for one batch, downcast once so the per-row work is a slice
/// index.
enum KeyArr<'a> {
    Bool(&'a BooleanArray),
    I64(&'a dyn Array, &'a [i64]),
    I32(&'a dyn Array, &'a [i32]),
    /// A `long` key column a file holds as the `int` it was promoted from: each value reads
    /// as the `long` it is, so it matches the same key written since.
    I32AsI64(&'a dyn Array, &'a [i32]),
    Str(&'a StringArray),
}

impl<'a> KeyArr<'a> {
    fn new(arr: &'a dyn Array, kind: KeyKind) -> Result<Self> {
        let bad = || {
            err(format!(
                "merge key column has Arrow type {:?}, which does not match its {kind:?} key",
                arr.data_type()
            ))
        };
        Ok(match (kind, arr.data_type()) {
            (KeyKind::Bool, DataType::Boolean) => {
                KeyArr::Bool(arr.as_any().downcast_ref().ok_or_else(bad)?)
            }
            (KeyKind::Long, DataType::Int64) => {
                let a: &Int64Array = arr.as_any().downcast_ref().ok_or_else(bad)?;
                KeyArr::I64(arr, a.values())
            }
            (KeyKind::Long, DataType::Int32) => {
                let a: &Int32Array = arr.as_any().downcast_ref().ok_or_else(bad)?;
                KeyArr::I32AsI64(arr, a.values())
            }
            (KeyKind::Long, DataType::Timestamp(TimeUnit::Microsecond, _)) => {
                let a: &TimestampMicrosecondArray = arr.as_any().downcast_ref().ok_or_else(bad)?;
                KeyArr::I64(arr, a.values())
            }
            (KeyKind::Date, DataType::Date32) => {
                let a: &Date32Array = arr.as_any().downcast_ref().ok_or_else(bad)?;
                KeyArr::I32(arr, a.values())
            }
            (KeyKind::Str, DataType::Utf8) => {
                KeyArr::Str(arr.as_any().downcast_ref().ok_or_else(bad)?)
            }
            _ => return Err(bad()),
        })
    }

    fn is_null(&self, i: usize) -> bool {
        match self {
            KeyArr::Bool(a) => a.is_null(i),
            KeyArr::I64(a, _) | KeyArr::I32(a, _) | KeyArr::I32AsI64(a, _) => a.is_null(i),
            KeyArr::Str(a) => a.is_null(i),
        }
    }

    /// Append row `i`'s value to a key buffer. Strings are length-prefixed, so a
    /// composite key's encoding is unambiguous.
    fn encode(&self, i: usize, out: &mut Vec<u8>) {
        match self {
            KeyArr::Bool(a) => out.push(a.value(i) as u8),
            KeyArr::I64(_, v) => out.extend_from_slice(&v[i].to_le_bytes()),
            KeyArr::I32(_, v) => out.extend_from_slice(&v[i].to_le_bytes()),
            KeyArr::I32AsI64(_, v) => out.extend_from_slice(&i64::from(v[i]).to_le_bytes()),
            KeyArr::Str(a) => {
                let s = a.value(i).as_bytes();
                out.extend_from_slice(&(s.len() as u32).to_le_bytes());
                out.extend_from_slice(s);
            }
        }
    }
}

/// Encode row `row`'s key into `out`; `false` if any key column is null (no key).
fn encode_row(arrs: &[KeyArr], row: usize, out: &mut Vec<u8>) -> bool {
    out.clear();
    for a in arrs {
        if a.is_null(row) {
            return false;
        }
        a.encode(row, out);
    }
    true
}

/// The smallest and largest value one key column takes across the write. A data file
/// whose manifest bounds fall outside it cannot hold a match.
#[derive(Debug, Clone)]
enum KeyRange {
    Empty,
    Bool(bool, bool),
    Long(i64, i64),
    Int(i32, i32),
    Str(Vec<u8>, Vec<u8>),
}

impl KeyRange {
    fn fold(&mut self, a: &KeyArr, i: usize) {
        match (&mut *self, a) {
            (KeyRange::Empty, KeyArr::Bool(a)) => *self = KeyRange::Bool(a.value(i), a.value(i)),
            (KeyRange::Empty, KeyArr::I64(_, v)) => *self = KeyRange::Long(v[i], v[i]),
            (KeyRange::Empty, KeyArr::I32(_, v)) => *self = KeyRange::Int(v[i], v[i]),
            (KeyRange::Empty, KeyArr::I32AsI64(_, v)) => {
                *self = KeyRange::Long(v[i].into(), v[i].into())
            }
            (KeyRange::Empty, KeyArr::Str(a)) => {
                let s = a.value(i).as_bytes().to_vec();
                *self = KeyRange::Str(s.clone(), s);
            }
            (KeyRange::Bool(lo, hi), KeyArr::Bool(a)) => {
                *lo = *lo && a.value(i);
                *hi = *hi || a.value(i);
            }
            (KeyRange::Long(lo, hi), KeyArr::I64(_, v)) => {
                *lo = (*lo).min(v[i]);
                *hi = (*hi).max(v[i]);
            }
            (KeyRange::Long(lo, hi), KeyArr::I32AsI64(_, v)) => {
                *lo = (*lo).min(v[i].into());
                *hi = (*hi).max(v[i].into());
            }
            (KeyRange::Int(lo, hi), KeyArr::I32(_, v)) => {
                *lo = (*lo).min(v[i]);
                *hi = (*hi).max(v[i]);
            }
            (KeyRange::Str(lo, hi), KeyArr::Str(a)) => {
                let s = a.value(i).as_bytes();
                if s < lo.as_slice() {
                    *lo = s.to_vec();
                }
                if s > hi.as_slice() {
                    *hi = s.to_vec();
                }
            }
            _ => {} // resolve_key_columns fixed each column's kind; unreachable in practice
        }
    }

    /// Could a file whose bounds for this column are `[lo, hi]` hold a value in this
    /// range? Bounds are Iceberg single-value binary. Anything unexpected answers "yes":
    /// a wrong "no" would leave a stale row live, so pruning only ever errs toward reading.
    fn may_overlap(&self, lo: &[u8], hi: &[u8]) -> bool {
        fn le8(b: &[u8]) -> Option<i64> {
            Some(i64::from_le_bytes(b.try_into().ok()?))
        }
        fn le4(b: &[u8]) -> Option<i32> {
            Some(i32::from_le_bytes(b.try_into().ok()?))
        }
        match self {
            KeyRange::Empty => false,
            KeyRange::Bool(a, b) => match (lo, hi) {
                ([flo], [fhi]) => (*flo != 0) <= *b && (*fhi != 0) >= *a,
                _ => true,
            },
            // A file written before its key column was promoted from `int` records 4-byte
            // bounds, each the `long` it widens to.
            KeyRange::Long(a, b) => match (
                le8(lo).or_else(|| le4(lo).map(i64::from)),
                le8(hi).or_else(|| le4(hi).map(i64::from)),
            ) {
                (Some(flo), Some(fhi)) => flo <= *b && fhi >= *a,
                _ => true,
            },
            KeyRange::Int(a, b) => match (le4(lo), le4(hi)) {
                (Some(flo), Some(fhi)) => flo <= *b && fhi >= *a,
                _ => true,
            },
            // Iceberg orders strings by their UTF-8 bytes. A truncated lower bound is a
            // prefix (still ≤ the true minimum) and a truncated upper bound is rounded up,
            // so a bound written by any engine is safe to compare this way.
            KeyRange::Str(a, b) => lo <= b.as_slice() && hi >= a.as_slice(),
        }
    }
}

/// One part of a change's version (`changes.order_by`), compared as the column's type does.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum VersionPart {
    Int(i64),
    Bytes(Box<[u8]>),
}

/// A change's version: its `order_by` values, compared left to right.
type Version = Box<[VersionPart]>;

/// Row `row`'s version, or `None` if any part is null (a row written before the table was
/// ordered, or by a writer that left the column empty: older than any change).
fn version_of(arrs: &[KeyArr], row: usize) -> Option<Version> {
    let mut out = Vec::with_capacity(arrs.len());
    for a in arrs {
        if a.is_null(row) {
            return None;
        }
        out.push(match a {
            KeyArr::I64(_, v) => VersionPart::Int(v[row]),
            KeyArr::I32(_, v) | KeyArr::I32AsI64(_, v) => VersionPart::Int(v[row] as i64),
            KeyArr::Str(s) => VersionPart::Bytes(s.value(row).as_bytes().into()),
            KeyArr::Bool(b) => VersionPart::Int(b.value(row) as i64),
        });
    }
    Some(out.into_boxed_slice())
}

/// A version in the tombstones' byte encoding, which compares as the version does.
fn version_bytes(v: &Version) -> Vec<u8> {
    let parts: Vec<VersionValue<'_>> = v
        .iter()
        .map(|p| match p {
            VersionPart::Int(i) => VersionValue::Int(*i),
            VersionPart::Bytes(b) => VersionValue::Bytes(b),
        })
        .collect();
    encode_version(&parts)
}

/// How long a delete is remembered when the spec does not say (7 days).
pub const DEFAULT_TOMBSTONE_RETENTION_MS: i64 = 7 * 86_400_000;

/// The latest change to one key in this write: where its row landed (an upsert), or that it
/// is a delete, and its version. Whether the key had a live row in the table is set by
/// whichever scan finds that row.
struct Latest {
    slot: u32,
    pos: u64,
    delete: bool,
    version: Option<Version>,
    matched: AtomicBool,
}

/// The write half of a merge, shared by the local and object-store sinks. Rows go to the
/// partitioned writer exactly as an append's do, and their keys and placements go to the
/// tracker; [`MergeWriter::finish`] then finds and deletes what they supersede.
///
/// A batch that carries [`CHANGE_COLUMN`] is a change feed's (`changes:`): its delete rows
/// are not written at all, only remembered, and at finish they remove the key's live rows.
/// With [`MergeWriter::order_by`], the latest change to a key is the one with the greatest
/// version (the later arrival on a tie), and it applies only if it is newer than the key's
/// live row; otherwise it is stale, and the table keeps what it has.
pub struct MergeWriter {
    tracker: MergeTracker,
    /// Reused per batch: where each row of the batch landed.
    placed: Vec<Placement>,
}

impl MergeWriter {
    /// Resolve `merge_on` against the table's (already evolved) fields. Fails before any
    /// data is written if a key column is missing, repeated, or of a type that cannot key.
    pub fn new(ice_fields: &[IceField], merge_on: &[String]) -> Result<Self> {
        Ok(MergeWriter {
            tracker: MergeTracker::new(
                resolve_key_columns(ice_fields, merge_on)?,
                spill::budget()?,
            ),
            placed: Vec::new(),
        })
    }

    /// Version changes by these columns (`changes.order_by`): resolved now, against the
    /// table's fields, so a missing column or one that cannot order fails before any write.
    /// A delete is then remembered as a tombstone for `retention_ms`.
    ///
    /// This makes the merge a change feed's, whatever its batches hold: a run that reads no
    /// change still commits as the feed's merge, in the table's order. Only a change feed has
    /// an order, so an empty one is refused rather than taken as a plain merge mislabelled.
    pub fn order_by(
        &mut self,
        ice_fields: &[IceField],
        order_by: &[String],
        retention_ms: i64,
    ) -> Result<()> {
        if order_by.is_empty() {
            return Err(err(
                "a change feed's merge is ordered by at least one column; a plain merge sets none",
            ));
        }
        if retention_ms < 0 {
            return Err(err("the tombstone retention must not be negative"));
        }
        self.tracker.retention_ms = retention_ms;
        let mut out = Vec::with_capacity(order_by.len());
        for name in order_by {
            let (index, f) = ice_fields
                .iter()
                .enumerate()
                .find(|(_, f)| &f.name == name)
                .ok_or_else(|| err(format!("order_by column `{name}` is not in the schema")))?;
            let kind = match f.iceberg_type.as_str() {
                "long" | "int" | "timestamp" | "timestamptz" => KeyKind::Long,
                "date" => KeyKind::Date,
                "string" => KeyKind::Str,
                other => {
                    return Err(err(format!(
                        "cannot order changes by `{name}`: type `{other}` is not a version (use \
                         a long, int, timestamp, timestamptz, date or string column)"
                    )))
                }
            };
            out.push(KeyColumn {
                name: name.clone(),
                field_id: f.id,
                index,
                kind,
            });
        }
        self.tracker.order = out;
        // A change feed's merge, whether or not any change comes: a run that reads none (its
        // source caught up) still writes as one, in the table's own order, not as a plain merge.
        // Only a feed has an order, and an empty one was refused above.
        self.tracker.changes = true;
        Ok(())
    }

    /// Write one batch through `writer`, recording its rows' keys and placements. A change
    /// feed's batch has its [`CHANGE_COLUMN`] taken off, and its deletes kept out of the
    /// data files.
    pub fn write_batch(
        &mut self,
        writer: &mut PartitionedWriter,
        batch: &RecordBatch,
    ) -> Result<()> {
        let Ok(ci) = batch.schema().index_of(CHANGE_COLUMN) else {
            writer.write_batch_placed(batch, Some(&mut self.placed))?;
            return self.tracker.observe(batch, None, &self.placed);
        };
        self.tracker.changes = true;
        let flags = batch
            .column(ci)
            .as_any()
            .downcast_ref::<UInt8Array>()
            .ok_or_else(|| {
                err(format!(
                    "internal error: `{CHANGE_COLUMN}` is not a flag column"
                ))
            })?
            .clone();
        let keep: Vec<usize> = (0..batch.num_columns()).filter(|&i| i != ci).collect();
        let data = batch.project(&keep).map_err(err)?;
        let is_upsert: BooleanArray = flags
            .iter()
            .map(|f| Some(f != Some(CHANGE_DELETE)))
            .collect();
        let upserts = arrow_select::filter::filter_record_batch(&data, &is_upsert).map_err(err)?;
        writer.write_batch_placed(&upserts, Some(&mut self.placed))?;
        self.tracker.observe(&data, Some(&flags), &self.placed)
    }

    /// Find every row the write supersedes, reading the existing table through `files`,
    /// and write the position-delete files that remove them under `cx.staging_dir`.
    pub fn finish<F: TableFiles>(self, cx: &MergeContext, files: &F) -> Result<MergeOutcome> {
        self.tracker.finish(cx, files)
    }
}

/// The snapshot summary key a change feed's merge records its `order_by` in (the columns,
/// as a JSON array; empty for arrival order). A later merge reads the nearest one in the
/// table's history and refuses to apply changes ordered another way.
pub const CHANGES_ORDER_KEY: &str = "shapeshift.changes.order-by";

/// The `order_by` the table's changes were last applied with: the value of
/// [`CHANGES_ORDER_KEY`] on the nearest snapshot in the current snapshot's ancestry that
/// has one (a write by another engine records none, and changes nothing). `Err` holds a
/// recorded value that is not a list of names: an order this build cannot read, which no
/// merge may claim to match.
pub fn table_change_order(
    meta: &serde_json::Value,
) -> Option<std::result::Result<Vec<String>, String>> {
    let snapshots = meta["snapshots"].as_array()?;
    let by_id = |id: i64| {
        snapshots
            .iter()
            .find(|s| s["snapshot-id"].as_i64() == Some(id))
    };
    let mut cur = meta["current-snapshot-id"].as_i64().filter(|&id| id != -1);
    let mut hops = 0usize;
    while let Some(id) = cur {
        let s = by_id(id)?;
        if let Some(v) = s["summary"][CHANGES_ORDER_KEY].as_str() {
            return Some(serde_json::from_str(v).map_err(|_| v.to_string()));
        }
        cur = s["parent-snapshot-id"].as_i64();
        hops += 1;
        if hops > snapshots.len() {
            return None; // a cycle: malformed metadata, and nothing to compare with
        }
    }
    None
}

/// Follows the keys of one merge write as its batches are written.
struct MergeTracker {
    keys: Vec<KeyColumn>,
    /// `changes.order_by`, resolved; empty: arrival order.
    order: Vec<KeyColumn>,
    /// A batch of this write carried [`CHANGE_COLUMN`].
    changes: bool,
    /// How long a delete is remembered (with `order`).
    retention_ms: i64,
    index: HashMap<Box<[u8]>, u32>,
    latest: Vec<Latest>,
    /// Rows this write wrote that a later change to their key superseded — deleted at finish.
    superseded: Vec<Placement>,
    ranges: Vec<KeyRange>,
    null_key_rows: u64,
    scratch: Vec<u8>,
    /// What the in-memory key map may hold ([`spill::MEMORY_ENV`]), and about what it holds.
    budget: usize,
    held: usize,
    /// Once the key map outgrew its budget: every change since, in partition files by key.
    spill: Option<ChangeSpill>,
    /// A data file at least this large is read a row group per reader.
    split_bytes: i64,
}

/// A key map spilled to disk: its directory, the partition files of its changes, and how
/// many it holds.
struct ChangeSpill {
    dir: SpillDir,
    parts: Partitioned,
    records: u64,
    buf: Vec<u8>,
}

/// A version as a spill record carries it.
fn version_parts(v: &Version) -> Vec<VersionPartRef> {
    v.iter()
        .map(|p| match p {
            VersionPart::Int(i) => VersionPartRef::Int(*i),
            VersionPart::Bytes(b) => VersionPartRef::Bytes(b.to_vec()),
        })
        .collect()
}

/// A spill record's version, as the key map holds it.
fn version_from_parts(parts: Vec<VersionPartRef>) -> Version {
    parts
        .into_iter()
        .map(|p| match p {
            VersionPartRef::Int(i) => VersionPart::Int(i),
            VersionPartRef::Bytes(b) => VersionPart::Bytes(b.into_boxed_slice()),
        })
        .collect::<Vec<_>>()
        .into_boxed_slice()
}

/// Fold one change into a key map, as a write's changes are folded in arrival order: the
/// greater version wins, the later on a tie (or with no order), and a row of this write's that
/// loses goes to `superseded`. True when the key is new to the map.
/// What a version holds in memory: each part, and a string part's bytes.
fn version_cost(v: &Option<Version>) -> usize {
    v.as_ref().map_or(0, |v| {
        v.iter()
            .map(|p| match p {
                VersionPart::Int(_) => 16,
                VersionPart::Bytes(b) => 16 + b.len(),
            })
            .sum()
    })
}

/// Fold one change into the key map. Returns how much more (or less) the map now holds, in
/// [`spill::key_cost`]'s bytes: a new key's whole cost, a newer version's difference from the
/// one it replaces, nothing for an older change it keeps out.
fn fold(
    index: &mut HashMap<Box<[u8]>, u32>,
    latest: &mut Vec<Latest>,
    superseded: &mut Vec<Placement>,
    key: &[u8],
    (slot, pos): Placement,
    delete: bool,
    version: Option<Version>,
) -> Result<isize> {
    match index.get(key) {
        Some(&i) => {
            let l = &mut latest[i as usize];
            if version >= l.version {
                if !l.delete {
                    superseded.push((l.slot, l.pos));
                }
                let grew = version_cost(&version) as isize - version_cost(&l.version) as isize;
                l.slot = slot;
                l.pos = pos;
                l.delete = delete;
                l.version = version;
                Ok(grew)
            } else {
                if !delete {
                    superseded.push((slot, pos));
                }
                Ok(0)
            }
        }
        None => {
            let i = u32::try_from(latest.len())
                .map_err(|_| err("a merge write carries more than 2^32 distinct keys"))?;
            let cost = spill::key_cost(key, version_cost(&version));
            index.insert(key.into(), i);
            latest.push(Latest {
                slot,
                pos,
                delete,
                version,
                matched: AtomicBool::new(false),
            });
            Ok(cost as isize)
        }
    }
}

impl MergeTracker {
    fn new(keys: Vec<KeyColumn>, budget: usize) -> Self {
        let ranges = vec![KeyRange::Empty; keys.len()];
        MergeTracker {
            keys,
            order: Vec::new(),
            changes: false,
            retention_ms: DEFAULT_TOMBSTONE_RETENTION_MS,
            index: HashMap::new(),
            latest: Vec::new(),
            superseded: Vec::new(),
            ranges,
            null_key_rows: 0,
            scratch: Vec::new(),
            budget,
            held: 0,
            spill: None,
            split_bytes: SPLIT_FILE_BYTES,
        }
    }

    /// Record one batch. `flags`, for a change feed, says which rows are deletes; the rows
    /// that are not were written, and `placed[i]` is where the `i`th of them landed.
    fn observe(
        &mut self,
        batch: &RecordBatch,
        flags: Option<&UInt8Array>,
        placed: &[Placement],
    ) -> Result<()> {
        let arrs = self
            .keys
            .iter()
            .map(|k| KeyArr::new(batch.column(k.index).as_ref(), k.kind))
            .collect::<Result<Vec<_>>>()?;
        let order = self
            .order
            .iter()
            .map(|k| KeyArr::new(batch.column(k.index).as_ref(), k.kind))
            .collect::<Result<Vec<_>>>()?;
        let mut next_placed = placed.iter();
        for row in 0..batch.num_rows() {
            let delete = flags.is_some_and(|f| f.value(row) == CHANGE_DELETE);
            let at = if delete {
                (u32::MAX, 0)
            } else {
                *next_placed.next().ok_or_else(|| {
                    err("internal error: a merge row was written without a placement")
                })?
            };
            if !encode_row(&arrs, row, &mut self.scratch) {
                // A delete always has a key (the shaper refuses one without).
                self.null_key_rows += 1;
                continue;
            }
            let version = if order.is_empty() {
                None
            } else {
                version_of(&order, row)
            };
            for (r, a) in self.ranges.iter_mut().zip(&arrs) {
                r.fold(a, row);
            }
            if let Some(s) = &mut self.spill {
                let parts = version.as_ref().map(version_parts);
                s.push(&self.scratch, at, delete, parts.as_deref())?;
                continue;
            }
            let grew = fold(
                &mut self.index,
                &mut self.latest,
                &mut self.superseded,
                &self.scratch,
                at,
                delete,
                version,
            )?;
            self.held = self.held.saturating_add_signed(grew);
            if grew > 0 && self.held > self.budget {
                self.start_spill()?;
            }
        }
        Ok(())
    }

    /// The key map has outgrown its budget: write it out, by partition, and take every later
    /// change there too.
    fn start_spill(&mut self) -> Result<()> {
        let dir = SpillDir::new()?;
        let parts = Partitioned::create(dir.path(), "changes")?;
        let mut s = ChangeSpill {
            dir,
            parts,
            records: 0,
            buf: Vec::new(),
        };
        // Both maps are moved out and consumed, so their allocations go as the spill is
        // written, not after the merge.
        let latest = std::mem::take(&mut self.latest);
        let index = std::mem::take(&mut self.index);
        for (key, i) in index {
            let l = &latest[i as usize];
            let parts = l.version.as_ref().map(version_parts);
            s.push(&key, (l.slot, l.pos), l.delete, parts.as_deref())?;
        }
        tracing::debug!(
            keys = s.records,
            budget = self.budget,
            dir = %s.dir.path().display(),
            "the merge's key map spills to disk"
        );
        self.held = 0;
        self.spill = Some(s);
        Ok(())
    }

    /// Whether a data file's manifest bounds leave room for one of this write's keys.
    /// A key column without bounds (all-null, or never recorded) cannot prune.
    fn may_hold(&self, entry: &ManifestEntry) -> bool {
        self.keys.iter().zip(&self.ranges).all(|(k, range)| {
            let lo = entry.lower_bounds.iter().find(|(id, _)| *id == k.field_id);
            let hi = entry.upper_bounds.iter().find(|(id, _)| *id == k.field_id);
            match (lo, hi) {
                (Some((_, lo)), Some((_, hi))) => range.may_overlap(lo, hi),
                _ => true,
            }
        })
    }

    /// Open one existing data file for its key columns (and, with `order_by`, its version
    /// columns): its footer, and where each column lands in a projected batch. A key column the
    /// file lacks takes the value its metadata gives every row of it (`table`'s [`Absent`]), as
    /// a file migrated without its identity partition's columns does. `None` for a file with
    /// none to give: every row has a null key there (the file predates the column), and nothing
    /// in it can match.
    fn open_keys<'a, F: TableFiles>(
        &self,
        files: &'a F,
        entry: &'a ManifestEntry,
        table: &'a ScanTable,
    ) -> Result<Option<KeyFile<'a, F>>> {
        let path = entry.file_path.as_str();
        let pq = RangedParquet::open(files, path, u64::try_from(entry.file_size).ok())?;
        let schema = pq.schema().clone();
        // Locate each column by its Iceberg field-id (the name is the fallback for a file
        // written without ids). A file without a version column predates the ordering, so its
        // rows have no version (older than any change).
        let locate = |k: &KeyColumn| {
            let by_id = schema.fields().iter().position(|f| {
                f.metadata()
                    .get("PARQUET:field_id")
                    .and_then(|v| v.parse::<i32>().ok())
                    == Some(k.field_id)
            });
            by_id.or_else(|| schema.fields().iter().position(|f| f.name() == &k.name))
        };
        let mut srcs = Vec::with_capacity(self.keys.len());
        for k in &self.keys {
            srcs.push(match locate(k) {
                Some(i) => KeySrc::Col(i),
                None => match table.absent.value(entry, k) {
                    Some(v) => KeySrc::Given(v),
                    None => return Ok(None),
                },
            });
        }
        let roots: Vec<usize> = srcs
            .iter()
            .filter_map(|s| match s {
                KeySrc::Col(i) => Some(*i),
                KeySrc::Given(_) => None,
            })
            .collect();
        let order_roots: Vec<Option<usize>> = self.order.iter().map(locate).collect();
        let versioned = !self.order.is_empty() && order_roots.iter().all(Option::is_some);
        // And the columns the equality deletes that reach the file match on.
        let eq = table
            .eq
            .as_ref()
            .map(|e| (e, e.for_file(entry)))
            .filter(|(_, f)| !f.is_empty());
        // A projection keeps the file's column order, so map each column to its rank.
        let mut sorted = roots.clone();
        if versioned {
            sorted.extend(order_roots.iter().flatten().copied());
        }
        if let Some((e, _)) = &eq {
            sorted.extend(e.placement.roots(&schema));
        }
        // With every key given (and no version or delete column to read), the projection is
        // empty: no column chunk is fetched, and each batch still counts the rows the footer
        // gives its row group.
        sorted.sort_unstable();
        sorted.dedup();
        let rank = |r: usize| sorted.binary_search(&r).unwrap();
        let gone = eq
            .map(|(e, f)| {
                let placed = e.placement.place(&f, entry, &schema, rank, path)?;
                Ok::<_, ShapeError>((f, placed))
            })
            .transpose()?;
        let cols: Vec<KeySrc> = srcs
            .into_iter()
            .map(|s| match s {
                KeySrc::Col(r) => KeySrc::Col(rank(r)),
                given => given,
            })
            .collect();
        let order_cols: Vec<usize> = if versioned {
            order_roots.iter().flatten().map(|&r| rank(r)).collect()
        } else {
            Vec::new()
        };
        let mask = ProjectionMask::roots(pq.parquet_schema(), sorted.iter().copied());
        let mut starts = Vec::with_capacity(pq.num_row_groups());
        let mut at = 0u64;
        for rg in 0..pq.num_row_groups() {
            starts.push(at);
            at += pq.row_group_rows(rg);
        }
        Ok(Some(KeyFile {
            pq,
            mask,
            cols,
            order_cols,
            versioned,
            starts,
            gone,
        }))
    }

    /// What a merge's scan reads, as work for its readers: each candidate file whole, except a
    /// large one (its manifest records [`SPLIT_FILE_BYTES`] or more), whose footer is read now
    /// and whose row groups are each one piece of work. So one large file is read by every
    /// reader, not one while the rest wait.
    fn plan_scan<'a, F: TableFiles>(
        &self,
        files: &'a F,
        candidates: &[&'a ManifestEntry],
        table: &'a ScanTable,
    ) -> Result<ScanPlan<'a, F>> {
        let split = readers_for(files) > 1;
        let large: Vec<usize> = (0..candidates.len())
            .filter(|&i| split && candidates[i].file_size >= self.split_bytes)
            .collect();
        let opened = read_each(files, &large, |&i| {
            self.open_keys(files, candidates[i], table)
        })?;
        let mut work = Vec::new();
        let mut next_large = 0usize;
        for i in 0..candidates.len() {
            if large.get(next_large) == Some(&i) {
                if let Some(kf) = &opened[next_large] {
                    work.extend((0..kf.pq.num_row_groups()).map(|rg| Work::Group {
                        file: i,
                        opened: next_large,
                        rg,
                    }));
                }
                next_large += 1;
            } else {
                work.push(Work::Whole(i));
            }
        }
        Ok((opened, work))
    }

    /// Read a merge's candidates, piece by piece across every reader, a batch of them at a
    /// time: a batch opens at most [`MOST_OPEN_FOOTERS`] large files' footers, which go before
    /// the next batch's are read, so a table of many large files holds a bounded number at once.
    /// `read` gets the candidate's index and the piece; `absorb` takes each piece's result, a
    /// batch at a time, in the order of the batch's work.
    fn scan_batched<'a, F: TableFiles, T: Send>(
        &self,
        files: &'a F,
        candidates: &[&'a ManifestEntry],
        table: &'a ScanTable,
        read: impl Fn(usize, Part<'_, 'a, F>) -> Result<T> + Sync,
        mut absorb: impl FnMut(usize, T),
    ) -> Result<()> {
        let mut start = 0;
        while start < candidates.len() {
            let mut end = start;
            let mut large = 0;
            while end < candidates.len() {
                let is_large = candidates[end].file_size >= self.split_bytes;
                if is_large && large == MOST_OPEN_FOOTERS {
                    break;
                }
                large += usize::from(is_large);
                end += 1;
            }
            let batch = &candidates[start..end];
            let (opened, work) = self.plan_scan(files, batch, table)?;
            let found = read_each(files, &work, |w| {
                let (i, part) = w.part(&opened);
                read(start + i, part)
            })?;
            for (w, piece) in work.iter().zip(found) {
                absorb(start + w.file(), piece);
            }
            start = end;
        }
        Ok(())
    }

    /// Read a piece of a merge's scan (a whole file, or one row group of an opened one) and
    /// hand `visit` each live row with a key: its position in the file, the key's bytes, and
    /// the version columns (`order`, empty for a file that predates the ordering) with the
    /// row's index in them. `deleted` is the file's already-deleted positions (sorted): a row a
    /// previous merge removed is not live, so it is neither matched nor deleted twice. Only the
    /// footer and, one row group at a time, the key columns' chunks are fetched.
    fn scan_rows<F: TableFiles>(
        &self,
        files: &F,
        entry: &ManifestEntry,
        part: Part<'_, '_, F>,
        deleted: &[u64],
        table: &ScanTable,
        mut visit: impl FnMut(u64, &[u8], &[KeyArr<'_>], usize) -> Result<()>,
    ) -> Result<()> {
        let path = entry.file_path.as_str();
        let whole;
        let (kf, groups) = match part {
            Part::Whole => {
                let Some(kf) = self.open_keys(files, entry, table)? else {
                    return Ok(());
                };
                whole = kf;
                (&whole, 0..whole.pq.num_row_groups())
            }
            Part::Group(kf, rg) => (kf, rg..rg + 1),
        };
        let order_keys: &[KeyColumn] = if kf.versioned { &self.order } else { &[] };
        let mut scratch = Vec::new();
        let mut pos = kf.starts.get(groups.start).copied().unwrap_or(0);
        let first = deleted.partition_point(|&d| d < pos);
        let mut next_deleted = deleted[first..].iter().peekable();
        for rg in groups {
            for batch in kf.pq.row_group(rg, &kf.mask)? {
                let batch = batch.map_err(|e| batch_err(path, e))?;
                let key_cols = self
                    .keys
                    .iter()
                    .zip(&kf.cols)
                    .map(|(k, s)| match s {
                        KeySrc::Col(c) => Ok(batch.column(*c).clone()),
                        KeySrc::Given(v) => given_array(v, k, batch.num_rows(), path),
                    })
                    .collect::<Result<Vec<ArrayRef>>>()?;
                let arrs = self
                    .keys
                    .iter()
                    .zip(&key_cols)
                    .map(|(k, a)| KeyArr::new(a.as_ref(), k.kind))
                    .collect::<Result<Vec<_>>>()?;
                let order = order_keys
                    .iter()
                    .zip(&kf.order_cols)
                    .map(|(k, &c)| KeyArr::new(batch.column(c).as_ref(), k.kind))
                    .collect::<Result<Vec<_>>>()?;
                // The batch's rows an equality delete removes (ascending), by the deletes that
                // reach the file and where `open_keys` placed their columns.
                let gone = match &kf.gone {
                    Some((f, placed)) => {
                        f.deleted_rows(batch.num_rows(), |id| placed.column(&batch, id), path)?
                    }
                    None => Vec::new(),
                };
                let mut next_gone = gone.iter().peekable();
                for row in 0..batch.num_rows() {
                    let here = pos;
                    pos += 1;
                    while next_deleted.next_if(|&&d| d < here).is_some() {}
                    while next_gone.next_if(|&&g| g < row).is_some() {}
                    // Both cursors move past the row whichever delete removes it: a row a
                    // position delete and an equality delete both remove (an earlier merge's,
                    // then another engine's) must not stay at the head of the other.
                    let by_position = next_deleted.next_if(|&&d| d == here).is_some();
                    let by_equality = next_gone.next_if(|&&g| g == row).is_some();
                    if by_position || by_equality {
                        continue;
                    }
                    if !encode_row(&arrs, row, &mut scratch) {
                        continue;
                    }
                    visit(here, &scratch, &order, row)?;
                }
            }
        }
        Ok(())
    }

    /// [`MergeTracker::scan_rows`] against the in-memory key map: the file's live rows whose
    /// key this write carries, each with the key's entry, and the newest version of each such
    /// key in the file. Several files are scanned at once, so this only reads the tracker
    /// (marking a key matched is atomic).
    fn scan_file<F: TableFiles>(
        &self,
        files: &F,
        entry: &ManifestEntry,
        part: Part<'_, '_, F>,
        deleted: &[u64],
        table: &ScanTable,
    ) -> Result<FileHits> {
        let mut hits = FileHits::default();
        self.scan_rows(
            files,
            entry,
            part,
            deleted,
            table,
            |here, key, order, row| {
                let Some(&i) = self.index.get(key) else {
                    return Ok(());
                };
                self.latest[i as usize]
                    .matched
                    .store(true, Ordering::Relaxed);
                hits.hits.push((here, i));
                // Only the newest version of each key in the file is kept.
                if let Some(v) = (!order.is_empty())
                    .then(|| version_of(order, row))
                    .flatten()
                {
                    match hits.newest.get_mut(&i) {
                        Some(n) if *n >= v => {}
                        Some(n) => *n = v,
                        None => {
                            hits.newest.insert(i, v);
                        }
                    }
                }
                Ok(())
            },
        )?;
        Ok(hits)
    }

    /// [`MergeTracker::scan_rows`] against a spilled key map: every live row whose key the
    /// filter may hold goes to its key's partition in `out`, with its file (`entry`, an index
    /// into the scan's candidates), position and version. Rows are buffered a megabyte at a
    /// time, so files scanned at once take the lock seldom.
    fn scan_file_spilled<F: TableFiles>(
        &self,
        files: &F,
        (entry, at): (&ManifestEntry, u32),
        part: Part<'_, '_, F>,
        (deleted, table): (&[u64], &ScanTable),
        bloom: &Bloom,
        out: &std::sync::Mutex<Partitioned>,
    ) -> Result<()> {
        let mut bufs: Vec<Vec<u8>> = vec![Vec::new(); spill::PARTITIONS];
        let mut held = 0usize;
        let flush = |bufs: &mut Vec<Vec<u8>>| -> Result<()> {
            let mut parts = out
                .lock()
                .map_err(|_| err("internal error: a scan's spill lock was poisoned"))?;
            for (p, b) in bufs.iter_mut().enumerate() {
                if !b.is_empty() {
                    parts.append(p, b)?;
                    b.clear();
                }
            }
            Ok(())
        };
        self.scan_rows(
            files,
            entry,
            part,
            deleted,
            table,
            |here, key, order, row| {
                let h = spill::key_hash(key);
                if !bloom.may_contain(h) {
                    return Ok(());
                }
                let version = (!order.is_empty())
                    .then(|| version_of(order, row))
                    .flatten()
                    .map(|v| version_parts(&v));
                let b = &mut bufs[spill::partition_of(h)];
                let before = b.len();
                spill::encode_hit(b, key, at, here, version.as_deref());
                held += b.len() - before;
                if held >= 1 << 20 {
                    flush(&mut bufs)?;
                    held = 0;
                }
                Ok(())
            },
        )?;
        flush(&mut bufs)
    }

    /// Find every row this write supersedes, write the position-delete files that remove
    /// them (under `staging_dir`, one per partition), and report what the merge did.
    fn finish<F: TableFiles>(mut self, cx: &MergeContext, files: &F) -> Result<MergeOutcome> {
        // A table whose changes were applied in one order takes no merge in another: its
        // rows' versions would be compared with something they never were.
        let ours = self.changes.then(|| {
            self.order
                .iter()
                .map(|k| k.name.clone())
                .collect::<Vec<_>>()
        });
        let recorded = cx.prior.and_then(|p| table_change_order(&p.metadata));
        if let Some(Err(raw)) = &recorded {
            return Err(err(format!(
                "the table records its change order as {raw:?} ({CHANGES_ORDER_KEY}), which this \
                 build cannot read: it merges nothing into the table rather than guess the order"
            )));
        }
        if let Some(Ok(theirs)) = recorded {
            if !theirs.is_empty() && ours.as_ref() != Some(&theirs) {
                let theirs = theirs.join(", ");
                return Err(err(format!(
                    "the table's changes are ordered by `{theirs}` ({CHANGES_ORDER_KEY}); this \
                     write {}, which would apply changes out of order: use `changes.order_by: \
                     [{theirs}]`",
                    match ours.as_deref() {
                        None => "is a plain merge".to_string(),
                        Some([]) => "has no `changes.order_by`".to_string(),
                        Some(o) => format!("orders them by `{}`", o.join(", ")),
                    }
                )));
            }
        }

        // The keys the table deleted, and the versions that deleted them. A file that cannot
        // be read, or that was written for another key or order, stops the merge: going on
        // without it could bring deleted rows back.
        let ordered = self.changes && !self.order.is_empty();
        let order_names: Vec<String> = self.order.iter().map(|k| k.name.clone()).collect();
        let key_names: Vec<String> = self.keys.iter().map(|k| k.name.clone()).collect();
        let mut tombstones: Option<Tombstones> = None;
        // A tombstone past the retention judges no change, and is let go when the file is next
        // written.
        let now = crate::snapshot_timestamp_ms();
        let cutoff = now.saturating_sub(self.retention_ms);
        if let Some(r) = cx
            .prior
            .map(|p| table_tombstones(&p.metadata))
            .transpose()?
            .flatten()
        {
            let path = join_location(cx.base_location, &r.key);
            if ordered {
                let set = Tombstones::from_puffin(&path, files.read(&path)?, cutoff)?;
                if set.key_columns != key_names || set.order_by != order_names {
                    return Err(err(format!(
                        "the table's tombstones ({path}) are keyed on [{}] and ordered by [{}]; \
                         this merge is keyed on [{}] and ordered by [{}], so it cannot apply them",
                        set.key_columns.join(", "),
                        set.order_by.join(", "),
                        key_names.join(", "),
                        order_names.join(", ")
                    )));
                }
                tombstones = Some(set);
            } else if r.count > 0 {
                return Err(err(format!(
                    "the table remembers {} deleted key(s) ({path}); a merge that does not order \
                     its changes would ignore them and could bring those rows back",
                    r.count
                )));
            }
        }
        // With an order, the tombstones after this write start from the table's. Each key is
        // judged against them before its own change is remembered, and every key once.
        let mut set = if ordered {
            Some(tombstones.unwrap_or_else(|| {
                Tombstones::empty(key_names.clone(), order_names.clone(), cutoff)
            }))
        } else {
            tombstones
        };

        let mut judged = Judged::default();
        let mut targets: HashMap<String, Target> = HashMap::new();
        let mut superseded = std::mem::take(&mut self.superseded);
        let mut scanned = 0u64;
        let mut pruned = 0u64;
        let mut spilled_bytes = 0u64;
        match self.spill.take() {
            None => {
                // With no non-null key in the write there is nothing to match: skip the scan
                // rather than report every file as "pruned".
                let mut table_hits: Vec<(&ManifestEntry, FileHits)> = Vec::new();
                let live = match cx.prior.filter(|_| !self.latest.is_empty()) {
                    Some(prior) => {
                        Some((prior, live_files_with_equality_of(files, &prior.manifests)?))
                    }
                    None => None,
                };
                if let Some((prior, live)) = &live {
                    let (candidates, skipped): (Vec<&ManifestEntry>, Vec<&ManifestEntry>) =
                        live.data.iter().partition(|e| self.may_hold(e));
                    pruned = skipped.len() as u64;
                    scanned = candidates.len() as u64;
                    let table = &ScanTable::load(files, prior, &live.equality, &candidates)?;
                    let tracker = &self;
                    // A file read in pieces: its pieces' rows together, and its newest
                    // version of each key across them.
                    let mut per_file: Vec<FileHits> =
                        candidates.iter().map(|_| FileHits::default()).collect();
                    self.scan_batched(
                        files,
                        &candidates,
                        table,
                        |i, part| {
                            let entry = candidates[i];
                            let deleted = live
                                .deletes
                                .get(&entry.file_path)
                                .map(Vec::as_slice)
                                .unwrap_or(&[]);
                            tracker.scan_file(files, entry, part, deleted, table)
                        },
                        |i, piece| per_file[i].absorb(piece),
                    )?;
                    table_hits = candidates.into_iter().zip(per_file).collect();
                }
                // The clock of a delete this write remembers starts once the scan is done, as
                // close to the commit as the merge can know it.
                let written_at = crate::snapshot_timestamp_ms();
                judge(
                    &Keys {
                        index: &self.index,
                        latest: &self.latest,
                        ordered_by: !self.order.is_empty(),
                        remember: ordered,
                        written_at,
                    },
                    table_hits,
                    set.as_mut(),
                    &mut superseded,
                    &mut targets,
                    &mut judged,
                )?;
            }
            Some(spilled) => {
                let change_bytes = spilled.parts.bytes;
                let changes = spilled.parts.finish()?;
                let dir = spilled.dir;
                // 1. A filter of every key the write changed.
                let mut bloom = Bloom::with_capacity(spilled.records);
                for path in &changes {
                    let mut r = RecordFile::open(path)?;
                    while let Some(c) = r.change()? {
                        bloom.insert(spill::key_hash(c.key));
                    }
                }
                // 2. One scan of the table: the rows the filter may hold, to their key's
                // partition.
                let live = match cx.prior.filter(|_| spilled.records > 0) {
                    Some(prior) => {
                        Some((prior, live_files_with_equality_of(files, &prior.manifests)?))
                    }
                    None => None,
                };
                let mut candidates: Vec<&ManifestEntry> = Vec::new();
                let hits_out = std::sync::Mutex::new(Partitioned::create(dir.path(), "hits")?);
                if let Some((prior, live)) = &live {
                    let skipped;
                    (candidates, skipped) = live.data.iter().partition(|e| self.may_hold(e));
                    pruned = skipped.len() as u64;
                    scanned = candidates.len() as u64;
                    let table = &ScanTable::load(files, prior, &live.equality, &candidates)?;
                    let tracker = &self;
                    let (bloom, hits_out) = (&bloom, &hits_out);
                    let candidates = &candidates;
                    self.scan_batched(
                        files,
                        candidates,
                        table,
                        |i, part| {
                            let entry = candidates[i];
                            let deleted = live
                                .deletes
                                .get(&entry.file_path)
                                .map(Vec::as_slice)
                                .unwrap_or(&[]);
                            tracker.scan_file_spilled(
                                files,
                                (entry, i as u32),
                                part,
                                (deleted, table),
                                bloom,
                                hits_out,
                            )
                        },
                        |_, ()| {},
                    )?;
                }
                let hits_out = hits_out
                    .into_inner()
                    .map_err(|_| err("internal error: a scan's spill lock was poisoned"))?;
                spilled_bytes = change_bytes + hits_out.bytes;
                let hits = hits_out.finish()?;
                drop(bloom);
                let written_at = crate::snapshot_timestamp_ms();
                // 3. Each partition: its changes folded as the write would have folded them,
                // matched to the table's rows of its keys, and judged.
                for (changes_at, hits_at) in changes.iter().zip(&hits) {
                    let mut index: HashMap<Box<[u8]>, u32> = HashMap::new();
                    let mut latest: Vec<Latest> = Vec::new();
                    let mut r = RecordFile::open(changes_at)?;
                    while let Some(c) = r.change()? {
                        fold(
                            &mut index,
                            &mut latest,
                            &mut superseded,
                            c.key,
                            c.at,
                            c.delete,
                            c.version.map(version_from_parts),
                        )?;
                    }
                    drop(r);
                    let mut by_entry: HashMap<u32, FileHits> = HashMap::new();
                    let mut r = RecordFile::open(hits_at)?;
                    while let Some(h) = r.hit()? {
                        // A false positive of the filter is no key of the write's.
                        let Some(&i) = index.get(h.key) else {
                            continue;
                        };
                        latest[i as usize].matched.store(true, Ordering::Relaxed);
                        let fh = by_entry.entry(h.entry).or_default();
                        fh.hits.push((h.pos, i));
                        if let Some(v) = h.version.map(version_from_parts) {
                            match fh.newest.get_mut(&i) {
                                Some(n) if *n >= v => {}
                                Some(n) => *n = v,
                                None => {
                                    fh.newest.insert(i, v);
                                }
                            }
                        }
                    }
                    drop(r);
                    let mut table_hits = Vec::with_capacity(by_entry.len());
                    for (e, fh) in by_entry {
                        let entry = candidates.get(e as usize).copied().ok_or_else(|| {
                            err("internal error: a spilled hit names a file the scan did not read")
                        })?;
                        table_hits.push((entry, fh));
                    }
                    judge(
                        &Keys {
                            index: &index,
                            latest: &latest,
                            ordered_by: !self.order.is_empty(),
                            remember: ordered,
                            written_at,
                        },
                        table_hits,
                        set.as_mut(),
                        &mut superseded,
                        &mut targets,
                        &mut judged,
                    )?;
                }
                drop(dir);
            }
        }

        // Earlier occurrences of a key within this write, and a stale upsert's own row, in
        // the files it just wrote.
        let duplicates_in_input = superseded.len() as u64 - judged.stale_rows_written;
        let written_removed = superseded.len() as u64;
        let mut targets: Vec<Target> = targets.into_values().collect();
        let mut by_slot: HashMap<u32, Vec<u64>> = HashMap::new();
        for (slot, pos) in superseded {
            by_slot.entry(slot).or_default().push(pos);
        }
        for (slot, positions) in by_slot {
            let f = cx.new_files.get(slot as usize).ok_or_else(|| {
                err("internal error: a merge placement names a data file that was not written")
            })?;
            targets.push(Target {
                path: join_location(cx.base_location, &f.data_key),
                partition: f.partition.clone(),
                positions,
            });
        }

        // The tombstones after this write: its applied deletes remembered, the keys it
        // re-created retired, and those past the retention trimmed. Written only when
        // something changed; otherwise the snapshot names the file the table has.
        let mut new_tombstones = None;
        let (mut t_live, mut t_trimmed) = (set.as_ref().map_or(0, Tombstones::held), 0u64);
        if let Some(set) = set.as_ref().filter(|_| ordered) {
            if set.changed() {
                let key = format!("metadata/tombstones-{}.puffin", Uuid::new_v4());
                let local = cx.staging_dir.join(&key);
                if let Some(dir) = local.parent() {
                    std::fs::create_dir_all(dir).map_err(err)?;
                }
                // Streamed to the file as it is written: never held whole.
                let wrote = File::create(&local).map_err(err).and_then(|f| {
                    let mut out = std::io::BufWriter::with_capacity(1 << 20, f);
                    let wrote = set.write_to(&mut out, cx.snapshot_id, cx.sequence_number)?;
                    std::io::Write::flush(&mut out).map_err(err)?;
                    Ok(wrote)
                });
                let (written, size) = match wrote {
                    Ok(w) => w,
                    Err(e) => {
                        let _ = std::fs::remove_file(&local);
                        return Err(e);
                    }
                };
                (t_live, t_trimmed) = (written.live, written.trimmed);
                new_tombstones = Some(TombstoneRef {
                    key,
                    count: written.live,
                    bytes: size.bytes,
                    footer_bytes: size.footer,
                    snapshot_id: cx.snapshot_id,
                    sequence_number: cx.sequence_number,
                });
            }
        }
        // The delete files. If they cannot be written, the tombstone file goes too: nothing
        // of a failed merge stays behind.
        let delete_files = match write_delete_files(cx, targets) {
            Ok(files) => files,
            Err(e) => {
                if let Some(t) = &new_tombstones {
                    let _ = std::fs::remove_file(cx.staging_dir.join(&t.key));
                }
                return Err(e);
            }
        };

        let summary = MergeSummary {
            key_columns: self.keys.iter().map(|k| k.name.clone()).collect(),
            distinct_keys: judged.distinct_keys,
            keys_updated: judged.keys_updated,
            keys_inserted: judged.keys_inserted,
            prior_rows_replaced: judged.prior_rows_replaced,
            duplicates_in_input,
            null_key_rows: self.null_key_rows,
            data_files_scanned: scanned,
            data_files_pruned: pruned,
            delete_files: delete_files.len() as u64,
            position_deletes: judged.prior_rows_replaced + judged.rows_deleted + written_removed,
            keys_deleted: judged.keys_deleted,
            rows_deleted: judged.rows_deleted,
            changes_stale: judged.changes_stale,
            order_by: self.order.iter().map(|k| k.name.clone()).collect(),
            tombstones_written: judged.t_written,
            tombstones_retired: judged.t_retired,
            tombstones_trimmed: t_trimmed,
            tombstones_live: t_live,
            key_map_spilled_bytes: spilled_bytes,
        };
        Ok(MergeOutcome {
            delete_files,
            summary,
            changes_order: ours,
            tombstones: new_tombstones,
        })
    }
}

impl ChangeSpill {
    /// Append one change to its key's partition.
    fn push(
        &mut self,
        key: &[u8],
        at: Placement,
        delete: bool,
        version: Option<&[VersionPartRef]>,
    ) -> Result<()> {
        self.buf.clear();
        spill::encode_change(&mut self.buf, key, at, delete, version);
        self.records += 1;
        let p = spill::partition_of(spill::key_hash(key));
        self.parts.append(p, &self.buf)
    }
}

/// A set of keys to judge (the whole write's, or one spilled partition's), and how.
struct Keys<'a> {
    index: &'a HashMap<Box<[u8]>, u32>,
    latest: &'a [Latest],
    /// The write orders its changes (`changes.order_by`): a change older than its key's live
    /// row is stale.
    ordered_by: bool,
    /// A change feed with an order: its applied deletes are remembered as tombstones.
    remember: bool,
    written_at: i64,
}

/// What judging a write's keys found, summed over every set of keys judged.
#[derive(Default)]
struct Judged {
    prior_rows_replaced: u64,
    rows_deleted: u64,
    changes_stale: u64,
    /// Rows this write wrote for changes that turned out stale (deleted again at finish).
    stale_rows_written: u64,
    keys_updated: u64,
    keys_inserted: u64,
    keys_deleted: u64,
    distinct_keys: u64,
    t_written: u64,
    t_retired: u64,
}

/// Judge one set of keys against the table's rows of them (`table_hits`, by file): which
/// changes are stale (not newer than the key's live row, or than its tombstone), which table
/// rows they delete (into `targets`, by data file), the stale upserts' own rows (into
/// `superseded`), and, with `keys.remember`, the tombstones they leave or retire (in `set`).
/// Each key is judged once, so judging a write's keys a partition at a time comes to what
/// judging them all at once would.
fn judge(
    keys: &Keys,
    table_hits: Vec<(&ManifestEntry, FileHits)>,
    mut set: Option<&mut Tombstones>,
    superseded: &mut Vec<Placement>,
    targets: &mut HashMap<String, Target>,
    j: &mut Judged,
) -> Result<()> {
    let latest = keys.latest;
    // With `order_by`, a key's change applies only if it is newer than every live row of the
    // key: equal is stale too, so a replayed feed changes nothing.
    let mut stale = vec![false; latest.len()];
    if keys.ordered_by {
        let mut newest: Vec<Option<&Version>> = vec![None; latest.len()];
        for (_, hits) in &table_hits {
            for (&i, v) in &hits.newest {
                let n = &mut newest[i as usize];
                if Some(v) > *n {
                    *n = Some(v);
                }
            }
        }
        for (i, l) in latest.iter().enumerate() {
            if let Some(table) = newest[i] {
                stale[i] = l.version.as_ref() <= Some(table);
            }
        }
    }
    // And not newer than the delete the key's tombstone remembers.
    if let Some(set) = set.as_deref_mut() {
        for (key, &i) in keys.index {
            let l = &latest[i as usize];
            if let Some(t) = set.get(key.as_ref())? {
                // A null version is older than any change: it cannot retire the tombstone.
                if l.version
                    .as_ref()
                    .map_or(true, |v| version_bytes(v) <= t.version)
                {
                    stale[i as usize] = true;
                }
            }
        }
    }

    for (entry, hits) in table_hits {
        let mut positions = Vec::new();
        for (pos, i) in hits.hits {
            if stale[i as usize] {
                continue;
            }
            if latest[i as usize].delete {
                j.rows_deleted += 1;
            } else {
                j.prior_rows_replaced += 1;
            }
            positions.push(pos);
        }
        if !positions.is_empty() {
            targets
                .entry(entry.file_path.clone())
                .or_insert_with(|| Target {
                    path: entry.file_path.clone(),
                    partition: entry.partition.clone(),
                    positions: Vec::new(),
                })
                .positions
                .append(&mut positions);
        }
    }

    for (i, l) in latest.iter().enumerate() {
        if stale[i] {
            j.changes_stale += 1;
            if !l.delete {
                superseded.push((l.slot, l.pos));
                j.stale_rows_written += 1;
            }
        }
    }
    let applied = |i: usize| !stale[i];

    if keys.remember {
        let set = set.ok_or_else(|| {
            err("internal error: an ordered change feed's merge has no tombstones")
        })?;
        for (key, &i) in keys.index {
            let l = &latest[i as usize];
            if !applied(i as usize) {
                continue;
            }
            match (&l.version, l.delete) {
                (Some(v), true) => {
                    set.insert(
                        key.to_vec(),
                        Tombstone {
                            version: version_bytes(v),
                            deleted_at_ms: keys.written_at,
                        },
                    );
                    j.t_written += 1;
                }
                (_, false) => {
                    if set.remove(key.as_ref())? {
                        j.t_retired += 1;
                    }
                }
                (None, true) => {}
            }
        }
    }

    for (i, l) in latest.iter().enumerate() {
        if !applied(i) {
            continue;
        }
        match (l.delete, l.matched.load(Ordering::Relaxed)) {
            (true, _) => j.keys_deleted += 1,
            (false, true) => j.keys_updated += 1,
            (false, false) => j.keys_inserted += 1,
        }
    }
    j.distinct_keys += latest.len() as u64;
    Ok(())
}

/// The live rows of one data file whose key this write carries.
#[derive(Default)]
struct FileHits {
    /// Each such row's position, and its key's entry in the tracker.
    hits: Vec<(u64, u32)>,
    /// With `changes.order_by`: the newest version each key's live rows in the file carry.
    newest: HashMap<u32, Version>,
}

impl FileHits {
    /// Take in what another piece of the same file found.
    fn absorb(&mut self, other: FileHits) {
        self.hits.extend(other.hits);
        for (i, v) in other.newest {
            match self.newest.get_mut(&i) {
                Some(n) if *n >= v => {}
                Some(n) => *n = v,
                None => {
                    self.newest.insert(i, v);
                }
            }
        }
    }
}

/// A data file a manifest records at this size or more is read a row group per reader (see
/// [`MergeTracker::plan_scan`]).
const SPLIT_FILE_BYTES: i64 = 16 << 20;

/// The most large files whose footers a merge's scan holds at once (see
/// [`MergeTracker::scan_batched`]): 64 footers of about 64 KiB each.
const MOST_OPEN_FOOTERS: usize = if cfg!(test) { 1 } else { 64 };

/// Where a file's rows take a key column from.
enum KeySrc {
    /// The file's own column, at this place in a projected batch.
    Col(usize),
    /// The value its metadata gives every row of a file that lacks the column.
    Given(PartVal),
}

/// What a data file's rows hold in a key column the file lacks, as Iceberg's readers fill one
/// ([`crate::columns`]): the file's identity partition value, else null. A file migrated into a
/// table (Hive's, say) often leaves out its identity partition's columns: its rows' keys are in
/// its manifest entry, not in it. (A field's initial default, the other value a reader fills in,
/// is format version 3's, and a merge writes only version 2 tables.)
struct Absent {
    /// `(spec id, field id)` to the field's place in a file's partition tuple.
    identity: HashMap<(i32, i32), usize>,
}

impl Absent {
    /// The table `meta` describes.
    fn of(meta: &serde_json::Value) -> Self {
        Absent {
            identity: identity_partitions(meta),
        }
    }

    /// The value every row of `entry` holds in key column `k`, which its file lacks: `None`
    /// for null.
    fn value(&self, entry: &ManifestEntry, k: &KeyColumn) -> Option<PartVal> {
        self.identity
            .get(&(entry.spec_id, k.field_id))
            .and_then(|&i| entry.partition.get(i))
            .filter(|v| !matches!(v, PartVal::Null))
            .cloned()
    }
}

/// `rows` copies of `v`, the value a file's metadata gives key column `k`, as an array of its
/// kind.
fn given_array(v: &PartVal, k: &KeyColumn, rows: usize, path: &str) -> Result<ArrayRef> {
    Ok(match (k.kind, v) {
        (KeyKind::Bool, PartVal::Bool(b)) => Arc::new(BooleanArray::from(vec![*b; rows])),
        (KeyKind::Long, PartVal::Int(n)) => Arc::new(Int64Array::from(vec![i64::from(*n); rows])),
        (KeyKind::Long, PartVal::Long(n)) => Arc::new(Int64Array::from(vec![*n; rows])),
        (KeyKind::Date, PartVal::Int(d)) => Arc::new(Date32Array::from(vec![*d; rows])),
        (KeyKind::Str, PartVal::Str(s)) => Arc::new(StringArray::from(vec![s.as_str(); rows])),
        (kind, v) => {
            return Err(err(format!(
                "{path}: merge key column `{}` ({kind:?}) is not in the file, and the value its \
                 metadata gives, {v:?}, is not of its type",
                k.name
            )))
        }
    })
}

/// What a merge's scan reads each candidate file against, loaded once per scan from the table
/// it scans: the equality deletes that reach the candidates, and what a key column a file lacks
/// holds. Every scan builds one, so no file is read without the table's partition values.
struct ScanTable<'m> {
    eq: Option<EqScan<'m>>,
    absent: Absent,
}

impl<'m> ScanTable<'m> {
    /// For a scan of `candidates`, of the table `prior` (whose live equality-delete files are
    /// `equality`).
    fn load<F: TableFiles>(
        files: &F,
        prior: &'m PriorTable,
        equality: &[ManifestEntry],
        candidates: &[&ManifestEntry],
    ) -> Result<Self> {
        Ok(ScanTable {
            eq: EqScan::load(files, prior, equality, candidates)?,
            absent: Absent::of(&prior.metadata),
        })
    }
}

/// An existing data file opened for its key columns ([`MergeTracker::open_keys`]).
struct KeyFile<'a, F: TableFiles> {
    pq: RangedParquet<'a, F>,
    mask: ProjectionMask,
    /// Each key column's place in a projected batch, or the value its metadata gives every row
    /// of a file that lacks it.
    cols: Vec<KeySrc>,
    /// With `versioned`, each version column's place in a projected batch.
    order_cols: Vec<usize>,
    versioned: bool,
    /// Each row group's first row's position in the file.
    starts: Vec<u64>,
    /// The equality deletes that reach the file, and where its rows take the columns they
    /// match on in a projected batch: `None` when none reaches it.
    gone: Option<(ForFile<'a>, Placed)>,
}

/// Another engine's equality deletes, as a merge's scan applies them: read as `check` and a
/// compaction read them ([`crate::equality`]), within the same bound. A row one removes is not
/// live, so it is neither matched nor deleted again, and its version judges no change.
struct EqScan<'m> {
    deletes: EqualityDeletes,
    placement: EqPlacement<'m>,
}

impl<'m> EqScan<'m> {
    /// The table's live equality-delete files (`equality`) that can reach one of the
    /// `candidates` the scan reads, read; `None` when none can.
    fn load<F: TableFiles>(
        files: &F,
        prior: &'m PriorTable,
        equality: &[ManifestEntry],
        candidates: &[&ManifestEntry],
    ) -> Result<Option<Self>> {
        if equality.is_empty() || candidates.is_empty() {
            return Ok(None);
        }
        let meta = &prior.metadata;
        let fields = crate::table_fields(meta)?;
        let names = FileNames::of(meta, &fields)?;
        let deletes = {
            let reads: Vec<(i32, &[PartVal], i64)> = candidates
                .iter()
                .map(|e| (e.spec_id, e.partition.as_slice(), data_seq(e)))
                .collect();
            EqualityDeletes::load(files, equality, &reads, &unpartitioned_specs(meta), |id| {
                names.of_id(id)
            })?
        };
        if candidates.iter().all(|e| {
            deletes
                .for_file(e.spec_id, &e.partition, data_seq(e))
                .is_empty()
        }) {
            return Ok(None);
        }
        let (keys, bytes) = deletes.held();
        // Held for the whole scan, beside the key map: a merge's peak memory is both.
        tracing::debug!(
            files = deletes.files,
            keys,
            bytes,
            "the merge holds another engine's equality deletes"
        );
        let placement = EqPlacement::new(deletes.ids(), &fields, |id| names.of_id(id), meta);
        Ok(Some(EqScan { deletes, placement }))
    }

    /// The deletes that apply to `entry`.
    fn for_file(&self, entry: &ManifestEntry) -> ForFile<'_> {
        self.deletes
            .for_file(entry.spec_id, &entry.partition, data_seq(entry))
    }
}

/// A data file's data sequence number: 0 for one with none, as Iceberg reads a format
/// version 1 file.
fn data_seq(entry: &ManifestEntry) -> i64 {
    entry.sequence_number.unwrap_or_default()
}

/// The files a merge's scan opened ahead, and its pieces of work.
type ScanPlan<'a, F> = (Vec<Option<KeyFile<'a, F>>>, Vec<Work>);

/// One piece of a merge's scan.
enum Work {
    /// Candidate `i`, read whole.
    Whole(usize),
    /// Row group `rg` of candidate `file`, opened ahead (`opened`, an index into
    /// [`MergeTracker::plan_scan`]'s opened files).
    Group {
        file: usize,
        opened: usize,
        rg: usize,
    },
}

/// What [`MergeTracker::scan_rows`] reads of a file.
enum Part<'k, 'a, F: TableFiles> {
    Whole,
    Group(&'k KeyFile<'a, F>, usize),
}

impl Work {
    fn file(&self) -> usize {
        match self {
            Work::Whole(i) | Work::Group { file: i, .. } => *i,
        }
    }

    fn part<'k, 'a, F: TableFiles>(
        &self,
        opened: &'k [Option<KeyFile<'a, F>>],
    ) -> (usize, Part<'k, 'a, F>) {
        match self {
            Work::Whole(i) => (*i, Part::Whole),
            Work::Group {
                file,
                opened: o,
                rg,
            } => match &opened[*o] {
                Some(kf) => (*file, Part::Group(kf, *rg)),
                // `plan_scan` makes no row-group work of a file it could not key.
                None => (*file, Part::Whole),
            },
        }
    }
}

/// What a merge needs to know about the write it is finishing.
pub struct MergeContext<'a> {
    /// Where this write's files are staged locally: the table directory for a local
    /// table, a temp directory an object-store sink uploads from. Delete files are written
    /// under it at their table-relative keys.
    pub staging_dir: &'a Path,
    /// The location this write's paths are anchored at (the metadata `location`).
    pub base_location: &'a str,
    /// The table as it was before this write (`None` = this write creates it).
    pub prior: Option<&'a PriorTable>,
    /// The data files this write produced, in slot order.
    pub new_files: &'a [PartitionDataFile],
    pub partition_fields: &'a [PartitionField],
    pub compression: Compression,
    /// The snapshot this write will commit, and its sequence number: a tombstone file it
    /// writes records them as the snapshot that computed it.
    pub snapshot_id: i64,
    pub sequence_number: i64,
}

/// The delete files a merge wrote, and its report.
pub struct MergeOutcome {
    pub delete_files: Vec<PartitionDataFile>,
    pub summary: MergeSummary,
    /// For a change feed's merge: the `order_by` to record in the snapshot
    /// ([`CHANGES_ORDER_KEY`]); `None` for a plain merge.
    pub changes_order: Option<Vec<String>>,
    /// The tombstone file this merge wrote under `staging_dir` (at its key), when it
    /// changed the table's tombstones.
    pub tombstones: Option<TombstoneRef>,
}

/// A data file a merge deletes rows from, as the delete file must name it.
struct Target {
    /// The data file's path exactly as its manifest records it — readers match on it.
    path: String,
    partition: Vec<PartVal>,
    positions: Vec<u64>,
}

/// The live files of a table's current snapshot.
pub(crate) struct LiveFiles {
    /// Live data-file entries.
    pub data: Vec<ManifestEntry>,
    /// Live position-delete-file entries.
    pub delete_files: Vec<ManifestEntry>,
    /// Deleted positions per data-file path (sorted, deduplicated), from the live
    /// position-delete files.
    pub deletes: HashMap<String, Vec<u64>>,
    /// Live equality-delete-file entries: only from [`live_files_with_equality_of`], which a
    /// reader that applies them calls. Every other reader refuses a table that has any.
    pub equality: Vec<ManifestEntry>,
}

/// Read a table's live data files and the positions its delete files remove. Refuses a
/// table carrying equality deletes (another engine's): only `check`, a merge's scan and a
/// compaction apply them ([`live_files_with_equality_of`]), so any other reader could not tell
/// which rows are live.
///
/// Every returned entry has its snapshot id and sequence numbers filled in: an entry
/// that left them null inherits its manifest's, as the spec says. A snapshot that
/// carries the entry into a manifest of its own must then write them out explicitly.
pub(crate) fn live_files<F: TableFiles>(files: &F, prior: &PriorTable) -> Result<LiveFiles> {
    live_files_of(files, &prior.manifests)
}

/// [`live_files`], of the files `manifests` list: a reader that knows which of a snapshot's
/// manifests can hold what it wants reads only those.
pub(crate) fn live_files_of<F: TableFiles>(
    files: &F,
    manifests_listed: &[ManifestFileEntry],
) -> Result<LiveFiles> {
    collect_live(files, manifests_listed, false)
}

/// [`live_files_of`], keeping the equality-delete files rather than refusing them, for a
/// reader that applies them ([`crate::equality`]).
pub(crate) fn live_files_with_equality_of<F: TableFiles>(
    files: &F,
    manifests_listed: &[ManifestFileEntry],
) -> Result<LiveFiles> {
    collect_live(files, manifests_listed, true)
}

fn collect_live<F: TableFiles>(
    files: &F,
    manifests_listed: &[ManifestFileEntry],
    keep_equality: bool,
) -> Result<LiveFiles> {
    let mut data = Vec::new();
    let mut delete_files = Vec::new();
    let mut equality = Vec::new();
    let manifests = read_each(files, manifests_listed, |m| {
        read_manifest_entries(&files.read(&m.path)?)
    })?;
    for (m, entries) in manifests_listed.iter().zip(manifests) {
        for mut entry in entries {
            if !entry.is_live() {
                continue;
            }
            entry.snapshot_id.get_or_insert(m.added_snapshot_id);
            entry.sequence_number.get_or_insert(m.sequence_number);
            entry.file_sequence_number.get_or_insert(m.sequence_number);
            entry.spec_id = m.partition_spec_id;
            match entry.content {
                0 => data.push(entry),
                1 => delete_files.push(entry),
                2 if keep_equality => equality.push(entry),
                2 => {
                    return Err(err(
                        "the table has equality-delete files (written by another engine); \
                         shapeshift reads only position deletes, so it cannot tell which \
                         rows are live",
                    ))
                }
                other => {
                    return Err(err(format!(
                        "{}: a manifest entry of content {other}, which is no data file, \
                         position delete or equality delete that shapeshift knows, so it \
                         cannot tell which rows are live",
                        entry.file_path
                    )))
                }
            }
        }
    }
    let mut deletes: HashMap<String, Vec<u64>> = HashMap::new();
    let read = read_each(files, &delete_files, |d| read_position_deletes(files, d))?;
    for per_file in read {
        for (path, mut positions) in per_file {
            deletes.entry(path).or_default().append(&mut positions);
        }
    }
    for positions in deletes.values_mut() {
        positions.sort_unstable();
        positions.dedup();
    }
    Ok(LiveFiles {
        data,
        delete_files,
        deletes,
        equality,
    })
}

/// Read a position-delete file's `(file_path, pos)` rows, grouped by data file.
fn read_position_deletes<F: TableFiles>(
    files: &F,
    entry: &ManifestEntry,
) -> Result<HashMap<String, Vec<u64>>> {
    let path = entry.file_path.as_str();
    let mut out: HashMap<String, Vec<u64>> = HashMap::new();
    let pq = RangedParquet::open(files, path, u64::try_from(entry.file_size).ok())?;
    let all = ProjectionMask::all();
    let mut batches = Vec::new();
    for rg in 0..pq.num_row_groups() {
        batches.extend(pq.row_group(rg, &all)?);
    }
    for batch in batches {
        let batch = batch.map_err(|e| batch_err(path, e))?;
        let col = |id: i32, name: &str| -> Result<&ArrayRef> {
            let schema = batch.schema_ref();
            let i = schema
                .fields()
                .iter()
                .position(|f| {
                    f.metadata().get("PARQUET:field_id").map(String::as_str)
                        == Some(id.to_string().as_str())
                })
                .or_else(|| schema.fields().iter().position(|f| f.name() == name))
                .ok_or_else(|| err(format!("{path}: not a position-delete file")))?;
            Ok(batch.column(i))
        };
        let paths = col(DELETE_FILE_PATH_ID, "file_path")?
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| err("position-delete file_path is not a string column"))?;
        let positions = col(DELETE_POS_ID, "pos")?
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| err("position-delete pos is not a long column"))?;
        for i in 0..batch.num_rows() {
            out.entry(paths.value(i).to_string())
                .or_default()
                .push(positions.value(i) as u64);
        }
    }
    Ok(out)
}

/// The Arrow schema of a position-delete file, carrying Iceberg's reserved field-ids.
fn delete_schema() -> SchemaRef {
    let field = |name: &str, dt: DataType, id: i32| {
        Field::new(name, dt, false).with_metadata(
            [("PARQUET:field_id".to_string(), id.to_string())]
                .into_iter()
                .collect(),
        )
    };
    Arc::new(Schema::new(vec![
        field("file_path", DataType::Utf8, DELETE_FILE_PATH_ID),
        field("pos", DataType::Int64, DELETE_POS_ID),
    ]))
}

/// Write one position-delete file per partition. The spec requires the rows sorted by
/// `file_path`, then `pos`; a delete applies only to data files in its own partition.
fn write_delete_files(cx: &MergeContext, targets: Vec<Target>) -> Result<Vec<PartitionDataFile>> {
    let mut created = Vec::new();
    let out = write_delete_files_into(cx, targets, &mut created);
    if out.is_err() {
        for p in &created {
            let _ = std::fs::remove_file(p);
        }
    }
    out
}

/// [`write_delete_files`], recording each file it creates in `created`.
fn write_delete_files_into(
    cx: &MergeContext,
    targets: Vec<Target>,
    created: &mut Vec<std::path::PathBuf>,
) -> Result<Vec<PartitionDataFile>> {
    let mut groups: HashMap<Vec<PartVal>, Vec<Target>> = HashMap::new();
    for t in targets {
        groups.entry(t.partition.clone()).or_default().push(t);
    }
    let mut groups: Vec<(Vec<PartVal>, Vec<Target>)> = groups.into_iter().collect();
    for (_, ts) in &mut groups {
        ts.sort_by(|a, b| a.path.cmp(&b.path));
        for t in ts.iter_mut() {
            t.positions.sort_unstable();
            t.positions.dedup();
        }
    }
    // A stable file order, so a rerun of the same merge lists its delete files the same way.
    groups.sort_by(|a, b| a.1[0].path.cmp(&b.1[0].path));

    let schema = delete_schema();
    let mut out = Vec::with_capacity(groups.len());
    for (partition, ts) in groups {
        let key = format!(
            "{}/delete-{}.parquet",
            partition_dir(cx.partition_fields, &partition),
            Uuid::new_v4()
        );
        let path = cx.staging_dir.join(&key);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(err)?;
        }
        let props = WriterProperties::builder()
            .set_compression(pq_compression(cx.compression)?)
            .build();
        created.push(path.clone());
        let file = File::create(&path).map_err(err)?;
        let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(props)).map_err(err)?;
        let mut stats = StatsCollector::new(&[DELETE_FILE_PATH_ID, DELETE_POS_ID]);
        let mut rows = 0u64;
        let mut paths: Vec<&str> = Vec::with_capacity(DELETE_BATCH_ROWS);
        let mut positions: Vec<i64> = Vec::with_capacity(DELETE_BATCH_ROWS);
        let mut flush = |paths: &mut Vec<&str>, positions: &mut Vec<i64>| -> Result<()> {
            if paths.is_empty() {
                return Ok(());
            }
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(StringArray::from(std::mem::take(paths))) as ArrayRef,
                    Arc::new(Int64Array::from(std::mem::take(positions))) as ArrayRef,
                ],
            )?;
            writer.write(&batch).map_err(err)?;
            stats.update(&batch);
            rows += batch.num_rows() as u64;
            Ok(())
        };
        for t in &ts {
            for &p in &t.positions {
                paths.push(&t.path);
                positions.push(p as i64);
                if paths.len() == DELETE_BATCH_ROWS {
                    flush(&mut paths, &mut positions)?;
                }
            }
        }
        flush(&mut paths, &mut positions)?;
        writer.close().map_err(err)?;
        let size = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0) as i64;
        out.push(PartitionDataFile {
            data_key: key,
            partition,
            rows,
            size,
            stats: stats.finish(),
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ice(id: i32, name: &str, ty: &str) -> IceField {
        IceField {
            id,
            name: name.into(),
            iceberg_type: ty.into(),
            required: false,
        }
    }

    #[test]
    fn the_key_map_counts_a_version_that_grows_and_not_one_kept_out() {
        let (mut index, mut latest, mut superseded) = (HashMap::new(), Vec::new(), Vec::new());
        let v = |s: &str| Some(vec![VersionPart::Bytes(s.as_bytes().into())].into_boxed_slice());
        let new = fold(
            &mut index,
            &mut latest,
            &mut superseded,
            b"k",
            (0, 0),
            false,
            v("a"),
        )
        .unwrap();
        assert_eq!(new as usize, spill::key_cost(b"k", 16 + 1));
        // A newer, longer version: the map holds its extra bytes.
        let long = "b".repeat(256 << 10);
        let grew = fold(
            &mut index,
            &mut latest,
            &mut superseded,
            b"k",
            (0, 1),
            false,
            v(&long),
        )
        .unwrap();
        assert_eq!(grew as usize, (256 << 10) - 1);
        // An older change is kept out, and costs nothing.
        let kept = fold(
            &mut index,
            &mut latest,
            &mut superseded,
            b"k",
            (0, 2),
            false,
            v("a"),
        )
        .unwrap();
        assert_eq!(kept, 0);
        assert_eq!(superseded, [(0, 0), (0, 2)]);
    }

    #[test]
    fn key_columns_resolve_or_explain() {
        let fields = vec![
            ice(1, "id", "long"),
            ice(2, "amt", "double"),
            ice(3, "region", "string"),
        ];
        let keys = resolve_key_columns(&fields, &["region".into(), "id".into()]).unwrap();
        assert_eq!(keys[0].field_id, 3);
        assert_eq!(keys[0].index, 2);
        assert_eq!(keys[1].field_id, 1);

        let e = |on: &[&str]| {
            let on: Vec<String> = on.iter().map(|s| s.to_string()).collect();
            resolve_key_columns(&fields, &on).unwrap_err().to_string()
        };
        assert!(e(&["amt"]).contains("floating-point"));
        assert!(e(&["nope"]).contains("not in the schema"));
        assert!(e(&["id", "id"]).contains("twice"));
        assert!(e(&[]).contains("no key column"));
    }

    #[test]
    fn composite_keys_encode_unambiguously() {
        // ("ab", "c") and ("a", "bc") concatenate to the same bytes; the length prefix
        // keeps them apart.
        let a = StringArray::from(vec!["ab", "a"]);
        let b = StringArray::from(vec!["c", "bc"]);
        let arrs = vec![KeyArr::Str(&a), KeyArr::Str(&b)];
        let (mut k0, mut k1) = (Vec::new(), Vec::new());
        assert!(encode_row(&arrs, 0, &mut k0));
        assert!(encode_row(&arrs, 1, &mut k1));
        assert_ne!(k0, k1);
    }

    #[test]
    fn ranges_prune_only_what_cannot_match() {
        let mut r = KeyRange::Empty;
        let v = Int64Array::from(vec![10, 20]);
        let a = KeyArr::I64(&v, v.values());
        r.fold(&a, 0);
        r.fold(&a, 1);
        let b = |n: i64| n.to_le_bytes().to_vec();
        assert!(r.may_overlap(&b(0), &b(10)), "touches the low end");
        assert!(r.may_overlap(&b(15), &b(15)));
        assert!(r.may_overlap(&b(20), &b(99)), "touches the high end");
        assert!(!r.may_overlap(&b(0), &b(9)));
        assert!(!r.may_overlap(&b(21), &b(99)));
        assert!(
            r.may_overlap(&[1, 2], &b(0)),
            "malformed bounds never prune"
        );
        // A file written before its `long` key was promoted from `int` records 4-byte bounds.
        let w = |n: i32| n.to_le_bytes().to_vec();
        assert!(r.may_overlap(&w(15), &w(15)));
        assert!(!r.may_overlap(&w(-5), &w(9)));
        assert!(!r.may_overlap(&w(21), &w(i32::MAX)));
        // And its `int` column keys rows as the `long`s they widen to.
        let i = Int32Array::from(vec![-3, 7]);
        let wide = KeyArr::new(&i, KeyKind::Long).unwrap();
        let mut p = KeyRange::Empty;
        p.fold(&wide, 0);
        p.fold(&wide, 1);
        assert!(p.may_overlap(&b(-3), &b(-3)));
        assert!(!p.may_overlap(&b(8), &b(99)));
        let l = Int64Array::from(vec![-3, 7]);
        for row in 0..2 {
            let (mut narrow, mut long) = (Vec::new(), Vec::new());
            assert!(encode_row(
                &[KeyArr::new(&i, KeyKind::Long).unwrap()],
                row,
                &mut narrow
            ));
            assert!(encode_row(&[KeyArr::I64(&l, l.values())], row, &mut long));
            assert_eq!(narrow, long);
        }

        let mut s = KeyRange::Empty;
        let v = StringArray::from(vec!["m", "p"]);
        s.fold(&KeyArr::Str(&v), 0);
        s.fold(&KeyArr::Str(&v), 1);
        assert!(s.may_overlap(b"a", b"n"));
        assert!(!s.may_overlap(b"a", b"l"));
        assert!(!s.may_overlap(b"q", b"z"));
    }

    #[test]
    fn a_version_a_file_holds_as_an_int_compares_as_the_long_it_is() {
        // An `order_by` column promoted from `int` to `long`: a file written before holds `int`s.
        let i = Int32Array::from(vec![-3, i32::MAX]);
        let l = Int64Array::from(vec![-3, i64::from(i32::MAX), i64::from(i32::MAX) + 1]);
        let narrow = [KeyArr::new(&i, KeyKind::Long).unwrap()];
        let long = [KeyArr::new(&l, KeyKind::Long).unwrap()];
        for row in 0..2 {
            let (n, w) = (version_of(&narrow, row), version_of(&long, row));
            assert_eq!(n, w);
            assert_eq!(
                version_bytes(n.as_ref().unwrap()),
                version_bytes(w.as_ref().unwrap())
            );
        }
        assert!(version_of(&narrow, 0) < version_of(&narrow, 1));
        // A version past what an `int` holds, written since, is newer than any the file holds.
        assert!(version_of(&long, 2) > version_of(&narrow, 1));
        assert!(
            version_bytes(&version_of(&long, 2).unwrap())
                > version_bytes(&version_of(&narrow, 1).unwrap())
        );
    }

    /// A local table read `readers` files at a time, whatever the machine, counting
    /// size lookups.
    struct Readers<'a>(
        &'a crate::LocalTableFiles,
        usize,
        std::sync::atomic::AtomicU64,
    );

    impl TableFiles for Readers<'_> {
        fn read(&self, path: &str) -> Result<Vec<u8>> {
            self.0.read(path)
        }
        fn size(&self, path: &str) -> Result<u64> {
            self.2.fetch_add(1, Ordering::Relaxed);
            self.0.size(path)
        }
        fn read_ranges(
            &self,
            path: &str,
            ranges: &[std::ops::Range<u64>],
        ) -> Result<Vec<bytes::Bytes>> {
            self.0.read_ranges(path, ranges)
        }
        fn readers(&self) -> usize {
            self.1
        }
    }

    #[test]
    fn a_merge_finds_the_same_rows_however_many_files_it_reads_at_once() {
        use shapeshift_core::Sink;
        let dir = std::env::temp_dir().join(format!("ss-merge-readers-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("v", DataType::Int64, true),
        ]));
        let batch = |ids: Vec<i64>, v: i64| {
            let vs = vec![v; ids.len()];
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(Int64Array::from(vs)),
                ],
            )
            .unwrap()
        };
        // Eight merges of overlapping keys: eight data files, seven delete files.
        for round in 0..8i64 {
            let ids: Vec<i64> = (0..400).map(|i| (i * 7 + round * 131) % 1500).collect();
            let mut sink = crate::IcebergSink::create_merge(
                &dir,
                schema.clone(),
                Compression::Snappy,
                &[],
                &["id".to_string()],
            )
            .unwrap();
            sink.write_batch(&batch(ids, round)).unwrap();
            sink.finish().unwrap();
        }

        let prior = crate::load_current_local(&dir).unwrap();
        let location = prior.metadata["location"].as_str().unwrap().to_string();
        let local = crate::LocalTableFiles::new(&dir, crate::Anchors::of(&prior.metadata));
        let fields = crate::table_fields(&prior.metadata).unwrap();
        let delta = batch((0..1500).step_by(3).collect(), 99);
        let run = |readers: usize| {
            let keys = resolve_key_columns(&fields, &["id".into()]).unwrap();
            let mut tracker = MergeTracker::new(keys, spill::DEFAULT_MEMORY);
            let placed: Vec<Placement> = (0..delta.num_rows() as u64).map(|i| (0, i)).collect();
            tracker.observe(&delta, None, &placed).unwrap();
            let staging = dir.join(format!("staging-{readers}"));
            let cx = MergeContext {
                staging_dir: &staging,
                base_location: &location,
                prior: Some(&prior),
                new_files: &[],
                partition_fields: &[],
                compression: Compression::Snappy,
                snapshot_id: 1,
                sequence_number: 1,
            };
            let files = Readers(&local, readers, Default::default());
            let out = tracker.finish(&cx, &files).unwrap();
            // Every file opened at the size its manifest records: no lookups.
            assert_eq!(files.2.load(Ordering::Relaxed), 0);
            let mut rows: Vec<(String, i64)> = Vec::new();
            for f in &out.delete_files {
                let file = File::open(staging.join(&f.data_key)).unwrap();
                for b in
                    parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
                        .unwrap()
                        .build()
                        .unwrap()
                {
                    let b = b.unwrap();
                    let paths = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
                    let pos = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                    rows.extend(
                        (0..b.num_rows()).map(|i| (paths.value(i).to_string(), pos.value(i))),
                    );
                }
            }
            (out.summary, rows)
        };
        let one = run(1);
        assert_eq!(one.0.data_files_scanned, 8);
        assert!(one.0.keys_updated > 0 && one.0.prior_rows_replaced == one.0.keys_updated);
        assert_eq!(one.1.len() as u64, one.0.prior_rows_replaced);
        for readers in [2, 3, 8, 64] {
            assert_eq!(run(readers), one, "{readers} readers");
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_spilled_key_map_merges_exactly_as_one_held_in_memory() {
        use shapeshift_core::Sink;
        let dir = std::env::temp_dir().join(format!("ss-merge-spill-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("v", DataType::Int64, true),
        ]));
        let batch = |ids: Vec<Option<i64>>, vs: Vec<i64>| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(Int64Array::from(vs)),
                ],
            )
            .unwrap()
        };
        // A table of eight merges over 1500 keys, each row's `v` the round that wrote it.
        for round in 0..8i64 {
            let ids: Vec<Option<i64>> = (0..400)
                .map(|i| Some((i * 7 + round * 131) % 1500))
                .collect();
            let mut sink = crate::IcebergSink::create_merge(
                &dir,
                schema.clone(),
                Compression::Snappy,
                &[],
                &["id".to_string()],
            )
            .unwrap();
            sink.write_batch(&batch(ids, vec![round; 400])).unwrap();
            sink.finish().unwrap();
        }
        let mut prior = crate::load_current_local(&dir).unwrap();
        let location = prior.metadata["location"].as_str().unwrap().to_string();
        let local = crate::LocalTableFiles::new(&dir, crate::Anchors::of(&prior.metadata));
        let fields = crate::table_fields(&prior.metadata).unwrap();

        // And it remembers deletes already, of every other key from 1500 to 2000: some the
        // feed below re-creates, deletes again or is stale against, the rest it never names;
        // a seventh of them past the retention.
        let now = crate::snapshot_timestamp_ms();
        let mut held = crate::tombstones::TombstoneSet {
            key_columns: vec!["id".into()],
            order_by: vec!["v".into()],
            ..Default::default()
        };
        for id in (1500..2000i64).step_by(2) {
            let ids = Int64Array::from(vec![id]);
            let mut key = Vec::new();
            assert!(encode_row(&[KeyArr::I64(&ids, ids.values())], 0, &mut key));
            let deleted_at_ms = if id % 7 == 0 { 1 } else { now };
            let version = encode_version(&[VersionValue::Int(id % 13)]);
            held.by_key.insert(
                key,
                Tombstone {
                    version,
                    deleted_at_ms,
                },
            );
        }
        let file = held.to_puffin(0, 0).unwrap();
        let key = "metadata/tombstones-held.puffin";
        std::fs::write(dir.join(key), &file.bytes).unwrap();
        let current = prior.metadata["current-snapshot-id"].clone();
        let snapshot = prior.metadata["snapshots"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|s| s["snapshot-id"] == current)
            .unwrap();
        for (k, v) in [
            (crate::metadata::TOMBSTONES_KEY, key.to_string()),
            (
                crate::metadata::TOMBSTONES_COUNT_KEY,
                file.count.to_string(),
            ),
            (
                crate::metadata::TOMBSTONES_BYTES_KEY,
                file.bytes.len().to_string(),
            ),
            (
                crate::metadata::TOMBSTONES_FOOTER_KEY,
                file.footer_size.to_string(),
            ),
            (crate::metadata::TOMBSTONES_SNAPSHOT_KEY, "0".into()),
            (crate::metadata::TOMBSTONES_SEQUENCE_KEY, "0".into()),
        ] {
            snapshot["summary"][k] = serde_json::Value::String(v);
        }

        // A change feed ordered by `v`: 3000 changes over 1700 keys (200 new to the table),
        // each key changed about twice, a fifth of them deletes, versions from 0 to 12 (so
        // some older than the table's row, and stale), and a few null keys.
        let n = 3000i64;
        let ids: Vec<Option<i64>> = (0..n)
            .map(|i| (i % 97 != 0).then_some((i * 11) % 1700))
            .collect();
        let vs: Vec<i64> = (0..n).map(|i| (i * 7) % 13).collect();
        let flags: UInt8Array = (0..n)
            .map(|i| Some(if i % 5 == 0 { CHANGE_DELETE } else { 0 }))
            .collect();
        let delta = batch(ids, vs);
        let written: u64 = (0..n).filter(|i| i % 5 != 0).count() as u64;
        let new_files = vec![PartitionDataFile {
            data_key: "data/this-write.parquet".into(),
            partition: Vec::new(),
            rows: written,
            size: 1,
            stats: Default::default(),
        }];

        let run = |budget: usize| {
            let keys = resolve_key_columns(&fields, &["id".into()]).unwrap();
            let mut writer = MergeWriter {
                tracker: MergeTracker::new(keys, budget),
                placed: Vec::new(),
            };
            writer
                .order_by(&fields, &["v".into()], DEFAULT_TOMBSTONE_RETENTION_MS)
                .unwrap();
            let mut tracker = writer.tracker;
            tracker.changes = true;
            let placed: Vec<Placement> = (0..written).map(|i| (0, i)).collect();
            // In two batches, so a spill can start between them.
            let half = (n / 2) as usize;
            let split = (0..half).filter(|i| i % 5 != 0).count();
            tracker
                .observe(
                    &delta.slice(0, half),
                    Some(&flags.slice(0, half)),
                    &placed[..split],
                )
                .unwrap();
            tracker
                .observe(
                    &delta.slice(half, n as usize - half),
                    Some(&flags.slice(half, n as usize - half)),
                    &placed[split..],
                )
                .unwrap();
            let staging = dir.join(format!("staging-{budget}"));
            let cx = MergeContext {
                staging_dir: &staging,
                base_location: &location,
                prior: Some(&prior),
                new_files: &new_files,
                partition_fields: &[],
                compression: Compression::Snappy,
                snapshot_id: 1,
                sequence_number: 1,
            };
            let out = tracker.finish(&cx, &local).unwrap();
            let mut rows: Vec<(String, i64)> = Vec::new();
            for f in &out.delete_files {
                let file = File::open(staging.join(&f.data_key)).unwrap();
                for b in
                    parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
                        .unwrap()
                        .build()
                        .unwrap()
                {
                    let b = b.unwrap();
                    let paths = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
                    let pos = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                    rows.extend(
                        (0..b.num_rows()).map(|i| (paths.value(i).to_string(), pos.value(i))),
                    );
                }
            }
            // The tombstones it leaves: each key and the version that deleted it.
            let t = out.tombstones.as_ref().unwrap();
            let path = staging.join(&t.key);
            let set = crate::tombstones::TombstoneSet::from_puffin(
                &path.to_string_lossy(),
                &std::fs::read(&path).unwrap(),
            )
            .unwrap();
            let mut tombstones: Vec<(Vec<u8>, Vec<u8>)> = set
                .by_key
                .into_iter()
                .map(|(k, t)| (k, t.version))
                .collect();
            tombstones.sort();
            let mut summary = out.summary;
            let spilled = std::mem::take(&mut summary.key_map_spilled_bytes);
            (summary, rows, tombstones, spilled)
        };
        let memory = run(spill::DEFAULT_MEMORY);
        assert_eq!(memory.3, 0, "held in memory");
        let s = &memory.0;
        assert!(
            s.keys_updated > 0 && s.keys_inserted > 0 && s.keys_deleted > 0,
            "{s:?}"
        );
        assert!(s.changes_stale > 0 && s.duplicates_in_input > 0 && s.null_key_rows > 0);
        assert!(!memory.2.is_empty(), "deletes leave tombstones");
        // Judged against the table's: some re-created, some let go past the retention, and
        // those the feed never named kept.
        assert!(
            s.tombstones_retired > 0 && s.tombstones_trimmed > 0,
            "{s:?}"
        );
        let untouched = memory
            .2
            .iter()
            .filter(|(k, _)| k.len() == 8 && i64::from_le_bytes(k[..].try_into().unwrap()) >= 1700)
            .count();
        assert_eq!(
            untouched,
            (1700..2000).step_by(2).filter(|id| id % 7 != 0).count()
        );
        // Spilled from the first key, and part-way through the first batch.
        for budget in [0, 40_000] {
            let spilled = run(budget);
            assert!(spilled.3 > 0, "budget {budget}: spilled");
            assert_eq!(spilled.0, memory.0, "budget {budget}: the report");
            assert_eq!(spilled.1, memory.1, "budget {budget}: the rows deleted");
            assert_eq!(spilled.2, memory.2, "budget {budget}: the tombstones");
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_large_file_read_a_row_group_per_reader_finds_what_one_reader_finds() {
        use shapeshift_core::Sink;
        let dir = std::env::temp_dir().join(format!("ss-merge-split-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("v", DataType::Int64, true),
        ]));
        let batch = |ids: Vec<i64>, v: i64| {
            let vs = vec![v; ids.len()];
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(Int64Array::from(vs)),
                ],
            )
            .unwrap()
        };
        // One file of twelve row groups (a batch each), then a merge that deletes some of its
        // rows, so the pieces must skip deleted positions at their own offsets.
        let merge = |batches: Vec<RecordBatch>| {
            let mut sink = crate::IcebergSink::create_merge(
                &dir,
                schema.clone(),
                Compression::Snappy,
                &[],
                &["id".to_string()],
            )
            .unwrap();
            for b in &batches {
                sink.write_batch(b).unwrap();
            }
            sink.finish().unwrap();
        };
        merge(
            (0..12i64)
                .map(|g| batch((g * 2000..(g + 1) * 2000).collect(), 0))
                .collect(),
        );
        merge(vec![batch((0..24_000).step_by(7).collect(), 1)]);

        let prior = crate::load_current_local(&dir).unwrap();
        let location = prior.metadata["location"].as_str().unwrap().to_string();
        let local = crate::LocalTableFiles::new(&dir, crate::Anchors::of(&prior.metadata));
        let fields = crate::table_fields(&prior.metadata).unwrap();
        let delta = batch((0..24_000).step_by(5).collect(), 2);
        let run = |readers: usize, split_bytes: i64, budget: usize| {
            let keys = resolve_key_columns(&fields, &["id".into()]).unwrap();
            let mut tracker = MergeTracker::new(keys, budget);
            tracker.split_bytes = split_bytes;
            let placed: Vec<Placement> = (0..delta.num_rows() as u64).map(|i| (0, i)).collect();
            tracker.observe(&delta, None, &placed).unwrap();
            let files = Readers(&local, readers, Default::default());
            // What the scan really splits by: the readers it gets (`SHAPESHIFT_READERS` can
            // hold it to one), not the ones asked for.
            if split_bytes == 0 && readers_for(&files) > 1 {
                let live = live_files(&files, &prior).unwrap();
                let candidates: Vec<&ManifestEntry> = live.data.iter().collect();
                let table = ScanTable::load(&files, &prior, &[], &candidates).unwrap();
                let (_, work) = tracker.plan_scan(&files, &candidates, &table).unwrap();
                assert!(work.len() >= 12, "split into {} pieces", work.len());
            }
            let staging = dir.join(format!("staging-{readers}-{split_bytes}-{budget}"));
            let cx = MergeContext {
                staging_dir: &staging,
                base_location: &location,
                prior: Some(&prior),
                new_files: &[],
                partition_fields: &[],
                compression: Compression::Snappy,
                snapshot_id: 1,
                sequence_number: 1,
            };
            let out = tracker.finish(&cx, &files).unwrap();
            let mut rows: Vec<(String, i64)> = Vec::new();
            for f in &out.delete_files {
                let file = File::open(staging.join(&f.data_key)).unwrap();
                for b in
                    parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
                        .unwrap()
                        .build()
                        .unwrap()
                {
                    let b = b.unwrap();
                    let paths = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
                    let pos = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                    rows.extend(
                        (0..b.num_rows()).map(|i| (paths.value(i).to_string(), pos.value(i))),
                    );
                }
            }
            let mut summary = out.summary;
            summary.key_map_spilled_bytes = 0;
            (summary, rows)
        };
        let one = run(1, SPLIT_FILE_BYTES, spill::DEFAULT_MEMORY);
        assert!(one.0.prior_rows_replaced > 0);
        assert_eq!(one.1.len() as u64, one.0.prior_rows_replaced);
        for (readers, budget) in [
            (4, spill::DEFAULT_MEMORY),
            (3, 0),
            (8, spill::DEFAULT_MEMORY),
        ] {
            assert_eq!(
                run(readers, 0, budget),
                one,
                "{readers} readers, budget {budget}"
            );
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn equality_deletes_are_applied_alike_read_whole_in_pieces_or_spilled() {
        // `promoted` (written by Iceberg's Java code): `n` was an `int`, then a `long`; the
        // equality deletes left 3 and 2 (rewritten) of the first file, 5e9 and 6 of the second,
        // and the third file's 2. A merge of 1 to 7 replaces 2, 3 and 6 only.
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/equality/promoted");
        let prior = crate::load_current_local(&dir).unwrap();
        let location = prior.metadata["location"].as_str().unwrap().to_string();
        let local = crate::LocalTableFiles::new(&dir, crate::Anchors::of(&prior.metadata));
        let fields = crate::table_fields(&prior.metadata).unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("n", DataType::Int64, false),
            Field::new("v", DataType::Utf8, true),
        ]));
        let delta = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from((1..=7).collect::<Vec<i64>>())),
                Arc::new(StringArray::from(vec!["m"; 7])),
            ],
        )
        .unwrap();
        let scratch = std::env::temp_dir().join(format!("ss-merge-eq-{}", std::process::id()));
        let run = |readers: usize, split_bytes: i64, budget: usize| {
            let keys = resolve_key_columns(&fields, &["n".into()]).unwrap();
            let mut tracker = MergeTracker::new(keys, budget);
            tracker.split_bytes = split_bytes;
            let placed: Vec<Placement> = (0..7).map(|i| (0, i)).collect();
            tracker.observe(&delta, None, &placed).unwrap();
            let files = Readers(&local, readers, Default::default());
            let staging = scratch.join(format!("{readers}-{split_bytes}-{budget}"));
            let cx = MergeContext {
                staging_dir: &staging,
                base_location: &location,
                prior: Some(&prior),
                new_files: &[],
                partition_fields: &[],
                compression: Compression::Snappy,
                snapshot_id: 1,
                sequence_number: 9,
            };
            let out = tracker.finish(&cx, &files).unwrap();
            let mut rows: Vec<(String, i64)> = Vec::new();
            for f in &out.delete_files {
                let file = File::open(staging.join(&f.data_key)).unwrap();
                for b in
                    parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
                        .unwrap()
                        .build()
                        .unwrap()
                {
                    let b = b.unwrap();
                    let paths = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
                    let pos = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                    rows.extend((0..b.num_rows()).map(|i| {
                        let path = paths.value(i);
                        (
                            path[path.rfind('/').unwrap() + 1..].to_string(),
                            pos.value(i),
                        )
                    }));
                }
            }
            rows.sort();
            let mut summary = out.summary;
            summary.key_map_spilled_bytes = 0;
            (summary, rows)
        };
        let whole = run(1, SPLIT_FILE_BYTES, spill::DEFAULT_MEMORY);
        assert_eq!(
            (whole.0.keys_updated, whole.0.keys_inserted),
            (3, 4),
            "{:?}",
            whole.0
        );
        // 3 at the first file's third row, 6 at the second's third, and the third file's 2;
        // not the first file's 1 and 2, nor the second's 4. Each data file is its commit's, so
        // its data sequence number names it.
        let live = live_files_with_equality_of(&local, &prior.manifests).unwrap();
        let file = |seq: i64| {
            let path = &live
                .data
                .iter()
                .find(|e| e.sequence_number == Some(seq))
                .unwrap()
                .file_path;
            path[path.rfind('/').unwrap() + 1..].to_string()
        };
        assert_eq!(whole.1, {
            let mut want = vec![(file(1), 2), (file(2), 2), (file(3), 0)];
            want.sort();
            want
        });
        // In pieces (every file one), and with the key map spilled: the same.
        for (readers, split_bytes, budget) in [
            (4, 0, spill::DEFAULT_MEMORY),
            (1, SPLIT_FILE_BYTES, 0),
            (4, 0, 0),
        ] {
            assert_eq!(
                run(readers, split_bytes, budget),
                whole,
                "{readers} readers, split at {split_bytes}, budget {budget}"
            );
        }
        std::fs::remove_dir_all(&scratch).ok();
    }

    #[test]
    fn a_row_both_kinds_of_delete_remove_leaves_the_rest_of_its_batch_skipped() {
        // `promoted`'s first file holds 1, 2 and 3, and equality deletes remove 1 and 2. A
        // position delete of 1 as well (an earlier merge's, before the equality delete came)
        // must not stop the scan skipping 2: only 3 is live.
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/equality/promoted");
        let prior = crate::load_current_local(&dir).unwrap();
        let local = crate::LocalTableFiles::new(&dir, crate::Anchors::of(&prior.metadata));
        let fields = crate::table_fields(&prior.metadata).unwrap();
        let files = Readers(&local, 1, Default::default());
        let live = live_files_with_equality_of(&files, &prior.manifests).unwrap();
        let first = live.data.iter().min_by_key(|e| e.sequence_number).unwrap();
        let keys = resolve_key_columns(&fields, &["n".into()]).unwrap();
        let mut tracker = MergeTracker::new(keys, spill::DEFAULT_MEMORY);
        let schema = Arc::new(Schema::new(vec![
            Field::new("n", DataType::Int64, false),
            Field::new("v", DataType::Utf8, true),
        ]));
        let delta = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["m"; 3])),
            ],
        )
        .unwrap();
        let placed: Vec<Placement> = (0..3).map(|i| (0, i)).collect();
        tracker.observe(&delta, None, &placed).unwrap();
        let table = ScanTable::load(&files, &prior, &live.equality, &[first]).unwrap();
        assert!(
            table.eq.is_some(),
            "the equality deletes reach the first file"
        );
        for deleted in [&[][..], &[0], &[0, 1]] {
            let found = tracker
                .scan_file(&files, first, Part::Whole, deleted, &table)
                .unwrap();
            let positions: Vec<u64> = found.hits.iter().map(|h| h.0).collect();
            assert_eq!(positions, vec![2], "position deletes {deleted:?}");
        }
    }

    #[test]
    fn a_file_whose_partition_gives_every_key_is_read_without_a_column() {
        // `readings`' migrated file holds only `id` and `seen`. Keyed on `bucket` and `at`, both
        // its identity partition's, with no delete to place, its scan projects no column: each
        // batch counts its rows from the footer, and every row takes the partition's key.
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/equality/readings");
        let prior = crate::load_current_local(&dir).unwrap();
        let local = crate::LocalTableFiles::new(&dir, crate::Anchors::of(&prior.metadata));
        let fields = crate::table_fields(&prior.metadata).unwrap();
        let files = Readers(&local, 1, Default::default());
        let live = live_files_with_equality_of(&files, &prior.manifests).unwrap();
        let keys = resolve_key_columns(&fields, &["bucket".into(), "at".into()]).unwrap();
        let mut tracker = MergeTracker::new(keys, spill::DEFAULT_MEMORY);
        let at = 1_767_225_600_000_000i64; // 2026-01-01T00:00:00Z, the migrated file's `at`
        let ts = |v: i64| TimestampMicrosecondArray::from(vec![v]).with_timezone("UTC");
        let utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("bucket", DataType::Int32, true),
            Field::new("w", DataType::Float32, true),
            Field::new("at", utc.clone(), true),
            Field::new("seen", utc, true),
        ]));
        let delta = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["q"])),
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(arrow_array::Float32Array::from(vec![0.5])),
                Arc::new(ts(at)),
                Arc::new(ts(at)),
            ],
        )
        .unwrap();
        tracker.observe(&delta, None, &[(0, 0)]).unwrap();
        let table = ScanTable {
            eq: None,
            absent: Absent::of(&prior.metadata),
        };
        let mut read_without_a_column = 0;
        for entry in &live.data {
            let kf = tracker
                .open_keys(&files, entry, &table)
                .unwrap()
                .expect("every file has a key to give");
            let leaves = kf.pq.parquet_schema().num_columns();
            if (0..leaves).any(|l| kf.mask.leaf_included(l)) {
                continue;
            }
            read_without_a_column += 1;
            let found = tracker
                .scan_file(&files, entry, Part::Whole, &[], &table)
                .unwrap();
            assert!(entry.record_count > 0);
            assert_eq!(found.hits.len() as i64, entry.record_count, "{entry:?}");
        }
        assert_eq!(read_without_a_column, 1);
    }

    #[test]
    fn the_last_occurrence_of_a_key_wins_within_a_write() {
        let fields = vec![ice(1, "id", "long")];
        let keys = resolve_key_columns(&fields, &["id".into()]).unwrap();
        let mut t = MergeTracker::new(keys, spill::DEFAULT_MEMORY);
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from(vec![
                Some(1),
                Some(2),
                Some(1),
                None,
                Some(1),
            ]))],
        )
        .unwrap();
        let placed: Vec<Placement> = (0..5).map(|i| (0, i)).collect();
        t.observe(&batch, None, &placed).unwrap();
        assert_eq!(t.latest.len(), 2);
        assert_eq!(t.null_key_rows, 1);
        // Rows 0 and 2 (both id=1) lose to row 4.
        assert_eq!(t.superseded, vec![(0, 0), (0, 2)]);
        assert_eq!(t.latest[t.index[&1i64.to_le_bytes()[..]] as usize].pos, 4);
    }

    #[test]
    fn only_a_change_feed_orders_a_merge_and_so_makes_it_the_feeds() {
        let fields = vec![ice(1, "id", "long"), ice(2, "v", "long")];
        let writer = || MergeWriter {
            tracker: MergeTracker::new(
                resolve_key_columns(&fields, &["id".into()]).unwrap(),
                spill::DEFAULT_MEMORY,
            ),
            placed: Vec::new(),
        };
        // No order is a plain merge's: refused, and the merge is left plain.
        let mut plain = writer();
        let e = plain
            .order_by(&fields, &[], DEFAULT_TOMBSTONE_RETENTION_MS)
            .unwrap_err()
            .to_string();
        assert!(e.contains("plain merge sets none"), "{e}");
        assert!(!plain.tracker.changes);
        // An order makes it the feed's before any change arrives (a run that reads none).
        let mut feed = writer();
        feed.order_by(&fields, &["v".into()], DEFAULT_TOMBSTONE_RETENTION_MS)
            .unwrap();
        assert!(feed.tracker.changes);
    }
}
