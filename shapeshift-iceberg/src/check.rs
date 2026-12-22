//! What `shapeshift check` reads of a table another engine wrote (Spark, Flink, PyIceberg):
//! the snapshots since a given one, the data files they added that are still live, each with
//! the positions deleted out of it, and those files' rows, through the rules. It reads the
//! table and never writes it.
//!
//! Only the columns the rules read are fetched, one row group at a time, and only the
//! manifests that can list a file added since `since`: a manifest written by a snapshot no
//! later than `since` lists only files that are older.
//!
//! Rows an equality delete removes (another engine's: Flink in upsert mode writes them) are
//! skipped too: a file they may delete from is read with the columns they match on as well
//! ([`crate::equality`]).

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef};
use arrow_schema::{DataType, SchemaRef};
use parquet::arrow::ProjectionMask;
use parquet::schema::types::SchemaDescriptor;
use serde_json::Value;

use shapeshift_core::{ColumnType, QualityReport, QualityRule, Result, ShapeError, TableCheck};

use crate::anchor::Anchors;
use crate::avro::{read_manifest_entries, read_manifest_list, ManifestFileEntry};
use crate::columns::{
    has_field_ids, identity_partitions, initial_default, initial_defaults, FileNames,
};
use crate::equality::{locate, unpartitioned_specs, EqualityDeletes, ForFile, Placed, Placement};
use crate::files::{
    batch_err, read_ahead, read_each, LocalTableFiles, TableFiles, READ_AHEAD_BYTES,
};
use crate::merge::live_files_with_equality_of;
use crate::metadata::IceField;
use crate::partition::PartVal;

fn err(msg: impl Into<String>) -> ShapeError {
    ShapeError::Sink(msg.into())
}

/// What a check asks.
pub struct CheckOptions<'a> {
    /// The rules, as a spec's `quality:` writes them.
    pub rules: &'a [QualityRule],
    /// The columns a `unique` rule with none of its own reads (a spec's `output.merge_on`).
    pub merge_on: &'a [String],
    /// Read only what the snapshots after this one added; it must be an ancestor of the
    /// current snapshot. `None` reads every live row of the table.
    pub since: Option<i64>,
    /// Start from the current snapshot (`--since latest`): read nothing, and report it as the
    /// position the next check reads on from. `since` is then not used.
    pub latest: bool,
    /// The column freshness is read from: a timestamp or a date.
    pub event_time: Option<&'a str>,
    /// The check's start, in microseconds since the epoch: what `max_lateness` counts from.
    pub now_us: i64,
}

/// One snapshot a check covers, from its own summary.
#[derive(Debug, Clone, PartialEq)]
pub struct SnapshotVolume {
    pub snapshot_id: i64,
    pub timestamp_ms: i64,
    /// `append`, `overwrite`, `delete` or `replace`, as the writer recorded it.
    pub operation: Option<String>,
    pub added_records: Option<u64>,
    pub deleted_records: Option<u64>,
    pub added_data_files: Option<u64>,
    /// Whether the check read what it added. A `replace` (a compaction) rewrites rows already
    /// in the table: one that rewrote only files older than `since` is not read again, and
    /// one that rewrote any file added since is read whole (its rows are not told apart).
    pub read: bool,
}

/// What a check found.
#[derive(Debug, Clone)]
pub struct CheckOutcome {
    /// The snapshot the check read up to: the current one (`None` for a table with none).
    /// The next check passes it as `since`.
    pub snapshot_id: Option<i64>,
    pub since: Option<i64>,
    /// The table's `location`, as its metadata records it: the data files' paths are under it.
    pub location: Option<String>,
    /// When the current snapshot was committed (ms since the epoch).
    pub committed_at_ms: Option<i64>,
    /// The snapshots after `since`, oldest first (with no `since`, every one the current
    /// snapshot descends from that the metadata still has).
    pub snapshots: Vec<SnapshotVolume>,
    /// Data files read, and live rows in them (rows a position or an equality delete removes
    /// are skipped).
    pub files_read: u64,
    pub rows_read: u64,
    /// Equality-delete files read (another engine's: those newer than the oldest data file
    /// read), and the rows they removed from the files read that no position delete had.
    pub equality_delete_files: u64,
    pub rows_equality_deleted: u64,
    /// Data files a `replace` since `since` wrote, not read: it rewrote only rows older than
    /// `since`.
    pub files_rewritten: u64,
    /// Data files a `replace` since `since` wrote, read whole: it rewrote rows added since
    /// with older ones, so rows an earlier check read are read again.
    pub files_reread: u64,
    pub quality: QualityReport,
    /// Rows whose strongest broken rule is `quarantine` or `error`, and the first of them.
    pub rows_breaching: u64,
    pub first_breach: Option<String>,
    /// The event-time column, and the newest value read there (µs since the epoch).
    pub event_time: Option<String>,
    pub newest_event_us: Option<i64>,
}

/// A table to check: its current metadata and the manifests its current snapshot lists
/// (none for a table with no snapshot).
pub struct CheckTable {
    pub metadata: Value,
    pub manifests: Vec<ManifestFileEntry>,
}

/// The type a table column's values are checked as, from its Iceberg type.
fn column_type(name: &str, iceberg_type: &str) -> Result<ColumnType> {
    Ok(match iceberg_type {
        "boolean" => ColumnType::Bool,
        "int" | "long" => ColumnType::Int64,
        "float" | "double" => ColumnType::Float64,
        "string" => ColumnType::String,
        "date" => ColumnType::Date,
        "timestamp" | "timestamptz" | "timestamp_ns" | "timestamptz_ns" => ColumnType::Timestamp,
        "binary" => ColumnType::Binary,
        other => {
            let what = if other.is_empty() {
                "a nested type (a struct, a list or a map)".to_string()
            } else {
                format!("`{other}`")
            };
            return Err(ShapeError::Schema(format!(
                "column `{name}` is {what}; a check reads boolean, int, long, float, double, \
                 string, date and timestamp columns"
            )));
        }
    })
}

/// Where a column's values come from in one data file, in Iceberg's order for a field the file
/// holds no id of: its identity partition value (a null one included), then a column the name
/// mapping finds, then the field's initial default, then null. A column found by its id is the
/// file's own.
enum ColumnFrom<'a> {
    /// The file's column, at its place in the projection.
    File(usize),
    /// One value for every row.
    Value(&'a crate::partition::PartVal),
    /// Null for every row.
    Null,
}

/// A partition value as the column it is of, repeated for a batch's rows.
fn constant(
    v: &crate::partition::PartVal,
    ty: ColumnType,
    iceberg_type: &str,
    rows: usize,
) -> Option<ArrayRef> {
    use crate::partition::PartVal as P;
    use arrow_array::{
        BooleanArray, Date32Array, Float32Array, Float64Array, Int64Array, StringArray,
        TimestampMicrosecondArray, TimestampNanosecondArray,
    };
    use std::sync::Arc;
    Some(match (ty, v) {
        (ColumnType::Bool, P::Bool(b)) => Arc::new(BooleanArray::from(vec![*b; rows])),
        (ColumnType::Int64, P::Int(n)) => Arc::new(Int64Array::from(vec![i64::from(*n); rows])),
        (ColumnType::Int64, P::Long(n)) => Arc::new(Int64Array::from(vec![*n; rows])),
        (ColumnType::Float64, P::Double(d)) => Arc::new(Float64Array::from(vec![*d; rows])),
        // As a `float` column's own files read: the check widens it as it widens theirs.
        (ColumnType::Float64, P::Float(f)) => Arc::new(Float32Array::from(vec![*f; rows])),
        (ColumnType::String | ColumnType::Json, P::Str(s)) => {
            Arc::new(StringArray::from(vec![s.as_str(); rows]))
        }
        (ColumnType::Date, P::Int(d)) => Arc::new(Date32Array::from(vec![*d; rows])),
        (ColumnType::Timestamp, P::Long(t)) if iceberg_type.ends_with("_ns") => {
            Arc::new(TimestampNanosecondArray::from(vec![*t; rows]))
        }
        (ColumnType::Timestamp, P::Long(t)) => {
            Arc::new(TimestampMicrosecondArray::from(vec![*t; rows]))
        }
        _ => return None,
    })
}

/// The table's current-schema fields, read for what a check needs (a nested field's type
/// reads as empty).
fn schema_fields(meta: &Value) -> Result<Vec<IceField>> {
    crate::table_fields(meta)
}

/// Check `table`'s rows against `opts.rules`, reading through `files`.
pub fn check<F: TableFiles>(
    files: &F,
    table: &CheckTable,
    opts: &CheckOptions,
) -> Result<CheckOutcome> {
    let meta = &table.metadata;
    let fields = schema_fields(meta)?;

    // The columns the rules and the freshness read, each once, as the rules name them.
    let mut names: Vec<&str> = Vec::new();
    for r in opts.rules {
        for n in r.columns_read(opts.merge_on) {
            if !names.contains(&n) {
                names.push(n);
            }
        }
    }
    if let Some(e) = opts.event_time {
        if !names.contains(&e) {
            names.push(e);
        }
    }
    let mut wanted: Vec<(&IceField, ColumnType)> = Vec::with_capacity(names.len());
    for n in &names {
        let Some(f) = fields.iter().find(|f| f.name == *n) else {
            return Err(ShapeError::Schema(format!(
                "no column `{n}` in the table (its columns: {})",
                fields
                    .iter()
                    .map(|f| f.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            )));
        };
        wanted.push((f, column_type(n, &f.iceberg_type)?));
    }
    // What a file written before a column was added holds for it, where the column says.
    let defaults = initial_defaults(meta);
    let default_of: Vec<Option<crate::partition::PartVal>> = wanted
        .iter()
        .map(|(f, _)| match defaults.get(&f.id) {
            None => Ok(None),
            Some(v) => initial_default(v, &f.iceberg_type)
                .map(Some)
                .ok_or_else(|| {
                    ShapeError::Schema(format!(
                    "column `{}` ({}) has an initial default, {v}, that a check cannot yet give \
                     the rows of files written before it: it applies a boolean, int, long, \
                     float, double or string default",
                    f.name, f.iceberg_type
                ))
                }),
        })
        .collect::<Result<_>>()?;
    let columns: Vec<(&str, ColumnType)> =
        wanted.iter().map(|(f, t)| (f.name.as_str(), *t)).collect();
    let mut rules = TableCheck::new(
        opts.rules,
        &columns,
        opts.merge_on,
        opts.event_time,
        opts.now_us,
    )?;

    // The current snapshot's ancestry, back to `since`.
    let current = meta["current-snapshot-id"].as_i64().filter(|&id| id >= 0);
    // From the current snapshot: an empty ancestry, so nothing is read. A table with no
    // snapshot has nothing to start after, and the next check reads it from the beginning.
    let since = if opts.latest { current } else { opts.since };
    let snapshots: HashMap<i64, &Value> = meta["snapshots"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|s| Some((s["snapshot-id"].as_i64()?, s)))
        .collect();
    let mut chain: Vec<&Value> = Vec::new();
    let mut reached = since.is_none();
    let mut at = current;
    while let Some(id) = at {
        if Some(id) == since {
            reached = true;
            break;
        }
        let Some(s) = snapshots.get(&id) else { break };
        chain.push(s);
        at = s["parent-snapshot-id"].as_i64();
    }
    if let (false, Some(since)) = (reached, since) {
        return Err(ShapeError::SinceLost(if snapshots.contains_key(&since) {
            format!(
                "snapshot {since} is not one the current snapshot ({}) descends from: the \
                 table was rolled back past it, or it is on another branch",
                current.map_or("none".to_string(), |c| c.to_string())
            )
        } else {
            format!(
                "snapshot {since} is not in the table's metadata (expired, or another \
                 table's), so what was added since it cannot be told; check the whole table \
                 (no --since) or since a snapshot the table still has"
            )
        }));
    }
    chain.reverse();
    // `since`'s sequence number. An expired `since` that is still the parent of the oldest
    // snapshot kept is below that one's: every file of this lineage added at or before it has a
    // number below its child's, and every file added after it has one at or above.
    let since_seq = match since.map(|id| snapshots.get(&id)) {
        Some(Some(s)) => s["sequence-number"].as_i64(),
        Some(None) => chain
            .first()
            .and_then(|c| c["sequence-number"].as_i64())
            .map(|n| n - 1),
        None => None,
    };
    let summary =
        |s: &Value, key: &str| -> Option<u64> { s["summary"][key].as_str()?.parse().ok() };
    let mut volume: Vec<SnapshotVolume> = Vec::with_capacity(chain.len());
    for s in &chain {
        let operation = s["summary"]["operation"].as_str().map(str::to_string);
        let replace = operation.as_deref() == Some("replace");
        volume.push(SnapshotVolume {
            snapshot_id: s["snapshot-id"].as_i64().unwrap_or(-1),
            timestamp_ms: s["timestamp-ms"].as_i64().unwrap_or(0),
            read: since.is_none() || !replace || !rewrote_only_older(files, s, since_seq)?,
            operation,
            added_records: summary(s, "added-records"),
            deleted_records: summary(s, "deleted-records"),
            added_data_files: summary(s, "added-data-files"),
        });
    }
    let replaced: HashSet<i64> = volume
        .iter()
        .filter(|v| v.operation.as_deref() == Some("replace"))
        .map(|v| v.snapshot_id)
        .collect();
    let added_by: HashSet<i64> = volume.iter().map(|v| v.snapshot_id).collect();
    let read_from: HashSet<i64> = volume
        .iter()
        .filter(|v| v.read)
        .map(|v| v.snapshot_id)
        .collect();

    // The live data files to read, with their deletes. Since a snapshot, only a manifest a
    // later snapshot wrote can list a file added after it (or a delete of one).
    let manifests: Vec<ManifestFileEntry> = match since {
        None => table.manifests.clone(),
        Some(_) => table
            .manifests
            .iter()
            .filter(|m| added_by.contains(&m.added_snapshot_id))
            .cloned()
            .collect(),
    };
    let mut live = live_files_with_equality_of(files, &manifests)?;
    let mut to_read = Vec::new();
    let mut files_rewritten = 0u64;
    let mut files_reread = 0u64;
    for e in live.data {
        let by = e.snapshot_id.unwrap_or(-1);
        if since.is_none() || read_from.contains(&by) {
            if since.is_some() && replaced.contains(&by) {
                files_reread += 1;
            }
            let deleted = live.deletes.remove(&e.file_path).unwrap_or_default();
            to_read.push((e, deleted));
        } else if added_by.contains(&by) {
            files_rewritten += 1;
        }
    }

    // Each file's own columns for the ones wanted: by Iceberg field-id, or, in a file
    // written with no ids at all (one imported from Hive), by the names the table's name
    // mapping gives the id (`schema.name-mapping.default`, its old names too), or with no
    // mapping by the column's name. A file without a wanted column predates it.
    let names = FileNames::of(meta, &fields)?;
    let names_of: Vec<Vec<String>> = wanted.iter().map(|(f, _)| names.of_id(f.id)).collect();
    let ids: Vec<i32> = wanted.iter().map(|(f, _)| f.id).collect();

    // The equality deletes that can remove a row of a file read: only one of a partition a file
    // read is of (or of every partition) and written after the oldest such file. Each is
    // matched by field id, or in a file written with no ids by the names the mapping gives the
    // id, or with no mapping the current name. A file with no data sequence number is 0, as
    // Iceberg reads a format version 1 file (`collect_live` gives every file its manifest's).
    let names_by_id = |id: i32| names.of_id(id);
    let reads: Vec<(i32, &[PartVal], i64)> = to_read
        .iter()
        .map(|(e, _)| {
            (
                e.spec_id,
                e.partition.as_slice(),
                e.sequence_number.unwrap_or_default(),
            )
        })
        .collect();
    let equality = EqualityDeletes::load(
        files,
        &live.equality,
        &reads,
        &unpartitioned_specs(meta),
        names_by_id,
    )?;
    let applied: Vec<ForFile> = to_read
        .iter()
        .map(|(e, _)| {
            equality.for_file(
                e.spec_id,
                &e.partition,
                e.sequence_number.unwrap_or_default(),
            )
        })
        .collect();
    let placement = Placement::new(
        if applied.iter().all(ForFile::is_empty) {
            HashSet::new()
        } else {
            equality.ids()
        },
        &fields,
        names_by_id,
        meta,
    );
    let locate_wanted = |schema: &SchemaRef| -> Vec<Option<usize>> {
        ids.iter()
            .zip(&names_of)
            .map(|(&id, names)| locate(schema, id, names))
            .collect()
    };
    // A column a file lacks that an identity partition field is of: the file's value is its
    // partition's, recorded in its manifest (a migrated file often leaves the column out).
    let identity = identity_partitions(meta);
    // A file's columns to read: the rules', and an equality delete's where one reaches it.
    let roots = |i: usize, schema: &SchemaRef| -> Vec<usize> {
        let mut r: Vec<usize> = locate_wanted(schema).into_iter().flatten().collect();
        if !applied[i].is_empty() {
            r.extend(placement.roots(schema));
        }
        r.sort_unstable();
        r.dedup();
        r
    };
    let project = |i: usize, schema: &SchemaRef, descr: &SchemaDescriptor| {
        ProjectionMask::roots(descr, roots(i, schema))
    };
    // With no column to read (no rules, no event time) and no equality delete to apply, the
    // volume is all a check reports, and the manifests count the rows.
    if wanted.is_empty() && placement.is_empty() {
        let rows_read = to_read
            .iter()
            .map(|(e, d)| (e.record_count.max(0) as u64).saturating_sub(d.len() as u64))
            .sum();
        return Ok(outcome(
            Tally {
                location: meta["location"].as_str(),
                current,
                since,
                committed_at_ms: current
                    .and_then(|c| snapshots.get(&c))
                    .and_then(|s| s["timestamp-ms"].as_i64()),
                files_read: to_read.len() as u64,
                rows_read,
                files_rewritten,
                files_reread,
                equality_delete_files: equality.files,
                rows_equality_deleted: 0,
            },
            volume,
            &rules,
            opts,
        ));
    }
    let inputs: Vec<(&str, Option<u64>)> = to_read
        .iter()
        .map(|(e, _)| (e.file_path.as_str(), u64::try_from(e.file_size).ok()))
        .collect();
    let mut rows_equality_deleted = 0u64;
    read_ahead(files, &inputs, &project, READ_AHEAD_BYTES, |i, file| {
        let (entry, deleted) = &to_read[i];
        let path = entry.file_path.as_str();
        // A projection keeps the file's column order: each wanted column's place in it.
        let sorted = roots(i, file.schema());
        let at: Vec<Option<usize>> = locate_wanted(file.schema())
            .into_iter()
            .map(|r| r.map(|r| sorted.binary_search(&r).unwrap_or(usize::MAX)))
            .collect();
        // Iceberg's order for a field the file holds no id of: its identity partition's value,
        // then a column the name mapping finds, then the field's initial default. A column
        // found by its id is the file's own.
        let by_ids = has_field_ids(file.schema());
        // The equality deletes that apply to this file, and where its rows take their columns'
        // values from.
        let eq = &applied[i];
        let placed = if eq.is_empty() {
            Placed::default()
        } else {
            placement.place(
                eq,
                entry,
                file.schema(),
                |r| sorted.binary_search(&r).unwrap_or(usize::MAX),
                path,
            )?
        };
        let from: Vec<ColumnFrom> = wanted
            .iter()
            .zip(&at)
            .zip(&default_of)
            .map(|(((f, _), c), default)| {
                if let (true, Some(c)) = (by_ids, c) {
                    return ColumnFrom::File(*c);
                }
                // A partition value the manifest records is the value, null included.
                if let Some(v) = identity
                    .get(&(entry.spec_id, f.id))
                    .and_then(|&k| entry.partition.get(k))
                {
                    return match v {
                        crate::partition::PartVal::Null => ColumnFrom::Null,
                        v => ColumnFrom::Value(v),
                    };
                }
                match (c, default) {
                    (Some(c), _) => ColumnFrom::File(*c),
                    (None, Some(d)) => ColumnFrom::Value(d),
                    (None, None) => ColumnFrom::Null,
                }
            })
            .collect();
        let mut pos = 0u64;
        while let Some(group) = file.next_group()? {
            for batch in group {
                let batch = batch.map_err(|e| batch_err(path, e))?;
                let plain: Vec<Option<ArrayRef>> = from
                    .iter()
                    .zip(&wanted)
                    .map(|(from, (f, ty))| match from {
                        ColumnFrom::File(c) => flatten(batch.column(*c), path).map(Some),
                        ColumnFrom::Value(v) => constant(v, *ty, &f.iceberg_type, batch.num_rows())
                            .map(Some)
                            .ok_or_else(|| {
                                err(format!(
                                    "{path}: the value {v:?} its metadata gives column `{}` is \
                                     not a {}",
                                    f.name, f.iceberg_type
                                ))
                            }),
                        ColumnFrom::Null => Ok(None),
                    })
                    .collect::<Result<_>>()?;
                let arrays: Vec<Option<&dyn Array>> = plain
                    .iter()
                    .map(|a| a.as_ref().map(|a| a.as_ref()))
                    .collect();
                let n = batch.num_rows();
                let eq_rows = eq.deleted_rows(n, |id| placed.column(&batch, id), path)?;
                if eq_rows.is_empty() {
                    rules.check_batch(path, &arrays, n, pos, deleted)?;
                } else {
                    // This batch's position deletes and its equality deletes, as one list.
                    let lo = deleted.partition_point(|&p| p < pos);
                    let hi = deleted.partition_point(|&p| p < pos + n as u64);
                    let mut both: Vec<u64> = deleted[lo..hi].to_vec();
                    both.extend(eq_rows.iter().map(|&r| pos + r as u64));
                    both.sort_unstable();
                    both.dedup();
                    rows_equality_deleted += (both.len() - (hi - lo)) as u64;
                    rules.check_batch(path, &arrays, n, pos, &both)?;
                }
                pos += n as u64;
            }
        }
        if pos != entry.record_count.max(0) as u64 {
            return Err(err(format!(
                "{path}: the manifest records {} rows but the file holds {pos}",
                entry.record_count
            )));
        }
        Ok(())
    })?;

    let rows_read = rules.report().rows_checked;
    Ok(outcome(
        Tally {
            location: meta["location"].as_str(),
            current,
            since,
            committed_at_ms: current
                .and_then(|c| snapshots.get(&c))
                .and_then(|s| s["timestamp-ms"].as_i64()),
            files_read: to_read.len() as u64,
            rows_read,
            files_rewritten,
            files_reread,
            equality_delete_files: equality.files,
            rows_equality_deleted,
        },
        volume,
        &rules,
        opts,
    ))
}

/// The table a check read, and what it counted as it read.
struct Tally<'a> {
    location: Option<&'a str>,
    current: Option<i64>,
    /// The snapshot read on from: `since`, or the current one for `latest`.
    since: Option<i64>,
    committed_at_ms: Option<i64>,
    files_read: u64,
    rows_read: u64,
    files_rewritten: u64,
    files_reread: u64,
    equality_delete_files: u64,
    rows_equality_deleted: u64,
}

fn outcome(
    tally: Tally,
    volume: Vec<SnapshotVolume>,
    rules: &TableCheck,
    opts: &CheckOptions,
) -> CheckOutcome {
    CheckOutcome {
        snapshot_id: tally.current,
        since: tally.since,
        location: tally.location.map(str::to_string),
        committed_at_ms: tally.committed_at_ms,
        snapshots: volume,
        files_read: tally.files_read,
        rows_read: tally.rows_read,
        files_rewritten: tally.files_rewritten,
        files_reread: tally.files_reread,
        equality_delete_files: tally.equality_delete_files,
        rows_equality_deleted: tally.rows_equality_deleted,
        quality: rules.report(),
        rows_breaching: rules.rows_breaching(),
        first_breach: rules.first_breach().map(str::to_string),
        event_time: opts.event_time.map(str::to_string),
        newest_event_us: rules.newest_event_us(),
    }
}

/// Whether a `replace` snapshot rewrote only data files added no later than `since` (whose
/// sequence number is `since_seq`). Its own manifests record the files it removed, each with
/// the sequence number it was added at. Anything unknown (no sequence numbers, a removed file
/// without one, nothing recorded as removed) reads as no, so its files are read.
fn rewrote_only_older<F: TableFiles>(
    files: &F,
    snapshot: &Value,
    since_seq: Option<i64>,
) -> Result<bool> {
    let (Some(since_seq), Some(id), Some(list)) = (
        since_seq,
        snapshot["snapshot-id"].as_i64(),
        snapshot["manifest-list"].as_str(),
    ) else {
        return Ok(false);
    };
    let own: Vec<ManifestFileEntry> = read_manifest_list(&files.read(list)?)?
        .into_iter()
        .filter(|m| m.added_snapshot_id == id && m.content == 0)
        .collect();
    let entries = read_each(files, &own, |m| {
        read_manifest_entries(&files.read(&m.path)?)
    })?;
    let mut removed = 0u64;
    for e in entries.into_iter().flatten() {
        if e.status != 2 || e.content != 0 {
            continue;
        }
        removed += 1;
        match e.file_sequence_number.or(e.sequence_number) {
            Some(seq) if seq <= since_seq => {}
            _ => return Ok(false),
        }
    }
    Ok(removed > 0)
}

/// A dictionary-encoded column (an engine's Arrow may keep one) as its plain values.
fn flatten(a: &ArrayRef, path: &str) -> Result<ArrayRef> {
    if !matches!(a.data_type(), DataType::Dictionary(..)) {
        return Ok(a.clone());
    }
    let dict = a.as_any_dictionary_opt().ok_or_else(|| {
        err(format!(
            "{path}: a dictionary column that does not read as one"
        ))
    })?;
    arrow_select::take::take(dict.values().as_ref(), dict.keys(), None)
        .map_err(|e| err(format!("{path}: {e}")))
}

/// Where a local table's metadata is: `path` is the table's directory (Hadoop layout:
/// `metadata/version-hint.text` and `metadata/v<N>.metadata.json`), or a metadata file
/// itself, as a catalog keeps it (`metadata/00003-<uuid>.metadata.json`).
pub fn load_check_local(path: impl AsRef<Path>) -> Result<(PathBuf, CheckTable)> {
    let path = path.as_ref();
    let (dir, text) = if path.is_file() {
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if !name.ends_with(".metadata.json") {
            return Err(err(format!(
                "{}: not a table's directory or its `.metadata.json` file",
                path.display()
            )));
        }
        // `<table>/metadata/<name>.metadata.json`: the table is two levels up.
        let dir = path
            .parent()
            .and_then(Path::parent)
            .map(Path::to_path_buf)
            .unwrap_or_default();
        (
            dir,
            std::fs::read_to_string(path).map_err(|e| err(format!("{}: {e}", path.display())))?,
        )
    } else {
        let Some(version) = crate::local_version(path)? else {
            return Err(err(format!(
                "no Iceberg table at {} (no metadata/version-hint.text or \
                 metadata/v<N>.metadata.json). For a table a catalog keeps, name its current \
                 metadata file: <table>/metadata/<name>.metadata.json",
                path.display()
            )));
        };
        let file = path.join(crate::metadata_key(version));
        let text =
            std::fs::read_to_string(&file).map_err(|e| err(format!("{}: {e}", file.display())))?;
        (path.to_path_buf(), text)
    };
    let metadata: Value =
        serde_json::from_str(&text).map_err(|e| err(format!("the table's metadata: {e}")))?;
    let files = LocalTableFiles::new(&dir, Anchors::of(&metadata));
    let manifests = match current_manifest_list(&metadata)? {
        None => Vec::new(),
        Some(list) => {
            let at = files.resolve(&list)?;
            read_manifest_list(
                &std::fs::read(&at).map_err(|e| err(format!("{}: {e}", at.display())))?,
            )?
        }
    };
    Ok((
        dir,
        CheckTable {
            metadata,
            manifests,
        },
    ))
}

/// The current snapshot's manifest list, as the metadata records it; `None` for a table
/// with no snapshot yet.
pub fn current_manifest_list(metadata: &Value) -> Result<Option<String>> {
    let Some(current) = metadata["current-snapshot-id"]
        .as_i64()
        .filter(|&id| id >= 0)
    else {
        return Ok(None);
    };
    let snap = metadata["snapshots"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|s| s["snapshot-id"].as_i64() == Some(current))
        .ok_or_else(|| {
            err(format!(
                "the current snapshot {current} is not in the metadata"
            ))
        })?;
    snap["manifest-list"]
        .as_str()
        .map(|s| Some(s.to_string()))
        .ok_or_else(|| {
            err(format!(
                "snapshot {current} has no manifest list (a format v1 table's inline \
                 manifests are not read)"
            ))
        })
}

/// Check a local table (see [`load_check_local`] for what `path` may name).
pub fn check_local(path: impl AsRef<Path>, opts: &CheckOptions) -> Result<CheckOutcome> {
    let (dir, table) = load_check_local(path)?;
    let files = LocalTableFiles::new(&dir, Anchors::of(&table.metadata));
    check(&files, &table, opts)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use arrow_array::{Float64Array, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{Field, Schema};
    use shapeshift_core::{Compression, Sink};

    use crate::partition::{PartVal, PartitionDataFile};

    /// A table partitioned by `region`, holding one row as shapeshift writes it (`1, 2.5, US`),
    /// and a file imported from Hive into partition `region`: `file`'s columns, with no field
    /// ids.
    /// `edit` changes the metadata before it is committed (an importer's name mapping, a v3
    /// default), given each column's field id.
    fn imported(
        tag: &str,
        region: PartVal,
        file: RecordBatch,
        edit: impl FnOnce(&mut Value, &dyn Fn(&str) -> i32),
    ) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("ss-check-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("amount", DataType::Float64, true),
            Field::new("region", DataType::Utf8, true),
        ]));
        let mut sink = crate::IcebergSink::create(
            &dir,
            schema.clone(),
            Compression::Snappy,
            false,
            &["region".to_string()],
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(Float64Array::from(vec![2.5])),
                Arc::new(StringArray::from(vec!["US"])),
            ],
        )
        .unwrap();
        sink.write_batch(&batch).unwrap();
        sink.finish().unwrap();

        let key = "data/region=EU/imported.parquet".to_string();
        std::fs::create_dir_all(dir.join("data/region=EU")).unwrap();
        let f = std::fs::File::create(dir.join(&key)).unwrap();
        let mut w = parquet::arrow::ArrowWriter::try_new(f, file.schema(), None).unwrap();
        w.write(&file).unwrap();
        w.close().unwrap();
        let size = std::fs::metadata(dir.join(&key)).unwrap().len() as i64;

        let prior = crate::load_current_local(&dir).unwrap();
        let fields = crate::table_fields(&prior.metadata).unwrap();
        let parts = crate::table_partition_fields(&prior.metadata, &fields).unwrap();
        let id = |n: &str| fields.iter().find(|f| f.name == n).unwrap().id;
        let mut art = crate::build_metadata_artifacts(&crate::MetadataBuild {
            base_location: &crate::abspath(&dir),
            table_uuid: "unused",
            ice_fields: &fields,
            partition_fields: &parts,
            data_files: vec![PartitionDataFile {
                data_key: key,
                partition: vec![region],
                rows: file.num_rows() as u64,
                size,
                stats: Default::default(),
            }],
            delete_files: Vec::new(),
            timestamp_ms: 1,
            prior: Some(prior),
            replaces: None,
            tags: Default::default(),
            snapshot_id: None,
            overwrite: None,
        })
        .unwrap();
        let mut meta: Value = serde_json::from_slice(&art.metadata_bytes).unwrap();
        edit(&mut meta, &id);
        art.metadata_bytes = serde_json::to_vec(&meta).unwrap();
        crate::commit_local(&dir, &art).unwrap();
        dir
    }

    /// Each rule's failures, checking `dir` against `rules`.
    fn failures(dir: &Path, rules: &str) -> Result<(u64, Vec<u64>)> {
        let rules: Vec<QualityRule> = serde_yaml::from_str(rules).unwrap();
        let out = check_local(
            dir,
            &CheckOptions {
                rules: &rules,
                merge_on: &[],
                since: None,
                latest: false,
                event_time: None,
                now_us: 0,
            },
        )?;
        Ok((
            out.rows_read,
            out.quality.rules.iter().map(|r| r.failed).collect(),
        ))
    }

    const AMOUNT_AND_REGION: &str = "- { rule: range, column: amount, min: 0, policy: quarantine }\n\
                                     - { rule: accepted_values, column: region, values: [US], policy: quarantine }\n";

    /// The mapping an importer records: `amount`'s id under both its names.
    fn mapping(meta: &mut Value, id: &dyn Fn(&str) -> i32) {
        meta["properties"]["schema.name-mapping.default"] = Value::from(
            serde_json::json!([
                {"field-id": id("id"), "names": ["id"]},
                {"field-id": id("amount"), "names": ["amount", "old_amount"]},
                {"field-id": id("region"), "names": ["region"]},
            ])
            .to_string(),
        );
    }

    #[test]
    fn a_file_with_no_ids_reads_by_the_name_mapping_and_its_partition_values() {
        // `amount` under its old name, no `region` column (its value is in the partition path,
        // and so in the manifest).
        let file = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, true),
                Field::new("old_amount", DataType::Float64, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![2, 3])),
                Arc::new(Float64Array::from(vec![-5.0, 7.0])),
            ],
        )
        .unwrap();
        let dir = imported("imported", PartVal::Str("EU".into()), file, mapping);
        // `old_amount` -5.0 breaks the range; both imported rows are in `EU`.
        assert_eq!(failures(&dir, AMOUNT_AND_REGION).unwrap(), (3, vec![1, 2]));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_file_with_no_ids_takes_its_identity_partition_over_its_own_column() {
        // The file holds `region = US`, and its partition says `EU`: with no ids, the
        // partition's value comes first.
        let file = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, true),
                Field::new("region", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![2, 3])),
                Arc::new(StringArray::from(vec!["US", "US"])),
            ],
        )
        .unwrap();
        let dir = imported("precedence", PartVal::Str("EU".into()), file, mapping);
        assert_eq!(failures(&dir, AMOUNT_AND_REGION).unwrap(), (3, vec![0, 2]));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_column_a_file_predates_takes_its_initial_default() {
        // No `amount` in the file, under any name: a v3 table's `initial-default` is what its
        // rows hold, and -1 breaks the range.
        let file = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)])),
            vec![Arc::new(Int64Array::from(vec![2, 3]))],
        )
        .unwrap();
        let with_default = |value: Value| {
            move |meta: &mut Value, id: &dyn Fn(&str) -> i32| {
                mapping(meta, id);
                let amount = id("amount");
                for schema in meta["schemas"].as_array_mut().unwrap() {
                    for f in schema["fields"].as_array_mut().unwrap() {
                        if f["id"] == amount {
                            f["initial-default"] = value.clone();
                        }
                    }
                }
            }
        };
        let eu = || PartVal::Str("EU".into());
        let dir = imported(
            "default",
            eu(),
            file.clone(),
            with_default(Value::from(-1.0)),
        );
        assert_eq!(failures(&dir, AMOUNT_AND_REGION).unwrap(), (3, vec![2, 2]));
        let _ = std::fs::remove_dir_all(&dir);
        // A default a check cannot apply refuses the check, rather than reading the rows as
        // having none.
        let dir = imported("default-bad", eu(), file, with_default(Value::from("lots")));
        let e = failures(&dir, AMOUNT_AND_REGION).unwrap_err().to_string();
        assert!(e.contains("initial default"), "{e}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_null_identity_partition_value_is_the_columns_value_over_its_file_and_its_default() {
        const REGION_SET: &str = "- { rule: not_null, column: region, policy: quarantine }\n";
        // The file holds `region = US`, and its partition records null: null comes first.
        let file = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, true),
                Field::new("region", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![2, 3])),
                Arc::new(StringArray::from(vec!["US", "US"])),
            ],
        )
        .unwrap();
        let dir = imported("null-part", PartVal::Null, file, mapping);
        assert_eq!(failures(&dir, REGION_SET).unwrap(), (3, vec![2]));
        let _ = std::fs::remove_dir_all(&dir);
        // No `region` in the file, a default for it, and a null partition value: null still.
        let file = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)])),
            vec![Arc::new(Int64Array::from(vec![2, 3]))],
        )
        .unwrap();
        let dir = imported("null-part-default", PartVal::Null, file, |meta, id| {
            mapping(meta, id);
            let region = id("region");
            for schema in meta["schemas"].as_array_mut().unwrap() {
                for f in schema["fields"].as_array_mut().unwrap() {
                    if f["id"] == region {
                        f["initial-default"] = Value::from("XX");
                    }
                }
            }
        });
        assert_eq!(failures(&dir, REGION_SET).unwrap(), (3, vec![2]));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_float_partition_value_fills_a_missing_column_as_its_own_files_read() {
        // A `float` column a file lacks, restored from its identity partition `0.1`: read as
        // the column's own files are (`0.1`, not `0.10000000149…`), it is within `max: 0.1`.
        let col = constant(&PartVal::Float(0.1), ColumnType::Float64, "float", 2).unwrap();
        let rules: Vec<QualityRule> = serde_yaml::from_str(
            "- { rule: not_null, column: x }\n- { rule: range, column: x, min: 0, max: 0.1 }\n",
        )
        .unwrap();
        let mut c = TableCheck::new(&rules, &[("x", ColumnType::Float64)], &[], None, 0).unwrap();
        c.check_batch("migrated.parquet", &[Some(col.as_ref())], 2, 0, &[])
            .unwrap();
        let failed: Vec<u64> = c.report().rules.iter().map(|r| r.failed).collect();
        assert_eq!(failed, [0, 0], "{:?}", c.report().rules);
    }
}
