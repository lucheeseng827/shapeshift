//! Iceberg v2 table metadata (`metadata.json`) and the schema/partition-spec JSON
//! that also rides inside the manifest. Each write adds one snapshot: an `append`, or an
//! `overwrite` when a merge removed rows with position deletes.

use serde_json::{json, Value};

use shapeshift_core::{Result, ShapeError};

use crate::partition::PartitionField;

/// One column in the Iceberg table schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IceField {
    pub id: i32,
    pub name: String,
    pub iceberg_type: String,
    pub required: bool,
}

/// Join a table's base location with a table-relative key into the fully-qualified
/// path Iceberg embeds in its manifests and metadata. The base can be a local
/// absolute path (`/warehouse/db/table`) or an object-store URI
/// (`s3://bucket/db/table`); either way the result is `<base>/<key>` with exactly one
/// separator. This is what makes a table land, and read back, at its real location —
/// local or in a bucket — instead of a `canonicalize`d local path.
pub fn join_location(base: &str, key: &str) -> String {
    format!(
        "{}/{}",
        base.trim_end_matches('/'),
        key.trim_start_matches('/')
    )
}

/// The Iceberg schema JSON (`{"type":"struct","schema-id":0,"fields":[...]}`).
pub fn schema_json(fields: &[IceField]) -> Value {
    let cols: Vec<Value> = fields
        .iter()
        .map(|f| {
            json!({
                "id": f.id,
                "name": f.name,
                "required": f.required,
                "type": f.iceberg_type,
            })
        })
        .collect();
    json!({
        "type": "struct",
        "schema-id": 0,
        "fields": cols,
    })
}

/// The partition spec JSON — identity transforms over `fields` (empty = unpartitioned).
pub fn partition_spec_json(fields: &[PartitionField]) -> Value {
    let cols: Vec<Value> = fields
        .iter()
        .map(|f| {
            json!({
                "name": f.name,
                "transform": f.transform.spec_str(),
                "source-id": f.source_id,
                "field-id": f.field_id,
            })
        })
        .collect();
    json!({ "spec-id": 0, "fields": cols })
}

/// Iceberg's `last-partition-id`: partition field ids start at 1000, so an unpartitioned
/// spec's "last assigned" is 999, and each partition field consumes the next id.
pub fn last_partition_id(fields: &[PartitionField]) -> i32 {
    fields.iter().map(|f| f.field_id).max().unwrap_or(999)
}

/// Inputs for building the table metadata document.
pub struct MetadataInput<'a> {
    pub table_uuid: &'a str,
    pub location: &'a str,
    pub fields: &'a [IceField],
    pub partition_fields: &'a [PartitionField],
    pub last_column_id: i32,
    pub snapshot_id: i64,
    pub sequence_number: i64,
    pub timestamp_ms: i64,
    pub manifest_list_path: &'a str,
    pub counts: SnapshotCounts,
    /// The metadata file of an earlier table at this location that this fresh table
    /// replaces (a write without `append` onto an existing table), recorded as its
    /// `metadata-log` predecessor. The next version continues from the current one, so a
    /// reader looking past the version hint can tell a successor from a leftover.
    pub replaces_metadata_file: Option<&'a str>,
    pub tags: &'a SnapshotTags,
}

/// The row and file counts one snapshot's summary records. Data and delete files are
/// counted apart, as the Iceberg spec's summary keys do: `total-records` counts every
/// row in a live data file, and `total-position-deletes` the rows deleted out of them,
/// so a reader's live row count is the difference.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SnapshotCounts {
    pub added_data_files: i64,
    pub added_records: i64,
    pub added_delete_files: i64,
    pub added_position_deletes: i64,
    /// Data files the snapshot removes, and every row they held (deleted ones included).
    pub removed_data_files: i64,
    pub removed_records: i64,
    /// Position-delete files the snapshot removes, and the positions they deleted.
    pub removed_delete_files: i64,
    pub removed_position_deletes: i64,
    /// Equality-delete files (another engine's) the snapshot removes, and the rows they hold.
    pub removed_equality_delete_files: i64,
    pub removed_equality_deletes: i64,
    pub total_data_files: i64,
    pub total_records: i64,
    pub total_delete_files: i64,
    pub total_position_deletes: i64,
    /// Another engine's equality deletes the table carries: shapeshift writes none, and only a
    /// compaction removes them.
    pub total_equality_deletes: i64,
    /// The snapshot rewrites files without changing the table's rows (a compaction).
    pub replace: bool,
}

/// The snapshot summary key naming the run that wrote a snapshot (see [`SnapshotTags`]).
pub const RUN_ID_KEY: &str = "shapeshift.run-id";
/// The snapshot summary key naming the shapeshift version that wrote a snapshot.
pub const VERSION_KEY: &str = "shapeshift.version";
/// The snapshot summary key counting how many times a catalog append was built again onto
/// a newer head before this snapshot landed. Absent when it landed as first built.
pub const REBASES_KEY: &str = "shapeshift.rebases";

/// What a snapshot records about the write itself, beside its counts: the run it belongs to
/// when the caller names one, and how many times it was rebuilt onto a newer head. Every
/// snapshot also records the shapeshift version that wrote it. All three are ordinary
/// summary properties, which any Iceberg reader shows and ignores.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SnapshotTags {
    /// The caller's id for this run (`shape --run-id`). An orchestrator gives the same id
    /// to every attempt of one run, so an attempt can tell that an earlier one already
    /// committed (see [`snapshot_of_run`]).
    pub run_id: Option<String>,
    pub rebases: u32,
    /// A change feed's merge: the `order_by` it applied changes in, recorded as
    /// [`crate::merge::CHANGES_ORDER_KEY`] so a later merge applies them the same way.
    pub changes_order: Option<Vec<String>>,
    /// A change feed's merge that rewrote the table's tombstones: the file it wrote
    /// ([`crate::tombstones`]). Absent, the snapshot names the file the table already had.
    pub tombstones: Option<TombstoneRef>,
    /// The snapshot says the table has no tombstones from it on, rather than naming the file it
    /// had: an adoption of a rebuild that has none (`crate::adopt`). Recorded as an empty
    /// `shapeshift.tombstones`, so the walk back to the table's earlier tombstones stops here.
    pub tombstones_none: bool,
    /// A pulled source's position after this write: its kind and the position's JSON,
    /// recorded as `shapeshift.source.<kind>` ([`SOURCE_KEY_PREFIX`]).
    pub source: Option<(String, String)>,
    /// What the write says of itself: its quality rules' counts (`shapeshift.quality.*`).
    /// Unlike a source's position, never carried forward: each says what its own write held.
    pub properties: Vec<(String, String)>,
}

/// The prefix of the snapshot summary key holding a pulled source's position: the key is
/// `shapeshift.source.<kind>` (`http`, `mysql`), its value the position's JSON. Every
/// snapshot written onto the table carries it forward, so expiring the snapshot that wrote
/// it, or another writer's append, loses nothing.
pub const SOURCE_KEY_PREFIX: &str = "shapeshift.source.";

/// The prefix of the snapshot summary keys a `sync` step records (`shapeshift.sync.seed`, its
/// seed's position; `shapeshift.sync.state`). Carried forward as a source's position is, so a
/// sync's state outlives the snapshot that wrote it.
pub const SYNC_KEY_PREFIX: &str = "shapeshift.sync.";

/// A `sync` key's value as the table's current state records it: the nearest snapshot in the
/// current snapshot's ancestry that has it. `None`: none does.
pub fn table_sync_value(meta: &Value, key: &str) -> Option<String> {
    nearest_summary(meta, key).and_then(|s| s[key].as_str().map(str::to_string))
}

/// Refuse a source kind that would not make a plain summary key.
pub fn validate_source_kind(kind: &str) -> Result<()> {
    let ok = !kind.is_empty()
        && kind.len() <= 64
        && kind
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    if ok {
        Ok(())
    } else {
        Err(ShapeError::Sink(format!(
            "a source kind is lowercase letters, digits and `-`, at most 64: {kind:?}"
        )))
    }
}

/// The position snapshot `snapshot_id` recorded for a `kind` source: the nearest one in that
/// snapshot's ancestry, parsed (`None`: none by then). Refused for a snapshot the table no
/// longer holds (expired), or one off its current history (rolled back from): a position read
/// again from there was never this table's.
pub fn snapshot_source_position(
    meta: &Value,
    snapshot_id: i64,
    kind: &str,
) -> Result<Option<Value>> {
    let key = format!("{SOURCE_KEY_PREFIX}{kind}");
    let snapshots = meta["snapshots"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let by_id = |id: i64| {
        snapshots
            .iter()
            .find(|s| s["snapshot-id"].as_i64() == Some(id))
    };
    if by_id(snapshot_id).is_none() {
        return Err(ShapeError::Sink(format!(
            "the table holds no snapshot {snapshot_id}: expired, or another table's"
        )));
    }
    // Walked from the current snapshot back: the one asked for is on the way, or off it.
    let mut cur = meta["current-snapshot-id"].as_i64().filter(|&id| id != -1);
    let mut on_history = false;
    let mut found: Option<&Value> = None;
    for _ in 0..=snapshots.len() {
        let Some(s) = cur.and_then(by_id) else {
            break;
        };
        let id = s["snapshot-id"].as_i64();
        on_history |= id == Some(snapshot_id);
        if on_history && !s["summary"][&key].is_null() {
            found = Some(&s["summary"][&key]);
            break;
        }
        cur = s["parent-snapshot-id"].as_i64();
    }
    if !on_history {
        return Err(ShapeError::Sink(format!(
            "snapshot {snapshot_id} is not in the table's current history (the table was rolled \
             back from it, or it was replaced since)"
        )));
    }
    let Some(raw) = found else {
        return Ok(None);
    };
    raw.as_str()
        .and_then(|t| serde_json::from_str(t).ok())
        .map(Some)
        .ok_or_else(|| {
            ShapeError::Sink(format!(
                "snapshot {snapshot_id} records its `{kind}` source position ({key}) as {raw}, \
                 which is not JSON"
            ))
        })
}

/// The position the table's current state records for a `kind` source: the nearest one in
/// the current snapshot's ancestry, parsed. `None`: the table has none (or no table).
pub fn table_source_position(meta: &Value, kind: &str) -> Result<Option<Value>> {
    let key = format!("{SOURCE_KEY_PREFIX}{kind}");
    // A table holds one source's rows: another kind's would be resumed from no position, and
    // its rows mixed with these.
    if let Some((other, _)) = table_source_positions(meta)
        .into_iter()
        .find(|(k, _)| *k != key)
    {
        return Err(ShapeError::Sink(format!(
            "the table records a `{}` source's position ({other}), and this run pulls from a \
             `{kind}` source: resuming there would skip or repeat rows. Write this source to a \
             table of its own",
            other.trim_start_matches(SOURCE_KEY_PREFIX)
        )));
    }
    let Some(s) = nearest_summary(meta, &key) else {
        return Ok(None);
    };
    let raw = &s[&key];
    raw.as_str()
        .and_then(|t| serde_json::from_str(t).ok())
        .map(Some)
        .ok_or_else(|| {
            ShapeError::Sink(format!(
                "the table records its `{kind}` source position ({key}) as {raw}, which is not \
                 JSON: no incremental run goes on from an unreadable position"
            ))
        })
}

/// Every source position the table's current state records, by summary key, as written.
fn table_source_positions(meta: &Value) -> Vec<(String, Value)> {
    nearest_keys(meta, |k| k.starts_with(SOURCE_KEY_PREFIX))
}

/// What a snapshot carries forward from the table's current state: its source positions and
/// its sync state.
pub(crate) fn carried(meta: &Value) -> Vec<(String, Value)> {
    nearest_keys(meta, |k| {
        k.starts_with(SOURCE_KEY_PREFIX) || k.starts_with(SYNC_KEY_PREFIX)
    })
}

/// The summary keys `wanted` picks, each from the nearest snapshot of the current snapshot's
/// ancestry that has it.
fn nearest_keys(meta: &Value, wanted: impl Fn(&str) -> bool) -> Vec<(String, Value)> {
    let mut out: Vec<(String, Value)> = Vec::new();
    let Some(snapshots) = meta["snapshots"].as_array() else {
        return out;
    };
    let mut cur = meta["current-snapshot-id"].as_i64().filter(|&id| id != -1);
    for _ in 0..=snapshots.len() {
        let Some(s) = cur.and_then(|id| {
            snapshots
                .iter()
                .find(|s| s["snapshot-id"].as_i64() == Some(id))
        }) else {
            break;
        };
        if let Some(summary) = s["summary"].as_object() {
            for (k, v) in summary {
                if wanted(k) && !out.iter().any(|(o, _)| o == k) {
                    out.push((k.clone(), v.clone()));
                }
            }
        }
        cur = s["parent-snapshot-id"].as_i64();
    }
    out
}

/// The snapshot summary keys that name a table's tombstone file, its tombstone count, and
/// its size and footer size (so a later write can name it again with no lookup).
/// Read only through [`tombstone_key`] and [`table_tombstones`] (an empty key names no file),
/// so it is not public.
pub(crate) const TOMBSTONES_KEY: &str = "shapeshift.tombstones";
pub const TOMBSTONES_COUNT_KEY: &str = "shapeshift.tombstones-count";
pub const TOMBSTONES_BYTES_KEY: &str = "shapeshift.tombstones-bytes";
pub const TOMBSTONES_FOOTER_KEY: &str = "shapeshift.tombstones-footer-bytes";
/// The snapshot (and its sequence number) whose write computed the tombstone file, as its
/// Puffin blob records them: every later snapshot that names the file says the same.
pub const TOMBSTONES_SNAPSHOT_KEY: &str = "shapeshift.tombstones-snapshot-id";
pub const TOMBSTONES_SEQUENCE_KEY: &str = "shapeshift.tombstones-sequence-number";

/// The snapshot summary key naming the format of a table's change-feed state (its order
/// and tombstones). A build refuses to write a table whose format is newer than
/// [`CHANGES_FORMAT`], rather than ignore state it does not understand.
pub const CHANGES_FORMAT_KEY: &str = "shapeshift.changes.format";
pub const CHANGES_FORMAT: u64 = 1;

/// A tombstone file, as a snapshot names it: its key under the table's location.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TombstoneRef {
    pub key: String,
    pub count: u64,
    pub bytes: u64,
    pub footer_bytes: u64,
    /// The snapshot whose write computed the file, and its sequence number.
    pub snapshot_id: i64,
    pub sequence_number: i64,
}

/// The nearest snapshot in the current snapshot's ancestry whose summary has `key`.
pub(crate) fn nearest_summary<'m>(meta: &'m Value, key: &str) -> Option<&'m Value> {
    let snapshots = meta["snapshots"].as_array()?;
    let by_id = |id: i64| {
        snapshots
            .iter()
            .find(|s| s["snapshot-id"].as_i64() == Some(id))
    };
    let mut cur = meta["current-snapshot-id"].as_i64().filter(|&id| id != -1);
    for _ in 0..=snapshots.len() {
        let s = by_id(cur?)?;
        if !s["summary"][key].is_null() {
            return Some(&s["summary"]);
        }
        cur = s["parent-snapshot-id"].as_i64();
    }
    None // a cycle: malformed metadata
}

/// The tombstone file a snapshot's summary names, if it names one: an empty key names none (it
/// says the table has none from that snapshot on). Every reader of [`TOMBSTONES_KEY`] goes
/// through this, so an empty key is never read as a file.
pub(crate) fn tombstone_key(summary: &Value) -> Option<&str> {
    summary[TOMBSTONES_KEY].as_str().filter(|k| !k.is_empty())
}

/// The table's current state says it has no tombstones: the nearest snapshot naming
/// [`TOMBSTONES_KEY`] names it empty.
fn says_none(meta: &Value) -> bool {
    nearest_summary(meta, TOMBSTONES_KEY).is_some_and(|s| s[TOMBSTONES_KEY].as_str() == Some(""))
}

/// The tombstone files any snapshot of the table names (its summary's [`TOMBSTONES_KEY`],
/// non-empty).
pub fn tombstone_keys_named(meta: &Value) -> std::collections::HashSet<&str> {
    meta["snapshots"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|s| tombstone_key(&s["summary"]))
        .collect()
}

/// The tombstone file the table's current state has, if any. An empty key says the table has
/// none from that snapshot on (an adopted rebuild that had none).
pub fn table_tombstones(meta: &Value) -> Result<Option<TombstoneRef>> {
    let Some(s) = nearest_summary(meta, TOMBSTONES_KEY) else {
        return Ok(None);
    };
    if s[TOMBSTONES_KEY].as_str() == Some("") {
        return Ok(None);
    }
    let unreadable = |k: &str| {
        ShapeError::Sink(format!(
            "the table names tombstones, but its `{k}` ({}) is unreadable: no merge goes on \
             without them",
            s[k]
        ))
    };
    let num = |k: &str| -> Result<i64> {
        s[k].as_str()
            .and_then(|v| v.parse().ok())
            .ok_or_else(|| unreadable(k))
    };
    let key = s[TOMBSTONES_KEY]
        .as_str()
        .filter(|k| !k.is_empty())
        .ok_or_else(|| unreadable(TOMBSTONES_KEY))?;
    let size = |k: &str| num(k).and_then(|v| u64::try_from(v).map_err(|_| unreadable(k)));
    Ok(Some(TombstoneRef {
        key: key.to_string(),
        count: size(TOMBSTONES_COUNT_KEY)?,
        bytes: size(TOMBSTONES_BYTES_KEY)?,
        footer_bytes: size(TOMBSTONES_FOOTER_KEY)?,
        snapshot_id: num(TOMBSTONES_SNAPSHOT_KEY)?,
        sequence_number: num(TOMBSTONES_SEQUENCE_KEY)?,
    }))
}

/// Refuse a table whose change-feed state is in a format newer than this build writes.
pub(crate) fn ensure_changes_format(meta: &Value) -> Result<()> {
    let Some(s) = nearest_summary(meta, CHANGES_FORMAT_KEY) else {
        return Ok(());
    };
    match s[CHANGES_FORMAT_KEY]
        .as_str()
        .and_then(|v| v.parse::<u64>().ok())
    {
        Some(v) if v <= CHANGES_FORMAT => Ok(()),
        _ => Err(ShapeError::Sink(format!(
            "cannot write: the table's change-feed state is format {} ({CHANGES_FORMAT_KEY}), \
             and this shapeshift knows format {CHANGES_FORMAT} at most: write it with a newer \
             shapeshift, which keeps its tombstones",
            s[CHANGES_FORMAT_KEY]
                .as_str()
                .map_or_else(|| s[CHANGES_FORMAT_KEY].to_string(), str::to_string)
        ))),
    }
}

/// Record `t` on snapshot `snapshot_id` of `m`: the summary keys, the format, and an entry
/// in the table's `statistics` list (which keeps the file reachable for other engines'
/// orphan cleanup and for `relocate`).
fn record_tombstones(
    m: &mut Value,
    summary: &mut Value,
    t: &TombstoneRef,
    snapshot_id: i64,
    base_location: &str,
) {
    summary[TOMBSTONES_KEY] = json!(t.key);
    summary[TOMBSTONES_COUNT_KEY] = json!(t.count.to_string());
    summary[TOMBSTONES_BYTES_KEY] = json!(t.bytes.to_string());
    summary[TOMBSTONES_FOOTER_KEY] = json!(t.footer_bytes.to_string());
    summary[TOMBSTONES_SNAPSHOT_KEY] = json!(t.snapshot_id.to_string());
    summary[TOMBSTONES_SEQUENCE_KEY] = json!(t.sequence_number.to_string());
    let path = join_location(base_location, &t.key);
    // The blob's type as the table already records it for this file, else this build's (a new
    // file). Of the types recorded for it, the newest version: a build names a file it carries
    // with the type recorded for it, or (0.6) as `v1` whatever it holds, so only the build that
    // wrote a file records a version past `v1` for it.
    let version = |ty: &str| {
        ty.strip_prefix("shapeshift-tombstones-v")
            .and_then(|v| v.parse::<u32>().ok())
    };
    let blob_type = m["statistics"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|e| e["statistics-path"] == path.as_str())
        .filter_map(|e| e["blob-metadata"][0]["type"].as_str())
        .filter_map(|ty| version(ty).map(|v| (v, ty)))
        .max_by_key(|&(v, _)| v)
        .map_or(crate::tombstones::BLOB_TYPE, |(_, ty)| ty)
        .to_string();
    push_array(
        m,
        "statistics",
        json!({
            "snapshot-id": snapshot_id,
            "statistics-path": path,
            "file-size-in-bytes": t.bytes,
            "file-footer-size-in-bytes": t.footer_bytes,
            "blob-metadata": [{
                // As the blob itself records them: the write that computed the file.
                "type": blob_type,
                "snapshot-id": t.snapshot_id,
                "sequence-number": t.sequence_number,
                "fields": [],
            }],
        }),
    );
}

/// The longest run id accepted.
pub const RUN_ID_MAX: usize = 128;

/// Check a run id: 1 to [`RUN_ID_MAX`] characters, each an ASCII letter, a digit, or one of
/// `.` `_` `:` `-`, so it reads the same in a summary, a log line and a URL.
pub fn validate_run_id(id: &str) -> Result<()> {
    let ok = !id.is_empty()
        && id.len() <= RUN_ID_MAX
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'));
    if ok {
        Ok(())
    } else {
        Err(ShapeError::Spec(format!(
            "run id `{id}` is not usable: use 1 to {RUN_ID_MAX} characters, each a letter, a \
             digit, `.`, `_`, `:` or `-`"
        )))
    }
}

/// A snapshot that a run committed, found by its run id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunSnapshot {
    pub snapshot_id: i64,
    pub sequence_number: i64,
    pub timestamp_ms: i64,
    /// Its `shapeshift.rebases`, 0 when absent.
    pub rebases: u32,
}

/// The snapshot in this table's history that run `run_id` committed, if any. An attempt
/// that finds one must not commit again: the table already took this run's commit.
///
/// Any snapshot still in the history counts, on `main` or not. A rollback that took `main`
/// back past the run is a decision to take its rows off `main`, and a retry of the same run
/// must not undo it: that retry finds the snapshot and commits nothing, and the rows stay
/// off `main` (a run started again with a new run id writes them again). An expiry that
/// removed the snapshot also removes the record (retention is days; a retry comes within
/// minutes).
pub fn snapshot_of_run(meta: &Value, run_id: &str) -> Option<RunSnapshot> {
    meta["snapshots"].as_array()?.iter().find_map(|s| {
        if s["summary"][RUN_ID_KEY].as_str() != Some(run_id) {
            return None;
        }
        Some(RunSnapshot {
            snapshot_id: s["snapshot-id"].as_i64()?,
            sequence_number: s["sequence-number"].as_i64().unwrap_or(0),
            timestamp_ms: s["timestamp-ms"].as_i64().unwrap_or(0),
            rebases: s["summary"][REBASES_KEY]
                .as_str()
                .and_then(|r| r.parse().ok())
                .unwrap_or(0),
        })
    })
}

/// The snapshot `summary`. A compaction is a `replace`: the rows stay the same, only the
/// files holding them change. A snapshot that deletes rows, or removes files (an overwrite
/// of partitions), is an `overwrite` — the operation Iceberg names for one that both adds
/// and removes — otherwise an `append`.
fn summary_json(c: &SnapshotCounts, tags: &SnapshotTags) -> Value {
    let operation = if c.replace {
        "replace"
    } else if c.added_position_deletes > 0
        || c.removed_data_files > 0
        || c.removed_delete_files > 0
        || c.removed_equality_delete_files > 0
    {
        "overwrite"
    } else {
        "append"
    };
    let mut summary = json!({
        "operation": operation,
        "added-data-files": c.added_data_files.to_string(),
        "added-records": c.added_records.to_string(),
        "total-data-files": c.total_data_files.to_string(),
        "total-records": c.total_records.to_string(),
        "total-delete-files": c.total_delete_files.to_string(),
        "total-position-deletes": c.total_position_deletes.to_string(),
        "total-equality-deletes": c.total_equality_deletes.to_string(),
    });
    if c.added_delete_files > 0 {
        summary["added-delete-files"] = json!(c.added_delete_files.to_string());
        summary["added-position-delete-files"] = json!(c.added_delete_files.to_string());
        summary["added-position-deletes"] = json!(c.added_position_deletes.to_string());
    }
    if c.removed_data_files > 0 {
        summary["deleted-data-files"] = json!(c.removed_data_files.to_string());
        summary["deleted-records"] = json!(c.removed_records.to_string());
    }
    let removed_delete_files = c.removed_delete_files + c.removed_equality_delete_files;
    if removed_delete_files > 0 {
        summary["removed-delete-files"] = json!(removed_delete_files.to_string());
    }
    if c.removed_delete_files > 0 {
        summary["removed-position-delete-files"] = json!(c.removed_delete_files.to_string());
        summary["removed-position-deletes"] = json!(c.removed_position_deletes.to_string());
    }
    if c.removed_equality_delete_files > 0 {
        summary["removed-equality-delete-files"] =
            json!(c.removed_equality_delete_files.to_string());
        summary["removed-equality-deletes"] = json!(c.removed_equality_deletes.to_string());
    }
    summary[VERSION_KEY] = json!(env!("CARGO_PKG_VERSION"));
    if let Some(id) = &tags.run_id {
        summary[RUN_ID_KEY] = json!(id);
    }
    if tags.rebases > 0 {
        summary[REBASES_KEY] = json!(tags.rebases.to_string());
    }
    if let Some(order) = &tags.changes_order {
        // A JSON array, so a column whose name has a comma cannot read as two columns.
        summary[crate::merge::CHANGES_ORDER_KEY] = json!(json!(order).to_string());
        summary[CHANGES_FORMAT_KEY] = json!(CHANGES_FORMAT.to_string());
    }
    if let Some((kind, position)) = &tags.source {
        summary[format!("{SOURCE_KEY_PREFIX}{kind}")] = json!(position);
    }
    for (k, v) in &tags.properties {
        summary[k.as_str()] = json!(v);
    }
    summary
}

/// Build the full Iceberg v2 `metadata.json` document.
pub fn table_metadata(inp: &MetadataInput) -> Result<Value> {
    if inp.fields.is_empty() {
        return Err(ShapeError::Sink("iceberg table has no columns".into()));
    }
    let schema = schema_json(inp.fields);
    let mut summary = summary_json(&inp.counts, inp.tags);
    let mut statistics = json!({});
    if let Some(t) = &inp.tags.tombstones {
        record_tombstones(
            &mut statistics,
            &mut summary,
            t,
            inp.snapshot_id,
            inp.location,
        );
    }
    let snapshot = json!({
        "sequence-number": inp.sequence_number,
        "snapshot-id": inp.snapshot_id,
        "timestamp-ms": inp.timestamp_ms,
        "summary": summary,
        "manifest-list": inp.manifest_list_path,
        "schema-id": 0,
    });
    Ok(json!({
        "format-version": 2,
        "table-uuid": inp.table_uuid,
        "location": inp.location,
        "last-sequence-number": inp.sequence_number,
        "last-updated-ms": inp.timestamp_ms,
        "last-column-id": inp.last_column_id,
        "current-schema-id": 0,
        "schemas": [schema],
        "default-spec-id": 0,
        "partition-specs": [partition_spec_json(inp.partition_fields)],
        "last-partition-id": last_partition_id(inp.partition_fields),
        "default-sort-order-id": 0,
        "sort-orders": [ { "order-id": 0, "fields": [] } ],
        "properties": {
            "write.format.default": "parquet",
            "created-by": "shapeshift",
        },
        "current-snapshot-id": inp.snapshot_id,
        "refs": { "main": { "snapshot-id": inp.snapshot_id, "type": "branch" } },
        "snapshots": [snapshot],
        "snapshot-log": [ { "timestamp-ms": inp.timestamp_ms, "snapshot-id": inp.snapshot_id } ],
        "statistics": statistics["statistics"].as_array().cloned().unwrap_or_default(),
        "metadata-log": match inp.replaces_metadata_file {
            Some(file) => json!([{ "timestamp-ms": inp.timestamp_ms, "metadata-file": file }]),
            None => json!([]),
        },
    }))
}

/// Inputs for [`append_snapshot`]: one new snapshot over an existing table.
pub struct AppendInput<'a> {
    /// The table's current `metadata.json`, parsed. Cloned and extended — every field
    /// not touched here (table-uuid, schema, spec, sort order, properties) is preserved.
    pub prior: &'a Value,
    pub base_location: &'a str,
    /// The current version number, so the prior metadata file can be recorded in the
    /// `metadata-log`.
    pub prior_version: u64,
    pub snapshot_id: i64,
    pub sequence_number: i64,
    pub timestamp_ms: i64,
    pub manifest_list_path: &'a str,
    pub counts: SnapshotCounts,
    /// The (already evolved) Iceberg fields this write's data files were stamped with.
    /// When they differ from the prior current schema — an additive evolution added
    /// columns — a new schema object is appended and `current-schema-id` /
    /// `last-column-id` advance; otherwise the prior schema is carried forward.
    pub schema_fields: &'a [IceField],
    pub tags: &'a SnapshotTags,
}

/// Append a new snapshot onto the prior table metadata: add the snapshot, advance the
/// table pointers (`current-snapshot-id`, `last-sequence-number`, `last-updated-ms`,
/// `refs.main`), extend the snapshot log, and record the prior metadata file in the
/// metadata log. On an **additive schema evolution** (the caller's evolved fields carry
/// columns the prior current schema lacks) a new schema object is appended — prior
/// schemas stay in `schemas`, so old snapshots remain readable — and the partition spec
/// is carried forward unchanged (the caller checks compatibility first).
///
/// Retention: `snapshots`, `snapshot-log`, and `metadata-log` only ever grow here (every
/// append clones the whole prior `metadata.json`); [`remove_snapshots`] is how an expiry
/// shortens them.
pub fn append_snapshot(inp: &AppendInput) -> Result<Value> {
    let mut m = inp.prior.clone();
    if !m.is_object() {
        return Err(ShapeError::Sink(
            "prior iceberg metadata is not a JSON object".into(),
        ));
    }
    // A table a catalog created empty has no snapshot: the Java catalog writes `-1`.
    let parent = m["current-snapshot-id"].as_i64().filter(|&id| id != -1);
    let schema_id = advance_schema(&mut m, inp.schema_fields)?;

    // A table whose changes are ordered keeps saying so on every snapshot written onto it
    // (an append, a compaction), so expiring the snapshot that first said it loses nothing.
    let mut tags = inp.tags.clone();
    let mut unreadable = None;
    if tags.changes_order.is_none() {
        match crate::merge::table_change_order(inp.prior) {
            Some(Ok(order)) if !order.is_empty() => tags.changes_order = Some(order),
            // Carried exactly as it was, so it goes on refusing merges.
            Some(Err(raw)) => unreadable = Some(raw),
            _ => {}
        }
    }
    let mut summary = summary_json(&inp.counts, &tags);
    // Source positions and sync state the table records, carried forward as they were (this
    // write's own, if it has any, are already set).
    for (key, value) in carried(inp.prior) {
        if summary[&key].is_null() {
            summary[key] = value;
        }
    }
    if let Some(raw) = unreadable {
        summary[crate::merge::CHANGES_ORDER_KEY] = json!(raw);
        summary[CHANGES_FORMAT_KEY] = json!(CHANGES_FORMAT.to_string());
    }
    // The tombstones: this write's, or the ones the table had, named again on this snapshot;
    // or none, said so.
    let tombstones = match &tags.tombstones {
        Some(t) => Some(t.clone()),
        // None, said so: by this write, or (said before, and none since) by the table, named
        // again here as a file is, so the walk back to it (an expiry's, for the format) stops
        // at this snapshot.
        None if tags.tombstones_none || says_none(inp.prior) => {
            summary[TOMBSTONES_KEY] = json!("");
            summary[CHANGES_FORMAT_KEY] = json!(CHANGES_FORMAT.to_string());
            None
        }
        None => table_tombstones(inp.prior)?,
    };
    if let Some(t) = &tombstones {
        record_tombstones(&mut m, &mut summary, t, inp.snapshot_id, inp.base_location);
        summary[CHANGES_FORMAT_KEY] = json!(CHANGES_FORMAT.to_string());
    }
    let mut snapshot = json!({
        "sequence-number": inp.sequence_number,
        "snapshot-id": inp.snapshot_id,
        "timestamp-ms": inp.timestamp_ms,
        "summary": summary,
        "manifest-list": inp.manifest_list_path,
        "schema-id": schema_id,
    });
    if let Some(pid) = parent {
        snapshot["parent-snapshot-id"] = json!(pid);
    }

    m["last-sequence-number"] = json!(inp.sequence_number);
    m["last-updated-ms"] = json!(inp.timestamp_ms);
    m["current-snapshot-id"] = json!(inp.snapshot_id);
    m["refs"] = json!({ "main": { "snapshot-id": inp.snapshot_id, "type": "branch" } });

    push_array(&mut m, "snapshots", snapshot);
    push_array(
        &mut m,
        "snapshot-log",
        json!({ "timestamp-ms": inp.timestamp_ms, "snapshot-id": inp.snapshot_id }),
    );
    // Record the metadata file we are superseding.
    let prior_ts = inp.prior["last-updated-ms"]
        .as_i64()
        .unwrap_or(inp.timestamp_ms);
    let prior_meta_file = join_location(
        inp.base_location,
        &format!("metadata/v{}.metadata.json", inp.prior_version),
    );
    push_array(
        &mut m,
        "metadata-log",
        json!({ "timestamp-ms": prior_ts, "metadata-file": prior_meta_file }),
    );

    Ok(m)
}

/// Inputs for [`remove_snapshots`]: the same table with fewer snapshots.
pub struct RemoveInput<'a> {
    /// The table's current `metadata.json`, parsed.
    pub prior: &'a Value,
    pub base_location: &'a str,
    pub prior_version: u64,
    /// The snapshots to keep. Must include the current one.
    pub keep: &'a std::collections::HashSet<i64>,
    pub timestamp_ms: i64,
}

/// The table's metadata without the snapshots not in `keep`. The current snapshot, the
/// sequence numbers and the schemas are unchanged. `refs` keep only the references whose
/// snapshot survives; `snapshot-log` keeps its newest entries up to the first one whose
/// snapshot is gone (the log is the current snapshot's unbroken history, as Iceberg's own
/// expiry leaves it); the superseded metadata file is recorded in the `metadata-log`.
pub fn remove_snapshots(inp: &RemoveInput) -> Result<Value> {
    let mut m = inp.prior.clone();
    if !m.is_object() {
        return Err(ShapeError::Sink(
            "prior iceberg metadata is not a JSON object".into(),
        ));
    }
    // An entry without an id is kept: it names nothing the expiry removed.
    let kept =
        |v: &Value, key: &str| !matches!(v[key].as_i64(), Some(id) if !inp.keep.contains(&id));
    if let Some(current) = m["current-snapshot-id"].as_i64() {
        if !inp.keep.contains(&current) {
            return Err(ShapeError::Sink(
                "internal error: an expiry would remove the current snapshot".into(),
            ));
        }
    }
    let snapshots: Vec<Value> = m["snapshots"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter(|s| kept(s, "snapshot-id"))
                .cloned()
                .collect()
        })
        .unwrap_or_default();
    m["snapshots"] = Value::Array(snapshots);

    let log: Vec<Value> = m["snapshot-log"].as_array().cloned().unwrap_or_default();
    let mut suffix: Vec<Value> = log
        .into_iter()
        .rev()
        .take_while(|e| kept(e, "snapshot-id"))
        .collect();
    suffix.reverse();
    m["snapshot-log"] = Value::Array(suffix);

    // A statistics file (a tombstone file, say) is named per snapshot: the entries of
    // removed snapshots go with them.
    for list in ["statistics", "partition-statistics"] {
        if let Some(entries) = m[list].as_array() {
            let kept_entries: Vec<Value> = entries
                .iter()
                .filter(|e| kept(e, "snapshot-id"))
                .cloned()
                .collect();
            m[list] = Value::Array(kept_entries);
        }
    }

    if let Some(refs) = m["refs"].as_object() {
        let refs: serde_json::Map<String, Value> = refs
            .iter()
            .filter(|(_, r)| kept(r, "snapshot-id"))
            .map(|(k, r)| (k.clone(), r.clone()))
            .collect();
        m["refs"] = Value::Object(refs);
    }

    let prior_ts = inp.prior["last-updated-ms"]
        .as_i64()
        .unwrap_or(inp.timestamp_ms);
    m["last-updated-ms"] = json!(inp.timestamp_ms);
    push_array(
        &mut m,
        "metadata-log",
        json!({
            "timestamp-ms": prior_ts,
            "metadata-file": join_location(
                inp.base_location,
                &format!("metadata/v{}.metadata.json", inp.prior_version)
            ),
        }),
    );
    Ok(m)
}

/// Append `item` to `m[key]`, creating the array if it is absent or not an array.
fn push_array(m: &mut Value, key: &str, item: Value) {
    match m.get_mut(key).and_then(|v| v.as_array_mut()) {
        Some(arr) => arr.push(item),
        None => m[key] = json!([item]),
    }
}

/// If `fields` differs from the metadata's current schema (compared as a **set** of
/// `(id, name, type, required)` — field order is not identity), append a new schema
/// object with the next `schema-id`, point `current-schema-id` at it, and advance
/// `last-column-id`. Returns the (possibly new) current schema id for the snapshot.
fn advance_schema(m: &mut Value, fields: &[IceField]) -> Result<i64> {
    let current_id = m["current-schema-id"].as_i64().unwrap_or(0);
    let sig = |fs: &Value| -> Vec<(i64, String, String, bool)> {
        let mut v: Vec<_> = fs["fields"]
            .as_array()
            .map(|a| {
                a.iter()
                    .map(|f| {
                        (
                            f["id"].as_i64().unwrap_or(-1),
                            f["name"].as_str().unwrap_or("").to_string(),
                            f["type"].as_str().unwrap_or("").to_string(),
                            f["required"].as_bool().unwrap_or(false),
                        )
                    })
                    .collect()
            })
            .unwrap_or_default();
        v.sort();
        v
    };
    let new_schema = schema_json(fields);
    let empty = Vec::new();
    let schemas = m["schemas"].as_array().unwrap_or(&empty);
    let prior_current = schemas
        .iter()
        .find(|s| s["schema-id"].as_i64() == Some(current_id))
        .or_else(|| schemas.first());
    if let Some(pc) = prior_current {
        if sig(pc) == sig(&new_schema) {
            return Ok(current_id); // unchanged — carry the prior schema forward
        }
    }
    let next_id = schemas
        .iter()
        .filter_map(|s| s["schema-id"].as_i64())
        .max()
        .unwrap_or(current_id)
        + 1;
    let mut new_schema = new_schema;
    new_schema["schema-id"] = json!(next_id);
    push_array(m, "schemas", new_schema);
    m["current-schema-id"] = json!(next_id);
    let max_field_id = fields.iter().map(|f| f.id as i64).max().unwrap_or(0);
    let last = m["last-column-id"].as_i64().unwrap_or(0).max(max_field_id);
    m["last-column-id"] = json!(last);
    Ok(next_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_snapshots_feed_position_is_the_nearest_in_its_own_ancestry_and_on_the_tables_history() {
        let key = format!("{SOURCE_KEY_PREFIX}log");
        let snap = |id: i64, parent: Option<i64>, at: Option<u64>| {
            let mut summary = json!({ "operation": "append" });
            if let Some(at) = at {
                summary[&key] = json!(json!({ "at": at, "of": "log x" }).to_string());
            }
            json!({ "snapshot-id": id, "parent-snapshot-id": parent, "summary": summary })
        };
        // 1 at 10; 2 records none (it carries 1's); 3 at 30, current; 4 off the history.
        let meta = json!({
            "current-snapshot-id": 3,
            "snapshots": [snap(1, None, Some(10)), snap(2, Some(1), None),
                          snap(3, Some(2), Some(30)), snap(4, Some(1), Some(40))],
        });
        let at =
            |id| snapshot_source_position(&meta, id, "log").map(|v| v.map(|v| v["at"].clone()));
        assert_eq!(at(3).unwrap(), Some(json!(30)));
        assert_eq!(at(2).unwrap(), Some(json!(10)));
        assert_eq!(at(1).unwrap(), Some(json!(10)));
        assert_eq!(snapshot_source_position(&meta, 1, "kafka").unwrap(), None);
        let e = at(4).unwrap_err().to_string();
        assert!(e.contains("not in the table's current history"), "{e}");
        let e = at(9).unwrap_err().to_string();
        assert!(e.contains("no snapshot 9"), "{e}");
    }

    #[test]
    fn a_run_is_found_in_the_history_even_after_main_was_rolled_back_past_it() {
        let snap = |id: i64, parent: Option<i64>, run: Option<&str>| {
            let mut summary = json!({ "operation": "append" });
            if let Some(run) = run {
                summary[RUN_ID_KEY] = json!(run);
                summary[REBASES_KEY] = json!("2");
            }
            json!({ "snapshot-id": id, "parent-snapshot-id": parent, "sequence-number": id,
                    "timestamp-ms": id * 10, "summary": summary })
        };
        let mut meta = json!({
            "snapshots": [snap(1, None, None), snap(2, Some(1), Some("r-7"))],
            "refs": { "main": { "snapshot-id": 2, "type": "branch" } },
        });
        let found = snapshot_of_run(&meta, "r-7").unwrap();
        assert_eq!((found.snapshot_id, found.rebases), (2, 2));
        // Rolled back to 1: the run's snapshot is off main but retained, and a retry of the
        // run still finds it rather than committing the rows again.
        meta["refs"]["main"]["snapshot-id"] = json!(1);
        assert_eq!(
            snapshot_of_run(&meta, "r-7").map(|f| f.snapshot_id),
            Some(2)
        );
        assert_eq!(snapshot_of_run(&meta, "r-8"), None);
        // Expired: no record.
        meta["snapshots"] = json!([snap(1, None, None)]);
        assert_eq!(snapshot_of_run(&meta, "r-7"), None);
    }
}
