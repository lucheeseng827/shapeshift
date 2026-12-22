//! A partition-scoped overwrite (`output.overwrite: partitions`): a run replaces the
//! partitions it writes, and leaves every other partition as it was.
//!
//! A daily job that rebuilds one day writes that day's rows; the table then holds them in
//! place of the day's earlier ones, and every other day untouched. The snapshot is one
//! Iceberg `overwrite`:
//!
//! - **A manifest with no live file in a written partition is carried unchanged.** Most
//!   of a large table is never rewritten, whatever its size.
//! - **A manifest that has one is replaced.** Its files in the written partitions are
//!   recorded DELETED, and the rest carried as EXISTING with their own snapshot and
//!   sequence numbers, in the new snapshot's data manifest (beside the files it adds) or,
//!   for delete files, its delete manifest.
//! - **Delete files go with their partition.** A position delete applies only to data files
//!   in its own partition, so in a written partition it has nothing left to apply to; in
//!   any other it is kept, and goes on applying.
//!
//! An unpartitioned table is one partition: an overwrite of it replaces the whole table,
//! with its history kept. A partitioned write of no rows writes no partition, and removes
//! nothing.

use std::collections::HashSet;

use shapeshift_core::{Result, ShapeError};
use uuid::Uuid;

use crate::avro::{
    read_manifest_entries, write_manifest_entries, DataFileMeta, EntryOut, EntryStatus,
    ManifestContent, ManifestEntry, ManifestFileEntry,
};
use crate::files::{read_each, TableFiles};
use crate::partition::{PartVal, PartitionDataFile, PartitionField};
use crate::PriorTable;

/// What an overwrite does to the table it writes onto: the manifests it carries as they
/// are, and the files of the others, kept or removed.
#[derive(Debug, Clone, Default)]
pub struct OverwritePlan {
    /// The table's manifests with no live file in a written partition, carried unchanged.
    pub carried: Vec<ManifestFileEntry>,
    /// From the other manifests: their live data files outside the written partitions
    /// (kept), and inside them (removed). Every entry has its snapshot id and sequence
    /// numbers filled in, as a manifest of the new snapshot must write them out.
    pub kept_data: Vec<ManifestEntry>,
    pub removed_data: Vec<ManifestEntry>,
    /// The same for their delete files.
    pub kept_deletes: Vec<ManifestEntry>,
    pub removed_deletes: Vec<ManifestEntry>,
    /// Partitions the write holds.
    pub partitions: u64,
}

impl OverwritePlan {
    /// What the overwrite removed, as a sink reports it.
    pub fn summary(&self) -> shapeshift_core::OverwriteSummary {
        let carried: i64 = self
            .carried
            .iter()
            .filter(|m| m.content == 0)
            .map(ManifestFileEntry::live_files)
            .sum();
        shapeshift_core::OverwriteSummary {
            partitions: self.partitions,
            data_files_removed: self.removed_data.len() as u64,
            records_removed: self
                .removed_data
                .iter()
                .map(|e| e.record_count.max(0) as u64)
                .sum(),
            delete_files_removed: self.removed_deletes.len() as u64,
            data_files_kept: self.kept_data.len() as u64 + carried.max(0) as u64,
        }
    }
}

fn err(msg: impl Into<String>) -> ShapeError {
    ShapeError::Sink(msg.into())
}

/// Plan the overwrite of the partitions `written` holds, on the table `prior` describes:
/// read each live manifest, carry the ones with nothing in those partitions, and sort the
/// files of the others.
///
/// Refused when the table's files were written under a partitioning other than its current
/// one (their partition values do not compare with this write's), and when a manifest to
/// replace holds equality deletes, which an overwrite does not apply (`compact` does, and
/// removes them).
pub fn plan_overwrite<F: TableFiles>(
    files: &F,
    prior: &PriorTable,
    written: &[PartitionDataFile],
) -> Result<OverwritePlan> {
    // The partitions that received rows: an unpartitioned writer's one file exists however
    // many rows reach it, and an empty one replaces nothing.
    let touched: HashSet<&[PartVal]> = written
        .iter()
        .filter(|f| f.rows > 0)
        .map(|f| f.partition.as_slice())
        .collect();
    let spec_id = prior.metadata["default-spec-id"].as_i64().unwrap_or(0);
    let live: Vec<&ManifestFileEntry> = prior
        .manifests
        .iter()
        .filter(|m| m.live_files() > 0)
        .collect();
    if let Some(m) = live
        .iter()
        .find(|m| i64::from(m.partition_spec_id) != spec_id)
    {
        return Err(err(format!(
            "cannot overwrite by partition: some of the table's files were written under \
             partition spec {}, and it is now partitioned by spec {spec_id}, so their partition \
             values cannot be compared with this write's (rewrite the table, or overwrite it \
             whole without `output.overwrite`)",
            m.partition_spec_id
        )));
    }
    let mut plan = OverwritePlan {
        partitions: touched.len() as u64,
        ..OverwritePlan::default()
    };
    if touched.is_empty() {
        plan.carried = live.into_iter().cloned().collect();
        return Ok(plan);
    }
    let read = read_each(files, &live, |m| {
        read_manifest_entries(&files.read(&m.path)?)
    })?;
    for (m, entries) in live.into_iter().zip(read) {
        let hits = entries
            .iter()
            .any(|e| e.is_live() && touched.contains(e.partition.as_slice()));
        if !hits {
            plan.carried.push(m.clone());
            continue;
        }
        for mut e in entries.into_iter().filter(ManifestEntry::is_live) {
            if e.content == 2 {
                return Err(err(format!(
                    "cannot overwrite by partition: the table's manifest {} has \
                     equality-delete files (written by another engine), which shapeshift \
                     does not rewrite",
                    m.path
                )));
            }
            e.snapshot_id.get_or_insert(m.added_snapshot_id);
            e.sequence_number.get_or_insert(m.sequence_number);
            e.file_sequence_number.get_or_insert(m.sequence_number);
            let gone = touched.contains(e.partition.as_slice());
            match (e.content, gone) {
                (0, false) => plan.kept_data.push(e),
                (0, true) => plan.removed_data.push(e),
                (_, false) => plan.kept_deletes.push(e),
                (_, true) => plan.removed_deletes.push(e),
            }
        }
    }
    Ok(plan)
}

/// A manifest of the overwrite's snapshot `snapshot_id`: the files it adds (ADDED), and from
/// the manifests it replaces, the files it keeps (EXISTING, as first committed) and removes
/// (DELETED, by this snapshot).
pub(crate) fn write_replacing_manifest(
    added: &[DataFileMeta],
    kept: &[ManifestEntry],
    removed: &[ManifestEntry],
    snapshot_id: i64,
    partition_fields: &[PartitionField],
    schema_json: &str,
    content: ManifestContent,
) -> Result<Vec<u8>> {
    let kept_metas: Vec<DataFileMeta> = kept.iter().map(ManifestEntry::file_meta).collect();
    let removed_metas: Vec<DataFileMeta> = removed.iter().map(ManifestEntry::file_meta).collect();
    let mut entries: Vec<EntryOut> = kept
        .iter()
        .zip(&kept_metas)
        .map(|(e, f)| e.carried(EntryStatus::Existing, f, snapshot_id))
        .collect();
    entries.extend(added.iter().map(|file| EntryOut {
        status: EntryStatus::Added,
        snapshot_id,
        sequence_number: None,
        file_sequence_number: None,
        file,
        format: "PARQUET",
        content: content.id(),
        equality_ids: &[],
    }));
    entries.extend(
        removed
            .iter()
            .zip(&removed_metas)
            .map(|(e, f)| e.carried(EntryStatus::Deleted, f, snapshot_id)),
    );
    write_manifest_entries(
        &entries,
        partition_fields,
        schema_json,
        content,
        *Uuid::new_v4().as_bytes(),
    )
}

/// The manifest-list record of a manifest [`write_replacing_manifest`] wrote: `m` counts
/// the files it adds; this adds the ones it keeps and removes.
pub(crate) fn count_replacing(
    m: &mut ManifestFileEntry,
    kept: &[ManifestEntry],
    removed: &[ManifestEntry],
) {
    let rows = |es: &[ManifestEntry]| -> i64 { es.iter().map(|e| e.record_count).sum() };
    m.existing_files = kept.len() as i32;
    m.existing_rows = rows(kept);
    m.deleted_files = removed.len() as i32;
    m.deleted_rows = rows(removed);
    // The smallest data sequence number among the manifest's live files.
    m.min_sequence_number = kept
        .iter()
        .filter_map(|e| e.sequence_number)
        .chain(std::iter::once(m.sequence_number))
        .min()
        .unwrap_or(m.sequence_number);
}
