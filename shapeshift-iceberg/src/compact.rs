//! Compaction: `shapeshift compact`.
//!
//! Every merge leaves a table a little more expensive to read. It adds data files and a
//! position-delete file, and a reader must load every delete file and skip the rows they
//! name before it can return a single live row. Appends add files too, one per partition
//! per run. Compaction pays that debt down in one snapshot:
//!
//! - **Every data file that carries a delete is rewritten** with the deleted rows dropped,
//!   so afterwards the table has **no delete files** at all.
//! - **Small files are packed together**, per partition, into files of up to the target
//!   size (`target_file_size`; `0` packs nothing and only applies deletes).
//! - The snapshot is an Iceberg **`replace`**: the table's rows are exactly what they
//!   were, only the files holding them change. Its manifest list names **one** data
//!   manifest, holding the files it wrote (ADDED), the files it kept (EXISTING, with their
//!   original sequence numbers), and the files it removed (DELETED). A delete manifest
//!   records the delete files it removed. However many manifests the table had built up,
//!   a reader of the new snapshot opens one.
//!
//! Earlier snapshots are untouched: their manifests still list the old files, which stay
//! on disk, so time travel reads exactly what it read before. Removing files no snapshot
//! needs any more is snapshot expiry's job (the `expire` module), not this one's.
//!
//! **Reads ahead, writes in order.** One writer copies the files' rows in table order, one
//! output row group at a time. Up to [`TableFiles::readers`] readers fetch the files ahead
//! of it — each takes the next file, its footer and then its row groups — with about
//! 16 MiB of fetched bytes waiting (`read_ahead`), so against an object store the requests
//! overlap while the files written stay exactly what one reader would write. The positions
//! to drop come from the delete files, as a merge reads them.
//!
//! **Equality deletes**, as another engine writes them (Flink in upsert mode), are applied as
//! `check` applies them ([`crate::equality`]): every data file one can delete from is
//! rewritten without the rows it deletes, and the snapshot removes every equality-delete file.
//! A file a delete reaches is rewritten even when it loses no row, so no delete is left that
//! could still apply. The files written take the snapshot's sequence number, above every
//! delete's, so the deletes removed could not reach them either. A merge, which refuses a
//! table with equality deletes, works on the table afterwards.
//!
//! **Concurrent writers.** A compaction runs longest of any commit, so it is the likeliest
//! to lose a race: if another writer commits while it runs, the commit guard refuses it and
//! the files it wrote are removed. A Flink job that commits every checkpoint makes that
//! likely: stop it, or compact between its commits.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use arrow_array::{
    new_null_array, ArrayRef, BooleanArray, Date32Array, Float32Array, Float64Array, Int32Array,
    Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, SchemaRef, TimeUnit};
use arrow_select::concat::concat_batches;
use arrow_select::filter::filter_record_batch;
use uuid::Uuid;

use shapeshift_core::{Compression, Result, ShapeError};

use crate::avro::{self, DataFileMeta, EntryOut, EntryStatus, ManifestContent, ManifestEntry};
use crate::columns::{has_field_ids, identity_partitions, FileNames};
use crate::equality::{locate, unpartitioned_specs, EqualityDeletes, ForFile, Placed, Placement};
use crate::files::{all_columns, batch_err, read_ahead, AheadFile, TableFiles, READ_AHEAD_BYTES};
use crate::merge::live_files_with_equality_of;
use crate::metadata::{self, AppendInput, SnapshotCounts};
use crate::partition::{partition_dir, PartVal, PartitionDataFile, PartitionField};
use crate::{
    arrow_schema_for, join_location, last_sequence_number, snapshot_id_from_uuid, table_fields,
    table_partition_fields, IceField, IcebergDataWriter, ManifestFileEntry, MetadataArtifacts,
    PriorTable,
};

/// Iceberg's default target data-file size (`write.target-file-size-bytes`).
pub const DEFAULT_TARGET_FILE_SIZE: u64 = 512 * 1024 * 1024;

/// Rows per row group in a rewritten file — the shaper's own default.
pub const DEFAULT_ROW_GROUP_ROWS: usize = 50_000;

fn err(e: impl std::fmt::Display) -> ShapeError {
    ShapeError::Sink(e.to_string())
}

/// How to compact.
#[derive(Debug, Clone)]
pub struct CompactOptions {
    /// Files smaller than this are packed together, per partition, into files of up to
    /// about this size (measured by the live share of the inputs). `0` packs nothing: only
    /// files carrying deletes are rewritten, each on its own.
    pub target_file_size: u64,
    /// The codec of the rewritten files.
    pub compression: Compression,
    /// Rows per row group in the rewritten files.
    pub row_group_rows: usize,
}

impl Default for CompactOptions {
    fn default() -> Self {
        CompactOptions {
            target_file_size: DEFAULT_TARGET_FILE_SIZE,
            compression: Compression::Snappy,
            row_group_rows: DEFAULT_ROW_GROUP_ROWS,
        }
    }
}

/// What a compaction did. Every count is exact.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CompactSummary {
    /// The `replace` snapshot committed; `None` when there was nothing to compact.
    pub snapshot_id: Option<i64>,
    /// The table version it committed (`v{N}.metadata.json`); `None` likewise.
    pub version: Option<u64>,
    /// Data files rewritten (removed from the table).
    pub data_files_rewritten: u64,
    /// Data files written in their place.
    pub data_files_written: u64,
    /// Data files left as they were.
    pub data_files_kept: u64,
    /// Delete files removed, position and equality ones. After a compaction the table has
    /// none.
    pub delete_files_removed: u64,
    /// Rows the removed position-delete files had deleted, now gone from the data files too.
    pub position_deletes_applied: u64,
    /// Of the delete files removed, the equality-delete files (another engine's).
    pub equality_delete_files_removed: u64,
    /// Rows the equality deletes deleted (and no position delete had), now gone from the
    /// data files.
    pub equality_deletes_applied: u64,
    /// Rows copied into the new files.
    pub rows_rewritten: u64,
    /// Bytes of the data files rewritten, and of the files written.
    pub bytes_rewritten: u64,
    pub bytes_written: u64,
    /// Partitions that had at least one file rewritten.
    pub partitions_compacted: u64,
}

/// What a compaction needs to know about the table and where to stage its files.
pub struct CompactContext<'a> {
    /// Where the new data files are written, at their table-relative keys: the table
    /// directory for a local table, a temp directory an object-store table uploads from.
    pub staging_dir: &'a Path,
    /// The location this snapshot's paths are anchored at.
    pub base_location: &'a str,
    /// The table's current snapshot.
    pub table: &'a PriorTable,
    pub options: &'a CompactOptions,
}

/// The result: files staged and the metadata that commits them. `artifacts` is `None`
/// when there was nothing to compact (no delete files, and no partition with two or more
/// small files); nothing was written then, and nothing should be committed.
pub struct CompactOutcome {
    pub data_files: Vec<PartitionDataFile>,
    pub artifacts: Option<MetadataArtifacts>,
    pub summary: CompactSummary,
}

/// One live data file, the positions deleted out of it, and the equality deletes that reach it.
struct Candidate<'e> {
    entry: ManifestEntry,
    deleted: Vec<u64>,
    eq: ForFile<'e>,
}

impl Candidate<'_> {
    /// Whether a delete applies to the file: it is rewritten without the rows deleted.
    fn has_deletes(&self) -> bool {
        !self.deleted.is_empty() || !self.eq.is_empty()
    }

    fn live_rows(&self) -> u64 {
        (self.entry.record_count.max(0) as u64).saturating_sub(self.deleted.len() as u64)
    }

    /// The bytes this file's live rows will take once rewritten — its size, scaled by the
    /// share of its rows still live.
    fn live_bytes(&self) -> u64 {
        let rows = self.entry.record_count.max(0) as u64;
        if rows == 0 {
            return 0;
        }
        (self.entry.file_size.max(0) as u128 * self.live_rows() as u128 / rows as u128) as u64
    }
}

/// End a bin: one file with no delete is kept as it is (it has nothing to pack with), any
/// other bin is rewritten.
fn close_bin<'e>(
    bin: &mut Vec<Candidate<'e>>,
    kept: &mut Vec<ManifestEntry>,
    bins: &mut Vec<Vec<Candidate<'e>>>,
) {
    let one_clean = bin.len() == 1 && !bin[0].has_deletes();
    match std::mem::take(bin) {
        b if one_clean => kept.extend(b.into_iter().map(|c| c.entry)),
        b if !b.is_empty() => bins.push(b),
        _ => {}
    }
}

/// Plan and run a compaction of the table's current snapshot: read it through `files`,
/// write the new data files under `cx.staging_dir`, and build the `replace` snapshot's
/// metadata. The caller persists the files and then the metadata (version hint last).
pub fn compact<F: TableFiles>(cx: &CompactContext, files: &F) -> Result<CompactOutcome> {
    let meta = &cx.table.metadata;
    let ice_fields = table_fields(meta)?;
    let partition_fields = table_partition_fields(meta, &ice_fields)?;
    let live = live_files_with_equality_of(files, &cx.table.manifests)?;
    let target = cx.options.target_file_size;

    // The equality deletes that can reach a live data file, read as `check` reads them: a
    // column by field id, or in a file written with no ids by the names the name mapping
    // gives it, or with no mapping by its current name. A file with no data sequence number is
    // 0, as Iceberg reads a format version 1 file.
    let names = FileNames::of(meta, &ice_fields)?;
    let names_by_id = |id: i32| names.of_id(id);
    let reads: Vec<(i32, &[PartVal], i64)> = live
        .data
        .iter()
        .map(|e| {
            let seq = e.sequence_number.unwrap_or_default();
            (e.spec_id, e.partition.as_slice(), seq)
        })
        .collect();
    let equality = EqualityDeletes::load(
        files,
        &live.equality,
        &reads,
        &unpartitioned_specs(meta),
        names_by_id,
    )?;
    drop(reads);

    // Group the live data files by partition, in manifest order.
    let mut deletes = live.deletes;
    let mut order: Vec<Vec<PartVal>> = Vec::new();
    let mut groups: HashMap<Vec<PartVal>, Vec<Candidate>> = HashMap::new();
    let mut reached = false;
    for entry in live.data {
        let deleted = deletes.remove(&entry.file_path).unwrap_or_default();
        let seq = entry.sequence_number.unwrap_or_default();
        let eq = equality.for_file(entry.spec_id, &entry.partition, seq);
        reached |= !eq.is_empty();
        let group = groups.entry(entry.partition.clone()).or_insert_with(|| {
            order.push(entry.partition.clone());
            Vec::new()
        });
        group.push(Candidate { entry, deleted, eq });
    }
    // Where a file's rows take the columns the equality deletes match on.
    let placement = Placement::new(
        if reached {
            equality.ids()
        } else {
            HashSet::new()
        },
        &ice_fields,
        names_by_id,
        meta,
    );
    // What is left in `deletes` names files that are not live: dropping those delete
    // rows changes nothing a reader sees.

    // Bins of files to rewrite together, and the files kept as they are.
    let mut bins: Vec<Vec<Candidate>> = Vec::new();
    let mut kept: Vec<ManifestEntry> = Vec::new();
    for partition in &order {
        let group = groups.remove(partition).unwrap_or_default();
        // Files this partition will rewrite or could: those carrying deletes, and the
        // small ones.
        let rewritable = group
            .iter()
            .filter(|c| c.has_deletes() || (c.entry.file_size.max(0) as u64) < target)
            .count();
        let mut bin: Vec<Candidate> = Vec::new();
        let mut bin_bytes = 0u64;
        for c in group {
            let has_deletes = c.has_deletes();
            // A clean small file is worth rewriting only if there is another file to pack
            // it with. A file carrying deletes is always rewritten.
            let is_small = (c.entry.file_size.max(0) as u64) < target && rewritable >= 2;
            if !has_deletes && !is_small {
                kept.push(c.entry);
                continue;
            }
            let bytes = c.live_bytes();
            if !bin.is_empty() && bin_bytes + bytes > target {
                close_bin(&mut bin, &mut kept, &mut bins);
                bin_bytes = 0;
            }
            bin_bytes += bytes;
            bin.push(c);
        }
        close_bin(&mut bin, &mut kept, &mut bins);
    }

    // Every delete file goes: a position delete's rows are gone from the files rewritten, and
    // an equality delete reaches none of the files kept, nor any file written.
    let removed_deletes: Vec<ManifestEntry> = live
        .delete_files
        .iter()
        .chain(&live.equality)
        .cloned()
        .collect();
    if bins.is_empty() && removed_deletes.is_empty() {
        return Ok(CompactOutcome {
            data_files: Vec::new(),
            artifacts: None,
            summary: CompactSummary {
                data_files_kept: kept.len() as u64,
                ..CompactSummary::default()
            },
        });
    }

    let schema = arrow_schema_for(&ice_fields)?;
    let layout = Layout {
        ice_fields: &ice_fields,
        partition_fields: &partition_fields,
        schema: &schema,
        identity: identity_partitions(meta),
        names: &names,
        placement: &placement,
    };
    let mut written: Vec<PartitionDataFile> = Vec::new();
    let mut removed: Vec<ManifestEntry> = Vec::new();
    let mut summary = CompactSummary::default();
    // Every file this compaction starts writing, finished or not.
    let mut staged: Vec<String> = Vec::new();
    let built = (|| -> Result<MetadataArtifacts> {
        // Every file to rewrite, bin after bin, and where each sits in its bin.
        let inputs: Vec<(&str, Option<u64>)> = bins
            .iter()
            .flatten()
            .map(|c| {
                let size = u64::try_from(c.entry.file_size).ok();
                (c.entry.file_path.as_str(), size)
            })
            .collect();
        let at: Vec<(usize, usize)> = bins
            .iter()
            .enumerate()
            .flat_map(|(b, bin)| (0..bin.len()).map(move |k| (b, k)))
            .collect();
        let mut bin_writer: Option<BinWriter> = None;
        read_ahead(files, &inputs, &all_columns, READ_AHEAD_BYTES, |i, file| {
            let (b, k) = at[i];
            let bin = &bins[b];
            let w = bin_writer.get_or_insert_with(|| BinWriter::new(cx, &layout, bin));
            summary.equality_deletes_applied += w.copy(&bin[k], file, &mut staged)?;
            if k + 1 == bin.len() {
                let w = bin_writer.take().expect("a bin being written");
                summary.rows_rewritten += w.finish(&mut written, &mut staged)?;
            }
            Ok(())
        })?;
        let mut partitions: HashSet<Vec<PartVal>> = HashSet::new();
        for bin in bins {
            partitions.insert(bin[0].entry.partition.clone());
            for c in bin {
                summary.bytes_rewritten += c.entry.file_size.max(0) as u64;
                removed.push(c.entry);
            }
        }
        summary.partitions_compacted = partitions.len() as u64;
        build_replace_artifacts(&ReplaceBuild {
            base_location: cx.base_location,
            table: cx.table,
            ice_fields: &ice_fields,
            partition_fields: &partition_fields,
            added: &written,
            kept: &kept,
            removed: &removed,
            removed_deletes: &removed_deletes,
            timestamp_ms: crate::snapshot_timestamp_ms(),
        })
    })();
    let artifacts = match built {
        Ok(a) => a,
        Err(e) => {
            // Leave nothing behind that no snapshot will ever name.
            for key in &staged {
                let _ = std::fs::remove_file(cx.staging_dir.join(key));
            }
            return Err(e);
        }
    };

    summary.data_files_rewritten = removed.len() as u64;
    summary.data_files_written = written.len() as u64;
    summary.data_files_kept = kept.len() as u64;
    summary.bytes_written = written.iter().map(|f| f.size.max(0) as u64).sum();
    summary.delete_files_removed = removed_deletes.len() as u64;
    summary.position_deletes_applied = live
        .delete_files
        .iter()
        .map(|d| d.record_count.max(0) as u64)
        .sum();
    summary.equality_delete_files_removed = live.equality.len() as u64;
    summary.snapshot_id = Some(artifacts.snapshot_id);
    summary.version = Some(artifacts.version);
    Ok(CompactOutcome {
        data_files: written,
        artifacts: Some(artifacts),
        summary,
    })
}

/// The table's current layout: what a rewritten file is written as, and where a file's rows
/// take a column from.
struct Layout<'a> {
    ice_fields: &'a [IceField],
    partition_fields: &'a [PartitionField],
    schema: &'a SchemaRef,
    /// Each spec's identity partition fields ([`identity_partitions`]).
    identity: HashMap<(i32, i32), usize>,
    /// The names a file with no field ids holds each column by.
    names: &'a FileNames,
    /// The columns the equality deletes match on.
    placement: &'a Placement<'a>,
}

/// Copies the live rows of one bin's files, in order, into a new file of the table's
/// current schema. A bin whose rows were all deleted writes no file.
struct BinWriter<'c> {
    cx: &'c CompactContext<'c>,
    layout: &'c Layout<'c>,
    partition: Vec<PartVal>,
    writer: Option<(String, IcebergDataWriter)>,
    pending: Vec<RecordBatch>,
    pending_rows: usize,
}

impl<'c> BinWriter<'c> {
    fn new(cx: &'c CompactContext<'c>, layout: &'c Layout<'c>, bin: &[Candidate<'_>]) -> Self {
        BinWriter {
            cx,
            layout,
            partition: bin[0].entry.partition.clone(),
            writer: None,
            pending: Vec::new(),
            pending_rows: 0,
        }
    }

    /// Copy the live rows of `c`, read from `file`. The key of a file is pushed to `staged`
    /// before the file is created, so a failure at any point can remove it. Returns the rows
    /// an equality delete removed that no position delete had.
    fn copy<F: TableFiles>(
        &mut self,
        c: &Candidate<'_>,
        file: &mut AheadFile<'_, '_, F>,
        staged: &mut Vec<String>,
    ) -> Result<u64> {
        let path = c.entry.file_path.as_str();
        let schema = self.layout.schema;
        let columns = column_map(
            file.schema(),
            self.layout.ice_fields,
            self.layout.names,
            Some((&self.layout.identity, &c.entry)),
            path,
        )?;
        // Every column is read, so a column's place in a batch is its place in the file.
        let placed = match c.eq.is_empty() {
            true => Placed::default(),
            false => self
                .layout
                .placement
                .place(&c.eq, &c.entry, file.schema(), |r| r, path)?,
        };
        let mut pos: u64 = 0;
        let mut next_deleted = 0usize;
        let mut equality_deleted = 0u64;
        while let Some(group) = file.next_group()? {
            for batch in group {
                let batch = batch.map_err(|e| batch_err(path, e))?;
                let n = batch.num_rows();
                let eq_rows = c.eq.deleted_rows(n, |id| placed.column(&batch, id), path)?;
                let (batch, by_equality) =
                    drop_deleted(&batch, pos, &c.deleted, &mut next_deleted, &eq_rows)?;
                equality_deleted += by_equality;
                pos += n as u64;
                if batch.num_rows() == 0 {
                    continue;
                }
                let batch = conform(&batch, schema, &columns, path)?;
                self.pending_rows += batch.num_rows();
                self.pending.push(batch);
                if self.pending_rows >= self.cx.options.row_group_rows.max(1) {
                    self.flush(staged)?;
                }
            }
        }
        if pos != c.entry.record_count.max(0) as u64 {
            return Err(err(format!(
                "{path}: the manifest records {} rows but the file holds {pos}; \
                 refusing to rewrite it",
                c.entry.record_count
            )));
        }
        Ok(equality_deleted)
    }

    fn flush(&mut self, staged: &mut Vec<String>) -> Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let Layout {
            ice_fields,
            partition_fields,
            schema,
            ..
        } = *self.layout;
        let batch = concat_batches(schema, self.pending.iter()).map_err(err)?;
        self.pending.clear();
        self.pending_rows = 0;
        if self.writer.is_none() {
            let key = format!(
                "{}/{}.parquet",
                partition_dir(partition_fields, &self.partition),
                Uuid::new_v4()
            );
            let path = self.cx.staging_dir.join(&key);
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).map_err(err)?;
            }
            staged.push(key.clone());
            let w = IcebergDataWriter::create_with_fields(
                &path,
                schema.clone(),
                self.cx.options.compression,
                ice_fields.to_vec(),
            )?;
            self.writer = Some((key, w));
        }
        self.writer.as_mut().unwrap().1.write_batch(&batch)
    }

    /// Close the bin's file and record it in `out`. Returns the rows written.
    fn finish(mut self, out: &mut Vec<PartitionDataFile>, staged: &mut Vec<String>) -> Result<u64> {
        self.flush(staged)?;
        let Some((key, mut w)) = self.writer else {
            return Ok(0);
        };
        let rows = w.close()?;
        let size = std::fs::metadata(self.cx.staging_dir.join(&key))
            .map(|m| m.len())
            .unwrap_or(0) as i64;
        out.push(PartitionDataFile {
            data_key: key,
            partition: self.partition,
            rows,
            size,
            stats: w.column_stats(),
        });
        Ok(rows)
    }
}

/// Where a table field's values come from in one data file.
enum Source {
    /// The file's column, at this place.
    Column(usize),
    /// Its identity partition's value, which the file's manifest entry records, for every row.
    Value(PartVal),
    /// Null for every row: a column the file predates (added by a later, additive schema
    /// change).
    Null,
}

/// The table's identity partition fields ([`identity_partitions`]) and a data file's manifest
/// entry: where its partition values are.
type PartitionOf<'a> = (&'a HashMap<(i32, i32), usize>, &'a ManifestEntry);

/// For each table field, where a data file's rows take it from, in the order `check` places a
/// column an equality delete matches on ([`crate::columns`]): the column of that Iceberg
/// field-id; or, for a file that holds none, its identity partition's value (a migrated file
/// often leaves the column out), when `partition` gives the table's identity fields and the
/// file's entry; or, in a file written with no ids at all, the column `names` finds (the
/// table's name mapping's, or the current name); or nulls.
fn column_map(
    file_schema: &SchemaRef,
    ice_fields: &[IceField],
    names: &FileNames,
    partition: Option<PartitionOf<'_>>,
    path: &str,
) -> Result<Vec<Source>> {
    let by_ids = has_field_ids(file_schema);
    ice_fields
        .iter()
        .map(|f| {
            let found = locate(file_schema, f.id, &names.of_id(f.id));
            if let (true, Some(i)) = (by_ids, found) {
                return Ok(Source::Column(i));
            }
            let value = partition.and_then(|(identity, entry)| {
                identity
                    .get(&(entry.spec_id, f.id))
                    .and_then(|&k| entry.partition.get(k))
            });
            let source = match (value, found) {
                (Some(PartVal::Null), _) => Source::Null,
                (Some(v), _) => Source::Value(v.clone()),
                (None, Some(i)) => Source::Column(i),
                (None, None) => Source::Null,
            };
            if f.required && matches!(source, Source::Null) {
                return Err(err(match (value, found) {
                    (Some(_), None) => format!(
                        "{path}: its manifest entry records a null partition value for the \
                         required field `{}`, and the file has no column of it",
                        f.name
                    ),
                    // A file with no ids: the value its partition records is read over the
                    // column of the field's name, as Iceberg's readers read it.
                    (Some(_), Some(_)) => format!(
                        "{path}: its manifest entry records a null partition value for the \
                         required field `{}`, which is read over the file's column of its name",
                        f.name
                    ),
                    (None, _) => {
                        format!("{path}: has no column for the required field `{}`", f.name)
                    }
                }));
            }
            Ok(source)
        })
        .collect()
}

/// Drop the rows of `batch` (which starts at file position `start`) that `deleted` names, and
/// those at the offsets `also` names (an equality delete's, ascending). `deleted` is sorted;
/// `next` is a cursor into it, advanced across a file's batches. Returns the batch, and how
/// many rows `also` dropped that `deleted` did not.
fn drop_deleted(
    batch: &RecordBatch,
    start: u64,
    deleted: &[u64],
    next: &mut usize,
    also: &[usize],
) -> Result<(RecordBatch, u64)> {
    let end = start + batch.num_rows() as u64;
    while *next < deleted.len() && deleted[*next] < start {
        *next += 1;
    }
    let first = *next;
    while *next < deleted.len() && deleted[*next] < end {
        *next += 1;
    }
    let positions = &deleted[first..*next];
    if positions.is_empty() && also.is_empty() {
        return Ok((batch.clone(), 0));
    }
    let mut keep = vec![true; batch.num_rows()];
    for &p in positions {
        keep[(p - start) as usize] = false;
    }
    let mut by_also = 0u64;
    for &r in also {
        let Some(k) = keep.get_mut(r) else {
            return Err(err(format!(
                "an equality delete named row {r} of a batch of {} rows",
                batch.num_rows()
            )));
        };
        if std::mem::replace(k, false) {
            by_also += 1;
        }
    }
    let kept = filter_record_batch(batch, &BooleanArray::from(keep)).map_err(err)?;
    Ok((kept, by_also))
}

/// Whether a file's column of type `from` reads as the table's `to`: a type promotion Iceberg
/// allows (`int` to `long`, `float` to `double`), or a timestamp in UTC the file's reader
/// labels another way. A `timestamptz` holds instants, so its zone is only a label: the file
/// written labels it UTC, as the table's type says, and no value changes.
pub(crate) fn promotable(from: &DataType, to: &DataType) -> bool {
    matches!(
        (from, to),
        (DataType::Int32, DataType::Int64)
            | (DataType::Float32, DataType::Float64)
            | (
                DataType::Timestamp(TimeUnit::Microsecond, Some(_)),
                DataType::Timestamp(TimeUnit::Microsecond, Some(_)),
            )
    )
}

/// A partition value as a column of `rows` rows, of the table's type `dt`. `None` for a value
/// that is not of that type.
fn repeated(v: &PartVal, dt: &DataType, rows: usize) -> Option<ArrayRef> {
    use std::sync::Arc;
    Some(match (dt, v) {
        (DataType::Boolean, PartVal::Bool(b)) => Arc::new(BooleanArray::from(vec![*b; rows])),
        (DataType::Int32, PartVal::Int(n)) => Arc::new(Int32Array::from(vec![*n; rows])),
        (DataType::Int64, PartVal::Long(n)) => Arc::new(Int64Array::from(vec![*n; rows])),
        // A partition on a column since promoted from `int`, or from `float`.
        (DataType::Int64, PartVal::Int(n)) => Arc::new(Int64Array::from(vec![*n as i64; rows])),
        (DataType::Float32, PartVal::Float(f)) => Arc::new(Float32Array::from(vec![*f; rows])),
        (DataType::Float64, PartVal::Double(d)) => Arc::new(Float64Array::from(vec![*d; rows])),
        (DataType::Float64, PartVal::Float(f)) => {
            Arc::new(Float64Array::from(vec![*f as f64; rows]))
        }
        (DataType::Utf8, PartVal::Str(s)) => Arc::new(StringArray::from(vec![s.as_str(); rows])),
        (DataType::Date32, PartVal::Int(d)) => Arc::new(Date32Array::from(vec![*d; rows])),
        (DataType::Timestamp(TimeUnit::Microsecond, tz), PartVal::Long(us)) => {
            Arc::new(TimestampMicrosecondArray::from(vec![*us; rows]).with_timezone_opt(tz.clone()))
        }
        _ => return None,
    })
}

/// A file's batch, laid out as the table's current schema: columns in schema order, a
/// column the file holds no id of filled with its partition's value or with nulls, and a
/// column of a type since promoted read as the type it was promoted to.
fn conform(
    batch: &RecordBatch,
    schema: &SchemaRef,
    columns: &[Source],
    path: &str,
) -> Result<RecordBatch> {
    let arrays: Vec<ArrayRef> = schema
        .fields()
        .iter()
        .zip(columns)
        .map(|(field, from)| match from {
            Source::Column(i) => {
                let a = batch.column(*i);
                if a.data_type() == field.data_type() {
                    return Ok(a.clone());
                }
                if promotable(a.data_type(), field.data_type()) {
                    return arrow_cast::cast(a, field.data_type()).map_err(err);
                }
                Err(err(format!(
                    "{path}: column `{}` is stored as {:?}, but the table says {:?}",
                    field.name(),
                    a.data_type(),
                    field.data_type()
                )))
            }
            Source::Value(v) => repeated(v, field.data_type(), batch.num_rows()).ok_or_else(|| {
                err(format!(
                    "{path}: the partition value {v:?} its manifest records for column `{}` \
                     is not a {:?}",
                    field.name(),
                    field.data_type()
                ))
            }),
            Source::Null => Ok(new_null_array(field.data_type(), batch.num_rows())),
        })
        .collect::<Result<_>>()?;
    RecordBatch::try_new(schema.clone(), arrays).map_err(err)
}

/// The live rows of the snapshot `manifests` list (a table's current one), a batch at a time,
/// each laid out as the table's current schema: position deletes applied, a column a file
/// predates read as nulls. For a reader that compares the rows, as `sync verify` does; read
/// through `files` (local, or an object store), with compaction's read-ahead. Returns the
/// schema the batches have.
pub fn for_each_live_batch<F: TableFiles>(
    files: &F,
    metadata: &serde_json::Value,
    manifests: &[ManifestFileEntry],
    each: impl FnMut(RecordBatch) -> Result<()>,
) -> Result<SchemaRef> {
    for_each_live_batch_where(files, metadata, manifests, |_| true, each)
}

/// [`for_each_live_batch`] of only the data files `keep` takes, by their manifest entries: a
/// reader that wants some partitions, or rows past some bound, skips the files whose
/// partition values or column bounds (`lower_bounds`, `upper_bounds`) rule them out, without
/// opening them. A file it keeps is read whole: `keep` prunes files, not rows.
pub fn for_each_live_batch_where<F: TableFiles>(
    files: &F,
    metadata: &serde_json::Value,
    manifests: &[ManifestFileEntry],
    keep: impl Fn(&ManifestEntry) -> bool,
    mut each: impl FnMut(RecordBatch) -> Result<()>,
) -> Result<SchemaRef> {
    let ice_fields = table_fields(metadata)?;
    let schema = arrow_schema_for(&ice_fields)?;
    let identity = identity_partitions(metadata);
    let names = FileNames::of(metadata, &ice_fields)?;
    let live = crate::merge::live_files_of(files, manifests)?;
    let mut deletes = live.deletes;
    let entries: Vec<(ManifestEntry, Vec<u64>)> = live
        .data
        .into_iter()
        .filter(|e| keep(e))
        .map(|e| {
            let deleted = deletes.remove(&e.file_path).unwrap_or_default();
            (e, deleted)
        })
        .collect();
    let inputs: Vec<(&str, Option<u64>)> = entries
        .iter()
        .map(|(e, _)| (e.file_path.as_str(), u64::try_from(e.file_size).ok()))
        .collect();
    read_ahead(files, &inputs, &all_columns, READ_AHEAD_BYTES, |i, file| {
        let (entry, deleted) = &entries[i];
        let path = entry.file_path.as_str();
        let columns = column_map(
            file.schema(),
            &ice_fields,
            &names,
            Some((&identity, entry)),
            path,
        )?;
        let (mut pos, mut next) = (0u64, 0usize);
        while let Some(group) = file.next_group()? {
            for batch in group {
                let batch = batch.map_err(|e| batch_err(path, e))?;
                let n = batch.num_rows();
                let (batch, _) = drop_deleted(&batch, pos, deleted, &mut next, &[])?;
                pos += n as u64;
                if batch.num_rows() > 0 {
                    each(conform(&batch, &schema, &columns, path)?)?;
                }
            }
        }
        Ok(())
    })?;
    Ok(schema)
}

/// [`for_each_live_batch`] of a local table's current snapshot.
pub fn for_each_live_batch_local(
    table_dir: impl AsRef<Path>,
    each: impl FnMut(RecordBatch) -> Result<()>,
) -> Result<SchemaRef> {
    let dir = table_dir.as_ref();
    let current = crate::load_current_local(dir)?;
    let files = crate::LocalTableFiles::new(dir, crate::Anchors::of(&current.metadata));
    for_each_live_batch(&files, &current.metadata, &current.manifests, each)
}

/// Inputs for the `replace` snapshot's metadata.
struct ReplaceBuild<'a> {
    base_location: &'a str,
    table: &'a PriorTable,
    ice_fields: &'a [IceField],
    partition_fields: &'a [PartitionField],
    added: &'a [PartitionDataFile],
    kept: &'a [ManifestEntry],
    removed: &'a [ManifestEntry],
    removed_deletes: &'a [ManifestEntry],
    timestamp_ms: i64,
}

/// Build the manifests, manifest list and metadata of a `replace` snapshot. Its manifest
/// list holds one data manifest (and a delete manifest recording the delete files it
/// removes); no earlier manifest is carried.
fn build_replace_artifacts(b: &ReplaceBuild) -> Result<MetadataArtifacts> {
    let meta = &b.table.metadata;
    let snapshot_id = snapshot_id_from_uuid(&Uuid::new_v4());
    let seq = last_sequence_number(meta)? + 1;
    let schema_json = metadata::schema_json(b.ice_fields).to_string();

    let added: Vec<DataFileMeta> = b
        .added
        .iter()
        .map(|f| DataFileMeta {
            path: join_location(b.base_location, &f.data_key),
            partition: f.partition.clone(),
            record_count: f.rows as i64,
            file_size: f.size,
            value_counts: f.stats.value_counts.clone(),
            null_counts: f.stats.null_counts.clone(),
            lower_bounds: f.stats.lower_bounds.clone(),
            upper_bounds: f.stats.upper_bounds.clone(),
        })
        .collect();
    let kept: Vec<DataFileMeta> = b.kept.iter().map(ManifestEntry::file_meta).collect();
    let removed: Vec<DataFileMeta> = b.removed.iter().map(ManifestEntry::file_meta).collect();
    let mut entries: Vec<EntryOut> = Vec::new();
    entries.extend(
        b.kept
            .iter()
            .zip(&kept)
            .map(|(e, f)| e.carried(EntryStatus::Existing, f, snapshot_id)),
    );
    entries.extend(added.iter().map(|file| EntryOut {
        status: EntryStatus::Added,
        snapshot_id,
        sequence_number: None,
        file_sequence_number: None,
        file,
        format: "PARQUET",
        content: 0,
        equality_ids: &[],
    }));
    entries.extend(
        b.removed
            .iter()
            .zip(&removed)
            .map(|(e, f)| e.carried(EntryStatus::Deleted, f, snapshot_id)),
    );
    let manifest_bytes = avro::write_manifest_entries(
        &entries,
        b.partition_fields,
        &schema_json,
        ManifestContent::Data,
        *Uuid::new_v4().as_bytes(),
    )?;
    let manifest_key = format!("metadata/{}-m0.avro", Uuid::new_v4());

    let rows = |es: &[ManifestEntry]| -> i64 { es.iter().map(|e| e.record_count).sum() };
    let added_rows: i64 = b.added.iter().map(|f| f.rows as i64).sum();
    // The smallest data sequence number among the manifest's live files.
    let min_seq = b
        .kept
        .iter()
        .filter_map(|e| e.sequence_number)
        .chain(std::iter::once(seq))
        .min()
        .unwrap_or(seq);
    let mut manifests = vec![ManifestFileEntry {
        path: join_location(b.base_location, &manifest_key),
        length: manifest_bytes.len() as i64,
        partition_spec_id: 0,
        content: ManifestContent::Data.id(),
        sequence_number: seq,
        min_sequence_number: min_seq,
        added_snapshot_id: snapshot_id,
        added_files: b.added.len() as i32,
        existing_files: b.kept.len() as i32,
        deleted_files: b.removed.len() as i32,
        added_rows,
        existing_rows: rows(b.kept),
        deleted_rows: rows(b.removed),
        partitions: None,
    }];

    let delete_manifest = if b.removed_deletes.is_empty() {
        None
    } else {
        let metas: Vec<DataFileMeta> = b
            .removed_deletes
            .iter()
            .map(ManifestEntry::file_meta)
            .collect();
        let entries: Vec<EntryOut> = b
            .removed_deletes
            .iter()
            .zip(&metas)
            .map(|(e, f)| e.carried(EntryStatus::Deleted, f, snapshot_id))
            .collect();
        let bytes = avro::write_manifest_entries(
            &entries,
            b.partition_fields,
            &schema_json,
            ManifestContent::PositionDeletes,
            *Uuid::new_v4().as_bytes(),
        )?;
        let key = format!("metadata/{}-m1.avro", Uuid::new_v4());
        manifests.push(ManifestFileEntry {
            path: join_location(b.base_location, &key),
            length: bytes.len() as i64,
            partition_spec_id: 0,
            content: ManifestContent::PositionDeletes.id(),
            sequence_number: seq,
            min_sequence_number: seq,
            added_snapshot_id: snapshot_id,
            added_files: 0,
            existing_files: 0,
            deleted_files: b.removed_deletes.len() as i32,
            added_rows: 0,
            existing_rows: 0,
            deleted_rows: rows(b.removed_deletes),
            partitions: None,
        });
        Some((key, bytes))
    };

    let manifest_list_bytes = avro::write_manifest_list(&manifests, *Uuid::new_v4().as_bytes());
    let manifest_list_key = format!("metadata/snap-{snapshot_id}-1-{}.avro", Uuid::new_v4());
    let manifest_list_uri = join_location(b.base_location, &manifest_list_key);

    // The delete files removed: position deletes (content 1), and another engine's equality
    // deletes (content 2).
    let removed_of = |content: i32| -> (i64, i64) {
        let of = b.removed_deletes.iter().filter(|e| e.content == content);
        (of.clone().count() as i64, of.map(|e| e.record_count).sum())
    };
    let (removed_position_files, removed_positions) = removed_of(1);
    let (removed_equality_files, removed_equality_rows) = removed_of(2);
    let counts = SnapshotCounts {
        added_data_files: b.added.len() as i64,
        added_records: added_rows,
        removed_data_files: b.removed.len() as i64,
        removed_records: rows(b.removed),
        removed_delete_files: removed_position_files,
        removed_position_deletes: removed_positions,
        removed_equality_delete_files: removed_equality_files,
        removed_equality_deletes: removed_equality_rows,
        total_data_files: (b.kept.len() + b.added.len()) as i64,
        total_records: rows(b.kept) + added_rows,
        total_delete_files: 0,
        total_position_deletes: 0,
        replace: true,
        ..SnapshotCounts::default()
    };
    let version = b.table.version + 1;
    let metadata_value = metadata::append_snapshot(&AppendInput {
        prior: meta,
        base_location: b.base_location,
        prior_version: b.table.version,
        snapshot_id,
        sequence_number: seq,
        timestamp_ms: b.timestamp_ms,
        manifest_list_path: &manifest_list_uri,
        counts,
        schema_fields: b.ice_fields,
        tags: &metadata::SnapshotTags::default(),
    })?;
    let metadata_bytes = serde_json::to_vec_pretty(&metadata_value).map_err(err)?;

    Ok(MetadataArtifacts {
        manifest_key,
        manifest_bytes,
        manifest_list_key,
        manifest_list_bytes,
        metadata_key: format!("metadata/v{version}.metadata.json"),
        metadata_bytes,
        version_hint_key: "metadata/version-hint.text".to_string(),
        version_hint_bytes: version.to_string().into_bytes(),
        delete_manifest,
        snapshot_id,
        version,
    })
}

/// The staged path of each file a compaction wrote, for the caller to persist.
pub fn staged_paths(staging_dir: &Path, files: &[PartitionDataFile]) -> Vec<(String, PathBuf)> {
    files
        .iter()
        .map(|f| (f.data_key.clone(), staging_dir.join(&f.data_key)))
        .collect()
}

#[cfg(test)]
mod tests {
    use std::ops::Range;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use arrow_array::{Array, Int64Array};
    use arrow_schema::{DataType, Field, Schema};

    use crate::merge::live_files;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use shapeshift_core::Sink;

    use super::*;

    /// A local table read `readers` files at a time. Each fetch takes a moment, as an object
    /// store's does, so fetches that can overlap do; the most fetches of the `data` files in
    /// flight at once is counted (the delete files are read in parallel before them). Until two
    /// data-file fetches have overlapped once, one waits up to 20 ms for company.
    struct Slow<'a> {
        inner: &'a crate::LocalTableFiles,
        readers: usize,
        data: &'a HashSet<String>,
        now: AtomicUsize,
        max: AtomicUsize,
    }

    impl TableFiles for Slow<'_> {
        fn read(&self, path: &str) -> Result<Vec<u8>> {
            self.inner.read(path)
        }
        fn size(&self, path: &str) -> Result<u64> {
            self.inner.size(path)
        }
        fn read_ranges(&self, path: &str, ranges: &[Range<u64>]) -> Result<Vec<bytes::Bytes>> {
            let data = self.data.contains(path);
            if data {
                let n = self.now.fetch_add(1, Ordering::SeqCst) + 1;
                self.max.fetch_max(n, Ordering::SeqCst);
                let until = std::time::Instant::now() + std::time::Duration::from_millis(20);
                while self.max.load(Ordering::SeqCst) < 2 && std::time::Instant::now() < until {
                    std::thread::sleep(std::time::Duration::from_micros(100));
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(2));
            let got = self.inner.read_ranges(path, ranges);
            if data {
                self.now.fetch_sub(1, Ordering::SeqCst);
            }
            got
        }
        fn readers(&self) -> usize {
            self.readers
        }
    }

    #[test]
    fn a_compaction_writes_the_same_files_however_many_readers_read_ahead() {
        let dir = std::env::temp_dir().join(format!("ss-compact-ahead-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("v", DataType::Int64, true),
        ]));
        // Twelve merges of overlapping keys: twelve data files, eleven delete files. The
        // first is big enough that its row groups are fetched past the footer's read.
        for round in 0..12i64 {
            let n = if round == 0 { 30_000 } else { 400 };
            let ids: Vec<i64> = (0..n).map(|i| (i * 7 + round * 131) % 30_000).collect();
            let vs = vec![round; ids.len()];
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(Int64Array::from(vs)),
                ],
            )
            .unwrap();
            let mut sink = crate::IcebergSink::create_merge(
                &dir,
                schema.clone(),
                Compression::Snappy,
                &[],
                &["id".to_string()],
            )
            .unwrap();
            sink.write_batch(&batch).unwrap();
            sink.finish().unwrap();
        }

        let table = crate::load_current_local(&dir).unwrap();
        let location = table.metadata["location"].as_str().unwrap().to_string();
        let local = crate::LocalTableFiles::new(&dir, crate::Anchors::of(&table.metadata));
        let data: HashSet<String> = live_files(&local, &table)
            .unwrap()
            .data
            .into_iter()
            .map(|e| e.file_path)
            .collect();
        assert_eq!(data.len(), 12);
        // Packing everything into one file, and a target small enough for many bins.
        for target in [DEFAULT_TARGET_FILE_SIZE, 8 * 1024] {
            let run = |readers: usize| {
                let staging = dir.join(format!("staging-{target}-{readers}"));
                let options = CompactOptions {
                    target_file_size: target,
                    ..CompactOptions::default()
                };
                let cx = CompactContext {
                    staging_dir: &staging,
                    base_location: &location,
                    table: &table,
                    options: &options,
                };
                let files = Slow {
                    inner: &local,
                    readers,
                    data: &data,
                    now: AtomicUsize::new(0),
                    max: AtomicUsize::new(0),
                };
                let out = compact(&cx, &files).unwrap();
                // Every file written, its partition and its rows in order.
                let written: Vec<(String, Vec<(i64, i64)>)> = out
                    .data_files
                    .iter()
                    .map(|f| {
                        let file = std::fs::File::open(staging.join(&f.data_key)).unwrap();
                        let mut rows = Vec::new();
                        for b in ParquetRecordBatchReaderBuilder::try_new(file)
                            .unwrap()
                            .build()
                            .unwrap()
                        {
                            let b = b.unwrap();
                            let col = |i: usize| {
                                b.column(i)
                                    .as_any()
                                    .downcast_ref::<Int64Array>()
                                    .unwrap()
                                    .clone()
                            };
                            let (ids, vs) = (col(0), col(1));
                            rows.extend((0..b.num_rows()).map(|r| (ids.value(r), vs.value(r))));
                        }
                        (format!("{:?}", f.partition), rows)
                    })
                    .collect();
                let mut summary = out.summary;
                summary.snapshot_id = None; // random per run
                std::fs::remove_dir_all(&staging).ok();
                // How many readers ran (`SHAPESHIFT_READERS` can say otherwise).
                let ran = crate::files::readers_for(&files);
                ((summary, written), files.max.load(Ordering::SeqCst), ran)
            };
            let (one, ..) = run(1);
            assert_eq!(one.0.data_files_rewritten, 12, "target {target}");
            assert_eq!(one.0.delete_files_removed, 11);
            assert_eq!(one.0.rows_rewritten, 30_000);
            if target < DEFAULT_TARGET_FILE_SIZE {
                assert!(one.1.len() > 2, "{} files written", one.1.len());
            } else {
                assert_eq!(one.1.len(), 1);
            }
            for readers in [2, 3, 8, 64] {
                let (got, max, ran) = run(readers);
                assert_eq!(got, one, "target {target}, {readers} readers");
                assert!(max <= ran, "{max} data-file reads in flight, {ran} readers");
                if ran > 1 {
                    assert!(
                        max > 1,
                        "{ran} readers, but the data files' reads never overlapped"
                    );
                }
            }
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A data file's manifest entry, of spec 0, in `partition`.
    fn entry_in(partition: Vec<PartVal>) -> ManifestEntry {
        ManifestEntry {
            status: 1,
            snapshot_id: Some(1),
            sequence_number: Some(1),
            file_sequence_number: Some(1),
            content: 0,
            file_path: "/t/data/f.parquet".into(),
            file_format: "PARQUET".into(),
            partition,
            spec_id: 0,
            record_count: 2,
            file_size: 10,
            value_counts: vec![],
            null_counts: vec![],
            lower_bounds: vec![],
            upper_bounds: vec![],
            equality_ids: vec![],
        }
    }

    fn with_id(name: &str, ty: DataType, id: i32) -> Field {
        Field::new(name, ty, true).with_metadata(
            [("PARQUET:field_id".to_string(), id.to_string())]
                .into_iter()
                .collect(),
        )
    }

    #[test]
    fn a_file_that_left_out_its_partition_column_is_rewritten_with_the_partition_value() {
        // Partitioned by identity(region): a migrated file holds `sku` and `qty` only (an
        // int column of the table, and of the file), and its entry records region = EU.
        let ice = |id, name: &str, ty: &str, required| IceField {
            id,
            name: name.into(),
            iceberg_type: ty.into(),
            required,
        };
        let fields = vec![
            ice(1, "sku", "string", true),
            ice(2, "region", "string", true),
            ice(3, "qty", "int", false),
        ];
        let names = FileNames::new(None, &fields);
        let file = Arc::new(Schema::new(vec![
            with_id("sku", DataType::Utf8, 1),
            with_id("qty", DataType::Int32, 3),
        ]));
        let identity: HashMap<(i32, i32), usize> = [((0, 2), 0)].into_iter().collect();
        let entry = entry_in(vec![PartVal::Str("EU".into())]);
        let columns = column_map(&file, &fields, &names, Some((&identity, &entry)), "f").unwrap();
        assert!(matches!(
            columns.as_slice(),
            [Source::Column(0), Source::Value(PartVal::Str(r)), Source::Column(1)] if r == "EU"
        ));
        let batch = RecordBatch::try_new(
            file.clone(),
            vec![
                Arc::new(StringArray::from(vec!["a", "f"])),
                Arc::new(Int32Array::from(vec![1, 3])),
            ],
        )
        .unwrap();
        let schema = arrow_schema_for(&fields).unwrap();
        let out = conform(&batch, &schema, &columns, "f").unwrap();
        let region = out
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!((region.value(0), region.value(1)), ("EU", "EU"));
        assert_eq!(out.column(2).data_type(), &DataType::Int32);

        // Without the partition (as before), the required column has nothing to come from.
        let err = column_map(&file, &fields, &names, None, "f").err().unwrap();
        assert!(err.to_string().contains("`region`"), "{err}");
        // A null partition value is a null column.
        let entry = entry_in(vec![PartVal::Null]);
        let optional: Vec<IceField> = fields
            .iter()
            .map(|f| IceField {
                required: false,
                ..f.clone()
            })
            .collect();
        let columns = column_map(&file, &optional, &names, Some((&identity, &entry)), "f").unwrap();
        assert!(matches!(columns[1], Source::Null));
        // Of a required field, it is refused as what it is.
        let err = column_map(&file, &fields, &names, Some((&identity, &entry)), "f")
            .err()
            .unwrap();
        assert!(
            err.to_string()
                .contains("records a null partition value for the required field `region`"),
            "{err}"
        );
        // A file that holds the column by its id keeps its own values.
        let whole = Arc::new(Schema::new(vec![
            with_id("sku", DataType::Utf8, 1),
            with_id("region", DataType::Utf8, 2),
            with_id("qty", DataType::Int32, 3),
        ]));
        let columns = column_map(&whole, &fields, &names, Some((&identity, &entry)), "f").unwrap();
        assert!(matches!(columns[1], Source::Column(1)));
        // A file with no ids that holds a column of the field's name: the value its partition
        // records is read over it, as Iceberg's readers read it, a null one included.
        let bare = Arc::new(Schema::new(vec![
            Field::new("sku", DataType::Utf8, true),
            Field::new("region", DataType::Utf8, true),
            Field::new("qty", DataType::Int32, true),
        ]));
        let eu = entry_in(vec![PartVal::Str("EU".into())]);
        let columns = column_map(&bare, &fields, &names, Some((&identity, &eu)), "f").unwrap();
        assert!(matches!(
            columns.as_slice(),
            [Source::Column(0), Source::Value(PartVal::Str(r)), Source::Column(2)] if r == "EU"
        ));
        let columns = column_map(&bare, &optional, &names, Some((&identity, &entry)), "f").unwrap();
        assert!(matches!(columns[1], Source::Null));
        let err = column_map(&bare, &fields, &names, Some((&identity, &entry)), "f")
            .err()
            .unwrap()
            .to_string();
        assert!(
            err.contains("null partition value for the required field `region`")
                && err.contains("read over the file's column of its name"),
            "{err}"
        );
        // A column of the same name and another id is another column (one dropped, and
        // added again): not the field's.
        let other = Arc::new(Schema::new(vec![
            with_id("sku", DataType::Utf8, 1),
            with_id("region", DataType::Utf8, 9),
            with_id("qty", DataType::Int32, 3),
        ]));
        let columns = column_map(&other, &optional, &names, None, "f").unwrap();
        assert!(matches!(columns[1], Source::Null));
    }

    #[test]
    fn a_file_with_no_ids_is_read_by_the_name_mapping_after_its_partition_values() {
        // A file imported from Hive, with no field ids: `quantity` was renamed `qty` after the
        // import, which the name mapping records; `region` is the partition's, though the
        // file holds a column of that name too.
        let ice = |id, name: &str, ty: &str| IceField {
            id,
            name: name.into(),
            iceberg_type: ty.into(),
            required: false,
        };
        let fields = vec![
            ice(1, "sku", "string"),
            ice(2, "region", "string"),
            ice(3, "qty", "int"),
        ];
        let mapping: HashMap<i32, Vec<String>> = [
            (1, vec!["sku".to_string()]),
            (2, vec!["region".to_string()]),
            (3, vec!["quantity".to_string(), "qty".to_string()]),
        ]
        .into_iter()
        .collect();
        let names = FileNames::new(Some(mapping), &fields);
        let file = Arc::new(Schema::new(vec![
            Field::new("region", DataType::Utf8, true),
            Field::new("sku", DataType::Utf8, true),
            Field::new("quantity", DataType::Int32, true),
        ]));
        let identity: HashMap<(i32, i32), usize> = [((0, 2), 0)].into_iter().collect();
        let entry = entry_in(vec![PartVal::Str("EU".into())]);
        let columns = column_map(&file, &fields, &names, Some((&identity, &entry)), "f").unwrap();
        assert!(matches!(
            columns.as_slice(),
            [Source::Column(1), Source::Value(PartVal::Str(r)), Source::Column(2)] if r == "EU"
        ));
        // With no mapping, a file with no ids is read by the current names: `qty` is not
        // there.
        let names = FileNames::new(None, &fields);
        let columns = column_map(&file, &fields, &names, None, "f").unwrap();
        assert!(matches!(
            columns.as_slice(),
            [Source::Column(1), Source::Column(0), Source::Null]
        ));
    }

    #[test]
    fn a_column_of_a_promoted_type_is_read_as_the_type_it_was_promoted_to() {
        // `n` was an int and is a long now; `w` a float and a double now; `at` a timestamp in
        // UTC its reader labels "+00:00".
        let ice = |id, name: &str, ty: &str| IceField {
            id,
            name: name.into(),
            iceberg_type: ty.into(),
            required: false,
        };
        let fields = vec![
            ice(1, "n", "long"),
            ice(2, "w", "double"),
            ice(3, "at", "timestamptz"),
        ];
        let names = FileNames::new(None, &fields);
        let file = Arc::new(Schema::new(vec![
            with_id("n", DataType::Int32, 1),
            with_id("w", DataType::Float32, 2),
            with_id(
                "at",
                DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
                3,
            ),
        ]));
        let batch = RecordBatch::try_new(
            file.clone(),
            vec![
                Arc::new(Int32Array::from(vec![Some(7), None])),
                Arc::new(Float32Array::from(vec![1.5, 2.0])),
                Arc::new(TimestampMicrosecondArray::from(vec![5, 6]).with_timezone("+00:00")),
            ],
        )
        .unwrap();
        let schema = arrow_schema_for(&fields).unwrap();
        let columns = column_map(&file, &fields, &names, None, "f").unwrap();
        let out = conform(&batch, &schema, &columns, "f").unwrap();
        let n = out.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!((n.value(0), n.is_null(1)), (7, true));
        let w = out
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!((w.value(0), w.value(1)), (1.5, 2.0));
        assert_eq!(out.schema(), schema);

        // A change Iceberg does not allow is refused by name.
        let fields = vec![ice(1, "n", "string")];
        let names = FileNames::new(None, &fields);
        let file = Arc::new(Schema::new(vec![with_id("n", DataType::Int32, 1)]));
        let batch =
            RecordBatch::try_new(file.clone(), vec![Arc::new(Int32Array::from(vec![1]))]).unwrap();
        let columns = column_map(&file, &fields, &names, None, "f").unwrap();
        let err = conform(&batch, &arrow_schema_for(&fields).unwrap(), &columns, "f")
            .err()
            .unwrap();
        assert!(
            err.to_string().contains("column `n` is stored as Int32"),
            "{err}"
        );
    }

    #[test]
    fn equality_deleted_rows_drop_with_the_position_deleted_ones_and_are_counted_apart() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let batch = |from: i64| {
            RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from(
                    (from..from + 4).collect::<Vec<_>>(),
                ))],
            )
            .unwrap()
        };
        let values = |b: &RecordBatch| -> Vec<i64> {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        };
        // Positions 1 and 5 deleted; the equality deletes take offsets 1 and 3 of the first
        // batch (1 already gone) and 0 of the second.
        let deleted = [1u64, 5];
        let mut next = 0;
        let (out, by_eq) = drop_deleted(&batch(0), 0, &deleted, &mut next, &[1, 3]).unwrap();
        assert_eq!((values(&out), by_eq), (vec![0, 2], 1));
        let (out, by_eq) = drop_deleted(&batch(4), 4, &deleted, &mut next, &[0]).unwrap();
        assert_eq!((values(&out), by_eq), (vec![6, 7], 1));
        // Neither: the batch as it was.
        let (out, by_eq) = drop_deleted(&batch(8), 8, &deleted, &mut next, &[]).unwrap();
        assert_eq!((values(&out), by_eq), (vec![8, 9, 10, 11], 0));
    }
}
