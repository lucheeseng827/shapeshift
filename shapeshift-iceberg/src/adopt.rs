//! Adoption: a table made from a rebuild beside it, in one snapshot (a resync, SPEC §5c).
//!
//! A synced table whose changes have a hole is rebuilt beside itself, under its own location,
//! by the ordinary sync step (a new seed and the same feed). Once the rebuild is level, this
//! commits to the table **one** `overwrite` snapshot: every live file of the table removed,
//! every live file of the rebuild added, and the rebuild's state made the table's. Its readers
//! see the old rows up to that snapshot and the rebuilt rows from it, and none of them stops.
//!
//! - **Every part of the state is recorded on the snapshot itself**: the feed's position, the
//!   sync's seed and state (the summary keys carried forward), the changes' order and format,
//!   and the tombstones (the rebuild's, written again as a file of the table's and stamped with
//!   this snapshot; or none, said so). A later step walks back to the nearest snapshot that
//!   records each, and stops here: nothing comes from the table's history with its hole.
//! - **Files keep their content and their paths.** They are added with this snapshot's
//!   sequence number: a position delete names the data file it applies to, so it cannot reach a
//!   file written after it. A table carrying an equality delete is refused, as by every merge.
//! - **Refused**: a rebuild outside the table's `resync/` (its files would not be the table's
//!   to delete), one whose schema or partitioning differs from the table's (its files would be
//!   read as other columns), and a table whose history records a source or sync key the
//!   rebuild does not (it would come back from the history the adoption replaces).
//! - **Guarded** as every commit is: another writer's commit meanwhile makes it fail (exit 75),
//!   to be run again. Once the snapshot is committed, the files the rebuild's own metadata names
//!   (any of its snapshots) and that no snapshot of the table names are deleted, and its
//!   metadata removed (its marker last): the files adopted are now the table's, and nothing of
//!   the rebuild's is left that no table names. Nothing is deleted by walking a directory, and
//!   no file the table names is ever deleted.
//! - **One at a time**: an adoption holds a lock in the rebuild (`metadata/adoption.lock`, made
//!   only where there is none) while it runs, so a second adoption of the rebuild is refused,
//!   begun again or not. Its marker (`metadata/adoption.json`) is made before the rebuild's
//!   state is read, and every commit to a table with a marker is refused (at the commit, as a
//!   step starting is by `sync --into`). It then claims the rebuild, publishing its next
//!   version (the same state) with the create-if-absent every commit uses: a step that read
//!   the rebuild before the marker and commits after it finds that version taken and lands
//!   nothing, and one that published first makes the adoption a conflict (exit 75). What the
//!   adoption read is what it adopts. A refused adoption leaves its claim (a version like any,
//!   continuing from the one before), so nothing is unpublished.
//! - **What it writes into the table before its commit** (its tombstone file) is under a name
//!   it makes fresh, where there is none, so what a run writes, or undoes, is a file it made;
//!   never one a marker names (a marker is a file anyone with the rebuild can write).
//! - **Run again**, it is told by that marker whether an earlier adoption landed: its snapshot
//!   in the table's history means only the clean-up is left, which is finished; the table not
//!   moved since means it did not, and it is begun again as the same snapshot; anything else is
//!   refused, since it cannot be told. A commit that fails and whose outcome cannot be read
//!   back keeps the marker and what it wrote, for that run.
//! - **Where**: a rebuild is under the table's `resync/` (`<table>/resync/<name>`), never
//!   elsewhere in the table.
//!
//! Whether the rebuild is level, and of the same feed and seed, is the caller's to check (the
//! `sync adopt` command), through [`adopt_local_checked`]: this module knows tables, not syncs.
//! The check is run on the state the adoption reads, once its marker is made.

use std::path::Path;

use uuid::Uuid;

use shapeshift_core::{Result, ShapeError};

use crate::anchor::Anchors;
use crate::avro::{
    self, read_manifest_entries, read_manifest_list, DataFileMeta, EntryOut, EntryStatus,
    ManifestContent, ManifestEntry,
};
use crate::files::{LocalTableFiles, TableFiles};
use crate::merge::{live_files, table_change_order};
use crate::metadata::{
    self, AppendInput, SnapshotCounts, SnapshotTags, TombstoneRef, CHANGES_FORMAT,
    CHANGES_FORMAT_KEY,
};
use crate::tombstones::Tombstones;
use crate::{
    abspath, commit_local, join_location, last_sequence_number, load_current_local, local_version,
    moved_on, snapshot_id_from_uuid, table_fields, table_partition_fields, writable_spec_fields,
    ManifestFileEntry, MetadataArtifacts,
};

fn err(m: impl Into<String>) -> ShapeError {
    ShapeError::Sink(m.into())
}

/// What an adoption did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct AdoptSummary {
    pub snapshot_id: i64,
    /// The table's version the adoption committed (its metadata file's number); none for a
    /// table in a REST catalog, whose metadata files the catalog names.
    pub version: Option<u64>,
    /// The table's live files before, removed.
    pub data_files_removed: u64,
    pub delete_files_removed: u64,
    /// The rebuild's live files, added.
    pub data_files_added: u64,
    pub delete_files_added: u64,
    /// The rows of the files added (before their position deletes), and the positions those
    /// delete.
    pub records_added: i64,
    pub position_deletes_added: i64,
    /// The tombstones the table has from the adoption on.
    pub tombstones: u64,
    /// The rebuild's files not adopted (its earlier steps' rewritten or superseded files),
    /// deleted after the commit.
    pub files_dropped: u64,
    /// The rebuild was adopted before, and only its clean-up was finished now: no snapshot was
    /// committed (`snapshot_id` is that earlier adoption's snapshot, `version` the table's
    /// current one).
    pub finished_earlier: bool,
    /// Why the clean-up stopped short, if it did: the adoption stands, and `sync adopt` run
    /// again finishes it.
    pub clean_up_stopped: Option<String>,
    /// Files the rebuild's metadata names that the clean-up left where they are, not knowing
    /// them for the rebuild's (recorded outside it, not resolved, or under it only through a
    /// link): the log says which. No snapshot names them once its metadata is gone: an
    /// operator deletes them, or not.
    pub files_left: u64,
}

/// Make the local table at `table_dir` the rebuild at `rebuild_dir`, in one snapshot (see the
/// module's documentation). `rebuild_dir` must lie under the table's `resync/`.
pub fn adopt_local(
    table_dir: impl AsRef<Path>,
    rebuild_dir: impl AsRef<Path>,
) -> Result<AdoptSummary> {
    adopt_local_checked(table_dir, rebuild_dir, &|_, _| Ok(()))
}

/// What a caller checks of a rebuild before it is adopted: given the rebuild's metadata and the
/// table's, as the adoption read them, a refusal's message.
pub type AdoptCheck<'a> =
    &'a dyn Fn(&serde_json::Value, &serde_json::Value) -> std::result::Result<(), String>;

/// [`adopt_local`], with the caller's `check` run on the state the adoption reads, after its
/// marker is made (and on an adoption begun again, not on a clean-up finished): a step of the
/// rebuild is refused from then on, so what was checked is what is adopted.
pub fn adopt_local_checked(
    table_dir: impl AsRef<Path>,
    rebuild_dir: impl AsRef<Path>,
    check: AdoptCheck<'_>,
) -> Result<AdoptSummary> {
    let table_dir = table_dir.as_ref();
    let rebuild_dir = rebuild_dir.as_ref();
    // The table is read once the lock is held (below); here, only that there is one.
    if local_version(table_dir)?.is_none() {
        return Err(err(format!(
            "no Iceberg table at {} (no version-hint.text or metadata)",
            table_dir.display()
        )));
    }
    // One that finished before, its clean-up and all: its record outlives the rebuild's
    // `metadata/`. Run again (its report lost on the way, say), it says so.
    if let Some(done) = finished_before(table_dir, rebuild_dir)? {
        return Ok(done);
    }
    if !rebuild_dir.join("metadata").is_dir() {
        return Err(err(format!(
            "the rebuild at {} cannot be read: it has no `metadata/`",
            rebuild_dir.display()
        )));
    }
    // Its own directory, not a link to one: the lock, the marker, the claim and the clean-up
    // all act in it.
    if std::fs::symlink_metadata(rebuild_dir.join("metadata"))
        .is_ok_and(|m| m.file_type().is_symlink())
    {
        return Err(err(format!(
            "the rebuild's `metadata/` at {} is a link: an adoption acts only in a directory of \
             the rebuild's own",
            rebuild_dir.display()
        )));
    }
    let metadata_dir = DirId::of(&rebuild_dir.join("metadata"))?;
    // Both are directories that exist, so these are their canonical paths: `..` and links
    // resolved.
    let base = abspath(table_dir);
    let rebuild_base = abspath(rebuild_dir);
    // Under the table's `resync/` only: a rebuild elsewhere in the table (its `data/`, say)
    // would share a directory with the table's own files. At any depth under it: the table's
    // prune on a disk holds for a rebuild wherever it lies there.
    if !under_base(&format!("{base}/resync"), &rebuild_base) {
        return Err(err(format!(
            "the rebuild at {rebuild_base} is not under the table's `resync/` ({base}/resync): \
             rebuild it at `{base}/resync/<name>`, a name of its own"
        )));
    }

    // An adoption begun before, as its marker says (made before its commit): it landed (its
    // snapshot is in the table), and only its clean-up is left; or it did not (the table has not
    // moved), and it is begun again as the same snapshot; or that cannot be told, and nothing is
    // done.
    let _lock = Lock::take(rebuild_dir, &rebuild_base)?;
    let table = load_current_local(table_dir)?;
    let begun = read_marker(rebuild_dir)?;
    let snapshot_id = match &begun {
        Some(m) if has_snapshot(&table.metadata, m.snapshot_id) => {
            // On disk before anything is deleted: the run that committed it may have stopped
            // at its sync.
            sync_metadata(table_dir, table.version)?;
            let c = clean_up(table_dir, rebuild_dir, &rebuild_base, m, &metadata_dir);
            return Ok(AdoptSummary {
                snapshot_id: m.snapshot_id,
                version: Some(table.version),
                files_dropped: c.dropped,
                finished_earlier: true,
                clean_up_stopped: c.stopped,
                files_left: c.left,
                ..AdoptSummary::default()
            });
        }
        Some(m) if table.version != m.base_version => {
            return Err(err(format!(
                "an adoption of the rebuild at {rebuild_base} was begun at the table's version {}, \
                 and the table is at {} without that adoption's snapshot {} in its history: \
                 whether it landed is not known here (an expiry may have removed it). Read the \
                 table's history: if it was adopted, delete the rebuild's `metadata/`; if not, \
                 delete `metadata/{ADOPTION_MARKER}` and adopt again",
                m.base_version, table.version, m.snapshot_id
            )));
        }
        Some(m) => m.snapshot_id,
        None => snapshot_id_from_uuid(&Uuid::new_v4()),
    };
    // The name its tombstone file is written under: made fresh by this attempt, and the file
    // created only where there is none, so what this run writes, and undoes, is a file it
    // made. A name a marker gives proves nothing of whose a file is (a marker is a file anyone
    // with the rebuild can write; another rebuild's adoption, running, may have written the
    // file it names), so it is never written or deleted here.
    let tombstones_key = format!("metadata/tombstones-{}.puffin", Uuid::new_v4());
    if let Some(earlier) = begun.as_ref().and_then(|m| m.tombstones_key.as_deref()) {
        if table_dir.join(earlier).exists()
            && !metadata::tombstone_keys_named(&table.metadata).contains(earlier)
        {
            tracing::warn!(file = %earlier, table = %base,
                "an earlier attempt of this adoption may have written this tombstone file, which \
                 no snapshot of the table names: it is left (it is not known to be that \
                 attempt's); delete it once no adoption into the table is running");
        }
    }
    // Begun again, the earlier attempt's claim is carried until this one's is made: what a late
    // commit is told by holds for either (every claim is past what was read).
    let marker = AdoptionMarker {
        snapshot_id,
        base_version: table.version,
        files_dropped: false,
        tombstones_key: Some(tombstones_key.clone()),
        claimed: begun.as_ref().and_then(|m| m.claimed),
        claimed_uuid: begun.as_ref().and_then(|m| m.claimed_uuid.clone()),
        claimed_from: begun.as_ref().and_then(|m| m.claimed_from.clone()),
        catalog_base: None,
    };
    // The marker before the rebuild's state is read, made only where there is none: a step of
    // the rebuild begun from here on is refused, and so is a second adoption. Until the commit
    // lands, what this run made is undone if it stops; a marker begun again goes too (nothing
    // landed, the table has not moved), so a refusal leaves no marker to step around.
    match &begun {
        None => create_marker(rebuild_dir, &rebuild_base, &marker)?,
        // Begun again: the marker names this attempt's file now, so an outcome that cannot be
        // told keeps its name.
        Some(_) => replace_marker(rebuild_dir, &marker)?,
    }
    // Its tombstone file joins what is undone once this run has made it (below).
    let mut undo = Undo {
        rebuild_dir,
        snapshot_id,
        marker: true,
        tombstones: None,
    };
    // The claim, then the marker says it: the record carries it on, and a commit that lands
    // after the clean-up is told by it whether this adoption read it.
    let (claimed, claimed_uuid, claimed_from) = claim(rebuild_dir, &rebuild_base)?;
    let marker = AdoptionMarker {
        claimed: Some(claimed),
        claimed_uuid,
        claimed_from,
        ..marker
    };
    replace_marker(rebuild_dir, &marker)?;

    let rebuild = load_current_local(rebuild_dir).map_err(|e| {
        err(format!(
            "the rebuild at {} cannot be read: {e}",
            rebuild_dir.display()
        ))
    })?;
    if rebuild.metadata["current-snapshot-id"]
        .as_i64()
        .map_or(true, |id| id < 0)
    {
        return Err(err(format!(
            "the rebuild at {rebuild_base} has no snapshot: nothing to adopt"
        )));
    }
    // The caller's checks, on what is adopted.
    check(&rebuild.metadata, &table.metadata).map_err(err)?;
    let tables = LocalTableFiles::new(table_dir, Anchors::of(&table.metadata));
    let rebuilds = LocalTableFiles::new(rebuild_dir, Anchors::of(&rebuild.metadata));

    let shape = adoption_shape(&table, &rebuild)?;

    // Equality deletes are refused here, as by every merge.
    let old = adoption_files(&tables, &table)?;
    // The rebuild's manifests and delete files, each looked at before it is read (`OwnFiles`).
    let new = adoption_files(&OwnFiles(&rebuilds), &rebuild)?;
    check_paths(
        &Paths {
            base: &base,
            rebuild_base: &rebuild_base,
            rebuild_dir,
            table: &table.metadata,
            rebuild: &rebuild.metadata,
            rebuilds: &rebuilds,
        },
        &new.0,
    )?;

    let seq = adoption_sequence(&table)?;

    // The rebuild's tombstones, written again as a file of the table's, stamped with this
    // snapshot: a `v2` file's runs copied as their bytes, none decoded (a `v1` file, from an
    // older build, is decoded whole once).
    let tombstones = match metadata::table_tombstones(&rebuild.metadata)? {
        Some(t) => {
            let written = rewrite_tombstones(
                table_dir,
                rebuild_dir,
                &t,
                &tombstones_key,
                snapshot_id,
                seq,
            )?;
            undo.tombstones = Some(table_dir.join(&tombstones_key));
            Some(written)
        }
        None => None,
    };
    let art = adoption_artifacts(&AdoptionSnapshot {
        base: &base,
        table: &table,
        shape: &shape,
        old: &old,
        new: &new,
        snapshot_id,
        seq,
        tombstones: tombstones.as_ref(),
    })?;
    // The rebuild as read is what is adopted: one a step published to since (in the instant
    // its marker was made) is a conflict, run again, not a step silently dropped.
    match local_version(rebuild_dir) {
        Ok(Some(now)) if now == rebuild.version => {}
        now => {
            return Err(ShapeError::Conflict(format!(
                "the rebuild at {rebuild_base} moved from version {} to {} while it was being \
                 adopted: nothing was committed. Run `sync adopt` again",
                rebuild.version,
                match now {
                    Ok(Some(v)) => v.to_string(),
                    Ok(None) => "none".to_string(),
                    Err(e) => format!("one that cannot be read ({e})"),
                }
            )))
        }
    }
    if let Err(e) = commit_local(table_dir, &art).map_err(|u| u.error) {
        // Undone only when it is known not to have landed: else the table may name the
        // tombstone file, and the marker is what tells a run again what happened.
        match landed(crate::table_metadata_local(table_dir), snapshot_id) {
            Landed::Yes => {
                // On disk, as a commit that reports no error is: the error may have been its
                // metadata file's sync, so that is synced again before the adoption stands.
                if let Err(e2) = sync_metadata(table_dir, art.version) {
                    undo.keep();
                    return Err(err(format!(
                        "the adoption's commit failed ({e}), and its snapshot is in the table: \
                         {e2}. Its marker and files are kept"
                    )));
                }
                tracing::warn!(error = %e,
                    "the commit reported an error, and its snapshot is in the table")
            }
            Landed::No => {
                return Err(match local_version(table_dir) {
                    Ok(now) => moved_on(e, table.version, now),
                    Err(_) => e,
                });
            }
            Landed::Unknown(why) => {
                undo.keep();
                return Err(err(format!(
                    "the adoption's commit failed ({e}), and whether it landed cannot be told: \
                     {why}. Its marker and files are kept: run `sync adopt` again, which \
                     finishes it if it landed and begins it again if not"
                )));
            }
        }
    }
    undo.keep();
    let c = clean_up(
        table_dir,
        rebuild_dir,
        &rebuild_base,
        &marker,
        &metadata_dir,
    );

    Ok(AdoptSummary {
        files_dropped: c.dropped,
        clean_up_stopped: c.stopped,
        files_left: c.left,
        ..adopted_summary(
            snapshot_id,
            Some(art.version),
            &old,
            &new,
            tombstones.as_ref(),
        )
    })
}

/// What the adoption's snapshot records of the rebuild's shape: its columns, its changes'
/// order, and the summary keys it carries ([`adoption_shape`]).
pub struct AdoptionShape {
    fields: Vec<crate::IceField>,
    order: Option<Vec<String>>,
    properties: Vec<(String, String)>,
}

/// The rebuild's shape, refused where it is not the table's: its columns and partitioning, the
/// keys the table records, and the order of its changes. Where the two tables are is not looked
/// at: an adoption into a table at a URL (`shapeshift-objstore`) checks the same.
pub fn adoption_shape(
    table: &crate::PriorTable,
    rebuild: &crate::PriorTable,
) -> Result<AdoptionShape> {
    // The same columns, ids and types, and the same partitioning: else its files would be
    // read as other columns.
    let fields = table_fields(&table.metadata)?;
    let rebuild_fields = table_fields(&rebuild.metadata)?;
    if fields != rebuild_fields {
        let show = |f: &[crate::IceField]| {
            f.iter()
                .map(|f| format!("{}:{} {}", f.id, f.name, f.iceberg_type))
                .collect::<Vec<_>>()
                .join(", ")
        };
        return Err(err(format!(
            "the rebuild's schema is not the table's (the table: {}; the rebuild: {}): its files \
             would be read as other columns. Change the table's spec first, then resync",
            show(&fields),
            show(&rebuild_fields)
        )));
    }
    if writable_spec_fields(&table.metadata)? != writable_spec_fields(&rebuild.metadata)? {
        return Err(err(
            "the rebuild is partitioned otherwise than the table: its files would be placed \
             in other partitions. Rebuild it with the table's spec",
        ));
    }

    // The state the snapshot records: every part from the rebuild, none from the table.
    let carried = metadata::carried(&rebuild.metadata);
    if let Some((key, _)) = metadata::carried(&table.metadata)
        .into_iter()
        .find(|(k, _)| !carried.iter().any(|(r, _)| r == k))
    {
        return Err(err(format!(
            "the table records `{key}`, and the rebuild does not: adopting it would bring that \
             back from the history the rebuild replaces. Rebuild with the table's spec"
        )));
    }
    let order = match table_change_order(&rebuild.metadata) {
        Some(Ok(order)) => {
            if let Some(Ok(theirs)) = table_change_order(&table.metadata) {
                if theirs != order {
                    return Err(err(format!(
                        "the rebuild orders its changes by {order:?}, and the table by \
                         {theirs:?}: it is not a rebuild of the table's changes. Rebuild with \
                         the table's spec"
                    )));
                }
            }
            Some(order)
        }
        Some(Err(raw)) => {
            return Err(err(format!(
                "the rebuild records its changes' order as {raw:?}, which this build cannot \
                 read"
            )))
        }
        None if table_change_order(&table.metadata).is_some() => {
            return Err(err(
                "the rebuild records no change order, and the table does: it is not a rebuild \
                 of the table's changes",
            ))
        }
        None => None,
    };
    let mut properties: Vec<(String, String)> = Vec::new();
    for (k, v) in &carried {
        let v = v
            .as_str()
            .map(str::to_string)
            .unwrap_or_else(|| v.to_string());
        properties.push((k.clone(), v));
    }
    properties.push((CHANGES_FORMAT_KEY.to_string(), CHANGES_FORMAT.to_string()));
    Ok(AdoptionShape {
        fields,
        order,
        properties,
    })
}

/// Where the rebuild's live files are, as [`check_paths`] reads it.
struct Paths<'a> {
    /// The table's directory, canonical.
    base: &'a str,
    /// The rebuild's, canonical.
    rebuild_base: &'a str,
    rebuild_dir: &'a Path,
    /// The table's metadata, and the rebuild's.
    table: &'a serde_json::Value,
    rebuild: &'a serde_json::Value,
    rebuilds: &'a LocalTableFiles,
}

/// Each live file of the rebuild's (`new`) is one the table may name: not under the rebuild's
/// `metadata/`, recorded under the rebuild where it was made, read by the table as the
/// rebuild's own file, and under the rebuild with links resolved, not a link itself.
fn check_paths(p: &Paths<'_>, new: &crate::merge::LiveFiles) -> Result<()> {
    // None under the rebuild's `metadata/`, which the clean-up removes whole: a file adopted
    // there would go with it.
    let (base, rebuild_base) = (p.base, p.rebuild_base);
    let under = |path: &str| under_base(base, path);
    let rebuild_metadata = format!("{rebuild_base}/metadata");
    if let Some(e) = new
        .data
        .iter()
        .chain(&new.delete_files)
        .find(|e| under_base(&rebuild_metadata, &e.file_path))
    {
        return Err(err(format!(
            "the rebuild names {} as a live file, under its own `metadata/`, which is removed \
             once it is adopted: it is not adopted",
            e.file_path
        )));
    }
    // Recorded under the rebuild as it is now (under the table, so the table's to delete; and
    // where it was made, so the path the table records is the file's), and under it with
    // links resolved (so a later expiry of the table deletes nothing outside it).
    if let Some(e) = new
        .data
        .iter()
        .chain(&new.delete_files)
        .find(|e| !under(&e.file_path) || !under_base(rebuild_base, &e.file_path))
    {
        return Err(err(format!(
            "the rebuild names {}, which is not under it ({rebuild_base}) as recorded: a \
             rebuild moved since it was made, or one naming files elsewhere, would give the \
             table paths that are not its files. Adopt a rebuild where it was made",
            e.file_path
        )));
    }
    // And read by the table as the rebuild's file: a table that once lived where the rebuild
    // is (a directory its history names) would read the path as one of its own keys there.
    let tables_at = LocalTableFiles::new(base, Anchors::of(p.table));
    let rebuilds_at = LocalTableFiles::new(rebuild_base, Anchors::of(p.rebuild));
    if let Some(e) = new.data.iter().chain(&new.delete_files).find(|e| {
        match (
            tables_at.resolve(&e.file_path),
            rebuilds_at.resolve(&e.file_path),
        ) {
            (Ok(t), Ok(r)) => t != r,
            _ => true,
        }
    }) {
        return Err(err(format!(
            "the table would read {} as another file than the rebuild's (its history names a \
             directory it once lived at, under which the path lies): nothing is adopted. \
             Rebuild under another name in `{base}/resync/`",
            e.file_path
        )));
    }
    let rebuild_root = std::fs::canonicalize(p.rebuild_dir)
        .unwrap_or_else(|_| std::path::PathBuf::from(rebuild_base));
    let mut dirs_seen = std::collections::HashSet::new();
    for e in new.data.iter().chain(&new.delete_files) {
        let local = p.rebuilds.resolve(&e.file_path)?;
        // The file itself, not a link to one elsewhere: the table would read what it points
        // at, and its expiry delete the link (its directory's check below sees only the
        // directory).
        if std::fs::symlink_metadata(&local).is_ok_and(|m| m.file_type().is_symlink()) {
            return Err(err(format!(
                "the rebuild's file {} is a link: the table would read a file elsewhere. \
                 Nothing is adopted",
                e.file_path
            )));
        }
        let Some(dir) = local.parent().map(std::path::Path::to_path_buf) else {
            continue;
        };
        if !dirs_seen.insert(dir.clone()) {
            continue;
        }
        let resolved = std::fs::canonicalize(&dir).map_err(|e2| {
            err(format!(
                "the rebuild's file {} cannot be found ({e2}): nothing is adopted",
                e.file_path
            ))
        })?;
        if !resolved.starts_with(&rebuild_root) {
            return Err(err(format!(
                "the rebuild's file {} lies, links resolved, outside it (in {}): the table would \
                 name a file elsewhere, which its expiry would later delete. Nothing is adopted",
                e.file_path,
                resolved.display()
            )));
        }
    }
    Ok(())
}

/// Claim the rebuild, once its marker is made: its next version published, the same state with
/// its metadata log carried on, by the create-if-absent every commit publishes with. A step
/// that read the rebuild before the marker, and commits after it, finds that version taken and
/// lands nothing (a conflict, as with any other writer); one that published first makes this
/// the conflict instead. Either way no step lands between this and the adoption's read. It
/// stays, whatever the adoption comes to: unpublished, a step or an expiry that read it and
/// published after the marker went would publish past a hole.
///
/// Returns the version it took, the rebuild's `table-uuid`, and what tells the version it was
/// made from: the marker carries them on ([`AdoptionMarker::claimed`]).
fn claim(rebuild_dir: &Path, rebuild_base: &str) -> Result<(u64, Option<String>, Option<String>)> {
    let Some(v) = local_version(rebuild_dir)? else {
        return Err(err(format!(
            "the rebuild at {rebuild_base} cannot be read: it has no table"
        )));
    };
    let path = rebuild_dir.join(crate::metadata_key(v));
    let (meta, from) = std::fs::read(&path)
        .map_err(|e| e.to_string())
        .and_then(|b| {
            let meta: serde_json::Value = serde_json::from_slice(&b).map_err(|e| e.to_string())?;
            Ok((meta, commit_identity(&b)))
        })
        .map_err(|e| {
            err(format!(
                "the rebuild's metadata {} cannot be read: {e}",
                path.display()
            ))
        })?;
    let uuid = meta["table-uuid"].as_str().map(str::to_string);
    let bytes = claimed_metadata(meta, v, rebuild_base)?;
    crate::publish_metadata_unguarded(rebuild_dir, v + 1, &bytes).map_err(|e| match e {
        ShapeError::Conflict(why) => ShapeError::Conflict(format!(
            "the rebuild at {rebuild_base} moved as its adoption began ({why}): nothing was \
             committed. Run `sync adopt` again"
        )),
        other => other,
    })?;
    Ok((v + 1, uuid, Some(from)))
}

/// The claim's metadata: the rebuild's version `v` (`meta`) as its next one, the same state with
/// its metadata log carried on (`rebuild_base` where the rebuild records no location). Published
/// with the create-if-absent every commit uses, wherever the rebuild is ([`claim`]).
pub fn claimed_metadata(
    mut meta: serde_json::Value,
    v: u64,
    rebuild_base: &str,
) -> Result<Vec<u8>> {
    let now = crate::snapshot_timestamp_ms();
    let entry = serde_json::json!({
        "timestamp-ms": meta["last-updated-ms"].as_i64().unwrap_or(now),
        "metadata-file": join_location(
            meta["location"].as_str().unwrap_or(rebuild_base),
            &crate::metadata_key(v),
        ),
    });
    match meta["metadata-log"].as_array_mut() {
        Some(log) => log.push(entry),
        None => meta["metadata-log"] = serde_json::json!([entry]),
    }
    meta["last-updated-ms"] = serde_json::json!(now);
    serde_json::to_vec_pretty(&meta).map_err(|e| err(e.to_string()))
}

/// What a run undoes if it stops before its commit lands: the tombstone file it wrote (under
/// the name it made), and the marker, while it is still this run's (its snapshot's), made by
/// it or begun again. Its claim of the rebuild stays (see [`claim`]).
struct Undo<'a> {
    rebuild_dir: &'a Path,
    snapshot_id: i64,
    marker: bool,
    tombstones: Option<std::path::PathBuf>,
}

impl Undo<'_> {
    /// Keep all of it: the commit landed, or whether it did cannot be told.
    fn keep(&mut self) {
        self.marker = false;
        self.tombstones = None;
    }
}

impl Drop for Undo<'_> {
    fn drop(&mut self) {
        if let Some(t) = &self.tombstones {
            let _ = std::fs::remove_file(t);
        }
        if self.marker
            && matches!(read_marker(self.rebuild_dir), Ok(Some(m)) if m.snapshot_id == self.snapshot_id)
        {
            let _ = std::fs::remove_file(self.rebuild_dir.join("metadata").join(ADOPTION_MARKER));
        }
    }
}

/// The table's metadata file of `version` synced to disk, as a commit that reports no error
/// leaves it: else whether what it records stays cannot be told.
fn sync_metadata(table_dir: &Path, version: u64) -> Result<()> {
    let path = table_dir.join(crate::metadata_key(version));
    std::fs::File::open(&path)
        .and_then(|f| f.sync_all())
        .map_err(|e| {
            err(format!(
                "{} cannot be synced ({e}): whether the adoption stays cannot be told. Run \
                 `sync adopt` again",
                path.display()
            ))
        })
}

/// Whether a commit whose call failed landed, as the table read back says.
#[derive(Debug, PartialEq, Eq)]
enum Landed {
    Yes,
    No,
    /// The table could not be read back: why.
    Unknown(String),
}

/// Whether an adoption of the rebuild at `rebuild_dir` into the table at `table_dir` has landed:
/// its marker names a snapshot the table has. A clean-up runs only once it has, and removes the
/// marker last, so a rebuild whose clean-up stopped short (its metadata partly removed, maybe
/// unreadable) answers `true`. `false` with no marker (no adoption ran, or its clean-up
/// finished), or with one the table has no snapshot of (under way, stopped before its commit, or
/// a table that cannot be read).
pub fn adoption_landed(table_dir: impl AsRef<Path>, rebuild_dir: impl AsRef<Path>) -> Result<bool> {
    let Some(marker) = read_marker(rebuild_dir.as_ref())? else {
        return Ok(false);
    };
    Ok(matches!(
        landed(
            crate::table_metadata_local(table_dir.as_ref()),
            marker.snapshot_id
        ),
        Landed::Yes
    ))
}

fn landed(read_back: Result<Option<serde_json::Value>>, snapshot_id: i64) -> Landed {
    match read_back {
        Ok(Some(m)) if has_snapshot(&m, snapshot_id) => Landed::Yes,
        Ok(Some(_)) => Landed::No,
        Ok(None) => Landed::Unknown("the table's metadata is not there".to_string()),
        Err(e) => Landed::Unknown(format!("the table's metadata cannot be read ({e})")),
    }
}

/// The clean-up once the adoption's snapshot is the table's: every file the rebuild's metadata
/// names (any of its snapshots, as it is now) that no snapshot of the table names is deleted,
/// then the rebuild's metadata, its marker last. A file the table names is never deleted,
/// whatever this run read of the rebuild. Once the files are deleted the marker says so, and a
/// clean-up that stopped while removing the metadata is finished without reading it. Returns the
/// files it deleted, and why it stopped short if it did (with what it deleted before counted).
fn clean_up(
    table_dir: &Path,
    rebuild_dir: &Path,
    rebuild_base: &str,
    m: &AdoptionMarker,
    metadata_dir: &DirId,
) -> CleanUp {
    let mut counts = Dropped::default();
    let stopped = clean_up_counting(
        table_dir,
        rebuild_dir,
        rebuild_base,
        m,
        metadata_dir,
        &mut counts,
    )
    .err()
    .map(|e| e.to_string());
    CleanUp {
        dropped: counts.dropped,
        left: counts.left,
        stopped,
    }
}

/// What a clean-up did: the files it deleted, those it left knowing them for no file of the
/// rebuild's, and why it stopped short if it did.
struct CleanUp {
    dropped: u64,
    left: u64,
    stopped: Option<String>,
}

/// What `drop_named` did: deleted, left as not known to be the rebuild's (for good), and not
/// deleted for an error (to be tried again).
#[derive(Default)]
struct Dropped {
    dropped: u64,
    left: u64,
    failed: u64,
}

fn clean_up_counting(
    table_dir: &Path,
    rebuild_dir: &Path,
    rebuild_base: &str,
    m: &AdoptionMarker,
    metadata_dir: &DirId,
    counts: &mut Dropped,
) -> Result<()> {
    if !m.files_dropped {
        let table = load_current_local(table_dir)?;
        let rebuild = load_current_local(rebuild_dir).map_err(|e| {
            err(format!(
                "the rebuild at {rebuild_base} cannot be read for its clean-up: {e}"
            ))
        })?;
        let tables = LocalTableFiles::new(table_dir, Anchors::of(&table.metadata));
        let rebuilds = LocalTableFiles::new(rebuild_dir, Anchors::of(&rebuild.metadata));
        let table_named = files_named(&tables, &table.metadata)?;
        let named = files_named(&rebuilds, &rebuild.metadata)?;
        *counts = drop_named(
            &rebuilds,
            rebuild_base,
            named.iter().filter(|p| !table_named.contains(*p)),
        );
        if counts.failed > 0 {
            return Err(err(format!(
                "{} of the rebuild's file(s) that no snapshot of the table names could not be \
                 deleted (the log says which)",
                counts.failed
            )));
        }
        replace_marker(
            rebuild_dir,
            &AdoptionMarker {
                files_dropped: true,
                ..m.clone()
            },
        )?;
    }
    // The directory the adoption checked, still: one put in its place since (a link to
    // another, say) is not emptied.
    if DirId::of(&rebuild_dir.join("metadata"))? != *metadata_dir {
        return Err(err(format!(
            "the rebuild's `metadata/` at {rebuild_base} is not the directory the adoption \
             found there (it was replaced while it ran): it is not removed. Remove it by hand \
             once you know what it is"
        )));
    }
    // Its record first, beside the rebuild's files: once `metadata/` is gone, a run again
    // finds it there, and says the adoption finished.
    write_record(rebuild_dir, m)?;
    remove_metadata(rebuild_dir)
}

/// A directory as the file system knows it (on Unix, its device and inode), read without
/// following a link: whether `metadata/` is still the one an adoption checked.
#[derive(Debug, PartialEq, Eq)]
struct DirId(Option<(u64, u64)>);

impl DirId {
    fn of(dir: &Path) -> Result<DirId> {
        let m = std::fs::symlink_metadata(dir)
            .map_err(|e| err(format!("{} cannot be read: {e}", dir.display())))?;
        if !m.file_type().is_dir() {
            return Err(err(format!(
                "{} is not a directory of the rebuild's own (a link, or a file): an adoption \
                 acts only in one",
                dir.display()
            )));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;
            Ok(DirId(Some((m.dev(), m.ino()))))
        }
        #[cfg(not(unix))]
        {
            Ok(DirId(None))
        }
    }
}

/// The marker an adoption writes in the rebuild's `metadata/` before its commit.
pub const ADOPTION_MARKER: &str = "adoption.json";

/// The record a finished adoption leaves beside the rebuild's files (its `metadata/` removed):
/// the snapshot it made the table. A run again after it finds the adoption in the table's
/// history and says it finished earlier.
pub const ADOPTED_RECORD: &str = "adopted.json";

/// The lock an adoption holds in the rebuild's `metadata/` while it runs.
pub const ADOPTION_LOCK: &str = "adoption.lock";

/// Take back a local commit (of `version`, its metadata `bytes`) that landed in a rebuild after
/// its adoption claimed it, which the adoption therefore did not read: a step that looked for
/// the marker before the adoption made it, stalled until the clean-up removed the rebuild's
/// metadata (the claim among it), then made the version it meant to. The clean-up writes its
/// record ([`ADOPTED_RECORD`]) before it removes any of that metadata, so such a commit finds
/// the record when it looks just after. The record names the claim and what tells the commit
/// the adoption read ([`read_by_adoption`]). A commit it read (made before the claim, and found
/// by the step only once the record was written) is kept as committed: its files are the
/// table's now. One it did not read (past the claim, or made again at the version it read once
/// the clean-up removed that) has its metadata file removed, and fails (its caller removes its
/// staged files, the file known gone). One the record cannot tell fails, and keeps its files and
/// its metadata file. Every other failure keeps those files (`keep`), whether its metadata
/// file is still there or not: the adoption may have read the commit, and its clean-up removed
/// the file since. Every local commit looks, whatever its path: a rebuild on a disk may lie at
/// any depth under a `resync/`, and be written by a path that names no `resync` (relative to
/// it, or through a link). A table not adopted pays one read of a file not there, and is never
/// taken back: only an adoption writes the record it looks for. A look that fails keeps the
/// commit and says so: a rebuild not adopted may have had it read by an adoption begun since.
pub(crate) fn take_back_if_adopted(
    table_dir: &Path,
    version: u64,
    bytes: &[u8],
) -> std::result::Result<(), crate::Unpublished> {
    let kept = |error| crate::Unpublished { error, keep: true };
    let record = table_dir.join(ADOPTED_RECORD);
    let file = table_dir.join(crate::metadata_key(version));
    let text = match read_own(&record) {
        Ok(text) => text,
        Err(OwnErr::Missing) => return Ok(()),
        Err(why) => {
            return Err(kept(err(format!(
                "whether {} was adopted while this commit ran cannot be told ({} {why}): the \
                 commit of version {version} is kept, files and all, its outcome unknown. The \
                 next step tells",
                table_dir.display(),
                record.display()
            ))))
        }
    };
    match read_by_adoption(&text, version, bytes) {
        AdoptionRead::Read => {
            tracing::warn!(rebuild = %table_dir.display(), version,
                "the rebuild was adopted while this commit ran, and the adoption read it: it is \
                 kept, its files the table's");
            return Ok(());
        }
        AdoptionRead::Unknown => {
            return Err(kept(err(format!(
                "{} was adopted into its table while this commit ran (its record {} is there), \
                 and whether the adoption read the commit of version {version} cannot be told: \
                 the record tells only the version the adoption read. The commit is kept, \
                 files and all, its outcome unknown. The table goes on from the rebuild as it \
                 was adopted",
                table_dir.display(),
                record.display()
            ))))
        }
        AdoptionRead::NotRead => {}
    }
    // Gone already counts: the clean-up's removal of the metadata may have taken it too.
    match std::fs::remove_file(&file).or_else(|e| match e.kind() {
        std::io::ErrorKind::NotFound => Ok(()),
        _ => Err(e),
    }) {
        Ok(()) => Err(crate::Unpublished {
            error: err(format!(
                "{} was adopted into its table while this commit ran (its record {} is there), \
                 and the commit of version {version} is none the adoption read: it is taken \
                 back, and nothing of it lands. The table goes on from the rebuild as it was \
                 adopted",
                table_dir.display(),
                record.display()
            )),
            keep: false,
        }),
        Err(e) => Err(kept(err(format!(
            "{} was adopted into its table while this commit ran (its record {} is there), and \
             the commit of version {version}, none the adoption read, could not be taken back \
             ({e}): remove {}. Its files are kept while that file names them. The table is not \
             touched",
            table_dir.display(),
            record.display(),
            file.display()
        )))),
    }
}

/// Refuse a commit to a table being adopted (its marker made): the adoption read it once the
/// marker was, and adopts that. Every local commit asks, just before it publishes.
pub(crate) fn refuse_if_adopted(table_dir: &Path) -> Result<()> {
    let marker = table_dir.join("metadata").join(ADOPTION_MARKER);
    if marker.exists() {
        return Err(err(format!(
            "{} is being adopted into its table (its marker {} is there), or its adoption \
             stopped short: nothing is committed to it. Run `sync adopt` to finish the adoption",
            table_dir.display(),
            marker.display()
        )));
    }
    Ok(())
}

/// The lock of one adoption of a rebuild, made only where there is none, removed when the run
/// ends while it is still this run's (a run that crashes leaves it, and the next is refused
/// until it is deleted).
struct Lock {
    path: std::path::PathBuf,
    /// What this run's lock holds (a run id of its own among it).
    says: Vec<u8>,
}

impl Lock {
    fn take(rebuild_dir: &Path, rebuild_base: &str) -> Result<Lock> {
        let path = rebuild_dir.join("metadata").join(ADOPTION_LOCK);
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
        {
            Ok(mut f) => {
                // Whose it is, for an operator deciding whether it is stale.
                let started_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_millis() as u64);
                // The host the process is on, where it can be told: a pid means nothing on
                // another (a table on a shared mount).
                let host = this_host();
                let says = serde_json::json!({
                    "pid": std::process::id(),
                    "host": host,
                    "started_ms": started_ms,
                    "run": uuid::Uuid::new_v4().to_string(),
                })
                .to_string()
                .into_bytes();
                if let Err(e) = std::io::Write::write_all(&mut f, &says) {
                    drop(f);
                    let _ = std::fs::remove_file(&path);
                    return Err(err(format!("{} cannot be written: {e}", path.display())));
                }
                Ok(Lock { path, says })
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                // What it says of whose it is (a process id, on the host that ran it).
                let says = std::fs::read_to_string(&path).unwrap_or_default();
                let age = serde_json::from_str::<serde_json::Value>(&says)
                    .ok()
                    .and_then(|v| v["started_ms"].as_u64())
                    .and_then(|began| {
                        let now = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .ok()?
                            .as_millis() as u64;
                        Some(format!(", begun {}s ago", now.saturating_sub(began) / 1000))
                    })
                    .unwrap_or_default();
                let alive = serde_json::from_str::<serde_json::Value>(&says)
                    .ok()
                    .and_then(|v| lock_holder_runs(&v))
                    .map(|runs| {
                        if runs {
                            "; its process runs on this host"
                        } else {
                            "; no process of its id runs on this host now: it is likely stale"
                        }
                    })
                    .unwrap_or_default();
                Err(err(format!(
                    "another `sync adopt` of the rebuild at {rebuild_base} is running (its lock \
                     {} is there: {}{age}{alive}). If none is (one stopped without removing \
                     it), delete the lock and run `sync adopt` again: its marker says what is \
                     left to do. Never delete the lock of a run still going: a second run would \
                     race it",
                    path.display(),
                    if says.trim().is_empty() {
                        "it says nothing of whose it is"
                    } else {
                        says.trim()
                    }
                )))
            }
            Err(e) => Err(err(format!("{} cannot be made: {e}", path.display()))),
        }
    }
}

/// This host's name as a lock records it: `$HOSTNAME`, else `/etc/hostname` (a shell that does
/// not export the variable leaves it unset); none when neither says.
pub fn this_host() -> Option<String> {
    std::env::var("HOSTNAME")
        .ok()
        .or_else(|| std::fs::read_to_string("/etc/hostname").ok())
        .map(|h| h.trim().to_string())
        .filter(|h| !h.is_empty())
}

/// Whether the process a lock names runs now: told only for a lock taken on this host, where
/// `/proc` lists processes (elsewhere, `None`). Said to the operator, never acted on: a process
/// of another pid namespace with the same host name would read as gone.
fn lock_holder_runs(says: &serde_json::Value) -> Option<bool> {
    let pid = says["pid"].as_u64()?;
    let host = says["host"].as_str()?;
    if this_host().as_deref() != Some(host) || !Path::new("/proc/self").exists() {
        return None;
    }
    Some(Path::new("/proc").join(pid.to_string()).exists())
}

/// The lock goes as the run ends, but only while it is this run's: one an operator removed
/// (taking the run for stopped) and another run took since is that run's to remove.
impl Drop for Lock {
    fn drop(&mut self) {
        match std::fs::read(&self.path) {
            Ok(there) if there == self.says => {
                let _ = std::fs::remove_file(&self.path);
            }
            Ok(_) => {
                tracing::warn!(lock = %self.path.display(),
                    "the adoption's lock is another run's now (this run's was removed as it ran): left");
                return;
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                tracing::warn!(lock = %self.path.display(), error = %e,
                    "the adoption's lock could not be read, so it is left: if no `sync adopt` of \
                     the rebuild runs, delete it");
                return;
            }
        }
        // An adopted rebuild's `metadata/`, which its clean-up emptied but for this lock (one
        // that still holds files is left, as `remove_dir` removes only an empty directory).
        if let Some(dir) = self.path.parent() {
            let _ = std::fs::remove_dir(dir);
        }
    }
}

/// The marker an adoption makes in the rebuild ([`ADOPTION_MARKER`]) before it reads it: what
/// a run again is told by. The same file wherever the rebuild is, on a disk or in a store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdoptionMarker {
    /// The snapshot the adoption commits to the table.
    pub snapshot_id: i64,
    /// The table's version the adoption was built on.
    pub base_version: u64,
    /// The clean-up deleted the rebuild's files: only its metadata is left to remove.
    pub files_dropped: bool,
    /// The name, in the table, its tombstone file is written under (`metadata/tombstones-…`).
    pub tombstones_key: Option<String>,
    /// The rebuild's version its claim took, set once the claim is made (none before, and in a
    /// marker an earlier build wrote). The adoption reads the version before it, so a commit to
    /// the rebuild at or past it was made after the claim, and is none the adoption read.
    pub claimed: Option<u64>,
    /// The rebuild's `table-uuid` as claimed: a commit of another table (one made again where
    /// the rebuild was) is none the adoption read either.
    pub claimed_uuid: Option<String>,
    /// The version the claim was made from (the one the adoption read), as
    /// [`commit_identity`] tells it (a digest of its metadata file): a commit at that version
    /// that finds the record is the one read, or another made there once the clean-up removed
    /// it.
    pub claimed_from: Option<String>,
    /// What an adoption into a table in a REST catalog was built on, in place of a version (a
    /// catalog names its own metadata files, so `base_version` is 0 there). `None` for a table
    /// at a path or a URL.
    pub catalog_base: Option<CatalogBase>,
}

/// What an adoption into a catalog's table was built on: the snapshot `main` pointed at as the
/// adoption loaded the table (`None` for none, `-1` in the marker's file), and the table's
/// `table-uuid`. A run again judges the earlier attempt's commit by them, as a commit whose
/// answer was lost is judged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogBase {
    pub main: Option<i64>,
    pub uuid: String,
}

impl CatalogBase {
    /// Whether `metadata` is of another table than this was read from: one made again under
    /// its name, its `table-uuid` not this one's (or none).
    pub fn is_another(&self, metadata: &serde_json::Value) -> bool {
        metadata["table-uuid"].as_str() != Some(self.uuid.as_str())
    }
}

impl AdoptionMarker {
    /// The marker as its file holds it.
    pub fn text(&self) -> String {
        marker_text(self)
    }

    /// A marker's file (`text`, read at `at`), or why it is none this build reads. A tombstone
    /// file's name it gives is taken only in the form an adoption makes one (a marker is a file
    /// anyone with the rebuild can write, and the name is deleted).
    pub fn parse(text: &str, at: &str) -> Result<AdoptionMarker> {
        let v: serde_json::Value = serde_json::from_str(text).unwrap_or_default();
        let key = &v["tombstones_key"];
        let tombstones_key = match key.as_str() {
            Some(k) if is_tombstones_key(k) => Some(Some(k.to_string())),
            Some(_) => None,
            None if key.is_null() => Some(None),
            None => None,
        };
        // Both or neither: a catalog's base without its `main`, or the other way round, is no
        // marker an adoption wrote.
        let catalog_base = match (&v["base_main"], &v["base_uuid"]) {
            (serde_json::Value::Null, serde_json::Value::Null) => Some(None),
            (main, serde_json::Value::String(uuid)) => main.as_i64().map(|main| {
                Some(CatalogBase {
                    main: Some(main).filter(|&m| m != -1),
                    uuid: uuid.clone(),
                })
            }),
            _ => None,
        };
        match (
            v["snapshot_id"].as_i64(),
            v["base_version"].as_u64(),
            tombstones_key,
            catalog_base,
        ) {
            (Some(snapshot_id), Some(base_version), Some(tombstones_key), Some(catalog_base)) => {
                Ok(AdoptionMarker {
                    snapshot_id,
                    base_version,
                    files_dropped: v["files_dropped"].as_bool().unwrap_or(false),
                    tombstones_key,
                    claimed: v["claimed"].as_u64(),
                    claimed_uuid: v["claimed_uuid"].as_str().map(str::to_string),
                    claimed_from: v["claimed_from"].as_str().map(str::to_string),
                    catalog_base,
                })
            }
            _ => Err(err(format!(
                "{at} is not an adoption's marker this build reads: {text:?}. If no adoption of \
                 the rebuild is running, read the table's history: if the rebuild was adopted, \
                 delete its `metadata/`; if not, delete the marker and adopt again"
            ))),
        }
    }
}

/// A tombstone file's name as an adoption chooses it: under the table's `metadata/`, one
/// segment, nothing that climbs (a marker is a file anyone can write; its name is deleted).
fn is_tombstones_key(k: &str) -> bool {
    k.strip_prefix("metadata/tombstones-")
        .and_then(|r| r.strip_suffix(".puffin"))
        .is_some_and(|mid| !mid.is_empty() && !mid.contains('/') && !mid.contains(".."))
}

/// Write the adoption's record ([`ADOPTED_RECORD`]) beside the rebuild's files, whole or not
/// at all (staged, then renamed into place).
fn write_record(rebuild_dir: &Path, m: &AdoptionMarker) -> Result<()> {
    let path = rebuild_dir.join(ADOPTED_RECORD);
    let tmp = rebuild_dir.join(format!("{ADOPTED_RECORD}.{}.tmp", Uuid::new_v4()));
    let text = record_text(m);
    let wrote = std::fs::write(&tmp, text)
        .and_then(|()| std::fs::File::open(&tmp)?.sync_all())
        .and_then(|()| std::fs::rename(&tmp, &path));
    if let Err(e) = wrote {
        let _ = std::fs::remove_file(&tmp);
        return Err(err(format!("{} cannot be written: {e}", path.display())));
    }
    sync_dir(rebuild_dir);
    Ok(())
}

/// An adoption that finished before at `rebuild_dir`, its clean-up and all: its record, the
/// snapshot it names in the table's history, and no rebuild there now (none made again in its
/// directory, and no adoption's marker, whose own path finishes one stopped short). An empty
/// `metadata/` left (its removal stopped at its very end) is removed.
fn finished_before(table_dir: &Path, rebuild_dir: &Path) -> Result<Option<AdoptSummary>> {
    let path = rebuild_dir.join(ADOPTED_RECORD);
    // Read as the rebuild's other files are: not through a link, not waited on as a FIFO.
    let text = match read_own(&path) {
        Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
        Err(OwnErr::Missing) => return Ok(None),
        Err(why) => return Err(err(format!("{} {why}", path.display()))),
    };
    let Some(snapshot_id) = serde_json::from_str::<serde_json::Value>(&text)
        .ok()
        .and_then(|v| v["snapshot_id"].as_i64())
    else {
        return Ok(None);
    };
    let meta = rebuild_dir.join("metadata");
    let left = match std::fs::symlink_metadata(&meta) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
        Err(e) => return Err(err(format!("{} cannot be read: {e}", meta.display()))),
        // A link or a file there: not one this could finish (the checks after refuse it).
        Ok(m) if !m.file_type().is_dir() => return Ok(None),
        Ok(_) => {
            if meta.join(ADOPTION_MARKER).exists() || local_version(rebuild_dir)?.is_some() {
                return Ok(None);
            }
            true
        }
    };
    let table = load_current_local(table_dir)?;
    if !has_snapshot(&table.metadata, snapshot_id) {
        return Ok(None);
    }
    // Only an empty one, but for a lock: a clean-up removes its entries and then its marker, and
    // the run's guard its lock and the directory, so one stopped after its marker went has at
    // most its lock left in it. That lock is no running adoption's: every run asks this first,
    // and none takes the lock of a rebuild adopted (a run in its last moment, its guard yet to
    // drop, finds it gone). One with anything else in it (a rebuild begun again there, say) is
    // not this adoption's to remove.
    let stopped = if left {
        match std::fs::symlink_metadata(meta.join(ADOPTION_LOCK)) {
            Ok(m) if m.is_file() => {
                let _ = std::fs::remove_file(meta.join(ADOPTION_LOCK));
            }
            _ => {}
        }
        std::fs::remove_dir(&meta)
            .err()
            .map(|e| format!("{} was not removed: {e}", meta.display()))
    } else {
        None
    };
    Ok(Some(AdoptSummary {
        snapshot_id,
        version: Some(table.version),
        finished_earlier: true,
        clean_up_stopped: stopped,
        ..AdoptSummary::default()
    }))
}

fn read_marker(rebuild_dir: &Path) -> Result<Option<AdoptionMarker>> {
    let path = rebuild_dir.join("metadata").join(ADOPTION_MARKER);
    // As a file of the rebuild's own: a link is not followed, and a FIFO or other non-file is
    // refused rather than opened (which could block).
    let text = match read_own(&path) {
        Ok(bytes) => String::from_utf8(bytes)
            .map_err(|e| err(format!("{} cannot be read: {e}", path.display())))?,
        Err(OwnErr::Missing) => return Ok(None),
        Err(e) => return Err(err(format!("{} {e}", path.display()))),
    };
    AdoptionMarker::parse(&text, &path.display().to_string()).map(Some)
}

fn marker_text(m: &AdoptionMarker) -> String {
    let mut v = serde_json::json!({
        "snapshot_id": m.snapshot_id,
        "base_version": m.base_version,
        "files_dropped": m.files_dropped,
        "tombstones_key": m.tombstones_key,
        "claimed": m.claimed,
        "claimed_uuid": m.claimed_uuid,
        "claimed_from": m.claimed_from,
    });
    if let Some(b) = &m.catalog_base {
        v["base_main"] = b.main.unwrap_or(-1).into();
        v["base_uuid"] = b.uuid.clone().into();
    }
    v.to_string()
}

/// The adoption's record as its file holds it ([`ADOPTED_RECORD`]): its snapshot in the table,
/// the table's version it was built on, and its claim of the rebuild (what
/// [`read_by_adoption`] tells a late commit by).
pub fn record_text(m: &AdoptionMarker) -> String {
    serde_json::json!({
        "snapshot_id": m.snapshot_id,
        "base_version": m.base_version,
        "claimed": m.claimed,
        "claimed_uuid": m.claimed_uuid,
        "claimed_from": m.claimed_from,
    })
    .to_string()
}

/// What tells a commit of a table's version (`metadata`, its metadata file's bytes) from another
/// commit made at the same version: a digest of that file, `sha256:` and its hex. Two commits
/// of one version prepared apart differ in their files, even where neither makes a snapshot and
/// both record the same millisecond (two expiries planned at once keep the same current
/// snapshot, but not the same history). Two with the same file name the same files.
pub fn commit_identity(metadata: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    format!("{COMMIT_IDENTITY}{:x}", Sha256::digest(metadata))
}

/// What a [`commit_identity`] begins with: an identity in another form (an earlier one, of a
/// commit's time and current snapshot) tells no commit.
const COMMIT_IDENTITY: &str = "sha256:";

/// Whether an adoption read a commit to its rebuild that finds the adoption's record
/// ([`read_by_adoption`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdoptionRead {
    /// It did, or the record (an earlier build's) cannot say it did not: the commit's files are
    /// the table's.
    Read,
    /// It did not: the commit came at or past the claim, is another table's, or was made at the
    /// version the adoption read once the clean-up had removed the one it read.
    NotRead,
    /// The record cannot tell: a commit below the version the adoption read, which may be one
    /// a later commit was built on (read), or one made there once the clean-up had removed the
    /// rebuild's metadata (not); or one at that version, which the record names no
    /// [`commit_identity`] to tell by.
    Unknown,
}

/// Whether the adoption whose record a commit to its rebuild finds (`record`, the file's bytes)
/// read that commit (of `version`; `metadata`, its metadata file's bytes).
///
/// - **Not read:** at or past the version the adoption's claim took; a commit of another table
///   (another `table-uuid`); or one at the version the claim was made from whose metadata file
///   is not the one the adoption read there ([`AdoptionMarker::claimed_from`]). A commit there
///   can be made again only once the clean-up has removed the one read: a writer (a step, an
///   expiry) stalled before its create, while another made that version and the adoption ran.
/// - **Read:** the commit at the version the claim was made from whose metadata file is the one
///   the adoption read; or any commit below the claim that a record naming no claim finds (an
///   earlier build's).
/// - **Unknown:** a commit further below, as the record does not say what the adoption read at
///   that version; or one at the version read that a record names no [`commit_identity`] for
///   (or one in another form).
pub fn read_by_adoption(record: &[u8], version: u64, metadata: &[u8]) -> AdoptionRead {
    let r: serde_json::Value = serde_json::from_slice(record).unwrap_or_default();
    let claimed = r["claimed"].as_u64();
    if claimed.is_some_and(|c| version >= c) {
        return AdoptionRead::NotRead;
    }
    let meta: serde_json::Value = serde_json::from_slice(metadata).unwrap_or_default();
    if let (Some(claimed_uuid), Some(uuid)) =
        (r["claimed_uuid"].as_str(), meta["table-uuid"].as_str())
    {
        if uuid != claimed_uuid {
            return AdoptionRead::NotRead;
        }
    }
    let Some(claimed) = claimed else {
        return AdoptionRead::Read;
    };
    if version + 1 < claimed {
        return AdoptionRead::Unknown;
    }
    match r["claimed_from"].as_str() {
        Some(from) if from.starts_with(COMMIT_IDENTITY) => {
            match from == commit_identity(metadata) {
                true => AdoptionRead::Read,
                false => AdoptionRead::NotRead,
            }
        }
        _ => AdoptionRead::Unknown,
    }
}

/// The marker written whole beside it, under a name of its own: a crash leaves no half-written
/// marker, only a file the metadata's removal takes with it.
fn staged_marker(rebuild_dir: &Path, m: &AdoptionMarker) -> Result<std::path::PathBuf> {
    let tmp = rebuild_dir
        .join("metadata")
        .join(format!("{ADOPTION_MARKER}.{}.tmp", Uuid::new_v4()));
    // On disk before it is linked or renamed into place: a crash after the commit leaves the
    // whole marker, not an empty one.
    std::fs::File::create(&tmp)
        .and_then(|mut f| {
            std::io::Write::write_all(&mut f, marker_text(m).as_bytes())?;
            f.sync_all()
        })
        .map_err(|e| {
            let _ = std::fs::remove_file(&tmp);
            err(format!("{} cannot be written: {e}", tmp.display()))
        })?;
    Ok(tmp)
}

/// Make the marker where there is none: linked into place, which fails if one is there. On a
/// file system without links, created where there is none and written (a crash while it is
/// written leaves it half, which a run again refuses to read, and says what to do).
fn create_marker(rebuild_dir: &Path, rebuild_base: &str, m: &AdoptionMarker) -> Result<()> {
    let path = rebuild_dir.join("metadata").join(ADOPTION_MARKER);
    let tmp = staged_marker(rebuild_dir, m)?;
    let linked = std::fs::hard_link(&tmp, &path);
    let _ = std::fs::remove_file(&tmp);
    let made = match linked {
        Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists => std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .and_then(|mut f| {
                let wrote = std::io::Write::write_all(&mut f, marker_text(m).as_bytes())
                    .and_then(|()| f.sync_all());
                if wrote.is_err() {
                    let _ = std::fs::remove_file(&path);
                }
                wrote
            }),
        linked => linked,
    };
    match made {
        Ok(()) => {
            sync_dir(&rebuild_dir.join("metadata"));
            Ok(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Err(err(format!(
            "another adoption of the rebuild at {rebuild_base} began meanwhile (its marker \
             {} appeared): run `sync adopt` again once it is done",
            path.display()
        ))),
        Err(e) => Err(err(format!("{} cannot be made: {e}", path.display()))),
    }
}

fn replace_marker(rebuild_dir: &Path, m: &AdoptionMarker) -> Result<()> {
    let path = rebuild_dir.join("metadata").join(ADOPTION_MARKER);
    let tmp = staged_marker(rebuild_dir, m)?;
    std::fs::rename(&tmp, &path).map_err(|e| {
        let _ = std::fs::remove_file(&tmp);
        err(format!("{} cannot be written: {e}", path.display()))
    })?;
    sync_dir(&rebuild_dir.join("metadata"));
    Ok(())
}

/// A directory's entries on disk (a file linked or renamed into it), where the platform lets a
/// directory be synced: a marker in place survives a crash with it.
fn sync_dir(dir: &Path) {
    if let Ok(d) = std::fs::File::open(dir) {
        let _ = d.sync_all();
    }
}

/// Whether a table's metadata has the snapshot `id`.
pub fn has_snapshot(meta: &serde_json::Value, id: i64) -> bool {
    meta["snapshots"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|s| s["snapshot-id"].as_i64() == Some(id))
}

/// Every data and delete file any snapshot of a table names: its manifests' entries, of any
/// status. An adoption's clean-up deletes the rebuild's files no snapshot of the table names.
pub fn files_named<F: TableFiles>(
    files: &F,
    meta: &serde_json::Value,
) -> Result<std::collections::HashSet<String>> {
    let mut out = std::collections::HashSet::new();
    let mut manifests = std::collections::HashSet::new();
    for s in meta["snapshots"].as_array().into_iter().flatten() {
        let Some(list) = s["manifest-list"].as_str() else {
            continue;
        };
        for m in read_manifest_list(&files.read(list)?)? {
            if !manifests.insert(m.path.clone()) {
                continue;
            }
            for e in read_manifest_entries(&files.read(&m.path)?)? {
                out.insert(e.file_path);
            }
        }
    }
    Ok(out)
}

/// Delete the files `paths` names that lie under the rebuild (as recorded), resolved through
/// its files. Returns how many it deleted, and how many it could not; one it cannot resolve is
/// left (it is no file of the rebuild's), and each is said on the log.
fn drop_named<'a>(
    rebuilds: &LocalTableFiles,
    rebuild_base: &str,
    paths: impl Iterator<Item = &'a String>,
) -> Dropped {
    let mut out = Dropped::default();
    // Resolved here too, whatever form the caller gave it in.
    let rebuild_root = std::fs::canonicalize(rebuild_base)
        .unwrap_or_else(|_| std::path::PathBuf::from(rebuild_base));
    for path in paths {
        // A path the rebuild records under another prefix (its directory reached otherwise
        // when it was made): not deleted, as it is not known to be the rebuild's.
        if !under_base(rebuild_base, path) {
            out.left += 1;
            tracing::warn!(file = %path, rebuild = %rebuild_base,
                "a file the rebuild names is not recorded under it: left");
            continue;
        }
        let local = match rebuilds.resolve(path) {
            Ok(p) => p,
            Err(e) => {
                out.left += 1;
                tracing::warn!(file = %path, error = %e, "a rebuild's file was not resolved: left");
                continue;
            }
        };
        // Where it is, links resolved: a directory inside the rebuild that is a link could
        // lead a recorded path out of it. Its directory gone, so is the file. (Resolved, then
        // removed: something changing the rebuild's directories in between is not guarded
        // against; the paths come only from the rebuild's own metadata, and stay so.)
        match local.parent().map(std::fs::canonicalize) {
            Some(Ok(dir)) if dir.starts_with(&rebuild_root) => {}
            Some(Err(e)) if e.kind() == std::io::ErrorKind::NotFound => continue,
            _ => {
                out.left += 1;
                tracing::warn!(file = %local.display(), rebuild = %rebuild_base,
                    "a file the rebuild names is, links resolved, not under it: left");
                continue;
            }
        }
        match std::fs::remove_file(&local) {
            Ok(()) => out.dropped += 1,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                out.failed += 1;
                tracing::warn!(file = %local.display(), error = %e,
                    "a file the rebuild did not adopt was not deleted");
            }
        }
    }
    out
}

/// Remove the rebuild's metadata: it is no table's once adopted. The marker goes last of its
/// files, so a removal that stops short leaves the marker (a run again finishes it). The lock
/// is the run's own [`Lock`]'s to remove as the run ends, with `metadata/` then empty (no
/// table: `sync --into` refuses it): removed here, a second run could take it before the
/// first's guard removed it again, that second run's lock and all.
fn remove_metadata(rebuild_dir: &Path) -> Result<()> {
    let dir = rebuild_dir.join("metadata");
    let gone = |e: &std::io::Error| e.kind() == std::io::ErrorKind::NotFound;
    let removed = (|| -> std::io::Result<()> {
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            if entry.file_name() == ADOPTION_MARKER || entry.file_name() == ADOPTION_LOCK {
                continue;
            }
            let removed = if entry.file_type()?.is_dir() {
                std::fs::remove_dir_all(entry.path())
            } else {
                std::fs::remove_file(entry.path())
            };
            removed.or_else(|e| if gone(&e) { Ok(()) } else { Err(e) })?;
        }
        std::fs::remove_file(dir.join(ADOPTION_MARKER)).or_else(|e| {
            if gone(&e) {
                Ok(())
            } else {
                Err(e)
            }
        })
    })();
    match removed {
        Ok(()) => Ok(()),
        Err(e) if gone(&e) => Ok(()),
        Err(e) => Err(err(format!(
            "the rebuild's metadata {} was not all removed: {e}",
            dir.display()
        ))),
    }
}

/// Whether `path` lies strictly under the directory `base`: as written, with no `.` or `..`
/// segment (a path a rebuild's metadata records is a string, never resolved here). A URL is
/// compared so too: `s3://b/t` and `s3://b/t/data/f.parquet`.
pub fn under_base(base: &str, path: &str) -> bool {
    path.strip_prefix(base)
        .is_some_and(|rest| rest.starts_with('/') && rest.len() > 1)
        && !path.split('/').any(|s| s == ".." || s == ".")
}

/// The name a rebuild records its tombstone file under ([`TombstoneRef::key`]), refused unless
/// it is a path under the rebuild: table-relative, never absolute and never climbing.
pub fn check_tombstones_key(key: &str) -> Result<()> {
    if key.starts_with('/') || key.contains("://") || key.split('/').any(|s| s == ".." || s == ".")
    {
        return Err(err(format!(
            "the rebuild names its tombstone file as {key:?}, which is not a path under it"
        )));
    }
    Ok(())
}

/// A rebuild's tombstone file (`bytes`, read from `from`), written again to `out` as the
/// table's file `key`, stamped with the adoption's snapshot and sequence number. A `v2` file is
/// not decoded: `Tombstones::from_puffin` keeps its runs as their bytes, and
/// `Tombstones::write_to` with no changes copies each run as its bytes (`tombstones.rs`, its
/// test `a_run_no_change_touches_is_copied_as_its_bytes`). A `v1` file (an older build's) is
/// decoded whole once, as a merge of it would.
pub fn rewrite_tombstone_file<W: std::io::Write>(
    from: &str,
    bytes: Vec<u8>,
    key: &str,
    snapshot_id: i64,
    seq: i64,
    out: &mut W,
) -> Result<TombstoneRef> {
    let set = Tombstones::from_puffin(from, bytes, i64::MIN)?;
    let (written, size) = set.write_to(out, snapshot_id, seq)?;
    Ok(TombstoneRef {
        key: key.to_string(),
        count: written.live,
        bytes: size.bytes,
        footer_bytes: size.footer,
        snapshot_id,
        sequence_number: seq,
    })
}

/// The rebuild's tombstone file, written again under the table's `metadata/`, stamped with the
/// adoption's snapshot and sequence number ([`rewrite_tombstone_file`]). The file is read whole
/// (a file's worth of memory).
fn rewrite_tombstones(
    table_dir: &Path,
    rebuild_dir: &Path,
    t: &TombstoneRef,
    key: &str,
    snapshot_id: i64,
    seq: i64,
) -> Result<TombstoneRef> {
    // A key is table-relative: an absolute one, or one that climbs, names another file.
    check_tombstones_key(&t.key)?;
    let from = rebuild_dir.join(&t.key);
    // Under the rebuild with links resolved, as its data files' directories are: a directory on
    // the way that is a link would have the table copy a tombstone file from elsewhere.
    if let Some(dir) = from.parent() {
        let cannot = |e: std::io::Error| {
            err(format!(
                "the rebuild's tombstone file {} cannot be found ({e}): nothing is adopted",
                from.display()
            ))
        };
        let root = std::fs::canonicalize(rebuild_dir).map_err(cannot)?;
        let resolved = std::fs::canonicalize(dir).map_err(cannot)?;
        if !resolved.starts_with(&root) {
            return Err(err(format!(
                "the rebuild's tombstone file {} lies, links resolved, outside it (in {}): \
                 nothing is adopted",
                from.display(),
                resolved.display()
            )));
        }
    }
    let bytes = read_own(&from).map_err(|why| {
        err(format!(
            "the rebuild's tombstone file {} {why}: nothing is adopted",
            from.display()
        ))
    })?;
    let local = table_dir.join(key);
    // Made here, where there is none: a file of that name already there is not this run's.
    let f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&local)
        .map_err(|e| err(format!("{} cannot be made: {e}", local.display())))?;
    let wrote = (|| {
        let mut out = std::io::BufWriter::with_capacity(1 << 20, f);
        let wrote = rewrite_tombstone_file(
            &from.display().to_string(),
            bytes,
            key,
            snapshot_id,
            seq,
            &mut out,
        )?;
        // On disk before the snapshot that names it is committed.
        let f = out.into_inner().map_err(|e| err(e.to_string()))?;
        f.sync_all().map_err(|e| err(e.to_string()))?;
        Ok(wrote)
    })();
    if wrote.is_err() {
        let _ = std::fs::remove_file(&local);
    }
    wrote
}

/// A file of the rebuild's own, read whole: refused if it is a link (it would be another's),
/// or if the file opened is not the one looked at (one put in its place in between, a link
/// among them: on Unix, its device and inode are compared).
fn read_own(path: &Path) -> std::result::Result<Vec<u8>, OwnErr> {
    use std::io::Read as _;
    let mut f = open_own(path)?;
    let mut bytes = Vec::new();
    f.read_to_end(&mut bytes)
        .map_err(|e| OwnErr::Io(e.to_string()))?;
    Ok(bytes)
}

/// Why a file of the rebuild's own was not opened ([`open_own`]).
#[derive(Debug, PartialEq, Eq)]
enum OwnErr {
    /// There is none.
    Missing,
    /// It is a link.
    Link,
    /// It is no plain file (a FIFO, a directory, a device).
    NotFile,
    /// The file opened is not the one looked at: another put in its place meanwhile.
    Changed,
    Io(String),
}

impl std::fmt::Display for OwnErr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OwnErr::Missing => f.write_str("is not there"),
            OwnErr::Link => f.write_str("is a link"),
            OwnErr::NotFile => f.write_str("is not a plain file"),
            OwnErr::Changed => {
                f.write_str("changed as it was opened (another file, or a link, put in its place)")
            }
            OwnErr::Io(e) => write!(f, "cannot be read: {e}"),
        }
    }
}

/// Open a file of the rebuild's own for reading: a plain file, not a link. On Unix it is opened
/// without following a link or waiting on a FIFO, and the opened file must be the plain file
/// looked at, so a swap after the look is caught on the handle rather than followed or waited
/// on. Elsewhere the look is all there is.
fn open_own(path: &Path) -> std::result::Result<std::fs::File, OwnErr> {
    let io = |e: std::io::Error| {
        if e.kind() == std::io::ErrorKind::NotFound {
            OwnErr::Missing
        } else {
            OwnErr::Io(e.to_string())
        }
    };
    let seen = std::fs::symlink_metadata(path).map_err(io)?;
    if seen.file_type().is_symlink() {
        return Err(OwnErr::Link);
    }
    // A plain file: opening another kind (a FIFO) could wait for ever.
    if !seen.file_type().is_file() {
        return Err(OwnErr::NotFile);
    }
    #[cfg(unix)]
    let f = {
        use std::os::unix::fs::OpenOptionsExt as _;
        std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
            .map_err(|e| match e.raw_os_error() {
                Some(libc::ELOOP) => OwnErr::Link,
                _ => io(e),
            })?
    };
    #[cfg(not(unix))]
    let f = std::fs::File::open(path).map_err(io)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        let opened = f.metadata().map_err(io)?;
        if !opened.file_type().is_file() {
            return Err(OwnErr::NotFile);
        }
        if (opened.dev(), opened.ino()) != (seen.dev(), seen.ino()) {
            return Err(OwnErr::Changed);
        }
    }
    Ok(f)
}

/// The rebuild's files as `live_files` reads them (its manifests and position-delete files),
/// each opened as [`open_own`] opens one: one that is a link, or no plain file (a FIFO would
/// hold the read for ever), is refused before anything is read from it, as `check_paths`
/// refuses the files it adopts.
struct OwnFiles<'a>(&'a LocalTableFiles);

impl OwnFiles<'_> {
    fn open(&self, path: &str) -> Result<std::fs::File> {
        let local = self.0.resolve(path)?;
        open_own(&local).map_err(|why| {
            err(match why {
                OwnErr::Link => format!(
                    "the rebuild's file {path} is a link: the table would read a file \
                     elsewhere. Nothing is adopted"
                ),
                why => format!("the rebuild's file {path} {why}: nothing is adopted"),
            })
        })
    }
}

impl TableFiles for OwnFiles<'_> {
    fn read(&self, path: &str) -> Result<Vec<u8>> {
        use std::io::Read as _;
        let mut bytes = Vec::new();
        self.open(path)?
            .read_to_end(&mut bytes)
            .map_err(|e| err(format!("the rebuild's file {path} cannot be read: {e}")))?;
        Ok(bytes)
    }
    fn size(&self, path: &str) -> Result<u64> {
        Ok(self
            .open(path)?
            .metadata()
            .map_err(|e| err(format!("the rebuild's file {path} cannot be read: {e}")))?
            .len())
    }
    fn read_ranges(
        &self,
        path: &str,
        ranges: &[std::ops::Range<u64>],
    ) -> Result<Vec<bytes::Bytes>> {
        use std::io::{Read as _, Seek as _, SeekFrom};
        let mut f = self.open(path)?;
        let len = f
            .metadata()
            .map_err(|e| err(format!("the rebuild's file {path} cannot be read: {e}")))?
            .len();
        ranges
            .iter()
            .map(|r| {
                // Within the file, checked before anything is made for it: a range comes from
                // the rebuild's own bytes (a Parquet footer), which this reads as untrusted.
                if r.end < r.start || r.end > len {
                    return Err(err(format!(
                        "the rebuild's file {path} is asked for bytes {}..{} of {len}: it is \
                         not what its metadata says. Nothing is adopted",
                        r.start, r.end
                    )));
                }
                let mut buf = vec![0u8; (r.end - r.start) as usize];
                f.seek(SeekFrom::Start(r.start))
                    .and_then(|_| f.read_exact(&mut buf))
                    .map_err(|e| err(format!("the rebuild's file {path} cannot be read: {e}")))?;
                Ok(bytes::Bytes::from(buf))
            })
            .collect()
    }
    fn readers(&self) -> usize {
        self.0.readers()
    }
}

struct Build<'a> {
    base: &'a str,
    table: &'a crate::PriorTable,
    fields: &'a [crate::IceField],
    old_data: &'a [ManifestEntry],
    old_deletes: &'a [ManifestEntry],
    new_data: &'a [ManifestEntry],
    new_deletes: &'a [ManifestEntry],
    snapshot_id: i64,
    seq: i64,
    tags: SnapshotTags,
}

/// The manifests, manifest list and metadata of the adoption's snapshot: a data manifest that
/// adds the rebuild's data files and deletes the table's, and (when either has any) a delete
/// manifest that does the same for position-delete files.
fn build(b: &Build) -> Result<MetadataArtifacts> {
    let meta = &b.table.metadata;
    let schema_json = metadata::schema_json(b.fields).to_string();
    let partition_fields = table_partition_fields(meta, b.fields)?;
    let rows = |es: &[ManifestEntry]| -> i64 { es.iter().map(|e| e.record_count).sum() };

    // One manifest of one content: the rebuild's files ADDED (with this snapshot's sequence
    // number, inherited), the table's DELETED (with their own).
    let manifest = |content: ManifestContent,
                    added: &[ManifestEntry],
                    removed: &[ManifestEntry],
                    suffix: &str|
     -> Result<(String, Vec<u8>, ManifestFileEntry)> {
        let added_meta: Vec<DataFileMeta> = added.iter().map(ManifestEntry::file_meta).collect();
        let removed_meta: Vec<DataFileMeta> =
            removed.iter().map(ManifestEntry::file_meta).collect();
        let mut entries: Vec<EntryOut> = added
            .iter()
            .zip(&added_meta)
            .map(|(e, file)| EntryOut {
                status: EntryStatus::Added,
                snapshot_id: b.snapshot_id,
                sequence_number: None,
                file_sequence_number: None,
                file,
                format: e.file_format.as_str(),
                content: content.id(),
                equality_ids: &[],
            })
            .collect();
        entries.extend(
            removed
                .iter()
                .zip(&removed_meta)
                .map(|(e, f)| e.carried(EntryStatus::Deleted, f, b.snapshot_id)),
        );
        let bytes = avro::write_manifest_entries(
            &entries,
            &partition_fields,
            &schema_json,
            content,
            *Uuid::new_v4().as_bytes(),
        )?;
        let key = format!("metadata/{}-{suffix}.avro", Uuid::new_v4());
        let entry = ManifestFileEntry {
            path: join_location(b.base, &key),
            length: bytes.len() as i64,
            // Spec 0 only: `writable_spec_fields` refused the table (and the rebuild) if its
            // default spec is another.
            partition_spec_id: 0,
            content: content.id(),
            sequence_number: b.seq,
            min_sequence_number: b.seq,
            added_snapshot_id: b.snapshot_id,
            added_files: added.len() as i32,
            existing_files: 0,
            deleted_files: removed.len() as i32,
            added_rows: rows(added),
            existing_rows: 0,
            deleted_rows: rows(removed),
            partitions: None,
        };
        Ok((key, bytes, entry))
    };

    let (manifest_key, manifest_bytes, data_entry) =
        manifest(ManifestContent::Data, b.new_data, b.old_data, "m0")?;
    let mut manifests = vec![data_entry];
    let delete_manifest = if b.new_deletes.is_empty() && b.old_deletes.is_empty() {
        None
    } else {
        let (key, bytes, entry) = manifest(
            ManifestContent::PositionDeletes,
            b.new_deletes,
            b.old_deletes,
            "m1",
        )?;
        manifests.push(entry);
        Some((key, bytes))
    };
    let manifest_list_bytes = avro::write_manifest_list(&manifests, *Uuid::new_v4().as_bytes());
    let manifest_list_key = format!("metadata/snap-{}-1-{}.avro", b.snapshot_id, Uuid::new_v4());
    let manifest_list_uri = join_location(b.base, &manifest_list_key);

    let counts = SnapshotCounts {
        added_data_files: b.new_data.len() as i64,
        added_records: rows(b.new_data),
        added_delete_files: b.new_deletes.len() as i64,
        added_position_deletes: rows(b.new_deletes),
        removed_data_files: b.old_data.len() as i64,
        removed_records: rows(b.old_data),
        removed_delete_files: b.old_deletes.len() as i64,
        removed_position_deletes: rows(b.old_deletes),
        total_data_files: b.new_data.len() as i64,
        total_records: rows(b.new_data),
        total_delete_files: b.new_deletes.len() as i64,
        total_position_deletes: rows(b.new_deletes),
        replace: false,
        ..SnapshotCounts::default()
    };
    let version = b.table.version + 1;
    let metadata_value = metadata::append_snapshot(&AppendInput {
        prior: meta,
        base_location: b.base,
        prior_version: b.table.version,
        snapshot_id: b.snapshot_id,
        sequence_number: b.seq,
        timestamp_ms: crate::snapshot_timestamp_ms(),
        manifest_list_path: &manifest_list_uri,
        counts,
        schema_fields: b.fields,
        tags: &b.tags,
    })?;
    // An `overwrite`, as the adoption is, whatever the counts (a table with no live file would
    // make it read as an `append`).
    let mut metadata_value = metadata_value;
    if let Some(snap) = metadata_value["snapshots"].as_array_mut().and_then(|ss| {
        ss.iter_mut()
            .find(|s| s["snapshot-id"].as_i64() == Some(b.snapshot_id))
    }) {
        snap["summary"]["operation"] = serde_json::json!("overwrite");
    }
    let metadata_bytes =
        serde_json::to_vec_pretty(&metadata_value).map_err(|e| err(e.to_string()))?;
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
        snapshot_id: b.snapshot_id,
        version,
    })
}

/// A table's live files as an adoption reads them ([`adoption_files`]): the table's, which it
/// removes, or the rebuild's, which it adds.
pub struct AdoptionFiles(crate::merge::LiveFiles);

impl AdoptionFiles {
    /// Every live data and delete file's path, as its manifest records it.
    pub fn paths(&self) -> impl Iterator<Item = &str> {
        self.0
            .data
            .iter()
            .chain(&self.0.delete_files)
            .map(|e| e.file_path.as_str())
    }
}

/// A table's live files (its current snapshot's), refused if it carries an equality delete, as
/// by every merge.
pub fn adoption_files<F: TableFiles>(
    files: &F,
    table: &crate::PriorTable,
) -> Result<AdoptionFiles> {
    live_files(files, table).map(AdoptionFiles)
}

/// A new snapshot's id, for an adoption that is not begun again.
pub fn adoption_snapshot_id() -> i64 {
    snapshot_id_from_uuid(&Uuid::new_v4())
}

/// The sequence number the adoption's snapshot takes in `table`: the next.
pub fn adoption_sequence(table: &crate::PriorTable) -> Result<i64> {
    Ok(last_sequence_number(&table.metadata)? + 1)
}

/// What an adoption's snapshot is made of ([`adoption_artifacts`]).
pub struct AdoptionSnapshot<'a> {
    /// The table's location, as its new files are named.
    pub base: &'a str,
    pub table: &'a crate::PriorTable,
    pub shape: &'a AdoptionShape,
    /// The table's live files, removed, and the rebuild's, added.
    pub old: &'a AdoptionFiles,
    pub new: &'a AdoptionFiles,
    pub snapshot_id: i64,
    pub seq: i64,
    /// The rebuild's tombstones, written again as the table's; `None` when it has none.
    pub tombstones: Option<&'a TombstoneRef>,
}

/// The manifests, manifest list and metadata of an adoption's snapshot (see the module's
/// documentation): the same wherever the table is.
pub fn adoption_artifacts(s: &AdoptionSnapshot<'_>) -> Result<MetadataArtifacts> {
    build(&Build {
        base: s.base,
        table: s.table,
        fields: &s.shape.fields,
        old_data: &s.old.0.data,
        old_deletes: &s.old.0.delete_files,
        new_data: &s.new.0.data,
        new_deletes: &s.new.0.delete_files,
        snapshot_id: s.snapshot_id,
        seq: s.seq,
        tags: SnapshotTags {
            changes_order: s.shape.order.clone(),
            tombstones_none: s.tombstones.is_none(),
            tombstones: s.tombstones.cloned(),
            properties: s.shape.properties.clone(),
            ..SnapshotTags::default()
        },
    })
}

/// What an adoption that committed did: its snapshot and version, the files it removed and
/// added, and the tombstones the table has from it on. The clean-up's counts are the caller's.
pub fn adopted_summary(
    snapshot_id: i64,
    version: Option<u64>,
    old: &AdoptionFiles,
    new: &AdoptionFiles,
    tombstones: Option<&TombstoneRef>,
) -> AdoptSummary {
    let rows = |es: &[ManifestEntry]| -> i64 { es.iter().map(|e| e.record_count).sum() };
    AdoptSummary {
        snapshot_id,
        version,
        data_files_removed: old.0.data.len() as u64,
        delete_files_removed: old.0.delete_files.len() as u64,
        data_files_added: new.0.data.len() as u64,
        delete_files_added: new.0.delete_files.len() as u64,
        records_added: rows(&new.0.data),
        position_deletes_added: rows(&new.0.delete_files),
        tombstones: tombstones.map_or(0, |t| t.count),
        ..AdoptSummary::default()
    }
}

#[cfg(test)]
mod tests {
    use super::{
        create_marker, is_tombstones_key, landed, lock_holder_runs, read_marker, this_host,
        under_base, AdoptionMarker, Landed, Lock, ADOPTION_LOCK,
    };
    use serde_json::json;
    use std::path::Path;

    /// A commit to a rebuild that finds its adoption's record is taken back, its metadata file
    /// removed, only when the adoption did not read it: at or past the version its claim took,
    /// a commit of another table, or one at the version read whose metadata file is not the one
    /// read (though it records the same time and current snapshot). The commit read is kept, as
    /// is one a record that names no claim finds; one below the version read cannot be told, nor
    /// one at it by a record that names nothing to tell the commit read by, and each fails
    /// keeping its file; a commit to a rebuild not adopted stands; and a rebuild written by a
    /// path that names no `resync` is looked at too.
    #[test]
    fn a_commit_to_a_rebuild_after_its_adoption_is_taken_back() {
        let dir = std::env::temp_dir().join(format!("ss-adopt-back-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let rebuild = dir.join("orders/resync/r1");
        std::fs::create_dir_all(rebuild.join("metadata")).unwrap();
        let ours = json!({ "table-uuid": "u" }).to_string().into_bytes();
        crate::publish_metadata_local(&rebuild, 1, &ours).unwrap();
        assert!(
            rebuild.join(crate::metadata_key(1)).is_file(),
            "a rebuild not adopted takes its commit"
        );

        let record =
            json!({ "snapshot_id": 9, "base_version": 4, "claimed": 3, "claimed_uuid": "u" });
        std::fs::write(rebuild.join(super::ADOPTED_RECORD), record.to_string()).unwrap();
        let u = crate::publish_local(&rebuild, 2, &ours).unwrap_err();
        assert!(
            u.error.to_string().contains("cannot be told"),
            "{}",
            u.error
        );
        assert!(u.keep, "{}", u.error);
        assert!(
            rebuild.join(crate::metadata_key(2)).is_file(),
            "at the version read, with nothing to tell the commit read by: kept"
        );
        let e = crate::publish_metadata_local(&rebuild, 3, &ours)
            .unwrap_err()
            .to_string();
        assert!(e.contains("taken back"), "{e}");
        assert!(!rebuild.join(crate::metadata_key(3)).exists());

        // A table made again where the rebuild was: none the adoption read, whatever version.
        let again = dir.join("orders/resync/r2");
        std::fs::create_dir_all(again.join("metadata")).unwrap();
        std::fs::write(again.join(super::ADOPTED_RECORD), record.to_string()).unwrap();
        let other = json!({ "table-uuid": "v" }).to_string().into_bytes();
        let e = crate::publish_metadata_local(&again, 1, &other)
            .unwrap_err()
            .to_string();
        assert!(e.contains("taken back"), "{e}");
        assert!(!again.join(crate::metadata_key(1)).exists());

        // A record that names no claim (an earlier build's) cannot tell: kept.
        std::fs::write(again.join(super::ADOPTED_RECORD), b"{}").unwrap();
        crate::publish_metadata_local(&again, 1, &other).unwrap();
        assert!(again.join(crate::metadata_key(1)).is_file());

        // A record that tells the commit read at the version the claim was made from (5, the
        // claim 6): that commit is kept; another made at 5 (once the clean-up removed the one
        // read) is taken back; one below 5 cannot be told, and fails keeping its file.
        let told = dir.join("orders/resync/r3");
        std::fs::create_dir_all(told.join("metadata")).unwrap();
        let commit = |at: i64, snapshot: i64| json!({ "table-uuid": "u", "last-updated-ms": at, "current-snapshot-id": snapshot });
        let read = commit(1000, 7);
        let bytes = |m: &serde_json::Value| m.to_string().into_bytes();
        let record = json!({ "snapshot_id": 9, "base_version": 4, "claimed": 6,
            "claimed_uuid": "u", "claimed_from": super::commit_identity(&bytes(&read)) });
        std::fs::write(told.join(super::ADOPTED_RECORD), record.to_string()).unwrap();
        crate::publish_metadata_local(&told, 5, &bytes(&read)).unwrap();
        assert!(told.join(crate::metadata_key(5)).is_file(), "the one read");
        std::fs::remove_file(told.join(crate::metadata_key(5))).unwrap();
        // The last: the time and current snapshot of the one read, other history (an expiry
        // planned in its millisecond that keeps less).
        let mut same_time = read.clone();
        same_time["snapshots"] = json!([{ "snapshot-id": 7 }]);
        for late in [commit(1001, 8), commit(1000, 8), commit(1001, 7), same_time] {
            let u = crate::publish_local(&told, 5, &bytes(&late)).unwrap_err();
            assert!(
                u.error.to_string().contains("none the adoption read"),
                "{}",
                u.error
            );
            assert!(!u.keep, "{}", u.error);
            assert!(!told.join(crate::metadata_key(5)).exists());
        }
        let u = crate::publish_local(&told, 4, &bytes(&commit(900, 6))).unwrap_err();
        assert!(
            u.error.to_string().contains("cannot be told"),
            "{}",
            u.error
        );
        assert!(u.keep, "{}", u.error);
        assert!(told.join(crate::metadata_key(4)).is_file());
        // A record that names nothing to tell the commit read by, or names it in another form
        // (its time and current snapshot, as a build in between did), cannot tell it.
        for from in [json!(null), json!("1000/7")] {
            let mut r = record.clone();
            r["claimed_from"] = from;
            assert_eq!(
                super::read_by_adoption(r.to_string().as_bytes(), 5, &bytes(&read)),
                super::AdoptionRead::Unknown,
                "{r}"
            );
        }

        // A rebuild written by a path that names no `resync` (through a link here; one relative
        // to its `resync/` alike) is looked at all the same.
        #[cfg(unix)]
        {
            let real = dir.join("orders/resync/r4");
            std::fs::create_dir_all(real.join("metadata")).unwrap();
            std::fs::write(real.join(super::ADOPTED_RECORD), record.to_string()).unwrap();
            let link = dir.join("linked");
            std::os::unix::fs::symlink(&real, &link).unwrap();
            let e = crate::publish_metadata_local(&link, 6, &bytes(&commit(1002, 9)))
                .unwrap_err()
                .to_string();
            assert!(e.contains("taken back"), "{e}");
            assert!(!real.join(crate::metadata_key(6)).exists());
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A run's lock goes as it ends only while it is that run's: one removed as the run went on
    /// (an operator taking it for stopped) and taken by another run is left to that run.
    #[test]
    fn a_runs_lock_is_removed_only_while_it_is_that_runs() {
        let dir = std::env::temp_dir().join(format!("ss-adopt-lock-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("metadata")).unwrap();
        let lock = dir.join("metadata").join(ADOPTION_LOCK);
        let first = Lock::take(&dir, "r").unwrap();
        assert!(Lock::take(&dir, "r").is_err());
        std::fs::remove_file(&lock).unwrap();
        let second = Lock::take(&dir, "r").unwrap();
        drop(first);
        assert!(
            lock.is_file(),
            "the second run's lock was removed by the first"
        );
        drop(second);
        assert!(!lock.exists());
        // Its emptied `metadata/` with it, as before.
        assert!(!dir.join("metadata").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_failed_commit_is_undone_only_when_the_table_read_back_says_it_did_not_land() {
        let meta = json!({"snapshots": [{"snapshot-id": 7}]});
        assert_eq!(landed(Ok(Some(meta.clone())), 7), Landed::Yes);
        assert_eq!(landed(Ok(Some(meta)), 8), Landed::No);
        assert!(matches!(landed(Ok(None), 7), Landed::Unknown(_)));
        let e = shapeshift_core::ShapeError::Sink("disk".into());
        assert!(matches!(landed(Err(e), 7), Landed::Unknown(w) if w.contains("disk")));
    }

    #[test]
    fn a_marker_is_made_only_where_there_is_none() {
        let dir = std::env::temp_dir().join(format!("ss-adopt-marker-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("metadata")).unwrap();
        let m = |id| AdoptionMarker {
            snapshot_id: id,
            base_version: 3,
            files_dropped: false,
            tombstones_key: Some("metadata/tombstones-a.puffin".to_string()),
            claimed: Some(4),
            claimed_uuid: Some("u".to_string()),
            claimed_from: Some("17/3".to_string()),
            catalog_base: None,
        };
        create_marker(&dir, "r", &m(1)).unwrap();
        assert_eq!(read_marker(&dir).unwrap().unwrap(), m(1), "read as written");
        let e = create_marker(&dir, "r", &m(2)).unwrap_err().to_string();
        assert!(e.contains("began meanwhile"), "{e}");
        assert_eq!(read_marker(&dir).unwrap().unwrap().snapshot_id, 1);
        // Nothing staged is left beside it.
        assert_eq!(std::fs::read_dir(dir.join("metadata")).unwrap().count(), 1);
        // A marker naming a tombstone file anywhere but an adoption's own is not read.
        for bad in [
            "../x.puffin",
            "metadata/../../x.puffin",
            "data/a.parquet",
            "metadata/tombstones-.puffin",
        ] {
            assert!(!is_tombstones_key(bad), "{bad}");
            std::fs::write(
                dir.join("metadata").join(super::ADOPTION_MARKER),
                json!({ "snapshot_id": 1, "base_version": 3, "tombstones_key": bad }).to_string(),
            )
            .unwrap();
            assert!(read_marker(&dir).is_err(), "{bad}");
        }
        assert!(is_tombstones_key("metadata/tombstones-5f3c.puffin"));
        // A marker that is a link, or no file at all, is refused, not followed or opened.
        let marker = dir.join("metadata").join(super::ADOPTION_MARKER);
        std::fs::remove_file(&marker).unwrap();
        std::fs::create_dir(&marker).unwrap();
        let e = read_marker(&dir).expect_err("refused").to_string();
        assert!(e.contains("is not a plain file"), "{e}");
        std::fs::remove_dir(&marker).unwrap();
        #[cfg(unix)]
        {
            let real = dir.join("elsewhere.json");
            create_marker(&dir, "r", &m(1)).unwrap();
            std::fs::rename(&marker, &real).unwrap();
            std::os::unix::fs::symlink(&real, &marker).unwrap();
            let e = read_marker(&dir).expect_err("refused").to_string();
            assert!(e.contains("is a link"), "{e}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_lock_says_whether_its_process_runs_only_on_its_own_host() {
        let (Some(host), true) = (this_host(), Path::new("/proc/self").exists()) else {
            return;
        };
        let me = serde_json::json!({ "pid": std::process::id(), "host": host });
        assert_eq!(lock_holder_runs(&me), Some(true));
        let gone = serde_json::json!({ "pid": u64::from(u32::MAX), "host": host });
        assert_eq!(lock_holder_runs(&gone), Some(false));
        let elsewhere = serde_json::json!({ "pid": std::process::id(), "host": "not-this-host-0" });
        assert_eq!(lock_holder_runs(&elsewhere), None);
    }

    #[test]
    fn a_path_is_under_the_table_only_as_written_with_no_dot_segment() {
        assert!(under_base(
            "/lake/orders",
            "/lake/orders/resync/r1/data/a.parquet"
        ));
        assert!(!under_base("/lake/orders", "/lake/orders"));
        assert!(!under_base("/lake/orders", "/lake/orders2/data/a.parquet"));
        assert!(!under_base("/lake/orders", "/lake/orders/../etc/passwd"));
        assert!(!under_base(
            "/lake/orders",
            "/lake/orders/resync/./r1/a.parquet"
        ));
        assert!(!under_base("/lake/orders", "/elsewhere/a.parquet"));
    }

    /// One sync step's write to the table at `at` of `rows` (`id`, `v`, `ver`), the feed at
    /// `position`, as a sync step records it (a level state, its seed done).
    #[cfg(unix)]
    fn sync_step(
        at: &Path,
        rows: &[(i64, &str, i64)],
        position: i64,
    ) -> shapeshift_core::Result<()> {
        use shapeshift_core::{
            ApplyMode, ChangesSpec, ColumnSpec, ColumnType, Compression, PushOutcome, Shaper, Sink,
        };
        let col = |name: &str, ty| ColumnSpec {
            name: name.into(),
            from: None,
            ty,
            transform: None,
            required: false,
            default: None,
        };
        let feed = ChangesSpec {
            preset: None,
            op: "op".into(),
            insert: vec![json!("c")],
            update: vec![json!("u")],
            delete: vec![json!("d")],
            skip: vec![],
            row: None,
            key_from: None,
            order_by: vec!["ver".into()],
            tombstone_retention: None,
        };
        let seed = r#"{"of":{"table":"orders"},"after":null,"done":true,"rows":2}"#;
        let cols = vec![
            col("id", ColumnType::Int64),
            col("v", ColumnType::String),
            col("ver", ColumnType::Int64),
        ];
        let mut sh = Shaper::new(cols, false)
            .unwrap()
            .with_changes(&feed, ApplyMode::Upsert, &["id".to_string()])
            .unwrap();
        for (id, v, ver) in rows {
            let change = json!({ "op": "c", "id": id, "v": v, "ver": ver });
            assert_eq!(sh.push(&change).unwrap(), PushOutcome::Appended);
        }
        let mut sink = crate::IcebergSink::create_merge(
            at,
            sh.table_schema(),
            Compression::Snappy,
            &[],
            &["id".to_string()],
        )?;
        sink.order_changes_by(&["ver".to_string()], 7 * 86_400_000)?;
        sink.set_source_position("kafka", &json!({ "topic": "orders", "at": position }))?;
        sink.set_summary(&[
            ("shapeshift.sync.state".to_string(), "level".to_string()),
            ("shapeshift.sync.seed".to_string(), seed.to_string()),
        ])?;
        if let Some(b) = sh.flush().unwrap() {
            sink.write_batch(&b)?;
        }
        sink.finish().map(|_| ())
    }

    /// Every file the table at `table` names is there, the rebuild at `rebuild`'s among them.
    #[cfg(unix)]
    fn every_file_named_is_there(table: &Path, rebuild: &Path) {
        let files = crate::current_scan_files(table).unwrap();
        assert!(
            files
                .iter()
                .any(|f| Path::new(&f.path).starts_with(rebuild)),
            "the table is the rebuild"
        );
        for f in &files {
            assert!(Path::new(&f.path).is_file(), "{} is gone", f.path);
        }
    }

    /// A step's commit to a rebuild that an adoption reads, adopts and cleans up (its metadata
    /// file removed) before the step looks for the adoption's record, which it then cannot read:
    /// the step fails, its outcome unknown, and keeps its files, which the table now names,
    /// though its metadata file is gone.
    #[cfg(unix)]
    #[test]
    fn a_step_adopted_whose_record_cannot_be_read_keeps_its_files() {
        let dir = std::env::temp_dir().join(format!("ss-adopt-unread-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let table = dir.join("orders");
        let rebuild = table.join("resync").join("r1");
        let step = sync_step;
        step(&table, &[(1, "a", 1), (2, "b", 1)], 2).unwrap();
        step(&rebuild, &[(1, "A", 5)], 8).unwrap();

        // Between the step's create and its look for the record: the whole adoption, which reads
        // the step's commit, then a record that cannot be read.
        let (t, r) = (table.clone(), rebuild.clone());
        crate::AFTER_CREATE.with(|h| {
            *h.borrow_mut() = Some(Box::new(move || {
                let s = super::adopt_local(&t, &r).unwrap();
                assert!(!s.finished_earlier, "{s:?}");
                assert!(!r.join("metadata").exists(), "its clean-up ran");
                std::fs::remove_file(r.join(super::ADOPTED_RECORD)).unwrap();
                std::fs::create_dir(r.join(super::ADOPTED_RECORD)).unwrap();
            }))
        });
        let e = step(&rebuild, &[(2, "B", 7)], 9).unwrap_err().to_string();
        assert!(e.contains("cannot be told"), "{e}");
        assert!(
            crate::AFTER_CREATE.with(|h| h.borrow().is_none()),
            "the adoption ran"
        );

        // The table names the step's files, and every one is there.
        every_file_named_is_there(&table, &rebuild);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A step's commit to a rebuild on a filesystem without hard links, written whole and its
    /// sync failed: an adoption reads that metadata file, adopts it and cleans up before the step
    /// removes it. The step fails, and keeps its files, which the table now names, though its
    /// metadata file is gone (by the clean-up, or by the step).
    #[cfg(unix)]
    #[test]
    fn a_step_whose_failed_sync_showed_its_commit_to_an_adoption_keeps_its_files() {
        let dir = std::env::temp_dir().join(format!("ss-adopt-shown-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let table = dir.join("orders");
        let rebuild = table.join("resync").join("r1");
        sync_step(&table, &[(1, "a", 1), (2, "b", 1)], 2).unwrap();
        sync_step(&rebuild, &[(1, "A", 5)], 8).unwrap();

        // Between the failed sync and the removal of the step's metadata file: the whole
        // adoption, which reads that file as the rebuild's latest version.
        let (t, r) = (table.clone(), rebuild.clone());
        crate::SYNC_FAILS_THEN.with(|h| {
            *h.borrow_mut() = Some(Box::new(move || {
                let s = super::adopt_local(&t, &r).unwrap();
                assert!(!s.finished_earlier, "{s:?}");
                assert!(!r.join("metadata").exists(), "its clean-up ran");
            }))
        });
        let e = sync_step(&rebuild, &[(2, "B", 7)], 9)
            .unwrap_err()
            .to_string();
        assert!(e.contains("is kept"), "{e}");
        assert!(
            crate::SYNC_FAILS_THEN.with(|h| h.borrow().is_none()),
            "the adoption ran"
        );

        // The table names the step's files (the adoption read its commit), and every one is
        // there.
        let rows = crate::current_scan_files(&table).unwrap().len();
        assert!(rows >= 2, "the step's commit was adopted");
        every_file_named_is_there(&table, &rebuild);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
