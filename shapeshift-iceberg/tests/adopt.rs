//! Adoption (a resync, SPEC §5c): a rebuild beside a table, made the table in one snapshot. The
//! table's readers see its old rows up to that snapshot and the rebuild's from it; every part
//! of the rebuild's state (its feed's position, its sync keys, its order, its tombstones)
//! becomes the table's, and none of the table's old state comes back.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use arrow_array::{Array, Int64Array, StringArray};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{json, Value};

use shapeshift_core::{
    ApplyMode, ChangesSpec, ColumnSpec, ColumnType, Compression, PushOutcome, Shaper, Sink,
};
use shapeshift_iceberg::{
    adopt_local, adopt_local_checked, compact_table, current_scan_files, expire_table,
    local_version, relocate_table, source_position_local, table_metadata_local, table_sync_value,
    table_tombstones, CompactOptions, ExpireOptions, IcebergSink, RelocateOptions, ADOPTED_RECORD,
    ADOPTION_LOCK, ADOPTION_MARKER,
};

fn tmp_dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("ss-adopt-{}-{}", std::process::id(), name));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn col(name: &str, ty: ColumnType) -> ColumnSpec {
    ColumnSpec {
        name: name.into(),
        from: None,
        ty,
        transform: None,
        required: false,
        default: None,
    }
}

fn feed() -> ChangesSpec {
    ChangesSpec {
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
    }
}

/// One write of `changes`, merged on `id` in `ver` order, recording the feed's position and a
/// sync step's keys as a step does.
fn step(dir: &Path, changes: &[Value], position: i64, sync: &[(&str, &str)]) {
    step_with(dir, changes, position, sync, &[]).unwrap()
}

fn step_with(
    dir: &Path,
    changes: &[Value],
    position: i64,
    sync: &[(&str, &str)],
    extra_columns: &[&str],
) -> Result<(), String> {
    step_full(dir, changes, position, sync, extra_columns, &[], &["ver"])
}

fn step_full(
    dir: &Path,
    changes: &[Value],
    position: i64,
    sync: &[(&str, &str)],
    extra_columns: &[&str],
    partition_by: &[&str],
    order: &[&str],
) -> Result<(), String> {
    let mut sink = open_step(
        dir,
        changes,
        position,
        sync,
        extra_columns,
        partition_by,
        order,
    )?;
    sink.finish().map_err(|e| e.to_string())?;
    Ok(())
}

/// A step's write, opened on the table as it is now (its base version read) and not yet
/// committed: `finish` commits it.
fn open_step(
    dir: &Path,
    changes: &[Value],
    position: i64,
    sync: &[(&str, &str)],
    extra_columns: &[&str],
    partition_by: &[&str],
    order: &[&str],
) -> Result<IcebergSink, String> {
    let partition_by: Vec<String> = partition_by.iter().map(|s| s.to_string()).collect();
    let order: Vec<String> = order.iter().map(|s| s.to_string()).collect();
    let mut cols = vec![
        col("id", ColumnType::Int64),
        col("v", ColumnType::String),
        col("ver", ColumnType::Int64),
    ];
    cols.extend(extra_columns.iter().map(|c| col(c, ColumnType::String)));
    let mut sh = Shaper::new(cols, false)
        .unwrap()
        .with_changes(&feed(), ApplyMode::Upsert, &["id".to_string()])
        .unwrap();
    for c in changes {
        assert_eq!(sh.push(c).unwrap(), PushOutcome::Appended, "{c}");
    }
    let mut sink = IcebergSink::create_merge(
        dir,
        sh.table_schema(),
        Compression::Snappy,
        &partition_by,
        &["id".to_string()],
    )
    .map_err(|e| e.to_string())?;
    sink.order_changes_by(&order, 7 * 86_400_000)
        .map_err(|e| e.to_string())?;
    sink.set_source_position("kafka", &json!({ "topic": "orders", "at": position }))
        .map_err(|e| e.to_string())?;
    let sync: Vec<(String, String)> = sync
        .iter()
        .map(|(k, v)| (format!("shapeshift.sync.{k}"), v.to_string()))
        .collect();
    sink.set_summary(&sync).map_err(|e| e.to_string())?;
    if let Some(b) = sh.flush().unwrap() {
        sink.write_batch(&b).map_err(|e| e.to_string())?;
    }
    Ok(sink)
}

fn c(op: &str, id: i64, v: &str, ver: i64) -> Value {
    json!({ "op": op, "id": id, "v": v, "ver": ver })
}

/// The table's live rows, `id → v`, as a reader sees them.
fn live(dir: &Path) -> BTreeMap<i64, String> {
    let mut out = BTreeMap::new();
    for f in current_scan_files(dir).unwrap() {
        let file = std::fs::File::open(&f.path).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .build()
            .unwrap();
        let mut pos = 0u64;
        for batch in reader {
            let batch = batch.unwrap();
            let get = |name: &str| batch.column(batch.schema().index_of(name).unwrap()).clone();
            let id = get("id");
            let id = id.as_any().downcast_ref::<Int64Array>().unwrap();
            let v = get("v");
            let v = v.as_any().downcast_ref::<StringArray>().unwrap();
            for i in 0..batch.num_rows() {
                if f.deleted_positions.binary_search(&pos).is_err() {
                    let prev = out.insert(id.value(i), v.value(i).to_string());
                    assert!(prev.is_none(), "key {} is live twice", id.value(i));
                }
                pos += 1;
            }
        }
    }
    out
}

fn meta(dir: &Path) -> Value {
    table_metadata_local(dir).unwrap().expect("a table")
}

const SEED_DONE: &str = r#"{"of":{"table":"orders"},"after":null,"done":true,"rows":3}"#;

/// The table: rows, then a delete (one tombstone, of key 2), the feed at 2.
fn table(name: &str) -> PathBuf {
    let dir = tmp_dir(name);
    step(
        &dir,
        &[c("c", 1, "a", 1), c("c", 2, "b", 1), c("c", 3, "c", 1)],
        1,
        &[("state", "seeding"), ("seed", SEED_DONE)],
    );
    step(&dir, &[c("d", 2, "", 2)], 2, &[("state", "level")]);
    dir
}

#[test]
fn an_adopted_rebuild_is_the_table_from_one_snapshot_on() {
    let dir = table("whole");
    let before = live(&dir);
    assert_eq!(before.len(), 2);
    let old_files: Vec<String> = current_scan_files(&dir)
        .unwrap()
        .into_iter()
        .map(|f| f.path)
        .collect();
    let old_snapshot = meta(&dir)["current-snapshot-id"].as_i64().unwrap();

    // The rebuild, under the table: other rows, its own delete (key 9), the feed at 9.
    let rebuild = dir.join("resync").join("r1");
    step(
        &rebuild,
        &[c("c", 1, "A", 5), c("c", 4, "D", 5), c("c", 9, "x", 5)],
        8,
        &[("state", "seeding"), ("seed", SEED_DONE)],
    );
    step(&rebuild, &[c("d", 9, "", 6)], 9, &[("state", "level")]);

    let s = adopt_local(&dir, &rebuild).unwrap();
    assert!(
        s.data_files_added >= 1 && s.data_files_removed >= 1,
        "{s:?}"
    );
    assert_eq!(s.tombstones, 1, "{s:?}");

    // The rebuild's rows, position, sync keys and tombstones are the table's.
    assert_eq!(
        live(&dir),
        BTreeMap::from([(1, "A".to_string()), (4, "D".to_string())])
    );
    assert_eq!(
        source_position_local(&dir, "kafka").unwrap(),
        Some(json!({ "topic": "orders", "at": 9 }))
    );
    let m = meta(&dir);
    assert_eq!(
        table_sync_value(&m, "shapeshift.sync.state").as_deref(),
        Some("level")
    );
    let t = table_tombstones(&m)
        .unwrap()
        .expect("the rebuild's tombstones");
    assert_eq!(t.count, 1);
    assert_eq!(t.snapshot_id, s.snapshot_id);
    assert!(dir.join(&t.key).is_file(), "{t:?}");
    let current = m["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["snapshot-id"].as_i64() == Some(s.snapshot_id))
        .unwrap();
    assert_eq!(current["summary"]["operation"], "overwrite", "{current}");
    assert_eq!(
        current["parent-snapshot-id"].as_i64(),
        Some(old_snapshot),
        "the adoption is a snapshot of the table's own history"
    );

    // The rebuild's metadata is gone; the old snapshot's files are still there to read.
    assert!(!rebuild.join("metadata").exists());
    for f in &old_files {
        assert!(Path::new(f).is_file(), "{f}");
    }

    // The table goes on from the rebuild's state: a change older than the rebuild's delete of
    // key 9 does not bring it back (the rebuild's tombstone), and a newer one applies.
    step(&dir, &[c("c", 9, "late", 5), c("u", 1, "B", 7)], 10, &[]);
    assert_eq!(
        live(&dir),
        BTreeMap::from([(1, "B".to_string()), (4, "D".to_string())])
    );
}

#[test]
fn a_rebuild_with_no_tombstones_leaves_the_table_none() {
    let dir = table("no-tombstones");
    assert_eq!(table_tombstones(&meta(&dir)).unwrap().unwrap().count, 1);
    let rebuild = dir.join("resync").join("r1");
    step(
        &rebuild,
        &[c("c", 2, "back", 5)],
        8,
        &[("state", "level"), ("seed", SEED_DONE)],
    );
    let s = adopt_local(&dir, &rebuild).unwrap();
    assert_eq!(s.tombstones, 0);
    // Key 2, deleted in the table's old history, is live in the rebuild: the table's old
    // tombstone is not walked back to.
    assert!(table_tombstones(&meta(&dir)).unwrap().is_none());
    assert_eq!(live(&dir), BTreeMap::from([(2, "back".to_string())]));
    // Compaction and relocation (away and back) keep the table's none: the empty key read as
    // no file by each.
    compact_table(&dir, &CompactOptions::default()).unwrap();
    // The compaction names the none again, as a write names the tombstone file it carries, so
    // an expiry's walk back for the table's state stops at it, not at the adoption.
    let m = meta(&dir);
    let current = m["current-snapshot-id"].as_i64().unwrap();
    let compacted = m["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["snapshot-id"].as_i64() == Some(current))
        .unwrap()
        .clone();
    assert_eq!(
        compacted["summary"]["shapeshift.tombstones"], "",
        "{compacted}"
    );
    assert!(
        !compacted["summary"]["shapeshift.changes.format"].is_null(),
        "{compacted}"
    );
    let away = tmp_dir("no-tombstones-away");
    std::fs::rename(&dir, &away).unwrap();
    relocate_table(&away, &RelocateOptions::default()).unwrap();
    std::fs::rename(&away, &dir).unwrap();
    relocate_table(&dir, &RelocateOptions::default()).unwrap();
    assert!(table_tombstones(&meta(&dir)).unwrap().is_none());
    assert_eq!(live(&dir), BTreeMap::from([(2, "back".to_string())]));
    // An older change to key 2 is stale against the live row, not against an old tombstone,
    // and a delete from here on is remembered again.
    step(&dir, &[c("d", 2, "", 6)], 9, &[]);
    assert!(live(&dir).is_empty());
    assert_eq!(table_tombstones(&meta(&dir)).unwrap().unwrap().count, 1);
    // Expiry keeps what the table's state needs, and the adoption's empty key names no file to
    // delete when its snapshot goes.
    let e = expire_table(
        &dir,
        &ExpireOptions {
            retain_last: 1,
            older_than_ms: i64::MAX,
            dry_run: false,
        },
    )
    .unwrap();
    assert!(!e.expired_snapshots.is_empty(), "{e:?}");
    assert_eq!(e.files_outside_table, 0, "{e:?}");
    // Before the empty key was skipped, the expiry tried to delete the table's own location.
    assert_eq!(e.files_not_deleted, 0, "{e:?}");
    assert_eq!(table_tombstones(&meta(&dir)).unwrap().unwrap().count, 1);
    assert!(live(&dir).is_empty());
}

#[test]
fn a_rebuild_that_is_not_the_tables_to_adopt_is_refused_and_nothing_changes() {
    let dir = table("refused");
    let version = |d: &Path| local_version(d).unwrap();
    let was = version(&dir);

    // Outside the table's location.
    let outside = tmp_dir("refused-outside");
    step(
        &outside,
        &[c("c", 1, "A", 5)],
        8,
        &[("state", "level"), ("seed", SEED_DONE)],
    );
    let e = adopt_local(&dir, &outside).unwrap_err().to_string();
    assert!(e.contains("not under the table's `resync/`"), "{e}");
    // Under the table, but not its `resync/` (where the table's own files are).
    let beside = dir.join("data").join("r1");
    step(
        &beside,
        &[c("c", 1, "A", 5)],
        8,
        &[("state", "level"), ("seed", SEED_DONE)],
    );
    let e = adopt_local(&dir, &beside).unwrap_err().to_string();
    assert!(e.contains("not under the table's `resync/`"), "{e}");

    // Another schema.
    let wider = dir.join("resync").join("wider");
    step_with(
        &wider,
        &[json!({ "op": "c", "id": 1, "v": "A", "ver": 5, "w": "x" })],
        8,
        &[("state", "level"), ("seed", SEED_DONE)],
        &["w"],
    )
    .unwrap();
    let e = adopt_local(&dir, &wider).unwrap_err().to_string();
    assert!(e.contains("schema is not the table's"), "{e}");

    // Another partitioning.
    let parted = dir.join("resync").join("parted");
    step_full(
        &parted,
        &[c("c", 1, "A", 5)],
        8,
        &[("state", "level"), ("seed", SEED_DONE)],
        &[],
        &["v"],
        &["ver"],
    )
    .unwrap();
    let e = adopt_local(&dir, &parted).unwrap_err().to_string();
    assert!(e.contains("partitioned otherwise"), "{e}");

    // Its changes in another order.
    let reordered = dir.join("resync").join("reordered");
    step_full(
        &reordered,
        &[c("c", 1, "A", 5)],
        8,
        &[("state", "level"), ("seed", SEED_DONE)],
        &[],
        &[],
        &["ver", "id"],
    )
    .unwrap();
    let e = adopt_local(&dir, &reordered).unwrap_err().to_string();
    assert!(e.contains("orders its changes by"), "{e}");

    // A sync key the table records and the rebuild does not.
    let thin = dir.join("resync").join("thin");
    step(&thin, &[c("c", 1, "A", 5)], 8, &[("state", "level")]);
    let e = adopt_local(&dir, &thin).unwrap_err().to_string();
    assert!(e.contains("shapeshift.sync.seed"), "{e}");

    // No rebuild at all.
    let e = adopt_local(&dir, dir.join("resync").join("none"))
        .unwrap_err()
        .to_string();
    assert!(e.contains("cannot be read"), "{e}");

    assert_eq!(version(&dir), was, "a refused adoption commits nothing");
    assert_eq!(live(&dir).len(), 2);
    let _ = std::fs::remove_dir_all(&outside);
}

#[test]
fn the_rebuilds_files_it_did_not_adopt_are_deleted_and_a_stopped_clean_up_is_finished() {
    let dir = table("dropped");
    let rebuild = dir.join("resync").join("r1");
    step(
        &rebuild,
        &[c("c", 1, "A", 5), c("c", 4, "D", 5), c("c", 9, "x", 5)],
        8,
        &[("state", "seeding"), ("seed", SEED_DONE)],
    );
    step(&rebuild, &[c("d", 9, "", 6)], 9, &[("state", "level")]);
    // A compaction of the rebuild: its first data file and its delete file are no longer live.
    let before: Vec<String> = current_scan_files(&rebuild)
        .unwrap()
        .into_iter()
        .map(|f| f.path)
        .collect();
    compact_table(&rebuild, &CompactOptions::default()).unwrap();
    let live_after: Vec<String> = current_scan_files(&rebuild)
        .unwrap()
        .into_iter()
        .map(|f| f.path)
        .collect();
    assert!(before.iter().all(|f| !live_after.contains(f)), "compacted");
    // Kept to play a clean-up that stopped short: the metadata, and a file it deleted.
    let kept = tmp_dir("dropped-metadata");
    copy_dir(&rebuild.join("metadata"), &kept);
    let superseded = before[0].clone();
    let saved = kept.join("superseded.parquet");
    std::fs::copy(&superseded, &saved).unwrap();

    let base_version = version_of(&dir);
    let s = adopt_local(&dir, &rebuild).unwrap();
    assert!(!s.finished_earlier);
    assert!(s.files_dropped >= 1, "{s:?}");
    for f in &before {
        assert!(!Path::new(f).exists(), "{f} was not adopted and is deleted");
    }
    for f in &live_after {
        assert!(Path::new(f).is_file(), "{f} is adopted and kept");
        assert!(
            !Path::new(f).starts_with(rebuild.join("metadata")),
            "{f}: no adopted file under the rebuild's `metadata/`, which goes"
        );
    }
    let rows = BTreeMap::from([(1, "A".to_string()), (4, "D".to_string())]);
    assert_eq!(live(&dir), rows);

    // As if it had stopped before its clean-up: the metadata back, with the marker the adoption
    // wrote before its commit, and the file back. The table takes a step meanwhile, so the
    // rebuild's files are no longer all live in it.
    copy_dir(&kept, &rebuild.join("metadata"));
    std::fs::remove_file(rebuild.join("metadata").join("superseded.parquet")).unwrap();
    std::fs::copy(&saved, &superseded).unwrap();
    std::fs::write(
        rebuild.join("metadata").join("adoption.json"),
        json!({ "snapshot_id": s.snapshot_id, "base_version": base_version }).to_string(),
    )
    .unwrap();
    step(&dir, &[c("u", 1, "B", 7)], 10, &[]);
    let rows = BTreeMap::from([(1, "B".to_string()), (4, "D".to_string())]);
    // Adopting it again commits nothing (its state would rewind the table's) and finishes the
    // clean-up, deleting only what the table never named.
    let version = meta(&dir)["current-snapshot-id"].clone();
    let s = adopt_local(&dir, &rebuild).unwrap();
    assert!(s.finished_earlier, "{s:?}");
    assert_eq!(s.files_dropped, 1, "{s:?}");
    assert!(!Path::new(&superseded).exists());
    assert!(!rebuild.join("metadata").exists());
    assert_eq!(
        meta(&dir)["current-snapshot-id"],
        version,
        "nothing committed"
    );
    assert_eq!(live(&dir), rows);
    for f in &live_after {
        assert!(Path::new(f).is_file(), "{f} is the table's and kept");
    }
    let _ = std::fs::remove_dir_all(&kept);
}

#[test]
fn a_rebuild_made_again_in_an_adopted_ones_directory_deletes_none_of_the_tables_files() {
    let dir = table("reused");
    let rebuild = dir.join("resync").join("r1");
    step(
        &rebuild,
        &[c("c", 1, "A", 5)],
        8,
        &[("state", "level"), ("seed", SEED_DONE)],
    );
    adopt_local(&dir, &rebuild).unwrap();
    let first: Vec<String> = current_scan_files(&dir)
        .unwrap()
        .into_iter()
        .map(|f| f.path)
        .collect();
    // A second rebuild in the same directory (which `sync --into` refuses, and the library
    // must survive): the adoption's record is there, so its commit is taken back (as a step
    // stalled across the adoption would be), and nothing of it lands.
    let e = step_with(
        &rebuild,
        &[c("c", 2, "B", 7)],
        9,
        &[("state", "level"), ("seed", SEED_DONE)],
        &[],
    )
    .unwrap_err();
    assert!(e.contains("taken back"), "{e}");
    assert_eq!(local_version(&rebuild).unwrap(), None);
    assert_eq!(live(&dir), BTreeMap::from([(1, "A".to_string())]));
    for f in &first {
        assert!(Path::new(f).is_file(), "{f}, the adoption's, is kept");
    }
}

/// A step whose look for the adoption's record fails (here, the record is no plain file) keeps
/// its commit, its outcome unknown: its metadata file stays, and so do the data files it names,
/// so the rebuild reads whole.
#[cfg(unix)]
#[test]
fn a_step_that_cannot_tell_whether_its_rebuild_was_adopted_keeps_its_files() {
    let dir = table("record-unread");
    let rebuild = dir.join("resync").join("r1");
    let sync = [("state", "level"), ("seed", SEED_DONE)];
    step(&rebuild, &[c("c", 1, "A", 5)], 8, &sync);
    let at = version_of(&rebuild);
    std::fs::create_dir(rebuild.join(ADOPTED_RECORD)).unwrap();
    let e = step_with(&rebuild, &[c("c", 2, "B", 7)], 9, &sync, &[]).unwrap_err();
    assert!(e.contains("cannot be told"), "{e}");
    assert_eq!(version_of(&rebuild), at + 1, "its commit is kept");
    std::fs::remove_dir(rebuild.join(ADOPTED_RECORD)).unwrap();
    assert_eq!(
        live(&rebuild),
        BTreeMap::from([(1, "A".to_string()), (2, "B".to_string())]),
        "every file its commit names is there"
    );
}

/// The table's version as a reader finds it (past the hint, if a commit did not update it).
fn version_of(dir: &Path) -> u64 {
    local_version(dir).unwrap().expect("a table")
}

/// An adoption that finished, its clean-up and all, run again (its report lost on the way): its
/// record outlives the rebuild's `metadata/`, and it says it finished earlier, doing nothing.
#[cfg(unix)]
#[test]
fn an_adoption_run_again_after_it_finished_says_so_from_its_record() {
    let dir = table("finished-record");
    let rebuild = dir.join("resync").join("r1");
    step(
        &rebuild,
        &[c("c", 1, "A", 5)],
        8,
        &[("state", "level"), ("seed", SEED_DONE)],
    );
    let s = adopt_local(&dir, &rebuild).unwrap();
    assert!(!s.finished_earlier, "{s:?}");
    assert!(!rebuild.join("metadata").exists());
    assert!(rebuild.join(ADOPTED_RECORD).is_file());
    let version = version_of(&dir);
    let again = adopt_local(&dir, &rebuild).unwrap();
    assert!(again.finished_earlier, "{again:?}");
    assert_eq!(again.snapshot_id, s.snapshot_id);
    assert_eq!(again.clean_up_stopped, None, "{again:?}");
    assert_eq!(version_of(&dir), version, "nothing committed");
    assert_eq!(live(&dir), BTreeMap::from([(1, "A".to_string())]));
    // Its removal stopped at its last entries: the empty `metadata/` left is removed.
    std::fs::create_dir(rebuild.join("metadata")).unwrap();
    let again = adopt_local(&dir, &rebuild).unwrap();
    assert!(again.finished_earlier, "{again:?}");
    assert!(!rebuild.join("metadata").exists());
    // Its run stopped after its marker went and before its guard removed its lock: the lock,
    // which no run holds, goes with the `metadata/` left.
    std::fs::create_dir(rebuild.join("metadata")).unwrap();
    std::fs::write(rebuild.join("metadata").join(ADOPTION_LOCK), b"{}").unwrap();
    let again = adopt_local(&dir, &rebuild).unwrap();
    assert!(again.finished_earlier, "{again:?}");
    assert_eq!(again.clean_up_stopped, None, "{again:?}");
    assert!(!rebuild.join("metadata").exists());
    // A record that is a FIFO: refused as it is read, not waited on.
    let record = rebuild.join(ADOPTED_RECORD);
    let kept = std::fs::read(&record).unwrap();
    std::fs::remove_file(&record).unwrap();
    fifo(&record);
    let e = adopt_local(&dir, &rebuild).unwrap_err().to_string();
    assert!(e.contains("is not a plain file"), "{e}");
    std::fs::remove_file(&record).unwrap();
    std::fs::write(&record, kept).unwrap();
    // A `metadata/` with anything in it is not taken for one left over: a rebuild begun again
    // there is not removed.
    std::fs::create_dir(rebuild.join("metadata")).unwrap();
    std::fs::write(rebuild.join("metadata").join("v1.metadata.json"), b"{").unwrap();
    assert!(adopt_local(&dir, &rebuild).is_err());
    assert!(rebuild.join("metadata").join("v1.metadata.json").exists());
    std::fs::remove_dir_all(rebuild.join("metadata")).unwrap();
    // A record naming a snapshot the table has not: not finished, and the missing rebuild says
    // so.
    std::fs::write(
        rebuild.join(ADOPTED_RECORD),
        json!({ "snapshot_id": 12345, "base_version": 1 }).to_string(),
    )
    .unwrap();
    let e = adopt_local(&dir, &rebuild).unwrap_err().to_string();
    assert!(e.contains("has no `metadata/`"), "{e}");
}

#[test]
fn a_marker_says_whether_an_earlier_adoption_landed_or_nothing_is_done() {
    let dir = table("marker");
    let rebuild = dir.join("resync").join("r1");
    step(
        &rebuild,
        &[c("c", 1, "A", 5)],
        8,
        &[("state", "level"), ("seed", SEED_DONE)],
    );
    let marker = rebuild.join("metadata").join("adoption.json");
    // Begun on the table's version, which has not moved since: it did not land, and it is
    // begun again; the caller's check runs on it then, and a refusal takes the marker too.
    // It recorded the name of its tombstone file, and wrote one: no snapshot names it.
    let stale = dir.join("metadata").join("tombstones-earlier.puffin");
    let begun = json!({
        "snapshot_id": 42,
        "base_version": version_of(&dir),
        "tombstones_key": "metadata/tombstones-earlier.puffin",
    })
    .to_string();
    std::fs::write(&marker, &begun).unwrap();
    std::fs::write(&stale, b"an earlier attempt's").unwrap();
    let was = version_of(&dir);
    let refuse = |rebuilt: &Value, _: &Value| -> Result<(), String> {
        assert!(
            rebuilt["snapshots"].is_array(),
            "given the rebuild's metadata"
        );
        Err("not level".to_string())
    };
    let versions = || {
        std::fs::read_dir(rebuild.join("metadata"))
            .unwrap()
            .filter(|e| {
                let n = e.as_ref().unwrap().file_name();
                n.to_string_lossy().ends_with(".metadata.json")
            })
            .count()
    };
    let rebuild_versions = versions();
    let e = adopt_local_checked(&dir, &rebuild, &refuse)
        .unwrap_err()
        .to_string();
    assert!(e.contains("not level"), "{e}");
    assert_eq!(version_of(&dir), was, "nothing committed");
    assert_eq!(
        versions(),
        rebuild_versions + 1,
        "the rebuild one version on: its claim stays, a version like any"
    );
    assert!(!marker.exists(), "no marker left to step around");
    // The file the marker names is left as it was: a marker's name is not proof that the file
    // is this adoption's (another adoption into the table, running, may have written it).
    assert_eq!(std::fs::read(&stale).unwrap(), b"an earlier attempt's");
    std::fs::write(&marker, &begun).unwrap();
    let s = adopt_local(&dir, &rebuild).unwrap();
    assert_eq!(
        std::fs::read(&stale).unwrap(),
        b"an earlier attempt's",
        "neither written nor deleted"
    );
    assert!(!s.finished_earlier, "{s:?}");
    assert_eq!(s.snapshot_id, 42, "begun again as the same snapshot");
    assert_eq!(live(&dir), BTreeMap::from([(1, "A".to_string())]));
    assert!(!rebuild.join("metadata").exists(), "its clean-up done");

    // Begun on an earlier version, and its snapshot is not in the table: it cannot be told.
    let other = dir.join("resync").join("r2");
    step(
        &other,
        &[c("c", 2, "B", 9)],
        9,
        &[("state", "level"), ("seed", SEED_DONE)],
    );
    std::fs::write(
        other.join("metadata").join("adoption.json"),
        json!({ "snapshot_id": 43, "base_version": 1 }).to_string(),
    )
    .unwrap();
    let was = version_of(&dir);
    let e = adopt_local(&dir, &other).unwrap_err().to_string();
    assert!(e.contains("whether it landed is not known"), "{e}");
    assert_eq!(version_of(&dir), was, "nothing committed");
    assert!(other.join("metadata").exists(), "nothing deleted");
}

/// The caller's check runs after the adoption read the table and before its commit: a step of
/// the table there is another writer's commit meanwhile.
#[test]
fn a_step_of_the_table_meanwhile_fails_the_adoption_as_a_conflict_and_undoes_it() {
    let dir = table("meanwhile");
    let rebuild = dir.join("resync").join("r1");
    step(
        &rebuild,
        &[c("c", 1, "A", 5), c("c", 9, "x", 5)],
        8,
        &[("state", "seeding"), ("seed", SEED_DONE)],
    );
    step(&rebuild, &[c("d", 9, "", 6)], 9, &[("state", "level")]);
    let marker = rebuild.join("metadata").join(ADOPTION_MARKER);
    let key = std::cell::RefCell::new(None::<String>);
    let step_meanwhile = |_: &Value, _: &Value| -> Result<(), String> {
        let m: Value = serde_json::from_slice(&std::fs::read(&marker).unwrap()).unwrap();
        *key.borrow_mut() = m["tombstones_key"].as_str().map(str::to_string);
        step(&dir, &[c("u", 1, "B", 7)], 3, &[]);
        Ok(())
    };
    let e = adopt_local_checked(&dir, &rebuild, &step_meanwhile).unwrap_err();
    assert!(
        matches!(e, shapeshift_core::ShapeError::Conflict(_)),
        "exit 75: {e}"
    );
    // Undone: the table is its own step's, and the adoption left neither marker nor file.
    assert_eq!(
        live(&dir),
        BTreeMap::from([(1, "B".to_string()), (3, "c".to_string())])
    );
    assert!(!marker.exists());
    let key = key
        .borrow()
        .clone()
        .expect("the marker names its tombstone file");
    assert!(!dir.join(&key).exists(), "{key}");
    // Run again, it is adopted on the table as it is now.
    adopt_local(&dir, &rebuild).unwrap();
    assert_eq!(live(&dir), BTreeMap::from([(1, "A".to_string())]));
}

/// A step of the rebuild that lands after the adoption read it (one already publishing when the
/// marker was made): the adoption finds the rebuild moved before its commit, and is a conflict,
/// with nothing committed and nothing left.
#[test]
fn a_step_of_the_rebuild_landing_after_its_read_fails_the_adoption_as_a_conflict() {
    let dir = table("rebuild-moved");
    let rebuild = dir.join("resync").join("r1");
    step(
        &rebuild,
        &[c("c", 1, "A", 5)],
        8,
        &[("state", "level"), ("seed", SEED_DONE)],
    );
    let marker = rebuild.join("metadata").join(ADOPTION_MARKER);
    let was = version_of(&dir);
    // As a step that passed its commit's check before the marker was made would: it lands.
    let step_lands = |_: &Value, _: &Value| -> Result<(), String> {
        let m = std::fs::read(&marker).unwrap();
        std::fs::remove_file(&marker).unwrap();
        step(&rebuild, &[c("c", 2, "B", 6)], 9, &[]);
        std::fs::write(&marker, m).unwrap();
        Ok(())
    };
    let e = adopt_local_checked(&dir, &rebuild, &step_lands).unwrap_err();
    assert!(
        matches!(e, shapeshift_core::ShapeError::Conflict(_)),
        "exit 75: {e}"
    );
    assert!(e.to_string().contains("moved"), "{e}");
    assert_eq!(version_of(&dir), was, "nothing committed to the table");
    assert!(!marker.exists(), "undone");
    // Run again, the rebuild as it is now is adopted, its step included.
    adopt_local(&dir, &rebuild).unwrap();
    assert_eq!(
        live(&dir),
        BTreeMap::from([(1, "A".to_string()), (2, "B".to_string())])
    );
}

/// A step of the rebuild that read it before its marker was made, and commits after (past its
/// commit's marker check): the adoption's claim took the version it would publish, so it lands
/// nothing, and the adoption goes on with the rebuild as it read it.
#[test]
fn a_step_of_the_rebuild_racing_its_adoption_loses_to_the_claim() {
    let dir = table("claimed");
    let rebuild = dir.join("resync").join("r1");
    step(
        &rebuild,
        &[c("c", 1, "A", 5)],
        8,
        &[("state", "level"), ("seed", SEED_DONE)],
    );
    // Opened now, on the rebuild's current version.
    let racing = std::cell::RefCell::new(Some(
        open_step(&rebuild, &[c("c", 2, "B", 6)], 9, &[], &[], &[], &["ver"]).unwrap(),
    ));
    let marker = rebuild.join("metadata").join(ADOPTION_MARKER);
    let lost = std::cell::RefCell::new(None::<String>);
    let commit_it = |_: &Value, _: &Value| -> Result<(), String> {
        // As if it passed its marker check just before the marker was made.
        let m = std::fs::read(&marker).unwrap();
        std::fs::remove_file(&marker).unwrap();
        let mut sink = racing.borrow_mut().take().unwrap();
        let r = sink.finish();
        std::fs::write(&marker, m).unwrap();
        *lost.borrow_mut() = r.err().map(|e| e.to_string());
        Ok(())
    };
    let s = adopt_local_checked(&dir, &rebuild, &commit_it).unwrap();
    let why = lost
        .borrow()
        .clone()
        .expect("the racing step lands nothing");
    assert!(why.contains("another writer committed"), "{why}");
    assert!(!s.finished_earlier);
    assert_eq!(live(&dir), BTreeMap::from([(1, "A".to_string())]));
}

/// An adoption that stopped after its claim (a crash, or an outcome that could not be told):
/// the claim is a version of the rebuild like any, continuing from the one before, so a run
/// again reads it as the rebuild's and claims the next.
#[test]
fn a_run_again_after_a_claim_left_behind_claims_the_next_version() {
    let dir = table("claim-left");
    let rebuild = dir.join("resync").join("r1");
    step(
        &rebuild,
        &[c("c", 1, "A", 5)],
        8,
        &[("state", "level"), ("seed", SEED_DONE)],
    );
    // What a stopped adoption leaves: its marker, and its claim (the next version, the same
    // state, its metadata log carried on).
    let v = local_version(&rebuild).unwrap().unwrap();
    let mut claimed = meta(&rebuild);
    let entry = json!({
        "timestamp-ms": claimed["last-updated-ms"],
        "metadata-file": rebuild.join(format!("metadata/v{v}.metadata.json")).display().to_string(),
    });
    claimed["metadata-log"].as_array_mut().unwrap().push(entry);
    std::fs::write(
        rebuild.join(format!("metadata/v{}.metadata.json", v + 1)),
        serde_json::to_vec_pretty(&claimed).unwrap(),
    )
    .unwrap();
    assert_eq!(
        local_version(&rebuild).unwrap(),
        Some(v + 1),
        "read as the rebuild's"
    );
    std::fs::write(
        rebuild.join("metadata").join(ADOPTION_MARKER),
        json!({ "snapshot_id": 77, "base_version": version_of(&dir) }).to_string(),
    )
    .unwrap();
    let s = adopt_local(&dir, &rebuild).unwrap();
    assert_eq!(s.snapshot_id, 77, "begun again, as the same snapshot");
    assert_eq!(live(&dir), BTreeMap::from([(1, "A".to_string())]));
    assert!(!rebuild.join("metadata").exists());
}

/// A commit that fails and whose table cannot be read back: nothing is undone, and a run again
/// reads the marker.
#[test]
fn a_failed_commit_whose_outcome_cannot_be_read_keeps_the_marker_and_the_tombstone_file() {
    let dir = table("unknown");
    let rebuild = dir.join("resync").join("r1");
    step(
        &rebuild,
        &[c("c", 1, "A", 5), c("c", 9, "x", 5)],
        8,
        &[("state", "seeding"), ("seed", SEED_DONE)],
    );
    step(&rebuild, &[c("d", 9, "", 6)], 9, &[("state", "level")]);
    let marker = rebuild.join("metadata").join(ADOPTION_MARKER);
    // Another writer's commit, and then its metadata unreadable: the adoption's commit fails,
    // and reading the table back to see whether it landed fails too.
    let newest = std::cell::RefCell::new(None::<(PathBuf, Vec<u8>)>);
    let break_it = |_: &Value, _: &Value| -> Result<(), String> {
        step(&dir, &[c("u", 1, "B", 7)], 3, &[]);
        let p = dir.join(format!("metadata/v{}.metadata.json", version_of(&dir)));
        *newest.borrow_mut() = Some((p.clone(), std::fs::read(&p).unwrap()));
        std::fs::write(&p, b"{ not metadata").unwrap();
        Ok(())
    };
    let e = adopt_local_checked(&dir, &rebuild, &break_it)
        .unwrap_err()
        .to_string();
    assert!(e.contains("cannot be told"), "{e}");
    let m: Value = serde_json::from_slice(&std::fs::read(&marker).unwrap()).unwrap();
    let key = m["tombstones_key"].as_str().unwrap().to_string();
    assert!(
        dir.join(&key).is_file(),
        "its tombstone file is kept: {key}"
    );
    // The table readable again: it moved without the adoption's snapshot, so a run again
    // cannot tell either, and says so, committing nothing.
    let (p, bytes) = newest.borrow_mut().take().unwrap();
    std::fs::write(&p, bytes).unwrap();
    let e = adopt_local(&dir, &rebuild).unwrap_err().to_string();
    assert!(e.contains("whether it landed is not known"), "{e}");
    assert!(marker.is_file());
}

/// A directory inside the rebuild that is a link: the files its metadata names through it are
/// recorded under the rebuild, and lie elsewhere. The clean-up deletes none of them.
#[cfg(unix)]
#[test]
fn the_clean_up_deletes_nothing_a_link_inside_the_rebuild_leads_out_to() {
    let dir = table("linked");
    let rebuild = dir.join("resync").join("r1");
    step(
        &rebuild,
        &[c("c", 1, "A", 5), c("c", 4, "D", 5)],
        8,
        &[("state", "level"), ("seed", SEED_DONE)],
    );
    step(&rebuild, &[c("u", 4, "E", 6)], 9, &[]);
    // A compaction: the first step's files are named and no longer live.
    let before: Vec<String> = current_scan_files(&rebuild)
        .unwrap()
        .into_iter()
        .map(|f| f.path)
        .collect();
    compact_table(&rebuild, &CompactOptions::default()).unwrap();
    // Its `data/` moved out, and a link left in its place.
    let elsewhere = tmp_dir("linked-elsewhere");
    std::fs::rename(rebuild.join("data"), &elsewhere).unwrap();
    std::os::unix::fs::symlink(&elsewhere, rebuild.join("data")).unwrap();
    // Refused before anything: the table would name files elsewhere, which its expiry would
    // later delete; and the clean-up deletes nothing through the link.
    let was = local_version(&dir).unwrap();
    let e = adopt_local(&dir, &rebuild).unwrap_err().to_string();
    assert!(e.contains("links resolved, outside it"), "{e}");
    assert_eq!(local_version(&dir).unwrap(), was, "nothing committed");
    assert!(!rebuild.join("metadata").join(ADOPTION_MARKER).exists());
    for f in &before {
        let name = Path::new(f).file_name().unwrap();
        assert!(
            elsewhere.join(name).is_file(),
            "{f} is not deleted through the link"
        );
    }
    let _ = std::fs::remove_dir_all(&elsewhere);
}

/// A rebuild whose tombstone file, or one of whose data files, is itself a link: refused,
/// nothing committed (the table would read the file it points at, elsewhere); put back, it is
/// adopted.
#[cfg(unix)]
#[test]
fn a_rebuild_whose_file_is_a_link_is_refused() {
    let dir = table("linked-file");
    let rebuild = dir.join("resync").join("r1");
    step(
        &rebuild,
        &[c("c", 1, "A", 5), c("c", 8, "y", 5)],
        8,
        &[("state", "seeding"), ("seed", SEED_DONE)],
    );
    step(&rebuild, &[c("d", 8, "", 6)], 9, &[("state", "level")]);
    let elsewhere = tmp_dir("linked-file-elsewhere");
    std::fs::create_dir_all(&elsewhere).unwrap();
    let was = local_version(&dir).unwrap();
    let swap = |at: &Path, to: &Path| {
        std::fs::rename(at, to).unwrap();
        std::os::unix::fs::symlink(to, at).unwrap();
    };
    let back = |at: &Path, from: &Path| {
        std::fs::remove_file(at).unwrap();
        std::fs::rename(from, at).unwrap();
    };
    // Its tombstone file.
    let key = table_tombstones(&meta(&rebuild)).unwrap().unwrap().key;
    let (t, moved) = (rebuild.join(&key), elsewhere.join("t.puffin"));
    swap(&t, &moved);
    let e = adopt_local(&dir, &rebuild).unwrap_err().to_string();
    assert!(
        e.contains("tombstone file") && e.contains("is a link"),
        "{e}"
    );
    assert_eq!(local_version(&dir).unwrap(), was, "nothing committed");
    back(&t, &moved);
    // Its tombstone file a FIFO: refused, not waited on.
    std::fs::rename(&t, &moved).unwrap();
    fifo(&t);
    let e = adopt_local(&dir, &rebuild).unwrap_err().to_string();
    assert!(
        e.contains("tombstone file") && e.contains("is not a plain file"),
        "{e}"
    );
    assert_eq!(local_version(&dir).unwrap(), was, "nothing committed");
    back(&t, &moved);
    // A data file.
    let f = PathBuf::from(&current_scan_files(&rebuild).unwrap()[0].path);
    let moved = elsewhere.join("d.parquet");
    swap(&f, &moved);
    let e = adopt_local(&dir, &rebuild).unwrap_err().to_string();
    assert!(e.contains("is a link"), "{e}");
    assert_eq!(local_version(&dir).unwrap(), was, "nothing committed");
    back(&f, &moved);
    // A delete file (the position delete of key 8): a Parquet file of the rebuild's that is no
    // live data file.
    let in_use: Vec<PathBuf> = current_scan_files(&rebuild)
        .unwrap()
        .into_iter()
        .map(|s| PathBuf::from(s.path))
        .collect();
    let deletes: Vec<PathBuf> = walk(&rebuild.join("data"))
        .into_iter()
        .filter(|p| p.extension().is_some_and(|x| x == "parquet") && !in_use.contains(p))
        .collect();
    assert_eq!(deletes.len(), 1, "{deletes:?}");
    let moved = elsewhere.join("del.parquet");
    swap(&deletes[0], &moved);
    let e = adopt_local(&dir, &rebuild).unwrap_err().to_string();
    assert!(e.contains("is a link"), "{e}");
    assert_eq!(local_version(&dir).unwrap(), was, "nothing committed");
    back(&deletes[0], &moved);
    // It a FIFO: refused before it is read, not waited on.
    std::fs::rename(&deletes[0], &moved).unwrap();
    fifo(&deletes[0]);
    let e = adopt_local(&dir, &rebuild).unwrap_err().to_string();
    assert!(e.contains("is not a plain file"), "{e}");
    assert_eq!(local_version(&dir).unwrap(), was, "nothing committed");
    back(&deletes[0], &moved);
    adopt_local(&dir, &rebuild).unwrap();
    assert_eq!(live(&dir), BTreeMap::from([(1, "A".to_string())]));
    let _ = std::fs::remove_dir_all(&elsewhere);
}

/// A FIFO made at `at`.
#[cfg(unix)]
fn fifo(at: &Path) {
    let path = std::ffi::CString::new(at.as_os_str().as_encoded_bytes()).unwrap();
    // SAFETY: `path` is a NUL-terminated path that outlives the call.
    assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0, "mkfifo");
}

/// A rebuild whose tombstone file lies, links resolved, outside it (its key names a directory
/// of the rebuild's that is a link): refused before it is read, nothing committed.
#[cfg(unix)]
#[test]
fn a_rebuild_whose_tombstone_file_lies_through_a_linked_directory_is_refused() {
    let dir = table("linked-tombstone-dir");
    let rebuild = dir.join("resync").join("r1");
    step(
        &rebuild,
        &[c("c", 1, "A", 5), c("c", 8, "y", 5)],
        8,
        &[("state", "seeding"), ("seed", SEED_DONE)],
    );
    step(&rebuild, &[c("d", 8, "", 6)], 9, &[("state", "level")]);
    let was = local_version(&dir).unwrap();
    let key = table_tombstones(&meta(&rebuild)).unwrap().unwrap().key;
    // The file moved elsewhere, reached through `ts`, a link in the rebuild, and the rebuild's
    // metadata naming it there.
    let elsewhere = tmp_dir("linked-tombstone-dir-elsewhere");
    std::fs::create_dir_all(&elsewhere).unwrap();
    std::fs::rename(rebuild.join(&key), elsewhere.join("t.puffin")).unwrap();
    std::os::unix::fs::symlink(&elsewhere, rebuild.join("ts")).unwrap();
    let p = rebuild.join(format!("metadata/v{}.metadata.json", version_of(&rebuild)));
    let text = std::fs::read_to_string(&p)
        .unwrap()
        .replace(&format!("\"{key}\""), "\"ts/t.puffin\"");
    std::fs::write(&p, text).unwrap();
    assert_eq!(
        table_tombstones(&meta(&rebuild)).unwrap().unwrap().key,
        "ts/t.puffin"
    );
    let e = adopt_local(&dir, &rebuild).unwrap_err().to_string();
    assert!(
        e.contains("tombstone file") && e.contains("outside it"),
        "{e}"
    );
    assert_eq!(local_version(&dir).unwrap(), was, "nothing committed");
    let _ = std::fs::remove_dir_all(&elsewhere);
}

/// Every file under `dir`, at any depth.
#[cfg(unix)]
fn walk(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for e in std::fs::read_dir(dir).unwrap() {
        let p = e.unwrap().path();
        if p.is_dir() {
            out.extend(walk(&p));
        } else {
            out.push(p);
        }
    }
    out
}

/// A rebuild whose `metadata/` is a link: refused before its lock, marker or claim is made.
#[cfg(unix)]
#[test]
fn a_rebuild_whose_metadata_is_a_link_is_refused() {
    let dir = table("linked-metadata");
    let rebuild = dir.join("resync").join("r1");
    step(
        &rebuild,
        &[c("c", 1, "A", 5)],
        8,
        &[("state", "level"), ("seed", SEED_DONE)],
    );
    let elsewhere = tmp_dir("linked-metadata-elsewhere");
    std::fs::rename(rebuild.join("metadata"), &elsewhere).unwrap();
    std::os::unix::fs::symlink(&elsewhere, rebuild.join("metadata")).unwrap();
    let e = adopt_local(&dir, &rebuild).unwrap_err().to_string();
    assert!(e.contains("is a link"), "{e}");
    assert!(!elsewhere.join(ADOPTION_LOCK).exists());
    assert!(!elsewhere.join(ADOPTION_MARKER).exists());
    let _ = std::fs::remove_dir_all(&elsewhere);
}

/// A marker naming, as its tombstone file, one the table's history names: the name is not
/// used (each attempt writes a file of a name it makes), so that file is neither overwritten
/// nor deleted, by an adoption refused or by one that lands.
#[test]
fn a_marker_naming_a_tombstone_file_the_table_names_leaves_it_alone() {
    let dir = table("marker-names");
    // The table's own tombstone file, named the way an adoption names its own.
    let rebuild = dir.join("resync").join("r0");
    step(
        &rebuild,
        &[c("c", 1, "A", 5), c("c", 9, "x", 5)],
        8,
        &[("state", "seeding"), ("seed", SEED_DONE)],
    );
    step(&rebuild, &[c("d", 9, "", 6)], 9, &[("state", "level")]);
    adopt_local(&dir, &rebuild).unwrap();
    let key = table_tombstones(&meta(&dir)).unwrap().unwrap().key;
    let bytes = std::fs::read(dir.join(&key)).unwrap();
    // A second rebuild with tombstones of its own, its marker naming that file.
    let r1 = dir.join("resync").join("r1");
    step(
        &r1,
        &[c("c", 2, "B", 7), c("c", 8, "y", 7)],
        10,
        &[("state", "seeding"), ("seed", SEED_DONE)],
    );
    step(&r1, &[c("d", 8, "", 8)], 11, &[("state", "level")]);
    let forged = || {
        std::fs::write(
            r1.join("metadata").join(ADOPTION_MARKER),
            json!({
                "snapshot_id": 4242,
                "base_version": local_version(&dir).unwrap().unwrap(),
                "tombstones_key": key,
            })
            .to_string(),
        )
        .unwrap();
    };
    forged();
    // Refused by the caller's check, once its undo is armed: the named file is not deleted.
    let was = local_version(&dir).unwrap();
    let refuse = |_: &Value, _: &Value| -> Result<(), String> { Err("not now".to_string()) };
    let e = adopt_local_checked(&dir, &r1, &refuse)
        .unwrap_err()
        .to_string();
    assert!(e.contains("not now"), "{e}");
    assert_eq!(local_version(&dir).unwrap(), was, "nothing committed");
    assert_eq!(std::fs::read(dir.join(&key)).unwrap(), bytes, "not deleted");
    // Landed: its tombstones are a file of its own, and the named one is not overwritten.
    forged();
    let s = adopt_local(&dir, &r1).unwrap();
    assert_eq!(s.snapshot_id, 4242, "{s:?}");
    assert_eq!(
        std::fs::read(dir.join(&key)).unwrap(),
        bytes,
        "not overwritten"
    );
    let now = table_tombstones(&meta(&dir)).unwrap().unwrap();
    assert_ne!(now.key, key, "a file of the adoption's own");
    assert_eq!(now.count, 1, "{now:?}");
}

/// A file already at the name an attempt makes for its tombstone file (put there once the
/// marker names it): not this run's, so neither a refusal before the file is written nor the
/// write it makes fail deletes it.
#[test]
fn a_file_at_the_name_an_attempt_makes_is_not_undone() {
    let dir = table("name-taken");
    let rebuild = dir.join("resync").join("r1");
    step(
        &rebuild,
        &[c("c", 1, "A", 5), c("c", 8, "y", 5)],
        8,
        &[("state", "seeding"), ("seed", SEED_DONE)],
    );
    step(&rebuild, &[c("d", 8, "", 6)], 9, &[("state", "level")]);
    let placed = std::cell::RefCell::new(None::<PathBuf>);
    // Puts a file where the marker says this attempt writes its tombstone file.
    let put = || {
        let m: Value = serde_json::from_str(
            &std::fs::read_to_string(rebuild.join("metadata").join(ADOPTION_MARKER)).unwrap(),
        )
        .unwrap();
        let at = dir.join(m["tombstones_key"].as_str().unwrap());
        std::fs::write(&at, b"not this run's").unwrap();
        *placed.borrow_mut() = Some(at);
    };
    let was = local_version(&dir).unwrap();
    // Refused before it writes: the file is left.
    let refuse = |_: &Value, _: &Value| -> Result<(), String> {
        put();
        Err("not now".to_string())
    };
    let e = adopt_local_checked(&dir, &rebuild, &refuse)
        .unwrap_err()
        .to_string();
    assert!(e.contains("not now"), "{e}");
    let at = placed.borrow_mut().take().unwrap();
    assert_eq!(std::fs::read(&at).unwrap(), b"not this run's");
    // Its write finds the name taken and fails: the file is left.
    let pass = |_: &Value, _: &Value| -> Result<(), String> {
        put();
        Ok(())
    };
    let e = adopt_local_checked(&dir, &rebuild, &pass)
        .unwrap_err()
        .to_string();
    assert!(e.contains("cannot be made"), "{e}");
    let at = placed.borrow_mut().take().unwrap();
    assert_eq!(std::fs::read(&at).unwrap(), b"not this run's");
    assert_eq!(local_version(&dir).unwrap(), was, "nothing committed");
}

/// A table that once lived where the rebuild is (its history names that directory): the table
/// would read the rebuild's paths as keys of its own, other files. Refused, nothing committed.
#[test]
fn a_rebuild_where_the_table_once_lived_is_refused() {
    let dir = tmp_dir("lived-there");
    let first = dir.join("resync").join("r1");
    step(
        &first,
        &[c("c", 1, "a", 1), c("c", 2, "b", 1)],
        1,
        &[("state", "level"), ("seed", SEED_DONE)],
    );
    // The table moved up to `dir`: its history names `dir/resync/r1` as where it was written.
    for part in ["metadata", "data"] {
        std::fs::rename(first.join(part), dir.join(part)).unwrap();
    }
    std::fs::remove_dir_all(dir.join("resync")).unwrap();
    assert_eq!(
        live(&dir),
        BTreeMap::from([(1, "a".to_string()), (2, "b".to_string())])
    );
    // A rebuild made there now.
    step(
        &first,
        &[c("c", 1, "A", 5)],
        8,
        &[("state", "level"), ("seed", SEED_DONE)],
    );
    let was = local_version(&dir).unwrap();
    let e = adopt_local(&dir, &first).unwrap_err().to_string();
    assert!(e.contains("as another file than the rebuild's"), "{e}");
    assert_eq!(local_version(&dir).unwrap(), was, "nothing committed");
    assert_eq!(
        live(&dir),
        BTreeMap::from([(1, "a".to_string()), (2, "b".to_string())])
    );
}

/// A table with no live file, adopted onto: still an `overwrite`, as every adoption is.
#[test]
fn an_adoption_onto_a_table_with_no_live_file_is_an_overwrite() {
    let dir = tmp_dir("empty-table");
    step(&dir, &[], 1, &[("state", "level"), ("seed", SEED_DONE)]);
    assert!(live(&dir).is_empty());
    let rebuild = dir.join("resync").join("r1");
    step(
        &rebuild,
        &[c("c", 1, "A", 5)],
        8,
        &[("state", "level"), ("seed", SEED_DONE)],
    );
    let s = adopt_local(&dir, &rebuild).unwrap();
    let m = meta(&dir);
    let snap = m["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["snapshot-id"].as_i64() == Some(s.snapshot_id))
        .unwrap()
        .clone();
    assert_eq!(snap["summary"]["operation"], "overwrite", "{snap}");
    assert_eq!(live(&dir), BTreeMap::from([(1, "A".to_string())]));
}

#[test]
fn a_rebuild_being_adopted_takes_no_commit_and_a_running_adoption_no_second() {
    let dir = table("busy");
    let rebuild = dir.join("resync").join("r1");
    step(
        &rebuild,
        &[c("c", 1, "A", 5)],
        8,
        &[("state", "level"), ("seed", SEED_DONE)],
    );
    // Its marker made, as an adoption makes it before it reads the rebuild: a step's commit is
    // refused, and the rebuild stays as read.
    let marker = rebuild.join("metadata").join(ADOPTION_MARKER);
    let begun = json!({ "snapshot_id": 7, "base_version": version_of(&dir) }).to_string();
    std::fs::write(&marker, &begun).unwrap();
    let was = version_of(&rebuild);
    let e = step_with(
        &rebuild,
        &[c("c", 2, "B", 6)],
        9,
        &[("state", "level")],
        &[],
    )
    .unwrap_err();
    assert!(e.contains("being adopted"), "{e}");
    assert_eq!(
        version_of(&rebuild),
        was,
        "nothing committed to the rebuild"
    );
    // An adoption running holds the lock: a second is refused, and nothing changes.
    let lock = rebuild.join("metadata").join(ADOPTION_LOCK);
    std::fs::write(&lock, "").unwrap();
    let table_was = version_of(&dir);
    let e = adopt_local(&dir, &rebuild).unwrap_err().to_string();
    assert!(e.contains("is running"), "{e}");
    assert_eq!(version_of(&dir), table_was);
    assert!(
        marker.is_file() && lock.is_file(),
        "neither is the refused run's to remove"
    );
    // Once it is gone, the adoption begun is finished, as the same snapshot.
    std::fs::remove_file(&lock).unwrap();
    let s = adopt_local(&dir, &rebuild).unwrap();
    assert_eq!(s.snapshot_id, 7, "{s:?}");
    assert_eq!(live(&dir), BTreeMap::from([(1, "A".to_string())]));
    assert!(!rebuild.join("metadata").exists());
}

#[test]
fn a_clean_up_that_stopped_while_removing_the_metadata_is_finished_without_reading_it() {
    let dir = table("removal");
    let rebuild = dir.join("resync").join("r1");
    step(
        &rebuild,
        &[c("c", 1, "A", 5)],
        8,
        &[("state", "level"), ("seed", SEED_DONE)],
    );
    let kept = tmp_dir("removal-metadata");
    copy_dir(&rebuild.join("metadata"), &kept);
    let base_version = version_of(&dir);
    let s = adopt_local(&dir, &rebuild).unwrap();
    assert_eq!(s.clean_up_stopped, None, "{s:?}");
    // As if the removal had stopped after its metadata files went: the rebuild cannot be read,
    // and its marker says its files are deleted.
    copy_dir(&kept, &rebuild.join("metadata"));
    strip_metadata(&rebuild);
    std::fs::write(
        rebuild.join("metadata").join(ADOPTION_MARKER),
        json!({ "snapshot_id": s.snapshot_id, "base_version": base_version, "files_dropped": true })
            .to_string(),
    )
    .unwrap();
    let again = adopt_local(&dir, &rebuild).unwrap();
    assert!(again.finished_earlier, "{again:?}");
    assert_eq!(again.clean_up_stopped, None, "{again:?}");
    assert!(!rebuild.join("metadata").exists());
    assert_eq!(live(&dir), BTreeMap::from([(1, "A".to_string())]));

    // Not said to be deleted, and the rebuild unreadable: the clean-up stops, and says so; the
    // adoption stands.
    copy_dir(&kept, &rebuild.join("metadata"));
    strip_metadata(&rebuild);
    std::fs::write(
        rebuild.join("metadata").join(ADOPTION_MARKER),
        json!({ "snapshot_id": s.snapshot_id, "base_version": base_version }).to_string(),
    )
    .unwrap();
    let stopped = adopt_local(&dir, &rebuild).unwrap();
    assert!(stopped.finished_earlier, "{stopped:?}");
    let why = stopped.clean_up_stopped.unwrap_or_default();
    assert!(why.contains("cannot be read"), "{why}");
    assert!(
        rebuild.join("metadata").join(ADOPTION_MARKER).is_file(),
        "kept for a run again"
    );
    assert_eq!(live(&dir), BTreeMap::from([(1, "A".to_string())]));
    let _ = std::fs::remove_dir_all(&kept);
}

/// The rebuild's hint and metadata files removed, its manifests left: a table no longer.
fn strip_metadata(rebuild: &Path) {
    for e in std::fs::read_dir(rebuild.join("metadata")).unwrap() {
        let p = e.unwrap().path();
        let name = p.file_name().unwrap().to_string_lossy().into_owned();
        if name == "version-hint.text" || name.ends_with(".metadata.json") {
            std::fs::remove_file(&p).unwrap();
        }
    }
}

/// An empty `shapeshift.tombstones` says a table has none (an adopted rebuild that had none):
/// read raw, it would be joined onto the table's location as a file. Every read of the key
/// goes through the engine's metadata module, which reads it right; this keeps it so.
#[test]
fn the_tombstones_key_is_read_only_where_an_empty_one_is_read_as_none() {
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    let home = here.join("src").join("metadata.rs");
    assert!(home.is_file(), "{}", home.display());
    let mut files = Vec::new();
    rust_files(&here.join("src"), &mut files);
    assert!(
        files.iter().any(|f| f.ends_with("src/merge.rs")),
        "the crate's own sources are read"
    );
    // The constant is this crate's own; its string is not: the crates beside it, where the
    // workspace has them (a packaged crate has none).
    let siblings = here.parent().and_then(|root| std::fs::read_dir(root).ok());
    for crate_dir in siblings.into_iter().flatten().flatten() {
        let crate_dir = crate_dir.path();
        let named = crate_dir
            .file_name()
            .unwrap()
            .to_string_lossy()
            .into_owned();
        if named.starts_with("shapeshift-") && crate_dir != here && crate_dir.join("src").is_dir() {
            rust_files(&crate_dir.join("src"), &mut files);
        }
    }
    let mut raw = Vec::new();
    for f in files.iter().filter(|f| **f != home) {
        let text = std::fs::read_to_string(f).unwrap();
        for (n, line) in text.lines().enumerate() {
            let code = line.split("//").next().unwrap_or_default();
            for token in ["TOMBSTONES_KEY", "\"shapeshift.tombstones\""] {
                for (at, _) in code.match_indices(token) {
                    let after = code[at + token.len()..].trim_start();
                    let before = code[..at].trim_end();
                    if after.starts_with(']')
                        || before.ends_with("get(")
                        || before.ends_with("::get(")
                    {
                        raw.push(format!("{}:{}: {}", f.display(), n + 1, line.trim()));
                    }
                }
            }
        }
    }
    assert!(
        raw.is_empty(),
        "read raw, not through the metadata module:\n{}",
        raw.join("\n")
    );
}

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for e in std::fs::read_dir(dir).unwrap() {
        let p = e.unwrap().path();
        if p.is_dir() {
            rust_files(&p, out);
        } else if p.extension().is_some_and(|x| x == "rs") {
            out.push(p);
        }
    }
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let p = e.path();
        if p.is_dir() {
            copy_dir(&p, &to.join(e.file_name()));
        } else {
            std::fs::copy(&p, to.join(e.file_name())).unwrap();
        }
    }
}
