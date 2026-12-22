//! `check`: the rules run over the rows a table holds, reading only what the snapshots since a
//! given one added, with deleted rows skipped and a compaction's rewrite not read again; and
//! the volume and freshness it reports. The tables here are shapeshift's own; a table another
//! engine wrote is checked through the binary (`shapeshift-cli/tests/check.rs`) and against
//! PyIceberg (`examples/check/verify_foreign.py`).

use serde_json::{json, Value};

use shapeshift_core::{ColumnSpec, ColumnType, Compression, QualityRule, ShapeError, Shaper, Sink};
use shapeshift_iceberg::{
    check_local, compact_table, expire_table, CheckOptions, CompactOptions, ExpireOptions,
    IcebergSink,
};

fn tmp_dir(name: &str) -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!("ss-check-{}-{}", std::process::id(), name));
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

fn shaper() -> Shaper {
    Shaper::new(
        vec![
            col("id", ColumnType::Int64),
            col("amount", ColumnType::Float64),
            col("at", ColumnType::Timestamp),
        ],
        false,
    )
    .unwrap()
}

/// Append (or, with `key`, merge) `rows` as one snapshot, and return its id.
fn write(dir: &std::path::Path, rows: &[Value], key: Option<&str>) -> i64 {
    let mut sh = shaper();
    for r in rows {
        sh.push(r).unwrap();
    }
    let batch = sh.flush().unwrap().unwrap();
    let mut sink = match key {
        Some(k) => {
            IcebergSink::create_merge(dir, sh.schema(), Compression::Snappy, &[], &[k.to_string()])
                .unwrap()
        }
        None => IcebergSink::create(dir, sh.schema(), Compression::Snappy, true, &[]).unwrap(),
    };
    sink.write_batch(&batch).unwrap();
    sink.finish().unwrap();
    current(dir)
}

fn current(dir: &std::path::Path) -> i64 {
    let meta = shapeshift_iceberg::table_metadata_local(dir)
        .unwrap()
        .unwrap();
    meta["current-snapshot-id"].as_i64().unwrap()
}

fn row(id: i64, amount: f64, at: &str) -> Value {
    json!({"id": id, "amount": amount, "at": at})
}

fn rules(yaml: &str) -> Vec<QualityRule> {
    serde_yaml::from_str(yaml).unwrap()
}

const NOW_US: i64 = 1_767_225_600_000_000; // 2026-01-01T00:00:00Z

fn opts<'a>(rules: &'a [QualityRule], since: Option<i64>) -> CheckOptions<'a> {
    CheckOptions {
        rules,
        merge_on: &[],
        since,
        latest: false,
        event_time: Some("at"),
        now_us: NOW_US,
    }
}

#[test]
fn a_check_since_a_snapshot_reads_only_what_came_after_it() {
    let dir = tmp_dir("since");
    let first = write(
        &dir,
        &[
            row(1, -5.0, "2025-12-01T00:00:00Z"),
            row(2, 3.0, "2025-12-01T00:00:00Z"),
        ],
        None,
    );
    let second = write(
        &dir,
        &[
            row(3, 4.0, "2025-12-31T00:00:00Z"),
            row(4, -1.0, "2025-12-31T06:00:00Z"),
        ],
        None,
    );
    write(&dir, &[row(5, 2.0, "2025-12-31T12:00:00Z")], None);
    let r = rules("- { rule: range, column: amount, min: 0, policy: quarantine }\n");

    // The whole table: every row, both negative amounts.
    let all = check_local(&dir, &opts(&r, None)).unwrap();
    assert_eq!((all.rows_read, all.files_read), (5, 3));
    assert_eq!(all.quality.rules[0].failed, 2);
    assert_eq!(all.rows_breaching, 2);
    assert_eq!(all.snapshots.len(), 3);

    // Since the first snapshot: the rows of the second and third, one of them negative.
    let since = check_local(&dir, &opts(&r, Some(first))).unwrap();
    assert_eq!((since.rows_read, since.files_read), (3, 2));
    assert_eq!(since.quality.rules[0].failed, 1);
    let ids: Vec<i64> = since.snapshots.iter().map(|s| s.snapshot_id).collect();
    assert_eq!(ids[0], second, "oldest first");
    assert_eq!(
        since
            .snapshots
            .iter()
            .map(|s| s.added_records)
            .collect::<Vec<_>>(),
        [Some(2), Some(1)]
    );
    let failure = since.quality.rules[0].first_failure.as_ref().unwrap();
    assert_eq!(failure.position, Some(1), "the second row of its file");
    assert!(failure.file.as_deref().unwrap().ends_with(".parquet"));
    // The newest event, and the snapshot to check from next time.
    assert_eq!(
        since.newest_event_us,
        Some(NOW_US - 12 * 3_600_000_000),
        "2025-12-31T12:00:00Z"
    );
    assert_eq!(since.snapshot_id, Some(current(&dir)));

    // Since the current snapshot: nothing new.
    let none = check_local(&dir, &opts(&r, Some(current(&dir)))).unwrap();
    assert_eq!((none.rows_read, none.snapshots.len()), (0, 0));
    assert_eq!(none.newest_event_us, None);

    // From the latest snapshot: nothing read, the current snapshot reported as where the next
    // check reads on from, whatever `since` says.
    let latest = check_local(
        &dir,
        &CheckOptions {
            latest: true,
            ..opts(&r, Some(42))
        },
    )
    .unwrap();
    assert_eq!((latest.rows_read, latest.files_read), (0, 0));
    assert!(latest.snapshots.is_empty() && latest.quality.rules[0].failed == 0);
    assert_eq!(latest.snapshot_id, Some(current(&dir)));
    assert_eq!(latest.since, Some(current(&dir)));

    // A snapshot the table never had: the position is lost, and the error says which kind.
    let e = check_local(&dir, &opts(&r, Some(42))).unwrap_err();
    assert!(matches!(e, ShapeError::SinceLost(_)), "{e:?}");
    let e = e.to_string();
    assert!(
        e.contains("snapshot 42 is not in the table's metadata"),
        "{e}"
    );
}

#[test]
fn a_check_from_the_latest_snapshot_of_an_empty_table_starts_from_its_beginning() {
    let dir = tmp_dir("latest-empty");
    let r = rules("- { rule: range, column: amount, min: 0, policy: quarantine }\n");
    write(&dir, &[row(1, -5.0, "2025-12-01T00:00:00Z")], None);
    // Rolled back to no snapshot at all: nothing to start after.
    let hint = dir.join("metadata/version-hint.text");
    let v: u32 = std::fs::read_to_string(&hint)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let path = dir.join(format!("metadata/v{v}.metadata.json"));
    let mut meta: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    meta["current-snapshot-id"] = json!(-1);
    std::fs::write(&path, serde_json::to_vec(&meta).unwrap()).unwrap();
    let latest = check_local(
        &dir,
        &CheckOptions {
            latest: true,
            ..opts(&r, None)
        },
    )
    .unwrap();
    assert_eq!(
        (latest.snapshot_id, latest.since, latest.rows_read),
        (None, None, 0)
    );
}

#[test]
fn deleted_rows_are_not_read_and_a_compaction_is_not_read_again() {
    let dir = tmp_dir("deletes");
    let first = write(
        &dir,
        &[
            row(1, -5.0, "2025-12-01T00:00:00Z"),
            row(2, 3.0, "2025-12-01T00:00:00Z"),
        ],
        None,
    );
    // A merge on id: id 1's negative row is replaced (a position delete on the first file),
    // and id 3 is new.
    let merged = write(
        &dir,
        &[
            row(1, 7.0, "2025-12-02T00:00:00Z"),
            row(3, -2.0, "2025-12-02T00:00:00Z"),
        ],
        Some("id"),
    );
    let r = rules("- { rule: range, column: amount, min: 0 }\n- { rule: unique, columns: [id] }\n");
    let all = check_local(&dir, &opts(&r, None)).unwrap();
    assert_eq!(all.rows_read, 3, "id 1's old row is deleted");
    assert_eq!(all.quality.rules[0].failed, 1, "only id 3 is negative now");
    assert_eq!(all.quality.rules[1].failed, 0, "id 1 is live once");
    assert_eq!(all.rows_breaching, 0, "a `warn` rule is no breach");

    // A compaction rewrites every live row into a `replace` snapshot: a check since the
    // merge reads none of it.
    compact_table(&dir, &CompactOptions::default()).unwrap();
    let after = check_local(&dir, &opts(&r, Some(merged))).unwrap();
    assert_eq!(after.rows_read, 0);
    assert_eq!(after.files_rewritten, 1);
    assert_eq!(after.snapshots[0].operation.as_deref(), Some("replace"));
    assert!(!after.snapshots[0].read);
    // The whole table, after it: the same three live rows, from the compacted file.
    let all = check_local(&dir, &opts(&r, None)).unwrap();
    assert_eq!((all.rows_read, all.files_read), (3, 1));
    // Since the first snapshot: the compaction rewrote the merge's rows, added since, with the
    // first snapshot's: its file is read whole, the older row again, and the report says so.
    let since = check_local(&dir, &opts(&r, Some(first))).unwrap();
    assert_eq!((since.rows_read, since.files_reread), (3, 1));
    assert!(since.snapshots.iter().all(|s| s.read));
}

#[test]
fn a_check_since_an_expired_parent_reads_what_came_after_it_and_no_older_rewrite() {
    let dir = tmp_dir("expired");
    let first = write(
        &dir,
        &[
            row(1, 1.0, "2025-12-01T00:00:00Z"),
            row(2, 2.0, "2025-12-01T00:00:00Z"),
        ],
        None,
    );
    // A merge replaces id 1 (a delete on the first file), then an append.
    write(&dir, &[row(1, 10.0, "2025-12-02T00:00:00Z")], Some("id"));
    write(&dir, &[row(3, 3.0, "2025-12-03T00:00:00Z")], None);
    // A compaction that only applies deletes rewrites the first file alone: a file of `first`.
    compact_table(
        &dir,
        &CompactOptions {
            target_file_size: 0,
            ..CompactOptions::default()
        },
    )
    .unwrap();
    // `first` expires; the merge after it, still kept, names it as its parent.
    let expired = expire_table(
        &dir,
        &ExpireOptions {
            older_than_ms: i64::MAX,
            retain_last: 3,
            dry_run: false,
        },
    )
    .unwrap();
    assert_eq!(expired.expired_snapshots, [first], "{expired:?}");
    let r = rules("- { rule: range, column: amount, min: 0 }\n");
    let since = check_local(&dir, &opts(&r, Some(first))).unwrap();
    // The merge's row and the append's: the compaction rewrote only `first`'s file.
    assert_eq!((since.rows_read, since.files_reread), (2, 0), "{since:?}");
    assert_eq!(since.files_rewritten, 1);
    // An id the table never had is still refused.
    assert!(check_local(&dir, &opts(&r, Some(12345))).is_err());
}

#[test]
fn a_rule_on_a_column_the_table_lacks_or_cannot_check_is_refused() {
    let dir = tmp_dir("refused");
    write(&dir, &[row(1, 1.0, "2025-12-01T00:00:00Z")], None);
    let r = rules("- { rule: not_null, column: email }\n");
    let e = check_local(&dir, &opts(&r, None)).unwrap_err().to_string();
    assert!(
        e.contains("no column `email` in the table (its columns: id, amount, at)"),
        "{e}"
    );
    let e = check_local(dir.join("nope"), &opts(&r, None))
        .unwrap_err()
        .to_string();
    assert!(e.contains("no Iceberg table at"), "{e}");
}

#[test]
fn a_catalog_tables_metadata_file_can_be_named_instead_of_its_directory() {
    let dir = tmp_dir("metadata-file");
    write(&dir, &[row(1, -1.0, "2025-12-01T00:00:00Z")], None);
    // A catalog's layout: no version hint, a metadata file of its own name.
    let meta = dir.join("metadata");
    let v = std::fs::read_dir(&meta)
        .unwrap()
        .filter_map(|e| e.ok().map(|e| e.path()))
        .find(|p| p.to_string_lossy().ends_with(".metadata.json"))
        .unwrap();
    let named = meta.join("00001-0c5e.metadata.json");
    std::fs::rename(&v, &named).unwrap();
    std::fs::remove_file(meta.join("version-hint.text")).unwrap();
    let r = rules("- { rule: range, column: amount, min: 0 }\n");
    assert!(check_local(&dir, &opts(&r, None)).is_err());
    let c = check_local(&named, &opts(&r, None)).unwrap();
    assert_eq!((c.rows_read, c.quality.rules[0].failed), (1, 1));
}
