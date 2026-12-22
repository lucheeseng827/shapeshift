//! `check`, `compact` and a merge on tables with equality deletes, as Flink's upsert mode
//! writes them.
//! The tables under `tests/fixtures/equality/` were written by Iceberg's own Java writers
//! (`examples/check/EqualityTables.java`), and each `<name>.rows.json` beside them holds its
//! live rows as Iceberg's own reader reads them: every check here must find exactly those, and
//! a compaction must leave exactly those in its files.

use std::path::{Path, PathBuf};

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Float32Type, Float64Type, Int32Type, Int64Type, TimestampMicrosecondType,
};
use arrow_array::Array;
use arrow_schema::{DataType, TimeUnit};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{json, Value};

use shapeshift_core::{
    ApplyMode, ChangesSpec, ColumnSpec, ColumnType, Compression, MergeSummary, PushOutcome,
    QualityRule, Shaper, Sink,
};
use shapeshift_iceberg::{
    check_local, compact_table, current_scan_files, evolve_fields, read_manifest_entries,
    read_manifest_list, table_fields, CheckOptions, CheckOutcome, CompactOptions, IcebergSink,
    PartVal,
};

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join(format!("tests/fixtures/equality/{name}"))
}

/// The table's live rows, as Iceberg's reader reads them.
fn live(name: &str) -> Vec<Value> {
    let text = std::fs::read_to_string(fixture(&format!("{name}.rows.json"))).unwrap();
    serde_json::from_str(&text).unwrap()
}

fn rules(yaml: &str) -> Vec<QualityRule> {
    serde_yaml::from_str(yaml).unwrap()
}

fn check(name: &str, rules: &[QualityRule], since: Option<i64>) -> CheckOutcome {
    check_at(&fixture(name), rules, since)
}

fn check_at(dir: &Path, rules: &[QualityRule], since: Option<i64>) -> CheckOutcome {
    check_local(
        dir,
        &CheckOptions {
            rules,
            merge_on: &[],
            since,
            latest: false,
            event_time: None,
            now_us: 0,
        },
    )
    .unwrap()
}

#[test]
fn an_upserted_tables_rows_are_its_live_ones_as_icebergs_reader_reads_them() {
    // Three commits keyed by id, each deleting every key it writes: 1-5; then 2 and 3
    // again (3 twice, its first row deleted by position) and 6; then 4 deleted, 1 again.
    let rows = live("upsert");
    let r = rules(
        "- { rule: unique, columns: [id] }\n\
         - { rule: accepted_values, column: status, values: [new, billed, shipped] }\n\
         - { rule: range, column: amount, min: 0 }\n",
    );
    let all = check("upsert", &r, None);
    assert_eq!(all.rows_read, rows.len() as u64);
    assert_eq!(all.rows_read, 5);
    assert_eq!(all.files_read, 3);
    assert_eq!(all.quality.rules[0].failed, 0, "every id is live once");
    let refunded = rows.iter().filter(|r| r["status"] == "refunded").count();
    let negative = rows
        .iter()
        .filter(|r| r["amount"].as_f64().unwrap() < 0.0)
        .count();
    assert_eq!(all.quality.rules[1].failed, refunded as u64);
    assert_eq!(all.quality.rules[2].failed, negative as u64);
    assert_eq!((refunded, negative), (1, 1));
    // The first commit's delete is no newer than any file, so it is not read; the second's
    // and third's delete 2 and 3, then 4 and 1, of the first file. 3's first row in the second
    // file is a position delete's, not counted here.
    assert_eq!(all.equality_delete_files, 2);
    assert_eq!(all.rows_equality_deleted, 4);

    // Since the first commit: the second's and third's rows, as live now.
    let first = all.snapshots[0].snapshot_id;
    let since = check("upsert", &r, Some(first));
    assert_eq!((since.rows_read, since.files_read), (4, 2));
    assert_eq!(since.quality.rules[0].failed, 0);
    assert_eq!(
        since.equality_delete_files, 1,
        "only the third's can delete from them"
    );
    assert_eq!(since.rows_equality_deleted, 0);

    // Since the second: the third's one row, which no delete is newer than.
    let second = all.snapshots[1].snapshot_id;
    let since = check("upsert", &r, Some(second));
    assert_eq!((since.rows_read, since.equality_delete_files), (1, 0));

    // No rule: the rows are still counted with the deletes applied, not from the manifests.
    let none = check("upsert", &[], None);
    assert_eq!((none.rows_read, none.rows_equality_deleted), (5, 4));
}

#[test]
fn a_delete_reaches_its_partition_or_with_an_unpartitioned_spec_every_file() {
    // Written unpartitioned, then partitioned by region: `a` deleted in the EU partition of
    // the new spec (not the US `a`, nor the `a` the unpartitioned file holds), then `b` and `e`
    // in the unpartitioned spec, which reaches every file.
    let rows = live("regions");
    let r = rules(
        "- { rule: unique, columns: [sku, region] }\n\
         - { rule: accepted_values, column: region, values: [EU] }\n\
         - { rule: not_null, column: qty }\n",
    );
    let all = check("regions", &r, None);
    assert_eq!(all.rows_read, rows.len() as u64);
    assert_eq!((all.rows_read, all.files_read), (4, 3));
    assert_eq!(all.quality.rules[0].failed, 0);
    let outside = rows.iter().filter(|r| r["region"] != "EU").count();
    assert_eq!(all.quality.rules[1].failed, outside as u64);
    assert_eq!(outside, 1, "the US `a`");
    assert_eq!(all.quality.rules[2].failed, 0);
    assert_eq!(
        (all.equality_delete_files, all.rows_equality_deleted),
        (2, 3)
    );

    // Since the first append: the partitioned one's four rows, less the EU `a` and `e`.
    let first = all.snapshots[0].snapshot_id;
    let since = check("regions", &r, Some(first));
    assert_eq!(since.rows_read, 2);
    assert_eq!(since.rows_equality_deleted, 2);
    // Since the last delete: nothing was added after it.
    let last = all.snapshots.last().unwrap().snapshot_id;
    assert_eq!(check("regions", &r, Some(last)).rows_read, 0);
}

#[test]
fn a_delete_column_a_file_lacks_takes_its_partition_value_or_its_default() {
    // Format version 3, partitioned by region, its deletes on two columns. A migrated file
    // in EU lacks `region` (its rows take the partition's value), and the files before `tier`
    // was added lack it (their rows take its initial default, "std"). (a, EU) is deleted in EU,
    // so the migrated file's `a`; (c, std) and (a, gold) in US, so `c` and not the US `a`.
    let rows = live("keys");
    let r = rules(
        "- { rule: unique, columns: [sku] }\n\
         - { rule: accepted_values, column: region, values: [EU] }\n\
         - { rule: accepted_values, column: tier, values: [std, gold] }\n",
    );
    let all = check("keys", &r, None);
    assert_eq!(all.rows_read, rows.len() as u64);
    assert_eq!((all.rows_read, all.files_read), (4, 3));
    assert_eq!(
        all.quality.rules[0].failed, 0,
        "the migrated file's `a` is deleted"
    );
    let outside = rows.iter().filter(|r| r["region"] != "EU").count();
    assert_eq!(all.quality.rules[1].failed, outside as u64);
    assert_eq!(outside, 1, "the US `a`");
    assert_eq!(
        all.quality.rules[2].failed, 0,
        "older rows read `tier` as its default"
    );
    assert_eq!(
        (all.equality_delete_files, all.rows_equality_deleted),
        (2, 2)
    );

    // Since the first append: the EU file after it. The US delete reaches no file read, so it
    // is not read; the EU one is, and deletes nothing there.
    let first = all.snapshots[0].snapshot_id;
    let since = check("keys", &r, Some(first));
    assert_eq!((since.rows_read, since.files_read), (2, 1));
    assert_eq!(
        (since.equality_delete_files, since.rows_equality_deleted),
        (1, 0)
    );
}

/// A copy of a fixture table to compact, without the checksum files Hadoop writes beside each.
fn copy_of(name: &str, test: &str) -> TableCopy {
    fn copy(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).unwrap();
        for e in std::fs::read_dir(from).unwrap() {
            let e = e.unwrap();
            let name = e.file_name();
            if e.file_type().unwrap().is_dir() {
                copy(&e.path(), &to.join(&name));
            } else if !name.to_string_lossy().ends_with(".crc") {
                std::fs::copy(e.path(), to.join(&name)).unwrap();
            }
        }
    }
    // One root per table and test: tests run at once, and each removes its own.
    let root =
        std::env::temp_dir().join(format!("ss-equality-{}-{test}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let dir = root.join(name);
    copy(&fixture(name), &dir);
    TableCopy { root, dir }
}

/// A copy of a fixture table, removed when the test ends (whether it passes or not).
struct TableCopy {
    root: PathBuf,
    dir: PathBuf,
}

impl std::ops::Deref for TableCopy {
    type Target = Path;
    fn deref(&self) -> &Path {
        &self.dir
    }
}

impl AsRef<Path> for TableCopy {
    fn as_ref(&self) -> &Path {
        &self.dir
    }
}

impl Drop for TableCopy {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

/// The rows a compacted table's files hold, as JSON, read from the files themselves (no
/// value filled in from the metadata) less the positions its delete files name. Sorted.
fn rows_in_files(dir: &Path) -> Vec<Value> {
    let mut out = Vec::new();
    for f in current_scan_files(dir).unwrap() {
        let file = std::fs::File::open(&f.path).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .build()
            .unwrap();
        let mut pos = 0u64;
        for batch in reader {
            let batch = batch.unwrap();
            for i in 0..batch.num_rows() {
                let deleted = f.deleted_positions.binary_search(&pos).is_ok();
                pos += 1;
                if deleted {
                    continue;
                }
                let mut row = serde_json::Map::new();
                for (field, col) in batch.schema().fields().iter().zip(batch.columns()) {
                    let v = if col.is_null(i) {
                        Value::Null
                    } else {
                        match field.data_type() {
                            DataType::Int32 => col.as_primitive::<Int32Type>().value(i).into(),
                            DataType::Int64 => col.as_primitive::<Int64Type>().value(i).into(),
                            DataType::Float32 => col.as_primitive::<Float32Type>().value(i).into(),
                            DataType::Float64 => col.as_primitive::<Float64Type>().value(i).into(),
                            DataType::Utf8 => col.as_string::<i32>().value(i).into(),
                            DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => {
                                iso(col.as_primitive::<TimestampMicrosecondType>().value(i)).into()
                            }
                            other => panic!("{other:?} is in no fixture"),
                        }
                    };
                    row.insert(field.name().clone(), v);
                }
                out.push(Value::Object(row));
            }
        }
    }
    out.sort_by_key(|r| r.to_string());
    out
}

/// A `timestamptz` value as `EqualityTables.java` writes one into `<name>.rows.json`: an ISO
/// instant, to the second (no fixture holds a fraction of one).
fn iso(us: i64) -> String {
    let (days, rem) = (us.div_euclid(86_400_000_000), us.rem_euclid(86_400_000_000));
    assert_eq!(
        rem % 1_000_000,
        0,
        "a fraction of a second is in no fixture"
    );
    let secs = rem / 1_000_000;
    // The civil date of a day count (Howard Hinnant's days-from-civil, inverted).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        secs / 3600,
        secs / 60 % 60,
        secs % 60
    )
}

fn sorted(mut rows: Vec<Value>) -> Vec<Value> {
    rows.sort_by_key(|r| r.to_string());
    rows
}

/// The table's current metadata.
fn metadata(dir: &Path) -> Value {
    let hint = std::fs::read_to_string(dir.join("metadata/version-hint.text")).unwrap();
    let path = dir.join(format!("metadata/v{}.metadata.json", hint.trim()));
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// A path the table's metadata records, where the table is now: a manifest written before the
/// table was copied names where it was.
fn here(dir: &Path, meta: &Value, recorded: &str) -> PathBuf {
    let location = meta["location"].as_str().unwrap();
    match recorded.strip_prefix(location) {
        Some(rest) => dir.join(rest.trim_start_matches('/')),
        None => PathBuf::from(recorded),
    }
}

/// The current snapshot's summary, and the entries of its delete manifest.
fn compacted(dir: &Path) -> (Value, Vec<shapeshift_iceberg::ManifestEntry>) {
    let meta = metadata(dir);
    let snapshot = meta["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["snapshot-id"] == meta["current-snapshot-id"])
        .unwrap()
        .clone();
    let list = std::fs::read(here(
        dir,
        &meta,
        snapshot["manifest-list"].as_str().unwrap(),
    ))
    .unwrap();
    let mut deletes = Vec::new();
    for m in read_manifest_list(&list).unwrap() {
        if m.content == 1 {
            let bytes = std::fs::read(here(dir, &meta, &m.path)).unwrap();
            deletes.extend(read_manifest_entries(&bytes).unwrap());
        }
    }
    (snapshot["summary"].clone(), deletes)
}

/// The partition of each live data file the current snapshot lists, sorted and distinct, as
/// its manifest records it.
fn data_partitions(dir: &Path) -> Vec<Vec<PartVal>> {
    let meta = metadata(dir);
    let here = |p: &str| here(dir, &meta, p);
    let snapshot = meta["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["snapshot-id"] == meta["current-snapshot-id"])
        .unwrap();
    let list = std::fs::read(here(snapshot["manifest-list"].as_str().unwrap())).unwrap();
    let mut out: Vec<Vec<PartVal>> = Vec::new();
    for m in read_manifest_list(&list).unwrap() {
        if m.content != 0 {
            continue;
        }
        for e in read_manifest_entries(&std::fs::read(here(&m.path)).unwrap()).unwrap() {
            if e.is_live() && !out.contains(&e.partition) {
                out.push(e.partition);
            }
        }
    }
    out.sort_by_key(|p| format!("{p:?}"));
    out
}

fn column(name: &str, ty: ColumnType, required: bool) -> ColumnSpec {
    ColumnSpec {
        name: name.into(),
        from: None,
        ty,
        transform: None,
        required,
        default: None,
    }
}

#[test]
fn a_compaction_applies_the_equality_deletes_and_keeps_the_live_rows() {
    let dir = copy_of("upsert", "compact");
    let r = rules(
        "- { rule: unique, columns: [id] }\n\
         - { rule: accepted_values, column: status, values: [new, billed, shipped] }\n",
    );
    let before = check_at(&dir, &r, None);
    // A reader that applies only position deletes refuses the table.
    let refused = current_scan_files(&dir).unwrap_err().to_string();
    assert!(refused.contains("equality-delete"), "{refused}");

    let s = compact_table(&dir, &CompactOptions::default()).unwrap();
    // Three files, one carrying a position delete, the other two reached by a newer
    // equality delete: all three into one. One position-delete file and three
    // equality-delete files removed, the first commit's among them (it deletes nothing:
    // no file is older than it).
    assert_eq!(
        (
            s.data_files_rewritten,
            s.data_files_written,
            s.data_files_kept
        ),
        (3, 1, 0)
    );
    assert_eq!(
        (s.delete_files_removed, s.equality_delete_files_removed),
        (4, 3)
    );
    assert_eq!(
        (s.position_deletes_applied, s.equality_deletes_applied),
        (1, 4)
    );
    assert_eq!(s.rows_rewritten, 5);

    // The file written holds exactly the rows Iceberg's reader reads, and no delete is left.
    assert_eq!(rows_in_files(&dir), sorted(live("upsert")));
    let after = check_at(&dir, &r, None);
    assert_eq!((after.rows_read, after.equality_delete_files), (5, 0));
    assert_eq!(after.rows_read, before.rows_read);
    let failed = |o: &CheckOutcome| o.quality.rules.iter().map(|r| r.failed).collect::<Vec<_>>();
    assert_eq!(failed(&after), failed(&before));

    // The snapshot records each delete file it removed as what it is: an equality delete
    // keeps its content (2) and its columns.
    let (summary, deletes) = compacted(&dir);
    assert_eq!(summary["operation"], "replace");
    assert_eq!(summary["removed-delete-files"], "4");
    assert_eq!(summary["removed-position-delete-files"], "1");
    assert_eq!(summary["removed-equality-delete-files"], "3");
    assert_eq!(summary["total-equality-deletes"], "0");
    let mut kinds: Vec<(i32, Vec<i32>)> = deletes
        .iter()
        .map(|e| (e.content, e.equality_ids.clone()))
        .collect();
    kinds.sort();
    assert_eq!(
        kinds,
        vec![(1, vec![]), (2, vec![1]), (2, vec![1]), (2, vec![1])]
    );
    assert!(deletes.iter().all(|e| !e.is_live()), "every one DELETED");

    // Nothing left to do.
    let again = compact_table(&dir, &CompactOptions::default()).unwrap();
    assert_eq!((again.snapshot_id, again.data_files_kept), (None, 1));
}

#[test]
fn a_compacted_file_holds_the_partition_value_a_migrated_file_left_out() {
    // Partitioned by region, `qty` an int. The EU file written without `region` (as a
    // migrated file is) loses `a` and `b` to deletes of (a, EU) and (b, EU), which match it
    // only through its partition value, and keeps `f`; a US file loses `c` to (c, US), and
    // another a row to a position delete.
    let dir = copy_of("zones", "compact");
    let r = rules("- { rule: unique, columns: [sku, region] }\n");
    let before = check_at(&dir, &r, None);
    assert_eq!(before.rows_read, 6);

    let s = compact_table(&dir, &CompactOptions::default()).unwrap();
    assert_eq!((s.data_files_rewritten, s.data_files_written), (4, 2));
    assert_eq!(s.partitions_compacted, 2);
    assert_eq!(
        (s.delete_files_removed, s.equality_delete_files_removed),
        (4, 3)
    );
    assert_eq!(
        (s.position_deletes_applied, s.equality_deletes_applied),
        (1, 3)
    );

    // Read from the files themselves: `f` holds EU, and `qty` is still an int.
    let rows = rows_in_files(&dir);
    assert_eq!(rows, sorted(live("zones")));
    assert!(rows
        .iter()
        .any(|r| r["sku"] == "f" && r["region"] == "EU" && r["qty"] == 3));
    let after = check_at(&dir, &r, None);
    assert_eq!((after.rows_read, after.equality_delete_files), (6, 0));
    assert_eq!(after.quality.rules[0].failed, 0);

    // A merge refuses the compacted table when a spec declares `qty` an `int64`: the table's is
    // an `int`, and the refusal names the spec type that writes one. Nothing is written.
    let version = metadata(&dir)["last-sequence-number"].clone();
    let mut shape = Shaper::new(
        vec![
            column("sku", ColumnType::String, true),
            column("region", ColumnType::String, false),
            column("qty", ColumnType::Int64, false),
        ],
        false,
    )
    .unwrap();
    shape
        .push(&json!({"sku": "a", "region": "EU", "qty": 11}))
        .unwrap();
    let batch = shape.flush().unwrap().unwrap();
    let merged = IcebergSink::create_merge(
        &dir,
        shape.schema(),
        Compression::Snappy,
        &["region".to_string()],
        &["sku".to_string(), "region".to_string()],
    )
    .and_then(|mut sink| {
        sink.write_batch(&batch)?;
        sink.finish()
    });
    let refused = match merged {
        Ok(_) => panic!("a merge is refused"),
        Err(e) => e.to_string(),
    };
    assert!(
        refused.contains("`qty`")
            && refused.contains("`int`")
            && refused.contains("`long`")
            && refused.contains("declare the column `int32`"),
        "{refused}"
    );
    assert_eq!(metadata(&dir)["last-sequence-number"], version);
    assert_eq!(rows_in_files(&dir), sorted(live("zones")));
}

#[test]
fn a_compaction_writes_back_partitions_on_another_engines_types() {
    // Identity partitions on an `int`, a `float` and a `timestamptz`, and `hour` on another
    // `timestamptz`, keyed by `id` and the identity partitions' columns. A file migrated with
    // only `id` and `seen` loses `a` and `b` to deletes that match it only through the values
    // its partition records; another delete names a `w` no row of it has.
    let dir = copy_of("readings", "compact");
    let r = rules(
        "- { rule: unique, columns: [id] }\n\
         - { rule: unique, columns: [id, bucket] }\n\
         - { rule: range, column: w, min: 1 }\n",
    );
    let before = check_at(&dir, &r, None);
    assert_eq!((before.rows_read, before.equality_delete_files), (4, 3));
    let partitions = data_partitions(&dir);
    // Each value as the manifests Iceberg's writers wrote record it: the int, the float's four
    // bytes, the instant in micros, the hours since the epoch.
    assert_eq!(
        partitions,
        vec![
            vec![
                PartVal::Int(1),
                PartVal::Float(0.5),
                PartVal::Long(1_767_225_600_000_000),
                PartVal::Int(492_322),
            ],
            vec![
                PartVal::Int(2),
                PartVal::Float(1.5),
                PartVal::Long(1_767_312_000_000_000),
                PartVal::Int(492_323),
            ],
        ]
    );

    let s = compact_table(&dir, &CompactOptions::default()).unwrap();
    assert_eq!(
        (
            s.data_files_rewritten,
            s.data_files_written,
            s.partitions_compacted
        ),
        (4, 2, 2)
    );
    assert_eq!(
        (s.delete_files_removed, s.equality_delete_files_removed),
        (3, 3)
    );
    assert_eq!(
        (s.position_deletes_applied, s.equality_deletes_applied),
        (0, 3)
    );

    // The manifests written record the same partitions, and the files hold the rows Iceberg's
    // reader reads, with the migrated `c`'s `bucket`, `w` and `at` its partition's values and
    // each column of the type it was.
    assert_eq!(data_partitions(&dir), partitions);
    let rows = rows_in_files(&dir);
    assert_eq!(rows, sorted(live("readings")));
    assert!(rows.iter().any(|r| r["id"] == "c"
        && r["bucket"] == 1
        && r["w"] == 0.5
        && r["at"] == "2026-01-01T00:00:00Z"));
    let after = check_at(&dir, &r, None);
    assert_eq!((after.rows_read, after.equality_delete_files), (4, 0));
    let failed = |o: &CheckOutcome| o.quality.rules.iter().map(|r| r.failed).collect::<Vec<_>>();
    assert_eq!(failed(&after), failed(&before));
    assert_eq!(failed(&after), vec![1, 0, 2]);
}

/// The type each of the table's data files holds the column `name` as, from the files under
/// its `data/`, sorted (a table with equality deletes has no scan of its live files only).
fn column_types(dir: &Path, name: &str) -> Vec<DataType> {
    let mut out: Vec<DataType> = std::fs::read_dir(dir.join("data"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "parquet"))
        .map(|p| {
            let file = std::fs::File::open(p).unwrap();
            let schema = ParquetRecordBatchReaderBuilder::try_new(file)
                .unwrap()
                .schema()
                .clone();
            schema.field_with_name(name).unwrap().data_type().clone()
        })
        .collect();
    out.sort_by_key(|t| format!("{t:?}"));
    out
}

#[test]
fn a_delete_matches_a_column_promoted_from_int_to_long_from_either_side() {
    // `n` was an `int`, then promoted to `long`. A delete written after the promotion (a
    // `long` key) deletes 1 from the file written before it (an `int` column); one from a
    // writer that still holds the old schema (`int` keys) deletes 2 there, and 4 from a file
    // written after it (a `long` column).
    let rows = live("promoted");
    let r = rules(
        "- { rule: unique, columns: [n] }\n\
         - { rule: range, column: n, min: 3 }\n\
         - { rule: accepted_values, column: v, values: [c, d, e, f] }\n",
    );
    assert_eq!(
        column_types(&fixture("promoted"), "n"),
        vec![
            DataType::Int32,
            DataType::Int32,
            DataType::Int32,
            DataType::Int64,
            DataType::Int64
        ],
        "data and deletes of both widths"
    );
    let all = check("promoted", &r, None);
    assert_eq!(all.rows_read, rows.len() as u64);
    assert_eq!(all.rows_read, 4);
    assert_eq!(
        (all.equality_delete_files, all.rows_equality_deleted),
        (2, 3)
    );
    let failed = |o: &CheckOutcome| o.quality.rules.iter().map(|r| r.failed).collect::<Vec<_>>();
    // The later 2 is live, once; 2 is below 3; `g` is not accepted.
    assert_eq!(failed(&all), vec![0, 1, 1]);

    // A compaction applies them both ways, and writes `n` as the `long` it is now.
    let dir = copy_of("promoted", "compact");
    let s = compact_table(&dir, &CompactOptions::default()).unwrap();
    assert_eq!(
        (s.equality_delete_files_removed, s.equality_deletes_applied),
        (2, 3)
    );
    assert_eq!(
        (
            s.data_files_rewritten,
            s.data_files_written,
            s.data_files_kept
        ),
        (3, 1, 0)
    );
    let held = rows_in_files(&dir);
    assert_eq!(held, sorted(rows));
    assert!(held.iter().any(|r| r["n"] == 5_000_000_000_i64));
    let theirs: Vec<String> = std::fs::read_dir(fixture("promoted").join("data"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    let written: Vec<DataType> = current_scan_files(&dir)
        .unwrap()
        .iter()
        .filter(|f| !theirs.iter().any(|t| f.path.ends_with(&format!("/{t}"))))
        .map(|f| {
            let file = std::fs::File::open(&f.path).unwrap();
            let builder = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
            builder
                .schema()
                .field_with_name("n")
                .unwrap()
                .data_type()
                .clone()
        })
        .collect();
    assert_eq!(written, vec![DataType::Int64], "{written:?}");
    let after = check_at(&dir, &r, None);
    assert_eq!((after.rows_read, after.equality_delete_files), (4, 0));
    assert_eq!(failed(&after), failed(&all));
}

#[test]
fn a_timestamp_field_for_a_timestamptz_column_is_refused_as_a_changed_type() {
    // A shape writes `timestamp`; the table's `at` is a `timestamptz`. Types compare by their
    // Iceberg names, so the two are not taken for one another.
    let meta = metadata(&fixture("readings"));
    let mut fields = table_fields(&meta).unwrap();
    evolve_fields(&mut fields, &meta).unwrap();
    fields
        .iter_mut()
        .find(|f| f.name == "at")
        .unwrap()
        .iceberg_type = "timestamp".to_string();
    let err = evolve_fields(&mut fields, &meta).unwrap_err().to_string();
    assert!(
        err.contains("`at`")
            && err.contains("`timestamptz`")
            && err.contains("`timestamp`")
            && err.contains("declare the column `timestamptz`"),
        "{err}"
    );
    // Another type altogether is refused without the hint: no spec type of the narrower
    // three would write it.
    fields
        .iter_mut()
        .find(|f| f.name == "at")
        .unwrap()
        .iceberg_type = "string".to_string();
    let err = evolve_fields(&mut fields, &meta).unwrap_err().to_string();
    assert!(
        err.contains("from `timestamptz` to `string`") && !err.contains("declare the column"),
        "{err}"
    );
}

/// Merge `rows` (`n`, `v`, and `op` for a change feed ordered by `v`) into the `promoted` table
/// at `dir`, on `n`.
fn merge_promoted(dir: &Path, rows: &[Value], feed: bool) -> MergeSummary {
    let cols = vec![
        column("n", ColumnType::Int64, true),
        column("v", ColumnType::String, false),
    ];
    let key = ["n".to_string()];
    let mut sh = Shaper::new(cols, false).unwrap();
    if feed {
        let spec = ChangesSpec {
            preset: None,
            op: "op".into(),
            insert: vec![json!("c")],
            update: vec![json!("u")],
            delete: vec![json!("d")],
            skip: vec![],
            row: None,
            key_from: None,
            order_by: vec!["v".into()],
            tombstone_retention: None,
        };
        sh = sh.with_changes(&spec, ApplyMode::Upsert, &key).unwrap();
    }
    for r in rows {
        assert_eq!(sh.push(r).unwrap(), PushOutcome::Appended, "{r}");
    }
    let mut sink =
        IcebergSink::create_merge(dir, sh.table_schema(), Compression::Snappy, &[], &key).unwrap();
    if feed {
        sink.order_changes_by(&["v".to_string()], 7 * 86_400_000)
            .unwrap();
    }
    if let Some(b) = sh.flush().unwrap() {
        sink.write_batch(&b).unwrap();
    }
    sink.finish().unwrap().merge.expect("a merge reports")
}

/// The current snapshot's summary count `key`.
fn total(dir: &Path, key: &str) -> String {
    compacted(dir).0[key].as_str().unwrap().to_string()
}

/// What `f` returns, and the warnings it says through `tracing` on this thread.
fn warnings_of<T>(f: impl FnOnce() -> T) -> (T, String) {
    said_of(tracing::Level::WARN, f)
}

/// What `f` returns, and what it says through `tracing` on this thread at `level` or above.
fn said_of<T>(level: tracing::Level, f: impl FnOnce() -> T) -> (T, String) {
    use std::sync::{Arc, Mutex};
    #[derive(Clone, Default)]
    struct Said(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Said {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    // A dispatcher that wants nothing, kept for the whole test binary. With one test's
    // subscriber the only one registered, tracing asks a callsite another thread reaches first
    // only that thread's subscriber (none), caches "never", and this test's events are lost. With
    // two, it asks every live one, so a capture sees its own events whichever thread came first.
    static KEEPER: std::sync::OnceLock<tracing::Dispatch> = std::sync::OnceLock::new();
    KEEPER.get_or_init(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));
    let said = Said::default();
    let writer = said.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(level)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let out = tracing::subscriber::with_default(subscriber, f);
    let text = String::from_utf8(said.0.lock().unwrap().clone()).unwrap();
    (out, text)
}

/// The warning a snapshot says when its prior counts more equality deletes than it holds.
const OVERCOUNT: &str = "counts more equality deletes than its delete manifests hold";

/// The warning a snapshot says when its prior's summary does not count its equality deletes.
const UNCOUNTED: &str = "does not count its equality deletes";

/// Set the current snapshot's summary count `key` to `value`, or with `None` remove it, as
/// another writer's summary might have it.
fn set_summary(dir: &Path, key: &str, value: Option<Value>) {
    let meta_path = {
        let hint = std::fs::read_to_string(dir.join("metadata/version-hint.text")).unwrap();
        dir.join(format!("metadata/v{}.metadata.json", hint.trim()))
    };
    let mut meta = metadata(dir);
    let id = meta["current-snapshot-id"].clone();
    let snapshot = meta["snapshots"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|s| s["snapshot-id"] == id)
        .unwrap();
    let summary = snapshot["summary"].as_object_mut().unwrap();
    match value {
        Some(v) => {
            summary.insert(key.to_string(), v);
        }
        None => {
            summary.remove(key);
        }
    }
    std::fs::write(&meta_path, meta.to_string()).unwrap();
}

#[test]
fn a_merge_matches_only_the_rows_the_equality_deletes_leave() {
    // `promoted`'s first file (`n` as `int`) holds 1, 2 and 3; equality deletes removed 1 and 2
    // from it, and 4 from the file written as `long`. Live: 3, 2 (rewritten, as `int`), 5e9
    // and 6.
    let dir = copy_of("promoted", "merge");
    let (m, said) = warnings_of(|| {
        merge_promoted(
            &dir,
            &[
                json!({ "n": 1, "v": "m1" }),
                json!({ "n": 2, "v": "m2" }),
                json!({ "n": 3, "v": "m3" }),
                json!({ "n": 4, "v": "m4" }),
                json!({ "n": 6, "v": "m6" }),
                json!({ "n": 7, "v": "m7" }),
            ],
            false,
        )
    });
    // The table's own summary counts what its manifests hold: nothing to say of it.
    assert!(
        !said.contains(OVERCOUNT) && !said.contains(UNCOUNTED),
        "{said}"
    );
    // 1 and 4 were deleted: inserted again, with nothing to delete. 2 is matched in the file
    // that rewrote it only (its row in the first file is deleted already), 3 through an `int`
    // column, 6 through a `long` one.
    assert_eq!((m.keys_inserted, m.keys_updated), (3, 3), "{m:?}");
    assert_eq!((m.prior_rows_replaced, m.position_deletes), (3, 3), "{m:?}");

    // The equality deletes still stand: a reader that applies them reads the merged rows.
    let r = rules("- { rule: unique, columns: [n] }\n");
    let read = check_at(&dir, &r, None);
    assert_eq!((read.rows_read, read.equality_delete_files), (7, 2));
    assert_eq!(read.quality.rules[0].failed, 0);
    // The summary counts each kind apart: the merge's position deletes, the equality deletes it
    // carried.
    assert_eq!(total(&dir, "total-equality-deletes"), "3");
    assert_eq!(total(&dir, "total-position-deletes"), "3");
    assert_eq!(total(&dir, "total-delete-files"), "3");

    // A compaction applies both kinds: the rows are the merge's and 5e9's.
    let s = compact_table(&dir, &CompactOptions::default()).unwrap();
    assert_eq!(
        (s.position_deletes_applied, s.equality_deletes_applied),
        (3, 3)
    );
    // Its own counts: no delete of either kind left.
    for key in [
        "total-equality-deletes",
        "total-position-deletes",
        "total-delete-files",
    ] {
        assert_eq!(total(&dir, key), "0", "{key}");
    }
    let want: Vec<Value> = [1, 2, 3, 4, 6, 7]
        .iter()
        .map(|n| json!({ "n": n, "v": format!("m{n}") }))
        .chain([json!({ "n": 5_000_000_000_i64, "v": "e" })])
        .collect();
    assert_eq!(rows_in_files(&dir), sorted(want));
}

#[test]
fn a_change_is_judged_against_the_live_rows_only() {
    // Ordered by `v`: a change older than a live row of its key is stale. A row an equality
    // delete removed is not live, so it judges nothing.
    let dir = copy_of("promoted", "changes");
    let m = merge_promoted(
        &dir,
        &[
            // 1 ("a") and 4 ("d") were deleted: their changes are inserts, not stale.
            json!({ "op": "u", "n": 1, "v": "0" }),
            json!({ "op": "u", "n": 4, "v": "c" }),
            // 2's live row is "g" (its "b" is deleted): newer than it.
            json!({ "op": "u", "n": 2, "v": "h" }),
            // 6's is "f": older than it.
            json!({ "op": "u", "n": 6, "v": "a" }),
            json!({ "op": "d", "n": 3, "v": "z" }),
        ],
        true,
    );
    assert_eq!(m.changes_stale, 1, "{m:?}");
    assert_eq!((m.keys_inserted, m.keys_updated), (2, 1), "{m:?}");
    assert_eq!((m.keys_deleted, m.rows_deleted), (1, 1), "{m:?}");
    // 2's "g" and 3's "c" from the table, and the stale change's own row from the file this
    // write wrote; not 2's deleted "b".
    assert_eq!((m.prior_rows_replaced, m.position_deletes), (1, 3), "{m:?}");

    compact_table(&dir, &CompactOptions::default()).unwrap();
    assert_eq!(
        rows_in_files(&dir),
        sorted(vec![
            json!({ "n": 1, "v": "0" }),
            json!({ "n": 2, "v": "h" }),
            json!({ "n": 4, "v": "c" }),
            json!({ "n": 5_000_000_000_i64, "v": "e" }),
            json!({ "n": 6, "v": "f" }),
        ])
    );
}

#[test]
fn a_file_written_while_its_key_was_an_int_is_pruned_by_its_bounds() {
    // The first file holds 1 to 3 and the third 2, written as `int`s (4-byte bounds); the
    // second, 4 to 5e9. Only the second can hold 7.
    let dir = copy_of("promoted", "prune");
    let m = merge_promoted(&dir, &[json!({ "n": 7, "v": "m7" })], false);
    assert_eq!((m.data_files_scanned, m.data_files_pruned), (1, 2), "{m:?}");
    assert_eq!((m.keys_inserted, m.position_deletes), (1, 0), "{m:?}");
}

#[test]
fn a_carried_count_past_what_the_manifests_hold_is_taken_as_all_of_them() {
    // Another writer's summary counts 99 equality deletes where the manifests hold 3. The
    // merge's snapshot takes every delete its manifests count but its own as equality deletes
    // (3), rather than a negative count of position deletes, and its own 1 as what it is. It
    // says so, rather than drop the bad count unsaid.
    let dir = copy_of("promoted", "overcount");
    set_summary(&dir, "total-equality-deletes", Some(json!("99")));
    let (m, said) = warnings_of(|| merge_promoted(&dir, &[json!({ "n": 3, "v": "m3" })], false));
    assert!(said.contains(OVERCOUNT), "{said}");
    assert!(
        said.contains("counted=99") && said.contains("held=3"),
        "{said}"
    );
    assert_eq!(m.position_deletes, 1, "{m:?}");
    assert_eq!(total(&dir, "total-equality-deletes"), "3");
    assert_eq!(total(&dir, "total-position-deletes"), "1");
}

#[test]
fn a_summary_without_the_equality_count_is_said_and_its_deletes_counted_as_position_deletes() {
    // Another writer's summary leaves out `total-equality-deletes`. The merge's snapshot cannot
    // tell the 3 equality deletes its manifests carry from position deletes, so it counts them
    // all as position deletes, beside its own 1, and says so.
    let dir = copy_of("promoted", "uncounted");
    set_summary(&dir, "total-equality-deletes", None);
    let (m, said) = warnings_of(|| merge_promoted(&dir, &[json!({ "n": 3, "v": "m3" })], false));
    assert!(
        said.contains(UNCOUNTED) && said.contains("held=3"),
        "{said}"
    );
    assert_eq!(m.position_deletes, 1, "{m:?}");
    assert_eq!(total(&dir, "total-equality-deletes"), "0");
    assert_eq!(total(&dir, "total-position-deletes"), "4");
}

/// Merge `rows` into the table at `dir` through a shape of `columns`, partitioned by
/// `partition_by` (the table's own) and keyed on `merge_on`.
fn merge_into(
    dir: &Path,
    columns: Vec<ColumnSpec>,
    partition_by: &[&str],
    merge_on: &[&str],
    rows: &[Value],
) -> MergeSummary {
    let mut sh = Shaper::new(columns, true).unwrap();
    for r in rows {
        assert_eq!(sh.push(r).unwrap(), PushOutcome::Appended, "{r}");
    }
    let partition_by: Vec<String> = partition_by.iter().map(|s| s.to_string()).collect();
    let merge_on: Vec<String> = merge_on.iter().map(|s| s.to_string()).collect();
    let mut sink = IcebergSink::create_merge(
        dir,
        sh.table_schema(),
        Compression::Snappy,
        &partition_by,
        &merge_on,
    )
    .unwrap();
    if let Some(b) = sh.flush().unwrap() {
        sink.write_batch(&b).unwrap();
    }
    sink.finish().unwrap().merge.expect("a merge reports")
}

/// `zones`' columns as a spec declares them: `qty` is the table's `int`.
fn zones_columns() -> Vec<ColumnSpec> {
    vec![
        column("sku", ColumnType::String, true),
        column("region", ColumnType::String, false),
        column("qty", ColumnType::Int32, false),
    ]
}

#[test]
fn a_merge_writes_an_int_column_and_takes_a_key_a_migrated_file_left_out_from_its_partition() {
    // `zones` is keyed by (sku, region) and partitioned by region; `qty` is an `int`. Its EU file
    // written without `region` (as a migrated file is) holds a live `f`, whose region is the
    // value its partition records: a merge matches it there. (c, US) is matched in the file that
    // wrote it again, not in the one its equality delete removed it from.
    let dir = copy_of("zones", "merge");
    let m = merge_into(
        &dir,
        zones_columns(),
        &["region"],
        &["sku", "region"],
        &[
            json!({"sku": "f", "region": "EU", "qty": 30}),
            json!({"sku": "a", "region": "US", "qty": 4}),
            json!({"sku": "c", "region": "US", "qty": 41}),
            json!({"sku": "g", "region": "EU", "qty": 1}),
        ],
    );
    assert_eq!((m.keys_inserted, m.keys_updated), (1, 3), "{m:?}");
    assert_eq!((m.prior_rows_replaced, m.position_deletes), (3, 3), "{m:?}");
    // The merge's file holds `qty` as the table's `int`.
    assert!(column_types(&dir, "qty")
        .iter()
        .all(|t| *t == DataType::Int32));

    let r = rules("- { rule: unique, columns: [sku, region] }\n");
    let read = check_at(&dir, &r, None);
    assert_eq!(read.rows_read, 7);
    assert_eq!(read.quality.rules[0].failed, 0);
    compact_table(&dir, &CompactOptions::default()).unwrap();
    let want: Vec<Value> = live("zones")
        .into_iter()
        .filter(|r| {
            !matches!(
                (r["sku"].as_str(), r["region"].as_str()),
                (Some("f"), Some("EU")) | (Some("a" | "c"), Some("US"))
            )
        })
        .chain([
            json!({"sku": "f", "region": "EU", "qty": 30}),
            json!({"sku": "a", "region": "US", "qty": 4}),
            json!({"sku": "c", "region": "US", "qty": 41}),
            json!({"sku": "g", "region": "EU", "qty": 1}),
        ])
        .collect();
    assert_eq!(rows_in_files(&dir), sorted(want));
}

/// `readings`' columns as a spec declares them, and its partitions.
fn readings_columns() -> Vec<ColumnSpec> {
    vec![
        column("id", ColumnType::String, true),
        column("bucket", ColumnType::Int32, false),
        column("w", ColumnType::Float32, false),
        column("at", ColumnType::TimestampTz, false),
        column("seen", ColumnType::TimestampTz, false),
    ]
}

const READINGS_PARTITIONS: [&str; 4] = ["bucket", "w", "at", "hour(seen)"];

#[test]
fn a_merge_on_an_int_and_a_timestamptz_writes_the_partitions_iceberg_does() {
    // `readings` is partitioned by identity on an `int`, a `float` and a `timestamptz`, and by
    // `hour` on another `timestamptz`. Keyed here on `id`, `bucket` (an `int`) and `at` (a
    // `timestamptz`). `c` lives in a file migrated with only `id` and `seen`, so its `bucket` and
    // `at` are its partition's.
    let dir = copy_of("readings", "merge");
    let m = merge_into(
        &dir,
        readings_columns(),
        &READINGS_PARTITIONS,
        &["id", "bucket", "at"],
        &[
            // The instant `a`'s `at` is, given with an offset.
            json!({"id": "a", "bucket": 2, "w": 1.5, "at": "2026-01-02T01:00:00+01:00",
                   "seen": "2026-03-02T09:15:00Z"}),
            json!({"id": "c", "bucket": 1, "w": 0.5, "at": "2026-01-01T00:00:00Z",
                   "seen": "2026-03-02T09:20:00Z"}),
            // A new partition; its `w` is written as the nearest `float`.
            json!({"id": "z", "bucket": 3, "w": 2.25, "at": "2026-01-03T00:00:00Z",
                   "seen": "2026-03-02T09:30:00Z"}),
        ],
    );
    assert_eq!((m.keys_inserted, m.keys_updated), (1, 2), "{m:?}");
    assert_eq!(m.prior_rows_replaced, 2, "{m:?}");

    // Each partition as Iceberg's writers record one: the int, the float's four bytes, the
    // instant in micros, the hours since the epoch.
    let partitions = data_partitions(&dir);
    for p in [
        vec![
            PartVal::Int(1),
            PartVal::Float(0.5),
            PartVal::Long(1_767_225_600_000_000),
            PartVal::Int(492_322),
        ],
        vec![
            PartVal::Int(2),
            PartVal::Float(1.5),
            PartVal::Long(1_767_312_000_000_000),
            PartVal::Int(492_323),
        ],
        vec![
            PartVal::Int(1),
            PartVal::Float(0.5),
            PartVal::Long(1_767_225_600_000_000),
            PartVal::Int(492_345),
        ],
        vec![
            PartVal::Int(2),
            PartVal::Float(1.5),
            PartVal::Long(1_767_312_000_000_000),
            PartVal::Int(492_345),
        ],
        vec![
            PartVal::Int(3),
            PartVal::Float(2.25),
            PartVal::Long(1_767_398_400_000_000),
            PartVal::Int(492_345),
        ],
    ] {
        assert!(partitions.contains(&p), "{p:?} in {partitions:?}");
    }
    for (name, ty) in [
        ("bucket", DataType::Int32),
        ("w", DataType::Float32),
        (
            "at",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        ),
    ] {
        // The migrated file holds no `bucket`, `w` or `at`.
        let types = column_types_present(&dir, name);
        assert!(types.iter().all(|t| *t == ty), "{name}: {types:?}");
    }

    compact_table(&dir, &CompactOptions::default()).unwrap();
    let want: Vec<Value> = vec![
        json!({"id": "a", "bucket": 1, "w": 0.5, "at": "2026-01-01T00:00:00Z", "seen": "2026-03-01T10:40:00Z"}),
        json!({"id": "c", "bucket": 1, "w": 0.5, "at": "2026-01-01T00:00:00Z", "seen": "2026-03-02T09:20:00Z"}),
        json!({"id": "a", "bucket": 2, "w": 1.5, "at": "2026-01-02T00:00:00Z", "seen": "2026-03-02T09:15:00Z"}),
        json!({"id": "e", "bucket": 2, "w": 1.5, "at": "2026-01-02T00:00:00Z", "seen": "2026-03-01T11:55:00Z"}),
        json!({"id": "z", "bucket": 3, "w": 2.25, "at": "2026-01-03T00:00:00Z", "seen": "2026-03-02T09:30:00Z"}),
    ];
    assert_eq!(rows_in_files(&dir), sorted(want));
}

/// The types the table's data files that hold the column `name` hold it as.
fn column_types_present(dir: &Path, name: &str) -> Vec<DataType> {
    std::fs::read_dir(dir.join("data"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "parquet"))
        .filter_map(|p| {
            let file = std::fs::File::open(p).unwrap();
            let schema = ParquetRecordBatchReaderBuilder::try_new(file)
                .unwrap()
                .schema()
                .clone();
            schema
                .field_with_name(name)
                .ok()
                .map(|f| f.data_type().clone())
        })
        .collect()
}

#[test]
fn a_float_is_no_merge_key_and_a_version_may_be_an_int_or_a_timestamptz() {
    let dir = copy_of("readings", "keys");
    let mut sh = Shaper::new(readings_columns(), true).unwrap();
    sh.push(&json!({"id": "a"})).unwrap();
    let partition_by = READINGS_PARTITIONS.map(String::from);
    let refused = IcebergSink::create_merge(
        &dir,
        sh.table_schema(),
        Compression::Snappy,
        &partition_by,
        &["id".to_string(), "w".to_string()],
    )
    .err()
    .expect("a float key is refused")
    .to_string();
    assert!(refused.contains("cannot merge on `w` (float)"), "{refused}");
    let mut sink = IcebergSink::create_merge(
        &dir,
        sh.table_schema(),
        Compression::Snappy,
        &partition_by,
        &["id".to_string()],
    )
    .unwrap();
    for v in ["bucket", "seen"] {
        sink.order_changes_by(&[v.to_string()], 0).unwrap();
    }
    let e = sink
        .order_changes_by(&["w".to_string()], 0)
        .unwrap_err()
        .to_string();
    assert!(e.contains("type `float` is not a version"), "{e}");
}

#[test]
fn a_key_a_migrated_file_holds_none_of_is_read_whole_from_its_partition() {
    // Keyed on `bucket` and `at` alone: the migrated file holds neither, so every row of it takes
    // both from its partition. (1, 2026-01-01) is `a`'s and the migrated `c`'s: both replaced.
    let dir = copy_of("readings", "given");
    let m = merge_into(
        &dir,
        readings_columns(),
        &READINGS_PARTITIONS,
        &["bucket", "at"],
        &[
            json!({"id": "q", "bucket": 1, "w": 0.5, "at": "2026-01-01T00:00:00Z",
                 "seen": "2026-03-02T09:00:00Z"}),
        ],
    );
    assert_eq!((m.keys_inserted, m.keys_updated), (0, 1), "{m:?}");
    assert_eq!((m.prior_rows_replaced, m.position_deletes), (2, 2), "{m:?}");
    compact_table(&dir, &CompactOptions::default()).unwrap();
    let mut ids: Vec<String> = rows_in_files(&dir)
        .iter()
        .map(|r| r["id"].as_str().unwrap().to_string())
        .collect();
    ids.sort();
    assert_eq!(ids, ["a", "e", "q"]);
}

#[test]
fn an_overwrite_of_a_partition_with_equality_deletes_is_refused_and_the_table_left_as_it_was() {
    // `promoted` is unpartitioned, so an overwrite replaces its one partition, whose manifests
    // hold another engine's equality deletes: refused before any snapshot is written.
    let dir = copy_of("promoted", "overwrite");
    let before = metadata(&dir);
    let files = |d: &Path| {
        let mut f: Vec<_> = std::fs::read_dir(d.join("data"))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        f.sort();
        f
    };
    let data_before = files(&dir);
    let mut sh = Shaper::new(
        vec![
            column("n", ColumnType::Int64, true),
            column("v", ColumnType::String, false),
        ],
        true,
    )
    .unwrap();
    sh.push(&json!({"n": 9, "v": "o"})).unwrap();
    let batch = sh.flush().unwrap().unwrap();
    let mut sink =
        IcebergSink::create(&dir, sh.table_schema(), Compression::Snappy, true, &[]).unwrap();
    sink.overwrite_partitions().unwrap();
    sink.write_batch(&batch).unwrap();
    let refused = sink.finish().expect_err("refused").to_string();
    assert!(
        refused.contains("cannot overwrite by partition") && refused.contains("equality-delete"),
        "{refused}"
    );
    assert_eq!(metadata(&dir), before);
    assert_eq!(
        files(&dir),
        data_before,
        "the refused write's file is removed"
    );
    let r = rules("- { rule: unique, columns: [n] }\n");
    assert_eq!(check_at(&dir, &r, None).rows_read, 4);
}

#[test]
fn a_merge_says_what_the_equality_deletes_it_holds_cost() {
    // `promoted`'s two equality-delete files hold 3 keys, held for the whole scan.
    let dir = copy_of("promoted", "held");
    let (_, said) = said_of(tracing::Level::DEBUG, || {
        merge_promoted(&dir, &[json!({ "n": 3, "v": "m3" })], false)
    });
    let line = said
        .lines()
        .find(|l| l.contains("the merge holds another engine's equality deletes"))
        .unwrap_or_else(|| panic!("{said}"));
    assert!(
        line.contains("files=2") && line.contains("keys=3") && line.contains("bytes="),
        "{line}"
    );
}
