//! Adding existing Parquet files to a table (`add_files_local`): the files' rows are the
//! table's, read back as its readers read them (through the name mapping the run writes); the
//! manifest describes each file as shapeshift's own writer would; every file the table could
//! not read is refused, all of them named, and nothing is committed; a partitioned table takes a
//! file whose rows are in one partition, read from its columns; and the files are never
//! deleted by the run, nor afterwards when they are outside the table.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Int32Array, Int64Array, LargeStringArray, RecordBatch, StringArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, UInt32Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use serde_json::Value;

use shapeshift_core::{Compression, Sink};
use shapeshift_iceberg::{
    add_files_local, compact_table, current_manifest_list_key, expire_table,
    for_each_live_batch_local, read_manifest_entries, read_manifest_list, table_metadata_local,
    AddFilesOptions, AddFilesSummary, CompactOptions, ExpireOptions, IcebergSink, ManifestEntry,
    NameMappingChange, PartVal,
};

fn tmp_dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("ss-add-files-{}-{}", std::process::id(), name));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn schema(fields: Vec<Field>) -> SchemaRef {
    Arc::new(Schema::new(fields))
}

/// The table's columns: `id` (required), `region`, `v`.
fn table_schema() -> SchemaRef {
    schema(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
        Field::new("v", DataType::Int64, true),
    ])
}

fn ids(v: &[i64]) -> ArrayRef {
    Arc::new(Int64Array::from(v.to_vec()))
}

fn strs(v: &[Option<&str>]) -> ArrayRef {
    Arc::new(StringArray::from(v.to_vec()))
}

fn longs(v: &[Option<i64>]) -> ArrayRef {
    Arc::new(Int64Array::from(v.to_vec()))
}

/// A table with one snapshot of `columns`, partitioned by `partition_by`.
fn table(dir: &Path, schema: SchemaRef, columns: Vec<ArrayRef>, partition_by: &[&str]) {
    let parts: Vec<String> = partition_by.iter().map(|s| s.to_string()).collect();
    let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
    let mut sink = IcebergSink::create(dir, schema, Compression::Snappy, true, &parts).unwrap();
    sink.write_batch(&batch).unwrap();
    sink.finish().unwrap();
}

/// The usual table: one row, `(1, eu, 10)`.
fn usual(dir: &Path, partition_by: &[&str]) {
    table(
        dir,
        table_schema(),
        vec![ids(&[1]), strs(&[Some("eu")]), longs(&[Some(10)])],
        partition_by,
    );
}

/// A Parquet file of `columns`, as another engine writes one (no field ids).
fn parquet(path: &Path, fields: Vec<Field>, columns: Vec<ArrayRef>) -> PathBuf {
    parquet_with(path, fields, columns, None)
}

fn parquet_with(
    path: &Path,
    fields: Vec<Field>,
    columns: Vec<ArrayRef>,
    props: Option<WriterProperties>,
) -> PathBuf {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let batch = RecordBatch::try_new(schema(fields), columns).unwrap();
    let mut w =
        ArrowWriter::try_new(std::fs::File::create(path).unwrap(), batch.schema(), props).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    path.to_path_buf()
}

/// A file of the table's three columns.
fn usual_file(path: &Path, id: &[i64], region: &[Option<&str>], v: &[Option<i64>]) -> PathBuf {
    parquet(
        path,
        vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8, true),
            Field::new("v", DataType::Int64, true),
        ],
        vec![ids(id), strs(region), longs(v)],
    )
}

fn add(dir: &Path, files: &[PathBuf]) -> shapeshift_core::Result<AddFilesSummary> {
    add_files_local(dir, files, &AddFilesOptions::default())
}

type Row = (i64, Option<String>, Option<i64>);

/// The table's live rows as `(id, region, v)`, sorted, as its readers lay them out.
fn rows(dir: &Path) -> Vec<Row> {
    let mut out = Vec::new();
    for_each_live_batch_local(dir, |b| {
        let id = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let region = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        let v = b.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
        for i in 0..b.num_rows() {
            out.push((
                id.value(i),
                region.is_valid(i).then(|| region.value(i).to_string()),
                v.is_valid(i).then(|| v.value(i)),
            ));
        }
        Ok(())
    })
    .unwrap();
    out.sort();
    out
}

fn row(id: i64, region: Option<&str>, v: Option<i64>) -> Row {
    (id, region.map(str::to_string), v)
}

fn meta(dir: &Path) -> Value {
    table_metadata_local(dir).unwrap().unwrap()
}

fn current_summary(dir: &Path) -> Value {
    let m = meta(dir);
    let id = m["current-snapshot-id"].clone();
    m["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["snapshot-id"] == id)
        .unwrap()["summary"]
        .clone()
}

/// Every live entry of the table's current snapshot.
fn entries(dir: &Path) -> Vec<ManifestEntry> {
    let m = meta(dir);
    let list = std::fs::read(dir.join(current_manifest_list_key(&m).unwrap())).unwrap();
    read_manifest_list(&list)
        .unwrap()
        .iter()
        .flat_map(|mf| read_manifest_entries(&std::fs::read(&mf.path).unwrap()).unwrap())
        .filter(|e| e.status != 2)
        .collect()
}

fn entry_of(dir: &Path, file: &Path) -> ManifestEntry {
    let path = file.canonicalize().unwrap().to_string_lossy().into_owned();
    entries(dir)
        .into_iter()
        .find(|e| e.file_path == path)
        .unwrap_or_else(|| panic!("no entry for {path}"))
}

fn by_id<T: Clone>(v: &[(i32, T)], id: i32) -> Option<T> {
    v.iter().find(|(i, _)| *i == id).map(|(_, x)| x.clone())
}

#[test]
fn a_files_rows_are_the_tables_and_the_file_is_left_as_it_was() {
    let dir = tmp_dir("roundtrip");
    let input = tmp_dir("roundtrip-in");
    usual(&dir, &[]);
    let file = usual_file(
        &input.join("a.parquet"),
        &[2, 3, 4],
        &[Some("us"), None, Some("eu")],
        &[Some(20), Some(30), None],
    );
    let before = std::fs::read(&file).unwrap();

    let s = add(&dir, std::slice::from_ref(&file)).unwrap();
    assert!(s.committed && !s.dry_run && !s.earlier_attempt, "{s:?}");
    assert_eq!(
        (s.files_added, s.rows, s.partitions, s.files_outside_table),
        (1, 3, 1, 1)
    );
    assert_eq!(s.bytes, before.len() as u64);
    assert_eq!(s.name_mapping, NameMappingChange::Written);
    assert_eq!(s.version, Some(2));

    assert_eq!(
        std::fs::read(&file).unwrap(),
        before,
        "the file is not touched"
    );
    assert_eq!(
        rows(&dir),
        vec![
            row(1, Some("eu"), Some(10)),
            row(2, Some("us"), Some(20)),
            row(3, None, Some(30)),
            row(4, Some("eu"), None),
        ]
    );
    let summary = current_summary(&dir);
    assert_eq!(summary["operation"], "append");
    assert_eq!(summary["added-data-files"], "1");
    assert_eq!(summary["total-records"], "4");
    let mapping: Value = serde_json::from_str(
        meta(&dir)["properties"]["schema.name-mapping.default"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        mapping,
        serde_json::json!([
            {"field-id": 1, "names": ["id"]},
            {"field-id": 2, "names": ["region"]},
            {"field-id": 3, "names": ["v"]},
        ])
    );
    // Adding more files keeps it.
    let more = usual_file(&input.join("b.parquet"), &[5], &[Some("us")], &[Some(50)]);
    assert_eq!(
        add(&dir, &[more]).unwrap().name_mapping,
        NameMappingChange::Kept
    );
}

#[test]
fn the_manifest_describes_a_file_as_shapeshifts_own_writer_would() {
    let dir = tmp_dir("oracle");
    let twin = tmp_dir("oracle-twin");
    let input = tmp_dir("oracle-in");
    usual(&dir, &[]);
    let id = [7, 3, 9];
    let region = [Some("mx"), None, Some("ca")];
    let v = [None, Some(-4), Some(12)];
    let file = usual_file(&input.join("a.parquet"), &id, &region, &v);
    add(&dir, std::slice::from_ref(&file)).unwrap();
    let ours = entry_of(&dir, &file);

    // The same rows written by shapeshift.
    table(
        &twin,
        table_schema(),
        vec![ids(&id), strs(&region), longs(&v)],
        &[],
    );
    let theirs = entries(&twin).pop().unwrap();

    assert_eq!(ours.record_count, 3);
    assert_eq!(
        ours.file_size as u64,
        std::fs::metadata(&file).unwrap().len()
    );
    assert_eq!(ours.value_counts, theirs.value_counts);
    assert_eq!(ours.lower_bounds, theirs.lower_bounds);
    assert_eq!(ours.upper_bounds, theirs.upper_bounds);
    // Null counts: the required column's 0, and each optional column's, which has nulls.
    assert_eq!(ours.null_counts, theirs.null_counts);
}

#[test]
fn an_optional_columns_null_count_is_recorded_where_its_writer_gave_one() {
    // A writer's count is recorded, a 0 among them; where it gave none (no statistics), none is,
    // so no reader skips the file for `IS NULL` on a count it never had.
    let dir = tmp_dir("nulls");
    let input = tmp_dir("nulls-in");
    usual(&dir, &[]);
    let file = usual_file(&input.join("a.parquet"), &[2], &[Some("us")], &[Some(1)]);
    add(&dir, std::slice::from_ref(&file)).unwrap();
    let e = entry_of(&dir, &file);
    assert_eq!(by_id(&e.null_counts, 1), Some(0), "required: none");
    assert_eq!(by_id(&e.null_counts, 2), Some(0));
    assert_eq!(by_id(&e.null_counts, 3), Some(0));
    // And with no statistics at all: value counts, a required column's 0, no other null count and
    // no bounds.
    let bare = parquet_with(
        &input.join("bare.parquet"),
        vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8, true),
            Field::new("v", DataType::Int64, true),
        ],
        vec![ids(&[3]), strs(&[None]), longs(&[Some(3)])],
        Some(
            WriterProperties::builder()
                .set_statistics_enabled(EnabledStatistics::None)
                .build(),
        ),
    );
    add(&dir, std::slice::from_ref(&bare)).unwrap();
    let e = entry_of(&dir, &bare);
    assert_eq!(e.value_counts, vec![(1, 1), (2, 1), (3, 1)]);
    assert_eq!(e.null_counts, vec![(1, 0)], "{e:?}");
    assert!(
        e.lower_bounds.is_empty() && e.upper_bounds.is_empty(),
        "{e:?}"
    );
}

#[test]
fn a_truncated_string_bound_is_still_a_bound() {
    let dir = tmp_dir("truncated");
    let input = tmp_dir("truncated-in");
    usual(&dir, &[]);
    let long = "m".repeat(40);
    let file = parquet_with(
        &input.join("a.parquet"),
        vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8, true),
        ],
        vec![ids(&[2, 3]), strs(&[Some("aaaa-first"), Some(&long)])],
        Some(
            WriterProperties::builder()
                .set_statistics_truncate_length(Some(4))
                .build(),
        ),
    );
    add(&dir, std::slice::from_ref(&file)).unwrap();
    let e = entry_of(&dir, &file);
    let lo = by_id(&e.lower_bounds, 2).unwrap();
    let hi = by_id(&e.upper_bounds, 2).unwrap();
    assert!(lo.as_slice() <= b"aaaa-first".as_slice(), "{lo:?}");
    assert!(hi.as_slice() >= long.as_bytes(), "{hi:?}");
    assert!(hi.len() <= 4, "the writer truncated it: {hi:?}");
}

#[test]
fn a_files_columns_are_found_by_field_id_when_it_has_them() {
    let dir = tmp_dir("ids");
    let input = tmp_dir("ids-in");
    usual(&dir, &[]);
    let with_id = |name: &str, ty: DataType, nullable: bool, id: i32| {
        Field::new(name, ty, nullable).with_metadata(
            [("PARQUET:field_id".to_string(), id.to_string())]
                .into_iter()
                .collect(),
        )
    };
    // Named otherwise, in another order: found by id.
    let file = parquet(
        &input.join("a.parquet"),
        vec![
            with_id("value", DataType::Int64, true, 3),
            with_id("key", DataType::Int64, false, 1),
        ],
        vec![longs(&[Some(70)]), ids(&[7])],
    );
    add(&dir, &[file]).unwrap();
    assert_eq!(
        rows(&dir),
        vec![row(1, Some("eu"), Some(10)), row(7, None, Some(70))]
    );

    // An id that is no field's, and ids on some columns only: refused.
    let unknown = parquet(
        &input.join("unknown.parquet"),
        vec![
            with_id("id", DataType::Int64, false, 1),
            with_id("w", DataType::Int64, true, 9),
        ],
        vec![ids(&[8]), longs(&[Some(1)])],
    );
    let mixed = parquet(
        &input.join("mixed.parquet"),
        vec![
            with_id("id", DataType::Int64, false, 1),
            Field::new("v", DataType::Int64, true),
        ],
        vec![ids(&[8]), longs(&[Some(1)])],
    );
    let e = add(&dir, &[unknown, mixed]).unwrap_err().to_string();
    assert!(e.contains("carries field id 9"), "{e}");
    assert!(e.contains("some do not"), "{e}");
}

#[test]
fn a_file_listed_twice_or_already_held_is_refused_and_a_retry_reports_its_run() {
    let dir = tmp_dir("dupes");
    let input = tmp_dir("dupes-in");
    usual(&dir, &[]);
    let a = usual_file(&input.join("a.parquet"), &[2], &[Some("us")], &[Some(2)]);
    let b = usual_file(&input.join("b.parquet"), &[3], &[Some("us")], &[Some(3)]);

    // A dry run checks and plans, and commits nothing.
    let dry = add_files_local(
        &dir,
        std::slice::from_ref(&a),
        &AddFilesOptions {
            dry_run: true,
            run_id: None,
        },
    )
    .unwrap();
    assert!(
        dry.dry_run
            && !dry.committed
            && dry.files_added == 1
            && dry.snapshot_id.is_none()
            && dry.version.is_none(),
        "{dry:?}"
    );
    assert_eq!(meta(&dir)["snapshots"].as_array().unwrap().len(), 1);

    // The same file twice, by two spellings.
    let again = input.join(".").join("a.parquet");
    let e = add(&dir, &[a.clone(), again]).unwrap_err().to_string();
    assert!(e.contains("is listed more than once"), "{e}");

    add(&dir, std::slice::from_ref(&a)).unwrap();
    let e = add(&dir, std::slice::from_ref(&a)).unwrap_err().to_string();
    assert!(e.contains("the table already holds it"), "{e}");

    // A run that committed, run again: its snapshot, and nothing added twice.
    let options = AddFilesOptions {
        dry_run: false,
        run_id: Some("load-7".into()),
    };
    let first = add_files_local(&dir, std::slice::from_ref(&b), &options).unwrap();
    let retry = add_files_local(&dir, std::slice::from_ref(&b), &options).unwrap();
    assert!(retry.earlier_attempt && retry.files_added == 0, "{retry:?}");
    assert_eq!(retry.snapshot_id, first.snapshot_id);
    assert_eq!(rows(&dir).len(), 3);
}

#[test]
fn every_file_the_table_cannot_read_is_named_and_none_is_added() {
    let dir = tmp_dir("refused");
    let input = tmp_dir("refused-in");
    usual(&dir, &[]);
    let version = meta(&dir)["snapshots"].as_array().unwrap().len();
    let f = |name: &str| input.join(name);
    let extra = parquet(
        &f("extra.parquet"),
        vec![
            Field::new("id", DataType::Int64, false),
            Field::new("note", DataType::Utf8, true),
        ],
        vec![ids(&[2]), strs(&[Some("x")])],
    );
    let large = parquet(
        &f("large.parquet"),
        vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::LargeUtf8, true),
        ],
        vec![
            ids(&[3]),
            Arc::new(LargeStringArray::from(vec![Some("eu")])) as ArrayRef,
        ],
    );
    let no_id = parquet(
        &f("no-id.parquet"),
        vec![Field::new("v", DataType::Int64, true)],
        vec![longs(&[Some(4)])],
    );
    let optional_id = parquet(
        &f("optional-id.parquet"),
        vec![Field::new("id", DataType::Int64, true)],
        vec![ids(&[5])],
    );
    let unsigned = parquet(
        &f("unsigned.parquet"),
        vec![
            Field::new("id", DataType::Int64, false),
            Field::new("v", DataType::UInt32, true),
        ],
        vec![ids(&[6]), Arc::new(UInt32Array::from(vec![Some(6u32)]))],
    );
    let not_parquet = f("not.parquet");
    std::fs::write(&not_parquet, b"id,region\n7,eu\n").unwrap();
    let missing = f("missing.parquet");

    let e = add(&dir, std::slice::from_ref(&missing))
        .unwrap_err()
        .to_string();
    assert!(e.contains("missing.parquet"), "{e}");

    let e = add(
        &dir,
        &[extra, large, no_id, optional_id, unsigned, not_parquet],
    )
    .unwrap_err()
    .to_string();
    for want in [
        "added none of the 6 file(s)",
        "column `note` is none of the table's fields",
        "column `region` is stored as BYTE_ARRAY",
        "LargeUtf8",
        "has no column for the required field `id`",
        "may hold nulls (it is optional), and the table's `id` is required",
        "column `v` is stored as INT32",
        "not.parquet",
    ] {
        assert!(e.contains(want), "{want:?} in {e}");
    }
    assert_eq!(
        meta(&dir)["snapshots"].as_array().unwrap().len(),
        version,
        "nothing committed"
    );
    assert_eq!(rows(&dir), vec![row(1, Some("eu"), Some(10))]);
}

#[test]
fn a_promoted_column_is_read_and_bounded_as_the_tables_type() {
    let dir = tmp_dir("promoted");
    let input = tmp_dir("promoted-in");
    usual(&dir, &[]);
    let file = parquet(
        &input.join("a.parquet"),
        vec![
            Field::new("id", DataType::Int64, false),
            Field::new("v", DataType::Int32, true),
        ],
        vec![
            ids(&[2, 3]),
            Arc::new(Int32Array::from(vec![Some(-5), Some(9)])),
        ],
    );
    add(&dir, std::slice::from_ref(&file)).unwrap();
    let e = entry_of(&dir, &file);
    assert_eq!(
        (by_id(&e.lower_bounds, 3), by_id(&e.upper_bounds, 3)),
        (
            Some((-5i64).to_le_bytes().to_vec()),
            Some(9i64.to_le_bytes().to_vec())
        )
    );
    assert_eq!(
        rows(&dir),
        vec![
            row(1, Some("eu"), Some(10)),
            row(2, None, Some(-5)),
            row(3, None, Some(9))
        ]
    );

    // Partitioned by a transform of a promoted column, the value is the table type's: an
    // int's truncation as a long's, past the int's least value.
    let by_v = tmp_dir("promoted-truncate");
    usual(&by_v, &["truncate(10, v)"]);
    let least = parquet(
        &input.join("least.parquet"),
        vec![
            Field::new("id", DataType::Int64, false),
            Field::new("v", DataType::Int32, true),
        ],
        vec![ids(&[4]), Arc::new(Int32Array::from(vec![Some(i32::MIN)]))],
    );
    add(&by_v, std::slice::from_ref(&least)).unwrap();
    assert!(matches!(
        entry_of(&by_v, &least).partition.as_slice(),
        [PartVal::Long(-2_147_483_650)]
    ));
}

#[test]
fn a_partitioned_tables_file_holds_one_partition_read_from_its_rows() {
    let dir = tmp_dir("identity");
    let input = tmp_dir("identity-in");
    usual(&dir, &["region"]);
    let f = |name: &str| input.join(name);
    let eu = usual_file(
        &f("eu.parquet"),
        &[2, 3],
        &[Some("eu"), Some("eu")],
        &[Some(2), None],
    );
    let none = usual_file(&f("none.parquet"), &[4], &[None], &[Some(4)]);
    add(&dir, &[eu.clone(), none.clone()]).unwrap();
    assert_eq!(
        entry_of(&dir, &eu).partition,
        vec![PartVal::Str("eu".into())]
    );
    assert_eq!(entry_of(&dir, &none).partition, vec![PartVal::Null]);

    let two = usual_file(
        &f("two.parquet"),
        &[5, 6],
        &[Some("eu"), Some("us")],
        &[None, None],
    );
    let half = usual_file(
        &f("half.parquet"),
        &[7, 8],
        &[Some("us"), None],
        &[None, None],
    );
    // A Hive layout's file, its partition value in its path only: refused, not null.
    let hive = parquet(
        &f("region=us/hive.parquet"),
        vec![
            Field::new("id", DataType::Int64, false),
            Field::new("v", DataType::Int64, true),
        ],
        vec![ids(&[9]), longs(&[Some(9)])],
    );
    let e = add(&dir, &[two, half, hive]).unwrap_err().to_string();
    assert!(
        e.contains("hive.parquet: has no column `region`, which the table partitions by"),
        "{e}"
    );
    assert!(
        e.contains("two.parquet: holds rows of more than one partition"),
        "{e}"
    );
    assert!(
        e.contains("half.parquet: holds rows of more than one partition"),
        "{e}"
    );

    // A compaction reads each file's partition value over its column (it has no ids): the
    // rows come back as they were, each in its own partition.
    let before = rows(&dir);
    compact_table(&dir, &CompactOptions::default()).unwrap();
    assert_eq!(rows(&dir), before);
    for e in entries(&dir) {
        assert_eq!(e.content, 0);
    }
}

#[test]
fn a_hidden_partition_is_the_transform_of_every_rows_value() {
    // day(ts) and bucket(4, id): values within one day, and ids in one bucket, whatever their
    // bounds say.
    let dir = tmp_dir("hidden");
    let input = tmp_dir("hidden-in");
    let ts_type = DataType::Timestamp(TimeUnit::Microsecond, None);
    let s = schema(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("ts", ts_type.clone(), true),
    ]);
    const DAY: i64 = 86_400_000_000;
    let ts = |v: &[i64]| -> ArrayRef { Arc::new(TimestampMicrosecondArray::from(v.to_vec())) };
    table(
        &dir,
        s,
        vec![ids(&[1]), ts(&[20_000 * DAY])],
        &["day(ts)", "bucket(4, id)"],
    );
    // The ids sharing id 1's bucket among the first few hundred.
    let bucket_of_1 = entries(&dir)[0].partition[1].clone();
    let fields = || {
        vec![
            Field::new("id", DataType::Int64, false),
            Field::new("ts", ts_type.clone(), true),
        ]
    };
    let mut same = Vec::new();
    for id in 2..400 {
        let probe = tmp_dir("hidden-probe");
        table(
            &probe,
            schema(fields()),
            vec![ids(&[id]), ts(&[0])],
            &["bucket(4, id)"],
        );
        if entries(&probe)[0].partition[0] == bucket_of_1 {
            same.push(id);
        }
        let _ = std::fs::remove_dir_all(&probe);
        if same.len() == 2 {
            break;
        }
    }
    let one_day = parquet(
        &input.join("one-day.parquet"),
        fields(),
        vec![ids(&same), ts(&[20_000 * DAY + 1, 20_000 * DAY + DAY - 1])],
    );
    let s = add(&dir, std::slice::from_ref(&one_day)).unwrap();
    assert_eq!(s.partitions, 1);
    assert_eq!(
        entry_of(&dir, &one_day).partition,
        vec![PartVal::Int(20_000), bucket_of_1]
    );

    let two_days = parquet(
        &input.join("two-days.parquet"),
        fields(),
        vec![ids(&same), ts(&[20_000 * DAY, 20_001 * DAY])],
    );
    let ms = parquet(
        &input.join("ms.parquet"),
        vec![
            Field::new("id", DataType::Int64, false),
            Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, None), true),
        ],
        vec![
            ids(&[1]),
            Arc::new(TimestampMillisecondArray::from(vec![20_000 * 86_400_000])),
        ],
    );
    let e = add(&dir, &[two_days, ms]).unwrap_err().to_string();
    assert!(e.contains("partition field `ts_day`"), "{e}");
    assert!(e.contains("column `ts` is stored as INT64"), "{e}");
}

#[test]
fn files_outside_the_table_outlive_its_expiry_and_files_inside_become_its_own() {
    let dir = tmp_dir("owned");
    let input = tmp_dir("owned-in");
    usual(&dir, &[]);
    let outside = usual_file(&input.join("a.parquet"), &[2], &[Some("us")], &[Some(2)]);
    let inside = usual_file(
        &dir.join("import/b.parquet"),
        &[3],
        &[Some("us")],
        &[Some(3)],
    );
    let s = add(&dir, &[outside.clone(), inside.clone()]).unwrap();
    assert_eq!(s.files_outside_table, 1);
    let recorded = entry_of(&dir, &inside).file_path;
    assert!(recorded.ends_with("/import/b.parquet"), "{recorded}");

    // Compacted into one file, and the snapshots that read them expired.
    compact_table(&dir, &CompactOptions::default()).unwrap();
    assert_eq!(entries(&dir).len(), 1);
    let expired = expire_table(
        &dir,
        &ExpireOptions {
            older_than_ms: i64::MAX,
            retain_last: 1,
            dry_run: false,
        },
    )
    .unwrap();
    assert!(expired.data_files_deleted >= 2, "{expired:?}");
    assert!(
        outside.exists(),
        "a file outside the table is never deleted"
    );
    assert!(!inside.exists(), "a file inside the table is the table's");
    assert_eq!(rows(&dir).len(), 3);
}

#[test]
fn a_merge_after_add_files_finds_the_added_files_keys() {
    let dir = tmp_dir("merge");
    let input = tmp_dir("merge-in");
    usual(&dir, &[]);
    let file = usual_file(
        &input.join("a.parquet"),
        &[2, 3],
        &[Some("us"), Some("us")],
        &[Some(2), Some(3)],
    );
    add(&dir, &[file]).unwrap();
    let batch = RecordBatch::try_new(
        table_schema(),
        vec![ids(&[3]), strs(&[Some("mx")]), longs(&[Some(33)])],
    )
    .unwrap();
    let mut sink = IcebergSink::create_merge(
        &dir,
        table_schema(),
        Compression::Snappy,
        &[],
        &["id".to_string()],
    )
    .unwrap();
    sink.write_batch(&batch).unwrap();
    let merged = sink.finish().unwrap();
    assert_eq!(merged.merge.unwrap().prior_rows_replaced, 1);
    assert_eq!(
        rows(&dir),
        vec![
            row(1, Some("eu"), Some(10)),
            row(2, Some("us"), Some(2)),
            row(3, Some("mx"), Some(33)),
        ]
    );
}

#[test]
fn add_files_adds_to_a_table_that_exists() {
    let dir = tmp_dir("absent");
    let input = tmp_dir("absent-in");
    let file = usual_file(&input.join("a.parquet"), &[1], &[None], &[None]);
    let e = add(&dir, &[file]).unwrap_err().to_string();
    assert!(e.contains("no Iceberg table at"), "{e}");
    // Nor a file under its own metadata.
    usual(&dir, &[]);
    let own = usual_file(&dir.join("metadata/x.parquet"), &[2], &[None], &[None]);
    let e = add(&dir, &[own]).unwrap_err().to_string();
    assert!(e.contains("is under the table's `metadata`"), "{e}");
}

#[test]
fn a_null_count_is_the_sum_of_every_row_groups() {
    // Each row group's count, its 0 among them, summed: the file's. (A row group whose writer
    // gave no count leaves the file's unknown, as a file with no statistics shows.)
    let dir = tmp_dir("row-groups");
    let input = tmp_dir("row-groups-in");
    usual(&dir, &[]);
    let two_groups = |name: &str, region: &[Option<&str>]| {
        parquet_with(
            &input.join(name),
            vec![
                Field::new("id", DataType::Int64, false),
                Field::new("region", DataType::Utf8, true),
            ],
            vec![ids(&[2, 3, 4, 5]), strs(region)],
            Some(
                WriterProperties::builder()
                    .set_max_row_group_row_count(Some(2))
                    .build(),
            ),
        )
    };
    let both = two_groups("both.parquet", &[None, Some("eu"), None, Some("us")]);
    let first = two_groups("first.parquet", &[None, Some("eu"), Some("us"), Some("mx")]);
    add(&dir, &[both.clone(), first.clone()]).unwrap();
    let e = entry_of(&dir, &both);
    assert_eq!(by_id(&e.null_counts, 2), Some(2), "{e:?}");
    let e = entry_of(&dir, &first);
    assert_eq!(by_id(&e.null_counts, 2), Some(1), "{e:?}");
    assert_eq!(by_id(&e.value_counts, 2), Some(4));
    assert_eq!(
        (by_id(&e.lower_bounds, 2), by_id(&e.upper_bounds, 2)),
        (Some(b"eu".to_vec()), Some(b"us".to_vec()))
    );
}
