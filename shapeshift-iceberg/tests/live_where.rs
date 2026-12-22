//! Reading a table's live rows from only the data files a reader keeps
//! ([`for_each_live_batch_where`]): files are pruned by their manifest entries (partition
//! values, column bounds) without being opened, and a kept file is read whole. And what a write
//! may record about itself in its snapshot summary, a copy's keys among them.

use arrow_array::{Array, Int64Array};
use serde_json::json;
use shapeshift_core::{ColumnSpec, ColumnType, Compression, Shaper, Sink};
use shapeshift_iceberg::{
    for_each_live_batch_where, load_check_local, Anchors, IcebergSink, LocalTableFiles, PartVal,
};

fn cols() -> Vec<ColumnSpec> {
    ["partition", "offset"]
        .iter()
        .map(|n| ColumnSpec {
            name: n.to_string(),
            from: None,
            ty: ColumnType::Int64,
            transform: None,
            required: true,
            default: None,
        })
        .collect()
}

fn dir(name: &str) -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!("ss-live-where-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d
}

/// One commit of `rows` (partition, offset) to the table at `dir`, partitioned by `partition`.
fn commit(dir: &std::path::Path, rows: &[(i64, i64)], summary: &[(String, String)]) {
    let mut sh = Shaper::new(cols(), true).unwrap();
    for (p, o) in rows {
        sh.push(&json!({ "partition": p, "offset": o })).unwrap();
    }
    let batch = sh.flush().unwrap().unwrap();
    let mut sink = IcebergSink::create(
        dir,
        sh.schema(),
        Compression::Snappy,
        true,
        &["partition".to_string()],
    )
    .unwrap();
    sink.set_summary(summary).unwrap();
    sink.write_batch(&batch).unwrap();
    sink.finish().unwrap();
}

/// The (partition, offset) pairs read from the files `keep` takes, sorted.
fn read(
    dir: &std::path::Path,
    keep: impl Fn(&shapeshift_iceberg::ManifestEntry) -> bool,
) -> Vec<(i64, i64)> {
    let (root, table) = load_check_local(dir).unwrap();
    let files = LocalTableFiles::new(&root, Anchors::of(&table.metadata));
    let mut out = Vec::new();
    for_each_live_batch_where(&files, &table.metadata, &table.manifests, keep, |b| {
        let col = |n: &str| {
            b.column_by_name(n)
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .clone()
        };
        let (p, o) = (col("partition"), col("offset"));
        for i in 0..b.num_rows() {
            out.push((p.value(i), o.value(i)));
        }
        Ok(())
    })
    .unwrap();
    out.sort_unstable();
    out
}

#[test]
fn only_the_files_kept_are_read_by_partition_or_by_bound() {
    let d = dir("prune");
    commit(&d, &[(0, 0), (0, 1), (1, 0), (1, 1)], &[]);
    commit(&d, &[(0, 2), (0, 3), (1, 2)], &[]);
    // Every file: every row.
    assert_eq!(read(&d, |_| true).len(), 7);
    // One partition's files, by the partition value each manifest entry carries.
    assert_eq!(
        read(&d, |e| e.partition.first() == Some(&PartVal::Long(1))),
        [(1, 0), (1, 1), (1, 2)]
    );
    // The files whose `offset` reaches past 1, by the upper bound each entry carries (field 2,
    // little-endian): a kept file is read whole, so its rows at or below 1 come too.
    let past_one = |e: &shapeshift_iceberg::ManifestEntry| {
        e.upper_bounds
            .iter()
            .find(|(id, _)| *id == 2)
            .and_then(|(_, b)| <[u8; 8]>::try_from(b.as_slice()).ok())
            .is_some_and(|b| i64::from_le_bytes(b) > 1)
    };
    assert_eq!(
        read(&d, past_one),
        [(0, 2), (0, 3), (1, 2)],
        "only the second commit's files reach past offset 1"
    );
    // None kept: nothing read, and no file opened.
    assert!(read(&d, |_| false).is_empty());
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn a_write_records_its_copy_keys_and_refuses_a_key_of_the_tables_own() {
    let d = dir("summary");
    let holes = r#"[{"partition":0,"from":3,"to":9}]"#;
    commit(
        &d,
        &[(0, 9)],
        &[("shapeshift.copy.holes".to_string(), holes.to_string())],
    );
    let (_, table) = load_check_local(&d).unwrap();
    let snaps = table.metadata["snapshots"].as_array().unwrap();
    assert_eq!(
        snaps.last().unwrap()["summary"]["shapeshift.copy.holes"],
        holes
    );
    // A key of the table's own is not a write's to set.
    let sh = Shaper::new(cols(), true).unwrap();
    let mut sink = IcebergSink::create(
        &d,
        sh.schema(),
        Compression::Snappy,
        true,
        &["partition".into()],
    )
    .unwrap();
    let err = sink
        .set_summary(&[("added-records".to_string(), "9".to_string())])
        .unwrap_err()
        .to_string();
    assert!(err.contains("not a property a write records"), "{err}");
    let _ = std::fs::remove_dir_all(&d);
}
