//! Seam C: a pulled source's position (`shapeshift.source.<kind>`) is committed with the
//! rows, carried forward by every later snapshot, and read back.

use serde_json::json;
use shapeshift_core::{ColumnSpec, ColumnType, Compression, Shaper, Sink};
use shapeshift_iceberg::{expire_table, source_position_local, ExpireOptions, IcebergSink};

fn tmp_dir(name: &str) -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!("ss-srcpos-{}-{}", std::process::id(), name));
    let _ = std::fs::remove_dir_all(&d);
    d
}

/// Append one row, recording `position` for an `http` source when given.
fn write(dir: &std::path::Path, id: i64, position: Option<serde_json::Value>, append: bool) {
    write_kind(dir, id, "http", position, append)
}

fn write_kind(
    dir: &std::path::Path,
    id: i64,
    kind: &str,
    position: Option<serde_json::Value>,
    append: bool,
) {
    let cols = vec![ColumnSpec {
        name: "id".into(),
        from: None,
        ty: ColumnType::Int64,
        transform: None,
        required: false,
        default: None,
    }];
    let mut sh = Shaper::new(cols, false).unwrap();
    sh.push(&json!({ "id": id })).unwrap();
    let mut sink = IcebergSink::create(dir, sh.schema(), Compression::Snappy, append, &[]).unwrap();
    if let Some(p) = position {
        sink.set_source_position(kind, &p).unwrap();
    }
    sink.write_batch(&sh.flush().unwrap().unwrap()).unwrap();
    sink.finish().unwrap();
}

#[test]
fn a_position_is_committed_carried_forward_and_survives_expiry() {
    let dir = tmp_dir("carry");
    assert_eq!(
        source_position_local(&dir, "http").unwrap(),
        None,
        "no table"
    );
    write(&dir, 1, Some(json!({"at": 5})), false);
    assert_eq!(
        source_position_local(&dir, "http").unwrap(),
        Some(json!({"at": 5}))
    );
    // Another write that pulls nothing keeps saying where the source is.
    write(&dir, 2, None, true);
    assert_eq!(
        source_position_local(&dir, "http").unwrap(),
        Some(json!({"at": 5}))
    );
    // A table holds one source: another kind is refused, not started from no position.
    let e = source_position_local(&dir, "mysql")
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("`http` source") && e.contains("`mysql` source"),
        "{e}"
    );
    write(&dir, 3, Some(json!({"inside": 9, "after": "k"})), true);
    write(&dir, 4, None, true);
    expire_table(
        &dir,
        &ExpireOptions {
            older_than_ms: i64::MAX,
            retain_last: 1,
            dry_run: false,
        },
    )
    .unwrap();
    assert_eq!(
        source_position_local(&dir, "http").unwrap(),
        Some(json!({"inside": 9, "after": "k"}))
    );
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn a_table_written_from_mysql_refuses_a_postgres_run() {
    let dir = tmp_dir("switch");
    write_kind(
        &dir,
        1,
        "mysql",
        Some(json!({"at": 5, "of": "mysql://h/db"})),
        false,
    );
    assert!(source_position_local(&dir, "mysql").unwrap().is_some());
    let e = source_position_local(&dir, "postgres")
        .unwrap_err()
        .to_string();
    assert!(e.contains("table of its own"), "{e}");
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn a_bad_kind_is_refused_and_a_file_sink_cannot_record_one() {
    let dir = tmp_dir("kind");
    let cols = vec![ColumnSpec {
        name: "id".into(),
        from: None,
        ty: ColumnType::Int64,
        transform: None,
        required: false,
        default: None,
    }];
    let sh = Shaper::new(cols, false).unwrap();
    let mut sink = IcebergSink::create(&dir, sh.schema(), Compression::Snappy, false, &[]).unwrap();
    for bad in ["", "HTTP", "a.b", "x y"] {
        assert!(
            sink.set_source_position(bad, &json!({"at": 1})).is_err(),
            "{bad:?}"
        );
    }
    // A sink that is not a table (a Parquet file) refuses, by the trait's default.
    struct File;
    impl Sink for File {
        fn write_batch(&mut self, _: &shapeshift_core::RecordBatch) -> shapeshift_core::Result<()> {
            Ok(())
        }
        fn finish(&mut self) -> shapeshift_core::Result<shapeshift_core::SinkSummary> {
            unreachable!()
        }
    }
    let e = File
        .set_source_position("http", &json!({"at": 1}))
        .unwrap_err()
        .to_string();
    assert!(e.contains("iceberg"), "{e}");
    std::fs::remove_dir_all(&dir).ok();
}

/// The newest snapshot's summary of the table at `dir`.
fn last_summary(dir: &std::path::Path) -> serde_json::Value {
    let meta = std::fs::read_dir(dir.join("metadata"))
        .unwrap()
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.to_string_lossy().ends_with(".metadata.json"))
        .max()
        .unwrap();
    let m: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(meta).unwrap()).unwrap();
    let id = m["current-snapshot-id"].clone();
    m["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["snapshot-id"] == id)
        .unwrap()["summary"]
        .clone()
}

#[test]
fn a_write_records_its_quality_in_its_own_snapshot_and_no_later_one() {
    let dir = tmp_dir("quality");
    let cols = vec![ColumnSpec {
        name: "id".into(),
        from: None,
        ty: ColumnType::Int64,
        transform: None,
        required: false,
        default: None,
    }];
    let mut sh = Shaper::new(cols, false).unwrap();
    sh.push(&json!({ "id": 1 })).unwrap();
    let mut sink = IcebergSink::create(&dir, sh.schema(), Compression::Snappy, false, &[]).unwrap();
    // Only `shapeshift.quality.*`: the rest of the summary is the table's own.
    let e = sink
        .set_summary(&[("total-records".to_string(), "0".to_string())])
        .unwrap_err()
        .to_string();
    assert!(e.contains("`total-records`"), "{e}");
    sink.set_summary(&[
        (
            "shapeshift.quality.failed-rows".to_string(),
            "2".to_string(),
        ),
        (
            "shapeshift.quality.failed-by-rule".to_string(),
            r#"{"range(id)":2}"#.to_string(),
        ),
    ])
    .unwrap();
    sink.write_batch(&sh.flush().unwrap().unwrap()).unwrap();
    sink.finish().unwrap();
    let s = last_summary(&dir);
    assert_eq!(s["shapeshift.quality.failed-rows"], "2", "{s}");
    assert_eq!(s["shapeshift.quality.failed-by-rule"], r#"{"range(id)":2}"#);

    // The next write says what it held, or nothing: one write's quality is not another's.
    write(&dir, 2, None, true);
    assert!(last_summary(&dir)
        .get("shapeshift.quality.failed-rows")
        .is_none());
}
