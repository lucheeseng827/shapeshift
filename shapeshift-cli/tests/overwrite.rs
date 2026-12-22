//! `output.overwrite: partitions` through the binary: a run replaces the partitions it writes
//! rows to and keeps every other partition, delete files included, as it was; the snapshot is
//! an Iceberg `overwrite`, and earlier snapshots still read what they read. An unpartitioned
//! table is one partition. A merge spec cannot overwrite.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::Value;

/// A test's own directory, removed when the test ends, a failed assertion included.
struct Workdir(PathBuf);

impl std::ops::Deref for Workdir {
    type Target = Path;
    fn deref(&self) -> &Path {
        &self.0
    }
}

impl Drop for Workdir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn workdir(name: &str) -> Workdir {
    let d = std::env::temp_dir().join(format!("ss-overwrite-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    fs::create_dir_all(&d).unwrap();
    Workdir(d)
}

fn spec(d: &Path, name: &str, output_extra: &str) -> PathBuf {
    let path = d.join(format!("{name}.yaml"));
    fs::write(
        &path,
        format!(
            "dataset: events\nschema: strict\ncolumns:\n  - {{ name: id, type: int64 }}\n  - {{ \
             name: day, type: string }}\n  - {{ name: v, type: string }}\noutput: {{ format: \
             iceberg, path: {}{output_extra} }}\n",
            d.join("events").display()
        ),
    )
    .unwrap();
    path
}

fn run(spec: &Path, rows: &str, extra: &[&str]) -> (bool, Value, String) {
    let input = spec.with_extension("jsonl");
    fs::write(&input, rows).unwrap();
    let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args(["shape", "--spec", spec.to_str().unwrap(), "--input"])
        .arg(&input)
        .arg("--summary-json")
        .args(extra)
        .output()
        .unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
    let doc = serde_json::from_slice(&o.stdout).unwrap_or(Value::Null);
    (o.status.success(), doc, text)
}

/// The table's live rows: id → (day, v).
fn table(dir: &Path) -> BTreeMap<i64, (String, String)> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    let mut out = BTreeMap::new();
    for f in shapeshift_iceberg::current_scan_files(dir).unwrap() {
        let file = fs::File::open(&f.path).unwrap();
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .build()
            .unwrap();
        let mut pos = 0u64;
        for batch in reader {
            let b = batch.unwrap();
            let col = |n: &str| b.column(b.schema().index_of(n).unwrap()).clone();
            let (ids, day, v) = (col("id"), col("day"), col("v"));
            for i in 0..b.num_rows() {
                let here = pos;
                pos += 1;
                if f.deleted_positions.binary_search(&here).is_ok() {
                    continue;
                }
                let id = ids.as_primitive::<Int64Type>().value(i);
                let row = (
                    day.as_string::<i32>().value(i).to_string(),
                    v.as_string::<i32>().value(i).to_string(),
                );
                assert!(out.insert(id, row).is_none(), "id {id} is live twice");
            }
        }
    }
    out
}

fn rows(t: &BTreeMap<i64, (String, String)>) -> Vec<(i64, &str, &str)> {
    t.iter()
        .map(|(id, (d, v))| (*id, d.as_str(), v.as_str()))
        .collect()
}

fn current_snapshot(dir: &Path) -> Value {
    let hint = fs::read_to_string(dir.join("metadata/version-hint.text")).unwrap();
    let meta: Value = serde_json::from_slice(
        &fs::read(dir.join(format!("metadata/v{}.metadata.json", hint.trim()))).unwrap(),
    )
    .unwrap();
    let id = meta["current-snapshot-id"].as_i64().unwrap();
    meta["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["snapshot-id"].as_i64() == Some(id))
        .unwrap()
        .clone()
}

#[test]
fn an_overwrite_replaces_the_partitions_it_writes_and_keeps_the_others() {
    let d = workdir("partitions");
    let table_dir = d.join("events");
    let over = spec(&d, "over", ", partition_by: [day], overwrite: partitions");
    let merge = spec(&d, "merge", ", partition_by: [day], merge_on: [id]");

    // Onto no table: a create, with nothing to replace.
    let (ok, doc, text) = run(
        &over,
        "{\"id\": 1, \"day\": \"d1\", \"v\": \"a\"}\n{\"id\": 2, \"day\": \"d1\", \"v\": \"b\"}\n\
         {\"id\": 3, \"day\": \"d2\", \"v\": \"c\"}\n{\"id\": 4, \"day\": \"d2\", \"v\": \"d\"}\n\
         {\"id\": 5, \"day\": \"d3\", \"v\": \"e\"}\n",
        &[],
    );
    assert!(ok, "{text}");
    assert!(doc["overwrite"].is_null(), "{doc}");

    // A merge leaves a delete file in d1 and one in d2.
    let (ok, _, text) = run(
        &merge,
        "{\"id\": 2, \"day\": \"d1\", \"v\": \"b2\"}\n{\"id\": 4, \"day\": \"d2\", \"v\": \"d2\"}\n",
        &[],
    );
    assert!(ok, "{text}");
    let before = table(&table_dir);
    assert_eq!(before.len(), 5);

    // Overwrite d2 with two new rows: d2 is exactly them, d1 and d3 are as they were, and
    // d1's delete file still hides id 2's first row.
    let (ok, doc, text) = run(
        &over,
        "{\"id\": 10, \"day\": \"d2\", \"v\": \"x\"}\n{\"id\": 11, \"day\": \"d2\", \"v\": \"y\"}\n",
        &[],
    );
    assert!(ok, "{text}");
    let o = &doc["overwrite"];
    assert_eq!(o["partitions"], 1, "{doc}");
    // d2's first file and the merge's file for id 4, and the merge's delete file in d2.
    assert_eq!(o["data_files_removed"], 2, "{doc}");
    assert_eq!(o["records_removed"], 3, "{doc}");
    assert_eq!(o["delete_files_removed"], 1, "{doc}");
    assert_eq!(
        rows(&table(&table_dir)),
        [
            (1, "d1", "a"),
            (2, "d1", "b2"),
            (5, "d3", "e"),
            (10, "d2", "x"),
            (11, "d2", "y"),
        ]
    );
    let snap = current_snapshot(&table_dir);
    let summary = &snap["summary"];
    assert_eq!(summary["operation"], "overwrite", "{snap}");
    assert_eq!(summary["deleted-data-files"], "2");
    assert_eq!(summary["removed-delete-files"], "1");
    assert_eq!(summary["total-delete-files"], "1", "d1's is kept");
    assert_eq!(summary["total-records"], "6", "{summary}");

    // `plan` says what the next run would do.
    let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args(["plan", "--spec", over.to_str().unwrap(), "--summary-json"])
        .output()
        .unwrap();
    let plan: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(
        (plan["verdict"].as_str(), plan["write"].as_str()),
        (Some("unchanged"), Some("overwrite-partitions")),
        "{plan}"
    );

    // A run of no rows writes no partition, and replaces nothing.
    let (ok, doc, text) = run(&over, "", &[]);
    assert!(ok, "{text}");
    assert_eq!(doc["overwrite"]["partitions"], 0, "{doc}");
    assert_eq!(table(&table_dir).len(), 5);

    // A spec cannot both merge and overwrite.
    let both = spec(
        &d,
        "both",
        ", partition_by: [day], merge_on: [id], overwrite: partitions",
    );
    let (ok, _, text) = run(&both, "{\"id\": 1, \"day\": \"d1\", \"v\": \"a\"}\n", &[]);
    assert!(!ok);
    assert!(text.contains("use one or the other"), "{text}");
}

#[test]
fn an_unpartitioned_overwrite_replaces_the_table_and_keeps_its_history() {
    let d = workdir("whole");
    let table_dir = d.join("events");
    let over = spec(&d, "over", ", overwrite: partitions");
    let (ok, _, text) = run(
        &over,
        "{\"id\": 1, \"day\": \"d1\", \"v\": \"a\"}\n{\"id\": 2, \"day\": \"d2\", \"v\": \"b\"}\n",
        &[],
    );
    assert!(ok, "{text}");
    let (ok, doc, text) = run(&over, "{\"id\": 3, \"day\": \"d3\", \"v\": \"c\"}\n", &[]);
    assert!(ok, "{text}");
    assert_eq!(doc["overwrite"]["partitions"], 1, "{doc}");
    assert_eq!(rows(&table(&table_dir)), [(3, "d3", "c")]);
    // The same table, one snapshot on: the first is still there to read.
    let snap = current_snapshot(&table_dir);
    assert!(snap["parent-snapshot-id"].is_i64(), "{snap}");
    assert_eq!(snap["summary"]["operation"], "overwrite");
    // A run with no rows writes no partition: the table keeps its rows.
    let (ok, doc, text) = run(&over, "", &[]);
    assert!(ok, "{text}");
    assert_eq!(doc["overwrite"]["partitions"], 0, "{doc}");
    assert_eq!(rows(&table(&table_dir)), [(3, "d3", "c")]);
}
