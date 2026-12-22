//! `source.log` through the binary: a log of sealed segments (as a console's connector seals
//! them) landed as a change feed by bounded runs, each record once and the table ending as the
//! changes say; a run at the log's head commits nothing; `retain` prunes only what the table has
//! passed; a missing segment fails the run, and an append-only table lands each record once.
#![cfg(feature = "log")]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::{json, Value};
use shapeshift_source_log::{segment_name, Log};

fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("ss-cli-log-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn text(o: &std::process::Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

fn shape(spec: &Path, extra: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args(["shape", "--spec", spec.to_str().unwrap(), "--summary-json"])
        .args(extra)
        .output()
        .unwrap()
}

fn ok(o: &std::process::Output) -> Value {
    assert!(o.status.success(), "{}", text(o));
    serde_json::from_slice(&o.stdout).unwrap()
}

/// Seal `records` into the log as its next segment, as a connector seals its spool.
fn seal(log: &Log, records: &[Value]) {
    let spool = log.dir().join("spool.jsonl");
    let text: String = records.iter().map(|r| format!("{r}\n")).collect();
    std::fs::write(&spool, text).unwrap();
    log.seal(&spool).unwrap().unwrap();
}

/// A change to `orders`, as a trigger's table of changes or an outbox would post it.
fn change(seq: i64, op: &str, id: i64, status: &str) -> Value {
    json!({ "seq": seq, "op": op, "row": { "id": id, "status": status } })
}

/// The table's live rows: id → (status, change_seq).
fn table_rows(dir: &Path) -> BTreeMap<i64, (String, i64)> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    let mut out = BTreeMap::new();
    for f in shapeshift_iceberg::current_scan_files(dir).unwrap() {
        let file = std::fs::File::open(&f.path).unwrap();
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .build()
            .unwrap();
        let mut pos = 0u64;
        for batch in reader {
            let b = batch.unwrap();
            let col = |n: &str| b.column(b.schema().index_of(n).unwrap()).clone();
            let (ids, status, seq) = (col("id"), col("status"), col("change_seq"));
            for i in 0..b.num_rows() {
                let here = pos;
                pos += 1;
                if f.deleted_positions.binary_search(&here).is_ok() {
                    continue;
                }
                let id = ids.as_primitive::<Int64Type>().value(i);
                let row = (
                    status.as_string::<i32>().value(i).to_string(),
                    seq.as_primitive::<Int64Type>().value(i),
                );
                assert!(out.insert(id, row).is_none(), "id {id} is live twice");
            }
        }
    }
    out
}

fn change_spec(at: &Path, log: &Path, table: &Path, retain: Option<&str>) -> PathBuf {
    let spec = at.join("orders.yaml");
    let retain = retain.map(|r| format!(", retain: {r}")).unwrap_or_default();
    std::fs::write(
        &spec,
        format!(
            "dataset: orders\nsource:\n  log: {{ path: {}{retain} }}\nchanges: {{ op: op, \
             insert: [c], update: [u], delete: [d], row: row, order_by: [change_seq] }}\n\
             schema: strict\ncolumns:\n  - {{ name: id, type: int64, required: true }}\n  - {{ \
             name: status, type: string }}\n  - {{ name: change_seq, type: int64, from: $.seq \
             }}\noutput: {{ format: iceberg, path: {}, merge_on: [id] }}\n",
            log.display(),
            table.display()
        ),
    )
    .unwrap();
    spec
}

#[test]
fn a_log_lands_as_a_change_feed_by_bounded_runs_and_prunes_only_what_the_table_passed() {
    let d = dir("feed");
    let log = Log::create(d.join("log")).unwrap();
    let table = d.join("orders");
    let spec = change_spec(&d, log.dir(), &table, Some("0s"));

    // Three segments: inserts, then updates and a delete, one key changed twice in one.
    let mut seq = 0;
    let mut next = |op: &str, id: i64, status: &str| {
        seq += 1;
        change(seq, op, id, status)
    };
    let first: Vec<Value> = (1..=5).map(|id| next("c", id, "new")).collect();
    seal(&log, &first);
    seal(
        &log,
        &[
            next("u", 2, "packed"),
            next("d", 3, "new"),
            next("u", 2, "shipped"),
        ],
    );
    seal(&log, &[next("c", 6, "new"), next("u", 1, "packed")]);

    // Bounded runs of 3 records, until one reads nothing new.
    let mut news = Vec::new();
    for _ in 0..10 {
        let doc = ok(&shape(&spec, &["--max-records", "3"]));
        let n = doc["source"]["new"].as_u64().unwrap();
        news.push(n);
        if n == 0 {
            break;
        }
    }
    assert_eq!(news, vec![3, 3, 3, 1, 0], "every record once");
    let want: BTreeMap<i64, (String, i64)> = [
        (1, ("packed".to_string(), 10)),
        (2, ("shipped".to_string(), 8)),
        (4, ("new".to_string(), 4)),
        (5, ("new".to_string(), 5)),
        (6, ("new".to_string(), 9)),
    ]
    .into_iter()
    .collect();
    assert_eq!(table_rows(&table), want);

    // The position is the next record's number; the table has passed every segment, and the
    // newest is kept (it carries the head), so the log numbers on from 10.
    let left: Vec<u64> = log.segments().unwrap().iter().map(|s| s.first).collect();
    assert_eq!(left, vec![8], "pruned all but the newest");
    let pos = shapeshift_iceberg::source_position_local(table.to_str().unwrap(), "log")
        .unwrap()
        .unwrap();
    assert_eq!(pos["at"], json!(10), "{pos}");
    assert!(pos["of"].as_str().unwrap().starts_with("log "), "{pos}");

    // At the head: nothing new, and nothing committed.
    let snapshots = |t: &Path| {
        std::fs::read_dir(t.join("metadata"))
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .ends_with(".metadata.json")
            })
            .count()
    };
    let before = snapshots(&table);
    let doc = ok(&shape(&spec, &[]));
    assert_eq!(doc["source"]["new"], json!(0), "{doc}");
    assert_eq!(
        snapshots(&table),
        before,
        "a run at the head commits nothing"
    );

    // More changes land on from the position.
    seal(&log, &[change(11, "d", 6, "new")]);
    let doc = ok(&shape(&spec, &[]));
    assert_eq!(doc["source"]["new"], json!(1), "{doc}");
    assert_eq!(doc["source"]["pruned"]["segments"], json!(1), "{doc}");
    assert!(!table_rows(&table).contains_key(&6));
    std::fs::remove_dir_all(&d).ok();
}

#[test]
fn a_new_table_on_an_empty_log_is_that_logs_from_its_first_run() {
    let d = dir("empty");
    let log = Log::create(d.join("log")).unwrap();
    let table = d.join("orders");
    let spec = change_spec(&d, log.dir(), &table, None);
    let doc = ok(&shape(&spec, &[]));
    assert_eq!(doc["source"]["new"], json!(0), "{doc}");
    let pos = shapeshift_iceberg::source_position_local(table.to_str().unwrap(), "log")
        .unwrap()
        .unwrap();
    assert_eq!(pos["at"], json!(0), "{pos}");
    // Another (empty) log, at another path: refused from the start.
    let other = Log::create(d.join("other")).unwrap();
    let o = shape(&change_spec(&d, other.dir(), &table, None), &[]);
    assert!(!o.status.success());
    assert!(
        text(&o).contains("resuming there would skip or repeat rows"),
        "{}",
        text(&o)
    );
    std::fs::remove_dir_all(&d).ok();
}

#[test]
fn a_missing_segment_fails_the_run_and_writes_nothing() {
    let d = dir("gap");
    let log = Log::create(d.join("log")).unwrap();
    let table = d.join("orders");
    let spec = change_spec(&d, log.dir(), &table, None);
    seal(&log, &[change(1, "c", 1, "new"), change(2, "c", 2, "new")]);
    ok(&shape(&spec, &[]));
    seal(&log, &[change(3, "u", 1, "packed")]);
    seal(&log, &[change(4, "u", 2, "packed")]);
    // The table has read records 0 and 1; record 2 (the first change to id 1) is lost.
    std::fs::remove_file(log.dir().join(segment_name(2, 3))).unwrap();
    let o = shape(&spec, &[]);
    assert!(!o.status.success());
    assert!(
        text(&o).contains("records 2 to 2 are missing"),
        "{}",
        text(&o)
    );
    // A lost position, as a topic's retention gives: running again fails the same way.
    let doc: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(doc["error"]["kind"], "position_lost", "{doc}");
    assert_eq!(table_rows(&table)[&1].0, "new", "nothing written");
    std::fs::remove_dir_all(&d).ok();
}

#[test]
fn an_append_only_table_lands_each_record_once_and_another_log_is_refused() {
    let d = dir("append");
    let log = Log::create(d.join("log")).unwrap();
    let table = d.join("events");
    let spec = d.join("events.yaml");
    let write_spec = |log: &Path| {
        std::fs::write(
            &spec,
            format!(
                "dataset: events\nsource:\n  log: {{ path: {} }}\noutput: {{ format: iceberg, \
                 path: {} }}\n",
                log.display(),
                table.display()
            ),
        )
        .unwrap();
    };
    write_spec(log.dir());
    seal(&log, &[json!({"n": 1}), json!({"n": 2})]);
    // A log is read from this disk: the flags of a source over the network are refused.
    let o = shape(&spec, &["--source-hosts", "example.com"]);
    assert!(!o.status.success());
    assert!(text(&o).contains("this machine's disk"), "{}", text(&o));
    ok(&shape(&spec, &[]));
    seal(&log, &[json!({"n": 3})]);
    ok(&shape(&spec, &[]));
    let doc = ok(&shape(&spec, &[]));
    assert_eq!(doc["source"]["new"], json!(0));
    let rows: i64 = shapeshift_iceberg::current_scan_files(&table)
        .unwrap()
        .iter()
        .map(|f| f.record_count - f.deleted_positions.len() as i64)
        .sum();
    assert_eq!(rows, 3, "each record once");

    // Caught up, with `retain` now set: a run that reads nothing still prunes what the table has
    // passed (the newest segment kept), and says so.
    std::fs::write(
        &spec,
        format!(
            "dataset: events\nsource:\n  log: {{ path: {}, retain: 0s }}\noutput: {{ format: \
             iceberg, path: {} }}\n",
            log.dir().display(),
            table.display()
        ),
    )
    .unwrap();
    let doc = ok(&shape(&spec, &[]));
    assert_eq!(doc["source"]["new"], json!(0), "{doc}");
    assert_eq!(doc["source"]["pruned"]["segments"], json!(1), "{doc}");
    assert_eq!(log.segments().unwrap().len(), 1);

    // A log made again at another path is another log: the table's position is not in it.
    let other = Log::create(d.join("other")).unwrap();
    seal(&other, &[json!({"n": 1})]);
    write_spec(other.dir());
    let o = shape(&spec, &[]);
    assert!(!o.status.success());
    assert!(
        text(&o).contains("resuming there would skip or repeat rows"),
        "{}",
        text(&o)
    );
    std::fs::remove_dir_all(&d).ok();
}

/// A log in an object store (`source.log.path` a `file://` URL): sealed there once each,
/// landed as a change feed from the table's position, and pruned there behind it.
#[cfg(feature = "object_store")]
#[test]
fn a_log_in_an_object_store_lands_as_a_change_feed_and_is_pruned_there() {
    use shapeshift_objstore::log::StoreLog;
    use shapeshift_source_log::LogStore;
    let d = dir("store");
    let store_dir = d.join("store");
    std::fs::create_dir_all(&store_dir).unwrap();
    let url = format!("file://{}/orders", store_dir.display());
    let log = StoreLog::create(&url).unwrap();
    let local = d.join("local");
    std::fs::create_dir_all(&local).unwrap();
    let seal_into = |records: &[Value]| {
        let spool = local.join("spool.jsonl");
        let text: String = records.iter().map(|r| format!("{r}\n")).collect();
        std::fs::write(&spool, text).unwrap();
        log.seal(&spool, &local.join("sealing.json"))
            .unwrap()
            .unwrap();
    };
    seal_into(&[change(1, "c", 1, "new"), change(2, "c", 2, "new")]);
    seal_into(&[change(3, "u", 1, "packed"), change(4, "d", 2, "new")]);
    let table = d.join("orders");
    let spec = d.join("orders.yaml");
    std::fs::write(
        &spec,
        format!(
            "dataset: orders\nsource:\n  log: {{ path: '{url}', retain: 0s }}\nchanges: {{ op: \
             op, insert: [c], update: [u], delete: [d], row: row, order_by: [change_seq] }}\n\
             schema: strict\ncolumns:\n  - {{ name: id, type: int64, required: true }}\n  - {{ \
             name: status, type: string }}\n  - {{ name: change_seq, type: int64, from: $.seq \
             }}\noutput: {{ format: iceberg, path: {}, merge_on: [id] }}\n",
            table.display()
        ),
    )
    .unwrap();
    let doc = ok(&shape(&spec, &[]));
    assert_eq!(doc["source"]["new"], json!(4));
    assert_eq!(
        table_rows(&table),
        BTreeMap::from([(1, ("packed".to_string(), 3))])
    );
    // Pruned in the store behind the position, the newest segment kept.
    assert_eq!(doc["source"]["pruned"]["segments"], json!(1), "{doc}");
    let left: Vec<u64> = log.segments().unwrap().iter().map(|s| s.first).collect();
    assert_eq!(left, vec![2]);
    // At the log's end: nothing new.
    assert_eq!(ok(&shape(&spec, &[]))["source"]["new"], json!(0));
    std::fs::remove_dir_all(&d).ok();
}
