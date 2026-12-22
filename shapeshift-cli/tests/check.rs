//! `shapeshift check` through the binary: a table's rows against a spec's rules, all of them or
//! only what came after a snapshot, with the volume and freshness, the summary JSON and the
//! metrics file; exit 1 on a breach, 0 when only `warn` rules broke. Tables other engines
//! wrote are checked in `examples/check/verify_foreign.py` (PyIceberg, in CI).

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use serde_json::{json, Value};

fn workdir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("ss-check-cli-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    fs::create_dir_all(&d).unwrap();
    d
}

fn bin() -> Command {
    Command::new(env!("CARGO_BIN_EXE_shapeshift"))
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

/// Append `rows` (JSON lines) to the table `orders` under `d` with `shape`.
fn append(d: &Path, rows: &str) {
    let input = d.join("in.jsonl");
    fs::write(&input, rows).unwrap();
    let spec = d.join("shape.yaml");
    fs::write(
        &spec,
        format!(
            "dataset: orders\ncolumns:\n  - {{ name: id, type: int64 }}\n  - {{ name: amount, \
             type: float64 }}\n  - {{ name: status, type: string }}\n  - {{ name: at, type: \
             timestamp }}\noutput: {{ format: iceberg, path: {} }}\n",
            d.join("orders").display()
        ),
    )
    .unwrap();
    let o = bin()
        .args(["shape", "--spec"])
        .arg(&spec)
        .arg("--input")
        .arg(&input)
        .arg("--append")
        .output()
        .unwrap();
    assert!(o.status.success(), "{}", text(&o));
}

fn check(d: &Path, rules: &str, extra: &[&str]) -> Output {
    let spec = d.join("rules.yaml");
    fs::write(&spec, rules).unwrap();
    bin()
        .arg("check")
        .arg(d.join("orders"))
        .arg("--spec")
        .arg(&spec)
        .args(extra)
        .output()
        .unwrap()
}

const FIRST: &str = r#"{"id": 1, "amount": 10, "status": "new", "at": "2026-01-01T00:00:00Z"}
{"id": 2, "amount": -3, "status": "lost", "at": "2026-01-01T01:00:00Z"}
"#;
const SECOND: &str = r#"{"id": 3, "amount": 5, "status": "paid", "at": "2026-01-02T00:00:00Z"}
{"id": 3, "amount": 6, "status": "paid", "at": "2026-01-02T02:00:00Z"}
"#;

const WARN: &str = "quality:
  - { rule: accepted_values, column: status, values: [new, paid] }
  - { rule: unique, columns: [id] }
  - { rule: max_lateness, column: at, lateness: 36500d }
";

#[test]
fn a_check_reads_the_table_reports_each_rule_and_since_a_snapshot_only_what_followed() {
    let d = workdir("since");
    append(&d, FIRST);
    let o = check(&d, WARN, &["--summary-json"]);
    assert!(o.status.success(), "warn rules are no breach: {}", text(&o));
    let first: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(first["command"], "check");
    assert_eq!(
        (&first["ok"], &first["breach"]),
        (&json!(true), &json!(false))
    );
    assert_eq!(first["rows"]["read"], 2);
    assert_eq!(first["quality"]["rules"][0]["failed"], 1, "lost");
    assert_eq!(first["quality"]["rules"][0]["first_failure"]["position"], 1);
    assert_eq!(first["volume"]["rows_added"], 2);
    // The event time defaults to the `max_lateness` rule's column.
    assert_eq!(first["freshness"]["column"], "at");
    assert_eq!(first["freshness"]["newest"], "2026-01-01T01:00:00Z");
    let since = first["snapshot_id"].as_str().unwrap().to_string();

    append(&d, SECOND);
    let o = check(&d, WARN, &["--summary-json", "--since", &since]);
    assert!(o.status.success(), "{}", text(&o));
    let next: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(next["rows"]["read"], 2, "only the second snapshot's rows");
    assert_eq!(next["since"], since.as_str());
    assert_eq!(next["volume"]["snapshots"], 1);
    assert_eq!(next["quality"]["rules"][0]["failed"], 0);
    assert_eq!(next["quality"]["rules"][1]["failed"], 1, "id 3 twice");
    assert_eq!(next["freshness"]["newest"], "2026-01-02T02:00:00Z");
    assert_ne!(next["snapshot_id"], first["snapshot_id"]);
    // The table is echoed as it was given, which is what a scheduler keyed its position on.
    assert_eq!(next["table"], d.join("orders").to_str().unwrap());

    // From the latest snapshot: nothing read, the current one reported as the position.
    let o = check(&d, WARN, &["--summary-json", "--since", "latest"]);
    assert!(o.status.success(), "{}", text(&o));
    let latest: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(latest["rows"]["read"], 0);
    assert_eq!(latest["snapshot_id"], next["snapshot_id"]);
    assert_eq!(latest["since"], next["snapshot_id"]);

    // A snapshot the table never had: exit 2, and the JSON names the lost position.
    let o = check(&d, WARN, &["--summary-json", "--since", "42"]);
    assert_eq!(o.status.code(), Some(2), "{}", text(&o));
    let lost: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(lost["error"]["kind"], "since_lost", "{lost}");
    // And one that is neither an id nor `latest` is refused by the argument parser.
    let o = check(&d, WARN, &["--since", "newest"]);
    assert_eq!(o.status.code(), Some(2));
    assert!(
        text(&o).contains("neither a snapshot id nor `latest`"),
        "{}",
        text(&o)
    );

    // The text report says the same, and what to pass next time.
    let o = check(&d, WARN, &["--since", &since]);
    let out = text(&o);
    assert!(o.status.success(), "{out}");
    assert!(
        out.contains("2 row(s) in 1 data file(s) from 1 snapshot(s)"),
        "{out}"
    );
    assert!(
        out.contains("unique(id): 1 of 2 failed (warn); first in "),
        "{out}"
    );
    assert!(
        out.contains("freshness: the newest `at` read is 2026-01-02T02:00:00Z"),
        "{out}"
    );
    assert!(
        out.contains(&format!(
            "next: --since {}",
            next["snapshot_id"].as_str().unwrap()
        )),
        "{out}"
    );
}

#[test]
fn a_breach_exits_1_with_its_report_and_writes_the_metrics_file() {
    let d = workdir("breach");
    append(&d, FIRST);
    let rules = "quality:\n  - { rule: range, column: amount, min: 0, policy: quarantine }\n";
    let metrics = d.join("check.prom");
    let o = check(
        &d,
        rules,
        &[
            "--summary-json",
            "--metrics-file",
            metrics.to_str().unwrap(),
        ],
    );
    assert_eq!(o.status.code(), Some(1), "{}", text(&o));
    let doc: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!((&doc["ok"], &doc["breach"]), (&json!(false), &json!(true)));
    assert_eq!(doc["quality"]["rows_breaching"], 1);
    let first = doc["quality"]["first_breach"].as_str().unwrap();
    assert!(
        first.contains("position 1: rule `range(amount)`: amount is -3.0"),
        "{first}"
    );
    let prom = fs::read_to_string(&metrics).unwrap();
    // Every series names the table, so two checks of two tables write two sets.
    let at = format!("table=\"{}\",command=\"check\"", d.join("orders").display());
    for line in [
        format!("shapeshift_run_last_exit_status{{{at}}} 1"),
        format!("shapeshift_check_last_rows_read{{{at}}} 2"),
        format!("shapeshift_check_last_rows_breaching{{{at}}} 1"),
        format!("shapeshift_check_last_rule_failures{{{at},rule=\"range(amount)\"}} 1"),
    ] {
        assert!(prom.contains(&line), "{line} in:\n{prom}");
    }
    assert!(
        prom.contains("shapeshift_check_last_commit_timestamp_seconds"),
        "{prom}"
    );

    // In text, the report and then why it failed.
    let o = check(&d, rules, &[]);
    assert_eq!(o.status.code(), Some(1));
    let out = text(&o);
    assert!(
        out.contains("range(amount): 1 of 2 failed (quarantine)"),
        "{out}"
    );
    assert!(out.contains("check failed: 1 row(s) break a rule"), "{out}");
}

#[test]
fn a_dataset_spec_serves_as_the_rules_and_what_cannot_be_checked_is_refused() {
    let d = workdir("refused");
    append(&d, FIRST);
    // A whole dataset spec: its `quality:`, and `output.merge_on` for a bare `unique`.
    let spec = "dataset: orders\ncolumns:\n  - { name: id, type: int64 }\nquality:\n  - { rule: \
                unique }\noutput: { format: iceberg, path: x, merge_on: [id] }\n";
    let o = check(&d, spec, &["--summary-json"]);
    assert!(o.status.success(), "{}", text(&o));
    let doc: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(doc["quality"]["rules"][0]["name"], "unique(id)");

    let o = check(&d, "dataset: orders\n", &[]);
    assert_eq!(
        o.status.code(),
        Some(2),
        "could not run: 2, not a breach's 1"
    );
    assert!(text(&o).contains("has no `quality:` rules"), "{}", text(&o));
    let o = check(
        &d,
        "quality:\n  - { rule: not_null, column: email }\n",
        &["--summary-json"],
    );
    assert_eq!(o.status.code(), Some(2));
    let doc: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(doc["error"]["kind"], "schema", "{doc}");
    assert!(doc["error"]["message"]
        .as_str()
        .unwrap()
        .contains("no column `email` in the table"));
    let o = check(&d, WARN, &["--since", "42"]);
    assert!(!o.status.success());
    assert!(
        text(&o).contains("snapshot 42 is not in the table's metadata"),
        "{}",
        text(&o)
    );

    // No rules: the volume and freshness alone.
    let o = check(
        &d,
        "quality: []\n",
        &["--summary-json", "--event-time", "at"],
    );
    assert!(o.status.success(), "{}", text(&o));
    let doc: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(doc["rows"]["read"], 2);
    assert_eq!(doc["freshness"]["newest"], "2026-01-01T01:00:00Z");
}

#[test]
fn a_table_with_equality_deletes_reads_its_live_rows_and_says_what_they_deleted() {
    // Upserted by key as Flink's upsert mode commits, by Iceberg's own Java writers
    // (`shapeshift-iceberg/tests/fixtures/equality/`): 10 rows written, 5 live.
    let table = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../shapeshift-iceberg/tests/fixtures/equality/upsert");
    let d = workdir("equality");
    let spec = d.join("rules.yaml");
    fs::write(&spec, "quality:\n  - { rule: unique, columns: [id] }\n").unwrap();
    let run = |extra: &[&str]| {
        bin()
            .arg("check")
            .arg(&table)
            .arg("--spec")
            .arg(&spec)
            .args(extra)
            .output()
            .unwrap()
    };
    let o = run(&["--summary-json"]);
    assert!(o.status.success(), "{}", text(&o));
    let doc: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(doc["rows"], json!({"read": 5, "equality_deleted": 4}));
    assert_eq!(doc["files"]["equality_deletes"], 2);
    assert_eq!(doc["quality"]["rules"][0]["failed"], 0, "{doc}");
    let o = run(&[]);
    assert!(o.status.success(), "{}", text(&o));
    assert!(
        text(&o).contains("2 equality-delete file(s) read: 4 row(s) they delete were skipped"),
        "{}",
        text(&o)
    );
}

#[test]
fn a_compaction_applies_the_equality_deletes_and_a_check_then_reads_none() {
    // A copy of the upserted table (its `.crc` files left out): compacted, then checked.
    fn copy(from: &Path, to: &Path) {
        fs::create_dir_all(to).unwrap();
        for e in fs::read_dir(from).unwrap() {
            let e = e.unwrap();
            let name = e.file_name();
            if e.file_type().unwrap().is_dir() {
                copy(&e.path(), &to.join(&name));
            } else if !name.to_string_lossy().ends_with(".crc") {
                fs::copy(e.path(), to.join(&name)).unwrap();
            }
        }
    }
    // The copy is the table's every file: removed when the test ends, passed or failed.
    struct RemoveOnDrop(PathBuf);
    impl Drop for RemoveOnDrop {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    let d = workdir("equality-compact");
    let _cleanup = RemoveOnDrop(d.clone());
    let table = d.join("upsert");
    copy(
        &Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../shapeshift-iceberg/tests/fixtures/equality/upsert"),
        &table,
    );
    let o = bin()
        .arg("compact")
        .arg(&table)
        .arg("--summary-json")
        .output()
        .unwrap();
    assert!(o.status.success(), "{}", text(&o));
    let doc: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(doc["committed"], true, "{doc}");
    assert_eq!(doc["delete_files_removed"], 4, "{doc}");
    assert_eq!(doc["equality_delete_files_removed"], 3, "{doc}");
    assert_eq!(doc["equality_deletes_applied"], 4, "{doc}");
    assert_eq!(doc["position_deletes_applied"], 1, "{doc}");
    assert_eq!(doc["rows_rewritten"], 5, "{doc}");

    let spec = d.join("rules.yaml");
    fs::write(&spec, "quality:\n  - { rule: unique, columns: [id] }\n").unwrap();
    let o = bin()
        .arg("check")
        .arg(&table)
        .arg("--spec")
        .arg(&spec)
        .arg("--summary-json")
        .output()
        .unwrap();
    assert!(o.status.success(), "{}", text(&o));
    let doc: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(doc["rows"], json!({"read": 5, "equality_deleted": 0}));
    assert_eq!(doc["files"]["equality_deletes"], 0);

    // The text report of a compaction with nothing left to do.
    let o = bin().arg("compact").arg(&table).output().unwrap();
    assert!(o.status.success(), "{}", text(&o));
    assert!(text(&o).contains("nothing to compact"), "{}", text(&o));
}
