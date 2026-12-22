//! `quality:` through the binary: a run checks each row it writes against the spec's rules,
//! quarantines what a rule says to, reports per rule in `--summary-json` and beside the
//! output, records the counts in the snapshot it commits, and fails on a rule whose policy is
//! `error`, committing nothing.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::{json, Value};

fn workdir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("ss-quality-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    fs::create_dir_all(&d).unwrap();
    d
}

const ORDERS: &str = r#"{"id": 1, "amount": 10.5, "status": "new", "email": "a@x.io", "at": "2000-01-01T00:00:00Z"}
{"id": 2, "amount": -3, "status": "paid", "email": "b@x.io", "at": "2000-01-01T00:00:00Z"}
{"id": 3, "amount": 20, "status": "lost", "email": "c@x.io", "at": "2000-01-01T00:00:00Z"}
{"id": 4, "amount": 5, "status": "new", "email": null, "at": "2000-01-01T00:00:00Z"}
{"id": 1, "amount": 7, "status": "new", "email": "again@x.io", "at": "2000-01-01T00:00:00Z"}
{"id": 6, "amount": 99999, "status": "paid", "email": "bad", "at": "2000-01-01T00:00:00Z"}
"#;

fn spec(d: &Path, format: &str, rules: &str) -> PathBuf {
    let out = match format {
        "iceberg" => d.join("orders"),
        _ => d.join("orders.parquet"),
    };
    let path = d.join(format!("{format}.yaml"));
    fs::write(
        &path,
        format!(
            "dataset: orders\ncolumns:\n  - {{ name: id, type: int64 }}\n  - {{ name: amount, \
             type: float64 }}\n  - {{ name: status, type: string }}\n  - {{ name: email, type: \
             string }}\n  - {{ name: at, type: timestamp }}\nquality:\n{rules}output: {{ format: \
             {format}, path: {} }}\n",
            out.display()
        ),
    )
    .unwrap();
    path
}

const RULES: &str = "  - { rule: not_null, column: email }
  - { rule: range, column: amount, min: 0, max: 10000, policy: quarantine }
  - { rule: accepted_values, column: status, values: [new, paid, shipped] }
  - { rule: matches, column: email, pattern: '^[^@]+@[^@]+$' }
  - { rule: unique, columns: [id] }
  - { rule: max_lateness, column: at, lateness: 30d, name: fresh }
";

fn shape(spec: &Path, input: &Path) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args([
            "shape",
            "--spec",
            spec.to_str().unwrap(),
            "--input",
            input.to_str().unwrap(),
            "--summary-json",
        ])
        .output()
        .unwrap()
}

fn text(o: &std::process::Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

#[test]
fn a_run_checks_its_rows_quarantines_what_it_is_told_to_and_reports_each_rule() {
    let d = workdir("rules");
    let input = d.join("orders.jsonl");
    fs::write(&input, ORDERS).unwrap();
    let o = shape(&spec(&d, "iceberg", RULES), &input);
    assert!(o.status.success(), "{}", text(&o));
    let doc: Value = serde_json::from_slice(&o.stdout).unwrap();

    // The two rows out of range are not written; the rest are, broken rules and all.
    assert_eq!(
        (
            &doc["rows"]["in"],
            &doc["rows"]["out"],
            &doc["rows"]["rejected"]
        ),
        (&json!(6), &json!(4), &json!(2)),
        "{doc}"
    );
    let q = &doc["quality"];
    assert_eq!(
        (
            &q["rows_checked"],
            &q["rows_failed"],
            &q["rows_quarantined"],
            &q["clean"]
        ),
        (&json!(6), &json!(6), &json!(2), &json!(false)),
        "{q}"
    );
    let failed: Vec<(String, u64)> = q["rules"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            (
                r["name"].as_str().unwrap().to_string(),
                r["failed"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        failed,
        [
            ("not_null(email)".to_string(), 1),
            ("range(amount)".to_string(), 2),
            ("accepted_values(status)".to_string(), 1),
            ("matches(email)".to_string(), 1),
            ("unique(id)".to_string(), 1),
            // Every event is of 1 Jan 2000, far older than 30 days before the run, whatever the
            // clock: each row breaks it, the two quarantined included, since every rule reads
            // every row.
            ("fresh".to_string(), 6),
        ]
    );
    let range = &q["rules"][1];
    assert_eq!(range["first_failure"], json!({"record": 2, "value": -3.0}));
    assert_eq!(range["examples"], json!([-3.0, 99999.0]));
    assert_eq!(q["rules"][4]["first_failure"]["record"], 5, "id 1 again");

    // The quarantined rows are in the rejects sidecar, with the rule each broke.
    let rejects = fs::read_to_string(d.join("orders.rejects.jsonl")).unwrap();
    assert_eq!(rejects.lines().count(), 2);
    assert!(
        rejects.contains("quality: rule `range(amount)`"),
        "{rejects}"
    );

    // The same report beside the output.
    let file: Value =
        serde_json::from_str(&fs::read_to_string(d.join("orders.quality.json")).unwrap()).unwrap();
    assert_eq!(file["quality"]["rules"], q["rules"]);

    // And the counts in the snapshot the run committed.
    let meta = fs::read_dir(d.join("orders").join("metadata"))
        .unwrap()
        .filter_map(|e| e.ok().map(|e| e.path()))
        .find(|p| p.to_string_lossy().ends_with(".metadata.json"))
        .unwrap();
    let m: Value = serde_json::from_str(&fs::read_to_string(meta).unwrap()).unwrap();
    let summary = &m["snapshots"][0]["summary"];
    assert_eq!(summary["shapeshift.quality.failed-rows"], "6", "{summary}");
    assert_eq!(summary["shapeshift.quality.quarantined-rows"], "2");
    let by_rule: Value = serde_json::from_str(
        summary["shapeshift.quality.failed-by-rule"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(by_rule["range(amount)"], 2);
}

#[test]
fn a_rule_whose_policy_is_error_fails_the_run_and_commits_nothing() {
    let d = workdir("error");
    let input = d.join("orders.jsonl");
    fs::write(&input, ORDERS).unwrap();
    let rules =
        "  - { rule: accepted_values, column: status, values: [new, paid], policy: error }\n";
    let o = shape(&spec(&d, "iceberg", rules), &input);
    assert!(!o.status.success());
    let doc: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(doc["error"]["kind"], "quality", "{doc}");
    let message = doc["error"]["message"].as_str().unwrap();
    assert!(
        message.contains("record 3") && message.contains("accepted_values(status)"),
        "{message}"
    );
    // Said once: the error's kind already says quality.
    assert_eq!(message.matches("quality").count(), 1, "{message}");
    assert!(
        !d.join("orders").join("metadata").exists(),
        "a failed run commits nothing"
    );
}

#[test]
fn a_parquet_output_is_checked_and_reported_too() {
    let d = workdir("parquet");
    let input = d.join("orders.jsonl");
    fs::write(&input, ORDERS).unwrap();
    let rules = "  - { rule: range, column: amount, min: 0 }\n";
    let o = shape(&spec(&d, "parquet", rules), &input);
    assert!(o.status.success(), "{}", text(&o));
    let doc: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(doc["quality"]["rows_failed"], 1);
    assert!(d.join("orders.parquet.quality.json").exists());

    // A rule on a column the output has not: refused before anything is read.
    let bad = spec(&d, "parquet", "  - { rule: not_null, column: nope }\n");
    let o = shape(&bad, &input);
    assert!(!o.status.success());
    assert!(text(&o).contains("no output column `nope`"), "{}", text(&o));
}
