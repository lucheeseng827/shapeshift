//! `shapeshift plan` through the binary: what a changed spec would do to a live table, read from
//! its metadata alone. A new table is a create, the same spec is unchanged, an added optional
//! column is evolving (exit 0), and what a run would refuse (a type changed, a column dropped,
//! the partitioning or the change order changed) is breaking, with what to do instead (exit 1).

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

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
    let d = std::env::temp_dir().join(format!("ss-plan-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    fs::create_dir_all(&d).unwrap();
    Workdir(d)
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

/// A strict spec of `columns` (`name: type` pairs) writing `orders` under `d`.
fn spec(d: &Path, name: &str, columns: &[(&str, &str)], extra: &str) -> PathBuf {
    let cols: String = columns
        .iter()
        .map(|(n, t)| format!("  - {{ name: {n}, type: {t} }}\n"))
        .collect();
    let path = d.join(format!("{name}.yaml"));
    fs::write(
        &path,
        format!(
            "dataset: orders\nschema: strict\ncolumns:\n{cols}{extra}output: {{ format: iceberg, path: {} }}\n",
            d.join("orders").display()
        ),
    )
    .unwrap();
    path
}

fn plan(spec: &Path, extra: &[&str]) -> (Option<i32>, Value) {
    let o = bin()
        .args(["plan", "--spec", spec.to_str().unwrap(), "--summary-json"])
        .args(extra)
        .output()
        .unwrap();
    let doc = serde_json::from_slice(&o.stdout).unwrap_or_else(|_| panic!("{}", text(&o)));
    (o.status.code(), doc)
}

fn shape(spec: &Path, input: &Path) {
    let o = bin()
        .args(["shape", "--spec", spec.to_str().unwrap(), "--input"])
        .arg(input)
        .arg("--append")
        .output()
        .unwrap();
    assert!(o.status.success(), "{}", text(&o));
}

const COLS: &[(&str, &str)] = &[("id", "int64"), ("status", "string"), ("at", "timestamp")];

#[test]
fn a_plan_says_what_a_changed_spec_would_do_to_the_table() {
    let d = workdir("plan");
    let base = spec(&d, "base", COLS, "");

    // No table yet: a create.
    let (code, doc) = plan(&base, &["--append"]);
    assert_eq!(
        (code, doc["verdict"].as_str()),
        (Some(0), Some("create")),
        "{doc}"
    );

    let input = d.join("in.jsonl");
    fs::write(
        &input,
        "{\"id\": 1, \"status\": \"new\", \"at\": \"2026-01-01T00:00:00Z\"}\n",
    )
    .unwrap();
    shape(&base, &input);

    // The same spec: unchanged.
    let (code, doc) = plan(&base, &["--append"]);
    assert_eq!(
        (code, doc["verdict"].as_str()),
        (Some(0), Some("unchanged")),
        "{doc}"
    );
    assert_eq!(doc["write"], "append");

    // `schema: infer`, one column declared: the table's others come from the input, as the
    // table has them, so they are not dropped; the plan names them, and the run takes the spec.
    let inferred = d.join("inferred.yaml");
    fs::write(
        &inferred,
        format!(
            "dataset: orders\nschema: infer\ncolumns:\n  - {{ name: id, type: int64 }}\noutput: {{ format: iceberg, path: {} }}\n",
            d.join("orders").display()
        ),
    )
    .unwrap();
    let (code, doc) = plan(&inferred, &["--append"]);
    assert_eq!(
        (code, doc["verdict"].as_str()),
        (Some(0), Some("unchanged")),
        "{doc}"
    );
    let notes = doc["findings"].to_string();
    assert!(notes.contains("status") && notes.contains("at"), "{doc}");
    // Replacing the table instead keeps none of its columns: the plan's schema is the spec's
    // own, and nothing says a run whose input lacks `status` would be refused.
    let (code, doc) = plan(&inferred, &[]);
    assert_eq!(
        (code, doc["verdict"].as_str(), doc["write"].as_str()),
        (Some(0), Some("replace"), Some("replace")),
        "{doc}"
    );
    let columns: Vec<&str> = doc["schema"]["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    assert_eq!(columns, ["id"], "{doc}");
    assert!(!doc["findings"].to_string().contains("status"), "{doc}");
    shape(&inferred, &input);

    // A new optional column: evolving, and it is named.
    let wider = spec(&d, "wider", &[COLS, &[("email", "string")]].concat(), "");
    let (code, doc) = plan(&wider, &["--append"]);
    assert_eq!(
        (code, doc["verdict"].as_str()),
        (Some(0), Some("evolving")),
        "{doc}"
    );
    assert_eq!(doc["schema"]["added"][0]["name"], "email");
    // ...which a run then takes, so the plan was right.
    shape(&wider, &input);

    // A column's type changed: breaking, with what to do instead.
    let retyped = spec(
        &d,
        "retyped",
        &[
            ("id", "string"),
            ("status", "string"),
            ("at", "timestamp"),
            ("email", "string"),
        ],
        "",
    );
    let (code, doc) = plan(&retyped, &["--append"]);
    assert_eq!(
        (code, doc["verdict"].as_str()),
        (Some(1), Some("breaking")),
        "{doc}"
    );
    let f = &doc["findings"][0];
    assert!(
        f["what"]
            .as_str()
            .unwrap()
            .contains("changed type from `long` to `string`"),
        "{f}"
    );
    assert!(f["options"].as_str().unwrap().contains("new table"), "{f}");
    // ...which a run refuses, as the plan said.
    let o = bin()
        .args(["shape", "--spec", retyped.to_str().unwrap(), "--input"])
        .arg(&input)
        .arg("--append")
        .output()
        .unwrap();
    assert!(!o.status.success());

    // A column dropped, and the partitioning changed: both breaking, both said.
    let narrower = spec(&d, "narrower", COLS, "");
    let (code, doc) = plan(&narrower, &["--append"]);
    assert_eq!(code, Some(1), "{doc}");
    assert!(
        doc["findings"][0]["what"]
            .as_str()
            .unwrap()
            .contains("`email` is missing"),
        "{doc}"
    );
    let partitioned = d.join("partitioned.yaml");
    fs::write(
        &partitioned,
        fs::read_to_string(&wider)
            .unwrap()
            .replace("output: {", "output: { partition_by: [status],"),
    )
    .unwrap();
    let (code, doc) = plan(&partitioned, &["--append"]);
    assert_eq!(code, Some(1), "{doc}");
    let what: Vec<&str> = doc["findings"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|f| f["what"].as_str())
        .collect();
    assert!(
        what.iter()
            .any(|w| w.contains("partitioned by 0 column(s) but this write has 1")),
        "{what:?}"
    );

    // Without --append (and no merge key): the run replaces the table.
    let (code, doc) = plan(&base, &[]);
    assert_eq!(
        (code, doc["verdict"].as_str()),
        (Some(0), Some("replace")),
        "{doc}"
    );

    // `--table` plans against another location: here, none yet.
    let (code, doc) = plan(
        &base,
        &["--append", "--table", d.join("elsewhere").to_str().unwrap()],
    );
    assert_eq!(
        (code, doc["verdict"].as_str()),
        (Some(0), Some("create")),
        "{doc}"
    );

    // The text report says the same.
    let o = bin()
        .args(["plan", "--spec", retyped.to_str().unwrap(), "--append"])
        .output()
        .unwrap();
    assert_eq!(o.status.code(), Some(1));
    let out = text(&o);
    assert!(out.contains(": breaking"), "{out}");
    assert!(out.contains("instead: write to a new table"), "{out}");
}

#[test]
fn a_new_table_is_judged_on_its_own_columns() {
    let d = workdir("plan-new");
    let write = |name: &str, output: &str| {
        let path = d.join(format!("{name}.yaml"));
        fs::write(
            &path,
            format!(
                "dataset: t\nschema: strict\ncolumns:\n  - {{ name: amt, type: float64 }}\noutput: {{ format: iceberg, path: {}, {output} }}\n",
                d.join(name).display()
            ),
        )
        .unwrap();
        path
    };
    // A transform its column's type takes no part in, and a key no merge can key on: the first
    // run would be refused, so the plan says so.
    for (name, output, why) in [
        ("bucketed", "partition_by: ['bucket(8, amt)']", "bucket"),
        ("keyed", "merge_on: [amt]", "amt"),
    ] {
        let (code, doc) = plan(&write(name, output), &[]);
        assert_eq!(
            (code, doc["verdict"].as_str()),
            (Some(1), Some("breaking")),
            "{doc}"
        );
        assert!(doc["findings"].to_string().contains(why), "{doc}");
    }
    let (code, doc) = plan(&write("plain", "partition_by: [amt]"), &[]);
    assert_eq!(
        (code, doc["verdict"].as_str()),
        (Some(0), Some("create")),
        "{doc}"
    );
}

#[test]
fn a_change_feeds_order_is_the_tables() {
    let d = workdir("order");
    let changes = "changes: { op: op, insert: [c], delete: [d], order_by: [v] }\n";
    let feed = spec(&d, "feed", &[("id", "int64"), ("v", "int64")], changes);
    let feed_text = fs::read_to_string(&feed)
        .unwrap()
        .replace("output: {", "output: { merge_on: [id],");
    fs::write(&feed, &feed_text).unwrap();
    let input = d.join("in.jsonl");
    fs::write(&input, "{\"id\": 1, \"v\": 1, \"op\": \"c\"}\n").unwrap();
    let o = bin()
        .args(["shape", "--spec", feed.to_str().unwrap(), "--input"])
        .arg(&input)
        .output()
        .unwrap();
    assert!(o.status.success(), "{}", text(&o));
    let (code, doc) = plan(&feed, &[]);
    assert_eq!(
        (code, doc["write"].as_str()),
        (Some(0), Some("merge")),
        "{doc}"
    );
    // The same feed with no order: refused by the table's recorded one.
    let unordered = d.join("unordered.yaml");
    fs::write(&unordered, feed_text.replace(", order_by: [v]", "")).unwrap();
    let (code, doc) = plan(&unordered, &[]);
    assert_eq!(code, Some(1), "{doc}");
    let f = doc["findings"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["what"].as_str().unwrap().contains("ordered by `v`"))
        .unwrap_or_else(|| panic!("{doc}"));
    assert_eq!(f["options"], "`changes.order_by: [v]`");
}

#[test]
fn a_changelog_is_judged_against_the_table_it_adds_to() {
    // `apply: changelog` adds each run's changes to the table, as the run does: the plan
    // judges it as an append, so a column retyped is breaking, not a replace.
    let d = workdir("changelog");
    let input = d.join("in.jsonl");
    fs::write(
        &input,
        "{\"id\":1,\"status\":\"new\",\"at\":\"2026-11-01T00:00:00Z\"}\n",
    )
    .unwrap();
    shape(&spec(&d, "base", COLS, ""), &input);
    let log = d.join("log.yaml");
    fs::write(
        &log,
        format!(
            "dataset: orders\nschema: strict\nchanges: {{ op: op, insert: [c], delete: [d] }}\ncolumns:\n  - {{ name: id, type: int64 }}\n  - {{ name: status, type: int64 }}\n  - {{ name: at, type: timestamp }}\noutput: {{ format: iceberg, path: {}, apply: changelog }}\n",
            d.join("orders").display()
        ),
    )
    .unwrap();
    let (code, doc) = plan(&log, &[]);
    assert_eq!(
        (code, doc["verdict"].as_str(), doc["write"].as_str()),
        (Some(1), Some("breaking"), Some("changelog")),
        "{doc}"
    );
}
