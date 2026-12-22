//! `explode:` through the binary: one row per element of an array, the record's other fields
//! repeated on each, `where` and the rules judging each element's row, a rejected element kept
//! in the rejects sidecar with its record and its place, and `keep_empty`.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::{json, Value};

fn workdir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("ss-explode-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    fs::create_dir_all(&d).unwrap();
    d
}

const ORDERS: &str = r#"{"id": 1, "customer": {"name": "Ada"}, "lines": [{"sku": "a", "qty": 2}, {"sku": "b", "qty": 1}]}
{"id": 2, "customer": {"name": "Grace"}, "lines": []}
{"id": 3, "customer": {"name": "Alan"}, "lines": [{"sku": "c", "qty": 5}, {"qty": 4}, {"sku": "d", "qty": 0}]}
{"id": 4, "customer": {"name": "Edsger"}}
"#;

fn spec(d: &Path, explode: &str, extra: &str) -> PathBuf {
    let path = d.join("orders.yaml");
    fs::write(
        &path,
        format!(
            "dataset: orders\nschema: strict\nexplode: {explode}\n{extra}columns:\n  - {{ name: order_id, \
             from: id, type: int64 }}\n  - {{ name: customer, from: customer.name, type: string \
             }}\n  - {{ name: sku, from: lines.sku, type: string }}\n  - {{ name: \
             qty, from: lines.qty, type: int64 }}\noutput: {{ format: parquet, path: {} }}\n",
            d.join("orders.parquet").display()
        ),
    )
    .unwrap();
    path
}

fn shape(spec: &Path, input: &Path) -> Value {
    let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args(["shape", "--spec", spec.to_str().unwrap(), "--input"])
        .arg(input)
        .arg("--summary-json")
        .output()
        .unwrap();
    assert!(
        o.status.success(),
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
    serde_json::from_slice(&o.stdout).unwrap()
}

fn rows(d: &Path) -> Vec<Value> {
    let f = fs::File::open(d.join("orders.parquet")).unwrap();
    shapeshift_parquet::head_file(f, 100).unwrap()
}

#[test]
fn each_element_is_a_row_with_its_records_fields() {
    let d = workdir("rows");
    let input = d.join("orders.jsonl");
    fs::write(&input, ORDERS).unwrap();
    let rules =
        "where: lines.qty > 0\nquality:\n  - { rule: not_null, column: sku, policy: quarantine }\n";
    let doc = shape(&spec(&d, "lines", rules), &input);
    // Order 1's two lines; order 3's `c` (its line with no sku is rejected, its `d` filtered
    // by `qty > 0`); orders 2 and 4 have none.
    assert_eq!(doc["rows"]["in"], 4);
    assert_eq!(doc["rows"]["out"], 3, "{doc}");
    assert_eq!(doc["rows"]["rejected"], 1);
    assert_eq!(
        doc["explode"],
        json!({"path": "lines", "records": 4, "rows": 3, "empty": 2})
    );
    let got: Vec<(i64, String, String, i64)> = rows(&d)
        .iter()
        .map(|r| {
            (
                r["order_id"].as_i64().unwrap(),
                r["customer"].as_str().unwrap().to_string(),
                r["sku"].as_str().unwrap().to_string(),
                r["qty"].as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        got,
        [
            (1, "Ada".into(), "a".into(), 2),
            (1, "Ada".into(), "b".into(), 1),
            (3, "Alan".into(), "c".into(), 5),
        ]
    );
    // The rejected element: its record whole, once, and its place in the array.
    let rejects = fs::read_to_string(d.join("orders.parquet.rejects.jsonl")).unwrap();
    assert_eq!(rejects.lines().count(), 1, "{rejects}");
    let r: Value = serde_json::from_str(rejects.lines().next().unwrap()).unwrap();
    assert_eq!(r["elements"][0]["element"], 1, "{r}");
    assert_eq!(r["raw"]["id"], 3);
    assert!(
        r["error"].as_str().unwrap().contains("not_null(sku)"),
        "{r}"
    );
}

#[test]
fn keep_empty_makes_one_row_of_a_record_with_no_element() {
    let d = workdir("keep");
    let input = d.join("orders.jsonl");
    fs::write(
        &input,
        "{\"id\": 2, \"customer\": {\"name\": \"Grace\"}, \"lines\": []}\n",
    )
    .unwrap();
    let s = spec(&d, "{ path: lines, keep_empty: true }", "");
    let doc = shape(&s, &input);
    assert_eq!(
        (&doc["rows"]["out"], &doc["explode"]["empty"]),
        (&json!(1), &json!(1))
    );
    let r = &rows(&d)[0];
    assert_eq!(
        (r["order_id"].as_i64(), r["sku"].is_null()),
        (Some(2), true)
    );
}
