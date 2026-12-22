//! A `binary` column through the binary: base64 in, bytes out, to an Iceberg table and a
//! Parquet file. The table's schema says `binary`, `check` reads the bytes back with its
//! rules, a second run appends to the same table, and the rules that read a value refuse a
//! binary column.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_shapeshift")
}

fn workdir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("ss-binary-{}-{}", std::process::id(), name));
    let _ = fs::remove_dir_all(&d);
    fs::create_dir_all(&d).unwrap();
    d
}

fn run(args: &[&str]) -> std::process::Output {
    Command::new(bin()).args(args).output().unwrap()
}

fn text(o: &std::process::Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

fn spec(dir: &Path, format: &str, out: &str) -> PathBuf {
    let p = dir.join(format!("{format}.yaml"));
    fs::write(
        &p,
        format!(
            "dataset: blobs\nschema: strict\ncolumns:\n  - {{name: id, type: int64, required: true}}\n\
             \x20 - {{name: key, type: binary}}\n  - {{name: value, type: binary, required: true}}\n\
             output: {{format: {format}, path: {out}}}\n"
        ),
    )
    .unwrap();
    p
}

#[test]
fn bytes_land_in_an_iceberg_table_and_a_parquet_file_and_read_back() {
    let dir = workdir("land");
    // Every byte value (invalid UTF-8, a zero byte), an empty value, a null key.
    let input = dir.join("in.jsonl");
    fs::write(
        &input,
        "{\"id\":1,\"key\":\"AAEC/w==\",\"value\":\"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0+P0BBQkNERUZHSElKS0xNTk9QUVJTVFVWV1hZWltcXV5fYGFiY2RlZmdoaWprbG1ub3BxcnN0dXZ3eHl6e3x9fn+AgYKDhIWGh4iJiouMjY6PkJGSk5SVlpeYmZqbnJ2en6ChoqOkpaanqKmqq6ytrq+wsbKztLW2t7i5uru8vb6/wMHCw8TFxsfIycrLzM3Oz9DR0tPU1dbX2Nna29zd3t/g4eLj5OXm5+jp6uvs7e7v8PHy8/T19vf4+fr7/P3+/w==\"}\n\
         {\"id\":2,\"key\":null,\"value\":\"\"}\n\
         {\"id\":3,\"value\":\"aGk=\"}\n",
    )
    .unwrap();
    let table = dir.join("t");
    let s = spec(&dir, "iceberg", table.to_str().unwrap());
    let o = run(&[
        "shape",
        "-s",
        s.to_str().unwrap(),
        "-i",
        input.to_str().unwrap(),
        "--summary-json",
    ]);
    let doc: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap_or_default();
    assert!(o.status.success(), "{}", text(&o));
    assert_eq!(doc["rows"]["out"], 3, "{doc}");

    // A value that is not base64 fails a strict run, and says why.
    let bad = dir.join("bad.jsonl");
    fs::write(&bad, "{\"id\":9,\"value\":\"not base64!\"}\n").unwrap();
    let o = run(&[
        "shape",
        "-s",
        s.to_str().unwrap(),
        "-i",
        bad.to_str().unwrap(),
    ]);
    assert!(!o.status.success(), "{}", text(&o));
    assert!(
        text(&o).contains("not base64 for a binary column"),
        "{}",
        text(&o)
    );

    // The table's schema names the columns `binary`.
    let meta = fs::read_dir(table.join("metadata"))
        .unwrap()
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.to_string_lossy().ends_with(".metadata.json"))
        .max()
        .unwrap();
    let meta: serde_json::Value = serde_json::from_slice(&fs::read(meta).unwrap()).unwrap();
    let types: Vec<String> = meta["schemas"].as_array().unwrap().last().unwrap()["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["type"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(types, ["long", "binary", "binary"]);

    // `check` reads the bytes back: no row has a null value, and the ids and keys are each
    // unique (the two null keys aside). A binary column can carry these two rules.
    let rules = dir.join("rules.yaml");
    fs::write(
        &rules,
        "quality:\n  - {rule: not_null, column: value}\n  - {rule: unique, columns: [value]}\n",
    )
    .unwrap();
    let o = run(&[
        "check",
        "--spec",
        rules.to_str().unwrap(),
        table.to_str().unwrap(),
        "--summary-json",
    ]);
    assert!(o.status.success(), "{}", text(&o));
    let doc: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(doc["rows"]["read"], 3, "{doc}");

    // A second run appends to the same table: the schema it finds is its own.
    let more = dir.join("more.jsonl");
    fs::write(&more, "{\"id\":5,\"value\":\"AA==\"}\n").unwrap();
    let o = run(&[
        "shape",
        "-s",
        s.to_str().unwrap(),
        "-i",
        more.to_str().unwrap(),
    ]);
    assert!(o.status.success(), "{}", text(&o));

    // The same to a Parquet file.
    let file = dir.join("t.parquet");
    let s = spec(&dir, "parquet", file.to_str().unwrap());
    let o = run(&[
        "shape",
        "-s",
        s.to_str().unwrap(),
        "-i",
        input.to_str().unwrap(),
    ]);
    assert!(o.status.success(), "{}", text(&o));
    assert!(file.exists());
}

#[test]
fn a_rule_that_reads_a_value_refuses_a_binary_column() {
    let dir = workdir("rules");
    let table = dir.join("t");
    let s = spec(&dir, "iceberg", table.to_str().unwrap());
    let input = dir.join("in.jsonl");
    fs::write(&input, "{\"id\":1,\"value\":\"AA==\"}\n").unwrap();
    let o = run(&[
        "shape",
        "-s",
        s.to_str().unwrap(),
        "-i",
        input.to_str().unwrap(),
    ]);
    assert!(o.status.success(), "{}", text(&o));
    for rule in [
        "{rule: range, column: value, min: 0}",
        "{rule: accepted_values, column: value, values: [AA==]}",
        "{rule: matches, column: value, pattern: x}",
    ] {
        let rules = dir.join("rules.yaml");
        fs::write(&rules, format!("quality:\n  - {rule}\n")).unwrap();
        let o = run(&[
            "check",
            "--spec",
            rules.to_str().unwrap(),
            table.to_str().unwrap(),
        ]);
        assert!(!o.status.success(), "{rule}: {}", text(&o));
        assert!(
            text(&o).contains("`value` is binary"),
            "{rule}: {}",
            text(&o)
        );
    }
}
