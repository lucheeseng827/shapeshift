//! Avro and Parquet inputs through the binary: `infer`, `shape` and `convert` read each file's
//! records as JSON, and a binary file read as a text format is named, not parsed line by line.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::Arc;

use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use serde_json::{json, Value};

fn workdir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("ss-bin-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    fs::create_dir_all(&d).unwrap();
    d
}

fn run(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args(args)
        .output()
        .unwrap()
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

fn ok(o: &Output) -> String {
    assert!(o.status.success(), "{}", text(o));
    String::from_utf8_lossy(&o.stdout).into_owned()
}

fn parquet_input(path: &Path) {
    let cols: Vec<(&str, ArrayRef)> = vec![
        ("id", Arc::new(Int64Array::from(vec![1, 2, 3]))),
        (
            "status",
            Arc::new(StringArray::from(vec![Some("new"), None, Some("paid")])),
        ),
        (
            "amount",
            Arc::new(Float64Array::from(vec![9.5, 1.25, -2.0])),
        ),
    ];
    let batch = RecordBatch::try_from_iter(cols).unwrap();
    let f = fs::File::create(path).unwrap();
    let mut w = parquet::arrow::ArrowWriter::try_new(f, batch.schema(), None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

fn zz(buf: &mut Vec<u8>, v: i64) {
    let mut u = ((v << 1) ^ (v >> 63)) as u64;
    loop {
        let b = (u & 0x7f) as u8;
        u >>= 7;
        if u == 0 {
            buf.push(b);
            return;
        }
        buf.push(b | 0x80);
    }
}

fn avro_str(buf: &mut Vec<u8>, s: &[u8]) {
    zz(buf, s.len() as i64);
    buf.extend_from_slice(s);
}

/// A null-codec container file of records `{id: long, at: timestamp-millis, tags: [string]}`.
fn avro_input(path: &Path, rows: &[(i64, i64, &[&str])]) {
    let schema = r#"{"type":"record","name":"E","fields":[{"name":"id","type":"long"},
        {"name":"at","type":{"type":"long","logicalType":"timestamp-millis"}},
        {"name":"tags","type":{"type":"array","items":"string"}}]}"#;
    let mut out = b"Obj\x01".to_vec();
    zz(&mut out, 1);
    avro_str(&mut out, b"avro.schema");
    avro_str(&mut out, schema.as_bytes());
    zz(&mut out, 0);
    let sync = [7u8; 16];
    out.extend_from_slice(&sync);
    let mut body = Vec::new();
    for (id, at, tags) in rows {
        zz(&mut body, *id);
        zz(&mut body, *at);
        if !tags.is_empty() {
            zz(&mut body, tags.len() as i64);
            for t in *tags {
                avro_str(&mut body, t.as_bytes());
            }
        }
        zz(&mut body, 0);
    }
    zz(&mut out, rows.len() as i64);
    zz(&mut out, body.len() as i64);
    out.extend_from_slice(&body);
    out.extend_from_slice(&sync);
    fs::write(path, out).unwrap();
}

#[test]
fn a_parquet_file_is_inferred_shaped_and_converted_as_records() {
    let d = workdir("parquet");
    let input = d.join("orders.parquet");
    parquet_input(&input);
    let i = input.to_str().unwrap();

    // `infer` reads the file's columns as a record's fields.
    let spec = d.join("orders.yaml");
    ok(&run(&[
        "infer",
        "--input",
        i,
        "--format",
        "parquet",
        "--dataset",
        "orders",
        "--out",
        spec.to_str().unwrap(),
    ]));
    let inferred = fs::read_to_string(&spec).unwrap();
    assert!(inferred.contains("format: parquet"), "{inferred}");
    assert!(
        inferred.contains("name: amount") && inferred.contains("float64"),
        "{inferred}"
    );

    // `shape` a strict spec with a filter: the rows it keeps, as they were.
    let shaped = d.join("shape.yaml");
    fs::write(
        &shaped,
        format!(
            "dataset: orders\nsource: {{ format: parquet }}\nwhere: amount > 0\nschema: strict\n\
             columns:\n  - {{ name: id, type: int64 }}\n  - {{ name: status, type: string }}\n  \
             - {{ name: amount, type: float64 }}\noutput: {{ format: parquet, path: {} }}\n",
            d.join("out.parquet").display()
        ),
    )
    .unwrap();
    let o = run(&[
        "shape",
        "--spec",
        shaped.to_str().unwrap(),
        "--input",
        i,
        "--summary-json",
    ]);
    let doc: Value = serde_json::from_str(&ok(&o)).unwrap();
    assert_eq!(
        (&doc["rows"]["in"], &doc["rows"]["out"]),
        (&json!(3), &json!(2)),
        "{doc}"
    );
    let rows =
        shapeshift_parquet::head_file(fs::File::open(d.join("out.parquet")).unwrap(), 10).unwrap();
    assert_eq!(
        rows,
        [
            json!({"id": 1, "status": "new", "amount": 9.5}),
            json!({"id": 2, "status": null, "amount": 1.25}),
        ]
    );

    // `convert` prints its records as JSON lines.
    let out = ok(&run(&["convert", "--input", i, "--format", "parquet"]));
    let first: Value = serde_json::from_str(out.lines().next().unwrap()).unwrap();
    assert_eq!(first, json!({"id": 1, "status": "new", "amount": 9.5}));

    // Read as JSON lines by mistake: named, with the flag that reads it.
    let o = run(&["convert", "--input", i, "--format", "jsonl"]);
    assert!(!o.status.success());
    assert!(
        text(&o).contains("is a Parquet file, not jsonl: read it with --format parquet"),
        "{}",
        text(&o)
    );
    // Standard input is no Parquet input: it is read from its footer.
    let o = run(&["convert", "--input", "-", "--format", "parquet"]);
    assert!(text(&o).contains("name it (not `-`)"), "{}", text(&o));
    // A CSV whose first column is named `PAR1` is a CSV: no Parquet file ends like it. Nor one
    // that ends in `PAR1` too: what is before it is no Parquet footer.
    // Nor one whose last bytes read as a length the file could hold: its footer is no
    // Parquet metadata.
    for (name, body) in [
        ("par1.csv", "PAR1,id\nexample,1\n".as_bytes().to_vec()),
        ("par1-both.csv", b"PAR1,id\nexample,PAR1".to_vec()),
        (
            "par1-length.csv",
            b"PAR1,id\nexample,x\x05\x00\x00\x00PAR1".to_vec(),
        ),
    ] {
        let csv = d.join(name);
        fs::write(&csv, &body).unwrap();
        let out = ok(&run(&[
            "convert",
            "--input",
            csv.to_str().unwrap(),
            "--format",
            "csv",
        ]));
        assert!(out.contains("example"), "{name}: {out}");
    }

    // A spec whose output is its own input: refused before the file is touched.
    let onto = d.join("onto.yaml");
    fs::write(
        &onto,
        format!(
            "dataset: orders\nsource: {{ format: parquet }}\nschema: strict\ncolumns:\n  - {{ name: id, type: int64 }}\noutput: {{ format: parquet, path: {} }}\n",
            input.display()
        ),
    )
    .unwrap();
    let before = fs::read(&input).unwrap();
    let o = run(&["shape", "--spec", onto.to_str().unwrap(), "--input", i]);
    assert!(!o.status.success());
    assert!(text(&o).contains("is the output file"), "{}", text(&o));
    assert_eq!(fs::read(&input).unwrap(), before, "the input was touched");
    // A hard link to it is the same file under another name: refused alike.
    #[cfg(unix)]
    {
        let link = d.join("linked.parquet");
        fs::hard_link(&input, &link).unwrap();
        let o = run(&[
            "shape",
            "--spec",
            onto.to_str().unwrap(),
            "--input",
            link.to_str().unwrap(),
        ]);
        assert!(text(&o).contains("is the output file"), "{}", text(&o));
        assert_eq!(fs::read(&input).unwrap(), before, "the input was touched");
    }
}

#[test]
fn an_avro_file_is_shaped_with_its_logical_types_and_arrays() {
    let d = workdir("avro");
    let input = d.join("events.avro");
    avro_input(&input, &[(1, 1_764_374_400_250, &["a", "b"]), (2, 0, &[])]);
    let spec = d.join("events.yaml");
    fs::write(
        &spec,
        format!(
            "dataset: events\nsource: {{ format: avro }}\nexplode: {{ path: tags, keep_empty: true \
             }}\nschema: strict\ncolumns:\n  - {{ name: id, type: int64 }}\n  - {{ name: at, \
             type: timestamp }}\n  - {{ name: tag, from: tags, type: string }}\noutput: {{ \
             format: parquet, path: {} }}\n",
            d.join("events.parquet").display()
        ),
    )
    .unwrap();
    let o = run(&[
        "shape",
        "--spec",
        spec.to_str().unwrap(),
        "--input",
        input.to_str().unwrap(),
        "--summary-json",
    ]);
    let doc: Value = serde_json::from_str(&ok(&o)).unwrap();
    assert_eq!(
        (&doc["rows"]["in"], &doc["rows"]["out"]),
        (&json!(2), &json!(3)),
        "{doc}"
    );
    let rows = shapeshift_parquet::head_file(fs::File::open(d.join("events.parquet")).unwrap(), 10)
        .unwrap();
    let got: Vec<(i64, Option<&str>)> = rows
        .iter()
        .map(|r| (r["id"].as_i64().unwrap(), r["tag"].as_str()))
        .collect();
    assert_eq!(got, [(1, Some("a")), (1, Some("b")), (2, None)]);
    // The instant, to the millisecond, through the converted record.
    let out = ok(&run(&[
        "convert",
        "--input",
        input.to_str().unwrap(),
        "--format",
        "avro",
    ]));
    let first: Value = serde_json::from_str(out.lines().next().unwrap()).unwrap();
    assert_eq!(first["at"], "2025-11-29T00:00:00.250Z");
    // A Parquet file named as Avro is refused as Avro would refuse it.
    let pq = d.join("x.parquet");
    parquet_input(&pq);
    let o = run(&[
        "convert",
        "--input",
        pq.to_str().unwrap(),
        "--format",
        "avro",
    ]);
    assert!(
        text(&o).contains("not an Avro container file"),
        "{}",
        text(&o)
    );
}

#[cfg(unix)]
#[test]
fn a_pipe_is_read_whole_not_sniffed_for_a_binary_format() {
    // A text input that is a pipe is read once: a look at its first bytes for a binary
    // format's magic would take them from the records.
    let d = workdir("fifo");
    let fifo = d.join("in.jsonl");
    assert!(Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .unwrap()
        .success());
    let lines: String = (0..100).map(|i| format!("{{\"id\": {i}}}\n")).collect();
    let writer = {
        let fifo = fifo.clone();
        std::thread::spawn(move || fs::write(&fifo, lines))
    };
    // Held to a minute, so a reader that waits on a second writer fails rather than hangs.
    let mut child = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args([
            "convert",
            "--input",
            fifo.to_str().unwrap(),
            "--format",
            "jsonl",
        ])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while child.try_wait().unwrap().is_none() {
        if std::time::Instant::now() > deadline {
            child.kill().ok();
            child.wait().ok();
            panic!("the reader was still waiting after a minute (on a second writer?)");
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    // A hundred short lines fit the pipe, so the run ended without its output being read.
    let o = child.wait_with_output().unwrap();
    let out = ok(&o);
    writer.join().unwrap().unwrap();
    let ids: Vec<i64> = out
        .lines()
        .map(|l| {
            serde_json::from_str::<Value>(l).unwrap()["id"]
                .as_i64()
                .unwrap()
        })
        .collect();
    assert_eq!(ids, (0..100).collect::<Vec<_>>());
}

#[test]
fn a_binary_input_shaped_whole_is_each_record_convert_reads() {
    // The shaper reads an Avro or a Parquet input straight off a tape; `convert` reads it as
    // values. A `json` column holding the whole record (`$`) is each record as the shaper read
    // it, so the two must be the same records, in the same order.
    let d = workdir("whole");
    let avro = d.join("events.avro");
    avro_input(
        &avro,
        &[
            (1, 1_764_374_400_250, &["a", "b"]),
            (2, 0, &[]),
            (3, -1, &["c"]),
        ],
    );
    let pq = d.join("orders.parquet");
    parquet_input(&pq);
    for (input, format) in [(&avro, "avro"), (&pq, "parquet")] {
        let out = d.join(format!("{format}.whole.parquet"));
        let spec = d.join(format!("{format}.yaml"));
        fs::write(
            &spec,
            format!(
                "dataset: whole\nsource: {{ format: {format} }}\nschema: strict\ncolumns:\n  - \
                 {{ name: whole, from: $, type: json }}\noutput: {{ format: parquet, path: {} }}\n",
                out.display()
            ),
        )
        .unwrap();
        ok(&run(&[
            "shape",
            "--spec",
            spec.to_str().unwrap(),
            "--input",
            input.to_str().unwrap(),
        ]));
        let rows = shapeshift_parquet::head_file(fs::File::open(&out).unwrap(), 100).unwrap();
        let shaped: Vec<Value> = rows
            .iter()
            .map(|r| serde_json::from_str(r["whole"].as_str().unwrap()).unwrap())
            .collect();
        let converted: Vec<Value> = ok(&run(&[
            "convert",
            "--input",
            input.to_str().unwrap(),
            "--format",
            format,
        ]))
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
        assert_eq!(shaped.len(), 3, "{format}");
        assert_eq!(shaped, converted, "{format}");
    }
}

#[test]
fn a_serde_json_map_is_in_key_order_in_the_binarys_build() {
    // The Avro and Parquet readers put each object's entries on the tape in a `serde_json` map's
    // order, which is by key only while `serde_json`'s `preserve_order` is off. The binary that
    // ships is built as this crate alone (`cargo build -p shapeshift-cli`: the Dockerfile, the
    // release workflow), and a test build of it has at least that build's features, since
    // dev-dependencies only add some. So `preserve_order` on in the binary is on here, and this
    // fails. A run of the whole workspace unifies other members' features: there, a member
    // turning `preserve_order` on fails this too, which is wanted, as the readers' own tests
    // would disagree in that build as well.
    let v = json!({"b": 1, "a": 2, "c": 3});
    let keys: Vec<&str> = v.as_object().unwrap().keys().map(String::as_str).collect();
    assert_eq!(
        keys,
        ["a", "b", "c"],
        "`serde_json`'s `preserve_order` is on in this build: a dependency (or, in a run of the \
         whole workspace, another member) turns it on, and the tape readers' object order then \
         is not a `serde_json` map's"
    );
}
