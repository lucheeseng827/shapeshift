//! `shapeshift sync verify` through the binary, against a real Postgres: a table landed from the
//! database's changes is compared with the database, by key and by row. Skipped unless
//! `SS_POSTGRES_URL` names a server (its password in `SHAPESHIFT_POSTGRES_PASSWORD`); a failure,
//! not a skip, where `SS_LIVE_REQUIRED` says it is there.
//!
//! The table is landed by `shapeshift shape` from Debezium envelopes of the database's rows, as a
//! sync's follow lands them, so the test needs no broker: it compares with `--settle none`. Then
//! the database changes under the table (a row updated, one deleted, one inserted) and verify
//! finds each.
#![cfg(feature = "postgres")]

use std::path::Path;
use std::process::Command;

use serde_json::{json, Value};

fn url() -> Option<String> {
    let url = std::env::var("SS_POSTGRES_URL").ok();
    if url.is_none() && std::env::var_os("SS_LIVE_REQUIRED").is_some() {
        panic!("SS_POSTGRES_URL is not set, and SS_LIVE_REQUIRED says the server is there");
    }
    url
}

fn db() -> postgres::Client {
    let mut c: postgres::Config = url().unwrap().parse().unwrap();
    if let Ok(p) = std::env::var("SHAPESHIFT_POSTGRES_PASSWORD") {
        c.password(p);
    }
    c.connect(postgres::NoTls).unwrap()
}

/// The rows of `table`, as Debezium envelopes of their inserts.
fn envelopes(db: &mut postgres::Client, table: &str) -> String {
    let mut out = String::new();
    for (i, r) in db
        .query(
            &format!("SELECT id, status, amount::text FROM {table} ORDER BY id"),
            &[],
        )
        .unwrap()
        .iter()
        .enumerate()
    {
        let id: i64 = r.get(0);
        let status: String = r.get(1);
        let amount: String = r.get(2);
        out.push_str(
            &json!({
                "op": "c", "before": null,
                "after": { "id": id, "status": status, "amount": amount },
                "source": { "lsn": 1000 + i, "ts_ms": 0, "table": table },
                "ts_ms": 0,
            })
            .to_string(),
        );
        out.push('\n');
    }
    out
}

fn columns() -> &'static str {
    "schema: strict
columns:
  - {name: id, type: int64}
  - {name: status, type: string}
  - {name: amount, type: string}
"
}

fn shape(dir: &Path, data: &str, out: &Path) {
    let spec = dir.join("land.yaml");
    std::fs::write(
        &spec,
        format!(
            "dataset: orders
source: {{format: jsonl}}
changes: {{preset: debezium-postgres}}
{}output: {{format: iceberg, path: {}, merge_on: [id]}}
",
            columns(),
            out.display()
        ),
    )
    .unwrap();
    let input = dir.join("changes.jsonl");
    std::fs::write(&input, data).unwrap();
    let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args([
            "shape",
            "--spec",
            spec.to_str().unwrap(),
            "--input",
            input.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
}

fn verify(spec: &Path, extra: &[&str]) -> (i32, Value, String) {
    let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args([
            "sync",
            "verify",
            "--spec",
            spec.to_str().unwrap(),
            "--summary-json",
        ])
        .args(extra)
        .env("RUST_BACKTRACE", "0")
        .output()
        .unwrap();
    (
        o.status.code().unwrap_or(-1),
        serde_json::from_slice(&o.stdout).unwrap_or(Value::Null),
        String::from_utf8_lossy(&o.stderr).into_owned(),
    )
}

fn keys(doc: &Value, what: &str) -> Vec<String> {
    doc[what]["keys"]
        .as_array()
        .unwrap_or_else(|| panic!("{what} in {doc}"))
        .iter()
        .map(|k| k.as_str().unwrap().to_string())
        .collect()
}

#[test]
fn a_table_is_compared_with_its_source_by_key_and_by_row() {
    let Some(pg_url) = url() else {
        return;
    };
    let mut db = db();
    let table = format!("ss_verify_orders_{}", std::process::id());
    db.batch_execute(&format!(
        "DROP TABLE IF EXISTS {table};
         CREATE TABLE {table} (id bigint PRIMARY KEY, status text NOT NULL,
                               amount numeric(10, 2) NOT NULL);
         INSERT INTO {table} SELECT n, 'seeded', n * 0.25 FROM generate_series(1, 50) n;"
    ))
    .unwrap();
    let dir = std::env::temp_dir().join(format!("ss-verify-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let out = dir.join("orders");
    shape(&dir, &envelopes(&mut db, &table), &out);
    let spec = dir.join("orders.yaml");
    std::fs::write(
        &spec,
        format!(
            "dataset: orders
source: {{kafka: {{brokers: ['127.0.0.1:9092'], topic: pg.public.{table}}}}}
changes: {{preset: debezium-postgres}}
sync:
  seed: {{postgres: {{url: '{pg_url}', table: {table}}}, chunk: 7}}
{}output: {{format: iceberg, path: {}, merge_on: [id]}}
",
            columns(),
            out.display()
        ),
    )
    .unwrap();

    // Level: every key in both, every row the same. Read in chunks of 7.
    let (code, doc, err) = verify(&spec, &["--settle", "none"]);
    assert_eq!(code, 0, "{doc} {err}");
    assert_eq!(doc["command"], "sync verify");
    assert_eq!(
        (
            &doc["ok"],
            &doc["source_rows"],
            &doc["compared"],
            &doc["whole"]
        ),
        (&json!(true), &json!(50), &json!(50), &json!(true)),
        "{doc}"
    );
    // Nothing to confirm, so no second read: no key sent.
    assert_eq!(doc["extra_keys_sent"], 0, "{doc}");
    assert_eq!(doc["settled_by"], "none");
    assert!(doc["source_lsn"].as_u64().is_some(), "{doc}");
    // Both sides' checksum is the one the database computes for itself, by the spec's cells
    // (`length:text`) of the columns in name order: amount, id, status.
    let sums =
        |doc: &Value| [&doc["checksum"]["source"], &doc["checksum"]["table"]].map(|v| v.clone());
    let by_postgres = |db: &mut postgres::Client| {
        let row = db
            .query_one(
                &format!(
                    "SELECT count(*), sum(('x' || substr(md5(
                         length(amount::text) || ':' || amount::text || length(id::text) || ':' ||
                         id::text || length(status) || ':' || status), 1, 15))::bit(60)::bigint)::text
                     FROM {table}"
                ),
                &[],
            )
            .unwrap();
        json!({ "row_count": row.get::<_, i64>(0), "sum": row.get::<_, String>(1) })
    };
    let level = by_postgres(&mut db);
    assert_eq!(sums(&doc), [level.clone(), level.clone()], "{doc}");
    assert_eq!(doc["checksum"]["columns"]["id"], "exact at 0 place(s)");
    // Settling by position needs the capture's slot; this spec names none.
    let (code, _, err) = verify(&spec, &[]);
    assert_eq!(code, 2, "{err}");
    assert!(err.contains("give --settle"), "{err}");

    // The database moves on without the table: a row changed, one deleted, one added.
    db.batch_execute(&format!(
        "UPDATE {table} SET status = 'paid' WHERE id = 5;
         DELETE FROM {table} WHERE id = 7;
         INSERT INTO {table} VALUES (99, 'new', 1.50);"
    ))
    .unwrap();
    let (code, doc, err) = verify(&spec, &["--settle", "none"]);
    assert_eq!(code, 1, "{doc} {err}");
    assert_eq!(doc["ok"], false);
    assert_eq!(keys(&doc, "missing"), ["99"], "{doc}");
    assert_eq!(keys(&doc, "extra"), ["7"], "{doc}");
    assert_eq!(keys(&doc, "differ"), ["5"], "{doc}");
    // 49 keys in both, one of them differing.
    assert_eq!(doc["compared"], 48, "{doc}");
    assert_eq!(sums(&doc), [by_postgres(&mut db), level], "{doc}");
    // The second read sent the source the extra row's key (7), as the report says.
    assert_eq!(doc["extra_keys_sent"], 1, "{doc}");
    assert!(!err.contains("--no-keys"), "{err}");
    // With --no-keys the report names no key, and the second read still sends the source the
    // key of the extra row it confirms (7, which the source no longer holds): a warning says so.
    let (code, doc, err) = verify(&spec, &["--settle", "none", "--no-keys"]);
    assert_eq!(code, 1, "{doc} {err}");
    assert_eq!(doc["extra"], json!({ "count": 1 }), "{doc}");
    assert!(
        err.contains("warning: --no-keys leaves keys out of the report only")
            && err.contains("to confirm 1 extra key(s)"),
        "{err}"
    );
    // The report says so too, for a run whose stderr is not kept.
    assert_eq!(doc["extra_keys_sent"], 1, "{doc}");

    // A bounded read: the first ten keys, so 5 differs, and no key past them is looked at.
    let (code, doc, _) = verify(&spec, &["--settle", "none", "--limit", "10"]);
    assert_eq!(code, 1, "{doc}");
    assert_eq!(doc["whole"], false, "{doc}");
    assert_eq!(keys(&doc, "differ"), ["5"], "{doc}");
    assert!(
        keys(&doc, "extra").is_empty() && keys(&doc, "missing").is_empty(),
        "{doc}"
    );
    // A second read of 5 alone: no key of the table's is sent.
    assert_eq!(doc["extra_keys_sent"], 0, "{doc}");

    // A sample: one key in three, the same keys on both sides, so what it finds is a subset.
    let (_, doc, _) = verify(&spec, &["--settle", "none", "--sample", "3"]);
    let sampled = doc["sampled"].as_u64().unwrap();
    assert!(sampled > 5 && sampled < 40, "{doc}");
    for what in ["missing", "extra", "differ"] {
        for k in keys(&doc, what) {
            assert!(["99", "7", "5"].contains(&k.as_str()), "{what} {k}: {doc}");
        }
    }

    // The table landed again from the database as it is now: level once more.
    let _ = std::fs::remove_dir_all(&out);
    shape(&dir, &envelopes(&mut db, &table), &out);
    let (code, doc, err) = verify(&spec, &["--settle", "none"]);
    assert_eq!(code, 0, "{doc} {err}");
    assert_eq!(doc["compared"], 50, "{doc}");

    db.batch_execute(&format!("DROP TABLE {table}")).unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// A composite key, read back from the source in its own column order by its text; and the
/// same key named in another order, refused before it is compared.
#[test]
fn a_composite_key_is_read_back_in_the_sources_order_and_another_order_is_refused() {
    let Some(pg_url) = url() else {
        return;
    };
    let mut db = db();
    let table = format!("ss_verify_regions_{}", std::process::id());
    db.batch_execute(&format!(
        "DROP TABLE IF EXISTS {table};
         CREATE TABLE {table} (region text, id bigint, status text NOT NULL,
                               PRIMARY KEY (region, id));
         INSERT INTO {table} SELECT r, n, 'seeded'
           FROM unnest(ARRAY['eu', 'us']) r, generate_series(1, 5) n;"
    ))
    .unwrap();
    let dir = std::env::temp_dir().join(format!("ss-verify-regions-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let out = dir.join("regions");
    let mut data = String::new();
    for (i, r) in db
        .query(
            &format!("SELECT region, id, status FROM {table} ORDER BY region, id"),
            &[],
        )
        .unwrap()
        .iter()
        .enumerate()
    {
        let (region, id, status): (String, i64, String) = (r.get(0), r.get(1), r.get(2));
        data.push_str(
            &json!({ "op": "c", "before": null,
                     "after": { "region": region, "id": id, "status": status },
                     "source": { "lsn": 1000 + i, "ts_ms": 0, "table": table }, "ts_ms": 0 })
            .to_string(),
        );
        data.push('\n');
    }
    let cols = "schema: strict
columns:
  - {name: region, type: string}
  - {name: id, type: int64}
  - {name: status, type: string}
";
    let land = dir.join("land.yaml");
    std::fs::write(
        &land,
        format!(
            "dataset: regions\nsource: {{format: jsonl}}\nchanges: {{preset: debezium-postgres}}\n{cols}\
             output: {{format: iceberg, path: {}, merge_on: [region, id]}}\n",
            out.display()
        ),
    )
    .unwrap();
    let input = dir.join("changes.jsonl");
    std::fs::write(&input, data).unwrap();
    let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args([
            "shape",
            "--spec",
            land.to_str().unwrap(),
            "--input",
            input.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let spec = |merge_on: &str| {
        let path = dir.join(format!("regions-{}.yaml", merge_on.replace(", ", "-")));
        std::fs::write(
            &path,
            format!(
                "dataset: regions
source: {{kafka: {{brokers: ['127.0.0.1:9092'], topic: pg.public.{table}}}}}
changes: {{preset: debezium-postgres}}
sync: {{seed: {{postgres: {{url: '{pg_url}', table: {table}}}, chunk: 3}}}}
{cols}output: {{format: iceberg, path: {}, merge_on: [{merge_on}]}}
",
                out.display()
            ),
        )
        .unwrap();
        path
    };
    let in_order = spec("region, id");
    let (code, doc, err) = verify(&in_order, &["--settle", "none"]);
    assert_eq!((code, &doc["compared"]), (0, &json!(10)), "{doc} {err}");
    // A row changed: found, and read back by its two columns for the second read.
    db.batch_execute(&format!(
        "UPDATE {table} SET status = 'paid' WHERE region = 'us' AND id = 3"
    ))
    .unwrap();
    let (code, doc, err) = verify(&in_order, &["--settle", "none"]);
    assert_eq!(code, 1, "{doc} {err}");
    assert_eq!(keys(&doc, "differ"), ["us\u{1f}3"], "{doc}");
    // No keys in the report on request: the counts alone.
    let (_, doc, err) = verify(&in_order, &["--settle", "none", "--no-keys"]);
    assert_eq!(doc["differ"], json!({ "count": 1 }), "{doc}");
    // Only a differing key, which the source returned: nothing to warn of, none counted.
    assert!(!err.contains("--no-keys leaves keys"), "{err}");
    assert_eq!(doc["extra_keys_sent"], 0, "{doc}");
    // The same key in another order: its text would land in the wrong columns. Refused.
    let (code, _, err) = verify(&spec("id, region"), &["--settle", "none"]);
    assert_eq!(code, 2, "{err}");
    assert!(err.contains("column for column and in its order"), "{err}");
    // A key range over a key with text in it: the text orders by its collation, which the
    // table does not hold. Refused, before a bound is cast to the key.
    let (code, _, err) = verify(&in_order, &["--settle", "none", "--from", "1,1"]);
    assert_eq!(code, 2, "{err}");
    assert!(err.contains("keeps to keys of integers"), "{err}");

    db.batch_execute(&format!("DROP TABLE {table}")).unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// A negative bound is a value, not a flag: `--from -5` and `--to -5,3` reach the verify (which
/// here stops at the missing spec), not the command line's parser.
/// A `timestamptz` column is compared by its instant: written in another time zone it is the
/// same, and one a microsecond later is not.
#[test]
fn a_table_of_instants_is_compared() {
    let Some(pg_url) = url() else {
        return;
    };
    let mut db = db();
    let table = format!("ss_verify_instants_{}", std::process::id());
    db.batch_execute(&format!(
        "SET TIME ZONE 'Asia/Singapore';
         DROP TABLE IF EXISTS {table};
         CREATE TABLE {table} (id bigint PRIMARY KEY, at timestamptz);
         INSERT INTO {table} SELECT n, CASE WHEN n % 3 > 0 THEN
           timestamptz '1969-12-31 23:59:50.123456+00' + n * interval '1 s' END
           FROM generate_series(1, 20) n;"
    ))
    .unwrap();
    let dir = std::env::temp_dir().join(format!("ss-verify-at-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let data: String = db
        .query(
            &format!(
                "SELECT json_build_object('op', 'c', 'before', NULL, 'after', to_json(t),
                   'source', json_build_object('lsn', 1000 + id, 'ts_ms', 0))::text
                 FROM {table} t ORDER BY id"
            ),
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| r.get::<_, String>(0) + "\n")
        .collect();
    std::fs::write(dir.join("in.jsonl"), data).unwrap();
    let spec = |name: &str, source: String| {
        let path = dir.join(name);
        let out = dir.join("instants");
        std::fs::write(
            &path,
            format!(
                "dataset: instants
{source}
changes: {{preset: debezium-postgres}}
schema: strict
columns:
  - {{name: id, type: int64}}
  - {{name: at, type: timestamptz}}
output: {{format: iceberg, path: {}, merge_on: [id]}}
",
                out.display()
            ),
        )
        .unwrap();
        path
    };
    let land = spec("land.yaml", "source: {format: jsonl}".into());
    let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args(["shape", "--spec", land.to_str().unwrap(), "--input"])
        .arg(dir.join("in.jsonl"))
        .output()
        .unwrap();
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let sync = spec(
        "sync.yaml",
        format!(
            "source: {{kafka: {{brokers: ['127.0.0.1:9092'], topic: pg.public.{table}}}}}
sync:
  seed: {{postgres: {{url: '{pg_url}', table: {table}}}, chunk: 7}}"
        ),
    );

    let (code, doc, err) = verify(&sync, &["--settle", "none"]);
    assert_eq!(code, 0, "{doc} {err}");
    assert_eq!(doc["compared"], 20, "{doc}");
    let sums = &doc["checksum"];
    assert_eq!(sums["source"]["row_count"], 20, "{doc}");
    assert_eq!(sums["source"], sums["table"], "{doc}");

    db.batch_execute(&format!(
        "UPDATE {table} SET at = at + interval '1 microsecond' WHERE id = 10"
    ))
    .unwrap();
    let (code, doc, err) = verify(&sync, &["--settle", "none"]);
    assert_eq!(code, 1, "{doc} {err}");
    assert_eq!(keys(&doc, "differ"), ["10"], "{doc}");
    assert_ne!(doc["checksum"]["source"], doc["checksum"]["table"], "{doc}");
    db.batch_execute(&format!("DROP TABLE {table}")).unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_negative_bound_is_taken_as_a_value() {
    for args in [["--from", "-5"], ["--to", "-5,3"]] {
        let missing = std::env::temp_dir().join(format!("ss-no-spec-{}.yaml", std::process::id()));
        let (code, _, err) = verify(&missing, &args);
        // 2: it could not verify (no spec), which the parser's refusal would not have said.
        assert_eq!(code, 2, "{err}");
        assert!(!err.contains("unexpected argument"), "{err}");
        assert!(err.contains("reading"), "{err}");
    }
}

/// A key range (`--from`, `--to`): the source read from one key to before the other, and the
/// table kept to the same keys, so what lies outside is neither read nor reported, and a key
/// only the table has inside the range is `extra`.
#[test]
fn a_key_range_compares_the_keys_in_it_alone() {
    let Some(pg_url) = url() else {
        return;
    };
    let mut db = db();
    let table = format!("ss_verify_range_{}", std::process::id());
    // 1 to 40 but 17, which the database adds later.
    db.batch_execute(&format!(
        "DROP TABLE IF EXISTS {table};
         CREATE TABLE {table} (id bigint PRIMARY KEY, status text NOT NULL,
                               amount numeric(10, 2) NOT NULL);
         INSERT INTO {table} SELECT n, 'seeded', n * 0.25 FROM generate_series(1, 40) n
         WHERE n <> 17;"
    ))
    .unwrap();
    let dir = std::env::temp_dir().join(format!("ss-verify-range-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let out = dir.join("orders");
    shape(&dir, &envelopes(&mut db, &table), &out);
    let spec = dir.join("orders.yaml");
    std::fs::write(
        &spec,
        format!(
            "dataset: orders
source: {{kafka: {{brokers: ['127.0.0.1:9092'], topic: pg.public.{table}}}}}
changes: {{preset: debezium-postgres}}
sync:
  seed: {{postgres: {{url: '{pg_url}', table: {table}}}, chunk: 3}}
{}output: {{format: iceberg, path: {}, merge_on: [id]}}
",
            columns(),
            out.display()
        ),
    )
    .unwrap();
    // The database moves on: inside [10, 20) a row changed (12), one deleted (15) and one
    // added (17); outside it, the same (30 changed, 5 deleted, 41 added).
    db.batch_execute(&format!(
        "UPDATE {table} SET status = 'shipped' WHERE id IN (12, 30);
         DELETE FROM {table} WHERE id IN (15, 5);
         INSERT INTO {table} VALUES (17, 'new', 4.25), (41, 'new', 10.25);"
    ))
    .unwrap();

    // In [10, 20), read in chunks of 3: what is inside, and nothing outside.
    let (code, doc, err) = verify(&spec, &["--settle", "none", "--from", "10", "--to", "20"]);
    assert_eq!(code, 1, "{doc} {err}");
    assert_eq!(
        doc["range"],
        json!({ "from": ["10"], "to": ["20"] }),
        "{doc}"
    );
    assert_eq!(doc["whole"], true, "{doc}");
    assert_eq!(keys(&doc, "missing"), ["17"], "{doc}");
    assert_eq!(keys(&doc, "extra"), ["15"], "{doc}");
    assert_eq!(keys(&doc, "differ"), ["12"], "{doc}");
    // 10 to 19 in the source (15 gone, 17 new): 9 rows read. 8 keys are on both sides; one of
    // them, 12, differs, so `compared` (keys the same on both sides) is 7.
    assert_eq!(
        (&doc["source_rows"], &doc["compared"]),
        (&json!(9), &json!(7)),
        "{doc}"
    );

    // From 30 on: 30 differs and 41 is missing; 5, below it, is not looked at.
    let (code, doc, err) = verify(&spec, &["--settle", "none", "--from", "30"]);
    assert_eq!(code, 1, "{doc} {err}");
    assert_eq!(doc["range"], json!({ "from": ["30"], "to": null }), "{doc}");
    assert_eq!(keys(&doc, "differ"), ["30"], "{doc}");
    assert_eq!(keys(&doc, "missing"), ["41"], "{doc}");
    assert!(keys(&doc, "extra").is_empty(), "{doc}");
    // Before 10: only 5, which the table still has.
    let (code, doc, err) = verify(&spec, &["--settle", "none", "--to", "10"]);
    assert_eq!(code, 1, "{doc} {err}");
    assert_eq!(keys(&doc, "extra"), ["5"], "{doc}");
    assert!(
        keys(&doc, "missing").is_empty() && keys(&doc, "differ").is_empty(),
        "{doc}"
    );
    // A range with nothing different in it.
    let (code, doc, err) = verify(&spec, &["--settle", "none", "--from", "20", "--to", "30"]);
    assert_eq!((code, &doc["compared"]), (0, &json!(10)), "{doc} {err}");
    // A range and a limit: the keys read alone, so no `extra`.
    let (code, doc, _) = verify(
        &spec,
        &[
            "--settle", "none", "--from", "10", "--to", "20", "--limit", "4",
        ],
    );
    assert_eq!((code, &doc["whole"]), (1, &json!(false)), "{doc}");
    assert!(keys(&doc, "extra").is_empty(), "{doc}");
    // Refused: a bound of two columns for a key of one; a bound that is not an integer.
    let (code, _, err) = verify(&spec, &["--settle", "none", "--from", "1,2"]);
    assert_eq!(code, 2, "{err}");
    assert!(
        err.contains("names 2 column(s), and the key has 1"),
        "{err}"
    );
    let (code, _, err) = verify(&spec, &["--settle", "none", "--to", "ten"]);
    assert_eq!(code, 2, "{err}");
    assert!(err.contains("each an integer"), "{err}");

    db.batch_execute(&format!("DROP TABLE {table}")).unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// A request to a catalog over plain http (a test's, on this machine): its status.
#[cfg(feature = "object_store")]
fn catalog_post(catalog: &str, path: &str, body: &Value) -> u16 {
    use std::io::{Read, Write};
    let host = catalog
        .strip_prefix("http://")
        .expect("a catalog over plain http")
        .trim_end_matches('/');
    let body = body.to_string();
    let mut s = std::net::TcpStream::connect(host).unwrap();
    write!(
        s,
        "POST {path} HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut answer = String::new();
    s.read_to_string(&mut answer).unwrap();
    answer
        .split(' ')
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or_else(|| panic!("no status: {answer}"))
}

/// A request to a catalog over plain http that panics on nothing: its status, if it answered.
#[cfg(feature = "object_store")]
fn catalog_request(catalog: &str, method: &str, path: &str) -> Option<u16> {
    use std::io::{Read, Write};
    use std::net::ToSocketAddrs;
    let host = catalog.strip_prefix("http://")?.trim_end_matches('/');
    // Bounded, so a catalog that takes the connection and stalls cannot hang the teardown.
    let wait = std::time::Duration::from_secs(5);
    let addr = host.to_socket_addrs().ok()?.next()?;
    let mut s = std::net::TcpStream::connect_timeout(&addr, wait).ok()?;
    s.set_read_timeout(Some(wait)).ok()?;
    s.set_write_timeout(Some(wait)).ok()?;
    write!(
        s,
        "{method} {path} HTTP/1.1\r\nHost: {host}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    )
    .ok()?;
    let mut answer = String::new();
    s.read_to_string(&mut answer).ok()?;
    answer.split(' ').nth(1)?.parse().ok()
}

/// What the catalog test makes, dropped however it ends: the catalog's table and its
/// namespace, and the database's table. Nothing here panics, as a drop while a failed
/// assertion unwinds must not.
#[cfg(feature = "object_store")]
struct CatalogLeftovers {
    catalog: String,
    ns: String,
    db_table: String,
}

#[cfg(feature = "object_store")]
impl Drop for CatalogLeftovers {
    fn drop(&mut self) {
        let ns = &self.ns;
        let _ = catalog_request(
            &self.catalog,
            "DELETE",
            &format!("/v1/namespaces/{ns}/tables/orders?purgeRequested=true"),
        );
        let _ = catalog_request(&self.catalog, "DELETE", &format!("/v1/namespaces/{ns}"));
        let Some(Ok(mut c)) = url().map(|u| u.parse::<postgres::Config>()) else {
            return;
        };
        if let Ok(p) = std::env::var("SHAPESHIFT_POSTGRES_PASSWORD") {
            c.password(p);
        }
        if let Ok(mut db) = c.connect(postgres::NoTls) {
            let _ = db.batch_execute(&format!("DROP TABLE IF EXISTS {}", self.db_table));
        }
    }
}

/// A table in a REST catalog, compared with its database: read through the catalog on each
/// read, so a change the database makes is found, and the table landed again is level once
/// more; `sync status` names it by its name in the catalog. Skipped unless
/// `SS_REST_CATALOG_URL` also names a catalog (no credentials, no prefix) whose warehouse this
/// machine reads at the same paths, as `examples/catalog/README.md` runs Iceberg's own.
#[cfg(feature = "object_store")]
#[test]
fn a_table_in_a_catalog_is_compared_through_the_catalog() {
    let Ok(catalog) = std::env::var("SS_REST_CATALOG_URL") else {
        return;
    };
    let Some(pg_url) = url() else {
        return;
    };
    let mut db = db();
    let id = format!("{}_{}", std::process::id(), {
        use std::time::{SystemTime, UNIX_EPOCH};
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis()
    });
    let table = format!("ss_verify_cat_{id}");
    db.batch_execute(&format!(
        "DROP TABLE IF EXISTS {table};
         CREATE TABLE {table} (id bigint PRIMARY KEY, status text NOT NULL,
                               amount numeric(10, 2) NOT NULL);
         INSERT INTO {table} SELECT n, 'seeded', n * 0.25 FROM generate_series(1, 30) n;"
    ))
    .unwrap();
    let ns = format!("ss_verify_{id}");
    let _leftovers = CatalogLeftovers {
        catalog: catalog.clone(),
        ns: ns.clone(),
        db_table: table.clone(),
    };
    assert_eq!(
        catalog_post(&catalog, "/v1/namespaces", &json!({ "namespace": [ns] })),
        200
    );
    let in_catalog = format!("{ns}.orders");
    let output = format!(
        "output: {{format: iceberg, catalog: {{uri: '{catalog}', table: {in_catalog}}}, \
         merge_on: [id]}}"
    );
    let dir = std::env::temp_dir().join(format!("ss-verify-cat-{id}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    // Land the database's rows through the catalog, as `shape` does a seed's.
    let land = |db: &mut postgres::Client, first: bool| {
        let spec = dir.join("land.yaml");
        std::fs::write(
            &spec,
            format!(
                "dataset: orders
source: {{format: jsonl}}
changes: {{preset: debezium-postgres}}
{}{output}
",
                columns(),
            ),
        )
        .unwrap();
        let input = dir.join("changes.jsonl");
        let mut data = envelopes(db, &table);
        if !first {
            // Landed again, after the first landing's changes (their LSNs past it), with the
            // row the database deleted going too.
            data = data
                .lines()
                .map(|l| {
                    let mut e: Value = serde_json::from_str(l).unwrap();
                    e["source"]["lsn"] = json!(e["source"]["lsn"].as_u64().unwrap() + 10_000);
                    format!("{e}\n")
                })
                .collect();
            data.push_str(
                &json!({
                    "op": "d", "before": { "id": 7, "status": "seeded", "amount": "1.75" },
                    "after": null,
                    "source": { "lsn": 20_000, "ts_ms": 0, "table": table },
                    "ts_ms": 0,
                })
                .to_string(),
            );
            data.push('\n');
        }
        std::fs::write(&input, data).unwrap();
        let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
            .args([
                "shape",
                "--spec",
                spec.to_str().unwrap(),
                "--input",
                input.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    };
    land(&mut db, true);
    let spec = dir.join("orders.yaml");
    std::fs::write(
        &spec,
        format!(
            "dataset: orders
source: {{kafka: {{brokers: ['127.0.0.1:9092'], topic: pg.public.{table}}}}}
changes: {{preset: debezium-postgres}}
sync:
  seed: {{postgres: {{url: '{pg_url}', table: {table}}}, chunk: 7}}
{}{output}
",
            columns(),
        ),
    )
    .unwrap();

    // Level, read through the catalog.
    let (code, doc, err) = verify(&spec, &["--settle", "none"]);
    assert_eq!(code, 0, "{doc} {err}");
    assert_eq!(
        (&doc["ok"], &doc["source_rows"], &doc["compared"]),
        (&json!(true), &json!(30), &json!(30)),
        "{doc}"
    );

    // The database moves on without the table: each change found, and confirmed by a second
    // read of the table through the catalog.
    db.batch_execute(&format!(
        "UPDATE {table} SET status = 'shipped' WHERE id = 5;
         DELETE FROM {table} WHERE id = 7;
         INSERT INTO {table} VALUES (99, 'new', 1.50);"
    ))
    .unwrap();
    let (code, doc, err) = verify(&spec, &["--settle", "none"]);
    assert_eq!(code, 1, "{doc} {err}");
    assert_eq!(doc["confirmed"], true, "{doc}");
    assert_eq!(keys(&doc, "missing"), ["99"], "{doc}");
    assert_eq!(keys(&doc, "extra"), ["7"], "{doc}");
    assert_eq!(keys(&doc, "differ"), ["5"], "{doc}");

    // The table landed again through the catalog: the next read sees it, level once more.
    land(&mut db, false);
    let (code, doc, err) = verify(&spec, &["--settle", "none"]);
    assert_eq!(code, 0, "{doc} {err}");
    assert_eq!(doc["compared"], 30, "{doc}");

    // `sync status` names the table by its name in the catalog, never the catalog's URI.
    let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args([
            "sync",
            "status",
            "--spec",
            spec.to_str().unwrap(),
            "--summary-json",
        ])
        .output()
        .unwrap();
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let status: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(
        (&status["table"], &status["exists"]),
        (&json!(in_catalog), &json!(true)),
        "{status}"
    );

    db.batch_execute(&format!("DROP TABLE {table}")).unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
