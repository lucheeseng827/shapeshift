//! `shapeshift sync slot` through the binary, against a real Postgres: the capture's replication
//! slot read from the seed's server, as a plain login role. Skipped unless `SS_POSTGRES_URL`
//! names a server (`postgres://postgres@127.0.0.1:5432/ssdb`, its password in
//! `SHAPESHIFT_POSTGRES_PASSWORD`); a failure, not a skip, where `SS_LIVE_REQUIRED` says it is
//! there. The slot is a physical one the test makes, reserving WAL at once, so the server needs
//! no `wal_level = logical`.
#![cfg(feature = "postgres")]

mod common;

use std::path::Path;
use std::process::Command;

use common::SlotGuard;
use serde_json::Value;

fn url() -> Option<String> {
    let url = std::env::var("SS_POSTGRES_URL").ok();
    if url.is_none() && std::env::var_os("SS_LIVE_REQUIRED").is_some() {
        panic!("SS_POSTGRES_URL is not set, and SS_LIVE_REQUIRED says the server is there");
    }
    url
}

fn admin() -> postgres::Client {
    let mut c: postgres::Config = url().unwrap().parse().unwrap();
    if let Ok(p) = std::env::var("SHAPESHIFT_POSTGRES_PASSWORD") {
        c.password(p);
    }
    c.connect(postgres::NoTls).unwrap()
}

/// A login role of the test's own, with the password the binary reads, and a URL for it.
fn reader(db: &mut postgres::Client) -> String {
    let password = std::env::var("SHAPESHIFT_POSTGRES_PASSWORD")
        .unwrap_or_default()
        .replace('\'', "''");
    db.batch_execute(&format!(
        "DO $$ BEGIN
           IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'ss_cli_slot_reader') THEN
             CREATE ROLE ss_cli_slot_reader LOGIN;
           END IF;
         END $$;
         ALTER ROLE ss_cli_slot_reader PASSWORD '{password}';"
    ))
    .unwrap();
    let base = url().unwrap();
    let (scheme, rest) = base.split_once("://").unwrap();
    let (_, host) = rest.split_once('@').expect("the test URL names its user");
    format!("{scheme}://ss_cli_slot_reader@{host}")
}

fn spec(dir: &Path, seed_url: &str, slot: &str) -> std::path::PathBuf {
    let path = dir.join("spec.yaml");
    std::fs::write(
        &path,
        format!(
            "dataset: orders
source:
  format: jsonl
  kafka: {{brokers: [\"127.0.0.1:9092\"], topic: pg.public.orders}}
changes: {{preset: debezium-postgres}}
output: {{format: iceberg, path: {}, merge_on: [id]}}
schema: strict
columns:
  - {{name: id, type: int64}}
sync:
  seed: {{postgres: {{url: \"{seed_url}\", table: public.ss_cli_slot_seed}}}}
  slot: {{name: {slot}}}
",
            dir.join("orders").display()
        ),
    )
    .unwrap();
    path
}

fn slot(spec: &Path, extra: &[&str]) -> (i32, Value, String) {
    let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args([
            "sync",
            "slot",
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

#[test]
fn the_captures_slot_says_what_wal_it_keeps_and_a_slot_gone_is_a_finding() {
    if url().is_none() {
        return;
    }
    let mut db = admin();
    let name = "ss_cli_test_slot";
    let drop_slot = |db: &mut postgres::Client| {
        db.execute(
            "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
             WHERE slot_name = $1",
            &[&name],
        )
        .unwrap();
    };
    drop_slot(&mut db);
    db.execute(
        "SELECT pg_create_physical_replication_slot($1, true)",
        &[&name],
    )
    .unwrap();
    let mut config: postgres::Config = url().unwrap().parse().unwrap();
    if let Ok(p) = std::env::var("SHAPESHIFT_POSTGRES_PASSWORD") {
        config.password(p);
    }
    let _slot = SlotGuard(config, name.into());
    db.batch_execute(
        "CREATE TABLE IF NOT EXISTS ss_cli_slot_seed (id bigint PRIMARY KEY);
         CREATE TABLE IF NOT EXISTS ss_cli_slot_fill (x text);
         INSERT INTO ss_cli_slot_fill SELECT repeat('x', 1000) FROM generate_series(1, 3000);",
    )
    .unwrap();
    let dir = std::env::temp_dir().join(format!("ss-sync-slot-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let seed_url = reader(&mut db);

    // The slot keeps the WAL written since it was made.
    let at = spec(&dir, &seed_url, name);
    let (code, doc, err) = slot(&at, &[]);
    assert_eq!(code, 0, "{doc} {err}");
    assert_eq!(doc["command"], "sync slot");
    assert_eq!(doc["ok"], true);
    let s = &doc["slot"];
    assert_eq!(
        (s["found"].clone(), s["type"].clone()),
        (true.into(), "physical".into()),
        "{doc}"
    );
    assert_eq!(s["active"], false);
    assert_eq!(s["wal_status"], "reserved");
    let kept = s["retained_bytes"].as_u64().unwrap();
    assert!(kept > 2_000_000, "{doc}");

    // Past `--max-retained`: a finding, exit 1, the report printed.
    let (code, doc, _) = slot(&at, &["--max-retained", "1MiB"]);
    assert_eq!(code, 1, "{doc}");
    assert_eq!(doc["ok"], false);
    assert!(
        doc["trouble"]
            .as_str()
            .unwrap()
            .contains("past --max-retained"),
        "{doc}"
    );

    // A slot the server does not have: gone, so the feed may have missed changes. Exit 1.
    drop_slot(&mut db);
    let (code, doc, _) = slot(&at, &[]);
    assert_eq!(code, 1, "{doc}");
    assert_eq!(doc["slot"]["found"], false);
    assert!(doc["trouble"].as_str().unwrap().contains("resync"), "{doc}");

    // A server it could not reach: no finding, exit 2.
    let unreachable = spec(&dir, "postgres://ss_cli_slot_reader@127.0.0.1:1/ssdb", name);
    let (code, _, err) = slot(&unreachable, &[]);
    assert_eq!(code, 2, "{err}");
    // A host the run may not reach: refused before it connects.
    let (code, _, err) = slot(&at, &["--source-hosts", "db.internal:5432"]);
    assert_eq!(code, 2, "{err}");
    assert!(err.contains("--source-hosts"), "{err}");
    let _ = std::fs::remove_dir_all(&dir);
}
