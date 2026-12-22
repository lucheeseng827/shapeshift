//! `shapeshift sync` through the binary, against a real Postgres and a real Kafka broker: a
//! table seeded in chunks by its primary key while it changes, its changes followed from a
//! topic, ends as exactly the database's rows. Skipped unless `SS_POSTGRES_URL` and
//! `SS_KAFKA_BROKERS` name a server and a broker; a failure, not a skip, where
//! `SS_LIVE_REQUIRED` says they are there.
//!
//! The capture is played here, as Debezium would: from before the first seed chunk is read, each
//! change the test makes to the table goes to the topic as a Debezium envelope, its LSN rising.
#![cfg(all(feature = "kafka", feature = "postgres"))]

mod common;

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use common::SlotGuard;
use serde_json::{json, Value};
use shapeshift_kafka::{Client, Compression, Config, NewRecord};

fn servers() -> Option<(String, String)> {
    let pg = std::env::var("SS_POSTGRES_URL").ok();
    let kafka = std::env::var("SS_KAFKA_BROKERS").ok();
    match (pg, kafka) {
        (Some(p), Some(k)) => Some((p, k)),
        _ if std::env::var_os("SS_LIVE_REQUIRED").is_some() => {
            panic!("SS_POSTGRES_URL and SS_KAFKA_BROKERS are not both set, and SS_LIVE_REQUIRED says they are there")
        }
        _ => None,
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn text(o: &std::process::Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

/// The capture: the table's changes, as Debezium writes them, to the topic.
struct Capture {
    db: postgres::Client,
    kafka: Client,
    topic: String,
    table: String,
    lsn: i64,
}

/// A row as Debezium's JSON converter writes it with `decimal.handling.mode: string` (a
/// numeric as its text) and a timestamptz as ISO text: as the seed reads it.
const ROW: &str = "json_build_object('id', id, 'status', status, 'amount', amount::text, \
                   'updated_at', updated_at)";

impl Capture {
    fn emit(&mut self, op: &str, before: Value, after: Value) {
        self.lsn += 1;
        let env = json!({
            "op": op, "before": before, "after": after,
            "source": { "lsn": self.lsn, "ts_ms": now_ms(), "table": self.table },
        });
        self.kafka
            .produce(
                &self.topic,
                0,
                &[NewRecord {
                    timestamp_ms: now_ms(),
                    key: None,
                    value: Some(env.to_string().into_bytes()),
                    headers: Vec::new(),
                }],
                Compression::None,
            )
            .unwrap();
    }

    fn insert(&mut self, id: i64) {
        let sql = format!(
            "INSERT INTO {} VALUES ($1, 'new', $1::bigint * 0.25, now()) ON CONFLICT DO NOTHING RETURNING {ROW}",
            self.table
        );
        if let Some(r) = self.db.query_opt(&sql, &[&id]).unwrap() {
            self.emit("c", Value::Null, r.get(0));
        }
    }

    fn update(&mut self, id: i64, status: &str) {
        let sql = format!(
            "UPDATE {} SET status = $2, amount = amount + 1, updated_at = now() WHERE id = $1 RETURNING {ROW}",
            self.table
        );
        if let Some(r) = self.db.query_opt(&sql, &[&id, &status]).unwrap() {
            self.emit("u", json!({ "id": id }), r.get(0));
        }
    }

    fn delete(&mut self, id: i64) {
        let sql = format!("DELETE FROM {} WHERE id = $1 RETURNING id", self.table);
        if self.db.query_opt(&sql, &[&id]).unwrap().is_some() {
            self.emit("d", json!({ "id": id }), Value::Null);
        }
    }

    /// The database's rows, as the table should hold them.
    fn rows(&mut self) -> BTreeMap<i64, (String, String, i64)> {
        let sql = format!(
            "SELECT id, status, amount::text, (extract(epoch FROM updated_at) * 1000000)::bigint FROM {}",
            self.table
        );
        self.db
            .query(&sql, &[])
            .unwrap()
            .iter()
            .map(|r| (r.get::<_, i64>(0), (r.get(1), r.get(2), r.get(3))))
            .collect()
    }
}

/// The table's live rows, read through Arrow (to the microsecond).
fn table_rows(dir: &Path) -> BTreeMap<i64, (String, String, i64)> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Int64Type, TimestampMicrosecondType};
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
            let (ids, status, amount, at) =
                (col("id"), col("status"), col("amount"), col("updated_at"));
            for i in 0..b.num_rows() {
                let here = pos;
                pos += 1;
                if f.deleted_positions.binary_search(&here).is_ok() {
                    continue;
                }
                let id = ids.as_primitive::<Int64Type>().value(i);
                let row = (
                    status.as_string::<i32>().value(i).to_string(),
                    amount.as_string::<i32>().value(i).to_string(),
                    at.as_primitive::<TimestampMicrosecondType>().value(i),
                );
                assert!(out.insert(id, row).is_none(), "id {id} is live twice");
            }
        }
    }
    out
}

fn sync(spec: &Path, extra: &[&str]) -> Value {
    let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args(["sync", "--spec", spec.to_str().unwrap(), "--summary-json"])
        .args(extra)
        .output()
        .unwrap();
    assert!(o.status.success(), "{}", text(&o));
    serde_json::from_slice(&o.stdout).unwrap_or(Value::Null)
}

#[test]
fn a_table_seeded_while_it_changes_and_followed_ends_as_the_databases_rows() {
    let Some((pg_url, brokers)) = servers() else {
        return;
    };
    let tag = format!("{}_{}", std::process::id(), now_ms());
    let table = format!("ss_sync_orders_{tag}");
    let mut config: postgres::Config = pg_url.parse().unwrap();
    if let Ok(p) = std::env::var("SHAPESHIFT_POSTGRES_PASSWORD") {
        config.password(p);
    }
    let mut db = config.connect(postgres::NoTls).unwrap();
    db.batch_execute(&format!(
        "CREATE TABLE {table} (id bigint PRIMARY KEY, status text NOT NULL, \
         amount numeric(10, 2) NOT NULL, updated_at timestamptz NOT NULL);
         INSERT INTO {table} SELECT n, 'seeded', n * 0.25, now() FROM generate_series(1, 1000) n;"
    ))
    .unwrap();
    // The capture's slot, as Debezium would have one: a physical slot keeping WAL from here
    // (the capture is played by the test, so nothing reads it).
    let slot = format!("ss_sync_slot_{}", std::process::id());
    db.execute(
        "SELECT pg_create_physical_replication_slot($1, true)",
        &[&slot],
    )
    .unwrap();
    let _slot = SlotGuard(config.clone(), slot.clone());
    let kafka = Client::connect(Config::new(brokers.split(',').map(str::to_string))).unwrap();
    let topic = format!("pg.public.{table}");
    kafka.create_topic(&topic, 1, &[]).unwrap();
    // The capture runs from here, before the seed reads its first row.
    let mut cap = Capture {
        db,
        kafka,
        topic: topic.clone(),
        table: table.clone(),
        lsn: 100,
    };

    let dir = std::env::temp_dir().join(format!("ss-sync-{tag}"));
    std::fs::create_dir_all(&dir).unwrap();
    let out = dir.join("orders");
    let spec = dir.join("orders.yaml");
    std::fs::write(
        &spec,
        format!(
            "dataset: orders
source: {{ kafka: {{ brokers: [{brokers}], topic: {topic} }} }}
changes: {{ preset: debezium-postgres }}
sync:
  seed:
    postgres: {{ url: '{pg_url}', table: {table} }}
    chunk: 150
  slot: {{ name: {slot} }}
schema: strict
columns:
  - {{ name: id, type: int64 }}
  - {{ name: status, type: string }}
  - {{ name: amount, type: string }}
  - {{ name: updated_at, type: timestamp }}
output: {{ format: iceberg, path: {}, merge_on: [id] }}
",
            out.display()
        ),
    )
    .unwrap();

    // Steps, with the table changing between them: updates ahead of the seed and behind it,
    // deletes, inserts past the seed's end and into a deleted key, until the seed is done.
    let mut steps = 0;
    let mut states = Vec::new();
    let prom = dir.join("sync.prom");
    loop {
        let doc = sync(
            &spec,
            &[
                "--max-records",
                "40",
                "--metrics-file",
                prom.to_str().unwrap(),
            ],
        );
        steps += 1;
        if steps == 1 {
            let m = std::fs::read_to_string(&prom).unwrap();
            for line in [
                "shapeshift_sync_state{dataset=\"orders\",command=\"sync\",state=\"seeding\"} 1",
                "shapeshift_sync_seed_rows{dataset=\"orders\",command=\"sync\"} 150",
            ] {
                assert!(m.contains(line), "{line} in:\n{m}");
            }
            assert_eq!(doc["command"], "sync");
            assert_eq!(doc["sync"]["seed"]["rows"], 150);
            // Each step reads the capture's slot on the seed's server.
            let s = &doc["sync"]["slot"];
            assert_eq!(
                (&s["found"], &s["type"]),
                (&json!(true), &json!("physical")),
                "{doc}"
            );
            assert!(s["retained_bytes"].as_u64().is_some(), "{doc}");
            assert!(
                m.contains(
                    "shapeshift_sync_slot_retained_bytes{dataset=\"orders\",command=\"sync\"}"
                ),
                "the slot in the metrics file:\n{m}"
            );
        }
        if doc.is_object() {
            states.push(doc["sync"]["state"].as_str().unwrap_or("?").to_string());
        }
        // Step 4's feed is idle (nothing changed after step 3): its seed chunk still lands.
        if steps == 4 {
            assert_eq!(doc["command"], "sync", "{doc}");
            assert_eq!(doc["sync"]["seed"]["rows"], 150, "{doc}");
            assert_eq!(doc["rows"]["in"], 150, "{doc}");
        }
        let k = steps as i64;
        if k == 3 {
            continue;
        }
        cap.update(k * 97 % 1000 + 1, "paid");
        cap.update(k * 31 % 1000 + 1, "shipped");
        cap.delete(k * 53 % 1000 + 1);
        cap.insert(1000 + k);
        cap.insert(k * 53 % 1000 + 1);
        cap.update(1000 + k - 1, "paid");
        // Ahead of the seed, gone for good: the seed must not bring it back.
        cap.delete(1000 - 2 * k);
        if states.last().is_some_and(|s| s != "seeding") || steps > 40 {
            break;
        }
    }
    assert!(steps > 6, "the seed took {steps} steps at 150 rows a chunk");
    assert_eq!(states[0], "seeding");
    // The changes stop; the feed drains.
    for _ in 0..40 {
        let doc = sync(&spec, &[]);
        if doc.is_null() || doc["sync"]["state"] == "level" {
            break;
        }
    }
    // A step with nothing new commits nothing, and says so as a sync step.
    let idle = sync(&spec, &[]);
    assert_eq!(
        (
            &idle["command"],
            &idle["sync"]["state"],
            &idle["sync"]["seed"]["remaining"]
        ),
        (&json!("sync"), &json!("level"), &json!(false)),
        "{idle}"
    );
    // The merges' deletes, as the table's snapshot counts them: some, well short of the default
    // 1,000,000 that makes a compaction due.
    let deletes = idle["sync"]["deletes_since_compaction"]
        .as_u64()
        .unwrap_or_else(|| panic!("counted: {idle}"));
    assert!(deletes > 0, "{idle}");
    assert_eq!(idle["sync"]["compaction_due"], false, "{idle}");
    let want = cap.rows();
    let got = table_rows(&out);
    let missing: Vec<_> = want
        .keys()
        .filter(|k| !got.contains_key(k))
        .take(5)
        .collect();
    let extra: Vec<_> = got
        .keys()
        .filter(|k| !want.contains_key(k))
        .take(5)
        .collect();
    let differ: Vec<_> = want
        .iter()
        .filter(|(k, v)| got.get(k).is_some_and(|g| g != *v))
        .take(5)
        .collect();
    assert!(
        missing.is_empty() && extra.is_empty() && differ.is_empty(),
        "{} rows in the database, {} in the table; missing {missing:?}, extra {extra:?}, \
         differing {differ:?}",
        want.len(),
        got.len()
    );

    // A compaction rewrites the deletes away and keeps what the sync records: the next step
    // counts none, stays level, and the table still holds the database's rows.
    let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args(["compact", out.to_str().unwrap(), "--summary-json"])
        .output()
        .unwrap();
    assert!(o.status.success(), "{}", text(&o));
    let compacted: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(
        compacted["position_deletes_applied"], deletes,
        "{compacted}"
    );
    let after = sync(&spec, &[]);
    assert_eq!(
        (
            &after["sync"]["state"],
            &after["sync"]["deletes_since_compaction"],
            &after["sync"]["compaction_due"]
        ),
        (&json!("level"), &json!(0), &json!(false)),
        "{after}"
    );
    assert_eq!(table_rows(&out), got, "a compaction changes no row");

    // `sync verify`: the table against the database, row by row. The test's capture writes the
    // topic itself, so its slot confirms nothing: settled by a duration, then by the table at
    // the topic's end. By position it refuses, saying why.
    let verify = |extra: &[&str]| {
        let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
            .args([
                "sync",
                "verify",
                "--spec",
                spec.to_str().unwrap(),
                "--summary-json",
            ])
            .args(extra)
            .output()
            .unwrap();
        (
            o.status.code().unwrap_or(-1),
            serde_json::from_slice::<Value>(&o.stdout).unwrap_or(Value::Null),
            text(&o),
        )
    };
    let (code, doc, err) = verify(&["--settle", "1s", "--settle-timeout", "2m"]);
    assert_eq!(code, 0, "{doc} {err}");
    assert_eq!(
        (&doc["settled_by"], &doc["compared"]),
        (&json!("time"), &json!(want.len())),
        "{doc}"
    );
    let (code, _, err) = verify(&["--settle", "position"]);
    assert_eq!(code, 2, "{err}");
    assert!(err.contains("confirms no position"), "{err}");

    // `sync status` says what the table records.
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
    assert!(o.status.success(), "{}", text(&o));
    let status: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(status["state"], "level", "{status}");
    assert_eq!(status["seed"]["remaining"], false);
    assert!(status["seed"]["rows"].as_u64().unwrap() >= 1000);

    // And `shape` on a spec with `sync:` says to use `sync`.
    let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args(["shape", "--spec", spec.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!o.status.success());
    assert!(
        text(&o).contains("runs with `shapeshift sync"),
        "{}",
        text(&o)
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A resync: a synced table whose source changed past its feed (a hole: changes made with the
/// capture not running) is rebuilt beside itself by `sync --into` while both go on changing,
/// adopted in one snapshot by `sync adopt`, and followed on from there: it ends as exactly the
/// database's rows again, which the table with its hole no longer did.
#[test]
fn a_table_with_a_hole_is_rebuilt_beside_itself_and_adopted() {
    let Some((pg_url, brokers)) = servers() else {
        return;
    };
    let tag = format!("resync_{}_{}", std::process::id(), now_ms());
    let table = format!("ss_sync_orders_{tag}");
    let mut config: postgres::Config = pg_url.parse().unwrap();
    if let Ok(p) = std::env::var("SHAPESHIFT_POSTGRES_PASSWORD") {
        config.password(p);
    }
    let mut db = config.connect(postgres::NoTls).unwrap();
    db.batch_execute(&format!(
        "CREATE TABLE {table} (id bigint PRIMARY KEY, status text NOT NULL, \
         amount numeric(10, 2) NOT NULL, updated_at timestamptz NOT NULL);
         INSERT INTO {table} SELECT n, 'seeded', n * 0.25, now() FROM generate_series(1, 400) n;"
    ))
    .unwrap();
    let kafka = Client::connect(Config::new(brokers.split(',').map(str::to_string))).unwrap();
    let topic = format!("pg.public.{table}");
    kafka.create_topic(&topic, 1, &[]).unwrap();
    let mut cap = Capture {
        db,
        kafka,
        topic: topic.clone(),
        table: table.clone(),
        lsn: 100,
    };
    let dir = std::env::temp_dir().join(format!("ss-sync-{tag}"));
    std::fs::create_dir_all(&dir).unwrap();
    let out = dir.join("orders");
    let spec = dir.join("orders.yaml");
    std::fs::write(
        &spec,
        format!(
            "dataset: orders
source: {{ kafka: {{ brokers: [{brokers}], topic: {topic} }} }}
changes: {{ preset: debezium-postgres }}
sync:
  seed:
    postgres: {{ url: '{pg_url}', table: {table} }}
    chunk: 150
schema: strict
columns:
  - {{ name: id, type: int64 }}
  - {{ name: status, type: string }}
  - {{ name: amount, type: string }}
  - {{ name: updated_at, type: timestamp }}
output: {{ format: iceberg, path: {}, merge_on: [id] }}
",
            out.display()
        ),
    )
    .unwrap();
    // Steps of `extra`'s table until it is level; with `beside`, a step of the table itself
    // after each, as a table's steps go on while it is rebuilt.
    let until_level = |extra: &[&str], beside: bool, cap: &mut Capture, k0: i64| {
        for k in k0..k0 + 20 {
            let doc = sync(&spec, extra);
            if beside {
                sync(&spec, &[]);
            }
            if doc["sync"]["state"] == "level" {
                return;
            }
            cap.update(k * 37 % 400 + 1, "settled");
            cap.delete(k * 41 % 400 + 1);
            cap.insert(400 + k);
        }
        panic!("never level");
    };

    // Synced, and level.
    until_level(&[], false, &mut cap, 1);
    sync(&spec, &[]);
    assert_eq!(table_rows(&out), cap.rows(), "level before the hole");

    // The hole: changes the capture never sends (as a failover that lost them would leave).
    cap.db
        .batch_execute(&format!(
            "UPDATE {table} SET status = 'lost' WHERE id % 7 = 0;
             DELETE FROM {table} WHERE id % 11 = 0;"
        ))
        .unwrap();
    sync(&spec, &[]);
    assert_ne!(table_rows(&out), cap.rows(), "the table has the hole");

    // The rebuild, beside it, while the source goes on changing and the table's own steps go
    // on too.
    let rebuild = out.join("resync").join("r1");
    let into = ["--into", rebuild.to_str().unwrap()];
    until_level(&into, true, &mut cap, 100);
    sync(&spec, &[]);
    let before = table_rows(&out);
    assert_ne!(
        before,
        cap.rows(),
        "the table keeps its hole until the adoption"
    );

    let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args(["sync", "adopt", "--spec", spec.to_str().unwrap()])
        .args(["--from", rebuild.to_str().unwrap(), "--summary-json"])
        .output()
        .unwrap();
    assert!(o.status.success(), "{}", text(&o));

    // Followed on from the rebuild's position: exactly the database's rows.
    cap.update(3, "after");
    cap.insert(999);
    sync(&spec, &[]);
    sync(&spec, &[]);
    assert_eq!(
        table_rows(&out),
        cap.rows(),
        "level again after the adoption"
    );
    let _ = cap.db.batch_execute(&format!("DROP TABLE {table}"));
    let _ = std::fs::remove_dir_all(&dir);
}
