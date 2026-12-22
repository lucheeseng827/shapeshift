//! `shapeshift sync` seeding from MySQL (`sync.seed.mysql`), against a real server: a table
//! seeded in chunks by its primary key while it changes, its changes followed from a log as a
//! connector seals them, ends as exactly the database's rows. Skipped unless `SS_MYSQL_URL` names
//! a server (its password in `SHAPESHIFT_MYSQL_PASSWORD`); a failure, not a skip, where
//! `SS_LIVE_REQUIRED` says it is there.
//!
//! The capture is played here, as Debezium for MySQL posting to a connector would: from before
//! the first seed chunk is read, each change the test makes to the table is sealed into the log
//! as a Debezium envelope, its binlog position rising.
#![cfg(all(feature = "log", feature = "mysql"))]

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use mysql::prelude::Queryable;
use serde_json::{json, Value};
use shapeshift_source_log::Log;
use shapeshift_source_mysql::mysql;

fn server() -> Option<String> {
    match std::env::var("SS_MYSQL_URL") {
        Ok(u) => Some(u),
        _ if std::env::var_os("SS_LIVE_REQUIRED").is_some() => {
            panic!("SS_MYSQL_URL is not set, and SS_LIVE_REQUIRED says it is there")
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

/// A row as Debezium's JSON converter writes it with `decimal.handling.mode: string` and its
/// time as ISO text (UTC): as the seed reads it.
const ROW: &str = "JSON_OBJECT('id', id, 'status', status, 'amount', CAST(amount AS CHAR), \
                   'updated_at', DATE_FORMAT(updated_at, '%Y-%m-%dT%H:%i:%s.%fZ'))";

/// The capture: the table's changes, as Debezium for MySQL writes them, sealed into the log.
struct Capture {
    db: mysql::Conn,
    log: Log,
    table: String,
    pos: i64,
    /// Changes posted and not sealed yet (a connector's spool).
    spool: Vec<Value>,
    /// The test's directory: the log, the spec, the table.
    dir: std::path::PathBuf,
    /// The source server whose transactions the capture's changes name (`source.gtid`): not the
    /// test's server, and new to each run, so the test's server holds none of them until the
    /// test gives it one (a seed from it as a replica waits until then).
    source_uuid: String,
    /// The test set the server's `read_only` on (from off) and has not set it back: one of the
    /// two cases its end touches the server's settings.
    read_only_set: bool,
    /// The other: it set this variable off (from on), and has not set it back:
    /// `replica_preserve_commit_order`, or `slave_preserve_commit_order` before MySQL 8.0.26.
    preserve_unset: Option<String>,
}

/// The test's table and directory go, and the server's `read_only` back off if the test set it
/// on, however the test ends.
impl Drop for Capture {
    fn drop(&mut self) {
        if self.read_only_set {
            if let Err(e) = self.db.query_drop("SET GLOBAL read_only = OFF") {
                eprintln!("could not set the server's read_only back off: {e}");
            }
        }
        if let Some(var) = self.preserve_unset.take() {
            if let Err(e) = self.db.query_drop(format!("SET GLOBAL {var} = ON")) {
                eprintln!("could not set the server's {var} back on: {e}");
            }
        }
        let _ = self
            .db
            .query_drop(format!("DROP TABLE IF EXISTS {}", self.table));
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Capture {
    fn emit(&mut self, op: &str, before: Value, after: Value) {
        self.pos += 100;
        self.spool.push(json!({
            "op": op, "before": before, "after": after,
            "source": {
                "file": "mysql-bin.000003", "pos": self.pos, "row": 0, "ts_ms": now_ms(),
                "db": "ssdb", "table": self.table,
                // A transaction of a source server the test's never ran, as a capture with
                // `gtid_mode` ON writes it.
                "gtid": format!("{}:{}", self.source_uuid, (self.pos / 100).max(1)),
            },
        }));
    }

    /// The spool sealed into the log as its next segment, as a connector's flush does.
    fn seal(&mut self) {
        if self.spool.is_empty() {
            return;
        }
        let spool = self.log.dir().join("spool.jsonl");
        let text: String = self.spool.drain(..).map(|r| format!("{r}\n")).collect();
        std::fs::write(&spool, text).unwrap();
        self.log.seal(&spool).unwrap().unwrap();
    }

    fn row(&mut self, id: i64) -> Option<Value> {
        let r: Option<String> = self
            .db
            .exec_first(
                format!("SELECT {ROW} FROM {} WHERE id = ?", self.table),
                (id,),
            )
            .unwrap();
        r.map(|t| serde_json::from_str(&t).unwrap())
    }

    fn insert(&mut self, id: i64) {
        let n = self
            .db
            .exec_iter(
                format!(
                    "INSERT IGNORE INTO {} VALUES (?, 'new', ? * 0.25, NOW(6))",
                    self.table
                ),
                (id, id),
            )
            .unwrap()
            .affected_rows();
        if n > 0 {
            let after = self.row(id).unwrap();
            self.emit("c", Value::Null, after);
        }
    }

    fn update(&mut self, id: i64, status: &str) {
        let n = self
            .db
            .exec_iter(
                format!(
                    "UPDATE {} SET status = ?, amount = amount + 1, updated_at = NOW(6) WHERE id = ?",
                    self.table
                ),
                (status, id),
            )
            .unwrap()
            .affected_rows();
        if n > 0 {
            let after = self.row(id).unwrap();
            self.emit("u", json!({ "id": id }), after);
        }
    }

    fn delete(&mut self, id: i64) {
        let n = self
            .db
            .exec_iter(format!("DELETE FROM {} WHERE id = ?", self.table), (id,))
            .unwrap()
            .affected_rows();
        if n > 0 {
            self.emit("d", json!({ "id": id }), Value::Null);
        }
    }

    /// The database's rows, as the table should hold them: the time in microseconds, UTC.
    fn rows(&mut self) -> BTreeMap<i64, (String, String, i64)> {
        self.db
            .query_map(
                format!(
                    "SELECT id, status, CAST(amount AS CHAR), \
                     CAST(UNIX_TIMESTAMP(updated_at) * 1000000 AS SIGNED) FROM {}",
                    self.table
                ),
                |(id, status, amount, at): (i64, String, String, i64)| (id, (status, amount, at)),
            )
            .unwrap()
            .into_iter()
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
    serde_json::from_slice(&o.stdout).unwrap_or_else(|e| panic!("{e}: {}", text(&o)))
}

/// A seed from MySQL, chunk by chunk while the table changes, followed from a log of its
/// changes to the database's rows: updates ahead of the seed and behind it, deletes, inserts
/// past its end and into a deleted key.
///
/// Where the server has `gtid_mode` ON and the test may change its globals, each run leaves
/// something on it: one more source UUID in its `gtid_executed` (the capture's, new to each run),
/// and one empty transaction in its binary log. Run it against a server kept for tests.
#[test]
fn a_table_seeded_from_mysql_while_it_changes_follows_its_changes_to_its_rows() {
    let Some(url) = server() else { return };
    let tag = format!("{}_{}", std::process::id(), now_ms());
    let table = format!("ss_syncmy_orders_{tag}");
    let opts = mysql::OptsBuilder::from_opts(mysql::Opts::from_url(&url).unwrap())
        .pass(std::env::var("SHAPESHIFT_MYSQL_PASSWORD").ok())
        .prefer_socket(false);
    let mut db = mysql::Conn::new(opts).unwrap();
    // Times as UTC, as the seed reads them.
    db.query_drop("SET time_zone = '+00:00'").unwrap();
    // The spec holds the server's URL: the directory is the owner's alone.
    let dir = std::env::temp_dir().join(format!("ss-syncmy-{tag}"));
    let _ = std::fs::remove_dir_all(&dir);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
    }
    #[cfg(not(unix))]
    std::fs::create_dir(&dir).unwrap();
    let log = Log::create(dir.join("log")).unwrap();
    let read_only_was: i64 = db
        .query_first("SELECT @@global.read_only")
        .unwrap()
        .unwrap_or(0);
    let mut cap = Capture {
        db,
        log,
        table: table.clone(),
        pos: 4,
        spool: Vec::new(),
        dir: dir.clone(),
        source_uuid: uuid::Uuid::new_v4().to_string(),
        read_only_set: false,
        preserve_unset: None,
    };
    cap.db
        .query_drop(format!(
            "CREATE TABLE {table} (id BIGINT PRIMARY KEY, status VARCHAR(16) NOT NULL, \
             amount DECIMAL(10, 2) NOT NULL, updated_at DATETIME(6) NOT NULL)"
        ))
        .unwrap();
    cap.db
        .query_drop(format!(
            "INSERT INTO {table} WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n \
             WHERE i < 1000) SELECT i, 'seeded', i * 0.25, NOW(6) FROM n"
        ))
        .unwrap();
    let out = dir.join("orders");
    let spec = dir.join("orders.yaml");
    std::fs::write(
        &spec,
        format!(
            "dataset: orders
source: {{ log: {{ path: {} }} }}
changes: {{ preset: debezium-mysql }}
sync:
  seed:
    mysql: {{ url: '{url}', table: {table} }}
    chunk: 150
schema: strict
columns:
  - {{ name: id, type: int64 }}
  - {{ name: status, type: string }}
  - {{ name: amount, type: string }}
  - {{ name: updated_at, type: timestamp }}
output: {{ format: iceberg, path: {}, merge_on: [id] }}
",
            cap.log.dir().display(),
            out.display()
        ),
    )
    .unwrap();

    // A server that looks like a replica (`read_only` on, as a replica is set to be): the step
    // reads no chunk and says why, without `sync.seed.from_replica`, and follows its feed. Only
    // where the server is this run's alone (`SS_MYSQL_ALLOW_GLOBAL_CHANGES`: `read_only` is the
    // server's, felt by every session on it, and a test killed before it sets it back leaves it
    // so), and not read-only already.
    let globals = std::env::var_os("SS_MYSQL_ALLOW_GLOBAL_CHANGES").is_some();
    // The rows a step read from the server as a replica, ahead of the steps below.
    let mut seeded_before = 0;
    if globals && read_only_was == 0 {
        cap.db.query_drop("SET GLOBAL read_only = ON").unwrap();
        cap.read_only_set = true;
        cap.update(500, "held");
        cap.seal();
        // No change read yet, so nothing says where the capture started: it waits for one.
        let held = sync(&spec, &[]);
        assert_eq!(held["sync"]["seed"]["rows"], 0, "{held}");
        assert_eq!(held["sync"]["state"], "seeding", "{held}");
        let waiting = held["sync"]["seed"]["waiting"].as_str().unwrap_or_default();
        assert!(waiting.contains("looks like a replica"), "{held}");
        assert!(waiting.contains("`read_only` is on"), "{held}");
        assert!(waiting.contains("no change with a GTID"), "{held}");
        // That step read the change, and recorded its GTID: the replica has not applied it (its
        // source's transactions through it), so the seed waits still, saying through what.
        let held = sync(&spec, &[]);
        assert_eq!(held["sync"]["seed"]["rows"], 0, "{held}");
        let waiting = held["sync"]["seed"]["waiting"].as_str().unwrap_or_default();
        assert!(waiting.contains("has not applied"), "{held}");
        let through = format!("{}:1-1", cap.source_uuid);
        assert!(waiting.contains(&through), "{held}");
        // A replica that applies in parallel without keeping its source's order: holding that
        // set would say nothing of an earlier transaction of another tag, so it waits, saying
        // why. (Set on a server with no replication running, as the variable asks.)
        // Read under the names of MySQL 8.0.26 on, then those before (`slave_…`), as the
        // engine reads them; a server with neither does not try this leg.
        let applier = ["replica", "slave"].into_iter().find_map(|p| {
            let read: Option<(i64, i64)> = cap
                .db
                .query_first(format!(
                    "SELECT @@global.{p}_parallel_workers, @@global.{p}_preserve_commit_order"
                ))
                .ok()
                .flatten();
            read.map(|(workers, preserve)| {
                (format!("{p}_preserve_commit_order"), workers, preserve)
            })
        });
        match applier {
            Some((var, workers, 1)) if workers > 1 => {
                cap.db
                    .query_drop(format!("SET GLOBAL {var} = OFF"))
                    .unwrap();
                cap.preserve_unset = Some(var.clone());
                let held = sync(&spec, &[]);
                cap.db.query_drop(format!("SET GLOBAL {var} = ON")).unwrap();
                cap.preserve_unset = None;
                assert_eq!(held["sync"]["seed"]["rows"], 0, "{held}");
                let waiting = held["sync"]["seed"]["waiting"].as_str().unwrap_or_default();
                assert!(
                    waiting.contains("without keeping its source's commit order"),
                    "{held}"
                );
                assert!(waiting.contains(&format!("`{var}` OFF")), "{held}");
            }
            Some((_, workers, preserve)) => eprintln!(
                "the replica out of order is not tried: the server has one applier ({workers}), \
                 or does not preserve the order already ({preserve})"
            ),
            None => eprintln!(
                "the replica out of order is not tried: the server's applier settings cannot be \
                 read (as `replica_…` or `slave_…`)"
            ),
        }
        // The server given the capture's source's transaction (its GTID, committed empty, as
        // a replica applies one it filters out), the replica has applied where the capture
        // started: the step reads a chunk from it, read-only as it is. With `gtid_mode` ON
        // only, and the GTID stays in the server's `gtid_executed` (a new source each run).
        let gtid_mode: String = cap
            .db
            .query_first("SELECT @@global.gtid_mode")
            .unwrap()
            .unwrap();
        if gtid_mode == "ON" {
            cap.db
                .query_drop(format!("SET GTID_NEXT = '{}:1'", cap.source_uuid))
                .unwrap();
            cap.db.query_drop("BEGIN").unwrap();
            cap.db.query_drop("COMMIT").unwrap();
            cap.db.query_drop("SET GTID_NEXT = 'AUTOMATIC'").unwrap();
            let read = sync(&spec, &[]);
            assert_eq!(read["sync"]["seed"]["rows"], 150, "{read}");
            assert_eq!(read["sync"]["seed"]["rows_total"], 150, "{read}");
            assert!(read["sync"]["seed"]["waiting"].is_null(), "{read}");
            seeded_before = 150;
        } else {
            eprintln!(
                "the replica that has applied where the capture started is not tried: the \
                 server's gtid_mode is {gtid_mode}, not ON"
            );
        }
        cap.db.query_drop("SET GLOBAL read_only = OFF").unwrap();
        cap.read_only_set = false;
    } else {
        eprintln!(
            "the step held off a replica is not tried: the server is read-only already, or \
             SS_MYSQL_ALLOW_GLOBAL_CHANGES does not say it is this run's alone"
        );
    }

    let mut steps = 0;
    let mut states = Vec::new();
    loop {
        let doc = sync(&spec, &["--max-records", "40"]);
        steps += 1;
        if steps == 1 {
            assert_eq!(doc["sync"]["seed"]["rows"], 150, "{doc}");
            assert_eq!(
                doc["sync"]["seed"]["rows_total"],
                seeded_before + 150,
                "{doc}"
            );
        }
        states.push(doc["sync"]["state"].as_str().unwrap_or("?").to_string());
        let k = steps as i64;
        cap.update(k * 97 % 1000 + 1, "closed");
        cap.update(k * 31 % 1000 + 1, "shipped");
        cap.delete(k * 53 % 1000 + 1);
        cap.insert(1000 + k);
        cap.insert(k * 53 % 1000 + 1);
        cap.update(1000 + k - 1, "closed");
        // Ahead of the seed, gone for good: the seed must not bring it back.
        cap.delete(1000 - 2 * k);
        cap.seal();
        if states.last().is_some_and(|s| s != "seeding") || steps > 40 {
            break;
        }
    }
    // (A chunk read from the server as a replica, above, is one of them.)
    let steps = steps + seeded_before / 150;
    assert!(steps > 6, "the seed took {steps} steps at 150 rows a chunk");
    assert_eq!(states[0], "seeding");
    let level = (0..40).any(|_| sync(&spec, &[])["sync"]["state"] == "level");
    assert!(level, "the log never drained to `level`");
    let idle = sync(&spec, &[]);
    assert_eq!(
        (&idle["sync"]["state"], &idle["sync"]["seed"]["remaining"]),
        (&json!("level"), &json!(false)),
        "{idle}"
    );
    let want = cap.rows();
    assert_eq!(table_rows(&out), want, "the table is the database's rows");

    // `sync status` names the MySQL table the seed read.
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
    assert_eq!(status["seed"]["of"]["system"], "mysql", "{status}");
    // `sync verify`: the table against the database, key by key. Level, nothing is found.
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
    let (code, doc, err) = verify(&["--settle", "none"]);
    assert_eq!(code, 0, "{doc} {err}");
    assert_eq!(
        (
            &doc["ok"],
            &doc["settled_by"],
            &doc["compared"],
            &doc["whole"]
        ),
        (
            &json!(true),
            &json!("none"),
            &json!(want.len()),
            &json!(true)
        ),
        "{doc}"
    );
    // No slot to settle by: by position, or unsaid, refused, naming a duration.
    for refused in [&["--settle", "position"][..], &[][..]] {
        let (code, _, err) = verify(refused);
        assert_ne!(code, 0, "{err}");
        assert!(err.contains("--settle 2m"), "{err}");
    }

    // The database changed behind the feed (no change posted for any of it): a row updated,
    // one deleted, one inserted. Each is found, read again by its key, and confirmed.
    let (changed, gone, added) = (11i64, 12i64, 5_000i64);
    cap.db
        .exec_drop(
            format!("UPDATE {table} SET status = 'behind-the-feed' WHERE id = ?"),
            (changed,),
        )
        .unwrap();
    cap.db
        .exec_drop(format!("DELETE FROM {table} WHERE id = ?"), (gone,))
        .unwrap();
    cap.db
        .exec_drop(
            format!(
                "INSERT INTO {table} (id, status, amount, updated_at) \
                 VALUES (?, 'unseen', 1.00, NOW(6))"
            ),
            (added,),
        )
        .unwrap();
    let (code, doc, err) = verify(&["--settle", "none"]);
    assert_eq!(code, 1, "{doc} {err}");
    assert_eq!(
        (
            &doc["ok"],
            &doc["confirmed"],
            &doc["differ"]["keys"],
            &doc["extra"]["keys"],
            &doc["missing"]["keys"],
        ),
        (
            &json!(false),
            &json!(true),
            &json!([changed.to_string()]),
            &json!([gone.to_string()]),
            &json!([added.to_string()]),
        ),
        "{doc}"
    );
    // The extra row's key went to the source for the second read; no flag asked to hide it.
    assert_eq!(doc["extra_keys_sent"], 1, "{doc}");
    assert!(!err.contains("--no-keys"), "{err}");
    // Keys left out, for a key that is personal data: the counts alone.
    let (_, doc, err) = verify(&["--settle", "none", "--no-keys"]);
    assert_eq!(doc["differ"], json!({ "count": 1 }), "{doc}");
    // The extra row's key is still sent to the source for the second read: warned of.
    assert_eq!(doc["extra"], json!({ "count": 1 }), "{doc}");
    assert!(err.contains("to confirm 1 extra key(s)"), "{err}");
    assert_eq!(doc["extra_keys_sent"], 1, "{doc}");
    // A key range, as the server orders the key: only what is in it is found.
    let found = |doc: &Value| {
        (
            doc["differ"]["keys"].clone(),
            doc["extra"]["keys"].clone(),
            doc["missing"]["keys"].clone(),
        )
    };
    let (code, doc, err) = verify(&["--settle", "none", "--from", "12", "--to", "5000"]);
    assert_eq!(code, 1, "{doc} {err}");
    assert_eq!(found(&doc), (json!([]), json!(["12"]), json!([])), "{doc}");
    let (code, doc, err) = verify(&["--settle", "none", "--to", "12"]);
    assert_eq!(code, 1, "{doc} {err}");
    assert_eq!(found(&doc), (json!(["11"]), json!([]), json!([])), "{doc}");
    let (code, doc, err) = verify(&["--settle", "none", "--from", "5000"]);
    assert_eq!(code, 1, "{doc} {err}");
    assert_eq!(
        found(&doc),
        (json!([]), json!([]), json!(["5000"])),
        "{doc}"
    );
}
