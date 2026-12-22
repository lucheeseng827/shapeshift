//! `shapeshift sync` following a log (`source.log`) rather than a topic, against a real
//! Postgres: a table seeded in chunks by its primary key while it changes, its changes followed
//! from a log as a console's connector seals them, ends as exactly the database's rows; and a
//! table with a hole is rebuilt beside itself from the log's head, never pruning what the table
//! has not read, and adopted. Skipped unless `SS_POSTGRES_URL` names a server; a failure, not a
//! skip, where `SS_LIVE_REQUIRED` says it is there.
//!
//! The capture is played here, as Debezium posting to a connector would: from before the first
//! seed chunk is read, each change the test makes to the table is sealed into the log as a
//! Debezium envelope, its LSN rising.
#![cfg(all(feature = "log", feature = "postgres"))]

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};
use shapeshift_source_log::Log;

fn server() -> Option<String> {
    match std::env::var("SS_POSTGRES_URL") {
        Ok(p) => Some(p),
        _ if std::env::var_os("SS_LIVE_REQUIRED").is_some() => {
            panic!("SS_POSTGRES_URL is not set, and SS_LIVE_REQUIRED says it is there")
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

/// The capture: the table's changes, as Debezium writes them, sealed into the log.
struct Capture {
    db: postgres::Client,
    log: Log,
    table: String,
    lsn: i64,
    /// Changes posted and not sealed yet (a connector's spool).
    spool: Vec<Value>,
    /// The test's directory: the log, the spec, the table.
    dir: std::path::PathBuf,
}

/// The test's table and directory go however the test ends.
impl Drop for Capture {
    fn drop(&mut self) {
        let _ = self
            .db
            .batch_execute(&format!("DROP TABLE IF EXISTS {}", self.table));
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// A row as Debezium's JSON converter writes it with `decimal.handling.mode: string` (a
/// numeric as its text) and a timestamptz as ISO text: as the seed reads it.
const ROW: &str = "json_build_object('id', id, 'status', status, 'amount', amount::text, \
                   'updated_at', updated_at)";

impl Capture {
    fn emit(&mut self, op: &str, before: Value, after: Value) {
        self.lsn += 1;
        self.spool.push(json!({
            "op": op, "before": before, "after": after,
            "source": { "lsn": self.lsn, "ts_ms": now_ms(), "table": self.table },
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

/// The log position the table's current state records (`shapeshift.source.log`).
fn position(dir: &Path) -> Value {
    let meta = shapeshift_iceberg::table_metadata_local(dir)
        .unwrap()
        .expect("a table");
    shapeshift_iceberg::table_source_position(&meta, "log")
        .unwrap()
        .expect("a position")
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

/// A table of `rows` rows in Postgres, a log its capture seals into (made before the first
/// step, as a connector's is), and a spec that seeds from the one and follows the other.
fn setup(name: &str, rows: i64, retain: &str) -> (Capture, std::path::PathBuf, std::path::PathBuf) {
    setup_to(name, rows, retain, false)
}

/// [`setup`], the spec's table at its directory's `file://` URL (an object store's) when `store`.
fn setup_to(
    name: &str,
    rows: i64,
    retain: &str,
    store: bool,
) -> (Capture, std::path::PathBuf, std::path::PathBuf) {
    let pg_url = server().expect("checked");
    let tag = format!("{name}_{}_{}", std::process::id(), now_ms());
    let table = format!("ss_synclog_orders_{tag}");
    let mut config: postgres::Config = pg_url.parse().unwrap();
    if let Ok(p) = std::env::var("SHAPESHIFT_POSTGRES_PASSWORD") {
        config.password(p);
    }
    let db = config.connect(postgres::NoTls).unwrap();
    // The spec holds the server's URL: the directory is the owner's alone.
    let dir = std::env::temp_dir().join(format!("ss-synclog-{tag}"));
    let _ = std::fs::remove_dir_all(&dir);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
    }
    #[cfg(not(unix))]
    std::fs::create_dir(&dir).unwrap();
    let log = Log::create(dir.join("log")).unwrap_or_else(|e| {
        let _ = std::fs::remove_dir_all(&dir);
        panic!("{e}")
    });
    // Held before the table is made: however setup ends, the table and directory go.
    let mut cap = Capture {
        db,
        log,
        table,
        lsn: 100,
        spool: Vec::new(),
        dir,
    };
    let (table, dir) = (cap.table.clone(), cap.dir.clone());
    cap.db
        .batch_execute(&format!(
            "CREATE TABLE {table} (id bigint PRIMARY KEY, status text NOT NULL, \
             amount numeric(10, 2) NOT NULL, updated_at timestamptz NOT NULL);
             INSERT INTO {table} SELECT n, 'seeded', n * 0.25, now() FROM generate_series(1, {rows}) n;"
        ))
        .unwrap();
    let out = dir.join("orders");
    let spec = dir.join("orders.yaml");
    std::fs::write(
        &spec,
        format!(
            "dataset: orders
source: {{ log: {{ path: {}{retain} }} }}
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
output: {{ format: iceberg, path: '{}', merge_on: [id] }}
",
            cap.log.dir().display(),
            if store {
                format!("file://{}", out.display())
            } else {
                out.display().to_string()
            }
        ),
    )
    .unwrap();
    (cap, spec, out)
}

#[test]
fn a_table_seeded_while_it_changes_follows_a_log_to_the_databases_rows() {
    if server().is_none() {
        return;
    }
    let (mut cap, spec, out) = setup("follow", 1000, "");
    // Steps, with the table changing between them and each step's changes sealed: updates
    // ahead of the seed and behind it, deletes, inserts past the seed's end and into a deleted
    // key, until the seed is done.
    let mut steps = 0;
    let mut states = Vec::new();
    // A step's seed reads its database over the network, and is held to `--source-hosts` (the
    // log, on this machine's disk, is not): a server not listed is refused, one listed read.
    let mut extra = vec!["--max-records".to_string(), "40".to_string()];
    let pg: postgres::Config = server().expect("checked").parse().unwrap();
    if let Some(postgres::config::Host::Tcp(host)) = pg.get_hosts().first() {
        let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
            .args(["sync", "--spec", spec.to_str().unwrap()])
            .args(["--source-hosts", "192.0.2.1"])
            .output()
            .unwrap();
        assert!(!o.status.success(), "{}", text(&o));
        assert!(text(&o).contains("may not reach"), "{}", text(&o));
        extra.extend(["--source-hosts".to_string(), host.clone()]);
    }
    let extra: Vec<&str> = extra.iter().map(String::as_str).collect();
    loop {
        let doc = sync(&spec, &extra);
        steps += 1;
        if steps == 1 {
            assert_eq!(doc["sync"]["seed"]["rows"], 150, "{doc}");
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
    assert!(steps > 6, "the seed took {steps} steps at 150 rows a chunk");
    assert_eq!(states[0], "seeding");
    // The changes stop; the log drains.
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

    // A summary that counts delete files but not equality deletes (another engine's): in a
    // text report as in a JSON one, the step says the count may leave some out.
    let hint = std::fs::read_to_string(out.join("metadata/version-hint.text")).unwrap();
    let current = out.join(format!("metadata/v{}.metadata.json", hint.trim()));
    let kept = std::fs::read_to_string(&current).unwrap();
    let mut meta: Value = serde_json::from_str(&kept).unwrap();
    let id = meta["current-snapshot-id"].clone();
    let snapshot = meta["snapshots"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|s| s["snapshot-id"] == id)
        .expect("the current snapshot");
    let summary = snapshot["summary"].as_object_mut().unwrap();
    summary.remove("total-equality-deletes");
    summary.insert("total-delete-files".into(), json!("3"));
    std::fs::write(&current, meta.to_string()).unwrap();
    let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args(["sync", "--spec", spec.to_str().unwrap()])
        .output()
        .unwrap();
    std::fs::write(&current, &kept).unwrap();
    assert!(o.status.success(), "{}", text(&o));
    assert!(
        String::from_utf8_lossy(&o.stdout).contains("nothing new"),
        "{}",
        text(&o)
    );
    assert!(
        String::from_utf8_lossy(&o.stderr).contains("any of its 3 delete files"),
        "{}",
        text(&o)
    );

    // `sync status`: the table's position is a position in the log, at its head.
    let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args(["sync", "status", "--spec", spec.to_str().unwrap()])
        .arg("--summary-json")
        .output()
        .unwrap();
    assert!(o.status.success(), "{}", text(&o));
    let status: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(status["state"], "level", "{status}");
    assert_eq!(
        status["follow"]["position"]["at"],
        json!(cap.log.head().unwrap()),
        "{status}"
    );

    // `sync verify`: settled by a duration, then by the table at the log's head. Not by
    // position: a change past the capture's slot may wait in its connector's spool.
    let verify = |extra: &[&str]| {
        let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
            .args(["sync", "verify", "--spec", spec.to_str().unwrap()])
            .arg("--summary-json")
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
    for refused in [&[][..], &["--settle", "position"][..]] {
        let (code, _, err) = verify(refused);
        assert_ne!(code, 0, "{err}");
        assert!(err.contains("flush_seconds"), "{err}");
    }
    // `none` compares at once, as for a topic.
    let (code, doc, err) = verify(&["--settle", "none"]);
    assert_eq!(code, 0, "{doc} {err}");
    assert_eq!(doc["settled_by"], "none", "{doc}");
    // A log made again at the path is another log: the table's position is not in it, and is
    // not taken for a table caught up.
    let path = cap.log.dir().to_path_buf();
    std::fs::remove_dir_all(&path).unwrap();
    cap.log = Log::create(&path).unwrap();
    let (code, _, err) = verify(&["--settle", "1s"]);
    assert_ne!(code, 0, "{err}");
    assert!(err.contains("the log the table follows"), "{err}");
}

/// A rebuild of a table that follows a log starts at the log's head, as a topic's starts at
/// its end, and prunes nothing of it: the table, paused while the log grows, still reads on
/// from where it was (`retain: 0s` would have the rebuild delete what the table has not read,
/// had it pruned). Adopted, the table is the database's rows again.
#[test]
fn a_table_following_a_log_is_rebuilt_from_its_head_and_adopted() {
    if server().is_none() {
        return;
    }
    let (mut cap, spec, out) = setup("resync", 400, ", retain: 0s");
    let steps_until_level = |extra: &[&str], cap: &mut Capture, k0: i64| {
        for k in k0..k0 + 20 {
            let doc = sync(&spec, extra);
            if doc["sync"]["state"] == "level" {
                return;
            }
            cap.update(k * 37 % 400 + 1, "settled");
            cap.delete(k * 41 % 400 + 1);
            cap.insert(400 + k);
            cap.seal();
        }
        panic!("never level");
    };
    steps_until_level(&[], &mut cap, 1);
    sync(&spec, &[]);
    assert_eq!(table_rows(&out), cap.rows(), "level before the hole");

    // The hole: changes the capture never posts.
    cap.db
        .batch_execute(&format!(
            "UPDATE {0} SET status = 'lost' WHERE id % 7 = 0;
             DELETE FROM {0} WHERE id % 11 = 0;",
            cap.table
        ))
        .unwrap();
    sync(&spec, &[]);
    assert_ne!(table_rows(&out), cap.rows(), "the table has the hole");

    // The rebuild, beside it, while the source goes on changing and the table is paused: its
    // first step starts at the log's head, and none of its steps prunes the log.
    let rebuild = out.join("resync").join("r1");
    let into = ["--into", rebuild.to_str().unwrap()];
    let first = sync(&spec, &into);
    assert_eq!(
        first["source"]["new"], 0,
        "nothing from before its seed: {first}"
    );
    steps_until_level(&into, &mut cap, 100);
    // More of the log, sealed and read by the rebuild alone: segments the paused table has not
    // read, behind the rebuild's position, which a prune by the rebuild would delete.
    for k in 200..204 {
        cap.update(k % 400 + 1, "later");
        cap.seal();
        sync(&spec, &into);
    }
    // The paused table reads on from where it was: nothing it had not read was pruned. One
    // record, so that its position stays behind the rebuild's.
    let resumed = sync(&spec, &["--max-records", "1"]);
    assert_eq!(resumed["source"]["new"], 1, "{resumed}");
    assert_ne!(
        table_rows(&out),
        cap.rows(),
        "the table keeps its hole until the adoption"
    );
    let rebuilt = position(&rebuild);
    let (ours, theirs) = (position(&out)["at"].as_u64(), rebuilt["at"].as_u64());
    let (ours, theirs) = (ours.expect("at"), theirs.expect("at"));
    assert!(
        ours < theirs,
        "the table behind the rebuild: {ours:?} {theirs:?}"
    );

    let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args(["sync", "adopt", "--spec", spec.to_str().unwrap()])
        .args(["--from", rebuild.to_str().unwrap(), "--summary-json"])
        .output()
        .unwrap();
    assert!(o.status.success(), "{}", text(&o));
    assert_eq!(
        position(&out),
        rebuilt,
        "the rebuild's position is the table's"
    );

    // Followed on from the rebuild's position: exactly the database's rows.
    cap.update(3, "after");
    cap.insert(999);
    cap.seal();
    sync(&spec, &[]);
    sync(&spec, &[]);
    assert_eq!(
        table_rows(&out),
        cap.rows(),
        "level again after the adoption"
    );

    // A rebuild beside the table holds the table's prune (`retain: 0s`) back: the table's steps
    // delete nothing it has yet to read, however far ahead of it they are, so it reads on. One
    // made deeper under `resync/` (as `--into` allows) holds it as one directly under it does.
    let behind = out.join("resync").join("b").join("r2");
    let into = ["--into", behind.to_str().unwrap()];
    steps_until_level(&into, &mut cap, 400);
    for k in 300..303 {
        cap.update(k % 400 + 1, "moved on");
        cap.seal();
        let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
            .args(["sync", "--spec", spec.to_str().unwrap(), "--summary-json"])
            .output()
            .unwrap();
        assert!(o.status.success(), "{}", text(&o));
        // Said in the report: which rebuild, and from what record on.
        let doc: Value = serde_json::from_slice(&o.stdout).unwrap();
        let held = &doc["source"]["pruned"]["held"];
        assert_eq!(held["at"], position(&behind)["at"], "{doc}");
        assert!(
            held["rebuild"]
                .as_str()
                .is_some_and(|r| r.ends_with("resync/b/r2")),
            "{doc}"
        );
    }
    let read = sync(&spec, &into);
    assert_eq!(read["source"]["new"], 3, "what the table passed: {read}");
    // Over a log, a rebuild is made beside the others, never inside one.
    let inner = behind.join("r3");
    let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args(["sync", "--spec", spec.to_str().unwrap()])
        .args(["--into", inner.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!o.status.success(), "{}", text(&o));
    assert!(
        text(&o).contains("lies inside the rebuild at") && text(&o).contains("Make it at"),
        "{}",
        text(&o)
    );
    assert!(!inner.exists(), "nothing made");
    // Nor through a link under `resync/` into it: `--into` beyond the link, and `--from` a table
    // made by hand inside it through another, are refused as the paths resolve.
    #[cfg(unix)]
    {
        let resync = out.join("resync");
        // To a plain directory inside it: the link's own target names no rebuild, its parent does.
        std::fs::create_dir_all(behind.join("x")).unwrap();
        std::os::unix::fs::symlink(behind.join("x"), resync.join("to-r2")).unwrap();
        let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
            .args(["sync", "--spec", spec.to_str().unwrap()])
            .args(["--into", resync.join("to-r2").join("r3").to_str().unwrap()])
            .output()
            .unwrap();
        assert!(!o.status.success(), "{}", text(&o));
        assert!(
            text(&o).contains("lies inside the rebuild at"),
            "{}",
            text(&o)
        );
        assert!(!behind.join("x").join("r3").exists(), "nothing made");
        std::fs::create_dir_all(behind.join("hidden").join("metadata")).unwrap();
        std::os::unix::fs::symlink(behind.join("hidden"), resync.join("to-hidden")).unwrap();
        let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
            .args(["sync", "adopt", "--spec", spec.to_str().unwrap()])
            .args(["--from", resync.join("to-hidden").to_str().unwrap()])
            .output()
            .unwrap();
        assert!(!o.status.success(), "{}", text(&o));
        assert!(
            text(&o).contains("lies inside the rebuild at"),
            "{}",
            text(&o)
        );
        for p in [resync.join("to-r2"), resync.join("to-hidden")] {
            std::fs::remove_file(p).unwrap();
        }
        std::fs::remove_dir_all(behind.join("hidden")).unwrap();
        std::fs::remove_dir_all(behind.join("x")).unwrap();
    }
    assert_eq!(
        position(&behind)["at"].as_u64(),
        Some(cap.log.head().unwrap()),
        "the rebuild at the log's head"
    );

    // A segment it has yet to read, lost otherwise (deleted by hand): its adoption is refused,
    // the table left as it was, and its next step fails, naming the records gone.
    for k in 310..312 {
        cap.update(k % 400 + 1, "lost");
        cap.seal();
        sync(&spec, &[]);
    }
    let segments = cap.log.segments().unwrap();
    let lost = &segments[segments.len() - 2];
    std::fs::remove_file(&lost.path).unwrap();
    let level = table_rows(&out);
    let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args(["sync", "adopt", "--spec", spec.to_str().unwrap()])
        .args(["--from", behind.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!o.status.success(), "{}", text(&o));
    assert!(
        text(&o).contains(&format!(
            "no longer holds records {} to {}",
            lost.first,
            lost.end - 1
        )),
        "{}",
        text(&o)
    );
    assert_eq!(table_rows(&out), level, "the table as it was");
    let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args(["sync", "--spec", spec.to_str().unwrap(), "--summary-json"])
        .args(into)
        .output()
        .unwrap();
    assert!(!o.status.success(), "{}", text(&o));
    assert!(text(&o).contains("missing from the log"), "{}", text(&o));
    let doc: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(doc["error"]["kind"], "position_lost", "{doc}");
}

/// A table in an object store (its `file://` URL), following a log, rebuilt beside itself
/// (`<url>/resync/<name>`) and adopted, as one on a disk is: the rebuild's position and rows are
/// the table's, its metadata goes and its record stays; a rebuild there, committed or only begun
/// (its start written), holds the table's prune (`retain: 0s`) at what it reads next; and
/// `--into` takes a plain name only, never an adopted one's place or one being adopted.
#[cfg(feature = "object_store")]
#[test]
fn a_table_in_an_object_store_following_a_log_is_rebuilt_beside_itself_and_adopted() {
    if server().is_none() {
        return;
    }
    let (mut cap, spec, out) = setup_to("store", 300, ", retain: 0s", true);
    let url = format!("file://{}", out.display());
    let rows = |at: &str| -> BTreeMap<i64, (String, String, i64)> {
        use arrow_array::cast::AsArray;
        use arrow_array::types::{Int64Type, TimestampMicrosecondType};
        let mut rows = BTreeMap::new();
        shapeshift_objstore::for_each_live_batch_iceberg(at, |b| {
            let col = |n: &str| b.column(b.schema().index_of(n).unwrap()).clone();
            let (ids, status, amount, ts) =
                (col("id"), col("status"), col("amount"), col("updated_at"));
            for i in 0..b.num_rows() {
                let row = (
                    status.as_string::<i32>().value(i).to_string(),
                    amount.as_string::<i32>().value(i).to_string(),
                    ts.as_primitive::<TimestampMicrosecondType>().value(i),
                );
                let id = ids.as_primitive::<Int64Type>().value(i);
                assert!(rows.insert(id, row).is_none(), "id {id} is live twice");
            }
            Ok(())
        })
        .unwrap();
        rows
    };
    let position = |at: &str| {
        shapeshift_objstore::source_position(at, "log")
            .unwrap()
            .expect("a position")
    };
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_shapeshift"))
            .args(args)
            .output()
            .unwrap()
    };
    let s = spec.to_str().unwrap();
    let mut k = 0;
    until_level(&spec, &[], &mut cap, &mut k);
    sync(&spec, &[]);
    assert_eq!(rows(&url), cap.rows(), "level before the hole");

    // The hole: changes the capture never posts.
    cap.db
        .batch_execute(&format!(
            "UPDATE {0} SET status = 'lost' WHERE id % 7 = 0; DELETE FROM {0} WHERE id % 11 = 0;",
            cap.table
        ))
        .unwrap();
    sync(&spec, &[]);
    assert_ne!(rows(&url), cap.rows(), "the table has the hole");

    // The rebuild, at the table's URL under `resync/`, while the table is paused.
    let r1 = format!("{url}/resync/r1");
    let into = ["--into", r1.as_str()];
    let first = sync(&spec, &into);
    assert_eq!(first["source"]["new"], 0, "nothing from before: {first}");
    until_level(&spec, &into, &mut cap, &mut k);
    for _ in 0..3 {
        change(&mut cap, &mut k);
        sync(&spec, &into);
    }
    // The paused table reads on from where it was, one record, behind the rebuild.
    let resumed = sync(&spec, &["--max-records", "1"]);
    assert_eq!(resumed["source"]["new"], 1, "{resumed}");
    let rebuilt = position(&r1);
    assert!(position(&url)["at"].as_u64() < rebuilt["at"].as_u64());

    let o = run(&[
        "sync",
        "adopt",
        "--spec",
        s,
        "--from",
        &r1,
        "--summary-json",
    ]);
    assert!(o.status.success(), "{}", text(&o));
    let v: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(v["table"], url.as_str(), "{v}");
    assert_eq!(v["rebuild"], r1.as_str(), "{v}");
    assert_eq!(v["finished_earlier"], false, "{v}");
    assert_eq!(v["clean_up_stopped"], Value::Null, "{v}");
    assert_eq!(
        position(&url),
        rebuilt,
        "the rebuild's position is the table's"
    );
    // Its metadata gone (a store has no directories: none of its keys left), its record kept.
    let left = shapeshift_objstore::objects_under(&format!("{r1}/metadata"), 1).unwrap();
    assert_eq!(left, Vec::<String>::new(), "its metadata gone");
    let r1_dir = out.join("resync").join("r1");
    assert!(r1_dir.join("adopted.json").exists(), "its record kept");
    change(&mut cap, &mut k);
    sync(&spec, &[]);
    sync(&spec, &[]);
    assert_eq!(rows(&url), cap.rows(), "level again after the adoption");

    // Adopted, it is no rebuild: adopted again (a run whose first answer was lost), it says it
    // finished before, and it is not stepped (its files are the table's). One never made is
    // none.
    let o = run(&[
        "sync",
        "adopt",
        "--spec",
        s,
        "--from",
        &r1,
        "--summary-json",
    ]);
    assert!(o.status.success(), "{}", text(&o));
    let again: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(again["finished_earlier"], true, "{again}");
    assert_eq!(again["snapshot_id"], v["snapshot_id"], "{again}");
    let o = run(&["sync", "--spec", s, "--into", &r1]);
    assert!(
        text(&o).contains("was adopted into the table"),
        "{}",
        text(&o)
    );
    let o = run(&[
        "sync",
        "adopt",
        "--spec",
        s,
        "--from",
        &format!("{url}/resync/never"),
    ]);
    assert!(text(&o).contains("no rebuild at"), "{}", text(&o));
    // Only a plain name directly under `resync/`, written from the spec's URL.
    for bad in [
        format!("{url}/resync/a/r2"),
        format!("{url}/resync/.r2"),
        format!("{url}/other/r2"),
    ] {
        let o = run(&["sync", "--spec", s, "--into", &bad]);
        assert!(!o.status.success(), "{bad}");
        assert!(text(&o).contains("a plain name"), "{bad}: {}", text(&o));
    }

    // A rebuild behind the table holds its prune at what it reads next, said in the report.
    let r2 = format!("{url}/resync/r2");
    let into = ["--into", r2.as_str()];
    until_level(&spec, &into, &mut cap, &mut k);
    for _ in 0..2 {
        change(&mut cap, &mut k);
        let doc = sync(&spec, &[]);
        let held = &doc["source"]["pruned"]["held"];
        assert_eq!(held["at"], position(&r2)["at"], "{doc}");
        assert_eq!(held["rebuild"], r2.as_str(), "{doc}");
    }
    // Nothing it has yet to read was pruned: it reads on to the log's head.
    let read = sync(&spec, &into);
    assert!(read["source"]["new"].as_u64() > Some(0), "{read}");
    assert_eq!(
        position(&r2)["at"].as_u64(),
        Some(cap.log.head().unwrap()),
        "the rebuild at the log's head"
    );

    // Being adopted (its marker there): no step of it is taken.
    let marker = out
        .join("resync")
        .join("r2")
        .join("metadata")
        .join("adoption.json");
    std::fs::write(
        &marker,
        json!({ "snapshot_id": 1, "base_version": 1, "files_dropped": false }).to_string(),
    )
    .unwrap();
    let o = run(&["sync", "--spec", s, "--into", &r2]);
    assert!(text(&o).contains("is being adopted"), "{}", text(&o));
    std::fs::remove_dir_all(out.join("resync").join("r2")).unwrap();

    // A first step's start, written before it commits, holds the prune at where it starts.
    let at = position(&url);
    let r3 = out.join("resync").join("r3");
    std::fs::create_dir_all(&r3).unwrap();
    std::fs::write(r3.join("log-start.json"), at.to_string()).unwrap();
    change(&mut cap, &mut k);
    let doc = sync(&spec, &[]);
    let held = &doc["source"]["pruned"]["held"];
    assert_eq!(held["at"], at["at"], "{doc}");
    assert_eq!(
        held["rebuild"],
        format!("{url}/resync/r3").as_str(),
        "{doc}"
    );
}

/// The live rows of a table, read a batch at a time by `read` (a store's table at its URL, or a
/// catalog's), by id.
#[cfg(feature = "object_store")]
fn live_rows<T>(
    read: impl FnOnce(
        &mut dyn FnMut(arrow_array::RecordBatch) -> shapeshift_core::Result<()>,
    ) -> shapeshift_core::Result<T>,
) -> BTreeMap<i64, (String, String, i64)> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Int64Type, TimestampMicrosecondType};
    let mut rows = BTreeMap::new();
    read(&mut |b| {
        let col = |n: &str| b.column(b.schema().index_of(n).unwrap()).clone();
        let (ids, status, amount, ts) =
            (col("id"), col("status"), col("amount"), col("updated_at"));
        for i in 0..b.num_rows() {
            let row = (
                status.as_string::<i32>().value(i).to_string(),
                amount.as_string::<i32>().value(i).to_string(),
                ts.as_primitive::<TimestampMicrosecondType>().value(i),
            );
            let id = ids.as_primitive::<Int64Type>().value(i);
            assert!(rows.insert(id, row).is_none(), "id {id} is live twice");
        }
        Ok(())
    })
    .unwrap();
    rows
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

/// A table in a REST catalog, following a log, rebuilt under the location the catalog gives it
/// (`<location>/resync/<name>`, a table at that URL in no catalog, made with the table's own
/// schema) and adopted through the catalog: the rebuild's position and rows are the table's, its
/// metadata goes and its record stays; adopted again it says it finished before; a rebuild there
/// holds the table's prune (`retain: 0s`) at what it reads next. Skipped unless
/// `SS_REST_CATALOG_URL` names a catalog (no credentials, no prefix) whose warehouse this machine
/// reads at the same paths, as `examples/catalog/README.md` runs Iceberg's own.
#[cfg(feature = "object_store")]
#[test]
fn a_table_in_a_catalog_following_a_log_is_rebuilt_under_its_location_and_adopted() {
    let Ok(catalog) = std::env::var("SS_REST_CATALOG_URL") else {
        return;
    };
    if server().is_none() {
        return;
    }
    let (mut cap, spec, _) = setup_to("catalog", 300, ", retain: 0s", false);
    let ns = format!("ss_resync_{}_{}", std::process::id(), now_ms());
    assert_eq!(
        catalog_post(&catalog, "/v1/namespaces", &json!({ "namespace": [ns] })),
        200
    );
    let table = format!("{ns}.orders");
    let written = std::fs::read_to_string(&spec).unwrap();
    let output = written
        .lines()
        .find(|l| l.starts_with("output:"))
        .unwrap()
        .to_string();
    std::fs::write(
        &spec,
        written.replace(
            &output,
            &format!(
                "output: {{ format: iceberg, catalog: {{ uri: '{catalog}', table: {table} }}, \
                 merge_on: [id] }}"
            ),
        ),
    )
    .unwrap();
    let conn = shapeshift_objstore::CatalogConnection::new(catalog.clone());
    let rows = || {
        live_rows(|each| shapeshift_objstore::for_each_live_batch_in_catalog(&conn, &table, each))
    };
    let rows_at =
        |url: &str| live_rows(|each| shapeshift_objstore::for_each_live_batch_iceberg(url, each));
    let metadata = || {
        shapeshift_objstore::table_metadata_in_catalog(&conn, &table)
            .unwrap()
            .expect("the table")
    };
    let position = || {
        shapeshift_objstore::source_position_in_catalog(&conn, &table, "log")
            .unwrap()
            .expect("a position")
    };
    let position_at = |at: &str| {
        shapeshift_objstore::source_position(at, "log")
            .unwrap()
            .expect("a position")
    };
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_shapeshift"))
            .args(args)
            .output()
            .unwrap()
    };
    let s = spec.to_str().unwrap();
    let mut k = 0;
    until_level(&spec, &[], &mut cap, &mut k);
    sync(&spec, &[]);
    assert_eq!(rows(), cap.rows(), "level before the hole");

    // The hole: changes the capture never posts.
    cap.db
        .batch_execute(&format!(
            "UPDATE {0} SET status = 'lost' WHERE id % 7 = 0; DELETE FROM {0} WHERE id % 11 = 0;",
            cap.table
        ))
        .unwrap();
    sync(&spec, &[]);
    assert_ne!(rows(), cap.rows(), "the table has the hole");

    // The rebuild, under the table's location as the catalog gives it, while the table is
    // paused: made with the table's schema (its columns' ids the table's), stepped as a table at
    // that URL.
    let location = metadata()["location"]
        .as_str()
        .unwrap()
        .trim_end_matches('/')
        .to_string();
    let r1 = format!("{location}/resync/r1");
    let into = ["--into", r1.as_str()];
    let first = sync(&spec, &into);
    assert_eq!(first["source"]["new"], 0, "nothing from before: {first}");
    let schema = |m: &Value| {
        let current = &m["current-schema-id"];
        m["schemas"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| &s["schema-id"] == current)
            .unwrap()["fields"]
            .clone()
    };
    let rebuild_meta = shapeshift_objstore::table_metadata(&r1).unwrap().unwrap();
    assert_eq!(
        schema(&rebuild_meta),
        schema(&metadata()),
        "the table's schema"
    );
    assert_ne!(rebuild_meta["table-uuid"], metadata()["table-uuid"]);
    until_level(&spec, &into, &mut cap, &mut k);
    for _ in 0..3 {
        change(&mut cap, &mut k);
        sync(&spec, &into);
    }
    // The paused table reads on from where it was, one record, behind the rebuild.
    let resumed = sync(&spec, &["--max-records", "1"]);
    assert_eq!(resumed["source"]["new"], 1, "{resumed}");
    let rebuilt = position_at(&r1);
    assert!(position()["at"].as_u64() < rebuilt["at"].as_u64());
    let rebuilt_rows = rows_at(&r1);

    let o = run(&[
        "sync",
        "adopt",
        "--spec",
        s,
        "--from",
        &r1,
        "--summary-json",
    ]);
    assert!(o.status.success(), "{}", text(&o));
    let v: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(v["table"], table.as_str(), "{v}");
    assert_eq!(v["rebuild"], r1.as_str(), "{v}");
    assert_eq!(v["version"], Value::Null, "a catalog's table has none: {v}");
    assert_eq!(v["finished_earlier"], false, "{v}");
    assert_eq!(v["clean_up_stopped"], Value::Null, "{v}");
    let head = metadata();
    assert_eq!(head["current-snapshot-id"], v["snapshot_id"], "{v}");
    assert_eq!(position(), rebuilt, "the rebuild's position is the table's");
    assert_eq!(rows(), rebuilt_rows, "the rebuild's rows are the table's");
    let left = shapeshift_objstore::objects_under(&format!("{r1}/metadata"), 1).unwrap();
    assert_eq!(left, Vec::<String>::new(), "its metadata gone");
    let record = format!("{r1}/adopted.json");
    assert!(
        shapeshift_objstore::read_file(&record, 1 << 16)
            .unwrap()
            .is_some(),
        "its record kept"
    );
    change(&mut cap, &mut k);
    sync(&spec, &[]);
    sync(&spec, &[]);
    assert_eq!(rows(), cap.rows(), "level again after the adoption");

    // Adopted again (a run whose first answer was lost), it says it finished before, and it is
    // not stepped. One never made is none, and only a plain name under the location's
    // `resync/` is taken.
    let o = run(&[
        "sync",
        "adopt",
        "--spec",
        s,
        "--from",
        &r1,
        "--summary-json",
    ]);
    assert!(o.status.success(), "{}", text(&o));
    let again: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(again["finished_earlier"], true, "{again}");
    assert_eq!(again["snapshot_id"], v["snapshot_id"], "{again}");
    let o = run(&["sync", "--spec", s, "--into", &r1]);
    assert!(
        text(&o).contains("was adopted into the table"),
        "{}",
        text(&o)
    );
    let o = run(&[
        "sync",
        "adopt",
        "--spec",
        s,
        "--from",
        &format!("{location}/resync/never"),
    ]);
    assert!(text(&o).contains("no rebuild at"), "{}", text(&o));
    for bad in [
        format!("{location}/resync/a/r2"),
        format!("{location}/other/r2"),
    ] {
        let o = run(&["sync", "--spec", s, "--into", &bad]);
        assert!(!o.status.success(), "{bad}");
        assert!(text(&o).contains("a plain name"), "{bad}: {}", text(&o));
    }

    // A rebuild behind the table holds its prune at what it reads next, said in the report: the
    // prune reads the rebuilds under the location the catalog gives the table.
    let r2 = format!("{location}/resync/r2");
    let into = ["--into", r2.as_str()];
    until_level(&spec, &into, &mut cap, &mut k);
    for _ in 0..2 {
        change(&mut cap, &mut k);
        let doc = sync(&spec, &[]);
        let held = &doc["source"]["pruned"]["held"];
        assert_eq!(held["at"], position_at(&r2)["at"], "{doc}");
        assert_eq!(held["rebuild"], r2.as_str(), "{doc}");
    }
    let read = sync(&spec, &into);
    assert!(read["source"]["new"].as_u64() > Some(0), "{read}");
    assert_eq!(
        position_at(&r2)["at"].as_u64(),
        Some(cap.log.head().unwrap()),
        "the rebuild at the log's head"
    );
}

/// A change to the source, sealed into the log: one row updated, one inserted.
fn change(cap: &mut Capture, k: &mut i64) {
    *k += 1;
    cap.update(*k * 37 % 300 + 1, "raced");
    cap.insert(1000 + *k);
    cap.seal();
}

/// Steps (with `extra`) until level, the source changing between them.
fn until_level(spec: &Path, extra: &[&str], cap: &mut Capture, k: &mut i64) {
    for _ in 0..20 {
        if sync(spec, extra)["sync"]["state"] == "level" {
            return;
        }
        change(cap, k);
    }
    panic!("never level");
}

/// A run of `args` held at the pause point `at` (`SHAPESHIFT_TEST_PAUSE`, debug builds), started
/// and returned once it is there.
fn held_at(at: &str, dir: &Path, args: &[&str]) -> std::process::Child {
    let mut child = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args(args)
        .env("SHAPESHIFT_TEST_PAUSE", format!("{at}:{}", dir.display()))
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let until = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while !dir.join(format!("{at}.reached")).exists() {
        if child.try_wait().unwrap().is_some() {
            panic!(
                "ended before {at}: {}",
                text(&child.wait_with_output().unwrap())
            );
        }
        assert!(std::time::Instant::now() < until, "never reached {at}");
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    child
}

/// The run held at `at` let go, and its end.
fn go(at: &str, dir: &Path, child: std::process::Child) -> std::process::Output {
    std::fs::write(dir.join(format!("{at}.go")), b"").unwrap();
    let o = child.wait_with_output().unwrap();
    for f in ["reached", "go"] {
        let _ = std::fs::remove_file(dir.join(format!("{at}.{f}")));
    }
    o
}

fn adopt(spec: &Path, from: &Path) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args(["sync", "adopt", "--spec", spec.to_str().unwrap()])
        .args(["--from", from.to_str().unwrap()])
        .output()
        .unwrap()
}

/// A table's prune racing an adoption, each run held where the two can interleave (a debug
/// build holds a run at a named point): the adoption landing between the prune's two reads (the
/// rebuilds' positions, then the table's); after both, before it deletes; and a table's step,
/// its prune whole, after the adoption's checks of the log and before its commit. Each time the
/// table, `retain: 0s` and ahead of the rebuild, has passed records the rebuild has yet to read:
/// adopted, it reads on from the rebuild's position, nothing it needs pruned, to exactly the
/// database's rows.
#[test]
#[cfg_attr(
    not(debug_assertions),
    ignore = "a release build holds no run at a pause point"
)]
fn a_prune_racing_an_adoption_keeps_what_the_adopted_table_reads_next() {
    if server().is_none() {
        return;
    }
    let (mut cap, spec, out) = setup("race", 300, ", retain: 0s");
    let spec_arg = spec.to_str().unwrap().to_string();
    let step = ["sync", "--spec", spec_arg.as_str(), "--summary-json"];
    let mut k = 0;
    until_level(&spec, &[], &mut cap, &mut k);
    // A rebuild level at some record, and the table three segments past it.
    let behind = |name: &str, cap: &mut Capture, k: &mut i64| {
        let r = out.join("resync").join(name);
        until_level(&spec, &["--into", r.to_str().unwrap()], cap, k);
        for _ in 0..3 {
            change(cap, k);
            sync(&spec, &[]);
        }
        let (ours, theirs) = (position(&out), position(&r));
        assert!(
            ours["at"].as_u64() > theirs["at"].as_u64(),
            "{ours} {theirs}"
        );
        (r, theirs)
    };
    // The adopted table follows on to the database's rows: nothing it reads next was pruned.
    let level_after = |cap: &mut Capture, k: &mut i64, how: &str| {
        change(cap, k);
        for _ in 0..3 {
            let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
                .args(["sync", "--spec", spec.to_str().unwrap(), "--summary-json"])
                .output()
                .unwrap();
            assert!(o.status.success(), "{how}: {}", text(&o));
        }
        assert_eq!(table_rows(&out), cap.rows(), "{how}");
    };
    let dir = cap.dir.clone();

    // 1. The adoption lands between the prune's two reads.
    let (r, at) = behind("ra", &mut cap, &mut k);
    change(&mut cap, &mut k);
    let pruning = held_at("prune-rebuilds-read", &dir, &step);
    let o = adopt(&spec, &r);
    assert!(o.status.success(), "{}", text(&o));
    assert_eq!(position(&out), at, "the rebuild's position is the table's");
    let o = go("prune-rebuilds-read", &dir, pruning);
    assert!(o.status.success(), "{}", text(&o));
    level_after(&mut cap, &mut k, "adopted between the prune's reads");

    // 2. After both reads, before the prune deletes: the rebuild's position bounds it.
    let (r, at) = behind("rb", &mut cap, &mut k);
    change(&mut cap, &mut k);
    let pruning = held_at("prune-bounded", &dir, &step);
    let o = adopt(&spec, &r);
    assert!(o.status.success(), "{}", text(&o));
    assert_eq!(position(&out), at);
    let o = go("prune-bounded", &dir, pruning);
    assert!(o.status.success(), "{}", text(&o));
    let doc: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(doc["source"]["pruned"]["held"]["at"], at["at"], "{doc}");
    level_after(&mut cap, &mut k, "adopted before the prune deleted");

    // 3. A table's step and its prune, whole, after the adoption checked the log and before it
    // commits: the prune keeps what the rebuild reads next, and the adoption lands (once more,
    // where the table's commit meanwhile made it a conflict).
    let (r, at) = behind("rc", &mut cap, &mut k);
    let adopr = [
        "sync",
        "adopt",
        "--spec",
        spec_arg.as_str(),
        "--from",
        r.to_str().unwrap(),
    ];
    let adopting = held_at("adopt-checked", &dir, &adopr);
    change(&mut cap, &mut k);
    let doc = sync(&spec, &[]);
    assert_eq!(doc["source"]["pruned"]["held"]["at"], at["at"], "{doc}");
    let o = go("adopt-checked", &dir, adopting);
    if !o.status.success() {
        assert_eq!(o.status.code(), Some(75), "only a conflict: {}", text(&o));
        let o = adopt(&spec, &r);
        assert!(o.status.success(), "{}", text(&o));
    }
    assert_eq!(position(&out), at);
    level_after(
        &mut cap,
        &mut k,
        "a prune between the adoption's check and commit",
    );

    // A rebuild that cannot be read stops the prune, said with which it is.
    let broken = out.join("resync").join("broken");
    std::fs::create_dir_all(broken.join("metadata")).unwrap();
    std::fs::write(broken.join("metadata").join("version-hint.text"), "none").unwrap();
    change(&mut cap, &mut k);
    let doc = sync(&spec, &[]);
    let why = doc["source"]["pruned"]["held"]["error"]
        .as_str()
        .unwrap_or_default();
    assert!(
        why.contains(&format!("the rebuild at {}", broken.display())),
        "{doc}"
    );
    assert_eq!(doc["source"]["pruned"]["segments"], 0, "{doc}");
    std::fs::remove_dir_all(&broken).unwrap();
    level_after(&mut cap, &mut k, "once the broken rebuild is gone");

    // An adopted rebuild whose clean-up stopped short, its metadata partly removed (here, a
    // version hint naming a file gone) and its marker left: it is the table's now and holds
    // nothing, so the prune goes on, though its metadata no longer reads.
    let (r, at) = behind("rd", &mut cap, &mut k);
    let adopr = [
        "sync",
        "adopt",
        "--spec",
        spec_arg.as_str(),
        "--from",
        r.to_str().unwrap(),
    ];
    let adopting = held_at("adopt-checked", &dir, &adopr);
    let marker_at = r.join("metadata").join(shapeshift_iceberg::ADOPTION_MARKER);
    let marker = std::fs::read(&marker_at).unwrap();
    let o = go("adopt-checked", &dir, adopting);
    assert!(o.status.success(), "{}", text(&o));
    assert_eq!(position(&out), at);
    assert!(!marker_at.exists(), "its clean-up finished");
    // As the clean-up leaves it once the rebuild's files are deleted: its marker says so, then its
    // metadata goes, the marker last.
    let mut marker: Value = serde_json::from_slice(&marker).unwrap();
    marker["files_dropped"] = json!(true);
    std::fs::create_dir_all(r.join("metadata")).unwrap();
    std::fs::write(&marker_at, marker.to_string()).unwrap();
    std::fs::write(r.join("metadata").join("version-hint.text"), "9").unwrap();
    change(&mut cap, &mut k);
    let doc = sync(&spec, &[]);
    assert!(doc["source"]["pruned"]["held"].is_null(), "{doc}");
    let o = adopt(&spec, &r);
    assert!(o.status.success(), "run again, it finishes: {}", text(&o));
    assert!(!r.join("metadata").exists(), "{}", text(&o));
    level_after(
        &mut cap,
        &mut k,
        "an adopted rebuild's clean-up stopped short",
    );

    // A rebuild's first step, before it commits: where it starts, written beside it before its
    // source opened (`log-start.json`), holds the table's prune though nothing of it is
    // committed yet. Released, it reads on from there: nothing it needed was pruned.
    let first = out.join("resync").join("first");
    let into_first = [
        "sync",
        "--spec",
        spec_arg.as_str(),
        "--into",
        first.to_str().unwrap(),
        "--summary-json",
    ];
    let starting = held_at("rebuild-opened", &dir, &into_first);
    let start: Value =
        serde_json::from_slice(&std::fs::read(first.join("log-start.json")).unwrap()).unwrap();
    for _ in 0..3 {
        change(&mut cap, &mut k);
        let doc = sync(&spec, &[]);
        let held = &doc["source"]["pruned"]["held"];
        assert_eq!(held["at"], start["at"], "{doc}");
        assert_eq!(held["rebuild"], first.to_str().unwrap(), "{doc}");
    }
    let o = go("rebuild-opened", &dir, starting);
    assert!(o.status.success(), "{}", text(&o));
    assert_eq!(position(&first)["of"], start["of"]);
    // Its next step, its position committed, removes the start.
    sync(&spec, &["--into", first.to_str().unwrap()]);
    assert!(!first.join("log-start.json").exists());
    until_level(
        &spec,
        &["--into", first.to_str().unwrap()],
        &mut cap,
        &mut k,
    );
    std::fs::remove_dir_all(&first).unwrap();

    // A rebuild put inside another by hand (`--into` refuses to make one there) is still kept
    // for: the prune looks into a rebuild past its own `data/` and `metadata/`. The inner one is
    // the lowest, so it is what holds the table's prune.
    let inner = out.join("resync").join("inner");
    until_level(
        &spec,
        &["--into", inner.to_str().unwrap()],
        &mut cap,
        &mut k,
    );
    change(&mut cap, &mut k);
    let outer = out.join("resync").join("outer");
    until_level(
        &spec,
        &["--into", outer.to_str().unwrap()],
        &mut cap,
        &mut k,
    );
    let low = position(&inner);
    assert!(low["at"].as_u64() < position(&outer)["at"].as_u64());
    let nested = outer.join("inner");
    std::fs::rename(&inner, &nested).unwrap();
    for _ in 0..3 {
        change(&mut cap, &mut k);
        let doc = sync(&spec, &[]);
        let held = &doc["source"]["pruned"]["held"];
        assert_eq!(held["at"], low["at"], "{doc}");
        assert_eq!(held["rebuild"], nested.to_str().unwrap(), "{doc}");
    }
    // What it reads next is all there: moved back beside the others, it reads on to the log's
    // head.
    std::fs::rename(&nested, &inner).unwrap();
    let read = sync(&spec, &["--into", inner.to_str().unwrap()]);
    assert!(read["source"]["new"].as_u64() > Some(0), "{read}");
    assert_eq!(
        position(&inner)["at"].as_u64(),
        Some(cap.log.head().unwrap())
    );
}

/// A rebuild begun while the table's prune is held between its reads (the rebuilds', which do
/// not see it, then the table's), and the table stepped past what the rebuild reads next before
/// that prune deletes. The log's head and its age cutoff, both taken before it read the
/// rebuilds, keep every segment sealed after: the rebuild opened after that read, so all it
/// reads is in those, and it reads on, `retain: 0s`, nothing it needs pruned.
#[test]
#[cfg_attr(
    not(debug_assertions),
    ignore = "a release build holds no run at a pause point"
)]
fn a_rebuild_begun_while_a_prune_reads_keeps_what_it_reads_next() {
    rebuild_begun_while_a_prune_reads("unseen", false);
}

/// The same, with the segments sealed after the prune read the rebuilds given times from before
/// it (a store's, kept to the second, or a log whose clock is behind this one): by their age
/// they are old, and the head the prune read with its cutoff keeps them all the same.
#[test]
#[cfg_attr(
    not(debug_assertions),
    ignore = "a release build holds no run at a pause point"
)]
fn a_rebuild_begun_while_a_prune_reads_keeps_what_it_reads_next_whatever_the_segments_times() {
    rebuild_begun_while_a_prune_reads("backdated", true);
}

fn rebuild_begun_while_a_prune_reads(name: &str, backdate: bool) {
    if server().is_none() {
        return;
    }
    let (mut cap, spec, out) = setup(name, 300, ", retain: 0s");
    let spec_arg = spec.to_str().unwrap().to_string();
    let step = ["sync", "--spec", spec_arg.as_str(), "--summary-json"];
    let mut k = 0;
    until_level(&spec, &[], &mut cap, &mut k);
    let dir = cap.dir.clone();
    change(&mut cap, &mut k);
    let pruning = held_at("prune-rebuilds-read", &dir, &step);

    // Begun now: its first step writes where it starts, and reads to the log's head.
    let r = out.join("resync").join(name);
    let into = ["--into", r.to_str().unwrap()];
    sync(&spec, &into);
    let theirs = position(&r);
    // Segments it has yet to read, sealed after the held prune read the rebuilds, and the table
    // stepped past them (its own prune, whole, holds them for the rebuild it sees).
    for _ in 0..3 {
        change(&mut cap, &mut k);
    }
    let doc = sync(&spec, &[]);
    assert_eq!(doc["source"]["pruned"]["held"]["at"], theirs["at"], "{doc}");
    assert!(
        position(&out)["at"].as_u64() > theirs["at"].as_u64(),
        "the table is past the rebuild"
    );
    if backdate {
        let then = SystemTime::now() - std::time::Duration::from_secs(600);
        for seg in cap.log.segments().unwrap() {
            std::fs::File::options()
                .write(true)
                .open(&seg.path)
                .unwrap()
                .set_modified(then)
                .unwrap();
        }
    }

    // Let go: it reads the table's position now, past the rebuild's, and the rebuilds as they
    // were, without it.
    let o = go("prune-rebuilds-read", &dir, pruning);
    assert!(o.status.success(), "{}", text(&o));
    let doc: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert!(doc["source"]["pruned"]["held"].is_null(), "{doc}");

    // The rebuild reads on from its position, all of it there, to the log's head.
    let read = sync(&spec, &into);
    assert!(read["source"]["new"].as_u64() > Some(0), "{read}");
    assert_eq!(position(&r)["at"].as_u64(), Some(cap.log.head().unwrap()));
}

/// A log kept longer than the table's tombstones last would let a change read again bring a
/// deleted row back: the step is refused before it reads anything, and taken once the
/// tombstones last as long.
#[test]
fn a_log_kept_longer_than_the_tombstones_last_is_refused_until_they_last_as_long() {
    if server().is_none() {
        return;
    }
    let (_cap, spec, out) = setup("tombstones", 20, ", retain: 30d");
    let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args(["sync", "--spec", spec.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!o.status.success(), "{}", text(&o));
    assert!(
        text(&o).contains("tombstone_retention: 30d") && text(&o).contains("`source.log.retain`"),
        "{}",
        text(&o)
    );
    assert!(!out.exists(), "nothing made of a refused step");
    let yaml = std::fs::read_to_string(&spec).unwrap().replace(
        "changes: { preset: debezium-postgres }",
        "changes: { preset: debezium-postgres, tombstone_retention: 30d }",
    );
    std::fs::write(&spec, yaml).unwrap();
    let doc = sync(&spec, &[]);
    assert_eq!(doc["sync"]["seed"]["rows"], 20, "{doc}");
}

/// The table's current snapshot.
fn current_snapshot(dir: &Path) -> i64 {
    let meta = shapeshift_iceberg::table_metadata_local(dir)
        .unwrap()
        .expect("a table");
    meta["current-snapshot-id"].as_i64().expect("a snapshot")
}

/// A change a step rejected (an op its spec did not know) is read again with `--replay-from`
/// once the spec knows it, from the snapshot before that step. What the table applied passes as
/// stale, a deleted key stays deleted, and the table ends as the database's rows. A replay from
/// a snapshot the table does not hold, or one past where the table stands, is refused.
#[test]
fn a_rejected_change_is_read_again_from_an_earlier_snapshot_once_the_spec_knows_it() {
    if server().is_none() {
        return;
    }
    let (mut cap, spec, out) = setup("replay", 30, "");
    // Lenient, so that a change the spec cannot apply is rejected, not the run failed.
    let yaml = std::fs::read_to_string(&spec)
        .unwrap()
        .replace("schema: strict", "schema: infer");
    std::fs::write(&spec, yaml).unwrap();
    let level = (0..5).any(|_| sync(&spec, &[])["sync"]["state"] == "level");
    assert!(level, "never level");
    let before = current_snapshot(&out);
    let from = position(&out);

    // A step that applies three changes and rejects a fourth, whose op the spec does not know.
    cap.update(5, "closed");
    cap.delete(7);
    cap.insert(100);
    let row: Value = cap
        .db
        .query_one(
            &format!(
                "UPDATE {} SET status = 'odd', amount = amount + 1, updated_at = now() \
                 WHERE id = 9 RETURNING {ROW}",
                cap.table
            ),
            &[],
        )
        .unwrap()
        .get(0);
    cap.emit("x", json!({ "id": 9 }), row);
    cap.seal();
    let doc = sync(&spec, &[]);
    assert_eq!(
        doc["sync"]["state"], "catching-up",
        "a reject is no level: {doc}"
    );
    assert_ne!(table_rows(&out), cap.rows(), "row 9's change was rejected");
    // A later step deletes the row the first one updated.
    cap.delete(5);
    cap.seal();
    sync(&spec, &[]);

    let refused = |args: &[&str]| {
        let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
            .args(["sync", "--spec", spec.to_str().unwrap()])
            .args(args)
            .output()
            .unwrap();
        assert!(!o.status.success(), "{args:?}: {}", text(&o));
        text(&o)
    };
    let e = refused(&["--replay-from", "12345"]);
    assert!(e.contains("no snapshot 12345"), "{e}");
    let e = refused(&["--replay-from", &before.to_string(), "--into", "x"]);
    assert!(e.contains("--into"), "{e}");

    // The spec now knows `x` as an update: read again from before the step that rejected it.
    let yaml = std::fs::read_to_string(&spec).unwrap().replace(
        "changes: { preset: debezium-postgres }",
        "changes: { preset: debezium-postgres, update: [u, x] }",
    );
    std::fs::write(&spec, yaml).unwrap();
    let head = current_snapshot(&out);
    // One record at a time: the table's position goes back to where the replay has reached.
    let doc = sync(
        &spec,
        &["--replay-from", &before.to_string(), "--max-records", "1"],
    );
    assert_eq!(doc["source"]["from"]["at"], from["at"], "{doc}");
    assert_eq!(
        position(&out)["at"],
        json!(from["at"].as_u64().unwrap() + 1)
    );
    // Now the snapshot before it stands past the table's position: from there would skip.
    let e = refused(&["--replay-from", &head.to_string()]);
    assert!(e.contains("is past the table's"), "{e}");
    // The rest, step by step: the deleted rows stay deleted, the rejected change lands.
    let level = (0..10).any(|_| sync(&spec, &[])["sync"]["state"] == "level");
    assert!(level, "never level after the replay");
    assert_eq!(
        table_rows(&out),
        cap.rows(),
        "the table is the database's rows"
    );
}

/// A seed read from a standby waits until the standby has replayed past where the capture
/// started (the feed's first change): a row it read before then could be older than any change
/// the feed holds for it. Skipped unless `SS_POSTGRES_STANDBY_URL` names a streaming standby of
/// `SS_POSTGRES_URL`'s server, whose replay the test pauses and resumes: CI runs none, so it is
/// run by hand. A failure, not a skip, where `SS_STANDBY_REQUIRED` says one is there.
#[test]
fn a_seed_from_a_standby_waits_until_it_has_replayed_past_where_the_capture_started() {
    let Some(primary) = server() else {
        return;
    };
    let Ok(standby) = std::env::var("SS_POSTGRES_STANDBY_URL") else {
        if std::env::var_os("SS_STANDBY_REQUIRED").is_some() {
            panic!("SS_POSTGRES_STANDBY_URL is not set, and SS_STANDBY_REQUIRED says it is there");
        }
        eprintln!("skipped: SS_POSTGRES_STANDBY_URL names no standby of SS_POSTGRES_URL's server");
        return;
    };
    let (mut cap, spec, out) = setup("standby", 20, "");
    let mut config: postgres::Config = standby.parse().unwrap();
    if let Ok(p) = std::env::var("SHAPESHIFT_POSTGRES_PASSWORD") {
        config.password(p);
    }
    let mut replica = config.connect(postgres::NoTls).unwrap();
    // Replay resumed however the test ends, so the next one finds the standby moving.
    struct Resume(postgres::Config);
    impl Drop for Resume {
        fn drop(&mut self) {
            if let Ok(mut c) = self.0.connect(postgres::NoTls) {
                let _ = c.batch_execute("SELECT pg_wal_replay_resume()");
            }
        }
    }
    let _resume = Resume(config.clone());
    let count = format!("SELECT count(*) FROM {}", cap.table);
    let replayed = |replica: &mut postgres::Client| {
        (0..200).any(|_| {
            let n: Option<i64> = replica.query_one(&count, &[]).ok().map(|r| r.get(0));
            n == Some(20) || {
                std::thread::sleep(std::time::Duration::from_millis(50));
                false
            }
        })
    };
    assert!(replayed(&mut replica), "the standby never had the table");
    replica
        .batch_execute("SELECT pg_wal_replay_pause()")
        .unwrap();
    let paused = (0..200).any(|_| {
        let state: String = replica
            .query_one("SELECT pg_get_wal_replay_pause_state()", &[])
            .unwrap()
            .get(0);
        state == "paused" || {
            std::thread::sleep(std::time::Duration::from_millis(50));
            false
        }
    });
    assert!(paused, "the standby's replay never paused");
    // The seed reads the standby.
    let yaml = std::fs::read_to_string(&spec)
        .unwrap()
        .replace(&format!("url: '{primary}'"), &format!("url: '{standby}'"));
    std::fs::write(&spec, yaml).unwrap();

    // Changed before the capture started: no change in the feed will correct a stale read of it.
    cap.db
        .batch_execute(&format!(
            "UPDATE {} SET status = 'before', amount = amount + 1, updated_at = now() WHERE id = 4",
            cap.table
        ))
        .unwrap();
    // The capture's first change, at the primary's WAL position once it committed.
    let row: Value = cap
        .db
        .query_one(
            &format!(
                "UPDATE {} SET status = 'after', updated_at = now() WHERE id = 3 RETURNING {ROW}",
                cap.table
            ),
            &[],
        )
        .unwrap()
        .get(0);
    let lsn: i64 = cap
        .db
        .query_one(
            "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint",
            &[],
        )
        .unwrap()
        .get(0);
    cap.lsn = lsn - 1;
    cap.emit("u", json!({ "id": 3 }), row);
    cap.seal();

    // Where the capture started is not known before its first change is read: no chunk.
    let doc = sync(&spec, &[]);
    assert_eq!(doc["sync"]["seed"]["rows_total"], 0, "{doc}");
    let waiting = doc["sync"]["seed"]["waiting"].as_str().unwrap_or_default();
    assert!(waiting.contains("first change"), "{doc}");
    // Known now, and the paused standby is behind it: still none.
    let doc = sync(&spec, &[]);
    assert_eq!(doc["sync"]["seed"]["rows_total"], 0, "{doc}");
    let waiting = doc["sync"]["seed"]["waiting"].as_str().unwrap_or_default();
    assert!(waiting.contains("behind the feed's first change"), "{doc}");

    // What a seed would have read meanwhile: row 4 as it was before the capture started.
    let stale: String = replica
        .query_one(
            &format!("SELECT status FROM {} WHERE id = 4", cap.table),
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(stale, "seeded", "the standby is behind the change to row 4");

    // Replaying again, it passes, and the seed reads what the primary had.
    replica
        .batch_execute("SELECT pg_wal_replay_resume()")
        .unwrap();
    let level = (0..20).any(|_| {
        let d = sync(&spec, &[]);
        std::thread::sleep(std::time::Duration::from_millis(100));
        d["sync"]["state"] == "level"
    });
    assert!(level, "never level");
    assert_eq!(
        table_rows(&out),
        cap.rows(),
        "the table is the primary's rows"
    );
}
