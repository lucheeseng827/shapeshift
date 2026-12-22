//! `shape --from kafka://…` through the binary, against a real broker: bounded runs repeated
//! until one reads nothing new land every record once, the offsets are in the table's
//! snapshot, and a run with nothing new writes nothing. Skipped unless `SS_KAFKA_BROKERS`
//! names a broker; a failure, not a skip, where `SS_LIVE_REQUIRED` says it is there.
#![cfg(feature = "kafka")]

use std::path::PathBuf;
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};
use shapeshift_kafka::{Client, Compression, Config, NewRecord};

fn brokers() -> Option<String> {
    let b = std::env::var("SS_KAFKA_BROKERS").ok();
    if b.is_none() && std::env::var_os("SS_LIVE_REQUIRED").is_some() {
        panic!("SS_KAFKA_BROKERS is not set, and SS_LIVE_REQUIRED says a broker is there");
    }
    b
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn run(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args(args)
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
fn bounded_drains_land_every_record_once_with_the_offsets_in_the_table() {
    let Some(b) = brokers() else { return };
    let c = Client::connect(Config::new(b.split(',').map(str::to_string))).unwrap();
    let topic = format!("cli-orders-{}-{}", std::process::id(), now_ms());
    c.create_topic(&topic, 2, &[]).unwrap();
    let put = |p: i32, ids: std::ops::Range<i64>| {
        let t0 = now_ms();
        let rs: Vec<NewRecord> = ids
            .map(|id| NewRecord {
                timestamp_ms: t0 + id,
                key: Some(format!("k{id}").into_bytes()),
                value: Some(json!({"id": id, "status": "paid"}).to_string().into_bytes()),
                headers: Vec::new(),
            })
            .collect();
        c.produce(&topic, p, &rs, Compression::Gzip).unwrap();
    };
    put(0, 0..70);
    put(1, 100..160);

    let dir =
        std::env::temp_dir().join(format!("ss-kafka-cli-{}-{}", std::process::id(), now_ms()));
    let table: PathBuf = dir.join("orders");
    let (url, t) = (
        format!("kafka://{b}/{topic}"),
        table.to_str().unwrap().to_string(),
    );
    let shape = |extra: &[&str]| {
        let mut args = vec![
            "shape",
            "--from",
            &url,
            "--output",
            &t,
            "--to",
            "iceberg",
            "--append",
            "--summary-json",
        ];
        args.extend_from_slice(extra);
        let o = run(&args);
        assert!(o.status.success(), "{}", text(&o));
        serde_json::from_slice::<Value>(&o.stdout).unwrap()
    };

    let mut news = Vec::new();
    for _ in 0..20 {
        let doc = shape(&["--max-records", "40"]);
        let n = doc["source"]["new"].as_u64().unwrap();
        news.push(n);
        if n == 0 {
            assert_eq!(
                doc["source"]["position"], doc["source"]["from"],
                "nothing new moves nothing"
            );
            assert_eq!(doc["rows"]["out"], 0);
            break;
        }
    }
    assert_eq!(
        news.iter().sum::<u64>(),
        130,
        "each record new once: {news:?}"
    );
    assert!(news.len() > 3, "the bound held: {news:?}");
    let inspect = text(&run(&["inspect", &t]));
    assert!(inspect.contains("total-records: 130"), "{inspect}");

    // The offsets are in the snapshot, named for the topic and the cluster.
    let meta = std::fs::read_dir(table.join("metadata"))
        .unwrap()
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.to_string_lossy().ends_with(".metadata.json"))
        .max()
        .unwrap();
    let m = std::fs::read_to_string(meta).unwrap();
    assert!(m.contains("shapeshift.source.kafka"), "{m}");
    assert!(m.contains(&format!("topic {topic} in cluster")), "{m}");

    // More arrives: the next run takes only that.
    put(1, 160..165);
    let doc = shape(&[]);
    assert_eq!(doc["source"]["new"], 5);
    assert_eq!(
        doc["source"]["position"],
        json!({"at": {"offsets": {"0": 70, "1": 65}, "turn": 0}})
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// The snapshots the table at `table` holds.
fn snapshots(table: &std::path::Path) -> Vec<Value> {
    let meta = std::fs::read_dir(table.join("metadata"))
        .unwrap()
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.to_string_lossy().ends_with(".metadata.json"))
        .max()
        .unwrap();
    let m: Value = serde_json::from_str(&std::fs::read_to_string(meta).unwrap()).unwrap();
    m["snapshots"].as_array().cloned().unwrap_or_default()
}

struct Topic {
    client: Client,
    brokers: String,
    name: String,
    dir: PathBuf,
}

impl Topic {
    fn new(name: &str) -> Option<Topic> {
        let brokers = brokers()?;
        let client = Client::connect(Config::new(brokers.split(',').map(str::to_string))).unwrap();
        let name = format!("cli-{name}-{}-{}", std::process::id(), now_ms());
        // Seven days' retention of its own, whatever the broker's default: the feed's headroom
        // is reckoned from it.
        client
            .create_topic(&name, 1, &[("retention.ms", "604800000")])
            .unwrap();
        let dir = std::env::temp_dir().join(format!("ss-kafka-cli-{name}"));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Some(Topic {
            client,
            brokers,
            name,
            dir,
        })
    }

    fn put(&self, ids: std::ops::Range<i64>) {
        let t0 = now_ms();
        let rs: Vec<NewRecord> = ids
            .map(|id| NewRecord {
                timestamp_ms: t0 + id,
                key: Some(format!("k{id}").into_bytes()),
                value: Some(json!({"id": id, "status": "paid"}).to_string().into_bytes()),
                headers: Vec::new(),
            })
            .collect();
        self.client
            .produce(&self.name, 0, &rs, Compression::None)
            .unwrap();
    }

    fn tombstones(&self, n: i64) {
        let rs: Vec<NewRecord> = (0..n)
            .map(|i| NewRecord {
                timestamp_ms: now_ms(),
                key: Some(format!("k{i}").into_bytes()),
                value: None,
                headers: Vec::new(),
            })
            .collect();
        self.client
            .produce(&self.name, 0, &rs, Compression::None)
            .unwrap();
    }

    /// A spec of this topic into the table `orders` beside it.
    fn spec(&self, start: &str, columns: bool) -> PathBuf {
        let path = self.dir.join(format!("spec-{start}-{columns}.yaml"));
        let columns = if columns {
            // Strict: the records are not read before the schema, so a run decides what to
            // commit only once they are drained.
            "schema: strict\ncolumns:\n  - { name: id, type: int64 }\n  - { name: status, type: string }\n"
        } else {
            ""
        };
        std::fs::write(
            &path,
            format!(
                "dataset: orders\nsource:\n  kafka: {{ brokers: [\"{}\"], topic: {}, start: {start} }}\n\
                 output: {{ format: iceberg, path: {} }}\n{columns}",
                self.brokers,
                self.name,
                self.dir.join("orders").display()
            ),
        )
        .unwrap();
        path
    }

    fn shape(&self, spec: &std::path::Path) -> std::process::Output {
        run(&[
            "shape",
            "--spec",
            spec.to_str().unwrap(),
            "--append",
            "--summary-json",
        ])
    }

    fn shaped(&self, spec: &std::path::Path) -> Value {
        let o = self.shape(spec);
        assert!(o.status.success(), "{}", text(&o));
        serde_json::from_slice(&o.stdout).unwrap()
    }
}

#[test]
fn a_run_past_tombstones_records_its_position_and_a_run_with_nothing_new_commits_nothing() {
    let Some(t) = Topic::new("tombstones") else {
        return;
    };
    let table = t.dir.join("orders");
    let spec = t.spec("earliest", false);
    t.put(0..10);
    assert_eq!(t.shaped(&spec)["source"]["new"], 10);
    let before = snapshots(&table).len();

    // Nothing new: nothing committed.
    let doc = t.shaped(&spec);
    assert_eq!(doc["source"]["new"], 0);
    assert_eq!(
        snapshots(&table).len(),
        before,
        "nothing new commits nothing"
    );

    // Only tombstones: no row, but the position moves, in an empty snapshot.
    t.tombstones(3);
    let doc = t.shaped(&spec);
    assert_eq!(doc["source"]["new"], 0);
    assert_eq!(doc["source"]["already_read"], 3);
    assert_eq!(
        doc["source"]["position"],
        json!({"at": {"offsets": {"0": 13}, "turn": 0}})
    );
    let after = snapshots(&table);
    assert_eq!(after.len(), before + 1);
    let last = &after[after.len() - 1]["summary"];
    assert_eq!(last["added-records"], "0", "{last}");
    assert!(
        last["shapeshift.source.kafka"]
            .as_str()
            .unwrap()
            .contains("\"0\":13"),
        "{last}"
    );

    // Retention then lets the tombstones go: no hole, since the table read past them.
    t.client.delete_records(&t.name, 0, 12).unwrap();
    let doc = t.shaped(&spec);
    assert_eq!(doc["source"]["new"], 0);
    t.put(20..22);
    assert_eq!(t.shaped(&spec)["source"]["new"], 2);
    let inspect = text(&run(&["inspect", table.to_str().unwrap()]));
    assert!(inspect.contains("total-records: 12"), "{inspect}");
}

#[test]
fn a_new_table_that_starts_at_the_latest_needs_columns_and_then_takes_only_what_comes_after() {
    let Some(t) = Topic::new("latest") else {
        return;
    };
    let table = t.dir.join("orders");
    t.put(0..10);

    // Nothing to infer columns from, and a position to keep: refused, saying what to do.
    let o = t.shape(&t.spec("latest", false));
    assert!(!o.status.success());
    assert!(text(&o).contains("declare `columns`"), "{}", text(&o));
    assert!(!table.exists(), "a refused run makes no table");

    // With columns, the first run makes the table at the topic's end.
    let spec = t.spec("latest", true);
    let doc = t.shaped(&spec);
    assert_eq!(doc["source"]["new"], 0);
    assert_eq!(
        doc["source"]["position"],
        json!({"at": {"offsets": {"0": 10}}})
    );
    assert_eq!(snapshots(&table).len(), 1);

    t.put(10..15);
    let doc = t.shaped(&spec);
    assert_eq!(doc["source"]["new"], 5);
    let inspect = text(&run(&["inspect", table.to_str().unwrap()]));
    assert!(inspect.contains("total-records: 5"), "{inspect}");
}

#[test]
fn a_filtered_topic_with_nothing_new_is_nothing_new_not_a_filter_that_kept_nothing() {
    let Some(t) = Topic::new("filtered") else {
        return;
    };
    let table = t.dir.join("orders");
    let spec = t.spec("earliest", false);
    let mut text_of = std::fs::read_to_string(&spec).unwrap();
    text_of.push_str("where: \"status = 'paid'\"\n");
    std::fs::write(&spec, text_of).unwrap();
    t.put(0..5);
    assert_eq!(t.shaped(&spec)["source"]["new"], 5);
    let before = snapshots(&table).len();
    let doc = t.shaped(&spec);
    assert_eq!(doc["source"]["new"], 0);
    assert_eq!(snapshots(&table).len(), before);
}

#[test]
fn with_declared_columns_a_run_with_nothing_new_commits_nothing_either() {
    let Some(t) = Topic::new("declared") else {
        return;
    };
    let table = t.dir.join("orders");
    let spec = t.spec("earliest", true);
    t.put(0..5);
    assert_eq!(t.shaped(&spec)["source"]["new"], 5);
    let before = snapshots(&table).len();
    for _ in 0..2 {
        let doc = t.shaped(&spec);
        assert_eq!(doc["source"]["new"], 0);
        assert_eq!(doc["source"]["position"], doc["source"]["from"]);
    }
    assert_eq!(snapshots(&table).len(), before, "idle runs commit nothing");
    // Past tombstones, the position still moves in a snapshot of its own.
    t.tombstones(2);
    assert_eq!(
        t.shaped(&spec)["source"]["position"],
        json!({"at": {"offsets": {"0": 7}, "turn": 0}})
    );
    assert_eq!(snapshots(&table).len(), before + 1);
}

#[test]
fn a_run_reports_its_feeds_state_lag_and_headroom_and_writes_them_as_metrics() {
    let Some(t) = Topic::new("feed") else { return };
    let spec = t.spec("earliest", true);
    let spec_s = spec.to_str().unwrap();
    t.put(0..30);

    // A bounded run leaves records waiting: catching up, with the oldest unread's age as lag.
    let o = run(&[
        "shape",
        "--spec",
        spec_s,
        "--append",
        "--summary-json",
        "--max-records",
        "10",
    ]);
    assert!(o.status.success(), "{}", text(&o));
    let doc: Value = serde_json::from_slice(&o.stdout).unwrap();
    let sync = &doc["sync"];
    assert_eq!(sync["state"], "catching-up", "{doc}");
    assert_eq!(
        sync["follow"]["position"],
        json!({"at": {"offsets": {"0": 10}, "turn": 0}})
    );
    assert_eq!(
        sync["follow"]["head"],
        json!({"at": {"offsets": {"0": 30}}})
    );
    assert_eq!(sync["lag"]["records"], 20);
    assert!(sync["lag"]["seconds"].as_f64().unwrap() >= 0.0, "{sync}");
    assert!(
        sync["capture"]["age_seconds"].as_f64().unwrap() < 600.0,
        "{sync}"
    );
    // The topic's retention, seven days, less the lag.
    let headroom = sync["headroom"]["seconds"]["retention"].as_f64().unwrap();
    assert!(headroom > 604_000.0 && headroom <= 604_800.0, "{sync}");

    // The rest: level, nothing waiting. Its numbers go to the metrics file too.
    let metrics = t.dir.join("run.prom");
    let o = run(&[
        "shape",
        "--spec",
        spec_s,
        "--append",
        "--summary-json",
        "--metrics-file",
        metrics.to_str().unwrap(),
    ]);
    assert!(o.status.success(), "{}", text(&o));
    let doc: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(doc["sync"]["state"], "level", "{doc}");
    assert_eq!(doc["sync"]["lag"], json!({"seconds": 0.0, "records": 0}));
    let m = std::fs::read_to_string(&metrics).unwrap();
    let labels = "dataset=\"orders\",command=\"shape\"";
    for line in [
        format!("shapeshift_sync_state{{{labels},state=\"level\"}} 1\n"),
        format!("shapeshift_sync_state{{{labels},state=\"catching-up\"}} 0\n"),
        format!("shapeshift_sync_lag_seconds{{{labels}}} 0\n"),
        format!("shapeshift_sync_lag_records{{{labels}}} 0\n"),
        format!("shapeshift_sync_headroom_seconds{{{labels},budget=\"retention\"}} 604800\n"),
    ] {
        assert!(m.contains(&line), "{line} in\n{m}");
    }
    assert!(m.contains("shapeshift_sync_capture_age_seconds{"), "{m}");

    // A run with nothing new still says where the feed is, in its text report as well: a
    // stopped capture looks like nothing new, and only the newest record's age tells them
    // apart.
    let o = run(&["shape", "--spec", spec_s, "--append"]);
    assert!(o.status.success(), "{}", text(&o));
    let out = text(&o);
    assert!(out.contains("nothing new"), "{out}");
    assert!(
        out.contains("  feed: level; lag 0.0 s, 0 waiting; newest record "),
        "{out}"
    );
    assert!(out.contains("(retention)"), "{out}");
}

#[test]
fn a_topic_over_tls_and_scram_is_drained_and_credentials_without_tls_need_insecure_source() {
    // The broker's SASL listeners and the CA its certificate is signed by: skipped unless set.
    let Ok(ca) = std::env::var("SS_KAFKA_CA") else {
        return;
    };
    let var = |n: &str| std::env::var(n).unwrap_or_else(|_| panic!("{n} is not set"));
    let (sasl_tls, sasl_plain) = (
        var("SS_KAFKA_SASL_TLS_BROKERS"),
        var("SS_KAFKA_SASL_BROKERS"),
    );
    let (user, password) = (var("SS_KAFKA_SASL_USER"), var("SS_KAFKA_SASL_PASSWORD"));
    let Some(t) = Topic::new("secure") else {
        return;
    };
    t.put(0..25);
    let spec = |brokers: &str, tls: bool| {
        let path = t.dir.join(format!("secure-{tls}.yaml"));
        let tls = if tls {
            format!(", tls: {{ ca_file: \"{ca}\" }}")
        } else {
            String::new()
        };
        std::fs::write(
            &path,
            format!(
                "dataset: orders\nsource:\n  kafka: {{ brokers: [\"{brokers}\"], topic: {}{tls}, \
                 sasl: {{ mechanism: scram-sha-512, username: {user}, password_env: \
                 SS_TEST_KAFKA_PASSWORD }} }}\noutput: {{ format: iceberg, path: {} }}\n",
                t.name,
                t.dir.join("orders").display()
            ),
        )
        .unwrap();
        path
    };
    let shape = |spec: &std::path::Path, extra: &[&str], password: Option<&str>| {
        let mut c = Command::new(env!("CARGO_BIN_EXE_shapeshift"));
        c.args([
            "shape",
            "--spec",
            spec.to_str().unwrap(),
            "--append",
            "--summary-json",
        ]);
        c.args(extra);
        match password {
            Some(p) => c.env("SS_TEST_KAFKA_PASSWORD", p),
            None => c.env_remove("SS_TEST_KAFKA_PASSWORD"),
        };
        c.output().unwrap()
    };

    // Over TLS, authenticated: every record lands.
    let o = shape(&spec(&sasl_tls, true), &[], Some(&password));
    assert!(o.status.success(), "{}", text(&o));
    let doc: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(doc["source"]["new"], 25);

    // The password's variable unset: said by name.
    let o = shape(&spec(&sasl_tls, true), &[], None);
    assert!(!o.status.success());
    assert!(text(&o).contains("SS_TEST_KAFKA_PASSWORD"), "{}", text(&o));

    // Credentials over plaintext: refused, unless the run allows it.
    let plain = spec(&sasl_plain, false);
    let o = shape(&plain, &[], Some(&password));
    assert!(!o.status.success());
    assert!(text(&o).contains("--insecure-source"), "{}", text(&o));
    t.put(25..30);
    let o = shape(&plain, &["--insecure-source"], Some(&password));
    assert!(o.status.success(), "{}", text(&o));
    let doc: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(doc["source"]["new"], 5);
}

#[test]
fn a_feed_with_no_version_of_its_own_is_versioned_by_its_offsets() {
    let Some(t) = Topic::new("arrival") else {
        return;
    };
    let send = |changes: &[Value]| {
        let t0 = now_ms();
        let rs: Vec<NewRecord> = changes
            .iter()
            .enumerate()
            .map(|(i, v)| {
                let id = v["after"]["id"].as_i64().or(v["before"]["id"].as_i64());
                NewRecord {
                    timestamp_ms: t0 + i as i64,
                    key: Some(json!({ "id": id }).to_string().into_bytes()),
                    value: Some(v.to_string().into_bytes()),
                    headers: Vec::new(),
                }
            })
            .collect();
        t.client
            .produce(&t.name, 0, &rs, Compression::None)
            .unwrap();
    };
    // Debezium's envelope as Flink's `debezium-json` writes it: no `source`, so no version.
    send(&[
        json!({"op": "c", "before": null, "after": {"id": 1, "status": "new"}}),
        json!({"op": "c", "before": null, "after": {"id": 2, "status": "new"}}),
        json!({"op": "u", "before": {"id": 1, "status": "new"}, "after": {"id": 1, "status": "paid"}}),
    ]);
    let spec = |name: &str, version_from: &str| {
        let path = t.dir.join(format!("{name}.yaml"));
        std::fs::write(
            &path,
            format!(
                "dataset: orders\nsource:\n  kafka: {{ brokers: [\"{}\"], topic: {}, metadata: {{ \
                 partition: kafka_partition, offset: kafka_offset }} }}\nchanges: {{ op: op, \
                 insert: [c], update: [u], delete: [d], row: after, key_from: before, order_by: \
                 [kafka_offset] }}\ncolumns:\n  - {{ name: id, type: int64 }}\n  - {{ name: \
                 status, type: string }}\n  - {{ name: kafka_offset, type: int64, from: \
                 \"{version_from}\" }}\noutput: {{ format: iceberg, path: {}, merge_on: [id] }}\n",
                t.brokers,
                t.name,
                t.dir.join(name).display()
            ),
        )
        .unwrap();
        path
    };
    let shape = |spec: &std::path::Path| {
        run(&["shape", "--spec", spec.to_str().unwrap(), "--summary-json"])
    };

    let arrival = spec("orders", "$.kafka_offset");
    let o = shape(&arrival);
    assert!(o.status.success(), "{}", text(&o));
    let doc: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(
        (&doc["changes"]["inserts"], &doc["changes"]["updates"]),
        (&json!(2), &json!(1)),
        "{doc}"
    );

    // A delete carries the row as it was; its version is the record's own offset, newer than
    // the live row's, so it applies.
    send(&[json!({"op": "d", "before": {"id": 2, "status": "new"}, "after": null})]);
    let o = shape(&arrival);
    assert!(o.status.success(), "{}", text(&o));
    let doc: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(
        (&doc["rows"]["deleted"], &doc["rows"]["stale"]),
        (&json!(1), &json!(0)),
        "{doc}"
    );

    // The version read from the row instead: refused, since a delete's row is the live row's.
    let o = shape(&spec("from-row", "kafka_offset"));
    assert!(!o.status.success());
    assert!(text(&o).contains("is read from the row"), "{}", text(&o));
}

#[test]
fn a_raw_copy_lands_every_record_as_bytes_and_its_commits_say_where_it_has_holes() {
    let Some(t) = Topic::new("raw") else {
        return;
    };
    let table = t.dir.join("copy");
    let spec = t.dir.join("raw.yaml");
    std::fs::write(
        &spec,
        format!(
            "dataset: copy\nsource:\n  kafka: {{ brokers: [\"{}\"], topic: {}, format: raw }}\n\
             output: {{ format: iceberg, path: {} }}\n",
            t.brokers,
            t.name,
            table.display()
        ),
    )
    .unwrap();
    t.put(0..5);
    t.tombstones(2);
    // Every byte value in a key and a value, and headers, one with a null value.
    let every: Vec<u8> = (0..=255).collect();
    t.client
        .produce(
            &t.name,
            0,
            &[NewRecord {
                timestamp_ms: now_ms(),
                key: Some(every.iter().rev().copied().collect()),
                value: Some(every.clone()),
                headers: vec![("h".into(), Some(vec![0, 255])), ("n".into(), None)],
            }],
            Compression::None,
        )
        .unwrap();
    let doc = t.shaped(&spec);
    // Tombstones are rows of a raw copy.
    assert_eq!(doc["source"]["new"], 8, "{doc}");
    assert_eq!(doc["rows"]["out"], 8, "{doc}");
    assert!(doc["source"].get("holes").is_none(), "{doc}");

    // The schema is the record's own, partitioned by the record's partition.
    let meta = std::fs::read_dir(table.join("metadata"))
        .unwrap()
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.to_string_lossy().ends_with(".metadata.json"))
        .max()
        .unwrap();
    let m: Value = serde_json::from_str(&std::fs::read_to_string(meta).unwrap()).unwrap();
    let fields: Vec<(String, String, bool)> = m["schemas"].as_array().unwrap().last().unwrap()
        ["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| {
            (
                f["name"].as_str().unwrap().to_string(),
                f["type"].as_str().unwrap().to_string(),
                f["required"].as_bool().unwrap(),
            )
        })
        .collect();
    let want: Vec<(String, String, bool)> = [
        ("partition", "long", true),
        ("offset", "long", true),
        ("timestamp_ms", "long", true),
        ("key", "binary", false),
        ("value", "binary", false),
        ("headers", "string", true),
    ]
    .iter()
    .map(|(n, ty, r)| (n.to_string(), ty.to_string(), *r))
    .collect();
    assert_eq!(fields, want);
    let spec_fields = &m["partition-specs"].as_array().unwrap().last().unwrap()["fields"];
    assert_eq!(spec_fields[0]["transform"], "identity", "{spec_fields}");
    let last = &snapshots(&table).last().unwrap()["summary"].clone();
    assert_eq!(last["shapeshift.copy.holes"], "[]", "{last}");
    assert_eq!(
        last["shapeshift.copy.timestamp-types"], "CreateTime",
        "{last}"
    );

    // Retention lets go of offsets the copy has not read: the run goes on past them, and its
    // report and its commit name the hole.
    t.put(10..20);
    t.client.delete_records(&t.name, 0, 12).unwrap();
    let doc = t.shaped(&spec);
    assert_eq!(doc["source"]["new"], 6, "{doc}");
    assert_eq!(
        doc["source"]["holes"],
        json!([{"partition": 0, "from": 8, "to": 12}]),
        "{doc}"
    );
    let last = &snapshots(&table).last().unwrap()["summary"].clone();
    assert_eq!(
        last["shapeshift.copy.holes"], r#"[{"partition":0,"from":8,"to":12}]"#,
        "{last}"
    );
    let inspect = text(&run(&["inspect", table.to_str().unwrap()]));
    assert!(inspect.contains("total-records: 14"), "{inspect}");

    // What a raw copy cannot be.
    for (extra, says) in [
        ("columns:\n  - { name: id, type: int64 }\n", "fixed schema"),
        ("output_merge", "output.merge_on"),
    ] {
        let bad = t.dir.join("bad.yaml");
        let text_of = std::fs::read_to_string(&spec).unwrap();
        let body = if extra == "output_merge" {
            text_of.replace("format: iceberg,", "format: iceberg, merge_on: [offset],")
        } else {
            format!("{text_of}{extra}")
        };
        std::fs::write(&bad, body).unwrap();
        let o = t.shape(&bad);
        assert!(!o.status.success(), "{}", text(&o));
        assert!(text(&o).contains(says), "{says}: {}", text(&o));
    }
}
