//! `shapeshift job` through the binary, on a Spark Structured Streaming query's checkpoint:
//! the one in `spark-checkpoint/`, written by Spark 4.0.1 (a rate source into Parquet,
//! `examples/job/spark_rate_query.py`, five batches), copied and aged as each case needs. Its
//! report, the bound that fails it (exit 1), a batch in flight, a checkpoint that is not there,
//! a Kafka source's offsets, and specs it refuses (exit 2).
//!
//! With `SS_SPARK_PYTHON` naming a Python that has PySpark, a live query is read as it runs.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, SystemTime};

use serde_json::{json, Value};

const QUERY: &str = "f33ee32b-5365-4982-bb9d-12b622eda0f8";

fn fixture() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/spark-checkpoint")
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let at = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_dir(&e.path(), &at);
        } else {
            std::fs::copy(e.path(), &at).unwrap();
        }
    }
}

/// A fresh copy of the checkpoint, every file written `age` ago: `checkpoint` in a directory of
/// its own, which its spec is written beside and which a test removes whole.
fn checkpoint(name: &str, age: Duration) -> PathBuf {
    let home = std::env::temp_dir().join(format!("ss-job-spark-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&home);
    let dir = home.join("checkpoint");
    copy_dir(&fixture(), &dir);
    for sub in ["offsets", "commits"] {
        for e in std::fs::read_dir(dir.join(sub)).unwrap() {
            written_ago(&e.unwrap().path(), age);
        }
    }
    dir
}

fn written_ago(path: &Path, age: Duration) {
    std::fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(SystemTime::now() - age)
        .unwrap();
}

fn spec(dir: &Path, body: &str) -> PathBuf {
    let path = dir.with_extension("yaml");
    std::fs::write(&path, body).unwrap();
    path
}

fn spark_spec(ckpt: &Path) -> PathBuf {
    spec(
        ckpt,
        &format!("job:\n  spark: {{checkpoint: '{}'}}\n", ckpt.display()),
    )
}

fn job(spec: &Path, extra: &[&str]) -> (i32, Value, String) {
    let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args(["job", "--spec", spec.to_str().unwrap(), "--summary-json"])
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
fn a_query_s_checkpoint_says_what_it_committed_when_and_where_its_source_stands() {
    let ckpt = checkpoint("fresh", Duration::from_secs(5));
    let s = spark_spec(&ckpt);
    let (code, doc, err) = job(&s, &["--max-checkpoint-age", "10m"]);
    assert_eq!(code, 0, "{doc} {err}");
    assert_eq!(
        (
            doc["command"].clone(),
            doc["engine"].clone(),
            doc["ok"].clone()
        ),
        (json!("job"), json!("spark"), json!(true))
    );
    assert_eq!(doc["found"], true);
    assert_eq!(doc["query"]["id"], QUERY);
    assert_eq!(
        doc["batches"],
        json!({ "planned": 4, "committed": 4, "commits_kept": 5, "in_flight": null }),
        "{doc}"
    );
    let latest = &doc["checkpoints"]["latest"];
    assert_eq!(latest["id"], 4);
    let age = latest["age_seconds"].as_f64().unwrap();
    assert!((4.0..60.0).contains(&age), "{doc}");
    // When batch 4 was planned, by the driver's clock, from its offsets.
    assert_eq!(latest["planned_at"], "2026-11-29T17:18:54.001Z");
    // The rate source's offset as Spark wrote it; not a Kafka source, so no lag is told.
    assert_eq!(
        doc["sources"],
        json!([{ "index": 0, "kind": "other", "offset": 6 }])
    );
    assert_eq!(doc["lag"], Value::Null);
    assert_eq!(doc["unread"], json!([]), "the checksum files are no batch");

    // The same, by its `file://` URL (through the object store, in a build that has one).
    let (code, by_url, _) = job(
        &spec(
            &ckpt,
            &format!(
                "job:\n  spark: {{checkpoint: 'file://{}'}}\n",
                ckpt.display()
            ),
        ),
        &["--max-checkpoint-age", "10m"],
    );
    assert_eq!(code, 0, "{by_url}");
    assert_eq!(by_url["batches"], doc["batches"]);
    assert_eq!(by_url["sources"], doc["sources"]);

    // The text report.
    let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args(["job", "--spec", s.to_str().unwrap()])
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&o.stdout);
    assert!(
        text.contains(&format!("query {QUERY}")) && text.contains("batch 4 committed"),
        "{text}"
    );
    let _ = std::fs::remove_dir_all(ckpt.parent().unwrap());
}

#[test]
fn a_query_that_has_not_committed_within_the_bound_fails_the_look() {
    let ckpt = checkpoint("stale", Duration::from_secs(3600));
    let s = spark_spec(&ckpt);
    let (code, doc, _) = job(&s, &["--max-checkpoint-age", "10m"]);
    assert_eq!(code, 1, "{doc}");
    assert_eq!(doc["ok"], false);
    let why = doc["unhealthy"][0].as_str().unwrap();
    assert!(
        why.contains("its latest batch (4) committed 3600s ago, past --max-checkpoint-age 600s"),
        "{why}"
    );
    // Unbounded, the age is reported and never fails.
    let (code, doc, _) = job(&s, &[]);
    assert_eq!(code, 0, "{doc}");

    // A batch planned and not committed: in flight, the latest committed the one before.
    std::fs::remove_file(ckpt.join("commits/4")).unwrap();
    let (code, doc, _) = job(&s, &[]);
    assert_eq!(code, 0, "{doc}");
    assert_eq!(doc["batches"]["committed"], 3);
    assert_eq!(doc["batches"]["in_flight"]["id"], 4);
    assert_eq!(
        doc["batches"]["in_flight"]["planned_at"],
        "2026-11-29T17:18:54.001Z"
    );
    assert_eq!(doc["sources"][0]["offset"], 4, "where batch 3 left it");

    // None committed at all: under a bound, it fails.
    for e in std::fs::read_dir(ckpt.join("commits")).unwrap() {
        std::fs::remove_file(e.unwrap().path()).unwrap();
    }
    let (code, doc, _) = job(&s, &["--max-checkpoint-age", "10m"]);
    assert_eq!(code, 1, "{doc}");
    assert_eq!(doc["unhealthy"][0], "the query has committed no batch yet");
    assert_eq!(doc["batches"]["in_flight"]["id"], 4);
    let _ = std::fs::remove_dir_all(ckpt.parent().unwrap());
}

#[test]
fn no_checkpoint_there_is_said_and_fails() {
    let dir = std::env::temp_dir().join(format!("ss-job-spark-none-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (code, doc, _) = job(&spark_spec(&dir.join("nothing")), &[]);
    assert_eq!(code, 1, "{doc}");
    assert_eq!(doc["found"], false);
    assert!(
        doc["unhealthy"][0]
            .as_str()
            .unwrap()
            .starts_with("no streaming query's checkpoint at"),
        "{doc}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_kafka_source_s_offsets_are_read_per_partition_and_its_lag_is_not_guessed() {
    let ckpt = checkpoint("kafka", Duration::from_secs(3600));
    // Batch 5 of a query with a Kafka source, in the form Spark's Kafka source writes its
    // offsets (topic, partition, the next offset read).
    std::fs::write(
        ckpt.join("offsets/5"),
        "v1\n{\"batchWatermarkMs\":0,\"batchTimestampMs\":1795972736000,\"conf\":{}}\n\
         {\"orders\":{\"1\":1180,\"0\":1200}}",
    )
    .unwrap();
    std::fs::write(ckpt.join("commits/5"), "v1\n{\"nextBatchWatermarkMs\":0}").unwrap();
    written_ago(&ckpt.join("commits/5"), Duration::from_secs(3600));
    let (code, doc, _) = job(&spark_spec(&ckpt), &["--max-checkpoint-age", "10m"]);
    // Without `kafka`, its lag is not known, so an old commit is not taken for an idle query.
    assert_eq!(code, 1, "{doc}");
    assert_eq!(
        doc["sources"],
        json!([{ "index": 0, "kind": "kafka", "topics": [{ "topic": "orders",
            "partitions": [{ "partition": 0, "offset": 1200 }, { "partition": 1, "offset": 1180 }],
            "lag": null }] }]),
        "{doc}"
    );
    assert_eq!(doc["lag"], Value::Null);

    // With brokers that do not answer: the lag is not read, and that is said.
    let s = spec(
        &ckpt,
        &format!(
            "job:\n  spark: {{checkpoint: '{}', kafka: {{brokers: ['127.0.0.1:1']}}}}\n",
            ckpt.display()
        ),
    );
    let (code, doc, _) = job(&s, &["--max-checkpoint-age", "10m"]);
    assert_eq!(code, 1, "{doc}");
    let unread = doc["unread"][0].as_str().unwrap_or_default();
    assert!(unread.starts_with("orders's lag: "), "{doc}");
    if cfg!(not(feature = "kafka")) {
        assert!(unread.contains("--features kafka"), "{unread}");
    }
    let _ = std::fs::remove_dir_all(ckpt.parent().unwrap());
}

#[test]
fn a_spec_that_names_no_one_job_or_holds_a_credential_is_refused() {
    let ckpt = checkpoint("specs", Duration::from_secs(5));
    for (body, says) in [
        (
            format!(
                "job:\n  spark: {{checkpoint: '{}'}}\n  flink: {{url: 'http://x:8081', job: j}}\n",
                ckpt.display()
            ),
            "not both",
        ),
        ("job: {}\n".to_string(), "names no job"),
        (
            "job:\n  spark: {checkpoint: ' '}\n".to_string(),
            "checkpoint location",
        ),
        (
            "job:\n  spark: {checkpoint: 's3://key:secret@bucket/ckpt'}\n".to_string(),
            "no user info or query",
        ),
        (
            format!(
                "job:\n  spark: {{checkpoint: '{}', kafka: {{brokers: [nohost]}}}}\n",
                ckpt.display()
            ),
            "job.spark.kafka.brokers",
        ),
    ] {
        let (code, _, err) = job(&spec(&ckpt, &body), &[]);
        assert_eq!(code, 2, "{body}: {err}");
        assert!(err.contains(says), "{says}: {err}");
    }
    #[cfg(not(feature = "object_store"))]
    {
        let (code, _, err) = job(
            &spec(&ckpt, "job:\n  spark: {checkpoint: 's3://bucket/ckpt'}\n"),
            &[],
        );
        assert_eq!(code, 2, "{err}");
        assert!(err.contains("--features object_store"), "{err}");
    }
    // A log in a version this does not read: said, not guessed at.
    std::fs::write(ckpt.join("offsets/4"), "v9\n{}\n6").unwrap();
    let (code, doc, _) = job(&spark_spec(&ckpt), &[]);
    assert_eq!(code, 0, "{doc}");
    assert!(
        doc["unread"][0]
            .as_str()
            .unwrap()
            .contains("in log version v9"),
        "{doc}"
    );
    let _ = std::fs::remove_dir_all(ckpt.parent().unwrap());
}

/// A live query, read as it runs: its commits keep coming, then stop when it stops.
#[cfg(unix)]
#[test]
fn a_running_query_is_read_as_it_commits() {
    let Ok(python) = std::env::var("SS_SPARK_PYTHON") else {
        return;
    };
    let dir = std::env::temp_dir().join(format!("ss-job-spark-live-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let ckpt = dir.join("checkpoint");
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../examples/job/spark_rate_query.py");
    // In a process group of its own, so the JVM goes with it should it have to be killed.
    use std::os::unix::process::CommandExt;
    let query = Command::new(python)
        .process_group(0)
        .arg(&script)
        .arg(dir.join("out"))
        .arg(&ckpt)
        // Its seconds: Spark's start (10 s or more on a slow host), then five commits at the
        // script's 2 s trigger, with room to spare.
        .arg("30")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    // Whatever ends the test, a panic included, the query's process group goes with it.
    struct Group(std::process::Child);
    impl Drop for Group {
        fn drop(&mut self) {
            // The group whatever became of the script: its JVM may outlive it.
            let _ = Command::new("kill")
                .args(["-KILL", "--", &format!("-{}", self.0.id())])
                .stderr(std::process::Stdio::null())
                .status();
            let _ = self.0.wait();
        }
    }
    let query = Group(query);
    let s = spark_spec(&ckpt);
    // Wait for its first commit, then watch it commit more.
    let mut seen = Vec::new();
    for _ in 0..90 {
        std::thread::sleep(Duration::from_secs(1));
        let (code, doc, _) = job(&s, &["--max-checkpoint-age", "15s"]);
        if let Some(m) = doc["batches"]["committed"].as_u64() {
            assert_eq!(code, 0, "a running query commits within the bound: {doc}");
            seen.push(m);
            if seen.len() >= 5 {
                break;
            }
        }
    }
    // Seen what it came for: the query's whole group goes, JVM included.
    drop(query);
    assert!(
        seen.len() >= 5 && seen.last() > seen.first(),
        "commits seen as it ran: {seen:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
