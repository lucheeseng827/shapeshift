//! `shapeshift lag` through the binary, where no broker is needed: what it refuses, and that a
//! look it could not make exits 2 with a JSON error, never 1 (a lag past `--max-lag`). Its
//! numbers against a real broker are `shapeshift-source-kafka`'s live test of `group_lag`.

use std::fs;
use std::path::PathBuf;
use std::process::{Command, Output};

use serde_json::Value;

fn workdir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("ss-lag-cli-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    fs::create_dir_all(&d).unwrap();
    d
}

fn lag(spec: &str, extra: &[&str]) -> Output {
    let d = workdir("spec");
    let path = d.join("stream.yaml");
    fs::write(&path, spec).unwrap();
    let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .arg("lag")
        .arg("--spec")
        .arg(&path)
        .args(["--group", "flink-orders", "--summary-json"])
        .args(extra)
        .output()
        .unwrap();
    let _ = fs::remove_dir_all(&d);
    o
}

fn error_of(o: &Output) -> Value {
    assert_eq!(
        o.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&o.stderr)
    );
    let v: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(
        (v["command"].as_str(), v["ok"].as_bool()),
        (Some("lag"), Some(false)),
        "{v}"
    );
    v
}

#[test]
fn a_lag_that_could_not_be_read_exits_2_with_a_json_error() {
    // A spec with no topic to read the lag of.
    let v = error_of(&lag("dataset: orders\nsource: {format: jsonl}\n", &[]));
    assert!(
        v["error"]["message"]
            .as_str()
            .unwrap()
            .contains("has no `source.kafka`"),
        "{v}"
    );
    // Or none at all: the same message, not a parser's.
    let v = error_of(&lag("dataset: orders\n", &[]));
    assert!(
        v["error"]["message"]
            .as_str()
            .unwrap()
            .contains("has no `source.kafka`"),
        "{v}"
    );
    // A broker that is not there (or, in a build without the Kafka client, no client at all).
    let unreachable = "source:\n  kafka: {brokers: ['127.0.0.1:1'], topic: orders}\n";
    let v = error_of(&lag(unreachable, &["--max-lag", "10"]));
    let message = v["error"]["message"].as_str().unwrap();
    if cfg!(feature = "kafka") {
        assert_eq!(v["error"]["kind"], "source", "{v}");
    } else {
        assert!(message.contains("--features kafka"), "{v}");
    }
    // A host the run may not reach is refused before anything is asked of it.
    if cfg!(feature = "kafka") {
        let o = lag(unreachable, &["--source-hosts", "kafka.internal:9092"]);
        let v = error_of(&o);
        assert!(
            v["error"]["message"]
                .as_str()
                .unwrap()
                .contains("127.0.0.1"),
            "{v}"
        );
    }
}
