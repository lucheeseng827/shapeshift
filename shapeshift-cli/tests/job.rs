//! `shapeshift job` through the binary, against a JobManager's REST API as Flink serves it (a
//! fake one on loopback, answering the endpoints the look reads): its report, the bounds that
//! fail it (exit 1), and a look it could not make (exit 2, a JSON error).

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};

const RUNNING: &str = "a1b2c3d4e5f60718293a4b5c6d7e8f90";
const OLD: &str = "0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f";
/// Listed by the overview, its details gone (cancelled and purged between the two reads).
const VANISHED: &str = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
const SOURCE: &str = "cbc357ccb763df2852fee8c4fc7d55f2";
const SINK: &str = "6d2677a0ecc3fd8df0b72ec675edf8f4";

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

/// A JobManager on loopback: `orders-enrich` running (and an older run of it failed), its
/// source under high backpressure. With `checkpointing` off, its checkpoints answer 404, as
/// Flink's do.
fn jobmanager(checkpointing: bool) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut line = String::new();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            if reader.read_line(&mut line).is_err() {
                continue;
            }
            // The rest of the request's head.
            loop {
                let mut h = String::new();
                if reader.read_line(&mut h).unwrap_or(0) == 0 || h == "\r\n" {
                    break;
                }
            }
            let path = line.split_whitespace().nth(1).unwrap_or("/").to_string();
            let now = now_ms();
            let (status, body) = match path.as_str() {
                "/jobs/overview" => (
                    200,
                    json!({ "jobs": [
                    { "jid": OLD, "name": "orders-enrich", "state": "FAILED",
                      "start-time": now - 86_400_000, "duration": 3_600_000 },
                    { "jid": RUNNING, "name": "orders-enrich", "state": "RUNNING",
                      "start-time": now - 7_200_000, "duration": 7_200_000 },
                    { "jid": VANISHED, "name": "payments-old", "state": "CANCELED",
                      "start-time": now - 9_000_000, "duration": 1_000 },
                ] }),
                ),
                p if p == format!("/jobs/{OLD}") => (
                    200,
                    json!({ "jid": OLD, "name": "orders-enrich", "state": "FAILED", "vertices": [] }),
                ),
                p if p == format!("/jobs/{RUNNING}") => (
                    200,
                    json!({
                        "jid": RUNNING, "name": "orders-enrich", "state": "RUNNING",
                        "vertices": [
                            { "id": SOURCE, "name": "Source: orders", "status": "RUNNING",
                              "parallelism": 4,
                              "metrics": { "read-records": 0, "write-records": 120_000 } },
                            { "id": SINK, "name": "Sink: lake", "status": "RUNNING",
                              "parallelism": 2,
                              "metrics": { "read-records": 119_500, "write-records": 0 } },
                        ],
                    }),
                ),
                p if p == format!("/jobs/{RUNNING}/checkpoints") && checkpointing => (
                    200,
                    json!({
                        "counts": { "restored": 0, "total": 241, "in_progress": 1,
                                    "completed": 238, "failed": 2 },
                        "latest": {
                            "completed": { "id": 240, "latest_ack_timestamp": now - 20_000,
                                           "trigger_timestamp": now - 21_000,
                                           "end_to_end_duration": 1_400, "state_size": 52_428_800 },
                            "failed": { "id": 233, "failure_timestamp": now - 900_000,
                                        "failure_message": "Checkpoint expired before completing." },
                            "savepoint": null, "restored": null,
                        },
                    }),
                ),
                p if p == format!("/jobs/{RUNNING}/checkpoints") => (
                    404,
                    json!({
                    "errors": ["Checkpointing has not been enabled."] }),
                ),
                p if p == format!("/jobs/{RUNNING}/metrics?get=numRestarts") => {
                    (200, json!([{ "id": "numRestarts", "value": "3" }]))
                }
                p if p == format!("/jobs/{RUNNING}/vertices/{SOURCE}/backpressure") => {
                    (200, json!({ "status": "ok", "backpressure-level": "high" }))
                }
                // Without checkpointing, the sink's backpressure is refused too: an answer about an
                // operator that fails is said, and the look stands.
                p if p == format!("/jobs/{RUNNING}/vertices/{SINK}/backpressure")
                    && !checkpointing =>
                {
                    (403, json!({ "errors": ["Forbidden."] }))
                }
                p if p == format!("/jobs/{RUNNING}/vertices/{SINK}/backpressure") => {
                    (200, json!({ "status": "ok", "backpressure-level": "ok" }))
                }
                _ => (404, json!({ "errors": ["Not found."] })),
            };
            let text = body.to_string();
            let _ = write!(
                stream,
                "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}",
                text.len()
            );
        }
    });
    port
}

fn spec_file(name: &str, job: &str, port: u16) -> PathBuf {
    let d = std::env::temp_dir().join(format!("ss-job-cli-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    let p = d.join("job.yaml");
    std::fs::write(
        &p,
        format!("job:\n  flink: {{url: 'http://127.0.0.1:{port}', job: {job}}}\n"),
    )
    .unwrap();
    p
}

fn job(spec: &PathBuf, extra: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .arg("job")
        .arg("--spec")
        .arg(spec)
        .arg("--summary-json")
        .args(extra)
        .output()
        .unwrap()
}

fn report(o: &Output, exit: i32) -> Value {
    assert_eq!(
        o.status.code(),
        Some(exit),
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
    let v: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(v["command"], "job", "{v}");
    v
}

#[test]
fn a_flink_jobs_health_is_read_from_its_jobmanager() {
    let port = jobmanager(true);
    let spec = spec_file("health", "orders-enrich", port);
    if !cfg!(feature = "http") {
        let v = report(&job(&spec, &[]), 2);
        assert!(
            v["error"]["message"]
                .as_str()
                .unwrap()
                .contains("--features http"),
            "{v}"
        );
        return;
    }
    // The running one of that name, with what it has done.
    let v = report(&job(&spec, &[]), 0);
    assert_eq!(
        (v["ok"].as_bool(), v["state"].as_str()),
        (Some(true), Some("RUNNING")),
        "{v}"
    );
    assert_eq!(v["job"]["id"], RUNNING);
    assert_eq!(v["engine"], "flink");
    assert_eq!(v["restarts"], 3);
    assert_eq!(v["checkpoints"]["completed"], 238);
    assert_eq!(v["checkpoints"]["failed"], 2);
    let age = v["checkpoints"]["latest"]["age_seconds"].as_f64().unwrap();
    assert!((19.0..60.0).contains(&age), "{v}");
    assert_eq!(
        v["checkpoints"]["latest_failed"]["message"],
        "Checkpoint expired before completing."
    );
    assert_eq!(v["backpressure"]["high"], json!(["Source: orders"]));
    assert_eq!(v["vertices"][1]["records_in"], 119_500);
    assert_eq!(v["vertices"][0]["backpressure"], "high");

    // Its checkpoint older than the bound: exit 1, the report saying why.
    let v = report(&job(&spec, &["--max-checkpoint-age", "5s"]), 1);
    assert_eq!(v["ok"], false);
    assert!(
        v["unhealthy"][0]
            .as_str()
            .unwrap()
            .contains("past --max-checkpoint-age"),
        "{v}"
    );
    assert_eq!(
        report(&job(&spec, &["--max-checkpoint-age", "10m"]), 0)["ok"],
        true
    );

    // By id, the failed run: not running, exit 1 whatever the bounds.
    let v = report(&job(&spec_file("failed", OLD, port), &[]), 1);
    assert_eq!(
        (v["state"].as_str(), v["found"].as_bool()),
        (Some("FAILED"), Some(true)),
        "{v}"
    );
    // Listed, then gone before its details were read: not there, and said why.
    let v = report(&job(&spec_file("vanished", VANISHED, port), &[]), 1);
    assert_eq!(
        (v["state"].as_str(), v["found"].as_bool()),
        (Some("NOT_FOUND"), Some(false)),
        "{v}"
    );
    assert!(
        v["unread"][0].as_str().unwrap().contains("then not found"),
        "{v}"
    );
    // A job the cluster does not have.
    let v = report(&job(&spec_file("gone", "payments", port), &[]), 1);
    assert_eq!(
        (v["state"].as_str(), v["found"].as_bool()),
        (Some("NOT_FOUND"), Some(false))
    );

    // A host the look may not reach: refused before anything is asked of it (exit 2).
    let v = report(&job(&spec, &["--source-hosts", "flink.internal:8081"]), 2);
    assert_eq!(v["ok"], false);
    assert!(
        v["error"]["message"]
            .as_str()
            .unwrap()
            .contains("127.0.0.1"),
        "{v}"
    );
}

#[test]
fn a_job_with_no_checkpointing_says_so_and_fails_only_a_bound_on_it() {
    if !cfg!(feature = "http") {
        return;
    }
    let port = jobmanager(false);
    let spec = spec_file("unchecked", "orders-enrich", port);
    let v = report(&job(&spec, &[]), 0);
    assert_eq!(
        (v["checkpointing"].as_bool(), v["checkpoints"].is_null()),
        (Some(false), true),
        "{v}"
    );
    assert!(
        v["unread"][0]
            .as_str()
            .unwrap()
            .starts_with("the backpressure of Sink: lake"),
        "{v}"
    );
    assert_eq!(v["backpressure"]["high"], json!(["Source: orders"]));
    let v = report(&job(&spec, &["--max-checkpoint-age", "10m"]), 1);
    assert!(
        v["unhealthy"][0].as_str().unwrap().contains("not enabled"),
        "{v}"
    );
}

#[test]
fn an_endpoint_that_is_no_jobmanager_or_a_spec_with_no_job_exits_2() {
    let d = std::env::temp_dir().join(format!("ss-job-cli-{}-nojob", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    let p = d.join("job.yaml");
    std::fs::write(&p, "dataset: orders\n").unwrap();
    let v = report(&job(&p, &[]), 2);
    assert!(
        v["error"]["message"]
            .as_str()
            .unwrap()
            .contains("has no `job`: `job.flink`"),
        "{v}"
    );
    if !cfg!(feature = "http") {
        return;
    }
    // A bound of nothing: refused, as the plane refuses one.
    let p0 = spec_file("zero", "orders-enrich", 1);
    let v = report(&job(&p0, &["--max-checkpoint-age", "0s"]), 2);
    assert!(
        v["error"]["message"]
            .as_str()
            .unwrap()
            .contains("at least 1s"),
        "{v}"
    );
    // A 200 that is no JobManager's (a gateway answering `{}`): it could not look, exit 2.
    let gw = TcpListener::bind("127.0.0.1:0").unwrap();
    let gw_port = gw.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for s in gw.incoming() {
            let Ok(mut s) = s else { continue };
            let mut r = BufReader::new(s.try_clone().unwrap());
            loop {
                let mut h = String::new();
                if r.read_line(&mut h).unwrap_or(0) == 0 || h == "\r\n" {
                    break;
                }
            }
            let _ = write!(
                s,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
            );
        }
    });
    let v = report(
        &job(&spec_file("gateway", "orders-enrich", gw_port), &[]),
        2,
    );
    assert!(
        v["error"]["message"]
            .as_str()
            .unwrap()
            .contains("without a `jobs` list"),
        "{v}"
    );
    // Loopback that answers 404 to everything: not a JobManager.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for s in listener.incoming() {
            let Ok(mut s) = s else { continue };
            let mut r = BufReader::new(s.try_clone().unwrap());
            loop {
                let mut h = String::new();
                if r.read_line(&mut h).unwrap_or(0) == 0 || h == "\r\n" {
                    break;
                }
            }
            let _ = write!(
                s,
                "HTTP/1.1 404 X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
        }
    });
    let v = report(&job(&spec_file("nojm", "orders-enrich", port), &[]), 2);
    assert!(
        v["error"]["message"]
            .as_str()
            .unwrap()
            .contains("jobs/overview"),
        "{v}"
    );
}
