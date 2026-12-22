//! End-to-end test: start the real server on an ephemeral port and drive the whole
//! console API over raw TCP — no HTTP-client dependency, in keeping with the crate's
//! hand-rolled-on-`std` ethos. Proves the four verbs land real output through the
//! same engine the CLI uses.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::Duration;

use shapeshift_serve::{serve, ServeConfig};

/// Grab a currently-free port, then release it for the server to rebind.
fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Minimal HTTP/1.1 request over a fresh connection; returns (status, body).
fn request(port: u16, method: &str, path: &str, json_body: Option<&str>) -> (u16, String) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let body = json_body.unwrap_or("");
    let extra = if method == "POST" {
        format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n",
            body.len()
        )
    } else {
        String::new()
    };
    let raw = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\n{extra}Connection: close\r\n\r\n{body}"
    );
    stream.write_all(raw.as_bytes()).unwrap();
    let mut resp = String::new();
    stream.read_to_string(&mut resp).unwrap();
    let status = resp
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    let body = resp
        .split_once("\r\n\r\n")
        .map(|(_, b)| b)
        .unwrap_or("")
        .to_string();
    (status, body)
}

#[test]
fn full_console_flow_over_tcp() {
    let port = free_port();
    let data_dir = std::env::temp_dir().join(format!("ss-serve-it-{}-{port}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data_dir);

    let cfg = ServeConfig::new(format!("127.0.0.1:{port}"), &data_dir);
    std::thread::spawn(move || {
        let _ = serve(cfg);
    });

    // Wait for the server to come up.
    let mut up = false;
    for _ in 0..100 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            let (s, _) = request(port, "GET", "/api/health", None);
            if s == 200 {
                up = true;
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(up, "server did not become healthy");

    // Static shell is served.
    let (s, body) = request(port, "GET", "/", None);
    assert_eq!(s, 200);
    assert!(body.contains("shapeshift"));

    // Security gate: an unknown Host is rejected.
    {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream
            .write_all(
                b"GET /api/health HTTP/1.1\r\nHost: evil.example\r\nConnection: close\r\n\r\n",
            )
            .unwrap();
        let mut resp = String::new();
        stream.read_to_string(&mut resp).unwrap();
        assert!(
            resp.starts_with("HTTP/1.1 403"),
            "bad-host not rejected: {resp}"
        );
    }

    // Infer a spec from a sample (one deliberately-bad line is tolerated).
    let sample = "{\"id\":1,\"amount\":12.5}\n{\"id\":2,\"amount\":3.0}\nnot-json";
    let infer_body = serde_json::json!({ "input": sample, "format": "jsonl", "dataset": "t" });
    let (s, body) = request(port, "POST", "/api/infer", Some(&infer_body.to_string()));
    assert_eq!(s, 200, "infer: {body}");
    assert!(body.contains("\"sampled\":2"), "infer body: {body}");
    assert!(body.contains("dataset: t"), "spec yaml missing: {body}");

    // Shape to Parquet on the fly; the bad line becomes a counted parse error.
    let shape_body = serde_json::json!({
        "input": sample, "format": "jsonl", "to": "parquet",
        "compression": "snappy", "dataset": "t"
    });
    let (s, body) = request(port, "POST", "/api/shape", Some(&shape_body.to_string()));
    assert_eq!(s, 200, "shape: {body}");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["rows_out"], 2);
    assert_eq!(v["parse_errors"], 1);
    assert_eq!(v["rejects_total"], 1);

    // A run whose source outgrew its spec: the console reports what the schema drops
    // rather than writing a clean-looking run over quietly-lost data.
    let drift_spec = "dataset: t\noutput:\n  format: parquet\n  path: t.parquet\n\
                      schema: strict\ncolumns:\n- name: id\n  type: int64\n";
    let drift_body = serde_json::json!({
        "input": "{\"id\":1}\n{\"id\":2,\"currency\":\"usd\"}",
        "spec_yaml": drift_spec,
        "format": "jsonl", "to": "parquet", "compression": "snappy", "dataset": "drifted"
    });
    let (s, body) = request(port, "POST", "/api/shape", Some(&drift_body.to_string()));
    assert_eq!(s, 200, "shape: {body}");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        v["rows_out"], 2,
        "drift `warn` still writes every row: {body}"
    );
    assert_eq!(v["drift"]["policy"], "warn");
    assert_eq!(v["drift"]["new_fields"][0]["path"], "currency");
    assert_eq!(v["drift"]["new_fields"][0]["suggested_type"], "string");
    assert!(
        v["drift"]["suggested_columns_yaml"]
            .as_str()
            .unwrap_or_default()
            .contains("name: currency"),
        "drift body: {body}"
    );

    // Inspect the Parquet output written above.
    let (s, body) = request(
        port,
        "POST",
        "/api/inspect",
        Some(r#"{"path":"outputs/t.parquet"}"#),
    );
    assert_eq!(s, 200, "inspect: {body}");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["kind"], "parquet");
    assert_eq!(v["rows"], 2);

    // A spec with `output.merge_on` upserts: the second run replaces id 2 and keeps
    // id 1, rather than clearing the table the first run wrote.
    let merge_spec = "dataset: m\noutput:\n  format: iceberg\n  path: m\n  merge_on: [id]\n\
                      schema: strict\ncolumns:\n- name: id\n  type: int64\n\
                      - name: status\n  type: string\n";
    for input in [
        "{\"id\":1,\"status\":\"new\"}\n{\"id\":2,\"status\":\"new\"}",
        "{\"id\":2,\"status\":\"paid\"}\n{\"id\":3,\"status\":\"new\"}",
    ] {
        let merge_body = serde_json::json!({
            "input": input, "spec_yaml": merge_spec,
            "format": "jsonl", "to": "iceberg", "compression": "snappy", "dataset": "m"
        });
        let (s, body) = request(port, "POST", "/api/shape", Some(&merge_body.to_string()));
        assert_eq!(s, 200, "merge shape: {body}");
    }
    let (s, body) = request(
        port,
        "POST",
        "/api/inspect",
        Some(r#"{"path":"outputs/m"}"#),
    );
    assert_eq!(s, 200, "inspect: {body}");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["kind"], "iceberg");
    assert_eq!(v["total_records"], 4, "inspect body: {body}");
    assert_eq!(v["position_deletes"], 1, "inspect body: {body}");
    assert_eq!(v["live_records"], 3, "inspect body: {body}");
    // The snapshot id is a string, as everywhere in this API: a 64-bit id in a JSON number
    // reaches a browser rounded (…521819 shown as …521800).
    let snap = v["current_snapshot_id"]
        .as_str()
        .expect("snapshot id as a string");
    assert!(snap.parse::<i64>().is_ok(), "inspect body: {body}");
    let meta: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(data_dir.join("outputs/m/metadata/v2.metadata.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        snap,
        meta["current-snapshot-id"].to_string(),
        "inspect body: {body}"
    );

    // Every shape above is in the run log, newest first, each with its phases and outcome.
    let (s, body) = request(port, "GET", "/api/runs", None);
    assert_eq!(s, 200, "runs: {body}");
    let runs: serde_json::Value = serde_json::from_str(&body).unwrap();
    let runs = runs["runs"].as_array().unwrap().clone();
    assert_eq!(runs.len(), 4, "two Parquet shapes and two merges: {body}");
    assert!(runs.iter().all(|r| r["outcome"] == "ok" && r["exit"] == 0));
    let merges: Vec<&serde_json::Value> = runs.iter().filter(|r| r["dataset"] == "m").collect();
    assert_eq!(merges.len(), 2);
    assert_eq!(
        merges[0]["phases"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| p["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["shaping", "committing"]
    );
    assert_eq!(merges[0]["output"], "outputs/m");
    assert!(merges[0]["summary"]["snapshot_id"].is_string());

    // The table list, and the merge table's history: each snapshot names the run that
    // wrote it, so the two views link up.
    let (s, body) = request(port, "GET", "/api/tables", None);
    assert_eq!(s, 200, "tables: {body}");
    let tables: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(tables["tables"][0]["path"], "outputs/m");
    assert_eq!(tables["tables"][0]["rows"], 3);
    let (s, body) = request(port, "POST", "/api/table", Some(r#"{"path":"outputs/m"}"#));
    assert_eq!(s, 200, "table: {body}");
    let t: serde_json::Value = serde_json::from_str(&body).unwrap();
    let events = t["events"].as_array().unwrap();
    assert_eq!(
        events
            .iter()
            .map(|e| e["kind"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["append", "overwrite"]
    );
    for (event, run) in events.iter().zip(merges.iter().rev()) {
        assert_eq!(event["writer"]["run_id"], run["id"], "{body}");
        assert_eq!(event["snapshot_id"], run["summary"]["snapshot_id"]);
    }
    assert_eq!(t["schema"][1]["name"], "status");
    let (s, _) = request(
        port,
        "POST",
        "/api/table",
        Some(r#"{"path":"outputs/none"}"#),
    );
    assert_eq!(s, 404);

    // A run that fails is in the log too, with what went wrong.
    let bad = serde_json::json!({
        "input": "{\"id\":1}", "spec_yaml": "dataset: x\noutput: {format: iceberg, path: x}\n\
                  schema: strict\ncolumns: [{name: id, type: nonsense}]\n",
        "format": "jsonl", "to": "iceberg", "compression": "snappy", "dataset": "x"
    });
    let (s, _) = request(port, "POST", "/api/shape", Some(&bad.to_string()));
    assert_eq!(s, 400);
    let (_, body) = request(port, "GET", "/api/runs", None);
    let runs: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(runs["runs"][0]["outcome"], "failed", "{body}");
    assert_eq!(runs["runs"][0]["exit"], 1);
    assert!(runs["runs"][0]["error"]["message"].is_string());

    let _ = std::fs::remove_dir_all(&data_dir);
}

fn start(data_dir: &std::path::Path) -> u16 {
    let port = free_port();
    let cfg = ServeConfig::new(format!("127.0.0.1:{port}"), data_dir);
    std::thread::spawn(move || {
        let _ = serve(cfg);
    });
    for _ in 0..100 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok()
            && request(port, "GET", "/api/health", None).0 == 200
        {
            return port;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("server did not become healthy");
}

#[test]
fn a_fresh_run_log_never_takes_a_new_append_for_an_earlier_run() {
    let data_dir = std::env::temp_dir().join(format!("ss-serve-ids-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data_dir);
    let append = |port: u16, id: u32| {
        let body = serde_json::json!({
            "input": format!("{{\"id\":{id}}}"), "format": "jsonl", "to": "iceberg",
            "compression": "snappy", "dataset": "a", "append": true,
        });
        let (s, body) = request(port, "POST", "/api/shape", Some(&body.to_string()));
        assert_eq!(s, 200, "shape: {body}");
        serde_json::from_str::<serde_json::Value>(&body).unwrap()
    };
    let records = |port: u16| {
        let (_, body) = request(
            port,
            "POST",
            "/api/inspect",
            Some(r#"{"path":"outputs/a"}"#),
        );
        serde_json::from_str::<serde_json::Value>(&body).unwrap()["total_records"].clone()
    };
    let first = start(&data_dir);
    for id in 1..=3 {
        assert_eq!(append(first, id)["earlier_attempt"], false);
    }
    // The run log goes (deleted, or another console with its own data dir writes the same
    // table): the next console numbers its runs from 1 again. Its appends still land.
    std::fs::remove_file(data_dir.join("runs.jsonl")).unwrap();
    let second = start(&data_dir);
    for id in 4..=6 {
        let v = append(second, id);
        assert_eq!(v["earlier_attempt"], false, "{v}");
    }
    assert_eq!(records(second), 6);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn a_spec_that_overwrites_partitions_keeps_the_others_rather_than_clearing_the_table() {
    let data_dir = std::env::temp_dir().join(format!("ss-serve-over-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data_dir);
    let port = start(&data_dir);
    let spec = "dataset: o\noutput:\n  format: iceberg\n  path: o\n  partition_by: [day]\n  \
                overwrite: partitions\nschema: strict\ncolumns:\n- name: id\n  type: int64\n\
                - name: day\n  type: string\n";
    for input in [
        "{\"id\":1,\"day\":\"d1\"}\n{\"id\":2,\"day\":\"d2\"}",
        // Only d2 again: d1 stays.
        "{\"id\":3,\"day\":\"d2\"}",
    ] {
        let body = serde_json::json!({
            "input": input, "spec_yaml": spec,
            "format": "jsonl", "to": "iceberg", "compression": "snappy", "dataset": "o"
        });
        let (s, body) = request(port, "POST", "/api/shape", Some(&body.to_string()));
        assert_eq!(s, 200, "shape: {body}");
    }
    let (s, body) = request(
        port,
        "POST",
        "/api/inspect",
        Some(r#"{"path":"outputs/o"}"#),
    );
    assert_eq!(s, 200, "inspect: {body}");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["live_records"], 2, "id 1 in d1 and id 3 in d2: {body}");
    assert_eq!(v["total_records"], 2, "d2's first file is gone: {body}");
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn a_where_in_the_spec_filters_records_and_reports_mismatched_comparisons() {
    let data_dir = std::env::temp_dir().join(format!("ss-serve-where-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data_dir);
    let port = start(&data_dir);
    let input =
        "{\"kind\":\"gate\",\"n\":1}\n{\"kind\":\"queue\",\"n\":2}\n{\"kind\":\"gate\",\"n\":3}";
    let shape = |spec: &str| {
        let body = serde_json::json!({
            "input": input, "spec_yaml": spec, "format": "jsonl", "to": "parquet",
            "compression": "snappy", "dataset": "w",
        });
        let (s, body) = request(port, "POST", "/api/shape", Some(&body.to_string()));
        (
            s,
            serde_json::from_str::<serde_json::Value>(&body).unwrap_or_default(),
            body,
        )
    };
    // Inferred from the kept records; the other kind is counted, not rejected.
    let (s, v, body) =
        shape("dataset: w\nwhere: kind = 'gate'\noutput: { format: parquet, path: w.parquet }\n");
    assert_eq!(s, 200, "{body}");
    assert_eq!(
        (v["rows_out"].as_u64(), v["filtered"].as_u64()),
        (Some(2), Some(1)),
        "{body}"
    );
    assert_eq!(v["rejects_total"], 0, "{body}");
    assert_eq!(v["type_mismatches"], 0, "{body}");
    // A comparison of different kinds is reported, not silent.
    let spec = "dataset: w\nwhere: n = '1'\nschema: strict\noutput: { format: parquet, path: w.parquet }\n\
                columns:\n- { name: n, type: int64 }\n";
    let (s, v, body) = shape(spec);
    assert_eq!(s, 200, "{body}");
    assert_eq!(
        (v["rows_out"].as_u64(), v["type_mismatches"].as_u64()),
        (Some(0), Some(3)),
        "{body}"
    );
    assert!(
        v["first_mismatch"]
            .as_str()
            .unwrap_or_default()
            .contains("compares a number with a string"),
        "{body}"
    );
    // Inferring from a sample the filter emptied is refused with the reason.
    let (s, _, body) =
        shape("dataset: w\nwhere: kind = 'none'\noutput: { format: parquet, path: w.parquet }\n");
    assert_eq!(s, 400, "{body}");
    assert!(body.contains("kept none of the records sampled"), "{body}");
    // Without a `where`, the mismatch fields are absent.
    let (_, v, body) = shape("dataset: w\noutput: { format: parquet, path: w.parquet }\n");
    assert!(v.get("type_mismatches").is_none(), "{body}");
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn a_dataset_is_kept_run_now_appends_and_the_overview_says_what_needs_a_look() {
    use serde_json::{json, Value};
    let data_dir = std::env::temp_dir().join(format!("ss-serve-ds-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data_dir);
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::write(
        data_dir.join("in.jsonl"),
        "{\"id\":1,\"v\":\"a\"}\n{\"id\":2,\"v\":\"b\"}\nnot-json\n",
    )
    .unwrap();
    let port = start(&data_dir);
    let post = |path: &str, body: Value| request(port, "POST", path, Some(&body.to_string()));
    let parse = |s: &str| serde_json::from_str::<Value>(s).unwrap();

    // Kept, and refused when it could not run.
    let (s, b) = post(
        "/api/dataset/save",
        json!({ "name": "events", "input_path": "in.jsonl", "freshness_minutes": 60 }),
    );
    assert_eq!(s, 200, "{b}");
    assert_eq!(parse(&b)["output"], "outputs/events");
    assert!(data_dir.join("datasets/events.json").is_file());
    let (s, _) = post(
        "/api/dataset/save",
        json!({ "name": "../x", "input_path": "in.jsonl" }),
    );
    assert_eq!(s, 400);
    let (s, _) = post(
        "/api/dataset/save",
        json!({ "name": "p", "input_path": "in.jsonl", "to": "parquet", "partition_by": ["v"] }),
    );
    assert_eq!(s, 400);

    // Run now, twice: an Iceberg dataset appends by default.
    for _ in 0..2 {
        let (s, b) = post("/api/dataset/run", json!({ "name": "events" }));
        assert_eq!(s, 200, "{b}");
        assert_eq!(parse(&b)["rows_out"], 2);
    }
    let (_, b) = post("/api/inspect", json!({ "path": "outputs/events" }));
    assert_eq!(parse(&b)["total_records"], 4, "{b}");

    // A dataset that reads a Parquet file: read through Arrow, as the CLI reads one. The file is
    // one a Parquet dataset wrote.
    let (s, b) = post(
        "/api/dataset/save",
        json!({ "name": "flat", "input_path": "in.jsonl", "to": "parquet" }),
    );
    assert_eq!(s, 200, "{b}");
    let flat = parse(&b)["output"].as_str().unwrap().to_string();
    let (s, b) = post("/api/dataset/run", json!({ "name": "flat" }));
    assert_eq!(s, 200, "{b}");
    let (s, b) = post(
        "/api/dataset/save",
        json!({ "name": "back", "input_path": flat, "format": "parquet", "to": "parquet" }),
    );
    assert_eq!(s, 200, "{b}");
    let (s, b) = post("/api/dataset/run", json!({ "name": "back" }));
    assert_eq!(s, 200, "{b}");
    assert_eq!(parse(&b)["rows_out"], 2, "{b}");
    // The same dataset reading its own output: refused before the file is touched.
    let before = std::fs::read(data_dir.join(&flat)).unwrap();
    let (s, b) = post(
        "/api/dataset/save",
        json!({ "name": "flat", "input_path": flat, "format": "parquet", "to": "parquet" }),
    );
    assert_eq!(s, 200, "{b}");
    let (s, b) = post("/api/dataset/run", json!({ "name": "flat" }));
    assert_ne!(s, 200, "{b}");
    assert!(b.contains("is the output file"), "{b}");
    assert_eq!(std::fs::read(data_dir.join(&flat)).unwrap(), before);
    // A hard link to it is the same file under another name: refused alike.
    #[cfg(unix)]
    {
        std::fs::hard_link(data_dir.join(&flat), data_dir.join("flat-link.parquet")).unwrap();
        let (s, b) = post(
            "/api/dataset/save",
            json!({ "name": "flat", "input_path": "flat-link.parquet", "format": "parquet", "to": "parquet" }),
        );
        assert_eq!(s, 200, "{b}");
        let (s, b) = post("/api/dataset/run", json!({ "name": "flat" }));
        assert_ne!(s, 200, "{b}");
        assert!(b.contains("is the output file"), "{b}");
        assert_eq!(std::fs::read(data_dir.join(&flat)).unwrap(), before);
    }
    for name in ["flat", "back"] {
        let (s, _) = post("/api/dataset/delete", json!({ "name": name }));
        assert_eq!(s, 200);
    }
    let (_, b) = post("/api/dataset/rejects", json!({ "name": "events" }));
    assert_eq!(
        parse(&b)["total"],
        1,
        "the bad line, from the latest run's sidecar: {b}"
    );

    // Its page: the runs are its own, marked as started by Run now.
    let (_, b) = post("/api/dataset", json!({ "name": "events" }));
    let page = parse(&b);
    assert_eq!(page["runs"].as_array().unwrap().len(), 2);
    assert_eq!(page["runs"][0]["via"], "dataset");
    assert_eq!(page["freshness"], "fresh");
    assert_eq!(page["table"], true);

    // A dataset whose run fails needs a look; the healthy one does not.
    let (s, _) = post(
        "/api/dataset/save",
        json!({ "name": "broken", "input_path": "missing.jsonl" }),
    );
    assert_eq!(s, 200);
    let (s, _) = post("/api/dataset/run", json!({ "name": "broken" }));
    assert_eq!(s, 400);
    let (_, b) = request(port, "GET", "/api/overview", None);
    let ov = parse(&b);
    let att: Vec<(String, String)> = ov["attention"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| {
            (
                c["kind"].as_str().unwrap().to_string(),
                c["subject"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    assert_eq!(att, vec![("run_failed".to_string(), "broken".to_string())]);
    assert_eq!(ov["figures"]["datasets"], 2);
    // `broken`'s run, and `flat`'s refused ones (it read its own output, by name and through
    // a hard link; one where links are not made).
    let refused = if cfg!(unix) { 3 } else { 2 };
    assert_eq!(ov["figures"]["failed_24h"], refused);

    // A relative input that a link leads outside the data dir: not read.
    #[cfg(unix)]
    {
        let outside =
            std::env::temp_dir().join(format!("ss-serve-out-{}.jsonl", std::process::id()));
        std::fs::write(&outside, "{\"id\":9}\n").unwrap();
        std::os::unix::fs::symlink(&outside, data_dir.join("away.jsonl")).unwrap();
        let (s, b) = post(
            "/api/dataset/save",
            json!({ "name": "away", "input_path": "away.jsonl" }),
        );
        assert_eq!(s, 200, "{b}");
        let (s, b) = post("/api/dataset/run", json!({ "name": "away" }));
        assert_ne!(s, 200, "{b}");
        assert!(b.contains("outside the data dir"), "{b}");
        let (s, _) = post("/api/dataset/delete", json!({ "name": "away" }));
        assert_eq!(s, 200);
        // A link to nothing (its target could appear outside before the open), and a missing
        // file under a directory linked out: not followed either.
        let gone = std::env::temp_dir().join(format!("ss-serve-gone-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&gone);
        std::os::unix::fs::symlink(gone.join("x.jsonl"), data_dir.join("dangling.jsonl")).unwrap();
        std::os::unix::fs::symlink(std::env::temp_dir(), data_dir.join("tmpdir")).unwrap();
        for (input, why) in [
            ("dangling.jsonl", "a link to nothing"),
            ("tmpdir/not-yet.jsonl", "not there in the data dir"),
        ] {
            let (s, b) = post(
                "/api/dataset/save",
                json!({ "name": "away", "input_path": input }),
            );
            assert_eq!(s, 200, "{b}");
            let (s, b) = post("/api/dataset/run", json!({ "name": "away" }));
            assert_ne!(s, 200, "{input}: {b}");
            assert!(b.contains(why), "{input}: {b}");
            let (s, _) = post("/api/dataset/delete", json!({ "name": "away" }));
            assert_eq!(s, 200);
        }
        let _ = std::fs::remove_file(data_dir.join("dangling.jsonl"));
        let _ = std::fs::remove_file(data_dir.join("tmpdir"));
        let _ = std::fs::remove_file(&outside);
    }
    // Forgetting a dataset keeps its output and runs.
    let (s, _) = post("/api/dataset/delete", json!({ "name": "events" }));
    assert_eq!(s, 200);
    let (s, _) = post("/api/dataset", json!({ "name": "events" }));
    assert_eq!(s, 404);
    assert!(data_dir.join("outputs/events/metadata").is_dir());
    let _ = std::fs::remove_dir_all(&data_dir);
}

/// A raw POST with extra headers, for the ingest listener.
fn post_with(port: u16, path: &str, headers: &[(&str, &str)], body: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut extra = String::new();
    for (k, v) in headers {
        extra.push_str(&format!("{k}: {v}\r\n"));
    }
    let raw = format!(
        "POST {path} HTTP/1.1\r\nHost: producer.example\r\nContent-Type: application/x-ndjson\r\nContent-Length: {}\r\n{extra}Connection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(raw.as_bytes()).unwrap();
    let mut resp = String::new();
    stream.read_to_string(&mut resp).unwrap();
    let status = resp
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    let body = resp
        .split_once("\r\n\r\n")
        .map(|(_, b)| b)
        .unwrap_or("")
        .to_string();
    (status, body)
}

#[test]
fn a_connector_takes_pushed_records_with_its_token_and_its_dataset_lands_them() {
    use serde_json::{json, Value};
    // Relative, as the default `--data-dir` is: a batch's path must not get it prefixed twice.
    // A relative path lands in the crate's directory, so it is removed when the test ends,
    // passed or failed, and is not named `target` (the source mirror refuses to publish one).
    struct RemoveOnDrop(std::path::PathBuf);
    impl Drop for RemoveOnDrop {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let data_dir = std::path::PathBuf::from(format!(".ss-serve-ingest-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data_dir);
    let _cleanup = RemoveOnDrop(data_dir.clone());
    let port = free_port();
    let ingest = free_port();
    let mut cfg = ServeConfig::new(format!("127.0.0.1:{port}"), &data_dir);
    cfg.ingest_addr = Some(format!("127.0.0.1:{ingest}"));
    std::thread::spawn(move || {
        let _ = serve(cfg);
    });
    for _ in 0..100 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok()
            && request(port, "GET", "/api/health", None).0 == 200
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let post = |path: &str, body: Value| request(port, "POST", path, Some(&body.to_string()));
    let parse = |s: &str| serde_json::from_str::<Value>(s).unwrap();

    // A connector needs an Iceberg dataset.
    let (s, _) = post(
        "/api/dataset/save",
        json!({ "name": "pq", "to": "parquet" }),
    );
    assert_eq!(s, 200);
    let (s, b) = post(
        "/api/connector/save",
        json!({ "name": "c", "dataset": "pq" }),
    );
    assert_eq!(s, 400, "{b}");
    let (s, _) = post("/api/dataset/save", json!({ "name": "events" }));
    assert_eq!(s, 200);
    let (s, b) = post(
        "/api/connector/save",
        // Never sealed by time in this test: it flushes by hand, so nothing races the clock.
        json!({ "name": "logs", "dataset": "events", "flush_seconds": 3600 }),
    );
    assert_eq!(s, 200, "{b}");
    let token = parse(&b)["token"].as_str().unwrap().to_string();
    let (_, b) = post(
        "/api/connector/save",
        json!({ "name": "other", "dataset": "events" }),
    );
    let other = parse(&b)["token"].as_str().unwrap().to_string();
    let (_, b) = request(port, "GET", "/api/connectors", None);
    assert!(!b.contains(&token), "a token is shown once, never listed");

    let auth = format!("Bearer {token}");
    let path = "/v1/ingest/logs";
    // Refused: no token, another connector's token, a half-bad batch, the console's own API.
    assert_eq!(post_with(ingest, path, &[], "{\"id\":1}").0, 401);
    let wrong = format!("Bearer {other}");
    assert_eq!(
        post_with(ingest, path, &[("Authorization", &wrong)], "{\"id\":1}").0,
        401
    );
    let (s, b) = post_with(
        ingest,
        path,
        &[("Authorization", &auth)],
        "{\"id\":1}\nnope\n",
    );
    assert_eq!(s, 400);
    assert!(b.contains("line 2"), "{b}");
    assert_eq!(
        post_with(ingest, "/api/datasets", &[("Authorization", &auth)], "").0,
        404
    );
    assert_eq!(
        post_with(ingest, "/v1/ingest/nope", &[("Authorization", &auth)], "{}").0,
        404
    );

    // Taken: NDJSON, then an array; a retry of a named post is acknowledged, not added.
    let (s, b) = post_with(
        ingest,
        path,
        &[("Authorization", &auth), ("Idempotency-Key", "k1")],
        "{\"id\":1,\"v\":\"a\"}\n{\"id\":2,\"v\":\"b\"}\n",
    );
    assert_eq!((s, parse(&b)["accepted"].clone()), (202, json!(2)), "{b}");
    let (s, b) = post_with(
        ingest,
        path,
        &[("Authorization", &auth), ("Idempotency-Key", "k1")],
        "{\"id\":1,\"v\":\"a\"}\n{\"id\":2,\"v\":\"b\"}\n",
    );
    assert_eq!(
        (s, parse(&b)["duplicate"].clone()),
        (200, json!(true)),
        "{b}"
    );
    let (s, _) = post_with(
        ingest,
        path,
        &[("Authorization", &auth)],
        "[{\"id\":3,\"v\":\"c\"}]",
    );
    assert_eq!(s, 202);

    // Sealed by hand, run by the dataset: three rows land, in one run.
    let (s, b) = post("/api/connector/flush", json!({ "name": "logs" }));
    assert_eq!((s, parse(&b)["sealed"].clone()), (200, json!(true)), "{b}");
    let mut rows = Value::Null;
    for _ in 0..100 {
        std::thread::sleep(Duration::from_millis(100));
        let (s, b) = post("/api/inspect", json!({ "path": "outputs/events" }));
        if s == 200 {
            rows = parse(&b)["total_records"].clone();
            if rows == 3 {
                break;
            }
        }
    }
    assert_eq!(rows, 3);
    // The counts follow the run's end: wait for the batch to be done with.
    let logs_now = || {
        let (_, b) = request(port, "GET", "/api/connectors", None);
        let list = parse(&b);
        let logs = list["connectors"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == "logs")
            .unwrap()
            .clone();
        (list, logs)
    };
    let (mut list, mut logs) = logs_now();
    for _ in 0..100 {
        if logs["stats"]["runs_ok"] == 1 && logs["waiting_batches"] == 0 {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
        (list, logs) = logs_now();
    }
    let (_, b) = post("/api/dataset", json!({ "name": "events" }));
    let page = parse(&b);
    assert_eq!(page["runs"][0]["via"], "connector");
    assert_eq!(page["runs"][0]["connector"], "logs");
    assert_eq!(logs["stats"]["records"], 3);
    assert_eq!(logs["stats"]["duplicates"], 1);
    assert_eq!(logs["stats"]["runs_ok"], 1);
    assert_eq!(logs["waiting_batches"], 0);
    assert_eq!(list["ingest_addr"], format!("127.0.0.1:{ingest}"));

    // A batch run again after it landed (its file could not be removed, say) is found by its
    // run id and not appended twice.
    let batch = data_dir.join("spool/logs/batch-0000000000000001-replay.jsonl");
    let runs_ok = |n: u64| {
        for _ in 0..100 {
            if logs_now().1["stats"]["runs_ok"] == n && logs_now().1["waiting_batches"] == 0 {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("the batch did not land: {}", logs_now().1);
    };
    std::fs::write(
        &batch,
        "{\"id\":10,\"v\":\"x\"}
{\"id\":11,\"v\":\"y\"}
",
    )
    .unwrap();
    runs_ok(2);
    let rows = |_: ()| {
        let (_, b) = post("/api/inspect", json!({ "path": "outputs/events" }));
        parse(&b)["total_records"].clone()
    };
    assert_eq!(rows(()), 5);
    std::fs::write(
        &batch,
        "{\"id\":10,\"v\":\"x\"}
{\"id\":11,\"v\":\"y\"}
",
    )
    .unwrap();
    runs_ok(3);
    assert_eq!(
        rows(()),
        5,
        "the same batch again is the same run: nothing added"
    );

    // A rotated token replaces the old one.
    let (_, b) = post("/api/connector/rotate", json!({ "name": "logs" }));
    let fresh = format!("Bearer {}", parse(&b)["token"].as_str().unwrap());
    assert_eq!(
        post_with(ingest, path, &[("Authorization", &auth)], "{\"id\":4}").0,
        401
    );
    assert_eq!(
        post_with(ingest, path, &[("Authorization", &fresh)], "{\"id\":4}").0,
        202
    );
    // Records waiting: delete is refused unless they are discarded.
    let (s, _) = post("/api/connector/delete", json!({ "name": "logs" }));
    assert_eq!(s, 409);
    let (s, _) = post(
        "/api/connector/delete",
        json!({ "name": "logs", "discard": true }),
    );
    assert_eq!(s, 200);
    assert!(!data_dir.join("spool/logs").exists());
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn a_connector_with_a_log_seals_its_posts_into_segments_a_reader_reads_in_order() {
    use serde_json::{json, Value};
    use shapeshift_core::Source as _;
    let data_dir = std::env::temp_dir().join(format!("ss-serve-log-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data_dir);
    let port = free_port();
    let ingest = free_port();
    let mut cfg = ServeConfig::new(format!("127.0.0.1:{port}"), &data_dir);
    cfg.ingest_addr = Some(format!("127.0.0.1:{ingest}"));
    std::thread::spawn(move || {
        let _ = serve(cfg);
    });
    for _ in 0..100 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok()
            && request(port, "GET", "/api/health", None).0 == 200
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let post = |path: &str, body: Value| request(port, "POST", path, Some(&body.to_string()));
    let parse = |s: &str| serde_json::from_str::<Value>(s).unwrap();

    // A connector with a log names no dataset: the console lands nothing.
    let (s, b) = post(
        "/api/connector/save",
        json!({ "name": "feed", "dataset": "events", "log": true }),
    );
    assert_eq!(s, 400, "{b}");
    assert!(b.contains("names no dataset"), "{b}");
    let (s, b) = post(
        "/api/connector/save",
        json!({ "name": "feed", "log": true, "flush_seconds": 3600 }),
    );
    assert_eq!(s, 200, "{b}");
    let token = parse(&b)["token"].as_str().unwrap().to_string();
    // Whether it has a log is fixed when it is made.
    let (s, b) = post(
        "/api/connector/save",
        json!({ "name": "feed", "log": false }),
    );
    assert_eq!(s, 400, "{b}");
    assert!(b.contains("fixed when a connector is made"), "{b}");
    // Its log is there from the start, empty, for a reader's spec before the first post.
    let (_, b) = request(port, "GET", "/api/connectors", None);
    let made = parse(&b)["connectors"][0]["log"].clone();
    assert_eq!(
        (&made["head"], &made["segments"]),
        (&json!(0), &json!(0)),
        "{made}"
    );
    let log_dir = std::path::PathBuf::from(made["path"].as_str().unwrap());
    assert!(log_dir.join("log.json").exists());

    let auth = format!("Bearer {token}");
    let ingest_post =
        |body: &str| post_with(ingest, "/v1/ingest/feed", &[("Authorization", &auth)], body).0;
    assert_eq!(ingest_post("{\"n\":0}\n{\"n\":1}"), 202);
    assert_eq!(ingest_post("[{\"n\":2}]"), 202);
    let (s, b) = post("/api/connector/flush", json!({ "name": "feed" }));
    assert_eq!((s, parse(&b)["sealed"].clone()), (200, json!(true)), "{b}");
    // The flusher ticks (once a second) over a connector with a log and a spool waiting, and
    // a post still lands.
    assert_eq!(ingest_post("{\"n\":3}"), 202);
    // A post without a final newline is spooled with one: the cut of an unfinished line, when
    // the console starts, never takes an acknowledged record.
    let spooled = std::fs::read(data_dir.join("spool/feed/spool.jsonl")).unwrap();
    assert_eq!(spooled.last(), Some(&b'\n'));
    std::thread::sleep(Duration::from_millis(1500));
    let (s, _) = request(port, "GET", "/api/connectors", None);
    assert_eq!(s, 200, "the console still answers");
    let (s, _) = post("/api/connector/flush", json!({ "name": "feed" }));
    assert_eq!(s, 200);

    // Two segments, numbered on from where the log ended; the console ran nothing.
    let (_, b) = request(port, "GET", "/api/connectors", None);
    let list = parse(&b);
    let feed = list["connectors"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == "feed")
        .unwrap()
        .clone();
    assert_eq!(
        (&feed["log"]["head"], &feed["log"]["segments"]),
        (&json!(4), &json!(2)),
        "{feed}"
    );
    assert_eq!(feed["stats"]["runs_ok"], 0);
    let path = feed["log"]["path"].as_str().unwrap().to_string();
    assert!(std::path::Path::new(&path).is_absolute(), "{path}");
    let log = shapeshift_source_log::Log::at(&path);
    let firsts: Vec<(u64, u64)> = log
        .segments()
        .unwrap()
        .iter()
        .map(|s| (s.first, s.end))
        .collect();
    assert_eq!(firsts, vec![(0, 3), (3, 4)]);

    // A reader (`source.log`) reads them in order, from the start.
    let mut src = shapeshift_source_log::LogSource::new(&shapeshift_core::LogSourceSpec {
        path,
        ..Default::default()
    })
    .unwrap();
    let recs: Vec<Value> = src
        .open(None, shapeshift_core::Bounds::default())
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let ns: Vec<i64> = recs.iter().map(|r| r["n"].as_i64().unwrap()).collect();
    assert_eq!(ns, vec![0, 1, 2, 3]);

    // A spool line that is not a JSON object (a write that failed and could not be cut back) is
    // set aside, never sealed: the rest of the spool is.
    let spool = data_dir.join("spool/feed/spool.jsonl");
    std::fs::write(&spool, "{\"n\":4}\nnot json\n{\"n\":5}\n").unwrap();
    let (s, b) = post("/api/connector/flush", json!({ "name": "feed" }));
    assert_eq!((s, parse(&b)["sealed"].clone()), (200, json!(true)), "{b}");
    let rejected = std::fs::read_to_string(data_dir.join("spool/feed/rejected.jsonl")).unwrap();
    assert_eq!(rejected, "not json\n");
    let (_, b) = request(port, "GET", "/api/connectors", None);
    let feed = parse(&b)["connectors"][0].clone();
    assert_eq!(feed["log"]["head"], json!(6), "{feed}");
    assert!(
        feed["stats"]["last_error"]
            .as_str()
            .unwrap_or("")
            .contains("rejected.jsonl"),
        "{feed}"
    );

    // The console reads no log: a dataset whose spec names one is refused.
    let (s, b) = post(
        "/api/dataset/save",
        json!({ "name": "fromlog", "spec_yaml": format!(
            "dataset: fromlog\nsource: {{ log: {{ path: {} }} }}\noutput: {{ format: iceberg, path: x }}\n",
            log_dir.display()
        ) }),
    );
    assert_eq!(s, 400, "{b}");
    assert!(b.contains("reads none"), "{b}");

    // Its log may hold records no reader has read: deleting it discards them, and says so.
    let (s, b) = post("/api/connector/delete", json!({ "name": "feed" }));
    assert_eq!(s, 409, "{b}");
    assert!(b.contains("its log"), "{b}");
    let (s, _) = post(
        "/api/connector/delete",
        json!({ "name": "feed", "discard": true }),
    );
    assert_eq!(s, 200);
    assert!(!data_dir.join("spool/feed").exists());
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn a_connector_whose_log_is_full_refuses_posts_until_its_reader_prunes() {
    use serde_json::{json, Value};
    let data_dir = std::env::temp_dir().join(format!("ss-serve-logfull-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data_dir);
    let port = free_port();
    let ingest = free_port();
    let mut cfg = ServeConfig::new(format!("127.0.0.1:{port}"), &data_dir);
    cfg.ingest_addr = Some(format!("127.0.0.1:{ingest}"));
    std::thread::spawn(move || {
        let _ = serve(cfg);
    });
    for _ in 0..100 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok()
            && request(port, "GET", "/api/health", None).0 == 200
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let post = |path: &str, body: Value| request(port, "POST", path, Some(&body.to_string()));
    // A bound one segment could reach is refused: the newest segment is never pruned.
    let (s, b) = post(
        "/api/connector/save",
        json!({ "name": "full", "log": true, "log_max_bytes": 1u64 << 20, "flush_seconds": 3600 }),
    );
    assert_eq!(s, 400, "{b}");
    assert!(b.contains("more than one segment can hold"), "{b}");
    let (s, b) = post(
        "/api/connector/save",
        json!({ "name": "full", "log": true, "log_max_bytes": 8u64 << 20,
                "flush_bytes": 1024, "flush_seconds": 3600 }),
    );
    assert_eq!(s, 200, "{b}");
    let token = serde_json::from_str::<Value>(&b).unwrap()["token"]
        .as_str()
        .unwrap()
        .to_string();
    let auth = format!("Bearer {token}");
    let ingest_post =
        |body: &str| post_with(ingest, "/v1/ingest/full", &[("Authorization", &auth)], body);
    assert_eq!(ingest_post("{\"n\":0}").0, 202);
    // A post within the body bound, but more than it once written one record to a line, would
    // make a segment past what the bound allows for: refused.
    let grows = "{\"a\":1E15}\n".repeat((4 << 20) / 11);
    let (s, b) = ingest_post(&grows);
    assert_eq!(s, 413, "{b}");
    assert!(b.contains("written one to a line"), "{b}");
    // A segment of the bound's size in its log, as a reader that never prunes leaves it.
    let log = shapeshift_source_log::Log::at(data_dir.join("spool/full/log"));
    let big = data_dir.join("spool/full/big.tmp");
    let line = format!("{{\"pad\":\"{}\"}}\n", "x".repeat(1000));
    std::fs::write(&big, line.repeat((8 << 20) / line.len() + 1)).unwrap();
    log.seal(&big).unwrap().unwrap();
    // Counted again at most once a second.
    std::thread::sleep(Duration::from_millis(1200));
    let (s, b) = ingest_post("{\"n\":1}");
    assert_eq!(s, 503, "{b}");
    assert!(b.contains("log is full"), "{b}");
    // A save that leaves its bound as it is goes through, full as the log is. Its bound is not
    // lowered to what its newest segment holds already (it is never pruned): raised, posts are
    // taken again.
    let save = |max: u64| {
        post(
            "/api/connector/save",
            json!({ "name": "full", "log_max_bytes": max, "flush_bytes": 1024,
                    "flush_seconds": 3600 }),
        )
    };
    let (s, b) = save(8 << 20);
    assert_eq!(s, 200, "{b}");
    let (s, b) = save(32 << 20);
    assert_eq!(s, 200, "{b}");
    let (s, b) = save(8 << 20);
    assert_eq!(s, 400, "{b}");
    assert!(b.contains("newest segment"), "{b}");
    let (s, b) = save(16 << 20);
    assert_eq!(s, 200, "{b}");
    assert_eq!(ingest_post("{\"n\":1}").0, 202);
    let _ = std::fs::remove_dir_all(&data_dir);
}

/// A console that starts on a log it cannot settle (a seal cut short may have left the spool as
/// a sealed segment) takes no post for that connector: a post would append to the segment. One
/// console only: the connector is written to its data before it starts, as an earlier console
/// would have left it.
#[test]
fn a_connector_whose_log_could_not_be_settled_at_start_takes_no_post() {
    use serde_json::json;
    let data_dir = std::env::temp_dir().join(format!("ss-serve-poison-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data_dir);
    std::fs::create_dir_all(&data_dir).unwrap();
    let token = format!("ssi_{}", "ab".repeat(32));
    let hash: String = ring::digest::digest(&ring::digest::SHA256, token.as_bytes())
        .as_ref()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    std::fs::write(
        data_dir.join("connectors.json"),
        json!([{ "name": "sick", "token_sha256": hash, "token_hint": "abab", "log": true,
                 "flush_seconds": 3600 }])
        .to_string(),
    )
    .unwrap();
    // Its log damaged (two segments that overlap): it cannot be listed, so not settled.
    let log = data_dir.join("spool/sick/log");
    shapeshift_source_log::Log::create(&log).unwrap();
    std::fs::write(
        log.join(shapeshift_source_log::segment_name(0, 2)),
        "{}\n{}\n",
    )
    .unwrap();
    std::fs::write(
        log.join(shapeshift_source_log::segment_name(1, 3)),
        "{}\n{}\n",
    )
    .unwrap();
    let (port, ingest) = (free_port(), free_port());
    let mut cfg = ServeConfig::new(format!("127.0.0.1:{port}"), &data_dir);
    cfg.ingest_addr = Some(format!("127.0.0.1:{ingest}"));
    std::thread::spawn(move || {
        let _ = serve(cfg);
    });
    for _ in 0..100 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok()
            && request(port, "GET", "/api/health", None).0 == 200
            && TcpStream::connect(("127.0.0.1", ingest)).is_ok()
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let auth = format!("Bearer {token}");
    let (s, b) = post_with(
        ingest,
        "/v1/ingest/sick",
        &[("Authorization", &auth)],
        "{\"n\":0}",
    );
    assert_eq!(s, 503, "{b}");
    assert!(b.contains("needs repair"), "{b}");
    let _ = std::fs::remove_dir_all(&data_dir);
}

/// A connector whose log is in an object store (`log_url`): posts sealed there as segments
/// that a reader elsewhere reads with `source.log`; where the log is is fixed when the
/// connector is made, and deleting the connector leaves the log in the store.
#[cfg(feature = "store-log")]
#[test]
fn a_connector_seals_into_a_log_in_an_object_store() {
    use serde_json::{json, Value};
    use shapeshift_core::Source;
    let data_dir = std::env::temp_dir().join(format!("ss-serve-storelog-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data_dir);
    let store_dir = data_dir.with_extension("store");
    let _ = std::fs::remove_dir_all(&store_dir);
    std::fs::create_dir_all(&store_dir).unwrap();
    let url = format!("file://{}/orders", store_dir.display());
    // A prefix that would not parse, or that a dot segment carries elsewhere, stops the console
    // from starting, rather than failing each save.
    for bad in ["file:///logs/../elsewhere", "not a url"] {
        let mut cfg = ServeConfig::new("127.0.0.1:0", data_dir.with_extension("bad"));
        cfg.log_urls = vec![bad.to_string()];
        let e = format!("{:#}", serve(cfg).unwrap_err());
        assert!(e.contains("--log-urls"), "{e}");
    }
    let _ = std::fs::remove_dir_all(data_dir.with_extension("bad"));
    let (port, ingest) = (free_port(), free_port());
    let mut cfg = ServeConfig::new(format!("127.0.0.1:{port}"), &data_dir);
    cfg.ingest_addr = Some(format!("127.0.0.1:{ingest}"));
    // Logs only under the store's directory (`serve --log-urls`).
    cfg.log_urls = vec![format!("file://{}/", store_dir.display())];
    std::thread::spawn(move || {
        let _ = serve(cfg);
    });
    for _ in 0..100 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok()
            && request(port, "GET", "/api/health", None).0 == 200
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let post = |path: &str, body: Value| request(port, "POST", path, Some(&body.to_string()));
    // A log_url is for a connector with a log, and a store's segment is put whole.
    let (s, b) = post(
        "/api/connector/save",
        json!({ "name": "orders", "dataset": "x", "log_url": url }),
    );
    assert_eq!(s, 400, "{b}");
    // Only under a prefix the console keeps logs in.
    let (s, b) = post(
        "/api/connector/save",
        json!({ "name": "orders", "log": true,
                "log_url": format!("file://{}-other/orders", store_dir.display()) }),
    );
    assert_eq!(s, 400, "{b}");
    assert!(b.contains("not under a prefix"), "{b}");
    // Nor carried out from under it by a dot segment, plain or %-encoded.
    for escape in ["../outside", "%2e%2e/outside"] {
        let (s, b) = post(
            "/api/connector/save",
            json!({ "name": "orders", "log": true, "log_url": format!("{url}/{escape}") }),
        );
        assert_eq!(s, 400, "{b}");
        assert!(b.contains("`.` or `..` segment"), "{b}");
    }
    let (s, b) = post(
        "/api/connector/save",
        json!({ "name": "orders", "log": true, "log_url": url, "flush_bytes": 1u64 << 30 }),
    );
    assert_eq!(s, 400, "{b}");
    assert!(b.contains("one put at a time"), "{b}");
    let (s, b) = post(
        "/api/connector/save",
        json!({ "name": "orders", "log": true, "log_url": url, "flush_seconds": 3600 }),
    );
    assert_eq!(s, 200, "{b}");
    let made: Value = serde_json::from_str(&b).unwrap();
    assert_eq!(made["connector"]["log"]["path"], json!(url));
    assert_eq!(made["connector"]["log"]["in_store"], json!(true));
    let auth = format!("Bearer {}", made["token"].as_str().unwrap());
    // Where it is stays as it was made.
    let (s, b) = post(
        "/api/connector/save",
        json!({ "name": "orders", "log_url": format!("{url}-2") }),
    );
    assert_eq!(s, 400, "{b}");
    assert!(b.contains("fixed when a connector is made"), "{b}");
    // Two posts, sealed as two segments of the store's log.
    for body in ["{\"n\":0}\n{\"n\":1}\n", "{\"n\":2}\n"] {
        let (s, b) = post_with(
            ingest,
            "/v1/ingest/orders",
            &[("Authorization", &auth)],
            body,
        );
        assert_eq!(s, 202, "{b}");
        let (s, b) = post("/api/connector/flush", json!({ "name": "orders" }));
        assert_eq!(s, 200, "{b}");
    }
    let log = shapeshift_objstore::log::StoreLog::open(&url).unwrap();
    let segments = shapeshift_source_log::LogStore::segments(&log).unwrap();
    let names: Vec<(u64, u64)> = segments.iter().map(|s| (s.first, s.end)).collect();
    assert_eq!(names, vec![(0, 2), (2, 3)]);
    // The console's count went on with each seal: a post never lists the store.
    let listed = |port: u16| -> Value {
        let (s, b) = request(port, "GET", "/api/connectors", None);
        assert_eq!(s, 200, "{b}");
        serde_json::from_str(&b).unwrap()
    };
    let now = listed(port);
    let counted = &now["connectors"][0]["log"];
    assert_eq!(
        (&counted["head"], &counted["segments"]),
        (&json!(3), &json!(2)),
        "{now}"
    );
    let mut src = shapeshift_source_log::LogSource::on(std::sync::Arc::new(log.clone())).unwrap();
    let got: Vec<Value> = src
        .open(None, shapeshift_core::Bounds::default())
        .unwrap()
        .collect::<shapeshift_core::Result<_>>()
        .unwrap();
    assert_eq!(got, vec![json!({"n":0}), json!({"n":1}), json!({"n":2})]);
    // Deleted with its spool empty: nothing is lost, and the log stays in the store.
    let (s, b) = post("/api/connector/delete", json!({ "name": "orders" }));
    assert_eq!(s, 200, "{b}");
    assert_eq!(
        shapeshift_source_log::LogStore::segments(&log)
            .unwrap()
            .len(),
        2
    );
    // The log has one writer: its connector, deleted, let go of its claim, so one made again
    // on the log is its writer, and goes on from the log's head. One whose claim is someone
    // else's is refused.
    assert!(!store_dir.join("orders").join("writer.json").exists());
    let again = json!({ "name": "orders2", "log": true, "log_url": url, "flush_seconds": 3600 });
    std::fs::write(
        store_dir.join("orders").join("writer.json"),
        "{\"writer\":\"someone-else\"}",
    )
    .unwrap();
    let (s, b) = post("/api/connector/save", again.clone());
    assert_eq!(s, 400, "{b}");
    assert!(b.contains("written by another writer"), "{b}");
    // A save cut short after its claim (the console stopped before the connector was written
    // down) leaves the log claimed for the connector it was making: this console's id and the
    // connector's name. Made again, it is the same writer, and its claim stands.
    let console = std::fs::read_to_string(data_dir.join("console-id")).unwrap();
    std::fs::write(
        store_dir.join("orders").join("writer.json"),
        json!({ "writer": format!("{}/orders2", console.trim()) }).to_string(),
    )
    .unwrap();
    let (s, b) = post("/api/connector/save", again);
    assert_eq!(s, 200, "{b}");
    // Counted when it was made, before its first post: the log holds three records already.
    let now = listed(port);
    assert_eq!(now["connectors"][0]["log"]["head"], json!(3), "{now}");
    let auth = format!(
        "Bearer {}",
        serde_json::from_str::<Value>(&b).unwrap()["token"]
            .as_str()
            .unwrap()
    );
    let (s, b) = post_with(
        ingest,
        "/v1/ingest/orders2",
        &[("Authorization", &auth)],
        "{\"n\":3}",
    );
    assert_eq!(s, 202, "{b}");
    let (s, b) = post("/api/connector/flush", json!({ "name": "orders2" }));
    assert_eq!(s, 200, "{b}");
    assert_eq!(log.head().unwrap(), 4, "numbered on from the log's head");
    // Its bound lowered: the log is listed then (under its seal lock, no other lock held), and
    // what it holds in one piece is well under the new bound.
    let (s, b) = post(
        "/api/connector/save",
        json!({ "name": "orders2", "log_max_bytes": 512u64 << 20, "flush_seconds": 3600 }),
    );
    assert_eq!(s, 200, "{b}");
    let now = listed(port);
    assert_eq!(
        now["connectors"][0]["log"]["max_bytes"],
        json!(512u64 << 20),
        "{now}"
    );
    // A spool staged and never put (a console stopped before its put): put by the flusher
    // within a tick or two, with no post to make it due.
    let staged = data_dir.join("spool/orders2/sealing-left.jsonl");
    std::fs::write(&staged, "{\"n\":4}\n").unwrap();
    for _ in 0..50 {
        if !staged.exists() {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(!staged.exists(), "the staged spool was put");
    assert_eq!(log.head().unwrap(), 5);
    // A claim removed by hand (to let another writer have the log) stops this connector: its
    // seals check the claim, and never make it again. A seal the flusher may still have under
    // way (the one that put the staged spool) checks it again just before its put, after it
    // takes the spool: the post after the claim was removed is never put.
    let writer_file = store_dir.join("orders").join("writer.json");
    std::fs::remove_file(&writer_file).unwrap();
    let (s, b) = post_with(
        ingest,
        "/v1/ingest/orders2",
        &[("Authorization", &auth)],
        "{\"n\":5}",
    );
    assert_eq!(s, 202, "{b}");
    let (s, b) = post("/api/connector/flush", json!({ "name": "orders2" }));
    assert_eq!(s, 500, "{b}");
    assert!(b.contains("is gone"), "{b}");
    assert!(!writer_file.exists(), "not claimed again");
    assert_eq!(log.head().unwrap(), 5, "nothing sealed");
    let _ = std::fs::remove_dir_all(&data_dir);
    let _ = std::fs::remove_dir_all(&store_dir);
}

/// A delete decides on a listing of the log taken then, not on the count kept for a tick: a
/// segment sealed a moment ago is seen, and a log that cannot be listed is not taken for empty.
#[test]
fn a_log_connector_is_deleted_only_on_a_listing_of_its_log_taken_then() {
    use serde_json::{json, Value};
    let data_dir = std::env::temp_dir().join(format!("ss-serve-logdel-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data_dir);
    let port = free_port();
    let ingest = free_port();
    let mut cfg = ServeConfig::new(format!("127.0.0.1:{port}"), &data_dir);
    cfg.ingest_addr = Some(format!("127.0.0.1:{ingest}"));
    std::thread::spawn(move || {
        let _ = serve(cfg);
    });
    for _ in 0..100 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok()
            && request(port, "GET", "/api/health", None).0 == 200
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let post = |path: &str, body: Value| request(port, "POST", path, Some(&body.to_string()));
    let (s, b) = post(
        "/api/connector/save",
        json!({ "name": "gone", "log": true, "flush_seconds": 3600 }),
    );
    assert_eq!(s, 200, "{b}");
    // The log counted empty (and the count kept), then a segment sealed into it.
    let (s, _) = request(port, "GET", "/api/connectors", None);
    assert_eq!(s, 200);
    let log_dir = data_dir.join("spool/gone/log");
    let log = shapeshift_source_log::Log::create(&log_dir).unwrap();
    let file = data_dir.join("spool/gone/one.tmp");
    std::fs::write(&file, "{\"n\":0}\n").unwrap();
    log.seal(&file).unwrap().unwrap();
    let (s, b) = post("/api/connector/delete", json!({ "name": "gone" }));
    assert_eq!(s, 409, "the segment sealed within the tick is seen: {b}");
    assert!(b.contains("waiting"), "{b}");
    // A log that cannot be listed (here, a file where its directory was).
    std::fs::rename(&log_dir, data_dir.join("spool/gone/moved")).unwrap();
    std::fs::write(&log_dir, "not a directory").unwrap();
    let (s, b) = post("/api/connector/delete", json!({ "name": "gone" }));
    assert_eq!(s, 409, "{b}");
    assert!(
        b.contains("cannot be listed") && b.contains("waiting"),
        "{b}"
    );
    let (s, b) = post(
        "/api/connector/delete",
        json!({ "name": "gone", "discard": true }),
    );
    assert_eq!(s, 200, "{b}");
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn the_catalog_page_says_when_there_is_no_catalog() {
    let data_dir = std::env::temp_dir().join(format!("ss-serve-cat-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data_dir);
    let port = start(&data_dir);
    let parse = |s: &str| serde_json::from_str::<serde_json::Value>(s).unwrap();
    let (s, b) = request(port, "GET", "/api/catalog", None);
    assert_eq!(s, 200);
    let v = parse(&b);
    assert_eq!(v["configured"], false);
    // This crate's tests build without `catalog` unless asked.
    assert_eq!(v["available"], cfg!(feature = "catalog"));
    let (s, b) = request(port, "POST", "/api/catalog/refresh", Some("{}"));
    assert_eq!(
        (s, parse(&b)["configured"].clone()),
        (200, serde_json::json!(false))
    );
    let (s, _) = request(
        port,
        "POST",
        "/api/catalog/table",
        Some(r#"{"levels":["a"],"name":"t"}"#),
    );
    assert_eq!(s, 404, "no catalog configured");
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn a_dataset_lookup_says_404_only_for_a_dataset_that_is_not_there() {
    let data_dir = std::env::temp_dir().join(format!("ss-serve-find-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data_dir);
    let port = start(&data_dir);
    let (s, body) = request(port, "POST", "/api/dataset", Some(r#"{"name":"never"}"#));
    assert_eq!(s, 404, "{body}");
    // A stored dataset whose file does not read is not "absent": MCP's save reads a 404 as
    // "new", and would replace it.
    std::fs::write(data_dir.join("datasets/torn.json"), r#"{"name":"#).unwrap();
    let (s, body) = request(port, "POST", "/api/dataset", Some(r#"{"name":"torn"}"#));
    assert_eq!(s, 500, "{body}");
    assert!(body.contains("could not be read"), "{body}");
    let _ = std::fs::remove_dir_all(&data_dir);
}

/// `webhook-signature`'s value for a post, as Standard Webhooks sign one (what Debezium Server's
/// HTTP sink sends with `authentication.type=standard-webhooks`).
fn webhook_signature(secret: &str, id: &str, ts: i64, body: &str) -> String {
    use base64::Engine as _;
    let b64 = &base64::engine::general_purpose::STANDARD;
    let key = b64.decode(secret.strip_prefix("whsec_").unwrap()).unwrap();
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, &key);
    let tag = ring::hmac::sign(&key, format!("{id}.{ts}.{body}").as_bytes());
    format!("v1,{}", b64.encode(tag.as_ref()))
}

/// A connector given a signing secret takes posts signed with it in place of its token, each
/// known by its `webhook-id` (a retry is acknowledged and not added); a post signed otherwise,
/// too old, or naming a wrong token is refused. A new secret ends the old one, and `off` ends
/// signing. The secret is shown once, and the file that keeps it is the owner's alone.
#[test]
fn a_connector_takes_posts_signed_with_its_signing_secret() {
    use serde_json::{json, Value};
    let data_dir = std::env::temp_dir().join(format!("ss-serve-signed-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data_dir);
    let port = free_port();
    let ingest = free_port();
    let mut cfg = ServeConfig::new(format!("127.0.0.1:{port}"), &data_dir);
    cfg.ingest_addr = Some(format!("127.0.0.1:{ingest}"));
    std::thread::spawn(move || {
        let _ = serve(cfg);
    });
    for _ in 0..100 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok()
            && request(port, "GET", "/api/health", None).0 == 200
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let post = |path: &str, body: Value| request(port, "POST", path, Some(&body.to_string()));
    let parse = |s: &str| serde_json::from_str::<Value>(s).unwrap();
    let (s, b) = post(
        "/api/connector/save",
        json!({ "name": "cdc", "log": true, "flush_seconds": 3600 }),
    );
    assert_eq!(s, 200, "{b}");
    let token = parse(&b)["token"].as_str().unwrap().to_string();
    let now = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64
    };
    let signed = |secret: &str, id: &str, ts: i64, body: &str| {
        let sig = webhook_signature(secret, id, ts, body);
        let ts = ts.to_string();
        post_with(
            ingest,
            "/v1/ingest/cdc",
            &[
                ("webhook-id", id),
                ("webhook-timestamp", &ts),
                ("webhook-signature", &sig),
            ],
            body,
        )
    };
    // No secret yet: a signed post needs the token.
    let (s, b) = signed(
        "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw",
        "m0",
        now(),
        "{\"n\":0}",
    );
    assert_eq!(s, 401, "{b}");

    let (s, b) = post("/api/connector/webhook", json!({ "name": "cdc" }));
    assert_eq!(s, 200, "{b}");
    let secret = parse(&b)["webhook_secret"].as_str().unwrap().to_string();
    assert!(secret.starts_with("whsec_"), "{secret}");
    let (_, b) = request(port, "GET", "/api/connectors", None);
    assert_eq!(parse(&b)["connectors"][0]["webhook"], true, "{b}");
    assert!(!b.contains(&secret), "the secret is shown once: {b}");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mode = std::fs::metadata(data_dir.join("connectors.json"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    let body = "{\"op\":\"c\",\"after\":{\"id\":1}}";
    assert_eq!(signed(&secret, "m1", now(), body).0, 202);
    // Its retry, the same id and body: acknowledged, not added.
    let (s, b) = signed(&secret, "m1", now(), body);
    assert_eq!(
        (s, parse(&b)["duplicate"].clone()),
        (200, json!(true)),
        "{b}"
    );
    // Sent again under another `Idempotency-Key`, which the signature does not cover: still
    // that post, named by its `webhook-id`.
    let ts = now();
    let sig = webhook_signature(&secret, "m1", ts, body);
    let ts = ts.to_string();
    let (s, b) = post_with(
        ingest,
        "/v1/ingest/cdc",
        &[
            ("Idempotency-Key", "another"),
            ("webhook-id", "m1"),
            ("webhook-timestamp", &ts),
            ("webhook-signature", &sig),
        ],
        body,
    );
    assert_eq!(
        (s, parse(&b)["duplicate"].clone()),
        (200, json!(true)),
        "{b}"
    );
    // Signed otherwise, too old, or without its id: refused, in the words a post without the
    // token gets (the reason is the console's to see, in its log).
    let (s, refused) = signed("whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw", "m2", now(), body);
    assert_eq!(s, 401, "{refused}");
    assert!(refused.contains("Authorization: Bearer"), "{refused}");
    let (s, b) = signed(&secret, "m2", now() - 600, body);
    assert_eq!((s, &b), (401, &refused));
    let sig = webhook_signature(&secret, "m2", now(), body);
    let (s, _) = post_with(
        ingest,
        "/v1/ingest/cdc",
        &[("webhook-signature", &sig)],
        body,
    );
    assert_eq!(s, 401);
    // A post that names a token is held to it, signed or not.
    let ts = now();
    let sig = webhook_signature(&secret, "m3", ts, body);
    let ts = ts.to_string();
    let (s, _) = post_with(
        ingest,
        "/v1/ingest/cdc",
        &[
            ("Authorization", "Bearer ssi_wrong"),
            ("webhook-id", "m3"),
            ("webhook-timestamp", &ts),
            ("webhook-signature", &sig),
        ],
        body,
    );
    assert_eq!(s, 401);
    // The token still works.
    let auth = format!("Bearer {token}");
    assert_eq!(
        post_with(ingest, "/v1/ingest/cdc", &[("Authorization", &auth)], body).0,
        202
    );

    // A new secret ends the old one.
    let (_, b) = post("/api/connector/webhook", json!({ "name": "cdc" }));
    let again = parse(&b)["webhook_secret"].as_str().unwrap().to_string();
    assert_ne!(again, secret);
    assert_eq!(signed(&secret, "m4", now(), body).0, 401);
    assert_eq!(signed(&again, "m4", now(), body).0, 202);
    // `off`: posts need the token again.
    let (s, b) = post(
        "/api/connector/webhook",
        json!({ "name": "cdc", "off": true }),
    );
    assert_eq!(
        (s, parse(&b)["webhook_secret"].clone()),
        (200, Value::Null),
        "{b}"
    );
    let (s, b) = signed(&again, "m5", now(), body);
    assert_eq!(s, 401, "{b}");
    assert!(b.contains("Authorization: Bearer"), "{b}");
    let (s, _) = post("/api/connector/webhook", json!({ "name": "nope" }));
    assert_eq!(s, 404);

    // Three posts landed, once each.
    let spooled = std::fs::read_to_string(data_dir.join("spool/cdc/spool.jsonl")).unwrap();
    assert_eq!(spooled.lines().count(), 3, "{spooled}");
    let _ = std::fs::remove_dir_all(&data_dir);
}
