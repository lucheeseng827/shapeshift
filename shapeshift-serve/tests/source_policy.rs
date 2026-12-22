//! What a console with sources allowed lets a spec's source read and where it may send it:
//! only its own credential variables (`SHAPESHIFT_…`, or `--allow-env`), and a credential only
//! to the hosts `--source-hosts` lists. A test binary of its own: it sets environment
//! variables, which no other test's server threads may be reading meanwhile.
#![cfg(feature = "http")]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::json;
use shapeshift_serve::{serve, ServeConfig};

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn request(port: u16, method: &str, path: &str, body: &str) -> (u16, String) {
    let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    let raw = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    s.write_all(raw.as_bytes()).unwrap();
    let mut resp = String::new();
    s.read_to_string(&mut resp).unwrap();
    let status = resp
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or(0);
    let body = resp
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or_default();
    (status, body)
}

/// `(id, v)` rows, served `?since=` inclusive in `(v, id)` order, as one JSON array.
fn endpoint(rows: Arc<Mutex<Vec<(i64, i64)>>>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut r = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            if r.read_line(&mut line).is_err() {
                continue;
            }
            loop {
                let mut h = String::new();
                if r.read_line(&mut h).unwrap_or(0) == 0 || h.trim_end().is_empty() {
                    break;
                }
            }
            let target = line.split_whitespace().nth(1).unwrap_or("/");
            let since: i64 = target
                .split_once("since=")
                .and_then(|(_, v)| v.split('&').next())
                .and_then(|v| v.parse().ok())
                .unwrap_or(i64::MIN);
            let mut all: Vec<(i64, i64)> = rows
                .lock()
                .unwrap()
                .iter()
                .copied()
                .filter(|(_, v)| *v >= since)
                .collect();
            all.sort_by_key(|(id, v)| (*v, *id));
            let body = json!(all
                .iter()
                .map(|(id, v)| json!({"id": id, "v": v}))
                .collect::<Vec<_>>())
            .to_string();
            let _ = write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
                 Connection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    base
}

/// A console with sources allowed, held to `hosts` and `allow_env`: its port.
fn console(name: &str, hosts: &[&str], allow_env: &[&str]) -> (u16, std::path::PathBuf) {
    let data_dir = std::env::temp_dir().join(format!("ss-serve-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data_dir);
    std::fs::create_dir_all(&data_dir).unwrap();
    let port = free_port();
    let mut cfg = ServeConfig::new(format!("127.0.0.1:{port}"), &data_dir);
    cfg.allow_sources = true;
    cfg.source_hosts = hosts.iter().map(|h| h.to_string()).collect();
    cfg.allow_env = allow_env.iter().map(|v| v.to_string()).collect();
    std::thread::spawn(move || {
        let _ = serve(cfg);
    });
    for _ in 0..100 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok()
            && request(port, "GET", "/api/health", "").0 == 200
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    (port, data_dir)
}

/// Save a dataset pulling from `base` with `auth` (YAML, or empty), and run it.
fn run_with(port: u16, base: &str, auth: &str) -> (u16, String) {
    let spec = format!(
        "dataset: o\nsource:\n  http:\n    url: {base}/orders\n{auth}output: {{ format: iceberg, path: x }}\n"
    );
    let body = json!({ "name": "o", "input_path": "", "spec_yaml": spec }).to_string();
    assert_eq!(request(port, "POST", "/api/dataset/save", &body).0, 200);
    request(
        port,
        "POST",
        "/api/dataset/run",
        &json!({ "name": "o" }).to_string(),
    )
}

#[test]
fn a_console_sends_only_its_own_credentials_and_only_to_the_hosts_it_lists() {
    let base = endpoint(Arc::new(Mutex::new(vec![(1, 1), (2, 2)])));
    // A variable of this test alone, named as the console's own.
    let var = format!("SHAPESHIFT_TEST_TOKEN_{}", std::process::id());
    std::env::set_var(&var, "s3cret");
    // And one that is not the console's.
    let other = format!("OTHER_TEST_TOKEN_{}", std::process::id());
    std::env::set_var(&other, "s3cret");

    // No list: any other variable is refused by name; the console's own, being set, is
    // refused for want of a list of hosts to send it to.
    let (port, dir) = console("policy-open", &[], &[]);
    let (s, b) = run_with(
        port,
        &base,
        &format!("    auth: {{ bearer_env: {other} }}\n"),
    );
    assert_eq!(s, 400, "{b}");
    assert!(
        b.contains("`source.http.auth.bearer_env`") && b.contains("--allow-env"),
        "{b}"
    );
    let (s, b) = run_with(port, &base, &format!("    auth: {{ bearer_env: {var} }}\n"));
    assert_eq!(s, 400, "{b}");
    assert!(b.contains("--source-hosts") && b.contains(&var), "{b}");
    // Without credentials it pulls from any host, as before.
    let (s, b) = run_with(port, &base, "");
    assert_eq!(s, 200, "{b}");
    std::fs::remove_dir_all(&dir).ok();

    // Listed: the credential goes to the listed host, and to no other.
    let (port, dir) = console("policy-listed", &["127.0.0.1"], &[]);
    let (s, b) = run_with(port, &base, &format!("    auth: {{ bearer_env: {var} }}\n"));
    assert_eq!(s, 200, "{b}");
    std::fs::remove_dir_all(&dir).ok();
    let (port, dir) = console("policy-elsewhere", &["api.example.com"], &[]);
    let (s, b) = run_with(port, &base, &format!("    auth: {{ bearer_env: {var} }}\n"));
    assert_eq!(s, 400, "{b}");
    assert!(
        b.contains("may not reach") && b.contains("--source-hosts"),
        "{b}"
    );
    std::fs::remove_dir_all(&dir).ok();

    // A variable named by `--allow-env` is the operator's to give.
    let (port, dir) = console("policy-allowed", &["127.0.0.1"], &[&other]);
    let (s, b) = run_with(
        port,
        &base,
        &format!("    auth: {{ bearer_env: {other} }}\n"),
    );
    assert_eq!(s, 200, "{b}");
    std::fs::remove_dir_all(&dir).ok();
    std::env::remove_var(&var);
    std::env::remove_var(&other);
}
