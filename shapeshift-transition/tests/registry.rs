//! A side's schema registry over HTTP, end to end through a spec file: the ids the records
//! carry looked up on both registries, the topics' subjects compared, the credentials sent,
//! what a registry that refuses says, a registry on one side only, a wrong URL, a redirect,
//! and HTTPS to a registry whose CA the spec names. The registries are fakes that speak the
//! API's three reads, on this machine.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use shapeshift_transition::filelog::format_record;
use shapeshift_transition::run::{run_check, CheckArgs};
use shapeshift_transition::{Kind, Record, State};

/// What a fake registry answers: a path, and its status and body. A redirect's body is where
/// it points (its `Location`).
type Routes = BTreeMap<String, (u16, String)>;

/// The requests a fake registry was sent: each path, and its `Authorization` header.
type Seen = Arc<Mutex<Vec<(String, Option<String>)>>>;

/// The environment is the process's: these tests set variables, so one at a time.
fn env_lock() -> MutexGuard<'static, ()> {
    static ENV: Mutex<()> = Mutex::new(());
    ENV.lock().unwrap_or_else(|p| p.into_inner())
}

/// How a fake answers what it does not hold: as a registry does, or as a web server does.
#[derive(Clone, Copy, PartialEq)]
enum NotFound {
    Registry,
    Html,
}

/// A registry on this machine that answers `routes`, and 404 to anything else; over TLS with
/// `tls`.
fn serve(
    routes: Routes,
    not_found: NotFound,
    tls: Option<Arc<rustls::ServerConfig>>,
) -> (String, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let url = match tls {
        Some(_) => format!("https://localhost:{port}"),
        None => format!("http://127.0.0.1:{port}"),
    };
    let seen: Seen = Arc::default();
    let log = seen.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(tcp) = stream else { return };
            match &tls {
                Some(config) => {
                    let Ok(conn) = rustls::ServerConnection::new(config.clone()) else {
                        continue;
                    };
                    let mut s = rustls::StreamOwned::new(conn, tcp);
                    answer(&mut s, &routes, not_found, &log);
                    s.conn.send_close_notify();
                    let _ = s.flush();
                }
                None => {
                    let mut s = tcp;
                    answer(&mut s, &routes, not_found, &log);
                }
            }
        }
    });
    (url, seen)
}

fn registry(routes: Routes) -> (String, Seen) {
    serve(routes, NotFound::Registry, None)
}

/// Read one request's head, and answer it.
fn answer(s: &mut impl ReadWrite, routes: &Routes, not_found: NotFound, log: &Seen) {
    let mut head = Vec::new();
    let mut buf = [0u8; 1024];
    while !head.windows(4).any(|w| w == b"\r\n\r\n") {
        match s.read(&mut buf) {
            Ok(0) | Err(_) => return,
            Ok(n) => head.extend_from_slice(&buf[..n]),
        }
    }
    let head = String::from_utf8_lossy(&head).into_owned();
    let mut lines = head.split("\r\n");
    let path = lines
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .unwrap_or("")
        .to_string();
    let auth = lines.find_map(|h| {
        let (k, v) = h.split_once(':')?;
        k.eq_ignore_ascii_case("authorization")
            .then(|| v.trim().to_string())
    });
    log.lock().unwrap().push((path.clone(), auth));
    let (status, body, kind) = match routes.get(&path) {
        Some((status, body)) => (
            *status,
            body.clone(),
            "application/vnd.schemaregistry.v1+json",
        ),
        None if not_found == NotFound::Html => (
            404,
            "<html><body>Not Found</body></html>".to_string(),
            "text/html",
        ),
        None => (
            404,
            r#"{"error_code":40403,"message":"Schema not found"}"#.to_string(),
            "application/vnd.schemaregistry.v1+json",
        ),
    };
    let location = match status {
        300..=399 => format!("Location: {body}\r\n"),
        _ => String::new(),
    };
    let _ = write!(
        s,
        "HTTP/1.1 {status} X\r\nContent-Type: {kind}\r\n{location}Content-Length: {}\r\n\
         Connection: close\r\n\r\n{body}",
        body.len()
    );
}

trait ReadWrite: Read + Write {}
impl<T: Read + Write> ReadWrite for T {}

/// A registry's answers: schemas by id, and subjects with their versions and latest id.
fn routes(schemas: &[(u32, &str)], subjects: &[(&str, &[u32], u32)]) -> Routes {
    let mut r = Routes::new();
    for (id, schema) in schemas {
        r.insert(
            format!("/schemas/ids/{id}"),
            (200, serde_json::json!({ "schema": schema }).to_string()),
        );
    }
    for (subject, versions, latest) in subjects {
        r.insert(
            format!("/subjects/{subject}/versions"),
            (200, serde_json::json!(versions).to_string()),
        );
        r.insert(
            format!("/subjects/{subject}/versions/latest"),
            (
                200,
                serde_json::json!({ "subject": subject, "version": versions.last(), "id": latest })
                    .to_string(),
            ),
        );
    }
    r
}

fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!(
        "shapeshift-transition-registry-{}-{name}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

/// Twenty records, framed as a registry's serializer writes them: half under schema id 1,
/// half under id 2.
fn records() -> Vec<Record> {
    (0..20)
        .map(|n| Record {
            offset: n,
            timestamp_ms: 1_700_000_000_000 + n,
            key: Some(format!("k{n}").into_bytes()),
            value: Some([&[0u8, 0, 0, 0, 1 + (n % 2) as u8][..], b"payload"].concat()),
            headers: Vec::new(),
        })
        .collect()
}

fn write_dump(dir: &Path, records: &[Record]) {
    let topic = dir.join("topics").join("orders");
    std::fs::create_dir_all(&topic).unwrap();
    let lines: Vec<String> = records.iter().map(format_record).collect();
    std::fs::write(topic.join("0.jsonl"), lines.join("\n") + "\n").unwrap();
}

/// Both sides' dumps, and a spec naming each side's registry.
fn spec(name: &str, old: &str, new: &str) -> PathBuf {
    sides(
        name,
        &format!("{{ dir: old, registry: {old} }}"),
        &format!("{{ dir: new, registry: {new} }}"),
    )
}

/// Both sides' dumps, and a spec with these two sides.
fn sides(name: &str, old: &str, new: &str) -> PathBuf {
    let base = dir(name);
    write_dump(&base.join("old"), &records());
    write_dump(&base.join("new"), &records());
    let spec = base.join("transition.yaml");
    std::fs::write(
        &spec,
        format!(
            "transition:\n  old: {old}\n  new: {new}\n  topics: [orders]\n  sample: {{ \
             records: all, range: 10 }}\n"
        ),
    )
    .unwrap();
    spec
}

fn args(spec: PathBuf) -> CheckArgs {
    CheckArgs {
        spec,
        journal: None,
        require: None,
        seed: Some(7),
        drill: None,
        insecure: true,
    }
}

const ORDER: &str = r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"long"}]}"#;
const REFUND: &str = r#"{"type":"record","name":"Refund","fields":[{"name":"id","type":"long"}]}"#;

#[test]
fn a_copy_whose_registry_holds_the_same_schemas_is_proven() {
    let _env = env_lock();
    // The new registry wrote its schemas with other spacing: the same schemas.
    let spaced =
        r#"{ "name": "Order", "type": "record", "fields": [ {"type": "long", "name": "id"} ] }"#;
    let (old, _) = registry(routes(
        &[(1, ORDER), (2, REFUND)],
        &[("orders-value", &[1, 2], 2)],
    ));
    let (new, _) = registry(routes(
        &[(1, spaced), (2, REFUND)],
        &[("orders-value", &[1, 2], 2)],
    ));
    let checked = run_check(&args(spec(
        "same",
        &format!("{{ url: '{old}' }}"),
        &format!("{{ url: '{new}/' }}"),
    )))
    .unwrap();
    let r = &checked.report;
    assert_eq!(r.state, State::Proven, "{}", r.text());
    assert_eq!(
        (r.schemas.seen, r.schemas.checked, r.schemas.unresolved),
        (2, 2, 0)
    );
    // `orders-key` is on neither: not compared, and not a finding.
    assert_eq!(r.schemas.subjects, 1);
    assert!(r.text().contains("1 subject(s) compared"), "{}", r.text());
}

#[test]
fn a_registry_that_differs_is_found_by_id_and_by_subject() {
    let _env = env_lock();
    let (old, seen) = registry(routes(
        &[(1, ORDER), (2, REFUND)],
        &[("orders-value", &[1, 2], 2), ("orders-key", &[1], 3)],
    ));
    // Id 2 is another schema here; `orders-value` lacks a version; `orders-key` is missing.
    let (new, _) = registry(routes(
        &[(1, ORDER), (2, ORDER)],
        &[("orders-value", &[1], 1)],
    ));
    std::env::set_var("SS_TEST_REGISTRY_KEY", "key-1");
    std::env::set_var("SS_TEST_REGISTRY_SECRET", "s3cret");
    let checked = run_check(&args(spec(
        "differs",
        &format!(
            "{{ url: '{old}', username_env: SS_TEST_REGISTRY_KEY, password_env: \
             SS_TEST_REGISTRY_SECRET }}"
        ),
        &format!("{{ url: '{new}' }}"),
    )))
    .unwrap();
    let r = &checked.report;
    assert_eq!(r.state, State::Diverged);
    assert_eq!((r.schemas.checked, r.schemas.subjects), (2, 2));
    let found: Vec<(String, String)> = r
        .schemas
        .findings
        .iter()
        .inspect(|f| assert_eq!(f.kind, Kind::Schema))
        .map(|f| (f.topic.clone(), f.detail.clone()))
        .collect();
    assert_eq!(found.len(), 3, "{found:?}");
    assert!(found[0].0 == "schema id 2" && found[0].1.contains("another schema"));
    assert!(found[1].0 == "subject orders-key" && found[1].1.contains("no such subject"));
    assert!(
        found[2].0 == "subject orders-value" && found[2].1.contains("old [1, 2], new [1]"),
        "{found:?}"
    );
    // The old registry was sent its credential, as basic auth, on every read.
    let seen = seen.lock().unwrap();
    assert!(!seen.is_empty());
    for (path, auth) in seen.iter() {
        assert_eq!(auth.as_deref(), Some("Basic a2V5LTE6czNjcmV0"), "{path}");
    }
}

#[test]
fn a_registry_that_refuses_says_so_and_a_credential_needs_https() {
    let _env = env_lock();
    let mut refusing = Routes::new();
    refusing.insert(
        "/schemas/ids/1".into(),
        (401, r#"{"error_code":401,"message":"Unauthorized"}"#.into()),
    );
    let (old, _) = registry(refusing);
    let (new, _) = registry(routes(&[(1, ORDER), (2, REFUND)], &[]));
    let e = run_check(&args(spec(
        "refuses",
        &format!("{{ url: '{old}' }}"),
        &format!("{{ url: '{new}' }}"),
    )))
    .unwrap_err()
    .to_string();
    assert!(
        e.contains("old side") && e.contains("401") && e.contains("credentials"),
        "{e}"
    );

    // A credential over plain HTTP, without --insecure-source: refused before anything is
    // read, by name.
    std::env::set_var("SS_TEST_REGISTRY_TOKEN", "t0ken");
    let mut a = args(spec(
        "plaintext",
        &format!("{{ url: '{old}', bearer_env: SS_TEST_REGISTRY_TOKEN }}"),
        &format!("{{ url: '{new}' }}"),
    ));
    a.insecure = false;
    let e = run_check(&a).unwrap_err().to_string();
    assert!(
        e.contains("old.registry") && e.contains("--insecure-source"),
        "{e}"
    );

    // Allowed, the token goes as a bearer, without the newline a file read leaves on it.
    std::env::set_var("SS_TEST_REGISTRY_TOKEN", "t0ken\n");
    let (old, seen) = registry(routes(&[(1, ORDER), (2, REFUND)], &[]));
    a.insecure = true;
    let spec = spec(
        "bearer",
        &format!("{{ url: '{old}', bearer_env: SS_TEST_REGISTRY_TOKEN }}"),
        &format!("{{ url: '{new}' }}"),
    );
    a.spec = spec;
    assert_eq!(run_check(&a).unwrap().report.state, State::Proven);
    let seen = seen.lock().unwrap();
    assert!(!seen.is_empty());
    assert!(seen
        .iter()
        .all(|(_, auth)| auth.as_deref() == Some("Bearer t0ken")));
}

#[test]
fn a_registry_on_one_side_only_leaves_what_it_cannot_judge_unresolved() {
    let _env = env_lock();
    let (old, _) = registry(routes(
        &[(1, ORDER), (2, REFUND)],
        &[("orders-value", &[1, 2], 2)],
    ));
    // The new side is dumps with no `schemas.json` and no registry: nothing to say an id or a
    // subject is missing from, so nothing is claimed, and the run is not made to diverge.
    let checked = run_check(&args(sides(
        "one-sided",
        &format!("{{ dir: old, registry: {{ url: '{old}' }} }}"),
        "{ dir: new }",
    )))
    .unwrap();
    let r = &checked.report;
    assert_eq!(r.state, State::Proven, "{}", r.text());
    assert!(r.schemas.findings.is_empty());
    assert_eq!(
        (r.schemas.checked, r.schemas.unresolved),
        (0, 2),
        "{}",
        r.text()
    );
    assert_eq!((r.schemas.subjects, r.schemas.subjects_unresolved), (0, 1));
    assert!(
        r.text().contains("0 subject(s) compared (1 not:"),
        "{}",
        r.text()
    );

    // The other way round: the old side resolves nothing, so nothing is asked of the new.
    let (new, seen) = registry(routes(&[(1, ORDER)], &[("orders-value", &[1], 1)]));
    let checked = run_check(&args(sides(
        "one-sided-new",
        "{ dir: old }",
        &format!("{{ dir: new, registry: {{ url: '{new}' }} }}"),
    )))
    .unwrap();
    assert_eq!(checked.report.state, State::Proven);
    assert_eq!(checked.report.schemas.unresolved, 2);
    assert!(seen.lock().unwrap().is_empty());
}

#[test]
fn a_url_that_is_not_the_registrys_base_is_said_so() {
    let _env = env_lock();
    // The registry is under `/api`; the spec names the host's root, where a web server answers.
    let mut under_api = Routes::new();
    for (path, answer) in routes(&[(1, ORDER), (2, REFUND)], &[]) {
        under_api.insert(format!("/api{path}"), answer);
    }
    let (root, _) = serve(under_api, NotFound::Html, None);
    let e = run_check(&args(spec(
        "wrong-base",
        &format!("{{ url: '{root}' }}"),
        &format!("{{ url: '{root}/api' }}"),
    )))
    .unwrap_err()
    .to_string();
    assert!(
        e.contains("old side") && e.contains("is `url` the registry's base"),
        "{e}"
    );
}

#[test]
fn a_redirect_is_not_followed_with_the_credential() {
    let _env = env_lock();
    let (elsewhere, followed) = registry(routes(&[(1, ORDER), (2, REFUND)], &[]));
    let mut moved = Routes::new();
    moved.insert(
        "/schemas/ids/1".into(),
        (302, format!("{elsewhere}/schemas/ids/1")),
    );
    let (old, _) = registry(moved);
    std::env::set_var("SS_TEST_REGISTRY_REDIRECT_SECRET", "s3cret");
    let e = run_check(&args(spec(
        "redirect",
        &format!("{{ url: '{old}', username: u, password_env: SS_TEST_REGISTRY_REDIRECT_SECRET }}"),
        &format!("{{ url: '{elsewhere}' }}"),
    )))
    .unwrap_err()
    .to_string();
    assert!(e.contains("302"), "{e}");
    // The old side is read first, so nothing reached the redirect's target: not the
    // redirect, and not the new side's own reads, which the refusal stopped.
    assert!(followed.lock().unwrap().is_empty());
}

/// A CA, and a certificate it signed for `localhost`, served by rustls.
fn tls() -> (String, Arc<rustls::ServerConfig>) {
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let mut ca = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    ca.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca.distinguished_name
        .push(rcgen::DnType::CommonName, "shapeshift test CA");
    let ca = ca.self_signed(&ca_key).unwrap();
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = rcgen::CertificateParams::new(vec!["localhost".to_string()])
        .unwrap()
        .signed_by(&key, &ca, &ca_key)
        .unwrap();
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(
        vec![cert.der().clone()],
        rustls::pki_types::PrivateKeyDer::Pkcs8(key.serialize_der().into()),
    )
    .unwrap();
    (ca.pem(), Arc::new(config))
}

#[test]
fn https_to_a_registry_is_checked_against_the_ca_the_spec_names() {
    let _env = env_lock();
    let (ca, config) = tls();
    let answers = routes(&[(1, ORDER), (2, REFUND)], &[("orders-value", &[1], 1)]);
    let (old, _) = serve(answers.clone(), NotFound::Registry, Some(config.clone()));
    let (new, _) = serve(answers, NotFound::Registry, Some(config));
    let spec = spec(
        "https",
        &format!("{{ url: '{old}', ca_file: ca.pem }}"),
        &format!("{{ url: '{new}', ca_file: ca.pem }}"),
    );
    std::fs::write(spec.parent().unwrap().join("ca.pem"), &ca).unwrap();
    let checked = run_check(&args(spec.clone())).unwrap();
    assert_eq!(checked.report.state, State::Proven);
    assert_eq!(
        (
            checked.report.schemas.checked,
            checked.report.schemas.subjects
        ),
        (2, 1)
    );

    // Without the CA, the certificate chains to no root the client trusts: refused.
    let text = std::fs::read_to_string(&spec)
        .unwrap()
        .replacen(", ca_file: ca.pem", "", 1);
    std::fs::write(&spec, text).unwrap();
    std::fs::remove_file(spec.with_extension("journal")).unwrap();
    let e = run_check(&args(spec)).unwrap_err().to_string();
    assert!(
        e.contains("old side") && e.to_ascii_lowercase().contains("certificate"),
        "{e}"
    );
}
