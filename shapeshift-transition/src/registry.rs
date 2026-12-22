//! A side's schema registry, read over HTTP: the API Confluent's Schema Registry serves, and
//! Karapace, Redpanda and Apicurio's compatibility API with it. Three reads, all `GET`:
//!
//! | Path | What it gives |
//! |---|---|
//! | `/schemas/ids/<id>` | The schema an id names: what a record's framing points at |
//! | `/subjects/<subject>/versions` | A subject's versions |
//! | `/subjects/<subject>/versions/latest` | The id its latest version names |
//!
//! Nothing is registered, changed or deleted: like a [`Log`], a registry is only read.
//! [`Registered`] puts one in front of a side, so that a side's schemas come from it.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use serde_json::Value;

use crate::log::{Bounds, Log, Subject, TopicPartition};
use crate::record::Record;
use crate::spec::SideRegistry;
use crate::{Error, Result};

/// An answer larger than this is refused: a schema is kilobytes, a subject's versions fewer.
const MAX_ANSWER: u64 = 8 << 20;

/// How long one read may take.
const TIMEOUT: Duration = Duration::from_secs(30);

/// A registry, as one side reads it.
pub struct Registry {
    side: String,
    agent: ureq::Agent,
    /// The URL the paths go under, without a trailing `/`.
    base: String,
    authorization: Option<String>,
}

impl std::fmt::Debug for Registry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Registry")
            .field("side", &self.side)
            .field("base", &self.base)
            .field("authenticates", &self.authorization.is_some())
            .finish()
    }
}

impl Registry {
    /// The registry `spec` names, for the side `side`. A credential is read from the variable
    /// the spec names now, and sent only over HTTPS unless `insecure`. `base` is the spec's
    /// directory, which a `ca_file` is read from.
    pub fn connect(side: &str, spec: &SideRegistry, base: &Path, insecure: bool) -> Result<Self> {
        let spec_err = |m: String| Error::Spec(format!("`{side}.registry`: {m}"));
        let url = spec.url.trim_end_matches('/').to_string();
        let https = url
            .get(..8)
            .is_some_and(|s| s.eq_ignore_ascii_case("https://"));
        if spec.authenticates() && !https && !insecure {
            return Err(spec_err(format!(
                "{url} is plain HTTP, and the registry's credentials would cross it in the \
                 clear: use https://, or pass --insecure-source"
            )));
        }
        let env = |name: &str| -> Result<String> {
            match std::env::var(name) {
                Ok(v) if !v.is_empty() => Ok(v),
                _ => Err(spec_err(format!("the variable `{name}` is not set"))),
            }
        };
        let authorization = if let Some(token) = &spec.bearer_env {
            // A token has no spaces: one read from a file keeps its newline, which no header
            // may carry. A password is sent as it is.
            Some(format!("Bearer {}", env(token)?.trim()))
        } else if let Some(password) = &spec.password_env {
            let user = match (&spec.username, &spec.username_env) {
                (Some(u), _) => u.clone(),
                (None, Some(v)) => env(v)?,
                (None, None) => return Err(spec_err("basic auth names no user".into())),
            };
            use base64::Engine as _;
            let pair = format!("{user}:{}", env(password)?);
            Some(format!(
                "Basic {}",
                base64::engine::general_purpose::STANDARD.encode(pair)
            ))
        } else {
            None
        };
        let mut config = ureq::Agent::config_builder()
            .timeout_global(Some(TIMEOUT))
            .http_status_as_error(false)
            // A redirect could carry the credential elsewhere: a registry's API has none.
            .max_redirects(0)
            .user_agent(concat!("shapeshift-transition/", env!("CARGO_PKG_VERSION")));
        if is_loopback(&url) {
            // A registry on this machine is never reached through a proxy.
            config = config.proxy(None);
        }
        if let Some(file) = &spec.ca_file {
            let path = base.join(file);
            let pem = std::fs::read(&path)
                .map_err(|e| spec_err(format!("reading {}: {e}", path.display())))?;
            let mut certs = Vec::new();
            for item in ureq::tls::parse_pem(&pem) {
                match item {
                    Ok(ureq::tls::PemItem::Certificate(c)) => certs.push(c),
                    Ok(_) => {}
                    Err(e) => return Err(spec_err(format!("{} is not PEM: {e}", path.display()))),
                }
            }
            if certs.is_empty() {
                return Err(spec_err(format!("{} holds no certificate", path.display())));
            }
            config = config.tls_config(
                ureq::tls::TlsConfig::builder()
                    .root_certs(ureq::tls::RootCerts::new_with_certs(&certs))
                    .build(),
            );
        }
        Ok(Registry {
            side: side.to_string(),
            agent: config.build().into(),
            base: url,
            authorization,
        })
    }

    fn error(&self, message: String) -> Error {
        Error::Log {
            side: self.side.clone(),
            message: format!("its registry: {message}"),
        }
    }

    /// The JSON at `path`, or `None` when the registry has nothing there (404).
    fn get(&self, path: &str) -> Result<Option<Value>> {
        let url = format!("{}{path}", self.base);
        let mut request = self.agent.get(&url).header(
            "Accept",
            "application/vnd.schemaregistry.v1+json, application/json",
        );
        if let Some(a) = &self.authorization {
            request = request.header("Authorization", a);
        }
        let mut answer = request
            .call()
            .map_err(|e| self.error(format!("GET {url}: {e}")))?;
        let status = answer.status().as_u16();
        let body = answer
            .body_mut()
            .with_config()
            .limit(MAX_ANSWER)
            .read_to_vec()
            .map_err(|e| self.error(format!("GET {url}: {e}")))?;
        if status == 404 {
            // A registry says what it has not got (`{"error_code": 40403, ...}`); a 404 without
            // that is from something else at that URL: a wrong path, a proxy.
            let registrys = serde_json::from_slice::<Value>(&body)
                .ok()
                .is_some_and(|v| v.get("error_code").is_some());
            if registrys {
                return Ok(None);
            }
            return Err(self.error(format!(
                "GET {url} answered 404 without a registry's error: is `url` the registry's \
                 base?"
            )));
        }
        if !(200..300).contains(&status) {
            let text = String::from_utf8_lossy(&body[..body.len().min(200)]).into_owned();
            let hint = match status {
                401 | 403 => ": check the registry's credentials",
                _ => "",
            };
            return Err(self.error(format!(
                "GET {url} answered {status}{hint}: {}",
                text.trim()
            )));
        }
        serde_json::from_slice(&body)
            .map(Some)
            .map_err(|e| self.error(format!("GET {url}: not JSON: {e}")))
    }

    /// The schema `id` names, as [`Log::schema`] gives it: the schema's text, or, for another
    /// type than Avro or a schema with references, `{"schemaType", "schema", "references"}`.
    pub fn schema(&self, id: u32) -> Result<Option<String>> {
        let Some(v) = self.get(&format!("/schemas/ids/{id}"))? else {
            return Ok(None);
        };
        let text = v
            .get("schema")
            .and_then(Value::as_str)
            .ok_or_else(|| self.error(format!("schema id {id}: the answer has no `schema`")))?;
        let kind = v
            .get("schemaType")
            .and_then(Value::as_str)
            .unwrap_or("AVRO");
        let references = v
            .get("references")
            .filter(|r| r.as_array().is_some_and(|a| !a.is_empty()));
        if kind.eq_ignore_ascii_case("AVRO") && references.is_none() {
            return Ok(Some(text.to_string()));
        }
        Ok(Some(
            serde_json::json!({
                "schemaType": kind.to_ascii_uppercase(),
                "schema": text,
                "references": references.cloned().unwrap_or(Value::Array(Vec::new())),
            })
            .to_string(),
        ))
    }

    /// What the registry holds under `subject`.
    pub fn subject(&self, subject: &str) -> Result<Option<Subject>> {
        let path = format!("/subjects/{}/versions", encode(subject));
        let Some(v) = self.get(&path)? else {
            return Ok(None);
        };
        let not_versions =
            || self.error(format!("subject {subject}: {v} is not a list of versions"));
        let mut versions = v
            .as_array()
            .ok_or_else(not_versions)?
            .iter()
            .map(|n| n.as_u64().and_then(|n| u32::try_from(n).ok()))
            .collect::<Option<Vec<u32>>>()
            .ok_or_else(not_versions)?;
        // In whatever order a registry lists them.
        versions.sort_unstable();
        versions.dedup();
        // Deleted between the two reads: as if it were never there.
        let Some(latest) = self.get(&format!("{path}/latest"))? else {
            return Ok(None);
        };
        let latest_id = latest
            .get("id")
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok())
            .ok_or_else(|| self.error(format!("subject {subject}: its latest has no `id`")))?;
        Ok(Some(Subject {
            versions,
            latest_id,
        }))
    }
}

/// A subject as a path segment: anything but letters, digits and `-._~` percent-encoded (a
/// context's subject is `:.context:name`).
fn encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Whether the URL's host is this machine.
fn is_loopback(url: &str) -> bool {
    let rest = url.split_once("://").map_or(url, |(_, r)| r);
    let authority = rest.split('/').next().unwrap_or("");
    let host = match authority.strip_prefix('[') {
        Some(v6) => v6.split(']').next().unwrap_or(""),
        None => authority.rsplit_once(':').map_or(authority, |(h, _)| h),
    };
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// Whether two schemas, as [`Log::schema`] gives them, are the same: equal text, or equal
/// once read as JSON (an Avro or JSON schema, whatever its spacing or the order of its keys).
pub fn same_schema(a: &str, b: &str) -> bool {
    a == b || canonical(a) == canonical(b)
}

fn canonical(s: &str) -> Value {
    let Ok(mut v) = serde_json::from_str::<Value>(s) else {
        return Value::String(s.trim().to_string());
    };
    // The object form: its text read as JSON too, unless it is Protobuf's.
    let protobuf = v
        .get("schemaType")
        .and_then(Value::as_str)
        .is_some_and(|t| t.eq_ignore_ascii_case("PROTOBUF"));
    if let Some(Value::String(text)) = v.get("schema").filter(|_| v.get("schemaType").is_some()) {
        let inner = if protobuf {
            Value::String(text.trim().to_string())
        } else {
            serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.trim().to_string()))
        };
        v["schema"] = inner;
    }
    v
}

/// A side whose schemas come from a registry: everything else from the side itself.
pub struct Registered<'a> {
    inner: &'a dyn Log,
    registry: Registry,
}

impl<'a> Registered<'a> {
    pub fn new(inner: &'a dyn Log, registry: Registry) -> Self {
        Registered { inner, registry }
    }
}

impl Log for Registered<'_> {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn topics(&self) -> Result<Vec<String>> {
        self.inner.topics()
    }
    fn partitions(&self, topic: &str) -> Result<Vec<i32>> {
        self.inner.partitions(topic)
    }
    fn bounds(&self, tp: &TopicPartition) -> Result<Bounds> {
        self.inner.bounds(tp)
    }
    fn fetch(&self, tp: &TopicPartition, from: i64, max: usize) -> Result<Vec<Record>> {
        self.inner.fetch(tp, from, max)
    }
    fn offset_for_time(&self, tp: &TopicPartition, timestamp_ms: i64) -> Result<Option<i64>> {
        self.inner.offset_for_time(tp, timestamp_ms)
    }
    fn groups(&self) -> Result<Vec<String>> {
        self.inner.groups()
    }
    fn committed(&self, group: &str, tp: &TopicPartition) -> Result<Option<i64>> {
        self.inner.committed(group, tp)
    }
    fn settings(&self, topic: &str) -> Result<BTreeMap<String, String>> {
        self.inner.settings(topic)
    }
    fn schema(&self, id: u32) -> Result<Option<String>> {
        self.registry.schema(id)
    }
    fn subject(&self, subject: &str) -> Result<Option<Subject>> {
        self.registry.subject(subject)
    }
    fn resolves_schemas(&self) -> bool {
        true
    }
    fn lists_subjects(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_schema_is_the_same_whatever_its_spacing_or_key_order() {
        let a = r#"{"type":"record","name":"O","fields":[{"name":"id","type":"long"}]}"#;
        let b = r#"{ "name": "O", "type": "record",
                     "fields": [ { "type": "long", "name": "id" } ] }"#;
        assert!(same_schema(a, b));
        // The order of fields is the schema's.
        let c = r#"{"type":"record","name":"O","fields":[{"name":"id","type":"int"}]}"#;
        assert!(!same_schema(a, c));
        // The object form, its text read as JSON; Protobuf's text compared as it is.
        let wrapped = |t: &str, s: &str| {
            serde_json::json!({"schemaType": t, "schema": s, "references": []}).to_string()
        };
        assert!(same_schema(&wrapped("JSON", a), &wrapped("JSON", b)));
        assert!(!same_schema(&wrapped("JSON", a), &wrapped("AVRO", a)));
        let p = "syntax = \"proto3\";\nmessage O { int64 id = 1; }";
        assert!(same_schema(
            &wrapped("PROTOBUF", p),
            &wrapped("PROTOBUF", &format!("{p}\n"))
        ));
        assert!(!same_schema(
            &wrapped("PROTOBUF", p),
            &wrapped(
                "PROTOBUF",
                "syntax = \"proto3\";\nmessage O { int32 id = 1; }"
            )
        ));
    }

    #[test]
    fn a_subject_is_one_path_segment() {
        assert_eq!(encode("orders-value"), "orders-value");
        assert_eq!(encode(":.ctx:orders-value"), "%3A.ctx%3Aorders-value");
        assert_eq!(encode("a/b c"), "a%2Fb%20c");
    }

    #[test]
    fn only_this_machine_is_loopback() {
        for url in [
            "http://localhost:8081",
            "http://127.0.0.1:8081/x",
            "http://[::1]:8081",
            "https://LOCALHOST",
        ] {
            assert!(is_loopback(url), "{url}");
        }
        for url in [
            "https://registry.example.com",
            "http://10.0.0.1:8081",
            "http://[2001:db8::1]",
        ] {
            assert!(!is_loopback(url), "{url}");
        }
    }

    #[test]
    fn a_credential_does_not_cross_plain_http() {
        let spec = SideRegistry {
            url: "http://registry.example.com".into(),
            username: Some("u".into()),
            password_env: Some("SS_TEST_REGISTRY_PASSWORD_NEVER_SET".into()),
            ..SideRegistry::default()
        };
        let e = Registry::connect("old", &spec, Path::new("."), false).unwrap_err();
        assert!(e.to_string().contains("--insecure-source"), "{e}");
        // Allowed by the flag, it reads the variable, which is not set.
        let e = Registry::connect("old", &spec, Path::new("."), true).unwrap_err();
        assert!(e.to_string().contains("is not set"), "{e}");
    }
}
