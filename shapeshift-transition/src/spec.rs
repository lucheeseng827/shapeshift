//! What a check is told: the `transition:` block.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::record::{hex, sha256};
use crate::{Error, Result};

/// How the copy relates offsets on the two sides.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Offsets {
    /// The record at offset *o* on the old side is at offset *o* on the new side.
    #[default]
    Preserved,
    /// The same records in the same order, at other offsets.
    Translated,
}

/// How many records a run may compare: a number, `all`, or `none`. There is no cap: `all`
/// reads every record both sides hold, however many that is. `none` compares no record at
/// all, for a run whose records are checked elsewhere: it reads the ends, the fence, groups,
/// schemas and settings, and never says `proven`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Records {
    All,
    Count(u64),
    None,
}

impl Records {
    /// The budget as a number of records.
    pub fn budget(self) -> u64 {
        match self {
            Records::All => u64::MAX,
            Records::Count(n) => n,
            Records::None => 0,
        }
    }
}

impl Serialize for Records {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Records::All => s.serialize_str("all"),
            Records::Count(n) => s.serialize_u64(*n),
            Records::None => s.serialize_str("none"),
        }
    }
}

impl<'de> Deserialize<'de> for Records {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            Count(u64),
            Word(String),
        }
        match Raw::deserialize(d) {
            Ok(Raw::Count(n)) => Ok(Records::Count(n)),
            Ok(Raw::Word(w)) if w == "all" => Ok(Records::All),
            Ok(Raw::Word(w)) if w == "none" => Ok(Records::None),
            _ => Err(serde::de::Error::custom(
                "`sample.records` is a number of records, `all`, or `none`",
            )),
        }
    }
}

/// How much of the records one run reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Sample {
    /// The run's budget of records to compare: a number, or `all`.
    #[serde(default = "default_records")]
    pub records: Records,
    /// How many consecutive offsets one range covers.
    #[serde(default = "default_range")]
    pub range: u64,
    /// For a translated copy: how far past the time index's answer a record is looked for.
    #[serde(default = "default_window")]
    pub window: u64,
}

fn default_records() -> Records {
    Records::Count(300_000)
}
fn default_range() -> u64 {
    1_000
}
fn default_window() -> u64 {
    10_000
}
fn default_level_within() -> i64 {
    1_000
}
fn default_true() -> bool {
    true
}
fn default_max_findings() -> usize {
    100
}

impl Default for Sample {
    fn default() -> Self {
        Sample {
            records: default_records(),
            range: default_range(),
            window: default_window(),
        }
    }
}

/// Where one side is: a directory of topic dumps, or a Kafka-compatible cluster.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Side {
    /// A directory of topic dumps (see [`crate::filelog`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dir: Option<PathBuf>,
    /// A cluster's bootstrap brokers, `host:port`. Read in a build with the `kafka` feature.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub brokers: Vec<String>,
    /// This side names each topic with this prefix before it. A copy made by MirrorMaker 2's
    /// default policy names `orders` from a cluster it calls `old` as `old.orders`: its
    /// prefix is `old.`. The spec's `topics` are named without it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    /// A cluster's TLS: its certificate is checked against the bundled public roots, and the
    /// CA certificates in `ca_file` (a path from the spec's directory) when given.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<SideTls>,
    /// A cluster's SASL: the password read from the variable `password_env` names, the user
    /// named or read from `username_env`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sasl: Option<SideSasl>,
    /// The schema registry this side's records were written with, read over HTTP: the ids
    /// the records carry are looked up in it, and the subjects of the checked topics compared.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registry: Option<SideRegistry>,
}

/// A schema registry: the API Confluent's Schema Registry serves, and Karapace, Redpanda and
/// Apicurio's compatibility API with it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SideRegistry {
    /// `https://host[:port][/path]`; `http://` sends no credential unless `--insecure-source`.
    pub url: String,
    /// Basic auth (an API key and secret on a hosted registry): the user named or read from
    /// `username_env`, the password from `password_env`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username_env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password_env: Option<String>,
    /// A bearer token, from the variable this names.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bearer_env: Option<String>,
    /// The CA certificates (PEM) its certificate must chain to, instead of the bundled public
    /// roots: a path from the spec's directory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_file: Option<PathBuf>,
}

impl SideRegistry {
    fn validate(&self, which: &str) -> Result<()> {
        let at = format!("`{which}.registry`");
        let rest = match self.url.split_once("://") {
            Some((scheme, rest))
                if scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https") =>
            {
                rest
            }
            _ => {
                return Err(Error::Spec(format!(
                    "{at}.url is `{}`: an `https://` (or `http://`) URL",
                    self.url
                )))
            }
        };
        let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
        if authority.is_empty() {
            return Err(Error::Spec(format!("{at}.url names no host")));
        }
        if authority.contains('@') {
            return Err(Error::Spec(format!(
                "{at}.url carries a user: give it as `username` and `password_env`"
            )));
        }
        if rest.contains(['?', '#']) {
            return Err(Error::Spec(format!(
                "{at}.url has a query or a fragment: the registry's base URL has neither"
            )));
        }
        let basic = self.username.is_some() || self.username_env.is_some();
        if self.username.is_some() && self.username_env.is_some() {
            return Err(Error::Spec(format!(
                "{at} names a `username` and a `username_env`: one of the two"
            )));
        }
        if basic != self.password_env.is_some() {
            return Err(Error::Spec(format!(
                "{at}: basic auth needs a `username` (or `username_env`) and a `password_env`"
            )));
        }
        if basic && self.bearer_env.is_some() {
            return Err(Error::Spec(format!(
                "{at} names basic auth and a `bearer_env`: one of the two"
            )));
        }
        for (field, v) in [
            ("username_env", &self.username_env),
            ("password_env", &self.password_env),
            ("bearer_env", &self.bearer_env),
        ] {
            if v.as_deref() == Some("") {
                return Err(Error::Spec(format!("{at}.{field} names no variable")));
            }
        }
        Ok(())
    }

    /// Whether it sends a credential.
    pub fn authenticates(&self) -> bool {
        self.password_env.is_some() || self.bearer_env.is_some()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SideTls {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_file: Option<PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SideSasl {
    /// `plain`, `scram-sha-256` or `scram-sha-512`.
    pub mechanism: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username_env: Option<String>,
    pub password_env: String,
}

impl Side {
    fn validate(&self, which: &str) -> Result<()> {
        if let Some(r) = &self.registry {
            r.validate(which)?;
        }
        if self.dir.is_some() && (self.tls.is_some() || self.sasl.is_some()) {
            return Err(Error::Spec(format!(
                "`{which}` is a `dir` of dumps: `tls` and `sasl` are a cluster's"
            )));
        }
        if let Some(sasl) = &self.sasl {
            let known = ["plain", "scram-sha-256", "scram-sha-512"];
            if !known.contains(&sasl.mechanism.to_ascii_lowercase().as_str()) {
                return Err(Error::Spec(format!(
                    "`{which}.sasl.mechanism` is `{}`: {}",
                    sasl.mechanism,
                    known.join(", ")
                )));
            }
            if sasl.username.is_some() == sasl.username_env.is_some() {
                return Err(Error::Spec(format!(
                    "`{which}.sasl` needs a `username` or a `username_env`: one of the two"
                )));
            }
            if sasl.password_env.is_empty() {
                return Err(Error::Spec(format!(
                    "`{which}.sasl.password_env` names no variable"
                )));
            }
        }
        match (&self.dir, self.brokers.is_empty()) {
            (Some(_), false) => Err(Error::Spec(format!(
                "`{which}` names a `dir` and `brokers`: a side is one or the other"
            ))),
            (None, true) => Err(Error::Spec(format!(
                "`{which}` names neither a `dir` of dumps nor the `brokers` of a cluster"
            ))),
            _ if self.prefix.as_deref() == Some("") => Err(Error::Spec(format!(
                "`{which}.prefix` is empty: leave it out"
            ))),
            _ => {
                for b in &self.brokers {
                    let port = b
                        .rsplit_once(':')
                        .and_then(|(h, p)| (!h.is_empty()).then_some(p));
                    if port.and_then(|p| p.parse::<u16>().ok()).is_none() {
                        return Err(Error::Spec(format!(
                            "`{which}.brokers`: `{b}` is not `host:port`"
                        )));
                    }
                }
                Ok(())
            }
        }
    }
}

/// The `transition:` block.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TransitionSpec {
    /// The side being left.
    pub old: Side,
    /// The side being moved to.
    pub new: Side,
    /// Topic names. A trailing `*` matches a prefix, and `*` alone is every topic.
    pub topics: Vec<String>,
    #[serde(default)]
    pub offsets: Offsets,
    /// Consumer groups to check: names, or prefixes with a trailing `*`. Absent: every group.
    #[serde(default)]
    pub groups: Option<Vec<String>>,
    #[serde(default)]
    pub sample: Sample,
    /// How many records the new side may be behind and still be level.
    #[serde(default = "default_level_within")]
    pub level_within: i64,
    /// How long the old side's ends must hold still to count as fenced (`30s`, `500ms`, `2m`).
    #[serde(default)]
    pub fence_wait: Option<String>,
    /// Whether a record's timestamp must be equal. Turn it off for a topic the broker stamps
    /// (`LogAppendTime`) when the copy produces again.
    #[serde(default = "default_true")]
    pub timestamps: bool,
    /// How many findings are kept in full. Every finding is counted.
    #[serde(default = "default_max_findings")]
    pub max_findings: usize,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    transition: TransitionSpec,
}

/// Whether `name` is matched by `patterns` (names, `prefix*`, or `*`).
pub fn matches(patterns: &[String], name: &str) -> bool {
    patterns.iter().any(|p| match p.strip_suffix('*') {
        Some(prefix) => name.starts_with(prefix),
        None => p == name,
    })
}

/// A duration: `500ms`, `30s`, `2m`.
pub fn duration_ms(s: &str) -> Result<u64> {
    let s = s.trim();
    let (digits, unit): (String, String) = s.chars().partition(|c| c.is_ascii_digit());
    let n: u64 = digits.parse().map_err(|_| {
        Error::Spec(format!(
            "`{s}` is not a duration: write `30s`, `500ms` or `2m`"
        ))
    })?;
    let ms = match unit.as_str() {
        "ms" => Some(n),
        "s" => n.checked_mul(1_000),
        "m" => n.checked_mul(60_000),
        _ => None,
    };
    ms.ok_or_else(|| {
        Error::Spec(format!(
            "`{s}` is not a duration: write `30s`, `500ms` or `2m`"
        ))
    })
}

impl TransitionSpec {
    /// Read a spec file: YAML or JSON, with a top-level `transition:`.
    pub fn from_yaml(text: &str) -> Result<TransitionSpec> {
        let file: File =
            serde_yaml::from_str(text).map_err(|e| Error::Spec(format!("the spec: {e}")))?;
        file.transition.validate()?;
        Ok(file.transition)
    }

    pub fn validate(&self) -> Result<()> {
        self.old.validate("old")?;
        self.new.validate("new")?;
        if self.topics.is_empty() {
            return Err(Error::Spec("`topics` names no topic".into()));
        }
        if self.sample.range == 0 {
            return Err(Error::Spec("`sample.range` must be at least 1".into()));
        }
        if self.level_within < 0 {
            return Err(Error::Spec("`level_within` cannot be negative".into()));
        }
        self.fence_wait_ms().map(|_| ())
    }

    pub fn fence_wait_ms(&self) -> Result<u64> {
        self.fence_wait.as_deref().map_or(Ok(0), duration_ms)
    }

    /// A digest of everything in the spec, by which a journal knows the run it belongs to.
    pub fn digest(&self) -> String {
        hex(&sha256(
            &serde_json::to_vec(self).expect("a spec serializes"),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SPEC: &str = "
transition:
  old: { dir: /dumps/old }
  new: { dir: /dumps/new }
  topics: [orders, 'payments.*']
  offsets: translated
  sample: { records: 5000, range: 100 }
  fence_wait: 30s
";

    #[test]
    fn a_spec_is_read_with_its_defaults() {
        let s = TransitionSpec::from_yaml(SPEC).unwrap();
        assert_eq!(s.offsets, Offsets::Translated);
        assert_eq!(s.sample.records, Records::Count(5000));
        assert_eq!((s.sample.range, s.sample.window), (100, 10_000));
        assert_eq!(s.level_within, 1_000);
        assert_eq!(s.fence_wait_ms().unwrap(), 30_000);
        assert!(s.timestamps);
        assert_eq!(s.groups, None);
    }

    #[test]
    fn a_wrong_spec_is_refused_with_the_reason() {
        let unknown = SPEC.replace("offsets: translated", "offsets: translated\n  speed: fast");
        assert!(TransitionSpec::from_yaml(&unknown)
            .unwrap_err()
            .to_string()
            .contains("speed"));
        let no_topics = SPEC.replace("[orders, 'payments.*']", "[]");
        assert!(TransitionSpec::from_yaml(&no_topics)
            .unwrap_err()
            .to_string()
            .contains("topics"));
        let wait = SPEC.replace("30s", "soon");
        assert!(TransitionSpec::from_yaml(&wait)
            .unwrap_err()
            .to_string()
            .contains("duration"));
    }

    #[test]
    fn a_run_may_read_a_number_of_records_or_all_of_them() {
        let all =
            TransitionSpec::from_yaml(&SPEC.replace("records: 5000", "records: all")).unwrap();
        assert_eq!(all.sample.records, Records::All);
        assert_eq!(all.sample.records.budget(), u64::MAX);
        assert_eq!(Records::Count(7).budget(), 7);
        // With no `sample` at all, a run reads a sample.
        let no_sample = SPEC.replace("  sample: { records: 5000, range: 100 }\n", "");
        let plain = TransitionSpec::from_yaml(&no_sample).unwrap();
        assert_eq!(plain.sample.records, Records::Count(300_000));
        // The word is kept as written, so a journal tells a run that read everything from
        // one that did not.
        assert!(serde_json::to_string(&all)
            .unwrap()
            .contains(r#""records":"all""#));
        assert_ne!(
            all.digest(),
            TransitionSpec::from_yaml(SPEC).unwrap().digest()
        );
        let most = SPEC.replace("records: 5000", "records: most");
        let err = TransitionSpec::from_yaml(&most).unwrap_err().to_string();
        assert!(
            err.contains("a number of records, `all`, or `none`"),
            "{err}"
        );
        // `none` compares no record, and is kept as written: a run that read none is told
        // apart from one that read `0` (each partition's first and last range).
        let none =
            TransitionSpec::from_yaml(&SPEC.replace("records: 5000", "records: none")).unwrap();
        assert_eq!(
            (none.sample.records, none.sample.records.budget()),
            (Records::None, 0)
        );
        assert!(serde_json::to_string(&none)
            .unwrap()
            .contains(r#""records":"none""#));
        let zero = TransitionSpec::from_yaml(&SPEC.replace("records: 5000", "records: 0")).unwrap();
        assert_ne!(none.digest(), zero.digest());
    }

    #[test]
    fn patterns_match_names_and_prefixes() {
        let p = vec!["orders".to_string(), "payments.*".to_string()];
        assert!(matches(&p, "orders"));
        assert!(!matches(&p, "orders2"));
        assert!(matches(&p, "payments.eu"));
        assert!(!matches(&p, "refunds"));
        assert!(matches(&["*".to_string()], "anything"));
    }

    #[test]
    fn the_digest_follows_the_spec() {
        let a = TransitionSpec::from_yaml(SPEC).unwrap();
        let b = TransitionSpec::from_yaml(&SPEC.replace("5000", "5001")).unwrap();
        assert_eq!(
            a.digest(),
            TransitionSpec::from_yaml(SPEC).unwrap().digest()
        );
        assert_ne!(a.digest(), b.digest());
    }
}

#[cfg(test)]
mod side_tests {
    use super::*;

    const BASE: &str = "transition:\n  topics: [orders]\n";

    fn read(sides: &str) -> Result<TransitionSpec> {
        TransitionSpec::from_yaml(&format!("{BASE}{sides}"))
    }

    #[test]
    fn a_side_is_a_dir_or_brokers_with_a_prefix_if_it_names_topics_so() {
        let s = read("  old: { dir: d }\n  new: { brokers: [a:9092, b:9092], prefix: old. }\n")
            .unwrap();
        assert_eq!(s.old.dir.as_deref(), Some(std::path::Path::new("d")));
        assert_eq!(s.new.brokers, vec!["a:9092", "b:9092"]);
        assert_eq!(s.new.prefix.as_deref(), Some("old."));

        for (sides, says) in [
            (
                "  old: { dir: d, brokers: [a:1] }\n  new: { dir: e }\n",
                "one or the other",
            ),
            ("  old: {}\n  new: { dir: e }\n", "neither"),
            (
                "  old: { dir: d }\n  new: { dir: e, prefix: '' }\n",
                "empty",
            ),
            (
                "  old: { brokers: [kafka-0] }\n  new: { dir: e }\n",
                "not `host:port`",
            ),
        ] {
            let err = read(sides).unwrap_err().to_string();
            assert!(err.contains(says), "{sides}: {err}");
        }
    }

    #[test]
    fn a_registry_is_a_url_with_basic_auth_or_a_token() {
        let s = read(
            "  old: { dir: d, registry: { url: 'https://r.example.com/api', username: u, \
             password_env: P } }\n  new: { dir: e, registry: { url: 'http://localhost:8081', \
             bearer_env: T } }\n",
        )
        .unwrap();
        let (old, new) = (s.old.registry.unwrap(), s.new.registry.unwrap());
        assert_eq!(old.url, "https://r.example.com/api");
        assert!(old.authenticates() && new.authenticates());

        for (registry, says) in [
            ("{ url: 'ftp://r' }", "an `https://`"),
            ("{ url: 'https://' }", "names no host"),
            ("{ url: 'https://u:p@r' }", "carries a user"),
            ("{ url: 'https://r?x=1' }", "a query"),
            ("{ url: 'https://r', username: u }", "basic auth needs"),
            ("{ url: 'https://r', password_env: P }", "basic auth needs"),
            (
                "{ url: 'https://r', username: u, username_env: U, password_env: P }",
                "one of the two",
            ),
            (
                "{ url: 'https://r', username: u, password_env: P, bearer_env: T }",
                "one of the two",
            ),
            ("{ url: 'https://r', bearer_env: '' }", "names no variable"),
            ("{ url: 'https://r', token: x }", "unknown field"),
        ] {
            let sides = format!("  old: {{ dir: d, registry: {registry} }}\n  new: {{ dir: e }}\n");
            let err = read(&sides).unwrap_err().to_string();
            assert!(err.contains(says), "{registry}: {err}");
        }
    }

    #[test]
    fn a_spec_of_dumps_has_the_digest_it_had_before_sides_could_be_clusters() {
        // A journal binds its spec by this digest: a spec written before `brokers` existed
        // must still open its journal.
        let s = read("  old: { dir: /dumps/old }\n  new: { dir: /dumps/new }\n").unwrap();
        let json = serde_json::to_string(&s.old).unwrap();
        assert_eq!(json, r#"{"dir":"/dumps/old"}"#);
    }
}
