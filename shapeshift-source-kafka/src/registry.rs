//! The schema registry a framed record's id is looked up in (`source.kafka.registry`), for
//! `format: avro`, `json-schema` and `protobuf`.
//!
//! A registry-aware serializer (Confluent's, and every one that writes its wire format) frames a
//! value as a zero byte, the id of the schema it was written with in four bytes, big-endian, and
//! the payload: an Avro datum, a JSON document's UTF-8, or a Protobuf message after the message
//! indexes that say which message of the schema's file it is. The id is looked up once a run
//! (`GET /schemas/ids/<id>`), with the schemas its `references` name
//! (`GET /subjects/<subject>/versions/<version>`, each once a run too): the files a Protobuf
//! file imports, the schemas defining the types an Avro schema names, the documents a JSON
//! Schema's `$ref`s name. The schema reads every record framed with it. Nothing is registered,
//! changed or deleted: a registry is only read.
//!
//! The schemas a run reads values with give the columns' types ([`Registry::declared`]): each
//! version a topic's records were written with (and, for Protobuf, each message of it) adds
//! the fields it has.

use std::collections::{HashMap, HashSet};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::Value;
use shapeshift_core::{
    ColumnType, Declared, KafkaFormat, KafkaRegistry, ShapeError, MOST_DECLARED,
    MOST_DECLARED_DEPTH,
};
use shapeshift_json::{AvroDatum, ProtoSchema, MOST_PROTO_FILES};

/// An answer larger than this is refused: a schema is kilobytes.
const MAX_ANSWER: u64 = 8 << 20;

/// How long one read may take.
const TIMEOUT: Duration = Duration::from_secs(30);

/// How long to wait before asking again, after a read the registry may answer on another try:
/// one it never answered (looking its name up or connecting failed, or the connection broke
/// off), or a 429, 500, 502, 503 or 504. Two more tries, then the run fails with the last
/// answer. A `Retry-After` is not read: these waits are short, and a registry that asks for
/// longer is down for longer than a run waits. A read that timed out ([`TIMEOUT`]) is not asked
/// again, nor is a name that has no address.
const BACKOFF: [Duration; 2] = [Duration::from_millis(500), Duration::from_millis(1500)];

/// The most times one schema's reads, with the files it imports, are asked again in all: a
/// registry failing them one after another fails the run, rather than stall it a file at a time.
const MOST_ASKED_AGAIN: u32 = 4;

/// The longest one schema's reads may take, with the files it imports and the waits to ask
/// again, before the run fails: each read is cut short at what is left of it. Without it, a
/// registry answering each of a schema's 256 files just inside [`TIMEOUT`] would hold the
/// registry's lock, and the run, for hours.
const MOST_SCHEMA_TIME: Duration = Duration::from_secs(120);

/// The most text one schema's references may bring, every schema counted.
const MOST_REFERENCED: usize = 16 << 20;

/// The most schemas one schema's references may bring: a Protobuf file's imports (bounded too,
/// with the files the parser knows, by [`MOST_PROTO_FILES`], the same number), the schemas
/// defining an Avro schema's types, a JSON Schema's documents.
const MOST_REFERENCES: usize = MOST_PROTO_FILES;

/// The most text the referenced schemas a run keeps may come to before it reads its next
/// schema: past it they are dropped, and each is read again as a schema refers to it.
const MOST_CACHED_REFERENCES: usize = 64 << 20;

/// The most schema text a run's schemas may come to: each schema's own, and what its parse
/// keeps of what it refers to ([`Registry::fetch`]). They are kept for the run, since they say
/// the columns' types, so past it the run fails. It bounds the text read, as a measure of what
/// is kept, not the heap: a parse can take a few times its text.
const MOST_SCHEMA_TEXT: usize = 256 << 20;

/// The referenced schemas a run keeps, for the next schema that refers to them, with the text
/// they hold: the two change together, so what is counted is what is kept.
#[derive(Default)]
struct RefCache {
    kept: HashMap<(String, u64), Arc<Imported>>,
    text: usize,
}

impl RefCache {
    fn get(&self, key: &(String, u64)) -> Option<&Arc<Imported>> {
        self.kept.get(key)
    }

    fn insert(&mut self, key: (String, u64), imported: Arc<Imported>) {
        self.text += imported.file.len();
        if let Some(old) = self.kept.insert(key, imported) {
            self.text -= old.file.len();
        }
    }

    fn clear(&mut self) {
        self.kept.clear();
        self.text = 0;
    }
}

/// A schema's type, as a registry's `schemaType` names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SchemaKind {
    Avro,
    Json,
    Protobuf,
}

impl SchemaKind {
    /// The type `schema_type` names, in any case: Avro where it names none, as a registry
    /// says nothing of Avro's. None for a type this reader does not decode.
    fn of(schema_type: Option<&str>) -> Option<SchemaKind> {
        let named = schema_type.unwrap_or("AVRO");
        [SchemaKind::Avro, SchemaKind::Json, SchemaKind::Protobuf]
            .into_iter()
            .find(|k| named.eq_ignore_ascii_case(k.as_str()))
    }

    /// The registry's name for it.
    fn as_str(self) -> &'static str {
        match self {
            SchemaKind::Avro => "AVRO",
            SchemaKind::Json => "JSON",
            SchemaKind::Protobuf => "PROTOBUF",
        }
    }
}

/// A framed value's or key's schema.
enum Schema {
    Avro(AvroDatum),
    /// A JSON Schema: the payload is the JSON itself, and the schema says its types.
    Json(Declared),
    /// A `.proto` file, with the files it imports: a record is any of its messages.
    Protobuf(ProtoSchema),
}

impl Schema {
    /// Its type (`schemaType`).
    fn kind(&self) -> SchemaKind {
        match self {
            Schema::Avro(_) => SchemaKind::Avro,
            Schema::Json(_) => SchemaKind::Json,
            Schema::Protobuf(_) => SchemaKind::Protobuf,
        }
    }
}

/// A schema's reference: the name it is known by (a Protobuf file's `import`, an Avro type's
/// full name, a JSON Schema `$ref`'s document), and the subject and version it is registered as.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Reference {
    name: String,
    subject: String,
    version: u64,
}

/// A schema another refers to (a file a Protobuf schema imports), as the registry has it: its
/// text, and its own references.
#[derive(Debug)]
struct Imported {
    /// Its type (`schemaType`), as the registry gives it: the same subject's version may be
    /// referred to by schemas of several types, and only one of its own type may read it.
    kind: SchemaKind,
    file: String,
    references: Vec<Reference>,
}

/// The references a schema (or one it refers to) lists, at most [`MOST_REFERENCES`]: `whose`,
/// its errors say (`schema id 7`, or the subject and version of the schema it refers to).
fn references(whose: &str, refs: &[Value]) -> Result<Vec<Reference>, String> {
    if refs.len() > MOST_REFERENCES {
        return Err(format!(
            "{whose}: its references bring more than {MOST_REFERENCES} schemas"
        ));
    }
    refs.iter()
        .map(|r| {
            let field = |name: &str| r.get(name).filter(|v| !v.is_null());
            match (
                field("name").and_then(Value::as_str),
                field("subject").and_then(Value::as_str),
                field("version").and_then(Value::as_u64).filter(|v| *v >= 1),
            ) {
                (Some(name), Some(subject), Some(version)) => Ok(Reference {
                    name: name.to_string(),
                    subject: subject.to_string(),
                    version,
                }),
                _ => Err(format!(
                    "{whose}: a reference that is not a name, a subject and a version number: {}",
                    one_line(&r.to_string())
                )),
            }
        })
        .collect()
}

/// Which part of a record a framed payload is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Part {
    Key,
    Value,
}

impl Part {
    fn name(self) -> &'static str {
        match self {
            Part::Key => "key",
            Part::Value => "value",
        }
    }
}

/// Where the schemas are read from: the registry itself, or, in a test, its answers by path.
enum Reach {
    Http {
        agent: ureq::Agent,
        /// The URL the paths go under, without a trailing `/`.
        base: String,
        authorization: Option<String>,
    },
    #[cfg(test)]
    Fixed(HashMap<String, Value>),
}

/// A registry, as a run reads it: each schema once, by its id, and each file a Protobuf schema
/// imports once, by its subject and version.
pub struct Registry {
    reach: Reach,
    format: KafkaFormat,
    schemas: HashMap<u32, Schema>,
    /// Each subject's version a schema referred to, for the next schema that refers to it,
    /// and the text they hold: dropped before a schema is read once that is past
    /// `most_cached` ([`MOST_CACHED_REFERENCES`]), each schema's own being bounded
    /// ([`MOST_REFERENCES`], [`MOST_REFERENCED`]).
    referenced: RefCache,
    most_cached: usize,
    /// The text the run's schemas came to, each one's own and what it referred to, and the
    /// most it may ([`MOST_SCHEMA_TEXT`]).
    schema_text: usize,
    most_schema_text: usize,
    /// What each value or key was read with, numbered as first read: a schema's id, and the
    /// message indexes of a Protobuf record (none for the other formats). The number is what
    /// [`Registry::decode`] gives and [`Registry::declared_by`] takes.
    versions: Vec<(u32, Vec<usize>)>,
    /// Each schema id's message indexes, to their number.
    numbered: HashMap<u32, HashMap<Vec<usize>, u32>>,
    /// The versions values were read with, each once, in the order first read.
    value_versions: Vec<u32>,
    value_seen: HashSet<u32>,
    /// The waits before asking again ([`BACKOFF`]).
    backoff: [Duration; 2],
    /// The longest answer read ([`MAX_ANSWER`]).
    max_answer: u64,
    /// How many more times the schema being read may be asked again ([`MOST_ASKED_AGAIN`]).
    /// [`Registry::fetch`] sets it: every read goes through `fetch`, which calls `get` for the
    /// schema and for the files it imports.
    again_left: u32,
    /// The longest one schema's reads may take ([`MOST_SCHEMA_TIME`]).
    schema_time: Duration,
    /// When the schema being read has had its time: [`Registry::fetch`] sets it, as it does
    /// `again_left`.
    until: Instant,
    /// The topic's keys are framed too ([`KafkaRegistry::keys`]).
    pub(crate) keys: bool,
    /// The values an Avro or Protobuf record may decode to for each byte of it
    /// ([`KafkaRegistry::values_per_byte`]).
    pub(crate) values_per_byte: u32,
}

impl std::fmt::Debug for Registry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let base = match &self.reach {
            Reach::Http { base, .. } => base.as_str(),
            #[cfg(test)]
            Reach::Fixed(_) => "(fixed)",
        };
        f.debug_struct("Registry")
            .field("base", &base)
            .field("format", &self.format)
            .field("schemas", &self.schemas.len())
            .finish()
    }
}

/// A framed payload's schema id and what follows it. `None`: it is not framed.
pub(crate) fn frame(bytes: &[u8]) -> Option<(u32, &[u8])> {
    match bytes {
        [0, a, b, c, d, rest @ ..] => Some((u32::from_be_bytes([*a, *b, *c, *d]), rest)),
        _ => None,
    }
}

impl Registry {
    /// The registry `spec` names, for records of `format`. A credential is read from the
    /// variable the spec names now, and sent only over HTTPS unless `insecure`; the registry's
    /// host must be one `hosts` allows (`--source-hosts`; empty: any).
    pub fn connect(
        spec: &KafkaRegistry,
        format: KafkaFormat,
        hosts: &[String],
        insecure: bool,
    ) -> shapeshift_core::Result<Registry> {
        // A value that is not Unicode is read as far as it is, and so is no URL. A URL with no
        // host is refused by `connect_with`, proxy or none.
        if let Some((host, _)) = spec.host_port() {
            check_proxy_vars(&host, &|n| {
                std::env::var_os(n).map(|v| v.to_string_lossy().into_owned())
            })
            .map_err(|m| ShapeError::Spec(format!("`source.kafka.registry`: {m}")))?;
        }
        Self::connect_with(
            spec,
            format,
            hosts,
            insecure,
            &|n| std::env::var(n).ok(),
            ureq::Proxy::try_from_env(),
        )
    }

    /// [`Registry::connect`], reading the credential's variables with `var`, `proxy` being the
    /// proxy the environment names.
    fn connect_with(
        spec: &KafkaRegistry,
        format: KafkaFormat,
        hosts: &[String],
        insecure: bool,
        var: &dyn Fn(&str) -> Option<String>,
        proxy: Option<ureq::Proxy>,
    ) -> shapeshift_core::Result<Registry> {
        let spec_err = |m: String| ShapeError::Spec(format!("`source.kafka.registry`: {m}"));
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
        let (host, port) = spec
            .host_port()
            .ok_or_else(|| spec_err(format!("{url} names no host and port")))?;
        shapeshift_core::check_source_host(hosts, &host, port)?;
        let env = |name: &str| -> shapeshift_core::Result<String> {
            match var(name) {
                Some(v) if !v.is_empty() => Ok(v),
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
            // A redirect could carry the credential, or the read, to a host `hosts` does not
            // allow: a registry's API has none.
            .max_redirects(0)
            .user_agent(concat!("shapeshift/", env!("CARGO_PKG_VERSION")));
        config = config.proxy(proxy_for(&host, proxy));
        if let Some(file) = &spec.ca_file {
            let pem = std::fs::read(file).map_err(|e| spec_err(format!("reading {file}: {e}")))?;
            let mut certs = Vec::new();
            for item in ureq::tls::parse_pem(&pem) {
                match item {
                    Ok(ureq::tls::PemItem::Certificate(c)) => certs.push(c),
                    Ok(_) => {}
                    // Not the parser's words, which can quote a line of the file.
                    Err(_) => {
                        return Err(spec_err(format!(
                            "{file} is not PEM: a section's BEGIN or END line, or its base64, \
                             is malformed"
                        )))
                    }
                }
            }
            if certs.is_empty() {
                return Err(spec_err(format!("{file} holds no certificate")));
            }
            config = config.tls_config(
                ureq::tls::TlsConfig::builder()
                    .root_certs(ureq::tls::RootCerts::new_with_certs(&certs))
                    .build(),
            );
        }
        let mut registry = Registry::reached(
            Reach::Http {
                agent: config.build().into(),
                base: url,
                authorization,
            },
            format,
            spec.keys,
        );
        registry.values_per_byte = spec.values_per_byte();
        Ok(registry)
    }

    fn reached(reach: Reach, format: KafkaFormat, keys: bool) -> Registry {
        Registry {
            reach,
            format,
            schemas: HashMap::new(),
            referenced: RefCache::default(),
            most_cached: MOST_CACHED_REFERENCES,
            schema_text: 0,
            most_schema_text: MOST_SCHEMA_TEXT,
            versions: Vec::new(),
            numbered: HashMap::new(),
            value_versions: Vec::new(),
            value_seen: HashSet::new(),
            backoff: BACKOFF,
            max_answer: MAX_ANSWER,
            again_left: MOST_ASKED_AGAIN,
            schema_time: MOST_SCHEMA_TIME,
            until: Instant::now(),
            keys,
            values_per_byte: KafkaRegistry::VALUES_PER_BYTE,
        }
    }

    /// A registry that holds `schemas` (each as `GET /schemas/ids/<id>` answers), for a test.
    #[cfg(test)]
    pub(crate) fn fixed(format: KafkaFormat, schemas: HashMap<u32, Value>) -> Registry {
        let answers = schemas
            .into_iter()
            .map(|(id, v)| (format!("/schemas/ids/{id}"), v))
            .collect();
        Registry::reached(Reach::Fixed(answers), format, false)
    }

    /// Another answer for a test's registry: what `GET <path>` gives.
    #[cfg(test)]
    pub(crate) fn answer_with(&mut self, path: &str, answer: Value) {
        let Reach::Fixed(answers) = &mut self.reach else {
            unreachable!("a test's registry")
        };
        answers.insert(path.to_string(), answer);
    }

    /// Whether decoding `r` would ask the registry for a schema it has not read: its value's,
    /// or its key's where the keys are framed.
    pub(crate) fn would_ask(&self, r: &shapeshift_kafka::Record) -> bool {
        let unread = |b: &Option<Vec<u8>>| {
            b.as_deref()
                .and_then(frame)
                .is_some_and(|(id, _)| !self.schemas.contains_key(&id))
        };
        unread(&r.value) || (self.keys && unread(&r.key))
    }

    /// What every value read so far was read with declares, each once, in the order first read.
    pub fn declared(&self) -> Vec<Declared> {
        self.declared_by(&self.value_versions)
    }

    /// What the versions `read` ([`Registry::decode`]'s numbers) declare, in their order: a
    /// schema, or the message of a Protobuf schema a record was.
    pub fn declared_by(&self, read: &[u32]) -> Vec<Declared> {
        read.iter()
            .filter_map(|&n| self.versions.get(n as usize))
            .filter_map(|(id, path)| Some((self.schemas.get(id)?, path)))
            .map(|(s, path)| match s {
                Schema::Avro(d) => d.declared(),
                Schema::Json(d) => d.clone(),
                Schema::Protobuf(p) => p.declared(path),
            })
            .collect()
    }

    /// The number of what a record was read with: its schema's id, and its message indexes.
    fn number(&mut self, id: u32, path: Vec<usize>) -> u32 {
        if let Some(&n) = self.numbered.get(&id).and_then(|m| m.get(path.as_slice())) {
            return n;
        }
        let n = self.versions.len() as u32;
        self.versions.push((id, path.clone()));
        self.numbered.entry(id).or_default().insert(path, n);
        n
    }

    /// A framed payload, decoded with the schema its id names: an Avro datum to the value
    /// [`shapeshift_json::AvroReader`] reads one to, a JSON document to itself, a Protobuf
    /// message to an object of its fields. With the number of what it was read with (its
    /// schema, and a Protobuf record's message), for [`Registry::declared_by`]. A value's schema
    /// must be of the spec's format; a key's may be any, as a topic's key and value serializers
    /// are each their own. The error says what is wrong with it; the caller says where it is.
    pub(crate) fn decode(&mut self, part: Part, bytes: &[u8]) -> Result<(u32, Value), String> {
        let Some((id, payload)) = frame(bytes) else {
            let says = match part {
                Part::Value => format!("`format: {}`", self.format.as_str()),
                Part::Key => "`registry.keys`".to_string(),
            };
            return Err(format!(
                "the {} is not framed with a schema id (a zero byte, then the id in four bytes): \
                 {says} reads what a registry-aware serializer writes",
                part.name(),
            ));
        };
        if !self.schemas.contains_key(&id) {
            let schema = self.fetch(id, part)?;
            self.schemas.insert(id, schema);
        }
        let schema = &self.schemas[&id];
        if part == Part::Value {
            self.check_format(id, schema.kind())?;
        }
        let (path, value) = match schema {
            Schema::Avro(d) => d
                .decode_registered(payload)
                .map(|v| (Vec::new(), v))
                .map_err(|e| format!("the {} (schema id {id}): {e}", part.name()))?,
            Schema::Json(_) => serde_json::from_slice(payload)
                .map(|v| (Vec::new(), v))
                .map_err(|e| {
                    format!(
                        "the {} (schema id {id}) is not the JSON its schema frames: {e}",
                        part.name()
                    )
                })?,
            Schema::Protobuf(p) => p
                .decode_registered(payload)
                .map_err(|e| format!("the {} (schema id {id}): {e}", part.name()))?,
        };
        let n = self.number(id, path);
        if part == Part::Value && self.value_seen.insert(n) {
            self.value_versions.push(n);
        }
        Ok((n, value))
    }

    /// A value's schema is of the format the spec reads.
    fn check_format(&self, id: u32, kind: SchemaKind) -> Result<(), String> {
        let wanted = match self.format {
            KafkaFormat::Avro => SchemaKind::Avro,
            KafkaFormat::JsonSchema => SchemaKind::Json,
            KafkaFormat::Protobuf => SchemaKind::Protobuf,
            // A registry reads values only for the formats above (`is_registered`).
            KafkaFormat::Json | KafkaFormat::Raw => {
                return Err(format!(
                    "schema id {id}: `format: {}` reads no value with a schema",
                    self.format.as_str()
                ))
            }
        };
        if kind == wanted {
            return Ok(());
        }
        Err(format!(
            "schema id {id} has the schema type `{}`, and the spec reads `format: {}` \
             ({}): set the format the topic's serializer writes",
            kind.as_str(),
            self.format.as_str(),
            wanted.as_str()
        ))
    }

    /// The schema `id` names, read as its type (`schemaType`) says.
    fn fetch(&mut self, id: u32, part: Part) -> Result<Schema, String> {
        self.again_left = MOST_ASKED_AGAIN;
        self.until = Instant::now() + self.schema_time;
        // The schemas earlier ones referred to are kept for the next, up to a point: past it
        // they are dropped (never while a schema is being read), to be read again if referred
        // to.
        if self.referenced.text > self.most_cached {
            self.referenced.clear();
        }
        let answer = self.get(&format!("/schemas/ids/{id}"), &|| {
            format!("the registry has no schema id {id}: was the topic written against another registry?")
        })?;
        let text = answer
            .get("schema")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("schema id {id}: the registry's answer has no `schema`"))?;
        let Some(kind) = SchemaKind::of(answer.get("schemaType").and_then(Value::as_str)) else {
            // The registry wrote it: one line, bounded, as a refusal's text is.
            let kind = one_line(answer["schemaType"].as_str().unwrap_or_default());
            let not_yet = format!(
                "schema id {id} has the schema type `{kind}`, which this reader does not decode"
            );
            return Err(match part {
                Part::Value => not_yet,
                Part::Key => format!("the key's {not_yet}"),
            });
        };
        // A value's schema of another format is refused before anything it refers to is read.
        if part == Part::Value {
            self.check_format(id, kind)?;
        }
        // What it refers to in other schemas (`references`), each of its own type: a Protobuf
        // file's imports, the Avro schemas defining the types it names, the JSON Schemas its
        // `$ref`s name.
        let refs = match answer.get("references").and_then(Value::as_array) {
            Some(refs) => references(&format!("schema id {id}"), refs)?,
            None => Vec::new(),
        };
        // What the run keeps of its schemas is bounded, and past it the run fails: checked on
        // the schema's own text before what it refers to is read, and charged once it parses.
        let too_much = |most: usize, what: &str| {
            format!(
                "schema id {id}: the schemas this run read come to more than {most} bytes of \
                 text, {what}: a run reads at most that"
            )
        };
        if self.schema_text + text.len() > self.most_schema_text {
            return Err(too_much(
                self.most_schema_text,
                "with this one's own text alone",
            ));
        }
        let (files, referred) = if refs.is_empty() {
            (Vec::new(), 0)
        } else {
            self.imports(id, kind, &refs)?
        };
        let schema = self.parse(id, kind, text, &refs, &files)?;
        // What its parse keeps: an Avro or Protobuf schema holds its own copy of what it refers
        // to (the named types, the imported files), shared or not; a JSON Schema keeps its
        // declarations, the property names among them, from whichever document they came, but
        // not the rest of the documents it read (descriptions, unused definitions).
        let kept = text.len()
            + match &schema {
                Schema::Json(declared) => names_in(declared),
                Schema::Avro(_) | Schema::Protobuf(_) => referred,
            };
        if self.schema_text + kept > self.most_schema_text {
            return Err(too_much(
                self.most_schema_text,
                "with what they keep of what they refer to",
            ));
        }
        self.schema_text += kept;
        Ok(schema)
    }

    /// Schema `id`'s text, of type `kind`, parsed with what its references brought: a Protobuf
    /// schema's `files` by name, and for the others the kept schemas `refs` name
    /// ([`Registry::imports`] has read them all).
    fn parse(
        &self,
        id: u32,
        kind: SchemaKind,
        text: &str,
        refs: &[Reference],
        files: &[(String, String)],
    ) -> Result<Schema, String> {
        if kind == SchemaKind::Protobuf {
            return ProtoSchema::parse(text, files)
                .map(|p| Schema::Protobuf(p.with_values_per_byte(self.values_per_byte)))
                .map_err(|e| format!("schema id {id}: {}", one_line(&e.to_string())));
        }
        if kind == SchemaKind::Json {
            let json = |name: Option<&str>, text: &str| {
                serde_json::from_str::<Value>(text).map_err(|e| {
                    let what = match name {
                        Some(name) => format!("the schema it refers to as `{}`", one_line(name)),
                        None => "the schema".into(),
                    };
                    format!(
                        "schema id {id}: {what} is not JSON: {}",
                        one_line(&e.to_string())
                    )
                })
            };
            let schema = json(None, text)?;
            // Each referenced document once, with the references it makes by its own names.
            let mut index: HashMap<(String, u64), usize> = HashMap::new();
            let mut read: Vec<(&str, &Imported)> = Vec::new();
            let mut queue: std::collections::VecDeque<&Reference> = refs.iter().collect();
            while let Some(r) = queue.pop_front() {
                let key = (r.subject.clone(), r.version);
                let Some(imported) = self.referenced.get(&key) else {
                    continue;
                };
                if index.contains_key(&key) {
                    continue;
                }
                index.insert(key, read.len());
                read.push((&r.name, imported));
                queue.extend(imported.references.iter());
            }
            let bound = |refs: &[Reference]| -> Vec<(String, usize)> {
                refs.iter()
                    .filter_map(|r| {
                        Some((r.name.clone(), *index.get(&(r.subject.clone(), r.version))?))
                    })
                    .collect()
            };
            let documents = read
                .iter()
                .map(|(name, imported)| {
                    Ok(JsonDocument {
                        value: json(Some(name), &imported.file)?,
                        refs: bound(&imported.references),
                    })
                })
                .collect::<Result<Vec<_>, String>>()?;
            return Ok(Schema::Json(json_schema_declared(
                &schema,
                &bound(refs),
                &documents,
            )));
        }
        // Each before those that name its types, as Avro's parser reads them.
        let ordered = self.dependencies_first(refs);
        let ordered: Vec<(&str, &str)> = ordered
            .iter()
            .map(|(name, imported)| (name.as_str(), imported.file.as_str()))
            .collect();
        AvroDatum::parse_with(text, &ordered)
            .map(|d| Schema::Avro(d.with_values_per_byte(self.values_per_byte)))
            .map_err(|e| format!("schema id {id}: {}", one_line(&e.to_string())))
    }

    /// The schemas `refs` name and those they name in turn, each subject's version once, every
    /// one after those it refers to: the order an Avro parser reads them in, each naming types
    /// only the ones before it define. All are read already ([`Registry::imports`]), and kept:
    /// the kept schemas are dropped only as [`Registry::fetch`] begins a schema, never between
    /// its references' reads and its parse.
    fn dependencies_first(&self, refs: &[Reference]) -> Vec<(String, Arc<Imported>)> {
        let mut out = Vec::new();
        let mut seen: HashSet<(String, u64)> = HashSet::new();
        // Each reference, and whether its own are on the stack above it already.
        let mut stack: Vec<(&Reference, bool)> = refs.iter().rev().map(|r| (r, false)).collect();
        while let Some((r, expanded)) = stack.pop() {
            let key = (r.subject.clone(), r.version);
            let Some(imported) = self.referenced.get(&key) else {
                continue;
            };
            if expanded {
                out.push((r.name.clone(), imported.clone()));
                continue;
            }
            if !seen.insert(key) {
                continue;
            }
            stack.push((r, true));
            stack.extend(imported.references.iter().rev().map(|c| (c, false)));
        }
        out
    }

    /// The schemas a schema's `references` name (of its own type, `kind`), each by the name the
    /// reference gives (a Protobuf file's `import`, an Avro type's full name, a JSON Schema
    /// document's), and the ones theirs name in turn: at most [`MOST_REFERENCES`] references
    /// and [`MOST_REFERENCED`] bytes in all. ([`ProtoSchema::parse`] then holds the files they
    /// bring, with the schema's own, to [`MOST_PROTO_FILES`].) Each subject's version is asked of
    /// the registry once a run, whichever schemas refer to it, and by whichever names. Gives a
    /// Protobuf schema's files by name, as its parser takes them (the other types read theirs
    /// from what is kept, [`Registry::dependencies_first`]), and the text they all came to.
    fn imports(
        &mut self,
        id: u32,
        kind: SchemaKind,
        refs: &[Reference],
    ) -> Result<(Vec<(String, String)>, usize), String> {
        let mut out = Vec::new();
        // Each reference once, by its name and what it names: two names for one subject's
        // version are two imports, and a cycle ends. Charged as it is found, so what waits to
        // be read is bounded too.
        let mut seen: HashSet<Reference> = HashSet::new();
        let mut queue: Vec<Reference> = Vec::new();
        let mut found = |refs: &[Reference], queue: &mut Vec<Reference>| {
            let first = queue.len();
            for r in refs {
                if seen.insert(r.clone()) {
                    if seen.len() > MOST_REFERENCES {
                        return Err(format!(
                            "schema id {id}: its references bring more than {MOST_REFERENCES} \
                             schemas"
                        ));
                    }
                    queue.push(r.clone());
                }
            }
            // Read in the order named, each file's own before the next's.
            queue[first..].reverse();
            Ok(())
        };
        found(refs, &mut queue)?;
        let mut text = 0;
        // The file each name is, as first found: one name is one file, so a reference giving
        // it another text is refused, not read to whichever an import finds first. (Two
        // subjects holding one text are one file, as two names for it are.)
        let mut named: HashMap<String, (Reference, Arc<Imported>)> = HashMap::new();
        while let Some(r) = queue.pop() {
            let imported = self.imported(id, kind, &r)?;
            text += imported.file.len();
            if text > MOST_REFERENCED {
                return Err(format!(
                    "schema id {id}: its references bring more than {MOST_REFERENCED} bytes of \
                     schemas"
                ));
            }
            // A Protobuf import's or an Avro type's name is one thing in all of a schema's
            // files: one name, one file. A JSON Schema's is the document's that refers by it,
            // and resolves against its base ([`json_schema_declared`]).
            if kind != SchemaKind::Json {
                match named.get(&r.name) {
                    Some((first, file)) if file.file != imported.file => {
                        return Err(format!(
                            "schema id {id}: its references give `{}` two different files, \
                             version {} of subject `{}` and version {} of subject `{}`",
                            one_line(&r.name),
                            first.version,
                            one_line(&first.subject),
                            r.version,
                            one_line(&r.subject)
                        ));
                    }
                    Some(_) => {}
                    None => {
                        named.insert(r.name.clone(), (r.clone(), imported.clone()));
                    }
                }
            }
            if kind == SchemaKind::Protobuf {
                out.push((r.name, imported.file.clone()));
            }
            found(&imported.references, &mut queue)?;
        }
        Ok((out, text))
    }

    /// The schema reference `r` of schema `id` names, of the same type (`kind`) as it is,
    /// from the registry once a run.
    fn imported(
        &mut self,
        id: u32,
        kind: SchemaKind,
        r: &Reference,
    ) -> Result<Arc<Imported>, String> {
        let (name, subject, version) = (one_line(&r.name), one_line(&r.subject), r.version);
        // A `.proto` file imports; an Avro or JSON Schema refers to.
        let (verb, from) = if kind == SchemaKind::Protobuf {
            ("imports", "from")
        } else {
            ("refers to", "in")
        };
        // Refused whether it is read now or was read for a schema of its own type before.
        let other_type = |theirs: &str| {
            format!(
                "schema id {id} {verb} `{name}` {from} subject `{subject}`, whose version \
                 {version} has the schema type `{}`, not `{}`",
                one_line(theirs),
                kind.as_str()
            )
        };
        let key = (r.subject.clone(), r.version);
        if let Some(imported) = self.referenced.get(&key) {
            if imported.kind != kind {
                return Err(other_type(imported.kind.as_str()));
            }
            return Ok(imported.clone());
        }
        let path = format!("/subjects/{}/versions/{version}", segment(&r.subject));
        let answer = self.get(&path, &|| {
            format!(
                "schema id {id} {verb} `{name}` {from} version {version} of subject `{subject}`, \
                 which the registry does not have"
            )
        })?;
        let named = answer.get("schemaType").and_then(Value::as_str);
        if SchemaKind::of(named) != Some(kind) {
            return Err(other_type(named.unwrap_or("AVRO")));
        }
        let file = answer
            .get("schema")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                format!("schema id {id}: version {version} of subject `{subject}` has no `schema`")
            })?
            .to_string();
        let references = match answer.get("references").and_then(Value::as_array) {
            Some(refs) => references(
                &format!("schema id {id}: version {version} of subject `{subject}`"),
                refs,
            )?,
            None => Vec::new(),
        };
        let imported = Arc::new(Imported {
            kind,
            file,
            references,
        });
        self.referenced.insert(key, imported.clone());
        Ok(imported)
    }

    /// What `GET <path>` answers, asked again ([`BACKOFF`]) while the registry may answer on
    /// another try and the schema being read may be asked again ([`MOST_ASKED_AGAIN`]), within
    /// the time the schema's reads may take ([`MOST_SCHEMA_TIME`]): a read is cut short at what
    /// is left of it, and not asked again past it. `missing` says what a registry's 404 means.
    /// Its waits are under the caller's lock on the registry, as its reads are: a drain decodes
    /// one record at a time, and nothing else asks the registry for a schema while a read is
    /// under way.
    fn get(&mut self, path: &str, missing: &dyn Fn() -> String) -> Result<Value, String> {
        let (agent, base, authorization) = match &self.reach {
            Reach::Http {
                agent,
                base,
                authorization,
            } => (agent, base, authorization),
            #[cfg(test)]
            Reach::Fixed(answers) => return answers.get(path).cloned().ok_or_else(missing),
        };
        let url = format!("{base}{path}");
        let mut waits = self.backoff.iter();
        let mut asked = 0;
        // Why it was not asked again, if another try might have answered.
        let (got, stopped) = loop {
            let left = self.until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(format!(
                    "the registry: GET {url} was not asked: this schema's reads, with the files \
                     it imports, have had the {:?} they may take",
                    self.schema_time
                ));
            }
            asked += 1;
            let got = ask(
                agent,
                &url,
                authorization.as_deref(),
                self.max_answer,
                left.min(TIMEOUT),
            );
            let again = match &got {
                Ok((status, _)) => matches!(status, 429 | 500 | 502 | 503 | 504),
                Err((passing, _)) => *passing,
            };
            match waits.next().filter(|_| again) {
                None => break (got, Stopped::No),
                Some(_) if self.again_left == 0 => break (got, Stopped::Spent),
                Some(wait) if Instant::now() + *wait >= self.until => {
                    break (got, Stopped::WouldBeLate(self.schema_time))
                }
                Some(wait) => {
                    self.again_left -= 1;
                    // The lock on the registry is held through the wait: say why a run stalls.
                    let why = match &got {
                        Ok((status, _)) => format!("answered {status}"),
                        Err((_, e)) => e.clone(),
                    };
                    tracing::warn!("the registry: GET {url}: {why}; asking again in {wait:?}");
                    std::thread::sleep(*wait);
                }
            }
        };
        // A read cut short at the schema's time is no timeout of the registry's own.
        let (status, body) = got.map_err(|(_, e)| {
            if Instant::now() >= self.until {
                asked_times(e, asked, Stopped::Late(self.schema_time))
            } else {
                asked_times(e, asked, stopped)
            }
        })?;
        if status == 404 {
            // Whose 404 it is cannot be told without its body.
            let Some(body) = &body else {
                return Err(format!(
                    "the registry: GET {url} answered 404, with a body too long or cut short to \
                     say whether the registry has not got it"
                ));
            };
            // A registry says what it has not got (`{"error_code": 40403, ...}`); a 404 without
            // that is from something else at that URL: a wrong path, a proxy.
            let registrys = serde_json::from_slice::<Value>(body)
                .ok()
                .is_some_and(|v| v.get("error_code").is_some());
            return Err(if registrys {
                missing()
            } else {
                format!(
                    "the registry: GET {url} answered 404 without a registry's error: is \
                     `source.kafka.registry.url` the registry's base?"
                )
            });
        }
        let body = body.unwrap_or_default();
        if !(200..300).contains(&status) {
            let hint = match status {
                401 | 403 => ": check the registry's credentials",
                _ => "",
            };
            let why = match said(&body) {
                why if why.is_empty() => why,
                why => format!(": {why}"),
            };
            return Err(asked_times(
                format!("the registry: GET {url} answered {status}{hint}{why}"),
                asked,
                stopped,
            ));
        }
        serde_json::from_slice(&body).map_err(|e| format!("the registry: GET {url}: not JSON: {e}"))
    }
}

/// What a `GET` answered: its status, and its body if it could be read whole.
type Answer = (u16, Option<Vec<u8>>);

/// Why a `GET` got no answer, and whether another try may get one.
type Unanswered = (bool, String);

/// One `GET`: the status and the body, at most `limit` bytes (none for a refusal whose body
/// is longer or breaks off), or why there is none and whether another try may get one (looking
/// the name up or connecting failed, or the connection broke off; not a timeout, a name with no
/// address, a TLS refusal or an answer too large).
fn ask(
    agent: &ureq::Agent,
    url: &str,
    authorization: Option<&str>,
    limit: u64,
    timeout: Duration,
) -> Result<Answer, Unanswered> {
    let mut request = agent
        .get(url)
        .config()
        .timeout_global(Some(timeout))
        .build()
        .header(
            "Accept",
            "application/vnd.schemaregistry.v1+json, application/json",
        );
    if let Some(a) = authorization {
        request = request.header("Authorization", a);
    }
    let failed = |e: ureq::Error| (asked_again(&e), format!("the registry: GET {url}: {e}"));
    let mut answer = request.call().map_err(failed)?;
    let status = answer.status().as_u16();
    let body = answer.body_mut().with_config().limit(limit).read_to_vec();
    answered(status, body).map_err(failed)
}

/// What a read answered `status` came to, its body read as `body`. A refusal is its status,
/// whatever became of the body that says why (a 503 is asked again, a 401 is not), unless the
/// body took its time: a read that timed out is not asked again, whatever its status.
fn answered(status: u16, body: Result<Vec<u8>, ureq::Error>) -> Result<Answer, ureq::Error> {
    let timed_out = |e: &ureq::Error| match e {
        ureq::Error::Timeout(_) => true,
        ureq::Error::Io(io) => io.kind() == std::io::ErrorKind::TimedOut,
        _ => false,
    };
    match body {
        Ok(body) => Ok((status, Some(body))),
        Err(e) if timed_out(&e) => Err(e),
        Err(_) if !(200..300).contains(&status) => Ok((status, None)),
        Err(e) => Err(e),
    }
}

/// Why a read another try might have answered was not asked again.
#[derive(Clone, Copy)]
enum Stopped {
    /// It was asked again as often as it may be, or another try would not answer.
    No,
    /// The schema's reads were asked again as often as they may be ([`MOST_ASKED_AGAIN`]).
    Spent,
    /// The schema's reads had their time ([`MOST_SCHEMA_TIME`]).
    Late(Duration),
    /// Waiting to ask again would take the schema's reads past their time.
    WouldBeLate(Duration),
}

/// An error, saying how many times the registry was asked where it was more than once, and
/// why it was not asked again where another try might have answered.
fn asked_times(e: String, asked: u32, stopped: Stopped) -> String {
    let e = if asked > 1 {
        format!("{e} (asked {asked} times)")
    } else {
        e
    };
    let reads = "this schema's reads, with the files it imports,";
    match stopped {
        Stopped::No => e,
        Stopped::Spent => format!("{e}; {reads} were asked again {MOST_ASKED_AGAIN} times already"),
        Stopped::Late(t) => format!("{e}; {reads} have had the {t:?} they may take"),
        Stopped::WouldBeLate(t) => {
            format!("{e}; waiting to ask again would take {reads} past the {t:?} they may take")
        }
    }
}

/// Whether a request that failed with `e` is worth asking again: the connection, its name
/// lookup or the exchange broke off. A read that took its time is not, nor an I/O error that
/// would come back the same.
fn asked_again(e: &ureq::Error) -> bool {
    use std::io::ErrorKind;
    match e {
        // ureq gives a read that took its time as `Timeout`; one that comes as an I/O error is
        // not asked again either. A failed name lookup is an I/O error of no kind of its own,
        // so it is asked again.
        ureq::Error::Io(io) => !matches!(
            io.kind(),
            ErrorKind::TimedOut
                | ErrorKind::PermissionDenied
                | ErrorKind::InvalidInput
                | ErrorKind::InvalidData
                | ErrorKind::Unsupported
                | ErrorKind::OutOfMemory
        ),
        ureq::Error::ConnectionFailed | ureq::Error::Protocol(_) | ureq::Error::BodyStalled => true,
        _ => false,
    }
}

/// The variables a proxy is read from, in the order ureq reads them: the first that holds a
/// proxy URL is the proxy.
const PROXY_VARS: [&str; 6] = [
    "ALL_PROXY",
    "all_proxy",
    "HTTPS_PROXY",
    "https_proxy",
    "HTTP_PROXY",
    "http_proxy",
];

/// Why the proxy the environment names cannot carry the requests to a registry at `host`, if
/// it cannot: the first of [`PROXY_VARS`] that is set (and not blank) must be a proxy URL.
/// ureq passes over one that is not, to the next or to none, and the registry would be reached
/// without the proxy it was meant to go through. A registry on this machine is reached without
/// one ([`proxy_for`]), so no variable is read for it; nor for one `NO_PROXY` names, which
/// ureq reaches directly whatever proxy it has ([`no_proxy`]).
fn check_proxy_vars(host: &str, var: &dyn Fn(&str) -> Option<String>) -> Result<(), String> {
    if loopback(host) {
        return Ok(());
    }
    let first = PROXY_VARS
        .iter()
        .find_map(|n| var(n).filter(|v| !v.trim().is_empty()).map(|v| (*n, v)));
    match first {
        Some((name, value)) if ureq::Proxy::new(&value).is_err() && !no_proxy(host, var) => {
            Err(format!(
                // Not its value, which can hold a password.
                "the variable `{name}` names a proxy that is not a URL (`http://host:port`, \
             `https://`, `socks5://`): it would be passed over, and the registry reached \
             without it"
            ))
        }
        _ => Ok(()),
    }
}

/// Whether `NO_PROXY` (or else `no_proxy`) names `host`, as ureq reads it: the first of them
/// set to Unicode text, split at each `,`, each part matched by ureq's own rules
/// ([`ureq::ProxyBuilder::no_proxy`], [`ureq::Proxy::is_no_proxy`]).
fn no_proxy(host: &str, var: &dyn Fn(&str) -> Option<String>) -> bool {
    // `var` reads a value that is not Unicode lossily, where ureq passes it over.
    let Some(list) = ["NO_PROXY", "no_proxy"]
        .iter()
        .find_map(|n| var(n).filter(|v| !v.contains('\u{FFFD}')))
    else {
        return false;
    };
    // As the request's URL names it: an IPv6 address in brackets.
    let authority = if host.contains(':') {
        format!("[{host}]")
    } else {
        host.to_string()
    };
    let Ok(uri) = format!("http://{authority}/").parse::<ureq::http::Uri>() else {
        return false;
    };
    list.split(',')
        .fold(
            ureq::Proxy::builder(ureq::ProxyProtocol::Http),
            |b, entry| b.no_proxy(entry),
        )
        .build()
        .is_ok_and(|p| p.is_no_proxy(&uri))
}

/// The proxy a registry at `host` is reached through: `env`, the one the environment names
/// (`ALL_PROXY`, `HTTPS_PROXY` or `HTTP_PROXY`, with `NO_PROXY`), except for `localhost` or a
/// loopback address, never reached through a proxy. Another of this machine's addresses, or
/// another name for it, goes through the proxy unless `NO_PROXY` names it.
fn proxy_for(host: &str, env: Option<ureq::Proxy>) -> Option<ureq::Proxy> {
    if loopback(host) {
        None
    } else {
        env
    }
}

/// `localhost` or a loopback address (`127.0.0.0/8`, `::1`).
fn loopback(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// A subject as one segment of a path: every byte but a letter, a digit, `-`, `.`, `_` and `~`
/// percent-encoded, so `acme/money.proto` is `acme%2Fmoney.proto`. A subject of dots alone has
/// its dots encoded too: `.` and `..` would be a path's own steps, to the registry's other
/// paths.
fn segment(text: &str) -> String {
    let dots = text.bytes().all(|b| b == b'.');
    let mut out = String::with_capacity(text.len());
    for b in text.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'~') || (b == b'.' && !dots) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// What a registry's refusal said, for the run's error: a registry error's `message`, or the
/// start of whatever else answered. It ends up in run history and logs, and whoever answered
/// wrote it, so it is one line of at most 200 characters, with no control characters.
fn said(body: &[u8]) -> String {
    let message = serde_json::from_slice::<Value>(body)
        .ok()
        .and_then(|v| v.get("message")?.as_str().map(str::to_owned));
    one_line(&message.unwrap_or_else(|| String::from_utf8_lossy(body).into_owned()))
}

/// Text another server wrote, for a run's error: one line of at most 200 characters, with no
/// control characters.
fn one_line(text: &str) -> String {
    let line: String = text
        .chars()
        .take(200)
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    line.trim().to_string()
}

/// The text of the property names `declared` holds, at every depth: what a JSON Schema's
/// declarations keep of the documents they were read from.
fn names_in(declared: &Declared) -> usize {
    match declared {
        Declared::Record(fields) => fields
            .iter()
            .map(|(name, inner)| name.len() + names_in(inner))
            .sum(),
        _ => 0,
    }
}

/// A document's references by name, each the index of the reference in its list
/// ([`Walk::table`]).
type RefTable = Rc<HashMap<String, usize>>;

/// The document a `$ref` names ([`Walk::document`]): its index among the referenced documents
/// (none for the schema itself), its value, what names in it resolve against, and its
/// references.
type Found<'a> = (
    Option<usize>,
    &'a Value,
    Option<Rc<str>>,
    &'a [(String, usize)],
);

/// A document a JSON Schema's references bring: its value, and the references it makes, each
/// by the name it gives and the index of the document that reference is.
struct JsonDocument {
    value: Value,
    refs: Vec<(String, usize)>,
}

/// What a JSON Schema says a document is, for its columns' types. `integer` is `int64`,
/// `number` `float64`, `boolean` `bool`; `string` is a string, `timestamptz` for `format:
/// date-time`, `date` for `format: date`, and `binary` for Kafka Connect's `connect.type:
/// bytes` (base64 text). An object with `properties` is a record of them, one with none an
/// object; an array is an array. A schema with `properties` and no `type` is a record only for
/// the value itself, which a row must be; a field's may be anything, since `properties` holds
/// only of an object, and is open. A type that may be null, or a `oneOf`/`anyOf` of null and one
/// schema, is the other, and one of null alone declares no type; any other choice, or an
/// `allOf`, is open.
///
/// A `$ref` reads what it names: a part of the document it is in (`#/$defs/Address`), or
/// another document, one of the references of the document it is in (`refs` for the schema's
/// own, each of `documents` its own), and a part of that (`address.json#/$defs/Street`). A
/// reference is named as written, or as both resolve against the document's base: its `$id`,
/// else the name it was referred to by, resolved against its referrer's (RFC 3986: `./`, `../`
/// and an absolute name all resolve). One that names no reference is open. A `$ref` within
/// what it names (a tree's node holding nodes) is an object, and its fragment is
/// percent-decoded. At most [`MOST_DECLARED`] declarations, [`MOST_DECLARED_DEPTH`] deep: past
/// them, open.
fn json_schema_declared(
    schema: &Value,
    refs: &[(String, usize)],
    documents: &[JsonDocument],
) -> Declared {
    Walk {
        root: schema,
        base: schema
            .get("$id")
            .and_then(Value::as_str)
            .map(|id| Rc::from(resolve(None, without_empty_fragment(id)))),
        doc: None,
        refs,
        documents,
        tables: HashMap::new(),
        within: Vec::new(),
        left: MOST_DECLARED,
        depth: 0,
        top: true,
    }
    .declared(schema)
}

/// A JSON Schema's declarations, as they are read.
struct Walk<'a> {
    /// The document being read: the schema, or one a `$ref` led into.
    root: &'a Value,
    /// Which it is: an index into `documents`, none for the schema itself.
    doc: Option<usize>,
    /// What a relative name in it resolves against ([`json_schema_declared`]).
    base: Option<Rc<str>>,
    /// The references it makes, by name: the schema's, or a referenced document's own.
    refs: &'a [(String, usize)],
    /// The documents the schema's references bring.
    documents: &'a [JsonDocument],
    /// Each document's references by name, as written and resolved against a base it is read
    /// with ([`Walk::table`]), built once for each: a `$ref` is then one resolution and a
    /// lookup, not one for each reference.
    tables: HashMap<(Option<usize>, Option<Rc<str>>), RefTable>,
    /// The schemas `$ref`s are being followed into, outermost first (each found by identity,
    /// in whichever document it is).
    within: Vec<&'a Value>,
    /// How many more declarations may be read.
    left: usize,
    /// How many declarations this one is within ([`MOST_DECLARED_DEPTH`]).
    depth: usize,
    /// Reading the value itself (through `$ref`s and choices), not one of its fields.
    top: bool,
}

impl<'a> Walk<'a> {
    fn declared(&mut self, s: &'a Value) -> Declared {
        if self.depth >= MOST_DECLARED_DEPTH || self.left == 0 {
            return Declared::Open;
        }
        self.left -= 1;
        self.depth += 1;
        let d = self.declared_here(s);
        self.depth -= 1;
        d
    }

    fn declared_here(&mut self, s: &'a Value) -> Declared {
        let Value::Object(o) = s else {
            // `true`, `false`: anything, or nothing.
            return Declared::Open;
        };
        if let Some(r) = o.get("$ref").and_then(Value::as_str) {
            let (name, fragment) = r.split_once('#').unwrap_or((r, ""));
            // The document it names, with what names in it resolve against and its references.
            let (doc, root, base, refs) = if name.is_empty() {
                (self.doc, self.root, self.base.clone(), self.refs)
            } else {
                match self.document(name) {
                    Some(found) => found,
                    None => return Declared::Open,
                }
            };
            let Some(target) = local(root, fragment) else {
                return Declared::Open;
            };
            if self.within.iter().any(|w| std::ptr::eq(*w, target)) {
                return Declared::Object;
            }
            self.within.push(target);
            let outer = (
                std::mem::replace(&mut self.doc, doc),
                std::mem::replace(&mut self.root, root),
                std::mem::replace(&mut self.base, base),
                std::mem::replace(&mut self.refs, refs),
            );
            let d = self.declared(target);
            (self.doc, self.root, self.base, self.refs) = outer;
            self.within.pop();
            return d;
        }
        for choice in ["oneOf", "anyOf"] {
            if let Some(branches) = o.get(choice).and_then(Value::as_array) {
                let mut values = branches.iter().filter(|b| !is_null_schema(b));
                return match (values.next(), values.next()) {
                    (Some(one), None) => self.declared(one),
                    // Only null.
                    (None, _) if !branches.is_empty() => Declared::Null,
                    _ => Declared::Open,
                };
            }
        }
        self.typed(o)
    }

    /// The document `name` is: the one being read, where it resolves to its base, or one of
    /// its references, by the name the reference gives, as written or as both resolve against
    /// the base. With it, what names in it resolve against (its `$id`, else the name it was
    /// reached by) and its references.
    fn document(&mut self, name: &str) -> Option<Found<'a>> {
        let wanted = resolve(self.base.as_deref(), name);
        // Its own base names the document itself.
        if self.base.as_deref() == Some(wanted.as_str()) {
            return Some((self.doc, self.root, self.base.clone(), self.refs));
        }
        let table = self.table();
        let &at = table.get(name).or_else(|| table.get(&wanted))?;
        let (given, i) = &self.refs[at];
        let doc = self.documents.get(*i)?;
        let reached = resolve(self.base.as_deref(), given);
        let own = match doc.value.get("$id").and_then(Value::as_str) {
            Some(id) => resolve(Some(&reached), without_empty_fragment(id)),
            None => reached,
        };
        Some((Some(*i), &doc.value, Some(Rc::from(own)), &doc.refs))
    }

    /// The references of the document being read, each by its index in `refs`: by the name it
    /// gives, and by that name resolved against the base (the first listed, where two share
    /// one). Built once for each document and base it is read with.
    fn table(&mut self) -> RefTable {
        let key = (self.doc, self.base.clone());
        if let Some(table) = self.tables.get(&key) {
            return table.clone();
        }
        // The document being read and its references change together ([`Walk::document`]).
        debug_assert!(self.doc.map_or(true, |i| std::ptr::eq(
            self.refs,
            self.documents[i].refs.as_slice()
        )));
        // Each reference's names, as given and as resolved, in the order listed: the first
        // listed is a name's, whichever spelling the later one shares.
        let mut table = HashMap::new();
        for (at, (given, _)) in self.refs.iter().enumerate() {
            table.entry(given.clone()).or_insert(at);
            table
                .entry(resolve(self.base.as_deref(), given))
                .or_insert(at);
        }
        let table = Rc::new(table);
        self.tables.insert(key, table.clone());
        table
    }

    /// A schema with no `$ref` and no choice, by its `type`.
    fn typed(&mut self, o: &'a serde_json::Map<String, Value>) -> Declared {
        if o.contains_key("allOf") {
            return Declared::Open;
        }
        let ty = match o.get("type") {
            Some(Value::String(t)) => Some(t.as_str()),
            Some(Value::Array(types)) => {
                let mut values = types
                    .iter()
                    .filter_map(Value::as_str)
                    .filter(|t| *t != "null");
                match (values.next(), values.next()) {
                    (Some(one), None) => Some(one),
                    (None, _) if types.iter().any(|t| t == "null") => return Declared::Null,
                    _ => return Declared::Open,
                }
            }
            // No type: anything, though `properties` holds of an object. The value itself is
            // one (a row is), so it is a record of them; a field may be anything.
            _ if self.top && o.contains_key("properties") => Some("object"),
            _ => None,
        };
        match ty {
            Some("object") => match o.get("properties").and_then(Value::as_object) {
                Some(props) => {
                    // By name, whatever order the schema writes them in or a JSON object keeps
                    // (`serde_json`'s `preserve_order` would keep the document's).
                    let mut props: Vec<_> = props.iter().collect();
                    props.sort_unstable_by(|a, b| a.0.cmp(b.0));
                    let top = std::mem::replace(&mut self.top, false);
                    let fields = props
                        .into_iter()
                        .map(|(name, p)| (name.clone(), self.declared(p)))
                        .collect();
                    self.top = top;
                    Declared::Record(fields)
                }
                None => Declared::Object,
            },
            Some("array") => Declared::Array,
            Some("null") => Declared::Null,
            Some("integer") => Declared::Scalar(ColumnType::Int64),
            Some("number") => Declared::Scalar(ColumnType::Float64),
            Some("boolean") => Declared::Scalar(ColumnType::Bool),
            Some("string") => Declared::Scalar(
                match (
                    o.get("format").and_then(Value::as_str),
                    o.get("connect.type").and_then(Value::as_str),
                ) {
                    (_, Some("bytes")) => ColumnType::Binary,
                    (Some("date-time"), _) => ColumnType::TimestampTz,
                    (Some("date"), _) => ColumnType::Date,
                    _ => ColumnType::String,
                },
            ),
            _ => Declared::Open,
        }
    }
}

/// Whether a schema admits only null: `{"type": "null"}`.
fn is_null_schema(s: &Value) -> bool {
    s.get("type").and_then(Value::as_str) == Some("null")
}

/// The schema a local `$ref`'s JSON pointer names (`/definitions/Address`, `/$defs/Address`).
/// The pointer is a URI's fragment, so percent-encoded (`/$defs/ship%20date`) before its own
/// `~` escapes are read.
fn local<'a>(root: &'a Value, fragment: &str) -> Option<&'a Value> {
    let pointer = percent_decoded(fragment)?;
    if pointer.is_empty() {
        return Some(root);
    }
    root.pointer(&pointer)
}

/// `text` with each `%XX` as the byte it names; `None` if one is not two hex digits, or the
/// bytes are not UTF-8.
fn percent_decoded(text: &str) -> Option<String> {
    if !text.contains('%') {
        return Some(text.to_string());
    }
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = std::str::from_utf8(bytes.get(i + 1..i + 3)?).ok()?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// `reference` resolved against `base`, as RFC 3986 resolves a URI reference (§5.2): one with
/// a scheme stands as it is, one starting `//` takes the base's scheme, one starting `/` its
/// scheme and authority, and any other replaces the base's last segment; then its `.` and `..`
/// segments are removed (§5.2.4). Without a base, a relative reference only loses its dot
/// segments: two such names resolve as they would against any one base.
fn resolve(base: Option<&str>, reference: &str) -> String {
    let joined = match base {
        _ if has_scheme(reference) => reference.to_string(),
        None => reference.to_string(),
        Some(base) if reference.starts_with("//") => {
            let scheme = base.split_once(':').map_or("", |(s, _)| s);
            format!("{scheme}:{reference}")
        }
        Some(base) => {
            let (authority, path) = split_authority(base);
            if reference.starts_with('/') {
                format!("{authority}{reference}")
            } else {
                // A base with an authority and no path is the root (§5.2.3).
                let dir = match path.rfind('/') {
                    Some(i) => &path[..=i],
                    None if authority.ends_with("//") || authority.contains("://") => "/",
                    None => "",
                };
                format!("{authority}{dir}{reference}")
            }
        }
    };
    let (authority, path) = split_authority(&joined);
    format!("{authority}{}", remove_dot_segments(path))
}

/// An `$id` without an empty fragment: draft-07 schemas write `https://x/y.json#`, which names
/// the document `https://x/y.json`.
fn without_empty_fragment(id: &str) -> &str {
    id.strip_suffix('#').unwrap_or(id)
}

/// `uri` as its scheme and authority (`https://host`, `urn:`), and the rest.
fn split_authority(uri: &str) -> (&str, &str) {
    if !has_scheme(uri) {
        return ("", uri);
    }
    let colon = uri.find(':').unwrap_or(0);
    match uri[colon + 1..].strip_prefix("//") {
        Some(rest) => {
            let end = colon + 3 + rest.find(['/', '?']).unwrap_or(rest.len());
            uri.split_at(end)
        }
        None => uri.split_at(colon + 1),
    }
}

/// Whether `s` starts with a URI scheme (`https:`, `urn:`): a letter, then letters, digits,
/// `+`, `-` or `.`, then a colon.
fn has_scheme(s: &str) -> bool {
    let Some((scheme, _)) = s.split_once(':') else {
        return false;
    };
    scheme.starts_with(|c: char| c.is_ascii_alphabetic())
        && scheme
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
}

/// `path` without its `.` and `..` segments (RFC 3986 §5.2.4): `a/./b` is `a/b`, `a/x/../b` is
/// `a/b`, `a//..` is `a/` (a `..` removes the empty segment before it), and a `..` past the
/// start, or past an absolute path's root, is dropped.
fn remove_dot_segments(path: &str) -> String {
    let segments: Vec<&str> = path.split('/').collect();
    let last = segments.len() - 1;
    let mut out: Vec<&str> = Vec::new();
    for (i, segment) in segments.iter().enumerate() {
        match *segment {
            "." | ".." => {
                // Not past an absolute path's root: its leading empty segment, alone.
                let at_root = out.len() == 1 && out[0].is_empty();
                if *segment == ".." && !out.is_empty() && !at_root {
                    out.pop();
                }
                if i == last {
                    out.push("");
                }
            }
            s => out.push(s),
        }
    }
    out.join("/")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use shapeshift_core::declared_columns;
    use ColumnType::*;

    const V1: &[u8] = include_bytes!("../tests/fixtures/registry/order-v1.bin");
    const V2: &[u8] = include_bytes!("../tests/fixtures/registry/order-v2.bin");
    const KEY: &[u8] = include_bytes!("../tests/fixtures/registry/key.bin");
    const JSON_ORDER: &[u8] = include_bytes!("../tests/fixtures/registry/order-json.bin");

    fn avro(text: &str) -> Value {
        json!({ "schema": text })
    }

    fn fixtures(format: KafkaFormat) -> Registry {
        let schemas = [
            (
                1,
                avro(include_str!("../tests/fixtures/registry/order-v1.avsc")),
            ),
            (
                2,
                avro(include_str!("../tests/fixtures/registry/order-v2.avsc")),
            ),
            (3, avro(include_str!("../tests/fixtures/registry/key.avsc"))),
            (
                4,
                json!({
                    "schemaType": "JSON",
                    "schema": include_str!("../tests/fixtures/registry/order.schema.json"),
                }),
            ),
        ];
        Registry::fixed(format, schemas.into_iter().collect())
    }

    fn columns(d: &[Declared], flatten: bool) -> Vec<(std::string::String, ColumnType)> {
        declared_columns(d, None, flatten)
            .into_iter()
            .map(|c| (c.name, c.ty))
            .collect()
    }

    fn named(cols: &[(&str, ColumnType)]) -> Vec<(std::string::String, ColumnType)> {
        cols.iter().map(|(n, t)| (n.to_string(), *t)).collect()
    }

    #[test]
    fn a_frame_is_a_zero_byte_and_a_big_endian_id_before_the_payload() {
        assert_eq!(frame(&[0, 0, 0, 1, 2, 9, 9]), Some((258, &[9u8, 9][..])));
        assert_eq!(frame(&[0, 0, 0, 0, 7]), Some((7, &[][..])));
        assert_eq!(frame(&[0, 0, 0, 7]), None);
        assert_eq!(frame(b"{\"id\":1}"), None);
        assert_eq!(frame(&[1, 0, 0, 0, 7]), None);
    }

    /// Datums Apache Avro's Java writer wrote (`tests/fixtures/registry/Write.java`), read
    /// with the schemas their ids name.
    #[test]
    fn datums_avros_own_writer_framed_read_as_what_they_mean() {
        let mut reg = fixtures(KafkaFormat::Avro);
        let v1 = reg.decode(Part::Value, V1).unwrap().1;
        assert_eq!(
            v1,
            json!({
                "id": 7,
                "customer": "ada",
                "amount": 12.5,
                "placed_at": "2026-11-29T10:15:30.250Z",
                "ship_date": "2026-11-30",
                "status": "NEW",
                "note": null,
                "payload": "AP9oaQ==",
                "price": 1234.56,
                "big": "-12345678901234567.89",
                "tags": ["rush", "gift"],
                "attrs": {"weight_g": 750},
                "address": {"city": "Lisbon", "zip": null},
                "local_at": "2026-11-29T10:15:30.250001Z",
                "qty": 3,
                "ratio": 0.1,
                "either": 7,
            })
        );
        let v2 = reg.decode(Part::Value, V2).unwrap().1;
        assert_eq!(v2["qty"], 5_000_000_000_i64);
        assert_eq!(v2["channel"], "web");
        assert_eq!(v2["note"], "leave at door");
        assert_eq!(v2["address"], Value::Null);
        assert_eq!(reg.decode(Part::Key, KEY).unwrap().1, "order-7");

        // A datum read with another version's schema is refused, not misread: version 2's
        // `qty` is a `long` past what version 1's `int` holds (and its added field's bytes
        // would be left after version 1's last field), and version 1's datum ends before
        // version 2's last field.
        let reframed = |id: u8, bytes: &[u8]| [&[0, 0, 0, 0, id][..], &bytes[5..]].concat();
        let e = reg.decode(Part::Value, &reframed(1, V2)).unwrap_err();
        assert!(e.contains("an int of 5000000000, past 32 bits"), "{e}");
        assert!(e.contains("schema id 1"), "{e}");
        let e = reg.decode(Part::Value, &reframed(2, V1)).unwrap_err();
        assert!(e.contains("runs past"), "{e}");
    }

    #[test]
    fn each_version_a_run_reads_values_with_adds_its_columns_in_the_order_first_read() {
        let mut reg = fixtures(KafkaFormat::Avro);
        reg.decode(Part::Value, V1).unwrap();
        reg.decode(Part::Key, KEY).unwrap();
        reg.decode(Part::Value, V2).unwrap();
        reg.decode(Part::Value, V1).unwrap();
        let d = reg.declared();
        assert_eq!(d.len(), 2);
        assert_eq!(
            columns(&d, false),
            named(&[
                ("id", Int64),
                ("customer", String),
                ("amount", Float64),
                ("placed_at", TimestampTz),
                ("ship_date", Date),
                ("status", String),
                ("note", String),
                ("payload", Binary),
                ("price", Float64),
                ("big", String),
                ("tags", Json),
                ("attrs", Json),
                ("address", Json),
                ("local_at", Timestamp),
                // `int` in version 1 and `long` in version 2: one column.
                ("qty", Int64),
                ("ratio", Float64),
                // `either` is open: its column is inferred.
                ("channel", String),
            ])
        );
        // Flattened: the address's fields are columns, and the map's keys are inference's.
        let flat = columns(&d, true);
        assert!(flat.contains(&("address.city".into(), String)), "{flat:?}");
        assert!(flat.contains(&("address.zip".into(), String)), "{flat:?}");
        assert!(!flat.iter().any(|(n, _)| n == "attrs" || n == "address"));
    }

    /// As a run shapes a registered topic: its columns inferred from the sample, typed by the
    /// schemas the sample was decoded with, and each value landing as its column's type.
    #[test]
    fn a_registered_topics_rows_land_in_the_columns_its_schemas_declare() {
        use arrow_array::cast::AsArray;
        use arrow_array::types::{Date32Type, Float64Type, Int64Type, TimestampMicrosecondType};
        use arrow_schema::{DataType, TimeUnit};

        let mut reg = fixtures(KafkaFormat::Avro);
        let rows: Vec<Value> = [V1, V2]
            .iter()
            .map(|b| reg.decode(Part::Value, b).unwrap().1)
            .collect();
        let inferred = shapeshift_core::infer_columns(rows.iter(), false);
        let ty = |cols: &[shapeshift_core::ColumnSpec], n: &str| {
            cols.iter().find(|c| c.name == n).map(|c| c.ty)
        };
        // What the values look like: bytes are base64 text, and an instant reads as a
        // timestamp with no zone.
        assert_eq!(ty(&inferred, "payload"), Some(String));
        assert_eq!(ty(&inferred, "placed_at"), Some(Timestamp));
        let columns = shapeshift_core::with_declared(inferred, &reg.declared(), None, false);
        assert_eq!(ty(&columns, "payload"), Some(Binary));
        assert_eq!(ty(&columns, "placed_at"), Some(TimestampTz));
        assert_eq!(ty(&columns, "local_at"), Some(Timestamp));
        // A union of a string and a long: its values say.
        assert_eq!(ty(&columns, "either"), Some(Int64));

        let mut shaper = shapeshift_core::Shaper::new(columns, false).unwrap();
        for r in &rows {
            shaper.push(r).unwrap();
        }
        let batch = shaper.flush().unwrap().unwrap();
        assert_eq!(batch.num_rows(), 2);
        let col = |n: &str| batch.column_by_name(n).unwrap();
        let schema = batch.schema();
        let dt = |n: &str| schema.field_with_name(n).unwrap().data_type().clone();
        assert_eq!(dt("payload"), DataType::Binary);
        assert_eq!(
            dt("placed_at"),
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        );
        assert_eq!(
            dt("local_at"),
            DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        assert_eq!(dt("ship_date"), DataType::Date32);
        assert_eq!(dt("big"), DataType::Utf8);

        assert_eq!(
            col("payload").as_binary::<i32>().value(0),
            [0, 0xff, b'h', b'i']
        );
        let placed = col("placed_at").as_primitive::<TimestampMicrosecondType>();
        assert_eq!(placed.value(0), 1_795_947_330_250_000);
        let local = col("local_at").as_primitive::<TimestampMicrosecondType>();
        assert_eq!(local.value(1), 1_795_947_330_250_001);
        assert_eq!(
            col("ship_date").as_primitive::<Date32Type>().value(0),
            20_787
        );
        let qty = col("qty").as_primitive::<Int64Type>();
        assert_eq!((qty.value(0), qty.value(1)), (3, 5_000_000_000));
        assert_eq!(col("price").as_primitive::<Float64Type>().value(1), 1234.56);
        assert_eq!(
            col("big").as_string::<i32>().value(0),
            "-12345678901234567.89"
        );
        assert!(col("channel").is_null(0));
        assert_eq!(col("channel").as_string::<i32>().value(1), "web");
    }

    #[test]
    fn a_json_schemas_types_are_its_columns() {
        let mut reg = fixtures(KafkaFormat::JsonSchema);
        let v = reg.decode(Part::Value, JSON_ORDER).unwrap().1;
        assert_eq!(
            v,
            json!({"id": 9, "customer": "bo", "placed_at": "2026-11-29T10:15:30Z", "blob": "AP8="})
        );
        let d = reg.declared();
        assert_eq!(
            columns(&d, false),
            named(&[
                ("address", Json),
                ("amount", Float64),
                ("blob", Binary),
                ("customer", String),
                ("extra", Json),
                ("id", Int64),
                ("lines", Json),
                // The document within itself: a record, its own `parent` an object.
                ("parent", Json),
                ("placed_at", TimestampTz),
                ("settled", Bool),
                ("ship_date", Date),
            ])
        );
        let flat = columns(&d, true);
        for c in [
            ("address.city", String),
            ("address.zip", String),
            ("parent.id", Int64),
        ] {
            assert!(flat.contains(&(c.0.into(), c.1)), "{c:?}: {flat:?}");
        }
        assert!(!flat
            .iter()
            .any(|(n, _)| n == "extra" || n == "parent.parent"));
        // An Avro id is not a JSON Schema's, nor the other way about.
        let e = reg.decode(Part::Value, V1).unwrap_err();
        assert!(e.contains("schema id 1 has the schema type `AVRO`"), "{e}");
        assert!(e.contains("`format: json-schema`"), "{e}");
        let mut avro = fixtures(KafkaFormat::Avro);
        let e = avro.decode(Part::Value, JSON_ORDER).unwrap_err();
        assert!(e.contains("schema id 4 has the schema type `JSON`"), "{e}");
        // A framed payload that is not JSON.
        let e = reg.decode(Part::Value, &[0, 0, 0, 0, 4, b'{']).unwrap_err();
        assert!(e.contains("is not the JSON its schema frames"), "{e}");
    }

    #[test]
    fn a_json_schema_whose_definitions_each_hold_the_next_twice_is_read_to_a_bound() {
        let mut defs = serde_json::Map::new();
        for i in 0..40 {
            let next = json!({ "$ref": format!("#/definitions/D{}", i + 1) });
            defs.insert(
                format!("D{i}"),
                json!({"type": "object", "properties": {"a": next, "b": next}}),
            );
        }
        defs.insert("D40".into(), json!({"type": "integer"}));
        let schema = json!({"$ref": "#/definitions/D0", "definitions": defs});
        fn size(d: &Declared) -> usize {
            match d {
                Declared::Record(fields) => 1 + fields.iter().map(|(_, f)| size(f)).sum::<usize>(),
                _ => 1,
            }
        }
        let n = size(&json_schema_declared(&schema, &[], &[]));
        assert!(n <= MOST_DECLARED, "{n}");
        assert!(n > MOST_DECLARED / 4, "{n}");
    }

    #[test]
    fn a_json_schema_nested_thousands_deep_is_read_to_a_bounded_depth() {
        fn depth(d: &Declared) -> usize {
            match d {
                Declared::Record(f) => 1 + f.iter().map(|(_, d)| depth(d)).max().unwrap_or(0),
                _ => 1,
            }
        }
        // Each definition holds the one before it, through a `$ref` and a `oneOf` of null and
        // it: a declaration 5000 definitions deep.
        let mut defs = serde_json::Map::new();
        defs.insert("D0".into(), json!({"type": "integer"}));
        for i in 1..=5000 {
            let before = json!({"oneOf": [
                {"type": "null"},
                {"$ref": format!("#/definitions/D{}", i - 1)}]});
            defs.insert(
                format!("D{i}"),
                json!({"type": "object", "properties": {"a": before}}),
            );
        }
        let schema = json!({"$ref": "#/definitions/D5000", "definitions": defs});
        let deepest = depth(&json_schema_declared(&schema, &[], &[]));
        // Three steps a level (the property's `oneOf`, its `$ref`, the record), the last open.
        assert!(deepest <= MOST_DECLARED_DEPTH / 3 + 2, "{deepest}");
        assert!(deepest > MOST_DECLARED_DEPTH / 4, "{deepest}");
    }

    #[test]
    fn a_schema_this_reader_cannot_take_is_refused_by_id() {
        let schemas = [
            (
                5,
                json!({"schema": "\"string\"", "references": [{"name": "x", "subject": "s", "version": 1}]}),
            ),
            (
                6,
                json!({"schemaType": "PROTOBUF", "schema": "syntax = \"proto3\"; message M {}"}),
            ),
            (
                7,
                json!({"schema": "{\"type\": \"record\", \"name\": \"R\", \"fields\": [{\"name\": \"a\", \"type\": \"Other\"}]}"}),
            ),
            (8, json!({"id": 8})),
            (9, json!({"schemaType": "XML", "schema": "<x/>"})),
            (
                10,
                json!({"schemaType": "PROTOBUF", "schema": "syntax = \"proto3\";"}),
            ),
        ];
        let mut reg = Registry::fixed(KafkaFormat::Avro, schemas.into_iter().collect());
        fn reg_err(reg: &mut Registry, id: u8) -> std::string::String {
            reg.decode(Part::Value, &[0, 0, 0, 0, id, 0]).unwrap_err()
        }
        // An Avro schema's references are read; one the registry does not have is named.
        let refs = reg_err(&mut reg, 5);
        assert!(
            refs.contains(
                "schema id 5 refers to `x` in version 1 of subject `s`, which the registry does \
                 not have"
            ),
            "{refs}"
        );
        let proto = reg_err(&mut reg, 6);
        assert!(
            proto.contains(
                "schema id 6 has the schema type `PROTOBUF`, and the spec reads `format: avro`"
            ),
            "{proto}"
        );
        let undefined = reg_err(&mut reg, 7);
        assert!(undefined.contains("does not define"), "{undefined}");
        let empty = reg_err(&mut reg, 8);
        assert!(empty.contains("has no `schema`"), "{empty}");
        let xml = reg_err(&mut reg, 9);
        assert!(
            xml.contains(
                "schema id 9 has the schema type `XML`, which this reader does not decode"
            ),
            "{xml}"
        );
        // A key's schema may be of any format: one that is Protobuf is read, and refused here.
        let no_message = reg.decode(Part::Key, &[0, 0, 0, 0, 10, 0]).unwrap_err();
        assert!(no_message.contains("schema id 10:"), "{no_message}");
        assert!(no_message.contains("declares no message"), "{no_message}");
        // Nothing refused is declared.
        assert!(reg.declared().is_empty());
    }

    /// The schema id a version [`Registry::decode`] numbered was read with.
    fn id_of(reg: &Registry, n: u32) -> u32 {
        reg.versions[n as usize].0
    }

    #[test]
    fn a_key_is_decoded_as_its_own_schemas_type_and_declares_nothing() {
        let mut reg = fixtures(KafkaFormat::Avro);
        reg.answer_with("/schemas/ids/9", avro(r#""bytes""#));
        reg.answer_with(
            "/schemas/ids/10",
            json!({"schemaType": "PROTOBUF", "schema": "syntax = \"proto3\"; message K { string id = 1; }"}),
        );
        reg.answer_with(
            "/schemas/ids/11",
            json!({"schemaType": "XML", "schema": "<k/>"}),
        );
        // A JSON Schema key beside Avro values: each serializer is its own.
        let (n, key) = reg.decode(Part::Key, JSON_ORDER).unwrap();
        assert_eq!((id_of(&reg, n), &key["customer"]), (4, &json!("bo")));
        // A key of `bytes` alone is written raw, with no length: `[0]` is one zero byte.
        let (n, key) = reg.decode(Part::Key, &[0, 0, 0, 0, 9, 0]).unwrap();
        assert_eq!((id_of(&reg, n), key), (9, json!("AA==")));
        // A Protobuf key: its message indexes (`0`, the first message), then the message.
        let (n, key) = reg
            .decode(Part::Key, &[0, 0, 0, 0, 10, 0, 0x0a, 1, b'x'])
            .unwrap();
        assert_eq!((id_of(&reg, n), key), (10, json!({"id": "x"})));
        let e = reg.decode(Part::Key, &[0, 0, 0, 0, 11, 0]).unwrap_err();
        assert!(
            e.contains("the key's schema id 11 has the schema type `XML`, which this reader does not decode"),
            "{e}"
        );
        // Keys add no columns; the value that follows adds its own, by what it was read with.
        assert!(reg.declared().is_empty());
        let (n, _) = reg.decode(Part::Value, V1).unwrap();
        assert_eq!(id_of(&reg, n), 1);
        assert_eq!(reg.declared().len(), 1);
        assert_eq!(reg.declared_by(&[0, n, 404]).len(), 2);
        // A value's version is noted once it decodes: one that fails adds nothing.
        let e = reg.decode(Part::Value, &[0, 0, 0, 0, 2, 0]).unwrap_err();
        assert!(e.contains("schema id 2"), "{e}");
        assert_eq!(reg.value_versions, [n]);
    }

    #[test]
    fn a_json_schema_integer_written_as_an_integral_number_lands_in_its_int64_column() {
        use arrow_array::cast::AsArray;
        use arrow_array::types::Int64Type;
        use shapeshift_core::PushOutcome;
        // JSON Schema counts `5.0` an integer, and some serializers write one so.
        let schema = json!({"type": "object", "properties": {"id": {"type": "integer"}}});
        let rows = [json!({"id": 5.0}), json!({"id": 6})];
        let inferred = shapeshift_core::infer_columns(rows.iter(), false);
        let columns = shapeshift_core::with_declared(
            inferred,
            &[json_schema_declared(&schema, &[], &[])],
            None,
            false,
        );
        assert_eq!(
            columns.iter().find(|c| c.name == "id").map(|c| c.ty),
            Some(Int64)
        );
        let mut shaper = shapeshift_core::Shaper::new(columns, true).unwrap();
        for r in &rows {
            assert_eq!(shaper.push(r).unwrap(), PushOutcome::Appended);
        }
        // A fraction is no integer: the record is refused, not rounded.
        let e = shaper.push(&json!({"id": 5.5})).unwrap_err().to_string();
        assert!(e.contains("non-integer number 5.5 for int64"), "{e}");
        let batch = shaper.flush().unwrap().unwrap();
        let ids = batch
            .column_by_name("id")
            .unwrap()
            .as_primitive::<Int64Type>();
        assert_eq!((ids.len(), ids.value(0), ids.value(1)), (2, 5, 6));
    }

    #[test]
    fn properties_with_no_type_make_a_record_only_of_the_value_itself() {
        // `properties` holds only of an object: a field with no `type` may be a string.
        let schema = json!({
            "properties": {
                "id": {"type": "integer"},
                "status": {"properties": {"code": {"type": "integer"}}},
                "ship": {"type": "object", "properties": {"zip": {"type": "string"}}},
                "via": {"$ref": "#/$defs/via"},
            },
            "$defs": {"via": {"properties": {"name": {"type": "string"}}}},
        });
        assert_eq!(
            json_schema_declared(&schema, &[], &[]),
            Declared::Record(vec![
                ("id".into(), Declared::Scalar(Int64)),
                (
                    "ship".into(),
                    Declared::Record(vec![("zip".into(), Declared::Scalar(String))])
                ),
                ("status".into(), Declared::Open),
                ("via".into(), Declared::Open),
            ])
        );
        // The value itself is one, through a `$ref` or a choice of it and null.
        let by_ref = json!({
            "$ref": "#/$defs/row",
            "$defs": {"row": {"properties": {"a": {"type": "boolean"}}}},
        });
        assert_eq!(
            json_schema_declared(&by_ref, &[], &[]),
            Declared::Record(vec![("a".into(), Declared::Scalar(Bool))])
        );
        let row = json!({"oneOf": [{"type": "null"}, {"properties": {"a": {"type": "boolean"}}}]});
        assert_eq!(
            json_schema_declared(&row, &[], &[]),
            Declared::Record(vec![("a".into(), Declared::Scalar(Bool))])
        );
    }

    #[test]
    fn a_json_schema_ref_is_a_percent_encoded_pointer() {
        let schema = json!({
            "type": "object",
            "properties": {
                "shipped": {"$ref": "#/$defs/ship%20date"},
                "slashed": {"$ref": "#/$defs/a~1b"},
                "broken": {"$ref": "#/$defs/ship%2"},
                "plain": {"$ref": "#/$defs/n"},
            },
            "$defs": {
                "ship date": {"type": "string", "format": "date"},
                "a/b": {"type": "boolean"},
                "n": {"type": "integer"},
            },
        });
        let Declared::Record(fields) = json_schema_declared(&schema, &[], &[]) else {
            panic!("a record")
        };
        let got: HashMap<_, _> = fields.into_iter().collect();
        assert_eq!(got["shipped"], Declared::Scalar(Date));
        assert_eq!(got["slashed"], Declared::Scalar(Bool));
        assert_eq!(got["broken"], Declared::Open);
        assert_eq!(got["plain"], Declared::Scalar(Int64));
        assert_eq!(percent_decoded("%e2%82%ac/x"), Some("\u{20ac}/x".into()));
        assert_eq!(percent_decoded("%ff"), None);
        assert_eq!(percent_decoded("%g1"), None);
    }

    #[test]
    fn a_json_schema_field_only_ever_null_declares_no_type() {
        let schema = json!({
            "type": "object",
            "properties": {
                "a": {"type": "null"},
                "b": {"type": ["null"]},
                "c": {"oneOf": [{"type": "null"}]},
                "d": {"anyOf": []},
            },
        });
        let Declared::Record(fields) = json_schema_declared(&schema, &[], &[]) else {
            panic!("a record")
        };
        let got: HashMap<_, _> = fields.into_iter().collect();
        for f in ["a", "b", "c"] {
            assert_eq!(got[f], Declared::Null, "{f}");
        }
        // A choice of nothing admits no value: open, as before.
        assert_eq!(got["d"], Declared::Open);
    }

    /// A registry on a loopback port answering `GET /schemas/ids/<id>` as `answer` says, the
    /// requests it took handed back as they arrive.
    fn serve(
        answer: impl Fn(&str) -> (u16, std::string::String) + Send + 'static,
    ) -> (
        std::string::String,
        std::sync::mpsc::Receiver<std::string::String>,
    ) {
        use std::io::{BufRead, BufReader, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let mut request = std::string::String::new();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                loop {
                    let mut line = std::string::String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                        break;
                    }
                    request.push_str(&line);
                }
                let path = request.split(' ').nth(1).unwrap_or("").to_string();
                let (status, body) = answer(&path);
                // Noted before it is answered: a test reads the requests once its call returns.
                if tx.send(request).is_err() {
                    return;
                }
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
            }
        });
        (url, rx)
    }

    fn spec(url: &str) -> KafkaRegistry {
        KafkaRegistry {
            url: url.into(),
            ..Default::default()
        }
    }

    #[test]
    fn a_schema_is_read_once_by_id_with_the_credential_the_spec_names() {
        let v1 = include_str!("../tests/fixtures/registry/order-v1.avsc").to_string();
        let (url, requests) = serve(move |path| match path {
            "/base/schemas/ids/1" => (200, json!({ "schema": v1 }).to_string()),
            _ => (
                404,
                r#"{"error_code": 40403, "message": "Schema not found"}"#.into(),
            ),
        });
        // The variables are given, not set: other tests read the environment meanwhile.
        let var = |n: &str| (n == "SS_TEST_REGISTRY_TOKEN").then(|| "tok-1\n".to_string());
        let s = KafkaRegistry {
            bearer_env: Some("SS_TEST_REGISTRY_TOKEN".into()),
            ..spec(&format!("{url}/base/"))
        };
        // A credential over plain HTTP only where the run allows it.
        let e = Registry::connect_with(&s, KafkaFormat::Avro, &[], false, &var, None).unwrap_err();
        assert!(e.to_string().contains("plain HTTP"), "{e}");
        let mut reg = Registry::connect_with(&s, KafkaFormat::Avro, &[], true, &var, None).unwrap();
        assert_eq!(reg.decode(Part::Value, V1).unwrap().1["id"], 7);
        assert_eq!(reg.decode(Part::Value, V1).unwrap().1["id"], 7);
        let first = requests.recv().unwrap();
        assert!(
            first.starts_with("GET /base/schemas/ids/1 HTTP/1.1"),
            "{first}"
        );
        assert!(
            first.contains("authorization: Bearer tok-1\r\n")
                || first.contains("Authorization: Bearer tok-1\r\n"),
            "{first}"
        );
        // Read once: the second datum asked nothing of the registry.
        assert!(requests
            .recv_timeout(std::time::Duration::from_millis(200))
            .is_err());
        let e = reg.decode(Part::Value, &[0, 0, 0, 0, 2, 0]).unwrap_err();
        assert!(e.contains("has no schema id 2"), "{e}");
    }

    #[test]
    fn a_registry_that_will_not_answer_says_why() {
        let (url, _requests) = serve(|path| match path {
            "/schemas/ids/1" => (
                401,
                r#"{"error_code": 401, "message": "Unauthorized"}"#.into(),
            ),
            "/schemas/ids/3" => (503, format!("down\r\n\u{1b}[31mfor now{}", "x".repeat(500))),
            _ => (404, "<html>not here</html>".into()),
        });
        let mut reg = Registry::connect(&spec(&url), KafkaFormat::Avro, &[], false).unwrap();
        reg.backoff = [Duration::from_millis(1); 2];
        let e = reg.decode(Part::Value, &[0, 0, 0, 0, 1, 0]).unwrap_err();
        assert!(
            e.contains("answered 401: check the registry's credentials"),
            "{e}"
        );
        assert!(!e.contains("asked"), "a 401 is not asked again: {e}");
        let e = reg.decode(Part::Value, &[0, 0, 0, 0, 2, 0]).unwrap_err();
        assert!(e.contains("without a registry's error"), "{e}");
        // What another server answers is one line, cut short, with no control characters.
        let e = reg.decode(Part::Value, &[0, 0, 0, 0, 3, 0]).unwrap_err();
        assert!(e.contains("answered 503: down   [31mfor now"), "{e}");
        assert!(e.ends_with("(asked 3 times)"), "{e}");
        assert!(!e.chars().any(char::is_control), "{e:?}");
        assert!(e.len() < 400, "{}", e.len());
        // Basic auth: the user named, the password from its variable.
        let var = |n: &str| (n == "SS_TEST_REGISTRY_SECRET").then(|| "s3cret".to_string());
        let basic = KafkaRegistry {
            username: Some("key".into()),
            password_env: Some("SS_TEST_REGISTRY_SECRET".into()),
            ..spec(&url)
        };
        Registry::connect_with(&basic, KafkaFormat::Avro, &[], true, &var, None).unwrap();
        let unset = KafkaRegistry {
            password_env: Some("SS_TEST_REGISTRY_UNSET".into()),
            ..basic.clone()
        };
        let e =
            Registry::connect_with(&unset, KafkaFormat::Avro, &[], true, &var, None).unwrap_err();
        assert!(
            e.to_string()
                .contains("`SS_TEST_REGISTRY_UNSET` is not set"),
            "{e}"
        );
        // Its host is one `--source-hosts` allows.
        let e = Registry::connect(
            &spec(&url),
            KafkaFormat::Avro,
            &["kafka-0:9092".into()],
            false,
        )
        .unwrap_err();
        assert!(e.to_string().contains("127.0.0.1"), "{e}");
        let port = url.rsplit_once(':').unwrap().1;
        Registry::connect(
            &spec(&url),
            KafkaFormat::Avro,
            &["kafka-0:9092".into(), format!("127.0.0.1:{port}")],
            false,
        )
        .unwrap();
        // A CA file that is not one.
        let e = Registry::connect(
            &KafkaRegistry {
                ca_file: Some("/nonexistent/ca.pem".into()),
                ..spec(&url)
            },
            KafkaFormat::Avro,
            &[],
            false,
        )
        .unwrap_err();
        assert!(e.to_string().contains("reading /nonexistent/ca.pem"), "{e}");
        // A file that is not PEM is said so, in words that quote none of it.
        let path = std::env::temp_dir().join(format!("ss-registry-ca-{}.pem", std::process::id()));
        for text in [
            "-----BEGIN hunter2\nAAAA\n-----END CERTIFICATE-----\n",
            "-----BEGIN CERTIFICATE-----\nhunter2!!\n-----END CERTIFICATE-----\n",
        ] {
            std::fs::write(&path, text).unwrap();
            let e = Registry::connect(
                &KafkaRegistry {
                    ca_file: Some(path.display().to_string()),
                    ..spec(&url)
                },
                KafkaFormat::Avro,
                &[],
                false,
            )
            .unwrap_err()
            .to_string();
            assert!(!e.contains("hunter2"), "{e}");
            assert!(
                e.contains("is not PEM") || e.contains("holds no certificate"),
                "{e}"
            );
        }
        std::fs::remove_file(&path).unwrap();
    }

    const ORDER_PROTO: &[u8] = include_bytes!("../tests/fixtures/registry/order-proto.bin");
    const LINE_PROTO: &[u8] = include_bytes!("../tests/fixtures/registry/line-proto.bin");
    const REFUND_PROTO: &[u8] = include_bytes!("../tests/fixtures/registry/refund-proto.bin");

    /// The Protobuf fixtures' registry (`tests/fixtures/registry/write_protobuf.py`): `order.proto`
    /// as id 6, importing `acme/money.proto` by reference (id 5, its subject's version 1), and
    /// `legacy.proto` as id 7.
    fn protobuf_fixtures() -> Registry {
        let money = include_str!("../tests/fixtures/registry/acme/money.proto");
        let order = include_str!("../tests/fixtures/registry/order.proto");
        let legacy = include_str!("../tests/fixtures/registry/legacy.proto");
        let schemas = [
            (5, json!({"schemaType": "PROTOBUF", "schema": money})),
            (
                6,
                json!({
                    "schemaType": "PROTOBUF",
                    "schema": order,
                    "references": [
                        {"name": "acme/money.proto", "subject": "acme/money.proto", "version": 1}
                    ],
                }),
            ),
            (7, json!({"schemaType": "PROTOBUF", "schema": legacy})),
        ];
        let mut reg = Registry::fixed(KafkaFormat::Protobuf, schemas.into_iter().collect());
        reg.answer_with(
            "/subjects/acme%2Fmoney.proto/versions/1",
            json!({"subject": "acme/money.proto", "version": 1, "id": 5,
                   "schemaType": "PROTOBUF", "schema": money}),
        );
        reg
    }

    /// Records Confluent's Python serializer framed, read as Google's own parser reads their
    /// bytes (`protobuf-expected.json`), each with the schema and the message its indexes name.
    #[test]
    fn protobuf_records_a_registrys_serializer_framed_read_as_googles_parser_reads_them() {
        let expected: Value = serde_json::from_str(include_str!(
            "../tests/fixtures/registry/protobuf-expected.json"
        ))
        .unwrap();
        let mut reg = protobuf_fixtures();
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/registry/");
        for (file, want) in expected.as_object().unwrap() {
            let bytes = std::fs::read(format!("{dir}{file}")).unwrap();
            let (n, got) = reg.decode(Part::Value, &bytes).unwrap();
            assert_eq!(got, want["value"], "{file}");
            let (id, path) = &reg.versions[n as usize];
            assert_eq!(u64::from(*id), want["id"].as_u64().unwrap(), "{file}");
            let indexes: Vec<usize> = serde_json::from_value(want["indexes"].clone()).unwrap();
            assert_eq!(path, &indexes, "{file}");
            let Schema::Protobuf(p) = &reg.schemas[id] else {
                panic!("{file}")
            };
            assert_eq!(p.name_at(path), want["message"].as_str(), "{file}");
        }
        // Five records, four messages: the two orders share one.
        assert_eq!(reg.versions.len(), 4);
    }

    #[test]
    fn each_protobuf_message_a_run_reads_declares_its_own_columns() {
        let mut reg = protobuf_fixtures();
        let (order, _) = reg.decode(Part::Value, ORDER_PROTO).unwrap();
        let (line, _) = reg.decode(Part::Value, LINE_PROTO).unwrap();
        let (refund, _) = reg.decode(Part::Value, REFUND_PROTO).unwrap();
        assert_eq!(reg.declared().len(), 3);
        // The line alone: what was sampled says what is declared, not the whole file.
        assert_eq!(
            columns(&reg.declared_by(&[line]), true),
            named(&[
                ("sku", String),
                ("price.currency", String),
                ("price.units", Int64),
                ("price.nanos", Int64),
                ("bins", Json),
            ])
        );
        assert_eq!(
            columns(&reg.declared_by(&[refund]), false),
            named(&[("order_id", Int64), ("amount", Json)])
        );
        assert_eq!(
            columns(&reg.declared_by(&[order]), false),
            named(&[
                ("id", Int64),
                ("sku", String),
                ("qty", Int64),
                ("status", String),
                ("counts", Json),
                ("lines", Json),
                ("placed_at", TimestampTz),
                ("took", String),
                ("note_id", Int64),
                ("extra", Json),
                ("card", String),
                ("voucher", Json),
                ("blob", Binary),
                ("delta", Int64),
                ("ratio", Float64),
                ("weight", Float64),
                ("rush", Bool),
                ("big", Int64),
                ("offset", Int64),
                ("by_bin", Json),
                ("huge", Int64),
            ])
        );
    }

    #[test]
    fn an_avro_schemas_references_define_the_types_it_names() {
        // `shop.Order` names `shop.Address`, which names `shop.Country`. The schema lists
        // Address before Country, as a registry keeps them; each is read before what names it.
        let refer =
            |name: &str, subject: &str| json!({"name": name, "subject": subject, "version": 1});
        let mut reg = Registry::fixed(
            KafkaFormat::Avro,
            [
                (
                    1,
                    json!({"schema": r#"{"type": "record", "name": "shop.Order", "fields": [
                                {"name": "id", "type": "long"},
                                {"name": "ship_to", "type": "Address"}]}"#,
                           "references": [refer("shop.Address", "address"), refer("shop.Country", "country")]}),
                ),
                (
                    2,
                    json!({"schema": r#"{"type": "record", "name": "shop.Gift", "fields": [
                                {"name": "note", "type": "Note"}]}"#,
                           "references": [refer("shop.Note", "note")]}),
                ),
            ]
            .into_iter()
            .collect(),
        );
        reg.answer_with(
            "/subjects/address/versions/1",
            json!({"schema": r#"{"type": "record", "name": "shop.Address", "fields": [
                        {"name": "city", "type": "string"},
                        {"name": "country", "type": "Country"}]}"#,
                   "references": [refer("shop.Country", "country")]}),
        );
        reg.answer_with(
            "/subjects/country/versions/1",
            json!({"schema": r#"{"type": "enum", "name": "shop.Country", "symbols": ["MY", "SG"]}"#}),
        );
        // id 7; ship_to "KL", SG.
        let (_, v) = reg
            .decode(Part::Value, &[0, 0, 0, 0, 1, 14, 4, b'K', b'L', 2])
            .unwrap();
        assert_eq!(
            v,
            json!({"id": 7, "ship_to": {"city": "KL", "country": "SG"}})
        );
        assert_eq!(
            reg.declared(),
            [Declared::Record(vec![
                ("id".into(), Declared::Scalar(Int64)),
                (
                    "ship_to".into(),
                    Declared::Record(vec![
                        ("city".into(), Declared::Scalar(String)),
                        ("country".into(), Declared::Scalar(String)),
                    ])
                ),
            ])]
        );
        // A referenced schema of another type is refused, by the reference that names it.
        reg.answer_with(
            "/subjects/note/versions/1",
            json!({"schemaType": "JSON", "schema": "{\"type\": \"string\"}"}),
        );
        let e = reg.decode(Part::Value, &[0, 0, 0, 0, 2, 0]).unwrap_err();
        assert!(
            e.contains(
                "schema id 2 refers to `shop.Note` in subject `note`, whose version 1 has the \
                 schema type `JSON`, not `AVRO`"
            ),
            "{e}"
        );
    }

    #[test]
    fn a_referenced_schema_is_read_once_and_only_by_schemas_of_its_type() {
        let refer =
            |name: &str, subject: &str| json!({"name": name, "subject": subject, "version": 1});
        let record = |name: &str, fields: Value| {
            json!({"type": "record", "name": name, "fields": fields}).to_string()
        };
        let mut reg = Registry::fixed(
            KafkaFormat::Avro,
            [
                // A diamond: Pair names A and B, each of which names C.
                (
                    1,
                    json!({"schema": record("shop.Pair", json!([{"name": "a", "type": "shop.A"}, {"name": "b", "type": "shop.B"}])),
                           "references": [refer("shop.A", "a"), refer("shop.B", "b")]}),
                ),
                // A cycle: P names Q, which names P. Neither can be read before the other.
                (
                    2,
                    json!({"schema": record("shop.Top", json!([{"name": "p", "type": "shop.P"}])),
                           "references": [refer("shop.P", "p")]}),
                ),
                // A JSON Schema key referring to the Avro schema the values read.
                (
                    3,
                    json!({"schemaType": "JSON", "schema": "{\"$ref\": \"c.json\"}",
                           "references": [refer("c.json", "c")]}),
                ),
            ]
            .into_iter()
            .collect(),
        );
        for (subject, schema, refs) in [
            (
                "a",
                record("shop.A", json!([{"name": "c", "type": "shop.C"}])),
                json!([refer("shop.C", "c")]),
            ),
            (
                "b",
                record("shop.B", json!([{"name": "c", "type": "shop.C"}])),
                json!([refer("shop.C", "c")]),
            ),
            (
                "c",
                json!({"type": "enum", "name": "shop.C", "symbols": ["X", "Y"]}).to_string(),
                json!([]),
            ),
            (
                "p",
                record("shop.P", json!([{"name": "q", "type": "shop.Q"}])),
                json!([refer("shop.Q", "q")]),
            ),
            (
                "q",
                record("shop.Q", json!([{"name": "p", "type": ["null", "shop.P"]}])),
                json!([refer("shop.P", "p")]),
            ),
        ] {
            reg.answer_with(
                &format!("/subjects/{subject}/versions/1"),
                json!({"schema": schema, "references": refs}),
            );
        }
        // C, reached by two paths, is read once and defined once.
        let (_, v) = reg.decode(Part::Value, &[0, 0, 0, 0, 1, 0, 2]).unwrap();
        assert_eq!(v, json!({"a": {"c": "X"}, "b": {"c": "Y"}}));
        // The cycle ends, refused by the type the first read names and none defines yet.
        let e = reg.decode(Part::Value, &[0, 0, 0, 0, 2, 0]).unwrap_err();
        assert!(
            e.contains("the schema it refers to as `shop.Q`: the schema names a type `shop.P` it does not define"),
            "{e}"
        );
        // C, read already for an Avro schema, is no JSON Schema's document.
        let e = reg.decode(Part::Key, &[0, 0, 0, 0, 3, b'1']).unwrap_err();
        assert!(
            e.contains(
                "schema id 3 refers to `c.json` in subject `c`, whose version 1 has the schema \
                 type `AVRO`, not `JSON`"
            ),
            "{e}"
        );
    }

    #[test]
    fn a_schemas_references_are_bounded_in_number_and_in_text() {
        let refer = |i: usize| json!({"name": format!("shop.T{i}"), "subject": format!("t{i}"), "version": 1});
        let mut reg = Registry::fixed(
            KafkaFormat::Avro,
            [
                // One more reference than a schema may have.
                (
                    1,
                    json!({"schema": "\"string\"",
                           "references": (0..=MOST_PROTO_FILES).map(refer).collect::<Vec<_>>()}),
                ),
                // Two references whose text is more than a schema's references may bring.
                (
                    2,
                    json!({"schema": "\"string\"", "references": [refer(0), refer(1)]}),
                ),
            ]
            .into_iter()
            .collect(),
        );
        let e = reg.decode(Part::Value, &[0, 0, 0, 0, 1, 0]).unwrap_err();
        assert!(
            e.contains(&format!(
                "schema id 1: its references bring more than {MOST_PROTO_FILES} schemas"
            )),
            "{e}"
        );
        let big = |i: usize| {
            json!({"type": "enum", "name": format!("shop.T{i}"), "symbols": ["A"],
                   "doc": "x".repeat(MOST_REFERENCED / 2 + 1)})
            .to_string()
        };
        for i in 0..2 {
            reg.answer_with(
                &format!("/subjects/t{i}/versions/1"),
                json!({"schema": big(i)}),
            );
        }
        let e = reg.decode(Part::Value, &[0, 0, 0, 0, 2, 0]).unwrap_err();
        assert!(
            e.contains(&format!(
                "schema id 2: its references bring more than {MOST_REFERENCED} bytes of schemas"
            )),
            "{e}"
        );
    }

    #[test]
    fn a_json_schemas_names_resolve_in_the_document_that_gives_them() {
        let refer =
            |name: &str, subject: &str| json!({"name": name, "subject": subject, "version": 1});
        // Two documents in different directories, each with a `child.json` of its own.
        let order = json!({
            "$id": "https://shop.example/root/order.json",
            "type": "object",
            "properties": {
                "first": {"$ref": "../a/doc.json"},
                "second": {"$ref": "https://shop.example/b/./doc.json"}
            }
        });
        let mut reg = Registry::fixed(
            KafkaFormat::JsonSchema,
            [(
                1,
                json!({"schemaType": "JSON", "schema": order.to_string(),
                       "references": [refer("https://shop.example/a/doc.json", "a"), refer("../b/doc.json", "b")]}),
            )]
            .into_iter()
            .collect(),
        );
        for (subject, schema, refs) in [
            // Its own `$id`: its names resolve against that.
            (
                "a",
                // A draft-07 `$id`, with an empty fragment: still the document `doc.json`, which
                // `self` names.
                json!({"$id": "https://shop.example/a/doc.json#", "type": "object",
                       "properties": {"child": {"$ref": "child.json"}, "grand": {"$ref": "grand.json"},
                                      "self": {"$ref": "doc.json"}}}),
                // `grand.json` is registered by its absolute name: only `a`'s own base resolves
                // it.
                json!([
                    refer("child.json", "a-child"),
                    refer("https://shop.example/a/grand.json", "a-grand")
                ]),
            ),
            // None: against the name it was reached by.
            (
                "b",
                json!({"type": "object", "properties": {"child": {"$ref": "./child.json"}}}),
                json!([refer("child.json", "b-child")]),
            ),
            ("a-child", json!({"type": "integer"}), json!([])),
            ("a-grand", json!({"type": "boolean"}), json!([])),
            (
                "b-child",
                json!({"type": "string", "format": "date"}),
                json!([]),
            ),
        ] {
            reg.answer_with(
                &format!("/subjects/{subject}/versions/1"),
                json!({"schemaType": "JSON", "schema": schema.to_string(), "references": refs}),
            );
        }
        let body = [&[0u8, 0, 0, 0, 1][..], br#"{"first": {"child": 1}}"#].concat();
        reg.decode(Part::Value, &body).unwrap();
        assert_eq!(
            reg.declared(),
            [Declared::Record(vec![
                (
                    "first".into(),
                    Declared::Record(vec![
                        ("child".into(), Declared::Scalar(Int64)),
                        ("grand".into(), Declared::Scalar(Bool)),
                        ("self".into(), Declared::Object),
                    ])
                ),
                (
                    "second".into(),
                    Declared::Record(vec![("child".into(), Declared::Scalar(Date))])
                ),
            ])]
        );
    }

    #[test]
    fn the_first_listed_reference_is_a_name_whichever_spelling_shares_it() {
        // `./child.json` is listed first, and resolves to the name the second gives as written:
        // the name is the first's.
        let schema = json!({"$id": "https://h/x/root.json", "type": "object",
                            "properties": {"p": {"$ref": "https://h/x/child.json"}}});
        let documents = [
            JsonDocument {
                value: json!({"type": "integer"}),
                refs: Vec::new(),
            },
            JsonDocument {
                value: json!({"type": "string"}),
                refs: Vec::new(),
            },
        ];
        let refs = [
            ("./child.json".to_string(), 0),
            ("https://h/x/child.json".to_string(), 1),
        ];
        assert_eq!(
            json_schema_declared(&schema, &refs, &documents),
            Declared::Record(vec![("p".into(), Declared::Scalar(Int64))])
        );
    }

    #[test]
    fn a_name_resolves_against_a_base_as_rfc_3986_says() {
        let base = Some("https://h/x/y.json");
        for (reference, resolved) in [
            ("a.json", "https://h/x/a.json"),
            ("./a.json", "https://h/x/a.json"),
            ("../a.json", "https://h/a.json"),
            ("../../a.json", "https://h/a.json"),
            ("/a.json", "https://h/a.json"),
            ("//g/a.json", "https://g/a.json"),
            ("https://g/p/../a.json", "https://g/a.json"),
            ("b/./c/../a.json", "https://h/x/b/a.json"),
        ] {
            assert_eq!(resolve(base, reference), resolved, "{reference}");
        }
        assert_eq!(resolve(Some("https://h"), "a.json"), "https://h/a.json");
        // With no base, a relative name only loses its dot segments.
        assert_eq!(resolve(None, "./a/../b.json"), "b.json");
        // A `..` removes the segment before it, an empty one too, but never an absolute path's
        // root.
        assert_eq!(remove_dot_segments("a//.."), "a/");
        assert_eq!(remove_dot_segments("/.."), "/");
        assert_eq!(remove_dot_segments("/a/../.."), "/");
        assert_eq!(resolve(None, "b.json"), "b.json");
    }

    #[test]
    fn a_runs_schemas_and_what_they_refer_to_are_bounded() {
        let refer = |name: &str| json!({"name": name, "subject": name, "version": 1});
        let enum_of =
            |name: &str| json!({"type": "enum", "name": name, "symbols": ["A"]}).to_string();
        let mut reg = Registry::fixed(
            KafkaFormat::Avro,
            (1..=3)
                .map(|id| {
                    let name = format!("shop.R{id}");
                    (
                        id,
                        json!({"schema": json!({"type": "record", "name": name, "fields": [{"name": "e", "type": format!("shop.E{id}")}]}).to_string(),
                               "references": [refer(&format!("shop.E{id}"))]}),
                    )
                })
                .collect(),
        );
        for id in 1..=3 {
            let name = format!("shop.E{id}");
            reg.answer_with(
                &format!("/subjects/{name}/versions/1"),
                json!({"schema": enum_of(&name)}),
            );
        }
        // What is kept of the referenced schemas is dropped before a schema is read once it is
        // past its bound; never while one is being read.
        reg.most_cached = 1;
        reg.decode(Part::Value, &[0, 0, 0, 0, 1, 0]).unwrap();
        assert_eq!(reg.referenced.kept.len(), 1);
        reg.decode(Part::Value, &[0, 0, 0, 0, 2, 0]).unwrap();
        let kept: Vec<_> = reg
            .referenced
            .kept
            .keys()
            .map(|(s, _)| s.as_str())
            .collect();
        assert_eq!(kept, ["shop.E2"]);
        // What the run's schemas come to, each one's own text and what it refers to, is bounded:
        // past it, the run fails.
        reg.most_schema_text = reg.schema_text + 1;
        let e = reg.decode(Part::Value, &[0, 0, 0, 0, 3, 0]).unwrap_err();
        assert!(
            e.contains(&format!(
                "schema id 3: the schemas this run read come to more than {} bytes of text",
                reg.most_schema_text
            )),
            "{e}"
        );
        // Those read before are kept, and still read their records.
        reg.decode(Part::Value, &[0, 0, 0, 0, 1, 0]).unwrap();
    }

    #[test]
    fn a_run_is_charged_what_each_schemas_parse_keeps() {
        // A long property name, which the declarations keep, and a long description, which they
        // do not.
        let long = "k".repeat(4096);
        let doc = json!({"type": "object", "properties": {
            "note": {"type": "string", "description": "x".repeat(4096)},
            long.clone(): {"type": "integer"}}})
        .to_string();
        let own = json!({"type": "object", "properties": {"d": {"$ref": "d.json"}}}).to_string();
        let record =
            r#"{"type": "record", "name": "shop.K", "fields": [{"name": "e", "type": "shop.E"}]}"#;
        let enum_e =
            json!({"type": "enum", "name": "shop.E", "symbols": ["A"], "doc": "y".repeat(4096)})
                .to_string();
        let mut reg = Registry::fixed(
            KafkaFormat::JsonSchema,
            [
                (1, json!({"schemaType": "JSON", "schema": own, "references": [{"name": "d.json", "subject": "d", "version": 1}]})),
                (2, json!({"schema": record, "references": [{"name": "shop.E", "subject": "e", "version": 1}]})),
            ]
            .into_iter()
            .collect(),
        );
        reg.answer_with(
            "/subjects/d/versions/1",
            json!({"schemaType": "JSON", "schema": doc}),
        );
        reg.answer_with("/subjects/e/versions/1", json!({"schema": enum_e}));
        // A JSON Schema keeps its declarations, not the documents it read: its own text, and the
        // property names it declares (`d`, `note` and the long one), wherever they came from.
        let body = [&[0u8, 0, 0, 0, 1][..], br#"{"d": {"note": "n"}}"#].concat();
        reg.decode(Part::Value, &body).unwrap();
        let json = own.len() + "d".len() + "note".len() + long.len();
        assert_eq!(reg.schema_text, json);
        // An Avro schema's parse holds a copy of the types it refers to: those too. (Read as a
        // key: a key's schema may be of any type, `check_format` holding values alone.)
        reg.decode(Part::Key, &[0, 0, 0, 0, 2, 0]).unwrap();
        assert_eq!(reg.schema_text, json + record.len() + enum_e.len());
    }

    #[test]
    fn a_json_schemas_refs_read_the_documents_its_references_name() {
        let order = json!({
            "$id": "https://shop.example/schemas/order.json",
            "type": "object",
            "properties": {
                "id": {"type": "integer"},
                // By the reference's name, and by that name resolved against the `$id`.
                "ship_to": {"$ref": "address.json"},
                "bill_to": {"$ref": "https://shop.example/schemas/address.json"},
                "street": {"$ref": "address.json#/$defs/street"},
                // A relative `$ref` to a reference registered by its absolute name.
                "placed": {"$ref": "when.json"},
                "lost": {"$ref": "nowhere.json"}
            }
        });
        let address = json!({
            "type": "object",
            "properties": {
                "city": {"type": "string"},
                // Within the document it is in, not the schema's.
                "at": {"$ref": "#/$defs/when"},
                "next": {"$ref": "address.json"}
            },
            "$defs": {"when": {"type": "string", "format": "date-time"}, "street": {"type": "string"}}
        });
        let mut reg = Registry::fixed(
            KafkaFormat::JsonSchema,
            [(
                1,
                json!({"schemaType": "JSON", "schema": order.to_string(),
                       "references": [
                           {"name": "address.json", "subject": "address", "version": 1},
                           {"name": "https://shop.example/schemas/when.json", "subject": "when", "version": 1}]}),
            )]
            .into_iter()
            .collect(),
        );
        reg.answer_with(
            "/subjects/address/versions/1",
            json!({"schemaType": "JSON", "schema": address.to_string()}),
        );
        reg.answer_with(
            "/subjects/when/versions/1",
            json!({"schemaType": "JSON", "schema": "{\"type\": \"string\", \"format\": \"date-time\"}"}),
        );
        let body = [&[0u8, 0, 0, 0, 1][..], br#"{"id": 1, "street": "Jalan 1"}"#].concat();
        let (_, v) = reg.decode(Part::Value, &body).unwrap();
        assert_eq!(v, json!({"id": 1, "street": "Jalan 1"}));
        let place = Declared::Record(vec![
            ("at".into(), Declared::Scalar(TimestampTz)),
            ("city".into(), Declared::Scalar(String)),
            // The document within itself: an object, as a local `$ref` to its own root is.
            ("next".into(), Declared::Object),
        ]);
        assert_eq!(
            reg.declared(),
            [Declared::Record(vec![
                ("bill_to".into(), place.clone()),
                ("id".into(), Declared::Scalar(Int64)),
                ("lost".into(), Declared::Open),
                ("placed".into(), Declared::Scalar(TimestampTz)),
                ("ship_to".into(), place),
                ("street".into(), Declared::Scalar(String)),
            ])]
        );
    }

    #[test]
    fn a_protobuf_schemas_references_are_read_by_subject_and_version_each_once() {
        let file = |imports: &[&str], message: &str| {
            let imports: std::string::String = imports
                .iter()
                .map(|i| format!("import \"{i}\"; "))
                .collect();
            format!("syntax = \"proto3\"; {imports}message {message}")
        };
        let reference = |name: &str, version: u64| json!({"name": name, "subject": format!("{name}-subject"), "version": version});
        let mut reg = Registry::fixed(
            KafkaFormat::Protobuf,
            [
                (
                    1,
                    json!({"schemaType": "PROTOBUF",
                           "schema": file(&["a.proto", "b.proto"], "Top { A a = 1; B b = 2; }"),
                           "references": [reference("a.proto", 1), reference("b.proto", 2)]}),
                ),
                (
                    2,
                    json!({"schemaType": "PROTOBUF", "schema": file(&["gone.proto"], "M {}"),
                           "references": [reference("gone.proto", 1)]}),
                ),
                (
                    3,
                    json!({"schemaType": "PROTOBUF", "schema": file(&["avro.proto"], "M {}"),
                           "references": [reference("avro.proto", 1)]}),
                ),
                (
                    4,
                    json!({"schemaType": "PROTOBUF", "schema": file(&[], "M {}"),
                           "references": [{"name": "x.proto", "version": 1}]}),
                ),
            ]
            .into_iter()
            .collect(),
        );
        // `a` and `b` import each other's files: each is read once all the same.
        for (name, version, imports, message) in [
            ("a", 1, ["b.proto"], "A { B b = 1; int32 n = 2; }"),
            ("b", 2, ["a.proto"], "B { string s = 1; }"),
        ] {
            reg.answer_with(
                &format!("/subjects/{name}.proto-subject/versions/{version}"),
                json!({"schemaType": "PROTOBUF", "schema": file(&imports, message),
                       "references": [reference(&format!("{}.proto", if name == "a" { "b" } else { "a" }),
                                                if name == "a" { 2 } else { 1 })]}),
            );
        }
        reg.answer_with(
            "/subjects/avro.proto-subject/versions/1",
            json!({"schema": "\"string\""}),
        );
        let body = [0, 0, 0, 0, 1, 0, 0x0a, 2, 0x10, 3, 0x12, 3, 0x0a, 1, b'z'];
        let (_, v) = reg.decode(Part::Value, &body).unwrap();
        assert_eq!(v, json!({"a": {"b": null, "n": 3}, "b": {"s": "z"}}));
        let e = reg.decode(Part::Value, &[0, 0, 0, 0, 2, 0]).unwrap_err();
        assert!(
            e.contains("schema id 2 imports `gone.proto` from version 1 of subject `gone.proto-subject`, which the registry does not have"),
            "{e}"
        );
        let e = reg.decode(Part::Value, &[0, 0, 0, 0, 3, 0]).unwrap_err();
        assert!(
            e.contains("has the schema type `AVRO`, not `PROTOBUF`"),
            "{e}"
        );
        let e = reg.decode(Part::Value, &[0, 0, 0, 0, 4, 0]).unwrap_err();
        assert!(
            e.contains("schema id 4: a reference that is not a name, a subject and a version"),
            "{e}"
        );
        // One in a file it imports names that file.
        reg.answer_with(
            "/schemas/ids/8",
            json!({"schemaType": "PROTOBUF", "schema": file(&["odd.proto"], "M {}"),
                   "references": [reference("odd.proto", 1)]}),
        );
        reg.answer_with(
            "/subjects/odd.proto-subject/versions/1",
            json!({"schemaType": "PROTOBUF", "schema": file(&[], "Odd {}"),
                   "references": [{"name": "y.proto", "subject": "y"}]}),
        );
        let e = reg.decode(Part::Value, &[0, 0, 0, 0, 8, 0]).unwrap_err();
        assert!(
            e.contains(
                "schema id 8: version 1 of subject `odd.proto-subject`: a reference that is not"
            ),
            "{e}"
        );
        // One subject's version imported by two names, the schema's and a file's it imports:
        // each name is the file, read once.
        reg.answer_with(
            "/schemas/ids/5",
            json!({"schemaType": "PROTOBUF",
                   "schema": file(&["w.proto", "m.proto"], "Top { W w = 1; M m = 2; }"),
                   "references": [
                       {"name": "w.proto", "subject": "w", "version": 1},
                       {"name": "m.proto", "subject": "money", "version": 1}]}),
        );
        reg.answer_with(
            "/subjects/w/versions/1",
            json!({"schemaType": "PROTOBUF", "schema": file(&["acme/m.proto"], "W { M m = 1; }"),
                   "references": [{"name": "acme/m.proto", "subject": "money", "version": 1}]}),
        );
        reg.answer_with(
            "/subjects/money/versions/1",
            json!({"schemaType": "PROTOBUF", "schema": file(&[], "M { string s = 1; }")}),
        );
        let body = [0, 0, 0, 0, 5, 0, 0x12, 3, 0x0a, 1, b'z'];
        let (_, v) = reg.decode(Part::Value, &body).unwrap();
        assert_eq!(v, json!({"w": null, "m": {"s": "z"}}));
        // One name given two files: refused, naming both (as found: `v.proto`'s import first).
        // Given one text by two subjects, it is one file.
        for (id, other, text, ok) in [
            (6u8, "money-copy", "M { string s = 1; }", true),
            (7, "money-v2", "M { int64 s = 1; }", false),
        ] {
            reg.answer_with(
                &format!("/schemas/ids/{id}"),
                json!({"schemaType": "PROTOBUF",
                       "schema": file(&["v.proto", "acme/m.proto"], "Top { V v = 1; M m = 2; }"),
                       "references": [
                           {"name": "v.proto", "subject": format!("v-{other}"), "version": 1},
                           {"name": "acme/m.proto", "subject": "money", "version": 1}]}),
            );
            reg.answer_with(
                &format!("/subjects/v-{other}/versions/1"),
                json!({"schemaType": "PROTOBUF", "schema": file(&["acme/m.proto"], "V { M m = 1; }"),
                       "references": [{"name": "acme/m.proto", "subject": other, "version": 1}]}),
            );
            reg.answer_with(
                &format!("/subjects/{other}/versions/1"),
                json!({"schemaType": "PROTOBUF", "schema": file(&[], text)}),
            );
            let got = reg.decode(Part::Value, &[0, 0, 0, 0, id, 0, 0x12, 3, 0x0a, 1, b'z']);
            if ok {
                assert_eq!(got.unwrap().1, json!({"v": null, "m": {"s": "z"}}));
            } else {
                let e = got.unwrap_err();
                assert!(
                    e.contains(
                        "schema id 7: its references give `acme/m.proto` two different files, \
                         version 1 of subject `money-v2` and version 1 of subject `money`"
                    ),
                    "{e}"
                );
            }
        }
        // A value's schema of another format is refused before its references are read.
        let mut avro = Registry::fixed(
            KafkaFormat::Avro,
            [(
                2,
                json!({"schemaType": "PROTOBUF", "schema": file(&["gone.proto"], "M {}"),
                       "references": [reference("gone.proto", 1)]}),
            )]
            .into_iter()
            .collect(),
        );
        let e = avro.decode(Part::Value, &[0, 0, 0, 0, 2, 0]).unwrap_err();
        assert!(
            e.contains("has the schema type `PROTOBUF`, and the spec reads"),
            "{e}"
        );
        assert_eq!(segment("acme/money.proto"), "acme%2Fmoney.proto");
        // A subject of dots alone is no step along the registry's paths.
        assert_eq!(segment(".."), "%2E%2E");
        assert_eq!(segment("."), "%2E");
        assert_eq!(segment("..."), "%2E%2E%2E");
        assert_eq!(segment("a..b"), "a..b");
        assert_eq!(segment("a b:ü"), "a%20b%3A%C3%BC");
    }

    #[test]
    fn a_registry_that_fails_for_now_is_asked_again() {
        // The longest answer this test's registry reads (its schemas are shorter): a body past
        // it is cut short.
        const LIMIT: u64 = 16 << 10;
        let asked = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let order = include_str!("../tests/fixtures/registry/order.proto").to_string();
        let money = include_str!("../tests/fixtures/registry/acme/money.proto").to_string();
        let count = asked.clone();
        let tries = std::sync::Mutex::new(std::collections::HashMap::<_, u32>::new());
        let (url, requests) = serve(move |path| match path {
            // Down twice, then up.
            "/schemas/ids/6" if count.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < 2 => (
                503,
                "{\"error_code\": 50302, \"message\": \"restarting\"}".into(),
            ),
            "/schemas/ids/6" => (
                200,
                json!({"schemaType": "PROTOBUF", "schema": order, "references": [
                    {"name": "acme/money.proto", "subject": "acme/money.proto", "version": 1}
                ]})
                .to_string(),
            ),
            "/subjects/acme%2Fmoney.proto/versions/1" => (
                200,
                json!({"schemaType": "PROTOBUF", "schema": money}).to_string(),
            ),
            // A refusal with more to say than an answer may hold: its status is what counts.
            "/schemas/ids/10" => (503, "x".repeat(LIMIT as usize + 1)),
            // A 404 that says nothing readable is no registry's word that it has not got it.
            "/schemas/ids/14" => (404, "x".repeat(LIMIT as usize + 1)),
            "/schemas/ids/8" => (
                200,
                json!({"schemaType": "PROTOBUF",
                       "schema": "syntax = \"proto3\"; import \"acme/money.proto\"; \
                                  message Wallet { acme.Money cash = 1; }",
                       "references": [
                    {"name": "acme/money.proto", "subject": "acme/money.proto", "version": 1}
                ]})
                .to_string(),
            ),
            "/schemas/ids/12" => (
                200,
                json!({"schemaType": "PROTOBUF",
                       "schema": "syntax = \"proto3\"; import \"a.proto\"; import \"b.proto\"; \
                                  import \"c.proto\"; message R {}",
                       "references": [
                    {"name": "a.proto", "subject": "flaky-a", "version": 1},
                    {"name": "b.proto", "subject": "flaky-b", "version": 1},
                    {"name": "c.proto", "subject": "flaky-c", "version": 1}
                ]})
                .to_string(),
            ),
            // Each up on its third try.
            p if p.starts_with("/subjects/flaky-") => {
                let mut tries = tries.lock().unwrap();
                let n = tries.entry(p.to_string()).or_insert(0);
                *n += 1;
                if *n <= 2 {
                    (
                        503,
                        "{\"error_code\": 50302, \"message\": \"restarting\"}".into(),
                    )
                } else {
                    let file = format!(
                        "syntax = \"proto3\"; package {}; message M {{}}",
                        &p[16..17]
                    );
                    (
                        200,
                        json!({"schemaType": "PROTOBUF", "schema": file}).to_string(),
                    )
                }
            }
            _ => (
                429,
                "{\"error_code\": 429, \"message\": \"slow down\"}".into(),
            ),
        });
        let mut reg = Registry::connect(&spec(&url), KafkaFormat::Protobuf, &[], false).unwrap();
        reg.backoff = [Duration::from_millis(1); 2];
        reg.max_answer = LIMIT;
        let (_, v) = reg.decode(Part::Value, ORDER_PROTO).unwrap();
        assert_eq!(v["sku"], "S-1");
        let paths = || -> Vec<std::string::String> {
            requests
                .try_iter()
                .map(|r| r.split(' ').nth(1).unwrap().to_string())
                .collect()
        };
        assert_eq!(
            paths(),
            [
                "/schemas/ids/6",
                "/schemas/ids/6",
                "/schemas/ids/6",
                "/subjects/acme%2Fmoney.proto/versions/1"
            ]
        );
        // Another schema importing the same file: the run has it already.
        let wallet = [0, 0, 0, 0, 8, 0, 0x0a, 5, 0x0a, 3, b'E', b'U', b'R'];
        let (_, v) = reg.decode(Part::Value, &wallet).unwrap();
        assert_eq!(
            v,
            json!({"cash": {"currency": "EUR", "units": 0, "nanos": 0}})
        );
        assert_eq!(paths(), ["/schemas/ids/8"]);
        // Asked three times, then the last answer fails the run.
        let e = reg.decode(Part::Value, &[0, 0, 0, 0, 9, 0]).unwrap_err();
        assert!(e.contains("answered 429: slow down (asked 3 times)"), "{e}");
        let e = reg.decode(Part::Value, &[0, 0, 0, 0, 10, 0]).unwrap_err();
        assert!(
            e.ends_with("/schemas/ids/10 answered 503 (asked 3 times)"),
            "{e}"
        );
        let e = reg.decode(Part::Value, &[0, 0, 0, 0, 14, 0]).unwrap_err();
        assert!(
            e.ends_with(
                "/schemas/ids/14 answered 404, with a body too long or cut short to say whether \
                 the registry has not got it"
            ),
            "{e}"
        );
        // One schema, with the files it imports, is asked again four times in all, each schema
        // afresh (ids 6, 9 and 10 each were): two files up on their third try spend them, and
        // the third file's first refusal fails the run.
        paths();
        let e = reg.decode(Part::Value, &[0, 0, 0, 0, 12, 0]).unwrap_err();
        assert!(
            e.ends_with(
                "/subjects/flaky-c/versions/1 answered 503: restarting; this schema's reads, \
                 with the files it imports, were asked again 4 times already"
            ),
            "{e}"
        );
        let a = "/subjects/flaky-a/versions/1";
        let b = "/subjects/flaky-b/versions/1";
        assert_eq!(
            paths(),
            [
                "/schemas/ids/12",
                a,
                a,
                a,
                b,
                b,
                b,
                "/subjects/flaky-c/versions/1"
            ]
        );
        // A registry that is not there at all is asked again too.
        let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let gone = format!("http://{}", closed.local_addr().unwrap());
        drop(closed);
        let mut reg = Registry::connect(&spec(&gone), KafkaFormat::Avro, &[], false).unwrap();
        reg.backoff = [Duration::from_millis(1); 2];
        let e = reg.decode(Part::Value, V1).unwrap_err();
        assert!(e.ends_with("(asked 3 times)"), "{e}");
    }

    #[test]
    fn a_schema_whose_reads_take_too_long_fails_the_run() {
        // Here a schema's reads may take half a second (two minutes in a run).
        let half = Duration::from_millis(500);
        let reads = "this schema's reads, with the files it imports,";
        let not_found = || {
            (
                404,
                r#"{"error_code": 40403, "message": "not found"}"#.to_string(),
            )
        };
        // Eight imported files, each answered after 300 ms: 2.4 s of reads. The second is cut
        // short when the schema's time is up (or, on a machine slow enough, is not asked), and
        // the rest are not asked. What the run says and what was asked show it, not a clock.
        let refs: Vec<Value> = (0..8)
            .map(|i| json!({"name": format!("f{i}.proto"), "subject": format!("slow-{i}"), "version": 1}))
            .collect();
        let imports: std::string::String =
            (0..8).map(|i| format!("import \"f{i}.proto\"; ")).collect();
        let root = format!("syntax = \"proto3\"; {imports}message R {{}}");
        let (url, requests) = serve(move |path| match path {
            "/schemas/ids/1" => (
                200,
                json!({"schemaType": "PROTOBUF", "schema": root, "references": refs}).to_string(),
            ),
            p if p.starts_with("/subjects/slow-") => {
                std::thread::sleep(Duration::from_millis(300));
                let file = format!(
                    "syntax = \"proto3\"; package p{}; message M {{}}",
                    &p[15..16]
                );
                (
                    200,
                    json!({"schemaType": "PROTOBUF", "schema": file}).to_string(),
                )
            }
            _ => not_found(),
        });
        let mut reg = Registry::connect(&spec(&url), KafkaFormat::Protobuf, &[], false).unwrap();
        reg.schema_time = half;
        let e = reg.decode(Part::Value, &[0, 0, 0, 0, 1, 0]).unwrap_err();
        assert!(
            e.ends_with(&format!("{reads} have had the 500ms they may take")),
            "{e}"
        );
        // (This registry notes a request once it has answered it, the cut one too.)
        let paths: Vec<std::string::String> =
            std::iter::from_fn(|| requests.recv_timeout(Duration::from_millis(600)).ok())
                .map(|r| r.split(' ').nth(1).unwrap().to_string())
                .collect();
        // A second file's answer comes 600 ms in at the soonest: no third is asked.
        let files: Vec<std::string::String> = (0..paths.len().saturating_sub(1))
            .map(|i| format!("/subjects/slow-{i}/versions/1"))
            .collect();
        assert!(
            (1..=3).contains(&paths.len())
                && paths[0] == "/schemas/ids/1"
                && paths[1..] == files[..],
            "{paths:?}"
        );
        // One read slower than the schema's time is cut short at it, not at its own 30 s: one
        // that waited for it would read the schema.
        let (url, _requests) = serve(move |path| match path {
            "/schemas/ids/2" => {
                std::thread::sleep(Duration::from_secs(2));
                (
                    200,
                    json!({"schema": include_str!("../tests/fixtures/registry/order-v1.avsc")})
                        .to_string(),
                )
            }
            _ => not_found(),
        });
        let mut reg = Registry::connect(&spec(&url), KafkaFormat::Avro, &[], false).unwrap();
        reg.schema_time = half;
        let e = reg.decode(Part::Value, &[0, 0, 0, 0, 2, 0]).unwrap_err();
        assert!(
            e.ends_with(&format!("; {reads} have had the 500ms they may take")),
            "{e}"
        );
        // A refusal is not asked again where the wait would take the schema past its time.
        let (url, requests) = serve(|_| {
            (
                503,
                "{\"error_code\": 50302, \"message\": \"restarting\"}".into(),
            )
        });
        let mut reg = Registry::connect(&spec(&url), KafkaFormat::Avro, &[], false).unwrap();
        reg.schema_time = half;
        reg.backoff = [Duration::from_secs(1); 2];
        let e = reg.decode(Part::Value, V1).unwrap_err();
        assert!(
            e.ends_with(&format!(
                "answered 503: restarting; waiting to ask again would take {reads} past the \
                 500ms they may take"
            )),
            "{e}"
        );
        assert_eq!(requests.try_iter().count(), 1);
        // A schema whose time is up is not asked for at all.
        reg.schema_time = Duration::ZERO;
        let e = reg.decode(Part::Value, V1).unwrap_err();
        assert!(
            e.ends_with(&format!(
                "/schemas/ids/1 was not asked: {reads} have had the 0ns they may take"
            )),
            "{e}"
        );
        assert_eq!(requests.try_iter().count(), 0);
    }

    #[test]
    fn only_a_failure_that_may_pass_is_asked_again() {
        use std::io::{Error, ErrorKind};
        let io = |kind: ErrorKind| ureq::Error::Io(Error::new(kind, "x"));
        // The connection broke off, or its name lookup failed (an error of no kind of its own).
        for kind in [
            ErrorKind::ConnectionRefused,
            ErrorKind::ConnectionReset,
            ErrorKind::ConnectionAborted,
            ErrorKind::BrokenPipe,
            ErrorKind::UnexpectedEof,
            ErrorKind::NotConnected,
            ErrorKind::Other,
        ] {
            assert!(asked_again(&io(kind)), "{kind:?}");
        }
        assert!(asked_again(&ureq::Error::ConnectionFailed));
        assert!(asked_again(&ureq::Error::BodyStalled));
        // A read that took its time, or what would fail the same way again.
        for kind in [
            ErrorKind::TimedOut,
            ErrorKind::PermissionDenied,
            ErrorKind::InvalidInput,
            ErrorKind::InvalidData,
            ErrorKind::Unsupported,
            ErrorKind::OutOfMemory,
        ] {
            assert!(!asked_again(&io(kind)), "{kind:?}");
        }
        assert!(!asked_again(&ureq::Error::Timeout(ureq::Timeout::Global)));
        assert!(!asked_again(&ureq::Error::HostNotFound));
    }

    #[test]
    fn a_refusal_is_its_status_unless_its_body_timed_out() {
        use std::io::{Error, ErrorKind};
        let too_long = || Err(ureq::Error::BodyExceedsLimit(16));
        let timed_out = || Err(ureq::Error::Timeout(ureq::Timeout::Global));
        // A 503 whose body is past the limit is a 503, asked again; a 401 likewise is a 401.
        assert!(matches!(answered(503, too_long()), Ok((503, None))));
        assert!(matches!(answered(401, too_long()), Ok((401, None))));
        // One whose body took its time is that timeout, not asked again.
        for body in [
            timed_out(),
            Err(ureq::Error::Io(Error::new(ErrorKind::TimedOut, "x"))),
        ] {
            let e = answered(503, body).unwrap_err();
            assert!(!asked_again(&e), "{e}");
        }
        // An answer's body it could not read is the failure.
        assert!(answered(200, too_long()).is_err());
        assert!(matches!(
            answered(200, Ok(b"{}".to_vec())),
            Ok((200, Some(_)))
        ));
    }

    #[test]
    fn the_values_a_record_may_decode_to_follow_the_spec() {
        // 3,000 empty messages of a type of 200 fields, 2 bytes each: some 600,000 values from
        // 6,001 bytes, past 64 a byte (384,064) and within 128 (768,128).
        let fields: std::string::String =
            (2..=200).map(|i| format!("int32 f{i} = {i}; ")).collect();
        let schema = format!("syntax = \"proto3\"; message W {{ repeated W ws = 1; {fields}}}");
        let answers: HashMap<u32, Value> =
            HashMap::from([(1, json!({"schemaType": "PROTOBUF", "schema": schema}))]);
        let framed = [&[0, 0, 0, 0, 1, 0][..], &[0x0a, 0].repeat(3_000)].concat();
        let mut reg = Registry::fixed(KafkaFormat::Protobuf, answers.clone());
        let e = reg.decode(Part::Value, &framed).unwrap_err();
        assert!(
            e.contains("more than 384064 values")
                && e.contains("`source.kafka.registry.values_per_byte: 64`"),
            "{e}"
        );
        let mut reg = Registry::fixed(KafkaFormat::Protobuf, answers);
        reg.values_per_byte = 128;
        let (_, v) = reg.decode(Part::Value, &framed).unwrap();
        assert_eq!(v["ws"].as_array().unwrap().len(), 3_000);
        // A registry the spec names takes it from the spec.
        let named = |n: Option<u32>| {
            let s = KafkaRegistry {
                values_per_byte: n,
                ..spec("https://sr.example")
            };
            Registry::connect_with(&s, KafkaFormat::Protobuf, &[], false, &|_| None, None)
                .unwrap()
                .values_per_byte
        };
        assert_eq!((named(None), named(Some(128))), (64, 128));
    }

    #[test]
    fn a_proxy_variable_that_is_no_url_fails_the_run() {
        fn env<'a>(vars: &'a [(&str, &str)]) -> impl Fn(&str) -> Option<std::string::String> + 'a {
            move |n| {
                vars.iter()
                    .find(|(k, _)| *k == n)
                    .map(|(_, v)| v.to_string())
            }
        }
        let check = |vars: &[(&str, &str)]| check_proxy_vars("sr.example", &env(vars));
        // None set, a blank one passed over as ureq passes it, and the first set a URL.
        assert_eq!(check(&[]), Ok(()));
        assert_eq!(
            check(&[
                ("ALL_PROXY", " "),
                ("HTTPS_PROXY", "http://proxy.example:3128")
            ]),
            Ok(())
        );
        assert_eq!(check(&[("https_proxy", "proxy.example:3128")]), Ok(()));
        // The first set is the proxy: one that is no URL fails, naming it and not its value,
        // where ureq would go on to the next, or to none.
        for (vars, name) in [
            (
                &[
                    ("ALL_PROXY", "http://user:secret@proxy example:3128"),
                    ("HTTPS_PROXY", "http://proxy.example:3128"),
                ][..],
                "ALL_PROXY",
            ),
            (
                &[("HTTPS_PROXY", "ftp://proxy.example:21")][..],
                "HTTPS_PROXY",
            ),
            (&[("http_proxy", "http://")][..], "http_proxy"),
        ] {
            let e = check(vars).unwrap_err();
            assert!(
                e.contains(&format!("the variable `{name}` names a proxy")),
                "{e}"
            );
            assert!(!e.contains("secret") && !e.contains("proxy example"), "{e}");
            assert!(
                ureq::Proxy::new(vars[0].1).is_err(),
                "ureq reads {} as a proxy",
                vars[0].1
            );
        }
        // A later one that is no URL is not read, as the first is the proxy.
        assert_eq!(
            check(&[
                ("HTTPS_PROXY", "http://proxy.example:3128"),
                ("HTTP_PROXY", "not a url")
            ]),
            Ok(())
        );
        // A registry on this machine is reached with no proxy: none is read for it.
        let broken = [("ALL_PROXY", "http://proxy example:3128")];
        for host in ["localhost", "LocalHost", "127.0.0.1", "127.8.9.10", "::1"] {
            assert_eq!(check_proxy_vars(host, &env(&broken)), Ok(()), "{host}");
        }
        // Another of its names is not known to be this machine: it goes through the proxy.
        for host in ["sr.localhost.example", "10.0.0.1", "::ffff:10.0.0.1"] {
            assert!(check_proxy_vars(host, &env(&broken)).is_err(), "{host}");
        }
        // A host `NO_PROXY` names is reached directly whatever proxy there is, so none is
        // read for it, by ureq's rules: an exact name (in any case), a suffix, `*`, an IPv6
        // address. `NO_PROXY` is read before `no_proxy`, and a part with a space matches nothing.
        let with = |list: &'static str| [broken[0], ("NO_PROXY", list), ("no_proxy", "sr.example")];
        for (host, list) in [
            ("sr.example", "other.example,SR.example"),
            ("sr.internal.example", ".internal.example"),
            ("sr.internal.example", "*.internal.example"),
            ("sr.example", "*"),
            ("2001:db8::7", "[2001:db8::7]"),
        ] {
            assert_eq!(
                check_proxy_vars(host, &env(&with(list))),
                Ok(()),
                "{host} {list}"
            );
        }
        for (host, list) in [
            ("sr.example", "other.example"),
            ("internal.example", ".internal.example"),
            ("sr.example", "other.example, sr.example"),
            ("sr.example", ""),
        ] {
            assert!(
                check_proxy_vars(host, &env(&with(list))).is_err(),
                "{host} {list}"
            );
        }
        let lower = [broken[0], ("no_proxy", "sr.example")];
        assert_eq!(check_proxy_vars("sr.example", &env(&lower)), Ok(()));
        // As ureq passes over a `NO_PROXY` that is not Unicode, to `no_proxy`.
        let lossy = [broken[0], ("NO_PROXY", "sr.example,\u{FFFD}")];
        assert!(check_proxy_vars("sr.example", &env(&lossy)).is_err());
        // Each as ureq itself decides, with the same lists.
        let ureq_says = |host: &str, list: &str| {
            let p = list
                .split(',')
                .fold(ureq::Proxy::builder(ureq::ProxyProtocol::Http), |b, e| {
                    b.no_proxy(e)
                })
                .build()
                .unwrap();
            let url = format!("https://{host}:8081/schemas/ids/1");
            p.is_no_proxy(&url.parse::<ureq::http::Uri>().unwrap())
        };
        assert!(ureq_says("sr.example", "other.example,SR.example"));
        assert!(!ureq_says("sr.example", "other.example, sr.example"));
        assert!(ureq_says("[2001:db8::7]", "[2001:db8::7]"));
    }

    #[test]
    fn a_registry_on_this_machine_is_reached_without_the_environments_proxy() {
        // The environment names a proxy, whatever this test's environment does.
        let named = ureq::Proxy::new("http://proxy.example:3128").unwrap();
        let agent_proxy = |reg: &Registry| {
            let Reach::Http { agent, .. } = &reg.reach else {
                unreachable!("a registry reached over HTTP")
            };
            agent.config().proxy().cloned()
        };
        let proxy = |url: &str| {
            let reg = Registry::connect_with(
                &spec(url),
                KafkaFormat::Avro,
                &[],
                false,
                &|_| None,
                Some(named.clone()),
            )
            .unwrap();
            agent_proxy(&reg)
        };
        for url in [
            "http://localhost:8081",
            "http://LOCALHOST:8081",
            "http://127.0.0.1:8081",
            "http://127.0.0.2:8081",
            "http://[::1]:8081",
        ] {
            assert_eq!(proxy(url), None, "{url}");
        }
        // Another host's requests go through the proxy the environment names.
        for url in [
            "https://registry.example:8081",
            "http://localhost.example:8081",
            "http://10.0.0.7:8081",
        ] {
            assert_eq!(proxy(url), Some(named.clone()), "{url}");
        }
        // With its `NO_PROXY`: the agent keeps the hosts it names, and connects to them
        // directly (ureq's connector asks `is_no_proxy` of each request's host).
        let except = ureq::Proxy::builder(ureq::ProxyProtocol::Http)
            .host("proxy.example")
            .port(3128)
            .no_proxy("registry.internal")
            .build()
            .unwrap();
        let reg = Registry::connect_with(
            &spec("https://registry.internal:8081"),
            KafkaFormat::Avro,
            &[],
            false,
            &|_| None,
            Some(except),
        )
        .unwrap();
        let p = agent_proxy(&reg).unwrap();
        let uri = |u: &str| u.parse::<ureq::http::Uri>().unwrap();
        assert!(p.is_no_proxy(&uri("https://registry.internal:8081/schemas/ids/1")));
        assert!(!p.is_no_proxy(&uri("https://registry.example:8081/schemas/ids/1")));
        // And `connect` takes it from the environment (`ALL_PROXY`, `HTTPS_PROXY`,
        // `HTTP_PROXY`, with `NO_PROXY`), whatever that holds here: one that is no URL fails
        // it, as it would a run.
        let reg = Registry::connect(
            &spec("https://registry.example:8081"),
            KafkaFormat::Avro,
            &[],
            false,
        );
        let env = |n: &str| std::env::var_os(n).map(|v| v.to_string_lossy().into_owned());
        match check_proxy_vars("registry.example", &env) {
            Ok(()) => assert_eq!(agent_proxy(&reg.unwrap()), ureq::Proxy::try_from_env()),
            Err(m) => assert!(reg.unwrap_err().to_string().contains(&m)),
        }
    }
}
