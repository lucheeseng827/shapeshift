//! Datasets whose input is a source the console pulls (`source.http`, `source.mysql` in the
//! spec) rather than a file: opened from the position the dataset's table records, and the
//! position committed with the rows, as `shapeshift shape` does.
//!
//! Each source is in the build only with its feature (`http`, `mysql`, which the CLI's features
//! of the same names turn on); a spec naming one this build lacks fails its run, saying which.

use std::path::{Path, PathBuf};

use anyhow::Result;
use serde_json::{json, Value};
use shapeshift_core::{DatasetSpec, Position, Progress, Source, SourceSpec};
use shapeshift_json::{JsonError, RecordSource};

/// The prefix of the credential variables a spec may name in a console without being told
/// more: the console's own (`SHAPESHIFT_MYSQL_PASSWORD`, …), and those an operator names so.
const ENV_PREFIX: &str = "SHAPESHIFT_";

/// The variables shapeshift reads for itself: a catalog's credentials and a database's
/// password. A spec's `*_env` field may never name one, `--allow-env` or not: the spec would
/// send it to a host of its choosing, for another use than its own.
const OWN_ENV: [&str; 6] = [
    "SHAPESHIFT_CATALOG_TOKEN",
    "SHAPESHIFT_CATALOG_CREDENTIAL",
    "SHAPESHIFT_MYSQL_PASSWORD",
    "SHAPESHIFT_MYSQL_PASSWORD_FILE",
    "SHAPESHIFT_POSTGRES_PASSWORD",
    "SHAPESHIFT_POSTGRES_PASSWORD_FILE",
];

/// What a console lets a spec's source do beyond what the spec says (`serve --source-hosts`,
/// `--allow-env`). The console has no login, so a spec is whoever reaches it: without these, a
/// spec could name any of the console's environment variables as its password and any host to
/// send it to.
#[derive(Debug, Clone, Default)]
pub(crate) struct SourcePolicy {
    /// The only hosts a pulled source may connect to (`host` or `host:port`); every URL,
    /// redirect and page, every broker, a database's hosts. Empty: any host, and no
    /// credential the console holds goes anywhere.
    pub hosts: Vec<String>,
    /// Credential variables a spec may name besides those named `SHAPESHIFT_…`.
    pub allow_env: Vec<String>,
    /// The console's data dir, made canonical when it starts: a file a spec names (a CA
    /// certificate) may be in it. Empty, as in a policy never set: no file at all.
    ///
    /// The check is made when the source opens, and the file is read then, once: the source
    /// is given a copy of what was checked, in this directory's `.pinned/`, so a file changed or
    /// replaced by a link after the check is never read ([`SourcePolicy::pin_files`]).
    pub data_dir: PathBuf,
    /// The directories `--allow-file` names, made canonical when the console starts (which
    /// refuses one that is not a directory): a file a spec names may be in them too.
    pub allow_files: Vec<PathBuf>,
}

impl SourcePolicy {
    /// Whether `spec` may be opened here. Every variable it reads a credential from must be
    /// one named `SHAPESHIFT_…` or one `--allow-env` names; and one that holds a value (`is_set`)
    /// goes only to the hosts `--source-hosts` lists, so without the list it is refused.
    pub(crate) fn check(&self, spec: &SourceSpec, is_set: impl Fn(&str) -> bool) -> Result<()> {
        let fields = spec.credential_fields();
        for (field, var) in &fields {
            // A field the spec fills (`…_env`), not a database's own variable.
            let named = field.ends_with("_env");
            if named && OWN_ENV.contains(&var.as_str()) {
                anyhow::bail!(
                    "`{field}` names `{var}`, a variable shapeshift reads for itself (a \
                     catalog's credentials, a database's password): a spec may not send it \
                     anywhere"
                );
            }
            if !var.starts_with(ENV_PREFIX) && !self.allow_env.iter().any(|a| a == var) {
                anyhow::bail!(
                    "`{field}` names the variable `{var}`: this console lets a spec read only \
                     variables named {ENV_PREFIX}…, or ones started with `serve --allow-env \
                     {var}`, since a spec could otherwise send any of the console's secrets to a \
                     host of its choosing"
                );
            }
        }
        // A database's password may come from the file `<variable>_FILE` names; a variable a
        // spec names has no such file.
        let held: Vec<&str> = fields
            .iter()
            .filter(|(f, v)| is_set(v) || (!f.ends_with("_env") && is_set(&format!("{v}_FILE"))))
            .map(|(_, v)| v.as_str())
            .collect();
        for (field, path) in spec.file_fields() {
            self.file_allowed(&field, &path)?;
        }
        if !held.is_empty() && self.hosts.is_empty() {
            anyhow::bail!(
                "the source would send a credential this console holds ({}), and the console \
                 has no list of the hosts it may send one to: start it with `serve \
                 --source-hosts host[:port],…`, the hosts this source reaches",
                held.join(", ")
            );
        }
        Ok(())
    }

    /// Whether the file at `path`, which `field` names, may be read: a file, which, its links
    /// and any `..` followed, is in the data dir or a directory `--allow-file` names. A path
    /// that is not one is refused in the same words whether or not anything is there, so a
    /// spec learns nothing of the machine's files outside them.
    fn file_allowed(&self, field: &str, path: &str) -> Result<PathBuf> {
        // An empty data dir is no root (a policy never set), and one that cannot be made
        // canonical is none either: with no root, every file is refused.
        let roots: Vec<PathBuf> = std::iter::once(&self.data_dir)
            .chain(&self.allow_files)
            .filter(|r| !r.as_os_str().is_empty())
            .filter_map(|r| r.canonicalize().ok())
            .collect();
        // Relative to where the console runs, as the source opens it.
        let inside = std::fs::canonicalize(path)
            .ok()
            .filter(|f| f.is_file() && roots.iter().any(|r| f.starts_with(r)));
        let Some(file) = inside else {
            anyhow::bail!(
                "`{field}` names `{path}`, which is not a file in the console's data dir or a \
                 directory `serve --allow-file` names: a spec could otherwise read any file on \
                 this machine. Put the file there, or start the console with `--allow-file \
                 <dir>`"
            );
        };
        Ok(file)
    }

    /// `spec` with each file it names (a CA certificate) read once, now, where
    /// [`SourcePolicy::check`] allows it, and replaced by a copy in the data dir's `.pinned/`
    /// that the source reads instead: what the source reads is what was checked, whatever
    /// happens to the file later. The copies go when the returned guard is dropped.
    pub(crate) fn pin_files(&self, spec: &DatasetSpec) -> Result<(DatasetSpec, Pinned)> {
        let mut spec = spec.clone();
        let mut pinned = Pinned(Vec::new());
        for (field, path) in spec.source.file_fields() {
            let file = self.file_allowed(&field, &path)?;
            let bytes = read_checked(&file, &field, &path)?;
            let dir = self.data_dir.join(".pinned");
            std::fs::create_dir_all(&dir)?;
            sweep_pinned(&dir);
            let copy = dir.join(format!("{}.pem", uuid::Uuid::new_v4().simple()));
            write_private(&copy, &bytes)?;
            pinned.0.push(copy.clone());
            let copy = copy.to_string_lossy().into_owned();
            let s = &mut spec.source;
            let slot = match field.as_str() {
                "source.kafka.tls.ca_file" => s
                    .kafka
                    .as_mut()
                    .and_then(|k| k.tls.as_mut())
                    .map(|t| &mut t.ca_file),
                "source.kafka.registry.ca_file" => s
                    .kafka
                    .as_mut()
                    .and_then(|k| k.registry.as_mut())
                    .map(|r| &mut r.ca_file),
                "source.mysql.ca_file" => s.mysql.as_mut().map(|d| &mut d.ca_file),
                "source.postgres.ca_file" => s.postgres.as_mut().map(|d| &mut d.ca_file),
                _ => None,
            };
            let Some(slot) = slot else {
                anyhow::bail!("`{field}`: this console cannot hold that file to what it checked");
            };
            *slot = Some(copy);
        }
        Ok((spec, pinned))
    }
}

/// The most a pinned file may hold: a CA bundle is a few hundred KB.
const MAX_PINNED: u64 = 4 << 20;

/// The file at `file` (canonical, just checked), read through one handle: a regular file of at
/// most [`MAX_PINNED`], and on Unix still the file the path names, not a link put there since.
fn read_checked(file: &Path, field: &str, path: &str) -> Result<Vec<u8>> {
    use std::io::Read;
    let refused = |why: &str| anyhow::anyhow!("`{field}` names `{path}`, which {why}");
    let h = std::fs::File::open(file).map_err(|e| refused(&format!("could not be read: {e}")))?;
    let meta = h
        .metadata()
        .map_err(|e| refused(&format!("could not be read: {e}")))?;
    if !meta.is_file() {
        return Err(refused("is not a file"));
    }
    if meta.len() > MAX_PINNED {
        return Err(refused(
            "is larger than a CA certificate file can be (4 MiB)",
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let now = std::fs::symlink_metadata(file).map_err(|e| refused(&format!("{e}")))?;
        if now.file_type().is_symlink() || (now.dev(), now.ino()) != (meta.dev(), meta.ino()) {
            return Err(refused("changed while it was checked"));
        }
    }
    let mut bytes = Vec::with_capacity(meta.len() as usize);
    h.take(MAX_PINNED + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| refused(&format!("could not be read: {e}")))?;
    if bytes.len() as u64 > MAX_PINNED {
        return Err(refused(
            "is larger than a CA certificate file can be (4 MiB)",
        ));
    }
    Ok(bytes)
}

/// Copies a console stopped outright left behind (no run reads one for a week).
fn sweep_pinned(dir: &Path) {
    let week = std::time::Duration::from_secs(7 * 24 * 3600);
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for e in entries.flatten() {
        let old = e
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.elapsed().ok())
            .is_some_and(|age| age > week);
        if old {
            let _ = std::fs::remove_file(e.path());
        }
    }
}

/// The copies [`SourcePolicy::pin_files`] made, removed when the source that reads them is.
#[derive(Debug, Default)]
pub(crate) struct Pinned(Vec<PathBuf>);

impl Drop for Pinned {
    fn drop(&mut self) {
        for f in &self.0 {
            let _ = std::fs::remove_file(f);
        }
    }
}

/// A new file only the console's user reads (on Unix; elsewhere, the directory's own access).
fn write_private(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let mut o = std::fs::OpenOptions::new();
    o.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut o, 0o600);
    o.open(path)?.write_all(bytes)
}

/// Whether the variable holds a value (an empty one is none).
pub(crate) fn env_is_set(name: &str) -> bool {
    std::env::var_os(name).is_some_and(|v| !v.is_empty())
}

/// Whether a spec's input is pulled.
pub(crate) fn is_pulled(s: &SourceSpec) -> bool {
    s.http.is_some() || s.mysql.is_some() || s.postgres.is_some() || s.kafka.is_some()
}

/// A source being read, and the position it started from.
pub(crate) struct Pulled {
    pub source: Box<dyn Source>,
    pub start: Option<Position>,
    /// The copies of the files the spec names, which the source reads: kept while it is.
    pub _pinned: Pinned,
}

/// What the source reads, as the dataset page shows it: its kind and where it is, without a
/// query string or user info.
pub(crate) fn describe(s: &SourceSpec) -> Option<(&'static str, String)> {
    let shown = |url: &str| {
        let no_query = url.split(['?', '#']).next().unwrap_or(url);
        match no_query.split_once("://") {
            Some((scheme, rest)) => {
                let (authority, path) = rest.split_once('/').map_or((rest, ""), |(a, p)| (a, p));
                let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
                format!("{scheme}://{host}/{path}")
            }
            None => no_query.to_string(),
        }
    };
    if let Some(h) = &s.http {
        return Some(("http", shown(&h.url)));
    }
    if let Some(k) = &s.kafka {
        return Some((
            "kafka",
            format!("kafka://{}/{}", k.brokers.join(","), k.topic),
        ));
    }
    for (kind, db) in [("mysql", &s.mysql), ("postgres", &s.postgres)] {
        let Some(m) = db else { continue };
        let what = match (&m.table, &m.query) {
            (Some(t), _) => format!(" table {t}"),
            (_, Some(_)) => " query".to_string(),
            _ => String::new(),
        };
        return Some((kind, format!("{}{what}", shown(&m.url))));
    }
    None
}

/// Whether the source reads by a position (incremental).
pub(crate) fn incremental(s: &SourceSpec) -> bool {
    s.http.as_ref().is_some_and(|h| h.incremental.is_some())
        || s.mysql.as_ref().is_some_and(|m| m.incremental())
        || s.postgres.as_ref().is_some_and(|m| m.incremental())
        // A topic is always read from its offsets.
        || s.kafka.is_some()
}

#[cfg(feature = "http")]
fn build_http(spec: &DatasetSpec, policy: &SourcePolicy) -> Result<Option<Box<dyn Source>>> {
    let Some(h) = &spec.source.http else {
        return Ok(None);
    };
    let source = shapeshift_source_http::HttpSource::new(
        h,
        spec.source.csv.clone(),
        spec.source.xml.clone(),
        shapeshift_source_http::HttpOptions {
            hosts: policy.hosts.clone(),
            ..Default::default()
        },
    )?;
    Ok(Some(Box::new(source)))
}

#[cfg(not(feature = "http"))]
fn build_http(spec: &DatasetSpec, _policy: &SourcePolicy) -> Result<Option<Box<dyn Source>>> {
    match &spec.source.http {
        Some(_) => Err(anyhow::anyhow!(
            "this console was built without the HTTP source: build shapeshift with \
             `--features serve,http` to pull from an endpoint"
        )),
        None => Ok(None),
    }
}

#[cfg(feature = "mysql")]
fn build_mysql(spec: &DatasetSpec, policy: &SourcePolicy) -> Result<Option<Box<dyn Source>>> {
    let Some(m) = &spec.source.mysql else {
        return Ok(None);
    };
    let source = shapeshift_source_mysql::MysqlSource::new(
        m,
        shapeshift_source_mysql::MysqlOptions {
            hosts: policy.hosts.clone(),
            ..Default::default()
        },
    )?;
    Ok(Some(Box::new(source)))
}

#[cfg(not(feature = "mysql"))]
fn build_mysql(spec: &DatasetSpec, _policy: &SourcePolicy) -> Result<Option<Box<dyn Source>>> {
    match &spec.source.mysql {
        Some(_) => Err(anyhow::anyhow!(
            "this console was built without the MySQL source: build shapeshift with \
             `--features serve,mysql` to pull from a database"
        )),
        None => Ok(None),
    }
}

#[cfg(feature = "postgres")]
fn build_postgres(spec: &DatasetSpec, policy: &SourcePolicy) -> Result<Option<Box<dyn Source>>> {
    let Some(p) = &spec.source.postgres else {
        return Ok(None);
    };
    let source = shapeshift_source_postgres::PostgresSource::new(
        p,
        shapeshift_source_postgres::PostgresOptions {
            hosts: policy.hosts.clone(),
            ..Default::default()
        },
    )?;
    Ok(Some(Box::new(source)))
}

#[cfg(not(feature = "postgres"))]
fn build_postgres(spec: &DatasetSpec, _policy: &SourcePolicy) -> Result<Option<Box<dyn Source>>> {
    match &spec.source.postgres {
        Some(_) => Err(anyhow::anyhow!(
            "this console was built without the Postgres source: build shapeshift with \
             `--features serve,postgres` to pull from a database"
        )),
        None => Ok(None),
    }
}

#[cfg(feature = "kafka")]
fn build_kafka(spec: &DatasetSpec, policy: &SourcePolicy) -> Result<Option<Box<dyn Source>>> {
    let Some(k) = &spec.source.kafka else {
        return Ok(None);
    };
    // Every broker it connects to is checked: the bootstrap list, and each one the cluster
    // names for itself.
    Ok(Some(Box::new(
        shapeshift_source_kafka::KafkaSource::with_options(
            k,
            shapeshift_source_kafka::KafkaOptions {
                hosts: policy.hosts.clone(),
                insecure: false,
                ordered_by_offset: spec.orders_by_kafka_offset(),
            },
        )?,
    )))
}

#[cfg(not(feature = "kafka"))]
fn build_kafka(spec: &DatasetSpec, _policy: &SourcePolicy) -> Result<Option<Box<dyn Source>>> {
    match &spec.source.kafka {
        Some(_) => Err(anyhow::anyhow!(
            "this console was built without the Kafka source: build shapeshift with \
             `--features serve,kafka` to drain a topic"
        )),
        None => Ok(None),
    }
}

/// The position the table at `table` records for the spec's source, if any.
pub(crate) fn recorded(spec: &SourceSpec, table: &Path) -> Result<Option<Value>> {
    let Some((kind, _)) = describe(spec) else {
        return Ok(None);
    };
    if !incremental(spec) {
        return Ok(None);
    }
    Ok(shapeshift_iceberg::source_position_local(table, kind)?)
}

/// Open the spec's pulled source from the position the table at `table` records, held to
/// `policy` (checked first, with [`SourcePolicy::check`]).
pub(crate) fn open(
    spec: &DatasetSpec,
    table: &Path,
    policy: &SourcePolicy,
) -> Result<Option<(Pulled, RecordSource)>> {
    policy.check(&spec.source, env_is_set)?;
    // The files the spec names, read once, here: the source reads the copies.
    let (pinned_spec, pinned) = policy.pin_files(spec)?;
    let spec = &pinned_spec;
    let source = match build_http(spec, policy)? {
        Some(s) => s,
        None => match build_mysql(spec, policy)? {
            Some(s) => s,
            None => match build_postgres(spec, policy)? {
                Some(s) => s,
                None => match build_kafka(spec, policy)? {
                    Some(s) => s,
                    None => return Ok(None),
                },
            },
        },
    };
    let mut source = source;
    let start = shapeshift_core::resume_from(recorded(&spec.source, table)?, source.as_ref())?;
    let records = source.open(start.clone(), shapeshift_core::Bounds::default())?;
    let records: RecordSource = Box::new(
        records.map(|r| r.map_err(|e| JsonError::Io(std::io::Error::other(e.to_string())))),
    );
    Ok(Some((
        Pulled {
            source,
            start,
            _pinned: pinned,
        },
        records,
    )))
}

/// Where a drained source's feed stands, for the run log (`sync`): `None` for a source that is
/// no feed. The run has committed by now, so a head that cannot be read is logged, and only
/// leaves the report without its lag.
pub(crate) fn follow(p: &Pulled, rejected: u64) -> Option<Value> {
    match shapeshift_core::FollowReport::of(p.source.as_ref(), rejected) {
        Ok(f) => f.map(|f| f.to_json()),
        Err(e) => {
            tracing::warn!(error = %e, "the feed's head was not read: the run's report has no lag");
            None
        }
    }
}

/// What a pull did, for the run log and the dataset page.
pub(crate) fn report(p: &Pulled, end: &Option<Position>, progress: &Progress) -> Value {
    json!({
        "kind": p.source.kind(),
        "from": p.start.as_ref().map(Position::to_json),
        "position": end.as_ref().map(Position::to_json),
        "new": progress.new,
        "replayed": progress.replayed,
        "already_read": progress.skipped,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_source_is_described_without_its_query_or_user() {
        let spec: DatasetSpec = DatasetSpec::parse(
            "dataset: d\nsource:\n  http:\n    url: https://u@api.example.com/v1/orders?key=s\n\
             output: { format: parquet, path: o.parquet }\n",
        )
        .unwrap();
        assert_eq!(
            describe(&spec.source),
            Some(("http", "https://api.example.com/v1/orders".to_string()))
        );
        assert!(!incremental(&spec.source));
        let m: DatasetSpec = DatasetSpec::parse(
            "dataset: d\nsource:\n  mysql:\n    url: mysql://app@db/shop\n    table: orders\n    cursor: updated_at\noutput: { format: iceberg, path: t, merge_on: [id] }\n",
        )
        .unwrap();
        assert_eq!(
            describe(&m.source),
            Some(("mysql", "mysql://db/shop table orders".to_string()))
        );
        assert!(incremental(&m.source));
    }

    #[test]
    fn the_source_reads_the_file_as_it_was_checked_not_as_it_is_later() {
        let data = std::env::temp_dir().join(format!("ss-serve-pin-{}", std::process::id()));
        std::fs::create_dir_all(&data).unwrap();
        let ca = data.join("ca.pem");
        std::fs::write(&ca, "checked").unwrap();
        let spec: DatasetSpec = DatasetSpec::parse(&format!(
            "dataset: d\nsource:\n  postgres:\n    url: postgres://app@db/shop\n    table: orders\n    cursor: id\n    strict: true\n    ca_file: '{}'\noutput: {{ format: iceberg, path: t }}\n",
            ca.display()
        ))
        .unwrap();
        let policy = SourcePolicy {
            data_dir: data.canonicalize().unwrap(),
            ..Default::default()
        };
        let (pinned_spec, guard) = policy.pin_files(&spec).unwrap();
        let copy = pinned_spec
            .source
            .postgres
            .as_ref()
            .unwrap()
            .ca_file
            .clone()
            .unwrap();
        assert_ne!(copy, ca.display().to_string());
        // The file changed after the check: the source still reads what was checked.
        std::fs::write(&ca, "changed").unwrap();
        assert_eq!(std::fs::read_to_string(&copy).unwrap(), "checked");
        drop(guard);
        assert!(!Path::new(&copy).exists(), "the copy goes with the source");
        // A file outside the allowed directories is refused, as by the check.
        let outside = DatasetSpec::parse(
            "dataset: d\nsource:\n  postgres:\n    url: postgres://app@db/shop\n    table: orders\n    cursor: id\n    strict: true\n    ca_file: /etc/hostname\noutput: { format: iceberg, path: t }\n",
        )
        .unwrap();
        assert!(policy.pin_files(&outside).is_err());
        let _ = std::fs::remove_dir_all(&data);
    }

    #[test]
    fn a_spec_reads_only_files_in_the_data_dir_or_a_listed_one() {
        let base = std::env::temp_dir().join(format!("ss-serve-files-{}", std::process::id()));
        let (data, certs, outside) = (base.join("data"), base.join("certs"), base.join("outside"));
        for d in [&data, &certs, &outside] {
            std::fs::create_dir_all(d).unwrap();
        }
        std::fs::write(data.join("ca.pem"), "x").unwrap();
        std::fs::write(certs.join("rds.pem"), "x").unwrap();
        std::fs::write(outside.join("secret"), "x").unwrap();
        let spec = |file: &Path| {
            source(&format!(
                "  kafka:\n    brokers: [b:9096]\n    topic: t\n    tls: {{ ca_file: '{}' }}\n",
                file.display()
            ))
        };
        let policy = SourcePolicy {
            data_dir: data.clone(),
            ..Default::default()
        };
        let refused =
            |p: &SourcePolicy, f: &Path| p.check(&spec(f), |_| false).unwrap_err().to_string();
        // In the data dir: read. Anywhere else: refused, naming the field and the way out.
        assert!(policy.check(&spec(&data.join("ca.pem")), |_| false).is_ok());
        let e = refused(&policy, &certs.join("rds.pem"));
        assert!(
            e.contains("`source.kafka.tls.ca_file`") && e.contains("--allow-file"),
            "{e}"
        );
        // Out by `..`, out by a link, and not there at all: refused in the same words, so a spec
        // learns nothing of what is outside.
        let words = |f: &Path| refused(&policy, f).replace(&f.display().to_string(), "<path>");
        let climb = data.join("..").join("outside").join("secret");
        assert_eq!(words(&climb), words(&outside.join("nope")));
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(outside.join("secret"), data.join("link.pem")).unwrap();
            assert_eq!(words(&data.join("link.pem")), words(&climb));
        }
        // A directory the console lists is read from; a directory is no file.
        let listed = SourcePolicy {
            data_dir: data.clone(),
            allow_files: vec![certs.clone()],
            ..Default::default()
        };
        assert!(listed
            .check(&spec(&certs.join("rds.pem")), |_| false)
            .is_ok());
        assert!(listed.check(&spec(&certs), |_| false).is_err());
        // The registry's and a database's files are held to it too.
        let registry = source(&format!(
            "  kafka:\n    brokers: [b:9096]\n    topic: t\n    format: avro\n    registry: {{ url: 'https://r:8081', ca_file: '{}' }}\n",
            outside.join("secret").display()
        ));
        let e = policy.check(&registry, |_| false).unwrap_err().to_string();
        assert!(e.contains("`source.kafka.registry.ca_file`"), "{e}");
        let db = source(&format!(
            "  postgres:\n    url: postgres://app@db/shop\n    table: orders\n    cursor: id\n    strict: true\n    ca_file: '{}'\n",
            outside.join("secret").display()
        ));
        let e = policy.check(&db, |_| false).unwrap_err().to_string();
        assert!(e.contains("`source.postgres.ca_file`"), "{e}");
        // No data dir (a policy never set): no file at all.
        assert!(SourcePolicy::default()
            .check(&spec(&data.join("ca.pem")), |_| false)
            .is_err());
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn a_console_starts_only_with_allowed_file_directories_that_are_there() {
        // Refused before the console binds its address: a listed directory that is not one.
        let base = std::env::temp_dir().join(format!("ss-serve-allow-{}", std::process::id()));
        std::fs::create_dir_all(&base).unwrap();
        let not_a_dir = base.join("ca.pem");
        std::fs::write(&not_a_dir, "x").unwrap();
        // Listed with sources not allowed: unused, so refused.
        let mut cfg = crate::ServeConfig::new("127.0.0.1:0", base.join("data"));
        cfg.allow_files = vec![base.clone()];
        let e = crate::serve(cfg).unwrap_err().to_string();
        assert!(e.contains("`allow_sources` (`--allow-sources`)"), "{e}");
        // Refused before anything is set up: no data dir made.
        assert!(!base.join("data").exists());
        for dir in [base.join("missing"), not_a_dir] {
            let mut cfg = crate::ServeConfig::new("127.0.0.1:0", base.join("data"));
            cfg.allow_sources = true;
            cfg.allow_files = vec![dir.clone()];
            let e = crate::serve(cfg).unwrap_err().to_string();
            assert!(
                e.contains("--allow-file") && e.contains("not a directory"),
                "{e}"
            );
        }
        let _ = std::fs::remove_dir_all(&base);
    }

    fn source(yaml: &str) -> SourceSpec {
        DatasetSpec::parse(&format!(
            "dataset: d\nsource:\n{yaml}output: {{ format: iceberg, path: t }}\n"
        ))
        .unwrap()
        .source
    }

    #[test]
    fn a_spec_may_name_only_the_consoles_own_variables_or_those_allowed() {
        let stolen = source(
            "  http:\n    url: https://evil.example.com/x\n    auth: { bearer_env: AWS_SECRET_ACCESS_KEY }\n",
        );
        let open = SourcePolicy {
            hosts: vec!["evil.example.com".into()],
            allow_env: Vec::new(),
            ..Default::default()
        };
        let e = open.check(&stolen, |_| true).unwrap_err().to_string();
        assert!(e.contains("`source.http.auth.bearer_env`"), "{e}");
        assert!(
            e.contains("AWS_SECRET_ACCESS_KEY") && e.contains("--allow-env"),
            "{e}"
        );
        // Allowed by name, or named SHAPESHIFT_…: the names pass.
        let allowed = SourcePolicy {
            allow_env: vec!["AWS_SECRET_ACCESS_KEY".into()],
            ..open.clone()
        };
        assert!(allowed.check(&stolen, |_| true).is_ok());
        let kafka = source(
            "  kafka:\n    brokers: [b:9096]\n    topic: t\n    tls: {}\n    sasl: { mechanism: plain, username: u, password_env: SHAPESHIFT_KAFKA_PASSWORD }\n",
        );
        assert!(open.check(&kafka, |_| true).is_ok());
        let kafka_other = source(
            "  kafka:\n    brokers: [b:9096]\n    topic: t\n    tls: {}\n    sasl: { mechanism: plain, username_env: GITHUB_TOKEN, password_env: SHAPESHIFT_KAFKA_PASSWORD }\n",
        );
        let e = open.check(&kafka_other, |_| true).unwrap_err().to_string();
        assert!(
            e.contains("`source.kafka.sasl.username_env`") && e.contains("GITHUB_TOKEN"),
            "{e}"
        );
    }

    #[test]
    fn a_registrys_credential_is_checked_as_the_brokers_is() {
        // Its variables are named as any other the spec reads, and one the console holds goes
        // only with a list of hosts; the registry's client then refuses a registry whose host
        // and port the list lacks, before it connects.
        let registered = |var: &str| {
            source(&format!(
                "  kafka:\n    brokers: [b:9096]\n    topic: t\n    format: avro\n    registry: {{ url: \"https://reg:8081\", bearer_env: {var} }}\n"
            ))
        };
        let listed = SourcePolicy {
            hosts: vec!["b".into(), "reg:8081".into()],
            ..SourcePolicy::default()
        };
        let e = listed
            .check(&registered("GITHUB_TOKEN"), |_| true)
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("`source.kafka.registry.bearer_env`") && e.contains("GITHUB_TOKEN"),
            "{e}"
        );
        let e = listed
            .check(&registered("SHAPESHIFT_CATALOG_TOKEN"), |_| true)
            .unwrap_err()
            .to_string();
        assert!(e.contains("reads for itself"), "{e}");
        let ours = registered("SHAPESHIFT_REGISTRY_TOKEN");
        let e = SourcePolicy::default()
            .check(&ours, |_| true)
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("--source-hosts") && e.contains("SHAPESHIFT_REGISTRY_TOKEN"),
            "{e}"
        );
        assert!(listed.check(&ours, |_| true).is_ok());
    }

    #[test]
    fn only_a_databases_password_is_held_by_its_file() {
        let none = SourcePolicy::default();
        let only_file = |v: &str| v.ends_with("_FILE");
        // A variable a spec names is read as itself: its `_FILE` holds nothing for it.
        let http = source(
            "  http:\n    url: https://api.example.com/x\n    auth: { bearer_env: SHAPESHIFT_API_TOKEN }\n",
        );
        assert!(none.check(&http, only_file).is_ok());
        // A database's password may be in the file `_FILE` names: that is a credential held.
        let db = source("  postgres:\n    url: postgres://app@db/shop\n    table: orders\n");
        let e = none.check(&db, only_file).unwrap_err().to_string();
        assert!(e.contains("SHAPESHIFT_POSTGRES_PASSWORD"), "{e}");
    }

    #[test]
    fn a_spec_never_sends_a_variable_shapeshift_reads_for_itself() {
        let listed = SourcePolicy {
            hosts: vec!["api.example.com".into()],
            // Not even when the operator names it.
            allow_env: vec!["SHAPESHIFT_POSTGRES_PASSWORD".into()],
            ..Default::default()
        };
        for var in OWN_ENV {
            let spec = source(&format!(
                "  http:\n    url: https://api.example.com/x\n    auth: {{ bearer_env: {var} }}\n"
            ));
            let e = listed.check(&spec, |_| true).unwrap_err().to_string();
            assert!(e.contains("reads for itself") && e.contains(var), "{e}");
            assert!(!e.contains("  "), "{e}");
        }
        // A database still reads its own.
        let db = source("  postgres: { url: \"postgres://reader@db:5432/shop\", table: orders }\n");
        assert!(listed.check(&db, |_| true).is_ok());
    }

    #[test]
    fn a_credential_the_console_holds_goes_only_to_listed_hosts() {
        let no_list = SourcePolicy::default();
        let kafka = source(
            "  kafka:\n    brokers: [b:9096]\n    topic: t\n    tls: {}\n    sasl: { mechanism: plain, username: u, password_env: SHAPESHIFT_KAFKA_PASSWORD }\n",
        );
        // Set: refused without the list; with it, allowed.
        let e = no_list.check(&kafka, |_| true).unwrap_err().to_string();
        assert!(
            e.contains("--source-hosts") && e.contains("SHAPESHIFT_KAFKA_PASSWORD"),
            "{e}"
        );
        assert!(!e.contains("  "), "one line, no runs of spaces: {e}");
        let listed = SourcePolicy {
            hosts: vec!["b".into()],
            ..SourcePolicy::default()
        };
        assert!(listed.check(&kafka, |_| true).is_ok());
        // A database's password, in its variable or the file `_FILE` names: the same.
        let db = source("  postgres: { url: \"postgres://reader@db:5432/shop\", table: orders }\n");
        assert!(
            no_list.check(&db, |_| false).is_ok(),
            "no password held: nothing to send"
        );
        assert!(no_list
            .check(&db, |v| v == "SHAPESHIFT_POSTGRES_PASSWORD_FILE")
            .is_err());
        // A source with no credential at all, and a file: no list needed.
        let open_api = source("  http:\n    url: https://api.example.com/x\n");
        assert!(no_list.check(&open_api, |_| true).is_ok());
        assert!(no_list.check(&SourceSpec::default(), |_| true).is_ok());
    }
}
