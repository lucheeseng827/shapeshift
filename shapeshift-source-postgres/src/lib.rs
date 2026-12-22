//! The Postgres source: rows from a query, or from a table by a watermark column.
//!
//! A [`PostgresSource`] reads `source.postgres` (`docs/SPEC.md` §2.8), as the MySQL source reads
//! `source.mysql`, by the same position rules ([`shapeshift_core::Tracker`]). Each run opens one
//! connection and reads in a `REPEATABLE READ`, `READ ONLY` transaction (one snapshot of the
//! database) through a server-side portal, 500 rows a fetch: a thread reads them into a bounded
//! queue, and a run that stops early simply stops fetching, so the rest is never sent.
//!
//! The password comes from `SHAPESHIFT_POSTGRES_PASSWORD`, or the file
//! `SHAPESHIFT_POSTGRES_PASSWORD_FILE` names; TLS is required to any host but this one, unless
//! [`PostgresOptions::insecure`].

mod types;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, RecvTimeoutError, SyncSender};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use postgres::config::{Host, SslMode};
use postgres::{CancelToken, Client, Config, IsolationLevel, NoTls};
use serde_json::{Map, Value};
use shapeshift_core::{
    Bounds, DbKind, Position, PostgresSourceSpec, Progress, Result, ShapeError, Source, Tracker,
    Verdict,
};

/// The environment variable the password comes from (`…_FILE`: a file holding it).
pub const PASSWORD_ENV: &str = "SHAPESHIFT_POSTGRES_PASSWORD";
pub const PASSWORD_FILE_ENV: &str = "SHAPESHIFT_POSTGRES_PASSWORD_FILE";

/// Rows one fetch reads from the portal.
const FETCH_ROWS: i32 = 500;
/// Rows the reader thread may be ahead of the run by.
const QUEUE_ROWS: usize = 1000;
/// How long a receive waits before the run checks its `--max-wait`.
const WAIT_STEP: Duration = Duration::from_millis(250);
/// How often a stopped run's cancel is sent again while its read has not ended, and how many
/// times (two minutes in all).
const CANCEL_STEP: Duration = Duration::from_millis(250);
const CANCEL_TRIES: u32 = 480;

/// What the caller allows beyond the spec.
#[derive(Debug, Clone, Default)]
pub struct PostgresOptions {
    /// Connect to another machine without TLS.
    pub insecure: bool,
    /// The only hosts it may connect to (`host` or `host:port`), checked on the hosts the
    /// driver parsed from the URL, whatever form they took (the CLI's `--source-hosts`).
    /// Empty: no limit.
    pub hosts: Vec<String>,
}

type Outcome = Arc<Mutex<Option<(Option<Position>, Progress)>>>;

/// A database, ready to be read from a position.
pub struct PostgresSource {
    spec: PostgresSourceSpec,
    config: Config,
    tls: bool,
    password: Option<String>,
    outcome: Outcome,
    /// How the names the read uses resolve for this role, asked once: the identity names it,
    /// and the read is bound to it.
    resolved: std::sync::OnceLock<std::result::Result<Resolved, String>>,
}

/// The role's search path as the database resolves it (`current_schemas`), and an unqualified
/// table's schema on it.
#[derive(Clone, Debug)]
struct Resolved {
    path: Vec<String>,
    /// `(schema, table)` for a table named without its schema.
    table: Option<(String, String)>,
    /// The database connected to, and the server's system identifier (`pg_control_system()`,
    /// which a primary and its physical replicas share), where the role may read it.
    database: String,
    system: Option<String>,
}

fn err(e: impl std::fmt::Display) -> ShapeError {
    ShapeError::Source(format!("postgres: {e}"))
}

/// A connection that failed, with its causes: the driver's own message is only its kind
/// ("invalid configuration", "error performing TLS handshake"), and what went wrong is in its
/// source chain. The two a user can fix get a hint: a server that asked for a password no
/// variable gave, and a certificate no trusted CA signed.
fn connect_err(e: &(dyn std::error::Error + 'static), has_password: bool, tls: bool) -> ShapeError {
    let mut msg = e.to_string();
    let mut cause = e.source();
    while let Some(c) = cause {
        let text = c.to_string();
        if !msg.ends_with(&text) {
            msg = format!("{msg}: {text}");
        }
        cause = c.source();
    }
    if !has_password && msg.contains("password missing") {
        msg.push_str(&format!(
            " (the server asked for a password: set {PASSWORD_ENV}, or {PASSWORD_FILE_ENV} to a \
             file holding it)"
        ));
    } else if tls && msg.contains("TLS handshake") {
        msg.push_str(
            " (a server whose certificate a private CA signed needs that CA in \
             `source.postgres.ca_file`)",
        );
    }
    err(msg)
}

fn is_loopback(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// `postgres://host/db` as messages show it: no user, no query.
pub fn display_url(url: &str) -> String {
    let (scheme, rest) = url.split_once("://").unwrap_or(("postgres", url));
    let rest = rest.split('?').next().unwrap_or(rest);
    let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
    let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    format!("{scheme}://{host}/{path}")
}

fn password() -> Result<Option<String>> {
    if let Ok(p) = std::env::var(PASSWORD_ENV) {
        return Ok(Some(p));
    }
    match std::env::var(PASSWORD_FILE_ENV) {
        Ok(path) => {
            let text = std::fs::read_to_string(&path).map_err(|e| {
                ShapeError::Spec(format!(
                    "{PASSWORD_FILE_ENV} names {path}, which cannot be read ({e})"
                ))
            })?;
            Ok(Some(text.trim_end_matches(['\r', '\n']).to_string()))
        }
        Err(_) => Ok(None),
    }
}

/// A name quoted as one identifier, a `"` in it doubled.
fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// A table name (`orders`, `schema.orders`) quoted per part.
fn quote_table(name: &str) -> String {
    name.split('.').map(quote).collect::<Vec<_>>().join(".")
}

/// The query with its `:cursor` as the statement's first parameter (`$1`). Text in a string
/// literal, a quoted name, a comment or a dollar-quoted body is left alone, as are a `::` cast
/// and a longer name (`:cursor_x`).
fn number_cursor(query: &str) -> String {
    let mut out = String::with_capacity(query.len());
    let mut last = 0;
    for m in shapeshift_core::cursor_marks(query, DbKind::Postgres) {
        out.push_str(&query[last..m]);
        out.push_str("$1");
        last = m + ":cursor".len();
    }
    out.push_str(&query[last..]);
    out
}

/// What the reader thread sends.
enum Msg {
    /// The read is set up: the tiebreak it orders by, if any, and how to cancel its fetch.
    Ready(Option<String>, CancelToken),
    Row(Value),
    Done,
    Failed(ShapeError),
}

/// What the reader needs to set the read up.
struct Plan {
    spec: PostgresSourceSpec,
    start: Option<Position>,
    bounds: Bounds,
    resolved: Resolved,
}

impl PostgresSource {
    /// Check the spec and work out the connection: the password from the environment, and
    /// TLS to any host but this one. Nothing connects yet.
    pub fn new(spec: &PostgresSourceSpec, options: PostgresOptions) -> Result<PostgresSource> {
        spec.validate_as(DbKind::Postgres)?;
        let mut config: Config = spec
            .url
            .parse()
            .map_err(|e| ShapeError::Spec(format!("`source.postgres.url` does not parse ({e})")))?;
        let password = password()?;
        if let Some(p) = &password {
            config.password(p);
        }
        // A URL's own `connect_timeout` stands.
        if config.get_connect_timeout().is_none() {
            config.connect_timeout(Duration::from_secs(30));
        }
        config
            .keepalives(true)
            .keepalives_idle(Duration::from_secs(60));
        if config.get_application_name().is_none() {
            config.application_name("shapeshift");
        }
        if !options.hosts.is_empty() {
            // Every host the URL names, with its port (one port for all, or one each).
            let ports = config.get_ports();
            for (i, h) in config.get_hosts().iter().enumerate() {
                let port = ports.get(i).or(ports.first()).copied().unwrap_or(5432);
                match h {
                    Host::Tcp(name) => shapeshift_core::check_source_host(&options.hosts, name, port)?,
                    #[cfg(unix)]
                    Host::Unix(_) => {
                        return Err(ShapeError::Source(
                            "the source names a Unix socket, which a run held to --source-hosts \n                             may not use"
                                .into(),
                        ))
                    }
                }
            }
        }
        let remote = config.get_hosts().iter().any(|h| match h {
            Host::Tcp(name) => !is_loopback(name),
            #[cfg(unix)]
            Host::Unix(_) => false,
        });
        // TLS to another machine (unless insecure), and wherever a CA is named.
        let tls = (remote && !options.insecure) || spec.ca_file.is_some();
        if tls {
            config.ssl_mode(SslMode::Require);
        }
        Ok(PostgresSource {
            spec: spec.clone(),
            config,
            tls,
            password,
            outcome: Arc::new(Mutex::new(None)),
            resolved: std::sync::OnceLock::new(),
        })
    }

    /// How names resolve for this role now: its search path (`search_path` decides) and, for a
    /// table named without its schema, the schema it is found in. The read then runs with that
    /// path and that schema, so the relation it reads is the one the identity names.
    fn resolve(&self) -> std::result::Result<Resolved, String> {
        let mut c = Self::connect(&self.config, self.tls, self.spec.ca_file.as_deref())
            .map_err(|e| self.scrub(e).to_string())?;
        let path: Vec<String> = c
            .query_one("SELECT current_schemas(false)::text[]", &[])
            .map_err(|e| format!("postgres: reading the search path: {e}"))?
            .get(0);
        let table = match &self.spec.table {
            Some(t) if !t.contains('.') => {
                let row = c
                    .query_opt(
                        "SELECT n.nspname::text FROM pg_class c \
                         JOIN pg_namespace n ON n.oid = c.relnamespace \
                         WHERE c.oid = to_regclass($1)",
                        &[&quote(t)],
                    )
                    .map_err(|e| format!("postgres: resolving `{t}`: {e}"))?
                    .ok_or_else(|| {
                        format!(
                            "postgres: no table `{t}` on the role's search path ({}): name its \
                             schema (`schema.{t}`)",
                            path.join(", ")
                        )
                    })?;
                Some((row.get::<_, String>(0), t.clone()))
            }
            _ => None,
        };
        let database: String = c
            .query_one("SELECT current_database()::text", &[])
            .map_err(|e| format!("postgres: reading the database's name: {e}"))?
            .get(0);
        let system = c
            .query_one(
                "SELECT system_identifier::text FROM pg_control_system()",
                &[],
            )
            .ok()
            .map(|r| r.get::<_, String>(0));
        Ok(Resolved {
            path,
            table,
            database,
            system,
        })
    }

    fn resolved(&self) -> &std::result::Result<Resolved, String> {
        self.resolved.get_or_init(|| self.resolve())
    }

    fn scrub(&self, e: ShapeError) -> ShapeError {
        let Some(p) = self.password.as_deref().filter(|p| p.len() >= 4) else {
            return e;
        };
        match e {
            ShapeError::Source(m) => ShapeError::Source(m.replace(p, "***")),
            ShapeError::Spec(m) => ShapeError::Spec(m.replace(p, "***")),
            other => other,
        }
    }

    fn connect(config: &Config, tls: bool, ca_file: Option<&str>) -> Result<Client> {
        let connected = if tls {
            config.connect(Self::tls_connector(ca_file)?)
        } else {
            config.connect(NoTls)
        };
        connected.map_err(|e| connect_err(&e, config.get_password().is_some(), tls))
    }

    fn tls_connector(ca_file: Option<&str>) -> Result<tokio_postgres_rustls::MakeRustlsConnect> {
        let mut roots = rustls::RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        if let Some(path) = ca_file {
            let file = std::fs::File::open(path)
                .map_err(|e| ShapeError::Spec(format!("`source.postgres.ca_file` {path}: {e}")))?;
            for cert in rustls_pemfile::certs(&mut std::io::BufReader::new(file)) {
                // A fault in the PEM (`InvalidData`) not in the parser's words, which can quote
                // a line of the file; a read that failed (a directory, say) in the system's.
                let cert = cert.map_err(|e| {
                    if e.kind() == std::io::ErrorKind::InvalidData {
                        ShapeError::Spec(format!(
                            "`source.postgres.ca_file` {path}: not PEM certificates"
                        ))
                    } else {
                        ShapeError::Spec(format!("`source.postgres.ca_file` {path}: {e}"))
                    }
                })?;
                roots.add(cert).map_err(|e| {
                    ShapeError::Spec(format!("`source.postgres.ca_file` {path}: {e}"))
                })?;
            }
        }
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let tls_config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(err)?
            .with_root_certificates(roots)
            .with_no_client_auth();
        Ok(tokio_postgres_rustls::MakeRustlsConnect::new(tls_config))
    }

    /// The reader: connect, set the read up, report it, then send the rows a fetch at a time.
    fn read(
        config: Config,
        tls: bool,
        plan: Plan,
        tx: SyncSender<Msg>,
        done: Arc<AtomicBool>,
        stop: Arc<AtomicBool>,
    ) {
        // However the read ends, there is nothing left to cancel.
        struct Done(Arc<AtomicBool>);
        impl Drop for Done {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let _done = Done(done);
        let send_failure = |tx: &SyncSender<Msg>, e: ShapeError| {
            let _ = tx.send(Msg::Failed(e));
        };
        let mut client = match Self::connect(&config, tls, plan.spec.ca_file.as_deref()) {
            Ok(c) => c,
            Err(e) => return send_failure(&tx, e),
        };
        let token = client.cancel_token();
        let run = (|| -> Result<bool> {
            let mut t = client
                .build_transaction()
                .isolation_level(IsolationLevel::RepeatableRead)
                .read_only(true)
                .start()
                .map_err(err)?;
            t.batch_execute("SET LOCAL TIME ZONE 'UTC'").map_err(err)?;
            // The path the identity was resolved under, so a query's names (and the types and
            // functions it uses) resolve as they did then.
            let path = if plan.resolved.path.is_empty() {
                "''".to_string()
            } else {
                plan.resolved
                    .path
                    .iter()
                    .map(|s| quote(s))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            t.batch_execute(&format!("SET LOCAL search_path TO {path}"))
                .map_err(err)?;
            let spec = &plan.spec;
            // A statement the server refused, and what it was for.
            let unprepared = |e: &postgres::Error, what: &str| {
                ShapeError::Source(format!("postgres: {what}: {e}"))
            };
            // Under `horizon`, what waits past it, read in the run's snapshot.
            let mut waiting: Option<Horizon> = None;
            // A table named without its schema is read in the schema it resolved to.
            let table_sql = |table: &str| match &plan.resolved.table {
                Some((schema, t)) => format!("{}.{}", quote(schema), quote(t)),
                None => quote_table(table),
            };
            // The statement, the tiebreak it orders by, and its parameters as JSON.
            let (sql, tiebreak, bound): (String, Option<String>, Vec<Value>) = match (
                &spec.query,
                &spec.table,
            ) {
                (Some(q), _) => {
                    let mut bound = Vec::new();
                    if spec.incremental() {
                        let rules = spec.rules(spec.tiebreak.is_some())?;
                        let tr = Tracker::new(rules, plan.bounds.clone(), plan.start.clone())?;
                        bound.push(match (tr.lower_bound(), &spec.start) {
                            (Some((v, _)), _) => v,
                            (None, Some(s)) => Value::String(s.clone()),
                            (None, None) => {
                                return Err(ShapeError::Spec(
                                    "a query's first run binds `:cursor` to \
                                         `source.postgres.start` (the lowest value to read, like \
                                         `1970-01-01` or `0`), and none is set"
                                        .into(),
                                ))
                            }
                        });
                    }
                    (number_cursor(q), spec.tiebreak.clone(), bound)
                }
                (None, Some(table)) => {
                    let pk: Vec<String> = t
                        .query(
                            "SELECT a.attname::text FROM pg_index i JOIN pg_attribute a \
                                 ON a.attrelid = i.indrelid \
                                 AND a.attnum = ANY((i.indkey::int2[])[0:i.indnkeyatts - 1]) \
                                 WHERE i.indrelid = $1::text::regclass AND i.indisprimary \
                                 ORDER BY array_position(i.indkey::int2[], a.attnum)",
                            &[&table_sql(table)],
                        )
                        .map_err(err)?
                        .iter()
                        .map(|r| r.get(0))
                        .collect();
                    let probe = t
                        .prepare(&format!("SELECT * FROM {} LIMIT 0", table_sql(table)))
                        .map_err(err)?;
                    // A one-column key MySQL or Postgres orders as the rules compare it is
                    // the tiebreak; a text or composite key only orders the rows.
                    let key = (pk.len() == 1)
                        .then(|| pk[0].clone())
                        .filter(|k| {
                            probe
                                .columns()
                                .iter()
                                .any(|c| c.name() == k && types::orderable(c.type_(), true))
                        })
                        .filter(|k| Some(k) != spec.cursor.as_ref() && !spec.strict);
                    match &spec.cursor {
                        None => {
                            let order = if pk.is_empty() {
                                String::new()
                            } else {
                                format!(
                                    " ORDER BY {}",
                                    pk.iter().map(|c| quote(c)).collect::<Vec<_>>().join(", ")
                                )
                            };
                            (
                                format!("SELECT * FROM {}{order}", table_sql(table)),
                                None,
                                Vec::new(),
                            )
                        }
                        Some(cursor) => {
                            let rules = spec.rules(key.is_some())?;
                            let tr = Tracker::new(rules, plan.bounds.clone(), plan.start.clone())?;
                            let w = quote(cursor);
                            let mut bound = Vec::new();
                            let cond = match (&plan.start, &key, tr.lower_bound(), &spec.start) {
                                (Some(Position::Inside(v, k)), Some(kc), lower, _) => {
                                    let k_col = quote(kc);
                                    match lower.filter(|_| spec.lookback.is_some() && !spec.strict)
                                    {
                                        // From the lookback's cutoff, but not what the
                                        // saved key already covers.
                                        Some((c, _)) => {
                                            bound.push(c);
                                            bound.push(v.clone());
                                            bound.push(k.clone());
                                            format!(" AND {w} >= $1 AND NOT ({w} = $2 AND {k_col} <= $3)")
                                        }
                                        None => {
                                            bound.push(v.clone());
                                            bound.push(k.clone());
                                            format!(
                                                " AND ({w} > $1 OR ({w} = $1 AND {k_col} > $2))"
                                            )
                                        }
                                    }
                                }
                                (_, _, Some((v, exclusive)), _) => {
                                    bound.push(v);
                                    format!(" AND {w} {} $1", if exclusive { ">" } else { ">=" })
                                }
                                (None, _, None, Some(s)) => {
                                    bound.push(Value::String(s.clone()));
                                    format!(" AND {w} >= $1")
                                }
                                _ => String::new(),
                            };
                            // A table of changes read to its settled horizon: only rows whose
                            // transaction is below the oldest still running in this read's
                            // snapshot, every one of which has ended, so none can appear behind
                            // the position later. Within one transaction, by its key.
                            let horizon = if spec.horizon {
                                // Before the column's type: on an older server no column can
                                // be an `xid8`, and that refusal would not say why.
                                let row = t
                                    .query_one(
                                        "SELECT current_setting('server_version_num')::int, \
                                         current_setting('server_version')",
                                        &[],
                                    )
                                    .map_err(err)?;
                                let (version, named): (i32, String) = (row.get(0), row.get(1));
                                if version < 130_000 {
                                    return Err(ShapeError::Source(format!(
                                        "`source.postgres.horizon` needs Postgres 13 or later \
                                         (`xid8` and `pg_current_snapshot()`), and the server is \
                                         version {named}"
                                    )));
                                }
                                let ty = probe
                                    .columns()
                                    .iter()
                                    .find(|c| c.name() == cursor)
                                    .map(|c| c.type_().clone());
                                let wanted = format!(
                                    "`source.postgres.horizon` reads by each row's transaction \
                                     id, an `xid8` (`{cursor} xid8 not null default \
                                     pg_current_xact_id()`)"
                                );
                                match ty {
                                    None => {
                                        return Err(ShapeError::Source(format!(
                                            "{wanted}: `{table}` has no column `{cursor}` \
                                             (`source.postgres.cursor`)"
                                        )))
                                    }
                                    Some(t) if t != postgres::types::Type::XID8 => {
                                        return Err(ShapeError::Source(format!(
                                            "{wanted}: `{cursor}` (`source.postgres.cursor`) is \
                                             of type {}",
                                            t.name()
                                        )))
                                    }
                                    Some(_) => {}
                                }
                                if key.is_none() {
                                    return Err(ShapeError::Source(format!(
                                        "`source.postgres.horizon` orders the rows of one \
                                         transaction by the table's primary key: `{table}` needs \
                                         a one-column integer primary key (its `seq`, \
                                         `generated always as identity`), and has {}",
                                        if pk.is_empty() {
                                            "none".to_string()
                                        } else {
                                            format!("({})", pk.join(", "))
                                        }
                                    )));
                                }
                                // Without an index that starts with the transaction id, a run reads
                                // the whole table twice: what is below the horizon, and the count
                                // of what waits past it. Said once a run, in its log.
                                let indexed: bool = t
                                    .query_one(
                                        "SELECT EXISTS (SELECT 1 FROM pg_index i JOIN pg_attribute \
                                         a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0] \
                                         WHERE i.indrelid = $1::text::regclass AND i.indisvalid \
                                         AND i.indpred IS NULL AND a.attname::text = $2)",
                                        &[&table_sql(table), cursor],
                                    )
                                    .map_err(err)?
                                    .get(0);
                                if !indexed {
                                    tracing::warn!(
                                        "{table}: no index starts with `{cursor}`, so each run \
                                         reads the whole table, to find what is below the settled \
                                         horizon and to count what waits past it: index it on \
                                         `({cursor}, {})`",
                                        key.as_deref().unwrap_or_default()
                                    );
                                }
                                // The horizon, and what waits past it, for the run's log: a run
                                // that reads nothing while changes wait is held back, not caught
                                // up. The read's transaction is REPEATABLE READ, so this and the
                                // read below see one snapshot, and one horizon. The count stops
                                // past WAITING_COUNTED: it is only for the log.
                                let row = t
                                    .query_one(
                                        &format!(
                                            "SELECT pg_snapshot_xmin(pg_current_snapshot())::text, \
                                             (SELECT count(*) FROM (SELECT 1 FROM {} WHERE {w} >= \
                                             pg_snapshot_xmin(pg_current_snapshot()) LIMIT {}) \
                                             AS past)",
                                            table_sql(table),
                                            WAITING_COUNTED + 1
                                        ),
                                        &[],
                                    )
                                    .map_err(|e| unprepared(&e, "reading the horizon"))?;
                                let h = Horizon {
                                    table: table.clone(),
                                    xmin: row.get(0),
                                    waiting: row.get(1),
                                };
                                horizon_guard(table, plan.start.as_ref(), &h.xmin)?;
                                waiting = Some(h);
                                format!(" AND {w} < pg_snapshot_xmin(pg_current_snapshot())")
                            } else {
                                String::new()
                            };
                            let mut order = vec![w.clone()];
                            order.extend(pk.iter().filter(|c| *c != cursor).map(|c| quote(c)));
                            (
                                format!(
                                    "SELECT * FROM {} WHERE {w} IS NOT NULL{cond}{horizon} ORDER \
                                     BY {}",
                                    table_sql(table),
                                    order.join(", ")
                                ),
                                key,
                                bound,
                            )
                        }
                    }
                }
                (None, None) => unreachable!("validated: a query or a table"),
            };
            let stmt = t
                .prepare(&sql)
                .map_err(|e| unprepared(&e, "preparing the read"))?;
            if let Some(h) = &waiting {
                h.note();
            }
            let cols: Vec<(String, postgres::types::Type)> = stmt
                .columns()
                .iter()
                .map(|c| (c.name().to_string(), c.type_().clone()))
                .collect();
            for (name, ty) in &cols {
                types::check(name, ty)?;
            }
            let mut seen = std::collections::HashSet::new();
            if let Some((dup, _)) = cols.iter().find(|(n, _)| !seen.insert(n.clone())) {
                return Err(ShapeError::Source(format!(
                    "the read returns two columns named `{dup}`: alias one in the query"
                )));
            }
            for (what, col) in [
                ("cursor", spec.cursor.as_ref()),
                ("tiebreak", tiebreak.as_ref()),
            ] {
                if let Some(c) = col {
                    let Some((_, ty)) = cols.iter().find(|(n, _)| n == c) else {
                        return Err(ShapeError::Source(format!(
                            "the read returns no column `{c}` (`source.postgres.{what}`)"
                        )));
                    };
                    // A transaction id orders rows as their transactions began, not as they
                    // committed: only the horizon reads it without skipping a late commit.
                    if what == "cursor" && *ty == postgres::types::Type::XID8 && !spec.horizon {
                        return Err(ShapeError::Source(format!(
                            "`{c}` (`source.postgres.cursor`) is a transaction id (`xid8`): a \
                             plain cursor on it skips a transaction that commits after a later \
                             one was read. Read it to its settled horizon \
                             (`source.postgres.horizon: true`)"
                        )));
                    }
                    if !types::orderable(ty, what == "tiebreak") {
                        return Err(ShapeError::Source(format!(
                            "`{c}` (`source.postgres.{what}`) is of type {}, which Postgres does \
                             not order as the position compares it: a {what} is an integer or a \
                             date, timestamp or timestamptz{} (text sorts by its collation, a \
                             numeric arrives as text)",
                            ty.name(),
                            if what == "cursor" {
                                ", or a float"
                            } else {
                                ", or a uuid"
                            }
                        )));
                    }
                }
            }
            let params: Vec<Box<dyn postgres::types::ToSql + Sync + Send>> = stmt
                .params()
                .iter()
                .zip(&bound)
                .map(|(ty, v)| types::param_of(ty, v))
                .collect::<Result<_>>()?;
            let refs: Vec<&(dyn postgres::types::ToSql + Sync)> = params
                .iter()
                .map(|p| p.as_ref() as &(dyn postgres::types::ToSql + Sync))
                .collect();
            let portal = t.bind(&stmt, &refs).map_err(err)?;
            if tx.send(Msg::Ready(tiebreak, token)).is_err() {
                return Ok(false);
            }
            let mut read = 0u64;
            loop {
                // A run that has stopped starts no fetch; one already under way is cancelled.
                if stop.load(Ordering::SeqCst) {
                    return Ok(false);
                }
                let rows = t.query_portal(&portal, FETCH_ROWS).map_err(err)?;
                let last = rows.len() < FETCH_ROWS as usize;
                for row in &rows {
                    let mut rec = Map::with_capacity(cols.len());
                    for (i, (name, ty)) in cols.iter().enumerate() {
                        rec.insert(name.clone(), types::json_of(row, i, name, ty)?);
                    }
                    if tx.send(Msg::Row(Value::Object(rec))).is_err() {
                        return Ok(false); // the run stopped reading: fetch no more
                    }
                    read += 1;
                }
                if last {
                    break;
                }
            }
            if let Some(h) = waiting.filter(|h| read == 0 && h.waiting > 0) {
                h.held_back();
            }
            drop(portal);
            t.commit().map_err(err)?;
            Ok(true)
        })();
        match run {
            Ok(true) => {
                let _ = tx.send(Msg::Done);
            }
            Ok(false) => {}
            Err(e) => send_failure(&tx, e),
        }
    }
}

/// A run under `horizon` starts from a position below the server's settled horizon, `xmin`:
/// every row a run read was below its own, and no later snapshot's is lower, so a position at
/// or past it was read under other transaction ids. It guards against changes never read, so
/// what it cannot compare stops the run.
fn horizon_guard(table: &str, start: Option<&Position>, xmin: &str) -> Result<()> {
    let xmin: u64 = xmin.parse().map_err(|_| {
        ShapeError::Source(format!(
            "postgres: the settled horizon read as {xmin:?}, which is not a transaction id"
        ))
    })?;
    let Some(Position::At(v) | Position::Inside(v, _)) = start else {
        return Ok(());
    };
    let Some(at) = v.as_u64() else {
        return Err(ShapeError::Source(format!(
            "`{table}`'s position is {v}, which is not a transaction id: a table read under \
             `horizon` records one, so it was read otherwise. Read it into a new table"
        )));
    };
    if at >= xmin {
        return Err(ShapeError::Source(format!(
            "`{table}`'s position is transaction {at}, at or past the server's settled horizon, \
             transaction {xmin}, which no position read under `horizon` can be: the server's \
             transaction ids are not those it was read under (the database restored from a dump, \
             or moved to a new server, a promoted logical replica), or the table was read without \
             `horizon`. Its changes since would sort below the position and never be read: read \
             it into a new table"
        )));
    }
    Ok(())
}

/// How many changes waiting past the horizon a read counts, at most (for its log).
const WAITING_COUNTED: i64 = 10_000;

/// A read to the settled horizon, as its snapshot saw it: the horizon (the oldest transaction
/// still open that holds a transaction id) and how many of the table's committed changes wait
/// at or past it, counted up to just past [`WAITING_COUNTED`].
struct Horizon {
    table: String,
    xmin: String,
    waiting: i64,
}

impl Horizon {
    fn waiting(&self) -> String {
        if self.waiting > WAITING_COUNTED {
            format!("more than {WAITING_COUNTED}")
        } else {
            self.waiting.to_string()
        }
    }

    /// Where the read stops, and what waits there.
    fn note(&self) {
        tracing::info!(
            "{}: read to the settled horizon, transaction {}; {} change(s) wait at or past it",
            self.table,
            self.xmin,
            self.waiting()
        );
    }

    /// A read that took nothing while changes wait: held back, not caught up.
    fn held_back(&self) {
        tracing::warn!(
            "{table}: nothing read, while {n} change(s) wait at or past the settled horizon: \
             transaction {x}, the oldest still open on the server that holds a transaction id (it \
             has written, to any table of any database, or it is prepared), holds back every \
             read until it ends. If it stays so, find it: `select pid, state, xact_start from \
             pg_stat_activity where backend_xid = '{x}'::xid8::xid`, or, prepared and never \
             committed or rolled back, `select * from pg_prepared_xacts where transaction = \
             '{x}'::xid8::xid`",
            table = self.table,
            n = self.waiting(),
            x = self.xmin
        );
    }
}

/// A table's primary key as a seed's position is of it: its columns in key order, and each one's
/// type and collation, which together decide how a position compares.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeedKey {
    pub columns: Vec<String>,
    /// Each column's type, with ` COLLATE <collation>` for a collatable one
    /// (`text COLLATE pg_catalog."C"`).
    pub types: Vec<String>,
}

impl SeedKey {
    fn described(&self) -> String {
        self.columns
            .iter()
            .zip(&self.types)
            .map(|(c, t)| format!("{c} {t}"))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

/// One step's chunk of a table's seed ([`PostgresSource::seed_chunk`]).
#[derive(Debug, Clone, PartialEq)]
pub struct SeedChunk {
    /// The rows, as the source reads any row.
    pub rows: Vec<Value>,
    /// The table's primary key: its columns in key order, and how each compares.
    pub key: SeedKey,
    /// The last row's key, each column as Postgres writes it as text: where the next chunk
    /// starts. `None` when the chunk is empty.
    pub last: Option<Vec<String>>,
    /// The chunk was short of what was asked: the table held no row past it when read.
    pub done: bool,
    /// Each row's key, as `last` is written: `keys[i]` is `rows[i]`'s.
    pub keys: Vec<Vec<String>>,
    /// The server's WAL position just after the rows were read (on a standby, what it had
    /// replayed), as the integer Debezium's `source.lsn` is: every change the rows reflect was
    /// committed before it. `None` where the role could not read it.
    pub head_lsn: Option<u64>,
}

/// Which rows a read of the seed's table takes.
enum Select<'a> {
    /// At most `chunk` rows after `after`, in key order (the seed's chunk); with no `after`, from
    /// `from` on (that key included), and in either case before `to` (that key not).
    After {
        after: Option<&'a [String]>,
        from: Option<&'a [String]>,
        to: Option<&'a [String]>,
        chunk: u64,
    },
    /// The rows of these keys, each as `SeedChunk::keys` writes one.
    Keys(&'a [Vec<String>]),
}

/// The table a seed reads, as the table it seeds records it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeedIdentity {
    /// The server's system identifier, where the role could read it.
    pub system: Option<String>,
    pub database: String,
    /// Schema-qualified, as the seed resolved it.
    pub table: String,
}

impl SeedIdentity {
    pub fn to_json(&self) -> Value {
        serde_json::json!({ "system": self.system, "database": self.database, "table": self.table })
    }

    pub fn from_json(v: &Value) -> Option<SeedIdentity> {
        Some(SeedIdentity {
            system: v["system"].as_str().map(str::to_string),
            database: v["database"].as_str()?.to_string(),
            table: v["table"].as_str()?.to_string(),
        })
    }

    /// A seed of `other` reads on from where one of `self` stopped: the same table of the same
    /// database, on the same server where both know theirs.
    pub fn same_table(&self, other: &SeedIdentity) -> bool {
        self.database == other.database
            && self.table == other.table
            && match (&self.system, &other.system) {
                (Some(a), Some(b)) => a == b,
                _ => true,
            }
    }
}

impl std::fmt::Display for SeedIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "`{}` of database `{}`", self.table, self.database)?;
        if let Some(s) = &self.system {
            write!(f, " (server {s})")?;
        }
        Ok(())
    }
}

/// Where a ranged read starts: past a position (a seed's `after`), or at or past a range's `from`.
#[derive(Debug, Clone, Copy, PartialEq)]
enum LowerBound {
    Past,
    AtOrPast,
}

/// A ranged read's `WHERE`, its key `(cols)` compared as one row with each bound: the lower
/// (`lower`) first, then the upper (`upper`: before `to`). `row_of(at)` writes a bound's values
/// as parameters from `$at + 1`, so the lower bound's are `$1…$n` and the upper's follow them, in
/// the order the read binds them. Empty with neither bound.
fn range_condition(
    cols: &str,
    row_of: &dyn Fn(usize) -> String,
    width: usize,
    lower: Option<LowerBound>,
    upper: bool,
) -> String {
    let mut terms = Vec::new();
    let mut at = 0;
    if let Some(lower) = lower {
        let op = match lower {
            LowerBound::Past => ">",
            LowerBound::AtOrPast => ">=",
        };
        terms.push(format!("({cols}) {op} {}", row_of(at)));
        at += width;
    }
    if upper {
        terms.push(format!("({cols}) < {}", row_of(at)));
    }
    if terms.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", terms.join(" AND "))
    }
}

/// The column a seed's read adds for each row's key; refused in a table that has one.
const SEED_KEY_COLUMN: &str = "__shapeshift_seed_key";

impl PostgresSource {
    /// What a seed's position is a position *in*: the table, schema-qualified as resolved
    /// now, of the database, of the server. Not the host or the role: a failover to a
    /// replica, a new hostname or a rotated role reads the same table.
    pub fn seed_identity(&self) -> Result<SeedIdentity> {
        let resolved = self.resolved().clone().map_err(ShapeError::Source)?;
        let table = match (&resolved.table, &self.spec.table) {
            (Some((schema, t)), _) => format!("{schema}.{t}"),
            (None, Some(t)) => t.clone(),
            (None, None) => {
                return Err(ShapeError::Spec("a seed reads a table, not a query".into()))
            }
        };
        Ok(SeedIdentity {
            system: resolved.system,
            database: resolved.database,
            table,
        })
    }

    /// Read the next chunk of the table's seed: at most `chunk` rows, in its primary key's
    /// order, after `after` (the key of the last row an earlier chunk read, each column as
    /// text). The key's columns are compared as Postgres compares them, a row comparison in
    /// the key's own types and collations, so any primary key pages: composite, text, uuid,
    /// a timestamp. Each chunk is a short read of its own: no transaction stays open between
    /// steps, so nothing holds back vacuum.
    ///
    /// `key_was` is the key `after` was read under. A key changed since is refused, as `after`
    /// would be compared otherwise than it was read: other columns, the same in another order,
    /// or the same columns with another type or collation (which orders text otherwise). So is
    /// an `after` without `key_was`.
    pub fn seed_chunk(
        &self,
        after: Option<&[String]>,
        key_was: Option<&SeedKey>,
        chunk: u64,
    ) -> Result<SeedChunk> {
        self.seed_chunk_between(after, None, None, key_was, chunk)
    }

    /// [`PostgresSource::seed_chunk`] within a range of the key, `[from, to)` as Postgres orders
    /// the key: with no `after`, the first rows from `from` on (that key included); in any case
    /// none at or past `to`. Each bound is a key's columns as text, as `after` is, bound in the
    /// key's own types and collations. A range that leaves out `from` starts at the table's
    /// first key; one that leaves out `to` reads to its last. The chunk is `done` when the range
    /// held no row past it.
    pub fn seed_chunk_between(
        &self,
        after: Option<&[String]>,
        from: Option<&[String]>,
        to: Option<&[String]>,
        key_was: Option<&SeedKey>,
        chunk: u64,
    ) -> Result<SeedChunk> {
        self.read_rows(
            Select::After {
                after,
                from,
                to,
                chunk,
            },
            key_was,
            no_gate,
        )
        .map(never_waits)
    }

    /// [`PostgresSource::seed_chunk`], read from a standby only once it has replayed past `past`
    /// (a WAL position, as Debezium's `source.lsn` is: where the capture is known to have
    /// started, or later). A standby behind it, or one with nothing to compare (`past` unknown),
    /// reads nothing: [`Seeded::Waiting`]. A primary reads at once. Its replay is read on the
    /// connection that then reads the rows, before their snapshot: they reflect at least that.
    pub fn seed_chunk_past(
        &self,
        after: Option<&[String]>,
        key_was: Option<&SeedKey>,
        chunk: u64,
        past: Option<u64>,
    ) -> Result<Seeded> {
        let select = Select::After {
            after,
            from: None,
            to: None,
            chunk,
        };
        self.read_rows(select, key_was, |client| standby_behind(client, past))
            .map(|read| match read {
                Ok(c) => Seeded::Chunk(c),
                Err(replayed) => Seeded::Waiting { replayed },
            })
    }

    /// Read the rows of `keys` (each a row's key, as [`SeedChunk::keys`] writes it), in key
    /// order: a key the table no longer has returns no row. A second look at keys a first read
    /// found, as `sync verify` takes one. `key_was` is the key they were read under, refused if
    /// it changed since, as for [`PostgresSource::seed_chunk`].
    pub fn rows_by_key(&self, keys: &[Vec<String>], key_was: &SeedKey) -> Result<SeedChunk> {
        self.read_rows(Select::Keys(keys), Some(key_was), no_gate)
            .map(never_waits)
    }

    /// The rows `select` picks, unless `gate`, asked first on the connection that then reads
    /// them, says why not (see [`PostgresSource::seed_chunk_past`]).
    fn read_rows<W>(
        &self,
        select: Select<'_>,
        key_was: Option<&SeedKey>,
        gate: impl FnOnce(&mut Client) -> Result<Option<W>>,
    ) -> Result<std::result::Result<SeedChunk, W>> {
        let after = match &select {
            Select::After { after, .. } => *after,
            Select::Keys(_) => None,
        };
        let resolved = self.resolved().clone().map_err(ShapeError::Source)?;
        let Some(table) = &self.spec.table else {
            return Err(ShapeError::Spec("a seed reads a table, not a query".into()));
        };
        let table_sql = match &resolved.table {
            Some((schema, t)) => format!("{}.{}", quote(schema), quote(t)),
            None => quote_table(table),
        };
        let mut client = Self::connect(&self.config, self.tls, self.spec.ca_file.as_deref())
            .map_err(|e| self.scrub(e))?;
        let run = (|| -> Result<std::result::Result<SeedChunk, W>> {
            if let Some(why) = gate(&mut client)? {
                return Ok(Err(why));
            }
            let mut t = client
                .build_transaction()
                .read_only(true)
                .start()
                .map_err(err)?;
            // A key's text is written and read back in one style whatever the session's: a float
            // in full (`extra_float_digits = 3` is the shortest exact text on every version).
            t.batch_execute(
                "SET LOCAL TIME ZONE 'UTC'; SET LOCAL DateStyle = 'ISO, MDY'; \
                 SET LOCAL IntervalStyle = 'postgres'; SET LOCAL extra_float_digits = 3",
            )
            .map_err(err)?;
            let path = if resolved.path.is_empty() {
                "''".to_string()
            } else {
                resolved
                    .path
                    .iter()
                    .map(|s| quote(s))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            t.batch_execute(&format!("SET LOCAL search_path TO {path}"))
                .map_err(err)?;
            // Each key column, its type, and its collation (the one its comparisons use).
            let described: Vec<(String, String, Option<String>)> = t
                .query(
                    "SELECT a.attname::text, format_type(a.atttypid, a.atttypmod), \
                     (SELECT quote_ident(n.nspname) || '.' || quote_ident(co.collname) \
                      FROM pg_collation co JOIN pg_namespace n ON n.oid = co.collnamespace \
                      WHERE co.oid = a.attcollation) \
                     FROM pg_index i JOIN pg_attribute a \
                     ON a.attrelid = i.indrelid \
                     AND a.attnum = ANY((i.indkey::int2[])[0:i.indnkeyatts - 1]) \
                     WHERE i.indrelid = $1::text::regclass AND i.indisprimary \
                     ORDER BY array_position(i.indkey::int2[], a.attnum)",
                    &[&table_sql],
                )
                .map_err(err)?
                .iter()
                .map(|r| (r.get(0), r.get(1), r.get(2)))
                .collect();
            let key: Vec<(String, String)> = described
                .iter()
                .map(|(c, ty, _)| (c.clone(), ty.clone()))
                .collect();
            let seed_key = SeedKey {
                columns: described.iter().map(|(c, _, _)| c.clone()).collect(),
                types: described
                    .iter()
                    .map(|(_, ty, coll)| match coll {
                        Some(coll) => format!("{ty} COLLATE {coll}"),
                        None => ty.clone(),
                    })
                    .collect(),
            };
            if key.is_empty() {
                return Err(ShapeError::Source(format!(
                    "postgres: {table} has no primary key, and a seed reads a table by its \
                     primary key"
                )));
            }
            if after.is_some() || matches!(select, Select::Keys(_)) {
                // A position alone cannot say which columns its values are of, and read under
                // another key it would skip rows: a seed resumes only from a position that
                // names its key.
                let Some(was) = key_was else {
                    return Err(ShapeError::Source(format!(
                        "the seed's position does not record which of {table}'s key columns it \
                         was read under, so where the seed stopped cannot be found safely. Seed \
                         into a new table"
                    )));
                };
                if seed_key.columns != was.columns {
                    return Err(ShapeError::Source(format!(
                        "the seed's position is of {table}'s primary key ({}), and its key is now \
                         ({}): the key changed since the seed began, so where the seed stopped \
                         cannot be found in it. Seed into a new table",
                        was.columns.join(", "),
                        seed_key.columns.join(", ")
                    )));
                }
                if seed_key.types != was.types {
                    return Err(ShapeError::Source(format!(
                        "the seed's position is of {table}'s primary key as ({}), and it now \
                         compares as ({}): the key changed since the seed began, so where the \
                         seed stopped cannot be found in it. Seed into a new table",
                        was.described(),
                        seed_key.described()
                    )));
                }
            }
            let cols = key
                .iter()
                .map(|(c, _)| quote(c))
                .collect::<Vec<_>>()
                .join(", ");
            let key_text = key
                .iter()
                .map(|(c, _)| format!("({})::text", quote(c)))
                .collect::<Vec<_>>()
                .join(", ");
            let row_of = |at: usize| {
                format!(
                    "({})",
                    key.iter()
                        .enumerate()
                        .map(|(i, (_, ty))| format!("(${}::text)::{ty}", at + i + 1))
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            };
            let (cond, limit) = match &select {
                Select::Keys(keys) => {
                    if let Some(k) = keys.iter().find(|k| k.len() != key.len()) {
                        return Err(ShapeError::Source(format!(
                            "a key to read names {} column(s), and {table}'s primary key has {}",
                            k.len(),
                            key.len()
                        )));
                    }
                    if keys.is_empty() {
                        (" WHERE false".to_string(), String::new())
                    } else {
                        let rows: Vec<String> =
                            (0..keys.len()).map(|n| row_of(n * key.len())).collect();
                        (
                            format!(" WHERE ({cols}) IN (VALUES {})", rows.join(", ")),
                            String::new(),
                        )
                    }
                }
                Select::After {
                    chunk, from, to, ..
                } => {
                    if let Some(k) = after.filter(|k| k.len() != key.len()) {
                        return Err(ShapeError::Source(format!(
                            "the seed's position names {} key column(s), and {table}'s primary \
                             key has {}: the key changed since the seed began",
                            k.len(),
                            key.len()
                        )));
                    }
                    if let Some(k) = from.iter().chain(to).find(|k| k.len() != key.len()) {
                        return Err(ShapeError::Source(format!(
                            "a bound of the range to read names {} key column(s), and {table}'s \
                             primary key has {}",
                            k.len(),
                            key.len()
                        )));
                    }
                    let lower = match (after, from) {
                        (Some(_), _) => Some(LowerBound::Past),
                        (None, Some(_)) => Some(LowerBound::AtOrPast),
                        (None, None) => None,
                    };
                    let cond = range_condition(&cols, &row_of, key.len(), lower, to.is_some());
                    (cond, format!(" LIMIT {chunk}"))
                }
            };
            let sql = format!(
                "SELECT *, ARRAY[{key_text}] AS {} FROM {table_sql}{cond} ORDER BY {cols}{limit}",
                quote(SEED_KEY_COLUMN)
            );
            let stmt = t.prepare(&sql).map_err(|e| {
                ShapeError::Source(format!("postgres: preparing the seed's read: {e}"))
            })?;
            let columns: Vec<(String, postgres::types::Type)> = stmt
                .columns()
                .iter()
                .map(|c| (c.name().to_string(), c.type_().clone()))
                .collect();
            let key_at = columns.len() - 1;
            if columns[..key_at].iter().any(|(n, _)| n == SEED_KEY_COLUMN) {
                return Err(ShapeError::Source(format!(
                    "postgres: {table} has a column named `{SEED_KEY_COLUMN}`, which a seed's read \
                     adds"
                )));
            }
            for (name, ty) in &columns[..key_at] {
                types::check(name, ty)?;
            }
            let values: Vec<&String> = match &select {
                Select::After { from, to, .. } => after
                    .or(*from)
                    .unwrap_or(&[])
                    .iter()
                    .chain(to.unwrap_or(&[]))
                    .collect(),
                Select::Keys(keys) => keys.iter().flatten().collect(),
            };
            let params: Vec<&(dyn postgres::types::ToSql + Sync)> = values
                .iter()
                .map(|v| *v as &(dyn postgres::types::ToSql + Sync))
                .collect();
            let rows = t.query(&stmt, &params).map_err(err)?;
            let mut out = Vec::with_capacity(rows.len());
            let mut keys = Vec::with_capacity(rows.len());
            for row in &rows {
                let mut rec = Map::with_capacity(key_at);
                for (i, (name, ty)) in columns[..key_at].iter().enumerate() {
                    rec.insert(name.clone(), types::json_of(row, i, name, ty)?);
                }
                out.push(Value::Object(rec));
                keys.push(row.get::<_, Vec<String>>(key_at));
            }
            t.commit().map_err(err)?;
            // Once the rows are read: every change they reflect was committed before it. Asked
            // after the commit, so a role that may not read it (no function grant) only leaves it
            // unknown.
            let head_lsn = client
                .query_one(
                    "SELECT pg_wal_lsn_diff(CASE WHEN pg_is_in_recovery() \
                     THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_lsn() END, '0/0')::bigint",
                    &[],
                )
                .ok()
                .and_then(|r| r.get::<_, Option<i64>>(0))
                .map(|n| n.max(0) as u64);
            let done = match &select {
                Select::After { chunk, .. } => (out.len() as u64) < *chunk,
                Select::Keys(_) => true,
            };
            Ok(Ok(SeedChunk {
                done,
                rows: out,
                key: seed_key,
                last: keys.last().cloned(),
                keys,
                head_lsn,
            }))
        })();
        run.map_err(|e| self.scrub(e))
    }
}

/// What a seed's read from a server that may be a standby found.
#[derive(Debug)]
pub enum Seeded {
    Chunk(SeedChunk),
    /// A standby that has not replayed past where the capture started: read from it, a row
    /// could be older than any change the feed holds to correct it. Nothing was read.
    Waiting {
        /// Where it has replayed to, as Debezium's `source.lsn` is.
        replayed: u64,
    },
}

/// A read that never waits.
fn no_gate(_: &mut Client) -> Result<Option<std::convert::Infallible>> {
    Ok(None)
}

/// A read that never waited: its chunk.
fn never_waits(read: std::result::Result<SeedChunk, std::convert::Infallible>) -> SeedChunk {
    match read {
        Ok(c) => c,
        Err(never) => match never {},
    }
}

/// Where a standby has replayed to, when that is short of `past` (or `past` is not known): a
/// seed read from it waits. `None` on a primary, or a standby at or past it.
fn standby_behind(client: &mut Client, past: Option<u64>) -> Result<Option<u64>> {
    let row = client
        .query_one(
            "SELECT pg_is_in_recovery(), \
             pg_wal_lsn_diff(pg_last_wal_replay_lsn(), '0/0')::bigint",
            &[],
        )
        .map_err(err)?;
    if !row.get::<_, bool>(0) {
        return Ok(None);
    }
    let replayed = row.get::<_, Option<i64>>(1).map_or(0, |n| n.max(0) as u64);
    Ok((!past.is_some_and(|p| replayed >= p)).then_some(replayed))
}

/// The longest `sync slot`'s look at a slot waits to connect, and then for its answer.
pub const SLOT_TIMEOUT: Duration = Duration::from_secs(10);

/// The same for the look a sync step takes after its commit: shorter, as it holds up the
/// step's lease and the next step behind it.
pub const STEP_SLOT_TIMEOUT: Duration = Duration::from_secs(4);

/// Where a replication slot stands on a server, as a sync step reads it (SPEC §5c).
#[derive(Debug, Clone, PartialEq)]
pub struct SlotState {
    /// The slot's name.
    pub name: String,
    /// The server is a standby: what it lists are its own slots. Before Postgres 17 a standby
    /// carries none of the primary's, so a capture's slot is on the primary.
    pub standby: bool,
    /// The slot, or `None`: the server has no slot of that name.
    pub slot: Option<SlotReading>,
}

/// A slot as `pg_replication_slots` has it, measured against the server's WAL now.
#[derive(Debug, Clone, PartialEq)]
pub struct SlotReading {
    /// `logical` or `physical`.
    pub kind: String,
    /// A reader is attached (the capture is running).
    pub active: bool,
    /// `reserved`, `extended`, `unreserved` (past `max_slot_wal_keep_size`: the WAL it needs may
    /// go at the next checkpoint) or `lost` (it went: the capture cannot resume).
    pub wal_status: Option<String>,
    /// The WAL the slot keeps on the server: from its `restart_lsn` to the server's WAL now.
    /// `None` for a slot that keeps none (`lost`).
    pub retained_bytes: Option<u64>,
    /// The WAL its reader has yet to confirm: to its `confirmed_flush_lsn` (a logical slot's).
    pub unconfirmed_bytes: Option<u64>,
    /// The position its reader has confirmed (`confirmed_flush_lsn`, a logical slot's), as the
    /// integer Debezium's `source.lsn` is: the capture has made every change before it durable
    /// in the feed.
    pub confirmed_lsn: Option<u64>,
    /// The WAL the server may write before the slot is lost (`safe_wal_size`): `None` with no
    /// cap (`max_slot_wal_keep_size = -1`) or once lost.
    pub safe_wal_size_bytes: Option<i64>,
}

impl PostgresSource {
    /// Read where the replication slot `name` stands on the server: one short query of
    /// `pg_replication_slots` (Postgres 13 or later), against the server's WAL now (on a
    /// standby, what it has replayed).
    ///
    /// A server that does not answer costs the look little: it waits `timeout` to connect
    /// ([`SLOT_TIMEOUT`], or a step's [`STEP_SLOT_TIMEOUT`]) and as long for its answer, and
    /// runs on a thread of its own that the caller stops waiting for after both (a socket that
    /// stalls past the connect, in its TLS handshake or after it, holds up only that thread).
    pub fn slot(&self, name: &str, timeout: Duration) -> Result<SlotState> {
        let mut config = self.config.clone();
        if config.get_connect_timeout().map_or(true, |t| *t > timeout) {
            config.connect_timeout(timeout);
        }
        let (tls, ca_file, slot) = (self.tls, self.spec.ca_file.clone(), name.to_string());
        let (tx, rx) = sync_channel(1);
        std::thread::Builder::new()
            .name("shapeshift-slot".into())
            .spawn(move || {
                let _ = tx.send(read_slot(&config, tls, ca_file.as_deref(), &slot, timeout));
            })
            .map_err(err)?;
        match rx.recv_timeout(timeout * 2 + Duration::from_secs(1)) {
            Ok(read) => read.map_err(|e| self.scrub(e)),
            Err(_) => Err(ShapeError::Source(format!(
                "the seed's server did not answer for the replication slot `{name}` within {} s",
                (timeout * 2).as_secs()
            ))),
        }
    }
}

/// [`PostgresSource::slot`]'s look itself: connect, ask, read the row.
fn read_slot(
    config: &Config,
    tls: bool,
    ca_file: Option<&str>,
    name: &str,
    timeout: Duration,
) -> Result<SlotState> {
    let mut client = PostgresSource::connect(config, tls, ca_file)?;
    client
        .batch_execute(&format!(
            "SET statement_timeout = '{}ms'",
            timeout.as_millis()
        ))
        .map_err(err)?;
    let row = client
        .query_one(
            "WITH h AS (SELECT pg_is_in_recovery() AS standby,
                 CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn()
                      ELSE pg_current_wal_lsn() END AS head)
             SELECT h.standby, s.slot_type::text, s.active, s.wal_status,
                    pg_wal_lsn_diff(h.head, s.restart_lsn)::bigint,
                    pg_wal_lsn_diff(h.head, s.confirmed_flush_lsn)::bigint,
                    s.safe_wal_size,
                    pg_wal_lsn_diff(s.confirmed_flush_lsn, '0/0')::bigint
             FROM h LEFT JOIN pg_replication_slots s ON s.slot_name = $1",
            &[&name],
        )
        .map_err(|e| {
            if e.code() == Some(&postgres::error::SqlState::UNDEFINED_COLUMN) {
                ShapeError::Source(
                    "reading a replication slot needs Postgres 13 or later (its `wal_status` and \
                     `safe_wal_size`)"
                        .into(),
                )
            } else {
                err(format!("reading the replication slot `{name}`: {e}"))
            }
        })?;
    let bytes = |v: Option<i64>| v.map(|n| n.max(0) as u64);
    let kind: Option<String> = row.get(1);
    Ok(SlotState {
        name: name.to_string(),
        standby: row.get(0),
        slot: kind.map(|kind| SlotReading {
            kind,
            active: row.get::<_, Option<bool>>(2).unwrap_or(false),
            wal_status: row.get(3),
            retained_bytes: bytes(row.get(4)),
            unconfirmed_bytes: bytes(row.get(5)),
            safe_wal_size_bytes: row.get(6),
            confirmed_lsn: bytes(row.get(7)),
        }),
    })
}

impl Source for PostgresSource {
    fn kind(&self) -> &'static str {
        "postgres"
    }

    fn open(
        &mut self,
        start: Option<Position>,
        bounds: Bounds,
    ) -> Result<Box<dyn Iterator<Item = Result<Value>> + Send>> {
        // A slot of this run's own: an earlier run's iterator, still draining, writes to its own.
        self.outcome = Arc::new(Mutex::new(None));
        if bounds.max_pages.is_some() {
            return Err(ShapeError::Spec(
                "a database's rows come in no pages: bound the run with --max-records or \
                 --max-wait"
                    .into(),
            ));
        }
        if !self.spec.incremental() && bounds.any() {
            return Err(ShapeError::Spec(
                "--max-records and --max-wait bound an incremental source \
                 (`source.postgres.cursor`), whose next run goes on from where this one stopped"
                    .into(),
            ));
        }
        // Not resolved, not read: the position this run would record names that resolution.
        let resolved = self.resolved().clone().map_err(ShapeError::Source)?;
        let (tx, rx) = sync_channel::<Msg>(QUEUE_ROWS);
        let plan = Plan {
            spec: self.spec.clone(),
            start: start.clone(),
            bounds: bounds.clone(),
            resolved,
        };
        let (config, tls) = (self.config.clone(), self.tls);
        let done = Arc::new(AtomicBool::new(false));
        let stop = Arc::new(AtomicBool::new(false));
        let (reader_done, reader_stop) = (done.clone(), stop.clone());
        std::thread::spawn(move || Self::read(config, tls, plan, tx, reader_done, reader_stop));
        // The read is set up, or why not, before any row.
        let (tiebreak, token) = match rx.recv() {
            Ok(Msg::Ready(t, token)) => (t, token),
            Ok(Msg::Failed(e)) => return Err(self.scrub(e)),
            _ => return Err(err("the reader stopped before the read was set up")),
        };
        let tracker = match &self.spec.cursor {
            Some(_) => Some(Tracker::new(
                self.spec.rules(tiebreak.is_some())?,
                bounds,
                start,
            )?),
            None => None,
        };
        Ok(Box::new(Pull {
            rx: Some(rx),
            tracker,
            cursor: self.spec.cursor.clone(),
            tiebreak,
            read: 0,
            failed: false,
            outcome: self.outcome.clone(),
            password: self.password.clone(),
            cancel: Some(Cancel {
                token,
                tls: self.tls,
                // Made now, while the CA file is there: a console reads a copy of it, removed
                // once the run ends, which is when a cancel is sent.
                connector: if self.tls {
                    Self::tls_connector(self.spec.ca_file.as_deref()).ok()
                } else {
                    None
                },
                done,
                stop,
            }),
        }))
    }

    fn outcome(&self) -> Option<(Option<Position>, Progress)> {
        self.outcome.lock().expect("outcome lock").clone()
    }

    fn identity(&self) -> String {
        // Names resolve through the role's search path, which can change between runs: the
        // identity names the resolution the read is bound to. One that could not be resolved
        // names none, matches no recorded position, and its run reads nothing.
        let resolved = self.resolved().as_ref().ok();
        let what = match (&self.spec.table, &self.spec.query) {
            (Some(t), _) => match resolved.and_then(|r| r.table.as_ref()) {
                Some((schema, table)) => format!("table {schema}.{table}"),
                None if t.contains('.') => format!("table {t}"),
                None => format!("table {t} unresolved"),
            },
            (_, Some(q)) => format!(
                "query {} path {}",
                shapeshift_core::digest(q.trim()),
                // As a JSON array: a schema named `a,b` is not the two schemas `a` and `b`.
                resolved.map_or("unresolved".to_string(), |r| {
                    serde_json::to_string(&r.path).expect("a list of strings serializes")
                })
            ),
            _ => String::new(),
        };
        let cursor = self.spec.cursor.as_deref().unwrap_or("");
        // The role too: its search path is what the names resolve through.
        let role = self.config.get_user().unwrap_or("");
        format!("{} as {role} {what} {cursor}", display_url(&self.spec.url))
    }
}

/// Cancels the read's fetch in flight when a run stops before the read ends: dropping the
/// queue stops the reader only between fetches, and a fetch the server is slow to answer
/// would otherwise hold the connection and its snapshot open until it returns.
struct Cancel {
    token: CancelToken,
    tls: bool,
    /// With `tls`, the connector the cancel is sent with (none if it could not be made).
    connector: Option<tokio_postgres_rustls::MakeRustlsConnect>,
    done: Arc<AtomicBool>,
    /// Set first: the reader starts no fetch after it.
    stop: Arc<AtomicBool>,
}

impl Cancel {
    fn now(self) {
        self.stop.store(true, Ordering::SeqCst);
        if self.done.load(Ordering::SeqCst) {
            return;
        }
        // On its own thread: a run that is ending does not wait on the server. A cancel that
        // lands between two fetches is ignored, and the reader may have passed its check of
        // `stop` just before it was set: so it is sent again until the read has ended.
        std::thread::spawn(move || {
            let tls = match (self.tls, self.connector.clone()) {
                (true, Some(c)) => Some(c),
                (true, None) => return,
                (false, _) => None,
            };
            for _ in 0..CANCEL_TRIES {
                if self.done.load(Ordering::SeqCst) {
                    return;
                }
                let _ = match &tls {
                    Some(c) => self.token.cancel_query(c.clone()),
                    None => self.token.cancel_query(NoTls),
                };
                std::thread::sleep(CANCEL_STEP);
            }
        });
    }
}

struct Pull {
    rx: Option<Receiver<Msg>>,
    tracker: Option<Tracker>,
    cursor: Option<String>,
    tiebreak: Option<String>,
    read: u64,
    failed: bool,
    outcome: Outcome,
    password: Option<String>,
    cancel: Option<Cancel>,
}

impl Drop for Pull {
    fn drop(&mut self) {
        // A run dropped before its read ended (an early stop, a failure, an abandoned
        // iterator): end the fetch, so the transaction and connection go with it.
        self.rx = None;
        if let Some(c) = self.cancel.take() {
            c.now();
        }
    }
}

impl Pull {
    fn finish(&mut self, more: bool) -> Option<Result<Value>> {
        // Dropping the queue stops the reader at its next row: nothing more is fetched; a
        // fetch still in flight is cancelled.
        self.rx = None;
        match self.cancel.take() {
            Some(c) if more => c.now(),
            // The read ended by itself: nothing is in flight.
            _ => {}
        }
        if let Some(t) = self.tracker.as_mut() {
            t.finish(more);
        }
        let out = match &self.tracker {
            Some(t) => (t.commit(), t.progress().clone()),
            None => (
                None,
                Progress {
                    new: self.read,
                    ..Progress::default()
                },
            ),
        };
        *self.outcome.lock().expect("outcome lock") = Some(out);
        None
    }

    fn fail(&mut self, e: ShapeError) -> Option<Result<Value>> {
        self.failed = true;
        self.rx = None;
        let e = match self.password.as_deref().filter(|p| p.len() >= 4) {
            Some(p) => ShapeError::Source(e.to_string().replace(p, "***")),
            None => e,
        };
        Some(Err(e))
    }

    fn judge(&mut self, rec: &Value) -> Result<Verdict> {
        let Some(t) = self.tracker.as_mut() else {
            return Ok(Verdict::Take { replay: false });
        };
        let col = self.cursor.as_deref().expect("a tracker has a cursor");
        let cursor = rec.get(col).cloned().unwrap_or(Value::Null);
        if cursor.is_null() {
            return Err(ShapeError::Source(format!(
                "a row has a NULL `{col}` (`source.postgres.cursor`): every row needs its cursor \
                 value (filter them out, or COALESCE it in the query)"
            )));
        }
        let key = match &self.tiebreak {
            Some(k) => {
                let v = rec.get(k).cloned().unwrap_or(Value::Null);
                if v.is_null() {
                    return Err(ShapeError::Source(format!(
                        "a row has a NULL tiebreak `{k}`"
                    )));
                }
                Some(v)
            }
            None => None,
        };
        t.record(&cursor, key.as_ref())
    }
}

impl Iterator for Pull {
    type Item = Result<Value>;

    fn next(&mut self) -> Option<Result<Value>> {
        if self.failed {
            return None;
        }
        loop {
            let rec =
                match self.rx.as_ref()?.recv_timeout(WAIT_STEP) {
                    Ok(Msg::Row(r)) => r,
                    Ok(Msg::Done) => return self.finish(false),
                    Ok(Msg::Failed(e)) => return self.fail(e),
                    Ok(Msg::Ready(..)) => continue,
                    Err(RecvTimeoutError::Timeout) => {
                        if self.tracker.as_mut().is_some_and(|t| t.time_up()) {
                            return self.finish(true);
                        }
                        continue;
                    }
                    Err(RecvTimeoutError::Disconnected) => return self.fail(err(
                        "the reader stopped without finishing the read: the run commits nothing",
                    )),
                };
            match self.judge(&rec) {
                Ok(Verdict::Take { .. }) => {
                    self.read += 1;
                    return Some(Ok(rec));
                }
                Ok(Verdict::Skip) => continue,
                Ok(Verdict::Stop) => return self.finish(true),
                Err(e) => return self.fail(e),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_range_compares_the_key_as_a_row_its_lower_bound_bound_first() {
        // A key of two columns, each bound as text cast to its type, as the read writes it.
        let row_of = |at: usize| format!("((${}::text)::bigint, (${}::text)::int)", at + 1, at + 2);
        let cond = |lower, upper| range_condition("a, b", &row_of, 2, lower, upper);
        assert_eq!(cond(None, false), "");
        assert_eq!(
            cond(Some(LowerBound::Past), false),
            " WHERE (a, b) > (($1::text)::bigint, ($2::text)::int)"
        );
        assert_eq!(
            cond(Some(LowerBound::AtOrPast), false),
            " WHERE (a, b) >= (($1::text)::bigint, ($2::text)::int)"
        );
        // The upper bound alone takes the first parameters; after a lower bound, the next.
        assert_eq!(
            cond(None, true),
            " WHERE (a, b) < (($1::text)::bigint, ($2::text)::int)"
        );
        assert_eq!(
            cond(Some(LowerBound::AtOrPast), true),
            " WHERE (a, b) >= (($1::text)::bigint, ($2::text)::int) \
             AND (a, b) < (($3::text)::bigint, ($4::text)::int)"
        );
        assert_eq!(
            cond(Some(LowerBound::Past), true),
            " WHERE (a, b) > (($1::text)::bigint, ($2::text)::int) \
             AND (a, b) < (($3::text)::bigint, ($4::text)::int)"
        );
    }

    #[test]
    fn a_ca_whose_pem_does_not_parse_is_refused_without_quoting_it() {
        let path = std::env::temp_dir().join(format!("ss-pg-ca-{}.pem", std::process::id()));
        std::fs::write(
            &path,
            "-----BEGIN SECRET-abc123\n-----END SECRET-abc123-----\n",
        )
        .unwrap();
        let made = PostgresSource::tls_connector(path.to_str());
        let _ = std::fs::remove_file(&path);
        let e = made.err().expect("refused").to_string();
        assert!(
            e.contains("not PEM certificates") && !e.contains("abc123"),
            "{e}"
        );
        // A read that fails is no fault of the PEM: the system's words say what it was.
        let dir = std::env::temp_dir();
        let e = PostgresSource::tls_connector(dir.to_str())
            .err()
            .expect("refused")
            .to_string();
        assert!(!e.contains("not PEM certificates"), "{e}");
    }

    /// An error of the driver's shape: a kind, with the cause underneath.
    #[derive(Debug)]
    struct Kind(&'static str, Option<Box<Kind>>);
    impl std::fmt::Display for Kind {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.0)
        }
    }
    impl std::error::Error for Kind {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            self.1.as_deref().map(|k| k as _)
        }
    }

    #[test]
    fn a_position_at_the_settled_horizon_or_one_not_a_transaction_id_is_refused() {
        use serde_json::json;
        let guard = |start: Option<Position>, xmin: &str| {
            horizon_guard("changes", start.as_ref(), xmin).map_err(|e| e.to_string())
        };
        // Below the horizon: a run read it, as every run reads below its own.
        guard(Some(Position::At(json!(99))), "100").unwrap();
        guard(Some(Position::Inside(json!(99), json!(7))), "100").unwrap();
        guard(None, "100").unwrap();
        // At it or past it: no run under `horizon` stopped there.
        for at in [100u64, 101, 1 << 60] {
            for start in [
                Position::At(json!(at)),
                Position::Inside(json!(at), json!(1)),
            ] {
                let e = guard(Some(start), "100").unwrap_err();
                assert!(
                    e.contains(&format!("transaction {at}, at or past")) && e.contains("new table"),
                    "{at}: {e}"
                );
            }
        }
        // What cannot be compared stops the run rather than passing it.
        let e = guard(Some(Position::At(json!("99"))), "100").unwrap_err();
        assert!(e.contains("not a transaction id"), "{e}");
        let e = guard(Some(Position::At(json!(-1))), "100").unwrap_err();
        assert!(e.contains("not a transaction id"), "{e}");
        let e = guard(None, "x").unwrap_err();
        assert!(e.contains("settled horizon read as"), "{e}");
    }

    #[test]
    fn a_seed_reads_on_from_the_same_table_whatever_reaches_it() {
        let at = |system: Option<&str>, database: &str, table: &str| SeedIdentity {
            system: system.map(str::to_string),
            database: database.into(),
            table: table.into(),
        };
        let seeded = at(Some("771"), "shop", "public.orders");
        assert_eq!(
            SeedIdentity::from_json(&seeded.to_json()),
            Some(seeded.clone())
        );
        // A failover, a new host or role: the same server's table.
        assert!(seeded.same_table(&at(Some("771"), "shop", "public.orders")));
        // A role that cannot read the system identifier compares the rest.
        assert!(seeded.same_table(&at(None, "shop", "public.orders")));
        for other in [
            at(Some("990"), "shop", "public.orders"),
            at(Some("771"), "shop_staging", "public.orders"),
            at(Some("771"), "shop", "archive.orders"),
        ] {
            assert!(!seeded.same_table(&other), "{other}");
        }
        assert_eq!(
            seeded.to_string(),
            "`public.orders` of database `shop` (server 771)"
        );
    }

    #[test]
    fn a_failed_connection_names_its_cause_and_the_fix() {
        let no_pass = Kind(
            "invalid configuration",
            Some(Box::new(Kind("password missing", None))),
        );
        let m = connect_err(&no_pass, false, true).to_string();
        assert!(m.contains("invalid configuration: password missing"), "{m}");
        assert!(
            m.contains(PASSWORD_ENV) && m.contains(PASSWORD_FILE_ENV),
            "{m}"
        );
        // With a password given, the hint would mislead: none.
        let m = connect_err(&no_pass, true, true).to_string();
        assert!(!m.contains(PASSWORD_ENV), "{m}");

        let tls = Kind(
            "error performing TLS handshake",
            Some(Box::new(Kind(
                "invalid peer certificate: UnknownIssuer",
                None,
            ))),
        );
        let m = connect_err(&tls, true, true).to_string();
        assert!(m.contains("UnknownIssuer") && m.contains("ca_file"), "{m}");
        let plain = Kind("connection refused", None);
        assert_eq!(
            connect_err(&plain, true, false).to_string(),
            "source error: postgres: connection refused"
        );
    }

    #[test]
    fn escape_strings_and_names_holding_a_dollar_bind_the_real_cursor() {
        assert_eq!(
            number_cursor("select E'it\\'s :cursor' as l, :cursor::bigint as id"),
            "select E'it\\'s :cursor' as l, $1::bigint as id"
        );
        assert_eq!(
            number_cursor("select 1 as foo$tag$, :cursor::bigint as id"),
            "select 1 as foo$tag$, $1::bigint as id"
        );
    }

    #[test]
    fn a_query_names_its_cursor_as_the_first_parameter() {
        assert_eq!(
            number_cursor("select * from t where u >= :cursor and x = ':c' order by u"),
            "select * from t where u >= $1 and x = ':c' order by u"
        );
        assert_eq!(
            number_cursor("select :cursor::timestamptz, :cursor_x"),
            "select $1::timestamptz, :cursor_x"
        );
        assert_eq!(number_cursor("select 1::cursor"), "select 1::cursor");
        assert_eq!(
            number_cursor("select ':cursor', \"x:cursor\" -- :cursor\n/* :cursor /* :cursor */ */ $q$ :cursor $q$ where a >= :cursor"),
            "select ':cursor', \"x:cursor\" -- :cursor\n/* :cursor /* :cursor */ */ $q$ :cursor $q$ where a >= $1"
        );
        assert_eq!(
            number_cursor("select 'it''s :cursor' where b = :cursor"),
            "select 'it''s :cursor' where b = $1"
        );
    }

    #[test]
    fn a_runners_host_list_holds_every_host_the_driver_reads() {
        let held = |url: &str, hosts: &[&str]| {
            let spec = PostgresSourceSpec {
                url: url.into(),
                table: Some("orders".into()),
                ..PostgresSourceSpec::default()
            };
            let options = PostgresOptions {
                hosts: hosts.iter().map(|h| h.to_string()).collect(),
                ..Default::default()
            };
            PostgresSource::new(&spec, options)
                .map(|_| ())
                .map_err(|e| e.to_string())
        };
        assert!(held("postgres://app@db.internal/shop", &["db.internal:5432"]).is_ok());
        assert!(held("postgres://app@DB.Internal:6432/shop", &["db.internal"]).is_ok());
        assert!(
            held("postgres://app@db.internal/shop", &[]).is_ok(),
            "no list, no limit"
        );
        // A second host, a wrong port: each refused, as the driver would have connected to it.
        // (A host given as a parameter is refused by the spec's own check, before this one.)
        assert!(held(
            "postgres://app@db.internal/shop?host=evil.example",
            &["db.internal"]
        )
        .is_err());
        for (url, to) in [
            (
                "postgres://app@db.internal,evil.example/shop",
                "evil.example",
            ),
            ("postgres://app@db.internal:6432/shop", "db.internal:6432"),
        ] {
            let e = held(url, &["db.internal:5432"]).unwrap_err();
            assert!(e.contains(to) && e.contains("--source-hosts"), "{url}: {e}");
        }
    }

    #[test]
    fn names_are_quoted_and_tls_is_required_off_loopback() {
        assert_eq!(quote("a\"b"), "\"a\"\"b\"");
        assert_eq!(quote_table("shop.orders"), "\"shop\".\"orders\"");
        assert_eq!(
            display_url("postgres://app@db.example.com:5432/shop"),
            "postgres://db.example.com:5432/shop"
        );
        let spec = PostgresSourceSpec {
            url: "postgres://app@db.example.com/shop".into(),
            table: Some("orders".into()),
            ..PostgresSourceSpec::default()
        };
        assert!(
            PostgresSource::new(&spec, PostgresOptions::default())
                .unwrap()
                .tls
        );
        assert!(
            !PostgresSource::new(
                &spec,
                PostgresOptions {
                    insecure: true,
                    ..Default::default()
                }
            )
            .unwrap()
            .tls
        );
        let local = PostgresSourceSpec {
            url: "postgresql://app@127.0.0.1/shop".into(),
            ..spec.clone()
        };
        assert!(
            !PostgresSource::new(&local, PostgresOptions::default())
                .unwrap()
                .tls
        );
        let pw = PostgresSourceSpec {
            url: "postgres://app:hunter2@db/shop".into(),
            ..spec
        };
        let e = PostgresSource::new(&pw, PostgresOptions::default())
            .err()
            .unwrap()
            .to_string();
        assert!(
            e.contains("SHAPESHIFT_POSTGRES_PASSWORD") && !e.contains("hunter2"),
            "{e}"
        );
    }
}
