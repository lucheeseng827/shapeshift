//! Connectors: records pushed to an ingest URL, landed by a dataset.
//!
//! A producer that already ships JSON over HTTP (eggrd's `[log.ship]`, Mergestro's
//! `--metrics-url`, a webhook) is pointed at `POST /v1/ingest/<connector>` on the console's
//! **ingest listener**, a second listener (`--ingest-addr`) that serves that one path and
//! nothing else. The console itself stays on loopback; only the ingest URL is exposed.
//!
//! **Who may post.** `Authorization: Bearer ssi_…`, the connector's own token. A token is shown
//! once, when the connector is made or its token rotated; the console keeps only its SHA-256.
//! A post with no token, or another connector's, is refused (401). A connector may also be given
//! a signing secret (`POST /api/connector/webhook`, shown once, kept as it is to check with): a
//! post with no token may then be signed as Standard Webhooks sign one, which is what Debezium
//! Server's HTTP sink sends (`authentication.type=standard-webhooks`). Its `webhook-signature`
//! must be the secret's HMAC-SHA256 of `<webhook-id>.<webhook-timestamp>.<body>`, the timestamp
//! within five minutes of the console's clock; its `webhook-id` names the post, for retries.
//!
//! **What is accepted.** Newline-delimited JSON objects, a JSON array of objects, or one JSON
//! object, up to 4 MiB a request. A request is taken whole or not at all: one line that is not a
//! JSON object refuses it (400, naming the line), so a producer's retry never lands half a batch.
//!
//! **Retries.** A post that names itself (`ce-id`, `x-dagron-event-id` or `Idempotency-Key`) is
//! known by that id and its body: sent again with the same id **and** the same body, it is
//! acknowledged and not added (the same id with another body is a new post). The console
//! remembers each connector's last [`DEDUPE_KEEP`], across a restart: each post's id is written
//! to the connector's post journal (`spool/<connector>/posts.jsonl`) before its records, with
//! where they go in the spool. A post the console was writing when it stopped (never
//! acknowledged: the producer sends it again) is cut back whole when it starts, so it lands once,
//! named or not.
//!
//! **When it is acknowledged.** Once its records are appended to the connector's spool file and
//! synced (`202`).
//!
//! **How records become rows.** The spool (`spool/<connector>/spool.jsonl`) is sealed when it
//! reaches `flush_bytes` or its oldest record is `flush_seconds` old: renamed to a batch file, then
//! run by the connector's dataset as any run is (one run of a dataset at a time), and removed once
//! it lands. A batch whose run fails is kept and tried again a minute later, before any newer one.
//! A batch is never dropped; a console that stops finds its batches on start.
//!
//! **Backpressure.** Past four times `flush_bytes` waiting (the dataset is gone, or its runs keep
//! failing), the ingest URL answers `503` with `Retry-After`, and a producer that retries loses
//! nothing.
//!
//! **A connector with a log** (`log: true`, set when it is made). Its spool is sealed into a
//! segment of a log (`spool/<connector>/log`, the format of `shapeshift-source-log`) instead of
//! a batch, its records numbered on from where the log ends, and the console runs nothing:
//! `shapeshift shape` reads the log with `source.log`, from the position its table
//! records, as a change feed (`changes:`) or appended, and prunes what it has passed
//! (`source.log.retain`). Such a connector names no dataset. Past `log_max_bytes` held in the
//! log (its reader is not pruning it), the ingest URL answers `503` as above.
//!
//! What this console does not do, by design: signed producers (HMAC), secrets sealed under a
//! key, pulling from a source (Kafka, CDC), or running connectors on other machines.

use std::collections::{HashMap, HashSet, VecDeque};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use shapeshift_core::{OutputFormat, SourceFormat};

use crate::datasets::run_dataset;
use crate::handlers::{clean_dataset, parse_body, Ctx};
use crate::http::{Request, Response};
use crate::runs::now_ms;

/// Largest request the ingest listener takes.
pub const MAX_POST: usize = 4 * 1024 * 1024;

/// The most one post adds to a connector with a log's spool: a post's bytes, and the newline that
/// ends its last record.
const MAX_SPOOLED: usize = MAX_POST + 1;
/// Ids remembered per connector, for retries.
const DEDUPE_KEEP: usize = 4096;
/// How long a signed post's id is remembered whatever the count: as long as a copy of it, signed
/// as it was, could still be taken (its timestamp five minutes either side of the clock).
const SIGNED_KEEP_MS: i64 = 2 * WEBHOOK_TOLERANCE_S * 1000;
/// The most signed posts' ids a connector keeps for [`SIGNED_KEEP_MS`]: past it (some 437 posts a
/// second for ten minutes), the oldest go sooner, said in the console's log.
const SEEN_CAP: usize = 1 << 18;
/// How a signed post's id begins as it is remembered (no header's value holds a line break).
const SIGNED_ID: &str = "webhook\n";

/// A connector's post journal, beside its spool (see [`Connectors::append`]).
const JOURNAL: &str = "posts.jsonl";

/// A line of a connector's post journal: a post (where its records go in the open spool, and its
/// id if it named itself), or a reset (the spool was replaced after the posts before it).
#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
struct JournalEntry {
    /// The spool's length before the post's records, and after them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    from: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    to: Option<u64>,
    /// Its id, as the dedupe knows it (the header's value and the body's hash).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    reset: bool,
}
/// How often the flusher looks.
const TICK: Duration = Duration::from_secs(1);
/// How long a count of a log in a store is kept: each listing of it is a billed request.
#[cfg(feature = "store-log")]
const STORE_TICK: Duration = Duration::from_secs(10);
/// A failed batch waits this long before it is tried again.
const RETRY_AFTER_MS: i64 = 60_000;
/// Backlog past this many times `flush_bytes` refuses posts.
const BACKPRESSURE: u64 = 4;
/// A log this full (a percentage of `log_max_bytes`) is said, once, before posts are refused.
const LOG_WARN_PERCENT: u64 = 80;
/// How a log connector's `last_error` begins when its seal failed, or its log could not be
/// listed: cleared once a seal, or a listing, succeeds again.
const SEAL_FAILED: &str = "could not seal its spool into the log";
/// How its `last_error` begins when a seal set spool lines aside.
const SET_ASIDE: &str = "line(s) of its spool were not JSON objects";
const LIST_FAILED: &str = "its log cannot be listed";

fn default_flush_bytes() -> u64 {
    1024 * 1024
}
fn default_flush_seconds() -> u64 {
    60
}
fn default_log_max_bytes() -> u64 {
    1 << 30
}

/// A connector, as kept in `connectors.json`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Connector {
    pub name: String,
    /// The dataset that lands its records (an Iceberg dataset: each batch appends). Empty for a
    /// connector with a log, which the console does not land.
    #[serde(default)]
    pub dataset: String,
    /// SHA-256 of its token, hex. The token itself is never kept.
    token_sha256: String,
    /// The token's last four characters, to tell tokens apart.
    pub token_hint: String,
    /// A Standard Webhooks signing secret (`whsec_` and base64), when posts may be signed with it
    /// in place of the token (`webhook-id`, `webhook-timestamp`, `webhook-signature`): what
    /// Debezium Server's HTTP sink sends. Kept as it is, to check signatures with
    /// (`connectors.json` is owner-only on Unix); never shown again once made.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    webhook_secret: Option<Secret>,
    #[serde(default = "default_flush_bytes")]
    pub flush_bytes: u64,
    #[serde(default = "default_flush_seconds")]
    pub flush_seconds: u64,
    #[serde(default)]
    pub created_ms: i64,
    /// Sealed into a log's segments, read elsewhere by `source.log`, rather than into batches
    /// its dataset lands. Fixed when the connector is made.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub log: bool,
    /// What the log may hold before posts are refused (`503`): bytes its reader has not pruned.
    #[serde(default = "default_log_max_bytes")]
    pub log_max_bytes: u64,
    /// Its log in an object store (`s3://`, `gs://`, `az://`, `file://`), shared with a
    /// reader elsewhere, rather than in its own directory on this machine. Fixed when the
    /// connector is made.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_url: Option<String>,
    /// Who it is, as the writer of its log in a store (`writer.json` there): a log has one
    /// writer. Made with the connector.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_writer: Option<String>,
}

/// What a connector did since this console started (not kept across restarts).
#[derive(Debug, Clone, Default, Serialize)]
pub struct Stats {
    pub posts: u64,
    pub records: u64,
    pub duplicates: u64,
    pub refused: u64,
    pub batches: u64,
    pub runs_ok: u64,
    pub runs_failed: u64,
    pub last_post_ms: Option<i64>,
    pub last_error: Option<String>,
}

#[derive(Default)]
struct Live {
    stats: Stats,
    /// The ids of posts with no signature remembered, oldest first: the last [`DEDUPE_KEEP`].
    seen: VecDeque<String>,
    /// Signed posts' ids remembered, oldest first, each with when: for [`SIGNED_KEEP_MS`], up to
    /// [`SEEN_CAP`].
    signed_seen: VecDeque<(String, i64)>,
    /// Every id in either.
    seen_set: HashSet<String>,
    /// When the cap last sent signed posts' ids early, said in the console's log.
    signed_cap_said_ms: i64,
    /// Signed posts' ids the cap sent early since that was last said.
    signed_early: u64,
    /// Lines in its post journal: past twice [`DEDUPE_KEEP`], rewritten at the next reset.
    journal_lines: usize,
    /// When the oldest record in the open spool arrived.
    oldest_ms: Option<i64>,
    /// When a refused signed post was last said in the console's log.
    signed_refused_said_ms: i64,
    /// A failed batch is not tried again before this.
    retry_at_ms: i64,
    /// A connector with a log: its segments, their bytes and the log's head, and when they were
    /// counted. On a disk, read again at most once a [`TICK`] (a post would list the log
    /// otherwise), and at once after a seal; the reader prunes from another process. In a
    /// store, listed by the flusher alone (see [`Connectors::relist`]), and moved on by each seal.
    log_usage: Option<(usize, u64, u64, i64)>,
    /// A log in a store: why its last listing failed, until one succeeds. Its posts are refused
    /// meanwhile, as a log that cannot be listed may be full.
    #[cfg(feature = "store-log")]
    log_unlisted: Option<String>,
    /// A log in a store: when it was last listed, or tried.
    #[cfg(feature = "store-log")]
    log_listed_ms: i64,
    /// Seals of its log so far: a listing taken before a seal is not kept as the count after it.
    log_seals: u64,
    /// Said once that its log is past [`LOG_WARN_PERCENT`] of `log_max_bytes`.
    log_warned: bool,
}

pub struct Connectors {
    file: PathBuf,
    spool: PathBuf,
    defs: Mutex<Vec<Connector>>,
    live: Mutex<HashMap<String, Live>>,
    /// Appends, seals and deletes of a spool, one at a time (taken before `defs` or `live`).
    spooling: Mutex<()>,
    /// Connectors whose spool holds a partial append that could not be rolled back: nothing is
    /// sealed or taken until it is repaired (or the connector deleted with discard).
    poisoned: Mutex<HashSet<String>>,
    /// Each connector's log in a store, opened once (its client and runtime), until it is
    /// deleted.
    #[cfg(feature = "store-log")]
    store_logs: Mutex<HashMap<String, shapeshift_objstore::log::StoreLog>>,
    /// One seal into a store at a time per connector (the flusher's and a "flush now"): its put
    /// is made with no spool lock held, and holds up no other connector.
    #[cfg(feature = "store-log")]
    store_sealing: Mutex<HashMap<String, Arc<Mutex<()>>>>,
    /// Connectors whose seal into a store the flusher has running on a thread of its own.
    #[cfg(feature = "store-log")]
    store_inflight: Mutex<HashSet<String>>,
    /// Connectors whose log in a store the flusher is listing on a thread of its own.
    #[cfg(feature = "store-log")]
    store_listing: Mutex<HashSet<String>>,
    /// The object-store prefixes a connector's log may be kept under (`serve --log-urls`),
    /// checked when a connector is made and at each request for its log: a seal, a listing,
    /// letting go of a claim.
    log_urls: std::sync::OnceLock<Vec<String>>,
    /// This console's id (`console-id` in its data directory), made when it is first needed.
    #[cfg(feature = "store-log")]
    console_id: std::sync::OnceLock<String>,
    ingest_addr: Mutex<Option<String>>,
}

fn sha256_hex(bytes: &[u8]) -> String {
    ring::digest::digest(&ring::digest::SHA256, bytes)
        .as_ref()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// A signing secret: kept as it is (a signature is checked with it), never printed: a
/// connector's `{:?}` says only that it has one.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
struct Secret(String);

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Secret(…)")
    }
}

/// A new Standard Webhooks signing secret: `whsec_` and 32 random bytes as base64 (Debezium
/// Server takes 24 to 64).
fn new_webhook_secret() -> Result<String> {
    use base64::Engine as _;
    use ring::rand::SecureRandom as _;
    let mut b = [0u8; 32];
    ring::rand::SystemRandom::new()
        .fill(&mut b)
        .map_err(|_| anyhow::anyhow!("no randomness for a secret"))?;
    Ok(format!(
        "whsec_{}",
        base64::engine::general_purpose::STANDARD.encode(b)
    ))
}

/// What a post without its connector's credentials is answered, whatever it lacked: the same
/// words whether or not the connector has a signing secret, so a caller is not told which.
const UNAUTHORIZED: &str = "this URL needs its connector's token (Authorization: Bearer \
                            ssi_…), or a post signed with its signing secret where it has one";

/// How far a signed post's `webhook-timestamp` may be from the console's clock, either way.
const WEBHOOK_TOLERANCE_S: i64 = 5 * 60;

/// A post signed as Standard Webhooks sign one, checked against `secret`: its `webhook-id`,
/// `webhook-timestamp` (seconds, within [`WEBHOOK_TOLERANCE_S`] of `now_s`) and one of the
/// `v1,<base64>` signatures in `webhook-signature` (space-separated) being the HMAC-SHA256 of
/// `<id>.<timestamp>.<body>` under the secret's key (the base64 after `whsec_`). The id, if
/// it is; why not, if not.
fn webhook_verified(
    secret: &str,
    id: Option<&str>,
    timestamp: Option<&str>,
    signature: Option<&str>,
    body: &[u8],
    now_s: i64,
) -> std::result::Result<String, &'static str> {
    use base64::Engine as _;
    let b64 = &base64::engine::general_purpose::STANDARD;
    let (Some(id), Some(ts), Some(sigs)) = (id, timestamp, signature) else {
        return Err("a signed post carries webhook-id, webhook-timestamp and webhook-signature");
    };
    let id = id.trim();
    if id.is_empty() || id.len() > 256 {
        return Err("webhook-id is 1 to 256 characters");
    }
    let Ok(at) = ts.trim().parse::<i64>() else {
        return Err("webhook-timestamp is the time it was signed, in seconds since 1970");
    };
    // The caller's number, before anything is checked: compared without overflow.
    if now_s.abs_diff(at) > WEBHOOK_TOLERANCE_S.unsigned_abs() {
        return Err("webhook-timestamp is more than five minutes from the console's clock");
    }
    let Ok(key) = b64.decode(secret.strip_prefix("whsec_").unwrap_or(secret)) else {
        return Err("this connector's signing secret does not read: make it again");
    };
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, &key);
    let mut signed = format!("{id}.{}.", ts.trim()).into_bytes();
    signed.extend_from_slice(body);
    let good = sigs.split_whitespace().any(|s| {
        s.strip_prefix("v1,")
            .and_then(|s| b64.decode(s).ok())
            .is_some_and(|tag| ring::hmac::verify(&key, &signed, &tag).is_ok())
    });
    if good {
        Ok(id.to_string())
    } else {
        Err("webhook-signature is not this connector's signature of the post")
    }
}

/// A new token: `ssi_` and 32 random bytes as hex.
fn new_token() -> Result<String> {
    use ring::rand::SecureRandom as _;
    let mut b = [0u8; 32];
    ring::rand::SystemRandom::new()
        .fill(&mut b)
        .map_err(|_| anyhow::anyhow!("no randomness for a token"))?;
    Ok(format!(
        "ssi_{}",
        b.iter().map(|x| format!("{x:02x}")).collect::<String>()
    ))
}

impl Connectors {
    pub fn open(data_dir: &Path) -> Result<Self> {
        let file = data_dir.join("connectors.json");
        let defs = match std::fs::read(&file) {
            Ok(b) => serde_json::from_slice(&b)
                .with_context(|| format!("{} does not parse", file.display()))?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(e).with_context(|| format!("reading {}", file.display())),
        };
        let spool = data_dir.join("spool");
        std::fs::create_dir_all(&spool).with_context(|| format!("creating {}", spool.display()))?;
        let c = Connectors {
            file,
            spool,
            defs: Mutex::new(defs),
            live: Mutex::new(HashMap::new()),
            spooling: Mutex::new(()),
            poisoned: Mutex::new(HashSet::new()),
            #[cfg(feature = "store-log")]
            store_logs: Mutex::new(HashMap::new()),
            #[cfg(feature = "store-log")]
            store_sealing: Mutex::new(HashMap::new()),
            #[cfg(feature = "store-log")]
            store_inflight: Mutex::new(HashSet::new()),
            #[cfg(feature = "store-log")]
            store_listing: Mutex::new(HashSet::new()),
            log_urls: std::sync::OnceLock::new(),
            #[cfg(feature = "store-log")]
            console_id: std::sync::OnceLock::new(),
            ingest_addr: Mutex::new(None),
        };
        // A delete that was interrupted left its spool detached: finish it.
        for e in std::fs::read_dir(&c.spool).into_iter().flatten().flatten() {
            if e.file_name().to_string_lossy().starts_with(".deleted-") {
                let _ = std::fs::remove_dir_all(e.path());
            }
        }
        // A spool left by an earlier process counts from now. A post that process was writing
        // when it stopped (never acknowledged) may have left a line without its end: cut off, so
        // the next post does not run on from it, and a sealed segment never holds it.
        // A connector with a log may have stopped inside a seal, between the segment's new name
        // and the spool's old one: the spool is then the sealed segment, and a post would
        // append to it. That is settled first, before anything writes.
        let names: Vec<String> = c.list().into_iter().map(|d| d.name).collect();
        for d in c.list().into_iter().filter(|d| d.log) {
            let spool = c.spool_file(&d.name);
            if let Err(e) = c
                .log_at(&d.name)
                .and_then(|l| l.recover(&spool).map_err(Into::into))
            {
                tracing::error!(connector = %d.name, error = %e, "could not finish a seal cut short");
                c.poisoned
                    .lock()
                    .expect("connectors")
                    .insert(d.name.clone());
            }
        }
        for n in &names {
            if c.poisoned.lock().expect("connectors").contains(n) {
                continue;
            }
            // A post that process was writing: its records cut back to where they began, as its
            // journal says, and the ids of the posts that stand remembered again.
            match c.recover_journal(n) {
                Ok(0) => {}
                Ok(cut) => tracing::warn!(
                    connector = %n, bytes = cut,
                    "rolled back a post left unfinished in the spool (never acknowledged)"
                ),
                Err(e) => {
                    tracing::error!(connector = %n, error = %e, "could not read its post journal");
                    c.poisoned.lock().expect("connectors").insert(n.clone());
                    continue;
                }
            }
            let spool = c.spool_file(n);
            match cut_torn_tail(&spool) {
                Ok(0) => {}
                Ok(cut) => tracing::warn!(
                    connector = %n, bytes = cut,
                    "cut a post left unfinished at the end of the spool (never acknowledged)"
                ),
                Err(e) => {
                    tracing::error!(connector = %n, error = %e, "could not check the spool's end");
                    c.poisoned.lock().expect("connectors").insert(n.clone());
                }
            }
        }
        for n in names {
            if c.spool_file(&n)
                .metadata()
                .map(|m| m.len() > 0)
                .unwrap_or(false)
            {
                c.live
                    .lock()
                    .expect("connectors")
                    .entry(n)
                    .or_default()
                    .oldest_ms = Some(now_ms());
            }
        }
        Ok(c)
    }

    pub(crate) fn set_ingest_addr(&self, addr: Option<String>) {
        *self.ingest_addr.lock().expect("connectors") = addr;
    }

    pub fn list(&self) -> Vec<Connector> {
        self.defs.lock().expect("connectors").clone()
    }

    fn get(&self, name: &str) -> Option<Connector> {
        self.list().into_iter().find(|c| c.name == name)
    }

    fn dir(&self, name: &str) -> PathBuf {
        self.spool.join(name)
    }

    fn spool_file(&self, name: &str) -> PathBuf {
        self.dir(name).join("spool.jsonl")
    }

    fn journal_file(&self, name: &str) -> PathBuf {
        self.dir(name).join(JOURNAL)
    }

    /// A connector's log (one made with `log: true`).
    pub fn log_dir(&self, name: &str) -> PathBuf {
        self.dir(name).join("log")
    }

    /// Whether `name` is a connector with a log.
    fn has_log(&self, name: &str) -> bool {
        self.get(name).is_some_and(|c| c.log)
    }

    /// Where a seal into a log in a store writes what it puts, until it stands (see
    /// `StoreLog::seal_staged`).
    fn intent_file(&self, name: &str) -> PathBuf {
        self.dir(name).join("sealing.json")
    }

    /// Spools staged for their put into a log in a store (`sealing-<random>.jsonl`), oldest
    /// first: at most one, as a seal finishes a staged one before it stages another.
    #[cfg(feature = "store-log")]
    fn staged(&self, name: &str) -> Vec<PathBuf> {
        use shapeshift_objstore::log::STAGED_PREFIX;
        let mut out: Vec<(std::time::SystemTime, PathBuf)> = std::fs::read_dir(self.dir(name))
            .into_iter()
            .flatten()
            .flatten()
            .filter(|e| {
                e.file_name()
                    .to_str()
                    .is_some_and(|n| n.starts_with(STAGED_PREFIX) && n.ends_with(".jsonl"))
            })
            .map(|e| {
                let at = e
                    .metadata()
                    .and_then(|m| m.modified())
                    .unwrap_or(std::time::UNIX_EPOCH);
                (at, e.path())
            })
            .collect();
        out.sort();
        out.into_iter().map(|(_, p)| p).collect()
    }

    /// Without object stores, nothing is ever staged.
    #[cfg(not(feature = "store-log"))]
    fn staged(&self, _name: &str) -> Vec<PathBuf> {
        Vec::new()
    }

    /// Who connector `name` is, as the writer of a log in a store: this console's id and the
    /// connector's name. The same connector made again by the same console is the same writer,
    /// so a save cut short after its claim (the console stopped before the connector was written
    /// down) is simply made again. The console's id is kept in its data directory
    /// (`console-id`), made once.
    #[cfg(feature = "store-log")]
    fn writer_id(&self, name: &str) -> Result<String> {
        if let Some(id) = self.console_id.get() {
            return Ok(format!("{id}/{name}"));
        }
        let dir = self
            .file
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let file = dir.join("console-id");
        let id = match read_console_id(&file)? {
            Some(id) => id,
            None => {
                if make_console_id(dir, &file)
                    .with_context(|| format!("writing {}", file.display()))?
                {
                    tracing::info!(file = %file.display(), "made this console's id: never copy it to another console's data directory");
                }
                read_console_id(&file)?.ok_or_else(|| {
                    anyhow::anyhow!(
                        "{} could not be read back after it was made",
                        file.display()
                    )
                })?
            }
        };
        Ok(format!("{}/{name}", self.console_id.get_or_init(|| id)))
    }

    /// `name`'s seal lock: one seal into a store at a time, its put made with no spool lock
    /// held. Taken before the spool lock, by a seal and by whatever must not run while one puts
    /// (a delete, a lowered bound's check).
    #[cfg(feature = "store-log")]
    fn seal_lock(&self, name: &str) -> Arc<Mutex<()>> {
        self.store_sealing
            .lock()
            .expect("connectors")
            .entry(name.to_string())
            .or_default()
            .clone()
    }

    /// Where `name`'s log is, as it is (nothing made).
    fn log_at(&self, name: &str) -> Result<LogAt> {
        match self.get(name).and_then(|c| c.log_url) {
            None => Ok(LogAt::Disk(shapeshift_source_log::Log::at(
                self.log_dir(name),
            ))),
            Some(url) => self.store_log(name, &url),
        }
    }

    /// `name`'s log in a store, opened once and kept: each opening is a client and a runtime
    /// of its own.
    #[cfg(feature = "store-log")]
    fn store_log(&self, name: &str, url: &str) -> Result<LogAt> {
        let mut logs = self.store_logs.lock().expect("connectors");
        if let Some(log) = logs
            .get(name)
            .filter(|l| shapeshift_source_log::LogStore::location(*l) == url.trim_end_matches('/'))
        {
            return Ok(LogAt::Store(log.clone()));
        }
        let log = shapeshift_objstore::log::StoreLog::open(url)?;
        logs.insert(name.to_string(), log.clone());
        Ok(LogAt::Store(log))
    }

    #[cfg(not(feature = "store-log"))]
    fn store_log(&self, _name: &str, url: &str) -> Result<LogAt> {
        bail!("its log is in an object store ({url}): this console was built without one (`--features object_store`)")
    }

    /// The prefixes logs may be kept under (`serve --log-urls`), each checked once here, so a
    /// malformed one stops the console from starting rather than failing every save.
    pub(crate) fn set_log_urls(&self, prefixes: Vec<String>) -> Result<()> {
        for p in &prefixes {
            store_url_ok(p).with_context(|| format!("--log-urls {p}"))?;
            url_parts(p).with_context(|| format!("--log-urls {p}"))?;
        }
        let _ = self.log_urls.set(prefixes);
        Ok(())
    }

    /// The object-store prefixes a connector's log may be kept under; none given, none.
    pub(crate) fn log_urls(&self) -> &[String] {
        self.log_urls.get().map_or(&[], Vec::as_slice)
    }

    /// Let go of `c`'s claim on its log in a store (`writer.json`, if it is still `c`'s). A log
    /// in a store outlives its connector; its claim should not.
    fn release_log(&self, c: &Connector) {
        #[cfg(feature = "store-log")]
        if let (Some(url), Some(writer)) = (&c.log_url, &c.log_writer) {
            // Only under a prefix this console may reach (`serve --log-urls`, as started now).
            let released = match log_url_allowed(url, self.log_urls())
                .and_then(|()| self.store_log(&c.name, url))
            {
                Ok(LogAt::Store(log)) => log.release(writer).map_err(anyhow::Error::from),
                Ok(LogAt::Disk(_)) => Ok(false),
                Err(e) => Err(e),
            };
            if let Err(e) = released {
                tracing::warn!(connector = %c.name, error = format!("{e:#}"), "could not let go of its claim on its log: remove writer.json there before another connector writes it");
            }
        }
        #[cfg(not(feature = "store-log"))]
        let _ = c;
    }

    /// Forget `name`'s log in a store (it was deleted).
    fn forget_log(&self, _name: &str) {
        #[cfg(feature = "store-log")]
        self.store_logs.lock().expect("connectors").remove(_name);
    }

    /// `name`'s log, made if it is not there yet: its id, and on a disk its directory.
    fn make_log(&self, name: &str) -> Result<LogAt> {
        match self.log_at(name)? {
            LogAt::Disk(_) => Ok(LogAt::Disk(shapeshift_source_log::Log::create(
                self.log_dir(name),
            )?)),
            #[cfg(feature = "store-log")]
            LogAt::Store(log) => {
                // Still where this console may keep logs (`serve --log-urls`, as started now).
                log_url_allowed(
                    &shapeshift_source_log::LogStore::location(&log),
                    self.log_urls(),
                )?;
                log.ensure_id()?;
                // One writer per log: claimed when the connector was made. Each seal checks that
                // the claim is still its own (here, and again just before each put) and never
                // makes it again, so a claim removed by hand (to let another writer have the log)
                // stops this one.
                log.check_writer(&self.log_writer(name)?)?;
                Ok(LogAt::Store(log))
            }
        }
    }

    /// Who `name` is as the writer of its log in a store (made with its claim).
    #[cfg(feature = "store-log")]
    fn log_writer(&self, name: &str) -> Result<String> {
        match self.get(name).and_then(|c| c.log_writer) {
            Some(writer) => Ok(writer),
            None => bail!("its log is in a store and it has no writer id: make it again"),
        }
    }

    /// Sealed batches waiting to run, oldest first.
    fn batches(&self, name: &str) -> Vec<PathBuf> {
        let mut out: Vec<PathBuf> = std::fs::read_dir(self.dir(name))
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| e.path())
            .filter(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("batch-") && n.ends_with(".jsonl"))
            })
            .collect();
        out.sort();
        out
    }

    /// Bytes waiting: the open spool and the sealed batches (for a connector with a log, its
    /// segments, and how many).
    fn waiting(&self, name: &str) -> (u64, u64, usize) {
        // A spool staged for its put into a log in a store is still this console's to keep.
        let spool = self
            .spool_file(name)
            .metadata()
            .map(|m| m.len())
            .unwrap_or(0)
            + self
                .staged(name)
                .iter()
                .map(|p| p.metadata().map_or(0, |m| m.len()))
                .sum::<u64>();
        if self.has_log(name) {
            let (segments, bytes) = self.log_usage_or_last(name);
            return (spool, bytes, segments);
        }
        let batches = self.batches(name);
        let sealed = batches
            .iter()
            .map(|p| p.metadata().map(|m| m.len()).unwrap_or(0))
            .sum();
        (spool, sealed, batches.len())
    }

    /// A log's segments and their bytes, counted at most once a [`TICK`].
    /// `Err` when the log cannot be listed (damaged, or unreadable): said in the connector's
    /// `last_error`, and its last count is kept.
    fn log_usage(&self, name: &str) -> std::result::Result<(usize, u64), String> {
        // A log in a store is never listed here: a listing is a request to the store, which a
        // slow one holds for its whole timeout, and this is called on each post, under the spool
        // lock. Its count is the one the flusher lists on a thread of its own.
        #[cfg(feature = "store-log")]
        if self.get(name).is_some_and(|c| c.log_url.is_some()) {
            let live = self.live.lock().expect("connectors");
            let l = live.get(name);
            if let Some(e) = l.and_then(|l| l.log_unlisted.clone()) {
                return Err(e);
            }
            // Not listed yet: the flusher lists it as the console starts, within a tick.
            return Ok(l
                .and_then(|l| l.log_usage)
                .map_or((0, 0), |(n, b, _, _)| (n, b)));
        }
        if let Some((n, b, _, at)) = self
            .live
            .lock()
            .expect("connectors")
            .get(name)
            .and_then(|l| l.log_usage)
        {
            if now_ms() - at < TICK.as_millis() as i64 {
                return Ok((n, b));
            }
        }
        self.relist(name)
    }

    /// List a log now, and keep its count: a failure is said in the connector's `last_error`,
    /// and its last count is kept. A log in a store is listed only by the flusher (once a
    /// [`STORE_TICK`], on a thread of its own) and when its connector is made.
    fn relist(&self, name: &str) -> std::result::Result<(usize, u64), String> {
        let now = now_ms();
        let seals = self
            .live
            .lock()
            .expect("connectors")
            .get(name)
            .map_or(0, |l| l.log_seals);
        let listed = self.list_log(name);
        // Its connector deleted while it was listed (on the flusher's thread): nothing is kept.
        if self.get(name).is_none() {
            return listed
                .map(|(n, b, _)| (n, b))
                .map_err(|e| format!("{LIST_FAILED}: {e}"));
        }
        let mut live = self.live.lock().expect("connectors");
        let l = live.entry(name.to_string()).or_default();
        #[cfg(feature = "store-log")]
        {
            l.log_listed_ms = now;
            l.log_unlisted = listed.as_ref().err().map(|e| format!("{LIST_FAILED}: {e}"));
        }
        match listed {
            Ok(usage) => {
                // A seal since the listing began: its count is already old, so not kept.
                if l.log_seals == seals {
                    l.log_usage = Some((usage.0, usage.1, usage.2, now));
                }
                if l.stats
                    .last_error
                    .as_deref()
                    .is_some_and(|e| e.starts_with(LIST_FAILED))
                {
                    l.stats.last_error = None;
                }
                Ok((usage.0, usage.1))
            }
            Err(e) => {
                let e = format!("{LIST_FAILED}: {e}");
                l.stats.last_error = Some(e.clone());
                Err(e)
            }
        }
    }

    /// Seal `spool` into `log`, and settle what a failed seal leaves. `Ok(sealed)` when the seal
    /// stood (`false`: nothing to seal); `Ok(Err(why))` when it failed and left the spool as it
    /// was (a line in it may not be a JSON object: set aside, it may be sealed again). A seal
    /// that failed after its segment was linked in leaves the spool as that segment under its old
    /// name, and the next post would append to it: settled here, under the same lock, before a
    /// post can come (the seal stands), or, where it cannot be, the connector is poisoned (posts
    /// refused until it is repaired) and `Err` is returned.
    fn seal_settled(
        &self,
        name: &str,
        log: &shapeshift_source_log::Log,
        spool: &Path,
    ) -> Result<std::result::Result<bool, shapeshift_core::ShapeError>> {
        let e = match log.seal(spool) {
            Ok(s) => return Ok(Ok(s.is_some())),
            Err(e) => e,
        };
        match log.recover(spool) {
            Ok(true) => Ok(Ok(true)),
            Ok(false) => Ok(Err(e)),
            Err(r) => {
                tracing::error!(connector = %name, error = %r, "its spool may be a sealed segment: no post is taken until it is repaired");
                self.poisoned
                    .lock()
                    .expect("connectors")
                    .insert(name.to_string());
                Err(e.into())
            }
        }
    }

    /// Move the lines of `spool` that are not JSON objects to `rejected.jsonl` beside it, the
    /// spool rewritten (whole, then renamed over) with the rest: how many were moved. Called with
    /// `spooling` held. A crash between the two leaves the bad lines in both (set aside again on
    /// the next try): `rejected.jsonl` is for a person to look at, and a line twice there costs
    /// nothing. The spool is read whole: it is bounded (posts are refused past four times
    /// `flush_bytes`).
    fn set_aside_bad_lines(&self, name: &str, spool: &Path) -> Result<usize> {
        let text = std::fs::read(spool).with_context(|| format!("reading {}", spool.display()))?;
        let is_object =
            |l: &[u8]| matches!(serde_json::from_slice::<Value>(l), Ok(Value::Object(_)));
        let lines: Vec<&[u8]> = text.split(|b| *b == b'\n').collect();
        let bad: Vec<&[u8]> = lines
            .iter()
            .copied()
            .filter(|l| !l.iter().all(u8::is_ascii_whitespace) && !is_object(l))
            .collect();
        if bad.is_empty() {
            return Ok(0);
        }
        let dir = self.dir(name);
        let mut rejected = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join("rejected.jsonl"))
            .context("opening rejected.jsonl")?;
        for l in &bad {
            rejected.write_all(l)?;
            rejected.write_all(b"\n")?;
        }
        rejected.sync_all()?;
        let tmp = dir.join("spool.jsonl.tmp");
        let mut kept = std::fs::File::create(&tmp).context("rewriting the spool")?;
        for l in lines.iter().filter(|l| is_object(l)) {
            kept.write_all(l)?;
            kept.write_all(b"\n")?;
        }
        kept.sync_all()?;
        std::fs::rename(&tmp, spool).context("rewriting the spool")?;
        sync_dir(&dir).context("syncing the spool directory")?;
        tracing::warn!(connector = %name, lines = bad.len(), "set aside spool lines that are not JSON objects");
        Ok(bad.len())
    }

    /// A log's segments and their bytes, listed now (never the count kept for a tick). A log
    /// that is not there yet holds nothing; one whose directory cannot be looked at is an error,
    /// not an empty log.
    fn list_log(&self, name: &str) -> std::result::Result<(usize, u64, u64), String> {
        let segments = self.segments_now(name)?;
        Ok((
            segments.len(),
            segments.iter().map(|s| s.bytes).sum(),
            segments.last().map_or(0, |s| s.end),
        ))
    }

    /// Where a log ends (the next record's number), from the count kept with its segments.
    fn log_head(&self, name: &str) -> std::result::Result<u64, String> {
        self.log_usage(name)?;
        let usage = self
            .live
            .lock()
            .expect("connectors")
            .get(name)
            .and_then(|l| l.log_usage);
        match usage {
            Some((_, _, head, _)) => Ok(head),
            // A log in a store not listed yet: the flusher lists it within a tick.
            None if self.get(name).is_some_and(|c| c.log_url.is_some()) => {
                Err("its log in the store has not been listed yet".to_string())
            }
            // On a disk, a listing not kept (a seal came while it was taken): listed again.
            None => self
                .list_log(name)
                .map(|(_, _, head)| head)
                .map_err(|e| format!("{LIST_FAILED}: {e}")),
        }
    }

    /// A log's segments, listed now. A log that is not there yet holds none (on a disk, its
    /// directory not there; in a store, nothing under its prefix); one that cannot be looked at
    /// is an error.
    fn segments_now(
        &self,
        name: &str,
    ) -> std::result::Result<Vec<shapeshift_source_log::Segment>, String> {
        match self.log_at(name).map_err(|e| e.to_string())? {
            LogAt::Disk(log) => {
                let dir = log.dir();
                match std::fs::symlink_metadata(dir) {
                    Ok(_) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
                    Err(e) => return Err(format!("{}: {e}", dir.display())),
                }
                log.segments().map_err(|e| e.to_string())
            }
            #[cfg(feature = "store-log")]
            LogAt::Store(log) => {
                // Only under a prefix this console may reach (`serve --log-urls`, as started
                // now): a list narrowed since the connector was made stops its listings too.
                log_url_allowed(
                    &shapeshift_source_log::LogStore::location(&log),
                    self.log_urls(),
                )
                .map_err(|e| format!("{e:#}"))?;
                shapeshift_source_log::LogStore::segments(&log).map_err(|e| e.to_string())
            }
        }
    }

    /// A log's newest segment's bytes (never pruned), listed now. Only a log that is not there
    /// holds none; one that cannot be looked at is an error.
    fn newest_segment(&self, name: &str) -> std::result::Result<u64, String> {
        Ok(self
            .segments_now(name)
            .map_err(|e| format!("{LIST_FAILED}: {e}"))?
            .last()
            .map_or(0, |s| s.bytes))
    }

    /// The most a log's spool holds in one piece, each sealed whole into a segment: the open
    /// spool, or one staged for its put into a store.
    fn spool_whole(&self, name: &str) -> std::result::Result<u64, String> {
        let file = self.spool_file(name);
        let spool = match file.metadata() {
            Ok(m) => m.len(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
            Err(e) => return Err(format!("{}: {e}", file.display())),
        };
        let staged = self
            .staged(name)
            .iter()
            .map(|p| p.metadata().map_or(0, |m| m.len()))
            .max()
            .unwrap_or(0);
        Ok(spool.max(staged))
    }

    /// A log's last count, whether or not it can be listed now.
    fn log_usage_or_last(&self, name: &str) -> (usize, u64) {
        self.log_usage(name).unwrap_or_else(|_| {
            self.live
                .lock()
                .expect("connectors")
                .get(name)
                .and_then(|l| l.log_usage)
                .map_or((0, 0), |(n, b, _, _)| (n, b))
        })
    }

    /// Written owner-only on Unix: it holds connectors' signing secrets.
    fn persist(&self, defs: &[Connector]) -> Result<()> {
        let tmp = self.file.with_extension("json.tmp");
        // Made afresh, so that its mode is the one asked for.
        let _ = std::fs::remove_file(&tmp);
        let bytes = serde_json::to_vec_pretty(defs)?;
        (|| -> std::io::Result<()> {
            let mut opts = std::fs::OpenOptions::new();
            opts.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt as _;
                opts.mode(0o600);
            }
            let mut f = opts.open(&tmp)?;
            f.write_all(&bytes)?;
            f.sync_all()
        })()
        .with_context(|| format!("writing {}", tmp.display()))?;
        std::fs::rename(&tmp, &self.file)
            .with_context(|| format!("replacing {}", self.file.display()))?;
        // The rename on disk too: a signing secret shown once must be the one that stands. The
        // file is replaced by now, so a failure here is said, not returned: the definitions in
        // memory must be the ones on disk.
        if let Some(dir) = self.file.parent() {
            if let Err(e) = sync_dir(dir) {
                tracing::error!(dir = %dir.display(), error = %e, "connectors.json replaced, its directory not synced");
            }
        }
        Ok(())
    }

    /// Seal into a log in a store. The spool is staged (renamed aside whole, its bad lines set
    /// aside first) under the spool lock, which is quick, and put with no lock held, posts going
    /// on into a new spool meanwhile. A staged spool from before (its put failed, or the console
    /// stopped) is put first, and a new one is staged only once it stands. One store seal at a
    /// time per connector. A failure leaves the staged spool for the next try: nothing is
    /// poisoned, as the spool posts append to is never the one being put. The log's claim is
    /// checked as the seal begins and again just before each put, after the spool was staged: a
    /// claim removed meanwhile stops the seal, its staged spool kept, so nothing posted after
    /// the claim was removed is put.
    #[cfg(feature = "store-log")]
    fn seal_into_store(&self, name: &str) -> Result<bool> {
        let one = self.seal_lock(name);
        let _one = one.lock().expect("connectors");
        // Deleted while this waited (a delete holds this lock as it goes): nothing to seal.
        if !self.get(name).is_some_and(|c| c.log_url.is_some()) {
            return Ok(false);
        }
        let LogAt::Store(log) = self.make_log(name)? else {
            bail!("its log is not in a store");
        };
        let writer = self.log_writer(name)?;
        let intent = self.intent_file(name);
        // The count goes on by what was put, with no listing (a request): the flusher lists the
        // log again on its tick, for what its reader pruned. A segment the count holds already
        // (a seal cut short, settled after a listing saw it) is not counted twice.
        let mark = |s: &shapeshift_source_log::Segment| {
            let mut live = self.live.lock().expect("connectors");
            let l = live.entry(name.to_string()).or_default();
            if let Some((n, b, head, at)) = l.log_usage {
                if s.end > head {
                    l.log_usage = Some((n + 1, b + s.bytes, s.end, at));
                }
            }
            l.log_seals += 1;
            l.stats.batches += 1;
        };
        let mut sealed = 0u64;
        let left = self.staged(name);
        if left.is_empty() {
            // An intent whose staged spool went (a seal cut short after its put stood): stale.
            let _ = std::fs::remove_file(&intent);
        }
        for staged in left {
            if let Some(s) = log.seal_staged(&staged, &intent, &writer)? {
                sealed += 1;
                mark(&s);
            }
        }
        let (staged, set_aside) = {
            let _s = self.spooling.lock().expect("connectors");
            if self.poisoned.lock().expect("connectors").contains(name) {
                bail!("its spool holds a partial post that could not be rolled back: repair spool/{name}/spool.jsonl, or delete the connector with discard");
            }
            let spool = self.spool_file(name);
            if spool.metadata().map_or(true, |m| m.len() == 0) {
                (None, 0)
            } else {
                // The spool is about to be rewritten or staged: its posts' journal lines are
                // the old spool's from here on.
                self.reset_journal(name)?;
                // A line that is not a JSON object is set aside (and said) before the spool is
                // staged: a segment cannot be mended once sealed.
                let (records, set_aside) = match shapeshift_source_log::spool_records(&spool) {
                    Ok(r) => (r, 0),
                    Err(e) => match self.set_aside_bad_lines(name, &spool)? {
                        0 => return Err(e.into()),
                        n => (
                            shapeshift_source_log::spool_records(&spool).with_context(|| {
                                format!(
                                    "{n} line(s) of its spool were set aside in \
                                     spool/{name}/rejected.jsonl first"
                                )
                            })?,
                            n,
                        ),
                    },
                };
                let staged = if records == 0 {
                    // Blank lines only: nothing to seal, nothing to keep trying.
                    std::fs::remove_file(&spool)
                        .with_context(|| format!("removing {}", spool.display()))?;
                    None
                } else {
                    let staged = shapeshift_objstore::log::staged_name(&spool);
                    std::fs::rename(&spool, &staged)
                        .with_context(|| format!("staging {}", spool.display()))?;
                    Some(staged)
                };
                sync_dir(&self.dir(name)).context("syncing the spool directory")?;
                let mut live = self.live.lock().expect("connectors");
                live.entry(name.to_string()).or_default().oldest_ms = None;
                (staged, set_aside)
            }
        };
        if let Some(staged) = staged {
            if let Some(s) = log.seal_staged(&staged, &intent, &writer)? {
                sealed += 1;
                mark(&s);
            }
        }
        let mut live = self.live.lock().expect("connectors");
        let l = live.entry(name.to_string()).or_default();
        l.retry_at_ms = 0;
        // This seal's own outcome replaces an earlier seal's message, as on a disk.
        let seals = |e: &str| e.starts_with(SEAL_FAILED) || e.contains(SET_ASIDE);
        if set_aside > 0 {
            l.stats.last_error = Some(format!(
                "{set_aside} {SET_ASIDE}: set aside in spool/{name}/rejected.jsonl, not sealed"
            ));
        } else if l.stats.last_error.as_deref().is_some_and(seals) {
            l.stats.last_error = None;
        }
        Ok(sealed > 0)
    }

    /// Seal the open spool into a batch (or a log's segment), if it has anything.
    fn seal(&self, name: &str) -> Result<bool> {
        #[cfg(feature = "store-log")]
        if self.get(name).is_some_and(|c| c.log_url.is_some()) {
            return self.seal_into_store(name);
        }
        let _s = self.spooling.lock().expect("connectors");
        if self.poisoned.lock().expect("connectors").contains(name) {
            bail!("its spool holds a partial post that could not be rolled back: repair spool/{name}/spool.jsonl, or delete the connector with discard");
        }
        let spool = self.spool_file(name);
        match spool.metadata() {
            Ok(m) if m.len() > 0 => {}
            _ => {
                // Nothing to seal. A seal said to have failed may have sealed after all (its
                // rename done, a sync after it not): its error goes with the spool.
                let mut live = self.live.lock().expect("connectors");
                if let Some(l) = live.get_mut(name) {
                    l.oldest_ms = None;
                    if l.stats
                        .last_error
                        .as_deref()
                        .is_some_and(|e| e.starts_with(SEAL_FAILED))
                    {
                        l.stats.last_error = None;
                        l.log_usage = None;
                        l.log_seals += 1;
                    }
                }
                return Ok(false);
            }
        }
        // The spool is about to be sealed, rewritten or removed: its posts' journal lines are the
        // old spool's from here on.
        self.reset_journal(name)?;
        if self.has_log(name) {
            // The next segment of its log, numbered on from where the log ends; renamed in
            // whole, so the log never holds part of one.
            // On a disk: a log in a store is sealed by `seal_into_store` alone (above), its
            // spool staged under the spool lock and put with none held.
            // (A build without stores has no other arm.)
            #[cfg_attr(
                not(feature = "store-log"),
                allow(clippy::infallible_destructuring_match)
            )]
            let log = match self.make_log(name)? {
                LogAt::Disk(log) => log,
                #[cfg(feature = "store-log")]
                LogAt::Store(_) => bail!("its log is in a store, sealed through a staged spool"),
            };
            // A count listed from here on may miss this seal's segment: not kept past it.
            {
                let mut live = self.live.lock().expect("connectors");
                let l = live.entry(name.to_string()).or_default();
                l.log_usage = None;
                l.log_seals += 1;
            }
            // A line that is not a JSON object (a post's write that failed and could not be
            // cut back) would stop the log for good once sealed: the seal refuses the spool,
            // and its bad lines are set aside (and said) before it is sealed again.
            let (sealed, set_aside) = match self.seal_settled(name, &log, &spool)? {
                Ok(sealed) => (sealed, 0),
                // The seal failed, the spool as it was: its bad lines set aside, and sealed again.
                Err(e) => match self.set_aside_bad_lines(name, &spool)? {
                    0 => return Err(e.into()),
                    n => {
                        // Said with the seal's error, so the lines set aside are not lost from
                        // view behind it.
                        let aside = || {
                            format!(
                                "{n} line(s) of its spool were set aside in \
                                 spool/{name}/rejected.jsonl first"
                            )
                        };
                        match self.seal_settled(name, &log, &spool) {
                            Ok(Ok(sealed)) => (sealed, n),
                            Ok(Err(e)) => return Err(anyhow::Error::from(e).context(aside())),
                            Err(e) => return Err(e.context(aside())),
                        }
                    }
                },
            };
            if !sealed {
                // Blank lines only (nothing to seal, nothing to keep trying), or a seal cut short
                // that this one finished, the spool gone already.
                match std::fs::remove_file(&spool) {
                    Ok(()) => sync_dir(&self.dir(name)).context("syncing the spool directory")?,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => {
                        return Err(e).with_context(|| format!("removing {}", spool.display()))
                    }
                }
            }
            let mut live = self.live.lock().expect("connectors");
            let l = live.entry(name.to_string()).or_default();
            l.oldest_ms = None;
            l.log_usage = None;
            l.log_seals += 1;
            l.retry_at_ms = 0;
            if sealed {
                l.stats.batches += 1;
            }
            // This seal's own outcome replaces an earlier seal's message; another error (a bad
            // post, a log that could not be listed) stays until its own cause clears it.
            let seals = |e: &str| e.starts_with(SEAL_FAILED) || e.contains(SET_ASIDE);
            if set_aside > 0 {
                l.stats.last_error = Some(format!(
                    "{set_aside} {SET_ASIDE}: set aside in spool/{name}/rejected.jsonl, not sealed"
                ));
            } else if l.stats.last_error.as_deref().is_some_and(seals) {
                l.stats.last_error = None;
            }
            return Ok(sealed);
        }
        // Batch names sort by when they were sealed (zero-padded), then a random part.
        let batch = self.dir(name).join(format!(
            "batch-{:016}-{}.jsonl",
            now_ms(),
            &uuid::Uuid::new_v4().simple().to_string()[..6]
        ));
        std::fs::rename(&spool, &batch).with_context(|| format!("sealing {}", spool.display()))?;
        sync_dir(&self.dir(name)).context("syncing the spool directory")?;
        let mut live = self.live.lock().expect("connectors");
        let l = live.entry(name.to_string()).or_default();
        l.oldest_ms = None;
        l.stats.batches += 1;
        Ok(true)
    }
}

impl Connectors {
    /// Append `text` (a post's records, `id` its id if it named itself) to the open spool and
    /// make it durable: the file synced, and on Unix the directories whose entries it created.
    /// First its line in the post journal, synced: where its records go in the spool, and its id.
    /// A console stopped while writing them finds them short of where the line says they end, and
    /// cuts them back when it starts (never acknowledged: the producer sends them again); a post
    /// that stands is remembered by its id across a restart. On failure, what was written of the
    /// post is cut off again (durably), its journal line too, so a refused post never lands; if
    /// even that fails, the connector is poisoned. Called with `spooling` held.
    fn append(&self, name: &str, id: Option<&str>, text: &[u8]) -> Result<()> {
        let dir = self.dir(name);
        let new_dir = !dir.exists();
        std::fs::create_dir_all(&dir)?;
        if new_dir {
            sync_dir(&self.spool)?;
        }
        let path = self.spool_file(name);
        let existed = path.exists();
        let before = path.metadata().map(|m| m.len()).unwrap_or(0);
        let journal = self.journal_file(name);
        let journal_before = journal.metadata().map(|m| m.len()).unwrap_or(0);
        let poison = |what: &str, e: &std::io::Error| {
            tracing::error!(connector = %name, error = %e, "could not roll back {what}");
            self.poisoned
                .lock()
                .expect("connectors")
                .insert(name.to_string());
        };
        let entry = JournalEntry {
            from: Some(before),
            to: Some(before + text.len() as u64),
            id: id.map(str::to_string),
            reset: false,
        };
        if let Err(e) = append_line(&journal, &entry, &dir) {
            if let Err(r) = cut_back(&journal, journal_before) {
                poison("a partial post journal line", &r);
            }
            return Err(e.into());
        }
        let wrote = (|| -> std::io::Result<()> {
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)?;
            f.write_all(text)?;
            f.sync_all()?;
            if !existed {
                sync_dir(&dir)?;
            }
            Ok(())
        })();
        if let Err(e) = wrote {
            // Its journal line goes too: a post that never landed is not one a retry repeats.
            if let Err(r) =
                cut_back(&path, before).and_then(|()| cut_back(&journal, journal_before))
            {
                poison("a partial post", &r);
            }
            return Err(e.into());
        }
        // Remembered as its journal line is: the two go together.
        let mut live = self.live.lock().expect("connectors");
        let l = live.entry(name.to_string()).or_default();
        l.journal_lines += 1;
        if let Some(id) = id {
            remember(l, name, id.to_string());
        }
        Ok(())
    }

    /// Before the open spool is replaced (sealed, staged, rewritten or removed): a reset in its
    /// post journal, so that the lines before it, which say where posts went in the old spool,
    /// are never taken for the new one's. Their ids are kept. A journal past twice
    /// [`DEDUPE_KEEP`] lines is rewritten with the ids remembered now and a reset. Called with
    /// `spooling` held, so no post is being written.
    fn reset_journal(&self, name: &str) -> Result<()> {
        let path = self.journal_file(name);
        if !path.exists() {
            return Ok(());
        }
        let dir = self.dir(name);
        let (lines, ids) = {
            let live = self.live.lock().expect("connectors");
            let l = live.get(name);
            (
                l.map_or(0, |l| l.journal_lines),
                l.map(|l| {
                    l.seen
                        .iter()
                        .chain(l.signed_seen.iter().map(|(id, _)| id))
                        .cloned()
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default(),
            )
        };
        let reset = JournalEntry {
            reset: true,
            ..JournalEntry::default()
        };
        // Rewritten once it holds twice what is remembered (and never under twice
        // [`DEDUPE_KEEP`]): a rewrite of the ids alone, then, is short of the next one.
        let written = if lines > 2 * DEDUPE_KEEP.max(ids.len()) {
            let mut entries: Vec<JournalEntry> = ids
                .into_iter()
                .map(|id| JournalEntry {
                    id: Some(id),
                    ..JournalEntry::default()
                })
                .collect();
            entries.push(reset);
            rewrite_journal(&path, &entries, &dir).map(|()| entries.len())
        } else {
            append_line(&path, &reset, &dir).map(|()| lines + 1)
        };
        let n = written.with_context(|| format!("writing {}", path.display()))?;
        self.live
            .lock()
            .expect("connectors")
            .entry(name.to_string())
            .or_default()
            .journal_lines = n;
        Ok(())
    }

    /// When the console starts, before anything writes: the post a process was writing when it
    /// stopped, its records short of where its journal line says they end, is cut back to where
    /// they began and its line dropped (never acknowledged: the producer sends it again). A line
    /// cut short is a journal line whose post never began: dropped. A spool that ends before the
    /// last post began has lost records the console acknowledged: the posts whose records it no
    /// longer holds are forgotten, so their retries are taken. The ids of the posts that stand
    /// are remembered again (the last [`DEDUPE_KEEP`]). The bytes cut from the spool.
    fn recover_journal(&self, name: &str) -> Result<u64> {
        let path = self.journal_file(name);
        let text = match std::fs::read(&path) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
        };
        let torn = !text.is_empty() && !text.ends_with(b"\n");
        let mut entries = Vec::new();
        let mut lines: Vec<&[u8]> = text.split(|b| *b == b'\n').collect();
        // After the last newline: empty, or a line cut short.
        lines.pop();
        for (i, line) in lines.iter().enumerate() {
            if line.iter().all(u8::is_ascii_whitespace) {
                continue;
            }
            let e: JournalEntry = serde_json::from_slice(line).with_context(|| {
                format!("line {} of {} is not a journal line", i + 1, path.display())
            })?;
            entries.push(e);
        }
        let spool = self.spool_file(name);
        let len = match spool.metadata() {
            Ok(m) => m.len(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
            Err(e) => return Err(e).with_context(|| format!("reading {}", spool.display())),
        };
        // Only the last post since the last reset can be unfinished: posts are written one at a
        // time, each whole before the next begins.
        let since = entries.iter().rposition(|e| e.reset).map_or(0, |i| i + 1);
        let mut cut = 0;
        let mut dropped = false;
        if let Some((i, (from, to))) = entries
            .iter()
            .enumerate()
            .skip(since)
            .rev()
            .find_map(|(i, e)| Some((i, (e.from?, e.to?))))
        {
            if len < to {
                if len >= from {
                    if len > from {
                        cut_back(&spool, from)
                            .with_context(|| format!("cutting back {}", spool.display()))?;
                        cut = len - from;
                    }
                    entries.remove(i);
                    dropped = true;
                } else {
                    // The spool ends before this post began: cut short outside the console, or
                    // a write its file system lost. The posts since the last reset whose records
                    // it no longer holds are forgotten, ids and all, so a retry of one is taken
                    // again rather than answered as a post already taken. The journal as it was
                    // is kept beside it first (`posts.jsonl.<ms>.bak`): a spool that comes back
                    // whole (a volume mounted late, a copy restored) can be put back with it.
                    // A name of its own: another copy made the same millisecond is kept too.
                    let ms = crate::runs::now_ms();
                    let bak = (0..)
                        .map(|n| match n {
                            0 => self.dir(name).join(format!("{JOURNAL}.{ms}.bak")),
                            n => self.dir(name).join(format!("{JOURNAL}.{ms}-{n}.bak")),
                        })
                        .find(|p| !p.exists())
                        .expect("a name not taken");
                    // Kept or not at all: a copy that cannot be written (a full disk) stops
                    // the recovery, and the connector takes no post, rather than forget posts
                    // with nothing kept of them.
                    write_synced(&bak, &text, &self.dir(name))
                        .with_context(|| format!("keeping {}", bak.display()))?;
                    let before = entries.len();
                    // This post, then any before it since the reset that end past the spool.
                    // (`i` is at or past `since`: the post was looked for there. A line with no
                    // `to` is a reset or a remembered id, never a post: posts are written with
                    // both ends.)
                    entries.remove(i);
                    let mut at = 0;
                    entries.retain(|e| {
                        let keep = at < since || !e.to.is_some_and(|t| t > len);
                        at += 1;
                        keep
                    });
                    dropped = true;
                    tracing::error!(
                        connector = %name, spool = len, from, forgotten = before - entries.len(),
                        kept = %bak.display(),
                        "the spool is shorter than its post journal says: posts it acknowledged \
                         are lost, and are forgotten so a retry of one is taken again"
                    );
                }
            }
        }
        if torn || dropped {
            rewrite_journal(&path, &entries, &self.dir(name))
                .with_context(|| format!("rewriting {}", path.display()))?;
        }
        let mut live = self.live.lock().expect("connectors");
        let l = live.entry(name.to_string()).or_default();
        l.journal_lines = entries.len();
        for id in entries.into_iter().filter_map(|e| e.id) {
            remember(l, name, id);
        }
        Ok(cut)
    }
}

/// A post's id remembered by connector `name` (see [`remember_at`]). Signed posts' ids the cap
/// sent early are said in the console's log, with how many, once a minute.
fn remember(l: &mut Live, name: &str, id: String) {
    let now = now_ms();
    l.signed_early += remember_at(l, id, now);
    if l.signed_early > 0 && now - l.signed_cap_said_ms >= 60_000 {
        tracing::warn!(
            connector = name,
            early = l.signed_early,
            kept = SEEN_CAP,
            "signed posts came faster than their ids can be kept ten minutes: the oldest went \
             sooner, and a copy of one sent again within its signature's window would be taken \
             again (said once a minute)"
        );
        l.signed_cap_said_ms = now;
        l.signed_early = 0;
    }
}

/// [`remember`] as of `now`. A post with no signature: its id among the last [`DEDUPE_KEEP`]. A
/// signed post's: for [`SIGNED_KEEP_MS`] whatever the count, as a copy of it, its signature still
/// good, must not be taken again (up to [`SEEN_CAP`] of them; one sent sooner by the cap is said).
/// An id read back from the journal when the console starts is remembered from then: kept a
/// little longer than its signature could be good, never less. Returns how many signed ids the
/// cap sent before their time.
fn remember_at(l: &mut Live, id: String, now: i64) -> u64 {
    if !l.seen_set.insert(id.clone()) {
        return 0;
    }
    if !id.starts_with(SIGNED_ID) {
        l.seen.push_back(id);
        while l.seen.len() > DEDUPE_KEEP {
            if let Some(old) = l.seen.pop_front() {
                l.seen_set.remove(&old);
            }
        }
        return 0;
    }
    l.signed_seen.push_back((id, now));
    let mut early = 0u64;
    while let Some((_, at)) = l.signed_seen.front() {
        // Either way from the clock: one that stepped back keeps nothing past the window.
        let young = now.abs_diff(*at) < SIGNED_KEEP_MS.unsigned_abs();
        if young && l.signed_seen.len() <= SEEN_CAP {
            break;
        }
        early += u64::from(young);
        if let Some((old, _)) = l.signed_seen.pop_front() {
            l.seen_set.remove(&old);
        }
    }
    early
}

/// Append `entry` to the post journal at `path` as one line, synced (and `dir`, when the journal
/// is new).
fn append_line(path: &Path, entry: &JournalEntry, dir: &Path) -> std::io::Result<()> {
    let existed = path.exists();
    let mut line = serde_json::to_vec(entry).map_err(std::io::Error::other)?;
    line.push(b'\n');
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?;
    f.write_all(&line)?;
    f.sync_all()?;
    if !existed {
        sync_dir(dir)?;
    }
    Ok(())
}

/// `bytes` written to a new file at `path` and synced, and its directory (`dir`) too.
fn write_synced(path: &Path, bytes: &[u8], dir: &Path) -> std::io::Result<()> {
    // A new file, never one replaced: what is there already is kept.
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    sync_dir(dir)
}

/// The post journal at `path` written again as `entries`: whole, then renamed over, synced.
fn rewrite_journal(path: &Path, entries: &[JournalEntry], dir: &Path) -> std::io::Result<()> {
    let tmp = path.with_extension("jsonl.tmp");
    let mut text = Vec::new();
    for e in entries {
        text.extend(serde_json::to_vec(e).map_err(std::io::Error::other)?);
        text.push(b'\n');
    }
    let mut f = std::fs::File::create(&tmp)?;
    f.write_all(&text)?;
    f.sync_all()?;
    std::fs::rename(&tmp, path)?;
    sync_dir(dir)
}

/// `path` cut back to `len` bytes, synced; one that is not there is left so. A fresh handle: one
/// opened to append cannot truncate everywhere (Windows).
fn cut_back(path: &Path, len: u64) -> std::io::Result<()> {
    let f = match std::fs::OpenOptions::new().write(true).open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    f.set_len(len)?;
    f.sync_all()
}

/// Whether `url` names a place in an object store a log can be kept in.
#[cfg(feature = "store-log")]
fn store_url_ok(url: &str) -> Result<()> {
    if !shapeshift_objstore::is_object_url(url) {
        bail!("log_url is an object store's URL: s3://, gs://, az:// or file://");
    }
    Ok(())
}

/// A URL's scheme, host, port and path segments, as parsed.
type UrlParts = (String, Option<String>, Option<u16>, Vec<String>);

/// A log URL's scheme, host, port and path segments, as parsed. Compared so, segment by
/// segment, and with no `.` or `..` segment anywhere (written plainly or %-encoded): a URL is
/// resolved before it is used, and a dot segment would carry it out from under its prefix.
fn url_parts(u: &str) -> Result<UrlParts> {
    let raw_path = u.split_once("://").map_or(u, |(_, rest)| rest);
    // Nothing a store's own reading of the string could take otherwise: no query, no
    // fragment, no encoded separator.
    let lower = raw_path.to_ascii_lowercase();
    if ["?", "#", "%2f", "%5c"].iter().any(|c| lower.contains(c)) {
        bail!("{u}: a log's URL may not hold `?`, `#` or an encoded `/` or `\\`");
    }
    for seg in raw_path.split(['/', '\\']) {
        let decoded = seg.to_ascii_lowercase().replace("%2e", ".");
        if decoded == "." || decoded == ".." {
            bail!("{u}: a log's URL may not hold a `.` or `..` segment");
        }
    }
    let parsed = url::Url::parse(u).map_err(|e| anyhow::anyhow!("{u}: {e}"))?;
    let segments = parsed
        .path_segments()
        .map(|s| s.filter(|s| !s.is_empty()).map(str::to_string).collect())
        .unwrap_or_default();
    Ok((
        parsed.scheme().to_string(),
        parsed.host_str().map(str::to_string),
        parsed.port(),
        segments,
    ))
}

/// Whether `url` is under a prefix the console was started with (`serve --log-urls`): the
/// console has no login, so whoever reaches it would otherwise choose where it writes, with the
/// store credentials it holds.
fn log_url_allowed(url: &str, prefixes: &[String]) -> Result<()> {
    if prefixes.is_empty() {
        bail!(
            "a connector's log in an object store is kept only under a prefix the console is \
             started with (`serve --log-urls`), and it was started with none"
        );
    }
    let (scheme, host, port, path) = url_parts(url)?;
    let mut allowed = false;
    for p in prefixes {
        let (ps, ph, pp, ppath) = url_parts(p)?;
        if ps == scheme && ph == host && pp == port && path.starts_with(&ppath) {
            allowed = true;
        }
    }
    if !allowed {
        bail!(
            "{url} is not under a prefix this console keeps logs in ({})",
            prefixes.join(", ")
        );
    }
    Ok(())
}

/// This console's id in `file`, if it has one. One another save is writing in place (on a
/// filesystem without hard links) may be empty or partly written for a moment: waited for, a
/// second at most, until it holds a whole id.
#[cfg(feature = "store-log")]
fn read_console_id(file: &Path) -> Result<Option<String>> {
    for _ in 0..100 {
        match std::fs::read_to_string(file) {
            Ok(s) if uuid::Uuid::parse_str(s.trim()).is_ok() => {
                return Ok(Some(s.trim().to_string()))
            }
            Ok(_) => std::thread::sleep(Duration::from_millis(10)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e).with_context(|| format!("reading {}", file.display())),
        }
    }
    bail!(
        "{} holds no console id: remove it, and a new one is made",
        file.display()
    )
}

/// Make `file` hold a new id, unless one is there: `true` when this made it. Of two making it
/// at once, one id stands.
#[cfg(feature = "store-log")]
fn make_console_id(dir: &Path, file: &Path) -> std::io::Result<bool> {
    let id = uuid::Uuid::new_v4().to_string();
    match link_id(dir, file, &id) {
        Ok(made) => Ok(made),
        // A filesystem without hard links.
        Err(_) => write_id_in_place(dir, file, &id),
    }
}

/// `id` written whole under a name of its own and linked in as `file`, only if no id is there.
#[cfg(feature = "store-log")]
fn link_id(dir: &Path, file: &Path, id: &str) -> std::io::Result<bool> {
    let tmp = dir.join(format!("console-id.{}.tmp", uuid::Uuid::new_v4().simple()));
    let made = (|| -> std::io::Result<bool> {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(id.as_bytes())?;
        f.sync_all()?;
        match std::fs::hard_link(&tmp, file) {
            Ok(()) => sync_dir(dir).map(|()| true),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
            Err(e) => Err(e),
        }
    })();
    let _ = std::fs::remove_file(&tmp);
    made
}

/// `id` written in place as `file`, only if no id is there (`read_console_id` waits out the
/// moment it is empty).
#[cfg(feature = "store-log")]
fn write_id_in_place(dir: &Path, file: &Path, id: &str) -> std::io::Result<bool> {
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(file)
    {
        Ok(mut f) => {
            f.write_all(id.as_bytes())?;
            f.sync_all()?;
            sync_dir(dir).map(|()| true)
        }
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
        Err(e) => Err(e),
    }
}

/// A new connector's claim on its log in a store, made before the connector is written down,
/// and let go when dropped unless the connector was made (`kept`).
#[cfg(feature = "store-log")]
struct Claim {
    log: shapeshift_objstore::log::StoreLog,
    writer: String,
    kept: bool,
}

#[cfg(feature = "store-log")]
impl Claim {
    /// Claim the log at `url` (made, if it is not there yet) for `writer`: refused if another
    /// writer holds it, or if the store does not honour conditional creates. Already
    /// `writer`'s, it stands.
    fn take(url: &str, writer: String) -> Result<Claim> {
        let log = shapeshift_objstore::log::StoreLog::open(url)?;
        log.ensure_id()?;
        log.claim(&writer)?;
        Ok(Claim {
            log,
            writer,
            kept: false,
        })
    }
}

#[cfg(feature = "store-log")]
impl Drop for Claim {
    fn drop(&mut self) {
        if self.kept {
            return;
        }
        if let Err(e) = self.log.release(&self.writer) {
            tracing::warn!(
                log = %shapeshift_source_log::LogStore::location(&self.log), error = %e,
                "could not let go of a claim made for a connector that was not made: remove \
                 writer.json there before another connector writes the log"
            );
        }
    }
}

#[cfg(not(feature = "store-log"))]
fn store_url_ok(url: &str) -> Result<()> {
    bail!("a log in an object store ({url}) needs a console built with `--features object_store`")
}

/// Where a connector's log is: its own directory under the spool, or a prefix in an object
/// store (`log_url`).
enum LogAt {
    Disk(shapeshift_source_log::Log),
    #[cfg(feature = "store-log")]
    Store(shapeshift_objstore::log::StoreLog),
}

impl LogAt {
    /// Settle a seal cut short (see `Log::recover`).
    fn recover(&self, spool: &Path) -> shapeshift_core::Result<bool> {
        match self {
            LogAt::Disk(log) => log.recover(spool),
            // Nothing to settle on the spool: a seal into a store puts a staged copy, which the
            // next seal finishes (`StoreLog::seal_staged`).
            #[cfg(feature = "store-log")]
            LogAt::Store(_) => Ok(false),
        }
    }
}

/// Cut `file` back to the end of its last whole line, durably: what follows it is a write that
/// never finished. The bytes cut (0 when it ends a line, is empty or is not there).
fn cut_torn_tail(file: &Path) -> std::io::Result<u64> {
    use std::io::{Read as _, Seek as _, SeekFrom};
    let mut f = match std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(file)
    {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e),
    };
    let len = f.metadata()?.len();
    // Back from the end a block at a time, to the last newline.
    let mut end = len;
    let mut buf = vec![0u8; 64 * 1024];
    let keep = loop {
        if end == 0 {
            break 0;
        }
        let start = end.saturating_sub(buf.len() as u64);
        let n = (end - start) as usize;
        f.seek(SeekFrom::Start(start))?;
        f.read_exact(&mut buf[..n])?;
        if let Some(i) = buf[..n].iter().rposition(|b| *b == b'\n') {
            break start + i as u64 + 1;
        }
        end = start;
    };
    if keep == len {
        return Ok(0);
    }
    // A last record whole but for its newline (a spool written otherwise than this console
    // writes one): ended, not cut.
    if len - keep <= MAX_POST as u64 {
        let mut tail = vec![0u8; (len - keep) as usize];
        f.seek(SeekFrom::Start(keep))?;
        f.read_exact(&mut tail)?;
        if matches!(serde_json::from_slice::<Value>(&tail), Ok(Value::Object(_))) {
            f.seek(SeekFrom::End(0))?;
            f.write_all(b"\n")?;
            f.sync_all()?;
            return Ok(0);
        }
    }
    f.set_len(keep)?;
    f.sync_all()?;
    Ok(len - keep)
}

/// Make a directory's entries durable (a new file, a rename). Unix only: elsewhere the file
/// system offers no such call.
fn sync_dir(dir: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    std::fs::File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

// ---- the ingest listener ------------------------------------------------------------

/// Parse a post into records: NDJSON objects, an array of objects, or one object.
fn records(body: &[u8]) -> Result<Vec<Value>, String> {
    let text = std::str::from_utf8(body).map_err(|_| "the body is not UTF-8".to_string())?;
    if text.trim().is_empty() {
        return Err("the body is empty".into());
    }
    if let Ok(v) = serde_json::from_str::<Value>(text) {
        return match v {
            Value::Object(_) => Ok(vec![v]),
            Value::Array(items) => {
                for (i, it) in items.iter().enumerate() {
                    if !it.is_object() {
                        return Err(format!("element {i} of the array is not a JSON object"));
                    }
                }
                Ok(items)
            }
            _ => Err("the body is not a JSON object, an array of them, or NDJSON".into()),
        };
    }
    let mut out = Vec::new();
    for (n, line) in text.lines().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        match serde_json::from_str::<Value>(line) {
            Ok(v) if v.is_object() => out.push(v),
            _ => return Err(format!("line {} is not a JSON object", n + 1)),
        }
    }
    Ok(out)
}

fn refuse(ctx: &Ctx, name: &str, status: u16, msg: impl Into<String>) -> Response {
    let msg = msg.into();
    let mut live = ctx.connectors().live.lock().expect("connectors");
    let l = live.entry(name.to_string()).or_default();
    l.stats.refused += 1;
    // A bad post is worth showing. A wrong token is not (anyone can send one), and
    // backpressure is a symptom: the cause the flusher recorded stays on screen.
    if status == 400 || status == 500 {
        l.stats.last_error = Some(msg.clone());
    }
    Response::error(status, msg)
}

/// The ingest listener's only route: `POST /v1/ingest/<connector>`.
pub fn ingest_route(ctx: &Ctx, req: &Request) -> Response {
    let Some(name) = req.path.strip_prefix("/v1/ingest/") else {
        return Response::error(404, "not found");
    };
    let name = name.split(['?', '#']).next().unwrap_or("");
    if req.method != "POST" {
        return Response::error(405, "POST records to this URL");
    }
    let cs = ctx.connectors();
    let Some(c) = cs.get(name) else {
        return Response::error(404, "no such connector");
    };
    // The token, or a signature with the connector's signing secret, checked before anything
    // about the body is said. A post that names a token is held to it.
    let token = req
        .header("authorization")
        .and_then(|h| h.strip_prefix("Bearer "))
        .map(str::trim)
        .unwrap_or("");
    let signed = match (&c.webhook_secret, token.is_empty()) {
        (Some(secret), true) if req.header("webhook-signature").is_some() => {
            let now_s = now_ms() / 1000;
            match webhook_verified(
                &secret.0,
                req.header("webhook-id"),
                req.header("webhook-timestamp"),
                req.header("webhook-signature"),
                &req.body,
                now_s,
            ) {
                Ok(id) => Some(id),
                // Said in the console's log (a sender's clock five minutes out is the usual
                // cause), and answered as any post without its credentials is: a caller is not
                // told whether the connector has a signing secret.
                Err(why) => {
                    // At most once a minute a connector: anyone may send a signed post.
                    let say = {
                        let mut live = cs.live.lock().expect("connectors");
                        let l = live.entry(name.to_string()).or_default();
                        let due = now_ms() - l.signed_refused_said_ms >= 60_000;
                        if due {
                            l.signed_refused_said_ms = now_ms();
                        }
                        due
                    };
                    if say {
                        tracing::warn!(connector = %name, why, "a signed post refused (said once a minute)");
                    }
                    return refuse(ctx, name, 401, UNAUTHORIZED);
                }
            }
        }
        _ => None,
    };
    if signed.is_none() && (token.is_empty() || sha256_hex(token.as_bytes()) != c.token_sha256) {
        return refuse(ctx, name, 401, UNAUTHORIZED);
    }
    let recs = match records(&req.body) {
        Ok(r) => r,
        Err(e) => return refuse(ctx, name, 400, e),
    };
    // A retry of a post that named itself is acknowledged and not added. A signed post is named
    // by its `webhook-id`, whatever else it says: the signature covers that id, and no other
    // header, so a signed post sent again under another `Idempotency-Key` is still the post.
    // (Kept apart from the ids a producer with the token names its posts by: a line break, which
    // no header's value holds.)
    let id = signed
        .as_deref()
        .map(|id| format!("{SIGNED_ID}{id}"))
        .or_else(|| {
            ["ce-id", "x-dagron-event-id", "idempotency-key"]
                .iter()
                .find_map(|h| req.header(h))
                .map(str::to_string)
        })
        .map(|id| format!("{id}/{}", sha256_hex(&req.body)));
    // Check, append and record under one lock, so a concurrent retry, a seal or a delete of
    // this connector waits for this post, and this post sees what they did.
    let _s = cs.spooling.lock().expect("connectors");
    // Deleted, or deleted and made again with another token, since the check above; or, for a
    // signed post, its secret changed meanwhile.
    let same = |now: &Connector| {
        now.token_sha256 == c.token_sha256
            && (signed.is_none() || now.webhook_secret == c.webhook_secret)
    };
    if !cs.get(name).is_some_and(|now| same(&now)) {
        return Response::error(404, "no such connector");
    }
    if cs.poisoned.lock().expect("connectors").contains(name) {
        return refuse(
            ctx,
            name,
            503,
            "this connector's spool needs repair: try again later",
        )
        .with_header("Retry-After", "30");
    }
    if let Some(key) = &id {
        let mut live = cs.live.lock().expect("connectors");
        let l = live.entry(name.to_string()).or_default();
        if l.seen_set.contains(key) {
            l.stats.duplicates += 1;
            return Response::json(200, &json!({ "accepted": 0, "duplicate": true }));
        }
    }
    // A log that cannot be listed takes nothing: whether it is full cannot be told.
    if c.log {
        // What is wrong is the console's to see (`last_error`, its log): a producer is told
        // only that the log cannot take posts now, not where it is on disk.
        if let Err(e) = cs.log_usage(name) {
            tracing::warn!(connector = %name, error = %e, "its log cannot be listed");
            return refuse(
                ctx,
                name,
                503,
                "the connector's log cannot be read: try again later",
            )
            .with_header("Retry-After", "30");
        }
    }
    let (spool, sealed, _) = cs.waiting(name);
    if c.log && sealed >= c.log_max_bytes {
        return refuse(
            ctx,
            name,
            503,
            "the connector's log is full (does its reader prune it, with `source.log.retain`?): try again later",
        )
        .with_header("Retry-After", "30");
    }
    // A log's segments are its reader's to prune (bounded above); a batch is waiting to land.
    let held = if c.log { spool } else { spool + sealed };
    if held > BACKPRESSURE.saturating_mul(c.flush_bytes) {
        return refuse(
            ctx,
            name,
            503,
            "too many records are waiting to land (is the dataset there, and do its runs succeed?): try again later",
        )
        .with_header("Retry-After", "30");
    }
    // Append and sync, then acknowledge. Written one record to a line, a post can come to
    // more than it was (`1E15` is written `1000000000000000.0`), and a log's segment is bounded
    // by what one post may add: refused as soon as it passes that, not once written whole.
    let mut text = String::new();
    for r in &recs {
        let line = r.to_string();
        if c.log && text.len() + line.len() + 1 > MAX_SPOOLED {
            return refuse(
                ctx,
                name,
                413,
                format!(
                    "the records come to more than {MAX_SPOOLED} bytes written one to a line: \
                     post fewer at a time"
                ),
            );
        }
        text.push_str(&line);
        text.push('\n');
    }
    if let Err(e) = cs.append(name, id.as_deref(), text.as_bytes()) {
        return refuse(ctx, name, 500, format!("could not spool the records: {e}"));
    }
    let mut live = cs.live.lock().expect("connectors");
    let l = live.entry(name.to_string()).or_default();
    let now = now_ms();
    l.oldest_ms.get_or_insert(now);
    l.stats.posts += 1;
    l.stats.records += recs.len() as u64;
    l.stats.last_post_ms = Some(now);
    Response::json(202, &json!({ "accepted": recs.len() }))
}

// ---- the flusher --------------------------------------------------------------------

/// A seal that failed: said in the connector's `last_error`, and tried again in a minute.
fn seal_failed(cs: &Connectors, name: &str, now: i64, e: &anyhow::Error) {
    tracing::warn!(connector = %name, error = format!("{e:#}"), "could not seal a spool");
    let mut live = cs.live.lock().expect("connectors");
    let l = live.entry(name.to_string()).or_default();
    l.stats.last_error = Some(format!("{SEAL_FAILED}, tried again in a minute: {e:#}"));
    l.retry_at_ms = now + RETRY_AFTER_MS;
}

/// A connector's mark in `set` that a thread of its own is at work on it, taken out when the
/// thread ends, even by a panic: a mark left behind would stop that work for good.
#[cfg(feature = "store-log")]
struct Running<'a>(&'a Mutex<HashSet<String>>, String);

#[cfg(feature = "store-log")]
impl Drop for Running<'_> {
    fn drop(&mut self) {
        if let Ok(mut set) = self.0.lock() {
            set.remove(&self.1);
        }
    }
}

/// Run `work` for connector `name` on a thread of its own, unless one is at it already: its
/// mark is in the set `which` names until that thread ends.
#[cfg(feature = "store-log")]
fn on_own_thread(
    ctx: &Arc<Ctx>,
    name: &str,
    which: fn(&Connectors) -> &Mutex<HashSet<String>>,
    work: fn(&Connectors, &str),
) {
    if !which(ctx.connectors())
        .lock()
        .expect("connectors")
        .insert(name.to_string())
    {
        return;
    }
    let ctx = ctx.clone();
    let name = name.to_string();
    std::thread::spawn(move || {
        let cs = ctx.connectors();
        let _running = Running(which(cs), name.clone());
        work(cs, &name);
    });
}

#[cfg(feature = "store-log")]
fn sealing_set(cs: &Connectors) -> &Mutex<HashSet<String>> {
    &cs.store_inflight
}

#[cfg(feature = "store-log")]
fn listing_set(cs: &Connectors) -> &Mutex<HashSet<String>> {
    &cs.store_listing
}

#[cfg(feature = "store-log")]
fn seal_on_own(cs: &Connectors, name: &str) {
    if let Err(e) = cs.seal(name) {
        seal_failed(cs, name, now_ms(), &e);
    }
}

/// A failed listing is kept (`log_unlisted`, `last_error`) and said by what reads it.
#[cfg(feature = "store-log")]
fn list_on_own(cs: &Connectors, name: &str) {
    let _ = cs.relist(name);
}

/// One pass: seal what is due, then run each connector's oldest batch.
pub(crate) fn flush_once(ctx: &Arc<Ctx>, now: i64) {
    let cs = ctx.connectors();
    for c in cs.list() {
        // A seal into a store puts over the network, and a count of the log lists it: each on a
        // thread of its own, one of each per connector at a time, so a slow store holds up no
        // other connector, and no post. A spool staged before (its put failed, or the console
        // stopped) is due at once, posts or none.
        #[cfg(feature = "store-log")]
        if c.log_url.is_some() {
            let (due, listed_ms) = {
                let (spool, _, _) = cs.waiting(&c.name);
                let live = cs.live.lock().expect("connectors");
                let l = live.get(&c.name);
                let oldest = l.and_then(|l| l.oldest_ms);
                let retry = l.is_some_and(|l| now < l.retry_at_ms);
                let due = !retry
                    && (spool >= c.flush_bytes
                        || oldest.is_some_and(|t| now - t >= (c.flush_seconds as i64) * 1000)
                        || !cs.staged(&c.name).is_empty());
                (due, l.map_or(0, |l| l.log_listed_ms))
            };
            if due {
                on_own_thread(ctx, &c.name, sealing_set, seal_on_own);
            }
            if now - listed_ms >= STORE_TICK.as_millis() as i64 {
                on_own_thread(ctx, &c.name, listing_set, list_on_own);
            }
            log_near_bound(cs, &c);
            continue;
        }
        let due = {
            // Before `live` is taken: `waiting` takes it (a log's counts are kept there).
            let (spool, _, _) = cs.waiting(&c.name);
            let live = cs.live.lock().expect("connectors");
            let oldest = live.get(&c.name).and_then(|l| l.oldest_ms);
            spool >= c.flush_bytes
                || oldest.is_some_and(|t| now - t >= (c.flush_seconds as i64) * 1000)
        };
        // A log connector whose seal failed waits before it tries again (it is said once a
        // try, not once a tick).
        let waiting_retry = c.log
            && cs
                .live
                .lock()
                .expect("connectors")
                .get(&c.name)
                .is_some_and(|l| now < l.retry_at_ms);
        if due && !waiting_retry {
            if let Err(e) = cs.seal(&c.name) {
                if c.log {
                    seal_failed(cs, &c.name, now, &e);
                } else {
                    tracing::warn!(connector = %c.name, error = format!("{e:#}"), "could not seal a spool");
                }
            }
        }
        // A log's segments are read elsewhere: nothing to run.
        if c.log {
            log_near_bound(cs, &c);
            continue;
        }
        let Some(batch) = cs.batches(&c.name).into_iter().next() else {
            continue;
        };
        let retry_at = cs
            .live
            .lock()
            .expect("connectors")
            .get(&c.name)
            .map_or(0, |l| l.retry_at_ms);
        if now < retry_at {
            continue;
        }
        let fail = |msg: String| {
            let mut live = cs.live.lock().expect("connectors");
            let l = live.entry(c.name.clone()).or_default();
            l.stats.runs_failed += 1;
            l.stats.last_error = Some(msg);
            l.retry_at_ms = now + RETRY_AFTER_MS;
        };
        let Some(d) = ctx.datasets().get(&c.dataset) else {
            fail(format!("its dataset `{}` is gone: records wait", c.dataset));
            continue;
        };
        if d.to != OutputFormat::Iceberg {
            fail(format!(
                "its dataset `{}` writes Parquet, which a batch would replace: make it Iceberg",
                d.name
            ));
            continue;
        }
        // Absolute: a relative data dir must not be prefixed to the batch's path a second time.
        let input = match std::path::absolute(&batch) {
            Ok(p) => p.to_string_lossy().into_owned(),
            Err(e) => {
                fail(format!("could not resolve a batch's path, kept: {e}"));
                continue;
            }
        };
        // Each batch appends, whatever the dataset does on Run now: a batch never replaces the
        // table. And each has its own run id, recorded in the snapshot it commits, so a batch run
        // again after it landed (its file could not be removed) is found and not appended twice.
        let mut d = d;
        d.append = true;
        let stem = batch
            .file_stem()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_default();
        let run_id = format!("c-{}-{}", c.name, stem.trim_start_matches("batch-"));
        let extra = json!({ "via": "connector", "connector": c.name, "batch_run_id": run_id });
        // The dataset may be running (Run now, or another connector's batch): next tick.
        let Some(resp) = run_dataset(ctx, &d, &input, SourceFormat::Jsonl, Some(run_id), extra)
        else {
            continue;
        };
        if resp.status == 200 {
            let removed = std::fs::remove_file(&batch);
            let mut live = cs.live.lock().expect("connectors");
            let l = live.entry(c.name.clone()).or_default();
            l.stats.runs_ok += 1;
            l.retry_at_ms = 0;
            l.stats.last_error = removed.err().map(|e| {
                format!("a batch landed but its file could not be removed ({e}); it is run again, and found landed")
            });
        } else {
            let msg = serde_json::from_slice::<Value>(&resp.body)
                .ok()
                .and_then(|v| v["error"].as_str().map(str::to_string))
                .unwrap_or_else(|| format!("the run answered {}", resp.status));
            fail(format!(
                "a batch did not land, kept and tried again in a minute: {msg}"
            ));
        }
    }
}

/// A log near its bound is said once, before its posts are refused.
fn log_near_bound(cs: &Connectors, c: &Connector) {
    let (_, bytes) = cs.log_usage_or_last(&c.name);
    let near = bytes.saturating_mul(100) >= c.log_max_bytes.saturating_mul(LOG_WARN_PERCENT);
    let mut live = cs.live.lock().expect("connectors");
    let l = live.entry(c.name.clone()).or_default();
    if near && !l.log_warned {
        tracing::warn!(
            connector = %c.name, bytes, max = c.log_max_bytes,
            "the connector's log is past {LOG_WARN_PERCENT}% of log_max_bytes: does its \
             reader prune it (`source.log.retain`)? Past the bound, posts are refused"
        );
    }
    l.log_warned = near;
}

pub fn spawn_flusher(ctx: Arc<Ctx>) {
    std::thread::Builder::new()
        .name("connectors".into())
        .spawn(move || loop {
            flush_once(&ctx, now_ms());
            std::thread::sleep(TICK);
        })
        .expect("starting the connectors thread");
}

// ---- the console's API --------------------------------------------------------------

/// One connector, as the metrics read it.
pub(crate) struct MetricRow {
    pub name: String,
    pub stats: Stats,
    pub spool_bytes: u64,
    pub waiting_bytes: u64,
    pub waiting_batches: usize,
    pub oldest_ms: Option<i64>,
}

impl Connectors {
    /// Every connector's counts and what it holds, for `/metrics`.
    pub(crate) fn metric_rows(&self) -> Vec<MetricRow> {
        self.list()
            .into_iter()
            .map(|c| {
                let (spool_bytes, waiting_bytes, waiting_batches) = self.waiting(&c.name);
                let live = self.live.lock().expect("connectors");
                let l = live.get(&c.name);
                MetricRow {
                    stats: l.map(|l| l.stats.clone()).unwrap_or_default(),
                    oldest_ms: l.and_then(|l| l.oldest_ms),
                    name: c.name,
                    spool_bytes,
                    waiting_bytes,
                    waiting_batches,
                }
            })
            .collect()
    }
}

fn view(cs: &Connectors, c: &Connector) -> Value {
    let (spool, sealed, batches) = cs.waiting(&c.name);
    let stats = cs
        .live
        .lock()
        .expect("connectors")
        .get(&c.name)
        .map(|l| l.stats.clone())
        .unwrap_or_default();
    let mut v = json!({
        "name": c.name, "dataset": c.dataset, "token_hint": c.token_hint,
        "webhook": c.webhook_secret.is_some(),
        "flush_bytes": c.flush_bytes, "flush_seconds": c.flush_seconds, "created_ms": c.created_ms,
        "path": format!("/v1/ingest/{}", c.name),
        "spool_bytes": spool, "waiting_bytes": sealed, "waiting_batches": batches,
        "stats": stats,
    });
    if c.log {
        // Where a reader's `source.log.path` points, and where the log ends.
        let dir = cs.log_dir(&c.name);
        let head = cs.log_head(&c.name);
        let path = match &c.log_url {
            Some(url) => url.clone(),
            None => std::path::absolute(&dir)
                .unwrap_or(dir)
                .to_string_lossy()
                .into_owned(),
        };
        v["log"] = json!({
            "path": path,
            "in_store": c.log_url.is_some(),
            "head": head.as_ref().ok(),
            "error": head.as_ref().err(),
            "segments": batches,
            "bytes": sealed,
            "max_bytes": c.log_max_bytes,
        });
    }
    v
}

/// `GET /api/connectors`: every connector, and the ingest listener's address (if it is on).
pub fn list(ctx: &Ctx) -> Response {
    let cs = ctx.connectors();
    let out: Vec<Value> = cs.list().iter().map(|c| view(cs, c)).collect();
    let addr = cs.ingest_addr.lock().expect("connectors").clone();
    Response::json(200, &json!({ "connectors": out, "ingest_addr": addr }))
}

#[derive(Deserialize)]
struct SaveReq {
    name: String,
    #[serde(default)]
    dataset: String,
    #[serde(default)]
    flush_bytes: Option<u64>,
    #[serde(default)]
    flush_seconds: Option<u64>,
    /// Seal into a log, read by `source.log` (only when the connector is made).
    #[serde(default)]
    log: Option<bool>,
    #[serde(default)]
    log_max_bytes: Option<u64>,
    /// The log in an object store (only when the connector is made, with `log: true`).
    #[serde(default)]
    log_url: Option<String>,
}

fn save_in(ctx: &Ctx, r: SaveReq) -> Result<(Connector, Option<String>)> {
    let name = r.name.trim().to_string();
    if name.is_empty() || name.len() > 100 || clean_dataset(Some(&name)) != name {
        bail!("a connector name is 1-100 letters, digits, `_` or `-`");
    }
    let cs = ctx.connectors();
    // Whether it seals into a log is fixed when it is made: its records are in one or the other.
    let existing = cs.get(&name);
    let log = match (&existing, r.log) {
        (Some(c), Some(l)) if l != c.log => bail!(
            "`{name}` {} a log: that is fixed when a connector is made. Make another",
            if c.log {
                "seals into"
            } else {
                "does not seal into"
            }
        ),
        (Some(c), _) => c.log,
        (None, l) => l.unwrap_or(false),
    };
    let dataset = if log {
        // Read elsewhere, by `source.log`: the console lands nothing.
        if !r.dataset.trim().is_empty() {
            bail!(
                "a connector with a log names no dataset: its log is read by `shapeshift \
                 shape` with `source.log`"
            );
        }
        String::new()
    } else {
        let Some(d) = ctx.datasets().get(r.dataset.trim()) else {
            bail!("no dataset `{}`: make the dataset first", r.dataset.trim());
        };
        if d.to != OutputFormat::Iceberg {
            bail!("`{}` writes Parquet, and each batch would replace the file: a connector needs an Iceberg dataset", d.name);
        }
        d.name
    };
    // Where its log is, fixed when it is made: its own directory, or a prefix in an object
    // store, shared with a reader elsewhere.
    let asked = r
        .log_url
        .as_deref()
        .map(|u| u.trim().trim_end_matches('/'))
        .filter(|u| !u.is_empty());
    let log_url = match (&existing, asked) {
        (Some(c), Some(u)) if c.log_url.as_deref() != Some(u) => bail!(
            "`{name}`'s log is {}: that is fixed when a connector is made. Make another",
            c.log_url
                .as_deref()
                .map_or("on this machine".to_string(), |u| format!("at {u}"))
        ),
        (Some(c), _) => c.log_url.clone(),
        (None, Some(_)) if !log => {
            bail!("log_url is where a connector's log is: it needs `log: true`")
        }
        (None, Some(u)) => {
            store_url_ok(u)?;
            log_url_allowed(u, ctx.log_urls())?;
            Some(u.to_string())
        }
        (None, None) => None,
    };
    let log_max_bytes = r.log_max_bytes.unwrap_or_else(|| {
        existing
            .as_ref()
            .map_or_else(default_log_max_bytes, |c| c.log_max_bytes)
    });
    if !((1u64 << 20)..=(1u64 << 40)).contains(&log_max_bytes) {
        bail!("log_max_bytes is 1 MiB to 1 TiB");
    }
    let flush_bytes = r.flush_bytes.unwrap_or_else(default_flush_bytes);
    let flush_seconds = r.flush_seconds.unwrap_or_else(default_flush_seconds);
    if !(1024..=(1u64 << 30)).contains(&flush_bytes) {
        bail!("flush_bytes is 1 KiB to 1 GiB");
    }
    if !(1..=86_400).contains(&flush_seconds) {
        bail!("flush_seconds is 1 to 86400");
    }
    // One seal makes a segment as large as the spool can grow (posts are refused past four times
    // `flush_bytes`, and the one that crosses it lands, at most `MAX_SPOOLED` once written), and
    // a log's newest segment is never pruned: its bound must hold more than that, or one segment
    // would refuse every post for good.
    let segment_most = BACKPRESSURE
        .saturating_mul(flush_bytes)
        .saturating_add(MAX_SPOOLED as u64);
    #[cfg(feature = "store-log")]
    if log_url.is_some() && segment_most > shapeshift_objstore::log::MAX_STORE_SEGMENT {
        bail!(
            "a log in an object store is sealed one put at a time, held in memory while it is \
             put: four times flush_bytes and a post ({segment_most} bytes here) must fit in {} \
             MiB",
            shapeshift_objstore::log::MAX_STORE_SEGMENT >> 20
        );
    }
    if log && log_max_bytes <= segment_most {
        bail!(
            "log_max_bytes must be more than one segment can hold, four times flush_bytes and a \
             post ({} bytes here), as a log's newest segment is never pruned",
            segment_most
        );
    }
    // A bound lowered on a log that is there already: what it holds stays, its newest segment
    // never pruned and its spool sealed whole into the next. The bound must hold more than
    // either, or the log would refuse every post for good. Under the spool lock (taken before
    // `defs`, as everywhere), so neither grows before the settings are in. A save that does not
    // lower it is not held up by a log that is full or cannot be listed.
    let lowers = log
        && existing
            .as_ref()
            .is_some_and(|c| log_max_bytes < c.log_max_bytes);
    let cannot = |e: String| anyhow::anyhow!("{e}, so a lowered bound cannot be checked");
    // A log in a store: the connector's seal lock, taken before the spool lock (as a seal takes
    // them), and held to the end of the save. A lowered bound's listing is made under it (no seal
    // puts a segment meanwhile, and the spool lock, which every post takes, is not held through a
    // request to the store). And a new connector's claim is made and published under it: saves
    // of one new connector run one after another, so none lets go of a claim another (with the
    // same writer id) has gone on to publish.
    #[cfg(feature = "store-log")]
    let one = (log_url.is_some() && (lowers || existing.is_none())).then(|| cs.seal_lock(&name));
    #[cfg(feature = "store-log")]
    let _one = one.as_ref().map(|o| o.lock().expect("connectors"));
    #[cfg(feature = "store-log")]
    let listed = match &_one {
        Some(_) if lowers => Some(cs.newest_segment(&name).map_err(cannot)?),
        _ => None,
    };
    #[cfg(not(feature = "store-log"))]
    let listed: Option<u64> = None;
    let _spooling = lowers.then(|| cs.spooling.lock().expect("connectors"));
    if lowers {
        let newest = match listed {
            Some(n) => n,
            None => cs.newest_segment(&name).map_err(cannot)?,
        };
        let spool = cs.spool_whole(&name).map_err(cannot)?;
        if log_max_bytes <= newest.max(spool) {
            bail!(
                "log_max_bytes must be more than the log holds in one piece now: its newest \
                 segment ({newest} bytes, never pruned) and its spool ({spool} bytes, sealed \
                 whole into the next)"
            );
        }
    }
    // A new connector's log in a store is claimed now, with no lock held, before the connector
    // is written down: a log has one writer, and no connector is made on a log another holds.
    // The claim is let go again if the connector is not made after all.
    #[cfg(feature = "store-log")]
    let mut claim = match (&existing, &log_url) {
        (None, Some(u)) => Some(Claim::take(u, cs.writer_id(&name)?)?),
        _ => None,
    };
    #[cfg(feature = "store-log")]
    let writer = claim.as_ref().map(|c| c.writer.clone());
    #[cfg(not(feature = "store-log"))]
    let writer: Option<String> = None;
    let mut defs = cs.defs.lock().expect("connectors");
    // What was decided above (a log or not, its dataset, its bound) was decided on the connector
    // as it was before this lock: a save of the same name since makes it another one.
    let now = defs.iter().find(|c| c.name == name);
    if now.map(|c| c.log) != existing.as_ref().map(|c| c.log) {
        // Made meanwhile by another save of the same connector, on the same log: its claim is
        // this one's (the same console, the same name, the same log), and stays. On another log,
        // this save's claim is no connector's, and is let go.
        #[cfg(feature = "store-log")]
        if let Some(cl) = claim.as_mut() {
            let here = shapeshift_source_log::LogStore::location(&cl.log);
            if now.and_then(|c| c.log_writer.as_deref()) == Some(cl.writer.as_str())
                && now.and_then(|c| c.log_url.as_deref()) == Some(here.as_str())
            {
                cl.kept = true;
            }
        }
        bail!("`{name}` was made or changed while this was saved: save it again");
    }
    // Staged, written, and only then published: a failed write leaves the connector as it was.
    let mut next = defs.clone();
    let (c, token) = match next.iter_mut().find(|c| c.name == name) {
        Some(c) => {
            c.dataset = dataset;
            c.flush_bytes = flush_bytes;
            c.flush_seconds = flush_seconds;
            c.log_max_bytes = log_max_bytes;
            (c.clone(), None)
        }
        None => {
            let token = new_token()?;
            let c = Connector {
                name: name.clone(),
                dataset,
                token_sha256: sha256_hex(token.as_bytes()),
                token_hint: token[token.len() - 4..].to_string(),
                webhook_secret: None,
                flush_bytes,
                flush_seconds,
                created_ms: now_ms(),
                log,
                log_max_bytes,
                log_url: log_url.clone(),
                log_writer: writer,
            };
            next.push(c.clone());
            (c, Some(token))
        }
    };
    cs.persist(&next)?;
    *defs = next;
    // The log is found through the definitions just written: their lock is let go first.
    drop(defs);
    // Made: its claim stands, and the log it was made on is the one its seals use.
    #[cfg(feature = "store-log")]
    if let Some(cl) = claim.as_mut() {
        cl.kept = true;
        cs.store_logs
            .lock()
            .expect("connectors")
            .insert(name.clone(), cl.log.clone());
    }
    // A connector with a log has one from the start: its id, and its directory for a reader's
    // spec, before the first seal. Made once the connector is (its first seal makes it too; a
    // log in a store was made with its claim).
    if c.log && token.is_some() {
        if let Err(e) = cs.make_log(&c.name) {
            tracing::warn!(connector = %c.name, error = %e, "could not make its log yet: its first seal makes it");
        }
        // A log in a store may hold segments already (made again on a log): counted before its
        // first post, here, where a request to the store holds up no other. One that cannot be
        // listed takes no post until the flusher lists it.
        if c.log_url.is_some() {
            let _ = cs.relist(&c.name);
        }
    }
    Ok((c, token))
}

/// `POST /api/connector/save`: make a connector (its token is in the answer, once), or change
/// its dataset and flush settings.
pub fn save(ctx: &Ctx, req: &Request) -> Response {
    let r: SaveReq = match parse_body(req) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    match save_in(ctx, r) {
        Ok((c, token)) => Response::json(
            200,
            &json!({ "connector": view(ctx.connectors(), &c), "token": token }),
        ),
        Err(e) => Response::error(400, format!("{e:#}")),
    }
}

#[derive(Deserialize)]
struct NameReq {
    name: String,
    #[serde(default)]
    discard: bool,
}

/// `POST /api/connector/rotate`: a new token (in the answer, once); the old one stops working.
pub fn rotate(ctx: &Ctx, req: &Request) -> Response {
    let r: NameReq = match parse_body(req) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let cs = ctx.connectors();
    let mut defs = cs.defs.lock().expect("connectors");
    // The old token stays in force until the new one is written.
    let mut next = defs.clone();
    let Some(c) = next.iter_mut().find(|c| c.name == r.name) else {
        return Response::error(404, format!("no connector `{}`", r.name));
    };
    let token = match new_token() {
        Ok(t) => t,
        Err(e) => return Response::error(500, format!("{e:#}")),
    };
    c.token_sha256 = sha256_hex(token.as_bytes());
    c.token_hint = token[token.len() - 4..].to_string();
    let c = c.clone();
    if let Err(e) = cs.persist(&next) {
        return Response::error(500, format!("{e:#}"));
    }
    *defs = next;
    drop(defs);
    Response::json(200, &json!({ "connector": view(cs, &c), "token": token }))
}

#[derive(Deserialize)]
struct WebhookReq {
    name: String,
    /// Take the secret away: posts need the token again.
    #[serde(default)]
    off: bool,
}

/// `POST /api/connector/webhook`: a new Standard Webhooks signing secret (in the answer, once),
/// with which posts may be signed in place of the token; the old one stops working. With `off`,
/// none: posts need the token.
pub fn webhook(ctx: &Ctx, req: &Request) -> Response {
    let r: WebhookReq = match parse_body(req) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let cs = ctx.connectors();
    let mut defs = cs.defs.lock().expect("connectors");
    let mut next = defs.clone();
    let Some(c) = next.iter_mut().find(|c| c.name == r.name) else {
        return Response::error(404, format!("no connector `{}`", r.name));
    };
    let secret = if r.off {
        None
    } else {
        match new_webhook_secret() {
            Ok(s) => Some(s),
            Err(e) => return Response::error(500, format!("{e:#}")),
        }
    };
    c.webhook_secret = secret.clone().map(Secret);
    let c = c.clone();
    if let Err(e) = cs.persist(&next) {
        return Response::error(500, format!("{e:#}"));
    }
    *defs = next;
    drop(defs);
    Response::json(
        200,
        &json!({ "connector": view(cs, &c), "webhook_secret": secret }),
    )
}

/// `POST /api/connector/flush`: seal the spool now (its batch runs on the next tick).
pub fn flush(ctx: &Ctx, req: &Request) -> Response {
    let r: NameReq = match parse_body(req) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let cs = ctx.connectors();
    if cs.get(&r.name).is_none() {
        return Response::error(404, format!("no connector `{}`", r.name));
    }
    match cs.seal(&r.name) {
        Ok(sealed) => {
            // A batch that failed waits a minute; asked by hand, try it now.
            if let Some(l) = cs.live.lock().expect("connectors").get_mut(&r.name) {
                l.retry_at_ms = 0;
            }
            Response::json(200, &json!({ "sealed": sealed }))
        }
        Err(e) => Response::error(500, format!("{e:#}")),
    }
}

/// `POST /api/connector/delete`: refused while records wait, unless `discard` is set.
pub fn delete(ctx: &Ctx, req: &Request) -> Response {
    let r: NameReq = match parse_body(req) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let cs = ctx.connectors();
    // A seal into a store puts with no spool lock held: its own lock is taken first, as a seal
    // takes it, and held to the end, so none is putting while the connector goes and its claim
    // is let go (a put landing after would number from a head another writer may have taken).
    #[cfg(feature = "store-log")]
    let one = cs.seal_lock(&r.name);
    #[cfg(feature = "store-log")]
    let _one = one.lock().expect("connectors");
    // Under the spool lock: no post lands between the check and the delete.
    let _s = cs.spooling.lock().expect("connectors");
    let (spool, mut sealed, _) = cs.waiting(&r.name);
    // A log in a store is shared with its reader, and stays when the connector goes (its
    // reader prunes it): only what its spool holds, not sealed yet, is lost.
    let in_store = cs.get(&r.name).is_some_and(|c| c.log_url.is_some());
    if in_store {
        sealed = 0;
    }
    // A log is listed now, not counted from what was kept for a tick (a listing may predate
    // the last seal), and one that cannot be listed is not taken for an empty one.
    if cs.has_log(&r.name) && !in_store && !r.discard {
        match cs.list_log(&r.name) {
            Ok((_, bytes, _)) => sealed = bytes,
            Err(e) => {
                return Response::error(
                    409,
                    format!(
                        "{LIST_FAILED}: {e}, so whether records are waiting in it cannot be \
                         told: delete with discard"
                    ),
                )
            }
        }
    }
    if spool + sealed > 0 && !r.discard {
        let what = if in_store && cs.intent_file(&r.name).exists() {
            "are in its spool, some perhaps sealed already by a seal cut short that the next \
             flush settles (the log in the store stays)"
        } else if in_store {
            "are waiting in its spool, not sealed into its log yet (the log in the store stays)"
        } else if cs.has_log(&r.name) {
            "are waiting in its spool and its log (a reader may not have read them all, and the \
             log's newest segment is kept even once it has)"
        } else {
            "are waiting to land"
        };
        return Response::error(
            409,
            format!(
                "{} bytes of records {what}: flush it, or delete with discard",
                spool + sealed
            ),
        );
    }
    let mut defs = cs.defs.lock().expect("connectors");
    if !defs.iter().any(|c| c.name == r.name) {
        return Response::error(404, format!("no connector `{}`", r.name));
    }
    // Detach the spool first (a rename), so nothing of it can be picked up again, by this
    // connector or one made later with its name; then write the definitions.
    let dir = cs.dir(&r.name);
    let detached = cs.spool.join(format!(".deleted-{}-{}", r.name, now_ms()));
    if dir.exists() {
        if let Err(e) = std::fs::rename(&dir, &detached) {
            return Response::error(
                500,
                format!("could not detach its spool, nothing changed: {e}"),
            );
        }
    }
    let gone = defs.iter().find(|c| c.name == r.name).cloned();
    let next: Vec<Connector> = defs.iter().filter(|c| c.name != r.name).cloned().collect();
    if let Err(e) = cs.persist(&next) {
        if detached.exists() {
            let _ = std::fs::rename(&detached, &dir);
        }
        return Response::error(500, format!("{e:#}"));
    }
    *defs = next;
    drop(defs);
    cs.live.lock().expect("connectors").remove(&r.name);
    cs.poisoned.lock().expect("connectors").remove(&r.name);
    // Its claim on a log in a store is let go (a request to the store: no spool lock held), so
    // a connector made on the log later is its writer.
    drop(_s);
    if let Some(c) = &gone {
        cs.release_log(c);
    }
    cs.forget_log(&r.name);
    if detached.exists() {
        if let Err(e) = std::fs::remove_dir_all(&detached) {
            // Detached already: it can never be read again, and the next start removes it.
            tracing::warn!(dir = %detached.display(), error = %e, "could not remove a deleted connector's spool");
        }
    }
    Response::json(200, &json!({ "deleted": r.name }))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Consoles making the id of one data directory at once all read back the one id that
    /// stands, and leave no temporary file.
    #[cfg(feature = "store-log")]
    #[test]
    fn the_console_id_is_made_once_whoever_makes_it() {
        let d = std::env::temp_dir().join(format!("ss-console-id-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let ids: Vec<String> = std::thread::scope(|s| {
            let made: Vec<_> = (0..8)
                .map(|_| s.spawn(|| Connectors::open(&d).unwrap().writer_id("orders").unwrap()))
                .collect();
            made.into_iter().map(|h| h.join().unwrap()).collect()
        });
        assert!(ids.windows(2).all(|w| w[0] == w[1]), "{ids:?}");
        let id = std::fs::read_to_string(d.join("console-id")).unwrap();
        assert_eq!(ids[0], format!("{}/orders", id.trim()));
        let left: Vec<String> = std::fs::read_dir(&d)
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.ends_with(".tmp"))
            .collect();
        assert!(left.is_empty(), "{left:?}");
        // Where a filesystem has no hard links: written in place, and read back whole.
        let file = d.join("in-place");
        let ids: Vec<String> = std::thread::scope(|s| {
            let made: Vec<_> = (0..8)
                .map(|_| {
                    s.spawn(|| {
                        let id = uuid::Uuid::new_v4().to_string();
                        write_id_in_place(&d, &file, &id).unwrap();
                        read_console_id(&file).unwrap().unwrap()
                    })
                })
                .collect();
            made.into_iter().map(|h| h.join().unwrap()).collect()
        });
        assert!(ids.windows(2).all(|w| w[0] == w[1]), "{ids:?}");
        std::fs::remove_dir_all(&d).ok();
    }

    #[test]
    fn a_post_is_ndjson_an_array_or_one_object_and_never_half_taken() {
        assert_eq!(records(b"{\"a\":1}\n{\"a\":2}\n").unwrap().len(), 2);
        assert_eq!(
            records(b"[{\"a\":1},{\"a\":2},{\"a\":3}]").unwrap().len(),
            3
        );
        assert_eq!(
            records(b"{\n  \"a\": 1\n}").unwrap().len(),
            1,
            "one pretty object"
        );
        assert_eq!(records(b"{\"a\":1}\r\n\r\n{\"a\":2}").unwrap().len(), 2);
        assert_eq!(
            records(b"{\"a\":1}\nnot json\n{\"a\":2}").unwrap_err(),
            "line 2 is not a JSON object"
        );
        assert!(records(b"[{\"a\":1}, 2]")
            .unwrap_err()
            .contains("element 1"));
        assert!(records(b"42").is_err());
        assert!(records(b"  ").is_err());
        assert!(records(&[0xff, 0xfe]).is_err());
    }

    #[test]
    fn a_spool_is_cut_back_to_its_last_whole_line() {
        let d = std::env::temp_dir().join(format!("ss-torn-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let f = d.join("spool.jsonl");
        assert_eq!(cut_torn_tail(&f).unwrap(), 0, "not there");
        std::fs::write(&f, "{\"a\":1}\n{\"a\":2}\n").unwrap();
        assert_eq!(cut_torn_tail(&f).unwrap(), 0, "whole lines");
        std::fs::write(&f, "{\"a\":1}\n{\"a\":").unwrap();
        assert_eq!(cut_torn_tail(&f).unwrap(), 5);
        assert_eq!(std::fs::read_to_string(&f).unwrap(), "{\"a\":1}\n");
        // A last record whole but for its newline: ended, not cut.
        std::fs::write(&f, "{\"a\":1}\n{\"a\":2}").unwrap();
        assert_eq!(cut_torn_tail(&f).unwrap(), 0);
        assert_eq!(
            std::fs::read_to_string(&f).unwrap(),
            "{\"a\":1}\n{\"a\":2}\n"
        );
        // A tail longer than a block, with no newline at all.
        std::fs::write(&f, "x".repeat(200_000)).unwrap();
        assert_eq!(cut_torn_tail(&f).unwrap(), 200_000);
        assert_eq!(std::fs::metadata(&f).unwrap().len(), 0);
        std::fs::remove_dir_all(&d).ok();
    }

    /// A connector with a log on a disk, `feed`, made in `d` as the console keeps it.
    fn feed_in(d: &Path) {
        let c = Connector {
            name: "feed".into(),
            dataset: String::new(),
            token_sha256: sha256_hex(b"t"),
            token_hint: "t".into(),
            webhook_secret: None,
            flush_bytes: default_flush_bytes(),
            flush_seconds: default_flush_seconds(),
            created_ms: 0,
            log: true,
            log_max_bytes: default_log_max_bytes(),
            log_url: None,
            log_writer: None,
        };
        std::fs::create_dir_all(d).unwrap();
        std::fs::write(
            d.join("connectors.json"),
            serde_json::to_vec(&vec![c]).unwrap(),
        )
        .unwrap();
    }

    fn remembers(cs: &Connectors, id: &str) -> bool {
        cs.live
            .lock()
            .unwrap()
            .get("feed")
            .is_some_and(|l| l.seen_set.contains(id))
    }

    fn append_raw(path: &Path, bytes: &[u8]) {
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        f.write_all(bytes).unwrap();
    }

    /// A post's id is remembered across a restart, so its retry then is acknowledged and not
    /// added. A post the console was writing when it stopped (its journal line written, only some
    /// of its records) is cut back to where it began and forgotten: never acknowledged, it is
    /// sent again and lands once. A journal line cut short is a post that never began.
    #[test]
    fn a_posts_id_outlives_a_restart_and_a_post_cut_short_is_rolled_back() {
        let d = std::env::temp_dir().join(format!("ss-journal-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        feed_in(&d);
        let (spool, journal) = (
            d.join("spool/feed/spool.jsonl"),
            d.join("spool/feed/posts.jsonl"),
        );
        let first = b"{\"n\":0}\n{\"n\":1}\n";
        {
            let cs = Connectors::open(&d).unwrap();
            let _s = cs.spooling.lock().unwrap();
            cs.append("feed", Some("k1/h"), first).unwrap();
        }
        // Stopped inside the next post: its journal line synced, two of its three records.
        let post = b"{\"n\":2}\n{\"n\":3}\n{\"n\":4}\n";
        let from = first.len() as u64;
        append_raw(
            &journal,
            format!(
                "{}\n",
                json!({ "from": from, "to": from + post.len() as u64, "id": "k2/h" })
            )
            .as_bytes(),
        );
        append_raw(&spool, &post[..16]);
        let cs = Connectors::open(&d).unwrap();
        assert_eq!(std::fs::read(&spool).unwrap(), first.to_vec());
        assert!(remembers(&cs, "k1/h"), "the post that stood");
        assert!(!remembers(&cs, "k2/h"), "the post cut back");
        assert!(!std::fs::read_to_string(&journal).unwrap().contains("k2/h"));
        // Its retry lands whole after the first post.
        {
            let _s = cs.spooling.lock().unwrap();
            cs.append("feed", Some("k2/h"), post).unwrap();
        }
        assert_eq!(
            std::fs::read(&spool).unwrap(),
            [first.as_slice(), post.as_slice()].concat()
        );
        drop(cs);
        // A journal line cut short: its post never began, the spool is as it was.
        append_raw(&journal, b"{\"from\":40,\"to\"");
        let cs = Connectors::open(&d).unwrap();
        assert!(remembers(&cs, "k1/h") && remembers(&cs, "k2/h"));
        assert_eq!(
            std::fs::read(&spool).unwrap(),
            [first.as_slice(), post.as_slice()].concat()
        );
        assert!(std::fs::read_to_string(&journal).unwrap().ends_with('\n'));
        std::fs::remove_dir_all(&d).ok();
    }

    /// A signed post's id is remembered as long as a copy of it could still be taken, whatever
    /// the count of posts since; past that, the count again; never past the cap. An unsigned id
    /// goes with the count.
    #[test]
    fn a_signed_posts_id_is_kept_while_its_signature_could_be_sent_again() {
        let signed = |n: usize| format!("{SIGNED_ID}m{n}/h");
        let mut l = Live::default();
        assert_eq!(remember_at(&mut l, signed(0), 0), 0);
        for n in 0..DEDUPE_KEEP * 2 {
            assert_eq!(remember_at(&mut l, format!("p{n}/h"), 1_000), 0);
        }
        assert!(l.seen_set.contains(&signed(0)), "kept past the count");
        // The posts with no signature behind it go with the count, the signed one kept or not.
        assert_eq!(l.seen.len(), DEDUPE_KEEP);
        assert!(!l.seen_set.contains("p0/h"));
        assert_eq!(l.seen_set.len(), DEDUPE_KEEP + 1);
        // Ten minutes on, it goes, in its time.
        assert_eq!(remember_at(&mut l, signed(2), SIGNED_KEEP_MS), 0);
        assert!(!l.seen_set.contains(&signed(0)) && l.seen_set.contains(&signed(2)));
        // A clock stepped back keeps nothing past the window either.
        remember_at(&mut l, signed(3), -SIGNED_KEEP_MS);
        assert!(!l.seen_set.contains(&signed(2)) && l.seen_set.contains(&signed(3)));
        // Never past the cap, and each one it sends early is counted.
        let mut l = Live::default();
        let early: u64 = (0..SEEN_CAP + 5)
            .map(|n| remember_at(&mut l, signed(n), 1))
            .sum();
        assert_eq!(early, 5);
        assert_eq!(l.signed_seen.len(), SEEN_CAP);
        assert!(!l.seen_set.contains(&signed(4)) && l.seen_set.contains(&signed(5)));
        // An unsigned id goes with the count.
        let mut l = Live::default();
        remember_at(&mut l, "first/h".into(), 0);
        for n in 0..DEDUPE_KEEP {
            remember_at(&mut l, format!("p{n}/h"), 0);
        }
        assert!(!l.seen_set.contains("first/h"));
    }

    /// A spool cut short outside the console, ending before its last post began: the posts whose
    /// records it no longer holds are forgotten (their retries are taken), the ones it holds and
    /// the ones sealed before the last reset are not.
    #[test]
    fn posts_a_spool_cut_short_no_longer_holds_are_forgotten() {
        let d = std::env::temp_dir().join(format!("ss-journal-short-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        feed_in(&d);
        let spool = d.join("spool/feed/spool.jsonl");
        let (a, b, c) = (
            b"{\"n\":0}\n".as_slice(),
            b"{\"n\":1}\n".as_slice(),
            b"{\"n\":2}\n".as_slice(),
        );
        {
            let cs = Connectors::open(&d).unwrap();
            {
                let _s = cs.spooling.lock().unwrap();
                cs.append("feed", Some("sealed/h"), a).unwrap();
            }
            assert!(cs.seal("feed").unwrap());
            let _s = cs.spooling.lock().unwrap();
            for (id, rec) in [("a/h", a), ("b/h", b), ("c/h", c)] {
                cs.append("feed", Some(id), rec).unwrap();
            }
        }
        // Cut to part way through `b`: `c` began after its end.
        let f = std::fs::OpenOptions::new()
            .write(true)
            .open(&spool)
            .unwrap();
        f.set_len((a.len() + 3) as u64).unwrap();
        drop(f);
        let cs = Connectors::open(&d).unwrap();
        assert!(
            remembers(&cs, "sealed/h") && remembers(&cs, "a/h"),
            "held, or sealed"
        );
        assert!(
            !remembers(&cs, "b/h") && !remembers(&cs, "c/h"),
            "no longer held"
        );
        let journal = std::fs::read_to_string(d.join("spool/feed/posts.jsonl")).unwrap();
        assert!(
            !journal.contains("b/h") && !journal.contains("c/h"),
            "{journal}"
        );
        // What is left of `b` is cut back to the last whole record; the journal as it was, kept.
        assert_eq!(std::fs::read(&spool).unwrap(), a.to_vec());
        let kept: Vec<_> = std::fs::read_dir(d.join("spool/feed"))
            .unwrap()
            .flatten()
            .filter(|e| {
                let n = e.file_name().to_string_lossy().into_owned();
                n.starts_with("posts.jsonl.") && n.ends_with(".bak")
            })
            .collect();
        assert_eq!(kept.len(), 1);
        assert!(std::fs::read_to_string(kept[0].path())
            .unwrap()
            .contains("c/h"));
        // `c`'s retry lands there, its line from where the spool was cut back, and stands
        // through the next start.
        {
            let _s = cs.spooling.lock().unwrap();
            cs.append("feed", Some("c/h"), c).unwrap();
        }
        let journal = std::fs::read_to_string(d.join("spool/feed/posts.jsonl")).unwrap();
        let last: JournalEntry = serde_json::from_str(journal.lines().last().unwrap()).unwrap();
        assert_eq!(
            (last.from, last.to),
            (Some(a.len() as u64), Some((a.len() + c.len()) as u64))
        );
        drop(cs);
        let cs = Connectors::open(&d).unwrap();
        assert!(remembers(&cs, "c/h"));
        assert_eq!(std::fs::read(&spool).unwrap(), [a, c].concat());
        std::fs::remove_dir_all(&d).ok();
    }

    /// A post signed as Standard Webhooks sign one (their published example): its id when the
    /// signature is the secret's over `<id>.<timestamp>.<body>` and the timestamp is within five
    /// minutes; refused otherwise, saying why.
    #[test]
    fn a_post_signed_with_the_connectors_secret_is_known_by_its_id() {
        const SECRET: &str = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw";
        const ID: &str = "msg_p5jXN8AQM9LWM0D4loKWxJek";
        const TS: i64 = 1614265330;
        const SIG: &str = "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=";
        let body = br#"{"test": 2432232314}"#;
        let ts = TS.to_string();
        let check =
            |id: Option<&str>, ts: Option<&str>, sig: Option<&str>, body: &[u8], now: i64| {
                webhook_verified(SECRET, id, ts, sig, body, now)
            };
        assert_eq!(
            check(Some(ID), Some(&ts), Some(SIG), body, TS),
            Ok(ID.to_string())
        );
        // One good among several, another version passed over; the secret without its prefix.
        let several = format!("v2,abc v1,AAAA {SIG}");
        assert!(check(Some(ID), Some(&ts), Some(&several), body, TS).is_ok());
        assert!(webhook_verified(&SECRET[6..], Some(ID), Some(&ts), Some(SIG), body, TS).is_ok());
        // Five minutes either way, and no more.
        assert!(check(Some(ID), Some(&ts), Some(SIG), body, TS + 300).is_ok());
        assert!(check(Some(ID), Some(&ts), Some(SIG), body, TS - 300).is_ok());
        let late = check(Some(ID), Some(&ts), Some(SIG), body, TS + 301).unwrap_err();
        assert!(late.contains("five minutes"), "{late}");
        // Another body, id or time is another signature.
        assert!(check(Some(ID), Some(&ts), Some(SIG), br#"{"test": 1}"#, TS).is_err());
        assert!(check(Some("msg_other"), Some(&ts), Some(SIG), body, TS).is_err());
        let ts2 = (TS + 1).to_string();
        assert!(check(Some(ID), Some(&ts2), Some(SIG), body, TS).is_err());
        assert!(check(Some(ID), Some(&ts), Some("v1,not base64!"), body, TS).is_err());
        // Each header is needed.
        assert!(check(None, Some(&ts), Some(SIG), body, TS).is_err());
        assert!(check(Some(ID), None, Some(SIG), body, TS).is_err());
        assert!(check(Some(ID), Some(&ts), None, body, TS).is_err());
        assert!(check(Some(ID), Some("soon"), Some(SIG), body, TS).is_err());
        // A time anyone may send, as far out as it goes: refused, not overflowed.
        for far in [i64::MIN, i64::MAX] {
            let far = far.to_string();
            let why = check(Some(ID), Some(&far), Some(SIG), body, TS).unwrap_err();
            assert!(why.contains("five minutes"), "{why}");
        }
        // A secret of its own makes it.
        // Never printed with its connector.
        assert_eq!(format!("{:?}", Secret(SECRET.into())), "Secret(…)");
        let s = new_webhook_secret().unwrap();
        assert!(s.starts_with("whsec_") && s.len() == 6 + 44, "{s}");
        assert_ne!(s, new_webhook_secret().unwrap());
    }

    /// A seal resets the journal before the spool goes: a post sealed into the log is not taken
    /// for one cut short when the console starts with no spool, so its id is still remembered.
    /// A journal grown long is rewritten, at a reset, with the ids remembered.
    #[test]
    fn a_seal_resets_the_post_journal_and_a_long_one_is_rewritten() {
        let d = std::env::temp_dir().join(format!("ss-journal-seal-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        feed_in(&d);
        let journal = d.join("spool/feed/posts.jsonl");
        {
            let cs = Connectors::open(&d).unwrap();
            {
                let _s = cs.spooling.lock().unwrap();
                cs.append("feed", Some("k1/h"), b"{\"n\":0}\n").unwrap();
            }
            assert!(cs.seal("feed").unwrap(), "sealed into the log");
        }
        assert!(!d.join("spool/feed/spool.jsonl").exists());
        let cs = Connectors::open(&d).unwrap();
        assert!(remembers(&cs, "k1/h"), "sealed, and still known");
        drop(cs);
        // A journal past twice what is remembered: rewritten at the next reset.
        let many: String = (0..2 * DEDUPE_KEEP + 10)
            .map(|i| format!("{}\n", json!({ "id": format!("old{i}/h") })))
            .collect();
        append_raw(&journal, many.as_bytes());
        let cs = Connectors::open(&d).unwrap();
        {
            let _s = cs.spooling.lock().unwrap();
            cs.append("feed", Some("last/h"), b"{\"n\":1}\n").unwrap();
        }
        assert!(cs.seal("feed").unwrap());
        let text = std::fs::read_to_string(&journal).unwrap();
        assert_eq!(
            text.lines().count(),
            DEDUPE_KEEP + 1,
            "the ids remembered, and a reset"
        );
        assert!(text.contains("last/h") && !text.contains("\"old0/h\""));
        assert!(text.ends_with("{\"reset\":true}\n"));
        drop(cs);
        let cs = Connectors::open(&d).unwrap();
        assert!(remembers(&cs, "last/h"));
        std::fs::remove_dir_all(&d).ok();
    }

    /// A console stopped inside a seal (the segment linked in, the spool's old name not yet
    /// removed) finishes it when it starts, before a post could append to the sealed segment.
    #[cfg(unix)]
    #[test]
    fn a_seal_cut_short_is_finished_when_the_console_starts() {
        let d = std::env::temp_dir().join(format!("ss-recover-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let c = Connector {
            name: "feed".into(),
            dataset: String::new(),
            token_sha256: sha256_hex(b"t"),
            token_hint: "t".into(),
            webhook_secret: None,
            flush_bytes: default_flush_bytes(),
            flush_seconds: default_flush_seconds(),
            created_ms: 0,
            log: true,
            log_max_bytes: default_log_max_bytes(),
            log_url: None,
            log_writer: None,
        };
        std::fs::write(
            d.join("connectors.json"),
            serde_json::to_vec(&vec![c]).unwrap(),
        )
        .unwrap();
        let spool = d.join("spool/feed/spool.jsonl");
        let log = shapeshift_source_log::Log::create(d.join("spool/feed/log")).unwrap();
        std::fs::write(&spool, "{\"n\":0}\n{\"n\":1}\n").unwrap();
        let segment = log.seal(&spool).unwrap().unwrap();
        std::fs::hard_link(&segment.path, &spool).unwrap();
        let cs = Connectors::open(&d).unwrap();
        assert!(!spool.exists(), "the spool's old name is gone");
        assert_eq!(
            std::fs::read_to_string(&segment.path).unwrap(),
            "{\"n\":0}\n{\"n\":1}\n"
        );
        // A post now starts a new spool, not the sealed segment.
        let _s = cs.spooling.lock().unwrap();
        cs.append("feed", None, b"{\"n\":2}\n").unwrap();
        assert_eq!(
            std::fs::read_to_string(&segment.path).unwrap(),
            "{\"n\":0}\n{\"n\":1}\n",
            "the segment is unchanged"
        );
        std::fs::remove_dir_all(&d).ok();
    }

    /// A spool line that is not a JSON object, or not even UTF-8 (a write that failed and could
    /// not be cut back), is set aside, whatever the seal's error says of it, and the rest is
    /// sealed: the log does not stop on it.
    #[test]
    fn a_seal_sets_aside_lines_that_are_not_json_objects_and_seals_the_rest() {
        let d = std::env::temp_dir().join(format!("ss-aside-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let c = Connector {
            name: "feed".into(),
            dataset: String::new(),
            token_sha256: sha256_hex(b"t"),
            token_hint: "t".into(),
            webhook_secret: None,
            flush_bytes: default_flush_bytes(),
            flush_seconds: default_flush_seconds(),
            created_ms: 0,
            log: true,
            log_max_bytes: default_log_max_bytes(),
            log_url: None,
            log_writer: None,
        };
        std::fs::write(
            d.join("connectors.json"),
            serde_json::to_vec(&vec![c]).unwrap(),
        )
        .unwrap();
        let spool = d.join("spool/feed/spool.jsonl");
        std::fs::create_dir_all(spool.parent().unwrap()).unwrap();
        // A line that is not UTF-8 is not a JSON object either.
        let text = b"{\"n\":0}\n{\"n\":\"\xff\xfe\"}\n[1]\n{\"n\":1}\n";
        std::fs::write(&spool, text).unwrap();
        let cs = Connectors::open(&d).unwrap();
        assert!(cs.seal("feed").unwrap(), "the good lines are sealed");
        let segments = shapeshift_source_log::Log::at(d.join("spool/feed/log"))
            .segments()
            .unwrap();
        assert_eq!(segments.len(), 1);
        assert_eq!(
            std::fs::read_to_string(&segments[0].path).unwrap(),
            "{\"n\":0}\n{\"n\":1}\n"
        );
        let rejected = std::fs::read(d.join("spool/feed/rejected.jsonl")).unwrap();
        assert_eq!(rejected, b"{\"n\":\"\xff\xfe\"}\n[1]\n");
        assert!(!spool.exists(), "the spool was sealed");
        let error = cs.live.lock().unwrap()["feed"].stats.last_error.clone();
        assert!(error.unwrap().starts_with("2 line(s)"));
        std::fs::remove_dir_all(&d).ok();
    }

    /// A log's URL is under an allowed prefix as parsed URLs, segment by segment, and no `.` or
    /// `..` segment (plain or %-encoded) carries it out from under one.
    #[test]
    fn a_log_url_is_allowed_only_under_a_prefix_and_never_by_a_dot_segment() {
        let p = vec![
            "file:///data/logs".to_string(),
            "s3://bucket/logs/".to_string(),
        ];
        for ok in [
            "file:///data/logs",
            "file:///data/logs/orders",
            "s3://bucket/logs/a/b",
        ] {
            log_url_allowed(ok, &p).unwrap();
        }
        for refused in [
            "file:///data/logs/../../etc/x",
            "file:///data/logs/%2e%2e/%2E%2E/etc/x",
            "file:///data/logs/./x",
            "file:///data/logsx/orders",
            "file:///data",
            "s3://other/logs/a",
            "s3://bucket/logsx",
            "gs://bucket/logs/a",
        ] {
            assert!(log_url_allowed(refused, &p).is_err(), "{refused}");
        }
        assert!(log_url_allowed("file:///data/logs/x", &[]).is_err());
    }

    #[test]
    fn tokens_are_random_and_kept_as_hashes() {
        let a = new_token().unwrap();
        let b = new_token().unwrap();
        assert!(a.starts_with("ssi_") && a.len() == 4 + 64);
        assert_ne!(a, b);
        assert_eq!(sha256_hex(b"abc").len(), 64);
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }
}
