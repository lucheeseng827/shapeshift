//! A log of sealed segments in an object store: the shared log (SY5, item 5). The same files a
//! log on a disk holds (`shapeshift-source-log`), under a prefix: `log.json` with the log's id,
//! and each segment `<first>-<end>.jsonl`, named by the sequence numbers of its first record
//! and of the record after its last.
//!
//! **Written once.** `log.json` and every segment are put with a conditional create
//! (`If-None-Match: *` on S3), so neither is ever replaced: a second writer's segment of the
//! same name is refused, not written over. A put whose answer was lost is read back, and stands
//! if the store holds its bytes.
//!
//! **Sealed from a local spool.** A connector's spool stays on its own disk. A seal puts it
//! whole as the log's next segment, after writing what it is about to put beside the spool
//! (`intent`): a seal cut short between the put and the spool's removal is settled by
//! [`StoreLog::recover`] before anything is appended again, so no record is sealed twice.
//!
//! **Read in ranges.** A run reads a segment in ranged GETs of [`READ_CHUNK`] bytes, never
//! whole, through the reader of `shapeshift-source-log` (the same checks: a missing record, a
//! position past the end, a segment holding other than its name says).

use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt};
use serde_json::{json, Value};
use shapeshift_core::{Result, ShapeError};
use shapeshift_source_log::{
    parse_segment_name, segment_name, spool_records, LogStore, PinnedLog, Segment, LOG_FILE,
};

use crate::{build_store, child_key, client_err, sink_err};

/// Bytes a ranged GET of a segment fetches at a time.
pub const READ_CHUNK: u64 = 8 << 20;

/// The most a segment sealed into a store may hold: it is put with one conditional PUT, so it
/// is in memory while it is put. A connector with a log in a store keeps its spool under this
/// (`flush_bytes`, and its backpressure, bounded to fit).
pub const MAX_STORE_SEGMENT: u64 = 256 << 20;

/// The file naming the log's one writer (see [`StoreLog::claim`]).
pub const WRITER_FILE: &str = "writer.json";

/// A failure of the store, or of the spool beside it: not the spec's (a run tried again may
/// succeed).
fn log_err(e: impl std::fmt::Display) -> ShapeError {
    ShapeError::Sink(e.to_string())
}

/// A log under a prefix of an object store (`s3://`, `gs://`, `az://`, `file://`).
///
/// For sync code only: each call blocks on the log's own runtime, which panics inside an async
/// context (as dropping the last clone there does).
#[derive(Clone)]
pub struct StoreLog {
    /// The log's URL, without a trailing `/`.
    url: String,
    store: Arc<dyn ObjectStore>,
    prefix: ObjPath,
    /// Every call of this log runs on this runtime, with this log's own client: a pooled
    /// connection reused from another runtime hangs (see `StoreFiles`). It has a worker thread
    /// of its own, which drives the log's connections: calls made at once from several threads
    /// (a seal's put, a listing, a claim) each go on, none waiting on another to drive them.
    rt: Arc<tokio::runtime::Runtime>,
}

impl StoreLog {
    /// The log at `url`, as it is (nothing is read or made).
    pub fn open(url: &str) -> Result<StoreLog> {
        let url = url.trim_end_matches('/').to_string();
        let (store, prefix) = build_store(&url)?;
        StoreLog::with_store(url, store, prefix)
    }

    /// The log under `prefix` of `store` (known as `url` in what is said).
    pub fn with_store(
        url: String,
        store: Arc<dyn ObjectStore>,
        prefix: ObjPath,
    ) -> Result<StoreLog> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("store-log")
            .enable_all()
            .build()
            .map_err(sink_err)?;
        Ok(StoreLog {
            url,
            store,
            prefix,
            rt: Arc::new(rt),
        })
    }

    /// Make the log: its `log.json`, with a new id, unless one is there already (its id is
    /// kept, and the log goes on from its head).
    pub fn create(url: &str) -> Result<StoreLog> {
        let log = StoreLog::open(url)?;
        log.ensure_id()?;
        Ok(log)
    }

    /// Put `log.json` once. Lost answers are read back: whichever id is there stands.
    pub fn ensure_id(&self) -> Result<String> {
        if let Some(id) = LogStore::id(self)? {
            return Ok(id);
        }
        let id = uuid::Uuid::new_v4().to_string();
        let body = json!({ "id": id }).to_string().into_bytes();
        let key = self.key(LOG_FILE);
        match self.put_once(&key, body) {
            Ok(()) | Err(PutError::Taken) => {}
            Err(PutError::Failed(e)) => return Err(e),
        }
        LogStore::id(self)?.ok_or_else(|| {
            log_err(format!(
                "{}/{LOG_FILE} could not be read back after it was put",
                self.url
            ))
        })
    }

    /// The writer that has claimed the log, if one has.
    pub fn writer(&self) -> Result<Option<String>> {
        let Some(bytes) = self.get_opt(&self.key(WRITER_FILE))? else {
            return Ok(None);
        };
        serde_json::from_slice::<Value>(&bytes)
            .ok()
            .and_then(|v| v["writer"].as_str().map(str::to_string))
            .map(Some)
            .ok_or_else(|| log_err(format!("{}/{WRITER_FILE} names no writer", self.url)))
    }

    /// Claim the log for `writer`, once (`writer.json`, put with a conditional create). A log
    /// has one writer: a second one numbering from the same head with another count would put
    /// overlapping segments, which every reader refuses as damage. Ok when the log is this
    /// writer's (claimed now or before); an error naming the other otherwise.
    pub fn claim(&self, writer: &str) -> Result<()> {
        let key = self.key(WRITER_FILE);
        if self.writer()?.is_none() {
            // A claim, and every segment after it, hold only on a store that refuses a second
            // create of a key: tried first.
            self.creates_once()?;
            let body = json!({ "writer": writer }).to_string().into_bytes();
            match self.put_once(&key, body) {
                Ok(()) | Err(PutError::Taken) => {}
                Err(PutError::Failed(e)) => return Err(e),
            }
        }
        match self.writer()? {
            Some(w) if w == writer => Ok(()),
            Some(other) => Err(self.taken_by(&other)),
            None => Err(log_err(format!(
                "{}/{WRITER_FILE} could not be read back after it was put",
                self.url
            ))),
        }
    }

    /// Whether the log is `writer`'s now: an error naming the writer that has claimed it, or
    /// saying that none has. A seal never claims the log again: a claim removed by hand (so that
    /// another writer may have the log) stops the writer whose claim it was. A seal checks it
    /// just before its put, after its spool was taken ([`StoreLog::seal_staged`]), so nothing
    /// posted after the claim was removed is put. Checked, then put (no store puts a key on
    /// condition of another): a seal whose check came first may still put what was posted
    /// before the claim was removed.
    pub fn check_writer(&self, writer: &str) -> Result<()> {
        match self.writer()? {
            Some(w) if w == writer => Ok(()),
            Some(other) => Err(self.taken_by(&other)),
            None => Err(log_err(format!(
                "{}/{WRITER_FILE} is gone: this writer's claim on the log was let go, so it \
                 seals nothing more into it until it claims the log again",
                self.url
            ))),
        }
    }

    fn taken_by(&self, other: &str) -> ShapeError {
        log_err(format!(
            "the log at {} is written by another writer ({other}): one writer seals into a log. \
             If that one is gone for good, remove {}/{WRITER_FILE}",
            self.url, self.url
        ))
    }

    /// Let go of `writer`'s claim on the log, so another may claim it: `writer.json` removed,
    /// if it is still `writer`'s. `true` when it was.
    ///
    /// Looked at, then removed: no store removes a key only if it holds given bytes. That is
    /// enough with one writer per log: only `writer`'s own claim is there to remove, and no
    /// other can claim the log until it is gone.
    pub fn release(&self, writer: &str) -> Result<bool> {
        if self.writer()?.as_deref() != Some(writer) {
            return Ok(false);
        }
        let store = self.store.clone();
        let key = self.key(WRITER_FILE);
        self.rt.block_on(async move {
            match store.delete(&key).await {
                Ok(()) => Ok(true),
                Err(object_store::Error::NotFound { .. }) => Ok(false),
                Err(e) => Err(client_err(e)),
            }
        })
    }

    /// Where the log ends: the sequence number its next record will have.
    pub fn head(&self) -> Result<u64> {
        Ok(LogStore::segments(self)?.last().map_or(0, |s| s.end))
    }

    /// Seal `spool` into the log as its next segment: staged beside it (renamed aside whole),
    /// then put by [`StoreLog::seal_staged`]. A spool with a line that is not a JSON object is
    /// refused and left as it is. `None` when it holds no record. (A connector stages under its
    /// spool's lock and puts with none held; this does both, for a writer with no posts coming.)
    /// No claim is checked: for a log no writer has claimed (a test, a log made by hand).
    pub fn seal(&self, spool: &Path, intent: &Path) -> Result<Option<Segment>> {
        if !spool.exists() || spool_records(spool)? == 0 {
            return Ok(None);
        }
        let staged = staged_name(spool);
        std::fs::rename(spool, &staged)
            .map_err(|e| log_err(format!("staging {}: {e}", spool.display())))?;
        sync_parent(&staged).map_err(|e| log_err(format!("staging {}: {e}", spool.display())))?;
        self.put_staged(&staged, intent, None)
    }

    /// Put `staged` (a spool renamed aside whole, never written again) into the log as its next
    /// segment, numbered from the head on: put once, so it is there whole or not at all, and
    /// never changed afterwards. Its records are its non-blank lines, each a JSON object
    /// (`shapeshift_source_log::spool_records`). `None` when it holds no record.
    ///
    /// What is put, and from which staged file, is written to `intent` first, and the staged
    /// file is removed (then the intent) once the put stands. A seal cut short anywhere in
    /// between is settled when this is run again on the same staged file: if the store holds
    /// its bytes under the name the intent gives, it is sealed already. An intent for another
    /// staged file (left by a seal cut short after its own file went) is only removed. One
    /// writer seals a log at a time (see [`StoreLog::claim`]): a segment of the same name put by
    /// another is refused, never written over.
    ///
    /// `writer`'s claim is checked just before the put ([`StoreLog::check_writer`]): a claim let
    /// go since `staged` was taken stops the seal before it puts anything, `staged` kept, so
    /// nothing posted after the claim was let go is put. A seal that stood already is only
    /// settled, claim or none: it puts nothing.
    pub fn seal_staged(
        &self,
        staged: &Path,
        intent: &Path,
        writer: &str,
    ) -> Result<Option<Segment>> {
        self.put_staged(staged, intent, Some(writer))
    }

    /// [`StoreLog::seal_staged`], its claim checked only with `writer`: `None` is for
    /// [`StoreLog::seal`] alone (a log no writer has claimed).
    fn put_staged(
        &self,
        staged: &Path,
        intent: &Path,
        writer: Option<&str>,
    ) -> Result<Option<Segment>> {
        let staged_file = staged
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default()
            .to_string();
        if let Some((name, len, of)) = read_intent(intent)? {
            if of == staged_file {
                let bytes = std::fs::read(staged)
                    .map_err(|e| log_err(format!("reading {}: {e}", staged.display())))?;
                if bytes.len() as u64 == len && self.holds(&self.key(&name), &bytes)? == Some(true)
                {
                    // Put already, and stood: only its leaving was cut short.
                    remove_durably(staged)?;
                    remove_durably(intent)?;
                    let (first, end) = parse_segment_name(&name).unwrap_or((0, 0));
                    return Ok(Some(Segment {
                        first,
                        end,
                        path: PathBuf::from(format!("{}/{name}", self.url)),
                        bytes: len,
                        modified_ms: Some(shapeshift_source_log::now_ms()),
                    }));
                }
            }
            remove_durably(intent)?;
        }
        let len = std::fs::metadata(staged)
            .map_err(|e| log_err(format!("reading {}: {e}", staged.display())))?
            .len();
        if len > MAX_STORE_SEGMENT {
            return Err(log_err(format!(
                "{} holds {len} bytes, more than a segment of a log in a store may ({} MiB): it \
                 is put whole",
                staged.display(),
                MAX_STORE_SEGMENT >> 20
            )));
        }
        let records = spool_records(staged)?;
        if records == 0 {
            remove_durably(staged)?;
            return Ok(None);
        }
        let bytes = std::fs::read(staged)
            .map_err(|e| log_err(format!("reading {}: {e}", staged.display())))?;
        let first = self.head()?;
        let end = first + records;
        let name = segment_name(first, end);
        // Last before the put, and before the intent (a seal stopped here leaves only `staged`):
        // a claim removed while this was staged or listing stops it.
        if let Some(writer) = writer {
            self.check_writer(writer)?;
        }
        write_durably(
            intent,
            json!({ "segment": name, "bytes": len, "staged": staged_file })
                .to_string()
                .as_bytes(),
        )?;
        // Moved, not copied: the segment is held once while it is put.
        match self.put_once(&self.key(&name), bytes) {
            Ok(()) => {}
            Err(PutError::Taken) => {
                remove_durably(intent)?;
                return Err(log_err(format!(
                    "{}/{name} is there already: another writer sealed into this log (one \
                     writer per log)",
                    self.url
                )));
            }
            // Not known to have landed: the intent stays, for the next try to settle.
            Err(PutError::Failed(e)) => return Err(e),
        }
        remove_durably(staged)?;
        remove_durably(intent)?;
        Ok(Some(Segment {
            first,
            end,
            path: PathBuf::from(format!("{}/{name}", self.url)),
            bytes: len,
            modified_ms: Some(shapeshift_source_log::now_ms()),
        }))
    }

    fn key(&self, name: &str) -> ObjPath {
        child_key(&self.prefix, name)
    }

    /// Whether the store refuses a second conditional create of a key, as a log needs. A store
    /// that takes `If-None-Match: *` and ignores it answers every put `Ok`, and a second writer
    /// would replace segments with no error. Tried on a key of its own (`probe-<random>`, never
    /// a segment's name): put, put again, and removed, three requests when a writer claims the
    /// log.
    fn creates_once(&self) -> Result<()> {
        let key = self.key(&format!("{PROBE_PREFIX}{}", uuid::Uuid::new_v4().simple()));
        match self.put_once(&key, b"1".to_vec()) {
            Ok(()) => {}
            Err(PutError::Taken) => {
                return Err(log_err(format!(
                    "{}: a new key of its own held other bytes as it was put",
                    self.url
                )))
            }
            Err(PutError::Failed(e)) => return Err(e),
        }
        let store = self.store.clone();
        let k = key.clone();
        let again = self.rt.block_on(async move {
            let opts = object_store::PutOptions {
                mode: object_store::PutMode::Create,
                ..Default::default()
            };
            let again = store
                .put_opts(&k, bytes::Bytes::from_static(b"2").into(), opts)
                .await;
            let removed = match store.delete(&k).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
                Err(e) => Err(e),
            };
            (again, removed)
        });
        if let Err(e) = again.1 {
            // Not a segment's name: no reader takes it for one.
            tracing::warn!(log = %self.url, key = %key, error = %e, "could not remove a probe of conditional creates");
        }
        match again.0 {
            Err(
                object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. },
            ) => Ok(()),
            Ok(_) => Err(log_err(format!(
                "{}: this store took a second conditional create of the same key, so it does not \
                 honour `If-None-Match`, which a log needs (its segments are put once, never \
                 replaced, and its one writer is told from another by it)",
                self.url
            ))),
            Err(e) => Err(log_err(format!(
                "{}: could not tell whether this store honours conditional creates: {e}",
                self.url
            ))),
        }
    }

    /// Whether `key` holds `bytes`: `None` when nothing is there. Its size is looked at first,
    /// and its bytes read only when the sizes agree, so an object of another size (another
    /// writer's) is told without reading it.
    fn holds(&self, key: &ObjPath, bytes: &[u8]) -> Result<Option<bool>> {
        let store = self.store.clone();
        let k = key.clone();
        let size = self.rt.block_on(async move {
            match store.head(&k).await {
                Ok(meta) => Ok(Some(meta.size)),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(e) => Err(client_err(e)),
            }
        })?;
        match size {
            None => Ok(None),
            Some(n) if n != bytes.len() as u64 => Ok(Some(false)),
            // Gone between the two looks: nothing is there, not another writer's object.
            Some(_) => Ok(self.get_opt(key)?.map(|there| there[..] == bytes[..])),
        }
    }

    fn get_opt(&self, key: &ObjPath) -> Result<Option<Vec<u8>>> {
        let store = self.store.clone();
        let key = key.clone();
        self.rt.block_on(async move {
            match store.get(&key).await {
                Ok(g) => Ok(Some(g.bytes().await.map_err(client_err)?.to_vec())),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(e) => Err(client_err(e)),
            }
        })
    }

    /// Put `bytes` at `key` only if nothing is there. An error is not always a failure: the
    /// key is read back, and holding these bytes, the put stands.
    fn put_once(&self, key: &ObjPath, bytes: Vec<u8>) -> std::result::Result<(), PutError> {
        let store = self.store.clone();
        let k = key.clone();
        let payload = bytes::Bytes::from(bytes);
        let sent = payload.clone();
        let put = self.rt.block_on(async move {
            let opts = object_store::PutOptions {
                mode: object_store::PutMode::Create,
                ..Default::default()
            };
            store.put_opts(&k, sent.into(), opts).await
        });
        let e = match put {
            Ok(_) => return Ok(()),
            Err(e @ object_store::Error::NotImplemented { .. }) => {
                return Err(PutError::Failed(log_err(format!(
                    "{}: this store does not honour conditional creates, which a log needs (its \
                     segments are put once, never replaced): {e}",
                    self.url
                ))))
            }
            Err(e) => e,
        };
        match self.holds(key, &payload) {
            Ok(Some(true)) => Ok(()),
            Ok(Some(false)) => Err(PutError::Taken),
            Ok(None) => Err(PutError::Failed(client_err(e))),
            Err(read) => Err(PutError::Failed(log_err(format!(
                "{e}; and reading it back: {read}"
            )))),
        }
    }
}

enum PutError {
    /// Another writer's object is there.
    Taken,
    Failed(ShapeError),
}

impl LogStore for StoreLog {
    fn location(&self) -> String {
        self.url.clone()
    }

    fn id(&self) -> Result<Option<String>> {
        let Some(bytes) = self.get_opt(&self.key(LOG_FILE))? else {
            return Ok(None);
        };
        serde_json::from_slice::<Value>(&bytes)
            .ok()
            .and_then(|v| v["id"].as_str().map(str::to_string))
            .map(Some)
            .ok_or_else(|| log_err(format!("{}/{LOG_FILE} holds no log id", self.url)))
    }

    fn segments(&self) -> Result<Vec<Segment>> {
        let store = self.store.clone();
        let prefix = self.prefix.clone();
        let listed = self.rt.block_on(async move {
            match store.list_with_delimiter(Some(&prefix)).await {
                Ok(l) => Ok(l.objects),
                Err(object_store::Error::NotFound { .. }) => Ok(Vec::new()),
                Err(e) => Err(client_err(e)),
            }
        })?;
        let mut out: Vec<Segment> = listed
            .into_iter()
            .filter_map(|o| {
                let name = o.location.filename()?.to_string();
                let (first, end) = parse_segment_name(&name)?;
                Some(Segment {
                    first,
                    end,
                    path: PathBuf::from(format!("{}/{name}", self.url)),
                    bytes: o.size,
                    modified_ms: Some(o.last_modified.timestamp_millis()),
                })
            })
            .collect();
        out.sort_by_key(|s| s.first);
        for w in out.windows(2) {
            if w[1].first < w[0].end {
                return Err(log_err(format!(
                    "the log at {} is damaged: segments {} and {} overlap",
                    self.url,
                    w[0].path.display(),
                    w[1].path.display()
                )));
            }
        }
        Ok(out)
    }

    fn pin(&self) -> Result<Box<dyn PinnedLog>> {
        // Segments in a store are put once and never replaced: a name read later is the
        // segment listed, unless the log was made again, which its id tells.
        Ok(Box::new(StorePin {
            id: LogStore::id(self)?,
            log: self.clone(),
        }))
    }

    fn delete(&self, segment: &Segment) -> Result<bool> {
        let store = self.store.clone();
        let key = self.key(&segment_name(segment.first, segment.end));
        self.rt.block_on(async move {
            match store.delete(&key).await {
                Ok(()) => Ok(true),
                Err(object_store::Error::NotFound { .. }) => Ok(false),
                Err(e) => Err(client_err(e)),
            }
        })
    }

    fn settle(&self) -> Result<()> {
        Ok(())
    }
}

/// A log in a store, pinned for one run: its id as it was pinned. A store has no handle to hold
/// as a directory's, so a log made again at its URL is told by its id, read again after each
/// listing and by [`PinnedLog::still_there`]. A log taken away and put back between two reads
/// of its id (its `log.json` and segments replaced, then restored) cannot be told apart from
/// one never moved: a log made again belongs at a URL of its own.
struct StorePin {
    log: StoreLog,
    id: Option<String>,
}

impl PinnedLog for StorePin {
    fn id(&self) -> Result<Option<String>> {
        Ok(self.id.clone())
    }

    fn segments(&self) -> Result<Vec<Segment>> {
        let listed = LogStore::segments(&self.log)?;
        if !self.still_there()? {
            return Err(log_err(format!(
                "the log at {} was made again while it was listed: open it again",
                self.log.url
            )));
        }
        Ok(listed)
    }

    fn still_there(&self) -> Result<bool> {
        Ok(LogStore::id(&self.log)? == self.id)
    }

    fn open(&self, segment: &Segment) -> std::io::Result<Box<dyn Read + Send>> {
        self.log.open_segment(segment)
    }
}

impl StoreLog {
    /// A segment's bytes, read in ranges: `NotFound` when it is gone.
    fn open_segment(&self, segment: &Segment) -> std::io::Result<Box<dyn Read + Send>> {
        let mut r = RangeReader {
            log: self.clone(),
            key: self.key(&segment_name(segment.first, segment.end)),
            size: segment.bytes,
            pos: 0,
            chunk: bytes::Bytes::new(),
        };
        // Its first range fetched now, not at its first read: a segment deleted since it was
        // listed (a prune meanwhile) is told at its opening, as on a disk.
        r.fill()?;
        Ok(Box::new(r))
    }
}

/// A segment read in ranged GETs of [`READ_CHUNK`] bytes.
struct RangeReader {
    log: StoreLog,
    key: ObjPath,
    size: u64,
    pos: u64,
    chunk: bytes::Bytes,
}

impl RangeReader {
    /// Fetch the next range, if the segment has more: `NotFound` when it is gone.
    fn fill(&mut self) -> std::io::Result<()> {
        if self.pos < self.size {
            let end = (self.pos + READ_CHUNK).min(self.size);
            let store = self.log.store.clone();
            let key = self.key.clone();
            let range = self.pos..end;
            self.chunk = self
                .log
                .rt
                .block_on(async move { store.get_range(&key, range).await })
                .map_err(|e| match e {
                    object_store::Error::NotFound { .. } => {
                        std::io::Error::new(std::io::ErrorKind::NotFound, e.to_string())
                    }
                    e => std::io::Error::other(e.to_string()),
                })?;
            if self.chunk.is_empty() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "the segment is shorter than listed",
                ));
            }
            self.pos += self.chunk.len() as u64;
        }
        Ok(())
    }
}

impl Read for RangeReader {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if self.chunk.is_empty() {
            if self.pos >= self.size {
                return Ok(0);
            }
            self.fill()?;
        }
        let n = out.len().min(self.chunk.len());
        out[..n].copy_from_slice(&self.chunk.split_to(n));
        Ok(n)
    }
}

/// The name a spool is staged under before its put: beside it, `sealing-<random>.jsonl`, so an
/// intent names one staged file and never a later one.
pub fn staged_name(spool: &Path) -> PathBuf {
    spool.with_file_name(format!(
        "{STAGED_PREFIX}{}.jsonl",
        uuid::Uuid::new_v4().simple()
    ))
}

/// What a staged spool's name begins with (see [`staged_name`]).
pub const STAGED_PREFIX: &str = "sealing-";

/// What the key of a probe of conditional creates begins with (see `StoreLog::claim`).
const PROBE_PREFIX: &str = "probe-";

/// What `intent` says a seal put: the segment's name, its bytes, and the staged file's name.
/// `None` when there is no intent.
fn read_intent(intent: &Path) -> Result<Option<(String, u64, String)>> {
    let text = match std::fs::read(intent) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(log_err(format!("reading {}: {e}", intent.display()))),
    };
    let parsed = serde_json::from_slice::<Value>(&text).ok().and_then(|v| {
        Some((
            v["segment"].as_str()?.to_string(),
            v["bytes"].as_u64()?,
            v["staged"].as_str()?.to_string(),
        ))
    });
    match parsed.filter(|(n, _, _)| parse_segment_name(n).is_some()) {
        Some(p) => Ok(Some(p)),
        None => Err(log_err(format!(
            "{} is not a seal's intent: look at it, and remove it",
            intent.display()
        ))),
    }
}

/// Write `bytes` to `path` whole and durably: written under a name of its own, synced, renamed
/// over, and its directory synced.
fn write_durably(path: &Path, bytes: &[u8]) -> Result<()> {
    let fail = |e: std::io::Error| log_err(format!("writing {}: {e}", path.display()));
    // A name of its own, so no two writes (nor a leftover) meet.
    let tmp = path.with_file_name(format!(
        ".{}.{}.tmp",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("file"),
        uuid::Uuid::new_v4().simple()
    ));
    {
        let mut f = std::fs::File::create(&tmp).map_err(fail)?;
        std::io::Write::write_all(&mut f, bytes).map_err(fail)?;
        f.sync_all().map_err(fail)?;
    }
    std::fs::rename(&tmp, path).map_err(fail)?;
    sync_parent(path).map_err(fail)
}

/// Remove `path` (gone already is as wanted), and sync its directory.
fn remove_durably(path: &Path) -> Result<()> {
    let fail = |e: std::io::Error| log_err(format!("removing {}: {e}", path.display()));
    match std::fs::remove_file(path) {
        Ok(()) => sync_parent(path).map_err(fail),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(fail(e)),
    }
}

#[cfg(unix)]
fn sync_parent(path: &Path) -> std::io::Result<()> {
    let dir = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    std::fs::File::open(dir)?.sync_all()
}

#[cfg(not(unix))]
fn sync_parent(_: &Path) -> std::io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use shapeshift_core::{Bounds, Position, Source};
    use shapeshift_source_log::LogSource;

    fn tmp(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("ss-storelog-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn url(dir: &Path) -> String {
        format!("file://{}", dir.display())
    }

    /// A spool of `n` records numbered from `v`.
    fn spool(at: &Path, v: u64, n: u64) {
        let text: String = (v..v + n).map(|i| format!("{{\"v\":{i}}}\n")).collect();
        std::fs::write(at, text).unwrap();
    }

    fn read(src: &mut LogSource, start: Option<u64>) -> (Vec<u64>, u64) {
        let recs: Vec<Value> = src
            .open(start.map(|s| Position::At(json!(s))), Bounds::default())
            .unwrap()
            .collect::<Result<_>>()
            .unwrap();
        let next = match src.outcome().unwrap().0 {
            Some(Position::At(v)) => v.as_u64().unwrap(),
            other => panic!("{other:?}"),
        };
        (
            recs.iter().map(|r| r["v"].as_u64().unwrap()).collect(),
            next,
        )
    }

    /// A log named `file:/…` (one slash, as a catalog writes a local place) is the log at the
    /// `file://` URL of the same path: its id, and what is sealed through one read through the
    /// other.
    #[test]
    fn a_log_named_with_one_slash_is_the_same_log() {
        let d = tmp("one-slash");
        let (store_dir, local) = (d.join("store"), d.join("local"));
        std::fs::create_dir_all(&store_dir).unwrap();
        std::fs::create_dir_all(&local).unwrap();
        let log = StoreLog::create(&url(&store_dir)).unwrap();
        let (sp, intent) = (local.join("spool.jsonl"), local.join("sealing.json"));
        spool(&sp, 0, 3);
        log.seal(&sp, &intent).unwrap().unwrap();
        let one_slash = format!("file:{}", store_dir.display());
        assert!(crate::is_object_url(&one_slash));
        let same = StoreLog::open(&one_slash).unwrap();
        assert_eq!(LogStore::id(&same).unwrap(), LogStore::id(&log).unwrap());
        let mut src = LogSource::on(std::sync::Arc::new(same)).unwrap();
        assert_eq!(read(&mut src, None), (vec![0, 1, 2], 3));
        std::fs::remove_dir_all(&d).ok();
    }

    /// Sealed into a store, read back from the table's position, and pruned behind it: the
    /// same log as on a disk, its segments put once.
    #[test]
    fn a_log_in_a_store_is_sealed_read_from_its_position_and_pruned() {
        let d = tmp("round");
        let (store_dir, local) = (d.join("store"), d.join("local"));
        std::fs::create_dir_all(&store_dir).unwrap();
        std::fs::create_dir_all(&local).unwrap();
        let log = StoreLog::create(&url(&store_dir)).unwrap();
        let id = LogStore::id(&log).unwrap().unwrap();
        assert_eq!(
            LogStore::id(&StoreLog::create(&url(&store_dir)).unwrap()).unwrap(),
            Some(id.clone()),
            "made again, it keeps its id"
        );
        let (sp, intent) = (local.join("spool.jsonl"), local.join("sealing.json"));
        spool(&sp, 0, 2);
        let s = log.seal(&sp, &intent).unwrap().unwrap();
        assert_eq!((s.first, s.end), (0, 2));
        assert!(
            !sp.exists() && !intent.exists(),
            "the spool and the intent go"
        );
        spool(&sp, 2, 1);
        log.seal(&sp, &intent).unwrap().unwrap();
        assert_eq!(log.head().unwrap(), 3);
        assert!(log.seal(&sp, &intent).unwrap().is_none(), "nothing to seal");

        let mut src = LogSource::on(Arc::new(log.clone())).unwrap();
        assert_eq!(src.identity(), format!("log {id}"));
        assert_eq!(read(&mut src, None), (vec![0, 1, 2], 3));
        assert_eq!(read(&mut src, Some(1)), (vec![1, 2], 3));

        // Pruned behind position 3: every segment but the newest.
        let (p, r) = shapeshift_source_log::prune(&log, &id, 3, 0, i64::MAX);
        r.unwrap();
        assert_eq!(p.segments, 1);
        let left: Vec<u64> = LogStore::segments(&log)
            .unwrap()
            .iter()
            .map(|s| s.first)
            .collect();
        assert_eq!(left, vec![2]);
        assert_eq!(read(&mut src, Some(3)), (vec![], 3));
        // Another log's id prunes nothing.
        let (p, r) = shapeshift_source_log::prune(&log, "other", 3, 0, i64::MAX);
        assert_eq!(p.segments, 0);
        assert!(r.is_ok(), "nothing old enough to try");
        std::fs::remove_dir_all(&d).ok();
    }

    /// A seal cut short after its put, before its staged file went: settled when it is run
    /// again on that file, never put twice; an intent left for a file already gone is only
    /// removed, and a later staged file with the same bytes is put as its own segment.
    #[test]
    fn a_seal_cut_short_after_its_put_is_settled_and_never_sealed_twice() {
        let d = tmp("cut");
        let (store_dir, local) = (d.join("store"), d.join("local"));
        std::fs::create_dir_all(&store_dir).unwrap();
        std::fs::create_dir_all(&local).unwrap();
        let log = StoreLog::create(&url(&store_dir)).unwrap();
        let intent = local.join("sealing.json");
        // As a seal leaves it when stopped between its put and the staged file's removal.
        let staged = staged_name(&local.join("spool.jsonl"));
        spool(&staged, 0, 2);
        let bytes = std::fs::read(&staged).unwrap();
        let name = segment_name(0, 2);
        let of = staged.file_name().unwrap().to_str().unwrap().to_string();
        write_durably(
            &intent,
            json!({ "segment": name, "bytes": bytes.len(), "staged": of })
                .to_string()
                .as_bytes(),
        )
        .unwrap();
        assert!(log.put_once(&log.key(&name), bytes.clone()).is_ok());
        let s = log.put_staged(&staged, &intent, None).unwrap().unwrap();
        assert_eq!((s.first, s.end), (0, 2), "settled, not put again");
        assert!(!staged.exists() && !intent.exists());
        assert_eq!(log.head().unwrap(), 2);

        // Cut short after the staged file went, before the intent: a later staged file with
        // the very same bytes is not taken for it, and is sealed as its own segment.
        write_durably(
            &intent,
            json!({ "segment": name, "bytes": bytes.len(), "staged": of })
                .to_string()
                .as_bytes(),
        )
        .unwrap();
        let again = staged_name(&local.join("spool.jsonl"));
        std::fs::write(&again, &bytes).unwrap();
        let s = log.put_staged(&again, &intent, None).unwrap().unwrap();
        assert_eq!((s.first, s.end), (2, 4));
        assert!(!intent.exists());

        // An intent whose put never landed: put now, from the head.
        let third = staged_name(&local.join("spool.jsonl"));
        spool(&third, 9, 1);
        write_durably(
            &intent,
            json!({ "segment": segment_name(4, 5), "bytes": 8,
                    "staged": third.file_name().unwrap().to_str().unwrap() })
            .to_string()
            .as_bytes(),
        )
        .unwrap();
        let s = log.put_staged(&third, &intent, None).unwrap().unwrap();
        assert_eq!((s.first, s.end), (4, 5));
        let mut src = LogSource::on(Arc::new(log.clone())).unwrap();
        assert_eq!(read(&mut src, None), (vec![0, 1, 0, 1, 9], 5));
        std::fs::remove_dir_all(&d).ok();
    }

    /// A second writer's segment of the same name is refused, never written over; the spool
    /// is kept for the next seal, numbered anew.
    #[test]
    fn a_segment_another_writer_put_first_is_never_written_over() {
        let d = tmp("two");
        let (store_dir, local) = (d.join("store"), d.join("local"));
        std::fs::create_dir_all(&store_dir).unwrap();
        std::fs::create_dir_all(&local).unwrap();
        let log = StoreLog::create(&url(&store_dir)).unwrap();
        let (sp, intent) = (local.join("spool.jsonl"), local.join("sealing.json"));
        // The other writer's [0,2), put while this one was listing (here, before).
        let theirs = b"{\"v\":100}\n{\"v\":101}\n".to_vec();
        assert!(log.put_once(&log.key(&segment_name(0, 2)), theirs).is_ok());
        // This one numbers from the head it sees: with theirs there, from 2.
        spool(&sp, 0, 2);
        assert_eq!(log.seal(&sp, &intent).unwrap().unwrap().first, 2);
        // A name taken under this writer's feet is refused.
        spool(&sp, 5, 1);
        let name = segment_name(4, 5);
        assert!(log
            .put_once(&log.key(&name), b"{\"v\":9}\n".to_vec())
            .is_ok());
        assert!(matches!(
            log.put_once(&log.key(&name), b"{\"v\":5}\n".to_vec()),
            Err(PutError::Taken)
        ));
        assert_eq!(
            log.get_opt(&log.key(&name)).unwrap().unwrap(),
            b"{\"v\":9}\n".to_vec(),
            "never written over"
        );
        std::fs::remove_dir_all(&d).ok();
    }

    /// A segment deleted after it was listed (a prune meanwhile) is told when it is opened, as
    /// `NotFound`, which the reader names; not at its first read, as a failed read.
    #[test]
    fn a_segment_deleted_after_its_listing_is_not_found_at_its_opening() {
        let d = tmp("gone");
        let (store_dir, local) = (d.join("store"), d.join("local"));
        std::fs::create_dir_all(&store_dir).unwrap();
        std::fs::create_dir_all(&local).unwrap();
        let log = StoreLog::create(&url(&store_dir)).unwrap();
        spool(&local.join("spool.jsonl"), 0, 2);
        log.seal(&local.join("spool.jsonl"), &local.join("sealing.json"))
            .unwrap()
            .unwrap();
        let pinned = LogStore::pin(&log).unwrap();
        let listed = pinned.segments().unwrap();
        assert!(pinned.open(&listed[0]).is_ok());
        std::fs::remove_file(store_dir.join(segment_name(0, 2))).unwrap();
        let e = pinned.open(&listed[0]).err().unwrap();
        assert_eq!(e.kind(), std::io::ErrorKind::NotFound, "{e}");
        std::fs::remove_dir_all(&d).ok();
    }

    /// A log made again at its URL after it was pinned is another log: its listing through the
    /// pin is refused, and the pin says it is no longer there. A store has no handle to hold:
    /// the log is told by its id, read again after the listing.
    #[test]
    fn a_log_made_again_at_its_url_is_not_listed_for_the_one_pinned() {
        let d = tmp("pinned");
        let (store_dir, local) = (d.join("store"), d.join("local"));
        std::fs::create_dir_all(&store_dir).unwrap();
        std::fs::create_dir_all(&local).unwrap();
        let log = StoreLog::create(&url(&store_dir)).unwrap();
        spool(&local.join("spool.jsonl"), 0, 5);
        log.seal(&local.join("spool.jsonl"), &local.join("sealing.json"))
            .unwrap()
            .unwrap();
        let pinned = LogStore::pin(&log).unwrap();
        assert_eq!(pinned.segments().unwrap().len(), 1);
        assert!(pinned.still_there().unwrap());

        std::fs::remove_dir_all(&store_dir).unwrap();
        std::fs::create_dir_all(&store_dir).unwrap();
        let again = StoreLog::create(&url(&store_dir)).unwrap();
        assert_ne!(LogStore::id(&again).unwrap(), pinned.id().unwrap());
        assert!(!pinned.still_there().unwrap());
        let e = pinned.segments().err().unwrap().to_string();
        assert!(e.contains("made again while it was listed"), "{e}");
        std::fs::remove_dir_all(&d).ok();
    }

    /// A log has one writer: claimed once, the same writer may claim it again, and another is
    /// refused by name; `writer.json` is never taken for a segment.
    #[test]
    fn a_log_has_one_writer_and_another_is_refused() {
        let d = tmp("writer");
        let log = StoreLog::create(&url(&d)).unwrap();
        assert_eq!(log.writer().unwrap(), None);
        log.claim("console-a").unwrap();
        log.claim("console-a").unwrap();
        log.check_writer("console-a").unwrap();
        let e = log.claim("console-b").unwrap_err().to_string();
        assert!(e.contains("written by another writer (console-a)"), "{e}");
        assert!(e.contains(WRITER_FILE), "{e}");
        let e = log.check_writer("console-b").unwrap_err().to_string();
        assert!(e.contains("written by another writer (console-a)"), "{e}");
        assert_eq!(log.writer().unwrap(), Some("console-a".to_string()));
        assert!(LogStore::segments(&log).unwrap().is_empty());
        // Let go only by its own writer; then another may claim it, and the first, checking
        // before a seal, finds its claim gone rather than taking the log back.
        assert!(!log.release("console-b").unwrap());
        assert!(log.release("console-a").unwrap());
        let e = log.check_writer("console-a").unwrap_err().to_string();
        assert!(e.contains("is gone"), "{e}");
        assert_eq!(log.writer().unwrap(), None, "a check claims nothing");
        log.claim("console-b").unwrap();
        std::fs::remove_dir_all(&d).ok();
    }

    /// A claim let go after a seal checked it and took its spool (removed by hand, so that
    /// another writer may have the log) stops the seal before its put: nothing is put, the
    /// staged spool is kept, and no intent is left. Claimed again by its writer, it is put. A
    /// seal that stood already is settled with the claim gone: it puts nothing.
    #[test]
    fn a_claim_let_go_after_a_spool_was_staged_stops_its_put() {
        let d = tmp("letgo");
        let (store_dir, local) = (d.join("store"), d.join("local"));
        std::fs::create_dir_all(&store_dir).unwrap();
        std::fs::create_dir_all(&local).unwrap();
        let log = StoreLog::create(&url(&store_dir)).unwrap();
        log.claim("console-a").unwrap();
        let intent = local.join("sealing.json");
        // As a connector seals: the claim checked, the spool staged, and the claim removed then.
        log.check_writer("console-a").unwrap();
        let staged = staged_name(&local.join("spool.jsonl"));
        spool(&staged, 0, 2);
        std::fs::remove_file(store_dir.join(WRITER_FILE)).unwrap();
        let e = log
            .seal_staged(&staged, &intent, "console-a")
            .unwrap_err()
            .to_string();
        assert!(e.contains("is gone"), "{e}");
        assert!(staged.exists(), "the staged spool is kept");
        assert!(!intent.exists(), "no intent is left");
        assert_eq!(log.head().unwrap(), 0, "nothing put");
        assert_eq!(log.writer().unwrap(), None, "not claimed again");
        // Claimed by another meanwhile: stopped the same way, by name.
        log.claim("console-b").unwrap();
        let e = log
            .seal_staged(&staged, &intent, "console-a")
            .unwrap_err()
            .to_string();
        assert!(e.contains("written by another writer (console-b)"), "{e}");
        assert_eq!(log.head().unwrap(), 0, "nothing put");
        // Let go by the other, and claimed again by its writer: put.
        assert!(log.release("console-b").unwrap());
        log.claim("console-a").unwrap();
        let s = log
            .seal_staged(&staged, &intent, "console-a")
            .unwrap()
            .unwrap();
        assert_eq!((s.first, s.end), (0, 2));
        assert!(!staged.exists() && !intent.exists());

        // A seal cut short after its put stood, before its staged file went, and the claim
        // removed since: settled, not stopped, and not put again.
        let left = staged_name(&local.join("spool.jsonl"));
        spool(&left, 2, 1);
        let bytes = std::fs::read(&left).unwrap();
        let name = segment_name(2, 3);
        write_durably(
            &intent,
            json!({ "segment": name, "bytes": bytes.len(),
                    "staged": left.file_name().unwrap().to_str().unwrap() })
            .to_string()
            .as_bytes(),
        )
        .unwrap();
        assert!(log.put_once(&log.key(&name), bytes).is_ok());
        assert!(log.release("console-a").unwrap());
        let s = log
            .seal_staged(&left, &intent, "console-a")
            .unwrap()
            .unwrap();
        assert_eq!((s.first, s.end), (2, 3), "settled");
        assert!(!left.exists() && !intent.exists());
        assert_eq!(log.head().unwrap(), 3);
        std::fs::remove_dir_all(&d).ok();
    }

    /// A put whose answer was lost after the store applied it stands: read back, it holds this
    /// seal's bytes.
    #[test]
    fn a_put_whose_answer_was_lost_stands_when_the_store_holds_its_bytes() {
        let log = faulty(Fault::LosesAnswers);
        log.ensure_id().unwrap();
        // Its claim's probe too: the first put read back, the second refused.
        log.claim("console-a").unwrap();
        let d = tmp("lost");
        let (sp, intent) = (d.join("spool.jsonl"), d.join("sealing.json"));
        spool(&sp, 0, 3);
        let s = log.seal(&sp, &intent).unwrap().unwrap();
        assert_eq!((s.first, s.end), (0, 3));
        assert!(!sp.exists() && !intent.exists());
        std::fs::remove_dir_all(&d).ok();
    }

    /// A store that takes a conditional create and ignores it would let a second writer replace
    /// segments with no error: no writer claims a log there, and the probe it tried is gone.
    #[test]
    fn a_store_that_ignores_conditional_creates_is_refused_when_a_writer_claims_a_log() {
        let log = faulty(Fault::IgnoresCreates);
        log.ensure_id().unwrap();
        let e = log.claim("console-a").unwrap_err().to_string();
        assert!(e.contains("does not honour `If-None-Match`"), "{e}");
        assert_eq!(log.writer().unwrap(), None, "not claimed");
        let left: Vec<String> = log
            .rt
            .block_on(log.store.list_with_delimiter(Some(&log.prefix)))
            .unwrap()
            .objects
            .iter()
            .filter_map(|o| o.location.filename().map(str::to_string))
            .collect();
        assert_eq!(left, vec![LOG_FILE.to_string()], "the probe is removed");
    }

    fn faulty(fault: Fault) -> StoreLog {
        let inner: Arc<dyn ObjectStore> = Arc::new(Faulty {
            inner: object_store::memory::InMemory::new(),
            fault,
        });
        StoreLog::with_store("memory://log".into(), inner, ObjPath::from("log")).unwrap()
    }

    #[derive(Debug)]
    enum Fault {
        /// Applies a conditional create, then answers with an error (a lost response).
        LosesAnswers,
        /// Takes a conditional create as a plain put, replacing what is there.
        IgnoresCreates,
    }

    /// An in-memory store with a fault.
    #[derive(Debug)]
    struct Faulty {
        inner: object_store::memory::InMemory,
        fault: Fault,
    }

    impl std::fmt::Display for Faulty {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "Faulty({:?})", self.fault)
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for Faulty {
        async fn put_opts(
            &self,
            location: &ObjPath,
            payload: object_store::PutPayload,
            mut opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            let create = matches!(opts.mode, object_store::PutMode::Create);
            if create && matches!(self.fault, Fault::IgnoresCreates) {
                opts.mode = object_store::PutMode::Overwrite;
            }
            let put = self.inner.put_opts(location, payload, opts).await?;
            if create && matches!(self.fault, Fault::LosesAnswers) {
                return Err(object_store::Error::Generic {
                    store: "Faulty",
                    source: "the connection was reset".into(),
                });
            }
            Ok(put)
        }
        async fn put_multipart_opts(
            &self,
            location: &ObjPath,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(
            &self,
            location: &ObjPath,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }
        fn delete_stream(
            &self,
            locations: futures_core::stream::BoxStream<'static, object_store::Result<ObjPath>>,
        ) -> futures_core::stream::BoxStream<'static, object_store::Result<ObjPath>> {
            self.inner.delete_stream(locations)
        }
        fn list(
            &self,
            prefix: Option<&ObjPath>,
        ) -> futures_core::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &ObjPath,
            to: &ObjPath,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }
}
