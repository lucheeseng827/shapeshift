//! A tape: a run recorded at the seam, and replayed.
//!
//! A live stream gives no second look. A fault that depends on when something happened does
//! not come back when asked, and the referee prints no record, so its output cannot be read to
//! see what went wrong. A tape makes such a run happen again: [`Recorder`] wraps each side's
//! [`Log`] and writes every call and its answer to a file, and [`Tape`] answers a later run
//! from that file. The run then rules as it ruled, as often as wanted, on any machine.
//!
//! - **What it holds.** Topic and group names, offsets, timestamps, settings, and records as
//!   [`Keep`] says: by default, **keyed digests** of keys, values and header values, never
//!   their bytes (a schema id's five bytes are kept). The key is drawn when the recording
//!   starts and never written down, so a value with few possible contents cannot be found by
//!   hashing each candidate. Two records of one tape are equal exactly when their digests are,
//!   and the part that differs is still the one named, so a replay rules as the run did, and
//!   a tape can leave the network it was made in. [`Keep::Bytes`] keeps the bytes
//!   themselves; such a tape holds the data, and is never committed or sent.
//! - **Evidence.** A tape is written as a journal is: one line a call, each carrying the hash
//!   of the line before, so a change to any line but the last is refused; the last is vouched
//!   for by the head its recorder gives ([`Recorder::head`]), kept beside the tape and checked
//!   by [`Tape::open_at`].
//! - **Asked in another order.** A later version of the referee may ask what the recorded run
//!   asked in another order, or more often. A replay answers by what is asked, at the point the
//!   run had reached: the next recorded answer to the same call, or, failing that, the last one
//!   before it.
//! - **A side's registry.** Its answers are on the tape too: each schema and subject asked
//!   for, and whether the side resolves schema ids and lists subjects at all, written when the
//!   side starts being recorded. A replay compares the schemas and subjects the run compared.
//!   A tape of version 2 holds none of this (its recorder asked a side's registry nothing but
//!   schemas), so its sides replay as sides without a registry, as they did when it was made.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::path::Path;

use serde_json::{json, Value};

use crate::filelog::{format_record, parse_record};
use crate::journal::{self, Journal};
use crate::log::{Bounds, Log, Subject, TopicPartition};
use crate::record::Record;
use crate::{Error, Result};

/// The tape's format, in its first line.
const VERSION: u64 = 3;

/// The first version whose recorder asked a side's registry for its subjects, and wrote down
/// whether it has one. A tape before it is still read: its sides answer as sides without one.
const REGISTRY_VERSION: u64 = 3;

/// The oldest version read.
const OLDEST: u64 = 2;

/// What a tape keeps of a record's bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Keep {
    /// HMAC-SHA256 of each key, value and header value, under a key the tape never holds,
    /// and a value's schema id. No data.
    Digests,
    /// The bytes themselves. Such a tape holds the data: keep it where the data may be.
    Bytes,
}

impl Keep {
    fn name(self) -> &'static str {
        match self {
            Keep::Digests => "digests",
            Keep::Bytes => "bytes",
        }
    }
}

/// A secret for one tape's digests: drawn when the recording starts, and never written down.
///
/// The standard library's hasher keys are drawn from the operating system's randomness; four
/// of them, each fed the one before, make 256 bits no tape can be asked for.
fn fresh_key() -> [u8; 32] {
    use std::hash::{BuildHasher, Hasher};
    let mut key = [0u8; 32];
    let mut last = 0u64;
    for chunk in key.chunks_mut(8) {
        let mut h = std::collections::hash_map::RandomState::new().build_hasher();
        h.write_u64(last);
        last = h.finish();
        chunk.copy_from_slice(&last.to_be_bytes());
    }
    key
}

/// HMAC-SHA256 of `bytes` under `key` (RFC 2104).
fn mac(key: &[u8; 32], bytes: &[u8]) -> [u8; 32] {
    use sha2::{Digest as _, Sha256};
    let (mut ipad, mut opad) = ([0x36u8; 64], [0x5cu8; 64]);
    for (i, k) in key.iter().enumerate() {
        ipad[i] ^= k;
        opad[i] ^= k;
    }
    let inner = Sha256::new()
        .chain_update(ipad)
        .chain_update(bytes)
        .finalize();
    Sha256::new()
        .chain_update(opad)
        .chain_update(inner)
        .finalize()
        .into()
}

/// A record as a tape keeps it. Digests are keyed with the tape's own secret: a plain digest of
/// a value with few possible contents (a flag, a small number, a status) is found by hashing
/// each candidate, and a keyed one is not. Equal bytes still give equal digests within a tape,
/// which is all a replay compares.
fn kept(r: &Record, keep: Keep, key: &[u8; 32]) -> Record {
    if keep == Keep::Bytes {
        return r.clone();
    }
    let digest = |b: &Option<Vec<u8>>| b.as_ref().map(|b| mac(key, b).to_vec());
    let value = r.value.as_ref().map(|v| match v.as_slice() {
        // A schema registry's framing: the magic byte and the id stay readable.
        [0, a, b, c, d, ..] => {
            let mut out = vec![0, *a, *b, *c, *d];
            out.extend(mac(key, v));
            out
        }
        // Any other value: a byte no framing starts with, so a digest never reads as an id.
        _ => {
            let mut out = vec![1];
            out.extend(mac(key, v));
            out
        }
    });
    Record {
        offset: r.offset,
        timestamp_ms: r.timestamp_ms,
        key: digest(&r.key),
        value,
        headers: r
            .headers
            .iter()
            .map(|(n, v)| (n.clone(), digest(v)))
            .collect(),
    }
}

fn tp_args(tp: &TopicPartition) -> Value {
    json!({"topic": tp.topic, "partition": tp.partition})
}

fn tape_err(path: &Path, message: impl std::fmt::Display) -> Error {
    Error::Journal(format!("{} (a tape): {message}", path.display()))
}

/// Records both sides of a run to a tape.
pub struct Recorder {
    journal: RefCell<Journal>,
    keep: Keep,
    /// The secret its digests are keyed with: never written down.
    key: [u8; 32],
}

impl Recorder {
    /// Start a tape at `path`, where nothing may be yet: the file is created by this recorder
    /// alone (two cannot start one there), and a file already there, empty or not, is refused.
    pub fn create(path: &Path, keep: Keep, durable: bool) -> Result<Recorder> {
        let mut journal = Journal::create(path, durable).map_err(|e| {
            tape_err(
                path,
                format!("cannot start a tape there ({e}): give it a path of its own"),
            )
        })?;
        journal.append("tape", json!({"version": VERSION, "keep": keep.name()}))?;
        Ok(Recorder {
            journal: RefCell::new(journal),
            keep,
            key: fresh_key(),
        })
    }

    /// One side, recorded: every call it answers is written to the tape first. Whether it
    /// resolves schema ids and lists subjects, which does not change while it is read, is
    /// written now, once.
    pub fn side<'a>(&'a self, log: &'a dyn Log) -> Result<Taped<'a>> {
        let name = log.name();
        let resolves = log.resolves_schemas();
        self.write(name, "resolves_schemas", json!({}), &Ok(resolves), |v| {
            json!(v)
        })?;
        let lists = log.lists_subjects();
        self.write(name, "lists_subjects", json!({}), &Ok(lists), |v| json!(v))?;
        Ok(Taped {
            rec: self,
            log,
            resolves,
            lists,
        })
    }

    /// The hash of the tape's last line: it stands for the whole tape.
    pub fn head(&self) -> String {
        self.journal.borrow().head().to_string()
    }

    fn write<T>(
        &self,
        side: &str,
        method: &str,
        args: Value,
        answer: &Result<T>,
        ok: impl FnOnce(&T) -> Value,
    ) -> Result<()> {
        let body = match answer {
            Ok(v) => json!({"side": side, "method": method, "args": args, "ok": ok(v)}),
            Err(Error::Log {
                side: from,
                message,
            }) => {
                json!({"side": side, "method": method, "args": args, "err": message, "err_side": from})
            }
            Err(Error::Spec(message)) => {
                json!({"side": side, "method": method, "args": args, "err": message, "err_kind": "spec"})
            }
            Err(Error::Journal(message)) => {
                json!({"side": side, "method": method, "args": args, "err": message, "err_kind": "journal"})
            }
        };
        self.journal.borrow_mut().append("call", body)
    }
}

/// A side being recorded.
pub struct Taped<'a> {
    rec: &'a Recorder,
    log: &'a dyn Log,
    /// Its answers to [`Log::resolves_schemas`] and [`Log::lists_subjects`], as written to the
    /// tape when it started being recorded.
    resolves: bool,
    lists: bool,
}

impl Taped<'_> {
    fn record<T>(
        &self,
        method: &str,
        args: Value,
        answer: Result<T>,
        ok: impl FnOnce(&T) -> Value,
    ) -> Result<T> {
        self.rec.write(self.log.name(), method, args, &answer, ok)?;
        answer
    }
}

fn records_json(records: &[Record], keep: Keep, key: &[u8; 32]) -> Value {
    Value::Array(
        records
            .iter()
            .map(|r| {
                serde_json::from_str(&format_record(&kept(r, keep, key)))
                    .expect("a record line is JSON")
            })
            .collect(),
    )
}

impl Log for Taped<'_> {
    fn name(&self) -> &str {
        self.log.name()
    }
    fn topics(&self) -> Result<Vec<String>> {
        self.record("topics", json!({}), self.log.topics(), |v| json!(v))
    }
    fn partitions(&self, topic: &str) -> Result<Vec<i32>> {
        self.record(
            "partitions",
            json!({"topic": topic}),
            self.log.partitions(topic),
            |v| json!(v),
        )
    }
    fn bounds(&self, tp: &TopicPartition) -> Result<Bounds> {
        self.record(
            "bounds",
            tp_args(tp),
            self.log.bounds(tp),
            |b| json!({"start": b.start, "end": b.end}),
        )
    }
    fn fetch(&self, tp: &TopicPartition, from: i64, max: usize) -> Result<Vec<Record>> {
        let mut args = tp_args(tp);
        args["from"] = json!(from);
        args["max"] = json!(max);
        let (keep, key) = (self.rec.keep, self.rec.key);
        self.record("fetch", args, self.log.fetch(tp, from, max), |r| {
            records_json(r, keep, &key)
        })
    }
    fn offset_for_time(&self, tp: &TopicPartition, timestamp_ms: i64) -> Result<Option<i64>> {
        let mut args = tp_args(tp);
        args["timestamp_ms"] = json!(timestamp_ms);
        self.record(
            "offset_for_time",
            args,
            self.log.offset_for_time(tp, timestamp_ms),
            |v| json!(v),
        )
    }
    fn groups(&self) -> Result<Vec<String>> {
        self.record("groups", json!({}), self.log.groups(), |v| json!(v))
    }
    fn committed(&self, group: &str, tp: &TopicPartition) -> Result<Option<i64>> {
        let mut args = tp_args(tp);
        args["group"] = json!(group);
        self.record("committed", args, self.log.committed(group, tp), |v| {
            json!(v)
        })
    }
    fn settings(&self, topic: &str) -> Result<BTreeMap<String, String>> {
        self.record(
            "settings",
            json!({"topic": topic}),
            self.log.settings(topic),
            |v| json!(v),
        )
    }
    fn schema(&self, id: u32) -> Result<Option<String>> {
        self.record("schema", json!({"id": id}), self.log.schema(id), |v| {
            json!(v)
        })
    }
    fn subject(&self, subject: &str) -> Result<Option<Subject>> {
        self.record(
            "subject",
            json!({"subject": subject}),
            self.log.subject(subject),
            |v| json!(v),
        )
    }
    fn resolves_schemas(&self) -> bool {
        self.resolves
    }
    fn lists_subjects(&self) -> bool {
        self.lists
    }
}

struct Call {
    side: String,
    method: String,
    args: Value,
    /// Its answer, or the error: its kind, the side it named, and its message.
    answer: std::result::Result<Value, (String, String, String)>,
}

/// A tape, read back: both sides of a recorded run, answering a run again.
pub struct Tape {
    calls: Vec<Call>,
    keep: Keep,
    /// Its format: before [`REGISTRY_VERSION`], its sides answer as sides without a registry.
    version: u64,
    head: String,
    /// The point the run has reached: the index of the next call not yet answered.
    clock: Cell<usize>,
}

impl Tape {
    /// Read a tape. A change to any line but its last is refused: each line carries the hash
    /// of the one before. The last line is vouched for by nothing after it, only by the head
    /// its recorder printed: [`Tape::open_at`] checks that. A tape whose recording was cut off
    /// mid-line keeps its whole lines.
    pub fn open(path: &Path) -> Result<Tape> {
        let contents = journal::verify(path)?;
        let mut entries = contents.entries.into_iter();
        let first = entries.next().filter(|e| e.kind == "tape");
        let Some((first, version)) = first.and_then(|e| {
            let v = e.body["version"].as_u64()?;
            (OLDEST..=VERSION).contains(&v).then_some((e, v))
        }) else {
            return Err(tape_err(
                path,
                format!("is not a tape of a version this reads ({OLDEST} to {VERSION})"),
            ));
        };
        let keep = match first.body["keep"].as_str() {
            Some("digests") => Keep::Digests,
            Some("bytes") => Keep::Bytes,
            other => {
                return Err(tape_err(
                    path,
                    format!("keeps {other:?}, which this version does not read"),
                ))
            }
        };
        let mut calls = Vec::new();
        for e in entries {
            let b = &e.body;
            let field = |name: &str| b[name].as_str().map(String::from);
            let (Some(side), Some(method), true) =
                (field("side"), field("method"), e.kind == "call")
            else {
                return Err(tape_err(path, format!("entry {} is not a call", e.seq)));
            };
            let answer = match (b.get("ok"), b.get("err").and_then(Value::as_str)) {
                (Some(ok), _) => Ok(ok.clone()),
                (None, Some(err)) => {
                    let from = b["err_side"].as_str().unwrap_or(&side);
                    let kind = b["err_kind"].as_str().unwrap_or("log");
                    Err((kind.to_string(), from.to_string(), err.to_string()))
                }
                (None, None) => {
                    return Err(tape_err(path, format!("entry {} has no answer", e.seq)))
                }
            };
            calls.push(Call {
                side,
                method,
                args: b["args"].clone(),
                answer,
            });
        }
        Ok(Tape {
            calls,
            keep,
            version,
            head: contents.head,
            clock: Cell::new(0),
        })
    }

    /// Read a tape, and refuse it unless it ends at `head`: the hash its recorder gave
    /// ([`Recorder::head`]) when the tape was written, kept somewhere else. That is what shows
    /// a change to its last line.
    pub fn open_at(path: &Path, head: &str) -> Result<Tape> {
        let tape = Tape::open(path)?;
        let want = head.trim();
        if tape.head != want {
            return Err(tape_err(
                path,
                format!(
                    "ends at {}, not at {want}: its last line was changed, or it is another tape",
                    tape.head
                ),
            ));
        }
        Ok(tape)
    }

    /// What the tape keeps of a record's bytes.
    pub fn keep(&self) -> Keep {
        self.keep
    }

    /// The tape's format, from its first line.
    pub fn version(&self) -> u64 {
        self.version
    }

    /// Whether the tape holds its sides' registries: before [`REGISTRY_VERSION`], its recorder
    /// asked them nothing but schemas.
    fn holds_registry(&self) -> bool {
        self.version >= REGISTRY_VERSION
    }

    /// What a side said, once, when it started being recorded: whether it resolves schema ids
    /// or lists subjects. A side the tape holds no answer for has no registry.
    fn said(&self, side: &str, method: &str) -> bool {
        self.calls
            .iter()
            .find(|c| c.side == side && c.method == method)
            .and_then(|c| c.answer.as_ref().ok())
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }

    /// The hash of the tape's last line.
    pub fn head(&self) -> &str {
        &self.head
    }

    /// How many calls it holds.
    pub fn len(&self) -> usize {
        self.calls.len()
    }

    pub fn is_empty(&self) -> bool {
        self.calls.is_empty()
    }

    /// One side of the recorded run, by the name it had (`old`, `new`, ...).
    pub fn side<'a>(&'a self, name: &str) -> Played<'a> {
        Played {
            tape: self,
            name: name.to_string(),
        }
    }

    fn answer(&self, side: &str, method: &str, args: Value) -> Result<Value> {
        let is = |c: &Call| c.side == side && c.method == method && c.args == args;
        let at = self.clock.get();
        let found = match (at..self.calls.len()).find(|i| is(&self.calls[*i])) {
            Some(i) => {
                self.clock.set(i + 1);
                Some(i)
            }
            None => (0..at).rev().find(|i| is(&self.calls[*i])),
        };
        let Some(i) = found else {
            return Err(Error::Log {
                side: side.to_string(),
                message: format!("the tape has no answer to {method} {args}"),
            });
        };
        self.calls[i]
            .answer
            .clone()
            .map_err(|(kind, side, message)| match kind.as_str() {
                "spec" => Error::Spec(message),
                "journal" => Error::Journal(message),
                _ => Error::Log { side, message },
            })
    }
}

/// A side of a tape: a [`Log`] that answers as the recorded side did.
pub struct Played<'a> {
    tape: &'a Tape,
    name: String,
}

fn bad(side: &str, method: &str, e: impl std::fmt::Display) -> Error {
    Error::Log {
        side: side.to_string(),
        message: format!("the tape's answer to {method} is not one: {e}"),
    }
}

impl Played<'_> {
    fn ask<T: serde::de::DeserializeOwned>(&self, method: &str, args: Value) -> Result<T> {
        let v = self.tape.answer(&self.name, method, args)?;
        serde_json::from_value(v).map_err(|e| bad(&self.name, method, e))
    }
}

impl Log for Played<'_> {
    fn name(&self) -> &str {
        &self.name
    }
    fn topics(&self) -> Result<Vec<String>> {
        self.ask("topics", json!({}))
    }
    fn partitions(&self, topic: &str) -> Result<Vec<i32>> {
        self.ask("partitions", json!({"topic": topic}))
    }
    fn bounds(&self, tp: &TopicPartition) -> Result<Bounds> {
        self.ask("bounds", tp_args(tp))
    }
    fn fetch(&self, tp: &TopicPartition, from: i64, max: usize) -> Result<Vec<Record>> {
        let mut args = tp_args(tp);
        args["from"] = json!(from);
        args["max"] = json!(max);
        let lines: Vec<Value> = self.ask("fetch", args)?;
        lines
            .iter()
            .map(|l| parse_record(&l.to_string()).map_err(|e| bad(&self.name, "fetch", e)))
            .collect()
    }
    fn offset_for_time(&self, tp: &TopicPartition, timestamp_ms: i64) -> Result<Option<i64>> {
        let mut args = tp_args(tp);
        args["timestamp_ms"] = json!(timestamp_ms);
        self.ask("offset_for_time", args)
    }
    fn groups(&self) -> Result<Vec<String>> {
        self.ask("groups", json!({}))
    }
    fn committed(&self, group: &str, tp: &TopicPartition) -> Result<Option<i64>> {
        let mut args = tp_args(tp);
        args["group"] = json!(group);
        self.ask("committed", args)
    }
    fn settings(&self, topic: &str) -> Result<BTreeMap<String, String>> {
        self.ask("settings", json!({"topic": topic}))
    }
    fn schema(&self, id: u32) -> Result<Option<String>> {
        self.ask("schema", json!({"id": id}))
    }
    fn subject(&self, subject: &str) -> Result<Option<Subject>> {
        if !self.tape.holds_registry() {
            return Ok(None);
        }
        self.ask("subject", json!({"subject": subject}))
    }
    fn resolves_schemas(&self) -> bool {
        self.tape.holds_registry() && self.tape.said(&self.name, "resolves_schemas")
    }
    fn lists_subjects(&self) -> bool {
        self.tape.holds_registry() && self.tape.said(&self.name, "lists_subjects")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const K: [u8; 32] = [7; 32];

    fn r(value: &[u8]) -> Record {
        Record {
            offset: 7,
            timestamp_ms: 1_000,
            key: Some(b"k".to_vec()),
            value: Some(value.to_vec()),
            headers: vec![("h".into(), Some(b"x".to_vec())), ("none".into(), None)],
        }
    }

    #[test]
    fn a_digest_keeps_what_a_comparison_needs_and_no_bytes() {
        // A schema id's framing is kept readable; an id is never read from a digest.
        let framed = r(&[0, 0, 0, 0, 42, 9, 9]);
        assert_eq!(kept(&framed, Keep::Digests, &K).schema_id(), Some(42));
        for n in 0..2_000u32 {
            let k = kept(&r(&n.to_be_bytes()), Keep::Digests, &K);
            assert_eq!(k.schema_id(), None, "value {n}");
        }
        // Equal records stay equal, the part that differs is still the one named, and null
        // is still told from empty.
        let (a, b) = (r(b"one"), r(b"two"));
        let (ka, kb) = (kept(&a, Keep::Digests, &K), kept(&b, Keep::Digests, &K));
        assert_eq!(
            ka.first_difference(&kept(&a, Keep::Digests, &K), true),
            None
        );
        assert_eq!(ka.first_difference(&kb, true), a.first_difference(&b, true));
        assert_eq!(ka.headers[1].1, None);
        let empty = Record {
            value: Some(Vec::new()),
            ..r(b"")
        };
        let null = Record {
            value: None,
            ..r(b"")
        };
        assert_ne!(
            kept(&empty, Keep::Digests, &K).value,
            kept(&null, Keep::Digests, &K).value
        );
        // Nothing of the bytes is left.
        assert!(!format_record(&ka).contains(&base64::Engine::encode(
            &base64::engine::general_purpose::STANDARD,
            b"one"
        )));
        assert_eq!(kept(&a, Keep::Bytes, &K), a);
    }

    #[test]
    fn digests_are_keyed_per_tape_and_the_mac_is_hmac_sha256() {
        // RFC 4231, test case 1: a 20-byte key is the same key padded with zeros.
        let mut key = [0u8; 32];
        key[..20].copy_from_slice(&[0x0b; 20]);
        assert_eq!(
            crate::record::hex(&mac(&key, b"Hi There")),
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
        );
        // A value with few possible contents cannot be found by hashing each candidate: its
        // digest is not the plain SHA-256, and two tapes key it apart.
        let yes = r(b"yes");
        let one = kept(&yes, Keep::Digests, &fresh_key()).value.unwrap();
        let two = kept(&yes, Keep::Digests, &fresh_key()).value.unwrap();
        assert_ne!(one, two);
        assert_ne!(one[1..], crate::record::sha256(b"yes"));
    }

    type Failure = fn() -> Error;

    /// A side whose every call fails as `failure` says.
    struct Fails(Failure);

    impl Log for Fails {
        fn name(&self) -> &str {
            "old"
        }
        fn topics(&self) -> Result<Vec<String>> {
            Err((self.0)())
        }
        fn partitions(&self, _: &str) -> Result<Vec<i32>> {
            Err((self.0)())
        }
        fn bounds(&self, _: &TopicPartition) -> Result<Bounds> {
            Err((self.0)())
        }
        fn fetch(&self, _: &TopicPartition, _: i64, _: usize) -> Result<Vec<Record>> {
            Err((self.0)())
        }
        fn offset_for_time(&self, _: &TopicPartition, _: i64) -> Result<Option<i64>> {
            Err((self.0)())
        }
        fn groups(&self) -> Result<Vec<String>> {
            Err((self.0)())
        }
        fn committed(&self, _: &str, _: &TopicPartition) -> Result<Option<i64>> {
            Err((self.0)())
        }
        fn settings(&self, _: &str) -> Result<BTreeMap<String, String>> {
            Err((self.0)())
        }
    }

    #[test]
    fn a_tape_of_version_2_replays_its_sides_without_a_registry_and_others_are_refused() {
        let dir =
            std::env::temp_dir().join(format!("shapeshift-tape-versions-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let write = |version: u64| {
            let path = dir.join(format!("v{version}.tape"));
            let mut j = Journal::create(&path, false).unwrap();
            j.append("tape", json!({"version": version, "keep": "digests"}))
                .unwrap();
            for method in ["resolves_schemas", "lists_subjects"] {
                j.append(
                    "call",
                    json!({"side": "old", "method": method, "args": {}, "ok": true}),
                )
                .unwrap();
            }
            j.append(
                "call",
                json!({"side": "old", "method": "subject", "args": {"subject": "t-value"},
                       "ok": {"versions": [1], "latest_id": 3}}),
            )
            .unwrap();
            path
        };
        // Version 3 answers as the side did.
        let tape = Tape::open(&write(3)).unwrap();
        let old = tape.side("old");
        assert_eq!(tape.version(), 3);
        assert!(old.resolves_schemas() && old.lists_subjects());
        assert_eq!(
            old.subject("t-value").unwrap(),
            Some(Subject {
                versions: vec![1],
                latest_id: 3
            })
        );
        // A side the tape holds nothing of has no registry.
        assert!(!tape.side("new").lists_subjects());
        // Version 2's recorder asked no registry for subjects: whatever such a tape holds,
        // its sides answer as the run saw them then, with none.
        let tape = Tape::open(&write(2)).unwrap();
        let old = tape.side("old");
        assert!(!old.resolves_schemas() && !old.lists_subjects());
        assert_eq!(old.subject("t-value").unwrap(), None);
        // Before 2, or after this one: not read.
        for version in [1, VERSION + 1] {
            let err = Tape::open(&write(version)).err().expect("refused");
            assert!(err.to_string().contains("2 to 3"), "{err}");
        }
    }

    #[test]
    fn an_error_replays_as_the_kind_it_was() {
        let dir =
            std::env::temp_dir().join(format!("shapeshift-tape-errors-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let cases: [(&str, Failure); 3] = [
            ("spec", || Error::Spec("a bad spec".into())),
            ("journal", || Error::Journal("a bad journal".into())),
            ("log", || Error::Log {
                side: "new".into(),
                message: "the connection was lost".into(),
            }),
        ];
        for (name, failure) in cases {
            let path = dir.join(format!("{name}.tape"));
            let rec = Recorder::create(&path, Keep::Digests, false).unwrap();
            let side = Fails(failure);
            let first = rec.side(&side).unwrap().topics().unwrap_err();
            let tape = Tape::open(&path).unwrap();
            let again = tape.side("old").topics().unwrap_err();
            assert_eq!(format!("{again:?}"), format!("{first:?}"), "{name}");
        }
    }
}
