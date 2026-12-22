//! Tombstones: the keys a change feed deleted, and the version that deleted each.
//!
//! A delete removes a key's row, and with it the version a late change would be compared
//! with. With `changes.order_by`, each applied delete is also remembered here, so a change
//! for that key that is not newer than its tombstone is stale, not a resurrection. A newer
//! change re-creates the row and retires the tombstone; one older than the retention is
//! trimmed (a change that arrives later than that for a deleted key brings it back: a
//! stated limit).
//!
//! **Where they live.** A [Puffin](https://iceberg.apache.org/puffin-spec/) file under
//! `metadata/`, holding one blob of type [`BLOB_TYPE`]. Each snapshot names it twice: in its
//! summary ([`crate::metadata::TOMBSTONES_KEY`], a table-relative key, so a moved table needs
//! no rewrite) and in the table's `statistics` list, which is what keeps the file reachable
//! for other engines' expiry and orphan cleanup, and for `relocate`. A reader that follows the
//! Puffin spec skips a blob type it does not know; PyIceberg 0.12 does not, and refuses the
//! table's `statistics` list over it.
//!
//! **The blob** ([`BLOB_TYPE`], `v2`) is [`RUNS`] runs, one per hash partition of the key,
//! under a hash key the file records (`hash-key`) and every rewrite keeps, so a key is always
//! in the run its file put it in. Each run is its tombstones sorted by key, as plain records
//! (the key's length and bytes, the version's length and bytes, `deleted_at_ms`), and the
//! footer's properties index the runs (each one's byte range, count and oldest
//! `deleted_at_ms`). So a merge ([`Tombstones`]) holds the file as it was read, but decodes
//! and indexes only the runs its keys fall in, and finds a key by a binary search; writes the
//! new file by streaming each touched run beside its changes, never holding it whole; and
//! copies every other run as bytes, without a decode. A run whose oldest tombstone has passed
//! the retention is streamed too, to let it go. (Reading only the touched runs from the store
//! is left for later.) The `v1` blob, a Parquet file read into a map and written whole by
//! every merge, is still read: the next merge that changes the tombstones writes `v2`.
//!
//! The key and version are stored in this crate's own byte encodings (the merge key's, and
//! [`encode_version`]'s), with the key columns and the order recorded beside them: a merge
//! keyed or ordered differently refuses the file rather than misread it.

use std::collections::HashMap;
use std::io::Write;

use arrow_array::{Array, BinaryArray, Int64Array};
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{json, Value};

use shapeshift_core::{Result, ShapeError};

/// The Puffin blob type a tombstone file holds: sorted runs, read and rewritten by streaming.
pub const BLOB_TYPE: &str = "shapeshift-tombstones-v2";

/// The first blob type: a Parquet file of every tombstone. Read; never written.
pub const BLOB_TYPE_V1: &str = "shapeshift-tombstones-v1";

/// The runs a `v2` blob holds, one per hash partition of the key.
pub const RUNS: usize = 64;

const MAGIC: &[u8; 4] = b"PFA1";

fn err(e: impl std::fmt::Display) -> ShapeError {
    ShapeError::Sink(e.to_string())
}

/// One remembered delete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tombstone {
    /// The version (`changes.order_by`) of the delete, in [`encode_version`]'s bytes.
    pub version: Vec<u8>,
    /// When the delete was applied, for the retention.
    pub deleted_at_ms: i64,
}

/// The tombstones of a table, by key (the merge key's encoding), all of them decoded: what a
/// file holds, read whole. A merge reads them as [`Tombstones`] instead.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TombstoneSet {
    /// The merge key's columns, and the order, the set was written for.
    pub key_columns: Vec<String>,
    pub order_by: Vec<String>,
    pub by_key: HashMap<Vec<u8>, Tombstone>,
}

/// A version's parts, as bytes that sort the way the version compares, so two encoded
/// versions compare as plain byte strings: each part is a tag (`0` an integer, `1` bytes)
/// then the value (an integer as 8 big-endian bytes with the sign bit flipped; bytes with
/// each `0x00` written `0x00 0xFF`, then `0x00 0x00`, so a shorter string that is a prefix
/// sorts first and `b` sorts after `aa`).
pub fn encode_version(parts: &[VersionValue<'_>]) -> Vec<u8> {
    let mut out = Vec::new();
    for p in parts {
        match p {
            VersionValue::Int(i) => {
                out.push(0);
                out.extend_from_slice(&((*i as u64) ^ (1 << 63)).to_be_bytes());
            }
            VersionValue::Bytes(b) => {
                out.push(1);
                for &c in *b {
                    out.push(c);
                    if c == 0 {
                        out.push(0xFF);
                    }
                }
                out.extend_from_slice(&[0, 0]);
            }
        }
    }
    out
}

/// The inverse of [`encode_version`] (tests read versions back with it).
#[cfg(test)]
pub fn decode_version(mut b: &[u8]) -> Option<Vec<VersionOwned>> {
    let mut out = Vec::new();
    while let Some((&tag, rest)) = b.split_first() {
        match tag {
            0 => {
                let v: [u8; 8] = rest.get(..8)?.try_into().ok()?;
                out.push(VersionOwned::Int(
                    (u64::from_be_bytes(v) ^ (1 << 63)) as i64,
                ));
                b = &rest[8..];
            }
            1 => {
                let mut v = Vec::new();
                let mut i = 0;
                loop {
                    match (rest.get(i)?, rest.get(i + 1)) {
                        (0, Some(0)) => break,
                        (0, Some(0xFF)) => v.push(0),
                        (0, _) => return None,
                        (&c, _) => {
                            v.push(c);
                            i += 1;
                            continue;
                        }
                    }
                    i += 2;
                }
                out.push(VersionOwned::Bytes(v));
                b = &rest[i + 2..];
            }
            _ => return None,
        }
    }
    Some(out)
}

/// One part of a version, borrowed, for [`encode_version`].
#[derive(Debug, Clone, Copy)]
pub enum VersionValue<'a> {
    Int(i64),
    Bytes(&'a [u8]),
}

/// One part of a version, owned, from [`decode_version`].
#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum VersionOwned {
    Int(i64),
    Bytes(Vec<u8>),
}

/// A tombstone file as written: its bytes, and what a snapshot records about it.
pub struct TombstoneFile {
    pub bytes: Vec<u8>,
    pub footer_size: u64,
    pub count: u64,
}

/// A tombstone file's size and its footer's, as a snapshot records them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileSize {
    pub bytes: u64,
    pub footer: u64,
}

/// What writing a merge's tombstones did: how many it let go past the retention, and how
/// many the file now holds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Written {
    pub trimmed: u64,
    pub live: u64,
}

// ---- the file ---------------------------------------------------------------------------

/// A Puffin file's tombstone blob: its type, its footer entry, and where its bytes are.
struct Blob {
    v2: bool,
    meta: Value,
    at: usize,
    len: usize,
}

/// Find the tombstone blob in a Puffin file. Anything this build cannot read with certainty
/// (not Puffin, a compressed footer or blob, no tombstone blob, a newer version of one) is an
/// error: a merge must not go on without the tombstones it was told exist.
fn find_blob(path: &str, bytes: &[u8]) -> Result<Blob> {
    let bad = |why: &str| err(format!("the tombstone file {path} cannot be read: {why}"));
    let n = bytes.len();
    if n < 4 + 16 || &bytes[..4] != MAGIC || &bytes[n - 4..] != MAGIC {
        return Err(bad("it is not a Puffin file"));
    }
    let flags = u32::from_le_bytes(bytes[n - 8..n - 4].try_into().unwrap());
    if flags & 1 != 0 {
        return Err(bad(
            "its footer is compressed, which this build does not read",
        ));
    }
    let size = u32::from_le_bytes(bytes[n - 12..n - 8].try_into().unwrap()) as usize;
    let start = n
        .checked_sub(12 + size + 4)
        .filter(|&s| s >= 4)
        .ok_or_else(|| bad("its footer is larger than the file"))?;
    if &bytes[start..start + 4] != MAGIC {
        return Err(bad("its footer does not start where its size says"));
    }
    let payload: Value = serde_json::from_slice(&bytes[start + 4..start + 4 + size])
        .map_err(|e| bad(&format!("its footer is not JSON ({e})")))?;
    let blobs = payload["blobs"].as_array().cloned().unwrap_or_default();
    let blob = blobs
        .iter()
        .find(|b| b["type"] == BLOB_TYPE)
        .map(|b| (true, b))
        .or_else(|| {
            blobs
                .iter()
                .find(|b| b["type"] == BLOB_TYPE_V1)
                .map(|b| (false, b))
        });
    let Some((v2, blob)) = blob else {
        // A tombstone blob of a version this build does not know: a newer build wrote it.
        if let Some(t) = blobs
            .iter()
            .filter_map(|b| b["type"].as_str())
            .find(|t| t.starts_with("shapeshift-tombstones-"))
        {
            return Err(bad(&format!(
                "its blob is `{t}`, written by a newer shapeshift than this one, which reads \
                 `{BLOB_TYPE_V1}` and `{BLOB_TYPE}`: merge it with that build or a later one"
            )));
        }
        return Err(bad(&format!("it holds no `{BLOB_TYPE}` blob")));
    };
    if blob["compression-codec"]
        .as_str()
        .is_some_and(|c| !c.is_empty())
    {
        return Err(bad(
            "its blob is compressed, which this build does not read",
        ));
    }
    let (at, len) = (
        blob["offset"]
            .as_u64()
            .ok_or_else(|| bad("the blob has no offset"))? as usize,
        blob["length"]
            .as_u64()
            .ok_or_else(|| bad("the blob has no length"))? as usize,
    );
    if at.checked_add(len).map_or(true, |end| end > start) {
        return Err(bad("the blob lies outside the file"));
    }
    Ok(Blob {
        v2,
        meta: blob.clone(),
        at,
        len,
    })
}

/// A blob property that is a JSON list of strings.
fn property_list(path: &str, blob: &Value, key: &str) -> Result<Vec<String>> {
    let bad = |why: String| err(format!("the tombstone file {path} cannot be read: {why}"));
    let s = blob["properties"][key]
        .as_str()
        .ok_or_else(|| bad(format!("the blob does not say its `{key}`")))?;
    serde_json::from_str(s).map_err(|_| bad(format!("its `{key}` is not a list")))
}

/// The footer of a Puffin file of one tombstone blob, of `blob_type` and `blob_len` bytes, which
/// follows the file's magic and the blob.
fn footer(
    blob_len: usize,
    blob_type: &str,
    properties: Value,
    snapshot_id: i64,
    sequence: i64,
) -> Vec<u8> {
    let payload = json!({
        "blobs": [{
            "type": blob_type,
            "fields": [],
            "snapshot-id": snapshot_id,
            "sequence-number": sequence,
            "offset": MAGIC.len(),
            "length": blob_len,
            "properties": properties,
        }],
        "properties": { "created-by": concat!("shapeshift ", env!("CARGO_PKG_VERSION")) },
    })
    .to_string()
    .into_bytes();
    let mut out = Vec::with_capacity(payload.len() + 16);
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&payload);
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes()); // flags: nothing compressed
    out.extend_from_slice(MAGIC);
    out
}

// ---- the records of a run -----------------------------------------------------------------

fn put_varint(out: &mut Vec<u8>, mut n: u64) {
    while n >= 0x80 {
        out.push((n as u8) | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

fn varint(b: &[u8], at: &mut usize) -> Option<u64> {
    let mut n = 0u64;
    for shift in (0..64).step_by(7) {
        let byte = *b.get(*at)?;
        *at += 1;
        n |= u64::from(byte & 0x7F) << shift;
        if byte & 0x80 == 0 {
            return Some(n);
        }
    }
    None
}

/// Append one record: the key's length and bytes, the version's, `deleted_at_ms`.
fn put_record(out: &mut Vec<u8>, key: &[u8], version: &[u8], deleted_at_ms: i64) {
    put_varint(out, key.len() as u64);
    out.extend_from_slice(key);
    put_varint(out, version.len() as u64);
    out.extend_from_slice(version);
    out.extend_from_slice(&deleted_at_ms.to_le_bytes());
}

/// One record of a run, borrowed.
#[derive(Clone, Copy)]
struct Record<'a> {
    key: &'a [u8],
    version: &'a [u8],
    deleted_at_ms: i64,
}

/// The record at `*at` in `run`, and `*at` moved past it; `None` for bytes that are not one.
fn record<'a>(run: &'a [u8], at: &mut usize) -> Option<Record<'a>> {
    let k = varint(run, at)? as usize;
    let key = run.get(*at..at.checked_add(k)?)?;
    *at += k;
    let v = varint(run, at)? as usize;
    let version = run.get(*at..at.checked_add(v)?)?;
    *at += v;
    let ms = i64::from_le_bytes(run.get(*at..*at + 8)?.try_into().ok()?);
    *at += 8;
    Some(Record {
        key,
        version,
        deleted_at_ms: ms,
    })
}

/// The run a key falls in, under a file's hash key: FNV-1a over the key, seeded by it, then
/// SplitMix64's finaliser. The same for every build and process, as a file outlives both.
fn run_of(key: &[u8], hash_key: u64) -> usize {
    let mut h = hash_key ^ 0xcbf2_9ce4_8422_2325;
    for &b in key {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h = (h ^ (h >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h = (h ^ (h >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^= h >> 31;
    (h % RUNS as u64) as usize
}

/// The record at `*at` in `run`, or none past its end; one that does not sort after `prev` (the
/// run's record before it) is refused, as is a run cut short. A run is decoded through this
/// whenever it is looked up in or streamed, so a merge never searches or merges an unsorted one.
fn next_record<'a>(
    run: &'a [u8],
    at: &mut usize,
    prev: Option<&[u8]>,
) -> Result<Option<Record<'a>>> {
    if *at >= run.len() {
        return Ok(None);
    }
    let r = record(run, at)
        .ok_or_else(|| err("the tombstone file cannot be read: a run's records are cut short"))?;
    if prev.is_some_and(|p| p >= r.key) {
        return Err(err(
            "the tombstone file cannot be read: a run is not sorted by key",
        ));
    }
    Ok(Some(r))
}

/// One step of a run's rewrite: the file's record kept (or let go), replaced by the merge's
/// change of its key, or the merge's change of a key the file has not.
enum Step<'a, 'b> {
    Keep(Record<'a>),
    Replace(Record<'a>, &'b Option<Tombstone>),
    New(&'b [u8], &'b Option<Tombstone>),
}

/// A run that does not hold the records its index counts.
fn miscounted(found: u64, said: u64) -> ShapeError {
    err(format!(
        "the tombstone file cannot be read: a run holds {found} records where its index says \
         {said}"
    ))
}

/// A run's place in its blob, and what the index says of it. A run copied through as its bytes
/// keeps the count and oldest `deleted_at_ms` its index gives, unchecked: the file's writer is
/// trusted for them. A run looked up in or streamed is checked against its count.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Run {
    offset: usize,
    len: usize,
    count: u64,
    /// Its oldest tombstone's `deleted_at_ms` (`i64::MAX` for none).
    oldest_ms: i64,
}

// ---- a merge's view -----------------------------------------------------------------------

/// A table's tombstones as a merge reads and changes them: the file's runs as they are, an
/// index of a run's records built only once a key is looked up in it, and the merge's own
/// changes. Its cost follows the keys the merge changes, not the tombstones the table holds,
/// but for the bytes a write copies.
pub struct Tombstones {
    /// The merge key's columns, and the order, the tombstones are kept for.
    pub key_columns: Vec<String>,
    pub order_by: Vec<String>,
    hash_key: u64,
    /// The file's bytes, its blob at `blob_at`.
    file: Vec<u8>,
    blob_at: usize,
    runs: Vec<Run>,
    /// Where each record of a run starts (within the run), once a key was looked up in it.
    index: Vec<Option<Vec<u32>>>,
    /// Tombstones deleted before this are let go, and judge no change.
    cutoff_ms: i64,
    /// This merge's: a key's new tombstone, or `None` for one it retired.
    changes: HashMap<Vec<u8>, Option<Tombstone>>,
}

impl Tombstones {
    /// None yet, for a merge keyed on `key_columns` and ordered by `order_by`: a new hash key.
    pub fn empty(key_columns: Vec<String>, order_by: Vec<String>, cutoff_ms: i64) -> Self {
        let hash_key = uuid::Uuid::new_v4().as_u64_pair().0;
        Tombstones {
            key_columns,
            order_by,
            hash_key,
            file: Vec::new(),
            blob_at: 0,
            runs: vec![
                Run {
                    oldest_ms: i64::MAX,
                    ..Run::default()
                };
                RUNS
            ],
            index: vec![None; RUNS],
            cutoff_ms,
            changes: HashMap::new(),
        }
    }

    /// Read a tombstone file (`path` names it in errors), letting go of those deleted before
    /// `cutoff_ms`. A `v1` file is decoded whole, once, into runs; a `v2` file is not decoded
    /// at all until a key is looked up.
    pub fn from_puffin(path: &str, bytes: Vec<u8>, cutoff_ms: i64) -> Result<Self> {
        let blob = find_blob(path, &bytes)?;
        if !blob.v2 {
            let set = TombstoneSet::from_v1(path, &bytes, &blob)?;
            return Ok(Self::from_set(set, cutoff_ms));
        }
        let bad = |why: &str| err(format!("the tombstone file {path} cannot be read: {why}"));
        let hash_key = blob.meta["properties"]["hash-key"]
            .as_str()
            .and_then(|h| u64::from_str_radix(h, 16).ok())
            .ok_or_else(|| bad("the blob does not say its `hash-key`"))?;
        let index: Vec<[i64; 4]> = blob.meta["properties"]["runs"]
            .as_str()
            .and_then(|r| serde_json::from_str(r).ok())
            .ok_or_else(|| bad("the blob does not index its runs"))?;
        if index.len() != RUNS {
            return Err(bad(&format!(
                "its blob indexes {} runs, not the {RUNS} this build reads",
                index.len()
            )));
        }
        let mut runs = Vec::with_capacity(RUNS);
        for [offset, len, count, oldest_ms] in index {
            let (offset, len) = (
                usize::try_from(offset).map_err(|_| bad("a run's offset is negative"))?,
                usize::try_from(len).map_err(|_| bad("a run's length is negative"))?,
            );
            if offset.checked_add(len).map_or(true, |end| end > blob.len) || len > u32::MAX as usize
            {
                return Err(bad("a run lies outside its blob"));
            }
            // A record takes at least 10 bytes: a count its bytes cannot hold, or bytes with no
            // count, is not an index of the run.
            if (count == 0) != (len == 0) || count > (len / 10) as i64 {
                return Err(bad("a run's count does not fit its bytes"));
            }
            runs.push(Run {
                offset,
                len,
                count: u64::try_from(count).map_err(|_| bad("a run's count is negative"))?,
                oldest_ms,
            });
        }
        Ok(Tombstones {
            key_columns: property_list(path, &blob.meta, "key-columns")?,
            order_by: property_list(path, &blob.meta, "order-by")?,
            hash_key,
            file: bytes,
            blob_at: blob.at,
            runs,
            index: vec![None; RUNS],
            cutoff_ms,
            changes: HashMap::new(),
        })
    }

    /// A whole set as runs, under a new hash key.
    pub fn from_set(set: TombstoneSet, cutoff_ms: i64) -> Self {
        let mut t = Tombstones::empty(set.key_columns, set.order_by, cutoff_ms);
        let mut parts: Vec<Vec<(Vec<u8>, Tombstone)>> = vec![Vec::new(); RUNS];
        for (k, v) in set.by_key {
            parts[run_of(&k, t.hash_key)].push((k, v));
        }
        let mut blob = Vec::new();
        for (p, mut part) in parts.into_iter().enumerate() {
            part.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            let offset = blob.len();
            let mut oldest = i64::MAX;
            for (k, v) in &part {
                put_record(&mut blob, k, &v.version, v.deleted_at_ms);
                oldest = oldest.min(v.deleted_at_ms);
            }
            t.runs[p] = Run {
                offset,
                len: blob.len() - offset,
                count: part.len() as u64,
                oldest_ms: oldest,
            };
        }
        t.file = blob;
        t.blob_at = 0;
        t
    }

    fn run(&self, p: usize) -> &[u8] {
        let r = self.runs[p];
        &self.file[self.blob_at + r.offset..self.blob_at + r.offset + r.len]
    }

    /// The live tombstone of `key`: this merge's change of it, or the file's, if not past the
    /// retention.
    pub fn get(&mut self, key: &[u8]) -> Result<Option<Tombstone>> {
        if let Some(c) = self.changes.get(key) {
            return Ok(c.clone());
        }
        let p = run_of(key, self.hash_key);
        if self.runs[p].count == 0 {
            return Ok(None);
        }
        if self.index[p].is_none() {
            let run = self.run(p);
            // A record takes at least 10 bytes, so a count the run cannot hold is not believed.
            let count = self.runs[p].count as usize;
            let mut starts = Vec::with_capacity(count.min(run.len() / 10 + 1));
            let (mut at, mut prev) = (0, None);
            while at < run.len() {
                starts.push(at as u32);
                prev = next_record(run, &mut at, prev)?.map(|r| r.key);
            }
            if starts.len() != count {
                return Err(miscounted(starts.len() as u64, count as u64));
            }
            self.index[p] = Some(starts);
        }
        let run = self.run(p);
        let starts = self.index[p].as_ref().expect("indexed above");
        let found = starts.binary_search_by(|&s| {
            let mut at = s as usize;
            record(run, &mut at).map_or(std::cmp::Ordering::Less, |r| r.key.cmp(key))
        });
        Ok(found.ok().and_then(|i| {
            let mut at = starts[i] as usize;
            record(run, &mut at)
                .filter(|r| r.deleted_at_ms >= self.cutoff_ms)
                .map(|r| Tombstone {
                    version: r.version.to_vec(),
                    deleted_at_ms: r.deleted_at_ms,
                })
        }))
    }

    /// Remember `key`'s delete.
    pub fn insert(&mut self, key: Vec<u8>, t: Tombstone) {
        self.changes.insert(key, Some(t));
    }

    /// Retire `key`'s tombstone (its row re-created): whether it had a live one.
    pub fn remove(&mut self, key: &[u8]) -> Result<bool> {
        let had = self.get(key)?.is_some();
        if had {
            self.changes.insert(key.to_vec(), None);
        }
        Ok(had)
    }

    /// Whether some tombstone has passed the retention, so a write would let it go.
    pub fn expiring(&self) -> bool {
        self.runs
            .iter()
            .any(|r| r.count > 0 && r.oldest_ms < self.cutoff_ms)
    }

    /// Whether writing would change the file: a change of this merge's, or one to let go.
    pub fn changed(&self) -> bool {
        !self.changes.is_empty() || self.expiring()
    }

    /// The tombstones the file holds, if it were written now with nothing expiring: what a
    /// merge that writes none leaves.
    pub fn held(&self) -> u64 {
        self.runs.iter().map(|r| r.count).sum()
    }

    /// Write the tombstones after this merge as a `v2` file to `out`, a record at a time: each
    /// run with a change or a tombstone to let go streamed beside its changes, sorted; every
    /// other run copied as its bytes. The new file is never held whole: only the record being
    /// written (and `out`'s own buffer), beside the table's file as it was read.
    pub fn write_to<W: Write>(
        &self,
        out: &mut W,
        snapshot_id: i64,
        sequence: i64,
    ) -> Result<(Written, FileSize)> {
        let io = |e: std::io::Error| err(format!("the tombstone file cannot be written: {e}"));
        let mut by_run: Vec<Vec<(&[u8], &Option<Tombstone>)>> = vec![Vec::new(); RUNS];
        for (k, c) in &self.changes {
            by_run[run_of(k, self.hash_key)].push((k.as_slice(), c));
        }
        out.write_all(MAGIC).map_err(io)?;
        // The blob's bytes written so far: where the next run starts.
        let mut blob_len = 0usize;
        let mut runs = Vec::with_capacity(RUNS);
        let mut w = Written::default();
        let mut buf = Vec::with_capacity(256);
        for (p, mut changes) in by_run.into_iter().enumerate() {
            let old = self.runs[p];
            let offset = blob_len;
            if changes.is_empty() && !(old.count > 0 && old.oldest_ms < self.cutoff_ms) {
                out.write_all(self.run(p)).map_err(io)?;
                blob_len += old.len;
                runs.push(Run { offset, ..old });
                w.live += old.count;
                continue;
            }
            changes.sort_unstable_by(|a, b| a.0.cmp(b.0));
            let (mut count, mut oldest) = (0u64, i64::MAX);
            let mut emit = |key: &[u8], version: &[u8], at_ms: i64| -> Result<()> {
                buf.clear();
                put_record(&mut buf, key, version, at_ms);
                out.write_all(&buf).map_err(io)?;
                blob_len += buf.len();
                count += 1;
                oldest = oldest.min(at_ms);
                Ok(())
            };
            let run = self.run(p);
            let (mut at, mut c, mut seen) = (0usize, 0usize, 0u64);
            let mut rec = next_record(run, &mut at, None)?;
            loop {
                // Which comes first: the file's next record or the next change, by key.
                let step = match (rec, changes.get(c).copied()) {
                    (None, None) => break,
                    (Some(r), None) => Step::Keep(r),
                    (None, Some((k, t))) => Step::New(k, t),
                    (Some(r), Some((k, t))) => match r.key.cmp(k) {
                        std::cmp::Ordering::Less => Step::Keep(r),
                        std::cmp::Ordering::Equal => Step::Replace(r, t),
                        std::cmp::Ordering::Greater => Step::New(k, t),
                    },
                };
                match step {
                    // The file's record before any change: kept, unless past the retention.
                    Step::Keep(r) => {
                        if r.deleted_at_ms >= self.cutoff_ms {
                            emit(r.key, r.version, r.deleted_at_ms)?;
                        } else {
                            w.trimmed += 1;
                        }
                        seen += 1;
                        rec = next_record(run, &mut at, Some(r.key))?;
                    }
                    // A change of a key the file has: the change stands (a new tombstone, or
                    // none), the file's let go, counted as trimmed if it had passed.
                    Step::Replace(r, t) => {
                        if r.deleted_at_ms < self.cutoff_ms {
                            w.trimmed += 1;
                        }
                        if let Some(t) = t {
                            emit(r.key, &t.version, t.deleted_at_ms)?;
                        }
                        c += 1;
                        seen += 1;
                        rec = next_record(run, &mut at, Some(r.key))?;
                    }
                    // A change of a key the file has not: a new tombstone, or nothing.
                    Step::New(k, t) => {
                        if let Some(t) = t {
                            emit(k, &t.version, t.deleted_at_ms)?;
                        }
                        c += 1;
                    }
                }
            }
            if seen != old.count {
                return Err(miscounted(seen, old.count));
            }
            runs.push(Run {
                offset,
                len: blob_len - offset,
                count,
                oldest_ms: oldest,
            });
            w.live += count;
        }
        let index: Vec<[i64; 4]> = runs
            .iter()
            .map(|r| [r.offset as i64, r.len as i64, r.count as i64, r.oldest_ms])
            .collect();
        let properties = json!({
            "key-columns": json!(self.key_columns).to_string(),
            "order-by": json!(self.order_by).to_string(),
            "count": w.live.to_string(),
            "hash-key": format!("{:016x}", self.hash_key),
            "runs": json!(index).to_string(),
        });
        let footer = footer(blob_len, BLOB_TYPE, properties, snapshot_id, sequence);
        out.write_all(&footer).map_err(io)?;
        Ok((
            w,
            FileSize {
                bytes: (MAGIC.len() + blob_len + footer.len()) as u64,
                footer: footer.len() as u64,
            },
        ))
    }

    /// [`Tombstones::write_to`] a buffer: the file whole, for the tests and small sets.
    pub fn to_puffin(&self, snapshot_id: i64, sequence: i64) -> Result<(TombstoneFile, Written)> {
        let mut bytes = Vec::with_capacity(self.runs.iter().map(|r| r.len).sum::<usize>() + 4096);
        let (w, size) = self.write_to(&mut bytes, snapshot_id, sequence)?;
        Ok((
            TombstoneFile {
                bytes,
                footer_size: size.footer,
                count: w.live,
            },
            w,
        ))
    }
}

impl TombstoneSet {
    /// Write the set as a (`v2`) Puffin file, whole.
    pub fn to_puffin(&self, snapshot_id: i64, sequence_number: i64) -> Result<TombstoneFile> {
        Tombstones::from_set(self.clone(), i64::MIN)
            .to_puffin(snapshot_id, sequence_number)
            .map(|(f, _)| f)
    }

    /// Read a tombstone file whole, `v1` or `v2`. `path` names it in errors.
    pub fn from_puffin(path: &str, bytes: &[u8]) -> Result<Self> {
        let blob = find_blob(path, bytes)?;
        if !blob.v2 {
            return Self::from_v1(path, bytes, &blob);
        }
        let mut t = Tombstones::from_puffin(path, bytes.to_vec(), i64::MIN)?;
        let mut by_key = HashMap::with_capacity(t.held() as usize);
        for p in 0..RUNS {
            let run = t.run(p);
            let mut at = 0;
            while at < run.len() {
                let r = record(run, &mut at).ok_or_else(|| {
                    err(format!(
                        "the tombstone file {path} cannot be read: a run's records are cut short"
                    ))
                })?;
                by_key.insert(
                    r.key.to_vec(),
                    Tombstone {
                        version: r.version.to_vec(),
                        deleted_at_ms: r.deleted_at_ms,
                    },
                );
            }
        }
        Ok(TombstoneSet {
            key_columns: std::mem::take(&mut t.key_columns),
            order_by: std::mem::take(&mut t.order_by),
            by_key,
        })
    }

    /// The `v1` blob: a Parquet file of `key`, `version`, `deleted_at_ms`.
    fn from_v1(path: &str, bytes: &[u8], blob: &Blob) -> Result<Self> {
        let bad = |why: &str| err(format!("the tombstone file {path} cannot be read: {why}"));
        let data = &bytes[blob.at..blob.at + blob.len];
        let mut set = TombstoneSet {
            key_columns: property_list(path, &blob.meta, "key-columns")?,
            order_by: property_list(path, &blob.meta, "order-by")?,
            by_key: HashMap::new(),
        };
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(data))
            .map_err(|e| bad(&e.to_string()))?
            .build()
            .map_err(|e| bad(&e.to_string()))?;
        for batch in reader {
            let batch = batch.map_err(|e| bad(&e.to_string()))?;
            if batch.num_columns() != 3 {
                return Err(bad(&format!(
                    "its blob has {} columns, not the 3 a tombstone set has",
                    batch.num_columns()
                )));
            }
            let col = |i: usize| batch.column(i).clone();
            let (k, v, d) = (col(0), col(1), col(2));
            let keys = k
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| bad("its `key` is not binary"))?;
            let versions = v
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| bad("its `version` is not binary"))?;
            let at = d
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| bad("its `deleted_at_ms` is not a long"))?;
            for i in 0..batch.num_rows() {
                if keys.is_null(i) || versions.is_null(i) || at.is_null(i) {
                    return Err(bad("a tombstone has a null field"));
                }
                set.by_key.insert(
                    keys.value(i).to_vec(),
                    Tombstone {
                        version: versions.value(i).to_vec(),
                        deleted_at_ms: at.value(i),
                    },
                );
            }
        }
        Ok(set)
    }

    /// Write the set as a `v1` file, as builds before `v2` did, for the tests that read one.
    #[cfg(test)]
    fn to_puffin_v1(&self, snapshot_id: i64, sequence: i64) -> Result<TombstoneFile> {
        use arrow_array::RecordBatch;
        use arrow_schema::{DataType, Field, Schema};
        use parquet::arrow::ArrowWriter;
        use std::sync::Arc;
        let mut keys: Vec<(&Vec<u8>, &Tombstone)> = self.by_key.iter().collect();
        keys.sort_by(|a, b| a.0.cmp(b.0));
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Binary, false),
            Field::new("version", DataType::Binary, false),
            Field::new("deleted_at_ms", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(BinaryArray::from_iter_values(
                    keys.iter().map(|(k, _)| k.as_slice()),
                )),
                Arc::new(BinaryArray::from_iter_values(
                    keys.iter().map(|(_, t)| t.version.as_slice()),
                )),
                Arc::new(Int64Array::from_iter_values(
                    keys.iter().map(|(_, t)| t.deleted_at_ms),
                )),
            ],
        )
        .map_err(err)?;
        let mut bytes = MAGIC.to_vec();
        {
            let mut w = ArrowWriter::try_new(&mut bytes, schema, None).map_err(err)?;
            w.write(&batch).map_err(err)?;
            w.close().map_err(err)?;
        }
        let footer = footer(
            bytes.len() - MAGIC.len(),
            BLOB_TYPE_V1,
            json!({
                "key-columns": json!(self.key_columns).to_string(),
                "order-by": json!(self.order_by).to_string(),
                "count": self.by_key.len().to_string(),
            }),
            snapshot_id,
            sequence,
        );
        bytes.extend_from_slice(&footer);
        Ok(TombstoneFile {
            bytes,
            footer_size: footer.len() as u64,
            count: self.by_key.len() as u64,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_encode_in_their_order() {
        let enc = |p: &[VersionValue]| encode_version(p);
        let mut vs = vec![
            enc(&[VersionValue::Int(-5)]),
            enc(&[VersionValue::Int(i64::MIN)]),
            enc(&[VersionValue::Int(7), VersionValue::Bytes(b"b")]),
            enc(&[VersionValue::Int(7), VersionValue::Bytes(b"a")]),
            enc(&[VersionValue::Int(7), VersionValue::Bytes(b"aa")]),
            enc(&[VersionValue::Int(7), VersionValue::Bytes(b"a\0z")]),
            enc(&[VersionValue::Int(7), VersionValue::Bytes(b"")]),
            enc(&[VersionValue::Int(i64::MAX)]),
            enc(&[VersionValue::Int(0)]),
        ];
        let decoded: Vec<_> = vs.iter().map(|v| decode_version(v).unwrap()).collect();
        vs.sort();
        let mut by_value = decoded.clone();
        by_value.sort();
        let resorted: Vec<_> = vs.iter().map(|v| decode_version(v).unwrap()).collect();
        assert_eq!(resorted, by_value, "byte order is value order");
        assert_eq!(decode_version(&[9]), None);
    }

    fn tomb(version: &[u8], deleted_at_ms: i64) -> Tombstone {
        Tombstone {
            version: version.to_vec(),
            deleted_at_ms,
        }
    }

    fn set_of(n: u32) -> TombstoneSet {
        let mut set = TombstoneSet {
            key_columns: vec!["id".into()],
            order_by: vec!["ts".into()],
            ..Default::default()
        };
        for i in 0..n {
            set.by_key.insert(
                i.to_be_bytes().to_vec(),
                Tombstone {
                    version: encode_version(&[VersionValue::Int(i as i64)]),
                    deleted_at_ms: 1000 + i as i64,
                },
            );
        }
        set
    }

    #[test]
    fn a_set_round_trips_through_puffin_and_refuses_what_it_cannot_read() {
        let set = set_of(100);
        let f = set.to_puffin(42, 7).unwrap();
        assert_eq!(f.count, 100);
        assert_eq!(&f.bytes[..4], b"PFA1");
        let back = TombstoneSet::from_puffin("t.puffin", &f.bytes).unwrap();
        assert_eq!(back, set);
        // The footer's size is the bytes from the footer's magic to the end.
        let n = f.bytes.len();
        assert_eq!(&f.bytes[n - f.footer_size as usize..][..4], b"PFA1");
        for broken in [&f.bytes[..n - 1], &b"PFA1PFA1"[..], &f.bytes[1..]] {
            assert!(TombstoneSet::from_puffin("t.puffin", broken).is_err());
        }
        // An empty set is a valid file too (every tombstone retired).
        let empty = set_of(0);
        let f = empty.to_puffin(1, 1).unwrap();
        assert_eq!(TombstoneSet::from_puffin("e", &f.bytes).unwrap(), empty);
    }

    #[test]
    fn a_v1_file_is_read_and_a_newer_version_is_said_not_misread() {
        let set = set_of(500);
        let v1 = set.to_puffin_v1(3, 2).unwrap();
        assert_eq!(TombstoneSet::from_puffin("v1", &v1.bytes).unwrap(), set);
        // A merge reads it into runs, and writes it as v2.
        let mut t = Tombstones::from_puffin("v1", v1.bytes.clone(), i64::MIN).unwrap();
        assert_eq!(t.held(), 500);
        assert_eq!(
            t.get(&7u32.to_be_bytes()).unwrap().unwrap().deleted_at_ms,
            1007
        );
        let (v2, w) = t.to_puffin(4, 3).unwrap();
        assert_eq!(
            w,
            Written {
                trimmed: 0,
                live: 500
            }
        );
        assert!(v2
            .bytes
            .windows(BLOB_TYPE.len())
            .any(|w| w == BLOB_TYPE.as_bytes()));
        assert_eq!(TombstoneSet::from_puffin("v2", &v2.bytes).unwrap(), set);
        // A blob of a version this build does not know: a newer build's, said so. (The same
        // length, so the footer's size still holds.)
        let mut v9 = v2.bytes.clone();
        let at = v9
            .windows(BLOB_TYPE.len())
            .rposition(|w| w == BLOB_TYPE.as_bytes())
            .unwrap();
        v9[at..at + BLOB_TYPE.len()].copy_from_slice(b"shapeshift-tombstones-v9");
        let e = TombstoneSet::from_puffin("v9", &v9)
            .err()
            .unwrap()
            .to_string();
        assert!(e.contains("written by a newer shapeshift"), "{e}");
    }

    /// The merge's view, against a map doing what it would: random keys, deletes,
    /// re-creations and retention cut-offs, over files of every size.
    #[test]
    fn the_streamed_view_does_what_the_map_does() {
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut rand = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for round in 0..60 {
            let n = [0, 1, 3, 50, 700, 5_000][round % 6];
            let mut set = TombstoneSet {
                key_columns: vec!["id".into()],
                order_by: vec!["v".into()],
                ..Default::default()
            };
            for _ in 0..n {
                let k = (rand() % 20_000).to_be_bytes().to_vec();
                set.by_key.insert(
                    k,
                    Tombstone {
                        version: (rand() % 1000).to_be_bytes().to_vec(),
                        deleted_at_ms: (rand() % 1000) as i64,
                    },
                );
            }
            let cutoff = [i64::MIN, 0, 300, 700, 2000][round % 5];
            let bytes = set.to_puffin(1, 1).unwrap().bytes;
            let mut t = Tombstones::from_puffin("p", bytes, cutoff).unwrap();
            // The map, as the merge kept it: past the retention let go first.
            let mut map = set.by_key.clone();
            let before = map.len();
            map.retain(|_, t| t.deleted_at_ms >= cutoff);
            let trimmed = (before - map.len()) as u64;
            let changes = (rand() % 300) as usize;
            for _ in 0..changes {
                let k = (rand() % 20_000).to_be_bytes().to_vec();
                // Each key judged once: a key already changed is skipped, as a write's are.
                if t.changes.contains_key(&k) {
                    continue;
                }
                assert_eq!(t.get(&k).unwrap(), map.get(&k).cloned(), "round {round}");
                if rand() % 2 == 0 {
                    let tomb = Tombstone {
                        version: rand().to_be_bytes().to_vec(),
                        deleted_at_ms: 5_000,
                    };
                    map.insert(k.clone(), tomb.clone());
                    t.insert(k, tomb);
                } else {
                    assert_eq!(t.remove(&k).unwrap(), map.remove(&k).is_some());
                }
            }
            assert_eq!(t.changed(), !t.changes.is_empty() || trimmed > 0);
            let (f, w) = t.to_puffin(2, 2).unwrap();
            assert_eq!(
                w,
                Written {
                    trimmed,
                    live: map.len() as u64
                },
                "round {round}"
            );
            let back = TombstoneSet::from_puffin("p", &f.bytes).unwrap();
            assert_eq!(back.by_key, map, "round {round}");
            // And read back as a merge would, every key found where it was put.
            let mut again = Tombstones::from_puffin("p", f.bytes, i64::MIN).unwrap();
            for (k, v) in &map {
                assert_eq!(again.get(k).unwrap().as_ref(), Some(v));
            }
        }
    }

    #[test]
    fn a_run_no_change_touches_is_copied_as_its_bytes() {
        let set = set_of(5_000);
        let f = set.to_puffin(1, 1).unwrap();
        let mut t = Tombstones::from_puffin("c", f.bytes.clone(), 0).unwrap();
        let k = 42u32.to_be_bytes().to_vec();
        let p = run_of(&k, t.hash_key);
        assert!(t.remove(&k).unwrap());
        let (g, _) = t.to_puffin(2, 2).unwrap();
        let after = Tombstones::from_puffin("c", g.bytes, 0).unwrap();
        for q in (0..RUNS).filter(|&q| q != p) {
            assert_eq!(after.run(q), t.run(q), "run {q} copied");
        }
        assert_eq!(after.runs[p].count, t.runs[p].count - 1);
        assert_eq!(after.hash_key, t.hash_key, "a rewrite keeps its hash key");
    }

    #[test]
    fn a_run_whose_index_miscounts_it_is_refused() {
        let f = set_of(500).to_puffin(1, 1).unwrap();
        let k = 7u32.to_be_bytes().to_vec();
        for wrong in [1u64, u64::MAX / 2] {
            let mut t = Tombstones::from_puffin("m", f.bytes.clone(), 0).unwrap();
            let p = run_of(&k, t.hash_key);
            t.runs[p].count = t.runs[p].count.wrapping_add(wrong);
            let e = t.get(&k).err().unwrap().to_string();
            assert!(e.contains("where its index says"), "{e}");
            // And when the run is streamed, with no lookup first.
            let mut t = Tombstones::from_puffin("m", f.bytes.clone(), 0).unwrap();
            t.runs[p].count = t.runs[p].count.wrapping_add(wrong);
            t.insert(k.clone(), tomb(b"9", 9));
            let e = t.to_puffin(2, 2).err().unwrap().to_string();
            assert!(e.contains("where its index says"), "{e}");
        }
    }

    /// The file outlives the build that wrote it: a key's run, and a record's bytes, are the
    /// format, not a detail. (The runs computed apart from this code.)
    #[test]
    fn the_run_hash_and_the_record_are_fixed() {
        assert_eq!(run_of(b"", 0), 27);
        assert_eq!(run_of(&42u32.to_be_bytes(), 0x1234_5678_9abc_def0), 0);
        assert_eq!(run_of(b"orders-17", u64::MAX), 3);
        assert_eq!(run_of(&1500i64.to_le_bytes(), 0x0123_4567_89ab_cdef), 38);
        assert_eq!(run_of(&(-7i64).to_le_bytes(), 42), 42);
        let mut b = Vec::new();
        put_record(&mut b, b"k", b"vv", 0x0102);
        assert_eq!(b, [1, b'k', 2, b'v', b'v', 2, 1, 0, 0, 0, 0, 0, 0]);
    }

    #[test]
    fn a_run_whose_count_does_not_fit_its_bytes_is_refused() {
        let mut blob = Vec::new();
        put_record(&mut blob, b"k", b"vv", 5);
        let n = blob.len() as i64;
        // A file whose first run is indexed as `first`, the others empty.
        let file = |first: [i64; 4]| {
            let mut runs = vec![[n, 0, 0, i64::MAX]; RUNS];
            runs[0] = first;
            let properties = json!({
                "key-columns": "[\"id\"]",
                "order-by": "[\"v\"]",
                "count": "1",
                "hash-key": "0000000000000000",
                "runs": json!(runs).to_string(),
            });
            let mut out = MAGIC.to_vec();
            out.extend_from_slice(&blob);
            out.extend(footer(blob.len(), BLOB_TYPE, properties, 1, 1));
            out
        };
        assert!(Tombstones::from_puffin("ok", file([0, n, 1, 5]), 0).is_ok());
        for bad in [[0, n, 0, 5], [0, 0, 1, 5], [0, n, 2, 5]] {
            let e = Tombstones::from_puffin("x", file(bad), 0)
                .err()
                .unwrap()
                .to_string();
            assert!(e.contains("count does not fit its bytes"), "{bad:?}: {e}");
        }
    }

    #[test]
    fn a_run_out_of_order_is_refused_when_looked_up_or_streamed() {
        let mut t = Tombstones::empty(vec!["id".into()], vec!["v".into()], 0);
        let k = 7u32.to_be_bytes().to_vec();
        let p = run_of(&k, t.hash_key);
        let mut run = Vec::new();
        put_record(&mut run, b"z", b"1", 5);
        put_record(&mut run, b"a", b"1", 5);
        t.runs[p] = Run {
            offset: 0,
            len: run.len(),
            count: 2,
            oldest_ms: 5,
        };
        t.file = run;
        let e = t.get(&k).err().unwrap().to_string();
        assert!(e.contains("not sorted by key"), "{e}");
        t.insert(k, tomb(b"2", 6));
        let e = t.to_puffin(1, 1).err().unwrap().to_string();
        assert!(e.contains("not sorted by key"), "{e}");
    }
}
