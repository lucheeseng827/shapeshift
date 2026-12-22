//! The merge's key map, spilled to disk once it outgrows its budget.
//!
//! A merge remembers, for every key its write carries, the key's latest change: where its row
//! landed, whether it is a delete, its version. That map is what lets it find, in one scan of
//! the table's key columns, every row the write supersedes. It costs about 0.2 KiB a key, so a
//! catch-up of tens of millions of changes outgrows a machine's memory.
//!
//! Past [`MEMORY_ENV`]'s budget (1 GiB of keys by default), the map is written out and every
//! later change goes, as it arrives, to one of [`PARTITIONS`] files chosen by its key's hash.
//! At the finish:
//!
//! 1. A Bloom filter of every key the write changed is built from those files.
//! 2. The table is scanned once, as an in-memory merge scans it. A row whose key the filter
//!    may hold goes, with its file and position, to the partition file of its key.
//! 3. Each partition in turn: its changes are folded exactly as the write would have folded them
//!    in memory, its table rows are matched to them by key (the filter's false positives match
//!    nothing), and the result is judged by the same code an in-memory merge judges with.
//!
//! So a spilled merge holds one partition's keys at a time, the filter (10 bits a change), and
//! the positions it deletes (8 bytes each), and it writes what an in-memory merge would.

use std::fs::File;
use std::hash::BuildHasher;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

use shapeshift_core::{Result, ShapeError};

use crate::partition::Placement;

/// Environment variable: the key map's budget in bytes (`512MiB`, `2G`, `1073741824`). Past it,
/// a merge spills its keys to disk. `0` spills from the first key.
pub const MEMORY_ENV: &str = "SHAPESHIFT_MERGE_MEMORY";

/// Environment variable: where a spilling merge writes its files (default: the system's
/// temporary directory). They are removed when the merge ends, however it ends.
pub const SPILL_DIR_ENV: &str = "SHAPESHIFT_SPILL_DIR";

/// The key map's budget when [`MEMORY_ENV`] does not say: 1 GiB, some five million keys.
pub const DEFAULT_MEMORY: usize = 1 << 30;

/// Partitions a spilled key map is split into. One is held at a time, so a write of up to
/// this many times the budget stays within it.
pub(crate) const PARTITIONS: usize = 64;

fn err(e: impl std::fmt::Display) -> ShapeError {
    ShapeError::Sink(e.to_string())
}

/// The key map's budget: [`MEMORY_ENV`], or [`DEFAULT_MEMORY`].
pub(crate) fn budget() -> Result<usize> {
    match std::env::var(MEMORY_ENV) {
        Ok(v) => parse_bytes(&v).ok_or_else(|| {
            ShapeError::Spec(format!(
                "{MEMORY_ENV}={v:?} is not a size (bytes, or with KiB, MiB, GiB, K, M or G)"
            ))
        }),
        Err(_) => Ok(DEFAULT_MEMORY),
    }
}

/// A size in bytes: a number, optionally followed by `K`/`KiB`/`KB`, `M`…, `G`… (powers of
/// 1024 each).
pub(crate) fn parse_bytes(s: &str) -> Option<usize> {
    let s = s.trim();
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (n, unit) = s.split_at(split);
    let n: usize = n.parse().ok()?;
    let shift = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "b" => 0,
        "k" | "kb" | "kib" => 10,
        "m" | "mb" | "mib" => 20,
        "g" | "gb" | "gib" => 30,
        _ => return None,
    };
    n.checked_mul(1usize << shift)
}

/// What one key holds in the in-memory map, about: the key, its version, the map's entry and
/// the latest change.
pub(crate) fn key_cost(key: &[u8], version_bytes: usize) -> usize {
    key.len() + version_bytes + 112
}

/// A directory of spill files, removed with everything in it when dropped.
pub(crate) struct SpillDir {
    path: PathBuf,
}

impl SpillDir {
    pub(crate) fn new() -> Result<SpillDir> {
        let base = std::env::var_os(SPILL_DIR_ENV)
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        let path = base.join(format!("shapeshift-merge-spill-{}", uuid::Uuid::new_v4()));
        let made = std::fs::create_dir_all(&base).and_then(|()| {
            // The keys are the table's: readable by this user alone, as its files are.
            let mut dir = std::fs::DirBuilder::new();
            #[cfg(unix)]
            std::os::unix::fs::DirBuilderExt::mode(&mut dir, 0o700);
            dir.create(&path)
        });
        made.map_err(|e| err(format!("{}: {e} (spilling a merge's keys)", path.display())))?;
        Ok(SpillDir { path })
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for SpillDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// A key's hash: SipHash, under a key drawn at random once per process, so keys chosen to
/// share a partition (and defeat the one-partition-at-a-time bound) cannot be chosen ahead.
/// Nothing hashed outlives the process: the spill is read back by the merge that wrote it.
/// The low half picks a partition, and the filter's probes come from both halves.
pub(crate) fn key_hash(key: &[u8]) -> u64 {
    static KEYED: std::sync::OnceLock<std::collections::hash_map::RandomState> =
        std::sync::OnceLock::new();
    KEYED.get_or_init(Default::default).hash_one(key)
}

pub(crate) fn partition_of(hash: u64) -> usize {
    (hash as u32 as usize) % PARTITIONS
}

/// A new file only its owner can read (on Unix; elsewhere, as the directory allows).
fn create_private(path: &Path) -> std::io::Result<File> {
    let mut o = std::fs::OpenOptions::new();
    o.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut o, 0o600);
    o.open(path)
}

/// One file per partition, appended to.
pub(crate) struct Partitioned {
    paths: Vec<PathBuf>,
    files: Vec<BufWriter<File>>,
    pub(crate) bytes: u64,
}

impl Partitioned {
    pub(crate) fn create(dir: &Path, prefix: &str) -> Result<Partitioned> {
        let mut paths = Vec::with_capacity(PARTITIONS);
        let mut files = Vec::with_capacity(PARTITIONS);
        for p in 0..PARTITIONS {
            let path = dir.join(format!("{prefix}-{p:02}.bin"));
            let f = create_private(&path).map_err(|e| err(format!("{}: {e}", path.display())))?;
            files.push(BufWriter::with_capacity(64 << 10, f));
            paths.push(path);
        }
        Ok(Partitioned {
            paths,
            files,
            bytes: 0,
        })
    }

    /// Append a record (already encoded) to partition `p`.
    pub(crate) fn append(&mut self, p: usize, record: &[u8]) -> Result<()> {
        self.bytes += record.len() as u64;
        self.files[p].write_all(record).map_err(err)
    }

    /// Flush every file, and hand back their paths in partition order.
    pub(crate) fn finish(self) -> Result<Vec<PathBuf>> {
        for mut f in self.files {
            f.flush().map_err(err)?;
        }
        Ok(self.paths)
    }
}

/// One change, as the key map holds it, on its way to or from a partition file.
pub(crate) struct ChangeRecord<'a> {
    pub key: &'a [u8],
    pub at: Placement,
    pub delete: bool,
    pub version: Option<Vec<VersionPartRef>>,
}

/// A table row the scan found for a key the filter may hold: the key, its data file (an index
/// into the scan's candidates) and position, and its version.
pub(crate) struct HitRecord<'a> {
    pub key: &'a [u8],
    pub entry: u32,
    pub pos: u64,
    pub version: Option<Vec<VersionPartRef>>,
}

/// A version part, as a record carries it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum VersionPartRef {
    Int(i64),
    Bytes(Vec<u8>),
}

fn put_version(out: &mut Vec<u8>, v: Option<&[VersionPartRef]>) {
    match v {
        None => out.push(0),
        Some(parts) => {
            out.push(1);
            out.extend_from_slice(&(parts.len() as u32).to_le_bytes());
            for p in parts {
                match p {
                    VersionPartRef::Int(i) => {
                        out.push(0);
                        out.extend_from_slice(&i.to_le_bytes());
                    }
                    VersionPartRef::Bytes(b) => {
                        out.push(1);
                        out.extend_from_slice(&(b.len() as u32).to_le_bytes());
                        out.extend_from_slice(b);
                    }
                }
            }
        }
    }
}

/// Encode a change: key, slot, position, a delete flag, its version.
pub(crate) fn encode_change(
    out: &mut Vec<u8>,
    key: &[u8],
    at: Placement,
    delete: bool,
    version: Option<&[VersionPartRef]>,
) {
    out.extend_from_slice(&(key.len() as u32).to_le_bytes());
    out.extend_from_slice(key);
    out.extend_from_slice(&at.0.to_le_bytes());
    out.extend_from_slice(&at.1.to_le_bytes());
    out.push(u8::from(delete));
    put_version(out, version);
}

/// Encode a table row's hit: key, file, position, its version.
pub(crate) fn encode_hit(
    out: &mut Vec<u8>,
    key: &[u8],
    entry: u32,
    pos: u64,
    version: Option<&[VersionPartRef]>,
) {
    out.extend_from_slice(&(key.len() as u32).to_le_bytes());
    out.extend_from_slice(key);
    out.extend_from_slice(&entry.to_le_bytes());
    out.extend_from_slice(&pos.to_le_bytes());
    put_version(out, version);
}

/// Reads records back from a partition file's bytes, in the order they were written.
pub(crate) struct Records<'a> {
    rest: &'a [u8],
}

impl<'a> Records<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Records { rest: bytes }
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.rest.len() < n {
            return Err(err("internal error: a spill file ends inside a record"));
        }
        let (a, b) = self.rest.split_at(n);
        self.rest = b;
        Ok(a)
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().expect("4")))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().expect("8")))
    }

    fn version(&mut self) -> Result<Option<Vec<VersionPartRef>>> {
        if self.take(1)?[0] == 0 {
            return Ok(None);
        }
        let n = self.u32()? as usize;
        let mut parts = Vec::with_capacity(n);
        for _ in 0..n {
            parts.push(match self.take(1)?[0] {
                0 => VersionPartRef::Int(self.u64()? as i64),
                _ => {
                    let len = self.u32()? as usize;
                    VersionPartRef::Bytes(self.take(len)?.to_vec())
                }
            });
        }
        Ok(Some(parts))
    }

    pub(crate) fn change(&mut self) -> Result<ChangeRecord<'a>> {
        let len = self.u32()? as usize;
        let key = self.take(len)?;
        let slot = self.u32()?;
        let pos = self.u64()?;
        let delete = self.take(1)?[0] != 0;
        let version = self.version()?;
        Ok(ChangeRecord {
            key,
            at: (slot, pos),
            delete,
            version,
        })
    }

    pub(crate) fn hit(&mut self) -> Result<HitRecord<'a>> {
        let len = self.u32()? as usize;
        let key = self.take(len)?;
        let entry = self.u32()?;
        let pos = self.u64()?;
        let version = self.version()?;
        Ok(HitRecord {
            key,
            entry,
            pos,
            version,
        })
    }
}

/// Reads a partition file's records back one at a time, in the order they were written: what
/// is held is one record, however large the file (a key changed a hundred million times is
/// one partition's whole file).
pub(crate) struct RecordFile {
    r: std::io::BufReader<File>,
    buf: Vec<u8>,
    path: std::path::PathBuf,
}

/// How much of a record [`RecordFile::fill`] reads at a time: a length the file states is
/// believed only as far as its bytes arrive.
const FILL_STEP: usize = 1 << 16;

impl RecordFile {
    pub(crate) fn open(path: &Path) -> Result<RecordFile> {
        let f = File::open(path).map_err(|e| err(format!("{}: {e}", path.display())))?;
        Ok(RecordFile {
            r: std::io::BufReader::with_capacity(256 << 10, f),
            buf: Vec::new(),
            path: path.to_path_buf(),
        })
    }

    /// Append the next `n` bytes to `buf`, a step at a time: a damaged length that names more
    /// than the file holds ends at the file's end, not in an allocation of that length.
    fn fill(&mut self, n: usize) -> Result<()> {
        let mut left = n;
        while left > 0 {
            let step = left.min(FILL_STEP);
            let at = self.buf.len();
            self.buf.resize(at + step, 0);
            match std::io::Read::read_exact(&mut self.r, &mut self.buf[at..]) {
                Ok(()) => left -= step,
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                    return Err(err(format!(
                        "internal error: the spill file {} ends inside a record",
                        self.path.display()
                    )))
                }
                Err(e) => {
                    return Err(err(format!(
                        "reading the spill file {}: {e}",
                        self.path.display()
                    )))
                }
            }
        }
        Ok(())
    }

    /// Read the next record's bytes into `buf`: its key, `fixed` bytes after it, its version.
    /// `false` at the end of the file.
    fn next_record(&mut self, fixed: usize) -> Result<bool> {
        use std::io::BufRead;
        self.buf.clear();
        if self.r.fill_buf().map_err(err)?.is_empty() {
            return Ok(false);
        }
        self.fill(4)?;
        let key = u32::from_le_bytes(self.buf[..4].try_into().expect("4")) as usize;
        self.fill(key + fixed + 1)?;
        if *self.buf.last().expect("a version flag") != 0 {
            let at = self.buf.len();
            self.fill(4)?;
            let n = u32::from_le_bytes(self.buf[at..at + 4].try_into().expect("4"));
            for _ in 0..n {
                self.fill(1)?;
                if *self.buf.last().expect("a part tag") == 0 {
                    self.fill(8)?;
                } else {
                    let at = self.buf.len();
                    self.fill(4)?;
                    let len = u32::from_le_bytes(self.buf[at..at + 4].try_into().expect("4"));
                    self.fill(len as usize)?;
                }
            }
        }
        Ok(true)
    }

    /// The next change record ([`encode_change`]), or `None` at the end.
    pub(crate) fn change(&mut self) -> Result<Option<ChangeRecord<'_>>> {
        if !self.next_record(4 + 8 + 1)? {
            return Ok(None);
        }
        Records::new(&self.buf).change().map(Some)
    }

    /// The next hit record ([`encode_hit`]), or `None` at the end.
    pub(crate) fn hit(&mut self) -> Result<Option<HitRecord<'_>>> {
        if !self.next_record(4 + 8)? {
            return Ok(None);
        }
        Records::new(&self.buf).hit().map(Some)
    }
}

/// A Bloom filter of keys: 10 bits and 7 probes a key, about 1% false positives.
pub(crate) struct Bloom {
    bits: Vec<u64>,
    len: u64,
}

const PROBES: u64 = 7;

/// The most bits a filter takes (64 MiB), however many changes a write holds: `keys` counts
/// changes, not distinct keys, and a fuller filter only lets more rows on to the exact lookup.
const MOST_BLOOM_BITS: u64 = 64 << 23;

impl Bloom {
    /// Ten bits a key (about 1% false positives), up to [`MOST_BLOOM_BITS`].
    pub(crate) fn with_capacity(keys: u64) -> Bloom {
        let len = keys.max(1).saturating_mul(10).clamp(64, MOST_BLOOM_BITS);
        Bloom {
            bits: vec![0; len.div_ceil(64) as usize],
            len,
        }
    }

    fn probes(&self, hash: u64) -> impl Iterator<Item = u64> + '_ {
        let h1 = hash;
        let h2 = hash.rotate_left(32) | 1;
        (0..PROBES).map(move |i| h1.wrapping_add(i.wrapping_mul(h2)) % self.len)
    }

    pub(crate) fn insert(&mut self, hash: u64) {
        let at: Vec<u64> = self.probes(hash).collect();
        for b in at {
            self.bits[(b / 64) as usize] |= 1 << (b % 64);
        }
    }

    pub(crate) fn may_contain(&self, hash: u64) -> bool {
        self.probes(hash)
            .all(|b| self.bits[(b / 64) as usize] & (1 << (b % 64)) != 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn the_spill_is_readable_by_its_owner_alone() {
        use std::os::unix::fs::PermissionsExt;
        let dir = SpillDir::new().unwrap();
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(dir.path()), 0o700);
        let parts = Partitioned::create(dir.path(), "k").unwrap();
        assert!(parts.paths.iter().all(|p| mode(p) == 0o600));
        // The same key hashes the same within a process, and keys spread.
        assert_eq!(key_hash(b"k"), key_hash(b"k"));
        let used: std::collections::HashSet<usize> = (0..1000u32)
            .map(|i| partition_of(key_hash(&i.to_le_bytes())))
            .collect();
        assert_eq!(used.len(), PARTITIONS);
    }
    #[test]
    fn a_damaged_length_ends_at_the_files_end_not_in_an_allocation_of_it() {
        let dir = SpillDir::new().unwrap();
        let path = dir.path().join("damaged");
        // A key length of 1 GiB, and three bytes after it.
        let mut bytes = (1u32 << 30).to_le_bytes().to_vec();
        bytes.extend_from_slice(b"abc");
        std::fs::write(&path, bytes).unwrap();
        let mut r = RecordFile::open(&path).unwrap();
        let Err(e) = r.change() else {
            panic!("a record past the file's end was read");
        };
        assert!(e.to_string().contains("ends inside a record"), "{e}");
        assert!(e.to_string().contains("damaged"), "the file is named: {e}");
        assert!(
            r.buf.capacity() < 1 << 20,
            "held {} bytes for a record the file does not hold",
            r.buf.capacity()
        );
    }

    #[test]
    fn a_filter_is_bounded_however_many_changes_it_is_sized_for() {
        // A billion deletes of one key: a filter sized by the count would take 1.25 GB.
        let b = Bloom::with_capacity(1_000_000_000);
        assert_eq!(b.bits.len() as u64 * 8, MOST_BLOOM_BITS / 8);
        let mut b = Bloom::with_capacity(u64::MAX);
        b.insert(key_hash(b"k"));
        assert!(b.may_contain(key_hash(b"k")));
        assert_eq!(Bloom::with_capacity(0).len, 64);
    }

    #[test]
    fn sizes_read_as_bytes() {
        assert_eq!(parse_bytes("1024"), Some(1024));
        assert_eq!(parse_bytes("512MiB"), Some(512 << 20));
        assert_eq!(parse_bytes("2G"), Some(2 << 30));
        assert_eq!(parse_bytes(" 64 k "), Some(64 << 10));
        assert_eq!(parse_bytes("0"), Some(0));
        assert_eq!(parse_bytes("lots"), None);
        assert_eq!(parse_bytes("1T"), None);
    }

    #[test]
    fn records_read_back_as_written() {
        let mut out = Vec::new();
        let v = vec![
            VersionPartRef::Int(-7),
            VersionPartRef::Bytes(b"x".to_vec()),
        ];
        encode_change(&mut out, b"key-1", (3, 99), false, Some(&v));
        encode_change(&mut out, b"", (0, 0), true, None);
        let dir = SpillDir::new().unwrap();
        let path = dir.path().join("changes.bin");
        std::fs::write(&path, &out).unwrap();
        // Read from the file a record at a time, as a merge reads its partitions.
        let mut r = RecordFile::open(&path).unwrap();
        let a = r.change().unwrap().unwrap();
        assert_eq!((a.key, a.at, a.delete), (&b"key-1"[..], (3, 99), false));
        assert_eq!(a.version, Some(v.clone()));
        let b = r.change().unwrap().unwrap();
        assert_eq!((b.key, b.delete, b.version), (&b""[..], true, None));
        assert!(r.change().unwrap().is_none(), "the end of the file");

        let mut out = Vec::new();
        encode_hit(&mut out, b"k", 12, 1 << 40, Some(&v));
        let h = Records::new(&out).hit().unwrap();
        assert_eq!(
            (h.key, h.entry, h.pos, h.version),
            (&b"k"[..], 12, 1 << 40, Some(v))
        );
        assert!(
            Records::new(&out[..5]).hit().is_err(),
            "a cut record is an error"
        );
        // A file cut inside its record is an error, not an end.
        let path = dir.path().join("hits.bin");
        std::fs::write(&path, &out[..out.len() - 3]).unwrap();
        assert!(RecordFile::open(&path).unwrap().hit().is_err());
    }

    #[test]
    fn the_filter_holds_every_key_and_few_others() {
        let mut bloom = Bloom::with_capacity(100_000);
        for i in 0..100_000u64 {
            bloom.insert(key_hash(&i.to_le_bytes()));
        }
        assert!((0..100_000u64).all(|i| bloom.may_contain(key_hash(&i.to_le_bytes()))));
        let false_positives = (100_000..200_000u64)
            .filter(|i| bloom.may_contain(key_hash(&i.to_le_bytes())))
            .count();
        assert!(false_positives < 2_000, "{false_positives} of 100000");
    }
}
