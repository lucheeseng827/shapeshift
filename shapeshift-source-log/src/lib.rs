//! shapeshift's log: sealed segments of records, in order, on a disk; and `source.log`, which
//! reads them from the position the table records.
//!
//! **Segments.** A segment is one file of records, one JSON object a line, named by the
//! sequence numbers of its first record and of the record after its last:
//! `00000000000000000000-00000000000000000250.jsonl` holds records 0 to 249. It is made whole
//! elsewhere (a connector's spool, appended and synced a post at a time), then renamed into the
//! log, and never changed afterwards: a segment is there whole or not at all, and a process
//! killed while it was written left nothing in the log. Each segment begins where the one before
//! it ends, and the log's head is where the newest ends.
//!
//! **The log's id.** `log.json` holds an id made with the log. It is recorded beside the table's
//! position, so a table never reads on in another log: one made again at the same path numbers
//! its records from 0 again.
//!
//! **Reading.** From the table's position (the sequence number of the next record) to the head,
//! or to a bound. A record missing between the two (a segment deleted, or lost) fails the run,
//! naming the records; so does a position past the head.
//!
//! **Prune.** A segment is deleted only once the table's position has passed it and it is older
//! than `retain`; the newest is always kept, as it carries the head.

use std::collections::VecDeque;
use std::fs;
use std::io::{BufRead, BufReader, Write as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};
use shapeshift_core::{
    Bounds, Head, LogSourceSpec, Position, Progress, Result, ShapeError, Source,
};

/// The file that holds the log's id.
pub const LOG_FILE: &str = "log.json";

/// The longest line a segment may hold, its newline included: the largest record a run reads
/// (256 MiB, as a JSON input's).
const MAX_LINE: u64 = 256 << 20;

fn err(msg: impl Into<String>) -> ShapeError {
    ShapeError::Source(msg.into())
}

fn io_err(what: &str, path: &Path, e: std::io::Error) -> ShapeError {
    err(format!("{what} {}: {e}", path.display()))
}

/// A directory or a link named as a segment: refused, never left out. Left out, the log would
/// seem to end before it (a table at its first record taken for caught up), or to lack only
/// what it holds.
fn not_a_segment(path: &Path) -> ShapeError {
    err(format!(
        "{} is named as a segment of the log and is not a regular file (a directory or a link): \
         a segment is a file of the log's own. Put the segment back as a file, or move this out \
         of the log",
        path.display()
    ))
}

/// A sealed segment: records `first` to `end - 1`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Segment {
    pub first: u64,
    pub end: u64,
    pub path: PathBuf,
    pub bytes: u64,
    /// When its newest record arrived (the file's modification time), in milliseconds since
    /// the epoch.
    pub modified_ms: Option<i64>,
}

impl Segment {
    pub fn records(&self) -> u64 {
        self.end - self.first
    }
}

/// A segment's file name: its first record's sequence number and the one after its last.
pub fn segment_name(first: u64, end: u64) -> String {
    format!("{first:020}-{end:020}.jsonl")
}

/// The records a segment's file name says it holds, if the name is a segment's.
pub fn parse_segment_name(name: &str) -> Option<(u64, u64)> {
    let (a, b) = name.strip_suffix(".jsonl")?.split_once('-')?;
    let digits = |s: &str| s.len() == 20 && s.bytes().all(|c| c.is_ascii_digit());
    if !digits(a) || !digits(b) {
        return None;
    }
    let (first, end) = (a.parse().ok()?, b.parse().ok()?);
    (end > first).then_some((first, end))
}

/// Segments listed from the log at `location`, in order. Two that overlap are refused: the log
/// is damaged.
pub fn in_order(location: &str, mut segments: Vec<Segment>) -> Result<Vec<Segment>> {
    segments.sort_by_key(|s| s.first);
    for w in segments.windows(2) {
        if w[1].first < w[0].end {
            return Err(err(format!(
                "the log at {location} is damaged: segments {} and {} overlap",
                w[0].path.display(),
                w[1].path.display()
            )));
        }
    }
    Ok(segments)
}

/// Where a log of these segments ends: the sequence number its next record will have (0 for
/// none). Its newest segment is never pruned, so a prune leaves it where it was.
pub fn head_of(segments: &[Segment]) -> u64 {
    segments.iter().map(|s| s.end).max().unwrap_or(0)
}

/// What of a log's records from `next` on its segments (in order) do not hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unheld {
    /// Records `from` to `to` (inclusive) are missing: a segment deleted, lost or pruned.
    Missing { from: u64, to: u64 },
    /// `next` is past the log's end (`head`).
    PastEnd { head: u64 },
}

/// The first of the records from `next` to the log's end that its segments do not hold, or
/// `next` past its end. `None`: every record from `next` on is in the log (`next` at its end
/// included).
pub fn unheld_from(segments: &[Segment], next: u64) -> Option<Unheld> {
    let head = head_of(segments);
    if next > head {
        return Some(Unheld::PastEnd { head });
    }
    let mut expected = next;
    for s in segments.iter().filter(|s| s.end > next) {
        if s.first > expected {
            return Some(Unheld::Missing {
                from: expected,
                to: s.first - 1,
            });
        }
        expected = s.end;
    }
    None
}

/// Make a directory's entries durable (a new file, a rename). Unix only: elsewhere the file
/// system offers no such call.
fn sync_dir(dir: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    fs::File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

/// A file's modification time in milliseconds since the epoch (negative before it); `None` only
/// where the file system gives none.
fn modified_ms(m: &fs::Metadata) -> Option<i64> {
    Some(match m.modified().ok()?.duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_millis() as i64,
        Err(e) => -(e.duration().as_millis() as i64),
    })
}

/// Whether two files are one (the same inode).
#[cfg(unix)]
fn same_file(a: &fs::Metadata, b: &fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    a.dev() == b.dev() && a.ino() == b.ino()
}

#[cfg(not(unix))]
fn same_file(_: &fs::Metadata, _: &fs::Metadata) -> bool {
    false
}

/// A file's or directory's identity on its file system (device and inode), to tell one at a
/// path from another put there since. `None` where there is none to compare (not Unix).
#[cfg(unix)]
fn file_key(m: &fs::Metadata) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    Some((m.dev(), m.ino()))
}

/// Where a log's files are kept: a directory on this machine ([`Log`]), or a prefix in an
/// object store (`shapeshift-objstore`'s `StoreLog`). A run ([`LogSource`]) and a prune go
/// through it, so both read one log the same way wherever it is.
pub trait LogStore: Send + Sync {
    /// Where the log is, as said in messages (a path or a URL).
    fn location(&self) -> String;
    /// The log's id: `None` where no log was made.
    fn id(&self) -> Result<Option<String>>;
    /// The sealed segments, in order. Two that overlap are refused: the log is damaged.
    fn segments(&self) -> Result<Vec<Segment>>;
    /// The log as it is now, pinned for one run: its id and its segments read in what was
    /// there when it was pinned (on a disk, the directory held open).
    fn pin(&self) -> Result<Box<dyn PinnedLog>>;
    /// Delete a sealed segment, for a prune: `false` when it was gone already.
    fn delete(&self, segment: &Segment) -> Result<bool>;
    /// Make the deletions so far durable (a directory's sync; nothing for a store, whose
    /// deletes are).
    fn settle(&self) -> Result<()>;
}

/// A log pinned for one run (see [`LogStore::pin`]).
pub trait PinnedLog: Send {
    /// The id of the log pinned.
    fn id(&self) -> Result<Option<String>>;
    /// The sealed segments of the log pinned, in order. On a disk (Linux, Android, macOS, iOS,
    /// FreeBSD), listed in the directory held: a directory put at the path meanwhile, and taken
    /// away again, is never listed. On another Unix, listed at its path and refused if another
    /// directory is there once listed (one put there and taken away again in between is not
    /// caught); elsewhere, listed at its path unchecked. In a store, listed by its URL and refused
    /// where the log's id is no longer the one pinned. A caller adds no check of its own.
    fn segments(&self) -> Result<Vec<Segment>>;
    /// Whether the log's place still holds what was pinned (always, where it cannot be told).
    fn still_there(&self) -> Result<bool>;
    /// A segment's bytes, from the log pinned. `NotFound` when it is not there.
    fn open(&self, segment: &Segment) -> std::io::Result<Box<dyn std::io::Read + Send>>;
}

/// The calling thread's error number (`errno`).
#[cfg(target_os = "linux")]
unsafe fn errno() -> *mut libc::c_int {
    libc::__errno_location()
}

#[cfg(target_os = "android")]
unsafe fn errno() -> *mut libc::c_int {
    libc::__errno()
}

#[cfg(any(target_os = "macos", target_os = "ios", target_os = "freebsd"))]
unsafe fn errno() -> *mut libc::c_int {
    libc::__error()
}

/// A log's directory, held open for a run. On Unix its files are opened in it (`openat`), not
/// by path: a run reads the one directory it began in, whatever is put at its path meanwhile.
struct DirHandle {
    path: PathBuf,
    #[cfg(unix)]
    dir: fs::File,
}

impl DirHandle {
    fn open(path: &Path) -> Result<DirHandle> {
        Ok(DirHandle {
            path: path.to_path_buf(),
            #[cfg(unix)]
            dir: fs::File::open(path).map_err(|e| io_err("opening", path, e))?,
        })
    }

    /// The file `name` in this directory.
    #[cfg(unix)]
    fn open_file(&self, name: &str) -> std::io::Result<fs::File> {
        use std::os::unix::io::{AsRawFd, FromRawFd};
        let name = std::ffi::CString::new(name).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "a file name with a NUL")
        })?;
        // SAFETY: `name` is NUL-terminated and outlives the call, and the directory's descriptor
        // stays open while `self` does. A descriptor returned is new, and owned by the one
        // `File` made from it.
        let fd = unsafe {
            libc::openat(
                self.dir.as_raw_fd(),
                name.as_ptr(),
                libc::O_RDONLY | libc::O_CLOEXEC,
            )
        };
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        // SAFETY: `fd` was just opened above, and nothing else owns it.
        Ok(unsafe { fs::File::from_raw_fd(fd) })
    }

    /// The file `name` in this directory (by path: there is no directory handle to open it in).
    #[cfg(not(unix))]
    fn open_file(&self, name: &str) -> std::io::Result<fs::File> {
        fs::File::open(self.path.join(name))
    }

    /// The id of the log in this directory.
    fn id(&self) -> Result<Option<String>> {
        let file = self.path.join(LOG_FILE);
        let mut bytes = Vec::new();
        match self
            .open_file(LOG_FILE)
            .and_then(|mut f| std::io::Read::read_to_end(&mut f, &mut bytes))
        {
            Ok(_) => parse_id(&bytes, &file).map(Some),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(io_err("reading", &file, e)),
        }
    }

    /// The sealed segments in this directory, listed in it: its names read through a
    /// descriptor of its own (`.` opened in it), each one's size and time read in it too.
    #[cfg(any(
        target_os = "linux",
        target_os = "android",
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd"
    ))]
    fn segments(&self) -> Result<Vec<Segment>> {
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::io::AsRawFd;
        let listing = |e| io_err("listing the log", &self.path, e);
        // SAFETY: the path is NUL-terminated, and the held descriptor stays open while `self`
        // does. The descriptor returned is new, and `closedir` below closes it.
        let fd = unsafe {
            libc::openat(
                self.dir.as_raw_fd(),
                c".".as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
            )
        };
        if fd < 0 {
            return Err(listing(std::io::Error::last_os_error()));
        }
        // SAFETY: `fd` is a directory's, opened above; on success the stream owns it.
        let dir = unsafe { libc::fdopendir(fd) };
        if dir.is_null() {
            let e = std::io::Error::last_os_error();
            // SAFETY: `fd` is still ours: `fdopendir` failed.
            unsafe { libc::close(fd) };
            return Err(listing(e));
        }
        let mut names = Vec::new();
        let read = loop {
            // `readdir` says its end and an error alike (null): the error number tells them
            // apart, set to 0 first.
            // SAFETY: the thread's own error number.
            unsafe { *errno() = 0 };
            // SAFETY: `dir` is open until `closedir` below.
            let entry = unsafe { libc::readdir(dir) };
            if entry.is_null() {
                // SAFETY: as above.
                let code = unsafe { *errno() };
                break if code == 0 {
                    Ok(())
                } else {
                    Err(std::io::Error::from_raw_os_error(code))
                };
            }
            // SAFETY: `d_name` is NUL-terminated, and read before the next `readdir`.
            let name = unsafe { std::ffi::CStr::from_ptr((*entry).d_name.as_ptr()) };
            names.push(std::ffi::OsStr::from_bytes(name.to_bytes()).to_os_string());
        };
        // SAFETY: `dir` is open, and closed once (with its descriptor).
        unsafe { libc::closedir(dir) };
        read.map_err(listing)?;
        let mut out = Vec::new();
        for name in names {
            let Some(text) = name.to_str() else {
                continue;
            };
            let Some((first, end)) = parse_segment_name(text) else {
                continue;
            };
            let path = self.path.join(&name);
            let c = std::ffi::CString::new(name.as_bytes()).expect("a listed name has no NUL");
            // SAFETY: `stat` is plain data, for which all zeros is a valid value; `fstatat`
            // fills it below.
            let mut st: libc::stat = unsafe { std::mem::zeroed() };
            // SAFETY: `c` is NUL-terminated and `st` is ours to fill; the held descriptor is
            // open. Not followed: a link is read as itself, as a listing by path reads it.
            let rc = unsafe {
                libc::fstatat(
                    self.dir.as_raw_fd(),
                    c.as_ptr(),
                    &mut st,
                    libc::AT_SYMLINK_NOFOLLOW,
                )
            };
            if rc != 0 {
                let e = std::io::Error::last_os_error();
                // Gone since it was listed (a prune, or deleted otherwise): left out here. A record
                // in it that a run still needs is told missing by the reader (`unheld_from`).
                if e.kind() == std::io::ErrorKind::NotFound {
                    continue;
                }
                return Err(io_err("reading", &path, e));
            }
            // A segment is a file of its own: a directory or a link named as one is refused (as
            // the listing by path refuses it).
            if (st.st_mode & libc::S_IFMT) != libc::S_IFREG {
                return Err(not_a_segment(&path));
            }
            let (secs, nanos) = (st.st_mtime as i64, st.st_mtime_nsec as i64);
            out.push(Segment {
                first,
                end,
                path,
                bytes: st.st_size as u64,
                modified_ms: Some(secs * 1000 + nanos / 1_000_000),
            });
        }
        in_order(&self.path.display().to_string(), out)
    }

    /// The segments at its path, where a directory cannot be listed through its descriptor
    /// here: refused unless the directory there is still the one held once they are listed.
    #[cfg(not(any(
        target_os = "linux",
        target_os = "android",
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd"
    )))]
    fn segments(&self) -> Result<Vec<Segment>> {
        let listed = Log::at(&self.path).segments()?;
        if !self.is_at_path()? {
            return Err(err(format!(
                "the log at {} was replaced while it was listed: open it again",
                self.path.display()
            )));
        }
        Ok(listed)
    }

    /// Whether this directory is still the one at its path.
    #[cfg(unix)]
    fn is_at_path(&self) -> Result<bool> {
        let held = self
            .dir
            .metadata()
            .map_err(|e| io_err("reading", &self.path, e))?;
        let there = fs::metadata(&self.path).map_err(|e| io_err("reading", &self.path, e))?;
        Ok(file_key(&held) == file_key(&there))
    }

    /// Always: it cannot be told where there is no inode to compare.
    #[cfg(not(unix))]
    fn is_at_path(&self) -> Result<bool> {
        Ok(true)
    }
}

impl PinnedLog for DirHandle {
    fn id(&self) -> Result<Option<String>> {
        DirHandle::id(self)
    }

    fn segments(&self) -> Result<Vec<Segment>> {
        DirHandle::segments(self)
    }

    fn still_there(&self) -> Result<bool> {
        self.is_at_path()
    }

    fn open(&self, segment: &Segment) -> std::io::Result<Box<dyn std::io::Read + Send>> {
        Ok(Box::new(
            self.open_file(&segment_name(segment.first, segment.end))?,
        ))
    }
}

/// The directories that hold `dir`, nearest first, to the root (`.` for the last of a relative
/// path): each one's entry for the one below is what makes the path.
fn parents_of(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut d = dir.to_path_buf();
    while let Some(p) = d.parent() {
        let p = if p.as_os_str().is_empty() {
            PathBuf::from(".")
        } else {
            p.to_path_buf()
        };
        if p == d {
            break;
        }
        out.push(p.clone());
        d = p;
    }
    out
}

/// A log's id, from its `log.json` (`file`, for what is said).
fn parse_id(bytes: &[u8], file: &Path) -> Result<String> {
    serde_json::from_slice::<Value>(bytes)
        .ok()
        .and_then(|v| v["id"].as_str().map(str::to_string))
        .ok_or_else(|| err(format!("{} holds no log id", file.display())))
}

/// Put `file` into the log as `path`, whole, never over a segment there already (a second
/// writer's, which a rename would replace without a word). On Unix a hard link, which fails
/// where the name is taken, then the old name removed: a crash between the two leaves the file
/// under both, which the next seal finds (`Log::already_sealed`). Elsewhere, or where the file
/// system has no hard links, a rename after looking.
fn publish(file: &Path, path: &Path) -> Result<()> {
    let taken = || {
        err(format!(
            "{} is there already: another writer sealed into this log (run one console per data \
             directory), or it is damaged",
            path.display()
        ))
    };
    #[cfg(unix)]
    match fs::hard_link(file, path) {
        Ok(()) => {
            if let Some(dir) = path.parent() {
                sync_dir(dir).map_err(|e| io_err("syncing", dir, e))?;
            }
            return fs::remove_file(file).map_err(|e| io_err("sealing", file, e));
        }
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => return Err(taken()),
        // No hard links on this file system: a rename, below.
        Err(e) if no_hard_links(&e) => {}
        // Anything else (an I/O error, too many links) is said, not worked round.
        Err(e) => return Err(io_err("sealing", file, e)),
    }
    if path.exists() {
        return Err(taken());
    }
    fs::rename(file, path).map_err(|e| io_err("sealing", file, e))
}

/// Whether a hard link failed because the file system has none: it refuses them (`EPERM`, as
/// FAT and some network mounts do) or does not support them. `EPERM` can also be Linux's
/// `fs.protected_hardlinks` or an immutable file, neither of which applies to a spool the
/// console made and owns; a rename then stands in, as one writer seals a log at a time.
#[cfg(unix)]
fn no_hard_links(e: &std::io::Error) -> bool {
    e.kind() == std::io::ErrorKind::Unsupported
        || e.raw_os_error().is_some_and(|n| {
            // `ENOTSUP` and `EOPNOTSUPP` are one number on some systems, two on others.
            [libc::EPERM, libc::EOPNOTSUPP, libc::ENOTSUP, libc::ENOSYS].contains(&n)
        })
}

/// The records in a spool about to be sealed: its non-blank lines, each checked as the reader
/// reads it back (bytes, its end included, through the reader's bound, before a blank one is
/// skipped) and each a JSON object. A spool with any other line is refused, as a segment cannot
/// be mended once sealed: nothing of it is sealed.
pub fn spool_records(file: &Path) -> Result<u64> {
    spool_records_bounded(file, MAX_LINE)
}

fn spool_records_bounded(file: &Path, max_line: u64) -> Result<u64> {
    let f = fs::File::open(file).map_err(|e| io_err("opening", file, e))?;
    let mut reader = BufReader::new(f);
    let mut line = Vec::new();
    let (mut records, mut n) = (0u64, 0u64);
    loop {
        // Read as the reader reads it back: bytes, its end included, through the same bound
        // (longer, and the segment would be refused on every read; nor is a longer line held
        // whole to find its end).
        line.clear();
        let read = std::io::Read::take(&mut reader, max_line + 1)
            .read_until(b'\n', &mut line)
            .map_err(|e| io_err("reading", file, e))?;
        if read == 0 {
            break;
        }
        n += 1;
        if read as u64 > max_line {
            return Err(err(format!(
                "{} line {n} is longer than a record may be ({max_line} bytes): nothing of \
                 it was sealed into the log",
                file.display()
            )));
        }
        // Blank as the reader counts blank: ASCII whitespace only.
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        if !matches!(serde_json::from_slice::<Value>(&line), Ok(Value::Object(_))) {
            return Err(err(format!(
                "{} line {n} is not a JSON object: nothing of it was sealed into the log",
                file.display()
            )));
        }
        records += 1;
    }
    Ok(records)
}

/// What a prune deleted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Pruned {
    pub segments: u64,
    pub bytes: u64,
}

/// A log: a directory of segments and its id.
#[derive(Debug, Clone)]
pub struct Log {
    dir: PathBuf,
}

impl Log {
    /// The log at `dir`, as it is (nothing is read or made).
    pub fn at(dir: impl Into<PathBuf>) -> Log {
        Log { dir: dir.into() }
    }

    /// The log at `dir`, made if it is not there: the directory, and its id.
    pub fn create(dir: impl Into<PathBuf>) -> Result<Log> {
        let log = Log::at(dir);
        // A new directory's name is an entry of its parent, durable only once that is synced:
        // the parents of every directory made here, and the log's own while it has no id yet,
        // before the id is written (a log with an id is one whose path is durable).
        let parents = parents_of(&log.dir);
        // How many of the path's directories, from the log's up, are not there yet: the parent
        // of each (`parents[i]` for the i-th) gets a new entry.
        let missing = std::iter::once(&log.dir)
            .chain(parents.iter())
            .take_while(|d| {
                fs::symlink_metadata(d).is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
            })
            .count();
        fs::create_dir_all(&log.dir).map_err(|e| io_err("making the log", &log.dir, e))?;
        let file = log.dir.join(LOG_FILE);
        let new = !file.exists();
        for (i, p) in parents.iter().enumerate() {
            if i < missing || (new && i == 0) {
                sync_dir(p).map_err(|e| io_err("syncing", p, e))?;
            } else if new {
                // A create tried before may have made directories this high and failed before
                // their parents were synced: synced again while the log has no id, as far as
                // they can be (one this process may not read is passed over).
                let _ = sync_dir(p);
            }
        }
        if !file.exists() {
            // Written whole under a name of its own, then put in place without replacing one
            // there already: a log.json is there whole or not at all, and its id never changes.
            let id = uuid::Uuid::new_v4().to_string();
            let tmp = log.dir.join(format!(".{LOG_FILE}.{id}"));
            let body = json!({ "id": id }).to_string();
            let wrote = (|| -> std::io::Result<()> {
                let mut f = fs::File::create(&tmp)?;
                f.write_all(body.as_bytes())?;
                f.sync_all()?;
                match fs::hard_link(&tmp, &file) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                    // No hard links here: a rename, unless another made one meanwhile.
                    Err(_) if file.exists() => {}
                    Err(_) => fs::rename(&tmp, &file)?,
                }
                let _ = fs::remove_file(&tmp);
                sync_dir(&log.dir)
            })();
            if let Err(e) = wrote {
                let _ = fs::remove_file(&tmp);
                return Err(io_err("writing", &file, e));
            }
        }
        Ok(log)
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The log's id: `None` for a directory no log was made in.
    pub fn id(&self) -> Result<Option<String>> {
        let file = self.dir.join(LOG_FILE);
        let bytes = match fs::read(&file) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(io_err("reading", &file, e)),
        };
        parse_id(&bytes, &file).map(Some)
    }

    /// The sealed segments, in order. Two that overlap are refused: the log is damaged.
    pub fn segments(&self) -> Result<Vec<Segment>> {
        let entries = fs::read_dir(&self.dir).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                err(format!("there is no log at {}", self.dir.display()))
            } else {
                io_err("listing the log", &self.dir, e)
            }
        })?;
        let mut out = Vec::new();
        for e in entries {
            let e = e.map_err(|e| io_err("listing the log", &self.dir, e))?;
            let name = e.file_name();
            let Some((first, end)) = name.to_str().and_then(parse_segment_name) else {
                continue;
            };
            let m = match e.metadata() {
                Ok(m) => m,
                // Pruned by a reader (another process) since it was listed: behind every
                // position, and never the newest.
                Err(x) if x.kind() == std::io::ErrorKind::NotFound => continue,
                Err(x) => return Err(io_err("reading", &e.path(), x)),
            };
            // A segment is a file of its own: a directory or a link named as one is refused.
            if !m.file_type().is_file() {
                return Err(not_a_segment(&e.path()));
            }
            out.push(Segment {
                first,
                end,
                path: e.path(),
                bytes: m.len(),
                modified_ms: modified_ms(&m),
            });
        }
        in_order(&self.dir.display().to_string(), out)
    }

    /// Where the log ends: the sequence number its next record will have.
    pub fn head(&self) -> Result<u64> {
        Ok(head_of(&self.segments()?))
    }

    /// Seal `file` into the log as its next segment, numbered from the head on: renamed into
    /// the log (on the same file system), so it is there whole or not at all, and never changed
    /// afterwards. Its records are its non-empty lines, each a JSON object: a file with any other
    /// line is refused and left as it is, as a segment cannot be mended once sealed. `None`, and
    /// the file left as it is, when it holds no record. One writer seals a log at a time: that is
    /// the caller's to keep (nothing here locks), as two would number the same records.
    pub fn seal(&self, file: &Path) -> Result<Option<Segment>> {
        self.seal_bounded(file, MAX_LINE)
    }

    /// [`Log::seal`], its lines bounded at `max_line` bytes (the reader's [`MAX_LINE`]; smaller
    /// in tests).
    fn seal_bounded(&self, file: &Path, max_line: u64) -> Result<Option<Segment>> {
        if self.recover(file)? {
            return Ok(None);
        }
        let records = spool_records_bounded(file, max_line)?;
        if records == 0 {
            return Ok(None);
        }
        let first = self.head()?;
        let end = first + records;
        let path = self.dir.join(segment_name(first, end));
        publish(file, &path)?;
        // Both directories: the segment's new name, and the old one gone (else a crash could
        // leave the records in both; see `already_sealed`).
        sync_dir(&self.dir).map_err(|e| io_err("syncing", &self.dir, e))?;
        if let Some(from) = file.parent().filter(|p| *p != self.dir.as_path()) {
            let from = if from.as_os_str().is_empty() {
                Path::new(".")
            } else {
                from
            };
            sync_dir(from).map_err(|e| io_err("syncing", from, e))?;
        }
        let m = fs::metadata(&path).map_err(|e| io_err("reading", &path, e))?;
        Ok(Some(Segment {
            first,
            end,
            path,
            bytes: m.len(),
            modified_ms: modified_ms(&m),
        }))
    }

    /// Whether `file` (a spool) is the log's newest segment under another name: a seal that
    /// linked it into the log and stopped before it removed the old name. Then the old name is
    /// removed now, and `true`: its records are in the log already. Call it before anything
    /// writes to the spool again (a post would append to the sealed segment). Unix only:
    /// elsewhere a seal is a rename, which leaves no such state.
    pub fn recover(&self, file: &Path) -> Result<bool> {
        if !self.dir.is_dir() {
            return Ok(false);
        }
        let Some(newest) = self.segments()?.pop() else {
            return Ok(false);
        };
        let (Ok(a), Ok(b)) = (fs::metadata(file), fs::metadata(&newest.path)) else {
            return Ok(false);
        };
        if !same_file(&a, &b) {
            return Ok(false);
        }
        // The segment's name durable first: else a power loss could take both names.
        sync_dir(&self.dir).map_err(|e| io_err("syncing", &self.dir, e))?;
        fs::remove_file(file).map_err(|e| io_err("removing", file, e))?;
        if let Some(from) = file.parent().filter(|p| !p.as_os_str().is_empty()) {
            sync_dir(from).map_err(|e| io_err("syncing", from, e))?;
        }
        Ok(true)
    }

    /// [`prune`] this log.
    pub fn prune(
        &self,
        id: &str,
        passed: u64,
        retain_ms: i64,
        now_ms: i64,
    ) -> (Pruned, Result<()>) {
        prune(self, id, passed, retain_ms, now_ms)
    }
}

impl LogStore for Log {
    fn location(&self) -> String {
        self.dir.display().to_string()
    }

    fn id(&self) -> Result<Option<String>> {
        Log::id(self)
    }

    fn segments(&self) -> Result<Vec<Segment>> {
        Log::segments(self)
    }

    fn pin(&self) -> Result<Box<dyn PinnedLog>> {
        Ok(Box::new(DirHandle::open(&self.dir)?))
    }

    fn delete(&self, segment: &Segment) -> Result<bool> {
        match fs::remove_file(&segment.path) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(io_err("pruning", &segment.path, e)),
        }
    }

    fn settle(&self) -> Result<()> {
        sync_dir(&self.dir).map_err(|e| io_err("syncing", &self.dir, e))
    }
}

/// Delete the segments of the log in `store` whose records are all before `passed` (a table's
/// position: the next record it reads) and whose newest record is at least `retain_ms` old at
/// `now_ms`, its time before `now_ms`: one whose time is `now_ms` or after is never old, even
/// with `retain_ms` 0. A segment's time is the one its store reports, not when it was sealed:
/// on a disk, one sealed and pruned in the same millisecond is kept; on S3, whose times are to
/// the second, one sealed after `now_ms` can read as before it. So a caller that must keep
/// what a reader opened since reads is to bound `passed` by the head it read first, not by the
/// times. The newest segment is kept whatever its age: it carries the head. `id` is the log
/// the position is in: the log's id is read again before each deletion, and a log made again
/// at its place stops the prune. What was deleted, and what stopped the prune if anything did:
/// segments deleted before a failure are counted (and their removal settled) all the same, so
/// a log pruned in part is never said untouched. Not closed: the check and the deletion are
/// two calls, and a log made again between them can lose that one segment (with `retain` past,
/// and only if it numbers that far). Closing it needs one lock shared by the log's writer and
/// its pruners, which this does not take.
pub fn prune(
    store: &dyn LogStore,
    id: &str,
    passed: u64,
    retain_ms: i64,
    now_ms: i64,
) -> (Pruned, Result<()>) {
    let segments = match store.segments() {
        Ok(s) => s,
        Err(e) => return (Pruned::default(), Err(e)),
    };
    let newest = segments.last().map(|s| s.first);
    let mut out = Pruned::default();
    let mut failed = None;
    for s in &segments {
        // Its time before `now_ms`, never at it: a segment sealed since `now_ms` was taken, as
        // its time reads, is not old, even with `retain` 0. A store's time may read before the
        // seal (to the second on S3), so it is a caller's head that keeps a reader's segments.
        let old = s
            .modified_ms
            .is_some_and(|m| m < now_ms && now_ms.saturating_sub(m) >= retain_ms);
        if s.end <= passed && Some(s.first) != newest && old {
            match store.id() {
                Ok(Some(now)) if now == id => {}
                Ok(_) => {
                    failed = Some(err(format!(
                        "the log at {} is no longer the one the table read (it was made again \
                         at its place): its position is not this log's to prune by",
                        store.location()
                    )));
                    break;
                }
                Err(e) => {
                    failed = Some(e);
                    break;
                }
            }
            match store.delete(s) {
                Ok(true) => {
                    out.segments += 1;
                    out.bytes += s.bytes;
                }
                // Another pruner's since the listing: gone, as wanted.
                Ok(false) => {}
                Err(e) => {
                    failed = Some(e);
                    break;
                }
            }
        }
    }
    if out.segments > 0 {
        if let Err(e) = store.settle() {
            failed = failed.or(Some(e));
        }
    }
    (out, failed.map_or(Ok(()), Err))
}

/// The time now, in milliseconds since the epoch.
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// What a run of [`LogSource`] reached. `run` counts the opens: a reader writes its outcome only
/// while it is the latest open's, so an earlier one still draining cannot replace it.
#[derive(Default)]
struct State {
    run: u64,
    outcome: Option<(Option<Position>, Progress)>,
}

/// `source.log`: the log's records from the table's position, in order.
pub struct LogSource {
    store: Arc<dyn LogStore>,
    id: String,
    state: Arc<Mutex<State>>,
    /// A table with no position starts at the log's head (`LogSourceSpec::from_head`).
    from_head: bool,
}

impl LogSource {
    pub fn new(spec: &LogSourceSpec) -> Result<LogSource> {
        spec.validate()?;
        let log = Log::at(&spec.path);
        if !log.dir().is_dir() {
            return Err(err(format!(
                "there is no log at {} (`source.log.path`)",
                log.dir().display()
            )));
        }
        Ok(LogSource::on(Arc::new(log))?.from_head(spec.from_head))
    }

    /// `source.log` over the log in `store` (a directory, or a prefix in an object store).
    pub fn on(store: Arc<dyn LogStore>) -> Result<LogSource> {
        // A place with no id is no log: its position could be any place's.
        let id = store.id()?.ok_or_else(|| {
            err(format!(
                "{} is not a log: it holds no {LOG_FILE} (a connector made with `log: true` \
                 writes one when it is made)",
                store.location()
            ))
        })?;
        Ok(LogSource {
            store,
            id,
            state: Arc::new(Mutex::new(State::default())),
            from_head: false,
        })
    }

    /// Whether a table with no position starts at the log's head rather than its first record
    /// (a rebuild's, which reads only what comes after its seed began).
    pub fn from_head(mut self, yes: bool) -> LogSource {
        self.from_head = yes;
        self
    }

    /// Where the log read is.
    pub fn store(&self) -> &dyn LogStore {
        self.store.as_ref()
    }
}

/// The sequence number a recorded position is at.
fn position_seq(p: &Position) -> Result<u64> {
    match p {
        Position::At(v) => v.as_u64().ok_or_else(|| {
            err(format!(
                "the table's log position is not a record's sequence number: {v}"
            ))
        }),
        Position::Inside(..) => Err(err(
            "the table's log position is a cursor's, not a record's sequence number",
        )),
    }
}

impl Source for LogSource {
    fn kind(&self) -> &'static str {
        "log"
    }

    fn identity(&self) -> String {
        format!("log {}", self.id)
    }

    fn open(
        &mut self,
        start: Option<Position>,
        bounds: Bounds,
    ) -> Result<Box<dyn Iterator<Item = Result<Value>> + Send>> {
        let from = start.as_ref().map(position_seq).transpose()?;
        // The run reads one log, pinned from here: the one at its place now, whose id (read in
        // it) is this source's, as a log made again there since is another log. Its segments
        // are listed and opened in it (on a disk, the directory held open), so another log put
        // at the path meanwhile, even one taken away again, is never listed or read: its head
        // is never taken for this log's.
        let dir = self.store.location();
        let pinned = self.store.pin()?;
        let id = pinned.id()?;
        if id.as_deref() != Some(self.id.as_str()) {
            return Err(err(format!(
                "the log at {dir} was made again after this source was opened (its id was {}, \
                 and is {}): open it again",
                self.id,
                id.as_deref().unwrap_or("gone")
            )));
        }
        // The pinned log's own: each pin's listing is checked to be (`PinnedLog::segments`).
        let segments = pinned.segments()?;
        let head = head_of(&segments);
        let begins = segments.first().map_or(0, |s| s.first);
        let next = match from {
            Some(n) => n,
            // A rebuild's: from the head, its seed reading the database from now on.
            None if self.from_head => head,
            // A table that has read nothing reads from record 0: one pruned already was never
            // this table's.
            None if begins > 0 => {
                return Err(ShapeError::PositionLost(format!(
                    "the log at {dir} begins at record {begins}: records 0 to {} were pruned \
                     before this table read them. Read it into a table with its position, or \
                     make the log again",
                    begins - 1
                )))
            }
            None => 0,
        };
        match unheld_from(&segments, next) {
            Some(Unheld::PastEnd { head }) => {
                return Err(ShapeError::PositionLost(format!(
                    "the table's position, record {next}, is past the end of the log at {dir} \
                     (record {head}): records the table read are no longer in it. Read it into a \
                     new table"
                )))
            }
            Some(Unheld::Missing { from, to }) => {
                return Err(ShapeError::PositionLost(format!(
                    "records {from} to {to} are missing from the log at {dir} (a segment \
                     deleted or lost): the table's position is {next}, and reading on would \
                     skip them"
                )))
            }
            None => {}
        }
        // From the segment that holds `next`, each beginning where the one before it ends.
        let wanted: VecDeque<Segment> = segments.into_iter().filter(|s| s.end > next).collect();
        let run = {
            let mut st = self.state.lock().expect("log state");
            st.run += 1;
            st.outcome = None;
            st.run
        };
        Ok(Box::new(Reader {
            run,
            store: self.store.clone(),
            pinned,
            id: self.id.clone(),
            segments: wanted,
            current: None,
            next,
            head,
            max_records: bounds.max_records,
            max_segments: bounds.max_pages,
            deadline: bounds.max_wait.map(|w| Instant::now() + w),
            taken: 0,
            opened: 0,
            state: self.state.clone(),
            done: false,
        }))
    }

    fn outcome(&self) -> Option<(Option<Position>, Progress)> {
        self.state.lock().expect("log state").outcome.clone()
    }

    fn head(&self) -> Result<Option<Head>> {
        // The head of this source's log, listed through a pin as a run's segments are: one made
        // again at the place since is not taken for it.
        let pinned = self.store.pin()?;
        if pinned.id()?.as_deref() != Some(self.id.as_str()) {
            return Err(err(format!(
                "the log at {} was made again after this source was opened: its head is another \
                 log's",
                self.store.location()
            )));
        }
        let segments = pinned.segments()?;
        let head = head_of(&segments);
        // Against where the run reached: nothing before it has run.
        let reached = match self.outcome() {
            Some((Some(p), _)) => position_seq(&p)?,
            Some((None, _)) => 0,
            None => return Ok(None),
        };
        Ok(Some(Head {
            position: Position::At(json!(head)),
            waiting: head.saturating_sub(reached),
            // A segment knows when its newest record arrived, not its oldest.
            oldest_waiting_ms: None,
            newest_ms: segments.last().and_then(|s| s.modified_ms),
            // Nothing lets a record go before the table has read it: a prune keeps it.
            retention_ms: None,
        }))
    }
}

/// A failed read of `segment`: one gone part way (an object store's next range not found, its
/// segment deleted since it was opened) is a lost position, as one gone at its opening is; any
/// other error is the read's.
fn read_err(segment: &Segment, e: std::io::Error) -> ShapeError {
    if e.kind() == std::io::ErrorKind::NotFound {
        ShapeError::PositionLost(format!(
            "segment {} was deleted while the run read it: records {} to {} are no longer there",
            segment.path.display(),
            segment.first,
            segment.end - 1
        ))
    } else {
        io_err("reading", &segment.path, e)
    }
}

/// The segment being read: its lines, and the sequence number of the next one.
struct Open {
    segment: Segment,
    reader: BufReader<Box<dyn std::io::Read + Send>>,
    /// The line just read, its end included: lines before the position are skipped as bytes,
    /// never decoded or parsed.
    buf: Vec<u8>,
    seq: u64,
    line: u64,
}

impl Open {
    /// Read the next line into `buf`: `false` at the segment's end.
    fn next_line(&mut self) -> std::io::Result<bool> {
        self.buf.clear();
        // A line is a record, no longer than the largest a run reads: a segment with a longer
        // one is damaged, and is not held in memory whole to find its end.
        let n =
            std::io::Read::take(&mut self.reader, MAX_LINE + 1).read_until(b'\n', &mut self.buf)?;
        if n as u64 > MAX_LINE {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "line {} is longer than a record may be ({} MiB): the segment is damaged",
                    self.line + 1,
                    MAX_LINE >> 20
                ),
            ));
        }
        if n > 0 {
            self.line += 1;
        }
        Ok(n > 0)
    }

    fn blank(&self) -> bool {
        self.buf.iter().all(u8::is_ascii_whitespace)
    }

    fn too_long(&self) -> ShapeError {
        err(format!(
            "segment {} is damaged: it holds more records than its name says ({} to {})",
            self.segment.path.display(),
            self.segment.first,
            self.segment.end - 1
        ))
    }
}

struct Reader {
    /// Which open this reader is (`State::run`).
    run: u64,
    /// The log read, and its id when the run began: one made again at its place meanwhile
    /// fails the run rather than hand on its records under this log's id.
    store: Arc<dyn LogStore>,
    /// The log as the run began on it: its segments are opened in it.
    pinned: Box<dyn PinnedLog>,
    id: String,
    segments: VecDeque<Segment>,
    current: Option<Open>,
    /// The sequence number of the next record to land.
    next: u64,
    head: u64,
    max_records: Option<u64>,
    max_segments: Option<u64>,
    deadline: Option<Instant>,
    taken: u64,
    opened: u64,
    state: Arc<Mutex<State>>,
    done: bool,
}

impl Reader {
    /// End the run: its position and progress, once the log is still the one it began on.
    /// `Some` when it is not (the run fails).
    fn finish(&mut self, bounded: bool) -> Option<Result<Value>> {
        match self.store.id() {
            Ok(Some(id)) if id == self.id => {}
            Ok(found) => {
                let e = err(format!(
                    "the log at {} was made again while the run read it (its id was {}, and is \
                     {}): what was read cannot be told apart, and is not committed",
                    self.store.location(),
                    self.id,
                    found.as_deref().unwrap_or("gone")
                ));
                return self.fail(e);
            }
            Err(e) => return self.fail(e),
        }
        self.done = true;
        // Always a position, record 0 on a new table's run over an empty log: committed with
        // the log's id, so the table is this log's from its first run.
        let position = Some(Position::At(json!(self.next)));
        let progress = Progress {
            new: self.taken,
            bounded,
            ..Progress::default()
        };
        let mut st = self.state.lock().expect("log state");
        if st.run == self.run {
            st.outcome = Some((position, progress));
        }
        None
    }

    /// The open segment read to its end: any record past what its name says is damage.
    fn check_rest(&mut self) -> Option<Result<Value>> {
        let open = self.current.as_mut()?;
        if open.seq < open.segment.end {
            return None; // stopped inside it: the rest is the next run's
        }
        loop {
            match open.next_line() {
                Ok(false) => return None,
                Ok(true) if open.blank() => {}
                Ok(true) => {
                    let e = open.too_long();
                    return self.fail(e);
                }
                Err(e) => {
                    let e = read_err(&open.segment, e);
                    return self.fail(e);
                }
            }
        }
    }

    fn fail(&mut self, e: ShapeError) -> Option<Result<Value>> {
        self.done = true;
        Some(Err(e))
    }

    /// Stopped at a bound, with records left. A run lands a record before its time is up:
    /// else one that starts deep in a segment could spend its time on the lines before its
    /// position, every run, and never move.
    fn at_bound(&self) -> bool {
        self.max_records.is_some_and(|m| self.taken >= m)
            || (self.taken > 0 && self.deadline.is_some_and(|d| Instant::now() >= d))
    }
}

impl Iterator for Reader {
    type Item = Result<Value>;

    fn next(&mut self) -> Option<Result<Value>> {
        if self.done {
            return None;
        }
        loop {
            if self.next >= self.head {
                // The newest segment read to its last record: a line past what its name says
                // is damage, as it is in any other segment.
                if let Some(failed) = self.check_rest() {
                    return Some(failed);
                }
                return self.finish(false);
            }
            if self.at_bound() {
                // Stopped at the end of a segment: it is checked whole before the position
                // passes it, as the next run starts past it.
                if let Some(failed) = self.check_rest() {
                    return Some(failed);
                }
                return self.finish(true);
            }
            if self.current.is_none() {
                if self.max_segments.is_some_and(|m| self.opened >= m) {
                    return self.finish(true);
                }
                let Some(segment) = self.segments.pop_front() else {
                    return self.finish(false);
                };
                let f = match self.pinned.open(&segment) {
                    Ok(f) => f,
                    Err(e) => {
                        let e = if e.kind() == std::io::ErrorKind::NotFound {
                            ShapeError::PositionLost(format!(
                                "segment {} was deleted while the run read the log: records \
                                 {} to {} are no longer there",
                                segment.path.display(),
                                segment.first,
                                segment.end - 1
                            ))
                        } else {
                            io_err("opening", &segment.path, e)
                        };
                        return self.fail(e);
                    }
                };
                self.opened += 1;
                self.current = Some(Open {
                    seq: segment.first,
                    segment,
                    reader: BufReader::new(f),
                    buf: Vec::new(),
                    line: 0,
                });
            }
            let open = self.current.as_mut().expect("a segment is open");
            match open.next_line() {
                Ok(false) => {
                    // A segment holds the records its name says, no fewer.
                    if open.seq != open.segment.end {
                        let e = err(format!(
                            "segment {} is damaged: its name says records {} to {}, and it \
                             holds {} lines of them",
                            open.segment.path.display(),
                            open.segment.first,
                            open.segment.end - 1,
                            open.seq - open.segment.first
                        ));
                        return self.fail(e);
                    }
                    self.current = None;
                    continue;
                }
                Err(e) => {
                    let e = read_err(&open.segment, e);
                    return self.fail(e);
                }
                Ok(true) => {}
            }
            if open.blank() {
                continue;
            }
            let seq = open.seq;
            open.seq += 1;
            if seq >= open.segment.end {
                let e = open.too_long();
                return self.fail(e);
            }
            if seq < self.next {
                continue; // read by an earlier run: skipped as bytes
            }
            let record = match serde_json::from_slice::<Value>(&open.buf) {
                Ok(v @ Value::Object(_)) => v,
                _ => {
                    let e = err(format!(
                        "segment {} line {} (record {seq}) is not a JSON object",
                        open.segment.path.display(),
                        open.line
                    ));
                    return self.fail(e);
                }
            };
            self.next = seq + 1;
            self.taken += 1;
            return Some(Ok(record));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn tmp(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("ss-log-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        fs::create_dir_all(&d).unwrap();
        d
    }

    /// Seal `n` records, numbered from `v`, into the log through a spool file.
    fn seal(log: &Log, v: u64, n: u64) -> Segment {
        let spool = log.dir().join("spool.tmp");
        let text: String = (v..v + n).map(|i| format!("{{\"v\":{i}}}\n")).collect();
        fs::write(&spool, text).unwrap();
        log.seal(&spool).unwrap().unwrap()
    }

    fn read(src: &mut LogSource, start: Option<u64>, bounds: Bounds) -> Result<(Vec<u64>, u64)> {
        let recs: Vec<Value> = src
            .open(start.map(|s| Position::At(json!(s))), bounds)?
            .collect::<Result<_>>()?;
        let (p, _) = src.outcome().unwrap();
        let next = p.map_or(0, |p| position_seq(&p).unwrap());
        Ok((
            recs.iter().map(|r| r["v"].as_u64().unwrap()).collect(),
            next,
        ))
    }

    fn source(dir: &Path) -> LogSource {
        LogSource::new(&LogSourceSpec {
            path: dir.display().to_string(),
            ..Default::default()
        })
        .unwrap()
    }

    /// What a log does not hold from a record on: a gap after it, or a record past its end. Its
    /// end, and a record where a later segment begins, are held.
    #[test]
    fn what_a_log_does_not_hold_from_a_record_on() {
        let seg = |first: u64, end: u64| Segment {
            first,
            end,
            path: PathBuf::from(segment_name(first, end)),
            bytes: 0,
            modified_ms: None,
        };
        let gap = [seg(0, 3), seg(6, 9)];
        assert_eq!(
            unheld_from(&gap, 4),
            Some(Unheld::Missing { from: 4, to: 5 })
        );
        assert_eq!(
            unheld_from(&gap, 0),
            Some(Unheld::Missing { from: 3, to: 5 })
        );
        assert_eq!(unheld_from(&gap, 6), None);
        assert_eq!(unheld_from(&gap, 9), None, "at its end");
        let whole = [seg(0, 9)];
        assert_eq!(unheld_from(&whole, 10), Some(Unheld::PastEnd { head: 9 }));
        // Its start pruned: a record before it is missing.
        let pruned = [seg(2, 5), seg(5, 8)];
        assert_eq!(
            unheld_from(&pruned, 0),
            Some(Unheld::Missing { from: 0, to: 1 })
        );
        assert_eq!(unheld_from(&pruned, 3), None);
        assert_eq!(unheld_from(&[], 0), None, "an empty log, from its start");
        assert_eq!(unheld_from(&[], 1), Some(Unheld::PastEnd { head: 0 }));
    }

    /// A pinned log lists its own segments, whatever is put at its path meanwhile: with another
    /// log there (and taken away again, A then B then A), the listing through the pin is still
    /// the pinned log's, and its head is never the other's.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn a_pinned_log_lists_its_own_segments_whatever_is_put_at_its_path() {
        let d = tmp("pinned-list");
        let (path, aside) = (d.join("log"), d.join("aside"));
        let a = Log::create(&path).unwrap();
        seal(&a, 0, 2);
        seal(&a, 2, 3);
        let pinned = LogStore::pin(&a).unwrap();
        let ends = |p: &dyn PinnedLog| {
            p.segments()
                .unwrap()
                .iter()
                .map(|s| (s.first, s.end))
                .collect::<Vec<_>>()
        };
        assert_eq!(ends(&*pinned), [(0, 2), (2, 5)]);

        // B at the path: one segment, a lower head, another id.
        fs::rename(&path, &aside).unwrap();
        let b = Log::create(&path).unwrap();
        seal(&b, 0, 1);
        assert_eq!(b.head().unwrap(), 1);
        assert_eq!(ends(&*pinned), [(0, 2), (2, 5)], "listed in the log held");
        assert_eq!(head_of(&pinned.segments().unwrap()), 5);
        assert_ne!(pinned.id().unwrap(), b.id().unwrap());
        assert!(!pinned.still_there().unwrap());
        // A back at its path: the pin is there again, and listed the same.
        fs::rename(&path, d.join("b")).unwrap();
        fs::rename(&aside, &path).unwrap();
        assert!(pinned.still_there().unwrap());
        assert_eq!(ends(&*pinned), [(0, 2), (2, 5)]);

        // The listing reads each segment's size in the log held.
        let sizes: Vec<u64> = pinned.segments().unwrap().iter().map(|s| s.bytes).collect();
        let by_path: Vec<u64> = a.segments().unwrap().iter().map(|s| s.bytes).collect();
        assert_eq!(sizes, by_path);
        fs::remove_dir_all(&d).ok();
    }

    /// A rebuild's table, with no position, starts at the head: none of what the log held then
    /// (pruned at its start or not), and everything sealed after. A position recorded is read
    /// from as ever.
    #[test]
    fn a_table_with_no_position_starts_at_the_head_when_it_is_a_rebuilds() {
        let d = tmp("from-head");
        let log = Log::create(&d).unwrap();
        seal(&log, 0, 3);
        seal(&log, 3, 2);
        // Its start pruned: a table with no position would be refused.
        fs::remove_file(d.join(segment_name(0, 3))).unwrap();
        let mut rebuild = LogSource::new(&LogSourceSpec {
            path: d.display().to_string(),
            from_head: true,
            ..Default::default()
        })
        .unwrap();
        assert_eq!(
            read(&mut rebuild, None, Bounds::default()).unwrap(),
            (vec![], 5)
        );
        seal(&log, 5, 2);
        assert_eq!(
            read(&mut rebuild, Some(5), Bounds::default()).unwrap(),
            (vec![5, 6], 7)
        );
        assert!(read(&mut source(&d), None, Bounds::default()).is_err());
        fs::remove_dir_all(&d).ok();
    }

    #[test]
    fn a_segment_name_is_its_records_and_nothing_else_is_one() {
        assert_eq!(
            segment_name(0, 250),
            "00000000000000000000-00000000000000000250.jsonl"
        );
        assert_eq!(
            parse_segment_name("00000000000000000000-00000000000000000250.jsonl"),
            Some((0, 250))
        );
        for not in [
            "spool.jsonl",
            "log.json",
            "0-250.jsonl",
            "00000000000000000250-00000000000000000250.jsonl",
            "00000000000000000000-00000000000000000250.jsonl.tmp",
            "0000000000000000000a-00000000000000000250.jsonl",
        ] {
            assert_eq!(parse_segment_name(not), None, "{not}");
        }
    }

    #[test]
    fn sealed_segments_number_on_from_the_head_and_read_from_the_position() {
        let d = tmp("read");
        let log = Log::create(&d).unwrap();
        let id = log.id().unwrap().unwrap();
        assert_eq!(
            Log::create(&d).unwrap().id().unwrap().unwrap(),
            id,
            "made once"
        );
        assert_eq!(log.head().unwrap(), 0);
        assert_eq!(seal(&log, 0, 3).first, 0);
        assert_eq!(seal(&log, 3, 2).first, 3);
        // An empty spool seals nothing, and is left where it is.
        let empty = d.join("empty.tmp");
        fs::write(&empty, "\n\n").unwrap();
        assert_eq!(log.seal(&empty).unwrap(), None);
        assert!(empty.exists());
        assert_eq!(log.head().unwrap(), 5);
        let mut src = source(&d);
        assert_eq!(src.identity(), format!("log {id}"));
        assert_eq!(
            read(&mut src, None, Bounds::default()).unwrap(),
            (vec![0, 1, 2, 3, 4], 5)
        );
        // From inside a segment, and bounded.
        let two = Bounds {
            max_records: Some(2),
            ..Bounds::default()
        };
        assert_eq!(
            read(&mut src, Some(1), two.clone()).unwrap(),
            (vec![1, 2], 3)
        );
        assert!(src.outcome().unwrap().1.bounded);
        assert_eq!(read(&mut src, Some(3), two).unwrap(), (vec![3, 4], 5));
        assert!(!src.outcome().unwrap().1.bounded, "it reached the head");
        // At the head: nothing, and the position stays.
        assert_eq!(
            read(&mut src, Some(5), Bounds::default()).unwrap(),
            (vec![], 5)
        );
        let head = src.head().unwrap().unwrap();
        assert_eq!((head.position, head.waiting), (Position::At(json!(5)), 0));
        seal(&log, 5, 4);
        assert_eq!(src.head().unwrap().unwrap().waiting, 4);
        // An empty log, read by a new table: no position to record.
        let e = tmp("empty-log");
        Log::create(&e).unwrap();
        let mut empty = source(&e);
        let recs: Vec<Value> = empty
            .open(None, Bounds::default())
            .unwrap()
            .collect::<Result<_>>()
            .unwrap();
        assert!(recs.is_empty());
        assert_eq!(empty.outcome().unwrap().0, Some(Position::At(json!(0))));
        fs::remove_dir_all(&d).ok();
        fs::remove_dir_all(&e).ok();
    }

    #[test]
    fn a_missing_segment_or_a_position_past_the_head_fails_the_run() {
        let d = tmp("gap");
        let log = Log::create(&d).unwrap();
        seal(&log, 0, 3);
        let middle = seal(&log, 3, 3);
        seal(&log, 6, 3);
        fs::remove_file(&middle.path).unwrap();
        let mut src = source(&d);
        let e = read(&mut src, Some(2), Bounds::default())
            .unwrap_err()
            .to_string();
        assert!(e.contains("records 3 to 5 are missing"), "{e}");
        // Past the gap, the rest reads.
        assert_eq!(
            read(&mut src, Some(6), Bounds::default()).unwrap(),
            (vec![6, 7, 8], 9)
        );
        let e = read(&mut src, Some(10), Bounds::default())
            .unwrap_err()
            .to_string();
        assert!(e.contains("past the end"), "{e}");
        // A new table, where the log's beginning was pruned.
        fs::remove_file(d.join(segment_name(0, 3))).unwrap();
        let e = read(&mut src, None, Bounds::default())
            .unwrap_err()
            .to_string();
        assert!(e.contains("begins at record 6"), "{e}");
        fs::remove_dir_all(&d).ok();
    }

    #[test]
    fn a_damaged_segment_fails_the_run() {
        let d = tmp("damaged");
        let log = Log::create(&d).unwrap();
        let s = seal(&log, 0, 3);
        // Fewer lines than its name says.
        fs::write(&s.path, "{\"v\":0}\n{\"v\":1}\n").unwrap();
        let mut src = source(&d);
        let e = read(&mut src, None, Bounds::default())
            .unwrap_err()
            .to_string();
        assert!(e.contains("is damaged"), "{e}");
        // A line that is not an object.
        fs::write(&s.path, "{\"v\":0}\nnot json\n{\"v\":2}\n").unwrap();
        let e = read(&mut src, None, Bounds::default())
            .unwrap_err()
            .to_string();
        assert!(e.contains("line 2 (record 1) is not a JSON object"), "{e}");
        // The newest segment with a line more than its name says, read to the end.
        fs::write(&s.path, "{\"v\":0}\n{\"v\":1}\n{\"v\":2}\n{\"v\":3}\n").unwrap();
        let e = read(&mut src, None, Bounds::default())
            .unwrap_err()
            .to_string();
        assert!(e.contains("more records than its name says"), "{e}");
        // Stopped by a bound at the end of a segment that holds a record too many.
        fs::write(&s.path, "{\"v\":0}\n{\"v\":1}\n{\"v\":2}\n{\"v\":3}\n").unwrap();
        let next = seal(&log, 3, 1);
        let three = Bounds {
            max_records: Some(3),
            ..Bounds::default()
        };
        let e = read(&mut src, None, three).unwrap_err().to_string();
        assert!(e.contains("more records than its name says"), "{e}");
        fs::remove_file(&next.path).unwrap();
        // Overlapping segments.
        fs::write(&s.path, "{\"v\":0}\n{\"v\":1}\n{\"v\":2}\n").unwrap();
        fs::write(d.join(segment_name(2, 4)), "{}\n{}\n").unwrap();
        let e = read(&mut src, None, Bounds::default())
            .unwrap_err()
            .to_string();
        assert!(e.contains("overlap"), "{e}");
        fs::remove_dir_all(&d).ok();
    }

    /// A segment sealed at the prune's time (`now_ms`, taken before it reads what holds it) is
    /// not old, even with `retain` 0: a reader that opened at the head then reads it.
    #[test]
    fn a_segment_sealed_at_the_prunes_time_is_never_old() {
        let d = tmp("prune-at");
        let log = Log::create(&d).unwrap();
        let id = log.id().unwrap().unwrap();
        for i in 0..3 {
            seal(&log, i * 2, 2);
        }
        let at = log.segments().unwrap()[0].modified_ms.unwrap();
        let (p, r) = log.prune(&id, 6, 0, at);
        r.unwrap();
        assert_eq!(p.segments, 0, "sealed at the prune's time: kept");
        let first: Vec<u64> = log.segments().unwrap().iter().map(|s| s.first).collect();
        assert_eq!(first[0], 0);
        let (p, r) = log.prune(&id, 6, 0, at + 1);
        r.unwrap();
        assert!(p.segments >= 1, "a millisecond on, it is old: {p:?}");
        assert_ne!(log.segments().unwrap()[0].first, 0);
        fs::remove_dir_all(&d).ok();
    }

    #[test]
    fn a_prune_deletes_only_what_the_table_passed_and_is_old_and_never_the_newest() {
        let d = tmp("prune");
        let log = Log::create(&d).unwrap();
        let id = log.id().unwrap().unwrap();
        for i in 0..4 {
            seal(&log, i * 2, 2);
        }
        let now = now_ms();
        // Nothing is old enough.
        let (p, r) = log.prune(&id, 8, 60_000, now);
        r.unwrap();
        assert_eq!(p, Pruned::default());
        // Old enough: only those wholly before the position (4), so segments 0 and 2.
        let later = now + 120_000;
        let (p, r) = log.prune(&id, 5, 60_000, later);
        r.unwrap();
        assert_eq!(p.segments, 2);
        let left: Vec<u64> = log.segments().unwrap().iter().map(|s| s.first).collect();
        assert_eq!(left, vec![4, 6]);
        // Everything passed: the newest stays, and with it the head.
        log.prune(&id, 8, 0, later).1.unwrap();
        let left: Vec<u64> = log.segments().unwrap().iter().map(|s| s.first).collect();
        assert_eq!(left, vec![6]);
        assert_eq!(log.head().unwrap(), 8);
        assert_eq!(seal(&log, 8, 1).first, 8, "numbered on from the head");
        // The table reads on from its position.
        let mut src = source(&d);
        assert_eq!(
            read(&mut src, Some(8), Bounds::default()).unwrap(),
            (vec![8], 9)
        );
        fs::remove_dir_all(&d).ok();
    }

    /// A segment is a regular file: a link or a directory named as one is refused by both the
    /// pinned listing and the listing by path, at the log's end as anywhere (left out there, the
    /// log would seem to end before it).
    #[cfg(unix)]
    #[test]
    fn a_link_or_a_directory_named_as_a_segment_is_refused() {
        let d = tmp("not-segments");
        let log = Log::create(&d).unwrap();
        let s = seal(&log, 0, 2);
        let elsewhere = tmp("not-segments-elsewhere");
        fs::create_dir_all(&elsewhere).unwrap();
        let target = elsewhere.join("records.jsonl");
        fs::copy(&s.path, &target).unwrap();
        let refused = |log: &Log| {
            for e in [
                log.segments().unwrap_err(),
                LogStore::pin(log).unwrap().segments().unwrap_err(),
                log.head().unwrap_err(),
            ] {
                assert!(e.to_string().contains("is not a regular file"), "{e}");
            }
        };
        // A link at the log's end, in place of the segment after its first: refused, not taken
        // for a log that ends at record 2.
        let link = log.dir().join(segment_name(2, 4));
        std::os::unix::fs::symlink(&target, &link).unwrap();
        refused(&log);
        fs::remove_file(&link).unwrap();
        // A directory, likewise.
        fs::create_dir(&link).unwrap();
        refused(&log);
        fs::remove_dir(&link).unwrap();
        assert_eq!(log.head().unwrap(), 2);
        fs::remove_dir_all(&d).ok();
        fs::remove_dir_all(&elsewhere).ok();
    }

    #[test]
    fn a_prune_is_bound_to_its_log_and_a_time_before_1970_is_still_an_age() {
        let d = tmp("prune-bound");
        let log = Log::create(&d).unwrap();
        let id = log.id().unwrap().unwrap();
        for i in 0..3 {
            seal(&log, i * 2, 2);
        }
        let later = now_ms() + 120_000;
        // Another log's id: nothing is deleted, and it says why.
        let (p, stopped) = log.prune("another", 6, 0, later);
        assert_eq!(p, Pruned::default());
        let e = stopped.unwrap_err().to_string();
        assert!(e.contains("no longer the one the table read"), "{e}");
        assert_eq!(log.segments().unwrap().len(), 3);
        let (p, stopped) = log.prune(&id, 6, 0, later);
        stopped.unwrap();
        assert_eq!(p.segments, 2);
        // A segment whose time is before the epoch is as old as it is, and is pruned.
        let s = seal(&log, 6, 1);
        let first = log.segments().unwrap()[0].clone();
        fs::File::options()
            .write(true)
            .open(&first.path)
            .unwrap()
            .set_modified(UNIX_EPOCH - Duration::from_secs(86_400))
            .unwrap();
        assert_eq!(log.segments().unwrap()[0].modified_ms, Some(-86_400_000));
        // The pinned listing reads the same times, a fraction of a second before 1970 included.
        fs::File::options()
            .write(true)
            .open(&log.segments().unwrap()[1].path)
            .unwrap()
            .set_modified(UNIX_EPOCH - Duration::from_millis(1_500))
            .unwrap();
        let times = |s: Vec<Segment>| s.iter().map(|s| s.modified_ms).collect::<Vec<_>>();
        assert_eq!(
            times(LogStore::pin(&log).unwrap().segments().unwrap()),
            times(log.segments().unwrap())
        );
        assert_eq!(
            times(log.segments().unwrap()),
            vec![Some(-86_400_000), Some(-1_500)]
        );
        let (p, stopped) = log.prune(&id, s.end, 0, now_ms());
        stopped.unwrap();
        assert_eq!(p.segments, 1);
        fs::remove_dir_all(&d).ok();
    }

    #[test]
    fn a_run_stopped_at_a_segments_last_record_checks_the_rest_of_it() {
        let d = tmp("bound-tail");
        Log::create(&d).unwrap();
        // Two records in a segment named for one, and a segment after it.
        fs::write(d.join(segment_name(0, 1)), "{\"v\":0}\n{\"v\":9}\n").unwrap();
        fs::write(d.join(segment_name(1, 2)), "{\"v\":1}\n").unwrap();
        let mut src = source(&d);
        let one = || Bounds {
            max_records: Some(1),
            ..Bounds::default()
        };
        let e = read(&mut src, None, one()).unwrap_err().to_string();
        assert!(e.contains("more records than its name says"), "{e}");
        // Blank lines after its last record are no record.
        fs::write(d.join(segment_name(0, 1)), "{\"v\":0}\n\n  \n").unwrap();
        assert_eq!(read(&mut src, None, one()).unwrap(), (vec![0], 1));
        fs::remove_dir_all(&d).ok();
    }

    #[test]
    fn a_spool_with_a_torn_line_is_never_sealed_and_a_directory_without_an_id_is_no_log() {
        let d = tmp("torn");
        let log = Log::create(&d).unwrap();
        seal(&log, 0, 2);
        // A write cut short at its end, then another post appended onto it.
        let spool = d.join("spool.tmp");
        fs::write(&spool, "{\"v\":2}\n{\"v\":{\"v\":3}\n").unwrap();
        let e = log.seal(&spool).unwrap_err().to_string();
        assert!(e.contains("line 2 is not a JSON object"), "{e}");
        assert!(spool.exists(), "left as it was");
        assert_eq!(log.head().unwrap(), 2, "nothing of it sealed");
        fs::write(&spool, "{\"v\":2}\n{\"v\":").unwrap();
        assert!(log.seal(&spool).is_err());
        // No log.json: not a log, whatever segments it holds.
        let other = tmp("no-id");
        fs::write(other.join(segment_name(0, 1)), "{}\n").unwrap();
        let e = LogSource::new(&LogSourceSpec {
            path: other.display().to_string(),
            ..Default::default()
        })
        .err()
        .unwrap()
        .to_string();
        assert!(e.contains("is not a log"), "{e}");
        fs::remove_dir_all(&d).ok();
        fs::remove_dir_all(&other).ok();
    }

    /// A log made where several directories are missing makes them all, and keeps its id when
    /// it is made again.
    #[test]
    fn a_log_is_made_under_directories_it_makes_and_keeps_its_id() {
        let d = tmp("nested");
        let at = d.join("a/b/log");
        let id = Log::create(&at).unwrap().id().unwrap().unwrap();
        assert_eq!(Log::create(&at).unwrap().id().unwrap(), Some(id));
        fs::remove_dir_all(&d).ok();
    }

    /// The directories a path's entries are in, nearest first: to `.` for a relative path, to
    /// the root for an absolute one.
    #[test]
    fn a_path_is_made_of_the_entries_of_each_directory_above_it() {
        let p = |s: &str| PathBuf::from(s);
        assert_eq!(
            parents_of(Path::new("a/b/log")),
            vec![p("a/b"), p("a"), p(".")]
        );
        assert_eq!(parents_of(Path::new("log")), vec![p(".")]);
        assert_eq!(parents_of(Path::new("/x/log")), vec![p("/x"), p("/")]);
    }

    /// A seal measures each line as the reader reads it back: its bytes, its end included
    /// (`\r\n` both), before a blank one is skipped. A longer one is refused and the spool
    /// left as it was.
    #[test]
    fn a_seal_refuses_a_line_the_reader_could_not_read_back() {
        let d = tmp("seal-bound");
        let log = Log::create(&d).unwrap();
        let spool = d.with_extension("spool");
        // Ten bytes with its `\r\n`: within a bound of ten.
        fs::write(&spool, "{\"a\":12}\r\n").unwrap();
        assert_eq!(log.seal_bounded(&spool, 10).unwrap().unwrap().end, 1);
        for text in ["{\"ab\":12}\r\n", "           \n", "{\"abc\":12}"] {
            fs::write(&spool, text).unwrap();
            let e = log.seal_bounded(&spool, 9).unwrap_err().to_string();
            assert!(
                e.contains("line 1 is longer than a record may be"),
                "{text:?}: {e}"
            );
            assert_eq!(fs::read_to_string(&spool).unwrap(), text, "left as it was");
        }
        assert_eq!(log.head().unwrap(), 1, "nothing more sealed");
        fs::remove_file(&spool).ok();
        fs::remove_dir_all(&d).ok();
    }

    #[test]
    fn a_seal_never_replaces_a_segment_and_finishes_one_cut_short() {
        let d = tmp("publish");
        let log = Log::create(&d).unwrap();
        let s = seal(&log, 0, 2);
        // Another writer's segment at the name: refused, and it is left as it was.
        let spool = d.join("spool.tmp");
        fs::write(&spool, "{\"v\":9}\n{\"v\":9}\n").unwrap();
        let e = publish(&spool, &s.path).unwrap_err().to_string();
        assert!(e.contains("is there already"), "{e}");
        assert!(fs::read_to_string(&s.path).unwrap().contains("\"v\":0"));
        assert!(spool.exists());
        #[cfg(unix)]
        {
            // A seal linked into the log, stopped before the old name was removed: the next
            // seal removes it, and seals nothing again.
            fs::remove_file(&spool).unwrap();
            let n = seal(&log, 2, 2);
            fs::hard_link(&n.path, &spool).unwrap();
            assert_eq!(log.seal(&spool).unwrap(), None);
            assert!(!spool.exists());
            assert_eq!(log.head().unwrap(), 4, "nothing sealed twice");
        }
        fs::remove_dir_all(&d).ok();
    }

    #[test]
    fn a_run_over_a_log_made_again_meanwhile_fails_and_an_older_run_never_overwrites_a_newer() {
        let d = tmp("remade");
        let log = Log::create(&d).unwrap();
        seal(&log, 0, 2);
        let mut src = source(&d);
        let mut it = src.open(None, Bounds::default()).unwrap();
        assert_eq!(it.next().unwrap().unwrap()["v"], json!(0));
        // The log made again at the path: another id.
        fs::remove_file(d.join(LOG_FILE)).unwrap();
        Log::create(&d).unwrap();
        assert_eq!(it.next().unwrap().unwrap()["v"], json!(1));
        let e = it.next().unwrap().unwrap_err().to_string();
        assert!(e.contains("was made again while the run read it"), "{e}");
        assert!(src.outcome().is_none(), "nothing to commit");
        // Two opens: the first, drained after the second, leaves the second's outcome.
        let d2 = tmp("runs");
        let log2 = Log::create(&d2).unwrap();
        seal(&log2, 0, 3);
        let mut src2 = source(&d2);
        let old = src2.open(None, Bounds::default()).unwrap();
        let newer: Vec<Value> = src2
            .open(Some(Position::At(json!(2))), Bounds::default())
            .unwrap()
            .collect::<Result<_>>()
            .unwrap();
        assert_eq!(newer.len(), 1);
        let _ = old.collect::<Result<Vec<Value>>>().unwrap();
        assert_eq!(src2.outcome().unwrap().1.new, 1, "the newer run's");
        fs::remove_dir_all(&d).ok();
        fs::remove_dir_all(&d2).ok();
    }

    /// A log moved away, another put at its path, and the first put back: the run reads on in
    /// the directory it began in, held open, and never the other log's segments, though they
    /// have the same names. With the other still there at the run's end, it fails.
    #[cfg(unix)]
    #[test]
    fn a_run_reads_the_directory_it_began_in_whatever_is_put_at_its_path() {
        let a = tmp("swap-a");
        let b = tmp("swap-b");
        let aside = a.with_extension("aside");
        let log_a = Log::create(&a).unwrap();
        seal(&log_a, 0, 1);
        seal(&log_a, 1, 1);
        let log_b = Log::create(&b).unwrap();
        seal(&log_b, 100, 1);
        seal(&log_b, 101, 1);
        let mut src = source(&a);
        let mut it = src.open(None, Bounds::default()).unwrap();
        assert_eq!(it.next().unwrap().unwrap()["v"], json!(0));
        // A moved aside and B put at its path, between segments: the next is A's own.
        fs::rename(&a, &aside).unwrap();
        fs::rename(&b, &a).unwrap();
        assert_eq!(it.next().unwrap().unwrap()["v"], json!(1));
        // A put back before the run ends: what it read was A's, and is committed as A's.
        fs::rename(&a, &b).unwrap();
        fs::rename(&aside, &a).unwrap();
        assert!(it.next().is_none());
        assert_eq!(src.outcome().unwrap().0, Some(Position::At(json!(2))));
        // B left at the path at the end: the run fails, as the log there is another.
        let mut it = src.open(None, Bounds::default()).unwrap();
        assert_eq!(it.next().unwrap().unwrap()["v"], json!(0));
        fs::rename(&a, &aside).unwrap();
        fs::rename(&b, &a).unwrap();
        assert_eq!(it.next().unwrap().unwrap()["v"], json!(1));
        let e = it.next().unwrap().unwrap_err().to_string();
        assert!(e.contains("was made again while the run read it"), "{e}");
        assert!(src.outcome().is_none(), "nothing to commit");
        fs::remove_dir_all(&a).ok();
        fs::remove_dir_all(&aside).ok();
        fs::remove_dir_all(&b).ok();
    }

    #[test]
    fn a_spool_killed_before_its_seal_leaves_the_log_as_it_was() {
        // A process killed while it wrote a spool, or before its rename, leaves the log without
        // that segment; a file in the log's directory that is not named as a segment is not one.
        let d = tmp("killed");
        let log = Log::create(&d).unwrap();
        seal(&log, 0, 2);
        fs::write(d.join("spool.jsonl"), "{\"v\":2}\n{\"v\":").unwrap();
        fs::write(d.join(".log.json.123"), "{").unwrap();
        assert_eq!(log.head().unwrap(), 2);
        let mut src = source(&d);
        assert_eq!(
            read(&mut src, None, Bounds::default()).unwrap(),
            (vec![0, 1], 2)
        );
        fs::remove_dir_all(&d).ok();
    }

    #[test]
    fn a_bound_on_time_or_segments_stops_the_run_with_records_left() {
        let d = tmp("bounds");
        let log = Log::create(&d).unwrap();
        seal(&log, 0, 2);
        seal(&log, 2, 2);
        let mut src = source(&d);
        let one = Bounds {
            max_pages: Some(1),
            ..Bounds::default()
        };
        assert_eq!(read(&mut src, None, one).unwrap(), (vec![0, 1], 2));
        assert!(src.outcome().unwrap().1.bounded);
        // No time at all: still one record a run, from inside a segment too, so a run that
        // starts deep in one always moves.
        let none = Bounds {
            max_wait: Some(Duration::ZERO),
            ..Bounds::default()
        };
        assert_eq!(read(&mut src, Some(1), none.clone()).unwrap(), (vec![1], 2));
        assert!(src.outcome().unwrap().1.bounded);
        assert_eq!(read(&mut src, Some(2), none).unwrap(), (vec![2], 3));
        assert!(src.outcome().unwrap().1.bounded);
        fs::remove_dir_all(&d).ok();
    }
}
