//! The referee's only state: one append-only file, hash-chained and synced entry by entry.
//!
//! - **One line, one entry.** An entry is a JSON object on its own line. It carries its
//!   number, the SHA-256 of the line before it (`prev`), and what happened.
//! - **Durable before it counts.** [`Journal::append`] returns once the line is synced to the
//!   disk. Nothing is skipped on a later run unless its entry was synced.
//! - **A torn end is cut off.** A line is written whole, newline last. A process killed
//!   while writing therefore leaves at most one last line with no newline, which was never
//!   acknowledged: on open it is removed. Any other line that does not follow the one before
//!   it means the file was changed or damaged, and the journal is refused.
//! - **Evidence.** Each line vouches for all before it, so the last line's hash (the head)
//!   stands for the whole run. [`verify`] checks a journal without changing it. The chain
//!   shows a change to any line but the last; a change to the last line shows only against a
//!   head that was kept somewhere else, which is why a run prints it.

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::record::{hex, sha256};
use crate::{Error, Result};

/// The `prev` of a journal's first entry.
pub const GENESIS: &str = "0000000000000000000000000000000000000000000000000000000000000000";

/// One entry of a journal.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Entry {
    /// Its number, from 0.
    pub seq: u64,
    /// The SHA-256 of the line before it, in hex.
    pub prev: String,
    /// When it was written, in milliseconds since the epoch.
    pub at_ms: u64,
    /// What it records: a check's `begin`, `range`, `new_end`, `groups`, `schemas` and
    /// `verdict`; a tape's `tape` and `call`.
    pub kind: String,
    pub body: Value,
}

/// What reading a journal found.
#[derive(Debug, Clone, PartialEq)]
pub struct Contents {
    pub entries: Vec<Entry>,
    /// The hash of the last whole line, or [`GENESIS`].
    pub head: String,
    /// Bytes of whole, valid lines.
    pub valid_len: u64,
    /// Whether a partial or broken last line follows them.
    pub torn: bool,
}

fn journal_err(path: &Path, message: impl std::fmt::Display) -> Error {
    Error::Journal(format!("{}: {message}", path.display()))
}

/// Read and check a journal's bytes: numbers in order, every `prev` the hash of the line
/// before. A last line with no newline is reported as torn; any other line that does not
/// follow is an error.
pub fn read(path: &Path, bytes: &[u8]) -> Result<Contents> {
    let mut out = Contents {
        entries: Vec::new(),
        head: GENESIS.to_string(),
        valid_len: 0,
        torn: false,
    };
    let mut rest = bytes;
    while !rest.is_empty() {
        let (line, whole, next) = match rest.iter().position(|b| *b == b'\n') {
            Some(n) => (&rest[..n], true, &rest[n + 1..]),
            None => (rest, false, &rest[rest.len()..]),
        };
        let entry: Option<Entry> = serde_json::from_slice(line).ok();
        let good = whole
            && entry
                .as_ref()
                .is_some_and(|e| e.seq == out.entries.len() as u64 && e.prev == out.head);
        if !good {
            if !whole {
                out.torn = true;
                return Ok(out);
            }
            return Err(journal_err(
                path,
                format!(
                    "line {} is not the entry that follows line {}: the journal was changed or \
                     damaged, and is not trusted",
                    out.entries.len() + 1,
                    out.entries.len()
                ),
            ));
        }
        out.head = hex(&sha256(line));
        out.valid_len += line.len() as u64 + 1;
        out.entries.extend(entry);
        rest = next;
    }
    Ok(out)
}

/// Check a journal without changing it.
pub fn verify(path: &Path) -> Result<Contents> {
    let bytes = std::fs::read(path).map_err(|e| journal_err(path, format!("reading: {e}")))?;
    read(path, &bytes)
}

/// An open journal.
#[derive(Debug)]
pub struct Journal {
    path: PathBuf,
    file: File,
    next: u64,
    head: String,
    durable: bool,
    clock: fn() -> u64,
    /// Bytes in the file.
    bytes: u64,
    /// For tests: the most the file may hold, as on a disk that fills.
    limit: Option<u64>,
}

fn wall_clock_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

impl Journal {
    /// Start a journal at `path`, which must not exist yet: the file is created by this handle
    /// alone, so two writers cannot both start one there. A file already at `path`, empty or
    /// not, is refused.
    pub fn create(path: &Path, durable: bool) -> Result<Journal> {
        let file = OpenOptions::new()
            .read(true)
            .append(true)
            .create_new(true)
            .open(path)
            .map_err(|e| journal_err(path, format!("creating: {e}")))?;
        if durable {
            file.sync_all()
                .map_err(|e| journal_err(path, format!("syncing: {e}")))?;
            if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
                File::open(dir)
                    .and_then(|d| d.sync_all())
                    .map_err(|e| journal_err(path, format!("syncing its directory: {e}")))?;
            }
        }
        Ok(Journal {
            path: path.to_path_buf(),
            file,
            next: 0,
            head: GENESIS.to_string(),
            durable,
            clock: wall_clock_ms,
            bytes: 0,
            limit: None,
        })
    }

    /// Open the journal at `path`, creating it when there is none, and return what it
    /// already holds. A torn last line is cut off first.
    ///
    /// `durable: false` skips the sync after each entry: for tests and measurements only, as
    /// a crash can then lose entries that were acknowledged.
    pub fn open(path: &Path, durable: bool) -> Result<(Journal, Vec<Entry>)> {
        let existed = path.exists();
        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(path)
            .map_err(|e| journal_err(path, format!("opening: {e}")))?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)
            .map_err(|e| journal_err(path, format!("reading: {e}")))?;
        let found = read(path, &bytes)?;
        if found.torn {
            file.set_len(found.valid_len)
                .and_then(|()| file.seek(SeekFrom::End(0)).map(|_| ()))
                .and_then(|()| file.sync_all())
                .map_err(|e| journal_err(path, format!("cutting off a torn last line: {e}")))?;
        }
        if !existed && durable {
            // A new file is durable once its directory is.
            file.sync_all()
                .map_err(|e| journal_err(path, format!("syncing: {e}")))?;
            let dir = path.parent().filter(|d| !d.as_os_str().is_empty());
            if let Some(dir) = dir {
                File::open(dir)
                    .and_then(|d| d.sync_all())
                    .map_err(|e| journal_err(path, format!("syncing its directory: {e}")))?;
            }
        }
        let journal = Journal {
            path: path.to_path_buf(),
            file,
            next: found.entries.len() as u64,
            head: found.head,
            durable,
            clock: wall_clock_ms,
            bytes: found.valid_len,
            limit: None,
        };
        Ok((journal, found.entries))
    }

    /// For tests: hold the file to `limit` bytes. A write past it writes what fits, then fails
    /// as a write to a full disk does, leaving a torn last line for the next open to cut off.
    #[doc(hidden)]
    pub fn set_limit(&mut self, limit: Option<u64>) {
        self.limit = limit;
    }

    /// Append an entry. When this returns, the entry is on the disk.
    pub fn append(&mut self, kind: &str, body: Value) -> Result<()> {
        let entry = Entry {
            seq: self.next,
            prev: self.head.clone(),
            at_ms: (self.clock)(),
            kind: kind.to_string(),
            body,
        };
        let mut line = serde_json::to_vec(&entry).expect("an entry serializes");
        let head = hex(&sha256(&line));
        line.push(b'\n');
        let room = self
            .limit
            .map_or(u64::MAX, |l| l.saturating_sub(self.bytes));
        let fits = (line.len() as u64).min(room) as usize;
        let full = fits < line.len();
        self.file
            .write_all(&line[..fits])
            .and_then(|()| {
                if full {
                    Err(std::io::Error::other(
                        "No space left on device (a test's limit)",
                    ))
                } else {
                    Ok(())
                }
            })
            .and_then(|()| {
                if self.durable {
                    self.file.sync_data()
                } else {
                    Ok(())
                }
            })
            .map_err(|e| {
                self.bytes += fits as u64;
                journal_err(&self.path, format!("appending: {e}"))
            })?;
        self.bytes += line.len() as u64;
        self.next += 1;
        self.head = head;
        Ok(())
    }

    /// The hash of the last entry: it stands for every entry before it.
    pub fn head(&self) -> &str {
        &self.head
    }

    /// How many entries the journal holds.
    pub fn len(&self) -> u64 {
        self.next
    }

    pub fn is_empty(&self) -> bool {
        self.next == 0
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn temp(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "shapeshift-transition-journal-{}-{name}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("check.journal")
    }

    fn fill(path: &Path, n: u64) -> String {
        let (mut j, _) = Journal::open(path, true).unwrap();
        for i in j.len()..n {
            j.append("range", json!({"n": i})).unwrap();
        }
        j.head().to_string()
    }

    #[test]
    fn entries_are_chained_and_read_back() {
        let path = temp("chain");
        let head = fill(&path, 3);
        let (j, entries) = Journal::open(&path, true).unwrap();
        assert_eq!((j.len(), j.head()), (3, head.as_str()));
        assert_eq!(entries[0].prev, GENESIS);
        assert_eq!(entries[2].body, json!({"n": 2}));
        let lines: Vec<String> = std::fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(String::from)
            .collect();
        assert_eq!(entries[1].prev, hex(&sha256(lines[0].as_bytes())));
        assert_eq!(head, hex(&sha256(lines[2].as_bytes())));
        // More entries continue the same chain.
        assert_ne!(fill(&path, 5), head);
        assert_eq!(verify(&path).unwrap().entries.len(), 5);
    }

    #[test]
    fn a_torn_last_line_is_cut_off_and_nothing_acknowledged_is_lost() {
        let path = temp("torn");
        let head = fill(&path, 4);
        let whole = std::fs::read(&path).unwrap();
        // A crash mid-write: half of a fifth line, with no newline.
        let mut torn = whole.clone();
        torn.extend_from_slice(br#"{"seq":4,"prev":"ab"#);
        std::fs::write(&path, &torn).unwrap();
        assert!(verify(&path).unwrap().torn);

        let (mut j, entries) = Journal::open(&path, true).unwrap();
        assert_eq!((entries.len(), j.head()), (4, head.as_str()));
        assert_eq!(std::fs::read(&path).unwrap(), whole);
        j.append("range", json!({"n": 4})).unwrap();
        let after = verify(&path).unwrap();
        assert_eq!((after.entries.len(), after.torn), (5, false));
    }

    #[test]
    fn a_changed_line_is_refused() {
        let path = temp("changed");
        fill(&path, 4);
        let text = std::fs::read_to_string(&path).unwrap();
        // An earlier entry is edited: every later `prev` no longer follows.
        std::fs::write(&path, text.replacen(r#"{"n":1}"#, r#"{"n":7}"#, 1)).unwrap();
        let err = verify(&path).unwrap_err().to_string();
        assert!(
            err.contains("line 3") && err.contains("not trusted"),
            "{err}"
        );
        assert!(Journal::open(&path, true).is_err());

        // A line removed from the middle.
        let lines: Vec<&str> = text.lines().collect();
        std::fs::write(&path, format!("{}\n{}\n{}\n", lines[0], lines[2], lines[3])).unwrap();
        assert!(verify(&path).is_err());

        // The line before the last is edited: the last line is whole and does not follow it.
        // That is a change, not a torn write, and nothing is cut off to hide it.
        let edited = text.replacen(r#"{"n":2}"#, r#"{"n":9}"#, 1);
        std::fs::write(&path, &edited).unwrap();
        assert!(verify(&path).unwrap_err().to_string().contains("line 4"));
        assert!(Journal::open(&path, true).is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), edited);

        // The last line itself is edited: the chain cannot show it, and the head does.
        let head = verify(&{
            std::fs::write(&path, &text).unwrap();
            path.clone()
        })
        .unwrap()
        .head;
        std::fs::write(&path, text.replacen(r#"{"n":3}"#, r#"{"n":8}"#, 1)).unwrap();
        let changed = verify(&path).unwrap();
        assert_eq!(changed.entries.len(), 4);
        assert_ne!(changed.head, head);
    }

    #[test]
    fn an_empty_or_missing_journal_starts_at_the_beginning() {
        let path = temp("empty");
        let (j, entries) = Journal::open(&path, true).unwrap();
        assert_eq!((j.len(), j.head(), entries.len()), (0, GENESIS, 0));
        assert!(j.is_empty());
    }
}
