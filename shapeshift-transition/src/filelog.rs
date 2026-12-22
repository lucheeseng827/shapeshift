//! A log read from files: one side of a transition as a directory of topic dumps.
//!
//! ```text
//! <dir>/topics/<topic>/<partition>.jsonl   one record a line, in offset order
//! <dir>/topics/<topic>/settings.json       optional: {"cleanup.policy": "delete", ...}
//! <dir>/groups.json                        optional: {"<group>": {"<topic>": {"<partition>": <offset>}}}
//! <dir>/schemas.json                       optional: {"<id>": "<schema>"}
//! ```
//!
//! A record line is a JSON object:
//!
//! | Field | Meaning |
//! |---|---|
//! | `offset` | the record's offset (required) |
//! | `ts` | its timestamp in milliseconds (default 0) |
//! | `key`, `value` | text, or `null`; `payload` is read as `value` |
//! | `key_b64`, `value_b64` | the same as base64, for bytes that are not text |
//! | `headers` | `[["name", "value"], ...]`, `[{"name": .., "value": ..}, ...]`, or a flat `["name", "value", ...]` |
//!
//! That is also the shape `kcat -J` prints, so a topic consumed with it can be refereed as it
//! is. A partition is never loaded whole: a sparse index (one entry every 256 lines) finds a
//! range, and only that range is read.

use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{BufRead, BufReader, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use base64::Engine as _;
use serde_json::Value;

use crate::log::{Bounds, Log, TopicPartition};
use crate::record::Record;
use crate::{Error, Result};

const INDEX_EVERY: usize = 256;

/// A directory of topic dumps, read as a [`Log`].
#[derive(Debug)]
pub struct FileLog {
    name: String,
    dir: PathBuf,
    indexes: Mutex<HashMap<TopicPartition, Arc<Index>>>,
}

#[derive(Debug)]
struct Index {
    path: PathBuf,
    /// One entry every [`INDEX_EVERY`] lines: the line's offset, where it starts in the file,
    /// and the greatest timestamp before it.
    entries: Vec<(i64, u64, i64)>,
    bounds: Bounds,
}

impl FileLog {
    pub fn open(name: impl Into<String>, dir: impl Into<PathBuf>) -> Result<Self> {
        let (name, dir) = (name.into(), dir.into());
        if !dir.join("topics").is_dir() {
            return Err(Error::Log {
                side: name,
                message: format!("{} holds no `topics` directory", dir.display()),
            });
        }
        Ok(FileLog {
            name,
            dir,
            indexes: Mutex::default(),
        })
    }

    fn err(&self, message: String) -> Error {
        Error::Log {
            side: self.name.clone(),
            message,
        }
    }

    /// A topic's directory. A name that could leave `topics/` names nothing.
    fn topic_dir(&self, topic: &str) -> Option<PathBuf> {
        let safe = !topic.is_empty()
            && topic != "."
            && topic != ".."
            && topic
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
        safe.then(|| self.dir.join("topics").join(topic))
    }

    fn index(&self, tp: &TopicPartition) -> Result<Arc<Index>> {
        if let Some(i) = self.indexes.lock().expect("index cache").get(tp) {
            return Ok(i.clone());
        }
        let path = self
            .topic_dir(&tp.topic)
            .map(|d| d.join(format!("{}.jsonl", tp.partition)))
            .filter(|p| p.is_file())
            .ok_or_else(|| self.err(format!("no partition {tp}")))?;
        let mut reader = BufReader::new(self.open_file(&path)?);
        let (mut entries, mut pos, mut line_no) = (Vec::new(), 0u64, 0usize);
        let (mut first, mut last, mut max_ts) = (None, None, i64::MIN);
        let mut line = String::new();
        loop {
            line.clear();
            let n = reader
                .read_line(&mut line)
                .map_err(|e| self.err(format!("reading {}: {e}", path.display())))?;
            if n == 0 {
                break;
            }
            if !line.trim().is_empty() {
                let r = self.parse(&line, &path, line_no + 1)?;
                if last.is_some_and(|l| r.offset <= l) {
                    return Err(self.err(format!(
                        "{} line {}: offset {} does not follow {}: a dump is in offset order",
                        path.display(),
                        line_no + 1,
                        r.offset,
                        last.unwrap_or_default()
                    )));
                }
                if line_no % INDEX_EVERY == 0 {
                    entries.push((r.offset, pos, max_ts));
                }
                first.get_or_insert(r.offset);
                last = Some(r.offset);
                max_ts = max_ts.max(r.timestamp_ms);
                line_no += 1;
            }
            pos += n as u64;
        }
        let bounds = Bounds {
            start: first.unwrap_or(0),
            end: last.map_or(0, |l| l + 1),
        };
        let index = Arc::new(Index {
            path,
            entries,
            bounds,
        });
        self.indexes
            .lock()
            .expect("index cache")
            .insert(tp.clone(), index.clone());
        Ok(index)
    }

    fn open_file(&self, path: &Path) -> Result<File> {
        File::open(path).map_err(|e| self.err(format!("opening {}: {e}", path.display())))
    }

    fn parse(&self, line: &str, path: &Path, line_no: usize) -> Result<Record> {
        parse_record(line)
            .map_err(|why| self.err(format!("{} line {line_no}: {why}", path.display())))
    }

    /// Read records from `pos` on, calling `each` until it returns `false`.
    fn scan(&self, index: &Index, pos: u64, mut each: impl FnMut(Record) -> bool) -> Result<()> {
        let mut file = self.open_file(&index.path)?;
        file.seek(SeekFrom::Start(pos))
            .map_err(|e| self.err(format!("seeking in {}: {e}", index.path.display())))?;
        for (i, line) in BufReader::new(file).lines().enumerate() {
            let line =
                line.map_err(|e| self.err(format!("reading {}: {e}", index.path.display())))?;
            if line.trim().is_empty() {
                continue;
            }
            // The line number is counted from `pos`, which is enough to find it again.
            let r = parse_record(&line).map_err(|why| {
                self.err(format!(
                    "{} (line {} after byte {pos}): {why}",
                    index.path.display(),
                    i + 1
                ))
            })?;
            if !each(r) {
                break;
            }
        }
        Ok(())
    }

    fn json(&self, path: &Path) -> Result<Option<Value>> {
        match std::fs::read(path) {
            Ok(b) => serde_json::from_slice(&b)
                .map(Some)
                .map_err(|e| self.err(format!("{} does not parse: {e}", path.display()))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(self.err(format!("reading {}: {e}", path.display()))),
        }
    }
}

fn bytes_of(v: &Value, text: &str, b64: &str) -> std::result::Result<Option<Vec<u8>>, String> {
    if let Some(s) = v.get(b64).and_then(Value::as_str) {
        return base64::engine::general_purpose::STANDARD
            .decode(s)
            .map(Some)
            .map_err(|e| format!("`{b64}` is not base64: {e}"));
    }
    match v.get(text) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone().into_bytes())),
        Some(_) => Err(format!("`{text}` is neither text nor null")),
    }
}

fn header_value(v: &Value) -> std::result::Result<Option<Vec<u8>>, String> {
    match v {
        Value::Null => Ok(None),
        Value::String(s) => Ok(Some(s.clone().into_bytes())),
        _ => Err("a header's value is neither text nor null".into()),
    }
}

/// One line of a dump.
pub fn parse_record(line: &str) -> std::result::Result<Record, String> {
    let v: Value = serde_json::from_str(line).map_err(|e| format!("not JSON: {e}"))?;
    let offset = v
        .get("offset")
        .and_then(Value::as_i64)
        .ok_or("no integer `offset`")?;
    let timestamp_ms = v.get("ts").and_then(Value::as_i64).unwrap_or(0);
    let key = bytes_of(&v, "key", "key_b64")?;
    let value = match bytes_of(&v, "value", "value_b64")? {
        Some(b) => Some(b),
        None => bytes_of(&v, "payload", "payload_b64")?,
    };
    let mut headers = Vec::new();
    if let Some(list) = v.get("headers").and_then(Value::as_array) {
        let flat = !list.is_empty() && list.iter().all(|h| h.is_string() || h.is_null());
        if flat {
            if list.len() % 2 != 0 {
                return Err("a flat `headers` list pairs names with values".into());
            }
            for pair in list.chunks(2) {
                let name = pair[0].as_str().ok_or("a header's name is not text")?;
                headers.push((name.to_string(), header_value(&pair[1])?));
            }
        } else {
            for h in list {
                let (name, value) = match h {
                    Value::Array(p) if p.len() == 2 => (p[0].as_str(), header_value(&p[1])?),
                    Value::Object(_) => (
                        h.get("name").and_then(Value::as_str),
                        bytes_of(h, "value", "value_b64")?,
                    ),
                    _ => return Err("a header is neither a pair nor an object".into()),
                };
                headers.push((name.ok_or("a header has no name")?.to_string(), value));
            }
        }
    }
    Ok(Record {
        offset,
        timestamp_ms,
        key,
        value,
        headers,
    })
}

/// A record as one line of a dump, with its bytes as base64 (so any bytes survive).
pub fn format_record(r: &Record) -> String {
    let b64 = |b: &Option<Vec<u8>>| match b {
        Some(b) => Value::String(base64::engine::general_purpose::STANDARD.encode(b)),
        None => Value::Null,
    };
    let headers: Vec<Value> = r
        .headers
        .iter()
        .map(|(n, v)| serde_json::json!({"name": n, "value_b64": b64(v)}))
        .collect();
    let mut o = serde_json::json!({"offset": r.offset, "ts": r.timestamp_ms, "headers": headers});
    if r.key.is_some() {
        o["key_b64"] = b64(&r.key);
    }
    if r.value.is_some() {
        o["value_b64"] = b64(&r.value);
    }
    o.to_string()
}

impl Log for FileLog {
    fn name(&self) -> &str {
        &self.name
    }

    fn topics(&self) -> Result<Vec<String>> {
        let dir = self.dir.join("topics");
        let mut topics = Vec::new();
        for e in std::fs::read_dir(&dir)
            .map_err(|e| self.err(format!("listing {}: {e}", dir.display())))?
        {
            let e = e.map_err(|e| self.err(format!("listing {}: {e}", dir.display())))?;
            if e.path().is_dir() {
                topics.push(e.file_name().to_string_lossy().into_owned());
            }
        }
        topics.sort();
        Ok(topics)
    }

    fn partitions(&self, topic: &str) -> Result<Vec<i32>> {
        let Some(dir) = self.topic_dir(topic).filter(|d| d.is_dir()) else {
            return Ok(Vec::new());
        };
        let mut partitions = Vec::new();
        for e in std::fs::read_dir(&dir)
            .map_err(|e| self.err(format!("listing {}: {e}", dir.display())))?
        {
            let e = e.map_err(|e| self.err(format!("listing {}: {e}", dir.display())))?;
            let name = e.file_name().to_string_lossy().into_owned();
            if let Some(n) = name.strip_suffix(".jsonl").and_then(|n| n.parse().ok()) {
                partitions.push(n);
            }
        }
        partitions.sort_unstable();
        Ok(partitions)
    }

    fn bounds(&self, tp: &TopicPartition) -> Result<Bounds> {
        Ok(self.index(tp)?.bounds)
    }

    fn fetch(&self, tp: &TopicPartition, from: i64, max: usize) -> Result<Vec<Record>> {
        let index = self.index(tp)?;
        let at = index.entries.partition_point(|e| e.0 <= from);
        let Some(&(_, pos, _)) = index.entries.get(at.saturating_sub(1)) else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        if max > 0 {
            self.scan(&index, pos, |r| {
                if r.offset >= from {
                    out.push(r);
                }
                out.len() < max
            })?;
        }
        Ok(out)
    }

    fn offset_for_time(&self, tp: &TopicPartition, timestamp_ms: i64) -> Result<Option<i64>> {
        let index = self.index(tp)?;
        // The first entry with a record at or after the time somewhere before it: the record
        // is in the block that ends there.
        let at = index.entries.partition_point(|e| e.2 < timestamp_ms);
        let Some(&(_, pos, _)) = index.entries.get(at.saturating_sub(1)) else {
            return Ok(None);
        };
        let mut found = None;
        self.scan(&index, pos, |r| {
            if r.timestamp_ms >= timestamp_ms {
                found = Some(r.offset);
            }
            found.is_none()
        })?;
        Ok(found)
    }

    fn groups(&self) -> Result<Vec<String>> {
        Ok(self
            .json(&self.dir.join("groups.json"))?
            .and_then(|v| v.as_object().map(|o| o.keys().cloned().collect()))
            .unwrap_or_default())
    }

    fn committed(&self, group: &str, tp: &TopicPartition) -> Result<Option<i64>> {
        Ok(self.json(&self.dir.join("groups.json"))?.and_then(|v| {
            v.get(group)?
                .get(&tp.topic)?
                .get(tp.partition.to_string())?
                .as_i64()
        }))
    }

    fn settings(&self, topic: &str) -> Result<BTreeMap<String, String>> {
        let Some(dir) = self.topic_dir(topic) else {
            return Ok(BTreeMap::new());
        };
        let mut out = BTreeMap::new();
        if let Some(Value::Object(o)) = self.json(&dir.join("settings.json"))? {
            for (k, v) in o {
                let v = match v {
                    Value::String(s) => s,
                    other => other.to_string(),
                };
                out.insert(k, v);
            }
        }
        Ok(out)
    }

    fn resolves_schemas(&self) -> bool {
        self.dir.join("schemas.json").is_file()
    }

    fn schema(&self, id: u32) -> Result<Option<String>> {
        Ok(self.json(&self.dir.join("schemas.json"))?.and_then(|v| {
            v.get(id.to_string()).map(|s| match s {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            })
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_line_is_read_in_each_shape() {
        let r = parse_record(
            r#"{"offset":3,"ts":9,"key":"k","value":"v","headers":[["a","b"],["c",null]]}"#,
        )
        .unwrap();
        assert_eq!((r.offset, r.timestamp_ms), (3, 9));
        assert_eq!(r.key.as_deref(), Some(&b"k"[..]));
        assert_eq!(
            r.headers,
            vec![("a".into(), Some(b"b".to_vec())), ("c".into(), None)]
        );

        // What `kcat -J` prints: `payload`, and headers as a flat list.
        let r = parse_record(r#"{"topic":"t","partition":0,"offset":4,"tstype":"create","ts":10,"headers":["a","b"],"key":null,"payload":"p"}"#).unwrap();
        assert_eq!(r.key, None);
        assert_eq!(r.value.as_deref(), Some(&b"p"[..]));
        assert_eq!(r.headers, vec![("a".into(), Some(b"b".to_vec()))]);

        // Bytes that are not text, and the round trip.
        let bytes = Record {
            offset: 5,
            timestamp_ms: 11,
            key: Some(vec![0, 159, 146, 150]),
            value: None,
            headers: vec![("h".into(), Some(vec![255]))],
        };
        assert_eq!(parse_record(&format_record(&bytes)).unwrap(), bytes);

        assert!(parse_record(r#"{"ts":1}"#).unwrap_err().contains("offset"));
        assert!(parse_record(r#"{"offset":1,"key":7}"#).is_err());
        assert!(parse_record(r#"{"offset":1,"key_b64":"!!"}"#).is_err());
    }
}
