//! The seam between the referee and a cluster: [`Log`], which only reads.

use std::collections::BTreeMap;
use std::sync::Mutex;

use serde::{Deserialize, Serialize};

use crate::record::Record;
use crate::{Error, Result};

/// One partition of one topic.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TopicPartition {
    pub topic: String,
    pub partition: i32,
}

impl TopicPartition {
    pub fn new(topic: impl Into<String>, partition: i32) -> Self {
        TopicPartition {
            topic: topic.into(),
            partition,
        }
    }
}

impl std::fmt::Display for TopicPartition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}[{}]", self.topic, self.partition)
    }
}

/// What a registry holds under one subject: the versions registered, and the schema id the
/// latest of them names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Subject {
    pub versions: Vec<u32>,
    pub latest_id: u32,
}

/// What a partition holds: offsets `start..end`. `end` is where the next record will go, so
/// an empty partition has `start == end`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Bounds {
    pub start: i64,
    pub end: i64,
}

impl Bounds {
    pub fn len(&self) -> i64 {
        (self.end - self.start).max(0)
    }
    pub fn is_empty(&self) -> bool {
        self.end <= self.start
    }
}

/// One side of a transition, as a consumer sees it.
///
/// **There is no method that writes.** The referee cannot change a cluster through this
/// trait: it cannot produce, commit an offset, or alter a setting. An implementation reads the
/// committed view (what a `read_committed` consumer reads), so an aborted transaction's
/// records are never returned.
pub trait Log {
    /// A name for messages: "old", "new", or where it is.
    fn name(&self) -> &str;

    /// Every topic.
    fn topics(&self) -> Result<Vec<String>>;

    /// The partitions of a topic, ascending. An unknown topic has none.
    fn partitions(&self, topic: &str) -> Result<Vec<i32>>;

    /// The first offset still held, and the offset after the last.
    fn bounds(&self, tp: &TopicPartition) -> Result<Bounds>;

    /// Up to `max` records at offsets `>= from`, in offset order. Fewer than `max` only at
    /// the end of the partition. A `from` below the first offset still held reads from that
    /// first offset, and is not an error: a live side lets go of records between two reads.
    fn fetch(&self, tp: &TopicPartition, from: i64, max: usize) -> Result<Vec<Record>>;

    /// The first offset whose timestamp is at or after `timestamp_ms`, as a broker's time
    /// index answers it: exact when timestamps never go back, and close when they do.
    fn offset_for_time(&self, tp: &TopicPartition, timestamp_ms: i64) -> Result<Option<i64>>;

    /// Every consumer group.
    fn groups(&self) -> Result<Vec<String>>;

    /// Where a group stands in a partition: the offset of the next record it will read.
    fn committed(&self, group: &str, tp: &TopicPartition) -> Result<Option<i64>>;

    /// A topic's settings by name (`cleanup.policy`, `retention.ms`, ...). The partition
    /// count is not one of them: it is [`Log::partitions`].
    fn settings(&self, topic: &str) -> Result<BTreeMap<String, String>>;

    /// The schema a registry holds under `id`. `None` when this side has no registry, or no
    /// such id.
    fn schema(&self, _id: u32) -> Result<Option<String>> {
        Ok(None)
    }

    /// What a registry holds under `subject` (`orders-value`). `None` when this side has no
    /// registry, or no such subject.
    fn subject(&self, _subject: &str) -> Result<Option<Subject>> {
        Ok(None)
    }

    /// Whether this side can resolve schema ids at all (a registry, or a dump's
    /// `schemas.json`). When it cannot, an id it leaves unresolved is not known, not missing.
    fn resolves_schemas(&self) -> bool {
        false
    }

    /// Whether this side has a registry whose subjects [`Log::subject`] reads. When it has
    /// none, a subject it does not hold is not known, not missing.
    fn lists_subjects(&self) -> bool {
        false
    }
}

/// A log held in memory: for tests, and for embedding the referee over something that is not
/// a cluster.
#[derive(Debug, Default)]
pub struct MemLog {
    name: String,
    inner: Mutex<Inner>,
}

#[derive(Debug, Default)]
struct Inner {
    partitions: BTreeMap<TopicPartition, Part>,
    groups: BTreeMap<String, BTreeMap<TopicPartition, i64>>,
    settings: BTreeMap<String, BTreeMap<String, String>>,
    schemas: BTreeMap<u32, String>,
    subjects: BTreeMap<String, Subject>,
}

#[derive(Debug, Default)]
struct Part {
    records: Vec<Record>,
    /// Offsets below this were let go by retention.
    start: Option<i64>,
    /// Records a producer is still writing: one more lands on every later read of the bounds.
    drip: Vec<Record>,
    bounds_reads: usize,
    /// The end, where offsets past the last record hold none a reader sees (a transaction's
    /// marker).
    end: Option<i64>,
}

impl MemLog {
    pub fn new(name: impl Into<String>) -> Self {
        MemLog {
            name: name.into(),
            inner: Mutex::default(),
        }
    }

    fn with<T>(&self, f: impl FnOnce(&mut Inner) -> T) -> T {
        f(&mut self.inner.lock().expect("a MemLog is never poisoned"))
    }

    /// Make a partition exist, empty.
    pub fn create(&self, tp: &TopicPartition) {
        self.with(|i| {
            i.partitions.entry(tp.clone()).or_default();
        });
    }

    /// Append a record at its own offset. Offsets must ascend; gaps are allowed.
    pub fn push(&self, tp: &TopicPartition, record: Record) {
        self.with(|i| {
            let p = i.partitions.entry(tp.clone()).or_default();
            assert!(
                p.records.last().map_or(true, |l| l.offset < record.offset),
                "offsets ascend"
            );
            p.records.push(record);
        });
    }

    /// Replace the record at `offset` using `change`. Panics when there is none.
    pub fn alter(&self, tp: &TopicPartition, offset: i64, change: impl FnOnce(&mut Record)) {
        self.with(|i| {
            let p = i.partitions.get_mut(tp).expect("the partition exists");
            let r = p
                .records
                .iter_mut()
                .find(|r| r.offset == offset)
                .expect("the offset exists");
            change(r);
        });
    }

    /// Remove the record at `offset`, leaving a gap.
    pub fn remove(&self, tp: &TopicPartition, offset: i64) {
        self.with(|i| {
            let p = i.partitions.get_mut(tp).expect("the partition exists");
            p.records.retain(|r| r.offset != offset);
        });
    }

    /// The partition ends at `end` at least, the offsets past its last record holding no
    /// record a reader sees: a transaction's marker written last.
    pub fn hold_to(&self, tp: &TopicPartition, end: i64) {
        self.with(|i| {
            i.partitions.entry(tp.clone()).or_default().end = Some(end);
        });
    }

    /// Let go of everything below `start`, as retention does. A start never goes back: one
    /// below where the partition already starts changes nothing.
    pub fn retain_from(&self, tp: &TopicPartition, start: i64) {
        self.with(|i| {
            let p = i.partitions.get_mut(tp).expect("the partition exists");
            p.records.retain(|r| r.offset >= start);
            p.start = Some(p.start.map_or(start, |s| s.max(start)));
        });
    }

    /// Lose everything at offsets `>= end`, as a leader elected uncleanly does: the end goes
    /// back. The start does not move.
    pub fn truncate(&self, tp: &TopicPartition, end: i64) {
        self.with(|i| {
            let p = i.partitions.get_mut(tp).expect("the partition exists");
            if p.start.is_none() {
                p.start = p.records.first().map(|r| r.offset);
            }
            p.records.retain(|r| r.offset < end);
            p.end = p.end.map(|e| e.min(end));
        });
    }

    /// Compact the offsets below `below`, as a log cleaner does: a record is removed when a
    /// later record has its key. The partition's start does not move (compaction is not
    /// retention), and a key's latest record is always kept.
    pub fn compact(&self, tp: &TopicPartition, below: i64) {
        self.with(|i| {
            let p = i.partitions.get_mut(tp).expect("the partition exists");
            if p.start.is_none() {
                p.start = p.records.first().map(|r| r.offset);
            }
            let mut latest: BTreeMap<Option<Vec<u8>>, i64> = BTreeMap::new();
            for r in &p.records {
                latest.insert(r.key.clone(), r.offset);
            }
            p.records
                .retain(|r| r.offset >= below || latest.get(&r.key) == Some(&r.offset));
        });
    }

    /// A producer that has not stopped: after the first read of this partition's bounds, each
    /// later read finds one more of `records` appended.
    pub fn drip(&self, tp: &TopicPartition, records: Vec<Record>) {
        self.with(|i| {
            let p = i.partitions.entry(tp.clone()).or_default();
            p.drip = records;
            p.drip.reverse();
        });
    }

    pub fn commit(&self, group: &str, tp: &TopicPartition, offset: i64) {
        self.with(|i| {
            i.groups
                .entry(group.to_string())
                .or_default()
                .insert(tp.clone(), offset);
        });
    }

    pub fn set(&self, topic: &str, name: &str, value: &str) {
        self.with(|i| {
            i.settings
                .entry(topic.to_string())
                .or_default()
                .insert(name.to_string(), value.to_string());
        });
    }

    pub fn register(&self, id: u32, schema: &str) {
        self.with(|i| {
            i.schemas.insert(id, schema.to_string());
        });
    }

    /// A subject's versions, the latest naming the schema `latest_id`.
    pub fn register_subject(&self, subject: &str, versions: &[u32], latest_id: u32) {
        self.with(|i| {
            i.subjects.insert(
                subject.to_string(),
                Subject {
                    versions: versions.to_vec(),
                    latest_id,
                },
            );
        });
    }

    /// Every record of a partition, for building a copy of it in a test.
    pub fn records(&self, tp: &TopicPartition) -> Vec<Record> {
        self.with(|i| {
            i.partitions
                .get(tp)
                .map(|p| p.records.clone())
                .unwrap_or_default()
        })
    }
}

impl Log for MemLog {
    fn name(&self) -> &str {
        &self.name
    }

    fn topics(&self) -> Result<Vec<String>> {
        Ok(self.with(|i| {
            let mut t: Vec<String> = i.partitions.keys().map(|tp| tp.topic.clone()).collect();
            t.dedup();
            t
        }))
    }

    fn partitions(&self, topic: &str) -> Result<Vec<i32>> {
        Ok(self.with(|i| {
            i.partitions
                .keys()
                .filter(|tp| tp.topic == topic)
                .map(|tp| tp.partition)
                .collect()
        }))
    }

    fn bounds(&self, tp: &TopicPartition) -> Result<Bounds> {
        self.with(|i| {
            let p = i.partitions.get_mut(tp).ok_or_else(|| Error::Log {
                side: self.name.clone(),
                message: format!("no partition {tp}"),
            })?;
            p.bounds_reads += 1;
            if p.bounds_reads > 1 {
                if let Some(r) = p.drip.pop() {
                    p.records.push(r);
                }
            }
            let end = p
                .records
                .last()
                .map_or(p.start.unwrap_or(0), |r| r.offset + 1)
                .max(p.end.unwrap_or(i64::MIN));
            let start = p
                .start
                .unwrap_or_else(|| p.records.first().map_or(end, |r| r.offset));
            Ok(Bounds { start, end })
        })
    }

    fn fetch(&self, tp: &TopicPartition, from: i64, max: usize) -> Result<Vec<Record>> {
        Ok(self.with(|i| {
            i.partitions.get(tp).map_or_else(Vec::new, |p| {
                let at = p.records.partition_point(|r| r.offset < from);
                p.records[at..].iter().take(max).cloned().collect()
            })
        }))
    }

    fn offset_for_time(&self, tp: &TopicPartition, timestamp_ms: i64) -> Result<Option<i64>> {
        Ok(self.with(|i| {
            i.partitions.get(tp).and_then(|p| {
                p.records
                    .iter()
                    .find(|r| r.timestamp_ms >= timestamp_ms)
                    .map(|r| r.offset)
            })
        }))
    }

    fn groups(&self) -> Result<Vec<String>> {
        Ok(self.with(|i| i.groups.keys().cloned().collect()))
    }

    fn committed(&self, group: &str, tp: &TopicPartition) -> Result<Option<i64>> {
        Ok(self.with(|i| i.groups.get(group).and_then(|g| g.get(tp).copied())))
    }

    fn settings(&self, topic: &str) -> Result<BTreeMap<String, String>> {
        Ok(self.with(|i| i.settings.get(topic).cloned().unwrap_or_default()))
    }

    fn schema(&self, id: u32) -> Result<Option<String>> {
        Ok(self.with(|i| i.schemas.get(&id).cloned()))
    }

    fn subject(&self, subject: &str) -> Result<Option<Subject>> {
        Ok(self.with(|i| i.subjects.get(subject).cloned()))
    }

    /// A log given any schema or subject stands for a side with a registry.
    fn resolves_schemas(&self) -> bool {
        self.with(|i| !i.schemas.is_empty() || !i.subjects.is_empty())
    }

    fn lists_subjects(&self) -> bool {
        self.with(|i| !i.subjects.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn r(offset: i64) -> Record {
        Record {
            offset,
            timestamp_ms: 1000 + offset,
            key: Some(offset.to_string().into_bytes()),
            value: Some(b"v".to_vec()),
            headers: Vec::new(),
        }
    }

    #[test]
    fn bounds_and_fetch_follow_the_records() {
        let tp = TopicPartition::new("t", 0);
        let log = MemLog::new("old");
        log.create(&tp);
        assert_eq!(log.bounds(&tp).unwrap(), Bounds { start: 0, end: 0 });
        for o in [5, 6, 8] {
            log.push(&tp, r(o));
        }
        assert_eq!(log.bounds(&tp).unwrap(), Bounds { start: 5, end: 9 });
        let got: Vec<i64> = log
            .fetch(&tp, 6, 10)
            .unwrap()
            .iter()
            .map(|r| r.offset)
            .collect();
        assert_eq!(got, [6, 8]);
        assert_eq!(log.fetch(&tp, 6, 1).unwrap().len(), 1);
        assert_eq!(log.offset_for_time(&tp, 1007).unwrap(), Some(8));
        assert_eq!(log.offset_for_time(&tp, 2000).unwrap(), None);
    }

    #[test]
    fn retention_moves_the_start_and_a_drip_moves_the_end() {
        let tp = TopicPartition::new("t", 0);
        let log = MemLog::new("old");
        for o in 0..4 {
            log.push(&tp, r(o));
        }
        log.retain_from(&tp, 2);
        assert_eq!(log.bounds(&tp).unwrap(), Bounds { start: 2, end: 4 });
        log.drip(&tp, vec![r(4), r(5)]);
        assert_eq!(log.bounds(&tp).unwrap().end, 5);
        assert_eq!(log.bounds(&tp).unwrap().end, 6);
        assert_eq!(log.bounds(&tp).unwrap().end, 6);
    }
}
