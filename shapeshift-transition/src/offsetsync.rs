//! MirrorMaker 2's offset syncs: where a record of the old side landed on the new side,
//! exactly, as the copier itself recorded it.
//!
//! MirrorMaker 2 writes, now and then as it copies, a record to its offset-syncs topic
//! ([`syncs_topic`]) that pairs an old-side offset with the new-side offset the same record was
//! written at. Its key is the old-side topic and partition, and its value the two offsets, in
//! Kafka's own encoding:
//!
//! - key: the topic as a string (a 2-byte big-endian length, then UTF-8), then the partition as
//!   a 4-byte big-endian integer;
//! - value: the old-side offset (`upstreamOffset`), then the new-side one (`offset`), each an
//!   8-byte big-endian integer.
//!
//! [`OffsetSyncs::read`] reads them from any [`Log`] of the cluster that holds the topic. A
//! sync is exact only for the offset it names: offsets between two syncs map to nothing here,
//! since a copier that repeats or drops a record between them moves every offset after it.
//!
//! The topic is compacted by its key, so a cluster keeps, for each partition, the latest sync
//! and those its cleaner has not reached yet: older syncs are gone. Where the same old-side
//! offset is synced twice (the copier wrote the record again), the later sync is the one kept.

use std::collections::BTreeMap;

use crate::{Error, Log, Result, TopicPartition};

/// Records read from the syncs topic at a time.
const READ: usize = 10_000;

/// The name MirrorMaker 2 gives its offset-syncs topic: `mm2-offset-syncs.<alias>.internal`.
/// By default (`offset-syncs.topic.location: source`) the topic is on the source cluster and
/// `alias` is the target cluster's alias (`target` unless configured); with
/// `offset-syncs.topic.location: target` it is on the target cluster and `alias` is the
/// source's. A replication policy may name it otherwise.
pub fn syncs_topic(alias: &str) -> String {
    format!("mm2-offset-syncs.{alias}.internal")
}

/// One sync: the old-side record at `upstream` is the new-side record at `downstream`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OffsetSync {
    pub upstream: i64,
    pub downstream: i64,
}

/// One record of the syncs topic: the old-side topic and partition, and the sync.
pub fn decode(key: &[u8], value: &[u8]) -> std::result::Result<(String, i32, OffsetSync), String> {
    let (topic, partition) = decode_key(key)?;
    if value.len() != 16 {
        return Err(format!(
            "the value is {} bytes, not two offsets (16)",
            value.len()
        ));
    }
    let upstream = i64::from_be_bytes(value[..8].try_into().expect("8 bytes"));
    let downstream = i64::from_be_bytes(value[8..].try_into().expect("8 bytes"));
    Ok((
        topic,
        partition,
        OffsetSync {
            upstream,
            downstream,
        },
    ))
}

/// A sync's key: the old-side topic and partition.
pub fn decode_key(key: &[u8]) -> std::result::Result<(String, i32), String> {
    let len_bytes: [u8; 2] = key
        .get(..2)
        .and_then(|b| b.try_into().ok())
        .ok_or("the key is shorter than a topic's length")?;
    let len = i16::from_be_bytes(len_bytes);
    let len = usize::try_from(len).map_err(|_| format!("the key's topic length is {len}"))?;
    if key.len() != 2 + len + 4 {
        return Err(format!(
            "the key is {} bytes, and a topic of {len} bytes and a partition make {}",
            key.len(),
            2 + len + 4
        ));
    }
    let topic = std::str::from_utf8(&key[2..2 + len])
        .map_err(|_| "the key's topic is not UTF-8".to_string())?
        .to_string();
    let partition = i32::from_be_bytes(key[2 + len..].try_into().expect("4 bytes, checked"));
    Ok((topic, partition))
}

/// A sync's key and value, as MirrorMaker 2 writes them: for tests, and for a stand-in copier.
pub fn encode(topic: &str, partition: i32, sync: OffsetSync) -> (Vec<u8>, Vec<u8>) {
    let len = i16::try_from(topic.len()).expect("a topic name fits a string's length");
    let mut key = Vec::with_capacity(2 + topic.len() + 4);
    key.extend_from_slice(&len.to_be_bytes());
    key.extend_from_slice(topic.as_bytes());
    key.extend_from_slice(&partition.to_be_bytes());
    let mut value = Vec::with_capacity(16);
    value.extend_from_slice(&sync.upstream.to_be_bytes());
    value.extend_from_slice(&sync.downstream.to_be_bytes());
    (key, value)
}

/// The syncs of one old-side topic, by partition.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OffsetSyncs {
    /// Each partition's syncs, old-side offset to new-side offset.
    by_partition: BTreeMap<i32, BTreeMap<i64, i64>>,
}

impl OffsetSyncs {
    /// Read the syncs of the old-side `topic` from `syncs_topic` on `log`. A record that isn't
    /// a sync fails the read, naming where it is: a topic that holds one is not MirrorMaker 2's
    /// offset syncs. A tombstone (a key and no value; MirrorMaker 2 writes none) deletes its
    /// partition's syncs read before it, as compaction would; a record with no key is not a
    /// sync, and fails the read.
    pub fn read(log: &dyn Log, syncs_topic: &str, topic: &str) -> Result<OffsetSyncs> {
        let mut out = OffsetSyncs::default();
        for p in log.partitions(syncs_topic)? {
            let tp = TopicPartition::new(syncs_topic, p);
            let bounds = log.bounds(&tp)?;
            let mut at = bounds.start;
            while at < bounds.end {
                let got = log.fetch(&tp, at, READ)?;
                let Some(last) = got.last().map(|r| r.offset) else {
                    break;
                };
                for r in &got {
                    let bad = |m: String| Error::Log {
                        side: log.name().to_string(),
                        message: format!(
                            "{tp} at offset {} is not a MirrorMaker 2 offset sync: {m}",
                            r.offset
                        ),
                    };
                    match (&r.key, &r.value) {
                        (Some(key), Some(value)) => {
                            let (t, partition, sync) = decode(key, value).map_err(bad)?;
                            if t == topic {
                                out.add(partition, sync);
                            }
                        }
                        // A tombstone deletes its key: what was read of it before is forgotten,
                        // as a compacted read would never have returned it. A key always lands
                        // in one partition of the syncs topic, so the order is that partition's.
                        (Some(key), None) => {
                            let (t, partition) = decode_key(key).map_err(bad)?;
                            if t == topic {
                                out.by_partition.remove(&partition);
                            }
                        }
                        // MirrorMaker 2 keys every sync: a record with no key is not one.
                        (None, _) => return Err(bad("it has no key".to_string())),
                    }
                }
                at = last + 1;
            }
        }
        Ok(out)
    }

    /// Record a sync; a later one for the same old-side offset replaces it.
    pub fn add(&mut self, partition: i32, sync: OffsetSync) {
        self.by_partition
            .entry(partition)
            .or_default()
            .insert(sync.upstream, sync.downstream);
    }

    /// Where the old-side record at `upstream` is on the new side, when a sync names it.
    pub fn exact(&self, partition: i32, upstream: i64) -> Option<i64> {
        self.by_partition.get(&partition)?.get(&upstream).copied()
    }

    /// The first sync at or past the old-side offset `upstream`: where a copy can be lined up
    /// again after offsets it can't map (a hole).
    pub fn at_or_after(&self, partition: i32, upstream: i64) -> Option<OffsetSync> {
        self.by_partition
            .get(&partition)?
            .range(upstream..)
            .next()
            .map(|(u, d)| OffsetSync {
                upstream: *u,
                downstream: *d,
            })
    }

    /// The partitions with a sync.
    pub fn partitions(&self) -> impl Iterator<Item = i32> + '_ {
        self.by_partition.keys().copied()
    }

    /// Syncs held, over every partition.
    pub fn len(&self) -> usize {
        self.by_partition.values().map(BTreeMap::len).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MemLog, Record};

    fn sync(upstream: i64, downstream: i64) -> OffsetSync {
        OffsetSync {
            upstream,
            downstream,
        }
    }

    #[test]
    fn a_sync_is_kafkas_encoding_both_ways() {
        let (key, value) = encode("orders", 2, sync(100, 7));
        // A string: its length in two bytes, then its bytes; a partition in four; two offsets
        // in eight each; all big-endian.
        assert_eq!(key, [0, 6, b'o', b'r', b'd', b'e', b'r', b's', 0, 0, 0, 2]);
        assert_eq!(value, [0, 0, 0, 0, 0, 0, 0, 100, 0, 0, 0, 0, 0, 0, 0, 7]);
        assert_eq!(
            decode(&key, &value).unwrap(),
            ("orders".to_string(), 2, sync(100, 7))
        );
        // Large offsets and a name past 255 bytes keep every byte.
        let long = "t".repeat(300);
        let (key, value) = encode(&long, i32::MAX, sync(1 << 40, (1 << 40) + 3));
        assert_eq!(
            decode(&key, &value).unwrap(),
            (long, i32::MAX, sync(1 << 40, (1 << 40) + 3))
        );
    }

    #[test]
    fn what_is_not_a_sync_is_refused() {
        let (key, value) = encode("orders", 0, sync(1, 2));
        assert!(decode(&key[..1], &value).is_err());
        assert!(decode(&key[..key.len() - 1], &value).is_err());
        assert!(decode(&[key.clone(), vec![0]].concat(), &value).is_err());
        assert!(decode(&key, &value[..15]).is_err());
        assert!(decode(&[0xff, 0xff, 0, 0, 0, 0], &value).is_err());
        assert!(decode(&[0, 2, 0xc3, 0x28, 0, 0, 0, 0], &value)
            .unwrap_err()
            .contains("UTF-8"));
    }

    fn record(offset: i64, key: Option<Vec<u8>>, value: Option<Vec<u8>>) -> Record {
        Record {
            offset,
            timestamp_ms: 0,
            key,
            value,
            headers: Vec::new(),
        }
    }

    fn put(log: &MemLog, p: i32, offset: i64, topic: &str, partition: i32, s: OffsetSync) {
        let (k, v) = encode(topic, partition, s);
        log.push(
            &TopicPartition::new(syncs_topic("new"), p),
            record(offset, Some(k), Some(v)),
        );
    }

    #[test]
    fn the_syncs_of_one_topic_are_read_from_every_partition_of_the_syncs_topic() {
        let log = MemLog::new("old");
        let t = syncs_topic("new");
        assert_eq!(t, "mm2-offset-syncs.new.internal");
        // MirrorMaker 2 keys by (topic, partition): one topic's partitions can land in several
        // partitions of the syncs topic, among other topics' syncs.
        put(&log, 0, 0, "orders", 0, sync(0, 0));
        put(&log, 0, 1, "payments", 0, sync(5, 9));
        put(&log, 0, 2, "orders", 0, sync(100, 98));
        put(&log, 1, 0, "orders", 1, sync(40, 40));
        // The same old-side offset synced again: the later one is kept.
        put(&log, 1, 2, "orders", 1, sync(40, 41));
        let syncs = OffsetSyncs::read(&log, &t, "orders").unwrap();
        assert_eq!(syncs.len(), 3);
        assert_eq!(syncs.partitions().collect::<Vec<_>>(), [0, 1]);
        assert_eq!(syncs.exact(0, 100), Some(98));
        assert_eq!(
            syncs.exact(0, 50),
            None,
            "between two syncs, nothing is exact"
        );
        assert_eq!(syncs.exact(1, 40), Some(41));
        assert_eq!(syncs.exact(2, 0), None);
        assert_eq!(syncs.at_or_after(0, 1), Some(sync(100, 98)));
        assert_eq!(syncs.at_or_after(0, 100), Some(sync(100, 98)));
        assert_eq!(syncs.at_or_after(0, 101), None);
        // Another topic's syncs, and a cluster with no syncs topic.
        assert_eq!(
            OffsetSyncs::read(&log, &t, "payments").unwrap().exact(0, 5),
            Some(9)
        );
        assert!(OffsetSyncs::read(&log, "none", "orders")
            .unwrap()
            .is_empty());
    }

    #[test]
    fn a_tombstone_forgets_what_its_key_held_before_it() {
        let log = MemLog::new("old");
        let t = syncs_topic("new");
        put(&log, 0, 0, "orders", 0, sync(10, 10));
        put(&log, 0, 1, "orders", 1, sync(10, 12));
        let (key, _) = encode("orders", 0, sync(0, 0));
        log.push(&TopicPartition::new(&t, 0), record(2, Some(key), None));
        put(&log, 0, 3, "orders", 0, sync(30, 29));
        let syncs = OffsetSyncs::read(&log, &t, "orders").unwrap();
        assert_eq!(syncs.exact(0, 10), None, "deleted by the tombstone");
        assert_eq!(syncs.exact(0, 30), Some(29), "written after it");
        assert_eq!(syncs.exact(1, 10), Some(12), "another key");
        // A record with no key is no sync, and a tombstone whose key is not a sync's neither.
        let keyless = MemLog::new("old");
        keyless.push(
            &TopicPartition::new(&t, 0),
            record(0, None, Some(vec![0; 16])),
        );
        let err = OffsetSyncs::read(&keyless, &t, "orders")
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("at offset 0 is not a MirrorMaker 2 offset sync: it has no key"),
            "{err}"
        );
        log.push(&TopicPartition::new(&t, 0), record(4, Some(vec![1]), None));
        assert!(OffsetSyncs::read(&log, &t, "orders").is_err());
    }

    #[test]
    fn a_syncs_topic_holding_something_else_fails_the_read_naming_where() {
        let log = MemLog::new("old");
        let t = syncs_topic("new");
        put(&log, 0, 0, "orders", 0, sync(0, 0));
        log.push(
            &TopicPartition::new(&t, 0),
            record(1, Some(b"{\"a\":1}".to_vec()), Some(b"x".to_vec())),
        );
        let err = OffsetSyncs::read(&log, &t, "orders")
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("mm2-offset-syncs.new.internal[0] at offset 1 is not a MirrorMaker 2"),
            "{err}"
        );
        assert!(err.starts_with("the old side"), "{err}");
    }
}
