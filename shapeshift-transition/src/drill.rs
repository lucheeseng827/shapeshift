//! The drill: a run that shows a fault at a known rate is caught, on the stream being
//! refereed. [`Drilled`] wraps the new side and alters, by a seed, a known share of the records
//! the referee reads from it, as they are read. The cluster is not touched: [`Log`] has no
//! method that writes, and this wraps one.
//!
//! Which records are altered is [`altered`]: a pure function of the seed, the partition and the
//! offset, so the records a drill alters are known before the run, and a test can name every
//! one of them without reading the run's output. A drill's run is marked as one in its journal
//! and its report, and is never `proven` (see [`mod@crate::check`]).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::log::{Bounds, Log, Subject, TopicPartition};
use crate::record::Record;
use crate::{Error, Result};

/// The byte a drill appends to the value of a record it alters (a null value becomes this one
/// byte).
pub const MARK: u8 = 0xd5;

/// The parts a share is counted in: a drill alters whole parts per billion of the records.
const PARTS: u64 = 1_000_000_000;

/// A drill: the share of the new side's records altered as they are read, and the seed that
/// chooses them.
///
/// A drill counts its share in whole parts per billion ([`Drill::parts`]): which records it
/// alters, how two drills compare, and the drill a journal holds all go by that count. A float
/// read back from a journal's text can differ from the one written in its last bit, and the
/// count it rounds to does not, so a drill carried on alters the same records and is never
/// refused its own journal.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Drill {
    /// In (0, 1], at least one part per billion: each record is altered with this chance,
    /// independently of every other.
    pub share: f64,
    /// The seed that chooses the records. `None` in [`crate::Options`] takes the run's seed;
    /// a journal and a report always hold the seed used.
    pub seed: Option<u64>,
}

/// Two drills are the same drill when they alter the same parts per billion with the same
/// seed.
impl PartialEq for Drill {
    fn eq(&self, other: &Self) -> bool {
        self.parts() == other.parts() && self.seed == other.seed
    }
}

impl Eq for Drill {}

impl Drill {
    pub fn new(share: f64, seed: Option<u64>) -> Self {
        Drill { share, seed }
    }

    /// A share in (0, 1] of at least one part per billion, or the reason it is not one.
    pub fn validate(&self) -> Result<()> {
        if self.share.is_finite() && self.share <= 1.0 && parts_of(self.share) >= 1 {
            Ok(())
        } else {
            Err(Error::Spec(format!(
                "a drill's share is a fraction in (0, 1] of at least 0.000000001 (one in a \
                 billion), not {}",
                self.share
            )))
        }
    }

    /// The share in whole parts per billion, as the drill uses it.
    pub fn parts(&self) -> u64 {
        parts_of(self.share)
    }

    /// The drill as a journal holds it: the seed settled (the run's, when none was given), and
    /// the share as its parts per billion give it.
    pub(crate) fn settled(&self, run_seed: u64) -> Drill {
        Drill {
            share: self.parts() as f64 / PARTS as f64,
            seed: Some(self.seed.unwrap_or(run_seed)),
        }
    }

    /// The seed used: the drill's own, or `run_seed`.
    pub fn seed_or(&self, run_seed: u64) -> u64 {
        self.seed.unwrap_or(run_seed)
    }
}

/// Whether a drill of `share` with `seed` alters the record at `offset` of `tp`.
///
/// A 64-bit hash of the seed, the topic, the partition and the offset (FNV-1a over the topic's
/// name, then SplitMix64's mix of each of the others in turn) is below `share` × 2^64. Each
/// record is so altered with the chance `share`, independently of every other and of the plan
/// a run draws. It is not a cryptographic hash, and needs not be: it only has to spread.
pub fn altered(seed: u64, tp: &TopicPartition, offset: i64, share: f64) -> bool {
    chosen(place(seed, tp), offset, threshold(share))
}

/// What [`altered`] hashes for a partition, before the offset.
fn place(seed: u64, tp: &TopicPartition) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in tp.topic.as_bytes() {
        h = (h ^ u64::from(*b)).wrapping_mul(0x0100_0000_01b3);
    }
    mix(mix(h ^ seed) ^ u64::from(tp.partition as u32))
}

fn chosen(place: u64, offset: i64, threshold: u128) -> bool {
    u128::from(mix(place ^ offset as u64)) < threshold
}

/// SplitMix64's mix of one number.
fn mix(z: u64) -> u64 {
    let z = z.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    let z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// `share` in whole parts per billion: rounded, and held to `0..=PARTS`.
fn parts_of(share: f64) -> u64 {
    if share.is_nan() || share <= 0.0 {
        0
    } else if share >= 1.0 {
        PARTS
    } else {
        ((share * PARTS as f64).round() as u64).min(PARTS)
    }
}

/// The share's parts per billion × 2^64 / 10^9, in integers: so that every 64-bit number is
/// below it at a share of 1, and two drills of the same parts alter the same records.
fn threshold(share: f64) -> u128 {
    (u128::from(parts_of(share)) << 64) / u128::from(PARTS)
}

/// A record as a drill alters it: its value with [`MARK`] appended, or, when null, [`MARK`]
/// alone. Its key, headers and timestamp are left as they are.
pub fn alter(r: &mut Record) {
    match &mut r.value {
        Some(v) => v.push(MARK),
        None => r.value = Some(vec![MARK]),
    }
}

/// The new side under a drill: every method is the inner side's, but [`Log::fetch`] returns
/// the records [`altered`] chooses altered.
pub struct Drilled<'a> {
    inner: &'a dyn Log,
    share: f64,
    seed: u64,
}

impl<'a> Drilled<'a> {
    /// `inner` drilled with `share` and `seed`.
    pub fn new(inner: &'a dyn Log, share: f64, seed: u64) -> Self {
        Drilled { inner, share, seed }
    }
}

impl Log for Drilled<'_> {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn topics(&self) -> Result<Vec<String>> {
        self.inner.topics()
    }
    fn partitions(&self, topic: &str) -> Result<Vec<i32>> {
        self.inner.partitions(topic)
    }
    fn bounds(&self, tp: &TopicPartition) -> Result<Bounds> {
        self.inner.bounds(tp)
    }
    /// The inner side's records, those [`altered`] chooses altered.
    fn fetch(&self, tp: &TopicPartition, from: i64, max: usize) -> Result<Vec<Record>> {
        let mut records = self.inner.fetch(tp, from, max)?;
        let (place, threshold) = (place(self.seed, tp), threshold(self.share));
        for r in &mut records {
            if chosen(place, r.offset, threshold) {
                alter(r);
            }
        }
        Ok(records)
    }
    fn offset_for_time(&self, tp: &TopicPartition, timestamp_ms: i64) -> Result<Option<i64>> {
        self.inner.offset_for_time(tp, timestamp_ms)
    }
    fn groups(&self) -> Result<Vec<String>> {
        self.inner.groups()
    }
    fn committed(&self, group: &str, tp: &TopicPartition) -> Result<Option<i64>> {
        self.inner.committed(group, tp)
    }
    fn settings(&self, topic: &str) -> Result<BTreeMap<String, String>> {
        self.inner.settings(topic)
    }
    fn schema(&self, id: u32) -> Result<Option<String>> {
        self.inner.schema(id)
    }
    fn subject(&self, subject: &str) -> Result<Option<Subject>> {
        self.inner.subject(subject)
    }
    fn resolves_schemas(&self) -> bool {
        self.inner.resolves_schemas()
    }
    fn lists_subjects(&self) -> bool {
        self.inner.lists_subjects()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::MemLog;

    fn r(o: i64, value: Option<Vec<u8>>) -> Record {
        Record {
            offset: o,
            timestamp_ms: o,
            key: Some(vec![7]),
            value,
            headers: Vec::new(),
        }
    }

    #[test]
    fn a_drill_alters_the_records_its_seed_chooses_and_nothing_else() {
        let log = MemLog::new("new");
        let tp = TopicPartition::new("orders", 0);
        for o in 0..2_000 {
            log.push(&tp, r(o, (o % 5 != 0).then(|| vec![1, 2, 3])));
        }
        let d = Drilled::new(&log, 0.1, 42);
        let read = d.fetch(&tp, 0, 2_000).unwrap();
        let plain = log.fetch(&tp, 0, 2_000).unwrap();
        let mut n = 0;
        for (a, b) in read.iter().zip(&plain) {
            if altered(42, &tp, b.offset, 0.1) {
                n += 1;
                assert_ne!(a.value, b.value);
                assert_eq!((a.key.clone(), a.offset), (b.key.clone(), b.offset));
            } else {
                assert_eq!(a, b);
            }
        }
        // 200 expected, give or take 40 (three deviations).
        assert!((160..=240).contains(&n), "{n}");
        // The same seed chooses the same records; another seed others.
        assert_eq!(d.fetch(&tp, 0, 2_000).unwrap(), read);
        assert_ne!(
            Drilled::new(&log, 0.1, 43).fetch(&tp, 0, 2_000).unwrap(),
            read
        );
        // Everything but `fetch` is the inner side's.
        assert_eq!(d.bounds(&tp).unwrap(), log.bounds(&tp).unwrap());
        assert_eq!(d.topics().unwrap(), vec!["orders"]);
    }

    #[test]
    fn a_share_of_one_alters_every_record_and_a_share_out_of_range_is_refused() {
        let tp = TopicPartition::new("t", 3);
        assert!((0..1_000).all(|o| altered(1, &tp, o, 1.0)));
        assert!((0..1_000).all(|o| !altered(1, &tp, o, 0.0)));
        for bad in [0.0, -0.5, 1.5, f64::NAN, f64::INFINITY] {
            assert!(Drill::new(bad, None).validate().is_err(), "{bad}");
        }
        assert!(Drill::new(1.0, None).validate().is_ok());
        let mut rec = r(0, None);
        alter(&mut rec);
        assert_eq!(rec.value, Some(vec![MARK]));
        // Below one part per billion is no drill at all.
        assert!(Drill::new(1e-12, None).validate().is_err());
        assert!(Drill::new(1e-9, None).validate().is_ok());
    }

    #[test]
    fn a_drill_read_back_from_its_journal_is_the_same_drill_and_alters_the_same_records() {
        // Shares of every size, many with digits a float does not hold exactly: each, settled
        // as a journal holds it, written as JSON and read back, is the same drill, with the
        // same threshold, whatever the read rounded.
        let tp = TopicPartition::new("t", 0);
        let mut x: u64 = 0x2545_f491_4f6c_dd1d;
        for i in 0..20_000u64 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let share = match i % 4 {
                0 => (x >> 11) as f64 / (1u64 << 53) as f64,
                1 => 1.0 / (1 + x % 1_000_000) as f64,
                2 => (x % 1_000_000_000) as f64 * 1e-9 + 1e-9,
                _ => 0.1 + (i as f64) * 1e-7,
            };
            let d = Drill::new(share.min(1.0), Some(7));
            if d.validate().is_err() {
                continue;
            }
            let held = d.settled(7);
            let back: Drill = serde_json::from_str(&serde_json::to_string(&held).unwrap()).unwrap();
            assert_eq!(back, held, "{share}");
            assert_eq!(back.parts(), d.parts(), "{share}");
            assert_eq!(threshold(back.share), threshold(d.share), "{share}");
            assert_eq!(
                (0..64)
                    .map(|o| altered(7, &tp, o, back.share))
                    .collect::<Vec<_>>(),
                (0..64)
                    .map(|o| altered(7, &tp, o, d.share))
                    .collect::<Vec<_>>(),
                "{share}"
            );
        }
    }
}
