//! Comparing a range of the old side with its copy, for the two kinds of copy.
//!
//! Both comparisons are pure: they take the records of one range from each side and return
//! what they found. Neither returns a key or a value, only where a difference is and which
//! part differs.

use std::collections::{BTreeSet, HashSet};

use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use crate::log::{Log, TopicPartition};
use crate::record::{Digest, Record};
use crate::Result;

/// How far ahead a translated copy is searched to line the two sides up again after a record
/// that was lost or repeated.
pub const LOOKAHEAD: usize = 64;

/// What a check can find wrong.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    /// The record is on both sides, and a part of it differs.
    Differs,
    /// The old side has the record and the new side does not.
    MissingOnNew,
    /// The new side has a record the old side does not.
    MissingOnOld,
    /// A translated copy: the old record was not found on the new side at all.
    NoAnchor,
    /// A translated copy: records the old side has are absent from the sequence.
    Lost,
    /// A translated copy: records appear again.
    Repeated,
    /// A translated copy: records the old side does not have at that place.
    Foreign,
    /// A translated copy: the offset gap changed between two ranges.
    Drift,
    /// The old side let go of records the copy had not reached.
    Hole,
    /// A consumer group stands past where it stood on the old side: it would skip records.
    GroupAhead,
    /// A consumer group has no position on the new side.
    GroupMissing,
    /// The topic has another number of partitions.
    Partitions,
    /// The topic is compacted on one side and not on the other.
    CleanupPolicy,
    /// A schema id resolves to another schema, or to none.
    Schema,
}

/// One thing found wrong. It names a place, never a record's contents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Finding {
    pub kind: Kind,
    pub topic: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub old_offset: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_offset: Option<i64>,
    /// How many records the finding covers.
    #[serde(default = "one")]
    pub records: u64,
    pub detail: String,
}

fn one() -> u64 {
    1
}

impl Finding {
    pub fn at(kind: Kind, tp: &TopicPartition, old: Option<i64>, new: Option<i64>) -> Finding {
        Finding {
            kind,
            topic: tp.topic.clone(),
            partition: Some(tp.partition),
            old_offset: old,
            new_offset: new,
            records: 1,
            detail: String::new(),
        }
    }
    pub fn detail(mut self, detail: impl Into<String>) -> Finding {
        self.detail = detail.into();
        self
    }
    pub fn records(mut self, records: u64) -> Finding {
        self.records = records;
        self
    }
}

/// What comparing one range found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Compared {
    /// Records found equal on both sides.
    pub equal: u64,
    /// Records that could not be judged: on one side only, in a compacted topic.
    pub unverified: u64,
    pub findings: Vec<Finding>,
    /// A digest over the digests of the records found equal, in order: two runs that saw the
    /// same bytes in a range have the same one.
    pub digest: Option<Digest>,
    /// Schema ids the old side's records carry.
    pub schema_ids: BTreeSet<u32>,
    /// Whether the offsets of either side skipped a number.
    pub gaps: bool,
    /// A translated copy: the old and new offsets of the first record matched.
    pub anchor: Option<(i64, i64)>,
    /// A translated copy: old records past where the new side ends.
    pub beyond: u64,
    /// A translated copy: the new side's offset just past the last record the walk took
    /// (matched, repeated, foreign or different), where the next old records go on.
    pub next_new: Option<i64>,
}

/// What the comparisons need to know.
#[derive(Debug, Clone, Copy)]
pub struct Rules {
    /// Whether timestamps must be equal.
    pub timestamps: bool,
    /// Whether the topic is compacted: a record on one side only is then not a difference.
    pub compacted: bool,
}

fn has_gaps(records: &[Record]) -> bool {
    records.windows(2).any(|w| w[1].offset != w[0].offset + 1)
}

struct Roll(Sha256, u64);

impl Roll {
    fn new() -> Self {
        Roll(Sha256::new(), 0)
    }
    fn add(&mut self, d: &Digest) {
        self.0.update(d);
        self.1 += 1;
    }
    fn finish(self) -> Option<Digest> {
        (self.1 > 0).then(|| self.0.finalize().into())
    }
}

/// Compare a range of a copy that keeps offsets: `old` and `new` are each side's records at
/// offsets `from..to`.
pub fn preserved(tp: &TopicPartition, old: &[Record], new: &[Record], rules: Rules) -> Compared {
    let mut out = Compared {
        gaps: has_gaps(old) || has_gaps(new),
        ..Compared::default()
    };
    let mut roll = Roll::new();
    let (mut i, mut j) = (0, 0);
    while i < old.len() || j < new.len() {
        let (o, n) = (old.get(i), new.get(j));
        match (o, n) {
            (Some(o), Some(n)) if o.offset == n.offset => {
                if let Some(id) = o.schema_id() {
                    out.schema_ids.insert(id);
                }
                match o.first_difference(n, rules.timestamps) {
                    None => {
                        out.equal += 1;
                        roll.add(&o.digest(rules.timestamps));
                    }
                    Some(part) => out.findings.push(
                        Finding::at(Kind::Differs, tp, Some(o.offset), Some(n.offset))
                            .detail(format!("the {} differs", part.name())),
                    ),
                }
                i += 1;
                j += 1;
            }
            (Some(o), n) if n.map_or(true, |n| o.offset < n.offset) => {
                if rules.compacted {
                    out.unverified += 1;
                } else {
                    out.findings
                        .push(Finding::at(Kind::MissingOnNew, tp, Some(o.offset), None));
                }
                i += 1;
            }
            (_, Some(n)) => {
                if rules.compacted {
                    out.unverified += 1;
                } else {
                    out.findings
                        .push(Finding::at(Kind::MissingOnOld, tp, None, Some(n.offset)));
                }
                j += 1;
            }
            (_, None) => unreachable!("one side has a record while the loop runs"),
        }
    }
    out.digest = roll.finish();
    out
}

/// Find `record` (a record of one side) on `log` (the other side): pick a place to start,
/// and read up to `window` records from there for one with the same digest.
///
/// The place is the first offset at the record's timestamp, when timestamps are compared.
/// When they are not (the copy re-stamped the topic), time says nothing, and the search
/// starts half a window before `hint`, where the record is expected from what was matched
/// before; with no hint, at the start of the partition.
pub fn find_anchor(
    log: &dyn Log,
    tp: &TopicPartition,
    record: &Record,
    window: u64,
    timestamps: bool,
    hint: Option<i64>,
) -> Result<Option<i64>> {
    let window = window.max(1);
    let start = if timestamps {
        log.offset_for_time(tp, record.timestamp_ms)?
    } else {
        Some(hint.map_or(i64::MIN, |h| h.saturating_sub(window as i64 / 2)))
    };
    let Some(mut from) = start else {
        return Ok(None);
    };
    let want = record.digest(timestamps);
    let mut left = window as usize;
    while left > 0 {
        let batch = log.fetch(tp, from, left.min(1_000))?;
        let Some(last) = batch.last() else {
            return Ok(None);
        };
        if let Some(hit) = batch.iter().find(|r| r.digest(timestamps) == want) {
            return Ok(Some(hit.offset));
        }
        left = left.saturating_sub(batch.len());
        from = last.offset + 1;
    }
    Ok(None)
}

/// Compare a range of a copy that does not keep offsets. `old` is the old side's range;
/// `new` starts at the record matching `old[0]` (the anchor) and runs past the range by a few
/// times [`LOOKAHEAD`]. `new_ended` says whether `new` stops because the new side does.
///
/// The two are walked together. Where they stop matching, the old record is looked for a
/// little further on the new side (records between are repeats, or foreign), then the new
/// record a little further on the old side (records between were lost); failing both, the
/// record at that place differs.
pub fn translated(
    tp: &TopicPartition,
    old: &[Record],
    new: &[Record],
    new_ended: bool,
    rules: Rules,
) -> Compared {
    translated_realigning(tp, old, new, new_ended, rules, &mut |_, _| None)
}

/// Where the new side takes up the old side's records again after going back: the new
/// side's offset of the old record that was expected, and the new side's records from there
/// (some way past the rest of the range, as `new` is), and whether they stop because the new
/// side does.
pub struct Realigned {
    pub at: i64,
    pub records: Vec<Record>,
    pub ended: bool,
    /// Of the records the new side holds from the one the walk stood at up to `at`, those
    /// equal to the old records they repeat, in order. Offsets can have gaps (a transaction's
    /// markers), so these are counted, not taken from the offsets.
    pub repeated: u64,
    /// The rest of them: records in the block that are not the old records they stand for.
    pub other: u64,
}

/// [`translated`], with a way past a long repeat. A copy that starts again from an earlier
/// place (a link restarted before it committed where it was) repeats a block longer than the
/// walk looks ahead, and every record to the range's end would be called different. So before
/// calling a record different, the walk asks `realign` with the old record it expected and the
/// new record it found. `realign` reads the logs (this module does not): when the new record
/// is an earlier one of the old side, it says where the expected record is on the new side,
/// and the records from there. What stands between is counted as repeated, and the walk
/// carries on from there.
pub fn translated_realigning(
    tp: &TopicPartition,
    old: &[Record],
    new: &[Record],
    new_ended: bool,
    rules: Rules,
    realign: &mut dyn FnMut(&Record, &Record) -> Option<Realigned>,
) -> Compared {
    if rules.compacted {
        return translated_compacted(tp, old, new, new_ended, rules);
    }
    let mut new_ended = new_ended;
    let mut new: std::borrow::Cow<'_, [Record]> = std::borrow::Cow::Borrowed(new);
    let mut out = Compared {
        gaps: has_gaps(old) || has_gaps(&new),
        anchor: old
            .first()
            .zip(new.first())
            .map(|(o, n)| (o.offset, n.offset)),
        ..Compared::default()
    };
    let od: Vec<Digest> = old.iter().map(|r| r.digest(rules.timestamps)).collect();
    let mut nd: Vec<Digest> = new.iter().map(|r| r.digest(rules.timestamps)).collect();
    let mut seen: HashSet<Digest> = HashSet::new();
    let mut roll = Roll::new();
    let (mut i, mut j) = (0, 0);
    while i < old.len() {
        if let Some(id) = old[i].schema_id() {
            out.schema_ids.insert(id);
        }
        if j >= new.len() {
            if new_ended {
                // The copy has not reached these yet: that is lag, and the ends say how much.
                out.beyond = (old.len() - i) as u64;
            } else {
                out.findings.push(
                    Finding::at(Kind::NoAnchor, tp, Some(old[i].offset), None)
                        .records((old.len() - i) as u64)
                        .detail("the two sides could not be lined up again in this range"),
                );
            }
            break;
        }
        if od[i] == nd[j] {
            out.equal += 1;
            roll.add(&od[i]);
            seen.insert(od[i]);
            i += 1;
            j += 1;
            continue;
        }
        // Is the old record a little further on? Then what stands before it is extra.
        let ahead_new = nd[j + 1..]
            .iter()
            .take(LOOKAHEAD)
            .position(|d| *d == od[i])
            .map(|k| k + 1);
        if let Some(k) = ahead_new {
            let repeated = nd[j..j + k].iter().filter(|d| seen.contains(*d)).count() as u64;
            if repeated > 0 {
                out.findings.push(
                    Finding::at(Kind::Repeated, tp, Some(old[i].offset), Some(new[j].offset))
                        .records(repeated)
                        .detail("records the copy already held appear again"),
                );
            }
            if k as u64 > repeated {
                out.findings.push(
                    Finding::at(Kind::Foreign, tp, Some(old[i].offset), Some(new[j].offset))
                        .records(k as u64 - repeated)
                        .detail("records the old side does not have at this place"),
                );
            }
            j += k;
            continue;
        }
        // Is the new record a little further on the old side? Then the copy skipped some.
        let ahead_old = od[i + 1..]
            .iter()
            .take(LOOKAHEAD)
            .position(|d| *d == nd[j])
            .map(|k| k + 1);
        if let Some(k) = ahead_old {
            out.findings.push(
                Finding::at(Kind::Lost, tp, Some(old[i].offset), Some(new[j].offset))
                    .records(k as u64)
                    .detail("records of the old side are absent from the copy"),
            );
            i += k;
            continue;
        }
        // Did the copy go back, and repeat more than the walk looks ahead? Then the old record
        // is further on, and what stands before it is repeated.
        if let Some(r) = realign(&old[i], &new[j]) {
            if r.at > new[j].offset && r.records.first().map(|f| f.offset) == Some(r.at) {
                if r.repeated > 0 {
                    out.findings.push(
                        Finding::at(Kind::Repeated, tp, Some(old[i].offset), Some(new[j].offset))
                            .records(r.repeated)
                            .detail(
                                "the copy went back to an earlier record and holds these again",
                            ),
                    );
                }
                if r.other > 0 {
                    out.findings.push(
                        Finding::at(Kind::Foreign, tp, Some(old[i].offset), Some(new[j].offset))
                            .records(r.other)
                            .detail(
                                "records in the block the copy holds again that are not the old \
                                 side's records they stand for",
                            ),
                    );
                }
                // Offsets with no record among them, in the block or in what follows it: the
                // offset gap is then not a count.
                if r.repeated + r.other != (r.at - new[j].offset) as u64 || has_gaps(&r.records) {
                    out.gaps = true;
                }
                nd = r
                    .records
                    .iter()
                    .map(|x| x.digest(rules.timestamps))
                    .collect();
                new = std::borrow::Cow::Owned(r.records);
                new_ended = r.ended;
                j = 0;
                continue;
            }
        }
        let part = old[i]
            .first_difference(&new[j], rules.timestamps)
            .map_or("record", |p| p.name());
        out.findings.push(
            Finding::at(Kind::Differs, tp, Some(old[i].offset), Some(new[j].offset))
                .detail(format!("the {part} differs")),
        );
        i += 1;
        j += 1;
    }
    out.next_new = j
        .checked_sub(1)
        .and_then(|k| new.get(k))
        .map(|r| r.offset + 1);
    out.digest = roll.finish();
    out
}

/// A translated copy of a compacted topic. Each side's cleaner removes records at its own
/// pace, so a record on one side only is not a difference, as for a copy that keeps offsets;
/// and the two sides cannot be walked record by record. The records both hold are in the
/// same order on both, so they are matched in order by digest; every other record is
/// unverified.
///
/// The limit of a sample: with offsets translated, a record changed on the way cannot be told
/// from one compacted away, so neither is a finding. Only the complete check, key by key,
/// settles a compacted topic copied this way.
fn translated_compacted(
    _tp: &TopicPartition,
    old: &[Record],
    new: &[Record],
    _new_ended: bool,
    rules: Rules,
) -> Compared {
    let mut out = Compared {
        gaps: true,
        anchor: old
            .first()
            .zip(new.first())
            .map(|(o, n)| (o.offset, n.offset)),
        ..Compared::default()
    };
    let nd: Vec<Digest> = new.iter().map(|r| r.digest(rules.timestamps)).collect();
    // Every place each digest is at on the new side, in order: equal records may repeat
    // (with timestamps left out, two records can be the same bytes).
    let mut at: std::collections::HashMap<Digest, Vec<usize>> = std::collections::HashMap::new();
    for (k, d) in nd.iter().enumerate() {
        at.entry(*d).or_default().push(k);
    }
    let mut roll = Roll::new();
    let mut j = 0;
    for o in old {
        if let Some(id) = o.schema_id() {
            out.schema_ids.insert(id);
        }
        let d = o.digest(rules.timestamps);
        let next = at
            .get(&d)
            .and_then(|places| places.get(places.partition_point(|k| *k < j)).copied());
        match next {
            Some(k) => {
                out.equal += 1;
                roll.add(&d);
                j = k + 1;
            }
            // On one side only, or not copied yet: unverified either way. (The ends say how
            // far behind the copy is.)
            None => out.unverified += 1,
        }
    }
    out.digest = roll.finish();
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const RULES: Rules = Rules {
        timestamps: true,
        compacted: false,
    };

    fn tp() -> TopicPartition {
        TopicPartition::new("t", 0)
    }

    fn rec(offset: i64, n: i64) -> Record {
        Record {
            offset,
            timestamp_ms: 1_000 + n,
            key: Some(format!("k{n}").into_bytes()),
            value: Some(format!("v{n}").into_bytes()),
            headers: vec![("trace".into(), Some(n.to_string().into_bytes()))],
        }
    }

    fn run(from: i64, to: i64, shift: i64) -> Vec<Record> {
        (from..to).map(|n| rec(n + shift, n)).collect()
    }

    fn kinds(c: &Compared) -> Vec<(Kind, u64)> {
        c.findings.iter().map(|f| (f.kind, f.records)).collect()
    }

    #[test]
    fn an_exact_copy_is_equal_and_its_digest_repeats() {
        let (old, new) = (run(0, 50, 0), run(0, 50, 0));
        let a = preserved(&tp(), &old, &new, RULES);
        assert_eq!((a.equal, a.findings.len(), a.gaps), (50, 0, false));
        assert_eq!(a.digest, preserved(&tp(), &old, &new, RULES).digest);
        assert!(a.digest.is_some());
    }

    #[test]
    fn each_part_that_differs_is_named_and_no_content_is_printed() {
        let old = run(0, 4, 0);
        let mut new = run(0, 4, 0);
        new[0].key = Some(b"secret-key".to_vec());
        new[1].value = Some(b"secret-value".to_vec());
        new[2].headers.clear();
        new[3].timestamp_ms += 1;
        let c = preserved(&tp(), &old, &new, RULES);
        let details: Vec<&str> = c.findings.iter().map(|f| f.detail.as_str()).collect();
        assert_eq!(
            details,
            [
                "the key differs",
                "the value differs",
                "the headers differs",
                "the timestamp differs"
            ]
        );
        assert_eq!(c.equal, 0);
        assert!(!format!("{:?}", c.findings).contains("secret"));
        // With timestamps left out, the last one is equal.
        let lax = Rules {
            timestamps: false,
            ..RULES
        };
        assert_eq!(preserved(&tp(), &old, &new, lax).equal, 1);
    }

    #[test]
    fn a_record_on_one_side_only_is_missing_unless_the_topic_is_compacted() {
        let old = run(0, 6, 0);
        let mut new = run(0, 6, 0);
        new.remove(2);
        let mut extra = run(0, 6, 0);
        extra.push(rec(9, 9));
        let c = preserved(&tp(), &old, &new, RULES);
        assert_eq!(kinds(&c), [(Kind::MissingOnNew, 1)]);
        assert_eq!(c.findings[0].old_offset, Some(2));
        assert!(c.gaps);
        assert_eq!(
            kinds(&preserved(&tp(), &old, &extra, RULES)),
            [(Kind::MissingOnOld, 1)]
        );

        let compacted = Rules {
            compacted: true,
            ..RULES
        };
        let c = preserved(&tp(), &old, &new, compacted);
        assert_eq!((c.equal, c.unverified, c.findings.len()), (5, 1, 0));
    }

    #[test]
    fn a_translated_copy_is_equal_at_other_offsets() {
        let c = translated(
            &tp(),
            &run(100, 150, 0),
            &run(100, 160, 7_000),
            false,
            RULES,
        );
        assert_eq!((c.equal, c.findings.len()), (50, 0));
        assert_eq!(c.anchor, Some((100, 7_100)));
    }

    #[test]
    fn a_repeated_batch_a_lost_record_and_a_changed_one_are_told_apart() {
        let old = run(0, 40, 0);

        // The copy wrote records 10..15 twice.
        let mut new = run(0, 15, 500);
        new.extend(run(10, 60, 505));
        let c = translated(&tp(), &old, &new, false, RULES);
        assert_eq!(kinds(&c), [(Kind::Repeated, 5)]);
        assert_eq!(c.equal, 40);

        // The copy skipped record 20.
        let mut new = run(0, 20, 500);
        new.extend(run(21, 60, 499));
        let c = translated(&tp(), &old, &new, false, RULES);
        assert_eq!(kinds(&c), [(Kind::Lost, 1)]);
        assert_eq!((c.findings[0].old_offset, c.equal), (Some(20), 39));

        // Record 30 was changed on the way.
        let mut new = run(0, 60, 500);
        new[30].value = Some(b"other".to_vec());
        let c = translated(&tp(), &old, &new, false, RULES);
        assert_eq!(kinds(&c), [(Kind::Differs, 1)]);
        assert_eq!(
            (c.findings[0].detail.as_str(), c.equal),
            ("the value differs", 39)
        );

        // A record that is not the old side's stands in the copy.
        let mut new = run(0, 60, 500);
        new.insert(5, rec(9_999, 9_999));
        let c = translated(&tp(), &old, &new, false, RULES);
        assert_eq!(kinds(&c), [(Kind::Foreign, 1)]);
        assert_eq!(c.equal, 40);
    }

    #[test]
    fn a_copy_that_ends_early_is_behind_not_wrong() {
        let c = translated(&tp(), &run(0, 40, 0), &run(0, 25, 9), true, RULES);
        assert_eq!((c.equal, c.beyond, c.findings.len()), (25, 15, 0));
        // The same shortfall with more of the new side unread is a failure to line up.
        let c = translated(&tp(), &run(0, 40, 0), &run(0, 25, 9), false, RULES);
        assert_eq!(kinds(&c), [(Kind::NoAnchor, 15)]);
    }

    #[test]
    fn a_compacted_translated_copy_matches_records_that_repeat() {
        // With timestamps left out, two records can be the same bytes.
        let lax = Rules {
            timestamps: false,
            compacted: true,
        };
        let mut a = rec(0, 1);
        a.headers.clear();
        let mut a2 = a.clone();
        a2.offset = 1;
        a2.timestamp_ms += 5;
        let b = rec(2, 2);
        let old = vec![a.clone(), a2.clone(), b.clone()];
        let new: Vec<Record> = old
            .iter()
            .map(|r| Record {
                offset: r.offset + 100,
                ..r.clone()
            })
            .collect();
        let c = translated(&tp(), &old, &new, true, lax);
        assert_eq!((c.equal, c.unverified, c.findings.len()), (3, 0, 0));
    }
}
