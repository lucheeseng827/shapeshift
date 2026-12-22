//! The run: from two sides and a spec to a verdict, resumable from its journal.
//!
//! A run is a sequence of steps, each of which ends in one journal entry:
//!
//! 1. **`begin`**: both sides' bounds, what they overlap in, the settings, and the seed. The
//!    plan is a pure function of this entry, so a resumed run has the same plan.
//! 2. **`range`**, once for each range of the plan: the two sides' records compared.
//! 3. **`groups`** and **`schemas`**.
//! 4. **`verdict`**: the ends read twice (is the old side fenced?), the last records before
//!    the mark compared when it is, and the state.
//!
//! A run that finds its journal already holding a step does not repeat it. A run killed at
//! any point leaves a journal that the next run continues.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::PathBuf;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::compare::{self, find_anchor, Compared, Finding, Kind, Rules, LOOKAHEAD};
use crate::drill::{Drill, Drilled};
use crate::journal::{Entry, Journal};
use crate::log::{Bounds, Log, TopicPartition};
use crate::plan::{self, Range, Why};
use crate::record::{hex, Digest, Record};
use crate::spec::{matches, Offsets, Records, TransitionSpec};
use crate::{Error, Result};

/// How many records one read asks a side for.
const FETCH: usize = 1_000;
/// How often a range is read again because a side let go of records while it was read.
const RANGE_TRIES: usize = 3;
/// How many schema ids one run resolves.
const MAX_SCHEMA_IDS: usize = 1_000;

/// How many subjects one run compares (two a topic).
const MAX_SUBJECTS: usize = 2_000;
/// A translated copy: how many of a range's first records are tried as its anchor.
const ANCHOR_TRIES: usize = 16;
/// How many records past the mark on the new side are counted exactly. Past it, a run says
/// "at least".
const PAST_MARK_MOST: i64 = 1_000_000;

/// What a check found the transition to be.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum State {
    /// The new side is further behind than `level_within`.
    Copying,
    /// Within `level_within`, and nothing found wrong.
    Level,
    /// Level, and the old side's ends held still.
    Fenced,
    /// Fenced, and the new side has everything up to the old side's ends. Never a drill's: a
    /// drill that would be proven is `fenced`.
    Proven,
    /// Something was found wrong.
    Diverged,
}

impl State {
    pub fn name(self) -> &'static str {
        match self {
            State::Copying => "copying",
            State::Level => "level",
            State::Fenced => "fenced",
            State::Proven => "proven",
            State::Diverged => "diverged",
        }
    }

    /// Whether this state is at least the one asked for.
    pub fn satisfies(self, require: Require) -> bool {
        match require {
            Require::Level => matches!(self, State::Level | State::Fenced | State::Proven),
            Require::Proven => self == State::Proven,
        }
    }
}

/// The state a caller needs before it goes on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Require {
    Level,
    Proven,
}

/// How a run is carried out.
#[derive(Debug, Clone)]
pub struct Options {
    /// The journal's file. Its directory must exist.
    pub journal: PathBuf,
    /// The seed of the sample. `None` draws one. A journal that already began keeps its own.
    pub seed: Option<u64>,
    /// Whether each journal entry is synced to the disk before the run goes on. Only a test
    /// or a measurement turns it off.
    pub durable: bool,
    /// How the run waits (between the two reads of the old side's ends).
    pub sleep: fn(Duration),
    /// A drill: a share of what is read from the new side altered as it is read, by a seed
    /// ([`crate::drill`]). Its run is marked a drill in its journal and report, and never says
    /// `proven`. A journal keeps its drill: a drill's journal is carried on only as that
    /// drill, and a check's journal never as a drill.
    pub drill: Option<Drill>,
    /// For tests: the journal's file holds no more than this many bytes, as on a disk that
    /// fills. A write past it writes what fits and fails as a full disk does.
    #[doc(hidden)]
    pub journal_limit: Option<u64>,
}

impl Options {
    pub fn new(journal: impl Into<PathBuf>) -> Self {
        Options {
            journal: journal.into(),
            seed: None,
            durable: true,
            sleep: std::thread::sleep,
            drill: None,
            journal_limit: None,
        }
    }
}

/// One partition as a run sees it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Scope {
    pub tp: TopicPartition,
    pub old: Bounds,
    pub new: Bounds,
    /// Old-side offsets `lo..hi`: what both sides held when the run began.
    pub lo: i64,
    pub hi: i64,
    pub compacted: bool,
    /// A translated copy: new offset less old offset, where the two sides first met.
    #[serde(default)]
    pub delta: i64,
    /// The highest end the new side was read at while the run began, when past `new.end`, and
    /// its end read lower than it had been then: (the highest, the lower).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_high: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_end_back: Option<(i64, i64)>,
}

/// A setting that differs between the sides. Printed, not judged.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SettingDiff {
    pub topic: String,
    pub name: String,
    pub old: Option<String>,
    pub new: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Begin {
    spec: String,
    seed: u64,
    offsets: Offsets,
    scopes: Vec<Scope>,
    findings: Vec<Finding>,
    settings: Vec<SettingDiff>,
    unverified: u64,
    /// A drill's, with the seed it used. A check's begin has none, and is written as it was
    /// before drills were: an older journal reads as a check's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    drill: Option<Drill>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct RangeEntry {
    id: String,
    topic: String,
    partition: i32,
    from: i64,
    to: i64,
    why: Option<Why>,
    equal: u64,
    unverified: u64,
    beyond: u64,
    gaps: bool,
    /// A translated copy: new offset less old offset where the range starts, and where it
    /// ends (after what the range itself found repeated or lost).
    delta_in: Option<i64>,
    delta_out: Option<i64>,
    digest: Option<String>,
    schema_ids: Vec<u32>,
    /// The first findings, in full.
    findings: Vec<Finding>,
    /// Every finding, counted in records by kind.
    by_kind: BTreeMap<Kind, u64>,
}

/// The new side's end, as the run reads it. It only grows on a sound copy; read lower than it
/// was, the new side lost records it had held (a leader elected uncleanly), which a consumer
/// of the new side may already have read.
///
/// What it learns goes into the journal before the run reads on ([`EndWatch::flush`]): a run
/// stopped at any point, and carried on after the new side changed again, still knows the
/// highest end any read saw, and any drop.
#[derive(Default)]
struct EndWatch {
    high: BTreeMap<TopicPartition, i64>,
    back: BTreeMap<TopicPartition, (i64, i64)>,
    /// What the journal already holds of them.
    said_high: BTreeMap<TopicPartition, i64>,
    said_back: BTreeSet<TopicPartition>,
}

/// A journal entry: the highest end the new side was read at, and its first drop.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct NewEnd {
    topic: String,
    partition: i32,
    high: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    back: Option<(i64, i64)>,
}

impl EndWatch {
    fn new(scopes: &[Scope], entries: &[Entry]) -> Result<EndWatch> {
        let mut w = EndWatch::default();
        for s in scopes {
            w.high
                .insert(s.tp.clone(), s.new.end.max(s.new_high.unwrap_or(i64::MIN)));
            if let Some(b) = s.new_end_back {
                w.back.insert(s.tp.clone(), b);
            }
        }
        for e in entries.iter().filter(|e| e.kind == "new_end") {
            let n: NewEnd = from_body(e)?;
            let tp = TopicPartition::new(n.topic, n.partition);
            let h = w.high.entry(tp.clone()).or_insert(n.high);
            *h = (*h).max(n.high);
            if let Some(b) = n.back {
                w.back.entry(tp).or_insert(b);
            }
        }
        w.said_high = w.high.clone();
        w.said_back = w.back.keys().cloned().collect();
        Ok(w)
    }

    /// A read of the new side's end.
    fn saw(&mut self, tp: &TopicPartition, end: i64) {
        let high = self.high.entry(tp.clone()).or_insert(end);
        if end < *high {
            let back = (*high, end);
            self.back.entry(tp.clone()).or_insert(back);
        } else {
            *high = end;
        }
    }

    /// Journal what was learned of `tp` since the journal last heard: a higher end, or a first
    /// drop. Nothing, when nothing was.
    fn flush(&mut self, journal: &mut Journal, tp: &TopicPartition) -> Result<()> {
        let Some(&high) = self.high.get(tp) else {
            return Ok(());
        };
        let grew = self.said_high.get(tp).map_or(true, |s| high > *s);
        let fell = self.back.contains_key(tp) && !self.said_back.contains(tp);
        if grew || fell {
            let entry = NewEnd {
                topic: tp.topic.clone(),
                partition: tp.partition,
                high,
                back: self.back.get(tp).copied(),
            };
            journal.append("new_end", to_body(&entry))?;
            self.said_high.insert(tp.clone(), high);
            if fell {
                self.said_back.insert(tp.clone());
            }
        }
        Ok(())
    }
}

/// The new side's end was read lower than it had been read before.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EndBack {
    pub topic: String,
    pub partition: i32,
    /// The highest end read before, and the lower one read after it.
    pub from: i64,
    pub to: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupsReport {
    /// Positions compared: one for each group and partition.
    pub checked: u64,
    /// Records groups will read a second time after the move.
    pub reading_again_records: u64,
    /// Positions that could not be compared yet: the record they point at is not copied.
    pub unjudged: u64,
    pub findings: Vec<Finding>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemasReport {
    /// Schema ids the compared records carry.
    pub seen: u64,
    /// Ids both registries resolve.
    pub checked: u64,
    /// Ids not resolved on both sides, so nothing is claimed about them: a side with no
    /// registry (and no `schemas.json`), an id the old side does not know, or past the run's
    /// cap of 1,000 ids.
    pub unresolved: u64,
    /// Subjects of the checked topics (`<topic>-key`, `<topic>-value`) the old side's registry
    /// holds, compared with the new side's.
    #[serde(default)]
    pub subjects: u64,
    /// Subjects not compared: the old side holds them and the new side has no registry, or
    /// past the run's cap of 2,000 subjects.
    #[serde(default)]
    pub subjects_unresolved: u64,
    pub findings: Vec<Finding>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionReport {
    pub topic: String,
    pub partition: i32,
    pub old: Bounds,
    pub new: Bounds,
    /// Records the new side still lacks.
    pub behind: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalRef {
    pub path: String,
    /// The hash of the journal's last entry, which stands for the whole run. Keep it: a
    /// journal with another head is not this run's.
    pub head: String,
    pub entries: u64,
}

/// What a run found. It names places, never a record's contents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Report {
    pub state: State,
    pub offsets: Offsets,
    pub seed: u64,
    /// Whether the old side's ends held still between two reads.
    pub fenced: bool,
    /// Records the new side still lacks, over every partition.
    pub behind_records: i64,
    /// Ranges read, and records found equal in them.
    pub ranges: u64,
    pub equal_records: u64,
    /// Whether the ranges covered every record both sides hold.
    pub complete: bool,
    /// With nothing found wrong in a sample: fewer than one record in this many differs, at
    /// 95% confidence. `None` when the run was complete, found something, or compared nothing.
    pub fewer_than_one_in: Option<u64>,
    /// The run compared no record (`sample.records: none`): its records are checked elsewhere,
    /// and it is never `proven`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub records_not_compared: bool,
    /// Records that could not be judged: history only the new side still holds, records a
    /// compacted topic keeps on one side only, and ranges retention overtook.
    pub unverified_records: u64,
    /// Records found wrong, by kind, and the first findings in full.
    pub findings_by_kind: BTreeMap<Kind, u64>,
    pub findings: Vec<Finding>,
    /// A translated copy: a change of the offset gap that gaps in the offsets could explain.
    pub drift_unexplained_records: u64,
    pub groups: GroupsReport,
    pub schemas: SchemasReport,
    pub settings: Vec<SettingDiff>,
    pub partitions: Vec<PartitionReport>,
    /// Partitions whose new side's end was read lower than it had been: the new side lost
    /// records it held. Such a run is never `proven`; check again once the copy has them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub new_end_went_back: Vec<EndBack>,
    /// A drill's run: the share of the new side's records altered as they were read, and the
    /// seed that chose them. Such a run is never `proven`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drill: Option<Drill>,
    #[serde(default)]
    pub journal: JournalRef,
}

fn is_false(b: &bool) -> bool {
    !*b
}

impl Report {
    /// How many records were found wrong, of every kind.
    pub fn found(&self) -> u64 {
        self.findings_by_kind.values().sum()
    }

    /// What the records compared show, in words.
    pub fn bound(&self) -> String {
        if self.found() > 0 {
            format!("{} records found wrong", self.found())
        } else if self.records_not_compared {
            "no record compared by this run (`sample.records: none`): its records are checked \
             elsewhere"
                .to_string()
        } else if self.complete {
            format!(
                "every record both sides hold was compared ({}), all equal",
                self.equal_records
            )
        } else {
            match self.fewer_than_one_in {
                Some(m) => format!(
                    "{} records compared, all equal: fewer than 1 in {m} differ, at 95%",
                    self.equal_records
                ),
                None => format!("{} records compared: too few to bound", self.equal_records),
            }
        }
    }

    /// The report for a person.
    pub fn text(&self) -> String {
        use std::fmt::Write as _;
        let mut s = String::new();
        let by = if self.complete { "" } else { ", by sample" };
        let state = match self.state {
            State::Proven => format!("proven{by}"),
            other => other.name().to_string(),
        };
        match &self.drill {
            None => {
                let _ = writeln!(s, "transition: {state}");
            }
            Some(d) => {
                let _ = writeln!(s, "transition: {state}, a drill (never proven)");
                let _ = writeln!(
                    s,
                    "  drill: a share of {} of the records read from the new side was altered as \
                     it was read, chosen by seed {}. Nothing was written to either side. What is \
                     found includes what the drill altered: this run says whether a fault is \
                     caught, not whether the copy is sound",
                    d.share,
                    d.seed_or(self.seed)
                );
            }
        }
        let _ = writeln!(
            s,
            "  behind: {} record(s) over {} partition(s); old side {}",
            self.behind_records,
            self.partitions.len(),
            if self.fenced {
                "fenced"
            } else {
                "still taking writes, or not waited on"
            }
        );
        let _ = writeln!(s, "  records: {} range(s); {}", self.ranges, self.bound());
        if self.unverified_records > 0 {
            let _ = writeln!(s, "  unverified: {} record(s)", self.unverified_records);
        }
        for b in &self.new_end_went_back {
            let _ = writeln!(
                s,
                "  the new side's end went back at {}[{}], from {} to {}: it lost records it \
                 held, and consumers of it may have read them. Not proven: check again",
                b.topic, b.partition, b.from, b.to
            );
        }
        let _ = writeln!(
            s,
            "  groups: {} position(s) checked; {} record(s) will be read again; {} not yet judged",
            self.groups.checked, self.groups.reading_again_records, self.groups.unjudged
        );
        let _ = writeln!(
            s,
            "  schemas: {} id(s) seen, {} checked, {} unresolved, {} subject(s) compared{}; \
             settings: {} differ",
            self.schemas.seen,
            self.schemas.checked,
            self.schemas.unresolved,
            self.schemas.subjects,
            match self.schemas.subjects_unresolved {
                0 => String::new(),
                n => format!(" ({n} not: no registry on the new side, or past the cap)"),
            },
            self.settings.len()
        );
        for (kind, n) in &self.findings_by_kind {
            let _ = writeln!(s, "  found: {n} × {kind:?}");
        }
        for f in self.findings.iter().take(10) {
            let place = match (f.partition, f.old_offset, f.new_offset) {
                (Some(p), Some(o), Some(n)) => format!("{}[{p}] old {o}, new {n}", f.topic),
                (Some(p), Some(o), None) => format!("{}[{p}] old {o}", f.topic),
                (Some(p), None, Some(n)) => format!("{}[{p}] new {n}", f.topic),
                (Some(p), None, None) => format!("{}[{p}]", f.topic),
                (None, ..) => f.topic.clone(),
            };
            let _ = writeln!(
                s,
                "    {:?} at {place}: {} ({} record(s))",
                f.kind, f.detail, f.records
            );
        }
        let _ = writeln!(
            s,
            "  journal: {} ({} entries), head {}; seed {}",
            self.journal.path, self.journal.entries, self.journal.head, self.seed
        );
        s
    }
}

fn to_body<T: Serialize>(v: &T) -> serde_json::Value {
    serde_json::to_value(v).expect("a journal body serializes")
}

fn from_body<T: for<'de> Deserialize<'de>>(e: &Entry) -> Result<T> {
    serde_json::from_value(e.body.clone()).map_err(|err| {
        Error::Journal(format!(
            "entry {} (`{}`) is not one this version wrote: {err}",
            e.seq, e.kind
        ))
    })
}

/// Every record of `log` at offsets `from..to`.
fn fetch_range(log: &dyn Log, tp: &TopicPartition, from: i64, to: i64) -> Result<Vec<Record>> {
    let mut out = Vec::new();
    let mut at = from;
    while at < to {
        let batch = log.fetch(tp, at, FETCH)?;
        let (n, Some(last)) = (batch.len(), batch.last().map(|r| r.offset)) else {
            break;
        };
        out.extend(batch.into_iter().filter(|r| r.offset < to));
        if n < FETCH {
            break;
        }
        at = last + 1;
    }
    Ok(out)
}

fn is_compacted(settings: &BTreeMap<String, String>) -> bool {
    settings
        .get("cleanup.policy")
        .is_some_and(|p| p.contains("compact"))
}

/// Where the two sides of a translated copy meet.
struct Overlap {
    /// The old-side offsets `lo..hi` the new side holds a copy of, and the offset gap at `lo`.
    met: (i64, i64, i64),
    /// The bounds it was found with.
    read: (Bounds, Bounds),
    findings: Vec<Finding>,
    /// History only the new side still holds.
    unverified: u64,
}

/// Where the two sides of a translated copy meet.
///
/// Lining the sides up takes several reads, and a live side lets go of records (or compacts
/// them) between any two of them: a record looked for on the other side may be gone by the
/// time it is looked for. So a failure to line up is tried again from bounds read afresh, and
/// is a finding only when every try failed.
fn translated_overlap(
    old: &dyn Log,
    new: &dyn Log,
    spec: &TransitionSpec,
    tp: &TopicPartition,
    (mut bo, mut bn): (Bounds, Bounds),
    ends: &mut EndWatch,
    mut journal: Option<&mut Journal>,
) -> Result<Overlap> {
    let mut tries = 0;
    loop {
        let (mut findings, mut unverified) = (Vec::new(), 0);
        let met =
            translated_overlap_once(old, new, spec, tp, (bo, bn), &mut findings, &mut unverified)?;
        tries += 1;
        if findings.is_empty() || tries == RANGE_TRIES {
            return Ok(Overlap {
                met,
                read: (bo, bn),
                findings,
                unverified,
            });
        }
        bo = old.bounds(tp)?;
        bn = new.bounds(tp)?;
        ends.saw(tp, bn.end);
        // Journaled before the next try reads anything (there is no journal yet in `begin`:
        // a run stopped there starts again).
        if let Some(j) = journal.as_deref_mut() {
            ends.flush(j, tp)?;
        }
    }
}

/// One try of [`translated_overlap`].
fn translated_overlap_once(
    old: &dyn Log,
    new: &dyn Log,
    spec: &TransitionSpec,
    tp: &TopicPartition,
    (bo, bn): (Bounds, Bounds),
    findings: &mut Vec<Finding>,
    unverified: &mut u64,
) -> Result<(i64, i64, i64)> {
    let (window, ts) = (spec.sample.window, spec.timestamps);
    let none = (bo.start, bo.start, 0);
    if bo.is_empty() && !bn.is_empty() {
        // The old side holds nothing (an idle topic its retention emptied): what the new
        // side holds is history only it still has, and cannot be checked.
        *unverified += records_between(new, tp, bn.start, bn.end, PAST_MARK_MOST)? as u64;
        return Ok(none);
    }
    if bn.is_empty() || bo.is_empty() {
        return Ok(none);
    }
    let Some(new_first) = new.fetch(tp, bn.start, 1)?.into_iter().next() else {
        return Ok(none);
    };
    let (lo, delta) = match find_anchor(old, tp, &new_first, window, ts, Some(bo.start))? {
        Some(a) => (a, new_first.offset - a),
        None => {
            // The new side may hold history the old side has let go of: then the old side's
            // first record is somewhere on the new side.
            let old_first = old.fetch(tp, bo.start, 1)?.into_iter().next();
            let met = match &old_first {
                Some(r) => find_anchor(new, tp, r, window, ts, Some(bn.start))?.map(|n| (r, n)),
                None => None,
            };
            let Some((r, n)) = met else {
                findings.push(
                    Finding::at(Kind::NoAnchor, tp, Some(bo.start), Some(bn.start))
                        .detail("the first records of the two sides could not be matched"),
                );
                return Ok(none);
            };
            *unverified += (n - bn.start).max(0) as u64;
            (r.offset, n - r.offset)
        }
    };
    let hi = match last_record(new, tp, bn)? {
        None => lo,
        Some(new_last) => {
            match find_anchor(
                old,
                tp,
                &new_last,
                window,
                ts,
                Some(new_last.offset - delta),
            )? {
                Some(a) => a + 1,
                None => {
                    findings.push(
                        Finding::at(Kind::NoAnchor, tp, None, Some(new_last.offset))
                            .detail("the new side's last record was not found on the old side"),
                    );
                    lo
                }
            }
        }
    };
    Ok((lo, hi.max(lo), delta))
}

/// Read both sides' bounds and settings, and decide what the run compares.
fn begin(old: &dyn Log, new: &dyn Log, spec: &TransitionSpec, seed: u64) -> Result<Begin> {
    let mut b = Begin {
        spec: spec.digest(),
        seed,
        offsets: spec.offsets,
        scopes: Vec::new(),
        findings: Vec::new(),
        settings: Vec::new(),
        unverified: 0,
        drill: None,
    };
    // Every read of the new side's end is watched from the first.
    let mut ends = EndWatch::default();
    let all = old.topics()?;
    for pattern in spec.topics.iter().filter(|p| !p.ends_with('*')) {
        if !all.contains(pattern) {
            // A cluster lists only the topics a user may describe. Asked for by name, it says
            // why it will not tell: the user may not, and that is not "no such topic".
            old.partitions(pattern)?;
            return Err(Error::Spec(format!(
                "the topic `{pattern}` is not on the {} side",
                old.name()
            )));
        }
    }
    for topic in all.iter().filter(|t| matches(&spec.topics, t)) {
        let (op, np) = (old.partitions(topic)?, new.partitions(topic)?);
        if op.len() != np.len() {
            b.findings.push(Finding {
                kind: Kind::Partitions,
                topic: topic.clone(),
                partition: None,
                old_offset: None,
                new_offset: None,
                records: 1,
                detail: format!(
                    "the old side has {} partition(s), the new side {}",
                    op.len(),
                    np.len()
                ),
            });
        }
        let (so, sn) = (old.settings(topic)?, new.settings(topic)?);
        let compacted = is_compacted(&so);
        if !np.is_empty() && compacted != is_compacted(&sn) {
            b.findings.push(Finding {
                kind: Kind::CleanupPolicy,
                topic: topic.clone(),
                partition: None,
                old_offset: None,
                new_offset: None,
                records: 1,
                detail: "the topic is compacted on one side and not on the other".into(),
            });
        }
        let names: BTreeSet<&String> = so.keys().chain(sn.keys()).collect();
        for name in names {
            if so.get(name) != sn.get(name) {
                b.settings.push(SettingDiff {
                    topic: topic.clone(),
                    name: name.clone(),
                    old: so.get(name).cloned(),
                    new: sn.get(name).cloned(),
                });
            }
        }
        for partition in op.into_iter().filter(|p| np.contains(p)) {
            let tp = TopicPartition::new(topic.clone(), partition);
            let mut bo = old.bounds(&tp)?;
            let mut bn = new.bounds(&tp)?;
            ends.saw(&tp, bn.end);
            if bn.end > bo.end {
                // The old side may only have grown between the two reads.
                bo = old.bounds(&tp)?;
            }
            let (lo, hi, delta) = match spec.offsets {
                Offsets::Preserved => {
                    if bo.start > bn.end {
                        b.findings.push(
                            Finding::at(Kind::Hole, &tp, Some(bn.end), None)
                                .records((bo.start - bn.end) as u64)
                                .detail("the old side let go of records the copy had not reached"),
                        );
                    }
                    if bn.end > bo.end {
                        b.findings.push(
                            Finding::at(Kind::MissingOnOld, &tp, None, Some(bo.end))
                                .records((bn.end - bo.end) as u64)
                                .detail("the new side holds records past the old side's end"),
                        );
                    }
                    b.unverified += (bo.start.min(bn.end) - bn.start).max(0) as u64;
                    let lo = bo.start.max(bn.start);
                    (lo, bo.end.min(bn.end).max(lo), 0)
                }
                Offsets::Translated => {
                    let o = translated_overlap(old, new, spec, &tp, (bo, bn), &mut ends, None)?;
                    b.findings.extend(o.findings);
                    b.unverified += o.unverified;
                    (bo, bn) = o.read;
                    o.met
                }
            };
            let new_high = ends.high.get(&tp).copied().filter(|h| *h > bn.end);
            let new_end_back = ends.back.get(&tp).copied();
            b.scopes.push(Scope {
                tp,
                old: bo,
                new: bn,
                lo,
                hi,
                compacted,
                delta,
                new_high,
                new_end_back,
            });
        }
    }
    Ok(b)
}

fn tally(compared: &Compared, max_findings: usize) -> (Vec<Finding>, BTreeMap<Kind, u64>) {
    let mut by_kind = BTreeMap::new();
    for f in &compared.findings {
        *by_kind.entry(f.kind).or_insert(0) += f.records;
    }
    let first = compared
        .findings
        .iter()
        .take(max_findings)
        .cloned()
        .collect();
    (first, by_kind)
}

/// For a translated copy whose new side has let go of records since the run began: the
/// old-side offset of the new side's first record, kept by the start it was found for.
#[derive(Default)]
struct Floors(BTreeMap<TopicPartition, (i64, i64)>);

impl Floors {
    fn of(
        &mut self,
        old: &dyn Log,
        new: &dyn Log,
        spec: &TransitionSpec,
        scope: &Scope,
        new_start: i64,
    ) -> Result<i64> {
        let tp = &scope.tp;
        if let Some((_, floor)) = self.0.get(tp).filter(|(at, _)| *at == new_start) {
            return Ok(*floor);
        }
        let floor = match new.fetch(tp, new_start, 1)?.into_iter().next() {
            // The new side holds nothing now: no old record has a copy to compare with.
            None => i64::MAX,
            // Where it cannot be placed on the old side, nothing is assumed.
            Some(first) => find_anchor(
                old,
                tp,
                &first,
                spec.sample.window,
                spec.timestamps,
                Some(first.offset - scope.delta),
            )?
            .unwrap_or(i64::MIN),
        };
        self.0.insert(tp.clone(), (new_start, floor));
        Ok(floor)
    }
}

/// `record` on `log`, looked for by digest within `window` records around `around`: where a
/// copy that went back is expected to hold it again. (The time index cannot say: it gives
/// the first place at the record's time, which is the copy before it went back.)
fn find_near(
    log: &dyn Log,
    tp: &TopicPartition,
    record: &Record,
    window: u64,
    timestamps: bool,
    around: i64,
) -> Result<Option<i64>> {
    let window = window.max(1);
    let want = record.digest(timestamps);
    let mut from = around.saturating_sub(window as i64 / 2).max(0);
    let mut left = window as usize;
    // The whole window is read: a record held twice in it (a repeat inside the repeat) is
    // taken where the prediction puts it, not at the first of its places.
    let mut nearest: Option<i64> = None;
    while left > 0 {
        let batch = log.fetch(tp, from, left.min(FETCH))?;
        let Some(last) = batch.last() else {
            break;
        };
        for hit in batch.iter().filter(|r| r.digest(timestamps) == want) {
            let closer = nearest.map_or(true, |n| (hit.offset - around).abs() < (n - around).abs());
            if closer {
                nearest = Some(hit.offset);
            }
        }
        left = left.saturating_sub(batch.len());
        from = last.offset + 1;
    }
    Ok(nearest)
}

/// The old record `r` on the new side: where [`find_anchor`] puts it, or, failing that, where
/// a copy that went back holds it again.
///
/// The time index gives the first place at `r`'s time. After a copy went back, that can be the
/// end of the copy it made before, when records there share `r`'s time (many records to a
/// millisecond), and `r` is in the copy made again, further on than the window reaches. So the
/// new record where the window ended is found on the old side. If it is an earlier record
/// than `r`, the copy there is that far behind `r`, and `r` is looked for that far on.
fn anchor_on_new(
    old: &dyn Log,
    new: &dyn Log,
    tp: &TopicPartition,
    r: &Record,
    spec: &TransitionSpec,
    delta: i64,
) -> Result<Option<i64>> {
    let (window, ts) = (spec.sample.window, spec.timestamps);
    if let Some(a) = find_anchor(new, tp, r, window, ts, Some(r.offset + delta))? {
        return Ok(Some(a));
    }
    // Where the window ended: the time index's place, and `window` records on.
    let place = if ts {
        new.offset_for_time(tp, r.timestamp_ms)?
    } else {
        Some(r.offset + delta - window as i64 / 2)
    };
    let Some(place) = place else {
        return Ok(None);
    };
    let Some(there) = new
        .fetch(tp, place.saturating_add(window as i64).max(0), 1)?
        .into_iter()
        .next()
    else {
        return Ok(None);
    };
    let Some(back) = find_anchor(old, tp, &there, window, ts, Some(there.offset - delta))? else {
        return Ok(None);
    };
    if back >= r.offset {
        return Ok(None);
    }
    find_near(new, tp, r, window, ts, there.offset + (r.offset - back))
}

/// The block a copy that went back holds again: the new side's records at offsets
/// `from..to`, each compared with the old side's record it repeats, in order from `back`
/// (the old record the new side went back to). The records equal to theirs, and the others.
///
/// They are counted, not taken from the offsets, since offsets can have gaps (a
/// transaction's markers). Both sides are read in step, a batch at a time, so memory does not
/// grow with the block. A record changed, added or left out inside the block puts the two out
/// of step: what follows it in the block is counted among the others, which says the block
/// is not a clean repeat without saying record by record how.
fn compare_replayed(
    old: &dyn Log,
    new: &dyn Log,
    tp: &TopicPartition,
    back: i64,
    from: i64,
    to: i64,
    timestamps: bool,
) -> Result<(u64, u64)> {
    let (mut repeated, mut other) = (0u64, 0u64);
    let (mut at_new, mut at_old) = (from, back);
    let mut olds: std::collections::VecDeque<Record> = std::collections::VecDeque::new();
    let mut old_ended = false;
    while at_new < to {
        let batch = new.fetch(tp, at_new, FETCH)?;
        let Some(last) = batch.last() else {
            break;
        };
        at_new = last.offset + 1;
        for r in batch.iter().filter(|r| r.offset < to) {
            if olds.is_empty() && !old_ended {
                let more = old.fetch(tp, at_old, FETCH)?;
                match more.last() {
                    Some(l) => at_old = l.offset + 1,
                    None => old_ended = true,
                }
                olds.extend(more);
            }
            match olds.pop_front() {
                Some(o) if o.digest(timestamps) == r.digest(timestamps) => repeated += 1,
                _ => other += 1,
            }
        }
    }
    Ok((repeated, other))
}

/// Up to `want` records of `log` from `at`, and whether they stop because the side does.
fn fetch_from(
    log: &dyn Log,
    tp: &TopicPartition,
    at: i64,
    want: usize,
) -> Result<(Vec<Record>, bool)> {
    let mut records = Vec::with_capacity(want);
    let mut at = at;
    while records.len() < want {
        let batch = log.fetch(tp, at, FETCH.min(want - records.len()))?;
        match batch.last() {
            Some(last) => at = last.offset + 1,
            None => return Ok((records, true)),
        }
        records.extend(batch);
    }
    Ok((records, false))
}

/// Compare `old_records` (the old side's, in order) with the new side from `anchor`, the new
/// side's offset of the first of them: a translated copy's walk
/// ([`compare::translated_realigning`]), past a repeat longer than it looks ahead as a run does
/// (the new side's record found on the old side, and the expected one around where that puts
/// it). `window` is how far a record is looked for, and `delta` the offset gap expected, a
/// hint. Its [`Compared::next_new`] says where the next old records go on, on the new side.
#[allow(clippy::too_many_arguments)]
pub fn compare_from_anchor(
    old: &dyn Log,
    new: &dyn Log,
    tp: &TopicPartition,
    old_records: &[Record],
    anchor: i64,
    window: u64,
    delta: i64,
    rules: Rules,
) -> Result<Compared> {
    let want = old_records.len() + 4 * LOOKAHEAD;
    let mut new_records = Vec::with_capacity(want);
    let mut at = anchor;
    let mut ended = false;
    while new_records.len() < want {
        let batch = new.fetch(tp, at, FETCH.min(want - new_records.len()))?;
        match batch.last() {
            Some(last) => at = last.offset + 1,
            None => {
                ended = true;
                break;
            }
        }
        new_records.extend(batch);
    }
    // Past a repeat longer than the walk looks ahead (a link that started again
    // from an earlier place): find the new side's record on the old side. If it
    // is an earlier one, the copy went back there, and the old record expected
    // stands as far on as it is past that place. It is looked for around there.
    let mut failed: Option<Error> = None;
    let ts = rules.timestamps;
    let want_after = old_records.len() + 4 * LOOKAHEAD;
    let mut realign = |expected: &Record, found: &Record| {
        let attempt = || -> Result<Option<compare::Realigned>> {
            let hint = Some(found.offset - delta);
            let Some(back) = find_anchor(old, tp, found, window, ts, hint)? else {
                return Ok(None);
            };
            if back >= expected.offset {
                return Ok(None);
            }
            let predicted = found.offset + (expected.offset - back);
            let Some(at) = find_near(new, tp, expected, window, ts, predicted)? else {
                return Ok(None);
            };
            if at <= found.offset {
                return Ok(None);
            }
            let (repeated, other) = compare_replayed(old, new, tp, back, found.offset, at, ts)?;
            let (records, ended) = fetch_from(new, tp, at, want_after)?;
            Ok(Some(compare::Realigned {
                at,
                records,
                ended,
                repeated,
                other,
            }))
        };
        match attempt() {
            Ok(r) => r,
            Err(e) => {
                failed.get_or_insert(e);
                None
            }
        }
    };
    let c =
        compare::translated_realigning(tp, old_records, &new_records, ended, rules, &mut realign);
    if let Some(e) = failed {
        return Err(e);
    }
    Ok(c)
}

/// Compare one range and return its journal entry.
///
/// A live side lets go of its oldest records while a run is under way. Each side's start is
/// read before the range and again after it. If either moved, what was read may be part of
/// the range, so it is read again from the starts as they are now: a record a side has only
/// let go of is counted as unverified, and is never a finding.
///
/// What a read finds is a finding only when a second read finds the same, at the same places:
/// a side can lose records and get them back between the two reads of its bounds (a leader
/// elected uncleanly, and the link copying again), and a fault of the copy is still there when
/// asked again.
#[allow(clippy::too_many_arguments)]
fn run_range(
    old: &dyn Log,
    new: &dyn Log,
    spec: &TransitionSpec,
    scope: &Scope,
    range: &Range,
    floors: &mut Floors,
    ends: &mut EndWatch,
    mut journal: Option<&mut Journal>,
) -> Result<RangeEntry> {
    let tp = &range.tp;
    // Each read of the bounds: what it learns of the new side's end is journaled (in a run)
    // before the range is read.
    let starts =
        |ends: &mut EndWatch, journal: &mut Option<&mut Journal>| -> Result<(i64, i64, i64)> {
            let o = old.bounds(tp)?;
            let n = new.bounds(tp)?;
            ends.saw(tp, n.end);
            if let Some(j) = journal.as_deref_mut() {
                ends.flush(j, tp)?;
            }
            Ok((o.start, n.start, n.end))
        };
    let mut before = starts(ends, &mut journal)?;
    // The last read the bounds held still for, and that found something.
    let mut found: Option<RangeEntry> = None;
    let mut entry = None;
    for _ in 0..=RANGE_TRIES {
        let read = read_range(old, new, spec, scope, range, before, floors)?;
        let after = starts(ends, &mut journal)?;
        // A side let go of records while the range was read, or the new side lost some.
        let held = (after.0, after.1) == (before.0, before.1) && after.2 >= before.2;
        before = after;
        if !held {
            continue;
        }
        let same = |f: &RangeEntry| f.by_kind == read.by_kind && f.findings == read.findings;
        if read.by_kind.is_empty() || found.as_ref().is_some_and(same) {
            entry = Some(read);
            break;
        }
        found = Some(read);
    }
    // No two reads agreed: what a read that held still found is said, never hidden; failing
    // that, a side let go of records under every read, and nothing is said of this range.
    Ok(entry.or(found).unwrap_or_else(|| RangeEntry {
        unverified: (range.to - range.from).max(0) as u64,
        ..blank(range)
    }))
}

fn blank(range: &Range) -> RangeEntry {
    RangeEntry {
        id: range.id(),
        topic: range.tp.topic.clone(),
        partition: range.tp.partition,
        from: range.from,
        to: range.to,
        why: Some(range.why),
        ..RangeEntry::default()
    }
}

/// One read of a range, given where each side started when it began, and where the new
/// side ended.
fn read_range(
    old: &dyn Log,
    new: &dyn Log,
    spec: &TransitionSpec,
    scope: &Scope,
    range: &Range,
    (old_start, new_start, new_end): (i64, i64, i64),
    floors: &mut Floors,
) -> Result<RangeEntry> {
    let tp = &range.tp;
    let rules = Rules {
        timestamps: spec.timestamps,
        compacted: scope.compacted,
    };
    let mut entry = blank(range);
    // Retention may have moved a start since the plan was made.
    let mut from = range.from.max(old_start);
    match spec.offsets {
        Offsets::Preserved => from = from.max(new_start),
        // The old records whose copies the new side has let go of can no longer be checked.
        Offsets::Translated if new_start > scope.new.start => {
            from = from.max(floors.of(old, new, spec, scope, new_start)?);
        }
        Offsets::Translated => {}
    }
    entry.unverified += (from.min(range.to) - range.from).max(0) as u64;
    if from >= range.to {
        return Ok(entry);
    }
    let old_records = fetch_range(old, tp, from, range.to)?;
    let compared = match spec.offsets {
        Offsets::Preserved => {
            // Old records at or past the new side's end are not there yet: lag, which the
            // ends say, and not a loss. (A new side whose end went back is told by its ends.)
            let cut = old_records.partition_point(|r| r.offset < new_end);
            let new_records = fetch_range(new, tp, from, range.to.min(new_end))?;
            let mut c = compare::preserved(tp, &old_records[..cut], &new_records, rules);
            c.beyond = (old_records.len() - cut) as u64;
            c
        }
        Offsets::Translated => {
            let Some(first) = old_records.first() else {
                // Offsets the old side holds and no record in them: an aborted transaction, its
                // markers, compaction. The offset gap may change across them.
                entry.gaps = from < range.to;
                return Ok(entry);
            };
            // The range's first record may be one the copy lost: then a later one anchors
            // it, and those before are lost.
            let mut met = None;
            for (i, r) in old_records.iter().enumerate().take(ANCHOR_TRIES) {
                if let Some(a) = anchor_on_new(old, new, tp, r, spec, scope.delta)? {
                    met = Some((i, a));
                    break;
                }
            }
            match met {
                // A compacted topic: the new side's cleaner may have taken every one of them.
                None if scope.compacted => Compared {
                    unverified: old_records.len() as u64,
                    gaps: true,
                    ..Compared::default()
                },
                None => Compared {
                    findings: vec![Finding::at(Kind::NoAnchor, tp, Some(first.offset), None)
                        .records(old_records.len() as u64)
                        .detail("the old records were not found on the new side")],
                    ..Compared::default()
                },
                Some((skipped, anchor)) => {
                    let old_records = &old_records[skipped..];
                    let mut c = compare_from_anchor(
                        old,
                        new,
                        tp,
                        old_records,
                        anchor,
                        spec.sample.window,
                        scope.delta,
                        rules,
                    )?;
                    let count = |c: &Compared, k: Kind| -> i64 {
                        c.findings
                            .iter()
                            .filter(|f| f.kind == k)
                            .map(|f| f.records as i64)
                            .sum()
                    };
                    if !c.findings.iter().any(|f| f.kind == Kind::NoAnchor) {
                        let at_anchor = anchor - old_records[0].offset;
                        entry.delta_in = Some(at_anchor + skipped as i64);
                        entry.delta_out = Some(
                            at_anchor + count(&c, Kind::Repeated) + count(&c, Kind::Foreign)
                                - count(&c, Kind::Lost),
                        );
                    }
                    if skipped > 0 && scope.compacted {
                        // Compacted away on the new side, it may be: unverified, never lost.
                        c.unverified += skipped as u64;
                    } else if skipped > 0 {
                        c.findings.insert(
                            0,
                            Finding::at(Kind::Lost, tp, Some(first.offset), Some(anchor))
                                .records(skipped as u64)
                                .detail("records of the old side are absent from the copy"),
                        );
                    }
                    c
                }
            }
        }
    };
    let (first, by_kind) = tally(&compared, spec.max_findings);
    entry.equal = compared.equal;
    entry.unverified += compared.unverified;
    entry.beyond = compared.beyond;
    // Gaps between the records, and offsets at the range's edges that hold none.
    entry.gaps = compared.gaps || (old_records.len() as i64) < range.to - from;
    entry.digest = compared.digest.as_ref().map(|d| hex(d));
    entry.schema_ids = compared.schema_ids.into_iter().collect();
    entry.findings = first;
    entry.by_kind = by_kind;
    Ok(entry)
}

/// Where each group stands on the two sides.
fn check_groups(
    old: &dyn Log,
    new: &dyn Log,
    spec: &TransitionSpec,
    scopes: &[Scope],
) -> Result<GroupsReport> {
    let mut out = GroupsReport::default();
    let groups = old.groups()?;
    // A group the spec names is one to check. A cluster lists only the groups a user may
    // describe, so one that is not listed is not known to be absent: it is not checked, and a
    // run that could not check it must not say every group resumes.
    for name in spec.groups.iter().flatten().filter(|p| !p.ends_with('*')) {
        if !groups.contains(name) {
            return Err(Error::Spec(format!(
                "the group `{name}` is not on the {} side, or this user may not describe it (a \
                 cluster lists only the groups a user may describe)",
                old.name()
            )));
        }
    }
    for group in groups
        .iter()
        .filter(|g| spec.groups.as_ref().map_or(true, |p| matches(p, g)))
    {
        for scope in scopes {
            let tp = &scope.tp;
            let Some(co) = old.committed(group, tp)? else {
                continue;
            };
            out.checked += 1;
            let Some(cn) = new.committed(group, tp)? else {
                out.findings
                    .push(
                        Finding::at(Kind::GroupMissing, tp, Some(co), None).detail(format!(
                            "the group `{group}` has no position on the new side"
                        )),
                    );
                continue;
            };
            // The offset on the new side that means "the same next record".
            let same = match spec.offsets {
                Offsets::Preserved => Some(co),
                Offsets::Translated => match old.fetch(tp, co, 1)?.into_iter().next() {
                    Some(next) => find_anchor(
                        new,
                        tp,
                        &next,
                        spec.sample.window,
                        spec.timestamps,
                        Some(next.offset + scope.delta),
                    )?,
                    // The group has read everything: the same place is the new side's end,
                    // once the copy has all of it.
                    None => (old.bounds(tp)?.end <= scope.hi).then_some(new.bounds(tp)?.end),
                },
            };
            match same {
                None => out.unjudged += 1,
                Some(same) if cn > same => out.findings.push(
                    Finding::at(Kind::GroupAhead, tp, Some(co), Some(cn))
                        .records((cn - same) as u64)
                        .detail(format!("the group `{group}` would skip records")),
                ),
                Some(same) => out.reading_again_records += (same - cn) as u64,
            }
        }
    }
    Ok(out)
}

/// Whether every schema id the records carry means the same on both sides, and whether the
/// checked topics' subjects hold the same versions on both.
fn check_schemas(
    old: &dyn Log,
    new: &dyn Log,
    ids: &BTreeSet<u32>,
    topics: &BTreeSet<&str>,
) -> Result<SchemasReport> {
    let mut out = SchemasReport {
        seen: ids.len() as u64,
        ..SchemasReport::default()
    };
    // A side that resolves no ids at all (no registry, no `schemas.json`) leaves them
    // unknown: missing is said only of a side that could have had them.
    let new_resolves = new.resolves_schemas();
    for id in ids.iter().take(MAX_SCHEMA_IDS) {
        let finding = |detail: &str| Finding {
            kind: Kind::Schema,
            topic: format!("schema id {id}"),
            partition: None,
            old_offset: None,
            new_offset: None,
            records: 1,
            detail: detail.to_string(),
        };
        let Some(a) = old.schema(*id)? else {
            out.unresolved += 1;
            continue;
        };
        match new.schema(*id)? {
            Some(b) if crate::registry::same_schema(&a, &b) => out.checked += 1,
            Some(_) => {
                out.checked += 1;
                out.findings
                    .push(finding("the id resolves to another schema on the new side"));
            }
            None if new_resolves => out.findings.push(finding(
                "the new side's registry has no schema under this id",
            )),
            None => out.unresolved += 1,
        }
    }
    // Past the cap: not looked up, so not known.
    out.unresolved += ids.len().saturating_sub(MAX_SCHEMA_IDS) as u64;

    // A subject by the name a topic's records are registered under by default (the topic,
    // then `-key` or `-value`), on the old side's names: a registry copied keeps its subjects'
    // names, whatever the cluster calls the topic. Only when the old side lists subjects.
    if !old.lists_subjects() {
        return Ok(out);
    }
    let new_lists = new.lists_subjects();
    let subjects: Vec<String> = topics
        .iter()
        .flat_map(|t| [format!("{t}-key"), format!("{t}-value")])
        .collect();
    for subject in subjects.iter().take(MAX_SUBJECTS) {
        let finding = |detail: String| Finding {
            kind: Kind::Schema,
            topic: format!("subject {subject}"),
            partition: None,
            old_offset: None,
            new_offset: None,
            records: 1,
            detail,
        };
        let Some(a) = old.subject(subject)? else {
            continue;
        };
        if !new_lists {
            // The new side has no registry to hold it: not known, rather than missing.
            out.subjects_unresolved += 1;
            continue;
        }
        out.subjects += 1;
        match new.subject(subject)? {
            None => out.findings.push(finding(
                "the new side's registry has no such subject: a producer there registers its \
                 schema anew, under another id"
                    .into(),
            )),
            Some(b) if a.versions != b.versions => out.findings.push(finding(format!(
                "the versions differ: old {:?}, new {:?}",
                a.versions, b.versions
            ))),
            Some(b) if a.latest_id != b.latest_id => out.findings.push(finding(format!(
                "the latest version names schema id {} on the old side, {} on the new",
                a.latest_id, b.latest_id
            ))),
            Some(_) => {}
        }
    }
    // Past the cap: not looked at.
    out.subjects_unresolved += subjects.len().saturating_sub(MAX_SUBJECTS) as u64;
    Ok(out)
}

/// A translated copy: where the offset gap at the start of a range is not the gap the range
/// before it ended with, records were lost or repeated between the two, where nothing was
/// read.
fn drift(ranges: &[RangeEntry]) -> (Vec<Finding>, u64) {
    let (mut findings, mut unexplained) = (Vec::new(), 0u64);
    let mut by_partition: BTreeMap<(&str, i32), Vec<&RangeEntry>> = BTreeMap::new();
    // Gaps anywhere in a partition, a range with no record in it included.
    let mut gappy: BTreeSet<(&str, i32)> = BTreeSet::new();
    for r in ranges {
        if r.gaps {
            gappy.insert((&r.topic, r.partition));
        }
        if r.delta_in.is_some() {
            by_partition
                .entry((&r.topic, r.partition))
                .or_default()
                .push(r);
        }
    }
    for ((topic, partition), mut list) in by_partition {
        list.sort_by_key(|r| r.from);
        let gaps = gappy.contains(&(topic, partition));
        for pair in list.windows(2) {
            let (a, b) = (pair[0], pair[1]);
            let (Some(out), Some(into)) = (a.delta_out, b.delta_in) else {
                continue;
            };
            let change = into - out;
            if change == 0 {
                continue;
            }
            if gaps {
                unexplained += change.unsigned_abs();
                continue;
            }
            let verb = if change > 0 {
                "repeated or added"
            } else {
                "lost"
            };
            // Two ranges that meet leave nothing unread between them: the change is at the
            // offset where one ends and the next begins.
            let detail = if a.to == b.from {
                format!(
                    "{} record(s) were {verb} at old offset {}, where one range ends and the \
                     next begins",
                    change.unsigned_abs(),
                    a.to
                )
            } else {
                format!(
                    "{} record(s) were {verb} between old offsets {} and {}, where no range was \
                     read",
                    change.unsigned_abs(),
                    a.to,
                    b.from
                )
            };
            findings.push(Finding {
                kind: Kind::Drift,
                topic: topic.to_string(),
                partition: Some(partition),
                old_offset: Some(a.to),
                new_offset: None,
                records: change.unsigned_abs(),
                detail,
            });
        }
    }
    (findings, unexplained)
}

/// A translated copy at its mark: the records the new side holds past the copy of the old
/// side's last record. A sound copy holds none. Each is told apart as a record the old side
/// has near its end (written again: a link that restarted from an earlier offset) or one it
/// does not have (a client writing to the new side already).
fn past_the_mark(
    old: &dyn Log,
    new: &dyn Log,
    spec: &TransitionSpec,
    scope: &Scope,
    (bo, bn): (Bounds, Bounds),
) -> Result<Vec<Finding>> {
    let tp = &scope.tp;
    let (window, ts) = (spec.sample.window, spec.timestamps);
    let Some(last) = last_record(old, tp, bo)? else {
        // The old side was empty when the run began and is still: the link had nothing to
        // copy, so whatever reached the new side since was written there.
        if scope.old.is_empty() && bn.end > scope.new.end {
            let arrived = records_between(new, tp, scope.new.end, bn.end, PAST_MARK_MOST)?;
            if arrived > 0 {
                return Ok(vec![Finding::at(
                    Kind::Foreign,
                    tp,
                    None,
                    Some(scope.new.end),
                )
                .records(arrived as u64)
                .detail("records reached the new side while the old side held none")]);
            }
        }
        return Ok(Vec::new());
    };
    // Where the copy of the old side's last record is: the first of its copies.
    let Some(at) = find_anchor(new, tp, &last, window, ts, Some(last.offset + scope.delta))? else {
        return Ok(Vec::new());
    };
    let near_end = (bo.end - window as i64).max(bo.start);
    let known: HashSet<Digest> = fetch_range(old, tp, near_end, bo.end)?
        .iter()
        .map(|r| r.digest(ts))
        .collect();
    let (mut repeated, mut foreign, mut counted) = (0u64, 0u64, 0i64);
    let mut from = at + 1;
    while from < bn.end && counted < PAST_MARK_MOST {
        let batch = new.fetch(tp, from, FETCH)?;
        let below: Vec<&Record> = batch.iter().take_while(|r| r.offset < bn.end).collect();
        let Some(l) = below.last() else {
            break;
        };
        for r in &below {
            if known.contains(&r.digest(ts)) {
                repeated += 1;
            } else {
                foreign += 1;
            }
        }
        counted += below.len() as i64;
        from = l.offset + 1;
        if below.len() < batch.len() || batch.len() < FETCH {
            break;
        }
    }
    let mut out = Vec::new();
    if repeated > 0 {
        out.push(
            Finding::at(Kind::Repeated, tp, Some(last.offset), Some(at + 1))
                .records(repeated)
                .detail("records the copy already held appear again, past the copy of the old side's last record"),
        );
    }
    if foreign > 0 {
        out.push(
            Finding::at(Kind::Foreign, tp, Some(last.offset), Some(at + 1))
                .records(foreign)
                .detail("the new side holds records the old side does not, past the copy of its last record"),
        );
    }
    Ok(out)
}

/// The last record `log` holds below `b.end`. Offsets at the end that hold none (a
/// transaction's marker written last) are passed over; `None` when there is no record.
fn last_record(log: &dyn Log, tp: &TopicPartition, b: Bounds) -> Result<Option<Record>> {
    let mut back = 1i64;
    loop {
        let from = (b.end - back).max(b.start);
        let found = log
            .fetch(tp, from, back as usize)?
            .into_iter()
            .take_while(|r| r.offset < b.end)
            .last();
        if found.is_some() || from <= b.start {
            return Ok(found);
        }
        back = back.saturating_mul(4);
    }
}

/// How many records `log` holds at offsets `from..to`, counted in records, not offsets: an
/// aborted transaction or a marker is none. Counted exactly up to `level_within`, which is
/// what the state turns on; past it, the offsets from the first record are given instead, as
/// what the count is no more than.
fn records_between(
    log: &dyn Log,
    tp: &TopicPartition,
    from: i64,
    to: i64,
    level_within: i64,
) -> Result<i64> {
    let most = level_within.max(0).saturating_add(1);
    let (mut counted, mut at, mut first) = (0i64, from, None);
    while at < to && counted < most {
        let batch = log.fetch(tp, at, FETCH)?;
        let below: Vec<&Record> = batch.iter().take_while(|r| r.offset < to).collect();
        let Some(last) = below.last() else {
            break;
        };
        first.get_or_insert(below[0].offset);
        counted += below.len() as i64;
        at = last.offset + 1;
        if below.len() < batch.len() || batch.len() < FETCH {
            break;
        }
    }
    Ok(match first {
        Some(f) if counted >= most => (to - f).max(counted),
        _ => counted,
    })
}

/// The parts of `window` (old-side offsets `from..to`) that no range of `tp` has read.
fn unread(ranges: &[RangeEntry], tp: &TopicPartition, (from, to): (i64, i64)) -> Vec<(i64, i64)> {
    let mut read: Vec<(i64, i64)> = ranges
        .iter()
        .filter(|r| r.topic == tp.topic && r.partition == tp.partition)
        .map(|r| (r.from, r.to))
        .collect();
    read.sort_unstable();
    let (mut out, mut at) = (Vec::new(), from);
    for (f, t) in read {
        if at >= to {
            break;
        }
        if f > at {
            out.push((at, f.min(to)));
        }
        at = at.max(t);
    }
    if at < to {
        out.push((at, to));
    }
    out
}

/// What a `begin` holds for its spec: the spec's digest for a check, and for a drill a digest
/// of that digest with the drill's share and seed. A run that knows nothing of drills
/// therefore refuses a drill's journal as another spec's, and never reads it as a check's.
fn begun_with(spec: &TransitionSpec, drill: Option<&Drill>) -> String {
    let digest = spec.digest();
    match drill {
        None => digest,
        Some(d) => hex(&crate::record::sha256(
            format!(
                "drill {digest} {} {}",
                d.parts(),
                d.seed.map_or(String::new(), |s| s.to_string())
            )
            .as_bytes(),
        )),
    }
}

fn draw_seed() -> u64 {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);
    plan::Rng::new(nanos ^ (u64::from(std::process::id()) << 32)).next_u64()
}

/// Referee the copy between `old` and `new`.
///
/// The run continues the journal at `opts.journal` when there is one: a journal that holds a
/// verdict returns it without reading either side, and one that stops short is carried on
/// from where it stops. A journal written for another spec is refused, and so is a drill's
/// journal for a check, a check's for a drill, and another drill's (`opts.drill`).
pub fn check(
    old: &dyn Log,
    new: &dyn Log,
    spec: &TransitionSpec,
    opts: &Options,
) -> Result<Report> {
    spec.validate()?;
    let (mut journal, entries) = Journal::open(&opts.journal, opts.durable)?;
    journal.set_limit(opts.journal_limit);
    let journal_ref = |j: &Journal| JournalRef {
        path: j.path().display().to_string(),
        head: j.head().to_string(),
        entries: j.len(),
    };

    // 1. Begin, or pick up where the journal stops.
    if let Some(d) = &opts.drill {
        d.validate()?;
    }
    let journaled: Option<Begin> = match entries.first() {
        None => None,
        Some(e) if e.kind == "begin" => {
            let b: Begin = from_body(e)?;
            let at = opts.journal.display();
            match (&b.drill, &opts.drill) {
                (None, Some(_)) => {
                    return Err(Error::Journal(format!(
                        "{at} is a check's journal, not a drill's. A drill is never carried on in \
                         a check's journal: give the drill a journal of its own"
                    )))
                }
                (Some(d), None) => {
                    return Err(Error::Journal(format!(
                        "{at} is a drill's journal (share {}, seed {}), and a drill is never \
                         passed off as a check: carry it on with the same drill, or give this \
                         check a journal of its own",
                        d.share,
                        d.seed_or(b.seed)
                    )))
                }
                (Some(d), Some(asked)) => {
                    let asked = asked.settled(b.seed);
                    if asked != *d {
                        return Err(Error::Journal(format!(
                            "{at} is the journal of another drill (share {}, seed {}). A \
                             journal keeps its drill: give this drill a journal of its own",
                            d.share,
                            d.seed_or(b.seed)
                        )));
                    }
                }
                (None, None) => {}
            }
            if b.spec != begun_with(spec, b.drill.as_ref()) {
                return Err(Error::Journal(format!(
                    "{at} belongs to a check with another spec. Give this check a journal of its \
                     own, or remove that one to start again"
                )));
            }
            if opts.seed.is_some_and(|s| s != b.seed) {
                return Err(Error::Journal(format!(
                    "{at} began with seed {}. A journal keeps its seed: leave --seed out, or give \
                     this check a journal of its own",
                    b.seed
                )));
            }
            Some(b)
        }
        Some(e) => {
            return Err(Error::Journal(format!(
                "{} starts with `{}`, not `begin`: it is not a check's journal",
                opts.journal.display(),
                e.kind
            )))
        }
    };
    // The run's seed, and its drill with the seed it uses: a journal's own, or this run's.
    let seed = match &journaled {
        Some(b) => b.seed,
        None => opts.seed.unwrap_or_else(draw_seed),
    };
    let drill = match &journaled {
        Some(b) => b.drill,
        None => opts.drill.map(|d| d.settled(seed)),
    };
    // A drill reads the new side through itself, from the first read: `begin` included.
    let drilled = drill.map(|d| Drilled::new(new, d.share, d.seed_or(seed)));
    let new: &dyn Log = match &drilled {
        Some(d) => d,
        None => new,
    };
    let begin = match journaled {
        Some(b) => b,
        None => {
            let mut b = begin(old, new, spec, seed)?;
            b.drill = drill;
            b.spec = begun_with(spec, drill.as_ref());
            journal.append("begin", to_body(&b))?;
            b
        }
    };
    if let Some(e) = entries.iter().find(|e| e.kind == "verdict") {
        let mut report: Report = from_body(e)?;
        report.journal = journal_ref(&journal);
        return Ok(report);
    }

    // 2. The ranges.
    let overlaps: Vec<(TopicPartition, i64, i64)> = begin
        .scopes
        .iter()
        .map(|s| (s.tp.clone(), s.lo, s.hi))
        .collect();
    // `records: none` reads no range at all, not even a partition's first and last: its
    // records are checked elsewhere.
    let compares_records = spec.sample.records != Records::None;
    let plan = if compares_records {
        plan::plan(
            &overlaps,
            spec.sample.records.budget(),
            spec.sample.range,
            begin.seed,
        )
    } else {
        plan::Plan {
            ranges: Vec::new(),
            complete: false,
        }
    };
    let scope_of = |tp: &TopicPartition| begin.scopes.iter().find(|s| &s.tp == tp);
    let mut ranges: Vec<RangeEntry> = Vec::new();
    for e in entries.iter().filter(|e| e.kind == "range") {
        ranges.push(from_body(e)?);
    }
    let mut done: HashSet<String> = ranges.iter().map(|r| r.id.clone()).collect();
    let mut floors = Floors::default();
    let mut ends = EndWatch::new(&begin.scopes, &entries)?;
    for range in &plan.ranges {
        if done.contains(&range.id()) {
            continue;
        }
        let scope = scope_of(&range.tp).expect("a planned range has its scope");
        let entry = run_range(
            old,
            new,
            spec,
            scope,
            range,
            &mut floors,
            &mut ends,
            Some(&mut journal),
        )?;
        journal.append("range", to_body(&entry))?;
        done.insert(entry.id.clone());
        ranges.push(entry);
    }

    // 3. Groups and schemas.
    let groups: GroupsReport = match entries.iter().find(|e| e.kind == "groups") {
        Some(e) => from_body(e)?,
        None => {
            let g = check_groups(old, new, spec, &begin.scopes)?;
            journal.append("groups", to_body(&g))?;
            g
        }
    };
    let schemas: SchemasReport = match entries.iter().find(|e| e.kind == "schemas") {
        Some(e) => from_body(e)?,
        None => {
            let ids: BTreeSet<u32> = ranges.iter().flat_map(|r| r.schema_ids.clone()).collect();
            let topics: BTreeSet<&str> = begin.scopes.iter().map(|s| s.tp.topic.as_str()).collect();
            let s = check_schemas(old, new, &ids, &topics)?;
            journal.append("schemas", to_body(&s))?;
            s
        }
    };

    // 4. The ends, twice; then the last records before the mark.
    let mut first_ends = Vec::new();
    for s in &begin.scopes {
        first_ends.push(old.bounds(&s.tp)?);
    }
    let wait = spec.fence_wait_ms()?;
    if wait > 0 {
        (opts.sleep)(Duration::from_millis(wait));
    }
    let mut fenced = true;
    let mut partitions = Vec::new();
    let mut late_findings = Vec::new();
    for (scope, first) in begin.scopes.iter().zip(&first_ends) {
        let tp = &scope.tp;
        let bo = old.bounds(tp)?;
        let bn = new.bounds(tp)?;
        ends.saw(tp, bn.end);
        ends.flush(&mut journal, tp)?;
        fenced &= bo.end == first.end;
        // The old-side offset the copy has reached.
        let reached = match spec.offsets {
            Offsets::Preserved => bn.end,
            Offsets::Translated => {
                let o = translated_overlap(
                    old,
                    new,
                    spec,
                    tp,
                    (bo, bn),
                    &mut ends,
                    Some(&mut journal),
                )?;
                late_findings.extend(o.findings);
                ends.flush(&mut journal, tp)?;
                o.met.1
            }
        };
        // Behind is in records. Offsets past `reached` that hold none (a transaction's
        // marker, an aborted transaction, compaction) are not behind: a copy that produced
        // the records again never has them.
        let behind = records_between(old, tp, reached, bo.end, spec.level_within)?;
        // At the mark, the new side must hold nothing past the copy of the old side's last
        // record: a client already writing to the new side, or a link that wrote its last
        // records again. No range reads there, so it is looked at here.
        let mut past_mark = Vec::new();
        if fenced && behind == 0 {
            past_mark = match spec.offsets {
                Offsets::Preserved if bn.end > bo.end => {
                    let extra = records_between(new, tp, bo.end, bn.end, PAST_MARK_MOST)?;
                    (extra > 0)
                        .then(|| {
                            Finding::at(Kind::MissingOnOld, tp, None, Some(bo.end))
                                .records(extra as u64)
                                .detail("the new side holds records past the old side's end")
                        })
                        .into_iter()
                        .collect()
                }
                Offsets::Preserved => Vec::new(),
                Offsets::Translated => past_the_mark(old, new, spec, scope, (bo, bn))?,
            };
        }
        let mark_from = bo.end - spec.sample.range as i64;
        if compares_records && fenced && behind == 0 && bo.end > scope.lo {
            // The last `range` offsets before the mark are compared: the parts of them no range
            // has read yet, so a record is compared, and counted, once, and none is missed. A
            // run that compares no record (`records: none`) reads none of them either.
            let window = (mark_from.max(scope.lo).max(bo.start), bo.end);
            for (from, to) in unread(&ranges, tp, window) {
                let mark = Range {
                    tp: tp.clone(),
                    from,
                    to,
                    why: Why::Mark,
                };
                let entry = run_range(
                    old,
                    new,
                    spec,
                    scope,
                    &mark,
                    &mut floors,
                    &mut ends,
                    Some(&mut journal),
                )?;
                journal.append("range", to_body(&entry))?;
                ranges.push(entry);
            }
        }
        if fenced {
            // Fenced means the old side's end held through every read of its mark, the last
            // included: what was found past the mark is only so if it did.
            if old.bounds(tp)?.end != bo.end {
                fenced = false;
                past_mark.clear();
            }
        }
        late_findings.extend(past_mark);
        partitions.push(PartitionReport {
            topic: tp.topic.clone(),
            partition: tp.partition,
            old: bo,
            new: bn,
            behind,
        });
    }
    // A begin that already said the two sides do not meet says it once.
    late_findings.retain(|f| {
        !begin
            .findings
            .iter()
            .any(|b| b.kind == f.kind && b.topic == f.topic && b.partition == f.partition)
    });

    // 5. The verdict.
    let (drift_findings, drift_unexplained) = match spec.offsets {
        Offsets::Translated => drift(&ranges),
        Offsets::Preserved => (Vec::new(), 0),
    };
    let mut findings_by_kind: BTreeMap<Kind, u64> = BTreeMap::new();
    let mut findings: Vec<Finding> = Vec::new();
    let all = begin
        .findings
        .iter()
        .chain(&late_findings)
        .chain(&drift_findings)
        .chain(&groups.findings)
        .chain(&schemas.findings);
    for f in all {
        *findings_by_kind.entry(f.kind).or_insert(0) += f.records;
        findings.push(f.clone());
    }
    for r in &ranges {
        for (kind, n) in &r.by_kind {
            *findings_by_kind.entry(*kind).or_insert(0) += n;
        }
        findings.extend(r.findings.iter().cloned());
    }
    findings.truncate(spec.max_findings);

    let equal_records: u64 = ranges.iter().map(|r| r.equal).sum();
    let range_unverified: u64 = ranges.iter().map(|r| r.unverified).sum();
    let found: u64 = findings_by_kind.values().sum();
    let behind_records: i64 = partitions.iter().map(|p| p.behind).sum();
    let complete = plan.complete && range_unverified == 0;
    let new_end_went_back: Vec<EndBack> = ends
        .back
        .iter()
        .map(|(tp, &(from, to))| EndBack {
            topic: tp.topic.clone(),
            partition: tp.partition,
            from,
            to,
        })
        .collect();
    let state = if found > 0 || !findings.is_empty() {
        State::Diverged
    } else if partitions.iter().any(|p| p.behind > spec.level_within) {
        State::Copying
    } else if fenced
        && behind_records == 0
        && new_end_went_back.is_empty()
        && drill.is_none()
        && compares_records
    {
        State::Proven
    } else if fenced {
        // A drill whose ends would have made it proven is fenced: it altered what it read, so
        // it shows that a fault is caught, and never that the copy is sound. So is a run that
        // compared no record (`records: none`): its ends say nothing of the records.
        State::Fenced
    } else {
        State::Level
    };
    let mut report = Report {
        state,
        offsets: spec.offsets,
        seed: begin.seed,
        fenced,
        behind_records,
        ranges: ranges.len() as u64,
        equal_records,
        complete,
        fewer_than_one_in: if found == 0 && !complete && compares_records {
            plan::one_in(equal_records)
        } else {
            None
        },
        records_not_compared: !compares_records,
        unverified_records: begin.unverified + range_unverified,
        findings_by_kind,
        findings,
        drift_unexplained_records: drift_unexplained,
        groups,
        schemas,
        settings: begin.settings.clone(),
        partitions,
        new_end_went_back,
        drill: begin.drill,
        journal: JournalRef::default(),
    };
    journal.append("verdict", to_body(&report))?;
    report.journal = journal_ref(&journal);
    Ok(report)
}

/// One range of old-side offsets, asked again now (`--only`), outside any run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeCheck {
    pub topic: String,
    pub partition: i32,
    pub from: i64,
    pub to: i64,
    /// Records found equal, records that could not be judged, and records past where the new
    /// side ends (not copied yet: lag).
    pub equal_records: u64,
    pub unverified_records: u64,
    pub not_copied_yet: u64,
    pub findings_by_kind: BTreeMap<Kind, u64>,
    pub findings: Vec<Finding>,
}

impl RangeCheck {
    /// What it found, for a person.
    pub fn text(&self) -> String {
        use std::fmt::Write as _;
        let mut s = String::new();
        let found: u64 = self.findings_by_kind.values().sum();
        let _ = writeln!(
            s,
            "range {}[{}] {}..{}: {} equal, {} unverified, {} not copied yet; {}",
            self.topic,
            self.partition,
            self.from,
            self.to,
            self.equal_records,
            self.unverified_records,
            self.not_copied_yet,
            if found == 0 {
                "nothing found wrong".to_string()
            } else {
                format!("{found} record(s) found wrong")
            }
        );
        for f in &self.findings {
            let at = match (f.old_offset, f.new_offset) {
                (Some(o), Some(n)) => format!("old {o}, new {n}"),
                (Some(o), None) => format!("old {o}"),
                (None, Some(n)) => format!("new {n}"),
                (None, None) => String::new(),
            };
            let _ = writeln!(
                s,
                "  {:?} at {at}: {} ({} record(s))",
                f.kind, f.detail, f.records
            );
        }
        s
    }
}

/// Where the two sides of `tp` stand now: the scope a range is read in, outside a run.
fn scope_now(
    old: &dyn Log,
    new: &dyn Log,
    spec: &TransitionSpec,
    tp: &TopicPartition,
    ends: &mut EndWatch,
) -> Result<(Scope, Vec<Finding>)> {
    let compacted = is_compacted(&old.settings(&tp.topic)?);
    let bo = old.bounds(tp)?;
    let bn = new.bounds(tp)?;
    ends.saw(tp, bn.end);
    let ((lo, hi, delta), (bo, bn), findings) = match spec.offsets {
        Offsets::Preserved => {
            let lo = bo.start.max(bn.start);
            ((lo, bo.end.min(bn.end).max(lo), 0), (bo, bn), Vec::new())
        }
        Offsets::Translated => {
            let o = translated_overlap(old, new, spec, tp, (bo, bn), ends, None)?;
            (o.met, o.read, o.findings)
        }
    };
    let scope = Scope {
        tp: tp.clone(),
        old: bo,
        new: bn,
        lo,
        hi,
        compacted,
        delta,
        new_high: None,
        new_end_back: None,
    };
    Ok((scope, findings))
}

fn checked_range(
    tp: &TopicPartition,
    (from, to): (i64, i64),
    e: RangeEntry,
    met: Vec<Finding>,
) -> RangeCheck {
    let mut by_kind = e.by_kind;
    for f in &met {
        *by_kind.entry(f.kind).or_insert(0) += f.records;
    }
    RangeCheck {
        topic: tp.topic.clone(),
        partition: tp.partition,
        from,
        to,
        equal_records: e.equal,
        unverified_records: e.unverified,
        not_copied_yet: e.beyond,
        findings_by_kind: by_kind,
        findings: met.into_iter().chain(e.findings).collect(),
    }
}

/// Ask one range of `tp` again, now: old-side offsets `from..to`, compared as a run compares
/// a range (read twice when it finds something, and again when a side moves under it). It
/// writes no journal and changes nothing: a finding that is gone a minute later was the copy
/// not there yet, and one that stays is in the copy.
pub fn check_range(
    old: &dyn Log,
    new: &dyn Log,
    spec: &TransitionSpec,
    tp: &TopicPartition,
    (from, to): (i64, i64),
) -> Result<RangeCheck> {
    spec.validate()?;
    if from >= to {
        return Err(Error::Spec(format!(
            "the range {from}..{to} holds no offset"
        )));
    }
    let mut ends = EndWatch::default();
    let (scope, met) = scope_now(old, new, spec, tp, &mut ends)?;
    let range = Range {
        tp: tp.clone(),
        from,
        to,
        why: Why::Asked,
    };
    let e = run_range(
        old,
        new,
        spec,
        &scope,
        &range,
        &mut Floors::default(),
        &mut ends,
        None,
    )?;
    Ok(checked_range(tp, (from, to), e, met))
}

/// What [`keep_range`] wrote.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Kept {
    /// The directory: `old/` and `new/` (topic dumps), and `transition.yaml`, a spec that
    /// referees them.
    pub dir: String,
    pub old_records: u64,
    pub new_records: u64,
    /// The new side's offsets kept: the copies of the old range, the first to the last.
    pub new_from: i64,
    pub new_to: i64,
}

fn write_dump(
    dir: &std::path::Path,
    tp: &TopicPartition,
    records: &[Record],
    settings: &BTreeMap<String, String>,
) -> Result<()> {
    use std::io::Write as _;
    let io = |e: std::io::Error| Error::Log {
        side: dir.display().to_string(),
        message: format!("keeping the range: {e}"),
    };
    let topic = dir.join("topics").join(&tp.topic);
    std::fs::create_dir_all(&topic).map_err(io)?;
    let mut f = std::fs::File::create(topic.join(format!("{}.jsonl", tp.partition))).map_err(io)?;
    for r in records {
        writeln!(f, "{}", crate::filelog::format_record(r)).map_err(io)?;
    }
    f.sync_all().map_err(io)?;
    std::fs::write(topic.join("settings.json"), to_body(settings).to_string()).map_err(io)
}

/// Keep one range of `tp` on this machine's disk, both sides' records as topic dumps, so it is
/// refereed again offline, as often as wanted, with the spec written beside them.
///
/// **The dumps hold the records themselves**, keys and values in the clear: this is where a
/// finding's contents can be looked at. Keep them where the data may be. `dir` must not exist.
pub fn keep_range(
    old: &dyn Log,
    new: &dyn Log,
    spec: &TransitionSpec,
    tp: &TopicPartition,
    (from, to): (i64, i64),
    dir: &std::path::Path,
) -> Result<Kept> {
    spec.validate()?;
    if from >= to {
        return Err(Error::Spec(format!(
            "the range {from}..{to} holds no offset"
        )));
    }
    if dir.exists() {
        return Err(Error::Spec(format!(
            "{} is already there: keep a range in a directory of its own",
            dir.display()
        )));
    }
    let mut ends = EndWatch::default();
    let (scope, _) = scope_now(old, new, spec, tp, &mut ends)?;
    let old_records = fetch_range(old, tp, from, to)?;
    // The new side's copies of them: the same offsets, or, for a translated copy, from the
    // copy of the first to the copy of the last (a record past it has nothing to meet in the
    // old dump, and would read as foreign offline).
    let (new_from, new_to) = match spec.offsets {
        Offsets::Preserved => (from, to),
        Offsets::Translated => {
            let (window, ts) = (spec.sample.window, spec.timestamps);
            let at = |r: &Record| find_anchor(new, tp, r, window, ts, Some(r.offset + scope.delta));
            let first = match old_records.first() {
                Some(r) => at(r)?,
                None => None,
            };
            let last = match old_records.last() {
                Some(r) => at(r)?,
                None => None,
            };
            let guess = (from + scope.delta, to + scope.delta);
            let lo = first.unwrap_or(guess.0);
            let hi = last.map_or(guess.1, |l| l + 1).max(lo);
            (lo, hi)
        }
    };
    let new_records = fetch_range(new, tp, new_from, new_to)?;
    write_dump(
        &dir.join("old"),
        tp,
        &old_records,
        &old.settings(&tp.topic)?,
    )?;
    write_dump(
        &dir.join("new"),
        tp,
        &new_records,
        &new.settings(&tp.topic)?,
    )?;
    let offsets = match spec.offsets {
        Offsets::Preserved => "preserved",
        Offsets::Translated => "translated",
    };
    let yaml = format!(
        "# The range {}[{}] {from}..{to}, kept: both sides' records, in the clear.\n\
         transition:\n  old: {{ dir: old }}\n  new: {{ dir: new }}\n  topics: [{}]\n  \
         offsets: {offsets}\n  timestamps: {}\n  sample: {{ records: all }}\n  fence_wait: 0s\n",
        tp.topic, tp.partition, tp.topic, spec.timestamps
    );
    std::fs::write(dir.join("transition.yaml"), yaml).map_err(|e| Error::Log {
        side: dir.display().to_string(),
        message: format!("keeping the range: {e}"),
    })?;
    Ok(Kept {
        dir: dir.display().to_string(),
        old_records: old_records.len() as u64,
        new_records: new_records.len() as u64,
        new_from,
        new_to,
    })
}
