//! The referee end to end: a clean copy, each fault a copy can have, a run that is killed and
//! carried on, what a sample's bound is worth, dumps on disk, and the drill.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::path::PathBuf;

use shapeshift_transition::drill::altered;
use shapeshift_transition::filelog::format_record;
use shapeshift_transition::run;
use shapeshift_transition::{
    check, journal, Bounds, Drill, Error, FileLog, Keep, Kind, Log, MemLog, Offsets, Options,
    Record, Recorder, Report, Require, Result, State, Tape, TopicPartition, TransitionSpec,
};

fn tp() -> TopicPartition {
    TopicPartition::new("orders", 0)
}

fn rec(n: i64) -> Record {
    Record {
        offset: n,
        timestamp_ms: 1_700_000_000_000 + n * 10,
        key: Some(format!("order-{n}").into_bytes()),
        value: Some(format!("{{\"id\":{n},\"amount\":{}}}", n * 3).into_bytes()),
        headers: vec![("trace".into(), Some(format!("t{n}").into_bytes()))],
    }
}

/// An old side with `n` records, and an exact copy of it.
fn pair(n: i64) -> (MemLog, MemLog) {
    let (old, new) = (MemLog::new("old"), MemLog::new("new"));
    for i in 0..n {
        old.push(&tp(), rec(i));
        new.push(&tp(), rec(i));
    }
    (old, new)
}

/// A copy of `old` that produced every record again, `shift` offsets on.
fn reproduced(old: &MemLog, shift: i64) -> MemLog {
    let new = MemLog::new("new");
    for mut r in old.records(&tp()) {
        r.offset += shift;
        new.push(&tp(), r);
    }
    new
}

fn spec(extra: &str) -> TransitionSpec {
    TransitionSpec::from_yaml(&format!(
        "transition:\n  old: {{ dir: old }}\n  new: {{ dir: new }}\n  topics: [orders]\n{extra}"
    ))
    .unwrap()
}

/// A spec that reads every record, so a fault is found for certain.
fn whole(extra: &str) -> TransitionSpec {
    spec(&format!(
        "  sample: {{ records: all, range: 100 }}\n{extra}"
    ))
}

fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!(
        "shapeshift-transition-{}-{name}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn opts(name: &str) -> Options {
    let mut o = Options::new(dir(name).join("check.journal"));
    o.seed = Some(7);
    // The journal's own tests cover syncing; these need not wait for a disk.
    o.durable = false;
    o
}

fn run(old: &dyn Log, new: &dyn Log, spec: &TransitionSpec, name: &str) -> Report {
    check(old, new, spec, &opts(name)).unwrap()
}

fn found(r: &Report) -> Vec<(Kind, u64)> {
    r.findings_by_kind.iter().map(|(k, n)| (*k, *n)).collect()
}

// ───────────────────────────── a clean copy ─────────────────────────────

#[test]
fn an_exact_copy_is_proven_and_a_sample_says_how_sure_it_is() {
    let (old, new) = pair(20_000);
    let r = run(
        &old,
        &new,
        &spec("  sample: { records: 3000, range: 100 }\n"),
        "clean-sample",
    );
    assert_eq!(r.state, State::Proven);
    assert!(r.fenced && !r.complete);
    assert_eq!((r.behind_records, r.found()), (0, 0));
    assert_eq!((r.ranges, r.equal_records), (30, 3_000));
    assert_eq!(r.fewer_than_one_in, Some(1_000));
    assert!(
        r.text().starts_with("transition: proven, by sample\n"),
        "{}",
        r.text()
    );
    assert!(
        r.bound().contains("fewer than 1 in 1000 differ, at 95%"),
        "{}",
        r.bound()
    );

    // With a budget past the whole, it says so, and claims no bound.
    let r = run(&old, &new, &whole(""), "clean-whole");
    assert_eq!(
        (r.state, r.complete, r.equal_records),
        (State::Proven, true, 20_000)
    );
    assert_eq!(r.fewer_than_one_in, None);
    assert!(r.text().starts_with("transition: proven\n"));
    assert!(r.bound().contains("every record both sides hold"));
}

#[test]
fn records_none_compares_no_record_and_is_never_proven() {
    // An exact, fenced copy: with records compared it is proven.
    let (old, new) = pair(20_000);
    let none = spec("  sample: { records: none }\n");
    let r = run(&old, &new, &none, "none-clean");
    assert_eq!(r.state, State::Fenced, "{}", r.text());
    assert!(r.fenced && r.records_not_compared && !r.complete);
    assert_eq!((r.ranges, r.equal_records, r.found()), (0, 0, 0));
    assert_eq!(r.fewer_than_one_in, None);
    assert!(r.text().starts_with("transition: fenced\n"), "{}", r.text());
    assert!(r.bound().contains("no record compared"), "{}", r.bound());
    let json = serde_json::to_value(&r).unwrap();
    assert_eq!(json["records_not_compared"], true, "{json}");

    // A record altered in the middle is not seen: nothing was compared, so nothing is claimed.
    let (old, new) = pair(20_000);
    new.alter(&tp(), 9_000, |x| x.value = Some(b"changed".to_vec()));
    let r = run(&old, &new, &none, "none-altered");
    assert_eq!((r.state, r.found()), (State::Fenced, 0));

    // The ends are still read: a copy behind is copying, and records past the old side's end
    // are still found at the mark.
    let (old, new) = pair(20_000);
    new.truncate(&tp(), 15_000);
    let r = run(&old, &new, &none, "none-behind");
    assert_eq!(r.state, State::Copying);
    let (old, new) = pair(1_000);
    new.push(&tp(), rec(1_000));
    let r = run(&old, &new, &none, "none-past-end");
    assert_eq!(found(&r), [(Kind::MissingOnOld, 1)]);

    // `records: 0` is not `none`: it still reads each partition's first and last range, and
    // a run that compared records says nothing new in its JSON.
    let (old, new) = pair(20_000);
    let r = run(
        &old,
        &new,
        &spec("  sample: { records: 0, range: 100 }\n"),
        "zero",
    );
    assert!(r.ranges > 0 && !r.records_not_compared);
    let json = serde_json::to_value(&r).unwrap();
    assert!(json.get("records_not_compared").is_none(), "{json}");
}

#[test]
fn a_copy_that_is_behind_is_copying_then_level() {
    let (old, new) = pair(5_000);
    for i in 5_000..7_500 {
        old.push(&tp(), rec(i));
    }
    let r = run(&old, &new, &whole(""), "behind-far");
    assert_eq!(
        (r.state, r.behind_records, r.found()),
        (State::Copying, 2_500, 0)
    );
    assert!(!r.state.satisfies(Require::Level));

    for i in 5_000..7_000 {
        new.push(&tp(), rec(i));
    }
    // 500 behind, within the default 1,000: level, and fenced, but not proven.
    let r = run(&old, &new, &whole(""), "behind-near");
    assert_eq!((r.state, r.behind_records), (State::Fenced, 500));
    assert!(r.state.satisfies(Require::Level) && !r.state.satisfies(Require::Proven));
}

// ───────────────────────── each fault a copy can have ─────────────────────────

#[test]
fn a_dropped_an_altered_and_a_stripped_record_are_each_found() {
    let (old, new) = pair(2_000);
    new.remove(&tp(), 700);
    new.alter(&tp(), 1_200, |r| {
        r.value = Some(b"{\"id\":1200,\"amount\":1}".to_vec())
    });
    new.alter(&tp(), 1_500, |r| r.headers.clear());
    let r = run(&old, &new, &whole(""), "faults");
    assert_eq!(r.state, State::Diverged);
    assert_eq!(found(&r), [(Kind::Differs, 2), (Kind::MissingOnNew, 1)]);
    let places: Vec<(Kind, Option<i64>, &str)> = r
        .findings
        .iter()
        .map(|f| (f.kind, f.old_offset, f.detail.as_str()))
        .collect();
    assert_eq!(
        places,
        [
            (Kind::MissingOnNew, Some(700), ""),
            (Kind::Differs, Some(1_200), "the value differs"),
            (Kind::Differs, Some(1_500), "the headers differs"),
        ]
    );
    assert_eq!(r.equal_records, 1_997);
    assert_eq!(r.fewer_than_one_in, None);
}

#[test]
fn nothing_a_run_writes_holds_a_key_or_a_value() {
    let (old, new) = pair(300);
    old.alter(&tp(), 150, |r| {
        r.key = Some(b"card-4111111111111111".to_vec());
        r.value = Some(b"secret-payload".to_vec());
    });
    new.alter(&tp(), 150, |r| {
        r.key = Some(b"card-4111111111111111".to_vec());
        r.value = Some(b"other-secret".to_vec());
    });
    let o = opts("no-contents");
    let r = check(&old, &new, &whole(""), &o).unwrap();
    assert_eq!(found(&r), [(Kind::Differs, 1)]);
    let written = format!(
        "{}\n{}\n{}",
        r.text(),
        serde_json::to_string(&r).unwrap(),
        std::fs::read_to_string(&o.journal).unwrap()
    );
    for secret in [
        "4111111111111111",
        "secret-payload",
        "other-secret",
        "order-150",
    ] {
        assert!(!written.contains(secret), "{secret} was written");
    }
}

#[test]
fn records_past_the_old_end_and_a_hole_are_found() {
    // Something else wrote to the new side.
    let (old, new) = pair(1_000);
    new.push(&tp(), rec(1_000));
    new.push(&tp(), rec(1_001));
    let r = run(&old, &new, &whole(""), "past-end");
    assert_eq!(found(&r), [(Kind::MissingOnOld, 2)]);

    // The old side let go of offsets the copy never reached.
    let (old, new) = pair(1_000);
    for i in 1_000..3_000 {
        old.push(&tp(), rec(i));
    }
    old.retain_from(&tp(), 1_400);
    let r = run(&old, &new, &whole(""), "hole");
    assert_eq!(found(&r), [(Kind::Hole, 400)]);
    assert_eq!(r.state, State::Diverged);
}

#[test]
fn history_only_the_new_side_holds_is_unverified_not_equal() {
    let (old, new) = pair(1_000);
    old.retain_from(&tp(), 300);
    let r = run(&old, &new, &whole(""), "unverified");
    assert_eq!(
        (r.state, r.unverified_records, r.equal_records),
        (State::Proven, 300, 700)
    );
}

#[test]
fn another_partition_count_and_another_cleanup_policy_are_found() {
    let (old, new) = pair(100);
    let p1 = TopicPartition::new("orders", 1);
    old.push(&p1, rec(0));
    old.set("orders", "cleanup.policy", "compact");
    old.set("orders", "retention.ms", "604800000");
    new.set("orders", "cleanup.policy", "delete");
    new.set("orders", "retention.ms", "86400000");
    let r = run(&old, &new, &whole(""), "settings");
    assert_eq!(found(&r), [(Kind::Partitions, 1), (Kind::CleanupPolicy, 1)]);
    // Other settings are printed, not judged.
    let names: Vec<&str> = r.settings.iter().map(|d| d.name.as_str()).collect();
    assert_eq!(names, ["cleanup.policy", "retention.ms"]);
}

#[test]
fn a_compacted_topic_does_not_count_a_record_one_side_compacted_away() {
    let (old, new) = pair(1_000);
    for log in [&old, &new] {
        log.set("orders", "cleanup.policy", "compact");
    }
    // Each side has compacted away records the other still holds.
    old.remove(&tp(), 10);
    new.remove(&tp(), 20);
    new.remove(&tp(), 21);
    let r = run(&old, &new, &whole(""), "compacted");
    assert_eq!(
        (r.state, r.found(), r.unverified_records),
        (State::Proven, 0, 3)
    );
    assert!(!r.complete);
    // A record both sides hold must still be equal.
    new.alter(&tp(), 500, |r| r.value = None);
    assert_eq!(
        found(&run(&old, &new, &whole(""), "compacted-differs")),
        [(Kind::Differs, 1)]
    );
}

#[test]
fn a_group_that_would_skip_is_found_and_one_that_reads_again_is_counted() {
    let (old, new) = pair(1_000);
    old.commit("billing", &tp(), 800);
    new.commit("billing", &tp(), 760);
    old.commit("audit", &tp(), 500);
    new.commit("audit", &tp(), 500);
    let r = run(&old, &new, &whole(""), "groups-ok");
    assert_eq!(
        (r.state, r.groups.checked, r.groups.reading_again_records),
        (State::Proven, 2, 40)
    );

    new.commit("audit", &tp(), 520);
    old.commit("search", &tp(), 10);
    let r = run(&old, &new, &whole(""), "groups-bad");
    assert_eq!(found(&r), [(Kind::GroupAhead, 20), (Kind::GroupMissing, 1)]);
    assert!(r
        .findings
        .iter()
        .any(|f| f.detail.contains("`audit` would skip")));

    // Only the groups a spec names are looked at.
    let r = run(&old, &new, &whole("  groups: [billing]\n"), "groups-named");
    assert_eq!((r.state, r.groups.checked), (State::Proven, 1));
}

#[test]
fn a_schema_id_that_means_something_else_is_found() {
    let (old, new) = pair(200);
    for (o, id) in [(50, 7u32), (60, 8), (70, 9)] {
        for log in [&old, &new] {
            log.alter(&tp(), o, |r| {
                let mut v = vec![0];
                v.extend(id.to_be_bytes());
                v.extend(b"avro-bytes");
                r.value = Some(v);
            });
        }
    }
    for log in [&old, &new] {
        log.register(7, "{\"type\":\"record\",\"name\":\"Order\"}");
    }
    old.register(8, "{\"type\":\"record\",\"name\":\"Refund\"}");
    new.register(8, "{\"type\":\"record\",\"name\":\"Payment\"}");
    old.register(9, "{\"type\":\"string\"}");
    let r = run(&old, &new, &whole(""), "schemas");
    assert_eq!(found(&r), [(Kind::Schema, 2)]);
    assert_eq!((r.schemas.seen, r.schemas.checked), (3, 2));
    let details: Vec<&str> = r
        .schemas
        .findings
        .iter()
        .map(|f| f.detail.as_str())
        .collect();
    assert!(details[0].contains("another schema") && details[1].contains("no schema"));

    // With no registry on either side, ids are counted and nothing is claimed.
    let (old, new) = pair(10);
    for log in [&old, &new] {
        log.alter(&tp(), 5, |r| r.value = Some(vec![0, 0, 0, 0, 3, 1]));
    }
    let r = run(&old, &new, &whole(""), "schemas-none");
    assert_eq!((r.state, r.schemas.unresolved), (State::Proven, 1));
}

#[test]
fn a_sides_registry_is_on_its_tape_and_a_replay_rules_as_the_run_did() {
    let (old, new) = pair(200);
    for (o, id) in [(50, 7u32), (60, 8)] {
        for log in [&old, &new] {
            log.alter(&tp(), o, |r| {
                let mut v = vec![0];
                v.extend(id.to_be_bytes());
                v.extend(b"avro-bytes");
                r.value = Some(v);
            });
        }
    }
    for log in [&old, &new] {
        log.register(7, "{\"type\":\"string\"}");
    }
    // The new side's registry lacks id 8, holds another history of `orders-value`, and has
    // no `orders-key`.
    old.register(8, "{\"type\":\"record\",\"name\":\"Refund\"}");
    old.register_subject("orders-value", &[1, 2], 8);
    new.register_subject("orders-value", &[1], 7);
    old.register_subject("orders-key", &[1], 7);

    let live = run(&old, &new, &whole(""), "registry-live");
    assert_eq!(found(&live), [(Kind::Schema, 3)]);
    assert_eq!((live.schemas.checked, live.schemas.unresolved), (1, 0));
    assert_eq!(live.schemas.subjects, 2);

    let path = dir("registry-tape").join("run.tape");
    let rec = Recorder::create(&path, Keep::Digests, false).unwrap();
    let taped = check(
        &rec.side(&old).unwrap(),
        &rec.side(&new).unwrap(),
        &whole(""),
        &opts("registry-rec"),
    )
    .unwrap();
    let tape = Tape::open_at(&path, &rec.head()).unwrap();
    let played = check(
        &tape.side("old"),
        &tape.side("new"),
        &whole(""),
        &opts("registry-play"),
    )
    .unwrap();
    let ruling = |r: &Report| {
        let mut r = r.clone();
        r.journal = Default::default();
        serde_json::to_value(&r).unwrap()
    };
    assert_eq!(ruling(&taped), ruling(&live), "recorded");
    assert_eq!(ruling(&played), ruling(&live), "replayed");
}

#[test]
fn a_producer_that_has_not_stopped_keeps_the_copy_from_being_proven() {
    let (old, new) = pair(1_000);
    old.drip(&tp(), (1_000..1_050).map(rec).collect());
    let r = run(&old, &new, &whole(""), "not-fenced");
    assert!(!r.fenced);
    assert_eq!((r.state, r.found()), (State::Level, 0));
    assert!(r.behind_records > 0);
    assert!(r.state.satisfies(Require::Level) && !r.state.satisfies(Require::Proven));
    assert!(r.text().contains("still taking writes"));
}

#[test]
fn the_wait_between_the_two_reads_is_the_specs() {
    thread_local!(static WAITED: Cell<u64> = const { Cell::new(0) });
    let (old, new) = pair(100);
    let mut o = opts("fence-wait");
    o.sleep = |d| WAITED.with(|w| w.set(w.get() + d.as_millis() as u64));
    check(&old, &new, &whole("  fence_wait: 30s\n"), &o).unwrap();
    assert_eq!(WAITED.with(Cell::get), 30_000);
}

// ─────────────────────── a copy that does not keep offsets ───────────────────────

const TRANSLATED: &str = "  offsets: translated\n";

#[test]
fn a_reproduced_copy_is_proven_at_other_offsets() {
    let (old, _) = pair(5_000);
    let new = reproduced(&old, 40_000);
    old.commit("billing", &tp(), 3_000);
    new.commit("billing", &tp(), 42_990);
    let r = run(&old, &new, &whole(TRANSLATED), "translated");
    assert_eq!(
        (r.state, r.equal_records, r.found()),
        (State::Proven, 5_000, 0)
    );
    assert_eq!((r.groups.checked, r.groups.reading_again_records), (1, 10));

    new.commit("billing", &tp(), 43_005);
    let r = run(&old, &new, &whole(TRANSLATED), "translated-ahead");
    assert_eq!(found(&r), [(Kind::GroupAhead, 5)]);
}

#[test]
fn a_reproduced_copy_that_is_behind_is_measured_on_the_old_side() {
    let (old, _) = pair(5_000);
    let new = reproduced(&old, 9);
    for i in 5_000..5_300 {
        old.push(&tp(), rec(i));
    }
    let r = run(&old, &new, &whole(TRANSLATED), "translated-behind");
    assert_eq!(
        (r.state, r.behind_records, r.found()),
        (State::Fenced, 300, 0)
    );
}

#[test]
fn records_repeated_or_lost_where_no_range_was_read_show_in_the_offset_gap() {
    // Only the first and the last range are read: the fault is in neither.
    let ends_only = "  offsets: translated\n  sample: { records: 1, range: 100 }\n";
    let (old, _) = pair(10_000);

    // The copy wrote five records twice, in the middle.
    let new = MemLog::new("new");
    let mut at = 0;
    for r in old.records(&tp()) {
        let repeat = if (5_000..5_005).contains(&r.offset) {
            2
        } else {
            1
        };
        for _ in 0..repeat {
            new.push(
                &tp(),
                Record {
                    offset: at,
                    ..r.clone()
                },
            );
            at += 1;
        }
    }
    let r = run(&old, &new, &spec(ends_only), "drift-repeated");
    assert_eq!((r.ranges, r.equal_records), (2, 200));
    assert_eq!(found(&r), [(Kind::Drift, 5)]);
    assert!(r.findings[0]
        .detail
        .contains("repeated or added between old offsets 100 and 9900"));

    // The copy skipped three records, in the middle.
    let new = MemLog::new("new");
    let kept = old
        .records(&tp())
        .into_iter()
        .filter(|r| !(7_000..7_003).contains(&r.offset));
    for (at, r) in kept.enumerate() {
        let offset = at as i64;
        new.push(&tp(), Record { offset, ..r });
    }
    let r = run(&old, &new, &spec(ends_only), "drift-lost");
    assert_eq!(found(&r), [(Kind::Drift, 3)]);
    assert!(r.findings[0].detail.contains("3 record(s) were lost"));

    // The same faults, with every range read, are found where they are.
    let r = run(&old, &new, &whole(TRANSLATED), "drift-whole");
    assert_eq!(found(&r), [(Kind::Lost, 3)]);
    assert_eq!(r.findings[0].old_offset, Some(7_000));
}

#[test]
fn a_restamped_copy_is_matched_by_place_when_timestamps_are_left_out() {
    let (old, _) = pair(3_000);
    let new = MemLog::new("new");
    for mut r in old.records(&tp()) {
        r.offset += 77;
        r.timestamp_ms = 1_900_000_000_000 + r.offset;
        new.push(&tp(), r);
    }
    // Judged by timestamps, nothing lines up.
    let r = run(&old, &new, &whole(TRANSLATED), "restamped-strict");
    assert_eq!(r.state, State::Diverged);
    // Told the copy re-stamps, it is the same copy.
    let lax = format!("{TRANSLATED}  timestamps: false\n");
    let r = run(&old, &new, &whole(&lax), "restamped-lax");
    assert_eq!((r.state, r.equal_records), (State::Proven, 3_000));
}

// ───────────────────────── killed, and carried on ─────────────────────────

/// A side that fails after a number of reads, and counts the reads it served.
struct Flaky<'a> {
    inner: &'a dyn Log,
    left: Cell<usize>,
    served: Cell<usize>,
}

impl<'a> Flaky<'a> {
    fn new(inner: &'a dyn Log, left: usize) -> Self {
        Flaky {
            inner,
            left: Cell::new(left),
            served: Cell::new(0),
        }
    }
}

impl Log for Flaky<'_> {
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
    fn fetch(&self, tp: &TopicPartition, from: i64, max: usize) -> Result<Vec<Record>> {
        if self.left.get() == 0 {
            return Err(Error::Log {
                side: "old".into(),
                message: "the connection was lost".into(),
            });
        }
        self.left.set(self.left.get() - 1);
        self.served.set(self.served.get() + 1);
        self.inner.fetch(tp, from, max)
    }
    fn offset_for_time(&self, tp: &TopicPartition, t: i64) -> Result<Option<i64>> {
        self.inner.offset_for_time(tp, t)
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
}

#[test]
fn a_run_that_is_killed_carries_on_from_its_journal_and_reads_nothing_twice() {
    let (old, new) = pair(10_000);
    new.alter(&tp(), 4_242, |r| r.value = None);
    let s = spec("  sample: { records: all, range: 500 }\n");

    // A run that is never interrupted, for comparison: 20 ranges, one read of each side each,
    // and a second of the range that found something (a finding stands when it is found again).
    let whole_old = Flaky::new(&old, usize::MAX);
    let clean = check(&whole_old, &new, &s, &opts("resume-clean")).unwrap();
    assert_eq!((clean.ranges, whole_old.served.get()), (20, 21));

    // The same run, losing the old side after 8 reads.
    let o = opts("resume");
    let dying = Flaky::new(&old, 8);
    let err = check(&dying, &new, &s, &o).unwrap_err().to_string();
    assert!(err.contains("the connection was lost"), "{err}");
    let kept = journal::verify(&o.journal).unwrap();
    let kinds: Vec<&str> = kept.entries.iter().map(|e| e.kind.as_str()).collect();
    assert_eq!(kinds.iter().filter(|k| **k == "range").count(), 8);
    assert_eq!((kinds[0], kinds.contains(&"verdict")), ("begin", false));

    // The process died mid-write too: half a line is left at the end.
    let mut bytes = std::fs::read(&o.journal).unwrap();
    bytes.extend_from_slice(br#"{"seq":9,"prev":"#);
    std::fs::write(&o.journal, bytes).unwrap();

    // Carried on: only the 12 ranges that were not done are read (the one with the finding
    // twice), and the verdict is the one the uninterrupted run reached.
    let again = Flaky::new(&old, usize::MAX);
    let resumed = check(&again, &new, &s, &o).unwrap();
    assert_eq!(again.served.get(), 13);
    assert_eq!(found(&resumed), [(Kind::Differs, 1)]);
    let same = |r: &Report| {
        (
            r.state,
            r.ranges,
            r.equal_records,
            r.findings.clone(),
            r.seed,
        )
    };
    assert_eq!(same(&resumed), same(&clean));
    let after = journal::verify(&o.journal).unwrap();
    assert!(!after.torn);
    assert_eq!(after.entries.last().unwrap().kind, "verdict");
    assert_eq!(resumed.journal.head, after.head);

    // Finished: asked again, it answers from the journal and reads neither side.
    let never = Flaky::new(&old, 0);
    let third = check(&never, &new, &s, &o).unwrap();
    assert_eq!((never.served.get(), same(&third)), (0, same(&resumed)));
    assert_eq!(third.journal.head, resumed.journal.head);
}

#[test]
fn a_journal_is_one_checks_only() {
    let (old, new) = pair(500);
    let o = opts("bound-to-spec");
    check(&old, &new, &whole(""), &o).unwrap();
    let other = whole("  level_within: 5\n");
    let err = check(&old, &new, &other, &o).unwrap_err().to_string();
    assert!(err.contains("another spec"), "{err}");

    // And it keeps its seed.
    let o = opts("bound-to-seed");
    let dying = Flaky::new(&old, 1);
    let sampled = spec("  sample: { records: 300, range: 100 }\n");
    assert!(check(&dying, &new, &sampled, &o).is_err());
    let mut reseeded = o.clone();
    reseeded.seed = Some(8);
    let err = check(&old, &new, &sampled, &reseeded)
        .unwrap_err()
        .to_string();
    assert!(err.contains("began with seed 7"), "{err}");
}

#[test]
fn a_changed_journal_is_refused_and_a_run_changes_nothing_else() {
    let (old, new) = pair(2_000);
    new.alter(&tp(), 900, |r| r.key = None);
    let s = spec("  sample: { records: all, range: 500 }\n");
    let o = opts("tampered");
    // Lost after 4 reads: the first range, the second (its finding read twice) and the third
    // are journaled and the fourth is cut off, so the finding is not on the last line.
    let dying = Flaky::new(&old, 4);
    assert!(check(&dying, &new, &s, &o).is_err());

    // Someone edits the range that held the finding to say it was clean.
    let text = std::fs::read_to_string(&o.journal).unwrap();
    assert!(text.contains("\"differs\":1"));
    std::fs::write(&o.journal, text.replace("\"differs\":1", "\"differs\":0")).unwrap();
    let err = check(&old, &new, &s, &o).unwrap_err().to_string();
    assert!(err.contains("not trusted"), "{err}");
    // The directory holds the journal and nothing else.
    let names: Vec<String> = std::fs::read_dir(o.journal.parent().unwrap())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(names, ["check.journal"]);
}

// ───────────────────────── what a sample's bound is worth ─────────────────────────

#[test]
fn one_wrong_record_in_a_thousand_is_seen_by_about_95_in_100_samples_of_three_thousand() {
    // 20,000 records, 20 of them wrong: one in a thousand. Each wrong record is in a range of
    // its own, and none is in the first or the last range, which every run reads.
    let (old, new) = pair(20_000);
    for i in 0..20 {
        new.alter(&tp(), 437 + i * 977, |r| r.value = Some(b"wrong".to_vec()));
    }
    let s = spec("  sample: { records: 3000, range: 100 }\n");
    let journal = dir("bound").join("check.journal");
    let (runs, mut caught) = (400, 0);
    for seed in 0..runs {
        let _ = std::fs::remove_file(&journal);
        let mut o = Options::new(&journal);
        (o.seed, o.durable) = (Some(seed), false);
        let r = check(&old, &new, &s, &o).unwrap();
        assert_eq!(r.equal_records + r.found(), 3_000);
        caught += u64::from(r.state == State::Diverged);
    }
    // 1 − e^(−3000/1000) is 95.0%. Drawing 28 of 198 ranges without repeats does a little
    // better: 95.6%. Over 400 samples that is 382, give or take 12 (three deviations).
    assert!((366..=396).contains(&caught), "{caught} of {runs}");
}

// ───────────────────────────── dumps on disk ─────────────────────────────

fn write_dump(dir: &std::path::Path, records: &[Record]) {
    let topic = dir.join("topics").join("orders");
    std::fs::create_dir_all(&topic).unwrap();
    let lines: Vec<String> = records.iter().map(format_record).collect();
    std::fs::write(topic.join("0.jsonl"), lines.join("\n") + "\n").unwrap();
}

#[test]
fn two_dumps_are_refereed_from_disk_through_a_spec_file() {
    let base = dir("dumps");
    let records: Vec<Record> = (0..3_000).map(rec).collect();
    write_dump(&base.join("old"), &records);
    // The new side produced the records again from offset 500, and its first record is a
    // different one.
    let mut copy: Vec<Record> = records
        .iter()
        .cloned()
        .map(|mut r| {
            r.offset += 500;
            r
        })
        .collect();
    write_dump(&base.join("new"), &copy);
    std::fs::write(
        base.join("old").join("groups.json"),
        r#"{"billing":{"orders":{"0":1000}}}"#,
    )
    .unwrap();
    std::fs::write(
        base.join("new").join("groups.json"),
        r#"{"billing":{"orders":{"0":1490}}}"#,
    )
    .unwrap();
    let spec_file = base.join("transition.yaml");
    std::fs::write(
        &spec_file,
        "transition:\n  old: { dir: old }\n  new: { dir: new }\n  topics: ['ord*']\n  \
         offsets: translated\n  sample: { records: 1200, range: 200 }\n",
    )
    .unwrap();

    // Through the library: the index finds ranges in the middle of the file.
    let old = FileLog::open("old", base.join("old")).unwrap();
    let new = FileLog::open("new", base.join("new")).unwrap();
    assert_eq!(
        old.bounds(&tp()).unwrap(),
        Bounds {
            start: 0,
            end: 3_000
        }
    );
    assert_eq!(new.fetch(&tp(), 2_400, 2).unwrap()[0].offset, 2_400);
    assert_eq!(
        new.offset_for_time(&tp(), rec(1_234).timestamp_ms).unwrap(),
        Some(1_734)
    );
    let s = TransitionSpec::from_yaml(&std::fs::read_to_string(&spec_file).unwrap()).unwrap();
    assert_eq!(s.offsets, Offsets::Translated);
    let r = run(&old, &new, &s, "dumps-lib");
    assert_eq!(
        (r.state, r.ranges, r.equal_records),
        (State::Proven, 6, 1_200)
    );
    assert_eq!(r.groups.reading_again_records, 10);

    // Through a spec file, as the command runs it: the sides opened from where the spec is.
    let args = run::CheckArgs {
        spec: spec_file.clone(),
        journal: None,
        require: Some(Require::Proven),
        seed: Some(3),
        drill: None,
        insecure: false,
    };
    let checked = run::run_check(&args).unwrap();
    assert!(checked.reached(), "{}", checked.report.text());
    let text = checked.report.text();
    assert!(
        text.starts_with("transition: proven, by sample\n"),
        "{text}"
    );
    assert!(
        text.contains("fewer than 1 in 400 differ, at 95%"),
        "{text}"
    );
    let json = checked.to_json();
    assert_eq!(
        (&json["state"], &json["required"], &json["reached"]),
        (&"proven".into(), &"proven".into(), &true.into())
    );
    assert!(json["bound"]
        .as_str()
        .unwrap()
        .contains("fewer than 1 in 400"));
    let journal_file = base.join("transition.journal");
    let (holds, words) = run::verify_journal(&journal_file, None).unwrap();
    assert!(
        holds && words.contains("each following the one before"),
        "{words}"
    );
    // The head a run printed is what its journal must still end with.
    let head = journal::verify(&journal_file).unwrap().head;
    assert!(run::verify_journal(&journal_file, Some(&head)).unwrap().0);
    let (holds, words) = run::verify_journal(&journal_file, Some(&"0".repeat(64))).unwrap();
    assert!(
        !holds && words.contains("not the journal that run left"),
        "{words}"
    );
    // Asked again, the finished journal answers with the seed it began with.
    let again = run::run_check(&run::CheckArgs {
        seed: None,
        ..args.clone()
    })
    .unwrap();
    assert_eq!((again.report.state, again.report.seed), (State::Proven, 3));

    // A value changed in the copy: a new check (its own journal) is told, and does not reach
    // what was asked.
    copy[10].value = Some(b"tampered".to_vec());
    write_dump(&base.join("new"), &copy);
    let tampered = run::run_check(&run::CheckArgs {
        journal: Some(base.join("second.journal")),
        require: Some(Require::Level),
        ..args.clone()
    })
    .unwrap();
    assert!(!tampered.reached());
    let text = tampered.report.text();
    assert!(
        text.starts_with("transition: diverged\n") && text.contains("Differs"),
        "{text}"
    );

    // What cannot be checked is an error, not a ruling.
    let missing = run::run_check(&run::CheckArgs {
        spec: base.join("none.yaml"),
        ..args
    });
    assert!(matches!(missing, Err(e) if e.to_string().contains("none.yaml")));
}

// ─────────────── what a real broker showed (Kafka 3.9.2, 28 Nov 2026) ───────────────

/// An old side with an aborted transaction's offsets (no record a reader sees) between two
/// stretches of records, and two markers after its last record; and a copy that produced
/// every record again, so it has none of those offsets.
fn across_markers() -> (MemLog, MemLog) {
    let old = MemLog::new("old");
    for i in (0..300).chain(351..500) {
        old.push(&tp(), rec(i));
    }
    old.hold_to(&tp(), 502);
    let new = MemLog::new("new");
    for (i, mut r) in old.records(&tp()).into_iter().enumerate() {
        r.offset = i as i64;
        new.push(&tp(), r);
    }
    (old, new)
}

#[test]
fn offsets_that_hold_no_record_are_neither_a_loss_nor_behind() {
    let (old, new) = across_markers();
    let s = spec("  offsets: translated\n  sample: { records: all, range: 50 }\n");
    let r = run(&old, &new, &s, "across-markers");
    assert!(r.findings_by_kind.is_empty(), "{}", r.text());
    assert_eq!(r.behind_records, 0, "{}", r.text());
    assert_eq!(
        (r.state, r.equal_records),
        (State::Proven, 449),
        "{}",
        r.text()
    );
}

#[test]
fn records_that_arrive_after_the_plan_are_compared_once() {
    let (old, new) = pair(1_000);
    let late: Vec<Record> = (1_000..1_005).map(rec).collect();
    old.drip(&tp(), late.clone());
    new.drip(&tp(), late);
    let r = run(&old, &new, &whole(""), "arrive-late");
    assert_eq!(r.state, State::Proven, "{}", r.text());
    assert_eq!(r.equal_records, 1_005, "{}", r.text());
}

#[test]
fn the_whole_last_range_before_the_mark_is_compared_once_where_the_plan_did_not_read_it() {
    // Three chunks of 1,000: the plan reads the first and the last, not the one between. Three
    // records then arrive on both sides, and the old side is fenced at 2,503. The window before
    // the mark is 1,503..2,503: the part of it in the middle chunk is compared, and nothing
    // the plan read is compared again.
    let (old, new) = pair(2_500);
    let late: Vec<Record> = (2_500..2_503).map(rec).collect();
    old.drip(&tp(), late.clone());
    new.drip(&tp(), late);
    let s = spec("  sample: { records: 2000, range: 1000 }\n");
    let r = run(&old, &new, &s, "mark-window");
    assert_eq!(r.state, State::Proven, "{}", r.text());
    // 1,000 + 500 planned; 497 + 3 before the mark.
    assert_eq!(r.equal_records, 2_000, "{}", r.text());
}

#[test]
fn a_copy_whose_last_offset_is_a_marker_is_matched_to_its_last_record() {
    // A translated copy made by a transactional writer ends with a commit marker: the new
    // side's last offset holds no record.
    let (old, new) = pair(100);
    new.hold_to(&tp(), 101);
    let s = spec("  offsets: translated\n  sample: { records: all, range: 50 }\n");
    let r = run(&old, &new, &s, "new-ends-in-marker");
    assert!(r.findings_by_kind.is_empty(), "{}", r.text());
    assert_eq!(
        (r.state, r.behind_records),
        (State::Proven, 0),
        "{}",
        r.text()
    );
    assert_eq!(r.equal_records, 100);
}

#[test]
fn behind_is_counted_in_records_when_the_old_side_has_offsets_with_none() {
    // The copy has the first 100. The old side then has a record at 100, a stretch with no
    // record (an aborted transaction), a record at 1,100, and two markers: 2 records behind,
    // though 1,002 offsets.
    let (old, new) = pair(100);
    old.push(&tp(), rec(100));
    old.push(&tp(), rec(1_100));
    old.hold_to(&tp(), 1_102);
    let r = run(&old, &new, &spec(""), "behind-in-records");
    assert_eq!(r.behind_records, 2, "{}", r.text());
    assert_ne!(r.state, State::Copying, "{}", r.text());
}

// ──────────────────────── a link that started again ────────────────────────

/// A copy that went back to the start after `kill` records, as a link restarted before it
/// committed where it was does: the old side's records `0..kill`, then all of them again.
fn started_again(old: &MemLog, kill: i64) -> MemLog {
    let new = MemLog::new("new");
    let all = old.records(&tp());
    for (at, r) in all[..kill as usize].iter().chain(all.iter()).enumerate() {
        new.push(
            &tp(),
            Record {
                offset: at as i64,
                ..r.clone()
            },
        );
    }
    new
}

#[test]
fn a_copy_that_went_back_and_repeated_a_long_block_is_found_repeated_and_nothing_else() {
    // 10,000 records, the link killed at 4,321 and started again from the beginning: 4,321
    // repeats, far longer than the walk looks ahead, inside one range.
    let (old, _) = pair(10_000);
    let new = started_again(&old, 4_321);
    for range in [100, 1_000, 10_000] {
        let s = spec(&format!(
            "  offsets: translated\n  sample: {{ records: all, range: {range} }}\n"
        ));
        let r = run(&old, &new, &s, &format!("started-again-{range}"));
        assert_eq!(
            found(&r),
            [(Kind::Repeated, 4_321)],
            "range {range}: {}",
            r.text()
        );
        assert_eq!(r.equal_records, 10_000, "range {range}: {}", r.text());
        let f = r
            .findings
            .iter()
            .find(|f| f.kind == Kind::Repeated)
            .unwrap();
        assert_eq!(
            (f.old_offset, f.new_offset),
            (Some(4_321), Some(4_321)),
            "range {range}"
        );
        assert_eq!(r.state, State::Diverged);
    }
}

#[test]
fn a_copy_that_went_back_is_lined_up_again_where_records_share_a_millisecond() {
    // A producer writes many records to a millisecond: here 500. The ranges just past where
    // the link was killed then start with records whose time the end of its first copy shares,
    // and the time index puts them there, not in the copy made again.
    let old = MemLog::new("old");
    for n in 0..10_000 {
        old.push(
            &tp(),
            Record {
                timestamp_ms: 1_700_000_000_000 + n / 500,
                ..rec(n)
            },
        );
    }
    let new = started_again(&old, 4_321);
    for range in [100, 1_000] {
        let s = spec(&format!(
            "  offsets: translated\n  sample: {{ records: all, range: {range} }}\n"
        ));
        let r = run(&old, &new, &s, &format!("started-again-ms-{range}"));
        assert_eq!(
            found(&r),
            [(Kind::Repeated, 4_321)],
            "range {range}: {}",
            r.text()
        );
        assert_eq!(r.equal_records, 10_000, "range {range}: {}", r.text());
    }
}

#[test]
fn a_repeat_is_counted_in_records_where_the_copys_offsets_have_gaps() {
    // The same copy that went back, its offsets with a gap every 50 records (where a
    // transaction's markers stand): the repeat is still 4,321 records, not its offset span.
    let (old, _) = pair(10_000);
    let new = MemLog::new("new");
    let all = old.records(&tp());
    let mut at = 0;
    for (n, r) in all[..4_321].iter().chain(all.iter()).enumerate() {
        if n > 0 && n % 50 == 0 {
            at += 1;
        }
        new.push(
            &tp(),
            Record {
                offset: at,
                ..r.clone()
            },
        );
        at += 1;
    }
    let s = spec("  offsets: translated\n  sample: { records: all, range: 1000 }\n");
    let r = run(&old, &new, &s, "started-again-gaps");
    assert_eq!(found(&r), [(Kind::Repeated, 4_321)], "{}", r.text());
    assert_eq!(r.equal_records, 10_000, "{}", r.text());
}

#[test]
fn a_record_changed_inside_a_repeated_block_is_not_counted_as_repeated() {
    // The copy went back and holds 4,321 records again, one of them (new offset 6,321, the
    // old record 2,000) not the record it stands for.
    let (old, _) = pair(10_000);
    let new = started_again(&old, 4_321);
    new.alter(&tp(), 6_321, |r| {
        r.value = Some(b"not the old side's".to_vec())
    });
    let s = spec("  offsets: translated\n  sample: { records: all, range: 1000 }\n");
    let r = run(&old, &new, &s, "started-again-foreign");
    let by_kind: BTreeMap<Kind, u64> = found(&r).into_iter().collect();
    assert_eq!(
        by_kind,
        BTreeMap::from([(Kind::Repeated, 4_320), (Kind::Foreign, 1)]),
        "{}",
        r.text()
    );
}

#[test]
fn an_offset_gap_after_a_repeated_block_is_no_drift() {
    // The copy that went back, with one offset holding no record (a marker) at new offset
    // 9,000, past the repeated block: the walk carries on over it, and the offset gap that
    // follows is not a count, so no drift is said.
    let (old, _) = pair(10_000);
    let new = MemLog::new("new");
    let all = old.records(&tp());
    let mut at = 0;
    for r in all[..4_321].iter().chain(all.iter()) {
        if at == 9_000 {
            at += 1;
        }
        new.push(
            &tp(),
            Record {
                offset: at,
                ..r.clone()
            },
        );
        at += 1;
    }
    let s = spec("  offsets: translated\n  sample: { records: all, range: 1000 }\n");
    let r = run(&old, &new, &s, "started-again-gap-after");
    assert_eq!(found(&r), [(Kind::Repeated, 4_321)], "{}", r.text());
    assert_eq!(r.equal_records, 10_000, "{}", r.text());
}

// ─────────────────── the drill: something to find, known in advance ───────────────────

/// The run's options under a drill of `share`; `seed` `None` takes the run's seed, 7.
fn drilled(name: &str, share: f64, seed: Option<u64>) -> Options {
    let mut o = opts(name);
    o.drill = Some(Drill::new(share, seed));
    o
}

/// The old offsets a drill alters in `0..n`, worked out from the selection alone.
fn oracle(seed: u64, share: f64, n: i64) -> Vec<i64> {
    (0..n).filter(|&o| altered(seed, &tp(), o, share)).collect()
}

#[test]
fn a_full_read_of_an_exact_copy_under_a_drill_finds_exactly_the_records_it_altered() {
    let (old, new) = pair(20_000);
    let s = whole("  max_findings: 100000\n");
    // The run's seed for the drill, its own seed, and every record.
    for (share, seed, used) in [(0.01, None, 7), (0.0005, Some(99), 99), (1.0, None, 7)] {
        let name = format!("drill-whole-{share}-{used}");
        let r = check(&old, &new, &s, &drilled(&name, share, seed)).unwrap();
        let want = oracle(used, share, 20_000);
        assert!(!want.is_empty());
        let mut got: Vec<i64> = r
            .findings
            .iter()
            .map(|f| {
                assert_eq!((f.kind, f.records), (Kind::Differs, 1), "{f:?}");
                assert_eq!(f.old_offset, f.new_offset, "{f:?}");
                f.old_offset.unwrap()
            })
            .collect();
        got.sort_unstable();
        assert_eq!(got, want, "share {share}");
        assert_eq!(found(&r), [(Kind::Differs, want.len() as u64)]);
        assert_eq!(r.equal_records, 20_000 - want.len() as u64);
        assert_eq!(r.state, State::Diverged);
        assert_eq!(r.drill, Some(Drill::new(share, Some(used))));
        let text = r.text();
        assert!(
            text.starts_with("transition: diverged, a drill (never proven)\n"),
            "{text}"
        );
        assert!(text.contains(&format!("chosen by seed {used}")), "{text}");
    }
}

#[test]
fn a_drill_that_finds_nothing_is_fenced_and_never_proven() {
    // A seed whose drill alters none of 300 records at one in a thousand: the copy is exact
    // and the ends hold still, so a check would be proven.
    let (old, new) = pair(300);
    let seed = (0..).find(|&s| oracle(s, 0.001, 300).is_empty()).unwrap();
    let r = check(
        &old,
        &new,
        &whole(""),
        &drilled("drill-none", 0.001, Some(seed)),
    )
    .unwrap();
    assert_eq!((r.found(), r.fenced, r.behind_records), (0, true, 0));
    assert_eq!(r.state, State::Fenced);
    assert!(!r.state.satisfies(Require::Proven) && r.state.satisfies(Require::Level));
    assert!(
        r.text()
            .starts_with("transition: fenced, a drill (never proven)\n"),
        "{}",
        r.text()
    );
    // Through the command's own rules it reaches nothing, and its summary says it is a drill.
    let checked = run::Checked {
        report: r,
        require: None,
    };
    assert!(!checked.reached());
    let doc = checked.to_json();
    assert_eq!(doc["drill"]["share"], 0.001, "{doc}");
    assert_eq!(doc["drill"]["seed"], seed, "{doc}");
    assert_eq!(
        (&doc["state"], &doc["reached"]),
        (&"fenced".into(), &false.into())
    );
    // A check's summary says it is none.
    let (old, new) = pair(300);
    let plain = run::Checked {
        report: run(&old, &new, &whole(""), "drill-none-plain"),
        require: None,
    };
    assert!(plain.to_json()["drill"].is_null());
}

#[test]
fn a_sampled_drill_of_one_in_a_thousand_is_caught_by_about_95_in_100_samples_of_three_thousand() {
    // As the bound's own test, with the drill altering the records: each record of 20,000 is
    // altered with the chance 1 in 1,000, chosen by the run's seed.
    let (old, new) = pair(20_000);
    let s = spec("  sample: { records: 3000, range: 100 }\n");
    let journal = dir("drill-bound").join("check.journal");
    let (runs, mut caught) = (400, 0);
    for seed in 0..runs {
        let _ = std::fs::remove_file(&journal);
        let mut o = Options::new(&journal);
        (o.seed, o.durable) = (Some(seed), false);
        o.drill = Some(Drill::new(0.001, None));
        let r = check(&old, &new, &s, &o).unwrap();
        assert_eq!(r.equal_records + r.found(), 3_000, "seed {seed}");
        assert_ne!(r.state, State::Proven, "seed {seed}");
        // A drill finds only what it altered, at its place.
        for f in &r.findings {
            assert_eq!(f.kind, Kind::Differs, "seed {seed}: {f:?}");
            assert!(
                altered(seed, &tp(), f.old_offset.unwrap(), 0.001),
                "seed {seed}: {f:?}"
            );
        }
        caught += u64::from(r.state == State::Diverged);
    }
    eprintln!("the drill's bound: {caught} of {runs} samples caught a drill of 1 in 1,000");
    // Each of the 3,000 records read is altered with the chance 1 in 1,000, whatever the plan:
    // at least one is with 1 − 0.999^3000, 95.0%. Over 400 samples that is 380, give or take
    // 13 (three deviations).
    assert!((367..=393).contains(&caught), "{caught} of {runs}");
}

#[test]
fn a_drills_journal_is_carried_on_only_as_that_drill_and_a_checks_never_as_one() {
    let (old, new) = pair(2_000);
    let s = spec("  sample: { records: all, range: 100 }\n  max_findings: 1000\n");

    // A drill stopped partway, and carried on: it goes on drilling with the same share and
    // seed, and reaches the verdict of a drill never stopped.
    let clean = check(&old, &new, &s, &drilled("drill-clean", 0.02, None)).unwrap();
    let o = drilled("drill-resume", 0.02, None);
    let dying = Flaky::new(&old, 6);
    assert!(check(&dying, &new, &s, &o).is_err());
    let resumed = check(&old, &new, &s, &o).unwrap();
    assert_eq!(
        (resumed.state, &resumed.findings, resumed.drill),
        (clean.state, &clean.findings, clean.drill)
    );
    assert_eq!(
        found(&resumed),
        [(Kind::Differs, oracle(7, 0.02, 2_000).len() as u64)]
    );

    // Asked as a check, a drill's journal is refused, finished or not.
    let mut finished_as_check = o.clone();
    finished_as_check.drill = None;
    let err = check(&old, &new, &s, &finished_as_check)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("a drill's journal (share 0.02, seed 7)"),
        "{err}"
    );
    let half = drilled("drill-half", 0.02, None);
    assert!(check(&Flaky::new(&old, 3), &new, &s, &half).is_err());
    let mut as_check = half.clone();
    as_check.drill = None;
    let err = check(&old, &new, &s, &as_check).unwrap_err().to_string();
    assert!(err.contains("never passed off as a check"), "{err}");

    // Another drill is refused: another share, or another seed.
    for other in [Drill::new(0.03, None), Drill::new(0.02, Some(8))] {
        let mut o2 = half.clone();
        o2.drill = Some(other);
        let err = check(&old, &new, &s, &o2).unwrap_err().to_string();
        assert!(err.contains("another drill"), "{other:?}: {err}");
    }

    // A check's journal is never carried on as a drill, finished or not.
    let c = opts("drill-check");
    check(&old, &new, &s, &c).unwrap();
    let mut as_drill = c.clone();
    as_drill.drill = Some(Drill::new(0.02, None));
    let err = check(&old, &new, &s, &as_drill).unwrap_err().to_string();
    assert!(err.contains("a check's journal, not a drill's"), "{err}");

    // In the journal: a check's begin is as it was before drills, and names its spec's
    // digest; a drill's names the drill, and another digest, so a run that knows nothing of
    // drills refuses it as another spec's.
    let begin = |path: &std::path::Path| journal::verify(path).unwrap().entries[0].body.clone();
    let b = begin(&c.journal);
    assert!(b.get("drill").is_none(), "{b}");
    assert_eq!(b["spec"], s.digest());
    let b = begin(&o.journal);
    assert_eq!(
        (&b["drill"]["share"], &b["drill"]["seed"]),
        (&0.02.into(), &7.into())
    );
    assert_ne!(b["spec"], s.digest());
    let (ok, words) = run::verify_journal(&o.journal, None).unwrap();
    assert!(
        ok && words.contains("a drill's journal (share 0.02, seed 7)"),
        "{words}"
    );
}
