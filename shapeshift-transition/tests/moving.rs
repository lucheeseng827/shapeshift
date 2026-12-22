//! A side that moves while it is refereed.
//!
//! A live cluster cannot be asked to do the same thing twice, so these tests do not use one.
//! Time here is the number of calls the referee has made: a `Clock` counts every call to
//! either side, and a script says what happens to the logs just before a given call. A run is
//! then repeated exactly, and "what if retention ran at this moment?" is asked of every
//! moment there is.
//!
//! The copies here are exact unless a test says otherwise. So whatever happens, and whenever,
//! the referee must find nothing: a record a side has only let go of is not a difference.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use shapeshift_transition::plan::Rng;
use shapeshift_transition::{
    check, journal, Bounds, Error, Kind, Log, MemLog, Options, Record, Report, Result, State,
    TopicPartition, TransitionSpec,
};

/// Records on the old side, in each partition.
const N: i64 = 1_000;
/// Where a translated copy's offsets begin.
const SHIFT: i64 = 5_000;
/// Keys in a compacted topic: each is written N / KEYS times.
const KEYS: i64 = 40;

fn tp_of(p: i32) -> TopicPartition {
    TopicPartition::new("orders", p)
}

fn tp() -> TopicPartition {
    tp_of(0)
}

/// What can happen to one partition of a live pair between two of the referee's calls.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Event {
    /// Retention on the old side: everything below this old offset is let go of.
    OldLetsGo(i64),
    /// Retention on the new side: the copies of everything below this old offset.
    NewLetsGo(i64),
    /// A producer writes one more record, and the copy has it at once.
    ProducedAndCopied,
    /// A producer writes one more record, and the copy does not have it yet.
    Produced,
    /// The copy catches up with whatever it lacks.
    CaughtUp,
    /// The new side loses its last records, as after a leader elected uncleanly: its end goes
    /// back, and the copy carries on from there.
    NewEndBack(i64),
    /// The link writes again the last records it copied (a restart that resumed from an
    /// offset committed before them). A translated copy only.
    Repeat(i64),
    /// The log cleaner runs below this old offset, on one side.
    CompactOld(i64),
    CompactNew(i64),
    /// A client writes records to the new side itself: they are not the old side's.
    WrittenToNew(i64),
}

/// How the pair is made.
#[derive(Debug, Clone, Copy)]
struct Cfg {
    translated: bool,
    partitions: i32,
    compacted: bool,
}

impl Cfg {
    fn plain(translated: bool) -> Cfg {
        Cfg {
            translated,
            partitions: 1,
            compacted: false,
        }
    }
    fn mode(&self) -> &'static str {
        if self.translated {
            "translated"
        } else {
            "preserved"
        }
    }
}

/// The two sides, and the script of what happens to them.
struct World {
    cfg: Cfg,
    old: MemLog,
    new: MemLog,
    /// For each partition, the old offset the copy has reached.
    copied: RefCell<Vec<i64>>,
    calls: Cell<usize>,
    /// (moment, partition, event)
    script: RefCell<Vec<(usize, i32, Event)>>,
    /// The call at which the connection is lost, once. 0 is never.
    cut_at: Cell<usize>,
    /// For each partition, the highest end the referee has read the new side at, and whether
    /// it read it lower after that.
    seen_high: RefCell<Vec<i64>>,
    read_low: Cell<bool>,
    /// The first and the last call that read the new side's bounds.
    first_new_bounds: Cell<usize>,
    last_new_bounds: Cell<usize>,
    /// The bounds and fetch calls of the run, by moment: (moment, new side?, method, max).
    trace: RefCell<Vec<(usize, bool, &'static str, usize)>>,
}

impl World {
    fn new(translated: bool, script: &[(usize, Event)]) -> World {
        let on_first: Vec<(usize, i32, Event)> = script.iter().map(|&(a, e)| (a, 0, e)).collect();
        World::with(Cfg::plain(translated), &on_first)
    }

    fn with(cfg: Cfg, script: &[(usize, i32, Event)]) -> World {
        let w = World {
            cfg,
            old: MemLog::new("old"),
            new: MemLog::new("new"),
            copied: RefCell::new(vec![0; cfg.partitions as usize]),
            calls: Cell::new(0),
            script: RefCell::new(script.to_vec()),
            cut_at: Cell::new(0),
            seen_high: RefCell::new(vec![i64::MIN; cfg.partitions as usize]),
            read_low: Cell::new(false),
            first_new_bounds: Cell::new(0),
            last_new_bounds: Cell::new(0),
            trace: RefCell::new(Vec::new()),
        };
        for p in 0..cfg.partitions {
            if cfg.compacted {
                w.old.set("orders", "cleanup.policy", "compact");
                w.new.set("orders", "cleanup.policy", "compact");
            }
            for i in 0..N {
                w.old.push(&tp_of(p), w.rec(p, i));
            }
            w.copy_to(p, N);
        }
        w
    }

    fn rec(&self, p: i32, n: i64) -> Record {
        let key = if self.cfg.compacted {
            format!("key-{p}-{}", n % KEYS)
        } else {
            format!("order-{p}-{n}")
        };
        Record {
            offset: n,
            timestamp_ms: 1_700_000_000_000 + n * 10,
            key: Some(key.into_bytes()),
            value: Some(format!("{{\"p\":{p},\"id\":{n}}}").into_bytes()),
            headers: Vec::new(),
        }
    }

    fn shift(&self) -> i64 {
        if self.cfg.translated {
            SHIFT
        } else {
            0
        }
    }

    /// The new side's end, from its records (a read of its bounds would be one of the run's).
    fn new_end(&self, p: i32) -> i64 {
        self.new
            .records(&tp_of(p))
            .last()
            .map_or(self.shift(), |r| r.offset + 1)
    }

    /// Where the next record lands on the new side.
    fn new_next(&self, p: i32, n: i64) -> i64 {
        if !self.cfg.translated {
            return n;
        }
        let end = self.new_end(p);
        end.max(SHIFT)
    }

    /// Copy the old records the copy has not reached, up to old offset `to`.
    fn copy_to(&self, p: i32, to: i64) {
        let from = self.copied.borrow()[p as usize];
        let have: Vec<Record> = self.old.records(&tp_of(p));
        for r in have
            .into_iter()
            .filter(|r| r.offset >= from && r.offset < to)
        {
            let mut c = r.clone();
            c.offset = self.new_next(p, r.offset);
            self.new.push(&tp_of(p), c);
        }
        let mut copied = self.copied.borrow_mut();
        copied[p as usize] = copied[p as usize].max(to);
    }

    /// One call by the referee: what the script holds for this moment happens first.
    fn tick(&self) -> Result<()> {
        let now = self.calls.get() + 1;
        self.calls.set(now);
        if now == self.cut_at.get() {
            return Err(Error::Log {
                side: "old".into(),
                message: "the connection was lost".into(),
            });
        }
        let due: Vec<(i32, Event)> = {
            let mut script = self.script.borrow_mut();
            let due = script
                .iter()
                .filter(|e| e.0 == now)
                .map(|e| (e.1, e.2))
                .collect();
            script.retain(|e| e.0 != now);
            due
        };
        for (p, event) in due {
            let tp = tp_of(p);
            let old_end = self.old.bounds(&tp).unwrap().end;
            match event {
                Event::OldLetsGo(below) => self.old.retain_from(&tp, below),
                Event::NewLetsGo(below) => self.new.retain_from(&tp, below + self.shift()),
                Event::ProducedAndCopied => {
                    self.old.push(&tp, self.rec(p, old_end));
                    self.copy_to(p, old_end + 1);
                }
                Event::Produced => self.old.push(&tp, self.rec(p, old_end)),
                Event::CaughtUp => self.copy_to(p, old_end),
                Event::NewEndBack(k) => {
                    let end = self.new_end(p);
                    self.new.truncate(&tp, end - k);
                    let mut copied = self.copied.borrow_mut();
                    copied[p as usize] -= k;
                }
                Event::Repeat(k) => {
                    assert!(self.cfg.translated, "only a translated copy repeats");
                    let to = self.copied.borrow()[p as usize];
                    for r in self.old.records(&tp) {
                        if r.offset >= to - k && r.offset < to {
                            let mut c = r.clone();
                            c.offset = self.new_next(p, r.offset);
                            self.new.push(&tp, c);
                        }
                    }
                }
                Event::CompactOld(below) => self.old.compact(&tp, below),
                Event::CompactNew(below) => self.new.compact(&tp, below + self.shift()),
                Event::WrittenToNew(k) => {
                    for i in 0..k {
                        let at = self.new_end(p);
                        let mut r = self.rec(p, 9_000 + i);
                        r.offset = at;
                        r.key = Some(format!("written-to-new-{i}").into_bytes());
                        self.new.push(&tp, r);
                    }
                }
            }
        }
        Ok(())
    }

    /// A read of the new side's bounds, as the referee makes it.
    fn read_new_bounds(&self, tp: &TopicPartition) {
        if self.first_new_bounds.get() == 0 {
            self.first_new_bounds.set(self.calls.get());
        }
        self.last_new_bounds.set(self.calls.get());
        let end = self.new_end(tp.partition);
        let mut high = self.seen_high.borrow_mut();
        let h = &mut high[tp.partition as usize];
        if end < *h {
            self.read_low.set(true);
        }
        *h = (*h).max(end);
    }
}

/// One side of a [`World`]: every call is a moment of its clock.
struct Side<'a> {
    world: &'a World,
    log: &'a MemLog,
    is_new: bool,
}

impl Log for Side<'_> {
    fn name(&self) -> &str {
        self.log.name()
    }
    fn topics(&self) -> Result<Vec<String>> {
        self.world.tick()?;
        self.log.topics()
    }
    fn partitions(&self, topic: &str) -> Result<Vec<i32>> {
        self.world.tick()?;
        self.log.partitions(topic)
    }
    fn bounds(&self, tp: &TopicPartition) -> Result<Bounds> {
        self.world.tick()?;
        let now = self.world.calls.get();
        self.world
            .trace
            .borrow_mut()
            .push((now, self.is_new, "bounds", 0));
        if self.is_new {
            self.world.read_new_bounds(tp);
        }
        self.log.bounds(tp)
    }
    fn fetch(&self, tp: &TopicPartition, from: i64, max: usize) -> Result<Vec<Record>> {
        self.world.tick()?;
        let now = self.world.calls.get();
        self.world
            .trace
            .borrow_mut()
            .push((now, self.is_new, "fetch", max));
        self.log.fetch(tp, from, max)
    }
    fn offset_for_time(&self, tp: &TopicPartition, t: i64) -> Result<Option<i64>> {
        self.world.tick()?;
        self.log.offset_for_time(tp, t)
    }
    fn groups(&self) -> Result<Vec<String>> {
        self.world.tick()?;
        self.log.groups()
    }
    fn committed(&self, group: &str, tp: &TopicPartition) -> Result<Option<i64>> {
        self.world.tick()?;
        self.log.committed(group, tp)
    }
    fn settings(&self, topic: &str) -> Result<BTreeMap<String, String>> {
        self.world.tick()?;
        self.log.settings(topic)
    }
}

/// What a run did: its report, how many calls it made, and what its journal says it set out
/// to compare (the old-side offsets `lo..hi` of each partition, summed, and what it could not
/// check from the start).
struct Ran {
    report: Report,
    calls: usize,
    planned: i64,
    unverified_at_start: u64,
}

fn journal_path(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!(
        "shapeshift-transition-moving-{}-{name}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d.join("check.journal")
}

fn spec_of(cfg: Cfg) -> TransitionSpec {
    TransitionSpec::from_yaml(&format!(
        "transition:\n  old: {{ dir: old }}\n  new: {{ dir: new }}\n  topics: [orders]\n  \
         offsets: {}\n  sample: {{ records: all, range: 250 }}\n  fence_wait: 0s\n",
        cfg.mode()
    ))
    .unwrap()
}

/// Referee a world, reading every record, with its journal at `path`.
fn referee_with(world: &World, path: &Path, limit: Option<u64>) -> Result<Report> {
    let mut opts = Options::new(path);
    opts.seed = Some(7);
    opts.durable = false;
    opts.sleep = |_| {};
    opts.journal_limit = limit;
    let (old, new) = (
        Side {
            world,
            log: &world.old,
            is_new: false,
        },
        Side {
            world,
            log: &world.new,
            is_new: true,
        },
    );
    check(&old, &new, &spec_of(world.cfg), &opts)
}

fn referee(world: &World, path: &Path) -> Result<Report> {
    referee_with(world, path, None)
}

fn ran(world: &World, path: &Path, report: Report) -> Ran {
    // The journal is the run's own account of what it set out to do.
    let bytes = std::fs::read(path).unwrap();
    let begin = &journal::read(path, &bytes).unwrap().entries[0];
    assert_eq!(begin.kind, "begin");
    let planned = begin.body["scopes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["hi"].as_i64().unwrap() - s["lo"].as_i64().unwrap())
        .sum();
    Ran {
        report,
        calls: world.calls.get(),
        planned,
        unverified_at_start: begin.body["unverified"].as_u64().unwrap(),
    }
}

fn run_world(name: &str, world: &World) -> Ran {
    let path = journal_path(name);
    let report = referee(world, &path).unwrap();
    ran(world, &path, report)
}

fn run(name: &str, translated: bool, script: &[(usize, Event)]) -> Ran {
    run_world(name, &World::new(translated, script))
}

fn nothing_found(what: &str, r: &Report) {
    assert!(
        r.findings_by_kind.is_empty() && r.findings.is_empty(),
        "{what}: found {:?} on an exact copy: {:?}",
        r.findings_by_kind,
        r.findings.first()
    );
}

/// An exact copy, whatever was let go of and whenever: nothing is found, the copy is proven,
/// and every record the run set out to compare is either compared or said not to be.
fn nothing_found_and_nothing_dropped(what: &str, ran: &Ran) {
    let r = &ran.report;
    nothing_found(what, r);
    assert_eq!(r.state, State::Proven, "{what}");
    assert_eq!(
        r.equal_records + r.unverified_records,
        ran.planned as u64 + ran.unverified_at_start,
        "{what}: of {} old offsets planned, {} were equal and {} unverified",
        ran.planned,
        r.equal_records,
        r.unverified_records
    );
}

#[test]
fn a_side_that_lets_go_of_records_at_any_moment_of_a_run_is_never_a_finding() {
    for translated in [false, true] {
        let mode = Cfg::plain(translated).mode();
        // An undisturbed run: how many moments there are, and what a quiet run says.
        let quiet = run(&format!("{mode}-quiet"), translated, &[]);
        nothing_found_and_nothing_dropped(mode, &quiet);
        assert_eq!(quiet.report.equal_records, N as u64);
        assert!(
            quiet.calls > 20,
            "{mode}: a run makes {} calls",
            quiet.calls
        );

        for event in [Event::OldLetsGo(120), Event::NewLetsGo(120)] {
            let mut moved_mid_run = 0;
            for at in 1..=quiet.calls {
                let what = format!("{mode}, {event:?} before call {at}");
                let ran = run(&format!("{mode}-{at}"), translated, &[(at, event)]);
                nothing_found_and_nothing_dropped(&what, &ran);
                moved_mid_run += usize::from(ran.report.unverified_records > 0);
            }
            // The sweep is only worth something if some moments fell inside a read.
            assert!(moved_mid_run > 0, "{mode}, {event:?}: no moment mattered");
        }
    }
}

#[test]
fn a_producer_and_a_copy_still_running_are_never_a_finding() {
    for translated in [false, true] {
        let mode = Cfg::plain(translated).mode();
        let quiet = run(&format!("{mode}-running-quiet"), translated, &[]);
        let mut not_proven = 0;
        for at in 1..=quiet.calls {
            for script in [
                vec![(at, Event::ProducedAndCopied)],
                vec![(at, Event::Produced)],
                vec![(at, Event::Produced), (at + 3, Event::CaughtUp)],
            ] {
                let what = format!("{mode}, {script:?}");
                let ran = run(&format!("{mode}-running-{at}"), translated, &script);
                let r = &ran.report;
                nothing_found(&what, r);
                assert_ne!(r.state, State::Diverged, "{what}");
                not_proven += usize::from(r.state != State::Proven);
            }
        }
        // A record produced under the run keeps at least some runs from `proven`.
        assert!(not_proven > 0, "{mode}: every run was proven");
    }
}

#[test]
fn seeded_runs_of_several_events_find_nothing_on_an_exact_copy() {
    for translated in [false, true] {
        let mode = Cfg::plain(translated).mode();
        let calls = run(&format!("{mode}-seeded-quiet"), translated, &[]).calls as u64;
        for seed in 0..40 {
            // One to four times, a side lets go of more than it had.
            let mut rng = Rng::new(seed);
            let (mut old_floor, mut new_floor) = (0, 0);
            let script: Vec<(usize, Event)> = (0..1 + rng.below(4))
                .map(|_| {
                    let at = 1 + rng.below(calls) as usize;
                    let more = 20 + rng.below(200) as i64;
                    if rng.below(2) == 0 {
                        old_floor += more;
                        (at, Event::OldLetsGo(old_floor))
                    } else {
                        new_floor += more;
                        (at, Event::NewLetsGo(new_floor))
                    }
                })
                .collect();
            // The seed and the script are all a failure needs to be run again.
            let what = format!("{mode}, seed {seed}, {script:?}");
            let ran = run(&format!("{mode}-seed-{seed}"), translated, &script);
            nothing_found_and_nothing_dropped(&what, &ran);
        }
    }
}

/// What a run concluded, without what differs from one run to the next (its journal's head).
fn verdict(r: &Report) -> (State, u64, u64, u64, BTreeMap<Kind, u64>, bool) {
    (
        r.state,
        r.ranges,
        r.equal_records,
        r.unverified_records,
        r.findings_by_kind.clone(),
        r.complete,
    )
}

/// A copy with two faults, so the verdict that must survive has findings in it.
fn faulty(translated: bool) -> World {
    let w = World::new(translated, &[]);
    w.new.alter(&tp(), 333 + w.shift(), |r| r.value = None);
    w.new.remove(&tp(), 700 + w.shift());
    w
}

#[test]
fn a_run_cut_off_at_any_call_carries_on_to_the_verdict_it_would_have_reached() {
    for translated in [false, true] {
        let mode = Cfg::plain(translated).mode();
        let world = faulty(translated);
        let whole = referee(&world, &journal_path(&format!("{mode}-whole"))).unwrap();
        assert_eq!(whole.state, State::Diverged, "{mode}");
        assert_eq!(whole.found(), 2, "{mode}: {:?}", whole.findings_by_kind);
        let calls = world.calls.get();

        let mut most_again = 0;
        for at in 1..=calls {
            let world = faulty(translated);
            world.cut_at.set(at);
            let path = journal_path(&format!("{mode}-cut-{at}"));
            let cut = referee(&world, &path);
            assert!(cut.is_err(), "{mode}: the run cut at call {at} finished");
            let resumed = referee(&world, &path).unwrap();
            assert_eq!(
                verdict(&resumed),
                verdict(&whole),
                "{mode}: cut at call {at}"
            );
            let bytes = std::fs::read(&path).unwrap();
            let contents = journal::read(&path, &bytes).unwrap();
            assert_eq!(
                contents.head, resumed.journal.head,
                "{mode}: cut at call {at}"
            );
            most_again = most_again.max(world.calls.get() - calls);
        }
        // Carrying on reads again no more than the one range that was cut.
        assert!(
            most_again <= calls / 2,
            "{mode}: a run of {calls} calls made {most_again} more after a cut"
        );
        println!("{mode}: {calls} calls; at most {most_again} made again after a cut");
    }
}

// ─── More of what a live pair does: compaction, an end that goes back, a link that repeats, ───
// ─── a client on the new side, retention under every read, a cut journal, a full disk, and ───
// ─── two partitions. ───

#[test]
fn compaction_between_two_reads_of_a_compacted_topic_is_never_a_finding() {
    for translated in [false, true] {
        let cfg = Cfg {
            compacted: true,
            ..Cfg::plain(translated)
        };
        let mode = cfg.mode();
        let quiet = run_world(&format!("{mode}-compact-quiet"), &World::with(cfg, &[]));
        nothing_found(mode, &quiet.report);
        assert_eq!(quiet.report.state, State::Proven, "{mode}");
        let mut one_side_only = 0;
        for at in 1..=quiet.calls {
            for script in [
                vec![(at, 0, Event::CompactOld(N - 100))],
                vec![(at, 0, Event::CompactNew(N - 100))],
                // Only the first few records go: a later one in the same range lines it up, and
                // those before it were compacted, not lost.
                vec![(at, 0, Event::CompactNew(5))],
                // Each side's cleaner at its own pace.
                vec![
                    (at, 0, Event::CompactOld(N / 2)),
                    (at + 5, 0, Event::CompactNew(N - 50)),
                ],
            ] {
                let what = format!("{mode}, {script:?}");
                let ran = run_world(&format!("{mode}-compact-{at}"), &World::with(cfg, &script));
                let r = &ran.report;
                nothing_found(&what, r);
                assert_eq!(r.state, State::Proven, "{what}");
                one_side_only += usize::from(r.unverified_records > 0);
            }
        }
        // Some moments must have left a record compacted away on one side only.
        assert!(
            one_side_only > 0,
            "{mode}: compaction never fell between reads"
        );
    }
}

#[test]
fn a_new_side_whose_end_goes_back_is_never_proven() {
    for translated in [false, true] {
        let mode = Cfg::plain(translated).mode();
        let quiet = run(&format!("{mode}-back-quiet"), translated, &[]);
        let (mut seen, mut unseen) = (0, 0);
        for at in 1..=quiet.calls {
            for script in [
                // Lost, and never copied again.
                vec![(at, Event::NewEndBack(30))],
                // Lost, and copied again a moment later: the same records, so nothing differs,
                // but a consumer of the new side may already have read what was lost.
                vec![(at, Event::NewEndBack(30)), (at + 2, Event::CaughtUp)],
                // Lining a translated copy up is tried again when the new side lets go of
                // records between its reads: those reads of the new end are watched too.
                vec![
                    (1, Event::OldLetsGo(120)),
                    (at, Event::NewLetsGo(150)),
                    (at + 1, Event::NewEndBack(30)),
                    (at + 25, Event::CaughtUp),
                ],
            ] {
                let what = format!("{mode}, {script:?}");
                let world = World::new(translated, &script);
                let ran = run_world(&format!("{mode}-back-{at}"), &world);
                let r = &ran.report;
                nothing_found(&what, r);
                if world.read_low.get() {
                    seen += 1;
                    assert_ne!(
                        r.state,
                        State::Proven,
                        "{what}: the end went back, unremarked"
                    );
                } else {
                    unseen += 1;
                }
            }
        }
        // Both kinds of moment were swept: a drop the run read, and one it could not have.
        assert!(
            seen > 0 && unseen > 0,
            "{mode}: seen {seen}, unseen {unseen}"
        );
    }
}

#[test]
fn a_link_that_repeats_a_batch_while_the_run_reads_is_found_as_repeated() {
    let quiet = run("repeat-quiet", true, &[]);
    let (mut found, mut after_the_last_read) = (0, 0);
    for at in 1..=quiet.calls {
        let what = format!("Repeat(25) before call {at}");
        let world = World::new(true, &[(at, Event::Repeat(25))]);
        let ran = run_world(&format!("repeat-{at}"), &world);
        let r = &ran.report;
        let repeated = r
            .findings_by_kind
            .get(&Kind::Repeated)
            .copied()
            .unwrap_or(0);
        if repeated > 0 {
            found += 1;
            assert_eq!(repeated, 25, "{what}: {:?}", r.findings_by_kind);
            assert_eq!(r.state, State::Diverged, "{what}");
            let others: Vec<_> = r
                .findings_by_kind
                .keys()
                .filter(|k| **k != Kind::Repeated)
                .collect();
            assert!(others.is_empty(), "{what}: also found {others:?}");
        } else {
            // Not found only when it happened after the run's last look at the new side's end.
            assert!(
                at > world.last_new_bounds.get(),
                "{what}: not found, and the run read the new side's end at call {}: {:?}",
                world.last_new_bounds.get(),
                r.findings_by_kind
            );
            after_the_last_read += 1;
        }
    }
    assert!(found > 0, "the repeat was never found");
    println!("a repeat found {found} times; {after_the_last_read} after the last read");
}

#[test]
fn a_client_writing_to_the_new_side_during_the_run_is_found() {
    for translated in [false, true] {
        let mode = Cfg::plain(translated).mode();
        let quiet = run(&format!("{mode}-written-quiet"), translated, &[]);
        let mut found = 0;
        for at in 1..=quiet.calls {
            let what = format!("{mode}, WrittenToNew(3) before call {at}");
            let world = World::new(translated, &[(at, Event::WrittenToNew(3))]);
            let ran = run_world(&format!("{mode}-written-{at}"), &world);
            let r = &ran.report;
            if r.found() > 0 {
                found += 1;
                assert_eq!(r.state, State::Diverged, "{what}");
            } else {
                // Unseen only when it happened after the run's last look at the new side's end,
                // and then the run cannot have said more than it saw.
                assert!(
                    at > world.last_new_bounds.get(),
                    "{what}: not found, and the run read the new side's end at call {}",
                    world.last_new_bounds.get()
                );
            }
        }
        assert!(found > 0, "{mode}: never found");
    }
}

#[test]
fn a_start_that_moves_under_every_read_of_a_range_leaves_that_range_unverified_whole() {
    for translated in [false, true] {
        let mode = Cfg::plain(translated).mode();
        let quiet = run(&format!("{mode}-churn-quiet"), translated, &[]);
        let mut whole_ranges = 0;
        for at in (1..=quiet.calls).step_by(3) {
            // Retention runs before every call for a while: each read of a range sees a start
            // other than the one before it.
            let script: Vec<(usize, Event)> = (0..40)
                .map(|i| (at + i, Event::OldLetsGo(1 + i as i64)))
                .collect();
            let what = format!("{mode}, retention from call {at}");
            let world = World::new(translated, &script);
            let path = journal_path(&format!("{mode}-churn-{at}"));
            let report = referee(&world, &path).unwrap();
            let ran = ran(&world, &path, report);
            nothing_found_and_nothing_dropped(&what, &ran);
            let bytes = std::fs::read(&path).unwrap();
            let ranges = journal::read(&path, &bytes).unwrap().entries;
            whole_ranges += ranges
                .iter()
                .filter(|e| e.kind == "range")
                .filter(|e| {
                    let (from, to) = (
                        e.body["from"].as_i64().unwrap(),
                        e.body["to"].as_i64().unwrap(),
                    );
                    e.body["equal"].as_u64() == Some(0)
                        && e.body["unverified"].as_i64() == Some(to - from)
                })
                .count();
        }
        assert!(
            whole_ranges > 0,
            "{mode}: no range was overtaken under every read"
        );
    }
}

/// Where a cut of a journal of these bytes can fall, one of each kind: at each line's end, a
/// byte either side of it, and inside each line. A cut anywhere else inside a line is the same
/// torn last line as the one inside it that is tried.
fn cuts_of_each_kind(bytes: &[u8]) -> Vec<usize> {
    let mut at = vec![0, 1];
    let mut start = 0;
    for (i, b) in bytes.iter().enumerate() {
        if *b == b'\n' {
            at.extend([i, i + 1, (i + 2).min(bytes.len()), (start + i) / 2]);
            start = i + 1;
        }
    }
    at.retain(|n| *n <= bytes.len());
    at.sort_unstable();
    at.dedup();
    at
}

#[test]
fn a_journal_cut_at_any_byte_carries_on_to_the_same_verdict() {
    for translated in [false, true] {
        let mode = Cfg::plain(translated).mode();
        let path = journal_path(&format!("{mode}-bytes-whole"));
        let whole = referee(&faulty(translated), &path).unwrap();
        let bytes = std::fs::read(&path).unwrap();
        let cut = journal_path(&format!("{mode}-bytes-cut"));

        // At every byte: opening keeps the whole lines before the cut, and nothing else.
        for len in 0..=bytes.len() {
            let kept = bytes[..len]
                .iter()
                .rposition(|b| *b == b'\n')
                .map_or(0, |i| i + 1);
            std::fs::write(&cut, &bytes[..len]).unwrap();
            let (journal, entries) = shapeshift_transition::Journal::open(&cut, false)
                .unwrap_or_else(|e| panic!("{mode}: cut at byte {len}: {e}"));
            let lines = bytes[..kept].iter().filter(|b| **b == b'\n').count();
            assert_eq!(entries.len(), lines, "{mode}: cut at byte {len}");
            assert_eq!(journal.len() as usize, lines, "{mode}: cut at byte {len}");
            drop(journal);
            assert_eq!(
                std::fs::read(&cut).unwrap(),
                &bytes[..kept],
                "{mode}: cut at byte {len}: what was kept"
            );
        }

        // At a cut of each kind: carried on, the same verdict as the run that was not cut.
        let kinds = cuts_of_each_kind(&bytes);
        for &len in &kinds {
            std::fs::write(&cut, &bytes[..len]).unwrap();
            let resumed = referee(&faulty(translated), &cut)
                .unwrap_or_else(|e| panic!("{mode}: cut at byte {len}: {e}"));
            assert_eq!(
                verdict(&resumed),
                verdict(&whole),
                "{mode}: cut at byte {len}"
            );
            journal::verify(&cut).unwrap();
        }
        println!(
            "{mode}: a journal of {} bytes cut at each byte; carried on from {} cuts",
            bytes.len(),
            kinds.len()
        );
    }
}

#[test]
fn a_disk_that_fills_stops_the_run_and_it_carries_on_when_there_is_room() {
    for translated in [false, true] {
        let mode = Cfg::plain(translated).mode();
        let path = journal_path(&format!("{mode}-full-whole"));
        let whole = referee(&faulty(translated), &path).unwrap();
        let bytes = std::fs::read(&path).unwrap();
        for limit in cuts_of_each_kind(&bytes)
            .into_iter()
            .filter(|n| *n < bytes.len())
        {
            let path = journal_path(&format!("{mode}-full-{limit}"));
            let err = referee_with(&faulty(translated), &path, Some(limit as u64))
                .expect_err("a full disk stops the run");
            assert!(
                err.to_string().contains("No space left"),
                "{mode}, room for {limit} bytes: {err}"
            );
            // The disk is full: what is on it is a journal, torn at most at its end.
            journal::verify(&path).unwrap();
            // Room again.
            let resumed = referee(&faulty(translated), &path).unwrap();
            assert_eq!(
                verdict(&resumed),
                verdict(&whole),
                "{mode}, room for {limit} bytes"
            );
        }
    }
}

#[test]
fn two_partitions_moving_at_different_moments_find_nothing_on_an_exact_copy() {
    for translated in [false, true] {
        let cfg = Cfg {
            partitions: 2,
            ..Cfg::plain(translated)
        };
        let mode = cfg.mode();
        let quiet = run_world(&format!("{mode}-two-quiet"), &World::with(cfg, &[]));
        nothing_found_and_nothing_dropped(mode, &quiet);
        assert_eq!(quiet.report.equal_records, 2 * N as u64);
        let calls = quiet.calls as u64;
        for seed in 0..60 {
            let mut rng = Rng::new(1_000 + seed);
            let mut floors = [[0i64; 2]; 2];
            let script: Vec<(usize, i32, Event)> = (0..2 + rng.below(5))
                .map(|_| {
                    let at = 1 + rng.below(calls) as usize;
                    let p = rng.below(2) as i32;
                    let side = rng.below(2) as usize;
                    floors[side][p as usize] += 20 + rng.below(150) as i64;
                    let below = floors[side][p as usize];
                    let e = if side == 0 {
                        Event::OldLetsGo(below)
                    } else {
                        Event::NewLetsGo(below)
                    };
                    (at, p, e)
                })
                .collect();
            let what = format!("{mode}, seed {seed}, {script:?}");
            let ran = run_world(&format!("{mode}-two-{seed}"), &World::with(cfg, &script));
            nothing_found_and_nothing_dropped(&what, &ran);
        }
    }
}

#[test]
fn an_old_side_that_holds_nothing_is_history_and_a_write_to_the_new_side_is_found() {
    for translated in [false, true] {
        let mode = Cfg::plain(translated).mode();
        // Retention emptied the old side before the run: an idle topic.
        let emptied = (1, Event::OldLetsGo(N));
        let quiet = run(&format!("{mode}-empty-quiet"), translated, &[emptied]);
        nothing_found_and_nothing_dropped(mode, &quiet);
        assert_eq!(quiet.report.unverified_records, N as u64, "{mode}");
        let mut found = 0;
        for at in 2..=quiet.calls {
            let what = format!("{mode}, WrittenToNew(3) before call {at}");
            let world = World::new(translated, &[emptied, (at, Event::WrittenToNew(3))]);
            let ran = run_world(&format!("{mode}-empty-{at}"), &world);
            let r = &ran.report;
            if r.found() > 0 {
                found += 1;
                assert_eq!(r.state, State::Diverged, "{what}");
            } else {
                assert!(
                    at <= world.first_new_bounds.get() || at > world.last_new_bounds.get(),
                    "{what}: not found, and the run read the new side's end from call {} to {}",
                    world.first_new_bounds.get(),
                    world.last_new_bounds.get()
                );
            }
        }
        assert!(found > 0, "{mode}: never found");
    }
}

#[test]
fn a_drop_seen_at_the_mark_is_kept_when_the_verdict_could_not_be_written() {
    for translated in [false, true] {
        let mode = Cfg::plain(translated).mode();
        // The moment of the run's last read of the new side's end.
        let world = World::new(translated, &[]);
        referee(&world, &journal_path(&format!("{mode}-mark-probe"))).unwrap();
        let last = world.last_new_bounds.get();
        let script = [(last, Event::NewEndBack(30))];

        // The whole run, once, for the size of its journal without the verdict.
        let path = journal_path(&format!("{mode}-mark-whole"));
        referee(&World::new(translated, &script), &path).unwrap();
        let bytes = std::fs::read(&path).unwrap();
        let verdict_at = bytes[..bytes.len() - 1]
            .iter()
            .rposition(|b| *b == b'\n')
            .unwrap()
            + 1;

        // The disk fills at the verdict; the copy recovers; the run is carried on.
        let world = World::new(translated, &script);
        let path = journal_path(&format!("{mode}-mark-full"));
        assert!(referee_with(&world, &path, Some(verdict_at as u64)).is_err());
        world.copy_to(0, N);
        let resumed = referee(&world, &path).unwrap();
        assert!(!resumed.new_end_went_back.is_empty(), "{mode}");
        assert_ne!(
            resumed.state,
            State::Proven,
            "{mode}: the drop was forgotten"
        );
    }
}

#[test]
fn a_high_seen_at_the_mark_is_kept_when_the_verdict_could_not_be_written() {
    for translated in [false, true] {
        let mode = Cfg::plain(translated).mode();
        let world = World::new(translated, &[]);
        referee(&world, &journal_path(&format!("{mode}-high-probe"))).unwrap();
        let last = world.last_new_bounds.get();
        // At the mark: the old side takes one more record (so it is not fenced), and the new
        // side holds five more than the old one, read as its end.
        let script = [
            (last, Event::ProducedAndCopied),
            (last, Event::WrittenToNew(5)),
        ];
        let path = journal_path(&format!("{mode}-high-whole"));
        referee(&World::new(translated, &script), &path).unwrap();
        let bytes = std::fs::read(&path).unwrap();
        let verdict_at = bytes[..bytes.len() - 1]
            .iter()
            .rposition(|b| *b == b'\n')
            .unwrap()
            + 1;

        // The disk fills at the verdict. Then the new side loses the five: it is the old
        // side's copy again, and a run that forgot the end it read would prove it.
        let world = World::new(translated, &script);
        let path = journal_path(&format!("{mode}-high-full"));
        assert!(referee_with(&world, &path, Some(verdict_at as u64)).is_err());
        let end = world.new_end(0);
        world.new.truncate(&tp(), end - 5);
        let resumed = referee(&world, &path).unwrap();
        assert!(
            !resumed.new_end_went_back.is_empty(),
            "{mode}: {}",
            resumed.text()
        );
        assert_ne!(
            resumed.state,
            State::Proven,
            "{mode}: the end it read was forgotten"
        );
    }
}

#[test]
fn a_drop_any_read_saw_is_kept_when_the_run_is_cut_and_the_copy_recovers() {
    for translated in [false, true] {
        let mode = Cfg::plain(translated).mode();
        // Retention on both sides makes a translated copy's lining-up try again (at the mark
        // too, when the old side lets go past the new side's first record), and the new end
        // drops: some read of the run sees it lower, at one moment or another.
        let script = |a: usize| {
            vec![
                (1, Event::OldLetsGo(120)),
                (a, Event::OldLetsGo(200)),
                (a + 1, Event::NewLetsGo(250)),
                (a + 2, Event::NewEndBack(30)),
            ]
        };
        let calls = run(&format!("{mode}-cutdrop-quiet"), translated, &script(1)).calls;
        let mut checked = 0;
        for a in (2..calls).step_by(2) {
            for cut in a + 3..a + 9 {
                let world = World::new(translated, &script(a));
                world.cut_at.set(cut);
                let path = journal_path(&format!("{mode}-cutdrop-{a}-{cut}"));
                if referee(&world, &path).is_ok() {
                    continue;
                }
                let began = std::fs::read(&path)
                    .is_ok_and(|b| journal::read(&path, &b).is_ok_and(|c| !c.entries.is_empty()));
                let saw_low = world.read_low.get();
                // The copy recovers while the run is down; then it is carried on.
                world.copy_to(0, N);
                let resumed = referee(&world, &path).unwrap();
                if began && saw_low {
                    checked += 1;
                    assert_ne!(
                        resumed.state,
                        State::Proven,
                        "{mode}, {:?}, cut at {cut}: a drop a read saw was forgotten",
                        script(a)
                    );
                }
            }
        }
        assert!(checked > 0, "{mode}: no cut fell after a drop was seen");
    }
}

#[test]
fn a_drop_seen_when_lining_up_tries_again_at_the_mark_is_kept_when_the_run_is_cut() {
    // Where, in a quiet translated run, the mark lines the two sides up: the last read of the
    // new side's first record (a fetch of one), after the old and new bounds.
    let probe = World::new(true, &[]);
    referee(&probe, &journal_path("retry-probe")).unwrap();
    let trace = probe.trace.borrow().clone();
    let first = trace
        .windows(3)
        .filter(|w| {
            (w[0].1, w[0].2, w[1].1, w[1].2, w[2].1, w[2].2, w[2].3)
                == (false, "bounds", true, "bounds", true, "fetch", 1)
        })
        .map(|w| w[2].0)
        .next_back()
        .expect("the mark lines the sides up");
    let mut checked = 0;
    // At that read, the old side lets go past the new side's first record, so it is not
    // found there; the new side then lets go past the old side's first, so the other way
    // fails too; the lining-up tries again, and the new end has dropped when it reads it.
    for k in 1..6 {
        for d in k + 1..k + 6 {
            for cut in d + 1..d + 6 {
                let script = [
                    (first, Event::OldLetsGo(200)),
                    (first + k, Event::NewLetsGo(260)),
                    (first + d, Event::NewEndBack(30)),
                ];
                let world = World::new(true, &script);
                world.cut_at.set(first + cut);
                let path = journal_path(&format!("retry-{k}-{d}-{cut}"));
                if referee(&world, &path).is_ok() || !world.read_low.get() {
                    continue;
                }
                world.copy_to(0, N);
                let resumed = referee(&world, &path).unwrap();
                checked += 1;
                assert_ne!(
                    resumed.state,
                    State::Proven,
                    "{script:?}, cut {cut} after: a drop the retry read was forgotten"
                );
            }
        }
    }
    assert!(checked > 0, "no cut fell after the retry read the drop");
}

// ─── Stage 3: a run recorded at the seam, and replayed from its tape. ───

use shapeshift_transition::{Keep, Recorder, Tape};

fn tape_path(name: &str) -> PathBuf {
    journal_path(&format!("tape-{name}")).with_file_name("run.tape")
}

/// Referee `world` with both sides recorded to a tape at `tape`.
fn recorded(world: &World, tape: &Path, keep: Keep, journal: &Path) -> Result<Report> {
    let rec = Recorder::create(tape, keep, false).unwrap();
    let (old, new) = (
        Side {
            world,
            log: &world.old,
            is_new: false,
        },
        Side {
            world,
            log: &world.new,
            is_new: true,
        },
    );
    let (old, new) = (rec.side(&old)?, rec.side(&new)?);
    let mut opts = Options::new(journal);
    opts.seed = Some(7);
    opts.durable = false;
    opts.sleep = |_| {};
    check(&old, &new, &spec_of(world.cfg), &opts)
}

/// Referee again from a tape alone, with a journal of its own.
fn replayed(tape: &Tape, cfg: Cfg, journal: &Path) -> Result<Report> {
    let (old, new) = (tape.side("old"), tape.side("new"));
    let mut opts = Options::new(journal);
    opts.seed = Some(7);
    opts.durable = false;
    opts.sleep = |_| {};
    check(&old, &new, &spec_of(cfg), &opts)
}

/// Everything a run concluded, findings in full, without its journal's head.
fn ruling(r: &Report) -> String {
    let mut r = r.clone();
    r.journal = Default::default();
    serde_json::to_string(&r).unwrap()
}

/// The scenarios stage 2 sweeps, one moment each, to be recorded.
fn scenarios(translated: bool) -> Vec<(String, World)> {
    let mut out: Vec<(String, World)> = vec![
        ("quiet".into(), World::new(translated, &[])),
        ("faulty".into(), faulty(translated)),
        (
            "retention mid-run".into(),
            World::new(
                translated,
                &[(9, Event::OldLetsGo(120)), (30, Event::NewLetsGo(300))],
            ),
        ),
        (
            "a producer running".into(),
            World::new(
                translated,
                &[(5, Event::Produced), (12, Event::ProducedAndCopied)],
            ),
        ),
        (
            "the new end goes back".into(),
            World::new(
                translated,
                &[(20, Event::NewEndBack(30)), (40, Event::CaughtUp)],
            ),
        ),
        (
            "two partitions".into(),
            World::with(
                Cfg {
                    partitions: 2,
                    ..Cfg::plain(translated)
                },
                &[
                    (15, 1, Event::OldLetsGo(80)),
                    (33, 0, Event::NewLetsGo(140)),
                ],
            ),
        ),
        (
            "compacted".into(),
            World::with(
                Cfg {
                    compacted: true,
                    ..Cfg::plain(translated)
                },
                &[(10, 0, Event::CompactNew(900))],
            ),
        ),
    ];
    if translated {
        out.push((
            "a repeated tail".into(),
            World::new(true, &[(3, Event::Repeat(25))]),
        ));
    }
    out
}

#[test]
fn a_run_replayed_from_its_tape_rules_as_it_ruled() {
    for translated in [false, true] {
        let mode = Cfg::plain(translated).mode();
        for keep in [Keep::Bytes, Keep::Digests] {
            for (i, (what, world)) in scenarios(translated).into_iter().enumerate() {
                let name = format!("{mode}-{keep:?}-{i}");
                let what = format!("{mode}, {what}, {keep:?}");
                let tape = tape_path(&name);
                let first =
                    recorded(&world, &tape, keep, &journal_path(&format!("{name}-rec"))).unwrap();
                let tape = Tape::open(&tape).unwrap();
                assert_eq!(tape.keep(), keep, "{what}");
                let again = replayed(&tape, world.cfg, &journal_path(&format!("{name}-play")))
                    .unwrap_or_else(|e| panic!("{what}: {e}"));
                assert_eq!(ruling(&again), ruling(&first), "{what}");
            }
        }
    }
}

#[test]
fn a_run_cut_off_replays_to_the_same_error() {
    let world = faulty(false);
    world.cut_at.set(17);
    let tape = tape_path("cut");
    let err = recorded(&world, &tape, Keep::Digests, &journal_path("tape-cut-rec"))
        .unwrap_err()
        .to_string();
    let tape = Tape::open(&tape).unwrap();
    let again = replayed(&tape, world.cfg, &journal_path("tape-cut-play"))
        .unwrap_err()
        .to_string();
    assert_eq!(again, err);
}

#[test]
fn a_tape_with_digests_holds_no_record_and_a_changed_tape_is_refused() {
    let world = faulty(true);
    let path = tape_path("evidence");
    recorded(
        &world,
        &path,
        Keep::Digests,
        &journal_path("tape-evidence-rec"),
    )
    .unwrap();
    let text = std::fs::read_to_string(&path).unwrap();
    // Keys look like `order-0-12` and values like `{"p":0,"id":12}`, as base64 in a tape.
    use base64::Engine as _;
    let b64 = |s: &str| base64::engine::general_purpose::STANDARD.encode(s);
    for planted in ["order-0-333", "{\"p\":0,\"id\":333}"] {
        assert!(
            !text.contains(planted) && !text.contains(&b64(planted)),
            "{planted}"
        );
    }
    // A tape of the bytes does hold them: it is kept where the data may be.
    let bytes = tape_path("evidence-bytes");
    recorded(
        &world,
        &bytes,
        Keep::Bytes,
        &journal_path("tape-evidence-bytes-rec"),
    )
    .unwrap();
    assert!(std::fs::read_to_string(&bytes)
        .unwrap()
        .contains(&b64("order-0-333")));

    // A line changed in the middle: the tape is not trusted.
    let lines: Vec<&str> = text.lines().collect();
    let at = (1..lines.len() - 1)
        .find(|i| lines[*i].contains("\"end\":"))
        .expect("the tape holds a read of the bounds");
    let changed = lines[at].replacen("\"end\":", "\"end\":1", 1);
    assert_ne!(changed, lines[at]);
    let mut edited: Vec<String> = lines.iter().map(|l| l.to_string()).collect();
    edited[at] = changed;
    std::fs::write(&path, edited.join("\n") + "\n").unwrap();
    let err = Tape::open(&path)
        .err()
        .expect("a changed tape is refused")
        .to_string();
    assert!(err.contains("not trusted"), "{err}");
}

/// A side that asks its tape more than the recorded run did: the bounds of a partition before
/// every read of it, as a later version of the referee might.
struct Curious<'a>(shapeshift_transition::tape::Played<'a>);

impl Log for Curious<'_> {
    fn name(&self) -> &str {
        self.0.name()
    }
    fn topics(&self) -> Result<Vec<String>> {
        self.0.topics()
    }
    fn partitions(&self, topic: &str) -> Result<Vec<i32>> {
        self.0.partitions(topic)
    }
    fn bounds(&self, tp: &TopicPartition) -> Result<Bounds> {
        self.0.bounds(tp)
    }
    fn fetch(&self, tp: &TopicPartition, from: i64, max: usize) -> Result<Vec<Record>> {
        self.0.bounds(tp)?;
        self.0.fetch(tp, from, max)
    }
    fn offset_for_time(&self, tp: &TopicPartition, t: i64) -> Result<Option<i64>> {
        self.0.offset_for_time(tp, t)
    }
    fn groups(&self) -> Result<Vec<String>> {
        self.0.groups()
    }
    fn committed(&self, group: &str, tp: &TopicPartition) -> Result<Option<i64>> {
        self.0.committed(group, tp)
    }
    fn settings(&self, topic: &str) -> Result<BTreeMap<String, String>> {
        self.0.settings(topic)
    }
}

#[test]
fn a_tape_answers_a_run_that_asks_more_often() {
    for translated in [false, true] {
        let world = faulty(translated);
        let path = tape_path(&format!("curious-{translated}"));
        let first = recorded(
            &world,
            &path,
            Keep::Digests,
            &journal_path(&format!("curious-rec-{translated}")),
        )
        .unwrap();
        let tape = Tape::open(&path).unwrap();
        let (old, new) = (Curious(tape.side("old")), Curious(tape.side("new")));
        let mut opts = Options::new(journal_path(&format!("curious-play-{translated}")));
        opts.seed = Some(7);
        opts.durable = false;
        opts.sleep = |_| {};
        let again = check(&old, &new, &spec_of(world.cfg), &opts).unwrap();
        assert_eq!(ruling(&again), ruling(&first), "translated: {translated}");
    }
}

#[test]
fn a_tapes_last_line_is_vouched_for_by_its_head_and_a_tape_is_started_once() {
    let world = faulty(false);
    let path = tape_path("last-line");
    let rec = Recorder::create(&path, Keep::Digests, false).unwrap();
    {
        let (old, new) = (
            Side {
                world: &world,
                log: &world.old,
                is_new: false,
            },
            Side {
                world: &world,
                log: &world.new,
                is_new: true,
            },
        );
        let (old, new) = (rec.side(&old).unwrap(), rec.side(&new).unwrap());
        let mut opts = Options::new(journal_path("last-line-rec"));
        opts.seed = Some(7);
        opts.durable = false;
        opts.sleep = |_| {};
        check(&old, &new, &spec_of(world.cfg), &opts).unwrap();
    }
    let head = rec.head();
    assert!(Tape::open_at(&path, &head).is_ok());

    // The last answer edited, the line still whole JSON with its number: the chain cannot see
    // it, and the head does.
    let text = std::fs::read_to_string(&path).unwrap();
    let last = text.lines().last().unwrap();
    let edited = last.replacen("\"end\":", "\"end\":1", 1);
    assert_ne!(edited, last, "the last call has an end to change");
    std::fs::write(&path, text.replacen(last, &edited, 1)).unwrap();
    assert!(
        Tape::open(&path).is_ok(),
        "the chain alone cannot see the last line"
    );
    let err = Tape::open_at(&path, &head)
        .err()
        .expect("refused")
        .to_string();
    assert!(err.contains("last line was changed"), "{err}");

    // A tape is started once: a file already there, even an empty one, is refused.
    assert!(Recorder::create(&path, Keep::Digests, false).is_err());
    let empty = tape_path("empty");
    std::fs::write(&empty, b"").unwrap();
    assert!(Recorder::create(&empty, Keep::Digests, false).is_err());
}
