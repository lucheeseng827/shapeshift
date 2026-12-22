//! Stage 4b of the test plan: two brokers, a seeded producer, and a copier faulty on purpose.
//!
//! The old side is one cluster and the new side another, as in a real move. A seeded producer
//! writes the old side, so every record is known without reading it. A copier made here reads
//! the old topic and produces every record again on the new cluster, and plants one fault where
//! a test asks for it, so the truth is known before the referee rules. Each fault must be found
//! at its place, as its kind, and nothing else; an exact copy must be proven, and a producer
//! left running must keep a copy from it. Then the two controls of a live stream: a cluster
//! refereed against itself, which must find nothing, and a drill, which must find exactly the
//! records it altered.
//!
//! Skipped unless `SS_KAFKA_OLD` and `SS_KAFKA_NEW` name two brokers; a failure, not a skip,
//! where `SS_LIVE_REQUIRED` says they are there.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use shapeshift_kafka::{Client, Compression, Config, Isolation, NewRecord};
use shapeshift_transition::drill::altered;
use shapeshift_transition::kafkalog::KafkaLog;
use shapeshift_transition::plan::Rng;
use shapeshift_transition::prefixed::Prefixed;
use shapeshift_transition::registry::{Registered, Registry};
use shapeshift_transition::{
    check, Drill, Kind, Options, Report, State, TopicPartition, TransitionSpec,
};

/// Records in each partition of the old side.
const N: i64 = 300;
const PARTITIONS: i32 = 2;

struct Rig {
    old: String,
    new: String,
}

fn rig() -> Option<Rig> {
    let (old, new) = (
        std::env::var("SS_KAFKA_OLD").ok(),
        std::env::var("SS_KAFKA_NEW").ok(),
    );
    match (old, new) {
        (Some(old), Some(new)) => Some(Rig { old, new }),
        _ if std::env::var_os("SS_LIVE_REQUIRED").is_some() => {
            panic!("SS_KAFKA_OLD and SS_KAFKA_NEW are not both set, and SS_LIVE_REQUIRED says they are there")
        }
        _ => {
            // This module's live suites skip without their servers; say so, so a green run is
            // not read as the rig having run. SS_LIVE_REQUIRED turns the skip into a failure.
            eprintln!("rig skipped: SS_KAFKA_OLD and SS_KAFKA_NEW do not name two brokers");
            None
        }
    }
}

fn client(brokers: &str) -> Client {
    Client::connect(Config::new(brokers.split(',').map(str::to_string))).unwrap()
}

fn unique(name: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{name}-{}-{nanos}", std::process::id())
}

/// Record times an hour back, fixed for the process, so retention leaves them be.
fn base() -> i64 {
    static BASE: std::sync::OnceLock<i64> = std::sync::OnceLock::new();
    *BASE.get_or_init(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
            - 3_600_000
    })
}

/// The seeded producer's records for one partition: nulls, sizes and headers from the seed.
/// With `keyed`, every record has a key (a compacted topic refuses one without).
fn seeded(seed: u64, p: i32, keyed: bool) -> Vec<NewRecord> {
    let mut rng = Rng::new(seed ^ (p as u64) << 32);
    (0..N)
        .map(|i| {
            let size = 1 + rng.below(200) as usize;
            let fill = (rng.next_u64() % 26) as u8 + b'a';
            NewRecord {
                timestamp_ms: base() + i * 10,
                key: (keyed || rng.below(9) != 0)
                    .then(|| format!("k-{p}-{}", rng.below(1_000)).into_bytes()),
                value: (rng.below(13) != 0).then(|| vec![fill; size]),
                headers: if i % 4 == 0 {
                    vec![
                        ("trace".into(), Some(format!("t{i}").into_bytes())),
                        ("null".into(), None),
                    ]
                } else {
                    Vec::new()
                },
            }
        })
        .collect()
}

/// What the copier does wrong, at old offsets of partition 0.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Fault {
    None,
    Value(i64),
    Key(i64),
    Headers(i64),
    /// A translated copy only.
    Dropped(i64),
    /// A translated copy only: records `at..at+n` written twice.
    Repeated(i64, i64),
    /// Records the old side does not have, past the copy of its last.
    Extra(i64),
    /// The copy reaches only `at`; the old side then lets go of what is below `below`.
    Hole {
        at: i64,
        below: i64,
    },
    GroupAhead(i64),
    GroupMissing,
    Partitions,
    Cleanup,
}

/// The old topic, written by the seeded producer, with a group standing at 120 in partition 0
/// and at the end in the rest.
fn write_old(c: &Client, topic: &str, seed: u64, keyed: bool) {
    c.create_topic(topic, PARTITIONS, &[]).unwrap();
    for p in 0..PARTITIONS {
        c.produce(topic, p, &seeded(seed, p, keyed), Compression::Snappy)
            .unwrap();
    }
    let at: Vec<(i32, i64)> = (0..PARTITIONS)
        .map(|p| (p, if p == 0 { 120 } else { N }))
        .collect();
    c.commit("billing", topic, &at).unwrap();
}

/// The copier: every record of the old topic read and produced again on the new cluster,
/// starting at `shift` (a translated copy) or at 0 (one that keeps offsets), with `fault`.
fn copy(old: &Client, new: &Client, topic: &str, shift: i64, fault: Fault) {
    // As many partitions as the old topic has (another number, when that is the fault).
    let base_parts = old.partitions(topic).unwrap().unwrap().len() as i32;
    let parts = if fault == Fault::Partitions {
        base_parts + 1
    } else {
        base_parts
    };
    let configs: &[(&str, &str)] = if fault == Fault::Cleanup {
        &[("cleanup.policy", "compact")]
    } else {
        &[]
    };
    new.create_topic(topic, parts, configs).unwrap();
    for p in 0..parts {
        if shift > 0 {
            // Fill the partition and let it go again: the copy starts at another offset.
            let pad: Vec<NewRecord> = (0..shift)
                .map(|i| NewRecord {
                    timestamp_ms: base(),
                    key: Some(format!("pad-{i}").into_bytes()),
                    value: None,
                    headers: Vec::new(),
                })
                .collect();
            new.produce(topic, p, &pad, Compression::None).unwrap();
            new.delete_records(topic, p, shift).unwrap();
        }
        if p >= base_parts {
            continue;
        }
        let mut rs: Vec<NewRecord> = old
            .read(topic, p, 0, usize::MAX, Isolation::Committed)
            .unwrap()
            .into_iter()
            .map(|r| NewRecord {
                timestamp_ms: r.timestamp_ms,
                key: r.key,
                value: r.value,
                headers: r.headers,
            })
            .collect();
        if p == 0 {
            match fault {
                Fault::Value(at) => rs[at as usize].value = Some(b"changed on the way".to_vec()),
                Fault::Key(at) => rs[at as usize].key = Some(b"another key".to_vec()),
                Fault::Headers(at) => rs[at as usize].headers.clear(),
                Fault::Dropped(at) => {
                    rs.remove(at as usize);
                }
                Fault::Repeated(at, n) => {
                    let again: Vec<NewRecord> = rs[at as usize..(at + n) as usize].to_vec();
                    let tail = rs.split_off((at + n) as usize);
                    rs.extend(again);
                    rs.extend(tail);
                }
                Fault::Extra(n) => rs.extend((0..n).map(|i| NewRecord {
                    timestamp_ms: base() + 1_000_000 + i,
                    key: Some(format!("written-on-the-new-side-{i}").into_bytes()),
                    value: Some(b"not the old side's".to_vec()),
                    headers: Vec::new(),
                })),
                Fault::Hole { at, .. } => rs.truncate(at as usize),
                _ => {}
            }
        }
        for chunk in rs.chunks(100) {
            new.produce(topic, p, chunk, Compression::Snappy).unwrap();
        }
    }
    // The group, where it stood on the old side (in the copy's offsets).
    let at: Vec<(i32, i64)> = (0..PARTITIONS)
        .map(|p| {
            let mut o = if p == 0 { 120 } else { N } + shift;
            if let (0, Fault::GroupAhead(n)) = (p, fault) {
                o += n;
            }
            (p, o)
        })
        .collect();
    // Only the rig's own layout carries the group (`write_old` commits it).
    if fault != Fault::GroupMissing && base_parts == PARTITIONS {
        new.commit("billing", topic, &at).unwrap();
    }
    if let Fault::Hole { below, .. } = fault {
        old.delete_records(topic, 0, below).unwrap();
    }
}

fn journal(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!(
        "shapeshift-transition-rig-{}-{name}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d.join("check.journal")
}

fn referee(r: &Rig, topic: &str, translated: bool, name: &str) -> Report {
    referee_waiting(r, topic, translated, name, "0s")
}

fn referee_waiting(r: &Rig, topic: &str, translated: bool, name: &str, wait: &str) -> Report {
    let offsets = if translated {
        "translated"
    } else {
        "preserved"
    };
    let spec = TransitionSpec::from_yaml(&format!(
        "transition:\n  old: {{ brokers: [unused:9092] }}\n  new: {{ brokers: [unused:9092] }}\n  \
         topics: [{topic}]\n  offsets: {offsets}\n  sample: {{ records: all, range: 100 }}\n  \
         fence_wait: {wait}\n"
    ))
    .unwrap();
    let (old, new) = (
        KafkaLog::with("old", client(&r.old)),
        KafkaLog::with("new", client(&r.new)),
    );
    let mut o = Options::new(journal(name));
    o.seed = Some(7);
    o.durable = false;
    check(&old, &new, &spec, &o).unwrap()
}

/// One topic pair: the old side seeded, the copy made with `fault`, and refereed.
fn case(r: &Rig, seed: u64, translated: bool, fault: Fault) -> Report {
    let (old, new) = (client(&r.old), client(&r.new));
    let topic = unique("orders");
    write_old(&old, &topic, seed, fault == Fault::Cleanup);
    copy(
        &old,
        &new,
        &topic,
        if translated { 1_000 } else { 0 },
        fault,
    );
    referee(r, &topic, translated, &format!("{fault:?}-{translated}"))
}

fn kinds(r: &Report) -> BTreeMap<Kind, u64> {
    r.findings_by_kind.clone()
}

#[test]
fn an_exact_copy_between_two_brokers_is_proven() {
    let Some(r) = rig() else { return };
    for translated in [false, true] {
        let rep = case(&r, 11, translated, Fault::None);
        assert!(
            kinds(&rep).is_empty(),
            "translated {translated}: {}",
            rep.text()
        );
        assert_eq!(
            rep.state,
            State::Proven,
            "translated {translated}: {}",
            rep.text()
        );
        assert_eq!(
            rep.equal_records,
            (N * PARTITIONS as i64) as u64,
            "{}",
            rep.text()
        );
        assert_eq!(rep.groups.checked, PARTITIONS as u64, "{}", rep.text());
    }
}

#[test]
fn each_planted_fault_is_found_at_its_place_and_nothing_else() {
    let Some(r) = rig() else { return };
    // (fault, translated, the kind and how many records, the old offset it names)
    let cases: Vec<(Fault, bool, Kind, u64, Option<i64>)> = vec![
        (Fault::Value(57), false, Kind::Differs, 1, Some(57)),
        (Fault::Value(57), true, Kind::Differs, 1, Some(57)),
        (Fault::Key(203), false, Kind::Differs, 1, Some(203)),
        (Fault::Headers(84), false, Kind::Differs, 1, Some(84)),
        (Fault::Dropped(150), true, Kind::Lost, 1, Some(150)),
        (Fault::Repeated(40, 5), true, Kind::Repeated, 5, None),
        (Fault::Extra(3), false, Kind::MissingOnOld, 3, None),
        (
            Fault::Hole {
                at: 100,
                below: 150,
            },
            false,
            Kind::Hole,
            50,
            None,
        ),
        (Fault::GroupAhead(5), false, Kind::GroupAhead, 5, Some(120)),
        (Fault::GroupAhead(5), true, Kind::GroupAhead, 5, Some(120)),
        // Missing in every partition: a finding in each.
        (
            Fault::GroupMissing,
            false,
            Kind::GroupMissing,
            PARTITIONS as u64,
            Some(120),
        ),
        (Fault::Partitions, false, Kind::Partitions, 1, None),
        (Fault::Cleanup, false, Kind::CleanupPolicy, 1, None),
    ];
    for (i, (fault, translated, kind, records, at)) in cases.into_iter().enumerate() {
        let what = format!("{fault:?}, translated {translated}");
        let rep = case(&r, 100 + i as u64, translated, fault);
        assert_eq!(rep.state, State::Diverged, "{what}: {}", rep.text());
        assert_eq!(
            kinds(&rep),
            BTreeMap::from([(kind, records)]),
            "{what}: found something else: {}",
            rep.text()
        );
        if let Some(at) = at {
            assert!(
                rep.findings
                    .iter()
                    .any(|f| f.kind == kind && f.old_offset == Some(at) && f.partition == Some(0)),
                "{what}: not at old offset {at}: {:?}",
                rep.findings
            );
        }
        // Nothing printed holds a record's contents.
        let printed = format!("{}{}", rep.text(), serde_json::to_string(&rep).unwrap());
        for planted in ["changed on the way", "another key", "not the old side's"] {
            assert!(!printed.contains(planted), "{what}: printed {planted:?}");
        }
    }
}

#[test]
fn a_producer_left_running_on_the_old_side_keeps_the_copy_from_proven() {
    let Some(r) = rig() else { return };
    let (old, new) = (client(&r.old), client(&r.new));
    let topic = unique("orders");
    write_old(&old, &topic, 31, false);
    copy(&old, &new, &topic, 0, Fault::None);
    // It goes on writing while the check runs.
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (stop, topic, brokers) = (stop.clone(), topic.clone(), r.old.clone());
        std::thread::spawn(move || {
            let c = client(&brokers);
            let mut i = 0i64;
            while !stop.load(Ordering::Relaxed) {
                let rec = NewRecord {
                    timestamp_ms: base() + 2_000_000 + i,
                    key: Some(format!("late-{i}").into_bytes()),
                    value: Some(b"late".to_vec()),
                    headers: Vec::new(),
                };
                c.produce(&topic, 0, &[rec], Compression::None).unwrap();
                i += 1;
                std::thread::sleep(Duration::from_millis(20));
            }
        })
    };
    std::thread::sleep(Duration::from_millis(200));
    // Fenced means the ends held still for `fence_wait`: a second here, and it writes 50 a second.
    let rep = referee_waiting(&r, &topic, false, "running", "1s");
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();
    assert!(kinds(&rep).is_empty(), "{}", rep.text());
    assert_ne!(rep.state, State::Proven, "{}", rep.text());
    assert!(!rep.fenced, "{}", rep.text());
}

// ─── Stage 4d: weather. What a live pair does to a check, on real brokers. ───

/// Let go of records under a running check: both sides' starts step forward, `step` records
/// every `every`, up to `upto`, as a retention of seconds would, until stopped.
fn retention(
    r: &Rig,
    topic: &str,
    shift: i64,
    step: i64,
    upto: i64,
    every: Duration,
) -> (Arc<AtomicBool>, std::thread::JoinHandle<()>) {
    let stop = Arc::new(AtomicBool::new(false));
    let (s, topic, ob, nb) = (
        stop.clone(),
        topic.to_string(),
        r.old.clone(),
        r.new.clone(),
    );
    let h = std::thread::spawn(move || {
        let (old, new) = (client(&ob), client(&nb));
        let mut at = 0;
        while !s.load(Ordering::Relaxed) && at < upto {
            at += step;
            for p in 0..PARTITIONS {
                old.delete_records(&topic, p, at).unwrap();
                new.delete_records(&topic, p, at + shift).unwrap();
            }
            std::thread::sleep(every);
        }
    });
    (stop, h)
}

#[test]
fn retention_moving_both_starts_under_the_check_is_never_a_finding() {
    let Some(r) = rig() else { return };
    let mut unverified = 0;
    for (i, translated) in [false, true, false, true].into_iter().enumerate() {
        let (old, new) = (client(&r.old), client(&r.new));
        let topic = unique("orders");
        let shift = if translated { 1_000 } else { 0 };
        write_old(&old, &topic, 41 + i as u64, false);
        copy(&old, &new, &topic, shift, Fault::None);
        // A faster and a slower retention.
        let every = Duration::from_millis(if i < 2 { 2 } else { 15 });
        let (stop, h) = retention(&r, &topic, shift, 10, 250, every);
        let rep = referee(&r, &topic, translated, &format!("retention-{i}"));
        stop.store(true, Ordering::Relaxed);
        h.join().unwrap();
        assert!(
            kinds(&rep).is_empty(),
            "translated {translated}: {}",
            rep.text()
        );
        assert_ne!(rep.state, State::Diverged, "{}", rep.text());
        unverified += rep.unverified_records;
    }
    // Retention must have overtaken some reads, or this showed nothing.
    assert!(unverified > 0, "retention never fell inside a read");
}

#[test]
fn a_compacted_topic_whose_copy_lacks_what_a_cleaner_removes_is_proven() {
    let Some(r) = rig() else { return };
    let (old, new) = (client(&r.old), client(&r.new));
    let topic = unique("orders");
    old.create_topic(&topic, 1, &[("cleanup.policy", "compact")])
        .unwrap();
    let keyed = |i: i64| NewRecord {
        timestamp_ms: base() + i * 10,
        // Records below 200 that are multiples of 3 have a key written again from 200 on, so a
        // cleaner takes them; every other key is written once.
        key: Some(
            match i {
                i if i < 200 && i % 3 == 0 => format!("acct-{i}"),
                i if i >= 200 && (i - 200) * 3 < 200 => format!("acct-{}", (i - 200) * 3),
                i => format!("once-{i}"),
            }
            .into_bytes(),
        ),
        value: Some(format!("{{\"balance\":{i}}}").into_bytes()),
        headers: Vec::new(),
    };
    let rs: Vec<NewRecord> = (0..N).map(keyed).collect();
    old.produce(&topic, 0, &rs, Compression::Snappy).unwrap();
    // What the new side's cleaner would have taken below 200, simulated: the copier leaves out
    // each record there whose key is written again later, so gaps fall inside what both sides
    // hold. (No cleaner runs here: its timing on a broker is the segment roll's and the
    // cleaner's own, not the test's.)
    new.create_topic(&topic, 1, &[("cleanup.policy", "compact")])
        .unwrap();
    let latest: std::collections::HashMap<Vec<u8>, i64> = (0..N)
        .map(|i| (rs[i as usize].key.clone().unwrap(), i))
        .collect();
    let kept: Vec<NewRecord> = (0..N)
        .filter(|&i| i >= 200 || latest[rs[i as usize].key.as_ref().unwrap()] == i)
        .map(|i| rs[i as usize].clone())
        .collect();
    assert!(kept.len() < N as usize);
    new.produce(&topic, 0, &kept, Compression::Snappy).unwrap();
    let rep = referee(&r, &topic, true, "compacted");
    assert!(kinds(&rep).is_empty(), "{}", rep.text());
    assert_eq!(rep.state, State::Proven, "{}", rep.text());
    assert!(rep.unverified_records > 0, "{}", rep.text());
}

#[test]
fn committed_and_aborted_transactions_on_the_old_side_are_matched_past_their_markers() {
    let Some(r) = rig() else { return };
    let (old, new) = (client(&r.old), client(&r.new));
    let topic = unique("orders");
    old.create_topic(&topic, 1, &[]).unwrap();
    let recs = |from: i64| -> Vec<NewRecord> {
        (from..from + 30)
            .map(|i| NewRecord {
                timestamp_ms: base() + i * 10,
                key: Some(format!("k-{i}").into_bytes()),
                value: Some(format!("v-{i}").into_bytes()),
                headers: Vec::new(),
            })
            .collect()
    };
    let mut tx = old.transactional(&unique("rig-tx")).unwrap();
    let mut committed = 0;
    for i in 0..9 {
        let commit = i % 3 != 1;
        tx.send(&topic, 0, &recs(i * 30)).unwrap();
        tx.end(commit).unwrap();
        committed += if commit { 30 } else { 0 };
    }
    // The copier reads what a read_committed consumer reads, and produces it again.
    copy(&old, &new, &topic, 0, Fault::None);
    let rep = referee(&r, &topic, true, "transactions");
    assert!(kinds(&rep).is_empty(), "{}", rep.text());
    assert_eq!(rep.state, State::Proven, "{}", rep.text());
    assert_eq!(
        rep.equal_records,
        committed,
        "the aborted are not records: {}",
        rep.text()
    );
}

/// A TCP proxy in front of a broker that advertises the proxy's own address, so every
/// connection to it passes here: it can cut every open connection at once, and slow each
/// chunk it passes on.
struct Proxy {
    open: Arc<std::sync::Mutex<Vec<std::net::TcpStream>>>,
    delay_ms: Arc<std::sync::atomic::AtomicU64>,
    /// Pumps passing bytes now: two a connection.
    alive: Arc<std::sync::atomic::AtomicU64>,
}

impl Proxy {
    fn start(listen: &str, target: &str) -> Proxy {
        use std::io::{Read as _, Write as _};
        use std::net::{TcpListener, TcpStream};
        let listener = TcpListener::bind(listen).unwrap();
        let open = Arc::new(std::sync::Mutex::new(Vec::<TcpStream>::new()));
        let alive = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let delay_ms = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let (o, d, a, target) = (
            open.clone(),
            delay_ms.clone(),
            alive.clone(),
            target.to_string(),
        );
        std::thread::spawn(move || {
            for inbound in listener.incoming() {
                let Ok(inbound) = inbound else { continue };
                let Ok(outbound) = TcpStream::connect(&target) else {
                    continue;
                };
                o.lock()
                    .unwrap()
                    .extend([inbound.try_clone().unwrap(), outbound.try_clone().unwrap()]);
                for (mut from, mut to) in [
                    (inbound.try_clone().unwrap(), outbound.try_clone().unwrap()),
                    (outbound, inbound),
                ] {
                    let d = d.clone();
                    let a = a.clone();
                    a.fetch_add(1, Ordering::SeqCst);
                    std::thread::spawn(move || {
                        let mut buf = [0u8; 16 * 1024];
                        loop {
                            let n = match from.read(&mut buf) {
                                Ok(0) | Err(_) => break,
                                Ok(n) => n,
                            };
                            let ms = d.load(Ordering::Relaxed);
                            if ms > 0 {
                                std::thread::sleep(Duration::from_millis(ms));
                            }
                            if to.write_all(&buf[..n]).is_err() {
                                break;
                            }
                        }
                        let _ = to.shutdown(std::net::Shutdown::Both);
                        a.fetch_sub(1, Ordering::SeqCst);
                    });
                }
            }
        });
        Proxy {
            open,
            delay_ms,
            alive,
        }
    }

    /// Every connection open now is cut, as a broker restarting or a network failing does.
    fn cut(&self) {
        for s in self.open.lock().unwrap().drain(..) {
            let _ = s.shutdown(std::net::Shutdown::Both);
        }
    }
}

/// The proxied broker: `SS_KAFKA_PROXIED` names it, and it advertises the proxy's address
/// (`127.0.0.1:19092`), so only connections through the proxy reach it.
fn proxied() -> Option<String> {
    let p = std::env::var("SS_KAFKA_PROXIED").ok();
    if p.is_none() {
        eprintln!("proxy cases skipped: SS_KAFKA_PROXIED does not name a broker behind the proxy");
    }
    p
}

const PROXY: &str = "127.0.0.1:19092";

#[test]
fn a_connection_cut_or_slowed_under_the_check_reaches_the_verdict_of_one_that_was_not() {
    let (Some(r), Some(target)) = (rig(), proxied()) else {
        return;
    };
    let proxy = Proxy::start(PROXY, &target);
    let through = Rig {
        old: r.old.clone(),
        new: PROXY.to_string(),
    };
    let (old, new) = (client(&through.old), client(&through.new));
    let topic = unique("orders");
    write_old(&old, &topic, 61, false);
    copy(&old, &new, &topic, 0, Fault::Value(77));
    // Their connections closed, so a cut that finds one open finds the check's.
    drop((old, new));
    let whole = referee(&through, &topic, false, "proxy-whole");
    assert_eq!(
        kinds(&whole),
        BTreeMap::from([(Kind::Differs, 1)]),
        "{}",
        whole.text()
    );

    // A check of ranges of 20 through the proxy, with its journal at `path`.
    let spec = TransitionSpec::from_yaml(&format!(
        "transition:
  old: {{ brokers: [unused:9092] }}
  new: {{ brokers: [unused:9092] }}
  \
         topics: [{topic}]
  offsets: preserved
  sample: {{ records: all, range: 20 }}
  \
         fence_wait: 0s
"
    ))
    .unwrap();
    let run = |path: &std::path::Path| {
        let (o, n) = (
            KafkaLog::with("old", client(&through.old)),
            KafkaLog::with("new", client(&through.new)),
        );
        let mut opts = Options::new(path);
        opts.seed = Some(7);
        opts.durable = false;
        check(&o, &n, &spec, &opts)
    };
    // How long one takes, so the cuts fall inside it.
    let t0 = std::time::Instant::now();
    run(&journal("proxy-probe")).unwrap();
    let took = t0.elapsed().as_millis() as u64;

    // Cut at moments through the run; carried on from its journal, the same verdict.
    let (mut cut_runs, mut hit) = (0, 0);
    for k in 1..=5u64 {
        let after_ms = (took * k / 6).max(1);
        let path = journal(&format!("proxy-cut-{k}"));
        let cutter = {
            let (open, alive) = (proxy.open.clone(), proxy.alive.clone());
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(after_ms));
                let live = alive.load(Ordering::SeqCst) > 0;
                for s in open.lock().unwrap().drain(..) {
                    let _ = s.shutdown(std::net::Shutdown::Both);
                }
                live
            })
        };
        let first = run(&path);
        hit += usize::from(cutter.join().unwrap());
        let report = match first {
            Ok(rep) => rep,
            Err(e) => {
                cut_runs += 1;
                eprintln!("cut after {after_ms} ms: {e}; carried on");
                run(&path).unwrap()
            }
        };
        assert_eq!(
            kinds(&report),
            kinds(&whole),
            "cut after {after_ms} ms: {}",
            report.text()
        );
        assert_eq!(report.state, whole.state, "cut after {after_ms} ms");
        assert_eq!(
            report.findings[0].old_offset,
            Some(77),
            "cut after {after_ms} ms"
        );
        shapeshift_transition::journal::verify(&path).unwrap();
    }
    println!("a run of {took} ms: {hit} of 5 cuts fell on a live connection, {cut_runs} runs stopped and carried on");
    assert!(hit > 0, "no cut fell on a live connection");

    // Slowed: every chunk the new side sends waits.
    proxy.delay_ms.store(3, Ordering::Relaxed);
    let slow = referee(&through, &topic, false, "proxy-slow");
    proxy.delay_ms.store(0, Ordering::Relaxed);
    proxy.cut();
    assert_eq!(kinds(&slow), kinds(&whole), "{}", slow.text());
    assert_eq!(slow.equal_records, whole.equal_records);
}

/// A registry beside each broker (`SS_REGISTRY_OLD`, `SS_REGISTRY_NEW`: their base URLs), for
/// the schema-id fault. Skipped without them, as the rig is without its brokers.
fn registries() -> Option<(String, String)> {
    match (
        std::env::var("SS_REGISTRY_OLD").ok(),
        std::env::var("SS_REGISTRY_NEW").ok(),
    ) {
        (Some(o), Some(n)) => Some((o, n)),
        _ if std::env::var_os("SS_LIVE_REQUIRED").is_some() => {
            panic!("SS_REGISTRY_OLD and SS_REGISTRY_NEW are not both set, and SS_LIVE_REQUIRED says the rig is there")
        }
        _ => {
            eprintln!("rig's registry cases skipped: SS_REGISTRY_OLD and SS_REGISTRY_NEW do not name two registries");
            None
        }
    }
}

/// Register `schema` (Avro, as JSON) under `subject`; the id the registry gave it.
fn register(url: &str, subject: &str, schema: &str) -> u32 {
    let body = serde_json::json!({ "schema": schema }).to_string();
    let mut answer = ureq::post(&format!("{url}/subjects/{subject}/versions"))
        .header("Content-Type", "application/vnd.schemaregistry.v1+json")
        .send(body.as_str())
        .unwrap();
    let v: serde_json::Value =
        serde_json::from_str(&answer.body_mut().read_to_string().unwrap()).unwrap();
    v["id"].as_u64().unwrap() as u32
}

/// An Avro record schema no registry has seen: its name carries `tag`.
fn avro(tag: &str, field: &str, kind: &str) -> String {
    format!(
        r#"{{"type":"record","name":"Order_{tag}","fields":[{{"name":"{field}","type":"{kind}"}}]}}"#
    )
}

/// A new topic whose value subject holds, on the old registry, a schema with an `id` field,
/// and on the new registry the same schema, or (`faulty`) one with another field: each as the
/// subject's first version, under one schema id. The topic and that id.
///
/// A registry gives the next id to the next new schema, so the one behind is padded with
/// schemas of its own until both are at the same id. Should something else register between
/// the two, the attempt is spent: a registry gives a schema it already holds its first id
/// again, so the next attempt takes another topic and other schemas.
fn register_at_one_id((old, new): &(String, String), faulty: bool) -> (String, u32) {
    for attempt in 0..5 {
        let topic = unique("framed");
        let tag = unique("o").replace('-', "_");
        let theirs = avro(&tag, "id", "long");
        // The fault: under the same id, the new registry holds a schema with another field.
        let ours = if faulty {
            avro(&tag, "amount", "double")
        } else {
            theirs.clone()
        };
        let mut n = 0;
        let mut pad = |url: &str| {
            n += 1;
            register(
                url,
                &format!("pad-{tag}"),
                &avro(&format!("{tag}_{n}"), "x", "long"),
            )
        };
        let (mut o, mut w) = (pad(old), pad(new));
        while o < w {
            o = pad(old);
        }
        while w < o {
            w = pad(new);
        }
        let subject = format!("{topic}-value");
        let (a, b) = (
            register(old, &subject, &theirs),
            register(new, &subject, &ours),
        );
        if a == b {
            return (topic, a);
        }
        eprintln!("attempt {attempt}: ids {a} and {b}; trying another topic");
    }
    panic!(
        "the two registries never gave one schema id to both schemas: is something else \
         registering on them?"
    );
}

/// The old topic with every value in a registry's framing (a zero byte, then the schema id),
/// and the group where `write_old` leaves it.
fn write_old_framed(c: &Client, topic: &str, id: u32) {
    c.create_topic(topic, PARTITIONS, &[]).unwrap();
    for p in 0..PARTITIONS {
        let rs: Vec<NewRecord> = (0..N)
            .map(|i| {
                let mut value = vec![0u8];
                value.extend_from_slice(&id.to_be_bytes());
                value.extend_from_slice(format!("order {p}-{i}").as_bytes());
                NewRecord {
                    timestamp_ms: base() + i * 10,
                    key: Some(format!("k-{p}-{i}").into_bytes()),
                    value: Some(value),
                    headers: Vec::new(),
                }
            })
            .collect();
        c.produce(topic, p, &rs, Compression::Snappy).unwrap();
    }
    let at: Vec<(i32, i64)> = (0..PARTITIONS)
        .map(|p| (p, if p == 0 { 120 } else { N }))
        .collect();
    c.commit("billing", topic, &at).unwrap();
}

/// The referee with each side's registry in front of its cluster, as `shapeshift transition
/// check` puts it.
fn referee_registered(r: &Rig, regs: &(String, String), topic: &str, name: &str) -> Report {
    let spec = TransitionSpec::from_yaml(&format!(
        "transition:\n  old: {{ brokers: [unused:9092], registry: {{ url: '{}' }} }}\n  \
         new: {{ brokers: [unused:9092], registry: {{ url: '{}' }} }}\n  topics: [{topic}]\n  \
         offsets: preserved\n  sample: {{ records: all, range: 100 }}\n  fence_wait: 0s\n",
        regs.0, regs.1
    ))
    .unwrap();
    let here = std::path::Path::new(".");
    let (old_log, new_log) = (
        KafkaLog::with("old", client(&r.old)),
        KafkaLog::with("new", client(&r.new)),
    );
    let old = Registered::new(
        &old_log,
        Registry::connect("old", spec.old.registry.as_ref().unwrap(), here, false).unwrap(),
    );
    let new = Registered::new(
        &new_log,
        Registry::connect("new", spec.new.registry.as_ref().unwrap(), here, false).unwrap(),
    );
    let mut o = Options::new(journal(name));
    o.seed = Some(7);
    o.durable = false;
    check(&old, &new, &spec, &o).unwrap()
}

#[test]
fn a_schema_id_that_resolves_to_another_schema_on_the_new_registry_is_found() {
    let Some(r) = rig() else { return };
    let Some(regs) = registries() else { return };
    let (old, new) = (client(&r.old), client(&r.new));
    for faulty in [false, true] {
        let (topic, id) = register_at_one_id(&regs, faulty);
        write_old_framed(&old, &topic, id);
        copy(&old, &new, &topic, 0, Fault::None);
        let rep = referee_registered(&r, &regs, &topic, &format!("schema-{faulty}"));
        let s = &rep.schemas;
        assert_eq!((s.seen, s.checked, s.unresolved), (1, 1, 0), "{s:?}");
        // The value's subject is compared; the topic has no key subject.
        assert_eq!(s.subjects, 1, "{s:?}");
        if faulty {
            assert_eq!(kinds(&rep), BTreeMap::from([(Kind::Schema, 1)]), "{rep:?}");
            assert_eq!(s.findings.len(), 1, "{s:?}");
            assert_eq!(s.findings[0].topic, format!("schema id {id}"));
            assert!(s.findings[0].detail.contains("another schema"), "{s:?}");
            assert_eq!(rep.state, State::Diverged);
        } else {
            assert!(kinds(&rep).is_empty(), "{rep:?}");
            assert_eq!(rep.state, State::Proven, "{rep:?}");
        }
        // Nothing printed holds a value's bytes past its framing.
        let printed = format!("{rep:?}");
        assert!(!printed.contains("order 0-"), "{printed}");
    }
}

/// Stage 4c: a real link. `SS_MM2` says MirrorMaker 2 runs beside the rig, copying the old
/// cluster's `mm2-*` topics and its groups to the new one under its default names
/// (`old.<topic>`), with group offsets synced: `old->new.topics = mm2-.*`,
/// `sync.group.offsets.enabled = true`, `sync.group.offsets.interval.seconds = 1`,
/// `emit.checkpoints.interval.seconds = 1`, `offset.lag.max = 0`.
fn mm2() -> bool {
    if std::env::var_os("SS_MM2").is_some() {
        return true;
    }
    eprintln!("rig's MirrorMaker 2 case skipped: SS_MM2 does not say a link runs");
    false
}

/// Until `ready` holds, a second at a time, for at most `secs`.
fn wait_for(secs: u64, what: &str, mut ready: impl FnMut() -> bool) {
    for _ in 0..secs {
        if ready() {
            return;
        }
        std::thread::sleep(Duration::from_secs(1));
    }
    panic!("{what}: not within {secs} s");
}

#[test]
fn a_copy_made_by_mirrormaker_2_is_refereed_as_its_groups_were_synced() {
    let Some(r) = rig() else { return };
    if !mm2() {
        return;
    }
    let (old, new) = (client(&r.old), client(&r.new));
    let topic = unique("mm2-orders");
    let copied = format!("old.{topic}");
    write_old(&old, &topic, 23, false);
    // A group of this run's own: `billing` holds positions in every topic the rig ever wrote,
    // and MirrorMaker 2 at times did not sync it for this one within two minutes.
    let group = unique("mm2-billing");
    old.commit(&group, &topic, &[(0, 120), (1, N)]).unwrap();

    // O6: the copy's ends, and the group MirrorMaker 2 translated, from a client of our own.
    let end = |p: i32| {
        new.offset(
            &copied,
            p,
            shapeshift_kafka::Offset::Latest,
            Isolation::Committed,
        )
        .ok()
        .flatten()
    };
    wait_for(120, "MirrorMaker 2 copying every record", || {
        new.partitions(&copied).ok().flatten().map(|p| p.len()) == Some(PARTITIONS as usize)
            && (0..PARTITIONS).all(|p| end(p) == Some(N))
    });
    let parts: Vec<i32> = (0..PARTITIONS).collect();
    // MirrorMaker 2 syncs a partition's position only where it can translate it, and at times
    // it does not for a group partway into a partition (here, at 120 of 300), for as long as
    // it is watched. So the oracle is what it did: wait until its sync of the group has held
    // still for five seconds, every partition synced or not, and read that.
    let mut synced = BTreeMap::new();
    let mut still = 0;
    wait_for(
        120,
        "MirrorMaker 2's sync of the group holding still",
        || {
            let now = new.committed(&group, &copied, &parts).unwrap_or_default();
            if !now.is_empty() && now == synced {
                still += 1;
            } else {
                still = 0;
            }
            synced = now;
            still >= 5 || synced.len() == PARTITIONS as usize
        },
    );
    let spec = TransitionSpec::from_yaml(&format!(
        "transition:\n  old: {{ brokers: [unused:9092] }}\n  \
         new: {{ brokers: [unused:9092], prefix: old. }}\n  topics: [{topic}]\n  \
         offsets: translated\n  groups: [{group}]\n  sample: {{ records: all, range: 100 }}\n  \
         fence_wait: 1s\n"
    ))
    .unwrap();
    // Holding still is not finished: the link may sync a partition while the check reads.
    // So the group is read again after the check, and the check stands for the state it saw
    // only when the group's positions are those it had before; otherwise it is made again.
    let mut attempt = 0;
    let rep = loop {
        let o = KafkaLog::with("old", client(&r.old));
        let n_log = KafkaLog::with("new", client(&r.new));
        // As `shapeshift transition check` puts it: the new side named with its prefix.
        let n = Prefixed::new(&n_log, "old.");
        let mut opts = Options::new(journal(&format!("mm2-{attempt}")));
        opts.seed = Some(7);
        opts.durable = false;
        let rep = check(&o, &n, &spec, &opts).unwrap();
        let after = new.committed(&group, &copied, &parts).unwrap_or_default();
        if after == synced {
            break rep;
        }
        attempt += 1;
        assert!(
            attempt < 3,
            "MirrorMaker 2 kept syncing the group under the check"
        );
        synced = after;
    };
    let unsynced = PARTITIONS as u64 - synced.len() as u64;
    let text = rep.text();
    // Every record is equal, whatever was synced.
    assert_eq!(rep.equal_records, (N * PARTITIONS as i64) as u64, "{text}");
    assert_eq!(rep.groups.checked, PARTITIONS as u64, "{text}");
    if unsynced == 0 {
        assert!(kinds(&rep).is_empty(), "{text}");
        assert_eq!(rep.state, State::Proven, "{text}");
    } else {
        // A partition MirrorMaker 2 left without the group's position is one the group would
        // start over in after the move: found, and only that.
        assert_eq!(
            kinds(&rep),
            BTreeMap::from([(Kind::GroupMissing, unsynced)]),
            "{text}"
        );
        assert_eq!(rep.state, State::Diverged, "{text}");
    }
    // MirrorMaker 2 translates a group to an offset at or before the same record: what it
    // leaves behind is read again, counted, never skipped.
    eprintln!(
        "MirrorMaker 2: the group synced at {synced:?}; reading again: {} record(s)",
        rep.groups.reading_again_records
    );
}

/// Stage 4b's gate on a broker: the bound holds. As the bound's test on logs in memory has
/// it, but read from two clusters: 20,000 records, 20 of them altered by the copier (one in
/// a thousand), each in a range of its own and none in the first or last range, refereed by a
/// thousand seeded samples of 3,000.
#[test]
fn one_wrong_record_in_a_thousand_is_seen_by_about_95_in_100_samples_on_two_brokers() {
    let Some(r) = rig() else { return };
    // A thousand checks take two minutes or so: only when asked for.
    if std::env::var_os("SS_RIG_LONG").is_none() {
        eprintln!("rig's thousand-sample bound skipped: SS_RIG_LONG is not set");
        return;
    }
    const RECORDS: i64 = 20_000;
    let (old, new) = (client(&r.old), client(&r.new));
    let topic = unique("bound");
    old.create_topic(&topic, 1, &[]).unwrap();
    let rs: Vec<NewRecord> = (0..RECORDS)
        .map(|i| NewRecord {
            timestamp_ms: base() + i,
            key: Some(format!("k-{i}").into_bytes()),
            value: Some(format!("order {i}").into_bytes()),
            headers: Vec::new(),
        })
        .collect();
    for chunk in rs.chunks(1_000) {
        old.produce(&topic, 0, chunk, Compression::Snappy).unwrap();
    }
    let wrong: Vec<i64> = (0..20).map(|i| 437 + i * 977).collect();
    let copied: Vec<NewRecord> = rs
        .iter()
        .enumerate()
        .map(|(i, rec)| {
            let mut rec = rec.clone();
            if wrong.contains(&(i as i64)) {
                rec.value = Some(b"wrong".to_vec());
            }
            rec
        })
        .collect();
    new.create_topic(&topic, 1, &[]).unwrap();
    for chunk in copied.chunks(1_000) {
        new.produce(&topic, 0, chunk, Compression::Snappy).unwrap();
    }

    let spec = TransitionSpec::from_yaml(&format!(
        "transition:\n  old: {{ brokers: [unused:9092] }}\n  new: {{ brokers: [unused:9092] }}\n  \
         topics: [{topic}]\n  offsets: preserved\n  groups: []\n  \
         sample: {{ records: 3000, range: 100 }}\n  fence_wait: 0s\n"
    ))
    .unwrap();
    let (o, n) = (
        KafkaLog::with("old", client(&r.old)),
        KafkaLog::with("new", client(&r.new)),
    );
    let journal = journal("bound");
    let (runs, mut caught) = (1_000u64, 0u64);
    let started = std::time::Instant::now();
    for seed in 0..runs {
        let _ = std::fs::remove_file(&journal);
        let mut opts = Options::new(&journal);
        (opts.seed, opts.durable) = (Some(seed), false);
        let rep = check(&o, &n, &spec, &opts).unwrap();
        assert_eq!(rep.equal_records + rep.found(), 3_000, "seed {seed}");
        // A sample finds only what was planted, at its place.
        for f in &rep.findings {
            assert_eq!(f.kind, Kind::Differs, "seed {seed}: {f:?}");
            assert!(wrong.contains(&f.old_offset.unwrap()), "seed {seed}: {f:?}");
        }
        caught += u64::from(rep.state == State::Diverged);
    }
    eprintln!(
        "the bound on two brokers: {caught} of {runs} samples caught one wrong record in a \
         thousand, in {:.1} s",
        started.elapsed().as_secs_f64()
    );
    // 1 − e^(−3000/1000) is 95.0%; drawing 28 of 198 ranges without repeats does a little
    // better, 95.6%. Over 1,000 samples that is 956, give or take 20 (three deviations).
    assert!((936..=976).contains(&caught), "{caught} of {runs}");
}

/// T4 on a real link: `SS_MM2_RESTARTED` names an old-side topic that MirrorMaker 2 copied,
/// was killed with SIGKILL partway and started again, so it copied from the start again. The
/// referee must find the repeats as repeats, as many as a second client counts, and nothing
/// else. (The rig's run notes say how such a topic is made: it takes a link stopped and
/// started by hand.)
#[test]
fn a_mirrormaker_2_copy_restarted_from_the_start_is_found_repeated_and_nothing_else() {
    let Some(r) = rig() else { return };
    let Ok(topic) = std::env::var("SS_MM2_RESTARTED") else {
        eprintln!("rig's MirrorMaker 2 restart case skipped: SS_MM2_RESTARTED names no topic");
        return;
    };
    let copied = format!("old.{topic}");
    let (old, new) = (client(&r.old), client(&r.new));
    let held = |c: &Client, t: &str| -> i64 {
        let parts = c.partitions(t).unwrap().unwrap();
        parts
            .iter()
            .map(|p| {
                let at = |o| c.offset(t, *p, o, Isolation::Committed).unwrap().unwrap();
                at(shapeshift_kafka::Offset::Latest) - at(shapeshift_kafka::Offset::Earliest)
            })
            .sum()
    };
    let (on_old, on_new) = (held(&old, &topic), held(&new, &copied));
    assert!(
        on_new > on_old,
        "{copied} holds no repeats: {on_new} against {on_old}"
    );
    for range in [1_000, 10_000] {
        let spec = TransitionSpec::from_yaml(&format!(
            "transition:\n  old: {{ brokers: [unused:9092] }}\n  \
             new: {{ brokers: [unused:9092], prefix: old. }}\n  topics: [{topic}]\n  \
             offsets: translated\n  sample: {{ records: all, range: {range} }}\n  \
             fence_wait: 0s\n"
        ))
        .unwrap();
        let o = KafkaLog::with("old", client(&r.old));
        let n_log = KafkaLog::with("new", client(&r.new));
        let n = Prefixed::new(&n_log, "old.");
        let mut opts = Options::new(journal(&format!("mm2-restarted-{range}")));
        opts.seed = Some(7);
        opts.durable = false;
        let rep = check(&o, &n, &spec, &opts).unwrap();
        let text = rep.text();
        assert_eq!(
            kinds(&rep),
            BTreeMap::from([(Kind::Repeated, (on_new - on_old) as u64)]),
            "range {range}: {text}"
        );
        assert_eq!(rep.equal_records, on_old as u64, "range {range}: {text}");
        assert_eq!(rep.state, State::Diverged);
    }
}

/// A broker with users and ACLs (`SS_KAFKA_ACL`, SASL PLAIN without TLS, as a rig's own):
/// `SS_KAFKA_ACL_ADMIN` and `SS_KAFKA_ACL_REFEREE` are `user:password`. The referee may read
/// and describe the topics named `open-*` and `copy.open-*`, describe the group `billing`, and
/// nothing else.
fn acl() -> Option<(String, Config, Config)> {
    let (Ok(b), Ok(admin), Ok(referee)) = (
        std::env::var("SS_KAFKA_ACL"),
        std::env::var("SS_KAFKA_ACL_ADMIN"),
        std::env::var("SS_KAFKA_ACL_REFEREE"),
    ) else {
        eprintln!("rig's ACL cases skipped: SS_KAFKA_ACL and its users are not set");
        return None;
    };
    let config = |who: &str| {
        let (user, password) = who.split_once(':').unwrap();
        let mut c = Config::new(b.split(',').map(str::to_string));
        c.sasl = Some(shapeshift_kafka::Sasl {
            mechanism: shapeshift_kafka::Mechanism::Plain,
            username: user.into(),
            password: password.into(),
        });
        c
    };
    Some((b.clone(), config(&admin), config(&referee)))
}

/// `topic` and its exact copy `copy.<topic>` on one cluster, written as `admin`, with the
/// group `group` where `write_old` leaves it on both.
fn write_pair(admin: &Client, topic: &str, group: &str) {
    for t in [topic.to_string(), format!("copy.{topic}")] {
        admin.create_topic(&t, PARTITIONS, &[]).unwrap();
        for p in 0..PARTITIONS {
            admin
                .produce(&t, p, &seeded(31, p, false), Compression::Snappy)
                .unwrap();
        }
        let at: Vec<(i32, i64)> = (0..PARTITIONS)
            .map(|p| (p, if p == 0 { 120 } else { N }))
            .collect();
        admin.commit(group, &t, &at).unwrap();
    }
}

fn referee_as(
    c: &Config,
    topics: &str,
    groups: &str,
    name: &str,
) -> shapeshift_transition::Result<Report> {
    let spec = TransitionSpec::from_yaml(&format!(
        "transition:\n  old: {{ brokers: [unused:9092] }}\n  \
         new: {{ brokers: [unused:9092], prefix: copy. }}\n  topics: [{topics}]\n  \
         groups: [{groups}]\n  sample: {{ records: all, range: 100 }}\n  fence_wait: 0s\n"
    ))
    .unwrap();
    let o = KafkaLog::with("old", Client::connect(c.clone()).unwrap());
    let n_log = KafkaLog::with("new", Client::connect(c.clone()).unwrap());
    let n = Prefixed::new(&n_log, "copy.");
    let mut opts = Options::new(journal(name));
    opts.seed = Some(7);
    opts.durable = false;
    check(&o, &n, &spec, &opts)
}

#[test]
fn a_topic_or_group_the_referee_may_not_read_is_never_reported_level() {
    let Some((_, admin_c, referee_c)) = acl() else {
        return;
    };
    let admin = Client::connect(admin_c).unwrap();
    let (open, secret) = (unique("open"), unique("secret"));
    write_pair(&admin, &open, "billing");
    write_pair(&admin, &secret, "billing");
    write_pair(&admin, &format!("{open}-audited"), "audit");

    // The readable topic alone: proven, its group checked.
    let rep = referee_as(&referee_c, &open, "billing", "acl-open").unwrap();
    assert_eq!(rep.state, State::Proven, "{}", rep.text());
    assert_eq!(rep.groups.checked, PARTITIONS as u64, "{}", rep.text());

    // A topic it may not read, named beside it: the check stops, naming it.
    let err = referee_as(
        &referee_c,
        &format!("{open}, {secret}"),
        "billing",
        "acl-secret",
    )
    .expect_err("a topic the referee may not read was refereed");
    let said = err.to_string();
    eprintln!("a topic it may not read: {said}");
    assert!(said.contains(&secret), "{said}");
    // The reason is the broker's, not "no such topic": it is there, and may not be read.
    assert!(said.contains("AUTHORIZATION"), "{said}");
    assert!(!said.contains("is not on the"), "{said}");

    // A group it may not describe, named in the spec: a cluster does not list it, and the
    // check stops naming it, not ruling with it unchecked.
    let audited = format!("{open}-audited");
    let err = referee_as(&referee_c, &audited, "audit", "acl-group")
        .expect_err("a group the referee may not describe was left unchecked");
    let said = err.to_string();
    eprintln!("a group it may not describe: {said}");
    assert!(
        said.contains("the group `audit`") && said.contains("may not describe"),
        "{said}"
    );
}

/// Stage 4d with a real cleaner: both sides compacted by their brokers' own log cleaners, each
/// at its own pace, after an exact copy was made. The copy keeps its offsets, so where one
/// side's cleaner has taken a record and the other's not yet, a record is on one side only.
/// That is unverified, never a finding. Takes up to two minutes (a cleaner wakes every 15 s by
/// default, and the active segment is never cleaned): only with `SS_RIG_LONG`.
#[test]
fn a_compacted_topic_cleaned_by_each_brokers_cleaner_at_its_own_pace_is_proven() {
    let Some(r) = rig() else { return };
    if std::env::var_os("SS_RIG_LONG").is_none() {
        eprintln!("rig's real-cleaner case skipped: SS_RIG_LONG is not set");
        return;
    }
    let (old, new) = (client(&r.old), client(&r.new));
    let topic = unique("ledger");
    // A cleaner that takes what it may at once: small segments rolled at once, any dirty
    // share worth cleaning, no lag before a record may go.
    let compact: &[(&str, &str)] = &[
        ("cleanup.policy", "compact"),
        ("segment.ms", "100"),
        ("segment.bytes", "16384"),
        ("min.cleanable.dirty.ratio", "0.01"),
        ("min.compaction.lag.ms", "0"),
        ("delete.retention.ms", "100"),
    ];
    // 50 accounts, each written 40 times.
    let rs: Vec<NewRecord> = (0..2_000)
        .map(|i: i64| NewRecord {
            timestamp_ms: base() + i,
            key: Some(format!("acct-{}", i % 50).into_bytes()),
            value: Some(format!("{{\"balance\":{i}}}").into_bytes()),
            headers: Vec::new(),
        })
        .collect();
    // The new side's cleaner at another pace: it may take nothing younger than three hours
    // (the records are stamped an hour back, and the lag is from their time), so it has not
    // cleaned when the check reads, and the old side's has.
    let slow: Vec<(&str, &str)> = compact
        .iter()
        .map(|&(k, v)| {
            if k == "min.compaction.lag.ms" {
                (k, "10800000")
            } else {
                (k, v)
            }
        })
        .collect();
    for (c, configs) in [(&old, compact), (&new, &slow[..])] {
        c.create_topic(&topic, 1, configs).unwrap();
        for chunk in rs.chunks(100) {
            c.produce(&topic, 0, chunk, Compression::None).unwrap();
        }
    }
    // The active segment is never cleaned: once it has aged past segment.ms, a record more
    // rolls it.
    std::thread::sleep(Duration::from_millis(300));
    let roll = |c: &Client| {
        let last = NewRecord {
            timestamp_ms: base() + 2_000,
            key: Some(b"roll".to_vec()),
            value: Some(b"{}".to_vec()),
            headers: Vec::new(),
        };
        c.produce(&topic, 0, &[last], Compression::None).unwrap();
    };
    roll(&old);
    roll(&new);
    // O6: a second client counts what each side still holds.
    let held = |c: &Client| {
        c.read(&topic, 0, 0, usize::MAX, Isolation::Committed)
            .unwrap()
            .len()
    };
    wait_for(
        150,
        "the old side's cleaner taking superseded records",
        || held(&old) < 2_001,
    );
    let (on_old, on_new) = (held(&old), held(&new));
    eprintln!("after the cleaners: {on_old} records on the old side, {on_new} on the new");
    let rep = referee(&r, &topic, false, "really-compacted");
    assert!(kinds(&rep).is_empty(), "{}", rep.text());
    assert_eq!(rep.state, State::Proven, "{}", rep.text());
    // The new side still holds what the old side's cleaner took: those records are on one
    // side only, unverified, and what was compared is what both still hold.
    assert_eq!(on_new, 2_001, "the new side's cleaner was to wait");
    assert!(rep.unverified_records > 0, "{}", rep.text());
    // Some records are on one side only (the cleaners' paces differ) or on neither: what
    // was compared is what both still hold.
    assert!(
        rep.equal_records as usize <= on_old.min(on_new),
        "{}",
        rep.text()
    );
    assert!(rep.equal_records > 0, "{}", rep.text());
}

// ─── Stage 5: the live stream, with controls. ───

/// A full read of `topic`, keeping offsets, with the old side on `old` and the new on `new`
/// (the same broker, for a cluster refereed against itself), under `drill` when one is given.
fn referee_on(
    (old, new): (&str, &str),
    topic: &str,
    name: &str,
    wait: &str,
    drill: Option<Drill>,
) -> Report {
    let spec = TransitionSpec::from_yaml(&format!(
        "transition:\n  old: {{ brokers: [unused:9092] }}\n  new: {{ brokers: [unused:9092] }}\n  \
         topics: [{topic}]\n  offsets: preserved\n  sample: {{ records: all, range: 100 }}\n  \
         max_findings: 10000\n  fence_wait: {wait}\n"
    ))
    .unwrap();
    let (o, n) = (
        KafkaLog::with("old", client(old)),
        KafkaLog::with("new", client(new)),
    );
    let mut opts = Options::new(journal(name));
    opts.seed = Some(7);
    opts.durable = false;
    opts.drill = drill;
    check(&o, &n, &spec, &opts).unwrap()
}

/// 5a, nothing to find: each broker refereed against itself, the same topic on both sides
/// and no prefix. Any finding would be the referee's own fault.
#[test]
fn a_cluster_refereed_against_itself_finds_nothing_and_is_proven_when_nothing_writes() {
    let Some(r) = rig() else { return };
    for brokers in [&r.old, &r.new] {
        let topic = unique("itself");
        write_old(&client(brokers), &topic, 43, false);
        let rep = referee_on((brokers, brokers), &topic, "itself", "0s", None);
        assert!(kinds(&rep).is_empty(), "{brokers}: {}", rep.text());
        assert_eq!(rep.state, State::Proven, "{brokers}: {}", rep.text());
        assert!(rep.complete, "{brokers}: {}", rep.text());
        assert_eq!(rep.equal_records, (N * PARTITIONS as i64) as u64);
        assert_eq!(rep.groups.checked, PARTITIONS as u64, "{}", rep.text());
    }
}

/// 5a with a producer still writing to the cluster while it is refereed against itself: still
/// nothing found, and it is not fenced, so not proven.
#[test]
fn a_cluster_refereed_against_itself_while_a_producer_writes_finds_nothing_and_is_not_fenced() {
    let Some(r) = rig() else { return };
    let topic = unique("itself-running");
    write_old(&client(&r.old), &topic, 47, false);
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (stop, topic, brokers) = (stop.clone(), topic.clone(), r.old.clone());
        std::thread::spawn(move || {
            let c = client(&brokers);
            let mut i = 0i64;
            while !stop.load(Ordering::Relaxed) {
                let rec = NewRecord {
                    timestamp_ms: base() + 2_000_000 + i,
                    key: Some(format!("late-{i}").into_bytes()),
                    value: Some(b"late".to_vec()),
                    headers: Vec::new(),
                };
                c.produce(
                    &topic,
                    (i % PARTITIONS as i64) as i32,
                    &[rec],
                    Compression::None,
                )
                .unwrap();
                i += 1;
                std::thread::sleep(Duration::from_millis(10));
            }
        })
    };
    std::thread::sleep(Duration::from_millis(200));
    // The writer is stopped whether the check returns or fails, so a failing check does not
    // leave it producing for the rest of the suite; the failure is raised after.
    let rep = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        referee_on((&r.old, &r.old), &topic, "itself-running", "1s", None)
    }));
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();
    let rep = rep.unwrap_or_else(|p| std::panic::resume_unwind(p));
    eprintln!(
        "itself, a producer writing: {}, {} equal, {} behind",
        rep.state.name(),
        rep.equal_records,
        rep.behind_records
    );
    assert!(kinds(&rep).is_empty(), "{}", rep.text());
    assert!(!rep.fenced, "{}", rep.text());
    // Stage 5a: with producers running, `level`. Both sides are the one cluster, so the new
    // side is never behind by more than the records written between two reads of its ends.
    assert_eq!(rep.state, State::Level, "{}", rep.text());
    assert!(
        rep.equal_records >= (N * PARTITIONS as i64) as u64,
        "{}",
        rep.text()
    );
}

/// 5b, something to find, on real brokers: a drill reading everything finds exactly the
/// records it altered, worked out from the selection alone, of an exact copy on the other
/// broker and of a broker refereed against itself.
#[test]
fn a_drill_on_a_real_broker_reading_everything_finds_exactly_what_it_altered() {
    let Some(r) = rig() else { return };
    let (old, new) = (client(&r.old), client(&r.new));
    let topic = unique("drilled");
    write_old(&old, &topic, 53, false);
    copy(&old, &new, &topic, 0, Fault::None);
    let (share, seed) = (0.05, 5);
    let mut want: Vec<(i32, i64)> = (0..PARTITIONS)
        .flat_map(|p| {
            let tp = TopicPartition::new(topic.clone(), p);
            (0..N)
                .filter(move |&o| altered(seed, &tp, o, share))
                .map(move |o| (p, o))
        })
        .collect();
    want.sort_unstable();
    assert!(!want.is_empty());
    eprintln!(
        "the drill alters {} of {} records",
        want.len(),
        N * PARTITIONS as i64
    );
    for (what, brokers) in [("a copy", (&r.old, &r.new)), ("itself", (&r.old, &r.old))] {
        let drill = Drill::new(share, Some(seed));
        let rep = referee_on((brokers.0, brokers.1), &topic, "drilled", "0s", Some(drill));
        let mut got: Vec<(i32, i64)> = rep
            .findings
            .iter()
            .map(|f| {
                assert_eq!((f.kind, f.records), (Kind::Differs, 1), "{what}: {f:?}");
                (f.partition.unwrap(), f.old_offset.unwrap())
            })
            .collect();
        got.sort_unstable();
        assert_eq!(got, want, "{what}: {}", rep.text());
        assert_eq!(rep.state, State::Diverged, "{what}");
        assert_eq!(rep.drill, Some(drill));
        assert!(
            rep.text().contains("a drill (never proven)"),
            "{}",
            rep.text()
        );
    }
}
