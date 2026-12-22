//! The referee on a real broker: the seam's contract, and copies whose faults are known.
//! Skipped unless `SS_KAFKA_BROKERS` names one; a failure, not a skip, where
//! `SS_LIVE_REQUIRED` says it is there.
//!
//! One cluster holds both sides: the old topic `orders-…`, and its copy under a prefix, as
//! MirrorMaker 2's default policy names a copy. The copier here is the test's own: it reads
//! the old topic and produces every record again, and plants a fault where a test asks for
//! one, so the test knows the truth before the referee rules.

use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use shapeshift_kafka::{Client, Compression, Config, Isolation, NewRecord};
use shapeshift_transition::contract::{check as keeps_contract, Expected};
use shapeshift_transition::kafkalog::KafkaLog;
use shapeshift_transition::{
    check, Bounds, Keep, Kind, Options, Prefixed, Record, Recorder, Report, State, TransitionSpec,
};

/// Record times an hour back, fixed for the process. Old times would be let go of by the
/// broker's retention (seven days by default) within seconds of being written.
fn base() -> i64 {
    static BASE: std::sync::OnceLock<i64> = std::sync::OnceLock::new();
    *BASE.get_or_init(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
            - 3_600_000
    })
}

fn brokers() -> Option<String> {
    let b = std::env::var("SS_KAFKA_BROKERS").ok();
    if b.is_none() && std::env::var_os("SS_LIVE_REQUIRED").is_some() {
        panic!("SS_KAFKA_BROKERS is not set, and SS_LIVE_REQUIRED says a broker is there");
    }
    b
}

fn client(brokers: &str) -> Client {
    Client::connect(Config::new(brokers.split(',').map(str::to_string))).unwrap()
}

fn side(brokers: &str, name: &str) -> KafkaLog {
    KafkaLog::with(name, client(brokers))
}

fn unique(name: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{name}-{}-{nanos}", std::process::id())
}

fn rec(n: i64) -> NewRecord {
    NewRecord {
        timestamp_ms: base() + n * 10,
        key: (n % 11 != 0).then(|| format!("order-{n}").into_bytes()),
        value: (n % 17 != 0).then(|| format!("{{\"id\":{n},\"amount\":{}}}", n * 3).into_bytes()),
        headers: if n % 3 == 0 {
            vec![
                ("trace".into(), Some(format!("t{n}").into_bytes())),
                ("null".into(), None),
            ]
        } else {
            Vec::new()
        },
    }
}

fn record(r: &NewRecord, offset: i64) -> Record {
    Record {
        offset,
        timestamp_ms: r.timestamp_ms,
        key: r.key.clone(),
        value: r.value.clone(),
        headers: r.headers.clone(),
    }
}

/// Produce records `from..from+n` of `rec` to a partition, and say where they went.
fn plain(c: &Client, topic: &str, p: i32, from: i64, n: i64) -> Vec<Record> {
    let rs: Vec<NewRecord> = (from..from + n).map(rec).collect();
    let base = c.produce(topic, p, &rs, Compression::None).unwrap();
    rs.iter()
        .enumerate()
        .map(|(i, r)| record(r, base + i as i64))
        .collect()
}

/// Copy every partition of `from` to `to` (made here), each record produced again, after
/// `plant` has had its way with each partition's records.
fn copy(c: &Client, from: &str, to: &str, mut plant: impl FnMut(i32, &mut Vec<NewRecord>)) {
    let partitions = c.partitions(from).unwrap().unwrap();
    c.create_topic(to, partitions.len() as i32, &[]).unwrap();
    for p in partitions {
        let mut rs: Vec<NewRecord> = c
            .read(from, p, 0, usize::MAX, Isolation::Committed)
            .unwrap()
            .into_iter()
            .map(|r| NewRecord {
                timestamp_ms: r.timestamp_ms,
                key: r.key,
                value: r.value,
                headers: r.headers,
            })
            .collect();
        plant(p, &mut rs);
        for chunk in rs.chunks(100) {
            c.produce(to, p, chunk, Compression::Snappy).unwrap();
        }
    }
}

fn journal(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!(
        "shapeshift-transition-kafka-{}-{name}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d.join("check.journal")
}

fn spec(topic: &str, offsets: &str, extra: &str) -> TransitionSpec {
    TransitionSpec::from_yaml(&format!(
        "transition:\n  old: {{ brokers: [unused:9092] }}\n  new: {{ brokers: [unused:9092] }}\n  \
         topics: [{topic}]\n  offsets: {offsets}\n  sample: {{ records: all, range: 50 }}\n  \
         fence_wait: 0s\n{extra}"
    ))
    .unwrap()
}

/// Referee `topic` against its copy under `prefix`, on one cluster.
fn referee(b: &str, prefix: &str, spec: &TransitionSpec, name: &str) -> Report {
    let (old, new_inner) = (side(b, "old"), side(b, "new"));
    let new = Prefixed::new(&new_inner, prefix);
    let mut o = Options::new(journal(name));
    o.seed = Some(7);
    o.durable = false;
    check(&old, &new, spec, &o).unwrap()
}

#[test]
fn a_topic_on_a_broker_keeps_the_seams_contract() {
    let Some(b) = brokers() else { return };
    let c = client(&b);
    let t = unique("contract");
    c.create_topic(
        &t,
        2,
        &[("cleanup.policy", "delete"), ("retention.ms", "86400000")],
    )
    .unwrap();

    // Partition 0: plain records, a committed transaction, more, an aborted one, more; then
    // its start moved to 10. Each transaction's marker takes an offset no reader sees.
    //
    // Two things a broker does that this test must do as a producer would. A marker is
    // written after EndTxn has answered, so the test waits for it before writing on. And a
    // marker carries the broker's clock, which a time lookup counts: the records carry the
    // clock too, so the partition's times do not go back (clause C8).
    let now = || {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
    };
    let stamped = |from: i64, n: i64| -> Vec<NewRecord> {
        let t0 = now();
        (from..from + n)
            .map(|i| NewRecord {
                timestamp_ms: t0 + (i - from),
                ..rec(i)
            })
            .collect()
    };
    let put = |rs: Vec<NewRecord>| -> Vec<Record> {
        let base = c.produce(&t, 0, &rs, Compression::None).unwrap();
        rs.iter()
            .enumerate()
            .map(|(i, r)| record(r, base + i as i64))
            .collect()
    };
    let marker_written = |end: i64| {
        for _ in 0..100 {
            let at = c.offset(
                &t,
                0,
                shapeshift_kafka::Offset::Latest,
                Isolation::Committed,
            );
            if at.unwrap() == Some(end) {
                std::thread::sleep(Duration::from_millis(5));
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        panic!("the marker at {} never came", end - 1);
    };

    let mut p0 = put(stamped(0, 50));
    let mut tx = c.transactional(&unique("contract-tx")).unwrap();
    let committed = stamped(50, 10);
    let base = tx.send(&t, 0, &committed).unwrap();
    tx.end(true).unwrap();
    marker_written(61);
    p0.extend(
        committed
            .iter()
            .enumerate()
            .map(|(i, r)| record(r, base + i as i64)),
    );
    p0.extend(put(stamped(60, 30)));
    tx.send(&t, 0, &stamped(90, 5)).unwrap();
    tx.end(false).unwrap();
    marker_written(97);
    p0.extend(put(stamped(95, 20)));
    // 50 + 10 + a marker + 30 + 5 aborted + a marker + 20.
    let end0 = 117;
    assert_eq!(p0.last().unwrap().offset, 116);
    assert_eq!(c.delete_records(&t, 0, 10).unwrap(), 10);
    p0.retain(|r| r.offset >= 10);
    let p1 = plain(&c, &t, 1, 1_000, 30);

    c.commit("billing", &t, &[(0, 40), (1, 30)]).unwrap();
    c.commit("audit", &t, &[(0, 12)]).unwrap();
    let e = Expected {
        topic: t.clone(),
        partitions: vec![
            (
                0,
                Bounds {
                    start: 10,
                    end: end0,
                },
                p0,
            ),
            (1, Bounds { start: 0, end: 30 }, p1),
        ],
        committed: vec![
            ("billing".into(), 0, 40),
            ("billing".into(), 1, 30),
            ("audit".into(), 0, 12),
        ],
        settings: vec![
            ("cleanup.policy".into(), "delete".into()),
            ("retention.ms".into(), "86400000".into()),
        ],
    };
    let broken = keeps_contract(&side(&b, "kafka"), &e);
    assert!(broken.is_empty(), "{broken:#?}");
}

#[test]
fn an_exact_copy_on_a_broker_is_proven_and_planted_faults_are_found_where_they_are() {
    let Some(b) = brokers() else { return };
    let c = client(&b);
    let t = unique("orders");
    c.create_topic(&t, 2, &[]).unwrap();
    for p in 0..2 {
        plain(&c, &t, p, p as i64 * 10_000, 300);
    }
    c.commit("billing", &t, &[(0, 120), (1, 300)]).unwrap();

    // An exact copy, and the group where it was.
    copy(&c, &t, &format!("copy.{t}"), |_, _| {});
    c.commit("billing", &format!("copy.{t}"), &[(0, 120), (1, 300)])
        .unwrap();
    let s = spec(&t, "preserved", "");
    let r = referee(&b, "copy.", &s, "exact");
    assert_eq!(r.state, State::Proven, "{}", r.text());
    assert_eq!((r.equal_records, r.complete), (600, true));
    assert!(r.findings_by_kind.is_empty(), "{:?}", r.findings_by_kind);
    assert_eq!(r.groups.checked, 2);

    // A value altered at partition 0, offset 120; a header stripped at partition 1, offset 6;
    // and the group put ahead on the copy.
    copy(&c, &t, &format!("bad.{t}"), |p, rs| match p {
        0 => rs[120].value = Some(b"{\"id\":-1}".to_vec()),
        // Record 10005 of partition 1 is at offset 5, and carries headers.
        _ => rs[5].headers.clear(),
    });
    c.commit("billing", &format!("bad.{t}"), &[(0, 125), (1, 300)])
        .unwrap();
    let r = referee(&b, "bad.", &s, "planted");
    assert_eq!(r.state, State::Diverged, "{}", r.text());
    assert_eq!(
        r.findings_by_kind.get(&Kind::Differs),
        Some(&2),
        "{}",
        r.text()
    );
    assert_eq!(
        r.findings_by_kind.get(&Kind::GroupAhead),
        Some(&5),
        "{}",
        r.text()
    );
    let at: Vec<(Option<i32>, Option<i64>)> = r
        .findings
        .iter()
        .filter(|f| f.kind == Kind::Differs)
        .map(|f| (f.partition, f.old_offset))
        .collect();
    assert!(
        at.contains(&(Some(0), Some(120))) && at.contains(&(Some(1), Some(5))),
        "{at:?}"
    );
}

#[test]
fn a_copy_that_produced_again_past_transaction_markers_is_matched_at_other_offsets() {
    let Some(b) = brokers() else { return };
    let c = client(&b);
    let t = unique("txn-orders");
    c.create_topic(&t, 1, &[]).unwrap();
    // Markers take offsets on the old side; a copy that produces again has none, so its
    // offsets fall one behind at each.
    plain(&c, &t, 0, 0, 200);
    let mut tx = c.transactional(&unique("txn-orders-tx")).unwrap();
    for (i, commit) in [true, false, true].into_iter().enumerate() {
        let from = 200 + i as i64 * 100;
        tx.send(&t, 0, &(from..from + 50).map(rec).collect::<Vec<_>>())
            .unwrap();
        tx.end(commit).unwrap();
        plain(&c, &t, 0, from + 50, 50);
    }

    copy(&c, &t, &format!("copy.{t}"), |_, _| {});
    let r = referee(&b, "copy.", &spec(&t, "translated", ""), "translated");
    println!("{}", r.text());
    assert!(r.findings_by_kind.is_empty(), "{:?}", r.findings_by_kind);
    assert_eq!(r.state, State::Proven, "{}", r.text());
    assert_eq!(
        r.equal_records,
        200 + 50 + 50 + 50 + 50 + 50,
        "the aborted 50 are not records"
    );

    // The copier loses one record.
    copy(&c, &t, &format!("lossy.{t}"), |_, rs| {
        rs.remove(260);
    });
    let r = referee(&b, "lossy.", &spec(&t, "translated", ""), "lossy");
    assert_eq!(r.state, State::Diverged, "{}", r.text());
    assert_eq!(
        r.findings_by_kind.get(&Kind::Lost),
        Some(&1),
        "{}",
        r.text()
    );
}

#[test]
fn a_producer_still_writing_to_the_old_side_keeps_the_copy_from_proven() {
    let Some(b) = brokers() else { return };
    let c = client(&b);
    let t = unique("running");
    c.create_topic(&t, 1, &[]).unwrap();
    plain(&c, &t, 0, 0, 100);
    copy(&c, &t, &format!("copy.{t}"), |_, _| {});

    let s = TransitionSpec {
        fence_wait: Some("500ms".into()),
        ..spec(&t, "preserved", "")
    };
    let stop = std::sync::atomic::AtomicBool::new(false);
    // Stops the producer however the check ends: an error or a panic would otherwise leave it
    // running, and the scope waiting on it for ever.
    struct Stop<'a>(&'a std::sync::atomic::AtomicBool);
    impl Drop for Stop<'_> {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }
    let r = std::thread::scope(|scope| {
        let _stop = Stop(&stop);
        scope.spawn(|| {
            let mut n = 100;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                plain(&c, &t, 0, n, 1);
                n += 1;
                std::thread::sleep(Duration::from_millis(20));
            }
        });
        let (old, new_inner) = (side(&b, "old"), side(&b, "new"));
        let new = Prefixed::new(&new_inner, "copy.");
        let mut o = Options::new(journal("running"));
        o.durable = false;
        check(&old, &new, &s, &o)
    })
    .unwrap();
    assert!(!r.fenced, "{}", r.text());
    assert_ne!(r.state, State::Proven, "{}", r.text());
    assert!(r.findings_by_kind.is_empty(), "{:?}", r.findings_by_kind);
}

/// Make the tapes `tests/tape.rs` replays on every change: when `SS_TAPE_DIR` names a
/// directory, a run on this broker of a copy with a planted fault is recorded there, with its
/// spec and the ruling it reached. Tapes keep digests, not records.
#[test]
fn a_run_on_a_broker_is_taped_for_the_suite() {
    let (Some(b), Some(dir)) = (brokers(), std::env::var_os("SS_TAPE_DIR")) else {
        return;
    };
    let dir = PathBuf::from(dir);
    let c = client(&b);
    let t = unique("orders");
    c.create_topic(&t, 2, &[]).unwrap();
    for p in 0..2 {
        plain(&c, &t, p, p as i64 * 10_000, 60);
    }
    c.commit("billing", &t, &[(0, 40), (1, 60)]).unwrap();
    // The copy changed a value at partition 0, offset 30, and stands the group 5 ahead.
    copy(&c, &t, &format!("copy.{t}"), |p, rs| {
        if p == 0 {
            rs[30].value = Some(b"{\"id\":-1}".to_vec());
        }
    });
    c.commit("billing", &format!("copy.{t}"), &[(0, 45), (1, 60)])
        .unwrap();
    let yaml = format!(
        "transition:\n  old: {{ brokers: [unused:9092] }}\n  new: {{ brokers: [unused:9092] }}\n  \
         topics: [{t}]\n  offsets: preserved\n  sample: {{ records: all, range: 50 }}\n  \
         fence_wait: 0s\n"
    );
    let s = TransitionSpec::from_yaml(&yaml).unwrap();
    let name = "kafka-3.9.2-preserved-planted";
    let tape = dir.join(format!("{name}.tape"));
    let _ = std::fs::remove_file(&tape);
    let rec = Recorder::create(&tape, Keep::Digests, true).unwrap();
    let (old, new_inner) = (side(&b, "old"), side(&b, "new"));
    let new = Prefixed::new(&new_inner, "copy.");
    let (old, new) = (rec.side(&old).unwrap(), rec.side(&new).unwrap());
    let mut o = Options::new(journal("taped"));
    o.seed = Some(7);
    o.durable = false;
    let mut r = check(&old, &new, &s, &o).unwrap();
    assert_eq!(r.state, State::Diverged, "{}", r.text());
    assert_eq!(
        r.findings_by_kind.get(&Kind::Differs),
        Some(&1),
        "{}",
        r.text()
    );
    assert_eq!(
        r.findings_by_kind.get(&Kind::GroupAhead),
        Some(&5),
        "{}",
        r.text()
    );
    r.journal = Default::default();
    std::fs::write(dir.join(format!("{name}.spec.yaml")), &yaml).unwrap();
    // The head vouches for the tape's last line, which its chain cannot.
    std::fs::write(dir.join(format!("{name}.head")), rec.head() + "\n").unwrap();
    let ruling = serde_json::to_string_pretty(&r).unwrap() + "\n";
    std::fs::write(dir.join(format!("{name}.ruling.json")), ruling).unwrap();
}
