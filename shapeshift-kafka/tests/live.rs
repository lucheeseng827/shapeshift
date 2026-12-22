//! The client against a real broker. Skipped unless `SS_KAFKA_BROKERS` names one
//! (`127.0.0.1:9092`); a failure, not a skip, where `SS_LIVE_REQUIRED` says it is meant to be
//! there. Each test makes topics of its own, so they may run together and again.
//!
//! What is checked here and nowhere else: the versions a real broker agrees to, records read
//! back as produced in each codec, a read from below a start that retention moved, what a
//! committed read sees of aborted and open transactions, groups' places, and which settings
//! a topic was given.

use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use shapeshift_kafka::{
    Client, Compression, Config, ConfigSource, Error, Isolation, NewRecord, Offset,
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

fn client() -> Option<Client> {
    let b = brokers()?;
    Some(Client::connect(Config::new(b.split(',').map(str::to_string))).unwrap())
}

fn unique(name: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("ss-{name}-{}-{nanos}", std::process::id())
}

fn rec(n: i64) -> NewRecord {
    NewRecord {
        timestamp_ms: base() + n * 10,
        key: (n % 9 != 0).then(|| format!("order-{n}").into_bytes()),
        value: (n % 13 != 0).then(|| format!("{{\"id\":{n},\"amount\":{}}}", n * 3).into_bytes()),
        headers: if n % 2 == 0 {
            vec![
                ("trace".into(), Some(format!("t{n}").into_bytes())),
                ("null".into(), None),
            ]
        } else {
            Vec::new()
        },
    }
}

fn same(got: &shapeshift_kafka::Record, want: &NewRecord, offset: i64) {
    assert_eq!(got.offset, offset);
    assert_eq!(got.timestamp_ms, want.timestamp_ms, "at {offset}");
    assert_eq!(got.key, want.key, "at {offset}");
    assert_eq!(got.value, want.value, "at {offset}");
    assert_eq!(got.headers, want.headers, "at {offset}");
}

#[test]
fn the_broker_is_spoken_to_at_versions_both_sides_know() {
    let Some(c) = client() else { return };
    let v = c.versions().unwrap();
    println!("versions agreed: {v:?}");
    assert_eq!(v.len(), 7);
    let id = c.cluster_id().expect("a KRaft cluster names itself");
    assert!(!id.is_empty());
}

#[test]
fn records_read_back_exactly_in_each_codec() {
    let Some(c) = client() else { return };
    let t = unique("codecs");
    c.create_topic(&t, 1, &[]).unwrap();
    // Each codec's batch goes through the broker, which checks it with Kafka's own codecs
    // before it takes it: lz4 and zstd are this client's encoders against Kafka's decoders,
    // and the read back this client's decoders.
    let codecs = [
        Compression::None,
        Compression::Gzip,
        Compression::Snappy,
        Compression::Lz4,
        Compression::Zstd,
    ];
    let n = codecs.len() as i64 * 200;
    let all: Vec<NewRecord> = (0..n).map(rec).collect();
    for (i, codec) in codecs.into_iter().enumerate() {
        let base = c
            .produce(&t, 0, &all[i * 200..(i + 1) * 200], codec)
            .unwrap();
        assert_eq!(base, i as i64 * 200, "{codec:?}");
    }

    let got = c.read(&t, 0, 0, usize::MAX, Isolation::Committed).unwrap();
    assert_eq!(got.len() as i64, n);
    for (i, (g, w)) in got.iter().zip(&all).enumerate() {
        same(g, w, i as i64);
    }

    let at = |o| c.offset(&t, 0, o, Isolation::Committed).unwrap();
    assert_eq!(at(Offset::Earliest), Some(0));
    assert_eq!(at(Offset::Latest), Some(n));
    assert_eq!(at(Offset::Time(all[250].timestamp_ms)), Some(250));
    assert_eq!(at(Offset::Time(all[250].timestamp_ms - 5)), Some(250));
    assert_eq!(at(Offset::Time(all[n as usize - 1].timestamp_ms + 1)), None);

    // A part, from the middle, across a batch's edge: snappy's into lz4's, lz4's into zstd's.
    for from in [190i64, 590, 790] {
        let part = c.read(&t, 0, from, 20, Isolation::Committed).unwrap();
        assert_eq!(part.len(), 20, "from {from}");
        for (i, g) in part.iter().enumerate() {
            same(g, &all[(from + i as i64) as usize], from + i as i64);
        }
    }
    // At the end and past it: nothing, and no error.
    assert!(c
        .read(&t, 0, n, 10, Isolation::Committed)
        .unwrap()
        .is_empty());
    assert!(c
        .read(&t, 0, 10_000, 10, Isolation::Committed)
        .unwrap()
        .is_empty());
}

#[test]
fn a_topic_named_is_never_created_by_asking_about_it() {
    let Some(c) = client() else { return };
    let t = unique("absent");
    assert_eq!(c.partitions(&t).unwrap(), None);
    assert_eq!(c.topic_config(&t).unwrap(), None);
    assert!(!c.topics().unwrap().iter().any(|x| x.name == t));
}

#[test]
fn a_read_from_below_a_start_that_retention_moved_begins_at_the_start() {
    let Some(c) = client() else { return };
    let t = unique("retention");
    c.create_topic(&t, 1, &[]).unwrap();
    let all: Vec<NewRecord> = (0..100).map(rec).collect();
    c.produce(&t, 0, &all, Compression::None).unwrap();
    assert_eq!(c.delete_records(&t, 0, 40).unwrap(), 40);

    assert_eq!(
        c.offset(&t, 0, Offset::Earliest, Isolation::Committed)
            .unwrap(),
        Some(40)
    );
    let got = c.read(&t, 0, 0, 10, Isolation::Committed).unwrap();
    assert_eq!(got.first().map(|r| r.offset), Some(40));
    assert_eq!(got.len(), 10);
    match c.fetch(&t, 0, 0, Isolation::Committed) {
        Err(Error::OffsetOutOfRange { offset: 0, .. }) => {}
        other => panic!("a fetch below the start: {other:?}"),
    }
}

#[test]
fn a_committed_read_leaves_out_an_aborted_transaction_and_stops_at_an_open_one() {
    let Some(c) = client() else { return };
    let t = unique("txn");
    c.create_topic(&t, 1, &[]).unwrap();
    let plain = |from: i64, n: i64| {
        let r: Vec<NewRecord> = (from..from + n).map(rec).collect();
        c.produce(&t, 0, &r, Compression::None).unwrap()
    };
    let batch = |from: i64, n: i64| (from..from + n).map(rec).collect::<Vec<_>>();
    // EndTxn answers before the marker is written: until it is, the last stable offset holds
    // at the transaction's first record. Wait for it, as a reader after the fact would see.
    let settled = || {
        for _ in 0..100 {
            let hw = c
                .offset(&t, 0, Offset::Latest, Isolation::Uncommitted)
                .unwrap();
            if c.offset(&t, 0, Offset::Latest, Isolation::Committed)
                .unwrap()
                == hw
            {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        panic!("a transaction marker never came");
    };
    let ids = |rs: &[shapeshift_kafka::Record]| -> Vec<i64> {
        rs.iter()
            .map(|r| {
                let v = String::from_utf8(r.key.clone().unwrap_or_default()).unwrap();
                v.trim_start_matches("order-").parse().unwrap_or(-1)
            })
            .collect()
    };

    plain(1, 5); // ids 1..=5
    let mut tx = c.transactional(&unique("tx")).unwrap();
    tx.send(&t, 0, &batch(101, 3)).unwrap(); // aborted
    tx.end(false).unwrap();
    settled();
    tx.send(&t, 0, &batch(201, 4)).unwrap(); // committed
    tx.end(true).unwrap();
    settled();
    plain(301, 2);

    let committed = c.read(&t, 0, 0, usize::MAX, Isolation::Committed).unwrap();
    let everything = c
        .read(&t, 0, 0, usize::MAX, Isolation::Uncommitted)
        .unwrap();
    assert_eq!(
        ids(&committed),
        vec![1, 2, 3, 4, 5, 201, 202, 203, 204, 301, 302]
    );
    assert_eq!(
        everything.len(),
        14,
        "the aborted records, and never a marker"
    );
    // Two markers take offsets: 5 + 3 + 1 + 4 + 1 + 2 = 16.
    let hw = c
        .offset(&t, 0, Offset::Latest, Isolation::Uncommitted)
        .unwrap();
    assert_eq!(hw, Some(16));
    assert_eq!(
        c.offset(&t, 0, Offset::Latest, Isolation::Committed)
            .unwrap(),
        hw
    );

    // An open transaction holds the committed view back at its first record.
    let open_at = tx.send(&t, 0, &batch(401, 3)).unwrap();
    plain(501, 2);
    assert_eq!(
        c.offset(&t, 0, Offset::Latest, Isolation::Committed)
            .unwrap(),
        Some(open_at)
    );
    let held = c.read(&t, 0, 0, usize::MAX, Isolation::Committed).unwrap();
    assert_eq!(
        held.len(),
        committed.len(),
        "nothing at or past the open transaction"
    );
    let all = c
        .read(&t, 0, 0, usize::MAX, Isolation::Uncommitted)
        .unwrap();
    assert_eq!(all.len(), 14 + 3 + 2);

    tx.end(true).unwrap();
    settled();
    let after = c.read(&t, 0, 0, usize::MAX, Isolation::Committed).unwrap();
    assert_eq!(
        ids(&after)[committed.len()..],
        [401, 402, 403, 501, 502],
        "once committed, the transaction shows where it was written"
    );
}

#[test]
fn groups_are_listed_and_their_places_read() {
    let Some(c) = client() else { return };
    let t = unique("groups");
    let g = unique("group");
    c.create_topic(&t, 3, &[]).unwrap();
    for p in 0..3 {
        let r: Vec<NewRecord> = (0..20).map(rec).collect();
        c.produce(&t, p, &r, Compression::None).unwrap();
    }
    c.commit(&g, &t, &[(0, 5), (2, 17)]).unwrap();

    let groups = c.groups().unwrap();
    assert!(groups.iter().any(|x| x.id == g), "{groups:?}");
    let places = c.committed(&g, &t, &[0, 1, 2]).unwrap();
    assert_eq!(places, BTreeMap::from([(0, 5), (2, 17)]));
    assert!(c.committed(&unique("nobody"), &t, &[0]).unwrap().is_empty());
}

#[test]
fn a_topics_own_settings_are_told_from_the_defaults() {
    let Some(c) = client() else { return };
    let t = unique("settings");
    c.create_topic(
        &t,
        2,
        &[("cleanup.policy", "compact"), ("retention.ms", "12345678")],
    )
    .unwrap();
    let configs = c.topic_config(&t).unwrap().unwrap();
    let get = |n: &str| configs.iter().find(|e| e.name == n).unwrap().clone();
    assert_eq!(get("cleanup.policy").value.as_deref(), Some("compact"));
    assert_eq!(get("cleanup.policy").source, ConfigSource::Topic);
    assert_eq!(get("retention.ms").value.as_deref(), Some("12345678"));
    assert_eq!(get("retention.ms").source, ConfigSource::Topic);
    assert_ne!(get("segment.bytes").source, ConfigSource::Topic);
    assert_eq!(c.partitions(&t).unwrap(), Some(vec![0, 1]));
}

#[test]
fn a_look_for_the_newest_or_the_first_record_reads_nothing_past_its_end() {
    let Some(c) = client() else { return };
    let t = unique("bounded");
    c.create_topic(&t, 1, &[]).unwrap();
    let stable = |c: &Client| {
        c.offset(&t, 0, Offset::Latest, Isolation::Committed)
            .unwrap()
            .unwrap()
    };
    let wait_for = |c: &Client, want: i64| {
        for _ in 0..250 {
            if stable(c) == want {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        assert_eq!(stable(c), want);
    };
    // Ten records and a committed transaction of three: the end sampled is past its marker.
    c.produce(
        &t,
        0,
        &(0..10).map(rec).collect::<Vec<_>>(),
        Compression::None,
    )
    .unwrap();
    let mut tx = c.transactional(&unique("tx")).unwrap();
    tx.send(&t, 0, &(10..13).map(rec).collect::<Vec<_>>())
        .unwrap();
    tx.end(true).unwrap();
    wait_for(&c, 14);
    let end = 14;
    // An end past where the partition ends, as after it was cut back: the newest it holds.
    let got = c
        .newest_before(&t, 0, end + 100, Isolation::Committed)
        .unwrap()
        .unwrap();
    assert_eq!(got.offset, 12);
    // Then, past that end, an aborted transaction longer than the lookback: what a look that
    // ran on past its end would read through.
    let tail = shapeshift_kafka::NEWEST_LOOKBACK + 3_232;
    let mut tx = c.transactional(&unique("tx")).unwrap();
    let mut sent = 0;
    while sent < tail {
        let n = (tail - sent).min(4_000);
        tx.send(
            &t,
            0,
            // Stamped near the others: Kafka 4 refuses a time more than an hour ahead.
            &(0..n)
                .map(|i| rec(100 + (sent + i) % 1_000))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        sent += n;
    }
    tx.end(false).unwrap();
    wait_for(&c, end + tail + 1);

    let before = c.fetches();
    let got = c
        .newest_before(&t, 0, end, Isolation::Committed)
        .unwrap()
        .unwrap();
    assert_eq!(got.offset, 12, "the committed transaction's last record");
    let cost = c.fetches() - before;
    assert!(cost <= 4, "the newest before {end} took {cost} fetches");

    // An end just past the partition's: the lookback from it holds only the aborted tail, so
    // none is found, rather than a look on down to the records below the tail.
    let held = stable(&c);
    let before = c.fetches();
    assert!(c
        .newest_before(&t, 0, held + 3, Isolation::Committed)
        .unwrap()
        .is_none());
    let cost = c.fetches() - before;
    assert!(cost <= 16, "a look past the end took {cost} fetches");

    // The first record of the marker's offset alone: none, and nothing past it read.
    let before = c.fetches();
    assert!(c
        .first_before(&t, 0, 13, end, Isolation::Committed)
        .unwrap()
        .is_none());
    assert!(c.fetches() - before <= 2);
    // From the start: the first record.
    let got = c
        .first_before(&t, 0, 0, end, Isolation::Committed)
        .unwrap()
        .unwrap();
    assert_eq!(got.offset, 0);
    // From inside a batch (the ten records went as one): the record at that offset, not the
    // batch's first.
    let got = c
        .first_before(&t, 0, 5, end, Isolation::Committed)
        .unwrap()
        .unwrap();
    assert_eq!(got.offset, 5);
    // And the newest below an offset inside it.
    let got = c
        .newest_before(&t, 0, 7, Isolation::Committed)
        .unwrap()
        .unwrap();
    assert_eq!(got.offset, 6);
}

#[test]
fn the_newest_record_is_found_past_an_aborted_transaction_and_its_marker() {
    let Some(c) = client() else { return };
    let t = unique("newest");
    c.create_topic(&t, 1, &[]).unwrap();
    let end = |c: &Client| {
        c.offset(&t, 0, Offset::Latest, Isolation::Committed)
            .unwrap()
            .unwrap()
    };
    // An empty partition holds none.
    assert!(c
        .newest_before(&t, 0, end(&c), Isolation::Committed)
        .unwrap()
        .is_none());
    let rs: Vec<NewRecord> = (1..=4).map(rec).collect();
    c.produce(&t, 0, &rs, Compression::None).unwrap();
    let got = c
        .newest_before(&t, 0, end(&c), Isolation::Committed)
        .unwrap()
        .unwrap();
    same(&got, &rs[3], 3);
    // Twenty aborted records and their marker after it: a lookback past more than one step.
    let mut tx = c.transactional(&unique("tx")).unwrap();
    tx.send(&t, 0, &(100..120).map(rec).collect::<Vec<_>>())
        .unwrap();
    tx.end(false).unwrap();
    for _ in 0..100 {
        if end(&c) == 25 {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert_eq!(end(&c), 25, "four records, twenty aborted, a marker");
    let got = c
        .newest_before(&t, 0, 25, Isolation::Committed)
        .unwrap()
        .unwrap();
    same(&got, &rs[3], 3);
    // Below an offset: the newest before it.
    let got = c
        .newest_before(&t, 0, 2, Isolation::Committed)
        .unwrap()
        .unwrap();
    same(&got, &rs[1], 1);
}

/// A broker's TLS and SASL listeners, named by `SS_KAFKA_TLS_BROKERS` (TLS),
/// `SS_KAFKA_SASL_TLS_BROKERS` (SASL over TLS) and `SS_KAFKA_SASL_BROKERS` (SASL without TLS),
/// with the CA that signed its certificate in `SS_KAFKA_CA` and a user that has `PLAIN`,
/// `SCRAM-SHA-256` and `SCRAM-SHA-512` credentials in `SS_KAFKA_SASL_USER` and
/// `SS_KAFKA_SASL_PASSWORD`. Skipped unless `SS_KAFKA_CA` is set.
struct Secure {
    tls: String,
    sasl_tls: String,
    sasl: String,
    ca: Vec<u8>,
    user: String,
    password: String,
}

fn secure() -> Option<Secure> {
    let ca = std::env::var("SS_KAFKA_CA").ok()?;
    let var = |n: &str| std::env::var(n).unwrap_or_else(|_| panic!("{n} is not set"));
    Some(Secure {
        tls: var("SS_KAFKA_TLS_BROKERS"),
        sasl_tls: var("SS_KAFKA_SASL_TLS_BROKERS"),
        sasl: var("SS_KAFKA_SASL_BROKERS"),
        ca: std::fs::read(ca).unwrap(),
        user: var("SS_KAFKA_SASL_USER"),
        password: var("SS_KAFKA_SASL_PASSWORD"),
    })
}

fn secured(brokers: &str, tls: Option<&[u8]>, sasl: Option<shapeshift_kafka::Sasl>) -> Config {
    let mut c = Config::new(brokers.split(',').map(str::to_string));
    c.timeout = std::time::Duration::from_secs(5);
    c.retries = 0;
    c.tls = tls.map(|ca| shapeshift_kafka::Tls::new(Some(ca)).unwrap());
    c.sasl = sasl;
    c
}

#[test]
fn a_broker_is_read_under_tls_and_one_whose_certificate_is_anothers_is_refused() {
    let Some(s) = secure() else { return };
    let c = Client::connect(secured(&s.tls, Some(&s.ca), None)).unwrap();
    let t = unique("tls");
    c.create_topic(&t, 1, &[]).unwrap();
    let rs: Vec<NewRecord> = (0..20).map(rec).collect();
    c.produce(&t, 0, &rs, Compression::Gzip).unwrap();
    let got = c.read(&t, 0, 0, 100, Isolation::Committed).unwrap();
    assert_eq!(got.len(), 20);
    same(&got[19], &rs[19], 19);
    // The same cluster as the plaintext listener says it is.
    if let Some(plain) = client() {
        assert_eq!(c.cluster_id(), plain.cluster_id());
    }
    // By name: the certificate names `localhost` as well as the address.
    let by_name = s.tls.replace("127.0.0.1", "localhost");
    assert!(Client::connect(secured(&by_name, Some(&s.ca), None)).is_ok());
    // A certificate no trusted CA signed: refused, saying why.
    let other = std::fs::read(std::env::var("SS_KAFKA_OTHER_CA").unwrap()).unwrap();
    match Client::connect(secured(&s.tls, Some(&other), None)) {
        Err(e) => assert!(e.to_string().contains("certificate"), "{e}"),
        Ok(_) => panic!("a certificate another CA signed was trusted"),
    }
    // TLS to a plaintext listener fails within the deadline, and does not hang.
    if let Ok(plain) = std::env::var("SS_KAFKA_BROKERS") {
        let started = std::time::Instant::now();
        assert!(Client::connect(secured(&plain, Some(&s.ca), None)).is_err());
        assert!(started.elapsed() < std::time::Duration::from_secs(12));
    }
}

#[test]
fn sasl_plain_and_both_scrams_authenticate_and_a_wrong_password_is_refused_unsaid() {
    use shapeshift_kafka::{Mechanism, Sasl};
    let Some(s) = secure() else { return };
    let sasl = |m: Mechanism, password: &str| Sasl {
        mechanism: m,
        username: s.user.clone(),
        password: password.to_string(),
    };
    for m in [
        Mechanism::Plain,
        Mechanism::ScramSha256,
        Mechanism::ScramSha512,
    ] {
        let c = Client::connect(secured(
            &s.sasl_tls,
            Some(&s.ca),
            Some(sasl(m, &s.password)),
        ))
        .unwrap_or_else(|e| panic!("{}: {e}", m.name()));
        assert!(c.cluster_id().is_some(), "{}", m.name());
        // Every connection authenticates: the leader's too.
        let t = unique("sasl");
        c.create_topic(&t, 1, &[]).unwrap();
        c.produce(&t, 0, &[rec(1)], Compression::None).unwrap();
        assert_eq!(c.read(&t, 0, 0, 10, Isolation::Committed).unwrap().len(), 1);
    }
    // SCRAM without TLS: the password never crosses, so the client allows it (refusing a
    // plaintext listener is the caller's to decide).
    let c = Client::connect(secured(
        &s.sasl,
        None,
        Some(sasl(Mechanism::ScramSha256, &s.password)),
    ));
    assert!(c.is_ok(), "{:?}", c.err());
    for m in [Mechanism::Plain, Mechanism::ScramSha512] {
        let wrong = "not-the-password-4c1d";
        match Client::connect(secured(&s.sasl_tls, Some(&s.ca), Some(sasl(m, wrong)))) {
            Err(e @ Error::Kafka { code: 58, .. }) => {
                assert!(!e.to_string().contains(wrong), "{e}");
            }
            Err(e) => panic!("{}: {e}", m.name()),
            Ok(_) => panic!("{}: a wrong password was let in", m.name()),
        }
    }
}
