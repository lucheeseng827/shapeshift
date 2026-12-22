//! The Kafka source against a real broker. Skipped unless `SS_KAFKA_BROKERS` names one; a
//! failure, not a skip, where `SS_LIVE_REQUIRED` says it is there. Each test makes topics of
//! its own.

use std::collections::BTreeSet;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};
use shapeshift_core::{Bounds, KafkaSourceSpec, KafkaStart, Position, Source};
use shapeshift_kafka::{Client, Compression, Config, Isolation, NewRecord, Offset};
use shapeshift_source_kafka::KafkaSource;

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

fn unique(name: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("src-{name}-{}-{nanos}", std::process::id())
}

fn row(id: i64) -> NewRecord {
    NewRecord {
        timestamp_ms: base() + id,
        key: Some(format!("k{id}").into_bytes()),
        value: Some(json!({"id": id, "status": "paid"}).to_string().into_bytes()),
        headers: Vec::new(),
    }
}

fn put(c: &Client, topic: &str, p: i32, ids: std::ops::Range<i64>) {
    let rs: Vec<NewRecord> = ids.map(row).collect();
    c.produce(topic, p, &rs, Compression::None).unwrap();
}

struct Setup {
    client: Client,
    spec: KafkaSourceSpec,
}

fn setup(name: &str, partitions: i32) -> Option<Setup> {
    let b = brokers()?;
    let client = Client::connect(Config::new(b.split(',').map(str::to_string))).unwrap();
    let topic = unique(name);
    client.create_topic(&topic, partitions, &[]).unwrap();
    let spec = KafkaSourceSpec {
        brokers: b.split(',').map(str::to_string).collect(),
        topic,
        start: KafkaStart::Earliest,
        ..KafkaSourceSpec::default()
    };
    Some(Setup { client, spec })
}

/// One run: the rows, and the position and progress it would commit.
fn run(
    spec: &KafkaSourceSpec,
    from: Option<Position>,
    bounds: Bounds,
) -> (Vec<Value>, Position, shapeshift_core::Progress) {
    let mut s = KafkaSource::new(spec).unwrap();
    let rows: Vec<Value> = s.open(from, bounds).unwrap().map(|r| r.unwrap()).collect();
    let (position, progress) = s.outcome().expect("drained");
    (
        rows,
        position.expect("a drain always records where it reached"),
        progress,
    )
}

fn ids(rows: &[Value]) -> Vec<i64> {
    rows.iter().map(|r| r["id"].as_i64().unwrap()).collect()
}

#[test]
fn a_topic_is_drained_to_where_it_stood_and_the_next_run_reads_only_what_came_after() {
    let Some(Setup { client: c, spec }) = setup("drain", 2) else {
        return;
    };
    let t = spec.topic.clone();
    put(&c, &t, 0, 0..30);
    // A tombstone: no row, counted.
    c.produce(
        &t,
        0,
        &[NewRecord {
            value: None,
            ..row(-1)
        }],
        Compression::None,
    )
    .unwrap();
    put(&c, &t, 1, 100..120);
    // An aborted transaction: never lands.
    let mut tx = c.transactional(&unique("tx")).unwrap();
    tx.send(&t, 1, &(900..905).map(row).collect::<Vec<_>>())
        .unwrap();
    tx.end(false).unwrap();
    std::thread::sleep(Duration::from_millis(200));

    let (rows, position, progress) = run(&spec, None, Bounds::default());
    let mut got = ids(&rows);
    got.sort_unstable();
    let want: Vec<i64> = (0..30).chain(100..120).collect();
    assert_eq!(got, want);
    assert_eq!(
        (progress.new, progress.skipped, progress.bounded),
        (50, 1, false)
    );
    // Past the tombstone; past the aborted transaction and its marker. Partition 1 took the
    // last turn, so the next run begins with partition 0.
    assert_eq!(
        position.to_json(),
        json!({"at": {"offsets": {"0": 31, "1": 26}, "turn": 0}})
    );

    put(&c, &t, 1, 120..130);
    let (rows, position, progress) = run(&spec, Some(position), Bounds::default());
    assert_eq!(ids(&rows), (120..130).collect::<Vec<_>>());
    assert_eq!(progress.new, 10);
    assert_eq!(
        position.to_json(),
        json!({"at": {"offsets": {"0": 31, "1": 36}, "turn": 0}})
    );

    let (rows, again, _) = run(&spec, Some(position.clone()), Bounds::default());
    assert!(rows.is_empty());
    assert_eq!(again, position, "nothing new: the same position");
}

#[test]
fn a_bounded_run_moves_every_partition_on_and_the_next_goes_on_from_there() {
    let Some(Setup { client: c, spec }) = setup("bounded", 3) else {
        return;
    };
    for p in 0..3 {
        put(
            &c,
            &spec.topic,
            p,
            (p as i64 * 1_000)..(p as i64 * 1_000 + 600),
        );
    }
    let bounds = Bounds {
        max_records: Some(1_000),
        ..Bounds::default()
    };
    let (first, position, progress) = run(&spec, None, bounds);
    assert_eq!((first.len(), progress.bounded), (1_000, true));
    let at = position.to_json()["at"]["offsets"].clone();
    // 333 records each, and the bound's last one to partition 0: partition 1 goes next.
    assert_eq!(position.to_json()["at"]["turn"], 1, "{position:?}");
    for p in ["0", "1", "2"] {
        let o = at[p].as_i64().unwrap();
        assert!((300..600).contains(&o), "partition {p} reached {o}: {at}");
    }
    let (rest, end, progress) = run(&spec, Some(position), Bounds::default());
    assert_eq!((rest.len(), progress.bounded), (800, false));
    assert_eq!(
        end.to_json()["at"]["offsets"],
        json!({"0": 600, "1": 600, "2": 600})
    );
    let all: BTreeSet<i64> = ids(&first).into_iter().chain(ids(&rest)).collect();
    assert_eq!(all.len(), 1_800, "every record once, across the two runs");
}

#[test]
fn a_bound_below_one_record_a_partition_leaves_none_waiting_while_another_keeps_receiving() {
    let Some(Setup { client: c, spec }) = setup("starve", 3) else {
        return;
    };
    let t = spec.topic.clone();
    put(&c, &t, 0, 0..10);
    put(&c, &t, 1, 1_000..1_001);
    put(&c, &t, 2, 2_000..2_001);
    let bounds = Bounds {
        max_records: Some(1),
        ..Bounds::default()
    };
    let mut position = None;
    let mut read = BTreeSet::new();
    let mut next = 10;
    // Three partitions with records and a bound of one: the turn reaches each within three
    // runs, whatever partition 0 receives.
    for _ in 0..3 {
        let (rows, at, progress) = run(&spec, position.take(), bounds.clone());
        assert_eq!(rows.len(), 1, "a bound of one reads one");
        assert!(progress.bounded);
        read.extend(ids(&rows));
        position = Some(at);
        if read.contains(&1_000) && read.contains(&2_000) {
            return;
        }
        // Partition 0 receives more than a run reads, and so stays the furthest behind.
        put(&c, &t, 0, next..next + 2);
        next += 2;
    }
    panic!("three runs read {read:?}: a partition waited past its turn");
}

#[test]
fn a_value_that_is_not_a_json_object_fails_the_run_saying_where() {
    let Some(Setup { client: c, spec }) = setup("notjson", 1) else {
        return;
    };
    put(&c, &spec.topic, 0, 0..3);
    c.produce(
        &spec.topic,
        0,
        &[NewRecord {
            value: Some(b"[1,2]".to_vec()),
            ..row(3)
        }],
        Compression::None,
    )
    .unwrap();
    let mut s = KafkaSource::new(&spec).unwrap();
    let results: Vec<_> = s.open(None, Bounds::default()).unwrap().collect();
    let err = results
        .into_iter()
        .find_map(|r| r.err())
        .expect("a failure")
        .to_string();
    assert!(
        err.contains("/0 at offset 3") && err.contains("not a JSON object"),
        "{err}"
    );
}

#[test]
fn offsets_retention_let_go_of_before_the_table_read_them_fail_the_run() {
    let Some(Setup { client: c, spec }) = setup("hole", 1) else {
        return;
    };
    put(&c, &spec.topic, 0, 0..10);
    let (_, position, _) = run(&spec, None, Bounds::default());
    put(&c, &spec.topic, 0, 10..20);
    c.delete_records(&spec.topic, 0, 15).unwrap();
    let mut s = KafkaSource::new(&spec).unwrap();
    let err = s
        .open(Some(position), Bounds::default())
        .err()
        .expect("refused")
        .to_string();
    assert!(
        err.contains("read up to offset 10") && err.contains("let 5 offset(s) go"),
        "{err}"
    );
}

#[test]
fn a_table_that_starts_at_the_latest_reads_only_what_comes_after_its_first_run() {
    let Some(Setup {
        client: c,
        mut spec,
    }) = setup("latest", 1)
    else {
        return;
    };
    spec.start = KafkaStart::Latest;
    put(&c, &spec.topic, 0, 0..10);
    let (rows, position, _) = run(&spec, None, Bounds::default());
    assert!(rows.is_empty());
    // Nothing read, no turn taken: none recorded.
    assert_eq!(position.to_json(), json!({"at": {"offsets": {"0": 10}}}));
    put(&c, &spec.topic, 0, 10..15);
    let (rows, _, _) = run(&spec, Some(position), Bounds::default());
    assert_eq!(ids(&rows), (10..15).collect::<Vec<_>>());
}

#[test]
fn the_source_names_its_topic_and_its_cluster() {
    let Some(Setup { spec, .. }) = setup("identity", 1) else {
        return;
    };
    let s = KafkaSource::new(&spec).unwrap();
    assert_eq!(s.kind(), "kafka");
    let id = s.identity();
    assert!(
        id.starts_with(&format!("topic {} in cluster ", spec.topic)) && !id.ends_with("unnamed"),
        "{id}"
    );
    let max_pages = Bounds {
        max_pages: Some(1),
        ..Bounds::default()
    };
    let mut s = s;
    assert!(s
        .open(None, max_pages)
        .err()
        .unwrap()
        .to_string()
        .contains("no pages"));
}

#[test]
fn offsets_let_go_of_while_a_run_reads_them_fail_it_and_nothing_is_committed() {
    let Some(Setup { client: c, spec }) = setup("midrun", 1) else {
        return;
    };
    put(&c, &spec.topic, 0, 0..2_000);
    let mut s = KafkaSource::new(&spec).unwrap();
    let mut rows = s.open(None, Bounds::default()).unwrap();
    // The first turn has read; retention then lets go of offsets the run has not reached.
    rows.next().unwrap().unwrap();
    c.delete_records(&spec.topic, 0, 1_500).unwrap();
    let err = rows.find_map(|r| r.err()).expect("a failure").to_string();
    assert!(err.contains("while this run read them"), "{err}");
    assert!(
        s.outcome().is_none(),
        "a failed run has no position to commit"
    );
}

#[test]
fn a_recorded_offset_past_the_partitions_end_fails_the_run() {
    // As a topic made again under its name looks to a table that read the old one.
    let Some(Setup { client: c, spec }) = setup("remade", 1) else {
        return;
    };
    put(&c, &spec.topic, 0, 0..5);
    let past = Position::At(json!({"0": 40}));
    let mut s = KafkaSource::new(&spec).unwrap();
    let err = s
        .open(Some(past), Bounds::default())
        .err()
        .expect("refused")
        .to_string();
    assert!(
        err.contains("read up to offset 40") && err.contains("ends at 5"),
        "{err}"
    );
}

/// A run that keeps its source, for what the source says after it.
fn run_keeping(
    spec: &KafkaSourceSpec,
    from: Option<Position>,
    bounds: Bounds,
) -> (KafkaSource, Vec<Value>, Position) {
    let mut s = KafkaSource::new(spec).unwrap();
    let rows: Vec<Value> = s.open(from, bounds).unwrap().map(|r| r.unwrap()).collect();
    let (position, _) = s.outcome().expect("drained");
    (s, rows, position.unwrap())
}

#[test]
fn a_drained_topic_has_nothing_waiting_and_says_its_newest_record_and_retention() {
    let Some(b) = brokers() else { return };
    let c = Client::connect(Config::new(b.split(',').map(str::to_string))).unwrap();
    let topic = unique("head");
    // The records are stamped an hour back (`base`): a day's retention keeps them while this
    // looks, where an hour's would let a retention check delete them mid-test.
    c.create_topic(&topic, 2, &[("retention.ms", "86400000")])
        .unwrap();
    let spec = KafkaSourceSpec {
        brokers: b.split(',').map(str::to_string).collect(),
        topic: topic.clone(),
        start: KafkaStart::Earliest,
        ..KafkaSourceSpec::default()
    };
    put(&c, &topic, 0, 0..10);
    put(&c, &topic, 1, 20..25);
    let (s, rows, position) = run_keeping(&spec, None, Bounds::default());
    assert_eq!(rows.len(), 15);
    let head = s.head().unwrap().expect("a topic is a feed");
    assert_eq!(
        head.position.to_json()["at"]["offsets"],
        position.to_json()["at"]["offsets"],
        "nothing came since: the head is where the run is"
    );
    assert_eq!((head.waiting, head.oldest_waiting_ms), (0, None));
    // The newest of either partition: id 24 in partition 1.
    assert_eq!(head.newest_ms, Some(base() + 24));
    assert_eq!(head.retention_ms, Some(86_400_000));

    // Records that arrive after the run are what waits, the oldest of them first.
    put(&c, &topic, 0, 10..13);
    put(&c, &topic, 1, 25..27);
    let head = s.head().unwrap().unwrap();
    assert_eq!(
        head.position.to_json(),
        json!({"at": {"offsets": {"0": 13, "1": 7}}})
    );
    assert_eq!(head.waiting, 5);
    assert_eq!(head.oldest_waiting_ms, Some(base() + 10));
    assert_eq!(head.newest_ms, Some(base() + 26));
}

#[test]
fn a_bounded_run_leaves_records_waiting_and_their_age_is_the_oldest_unread() {
    let Some(Setup { client: c, spec }) = setup("head-bounded", 2) else {
        return;
    };
    put(&c, &spec.topic, 0, 0..50);
    put(&c, &spec.topic, 1, 100..150);
    let bounds = Bounds {
        max_records: Some(20),
        ..Bounds::default()
    };
    let (s, rows, position) = run_keeping(&spec, None, bounds);
    assert_eq!(rows.len(), 20);
    let head = s.head().unwrap().unwrap();
    assert_eq!(head.waiting, 80);
    // The oldest unread record of either partition: partition 0's first unread.
    let at0 = position.to_json()["at"]["offsets"]["0"].as_i64().unwrap();
    assert_eq!(head.oldest_waiting_ms, Some(base() + at0));
    // A topic created with no retention of its own: the broker's default, seven days.
    assert_eq!(head.retention_ms, Some(7 * 86_400_000));
}

#[test]
fn a_partition_whose_newest_is_past_the_lookback_leaves_the_topics_newest_unknown() {
    let Some(Setup { client: c, spec }) = setup("head-lookback", 2) else {
        return;
    };
    let topic = &spec.topic;
    // Partition 0: three records. Partition 1: one record, then an aborted transaction longer
    // than the lookback, so its newest record cannot be found.
    put(&c, topic, 0, 0..3);
    put(&c, topic, 1, 100..101);
    let aborted = shapeshift_kafka::NEWEST_LOOKBACK + 200;
    let mut tx = c.transactional(&unique("tx")).unwrap();
    let mut sent = 0i64;
    while sent < aborted {
        let n = (aborted - sent).min(4_000);
        tx.send(
            topic,
            1,
            &(0..n).map(|i| row(10_000 + sent + i)).collect::<Vec<_>>(),
        )
        .unwrap();
        sent += n;
    }
    tx.end(false).unwrap();
    let want = 1 + aborted + 1; // the record, the aborted ones, the marker
    for _ in 0..200 {
        let end = c
            .offset(topic, 1, Offset::Latest, Isolation::Committed)
            .unwrap();
        if end == Some(want) {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let (s, rows, _) = run_keeping(&spec, None, Bounds::default());
    assert_eq!(rows.len(), 4);
    let head = s.head().unwrap().unwrap();
    assert_eq!(head.waiting, 0);
    assert_eq!(
        head.newest_ms, None,
        "partition 0's newest is not the topic's while partition 1's is not known"
    );
}

#[test]
fn a_compacted_topic_has_no_retention_by_time_and_an_aborted_tail_is_no_newest_record() {
    let Some(b) = brokers() else { return };
    let c = Client::connect(Config::new(b.split(',').map(str::to_string))).unwrap();
    let topic = unique("head-compact");
    c.create_topic(&topic, 1, &[("cleanup.policy", "compact")])
        .unwrap();
    let spec = KafkaSourceSpec {
        brokers: b.split(',').map(str::to_string).collect(),
        topic: topic.clone(),
        start: KafkaStart::Earliest,
        ..KafkaSourceSpec::default()
    };
    put(&c, &topic, 0, 0..3);
    let mut tx = c.transactional(&unique("tx")).unwrap();
    tx.send(&topic, 0, &(900..905).map(row).collect::<Vec<_>>())
        .unwrap();
    tx.end(false).unwrap();
    // The marker is written after EndTxn answers: wait for the end to pass it.
    for _ in 0..100 {
        let end = c
            .offset(&topic, 0, Offset::Latest, Isolation::Committed)
            .unwrap();
        if end == Some(9) {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let (s, rows, _) = run_keeping(&spec, None, Bounds::default());
    assert_eq!(rows.len(), 3);
    let head = s.head().unwrap().unwrap();
    assert_eq!(
        head.position.to_json(),
        json!({"at": {"offsets": {"0": 9}}})
    );
    assert_eq!(
        head.waiting, 0,
        "the run went past the aborted records and their marker"
    );
    assert_eq!(
        head.newest_ms,
        Some(base() + 2),
        "an aborted record is no newest record"
    );
    assert_eq!(
        head.retention_ms, None,
        "compacted only: no time lets a record go"
    );
}

#[test]
fn a_position_written_before_turns_reads_and_a_run_that_moves_nothing_keeps_it_as_written() {
    let Some(Setup { client: c, spec }) = setup("old-position", 2) else {
        return;
    };
    put(&c, &spec.topic, 0, 0..4);
    put(&c, &spec.topic, 1, 10..13);
    // As the first Kafka source wrote it: the offsets alone.
    let old = Position::from_json(&json!({"at": {"0": 4, "1": 3}})).unwrap();
    let (rows, position, _) = run(&spec, Some(old.clone()), Bounds::default());
    assert!(rows.is_empty());
    assert_eq!(
        position, old,
        "nothing moved: the position is handed back as written"
    );
    // Something new: read from those offsets, and written as offsets with a turn.
    put(&c, &spec.topic, 1, 13..15);
    let (rows, position, _) = run(&spec, Some(old), Bounds::default());
    assert_eq!(ids(&rows), vec![13, 14]);
    assert_eq!(
        position.to_json(),
        json!({"at": {"offsets": {"0": 4, "1": 5}, "turn": 0}})
    );
}

#[test]
fn each_record_can_carry_its_partition_offset_key_and_time_as_fields() {
    let Some(Setup {
        client: c,
        mut spec,
    }) = setup("metadata", 2)
    else {
        return;
    };
    put(&c, &spec.topic, 1, 0..3);
    // A JSON key, as Debezium writes one, and a null key.
    c.produce(
        &spec.topic,
        0,
        &[
            NewRecord {
                key: Some(br#"{"id": 7}"#.to_vec()),
                ..row(7)
            },
            NewRecord {
                key: None,
                ..row(8)
            },
        ],
        Compression::None,
    )
    .unwrap();
    spec.metadata = Some(shapeshift_core::KafkaMetadata {
        partition: Some("kafka_partition".into()),
        offset: Some("kafka_offset".into()),
        key: Some("kafka_key".into()),
        timestamp: Some("kafka_ts".into()),
    });
    let (mut rows, _, _) = run(&spec, None, Bounds::default());
    rows.sort_by_key(|r| r["id"].as_i64());
    let got: Vec<Value> = rows
        .iter()
        .map(|r| {
            json!([
                r["id"],
                r["kafka_partition"],
                r["kafka_offset"],
                r["kafka_key"],
                r["kafka_ts"]
            ])
        })
        .collect();
    let at = |id: i64| json!(base() + id);
    assert_eq!(
        got,
        vec![
            json!([0, 1, 0, "k0", at(0)]),
            json!([1, 1, 1, "k1", at(1)]),
            json!([2, 1, 2, "k2", at(2)]),
            json!([7, 0, 0, {"id": 7}, at(7)]),
            json!([8, 0, 1, null, at(8)]),
        ]
    );
    // The record's own fields are kept as they are.
    assert!(rows.iter().all(|r| r["status"] == "paid"));
}

#[test]
fn a_feed_ordered_by_its_offsets_refuses_partitions_its_table_did_not_record() {
    let Some(Setup { client: c, spec }) = setup("arrival", 2) else {
        return;
    };
    put(&c, &spec.topic, 0, 0..3);
    put(&c, &spec.topic, 1, 10..12);
    // The table recorded one partition: the topic has been given another since.
    let recorded = Position::At(json!({"offsets": {"0": 3}}));
    let options = |ordered_by_offset| shapeshift_source_kafka::KafkaOptions {
        ordered_by_offset,
        ..Default::default()
    };
    let mut s = KafkaSource::with_options(&spec, options(true)).unwrap();
    let e = match s.open(Some(recorded.clone()), Bounds::default()) {
        Err(e) => e.to_string(),
        Ok(_) => panic!("a feed ordered by its offsets read a partition its table never had"),
    };
    assert!(
        e.contains("has partitions [0, 1], and this table recorded [0]")
            && e.contains("Re-key the topic"),
        "{e}"
    );
    // Not ordered by them: the new partition is read from its start, as before.
    let mut s = KafkaSource::with_options(&spec, options(false)).unwrap();
    let rows: Vec<Value> = s
        .open(Some(recorded.clone()), Bounds::default())
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(ids(&rows), vec![10, 11]);
    // With the partitions it recorded, the ordered feed reads on.
    let both = Position::At(json!({"offsets": {"0": 1, "1": 0}}));
    let mut s = KafkaSource::with_options(&spec, options(true)).unwrap();
    let mut got = ids(&s
        .open(Some(both), Bounds::default())
        .unwrap()
        .map(|r| r.unwrap())
        .collect::<Vec<_>>());
    got.sort_unstable();
    assert_eq!(got, vec![1, 2, 10, 11]);
}

#[test]
fn a_groups_lag_is_what_it_has_yet_to_read_and_how_old_the_oldest_of_it_is() {
    let Some(s) = setup("lag", 3) else { return };
    let topic = s.spec.topic.clone();
    put(&s.client, &topic, 0, 0..10);
    put(&s.client, &topic, 1, 10..15);
    // Partition 0: 6 behind (read up to offset 4). 1: level. 2: no offset committed.
    let group = unique("group");
    s.client.commit(&group, &topic, &[(0, 4), (1, 5)]).unwrap();
    let options = shapeshift_source_kafka::KafkaOptions::default;
    let l = shapeshift_source_kafka::group_lag(&s.spec, options(), &group).unwrap();
    assert_eq!(l.lag, 6, "{l:?}");
    let by: Vec<(i32, Option<i64>, i64, Option<u64>)> = l
        .partitions
        .iter()
        .map(|p| (p.partition, p.committed, p.end, p.lag))
        .collect();
    assert_eq!(
        by,
        [
            (0, Some(4), 10, Some(6)),
            (1, Some(5), 5, Some(0)),
            (2, None, 0, None)
        ]
    );
    assert_eq!(l.without_offset(), [2]);
    // The oldest record it has yet to read: offset 4 of partition 0.
    assert_eq!(l.oldest_unread_ms, Some(base() + 4));
    // Retention let go of what it never read: still 6 behind, the oldest it can still read is
    // offset 6, and the partition says so.
    s.client.delete_records(&topic, 0, 6).unwrap();
    let l = shapeshift_source_kafka::group_lag(&s.spec, options(), &group).unwrap();
    assert_eq!(l.lag, 6);
    assert!(l.partitions[0].behind_retention, "{l:?}");
    assert_eq!(l.oldest_unread_ms, Some(base() + 6));
    // A group with no offsets: nothing counted behind, every partition without one.
    let l = shapeshift_source_kafka::group_lag(&s.spec, options(), &unique("none")).unwrap();
    assert_eq!((l.lag, l.without_offset()), (0, vec![0, 1, 2]));
    assert!(l.no_offsets());
    // A topic that is not there is an error, not a group level with nothing.
    let mut gone = s.spec.clone();
    gone.topic = unique("gone");
    let e = shapeshift_source_kafka::group_lag(&gone, options(), &group).unwrap_err();
    assert!(e.to_string().contains("no topic"), "{e}");
}

#[test]
fn offsets_a_reader_keeps_itself_are_its_lag_as_a_group_s_would_be() {
    let Some(s) = setup("offsets-lag", 3) else {
        return;
    };
    let topic = s.spec.topic.clone();
    put(&s.client, &topic, 0, 0..10);
    put(&s.client, &topic, 1, 10..15);
    // As a Spark query's checkpoint keeps them: partition 0 read up to offset 4, partition 1
    // level, partition 2 not named (added since the query last planned).
    let at: std::collections::BTreeMap<i32, i64> = [(0, 4), (1, 5)].into_iter().collect();
    let options = shapeshift_source_kafka::KafkaOptions::default;
    let l = shapeshift_source_kafka::offsets_lag(&s.spec, options(), &at).unwrap();
    assert_eq!(l.lag, 6, "{l:?}");
    let by: Vec<(i32, Option<i64>, i64, Option<u64>)> = l
        .partitions
        .iter()
        .map(|p| (p.partition, p.committed, p.end, p.lag))
        .collect();
    assert_eq!(
        by,
        [
            (0, Some(4), 10, Some(6)),
            (1, Some(5), 5, Some(0)),
            (2, None, 0, None)
        ]
    );
    assert_eq!(l.oldest_unread_ms, Some(base() + 4));
    // Level everywhere it reads: nothing waiting.
    let level: std::collections::BTreeMap<i32, i64> = [(0, 10), (1, 5)].into_iter().collect();
    let l = shapeshift_source_kafka::offsets_lag(&s.spec, options(), &level).unwrap();
    assert_eq!(l.lag, 0);
    let mut gone = s.spec.clone();
    gone.topic = unique("gone");
    let e = shapeshift_source_kafka::offsets_lag(&gone, options(), &at).unwrap_err();
    assert!(e.to_string().contains("no topic"), "{e}");
}

/// A `format: raw` source on the topic `setup` made.
fn raw(spec: &KafkaSourceSpec) -> KafkaSourceSpec {
    KafkaSourceSpec {
        format: shapeshift_core::KafkaFormat::Raw,
        ..spec.clone()
    }
}

#[test]
fn a_raw_record_is_its_row_bytes_as_base64_a_tombstone_kept_and_its_headers_in_order() {
    let Some(Setup { client: c, spec }) = setup("raw", 1) else {
        return;
    };
    c.produce(
        &spec.topic,
        0,
        &[
            // A key and a value that are not UTF-8, and headers, one with a null value.
            NewRecord {
                timestamp_ms: base(),
                key: Some(vec![0x00, 0xff, 0x10]),
                value: Some(vec![0xc3, 0x28, 0x00]),
                headers: vec![
                    ("trace".into(), Some(b"abc".to_vec())),
                    ("empty".into(), None),
                    ("trace".into(), Some(Vec::new())),
                ],
            },
            // A tombstone: its key, and no value.
            NewRecord {
                timestamp_ms: base() + 1,
                key: Some(b"k".to_vec()),
                value: None,
                headers: Vec::new(),
            },
            // No key, an empty value.
            NewRecord {
                timestamp_ms: base() + 2,
                key: None,
                value: Some(Vec::new()),
                headers: Vec::new(),
            },
        ],
        Compression::None,
    )
    .unwrap();
    let (rows, position, progress) = run(&raw(&spec), None, Bounds::default());
    assert_eq!(
        rows,
        vec![
            json!({"partition": 0, "offset": 0, "timestamp_ms": base(), "key": "AP8Q",
                   "value": "wygA", "headers": [{"name": "trace", "value": "YWJj"},
                   {"name": "empty", "value": null}, {"name": "trace", "value": ""}]}),
            json!({"partition": 0, "offset": 1, "timestamp_ms": base() + 1, "key": "aw==",
                   "value": null, "headers": []}),
            json!({"partition": 0, "offset": 2, "timestamp_ms": base() + 2, "key": null,
                   "value": "", "headers": []}),
        ]
    );
    // A tombstone is a row, not one skipped.
    assert_eq!((progress.new, progress.skipped), (3, 0));
    assert!(progress.holes.is_empty());
    assert_eq!(progress.timestamp_types, ["CreateTime"]);
    assert_eq!(
        position.to_json(),
        json!({"at": {"offsets": {"0": 3}, "turn": 0}})
    );
}

#[test]
fn a_raw_copy_records_offsets_let_go_before_it_read_them_as_a_hole_and_goes_on() {
    let Some(Setup { client: c, spec }) = setup("rawhole", 2) else {
        return;
    };
    let spec = raw(&spec);
    put(&c, &spec.topic, 0, 0..10);
    put(&c, &spec.topic, 1, 0..4);
    let (_, position, _) = run(&spec, None, Bounds::default());
    put(&c, &spec.topic, 0, 10..20);
    c.delete_records(&spec.topic, 0, 15).unwrap();
    let (rows, position, progress) = run(&spec, Some(position), Bounds::default());
    let offsets: Vec<i64> = rows.iter().map(|r| r["offset"].as_i64().unwrap()).collect();
    assert_eq!(offsets, (15..20).collect::<Vec<_>>());
    assert_eq!(
        progress.holes,
        vec![shapeshift_core::Hole {
            partition: 0,
            from: 10,
            to: 15
        }]
    );
    assert_eq!(
        position.to_json()["at"]["offsets"],
        json!({"0": 20, "1": 4})
    );
    // Retention past the drain's end: the hole is the run's part of it, the rest the next's.
    put(&c, &spec.topic, 1, 4..10);
    let (_, position, _) = run(&spec, Some(position), Bounds::default());
    put(&c, &spec.topic, 1, 10..12);
    c.delete_records(&spec.topic, 1, 12).unwrap();
    let (rows, _, progress) = run(&spec, Some(position), Bounds::default());
    assert!(rows.is_empty());
    assert_eq!(
        progress.holes,
        vec![shapeshift_core::Hole {
            partition: 1,
            from: 10,
            to: 12
        }]
    );
}

#[test]
fn a_raw_copy_that_loses_offsets_while_it_reads_keeps_what_it_read_and_records_the_hole() {
    let Some(Setup { client: c, spec }) = setup("rawmidrun", 1) else {
        return;
    };
    let spec = raw(&spec);
    put(&c, &spec.topic, 0, 0..2_000);
    let mut s = KafkaSource::new(&spec).unwrap();
    let mut rows = s.open(None, Bounds::default()).unwrap();
    // The first turn has read; retention then lets go of offsets the run has not reached.
    let first = rows.next().unwrap().unwrap();
    c.delete_records(&spec.topic, 0, 1_500).unwrap();
    let mut offsets = vec![first["offset"].as_i64().unwrap()];
    offsets.extend(rows.map(|r| r.unwrap()["offset"].as_i64().unwrap()));
    let (position, progress) = s.outcome().expect("drained");
    assert_eq!(progress.holes.len(), 1, "{:?}", progress.holes);
    let h = &progress.holes[0];
    assert_eq!((h.partition, h.to), (0, 1_500));
    // Every offset is either read once or in the hole, in order.
    let expect: Vec<i64> = (0..h.from).chain(1_500..2_000).collect();
    assert_eq!(offsets, expect);
    assert_eq!(
        position.unwrap().to_json()["at"]["offsets"],
        json!({"0": 2_000})
    );
}

#[test]
fn bounded_raw_runs_land_every_record_once_tombstones_included() {
    let Some(Setup { client: c, spec }) = setup("rawbounded", 3) else {
        return;
    };
    let spec = raw(&spec);
    for p in 0..3 {
        put(&c, &spec.topic, p, 0..7);
        c.produce(
            &spec.topic,
            p,
            &[NewRecord {
                value: None,
                ..row(99)
            }],
            Compression::None,
        )
        .unwrap();
    }
    let bound = Bounds {
        max_records: Some(4),
        ..Bounds::default()
    };
    let (mut seen, mut at) = (Vec::new(), None);
    for _ in 0..50 {
        let (rows, position, progress) = run(&spec, at.clone(), bound.clone());
        seen.extend(rows.iter().map(|r| {
            (
                r["partition"].as_i64().unwrap(),
                r["offset"].as_i64().unwrap(),
            )
        }));
        at = Some(position);
        if progress.new == 0 {
            break;
        }
    }
    seen.sort_unstable();
    let want: Vec<(i64, i64)> = (0..3).flat_map(|p| (0..8).map(move |o| (p, o))).collect();
    assert_eq!(seen, want, "each record once");
}
