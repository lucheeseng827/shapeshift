//! The seam's contract on the two sides that need no broker: a log in memory and dumps on
//! disk hold the same records, and each keeps every clause. Then a log made wrong on purpose,
//! one way at a time, to show each clause is checked.
//!
//! The same clauses run on a broker in `tests/kafka.rs`.

use std::collections::BTreeMap;
use std::path::PathBuf;

use shapeshift_transition::contract::{check, Expected};
use shapeshift_transition::filelog::format_record;
use shapeshift_transition::{Bounds, FileLog, Log, MemLog, Record, Result, TopicPartition};

fn rec(offset: i64) -> Record {
    Record {
        offset,
        timestamp_ms: 1_700_000_000_000 + offset * 10,
        key: (offset % 11 != 0).then(|| format!("order-{offset}").into_bytes()),
        value: (offset % 17 != 0).then(|| format!("{{\"id\":{offset}}}").into_bytes()),
        headers: if offset % 3 == 0 {
            vec![
                ("trace".into(), Some(format!("t{offset}").into_bytes())),
                ("null".into(), None),
            ]
        } else {
            Vec::new()
        },
    }
}

/// Partition 0 starts at 10 (retention moved it) and has a gap at 25 and 26 (compaction, or
/// a transaction's marker); partition 1 is whole.
fn expected() -> Expected {
    let p0: Vec<Record> = (10..61).filter(|o| *o != 25 && *o != 26).map(rec).collect();
    let p1: Vec<Record> = (0..30).map(rec).collect();
    Expected {
        topic: "orders".into(),
        partitions: vec![
            (0, Bounds { start: 10, end: 61 }, p0),
            (1, Bounds { start: 0, end: 30 }, p1),
        ],
        committed: vec![
            ("billing".into(), 0, 40),
            ("billing".into(), 1, 30),
            ("audit".into(), 0, 12),
        ],
        settings: vec![
            ("cleanup.policy".into(), "delete".into()),
            ("retention.ms".into(), "1000".into()),
        ],
    }
}

fn in_memory(e: &Expected) -> MemLog {
    let log = MemLog::new("mem");
    for (p, _, records) in &e.partitions {
        let tp = TopicPartition::new(e.topic.clone(), *p);
        for r in records {
            log.push(&tp, r.clone());
        }
    }
    for (g, p, o) in &e.committed {
        log.commit(g, &TopicPartition::new(e.topic.clone(), *p), *o);
    }
    for (k, v) in &e.settings {
        log.set(&e.topic, k, v);
    }
    log
}

fn on_disk(e: &Expected) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("shapeshift-contract-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let topic = dir.join("topics").join(&e.topic);
    std::fs::create_dir_all(&topic).unwrap();
    for (p, _, records) in &e.partitions {
        let lines: Vec<String> = records.iter().map(format_record).collect();
        std::fs::write(topic.join(format!("{p}.jsonl")), lines.join("\n") + "\n").unwrap();
    }
    let settings: BTreeMap<&str, &str> = e
        .settings
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    std::fs::write(
        topic.join("settings.json"),
        serde_json::to_string(&settings).unwrap(),
    )
    .unwrap();
    let mut groups: BTreeMap<&str, BTreeMap<&str, BTreeMap<String, i64>>> = BTreeMap::new();
    for (g, p, o) in &e.committed {
        groups
            .entry(g)
            .or_default()
            .entry(&e.topic)
            .or_default()
            .insert(p.to_string(), *o);
    }
    std::fs::write(
        dir.join("groups.json"),
        serde_json::to_string(&groups).unwrap(),
    )
    .unwrap();
    dir
}

#[test]
fn a_log_in_memory_keeps_the_contract() {
    let e = expected();
    let broken = check(&in_memory(&e), &e);
    assert!(broken.is_empty(), "{broken:#?}");
}

#[test]
fn dumps_on_disk_keep_the_contract() {
    let e = expected();
    let log = FileLog::open("disk", on_disk(&e)).unwrap();
    let broken = check(&log, &e);
    assert!(broken.is_empty(), "{broken:#?}");
}

// ───────────────────────── a log made wrong on purpose ─────────────────────────

#[derive(Clone, Copy, Debug, PartialEq)]
enum Bug {
    /// Lists no topic.
    NoTopics,
    /// Lists partitions in the order it keeps them, backwards.
    PartitionsBackwards,
    /// Says a partition ends one before it does.
    EndShort,
    /// Strips every record's headers.
    NoHeaders,
    /// Returns at most 5 records a fetch, wherever it is.
    ShortFetch,
    /// Refuses a fetch from below the start.
    StrictStart,
    /// Returns the last record again from the end.
    EchoAtEnd,
    /// Answers a time with the offset after the right one.
    TimeOffByOne,
    /// Forgets every group.
    NoGroups,
    /// Forgets the settings.
    NoSettings,
}

struct Broken<'a> {
    inner: &'a MemLog,
    bug: Bug,
}

impl Log for Broken<'_> {
    fn name(&self) -> &str {
        "broken"
    }
    fn topics(&self) -> Result<Vec<String>> {
        match self.bug {
            Bug::NoTopics => Ok(Vec::new()),
            _ => self.inner.topics(),
        }
    }
    fn partitions(&self, topic: &str) -> Result<Vec<i32>> {
        let mut p = self.inner.partitions(topic)?;
        if self.bug == Bug::PartitionsBackwards {
            p.reverse();
        }
        Ok(p)
    }
    fn bounds(&self, tp: &TopicPartition) -> Result<Bounds> {
        let mut b = self.inner.bounds(tp)?;
        if self.bug == Bug::EndShort {
            b.end -= 1;
        }
        Ok(b)
    }
    fn fetch(&self, tp: &TopicPartition, from: i64, max: usize) -> Result<Vec<Record>> {
        let start = self.inner.bounds(tp)?.start;
        match self.bug {
            Bug::StrictStart if from < start => Err(shapeshift_transition::Error::Log {
                side: "broken".into(),
                message: format!("{from} is below the start"),
            }),
            Bug::ShortFetch => self.inner.fetch(tp, from, max.min(5)),
            Bug::NoHeaders => Ok(self
                .inner
                .fetch(tp, from, max)?
                .into_iter()
                .map(|mut r| {
                    r.headers.clear();
                    r
                })
                .collect()),
            Bug::EchoAtEnd => {
                let got = self.inner.fetch(tp, from, max)?;
                if got.is_empty() {
                    let last = self.inner.fetch(tp, start, usize::MAX)?;
                    return Ok(last.into_iter().last().into_iter().collect());
                }
                Ok(got)
            }
            _ => self.inner.fetch(tp, from, max),
        }
    }
    fn offset_for_time(&self, tp: &TopicPartition, t: i64) -> Result<Option<i64>> {
        let o = self.inner.offset_for_time(tp, t)?;
        Ok(match self.bug {
            Bug::TimeOffByOne => o.map(|o| o + 1),
            _ => o,
        })
    }
    fn groups(&self) -> Result<Vec<String>> {
        match self.bug {
            Bug::NoGroups => Ok(Vec::new()),
            _ => self.inner.groups(),
        }
    }
    fn committed(&self, group: &str, tp: &TopicPartition) -> Result<Option<i64>> {
        match self.bug {
            Bug::NoGroups => Ok(None),
            _ => self.inner.committed(group, tp),
        }
    }
    fn settings(&self, topic: &str) -> Result<BTreeMap<String, String>> {
        match self.bug {
            Bug::NoSettings => Ok(BTreeMap::new()),
            _ => self.inner.settings(topic),
        }
    }
}

#[test]
fn a_log_made_wrong_breaks_the_clause_that_says_so() {
    let e = expected();
    let mem = in_memory(&e);
    for (bug, clause) in [
        (Bug::NoTopics, "C1"),
        (Bug::PartitionsBackwards, "C2"),
        (Bug::EndShort, "C3"),
        (Bug::NoHeaders, "C4"),
        (Bug::ShortFetch, "C5"),
        (Bug::StrictStart, "C6"),
        (Bug::EchoAtEnd, "C7"),
        (Bug::TimeOffByOne, "C8"),
        (Bug::NoGroups, "C9"),
        (Bug::NoSettings, "C10"),
    ] {
        let broken = check(&Broken { inner: &mem, bug }, &e);
        assert!(
            broken.iter().any(|b| b.starts_with(&format!("{clause}:"))),
            "{bug:?} should break {clause}: {broken:#?}"
        );
    }
}
