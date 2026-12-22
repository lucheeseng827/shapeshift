//! The seam's contract: what every [`Log`] must do, whatever stands behind it.
//!
//! A test puts known records on a side (in memory, in dumps, on a broker), says what it put
//! there as an [`Expected`], and [`check`] asks the side every question the referee asks and
//! names each clause it breaks. A new kind of side is built against these clauses before it
//! is used to referee anything.
//!
//! | Clause | What it says |
//! |---|---|
//! | C1 | `topics` names the topic |
//! | C2 | `partitions` are the topic's, ascending; a topic not there has none |
//! | C3 | `bounds` are the first offset held and the offset after the last |
//! | C4 | `fetch` from the start returns every record, in order, each as it was put |
//! | C5 | `fetch` returns fewer than `max` only at the end, from any offset: a record's, a gap's |
//! | C6 | a `fetch` from below the start reads from the start |
//! | C7 | a `fetch` from the end, or past it, returns nothing, and is not an error |
//! | C8 | `offset_for_time` gives the first offset at or after a time; past the last record, none, or an offset past every record (a marker's) |
//! | C9 | `groups` names each group, and `committed` gives where each stands; none for a group not there |
//! | C10 | `settings` holds the settings the topic was given |

use crate::log::{Bounds, Log, TopicPartition};
use crate::record::Record;

/// What a test put on a side.
#[derive(Debug, Clone, Default)]
pub struct Expected {
    pub topic: String,
    /// Each partition: its bounds, and every record a reader sees from its start, in order.
    pub partitions: Vec<(i32, Bounds, Vec<Record>)>,
    /// (group, partition, the offset the group stands at).
    pub committed: Vec<(String, i32, i64)>,
    /// Settings the topic must report (others may be there too).
    pub settings: Vec<(String, String)>,
}

/// Every clause `log` breaks, named. Empty when it keeps the contract. An error from the log
/// is a broken clause too.
pub fn check(log: &dyn Log, e: &Expected) -> Vec<String> {
    let mut broken = Vec::new();
    let mut say = |clause: &str, what: String| broken.push(format!("{clause}: {what}"));
    macro_rules! ask {
        ($clause:expr, $call:expr) => {
            match $call {
                Ok(v) => v,
                Err(err) => {
                    say($clause, format!("{err}"));
                    return broken;
                }
            }
        };
    }

    // C1, C2.
    let topics = ask!("C1", log.topics());
    if !topics.contains(&e.topic) {
        say("C1", format!("`topics` does not name {}", e.topic));
    }
    let want: Vec<i32> = e.partitions.iter().map(|p| p.0).collect();
    let got = ask!("C2", log.partitions(&e.topic));
    if got != want {
        say("C2", format!("partitions are {got:?}, not {want:?}"));
    }
    let nowhere = format!("{}-not-there", e.topic);
    let none = ask!("C2", log.partitions(&nowhere));
    if !none.is_empty() {
        say("C2", format!("a topic not there has partitions {none:?}"));
    }

    for (p, bounds, records) in &e.partitions {
        let tp = TopicPartition::new(e.topic.clone(), *p);
        let at = |o: i64| records.iter().position(|r| r.offset >= o);

        // C3.
        let b = ask!("C3", log.bounds(&tp));
        if b != *bounds {
            say("C3", format!("{tp}: bounds {b:?}, not {bounds:?}"));
        }

        // C4.
        let all = ask!("C4", log.fetch(&tp, bounds.start, usize::MAX));
        if all.len() != records.len() {
            say(
                "C4",
                format!("{tp}: {} record(s), not {}", all.len(), records.len()),
            );
        }
        for (g, w) in all.iter().zip(records) {
            if g != w {
                say(
                    "C4",
                    format!("{tp}: the record at {} is not as it was put", w.offset),
                );
                break;
            }
        }
        if all.windows(2).any(|w| w[0].offset >= w[1].offset) {
            say("C4", format!("{tp}: offsets do not ascend"));
        }

        // C5: from each record's offset and each gap, a few sizes.
        let mut froms: Vec<i64> = records.iter().map(|r| r.offset).collect();
        froms.extend(
            records
                .windows(2)
                .filter(|w| w[1].offset > w[0].offset + 1)
                .map(|w| w[0].offset + 1),
        );
        froms.sort_unstable();
        froms.dedup();
        let step = (froms.len() / 40).max(1);
        for &from in froms.iter().step_by(step) {
            for max in [1usize, 7, 300] {
                let got = ask!("C5", log.fetch(&tp, from, max));
                let i = at(from).unwrap_or(records.len());
                let want = &records[i..(i + max).min(records.len())];
                if got.len() != want.len()
                    || got.iter().zip(want).any(|(g, w)| g.offset != w.offset)
                {
                    say(
                        "C5",
                        format!(
                            "{tp}: from {from}, max {max}: offsets {:?}, not {:?}",
                            got.iter().map(|r| r.offset).take(8).collect::<Vec<_>>(),
                            want.iter().map(|r| r.offset).take(8).collect::<Vec<_>>()
                        ),
                    );
                    break;
                }
            }
        }

        // C6.
        if bounds.start > 0 {
            for from in [0, bounds.start - 1] {
                let got = ask!("C6", log.fetch(&tp, from, 3));
                let want: Vec<i64> = records.iter().take(3).map(|r| r.offset).collect();
                let got: Vec<i64> = got.iter().map(|r| r.offset).collect();
                if got != want {
                    say(
                        "C6",
                        format!("{tp}: from {from}, below the start: {got:?}, not {want:?}"),
                    );
                }
            }
        }

        // C7.
        for from in [bounds.end, bounds.end + 100] {
            let got = ask!("C7", log.fetch(&tp, from, 10));
            if !got.is_empty() {
                say(
                    "C7",
                    format!(
                        "{tp}: from {from}, at or past the end: {} record(s)",
                        got.len()
                    ),
                );
            }
        }

        // C8, where timestamps do not go back (a broker's index is only close where they do).
        if records
            .windows(2)
            .all(|w| w[0].timestamp_ms <= w[1].timestamp_ms)
        {
            for r in records.iter().step_by(step) {
                let want = records
                    .iter()
                    .find(|x| x.timestamp_ms >= r.timestamp_ms)
                    .map(|x| x.offset);
                let got = ask!("C8", log.offset_for_time(&tp, r.timestamp_ms));
                if got != want {
                    say(
                        "C8",
                        format!("{tp}: at {}: {got:?}, not {want:?}", r.timestamp_ms),
                    );
                    break;
                }
            }
            // Past the last record: none, or an offset past every record (a transaction's
            // marker written last, which carries the broker's later time).
            if let Some(last) = records.last() {
                let got = ask!("C8", log.offset_for_time(&tp, last.timestamp_ms + 1));
                let beyond = match got {
                    Some(o) => o > last.offset && ask!("C8", log.fetch(&tp, o, 1)).is_empty(),
                    None => true,
                };
                if !beyond {
                    say(
                        "C8",
                        format!("{tp}: past the last record: {got:?}, not none"),
                    );
                }
            }
        }
    }

    // C9.
    let groups = ask!("C9", log.groups());
    for (group, p, offset) in &e.committed {
        if !groups.contains(group) {
            say("C9", format!("`groups` does not name {group}"));
        }
        let tp = TopicPartition::new(e.topic.clone(), *p);
        let got = ask!("C9", log.committed(group, &tp));
        if got != Some(*offset) {
            say("C9", format!("{group} in {tp}: {got:?}, not {offset}"));
        }
    }
    if let Some((p, _, _)) = e.partitions.first() {
        let tp = TopicPartition::new(e.topic.clone(), *p);
        let got = ask!("C9", log.committed(&format!("{}-nobody", e.topic), &tp));
        if got.is_some() {
            say("C9", format!("a group not there stands at {got:?}"));
        }
    }

    // C10.
    let settings = ask!("C10", log.settings(&e.topic));
    for (name, value) in &e.settings {
        if settings.get(name) != Some(value) {
            say(
                "C10",
                format!("{name} is {:?}, not {value}", settings.get(name)),
            );
        }
    }
    broken
}
