//! Where a followed feed stands after a run, and what the run reports of it: its state, its
//! lag, the age of the newest record the feed holds, and the headroom left before the feed lets
//! go of what the table has not read. A source that can say implements
//! [`crate::Source::head`]; the run builds a [`FollowReport`] from it.
//!
//! The report's fields and their metric names:
//!
//! | Field | Meaning | Metric |
//! |---|---|---|
//! | `sync.state` | `level` or `catching-up` | `shapeshift_sync_state{dataset,state}` |
//! | `sync.follow.position`, `sync.follow.head` | Where the table is, and where the feed ends | — |
//! | `sync.lag.seconds` | The age of the oldest record not read; 0 when none waits | `shapeshift_sync_lag_seconds{dataset}` |
//! | `sync.lag.records` | What waits, as far as the feed can count it | `shapeshift_sync_lag_records{dataset}` |
//! | `sync.capture.age_seconds` | The age of the newest record the feed holds | `shapeshift_sync_capture_age_seconds{dataset}` |
//! | `sync.headroom.seconds` | Per budget: its length less the lag | `shapeshift_sync_headroom_seconds{dataset,budget}` |

use serde_json::{json, Map, Value};

use crate::error::Result;
use crate::position::Position;
use crate::pull::Source;

/// Where a source's feed stands once a run is drained, read from the feed.
#[derive(Debug, Clone, PartialEq)]
pub struct Head {
    /// Where the feed ends now: the position a run that read all of it would record.
    pub position: Position,
    /// What waits past the run's position, as far as the feed can count it. A Kafka topic
    /// counts offsets, and a transaction's marker or an aborted record takes one too, so it is
    /// an upper bound on the records.
    pub waiting: u64,
    /// The time of the oldest record waiting, in milliseconds since the epoch. `None` when
    /// nothing waits, or the feed cannot say.
    pub oldest_waiting_ms: Option<i64>,
    /// The time of the newest record the feed holds, in milliseconds since the epoch. `None`
    /// when it holds none, or the feed cannot say (it will not tell, or the newest is further
    /// back than it looks).
    pub newest_ms: Option<i64>,
    /// How long the feed keeps a record, in milliseconds. `None` where no time lets a record
    /// go (a topic kept for good, or compacted only), or the feed will not say.
    pub retention_ms: Option<i64>,
}

/// What a run reports of its feed, from the feed's [`Head`] and the run.
#[derive(Debug, Clone, PartialEq)]
pub struct FollowReport {
    /// `level`: the run applied every record the feed held when it began, and rejected none.
    /// `catching-up`: it stopped at a bound with records left, or rejected some. Records that
    /// arrive while a run reads are the next run's, and show as lag, not as the state.
    pub state: &'static str,
    /// The position the run commits (`None` on a first run that read nothing).
    pub position: Option<Position>,
    pub head: Position,
    /// `None` when records wait and the feed cannot say how old the oldest is.
    pub lag_seconds: Option<f64>,
    pub lag_records: u64,
    /// `None` when the feed holds no record, or cannot say which is its newest.
    pub capture_age_seconds: Option<f64>,
    /// Each budget the feed can say, with its length less the lag, in seconds: below zero, the
    /// feed may already have let go of a record the table has not read.
    pub headroom_seconds: Vec<(&'static str, f64)>,
    /// How long the feed keeps a record, in milliseconds, as its [`Head`] says (`None` where
    /// no time lets one go, or it will not say). Not in the summary: a sync step holds its
    /// tombstones to it.
    pub retention_ms: Option<i64>,
}

impl FollowReport {
    /// The report of `source`'s run once its records are drained, with `rejected` records, as
    /// of now: `None` for a source that is no feed. An error is the feed's, read after the run.
    pub fn of(source: &dyn Source, rejected: u64) -> Result<Option<FollowReport>> {
        let Some((position, progress)) = source.outcome() else {
            return Ok(None);
        };
        let Some(head) = source.head()? else {
            return Ok(None);
        };
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as i64);
        Ok(Some(FollowReport::new(
            &head,
            position.as_ref(),
            progress.bounded,
            rejected,
            now_ms,
        )))
    }

    /// The report of a run that commits `position`, stopped at a bound or not (`bounded`),
    /// with `rejected` records, when the feed stands at `head` and the time is `now_ms`.
    pub fn new(
        head: &Head,
        position: Option<&Position>,
        bounded: bool,
        rejected: u64,
        now_ms: i64,
    ) -> FollowReport {
        // A record stamped later than now (a producer's clock ahead) is no age at all.
        let age = |t: i64| (now_ms - t).max(0) as f64 / 1000.0;
        let lag_seconds = if head.waiting == 0 {
            Some(0.0)
        } else {
            head.oldest_waiting_ms.map(age)
        };
        let headroom_seconds = match (head.retention_ms, lag_seconds) {
            (Some(r), Some(lag)) => vec![("retention", r as f64 / 1000.0 - lag)],
            _ => Vec::new(),
        };
        FollowReport {
            state: if bounded || rejected > 0 {
                "catching-up"
            } else {
                "level"
            },
            position: position.cloned(),
            head: head.position.clone(),
            lag_seconds,
            lag_records: head.waiting,
            capture_age_seconds: head.newest_ms.map(age),
            headroom_seconds,
            retention_ms: head.retention_ms,
        }
    }

    /// The summary's `sync` object.
    pub fn to_json(&self) -> Value {
        let headroom: Map<String, Value> = self
            .headroom_seconds
            .iter()
            .map(|(budget, s)| (budget.to_string(), json!(s)))
            .collect();
        json!({
            "state": self.state,
            "follow": {
                "position": self.position.as_ref().map(Position::to_json),
                "head": self.head.to_json(),
            },
            "lag": { "seconds": self.lag_seconds, "records": self.lag_records },
            "capture": { "age_seconds": self.capture_age_seconds },
            "headroom": { "seconds": headroom },
        })
    }

    /// The text report's line.
    pub fn line(&self) -> String {
        let lag = match self.lag_seconds {
            Some(s) => format!("lag {}", duration(s)),
            None => "lag unknown".to_string(),
        };
        let capture = match self.capture_age_seconds {
            Some(s) => format!("; newest record {} old", duration(s)),
            None => "; no newest record known".to_string(),
        };
        let headroom: String = self
            .headroom_seconds
            .iter()
            .map(|(budget, s)| {
                if *s < 0.0 {
                    format!("; headroom none: {} past its {budget}", duration(-s))
                } else {
                    format!("; headroom {} ({budget})", duration(*s))
                }
            })
            .collect();
        format!(
            "  feed: {}; {lag}, {} waiting{capture}{headroom}",
            self.state, self.lag_records
        )
    }
}

/// `seconds` as a person reads it: `4.2 s`, `13 min`, `5.0 h`, `7.0 d`.
pub fn duration(seconds: f64) -> String {
    match seconds {
        s if s < 120.0 => format!("{s:.1} s"),
        s if s < 7_200.0 => format!("{:.0} min", s / 60.0),
        s if s < 172_800.0 => format!("{:.1} h", s / 3_600.0),
        s => format!("{:.1} d", s / 86_400.0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_800_000_000_000;

    fn head(
        waiting: u64,
        oldest: Option<i64>,
        newest: Option<i64>,
        retention: Option<i64>,
    ) -> Head {
        Head {
            position: Position::At(json!({"0": 120, "1": 40})),
            waiting,
            oldest_waiting_ms: oldest,
            newest_ms: newest,
            retention_ms: retention,
        }
    }

    #[test]
    fn a_run_that_read_everything_is_level_with_no_lag_and_all_its_retention_left() {
        let h = head(0, None, Some(NOW - 1_500), Some(7 * 86_400_000));
        let at = Position::At(json!({"0": 120, "1": 40}));
        let r = FollowReport::new(&h, Some(&at), false, 0, NOW);
        assert_eq!(r.state, "level");
        assert_eq!(r.lag_seconds, Some(0.0));
        assert_eq!(r.capture_age_seconds, Some(1.5));
        assert_eq!(r.headroom_seconds, vec![("retention", 604_800.0)]);
        assert_eq!(
            r.to_json(),
            json!({
                "state": "level",
                "follow": {
                    "position": {"at": {"0": 120, "1": 40}},
                    "head": {"at": {"0": 120, "1": 40}},
                },
                "lag": {"seconds": 0.0, "records": 0},
                "capture": {"age_seconds": 1.5},
                "headroom": {"seconds": {"retention": 604_800.0}},
            })
        );
        assert_eq!(
            r.line(),
            "  feed: level; lag 0.0 s, 0 waiting; newest record 1.5 s old; headroom 7.0 d (retention)"
        );
    }

    #[test]
    fn records_waiting_are_lag_and_take_it_off_the_headroom() {
        // Ten minutes behind, an hour's retention.
        let h = head(500, Some(NOW - 600_000), Some(NOW - 2_000), Some(3_600_000));
        let r = FollowReport::new(&h, None, false, 0, NOW);
        // What arrived while the run read is lag, not a state: the run read what it set out to.
        assert_eq!(r.state, "level");
        assert_eq!((r.lag_seconds, r.lag_records), (Some(600.0), 500));
        assert_eq!(r.headroom_seconds, vec![("retention", 3_000.0)]);
        assert!(r.line().contains("lag 10 min, 500 waiting"), "{}", r.line());
        // Past its retention: headroom below zero, said as such.
        let h = head(5, Some(NOW - 4_000_000), Some(NOW), Some(3_600_000));
        let r = FollowReport::new(&h, None, false, 0, NOW);
        assert_eq!(r.headroom_seconds, vec![("retention", -400.0)]);
        assert!(
            r.line()
                .ends_with("; headroom none: 7 min past its retention"),
            "{}",
            r.line()
        );
    }

    #[test]
    fn a_bounded_run_or_one_with_rejects_is_catching_up() {
        let h = head(10, Some(NOW - 1_000), Some(NOW), None);
        assert_eq!(
            FollowReport::new(&h, None, true, 0, NOW).state,
            "catching-up"
        );
        assert_eq!(
            FollowReport::new(&h, None, false, 3, NOW).state,
            "catching-up"
        );
    }

    #[test]
    fn what_the_feed_cannot_say_is_left_unsaid_not_made_zero() {
        // Records wait, of no known age: no lag in seconds, and so no headroom either.
        let h = head(7, None, None, Some(3_600_000));
        let r = FollowReport::new(&h, None, false, 0, NOW);
        assert_eq!(r.lag_seconds, None);
        assert!(r.headroom_seconds.is_empty());
        assert_eq!(r.capture_age_seconds, None);
        let j = r.to_json();
        assert!(j["lag"]["seconds"].is_null() && j["capture"]["age_seconds"].is_null());
        assert_eq!(j["headroom"]["seconds"], json!({}));
        assert_eq!(
            r.line(),
            "  feed: level; lag unknown, 7 waiting; no newest record known"
        );
        // A record stamped ahead of this clock is no age, not a negative one.
        let h = head(1, Some(NOW + 5_000), Some(NOW + 5_000), None);
        let r = FollowReport::new(&h, None, false, 0, NOW);
        assert_eq!(
            (r.lag_seconds, r.capture_age_seconds),
            (Some(0.0), Some(0.0))
        );
    }

    #[test]
    fn durations_read_as_a_person_says_them() {
        assert_eq!(duration(4.25), "4.2 s");
        assert_eq!(duration(780.0), "13 min");
        assert_eq!(duration(18_000.0), "5.0 h");
        assert_eq!(duration(604_800.0), "7.0 d");
    }
}
