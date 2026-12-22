//! shapeshift's Kafka source (`source.kafka`, `shape --from kafka://<brokers>/<topic>`): a
//! **bounded drain** of one topic.
//!
//! A run reads each partition from the offset the table recorded up to where the partition
//! ended when the run began, and no further: records that arrive meanwhile are the next run's.
//! The offsets it reached are the position, committed in the snapshot with the rows
//! (`shapeshift.source.kafka`), so a run that fails before its commit is read again whole, and
//! one that commits is never read again. No consumer group holds the offsets.
//!
//! - Each record's value is a JSON object, and is the row. A null value (a tombstone) is no
//!   row; it is counted. A value that is not a JSON object fails the run, naming where it is.
//! - `format: avro`, `json-schema` and `protobuf` read a value framed with its schema's id, the
//!   schema the registry gives for it ([`registry`]): an Avro datum, a JSON object, or a
//!   Protobuf message, that is the row. The schemas give the columns' types
//!   ([`Source::declared`]). A key framed the same way, which `metadata.key` asks for, is
//!   decoded with its own schema.
//! - What is read is what a `read_committed` consumer reads: an aborted transaction's records
//!   never land.
//! - Partitions are read in turn, a batch each. `--max-records` is shared between the
//!   partitions with records to read, at least one each, so a bound of a record a partition or
//!   more moves every one on; a smaller bound reaches only some of them in a run, and the next
//!   run goes on with the partitions after them (the turn, recorded with the offsets;
//!   `first_part`). `--max-wait` stops before the next batch once that long has passed, which
//!   can be before every partition has had a turn. Either way the position is exact: the next
//!   run starts where this one stopped, in each partition.
//! - A recorded offset the topic no longer holds (retention let it go before this table read
//!   it) fails the run, saying how many offsets were lost: the run would otherwise skip them.
//!   (A `format: raw` copy records the hole instead: below.)
//! - A partition the position does not name (one added to the topic since) is read from its
//!   start, unless the feed is ordered by its offsets (below).
//! - `metadata` adds a record's partition, offset, key and timestamp to it as fields, for
//!   columns to read (`from: $.<name>`). A feed with no version of its own can be ordered by
//!   the offset (arrival): that holds only while each key stays in one partition, so such a
//!   feed refuses a topic whose partitions are not the ones its table recorded.
//! - `format: raw` lands the record itself, every one, a tombstone with its value null: its
//!   partition, offset and timestamp, its key and value as bytes (base64 to the shaper, which
//!   a `binary` column decodes), and its headers in order, `[{"name", "value"}]`. Offsets the
//!   topic no longer holds are a hole: the run records it ([`Progress::holes`]) and goes on
//!   from the first offset the partition still holds, a copy that says where it is
//!   incomplete rather than one that stops for good.
//!
//! Batches compressed with gzip, snappy, lz4 or zstd are read; a connection may use TLS and
//! SASL `PLAIN` or `SCRAM`. **Not yet:** mutual TLS, OAUTHBEARER and AWS IAM.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use base64::Engine as _;
use serde_json::{Map, Value};
use shapeshift_core::KafkaMechanism;
use shapeshift_core::{
    Bounds, Declared, Head, Hole, KafkaFormat, KafkaSourceSpec, KafkaStart, Position, Progress,
    Result, ShapeError, Source,
};
use shapeshift_kafka::{Client, Config, HostCheck, Isolation, Mechanism, Offset};

pub mod registry;

use registry::{Part as Framed, Registry};

/// How many records one turn of a partition reads.
const BATCH: usize = 500;

type Outcome = Arc<Mutex<Option<(Option<Position>, Progress)>>>;

pub struct KafkaSource {
    spec: KafkaSourceSpec,
    client: Arc<Client>,
    cluster: String,
    outcome: Outcome,
    ordered_by_offset: bool,
    /// `format: avro`, `json-schema` and `protobuf`: the registry the records' schema ids are
    /// looked up in, each once a run.
    ///
    /// Whoever holds the lock holds it through a schema's reads and its waits to ask again (2
    /// minutes at most, with the files it imports): the drain, one record at a time,
    /// and [`Source::declared`]. A caller that needs the registry while the drain runs waits
    /// that long.
    registry: Option<Arc<Mutex<Registry>>>,
    /// What the values handed on since the source opened were read with, for
    /// [`Source::declared`].
    yielded: Arc<Mutex<Yielded>>,
}

/// The most runs of one version [`Yielded`] notes: past them, it stops. The values it noted
/// still say their schemas; a sampled value past them leaves every column to inference.
const MOST_RUNS: usize = 1 << 16;

/// What the values a drain has handed on were read with, in order, as runs of one: which
/// schemas (and, for Protobuf, which message of each) the records inference sampled were
/// written with. Each is the registry's number for it ([`Registry::decode`]).
#[derive(Debug, Default)]
struct Yielded {
    runs: Vec<(u32, usize)>,
    /// How many values the runs hold.
    rows: usize,
    /// Asked, or past [`MOST_RUNS`]: nothing more is noted.
    closed: bool,
}

impl Yielded {
    fn note(&mut self, versions: &[u32]) {
        for &version in versions {
            if self.closed {
                return;
            }
            let full = self.runs.len() >= MOST_RUNS;
            match self.runs.last_mut() {
                Some((last, n)) if *last == version => *n += 1,
                _ if full => {
                    self.closed = true;
                    return;
                }
                _ => self.runs.push((version, 1)),
            }
            self.rows += 1;
        }
    }

    /// What the values `sampled` marks were read with, each once, in the order first handed
    /// on. `None` when the runs cannot say: a value marked that was never noted (past
    /// [`MOST_RUNS`]).
    fn sampled(&self, sampled: &[bool]) -> Option<Vec<u32>> {
        if sampled.iter().skip(self.rows).any(|&s| s) {
            return None;
        }
        let mut versions: Vec<u32> = Vec::new();
        let mut at = 0;
        for &(version, n) in &self.runs {
            let end = (at + n).min(sampled.len());
            if sampled[at..end].contains(&true) && !versions.contains(&version) {
                versions.push(version);
            }
            at = end;
            if at == sampled.len() {
                break;
            }
        }
        Some(versions)
    }
}

fn err(e: shapeshift_kafka::Error) -> ShapeError {
    ShapeError::Source(e.to_string())
}

/// How a run may reach the cluster.
#[derive(Debug, Clone, Default)]
pub struct KafkaOptions {
    /// The hosts it may connect to (`--source-hosts`), as `check_source_host` reads them.
    /// Asked of every broker: the bootstrap list, and each broker and coordinator the cluster
    /// names. Empty: any.
    pub hosts: Vec<String>,
    /// SASL without TLS (`--insecure-source`): a cluster's credentials over plaintext. Off,
    /// such a spec is refused.
    pub insecure: bool,
    /// The feed's changes are versioned by the offset `metadata` adds
    /// ([`shapeshift_core::DatasetSpec::orders_by_kafka_offset`]): a run refuses a topic whose
    /// partitions are not the ones the table recorded, since a key may have moved between them.
    pub ordered_by_offset: bool,
}

impl KafkaSource {
    /// Reach the cluster, any host allowed. Nothing is read until [`Source::open`].
    pub fn new(spec: &KafkaSourceSpec) -> Result<KafkaSource> {
        KafkaSource::with_options(spec, KafkaOptions::default())
    }

    /// Reach the cluster through the hosts `options` allows.
    pub fn with_options(spec: &KafkaSourceSpec, options: KafkaOptions) -> Result<KafkaSource> {
        let ordered_by_offset = options.ordered_by_offset;
        spec.validate()?;
        // Its variables and its CA file are read before the cluster is reached.
        let registry = match (&spec.registry, spec.format.is_registered()) {
            (Some(r), true) => Some(Arc::new(Mutex::new(Registry::connect(
                r,
                spec.format,
                &options.hosts,
                options.insecure,
            )?))),
            _ => None,
        };
        let client = connect(spec, options)?;
        let cluster = client.cluster_id().unwrap_or_else(|| "unnamed".into());
        Ok(KafkaSource {
            spec: spec.clone(),
            client: Arc::new(client),
            cluster,
            outcome: Arc::new(Mutex::new(None)),
            ordered_by_offset,
            registry,
            yielded: Arc::default(),
        })
    }
}

/// A client for the cluster `spec` names, through the hosts `options` allows, with its TLS and
/// SASL.
fn connect(spec: &KafkaSourceSpec, options: KafkaOptions) -> Result<Client> {
    spec.validate()?;
    let mut config = Config::new(spec.brokers.iter().cloned());
    config.client_id = "shapeshift".into();
    if !options.hosts.is_empty() {
        let hosts = options.hosts;
        config.allow = Some(HostCheck(Arc::new(move |host, port| {
            shapeshift_core::check_source_host(&hosts, host, port).is_ok()
        })));
    }
    if let Some(tls) = &spec.tls {
        let ca = tls.ca_file.as_deref().map(std::path::Path::new);
        config.tls =
            Some(shapeshift_kafka::Tls::with_ca_file(ca).map_err(|e| {
                ShapeError::Spec(format!("`source.kafka.tls.ca_file`: {}", bare(&e)))
            })?);
    }
    if let Some(sasl) = &spec.sasl {
        if spec.tls.is_none() && !options.insecure {
            return Err(ShapeError::Spec(
                "`source.kafka.sasl` without `tls` authenticates over plaintext: add \
                 `tls: {}` (or `tls: { ca_file: … }`), or pass --insecure-source"
                    .into(),
            ));
        }
        let mechanism = match sasl.mechanism {
            KafkaMechanism::Plain => Mechanism::Plain,
            KafkaMechanism::ScramSha256 => Mechanism::ScramSha256,
            KafkaMechanism::ScramSha512 => Mechanism::ScramSha512,
        };
        config.sasl = Some(
            shapeshift_kafka::Sasl::from_env(
                mechanism,
                sasl.username.as_deref(),
                sasl.username_env.as_deref(),
                &sasl.password_env,
            )
            .map_err(|e| ShapeError::Spec(format!("`source.kafka.sasl`: {}", bare(&e))))?,
        );
    }
    Client::connect(config).map_err(err)
}

/// Where a consumer group stands on a topic ([`group_lag`]).
#[derive(Debug, Clone, PartialEq)]
pub struct GroupLag {
    /// The cluster's id, as its brokers give it (`unnamed` when they give none).
    pub cluster: String,
    /// Each partition of the topic, by number.
    pub partitions: Vec<PartitionLag>,
    /// Offsets behind, summed over the partitions the group has committed in: what it has yet
    /// to read up to each one's high watermark. A transaction's marker or an aborted record
    /// takes an offset too, so it is an upper bound on the records.
    pub lag: u64,
    /// The time of the oldest record the group has yet to read, in milliseconds since the
    /// epoch, as the lag counts them: every record up to the high watermark, an aborted
    /// transaction's included. `None` when it is level, or when a partition behind could not be
    /// read ([`age_unknown`](Self::age_unknown) names them).
    pub oldest_unread_ms: Option<i64>,
    /// The partitions behind whose oldest unread record could not be read: with any, the age is
    /// not known, which is not a level group's `None`.
    pub age_unknown: Vec<i32>,
}

/// One partition of a [`GroupLag`].
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionLag {
    pub partition: i32,
    /// The first offset the partition still holds.
    pub log_start: i64,
    /// The high watermark: the offset the next record will take.
    pub end: i64,
    /// The offset of the next record the group will read. `None` where it has committed
    /// none: where it starts is its own reset policy's, which the topic cannot say.
    pub committed: Option<i64>,
    /// `end - committed`, `None` with no committed offset.
    pub lag: Option<u64>,
    /// The group's committed offset is below `log_start`: records it never read are gone.
    pub behind_retention: bool,
}

impl GroupLag {
    /// The group has committed no offset in any of the topic's partitions: a name misspelled,
    /// or offsets expired after its consumers stopped. Its `lag` reads as nothing then, with
    /// nothing read to count from.
    pub fn no_offsets(&self) -> bool {
        !self.partitions.is_empty() && self.partitions.iter().all(|p| p.committed.is_none())
    }

    /// The partitions the group has committed no offset in.
    pub fn without_offset(&self) -> Vec<i32> {
        self.partitions
            .iter()
            .filter(|p| p.committed.is_none())
            .map(|p| p.partition)
            .collect()
    }
}

/// How far `group` is behind on `spec`'s topic: per partition, the high watermark against the
/// offset the group committed, and the time of the oldest record it has yet to read. For each
/// partition behind it makes one fetch from the group's offset, for the first record's time.
/// It joins no group and commits nothing: the group's consumers are not disturbed. Its calls
/// go one partition at a time: a topic of hundreds of partitions takes as many round trips.
pub fn group_lag(spec: &KafkaSourceSpec, options: KafkaOptions, group: &str) -> Result<GroupLag> {
    if group.trim().is_empty() {
        return Err(ShapeError::Spec("the consumer group is empty".into()));
    }
    let client = connect(spec, options)?;
    let topic = &spec.topic;
    let numbers = topic_partitions(&client, topic)?;
    let committed = client.committed(group, topic, &numbers).map_err(err)?;
    lag_against(&client, topic, numbers, &committed)
}

/// How far a reader that keeps its own offsets is behind on `spec.topic` (a Spark query keeps
/// them in its checkpoint, not in a group): each partition's range against `at`, the next
/// offset it reads in each. As [`group_lag`]'s, with the offsets given rather than read from a
/// group; a partition `at` does not name has none (one added since the reader last planned).
pub fn offsets_lag(
    spec: &KafkaSourceSpec,
    options: KafkaOptions,
    at: &BTreeMap<i32, i64>,
) -> Result<GroupLag> {
    let client = connect(spec, options)?;
    let numbers = topic_partitions(&client, &spec.topic)?;
    lag_against(&client, &spec.topic, numbers, at)
}

/// The topic's partition numbers, in order; no such topic is an error.
fn topic_partitions(client: &Client, topic: &str) -> Result<Vec<i32>> {
    let Some(mut numbers) = client.partitions(topic).map_err(err)? else {
        return Err(ShapeError::Source(format!(
            "no topic `{topic}` in the cluster"
        )));
    };
    numbers.sort_unstable();
    Ok(numbers)
}

/// Each partition's range against `committed`, and the time of the oldest record not yet read.
fn lag_against(
    client: &Client,
    topic: &str,
    numbers: Vec<i32>,
    committed: &BTreeMap<i32, i64>,
) -> Result<GroupLag> {
    let mut ranges = Vec::with_capacity(numbers.len());
    for p in numbers {
        let log_start = client
            .offset(topic, p, Offset::Earliest, Isolation::Uncommitted)
            .map_err(err)?
            .unwrap_or(0);
        let end = client
            .offset(topic, p, Offset::Latest, Isolation::Uncommitted)
            .map_err(err)?
            .unwrap_or(log_start);
        ranges.push((p, log_start, end));
    }
    let mut lag = lag_of(&ranges, committed);
    lag.cluster = client.cluster_id().unwrap_or_else(|| "unnamed".into());
    // The time of the oldest record the group has yet to read: the first it has not read in
    // each partition behind, of those the partition still holds.
    let (mut oldest, mut unknown) = (None::<i64>, Vec::new());
    for p in lag
        .partitions
        .iter()
        .filter(|p| p.lag.is_some_and(|n| n > 0))
    {
        let from = p.committed.unwrap_or(p.log_start).max(p.log_start);
        match client.first_before(topic, p.partition, from, p.end, Isolation::Uncommitted) {
            Ok(Some(r)) => oldest = Some(oldest.map_or(r.timestamp_ms, |o| o.min(r.timestamp_ms))),
            // Transaction markers only: nothing to age. An aborted record is a record here
            // (`Uncommitted`, as the lag counts offsets), so its time can be the oldest's.
            Ok(None) => {}
            Err(e) => {
                tracing::warn!(
                    "{topic}: partition {}'s oldest unread record: {e}",
                    p.partition
                );
                unknown.push(p.partition);
            }
        }
    }
    lag.oldest_unread_ms = if unknown.is_empty() { oldest } else { None };
    lag.age_unknown = unknown;
    Ok(lag)
}

/// A group's lag from each partition's `(number, log start, high watermark)` and the offsets
/// it committed: the arithmetic of [`group_lag`], with no cluster to ask. The oldest unread
/// record's time is left to it.
pub fn lag_of(ranges: &[(i32, i64, i64)], committed: &BTreeMap<i32, i64>) -> GroupLag {
    let mut lag = 0u64;
    let partitions = ranges
        .iter()
        .map(|&(partition, log_start, end)| {
            let at = committed.get(&partition).copied();
            // A committed offset past the end (the topic was recreated, or the group committed
            // ahead) is not behind: nothing waits for it.
            let behind = at.map(|c| end.saturating_sub(c).max(0) as u64);
            lag += behind.unwrap_or(0);
            PartitionLag {
                partition,
                log_start,
                end,
                committed: at,
                lag: behind,
                behind_retention: at.is_some_and(|c| c < log_start),
            }
        })
        .collect();
    GroupLag {
        cluster: "unnamed".into(),
        partitions,
        lag,
        oldest_unread_ms: None,
        age_unknown: Vec::new(),
    }
}

/// What a position records: the next offset to read in each partition, and the turn, the
/// partition the next run's turns begin at. A position written before turns were recorded is
/// the offsets alone, and has none.
type Recorded = (BTreeMap<i32, i64>, Option<i32>);

/// A topic's partitions as they stand: each one's first retained offset and its end, as a
/// reader of committed records sees them. Read once, it is a mark: what the topic held then.
pub type TopicEnds = BTreeMap<i32, (i64, i64)>;

/// Read the topic's [`TopicEnds`] now.
pub fn topic_ends(spec: &KafkaSourceSpec, options: KafkaOptions) -> Result<TopicEnds> {
    let client = connect(spec, options)?;
    let topic = &spec.topic;
    let Some(partitions) = client.partitions(topic).map_err(err)? else {
        return Err(ShapeError::Source(format!(
            "no topic `{topic}` in the cluster"
        )));
    };
    let mut ends = TopicEnds::new();
    for p in partitions {
        let first = client
            .offset(topic, p, Offset::Earliest, Isolation::Committed)
            .map_err(err)?
            .unwrap_or(0);
        let end = client
            .offset(topic, p, Offset::Latest, Isolation::Committed)
            .map_err(err)?
            .unwrap_or(first);
        ends.insert(p, (first, end));
    }
    Ok(ends)
}

/// What of `ends` waits past `recorded_at` (a table's recorded position): each partition's end
/// less the offset recorded for it, counted from its first retained offset where the table has
/// none or one below it (a position retention let go of is the sync step's to find). 0 once the
/// table has applied everything the topic held when `ends` was read: what `sync verify` waits
/// for, against ends read once, so a busy topic is a fixed mark and not a moving one.
pub fn waiting_at(ends: &TopicEnds, recorded_at: Option<&Position>) -> Result<u64> {
    let reached = recorded(recorded_at)?.map(|r| r.0).unwrap_or_default();
    Ok(ends
        .iter()
        .map(|(p, &(first, end))| {
            let from = reached.get(p).copied().unwrap_or(first).max(first);
            end.saturating_sub(from).max(0) as u64
        })
        .sum())
}

fn recorded(start: Option<&Position>) -> Result<Option<Recorded>> {
    let v = match start {
        None => return Ok(None),
        Some(Position::At(v)) => v,
        Some(Position::Inside(..)) => {
            return Err(ShapeError::Source(
                "the table records a position inside a group of records, which a Kafka source \
                 never writes"
                    .into(),
            ))
        }
    };
    let bad = || {
        ShapeError::Source(format!(
            "the table records a Kafka position this build cannot read: {v}"
        ))
    };
    let (offsets, turn) = match v.get("offsets") {
        Some(o) => (o, v.get("turn")),
        None => (v, None),
    };
    let mut out = BTreeMap::new();
    for (p, o) in offsets.as_object().ok_or_else(bad)? {
        out.insert(
            p.parse::<i32>().map_err(|_| bad())?,
            o.as_i64().ok_or_else(bad)?,
        );
    }
    let turn = match turn {
        None => None,
        Some(t) => Some(
            t.as_i64()
                .and_then(|t| i32::try_from(t).ok())
                .ok_or_else(bad)?,
        ),
    };
    Ok(Some((out, turn)))
}

/// The position for `offsets` and `turn`: `{"offsets": {"<partition>": <next offset>, ...},
/// "turn": <partition>}`, the turn left out where there is none.
fn position_of(offsets: &BTreeMap<i32, i64>, turn: Option<i32>) -> Position {
    let m: Map<String, Value> = offsets
        .iter()
        .map(|(p, o)| (p.to_string(), Value::from(*o)))
        .collect();
    let mut v = Map::new();
    v.insert("offsets".into(), Value::Object(m));
    if let Some(t) = turn {
        v.insert("turn".into(), Value::from(t));
    }
    Position::At(Value::Object(v))
}

impl Source for KafkaSource {
    fn kind(&self) -> &'static str {
        "kafka"
    }

    fn open(
        &mut self,
        start: Option<Position>,
        bounds: Bounds,
    ) -> Result<Box<dyn Iterator<Item = Result<Value>> + Send>> {
        self.outcome = Arc::new(Mutex::new(None));
        self.yielded = Arc::default();
        if bounds.max_pages.is_some() {
            return Err(ShapeError::Spec(
                "a topic's records come in no pages: bound the run with --max-records or \
                 --max-wait"
                    .into(),
            ));
        }
        let topic = &self.spec.topic;
        let Some(partitions) = self.client.partitions(topic).map_err(err)? else {
            return Err(ShapeError::Source(format!(
                "the cluster has no topic `{topic}`"
            )));
        };
        let (recorded, turn) = match recorded(start.as_ref())? {
            Some((offsets, turn)) => (Some(offsets), turn),
            None => (None, None),
        };
        // Ordered by arrival: a key's changes are in offset order only within its partition,
        // and a topic given more partitions sends a key to another one.
        if let (true, Some(r)) = (self.ordered_by_offset, &recorded) {
            let had: Vec<i32> = r.keys().copied().collect();
            let mut has = partitions.clone();
            has.sort_unstable();
            if had != has {
                return Err(ShapeError::Source(format!(
                    "{topic} has partitions {has:?}, and this table recorded {had:?}: \
                     `changes.order_by` reads the offset as a change's version, which orders a \
                     key's changes only while the key stays in one partition, and with the \
                     partitions changed a key may have moved. Re-key the topic into a new one, or \
                     write it to a table of its own"
                )));
            }
        }
        let raw = self.spec.format == KafkaFormat::Raw;
        let mut progress = Progress::default();
        let mut parts = Vec::new();
        for p in partitions {
            let at = |o| {
                self.client
                    .offset(topic, p, o, Isolation::Committed)
                    .map_err(err)
            };
            let first = at(Offset::Earliest)?.unwrap_or(0);
            let end = at(Offset::Latest)?.unwrap_or(first);
            let from = match (&recorded, self.spec.start) {
                (Some(r), _) => match r.get(&p) {
                    // A raw copy records the hole and goes on from what the topic holds.
                    Some(&o) if o < first && raw => {
                        progress.holes.push(Hole {
                            partition: p,
                            from: o,
                            to: first,
                        });
                        first
                    }
                    Some(&o) if o < first => {
                        return Err(ShapeError::PositionLost(format!(
                            "{topic}/{p}: the table read up to offset {o}, and the topic now \
                             starts at {first}: retention let {} offset(s) go before this table \
                             read them",
                            first - o
                        )))
                    }
                    // Past the end: the topic was deleted and made again under its name, or
                    // a leader that had not every record took over. Records below the end
                    // now are not the ones the table read; resuming would skip them.
                    Some(&o) if o > end => {
                        return Err(ShapeError::Source(format!(
                            "{topic}/{p}: the table read up to offset {o}, and the partition now \
                             ends at {end}: the topic was made again, or its log cut back. \
                             Write it to a table of its own"
                        )))
                    }
                    Some(&o) => o,
                    // A partition added since the last run.
                    None => first,
                },
                (None, KafkaStart::Earliest) => first,
                (None, KafkaStart::Latest) => end,
            };
            parts.push(Part {
                partition: p,
                at: from,
                end,
            });
        }
        // A bound is shared: a turn of a partition with records to read takes an equal share of
        // it, at least one record. A bound below one record each reaches only some of them in
        // a run, so the turns go on from where the last run's stopped (`first_part`).
        let open = parts.iter().filter(|p| p.at < p.end).count();
        let share = bounds
            .max_records
            .map_or(BATCH, |m| ((m as usize) / open.max(1)).max(1));
        let first = first_part(&parts, turn);
        Ok(Box::new(Drain {
            client: self.client.clone(),
            metadata: self.spec.metadata.clone(),
            raw,
            registry: self.registry.clone(),
            share,
            topic: topic.clone(),
            start: start.clone().zip(recorded),
            turn,
            took_turn: false,
            parts,
            next: first,
            buffer: Vec::new(),
            bounds,
            started: Instant::now(),
            progress,
            outcome: self.outcome.clone(),
            yielded: self.yielded.clone(),
            done: false,
        }))
    }

    fn outcome(&self) -> Option<(Option<Position>, Progress)> {
        self.outcome
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// The schemas (and, for Protobuf, the messages) the sampled values were written with, as
    /// the registry gives them: none, where what was noted cannot say which.
    fn declared(&self, sampled: &[bool]) -> Vec<Declared> {
        let Some(r) = &self.registry else {
            return Vec::new();
        };
        let versions = {
            let mut y = self.yielded.lock().unwrap_or_else(|p| p.into_inner());
            y.closed = true;
            y.sampled(sampled)
        };
        // A sample the runs cannot map is left to its values: every schema read would say
        // more than the records sampled were written with.
        let Some(versions) = versions else {
            return Vec::new();
        };
        r.lock()
            .unwrap_or_else(|p| p.into_inner())
            .declared_by(&versions)
    }

    /// The topic and the cluster's id: a table never resumes another cluster's offsets, and
    /// the brokers named to reach a cluster may change.
    fn identity(&self) -> String {
        format!("topic {} in cluster {}", self.spec.topic, self.cluster)
    }

    /// Each partition's end now, what waits past the offsets the run reached, the time of the
    /// oldest record waiting and of the newest the topic holds (both the records' own
    /// timestamps), and `retention.ms` where the topic deletes by time.
    ///
    /// The ends and what waits are the report; the times and the retention are each left
    /// unknown, with a warning, when the cluster will not say (a principal that may read the
    /// topic but not describe its configs): a report that cannot age the backlog still counts
    /// it. The oldest waiting record's time is unknown, too, where the run's position is
    /// already below what a partition holds: retention let go of records the table never had,
    /// and the next run fails on them (a `format: raw` copy records them as a hole), so no
    /// headroom is reported as if there were some.
    fn head(&self) -> Result<Option<Head>> {
        let reached = match self.outcome() {
            Some((Some(p), _)) => recorded(Some(&p))?.map(|r| r.0).unwrap_or_default(),
            _ => return Ok(None),
        };
        let topic = &self.spec.topic;
        let partitions = self
            .client
            .partitions(topic)
            .map_err(err)?
            .unwrap_or_default();
        let at = |p, o| {
            self.client
                .offset(topic, p, o, Isolation::Committed)
                .map_err(err)
        };
        let unknown = |what: &str, e: &dyn std::fmt::Display| {
            tracing::warn!("{topic}: {what} is not known: {e}");
        };
        let mut ends = BTreeMap::new();
        let (mut waiting, mut oldest, mut newest) = (0u64, None::<i64>, None::<i64>);
        // Whether the age of every partition's oldest waiting record is known: the oldest of
        // some of them is no age of the backlog.
        let (mut aged, mut newest_known) = (true, true);
        for p in partitions {
            let first = at(p, Offset::Earliest)?.unwrap_or(0);
            let end = at(p, Offset::Latest)?.unwrap_or(first);
            ends.insert(p, end);
            // A partition added since the run began is read from its start.
            let from = reached.get(&p).copied().unwrap_or(first);
            if from < end {
                waiting += (end - from) as u64;
                if from < first {
                    // Let go of before the table read it: the next run's failure.
                    aged = false;
                } else {
                    // Only a record below the end sampled counts, and nothing past it is
                    // read: what arrived since is not in what waits.
                    match self
                        .client
                        .first_before(topic, p, from, end, Isolation::Committed)
                    {
                        Ok(Some(r)) => {
                            oldest = Some(oldest.map_or(r.timestamp_ms, |o| o.min(r.timestamp_ms)));
                        }
                        // Markers or aborted records only leave nothing to age.
                        Ok(None) => {}
                        // Let go of while this looked.
                        Err(shapeshift_kafka::Error::OffsetOutOfRange { .. }) => aged = false,
                        Err(e) => {
                            unknown("the oldest waiting record's time", &e);
                            aged = false;
                        }
                    }
                }
            }
            if newest_known {
                match self
                    .client
                    .newest_before(topic, p, end, Isolation::Committed)
                {
                    Ok(Some(r)) => {
                        newest = Some(newest.map_or(r.timestamp_ms, |n| n.max(r.timestamp_ms)))
                    }
                    // None in a partition holding more offsets than the look covers: the look
                    // ran out, and this partition's newest, unknown, may be the topic's.
                    Ok(None) if end - first > shapeshift_kafka::NEWEST_LOOKBACK => {
                        unknown(
                            "the newest record's time",
                            &format!(
                                "partition {p} holds none in its last {} offsets",
                                shapeshift_kafka::NEWEST_LOOKBACK
                            ),
                        );
                        (newest, newest_known) = (None, false);
                    }
                    // A partition with no record at all, or only markers and aborted ones.
                    Ok(None) => {}
                    Err(e) => {
                        unknown("the newest record's time", &e);
                        (newest, newest_known) = (None, false);
                    }
                }
            }
        }
        let retention_ms = self.retention().unwrap_or_else(|e| {
            unknown("retention.ms", &e);
            None
        });
        Ok(Some(Head {
            position: position_of(&ends, None),
            waiting,
            oldest_waiting_ms: if aged { oldest } else { None },
            newest_ms: newest,
            retention_ms,
        }))
    }
}

/// A client's error of configuration, without its `kafka:` prefix: the spec field says where.
fn bare(e: &shapeshift_kafka::Error) -> String {
    match e {
        shapeshift_kafka::Error::Config(m) => m.clone(),
        other => other.to_string(),
    }
}

impl KafkaSource {
    /// `retention.ms`, where the topic deletes by time: `None` for a topic kept for good (-1)
    /// or compacted only, since no time then lets a record go.
    fn retention(&self) -> Result<Option<i64>> {
        let Some(configs) = self.client.topic_config(&self.spec.topic).map_err(err)? else {
            return Ok(None);
        };
        let value = |name: &str| {
            configs
                .iter()
                .find(|c| c.name == name)
                .and_then(|c| c.value.clone())
        };
        let deletes =
            value("cleanup.policy").map_or(true, |p| p.split(',').any(|x| x.trim() == "delete"));
        Ok(value("retention.ms")
            .and_then(|v| v.parse::<i64>().ok())
            .filter(|&ms| deletes && ms >= 0))
    }
}

/// Give `row` the fields `metadata` names: the record's partition, offset, key and timestamp.
/// A key is decoded with the schema its id names where `registry` reads the record and says the
/// keys are framed too ([`shapeshift_core::KafkaRegistry::keys`]); otherwise it is read as with
/// `json`, whatever its first bytes.
fn add_metadata(
    row: &mut Map<String, Value>,
    metadata: &shapeshift_core::KafkaMetadata,
    topic: &str,
    partition: i32,
    r: &shapeshift_kafka::Record,
    registry: Option<&mut Registry>,
) -> Result<()> {
    let mut registry = registry;
    for (what, name) in metadata.fields() {
        if row.contains_key(name) {
            return Err(ShapeError::Source(format!(
                "{topic}/{partition} at offset {}: the record has a field `{name}` already, which \
                 `source.kafka.metadata.{what}` names: name another",
                r.offset
            )));
        }
        let value = match what {
            "partition" => Value::from(partition),
            "offset" => Value::from(r.offset),
            "timestamp" => Value::from(r.timestamp_ms),
            _ => match (registry.as_deref_mut(), r.key.as_deref()) {
                (Some(reg), Some(key)) if reg.keys => {
                    reg.decode(Framed::Key, key)
                        .map_err(|e| at(topic, partition, r.offset, e))?
                        .1
                }
                _ => key_value(r.key.as_deref()).ok_or_else(|| {
                    ShapeError::Source(format!(
                        "{topic}/{partition} at offset {}: the key is not UTF-8 text, which \
                         `source.kafka.metadata.key` cannot give as a field",
                        r.offset
                    ))
                })?,
            },
        };
        row.insert(name.to_string(), value);
    }
    Ok(())
}

/// A key as a field: a JSON object or array as itself (Debezium's `{"id": 7}`), any other key
/// as its text, a null key as null. `None`: the key is not UTF-8.
fn key_value(key: Option<&[u8]>) -> Option<Value> {
    let Some(key) = key else {
        return Some(Value::Null);
    };
    let text = std::str::from_utf8(key).ok()?;
    if text.trim_start().starts_with(['{', '[']) {
        if let Ok(v) = serde_json::from_str::<Value>(text) {
            return Some(v);
        }
    }
    Some(Value::String(text.to_string()))
}

/// A source error that says where the record is.
fn at(topic: &str, partition: i32, offset: i64, what: String) -> ShapeError {
    ShapeError::Source(format!("{topic}/{partition} at offset {offset}: {what}"))
}

/// A record's row, for every format but `raw`: its value, a JSON object (decoded with the
/// schema its id names, where `registry` reads the record, and with the registry's number for
/// what it was read with), with the fields `metadata` asks for. `None` for a tombstone.
fn record_row(
    r: &shapeshift_kafka::Record,
    topic: &str,
    partition: i32,
    metadata: Option<&shapeshift_core::KafkaMetadata>,
    mut registry: Option<&mut Registry>,
) -> Result<Option<(Value, Option<u32>)>> {
    let Some(value) = &r.value else {
        return Ok(None);
    };
    let (version, decoded) = match registry.as_deref_mut() {
        Some(reg) => {
            let (version, v) = reg
                .decode(Framed::Value, value)
                .map_err(|e| at(topic, partition, r.offset, e))?;
            (Some(version), v)
        }
        None => (
            None,
            serde_json::from_slice::<Value>(value).map_err(|_| {
                at(
                    topic,
                    partition,
                    r.offset,
                    "the value is not a JSON object".into(),
                )
            })?,
        ),
    };
    let Value::Object(mut row) = decoded else {
        let what = match registry {
            Some(_) => "the value its schema decodes is not a record (an object), which a row is",
            None => "the value is not a JSON object",
        };
        return Err(at(topic, partition, r.offset, what.into()));
    };
    if let Some(m) = metadata {
        add_metadata(&mut row, m, topic, partition, r, registry)?;
    }
    Ok(Some((Value::Object(row), version)))
}

/// What one batch of a partition's records came to.
struct Decoded {
    rows: Vec<Value>,
    /// What the rows' values were read with ([`Registry::decode`]'s numbers), in order.
    versions: Vec<u32>,
    /// Records with no value.
    skipped: u64,
    /// Stopped for the time: the offset of the first record left.
    left: Option<i64>,
}

/// The rows `records` (one partition's, in order) make. A registry asked for a schema it has
/// not read may take a while to answer, each time, so once `past` says the run's time is up
/// (`--max-wait`) it stops before a record that would ask, though never before the first: a
/// turn always moves its partition on.
fn decode_records(
    records: &[shapeshift_kafka::Record],
    topic: &str,
    partition: i32,
    metadata: Option<&shapeshift_core::KafkaMetadata>,
    mut registry: Option<&mut Registry>,
    past: impl Fn() -> bool,
) -> Result<Decoded> {
    let mut out = Decoded {
        rows: Vec::with_capacity(records.len()),
        versions: Vec::new(),
        skipped: 0,
        left: None,
    };
    for (i, r) in records.iter().enumerate() {
        if i > 0 && registry.as_deref().is_some_and(|reg| reg.would_ask(r)) && past() {
            out.left = Some(r.offset);
            break;
        }
        match record_row(r, topic, partition, metadata, registry.as_deref_mut())? {
            Some((row, version)) => {
                out.rows.push(row);
                out.versions.extend(version);
            }
            None => out.skipped += 1,
        }
    }
    Ok(out)
}

/// A `format: raw` record as its row: where it was, its timestamp, its key and value as base64
/// (null kept apart from empty), and its headers in order, each `{"name", "value"}` with the
/// value as base64 or null.
fn raw_row(partition: i32, r: &shapeshift_kafka::Record) -> Value {
    let b64 = |b: &Option<Vec<u8>>| match b {
        Some(b) => Value::String(base64::engine::general_purpose::STANDARD.encode(b)),
        None => Value::Null,
    };
    let headers: Vec<Value> = r
        .headers
        .iter()
        .map(|(name, value)| serde_json::json!({ "name": name, "value": b64(value) }))
        .collect();
    serde_json::json!({
        "partition": partition,
        "offset": r.offset,
        "timestamp_ms": r.timestamp_ms,
        "key": b64(&r.key),
        "value": b64(&r.value),
        "headers": headers,
    })
}

/// How a record was timestamped, as Kafka names it in a topic's `message.timestamp.type`.
fn timestamp_type(t: shapeshift_kafka::TimestampType) -> &'static str {
    match t {
        shapeshift_kafka::TimestampType::Create => "CreateTime",
        shapeshift_kafka::TimestampType::LogAppend => "LogAppendTime",
    }
}

/// The partition a run's turns begin at: the first with records to read at or after the
/// recorded `turn`, going round to the lowest after the highest; the first with records where
/// no turn is recorded. Each run records the partition after the last it served, so the turns
/// go round the partitions across runs: under a bound of `m` records a run, a partition with
/// records waits for the turns of the others ahead of it: at most `n / m` runs (rounded up)
/// in a topic of `n` partitions, whatever they receive meanwhile. Fewer when fewer have
/// records and the others receive none, since a partition with nothing is passed over; one
/// that receives records just before the turn reaches it takes that turn. A run that
/// `max_wait` ends before its first turn takes none, and moves the turn on by none, so the
/// bound counts the runs that take turns.
fn first_part(parts: &[Part], turn: Option<i32>) -> usize {
    let from = turn.unwrap_or(i32::MIN);
    let at = parts
        .iter()
        .position(|p| p.partition >= from)
        .unwrap_or(parts.len());
    next_open(parts, at).unwrap_or(0)
}

/// The partition to take the next turn: the first with records to read at or after the index
/// `next` (parts are in partition order), going round. `None` when none has records left.
fn next_open(parts: &[Part], next: usize) -> Option<usize> {
    let open = |i: &usize| parts[*i].at < parts[*i].end;
    (next.min(parts.len())..parts.len())
        .find(open)
        .or_else(|| (0..parts.len()).find(open))
}

struct Part {
    partition: i32,
    /// The next offset to read.
    at: i64,
    /// Where the partition ended when the run began: the drain reads up to here.
    end: i64,
}

struct Drain {
    client: Arc<Client>,
    /// The fields each record is given.
    metadata: Option<shapeshift_core::KafkaMetadata>,
    /// `format: raw`: each record is its row, and offsets lost are a hole, not a failure.
    raw: bool,
    /// `format: avro`, `json-schema` and `protobuf`: where each record's schema is read.
    registry: Option<Arc<Mutex<Registry>>>,
    topic: String,
    /// The position the run began at, and what it records: a run that moves nothing hands it
    /// back as it was, so a position written before turns were recorded stays as written.
    start: Option<(Position, BTreeMap<i32, i64>)>,
    /// The turn the run began at, as recorded.
    turn: Option<i32>,
    /// Whether any partition took a turn: the turn moves on only then.
    took_turn: bool,
    parts: Vec<Part>,
    /// The partition to read from next, in turn.
    next: usize,
    /// Rows read and not yet handed on, last first.
    buffer: Vec<Value>,
    bounds: Bounds,
    /// A bounded run's records for each partition in one turn.
    share: usize,
    started: Instant,
    progress: Progress,
    outcome: Outcome,
    /// Where what the rows it buffers were read with is noted, in the order they are handed on.
    yielded: Arc<Mutex<Yielded>>,
    done: bool,
}

impl Drain {
    fn finish(&mut self) {
        self.done = true;
        let offsets: BTreeMap<i32, i64> = self.parts.iter().map(|p| (p.partition, p.at)).collect();
        self.progress.bounded = self.parts.iter().any(|p| p.at < p.end);
        // The partition after the last that took a turn, going round.
        let turn = if self.took_turn && !self.parts.is_empty() {
            Some(self.parts[self.next % self.parts.len()].partition)
        } else {
            self.turn
        };
        let position = match &self.start {
            Some((p, at)) if *at == offsets && turn == self.turn => p.clone(),
            _ => position_of(&offsets, turn),
        };
        *self.outcome.lock().unwrap_or_else(|p| p.into_inner()) =
            Some((Some(position), self.progress.clone()));
    }

    /// Read the next partition's next batch into the buffer. `false` when every partition has
    /// reached its end, or a bound stops the run.
    fn refill(&mut self) -> Result<bool> {
        if self
            .bounds
            .max_wait
            .is_some_and(|w| self.started.elapsed() >= w)
        {
            return Ok(false);
        }
        let Some(i) = next_open(&self.parts, self.next) else {
            return Ok(false);
        };
        // A bound is shared evenly between the partitions that had records to read when the
        // run began, at least one record a turn: a bound of a record a partition or more gives
        // each a turn before it runs out, unless `max_wait` ends the run first.
        let room = match self.bounds.max_records {
            Some(m) => {
                let left = m.saturating_sub(self.progress.new) as usize;
                left.min(self.share).min(BATCH)
            }
            None => BATCH,
        };
        // Stopped before this partition's turn: the next run begins with it.
        if room == 0 {
            return Ok(false);
        }
        self.next = i + 1;
        self.took_turn = true;
        let part = &mut self.parts[i];
        let read = match self.client.read_exact(
            &self.topic,
            part.partition,
            part.at,
            room,
            Isolation::Committed,
        ) {
            Ok(r) => r,
            Err(shapeshift_kafka::Error::OffsetOutOfRange { .. }) => {
                let first = self
                    .client
                    .offset(
                        &self.topic,
                        part.partition,
                        Offset::Earliest,
                        Isolation::Committed,
                    )
                    .map_err(err)?
                    .unwrap_or(part.at);
                // A raw copy records the hole, up to the drain's end, and goes on from there.
                if self.raw && first > part.at {
                    let to = first.min(part.end);
                    self.progress.holes.push(Hole {
                        partition: part.partition,
                        from: part.at,
                        to,
                    });
                    part.at = to;
                    self.buffer = Vec::new();
                    return Ok(true);
                }
                return Err(ShapeError::PositionLost(format!(
                    "{}/{}: retention let {} offset(s) go from {} while this run read them; \
                     nothing of this run is committed, and the next run fails the same way: the \
                     records are gone",
                    self.topic,
                    part.partition,
                    (first - part.at).max(0),
                    part.at
                )));
            }
            Err(e) => return Err(err(e)),
        };
        // Offsets let go while this read went on: the run fails here, before its position can
        // pass them, and nothing of it is committed. A raw copy keeps what it read, records
        // the hole after it (up to the drain's end), and goes on from the end of the hole.
        let mut lost_to = None;
        if read.lost {
            let first = self
                .client
                .offset(
                    &self.topic,
                    part.partition,
                    Offset::Earliest,
                    Isolation::Committed,
                )
                .map_err(err)?
                .unwrap_or(read.next);
            if self.raw && first > read.next {
                lost_to = Some(first);
            } else {
                return Err(ShapeError::PositionLost(format!(
                    "{}/{}: retention let {} offset(s) go from {} while this run read them; \
                 nothing of this run is committed, and the next run fails the same way: the \
                 records are gone",
                    self.topic,
                    part.partition,
                    (first - read.next).max(0),
                    read.next
                )));
            }
        }
        let past = read.records.last().is_some_and(|r| r.offset >= part.end);
        // At the log's end, or past the drain's, every record below the drain's end was read:
        // what lies between the last one and the end (markers, an aborted transaction) holds
        // none a reader sees.
        part.at = if read.end || past {
            part.end
        } else {
            read.next.min(part.end)
        };
        if let Some(first) = lost_to {
            let to = first.min(part.end);
            if to > part.at {
                self.progress.holes.push(Hole {
                    partition: part.partition,
                    from: part.at,
                    to,
                });
                part.at = to;
            }
        }
        let below: Vec<_> = read
            .records
            .into_iter()
            .take_while(|r| r.offset < part.end)
            .collect();
        let mut rows = Vec::with_capacity(below.len());
        let mut versions = Vec::new();
        if self.raw {
            for r in below {
                let t = timestamp_type(r.timestamp_type);
                if !self.progress.timestamp_types.iter().any(|x| x == t) {
                    self.progress.timestamp_types.push(t.to_string());
                }
                rows.push(raw_row(part.partition, &r));
            }
        } else {
            let mut registry = self
                .registry
                .as_ref()
                .map(|r| r.lock().unwrap_or_else(|p| p.into_inner()));
            let (max_wait, started) = (self.bounds.max_wait, self.started);
            let decoded = decode_records(
                &below,
                &self.topic,
                part.partition,
                self.metadata.as_ref(),
                registry.as_deref_mut(),
                || max_wait.is_some_and(|w| started.elapsed() >= w),
            )?;
            rows = decoded.rows;
            versions = decoded.versions;
            self.progress.skipped += decoded.skipped;
            // Stopped for the time: the next run reads on from the first record left.
            if let Some(at) = decoded.left {
                part.at = at;
            }
        }
        if !versions.is_empty() {
            self.yielded
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .note(&versions);
        }
        self.progress.new += rows.len() as u64;
        rows.reverse();
        self.buffer = rows;
        Ok(true)
    }
}

impl Iterator for Drain {
    type Item = Result<Value>;

    fn next(&mut self) -> Option<Result<Value>> {
        loop {
            if let Some(v) = self.buffer.pop() {
                return Some(Ok(v));
            }
            if self.done {
                return None;
            }
            match self.refill() {
                Ok(true) => continue,
                Ok(false) => {
                    self.finish();
                    return None;
                }
                Err(e) => {
                    self.done = true;
                    return Some(Err(e));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn what_waits_is_counted_against_ends_read_once() {
        use shapeshift_core::Position;
        let ends: TopicEnds = [(0, (0, 100)), (1, (50, 80)), (2, (0, 10))].into();
        let at = |v: serde_json::Value| Some(Position::At(v));
        // Partition 0 at 90, 1 at 80 (level), 2 recorded nowhere: from its start.
        assert_eq!(
            waiting_at(
                &ends,
                at(serde_json::json!({"offsets": {"0": 90, "1": 80}})).as_ref()
            )
            .unwrap(),
            20
        );
        // Below a partition's first retained offset: counted from that offset.
        assert_eq!(
            waiting_at(
                &ends,
                at(serde_json::json!({"0": 100, "1": 10, "2": 10})).as_ref()
            )
            .unwrap(),
            30
        );
        assert_eq!(waiting_at(&ends, None).unwrap(), 100 + 30 + 10);
        // Past the ends (the table applied more since they were read): nothing waits.
        assert_eq!(
            waiting_at(
                &ends,
                at(serde_json::json!({"0": 120, "1": 90, "2": 15})).as_ref()
            )
            .unwrap(),
            0
        );
    }
    use super::*;

    #[test]
    fn a_groups_lag_is_each_partitions_end_less_what_it_committed() {
        // Partition 0: 100 behind. 1: level. 2: no committed offset. 3: committed below what
        // retention kept (records it never read are gone), 75 behind. 4: committed past the
        // end (a recreated topic): not behind.
        let ranges = [
            (0, 0, 1_000),
            (1, 0, 500),
            (2, 0, 70),
            (3, 400, 450),
            (4, 0, 10),
        ];
        let committed = BTreeMap::from([(0, 900), (1, 500), (3, 400 - 25), (4, 15)]);
        let l = lag_of(&ranges, &committed);
        assert_eq!(l.lag, 100 + 75);
        let by: Vec<(Option<i64>, Option<u64>, bool)> = l
            .partitions
            .iter()
            .map(|p| (p.committed, p.lag, p.behind_retention))
            .collect();
        assert_eq!(
            by,
            [
                (Some(900), Some(100), false),
                (Some(500), Some(0), false),
                (None, None, false),
                (Some(375), Some(75), true),
                (Some(15), Some(0), false),
            ]
        );
        assert_eq!(l.without_offset(), [2]);
        assert!(!l.no_offsets());
        assert_eq!(
            (l.oldest_unread_ms, l.age_unknown.as_slice()),
            (None, &[][..]),
            "left to group_lag, which asks the cluster"
        );
        // A group with no offset anywhere reads as no lag, and says so.
        let none = lag_of(&ranges, &BTreeMap::new());
        assert_eq!((none.lag, none.no_offsets()), (0, true));
        assert!(
            !lag_of(&[], &BTreeMap::new()).no_offsets(),
            "a topic of no partitions"
        );
    }

    fn record(offset: i64, key: Option<&[u8]>) -> shapeshift_kafka::Record {
        shapeshift_kafka::Record {
            offset,
            timestamp_ms: 1_700_000_000_123,
            timestamp_type: shapeshift_kafka::TimestampType::Create,
            key: key.map(<[u8]>::to_vec),
            value: Some(b"{}".to_vec()),
            headers: Vec::new(),
        }
    }

    #[test]
    fn a_key_is_its_json_when_it_is_an_object_or_an_array_and_its_text_otherwise() {
        assert_eq!(
            key_value(Some(br#"{"id": 7}"#)),
            Some(serde_json::json!({"id": 7}))
        );
        assert_eq!(key_value(Some(b"[1,2]")), Some(serde_json::json!([1, 2])));
        // A number, or text that looks like JSON and is not, is the text it is.
        assert_eq!(key_value(Some(b"42")), Some(Value::from("42")));
        assert_eq!(
            key_value(Some(b"{not json")),
            Some(Value::from("{not json"))
        );
        assert_eq!(key_value(None), Some(Value::Null));
        assert_eq!(key_value(Some(&[0xff, 0xfe])), None);
    }

    #[test]
    fn a_record_is_given_the_fields_asked_for_and_never_loses_its_own() {
        let m = shapeshift_core::KafkaMetadata {
            partition: Some("kafka_partition".into()),
            offset: Some("kafka_offset".into()),
            key: Some("kafka_key".into()),
            timestamp: Some("kafka_ts".into()),
        };
        let mut row = Map::new();
        row.insert("id".into(), Value::from(1));
        add_metadata(&mut row, &m, "orders", 3, &record(41, Some(b"k-1")), None).unwrap();
        assert_eq!(
            Value::Object(row),
            serde_json::json!({"id": 1, "kafka_partition": 3, "kafka_offset": 41,
                               "kafka_key": "k-1", "kafka_ts": 1_700_000_000_123_i64})
        );
        // A field of that name already: the run fails, rather than overwrite the record's.
        let mut row = Map::new();
        row.insert("kafka_offset".into(), Value::from("mine"));
        let e = add_metadata(&mut row, &m, "orders", 3, &record(41, None), None)
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("orders/3 at offset 41") && e.contains("`kafka_offset` already"),
            "{e}"
        );
        let e = add_metadata(
            &mut Map::new(),
            &m,
            "orders",
            0,
            &record(9, Some(&[0xff])),
            None,
        )
        .unwrap_err()
        .to_string();
        assert!(e.contains("not UTF-8"), "{e}");
    }

    /// A registry holding the fixtures' schemas (`tests/fixtures/registry`), by id.
    fn fixture_registry(format: KafkaFormat) -> Registry {
        let avro = |text: &str| serde_json::json!({ "schema": text });
        let schemas = [
            (
                1,
                avro(include_str!("../tests/fixtures/registry/order-v1.avsc")),
            ),
            (
                2,
                avro(include_str!("../tests/fixtures/registry/order-v2.avsc")),
            ),
            (3, avro(include_str!("../tests/fixtures/registry/key.avsc"))),
            (
                4,
                serde_json::json!({
                    "schemaType": "JSON",
                    "schema": include_str!("../tests/fixtures/registry/order.schema.json"),
                }),
            ),
        ];
        Registry::fixed(format, schemas.into_iter().collect())
    }

    #[test]
    fn a_framed_record_is_its_decoded_value_with_its_key_decoded_too() {
        let mut reg = fixture_registry(KafkaFormat::Avro);
        // `registry.keys`: the topic's keys are framed too.
        reg.keys = true;
        let m = shapeshift_core::KafkaMetadata {
            key: Some("kafka_key".into()),
            offset: Some("kafka_offset".into()),
            ..Default::default()
        };
        let mut r = record(
            5,
            Some(include_bytes!("../tests/fixtures/registry/key.bin")),
        );
        r.value = Some(include_bytes!("../tests/fixtures/registry/order-v1.bin").to_vec());
        let (row, version) = record_row(&r, "orders", 2, Some(&m), Some(&mut reg))
            .unwrap()
            .unwrap();
        // The registry's number for what the value was read with: the first it read (id 1).
        assert_eq!(version, Some(0));
        assert_eq!(row["id"], 7);
        assert_eq!(row["kafka_key"], "order-7");
        assert_eq!(row["kafka_offset"], 5);
        // The key's schema is no column's: only the values' schemas are declared.
        assert_eq!(reg.declared().len(), 1);
        // With the keys framed, one that is not fails the run, as a value would.
        let mut plain = r.clone();
        plain.key = Some(b"order-7".to_vec());
        let e = record_row(&plain, "orders", 2, Some(&m), Some(&mut reg))
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("orders/2 at offset 5")
                && e.contains("the key is not framed with a schema id")
                && e.contains("`registry.keys`"),
            "{e}"
        );
        // A null key is null.
        let mut keyless = r.clone();
        keyless.key = None;
        let (row, _) = record_row(&keyless, "orders", 2, Some(&m), Some(&mut reg))
            .unwrap()
            .unwrap();
        assert_eq!(row["kafka_key"], serde_json::Value::Null);
        // Without `keys`, a key is read as with `format: json`, whatever its first bytes: a
        // `LongSerializer`'s 7 starts with a zero byte, as a frame would, and is no frame.
        reg.keys = false;
        let mut long = r.clone();
        long.key = Some(7i64.to_be_bytes().to_vec());
        let (row, _) = record_row(&long, "orders", 2, Some(&m), Some(&mut reg))
            .unwrap()
            .unwrap();
        assert_eq!(row["kafka_key"], "\0\0\0\0\0\0\0\u{7}");
        let (row, _) = record_row(&plain, "orders", 2, Some(&m), Some(&mut reg))
            .unwrap()
            .unwrap();
        assert_eq!(row["kafka_key"], "order-7");
        // A tombstone is no row.
        let mut tomb = r.clone();
        tomb.value = None;
        assert_eq!(
            record_row(&tomb, "orders", 2, Some(&m), Some(&mut reg)).unwrap(),
            None
        );
        // A value that is not framed, or framed with an id the registry has not got, fails the
        // run, naming where the record is.
        let mut json = r.clone();
        json.value = Some(br#"{"id": 1}"#.to_vec());
        let e = record_row(&json, "orders", 2, None, Some(&mut reg))
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("orders/2 at offset 5") && e.contains("not framed with a schema id"),
            "{e}"
        );
        let mut unknown = r.clone();
        unknown.value = Some(vec![0, 0, 0, 0, 9, 2]);
        let e = record_row(&unknown, "orders", 2, None, Some(&mut reg))
            .unwrap_err()
            .to_string();
        assert!(e.contains("no schema id 9"), "{e}");
        // A datum that is not a record is no row.
        let mut scalar = r.clone();
        scalar.value = Some(include_bytes!("../tests/fixtures/registry/key.bin").to_vec());
        let e = record_row(&scalar, "orders", 2, None, Some(&mut reg))
            .unwrap_err()
            .to_string();
        assert!(e.contains("is not a record"), "{e}");
        // Without a registry, the value is JSON, as it always was.
        let row = record_row(&json, "orders", 2, None, None).unwrap().unwrap();
        assert_eq!(row, (serde_json::json!({"id": 1}), None));
        let e = record_row(&r, "orders", 2, None, None)
            .unwrap_err()
            .to_string();
        assert!(e.contains("not a JSON object"), "{e}");
    }

    #[test]
    fn past_the_runs_time_a_batch_stops_before_a_record_that_would_ask_the_registry() {
        let v1 = include_bytes!("../tests/fixtures/registry/order-v1.bin");
        let v2 = include_bytes!("../tests/fixtures/registry/order-v2.bin");
        let framed = |offset: i64, value: &[u8]| {
            let mut r = record(offset, None);
            r.value = Some(value.to_vec());
            r
        };
        let batch = [
            framed(10, v1),
            framed(11, v1),
            framed(12, v2),
            framed(13, v1),
        ];
        // Time to spare: every record.
        let mut reg = fixture_registry(KafkaFormat::Avro);
        let d = decode_records(&batch, "orders", 0, None, Some(&mut reg), || false).unwrap();
        // Read with version 1, then 2 (the registry's numbers from 0, as first read).
        assert_eq!(
            (d.rows.len(), d.versions, d.left),
            (4, vec![0, 0, 1, 0], None)
        );
        // Past it: the first record is read even so (a turn moves on), and the next whose
        // schema is already read; the one that would ask is left, with all after it.
        let mut reg = fixture_registry(KafkaFormat::Avro);
        let d = decode_records(&batch, "orders", 0, None, Some(&mut reg), || true).unwrap();
        assert_eq!(
            (d.rows.len(), d.versions, d.left),
            (2, vec![0, 0], Some(12))
        );
        // Its schemas read, nothing would ask: the batch is read whole.
        let d = decode_records(&batch[..2], "orders", 0, None, Some(&mut reg), || true).unwrap();
        assert_eq!(d.left, None);
        // A key framed too asks for its own schema.
        reg.keys = true;
        let m = shapeshift_core::KafkaMetadata {
            key: Some("k".into()),
            ..Default::default()
        };
        let mut keyed = framed(20, v1);
        keyed.key = Some(include_bytes!("../tests/fixtures/registry/key.bin").to_vec());
        let d = decode_records(
            &[framed(19, v1), keyed],
            "orders",
            0,
            Some(&m),
            Some(&mut reg),
            || true,
        );
        // The first record's key is absent: with keys framed, an absent key is null.
        let d = d.unwrap();
        assert_eq!((d.rows.len(), d.left), (1, Some(20)));
        // With no registry there is nothing to wait for.
        let plain = [record(1, None), record(2, None)];
        let d = decode_records(&plain, "orders", 0, None, None, || true).unwrap();
        assert_eq!((d.rows.len(), d.left), (2, None));
    }

    #[test]
    fn only_the_schemas_of_the_values_sampled_are_declared() {
        let mut y = Yielded::default();
        // Values handed on: 1, 1, 2, 1, 3, 3.
        y.note(&[1, 1, 2]);
        y.note(&[1, 3, 3]);
        assert_eq!(y.runs, [(1, 2), (2, 1), (1, 1), (3, 2)]);
        assert_eq!(y.rows, 6);
        // Inference took the first two and the fifth; the third, of 2, the filter dropped.
        let flags = [true, true, false, false, true];
        assert_eq!(y.sampled(&flags), Some(vec![1, 3]));
        // In the order first sampled, each once.
        assert_eq!(
            y.sampled(&[false, false, false, true, true]),
            Some(vec![1, 3])
        );
        assert_eq!(y.sampled(&[false, false, true]), Some(vec![2]));
        assert_eq!(y.sampled(&[false; 6]), Some(vec![]));
        assert_eq!(y.sampled(&[]), Some(vec![]));
        // A value marked sampled that was never noted: the runs cannot say.
        assert_eq!(
            y.sampled(&[false, false, false, false, false, false, true]),
            None
        );
        assert_eq!(y.sampled(&[false; 9]), Some(vec![]));
        // Once asked, nothing more is noted.
        y.closed = true;
        y.note(&[9]);
        assert_eq!(y.rows, 6);
        // Past the most runs it notes, it stops: the values it noted still say, one past them
        // cannot.
        let mut y = Yielded::default();
        let versions: Vec<u32> = (0..=MOST_RUNS as u32).map(|i| i % 2).collect();
        y.note(&versions);
        assert!(y.closed);
        assert_eq!((y.runs.len(), y.rows), (MOST_RUNS, MOST_RUNS));
        assert_eq!(y.sampled(&[true]), Some(vec![0]));
        let mut flags = vec![false; MOST_RUNS + 1];
        flags[MOST_RUNS - 1] = true;
        assert_eq!(y.sampled(&flags), Some(vec![1]));
        flags[MOST_RUNS] = true;
        assert_eq!(y.sampled(&flags), None);
    }

    #[test]
    fn a_position_is_each_partitions_next_offset_and_the_turn_and_reads_back() {
        let offsets = BTreeMap::from([(0, 12), (1, 0), (7, 40_000_000_000)]);
        let p = position_of(&offsets, Some(7));
        assert_eq!(
            p.to_json(),
            serde_json::json!({"at": {"offsets": {"0": 12, "1": 0, "7": 40_000_000_000i64}, "turn": 7}})
        );
        let back = Position::from_json(&p.to_json()).unwrap();
        assert_eq!(
            recorded(Some(&back)).unwrap(),
            Some((offsets.clone(), Some(7)))
        );
        // No turn: left out.
        let p = position_of(&offsets, None);
        assert!(p.to_json()["at"].get("turn").is_none());
        assert_eq!(recorded(Some(&p)).unwrap(), Some((offsets, None)));
        assert_eq!(recorded(None).unwrap(), None);
        // As first written, the offsets alone: read, with no turn.
        let old = Position::from_json(&serde_json::json!({"at": {"0": 31, "1": 26}})).unwrap();
        assert_eq!(
            recorded(Some(&old)).unwrap(),
            Some((BTreeMap::from([(0, 31), (1, 26)]), None))
        );
        // Core refuses what is neither a cursor nor offsets; this reads only offsets.
        assert!(Position::from_json(&serde_json::json!({"at": [1, 2]})).is_err());
        assert!(Position::from_json(&serde_json::json!({"at": {"0": "1"}})).is_err());
        // Offsets, but not by partition number.
        let p = Position::from_json(&serde_json::json!({"at": {"x": 1}})).unwrap();
        assert!(recorded(Some(&p)).is_err());
    }

    fn parts(ends: &[i64]) -> Vec<Part> {
        (0..ends.len())
            .map(|i| Part {
                partition: i as i32,
                at: 0,
                end: ends[i],
            })
            .collect()
    }

    /// Runs of a drain bounded at `bound` records, taking its turns as `refill` does (from
    /// `first_part`, then `next_open`, a share each) and recording the turn as `finish` does.
    /// After each run, `arrive(run, parts)` adds records. The most runs in a row any partition
    /// that had records to read when a run began went without a turn.
    fn longest_wait(
        mut parts: Vec<Part>,
        bound: usize,
        runs: usize,
        mut arrive: impl FnMut(usize, &mut [Part]),
    ) -> usize {
        let mut turn = None;
        let mut waited = vec![0usize; parts.len()];
        let mut longest = 0;
        for run in 0..runs {
            let open: Vec<bool> = parts.iter().map(|p| p.at < p.end).collect();
            let share = (bound / open.iter().filter(|&&o| o).count().max(1)).max(1);
            let mut next = first_part(&parts, turn);
            let (mut left, mut took, mut served) = (bound, false, vec![false; parts.len()]);
            while let Some(i) = next_open(&parts, next) {
                let room = left.min(share);
                if room == 0 {
                    break;
                }
                let read = (room as i64).min(parts[i].end - parts[i].at);
                parts[i].at += read;
                left -= read as usize;
                served[i] = true;
                next = i + 1;
                took = true;
            }
            if took {
                turn = Some(parts[next % parts.len()].partition);
            }
            for i in 0..parts.len() {
                if open[i] {
                    waited[i] = if served[i] { 0 } else { waited[i] + 1 };
                    longest = longest.max(waited[i]);
                }
            }
            arrive(run, &mut parts);
        }
        longest
    }

    #[test]
    fn a_bound_below_one_record_a_partition_passes_none_over_and_each_waits_its_turn() {
        // Partition 0 receives two records a run, partition 1 holds one, a run reads one.
        // Beginning with the partition furthest behind, partition 1 would never be read; the
        // turn takes it next.
        assert_eq!(longest_wait(parts(&[5, 1]), 1, 50, |_, p| p[0].end += 2), 1);
        // Eight partitions, three records a run, partition 0 receiving more than that: none
        // waits more than the turns of the seven others take, three runs.
        assert!(longest_wait(parts(&[100; 8]), 3, 300, |_, p| p[0].end += 4) <= 3);
    }

    /// Partitions that receive records just before the turn reaches them each take it: a
    /// partition waits for every partition ahead of it in the round, not only for those that
    /// had records when it began to wait, and the bound is the topic's partitions, not those.
    #[test]
    fn records_arriving_ahead_of_a_waiting_partition_take_their_turns_first() {
        // Four partitions, a record a run. Partitions 0 and 3 hold one each; partition 1
        // receives one after the first run, partition 2 after the second.
        let longest = longest_wait(parts(&[1, 0, 0, 1]), 1, 6, |run, p| match run {
            0 => p[1].end += 1,
            1 => p[2].end += 1,
            _ => {}
        });
        // Partition 3 waits three runs: more than the two partitions with records at first
        // would give, within the four the topic has.
        assert_eq!(longest, 3);
        assert!(longest <= 4usize.div_ceil(1));
    }

    /// Many partition counts, bounds, starting offsets and arrivals: no partition with records
    /// waits longer than the turns go round, `n / m` runs rounded up for `n` partitions.
    #[test]
    fn a_wait_is_never_longer_than_the_turns_take_to_go_round() {
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move || {
            seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            seed >> 33
        };
        for (n, bound) in [
            (2usize, 1usize),
            (3, 1),
            (3, 2),
            (5, 2),
            (8, 1),
            (8, 3),
            (12, 5),
        ] {
            for _ in 0..200 {
                let ends: Vec<i64> = (0..n).map(|_| (next() % 40) as i64).collect();
                let mut p = parts(&ends);
                for part in &mut p {
                    part.at = (next() % 5) as i64;
                    part.end = part.end.max(part.at);
                }
                let mut arrivals: Vec<(usize, i64)> = (0..100)
                    .map(|_| ((next() % n as u64) as usize, (next() % 4) as i64))
                    .collect();
                let longest = longest_wait(p, bound, 100, |run, p| {
                    let (i, k) = arrivals[run];
                    p[i].end += k;
                    arrivals[run] = (i, 0);
                });
                assert!(
                    longest <= n.div_ceil(bound),
                    "{n} partitions, a bound of {bound}: a wait of {longest} runs"
                );
            }
        }
    }
}
