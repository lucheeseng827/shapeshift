//! The client: brokers found from a bootstrap list, each request sent to the broker that
//! answers for it, and the errors a moving cluster gives answered by finding out again.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use crate::api::{self, Api, ConfigEntry, Metadata};
use crate::batch::{self, Control, Record};
use crate::conn::Conn;
use crate::{Error, Result};

/// The furthest [`Client::newest_before`] looks back from a partition's end, in offsets: past
/// any run of transaction markers, and of aborted transactions short of this.
pub const NEWEST_LOOKBACK: i64 = 1 << 15;

/// The least a fetch asks for, in bytes. A broker sends a batch larger than asked for whole (and
/// a scan asks again, for more, when one sends nothing), so asking for little never stalls a read.
const LEAST_FETCH: i32 = 16 << 10;

/// Which record of a range a scan keeps.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Pick {
    First,
    Last,
}

/// Which brokers a client may connect to, given a host and a port. A cluster names its own
/// brokers and coordinators: this is asked of each of them, not only of the bootstrap list.
#[derive(Clone)]
pub struct HostCheck(pub std::sync::Arc<HostFn>);

/// Whether a host and port may be connected to.
pub type HostFn = dyn Fn(&str, u16) -> bool + Send + Sync;

impl std::fmt::Debug for HostCheck {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HostCheck")
    }
}

/// How to reach a cluster.
#[derive(Debug, Clone)]
pub struct Config {
    /// Bootstrap brokers, `host:port`. One that answers is enough.
    pub brokers: Vec<String>,
    /// Sent with every request, for the brokers' logs and quotas.
    pub client_id: String,
    /// How long one request, or one connection, may take.
    pub timeout: Duration,
    /// How often a request that met a passing error (a leader moving, a coordinator loading)
    /// is tried again.
    pub retries: u32,
    /// How long a fetch waits on the broker for records when there are none yet.
    pub fetch_wait: Duration,
    /// The most a fetch asks for from one partition. A batch larger than this is still
    /// returned whole.
    pub fetch_bytes: i32,
    /// The brokers this client may connect to. `None`: any.
    pub allow: Option<HostCheck>,
    /// TLS on every connection. `None`: plaintext.
    pub tls: Option<crate::Tls>,
    /// Who to authenticate as on every connection, and how. `None`: no SASL.
    pub sasl: Option<crate::Sasl>,
}

impl Config {
    pub fn new(brokers: impl IntoIterator<Item = impl Into<String>>) -> Config {
        Config {
            brokers: brokers.into_iter().map(Into::into).collect(),
            client_id: "shapeshift".into(),
            timeout: Duration::from_secs(30),
            retries: 5,
            fetch_wait: Duration::from_millis(100),
            fetch_bytes: 1 << 20,
            allow: None,
            tls: None,
            sasl: None,
        }
    }
}

/// Which records a read sees.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Isolation {
    /// What a `read_committed` consumer sees: up to the last stable offset, and nothing of an
    /// aborted transaction.
    Committed,
    /// Everything up to the high watermark.
    Uncommitted,
}

impl Isolation {
    fn code(self) -> i8 {
        match self {
            Isolation::Uncommitted => 0,
            Isolation::Committed => 1,
        }
    }
}

/// An offset to look up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Offset {
    /// The first offset still held.
    Earliest,
    /// The offset after the last record a read with this isolation may see.
    Latest,
    /// The first offset whose timestamp is at or after this time (ms since the epoch).
    Time(i64),
}

/// A topic, as the cluster describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Topic {
    pub name: String,
    /// Kafka's own (`__consumer_offsets`, `__transaction_state`).
    pub internal: bool,
    /// Ascending.
    pub partitions: Vec<i32>,
}

/// A consumer group, as a broker lists it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Group {
    pub id: String,
    /// `consumer` for consumer groups; empty for a group with offsets and no members.
    pub protocol_type: String,
}

/// What one fetch returned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fetched {
    /// The records a read with this isolation sees, at or after the offset asked for.
    pub records: Vec<Record>,
    /// The offset to fetch next: after the last whole batch returned, records or not
    /// (control markers and aborted transactions take offsets too). The offset asked for
    /// when nothing whole was returned.
    pub next: i64,
    pub high_watermark: i64,
    pub last_stable_offset: i64,
}

impl Fetched {
    /// The end for this isolation: nothing at or past it can be read yet.
    pub fn end(&self, isolation: Isolation) -> i64 {
        match isolation {
            Isolation::Committed => self.last_stable_offset,
            Isolation::Uncommitted => self.high_watermark,
        }
    }
}

/// What [`Client::read_exact`] read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Read {
    pub records: Vec<Record>,
    /// The offset to read from next: after the last record returned, or, at the end, past
    /// the markers and aborted records that follow it.
    pub next: i64,
    /// The read reached the partition's end for its isolation: there is nothing more yet.
    pub end: bool,
    /// The read stopped at `next` because the partition no longer holds it: retention let
    /// offsets go there while this read went on. What was read before them is in `records`.
    pub lost: bool,
}

/// A connection to one cluster. It is synchronous: each call waits for its answer.
pub struct Client {
    config: Config,
    state: Mutex<State>,
    /// The bytes a record of each topic's partition took on the wire in its last fetch
    /// (compressed, with its batch's share): a read asks for what the records it still wants
    /// took. Kept apart, since topics' records differ in size; none before a partition's
    /// first fetch.
    wire: Mutex<HashMap<(String, i32), u64>>,
    /// Fetch requests sent: a read's work, for a test or a diagnostic to measure.
    fetches: AtomicU64,
}

#[derive(Default)]
struct State {
    conns: HashMap<String, Conn>,
    /// Broker id → `host:port`, as metadata last said.
    brokers: BTreeMap<i32, String>,
    leaders: HashMap<(String, i32), i32>,
    coordinators: HashMap<(i8, String), String>,
    cluster_id: Option<String>,
}

impl Client {
    /// Connect to the first bootstrap broker that answers, and learn the cluster's brokers.
    pub fn connect(config: Config) -> Result<Client> {
        if config.brokers.is_empty() {
            return Err(Error::Config("no bootstrap broker is given".into()));
        }
        let client = Client {
            config,
            state: Mutex::new(State::default()),
            wire: Mutex::new(HashMap::new()),
            fetches: AtomicU64::new(0),
        };
        client.metadata(Some(&[]))?;
        Ok(client)
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    /// How many fetch requests this client has sent, retries included: what a read cost, in
    /// round trips.
    pub fn fetches(&self) -> u64 {
        self.fetches.load(Ordering::Relaxed)
    }

    /// The cluster's id, as its brokers gave it: the same whichever brokers are asked.
    pub fn cluster_id(&self) -> Option<String> {
        self.state().cluster_id.clone()
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Send `api` to the broker at `addr`, opening a connection to it if there is none. A
    /// connection that failed is dropped: what it would read next is unknown.
    fn call_at(
        &self,
        state: &mut State,
        addr: &str,
        api: Api,
        body: impl FnOnce(i16) -> Vec<u8>,
    ) -> Result<(i16, Vec<u8>)> {
        self.reach(state, addr, api)?;
        let conn = state.conns.get_mut(addr).expect("just reached");
        let v = conn.version(api)?;
        match conn.call(api, v, &body(v), self.timeout_for(api)) {
            Ok(b) => Ok((v, b)),
            Err(e) => {
                state.conns.remove(addr);
                Err(e)
            }
        }
    }

    /// Open a connection to `addr` if there is none. Nothing is sent but the handshake.
    fn reach(&self, state: &mut State, addr: &str, api: Api) -> Result<()> {
        if !state.conns.contains_key(addr) {
            let conn = Conn::open(
                addr,
                &self.config.client_id,
                self.timeout_for(api),
                self.config.allow.as_ref(),
                self.config.tls.as_ref(),
                self.config.sasl.as_ref(),
            )?;
            state.conns.insert(addr.to_string(), conn);
        }
        Ok(())
    }

    fn timeout_for(&self, api: Api) -> Duration {
        match api {
            Api::Fetch => self.config.timeout + self.config.fetch_wait,
            _ => self.config.timeout,
        }
    }

    /// Every broker to try, each once: the known ones first, then the bootstrap list.
    fn addrs(&self, state: &State) -> Vec<String> {
        let mut addrs: Vec<String> = state.conns.keys().cloned().collect();
        addrs.extend(state.brokers.values().cloned());
        addrs.extend(self.config.brokers.iter().cloned());
        let mut seen = HashSet::new();
        addrs.retain(|a| seen.insert(a.clone()));
        addrs
    }

    /// Send a read to any broker. One that cannot be reached, or answers in a way this
    /// client cannot read, is passed over for the next.
    fn call_any(
        &self,
        state: &mut State,
        api: Api,
        body: impl Fn(i16) -> Vec<u8>,
    ) -> Result<(i16, Vec<u8>)> {
        let mut last = None;
        for addr in self.addrs(state) {
            match self.call_at(state, &addr, api, &body) {
                Ok(r) => return Ok(r),
                Err(e @ (Error::Io(_) | Error::Protocol(_) | Error::Unsupported(_))) => {
                    last = Some(e)
                }
                Err(e) => return Err(e),
            }
        }
        Err(last.unwrap_or_else(|| Error::Io("no broker answered".into())))
    }

    /// Send a write to the first broker that can be reached and speaks it. Only reaching one
    /// is passed over for the next: once the write is sent, `sent` says so, and a failure on
    /// the way back goes to the caller, since it leaves unknown whether the write was done.
    #[cfg(feature = "write")]
    fn write_any(
        &self,
        state: &mut State,
        api: Api,
        body: impl Fn(i16) -> Vec<u8>,
        sent: &mut bool,
    ) -> Result<(i16, Vec<u8>)> {
        let mut last = None;
        for addr in self.addrs(state) {
            let speaks = self.reach(state, &addr, api).and_then(|()| {
                let conn = state.conns.get(&addr).expect("just reached");
                conn.version(api).map(|_| ())
            });
            match speaks {
                Ok(()) => {
                    *sent = true;
                    return self.call_at(state, &addr, api, &body);
                }
                Err(e @ (Error::Io(_) | Error::Protocol(_) | Error::Unsupported(_))) => {
                    last = Some(e)
                }
                Err(e) => return Err(e),
            }
        }
        Err(last.unwrap_or_else(|| Error::Io("no broker answered".into())))
    }

    /// Run `f`, and run it again after a passing error, with what the cluster says now.
    fn retrying<T>(&self, mut f: impl FnMut(&mut State) -> Result<T>) -> Result<T> {
        let mut wait = Duration::from_millis(50);
        let mut attempt = 0;
        loop {
            let mut state = self.state();
            match f(&mut state) {
                Err(e) if e.retriable() && attempt < self.config.retries => {
                    state.leaders.clear();
                    state.coordinators.clear();
                    drop(state);
                    std::thread::sleep(wait);
                    wait = (wait * 2).min(Duration::from_secs(2));
                    attempt += 1;
                }
                r => return r,
            }
        }
    }

    fn metadata_in(&self, state: &mut State, topics: Option<&[&str]>) -> Result<Metadata> {
        let (v, body) =
            self.call_any(state, Api::Metadata, |v| api::metadata_request(v, topics))?;
        let m = api::metadata_response(v, &body)?;
        if !m.brokers.is_empty() {
            state.brokers = m.brokers.iter().map(|b| (b.id, b.addr())).collect();
        }
        if m.cluster_id.is_some() {
            state.cluster_id = m.cluster_id.clone();
        }
        for t in &m.topics {
            for p in &t.partitions {
                if p.leader >= 0 {
                    state.leaders.insert((t.name.clone(), p.id), p.leader);
                }
            }
        }
        Ok(m)
    }

    fn metadata(&self, topics: Option<&[&str]>) -> Result<Metadata> {
        self.retrying(|s| self.metadata_in(s, topics))
    }

    /// The address of the broker that leads `topic`'s `partition`.
    fn leader(&self, state: &mut State, topic: &str, partition: i32) -> Result<String> {
        let key = (topic.to_string(), partition);
        if !state.leaders.contains_key(&key) {
            let m = self.metadata_in(state, Some(&[topic]))?;
            let t = m.topics.iter().find(|t| t.name == topic);
            match t {
                Some(t) if t.error != 0 => {
                    return Err(Error::kafka(Api::Metadata, t.error, Some(topic)))
                }
                None => return Err(Error::kafka(Api::Metadata, 3, Some(topic))),
                Some(t) => match t.partitions.iter().find(|p| p.id == partition) {
                    None => {
                        return Err(Error::kafka(
                            Api::Metadata,
                            3,
                            Some(&format!("{topic}/{partition}")),
                        ))
                    }
                    Some(p) if p.leader < 0 => {
                        return Err(Error::kafka(
                            Api::Metadata,
                            5,
                            Some(&format!("{topic}/{partition}")),
                        ))
                    }
                    Some(_) => {}
                },
            }
        }
        let id = state.leaders[&key];
        state.brokers.get(&id).cloned().ok_or_else(|| {
            Error::Protocol(format!(
                "the leader of {topic}/{partition} is broker {id}, which metadata does not list"
            ))
        })
    }

    /// Every topic, Kafka's own included (see [`Topic::internal`]).
    pub fn topics(&self) -> Result<Vec<Topic>> {
        let m = self.metadata(None)?;
        let mut out: Vec<Topic> = m
            .topics
            .into_iter()
            .filter(|t| t.error == 0)
            .map(|t| {
                let mut partitions: Vec<i32> = t.partitions.iter().map(|p| p.id).collect();
                partitions.sort_unstable();
                Topic {
                    name: t.name,
                    internal: t.internal,
                    partitions,
                }
            })
            .collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(out)
    }

    /// A topic's partitions, ascending; `None` when there is no such topic. Asking never
    /// creates it.
    pub fn partitions(&self, topic: &str) -> Result<Option<Vec<i32>>> {
        let m = self.metadata(Some(&[topic]))?;
        match m.topics.into_iter().find(|t| t.name == topic) {
            None => Ok(None),
            Some(t) if t.error == 3 => Ok(None),
            Some(t) if t.error != 0 => Err(Error::kafka(Api::Metadata, t.error, Some(topic))),
            Some(t) => {
                let mut p: Vec<i32> = t.partitions.iter().map(|p| p.id).collect();
                p.sort_unstable();
                Ok(Some(p))
            }
        }
    }

    /// An offset of `topic`'s `partition`. `None` only for [`Offset::Time`] past the last
    /// record.
    pub fn offset(
        &self,
        topic: &str,
        partition: i32,
        at: Offset,
        isolation: Isolation,
    ) -> Result<Option<i64>> {
        let ts = match at {
            Offset::Earliest => -2,
            Offset::Latest => -1,
            Offset::Time(t) => t,
        };
        self.retrying(|s| {
            let addr = self.leader(s, topic, partition)?;
            let (v, body) = self.call_at(s, &addr, Api::ListOffsets, |v| {
                api::list_offsets_request(v, isolation.code(), topic, partition, ts)
            })?;
            let (code, offset) = api::list_offsets_response(v, &body)?;
            if code != 0 {
                return Err(Error::kafka(
                    Api::ListOffsets,
                    code,
                    Some(&format!("{topic}/{partition}")),
                ));
            }
            Ok((offset >= 0).then_some(offset))
        })
    }

    /// One fetch of `topic`'s `partition` from `offset`. An offset the partition does not
    /// hold is [`Error::OffsetOutOfRange`].
    pub fn fetch(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
        isolation: Isolation,
    ) -> Result<Fetched> {
        self.fetch_sized(topic, partition, offset, isolation, self.config.fetch_bytes)
    }

    fn fetch_sized(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
        isolation: Isolation,
        bytes: i32,
    ) -> Result<Fetched> {
        let wait = self.config.fetch_wait.as_millis().min(i32::MAX as u128) as i32;
        let (top, p) = self.retrying(|s| {
            let addr = self.leader(s, topic, partition)?;
            let (v, body) = self.call_at(s, &addr, Api::Fetch, |v| {
                // Built only once the connection and its version are known, just before it is
                // sent: each one sent counts, a retry too.
                self.fetches.fetch_add(1, Ordering::Relaxed);
                api::fetch_request(
                    v,
                    wait,
                    bytes.max(1 << 20),
                    isolation.code(),
                    topic,
                    partition,
                    offset,
                    bytes,
                )
            })?;
            let (top, p) = api::fetch_response(v, &body)?;
            for code in [top, p.error] {
                match code {
                    0 => {}
                    1 => {
                        return Err(Error::OffsetOutOfRange {
                            topic: topic.into(),
                            partition,
                            offset,
                        })
                    }
                    c => {
                        return Err(Error::kafka(
                            Api::Fetch,
                            c,
                            Some(&format!("{topic}/{partition}")),
                        ))
                    }
                }
            }
            Ok((top, p))
        })?;
        let _ = top;
        let batches = batch::decode(&p.records)?;
        // A control batch's record is a marker: it took its place on the wire too.
        let decoded: usize = batches.iter().map(|b| b.records.len().max(1)).sum();
        if let Some(per) = p.records.len().checked_div(decoded) {
            self.wire
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert((topic.to_string(), partition), per.max(1) as u64);
        }
        let (records, next) = visible(batches, p.aborted, offset, isolation);
        Ok(Fetched {
            records,
            next,
            high_watermark: p.high_watermark,
            last_stable_offset: p.last_stable_offset,
        })
    }

    /// Up to `max` records of `topic`'s `partition` at offsets `>= from`, in order, and the
    /// offset to go on from. An offset the partition no longer holds, or never held, is
    /// [`Error::OffsetOutOfRange`]: nothing is skipped without saying so. A source that
    /// keeps its own position reads with this.
    pub fn read_exact(
        &self,
        topic: &str,
        partition: i32,
        from: i64,
        max: usize,
        isolation: Isolation,
    ) -> Result<Read> {
        let mut out = Vec::new();
        let mut at = from;
        let mut bytes = self.sized(topic, partition, max);
        let mut empty = 0u64;
        while out.len() < max {
            let f = match self.fetch_sized(topic, partition, at, isolation, bytes) {
                Ok(f) => f,
                // Lost after something was read: hand back what was, from where it stopped,
                // and the next read says so.
                Err(Error::OffsetOutOfRange { .. }) if at != from => {
                    return Ok(Read {
                        records: out,
                        next: at,
                        end: false,
                        lost: true,
                    })
                }
                Err(e) => return Err(e),
            };
            let end = f.end(isolation);
            let room = max - out.len();
            if f.records.len() > room {
                let kept: Vec<Record> = f.records.into_iter().take(room).collect();
                at = kept.last().expect("room is at least one").offset + 1;
                out.extend(kept);
                return Ok(Read {
                    records: out,
                    next: at,
                    end: false,
                    lost: false,
                });
            }
            out.extend(f.records);
            if f.next > at {
                at = f.next;
                bytes = self.sized(topic, partition, max - out.len());
                empty = 0;
            } else if at >= end {
                return Ok(Read {
                    records: out,
                    next: at,
                    end: true,
                    lost: false,
                });
            } else if empty < 4 {
                // Nothing came back though offsets remain below the end: a batch larger than
                // asked for, or a broker slow to have it. Ask again, for more, after a moment.
                empty += 1;
                bytes = bytes.saturating_mul(4).min(64 << 20);
                std::thread::sleep(Duration::from_millis(50 * empty));
                continue;
            } else {
                return Err(Error::Protocol(format!(
                    "{topic}/{partition} returned nothing at {at}, below its end {end}, five \
                     times, the last asking for up to {} MiB",
                    bytes >> 20
                )));
            }
            if at >= end {
                return Ok(Read {
                    records: out,
                    next: at,
                    end: true,
                    lost: false,
                });
            }
        }
        Ok(Read {
            records: out,
            next: at,
            end: false,
            lost: false,
        })
    }

    /// What a read of `records` more of `topic`'s `partition` asks a broker for: the bytes they
    /// took on the wire in its last fetch, and a quarter again, at least 16 KiB and at most
    /// `fetch_bytes`. A broker
    /// sends a batch larger than asked for whole, so asking for little never stalls a read;
    /// asking for much has records decoded, and inflated, only to be dropped: at 1 MiB a fetch,
    /// a range of 1,000 snappy records read some 50,000.
    fn sized(&self, topic: &str, partition: i32, records: usize) -> i32 {
        let most = self.config.fetch_bytes.max(LEAST_FETCH);
        let per = self
            .wire
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&(topic.to_string(), partition))
            .copied();
        let Some(per) = per else {
            return most;
        };
        let want = (records as u64).saturating_mul(per).saturating_mul(5) / 4;
        want.clamp(LEAST_FETCH as u64, most as u64) as i32
    }

    /// What a scan's first fetch asks for: for the first record, the least a fetch asks for, as
    /// the batch holding it comes whole however little is asked (a partition far behind would
    /// otherwise have `fetch_bytes` sent for one record's time); for the last, what the range
    /// took on the wire.
    fn opening(&self, topic: &str, partition: i32, records: usize, pick: Pick) -> i32 {
        match pick {
            Pick::First => LEAST_FETCH,
            Pick::Last => self.sized(topic, partition, records),
        }
    }

    /// The newest record `topic`'s `partition` holds below `end` for `isolation`: the last
    /// before it, looking back past transaction markers and aborted records, further each
    /// time, each look reading only offsets the last did not cover and none at or past `end`.
    /// `None` when it holds none, or when none is found in the last [`NEWEST_LOOKBACK`] offsets
    /// (a tail of aborted transactions that long): a report then says it does not know, rather
    /// than look on without bound or take an older record for the newest. Whatever is appended
    /// past `end` while it looks is never read, and a partition cut back below `end` (an
    /// unclean leader election) is looked through below where it ends now, inside the same
    /// lookback: the work is the lookback at most.
    pub fn newest_before(
        &self,
        topic: &str,
        partition: i32,
        end: i64,
        isolation: Isolation,
    ) -> Result<Option<Record>> {
        search_newest(
            end,
            |from, until| self.scan(topic, partition, from, until, isolation, Pick::Last),
            |at| self.offset(topic, partition, at, isolation),
        )
    }

    /// The first record `topic`'s `partition` holds at offsets in `[from, until)` for
    /// `isolation`, reading forward and never past `until`: `None` when the range holds only
    /// transaction markers, and under [`Isolation::Committed`] aborted records too (under
    /// `Uncommitted` an aborted record is a record). [`Error::OffsetOutOfRange`] when `from` is
    /// no longer held.
    pub fn first_before(
        &self,
        topic: &str,
        partition: i32,
        from: i64,
        until: i64,
        isolation: Isolation,
    ) -> Result<Option<Record>> {
        self.scan(topic, partition, from, until, isolation, Pick::First)
    }

    /// The first or the last record of `[from, until)` for `isolation`, read a fetch at a time,
    /// none past `until`: a fetch hands back whole batches, so of the one holding `until - 1`
    /// only what is below `until` counts, and the next fetch is never sent. Only the record to
    /// keep is held, however long the range.
    fn scan(
        &self,
        topic: &str,
        partition: i32,
        from: i64,
        until: i64,
        isolation: Isolation,
        pick: Pick,
    ) -> Result<Option<Record>> {
        let span = |at: i64| usize::try_from(until.saturating_sub(at)).unwrap_or(usize::MAX);
        let (mut at, mut found, mut empty) = (from, None, 0u64);
        let mut bytes = self.opening(topic, partition, span(at), pick);
        while at < until {
            let f = self.fetch_sized(topic, partition, at, isolation, bytes)?;
            let end = f.end(isolation);
            for r in f.records {
                if r.offset >= until {
                    return Ok(found);
                }
                if pick == Pick::First {
                    return Ok(Some(r));
                }
                found = Some(r);
            }
            if f.next > at {
                at = f.next;
                bytes = self.sized(topic, partition, span(at));
                empty = 0;
            } else if at >= end {
                // Nothing more can be read yet: the range ends past what the partition holds.
                break;
            } else if empty < 4 {
                // A batch larger than asked for, or a broker slow to have it: again, for more.
                empty += 1;
                bytes = bytes.saturating_mul(4).min(64 << 20);
                std::thread::sleep(Duration::from_millis(50 * empty));
            } else {
                return Err(Error::Protocol(format!(
                    "{topic}/{partition} returned nothing at {at}, below its end {end}, five \
                     times, the last asking for up to {} MiB",
                    bytes >> 20
                )));
            }
        }
        Ok(found)
    }

    /// Up to `max` records of `topic`'s `partition` at offsets `>= from`, in order: fewer
    /// only at the end. A `from` below the first offset still held reads from that offset,
    /// as a reader comparing what two sides hold now wants.
    pub fn read(
        &self,
        topic: &str,
        partition: i32,
        from: i64,
        max: usize,
        isolation: Isolation,
    ) -> Result<Vec<Record>> {
        let mut out = Vec::new();
        let mut at = from;
        loop {
            match self.read_exact(topic, partition, at, max - out.len(), isolation) {
                Ok(r) => {
                    out.extend(r.records);
                    if r.end || out.len() >= max {
                        return Ok(out);
                    }
                    // Lost offsets ahead: the next read is told so, and goes on from the start.
                    at = r.next;
                }
                Err(Error::OffsetOutOfRange { .. }) => {
                    let start = self
                        .offset(topic, partition, Offset::Earliest, isolation)?
                        .unwrap_or(at);
                    if at >= start {
                        // Past the end.
                        return Ok(out);
                    }
                    at = start;
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Every group any broker coordinates.
    pub fn groups(&self) -> Result<Vec<Group>> {
        self.retrying(|s| {
            self.metadata_in(s, Some(&[]))?;
            let addrs: Vec<String> = s.brokers.values().cloned().collect();
            let mut out = BTreeSet::new();
            for addr in addrs {
                let (v, body) = self.call_at(s, &addr, Api::ListGroups, |_| Vec::new())?;
                let (code, groups) = api::list_groups_response(v, &body)?;
                if code != 0 {
                    return Err(Error::kafka(Api::ListGroups, code, Some(&addr)));
                }
                out.extend(
                    groups
                        .into_iter()
                        .map(|(id, protocol_type)| Group { id, protocol_type }),
                );
            }
            Ok(out.into_iter().collect())
        })
    }

    /// The broker that coordinates `key` (`key_type` 0: a group; 1: a transactional id).
    fn coordinator(&self, state: &mut State, key: &str, key_type: i8) -> Result<String> {
        let k = (key_type, key.to_string());
        if let Some(a) = state.coordinators.get(&k) {
            return Ok(a.clone());
        }
        let (_, body) = self.call_any(state, Api::FindCoordinator, |_| {
            api::find_coordinator_request(key, key_type)
        })?;
        let (code, message, b) = api::find_coordinator_response(&body)?;
        if code != 0 {
            return Err(Error::kafka(
                Api::FindCoordinator,
                code,
                message.as_deref().or(Some(key)),
            ));
        }
        state.coordinators.insert(k, b.addr());
        Ok(b.addr())
    }

    /// Where `group` stands in each of `topic`'s `partitions`: the offset of the next record
    /// it will read. A partition with no committed offset is left out.
    pub fn committed(
        &self,
        group: &str,
        topic: &str,
        partitions: &[i32],
    ) -> Result<BTreeMap<i32, i64>> {
        self.retrying(|s| {
            let addr = self.coordinator(s, group, 0)?;
            let (v, body) = self.call_at(s, &addr, Api::OffsetFetch, |_| {
                api::offset_fetch_request(group, topic, partitions)
            })?;
            let (code, parts) = api::offset_fetch_response(v, &body)?;
            if code != 0 {
                return Err(Error::kafka(Api::OffsetFetch, code, Some(group)));
            }
            let mut out = BTreeMap::new();
            for (p, offset, code) in parts {
                match code {
                    0 if offset >= 0 => {
                        out.insert(p, offset);
                    }
                    0 | 3 => {}
                    c => return Err(Error::kafka(Api::OffsetFetch, c, Some(group))),
                }
            }
            Ok(out)
        })
    }

    /// Every setting of `topic`, with where each value comes from. `None` when there is no
    /// such topic.
    pub fn topic_config(&self, topic: &str) -> Result<Option<Vec<ConfigEntry>>> {
        self.retrying(|s| {
            let (v, body) = self.call_any(s, Api::DescribeConfigs, |v| {
                api::describe_configs_request(v, topic)
            })?;
            let (code, message, configs) = api::describe_configs_response(v, &body)?;
            match code {
                0 => Ok(Some(configs)),
                3 => Ok(None),
                c => Err(Error::kafka(
                    Api::DescribeConfigs,
                    c,
                    message.as_deref().or(Some(topic)),
                )),
            }
        })
    }

    /// The version of each request this client would use with the first broker it reached.
    pub fn versions(&self) -> Result<Vec<(&'static str, i16)>> {
        let mut s = self.state();
        let conn = s
            .conns
            .values_mut()
            .next()
            .ok_or_else(|| Error::Io("no broker is connected".into()))?;
        let all = [
            Api::Metadata,
            Api::ListOffsets,
            Api::Fetch,
            Api::ListGroups,
            Api::FindCoordinator,
            Api::OffsetFetch,
            Api::DescribeConfigs,
        ];
        all.iter()
            .map(|a| Ok((a.name(), conn.version(*a)?)))
            .collect()
    }
}

/// What a read with `isolation` sees of `batches`, from `from`, and the offset after the
/// last batch. With `Committed`, a transactional batch of a producer whose transaction is in
/// `aborted` is left out until that producer's abort marker; control batches never show.
fn visible(
    batches: Vec<batch::Batch>,
    mut aborted: Vec<(i64, i64)>,
    from: i64,
    isolation: Isolation,
) -> (Vec<Record>, i64) {
    aborted.sort_by_key(|a| a.1);
    let mut pending = aborted.into_iter().peekable();
    let mut aborting = HashSet::new();
    let mut out = Vec::new();
    let mut next = from;
    for b in batches {
        next = next.max(b.last_offset + 1);
        if isolation == Isolation::Committed {
            while let Some(&(producer, first)) = pending.peek() {
                if first > b.last_offset {
                    break;
                }
                aborting.insert(producer);
                pending.next();
            }
        }
        if let Some(c) = b.control {
            if c == Control::Abort {
                aborting.remove(&b.producer_id);
            }
            continue;
        }
        if isolation == Isolation::Committed && b.transactional && aborting.contains(&b.producer_id)
        {
            continue;
        }
        out.extend(b.records.into_iter().filter(|r| r.offset >= from));
    }
    (out, next)
}

// ───────────────────────────── Writes: tests and rigs only ─────────────────────────────

#[cfg(feature = "write")]
pub use write::Transaction;

#[cfg(feature = "write")]
mod write {
    use super::*;
    use crate::batch::{Compression, NewRecord, Producer};

    const TOPIC_ALREADY_EXISTS: i16 = 36;

    impl Client {
        /// Create `name` with `partitions` partitions (replication factor 1) and `configs`,
        /// and wait until each partition has a leader.
        pub fn create_topic(
            &self,
            name: &str,
            partitions: i32,
            configs: &[(&str, &str)],
        ) -> Result<()> {
            // An attempt that was sent and whose answer was lost may have made the topic: the
            // next is told it exists, and it is this call's topic (the partitions are checked
            // below). One that failed before it was sent made nothing, so a topic found after
            // it is another's, and an error.
            let mut lost = false;
            self.retrying(|s| {
                let mut sent = false;
                let answer = self.write_any(
                    s,
                    Api::CreateTopics,
                    |_| api::create_topics_request(name, partitions, 1, configs, 30_000),
                    &mut sent,
                );
                let (_, body) =
                    answer.inspect_err(|e| lost |= sent && matches!(e, Error::Io(_)))?;
                let (code, message) = api::create_topics_response(&body)?;
                if code == TOPIC_ALREADY_EXISTS && lost {
                    return Ok(());
                }
                if code != 0 {
                    return Err(Error::kafka(
                        Api::CreateTopics,
                        code,
                        message.as_deref().or(Some(name)),
                    ));
                }
                Ok(())
            })?;
            for _ in 0..100 {
                if let Some(p) = self.partitions(name)? {
                    if p.len() == partitions as usize
                        && p.iter().all(|&p| {
                            self.offset(name, p, Offset::Latest, Isolation::Uncommitted)
                                .is_ok()
                        })
                    {
                        return Ok(());
                    }
                }
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(Error::Io(format!(
                "{name} has no leader for every partition after 10 s"
            )))
        }

        /// Append `records` to `topic`'s `partition` as one batch, every replica
        /// acknowledging. The offset of the first.
        ///
        /// A send whose answer is lost is sent again, as a producer without idempotence does,
        /// so the batch can be appended twice. This writes for tests; it is no producer for a
        /// pipeline.
        pub fn produce(
            &self,
            topic: &str,
            partition: i32,
            records: &[NewRecord],
            compression: Compression,
        ) -> Result<i64> {
            let batch = batch::encode(records, compression, None)?;
            self.send(None, topic, partition, &batch)
        }

        fn send(
            &self,
            transactional_id: Option<&str>,
            topic: &str,
            partition: i32,
            batch: &[u8],
        ) -> Result<i64> {
            self.retrying(|s| {
                let addr = self.leader(s, topic, partition)?;
                let (v, body) = self.call_at(s, &addr, Api::Produce, |_| {
                    api::produce_request(transactional_id, 30_000, topic, partition, batch)
                })?;
                let (code, message, base) = api::produce_response(v, &body)?;
                if code != 0 {
                    return Err(Error::kafka(
                        Api::Produce,
                        code,
                        message.as_deref().or(Some(topic)),
                    ));
                }
                Ok(base)
            })
        }

        /// Put `group` at each `(partition, offset)` of `topic`, as an admin resets a group
        /// that has no members.
        pub fn commit(&self, group: &str, topic: &str, offsets: &[(i32, i64)]) -> Result<()> {
            self.retrying(|s| {
                let addr = self.coordinator(s, group, 0)?;
                let (v, body) = self.call_at(s, &addr, Api::OffsetCommit, |v| {
                    api::offset_commit_request(v, group, topic, offsets)
                })?;
                match api::offset_commit_response(v, &body)? {
                    0 => Ok(()),
                    code => Err(Error::kafka(Api::OffsetCommit, code, Some(group))),
                }
            })
        }

        /// Let go of every record of `topic`'s `partition` below `offset`, as retention does.
        /// The partition's new first offset.
        pub fn delete_records(&self, topic: &str, partition: i32, offset: i64) -> Result<i64> {
            self.retrying(|s| {
                let addr = self.leader(s, topic, partition)?;
                let (_, body) = self.call_at(s, &addr, Api::DeleteRecords, |_| {
                    api::delete_records_request(topic, partition, offset, 30_000)
                })?;
                let (code, low) = api::delete_records_response(&body)?;
                if code != 0 {
                    return Err(Error::kafka(Api::DeleteRecords, code, Some(topic)));
                }
                Ok(low)
            })
        }

        /// A transactional producer, `id` its transactional id. Each transaction it sends is
        /// committed or aborted with [`Transaction::end`].
        pub fn transactional(&self, id: &str) -> Result<Transaction<'_>> {
            let (producer, epoch) = self.retrying(|s| {
                let addr = self.coordinator(s, id, 1)?;
                let (_, body) = self.call_at(s, &addr, Api::InitProducerId, |_| {
                    api::init_producer_id_request(id, 60_000)
                })?;
                let (code, producer, epoch) = api::init_producer_id_response(&body)?;
                if code != 0 {
                    return Err(Error::kafka(Api::InitProducerId, code, Some(id)));
                }
                Ok((producer, epoch))
            })?;
            Ok(Transaction {
                client: self,
                id: id.to_string(),
                producer,
                epoch,
                sequences: HashMap::new(),
                added: HashSet::new(),
            })
        }
    }

    /// A transactional producer. Records sent between two [`Transaction::end`]s are one
    /// transaction.
    pub struct Transaction<'a> {
        client: &'a Client,
        id: String,
        producer: i64,
        epoch: i16,
        sequences: HashMap<(String, i32), i32>,
        added: HashSet<(String, i32)>,
    }

    impl Transaction<'_> {
        pub fn producer_id(&self) -> i64 {
            self.producer
        }

        /// Send `records` to `topic`'s `partition` in the open transaction. The offset of the
        /// first.
        pub fn send(&mut self, topic: &str, partition: i32, records: &[NewRecord]) -> Result<i64> {
            if records.is_empty() {
                return Err(Error::Config("a batch needs a record at least".into()));
            }
            let key = (topic.to_string(), partition);
            let c = self.client;
            if !self.added.contains(&key) {
                c.retrying(|s| {
                    let addr = c.coordinator(s, &self.id, 1)?;
                    let (_, body) = c.call_at(s, &addr, Api::AddPartitionsToTxn, |_| {
                        api::add_partitions_request(
                            &self.id,
                            self.producer,
                            self.epoch,
                            topic,
                            partition,
                        )
                    })?;
                    match api::add_partitions_response(&body)? {
                        0 => Ok(()),
                        code => Err(Error::kafka(Api::AddPartitionsToTxn, code, Some(&self.id))),
                    }
                })?;
                self.added.insert(key.clone());
            }
            let sequence = *self.sequences.get(&key).unwrap_or(&0);
            let batch = batch::encode(
                records,
                Compression::None,
                Some(Producer {
                    id: self.producer,
                    epoch: self.epoch,
                    sequence,
                    transactional: true,
                }),
            )?;
            let base = c.send(Some(&self.id), topic, partition, &batch)?;
            self.sequences.insert(key, sequence + records.len() as i32);
            Ok(base)
        }

        /// Commit (`true`) or abort the open transaction. The next `send` opens another.
        pub fn end(&mut self, commit: bool) -> Result<()> {
            let c = self.client;
            c.retrying(|s| {
                let addr = c.coordinator(s, &self.id, 1)?;
                let (_, body) = c.call_at(s, &addr, Api::EndTxn, |_| {
                    api::end_txn_request(&self.id, self.producer, self.epoch, commit)
                })?;
                match api::end_txn_response(&body)? {
                    0 => Ok(()),
                    code => Err(Error::kafka(Api::EndTxn, code, Some(&self.id))),
                }
            })?;
            self.added.clear();
            Ok(())
        }
    }
}

/// The search [`Client::newest_before`] makes, over what reads the last record of a range
/// (`scan(from, until)`) and what says where the partition starts or ends now (`held`): apart
/// from the client, so that a partition cut back while it is looked through can be tested.
fn search_newest(
    end: i64,
    mut scan: impl FnMut(i64, i64) -> Result<Option<Record>>,
    mut held: impl FnMut(Offset) -> Result<Option<i64>>,
) -> Result<Option<Record>> {
    // Offsets at or past `searched` (up to `end`) hold no record for the isolation.
    let mut searched = end;
    let mut back = 1i64;
    while searched > 0 && back <= NEWEST_LOOKBACK {
        let from = end.saturating_sub(back).max(0);
        let found = match scan(from, searched) {
            Ok(found) => found,
            Err(e @ Error::OffsetOutOfRange { .. }) => {
                let start = held(Offset::Earliest)?.unwrap_or(searched);
                if start >= searched {
                    return Ok(None);
                }
                if start > from {
                    // Let go of below `start`, which is inside this look: nothing below it is
                    // held, so what this finds is all there is.
                    return scan(start, searched);
                }
                // `from` is still held, so the look ran past where the partition ends now: it
                // was cut back below the end sampled, before the look or while it read (what
                // it had found is lost with the error). Look again at what is held of it,
                // then on below, no further back than the lookback from `end`.
                let last = held(Offset::Latest)?.unwrap_or(start);
                if last >= searched {
                    return Err(e);
                }
                searched = last;
                scan(from.min(last), last)?
            }
            Err(e) => return Err(e),
        };
        if found.is_some() {
            return Ok(found);
        }
        searched = searched.min(from);
        back = back.saturating_mul(8);
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::{encode, Compression, NewRecord, Producer, TimestampType};

    /// A partition modelled for [`search_newest`]: records at `0..records`, then aborted ones
    /// up to `end`; the scan numbered `cut_at` finds it cut back to `cut_to` and fails, as a
    /// fetch past the end does.
    fn modelled(
        records: i64,
        end: i64,
        cut_at: usize,
        cut_to: i64,
    ) -> (Option<i64>, Vec<(i64, i64)>) {
        let (latest, scans) = (
            std::cell::Cell::new(end),
            std::cell::RefCell::new(Vec::new()),
        );
        let rec = |offset| Record {
            offset,
            timestamp_ms: 0,
            timestamp_type: TimestampType::Create,
            key: None,
            value: None,
            headers: Vec::new(),
        };
        let got = search_newest(
            end,
            |from, until| {
                scans.borrow_mut().push((from, until));
                if scans.borrow().len() == cut_at {
                    latest.set(cut_to);
                }
                if from >= until {
                    return Ok(None);
                }
                if until > latest.get() {
                    return Err(Error::OffsetOutOfRange {
                        topic: "t".into(),
                        partition: 0,
                        offset: until - 1,
                    });
                }
                let last = until.min(records) - 1;
                Ok((last >= from).then(|| rec(last)))
            },
            |at| {
                Ok(Some(match at {
                    Offset::Earliest => 0,
                    _ => latest.get(),
                }))
            },
        )
        .unwrap();
        (got.map(|r| r.offset), scans.into_inner())
    }

    #[test]
    fn a_partition_cut_back_while_it_is_looked_through_is_looked_through_again() {
        // Untouched: the last of 70 records, below 30 aborted ones.
        assert_eq!(modelled(70, 100, usize::MAX, 0).0, Some(69));
        // Cut back to 70 during the third look, [36, 100): what is held of it, [36, 70), is
        // read again before any look further back, so the newest is still 69, not 35.
        let (got, scans) = modelled(70, 100, 3, 70);
        assert_eq!(got, Some(69), "{scans:?}");
        assert_eq!(scans[3], (36, 70), "{scans:?}");
        // Cut back below every record but the first few: found inside the lookback.
        assert_eq!(modelled(70, 100, 1, 5).0, Some(4));
        // Cut back further than the lookback reaches: none, rather than a look on down.
        let far = super::NEWEST_LOOKBACK * 2;
        assert_eq!(modelled(far, far + 10, 1, 3).0, None);
    }

    #[test]
    fn a_read_asks_for_what_the_records_it_wants_took_on_the_wire() {
        let c = Client {
            config: Config::new(["127.0.0.1:1"]),
            state: Mutex::new(State::default()),
            wire: Mutex::new(HashMap::new()),
            fetches: AtomicU64::new(0),
        };
        let learn = |topic: &str, partition, per| {
            c.wire
                .lock()
                .unwrap()
                .insert((topic.to_string(), partition), per)
        };
        // Before any fetch: the most a fetch asks for.
        assert_eq!(c.sized("t", 0, 1_000), 1 << 20);
        // 230 bytes a record: 1,000 of them and a quarter again.
        learn("t", 0, 230);
        assert_eq!(c.sized("t", 0, 1_000), 287_500);
        // Small records, or few: never less than 16 KiB. Many: never more than fetch_bytes.
        learn("t", 0, 12);
        assert_eq!(c.sized("t", 0, 100), 16 << 10);
        learn("t", 0, 4_000);
        assert_eq!(c.sized("t", 0, 10_000), 1 << 20);
        // Each partition by its own records: another topic's small ones do not shrink these.
        learn("small", 0, 12);
        learn("big", 0, 4_000);
        assert_eq!(c.sized("big", 0, 100), 500_000);
        assert_eq!(c.sized("small", 0, 100), 16 << 10);
        assert_eq!(c.sized("big", 1, 100), 1 << 20);
        // A scan for the first record asks for the least, its batch coming whole; one for the
        // last asks for what the range took.
        assert_eq!(c.opening("big", 1, 10_000, Pick::First), 16 << 10);
        assert_eq!(c.opening("big", 1, 10_000, Pick::Last), 1 << 20);
        assert_eq!(c.opening("big", 0, 100, Pick::Last), 500_000);
    }

    #[test]
    fn a_broker_the_check_refuses_is_never_connected_to() {
        // Nothing listens on port 1: a refused check must answer before any connection.
        let mut c = Config::new(["127.0.0.1:1"]);
        c.allow = Some(HostCheck(std::sync::Arc::new(|host, port| {
            host == "kafka.example.com" && port == 9092
        })));
        match Client::connect(c) {
            Err(Error::Config(m)) => assert!(m.contains("127.0.0.1:1"), "{m}"),
            Err(e) => panic!("connected, or tried to: {e}"),
            Ok(_) => panic!("connected"),
        }
    }

    /// What a fake broker does with each connection, in turn.
    #[cfg(feature = "write")]
    enum Fake {
        /// Close it at once: the handshake fails, and nothing is sent.
        Drop,
        /// Answer the handshake, take the next request, and close without an answer.
        Lose,
        /// Answer the handshake, then answer CreateTopics with this code.
        Answer(i16),
    }

    /// A broker that speaks just enough for a write: ApiVersions, then CreateTopics.
    #[cfg(feature = "write")]
    fn fake_broker(script: Vec<Fake>) -> String {
        use crate::wire::Writer;
        use std::io::{Read, Write};
        use std::net::{TcpListener, TcpStream};
        fn request(s: &mut TcpStream) -> Option<i32> {
            let mut size = [0u8; 4];
            s.read_exact(&mut size).ok()?;
            let mut frame = vec![0u8; i32::from_be_bytes(size) as usize];
            s.read_exact(&mut frame).ok()?;
            Some(i32::from_be_bytes(frame[4..8].try_into().ok()?))
        }
        fn answer(s: &mut TcpStream, correlation: i32, body: &[u8]) {
            let mut w = Writer::new();
            w.i32(body.len() as i32 + 4).i32(correlation).raw(body);
            let _ = s.write_all(&w.buf);
        }
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        std::thread::spawn(move || {
            for step in script {
                let Ok((mut s, _)) = listener.accept() else {
                    return;
                };
                if matches!(step, Fake::Drop) {
                    continue;
                }
                let Some(c) = request(&mut s) else { continue };
                let mut w = Writer::new();
                w.i16(0).array_len(2);
                w.i16(Api::ApiVersions.key()).i16(0).i16(3);
                w.i16(Api::CreateTopics.key()).i16(2).i16(4);
                w.i32(0);
                answer(&mut s, c, &w.buf);
                let Some(c) = request(&mut s) else { continue };
                if let Fake::Answer(code) = step {
                    let mut w = Writer::new();
                    w.i32(0)
                        .array_len(1)
                        .string("t")
                        .i16(code)
                        .nullable_string(None);
                    answer(&mut s, c, &w.buf);
                }
            }
        });
        addr
    }

    #[cfg(feature = "write")]
    fn unconnected(addr: &str) -> Client {
        let mut config = Config::new([addr]);
        config.timeout = Duration::from_secs(2);
        Client {
            config,
            state: Mutex::new(State::default()),
            wire: Mutex::new(HashMap::new()),
            fetches: AtomicU64::new(0),
        }
    }

    #[cfg(feature = "write")]
    #[test]
    fn a_write_says_whether_it_was_sent_before_it_failed() {
        let body = |_| api::create_topics_request("t", 1, 1, &[], 1_000);
        for (step, was_sent) in [(Fake::Drop, false), (Fake::Lose, true)] {
            let c = unconnected(&fake_broker(vec![step]));
            let mut sent = false;
            let got = c.write_any(&mut c.state(), Api::CreateTopics, body, &mut sent);
            assert!(matches!(got, Err(Error::Io(_))), "{got:?}");
            assert_eq!(sent, was_sent);
        }
    }

    #[cfg(feature = "write")]
    #[test]
    fn a_topic_found_after_an_attempt_that_was_never_sent_is_anothers() {
        // The first attempt fails at the handshake; the second is told the topic exists.
        // Nothing of this call made it, so it is an error, not this call's topic.
        let c = unconnected(&fake_broker(vec![Fake::Drop, Fake::Answer(36)]));
        match c.create_topic("t", 1, &[]) {
            Err(Error::Kafka { code: 36, .. }) => {}
            other => panic!("not refused as another's topic: {other:?}"),
        }
    }

    fn batch_at(
        base: i64,
        n: usize,
        producer: Option<Producer>,
        control: Option<i16>,
    ) -> batch::Batch {
        let records: Vec<NewRecord> = (0..n)
            .map(|i| NewRecord {
                timestamp_ms: 1,
                key: Some(match control {
                    Some(kind) => [0i16.to_be_bytes(), kind.to_be_bytes()].concat(),
                    None => format!("k{i}").into_bytes(),
                }),
                value: Some(vec![0; 6]),
                headers: Vec::new(),
            })
            .collect();
        let mut b = batch::decode(&encode(&records, Compression::None, producer).unwrap())
            .unwrap()
            .remove(0);
        b.base_offset = base;
        b.last_offset = base + n as i64 - 1;
        for (i, r) in b.records.iter_mut().enumerate() {
            r.offset = base + i as i64;
        }
        if let Some(kind) = control {
            b.control = Some(match kind {
                0 => Control::Abort,
                _ => Control::Commit,
            });
            b.records.clear();
        }
        b
    }

    #[test]
    fn a_committed_read_leaves_out_aborted_transactions_and_markers_and_moves_past_them() {
        let txn = |id| {
            Some(Producer {
                id,
                epoch: 0,
                sequence: 0,
                transactional: true,
            })
        };
        let batches = vec![
            batch_at(0, 3, None, None),      // 0..3 plain
            batch_at(3, 2, txn(7), None),    // 3..5 producer 7, aborted
            batch_at(5, 2, txn(8), None),    // 5..7 producer 8, committed
            batch_at(7, 1, txn(7), Some(0)), // 7 abort marker for 7
            batch_at(8, 1, txn(8), Some(1)), // 8 commit marker for 8
            batch_at(9, 2, txn(7), None),    // 9..11 producer 7 again, a new transaction, kept
        ];
        let (seen, next) = visible(batches.clone(), vec![(7, 3)], 0, Isolation::Committed);
        let offsets: Vec<i64> = seen.iter().map(|r| r.offset).collect();
        assert_eq!(offsets, vec![0, 1, 2, 5, 6, 9, 10]);
        assert_eq!(next, 11);

        let (all, _) = visible(batches.clone(), vec![(7, 3)], 0, Isolation::Uncommitted);
        assert_eq!(
            all.len(),
            9,
            "uncommitted sees the aborted records, never the markers"
        );

        let (from, next) = visible(batches, vec![(7, 3)], 6, Isolation::Committed);
        assert_eq!(
            from.iter().map(|r| r.offset).collect::<Vec<_>>(),
            vec![6, 9, 10]
        );
        assert_eq!(next, 11);
    }

    #[test]
    fn a_fetch_of_markers_only_still_moves_on() {
        let txn = Some(Producer {
            id: 3,
            epoch: 0,
            sequence: 0,
            transactional: true,
        });
        let (seen, next) = visible(
            vec![batch_at(40, 1, txn, Some(1))],
            Vec::new(),
            40,
            Isolation::Committed,
        );
        assert!(seen.is_empty());
        assert_eq!(next, 41);
        let (seen, next) = visible(Vec::new(), Vec::new(), 40, Isolation::Committed);
        assert!(seen.is_empty());
        assert_eq!(next, 40, "nothing whole: the offset asked for");
    }
}
