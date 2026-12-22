//! The requests this client makes, each at a range of versions with no tagged fields, and
//! their responses. Each function writes or reads one version's layout; which version is used
//! is agreed with the broker when a connection opens (`Conn::version`).

use crate::wire::{Reader, Writer};
use crate::{Error, Result};

/// A request this client makes, and the versions of it this client speaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Api {
    Produce,
    Fetch,
    ListOffsets,
    Metadata,
    OffsetCommit,
    OffsetFetch,
    FindCoordinator,
    ListGroups,
    ApiVersions,
    CreateTopics,
    DeleteRecords,
    InitProducerId,
    AddPartitionsToTxn,
    EndTxn,
    DescribeConfigs,
    SaslHandshake,
    SaslAuthenticate,
}

impl Api {
    pub fn key(self) -> i16 {
        match self {
            Api::Produce => 0,
            Api::Fetch => 1,
            Api::ListOffsets => 2,
            Api::Metadata => 3,
            Api::OffsetCommit => 8,
            Api::OffsetFetch => 9,
            Api::FindCoordinator => 10,
            Api::ListGroups => 16,
            Api::ApiVersions => 18,
            Api::CreateTopics => 19,
            Api::DeleteRecords => 21,
            Api::InitProducerId => 22,
            Api::AddPartitionsToTxn => 24,
            Api::EndTxn => 26,
            Api::DescribeConfigs => 32,
            Api::SaslHandshake => 17,
            Api::SaslAuthenticate => 36,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Api::Produce => "Produce",
            Api::Fetch => "Fetch",
            Api::ListOffsets => "ListOffsets",
            Api::Metadata => "Metadata",
            Api::OffsetCommit => "OffsetCommit",
            Api::OffsetFetch => "OffsetFetch",
            Api::FindCoordinator => "FindCoordinator",
            Api::ListGroups => "ListGroups",
            Api::ApiVersions => "ApiVersions",
            Api::CreateTopics => "CreateTopics",
            Api::DeleteRecords => "DeleteRecords",
            Api::InitProducerId => "InitProducerId",
            Api::AddPartitionsToTxn => "AddPartitionsToTxn",
            Api::EndTxn => "EndTxn",
            Api::DescribeConfigs => "DescribeConfigs",
            Api::SaslHandshake => "SaslHandshake",
            Api::SaslAuthenticate => "SaslAuthenticate",
        }
    }

    /// The lowest and highest version this client speaks: the last without tagged fields, and
    /// a lowest that every broker since Kafka 2.1 offers (Kafka 4.0 dropped the older ones).
    /// Metadata starts at v4, the first that can ask not to create a topic it names.
    pub fn ours(self) -> (i16, i16) {
        match self {
            Api::Produce => (3, 8),
            Api::Fetch => (4, 11),
            Api::ListOffsets => (2, 5),
            Api::Metadata => (4, 8),
            Api::OffsetCommit => (2, 7),
            Api::OffsetFetch => (1, 5),
            Api::FindCoordinator => (1, 2),
            Api::ListGroups => (0, 2),
            Api::ApiVersions => (1, 1),
            Api::CreateTopics => (2, 4),
            Api::DeleteRecords => (0, 1),
            Api::InitProducerId => (0, 1),
            Api::AddPartitionsToTxn => (0, 2),
            Api::EndTxn => (0, 2),
            Api::DescribeConfigs => (1, 3),
            // v1: the exchange that follows is framed as SaslAuthenticate requests.
            Api::SaslHandshake => (1, 1),
            Api::SaslAuthenticate => (0, 1),
        }
    }
}

/// A request a broker knows: its key, and its lowest and highest version.
pub type ApiRange = (i16, i16, i16);

/// ApiVersions v1: the error, and each request the broker knows with its version range.
pub fn api_versions(body: &[u8]) -> Result<(i16, Vec<ApiRange>)> {
    let mut r = Reader::new(body);
    let code = r.i16()?;
    let apis = r.array_of(|r| Ok((r.i16()?, r.i16()?, r.i16()?)))?;
    Ok((code, apis))
}

// ───────────────────────────── Metadata ─────────────────────────────

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Broker {
    pub id: i32,
    pub host: String,
    pub port: i32,
}

impl Broker {
    pub fn addr(&self) -> String {
        if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionMeta {
    pub error: i16,
    pub id: i32,
    pub leader: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicMeta {
    pub error: i16,
    pub name: String,
    pub internal: bool,
    pub partitions: Vec<PartitionMeta>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Metadata {
    pub brokers: Vec<Broker>,
    /// The cluster's id, which stays when its brokers change.
    pub cluster_id: Option<String>,
    pub topics: Vec<TopicMeta>,
}

/// Metadata v4–v8. `None` asks for every topic; a topic named is never created.
pub fn metadata_request(v: i16, topics: Option<&[&str]>) -> Vec<u8> {
    let mut w = Writer::new();
    match topics {
        None => {
            w.null_array();
        }
        Some(t) => {
            w.array_len(t.len());
            for name in t {
                w.string(name);
            }
        }
    }
    w.bool(false);
    if v >= 8 {
        w.bool(false).bool(false);
    }
    w.buf
}

pub fn metadata_response(v: i16, body: &[u8]) -> Result<Metadata> {
    let mut r = Reader::new(body);
    let _throttle = r.i32()?;
    let brokers = r.array_of(|r| {
        let b = Broker {
            id: r.i32()?,
            host: r.string()?,
            port: r.i32()?,
        };
        let _rack = r.nullable_string()?;
        Ok(b)
    })?;
    let cluster_id = r.nullable_string()?;
    let _controller = r.i32()?;
    let topics = r.array_of(|r| {
        let error = r.i16()?;
        let name = r.string()?;
        let internal = r.bool()?;
        let partitions = r.array_of(|r| {
            let p = PartitionMeta {
                error: r.i16()?,
                id: r.i32()?,
                leader: r.i32()?,
            };
            if v >= 7 {
                let _epoch = r.i32()?;
            }
            let _replicas = r.array_of(|r| r.i32())?;
            let _isr = r.array_of(|r| r.i32())?;
            if v >= 5 {
                let _offline = r.array_of(|r| r.i32())?;
            }
            Ok(p)
        })?;
        if v >= 8 {
            let _ops = r.i32()?;
        }
        Ok(TopicMeta {
            error,
            name,
            internal,
            partitions,
        })
    })?;
    Ok(Metadata {
        brokers,
        cluster_id,
        topics,
    })
}

// ───────────────────────────── ListOffsets ─────────────────────────────

/// ListOffsets v2–v5 for one partition. `timestamp`: -2 the earliest, -1 the latest (the last
/// stable offset when reading committed), or a time.
pub fn list_offsets_request(
    v: i16,
    isolation: i8,
    topic: &str,
    partition: i32,
    timestamp: i64,
) -> Vec<u8> {
    let mut w = Writer::new();
    w.i32(-1)
        .i8(isolation)
        .array_len(1)
        .string(topic)
        .array_len(1);
    w.i32(partition);
    if v >= 4 {
        w.i32(-1);
    }
    w.i64(timestamp);
    w.buf
}

/// The partition's error and offset (-1: none at that time).
pub fn list_offsets_response(v: i16, body: &[u8]) -> Result<(i16, i64)> {
    let mut r = Reader::new(body);
    let _throttle = r.i32()?;
    let mut out = None;
    r.array_of(|r| {
        let _name = r.string()?;
        r.array_of(|r| {
            let _p = r.i32()?;
            let code = r.i16()?;
            let _ts = r.i64()?;
            let offset = r.i64()?;
            if v >= 4 {
                let _epoch = r.i32()?;
            }
            out.get_or_insert((code, offset));
            Ok(())
        })
    })?;
    out.ok_or_else(|| Error::Protocol("ListOffsets answered for no partition".into()))
}

// ───────────────────────────── Fetch ─────────────────────────────

#[derive(Debug, Clone, Default)]
pub struct FetchPartition {
    pub error: i16,
    pub high_watermark: i64,
    pub last_stable_offset: i64,
    /// -1 before v5.
    pub log_start_offset: i64,
    /// (producer id, first offset) of each aborted transaction in what was returned.
    pub aborted: Vec<(i64, i64)>,
    pub records: Vec<u8>,
}

/// Fetch v4–v11, one partition, with no fetch session.
#[allow(clippy::too_many_arguments)]
pub fn fetch_request(
    v: i16,
    max_wait_ms: i32,
    max_bytes: i32,
    isolation: i8,
    topic: &str,
    partition: i32,
    offset: i64,
    partition_max_bytes: i32,
) -> Vec<u8> {
    let mut w = Writer::new();
    w.i32(-1)
        .i32(max_wait_ms)
        .i32(1)
        .i32(max_bytes)
        .i8(isolation);
    if v >= 7 {
        w.i32(0).i32(-1);
    }
    w.array_len(1).string(topic).array_len(1).i32(partition);
    if v >= 9 {
        w.i32(-1);
    }
    w.i64(offset);
    if v >= 5 {
        w.i64(-1);
    }
    w.i32(partition_max_bytes);
    if v >= 7 {
        w.array_len(0);
    }
    if v >= 11 {
        w.string("");
    }
    w.buf
}

/// The response's own error (v7+; 0 before), and the one partition's.
pub fn fetch_response(v: i16, body: &[u8]) -> Result<(i16, FetchPartition)> {
    let mut r = Reader::new(body);
    let _throttle = r.i32()?;
    let mut top = 0;
    if v >= 7 {
        top = r.i16()?;
        let _session = r.i32()?;
    }
    let mut out = None;
    r.array_of(|r| {
        let _topic = r.string()?;
        r.array_of(|r| {
            let _p = r.i32()?;
            let mut p = FetchPartition {
                error: r.i16()?,
                high_watermark: r.i64()?,
                last_stable_offset: r.i64()?,
                log_start_offset: -1,
                ..FetchPartition::default()
            };
            if v >= 5 {
                p.log_start_offset = r.i64()?;
            }
            p.aborted = r.array_of(|r| Ok((r.i64()?, r.i64()?)))?;
            if v >= 11 {
                let _replica = r.i32()?;
            }
            p.records = r.nullable_bytes()?.unwrap_or_default().to_vec();
            out.get_or_insert(p);
            Ok(())
        })
    })?;
    match out {
        Some(p) => Ok((top, p)),
        None if top != 0 => Ok((top, FetchPartition::default())),
        None => Err(Error::Protocol("Fetch answered for no partition".into())),
    }
}

// ───────────────────────────── Groups ─────────────────────────────

/// ListGroups v0–v2: the error, and each group with its protocol type.
pub fn list_groups_response(v: i16, body: &[u8]) -> Result<(i16, Vec<(String, String)>)> {
    let mut r = Reader::new(body);
    if v >= 1 {
        let _throttle = r.i32()?;
    }
    let code = r.i16()?;
    let groups = r.array_of(|r| Ok((r.string()?, r.string()?)))?;
    Ok((code, groups))
}

/// FindCoordinator v1–v2. `key_type`: 0 a group, 1 a transactional id.
pub fn find_coordinator_request(key: &str, key_type: i8) -> Vec<u8> {
    let mut w = Writer::new();
    w.string(key).i8(key_type);
    w.buf
}

/// The error, its message, and the coordinator.
pub fn find_coordinator_response(body: &[u8]) -> Result<(i16, Option<String>, Broker)> {
    let mut r = Reader::new(body);
    let _throttle = r.i32()?;
    let code = r.i16()?;
    let message = r.nullable_string()?;
    let b = Broker {
        id: r.i32()?,
        host: r.string()?,
        port: r.i32()?,
    };
    Ok((code, message, b))
}

/// OffsetFetch v1–v5 for one topic's partitions.
pub fn offset_fetch_request(group: &str, topic: &str, partitions: &[i32]) -> Vec<u8> {
    let mut w = Writer::new();
    w.string(group)
        .array_len(1)
        .string(topic)
        .array_len(partitions.len());
    for p in partitions {
        w.i32(*p);
    }
    w.buf
}

/// One partition's place in a group: (partition, committed offset or -1, error).
pub type Committed = (i32, i64, i16);

/// The group's error (v2+; 0 before), and each partition's committed offset (-1: none) and
/// error.
pub fn offset_fetch_response(v: i16, body: &[u8]) -> Result<(i16, Vec<Committed>)> {
    let mut r = Reader::new(body);
    if v >= 3 {
        let _throttle = r.i32()?;
    }
    let mut out = Vec::new();
    r.array_of(|r| {
        let _name = r.string()?;
        r.array_of(|r| {
            let p = r.i32()?;
            let offset = r.i64()?;
            if v >= 5 {
                let _epoch = r.i32()?;
            }
            let _meta = r.nullable_string()?;
            let code = r.i16()?;
            out.push((p, offset, code));
            Ok(())
        })
    })?;
    let code = if v >= 2 { r.i16()? } else { 0 };
    Ok((code, out))
}

// ───────────────────────────── DescribeConfigs ─────────────────────────────

/// Where a setting's value comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigSource {
    /// Set on the topic itself.
    Topic,
    /// Set on a broker, dynamically.
    DynamicBroker,
    /// Set as the default for every broker, dynamically.
    DynamicDefaultBroker,
    /// In a broker's configuration file.
    StaticBroker,
    /// Kafka's own default.
    Default,
    Other(i8),
}

impl ConfigSource {
    fn of(code: i8) -> ConfigSource {
        match code {
            1 => ConfigSource::Topic,
            2 => ConfigSource::DynamicBroker,
            3 => ConfigSource::DynamicDefaultBroker,
            4 => ConfigSource::StaticBroker,
            5 => ConfigSource::Default,
            n => ConfigSource::Other(n),
        }
    }
}

/// One of a topic's settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigEntry {
    pub name: String,
    /// `None` for a sensitive setting, whose value is never sent.
    pub value: Option<String>,
    pub source: ConfigSource,
    pub sensitive: bool,
}

/// DescribeConfigs v1–v3 for one topic.
pub fn describe_configs_request(v: i16, topic: &str) -> Vec<u8> {
    let mut w = Writer::new();
    w.array_len(1).i8(2).string(topic).null_array().bool(false);
    if v >= 3 {
        w.bool(false);
    }
    w.buf
}

pub fn describe_configs_response(
    v: i16,
    body: &[u8],
) -> Result<(i16, Option<String>, Vec<ConfigEntry>)> {
    let mut r = Reader::new(body);
    let _throttle = r.i32()?;
    let mut out = None;
    r.array_of(|r| {
        let code = r.i16()?;
        let message = r.nullable_string()?;
        let _type = r.i8()?;
        let _name = r.string()?;
        let configs = r.array_of(|r| {
            let name = r.string()?;
            let value = r.nullable_string()?;
            let _read_only = r.bool()?;
            let source = ConfigSource::of(r.i8()?);
            let sensitive = r.bool()?;
            r.array_of(|r| {
                let _n = r.string()?;
                let _v = r.nullable_string()?;
                let _s = r.i8()?;
                Ok(())
            })?;
            if v >= 3 {
                let _type = r.i8()?;
                let _doc = r.nullable_string()?;
            }
            Ok(ConfigEntry {
                name,
                value,
                source,
                sensitive,
            })
        })?;
        out.get_or_insert((code, message, configs));
        Ok(())
    })?;
    out.ok_or_else(|| Error::Protocol("DescribeConfigs answered for no resource".into()))
}

// ───────────────────────────── Writes (tests and rigs) ─────────────────────────────

/// Produce v3–v8: one batch to one partition.
#[cfg(feature = "write")]
pub fn produce_request(
    transactional_id: Option<&str>,
    timeout_ms: i32,
    topic: &str,
    partition: i32,
    batch: &[u8],
) -> Vec<u8> {
    let mut w = Writer::new();
    w.nullable_string(transactional_id)
        .i16(-1)
        .i32(timeout_ms)
        .array_len(1)
        .string(topic)
        .array_len(1)
        .i32(partition)
        .bytes(batch);
    w.buf
}

/// The partition's error, its message (v8+), and the batch's first offset.
#[cfg(feature = "write")]
pub fn produce_response(v: i16, body: &[u8]) -> Result<(i16, Option<String>, i64)> {
    let mut r = Reader::new(body);
    let mut out = None;
    r.array_of(|r| {
        let _name = r.string()?;
        r.array_of(|r| {
            let _p = r.i32()?;
            let code = r.i16()?;
            let base = r.i64()?;
            let _append_time = r.i64()?;
            if v >= 5 {
                let _start = r.i64()?;
            }
            let mut message = None;
            if v >= 8 {
                r.array_of(|r| {
                    let _i = r.i32()?;
                    let _m = r.nullable_string()?;
                    Ok(())
                })?;
                message = r.nullable_string()?;
            }
            out.get_or_insert((code, message, base));
            Ok(())
        })
    })?;
    out.ok_or_else(|| Error::Protocol("Produce answered for no partition".into()))
}

/// OffsetCommit v2–v7: put `group` at `offset` in each partition, as an admin does for a
/// group with no members.
#[cfg(feature = "write")]
pub fn offset_commit_request(v: i16, group: &str, topic: &str, offsets: &[(i32, i64)]) -> Vec<u8> {
    let mut w = Writer::new();
    w.string(group).i32(-1).string("");
    if v >= 7 {
        w.nullable_string(None);
    }
    if v <= 4 {
        w.i64(-1);
    }
    w.array_len(1).string(topic).array_len(offsets.len());
    for (p, o) in offsets {
        w.i32(*p).i64(*o);
        if v >= 6 {
            w.i32(-1);
        }
        w.nullable_string(None);
    }
    w.buf
}

/// The first partition error, or 0.
#[cfg(feature = "write")]
pub fn offset_commit_response(v: i16, body: &[u8]) -> Result<i16> {
    let mut r = Reader::new(body);
    if v >= 3 {
        let _throttle = r.i32()?;
    }
    let mut first = 0;
    r.array_of(|r| {
        let _name = r.string()?;
        r.array_of(|r| {
            let _p = r.i32()?;
            let code = r.i16()?;
            if first == 0 {
                first = code;
            }
            Ok(())
        })
    })?;
    Ok(first)
}

/// CreateTopics v2–v4: one topic, replication factor 1 unless told.
#[cfg(feature = "write")]
pub fn create_topics_request(
    name: &str,
    partitions: i32,
    replication: i16,
    configs: &[(&str, &str)],
    timeout_ms: i32,
) -> Vec<u8> {
    let mut w = Writer::new();
    w.array_len(1)
        .string(name)
        .i32(partitions)
        .i16(replication)
        .array_len(0)
        .array_len(configs.len());
    for (k, v) in configs {
        w.string(k).nullable_string(Some(v));
    }
    w.i32(timeout_ms).bool(false);
    w.buf
}

#[cfg(feature = "write")]
pub fn create_topics_response(body: &[u8]) -> Result<(i16, Option<String>)> {
    let mut r = Reader::new(body);
    let _throttle = r.i32()?;
    let mut out = None;
    r.array_of(|r| {
        let _name = r.string()?;
        let code = r.i16()?;
        let message = r.nullable_string()?;
        out.get_or_insert((code, message));
        Ok(())
    })?;
    out.ok_or_else(|| Error::Protocol("CreateTopics answered for no topic".into()))
}

/// DeleteRecords v0–v1: let go of everything below `offset`.
#[cfg(feature = "write")]
pub fn delete_records_request(
    topic: &str,
    partition: i32,
    offset: i64,
    timeout_ms: i32,
) -> Vec<u8> {
    let mut w = Writer::new();
    w.array_len(1)
        .string(topic)
        .array_len(1)
        .i32(partition)
        .i64(offset)
        .i32(timeout_ms);
    w.buf
}

/// The partition's error and its new first offset.
#[cfg(feature = "write")]
pub fn delete_records_response(body: &[u8]) -> Result<(i16, i64)> {
    let mut r = Reader::new(body);
    let _throttle = r.i32()?;
    let mut out = None;
    r.array_of(|r| {
        let _name = r.string()?;
        r.array_of(|r| {
            let _p = r.i32()?;
            let low = r.i64()?;
            let code = r.i16()?;
            out.get_or_insert((code, low));
            Ok(())
        })
    })?;
    out.ok_or_else(|| Error::Protocol("DeleteRecords answered for no partition".into()))
}

/// InitProducerId v0–v1.
#[cfg(feature = "write")]
pub fn init_producer_id_request(transactional_id: &str, timeout_ms: i32) -> Vec<u8> {
    let mut w = Writer::new();
    w.nullable_string(Some(transactional_id)).i32(timeout_ms);
    w.buf
}

/// The error, the producer id and its epoch.
#[cfg(feature = "write")]
pub fn init_producer_id_response(body: &[u8]) -> Result<(i16, i64, i16)> {
    let mut r = Reader::new(body);
    let _throttle = r.i32()?;
    Ok((r.i16()?, r.i64()?, r.i16()?))
}

/// AddPartitionsToTxn v0–v2: one partition.
#[cfg(feature = "write")]
pub fn add_partitions_request(
    id: &str,
    producer: i64,
    epoch: i16,
    topic: &str,
    partition: i32,
) -> Vec<u8> {
    let mut w = Writer::new();
    w.string(id)
        .i64(producer)
        .i16(epoch)
        .array_len(1)
        .string(topic)
        .array_len(1)
        .i32(partition);
    w.buf
}

/// The one partition's error.
#[cfg(feature = "write")]
pub fn add_partitions_response(body: &[u8]) -> Result<i16> {
    let mut r = Reader::new(body);
    let _throttle = r.i32()?;
    let mut out = None;
    r.array_of(|r| {
        let _name = r.string()?;
        r.array_of(|r| {
            let _p = r.i32()?;
            out.get_or_insert(r.i16()?);
            Ok(())
        })
    })?;
    out.ok_or_else(|| Error::Protocol("AddPartitionsToTxn answered for no partition".into()))
}

/// EndTxn v0–v2.
#[cfg(feature = "write")]
pub fn end_txn_request(id: &str, producer: i64, epoch: i16, commit: bool) -> Vec<u8> {
    let mut w = Writer::new();
    w.string(id).i64(producer).i16(epoch).bool(commit);
    w.buf
}

#[cfg(feature = "write")]
pub fn end_txn_response(body: &[u8]) -> Result<i16> {
    let mut r = Reader::new(body);
    let _throttle = r.i32()?;
    r.i16()
}

// ───────────────────────────── SASL ─────────────────────────────

/// SaslHandshake v1: the mechanism this client will use.
pub fn sasl_handshake_request(mechanism: &str) -> Vec<u8> {
    let mut w = Writer::new();
    w.string(mechanism);
    w.buf
}

/// The error, and the mechanisms the broker offers.
pub fn sasl_handshake_response(body: &[u8]) -> Result<(i16, Vec<String>)> {
    let mut r = Reader::new(body);
    let code = r.i16()?;
    let offered = r.array_of(|r| r.string())?;
    Ok((code, offered))
}

/// SaslAuthenticate v0–v1: one message of the mechanism's exchange.
pub fn sasl_authenticate_request(auth: &[u8]) -> Vec<u8> {
    let mut w = Writer::new();
    w.bytes(auth);
    w.buf
}

/// The error, its message, and the broker's reply in the exchange.
pub fn sasl_authenticate_response(body: &[u8]) -> Result<(i16, Option<String>, Vec<u8>)> {
    let mut r = Reader::new(body);
    let code = r.i16()?;
    let message = r.nullable_string()?;
    let auth = r.nullable_bytes()?.unwrap_or_default().to_vec();
    // v1 adds the session's lifetime, which a connection held for one run does not need.
    Ok((code, message, auth))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_metadata_request_names_its_topics_and_never_creates_them() {
        let b = metadata_request(5, Some(&["orders"]));
        let mut r = Reader::new(&b);
        assert_eq!(r.array_of(|r| r.string()).unwrap(), vec!["orders"]);
        assert!(!r.bool().unwrap(), "allow_auto_topic_creation is false");
        assert_eq!(r.remaining(), 0);
        assert_eq!(metadata_request(8, None).len(), 4 + 3);
    }

    #[test]
    fn a_fetch_request_has_each_versions_fields() {
        // v4: 4 header ints and the isolation, a topic, a partition and its offset and size.
        let v4 = fetch_request(4, 50, 1 << 20, 1, "t", 0, 42, 1 << 20);
        assert_eq!(v4.len(), 4 * 4 + 1 + 4 + (2 + 1) + 4 + 4 + 8 + 4);
        // v11 adds a session (8), a leader epoch (4), a log start (8), forgotten topics (4)
        // and a rack (2).
        let v11 = fetch_request(11, 50, 1 << 20, 1, "t", 0, 42, 1 << 20);
        assert_eq!(v11.len(), v4.len() + 8 + 4 + 8 + 4 + 2);
    }

    #[test]
    fn a_fetch_response_reads_back() {
        for v in [4, 5, 7, 11] {
            let mut w = Writer::new();
            w.i32(0);
            if v >= 7 {
                w.i16(0).i32(0);
            }
            w.array_len(1).string("t").array_len(1);
            w.i32(0).i16(0).i64(100).i64(90);
            if v >= 5 {
                w.i64(3);
            }
            w.array_len(1).i64(7).i64(50);
            if v >= 11 {
                w.i32(-1);
            }
            w.bytes(b"xyz");
            let (top, p) = fetch_response(v, &w.buf).unwrap();
            assert_eq!(top, 0);
            assert_eq!((p.high_watermark, p.last_stable_offset), (100, 90));
            assert_eq!(p.log_start_offset, if v >= 5 { 3 } else { -1 });
            assert_eq!(p.aborted, vec![(7, 50)]);
            assert_eq!(p.records, b"xyz");
        }
    }
}
