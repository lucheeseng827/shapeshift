//! A Kafka client in pure Rust, synchronous, for the reads a consumer and an auditor make.
//!
//! It finds a cluster's brokers from a bootstrap list and sends each request to the broker
//! that answers for it: metadata, offsets (earliest, latest, at a time), fetches decoded from
//! record batches, consumer groups and their committed offsets, and topic settings. A read
//! is `read_committed` unless told otherwise: an aborted transaction's records and the
//! transaction markers are left out, as a Java consumer leaves them out.
//!
//! A connection may be secured with TLS (rustls, the ring provider) and SASL `PLAIN` or
//! `SCRAM-SHA-256` / `SCRAM-SHA-512`. Batches may be compressed with gzip,
//! snappy, lz4 or zstd, all decoded in pure Rust ([`batch`]).
//!
//! **What it does not do, yet:** mutual TLS (a client certificate), OAUTHBEARER and AWS IAM;
//! message formats before v2 (Kafka 0.11). It joins no consumer group and commits no offset:
//! a caller keeps its own position.
//!
//! It speaks the versions of each request that have no tagged fields, and agrees with each
//! broker on the highest both speak (see [`api::Api::ours`]). It runs on one thread, with no
//! async runtime.
//!
//! The `write` feature adds what a test or a rig needs to make a topic to read: creating a
//! topic, producing, deleting records, and transactions. Nothing that reads needs it.

pub mod api;
pub mod batch;
mod client;
mod conn;
mod security;
pub mod wire;

pub use api::{ConfigEntry, ConfigSource};
#[cfg(feature = "write")]
pub use batch::NewRecord;
pub use batch::{Compression, Record, TimestampType};
#[cfg(feature = "write")]
pub use client::Transaction;
pub use client::{
    Client, Config, Fetched, Group, HostCheck, Isolation, Offset, Read, Topic, NEWEST_LOOKBACK,
};
pub use security::{Mechanism, Sasl, Tls};

/// What can go wrong.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// A connection could not be made, or broke, or timed out.
    Io(String),
    /// A broker answered with an error code.
    Kafka {
        api: &'static str,
        code: i16,
        /// What the request was about: a topic, a partition, a group.
        about: String,
    },
    /// An offset the partition does not hold: below its first, or past its end.
    OffsetOutOfRange {
        topic: String,
        partition: i32,
        offset: i64,
    },
    /// A response that does not read as the protocol says.
    Protocol(String),
    /// A version, format or codec this client does not speak.
    Unsupported(String),
    /// The configuration cannot work.
    Config(String),
}

pub type Result<T> = std::result::Result<T, Error>;

impl Error {
    pub(crate) fn kafka(api: api::Api, code: i16, about: Option<&str>) -> Error {
        Error::Kafka {
            api: api.name(),
            code,
            about: about.unwrap_or_default().to_string(),
        }
    }

    /// Whether the same request may succeed once the cluster has settled: a leader moving, a
    /// coordinator loading, a connection lost.
    pub fn retriable(&self) -> bool {
        match self {
            Error::Io(_) => true,
            Error::Kafka { code, .. } => {
                matches!(code, 5 | 6 | 7 | 8 | 13 | 14 | 15 | 16 | 51 | 74 | 75 | 78)
            }
            _ => false,
        }
    }
}

/// The name Kafka gives an error code, for the codes a reader meets.
pub fn code_name(code: i16) -> &'static str {
    match code {
        -1 => "UNKNOWN_SERVER_ERROR",
        0 => "NONE",
        1 => "OFFSET_OUT_OF_RANGE",
        2 => "CORRUPT_MESSAGE",
        3 => "UNKNOWN_TOPIC_OR_PARTITION",
        4 => "INVALID_FETCH_SIZE",
        5 => "LEADER_NOT_AVAILABLE",
        6 => "NOT_LEADER_OR_FOLLOWER",
        7 => "REQUEST_TIMED_OUT",
        8 => "BROKER_NOT_AVAILABLE",
        9 => "REPLICA_NOT_AVAILABLE",
        10 => "MESSAGE_TOO_LARGE",
        13 => "NETWORK_EXCEPTION",
        14 => "COORDINATOR_LOAD_IN_PROGRESS",
        15 => "COORDINATOR_NOT_AVAILABLE",
        16 => "NOT_COORDINATOR",
        17 => "INVALID_TOPIC_EXCEPTION",
        29 => "TOPIC_AUTHORIZATION_FAILED",
        30 => "GROUP_AUTHORIZATION_FAILED",
        31 => "CLUSTER_AUTHORIZATION_FAILED",
        33 => "UNSUPPORTED_SASL_MECHANISM",
        34 => "ILLEGAL_SASL_STATE",
        35 => "UNSUPPORTED_VERSION",
        36 => "TOPIC_ALREADY_EXISTS",
        37 => "INVALID_PARTITIONS",
        38 => "INVALID_REPLICATION_FACTOR",
        41 => "NOT_CONTROLLER",
        42 => "INVALID_REQUEST",
        47 => "INVALID_PRODUCER_EPOCH",
        48 => "INVALID_TXN_STATE",
        51 => "CONCURRENT_TRANSACTIONS",
        58 => "SASL_AUTHENTICATION_FAILED",
        69 => "GROUP_ID_NOT_FOUND",
        74 => "FENCED_LEADER_EPOCH",
        75 => "UNKNOWN_LEADER_EPOCH",
        78 => "OFFSET_NOT_AVAILABLE",
        _ => "an error this client does not name",
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Io(m) => write!(f, "kafka: {m}"),
            // Authentication's `about` is the broker's sentence, or this client's: it follows.
            Error::Kafka { api, code, about } if api.starts_with("Sasl") => {
                write!(f, "kafka: {api} failed with {} ({code})", code_name(*code))?;
                if !about.is_empty() {
                    write!(f, ": {about}")?;
                }
                Ok(())
            }
            Error::Kafka { api, code, about } => {
                write!(f, "kafka: {api}")?;
                if !about.is_empty() {
                    write!(f, " for {about}")?;
                }
                write!(f, " failed with {} ({code})", code_name(*code))
            }
            Error::OffsetOutOfRange {
                topic,
                partition,
                offset,
            } => write!(f, "kafka: {topic}/{partition} holds no offset {offset}"),
            Error::Protocol(m) => write!(f, "kafka: {m}"),
            Error::Unsupported(m) => write!(f, "kafka: {m}"),
            Error::Config(m) => write!(f, "kafka: {m}"),
        }
    }
}

impl std::error::Error for Error {}
