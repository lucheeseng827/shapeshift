//! A referee for moving a live stream from one engine to another.
//!
//! When a topic is copied to a new cluster (or to a new version of the same one), something
//! has to say when the copy is sound and the old side can go. This crate is that: it copies
//! nothing and serves no client. It reads both sides and rules.
//!
//! ```text
//!   old side ──┐                       ┌── new side
//!              ▼                       ▼
//!           [ Log ]                 [ Log ]        read-only: no method writes
//!              └──────────┬───────────┘
//!                         ▼
//!        bounds ─▶ plan ─▶ compare ─▶ groups, schemas, settings ─▶ fence ─▶ verdict
//!                         │
//!                         ▼
//!                    [ Journal ]                    the only state: one file
//! ```
//!
//! - **Durable.** Every step that counts is one line appended to a journal and synced before
//!   the run moves on. A check that is killed resumes where its journal ends, with the same
//!   plan, and reads nothing twice. Each line carries the hash of the one before, so the last
//!   hash stands for the whole run and a journal that was changed is refused.
//! - **Lightweight.** One thread, no listener, no database. It holds two ranges of records
//!   at a time, whatever the size of the topic, and a partition dump is never loaded whole.
//! - **Read-only.** [`Log`] has no method that writes, so the referee cannot change a
//!   cluster, by mistake or otherwise. A report names topics, partitions, offsets, groups and
//!   schema ids, and never a key or a value.
//!
//! What a clean run says is bounded by what it read: "300,000 records compared, all equal:
//! fewer than 1 in 100,000 differ, at 95%". It says "every record" only when its ranges
//! covered every record both sides hold. How much it reads is the spec's to say, and there is
//! no cap: `sample.records: all` reads everything, and the journal makes a run that long safe
//! to interrupt.
//!
//! A cluster is reached through [`Log`]. Three implementations are here: [`MemLog`], in
//! memory; [`FileLog`], a directory of topic dumps; and, with the `kafka` feature,
//! `kafkalog::KafkaLog`, a Kafka-compatible cluster. [`Prefixed`] wraps any of them for a side
//! that names its topics with a prefix, [`Drilled`] wraps a new side for a drill (a known
//! share of what is read from it altered as it is read), and [`contract`] is what each must
//! do. [`tape`] records a run at the seam and answers it again, so a run that happened is
//! made again.
//!
//! `shapeshift transition`, in a build with the `transition` feature (new in 0.7, a basic
//! version), runs it ([`run`]). The crate's README is the reference: the spec, the states, the
//! journal and the outputs.

pub mod check;
pub mod compare;
pub mod contract;
pub mod drill;
pub mod filelog;
pub mod journal;
#[cfg(feature = "kafka")]
pub mod kafkalog;
pub mod log;
pub mod offsetsync;
pub mod plan;
pub mod prefixed;
pub mod record;
pub mod registry;
pub mod run;
pub mod spec;
pub mod tape;

pub use check::{
    check, check_range, keep_range, Kept, Options, RangeCheck, Report, Require, State,
};
pub use compare::{Finding, Kind};
pub use drill::{Drill, Drilled};
pub use filelog::FileLog;
pub use journal::Journal;
pub use log::{Bounds, Log, MemLog, Subject, TopicPartition};
pub use prefixed::Prefixed;
pub use record::Record;
pub use spec::{Offsets, Records, Side, TransitionSpec};
pub use tape::{Keep, Recorder, Tape};

/// What can go wrong in a check. A difference between the two sides is not an error: it is a
/// finding in the [`Report`].
#[derive(Debug)]
pub enum Error {
    /// A side could not be read.
    Log { side: String, message: String },
    /// The spec is wrong.
    Spec(String),
    /// The journal could not be written, or is not this check's, or was changed.
    Journal(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Log { side, message } => write!(f, "the {side} side: {message}"),
            Error::Spec(m) => write!(f, "{m}"),
            Error::Journal(m) => write!(f, "the journal {m}"),
        }
    }
}

impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;
