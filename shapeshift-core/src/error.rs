//! The one error type the engine surfaces.

use thiserror::Error;

/// Every fallible engine operation returns this.
#[derive(Debug, Error)]
pub enum ShapeError {
    /// The dataset spec could not be parsed or is internally inconsistent.
    #[error("spec error: {0}")]
    Spec(String),

    /// A declared column referenced a type / transform combination the engine
    /// cannot honor.
    #[error("schema error: {0}")]
    Schema(String),

    /// A record could not be shaped under a strict policy (the offending path +
    /// reason). Under the default lenient policy these become row rejections, not
    /// errors.
    #[error("record error: {0}")]
    Record(String),

    /// The source drifted away from the spec's schema and `drift.policy` is `error`
    /// (the offending record, path, and what was seen).
    #[error("schema drift: {0}")]
    Drift(String),

    /// A quality rule whose policy is `error` was broken (see [`crate::QualityRule`]).
    #[error("quality rule broken: {0}")]
    Quality(String),

    /// An Arrow builder / RecordBatch assembly failure.
    #[error("arrow error: {0}")]
    Arrow(String),

    /// A sink (Parquet / Iceberg) I/O or encode failure.
    #[error("sink error: {0}")]
    Sink(String),

    /// Another writer committed to the table while this one ran, so this commit was
    /// refused and nothing of it was published. Safe to retry from the start.
    #[error("commit conflict: {0}")]
    Conflict(String),

    /// A source (JSON reader) failure bubbled up through a boxed dyn error.
    #[error("source error: {0}")]
    Source(String),

    /// A check was asked to read what a table added since a snapshot the table no longer
    /// leads back to (expired, rolled back past, or on another branch), so what was added
    /// since cannot be told. Running it again from the same snapshot fails the same way.
    #[error("check position lost: {0}")]
    SinceLost(String),

    /// The position a table recorded in its feed is one the feed no longer holds: retention let
    /// go of records the table never read. Running again fails the same way, and reading on
    /// from where the feed now starts would skip them: the table is mended only by reading its
    /// source again (for a table `sync` keeps, a resync).
    #[error("feed position lost: {0}")]
    PositionLost(String),
}

impl From<arrow_schema::ArrowError> for ShapeError {
    fn from(e: arrow_schema::ArrowError) -> Self {
        ShapeError::Arrow(e.to_string())
    }
}

/// Convenience alias.
pub type Result<T> = std::result::Result<T, ShapeError>;
