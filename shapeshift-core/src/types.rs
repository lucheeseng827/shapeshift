//! Logical column types and their mapping onto Arrow (and, downstream, Parquet /
//! Iceberg) physical types.

use serde::{Deserialize, Serialize};

use arrow_schema::{DataType, TimeUnit};

/// The closed set of logical types a column can take. Kept deliberately small — the scalar
/// spine plus two temporal types, a JSON escape hatch and bytes, and three narrower types
/// (`int32`, `float32`, `timestamptz`) for the columns another engine's tables often have —
/// because that is what a JSON→columnar shaper actually needs, and every one maps cleanly to
/// both Parquet and the Iceberg type system.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "kebab-case")]
pub enum ColumnType {
    Bool,
    Int64,
    Float64,
    String,
    /// Days since the Unix epoch (Arrow Date32 → Parquet DATE → Iceberg `date`).
    Date,
    /// Microseconds since the Unix epoch, no zone (Arrow Timestamp(µs) → Parquet
    /// TIMESTAMP → Iceberg `timestamp`).
    Timestamp,
    /// Any nested value, preserved as a JSON-encoded UTF-8 string. The lossless
    /// escape hatch for arrays / heterogeneous objects.
    Json,
    /// Bytes as they are (Arrow Binary → Parquet BYTE_ARRAY → Iceberg `binary`). A value
    /// arrives as a base64 string (as Avro `bytes` and Parquet binary already do) and lands
    /// decoded; null stays null, and an empty string is zero bytes.
    Binary,
    /// A 32-bit integer (Arrow Int32 → Parquet INT32 → Iceberg `int`), as another engine's
    /// tables declare one (Flink's `INT`). Read as `int64` is; a value past its range is a bad
    /// value, as any other.
    Int32,
    /// A 32-bit float (Arrow Float32 → Parquet FLOAT → Iceberg `float`), as another engine's
    /// tables declare one (Flink's `FLOAT`). Read as `float64` is, then rounded to the
    /// nearest `float`; a finite value past its range is a bad value.
    Float32,
    /// Microseconds since the Unix epoch, an instant in UTC (Arrow Timestamp(µs, UTC) →
    /// Parquet TIMESTAMP adjusted to UTC → Iceberg `timestamptz`), as another engine's tables
    /// declare one (Flink's `TIMESTAMP_LTZ`). Read as `timestamp` is: an offset is applied,
    /// and a value with none is UTC.
    #[serde(rename = "timestamptz")]
    TimestampTz,
}

impl ColumnType {
    /// Every type, in the order the spec lists them.
    pub const ALL: [ColumnType; 11] = [
        ColumnType::Bool,
        ColumnType::Int64,
        ColumnType::Float64,
        ColumnType::String,
        ColumnType::Date,
        ColumnType::Timestamp,
        ColumnType::Json,
        ColumnType::Binary,
        ColumnType::Int32,
        ColumnType::Float32,
        ColumnType::TimestampTz,
    ];

    /// The Arrow physical type this logical type is written as.
    pub fn arrow_type(self) -> DataType {
        match self {
            ColumnType::Bool => DataType::Boolean,
            ColumnType::Int64 => DataType::Int64,
            ColumnType::Float64 => DataType::Float64,
            ColumnType::String | ColumnType::Json => DataType::Utf8,
            ColumnType::Date => DataType::Date32,
            ColumnType::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
            ColumnType::Binary => DataType::Binary,
            ColumnType::Int32 => DataType::Int32,
            ColumnType::Float32 => DataType::Float32,
            ColumnType::TimestampTz => {
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
            }
        }
    }

    /// The name this type is written as in a spec (`float64`, `timestamp`, …), so a
    /// message about a column reads the same way the spec that declared it does.
    pub fn as_str(self) -> &'static str {
        match self {
            ColumnType::Bool => "bool",
            ColumnType::Int64 => "int64",
            ColumnType::Float64 => "float64",
            ColumnType::String => "string",
            ColumnType::Date => "date",
            ColumnType::Timestamp => "timestamp",
            ColumnType::Json => "json",
            ColumnType::Binary => "binary",
            ColumnType::Int32 => "int32",
            ColumnType::Float32 => "float32",
            ColumnType::TimestampTz => "timestamptz",
        }
    }

    /// The Iceberg primitive-type name for the table metadata schema.
    pub fn iceberg_type(self) -> &'static str {
        match self {
            ColumnType::Bool => "boolean",
            ColumnType::Int64 => "long",
            ColumnType::Float64 => "double",
            ColumnType::String | ColumnType::Json => "string",
            ColumnType::Date => "date",
            ColumnType::Timestamp => "timestamp",
            ColumnType::Binary => "binary",
            ColumnType::Int32 => "int",
            ColumnType::Float32 => "float",
            ColumnType::TimestampTz => "timestamptz",
        }
    }
}

impl std::fmt::Display for ColumnType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}
