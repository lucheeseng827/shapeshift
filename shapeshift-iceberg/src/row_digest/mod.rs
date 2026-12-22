//! The row-digest spec, draft 0.1.
//!
//! Two stores print the same value differently. Postgres prints `1.50`, BigQuery
//! `1.5`; a timestamp has as many spellings as there are warehouses. So a row is
//! never compared as a store prints it. This crate fixes one **canonical text** per
//! row and one **digest** of that text, and gives two ways to produce them:
//!
//! * [`sql`]: the expression a store evaluates itself, so only digests leave it;
//! * `native` (the `native` feature): the same digest computed in Rust, for rows a
//!   program already holds.
//!
//! Both must give the same number for the same row.
//!
//! ## The spec
//!
//! 1. **Family.** Each column's type is put in a [`Family`] by [`classify`]. A type
//!    outside the families (JSON, arrays, structs, binary, time of day, intervals) is
//!    refused, never cast to text and hoped for.
//! 2. **Comparison.** A column that two sides share is compared as one
//!    [`CompareAs`], chosen from the two families by [`compare_as`].
//! 3. **Canonical text**, per [`CompareAs`]:
//!
//!    | Compared as | Canonical text |
//!    |---|---|
//!    | scaled numeric | the value × 10^places, as an integer: `1.50` at 2 places is `150` |
//!    | float | its shortest decimal form that reads back as the same float, rounded to the places compared at with a 5 going away from zero, then as a scaled numeric; `NaN`, `Infinity` or `-Infinity` |
//!    | boolean | `1` or `0` |
//!    | date | days since 1970-01-01 |
//!    | timestamp | microseconds since 1970-01-01 00:00:00 UTC |
//!    | text | the text itself |
//!
//!    Integers are the one textual form every store agrees on, which is why most
//!    rows of the table end in one.
//! 4. **Cell.** A value is written `length:text`, the length in characters, or `N`
//!    for NULL. No value can run into the next, and NULL is not the empty string
//!    (`0:`).
//! 5. **Row text.** The cells, concatenated, with the columns in the order of their
//!    lower-cased names. Position in the table plays no part.
//! 6. **Digest.** The first 15 hex digits of the MD5 of the row text, as an integer:
//!    60 bits, which fits a signed 64-bit integer on every store.
//! 7. **Checksum.** The row count, and the sum of the digests. A sum does not care
//!    what order rows come in, and unlike an XOR it counts a duplicated row twice.
//!
//! ## Where it is not exact, by design
//!
//! * A float, or a numeric with no declared scale, is compared rounded to a number of
//!   places ([`DEFAULT_FLOAT_DIGITS`] unless told otherwise). A change below that place
//!   is not seen.
//! * A float is rounded from its shortest decimal form, not from the value it stores:
//!   0.5000005 is stored just under the tie and rounds up, as its text does. Stores do
//!   not convert a float to a decimal the same way, and nearly always print the same
//!   shortest form, so this is what makes them agree. **Nearly:** Postgres does not
//!   print a form that sits exactly halfway between two floats, so it writes 1e23 as
//!   `9.999999999999999e+22` where DuckDB and Rust write `1e+23`. The two differ in the
//!   sixteenth digit or later, which shows at six places only for a float past about
//!   10^9. Postgres and DuckDB are run; Redshift, Snowflake, BigQuery and Databricks
//!   still cast a float to a decimal directly and have not been run.
//! * On Postgres the shortest form is what a float's text is only while
//!   `extra_float_digits` is at least 1, its default since Postgres 12.
//! * An exact numeric is compared at the larger of the two scales, at most
//!   [`MAX_PLACES`].
//! * A timestamp with no time zone is read as UTC.
//! * The row text is hashed as the store encodes it. Every supported store is UTF-8
//!   by default; a Postgres database in another encoding hashes other bytes.
//!
//! ## Status
//!
//! A draft. The digest function is open until 1.0 (see [`DIGEST`]). Postgres and
//! DuckDB are run against the reference; the other stores' SQL is pinned as text.

pub mod arrow;
pub mod native;
pub mod sql;

use std::fmt;

/// The version of the spec this crate implements. A digest is only comparable with
/// one made under the same version.
pub const SPEC_VERSION: &str = "0.1-draft";

/// How the digest is made, for a receipt to name. MD5 is here because every store
/// has it built in, not for security: nothing in the comparison relies on it
/// resisting an attacker. Changing it changes every stored digest, so it is settled
/// before 1.0 or not at all.
pub const DIGEST: &str = "md5-60";

/// The bits of the MD5 a digest keeps.
pub const DIGEST_BITS: u32 = 60;

/// The most decimal places a numeric is compared at. The canonical form is the
/// value × 10^places in a 38-digit decimal, so every place taken here is a digit of
/// integer part given up.
pub const MAX_PLACES: u32 = 18;

/// The places a float is compared at when the caller does not say.
pub const DEFAULT_FLOAT_DIGITS: u32 = 6;

/// A store's SQL dialect: the ones the spec has canonical forms for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Dialect {
    Postgres,
    Redshift,
    Snowflake,
    BigQuery,
    Databricks,
    DuckDb,
}

impl Dialect {
    pub const ALL: [Dialect; 6] = [
        Dialect::Postgres,
        Dialect::Redshift,
        Dialect::Snowflake,
        Dialect::BigQuery,
        Dialect::Databricks,
        Dialect::DuckDb,
    ];
}

/// How a column's values are compared, which decides its canonical text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Family {
    /// Integers and decimals. `None` is a scale the store does not declare.
    Exact {
        scale: Option<u32>,
    },
    Float,
    Boolean,
    Date,
    /// `zoned`: an instant (`timestamptz`, BigQuery `TIMESTAMP`) rather than a
    /// wall-clock reading. BigQuery needs to know which to convert.
    Timestamp {
        zoned: bool,
    },
    Text,
}

impl fmt::Display for Family {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Family::Exact { scale: Some(s) } => write!(f, "exact numeric (scale {s})"),
            Family::Exact { scale: None } => f.write_str("exact numeric (no declared scale)"),
            Family::Float => f.write_str("float"),
            Family::Boolean => f.write_str("boolean"),
            Family::Date => f.write_str("date"),
            Family::Timestamp { .. } => f.write_str("timestamp"),
            Family::Text => f.write_str("text"),
        }
    }
}

/// Put a store's type name in its family, or refuse it with `None`.
///
/// `data_type` is the name as the store's `information_schema` gives it, in any
/// case; `scale` is its `numeric_scale` when it has one. A name that carries its
/// parameters (`NUMERIC(10, 2)`) is read for them.
pub fn classify(dialect: Dialect, data_type: &str, scale: Option<u32>) -> Option<Family> {
    let t = data_type.trim().to_ascii_lowercase();
    let base = t.split('(').next().unwrap_or("").trim();
    // `NUMERIC(10, 2)` has scale 2, and `NUMERIC(38)`, a precision alone, has scale 0
    // on every store. No parameters at all is no scale declared.
    let paren_scale = || {
        let (_, rest) = t.split_once('(')?;
        match rest.trim_end_matches(')').split(',').nth(1) {
            Some(s) => s.trim().parse::<u32>().ok(),
            None => Some(0),
        }
    };
    Some(match (dialect, base) {
        (
            _,
            "smallint" | "integer" | "int" | "bigint" | "tinyint" | "int2" | "int4" | "int8"
            | "int64",
        ) => Family::Exact { scale: Some(0) },
        (Dialect::BigQuery, "numeric") => Family::Exact {
            scale: Some(scale.or_else(paren_scale).unwrap_or(9)),
        },
        (Dialect::BigQuery, "bignumeric") => Family::Exact {
            scale: Some(scale.or_else(paren_scale).unwrap_or(38)),
        },
        (_, "numeric" | "decimal" | "number") => Family::Exact {
            scale: scale.or_else(paren_scale),
        },
        (_, "real" | "double precision" | "double" | "float" | "float4" | "float8" | "float64") => {
            Family::Float
        }
        (_, "boolean" | "bool") => Family::Boolean,
        (_, "date") => Family::Date,
        (Dialect::BigQuery, "timestamp") => Family::Timestamp { zoned: true },
        (Dialect::BigQuery, "datetime") => Family::Timestamp { zoned: false },
        // A Databricks TIMESTAMP is an instant; its wall-clock type is TIMESTAMP_NTZ.
        (Dialect::Databricks, "timestamp") => Family::Timestamp { zoned: true },
        (_, "timestamp with time zone" | "timestamptz" | "timestamp_tz" | "timestamp_ltz") => {
            Family::Timestamp { zoned: true }
        }
        (_, "timestamp without time zone" | "timestamp" | "timestamp_ntz") => {
            Family::Timestamp { zoned: false }
        }
        (
            _,
            "text" | "character varying" | "varchar" | "character" | "char" | "string" | "bpchar"
            | "name" | "uuid" | "citext",
        ) => Family::Text,
        _ => return None,
    })
}

/// How a pair of columns, one per side, is compared.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompareAs {
    /// × 10^places, as an integer. `round` when the value may carry more places
    /// than that (a float, or a numeric with no declared scale).
    Scaled {
        places: u32,
        round: bool,
    },
    Boolean,
    Date,
    Timestamp,
    Text,
}

impl fmt::Display for CompareAs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CompareAs::Scaled {
                places,
                round: false,
            } => write!(f, "exact at {places} place(s)"),
            CompareAs::Scaled {
                places,
                round: true,
            } => write!(f, "rounded to {places} place(s)"),
            CompareAs::Boolean => f.write_str("boolean"),
            CompareAs::Date => f.write_str("days since 1970-01-01"),
            CompareAs::Timestamp => f.write_str("microseconds since 1970-01-01 UTC"),
            CompareAs::Text => f.write_str("text"),
        }
    }
}

/// How a column that is `a` on one side and `b` on the other is compared, or `None`
/// when the two families cannot be compared honestly (a date against text).
///
/// `float_digits` is the places a float, or a numeric without a declared scale, is
/// rounded to; it is capped at [`MAX_PLACES`].
pub fn compare_as(a: Family, b: Family, float_digits: u32) -> Option<CompareAs> {
    Some(match (a, b) {
        (Family::Exact { scale: Some(a) }, Family::Exact { scale: Some(b) }) => {
            let places = a.max(b);
            CompareAs::Scaled {
                places: places.min(MAX_PLACES),
                round: places > MAX_PLACES,
            }
        }
        (Family::Exact { .. } | Family::Float, Family::Exact { .. } | Family::Float) => {
            CompareAs::Scaled {
                places: float_digits.min(MAX_PLACES),
                round: true,
            }
        }
        (Family::Boolean, Family::Boolean) => CompareAs::Boolean,
        (Family::Date, Family::Date) => CompareAs::Date,
        (Family::Timestamp { .. }, Family::Timestamp { .. }) => CompareAs::Timestamp,
        (Family::Text, Family::Text) => CompareAs::Text,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn types_fall_into_families_or_are_refused() {
        use Dialect::*;
        assert_eq!(
            classify(Postgres, "integer", None),
            Some(Family::Exact { scale: Some(0) })
        );
        assert_eq!(
            classify(Postgres, "numeric", Some(2)),
            Some(Family::Exact { scale: Some(2) })
        );
        assert_eq!(
            classify(Postgres, "numeric", None),
            Some(Family::Exact { scale: None })
        );
        assert_eq!(
            classify(Snowflake, "NUMBER(10, 3)", None),
            Some(Family::Exact { scale: Some(3) })
        );
        assert_eq!(
            classify(BigQuery, "NUMERIC", None),
            Some(Family::Exact { scale: Some(9) })
        );
        assert_eq!(
            classify(BigQuery, "BIGNUMERIC", None),
            Some(Family::Exact { scale: Some(38) })
        );
        // A precision alone is scale 0, and a scale the store reports wins over a default.
        assert_eq!(
            classify(Postgres, "NUMERIC(38)", None),
            Some(Family::Exact { scale: Some(0) })
        );
        assert_eq!(
            classify(BigQuery, "NUMERIC(38)", None),
            Some(Family::Exact { scale: Some(0) })
        );
        assert_eq!(
            classify(BigQuery, "NUMERIC", Some(2)),
            Some(Family::Exact { scale: Some(2) })
        );
        assert_eq!(
            classify(BigQuery, "BIGNUMERIC(40, 5)", None),
            Some(Family::Exact { scale: Some(5) })
        );
        assert_eq!(classify(Databricks, "double", None), Some(Family::Float));
        assert_eq!(classify(Redshift, "boolean", None), Some(Family::Boolean));
        assert_eq!(
            classify(BigQuery, "TIMESTAMP", None),
            Some(Family::Timestamp { zoned: true })
        );
        assert_eq!(
            classify(BigQuery, "DATETIME", None),
            Some(Family::Timestamp { zoned: false })
        );
        assert_eq!(
            classify(Postgres, "timestamp", None),
            Some(Family::Timestamp { zoned: false })
        );
        assert_eq!(
            classify(Snowflake, "TIMESTAMP_TZ", None),
            Some(Family::Timestamp { zoned: true })
        );
        assert_eq!(
            classify(Databricks, "TIMESTAMP", None),
            Some(Family::Timestamp { zoned: true })
        );
        assert_eq!(
            classify(Databricks, "TIMESTAMP_NTZ", None),
            Some(Family::Timestamp { zoned: false })
        );
        assert_eq!(classify(Postgres, "uuid", None), Some(Family::Text));
        for refused in [
            "jsonb",
            "ARRAY",
            "bytea",
            "time",
            "interval",
            "STRUCT<a INT64>",
        ] {
            assert_eq!(classify(Postgres, refused, None), None, "{refused}");
        }
    }

    #[test]
    fn a_pair_of_families_has_one_comparison_or_none() {
        let exact = |s| Family::Exact { scale: s };
        assert_eq!(
            compare_as(exact(Some(2)), exact(Some(4)), 6),
            Some(CompareAs::Scaled {
                places: 4,
                round: false
            })
        );
        assert_eq!(
            compare_as(exact(Some(38)), exact(Some(9)), 6),
            Some(CompareAs::Scaled {
                places: MAX_PLACES,
                round: true
            })
        );
        assert_eq!(
            compare_as(exact(None), exact(Some(2)), 6),
            Some(CompareAs::Scaled {
                places: 6,
                round: true
            })
        );
        assert_eq!(
            compare_as(Family::Float, exact(Some(2)), 40),
            Some(CompareAs::Scaled {
                places: 18,
                round: true
            })
        );
        assert_eq!(
            compare_as(
                Family::Timestamp { zoned: true },
                Family::Timestamp { zoned: false },
                6
            ),
            Some(CompareAs::Timestamp)
        );
        assert_eq!(compare_as(Family::Date, Family::Text, 6), None);
        assert_eq!(compare_as(Family::Boolean, exact(Some(0)), 6), None);
    }
}
