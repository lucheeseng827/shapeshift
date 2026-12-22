//! The spec as SQL: the expressions a store evaluates to produce a row's digest
//! itself, so nothing but digests crosses the network.
//!
//! A caller builds a row's digest in three steps: [`canonical`] and [`cell`] for
//! each column, [`row_text`] over the cells in the order of the columns' lower-cased
//! names, then [`row_digest`]. Summing digests needs [`wide_decimal`].

use crate::row_digest::{CompareAs, Dialect, Family};

/// The type a store's text is, for `CAST(… AS …)`.
pub fn text_type(d: Dialect) -> &'static str {
    match d {
        Dialect::Postgres => "TEXT",
        Dialect::BigQuery | Dialect::Databricks => "STRING",
        _ => "VARCHAR",
    }
}

/// A decimal wide enough to sum 60-bit digests over any table.
pub fn wide_decimal(d: Dialect) -> &'static str {
    match d {
        Dialect::Postgres => "NUMERIC(38,0)",
        Dialect::Snowflake => "NUMBER(38,0)",
        Dialect::BigQuery => "BIGNUMERIC",
        _ => "DECIMAL(38,0)",
    }
}

/// A column exactly as the store keeps it, always quoted. Quoting a stored name is
/// the one way to refer to it that no store folds.
///
/// The name must hold no quote of the store's own kind; a caller reading names from
/// `information_schema` refuses such a column before it gets here.
pub fn quoted(d: Dialect, name: &str) -> String {
    match d {
        Dialect::BigQuery | Dialect::Databricks => format!("`{name}`"),
        _ => format!("\"{name}\""),
    }
}

/// `v`'s canonical text in this store's SQL. NULL stays NULL; [`cell`] encodes it.
///
/// `v` is an expression for the column, such as `t."amount"`. `family` is the
/// column's own, which BigQuery needs to tell an instant from a wall-clock reading.
pub fn canonical(d: Dialect, v: &str, compare: CompareAs, family: Family) -> String {
    let t = text_type(d);
    match compare {
        CompareAs::Scaled { places, round: _ } => {
            // Cast to a decimal of exactly `places` places (which rounds a value
            // carrying more), then shift the point away.
            let dec = |p: u32| match d {
                Dialect::Snowflake => format!("NUMBER(38, {p})"),
                _ => format!("DECIMAL(38, {p})"),
            };
            let scaled = |v: &str| {
                // BigQuery takes a parameterized type on a column or a script variable
                // only, so `CAST(... AS BIGNUMERIC(38, p))` is refused. Its BIGNUMERIC
                // holds 38 places, and ROUND to `places` takes a 5 away from zero, as a
                // cast to a decimal does elsewhere. The text of a whole BIGNUMERIC is
                // cut at a point if BigQuery writes one. Not run on BigQuery; it does
                // not hold the scaled value to 38 digits, as the other forms do.
                if d == Dialect::BigQuery {
                    let rounded = format!("ROUND(CAST({v} AS BIGNUMERIC), {places})");
                    let whole = match places {
                        0 => rounded,
                        _ => format!("{rounded} * 1{}", "0".repeat(places as usize)),
                    };
                    return format!("REGEXP_REPLACE(CAST({whole} AS {t}), r'\\.0*$', '')");
                }
                if places == 0 {
                    return format!("CAST(CAST({v} AS {}) AS {t})", dec(0));
                }
                // DuckDB types the product before it computes it, as DECIMAL(38, places)
                // times an integer, and refuses it as an overflow once the value and
                // 10^places together pass 38 digits: 1000 at 18 places. So the point is
                // taken out of the decimal's text instead, and the HUGEINT it then reads
                // as drops the leading zeros and a zero's sign.
                if d == Dialect::DuckDb {
                    return format!(
                        "CAST(CAST(REPLACE(CAST(CAST({v} AS {}) AS {t}), '.', '') AS HUGEINT) AS {t})",
                        dec(places)
                    );
                }
                let pow = format!("1{}", "0".repeat(places as usize));
                format!("CAST(CAST(CAST({v} AS {}) * {pow} AS {}) AS {t})", dec(places), dec(0))
            };
            // A float is rounded from its shortest decimal text, which both stores
            // print alike, and never cast to a decimal directly: Postgres makes that
            // cast through 15 significant digits (6 for a `real`), and DuckDB makes it
            // by multiplying in floating point, in single precision before 2.0. A
            // `real` is widened first, which is exact. NaN and the infinities have no
            // decimal text and keep their names.
            match (d, family) {
                (Dialect::Postgres, Family::Float) => {
                    let f = format!("CAST({v} AS DOUBLE PRECISION)");
                    format!(
                        "CASE WHEN {f} IN ('NaN', 'Infinity', '-Infinity') THEN CAST({f} AS {t}) ELSE {} END",
                        scaled(&format!("CAST(CAST({f} AS {t}) AS NUMERIC)"))
                    )
                }
                (Dialect::DuckDb, Family::Float) => {
                    let f = format!("CAST({v} AS DOUBLE)");
                    format!(
                        "CASE WHEN isnan({f}) THEN 'NaN' WHEN isinf({f}) THEN CASE WHEN {f} > 0 THEN 'Infinity' ELSE \
                         '-Infinity' END ELSE {} END",
                        scaled(&format!("CAST({f} AS {t})"))
                    )
                }
                _ => scaled(v),
            }
        }
        CompareAs::Boolean => format!("CASE WHEN {v} THEN '1' WHEN NOT {v} THEN '0' END"),
        CompareAs::Date => match d {
            Dialect::Postgres => format!("CAST({v} - DATE '1970-01-01' AS {t})"),
            // DuckDB subtracts an infinite date like any other and gives a number.
            // Postgres refuses it, and so must this.
            Dialect::DuckDb => format!(
                "CASE WHEN {v} IS NULL THEN NULL WHEN isfinite({v}) THEN CAST({v} - DATE '1970-01-01' AS {t}) ELSE \
                 error('an infinite date has no day number') END"
            ),
            Dialect::Redshift | Dialect::Snowflake => {
                format!("CAST(DATEDIFF(day, DATE '1970-01-01', {v}) AS {t})")
            }
            Dialect::BigQuery => format!("CAST(UNIX_DATE({v}) AS {t})"),
            Dialect::Databricks => format!("CAST(unix_date({v}) AS {t})"),
        },
        CompareAs::Timestamp => match d {
            Dialect::Postgres => {
                format!("CAST(CAST(EXTRACT(EPOCH FROM {v}) * 1000000 AS NUMERIC(38,0)) AS {t})")
            }
            Dialect::Redshift => {
                format!("CAST(DATEDIFF(microsecond, TIMESTAMP '1970-01-01 00:00:00', {v}) AS {t})")
            }
            Dialect::Snowflake => format!("CAST(DATE_PART(epoch_microsecond, {v}) AS {t})"),
            Dialect::BigQuery => match family {
                Family::Timestamp { zoned: false } => {
                    format!("CAST(UNIX_MICROS(TIMESTAMP({v})) AS {t})")
                }
                _ => format!("CAST(UNIX_MICROS({v}) AS {t})"),
            },
            // A Databricks TIMESTAMP is an instant. A TIMESTAMP_NTZ is a wall-clock
            // reading, and a cast to TIMESTAMP would read it in the session's time zone,
            // so its microseconds are counted from its own date and fields, which no
            // zone enters. `minute` is an INT, and an INT times this literal would be one
            // too, which 36 minutes overflows. Not run on Databricks.
            Dialect::Databricks => match family {
                Family::Timestamp { zoned: false } => format!(
                    "CAST(unix_date(CAST({v} AS DATE)) * 86400000000 + hour({v}) * 3600000000 + CAST(minute({v}) AS \
                     BIGINT) * 60000000 + CAST(extract(SECOND FROM {v}) * 1000000 AS BIGINT) AS {t})"
                ),
                _ => format!("CAST(unix_micros(CAST({v} AS TIMESTAMP)) AS {t})"),
            },
            // `epoch_us` reads a TIMESTAMP as UTC and a TIMESTAMPTZ as the instant it is.
            // It gives NULL for an infinite one, which would digest as a real NULL does.
            Dialect::DuckDb => format!(
                "CASE WHEN {v} IS NULL THEN NULL WHEN isfinite({v}) THEN CAST(epoch_us({v}) AS {t}) ELSE \
                 error('an infinite timestamp has no microseconds') END"
            ),
        },
        CompareAs::Text => match d {
            // Postgres `char(n)` drops its padding on the way to text, and `uuid`
            // and `name` need the cast to be text at all.
            // DuckDB's `LENGTH` does not take a `UUID`.
            Dialect::Postgres | Dialect::DuckDb => format!("CAST({v} AS {t})"),
            _ => v.to_string(),
        },
    }
}

/// One cell: `length:text`, or `N` for NULL. `expr` is a [`canonical`] text.
pub fn cell(d: Dialect, expr: &str) -> String {
    format!(
        "COALESCE(CAST(LENGTH({expr}) AS {}) || ':' || {expr}, 'N')",
        text_type(d)
    )
}

/// The row's text: its cells, concatenated. The cells must already be in the order
/// of their columns' lower-cased names.
pub fn row_text(cells: &[String]) -> String {
    // A row of no columns is the empty text, as it is for the Rust reference.
    if cells.is_empty() {
        return "''".to_string();
    }
    cells.join(" || ")
}

/// The digest of a row text, as an integer expression: 60 bits of its MD5.
pub fn row_digest(d: Dialect, row: &str) -> String {
    match d {
        Dialect::Postgres => {
            format!("CAST(CAST('x' || SUBSTR(MD5({row}), 1, 15) AS BIT(60)) AS BIGINT)")
        }
        Dialect::Redshift => format!("STRTOL(SUBSTRING(MD5({row}), 1, 15), 16)"),
        Dialect::Snowflake => format!("TO_NUMBER(SUBSTR(MD5({row}), 1, 15), 'XXXXXXXXXXXXXXX')"),
        Dialect::BigQuery => {
            format!("CAST(CONCAT('0x', SUBSTR(TO_HEX(MD5({row})), 1, 15)) AS INT64)")
        }
        Dialect::Databricks => format!("CAST(conv(substr(md5({row}), 1, 15), 16, 10) AS BIGINT)"),
        Dialect::DuckDb => format!("CAST(('0x' || SUBSTR(MD5({row}), 1, 15)) AS BIGINT)"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The form shown to work on a live Postgres. A change
    /// here changes every digest, so it should be a change someone reviewed.
    #[test]
    fn the_postgres_forms_are_the_ones_shown_to_work() {
        let d = Dialect::Postgres;
        let amount = canonical(
            d,
            r#"t."amount""#,
            CompareAs::Scaled {
                places: 2,
                round: false,
            },
            Family::Exact { scale: Some(2) },
        );
        assert_eq!(
            amount,
            r#"CAST(CAST(CAST(t."amount" AS DECIMAL(38, 2)) * 100 AS DECIMAL(38, 0)) AS TEXT)"#
        );
        assert_eq!(
            cell(d, "x"),
            "COALESCE(CAST(LENGTH(x) AS TEXT) || ':' || x, 'N')"
        );
        assert_eq!(
            canonical(d, "dt", CompareAs::Date, Family::Date),
            "CAST(dt - DATE '1970-01-01' AS TEXT)"
        );
        assert_eq!(
            row_digest(d, "r"),
            "CAST(CAST('x' || SUBSTR(MD5(r), 1, 15) AS BIT(60)) AS BIGINT)"
        );
        assert_eq!(
            canonical(
                d,
                "n",
                CompareAs::Scaled {
                    places: 0,
                    round: false
                },
                Family::Exact { scale: Some(0) }
            ),
            "CAST(CAST(n AS DECIMAL(38, 0)) AS TEXT)"
        );
    }

    /// A Postgres float is rounded from its text, not cast to a decimal directly.
    #[test]
    fn a_postgres_float_goes_through_its_shortest_text() {
        let d = Dialect::Postgres;
        let rounded = CompareAs::Scaled {
            places: 6,
            round: true,
        };
        assert_eq!(
            canonical(d, "v", rounded, Family::Float),
            "CASE WHEN CAST(v AS DOUBLE PRECISION) IN ('NaN', 'Infinity', '-Infinity') THEN CAST(CAST(v AS DOUBLE \
             PRECISION) AS TEXT) ELSE CAST(CAST(CAST(CAST(CAST(CAST(v AS DOUBLE PRECISION) AS TEXT) AS NUMERIC) AS \
             DECIMAL(38, 6)) * 1000000 AS DECIMAL(38, 0)) AS TEXT) END"
        );
        // A numeric with no declared scale is rounded too, but it is exact as it is.
        assert_eq!(
            canonical(d, "v", rounded, Family::Exact { scale: None }),
            "CAST(CAST(CAST(v AS DECIMAL(38, 6)) * 1000000 AS DECIMAL(38, 0)) AS TEXT)"
        );
    }

    #[test]
    fn every_store_gets_its_own_spelling_of_the_same_canonical_forms() {
        let ts = Family::Timestamp { zoned: false };
        let expect = [
            (
                Dialect::Redshift,
                "STRTOL(SUBSTRING(MD5(",
                "DATEDIFF(microsecond, TIMESTAMP '1970-01-01 00:00:00'",
                "DATEDIFF(day, DATE '1970-01-01'",
            ),
            (
                Dialect::Snowflake,
                "TO_NUMBER(SUBSTR(MD5(",
                "DATE_PART(epoch_microsecond",
                "DATEDIFF(day, DATE '1970-01-01'",
            ),
            (
                Dialect::BigQuery,
                "CAST(CONCAT('0x', SUBSTR(TO_HEX(MD5(",
                "UNIX_MICROS(TIMESTAMP(",
                "UNIX_DATE(",
            ),
            (
                Dialect::Databricks,
                "conv(substr(md5(",
                "hour(v) * 3600000000 + CAST(minute(v) AS BIGINT) * 60000000",
                "unix_date(",
            ),
        ];
        for (d, digest, timestamp, date) in expect {
            assert!(row_digest(d, "r").contains(digest), "{d:?}");
            assert!(
                canonical(d, "v", CompareAs::Timestamp, ts).contains(timestamp),
                "{d:?}"
            );
            assert!(
                canonical(d, "v", CompareAs::Date, Family::Date).contains(date),
                "{d:?}"
            );
            let q = quoted(d, "ok");
            assert_eq!(
                canonical(d, &q, CompareAs::Boolean, Family::Boolean),
                format!("CASE WHEN {q} THEN '1' WHEN NOT {q} THEN '0' END")
            );
        }
        // A zoned BigQuery TIMESTAMP is already an instant and is not converted.
        assert_eq!(
            canonical(
                Dialect::BigQuery,
                "v",
                CompareAs::Timestamp,
                Family::Timestamp { zoned: true }
            ),
            "CAST(UNIX_MICROS(v) AS STRING)"
        );
    }

    /// The forms run on DuckDB 1.5.6 and 2.0.1.
    #[test]
    fn duckdb_has_its_own_forms_where_it_needs_them() {
        let d = Dialect::DuckDb;
        let rounded = CompareAs::Scaled {
            places: 6,
            round: true,
        };
        assert_eq!(
            canonical(d, "v", rounded, Family::Float),
            "CASE WHEN isnan(CAST(v AS DOUBLE)) THEN 'NaN' WHEN isinf(CAST(v AS DOUBLE)) THEN CASE WHEN CAST(v AS \
             DOUBLE) > 0 THEN 'Infinity' ELSE '-Infinity' END ELSE CAST(CAST(REPLACE(CAST(CAST(CAST(CAST(v AS DOUBLE) AS \
             VARCHAR) AS DECIMAL(38, 6)) AS VARCHAR), '.', '') AS HUGEINT) AS VARCHAR) END"
        );
        // Only a float goes through its text: a decimal is exact as it is.
        assert_eq!(
            canonical(d, "v", rounded, Family::Exact { scale: None }),
            "CAST(CAST(REPLACE(CAST(CAST(v AS DECIMAL(38, 6)) AS VARCHAR), '.', '') AS HUGEINT) AS VARCHAR)"
        );
        assert_eq!(
            canonical(
                d,
                "v",
                CompareAs::Timestamp,
                Family::Timestamp { zoned: true }
            ),
            "CASE WHEN v IS NULL THEN NULL WHEN isfinite(v) THEN CAST(epoch_us(v) AS VARCHAR) ELSE \
             error('an infinite timestamp has no microseconds') END"
        );
        assert!(canonical(d, "v", CompareAs::Date, Family::Date)
            .contains("WHEN isfinite(v) THEN CAST(v - DATE '1970-01-01' AS VARCHAR) ELSE error("));
        assert_eq!(
            canonical(d, "v", CompareAs::Text, Family::Text),
            "CAST(v AS VARCHAR)"
        );
        assert_eq!(
            row_digest(d, "r"),
            "CAST(('0x' || SUBSTR(MD5(r), 1, 15)) AS BIGINT)"
        );
        assert_eq!(
            (text_type(d), wide_decimal(d), quoted(d, "a")),
            ("VARCHAR", "DECIMAL(38,0)", "\"a\"".to_string())
        );
    }

    /// BigQuery refuses a parameterized type in a CAST, and a Databricks TIMESTAMP_NTZ
    /// must not pass through the session's time zone. Neither store has been run.
    #[test]
    fn bigquery_and_databricks_avoid_what_their_stores_refuse_or_shift() {
        let d = Dialect::BigQuery;
        let two = CompareAs::Scaled {
            places: 2,
            round: false,
        };
        assert_eq!(
            canonical(d, "v", two, Family::Exact { scale: Some(2) }),
            r"REGEXP_REPLACE(CAST(ROUND(CAST(v AS BIGNUMERIC), 2) * 100 AS STRING), r'\.0*$', '')"
        );
        let zero = CompareAs::Scaled {
            places: 0,
            round: false,
        };
        assert_eq!(
            canonical(d, "v", zero, Family::Exact { scale: Some(0) }),
            r"REGEXP_REPLACE(CAST(ROUND(CAST(v AS BIGNUMERIC), 0) AS STRING), r'\.0*$', '')"
        );
        for places in [0, 2, 6, 18] {
            let sql = canonical(
                d,
                "v",
                CompareAs::Scaled {
                    places,
                    round: true,
                },
                Family::Float,
            );
            assert!(
                !sql.contains("BIGNUMERIC("),
                "a parameterized type at {places} places: {sql}"
            );
        }

        let d = Dialect::Databricks;
        assert_eq!(
            canonical(
                d,
                "v",
                CompareAs::Timestamp,
                Family::Timestamp { zoned: true }
            ),
            "CAST(unix_micros(CAST(v AS TIMESTAMP)) AS STRING)"
        );
        assert_eq!(
            canonical(d, "v", CompareAs::Timestamp, Family::Timestamp { zoned: false }),
            "CAST(unix_date(CAST(v AS DATE)) * 86400000000 + hour(v) * 3600000000 + CAST(minute(v) AS BIGINT) * 60000000 + \
             CAST(extract(SECOND FROM v) * 1000000 AS BIGINT) AS STRING)"
        );
    }

    #[test]
    fn a_row_is_its_cells_in_the_order_given() {
        assert_eq!(row_text(&["a".into(), "b".into()]), "a || b");
        assert_eq!(row_text(&[]), "''");
        assert_eq!(quoted(Dialect::Postgres, "Mixed"), "\"Mixed\"");
        assert_eq!(quoted(Dialect::Databricks, "Mixed"), "`Mixed`");
    }
}
