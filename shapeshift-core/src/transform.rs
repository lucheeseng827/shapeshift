//! The named transform library. A transform is a pure `Value -> Value` rewrite
//! applied to a selected field *before* it is coerced to the column's logical
//! type. Temporal parsing (string → date/timestamp, an integer as epoch milliseconds) is
//! not here — it is driven by the target [`ColumnType`](crate::types::ColumnType) in
//! coercion, so the transform set stays small and orthogonal. The epoch transforms only say
//! what unit a number counts in, and give coercion the instant as RFC 3339 text.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The transforms, each declared once: its variant, the name a spec gives it, and its doc. The
/// enum, its serde names, [`Transform::ALL`] and [`Transform::as_str`] all come from the one list,
/// so none can leave a transform out or name it differently.
macro_rules! transforms {
    ($($(#[$doc:meta])* $variant:ident = $name:literal,)*) => {
        /// The closed set of value transforms.
        #[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
        pub enum Transform {
            $($(#[$doc])* #[serde(rename = $name)] $variant,)*
        }

        impl Transform {
            /// Every transform, in the order the spec lists them.
            pub const ALL: [Transform; [$($name),*].len()] = [$(Transform::$variant),*];

            /// The name a spec gives it (`lowercase`, `epoch_ms`, …).
            pub fn as_str(self) -> &'static str {
                match self {
                    $(Transform::$variant => $name,)*
                }
            }
        }
    };
}

transforms! {
    /// Lowercase a string (non-strings pass through unchanged).
    Lowercase = "lowercase",
    /// Uppercase a string.
    Uppercase = "uppercase",
    /// Trim ASCII/Unicode whitespace from a string.
    Trim = "trim",
    /// Serialize any value to a compact JSON string (the way to keep a nested
    /// object/array as a lossless `string`/`json` column).
    JsonEncode = "json_encode",
    /// Stringify a scalar (numbers/bools → their JSON text; strings unchanged;
    /// null stays null).
    ToString = "to_string",
    /// Multiply a number by 100 and floor to an integer — the canonical
    /// dollars→cents money normalization.
    DollarsToCents = "dollars_to_cents",
    /// Absolute value of a number.
    Abs = "abs",
    /// Coerce an empty string to null (so a downstream `required` check fires, or
    /// the cell writes as null instead of `""`).
    EmptyToNull = "empty_to_null",
    /// A number of seconds since the Unix epoch, as the instant it is: RFC 3339 text in
    /// UTC, which a `timestamp`, `timestamptz` or `date` column reads. A number, or a string
    /// holding one (as CSV, TSV and XML give one); anything else passes through. A string is
    /// read exactly, and a number with a fraction by the digits it prints as. A count outside
    /// the years 1 to 9999 becomes its own text, which no such column reads.
    EpochS = "epoch_s",
    /// A number of milliseconds since the Unix epoch, as the instant it is.
    EpochMs = "epoch_ms",
    /// A number of microseconds since the Unix epoch, as the instant it is.
    EpochUs = "epoch_us",
    /// A number of nanoseconds since the Unix epoch, as the instant it is.
    EpochNs = "epoch_ns",
}

impl Transform {
    /// Apply the transform. Total: it never fails; a type it does not apply to
    /// passes through untouched (coercion is where a genuine mismatch surfaces).
    pub fn apply(self, v: Value) -> Value {
        match self {
            Transform::Lowercase => match v {
                Value::String(s) => Value::String(s.to_lowercase()),
                other => other,
            },
            Transform::Uppercase => match v {
                Value::String(s) => Value::String(s.to_uppercase()),
                other => other,
            },
            Transform::Trim => match v {
                Value::String(s) => Value::String(s.trim().to_string()),
                other => other,
            },
            Transform::JsonEncode => match v {
                // Already a scalar string: leave it (encoding "abc" → "\"abc\"" is
                // surprising). Only wrap composite / non-string values.
                Value::String(_) => v,
                other => Value::String(other.to_string()),
            },
            Transform::ToString => match v {
                Value::Null => Value::Null,
                Value::String(_) => v,
                Value::Bool(b) => Value::String(b.to_string()),
                Value::Number(n) => Value::String(n.to_string()),
                other => Value::String(other.to_string()),
            },
            Transform::DollarsToCents => match v.as_f64() {
                Some(f) => Value::from((f * 100.0).round() as i64),
                None => v,
            },
            Transform::Abs => match &v {
                Value::Number(n) => {
                    if let Some(i) = n.as_i64() {
                        // `i64::MIN.abs()` overflows and panics — surface its magnitude
                        // as f64 so a downstream int64 coercion rejects it instead.
                        match i.checked_abs() {
                            Some(a) => Value::from(a),
                            None => Value::from(i.unsigned_abs() as f64),
                        }
                    } else if let Some(f) = n.as_f64() {
                        Value::from(f.abs())
                    } else {
                        v
                    }
                }
                _ => v,
            },
            Transform::EmptyToNull => match &v {
                Value::String(s) if s.is_empty() => Value::Null,
                _ => v,
            },
            Transform::EpochS => epoch(v, 1_000_000_000),
            Transform::EpochMs => epoch(v, 1_000_000),
            Transform::EpochUs => epoch(v, 1_000),
            Transform::EpochNs => epoch(v, 1),
        }
    }
}

/// 0001-01-01T00:00:00Z and 9999-12-31T23:59:59.999999999Z, in nanoseconds since the epoch:
/// the instants RFC 3339 writes, with a year of four digits.
const FIRST_NANOS: i128 = -62_135_596_800 * 1_000_000_000;
const LAST_NANOS: i128 = 253_402_300_800 * 1_000_000_000 - 1;

/// `v`, a count of units of `unit` nanoseconds since the Unix epoch, as the instant it is:
/// RFC 3339 text in UTC, with 0, 3, 6 or 9 digits of fraction, the fewest that hold it
/// (`…T22:13:20Z`, `…T22:13:20.500Z`), which a `timestamp`, `timestamptz` or `date` column
/// reads.
///
/// `v` is a number, or a string holding one as CSV, TSV and XML give one (`-12`, `1.5`); a
/// fraction counts in the same unit. A string is read exactly, to a nanosecond. A number with a
/// fraction is read as the shortest decimal that names its float (`1700000000.123`), exactly:
/// its digits as written, down to the microsecond at today's counts of seconds (a finer count is
/// written as a string, or as an integer of a finer unit). Anything else passes through, an
/// instant already written as text among it. A count outside the years 1 to 9999 becomes its
/// own text, which no `timestamp` or `date` column reads: left a number, coercion would read
/// it as milliseconds.
fn epoch(v: Value, unit: i128) -> Value {
    let nanos = match &v {
        Value::Number(n) => match (n.as_i64(), n.as_u64(), n.as_f64()) {
            (Some(i), _, _) => Some(i128::from(i) * unit),
            (None, Some(u), _) => Some(i128::from(u) * unit),
            // By the digits it prints as, read exactly: scaling the float itself rounds in
            // binary, at today's seconds by a few hundred nanoseconds either way, and one just
            // under `.123` would land a microsecond early. One printed with an exponent
            // (`1e+300`) is scaled.
            (None, None, Some(f)) => match decimal_nanos(&n.to_string(), unit) {
                Some(exact) => exact,
                None => float_nanos(f, unit),
            },
            _ => None,
        },
        Value::String(s) => match decimal_nanos(s, unit) {
            Some(n) => n,
            // Not a number: this transform does not apply to it.
            None => return v,
        },
        _ => return v,
    };
    match nanos.filter(|n| (FIRST_NANOS..=LAST_NANOS).contains(n)) {
        Some(n) => {
            let secs = n.div_euclid(1_000_000_000) as i64;
            let sub = n.rem_euclid(1_000_000_000) as u32;
            match chrono::DateTime::from_timestamp(secs, sub) {
                Some(t) => Value::String(t.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)),
                None => past(v),
            }
        }
        None => past(v),
    }
}

/// A count no instant from the year 1 to 9999 is: its own text.
fn past(v: Value) -> Value {
    match v {
        Value::Number(n) => Value::String(n.to_string()),
        other => other,
    }
}

/// `f` units of `unit` nanoseconds, to the nearest nanosecond; none when it is past any
/// instant (an `i128` holds far more than the years 1 to 9999).
fn float_nanos(f: f64, unit: i128) -> Option<i128> {
    let n = (f * unit as f64).round();
    (n.is_finite() && n.abs() < 1e30).then_some(n as i128)
}

/// Whether `s` is an integer or a decimal: an optional sign, digits, and an optional fraction
/// of digits (`-12`, `+3`, `1.5`, `.5`, `2.`), at least one digit in all.
fn is_decimal(s: &str) -> bool {
    let body = s.strip_prefix(['-', '+']).unwrap_or(s);
    let (int, frac) = body.split_once('.').unwrap_or((body, ""));
    !(int.is_empty() && frac.is_empty())
        && int.bytes().all(|b| b.is_ascii_digit())
        && frac.bytes().all(|b| b.is_ascii_digit())
}

/// `s`, a decimal ([`is_decimal`]), as that many units of `unit` nanoseconds, exactly: a
/// fraction's digits finer than a nanosecond go toward the earlier nanosecond, before the epoch
/// too, as a `timestamp` drops a fraction toward the earlier microsecond. None when `s` is no
/// decimal; `Some` of none when it is one past any instant (more than 20 digits before the
/// point).
fn decimal_nanos(s: &str, unit: i128) -> Option<Option<i128>> {
    if !is_decimal(s) {
        return None;
    }
    let negative = s.starts_with('-');
    let body = s.strip_prefix(['-', '+']).unwrap_or(s);
    let (int, frac) = body.split_once('.').unwrap_or((body, ""));
    let int = int.trim_start_matches('0');
    if int.len() > 20 {
        return Some(None);
    }
    // At most 20 ASCII digits (`is_decimal`): well within an `i128`.
    let whole: i128 = if int.is_empty() {
        0
    } else {
        int.parse().expect("at most 20 ASCII digits fit an i128")
    };
    // The fraction's first digits, as many as a unit has nanoseconds' digits (9 for a
    // second, none for a nanosecond), padded with zeros.
    let places = unit.ilog10() as usize;
    let mut part: i128 = 0;
    for i in 0..places {
        let d = frac.as_bytes().get(i).map_or(0, |b| i128::from(b - b'0'));
        part = part * 10 + d;
    }
    let n = whole * unit + part;
    if !negative {
        return Some(Some(n));
    }
    // Before the epoch, a finer digit than the nanosecond's is a nanosecond earlier.
    let finer = frac
        .as_bytes()
        .get(places..)
        .is_some_and(|rest| rest.iter().any(|&b| b != b'0'));
    Some(Some(-n - i128::from(finer)))
}
