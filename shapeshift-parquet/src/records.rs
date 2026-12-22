//! Parquet input: a Parquet file read a batch at a time, each row a JSON record a column's `from`
//! selects into.
//!
//! A column is the record's field of its name: a struct an object, a list an array, a map an
//! object (an array of `{key, value}` when its keys are not strings), binary base64. A `date`
//! reads as `2026-11-29`, a timestamp as an RFC 3339 instant in UTC (one without a zone as UTC),
//! a time as `13:45:00.250`, a decimal as a number (its text past 15 digits, which a float cannot
//! hold), a 32-bit float as the decimal its writer meant. A dictionary-encoded column reads as
//! its values. A column of a type with no such reading (a union, an interval) is refused when the
//! file is opened, by name.

use std::fs::File;
use std::path::Path;

use arrow_array::cast::AsArray;
use arrow_array::types::*;
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, Field, TimeUnit};
use base64::Engine as _;
use parquet::arrow::arrow_reader::{ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder};
use serde_json::{Map, Number, Value};

use shapeshift_core::{Result, ShapeError};

/// A row straight onto the tape the shaper reads.
#[cfg(feature = "tape")]
mod tape;

fn err(msg: impl Into<String>) -> ShapeError {
    ShapeError::Source(format!("parquet: {}", msg.into()))
}

/// Rows read per batch.
const BATCH_ROWS: usize = 8192;

/// The rows of a Parquet file, as JSON records, in order: as values (an `Iterator`), or (with the
/// `tape` feature) straight onto a tape (`ParquetRecords::next_tape`), from one position in the
/// file.
pub struct ParquetRecords {
    reader: ParquetRecordBatchReader,
    names: Vec<String>,
    batch: Option<RecordBatch>,
    row: usize,
    done: bool,
    /// What writing a row onto a tape keeps from one row to the next.
    #[cfg(feature = "tape")]
    tape: tape::State,
}

impl ParquetRecords {
    /// Open the file and check every column has a reading.
    pub fn open(path: impl AsRef<Path>) -> Result<ParquetRecords> {
        let path = path.as_ref();
        let file = File::open(path).map_err(|e| err(format!("{}: {e}", path.display())))?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| err(format!("{}: {e}", path.display())))?;
        let schema = builder.schema().clone();
        for f in schema.fields() {
            readable(f).map_err(|why| err(format!("column `{}` {why}", f.name())))?;
        }
        let reader = builder
            .with_batch_size(BATCH_ROWS)
            .build()
            .map_err(|e| err(format!("{}: {e}", path.display())))?;
        let names: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
        Ok(ParquetRecords {
            reader,
            #[cfg(feature = "tape")]
            tape: tape::State::of(&names, schema.fields()),
            names,
            batch: None,
            row: 0,
            done: false,
        })
    }

    /// Make the next row the one at `row` of `batch`, reading batches as it takes: `None` at the
    /// end of the file, and after an error, which ends the reading.
    fn ready(&mut self) -> Option<Result<usize>> {
        loop {
            if self.done {
                return None;
            }
            if let Some(b) = &self.batch {
                if self.row < b.num_rows() {
                    self.row += 1;
                    return Some(Ok(self.row - 1));
                }
            }
            match self.reader.next() {
                None => {
                    self.done = true;
                    return None;
                }
                Some(Ok(b)) => {
                    self.batch = Some(b);
                    self.row = 0;
                }
                Some(Err(e)) => {
                    self.done = true;
                    let msg = e.to_string();
                    let hint = if msg.contains("Disabled feature") {
                        " (this build reads Snappy and uncompressed Parquet, and zstd with \
                         `--features zstd`)"
                    } else {
                        ""
                    };
                    return Some(Err(err(format!("{msg}{hint}"))));
                }
            }
        }
    }
}

/// Whether a column of `f`'s type has a reading; why not, if not.
fn readable(f: &Field) -> std::result::Result<(), String> {
    use DataType as T;
    match f.data_type() {
        T::Null
        | T::Boolean
        | T::Int8
        | T::Int16
        | T::Int32
        | T::Int64
        | T::UInt8
        | T::UInt16
        | T::UInt32
        | T::UInt64
        | T::Float16
        | T::Float32
        | T::Float64
        | T::Utf8
        | T::LargeUtf8
        | T::Utf8View
        | T::Binary
        | T::LargeBinary
        | T::BinaryView
        | T::FixedSizeBinary(_)
        | T::Date32
        | T::Date64
        | T::Time32(_)
        | T::Time64(_)
        | T::Timestamp(_, _)
        | T::Duration(_)
        | T::Decimal128(_, _)
        | T::Decimal256(_, _) => Ok(()),
        T::List(i) | T::LargeList(i) | T::FixedSizeList(i, _) => readable(i),
        T::Struct(fields) => fields.iter().try_for_each(|c| readable(c)),
        T::Map(entries, _) => readable(entries),
        T::Dictionary(k, v) if k.is_dictionary_key_type() => {
            readable(&Field::new(f.name(), (**v).clone(), true))
        }
        other => Err(format!(
            "is of type {other}, which a Parquet input does not read"
        )),
    }
}

impl Iterator for ParquetRecords {
    type Item = Result<Value>;

    fn next(&mut self) -> Option<Self::Item> {
        let i = match self.ready()? {
            Ok(i) => i,
            Err(e) => return Some(Err(e)),
        };
        let b = self.batch.as_ref().expect("a row is read from a batch");
        let mut m = Map::with_capacity(self.names.len());
        for (name, col) in self.names.iter().zip(b.columns()) {
            match cell(col.as_ref(), i) {
                Ok(v) => {
                    m.insert(name.clone(), v);
                }
                Err(e) => {
                    self.done = true;
                    return Some(Err(err(format!("column `{name}`: {e}"))));
                }
            }
        }
        Some(Ok(Value::Object(m)))
    }
}

fn number(f: f64) -> Value {
    Number::from_f64(f).map_or(Value::Null, Value::Number)
}

/// A float as the decimal its writer meant: the shortest that reads back as the same `f32`.
fn widen(f: f32) -> Value {
    number(f.to_string().parse().unwrap_or(f64::from(f)))
}

fn base64(b: &[u8]) -> Value {
    Value::String(base64::engine::general_purpose::STANDARD.encode(b))
}

// A value that is there and cannot be written as what it means is an error, never a null:
// a nullable column would take the null without a reject, and the value would be gone.

/// Text `write` appends to a new string, as a value.
fn text_value(
    write: impl FnOnce(&mut String) -> std::result::Result<(), String>,
) -> std::result::Result<Value, String> {
    let mut s = String::new();
    write(&mut s).map(|()| Value::String(s))
}

fn date(days: i64) -> std::result::Result<Value, String> {
    text_value(|s| date_into(days, s))
}

/// A date's text, from days since the epoch, appended to `out`.
fn date_into(days: i64, out: &mut String) -> std::result::Result<(), String> {
    use std::fmt::Write as _;
    let d = i32::try_from(days)
        .ok()
        .and_then(|d| chrono::NaiveDate::from_num_days_from_ce_opt(d.checked_add(719_163)?))
        .ok_or_else(|| format!("a date {days} days from 1970-01-01, past any date"))?;
    write!(out, "{}", d.format("%Y-%m-%d")).map_err(|e| e.to_string())
}

fn time(nanos: i64) -> std::result::Result<Value, String> {
    text_value(|s| time_into(nanos, s))
}

/// A time of day's text, from nanoseconds after midnight, appended to `out`.
fn time_into(nanos: i64, out: &mut String) -> std::result::Result<(), String> {
    use std::fmt::Write as _;
    let secs = nanos.div_euclid(1_000_000_000);
    let sub = nanos.rem_euclid(1_000_000_000) as u32;
    let t = u32::try_from(secs)
        .ok()
        .and_then(|s| chrono::NaiveTime::from_num_seconds_from_midnight_opt(s, sub))
        .ok_or_else(|| format!("a time of day {nanos} ns after midnight, past a day"))?;
    write!(out, "{}", t.format("%H:%M:%S%.f")).map_err(|e| e.to_string())
}

fn instant(nanos: i128) -> std::result::Result<Value, String> {
    text_value(|s| instant_into(nanos, s))
}

/// An instant's RFC 3339 text in UTC, from nanoseconds since the epoch, appended to `out`.
fn instant_into(nanos: i128, out: &mut String) -> std::result::Result<(), String> {
    let secs = nanos.div_euclid(1_000_000_000);
    let sub = nanos.rem_euclid(1_000_000_000) as u32;
    let t = i64::try_from(secs)
        .ok()
        .and_then(|s| chrono::DateTime::from_timestamp(s, sub))
        .ok_or_else(|| format!("an instant {nanos} ns from 1970, past any date"))?;
    out.push_str(&t.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true));
    Ok(())
}

/// A decimal's unscaled digits at `scale`: a number while a float holds it exactly (15 digits),
/// else its text.
fn decimal(unscaled: String, scale: i8, precision: u8) -> Value {
    let (neg, digits) = match unscaled.strip_prefix('-') {
        Some(d) => (true, d.to_string()),
        None => (false, unscaled),
    };
    let text = if scale <= 0 {
        format!("{digits}{}", "0".repeat(scale.unsigned_abs() as usize))
    } else {
        let s = scale as usize;
        if digits.len() > s {
            format!(
                "{}.{}",
                &digits[..digits.len() - s],
                &digits[digits.len() - s..]
            )
        } else {
            format!("0.{}{digits}", "0".repeat(s - digits.len()))
        }
    };
    let text = if neg { format!("-{text}") } else { text };
    if usize::from(precision).max(digits.len()) <= 15 {
        if let Ok(f) = text.parse::<f64>() {
            return number(f);
        }
    }
    Value::String(text)
}

fn unit_nanos(unit: &TimeUnit) -> i128 {
    match unit {
        TimeUnit::Second => 1_000_000_000,
        TimeUnit::Millisecond => 1_000_000,
        TimeUnit::Microsecond => 1_000,
        TimeUnit::Nanosecond => 1,
    }
}

/// Row `i` of `a`, as JSON.
fn cell(a: &dyn Array, i: usize) -> std::result::Result<Value, String> {
    use DataType as T;
    if a.is_null(i) {
        return Ok(Value::Null);
    }
    Ok(match a.data_type() {
        T::Null => Value::Null,
        T::Boolean => Value::Bool(a.as_boolean().value(i)),
        T::Int8 => Value::from(a.as_primitive::<Int8Type>().value(i)),
        T::Int16 => Value::from(a.as_primitive::<Int16Type>().value(i)),
        T::Int32 => Value::from(a.as_primitive::<Int32Type>().value(i)),
        T::Int64 => Value::from(a.as_primitive::<Int64Type>().value(i)),
        T::UInt8 => Value::from(a.as_primitive::<UInt8Type>().value(i)),
        T::UInt16 => Value::from(a.as_primitive::<UInt16Type>().value(i)),
        T::UInt32 => Value::from(a.as_primitive::<UInt32Type>().value(i)),
        T::UInt64 => Value::from(a.as_primitive::<UInt64Type>().value(i)),
        T::Float16 => widen(a.as_primitive::<Float16Type>().value(i).to_f32()),
        T::Float32 => widen(a.as_primitive::<Float32Type>().value(i)),
        T::Float64 => number(a.as_primitive::<Float64Type>().value(i)),
        T::Utf8 => Value::String(a.as_string::<i32>().value(i).to_string()),
        T::LargeUtf8 => Value::String(a.as_string::<i64>().value(i).to_string()),
        T::Utf8View => Value::String(a.as_string_view().value(i).to_string()),
        T::Binary => base64(a.as_binary::<i32>().value(i)),
        T::LargeBinary => base64(a.as_binary::<i64>().value(i)),
        T::BinaryView => base64(a.as_binary_view().value(i)),
        T::FixedSizeBinary(_) => base64(a.as_fixed_size_binary().value(i)),
        T::Date32 => date(i64::from(a.as_primitive::<Date32Type>().value(i)))?,
        T::Date64 => date(
            a.as_primitive::<Date64Type>()
                .value(i)
                .div_euclid(86_400_000),
        )?,
        T::Time32(TimeUnit::Second) => {
            time(i64::from(a.as_primitive::<Time32SecondType>().value(i)) * 1_000_000_000)?
        }
        T::Time32(_) => {
            time(i64::from(a.as_primitive::<Time32MillisecondType>().value(i)) * 1_000_000)?
        }
        T::Time64(TimeUnit::Microsecond) => {
            // Saturated, a value past a day stays past one (an error), never wraps into a day.
            time(
                a.as_primitive::<Time64MicrosecondType>()
                    .value(i)
                    .saturating_mul(1_000),
            )?
        }
        T::Time64(_) => time(a.as_primitive::<Time64NanosecondType>().value(i))?,
        T::Timestamp(unit, _) => {
            let v = match unit {
                TimeUnit::Second => a.as_primitive::<TimestampSecondType>().value(i),
                TimeUnit::Millisecond => a.as_primitive::<TimestampMillisecondType>().value(i),
                TimeUnit::Microsecond => a.as_primitive::<TimestampMicrosecondType>().value(i),
                TimeUnit::Nanosecond => a.as_primitive::<TimestampNanosecondType>().value(i),
            };
            instant(i128::from(v) * unit_nanos(unit))?
        }
        T::Duration(unit) => Value::from(match unit {
            TimeUnit::Second => a.as_primitive::<DurationSecondType>().value(i),
            TimeUnit::Millisecond => a.as_primitive::<DurationMillisecondType>().value(i),
            TimeUnit::Microsecond => a.as_primitive::<DurationMicrosecondType>().value(i),
            TimeUnit::Nanosecond => a.as_primitive::<DurationNanosecondType>().value(i),
        }),
        T::Decimal128(p, s) => decimal(
            a.as_primitive::<Decimal128Type>().value(i).to_string(),
            *s,
            *p,
        ),
        T::Decimal256(p, s) => decimal(
            a.as_primitive::<Decimal256Type>().value(i).to_string(),
            *s,
            *p,
        ),
        T::List(_) => list(a.as_list::<i32>().value(i).as_ref())?,
        T::LargeList(_) => list(a.as_list::<i64>().value(i).as_ref())?,
        T::FixedSizeList(_, _) => list(a.as_fixed_size_list().value(i).as_ref())?,
        T::Struct(_) => {
            let s = a.as_struct();
            let mut m = Map::with_capacity(s.num_columns());
            for (f, c) in s.fields().iter().zip(s.columns()) {
                m.insert(f.name().clone(), cell(c.as_ref(), i)?);
            }
            Value::Object(m)
        }
        T::Map(_, _) => {
            let entries = a.as_map().value(i);
            let (keys, values) = (entries.column(0), entries.column(1));
            // A dictionary of strings is string keys too, as its values read.
            let text_keys = match keys.data_type() {
                T::Dictionary(_, v) => matches!(v.as_ref(), T::Utf8 | T::LargeUtf8 | T::Utf8View),
                t => matches!(t, T::Utf8 | T::LargeUtf8 | T::Utf8View),
            };
            if text_keys {
                let mut m = Map::with_capacity(entries.len());
                for j in 0..entries.len() {
                    if let Value::String(k) = cell(keys.as_ref(), j)? {
                        m.insert(k, cell(values.as_ref(), j)?);
                    }
                }
                Value::Object(m)
            } else {
                let mut out = Vec::with_capacity(entries.len());
                for j in 0..entries.len() {
                    let mut kv = Map::with_capacity(2);
                    kv.insert("key".into(), cell(keys.as_ref(), j)?);
                    kv.insert("value".into(), cell(values.as_ref(), j)?);
                    out.push(Value::Object(kv));
                }
                Value::Array(out)
            }
        }
        T::Dictionary(k, _) => {
            macro_rules! key {
                ($t:ty) => {{
                    let d = a.as_dictionary::<$t>();
                    (
                        key_at(d.keys().value(i), d.values().len())?,
                        d.values().clone(),
                    )
                }};
            }
            let (at, values) = match k.as_ref() {
                T::Int8 => key!(Int8Type),
                T::Int16 => key!(Int16Type),
                T::Int32 => key!(Int32Type),
                T::Int64 => key!(Int64Type),
                T::UInt8 => key!(UInt8Type),
                T::UInt16 => key!(UInt16Type),
                T::UInt32 => key!(UInt32Type),
                T::UInt64 => key!(UInt64Type),
                other => return Err(format!("a dictionary keyed by {other}")),
            };
            cell(values.as_ref(), at)?
        }
        other => {
            return Err(format!(
                "is of type {other}, which a Parquet input does not read"
            ))
        }
    })
}

/// Items `s..e` of a child array of `len` items, by a list's or a map's offsets: an error, never
/// an index past them, where a damaged file's offsets say otherwise. (The value path reads a
/// list through Arrow's own slice of it.)
#[cfg(feature = "tape")]
fn span(
    s: impl TryInto<usize>,
    e: impl TryInto<usize>,
    len: usize,
) -> std::result::Result<std::ops::Range<usize>, String> {
    match (s.try_into(), e.try_into()) {
        (Ok(s), Ok(e)) if s <= e && e <= len => Ok(s..e),
        _ => Err("offsets past their items (the file is damaged)".into()),
    }
}

/// A dictionary key `k` as a place among its `len` values: an error, never an index past them,
/// where a damaged file's key says otherwise.
fn key_at(k: impl TryInto<usize>, len: usize) -> std::result::Result<usize, String> {
    match k.try_into() {
        Ok(k) if k < len => Ok(k),
        _ => Err("a dictionary key past its values (the file is damaged)".into()),
    }
}

fn list(items: &dyn Array) -> std::result::Result<Value, String> {
    (0..items.len())
        .map(|j| cell(items, j))
        .collect::<std::result::Result<Vec<_>, _>>()
        .map(Value::Array)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use arrow_array::builder::{Int32Builder, ListBuilder, MapBuilder, StringBuilder};
    use arrow_array::{
        ArrayRef, Date32Array, Decimal128Array, DictionaryArray, Float32Array, Int64Array,
        StringArray, StructArray, TimestampMillisecondArray,
    };
    use parquet::arrow::ArrowWriter;
    use serde_json::json;

    fn write(path: &Path, batch: &RecordBatch) {
        let f = File::create(path).unwrap();
        let mut w = ArrowWriter::try_new(f, batch.schema(), None).unwrap();
        w.write(batch).unwrap();
        w.close().unwrap();
    }

    #[test]
    fn a_time_past_a_day_is_no_time_and_dictionary_keys_are_string_keys() {
        use arrow_array::builder::{MapBuilder, StringDictionaryBuilder};
        use arrow_array::types::Int32Type;
        use arrow_array::{Array, Time64MicrosecondArray};
        // Saturated rather than wrapped: an error, not a wrong time, and never a null a nullable
        // column would take silently. A date past any date likewise.
        let t = Time64MicrosecondArray::from(vec![i64::MAX, 3_600_000_000]);
        assert!(cell(&t, 0).unwrap_err().contains("past a day"));
        assert_eq!(cell(&t, 1).unwrap(), serde_json::json!("01:00:00"));
        let d = arrow_array::Date32Array::from(vec![Some(i32::MAX), Some(0), None]);
        assert!(cell(&d, 0).unwrap_err().contains("past any date"));
        assert_eq!(cell(&d, 1).unwrap(), serde_json::json!("1970-01-01"));
        assert_eq!(cell(&d, 2).unwrap(), Value::Null);
        // A map whose string keys are dictionary-encoded reads as an object, as plain ones do.
        let mut m = MapBuilder::new(
            None,
            StringDictionaryBuilder::<Int32Type>::new(),
            arrow_array::builder::Int64Builder::new(),
        );
        m.keys().append_value("k");
        m.values().append_value(7);
        m.append(true).unwrap();
        let m = m.finish();
        assert!(matches!(
            m.keys().data_type(),
            arrow_schema::DataType::Dictionary(..)
        ));
        assert_eq!(cell(&m, 0).unwrap(), serde_json::json!({"k": 7}));
    }

    #[test]
    fn a_parquet_file_reads_as_json_records_of_its_columns() {
        let dir = std::env::temp_dir().join(format!("ss-pq-in-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("orders.parquet");
        let mut tags = ListBuilder::new(StringBuilder::new());
        tags.values().append_value("a");
        tags.values().append_value("b");
        tags.append(true);
        tags.append(false);
        let mut attrs = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
        attrs.keys().append_value("k");
        attrs.values().append_value(7);
        attrs.append(true).unwrap();
        attrs.append(true).unwrap();
        let customer = StructArray::from(vec![(
            Arc::new(Field::new("name", DataType::Utf8, true)),
            Arc::new(StringArray::from(vec![Some("Ada"), None])) as ArrayRef,
        )]);
        let status: DictionaryArray<Int32Type> = vec!["new", "paid"].into_iter().collect();
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("id", Arc::new(Int64Array::from(vec![1, 2]))),
            ("rate", Arc::new(Float32Array::from(vec![0.1, f32::NAN]))),
            (
                "amount",
                Arc::new(
                    Decimal128Array::from(vec![12345, -5])
                        .with_precision_and_scale(9, 2)
                        .unwrap(),
                ),
            ),
            ("day", Arc::new(Date32Array::from(vec![20_421, 0]))),
            (
                "at",
                Arc::new(
                    TimestampMillisecondArray::from(vec![1_764_374_400_123, -1])
                        .with_timezone("+05:00"),
                ),
            ),
            ("tags", Arc::new(tags.finish())),
            ("attrs", Arc::new(attrs.finish())),
            ("customer", Arc::new(customer)),
            ("status", Arc::new(status)),
        ];
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        write(&path, &batch);
        let rows: Vec<Value> = ParquetRecords::open(&path)
            .unwrap()
            .collect::<Result<_>>()
            .unwrap();
        assert_eq!(
            rows,
            [
                json!({"id": 1, "rate": 0.1, "amount": 123.45, "day": "2025-11-29",
                       "at": "2025-11-29T00:00:00.123Z", "tags": ["a", "b"],
                       "attrs": {"k": 7}, "customer": {"name": "Ada"}, "status": "new"}),
                json!({"id": 2, "rate": null, "amount": -0.05, "day": "1970-01-01",
                       "at": "1969-12-31T23:59:59.999Z", "tags": null, "attrs": {},
                       "customer": {"name": null}, "status": "paid"}),
            ]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_damaged_files_offsets_and_dictionary_keys_are_errors_not_indexes() {
        assert_eq!(key_at(2i32, 3), Ok(2));
        assert!(key_at(-1i32, 3).is_err());
        assert!(key_at(3u8, 3).is_err());
        #[cfg(feature = "tape")]
        {
            assert_eq!(span(1i32, 3i32, 3), Ok(1..3));
            assert!(span(2i64, 1i64, 3).is_err());
            assert!(span(0i32, 4i32, 3).is_err());
            assert!(span(-1i32, 1i32, 3).is_err());
        }
    }

    #[test]
    fn a_column_with_no_reading_is_refused_by_name_when_opened() {
        use arrow_schema::IntervalUnit;
        let f = Field::new("gap", DataType::Interval(IntervalUnit::DayTime), true);
        assert!(readable(&f).unwrap_err().contains("does not read"));
        assert_eq!(
            decimal("123456789012345678".into(), 2, 18),
            json!("1234567890123456.78")
        );
        assert_eq!(decimal("5".into(), -2, 3), json!(500.0));
        assert_eq!(time(45_000_250_000_000).unwrap(), json!("12:30:00.250"));
    }
}
