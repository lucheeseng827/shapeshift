//! Row digests of Arrow record batches: the row-digest spec for a program that holds a
//! table's rows itself, because it read them from Parquet, Iceberg or a query.
//!
//! The digest of a row here is the digest a store computes for the same row with the
//! spec's SQL, so a file and a warehouse table can be compared by two numbers.
//!
//! A type with no family under the spec (a list, a struct, a map, binary, a time of day,
//! an interval, a decimal over 38 digits, a half-precision float) is refused by name,
//! never printed and hoped for.
//!
//! A timestamp finer than a microsecond is compared at the microsecond it falls in: a
//! change below that is not seen.

use arrow_array::cast::AsArray;
use arrow_array::types::*;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, Schema, TimeUnit};

use crate::row_digest::native::{digest, float_text, write_cell, Checksum, Value};
use crate::row_digest::{compare_as, CompareAs, Family};

/// A column that is compared, and how.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub compare: CompareAs,
}

/// An Arrow type's family, or `None` for one the spec refuses.
pub fn family(data_type: &DataType) -> Option<Family> {
    use DataType::*;
    Some(match data_type {
        Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64 => {
            Family::Exact { scale: Some(0) }
        }
        // A negative scale is a whole number that ends in zeros.
        Decimal32(_, s) | Decimal64(_, s) | Decimal128(_, s) => Family::Exact {
            scale: Some(u32::from(s.max(&0).unsigned_abs())),
        },
        Float32 | Float64 => Family::Float,
        Boolean => Family::Boolean,
        Date32 | Date64 => Family::Date,
        Timestamp(_, zone) => Family::Timestamp {
            zoned: zone.is_some(),
        },
        Utf8 | LargeUtf8 | Utf8View => Family::Text,
        Dictionary(_, values) => return family(values),
        _ => return None,
    })
}

/// The columns of `schema`, each compared with a column of its own type, in the spec's
/// order. `Err` names the columns that cannot be compared.
///
/// `float_digits` is the places a float is rounded to
/// ([`crate::row_digest::DEFAULT_FLOAT_DIGITS`] unless there is a reason).
pub fn columns(schema: &Schema, float_digits: u32) -> Result<Vec<Column>, String> {
    let mut refused = Vec::new();
    let mut out = Vec::new();
    for field in schema.fields() {
        let name = field.name().clone();
        match family(field.data_type()).and_then(|f| compare_as(f, f, float_digits)) {
            Some(compare) => out.push(Column { name, compare }),
            None => refused.push(format!("`{name}` ({})", field.data_type())),
        }
    }
    if !refused.is_empty() {
        return Err(format!("no digest for a column of {}", refused.join(", ")));
    }
    in_order(&mut out)?;
    Ok(out)
}

/// The spec's order: by lower-cased name, which must tell the columns apart.
fn in_order(columns: &mut [Column]) -> Result<(), String> {
    columns.sort_by_cached_key(|c| c.name.to_lowercase());
    match columns
        .windows(2)
        .find(|w| w[0].name.to_lowercase() == w[1].name.to_lowercase())
    {
        Some(w) => Err(format!(
            "two columns are named `{}`, ignoring case",
            w[0].name.to_lowercase()
        )),
        None => Ok(()),
    }
}

/// The digest of every row of `batch`, over `columns` in any order.
///
/// A column the batch does not have is NULL in every row, as one added to a table after
/// a file was written is. `Err` is a value the spec refuses, or a column whose type
/// cannot be compared as asked.
pub fn row_digests(batch: &RecordBatch, columns: &[Column]) -> Result<Vec<u64>, String> {
    let mut columns = columns.to_vec();
    in_order(&mut columns)?;
    let cells = columns
        .iter()
        .map(|c| match batch.column_by_name(&c.name) {
            Some(a) => writer(a, c.compare).map_err(|e| format!("column `{}`: {e}", c.name)),
            None => Ok(null()),
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut text = String::new();
    (0..batch.num_rows())
        .map(|row| {
            text.clear();
            for (write, c) in cells.iter().zip(&columns) {
                write(row, &mut text)
                    .map_err(|e| format!("column `{}`, row {row}: {e}", c.name))?;
            }
            Ok(digest(&text))
        })
        .collect()
}

/// Add `batch`'s rows to a table's checksum.
pub fn add(to: &mut Checksum, batch: &RecordBatch, columns: &[Column]) -> Result<(), String> {
    row_digests(batch, columns)?
        .into_iter()
        .for_each(|d| to.add(d));
    Ok(())
}

/// Writes one row's cell of one column.
type Writer = Box<dyn Fn(usize, &mut String) -> Result<(), String>>;

fn null() -> Writer {
    Box::new(|_, out| {
        write_cell(out, &Value::Null);
        Ok(())
    })
}

/// A writer of `a`'s values, each through `value`, and of its nulls.
fn cells<A: Array + 'static>(
    a: A,
    value: impl Fn(&A, usize, &mut String) -> Result<(), String> + 'static,
) -> Writer {
    Box::new(move |row, out| {
        if a.is_null(row) {
            write_cell(out, &Value::Null);
            Ok(())
        } else {
            value(&a, row, out)
        }
    })
}

const TOO_WIDE: &str = "a number that does not fit 38 digits once scaled";

/// `v` at `scale` places, written at `places`: rounded with a 5 going away from zero.
fn rescale(v: i128, scale: i32, places: u32) -> Result<i128, String> {
    // Zero at any scale, one whose power of ten does not fit among them.
    if v == 0 {
        return Ok(0);
    }
    let shift = places as i32 - scale;
    let power = |n: u32| 10i128.checked_pow(n).ok_or(TOO_WIDE);
    let scaled = if shift >= 0 {
        v.checked_mul(power(shift.unsigned_abs())?)
            .ok_or(TOO_WIDE)?
    } else {
        let by = power(shift.unsigned_abs())?;
        v / by + i128::from((v % by).unsigned_abs() * 2 >= by.unsigned_abs()) * v.signum()
    };
    if scaled.unsigned_abs() >= 10u128.pow(38) {
        return Err(TOO_WIDE.into());
    }
    Ok(scaled)
}

fn writer(a: &ArrayRef, compare: CompareAs) -> Result<Writer, String> {
    use DataType::*;
    macro_rules! number {
        ($t:ty, $scale:expr, $places:expr) => {{
            let (scale, places) = ($scale, $places);
            cells(a.as_primitive::<$t>().clone(), move |a, row, out| {
                let v = rescale(i128::from(a.value(row)), scale, places)?;
                write_cell(out, &Value::Scaled(v));
                Ok(())
            })
        }};
    }
    macro_rules! float {
        ($t:ty, $places:expr) => {{
            let places = $places;
            cells(a.as_primitive::<$t>().clone(), move |a, row, out| {
                let text = float_text(f64::from(a.value(row)), places).ok_or(TOO_WIDE)?;
                write_cell(out, &Value::Float(&text));
                Ok(())
            })
        }};
    }
    macro_rules! timestamp {
        ($t:ty, $micros:expr) => {
            cells(a.as_primitive::<$t>().clone(), |a, row, out| {
                let v = $micros(a.value(row)).ok_or("a timestamp too far away to count")?;
                write_cell(out, &Value::Timestamp(v));
                Ok(())
            })
        };
    }
    macro_rules! text {
        ($a:expr) => {
            cells($a.clone(), |a, row, out| {
                write_cell(out, &Value::Text(a.value(row)));
                Ok(())
            })
        };
    }
    Ok(match (compare, a.data_type()) {
        (_, Null) => null(),
        (_, Dictionary(_, values)) => {
            let plain = arrow_cast::cast(a, values).map_err(|e| e.to_string())?;
            writer(&plain, compare)?
        }
        (CompareAs::Scaled { places, .. }, t) => match t {
            Int8 => number!(Int8Type, 0, places),
            Int16 => number!(Int16Type, 0, places),
            Int32 => number!(Int32Type, 0, places),
            Int64 => number!(Int64Type, 0, places),
            UInt8 => number!(UInt8Type, 0, places),
            UInt16 => number!(UInt16Type, 0, places),
            UInt32 => number!(UInt32Type, 0, places),
            UInt64 => number!(UInt64Type, 0, places),
            Decimal32(_, s) => number!(Decimal32Type, i32::from(*s), places),
            Decimal64(_, s) => number!(Decimal64Type, i32::from(*s), places),
            Decimal128(_, s) => number!(Decimal128Type, i32::from(*s), places),
            // Widened first, which is exact.
            Float32 => float!(Float32Type, places),
            Float64 => float!(Float64Type, places),
            other => return Err(format!("{other} is not a number")),
        },
        (CompareAs::Boolean, Boolean) => cells(a.as_boolean().clone(), |a, row, out| {
            write_cell(out, &Value::Boolean(a.value(row)));
            Ok(())
        }),
        (CompareAs::Date, Date32) => {
            cells(a.as_primitive::<Date32Type>().clone(), |a, row, out| {
                write_cell(out, &Value::Date(a.value(row)));
                Ok(())
            })
        }
        (CompareAs::Date, Date64) => {
            cells(a.as_primitive::<Date64Type>().clone(), |a, row, out| {
                let days = a.value(row).div_euclid(86_400_000);
                let days = i32::try_from(days).map_err(|_| "a date too far away to count")?;
                write_cell(out, &Value::Date(days));
                Ok(())
            })
        }
        // The number an instant is stored as is already UTC, whatever zone it is shown in.
        (CompareAs::Timestamp, Timestamp(unit, _)) => match unit {
            TimeUnit::Second => {
                timestamp!(TimestampSecondType, |v: i64| v.checked_mul(1_000_000))
            }
            TimeUnit::Millisecond => {
                timestamp!(TimestampMillisecondType, |v: i64| v.checked_mul(1_000))
            }
            TimeUnit::Microsecond => timestamp!(TimestampMicrosecondType, Some),
            TimeUnit::Nanosecond => {
                timestamp!(TimestampNanosecondType, |v: i64| Some(v.div_euclid(1_000)))
            }
        },
        (CompareAs::Text, Utf8) => text!(a.as_string::<i32>()),
        (CompareAs::Text, LargeUtf8) => text!(a.as_string::<i64>()),
        (CompareAs::Text, Utf8View) => text!(a.as_string_view()),
        (compare, other) => return Err(format!("{other} is not compared as {compare}")),
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use arrow_array::*;
    use arrow_schema::Field;

    // On its own, so that it stays in place in a copy where it starts with `crate`.
    use crate::row_digest::native::row_digest;

    fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(n, a)| (n, a, true)))
            .unwrap()
    }

    fn all(b: &RecordBatch) -> Result<Vec<u64>, String> {
        row_digests(b, &columns(&b.schema(), 6)?)
    }

    #[test]
    fn a_batch_digests_as_the_reference_does_whatever_the_order_of_its_columns() {
        let amount = Decimal128Array::from(vec![Some(150), None])
            .with_precision_and_scale(12, 2)
            .unwrap();
        let b = batch(vec![
            ("ok", Arc::new(BooleanArray::from(vec![true, false]))),
            (
                "Note",
                Arc::new(StringArray::from(vec![Some("é1"), Some("")])),
            ),
            ("amount", Arc::new(amount)),
            ("day", Arc::new(Date32Array::from(vec![20_454, -1]))),
            (
                "at",
                Arc::new(
                    TimestampMicrosecondArray::from(vec![Some(5), None])
                        .with_timezone("Asia/Kuala_Lumpur"),
                ),
            ),
            ("ratio", Arc::new(Float64Array::from(vec![0.5, f64::NAN]))),
        ]);
        let (half, nan) = (
            float_text(0.5, 6).unwrap(),
            float_text(f64::NAN, 6).unwrap(),
        );
        let expected = vec![
            row_digest(&[
                Value::Scaled(150),
                Value::Timestamp(5),
                Value::Date(20_454),
                Value::Text("é1"),
                Value::Boolean(true),
                Value::Float(&half),
            ]),
            row_digest(&[
                Value::Null,
                Value::Null,
                Value::Date(-1),
                Value::Text(""),
                Value::Boolean(false),
                Value::Float(&nan),
            ]),
        ];
        assert_eq!(all(&b).unwrap(), expected);

        let mut sum = Checksum::default();
        add(&mut sum, &b, &columns(&b.schema(), 6).unwrap()).unwrap();
        assert_eq!(sum.row_count, 2);
        assert_eq!(sum.sum, expected.iter().map(|d| u128::from(*d)).sum());
    }

    #[test]
    fn the_same_value_digests_alike_in_every_type_that_holds_it() {
        let same = |arrays: Vec<ArrayRef>, compare| {
            let digests: Vec<_> = arrays
                .into_iter()
                .map(|a| {
                    let column = Column {
                        name: "v".into(),
                        compare,
                    };
                    row_digests(&batch(vec![("v", a)]), &[column]).unwrap()
                })
                .collect();
            assert!(digests.windows(2).all(|w| w[0] == w[1]), "{digests:?}");
        };
        let decimal = |v: i128, s: i8| -> ArrayRef {
            Arc::new(
                Decimal128Array::from(vec![v])
                    .with_precision_and_scale(20, s)
                    .unwrap(),
            )
        };
        same(
            vec![
                Arc::new(Int8Array::from(vec![7])),
                Arc::new(Int64Array::from(vec![7])),
                Arc::new(UInt64Array::from(vec![7])),
                Arc::new(Float32Array::from(vec![7.0])),
                decimal(700, 2),
                decimal(70_000_000, 7),
            ],
            CompareAs::Scaled {
                places: 6,
                round: true,
            },
        );
        same(
            vec![
                Arc::new(TimestampSecondArray::from(vec![-1])),
                Arc::new(TimestampMillisecondArray::from(vec![-1_000])),
                // One nanosecond into the microsecond is in that microsecond.
                Arc::new(TimestampNanosecondArray::from(vec![-999_999_999])),
            ],
            CompareAs::Timestamp,
        );
        same(
            vec![
                Arc::new(StringArray::from(vec!["paid"])),
                Arc::new(LargeStringArray::from(vec!["paid"])),
                Arc::new(StringViewArray::from(vec!["paid"])),
                Arc::new(
                    vec!["paid"]
                        .into_iter()
                        .collect::<DictionaryArray<Int32Type>>(),
                ),
            ],
            CompareAs::Text,
        );
        same(
            vec![
                Arc::new(Date32Array::from(vec![-1])),
                Arc::new(Date64Array::from(vec![-86_400_000])),
            ],
            CompareAs::Date,
        );
    }

    #[test]
    fn a_number_is_rounded_with_a_five_going_away_from_zero_and_refused_past_38_digits() {
        assert_eq!(rescale(150, 2, 4), Ok(15_000));
        assert_eq!(rescale(25, 1, 0), Ok(3));
        assert_eq!(rescale(-25, 1, 0), Ok(-3));
        assert_eq!(rescale(24, 1, 0), Ok(2));
        assert_eq!(rescale(-4, 1, 0), Ok(0));
        assert_eq!(rescale(7, -2, 0), Ok(700));
        assert_eq!(rescale(10i128.pow(37), 0, 0), Ok(10i128.pow(37)));
        assert_eq!(rescale(0, -39, 0), Ok(0));
        assert!(rescale(1, -39, 0).is_err());
        assert!(rescale(10i128.pow(37), 0, 1).is_err());
        assert!(rescale(i128::MAX, 0, 2).is_err());
    }

    #[test]
    fn what_has_no_family_is_named_and_a_column_a_file_lacks_is_null() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("raw", DataType::Binary, true),
            Field::new("t", DataType::Time64(TimeUnit::Microsecond), true),
        ]);
        let error = columns(&schema, 6).unwrap_err();
        assert!(
            error.contains("`raw`") && error.contains("`t`") && !error.contains("`id`"),
            "{error}"
        );
        let schema = Schema::new(vec![
            Field::new("ID", DataType::Int64, false),
            Field::new("id", DataType::Int64, false),
        ]);
        assert!(columns(&schema, 6).unwrap_err().contains("ignoring case"));

        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("later", DataType::Utf8, true),
        ]);
        let b = batch(vec![("id", Arc::new(Int64Array::from(vec![1])))]);
        assert_eq!(
            row_digests(&b, &columns(&schema, 6).unwrap()).unwrap(),
            vec![row_digest(&[Value::Scaled(1), Value::Null])]
        );
        let wrong = Column {
            name: "id".into(),
            compare: CompareAs::Text,
        };
        assert!(row_digests(&b, &[wrong]).unwrap_err().contains("`id`"));
    }
}
