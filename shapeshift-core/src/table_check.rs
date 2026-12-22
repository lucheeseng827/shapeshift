//! Quality rules over rows already in a table: what `shapeshift check` runs on the data files
//! another engine wrote (Spark, Flink, PyIceberg). The rules are `quality:`'s, compiled as a
//! run compiles them; the rows come as Arrow arrays, as the files are read, a batch at a time,
//! so a check holds one batch and the `unique` keys, never the table.
//!
//! Nothing is written, so nothing is quarantined: a rule's policy says how bad a broken row is.
//! A row whose strongest broken rule is `quarantine` or `error` is one a run would not have
//! written, and the check counts it as a breach; `warn` is reported and is no breach.

use std::borrow::Cow;

use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Float32Type, Float64Type, Int32Type, Int64Type};
use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Float32Array, Float64Array,
    Int32Array, Int64Array, LargeBinaryArray, LargeStringArray, StringArray, StringViewArray,
};
use arrow_schema::{DataType, TimeUnit};

use crate::error::{Result, ShapeError};
use crate::quality::{Quality, QualityReport, QualityRule, Verdict};
use crate::shaper::Cell;
use crate::types::ColumnType;

const DAY_US: i64 = 86_400_000_000;

/// The rules, run over rows a table holds.
pub struct TableCheck {
    quality: Quality,
    columns: Vec<(String, ColumnType)>,
    breaching: u64,
    first_breach: Option<String>,
    /// The column freshness is read from, among `columns`, and the newest event time seen
    /// there, in microseconds.
    event_time: Option<usize>,
    newest: Option<i64>,
}

impl TableCheck {
    /// Compile `rules` against `columns`: each column the rules (and freshness) read, with
    /// the type its values are checked as. A batch handed to [`TableCheck::check_batch`]
    /// carries them in this order. `event_time`, when given, is one of them, a timestamp or
    /// a date: the newest value read there is the table's freshness. `now_us` is the check's
    /// start, for `max_lateness`.
    pub fn new(
        rules: &[QualityRule],
        columns: &[(&str, ColumnType)],
        merge_on: &[String],
        event_time: Option<&str>,
        now_us: i64,
    ) -> Result<TableCheck> {
        let quality = Quality::compile(rules, columns, merge_on, now_us)?.in_table();
        let event_time = match event_time {
            None => None,
            Some(name) => {
                let Some(i) = columns.iter().position(|(c, _)| *c == name) else {
                    return Err(ShapeError::Schema(format!(
                        "the event time `{name}` is not a column the check reads"
                    )));
                };
                if !matches!(
                    columns[i].1,
                    ColumnType::Timestamp | ColumnType::TimestampTz | ColumnType::Date
                ) {
                    return Err(ShapeError::Schema(format!(
                        "the event time `{name}` is {}: it must be a timestamp, a timestamptz or \
                         a date",
                        columns[i].1.as_str()
                    )));
                }
                Some(i)
            }
        };
        Ok(TableCheck {
            quality,
            columns: columns.iter().map(|(n, t)| (n.to_string(), *t)).collect(),
            breaching: 0,
            first_breach: None,
            event_time,
            newest: None,
        })
    }

    /// Check the live rows of one batch read from `file`. `arrays` holds each column given to
    /// [`TableCheck::new`], in that order, each `rows` long; `None` for a column the file
    /// predates (an additive schema change), which is null in every row. `start` is the file
    /// position of the batch's first row, and a position in `deleted` (sorted) was deleted
    /// from the table: that row is not live, and is skipped.
    pub fn check_batch(
        &mut self,
        file: &str,
        arrays: &[Option<&dyn Array>],
        rows: usize,
        start: u64,
        deleted: &[u64],
    ) -> Result<()> {
        if arrays.len() != self.columns.len() {
            return Err(ShapeError::Schema(format!(
                "internal error: {} column(s) handed to a check of {}",
                arrays.len(),
                self.columns.len()
            )));
        }
        let readers = arrays
            .iter()
            .zip(&self.columns)
            .map(|(a, (name, ty))| Reader::new(*a, *ty, name, file, rows))
            .collect::<Result<Vec<_>>>()?;
        self.quality.in_file(file);
        let mut next = deleted.partition_point(|&p| p < start);
        let mut cells: Vec<Cell<'_>> = Vec::with_capacity(readers.len());
        for row in 0..rows {
            let pos = start + row as u64;
            while next < deleted.len() && deleted[next] < pos {
                next += 1;
            }
            if next < deleted.len() && deleted[next] == pos {
                continue;
            }
            cells.clear();
            cells.extend(readers.iter().map(|r| r.cell(row)));
            if let Some(i) = self.event_time {
                let at = match cells[i] {
                    Cell::Ts(us) => Some(us),
                    Cell::Date(d) => Some(i64::from(d).saturating_mul(DAY_US)),
                    _ => None,
                };
                if let Some(at) = at {
                    self.newest = Some(self.newest.map_or(at, |n| n.max(at)));
                }
            }
            self.quality.note_record();
            self.quality.at(pos);
            match self.quality.check(&cells) {
                Verdict::Write => {}
                Verdict::Quarantine(why) | Verdict::Error(why) => {
                    self.breaching += 1;
                    if self.first_breach.is_none() {
                        self.first_breach = Some(format!("{file}, position {pos}: {why}"));
                    }
                }
            }
        }
        Ok(())
    }

    /// What the rules found.
    pub fn report(&self) -> QualityReport {
        self.quality.report()
    }

    /// Rows whose strongest broken rule is `quarantine` or `error`: rows a run would not have
    /// written.
    pub fn rows_breaching(&self) -> u64 {
        self.breaching
    }

    /// The first of them: its file, its position and the rule it broke.
    pub fn first_breach(&self) -> Option<&str> {
        self.first_breach.as_deref()
    }

    /// The newest event time read, in microseconds since the epoch (a date counts as its
    /// midnight). `None` with no event time, or when every row read had none.
    pub fn newest_event_us(&self) -> Option<i64> {
        self.newest
    }
}

/// One column of a batch, read as the type it is checked as.
enum Reader<'a> {
    Null,
    Bool(&'a BooleanArray),
    I64(&'a Int64Array),
    I32(&'a Int32Array),
    F64(&'a Float64Array),
    F32(&'a Float32Array),
    Utf8(&'a StringArray),
    Large(&'a LargeStringArray),
    View(&'a StringViewArray),
    Bin(&'a BinaryArray),
    LargeBin(&'a LargeBinaryArray),
    BinView(&'a BinaryViewArray),
    Date(&'a Date32Array),
    /// A timestamp in its own unit (Iceberg's are microseconds; an engine's Arrow may say
    /// otherwise), with or without a zone: the value is the instant either way.
    Ts(&'a dyn Array, &'a [i64], TimeUnit),
}

impl<'a> Reader<'a> {
    fn new(
        array: Option<&'a dyn Array>,
        ty: ColumnType,
        name: &str,
        file: &str,
        rows: usize,
    ) -> Result<Reader<'a>> {
        let Some(a) = array else {
            return Ok(Reader::Null);
        };
        if a.len() != rows {
            return Err(ShapeError::Schema(format!(
                "{file}: column `{name}` has {} value(s) in a batch of {rows} row(s)",
                a.len()
            )));
        }
        Ok(match (ty, a.data_type()) {
            (_, DataType::Null) => Reader::Null,
            (ColumnType::Bool, DataType::Boolean) => Reader::Bool(a.as_boolean()),
            (ColumnType::Int64 | ColumnType::Int32, DataType::Int64) => {
                Reader::I64(a.as_primitive::<Int64Type>())
            }
            (ColumnType::Int64 | ColumnType::Int32, DataType::Int32) => {
                Reader::I32(a.as_primitive::<Int32Type>())
            }
            (ColumnType::Float64 | ColumnType::Float32, DataType::Float64) => {
                Reader::F64(a.as_primitive::<Float64Type>())
            }
            (ColumnType::Float64 | ColumnType::Float32, DataType::Float32) => {
                Reader::F32(a.as_primitive::<Float32Type>())
            }
            (ColumnType::String | ColumnType::Json, DataType::Utf8) => Reader::Utf8(a.as_string()),
            (ColumnType::String | ColumnType::Json, DataType::LargeUtf8) => {
                Reader::Large(a.as_string())
            }
            (ColumnType::String | ColumnType::Json, DataType::Utf8View) => {
                Reader::View(a.as_string_view())
            }
            (ColumnType::Binary, DataType::Binary) => Reader::Bin(a.as_binary::<i32>()),
            (ColumnType::Binary, DataType::LargeBinary) => Reader::LargeBin(a.as_binary::<i64>()),
            (ColumnType::Binary, DataType::BinaryView) => Reader::BinView(a.as_binary_view()),
            (ColumnType::Date, DataType::Date32) => Reader::Date(a.as_primitive::<Date32Type>()),
            (ColumnType::Timestamp | ColumnType::TimestampTz, DataType::Timestamp(unit, _)) => {
                let values: &[i64] = match unit {
                    TimeUnit::Second => a
                        .as_primitive::<arrow_array::types::TimestampSecondType>()
                        .values(),
                    TimeUnit::Millisecond => a
                        .as_primitive::<arrow_array::types::TimestampMillisecondType>()
                        .values(),
                    TimeUnit::Microsecond => a
                        .as_primitive::<arrow_array::types::TimestampMicrosecondType>()
                        .values(),
                    TimeUnit::Nanosecond => a
                        .as_primitive::<arrow_array::types::TimestampNanosecondType>()
                        .values(),
                };
                Reader::Ts(a, values, *unit)
            }
            (ty, other) => {
                return Err(ShapeError::Schema(format!(
                    "{file}: column `{name}` holds {other}, and the check reads it as {}",
                    ty.as_str()
                )))
            }
        })
    }

    fn cell(&self, row: usize) -> Cell<'a> {
        fn get<A: Array>(a: &A, row: usize, f: impl FnOnce() -> Cell<'static>) -> Cell<'static> {
            if a.is_null(row) {
                Cell::Null
            } else {
                f()
            }
        }
        match self {
            Reader::Null => Cell::Null,
            Reader::Bool(a) => get(*a, row, || Cell::Bool(a.value(row))),
            Reader::I64(a) => get(*a, row, || Cell::I64(a.value(row))),
            Reader::I32(a) => get(*a, row, || Cell::I64(i64::from(a.value(row)))),
            Reader::F64(a) => get(*a, row, || Cell::F64(a.value(row))),
            Reader::F32(a) => get(*a, row, || Cell::F64(widen(a.value(row)))),
            Reader::Date(a) => get(*a, row, || Cell::Date(a.value(row))),
            Reader::Utf8(a) if !a.is_null(row) => Cell::Str(Cow::Borrowed(a.value(row))),
            Reader::Large(a) if !a.is_null(row) => Cell::Str(Cow::Borrowed(a.value(row))),
            Reader::View(a) if !a.is_null(row) => Cell::Str(Cow::Borrowed(a.value(row))),
            Reader::Utf8(_) | Reader::Large(_) | Reader::View(_) => Cell::Null,
            Reader::Bin(a) => get(*a, row, || Cell::Bytes(a.value(row).to_vec())),
            Reader::LargeBin(a) => get(*a, row, || Cell::Bytes(a.value(row).to_vec())),
            Reader::BinView(a) => get(*a, row, || Cell::Bytes(a.value(row).to_vec())),
            Reader::Ts(a, values, unit) => {
                if a.is_null(row) {
                    return Cell::Null;
                }
                let v = values[row];
                Cell::Ts(match unit {
                    TimeUnit::Second => v.saturating_mul(1_000_000),
                    TimeUnit::Millisecond => v.saturating_mul(1_000),
                    TimeUnit::Microsecond => v,
                    TimeUnit::Nanosecond => v.div_euclid(1_000),
                })
            }
        }
    }
}

/// A `float` as the decimal its writer meant: the shortest that reads back as the same `f32`
/// (`0.1f32` is `0.1`), not its exact binary value (`0.10000000149…`), which a rule's bound of
/// `0.1` would find above it.
fn widen(v: f32) -> f64 {
    v.to_string().parse().unwrap_or(f64::from(v))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, TimestampMillisecondArray};
    use std::sync::Arc;

    fn rules(yaml: &str) -> Vec<QualityRule> {
        serde_yaml::from_str(yaml).unwrap()
    }

    #[test]
    fn a_check_reads_each_arrow_kind_skips_deleted_rows_and_counts_breaches_by_policy() {
        let rules = rules(
            "- { rule: range, column: amount, min: 0, policy: quarantine }\n\
             - { rule: accepted_values, column: status, values: [new, paid] }\n\
             - { rule: unique, columns: [id] }\n\
             - { rule: not_null, column: at, policy: error }\n",
        );
        let cols = [
            ("id", ColumnType::Int64),
            ("amount", ColumnType::Float64),
            ("status", ColumnType::String),
            ("at", ColumnType::Timestamp),
        ];
        let mut c = TableCheck::new(&rules, &cols, &[], Some("at"), 0).unwrap();
        // An engine's own Arrow: 32-bit ints and floats, large strings, milliseconds.
        let id: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 2, 3, 1]));
        let amount: ArrayRef = Arc::new(Float32Array::from(vec![1.0, -1.0, 2.0, 3.0, 4.0]));
        let status: ArrayRef = Arc::new(LargeStringArray::from(vec![
            "new", "paid", "lost", "new", "new",
        ]));
        let at: ArrayRef = Arc::new(TimestampMillisecondArray::from(vec![
            Some(1_000),
            Some(5_000),
            None,
            Some(9_000),
            Some(2_000),
        ]));
        let arrays = [
            Some(id.as_ref()),
            Some(amount.as_ref()),
            Some(status.as_ref()),
            Some(at.as_ref()),
        ];
        // The batch starts at position 10 of its file; position 13 (id 3, the newest event)
        // was deleted.
        c.check_batch("f.parquet", &arrays, 5, 10, &[4, 13, 99])
            .unwrap();
        let r = c.report();
        assert_eq!(r.rows_checked, 4);
        let failed: Vec<u64> = r.rules.iter().map(|r| r.failed).collect();
        // range: -1; accepted: lost; unique: the second 2 and the second 1; not_null: one.
        assert_eq!(failed, [1, 1, 2, 1]);
        assert_eq!(r.rows_quarantined, 0, "nothing is quarantined in a table");
        // Breaches: -1 (quarantine) and the null `at` (error); warn-only rows are not.
        assert_eq!(c.rows_breaching(), 2);
        assert_eq!(
            c.first_breach(),
            Some("f.parquet, position 11: rule `range(amount)`: amount is -1.0")
        );
        let first = r.rules[2].first_failure.as_ref().unwrap();
        assert_eq!(
            (first.file.as_deref(), first.position, first.record),
            (Some("f.parquet"), Some(12), 3)
        );
        assert_eq!(
            c.newest_event_us(),
            Some(5_000_000),
            "the deleted row is not read"
        );
    }

    #[test]
    fn a_float_is_read_as_the_decimal_its_writer_meant() {
        // `0.1f32` is 0.10000000149… exactly: read so, it would break `max: 0.1`.
        let rules = rules(
            "- { rule: range, column: x, min: 0.1, max: 0.3 }\n\
             - { rule: accepted_values, column: x, values: [0.1, 0.2, 0.3] }\n",
        );
        let mut c = TableCheck::new(&rules, &[("x", ColumnType::Float64)], &[], None, 0).unwrap();
        let x: ArrayRef = Arc::new(Float32Array::from(vec![0.1, 0.2, 0.3, f32::NAN]));
        c.check_batch("f.parquet", &[Some(x.as_ref())], 4, 0, &[])
            .unwrap();
        let failed: Vec<u64> = c.report().rules.iter().map(|r| r.failed).collect();
        assert_eq!(failed, [1, 1], "only the NaN breaks either rule");
        assert_eq!(widen(0.1), 0.1);
        assert_eq!(widen(16_777_217.0), 16_777_216.0);
        assert!(widen(f32::NAN).is_nan());
        assert_eq!(widen(f32::INFINITY), f64::INFINITY);
    }

    #[test]
    fn a_column_a_file_predates_is_null_and_a_wrong_kind_is_refused() {
        let rules = rules("- { rule: not_null, column: email }\n");
        let mut c =
            TableCheck::new(&rules, &[("email", ColumnType::String)], &[], None, 0).unwrap();
        c.check_batch("old.parquet", &[None], 3, 0, &[]).unwrap();
        assert_eq!(c.report().rules[0].failed, 3);
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let e = c
            .check_batch("new.parquet", &[Some(ints.as_ref())], 1, 0, &[])
            .unwrap_err()
            .to_string();
        assert!(e.contains("new.parquet: column `email` holds Int64"), "{e}");
        let e = TableCheck::new(
            &rules,
            &[("email", ColumnType::String)],
            &[],
            Some("email"),
            0,
        )
        .err()
        .unwrap()
        .to_string();
        assert!(
            e.contains("must be a timestamp, a timestamptz or a date"),
            "{e}"
        );
    }
}
