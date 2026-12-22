//! Equality deletes, as another engine writes them (Flink in upsert mode): read from their
//! files, and applied to the rows of the data files they delete from.
//!
//! An equality-delete file lists values of some columns, named by field id (its
//! `equality_ids`). A row of a data file is deleted when its values in those columns equal one
//! of the file's rows, a null equal to a null, and, as Iceberg's spec has it:
//!
//! - the data file's data sequence number is below the delete file's, and
//! - the delete file is of an unpartitioned spec (it applies in every partition), or the data
//!   file is of the same spec and partition.
//!
//! A data file that lacks a delete's column takes its value as a rule's column would: its
//! identity partition's value, the field's initial default, or null.
//!
//! Only the delete files that can reach a data file read are read: of a partition one of them
//! is of (or of every partition), and above the lowest data sequence number among those. A
//! delete file's rows are held in memory as keys: each once per scope (its columns, and its
//! partition or none), with the highest sequence number of a file that lists it. A row is
//! deleted when that number is above its file's. Past [`MAX_KEY_BYTES`] the table is refused,
//! with what to do instead: the engine reads in bounded memory, and a table whose equality
//! deletes outgrow that wants another engine's compaction first.
//!
//! `check` applies them to the rows it reads, a merge to the rows it reads keys from, and a
//! compaction to the rows it rewrites (it then removes the delete files).

use std::collections::{HashMap, HashSet};

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Date64Type, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Int8Type, Time32MillisecondType, Time32SecondType, Time64MicrosecondType,
    Time64NanosecondType, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType, UInt16Type, UInt32Type, UInt8Type,
};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, SchemaRef, TimeUnit};
use parquet::arrow::ProjectionMask;
use serde_json::Value;

use shapeshift_core::{Result, ShapeError};

use crate::avro::ManifestEntry;
use crate::columns::{has_field_ids, identity_partitions, initial_default, initial_defaults};
use crate::files::{batch_err, RangedParquet, TableFiles};
use crate::metadata::IceField;
use crate::partition::PartVal;

fn err(msg: impl Into<String>) -> ShapeError {
    ShapeError::Sink(msg.into())
}

/// The most a table's equality deletes may hold in memory, keys and their bookkeeping
/// together, as [`PER_KEY`] estimates it. A table past it is refused: its equality deletes
/// want another engine's compaction first. The estimate is of the keys held: while the map grows, it briefly
/// holds its old table and its new one, so the peak can be up to half as much again.
pub const MAX_KEY_BYTES: usize = 512 << 20;

/// What one key costs beyond its own bytes: its slot in the map (the vector's 24 bytes and
/// the 8 of its number, at a load of 7/8 down to half that just after the map doubles, and a
/// control byte), and its own allocation's header and rounding.
const PER_KEY: usize = 112;

/// Where a delete file applies: the columns it matches on (ascending field ids), and the
/// partition it is of, or `None` for every partition (a file of an unpartitioned spec).
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct Scope {
    ids: Vec<i32>,
    partition: Option<(i32, Vec<PartVal>)>,
}

/// One scope's keys.
#[derive(Default)]
struct Keys {
    /// Each key, with the highest data sequence number of a delete file that lists it.
    seq: HashMap<Vec<u8>, i64>,
    /// The highest of those numbers: a data file at or above it is untouched here.
    top: i64,
}

/// A table's equality deletes, read.
#[derive(Default)]
pub struct EqualityDeletes {
    scopes: HashMap<Scope, Keys>,
    /// What the keys hold in memory, as [`MAX_KEY_BYTES`] counts it.
    bytes: usize,
    /// Delete files read: those that could apply to a data file read.
    pub files: u64,
}

/// Where a data file's rows take a delete column's values from.
pub enum EqColumn<'c> {
    /// The file's own column.
    Array(ArrayRef),
    /// One value for every row, encoded as a key's part ([`value_key`], or [`NULL_KEY`]).
    Value(&'c [u8]),
}

/// A null, as a key's part: a column a data file lacks, with no value from its metadata.
pub const NULL_KEY: &[u8] = &[NULL];

/// The deletes that apply to one data file: for each set of columns, the scopes that hold a
/// key newer than the file.
pub struct ForFile<'a> {
    data_seq: i64,
    groups: Vec<(&'a [i32], Vec<&'a Keys>)>,
}

impl<'a> ForFile<'a> {
    /// Whether any delete applies to the file at all.
    pub fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    /// Whether a delete that applies to the file matches on field `id`.
    fn matches_on(&self, id: i32) -> bool {
        self.groups.iter().any(|(ids, _)| ids.contains(&id))
    }

    /// The rows of a batch the deletes remove, as offsets into the batch, ascending and each
    /// once (a merge's scan walks them beside its position deletes). `column`
    /// gives where a field id's values are: the batch's column, or one value for every row
    /// (`None` for an id the caller did not place, which is refused: no value is guessed).
    pub fn deleted_rows<'c>(
        &self,
        rows: usize,
        column: impl Fn(i32) -> Option<EqColumn<'c>>,
        path: &str,
    ) -> Result<Vec<usize>> {
        let mut out = Vec::new();
        if self.groups.is_empty() || rows == 0 {
            return Ok(out);
        }
        let columns: Vec<Vec<EqColumn<'c>>> = self
            .groups
            .iter()
            .map(|(ids, _)| {
                ids.iter()
                    .map(|&id| match column(id) {
                        Some(EqColumn::Array(a)) => flatten(&a, path).map(EqColumn::Array),
                        Some(value) => Ok(value),
                        None => Err(err(format!(
                            "{path}: field {id}, which an equality delete matches on, was not \
                             placed in the file"
                        ))),
                    })
                    .collect::<Result<_>>()
            })
            .collect::<Result<_>>()?;
        let mut key = Vec::new();
        for row in 0..rows {
            let mut deleted = false;
            for ((_, scopes), cols) in self.groups.iter().zip(&columns) {
                key.clear();
                for c in cols {
                    match c {
                        EqColumn::Array(a) => encode(a.as_ref(), row, &mut key, path)?,
                        EqColumn::Value(v) => key.extend_from_slice(v),
                    }
                }
                if scopes
                    .iter()
                    .any(|k| k.seq.get(&key).is_some_and(|&s| s > self.data_seq))
                {
                    deleted = true;
                    break;
                }
            }
            if deleted {
                out.push(row);
            }
        }
        Ok(out)
    }
}

impl EqualityDeletes {
    /// Read `entries`, a table's live equality-delete files, keeping only those that can
    /// delete from a data file to be read: `reads` holds each one's spec id, partition and
    /// data sequence number. `unpartitioned` holds the ids of the specs that partition nothing
    /// (no field, or only `void` ones): a delete file of one applies in every partition.
    /// `names` gives a field id's column names in a file written without field ids.
    pub fn load<F: TableFiles>(
        files: &F,
        entries: &[ManifestEntry],
        reads: &[(i32, &[PartVal], i64)],
        unpartitioned: &HashSet<i32>,
        names: impl Fn(i32) -> Vec<String>,
    ) -> Result<EqualityDeletes> {
        let mut out = EqualityDeletes::default();
        // The lowest data sequence number of the files read, of all and of each partition.
        let Some(lowest) = reads.iter().map(|r| r.2).min() else {
            return Ok(out);
        };
        let mut lowest_in: HashMap<(i32, &[PartVal]), i64> = HashMap::new();
        for &(spec, partition, seq) in reads {
            let low = lowest_in.entry((spec, partition)).or_insert(seq);
            *low = (*low).min(seq);
        }
        for e in entries {
            let path = e.file_path.as_str();
            let seq = e.sequence_number.ok_or_else(|| {
                err(format!(
                    "{path}: an equality-delete file without a sequence number"
                ))
            })?;
            // It deletes only from files below it in its partition (or in every partition): it
            // can reach no file read when none is.
            let global = e.partition.is_empty() || unpartitioned.contains(&e.spec_id);
            let low = if global {
                Some(lowest)
            } else {
                lowest_in.get(&(e.spec_id, e.partition.as_slice())).copied()
            };
            if low.map_or(true, |low| seq <= low) {
                continue;
            }
            if !e.file_format.eq_ignore_ascii_case("parquet") {
                return Err(err(format!(
                    "{path}: an equality-delete file in {}, which shapeshift does not read \
                     yet (it reads Parquet)",
                    e.file_format
                )));
            }
            if e.equality_ids.is_empty() {
                return Err(err(format!(
                    "{path}: an equality-delete file that names no columns (no equality_ids)"
                )));
            }
            let mut ids = e.equality_ids.clone();
            ids.sort_unstable();
            ids.dedup();
            let scope = Scope {
                ids: ids.clone(),
                partition: (!global).then(|| (e.spec_id, e.partition.clone())),
            };
            out.read_file(files, e, &scope, seq, &names)?;
            out.files += 1;
        }
        Ok(out)
    }

    fn read_file<F: TableFiles>(
        &mut self,
        files: &F,
        e: &ManifestEntry,
        scope: &Scope,
        seq: i64,
        names: &impl Fn(i32) -> Vec<String>,
    ) -> Result<()> {
        let path = e.file_path.as_str();
        let pq = RangedParquet::open(files, path, u64::try_from(e.file_size).ok())?;
        let schema = pq.schema().clone();
        let at: Vec<usize> = scope
            .ids
            .iter()
            .map(|&id| {
                locate(&schema, id, &names(id)).ok_or_else(|| {
                    err(format!(
                        "{path}: an equality-delete file with no top-level column for field \
                         {id}, which it deletes by (a column inside a struct is not read yet)"
                    ))
                })
            })
            .collect::<Result<_>>()?;
        let mut roots = at.clone();
        roots.sort_unstable();
        roots.dedup();
        let mask = ProjectionMask::roots(pq.parquet_schema(), roots.clone());
        // A projection keeps the file's order: each id's column's place in it.
        let place: Vec<usize> = at
            .iter()
            .map(|c| roots.binary_search(c).unwrap_or(usize::MAX))
            .collect();
        let keys = self.scopes.entry(scope.clone()).or_default();
        keys.top = keys.top.max(seq);
        let mut key = Vec::new();
        for rg in 0..pq.num_row_groups() {
            for batch in pq.row_group(rg, &mask)? {
                let batch = batch.map_err(|err| batch_err(path, err))?;
                let cols: Vec<ArrayRef> = place
                    .iter()
                    .map(|&i| flatten(batch.column(i), path))
                    .collect::<Result<_>>()?;
                for row in 0..batch.num_rows() {
                    key.clear();
                    for c in &cols {
                        encode(c.as_ref(), row, &mut key, path)?;
                    }
                    match keys.seq.get_mut(&key) {
                        Some(s) => *s = (*s).max(seq),
                        None => {
                            self.bytes += key.len() + PER_KEY;
                            if self.bytes > MAX_KEY_BYTES {
                                return Err(err(format!(
                                    "the table's equality deletes hold more than {} MiB of \
                                     keys, more than shapeshift holds in memory: compact the \
                                     table with an engine that applies them in parts first \
                                     (Spark's rewrite_data_files), then run this again",
                                    MAX_KEY_BYTES >> 20
                                )));
                            }
                            keys.seq.insert(key.clone(), seq);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// The distinct keys held, across every scope, and what they hold in memory (as
    /// [`MAX_KEY_BYTES`] counts it).
    pub fn held(&self) -> (usize, usize) {
        (self.scopes.values().map(|k| k.seq.len()).sum(), self.bytes)
    }

    /// Every field id a delete matches on.
    pub fn ids(&self) -> HashSet<i32> {
        self.scopes
            .keys()
            .flat_map(|s| s.ids.iter().copied())
            .collect()
    }

    /// The deletes that apply to a data file of `spec_id` and `partition`, at data sequence
    /// number `data_seq`.
    pub fn for_file(&self, spec_id: i32, partition: &[PartVal], data_seq: i64) -> ForFile<'_> {
        let mut groups: Vec<(&[i32], Vec<&Keys>)> = Vec::new();
        for (scope, keys) in &self.scopes {
            if keys.top <= data_seq {
                continue;
            }
            let applies = match &scope.partition {
                None => true,
                Some((spec, part)) => *spec == spec_id && part.as_slice() == partition,
            };
            if !applies {
                continue;
            }
            match groups
                .iter_mut()
                .find(|(ids, _)| *ids == scope.ids.as_slice())
            {
                Some((_, scopes)) => scopes.push(keys),
                None => groups.push((&scope.ids, vec![keys])),
            }
        }
        ForFile { data_seq, groups }
    }
}

/// The ids of the specs that partition nothing: no field, or only `void` ones (a v1 table's
/// dropped partition fields). A delete file of one applies in every partition.
pub(crate) fn unpartitioned_specs(meta: &Value) -> HashSet<i32> {
    meta["partition-specs"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|spec| {
            spec["fields"]
                .as_array()
                .into_iter()
                .flatten()
                .all(|f| f["transform"].as_str() == Some("void"))
        })
        .filter_map(|spec| {
            spec["spec-id"]
                .as_i64()
                .and_then(|id| i32::try_from(id).ok())
        })
        .collect()
}

/// Where a data file's rows take a column an equality delete matches on from: the file's column,
/// at its place in a batch read, or one value (encoded as a key's part) for every row.
enum EqFrom {
    File(usize),
    Value(Vec<u8>),
}

/// Where a data file's rows take each column the equality deletes match on from
/// ([`Placement::place`]).
#[derive(Default)]
pub(crate) struct Placed(Vec<(i32, EqFrom)>);

impl Placed {
    /// Field `id`'s values in a batch the file was read as: what [`ForFile::deleted_rows`]
    /// asks for. `None` for an id that was not placed.
    pub(crate) fn column<'b>(&'b self, batch: &RecordBatch, id: i32) -> Option<EqColumn<'b>> {
        self.0.iter().find(|(i, _)| *i == id).map(|(_, f)| match f {
            EqFrom::File(c) => EqColumn::Array(batch.column(*c).clone()),
            EqFrom::Value(k) => EqColumn::Value(k),
        })
    }
}

/// The columns a table's equality deletes match on, and what its metadata gives a data file's
/// rows for one the file holds no id of ([`crate::columns`]): its identity partition value,
/// then a column the name mapping finds, then the field's initial default, then null.
pub(crate) struct Placement<'m> {
    /// Each field id a delete matches on, with its Iceberg type and the names a file with no
    /// ids holds it by. Ascending by id.
    ids: Vec<(i32, String, Vec<String>)>,
    identity: HashMap<(i32, i32), usize>,
    defaults: HashMap<i32, &'m Value>,
}

impl<'m> Placement<'m> {
    /// The placement of `ids` (none when no delete reaches a file read), as `fields` type them
    /// and `names` names them in a file with no ids.
    pub(crate) fn new(
        ids: impl IntoIterator<Item = i32>,
        fields: &[IceField],
        names: impl Fn(i32) -> Vec<String>,
        meta: &'m Value,
    ) -> Self {
        let mut ids: Vec<(i32, String, Vec<String>)> = ids
            .into_iter()
            .map(|id| {
                let ty = fields
                    .iter()
                    .find(|f| f.id == id)
                    .map_or_else(String::new, |f| f.iceberg_type.clone());
                (id, ty, names(id))
            })
            .collect();
        ids.sort_unstable_by_key(|(id, _, _)| *id);
        Placement {
            ids,
            identity: identity_partitions(meta),
            defaults: initial_defaults(meta),
        }
    }

    /// No delete reaches a file read: nothing to place.
    pub(crate) fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }

    /// The file's own columns a delete matches on, by their places among its top-level
    /// columns: what to read of it.
    pub(crate) fn roots<'s>(&'s self, schema: &'s SchemaRef) -> impl Iterator<Item = usize> + 's {
        self.ids
            .iter()
            .filter_map(move |(id, _, names)| locate(schema, *id, names))
    }

    /// Where `entry`'s rows take each column the deletes in `eq` (those that apply to it)
    /// match on from; a column only another file's deletes match on is not placed, so what
    /// it holds cannot refuse this one. `schema` is the file's; `at` maps a column's place
    /// among its top-level columns to its place in a batch read of it.
    pub(crate) fn place(
        &self,
        eq: &ForFile<'_>,
        entry: &ManifestEntry,
        schema: &SchemaRef,
        at: impl Fn(usize) -> usize,
        path: &str,
    ) -> Result<Placed> {
        let by_ids = has_field_ids(schema);
        let mut out = Vec::with_capacity(self.ids.len());
        for (id, ty, names) in &self.ids {
            let (id, ty) = (*id, ty.as_str());
            if !eq.matches_on(id) {
                continue;
            }
            let c = locate(schema, id, names).map(&at);
            // A column found by its id is the file's own.
            if let (true, Some(c)) = (by_ids, c) {
                out.push((id, EqFrom::File(c)));
                continue;
            }
            // A value the manifest or the schema gives: the partition's, or, for a column the
            // file lacks, the field's initial default.
            let given = self
                .identity
                .get(&(entry.spec_id, id))
                .and_then(|&k| entry.partition.get(k))
                .map(|v| (Some(v.clone()), "partition value"))
                .or_else(|| match c {
                    Some(_) => None,
                    None => self
                        .defaults
                        .get(&id)
                        .map(|d| (initial_default(d, ty), "initial default")),
                });
            let from = match (given, c) {
                (Some((v, what)), _) => {
                    EqFrom::Value(v.and_then(|v| value_key(&v, ty)).ok_or_else(|| {
                        err(format!(
                            "{path}: the {what} of field {id} ({ty}), which an equality delete \
                             matches on, cannot be compared yet"
                        ))
                    })?)
                }
                (None, Some(c)) => EqFrom::File(c),
                (None, None) => EqFrom::Value(NULL_KEY.to_vec()),
            };
            out.push((id, from));
        }
        Ok(Placed(out))
    }
}

/// A column's place among a file's top-level columns: by field id, or, in a file written with
/// no ids at all, by one of `names`.
pub fn locate(schema: &SchemaRef, id: i32, names: &[String]) -> Option<usize> {
    let fields = schema.fields();
    let id_of = |i: usize| {
        fields[i]
            .metadata()
            .get("PARQUET:field_id")
            .and_then(|v| v.parse::<i32>().ok())
    };
    if fields
        .iter()
        .any(|f| f.metadata().contains_key("PARQUET:field_id"))
    {
        (0..fields.len()).find(|&i| id_of(i) == Some(id))
    } else {
        fields.iter().position(|f| names.contains(f.name()))
    }
}

/// A dictionary-encoded column as its plain values.
fn flatten(a: &ArrayRef, path: &str) -> Result<ArrayRef> {
    let Some(dict) = a.as_any_dictionary_opt() else {
        return Ok(a.clone());
    };
    arrow_select::take::take(dict.values().as_ref(), dict.keys(), None)
        .map_err(|e| err(format!("{path}: {e}")))
}

// A value's kind, the first byte of its encoding. The kinds are Iceberg's, not Arrow's: an
// `int` column a file holds and the `long` it was promoted to compare as one, as do a `float`
// and a `double`, and a timestamp in any unit.
const NULL: u8 = 0;
const BOOL: u8 = 1;
const INTEGER: u8 = 2;
const FLOAT: u8 = 3;
const STRING: u8 = 4;
const BINARY: u8 = 5;
const DATE: u8 = 6;
const TIMESTAMP: u8 = 7;
const TIME: u8 = 8;
const DECIMAL: u8 = 9;

/// A value its metadata gives a data file's column (its identity partition's, or the field's
/// initial default), as [`encode`] encodes the same value read from a file: `None` for a value
/// that is not of `iceberg_type`, or of a type a delete is not compared on yet.
pub fn value_key(v: &PartVal, iceberg_type: &str) -> Option<Vec<u8>> {
    let mut key = Vec::new();
    match (iceberg_type, v) {
        (_, PartVal::Null) => key.push(NULL),
        ("boolean", PartVal::Bool(b)) => {
            key.push(BOOL);
            key.push(u8::from(*b));
        }
        ("int" | "long", PartVal::Int(n)) => int(&mut key, (*n).into()),
        ("int" | "long", PartVal::Long(n)) => int(&mut key, *n),
        ("float" | "double", PartVal::Float(f)) => float(&mut key, (*f).into()),
        ("float" | "double", PartVal::Double(d)) => float(&mut key, *d),
        ("string", PartVal::Str(s)) => bytes(&mut key, STRING, s.as_bytes()),
        ("date", PartVal::Int(d)) => {
            key.push(DATE);
            key.extend_from_slice(&i64::from(*d).to_le_bytes());
        }
        ("timestamp" | "timestamptz", PartVal::Long(us)) => {
            wide(&mut key, TIMESTAMP, i128::from(*us) * 1_000)
        }
        ("timestamp_ns" | "timestamptz_ns", PartVal::Long(ns)) => {
            wide(&mut key, TIMESTAMP, i128::from(*ns))
        }
        ("time", PartVal::Long(us)) => wide(&mut key, TIME, i128::from(*us) * 1_000),
        _ => return None,
    }
    Some(key)
}

fn int(key: &mut Vec<u8>, n: i64) {
    key.push(INTEGER);
    key.extend_from_slice(&n.to_le_bytes());
}

/// A float's NaNs are one value, as Iceberg's Java readers compare them; `-0.0` stays apart
/// from `0.0`, as there.
fn float(key: &mut Vec<u8>, f: f64) {
    key.push(FLOAT);
    let bits = if f.is_nan() {
        f64::NAN.to_bits()
    } else {
        f.to_bits()
    };
    key.extend_from_slice(&bits.to_le_bytes());
}

/// Bytes after their length, so that two columns never run together.
fn bytes(key: &mut Vec<u8>, kind: u8, b: &[u8]) {
    key.push(kind);
    key.extend_from_slice(&(b.len() as u64).to_le_bytes());
    key.extend_from_slice(b);
}

fn wide(key: &mut Vec<u8>, kind: u8, n: i128) {
    key.push(kind);
    key.extend_from_slice(&n.to_le_bytes());
}

/// Nanoseconds in one of `unit`.
fn nanos(unit: &TimeUnit) -> i128 {
    match unit {
        TimeUnit::Second => 1_000_000_000,
        TimeUnit::Millisecond => 1_000_000,
        TimeUnit::Microsecond => 1_000,
        TimeUnit::Nanosecond => 1,
    }
}

/// Append row `i` of `a` to `key`: its kind, then its value, so that two values are equal
/// exactly when their encodings are.
fn encode(a: &dyn Array, i: usize, key: &mut Vec<u8>, path: &str) -> Result<()> {
    if a.is_null(i) {
        key.push(NULL);
        return Ok(());
    }
    match a.data_type() {
        DataType::Boolean => {
            key.push(BOOL);
            key.push(u8::from(a.as_boolean().value(i)));
        }
        DataType::Int8 => int(key, a.as_primitive::<Int8Type>().value(i).into()),
        DataType::Int16 => int(key, a.as_primitive::<Int16Type>().value(i).into()),
        DataType::Int32 => int(key, a.as_primitive::<Int32Type>().value(i).into()),
        DataType::Int64 => int(key, a.as_primitive::<Int64Type>().value(i)),
        DataType::UInt8 => int(key, a.as_primitive::<UInt8Type>().value(i).into()),
        DataType::UInt16 => int(key, a.as_primitive::<UInt16Type>().value(i).into()),
        DataType::UInt32 => int(key, a.as_primitive::<UInt32Type>().value(i).into()),
        DataType::Float32 => float(key, a.as_primitive::<Float32Type>().value(i).into()),
        DataType::Float64 => float(key, a.as_primitive::<Float64Type>().value(i)),
        DataType::Utf8 => bytes(key, STRING, a.as_string::<i32>().value(i).as_bytes()),
        DataType::LargeUtf8 => bytes(key, STRING, a.as_string::<i64>().value(i).as_bytes()),
        DataType::Utf8View => bytes(key, STRING, a.as_string_view().value(i).as_bytes()),
        DataType::Binary => bytes(key, BINARY, a.as_binary::<i32>().value(i)),
        DataType::LargeBinary => bytes(key, BINARY, a.as_binary::<i64>().value(i)),
        DataType::BinaryView => bytes(key, BINARY, a.as_binary_view().value(i)),
        DataType::FixedSizeBinary(_) => bytes(key, BINARY, a.as_fixed_size_binary().value(i)),
        DataType::Date32 => {
            let days = i64::from(a.as_primitive::<Date32Type>().value(i));
            key.push(DATE);
            key.extend_from_slice(&days.to_le_bytes());
        }
        DataType::Date64 => {
            let days = a
                .as_primitive::<Date64Type>()
                .value(i)
                .div_euclid(86_400_000);
            key.push(DATE);
            key.extend_from_slice(&days.to_le_bytes());
        }
        DataType::Timestamp(unit, _) => {
            let v = match unit {
                TimeUnit::Second => a.as_primitive::<TimestampSecondType>().value(i),
                TimeUnit::Millisecond => a.as_primitive::<TimestampMillisecondType>().value(i),
                TimeUnit::Microsecond => a.as_primitive::<TimestampMicrosecondType>().value(i),
                TimeUnit::Nanosecond => a.as_primitive::<TimestampNanosecondType>().value(i),
            };
            wide(key, TIMESTAMP, i128::from(v) * nanos(unit));
        }
        DataType::Time32(unit) => {
            let v = match unit {
                TimeUnit::Second => a.as_primitive::<Time32SecondType>().value(i),
                _ => a.as_primitive::<Time32MillisecondType>().value(i),
            };
            wide(key, TIME, i128::from(v) * nanos(unit));
        }
        DataType::Time64(unit) => {
            let v = match unit {
                TimeUnit::Microsecond => a.as_primitive::<Time64MicrosecondType>().value(i),
                _ => a.as_primitive::<Time64NanosecondType>().value(i),
            };
            wide(key, TIME, i128::from(v) * nanos(unit));
        }
        DataType::Decimal128(_, scale) => {
            key.push(DECIMAL);
            key.push(*scale as u8);
            key.extend_from_slice(&a.as_primitive::<Decimal128Type>().value(i).to_le_bytes());
        }
        other => {
            return Err(err(format!(
                "{path}: an equality delete on a column of type {other}, which a check does \
                 not compare yet"
            )))
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use arrow_array::{
        Float32Array, Float64Array, Int32Array, Int64Array, StringArray, TimestampMicrosecondArray,
        TimestampNanosecondArray,
    };

    fn key(a: &dyn Array, i: usize) -> Vec<u8> {
        let mut k = Vec::new();
        encode(a, i, &mut k, "t").unwrap();
        k
    }

    #[test]
    fn values_equal_across_the_types_one_column_is_read_as_are_one_key() {
        // An `int` promoted to `long`: an older file reads 32 bits, a newer one 64.
        let (i, l) = (
            Int32Array::from(vec![Some(7), None]),
            Int64Array::from(vec![Some(7), None]),
        );
        assert_eq!(key(&i, 0), key(&l, 0));
        // Null is equal to null, and to nothing else.
        assert_eq!(key(&i, 1), key(&l, 1));
        assert_ne!(key(&i, 0), key(&l, 1));
        // A `float` promoted to `double`, and NaN equal to NaN.
        let (f, d) = (
            Float32Array::from(vec![1.5, f32::NAN]),
            Float64Array::from(vec![1.5, f64::NAN]),
        );
        assert_eq!(key(&f, 0), key(&d, 0));
        assert_eq!(key(&f, 1), key(&d, 1));
        assert_ne!(
            key(&Float64Array::from(vec![0.0]), 0),
            key(&Float64Array::from(vec![-0.0]), 0)
        );
        // A timestamp read in another unit (an INT96 column reads as nanoseconds).
        let (us, ns) = (
            TimestampMicrosecondArray::from(vec![1_700_000_000_000_000]),
            TimestampNanosecondArray::from(vec![1_700_000_000_000_000_000]),
        );
        assert_eq!(key(&us, 0), key(&ns, 0));
        // A number and the string of it are not one value.
        assert_ne!(key(&l, 0), key(&StringArray::from(vec!["7"]), 0));
    }

    #[test]
    fn two_columns_never_run_together() {
        // ("ab", "c") and ("a", "bc") are different keys: each string carries its length.
        let (x, y) = (
            StringArray::from(vec!["ab", "a"]),
            StringArray::from(vec!["c", "bc"]),
        );
        let two = |i| {
            let mut k = Vec::new();
            encode(&x, i, &mut k, "t").unwrap();
            encode(&y, i, &mut k, "t").unwrap();
            k
        };
        assert_ne!(two(0), two(1));
    }

    /// A delete file on field 1: its partition (or none, for every partition), its sequence
    /// number, and the values it lists.
    type Listing<'a> = (Option<(i32, Vec<PartVal>)>, i64, &'a [i64]);

    fn deletes(scopes: &[Listing]) -> EqualityDeletes {
        let mut out = EqualityDeletes::default();
        for (partition, seq, values) in scopes {
            let keys = out
                .scopes
                .entry(Scope {
                    ids: vec![1],
                    partition: partition.clone(),
                })
                .or_default();
            keys.top = keys.top.max(*seq);
            for v in *values {
                let s = keys
                    .seq
                    .entry(key(&Int64Array::from(vec![*v]), 0))
                    .or_insert(*seq);
                *s = (*s).max(*seq);
            }
        }
        out
    }

    fn deleted(
        d: &EqualityDeletes,
        spec: i32,
        part: &[PartVal],
        seq: i64,
        ids: &[i64],
    ) -> Vec<usize> {
        let col: ArrayRef = Arc::new(Int64Array::from(ids.to_vec()));
        d.for_file(spec, part, seq)
            .deleted_rows(
                ids.len(),
                |id| (id == 1).then(|| EqColumn::Array(col.clone())),
                "t",
            )
            .unwrap()
    }

    #[test]
    fn a_delete_applies_to_older_files_of_its_partition_or_to_all_when_unpartitioned() {
        let eu = vec![PartVal::Str("EU".into())];
        let us = vec![PartVal::Str("US".into())];
        let d = deletes(&[
            (Some((0, eu.clone())), 5, &[1, 2]),
            (Some((0, us.clone())), 5, &[3]),
            (None, 7, &[4]),
        ]);
        // Rows 1, 2 deleted in EU at a lower sequence number, and 4 everywhere below 7.
        assert_eq!(deleted(&d, 0, &eu, 4, &[1, 2, 3, 4, 5]), [0, 1, 3]);
        assert_eq!(deleted(&d, 0, &us, 4, &[1, 2, 3, 4, 5]), [2, 3]);
        // A file at the delete's own sequence number (written in the same commit) or above
        // is not deleted from.
        assert_eq!(deleted(&d, 0, &eu, 5, &[1, 2, 4]), [2]);
        assert_eq!(deleted(&d, 0, &eu, 7, &[1, 2, 4]), Vec::<usize>::new());
        // Another spec's partition of the same values is another partition.
        assert_eq!(deleted(&d, 1, &eu, 4, &[1, 2, 4]), [2]);
        assert!(d.for_file(0, &eu, 7).is_empty());
    }

    #[test]
    fn a_delete_reaches_its_partition_as_a_manifest_from_before_a_promotion_records_it() {
        // An identity partition on a column promoted from `int` to `long` (or `float` to
        // `double`): a data file's manifest from before the promotion records the narrower
        // value, and a delete's from after it the wider one. They are one partition.
        let d = deletes(&[
            (Some((0, vec![PartVal::Long(7)])), 5, &[1]),
            (Some((0, vec![PartVal::Double(1.5)])), 5, &[2]),
        ]);
        assert_eq!(deleted(&d, 0, &[PartVal::Int(7)], 4, &[1, 2]), [0]);
        assert_eq!(deleted(&d, 0, &[PartVal::Float(1.5)], 4, &[1, 2]), [1]);
        // And the other way round.
        let d = deletes(&[(Some((0, vec![PartVal::Int(7)])), 5, &[1])]);
        assert_eq!(deleted(&d, 0, &[PartVal::Long(7)], 4, &[1, 2]), [0]);
        assert!(d.for_file(0, &[PartVal::Long(8)], 4).is_empty());
    }

    #[test]
    fn a_key_listed_again_later_deletes_up_to_its_latest_listing() {
        // Key 1 deleted at 3, and again at 9: a file at 5 (the row written again between) is
        // deleted from by the second.
        let d = deletes(&[(None, 3, &[1]), (None, 9, &[1])]);
        assert_eq!(deleted(&d, 0, &[], 5, &[1]), [0]);
        assert_eq!(deleted(&d, 0, &[], 9, &[1]), Vec::<usize>::new());
    }

    #[test]
    fn a_column_the_data_file_lacks_reads_as_null() {
        let mut d = EqualityDeletes::default();
        let keys = d
            .scopes
            .entry(Scope {
                ids: vec![1],
                partition: None,
            })
            .or_default();
        keys.top = 2;
        keys.seq.insert(vec![NULL], 2);
        let f = d.for_file(0, &[], 1);
        let null = |_| Some(EqColumn::Value(NULL_KEY));
        assert_eq!(f.deleted_rows(3, null, "t").unwrap(), [0, 1, 2]);
        // An id the caller did not place is refused, never read as null.
        let e = f.deleted_rows(3, |_| None, "t").unwrap_err().to_string();
        assert!(
            e.contains("field 1, which an equality delete matches on"),
            "{e}"
        );
    }

    #[test]
    fn a_column_is_found_by_its_field_id_or_in_a_file_with_none_by_its_names() {
        use arrow_schema::{Field, Schema};
        let with_ids = |name: &str, id: &str| {
            Field::new(name, DataType::Int64, true).with_metadata(
                [("PARQUET:field_id".to_string(), id.to_string())]
                    .into_iter()
                    .collect(),
            )
        };
        let names = |n: &[&str]| n.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        // By id, whatever the name: a renamed column is still its field.
        let ids: SchemaRef = Arc::new(Schema::new(vec![with_ids("b", "2"), with_ids("a", "1")]));
        assert_eq!(locate(&ids, 1, &names(&["id"])), Some(1));
        assert_eq!(
            locate(&ids, 3, &names(&["b"])),
            None,
            "no name lookup in a file with ids"
        );
        // A file with no ids (one imported from Hive): by any of the names the mapping gives.
        let bare: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("x", DataType::Int64, true),
            Field::new("old_id", DataType::Int64, true),
        ]));
        assert_eq!(locate(&bare, 1, &names(&["id", "old_id"])), Some(1));
        assert_eq!(locate(&bare, 1, &names(&["id"])), None);
    }

    #[test]
    fn a_value_from_metadata_is_the_key_a_files_column_gives() {
        let cases: [(PartVal, &str, ArrayRef); 6] = [
            (PartVal::Int(7), "long", Arc::new(Int64Array::from(vec![7]))),
            (PartVal::Long(7), "int", Arc::new(Int32Array::from(vec![7]))),
            (
                PartVal::Float(1.5),
                "double",
                Arc::new(Float64Array::from(vec![1.5])),
            ),
            (
                PartVal::Str("EU".into()),
                "string",
                Arc::new(StringArray::from(vec!["EU"])),
            ),
            (
                PartVal::Long(1_700_000_000_000_000),
                "timestamptz",
                Arc::new(TimestampNanosecondArray::from(vec![
                    1_700_000_000_000_000_000,
                ])),
            ),
            (
                PartVal::Null,
                "string",
                Arc::new(StringArray::from(vec![None::<&str>])),
            ),
        ];
        for (v, ty, a) in cases {
            assert_eq!(value_key(&v, ty), Some(key(a.as_ref(), 0)), "{v:?} as {ty}");
        }
        // A date and the int of its days are not one value; nor is a value of another type.
        assert_ne!(
            value_key(&PartVal::Int(3), "date"),
            value_key(&PartVal::Int(3), "int")
        );
        assert_eq!(value_key(&PartVal::Str("7".into()), "long"), None);
    }

    #[test]
    fn a_file_is_placed_only_for_the_columns_the_deletes_that_reach_it_match_on() {
        use arrow_schema::{Field, Schema};
        // Partitioned by identity(region) and identity(price), a decimal: a delete cannot be
        // compared with its value yet. A delete on field 1 reaches the EU file; one on field 3
        // (price) only the US file. Only the US file is refused.
        let meta = serde_json::json!({
            "partition-specs": [{"spec-id": 0, "fields": [
                {"name": "region", "transform": "identity", "source-id": 2, "field-id": 1000},
                {"name": "price", "transform": "identity", "source-id": 3, "field-id": 1001}
            ]}]
        });
        let ice = |id, name: &str, ty: &str| IceField {
            id,
            name: name.into(),
            iceberg_type: ty.into(),
            required: false,
        };
        let fields = [
            ice(1, "id", "long"),
            ice(2, "region", "string"),
            ice(3, "price", "decimal(9, 2)"),
        ];
        let part = |region: &str| vec![PartVal::Str(region.into()), PartVal::Str("1.50".into())];
        let mut d = EqualityDeletes::default();
        for (ids, region) in [(vec![1], "EU"), (vec![3], "US")] {
            let keys = d
                .scopes
                .entry(Scope {
                    ids,
                    partition: Some((0, part(region))),
                })
                .or_default();
            keys.top = 5;
        }
        let placement = Placement::new(d.ids(), &fields, |_| Vec::new(), &meta);
        let schema: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)
                .with_metadata(
                    [("PARQUET:field_id".to_string(), "1".to_string())]
                        .into_iter()
                        .collect(),
                )]));
        let entry = |region: &str| ManifestEntry {
            status: 1,
            snapshot_id: Some(1),
            sequence_number: Some(1),
            file_sequence_number: Some(1),
            content: 0,
            file_path: format!("/t/data/{region}.parquet"),
            file_format: "PARQUET".into(),
            partition: part(region),
            spec_id: 0,
            record_count: 1,
            file_size: 10,
            value_counts: vec![],
            null_counts: vec![],
            lower_bounds: vec![],
            upper_bounds: vec![],
            equality_ids: vec![],
        };
        let (eu, us) = (entry("EU"), entry("US"));
        let placed = placement
            .place(&d.for_file(0, &eu.partition, 1), &eu, &schema, |r| r, "eu")
            .unwrap();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1])) as ArrayRef],
        )
        .unwrap();
        assert!(placed.column(&batch, 1).is_some());
        assert!(placed.column(&batch, 3).is_none(), "not placed");
        let refused =
            match placement.place(&d.for_file(0, &us.partition, 1), &us, &schema, |r| r, "us") {
                Ok(_) => panic!("the US file is refused"),
                Err(e) => e.to_string(),
            };
        assert!(refused.contains("field 3 (decimal(9, 2))"), "{refused}");
    }
}
