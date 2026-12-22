//! A Parquet row straight onto the tape the shaper reads (the `tape` feature).
//!
//! A row's tape is the one simd-json makes of the text of `cell`'s value, node for node, so a
//! run reads the same records either way: each object's entries by key, a key given twice once
//! with its last value (a `serde_json` map's order and rule), an integer with no sign unsigned,
//! a float JSON has no number for null. A string points into the batch it was read from; the
//! text the reader makes (dates, times, instants, base64, long decimals) is kept in one buffer
//! reused for every row.

use arrow_array::cast::AsArray;
use arrow_array::types::*;
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, Fields, TimeUnit};
use base64::Engine as _;
use serde_json::Value;
use simd_json::tape::Node;
use simd_json::StaticNode;

use shapeshift_core::Result;

use super::{
    date_into, decimal, err, instant_into, key_at, span, time_into, unit_nanos, ParquetRecords,
};

/// What writing a row onto a tape keeps from one row to the next: how each column is written,
/// the order of a row's columns on the tape, the text the reader makes for the row, and the last
/// tape's length.
pub(super) struct State {
    plans: Vec<Plan>,
    order: Option<Vec<usize>>,
    text: String,
    nodes: usize,
}

impl State {
    /// For a file whose columns are `names`, of `fields`.
    pub(super) fn of(names: &[String], fields: &Fields) -> State {
        let mut order = Vec::new();
        let moved = key_order(0..names.len(), |k| names[k].as_str(), &mut order);
        State {
            plans: fields.iter().map(|f| plan_of(f.data_type())).collect(),
            order: moved.then_some(order),
            text: String::new(),
            nodes: 0,
        }
    }
}

impl ParquetRecords {
    /// The next row straight onto a tape: no value built and no text parsed. Its strings point
    /// into the batch it was read from; the text the reader makes is kept in one buffer reused
    /// for every row. The tape is the one simd-json makes of the row's value's text, node for
    /// node, so a run reads the same records either way.
    pub fn next_tape(&mut self) -> Option<Result<simd_json::Tape<'_>>> {
        let i = match self.ready()? {
            Ok(i) => i,
            Err(e) => return Some(Err(e)),
        };
        let ParquetRecords {
            names,
            batch,
            done,
            tape,
            ..
        } = self;
        let State {
            plans,
            order,
            text,
            nodes,
        } = tape;
        let b: &RecordBatch = batch.as_ref().expect("a row is read from a batch");
        text.clear();
        let mut out = Out {
            slots: Vec::with_capacity(*nodes),
            text,
            entries: Vec::new(),
            moved: Vec::new(),
            order: Vec::new(),
        };
        let at = out.open_object();
        for (k, (name, col)) in names.iter().zip(b.columns()).enumerate() {
            let start = out.slots.len();
            out.node(Node::String(name));
            if let Err(e) = cell_onto(col.as_ref(), i, &plans[k], &mut out) {
                *done = true;
                return Some(Err(err(format!("column `{name}`: {e}"))));
            }
            out.entry(name, start);
        }
        out.end_object(at, order.as_deref());
        let Out { slots, text, .. } = out;
        let text: &str = text;
        *nodes = slots.len();
        Some(Ok(simd_json::Tape(
            slots
                .into_iter()
                .map(|s| match s {
                    Slot::Node(n) => n,
                    Slot::Text(from, to) => Node::String(&text[from..to]),
                })
                .collect(),
        )))
    }
}

/// How a column of a type is written onto a tape, worked out once from the file's schema: each
/// struct's order of fields on the tape.
enum Plan {
    Scalar,
    List(Box<Plan>),
    Struct {
        order: Option<Vec<usize>>,
        fields: Vec<Plan>,
    },
    Map {
        keys: Box<Plan>,
        values: Box<Plan>,
    },
    Dictionary(Box<Plan>),
}

fn plan_of(t: &DataType) -> Plan {
    use DataType as T;
    match t {
        T::List(f) | T::LargeList(f) | T::FixedSizeList(f, _) => {
            Plan::List(Box::new(plan_of(f.data_type())))
        }
        T::Struct(fields) => {
            let mut order = Vec::new();
            let moved = key_order(0..fields.len(), |k| fields[k].name().as_str(), &mut order);
            Plan::Struct {
                order: moved.then_some(order),
                fields: fields.iter().map(|f| plan_of(f.data_type())).collect(),
            }
        }
        T::Map(entries, _) => match entries.data_type() {
            T::Struct(kv) if kv.len() == 2 => Plan::Map {
                keys: Box::new(plan_of(kv[0].data_type())),
                values: Box::new(plan_of(kv[1].data_type())),
            },
            _ => Plan::Scalar,
        },
        T::Dictionary(_, v) => Plan::Dictionary(Box::new(plan_of(v))),
        _ => Plan::Scalar,
    }
}

/// The order a JSON object of these keys has once it is a `serde_json` map: by key, a key given
/// twice once (its last), `preserve_order` being off (shapeshift-cli's
/// `a_serde_json_map_is_in_key_order_in_the_binarys_build` holds the shipped build to that).
/// `false` (and `order` as they came) where that is the order they came in.
fn key_order<'k>(
    keys: impl ExactSizeIterator<Item = usize>,
    key: impl Fn(usize) -> &'k str,
    order: &mut Vec<usize>,
) -> bool {
    let n = keys.len();
    order.clear();
    order.extend(keys);
    if order.windows(2).all(|w| key(w[0]) < key(w[1])) {
        return false;
    }
    // A stable sort keeps a key's entries in the order they came: the last of each run is the
    // one a map keeps.
    order.sort_by(|&a, &b| key(a).cmp(key(b)));
    let mut kept = 0;
    for r in 0..n {
        if r + 1 < n && key(order[r + 1]) == key(order[r]) {
            continue;
        }
        order[kept] = order[r];
        kept += 1;
    }
    order.truncate(kept);
    true
}

/// One node of a row's tape while it is built: a node, or text the reader made, by its place in
/// the row's text (fixed only once the row is whole).
#[derive(Clone, Copy)]
enum Slot<'a> {
    Node(Node<'a>),
    Text(usize, usize),
}

/// A row's tape as [`cell_onto`] builds it.
struct Out<'a, 't> {
    slots: Vec<Slot<'a>>,
    text: &'t mut String,
    /// The entries of the objects being built, innermost last: each one's key, and where its key
    /// and value start and end in `slots`.
    entries: Vec<(&'a str, usize, usize)>,
    /// An object's slots while its entries are put in order, and a map's order.
    moved: Vec<Slot<'a>>,
    order: Vec<usize>,
}

impl<'a> Out<'a, '_> {
    fn node(&mut self, n: Node<'a>) {
        self.slots.push(Slot::Node(n));
    }

    fn null(&mut self) {
        self.node(Node::Static(StaticNode::Null));
    }

    /// The text appended since `from`, as a string on the tape.
    fn text_since(&mut self, from: usize) {
        self.slots.push(Slot::Text(from, self.text.len()));
    }

    /// Text `write` appends, as a string on the tape: an error, and nothing on the tape, where it
    /// is not one.
    fn text(
        &mut self,
        write: impl FnOnce(&mut String) -> std::result::Result<(), String>,
    ) -> std::result::Result<(), String> {
        let from = self.text.len();
        write(self.text)?;
        self.text_since(from);
        Ok(())
    }

    /// An object's header, its entries to follow: where it and its entries start.
    fn open_object(&mut self) -> (usize, usize) {
        let at = (self.slots.len(), self.entries.len());
        self.node(Node::Object { len: 0, count: 0 });
        at
    }

    /// The entry whose key and value start at `start` is whole.
    fn entry(&mut self, key: &'a str, start: usize) {
        self.entries.push((key, start, self.slots.len()));
    }

    /// End the object whose header is at `h` and whose entries start at `base`: its entries put
    /// in `order` (by their place among them; none: as they are), and its header written.
    fn end_object(&mut self, (h, base): (usize, usize), order: Option<&[usize]>) {
        let len = match order {
            None => self.entries.len() - base,
            Some(order) => {
                let start = h + 1;
                self.moved.clear();
                self.moved.extend_from_slice(&self.slots[start..]);
                self.slots.truncate(start);
                for &k in order {
                    let (_, s, e) = self.entries[base + k];
                    self.slots
                        .extend_from_slice(&self.moved[s - start..e - start]);
                }
                order.len()
            }
        };
        self.entries.truncate(base);
        let count = self.slots.len() - h - 1;
        self.slots[h] = Slot::Node(Node::Object { len, count });
    }

    /// End a map: its entries by key, a key given twice once.
    fn end_map(&mut self, at: (usize, usize)) {
        let mut order = std::mem::take(&mut self.order);
        let entries = &self.entries[at.1..];
        let moved = key_order(0..entries.len(), |k| entries[k].0, &mut order);
        self.end_object(at, moved.then_some(order.as_slice()));
        self.order = order;
    }
}

fn int_node(v: i64) -> Node<'static> {
    // As simd-json parses an integer's text: one with no sign is unsigned.
    Node::Static(match u64::try_from(v) {
        Ok(u) => StaticNode::U64(u),
        Err(_) => StaticNode::I64(v),
    })
}

/// [`number`] on a tape: a float, or null where JSON has none.
fn float_node(f: f64) -> Node<'static> {
    Node::Static(if f.is_finite() {
        StaticNode::F64(f)
    } else {
        StaticNode::Null
    })
}

/// [`widen`] on a tape.
fn widened_node(f: f32) -> Node<'static> {
    float_node(f.to_string().parse().unwrap_or(f64::from(f)))
}

/// Row `i` of `a`, onto `out`: [`cell`] on a tape.
fn cell_onto<'a>(
    a: &'a dyn Array,
    i: usize,
    plan: &Plan,
    out: &mut Out<'a, '_>,
) -> std::result::Result<(), String> {
    use DataType as T;
    if a.is_null(i) {
        out.null();
        return Ok(());
    }
    let b64 = |out: &mut Out<'a, '_>, b: &[u8]| {
        let from = out.text.len();
        base64::engine::general_purpose::STANDARD.encode_string(b, out.text);
        out.text_since(from);
    };
    match a.data_type() {
        T::Null => out.null(),
        T::Boolean => out.node(Node::Static(StaticNode::Bool(a.as_boolean().value(i)))),
        T::Int8 => out.node(int_node(i64::from(a.as_primitive::<Int8Type>().value(i)))),
        T::Int16 => out.node(int_node(i64::from(a.as_primitive::<Int16Type>().value(i)))),
        T::Int32 => out.node(int_node(i64::from(a.as_primitive::<Int32Type>().value(i)))),
        T::Int64 => out.node(int_node(a.as_primitive::<Int64Type>().value(i))),
        T::UInt8 => out.node(Node::Static(StaticNode::U64(u64::from(
            a.as_primitive::<UInt8Type>().value(i),
        )))),
        T::UInt16 => out.node(Node::Static(StaticNode::U64(u64::from(
            a.as_primitive::<UInt16Type>().value(i),
        )))),
        T::UInt32 => out.node(Node::Static(StaticNode::U64(u64::from(
            a.as_primitive::<UInt32Type>().value(i),
        )))),
        T::UInt64 => out.node(Node::Static(StaticNode::U64(
            a.as_primitive::<UInt64Type>().value(i),
        ))),
        T::Float16 => out.node(widened_node(
            a.as_primitive::<Float16Type>().value(i).to_f32(),
        )),
        T::Float32 => out.node(widened_node(a.as_primitive::<Float32Type>().value(i))),
        T::Float64 => out.node(float_node(a.as_primitive::<Float64Type>().value(i))),
        T::Utf8 => out.node(Node::String(a.as_string::<i32>().value(i))),
        T::LargeUtf8 => out.node(Node::String(a.as_string::<i64>().value(i))),
        T::Utf8View => out.node(Node::String(a.as_string_view().value(i))),
        T::Binary => b64(out, a.as_binary::<i32>().value(i)),
        T::LargeBinary => b64(out, a.as_binary::<i64>().value(i)),
        T::BinaryView => b64(out, a.as_binary_view().value(i)),
        T::FixedSizeBinary(_) => b64(out, a.as_fixed_size_binary().value(i)),
        T::Date32 => {
            let d = i64::from(a.as_primitive::<Date32Type>().value(i));
            out.text(|s| date_into(d, s))?
        }
        T::Date64 => {
            let d = a
                .as_primitive::<Date64Type>()
                .value(i)
                .div_euclid(86_400_000);
            out.text(|s| date_into(d, s))?
        }
        T::Time32(TimeUnit::Second) => {
            let n = i64::from(a.as_primitive::<Time32SecondType>().value(i)) * 1_000_000_000;
            out.text(|s| time_into(n, s))?
        }
        T::Time32(_) => {
            let n = i64::from(a.as_primitive::<Time32MillisecondType>().value(i)) * 1_000_000;
            out.text(|s| time_into(n, s))?
        }
        T::Time64(TimeUnit::Microsecond) => {
            let n = a
                .as_primitive::<Time64MicrosecondType>()
                .value(i)
                .saturating_mul(1_000);
            out.text(|s| time_into(n, s))?
        }
        T::Time64(_) => {
            let n = a.as_primitive::<Time64NanosecondType>().value(i);
            out.text(|s| time_into(n, s))?
        }
        T::Timestamp(unit, _) => {
            let v = match unit {
                TimeUnit::Second => a.as_primitive::<TimestampSecondType>().value(i),
                TimeUnit::Millisecond => a.as_primitive::<TimestampMillisecondType>().value(i),
                TimeUnit::Microsecond => a.as_primitive::<TimestampMicrosecondType>().value(i),
                TimeUnit::Nanosecond => a.as_primitive::<TimestampNanosecondType>().value(i),
            };
            let n = i128::from(v) * unit_nanos(unit);
            out.text(|s| instant_into(n, s))?
        }
        T::Duration(unit) => out.node(int_node(match unit {
            TimeUnit::Second => a.as_primitive::<DurationSecondType>().value(i),
            TimeUnit::Millisecond => a.as_primitive::<DurationMillisecondType>().value(i),
            TimeUnit::Microsecond => a.as_primitive::<DurationMicrosecondType>().value(i),
            TimeUnit::Nanosecond => a.as_primitive::<DurationNanosecondType>().value(i),
        })),
        T::Decimal128(p, s) => decimal_onto(
            decimal(
                a.as_primitive::<Decimal128Type>().value(i).to_string(),
                *s,
                *p,
            ),
            out,
        ),
        T::Decimal256(p, s) => decimal_onto(
            decimal(
                a.as_primitive::<Decimal256Type>().value(i).to_string(),
                *s,
                *p,
            ),
            out,
        ),
        T::List(_) => {
            let l = a.as_list::<i32>();
            let (s, e) = (l.value_offsets()[i], l.value_offsets()[i + 1]);
            items_onto(
                l.values().as_ref(),
                span(s, e, l.values().len())?,
                plan,
                out,
            )?
        }
        T::LargeList(_) => {
            let l = a.as_list::<i64>();
            let (s, e) = (l.value_offsets()[i], l.value_offsets()[i + 1]);
            items_onto(
                l.values().as_ref(),
                span(s, e, l.values().len())?,
                plan,
                out,
            )?
        }
        T::FixedSizeList(_, _) => {
            let l = a.as_fixed_size_list();
            let s = i64::from(l.value_offset(i));
            let e = s + i64::from(l.value_length());
            items_onto(
                l.values().as_ref(),
                span(s, e, l.values().len())?,
                plan,
                out,
            )?
        }
        T::Struct(fields) => {
            let st = a.as_struct();
            let (order, plans) = match plan {
                Plan::Struct { order, fields } => (order.as_deref(), fields.as_slice()),
                _ => return Err("a struct read without its plan".into()),
            };
            let at = out.open_object();
            for (k, (f, c)) in fields.iter().zip(st.columns()).enumerate() {
                let start = out.slots.len();
                out.node(Node::String(f.name()));
                cell_onto(c.as_ref(), i, &plans[k], out)?;
                out.entry(f.name(), start);
            }
            out.end_object(at, order);
        }
        T::Map(_, _) => {
            let (kp, vp) = match plan {
                Plan::Map { keys, values } => (keys.as_ref(), values.as_ref()),
                _ => return Err("a map read without its plan".into()),
            };
            let m = a.as_map();
            let (keys, values) = (m.keys().as_ref(), m.values().as_ref());
            let entries = span(m.value_offsets()[i], m.value_offsets()[i + 1], keys.len())?;
            if text_keys(keys.data_type()) {
                let at = out.open_object();
                for j in entries {
                    // A key that is not text (a null) is no entry, as in the value it is not.
                    let Some(k) = key_text(keys, j)? else {
                        continue;
                    };
                    let start = out.slots.len();
                    out.node(Node::String(k));
                    cell_onto(values, j, vp, out)?;
                    out.entry(k, start);
                }
                out.end_map(at);
            } else {
                let h = out.slots.len();
                out.node(Node::Array { len: 0, count: 0 });
                let len = entries.len();
                for j in entries {
                    // `key` and `value`, already in order.
                    let at = out.open_object();
                    out.node(Node::String("key"));
                    cell_onto(keys, j, kp, out)?;
                    out.node(Node::String("value"));
                    cell_onto(values, j, vp, out)?;
                    let count = out.slots.len() - at.0 - 1;
                    out.slots[at.0] = Slot::Node(Node::Object { len: 2, count });
                }
                let count = out.slots.len() - h - 1;
                out.slots[h] = Slot::Node(Node::Array { len, count });
            }
        }
        T::Dictionary(k, _) => {
            macro_rules! key {
                ($t:ty) => {{
                    let d = a.as_dictionary::<$t>();
                    (
                        key_at(d.keys().value(i), d.values().len())?,
                        d.values().as_ref(),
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
            let inner = match plan {
                Plan::Dictionary(p) => p.as_ref(),
                _ => &Plan::Scalar,
            };
            cell_onto(values, at, inner, out)?
        }
        other => {
            return Err(format!(
                "is of type {other}, which a Parquet input does not read"
            ))
        }
    }
    Ok(())
}

/// A list's items `range` of `items`, as an array on the tape.
fn items_onto<'a>(
    items: &'a dyn Array,
    range: std::ops::Range<usize>,
    plan: &Plan,
    out: &mut Out<'a, '_>,
) -> std::result::Result<(), String> {
    let inner = match plan {
        Plan::List(p) => p.as_ref(),
        _ => &Plan::Scalar,
    };
    let h = out.slots.len();
    out.node(Node::Array { len: 0, count: 0 });
    let len = range.len();
    for j in range {
        cell_onto(items, j, inner, out)?;
    }
    let count = out.slots.len() - h - 1;
    out.slots[h] = Slot::Node(Node::Array { len, count });
    Ok(())
}

/// [`decimal`]'s value on a tape: a float, or its text.
fn decimal_onto(v: Value, out: &mut Out<'_, '_>) {
    match v {
        Value::Number(n) => out.node(float_node(n.as_f64().unwrap_or(f64::NAN))),
        Value::String(s) => {
            let from = out.text.len();
            out.text.push_str(&s);
            out.text_since(from);
        }
        _ => out.null(),
    }
}

/// Whether a map's keys of this type are text: strings, or a dictionary of them.
fn text_keys(t: &DataType) -> bool {
    use DataType as T;
    match t {
        T::Dictionary(_, v) => matches!(v.as_ref(), T::Utf8 | T::LargeUtf8 | T::Utf8View),
        t => matches!(t, T::Utf8 | T::LargeUtf8 | T::Utf8View),
    }
}

/// A text key `j` of `keys`, borrowed from the batch: none where it is null, an error where a
/// damaged file's dictionary key is past its values (as the value path refuses it).
fn key_text(keys: &dyn Array, j: usize) -> std::result::Result<Option<&str>, String> {
    use DataType as T;
    if keys.is_null(j) {
        return Ok(None);
    }
    Ok(match keys.data_type() {
        T::Utf8 => Some(keys.as_string::<i32>().value(j)),
        T::LargeUtf8 => Some(keys.as_string::<i64>().value(j)),
        T::Utf8View => Some(keys.as_string_view().value(j)),
        T::Dictionary(k, _) => {
            macro_rules! key {
                ($t:ty) => {{
                    let d = keys.as_dictionary::<$t>();
                    return key_text(
                        d.values().as_ref(),
                        key_at(d.keys().value(j), d.values().len())?,
                    );
                }};
            }
            match k.as_ref() {
                T::Int8 => key!(Int8Type),
                T::Int16 => key!(Int16Type),
                T::Int32 => key!(Int32Type),
                T::Int64 => key!(Int64Type),
                T::UInt8 => key!(UInt8Type),
                T::UInt16 => key!(UInt16Type),
                T::UInt32 => key!(UInt32Type),
                T::UInt64 => key!(UInt64Type),
                _ => None,
            }
        }
        _ => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;
    use std::path::Path;
    use std::sync::Arc;

    use arrow_array::builder::{Int32Builder, ListBuilder, MapBuilder, StringBuilder};
    use arrow_schema::Field;
    use parquet::arrow::ArrowWriter;
    use serde_json::json;

    fn write(path: &Path, batch: &RecordBatch) {
        let f = File::create(path).unwrap();
        let mut w = ArrowWriter::try_new(f, batch.schema(), None).unwrap();
        w.write(batch).unwrap();
        w.close().unwrap();
    }

    /// A directory removed when the test ends, a failed one too.
    struct TempDir(std::path::PathBuf);

    impl TempDir {
        fn new(name: &str) -> TempDir {
            let dir = std::env::temp_dir().join(format!("ss-pq-{name}-{}", std::process::id()));
            std::fs::create_dir_all(&dir).unwrap();
            TempDir(dir)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// Every row of the file at `path` read both ways, in step: straight onto a tape, and as a
    /// value whose text simd-json parses onto one, as the shaper's `OwnedTape` did. The two
    /// tapes must be one, node for node; an error must be the same error.
    fn tapes_agree(path: &Path) -> usize {
        let mut values = ParquetRecords::open(path).unwrap();
        let mut taped = ParquetRecords::open(path).unwrap();
        let mut n = 0;
        loop {
            match (values.next(), taped.next_tape()) {
                (None, None) => return n,
                (Some(Ok(v)), Some(Ok(t))) => {
                    let mut text = serde_json::to_vec(&v).unwrap();
                    let parsed = simd_json::to_tape(&mut text).unwrap();
                    assert_eq!(t.0, parsed.0, "row {n}: {v}");
                }
                (Some(Err(a)), Some(Err(b))) => assert_eq!(a.to_string(), b.to_string()),
                (v, t) => panic!(
                    "row {n}: a value {:?}, a tape {:?}",
                    v.map(|r| r.map_err(|e| e.to_string())),
                    t.map(|r| r.map(|t| t.0.len()).map_err(|e| e.to_string()))
                ),
            }
            n += 1;
        }
    }

    #[test]
    fn a_row_on_a_tape_is_the_tape_of_its_value() {
        use arrow_array::builder::{FixedSizeListBuilder, Float64Builder, Int64Builder};
        use arrow_array::*;
        let tmp = TempDir::new("tape");
        let dir = &tmp.0;
        let path = dir.join("every.parquet");
        let col = |a: ArrayRef| a;
        // A struct whose fields are out of order, one of them a struct too.
        let inner = StructArray::from(vec![
            (
                Arc::new(Field::new("y", DataType::Int32, true)),
                col(Arc::new(Int32Array::from(vec![Some(1), None, Some(3)]))),
            ),
            (
                Arc::new(Field::new("b", DataType::Utf8, true)),
                col(Arc::new(StringArray::from(vec![
                    Some("p"),
                    Some("q"),
                    None,
                ]))),
            ),
        ]);
        let who = StructArray::from(vec![
            (
                Arc::new(Field::new("zip", DataType::Utf8, true)),
                col(Arc::new(StringArray::from(vec!["01", "02", "03"]))),
            ),
            (
                Arc::new(Field::new("in", inner.data_type().clone(), true)),
                col(Arc::new(inner)),
            ),
            (
                Arc::new(Field::new("age", DataType::Int64, true)),
                col(Arc::new(Int64Array::from(vec![Some(-4), Some(5), None]))),
            ),
        ]);
        // A map of text keys out of order and one key twice; a map of integer keys.
        let mut attrs = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
        for (k, v) in [("b", 1), ("a", 2), ("b", 3)] {
            attrs.keys().append_value(k);
            attrs.values().append_value(v);
        }
        attrs.append(true).unwrap();
        attrs.append(false).unwrap();
        attrs.keys().append_value("a");
        attrs.values().append_null();
        attrs.append(true).unwrap();
        let mut codes = MapBuilder::new(None, Int32Builder::new(), StringBuilder::new());
        codes.keys().append_value(7);
        codes.values().append_value("seven");
        codes.append(true).unwrap();
        codes.append(true).unwrap();
        codes.keys().append_value(-1);
        codes.values().append_null();
        codes.append(true).unwrap();
        let mut tags = ListBuilder::new(StringBuilder::new());
        tags.values().append_value("x");
        tags.values().append_null();
        tags.append(true);
        tags.append(false);
        tags.append(true);
        let mut counts = arrow_array::builder::LargeListBuilder::new(Int64Builder::new());
        counts.values().append_value(1);
        counts.values().append_value(-2);
        counts.append(true);
        counts.append(false);
        counts.append(true);
        let mut pair = FixedSizeListBuilder::new(Float64Builder::new(), 2);
        for (a, b) in [(1.5, f64::NAN), (0.0, -2.5e-300), (f64::INFINITY, 2.0)] {
            pair.values().append_value(a);
            pair.values().append_value(b);
            pair.append(true);
        }
        // A map whose keys are a dictionary of strings, out of order.
        let mut tagged = MapBuilder::new(
            None,
            arrow_array::builder::StringDictionaryBuilder::<Int32Type>::new(),
            Int64Builder::new(),
        );
        for (k, v) in [("z", 1), ("a", 2)] {
            tagged.keys().append_value(k);
            tagged.values().append_value(v);
        }
        tagged.append(true).unwrap();
        tagged.keys().append_value("a");
        tagged.values().append_value(3);
        tagged.append(true).unwrap();
        tagged.append(true).unwrap();
        type I256 = <Decimal256Type as ArrowPrimitiveType>::Native;
        let status: DictionaryArray<Int32Type> = vec![Some("new"), None, Some("shipped")]
            .into_iter()
            .collect();
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("zeta", col(Arc::new(Int8Array::from(vec![-8, 0, 7])))),
            ("i16", col(Arc::new(Int16Array::from(vec![-300, 1, 2])))),
            (
                "i32",
                col(Arc::new(Int32Array::from(vec![
                    Some(-1),
                    None,
                    Some(i32::MAX),
                ]))),
            ),
            (
                "id",
                col(Arc::new(Int64Array::from(vec![i64::MIN, 0, 9_000_000_000]))),
            ),
            ("u8", col(Arc::new(UInt8Array::from(vec![0, 1, 255])))),
            ("u16", col(Arc::new(UInt16Array::from(vec![0, 1, 65_535])))),
            (
                "u32",
                col(Arc::new(UInt32Array::from(vec![0, 1, u32::MAX]))),
            ),
            (
                "u64",
                col(Arc::new(UInt64Array::from(vec![0, 1, u64::MAX]))),
            ),
            (
                "ratio",
                col(Arc::new(Float32Array::from(vec![0.1, f32::NAN, -3.25]))),
            ),
            (
                "d",
                col(Arc::new(Float64Array::from(vec![
                    f64::INFINITY,
                    1e300,
                    -0.0,
                ]))),
            ),
            (
                "s",
                col(Arc::new(StringArray::from(vec![
                    Some("é \"q\" \\ \n ✓"),
                    None,
                    Some(""),
                ]))),
            ),
            (
                "ls",
                col(Arc::new(LargeStringArray::from(vec!["a", "b", "c"]))),
            ),
            (
                "sv",
                col(Arc::new(StringViewArray::from(vec![
                    "view",
                    "a much longer string that is not inline",
                    "v",
                ]))),
            ),
            (
                "raw",
                col(Arc::new(BinaryArray::from(vec![
                    &[0u8, 255, 10][..],
                    &[],
                    &[1],
                ]))),
            ),
            (
                "lraw",
                col(Arc::new(LargeBinaryArray::from(vec![
                    &b"ab"[..],
                    &b"c"[..],
                    &[],
                ]))),
            ),
            (
                "fx",
                col(Arc::new(
                    FixedSizeBinaryArray::try_from_iter(
                        vec![b"\x00\x01", b"\xfe\xff", b"zz"].into_iter(),
                    )
                    .unwrap(),
                )),
            ),
            ("day", col(Arc::new(Date32Array::from(vec![20_421, 0, -1])))),
            (
                "day64",
                col(Arc::new(Date64Array::from(vec![
                    1_764_374_400_000,
                    0,
                    -86_400_001,
                ]))),
            ),
            (
                "ts",
                col(Arc::new(Time32SecondArray::from(vec![0, 3_600, 86_399]))),
            ),
            (
                "tms",
                col(Arc::new(Time32MillisecondArray::from(vec![
                    49_500_250, 0, 1,
                ]))),
            ),
            (
                "tus",
                col(Arc::new(arrow_array::Time64MicrosecondArray::from(vec![
                    49_500_250_000,
                    1,
                    0,
                ]))),
            ),
            (
                "tns",
                col(Arc::new(Time64NanosecondArray::from(vec![
                    49_500_250_000_123,
                    0,
                    1,
                ]))),
            ),
            (
                "at_s",
                col(Arc::new(TimestampSecondArray::from(vec![
                    0,
                    -1,
                    1_764_374_400,
                ]))),
            ),
            (
                "at",
                col(Arc::new(
                    TimestampMillisecondArray::from(vec![1_764_374_400_123, -1, 0])
                        .with_timezone("+05:00"),
                )),
            ),
            (
                "at_us",
                col(Arc::new(TimestampMicrosecondArray::from(vec![
                    1_764_374_400_123_456,
                    0,
                    -1,
                ]))),
            ),
            (
                "at_ns",
                col(Arc::new(TimestampNanosecondArray::from(vec![
                    1_764_374_400_123_456_789,
                    0,
                    1,
                ]))),
            ),
            (
                "took",
                col(Arc::new(DurationMillisecondArray::from(vec![-5, 0, 7_000]))),
            ),
            (
                "amount",
                col(Arc::new(
                    Decimal128Array::from(vec![12345, -5, 0])
                        .with_precision_and_scale(9, 2)
                        .unwrap(),
                )),
            ),
            (
                "wide",
                col(Arc::new(
                    Decimal128Array::from(vec![i128::MAX / 3, -1, 10])
                        .with_precision_and_scale(38, 6)
                        .unwrap(),
                )),
            ),
            ("tags", col(Arc::new(tags.finish()))),
            ("counts", col(Arc::new(counts.finish()))),
            ("pair", col(Arc::new(pair.finish()))),
            ("who", col(Arc::new(who))),
            ("attrs", col(Arc::new(attrs.finish()))),
            ("codes", col(Arc::new(codes.finish()))),
            ("status", col(Arc::new(status))),
            ("tagged", col(Arc::new(tagged.finish()))),
            (
                "units",
                col(Arc::new(
                    Decimal128Array::from(vec![5, -7, 0])
                        .with_precision_and_scale(10, 0)
                        .unwrap(),
                )),
            ),
            (
                "huge",
                col(Arc::new(
                    Decimal256Array::from(vec![
                        I256::from_i128(123_456),
                        I256::from_i128(-1),
                        I256::from_i128(i128::MAX),
                    ])
                    .with_precision_and_scale(50, 4)
                    .unwrap(),
                )),
            ),
        ];
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        write(&path, &batch);
        assert_eq!(tapes_agree(&path), 3);
        // What the rows hold, said once: the map's `b` its last value, a struct's fields by name.
        let first = ParquetRecords::open(&path)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(first["attrs"], json!({"a": 2, "b": 3}));
        assert_eq!(
            first["who"],
            json!({"age": -4, "in": {"b": "p", "y": 1}, "zip": "01"})
        );

        // A value past what it can mean fails the row, with the same words both ways.
        let bad = dir.join("bad.parquet");
        let batch = RecordBatch::try_from_iter(vec![(
            "day",
            col(Arc::new(Date32Array::from(vec![
                Some(1),
                Some(i32::MAX),
                Some(2),
            ]))),
        )])
        .unwrap();
        write(&bad, &batch);
        assert_eq!(tapes_agree(&bad), 2);
    }

    #[test]
    fn rows_across_batches_are_the_tapes_of_their_values() {
        use arrow_array::*;
        // More rows than one batch holds: the reader moves to the next batch between rows, and
        // a row's strings point into the batch it is read from.
        let tmp = TempDir::new("batches");
        let path = tmp.0.join("many.parquet");
        let n = 20_000;
        let who = StructArray::from(vec![
            (
                Arc::new(Field::new("name", DataType::Utf8, true)),
                Arc::new(StringArray::from_iter(
                    (0..n).map(|i| (i % 7 != 0).then(|| format!("w{i}"))),
                )) as ArrayRef,
            ),
            (
                Arc::new(Field::new("age", DataType::Int32, true)),
                Arc::new(Int32Array::from_iter((0..n).map(|i| Some(i % 90)))) as ArrayRef,
            ),
        ]);
        let batch = RecordBatch::try_from_iter(vec![
            (
                "id",
                Arc::new(Int64Array::from_iter_values(0..i64::from(n))) as ArrayRef,
            ),
            (
                "city",
                Arc::new(StringArray::from_iter_values(
                    (0..n).map(|i| ["Oslo", "Lima", "Kuala Lumpur"][(i % 3) as usize]),
                )) as ArrayRef,
            ),
            ("who", Arc::new(who) as ArrayRef),
        ])
        .unwrap();
        write(&path, &batch);
        assert_eq!(tapes_agree(&path), n as usize);
    }
}
