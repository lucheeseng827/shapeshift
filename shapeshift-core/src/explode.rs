//! `explode:` one row per element of an array: an order's line items, an event's tags. The
//! record is read once per element, with the element in the array's place, so a column whose
//! `from` goes through the path (`items.sku`) reads that element, and any other column reads the
//! record (`id`, `customer.name`) as it is, repeated on each row.
//!
//! No element is copied: [`Overlay`] is a cursor over the record that, walking the path, lands on
//! the element instead of the array. Everything the shaper does to a record (the filter, drift,
//! coercion, quality rules) it does to each element's row.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::record::{Kind, Record};
use crate::value::{compile_path, Segment};

/// `explode:`: the array to explode, a dotted path of keys, as `from` names one; or the path and
/// what a record without an element does.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum ExplodeSpec {
    Path(String),
    Options(ExplodeOptions),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ExplodeOptions {
    pub path: String,
    /// A record whose array is empty, null or absent still makes one row, the element's
    /// columns null. Default: it makes none, and is counted.
    #[serde(default)]
    pub keep_empty: bool,
}

impl ExplodeSpec {
    pub fn path(&self) -> &str {
        match self {
            ExplodeSpec::Path(p) => p,
            ExplodeSpec::Options(o) => &o.path,
        }
    }

    pub fn keep_empty(&self) -> bool {
        matches!(self, ExplodeSpec::Options(o) if o.keep_empty)
    }

    /// Checked as a spec is: a path of keys, not the envelope's `$`.
    pub fn validate(&self) -> crate::error::Result<()> {
        let p = self.path().trim();
        let bad = |why: &str| {
            Err(crate::error::ShapeError::Spec(format!(
                "`explode: {}`: {why}",
                self.path()
            )))
        };
        if p.is_empty() {
            return bad("names no path");
        }
        if p.starts_with('$') {
            return bad("explodes a path of the record, not of an envelope (`$`)");
        }
        if compile_path(p)
            .iter()
            .any(|s| s.has_index() || s.key().is_empty())
        {
            return bad("is a path of keys (`items`, `order.lines`), with no index");
        }
        Ok(())
    }
}

/// What a run's `explode:` did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExplodeReport {
    pub path: String,
    /// Records read, and the rows their elements made.
    pub records: u64,
    pub rows: u64,
    /// Records whose array was empty, null or absent (or not an array): no row, unless
    /// `keep_empty`, which makes them one.
    pub empty: u64,
}

/// The explode path, compiled, and what it has done.
pub(crate) struct Explode {
    pub segs: std::sync::Arc<[String]>,
    pub keep_empty: bool,
    pub report: ExplodeReport,
}

impl Explode {
    pub(crate) fn new(spec: &ExplodeSpec) -> Explode {
        let segs: Vec<String> = compile_path(spec.path().trim())
            .into_iter()
            .map(|s: Segment| s.key().to_string())
            .collect();
        Explode {
            segs: segs.into(),
            keep_empty: spec.keep_empty(),
            report: ExplodeReport {
                path: spec.path().to_string(),
                ..ExplodeReport::default()
            },
        }
    }
}

/// The record with one element in its array's place: a cursor that, walking the explode path
/// from the record, lands on the element (or, with no element, on nothing).
#[derive(Clone, Copy)]
pub(crate) enum Overlay<'s, R> {
    /// On the explode path, `depth` keys down: the record's node there.
    Along {
        node: R,
        path: &'s [String],
        depth: usize,
        element: Option<R>,
    },
    /// Anywhere else: a value of the record, or of the element, as it is.
    Plain(R),
}

impl<'s, R> Overlay<'s, R> {
    pub(crate) fn root(record: R, path: &'s [String], element: Option<R>) -> Self {
        Overlay::Along {
            node: record,
            path,
            depth: 0,
            element,
        }
    }
}

impl<'a, 's, R: Record<'a>> Overlay<'s, R> {
    fn node(self) -> R {
        match self {
            Overlay::Along { node, .. } | Overlay::Plain(node) => node,
        }
    }
}

impl<'a, 's, R: Record<'a>> Record<'a> for Overlay<'s, R> {
    fn get_key(self, key: &str) -> Option<Self> {
        match self {
            Overlay::Plain(v) => v.get_key(key).map(Overlay::Plain),
            Overlay::Along {
                node,
                path,
                depth,
                element,
            } => {
                if key != path[depth] {
                    return node.get_key(key).map(Overlay::Plain);
                }
                // The array's place holds the element, whether or not the record has the
                // array there.
                if depth + 1 == path.len() {
                    return element.map(Overlay::Plain);
                }
                node.get_key(key).map(|child| Overlay::Along {
                    node: child,
                    path,
                    depth: depth + 1,
                    element,
                })
            }
        }
    }

    fn get_index(self, idx: usize) -> Option<Self> {
        // The path is keys only: an index leaves it.
        self.node().get_index(idx).map(Overlay::Plain)
    }

    fn kind(self) -> Kind {
        self.node().kind()
    }

    fn as_bool(self) -> Option<bool> {
        self.node().as_bool()
    }

    fn as_i64(self) -> Option<i64> {
        self.node().as_i64()
    }

    fn as_f64(self) -> Option<f64> {
        self.node().as_f64()
    }

    fn as_str(self) -> Option<&'a str> {
        self.node().as_str()
    }

    fn to_json_text(self) -> String {
        match self {
            Overlay::Plain(v) => v.to_json_text(),
            along => along.to_owned_value().to_string(),
        }
    }

    fn to_owned_value(self) -> Value {
        match self {
            Overlay::Plain(v) => v.to_owned_value(),
            // Built from its entries, the element in the array's place: the array itself is
            // never copied (one row of N copying all N elements would make the record's rows
            // quadratic), and a parent the record lacks is not made up.
            along @ Overlay::Along { node, .. } => {
                if node.kind() != Kind::Object {
                    return node.to_owned_value();
                }
                Value::Object(
                    along
                        .entries()
                        .map(|(k, v)| (k.to_string(), v.to_owned_value()))
                        .collect(),
                )
            }
        }
    }

    fn entries(self) -> impl Iterator<Item = (&'a str, Self)> {
        let node = self.node();
        node.entries().filter_map(move |(k, v)| {
            let step = match self {
                Overlay::Plain(_) => Some(Overlay::Plain(v)),
                Overlay::Along {
                    path,
                    depth,
                    element,
                    ..
                } if k == path[depth] => {
                    if depth + 1 == path.len() {
                        element.map(Overlay::Plain)
                    } else {
                        Some(Overlay::Along {
                            node: v,
                            path,
                            depth: depth + 1,
                            element,
                        })
                    }
                }
                Overlay::Along { .. } => Some(Overlay::Plain(v)),
            };
            step.map(|s| (k, s))
        })
    }
}

/// The elements of the record's array at `path`: `None` when there is no array there (absent,
/// null, or another kind).
pub(crate) fn elements<'a, R: Record<'a>>(record: R, path: &[String]) -> Option<Vec<R>> {
    let mut cur = record;
    for key in path {
        if cur.kind() != Kind::Object {
            return None;
        }
        cur = cur.get_key(key)?;
    }
    if cur.kind() != Kind::Array {
        return None;
    }
    Some(cur.items().collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::value::select_compiled;
    use serde_json::json;

    #[test]
    fn an_overlay_reads_the_element_in_the_arrays_place_and_the_record_elsewhere() {
        let rec =
            json!({"id": 7, "order": {"lines": [{"sku": "a", "qty": 1}, {"sku": "b"}], "at": "x"}});
        let path: Vec<String> = vec!["order".into(), "lines".into()];
        let els = elements(&rec, &path).unwrap();
        assert_eq!(els.len(), 2);
        let row = Overlay::root(&rec, &path, Some(els[1]));
        let get = |p: &str| select_compiled(row, &compile_path(p)).map(|v| v.to_owned_value());
        assert_eq!(get("order.lines.sku"), Some(json!("b")));
        assert_eq!(get("order.lines.qty"), None);
        assert_eq!(
            get("order.at"),
            Some(json!("x")),
            "beside the path: the record's"
        );
        assert_eq!(get("id"), Some(json!(7)));
        assert_eq!(
            row.to_owned_value(),
            json!({"id": 7, "order": {"lines": {"sku": "b"}, "at": "x"}})
        );
        let keys: Vec<&str> = row.entries().map(|(k, _)| k).collect();
        assert_eq!(keys, ["id", "order"]);
        // No element (keep_empty): the path reads as nothing.
        let none = Overlay::root(&rec, &path, None);
        assert!(select_compiled(none, &compile_path("order.lines.sku")).is_none());
        assert_eq!(
            none.to_owned_value(),
            json!({"id": 7, "order": {"at": "x"}})
        );
        // A parent on the path the record lacks is not made up (keep_empty on a deeper path):
        // the row reads as the record does, `order.customer` nothing in either.
        let deeper: Vec<String> = vec!["order".into(), "customer".into(), "lines".into()];
        let bare = json!({"order": {"id": 7}});
        let row = Overlay::root(&bare, &deeper, None);
        assert_eq!(row.to_owned_value(), json!({"order": {"id": 7}}));
        assert!(select_compiled(row, &compile_path("order.customer")).is_none());
        // Not an array, or no such path: no elements.
        assert!(elements(&json!({"order": {"lines": 3}}), &path).is_none());
        assert!(elements(&json!({"id": 1}), &path).is_none());
    }

    #[test]
    fn an_explode_path_is_keys() {
        for (yaml, ok) in [
            ("items", true),
            ("{ path: order.lines, keep_empty: true }", true),
            ("''", false),
            ("$.items", false),
            ("items.0", false),
        ] {
            let s: ExplodeSpec = serde_yaml::from_str(yaml).unwrap();
            assert_eq!(s.validate().is_ok(), ok, "{yaml}");
        }
        let s: ExplodeSpec = serde_yaml::from_str("{ path: x, keep_empty: true }").unwrap();
        assert!(s.keep_empty());
    }

    #[test]
    fn a_records_rejected_elements_are_one_line_with_the_record_once() {
        let spec = crate::DatasetSpec::parse(
            "dataset: d\nschema: strict\nexplode: lines\ncolumns:\n  - {name: order, type: int64}\n  - {name: sku, from: lines.sku, type: string}\nquality:\n  - { rule: not_null, column: sku, policy: quarantine }\noutput: {format: parquet, path: x.parquet}\n",
        )
        .unwrap();
        let mut sh = crate::Shaper::from_spec(&spec, &[]).unwrap();
        let record = json!({"order": 1, "lines": [{"sku": "a"}, {}, {"sku": "c"}, {}]});
        let crate::PushOutcome::Exploded(e) = sh.push(&record).unwrap() else {
            panic!("not exploded")
        };
        assert_eq!((e.appended, e.rejected.len()), (2, 2));
        let line = e.reject_line(|| record.clone()).unwrap();
        assert_eq!(line["raw"], record);
        let at: Vec<&Value> = line["elements"]
            .as_array()
            .unwrap()
            .iter()
            .map(|x| &x["element"])
            .collect();
        assert_eq!(at, [&json!(1), &json!(3)]);
        assert!(
            line["error"].as_str().unwrap().starts_with("2 of its rows"),
            "{line}"
        );
        // None rejected: no line.
        let crate::PushOutcome::Exploded(ok) = sh
            .push(&json!({"order": 2, "lines": [{"sku": "x"}]}))
            .unwrap()
        else {
            panic!("not exploded")
        };
        // None rejected: no line, and the record is never copied.
        assert!(ok
            .reject_line(|| unreachable!("a record with nothing rejected is not copied"))
            .is_none());
    }

    #[test]
    fn a_record_of_many_elements_is_written_as_it_is_shaped_not_held_whole() {
        let spec = crate::DatasetSpec::parse(
            "dataset: d\nschema: strict\nexplode: lines\ncolumns:\n  - {name: order, type: int64}\n  - {name: sku, from: lines.sku, type: string}\noutput: {format: parquet, path: x.parquet}\n",
        )
        .unwrap();
        let mut sh = crate::Shaper::from_spec(&spec, &[]).unwrap();
        let lines: Vec<_> = (0..10).map(|i| json!({"sku": format!("s{i}")})).collect();
        let record = json!({"order": 1, "lines": lines});
        let mut sizes = Vec::new();
        let out = sh
            .push_flushing(&record, 3, |b| {
                sizes.push(b.num_rows());
                Ok(())
            })
            .unwrap();
        // Three batches written while the record was shaped, the last row still pending; and
        // the record's outcome counts every element.
        assert_eq!(sizes, [3, 3, 3]);
        assert_eq!(sh.pending(), 1);
        let crate::PushOutcome::Exploded(e) = out else {
            panic!("{out:?}")
        };
        assert_eq!(e.appended, 10);
    }

    #[test]
    fn run_pipeline_writes_a_large_exploded_record_in_row_groups() {
        use crate::sink::{Sink, SinkSummary};
        struct Sizes(Vec<usize>);
        impl Sink for Sizes {
            fn write_batch(&mut self, b: &arrow_array::RecordBatch) -> crate::error::Result<()> {
                self.0.push(b.num_rows());
                Ok(())
            }
            fn finish(&mut self) -> crate::error::Result<SinkSummary> {
                Ok(SinkSummary::default())
            }
        }
        let spec = crate::DatasetSpec::parse(
            "dataset: d\nschema: strict\nexplode: lines\ncolumns:\n  - {name: order, type: int64}\n  - {name: sku, from: lines.sku, type: string}\noutput: {format: parquet, path: x.parquet}\n",
        )
        .unwrap();
        let sh = crate::Shaper::from_spec(&spec, &[]).unwrap();
        let lines: Vec<_> = (0..10).map(|i| json!({"sku": format!("s{i}")})).collect();
        let records = vec![
            json!({"order": 1, "lines": lines}),
            json!({"order": 2, "lines": [{"sku": "t"}]}),
        ];
        let mut sink = Sizes(Vec::new());
        let (report, _) = crate::run_pipeline(sh, records, &mut sink, 4).unwrap();
        // The ten-element record goes out 4 and 4 while it is shaped; its last two rows and the
        // next record's one go out at the end.
        assert_eq!(sink.0, [4, 4, 3]);
        assert_eq!(
            (report.rows_in, report.rows_out, report.batches),
            (2, 11, 3)
        );
    }
}
