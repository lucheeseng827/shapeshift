//! The types a source's own schema declares: a schema registry's, for a Kafka record framed
//! with its schema's id.
//!
//! Inference reads a column's type off the values it samples, so a field the sample leaves
//! null, bytes that arrive as base64 text, or a string that happens to read as a date are
//! typed by what the values look like. A source that decodes each record with a schema knows
//! better: [`Source::declared`](crate::Source::declared) gives each schema it read with, and
//! [`with_declared`] types the inferred columns by them ([`declared_columns`]). Only an inferred
//! schema is refined; columns a spec declares are its own.

use std::collections::{HashMap, HashSet};

use crate::spec::ColumnSpec;
use crate::types::ColumnType;
use crate::value::segments;

/// The most declarations one schema is read to: a record type used in many places is read in
/// each, so a schema of a few kilobytes, its records each holding the next twice, could
/// otherwise be read to billions. Past it, what is left is [`Declared::Open`], its columns
/// inferred.
pub const MOST_DECLARED: usize = 100_000;

/// How deep a schema is read: a declaration within this many others (a record's field, a
/// union's or a `$ref`'s one schema, each a step) is [`Declared::Open`], its column inferred.
/// Named types can nest a declaration thousands deep in a few kilobytes (each record holding
/// the one named before it), within [`MOST_DECLARED`], and what reads a [`Declared`] recurses
/// through it.
pub const MOST_DECLARED_DEPTH: usize = 128;

/// What a schema says a value is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Declared {
    /// A value a column of this type holds.
    Scalar(ColumnType),
    /// An object with these fields, in the schema's order (a JSON Schema's `properties` by
    /// name, whatever order the schema writes them in).
    Record(Vec<(String, Declared)>),
    /// A list.
    Array,
    /// An object whose keys the schema does not list: a map, or a record that holds itself.
    Object,
    /// A value the schema gives no one type: a union of several types, or anything. Its
    /// column is inferred from its values, as with no schema, in every version.
    Open,
    /// Only ever null: no column, and no say over the type another version gives the field.
    Null,
}

/// The columns `schemas` declare for the row: the record at `row` (a change feed's row inside
/// its envelope, as `changes.row` names it), or the value itself. A field of a scalar type is
/// a column of it. Unflattened, an array, a map or a record is a `json` column; flattened, a
/// record's fields are columns of their own (`parent.child`, as [`crate::flatten_leaves`]
/// names them), an array is a `json` column, and a map is left to inference, which makes a
/// column of each key it sees.
///
/// Several schemas (versions of one, as a topic's records were written with) give each column
/// in the order it is first seen. Where two give one column different types, a number is the
/// wider of the two (`int64` and `float64` are `float64`); any other pair is left to inference.
/// A field open in any schema that has it (a union of a string and a long in one version, a
/// long in the next) is left to inference too, and so is every field within it: the records
/// written with that version may hold any of its types there. So is the whole row where a
/// schema leaves the row itself, or a record it lies within, open.
pub fn declared_columns(schemas: &[Declared], row: Option<&str>, flatten: bool) -> Vec<ColumnSpec> {
    let mut order: Vec<String> = Vec::new();
    // `None`: two schemas disagree, or one leaves it open, and inference decides.
    let mut types: HashMap<String, Option<ColumnType>> = HashMap::new();
    // Fields open in some schema: the fields within them are inferred too.
    let mut open: HashSet<String> = HashSet::new();
    for schema in schemas {
        let fields = match at(schema, row) {
            At::Record(fields) => fields,
            // Its records may hold anything there, of any version's fields.
            At::Open => return Vec::new(),
            At::Other => continue,
        };
        let mut out = Vec::new();
        columns_of(fields, "", flatten, &mut out);
        for (name, ty) in out {
            if ty.is_none() {
                open.insert(name.clone());
            }
            match types.get_mut(&name) {
                None => {
                    order.push(name.clone());
                    types.insert(name, ty);
                }
                Some(seen) => {
                    *seen = match (*seen, ty) {
                        (Some(s), Some(t)) => wider(s, t),
                        _ => None,
                    }
                }
            }
        }
    }
    // Within an open field: one of the names its dotted prefixes make is open. A set, since a
    // schema may hold as many open fields as typed ones.
    let within_open = |name: &str| {
        name.match_indices('.')
            .any(|(i, _)| open.contains(&name[..i]))
    };
    order
        .into_iter()
        .filter(|name| !within_open(name))
        .filter_map(|name| {
            let ty = types[&name]?;
            Some(ColumnSpec {
                name,
                from: None,
                ty,
                transform: None,
                required: false,
                default: None,
            })
        })
        .collect()
}

/// `inferred`, typed by the columns `schemas` declare for the row ([`declared_columns`]): a
/// column both name takes the declared type, and a declared column the sample never showed is
/// added (after the inferred ones, optional, as an inferred column is). An inferred column the
/// schemas do not name (a field a source adds, a key a map holds) keeps the type its values
/// gave it. With no schemas, `inferred` as it is.
pub fn with_declared(
    inferred: Vec<ColumnSpec>,
    schemas: &[Declared],
    row: Option<&str>,
    flatten: bool,
) -> Vec<ColumnSpec> {
    if schemas.is_empty() {
        return inferred;
    }
    refine(inferred, declared_columns(schemas, row, flatten))
}

fn refine(mut inferred: Vec<ColumnSpec>, declared: Vec<ColumnSpec>) -> Vec<ColumnSpec> {
    // By name: a schema may declare as many columns as `MOST_DECLARED`.
    let index: HashMap<String, usize> = inferred
        .iter()
        .enumerate()
        .map(|(i, c)| (c.name.clone(), i))
        .collect();
    for d in declared {
        match index.get(&d.name) {
            Some(&i) => inferred[i].ty = d.ty,
            // Declared names are distinct (`declared_columns` gives each once).
            None => inferred.push(d),
        }
    }
    inferred
}

/// What a schema says of the row at a path.
enum At<'a> {
    /// A record of these fields.
    Record(&'a [(String, Declared)]),
    /// Open: the row, or a record it lies within, may be anything.
    Open,
    /// Anything else (no such field, null alone, not a record): this schema says nothing of it.
    Other,
}

/// The declaration at `path` in `schema`: a record's field, segment by segment.
fn at<'a>(schema: &'a Declared, path: Option<&str>) -> At<'a> {
    let mut cur = schema;
    for seg in path.map(segments).unwrap_or_default() {
        cur = match cur {
            Declared::Record(fields) => match fields.iter().find(|(n, _)| n == seg) {
                Some((_, d)) => d,
                None => return At::Other,
            },
            Declared::Open => return At::Open,
            _ => return At::Other,
        };
    }
    match cur {
        Declared::Record(fields) => At::Record(fields),
        Declared::Open => At::Open,
        _ => At::Other,
    }
}

/// The columns `fields` declare, under `prefix`: `None` for one left open.
fn columns_of(
    fields: &[(String, Declared)],
    prefix: &str,
    flatten: bool,
    out: &mut Vec<(String, Option<ColumnType>)>,
) {
    for (name, d) in fields {
        let path = if prefix.is_empty() {
            name.clone()
        } else {
            format!("{prefix}.{name}")
        };
        match d {
            Declared::Scalar(ty) => out.push((path, Some(*ty))),
            // An empty record is a leaf to flattening, as an empty object is.
            Declared::Record(inner) if flatten && !inner.is_empty() => {
                columns_of(inner, &path, true, out)
            }
            Declared::Object if flatten => {}
            Declared::Record(_) | Declared::Array | Declared::Object => {
                out.push((path, Some(ColumnType::Json)))
            }
            Declared::Open => out.push((path, None)),
            Declared::Null => {}
        }
    }
}

/// The type both of two declared types' values fit, where one is the other's number widened.
fn wider(a: ColumnType, b: ColumnType) -> Option<ColumnType> {
    use ColumnType::{Float32, Float64, Int32, Int64};
    match (a, b) {
        _ if a == b => Some(a),
        (Int32, Int64) | (Int64, Int32) => Some(Int64),
        (Float32, Float64) | (Float64, Float32) => Some(Float64),
        (Int32 | Int64 | Float32 | Float64, Int32 | Int64 | Float32 | Float64) => Some(Float64),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ColumnType::*;

    fn record(fields: &[(&str, Declared)]) -> Declared {
        Declared::Record(
            fields
                .iter()
                .map(|(n, d)| (n.to_string(), d.clone()))
                .collect(),
        )
    }

    fn names_and_types(cols: &[ColumnSpec]) -> Vec<(&str, ColumnType)> {
        cols.iter().map(|c| (c.name.as_str(), c.ty)).collect()
    }

    fn column(name: &str, ty: ColumnType) -> ColumnSpec {
        ColumnSpec {
            name: name.into(),
            from: None,
            ty,
            transform: None,
            required: false,
            default: None,
        }
    }

    #[test]
    fn a_records_fields_are_its_columns_and_nested_values_are_json_unless_flattened() {
        let v1 = record(&[
            ("id", Declared::Scalar(Int64)),
            ("at", Declared::Scalar(TimestampTz)),
            ("tags", Declared::Array),
            ("attrs", Declared::Object),
            ("ship", record(&[("city", Declared::Scalar(String))])),
            ("empty", record(&[])),
            ("either", Declared::Open),
        ]);
        let cols = declared_columns(std::slice::from_ref(&v1), None, false);
        assert_eq!(
            names_and_types(&cols),
            [
                ("id", Int64),
                ("at", TimestampTz),
                ("tags", Json),
                ("attrs", Json),
                ("ship", Json),
                ("empty", Json),
            ]
        );
        assert!(cols.iter().all(|c| !c.required && c.from.is_none()));
        // Flattened: a record's fields are columns, a map is left to inference (which makes a
        // column of each key), an array is still one value.
        let cols = declared_columns(&[v1], None, true);
        assert_eq!(
            names_and_types(&cols),
            [
                ("id", Int64),
                ("at", TimestampTz),
                ("tags", Json),
                ("ship.city", String),
                ("empty", Json),
            ]
        );
    }

    #[test]
    fn versions_add_their_columns_in_order_and_disagreeing_types_widen_or_are_inferred() {
        let v1 = record(&[
            ("id", Declared::Scalar(Int64)),
            ("price", Declared::Scalar(Int64)),
            ("note", Declared::Scalar(String)),
        ]);
        let v2 = record(&[
            ("id", Declared::Scalar(Int64)),
            ("price", Declared::Scalar(Float64)),
            ("note", Declared::Scalar(Binary)),
            ("added", Declared::Scalar(Date)),
        ]);
        assert_eq!(
            names_and_types(&declared_columns(&[v1, v2], None, false)),
            // `note` is a string in one and bytes in the other: inference reads its values.
            [("id", Int64), ("price", Float64), ("added", Date)]
        );
        // A field open in one version (a union of a string and a long) and a long in the next:
        // the first version's records may hold a string there, so its values decide. So with
        // a record open in one version and flattened in the next, every field within it.
        // A field only ever null in one version has no say: the other's type stands.
        let v1 = record(&[
            ("either", Declared::Open),
            ("ship", Declared::Open),
            ("later", Declared::Null),
        ]);
        let v2 = record(&[
            ("either", Declared::Scalar(Int64)),
            ("ship", record(&[("zip", Declared::Scalar(Int64))])),
            ("shipped", Declared::Scalar(Bool)),
            ("later", Declared::Scalar(Int64)),
        ]);
        for flatten in [false, true] {
            assert_eq!(
                names_and_types(&declared_columns(&[v1.clone(), v2.clone()], None, flatten)),
                [("shipped", Bool), ("later", Int64)],
                "flatten: {flatten}"
            );
            assert_eq!(
                names_and_types(&declared_columns(&[v2.clone(), v1.clone()], None, flatten)),
                [("shipped", Bool), ("later", Int64)],
                "flatten: {flatten}"
            );
        }
        assert_eq!(wider(Int32, Float32), Some(Float64));
        assert_eq!(wider(Int32, Int64), Some(Int64));
        assert_eq!(wider(Timestamp, TimestampTz), None);
        assert_eq!(wider(Bool, Bool), Some(Bool));
    }

    #[test]
    fn a_change_feeds_row_is_the_record_its_path_names() {
        // Debezium's envelope: the row is `after` (a nullable record, the null stripped).
        let row = record(&[
            ("id", Declared::Scalar(Int64)),
            ("name", Declared::Scalar(String)),
        ]);
        let envelope = record(&[
            ("before", row.clone()),
            ("after", row),
            ("op", Declared::Scalar(String)),
        ]);
        assert_eq!(
            names_and_types(&declared_columns(
                std::slice::from_ref(&envelope),
                Some("after"),
                false
            )),
            [("id", Int64), ("name", String)]
        );
        assert_eq!(
            names_and_types(&declared_columns(
                std::slice::from_ref(&envelope),
                Some("$.after"),
                false
            )),
            [("id", Int64), ("name", String)]
        );
        // A path that is not a record in the schema declares nothing.
        assert!(declared_columns(std::slice::from_ref(&envelope), Some("op"), false).is_empty());
        assert!(declared_columns(std::slice::from_ref(&envelope), Some("gone"), false).is_empty());
        assert!(declared_columns(&[Declared::Scalar(Int64)], None, false).is_empty());
        // A version whose row is open (a union of a string and a record) may hold any field
        // of any type there: another version's types do not say, and the whole row is
        // inferred. One whose row is only ever null leaves the other's to stand.
        let open_row = record(&[("after", Declared::Open), ("op", Declared::Scalar(String))]);
        assert!(
            declared_columns(&[open_row.clone(), envelope.clone()], Some("after"), false)
                .is_empty()
        );
        assert!(declared_columns(&[envelope.clone(), open_row], Some("after"), false).is_empty());
        // So is a row within an open record, or a value open itself.
        let within = record(&[("payload", Declared::Open)]);
        assert!(
            declared_columns(&[within, envelope.clone()], Some("payload.after"), false).is_empty()
        );
        assert!(declared_columns(&[Declared::Open, envelope.clone()], None, false).is_empty());
        let null_row = record(&[("after", Declared::Null)]);
        assert_eq!(
            names_and_types(&declared_columns(
                &[null_row, envelope],
                Some("after"),
                false
            )),
            [("id", Int64), ("name", String)]
        );
    }

    #[test]
    fn a_field_within_an_open_one_is_inferred_and_a_name_it_only_starts_is_not() {
        let v = record(&[
            ("ship", Declared::Open),
            ("shipped", record(&[("at", Declared::Scalar(Date))])),
            ("shipping", Declared::Scalar(Bool)),
        ]);
        let w = record(&[("ship", record(&[("zip", Declared::Scalar(String))]))]);
        assert_eq!(
            names_and_types(&declared_columns(&[v, w], None, true)),
            [("shipped.at", Date), ("shipping", Bool)]
        );
    }

    #[test]
    fn declared_types_refine_the_inferred_ones_and_add_what_the_sample_did_not_show() {
        let inferred = vec![
            column("id", Int64),
            // Base64 text, a string to inference.
            column("blob", String),
            // A string field whose sampled values all read as dates.
            column("code", Date),
            // Null in every sampled record: the lossless string.
            column("deleted_at", String),
            // A field the source added (Kafka's offset): no schema names it.
            column("_offset", Int64),
        ];
        let declared = vec![
            column("id", Int64),
            column("blob", Binary),
            column("code", String),
            column("deleted_at", TimestampTz),
            // Flattened, a record null in every sampled record: inference saw no field of it.
            column("ship.city", String),
        ];
        assert_eq!(
            names_and_types(&refine(inferred.clone(), declared)),
            [
                ("id", Int64),
                ("blob", Binary),
                ("code", String),
                ("deleted_at", TimestampTz),
                ("_offset", Int64),
                ("ship.city", String),
            ]
        );
        // No schema: the inferred columns as they are.
        assert_eq!(with_declared(inferred.clone(), &[], None, false), inferred);
        // A schema: its columns, at the row's path, flattened as the spec says.
        let schema = record(&[(
            "after",
            record(&[
                ("blob", Declared::Scalar(Binary)),
                ("ship", record(&[("city", Declared::Scalar(String))])),
            ]),
        )]);
        assert_eq!(
            names_and_types(&with_declared(inferred, &[schema], Some("after"), true)),
            [
                ("id", Int64),
                ("blob", Binary),
                ("code", Date),
                ("deleted_at", String),
                ("_offset", Int64),
                ("ship.city", String),
            ]
        );
    }
}
