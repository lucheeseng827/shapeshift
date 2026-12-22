//! Where a data file's rows take a table column's values from, when the file holds no column
//! of that field id: Iceberg's order is the field's identity partition value (as the file's
//! manifest entry records it), then a column the table's name mapping finds (in a file written
//! with no ids, as one imported from Hive is), then the field's initial default (format
//! version 3), then null. `check` reads its rules' columns this way, and `check` and a
//! compaction the columns an equality delete matches on.

use std::collections::HashMap;

use arrow_schema::SchemaRef;
use serde_json::Value;

use shapeshift_core::{Result, ShapeError};

use crate::metadata::IceField;
use crate::partition::PartVal;

fn err(msg: impl Into<String>) -> ShapeError {
    ShapeError::Sink(msg.into())
}

/// The table's name mapping (`schema.name-mapping.default`): each top-level field id's names,
/// for files written without ids. `None` when the table has none.
pub(crate) fn name_mapping(meta: &Value) -> Result<Option<HashMap<i32, Vec<String>>>> {
    match meta["properties"][NAME_MAPPING_KEY].as_str() {
        None => Ok(None),
        Some(raw) => parse_mapping(raw).map(Some),
    }
}

/// The table property that holds a table's name mapping.
pub const NAME_MAPPING_KEY: &str = "schema.name-mapping.default";

/// A name mapping's text, as [`name_mapping`] reads it.
pub(crate) fn parse_mapping(raw: &str) -> Result<HashMap<i32, Vec<String>>> {
    let fields: Value = serde_json::from_str(raw).map_err(|e| {
        err(format!(
            "the table's name mapping (schema.name-mapping.default) is not JSON: {e}"
        ))
    })?;
    let mut out = HashMap::new();
    for f in fields.as_array().into_iter().flatten() {
        let (Some(id), Some(names)) = (f["field-id"].as_i64(), f["names"].as_array()) else {
            continue;
        };
        out.insert(
            id as i32,
            names
                .iter()
                .filter_map(|n| n.as_str().map(str::to_string))
                .collect(),
        );
    }
    Ok(out)
}

/// What adding files did to the table's name mapping.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum NameMappingChange {
    /// It already named every current field by its current name.
    #[default]
    Kept,
    /// It gained a current field's name, or a field it left out.
    Extended,
    /// The table had none: one was written, naming each current field by its current name.
    Written,
}

impl NameMappingChange {
    pub fn as_str(&self) -> &'static str {
        match self {
            NameMappingChange::Kept => "kept",
            NameMappingChange::Extended => "extended",
            NameMappingChange::Written => "written",
        }
    }
}

/// The name mapping a table needs before files with no field ids are added to it: each current
/// field named by its current name too, every other entry kept as it was (old names, a dropped
/// field's, nested fields). Iceberg's readers read such a file through the mapping alone, and a
/// field it does not name reads as null, so it must name every field the files hold. Returns
/// the new mapping's text, `None` when it needs no change.
///
/// Refused when one name would be two fields' (a field renamed and another given its old name):
/// a file's column of that name could be either.
pub(crate) fn mapping_for_add(
    meta: &Value,
    fields: &[IceField],
) -> Result<(Option<String>, NameMappingChange)> {
    let (mut entries, had) =
        match meta["properties"][NAME_MAPPING_KEY].as_str() {
            None => (Vec::new(), false),
            Some(raw) => match serde_json::from_str::<Value>(raw) {
                Ok(Value::Array(entries)) => (entries, true),
                Ok(_) => return Err(err(
                    "the table's name mapping (schema.name-mapping.default) is not a JSON array",
                )),
                Err(e) => {
                    return Err(err(format!(
                        "the table's name mapping (schema.name-mapping.default) is not JSON: {e}"
                    )))
                }
            },
        };
    let mut changed = false;
    for f in fields {
        let id = i64::from(f.id);
        match entries
            .iter_mut()
            .find(|e| e["field-id"].as_i64() == Some(id))
        {
            Some(entry) => {
                let names = &mut entry["names"];
                if !names.is_array() {
                    *names = Value::Array(Vec::new());
                }
                let names = names.as_array_mut().expect("made an array above");
                if !names.iter().any(|n| n.as_str() == Some(f.name.as_str())) {
                    names.push(Value::String(f.name.clone()));
                    changed = true;
                }
            }
            None => {
                entries.push(serde_json::json!({ "field-id": id, "names": [f.name] }));
                changed = true;
            }
        }
    }
    let mut owner: HashMap<&str, i64> = HashMap::new();
    for e in &entries {
        let Some(id) = e["field-id"].as_i64() else {
            continue;
        };
        for name in e["names"].as_array().into_iter().flatten() {
            let Some(name) = name.as_str() else { continue };
            if let Some(other) = owner.insert(name, id).filter(|&other| other != id) {
                return Err(err(format!(
                    "the table's name mapping gives the name `{name}` to field ids {other} and \
                     {id}: a column of that name in a file with no field ids could be either. \
                     Set its name mapping (schema.name-mapping.default) right with the engine \
                     that made it, then add the files"
                )));
            }
        }
    }
    if !changed {
        return Ok((None, NameMappingChange::Kept));
    }
    let text = serde_json::to_string(&entries).map_err(|e| err(e.to_string()))?;
    let change = if had {
        NameMappingChange::Extended
    } else {
        NameMappingChange::Written
    };
    Ok((Some(text), change))
}

/// The names a file written with no field ids holds each table field by: the names the table's
/// name mapping gives the field's id (its old names too), or, for a table with no mapping, the
/// field's current name. `check`, a merge and a compaction find such a file's columns by them.
pub(crate) struct FileNames {
    mapping: Option<HashMap<i32, Vec<String>>>,
    current: HashMap<i32, String>,
}

impl FileNames {
    /// The table's: its name mapping, or its fields' current names.
    pub(crate) fn of(meta: &Value, fields: &[IceField]) -> Result<Self> {
        Ok(FileNames::new(name_mapping(meta)?, fields))
    }

    pub(crate) fn new(mapping: Option<HashMap<i32, Vec<String>>>, fields: &[IceField]) -> Self {
        FileNames {
            mapping,
            current: fields.iter().map(|f| (f.id, f.name.clone())).collect(),
        }
    }

    /// Field `id`'s names in a file with no ids. None for an id the mapping leaves out.
    pub(crate) fn of_id(&self, id: i32) -> Vec<String> {
        match &self.mapping {
            Some(m) => m.get(&id).cloned().unwrap_or_default(),
            None => self.current.get(&id).cloned().into_iter().collect(),
        }
    }
}

/// Whether a file's columns carry Iceberg field ids (`PARQUET:field_id`); one imported from
/// Hive often has none.
pub(crate) fn has_field_ids(schema: &SchemaRef) -> bool {
    schema
        .fields()
        .iter()
        .any(|f| f.metadata().contains_key("PARQUET:field_id"))
}

/// The current schema's top-level `initial-default`s (format v3): each field id's value for
/// the rows of files written before the field was added. Null defaults are left out.
pub(crate) fn initial_defaults(meta: &Value) -> HashMap<i32, &Value> {
    let current = &meta["current-schema-id"];
    let schema = meta["schemas"]
        .as_array()
        .and_then(|all| all.iter().find(|s| &s["schema-id"] == current))
        .unwrap_or(&meta["schema"]);
    schema["fields"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|f| !f["initial-default"].is_null())
        .filter_map(|f| {
            Some((
                i32::try_from(f["id"].as_i64()?).ok()?,
                &f["initial-default"],
            ))
        })
        .collect()
}

/// A field's `initial-default`, as the value it fills a column with: a boolean, a number or a
/// string, in the field's type. `None` for a type a check does not apply one of.
pub(crate) fn initial_default(v: &Value, iceberg_type: &str) -> Option<PartVal> {
    use crate::partition::PartVal as P;
    Some(match iceberg_type {
        "boolean" => P::Bool(v.as_bool()?),
        "int" => P::Int(i32::try_from(v.as_i64()?).ok()?),
        "long" => P::Long(v.as_i64()?),
        "float" => P::Float(v.as_f64()? as f32),
        "double" => P::Double(v.as_f64()?),
        "string" => P::Str(v.as_str()?.to_string()),
        _ => return None,
    })
}

/// Each partition spec's identity fields: `(spec id, source field id)` to the field's place in
/// a file's partition tuple.
pub(crate) fn identity_partitions(meta: &Value) -> HashMap<(i32, i32), usize> {
    let mut out = HashMap::new();
    for spec in meta["partition-specs"].as_array().into_iter().flatten() {
        let Some(spec_id) = spec["spec-id"].as_i64() else {
            continue;
        };
        for (k, f) in spec["fields"].as_array().into_iter().flatten().enumerate() {
            if let (Some("identity"), Some(src)) =
                (f["transform"].as_str(), f["source-id"].as_i64())
            {
                out.insert((spec_id as i32, src as i32), k);
            }
        }
    }
    out
}
