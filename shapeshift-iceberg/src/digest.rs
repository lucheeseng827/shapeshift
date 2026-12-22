//! Rows reduced to what a comparison needs: each one's key, a hash of the columns compared, and
//! its version. `sync verify` digests the source's rows (as the spec shapes them) and the
//! table's live rows the same way, and compares the digests, key by key.

use std::hash::{Hash, Hasher};

use arrow_array::RecordBatch;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
pub use arrow_schema::DataType;
use shapeshift_core::{Result, ShapeError};

use crate::row_digest::arrow::{row_digests, Column};
use crate::row_digest::native::Checksum;
use crate::row_digest::{compare_as, DEFAULT_FLOAT_DIGITS, DIGEST, SPEC_VERSION};

/// One row's digest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowDigest {
    /// The key's columns as text, joined by `\u{1f}`: the same on both sides for the same key.
    pub key: String,
    /// Each key column's text alone, in key order.
    pub key_parts: Vec<String>,
    /// A hash of the compared columns.
    pub hash: u64,
    /// The row's version (the change feed's order column), where asked for and not null.
    pub version: Option<i64>,
}

/// What a digest reads of a batch: the key's columns, the compared columns, each with the type
/// it is compared in (a column is cast to it first), and the version column.
pub struct DigestColumns<'a> {
    pub keys: &'a [String],
    pub compared: &'a [(String, DataType)],
    pub version: Option<&'a str>,
}

/// A key's hash, for sampling one key in N the same way on both sides.
pub fn key_hash(key: &str) -> u64 {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    // A seed of its own, so a key's sample does not follow its row's hash.
    "shapeshift.sample".hash(&mut h);
    key.hash(&mut h);
    h.finish()
}

/// Digest every row of `batch`. A column the batch does not have reads as null in every row,
/// as a column a file predates does.
pub fn digest_rows(batch: &RecordBatch, cols: &DigestColumns<'_>) -> Result<Vec<RowDigest>> {
    let err = |m: String| ShapeError::Sink(m);
    let opts = FormatOptions::default().with_null("\u{0}");
    let n = batch.num_rows();
    let column = |name: &str, ty: Option<&DataType>| -> Result<Option<arrow_array::ArrayRef>> {
        let Ok(i) = batch.schema().index_of(name) else {
            return Ok(None);
        };
        let a = batch.column(i).clone();
        let a = match ty {
            Some(t) if a.data_type() != t => {
                arrow_cast::cast(&a, t).map_err(|e| err(format!("column `{name}`: {e}")))?
            }
            _ => a,
        };
        in_utc(a).map(Some)
    };
    let keys: Vec<arrow_array::ArrayRef> = cols
        .keys
        .iter()
        .map(|k| {
            let ty = cols.compared.iter().find(|(c, _)| c == k).map(|(_, t)| t);
            column(k, ty)?.ok_or_else(|| err(format!("the rows have no key column `{k}`")))
        })
        .collect::<Result<_>>()?;
    let compared: Vec<Option<arrow_array::ArrayRef>> = cols
        .compared
        .iter()
        .map(|(c, t)| column(c, Some(t)))
        .collect::<Result<_>>()?;
    let version = match cols.version {
        Some(v) => column(v, Some(&DataType::Int64))?,
        None => None,
    };
    let key_fmt: Vec<ArrayFormatter<'_>> = keys
        .iter()
        .map(|a| formatter(a, &opts))
        .collect::<Result<_>>()?;
    let cmp_fmt: Vec<Option<ArrayFormatter<'_>>> = compared
        .iter()
        .map(|a| a.as_ref().map(|a| formatter(a, &opts)).transpose())
        .collect::<Result<_>>()?;
    let versions = version.as_ref().and_then(|a| {
        a.as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .cloned()
    });
    let mut out = Vec::with_capacity(n);
    for row in 0..n {
        let key_parts: Vec<String> = key_fmt.iter().map(|f| f.value(row).to_string()).collect();
        let mut h = std::collections::hash_map::DefaultHasher::new();
        for f in &cmp_fmt {
            match f {
                Some(f) => f.value(row).to_string().hash(&mut h),
                None => "\u{0}".hash(&mut h),
            }
            0x1fu8.hash(&mut h);
        }
        out.push(RowDigest {
            key: key_parts.join("\u{1f}"),
            key_parts,
            hash: h.finish(),
            version: versions
                .as_ref()
                .filter(|v| !arrow_array::Array::is_null(*v, row))
                .map(|v| v.value(row)),
        });
    }
    Ok(out)
}

/// Each side's rows as the row-digest spec digests them ([`crate::row_digest`]). [`RowDigest`]'s
/// hash is this build's own, and tells two rows apart within one run; these are the same number
/// on every store that holds the row, so a side's checksum can be set beside one taken anywhere
/// else.
///
/// Where the spec has no digest for a column's type, or for a value, there is no checksum and
/// [`SpecDigests::refused`] says why. That never fails the comparison it is reported with.
pub struct SpecDigests {
    /// Each compared column and the type it is compared in, as [`DigestColumns::compared`].
    types: Vec<(String, DataType)>,
    columns: Vec<Column>,
    refused: std::cell::RefCell<Option<String>>,
}

impl SpecDigests {
    pub fn new(compared: &[(String, DataType)]) -> Self {
        let mut refused = Vec::new();
        let mut columns = Vec::new();
        for (name, ty) in compared {
            let family = crate::row_digest::arrow::family(ty);
            match family.and_then(|f| compare_as(f, f, DEFAULT_FLOAT_DIGITS)) {
                Some(compare) => columns.push(Column {
                    name: name.clone(),
                    compare,
                }),
                None => refused.push(format!("`{name}` ({ty})")),
            }
        }
        columns.sort_by_key(|c| c.name.to_lowercase());
        SpecDigests {
            types: compared.to_vec(),
            columns,
            refused: std::cell::RefCell::new(
                (!refused.is_empty())
                    .then(|| format!("no digest for a column of {}", refused.join(", "))),
            ),
        }
    }

    /// A digest for every row of `batch`, or nothing once one was refused.
    pub fn of(&self, batch: &RecordBatch) -> Option<Vec<u64>> {
        if self.refused.borrow().is_some() {
            return None;
        }
        match self.digests(batch) {
            Ok(d) => Some(d),
            Err(why) => {
                *self.refused.borrow_mut() = Some(why);
                None
            }
        }
    }

    fn digests(&self, batch: &RecordBatch) -> std::result::Result<Vec<u64>, String> {
        let mut fields = Vec::with_capacity(self.types.len());
        for (name, ty) in &self.types {
            // One the batch does not have reads as null, as in `digest_rows`.
            let Some(a) = batch.column_by_name(name) else {
                continue;
            };
            let a = if a.data_type() == ty {
                a.clone()
            } else {
                arrow_cast::cast(a, ty).map_err(|e| format!("column `{name}`: {e}"))?
            };
            fields.push((name.as_str(), a, true));
        }
        if fields.is_empty() {
            return Err("none of the columns compared is in the rows".into());
        }
        let batch = RecordBatch::try_from_iter_with_nullable(fields).map_err(|e| e.to_string())?;
        row_digests(&batch, &self.columns)
    }

    /// Why there is no checksum, where there is none.
    pub fn refused(&self) -> Option<String> {
        self.refused.borrow().clone()
    }

    /// The report's `checksum`: the spec and how each column is compared, which another tool
    /// must match for its number to mean the same, and each side's row count and sum. A sum is
    /// text, as it passes what a JSON number holds exactly.
    pub fn report(
        &self,
        source: impl Iterator<Item = u64>,
        table: impl Iterator<Item = u64>,
    ) -> serde_json::Value {
        if let Some(why) = self.refused() {
            return serde_json::json!({ "spec": SPEC_VERSION, "digest": DIGEST, "refused": why });
        }
        let sum = |digests: &mut dyn Iterator<Item = u64>| {
            let mut c = Checksum::default();
            digests.for_each(|d| c.add(d));
            serde_json::json!({ "row_count": c.row_count, "sum": c.sum.to_string() })
        };
        let columns: serde_json::Map<String, serde_json::Value> = self
            .columns
            .iter()
            .map(|c| (c.name.clone(), c.compare.to_string().into()))
            .collect();
        serde_json::json!({
            "spec": SPEC_VERSION,
            "digest": DIGEST,
            "columns": columns,
            "source": sum(&mut { source }),
            "table": sum(&mut { table }),
        })
    }
}

/// A `timestamptz` column with its zone written as an offset. Its values are instants in UTC
/// whatever the zone is called, but arrow writes one as text only where it can look the zone
/// up, and it knows no names (`UTC` among them) without a time zone database, which this
/// build has none of.
fn in_utc(a: arrow_array::ArrayRef) -> Result<arrow_array::ArrayRef> {
    let DataType::Timestamp(unit, Some(_)) = a.data_type() else {
        return Ok(a);
    };
    let utc = DataType::Timestamp(*unit, Some("+00:00".into()));
    let data = a.to_data().into_builder().data_type(utc).build();
    data.map(arrow_array::make_array)
        .map_err(|e| ShapeError::Sink(e.to_string()))
}

/// How a column's values are written for a digest: as text, a null as `\u{0}`.
fn formatter<'a>(
    a: &'a arrow_array::ArrayRef,
    opts: &'a FormatOptions<'a>,
) -> Result<ArrayFormatter<'a>> {
    ArrayFormatter::try_new(a.as_ref(), opts).map_err(|e| ShapeError::Sink(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int32Array, Int64Array, StringArray};
    use arrow_schema::{Field, Schema};
    use std::sync::Arc;

    #[test]
    fn the_same_rows_digest_alike_whatever_their_stored_types_and_a_change_does_not() {
        let a = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("status", DataType::Utf8, true),
                Field::new("cdc_lsn", DataType::Int64, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("paid"), None])),
                Arc::new(Int64Array::from(vec![Some(10), None])),
            ],
        )
        .unwrap();
        // The same rows, the key stored narrower: compared in the first's types.
        let b = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("status", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("paid"), Some("shipped")])),
            ],
        )
        .unwrap();
        let keys = vec!["id".to_string()];
        let compared = vec![
            ("id".to_string(), DataType::Int64),
            ("status".to_string(), DataType::Utf8),
        ];
        let cols = DigestColumns {
            keys: &keys,
            compared: &compared,
            version: Some("cdc_lsn"),
        };
        let da = digest_rows(&a, &cols).unwrap();
        let db = digest_rows(&b, &cols).unwrap();
        assert_eq!((da[0].key.as_str(), da[0].version), ("1", Some(10)));
        assert_eq!(db[0].version, None, "no version column: none");
        assert_eq!(da[0].hash, db[0].hash, "the same row");
        assert_ne!(da[1].hash, db[1].hash, "a null against a value");
        assert_eq!(da[1].key_parts, vec!["2".to_string()]);
        assert_ne!(key_hash("1"), key_hash("2"));
    }

    #[test]
    fn an_instant_digests_alike_whatever_its_zone_is_called() {
        let row = |zone: &str| {
            let at = arrow_array::TimestampMicrosecondArray::from(vec![Some(123_456), None])
                .with_timezone(zone);
            let ty = DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into()));
            let batch = RecordBatch::try_from_iter([("at", Arc::new(at) as _)]).unwrap();
            digest_rows(
                &batch,
                &DigestColumns {
                    keys: &["at".to_string()],
                    compared: &[("at".to_string(), ty)],
                    version: None,
                },
            )
            .unwrap()
        };
        let utc = row("UTC");
        assert_eq!(utc[0].key, "1970-01-01T00:00:00.123456Z");
        assert_ne!(utc[0].hash, utc[1].hash);
        for zone in ["+00:00", "+08:00", "Asia/Singapore"] {
            let other = row(zone);
            assert_eq!(
                (&other[0].key, other[0].hash),
                (&utc[0].key, utc[0].hash),
                "{zone}"
            );
        }
    }

    #[test]
    fn a_checksum_is_the_specs_and_a_type_it_refuses_gives_a_reason_and_no_number() {
        let batch = RecordBatch::try_from_iter_with_nullable(vec![
            (
                "status",
                Arc::new(StringArray::from(vec!["paid"])) as arrow_array::ArrayRef,
                true,
            ),
            // Stored narrower than it is compared.
            ("id", Arc::new(Int32Array::from(vec![7])), true),
        ])
        .unwrap();
        let compared = |ty: DataType| {
            vec![
                ("status".to_string(), DataType::Utf8),
                ("id".to_string(), DataType::Int64),
                ("later".to_string(), ty),
            ]
        };
        let spec = SpecDigests::new(&compared(DataType::Utf8));
        let got = spec.of(&batch).unwrap();
        // The cells of id, later and status, in that order.
        assert_eq!(got, vec![crate::row_digest::native::digest("1:7N4:paid")]);
        let doc = spec.report(got.iter().copied(), std::iter::empty());
        assert_eq!(doc["source"]["row_count"], 1);
        assert_eq!(doc["source"]["sum"], got[0].to_string());
        assert_eq!(doc["table"]["sum"], "0");
        assert_eq!(doc["columns"]["id"], "exact at 0 place(s)");

        let spec = SpecDigests::new(&compared(DataType::Binary));
        assert_eq!(spec.of(&batch), None);
        let doc = spec.report(std::iter::empty(), std::iter::empty());
        assert!(doc["refused"]
            .as_str()
            .unwrap()
            .contains("`later` (Binary)"));
        assert!(doc.get("source").is_none(), "{doc}");
    }
}
