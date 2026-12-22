//! Adding Parquet files that already exist to a table, in place (`shapeshift add-files`): one
//! `append` snapshot whose manifest lists them, each described from its footer. No row is
//! rewritten and no file is copied or moved.
//!
//! What a file must be, so that every reader reads it as the table's (shapeshift's own `check`,
//! merge and compaction among them):
//!
//! - **Flat**, every column one of the table's: by field id, if its columns carry ids (each one
//!   a current field's), or else by name, through the table's name mapping. A column the table
//!   has no field for is refused, not dropped: a later field of that name would read it.
//! - **Of the table's types**, as both its Parquet type and the Arrow type it decodes to say:
//!   the table's own, or one Iceberg promotes to it (`int` to `long`, `float` to `double`).
//! - **Every required field present**, in a column that holds no nulls (a required one).
//! - **One partition**: for a partitioned table, every row's partition value is the same. The
//!   columns the table partitions by are read to know it, not their statistics.
//!
//! What the manifest records of a file comes from its footer: the rows, the size, each
//! column's value count, its null count where the footer can be trusted to give one, and its
//! bounds where the footer's statistics are bounds Iceberg can use (see [`column_metrics`]).
//!
//! A file with no field ids is read through the table's name mapping (`schema.name-mapping.
//! default`), so the snapshot writes one when the table has none, and extends it with each
//! current field's name where it lacks one ([`mapping_for_add`]).
//!
//! The commit never deletes a file it adds: a refused commit removes only the manifests it
//! wrote. A file under the table's location is the table's from then on (a later compaction and
//! expiry delete it once no snapshot reads it); a file elsewhere is never deleted by shapeshift.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use arrow_schema::{DataType, SchemaRef};
use parquet::arrow::ProjectionMask;
use parquet::basic::{ColumnOrder, ConvertedType, LogicalType, SortOrder, TimeUnit, Type};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::statistics::Statistics;
use parquet::schema::types::ColumnDescriptor;

use shapeshift_core::{Result, ShapeError};

use crate::avro::DataFileMeta;
use crate::columns::{
    has_field_ids, mapping_for_add, parse_mapping, FileNames, NameMappingChange, NAME_MAPPING_KEY,
};
use crate::compact::promotable;
use crate::equality::locate;
use crate::files::{read_each, RangedParquet, TableFiles};
use crate::metadata::IceField;
use crate::partition::{PartVal, PartitionField};
use crate::{
    arrow_schema_for, build_artifacts_with, read_manifest_entries, snapshot_timestamp_ms,
    table_fields, table_partition_fields, Anchors, MetadataArtifacts, MetadataBuild, PriorTable,
    SnapshotTags,
};

fn err(msg: impl Into<String>) -> ShapeError {
    ShapeError::Sink(msg.into())
}

/// Most files one run adds. Their entries make one manifest, which a reader reads whole.
pub const MOST_FILES: usize = 100_000;

/// Most of a refusal's problems it lists; the rest are counted.
const MOST_PROBLEMS_SHOWN: usize = 20;

/// How a run adds files.
#[derive(Debug, Clone, Default)]
pub struct AddFilesOptions {
    /// Check every file and plan the snapshot, and commit nothing.
    pub dry_run: bool,
    /// The run's id, recorded in its snapshot (see [`crate::IcebergSink::set_run_id`]): a retry
    /// of a run that committed reports that commit instead of adding the files twice.
    pub run_id: Option<String>,
}

/// What a run of `add-files` did.
#[derive(Debug, Clone, Default)]
pub struct AddFilesSummary {
    /// The snapshot committed (or, on a dry run, planned); an earlier attempt's, when one
    /// committed this run.
    pub snapshot_id: Option<i64>,
    /// The table version it committed (`v{N}.metadata.json`).
    pub version: Option<u64>,
    pub committed: bool,
    pub dry_run: bool,
    /// An earlier attempt of this run (`run_id`) had committed it: nothing was added again.
    pub earlier_attempt: bool,
    pub files_added: u64,
    pub rows: u64,
    /// The added files' bytes.
    pub bytes: u64,
    /// The partitions the added files are in (1 for an unpartitioned table).
    pub partitions: u64,
    /// Of the added files, those outside the table's location: the table reads them where they
    /// are, and shapeshift never deletes them.
    pub files_outside_table: u64,
    pub name_mapping: NameMappingChange,
}

/// One file to add: the path its manifest entry records (and it is read at, through the
/// table's [`TableFiles`]), and whether that is outside the table's location.
#[derive(Debug, Clone)]
pub struct AddedPath {
    pub recorded: String,
    pub outside: bool,
}

/// A planned `add-files` snapshot: its artifacts to commit, and what it adds.
pub struct AddFilesPlan {
    pub artifacts: MetadataArtifacts,
    pub summary: AddFilesSummary,
}

/// What every file is checked against: the table's current schema, as fields and as the Arrow
/// schema its readers lay a file out as, its partition spec, and the names a file with no ids
/// holds each field by.
struct Layout<'a> {
    fields: &'a [IceField],
    arrow: SchemaRef,
    partition: &'a [PartitionField],
    names: FileNames,
}

/// Plan the snapshot that adds `paths` to `table` (its current state; `base_location` is where
/// it is now): every file checked and described from its footer, and the partition columns of a
/// partitioned table's read. Every file's problems are found before any is refused, and the
/// refusal names them all. Commits nothing.
pub fn plan_add_files<F: TableFiles>(
    files: &F,
    table: &PriorTable,
    base_location: &str,
    paths: &[AddedPath],
    run_id: Option<&str>,
) -> Result<AddFilesPlan> {
    if paths.is_empty() {
        return Err(err("add-files was given no file to add"));
    }
    if paths.len() > MOST_FILES {
        return Err(err(format!(
            "add-files adds at most {MOST_FILES} files in one run, and was given {}: add them \
             in several runs",
            paths.len()
        )));
    }
    let meta = &table.metadata;
    let fields = table_fields(meta)?;
    let arrow = arrow_schema_for(&fields)?;
    let partition = table_partition_fields(meta, &fields)?;
    let (mapping_text, mapping_change) = mapping_for_add(meta, &fields)?;
    let mapping = match &mapping_text {
        Some(text) => Some(parse_mapping(text)?),
        None => crate::columns::name_mapping(meta)?,
    };

    // A file listed twice, or one the table already reads, would be read twice.
    let anchors = Anchors::of(meta);
    // A file by any of its spellings: under the table, its key; elsewhere, a local `file:` URL
    // as the path it names (Spark records one so) and S3 by any of its schemes.
    let identity = |path: &str| -> String {
        match anchors.key(path) {
            Ok(Some(key)) => format!("\u{0}{key}"),
            _ => crate::files::local_path(&crate::same_store(path)).to_string(),
        }
    };
    let mut problems: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    for p in paths {
        if !seen.insert(identity(&p.recorded)) {
            problems.push(format!("{}: is listed more than once", p.recorded));
        }
    }
    let live: HashSet<String> = live_paths(files, table)?
        .iter()
        .map(|p| identity(p))
        .collect();
    for p in paths {
        if live.contains(&identity(&p.recorded)) {
            problems.push(format!("{}: the table already holds it", p.recorded));
        }
    }
    if !problems.is_empty() {
        return Err(refusal(&problems, paths.len()));
    }

    let layout = Layout {
        fields: &fields,
        arrow,
        partition: &partition,
        names: FileNames::new(mapping, &fields),
    };
    let described = read_each(files, paths, |p| Ok(describe(files, &p.recorded, &layout)))?;
    let mut metas = Vec::with_capacity(described.len());
    for d in described {
        match d {
            Ok(m) => metas.push(m),
            Err(mut found) => problems.append(&mut found),
        }
    }
    if !problems.is_empty() {
        return Err(refusal(&problems, paths.len()));
    }

    let mut summary = AddFilesSummary {
        files_added: metas.len() as u64,
        rows: metas.iter().map(|m| m.record_count.max(0) as u64).sum(),
        bytes: metas.iter().map(|m| m.file_size.max(0) as u64).sum(),
        partitions: metas
            .iter()
            .map(|m| &m.partition)
            .collect::<HashSet<_>>()
            .len() as u64,
        files_outside_table: paths.iter().filter(|p| p.outside).count() as u64,
        name_mapping: mapping_change,
        ..AddFilesSummary::default()
    };
    let mut artifacts = build_artifacts_with(
        &MetadataBuild {
            base_location,
            table_uuid: "",
            ice_fields: &fields,
            partition_fields: &partition,
            data_files: Vec::new(),
            delete_files: Vec::new(),
            timestamp_ms: snapshot_timestamp_ms(),
            prior: Some(table.clone()),
            replaces: None,
            tags: SnapshotTags {
                run_id: run_id.map(str::to_string),
                ..SnapshotTags::default()
            },
            snapshot_id: None,
            overwrite: None,
        },
        metas,
    )?;
    // The name mapping is a table property, which the metadata the snapshot was built on keeps:
    // the files' columns are found through it from this snapshot on.
    if let Some(text) = mapping_text {
        let mut doc: serde_json::Value =
            serde_json::from_slice(&artifacts.metadata_bytes).map_err(|e| err(e.to_string()))?;
        if !doc["properties"].is_object() {
            doc["properties"] = serde_json::json!({});
        }
        doc["properties"][NAME_MAPPING_KEY] = serde_json::Value::String(text);
        artifacts.metadata_bytes =
            serde_json::to_vec_pretty(&doc).map_err(|e| err(e.to_string()))?;
    }
    summary.snapshot_id = Some(artifacts.snapshot_id);
    summary.version = Some(artifacts.version);
    Ok(AddFilesPlan { artifacts, summary })
}

/// The refusal of a run whose files have `problems`: each named, up to a bound. Public for the
/// object-store twin (`shapeshift-objstore`), so the two refuse alike.
pub fn refusal(problems: &[String], files: usize) -> ShapeError {
    let mut msg = format!(
        "add-files added none of the {files} file(s): {} problem(s) found",
        problems.len()
    );
    for p in problems.iter().take(MOST_PROBLEMS_SHOWN) {
        msg.push_str("\n  ");
        msg.push_str(p);
    }
    if problems.len() > MOST_PROBLEMS_SHOWN {
        msg.push_str(&format!(
            "\n  and {} more",
            problems.len() - MOST_PROBLEMS_SHOWN
        ));
    }
    err(msg)
}

/// Every file the table's current snapshot lists, of any kind: the paths its manifests record.
fn live_paths<F: TableFiles>(files: &F, table: &PriorTable) -> Result<Vec<String>> {
    let manifests: Vec<&str> = table.manifests.iter().map(|m| m.path.as_str()).collect();
    let entries = read_each(files, &manifests, |path| {
        read_manifest_entries(&files.read(path)?)
    })?;
    Ok(entries
        .into_iter()
        .flatten()
        .filter(|e| e.status != 2)
        .map(|e| e.file_path)
        .collect())
}

/// A file described for its manifest entry, or every reason it cannot be the table's.
fn describe<F: TableFiles>(
    files: &F,
    path: &str,
    t: &Layout<'_>,
) -> std::result::Result<DataFileMeta, Vec<String>> {
    let problem = |what: String| vec![format!("{path}: {what}")];
    let pq = RangedParquet::open(files, path, None).map_err(|e| vec![e.to_string()])?;
    let schema = pq.schema().clone();
    let descr = pq.parquet_schema();
    let meta = pq.metadata();

    // Flat: each top-level column one Parquet column, which the table's types all are.
    let nested: Vec<&str> = descr
        .root_schema()
        .get_fields()
        .iter()
        .filter(|f| !f.is_primitive())
        .map(|f| f.name())
        .collect();
    if !nested.is_empty() || descr.num_columns() != schema.fields().len() {
        let which = if nested.is_empty() {
            "columns that are not one Parquet column each".to_string()
        } else {
            format!("nested columns ({})", nested.join(", "))
        };
        return Err(problem(format!(
            "has {which}: add-files adds files of top-level columns of the table's types \
             (reshape the file with `shapeshift shape`)"
        )));
    }
    let rows = meta.file_metadata().num_rows();
    let grouped: i64 = meta.row_groups().iter().map(|g| g.num_rows()).sum();
    if rows < 0 || rows != grouped {
        return Err(problem(format!(
            "its footer says {rows} rows, and its row groups hold {grouped}"
        )));
    }

    let mut problems = Vec::new();
    // Which table field each of the file's columns is: by id, or with none, by name.
    let ids: Vec<Option<i32>> = schema
        .fields()
        .iter()
        .map(|f| {
            f.metadata()
                .get("PARQUET:field_id")
                .and_then(|v| v.parse().ok())
        })
        .collect();
    let by_ids = has_field_ids(&schema);
    if by_ids && ids.iter().any(Option::is_none) {
        return Err(problem(
            "some of its columns carry Iceberg field ids and some do not".into(),
        ));
    }
    let mut taken: HashMap<i32, &str> = HashMap::new();
    for (i, f) in schema.fields().iter().enumerate() {
        let field = match ids[i] {
            Some(id) => t.fields.iter().find(|tf| tf.id == id),
            None => t
                .fields
                .iter()
                .find(|tf| t.names.of_id(tf.id).iter().any(|n| n == f.name())),
        };
        match field {
            None if by_ids => problems.push(format!(
                "{path}: column `{}` carries field id {}, which is none of the table's current \
                 fields",
                f.name(),
                ids[i].unwrap_or_default()
            )),
            None => problems.push(format!(
                "{path}: column `{}` is none of the table's fields (by its name mapping): add \
                 the column to the table first, or leave it out of the file",
                f.name()
            )),
            Some(tf) => {
                if let Some(other) = taken.insert(tf.id, f.name()) {
                    problems.push(format!(
                        "{path}: columns `{other}` and `{}` are both the table's `{}`",
                        f.name(),
                        tf.name
                    ));
                }
            }
        }
    }

    // Each table field: its column, of a type the table's readers read as the field's.
    let mut place: Vec<Option<usize>> = Vec::with_capacity(t.fields.len());
    for (k, f) in t.fields.iter().enumerate() {
        let found = locate(&schema, f.id, &t.names.of_id(f.id));
        place.push(found);
        let Some(i) = found else {
            if f.required {
                problems.push(format!(
                    "{path}: has no column for the required field `{}`",
                    f.name
                ));
            }
            continue;
        };
        let column = descr.column(i);
        let stored = schema.field(i).data_type();
        let wanted = t.arrow.field(k).data_type();
        if !fits(&f.iceberg_type, &column, stored, wanted) {
            problems.push(format!(
                "{path}: column `{}` is stored as {} (read as {stored:?}), and the table's `{}` \
                 is `{}`: reshape the file with `shapeshift shape` to the table's types",
                schema.field(i).name(),
                parquet_type(&column),
                f.name,
                f.iceberg_type
            ));
        } else if f.required && column.max_def_level() > 0 {
            problems.push(format!(
                "{path}: column `{}` may hold nulls (it is optional), and the table's `{}` is \
                 required: reshape the file with `shapeshift shape` so the column is required, or \
                 make the table's field optional",
                schema.field(i).name(),
                f.name
            ));
        }
    }
    // A file's partition is read from its rows. One without a column the table partitions by
    // (a Hive layout's, its value in the path) would be put in the null partition, and read so.
    for pf in t.partition {
        let k = t.fields.iter().position(|f| f.id == pf.source_id);
        if let Some(k) = k.filter(|&k| place[k].is_none()) {
            problems.push(format!(
                "{path}: has no column `{}`, which the table partitions by: add-files reads a \
                 file's partition from its rows, not from its path (write the column into the \
                 file)",
                t.fields[k].name
            ));
        }
    }
    if !problems.is_empty() {
        return Err(problems);
    }

    let partition = match partition_of(&pq, t, &place) {
        Ok(v) => v,
        Err(what) => return Err(problem(what)),
    };
    let mut out = DataFileMeta {
        path: path.to_string(),
        partition,
        record_count: rows,
        file_size: pq.file_size() as i64,
        value_counts: Vec::new(),
        null_counts: Vec::new(),
        lower_bounds: Vec::new(),
        upper_bounds: Vec::new(),
    };
    for (f, found) in t.fields.iter().zip(&place) {
        let Some(i) = *found else { continue };
        let m = column_metrics(meta, i, &f.iceberg_type);
        out.value_counts.push((f.id, m.values));
        if let Some(n) = m.nulls {
            out.null_counts.push((f.id, n));
        }
        if let Some((lo, hi)) = m.bounds {
            out.lower_bounds.push((f.id, lo));
            out.upper_bounds.push((f.id, hi));
        }
    }
    Ok(out)
}

/// Whether a file's column (Parquet `column`, decoded as `stored`) holds the table's
/// `iceberg_type`: its Parquet type is one Iceberg reads as that type, and the Arrow type
/// shapeshift's readers decode it to is the table's (`wanted`) or promotes to it.
fn fits(
    iceberg_type: &str,
    column: &ColumnDescriptor,
    stored: &DataType,
    wanted: &DataType,
) -> bool {
    let logical = column.logical_type_ref();
    let converted = column.converted_type();
    let integer = |bits: i8| match &logical {
        Some(LogicalType::Integer {
            bit_width,
            is_signed: true,
        }) => *bit_width == bits,
        Some(_) => false,
        None => matches!(
            (converted, bits),
            (ConvertedType::NONE, _) | (ConvertedType::INT_32, 32) | (ConvertedType::INT_64, 64)
        ),
    };
    let parquet = match (iceberg_type, column.physical_type()) {
        ("boolean", Type::BOOLEAN) => true,
        ("int", Type::INT32) | ("long", Type::INT32) => integer(32),
        ("long", Type::INT64) => integer(64),
        ("float", Type::FLOAT) | ("double", Type::FLOAT) | ("double", Type::DOUBLE) => {
            logical.is_none()
        }
        ("date", Type::INT32) => match &logical {
            Some(l) => matches!(l, LogicalType::Date),
            None => converted == ConvertedType::DATE,
        },
        // A `timestamp` is not adjusted to UTC and a `timestamptz` is, as Iceberg maps them; the
        // legacy `TIMESTAMP_MICROS` (no logical type) is adjusted to UTC, as Parquet says.
        ("timestamp", Type::INT64) => matches!(
            &logical,
            Some(LogicalType::Timestamp {
                is_adjusted_to_u_t_c: false,
                unit: TimeUnit::MICROS,
            })
        ),
        ("timestamptz", Type::INT64) => match &logical {
            Some(l) => matches!(
                l,
                LogicalType::Timestamp {
                    is_adjusted_to_u_t_c: true,
                    unit: TimeUnit::MICROS,
                }
            ),
            None => converted == ConvertedType::TIMESTAMP_MICROS,
        },
        ("string", Type::BYTE_ARRAY) => match &logical {
            Some(l) => matches!(l, LogicalType::String),
            None => converted == ConvertedType::UTF8,
        },
        ("binary", Type::BYTE_ARRAY) => logical.is_none() && converted == ConvertedType::NONE,
        _ => false,
    };
    parquet && (stored == wanted || promotable(stored, wanted))
}

/// A Parquet column's type, as a refusal names it.
fn parquet_type(column: &ColumnDescriptor) -> String {
    match column.logical_type_ref() {
        Some(l) => format!("{} ({l:?})", column.physical_type()),
        None if column.converted_type() != ConvertedType::NONE => {
            format!("{} ({})", column.physical_type(), column.converted_type())
        }
        None => column.physical_type().to_string(),
    }
}

/// A file's partition tuple, read from the columns the table partitions by (each cast to its
/// field's type, as its readers read it): every row's must be the same one. A field the file
/// has no column of is null in every row. `place` is each table field's column in the file.
fn partition_of<F: TableFiles>(
    pq: &RangedParquet<'_, F>,
    t: &Layout<'_>,
    place: &[Option<usize>],
) -> std::result::Result<Vec<PartVal>, String> {
    if t.partition.is_empty() {
        return Ok(Vec::new());
    }
    if pq.metadata().file_metadata().num_rows() == 0 {
        return Err(
            "has no rows, and a partitioned table's file is in the partition of its rows".into(),
        );
    }
    // The source columns, in file order, as a projected batch holds them.
    let index_of = |pf: &PartitionField| t.fields.iter().position(|f| f.id == pf.source_id);
    let mut columns: Vec<usize> = t
        .partition
        .iter()
        .filter_map(|pf| place[index_of(pf)?])
        .collect();
    columns.sort_unstable();
    columns.dedup();
    let mask = ProjectionMask::roots(pq.parquet_schema(), columns.iter().copied());
    let mut first: Option<Vec<PartVal>> = None;
    for rg in 0..pq.num_row_groups() {
        let reader = pq.row_group(rg, &mask).map_err(|e| e.to_string())?;
        for batch in reader {
            let batch = batch.map_err(|e| e.to_string())?;
            // Each partition field's source column, as the field's type. `describe` refused a
            // file without one, so every field has its column here.
            let mut sources = Vec::with_capacity(t.partition.len());
            for pf in t.partition {
                let k = index_of(pf).ok_or("the partition spec names a field the schema lacks")?;
                let i = place[k].ok_or_else(|| {
                    format!(
                        "internal error: no column `{}` to read the partition from",
                        t.fields[k].name
                    )
                })?;
                let at = columns.binary_search(&i).map_err(|_| "projection")?;
                let a = batch.column(at);
                let want = t.arrow.field(k).data_type();
                sources.push(if a.data_type() == want {
                    a.clone()
                } else {
                    arrow_cast::cast(a, want).map_err(|e| e.to_string())?
                });
            }
            for row in 0..batch.num_rows() {
                let tuple: Vec<PartVal> = t
                    .partition
                    .iter()
                    .zip(&sources)
                    .map(|(pf, a)| pf.value_at(a.as_ref(), row))
                    .collect();
                match &first {
                    None => first = Some(tuple),
                    Some(have) if *have == tuple => {}
                    Some(have) => {
                        let (pf, a, b) = t
                            .partition
                            .iter()
                            .zip(have.iter().zip(&tuple))
                            .find(|(_, (a, b))| a != b)
                            .map(|(pf, (a, b))| (pf, a, b))
                            .expect("two tuples that differ differ in a field");
                        return Err(format!(
                            "holds rows of more than one partition: its partition field `{}` \
                             is {a:?} in one row and {b:?} in another; add-files adds a file \
                             whose rows are all in one partition",
                            pf.name
                        ));
                    }
                }
            }
        }
    }
    first.ok_or_else(|| "has no rows to read its partition from".to_string())
}

/// What a file's manifest entry records of one of its columns.
struct Metrics {
    /// Its values, nulls among them.
    values: i64,
    /// Its nulls, where they are known: always for a required column (none), and for an
    /// optional one where every row group that holds a value gives its count. Parquet's reader
    /// says when a writer gave none; a count summed over a row group without one would be too few
    /// (a reader answering `count(col)` from metadata miscounts), and a 0 recorded where the
    /// column holds nulls would have a reader skip the file for `IS NULL`.
    nulls: Option<i64>,
    /// Its lower and upper bounds, in Iceberg's single-value form of the table's type.
    bounds: Option<(Vec<u8>, Vec<u8>)>,
}

/// Column `leaf`'s metrics over a file's row groups, its bounds in `iceberg_type`'s form (a
/// promoted column's widened to it). Bounds are recorded only where every row group that holds
/// a value gives both, and only as Iceberg can use them:
///
/// - none where a float bound is NaN; a lower bound of `0.0` is recorded as `-0.0` and an
///   upper bound of `-0.0` as `0.0`, as Iceberg orders zeros, which a writer may not have;
/// - a string's or a boolean's only where the file orders the column as its type does
///   (Parquet 2.4's column orders), and not from the deprecated statistics fields, which were
///   compared signed; a string's only as UTF-8;
/// - none for a binary column, as shapeshift's own files have none.
///
/// A truncated string bound is still a bound (a prefix below, a successor above), as Parquet's
/// writers truncate them.
fn column_metrics(meta: &ParquetMetaData, leaf: usize, iceberg_type: &str) -> Metrics {
    let groups = meta.row_groups();
    let values: i64 = groups.iter().map(|g| g.column(leaf).num_values()).sum();
    let required = meta
        .file_metadata()
        .schema_descr()
        .column(leaf)
        .max_def_level()
        == 0;
    let stats: Option<Vec<&Statistics>> =
        groups.iter().map(|g| g.column(leaf).statistics()).collect();
    let nulls = if required || values == 0 {
        Some(0)
    } else {
        summed_nulls(groups.iter().map(|g| {
            let column = g.column(leaf);
            (
                column.num_values(),
                column.statistics().and_then(|s| s.null_count_opt()),
            )
        }))
    };
    let bounds = stats.and_then(|s| {
        // The row groups that hold a value; one whose statistics count only nulls holds none.
        let mut held = Vec::with_capacity(s.len());
        for (st, g) in s.into_iter().zip(groups) {
            let n = g.column(leaf).num_values();
            if st.null_count_opt().is_some_and(|c| c as i64 == n) {
                continue;
            }
            if st.min_bytes_opt().is_none() || st.max_bytes_opt().is_none() {
                return None;
            }
            held.push(st);
        }
        bounds_of(&held, meta.file_metadata().column_order(leaf), iceberg_type)
    });
    Metrics {
        values,
        nulls,
        bounds,
    }
}

/// The bounds over row groups' statistics (each with a min and a max), as [`column_metrics`]
/// says.
fn bounds_of(
    held: &[&Statistics],
    order: ColumnOrder,
    iceberg_type: &str,
) -> Option<(Vec<u8>, Vec<u8>)> {
    if held.is_empty() {
        return None;
    }
    let ordered_as_type = |unsigned: bool| {
        let defined = match order {
            ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::UNSIGNED) => true,
            ColumnOrder::TYPE_DEFINED_ORDER(_) => !unsigned,
            // Legacy (signed) order, or one this reader does not know.
            ColumnOrder::UNDEFINED | ColumnOrder::UNKNOWN => false,
        };
        defined && held.iter().all(|s| !s.is_min_max_deprecated())
    };
    macro_rules! each {
        ($variant:ident) => {
            held.iter()
                .map(|s| match s {
                    Statistics::$variant(v) => Some((*v.min_opt()?, *v.max_opt()?)),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()?
        };
    }
    match held[0] {
        Statistics::Boolean(_) => {
            if !ordered_as_type(true) {
                return None;
            }
            let all = each!(Boolean);
            let lo = all.iter().all(|(lo, _)| *lo);
            let hi = all.iter().any(|(_, hi)| *hi);
            Some((vec![lo as u8], vec![hi as u8]))
        }
        Statistics::Int32(_) => {
            let all = each!(Int32);
            let lo = all.iter().map(|(lo, _)| *lo).min()?;
            let hi = all.iter().map(|(_, hi)| *hi).max()?;
            Some(match iceberg_type {
                "long" => (
                    i64::from(lo).to_le_bytes().to_vec(),
                    i64::from(hi).to_le_bytes().to_vec(),
                ),
                _ => (lo.to_le_bytes().to_vec(), hi.to_le_bytes().to_vec()),
            })
        }
        Statistics::Int64(_) => {
            let all = each!(Int64);
            let lo = all.iter().map(|(lo, _)| *lo).min()?;
            let hi = all.iter().map(|(_, hi)| *hi).max()?;
            Some((lo.to_le_bytes().to_vec(), hi.to_le_bytes().to_vec()))
        }
        Statistics::Float(_) => {
            let all = each!(Float);
            let (lo, hi) =
                float_bounds(all.iter().map(|(lo, hi)| (f64::from(*lo), f64::from(*hi))))?;
            Some(match iceberg_type {
                "double" => (lo.to_le_bytes().to_vec(), hi.to_le_bytes().to_vec()),
                // Widened from a float and back: exact.
                _ => (
                    (lo as f32).to_le_bytes().to_vec(),
                    (hi as f32).to_le_bytes().to_vec(),
                ),
            })
        }
        Statistics::Double(_) => {
            let all = each!(Double);
            let (lo, hi) = float_bounds(all.into_iter())?;
            Some((lo.to_le_bytes().to_vec(), hi.to_le_bytes().to_vec()))
        }
        Statistics::ByteArray(_) if iceberg_type == "string" => {
            if !ordered_as_type(true) {
                return None;
            }
            let mut lo: Option<&[u8]> = None;
            let mut hi: Option<&[u8]> = None;
            for s in held {
                let Statistics::ByteArray(v) = s else {
                    return None;
                };
                let (a, b) = (v.min_opt()?.data(), v.max_opt()?.data());
                if lo.map_or(true, |lo| a < lo) {
                    lo = Some(a);
                }
                if hi.map_or(true, |hi| b > hi) {
                    hi = Some(b);
                }
            }
            let (lo, hi) = (lo?, hi?);
            if std::str::from_utf8(lo).is_err() || std::str::from_utf8(hi).is_err() {
                return None;
            }
            Some((lo.to_vec(), hi.to_vec()))
        }
        _ => None,
    }
}

/// Float bounds over row groups' `(min, max)`: none if any is NaN; zeros as Iceberg orders
/// them (`-0.0` below `0.0`), widened where a writer did not.
fn float_bounds(all: impl Iterator<Item = (f64, f64)>) -> Option<(f64, f64)> {
    let mut out: Option<(f64, f64)> = None;
    for (lo, hi) in all {
        if lo.is_nan() || hi.is_nan() {
            return None;
        }
        out = Some(match out {
            None => (lo, hi),
            Some((a, b)) => (
                if lo.total_cmp(&a).is_lt() { lo } else { a },
                if hi.total_cmp(&b).is_gt() { hi } else { b },
            ),
        });
    }
    let (mut lo, mut hi) = out?;
    if lo == 0.0 {
        lo = -0.0;
    }
    if hi == 0.0 {
        hi = 0.0;
    }
    Some((lo, hi))
}

/// The paths to add to the local table at `table_dir` (where it is now, `base_location`), as
/// their manifest entries record them: a file under the table's directory at its key under
/// `base_location`, as shapeshift records its own files; any other at its absolute path.
/// Refused: a path that is not a file, one under the table's `metadata/` or `resync/` (its own
/// files), and a file given twice.
pub(crate) fn local_paths(
    table_dir: &Path,
    base_location: &str,
    paths: &[PathBuf],
) -> Result<Vec<AddedPath>> {
    let dir = table_dir
        .canonicalize()
        .map_err(|e| err(format!("{}: {e}", table_dir.display())))?;
    let mut problems = Vec::new();
    let mut out = Vec::with_capacity(paths.len());
    for p in paths {
        let file = match p.canonicalize() {
            Ok(f) => f,
            Err(e) => {
                problems.push(format!("{}: {e}", p.display()));
                continue;
            }
        };
        match std::fs::metadata(&file) {
            Ok(m) if m.is_file() => {}
            Ok(_) => {
                problems.push(format!("{}: is not a file", p.display()));
                continue;
            }
            Err(e) => {
                problems.push(format!("{}: {e}", p.display()));
                continue;
            }
        }
        match file.strip_prefix(&dir) {
            Ok(rel) => {
                let key = rel
                    .components()
                    .map(|c| c.as_os_str().to_string_lossy())
                    .collect::<Vec<_>>()
                    .join("/");
                if key.starts_with("metadata/") || key.starts_with("resync/") {
                    problems.push(format!(
                        "{}: is under the table's `{}`, which holds the table's own files",
                        p.display(),
                        key.split('/').next().unwrap_or_default()
                    ));
                    continue;
                }
                out.push(AddedPath {
                    recorded: crate::join_location(base_location, &key),
                    outside: false,
                });
            }
            Err(_) => out.push(AddedPath {
                recorded: file.to_string_lossy().into_owned(),
                outside: true,
            }),
        }
    }
    if !problems.is_empty() {
        return Err(refusal(&problems, paths.len()));
    }
    Ok(out)
}

/// Add `paths` to the local table at `table_dir` (see the module's documentation): one
/// `append` snapshot, committed as every local write is (the guarded metadata file, then the
/// version hint). A refused commit removes the manifests it wrote and never a file it adds. A
/// dry run plans the snapshot, every file checked, and commits nothing.
pub fn add_files_local(
    table_dir: impl AsRef<Path>,
    paths: &[PathBuf],
    options: &AddFilesOptions,
) -> Result<AddFilesSummary> {
    let table_dir = table_dir.as_ref();
    if let Some(id) = &options.run_id {
        crate::validate_run_id(id)?;
    }
    let base_location = crate::abspath(table_dir);
    let table = crate::load_prior_local(table_dir, &base_location)?.ok_or_else(|| {
        err(format!(
            "no Iceberg table at {}: add-files adds files to a table that exists (write its \
             first snapshot with `shapeshift shape`, or make it with the engine that will \
             read it)",
            table_dir.display()
        ))
    })?;
    if let Some(found) = crate::run_in(options.run_id.as_deref(), Some(&table)) {
        return Ok(earlier_attempt(&found, options));
    }
    let added = local_paths(table_dir, &base_location, paths)?;
    let files = crate::LocalTableFiles::new(table_dir, Anchors::of(&table.metadata));
    let plan = plan_add_files(
        &files,
        &table,
        &base_location,
        &added,
        options.run_id.as_deref(),
    )
    .map_err(|e| match crate::local_version(table_dir) {
        Ok(now) => crate::moved_on(e, table.version, now),
        Err(_) => e,
    })?;
    let mut summary = plan.summary;
    if options.dry_run {
        // Nothing committed: no snapshot, no version.
        summary.dry_run = true;
        summary.snapshot_id = None;
        summary.version = None;
        return Ok(summary);
    }
    // The files are the user's until the commit lands, and stay where they are if it does not:
    // `commit_local` removes only the metadata it wrote.
    if let Err(u) = crate::commit_local(table_dir, &plan.artifacts) {
        if let (Some(id), ShapeError::Conflict(_)) = (&options.run_id, &u.error) {
            if let Ok(Some(found)) = crate::find_run_local(table_dir, id) {
                return Ok(earlier_attempt(&found, options));
            }
        }
        return Err(u.error);
    }
    summary.committed = true;
    Ok(summary)
}

/// The summary of a run an earlier attempt committed: its snapshot, nothing added again.
pub(crate) fn earlier_attempt(
    found: &crate::RunSnapshot,
    options: &AddFilesOptions,
) -> AddFilesSummary {
    AddFilesSummary {
        snapshot_id: Some(found.snapshot_id),
        earlier_attempt: true,
        dry_run: options.dry_run,
        ..AddFilesSummary::default()
    }
}

/// A column's null count over its row groups, each one's (values, null count as its footer gives
/// it): the sum, where each row group that holds a value gives a count; not known where one does
/// not, or where the counts a footer claims add up past what an `i64` holds.
fn summed_nulls(groups: impl Iterator<Item = (i64, Option<u64>)>) -> Option<i64> {
    let mut sum = 0i64;
    for (values, nulls) in groups {
        if values == 0 {
            continue;
        }
        sum = sum.checked_add(i64::try_from(nulls?).ok()?)?;
    }
    Some(sum)
}

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::data_type::ByteArray;

    #[test]
    fn a_null_count_is_known_only_where_every_group_with_values_gives_one_and_it_fits() {
        // The sum of the groups that hold values; one that holds none gives nothing to sum.
        assert_eq!(
            summed_nulls([(3, Some(1)), (0, None), (4, Some(0))].into_iter()),
            Some(1)
        );
        // A group with values and no count: the file's is not known.
        assert_eq!(summed_nulls([(3, Some(1)), (2, None)].into_iter()), None);
        // Counts a footer claims past what an `i64` holds, alone or summed: not known, never a
        // wrapped (negative) count or a panic.
        assert_eq!(summed_nulls([(1, Some(u64::MAX))].into_iter()), None);
        let half = i64::MAX as u64 / 2 + 1;
        assert_eq!(
            summed_nulls([(1, Some(half)), (1, Some(half))].into_iter()),
            None
        );
        assert_eq!(summed_nulls(std::iter::empty()), Some(0));
    }

    fn ice(id: i32, name: &str) -> IceField {
        IceField {
            id,
            name: name.into(),
            iceberg_type: "long".into(),
            required: false,
        }
    }

    #[test]
    fn a_float_bound_is_none_for_nan_and_orders_zeros_as_iceberg_does() {
        assert_eq!(float_bounds([(1.0, f64::NAN)].into_iter()), None);
        assert_eq!(float_bounds([(f64::NAN, 1.0)].into_iter()), None);
        // A writer's +0.0 below and -0.0 above are widened to the zeros Iceberg orders first
        // and last.
        let (lo, hi) = float_bounds([(0.0, -0.0)].into_iter()).unwrap();
        assert_eq!(
            (lo.to_bits(), hi.to_bits()),
            ((-0.0f64).to_bits(), 0.0f64.to_bits())
        );
        assert_eq!(
            float_bounds([(2.0, 3.0), (-1.5, 2.5)].into_iter()),
            Some((-1.5, 3.0))
        );
    }

    #[test]
    fn bounds_are_taken_only_as_iceberg_can_use_them() {
        let typed = ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::UNSIGNED);
        let signed = ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::SIGNED);
        let s = |lo: &str, hi: &str, deprecated: bool| {
            Statistics::byte_array(
                Some(ByteArray::from(lo)),
                Some(ByteArray::from(hi)),
                None,
                Some(0),
                deprecated,
            )
        };
        let (a, b) = (s("b", "d", false), s("a", "c", false));
        assert_eq!(
            bounds_of(&[&a, &b], typed, "string"),
            Some((b"a".to_vec(), b"d".to_vec()))
        );
        // Ordered the legacy (signed) way, or from the deprecated fields: not bounds.
        assert_eq!(bounds_of(&[&a], ColumnOrder::UNDEFINED, "string"), None);
        let old = s("a", "c", true);
        assert_eq!(bounds_of(&[&old], typed, "string"), None);
        // A binary column has none, as shapeshift's own files have none.
        assert_eq!(bounds_of(&[&a], typed, "binary"), None);
        // Not UTF-8: no string bound.
        let bad = Statistics::byte_array(
            Some(ByteArray::from(vec![0xffu8])),
            Some(ByteArray::from(vec![0xffu8])),
            None,
            Some(0),
            false,
        );
        assert_eq!(bounds_of(&[&bad], typed, "string"), None);

        // An int under a `long` field is recorded as the long it widens to.
        let i = Statistics::int32(Some(-3), Some(7), None, Some(0), false);
        assert_eq!(
            bounds_of(&[&i], signed, "long"),
            Some(((-3i64).to_le_bytes().to_vec(), 7i64.to_le_bytes().to_vec()))
        );
        assert_eq!(
            bounds_of(&[&i], signed, "int"),
            Some(((-3i32).to_le_bytes().to_vec(), 7i32.to_le_bytes().to_vec()))
        );
        // A float under a `double` field, as the double.
        let f = Statistics::float(Some(0.0), Some(1.5), None, Some(0), false);
        assert_eq!(
            bounds_of(&[&f], signed, "double"),
            Some((
                (-0.0f64).to_le_bytes().to_vec(),
                1.5f64.to_le_bytes().to_vec()
            ))
        );
        let nan = Statistics::double(Some(f64::NAN), Some(1.0), None, Some(0), false);
        assert_eq!(bounds_of(&[&nan], signed, "double"), None);
        // Booleans only as their type orders them.
        let t = Statistics::boolean(Some(false), Some(true), None, Some(0), false);
        assert_eq!(bounds_of(&[&t], typed, "boolean"), Some((vec![0], vec![1])));
        assert_eq!(bounds_of(&[&t], ColumnOrder::UNDEFINED, "boolean"), None);
    }

    #[test]
    fn the_name_mapping_names_every_current_field_by_its_current_name() {
        let fields = [ice(1, "id"), ice(2, "region")];
        // None: written whole.
        let (text, change) = mapping_for_add(&serde_json::json!({}), &fields).unwrap();
        assert_eq!(change, NameMappingChange::Written);
        let m = parse_mapping(&text.unwrap()).unwrap();
        assert_eq!(m[&1], ["id"]);
        assert_eq!(m[&2], ["region"]);

        // One naming field 2 by an old name only, and a dropped field 9: extended, the old
        // names and the dropped field kept.
        let have = serde_json::json!([
            {"field-id": 2, "names": ["area"]},
            {"field-id": 9, "names": ["gone"]},
        ])
        .to_string();
        let meta = serde_json::json!({"properties": {NAME_MAPPING_KEY: have}});
        let (text, change) = mapping_for_add(&meta, &fields).unwrap();
        assert_eq!(change, NameMappingChange::Extended);
        let m = parse_mapping(&text.unwrap()).unwrap();
        assert_eq!(m[&1], ["id"]);
        assert_eq!(m[&2], ["area", "region"]);
        assert_eq!(m[&9], ["gone"]);

        // One that already names every field: kept.
        let full = serde_json::json!([
            {"field-id": 1, "names": ["id"]},
            {"field-id": 2, "names": ["region", "area"]},
        ])
        .to_string();
        let meta = serde_json::json!({"properties": {NAME_MAPPING_KEY: full}});
        assert_eq!(
            mapping_for_add(&meta, &fields).unwrap(),
            (None, NameMappingChange::Kept)
        );

        // A field renamed, and another given its old name: refused.
        let clash = serde_json::json!([{"field-id": 2, "names": ["id"]}]).to_string();
        let meta = serde_json::json!({"properties": {NAME_MAPPING_KEY: clash}});
        let e = mapping_for_add(&meta, &fields).unwrap_err().to_string();
        assert!(e.contains("gives the name `id` to field ids"), "{e}");
    }
}

#[cfg(test)]
mod fits_tests {
    use super::*;
    use parquet::basic::Repetition;
    use parquet::schema::types::{ColumnPath, Type as PqType};
    use std::sync::Arc;

    fn column(
        physical: Type,
        logical: Option<LogicalType>,
        converted: ConvertedType,
    ) -> ColumnDescriptor {
        let t = PqType::primitive_type_builder("c", physical)
            .with_repetition(Repetition::OPTIONAL)
            .with_logical_type(logical)
            .with_converted_type(converted)
            .build()
            .unwrap();
        ColumnDescriptor::new(Arc::new(t), 1, 0, ColumnPath::from("c"))
    }

    #[test]
    fn a_column_fits_by_its_parquet_type_as_well_as_the_arrow_type_it_reads_as() {
        let us = DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None);
        let micros = column(
            Type::INT64,
            Some(LogicalType::Timestamp {
                is_adjusted_to_u_t_c: false,
                unit: TimeUnit::MICROS,
            }),
            ConvertedType::NONE,
        );
        assert!(fits("timestamp", &micros, &us, &us));
        // Milliseconds, whatever an Arrow schema in the footer says they read as: their
        // statistics are milliseconds.
        let millis = column(
            Type::INT64,
            Some(LogicalType::Timestamp {
                is_adjusted_to_u_t_c: false,
                unit: TimeUnit::MILLIS,
            }),
            ConvertedType::NONE,
        );
        assert!(!fits("timestamp", &millis, &us, &us));
        // Adjusted to UTC is a `timestamptz`, not a `timestamp`, whatever zone an Arrow schema
        // in the footer gives it; the legacy converted type is adjusted.
        let utc = DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into()));
        let adjusted = column(
            Type::INT64,
            Some(LogicalType::Timestamp {
                is_adjusted_to_u_t_c: true,
                unit: TimeUnit::MICROS,
            }),
            ConvertedType::NONE,
        );
        assert!(fits("timestamptz", &adjusted, &utc, &utc));
        assert!(!fits("timestamp", &adjusted, &us, &us));
        assert!(!fits("timestamptz", &micros, &utc, &utc));
        let legacy = column(Type::INT64, None, ConvertedType::TIMESTAMP_MICROS);
        assert!(fits("timestamptz", &legacy, &utc, &utc));
        assert!(!fits("timestamp", &legacy, &us, &us));

        // A narrower or unsigned integer is not an `int`.
        let i32 = DataType::Int32;
        let small = column(
            Type::INT32,
            Some(LogicalType::Integer {
                bit_width: 16,
                is_signed: true,
            }),
            ConvertedType::NONE,
        );
        assert!(!fits("int", &small, &i32, &i32));
        let unsigned = column(Type::INT32, None, ConvertedType::UINT_32);
        assert!(!fits("int", &unsigned, &i32, &i32));
        let plain = column(Type::INT32, None, ConvertedType::NONE);
        assert!(fits("int", &plain, &i32, &i32));
        // An int under a long, read as the long it promotes to.
        assert!(fits("long", &plain, &i32, &DataType::Int64));

        // Bytes with no string type are binary, whatever they read as.
        let utf8 = DataType::Utf8;
        let bytes = column(Type::BYTE_ARRAY, None, ConvertedType::NONE);
        assert!(!fits("string", &bytes, &utf8, &utf8));
        assert!(fits("binary", &bytes, &DataType::Binary, &DataType::Binary));
        let string = column(
            Type::BYTE_ARRAY,
            Some(LogicalType::String),
            ConvertedType::NONE,
        );
        assert!(fits("string", &string, &utf8, &utf8));
        assert!(!fits("string", &string, &DataType::LargeUtf8, &utf8));
    }

    #[test]
    fn a_refused_commit_removes_its_metadata_and_never_the_files_it_adds() {
        let base = std::env::temp_dir().join(format!("ss-add-files-unit-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let dir = base.join("t");
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            DataType::Int64,
            true,
        )]));
        let write = |rows: Vec<i64>| {
            use shapeshift_core::Sink;
            let batch = arrow_array::RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(arrow_array::Int64Array::from(rows))],
            )
            .unwrap();
            let mut sink = crate::IcebergSink::create(
                &dir,
                schema.clone(),
                shapeshift_core::Compression::Snappy,
                true,
                &[],
            )
            .unwrap();
            sink.write_batch(&batch).unwrap();
            sink.finish().unwrap();
        };
        write(vec![1]);
        let file = base.join("in/a.parquet");
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        {
            let batch = arrow_array::RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(arrow_array::Int64Array::from(vec![2]))],
            )
            .unwrap();
            let mut w = parquet::arrow::ArrowWriter::try_new(
                std::fs::File::create(&file).unwrap(),
                schema.clone(),
                None,
            )
            .unwrap();
            w.write(&batch).unwrap();
            w.close().unwrap();
        }
        let location = crate::abspath(&dir);
        let table = crate::load_prior_local(&dir, &location).unwrap().unwrap();
        let added = local_paths(&dir, &location, std::slice::from_ref(&file)).unwrap();
        let files = crate::LocalTableFiles::new(&dir, Anchors::of(&table.metadata));
        let plan = plan_add_files(&files, &table, &location, &added, None).unwrap();
        // Another writer commits first.
        write(vec![3]);
        let u = crate::commit_local(&dir, &plan.artifacts).unwrap_err();
        assert!(matches!(u.error, ShapeError::Conflict(_)), "{:?}", u.error);
        assert!(file.exists(), "the file to add is the user's");
        assert!(!dir.join(&plan.artifacts.manifest_key).exists());
        assert!(!dir.join(&plan.artifacts.manifest_list_key).exists());
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn a_file_is_one_file_by_any_spelling_of_its_path() {
        use shapeshift_core::Sink;
        let base =
            std::env::temp_dir().join(format!("ss-add-files-spelling-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let dir = base.join("t");
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            DataType::Int64,
            true,
        )]));
        let batch = |v: i64| {
            arrow_array::RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(arrow_array::Int64Array::from(vec![v]))],
            )
            .unwrap()
        };
        let mut sink = crate::IcebergSink::create(
            &dir,
            schema.clone(),
            shapeshift_core::Compression::Snappy,
            true,
            &[],
        )
        .unwrap();
        sink.write_batch(&batch(1)).unwrap();
        sink.finish().unwrap();
        let file = base.join("in/a.parquet");
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        let mut w = parquet::arrow::ArrowWriter::try_new(
            std::fs::File::create(&file).unwrap(),
            schema.clone(),
            None,
        )
        .unwrap();
        w.write(&batch(2)).unwrap();
        w.close().unwrap();
        let plain = file.canonicalize().unwrap().to_string_lossy().into_owned();
        let location = crate::abspath(&dir);
        let table = crate::load_prior_local(&dir, &location).unwrap().unwrap();
        let files = crate::LocalTableFiles::new(&dir, Anchors::of(&table.metadata));
        let spelled = |recorded: String| AddedPath {
            recorded,
            outside: true,
        };

        // Listed as a path and as a `file:` URL: the same file twice.
        let twice = [spelled(plain.clone()), spelled(format!("file://{plain}"))];
        let e = plan_add_files(&files, &table, &location, &twice, None)
            .err()
            .unwrap()
            .to_string();
        assert!(e.contains("is listed more than once"), "{e}");

        // Recorded as Spark records a local file (`file:/p`), then given by its path: held.
        let plan = plan_add_files(
            &files,
            &table,
            &location,
            &[spelled(format!("file:{plain}"))],
            None,
        )
        .unwrap();
        crate::commit_local(&dir, &plan.artifacts).unwrap();
        let e = add_files_local(
            &dir,
            std::slice::from_ref(&file),
            &AddFilesOptions::default(),
        )
        .unwrap_err()
        .to_string();
        assert!(e.contains("the table already holds it"), "{e}");
        let _ = std::fs::remove_dir_all(&base);
    }
}
