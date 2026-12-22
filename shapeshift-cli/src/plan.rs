//! `shapeshift plan`: what running a spec would do to the table it writes, before it runs.
//! The schema after the change, the partitioning, whether the write would be accepted, and if
//! not, why and what would work instead. It reads the table's metadata and nothing else, writes
//! nothing and reaches no source, so any CI can run it on a pull request that edits a spec.

use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::Parser;
use serde_json::{json, Value};

use shapeshift_core::{DatasetSpec, OutputFormat, Shaper};

use crate::{looks_like_url, report_summary, SUMMARY_VERSION};

#[derive(Parser)]
pub(crate) struct PlanArgs {
    /// The dataset spec to plan.
    #[arg(short, long)]
    pub spec: PathBuf,
    /// The table to plan against, instead of the spec's `output.path`: the live table a
    /// changed spec will write (a directory, or an object-store URL in a build with
    /// `--features object_store`).
    #[arg(long, value_name = "LOCATION")]
    pub table: Option<String>,
    /// Plan the write as `shape --append` runs it: onto the table, its schema evolved. (A spec
    /// with `output.merge_on` merges, which appends too; a pulled source always appends.)
    #[arg(long)]
    pub append: bool,
    /// Let a REST catalog's credentials go over plain `http://` to another machine.
    #[arg(long)]
    pub insecure_catalog: bool,
    /// Print one JSON summary to stdout instead of the text report.
    #[arg(long)]
    pub summary_json: bool,
}

/// A plan found the write would be refused; its report is printed, and there is no error to
/// add to it.
#[derive(Debug)]
pub(crate) struct Refused;

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the plan has a breaking change")
    }
}

impl std::error::Error for Refused {}

/// One thing the plan found.
struct Finding {
    /// `safe`, `evolving` or `breaking`.
    class: &'static str,
    what: String,
    /// For a breaking change: what would work instead.
    options: Option<String>,
}

impl Finding {
    fn breaking(what: impl Into<String>, options: impl Into<String>) -> Finding {
        Finding {
            class: "breaking",
            what: what.into(),
            options: Some(options.into()),
        }
    }
}

const NEW_TABLE: &str = "write to a new table (another `output.path`) and backfill it from \
                         the source, or change the spec back";

pub(crate) fn cmd_plan(a: PlanArgs) -> Result<()> {
    let text = std::fs::read_to_string(&a.spec)
        .with_context(|| format!("reading {}", a.spec.display()))?;
    let mut spec = DatasetSpec::decode(&text)?;
    if let Some(t) = &a.table {
        spec.output.path = t.clone();
        spec.output.catalog = None;
    }
    spec.validate()?;
    if spec.output.format != OutputFormat::Iceberg {
        anyhow::bail!(
            "`plan` plans a write to an Iceberg table (`output.format: iceberg`); a Parquet file \
             is written whole each run"
        );
    }
    let pulled = spec.source.http.is_some()
        || spec.source.mysql.is_some()
        || spec.source.postgres.is_some()
        || spec.source.kafka.is_some();
    let overwrite = spec.output.overwrite.is_some();
    // As the run decides it: a changelog adds each run's changes to its table, as an append.
    let changelog = spec.output.apply == Some(shapeshift_core::ApplyMode::Changelog);
    let appends = a.append
        || overwrite
        || changelog
        || !spec.output.merge_on.is_empty()
        || pulled
        || spec.sync.is_some();
    // The schema a run writes, from the declared columns (an `infer` spec's others are known
    // only once a run reads its input).
    let shaper = Shaper::from_spec(&spec, &[])?;
    let schema = shaper.table_schema();
    let mut fields = shapeshift_iceberg::ice_fields_from_schema(&schema)?;
    let meta = if looks_like_url(&spec.output.path) || spec.output.catalog.is_some() {
        crate::table_metadata(&spec, a.insecure_catalog)?
    } else {
        shapeshift_iceberg::table_metadata_local(&spec.output.path)?
    };

    let mut findings: Vec<Finding> = Vec::new();
    let mut added: Vec<Value> = Vec::new();
    // An `infer` run that writes onto the table takes the columns it finds in its input: the
    // table's columns the spec does not declare are judged as the table has them, as a run whose
    // input carries them writes them. Whether its input does is the run's to find out. A run
    // that replaces the table keeps none of its columns, so they are no part of its schema.
    let mut undeclared: Vec<String> = Vec::new();
    if let (Some(m), shapeshift_core::SchemaMode::Infer, true) = (&meta, spec.schema, appends) {
        for f in shapeshift_iceberg::table_fields(m)? {
            if !fields.iter().any(|d| d.name == f.name) {
                undeclared.push(f.name.clone());
                fields.push(f);
            }
        }
    }
    let verdict;
    match (&meta, appends) {
        (None, _) => {
            verdict = if own_columns(&spec, &fields, &mut findings) {
                "create"
            } else {
                "breaking"
            };
            findings.push(Finding {
                class: "safe",
                what: format!(
                    "no table at {} yet: the first run creates it with {} column(s){}",
                    spec.output.path,
                    fields.len(),
                    partition_text(&spec.output.partition_by)
                ),
                options: None,
            });
        }
        (Some(_), false) => {
            verdict = if own_columns(&spec, &fields, &mut findings) {
                "replace"
            } else {
                "breaking"
            };
            findings.push(Finding {
                class: "evolving",
                what: "the run replaces the table: its rows are this run's alone (with \
                       `--append`, or `output.merge_on`, it would write onto them)"
                    .into(),
                options: None,
            });
        }
        (Some(m), true) => {
            judge(&spec, m, &mut fields, &mut findings, &mut added);
            verdict = if findings.iter().any(|f| f.class == "breaking") {
                "breaking"
            } else if findings.iter().any(|f| f.class == "evolving") {
                "evolving"
            } else {
                "unchanged"
            };
        }
    }
    if overwrite && meta.is_some() {
        findings.push(Finding {
            class: "safe",
            what: format!(
                "`output.overwrite: partitions`: a run replaces the rows of each partition it \
                 writes to, and keeps the table's other partitions as they are{}",
                if spec.output.partition_by.is_empty() {
                    " (the table is unpartitioned: one partition, so a run replaces all of it)"
                } else {
                    ""
                }
            ),
            options: None,
        });
    }
    if spec.schema == shapeshift_core::SchemaMode::Infer {
        findings.push(Finding {
            class: "safe",
            what: if undeclared.is_empty() {
                "`schema: infer`: a run adds the columns it finds in its input as well; the plan \
                 judges the declared ones"
                    .into()
            } else {
                format!(
                    "`schema: infer`: the table's columns this spec does not declare ({}) are \
                     judged as the table has them. A run reads them from its input: one whose \
                     input lacks one, or carries it as another type, is refused before it writes",
                    undeclared.join(", ")
                )
            },
            options: None,
        });
    }

    let doc = json!({
        "summary_version": SUMMARY_VERSION,
        "command": "plan",
        "ok": verdict != "breaking",
        "verdict": verdict,
        "dataset": spec.dataset,
        "table": spec.output.path,
        "write": if !appends { "replace" } else if overwrite { "overwrite-partitions" } else if changelog { "changelog" } else if spec.output.merge_on.is_empty() { "append" } else { "merge" },
        "schema": {
            "columns": fields.iter().map(|f| json!({"name": f.name, "type": f.iceberg_type, "required": f.required})).collect::<Vec<_>>(),
            "added": added,
        },
        "partition_by": spec.output.partition_by,
        "findings": findings.iter().map(|f| json!({"class": f.class, "what": f.what, "options": f.options})).collect::<Vec<_>>(),
    });
    report_summary(&doc);
    if a.summary_json {
        println!("{doc}");
    } else {
        println!(
            "plan for `{}` → {}: {verdict}",
            spec.dataset, spec.output.path
        );
        for f in &findings {
            println!("  {}: {}", f.class, f.what);
            if let Some(o) = &f.options {
                println!("    instead: {o}");
            }
        }
    }
    if verdict == "breaking" {
        if !a.summary_json {
            eprintln!(
                "plan: a run of this spec would be refused by the table ({} breaking change(s))",
                findings.iter().filter(|f| f.class == "breaking").count()
            );
        }
        return Err(Refused.into());
    }
    Ok(())
}

/// A refusal as a finding says it: its message, without the error's kind or the append it
/// was refused for.
fn reason(e: &shapeshift_core::ShapeError) -> String {
    use shapeshift_core::ShapeError as E;
    let m = match e {
        E::Spec(m) | E::Schema(m) | E::Sink(m) | E::Source(m) => m.clone(),
        other => other.to_string(),
    };
    m.trim_start_matches("cannot append: ").to_string()
}

fn partition_text(by: &[String]) -> String {
    if by.is_empty() {
        String::new()
    } else {
        format!(", partitioned by {}", by.join(", "))
    }
}

/// What a write onto the existing table would meet: the checks a run makes before it writes a
/// row, each as a finding instead of the first failure.
/// The checks a new table's first write makes of the spec against its own columns, as
/// [`judge`] makes them against a table's: the partitioning resolves (each transform applies to
/// its column's type) and the merge key keys. `false` when one is refused, which is then a
/// finding.
fn own_columns(
    spec: &DatasetSpec,
    fields: &[shapeshift_iceberg::IceField],
    findings: &mut Vec<Finding>,
) -> bool {
    let before = findings.len();
    if let Err(e) = shapeshift_iceberg::resolve_partition_fields(fields, &spec.output.partition_by)
    {
        findings.push(Finding::breaking(
            reason(&e),
            "partition by a transform that applies to the column's type (`output.partition_by`)",
        ));
    }
    if !spec.output.merge_on.is_empty() {
        if let Err(e) = shapeshift_iceberg::resolve_key_columns(fields, &spec.output.merge_on) {
            findings.push(Finding::breaking(
                reason(&e),
                "merge on columns the table has, of a type that keys",
            ));
        }
    }
    findings.len() == before
}

fn judge(
    spec: &DatasetSpec,
    meta: &Value,
    fields: &mut [shapeshift_iceberg::IceField],
    findings: &mut Vec<Finding>,
    added: &mut Vec<Value>,
) {
    // The format: shapeshift writes v2 snapshots.
    let version = meta["format-version"].as_i64().unwrap_or(1);
    if version != 2 {
        findings.push(Finding::breaking(
            format!("the table is format version {version}; shapeshift writes version 2 snapshots onto version 2 tables only"),
            NEW_TABLE,
        ));
        return;
    }
    // The schema: additive evolution only.
    let before: Vec<String> = shapeshift_iceberg::table_columns(meta)
        .map(|c| c.into_iter().map(|c| c.name).collect())
        .unwrap_or_default();
    match shapeshift_iceberg::evolve_fields(fields, meta) {
        Ok(()) => {
            for f in fields.iter().filter(|f| !before.contains(&f.name)) {
                added.push(json!({"name": f.name, "type": f.iceberg_type}));
                findings.push(Finding {
                    class: "evolving",
                    what: format!(
                        "new column `{}` ({}, optional): the next run adds it to the table's \
                         schema, in the snapshot of its own rows; the table's earlier rows read it \
                         as null",
                        f.name, f.iceberg_type
                    ),
                    options: None,
                });
            }
        }
        Err(e) => findings.push(Finding::breaking(reason(&e), NEW_TABLE)),
    }
    // Partitioning: as the table has it.
    match shapeshift_iceberg::resolve_partition_fields(fields, &spec.output.partition_by)
        .and_then(|p| shapeshift_iceberg::ensure_partition_compatible(&p, meta))
    {
        Ok(()) => {}
        Err(e) => findings.push(Finding::breaking(
            reason(&e),
            "partition the spec as the table is (`output.partition_by`), or write to a new \
             table: shapeshift does not evolve a table's partitioning",
        )),
    }
    // The merge key, against the table's columns.
    if !spec.output.merge_on.is_empty() {
        if let Err(e) = shapeshift_iceberg::resolve_key_columns(fields, &spec.output.merge_on) {
            findings.push(Finding::breaking(
                reason(&e),
                "merge on columns the table has, of a type that keys",
            ));
        }
    }
    // A change feed's order, and the deletes the table remembers.
    let ours: Option<Vec<String>> = spec.changes.as_ref().map(|c| c.order_by.clone());
    match shapeshift_iceberg::table_change_order(meta) {
        Some(Err(raw)) => findings.push(Finding::breaking(
            format!("the table records its change order as {raw:?}, which this build cannot read"),
            "use the build that wrote it",
        )),
        Some(Ok(theirs)) if !theirs.is_empty() && ours.as_ref() != Some(&theirs) => {
            findings.push(Finding::breaking(
                format!(
                    "the table's changes are ordered by `{}`; this spec {}",
                    theirs.join(", "),
                    match &ours {
                        None => "is no change feed".to_string(),
                        Some(o) if o.is_empty() => "has no `changes.order_by`".to_string(),
                        Some(o) => format!("orders them by `{}`", o.join(", ")),
                    }
                ),
                format!("`changes.order_by: [{}]`", theirs.join(", ")),
            ))
        }
        _ => {}
    }
    let ordered = ours.as_ref().is_some_and(|o| !o.is_empty());
    if let Ok(Some(t)) = shapeshift_iceberg::table_tombstones(meta) {
        if t.count > 0 && !ordered {
            findings.push(Finding::breaking(
                format!(
                    "the table remembers {} deleted key(s), and a write that does not order its \
                     changes would ignore them and could bring those rows back",
                    t.count
                ),
                "keep the change feed's `changes.order_by`",
            ));
        }
    }
    // One source per table.
    let kind = if spec.source.kafka.is_some() {
        Some("kafka")
    } else if spec.source.http.is_some() {
        Some("http")
    } else if spec.source.mysql.is_some() {
        Some("mysql")
    } else if spec.source.postgres.is_some() {
        Some("postgres")
    } else {
        None
    };
    if let Some(kind) = kind {
        if let Err(e) = shapeshift_iceberg::table_source_position(meta, kind) {
            findings.push(Finding::breaking(
                reason(&e),
                "write this source to a table of its own",
            ));
        }
    }
    if !findings.iter().any(|f| f.class != "safe") {
        findings.push(Finding {
            class: "safe",
            what: "the table takes this write as it is: same columns, same partitioning".into(),
            options: None,
        });
    }
}
