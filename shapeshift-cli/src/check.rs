//! `shapeshift check`: a spec's quality rules, run against an Iceberg table another engine
//! writes (Spark Structured Streaming, Flink, PyIceberg), reading only the data files added
//! since a given snapshot. It reports as `shape` does, with the table's freshness and the rows
//! each snapshot added, and exits 1 on a breach (2 when it could not run). It reads the table
//! and never writes it.

use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use clap::Parser;
use serde::Deserialize;
use serde_json::{json, Value};

use shapeshift_core::{QualityPolicy, QualityRule, RuleKind};
use shapeshift_iceberg::{CheckOptions, CheckOutcome};

use crate::{looks_like_url, report_summary, SUMMARY_VERSION};

#[derive(Parser)]
pub(crate) struct CheckArgs {
    /// The Iceberg table: a directory (`metadata/version-hint.text`), the table's current
    /// `metadata/<name>.metadata.json` (a table a catalog keeps, with no version hint), or an
    /// `s3://` / `gs://` / `az://` / `file://` URL (a build with `--features object_store`);
    /// with --catalog, `<namespace>.<name>`.
    pub table: String,
    /// The rules: a dataset spec (its `quality:`, and its `output.merge_on` for a `unique`
    /// that names no columns), or a file of just `quality:` (and `merge_on:`). The rules'
    /// columns are the table's.
    #[arg(long)]
    pub spec: PathBuf,
    /// Read only what the snapshots after this one added: the `snapshot_id` an earlier check
    /// reported. It must be one the current snapshot descends from; one the table no longer
    /// leads back to is an error of its own (`since_lost` in the JSON summary). `latest` starts
    /// from the current snapshot: nothing is read, and the summary's `snapshot_id` is where the
    /// next check reads on from. Without it, every live row of the table is read.
    #[arg(long, value_name = "SNAPSHOT_ID|latest", value_parser = parse_since)]
    pub since: Option<Since>,
    /// The column freshness is read from, a timestamp or a date: the check reports the newest
    /// value read there. Default: the column of the spec's first `max_lateness` rule.
    #[arg(long, value_name = "COLUMN")]
    pub event_time: Option<String>,
    /// Check the table through the REST catalog at this URI (`http(s)://host:port`); TABLE is
    /// then the catalog's `<namespace>.<name>`. A build with the `object_store` feature.
    #[arg(long)]
    pub catalog: Option<String>,
    /// Which of the catalog's warehouses holds the table (with --catalog). Credentials come
    /// from the environment: SHAPESHIFT_CATALOG_TOKEN, or SHAPESHIFT_CATALOG_CREDENTIAL.
    #[arg(long, requires = "catalog")]
    pub warehouse: Option<String>,
    /// Insecure mode: let the catalog's credentials go over plain `http://` to another
    /// machine (with --catalog). Without it they go only over https, or to this machine.
    #[arg(long, requires = "catalog")]
    pub insecure_catalog: bool,
    /// Print one JSON summary to stdout instead of the text report (`summary_version: 1`; see
    /// the README). A breach is reported in it (`ok: false`, exit 1); a check that could not run
    /// prints a JSON error instead, and exits 2.
    #[arg(long)]
    pub summary_json: bool,
    /// On exit, write the check's numbers to this file in the Prometheus text format,
    /// replacing it whole, every series labelled by the table (`table`, with any credentials
    /// or query left out of a URL). A failed check writes it too.
    #[arg(long, value_name = "PATH")]
    pub metrics_file: Option<PathBuf>,
}

/// Where a check reads on from (`--since`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Since {
    /// What the snapshots after this one added.
    Snapshot(i64),
    /// Nothing: the current snapshot is the position.
    Latest,
}

fn parse_since(v: &str) -> Result<Since, String> {
    if v.eq_ignore_ascii_case("latest") {
        return Ok(Since::Latest);
    }
    v.parse()
        .map(Since::Snapshot)
        .map_err(|_| format!("`{v}` is neither a snapshot id nor `latest`"))
}

/// A check found rows a rule's policy says a run would not have written; its report is
/// printed, and there is no error to add to it.
#[derive(Debug)]
pub(crate) struct Breached;

impl std::fmt::Display for Breached {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("rows break a rule whose policy is quarantine or error")
    }
}

impl std::error::Error for Breached {}

/// The rules file: a whole dataset spec, or just its rules.
#[derive(Deserialize)]
struct RulesFile {
    quality: Option<Vec<QualityRule>>,
    #[serde(default)]
    merge_on: Vec<String>,
    #[serde(default)]
    output: Option<RulesOutput>,
}

#[derive(Deserialize)]
struct RulesOutput {
    #[serde(default)]
    merge_on: Vec<String>,
}

fn read_rules(path: &Path) -> Result<(Vec<QualityRule>, Vec<String>)> {
    let text =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let file: RulesFile =
        serde_yaml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
    let Some(rules) = file.quality else {
        bail!(
            "{} has no `quality:` rules to check (`quality: []` checks none, and reports the \
             volume and freshness alone)",
            path.display()
        );
    };
    let merge_on = match file.output {
        Some(o) if !o.merge_on.is_empty() => o.merge_on,
        _ => file.merge_on,
    };
    shapeshift_core::validate_quality(&rules, &merge_on, false)?;
    Ok((rules, merge_on))
}

/// The first breach as the text report says it: its file under the table's location.
fn first_breach_text(o: &CheckOutcome) -> Option<String> {
    let b = o.first_breach.as_deref()?;
    let path = b.split(", position ").next().unwrap_or(b);
    Some(format!("{}{}", short(o, path), &b[path.len()..]))
}

pub(crate) fn cmd_check(a: CheckArgs) -> Result<()> {
    let (rules, merge_on) = read_rules(&a.spec)?;
    let event_time = a.event_time.clone().or_else(|| {
        rules
            .iter()
            .find(|r| r.rule == RuleKind::MaxLateness)
            .and_then(|r| r.column.clone())
    });
    let now_us = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0);
    let opts = CheckOptions {
        rules: &rules,
        merge_on: &merge_on,
        since: match a.since {
            Some(Since::Snapshot(id)) => Some(id),
            _ => None,
        },
        latest: a.since == Some(Since::Latest),
        event_time: event_time.as_deref(),
        now_us,
    };
    let outcome = if let Some(uri) = &a.catalog {
        objstore_check_in_catalog(
            uri,
            a.warehouse.as_deref(),
            a.insecure_catalog,
            &a.table,
            &opts,
        )?
    } else if looks_like_url(&a.table) {
        objstore_check_iceberg(&a.table, &opts)?
    } else {
        shapeshift_iceberg::check_local(&a.table, &opts)?
    };
    let doc = check_json(&a, &outcome, now_us);
    report_summary(&doc);
    if a.summary_json {
        println!("{doc}");
    } else {
        print_check(&a.table, &outcome, now_us);
    }
    if outcome.rows_breaching > 0 {
        if !a.summary_json {
            eprintln!(
                "check failed: {} row(s) break a rule whose policy is quarantine or error{}",
                outcome.rows_breaching,
                first_breach_text(&outcome)
                    .map(|b| format!("; the first: {b}"))
                    .unwrap_or_default()
            );
        }
        return Err(Breached.into());
    }
    Ok(())
}

#[cfg(feature = "object_store")]
fn objstore_check_iceberg(url: &str, opts: &CheckOptions) -> Result<CheckOutcome> {
    shapeshift_objstore::check_iceberg(url, opts).map_err(anyhow::Error::from)
}

#[cfg(not(feature = "object_store"))]
fn objstore_check_iceberg(url: &str, _opts: &CheckOptions) -> Result<CheckOutcome> {
    bail!(
        "checking an object-store table ({url}) needs a build with `--features object_store` \
         (kept out of the default musl-static binary so it never links the cloud SDKs)"
    )
}

#[cfg(feature = "object_store")]
fn objstore_check_in_catalog(
    uri: &str,
    warehouse: Option<&str>,
    insecure: bool,
    table: &str,
    opts: &CheckOptions,
) -> Result<CheckOutcome> {
    let conn = crate::catalog_connection(uri, warehouse, insecure)?;
    shapeshift_objstore::check_in_catalog(&conn, table, opts).map_err(anyhow::Error::from)
}

#[cfg(not(feature = "object_store"))]
fn objstore_check_in_catalog(
    _uri: &str,
    _warehouse: Option<&str>,
    _insecure: bool,
    table: &str,
    _opts: &CheckOptions,
) -> Result<CheckOutcome> {
    bail!("checking {table} through a REST catalog needs a build with `--features object_store`")
}

/// Milliseconds since the epoch as an RFC 3339 instant.
fn instant_ms(ms: i64) -> Value {
    chrono::DateTime::from_timestamp_millis(ms).map_or(Value::Null, |t| {
        Value::String(t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
    })
}

fn instant_us(us: i64) -> Value {
    chrono::DateTime::from_timestamp_micros(us).map_or(Value::Null, |t| {
        Value::String(t.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true))
    })
}

fn check_json(a: &CheckArgs, o: &CheckOutcome, now_us: i64) -> Value {
    let mut quality = serde_json::to_value(&o.quality).unwrap_or(Value::Null);
    quality["clean"] = Value::Bool(o.quality.is_clean());
    quality["rows_breaching"] = Value::from(o.rows_breaching);
    quality["first_breach"] = o.first_breach.as_deref().map_or(Value::Null, Value::from);
    let per_snapshot: Vec<Value> = o
        .snapshots
        .iter()
        .map(|s| {
            json!({
                "snapshot_id": s.snapshot_id.to_string(),
                "committed_at": instant_ms(s.timestamp_ms),
                "operation": s.operation,
                "added_records": s.added_records,
                "deleted_records": s.deleted_records,
                "added_data_files": s.added_data_files,
                "read": s.read,
            })
        })
        .collect();
    let freshness = o.event_time.as_ref().map(|column| {
        json!({
            "column": column,
            "newest": o.newest_event_us.map_or(Value::Null, instant_us),
            "age_seconds": o
                .newest_event_us
                .map(|n| (now_us.saturating_sub(n)) as f64 / 1e6),
        })
    });
    json!({
        "summary_version": SUMMARY_VERSION,
        "command": "check",
        "ok": o.rows_breaching == 0,
        "breach": o.rows_breaching > 0,
        "table": a.table,
        "catalog": a.catalog,
        "warehouse": a.warehouse,
        "snapshot_id": o.snapshot_id.map(|id| id.to_string()),
        "since": o.since.map(|id| id.to_string()),
        "committed_at": o.committed_at_ms.map_or(Value::Null, instant_ms),
        "rows": { "read": o.rows_read, "equality_deleted": o.rows_equality_deleted },
        "files": {
            "read": o.files_read,
            "rewritten": o.files_rewritten,
            "reread": o.files_reread,
            "equality_deletes": o.equality_delete_files,
        },
        "volume": {
            "snapshots": o.snapshots.len(),
            "rows_added": o.snapshots.iter().filter_map(|s| s.added_records).sum::<u64>(),
            "per_snapshot": per_snapshot,
        },
        "freshness": freshness,
        "quality": quality,
    })
}

/// How long ago, said briefly.
fn ago(seconds: f64) -> String {
    let s = seconds.max(0.0);
    if s < 120.0 {
        format!("{s:.0}s ago")
    } else if s < 7_200.0 {
        format!("{:.0}m ago", s / 60.0)
    } else if s < 172_800.0 {
        format!("{:.1}h ago", s / 3_600.0)
    } else {
        format!("{:.1}d ago", s / 86_400.0)
    }
}

/// Snapshots the text report lists one by one; the JSON summary has them all.
const SNAPSHOTS_SHOWN: usize = 10;

/// A data file's path as the text report shows it: under the table's location, from there.
fn short<'a>(o: &CheckOutcome, path: &'a str) -> &'a str {
    o.location
        .as_deref()
        .map(|l| l.trim_end_matches('/'))
        .filter(|l| !l.is_empty())
        .and_then(|l| path.strip_prefix(l))
        .and_then(|rest| rest.strip_prefix('/'))
        .unwrap_or(path)
}

fn print_check(table: &str, o: &CheckOutcome, now_us: i64) {
    let Some(id) = o.snapshot_id else {
        println!("{table} has no snapshot yet: nothing to check");
        return;
    };
    println!(
        "checked {table} at snapshot {id}{}: {} row(s) in {} data file(s) from {} snapshot(s)",
        o.since.map(|s| format!(" since {s}")).unwrap_or_default(),
        o.rows_read,
        o.files_read,
        o.snapshots.iter().filter(|s| s.read).count(),
    );
    if o.equality_delete_files > 0 {
        println!(
            "  {} equality-delete file(s) read: {} row(s) they delete were skipped",
            o.equality_delete_files, o.rows_equality_deleted
        );
    }
    if o.files_rewritten > 0 {
        println!(
            "  {} file(s) a compaction rewrote from older rows were not read again",
            o.files_rewritten
        );
    }
    if o.files_reread > 0 {
        println!(
            "  {} file(s) a compaction wrote were read whole: it rewrote rows added since with \
             older ones, which are read again",
            o.files_reread
        );
    }
    let q = &o.quality;
    if !q.rules.is_empty() {
        println!(
            "quality: {} row(s) checked against {} rule(s): {}",
            q.rows_checked,
            q.rules.len(),
            if q.is_clean() {
                "all held".to_string()
            } else {
                format!(
                    "{} broke a rule, {} a quarantine or error rule",
                    q.rows_failed, o.rows_breaching
                )
            }
        );
        for rule in q.rules.iter().filter(|r| r.failed > 0 || r.truncated) {
            let first = rule
                .first_failure
                .as_ref()
                .map(|f| match (&f.file, f.position) {
                    (Some(file), Some(p)) => {
                        format!("; first in {} at {p}: {}", short(o, file), f.value)
                    }
                    _ => format!("; first at row {}: {}", f.record, f.value),
                })
                .unwrap_or_default();
            let policy = match rule.policy {
                QualityPolicy::Warn => "warn",
                QualityPolicy::Quarantine => "quarantine",
                QualityPolicy::Error => "error",
            };
            let truncated = if rule.truncated {
                format!(
                    "; checked the first {} key(s) only",
                    shapeshift_core::MAX_UNIQUE_KEYS
                )
            } else {
                String::new()
            };
            println!(
                "  {}: {} of {} failed ({policy}){first}{truncated}",
                rule.name, rule.failed, rule.checked
            );
        }
    }
    let added: u64 = o.snapshots.iter().filter_map(|s| s.added_records).sum();
    println!(
        "volume: {} snapshot(s), {added} row(s) added",
        o.snapshots.len()
    );
    let skip = o.snapshots.len().saturating_sub(SNAPSHOTS_SHOWN);
    if skip > 0 {
        println!("  … {skip} older snapshot(s) (--summary-json lists them all)");
    }
    for s in &o.snapshots[skip..] {
        println!(
            "  {} {} {}{} at {}",
            s.snapshot_id,
            s.operation.as_deref().unwrap_or("?"),
            s.added_records
                .map(|n| format!("+{n}"))
                .unwrap_or_else(|| "+?".into()),
            s.deleted_records
                .filter(|&n| n > 0)
                .map(|n| format!(" -{n}"))
                .unwrap_or_default(),
            instant_ms(s.timestamp_ms).as_str().unwrap_or("?"),
        );
    }
    if let Some(column) = &o.event_time {
        match o.newest_event_us {
            Some(n) => println!(
                "freshness: the newest `{column}` read is {} ({})",
                instant_us(n).as_str().unwrap_or("?"),
                ago((now_us.saturating_sub(n)) as f64 / 1e6)
            ),
            None => println!("freshness: no `{column}` in the rows read"),
        }
    }
    if let Some(at) = o.committed_at_ms {
        println!(
            "last commit: {} ({})",
            instant_ms(at).as_str().unwrap_or("?"),
            ago((now_us / 1_000 - at) as f64 / 1e3)
        );
    }
    println!("next: --since {id}");
}

/// The table as a metric label names it: a URL without its user, password, query or
/// fragment (a credential is never a label), a path or catalog name as given.
pub(crate) fn table_label(table: &str) -> String {
    let Some((scheme, rest)) = table.split_once("://") else {
        return table.to_string();
    };
    let rest = rest.split(['?', '#']).next().unwrap_or_default();
    let (authority, path) = match rest.find('/') {
        Some(i) => rest.split_at(i),
        None => (rest, ""),
    };
    let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    format!("{scheme}://{host}{path}")
}

#[cfg(test)]
mod tests {
    use super::table_label;

    #[test]
    fn a_table_label_leaves_out_what_a_url_carries_beside_the_table() {
        for (given, label) in [
            ("/data/orders", "/data/orders"),
            ("lake.orders", "lake.orders"),
            ("s3://bucket/lake/orders", "s3://bucket/lake/orders"),
            (
                "s3://key:secret@bucket/lake/orders?x=1#f",
                "s3://bucket/lake/orders",
            ),
            ("file:///tmp/t", "file:///tmp/t"),
            ("az://user@acct", "az://acct"),
        ] {
            assert_eq!(table_label(given), label, "{given}");
        }
    }
}
