//! `shapeshift job`: a streaming job's health in one look, whichever cluster runs it. For a
//! Flink job, from its JobManager's REST API: its state, its checkpoints (how many completed and
//! failed, how old the latest is), its restarts, the backpressure on each operator and the
//! records each has read and written. It changes nothing on the cluster. It exits 1 when the
//! job is not running (or is not there), or its latest checkpoint is older than
//! `--max-checkpoint-age`; 2 when it could not look. A Spark Structured Streaming query is read
//! from its checkpoint instead ([`crate::spark_job`]).
//!
//! The job and how to reach it come from a file's `job:` block (`job: {flink: {url, job,
//! auth}}`, or `job: {spark: {checkpoint, kafka}}`), a credential read from the variable the
//! block names, as a source's is.

use std::path::PathBuf;

use anyhow::{bail, Context, Result};
use clap::Parser;
use serde_json::{json, Value};

#[derive(Parser)]
pub(crate) struct JobArgs {
    /// The job and how to reach it: a file whose `job:` block names them (`job: {flink: {url:
    /// …, job: …}}`, or `job: {spark: {checkpoint: …}}`).
    #[arg(long)]
    pub spec: PathBuf,
    /// Exit 1 when the job's latest completed checkpoint is older than this (`10m`), or it has
    /// none: for a Spark query, its latest committed batch, unless its Kafka sources hold
    /// nothing it has not read (an idle query commits none). Without it, checkpoints are
    /// reported and never fail the look.
    #[arg(long, value_name = "DURATION")]
    pub max_checkpoint_age: Option<String>,
    /// Send the API's credential over plain http to another machine (a Spark query's Kafka
    /// cluster's, over a connection without TLS).
    #[arg(long)]
    pub insecure_source: bool,
    /// The only hosts a request may go to (`host` or `host:port`, comma-separated): a Flink
    /// JobManager, or a Spark query's Kafka brokers. Unset: no limit.
    #[arg(long, value_name = "HOSTS", value_delimiter = ',')]
    pub source_hosts: Vec<String>,
    /// Print one JSON summary to stdout instead of the text report (`summary_version: 1`). A job
    /// that fails the look is in it (`ok: false`, exit 1); a look that could not be made prints
    /// a JSON error instead, and exits 2.
    #[arg(long)]
    pub summary_json: bool,
}

/// The job failed the look (not running, or a checkpoint past `--max-checkpoint-age`); its
/// report is printed, and there is no error to add to it.
#[derive(Debug)]
pub(crate) struct Unhealthy(pub String);

impl std::fmt::Display for Unhealthy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Unhealthy {}

/// The file's `job:` block: one job, of one kind, checked.
fn job_spec(path: &std::path::Path) -> Result<shapeshift_core::JobSpec> {
    #[derive(serde::Deserialize)]
    struct File {
        job: Option<shapeshift_core::JobSpec>,
    }
    let text =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let file: File =
        serde_yaml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
    let Some(job) = file.job else {
        bail!(
            "{} has no `job`: `job.flink` (a Flink job and its JobManager's REST API) or \
             `job.spark` (a Spark Structured Streaming query's checkpoint)",
            path.display()
        );
    };
    job.validate()?;
    Ok(job)
}

pub(crate) fn cmd_job(a: JobArgs) -> Result<()> {
    let spec = job_spec(&a.spec)?;
    let max_age = max_age_s(&a)?;
    match (spec.spark, spec.flink) {
        (Some(s), _) => crate::spark_job::cmd_spark(&a, &s, max_age),
        (None, Some(f)) => cmd_flink(a, f, max_age),
        (None, None) => bail!("`job` names no job"),
    }
}

/// The `--max-checkpoint-age` bound, in seconds.
fn max_age_s(a: &JobArgs) -> Result<Option<f64>> {
    a.max_checkpoint_age
        .as_deref()
        .map(|d| match shapeshift_core::duration_ms(d) {
            Ok(ms) if ms >= 1000 => Ok(ms as f64 / 1000.0),
            Ok(_) => Err(anyhow::anyhow!(
                "--max-checkpoint-age is at least 1s (leave it out to not bound the age)"
            )),
            Err(e) => Err(anyhow::anyhow!("--max-checkpoint-age: {e}")),
        })
        .transpose()
}

#[cfg(feature = "http")]
fn cmd_flink(a: JobArgs, spec: shapeshift_core::FlinkJobSpec, max_age: Option<f64>) -> Result<()> {
    if a.insecure_source {
        eprintln!("warning: --insecure-source: the API's credential may go unencrypted");
    }
    let client = shapeshift_source_http::JsonClient::new(
        &spec.http(),
        shapeshift_source_http::HttpOptions {
            insecure: a.insecure_source,
            hosts: a.source_hosts.clone(),
            ..Default::default()
        },
    )?;
    let report = look(&client, &spec)?;
    let now_ms = now_ms();
    let doc = report_json(&client.url(), &report, max_age, now_ms);
    if a.summary_json {
        println!("{doc}");
    } else {
        print_report(&doc);
    }
    if doc["ok"] == false {
        let why = doc["unhealthy"]
            .as_array()
            .map(|w| {
                w.iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join("; ")
            })
            .unwrap_or_default();
        if !a.summary_json {
            eprintln!("job: {why}");
        }
        return Err(Unhealthy(why).into());
    }
    Ok(())
}

#[cfg(not(feature = "http"))]
fn cmd_flink(_: JobArgs, spec: shapeshift_core::FlinkJobSpec, _: Option<f64>) -> Result<()> {
    bail!(
        "reading job `{}` from its JobManager needs a build with `--features http` (kept out of \
         the default binary so it links no HTTP client)",
        spec.job
    )
}

#[cfg(feature = "http")]
fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// What one look read: the job (`None`: no job of that id or name), its details, its
/// checkpoints (`None`: checkpointing is not enabled), its restarts, each operator's
/// backpressure level by its id (`(id, name, level)`: names repeat in a job, ids do not), and
/// what it could not read of the rest.
#[cfg_attr(not(feature = "http"), allow(dead_code))]
pub(crate) struct Look {
    pub job: Option<Value>,
    pub detail: Value,
    pub checkpoints: Option<Value>,
    pub restarts: Option<u64>,
    pub backpressure: Vec<(String, String, Option<String>)>,
    /// When the checkpoints were read (ms since the epoch; 0 before): their age is as of then,
    /// not of after the operators were asked.
    pub read_ms: i64,
    /// What was asked and could not be read (the restarts, an operator's backpressure): the
    /// job's state and checkpoints are the look, and these do not end it.
    pub unread: Vec<String>,
}

/// How long a look spends asking operators' backpressure, whatever each request's timeout: a
/// slow JobManager never holds a look past its lease for it.
#[cfg_attr(not(feature = "http"), allow(dead_code))]
const BACKPRESSURE_BUDGET: std::time::Duration = std::time::Duration::from_secs(30);

/// How far ahead of this host's clock a checkpoint's time may be before the look says so.
const CLOCK_AHEAD_MS: i64 = 5_000;

/// The most operators whose backpressure one look asks for, each a request: a job of hundreds
/// would otherwise hold its look past its lease. The rest are said in `unread`.
#[cfg_attr(not(feature = "http"), allow(dead_code))]
const MAX_BACKPRESSURE_PROBES: usize = 50;

/// The job `spec.job` names among the overview's: the one of that id; by name, the one
/// running, or else the one of that name that started last.
#[cfg_attr(not(feature = "http"), allow(dead_code))]
pub(crate) fn pick<'a>(jobs: &'a [Value], wanted: &str) -> Option<&'a Value> {
    if shapeshift_core::is_flink_job_id(wanted) {
        return jobs.iter().find(|j| {
            j["jid"]
                .as_str()
                .is_some_and(|id| id.eq_ignore_ascii_case(wanted))
        });
    }
    let named: Vec<&Value> = jobs.iter().filter(|j| j["name"] == wanted).collect();
    named
        .iter()
        .find(|j| j["state"] == "RUNNING")
        .or_else(|| {
            named
                .iter()
                .max_by_key(|j| j["start-time"].as_i64().unwrap_or(0))
        })
        .copied()
}

/// Read the job through the API: the overview, the job, its checkpoints, its restarts, and,
/// while it runs, each operator's backpressure.
#[cfg(feature = "http")]
fn look(
    c: &shapeshift_source_http::JsonClient,
    spec: &shapeshift_core::FlinkJobSpec,
) -> Result<Look> {
    let overview = c.get("jobs/overview")?.ok_or_else(|| {
        anyhow::anyhow!(
            "{} has no `jobs/overview`: is it a Flink JobManager's REST API?",
            c.url()
        )
    })?;
    // A 200 with no `jobs` list (a gateway or a proxy answering for it) is no JobManager's: the
    // look could not be made, which is not a job that is not there.
    let jobs = overview["jobs"].as_array().cloned().ok_or_else(|| {
        anyhow::anyhow!(
            "{} answered `jobs/overview` without a `jobs` list: is it a Flink JobManager's REST API?",
            c.url()
        )
    })?;
    let Some(job) = pick(&jobs, &spec.job).cloned() else {
        return Ok(Look {
            job: None,
            detail: Value::Null,
            checkpoints: None,
            restarts: None,
            backpressure: Vec::new(),
            read_ms: 0,
            unread: Vec::new(),
        });
    };
    let id = job["jid"].as_str().unwrap_or_default().to_string();
    // An id the cluster gave is hex; anything else is not sent in a path.
    if !shapeshift_core::is_flink_job_id(&id) {
        bail!(
            "{} listed a job whose id `{id}` is not a Flink job id",
            c.url()
        );
    }
    let Some(detail) = c.get(&format!("jobs/{id}"))? else {
        // Listed, then gone before its details were read (cancelled and purged between the two):
        // not there, rather than a running job with nothing in it.
        return Ok(Look {
            job: None,
            detail: Value::Null,
            checkpoints: None,
            restarts: None,
            backpressure: Vec::new(),
            read_ms: 0,
            unread: vec![format!(
                "job {id}: listed by jobs/overview, then not found by jobs/{id}"
            )],
        });
    };
    let checkpoints = c.get(&format!("jobs/{id}/checkpoints"))?;
    let read_ms = now_ms();
    // The job's state and checkpoints are what the look is for: an answer about the rest that
    // fails (a 5xx, an operator that just changed state) is said in `unread`, never an end.
    let mut unread = Vec::new();
    let mut best = |what: String, got: shapeshift_core::Result<Option<Value>>| match got {
        Ok(v) => v,
        Err(e) => {
            unread.push(format!("{what}: {e}"));
            None
        }
    };
    let restarts = best(
        "restarts".into(),
        c.get(&format!("jobs/{id}/metrics?get=numRestarts")),
    )
    .and_then(|m| {
        m.as_array()?.iter().find(|x| x["id"] == "numRestarts")?["value"]
            .as_str()?
            .parse::<u64>()
            .ok()
    });
    let mut backpressure = Vec::new();
    // Operators whose answer held no level: said once the requests are done.
    let mut levelless: Vec<String> = Vec::new();
    let started = std::time::Instant::now();
    if job["state"] == "RUNNING" {
        let vertices: Vec<&Value> = detail["vertices"]
            .as_array()
            .into_iter()
            .flatten()
            .collect();
        if vertices.len() > MAX_BACKPRESSURE_PROBES {
            best(
                "backpressure".into(),
                Err(shapeshift_core::ShapeError::Source(format!(
                    "{} operator(s) past the first {MAX_BACKPRESSURE_PROBES} not read: a look asks \
                     each operator once",
                    vertices.len() - MAX_BACKPRESSURE_PROBES
                ))),
            );
        }
        for v in vertices.into_iter().take(MAX_BACKPRESSURE_PROBES) {
            let (Some(vid), name) = (v["id"].as_str(), v["name"].as_str().unwrap_or("?")) else {
                continue;
            };
            if vid.is_empty() || !vid.bytes().all(|b| b.is_ascii_hexdigit()) {
                continue;
            }
            // However slow the API, the look keeps to a budget for these: past it, the rest are
            // said, not asked.
            if started.elapsed() > BACKPRESSURE_BUDGET {
                best(
                    "backpressure".into(),
                    Err(shapeshift_core::ShapeError::Source(format!(
                        "the rest not read: the look's {}s for backpressure ran out",
                        BACKPRESSURE_BUDGET.as_secs()
                    ))),
                );
                break;
            }
            let level = best(
                format!("the backpressure of {name}"),
                c.get(&format!("jobs/{id}/vertices/{vid}/backpressure")),
            )
            .map(|b| b["backpressure-level"].as_str().map(str::to_string));
            // An answer with no level (an older Flink's first sample says `deprecated`) is said,
            // so a null level is never taken for one not asked.
            let level = match level {
                Some(Some(l)) => Some(l),
                Some(None) => {
                    levelless.push(name.to_string());
                    None
                }
                None => None,
            };
            backpressure.push((vid.to_string(), name.to_string(), level));
        }
    }
    for name in levelless {
        unread.push(format!(
            "the backpressure of {name}: no level in the answer"
        ));
    }
    Ok(Look {
        job: Some(job),
        detail,
        checkpoints,
        restarts,
        backpressure,
        read_ms,
        unread,
    })
}

/// Milliseconds since the epoch as an RFC 3339 instant.
#[cfg_attr(not(feature = "http"), allow(dead_code))]
fn instant_ms(ms: i64) -> Value {
    chrono::DateTime::from_timestamp_millis(ms).map_or(Value::Null, |t| {
        Value::String(t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
    })
}

/// The look's report (`--summary-json`), and whether it fails it (`ok`, and `unhealthy`: why).
#[cfg_attr(not(feature = "http"), allow(dead_code))]
pub(crate) fn report_json(url: &str, l: &Look, max_age_s: Option<f64>, now_ms: i64) -> Value {
    let ms = |v: &Value| v.as_i64().filter(|t| *t > 0);
    let mut unhealthy: Vec<String> = Vec::new();
    let job = l.job.as_ref().map(|j| {
        json!({
            "id": j["jid"],
            "name": j["name"],
            "state": j["state"],
            "started": ms(&j["start-time"]).map_or(Value::Null, instant_ms),
            "duration_seconds": j["duration"].as_i64().map(|d| d.max(0) as f64 / 1e3),
        })
    });
    let state = job
        .as_ref()
        .and_then(|j| j["state"].as_str())
        .unwrap_or("NOT_FOUND");
    match &l.job {
        None => unhealthy.push("no job of that id or name on the cluster".into()),
        Some(_) if state != "RUNNING" => unhealthy.push(format!("the job is {state}, not RUNNING")),
        Some(_) => {}
    }
    let mut unread = l.unread.clone();
    // A checkpoint's age as of when the checkpoints were read.
    let now_ms = if l.read_ms > 0 { l.read_ms } else { now_ms };
    let checkpoints = l.checkpoints.as_ref().map(|c| {
        let latest = &c["latest"]["completed"];
        let at = ms(&latest["latest_ack_timestamp"]).or_else(|| ms(&latest["trigger_timestamp"]));
        let failed = &c["latest"]["failed"];
        json!({
            "completed": c["counts"]["completed"],
            "failed": c["counts"]["failed"],
            "in_progress": c["counts"]["in_progress"],
            "restored": c["counts"]["restored"],
            "latest": at.map(|t| {
                // More than a few seconds ahead: the JobManager's clock is, and the age is not
                // to be trusted. Said, never read as a fresh checkpoint without a word.
                let ahead = (t > now_ms + CLOCK_AHEAD_MS).then(|| (t - now_ms) as f64 / 1e3);
                if let Some(a) = ahead {
                    unread.push(format!(
                        "the latest checkpoint's age: the JobManager's clock is {a:.0}s ahead of \
                         this host's"
                    ));
                }
                json!({
                "id": latest["id"],
                "at": instant_ms(t),
                "age_seconds": now_ms.saturating_sub(t).max(0) as f64 / 1e3,
                // Set when its age cannot be told: a stalled job would read as fresh for as long.
                "clock_ahead_seconds": ahead,
                "duration_ms": latest["end_to_end_duration"],
                "size_bytes": latest["state_size"].as_u64().or(latest["checkpointed_size"].as_u64()),
                })
            }),
            "latest_failed": ms(&failed["failure_timestamp"]).map(|t| json!({
                "id": failed["id"],
                "at": instant_ms(t),
                "message": failed["failure_message"],
            })),
        })
    });
    if let (Some(max), true) = (max_age_s, l.job.is_some() && state == "RUNNING") {
        let ahead = checkpoints
            .as_ref()
            .and_then(|c| c["latest"]["clock_ahead_seconds"].as_f64());
        match checkpoints.as_ref().and_then(|c| c["latest"]["age_seconds"].as_f64()) {
            // The age reads 0 but cannot be trusted: a bound on it is not passed by default.
            Some(_) if ahead.is_some() => unhealthy.push(format!(
                "the JobManager's clock is {:.0}s ahead of this host's, so whether its latest \
                 checkpoint is within --max-checkpoint-age cannot be told",
                ahead.unwrap_or(0.0)
            )),
            Some(age) if age > max => unhealthy.push(format!(
                "its latest checkpoint completed {age:.0}s ago, past --max-checkpoint-age {max:.0}s"
            )),
            Some(_) => {}
            None => unhealthy.push(if checkpoints.is_none() {
                "checkpointing is not enabled for the job, so no checkpoint is within --max-checkpoint-age".to_string()
            } else {
                "the job has completed no checkpoint yet".to_string()
            }),
        }
    }
    let levels: std::collections::BTreeMap<&str, &str> = l
        .backpressure
        .iter()
        .filter_map(|(id, _, lv)| Some((id.as_str(), lv.as_deref()?)))
        .collect();
    let vertices: Vec<Value> = l.detail["vertices"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|v| {
            json!({
                "id": v["id"],
                "name": v["name"],
                "status": v["status"],
                "parallelism": v["parallelism"],
                "records_in": v["metrics"]["read-records"],
                "records_out": v["metrics"]["write-records"],
                "backpressure": v["id"].as_str().and_then(|id| levels.get(id).copied()),
            })
        })
        .collect();
    let on = |level: &str| -> Vec<&str> {
        l.backpressure
            .iter()
            .filter(|(_, _, lv)| lv.as_deref() == Some(level))
            .map(|(_, n, _)| n.as_str())
            .collect()
    };
    json!({
        "summary_version": crate::SUMMARY_VERSION,
        "command": "job",
        "ok": unhealthy.is_empty(),
        "unhealthy": unhealthy,
        "engine": "flink",
        "url": url,
        "found": l.job.is_some(),
        "job": job,
        "state": state,
        "checkpoints": checkpoints,
        "checkpointing": l.checkpoints.is_some(),
        "restarts": l.restarts,
        "backpressure": { "high": on("high"), "low": on("low") },
        "vertices": vertices,
        "unread": unread,
        "max_checkpoint_age_seconds": max_age_s,
        "at": instant_ms(now_ms),
    })
}

#[cfg_attr(not(feature = "http"), allow(dead_code))]
fn print_report(doc: &Value) {
    let name = doc["job"]["name"].as_str().unwrap_or("?");
    if doc["found"] == false {
        println!(
            "{}: no job of that id or name",
            doc["url"].as_str().unwrap_or("?")
        );
        for u in doc["unread"].as_array().into_iter().flatten() {
            println!("  not read: {}", u.as_str().unwrap_or("?"));
        }
        return;
    }
    println!(
        "{name} ({}) on {}: {}{}",
        doc["job"]["id"].as_str().unwrap_or("?"),
        doc["url"].as_str().unwrap_or("?"),
        doc["state"].as_str().unwrap_or("?"),
        doc["restarts"]
            .as_u64()
            .map(|r| format!("; {r} restart(s)"))
            .unwrap_or_default()
    );
    match doc["checkpoints"].as_object() {
        None => println!("  checkpoints: not enabled"),
        Some(c) => println!(
            "  checkpoints: {} completed, {} failed{}",
            c["completed"],
            c["failed"],
            c["latest"]["age_seconds"]
                .as_f64()
                .map(|a| format!("; the latest {a:.0}s ago"))
                .unwrap_or_else(|| "; none completed yet".into())
        ),
    }
    for level in ["high", "low"] {
        let names: Vec<&str> = doc["backpressure"][level]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        if !names.is_empty() {
            println!("  backpressure {level} on: {}", names.join(", "));
        }
    }
    let vertices = doc["vertices"].as_array().cloned().unwrap_or_default();
    for v in vertices.iter().take(OPERATORS_SHOWN) {
        println!(
            "  {}: {} in, {} out{}",
            v["name"].as_str().unwrap_or("?"),
            v["records_in"],
            v["records_out"],
            v["backpressure"]
                .as_str()
                .map(|b| format!("; backpressure {b}"))
                .unwrap_or_default()
        );
    }
    if vertices.len() > OPERATORS_SHOWN {
        println!(
            "  … and {} more operator(s) (--summary-json lists them all)",
            vertices.len() - OPERATORS_SHOWN
        );
    }
    for u in doc["unread"].as_array().into_iter().flatten() {
        println!("  not read: {}", u.as_str().unwrap_or("?"));
    }
}

/// Operators the text report lists one by one; the JSON summary has them all.
#[cfg_attr(not(feature = "http"), allow(dead_code))]
const OPERATORS_SHOWN: usize = 10;

#[cfg(test)]
mod tests {
    use super::*;

    fn job(id: &str, name: &str, state: &str, start: i64) -> Value {
        json!({ "jid": id, "name": name, "state": state, "start-time": start, "duration": 1000 })
    }

    #[test]
    fn a_job_is_picked_by_id_or_by_name_the_running_one_first() {
        let a = "a".repeat(32);
        let b = "b".repeat(32);
        let c = "c".repeat(32);
        let jobs = [
            job(&a, "orders", "FAILED", 100),
            job(&b, "orders", "RUNNING", 50),
            job(&c, "orders", "CANCELED", 300),
        ];
        assert_eq!(pick(&jobs, "orders").unwrap()["jid"], b);
        assert_eq!(pick(&jobs, &a.to_uppercase()).unwrap()["jid"], a);
        // None running: the one that started last.
        assert_eq!(pick(&jobs[..1], "orders").unwrap()["jid"], a);
        assert_eq!(
            pick(&[jobs[0].clone(), jobs[2].clone()], "orders").unwrap()["jid"],
            c
        );
        assert!(pick(&jobs, "payments").is_none());
        assert!(pick(&jobs, &"d".repeat(32)).is_none());
    }

    #[test]
    fn a_look_fails_a_job_not_running_or_a_checkpoint_too_old() {
        let now = 1_000_000_000i64;
        let running = Look {
            job: Some(job(&"a".repeat(32), "orders", "RUNNING", now - 60_000)),
            detail: json!({ "vertices": [
                { "id": "v1", "name": "Source: orders", "status": "RUNNING", "parallelism": 2,
                  "metrics": { "read-records": 0, "write-records": 900 } },
                { "id": "v2", "name": "Sink: lake", "status": "RUNNING", "parallelism": 2,
                  "metrics": { "read-records": 900, "write-records": 0 } },
            ] }),
            checkpoints: Some(json!({
                "counts": { "completed": 12, "failed": 1, "in_progress": 0, "restored": 0 },
                "latest": {
                    "completed": { "id": 12, "latest_ack_timestamp": now - 30_000,
                                   "end_to_end_duration": 1200, "state_size": 4096 },
                    "failed": { "id": 7, "failure_timestamp": now - 600_000,
                                "failure_message": "Checkpoint expired" },
                },
            })),
            restarts: Some(2),
            backpressure: vec![
                ("v1".into(), "Source: orders".into(), Some("high".into())),
                ("v2".into(), "Sink: lake".into(), Some("ok".into())),
            ],
            read_ms: 0,
            unread: Vec::new(),
        };
        let r = report_json("https://jm:8081", &running, Some(60.0), now);
        assert_eq!(r["ok"], true, "{r}");
        assert_eq!(r["state"], "RUNNING");
        assert_eq!(r["checkpoints"]["latest"]["age_seconds"], 30.0);
        assert_eq!(
            r["checkpoints"]["latest_failed"]["message"],
            "Checkpoint expired"
        );
        assert_eq!(r["backpressure"]["high"], json!(["Source: orders"]));
        assert_eq!(r["vertices"][1]["records_in"], 900);
        assert_eq!(r["restarts"], 2);
        // Operators of one name keep their own levels: joined by id.
        let twins = Look {
            job: running.job.clone(),
            detail: json!({ "vertices": [
                { "id": "v1", "name": "Map" }, { "id": "v2", "name": "Map" } ] }),
            checkpoints: None,
            restarts: None,
            backpressure: vec![
                ("v1".into(), "Map".into(), Some("high".into())),
                ("v2".into(), "Map".into(), Some("ok".into())),
            ],
            read_ms: 0,
            unread: vec!["the backpressure of Sink: lake: refused".into()],
        };
        let t = report_json("https://jm:8081", &twins, None, now);
        assert_eq!(
            (
                t["vertices"][0]["backpressure"].as_str(),
                t["vertices"][1]["backpressure"].as_str()
            ),
            (Some("high"), Some("ok")),
            "{t}"
        );
        assert_eq!(t["backpressure"]["high"], json!(["Map"]));
        assert_eq!(t["unread"][0], "the backpressure of Sink: lake: refused");
        // A checkpoint time a minute ahead of this host's clock: its age reads 0, and says why;
        // under a bound, the look fails, as its age cannot be told.
        let ahead = report_json("u", &running, Some(10.0), now - 90_000);
        assert!(
            ahead["unread"][0].as_str().unwrap().contains("60s ahead"),
            "{ahead}"
        );
        assert_eq!(ahead["checkpoints"]["latest"]["clock_ahead_seconds"], 60.0);
        assert_eq!(ahead["ok"], false, "{ahead}");
        assert!(
            ahead["unhealthy"][0]
                .as_str()
                .unwrap()
                .contains("cannot be told"),
            "{ahead}"
        );
        assert_eq!(report_json("u", &running, None, now - 90_000)["ok"], true);
        // Older than the bound: it fails, saying why.
        let r = report_json("https://jm:8081", &running, Some(10.0), now);
        assert_eq!(r["ok"], false);
        assert!(
            r["unhealthy"][0].as_str().unwrap().contains("30s ago"),
            "{r}"
        );
        // Not running: it fails whatever the bound.
        let failed = Look {
            job: Some(job(&"a".repeat(32), "orders", "FAILED", now)),
            backpressure: Vec::new(),
            ..running
        };
        let r = report_json("https://jm:8081", &failed, None, now);
        assert_eq!(
            (r["ok"].as_bool(), r["state"].as_str()),
            (Some(false), Some("FAILED"))
        );
        // Not there at all.
        let gone = Look {
            job: None,
            detail: Value::Null,
            checkpoints: None,
            restarts: None,
            backpressure: Vec::new(),
            read_ms: 0,
            unread: Vec::new(),
        };
        let r = report_json("https://jm:8081", &gone, None, now);
        assert_eq!(
            (r["found"].as_bool(), r["state"].as_str()),
            (Some(false), Some("NOT_FOUND"))
        );
        // Running with checkpointing off, under a bound: no checkpoint is within it.
        let unchecked = Look {
            job: Some(job(&"a".repeat(32), "orders", "RUNNING", now)),
            detail: Value::Null,
            checkpoints: None,
            restarts: None,
            backpressure: Vec::new(),
            read_ms: 0,
            unread: Vec::new(),
        };
        let r = report_json("https://jm:8081", &unchecked, Some(60.0), now);
        assert_eq!(r["ok"], false);
        assert!(
            r["unhealthy"][0].as_str().unwrap().contains("not enabled"),
            "{r}"
        );
        assert_eq!(report_json("u", &unchecked, None, now)["ok"], true);
    }
}
