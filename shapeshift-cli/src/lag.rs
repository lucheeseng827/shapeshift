//! `shapeshift lag`: how far a consumer group is behind on a Kafka topic, whichever engine
//! reads it (a Flink or Spark job, Kafka Connect, any consumer). Per partition, the high
//! watermark against the offset the group committed, and the time of the oldest record it has
//! yet to read. It joins no group and commits nothing, so the group's consumers are not
//! disturbed. It exits 1 when the group is past `--max-lag` (2 when it could not look).
//!
//! The topic and how to reach it come from a dataset spec's `source.kafka`, as a stream's do:
//! its brokers, TLS and SASL (the password from the variable the spec names).

use std::path::PathBuf;

use anyhow::{bail, Context, Result};
use clap::Parser;

#[cfg(feature = "kafka")]
use crate::SUMMARY_VERSION;

#[derive(Parser)]
pub(crate) struct LagArgs {
    /// The topic and how to reach it: a dataset spec whose `source.kafka` names them (a
    /// stream's spec serves), or a file of just `source: {kafka: …}`.
    #[arg(long)]
    pub spec: PathBuf,
    /// The consumer group whose lag is read.
    #[arg(long)]
    pub group: String,
    /// Exit 1 when the group is more than this many offsets behind, in all partitions
    /// together, or has committed no offset in any of them (its lag cannot be told: a name
    /// misspelled, or offsets expired). Without it, a lag is reported and never fails.
    #[arg(long, value_name = "OFFSETS")]
    pub max_lag: Option<u64>,
    /// Insecure mode: SASL credentials over a connection without TLS. Without it, a spec with
    /// `sasl` and no `tls` is refused.
    #[arg(long)]
    pub insecure_source: bool,
    /// The only hosts the client may connect to (`host` or `host:port`, comma-separated): the
    /// bootstrap brokers and every broker and coordinator the cluster names. Unset: no limit.
    #[arg(long, value_name = "HOSTS", value_delimiter = ',')]
    pub source_hosts: Vec<String>,
    /// Print one JSON summary to stdout instead of the text report (`summary_version: 1`). A
    /// lag past `--max-lag` is in it (`ok: false`, exit 1); a look that could not be made
    /// prints a JSON error instead, and exits 2.
    #[arg(long)]
    pub summary_json: bool,
}

/// The group is past `--max-lag`; its report is printed, and there is no error to add to it.
#[derive(Debug)]
pub(crate) struct Over;

impl std::fmt::Display for Over {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the consumer group is past --max-lag")
    }
}

impl std::error::Error for Over {}

/// The spec's `source.kafka`.
fn kafka_spec(path: &std::path::Path) -> Result<shapeshift_core::KafkaSourceSpec> {
    #[derive(serde::Deserialize)]
    struct File {
        #[serde(default)]
        source: Source,
    }
    #[derive(Default, serde::Deserialize)]
    struct Source {
        kafka: Option<shapeshift_core::KafkaSourceSpec>,
    }
    let text =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let file: File =
        serde_yaml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
    match file.source.kafka {
        Some(k) => Ok(k),
        None => bail!(
            "{} has no `source.kafka`: the topic and the brokers whose group lag is read",
            path.display()
        ),
    }
}

#[cfg(feature = "kafka")]
pub(crate) fn cmd_lag(a: LagArgs) -> Result<()> {
    let spec = kafka_spec(&a.spec)?;
    if a.insecure_source {
        eprintln!("warning: --insecure-source: the cluster's credentials may go unencrypted");
    }
    let lag = shapeshift_source_kafka::group_lag(
        &spec,
        shapeshift_source_kafka::KafkaOptions {
            hosts: a.source_hosts.clone(),
            insecure: a.insecure_source,
            ordered_by_offset: false,
        },
        &a.group,
    )?;
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    // A group with no offset anywhere has no lag to compare: under a bound, it fails.
    let over = a.max_lag.is_some_and(|m| lag.lag > m || lag.no_offsets());
    if a.summary_json {
        println!("{}", lag_json(&a, &spec.topic, &lag, now_ms, over));
    } else {
        print_lag(&a, &spec.topic, &lag, now_ms);
    }
    if over {
        if !a.summary_json {
            if lag.no_offsets() {
                eprintln!("lag: the group has committed no offset on the topic");
            } else {
                eprintln!(
                    "lag: {} offset(s) behind, past --max-lag {}",
                    lag.lag,
                    a.max_lag.unwrap_or(0)
                );
            }
        }
        return Err(Over.into());
    }
    Ok(())
}

#[cfg(not(feature = "kafka"))]
pub(crate) fn cmd_lag(a: LagArgs) -> Result<()> {
    let spec = kafka_spec(&a.spec)?;
    bail!(
        "reading a consumer group's lag on {} needs a build with `--features kafka` (kept out \
         of the default binary so it links no Kafka client)",
        spec.topic
    )
}

/// Milliseconds since the epoch as an RFC 3339 instant.
#[cfg_attr(not(feature = "kafka"), allow(dead_code))]
fn instant_ms(ms: i64) -> serde_json::Value {
    chrono::DateTime::from_timestamp_millis(ms).map_or(serde_json::Value::Null, |t| {
        serde_json::Value::String(t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
    })
}

#[cfg(feature = "kafka")]
fn lag_json(
    a: &LagArgs,
    topic: &str,
    l: &shapeshift_source_kafka::GroupLag,
    now_ms: i64,
    over: bool,
) -> serde_json::Value {
    let partitions: Vec<serde_json::Value> = l
        .partitions
        .iter()
        .map(|p| {
            serde_json::json!({
                "partition": p.partition,
                "log_start": p.log_start,
                "end": p.end,
                "committed": p.committed,
                "lag": p.lag,
                "behind_retention": p.behind_retention,
            })
        })
        .collect();
    serde_json::json!({
        "summary_version": SUMMARY_VERSION,
        "command": "lag",
        "ok": !over,
        "over": over,
        "topic": topic,
        "group": a.group,
        "cluster": l.cluster,
        "max_lag": a.max_lag,
        "lag": l.lag,
        "partitions": partitions,
        "without_offset": l.without_offset(),
        "no_offsets": l.no_offsets(),
        "behind_retention": l.partitions.iter().filter(|p| p.behind_retention).map(|p| p.partition).collect::<Vec<_>>(),
        "oldest_unread": l.oldest_unread_ms.map_or(serde_json::Value::Null, instant_ms),
        "age_unknown": l.age_unknown,
        "age_seconds": l.oldest_unread_ms.map(|t| now_ms.saturating_sub(t).max(0) as f64 / 1e3),
        "at": instant_ms(now_ms),
    })
}

/// Partitions the text report lists one by one; the JSON summary has them all.
#[cfg(feature = "kafka")]
const PARTITIONS_SHOWN: usize = 10;

#[cfg(feature = "kafka")]
fn print_lag(a: &LagArgs, topic: &str, l: &shapeshift_source_kafka::GroupLag, now_ms: i64) {
    let behind: Vec<_> = l
        .partitions
        .iter()
        .filter(|p| p.lag.is_some_and(|n| n > 0))
        .collect();
    println!(
        "{topic}, group {} on cluster {}: {} offset(s) behind in {} of {} partition(s){}",
        a.group,
        l.cluster,
        l.lag,
        behind.len(),
        l.partitions.len(),
        l.oldest_unread_ms
            .map(|t| format!(
                "; the oldest unread record is {:.0}s old",
                (now_ms.saturating_sub(t).max(0)) as f64 / 1e3
            ))
            .unwrap_or_default()
    );
    for p in behind.iter().take(PARTITIONS_SHOWN) {
        println!(
            "  partition {}: {} behind (committed {}, end {}){}",
            p.partition,
            p.lag.unwrap_or(0),
            p.committed.unwrap_or(0),
            p.end,
            if p.behind_retention {
                "; records it never read are gone (retention)"
            } else {
                ""
            }
        );
    }
    if behind.len() > PARTITIONS_SHOWN {
        println!(
            "  … and {} more (--summary-json lists them all)",
            behind.len() - PARTITIONS_SHOWN
        );
    }
    let none = l.without_offset();
    if !none.is_empty() {
        println!(
            "  no committed offset in partition(s) {}: where the group starts there is its \
             reset policy's",
            none.iter()
                .map(|p| p.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    if !l.age_unknown.is_empty() {
        println!(
            "  the oldest unread record could not be read in partition(s) {}: its age is not known",
            l.age_unknown
                .iter()
                .map(|p| p.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
}
