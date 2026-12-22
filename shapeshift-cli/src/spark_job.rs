//! `shapeshift job` for a Spark Structured Streaming query: its health in one look, from its
//! checkpoint (Spark's REST API does not give a structured query's progress; its checkpoint
//! does, for any query, wherever it runs). The batches it planned and committed, when its
//! latest committed, a batch in flight and for how long, and where each source stands; for a
//! Kafka source with `job.spark.kafka`, how far behind the topic's end it is. Nothing is
//! written to the checkpoint or the cluster.
//!
//! It exits 1 when there is no query's checkpoint there, or with `--max-checkpoint-age` when
//! its latest batch committed longer ago than that (or it has committed none) and it is not
//! known to be idle: a query whose Kafka sources hold nothing it has not read commits no batch,
//! and is not behind. 2 when it could not look.

use anyhow::{bail, Context, Result};
use serde_json::{json, Value};

use shapeshift_core::{SparkJobSpec, SparkOffsets, SparkSourceOffset};

use crate::job::{JobArgs, Unhealthy};

/// The most a log file is read to: Spark's are a few KiB (the batch's metadata carries its SQL
/// conf); anything far past that is not one.
const MAX_LOG_BYTES: u64 = 4 << 20;

/// How far ahead of this host's clock a commit's time may be before the look says so.
const CLOCK_AHEAD_MS: i64 = 5_000;

/// A file of a checkpoint directory: its name and when the store last wrote it.
#[derive(Debug, Clone)]
pub(crate) struct Listed {
    pub name: String,
    /// `None` where the file system gives no time for it: unknown, never the epoch.
    pub modified_ms: Option<i64>,
}

/// Where the checkpoint is, and how its files are read: a local directory by the file system,
/// a store's URL through the object store.
pub(crate) enum Store {
    Local(std::path::PathBuf),
    #[cfg_attr(not(feature = "object_store"), allow(dead_code))]
    Object(String),
}

impl Store {
    pub(crate) fn open(checkpoint: &str) -> Result<Store> {
        // The scheme is read before trailing slashes go, so a store's root (`dbfs:/`) is still
        // one.
        let raw = checkpoint.trim();
        let c = raw.trim_end_matches('/');
        // A `file://` URL through the object store where the build has one (as any other URL),
        // else as the local directory it names; `file:/…` (one slash) is the same place.
        #[cfg(not(feature = "object_store"))]
        if let Some(path) = c.strip_prefix("file://") {
            return Ok(Store::Local(path.into()));
        }
        if let Some(path) = raw
            .strip_prefix("file:")
            .filter(|p| p.starts_with('/') && !p.starts_with("//"))
        {
            let path = path.trim_end_matches('/');
            return Ok(Store::Local(
                if path.is_empty() { "/" } else { path }.into(),
            ));
        }
        // A scheme with no `//` (Databricks' `dbfs:/…`) is no local path: said, not looked for
        // there. Only a letter-led scheme before a `/`, and never a path that is there: a
        // directory named `orders:v2` or `run-10:00/ckpt` is a path, as is a Windows drive's one
        // letter (`C:/…`).
        if let Some((scheme, rest)) = raw.split_once(':') {
            let schemelike = scheme.len() > 1
                && scheme.starts_with(|ch: char| ch.is_ascii_alphabetic())
                && scheme
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"+.-".contains(&b))
                && rest.starts_with('/')
                && !rest.starts_with("//")
                && !std::path::Path::new(c).exists();
            if schemelike {
                // The URLs this build reads, and the checkpoint as it was given.
                let urls = if cfg!(feature = "object_store") {
                    "a directory, or an s3:// (s3a://), gs://, az:// (abfss://) or file:// URL"
                } else {
                    "a directory (an object-store URL needs a build with --features object_store)"
                };
                bail!("`{raw}`: a `{scheme}:` checkpoint is not read; give {urls}");
            }
        }
        if !c.contains("://") {
            return Ok(Store::Local(c.into()));
        }
        #[cfg(feature = "object_store")]
        {
            // Spark's own spellings of S3 (`s3a://`, `s3n://`) are S3.
            if shapeshift_objstore::is_object_url(c)
                || c.starts_with("s3a://")
                || c.starts_with("s3n://")
            {
                return Ok(Store::Object(c.to_string()));
            }
        }
        #[cfg(not(feature = "object_store"))]
        bail!(
            "reading a checkpoint at `{c}` needs a build with `--features object_store` (a \
             local directory needs none)"
        );
        #[cfg(feature = "object_store")]
        bail!(
            "`{c}`: a checkpoint is a directory, or an s3:// (s3a://), gs://, az:// (abfss://) or \
             file:// URL; hdfs:// and dbfs: are not read"
        )
    }

    /// The files directly under `dir` (relative to the checkpoint), or none.
    fn list(&self, dir: &str) -> Result<Vec<Listed>> {
        match self {
            Store::Local(root) => {
                let at = root.join(dir);
                let entries = match std::fs::read_dir(&at) {
                    Ok(e) => e,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
                    Err(e) => return Err(e).with_context(|| format!("listing {}", at.display())),
                };
                let mut out = Vec::new();
                // A running query renames its temporary files into place and purges old
                // batches as it goes: a file gone between the listing and its look (or a link to
                // one gone) is passed over, never the end of the look. A commit renamed into
                // place just after the listing is missed by this look, which then reads one batch
                // behind: the next look sees it.
                let gone = |e: &std::io::Error| e.kind() == std::io::ErrorKind::NotFound;
                for e in entries {
                    let e = match e {
                        Ok(e) => e,
                        Err(e) if gone(&e) => continue,
                        Err(e) => {
                            return Err(e).with_context(|| format!("listing {}", at.display()))
                        }
                    };
                    // Through a link, as a mounted volume's files may be.
                    let meta = match std::fs::metadata(e.path()) {
                        Ok(m) => m,
                        Err(err) if gone(&err) => continue,
                        Err(err) => {
                            return Err(err)
                                .with_context(|| format!("reading {}", e.path().display()))
                        }
                    };
                    if !meta.is_file() {
                        continue;
                    }
                    let modified_ms = meta
                        .modified()
                        .ok()
                        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                        .map(|d| d.as_millis() as i64);
                    out.push(Listed {
                        name: e.file_name().to_string_lossy().into_owned(),
                        modified_ms,
                    });
                }
                Ok(out)
            }
            #[cfg(feature = "object_store")]
            Store::Object(root) => Ok(shapeshift_objstore::list_files(&format!("{root}/{dir}"))?
                .into_iter()
                .map(|f| Listed {
                    name: f.name,
                    modified_ms: Some(f.modified_ms),
                })
                .collect()),
            #[cfg(not(feature = "object_store"))]
            Store::Object(_) => unreachable!("an object URL is refused at open in this build"),
        }
    }

    /// A file's text (relative to the checkpoint), `None` when it is not there.
    fn read(&self, file: &str) -> Result<Option<String>> {
        let bytes = match self {
            Store::Local(root) => {
                use std::io::Read;
                let at = root.join(file);
                let f = match std::fs::File::open(&at) {
                    Ok(f) => f,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                    Err(e) => return Err(e).with_context(|| format!("reading {}", at.display())),
                };
                // At most one byte past the bound, however the file grows meanwhile.
                let mut bytes = Vec::new();
                f.take(MAX_LOG_BYTES + 1)
                    .read_to_end(&mut bytes)
                    .with_context(|| format!("reading {}", at.display()))?;
                if bytes.len() as u64 > MAX_LOG_BYTES {
                    bail!(
                        "{} is past {MAX_LOG_BYTES} bytes: not a Spark log file",
                        at.display()
                    );
                }
                bytes
            }
            #[cfg(feature = "object_store")]
            Store::Object(root) => {
                match shapeshift_objstore::read_file(&format!("{root}/{file}"), MAX_LOG_BYTES)? {
                    Some(b) => b,
                    None => return Ok(None),
                }
            }
            #[cfg(not(feature = "object_store"))]
            Store::Object(_) => unreachable!("an object URL is refused at open in this build"),
        };
        Ok(Some(String::from_utf8_lossy(&bytes).into_owned()))
    }
}

/// One Kafka topic of a source, against the topic's end: `(partition, next offset read, end,
/// lag, behind retention)` each, and the lag summed.
#[derive(Debug, Clone, Default)]
pub(crate) struct TopicLag {
    pub partitions: Vec<Value>,
    pub lag: u64,
    /// Partitions whose next offset is past their end (the topic recreated, or truncated): the
    /// query has lost its place there, and its lag is not known.
    pub past_end: Vec<i32>,
}

/// What one look read of the checkpoint.
#[derive(Debug, Clone, Default)]
pub(crate) struct Look {
    pub found: bool,
    pub query_id: Option<String>,
    /// The latest planned batch, and when it was planned (from its offsets).
    pub planned: Option<(u64, Option<i64>)>,
    /// The latest committed batch, and when its commit was written (the store's clock; where
    /// that is not known, when the batch was planned; `None` when neither is).
    pub committed: Option<(u64, Option<i64>)>,
    pub offsets: Option<SparkOffsets>,
    /// Commit files present (the log keeps the last 100 by default).
    pub commits_kept: usize,
    /// Each Kafka source's topics against their ends, by source index and topic; `None` for a
    /// source whose lag was not read.
    pub kafka_lag: Vec<(usize, String, Option<TopicLag>)>,
    pub unread: Vec<String>,
    pub read_ms: i64,
}

/// Read the checkpoint, and each Kafka source's lag where `spec.kafka` says how.
pub(crate) fn look(store: &Store, spec: &SparkJobSpec, a: &JobArgs) -> Result<Look> {
    let mut l = Look::default();
    let metadata = store.read("metadata")?;
    l.query_id = metadata
        .as_deref()
        .and_then(shapeshift_core::spark_query_id);
    let batches = |dir: &str| -> Result<Vec<(u64, Option<i64>)>> {
        let mut b: Vec<(u64, Option<i64>)> = store
            .list(dir)?
            .into_iter()
            .filter_map(|f| Some((shapeshift_core::spark_batch_id(&f.name)?, f.modified_ms)))
            .collect();
        b.sort_unstable();
        Ok(b)
    };
    // The commits first: a batch's offsets are written before its commit, so a batch planned and
    // committed between the two listings is in the offsets read after, never committed with no
    // offsets seen.
    let commits = batches("commits")?;
    let offsets = batches("offsets")?;
    l.found = metadata.is_some() || !offsets.is_empty();
    l.commits_kept = commits.len();
    let read_offsets = |batch: u64, unread: &mut Vec<String>| -> Result<Option<SparkOffsets>> {
        let Some(text) = store.read(&format!("offsets/{batch}"))? else {
            unread.push(format!(
                "batch {batch}'s offsets: listed, then not found (purged as the query moved on)"
            ));
            return Ok(None);
        };
        Ok(match shapeshift_core::parse_spark_offsets(&text) {
            Ok(o) => Some(o),
            Err(e) => {
                unread.push(format!("batch {batch}'s offsets: {e}"));
                None
            }
        })
    };
    if let Some(&(m, at)) = commits.last() {
        match store.read(&format!("commits/{m}"))? {
            Some(text) => {
                if let Err(e) = shapeshift_core::check_spark_commit(&text) {
                    l.unread.push(format!("batch {m}'s commit: {e}"));
                }
            }
            None => l
                .unread
                .push(format!("batch {m}'s commit: listed, then not found")),
        }
        l.offsets = read_offsets(m, &mut l.unread)?;
        let at = at.or_else(|| {
            let planned = l.offsets.as_ref().and_then(|o| o.batch_timestamp_ms);
            l.unread.push(format!(
                "batch {m}'s commit time: the store gives none{}",
                if planned.is_some() {
                    "; its planned time stands in for it (earlier, so its age reads longer)"
                } else {
                    ", nor its offsets a planned time"
                }
            ));
            planned
        });
        l.committed = Some((m, at));
    }
    let planned = offsets
        .last()
        .map(|&(n, _)| n)
        .max(l.committed.map(|(m, _)| m));
    if let Some(n) = planned {
        let at = match l.committed {
            Some((m, _)) if m == n => l.offsets.as_ref().and_then(|o| o.batch_timestamp_ms),
            _ => read_offsets(n, &mut l.unread)?.and_then(|o| o.batch_timestamp_ms),
        };
        l.planned = Some((n, at));
    }
    l.read_ms = now_ms();
    // Each Kafka source of the latest committed batch: where it reads next, against each
    // topic's end.
    let kafka: Vec<(usize, String, std::collections::BTreeMap<i32, i64>)> = l
        .offsets
        .iter()
        .flat_map(|o| o.sources.iter().enumerate())
        .filter_map(|(i, s)| match s {
            SparkSourceOffset::Kafka(t) => Some((i, t)),
            _ => None,
        })
        .flat_map(|(i, topics)| topics.iter().map(move |(t, p)| (i, t.clone(), p.clone())))
        .collect();
    for (i, topic, at) in kafka {
        let lag = match spec.kafka_for(&topic) {
            None => None,
            Some(k) => match topic_lag(&k, a, &at) {
                Ok(t) => Some(t),
                Err(e) => {
                    l.unread.push(format!("{topic}'s lag: {e:#}"));
                    None
                }
            },
        };
        l.kafka_lag.push((i, topic, lag));
    }
    Ok(l)
}

#[cfg(feature = "kafka")]
fn topic_lag(
    k: &shapeshift_core::KafkaSourceSpec,
    a: &JobArgs,
    at: &std::collections::BTreeMap<i32, i64>,
) -> Result<TopicLag> {
    let g = shapeshift_source_kafka::offsets_lag(
        k,
        shapeshift_source_kafka::KafkaOptions {
            hosts: a.source_hosts.clone(),
            insecure: a.insecure_source,
            ordered_by_offset: false,
        },
        at,
    )?;
    Ok(spark_lag(&g))
}

/// A topic's lag as a Spark query has it: a partition the checkpoint does not name was added
/// since the query last planned, and Spark's Kafka source reads a new partition from its start,
/// so all it holds is waiting.
#[cfg(feature = "kafka")]
fn spark_lag(g: &shapeshift_source_kafka::GroupLag) -> TopicLag {
    let mut lag = g.lag;
    let past_end: Vec<i32> = g
        .partitions
        .iter()
        .filter(|p| p.committed.is_some_and(|c| c > p.end))
        .map(|p| p.partition)
        .collect();
    let partitions = g
        .partitions
        .iter()
        .map(|p| {
            let (behind, new) = match p.lag {
                Some(n) => (n, false),
                None => (p.end.saturating_sub(p.log_start).max(0) as u64, true),
            };
            if new {
                lag += behind;
            }
            json!({
                "partition": p.partition, "offset": p.committed, "end": p.end,
                "log_start": p.log_start, "lag": behind, "behind_retention": p.behind_retention,
                "new": new, "past_end": p.committed.is_some_and(|c| c > p.end),
            })
        })
        .collect();
    TopicLag {
        partitions,
        lag,
        past_end,
    }
}

#[cfg(not(feature = "kafka"))]
fn topic_lag(
    _: &shapeshift_core::KafkaSourceSpec,
    _: &JobArgs,
    _: &std::collections::BTreeMap<i32, i64>,
) -> Result<TopicLag> {
    bail!("reading a topic's end needs a build with `--features kafka`")
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Milliseconds since the epoch as an RFC 3339 instant.
fn instant_ms(ms: i64) -> Value {
    chrono::DateTime::from_timestamp_millis(ms).map_or(Value::Null, |t| {
        Value::String(t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
    })
}

/// The look as the summary prints it, and whether the query fails it.
pub(crate) fn report_json(
    checkpoint: &str,
    spec: &SparkJobSpec,
    l: &Look,
    max_age_s: Option<f64>,
) -> Value {
    let now = if l.read_ms > 0 { l.read_ms } else { now_ms() };
    let mut unhealthy: Vec<String> = Vec::new();
    let mut unread = l.unread.clone();
    let age = |t: i64| now.saturating_sub(t).max(0) as f64 / 1e3;
    let ahead = l
        .committed
        .and_then(|(_, t)| t)
        .and_then(|t| (t > now + CLOCK_AHEAD_MS).then(|| (t - now) as f64 / 1e3));
    if let Some(a) = ahead {
        unread.push(format!(
            "the latest commit's age: the store's clock is {a:.0}s ahead of this host's"
        ));
    }
    let latest = l.committed.map(|(m, t)| {
        json!({
            "id": m,
            "at": t.map(instant_ms),
            "age_seconds": t.map(age),
            "clock_ahead_seconds": ahead,
            "planned_at": l.offsets.as_ref().and_then(|o| o.batch_timestamp_ms).map(instant_ms),
        })
    });
    // The batch planned and not committed, and how long since it was planned.
    let in_flight_of = match (l.planned, l.committed) {
        (Some((n, at)), Some((m, _))) if n > m => Some((n, at)),
        (Some((n, at)), None) => Some((n, at)),
        _ => None,
    };
    let in_flight_id = in_flight_of.map(|(n, _)| n);
    let in_flight_age = in_flight_of.and_then(|(_, at)| at).map(age);
    let in_flight = in_flight_of.map(
        |(n, at)| json!({ "id": n, "planned_at": at.map(instant_ms), "age_seconds": at.map(age) }),
    );
    // Each source of the latest committed batch: where it stands, and a Kafka source's lag.
    let mut lag_total = 0u64;
    let mut past_end: Vec<String> = Vec::new();
    // Known only when every source is a Kafka source whose lag was read: a batch with no source
    // line, or any other source, is judged by its age alone.
    let mut lag_known = l.offsets.as_ref().is_some_and(|o| !o.sources.is_empty());
    let sources: Vec<Value> = l
        .offsets
        .iter()
        .flat_map(|o| o.sources.iter().enumerate())
        .map(|(i, s)| match s {
            SparkSourceOffset::Absent => {
                lag_known = false;
                json!({ "index": i, "kind": "none" })
            }
            SparkSourceOffset::Other(v) => {
                lag_known = false;
                json!({ "index": i, "kind": "other", "offset": v })
            }
            SparkSourceOffset::Kafka(topics) => {
                let topics: Vec<Value> = topics
                    .iter()
                    .map(|(t, at)| {
                        let read = l
                            .kafka_lag
                            .iter()
                            .find(|(si, st, _)| *si == i && st == t)
                            .and_then(|(_, _, lag)| lag.as_ref());
                        match read {
                            Some(tl) if !tl.past_end.is_empty() => {
                                lag_known = false;
                                past_end.push(format!(
                                    "{t}: partition(s) {:?} read past their end (the topic \
                                     recreated or truncated), so its lag is not known",
                                    tl.past_end
                                ));
                                json!({ "topic": t, "partitions": tl.partitions, "lag": null })
                            }
                            Some(tl) => {
                                lag_total += tl.lag;
                                json!({ "topic": t, "partitions": tl.partitions, "lag": tl.lag })
                            }
                            None => {
                                lag_known = false;
                                let partitions: Vec<Value> = at
                                    .iter()
                                    .map(|(p, o)| json!({ "partition": p, "offset": o }))
                                    .collect();
                                json!({ "topic": t, "partitions": partitions, "lag": null })
                            }
                        }
                    })
                    .collect();
                json!({ "index": i, "kind": "kafka", "topics": topics })
            }
        })
        .collect();
    let lag = lag_known.then_some(lag_total);
    unread.extend(past_end);
    if !l.found {
        unhealthy.push(format!("no streaming query's checkpoint at {checkpoint}"));
    } else if let Some(max) = max_age_s {
        match (l.committed, ahead) {
            (None, _) => unhealthy.push("the query has committed no batch yet".into()),
            (Some((m, None)), _) => unhealthy.push(format!(
                "when its latest batch ({m}) committed is not known, so whether it is within \
                 --max-checkpoint-age cannot be told"
            )),
            (Some(_), Some(a)) => unhealthy.push(format!(
                "the store's clock is {a:.0}s ahead of this host's, so whether its latest \
                 batch is within --max-checkpoint-age cannot be told"
            )),
            // A batch in flight past the bound is stuck, whatever waits: an idle query plans
            // no batch.
            _ if in_flight_age.is_some_and(|a| a > max) => unhealthy.push(format!(
                "batch {} was planned {:.0}s ago and has not committed, past \
                 --max-checkpoint-age {max:.0}s",
                in_flight_id.unwrap_or_default(),
                in_flight_age.unwrap_or_default()
            )),
            // Nothing waiting in any source: idle, not behind (a query commits no batch when
            // its sources hold nothing new).
            (Some((m, Some(t))), None) if age(t) > max && lag != Some(0) => {
                let waiting = lag
                    .map(|n| format!(", with {n} record(s) waiting in its Kafka sources"))
                    .unwrap_or_default();
                unhealthy.push(format!(
                    "its latest batch ({m}) committed {:.0}s ago, past --max-checkpoint-age \
                     {max:.0}s{waiting}",
                    age(t)
                ));
            }
            _ => {}
        }
    }
    let watermark = l
        .offsets
        .as_ref()
        .and_then(|o| o.watermark_ms)
        .filter(|w| *w > 0)
        .map(instant_ms);
    json!({
        "summary_version": crate::SUMMARY_VERSION,
        "command": "job",
        "ok": unhealthy.is_empty(),
        "unhealthy": unhealthy,
        "engine": "spark",
        "checkpoint": checkpoint,
        "found": l.found,
        "query": { "id": l.query_id },
        "batches": {
            "planned": l.planned.map(|(n, _)| n),
            "committed": l.committed.map(|(m, _)| m),
            "commits_kept": l.commits_kept,
            "in_flight": in_flight,
        },
        "checkpoints": { "latest": latest },
        "watermark": watermark,
        "sources": sources,
        "lag": lag,
        "kafka": spec.kafka.as_ref().map(|k| json!({ "brokers": k.brokers })),
        "unread": unread,
        "max_checkpoint_age_seconds": max_age_s,
        "at": instant_ms(now),
    })
}

fn print_report(doc: &Value) {
    let at = doc["checkpoint"].as_str().unwrap_or("?");
    if doc["found"] == false {
        println!("{at}: no streaming query's checkpoint");
        return;
    }
    let b = &doc["batches"];
    println!(
        "query {} at {at}: batch {} committed{}",
        doc["query"]["id"].as_str().unwrap_or("(no metadata)"),
        b["committed"]
            .as_u64()
            .map_or("none".to_string(), |m| m.to_string()),
        doc["checkpoints"]["latest"]["age_seconds"]
            .as_f64()
            .map(|a| format!(" {a:.0}s ago"))
            .unwrap_or_default()
    );
    if let Some(f) = b["in_flight"].as_object() {
        println!(
            "  in flight: batch {}{}",
            f["id"],
            f["age_seconds"]
                .as_f64()
                .map(|a| format!(", planned {a:.0}s ago"))
                .unwrap_or_default()
        );
    }
    for s in doc["sources"].as_array().into_iter().flatten() {
        match s["kind"].as_str() {
            Some("kafka") => {
                for t in s["topics"].as_array().into_iter().flatten() {
                    println!(
                        "  source {}: Kafka {}, {}",
                        s["index"],
                        t["topic"].as_str().unwrap_or("?"),
                        t["lag"].as_u64().map_or_else(
                            || "its lag not read".to_string(),
                            |n| format!("{n} record(s) behind its end")
                        )
                    );
                }
            }
            Some("other") => println!("  source {}: at {}", s["index"], s["offset"]),
            _ => println!("  source {}: no offset yet", s["index"]),
        }
    }
    for u in doc["unread"].as_array().into_iter().flatten() {
        println!("  not read: {}", u.as_str().unwrap_or("?"));
    }
}

/// `shapeshift job` for a `job.spark`.
pub(crate) fn cmd_spark(a: &JobArgs, spec: &SparkJobSpec, max_age_s: Option<f64>) -> Result<()> {
    if a.insecure_source && spec.kafka.as_ref().is_some_and(|k| k.sasl.is_some()) {
        eprintln!("warning: --insecure-source: the Kafka cluster's credentials may go unencrypted");
    }
    let store = Store::open(&spec.checkpoint)?;
    let l = look(&store, spec, a)?;
    let doc = report_json(spec.checkpoint.trim(), spec, &l, max_age_s);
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

#[cfg(test)]
mod tests {
    use super::*;

    fn spec() -> SparkJobSpec {
        SparkJobSpec {
            checkpoint: "/ckpt".into(),
            kafka: Some(shapeshift_core::SparkKafkaSpec {
                brokers: vec!["k:9092".into()],
                ..Default::default()
            }),
        }
    }

    /// A look whose latest batch (7) committed `age_s` ago, its one Kafka source `lag` behind
    /// (`None`: not read).
    fn look(age_s: i64, lag: Option<u64>) -> Look {
        let now = 1_800_000_000_000;
        let mut at = std::collections::BTreeMap::new();
        at.insert("orders".to_string(), [(0, 10)].into_iter().collect());
        Look {
            found: true,
            query_id: Some("q".into()),
            planned: Some((7, Some(now - age_s * 1000))),
            committed: Some((7, Some(now - age_s * 1000))),
            offsets: Some(SparkOffsets {
                batch_timestamp_ms: Some(now - age_s * 1000),
                watermark_ms: Some(0),
                sources: vec![SparkSourceOffset::Kafka(at)],
            }),
            commits_kept: 8,
            kafka_lag: vec![(
                0,
                "orders".into(),
                lag.map(|n| TopicLag {
                    partitions: vec![json!({ "partition": 0, "offset": 10, "lag": n })],
                    lag: n,
                    past_end: Vec::new(),
                }),
            )],
            unread: Vec::new(),
            read_ms: now,
        }
    }

    #[test]
    fn an_old_commit_with_nothing_waiting_is_an_idle_query_and_with_records_waiting_is_not() {
        // Nothing waiting in its Kafka sources: an idle query commits no batch, and is not behind.
        let doc = report_json("/ckpt", &spec(), &look(3600, Some(0)), Some(600.0));
        assert_eq!(doc["ok"], true, "{doc}");
        assert_eq!(doc["lag"], 0);
        // Records waiting, and no batch for an hour: stalled.
        let doc = report_json("/ckpt", &spec(), &look(3600, Some(42)), Some(600.0));
        assert_eq!(doc["ok"], false, "{doc}");
        let why = doc["unhealthy"][0].as_str().unwrap();
        assert!(
            why.contains("committed 3600s ago") && why.contains("with 42 record(s) waiting"),
            "{why}"
        );
        // Its lag not read: an old commit is not taken for an idle query.
        let doc = report_json("/ckpt", &spec(), &look(3600, None), Some(600.0));
        assert_eq!(
            (doc["ok"].clone(), doc["lag"].clone()),
            (json!(false), Value::Null)
        );
        // Within the bound, whatever waits.
        let doc = report_json("/ckpt", &spec(), &look(60, Some(42)), Some(600.0));
        assert_eq!(doc["ok"], true, "{doc}");
        assert_eq!(doc["sources"][0]["topics"][0]["lag"], 42);
    }

    #[test]
    fn a_partition_read_past_its_end_is_no_idle_query() {
        // Nothing counted waiting, but the query's place is past the topic's end: it has lost
        // it (the topic recreated, or truncated), which is no idle query.
        let mut l = look(3600, Some(0));
        if let Some(t) = l.kafka_lag[0].2.as_mut() {
            t.past_end = vec![0];
        }
        let doc = report_json("/ckpt", &spec(), &l, Some(600.0));
        assert_eq!(
            (doc["ok"].clone(), doc["lag"].clone()),
            (json!(false), Value::Null)
        );
        assert!(
            doc["unread"][0]
                .as_str()
                .unwrap()
                .contains("read past their end"),
            "{doc}"
        );
    }

    #[test]
    fn a_commit_whose_time_is_not_known_is_never_read_as_old_or_fresh() {
        let mut l = look(60, Some(5));
        l.committed = Some((7, None));
        let doc = report_json("/ckpt", &spec(), &l, Some(600.0));
        assert_eq!(doc["ok"], false, "{doc}");
        assert!(
            doc["unhealthy"][0]
                .as_str()
                .unwrap()
                .contains("is not known"),
            "{doc}"
        );
        assert_eq!(doc["checkpoints"]["latest"]["age_seconds"], Value::Null);
        // Unbounded, it is reported, and the look passes.
        assert_eq!(report_json("/ckpt", &spec(), &l, None)["ok"], true);
    }

    #[test]
    fn a_batch_in_flight_past_the_bound_is_stuck_whatever_waits() {
        // Its last commit 30s ago, nothing waiting, but batch 8 planned an hour ago and not done.
        let mut l = look(30, Some(0));
        l.planned = Some((8, Some(l.read_ms - 3_600_000)));
        let doc = report_json("/ckpt", &spec(), &l, Some(600.0));
        assert_eq!(doc["ok"], false, "{doc}");
        assert!(
            doc["unhealthy"][0]
                .as_str()
                .unwrap()
                .contains("batch 8 was planned 3600s ago"),
            "{doc}"
        );
        // In flight within the bound: a batch running, no more.
        l.planned = Some((8, Some(l.read_ms - 60_000)));
        assert_eq!(report_json("/ckpt", &spec(), &l, Some(600.0))["ok"], true);
    }

    #[test]
    fn a_first_batch_never_committed_says_so_before_it_says_stuck() {
        let mut l = look(0, None);
        l.committed = None;
        l.planned = Some((0, Some(l.read_ms - 3_600_000)));
        let doc = report_json("/ckpt", &spec(), &l, Some(600.0));
        assert_eq!(
            doc["unhealthy"][0], "the query has committed no batch yet",
            "{doc}"
        );
        assert_eq!(doc["unhealthy"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn a_batch_with_no_source_line_is_judged_by_its_age() {
        let mut l = look(3600, Some(0));
        l.offsets.as_mut().unwrap().sources.clear();
        l.kafka_lag.clear();
        let doc = report_json("/ckpt", &spec(), &l, Some(600.0));
        assert_eq!(
            (doc["ok"].clone(), doc["lag"].clone()),
            (json!(false), Value::Null)
        );
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn a_partition_the_checkpoint_does_not_name_is_waiting_from_its_start() {
        // Partition 0 read up to 4 of 10; 1 level; 2 added since, holding offsets 3 to 8.
        let at = [(0, 4), (1, 5)].into_iter().collect();
        let g = shapeshift_source_kafka::lag_of(&[(0, 0, 10), (1, 0, 5), (2, 3, 8)], &at);
        assert_eq!(g.lag, 6, "a group's lag counts only where it has an offset");
        let t = spark_lag(&g);
        assert_eq!(t.lag, 11, "and Spark's, from a new partition's start too");
        assert!(t.past_end.is_empty());
        assert_eq!(
            (
                t.partitions[2]["lag"].clone(),
                t.partitions[2]["new"].clone()
            ),
            (json!(5), json!(true))
        );
        assert_eq!(t.partitions[0]["new"], false);
        // A next offset past the end: said, the query's place there lost.
        let past = [(0, 12)].into_iter().collect();
        let t = spark_lag(&shapeshift_source_kafka::lag_of(&[(0, 0, 10)], &past));
        assert_eq!(
            (t.past_end.clone(), t.partitions[0]["past_end"].clone()),
            (vec![0], json!(true))
        );
    }

    #[test]
    fn spark_s_spellings_of_s3_are_s3_and_hdfs_is_said_not_read() {
        assert!(matches!(
            Store::open("/data/ckpt").unwrap(),
            Store::Local(_)
        ));
        #[cfg(feature = "object_store")]
        {
            for s3 in ["s3a://lake/ckpt", "s3n://lake/ckpt", "s3://lake/ckpt/"] {
                assert!(matches!(Store::open(s3).unwrap(), Store::Object(_)), "{s3}");
            }
            let e = Store::open("hdfs://nn/ckpt").err().unwrap().to_string();
            assert!(e.contains("hdfs:// and dbfs: are not read"), "{e}");
        }
        // Databricks' spelling has no `//`: still a scheme, never a local path.
        let e = Store::open("dbfs:/checkpoints/orders")
            .err()
            .unwrap()
            .to_string();
        assert!(e.contains("a `dbfs:` checkpoint is not read"), "{e}");
        // A store's root too, its slash trimmed or not.
        assert!(Store::open("dbfs:/").is_err());
        assert!(
            matches!(Store::open("file:/").unwrap(), Store::Local(p) if p == std::path::Path::new("/"))
        );
        // A directory with a colon in its name is a path.
        for path in [
            "orders:v2",
            "ckpt:1",
            "run-2024-01-01T10:00:00/ckpt",
            "C:/ckpt",
            "file:/data/ckpt",
        ] {
            assert!(
                matches!(Store::open(path).unwrap(), Store::Local(_)),
                "{path}"
            );
        }
        #[cfg(not(feature = "object_store"))]
        {
            let e = Store::open("s3a://lake/ckpt").err().unwrap().to_string();
            assert!(e.contains("--features object_store"), "{e}");
        }
    }

    #[test]
    fn a_commit_ahead_of_this_host_s_clock_is_said_and_not_read_as_fresh() {
        let mut l = look(0, Some(5));
        l.committed = Some((7, Some(l.read_ms + 60_000)));
        let doc = report_json("/ckpt", &spec(), &l, Some(600.0));
        assert_eq!(doc["ok"], false, "{doc}");
        assert!(
            doc["unhealthy"][0].as_str().unwrap().contains("60s ahead"),
            "{doc}"
        );
        assert_eq!(doc["checkpoints"]["latest"]["clock_ahead_seconds"], 60.0);
        // Unbounded: said in what was not read, and the look passes.
        let doc = report_json("/ckpt", &spec(), &l, None);
        assert_eq!(doc["ok"], true);
        assert!(
            doc["unread"][0].as_str().unwrap().contains("ahead"),
            "{doc}"
        );
    }
}
