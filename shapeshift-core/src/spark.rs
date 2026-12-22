//! A Spark Structured Streaming query's checkpoint, read as Spark writes it: the logs
//! `shapeshift job` looks at. Nothing here reads a store; it parses what was read.
//!
//! A query's checkpoint location holds `metadata` (the query's id, `{"id":"<uuid>"}`), an
//! offset log and a commit log. Each batch the query plans is a file `offsets/<batch id>`:
//!
//! ```text
//! v1
//! {"batchWatermarkMs":0,"batchTimestampMs":1795972278050,"conf":{…}}
//! {"orders":{"0":1200,"1":1180}}
//! -
//! ```
//!
//! its version, the batch's metadata (when it was planned, its watermark), then one line per
//! source, in the order the query reads them: where that source stands at the batch's end
//! (`-` for a source with no offset yet). A Kafka source's is `{topic: {partition: offset}}`,
//! the next offset each partition is read from. Once the batch's output is written, Spark
//! writes `commits/<batch id>` (`v1` and `{"nextBatchWatermarkMs":…}`). A batch planned and not
//! committed is in flight; the latest committed batch's offsets are where the query stands.
//!
//! Spark keeps the last `spark.sql.streaming.minBatchesToRetain` (100) of each log, and writes
//! a checksum file (`.<batch id>.crc`) beside each on a Hadoop file system: names that are not
//! a batch id are not a batch.

use std::collections::BTreeMap;

use serde_json::Value;

use crate::error::{Result, ShapeError};

/// The log version this reads: Spark's `OffsetSeqLog` and `CommitLog` write `v1` (3.x, 4.0).
const VERSION: &str = "v1";

/// A batch's offsets file, read.
#[derive(Debug, Clone, PartialEq)]
pub struct SparkOffsets {
    /// When the batch was planned (the driver's clock), in milliseconds since the epoch.
    pub batch_timestamp_ms: Option<i64>,
    /// The event-time watermark the batch ran with, in milliseconds since the epoch (0 for a
    /// query with none).
    pub watermark_ms: Option<i64>,
    /// Each source's position at the batch's end, in the query's order.
    pub sources: Vec<SparkSourceOffset>,
}

/// Where one of a query's sources stands, as its offsets line says.
#[derive(Debug, Clone, PartialEq)]
pub enum SparkSourceOffset {
    /// `-`: the source has no offset yet.
    Absent,
    /// A Kafka source: each topic's partitions and the next offset read from each.
    Kafka(BTreeMap<String, BTreeMap<i32, i64>>),
    /// Any other source's offset (a file source's `{"logOffset":3}`, the rate source's count,
    /// a Delta source's version), as written.
    Other(Value),
}

/// The batch id a log's file name is: its digits alone. A checksum (`.0.crc`), a temporary
/// file or anything else is no batch.
pub fn spark_batch_id(name: &str) -> Option<u64> {
    (!name.is_empty() && name.len() <= 19 && name.bytes().all(|b| b.is_ascii_digit()))
        .then(|| name.parse().ok())
        .flatten()
}

/// The query's id, from its checkpoint's `metadata` file.
pub fn spark_query_id(metadata: &str) -> Option<String> {
    let v: Value = serde_json::from_str(metadata.trim()).ok()?;
    v["id"].as_str().map(str::to_string)
}

/// The lines after a log file's version line, which must be the one this reads.
fn body<'a>(what: &str, text: &'a str) -> Result<std::str::Lines<'a>> {
    let mut lines = text.lines();
    match lines.next().map(str::trim) {
        Some(VERSION) => Ok(lines),
        Some(v) if v.starts_with('v') && v[1..].bytes().all(|b| b.is_ascii_digit()) => {
            Err(ShapeError::Source(format!(
                "{what} is in log version {v}, which this does not read (it reads {VERSION})"
            )))
        }
        _ => Err(ShapeError::Source(format!(
            "{what} is not a Spark streaming log file (no version line)"
        ))),
    }
}

/// Read a batch's offsets file (`offsets/<batch id>`).
pub fn parse_spark_offsets(text: &str) -> Result<SparkOffsets> {
    let mut lines = body("the offsets file", text)?;
    let meta: Value = lines
        .next()
        .and_then(|l| serde_json::from_str(l).ok())
        .ok_or_else(|| {
            ShapeError::Source("the offsets file has no batch metadata after its version".into())
        })?;
    let sources = lines
        .filter(|l| !l.trim().is_empty())
        .map(|l| source_offset(l.trim()))
        .collect();
    Ok(SparkOffsets {
        batch_timestamp_ms: meta["batchTimestampMs"].as_i64(),
        watermark_ms: meta["batchWatermarkMs"].as_i64(),
        sources,
    })
}

/// Check a batch's commit file (`commits/<batch id>`) is one this reads.
pub fn check_spark_commit(text: &str) -> Result<()> {
    body("the commit file", text).map(|_| ())
}

/// One source's offsets line.
fn source_offset(line: &str) -> SparkSourceOffset {
    if line == "-" {
        return SparkSourceOffset::Absent;
    }
    let Ok(v) = serde_json::from_str::<Value>(line) else {
        return SparkSourceOffset::Other(Value::String(line.to_string()));
    };
    kafka_offsets(&v).map_or(SparkSourceOffset::Other(v), SparkSourceOffset::Kafka)
}

/// A Kafka source's offsets: an object of topics, each an object of partitions (their numbers,
/// as text) and the next offset read from each. Anything else is another source's.
fn kafka_offsets(v: &Value) -> Option<BTreeMap<String, BTreeMap<i32, i64>>> {
    let topics = v.as_object().filter(|t| !t.is_empty())?;
    let mut out = BTreeMap::new();
    for (topic, partitions) in topics {
        let partitions = partitions.as_object().filter(|p| !p.is_empty())?;
        let mut at = BTreeMap::new();
        for (p, offset) in partitions {
            at.insert(p.parse::<i32>().ok()?, offset.as_i64()?);
        }
        out.insert(topic.clone(), at);
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A file written by Spark 4.0.1 (a rate source into Parquet, `local[2]`), its conf cut.
    const RATE: &str = "v1\n{\"batchWatermarkMs\":0,\"batchTimestampMs\":1795972278050,\"conf\":{\"spark.sql.shuffle.partitions\":\"200\"}}\n0";

    #[test]
    fn a_batch_s_offsets_say_when_it_was_planned_and_where_each_source_stands() {
        let o = parse_spark_offsets(RATE).unwrap();
        assert_eq!(o.batch_timestamp_ms, Some(1_795_972_278_050));
        assert_eq!(o.watermark_ms, Some(0));
        assert_eq!(o.sources, [SparkSourceOffset::Other(Value::from(0))]);

        // A Kafka source, a source with no offset yet, and a file source, in the query's order.
        let three = "v1\n{\"batchWatermarkMs\":1700000000000,\"batchTimestampMs\":1700000005000}\n\
            {\"orders\":{\"0\":1200,\"1\":1180},\"refunds\":{\"0\":7}}\n-\n{\"logOffset\":3}\n";
        let o = parse_spark_offsets(three).unwrap();
        assert_eq!(o.watermark_ms, Some(1_700_000_000_000));
        let SparkSourceOffset::Kafka(k) = &o.sources[0] else {
            panic!("{:?}", o.sources[0]);
        };
        assert_eq!(k["orders"][&1], 1180);
        assert_eq!(k["refunds"][&0], 7);
        assert_eq!(o.sources[1], SparkSourceOffset::Absent);
        assert_eq!(
            o.sources[2],
            SparkSourceOffset::Other(serde_json::json!({ "logOffset": 3 }))
        );
        // Shaped like topics and partitions, but not: another source's.
        for other in [
            "{\"sourceVersion\":1,\"reservoirVersion\":3}",
            "{\"orders\":{\"first\":1}}",
            "{\"orders\":{\"0\":\"1\"}}",
            "{}",
        ] {
            let o = parse_spark_offsets(&format!("v1\n{{}}\n{other}")).unwrap();
            assert!(
                matches!(o.sources[0], SparkSourceOffset::Other(_)),
                "{other}: {:?}",
                o.sources[0]
            );
        }
    }

    #[test]
    fn a_log_in_another_version_or_none_is_said_not_guessed() {
        let e = parse_spark_offsets("v2\n{}\n0").unwrap_err().to_string();
        assert!(e.contains("log version v2"), "{e}");
        let e = parse_spark_offsets("{}\n0").unwrap_err().to_string();
        assert!(e.contains("no version line"), "{e}");
        let e = parse_spark_offsets("v1\n").unwrap_err().to_string();
        assert!(e.contains("no batch metadata"), "{e}");
        assert!(check_spark_commit("v1\n{\"nextBatchWatermarkMs\":0}").is_ok());
        assert!(check_spark_commit("v3\n{}").is_err());
    }

    #[test]
    fn only_a_batch_id_is_a_batch_and_the_query_is_named_by_its_metadata() {
        assert_eq!(spark_batch_id("0"), Some(0));
        assert_eq!(spark_batch_id("1234"), Some(1234));
        for not in [
            ".0.crc",
            "0.crc",
            "",
            "12a",
            ".1.tmp",
            "99999999999999999999",
        ] {
            assert_eq!(spark_batch_id(not), None, "{not}");
        }
        assert_eq!(
            spark_query_id("{\"id\":\"c9dc5c6d-07a3-45ca-bb22-e6ba1fe51655\"}\n").as_deref(),
            Some("c9dc5c6d-07a3-45ca-bb22-e6ba1fe51655")
        );
        assert_eq!(spark_query_id("not json"), None);
    }
}
