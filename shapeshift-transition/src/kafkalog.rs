//! A side that is a Kafka-compatible cluster, read through shapeshift's own client
//! (`shapeshift-kafka`). In a build with the `kafka` feature.
//!
//! It reads what a `read_committed` consumer reads, as the seam says: an aborted
//! transaction's records and the transaction markers never come back, and a partition's end
//! is its last stable offset. It reads, and cannot write: the client's writes are behind a
//! feature this crate does not turn on.

use std::collections::BTreeMap;

use shapeshift_kafka::{Client, Config, ConfigSource, Isolation, Offset};

use crate::log::{Bounds, Log, TopicPartition};
use crate::record::Record;
use crate::{Error, Result};

pub struct KafkaLog {
    name: String,
    client: Client,
}

impl KafkaLog {
    /// Reach the cluster at `brokers` (`host:port`, one that answers is enough).
    pub fn connect(name: &str, brokers: &[String]) -> Result<KafkaLog> {
        KafkaLog::connect_with(name, Config::new(brokers.iter().cloned()))
    }

    /// Reach a cluster as `config` says (its TLS, its SASL).
    pub fn connect_with(name: &str, mut config: Config) -> Result<KafkaLog> {
        config.client_id = "shapeshift-transition".into();
        let client = Client::connect(config).map_err(|e| Error::Log {
            side: name.to_string(),
            message: e.to_string(),
        })?;
        Ok(KafkaLog::with(name, client))
    }

    /// A side over a client made elsewhere.
    pub fn with(name: &str, client: Client) -> KafkaLog {
        KafkaLog {
            name: name.to_string(),
            client,
        }
    }

    fn err(&self, e: shapeshift_kafka::Error) -> Error {
        Error::Log {
            side: self.name.clone(),
            message: e.to_string(),
        }
    }
}

impl Log for KafkaLog {
    fn name(&self) -> &str {
        &self.name
    }

    /// Every topic but Kafka's own (`__consumer_offsets`, `__transaction_state`).
    fn topics(&self) -> Result<Vec<String>> {
        Ok(self
            .client
            .topics()
            .map_err(|e| self.err(e))?
            .into_iter()
            .filter(|t| !t.internal)
            .map(|t| t.name)
            .collect())
    }

    fn partitions(&self, topic: &str) -> Result<Vec<i32>> {
        Ok(self
            .client
            .partitions(topic)
            .map_err(|e| self.err(e))?
            .unwrap_or_default())
    }

    fn bounds(&self, tp: &TopicPartition) -> Result<Bounds> {
        let at = |o| {
            self.client
                .offset(&tp.topic, tp.partition, o, Isolation::Committed)
                .map_err(|e| self.err(e))
        };
        let start = at(Offset::Earliest)?.unwrap_or(0);
        let end = at(Offset::Latest)?.unwrap_or(start);
        Ok(Bounds { start, end })
    }

    fn fetch(&self, tp: &TopicPartition, from: i64, max: usize) -> Result<Vec<Record>> {
        Ok(self
            .client
            .read(&tp.topic, tp.partition, from, max, Isolation::Committed)
            .map_err(|e| self.err(e))?
            .into_iter()
            .map(|r| Record {
                offset: r.offset,
                timestamp_ms: r.timestamp_ms,
                key: r.key,
                value: r.value,
                headers: r.headers,
            })
            .collect())
    }

    fn offset_for_time(&self, tp: &TopicPartition, timestamp_ms: i64) -> Result<Option<i64>> {
        self.client
            .offset(
                &tp.topic,
                tp.partition,
                Offset::Time(timestamp_ms),
                Isolation::Committed,
            )
            .map_err(|e| self.err(e))
    }

    fn groups(&self) -> Result<Vec<String>> {
        Ok(self
            .client
            .groups()
            .map_err(|e| self.err(e))?
            .into_iter()
            .map(|g| g.id)
            .collect())
    }

    fn committed(&self, group: &str, tp: &TopicPartition) -> Result<Option<i64>> {
        Ok(self
            .client
            .committed(group, &tp.topic, &[tp.partition])
            .map_err(|e| self.err(e))?
            .get(&tp.partition)
            .copied())
    }

    /// The settings made on the topic itself, and `cleanup.policy` always, whatever set it.
    /// Broker defaults are left out: they differ between two clusters by design, and they
    /// are not the topic's.
    fn settings(&self, topic: &str) -> Result<BTreeMap<String, String>> {
        let Some(entries) = self.client.topic_config(topic).map_err(|e| self.err(e))? else {
            return Ok(BTreeMap::new());
        };
        Ok(entries
            .into_iter()
            .filter(|e| e.source == ConfigSource::Topic || e.name == "cleanup.policy")
            .filter_map(|e| e.value.map(|v| (e.name, v)))
            .collect())
    }
}
