//! A streaming job watched through its cluster's own API (`shapeshift job`): which job, and how
//! to reach the API. Nothing here runs or changes a job; shapeshift only looks.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::error::{Result, ShapeError};
use crate::pull::{HttpAuth, HttpSourceSpec, KafkaSasl, KafkaSourceSpec, KafkaTls};

/// What `shapeshift job` looks at: a file's `job:` block, one of its kinds.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(deny_unknown_fields)]
pub struct JobSpec {
    /// A Flink job, through its JobManager's REST API.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flink: Option<FlinkJobSpec>,
    /// A Spark Structured Streaming query, through its checkpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spark: Option<SparkJobSpec>,
}

impl JobSpec {
    /// Check it names one job, of one kind, and check that.
    pub fn validate(&self) -> Result<()> {
        match (&self.flink, &self.spark) {
            (Some(f), None) => f.validate(),
            (None, Some(s)) => s.validate(),
            (Some(_), Some(_)) => Err(ShapeError::Spec(
                "`job` names one job: `job.flink` or `job.spark`, not both".into(),
            )),
            (None, None) => Err(ShapeError::Spec(
                "`job` names no job: `job.flink` (a Flink job and its JobManager's REST API) or \
                 `job.spark` (a Spark Structured Streaming query's checkpoint)"
                    .into(),
            )),
        }
    }
}

/// A Spark Structured Streaming query, read from its checkpoint (the `checkpointLocation` it
/// was started with): the batches it planned and committed, when, and where each of its
/// sources stands. Spark's REST API does not give a structured query's progress; its
/// checkpoint does, for any query, wherever it runs. Only read: nothing is written there.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(deny_unknown_fields)]
pub struct SparkJobSpec {
    /// The checkpoint: a directory, or an `s3://` (`s3a://`), `gs://`, `az://` (`abfss://`) or
    /// `file://` URL (in a build with `--features object_store`), its credentials the store's
    /// usual variables.
    pub checkpoint: String,
    /// The Kafka cluster its Kafka sources read, to tell how far behind them it is: the
    /// brokers, TLS and SASL as `source.kafka`'s (the topics are the checkpoint's). Unset: a
    /// Kafka source's position is reported, and not its lag.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kafka: Option<SparkKafkaSpec>,
}

/// How to reach the Kafka cluster a Spark query's Kafka sources read.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(deny_unknown_fields)]
pub struct SparkKafkaSpec {
    /// Bootstrap brokers, `host:port`.
    pub brokers: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<KafkaTls>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sasl: Option<KafkaSasl>,
}

impl SparkJobSpec {
    /// Reaching `topic` as a Kafka source reaches it, with `kafka`'s brokers, TLS and SASL.
    pub fn kafka_for(&self, topic: &str) -> Option<KafkaSourceSpec> {
        self.kafka.as_ref().map(|k| KafkaSourceSpec {
            brokers: k.brokers.clone(),
            topic: topic.to_string(),
            tls: k.tls.clone(),
            sasl: k.sasl.clone(),
            ..KafkaSourceSpec::default()
        })
    }

    /// The variables its Kafka credential is read from.
    pub fn credential_env(&self) -> Vec<String> {
        let Some(sasl) = self.kafka.as_ref().and_then(|k| k.sasl.as_ref()) else {
            return Vec::new();
        };
        sasl.username_env
            .iter()
            .chain(std::iter::once(&sasl.password_env))
            .cloned()
            .collect()
    }

    /// Check it names a checkpoint with no credential in it, and a Kafka cluster as a source's
    /// is checked.
    pub fn validate(&self) -> Result<()> {
        let c = self.checkpoint.trim();
        if c.is_empty() {
            return Err(ShapeError::Spec(
                "`job.spark.checkpoint` is the query's checkpoint location".into(),
            ));
        }
        let rest = c.split_once("://").map_or(c, |(_, r)| r);
        let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
        if c.contains("://") && (authority.contains('@') || rest.contains('?')) {
            return Err(ShapeError::Spec(
                "`job.spark.checkpoint` holds no user info or query: a store's credentials come \
                 from its usual variables"
                    .into(),
            ));
        }
        if let Some(k) = self.kafka_for("t") {
            k.validate().map_err(|e| match e {
                ShapeError::Spec(m) => {
                    ShapeError::Spec(m.replace("source.kafka", "job.spark.kafka"))
                }
                other => other,
            })?;
        }
        Ok(())
    }
}

/// A Flink job, read through the REST API its JobManager serves (the web UI's).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(deny_unknown_fields)]
pub struct FlinkJobSpec {
    /// The REST API's address (`https://flink-jm.internal:8081`, or a path behind a gateway).
    pub url: String,
    /// The job: its id (32 hex digits), or its name. By name, the one running; with none
    /// running, the one of that name that started last.
    pub job: String,
    /// The credential the API wants, as `source.http`'s (`bearer_env`, `basic_env`, …): read
    /// from the environment, never written here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<HttpAuth>,
    /// Headers sent with every request (no credential: `auth` holds that).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
    /// One request's timeout (`30s`). Default `60s`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<String>,
}

impl FlinkJobSpec {
    /// Its requests as an HTTP source's: the same credential, headers, timeout and checks.
    pub fn http(&self) -> HttpSourceSpec {
        HttpSourceSpec {
            url: self.url.clone(),
            auth: self.auth.clone(),
            headers: self.headers.clone(),
            timeout: self.timeout.clone(),
            ..HttpSourceSpec::default()
        }
    }

    /// The variables its credential is read from.
    pub fn credential_env(&self) -> Vec<String> {
        crate::SourceSpec {
            http: Some(self.http()),
            ..crate::SourceSpec::default()
        }
        .credential_env()
    }

    /// Check it as an HTTP source's request is checked, that it names a job, and that its URL
    /// holds no credential (no user info, no query: a credential is `auth`'s, from the
    /// environment, never written in a spec).
    pub fn validate(&self) -> Result<()> {
        if self.job.trim().is_empty() {
            return Err(ShapeError::Spec(
                "`job.flink.job` names the job: its id, or its name".into(),
            ));
        }
        // As a URL parser reads it: the authority runs to the first `/`, `?` or `#` after the
        // scheme, user info is before an `@` in it, and a query follows a `?`.
        let rest = self
            .url
            .split_once("://")
            .map_or(self.url.as_str(), |(_, r)| r);
        let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
        let before_fragment = rest.split('#').next().unwrap_or("");
        if authority.contains('@') || before_fragment.contains('?') {
            return Err(ShapeError::Spec(
                "`job.flink.url` holds no user info or query: a credential goes in \
                 `job.flink.auth`, read from the environment"
                    .into(),
            ));
        }
        // Its own messages, named for where they are: `job.flink`, not `source.http`.
        self.http().validate().map_err(|e| match e {
            ShapeError::Spec(m) => ShapeError::Spec(m.replace("source.http", "job.flink")),
            other => other,
        })
    }
}

/// Whether `s` is a Flink job id: 32 hex digits.
pub fn is_flink_job_id(s: &str) -> bool {
    s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_flink_job_is_named_and_reached_as_an_http_source() {
        let j: JobSpec = serde_yaml::from_str(
            "flink: {url: 'https://jm.internal:8081', job: orders-enrich, auth: {bearer_env: FLINK_TOKEN}}",
        )
        .unwrap();
        let f = j.flink.unwrap();
        assert!(f.validate().is_ok());
        assert_eq!(f.credential_env(), ["FLINK_TOKEN"]);
        assert_eq!(f.http().url, "https://jm.internal:8081");
        let unnamed = FlinkJobSpec {
            job: " ".into(),
            ..f
        };
        assert!(unnamed.validate().is_err());
        for keyed in [
            "https://u:pw@jm.internal:8081",
            "https://jm.internal:8081/?token=x",
        ] {
            let f = FlinkJobSpec {
                url: keyed.into(),
                job: "orders-enrich".into(),
                ..FlinkJobSpec::default()
            };
            assert!(f
                .validate()
                .unwrap_err()
                .to_string()
                .contains("no user info or query"));
        }
        assert!(is_flink_job_id("a1b2c3d4e5f60718293a4b5c6d7e8f90"));
        assert!(!is_flink_job_id("orders-enrich"));
        assert!(serde_yaml::from_str::<JobSpec>("flink: {url: x, job: y, jars: z}").is_err());
    }
}
