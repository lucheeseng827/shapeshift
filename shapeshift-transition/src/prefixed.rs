//! A side that names its topics with a prefix: a copy made by MirrorMaker 2's default policy
//! names `orders` as `<source>.orders`. The referee asks for `orders` on both sides, and this
//! adds the prefix on the way in and takes it off on the way out.

use std::collections::BTreeMap;

use crate::log::{Bounds, Log, Subject, TopicPartition};
use crate::record::Record;
use crate::Result;

pub struct Prefixed<'a> {
    inner: &'a dyn Log,
    prefix: String,
}

impl<'a> Prefixed<'a> {
    pub fn new(inner: &'a dyn Log, prefix: &str) -> Self {
        Prefixed {
            inner,
            prefix: prefix.to_string(),
        }
    }

    fn name(&self, topic: &str) -> String {
        format!("{}{topic}", self.prefix)
    }

    fn tp(&self, tp: &TopicPartition) -> TopicPartition {
        TopicPartition::new(self.name(&tp.topic), tp.partition)
    }
}

impl Log for Prefixed<'_> {
    fn name(&self) -> &str {
        self.inner.name()
    }
    /// Only the topics that carry the prefix, without it.
    fn topics(&self) -> Result<Vec<String>> {
        Ok(self
            .inner
            .topics()?
            .into_iter()
            .filter_map(|t| t.strip_prefix(&self.prefix).map(str::to_string))
            .collect())
    }
    fn partitions(&self, topic: &str) -> Result<Vec<i32>> {
        self.inner.partitions(&self.name(topic))
    }
    fn bounds(&self, tp: &TopicPartition) -> Result<Bounds> {
        self.inner.bounds(&self.tp(tp))
    }
    fn fetch(&self, tp: &TopicPartition, from: i64, max: usize) -> Result<Vec<Record>> {
        self.inner.fetch(&self.tp(tp), from, max)
    }
    fn offset_for_time(&self, tp: &TopicPartition, timestamp_ms: i64) -> Result<Option<i64>> {
        self.inner.offset_for_time(&self.tp(tp), timestamp_ms)
    }
    /// Groups keep their names in a copy.
    fn groups(&self) -> Result<Vec<String>> {
        self.inner.groups()
    }
    fn committed(&self, group: &str, tp: &TopicPartition) -> Result<Option<i64>> {
        self.inner.committed(group, &self.tp(tp))
    }
    fn settings(&self, topic: &str) -> Result<BTreeMap<String, String>> {
        self.inner.settings(&self.name(topic))
    }
    fn schema(&self, id: u32) -> Result<Option<String>> {
        self.inner.schema(id)
    }
    /// A registry names its subjects as it does, whatever this side names its topics.
    fn subject(&self, subject: &str) -> Result<Option<Subject>> {
        self.inner.subject(subject)
    }
    fn resolves_schemas(&self) -> bool {
        self.inner.resolves_schemas()
    }
    fn lists_subjects(&self) -> bool {
        self.inner.lists_subjects()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::MemLog;

    #[test]
    fn a_prefixed_side_answers_for_its_topics_without_the_prefix() {
        let log = MemLog::new("new");
        let r = |o| Record {
            offset: o,
            timestamp_ms: o,
            key: None,
            value: Some(vec![1]),
            headers: Vec::new(),
        };
        let copy = TopicPartition::new("old.orders", 0);
        log.push(&copy, r(0));
        log.push(&copy, r(1));
        log.push(&TopicPartition::new("heartbeats", 0), r(0));
        log.commit("billing", &copy, 1);
        log.set("old.orders", "cleanup.policy", "compact");

        let p = Prefixed::new(&log, "old.");
        let tp = TopicPartition::new("orders", 0);
        assert_eq!(p.topics().unwrap(), vec!["orders"]);
        assert_eq!(p.partitions("orders").unwrap(), vec![0]);
        assert_eq!(p.bounds(&tp).unwrap(), Bounds { start: 0, end: 2 });
        assert_eq!(p.fetch(&tp, 0, 10).unwrap().len(), 2);
        assert_eq!(p.committed("billing", &tp).unwrap(), Some(1));
        assert_eq!(p.settings("orders").unwrap()["cleanup.policy"], "compact");
        assert!(p.partitions("heartbeats").unwrap().is_empty());
    }
}
