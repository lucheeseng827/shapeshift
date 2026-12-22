//! Measures a run that reads everything (`sample.records: all`), at any size, with no dump
//! and no broker: both sides are logs that make each record from its offset, so the memory
//! this prints is the engine's own.
//!
//! ```text
//! cargo run --release -p shapeshift-transition --example full_read -- \
//!     RECORDS RANGE JOURNAL [durable]
//! ```
//!
//! `durable` syncs each journal entry, as a real run does.

use shapeshift_transition::{
    check, Bounds, Log, Options, Record, Result, TopicPartition, TransitionSpec,
};
use std::collections::BTreeMap;

const EPOCH_MS: i64 = 1_700_000_000_000;

/// One topic, one partition, `records` records, none of them stored.
struct Synthetic {
    name: &'static str,
    records: i64,
}

impl Log for Synthetic {
    fn name(&self) -> &str {
        self.name
    }
    fn topics(&self) -> Result<Vec<String>> {
        Ok(vec!["orders".into()])
    }
    fn partitions(&self, _: &str) -> Result<Vec<i32>> {
        Ok(vec![0])
    }
    fn bounds(&self, _: &TopicPartition) -> Result<Bounds> {
        Ok(Bounds {
            start: 0,
            end: self.records,
        })
    }
    fn fetch(&self, _: &TopicPartition, from: i64, max: usize) -> Result<Vec<Record>> {
        let to = from.saturating_add(max as i64).min(self.records);
        Ok((from.max(0)..to)
            .map(|o| Record {
                offset: o,
                timestamp_ms: EPOCH_MS + o,
                key: Some(format!("k{o}").into_bytes()),
                value: Some(
                    format!(r#"{{"id":{o},"status":"paid","amount":{}}}"#, o % 9973).into_bytes(),
                ),
                headers: Vec::new(),
            })
            .collect())
    }
    fn offset_for_time(&self, _: &TopicPartition, timestamp_ms: i64) -> Result<Option<i64>> {
        let o = timestamp_ms - EPOCH_MS;
        Ok((0..self.records).contains(&o).then_some(o))
    }
    fn groups(&self) -> Result<Vec<String>> {
        Ok(Vec::new())
    }
    fn committed(&self, _: &str, _: &TopicPartition) -> Result<Option<i64>> {
        Ok(None)
    }
    fn settings(&self, _: &str) -> Result<BTreeMap<String, String>> {
        Ok(BTreeMap::new())
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (Some(records), Some(range), Some(journal)) = (
        args.first().and_then(|a| a.parse::<i64>().ok()),
        args.get(1).and_then(|a| a.parse::<u64>().ok()),
        args.get(2),
    ) else {
        eprintln!("usage: full_read RECORDS RANGE JOURNAL [durable]");
        std::process::exit(2);
    };
    let spec = TransitionSpec::from_yaml(&format!(
        "transition:\n  old: {{ dir: unused }}\n  new: {{ dir: unused }}\n  topics: [orders]\n  \
         offsets: preserved\n  sample: {{ records: all, range: {range} }}\n  fence_wait: 0s\n"
    ))
    .expect("the spec is well formed");
    let mut opts = Options::new(journal);
    opts.seed = Some(7);
    opts.durable = args.get(3).is_some_and(|a| a == "durable");
    opts.sleep = |_| {};

    let started = std::time::Instant::now();
    let old = Synthetic {
        name: "old",
        records,
    };
    let new = Synthetic {
        name: "new",
        records,
    };
    let report = match check(&old, &new, &spec, &opts) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(2);
        }
    };
    println!(
        "records={records} range={range} ranges={} equal={} complete={} state={:?} seconds={:.1}",
        report.ranges,
        report.equal_records,
        report.complete,
        report.state,
        started.elapsed().as_secs_f64()
    );
    // Linux only: the most memory this process ever held.
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        for line in status.lines().filter(|l| l.starts_with("VmHWM")) {
            println!("{line}");
        }
    }
}
