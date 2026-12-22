//! Produce JSON records to a topic at a steady rate, with a burst on top: the load a feed
//! soak puts on a table that follows the topic.
//!
//! ```text
//! cargo run -p shapeshift-kafka --features write --example steady -- \
//!     BROKERS TOPIC PARTITIONS RATE SECONDS [BURST_RATE BURST_AT BURST_FOR]
//! ```
//!
//! It creates TOPIC with PARTITIONS partitions (a topic that exists already is used as it is,
//! with its own partitions), then for SECONDS appends RATE records a second, and BURST_RATE more
//! a second from BURST_AT for BURST_FOR seconds. Ten times a second it appends what the
//! schedule owes by then, a batch to each partition in turn, so a late tick catches up instead
//! of losing its share. Each record is `{"id": n, "status": …, "amount": …, "sent_ms": …}` with
//! `n` counting from 0 and the record stamped when it is sent.
//!
//! Once a second it prints one JSON line, `{"t": …, "unix_ms": …, "produced": …}`: how many
//! records every partition has acknowledged by then, which a measurement joins with when a
//! table had them. At the end, one more: how many it produced, in how many seconds.

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use shapeshift_kafka::{Client, Compression, Config, NewRecord};

fn main() {
    let a: Vec<String> = std::env::args().skip(1).collect();
    if a.len() != 5 && a.len() != 8 {
        eprintln!(
            "usage: steady BROKERS TOPIC PARTITIONS RATE SECONDS [BURST_RATE BURST_AT BURST_FOR]"
        );
        std::process::exit(2);
    }
    let num = |i: usize| -> f64 { a.get(i).map_or(0.0, |s| s.parse().expect("a number")) };
    let (partitions, rate, seconds) = (num(2) as i32, num(3), num(4));
    let (burst, burst_at, burst_for) = (num(5), num(6), num(7));
    let client = Client::connect(Config::new(a[0].split(',').map(str::to_string)))
        .unwrap_or_else(|e| die(&e.to_string()));
    let topic = &a[1];
    match client.create_topic(topic, partitions, &[]) {
        Ok(()) => {}
        // Made beforehand, with its own replication: used as it is.
        Err(shapeshift_kafka::Error::Kafka { code: 36, .. }) => {}
        Err(e) => die(&e.to_string()),
    }
    let partitions = client
        .partitions(topic)
        .ok()
        .flatten()
        .map_or(partitions, |p| p.len() as i32);
    let unix_ms = || {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as i64)
    };

    // What the schedule owes `t` seconds in: the steady rate, and the burst's share so far.
    let owed = |t: f64| {
        let t = t.min(seconds);
        let in_burst = (t - burst_at).clamp(0.0, burst_for);
        (rate * t + burst * in_burst) as u64
    };
    let start = Instant::now();
    let mut produced = 0u64;
    let mut next = 0i32;
    let mut said = -1i64;
    loop {
        let t = start.elapsed().as_secs_f64();
        if t as i64 > said {
            said = t as i64;
            println!(
                "{{\"t\":{t:.3},\"unix_ms\":{},\"produced\":{produced}}}",
                unix_ms()
            );
        }
        let due = owed(t);
        let n = due - produced;
        if n > 0 {
            // Spread over the partitions, a batch each, in turn.
            let per = n.div_ceil(partitions as u64);
            let mut left = n;
            while left > 0 {
                let take = per.min(left);
                let now = unix_ms();
                let records: Vec<NewRecord> = (produced..produced + take)
                    .map(|id| NewRecord {
                        timestamp_ms: now,
                        key: Some(format!("k{id}").into_bytes()),
                        value: Some(
                            format!(
                                "{{\"id\":{id},\"status\":\"{}\",\"amount\":{},\"sent_ms\":{now}}}",
                                ["paid", "open", "void"][(id % 3) as usize],
                                id % 1_000
                            )
                            .into_bytes(),
                        ),
                        headers: Vec::new(),
                    })
                    .collect();
                client
                    .produce(topic, next, &records, Compression::None)
                    .unwrap_or_else(|e| die(&e.to_string()));
                produced += take;
                left -= take;
                next = (next + 1) % partitions;
            }
        }
        if t >= seconds {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    println!(
        "{{\"t\":{:.3},\"unix_ms\":{},\"produced\":{produced}}}",
        start.elapsed().as_secs_f64(),
        unix_ms()
    );
    println!(
        "{{\"produced\":{produced},\"seconds\":{:.1}}}",
        start.elapsed().as_secs_f64()
    );
}

fn die(e: &str) -> ! {
    eprintln!("{e}");
    std::process::exit(1)
}
