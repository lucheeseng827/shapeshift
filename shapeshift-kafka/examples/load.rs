//! Write the same records to one or more new topics: the second is a copy of the first that
//! keeps its offsets, made without a copier, for measuring a referee against a broker.
//!
//! ```text
//! cargo run --release -p shapeshift-kafka --features write --example load -- \
//!     BROKERS PARTITIONS RECORDS VALUE_BYTES COMPRESSION TOPIC [TOPIC…]
//! ```
//!
//! Record `n` goes to partition `n % PARTITIONS`, a thousand records a batch: its key is
//! `k<n>`, its value `{"id": n, "pad": "…"}` padded to VALUE_BYTES (with `x`, or with letters and
//! digits that hardly compress when `LOAD_PAD=random`, the same for the same `n` in every run
//! and topic), its time an hour back plus
//! `n` milliseconds (`LOAD_BASE_MS`, when set, is the first record's time instead, so two
//! runs against two clusters write the same records). COMPRESSION is `none`, `gzip` or
//! `snappy`. Each batch must land where the same batch landed before it in every topic (the
//! next offset of a new topic's partition): a batch written twice, a retry after a lost
//! answer, stops it, since the copies would no longer keep each other's offsets. At the end it
//! prints one JSON line: the records and value bytes written to each topic, and how long it
//! took.

use std::time::{Instant, SystemTime, UNIX_EPOCH};

use shapeshift_kafka::{Client, Compression, Config, NewRecord};

fn main() {
    let a: Vec<String> = std::env::args().skip(1).collect();
    if a.len() < 6 {
        eprintln!("usage: load BROKERS PARTITIONS RECORDS VALUE_BYTES COMPRESSION TOPIC [TOPIC…]");
        std::process::exit(2);
    }
    let num = |i: usize| -> u64 { a[i].parse().expect("a number") };
    let (partitions, records, value_bytes) = (num(1) as i32, num(2), num(3) as usize);
    let compression = match a[4].as_str() {
        "none" => Compression::None,
        "gzip" => Compression::Gzip,
        "snappy" => Compression::Snappy,
        other => die(&format!("{other}: none, gzip or snappy")),
    };
    let topics = &a[5..];
    let client = Client::connect(Config::new(a[0].split(',').map(str::to_string)))
        .unwrap_or_else(|e| die(&e.to_string()));
    for t in topics {
        client
            .create_topic(t, partitions, &[])
            .unwrap_or_else(|e| die(&e.to_string()));
    }
    let base = match std::env::var("LOAD_BASE_MS") {
        Ok(v) => v
            .parse()
            .unwrap_or_else(|_| die("LOAD_BASE_MS: a number of milliseconds")),
        Err(_) => {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_millis() as i64)
                - 3_600_000
        }
    };
    let random = std::env::var("LOAD_PAD").as_deref() == Ok("random");
    let record = |n: u64| {
        let head = format!("{{\"id\":{n},\"pad\":\"");
        let pad = value_bytes.saturating_sub(head.len() + 2);
        NewRecord {
            timestamp_ms: base + n as i64,
            key: Some(format!("k{n}").into_bytes()),
            value: Some(format!("{head}{}\"}}", padding(n, pad, random)).into_bytes()),
            headers: Vec::new(),
        }
    };
    let started = Instant::now();
    let mut bytes = 0u64;
    for p in 0..partitions {
        let mine: Vec<u64> = (p as u64..records).step_by(partitions as usize).collect();
        let mut next = 0i64;
        for chunk in mine.chunks(1_000) {
            let batch: Vec<NewRecord> = chunk.iter().map(|&n| record(n)).collect();
            bytes += batch
                .iter()
                .map(|r| r.value.as_ref().map_or(0, |v| v.len()) as u64)
                .sum::<u64>();
            for t in topics {
                let at = client
                    .produce(t, p, &batch, compression)
                    .unwrap_or_else(|e| die(&e.to_string()));
                if at != next {
                    die(&format!(
                        "{t}/{p}: a batch landed at offset {at}, not {next}: one was written \
                         twice (a retry), and the topics no longer keep each other's offsets"
                    ));
                }
            }
            next += batch.len() as i64;
        }
    }
    println!(
        "{{\"records\":{records},\"value_bytes\":{bytes},\"seconds\":{:.1}}}",
        started.elapsed().as_secs_f64()
    );
}

/// `len` characters to pad record `n`'s value with: `x`, or letters and digits from a generator
/// seeded by `n` (SplitMix64), about six bits of entropy each, so a compressor finds little.
fn padding(n: u64, len: usize, random: bool) -> String {
    if !random {
        return "x".repeat(len);
    }
    const CHARS: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    let mut s = n.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x5EED;
    let mut next = || {
        s = s.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = s;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    };
    (0..len)
        .map(|_| CHARS[(next() % CHARS.len() as u64) as usize] as char)
        .collect()
}

fn die(e: &str) -> ! {
    eprintln!("{e}");
    std::process::exit(1)
}
