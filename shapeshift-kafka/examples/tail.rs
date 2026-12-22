//! Print a partition's records, one line each: offset, timestamp, key, value and headers,
//! bytes shown as text where they are UTF-8 and as hex where not.
//!
//! ```text
//! cargo run -p shapeshift-kafka --example tail -- BROKERS TOPIC [PARTITION] [FROM] [MAX]
//! ```

use shapeshift_kafka::{Client, Config, Isolation};

fn show(b: &Option<Vec<u8>>) -> String {
    match b {
        None => "null".into(),
        Some(b) => match std::str::from_utf8(b) {
            Ok(s) => format!("{s:?}"),
            Err(_) => b.iter().map(|x| format!("{x:02x}")).collect(),
        },
    }
}

fn main() {
    let a: Vec<String> = std::env::args().skip(1).collect();
    if a.len() < 2 {
        eprintln!("usage: tail BROKERS TOPIC [PARTITION] [FROM] [MAX]");
        std::process::exit(2);
    }
    let num = |i: usize, d: i64| a.get(i).map_or(d, |s| s.parse().expect("a number"));
    let client = match Client::connect(Config::new(a[0].split(',').map(str::to_string))) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(1);
        }
    };
    let (partition, from, max) = (num(2, 0) as i32, num(3, 0), num(4, 100) as usize);
    match client.read(&a[1], partition, from, max, Isolation::Committed) {
        Ok(records) => {
            for r in records {
                let headers: Vec<String> = r
                    .headers
                    .iter()
                    .map(|(k, v)| format!("{k}={}", show(v)))
                    .collect();
                println!(
                    "{} {} {:?} key={} value={} headers=[{}]",
                    r.offset,
                    r.timestamp_ms,
                    r.timestamp_type,
                    show(&r.key),
                    show(&r.value),
                    headers.join(", ")
                );
            }
        }
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(1);
        }
    }
}
