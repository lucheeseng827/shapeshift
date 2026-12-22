//! JSON Lines in, a Parquet file out, through shapeshift's engine: the columns are inferred from
//! the first records, each record is pushed through the shaper, and a record that does not fit
//! is counted and skipped instead of stopping the run.
//!
//!     cargo run --release -- <input.jsonl> <output.parquet>

use std::io::{BufRead, BufReader};

use serde_json::Value;
use shapeshift_core::{infer_columns, Compression, PushOutcome, Shaper, Sink};
use shapeshift_parquet::ParquetSink;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let [_, input, output] = args.as_slice() else {
        return Err("usage: embed <input.jsonl> <output.parquet>".into());
    };

    // Read the records. A program of your own could take them from anywhere: a queue, an API.
    let mut records = Vec::new();
    let file = std::fs::File::open(input).map_err(|e| format!("{input}: {e}"))?;
    for line in BufReader::new(file).lines() {
        let line = line?;
        if !line.trim().is_empty() {
            records.push(serde_json::from_str::<Value>(&line)?);
        }
    }

    // Infer the columns from the first 100 records, flattening nested objects into dotted names.
    let columns = infer_columns(records.iter().take(100), true);
    let mut shaper = Shaper::new(columns, false)?; // lenient: a bad row is rejected, not fatal
    let mut sink = ParquetSink::create(output, shaper.schema(), Compression::Snappy)?;

    let (mut written, mut rejected) = (0, 0);
    for record in &records {
        match shaper.push(record)? {
            PushOutcome::Appended => written += 1,
            PushOutcome::Rejected(_) => rejected += 1,
            _ => {} // a `where` or a change feed, which this program sets neither of
        }
        if shaper.pending() >= 10_000 {
            if let Some(batch) = shaper.flush()? {
                sink.write_batch(&batch)?;
            }
        }
    }
    if let Some(batch) = shaper.flush()? {
        sink.write_batch(&batch)?;
    }
    let summary = sink.finish()?;
    println!("{written} row(s) written, {rejected} rejected → {output} ({} bytes)", summary.bytes);
    Ok(())
}
