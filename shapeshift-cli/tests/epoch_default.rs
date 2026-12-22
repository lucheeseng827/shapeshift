//! Epoch-unit transforms and a column's `default:` through the binary: a CSV's epoch seconds
//! landed as instants, an empty field made null and then defaulted, and a default that does
//! not fit its column refused before anything is read.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use arrow_array::{Array, Date32Array, Int64Array, StringArray, TimestampMicrosecondArray};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{json, Value};

fn workdir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("ss-epoch-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    fs::create_dir_all(&d).unwrap();
    d
}

fn spec(d: &Path, shard_default: &str) -> PathBuf {
    let path = d.join("audit.yaml");
    fs::write(
        &path,
        format!(
            "dataset: audit\nschema: strict\nsource: {{ format: csv }}\ncolumns:\n  \
             - {{ name: seq, type: int64, required: true }}\n  \
             - {{ name: at, type: timestamptz, transform: epoch_s }}\n  \
             - {{ name: day, from: at, type: date, transform: epoch_s }}\n  \
             - {{ name: shard, type: string, transform: empty_to_null, default: {shard_default} }}\n\
             output: {{ format: parquet, path: {} }}\n",
            d.join("audit.parquet").display()
        ),
    )
    .unwrap();
    path
}

fn shape(spec: &Path, input: &Path) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args(["shape", "--spec", spec.to_str().unwrap(), "--input"])
        .arg(input)
        .arg("--summary-json")
        .output()
        .unwrap()
}

#[test]
fn epoch_seconds_land_as_instants_and_a_missing_key_takes_its_default() {
    let d = workdir("lands");
    let input = d.join("audit.csv");
    fs::write(
        &input,
        "seq,at,shard\n1,1700000000,eu\n2,1700000000.5,\n3,-1,us\n",
    )
    .unwrap();
    let o = shape(&spec(&d, "main"), &input);
    assert!(
        o.status.success(),
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
    let summary: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(summary["rows"]["out"], json!(3), "{summary}");
    // Read to the microsecond: the second record's half second is kept.
    let f = fs::File::open(d.join("audit.parquet")).unwrap();
    let batches: Vec<_> = ParquetRecordBatchReaderBuilder::try_new(f)
        .unwrap()
        .build()
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let b = &batches[0];
    let col = |name: &str| b.column(b.schema().index_of(name).unwrap()).clone();
    let seq = col("seq");
    let seq = seq.as_any().downcast_ref::<Int64Array>().unwrap();
    let at = col("at");
    let at = at
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    let day = col("day");
    let day = day.as_any().downcast_ref::<Date32Array>().unwrap();
    let shard = col("shard");
    let shard = shard.as_any().downcast_ref::<StringArray>().unwrap();
    let got: Vec<(i64, i64, i32, &str)> = (0..b.num_rows())
        .map(|i| (seq.value(i), at.value(i), day.value(i), shard.value(i)))
        .collect();
    assert_eq!(
        got,
        vec![
            (1, 1_700_000_000_000_000, 19_675, "eu"),
            (2, 1_700_000_000_500_000, 19_675, "main"),
            (3, -1_000_000, -1, "us"),
        ]
    );
    assert!(!shard.is_null(1));
    fs::remove_dir_all(&d).ok();
}

#[test]
fn a_default_that_does_not_fit_its_column_is_refused_before_a_row_is_read() {
    let d = workdir("refused");
    let input = d.join("audit.csv");
    fs::write(&input, "seq,at,shard\n1,1700000000,eu\n").unwrap();
    let spec = d.join("bad.yaml");
    fs::write(
        &spec,
        format!(
            "dataset: audit\nsource: {{ format: csv }}\ncolumns:\n  \
             - {{ name: seq, type: int64, default: none }}\n\
             output: {{ format: parquet, path: {} }}\n",
            d.join("audit.parquet").display()
        ),
    )
    .unwrap();
    let o = shape(&spec, &input);
    assert!(!o.status.success());
    // `--summary-json` writes the refusal as a document on stdout: a spec error, by the column.
    let summary: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(summary["ok"], json!(false), "{summary}");
    assert_eq!(summary["error"]["kind"], json!("spec"), "{summary}");
    // The column and its default, as the spec is read; why the default is no int64 is the
    // coercion's own text, after it.
    let message = summary["error"]["message"]
        .as_str()
        .unwrap_or_else(|| panic!("no error message: {summary}"));
    assert!(
        message.starts_with("spec error: column `seq`: its default \"none\" is no int64: "),
        "{summary}"
    );
    assert!(!d.join("audit.parquet").exists());
    fs::remove_dir_all(&d).ok();
}
