//! Batches the Java client wrote, read with no broker.
//!
//! Each file under `tests/fixtures/` is a log segment that Kafka 3.9.2 kept for a topic the
//! Java console producer wrote in one codec: the batches as they cross the wire. The three
//! records are the same in every file:
//!
//! ```text
//! trace:t1,empty:<TAB>k1:{"id":1}
//! trace:t2<TAB>k2:{"id":2,"text":"abab…"}      (400 characters of "ab")
//! h:x<TAB>k3:último ✓
//! ```

use shapeshift_kafka::batch::{decode, Compression};
use shapeshift_kafka::TimestampType;

fn fixture(codec: &str) -> Vec<u8> {
    let path = format!(
        "{}/tests/fixtures/java-{codec}.batches",
        env!("CARGO_MANIFEST_DIR")
    );
    std::fs::read(&path).unwrap_or_else(|e| panic!("{path}: {e}"))
}

fn bytes(s: &str) -> Option<Vec<u8>> {
    Some(s.as_bytes().to_vec())
}

#[test]
fn what_the_java_client_wrote_reads_back_in_every_codec() {
    for (codec, want) in [
        ("none", Compression::None),
        ("gzip", Compression::Gzip),
        ("snappy", Compression::Snappy),
        ("lz4", Compression::Lz4),
        ("zstd", Compression::Zstd),
    ] {
        let batches = decode(&fixture(codec)).unwrap();
        assert_eq!(batches.len(), 1, "{codec}");
        let b = &batches[0];
        assert_eq!(b.compression, want);
        assert_eq!((b.base_offset, b.last_offset), (0, 2));
        let r = &b.records;
        assert_eq!(r.len(), 3, "{codec}");
        assert_eq!(r.iter().map(|r| r.offset).collect::<Vec<_>>(), [0, 1, 2]);
        assert!(r.iter().all(|r| r.timestamp_type == TimestampType::Create));
        assert!(r[0].timestamp_ms <= r[1].timestamp_ms && r[1].timestamp_ms <= r[2].timestamp_ms);

        assert_eq!(r[0].key, bytes("k1"));
        assert_eq!(r[0].value, bytes(r#"{"id":1}"#));
        assert_eq!(
            r[0].headers,
            vec![("trace".into(), bytes("t1")), ("empty".into(), bytes(""))]
        );
        assert_eq!(r[1].key, bytes("k2"));
        let text = "ab".repeat(200);
        assert_eq!(r[1].value, bytes(&format!(r#"{{"id":2,"text":"{text}"}}"#)));
        assert_eq!(r[1].headers, vec![("trace".into(), bytes("t2"))]);
        assert_eq!(r[2].key, bytes("k3"));
        assert_eq!(r[2].value, bytes("último ✓"));
        assert_eq!(r[2].headers, vec![("h".into(), bytes("x"))]);
    }
}
