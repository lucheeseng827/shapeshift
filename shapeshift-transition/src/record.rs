//! A record, and what makes two records the same.

use sha2::{Digest as _, Sha256};

/// A SHA-256.
pub type Digest = [u8; 32];

/// One record of a log, as a consumer reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    /// Its position in its partition.
    pub offset: i64,
    /// Its timestamp, in milliseconds since the epoch.
    pub timestamp_ms: i64,
    /// Its key; `None` is a null key, which is not an empty one.
    pub key: Option<Vec<u8>>,
    /// Its value; `None` is a null value (a tombstone).
    pub value: Option<Vec<u8>>,
    /// Its headers, in order. A header's value may be null.
    pub headers: Vec<(String, Option<Vec<u8>>)>,
}

/// The part of a record that differs from its counterpart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Part {
    Key,
    Value,
    Headers,
    Timestamp,
}

impl Part {
    pub fn name(self) -> &'static str {
        match self {
            Part::Key => "key",
            Part::Value => "value",
            Part::Headers => "headers",
            Part::Timestamp => "timestamp",
        }
    }
}

fn put(h: &mut Sha256, tag: u8, bytes: Option<&[u8]>) {
    h.update([tag]);
    match bytes {
        None => h.update([0u8]),
        Some(b) => {
            h.update([1u8]);
            h.update((b.len() as u64).to_be_bytes());
            h.update(b);
        }
    }
}

impl Record {
    /// The digest of what a copy must preserve: the key, the value, the headers in order,
    /// and the timestamp when `with_timestamp`. The offset is not part of it: a copy that
    /// keeps offsets is compared offset by offset, and one that does not has other offsets.
    ///
    /// Every field is tagged and length-prefixed, and null is told from empty, so no two
    /// different records share an encoding.
    pub fn digest(&self, with_timestamp: bool) -> Digest {
        let mut h = Sha256::new();
        put(&mut h, b'k', self.key.as_deref());
        put(&mut h, b'v', self.value.as_deref());
        h.update(b"h");
        h.update((self.headers.len() as u64).to_be_bytes());
        for (name, value) in &self.headers {
            put(&mut h, b'n', Some(name.as_bytes()));
            put(&mut h, b'w', value.as_deref());
        }
        if with_timestamp {
            h.update(b"t");
            h.update(self.timestamp_ms.to_be_bytes());
        }
        h.finalize().into()
    }

    /// The first part in which `self` and `other` differ, or `None` when a copy of one is
    /// the other.
    pub fn first_difference(&self, other: &Record, with_timestamp: bool) -> Option<Part> {
        if self.key != other.key {
            Some(Part::Key)
        } else if self.value != other.value {
            Some(Part::Value)
        } else if self.headers != other.headers {
            Some(Part::Headers)
        } else if with_timestamp && self.timestamp_ms != other.timestamp_ms {
            Some(Part::Timestamp)
        } else {
            None
        }
    }

    /// The schema id of a value written with a schema registry's framing: a zero byte, then
    /// the id as four big-endian bytes.
    pub fn schema_id(&self) -> Option<u32> {
        match self.value.as_deref() {
            Some([0, a, b, c, d, ..]) => Some(u32::from_be_bytes([*a, *b, *c, *d])),
            _ => None,
        }
    }
}

/// Lowercase hex.
pub fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(s, "{b:02x}");
    }
    s
}

/// The SHA-256 of `bytes`.
pub fn sha256(bytes: &[u8]) -> Digest {
    Sha256::digest(bytes).into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec() -> Record {
        Record {
            offset: 7,
            timestamp_ms: 1_700_000_000_000,
            key: Some(b"k1".to_vec()),
            value: Some(b"v1".to_vec()),
            headers: vec![("h".into(), Some(b"x".to_vec()))],
        }
    }

    #[test]
    fn sha256_matches_the_published_vector() {
        assert_eq!(
            hex(&sha256(b"abc")),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn the_digest_ignores_the_offset_and_nothing_else() {
        let a = rec();
        let mut b = rec();
        b.offset = 99;
        assert_eq!(a.digest(true), b.digest(true));

        for change in 0..5 {
            let mut c = rec();
            match change {
                0 => c.key = Some(b"k2".to_vec()),
                1 => c.value = Some(b"v2".to_vec()),
                2 => c.headers[0].1 = Some(b"y".to_vec()),
                3 => c.headers.push(("h2".into(), None)),
                _ => c.timestamp_ms += 1,
            }
            assert_ne!(a.digest(true), c.digest(true), "change {change}");
        }
    }

    #[test]
    fn the_timestamp_can_be_left_out() {
        let a = rec();
        let mut b = rec();
        b.timestamp_ms += 5;
        assert_eq!(a.digest(false), b.digest(false));
        assert_eq!(a.first_difference(&b, false), None);
        assert_eq!(a.first_difference(&b, true), Some(Part::Timestamp));
    }

    #[test]
    fn null_is_not_empty_and_fields_do_not_run_together() {
        let mut a = rec();
        let mut b = rec();
        a.value = None;
        b.value = Some(Vec::new());
        assert_ne!(a.digest(true), b.digest(true));

        // "ab" + "c" against "a" + "bc": the lengths keep them apart.
        let mut c = rec();
        let mut d = rec();
        c.key = Some(b"ab".to_vec());
        c.value = Some(b"c".to_vec());
        d.key = Some(b"a".to_vec());
        d.value = Some(b"bc".to_vec());
        assert_ne!(c.digest(true), d.digest(true));
    }

    #[test]
    fn a_schema_id_is_read_from_the_registry_framing() {
        let mut r = rec();
        r.value = Some(vec![0, 0, 0, 1, 44, b'x']);
        assert_eq!(r.schema_id(), Some(300));
        r.value = Some(b"{\"a\":1}".to_vec());
        assert_eq!(r.schema_id(), None);
        r.value = None;
        assert_eq!(r.schema_id(), None);
    }
}
