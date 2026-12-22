//! A byte ceiling on one record, for the readers whose records are not lines.
//!
//! The JSON readers refuse a record past [`crate::source::DEFAULT_MAX_LINE`] before they
//! buffer it. CSV and XML parsers buffer inside their own crates (a quoted field that never
//! closes, one enormous text node), so the ceiling sits under them instead: the input is
//! read through [`Capped`], which counts what has been taken, and the reader moves the mark
//! forward at every record boundary. Past the ceiling since the last mark, the next read
//! fails, and the run with it, instead of the process growing until it is killed.

use std::io::{self, BufRead, Read};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// The input, counted. `mark` is the byte offset of the current record's start, set by
/// the reader that owns the parser.
pub(crate) struct Capped<R> {
    inner: R,
    consumed: u64,
    mark: Arc<AtomicU64>,
    limit: u64,
    what: &'static str,
}

impl<R> Capped<R> {
    /// `inner`, failing once more than `limit` bytes pass without the mark moving. `what`
    /// names a record in the error ("a CSV row", "an XML record").
    pub(crate) fn new(inner: R, limit: u64, what: &'static str) -> (Self, Arc<AtomicU64>) {
        let mark = Arc::new(AtomicU64::new(0));
        (
            Capped {
                inner,
                consumed: 0,
                mark: mark.clone(),
                limit,
                what,
            },
            mark,
        )
    }

    fn check(&self) -> io::Result<()> {
        let since = self
            .consumed
            .saturating_sub(self.mark.load(Ordering::Relaxed));
        if since > self.limit {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "{} runs past {} bytes, the most one record may have (an unclosed quote, or a \
                     record path that matches too much?)",
                    self.what, self.limit
                ),
            ));
        }
        Ok(())
    }
}

impl<R: Read> Read for Capped<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.check()?;
        let n = self.inner.read(buf)?;
        self.consumed += n as u64;
        Ok(n)
    }
}

impl<R: BufRead> BufRead for Capped<R> {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        self.check()?;
        self.inner.fill_buf()
    }

    fn consume(&mut self, amt: usize) {
        self.consumed += amt as u64;
        self.inner.consume(amt);
    }
}

/// The bytes of text a registered record may decode to for each value it may: its strings and
/// their base64, and the field names copied into every message or record of a type. The names
/// are most of it: a `boolean` of a 70-character name is 70 bytes of text for its one byte,
/// and a sparse message of a hundred fields, a few of them written, some 400.
pub(crate) const TEXT_PER_VALUE: u64 = 16;

/// However short a registered record is, it may decode to as much as one this many bytes long:
/// a wide message's defaults are no amplification worth refusing.
pub(crate) const LEAST_BYTES: u64 = 1024;

/// The most values and text a registered record (a Kafka value or key a schema registry frames)
/// of `len` bytes may decode to: `per_byte` values for each byte (`registry.values_per_byte`,
/// 64 unless the spec says), and [`TEXT_PER_VALUE`] bytes of text for each value; as much as
/// [`LEAST_BYTES`] would, however short it is; and never more than the reader's own ceilings,
/// `most_values` and `most_text`. At 64: 65,536 values and 1 MiB at least.
///
/// A value can take no bytes (a field's default, an empty message or record), and each is tens
/// of bytes in memory, so a few bytes could otherwise ask for millions. A value read from the
/// bytes takes one at least, and a sparse message of a hundred fields, a few of them written,
/// is some 20 a byte; messages of a wider type, a field or two of each written, can be more
/// than 64, and want more.
pub(crate) fn registered(
    len: usize,
    per_byte: u32,
    most_values: u64,
    most_text: u64,
) -> (u64, u64) {
    let values = (len as u64)
        .max(LEAST_BYTES)
        .saturating_mul(u64::from(per_byte));
    (
        values.min(most_values),
        values.saturating_mul(TEXT_PER_VALUE).min(most_text),
    )
}

/// What a registered record's refusal adds where its length held it ([`registered`]), not the
/// reader's own ceiling: the setting that did, which a record of wide messages may need raised.
pub(crate) fn held(len: usize, per_byte: u32, most: u64, ceiling: u64) -> String {
    if most < ceiling {
        format!(
            ", the most a record of {len} bytes may decode to at \
             `source.kafka.registry.values_per_byte: {per_byte}`"
        )
    } else {
        String::new()
    }
}
