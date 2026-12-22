//! Record batches, message format v2 (Kafka 0.11 and later): what a fetch returns and a
//! produce sends.
//!
//! A batch is a 61-byte header (offsets, CRC-32C, attributes, timestamps, the producer) and
//! its records, which may be compressed together. This module reads none, gzip, snappy (both
//! the framing the Java client writes and a bare block), lz4 (LZ4's frame format) and zstd,
//! each in pure Rust, and none inflated past a bound. A batch it cannot decode fails the
//! read: a run never reads one as if it were empty.

use std::io::Read;

#[cfg(any(test, feature = "write"))]
use crate::wire::Writer;
use crate::wire::{crc32c, Reader};
use crate::{Error, Result};

/// Bytes a batch's header takes before its records.
const HEADER: usize = 61;
/// Where the CRC's coverage starts: the attributes.
const CRC_FROM: usize = 21;
/// The most a batch's records may inflate to. A larger one is refused, not read.
const MOST_INFLATED: usize = 256 << 20;

/// How a record's timestamp was set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimestampType {
    /// By the producer.
    Create,
    /// By the broker, when it appended the batch (`message.timestamp.type=LogAppendTime`).
    LogAppend,
}

/// One record, as a consumer sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub offset: i64,
    pub timestamp_ms: i64,
    pub timestamp_type: TimestampType,
    /// `None` is a null key, which is not an empty one.
    pub key: Option<Vec<u8>>,
    /// `None` is a null value: a tombstone.
    pub value: Option<Vec<u8>>,
    /// In order. A header's value may be null.
    pub headers: Vec<(String, Option<Vec<u8>>)>,
}

/// What a control batch marks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Control {
    /// The end of an aborted transaction.
    Abort,
    /// The end of a committed one.
    Commit,
    /// A control record of a type this client does not know.
    Other(i16),
}

/// How a batch's records are compressed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compression {
    None,
    Gzip,
    Snappy,
    Lz4,
    Zstd,
}

impl Compression {
    fn of(attributes: i16) -> Result<Compression> {
        Ok(match attributes & 0x07 {
            0 => Compression::None,
            1 => Compression::Gzip,
            2 => Compression::Snappy,
            3 => Compression::Lz4,
            4 => Compression::Zstd,
            n => return Err(Error::Protocol(format!("a batch names compression {n}"))),
        })
    }
    #[cfg(any(test, feature = "write"))]
    fn code(self) -> i16 {
        match self {
            Compression::None => 0,
            Compression::Gzip => 1,
            Compression::Snappy => 2,
            Compression::Lz4 => 3,
            Compression::Zstd => 4,
        }
    }
}

/// One decoded batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Batch {
    pub base_offset: i64,
    /// The offset of its last record. A batch whose records were all compacted away still
    /// covers its offsets.
    pub last_offset: i64,
    pub producer_id: i64,
    pub transactional: bool,
    /// Set for a control batch, which carries no records a consumer sees.
    pub control: Option<Control>,
    pub compression: Compression,
    /// Empty for a control batch.
    pub records: Vec<Record>,
}

/// Decode the batches in a fetch's records. A batch cut off at the end (the broker fills a
/// response up to its size, not to a batch's end) is left for the next fetch.
pub fn decode(bytes: &[u8]) -> Result<Vec<Batch>> {
    let mut out = Vec::new();
    let mut rest = bytes;
    while rest.len() >= 12 {
        let mut head = Reader::new(rest);
        let base_offset = head.i64()?;
        let length = head.i32()?;
        if length < 0 {
            return Err(Error::Protocol(format!("a batch of length {length}")));
        }
        let whole = 12 + length as usize;
        if whole > rest.len() {
            break;
        }
        out.push(decode_one(base_offset, &rest[..whole])?);
        rest = &rest[whole..];
    }
    Ok(out)
}

fn decode_one(base_offset: i64, b: &[u8]) -> Result<Batch> {
    if b.len() < HEADER {
        return Err(Error::Protocol(format!(
            "a batch at offset {base_offset} is {} bytes, shorter than its header",
            b.len()
        )));
    }
    let magic = b[16] as i8;
    if magic != 2 {
        return Err(Error::Unsupported(format!(
            "the batch at offset {base_offset} is in message format v{magic}; this client reads \
             v2 (Kafka 0.11 and later)"
        )));
    }
    let mut r = Reader::new(&b[17..]);
    let crc = r.u32()?;
    let actual = crc32c(&b[CRC_FROM..]);
    if crc != actual {
        return Err(Error::Protocol(format!(
            "the batch at offset {base_offset} fails its CRC (it says {crc:08x}, its bytes give \
             {actual:08x})"
        )));
    }
    let attributes = r.i16()?;
    let last_offset_delta = r.i32()?;
    let base_timestamp = r.i64()?;
    let max_timestamp = r.i64()?;
    let producer_id = r.i64()?;
    let _producer_epoch = r.i16()?;
    let _base_sequence = r.i32()?;
    let count = r.i32()?;
    let compression = Compression::of(attributes)?;
    let timestamp_type = if attributes & 0x08 != 0 {
        TimestampType::LogAppend
    } else {
        TimestampType::Create
    };
    let transactional = attributes & 0x10 != 0;
    let is_control = attributes & 0x20 != 0;
    if count < 0 {
        return Err(Error::Protocol(format!(
            "the batch at offset {base_offset} counts {count} records"
        )));
    }

    let payload = &b[HEADER..];
    let inflated;
    let body: &[u8] = match compression {
        Compression::None => payload,
        Compression::Gzip => {
            inflated = gunzip(payload)?;
            &inflated
        }
        Compression::Snappy => {
            inflated = unsnappy(payload)?;
            &inflated
        }
        Compression::Lz4 => {
            inflated = unlz4(payload, MOST_INFLATED)?;
            &inflated
        }
        Compression::Zstd => {
            inflated = unzstd(payload, MOST_INFLATED)?;
            &inflated
        }
    };

    let mut r = Reader::new(body);
    let mut records = Vec::with_capacity((count as usize).min(body.len()));
    for _ in 0..count {
        records.push(record(
            &mut r,
            base_offset,
            base_timestamp,
            max_timestamp,
            timestamp_type,
        )?);
    }
    let control = if is_control {
        let kind = records
            .first()
            .and_then(|rec| rec.key.as_deref())
            .filter(|k| k.len() >= 4)
            .map(|k| i16::from_be_bytes([k[2], k[3]]));
        records.clear();
        Some(match kind {
            Some(0) => Control::Abort,
            Some(1) => Control::Commit,
            Some(n) => Control::Other(n),
            None => Control::Other(-1),
        })
    } else {
        None
    };
    Ok(Batch {
        base_offset,
        last_offset: base_offset + i64::from(last_offset_delta),
        producer_id,
        transactional,
        control,
        compression,
        records,
    })
}

fn record(
    r: &mut Reader<'_>,
    base_offset: i64,
    base_timestamp: i64,
    max_timestamp: i64,
    timestamp_type: TimestampType,
) -> Result<Record> {
    let length = r.varint()?;
    if length < 0 {
        return Err(Error::Protocol(format!("a record of length {length}")));
    }
    let mut r = Reader::new(r.take(length as usize)?);
    let _attributes = r.i8()?;
    let timestamp_delta = r.varlong()?;
    let offset_delta = r.varint()?;
    let key = sized(&mut r)?;
    let value = sized(&mut r)?;
    let n = r.varint()?;
    if n < 0 || n as usize > r.remaining() {
        return Err(Error::Protocol(format!("a record with {n} header(s)")));
    }
    let mut headers = Vec::with_capacity(n as usize);
    for _ in 0..n {
        let name =
            sized(&mut r)?.ok_or_else(|| Error::Protocol("a header with a null name".into()))?;
        headers.push((String::from_utf8_lossy(&name).into_owned(), sized(&mut r)?));
    }
    Ok(Record {
        offset: base_offset + i64::from(offset_delta),
        // With LogAppendTime the broker's time is the batch's, and every record takes it.
        timestamp_ms: match timestamp_type {
            TimestampType::LogAppend => max_timestamp,
            TimestampType::Create => base_timestamp + timestamp_delta,
        },
        timestamp_type,
        key,
        value,
        headers,
    })
}

/// A varint length (-1 for null), then that many bytes.
fn sized(r: &mut Reader<'_>) -> Result<Option<Vec<u8>>> {
    let n = r.varint()?;
    if n < 0 {
        return Ok(None);
    }
    Ok(Some(r.take(n as usize)?.to_vec()))
}

fn gunzip(data: &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    flate2::read::MultiGzDecoder::new(data)
        .take(MOST_INFLATED as u64 + 1)
        .read_to_end(&mut out)
        .map_err(|e| Error::Protocol(format!("a gzip batch does not inflate: {e}")))?;
    too_large(out.len())?;
    Ok(out)
}

/// LZ4's frame format, which Kafka writes for an lz4 batch (KIP-57): one frame or more, each
/// with its own checksums, which are checked. A frame's blocks are at most 4 MiB, so the decoder
/// holds no more than one block and the 64 KiB a linked block looks back on.
fn unlz4(data: &[u8], most: usize) -> Result<Vec<u8>> {
    let bad = |e: String| Error::Protocol(format!("an lz4 batch does not inflate: {e}"));
    let mut out = Vec::new();
    let mut decoder = lz4_flex::frame::FrameDecoder::new(data);
    // A read ends at a frame's end: read on, a frame at a time, until the input is used.
    loop {
        let before = decoder.get_ref().len();
        let room = (most + 1).saturating_sub(out.len()) as u64;
        (&mut decoder)
            .take(room)
            .read_to_end(&mut out)
            .map_err(|e| bad(e.to_string()))?;
        larger_than(out.len(), most)?;
        let left = decoder.get_ref().len();
        if left == 0 {
            return Ok(out);
        }
        if left >= before {
            return Err(bad("a frame that reads as no bytes".into()));
        }
    }
}

/// The most window a zstd frame may ask its decoder to keep: 128 MiB, the most any zstd
/// compression level writes (level 22's window log is 27). The decoder keeps what it inflates
/// until it holds a window's worth, and hands out none of it before then, so a header asking
/// for more (which a hostile or broken batch could) would have it hold the whole frame inflated,
/// whatever the batch's bound.
const MOST_ZSTD_WINDOW: u64 = 128 << 20;

/// What a zstd frame's header (RFC 8878 §3.1.1.1) says of its window: its size, and whether the
/// frame is one segment, whose window is its whole content. `None` for anything that is not a
/// zstd frame's header; the decoder says what is wrong with it.
fn zstd_window(frame: &[u8]) -> Option<(u64, bool)> {
    if frame.len() < 6 || frame[..4] != [0x28, 0xB5, 0x2F, 0xFD] {
        return None;
    }
    let descriptor = frame[4];
    if descriptor & 0x20 == 0 {
        // A window descriptor: an exponent and an eighth's mantissa.
        let wd = frame[5];
        let base = 1u64 << (10 + u32::from(wd >> 3));
        return Some((base + base / 8 * u64::from(wd & 7), false));
    }
    // One segment: the window is the content size, after the dictionary id.
    let dict = [0usize, 1, 2, 4][usize::from(descriptor & 3)];
    let size = [1usize, 2, 4, 8][usize::from(descriptor >> 6)];
    let field = frame.get(5 + dict..5 + dict + size)?;
    let mut le = [0u8; 8];
    le[..size].copy_from_slice(field);
    let content = u64::from_le_bytes(le);
    Some((if size == 2 { content + 256 } else { content }, true))
}

/// zstd frames, one after another (a producer writes one; a broker that recompresses may
/// write several), each read in turn and none past the bound. A frame whose window is larger
/// than [`MOST_ZSTD_WINDOW`], or which is one segment larger than the bound, is refused from its
/// header, before anything is inflated.
fn unzstd(data: &[u8], most: usize) -> Result<Vec<u8>> {
    let bad = |e: String| Error::Protocol(format!("a zstd batch does not inflate: {e}"));
    let mut out = Vec::new();
    let mut rest = data;
    while !rest.is_empty() {
        match zstd_window(rest) {
            Some((window, _)) if window > MOST_ZSTD_WINDOW => {
                return Err(Error::Unsupported(format!(
                    "a zstd frame asks for a {} MiB window; this client decodes windows of up \
                     to {} MiB, the most any zstd level writes",
                    window >> 20,
                    MOST_ZSTD_WINDOW >> 20
                )));
            }
            Some((content, true)) => {
                larger_than(out.len().saturating_add(content as usize), most)?;
            }
            _ => {}
        }
        let before = rest.len();
        let decoder =
            ruzstd::decoding::StreamingDecoder::new(&mut rest).map_err(|e| bad(e.to_string()))?;
        let room = (most + 1).saturating_sub(out.len()) as u64;
        decoder
            .take(room)
            .read_to_end(&mut out)
            .map_err(|e| bad(e.to_string()))?;
        larger_than(out.len(), most)?;
        // A frame is read whole or the read fails; one that took nothing would never end.
        if rest.len() >= before {
            return Err(bad("a frame that reads as no bytes".into()));
        }
    }
    Ok(out)
}

/// The framing the Java client's snappy writes: a magic, two versions, then blocks each led
/// by its length.
const XERIAL: [u8; 8] = [0x82, b'S', b'N', b'A', b'P', b'P', b'Y', 0];

fn unsnappy(data: &[u8]) -> Result<Vec<u8>> {
    let bad = |e: snap::Error| Error::Protocol(format!("a snappy batch does not inflate: {e}"));
    let block = |b: &[u8], out: &mut Vec<u8>| -> Result<()> {
        too_large(out.len() + snap::raw::decompress_len(b).map_err(bad)?)?;
        out.extend(snap::raw::Decoder::new().decompress_vec(b).map_err(bad)?);
        Ok(())
    };
    let mut out = Vec::new();
    if data.len() >= 16 && data[..8] == XERIAL {
        let mut r = Reader::new(&data[16..]);
        while r.remaining() > 0 {
            let n = r.i32()?;
            if n < 0 {
                return Err(Error::Protocol(format!("a snappy block of length {n}")));
            }
            block(r.take(n as usize)?, &mut out)?;
        }
    } else {
        block(data, &mut out)?;
    }
    Ok(out)
}

fn too_large(n: usize) -> Result<()> {
    larger_than(n, MOST_INFLATED)
}

fn larger_than(n: usize, most: usize) -> Result<()> {
    if n > most {
        return Err(Error::Unsupported(format!(
            "a batch inflates past {} MiB",
            most >> 20
        )));
    }
    Ok(())
}

/// A record to produce.
#[cfg(any(test, feature = "write"))]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NewRecord {
    pub timestamp_ms: i64,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub headers: Vec<(String, Option<Vec<u8>>)>,
}

/// Who writes a batch: no producer (`None`), or a transactional one at its next sequence.
#[cfg(any(test, feature = "write"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Producer {
    pub id: i64,
    pub epoch: i16,
    pub sequence: i32,
    pub transactional: bool,
}

/// Encode one batch of `records`, its offsets from 0 (the broker assigns them).
#[cfg(any(test, feature = "write"))]
pub fn encode(
    records: &[NewRecord],
    compression: Compression,
    producer: Option<Producer>,
) -> Result<Vec<u8>> {
    if records.is_empty() {
        return Err(Error::Config("a batch needs a record at least".into()));
    }
    let base_timestamp = records[0].timestamp_ms;
    let max_timestamp = records.iter().map(|r| r.timestamp_ms).max().expect("one");
    let mut body = Writer::new();
    for (i, rec) in records.iter().enumerate() {
        let mut r = Writer::new();
        r.i8(0)
            .varlong(rec.timestamp_ms - base_timestamp)
            .varint(i as i32);
        let put = |r: &mut Writer, b: &Option<Vec<u8>>| match b {
            Some(b) => {
                r.varint(b.len() as i32).raw(b);
            }
            None => {
                r.varint(-1);
            }
        };
        put(&mut r, &rec.key);
        put(&mut r, &rec.value);
        r.varint(rec.headers.len() as i32);
        for (name, value) in &rec.headers {
            r.varint(name.len() as i32).raw(name.as_bytes());
            put(&mut r, value);
        }
        body.varint(r.buf.len() as i32).raw(&r.buf);
    }
    let enc = |e: &dyn std::fmt::Display| Error::Protocol(format!("encoding a batch: {e}"));
    let payload = match compression {
        Compression::None => body.buf,
        Compression::Gzip => {
            use std::io::Write;
            let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            e.write_all(&body.buf).map_err(|x| enc(&x))?;
            e.finish().map_err(|x| enc(&x))?
        }
        Compression::Snappy => {
            let mut w = Writer::new();
            w.raw(&XERIAL).i32(1).i32(1);
            for chunk in body.buf.chunks(32 << 10) {
                let block = snap::raw::Encoder::new()
                    .compress_vec(chunk)
                    .map_err(|x| enc(&x))?;
                w.bytes(&block);
            }
            w.buf
        }
        Compression::Lz4 => {
            use std::io::Write;
            let mut e = lz4_flex::frame::FrameEncoder::new(Vec::new());
            e.write_all(&body.buf).map_err(|x| enc(&x))?;
            e.finish().map_err(|x| enc(&x))?
        }
        Compression::Zstd => ruzstd::encoding::compress_to_vec(
            body.buf.as_slice(),
            ruzstd::encoding::CompressionLevel::Fastest,
        ),
    };
    let (id, epoch, sequence, transactional) = match producer {
        Some(p) => (p.id, p.epoch, p.sequence, p.transactional),
        None => (-1, -1, -1, false),
    };
    let attributes = compression.code() | if transactional { 0x10 } else { 0 };

    let mut tail = Writer::new();
    tail.i16(attributes)
        .i32(records.len() as i32 - 1)
        .i64(base_timestamp)
        .i64(max_timestamp)
        .i64(id)
        .i16(epoch)
        .i32(sequence)
        .i32(records.len() as i32)
        .raw(&payload);
    let mut b = Writer::new();
    b.i64(0)
        .i32((4 + 1 + 4 + tail.buf.len()) as i32)
        .i32(-1)
        .i8(2)
        .u32(crc32c(&tail.buf))
        .raw(&tail.buf);
    Ok(b.buf)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(n: i64) -> NewRecord {
        NewRecord {
            timestamp_ms: 1_700_000_000_000 + n * 7,
            key: if n % 5 == 0 {
                None
            } else {
                Some(format!("k{n}").into_bytes())
            },
            value: if n % 7 == 0 {
                None
            } else {
                Some(
                    format!("{{\"n\":{n}}}")
                        .repeat(1 + (n as usize % 3))
                        .into_bytes(),
                )
            },
            headers: if n % 2 == 0 {
                vec![
                    ("trace".into(), Some(format!("t{n}").into_bytes())),
                    ("empty".into(), Some(Vec::new())),
                    ("null".into(), None),
                ]
            } else {
                Vec::new()
            },
        }
    }

    #[test]
    fn a_batch_reads_back_in_each_compression_this_client_reads() {
        let records: Vec<NewRecord> = (0..300).map(rec).collect();
        for c in [
            Compression::None,
            Compression::Gzip,
            Compression::Snappy,
            Compression::Lz4,
            Compression::Zstd,
        ] {
            let bytes = encode(&records, c, None).unwrap();
            let batches = decode(&bytes).unwrap();
            assert_eq!(batches.len(), 1, "{c:?}");
            let b = &batches[0];
            assert_eq!((b.base_offset, b.last_offset, b.compression), (0, 299, c));
            assert_eq!(b.control, None);
            for (i, (got, want)) in b.records.iter().zip(&records).enumerate() {
                assert_eq!(got.offset, i as i64);
                assert_eq!(got.timestamp_ms, want.timestamp_ms);
                assert_eq!(got.timestamp_type, TimestampType::Create);
                assert_eq!(
                    (&got.key, &got.value),
                    (&want.key, &want.value),
                    "{c:?} {i}"
                );
                assert_eq!(got.headers, want.headers);
            }
        }
    }

    #[test]
    fn an_empty_batch_is_refused_not_a_panic() {
        assert!(matches!(
            encode(&[], Compression::None, None),
            Err(Error::Config(_))
        ));
    }

    #[test]
    fn a_changed_byte_fails_the_crc_and_a_cut_batch_waits_for_the_next_fetch() {
        let one = encode(&[rec(1), rec(2)], Compression::None, None).unwrap();
        let mut bad = one.clone();
        let last = bad.len() - 1;
        bad[last] ^= 1;
        let err = decode(&bad).unwrap_err().to_string();
        assert!(err.contains("CRC"), "{err}");

        let mut two = one.clone();
        two.extend_from_slice(&one);
        assert_eq!(decode(&two).unwrap().len(), 2);
        assert_eq!(decode(&two[..two.len() - 3]).unwrap().len(), 1);
        assert_eq!(decode(&one[..10]).unwrap().len(), 0);
    }

    #[test]
    fn a_batch_its_codec_cannot_read_fails_and_an_old_format_is_refused_by_name() {
        // Records that are not compressed, marked lz4, then zstd, the CRC fixed: the codec,
        // not the CRC, refuses them, by name.
        for (code, name) in [(3u8, "an lz4 batch"), (4, "a zstd batch")] {
            let mut b = encode(&[rec(1)], Compression::None, None).unwrap();
            b[22] = (b[22] & !0x07) | code;
            let crc = crc32c(&b[CRC_FROM..]).to_be_bytes();
            b[17..21].copy_from_slice(&crc);
            let err = decode(&b).unwrap_err().to_string();
            assert!(
                err.contains(name) && err.contains("does not inflate"),
                "{err}"
            );
        }

        let mut old = encode(&[rec(1)], Compression::None, None).unwrap();
        old[16] = 1;
        let err = decode(&old).unwrap_err().to_string();
        assert!(err.contains("message format v1"), "{err}");
    }

    #[test]
    fn an_lz4_or_zstd_batch_is_read_no_further_than_its_bound() {
        // A megabyte of zeros, which either codec packs into a few kilobytes.
        let zeros = vec![0u8; 1 << 20];
        let lz4 = {
            use std::io::Write;
            let mut e = lz4_flex::frame::FrameEncoder::new(Vec::new());
            e.write_all(&zeros).unwrap();
            e.finish().unwrap()
        };
        let zstd = ruzstd::encoding::compress_to_vec(
            zeros.as_slice(),
            ruzstd::encoding::CompressionLevel::Fastest,
        );
        assert!(
            lz4.len() < 16 << 10 && zstd.len() < 16 << 10,
            "{} {}",
            lz4.len(),
            zstd.len()
        );
        assert_eq!(unlz4(&lz4, 1 << 20).unwrap().len(), 1 << 20);
        assert_eq!(unzstd(&zstd, 1 << 20).unwrap().len(), 1 << 20);
        for e in [
            unlz4(&lz4, 512 << 10).unwrap_err(),
            unzstd(&zstd, 512 << 10).unwrap_err(),
        ] {
            assert!(e.to_string().contains("inflates past"), "{e}");
        }
        // Two frames, one after another, read as one batch's records, in either codec.
        let mut two = zstd.clone();
        two.extend_from_slice(&zstd);
        assert_eq!(unzstd(&two, 4 << 20).unwrap().len(), 2 << 20);
        let mut two = lz4.clone();
        two.extend_from_slice(&lz4);
        assert_eq!(unlz4(&two, 4 << 20).unwrap().len(), 2 << 20);
    }

    /// A zstd frame of `blocks` RLE blocks of 128 KiB of `b`, after a header of `descriptor`
    /// and the bytes that follow it (a window descriptor, or a content size).
    fn rle_frame(descriptor: u8, then: &[u8], blocks: usize, b: u8) -> Vec<u8> {
        let mut f = vec![0x28, 0xB5, 0x2F, 0xFD, descriptor];
        f.extend_from_slice(then);
        for i in 0..blocks {
            let last = u32::from(i + 1 == blocks);
            // Block header: last, type 1 (RLE), size (what it regenerates); then the byte.
            let header = (128u32 << 10) << 3 | 1 << 1 | last;
            f.extend_from_slice(&header.to_le_bytes()[..3]);
            f.push(b);
        }
        f
    }

    #[test]
    fn a_zstd_frame_asking_for_a_window_past_any_level_is_refused_before_it_inflates() {
        // Eight RLE blocks: 1 MiB from 32 bytes. With a 1 MiB window it decodes, by the header
        // as this client reads it.
        let ok = rle_frame(0x00, &[10 << 3], 8, 7);
        assert_eq!(zstd_window(&ok), Some((1 << 20, false)));
        assert_eq!(unzstd(&ok, 1 << 20).unwrap(), vec![7u8; 1 << 20]);
        // One segment with a 4-byte content size: the window is the content.
        let one = rle_frame(0xA0, &(1u32 << 20).to_le_bytes(), 8, 7);
        assert_eq!(zstd_window(&one), Some((1 << 20, true)));
        assert_eq!(unzstd(&one, 1 << 20).unwrap().len(), 1 << 20);
        // ...and refused from its header when that is past the bound.
        let e = unzstd(&one, 512 << 10).unwrap_err().to_string();
        assert!(e.contains("inflates past"), "{e}");
        // A window of 2 TiB, which the decoder would fill before handing out a byte: refused,
        // and nothing inflated.
        let bomb = rle_frame(0x00, &[31 << 3], 64, 0);
        let e = unzstd(&bomb, MOST_INFLATED).unwrap_err().to_string();
        assert!(e.contains("asks for a 2097152 MiB window"), "{e}");
        // The largest a level writes (2^27) is read.
        let level22 = rle_frame(0x00, &[17 << 3], 1, 1);
        assert_eq!(zstd_window(&level22), Some((MOST_ZSTD_WINDOW, false)));
        assert_eq!(unzstd(&level22, 1 << 20).unwrap().len(), 128 << 10);
    }

    #[test]
    fn a_control_batch_says_what_it_marks_and_carries_no_record() {
        // A control record's key is its version and its type (0 abort, 1 commit).
        for (kind, want) in [(0i16, Control::Abort), (1, Control::Commit)] {
            let mut key = Vec::new();
            key.extend_from_slice(&0i16.to_be_bytes());
            key.extend_from_slice(&kind.to_be_bytes());
            let mut b = encode(
                &[NewRecord {
                    timestamp_ms: 1,
                    key: Some(key),
                    value: Some(vec![0, 0, 0, 0, 0, 0]),
                    headers: Vec::new(),
                }],
                Compression::None,
                Some(Producer {
                    id: 9,
                    epoch: 0,
                    sequence: -1,
                    transactional: true,
                }),
            )
            .unwrap();
            b[22] |= 0x20;
            let crc = crc32c(&b[CRC_FROM..]).to_be_bytes();
            b[17..21].copy_from_slice(&crc);
            let batch = &decode(&b).unwrap()[0];
            assert_eq!(batch.control, Some(want));
            assert!(batch.transactional);
            assert_eq!(batch.producer_id, 9);
            assert!(batch.records.is_empty());
        }
    }

    #[test]
    fn log_append_time_gives_every_record_the_batch_time() {
        let mut b = encode(&[rec(1), rec(2), rec(3)], Compression::None, None).unwrap();
        b[22] |= 0x08;
        let crc = crc32c(&b[CRC_FROM..]).to_be_bytes();
        b[17..21].copy_from_slice(&crc);
        let batch = &decode(&b).unwrap()[0];
        let max = rec(3).timestamp_ms;
        assert!(batch
            .records
            .iter()
            .all(|r| r.timestamp_ms == max && r.timestamp_type == TimestampType::LogAppend));
    }
}
