//! The Kafka wire format's primitives: big-endian integers, strings and byte arrays with
//! length prefixes, zigzag varints, and CRC-32C. Only the non-flexible encodings: this
//! client asks for versions of each request that have no tagged fields.

use crate::{Error, Result};

/// Builds a request body.
#[derive(Debug, Default)]
pub struct Writer {
    pub buf: Vec<u8>,
}

impl Writer {
    pub fn new() -> Self {
        Writer::default()
    }
    pub fn i8(&mut self, v: i8) -> &mut Self {
        self.buf.push(v as u8);
        self
    }
    pub fn bool(&mut self, v: bool) -> &mut Self {
        self.i8(i8::from(v))
    }
    pub fn i16(&mut self, v: i16) -> &mut Self {
        self.buf.extend_from_slice(&v.to_be_bytes());
        self
    }
    pub fn i32(&mut self, v: i32) -> &mut Self {
        self.buf.extend_from_slice(&v.to_be_bytes());
        self
    }
    pub fn i64(&mut self, v: i64) -> &mut Self {
        self.buf.extend_from_slice(&v.to_be_bytes());
        self
    }
    pub fn u32(&mut self, v: u32) -> &mut Self {
        self.buf.extend_from_slice(&v.to_be_bytes());
        self
    }
    /// A string, its length an `i16`.
    pub fn string(&mut self, s: &str) -> &mut Self {
        self.i16(s.len() as i16);
        self.buf.extend_from_slice(s.as_bytes());
        self
    }
    /// A string that may be null (length -1).
    pub fn nullable_string(&mut self, s: Option<&str>) -> &mut Self {
        match s {
            Some(s) => self.string(s),
            None => self.i16(-1),
        }
    }
    /// Bytes, their length an `i32`.
    pub fn bytes(&mut self, b: &[u8]) -> &mut Self {
        self.i32(b.len() as i32);
        self.buf.extend_from_slice(b);
        self
    }
    /// An array's length; its items follow.
    pub fn array_len(&mut self, n: usize) -> &mut Self {
        self.i32(n as i32)
    }
    /// A null array (length -1).
    pub fn null_array(&mut self) -> &mut Self {
        self.i32(-1)
    }
    pub fn raw(&mut self, b: &[u8]) -> &mut Self {
        self.buf.extend_from_slice(b);
        self
    }
    /// A signed varint, zigzag encoded (a record's fields).
    pub fn varint(&mut self, v: i32) -> &mut Self {
        self.uvarint(((v << 1) ^ (v >> 31)) as u32 as u64)
    }
    /// A signed varlong, zigzag encoded.
    pub fn varlong(&mut self, v: i64) -> &mut Self {
        self.uvarint(((v << 1) ^ (v >> 63)) as u64)
    }
    fn uvarint(&mut self, mut v: u64) -> &mut Self {
        while v >= 0x80 {
            self.buf.push((v as u8) | 0x80);
            v >>= 7;
        }
        self.buf.push(v as u8);
        self
    }
}

/// Reads a response, refusing to read past its end.
#[derive(Debug, Clone)]
pub struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Reader { buf, pos: 0 }
    }
    pub fn remaining(&self) -> usize {
        self.buf.len() - self.pos
    }
    pub fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if n > self.remaining() {
            return Err(Error::Protocol(format!(
                "a response is cut short: {n} byte(s) wanted at {}, {} left",
                self.pos,
                self.remaining()
            )));
        }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }
    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.take(N)?.try_into().expect("N bytes"))
    }
    pub fn i8(&mut self) -> Result<i8> {
        Ok(self.array::<1>()?[0] as i8)
    }
    pub fn bool(&mut self) -> Result<bool> {
        Ok(self.i8()? != 0)
    }
    pub fn i16(&mut self) -> Result<i16> {
        Ok(i16::from_be_bytes(self.array()?))
    }
    pub fn i32(&mut self) -> Result<i32> {
        Ok(i32::from_be_bytes(self.array()?))
    }
    pub fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_be_bytes(self.array()?))
    }
    pub fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.array()?))
    }
    pub fn string(&mut self) -> Result<String> {
        self.nullable_string()?
            .ok_or_else(|| Error::Protocol("a string that may not be null is null".into()))
    }
    pub fn nullable_string(&mut self) -> Result<Option<String>> {
        let n = self.i16()?;
        if n < 0 {
            return Ok(None);
        }
        let b = self.take(n as usize)?;
        String::from_utf8(b.to_vec())
            .map(Some)
            .map_err(|_| Error::Protocol("a string is not UTF-8".into()))
    }
    pub fn nullable_bytes(&mut self) -> Result<Option<&'a [u8]>> {
        let n = self.i32()?;
        if n < 0 {
            return Ok(None);
        }
        self.take(n as usize).map(Some)
    }
    /// An array's items, each read by `item`. A null array reads as empty.
    pub fn array_of<T>(&mut self, mut item: impl FnMut(&mut Self) -> Result<T>) -> Result<Vec<T>> {
        Ok(self.nullable_array_of(&mut item)?.unwrap_or_default())
    }
    pub fn nullable_array_of<T>(
        &mut self,
        mut item: impl FnMut(&mut Self) -> Result<T>,
    ) -> Result<Option<Vec<T>>> {
        let n = self.i32()?;
        if n < 0 {
            return Ok(None);
        }
        // Every item is at least a byte: a length past what is left is a broken response, and
        // is refused before anything is allocated for it.
        if n as usize > self.remaining() {
            return Err(Error::Protocol(format!(
                "an array of {n} item(s) in {} byte(s)",
                self.remaining()
            )));
        }
        let mut out = Vec::with_capacity(n as usize);
        for _ in 0..n {
            out.push(item(self)?);
        }
        Ok(Some(out))
    }
    pub fn varint(&mut self) -> Result<i32> {
        let u = self.uvarint(5)?;
        let u = u32::try_from(u).map_err(|_| Error::Protocol("a varint past 32 bits".into()))?;
        Ok(((u >> 1) as i32) ^ -((u & 1) as i32))
    }
    pub fn varlong(&mut self) -> Result<i64> {
        let u = self.uvarint(10)?;
        Ok(((u >> 1) as i64) ^ -((u & 1) as i64))
    }
    fn uvarint(&mut self, most: usize) -> Result<u64> {
        let mut v = 0u64;
        for i in 0..most {
            let b = self.array::<1>()?[0];
            // The tenth byte of a 64-bit value has room for one bit: more is not a value.
            let room = 64 - 7 * i as u32;
            if room < 7 && u64::from(b & 0x7f) >> room != 0 {
                return Err(Error::Protocol("a varint past 64 bits".into()));
            }
            v |= u64::from(b & 0x7f) << (7 * i);
            if b & 0x80 == 0 {
                return Ok(v);
            }
        }
        Err(Error::Protocol("a varint runs on too long".into()))
    }
}

/// CRC-32C (Castagnoli), as a record batch carries it.
pub fn crc32c(data: &[u8]) -> u32 {
    const TABLE: [u32; 256] = {
        let mut t = [0u32; 256];
        let mut i = 0;
        while i < 256 {
            let mut c = i as u32;
            let mut k = 0;
            while k < 8 {
                c = if c & 1 != 0 {
                    0x82F6_3B78 ^ (c >> 1)
                } else {
                    c >> 1
                };
                k += 1;
            }
            t[i] = c;
            i += 1;
        }
        t
    };
    let mut c = !0u32;
    for &b in data {
        c = TABLE[((c ^ u32::from(b)) & 0xff) as usize] ^ (c >> 8);
    }
    !c
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integers_strings_and_arrays_read_back() {
        let mut w = Writer::new();
        w.i8(-3)
            .i16(-2)
            .i32(70_000)
            .i64(-1)
            .string("orders")
            .nullable_string(None)
            .bytes(b"ab");
        w.array_len(2).i32(1).i32(2);
        let mut r = Reader::new(&w.buf);
        assert_eq!(r.i8().unwrap(), -3);
        assert_eq!(r.i16().unwrap(), -2);
        assert_eq!(r.i32().unwrap(), 70_000);
        assert_eq!(r.i64().unwrap(), -1);
        assert_eq!(r.string().unwrap(), "orders");
        assert_eq!(r.nullable_string().unwrap(), None);
        assert_eq!(r.nullable_bytes().unwrap(), Some(&b"ab"[..]));
        assert_eq!(r.array_of(|r| r.i32()).unwrap(), vec![1, 2]);
        assert_eq!(r.remaining(), 0);
        assert!(r.i8().is_err(), "reading past the end is refused");
    }

    #[test]
    fn varints_are_zigzag_as_kafka_writes_them() {
        // From the protocol guide: 0 → 00, -1 → 01, 1 → 02, -2 → 03, 300 → d8 04.
        for (v, bytes) in [
            (0, vec![0x00]),
            (-1, vec![0x01]),
            (1, vec![0x02]),
            (-2, vec![0x03]),
            (300, vec![0xd8, 0x04]),
        ] {
            let mut w = Writer::new();
            w.varint(v);
            assert_eq!(w.buf, bytes, "{v}");
            assert_eq!(Reader::new(&bytes).varint().unwrap(), v);
        }
        for v in [i32::MIN, i32::MAX] {
            let mut w = Writer::new();
            w.varint(v);
            assert_eq!(Reader::new(&w.buf).varint().unwrap(), v);
        }
        for v in [i64::MIN, -1_700_000_000_000, 0, i64::MAX] {
            let mut w = Writer::new();
            w.varlong(v);
            assert_eq!(Reader::new(&w.buf).varlong().unwrap(), v);
        }
        // Ten bytes whose last carries more than the one bit left.
        let wide = [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02];
        assert!(Reader::new(&wide).varlong().is_err());
        let full = [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01];
        assert_eq!(Reader::new(&full).varlong().unwrap(), i64::MIN);
    }

    #[test]
    fn a_broken_length_is_refused_before_anything_is_allocated() {
        let mut w = Writer::new();
        w.i32(1_000_000_000);
        assert!(Reader::new(&w.buf).array_of(|r| r.i8()).is_err());
        let mut w = Writer::new();
        w.i16(10).raw(b"abc");
        assert!(Reader::new(&w.buf).string().is_err());
    }

    #[test]
    fn crc32c_matches_the_published_check_value() {
        // The standard check value of CRC-32C over "123456789".
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c(b""), 0);
    }
}
