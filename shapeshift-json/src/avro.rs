//! Avro input: an Avro Object Container File (`.avro`), one record per Avro datum, read a block at
//! a time against the schema the file carries.
//!
//! Each datum becomes the JSON value a column's `from` selects into: a record an object, an array
//! an array, a map an object, an enum its symbol, a union the value of its branch (not Avro's JSON
//! encoding, which wraps it as `{"type": value}`), bytes and fixed base64. The logical types read
//! as what they mean: a `date` as `2026-11-29`, a timestamp as an RFC 3339 instant (a `local-`
//! timestamp, which has no zone, as UTC), a time as `13:45:00.250`, a `decimal` as a number (a
//! string past 15 digits, which a float cannot hold), a `float` as the decimal its writer meant.
//!
//! The codecs are `null`, `deflate`, `snappy` and `zstandard`, all pure Rust. A block inflates to
//! at most [`MOST_BLOCK_BYTES`].
//!
//! A datum with no file around it (a Kafka record's value, its schema a registry's) reads with
//! [`AvroDatum`], to the same value, and its schema says its columns' types.

use std::collections::HashMap;
use std::io::Read;

use base64::Engine as _;
use serde_json::{Map, Number, Value};
use simd_json::tape::Node;
use simd_json::StaticNode;

use shapeshift_core::{ColumnType, Declared, MOST_DECLARED, MOST_DECLARED_DEPTH};

use crate::error::JsonError;
use crate::tape::TapeSource;

/// The most one block may inflate to. Writers flush a block every few tens of kilobytes
/// (Java's default sync interval is 64 KiB); a block past this is refused, not inflated.
pub const MOST_BLOCK_BYTES: usize = 256 << 20;

/// The most a schema or one string or bytes value may claim.
const MOST_LENGTH: u64 = 1 << 30;

/// The most entries, and bytes, a file's header may hold: its metadata is read before any
/// block, so none of the blocks' limits bound it. Only `avro.schema` and `avro.codec` are
/// kept; the rest are read past.
const MOST_HEADER_ENTRIES: u64 = 10_000;
const MOST_HEADER_BYTES: u64 = 256 << 20;

/// The most values one datum may decode to, its fields, items and entries all counted: a value
/// can take no bytes (a null, an empty record), so a few bytes of counts, or records of records
/// of nulls, could otherwise ask for millions of them. A registered datum ([`AvroDatum`]) may
/// decode to fewer still, for its length ([`crate::cap::registered`]).
const MOST_VALUES: u64 = 1 << 22;

/// The most text one datum may decode to: its strings, its bytes as base64, its decimals' digits,
/// its map keys, and the field names and enum symbols it repeats. A record type's names are
/// copied into every record of it, so a long name and many records of nothing would otherwise
/// ask for gigabytes from a few bytes. Each is charged before it is allocated. A registered datum
/// ([`AvroDatum`]) may decode to less still, for its length ([`crate::cap::registered`]).
const MOST_DATUM_TEXT: u64 = 512 << 20;

/// The most digits this reader writes out for a `decimal`, in its value or after its point: a
/// limit of this reader, not of Avro. A value or a scale past it is an error, never text of
/// any length.
const MOST_DECIMAL_DIGITS: u64 = 1000;

/// The most bytes a decimal's unscaled value may take past its sign's padding: 1,000 digits
/// need 3,322 bits, and the sign one more.
const MOST_DECIMAL_BYTES: usize = 416;

/// The CRC-32 (IEEE) a snappy block carries of what it inflates to.
/// A byte at a time, by a table made once (a block may be 256 MiB: eight shifts a byte would be
/// a share of its read).
fn crc32(b: &[u8]) -> u32 {
    const TABLE: [u32; 256] = {
        let mut t = [0u32; 256];
        let mut i = 0;
        while i < 256 {
            let mut c = i as u32;
            let mut k = 0;
            while k < 8 {
                c = if c & 1 != 0 {
                    (c >> 1) ^ 0xedb8_8320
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
    for &x in b {
        c = TABLE[((c ^ u32::from(x)) & 0xff) as usize] ^ (c >> 8);
    }
    !c
}

fn bad(msg: impl Into<String>) -> JsonError {
    JsonError::Io(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        format!("avro: {}", msg.into()),
    ))
}

/// `e`, from parsing the schema a registry's reference gives as `name`, saying so: [`bad`]'s
/// text, its prefix once.
fn in_reference(name: &str, e: JsonError) -> JsonError {
    let why = match &e {
        JsonError::Io(io) => io.to_string(),
        other => other.to_string(),
    };
    let why = why.strip_prefix("avro: ").unwrap_or(&why);
    bad(format!("the schema it refers to as `{name}`: {why}"))
}

#[derive(Debug, Clone)]
enum Logical {
    None,
    Date,
    TimeMillis,
    TimeMicros,
    TimestampMillis,
    TimestampMicros,
    TimestampNanos,
    /// A `local-` timestamp: a wall-clock time with no zone, read as a timestamp is.
    LocalTimestampMillis,
    LocalTimestampMicros,
    LocalTimestampNanos,
    Decimal {
        scale: u64,
        precision: u64,
    },
}

#[derive(Debug, Clone)]
enum Schema {
    Null,
    Boolean,
    Int(Logical),
    Long(Logical),
    Float,
    Double,
    Bytes(Logical),
    String,
    Record(Vec<(String, Schema)>),
    Enum(Vec<String>),
    Array(Box<Schema>),
    Map(Box<Schema>),
    Union(Vec<Schema>),
    Fixed(usize, Logical),
    /// A named type, by its place in [`Schemas::named`] (so a record may hold itself).
    Ref(usize),
}

/// A file's schema, with its named types.
struct Schemas {
    root: Schema,
    named: Vec<Schema>,
}

struct Parser {
    names: HashMap<String, usize>,
    named: Vec<Schema>,
}

impl Parser {
    fn full_name(name: &str, namespace: Option<&str>) -> String {
        match namespace {
            Some(ns) if !name.contains('.') && !ns.is_empty() => format!("{ns}.{name}"),
            _ => name.to_string(),
        }
    }

    fn reference(&self, name: &str, namespace: Option<&str>) -> Option<Schema> {
        self.names
            .get(&Self::full_name(name, namespace))
            .or_else(|| self.names.get(name))
            .map(|&i| Schema::Ref(i))
    }

    fn parse(&mut self, v: &Value, namespace: Option<&str>) -> Result<Schema, JsonError> {
        match v {
            Value::String(name) => self.primitive(name, Logical::None, namespace),
            Value::Array(branches) => Ok(Schema::Union(
                branches
                    .iter()
                    .map(|b| self.parse(b, namespace))
                    .collect::<Result<_, _>>()?,
            )),
            Value::Object(o) => {
                let ty = o
                    .get("type")
                    .ok_or_else(|| bad("a schema object has no `type`"))?;
                let ns = o.get("namespace").and_then(Value::as_str).or(namespace);
                let logical = logical_of(o);
                let named = |p: &mut Parser| -> Result<usize, JsonError> {
                    let name = o
                        .get("name")
                        .and_then(Value::as_str)
                        .ok_or_else(|| bad("a named type has no `name`"))?;
                    let i = p.named.len();
                    p.named.push(Schema::Null);
                    p.names.insert(Self::full_name(name, ns), i);
                    Ok(i)
                };
                match ty.as_str() {
                    Some("record") | Some("error") => {
                        let i = named(self)?;
                        // A field's short names resolve in the record's own namespace: the one
                        // its full name carries (`shop.Order` is in `shop`), else the one it
                        // was given or inherits.
                        let name = o.get("name").and_then(Value::as_str).unwrap_or_default();
                        let full = Self::full_name(name, ns);
                        let field_ns = full.rsplit_once('.').map(|(n, _)| n.to_string());
                        let fields = o
                            .get("fields")
                            .and_then(Value::as_array)
                            .ok_or_else(|| bad("a record has no `fields`"))?;
                        let mut out = Vec::with_capacity(fields.len());
                        for f in fields {
                            let name = f
                                .get("name")
                                .and_then(Value::as_str)
                                .ok_or_else(|| bad("a record field has no `name`"))?;
                            let t = f
                                .get("type")
                                .ok_or_else(|| bad(format!("field `{name}` has no `type`")))?;
                            out.push((name.to_string(), self.parse(t, field_ns.as_deref())?));
                        }
                        self.named[i] = Schema::Record(out);
                        Ok(Schema::Ref(i))
                    }
                    Some("enum") => {
                        let i = named(self)?;
                        let symbols = o
                            .get("symbols")
                            .and_then(Value::as_array)
                            .ok_or_else(|| bad("an enum has no `symbols`"))?
                            .iter()
                            .map(|s| s.as_str().map(str::to_string))
                            .collect::<Option<Vec<_>>>()
                            .ok_or_else(|| bad("an enum symbol is not a string"))?;
                        self.named[i] = Schema::Enum(symbols);
                        Ok(Schema::Ref(i))
                    }
                    Some("fixed") => {
                        let i = named(self)?;
                        let size = o
                            .get("size")
                            .and_then(Value::as_u64)
                            .filter(|&n| n <= MOST_LENGTH)
                            .ok_or_else(|| bad("a fixed has no `size`"))?;
                        // Of the logical types, a fixed carries a decimal (a `duration` is its
                        // bytes as they are).
                        let logical = match logical {
                            Logical::Decimal { .. } => logical,
                            _ => Logical::None,
                        };
                        self.named[i] = Schema::Fixed(size as usize, logical);
                        Ok(Schema::Ref(i))
                    }
                    Some("array") => Ok(Schema::Array(Box::new(
                        self.parse(
                            o.get("items")
                                .ok_or_else(|| bad("an array has no `items`"))?,
                            ns,
                        )?,
                    ))),
                    Some("map") => Ok(Schema::Map(Box::new(
                        self.parse(
                            o.get("values")
                                .ok_or_else(|| bad("a map has no `values`"))?,
                            ns,
                        )?,
                    ))),
                    Some(name) => self.primitive(name, logical, ns),
                    None => self.parse(ty, ns),
                }
            }
            other => Err(bad(format!("{other} is not a schema"))),
        }
    }

    fn primitive(
        &self,
        name: &str,
        logical: Logical,
        namespace: Option<&str>,
    ) -> Result<Schema, JsonError> {
        Ok(match name {
            "null" => Schema::Null,
            "boolean" => Schema::Boolean,
            // A logical type on another storage type than its own is ignored, as Avro says:
            // the value reads as the primitive it is (`date` on a `long` is a number).
            "int" => Schema::Int(match logical {
                Logical::Date | Logical::TimeMillis => logical,
                _ => Logical::None,
            }),
            "long" => Schema::Long(match logical {
                Logical::TimeMicros
                | Logical::TimestampMillis
                | Logical::TimestampMicros
                | Logical::TimestampNanos
                | Logical::LocalTimestampMillis
                | Logical::LocalTimestampMicros
                | Logical::LocalTimestampNanos => logical,
                _ => Logical::None,
            }),
            "float" => Schema::Float,
            "double" => Schema::Double,
            "bytes" => Schema::Bytes(match logical {
                Logical::Decimal { .. } => logical,
                _ => Logical::None,
            }),
            "string" => Schema::String,
            other => self.reference(other, namespace).ok_or_else(|| {
                bad(format!(
                    "the schema names a type `{other}` it does not define"
                ))
            })?,
        })
    }
}

/// A `decimal` annotation, or none where Avro does not allow it, and the type then reads as it
/// is (bytes as bytes): a precision that is not a positive integer, a scale that is not a
/// non-negative integer or is past the precision, or, on a `fixed`, a precision past the digits
/// its size holds. Each is looked at before it is narrowed, so no value wraps into a valid one.
fn decimal_of(o: &Map<String, Value>) -> Logical {
    let Some(precision) = o
        .get("precision")
        .and_then(Value::as_u64)
        .filter(|&p| p > 0)
    else {
        return Logical::None;
    };
    let scale = match o.get("scale") {
        None => 0,
        Some(s) => match s.as_u64() {
            Some(s) => s,
            None => return Logical::None,
        },
    };
    if scale > precision {
        return Logical::None;
    }
    if o.get("type").and_then(Value::as_str) == Some("fixed") {
        // n bytes of two's complement hold floor(log10(2^(8n-1) - 1)) digits.
        let size = o.get("size").and_then(Value::as_u64).unwrap_or(0);
        let held = ((size.saturating_mul(8).saturating_sub(1)) as f64 * std::f64::consts::LOG10_2)
            .floor() as u64;
        if precision > held {
            return Logical::None;
        }
    }
    Logical::Decimal { scale, precision }
}

fn logical_of(o: &Map<String, Value>) -> Logical {
    match o.get("logicalType").and_then(Value::as_str) {
        Some("date") => Logical::Date,
        Some("time-millis") => Logical::TimeMillis,
        Some("time-micros") => Logical::TimeMicros,
        Some("timestamp-millis") => Logical::TimestampMillis,
        Some("timestamp-micros") => Logical::TimestampMicros,
        Some("timestamp-nanos") => Logical::TimestampNanos,
        Some("local-timestamp-millis") => Logical::LocalTimestampMillis,
        Some("local-timestamp-micros") => Logical::LocalTimestampMicros,
        Some("local-timestamp-nanos") => Logical::LocalTimestampNanos,
        Some("decimal") => decimal_of(o),
        // `uuid` is a string as it is; `duration` is its fixed bytes.
        _ => Logical::None,
    }
}

#[derive(Clone, Copy)]
enum Codec {
    Null,
    Deflate,
    Snappy,
    Zstandard,
}

/// The records of an Avro Object Container File, in order: as values (an `Iterator`), or
/// straight onto a tape ([`TapeSource`]), from one position in the file.
pub struct AvroReader<R: Read> {
    inner: R,
    schemas: Schemas,
    /// Each named record type's order of fields on a tape ([`record_order`]), by its place in
    /// [`Schemas::named`]: worked out once, not for every datum.
    orders: Vec<Option<Vec<usize>>>,
    codec: Codec,
    sync: [u8; 16],
    /// The current block's datums, inflated, and where the next one starts.
    block: Vec<u8>,
    at: usize,
    left: u64,
    done: bool,
    /// The text the reader makes for the datum on the tape, and the last tape's length, for the
    /// next one's room.
    text: String,
    nodes: usize,
}

impl<R: Read> AvroReader<R> {
    /// Read the file's header: its magic, schema, codec and sync marker.
    pub fn new(mut inner: R) -> Result<Self, JsonError> {
        let mut magic = [0u8; 4];
        inner
            .read_exact(&mut magic)
            .map_err(|_| bad("not an Avro container file (it is too short)"))?;
        if &magic != b"Obj\x01" {
            return Err(bad(
                "not an Avro container file (no `Obj\\x01` magic): a single Avro datum, or a \
                 Kafka message, carries no schema to read it with",
            ));
        }
        let mut meta: HashMap<String, Vec<u8>> = HashMap::new();
        let mut entries = 0u64;
        // What is left of the header's bytes, charged with each length before its bytes are
        // read (or read past), so no declared length is taken in past it.
        let mut left = MOST_HEADER_BYTES;
        loop {
            let mut n = read_long(&mut inner)?;
            if n == 0 {
                break;
            }
            if n < 0 {
                n = n.checked_neg().ok_or_else(|| bad("a bad metadata count"))?;
                read_long(&mut inner)?;
            }
            entries = entries.saturating_add(n as u64);
            if entries > MOST_HEADER_ENTRIES {
                return Err(bad(format!(
                    "a header of more than {MOST_HEADER_ENTRIES} metadata entries"
                )));
            }
            for _ in 0..n {
                let len = header_len(&mut inner, &mut left)?;
                let k = read_n(&mut inner, len)?;
                // Only what the reader uses is held; any other value is read past.
                let len = header_len(&mut inner, &mut left)?;
                if matches!(k.as_slice(), b"avro.schema" | b"avro.codec") {
                    let v = read_n(&mut inner, len)?;
                    meta.insert(String::from_utf8_lossy(&k).into_owned(), v);
                } else {
                    let read = std::io::copy(&mut (&mut inner).take(len), &mut std::io::sink())
                        .map_err(JsonError::Io)?;
                    if read != len {
                        return Err(bad("the file ends inside its header"));
                    }
                }
            }
        }
        let mut sync = [0u8; 16];
        inner
            .read_exact(&mut sync)
            .map_err(|_| bad("the header ends before its sync marker"))?;
        let schema: Value = serde_json::from_slice(
            meta.get("avro.schema")
                .ok_or_else(|| bad("the header has no `avro.schema`"))?,
        )
        .map_err(|e| bad(format!("the header's schema is not JSON: {e}")))?;
        let mut p = Parser {
            names: HashMap::new(),
            named: Vec::new(),
        };
        let root = p.parse(&schema, None)?;
        let codec = match meta.get("avro.codec").map(|c| c.as_slice()) {
            None | Some(b"null") => Codec::Null,
            Some(b"deflate") => Codec::Deflate,
            Some(b"snappy") => Codec::Snappy,
            Some(b"zstandard") => Codec::Zstandard,
            Some(other) => {
                return Err(bad(format!(
                    "the file's codec is `{}`; shapeshift reads null, deflate, snappy and \
                     zstandard",
                    String::from_utf8_lossy(other)
                )))
            }
        };
        let orders = p
            .named
            .iter()
            .map(|s| match s {
                Schema::Record(fields) => record_order(fields),
                _ => None,
            })
            .collect();
        Ok(AvroReader {
            inner,
            schemas: Schemas {
                root,
                named: p.named,
            },
            orders,
            codec,
            sync,
            block: Vec::new(),
            at: 0,
            left: 0,
            done: false,
            text: String::new(),
            nodes: 0,
        })
    }

    /// Make the datum at `at` the next to read, reading blocks as it takes: `None` at the end
    /// of the file, and after an error, which ends the reading.
    fn ready(&mut self) -> Option<Result<(), JsonError>> {
        if self.done {
            return None;
        }
        while self.left == 0 {
            if self.at != self.block.len() {
                self.done = true;
                return Some(Err(bad(
                    "a block holds more bytes than its datums: the file is damaged",
                )));
            }
            match self.next_block() {
                Ok(true) => {}
                Ok(false) => {
                    self.done = true;
                    return None;
                }
                Err(e) => {
                    self.done = true;
                    return Some(Err(e));
                }
            }
        }
        self.left -= 1;
        Some(Ok(()))
    }

    /// Read the next block: its count, its bytes inflated, and the sync marker after it.
    /// `false` at the end of the file.
    fn next_block(&mut self) -> Result<bool, JsonError> {
        let count = match read_long_or_end(&mut self.inner)? {
            None => return Ok(false),
            Some(n) if n < 0 => return Err(bad("a block with a negative count")),
            Some(n) => n as u64,
        };
        let size = read_long(&mut self.inner)?;
        // Compressed, a block is no larger than it inflates to: the same bound holds it.
        let size = u64::try_from(size)
            .ok()
            .filter(|&s| s <= MOST_BLOCK_BYTES as u64)
            .ok_or_else(|| bad(format!("a block of {size} bytes")))?;
        // Held only as its bytes arrive: a damaged size ends at the file's end.
        let mut raw = Vec::new();
        (&mut self.inner)
            .take(size)
            .read_to_end(&mut raw)
            .map_err(|e| bad(format!("reading a block: {e}")))?;
        if raw.len() as u64 != size {
            return Err(bad("the file ends inside a block"));
        }
        let mut sync = [0u8; 16];
        self.inner
            .read_exact(&mut sync)
            .map_err(|_| bad("the file ends before a block's sync marker"))?;
        if sync != self.sync {
            return Err(bad(
                "a block's sync marker is not the file's: the file is damaged",
            ));
        }
        self.block = inflate(self.codec, raw)?;
        // A datum takes a byte at least unless it is all nulls: a block of more datums than
        // bytes may hold at most 1,048,576 of them, a limit of this reader (the same records
        // in smaller blocks read).
        if count > self.block.len() as u64 && count > 1 << 20 {
            return Err(bad(format!(
                "{count} datums in a block of {} bytes: past the 1048576 a block of datums that \
                 take no bytes may hold in this reader (write smaller blocks)",
                self.block.len()
            )));
        }
        self.at = 0;
        self.left = count;
        Ok(true)
    }
}

fn inflate(codec: Codec, raw: Vec<u8>) -> Result<Vec<u8>, JsonError> {
    let too_big = || {
        bad(format!(
            "a block inflates past {} MiB",
            MOST_BLOCK_BYTES >> 20
        ))
    };
    match codec {
        Codec::Null => Ok(raw),
        Codec::Deflate => {
            miniz_oxide::inflate::decompress_to_vec_with_limit(&raw, MOST_BLOCK_BYTES).map_err(
                |e| match e.status {
                    miniz_oxide::inflate::TINFLStatus::HasMoreOutput => too_big(),
                    _ => bad(format!("a deflate block does not inflate: {e}")),
                },
            )
        }
        Codec::Snappy => {
            // A snappy block is followed by the CRC-32 of what it inflates to.
            let Some(body) = raw.len().checked_sub(4).map(|n| &raw[..n]) else {
                return Err(bad("a snappy block is shorter than its checksum"));
            };
            let len =
                snap::raw::decompress_len(body).map_err(|e| bad(format!("a snappy block: {e}")))?;
            if len > MOST_BLOCK_BYTES {
                return Err(too_big());
            }
            let out = snap::raw::Decoder::new()
                .decompress_vec(body)
                .map_err(|e| bad(format!("a snappy block does not inflate: {e}")))?;
            let want = u32::from_be_bytes(raw[body.len()..].try_into().expect("four bytes"));
            if crc32(&out) != want {
                return Err(bad(
                    "a snappy block's checksum does not match what it inflates to: the file is \
                     damaged",
                ));
            }
            Ok(out)
        }
        Codec::Zstandard => {
            // Frames one after another, each refused from its header when it asks for a window
            // past any level's, before anything is inflated.
            let mut out = Vec::new();
            let mut rest = raw.as_slice();
            while !rest.is_empty() {
                if let Some(window) = zstd_window(rest) {
                    if window > MOST_ZSTD_WINDOW {
                        return Err(bad(format!(
                            "a zstandard frame asks for a {} MiB window; shapeshift decodes \
                             windows of up to {} MiB, the most any level writes",
                            window >> 20,
                            MOST_ZSTD_WINDOW >> 20
                        )));
                    }
                }
                let before = rest.len();
                let decoder = ruzstd::decoding::StreamingDecoder::new(&mut rest)
                    .map_err(|e| bad(format!("a zstandard block: {e}")))?;
                let room = (MOST_BLOCK_BYTES + 1).saturating_sub(out.len()) as u64;
                decoder
                    .take(room)
                    .read_to_end(&mut out)
                    .map_err(|e| bad(format!("a zstandard block does not inflate: {e}")))?;
                if out.len() > MOST_BLOCK_BYTES {
                    return Err(too_big());
                }
                if rest.len() >= before {
                    return Err(bad("a zstandard frame that reads nothing"));
                }
            }
            Ok(out)
        }
    }
}

/// The largest window a zstd frame may ask for: the most any compression level writes.
const MOST_ZSTD_WINDOW: u64 = 128 << 20;

/// The window a zstd frame's header (RFC 8878 §3.1.1.1) asks for: its window descriptor, or for
/// a single-segment frame its content size. `None` when it is not a frame's header.
fn zstd_window(frame: &[u8]) -> Option<u64> {
    if frame.len() < 6 || frame[..4] != [0x28, 0xB5, 0x2F, 0xFD] {
        return None;
    }
    let descriptor = frame[4];
    if descriptor & 0x20 == 0 {
        let wd = frame[5];
        let base = 1u64 << (10 + u32::from(wd >> 3));
        return Some(base + base / 8 * u64::from(wd & 7));
    }
    let dict = [0usize, 1, 2, 4][usize::from(descriptor & 3)];
    let size = [1usize, 2, 4, 8][usize::from(descriptor >> 6)];
    let field = frame.get(5 + dict..5 + dict + size)?;
    let mut le = [0u8; 8];
    le[..size].copy_from_slice(field);
    let content = u64::from_le_bytes(le);
    Some(if size == 2 { content + 256 } else { content })
}

impl<R: Read> Iterator for AvroReader<R> {
    type Item = Result<Value, JsonError>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Err(e) = self.ready()? {
            return Some(Err(e));
        }
        let mut cur = Cursor::new(&self.block, self.at);
        let out = decode(&mut cur, &self.schemas.root, &self.schemas.named, 0);
        self.at = cur.at;
        if out.is_err() {
            self.done = true;
        }
        Some(out)
    }
}

/// A datum straight onto a tape: no value is built and no text is parsed. Its strings point
/// into the inflated block, its field names and symbols into the schema, and the text the
/// reader makes (dates, timestamps, base64, long decimals) into one buffer reused for every
/// datum. The tape is the one simd-json makes of [`decode`]'s value's text, node for node
/// (each object's entries by key, a key given twice once), so a run reads the same records
/// either way.
impl<R: Read> TapeSource for AvroReader<R> {
    fn next_tape(&mut self) -> Option<Result<simd_json::Tape<'_>, JsonError>> {
        if let Err(e) = self.ready()? {
            return Some(Err(e));
        }
        let AvroReader {
            schemas,
            orders,
            block,
            at,
            done,
            text,
            nodes,
            ..
        } = self;
        let block: &[u8] = block;
        text.clear();
        let mut cur = Cursor::new(block, *at);
        let mut out = TapeOut {
            slots: Vec::with_capacity(*nodes),
            text,
            entries: Vec::new(),
            moved: Vec::new(),
            order: Vec::new(),
        };
        let cx = Named {
            named: &schemas.named,
            orders,
        };
        let read = tape(&mut cur, &schemas.root, &cx, 0, None, &mut out);
        *at = cur.at;
        if let Err(e) = read {
            *done = true;
            return Some(Err(e));
        }
        let TapeOut { slots, text, .. } = out;
        let text: &str = text;
        *nodes = slots.len();
        Some(Ok(simd_json::Tape(
            slots
                .into_iter()
                .map(|s| match s {
                    Slot::Node(n) => n,
                    Slot::Text(from, to) => Node::String(&text[from..to]),
                })
                .collect(),
        )))
    }

    fn next_owned(&mut self) -> Option<Result<Value, JsonError>> {
        self.next()
    }
}

/// One Avro datum's schema, with no container file around it: a Kafka record's value is a
/// datum alone, its writer schema the one a schema registry gives for the id it is framed with.
pub struct AvroDatum {
    schemas: Schemas,
    /// The values a datum may decode to for each byte of it ([`crate::cap::registered`]).
    values_per_byte: u32,
}

impl AvroDatum {
    /// The schema, from its JSON text. A schema that names a type it does not define (one a
    /// registry would give as a reference to another subject) is refused: see
    /// [`AvroDatum::parse_with`].
    pub fn parse(schema: &str) -> Result<Self, JsonError> {
        Self::parse_with(schema, &[])
    }

    /// The schema, from its JSON text, after the schemas a registry's `references` give it,
    /// each by its name and text: the named types they define are ones it may name, as
    /// Confluent's serializers read them. Each comes before those that name its types, as
    /// Avro's own parser needs.
    pub fn parse_with(schema: &str, referenced: &[(&str, &str)]) -> Result<Self, JsonError> {
        let mut p = Parser {
            names: HashMap::new(),
            named: Vec::new(),
        };
        for (name, text) in referenced {
            let v: Value = serde_json::from_str(text).map_err(|e| {
                bad(format!(
                    "the schema it refers to as `{name}` is not JSON: {e}"
                ))
            })?;
            p.parse(&v, None).map_err(|e| in_reference(name, e))?;
        }
        let v: Value = serde_json::from_str(schema)
            .map_err(|e| bad(format!("the schema is not JSON: {e}")))?;
        let root = p.parse(&v, None)?;
        Ok(AvroDatum {
            schemas: Schemas {
                root,
                named: p.named,
            },
            values_per_byte: shapeshift_core::KafkaRegistry::VALUES_PER_BYTE,
        })
    }

    /// The values a datum may decode to for each byte of it, and 16 times as many bytes of
    /// text (`source.kafka.registry.values_per_byte`; [`crate::cap::registered`]).
    pub fn with_values_per_byte(mut self, n: u32) -> Self {
        self.values_per_byte = n;
        self
    }

    /// `bytes`, exactly one datum of the schema, as the value [`AvroReader`] reads a datum to.
    /// Bytes left after it are an error: a datum written with another schema can read as a
    /// shorter one.
    pub fn decode(&self, bytes: &[u8]) -> Result<Value, JsonError> {
        let mut c = Cursor::registered(bytes, self.values_per_byte);
        let v = decode(&mut c, &self.schemas.root, &self.schemas.named, 0)?;
        if c.at != bytes.len() {
            return Err(bad(format!(
                "{} bytes are left after the datum: it was not written with this schema",
                bytes.len() - c.at
            )));
        }
        Ok(v)
    }

    /// `payload`, as a schema registry's serializer frames it: a datum, except that a schema
    /// of `bytes` alone is the bytes themselves, with no length before them (Confluent's
    /// serializer writes a top-level `bytes` raw, and its deserializer reads it so).
    pub fn decode_registered(&self, payload: &[u8]) -> Result<Value, JsonError> {
        match &self.schemas.root {
            Schema::Bytes(l) => bytes_in(
                &mut Cursor::registered(payload, self.values_per_byte),
                payload.len(),
                l,
            ),
            _ => self.decode(payload),
        }
    }

    /// What the schema says a datum is, for its columns' types ([`shapeshift_core::Declared`]):
    /// `int` and `long` are `int64` and `float` and `double` are `float64` (Avro reads a value
    /// written as the narrower type as the wider, so a later version that widens a field keeps
    /// its column's type); a `timestamp-` is `timestamptz` and a `local-timestamp-` is
    /// `timestamp`; a `date` is a date and a time a string; bytes and fixed are `binary`, and a
    /// `decimal` is `float64` up to 15 digits and a string past them (as it reads); an enum is
    /// a string. A union of null and one type is that type; of more, open. At most
    /// [`MOST_DECLARED`] declarations, [`MOST_DECLARED_DEPTH`] deep: past them, open.
    pub fn declared(&self) -> Declared {
        let mut left = MOST_DECLARED;
        declared_of(
            &self.schemas.root,
            &self.schemas.named,
            &mut Vec::new(),
            &mut left,
            0,
        )
    }
}

/// `s`'s declaration, `depth` within others ([`MOST_DECLARED_DEPTH`]), with `left` more to read.
fn declared_of(
    s: &Schema,
    named: &[Schema],
    within: &mut Vec<usize>,
    left: &mut usize,
    depth: usize,
) -> Declared {
    if *left == 0 || depth >= MOST_DECLARED_DEPTH {
        return Declared::Open;
    }
    *left -= 1;
    let depth = depth + 1;
    match s {
        Schema::Null => Declared::Null,
        Schema::Boolean => Declared::Scalar(ColumnType::Bool),
        Schema::Int(l) | Schema::Long(l) => Declared::Scalar(match l {
            Logical::Date => ColumnType::Date,
            Logical::TimeMillis | Logical::TimeMicros => ColumnType::String,
            Logical::TimestampMillis | Logical::TimestampMicros | Logical::TimestampNanos => {
                ColumnType::TimestampTz
            }
            Logical::LocalTimestampMillis
            | Logical::LocalTimestampMicros
            | Logical::LocalTimestampNanos => ColumnType::Timestamp,
            Logical::None | Logical::Decimal { .. } => ColumnType::Int64,
        }),
        Schema::Float | Schema::Double => Declared::Scalar(ColumnType::Float64),
        Schema::Bytes(l) | Schema::Fixed(_, l) => Declared::Scalar(match l {
            Logical::Decimal { precision, .. } if *precision <= 15 => ColumnType::Float64,
            Logical::Decimal { .. } => ColumnType::String,
            _ => ColumnType::Binary,
        }),
        Schema::String | Schema::Enum(_) => Declared::Scalar(ColumnType::String),
        Schema::Record(fields) => Declared::Record(
            fields
                .iter()
                .map(|(n, f)| (n.clone(), declared_of(f, named, within, left, depth)))
                .collect(),
        ),
        Schema::Array(_) => Declared::Array,
        Schema::Map(_) => Declared::Object,
        Schema::Union(branches) => {
            let mut values = branches.iter().filter(|b| !matches!(b, Schema::Null));
            match (values.next(), values.next()) {
                (Some(one), None) => declared_of(one, named, within, left, depth),
                // Only null.
                (None, _) => Declared::Null,
                _ => Declared::Open,
            }
        }
        // A record within itself has no columns to list: its value is an object.
        Schema::Ref(i) if within.contains(i) => Declared::Object,
        Schema::Ref(i) => {
            within.push(*i);
            let d = declared_of(&named[*i], named, within, left, depth);
            within.pop();
            d
        }
    }
}

/// How deep a datum may nest (a recursive record holding itself).
const MOST_DEPTH: usize = 200;

struct Cursor<'b> {
    buf: &'b [u8],
    at: usize,
    /// Where reading must stop: the block's end, or a sized array or map block's while its
    /// items are read.
    end: usize,
    /// Values this datum has decoded so far, and the most it may ([`MOST_VALUES`]).
    items: u64,
    most_items: u64,
    /// Text this datum has decoded so far, and the most it may ([`MOST_DATUM_TEXT`]).
    text: u64,
    most_text: u64,
    /// A registered datum's values a byte ([`Cursor::registered`]), for its refusals to name.
    per_byte: u32,
}

impl<'b> Cursor<'b> {
    fn new(buf: &'b [u8], at: usize) -> Self {
        Cursor {
            buf,
            at,
            end: buf.len(),
            items: 0,
            most_items: MOST_VALUES,
            text: 0,
            most_text: MOST_DATUM_TEXT,
            per_byte: 0,
        }
    }

    /// A registered datum, `buf` whole: bounded for its length too, at `per_byte` values a
    /// byte ([`crate::cap::registered`]).
    fn registered(buf: &'b [u8], per_byte: u32) -> Self {
        let (most_items, most_text) =
            crate::cap::registered(buf.len(), per_byte, MOST_VALUES, MOST_DATUM_TEXT);
        Cursor {
            most_items,
            most_text,
            per_byte,
            ..Cursor::new(buf, 0)
        }
    }

    /// The refusal of a datum of more than [`Cursor::most_items`] values.
    fn too_many(&self) -> JsonError {
        bad(format!(
            "a datum of more than {} values{}",
            self.most_items,
            crate::cap::held(self.buf.len(), self.per_byte, self.most_items, MOST_VALUES)
        ))
    }

    /// Charge `n` bytes of text to the datum, before they are allocated.
    fn charge(&mut self, n: usize) -> Result<(), JsonError> {
        self.text = self.text.saturating_add(n as u64);
        if self.text > self.most_text {
            let most = match self.most_text {
                m if m % (1 << 20) == 0 => format!("{} MiB", m >> 20),
                m => format!("{m} bytes"),
            };
            return Err(bad(format!(
                "a datum of more than {most} of text{}",
                crate::cap::held(
                    self.buf.len(),
                    self.per_byte,
                    self.most_text,
                    MOST_DATUM_TEXT
                )
            )));
        }
        Ok(())
    }

    /// The next `n` bytes, borrowed from the block itself (not from this cursor), so a string
    /// on a tape can point into them.
    fn take(&mut self, n: usize) -> Result<&'b [u8], JsonError> {
        let end = self
            .at
            .checked_add(n)
            .filter(|&e| e <= self.end)
            .ok_or_else(|| bad("a datum runs past its block"))?;
        let s = &self.buf[self.at..end];
        self.at = end;
        Ok(s)
    }

    fn long(&mut self) -> Result<i64, JsonError> {
        let mut v: u64 = 0;
        for shift in (0..64).step_by(7) {
            let b = *self.take(1)?.first().expect("one byte");
            // The tenth byte holds the 64th bit alone.
            if shift == 63 && b > 1 {
                return Err(bad("a varint past 64 bits"));
            }
            v |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                return Ok(((v >> 1) as i64) ^ -((v & 1) as i64));
            }
        }
        Err(bad("a varint longer than 10 bytes"))
    }

    fn len(&mut self) -> Result<usize, JsonError> {
        let n = self.long()?;
        usize::try_from(n)
            .ok()
            .filter(|&n| n as u64 <= MOST_LENGTH)
            .ok_or_else(|| bad(format!("a length of {n}")))
    }
}

fn number(f: f64) -> Value {
    Number::from_f64(f).map_or(Value::Null, Value::Number)
}

fn decode(c: &mut Cursor, s: &Schema, named: &[Schema], depth: usize) -> Result<Value, JsonError> {
    if depth > MOST_DEPTH {
        return Err(bad(format!("a datum nested past {MOST_DEPTH} levels")));
    }
    // A value is counted once: a reference to a named type, or a union's choice of branch, is
    // the value it leads to, which counts itself.
    if !matches!(s, Schema::Ref(_) | Schema::Union(_)) {
        c.items += 1;
        if c.items > c.most_items {
            return Err(c.too_many());
        }
    }
    Ok(match s {
        Schema::Null => Value::Null,
        // A boolean is one byte, 0 or 1; anything else was not written as one.
        Schema::Boolean => match c.take(1)?[0] {
            0 => Value::Bool(false),
            1 => Value::Bool(true),
            b => {
                return Err(bad(format!(
                    "a boolean written as the byte {b}, not 0 or 1"
                )))
            }
        },
        Schema::Int(l) | Schema::Long(l) => {
            let v = c.long()?;
            // An `int` is 32 bits: a wider varint was not written as one.
            if matches!(s, Schema::Int(_)) && i32::try_from(v).is_err() {
                return Err(bad(format!("an int of {v}, past 32 bits")));
            }
            // A date or time's text is charged as any other text is (a few dozen bytes).
            let text = match l {
                Logical::Date => date(v),
                Logical::TimeMillis => time(v.saturating_mul(1_000)),
                Logical::TimeMicros => time(v),
                Logical::TimestampMillis | Logical::LocalTimestampMillis => {
                    instant(i128::from(v) * 1_000_000)
                }
                Logical::TimestampMicros | Logical::LocalTimestampMicros => {
                    instant(i128::from(v) * 1_000)
                }
                Logical::TimestampNanos | Logical::LocalTimestampNanos => instant(i128::from(v)),
                _ => return Ok(Value::from(v)),
            };
            if let Value::String(t) = &text {
                c.charge(t.len())?;
            }
            text
        }
        Schema::Float => {
            let b = c.take(4)?;
            let f = f32::from_le_bytes([b[0], b[1], b[2], b[3]]);
            number(f.to_string().parse().unwrap_or(f64::from(f)))
        }
        Schema::Double => {
            let b = c.take(8)?;
            number(f64::from_le_bytes(b.try_into().expect("eight bytes")))
        }
        Schema::Bytes(l) => {
            let n = c.len()?;
            bytes_in(c, n, l)?
        }
        Schema::Fixed(n, l) => bytes_in(c, *n, l)?,
        Schema::String => {
            let n = c.len()?;
            c.charge(n)?;
            Value::String(utf8(c.take(n)?, "a string")?)
        }
        Schema::Record(fields) => {
            let mut m = Map::with_capacity(fields.len());
            for (name, f) in fields {
                c.charge(name.len())?;
                m.insert(name.clone(), decode(c, f, named, depth + 1)?);
            }
            Value::Object(m)
        }
        Schema::Enum(symbols) => {
            let i = c.long()?;
            let s = usize::try_from(i)
                .ok()
                .and_then(|i| symbols.get(i))
                .ok_or_else(|| bad(format!("enum symbol {i} of {}", symbols.len())))?;
            c.charge(s.len())?;
            Value::String(s.clone())
        }
        Schema::Array(items) => {
            let mut out = Vec::new();
            each_block(c, |c| {
                out.push(decode(c, items, named, depth + 1)?);
                Ok(())
            })?;
            Value::Array(out)
        }
        Schema::Map(values) => {
            let mut m = Map::new();
            each_block(c, |c| {
                let n = c.len()?;
                c.charge(n)?;
                let k = utf8(c.take(n)?, "a map key")?;
                m.insert(k, decode(c, values, named, depth + 1)?);
                Ok(())
            })?;
            Value::Object(m)
        }
        Schema::Union(branches) => {
            let i = c.long()?;
            let b = usize::try_from(i)
                .ok()
                .and_then(|i| branches.get(i))
                .ok_or_else(|| bad(format!("union branch {i} of {}", branches.len())))?;
            decode(c, b, named, depth + 1)?
        }
        Schema::Ref(i) => decode(c, &named[*i], named, depth + 1)?,
    })
}

/// An array's or a map's items: blocks of a count (negative: followed by the block's size),
/// ended by a count of 0.
fn each_block<'b>(
    c: &mut Cursor<'b>,
    mut item: impl FnMut(&mut Cursor<'b>) -> Result<(), JsonError>,
) -> Result<(), JsonError> {
    loop {
        let mut n = c.long()?;
        if n == 0 {
            return Ok(());
        }
        // A negative count is followed by the block's size in bytes, which its items must
        // fill exactly.
        let mut sized = None;
        if n < 0 {
            n = n.checked_neg().ok_or_else(|| bad("a bad item count"))?;
            let size = c.long()?;
            let size = usize::try_from(size).map_err(|_| bad(format!("a block size of {size}")))?;
            // Its items are read within it: none reads past the size it declares.
            let stop =
                c.at.checked_add(size)
                    .filter(|&e| e <= c.end)
                    .ok_or_else(|| bad("an array or map block runs past its block"))?;
            sized = Some((c.at, size, c.end));
            c.end = stop;
        }
        // Refused from its count, before its items are decoded one by one.
        if c.items.saturating_add(n as u64) > c.most_items {
            return Err(c.too_many());
        }
        let read = (0..n).try_for_each(|_| item(c));
        // The enclosing block's bound comes back however the items ended, an error included.
        if let Some((_, _, outer)) = sized {
            c.end = outer;
        }
        read?;
        if let Some((start, size, _)) = sized {
            let held = c.at - start;
            if held != size {
                return Err(bad(format!(
                    "an array or map block says it is {size} bytes, and its items are {held}"
                )));
            }
        }
    }
}

/// `b` as the UTF-8 it must be: Avro's strings and map keys are, and text made up for bytes
/// that are not (a replacement character for each) could make two keys one.
fn utf8(b: &[u8], what: &str) -> Result<String, JsonError> {
    utf8_str(b, what).map(str::to_string)
}

/// [`utf8`], borrowed: a string on a tape points into the block it was read from.
fn utf8_str<'b>(b: &'b [u8], what: &str) -> Result<&'b str, JsonError> {
    std::str::from_utf8(b).map_err(|e| bad(format!("{what} that is not UTF-8 ({e})")))
}

/// One node of a datum's tape while it is built: a node, or text the reader made (a date, a
/// timestamp, base64, a decimal's digits), by its place in the datum's text, which is fixed
/// only once the datum is whole. A place, not a slice, so an object's entries can be moved
/// into order with their text.
#[derive(Clone, Copy)]
enum Slot<'a> {
    Node(Node<'a>),
    Text(usize, usize),
}

/// A datum's tape as [`tape`] builds it.
struct TapeOut<'a, 't> {
    slots: Vec<Slot<'a>>,
    /// The text the reader makes for this datum.
    text: &'t mut String,
    /// The entries of the objects being built, innermost last: each one's key, and where its
    /// key and value start and end in `slots`.
    entries: Vec<(&'a str, usize, usize)>,
    /// An object's slots while its entries are put in order, and the order.
    moved: Vec<Slot<'a>>,
    order: Vec<usize>,
}

impl<'a> TapeOut<'a, '_> {
    fn node(&mut self, n: Node<'a>) {
        self.slots.push(Slot::Node(n));
    }

    /// The text appended since `from`, as a string on the tape.
    fn text_since(&mut self, from: usize) {
        self.slots.push(Slot::Text(from, self.text.len()));
    }

    /// End the object whose header is at `h` and whose entries start at `base` in `entries`:
    /// put them in `order` (by their place among its entries; none: as they are), and write
    /// its header.
    fn end_object(&mut self, h: usize, base: usize, order: Option<&[usize]>) {
        let len = match order {
            None => self.entries.len() - base,
            Some(order) => {
                let start = h + 1;
                self.moved.clear();
                self.moved.extend_from_slice(&self.slots[start..]);
                self.slots.truncate(start);
                for &k in order {
                    let (_, s, e) = self.entries[base + k];
                    self.slots
                        .extend_from_slice(&self.moved[s - start..e - start]);
                }
                order.len()
            }
        };
        self.entries.truncate(base);
        let count = self.slots.len() - h - 1;
        self.slots[h] = Slot::Node(Node::Object { len, count });
    }
}

/// The order a JSON object of these keys has once its value is a `serde_json` map: by key,
/// and a key given twice only once, with its last value. `None` where that is the order they
/// came in. Each key is the entry at its place in `keys`. A `serde_json` map is in key order
/// because `serde_json`'s `preserve_order` is off:
/// `a_serde_json_map_is_in_key_order_in_the_binarys_build` (shapeshift-cli's tests, built as the
/// binary is) holds the shipped build to that.
fn map_order<'k>(
    keys: impl ExactSizeIterator<Item = usize>,
    key: impl Fn(usize) -> &'k str,
    order: &mut Vec<usize>,
) -> bool {
    let n = keys.len();
    order.clear();
    order.extend(keys);
    if order.windows(2).all(|w| key(w[0]) < key(w[1])) {
        return false;
    }
    // A stable sort keeps a key's entries in the order they came, so the last of each run is
    // the one a map keeps.
    order.sort_by(|&a, &b| key(a).cmp(key(b)));
    let mut kept = 0;
    for r in 0..n {
        if r + 1 < n && key(order[r + 1]) == key(order[r]) {
            continue;
        }
        order[kept] = order[r];
        kept += 1;
    }
    order.truncate(kept);
    true
}

/// A record's fields in the order its datum's object has on a tape ([`map_order`]): `None`
/// where that is the schema's.
fn record_order(fields: &[(String, Schema)]) -> Option<Vec<usize>> {
    let mut order = Vec::new();
    map_order(0..fields.len(), |i| fields[i].0.as_str(), &mut order).then_some(order)
}

/// The named types a datum's tape is read with, and each record's order of fields
/// ([`record_order`]).
struct Named<'a> {
    named: &'a [Schema],
    orders: &'a [Option<Vec<usize>>],
}

fn int_node(v: i64) -> Node<'static> {
    // As simd-json parses an integer's text: one with no sign is unsigned.
    Node::Static(match u64::try_from(v) {
        Ok(u) => StaticNode::U64(u),
        Err(_) => StaticNode::I64(v),
    })
}

/// [`number`] on a tape: a float, or null where JSON has none.
fn float_node(f: f64) -> Node<'static> {
    Node::Static(if f.is_finite() {
        StaticNode::F64(f)
    } else {
        StaticNode::Null
    })
}

/// [`decode`], onto a tape: one datum's nodes appended to `out`, the tape simd-json makes of
/// the text of [`decode`]'s value, node for node. A string, a map key and a field name point
/// into the block or the schema; the text the reader makes is kept in `out.text`. Each object
/// has its entries as a `serde_json` map has them ([`map_order`]). The same values are counted
/// and the same text charged, in the same order, so a datum is refused for what [`decode`]
/// refuses it for, with the same words. `ix` is the named type `s` is, where it is one.
fn tape<'a>(
    c: &mut Cursor<'a>,
    s: &'a Schema,
    cx: &Named<'a>,
    depth: usize,
    ix: Option<usize>,
    out: &mut TapeOut<'a, '_>,
) -> Result<(), JsonError> {
    if depth > MOST_DEPTH {
        return Err(bad(format!("a datum nested past {MOST_DEPTH} levels")));
    }
    if !matches!(s, Schema::Ref(_) | Schema::Union(_)) {
        c.items += 1;
        if c.items > c.most_items {
            return Err(c.too_many());
        }
    }
    match s {
        Schema::Null => out.node(Node::Static(StaticNode::Null)),
        Schema::Boolean => match c.take(1)?[0] {
            0 => out.node(Node::Static(StaticNode::Bool(false))),
            1 => out.node(Node::Static(StaticNode::Bool(true))),
            b => {
                return Err(bad(format!(
                    "a boolean written as the byte {b}, not 0 or 1"
                )))
            }
        },
        Schema::Int(l) | Schema::Long(l) => {
            let v = c.long()?;
            if matches!(s, Schema::Int(_)) && i32::try_from(v).is_err() {
                return Err(bad(format!("an int of {v}, past 32 bits")));
            }
            let from = out.text.len();
            let made = match l {
                Logical::Date => date_into(v, out.text),
                Logical::TimeMillis => time_into(v.saturating_mul(1_000), out.text),
                Logical::TimeMicros => time_into(v, out.text),
                Logical::TimestampMillis | Logical::LocalTimestampMillis => {
                    instant_into(i128::from(v) * 1_000_000, out.text)
                }
                Logical::TimestampMicros | Logical::LocalTimestampMicros => {
                    instant_into(i128::from(v) * 1_000, out.text)
                }
                Logical::TimestampNanos | Logical::LocalTimestampNanos => {
                    instant_into(i128::from(v), out.text)
                }
                _ => {
                    out.node(int_node(v));
                    return Ok(());
                }
            };
            if made {
                c.charge(out.text.len() - from)?;
                out.text_since(from);
            } else {
                out.node(Node::Static(StaticNode::Null));
            }
        }
        Schema::Float => {
            let b = c.take(4)?;
            let f = f32::from_le_bytes([b[0], b[1], b[2], b[3]]);
            out.node(float_node(f.to_string().parse().unwrap_or(f64::from(f))));
        }
        Schema::Double => {
            let b = c.take(8)?;
            out.node(float_node(f64::from_le_bytes(
                b.try_into().expect("eight bytes"),
            )));
        }
        Schema::Bytes(l) => {
            let n = c.len()?;
            bytes_onto(c, n, l, out)?;
        }
        Schema::Fixed(n, l) => bytes_onto(c, *n, l, out)?,
        Schema::String => {
            let n = c.len()?;
            c.charge(n)?;
            out.node(Node::String(utf8_str(c.take(n)?, "a string")?));
        }
        Schema::Record(fields) => {
            let h = out.slots.len();
            out.node(Node::Object { len: 0, count: 0 });
            let base = out.entries.len();
            for (name, f) in fields {
                c.charge(name.len())?;
                let start = out.slots.len();
                out.node(Node::String(name));
                tape(c, f, cx, depth + 1, None, out)?;
                out.entries.push((name.as_str(), start, out.slots.len()));
            }
            match ix.and_then(|i| cx.orders.get(i)) {
                Some(order) => out.end_object(h, base, order.as_deref()),
                // Never reached for a parsed schema: the parser names every record type
                // (`Schema::Record` is built only as a named type, reached by `Schema::Ref`),
                // and `Ref` passes its place. Kept so a record reached otherwise is still right.
                None => out.end_object(h, base, record_order(fields).as_deref()),
            }
        }
        Schema::Enum(symbols) => {
            let i = c.long()?;
            let s = usize::try_from(i)
                .ok()
                .and_then(|i| symbols.get(i))
                .ok_or_else(|| bad(format!("enum symbol {i} of {}", symbols.len())))?;
            c.charge(s.len())?;
            out.node(Node::String(s));
        }
        Schema::Array(items) => {
            let h = out.slots.len();
            out.node(Node::Array { len: 0, count: 0 });
            let mut len = 0;
            each_block(c, |c| {
                tape(c, items, cx, depth + 1, None, out)?;
                len += 1;
                Ok(())
            })?;
            let count = out.slots.len() - h - 1;
            out.slots[h] = Slot::Node(Node::Array { len, count });
        }
        Schema::Map(values) => {
            let h = out.slots.len();
            out.node(Node::Object { len: 0, count: 0 });
            let base = out.entries.len();
            each_block(c, |c| {
                let n = c.len()?;
                c.charge(n)?;
                let k = utf8_str(c.take(n)?, "a map key")?;
                let start = out.slots.len();
                out.node(Node::String(k));
                tape(c, values, cx, depth + 1, None, out)?;
                out.entries.push((k, start, out.slots.len()));
                Ok(())
            })?;
            let mut order = std::mem::take(&mut out.order);
            let entries = &out.entries[base..];
            let moved = map_order(0..entries.len(), |i| entries[i].0, &mut order);
            out.end_object(h, base, moved.then_some(order.as_slice()));
            out.order = order;
        }
        Schema::Union(branches) => {
            let i = c.long()?;
            let b = usize::try_from(i)
                .ok()
                .and_then(|i| branches.get(i))
                .ok_or_else(|| bad(format!("union branch {i} of {}", branches.len())))?;
            tape(c, b, cx, depth + 1, None, out)?;
        }
        Schema::Ref(i) => tape(c, &cx.named[*i], cx, depth + 1, Some(*i), out)?,
    }
    Ok(())
}

/// [`bytes_in`], onto a tape: base64 or a decimal's text in the datum's text, a decimal a
/// float holds as one.
fn bytes_onto<'a>(
    c: &mut Cursor<'a>,
    n: usize,
    l: &Logical,
    out: &mut TapeOut<'a, '_>,
) -> Result<(), JsonError> {
    if let Logical::Decimal { scale, precision } = l {
        match decimal(c.take(n)?, *scale, *precision)? {
            Value::String(s) => {
                c.charge(s.len())?;
                let from = out.text.len();
                out.text.push_str(&s);
                out.text_since(from);
            }
            Value::Number(f) => out.node(float_node(f.as_f64().unwrap_or(f64::NAN))),
            _ => out.node(Node::Static(StaticNode::Null)),
        }
        return Ok(());
    }
    c.charge(n.div_ceil(3).saturating_mul(4))?;
    let b = c.take(n)?;
    let from = out.text.len();
    base64::engine::general_purpose::STANDARD.encode_string(b, out.text);
    out.text_since(from);
    Ok(())
}

/// `n` bytes as their value, charged to the datum: base64's text before it is made, a decimal's
/// digits (no more than [`MOST_DECIMAL_DIGITS`] and a scale's) once they are.
fn bytes_in(c: &mut Cursor, n: usize, l: &Logical) -> Result<Value, JsonError> {
    let decimal = matches!(l, Logical::Decimal { .. });
    if !decimal {
        c.charge(n.div_ceil(3).saturating_mul(4))?;
    }
    let v = bytes_value(c.take(n)?, l)?;
    if let (true, Value::String(s)) = (decimal, &v) {
        c.charge(s.len())?;
    }
    Ok(v)
}

fn bytes_value(b: &[u8], l: &Logical) -> Result<Value, JsonError> {
    match l {
        Logical::Decimal { scale, precision } => decimal(b, *scale, *precision),
        _ => Ok(Value::String(
            base64::engine::general_purpose::STANDARD.encode(b),
        )),
    }
}

/// A decimal's two's-complement big-endian unscaled value, at `scale`: a number while a float
/// holds it exactly (15 digits), else its text. Its annotation is one Avro allows
/// ([`decimal_of`]). A value of more than [`MOST_DECIMAL_DIGITS`] digits, or a scale past them,
/// is an error: its bytes are bounded before any digit is worked out, so a long datum costs no
/// more than a short one.
fn decimal(b: &[u8], scale: u64, precision: u64) -> Result<Value, JsonError> {
    if b.is_empty() {
        return Ok(Value::String(String::new()));
    }
    if scale > MOST_DECIMAL_DIGITS {
        return Err(bad(format!(
            "a decimal's scale of {scale} is past the {MOST_DECIMAL_DIGITS} digits this reader \
             writes out"
        )));
    }
    let negative = b[0] & 0x80 != 0;
    // The sign's padding (leading 0x00 before a positive byte, 0xff before a negative one) is
    // no part of the value's width.
    let fill = if negative { 0xff } else { 0x00 };
    let mut b = b;
    while b.len() > 1 && b[0] == fill && (b[1] & 0x80) == (fill & 0x80) {
        b = &b[1..];
    }
    let past = || {
        bad(format!(
            "a decimal value is past the {MOST_DECIMAL_DIGITS} digits this reader writes out"
        ))
    };
    if b.len() > MOST_DECIMAL_BYTES {
        return Err(past());
    }
    let digits = magnitude_digits(b, negative);
    if digits.len() as u64 > MOST_DECIMAL_DIGITS {
        return Err(past());
    }
    let scale = scale as usize;
    let text = if scale == 0 {
        digits.clone()
    } else if digits.len() > scale {
        format!(
            "{}.{}",
            &digits[..digits.len() - scale],
            &digits[digits.len() - scale..]
        )
    } else {
        format!("0.{}{digits}", "0".repeat(scale - digits.len()))
    };
    let text = if negative && digits != "0" {
        format!("-{text}")
    } else {
        text
    };
    if precision.max(digits.len() as u64) <= 15 {
        if let Ok(f) = text.parse::<f64>() {
            return Ok(number(f));
        }
    }
    Ok(Value::String(text))
}

/// The decimal digits of a two's-complement big-endian integer's magnitude, of any width.
fn magnitude_digits(b: &[u8], negative: bool) -> String {
    // The magnitude: the bytes as they are, or, negative, inverted plus one.
    let mut mag: Vec<u8> = if negative {
        let mut m: Vec<u8> = b.iter().map(|x| !x).collect();
        for x in m.iter_mut().rev() {
            let (v, carry) = x.overflowing_add(1);
            *x = v;
            if !carry {
                break;
            }
        }
        m
    } else {
        b.to_vec()
    };
    // Divide by ten until nothing is left; the remainders are the digits, last first.
    let mut out = Vec::new();
    while mag.iter().any(|&x| x != 0) {
        let mut rem = 0u32;
        for x in mag.iter_mut() {
            let cur = (rem << 8) | u32::from(*x);
            *x = (cur / 10) as u8;
            rem = cur % 10;
        }
        out.push(b'0' + rem as u8);
    }
    if out.is_empty() {
        out.push(b'0');
    }
    out.reverse();
    String::from_utf8(out).expect("ASCII digits")
}

/// Text `write` appends to a new string, as a value: null where it writes none.
fn text_value(write: impl FnOnce(&mut String) -> bool) -> Value {
    let mut s = String::new();
    if write(&mut s) {
        Value::String(s)
    } else {
        Value::Null
    }
}

fn date(days: i64) -> Value {
    text_value(|s| date_into(days, s))
}

/// A date's text, from days since the epoch, appended to `out`; `false` (and nothing
/// appended) where no date is that many days from it.
fn date_into(days: i64, out: &mut String) -> bool {
    use std::fmt::Write as _;
    i32::try_from(days)
        .ok()
        .and_then(|d| chrono::NaiveDate::from_num_days_from_ce_opt(d.checked_add(719_163)?))
        .is_some_and(|d| write!(out, "{}", d.format("%Y-%m-%d")).is_ok())
}

fn time(micros: i64) -> Value {
    text_value(|s| time_into(micros, s))
}

/// A time of day's text, from microseconds since midnight, appended to `out`; `false` where
/// it is not one.
fn time_into(micros: i64, out: &mut String) -> bool {
    use std::fmt::Write as _;
    let secs = micros.div_euclid(1_000_000);
    let frac = micros.rem_euclid(1_000_000);
    chrono::NaiveTime::from_num_seconds_from_midnight_opt(
        u32::try_from(secs).unwrap_or(u32::MAX),
        (frac * 1_000) as u32,
    )
    .is_some_and(|t| write!(out, "{}", t.format("%H:%M:%S%.f")).is_ok())
}

/// An instant from nanoseconds since the epoch, as RFC 3339 in UTC.
pub(crate) fn instant(nanos: i128) -> Value {
    text_value(|s| instant_into(nanos, s))
}

/// [`instant`]'s text appended to `out`; `false` where no instant is that far from the epoch.
fn instant_into(nanos: i128, out: &mut String) -> bool {
    let secs = nanos.div_euclid(1_000_000_000);
    let sub = nanos.rem_euclid(1_000_000_000) as u32;
    i64::try_from(secs)
        .ok()
        .and_then(|s| chrono::DateTime::from_timestamp(s, sub))
        .map(|t| out.push_str(&t.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)))
        .is_some()
}

fn read_long_or_end<R: Read>(r: &mut R) -> Result<Option<i64>, JsonError> {
    let mut v: u64 = 0;
    for (i, shift) in (0..64).step_by(7).enumerate() {
        let mut b = [0u8; 1];
        // An interrupted read took no byte: it is tried again for the same one.
        loop {
            match r.read(&mut b) {
                Ok(0) if i == 0 => return Ok(None),
                Ok(0) => return Err(bad("the file ends inside a varint")),
                Ok(_) => break,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(JsonError::Io(e)),
            }
        }
        if shift == 63 && b[0] > 1 {
            return Err(bad("a varint past 64 bits"));
        }
        v |= u64::from(b[0] & 0x7f) << shift;
        if b[0] & 0x80 == 0 {
            return Ok(Some(((v >> 1) as i64) ^ -((v & 1) as i64)));
        }
    }
    Err(bad("a varint longer than 10 bytes"))
}

fn read_long<R: Read>(r: &mut R) -> Result<i64, JsonError> {
    read_long_or_end(r)?.ok_or_else(|| bad("the file ends where a number was due"))
}

/// A header key's or value's length, charged to what is `left` of the header's bytes before any
/// of them is read: one past it is refused as it is declared.
fn header_len<R: Read>(r: &mut R, left: &mut u64) -> Result<u64, JsonError> {
    let n = read_long(r)?;
    let n = u64::try_from(n)
        .ok()
        .filter(|&n| n <= MOST_LENGTH)
        .ok_or_else(|| bad(format!("a header value of {n} bytes")))?;
    *left = left.checked_sub(n).ok_or_else(|| {
        bad(format!(
            "a header of more than {} MiB",
            MOST_HEADER_BYTES >> 20
        ))
    })?;
    Ok(n)
}

/// `n` bytes of the header, all of them or an error.
fn read_n<R: Read>(r: &mut R, n: u64) -> Result<Vec<u8>, JsonError> {
    let mut out = Vec::new();
    r.take(n).read_to_end(&mut out).map_err(JsonError::Io)?;
    if out.len() as u64 != n {
        return Err(bad("the file ends inside its header"));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn zz(buf: &mut Vec<u8>, v: i64) {
        let mut u = ((v << 1) ^ (v >> 63)) as u64;
        loop {
            let b = (u & 0x7f) as u8;
            u >>= 7;
            if u == 0 {
                buf.push(b);
                return;
            }
            buf.push(b | 0x80);
        }
    }

    fn str(buf: &mut Vec<u8>, s: &[u8]) {
        zz(buf, s.len() as i64);
        buf.extend_from_slice(s);
    }

    /// A container file of `schema` with one block per entry of `blocks` (count, datums).
    fn file(schema: &str, codec: &str, blocks: &[(i64, Vec<u8>)]) -> Vec<u8> {
        let mut out = b"Obj\x01".to_vec();
        zz(&mut out, 2);
        str(&mut out, b"avro.schema");
        str(&mut out, schema.as_bytes());
        str(&mut out, b"avro.codec");
        str(&mut out, codec.as_bytes());
        zz(&mut out, 0);
        let sync = *b"0123456789abcdef";
        out.extend_from_slice(&sync);
        for (n, body) in blocks {
            let packed = match codec {
                "deflate" => miniz_oxide::deflate::compress_to_vec(body, 6),
                "snappy" => {
                    let mut v = snap::raw::Encoder::new().compress_vec(body).unwrap();
                    v.extend_from_slice(&crc32(body).to_be_bytes());
                    v
                }
                _ => body.clone(),
            };
            zz(&mut out, *n);
            zz(&mut out, packed.len() as i64);
            out.extend_from_slice(&packed);
            out.extend_from_slice(&sync);
        }
        out
    }

    const ORDER: &str = r#"{"type":"record","name":"Order","namespace":"shop","fields":[
        {"name":"id","type":"long"},
        {"name":"status","type":{"type":"enum","name":"Status","symbols":["NEW","PAID"]}},
        {"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}},
        {"name":"rate","type":"float"},
        {"name":"day","type":{"type":"int","logicalType":"date"}},
        {"name":"at","type":{"type":"long","logicalType":"timestamp-micros"}},
        {"name":"note","type":["null","string"],"default":null},
        {"name":"tags","type":{"type":"array","items":"string"}},
        {"name":"attrs","type":{"type":"map","values":"int"}},
        {"name":"next","type":["null","Order"],"default":null}
    ]}"#;

    fn order(id: i64, note: Option<&str>, next: Option<i64>) -> Vec<u8> {
        let mut b = Vec::new();
        zz(&mut b, id);
        zz(&mut b, 1); // PAID
        str(&mut b, &[0x30, 0x39]); // 12345 → 123.45
        b.extend_from_slice(&0.1f32.to_le_bytes());
        zz(&mut b, 20_421); // 2025-11-29
        zz(&mut b, 1_764_374_400_123_456); // 2025-11-29T00:00:00.123456Z
        match note {
            None => zz(&mut b, 0),
            Some(n) => {
                zz(&mut b, 1);
                str(&mut b, n.as_bytes());
            }
        }
        zz(&mut b, 2);
        str(&mut b, b"a");
        str(&mut b, b"b");
        zz(&mut b, 0);
        zz(&mut b, -1); // a map block with its size: the key (2 bytes) and the value (1)
        zz(&mut b, 3);
        str(&mut b, b"k");
        zz(&mut b, 7);
        zz(&mut b, 0);
        match next {
            None => zz(&mut b, 0),
            Some(n) => {
                zz(&mut b, 1);
                b.extend(order(n, None, None));
            }
        }
        b
    }

    /// Every datum of `bytes` read both ways, in step: straight onto a tape, and as a value
    /// whose text simd-json parses onto one, as `OwnedTape` did. The two tapes must be one,
    /// node for node; an error must be the same error.
    fn tapes_agree(bytes: &[u8]) -> usize {
        let mut values = AvroReader::new(bytes).unwrap();
        let mut taped = AvroReader::new(bytes).unwrap();
        let mut n = 0;
        loop {
            let (v, t) = (values.next(), taped.next_tape());
            match (v, t) {
                (None, None) => return n,
                (Some(Ok(v)), Some(Ok(t))) => {
                    let mut text = serde_json::to_vec(&v).unwrap();
                    let parsed = simd_json::to_tape(&mut text).unwrap();
                    assert_eq!(t.0, parsed.0, "datum {n}: {v}");
                }
                (Some(Err(a)), Some(Err(b))) => {
                    assert_eq!(a.to_string(), b.to_string(), "datum {n}");
                }
                (v, t) => panic!(
                    "datum {n}: a value {:?}, a tape {:?}",
                    v.map(|r| r.map_err(|e| e.to_string())),
                    t.map(|r| r.map(|t| t.0.len()).map_err(|e| e.to_string()))
                ),
            }
            n += 1;
        }
    }

    /// A record whose fields are out of order, one name twice, and every type and logical type.
    const WIDE: &str = r#"{"type":"record","name":"W","fields":[
        {"name":"z","type":"boolean"},
        {"name":"a","type":"int"},
        {"name":"m","type":"null"},
        {"name":"a","type":"long"},
        {"name":"d","type":"double"},
        {"name":"raw","type":"bytes"},
        {"name":"fx","type":{"type":"fixed","name":"F4","size":4}},
        {"name":"big","type":{"type":"fixed","name":"D16","size":16,"logicalType":"decimal","precision":38,"scale":4}},
        {"name":"tiny","type":{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}},
        {"name":"tm","type":{"type":"int","logicalType":"time-millis"}},
        {"name":"tu","type":{"type":"long","logicalType":"time-micros"}},
        {"name":"ts","type":{"type":"long","logicalType":"timestamp-millis"}},
        {"name":"tn","type":{"type":"long","logicalType":"timestamp-nanos"}},
        {"name":"lt","type":{"type":"long","logicalType":"local-timestamp-micros"}},
        {"name":"day","type":{"type":"int","logicalType":"date"}},
        {"name":"s","type":"string"},
        {"name":"kv","type":{"type":"map","values":{"type":"array","items":{"type":"record","name":"In","fields":[
            {"name":"y","type":"int"},{"name":"x","type":["null","string"]}]}}}},
        {"name":"e","type":{"type":"record","name":"Empty","fields":[]}},
        {"name":"arr","type":{"type":"array","items":"long"}},
        {"name":"f","type":"float"}
    ]}"#;

    /// A datum of [`WIDE`]: `odd` picks the other values (a NaN, an empty decimal, a date past
    /// any calendar, a map already in order).
    fn wide(odd: bool) -> Vec<u8> {
        let mut b = Vec::new();
        b.push(u8::from(!odd));
        zz(&mut b, -7);
        zz(&mut b, 9_000_000_000);
        let d = if odd { f64::NAN } else { -2.5e-300 };
        b.extend_from_slice(&d.to_le_bytes());
        str(&mut b, &[0, 255, 10]);
        b.extend_from_slice(b"\x00\x01\xfe\xff");
        b.extend_from_slice(&(-123_456_789_012_345_678_901_234i128).to_be_bytes());
        str(&mut b, if odd { &[] } else { &[0x04, 0xd2] });
        zz(&mut b, 49_500_250);
        zz(&mut b, 49_500_250_000);
        zz(&mut b, 1_764_374_400_123);
        zz(&mut b, 1_764_374_400_123_456_789);
        zz(&mut b, 1_764_374_400_123_456);
        zz(&mut b, if odd { i64::from(i32::MAX) } else { 20_421 });
        str(&mut b, "é \"q\" \\ \n ✓".as_bytes());
        let inner = |b: &mut Vec<u8>, y: i64, x: Option<&str>| {
            zz(b, 1);
            zz(b, y);
            match x {
                None => zz(b, 0),
                Some(x) => {
                    zz(b, 1);
                    str(b, x.as_bytes());
                }
            }
            zz(b, 0);
        };
        if odd {
            zz(&mut b, 2);
            str(&mut b, b"a");
            inner(&mut b, 5, None);
            str(&mut b, b"b");
            inner(&mut b, 6, Some("q"));
        } else {
            // Out of order, and `b` twice: the last is the one a map keeps.
            zz(&mut b, 3);
            str(&mut b, b"b");
            inner(&mut b, 1, Some("p"));
            str(&mut b, b"a");
            zz(&mut b, 0);
            str(&mut b, b"b");
            inner(&mut b, 2, None);
        }
        zz(&mut b, 0);
        zz(&mut b, 2);
        zz(&mut b, -1);
        zz(&mut b, i64::MIN);
        zz(&mut b, 0);
        b.extend_from_slice(&0.1f32.to_le_bytes());
        b
    }

    #[test]
    fn a_datum_on_a_tape_is_the_tape_of_its_value_in_every_codec() {
        let mut one = Vec::new();
        for odd in [false, true, false] {
            one.extend(wide(odd));
        }
        let mut orders = Vec::new();
        orders.extend(order(1, Some("first"), Some(2)));
        orders.extend(order(-3, None, None));
        for codec in ["null", "deflate", "snappy"] {
            assert_eq!(tapes_agree(&file(WIDE, codec, &[(3, one.clone())])), 3);
            // A datum to a block, and an empty block between.
            let blocks = [(1, wide(true)), (0, Vec::new()), (1, wide(false))];
            assert_eq!(tapes_agree(&file(WIDE, codec, &blocks)), 2);
            assert_eq!(tapes_agree(&file(ORDER, codec, &[(2, orders.clone())])), 2);
        }
        // A record and a map already in the tape's order, which are written as they were read.
        const SORTED: &str = r#"{"type":"record","name":"S","fields":[
            {"name":"a","type":"long"},
            {"name":"b","type":{"type":"array","items":"string"}},
            {"name":"c","type":{"type":"map","values":"int"}}]}"#;
        let mut s = Vec::new();
        zz(&mut s, 5);
        zz(&mut s, 1);
        str(&mut s, b"x");
        zz(&mut s, 0);
        zz(&mut s, 2);
        str(&mut s, b"k1");
        zz(&mut s, 1);
        str(&mut s, b"k2");
        zz(&mut s, 2);
        zz(&mut s, 0);
        assert_eq!(
            tapes_agree(&file(SORTED, "null", &[(2, [s.clone(), s].concat())])),
            2
        );
        // What the tape holds, said once outright: the fields by name, `a` the long (its last),
        // the map's `b` its last array, the text the reader made, a NaN null.
        let f = file(WIDE, "null", &[(2, [wide(false), wide(true)].concat())]);
        let mut r = AvroReader::new(f.as_slice()).unwrap();
        let t = r.next_tape().unwrap().unwrap();
        let v = crate::tape::tape_to_serde(t.as_value());
        let keys: Vec<&str> = v.as_object().unwrap().keys().map(String::as_str).collect();
        assert_eq!(
            keys,
            [
                "a", "arr", "big", "d", "day", "e", "f", "fx", "kv", "lt", "m", "raw", "s", "tiny",
                "tm", "tn", "ts", "tu", "z"
            ]
        );
        assert_eq!(v["a"], json!(9_000_000_000i64));
        assert_eq!(v["kv"], json!({"a": [], "b": [{"x": null, "y": 2}]}));
        assert_eq!(v["big"], json!("-12345678901234567890.1234"));
        assert_eq!(v["tiny"], json!(12.34));
        assert_eq!(v["tm"], json!("13:45:00.250"));
        assert_eq!(v["arr"], json!([-1, i64::MIN]));
        let t = r.next_tape().unwrap().unwrap();
        let v = crate::tape::tape_to_serde(t.as_value());
        assert_eq!(
            (&v["d"], &v["tiny"], &v["day"]),
            (&json!(null), &json!(""), &json!(null))
        );
        assert!(r.next_tape().is_none());
    }

    #[test]
    fn a_serde_json_map_is_in_key_order() {
        // A tape's objects are in a `serde_json` map's order, which is by key only while
        // `serde_json`'s `preserve_order` is off. Were it turned on, this fails first.
        let v = json!({"b": 1, "a": 2, "c": 3});
        let keys: Vec<&str> = v.as_object().unwrap().keys().map(String::as_str).collect();
        assert_eq!(keys, ["a", "b", "c"]);
    }

    #[test]
    fn values_and_tapes_read_from_one_place_in_the_file_and_fail_alike() {
        let all: Vec<u8> = [wide(false), wide(true), wide(false)].concat();
        // The second datum's block ends inside it: both ways read the first, then refuse the
        // second with the same words, and read nothing after.
        let short = all[..wide(false).len() + 5].to_vec();
        assert_eq!(tapes_agree(&file(WIDE, "deflate", &[(2, short)])), 2);
        // Inference takes values first, the run tapes after, off one reader.
        let ok = file(WIDE, "snappy", &[(3, all.clone())]);
        let mut r = AvroReader::new(ok.as_slice()).unwrap();
        let first = r.next_owned().unwrap().unwrap();
        assert_eq!(first["a"], json!(9_000_000_000i64));
        let t = r.next_tape().unwrap().unwrap();
        assert_eq!(crate::tape::tape_to_serde(t.as_value())["d"], json!(null));
        let third = r.next_owned().unwrap().unwrap();
        assert_eq!(third["tiny"], json!(12.34));
        assert!(r.next_tape().is_none() && r.next_owned().is_none());
    }

    #[test]
    fn a_container_file_reads_as_json_records_in_every_codec() {
        for codec in ["null", "deflate", "snappy"] {
            let mut two = order(1, Some("hi"), Some(9));
            two.extend(order(2, None, None));
            let f = file(ORDER, codec, &[(2, two), (1, order(3, None, None))]);
            let rows: Vec<Value> = AvroReader::new(f.as_slice())
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            assert_eq!(rows.len(), 3, "{codec}");
            assert_eq!(
                rows[0],
                json!({
                    "id": 1, "status": "PAID", "amount": 123.45, "rate": 0.1,
                    "day": "2025-11-29", "at": "2025-11-29T00:00:00.123456Z", "note": "hi",
                    "tags": ["a", "b"], "attrs": {"k": 7},
                    "next": {"id": 9, "status": "PAID", "amount": 123.45, "rate": 0.1,
                             "day": "2025-11-29", "at": "2025-11-29T00:00:00.123456Z",
                             "note": null, "tags": ["a", "b"], "attrs": {"k": 7}, "next": null},
                }),
                "{codec}"
            );
            assert_eq!(rows[2]["id"], 3);
        }
    }

    #[test]
    fn a_zstandard_block_inflates_and_a_window_past_any_level_is_refused() {
        let body = order(5, None, None);
        let packed = ruzstd::encoding::compress_to_vec(
            body.as_slice(),
            ruzstd::encoding::CompressionLevel::Fastest,
        );
        assert_eq!(inflate(Codec::Zstandard, packed).unwrap(), body);
        // A frame header asking for a 2 GiB window (exponent 21): refused unread.
        let mut huge = vec![0x28, 0xB5, 0x2F, 0xFD, 0x00, 21 << 3];
        huge.extend_from_slice(&[0; 8]);
        let e = inflate(Codec::Zstandard, huge).unwrap_err().to_string();
        assert!(e.contains("2048 MiB window"), "{e}");
    }

    #[test]
    fn what_is_not_a_readable_container_file_is_refused() {
        let e = |b: &[u8]| AvroReader::new(b).err().unwrap().to_string();
        assert!(e(b"{\"id\":1}").contains("no `Obj\\x01` magic"));
        let f = file(ORDER, "bzip2", &[]);
        assert!(e(&f).contains("codec is `bzip2`"));
        let f = file(
            r#"{"type":"record","name":"R","fields":[{"name":"x","type":"Nope"}]}"#,
            "null",
            &[],
        );
        assert!(e(&f).contains("type `Nope`"));
        // A damaged block: its sync marker, or a datum past its end.
        let mut f = file(ORDER, "null", &[(1, order(1, None, None))]);
        let n = f.len();
        f[n - 1] ^= 1;
        let err = AvroReader::new(f.as_slice())
            .unwrap()
            .next()
            .unwrap()
            .unwrap_err();
        assert!(err.to_string().contains("sync marker"), "{err}");
        let f = file(ORDER, "null", &[(2, order(1, None, None))]);
        let got: Vec<_> = AvroReader::new(f.as_slice()).unwrap().collect();
        assert!(got[0].is_ok() && got[1].as_ref().is_err(), "{got:?}");
        let first = |f: Vec<u8>| {
            AvroReader::new(f.as_slice())
                .unwrap()
                .next()
                .unwrap()
                .unwrap_err()
                .to_string()
        };
        // A snappy block whose checksum is not of what it inflates to.
        let mut f = file(ORDER, "snappy", &[(1, order(1, None, None))]);
        let crc_at = f.len() - 16 - 1;
        f[crc_at] ^= 1;
        assert!(first(f).contains("checksum"));
        // A block that says it is larger than the file holds: refused at the file's end, and
        // one past what a block may be refused from its header.
        let mut f = file(ORDER, "null", &[]);
        zz(&mut f, 1);
        zz(&mut f, 200 << 20);
        f.extend_from_slice(b"abc");
        assert!(first(f).contains("ends inside a block"));
        let mut f = file(ORDER, "null", &[]);
        zz(&mut f, 1);
        zz(&mut f, 1 << 30);
        assert!(first(f).contains("a block of"));
        // Datums that take no bytes: past 1,048,576 in one block, refused as this reader's
        // limit (the same records in smaller blocks read).
        let f = file(r#""null""#, "null", &[((1 << 20) + 1, Vec::new())]);
        assert!(first(f).contains("datums in a block"));
        // Items that take no bytes, past what one datum may hold.
        let arrays = r#"{"type":"array","items":"null"}"#;
        let mut body = Vec::new();
        for _ in 0..5 {
            zz(&mut body, 1 << 20);
        }
        zz(&mut body, 0);
        let f = file(arrays, "null", &[(1, body)]);
        assert!(first(f).contains("values"));
        // Records of records of nulls, each defined once and named by the next: no byte read,
        // and 16^6 values, past what a datum may hold.
        let mut schema = (0..16)
            .map(|i| format!(r#"{{"name":"f{i}","type":"null"}}"#))
            .collect::<Vec<_>>()
            .join(",");
        schema = format!(r#"{{"type":"record","name":"R0","fields":[{schema}]}}"#);
        for depth in 1..6 {
            let fields: Vec<String> = (0..16)
                .map(|i| {
                    let ty = if i == 0 {
                        schema.clone()
                    } else {
                        format!(r#""R{}""#, depth - 1)
                    };
                    format!(r#"{{"name":"f{i}","type":{ty}}}"#)
                })
                .collect();
            schema = format!(
                r#"{{"type":"record","name":"R{depth}","fields":[{}]}}"#,
                fields.join(",")
            );
        }
        let f = file(&schema, "null", &[(1, Vec::new())]);
        assert!(first(f).contains("values"));
        // A short name in a record whose full name carries its namespace.
        let named = r#"{"type":"record","name":"shop.Order","fields":[
            {"name":"id","type":"long"},
            {"name":"next","type":["null","Order"]}]}"#;
        let mut body = Vec::new();
        zz(&mut body, 7);
        zz(&mut body, 1);
        zz(&mut body, 8);
        zz(&mut body, 0);
        let f = file(named, "null", &[(1, body)]);
        let got: Vec<Value> = AvroReader::new(f.as_slice())
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(got, [json!({"id": 7, "next": {"id": 8, "next": null}})]);
    }

    #[test]
    fn a_varint_is_ten_bytes_at_most_and_an_interrupted_read_takes_no_byte() {
        // The extremes take ten bytes, the last holding the 64th bit alone.
        for v in [i64::MIN, i64::MAX, 0, -1, 1 << 40] {
            let mut b = Vec::new();
            zz(&mut b, v);
            assert_eq!(read_long_or_end(&mut b.as_slice()).unwrap(), Some(v));
            assert_eq!(Cursor::new(&b, 0).long().unwrap(), v);
        }
        let mut past = vec![0xff; 9];
        past.push(0x02);
        assert!(read_long_or_end(&mut past.as_slice()).is_err());
        assert!(Cursor::new(&past, 0).long().is_err());
        // A read interrupted before the byte of a count of 1: still 1, not 128.
        struct Hiccup<'a>(bool, &'a [u8]);
        impl Read for Hiccup<'_> {
            fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
                if !self.0 {
                    self.0 = true;
                    return Err(std::io::ErrorKind::Interrupted.into());
                }
                self.1.read(out)
            }
        }
        let mut one = Vec::new();
        zz(&mut one, 1);
        assert_eq!(read_long_or_end(&mut Hiccup(false, &one)).unwrap(), Some(1));
    }

    #[test]
    fn an_array_of_nulls_reads_alike_whatever_block_it_shares() {
        // 1,048,577 nulls: within what a datum may hold, alone in its block or not.
        let schema = r#"{"type":"record","name":"R","fields":[
            {"name":"n","type":{"type":"array","items":"null"}},{"name":"s","type":"string"}]}"#;
        let datum = |text: &[u8]| {
            let mut b = Vec::new();
            zz(&mut b, (1 << 20) + 1);
            zz(&mut b, 0);
            str(&mut b, text);
            b
        };
        let big = vec![b'x'; 2 << 20];
        let alone = file(schema, "null", &[(1, datum(b"a")), (1, datum(&big))]);
        let shared = file(schema, "null", &[(2, [datum(b"a"), datum(&big)].concat())]);
        for f in [alone, shared] {
            let got: Vec<_> = AvroReader::new(f.as_slice()).unwrap().collect();
            assert_eq!(got.len(), 2);
            assert!(
                got.iter().all(Result::is_ok),
                "{:?}",
                got.iter().find(|r| r.is_err())
            );
        }
    }

    #[test]
    fn a_datum_that_repeats_a_long_name_is_refused_once_its_text_is_past_the_budget() {
        // A record type with a 4 KiB field name of a null, in an array of 4,096 of them: 4 bytes
        // of data that copy the name 4,096 times (16 MiB). Refused against a 1 MiB budget before
        // the copies are made, and read under the real one.
        let name = "n".repeat(4 << 10);
        let schema: Value = serde_json::from_str(&format!(
            r#"{{"type":"array","items":{{"type":"record","name":"R","fields":[
                {{"name":"{name}","type":"null"}}]}}}}"#
        ))
        .unwrap();
        let mut p = Parser {
            names: HashMap::new(),
            named: Vec::new(),
        };
        let root = p.parse(&schema, None).unwrap();
        let mut datum = Vec::new();
        zz(&mut datum, 4096);
        zz(&mut datum, 0);
        let read = |most_text: u64| {
            let mut c = Cursor::new(&datum, 0);
            c.most_text = most_text;
            decode(&mut c, &root, &p.named, 0).map(|v| (v, c.text))
        };
        let e = read(1 << 20).unwrap_err().to_string();
        assert!(e.contains("more than 1 MiB of text"), "{e}");
        let (v, text) = read(MOST_DATUM_TEXT).unwrap();
        assert_eq!(v.as_array().unwrap().len(), 4096);
        assert_eq!(text, 4096 * (4 << 10));
        // Registered, these few bytes are held to the least text a record may decode to.
        let d = AvroDatum::parse(&schema.to_string()).unwrap();
        let e = d.decode(&datum).unwrap_err().to_string();
        assert!(e.contains("more than 1 MiB of text"), "{e}");
        // Strings, map keys, base64 and enum symbols are charged alike.
        let schema: Value = serde_json::from_str(
            r#"{"type":"record","name":"S","fields":[
                {"name":"s","type":"string"},{"name":"m","type":{"type":"map","values":"null"}},
                {"name":"b","type":"bytes"},{"name":"e","type":{"type":"enum","name":"E","symbols":["abc"]}}]}"#,
        )
        .unwrap();
        let root = p.parse(&schema, None).unwrap();
        let mut datum = Vec::new();
        str(&mut datum, b"hello");
        zz(&mut datum, 1);
        str(&mut datum, b"key");
        zz(&mut datum, 0);
        str(&mut datum, b"xyz");
        zz(&mut datum, 0);
        let mut c = Cursor::new(&datum, 0);
        decode(&mut c, &root, &p.named, 0).unwrap();
        // Field names 4, then "hello" 5, "key" 3, "eHl6" 4 and "abc" 3.
        assert_eq!(c.text, 4 + 5 + 3 + 4 + 3);
    }

    #[test]
    fn strings_are_utf8_blocks_fill_their_size_and_logical_types_keep_to_their_storage() {
        let read = |schema: &str, datum: Vec<u8>| {
            AvroReader::new(file(schema, "null", &[(1, datum)]).as_slice())
                .unwrap()
                .next()
                .unwrap()
        };
        let text = |b: &[u8]| {
            let mut d = Vec::new();
            str(&mut d, b);
            d
        };
        // Not UTF-8: refused, as a string or a map key. A replacement character written as
        // such is text like any other.
        let e = read(r#""string""#, text(&[0xff, 0xfe]))
            .unwrap_err()
            .to_string();
        assert!(e.contains("not UTF-8"), "{e}");
        assert_eq!(
            read(r#""string""#, text("\u{fffd}".as_bytes())).unwrap(),
            json!("\u{fffd}")
        );
        let map = r#"{"type":"map","values":"int"}"#;
        let entry = |key: &[u8], size: Option<i64>| {
            let mut d = Vec::new();
            match size {
                Some(s) => {
                    zz(&mut d, -1);
                    zz(&mut d, s);
                }
                None => zz(&mut d, 1),
            }
            str(&mut d, key);
            zz(&mut d, 7);
            zz(&mut d, 0);
            d
        };
        assert!(read(map, entry(&[0xff], None))
            .unwrap_err()
            .to_string()
            .contains("map key"));
        // A sized block's items fill its size exactly: 3 bytes here, not 2.
        assert_eq!(read(map, entry(b"k", Some(3))).unwrap(), json!({"k": 7}));
        // Declared smaller than its items: the item is stopped at the block's end, before it
        // reads what follows (the 7, the block's terminator).
        let e = read(map, entry(b"k", Some(2))).unwrap_err().to_string();
        assert!(e.contains("runs past its block"), "{e}");
        // Declared larger than its items (4 bytes, the terminator taken in): refused once they
        // are read.
        let e = read(map, entry(b"k", Some(4))).unwrap_err().to_string();
        assert!(e.contains("says it is 4 bytes, and its items are 3"), "{e}");
        // A sized block inside another: the inner one's items are held to its size, the outer
        // one's bound comes back after it, and an inner size past the outer block is refused.
        let nested = r#"{"type":"array","items":{"type":"array","items":"int"}}"#;
        let outer = |inner_size: i64| {
            let mut d = Vec::new();
            zz(&mut d, -1);
            zz(&mut d, 4); // the inner array: its count, its size, 7, its terminator
            zz(&mut d, -1);
            zz(&mut d, inner_size);
            zz(&mut d, 7);
            zz(&mut d, 0);
            zz(&mut d, 0);
            d
        };
        assert_eq!(read(nested, outer(1)).unwrap(), json!([[7]]));
        let e = read(nested, outer(3)).unwrap_err().to_string();
        assert!(
            e.contains("an array or map block runs past its block"),
            "{e}"
        );
        // `date` belongs on an `int`: on a `long` it is ignored, and the value is the number.
        let mut zero = Vec::new();
        zz(&mut zero, 0);
        assert_eq!(
            read(r#"{"type":"int","logicalType":"date"}"#, zero.clone()).unwrap(),
            json!("1970-01-01")
        );
        assert_eq!(
            read(r#"{"type":"long","logicalType":"date"}"#, zero.clone()).unwrap(),
            json!(0)
        );
        assert_eq!(
            read(
                r#"{"type":"int","logicalType":"timestamp-micros"}"#,
                zero.clone()
            )
            .unwrap(),
            json!(0)
        );
        assert_eq!(
            read(
                r#"{"type":"string","logicalType":"decimal","precision":4}"#,
                text(b"x")
            )
            .unwrap(),
            json!("x")
        );
        // A date's text is charged to the datum's budget as other text is.
        let mut c = Cursor::new(&zero, 0);
        decode(&mut c, &Schema::Int(Logical::Date), &[], 0).unwrap();
        assert_eq!(c.text, 10);
    }

    #[test]
    fn a_header_holds_what_the_reader_uses_and_is_bounded() {
        // Metadata the reader does not use is read past; too many entries are refused.
        let header = |extra: &[(&str, usize)], entries: Option<i64>| {
            let mut b = b"Obj\x01".to_vec();
            let schema = br#""int""#;
            let count = entries.unwrap_or(1 + extra.len() as i64);
            zz(&mut b, count);
            str(&mut b, b"avro.schema");
            str(&mut b, schema);
            for (k, n) in extra {
                str(&mut b, k.as_bytes());
                str(&mut b, &vec![b'x'; *n]);
            }
            zz(&mut b, 0);
            b.extend_from_slice(&[7u8; 16]);
            b
        };
        assert!(AvroReader::new(header(&[("note", 1 << 20)], None).as_slice()).is_ok());
        let e = AvroReader::new(header(&[], Some(20_000)).as_slice())
            .err()
            .unwrap()
            .to_string();
        assert!(e.contains("metadata entries"), "{e}");
        // A declared length past the header's bytes is refused as it is read, before any of
        // its bytes are: a key of 300 MiB, and a value that the bytes already read leave no
        // room for. Neither has its bytes in the file.
        let declared = |first: usize, second: i64| {
            let mut b = b"Obj\x01".to_vec();
            zz(&mut b, 3);
            str(&mut b, b"avro.schema");
            str(&mut b, br#""int""#);
            str(&mut b, b"note");
            str(&mut b, &vec![b'x'; first]);
            zz(&mut b, 5);
            b.extend_from_slice(b"other");
            zz(&mut b, second);
            b
        };
        let refused = |b: Vec<u8>| AvroReader::new(b.as_slice()).err().unwrap().to_string();
        let mut key = b"Obj\x01".to_vec();
        zz(&mut key, 1);
        zz(&mut key, 300 << 20);
        assert!(refused(key).contains("more than 256 MiB"));
        let e = refused(declared(100, (256 << 20) - 50));
        assert!(e.contains("more than 256 MiB"), "{e}");
    }

    #[test]
    fn a_decimal_annotation_avro_does_not_allow_is_none_and_this_readers_limits_are_errors() {
        let dec = |o: Value| match decimal_of(o.as_object().unwrap()) {
            Logical::Decimal { scale, precision } => Some((scale, precision)),
            _ => None,
        };
        let bytes = |extra: Value| {
            let mut o = json!({"type": "bytes", "logicalType": "decimal"});
            for (k, v) in extra.as_object().unwrap() {
                o[k] = v.clone();
            }
            o
        };
        assert_eq!(
            dec(bytes(json!({"precision": 4, "scale": 2}))),
            Some((2, 4))
        );
        assert_eq!(dec(bytes(json!({"precision": 4}))), Some((0, 4)));
        // Not allowed: the bytes read as bytes. A scale of 2^32 is not wrapped to 0 first.
        for extra in [
            json!({"precision": 4, "scale": 5}),
            json!({"precision": 0}),
            json!({}),
            json!({"precision": 4, "scale": -1}),
            json!({"precision": 4, "scale": 4_294_967_296u64}),
            json!({"precision": 4.5}),
        ] {
            assert_eq!(dec(bytes(extra.clone())), None, "{extra}");
        }
        // A fixed holds as many digits as its size allows: 16 bytes, 38; 1 byte, 2.
        let fixed = |size: u64, precision: u64| {
            json!({"type": "fixed", "name": "f", "size": size, "logicalType": "decimal",
                   "precision": precision})
        };
        assert_eq!(dec(fixed(16, 38)), Some((0, 38)));
        assert_eq!(dec(fixed(16, 39)), None);
        assert_eq!(dec(fixed(1, 2)), Some((0, 2)));
        assert_eq!(dec(fixed(1, 3)), None);
        // Allowed by Avro, past what this reader writes out: an error, not text of any length,
        // and a long datum is refused before its digits are worked out.
        let e = decimal(&[0x05], 1001, 2000).unwrap_err().to_string();
        assert!(e.contains("scale of 1001"), "{e}");
        let wide = vec![0x7f; 1 << 20];
        let e = decimal(&wide, 0, 2_000_000).unwrap_err().to_string();
        assert!(e.contains("past the 1000 digits"), "{e}");
        // 416 bytes past the padding can still be 1,002 digits: refused on its digits.
        let mut most = vec![0xffu8; 416];
        most[0] = 0x7f;
        assert!(decimal(&most, 0, 2000).is_err());
        let mut fits = vec![0u8; 301];
        fits[0] = 0x01;
        assert!(decimal(&fits, 0, 2000).is_ok());
    }

    #[test]
    fn logical_values_read_as_what_they_mean() {
        let decimal = |b: &[u8], scale: u64, precision: u64| decimal(b, scale, precision).unwrap();
        assert_eq!(decimal(&[0xff, 0x85], 2, 4), json!(-1.23));
        assert_eq!(decimal(&[0x05], 3, 4), json!(0.005));
        let big = 12_345_678_901_234_567_890i128.to_be_bytes();
        assert_eq!(decimal(&big, 2, 20), json!("123456789012345678.90"));
        // Wider than 16 bytes: still its digits.
        let wide = [
            36, 71, 219, 68, 153, 136, 151, 133, 54, 191, 91, 187, 228, 14, 118, 108, 53,
        ];
        let text = "123456789012345678901234567890123456789.01";
        assert_eq!(decimal(&wide, 2, 45), json!(text));
        let neg = [
            219, 184, 36, 187, 102, 119, 104, 122, 201, 64, 164, 68, 27, 241, 137, 147, 203,
        ];
        assert_eq!(decimal(&neg, 2, 45), json!(format!("-{text}")));
        // The sign's padding is no part of the width: ten thousand bytes of it read alike.
        let mut padded = vec![0u8; 10_000];
        padded.push(0x05);
        assert_eq!(decimal(&padded, 0, 1), json!(5.0));
        let mut padded = vec![0xffu8; 10_000];
        padded.push(0x85);
        assert_eq!(decimal(&padded, 2, 4), json!(-1.23));
        // A precision past this reader's 1,000 digits keeps the value when the value fits.
        assert_eq!(decimal(&[0x01], 0, 1001), json!("1"));
        assert_eq!(date(0), json!("1970-01-01"));
        assert_eq!(date(-1), json!("1969-12-31"));
        assert_eq!(time(45_000_250_000), json!("12:30:00.250"));
        assert_eq!(instant(-1_000), json!("1969-12-31T23:59:59.999999Z"));
        assert_eq!(instant(1_000_000_000), json!("1970-01-01T00:00:01Z"));
    }

    /// How many declarations `d` holds.
    fn size(d: &Declared) -> usize {
        match d {
            Declared::Record(fields) => 1 + fields.iter().map(|(_, f)| size(f)).sum::<usize>(),
            _ => 1,
        }
    }

    #[test]
    fn a_datum_is_one_value_of_its_schema_and_its_schema_types_its_columns() {
        let d = AvroDatum::parse(
            r#"{"type": "record", "name": "R", "fields": [
                {"name": "id", "type": "long"},
                {"name": "at", "type": {"type": "long", "logicalType": "timestamp-micros"}},
                {"name": "wall", "type": {"type": "long", "logicalType": "local-timestamp-millis"}},
                {"name": "next", "type": ["null", "R"]}]}"#,
        )
        .unwrap();
        // id 1, at 0, wall 0, next: a record of id 2 and no next.
        let bytes = [2, 0, 0, 2, 4, 0, 0, 0];
        assert_eq!(
            d.decode(&bytes).unwrap(),
            json!({"id": 1, "at": "1970-01-01T00:00:00Z", "wall": "1970-01-01T00:00:00Z",
                   "next": {"id": 2, "at": "1970-01-01T00:00:00Z", "wall": "1970-01-01T00:00:00Z",
                            "next": null}})
        );
        let e = d.decode(&[bytes.as_slice(), &[9]].concat()).unwrap_err();
        assert!(
            e.to_string().contains("1 bytes are left after the datum"),
            "{e}"
        );
        assert!(d.decode(&bytes[..3]).is_err());
        // A record within itself is an object, not a column of each of its levels.
        assert_eq!(
            d.declared(),
            Declared::Record(vec![
                ("id".into(), Declared::Scalar(ColumnType::Int64)),
                ("at".into(), Declared::Scalar(ColumnType::TimestampTz)),
                ("wall".into(), Declared::Scalar(ColumnType::Timestamp)),
                ("next".into(), Declared::Object),
            ])
        );
        assert!(AvroDatum::parse("{not json").is_err());
        assert!(AvroDatum::parse(
            r#"{"type": "record", "name": "R", "fields": [{"name": "a", "type": "Other"}]}"#
        )
        .is_err());
    }

    #[test]
    fn a_datum_names_the_types_its_referenced_schemas_define() {
        // As a registry gives them: `shop.Order` names `shop.Address`, which names
        // `shop.Country`, each defined in a schema of its own, given before what names it.
        let country = r#"{"type": "enum", "name": "Country", "namespace": "shop",
                          "symbols": ["MY", "SG"]}"#;
        let address = r#"{"type": "record", "name": "shop.Address", "fields": [
                            {"name": "city", "type": "string"},
                            {"name": "country", "type": "Country"}]}"#;
        let order = r#"{"type": "record", "name": "Order", "namespace": "shop", "fields": [
                          {"name": "id", "type": "long"},
                          {"name": "ship_to", "type": "Address"},
                          {"name": "bill_to", "type": ["null", "shop.Address"]}]}"#;
        let d = AvroDatum::parse_with(
            order,
            &[("shop.Country", country), ("shop.Address", address)],
        )
        .unwrap();
        // id 7; ship_to "KL", SG; bill_to null.
        let bytes = [14, 4, b'K', b'L', 2, 0];
        assert_eq!(
            d.decode(&bytes).unwrap(),
            json!({"id": 7, "ship_to": {"city": "KL", "country": "SG"}, "bill_to": null})
        );
        assert_eq!(
            d.declared(),
            Declared::Record(vec![
                ("id".into(), Declared::Scalar(ColumnType::Int64)),
                (
                    "ship_to".into(),
                    Declared::Record(vec![
                        ("city".into(), Declared::Scalar(ColumnType::String)),
                        ("country".into(), Declared::Scalar(ColumnType::String)),
                    ])
                ),
                (
                    "bill_to".into(),
                    Declared::Record(vec![
                        ("city".into(), Declared::Scalar(ColumnType::String)),
                        ("country".into(), Declared::Scalar(ColumnType::String)),
                    ])
                ),
            ])
        );
        // Without them, or with one given after what names it, a type is not defined.
        let e = AvroDatum::parse(order).err().unwrap().to_string();
        assert!(
            e.contains("names a type `Address` it does not define"),
            "{e}"
        );
        let e = AvroDatum::parse_with(
            order,
            &[("shop.Address", address), ("shop.Country", country)],
        )
        .err()
        .unwrap()
        .to_string();
        assert!(
            e.contains(
                "the schema it refers to as `shop.Address`: the schema names a type `Country`"
            ),
            "{e}"
        );
        let e = AvroDatum::parse_with(order, &[("shop.Country", "{not json")])
            .err()
            .unwrap()
            .to_string();
        assert!(
            e.contains("the schema it refers to as `shop.Country` is not JSON"),
            "{e}"
        );
    }

    #[test]
    fn a_schema_whose_records_each_hold_the_next_twice_is_read_to_a_bounded_declaration() {
        // R0 holds R1 twice, R1 R2 twice, and so on: 2^40 paths through a schema of a few
        // kilobytes. The declaration stops at the bound, the rest open.
        let mut schema =
            json!({"type": "record", "name": "R40", "fields": [{"name": "x", "type": "long"}]});
        for i in (0..40).rev() {
            schema = json!({"type": "record", "name": format!("R{i}"), "fields": [
                {"name": "a", "type": schema},
                {"name": "b", "type": format!("R{}", i + 1)}]});
        }
        let d = AvroDatum::parse(&schema.to_string()).unwrap();
        let declared = d.declared();
        let n = size(&declared);
        assert!(n <= MOST_DECLARED, "{n}");
        assert!(n > MOST_DECLARED / 2, "{n}");
    }

    fn depth(d: &Declared) -> usize {
        match d {
            Declared::Record(fields) => 1 + fields.iter().map(|(_, f)| depth(f)).max().unwrap_or(0),
            _ => 1,
        }
    }

    #[test]
    fn a_schema_whose_named_records_nest_thousands_deep_is_read_to_a_bounded_depth() {
        // R0 holds a long, and each R after it the one before: all defined in one union (open,
        // so not read), and `deep` an R5000, a declaration 5000 deep within MOST_DECLARED.
        let n = 5000;
        let mut defs = vec![
            json!("null"),
            json!({"type": "record", "name": "R0", "fields": [{"name": "x", "type": "long"}]}),
        ];
        for i in 1..=n {
            defs.push(json!({"type": "record", "name": format!("R{i}"),
                "fields": [{"name": "a", "type": format!("R{}", i - 1)}]}));
        }
        let schema = json!({"type": "record", "name": "Top", "fields": [
            {"name": "defs", "type": defs, "default": null},
            {"name": "deep", "type": format!("R{n}")}]});
        let d = AvroDatum::parse(&schema.to_string()).unwrap();
        let declared = d.declared();
        let deepest = depth(&declared);
        assert!(deepest <= MOST_DECLARED_DEPTH, "{deepest}");
        assert!(deepest > MOST_DECLARED_DEPTH / 2, "{deepest}");
        let Declared::Record(fields) = &declared else {
            panic!("{declared:?}")
        };
        assert_eq!(fields[0], ("defs".to_string(), Declared::Open));
        // A datum as deep is refused as it is read, as a file's is: `defs` null, then the
        // long at the bottom of `deep`.
        let e = d.decode(&[0, 0]).unwrap_err().to_string();
        assert!(e.contains("nested past"), "{e}");
    }

    #[test]
    fn a_datum_holds_only_what_its_types_can_hold() {
        let read = |schema: &str, bytes: &[u8]| AvroDatum::parse(schema).unwrap().decode(bytes);
        let long = |v: i64| {
            let mut b = Vec::new();
            zz(&mut b, v);
            b
        };
        // An `int` is 32 bits, a `long` 64.
        for v in [i64::from(i32::MIN), -1, 0, i64::from(i32::MAX)] {
            assert_eq!(read(r#""int""#, &long(v)).unwrap(), json!(v));
        }
        for v in [i64::from(i32::MAX) + 1, i64::from(i32::MIN) - 1] {
            let e = read(r#""int""#, &long(v)).unwrap_err().to_string();
            assert!(e.contains("past 32 bits"), "{e}");
            assert_eq!(read(r#""long""#, &long(v)).unwrap(), json!(v));
        }
        let e = read(r#"{"type": "int", "logicalType": "date"}"#, &long(1 << 40))
            .unwrap_err()
            .to_string();
        assert!(e.contains("past 32 bits"), "{e}");
        // A boolean is the byte 0 or 1.
        assert_eq!(read(r#""boolean""#, &[0]).unwrap(), json!(false));
        assert_eq!(read(r#""boolean""#, &[1]).unwrap(), json!(true));
        let e = read(r#""boolean""#, &[2]).unwrap_err().to_string();
        assert!(e.contains("the byte 2"), "{e}");
        // A field only ever null declares no type: another version's stands.
        let d = AvroDatum::parse(
            r#"{"type": "record", "name": "R", "fields": [{"name": "n", "type": "null"}]}"#,
        )
        .unwrap();
        assert_eq!(
            d.declared(),
            Declared::Record(vec![("n".into(), Declared::Null)])
        );
    }

    #[test]
    fn a_registered_bytes_datum_is_its_bytes_with_no_length() {
        // A registry's serializer writes a schema of `bytes` alone raw: `[0]` is one byte, not
        // a length of zero.
        let d = AvroDatum::parse(r#""bytes""#).unwrap();
        assert_eq!(d.decode_registered(&[0]).unwrap(), json!("AA=="));
        assert_eq!(d.decode_registered(&[]).unwrap(), json!(""));
        assert_eq!(d.decode(&[2, 7]).unwrap(), json!("Bw=="));
        // A decimal on bytes is read from the raw bytes too.
        let d = AvroDatum::parse(
            r#"{"type": "bytes", "logicalType": "decimal", "precision": 4, "scale": 2}"#,
        )
        .unwrap();
        assert_eq!(d.decode_registered(&[0x04, 0xd2]).unwrap(), json!(12.34));
        // Any other schema is a datum as `decode` reads it.
        let d = AvroDatum::parse(r#""string""#).unwrap();
        assert_eq!(d.decode_registered(&[2, b'a']).unwrap(), json!("a"));
        let d = AvroDatum::parse(r#"["null", "bytes"]"#).unwrap();
        assert_eq!(d.decode_registered(&[2, 2, 7]).unwrap(), json!("Bw=="));
    }

    #[test]
    fn a_datum_that_counts_more_items_than_it_could_hold_is_refused_before_they_are_read() {
        // A few bytes that say 2^40 items of null (each read from no bytes at all), or of a
        // map's entries: refused from the count, not read one by one.
        for schema in [
            r#"{"type": "array", "items": "null"}"#,
            r#"{"type": "map", "values": "null"}"#,
        ] {
            let d = AvroDatum::parse(schema).unwrap();
            let mut bytes = Vec::new();
            zz(&mut bytes, 1 << 40);
            zz(&mut bytes, 0);
            assert!(bytes.len() <= 10, "{}", bytes.len());
            let e = d.decode(&bytes).unwrap_err().to_string();
            // A datum of a few bytes, held to the least a registered one may decode to, and
            // named with the setting that holds it.
            assert!(e.contains("more than 65536 values"), "{schema}: {e}");
            assert!(
                e.contains(&format!(
                    "the most a record of {} bytes may decode to at \
                     `source.kafka.registry.values_per_byte: 64`",
                    bytes.len()
                )),
                "{schema}: {e}"
            );
            // Raised, it holds the datum to more, and a count past the ceiling is still refused.
            let e = AvroDatum::parse(schema)
                .unwrap()
                .with_values_per_byte(4096)
                .decode(&bytes)
                .unwrap_err()
                .to_string();
            assert!(e.contains("more than 4194304 values"), "{schema}: {e}");
            assert!(!e.contains("values_per_byte"), "{schema}: {e}");
            // The same count as a block that gives its size.
            let mut bytes = Vec::new();
            zz(&mut bytes, -(1 << 40));
            zz(&mut bytes, 0);
            zz(&mut bytes, 0);
            let e = d.decode(&bytes).unwrap_err().to_string();
            assert!(e.contains("more than 65536 values"), "{schema}: {e}");
            // In a file, the same count is refused from the datum's own ceiling.
            let mut c = Cursor::new(&bytes, 0);
            let e = decode(&mut c, &d.schemas.root, &d.schemas.named, 0)
                .unwrap_err()
                .to_string();
            assert!(
                e.contains(&format!("more than {MOST_VALUES} values")),
                "{schema}: {e}"
            );
        }
    }

    #[test]
    fn a_value_reached_through_a_reference_or_a_union_is_counted_once() {
        // 32,768 empty records, each the named type `R` by reference: with the array, and the
        // record that holds it and its `first`, 32,771 values, within the least a datum of a
        // few bytes may decode to (65,536). Counted again for each reference, they were past it.
        let d = AvroDatum::parse(
            r#"{"type": "record", "name": "Outer", "fields": [
                {"name": "first", "type": {"type": "record", "name": "R", "fields": []}},
                {"name": "rs", "type": {"type": "array", "items": "R"}}]}"#,
        )
        .unwrap();
        let mut bytes = Vec::new();
        zz(&mut bytes, 32_768);
        zz(&mut bytes, 0);
        assert!(bytes.len() <= 5, "{}", bytes.len());
        let v = d.decode(&bytes).unwrap();
        assert_eq!(v["rs"].as_array().map(Vec::len), Some(32_768));
        let mut c = Cursor::new(&bytes, 0);
        decode(&mut c, &d.schemas.root, &d.schemas.named, 0).unwrap();
        assert_eq!(c.items, 32_771);
        // A union's choice of branch is the value it chooses: an empty record by reference,
        // in a union, is one value.
        let d = AvroDatum::parse(
            r#"{"type": "record", "name": "Outer", "fields": [
                {"name": "first", "type": {"type": "record", "name": "R", "fields": []}},
                {"name": "maybe", "type": ["null", "R"]}]}"#,
        )
        .unwrap();
        let mut bytes = Vec::new();
        zz(&mut bytes, 1);
        let mut c = Cursor::new(&bytes, 0);
        let v = decode(&mut c, &d.schemas.root, &d.schemas.named, 0).unwrap();
        assert_eq!(v, serde_json::json!({"first": {}, "maybe": {}}));
        assert_eq!(c.items, 3);
    }
}
