//! Protobuf messages, read with the `.proto` text a schema registry holds for them
//! (`source.kafka.format: protobuf`).
//!
//! A registry-aware serializer (Confluent's wire format) writes a zero byte and the schema's
//! id, then the *message indexes*, which say which message of the schema's file the record is
//! (a path through its top-level messages and the messages nested in them, those the text
//! declares, as Confluent's Java serializer and deserializer count them: a `map<K, V>` field's
//! entry is not one unless the text writes it out), then the message.
//! [`ProtoSchema::parse`] reads the file's text, and the files it imports, into the messages
//! and enums they declare; [`ProtoSchema::decode_registered`] reads the indexes and the message
//! to the JSON value a row is; [`ProtoSchema::declared`] says what that message declares, for
//! its columns' types.
//!
//! proto2 and proto3 files are read; an `edition` file is not yet. Options, services,
//! extensions, `extend` and `reserved` are read past (an option changes no value this reader
//! writes); a `group` is refused. A message's fields are its keys, by the names the file gives
//! them (an object holds them by name, not in the file's order; [`ProtoSchema::declared`]
//! lists them in the file's):
//!
//! - every integer is a number (`int32` and `sint32` as written, `uint64` past `int64`'s range
//!   too), a `float` or `double` a number (NaN and the infinities none: null), a `bool` a
//!   boolean, a `string` a string, `bytes` base64, an enum the name of its value (the number,
//!   as text, for one the file does not name), a message an object, a `repeated` field an
//!   array, a `map` an object (its keys as text);
//! - a field the message does not hold is its default where proto3 gives it no presence (`0`,
//!   `""`, `false`, an enum's value numbered 0, an empty array or object), and null where it has
//!   presence: a message, a member of a `oneof`, an `optional` field, and every singular field
//!   of a proto2 file;
//! - these of Google's well-known types are read as their JSON mapping says: a `Timestamp` is
//!   RFC 3339 in UTC, a `Duration` its seconds (`"1.500s"`), a wrapper (`Int64Value`, …) its
//!   value, a `Struct` an object, a `ListValue` an array, a `Value` whatever it holds. The others
//!   are read as the messages they are: an `Any` its `type_url` and its `value` in base64, a
//!   `FieldMask` its `paths`, an `Empty` `{}`. So is a `Timestamp` or `Duration` the mapping has
//!   no form for (an instant outside the years 1 to 9999, a `Duration` of two signs): its
//!   `seconds` and `nanos`.
//!
//! As Google's parsers do, a field number the message does not declare is read past, and so is
//! a field written with a wire type its type is not written with; a singular message field
//! written more than once is the merge of each; the last member of a `oneof` written is the
//! one it holds.

use std::collections::{BTreeMap, HashMap, HashSet};

use base64::Engine as _;
use serde_json::{Map, Number, Value};
use shapeshift_core::{ColumnType, Declared, MOST_DECLARED, MOST_DECLARED_DEPTH};

use crate::JsonError;

/// How deep messages may nest in one record: protobuf's own parsers stop at 100.
const MOST_DEPTH: usize = 100;

/// The most values one message may decode to, its fields, items and entries all counted: an
/// empty message is two bytes, and a field's default needs none, so a few bytes could
/// otherwise ask for millions of them. A record may decode to fewer still, for its length
/// ([`crate::cap::registered`]).
const MOST_VALUES: u64 = 1 << 22;

/// The most text one message may decode to: its strings, its bytes as base64, its map keys and
/// enum names, and the field names copied into every message. Charged before it is allocated.
/// A record may decode to less still, for its length ([`crate::cap::registered`]).
const MOST_TEXT: u64 = 512 << 20;

/// The longest path of message indexes a record may give: as deep as a file's messages may
/// nest ([`MOST_NESTING`]), so the deepest message a file read declares can be a record's.
const MOST_INDEXES: usize = MOST_NESTING;

/// The most files one schema may be: its own and every one its imports bring, built-in ones
/// counted.
pub const MOST_PROTO_FILES: usize = 256;

/// The most messages and enums one schema's files may declare.
const MOST_TYPES: usize = 1 << 16;

/// The most fields one schema's files may declare: a field costs a few bytes of text, and
/// more to hold, so a schema's text alone does not bound what reading it holds.
const MOST_FIELDS: usize = 1 << 20;

/// The highest field number protobuf allows.
const MOST_FIELD_NUMBER: i64 = (1 << 29) - 1;

/// The most tokens one `.proto` file may hold: Google's `descriptor.proto` holds about 10,000.
const MOST_TOKENS: usize = 1 << 20;

/// How deep message definitions may nest in a `.proto` file, as a message may in a record.
const MOST_NESTING: usize = MOST_DEPTH;

fn bad(msg: impl Into<String>) -> JsonError {
    JsonError::Io(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        format!("protobuf: {}", msg.into()),
    ))
}

// ---------------------------------------------------------------------------------------------
// The `.proto` text

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Ident(String),
    /// A number as written: digits, a point, an exponent, `0x…`.
    Num(String),
    Str(String),
    Sym(char),
}

impl std::fmt::Display for Tok {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Tok::Ident(s) | Tok::Num(s) => write!(f, "`{s}`"),
            Tok::Str(_) => f.write_str("a string"),
            Tok::Sym(c) => write!(f, "`{c}`"),
        }
    }
}

/// `text` as tokens, each with its line. Comments go.
fn lex(text: &str) -> Result<Vec<(Tok, u32)>, String> {
    let b = text.as_bytes();
    let mut out = Vec::new();
    let (mut i, mut line) = (0, 1u32);
    while i < b.len() {
        let c = b[i];
        match c {
            b'\n' => {
                line += 1;
                i += 1;
            }
            c if c.is_ascii_whitespace() => i += 1,
            b'/' if b.get(i + 1) == Some(&b'/') => {
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if b.get(i + 1) == Some(&b'*') => {
                let from = line;
                i += 2;
                loop {
                    if i + 1 >= b.len() {
                        return Err(format!("line {from}: a comment never closed"));
                    }
                    if b[i] == b'*' && b[i + 1] == b'/' {
                        i += 2;
                        break;
                    }
                    if b[i] == b'\n' {
                        line += 1;
                    }
                    i += 1;
                }
            }
            c if c.is_ascii_alphabetic() || c == b'_' => {
                let s = i;
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                    i += 1;
                }
                out.push((Tok::Ident(text[s..i].to_string()), line));
            }
            c if c.is_ascii_digit()
                || (c == b'.' && b.get(i + 1).is_some_and(u8::is_ascii_digit)) =>
            {
                let s = i;
                let hex = b[i..].starts_with(b"0x") || b[i..].starts_with(b"0X");
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'.' || b[i] == b'_')
                {
                    let exponent = !hex
                        && matches!(b[i], b'e' | b'E')
                        && matches!(b.get(i + 1), Some(b'+' | b'-'));
                    i += if exponent { 2 } else { 1 };
                }
                out.push((Tok::Num(text[s..i].to_string()), line));
            }
            b'"' | b'\'' => {
                let (s, n) = string(&b[i..]).map_err(|e| format!("line {line}: {e}"))?;
                out.push((Tok::Str(s), line));
                i += n;
            }
            _ => {
                let ch = text[i..].chars().next().expect("a character at a boundary");
                out.push((Tok::Sym(ch), line));
                i += ch.len_utf8();
            }
        }
        // Counted as each is read: what follows the last, a newline or a comment, is no token.
        if out.len() > MOST_TOKENS {
            return Err(format!("line {line}: more than {MOST_TOKENS} tokens"));
        }
    }
    Ok(out)
}

/// The string literal `b` begins with: its value, and how many bytes it took.
fn string(b: &[u8]) -> Result<(String, usize), String> {
    let quote = b[0];
    let mut out = Vec::new();
    let mut i = 1;
    let digits = |from: usize, most: usize, radix: u32| -> (u32, usize) {
        let mut v = 0u32;
        let mut n = 0;
        while n < most {
            match b.get(from + n).and_then(|&d| (d as char).to_digit(radix)) {
                Some(d) => v = v.saturating_mul(radix).saturating_add(d),
                None => break,
            }
            n += 1;
        }
        (v, n)
    };
    loop {
        match b.get(i) {
            None | Some(b'\n') => return Err("a string never closed".into()),
            Some(&c) if c == quote => {
                return Ok((String::from_utf8_lossy(&out).into_owned(), i + 1))
            }
            Some(b'\\') => {
                let e = *b.get(i + 1).ok_or("a string never closed")?;
                i += 2;
                match e {
                    b'n' => out.push(b'\n'),
                    b't' => out.push(b'\t'),
                    b'r' => out.push(b'\r'),
                    b'a' => out.push(7),
                    b'b' => out.push(8),
                    b'f' => out.push(12),
                    b'v' => out.push(11),
                    b'\\' | b'\'' | b'"' | b'?' => out.push(e),
                    b'x' | b'X' => {
                        let (v, n) = digits(i, 2, 16);
                        if n == 0 {
                            return Err("`\\x` with no hex digits".into());
                        }
                        out.push(v as u8);
                        i += n;
                    }
                    b'0'..=b'7' => {
                        let (v, n) = digits(i - 1, 3, 8);
                        out.push(v as u8);
                        i += n - 1;
                    }
                    b'u' | b'U' => {
                        let want = if e == b'u' { 4 } else { 8 };
                        let (v, n) = digits(i, want, 16);
                        let ch = char::from_u32(v).filter(|_| n == want);
                        let ch = ch.ok_or("a `\\u` escape that is no character")?;
                        out.extend_from_slice(ch.encode_utf8(&mut [0; 4]).as_bytes());
                        i += n;
                    }
                    _ => return Err(format!("an unknown escape `\\{}`", e as char)),
                }
            }
            Some(&c) => {
                out.push(c);
                i += 1;
            }
        }
    }
}

#[derive(Debug, Default)]
struct FileAst {
    proto3: bool,
    package: String,
    /// Every file it imports, `public` ones too.
    imports: Vec<String>,
    /// The files it imports `public`ly.
    public: Vec<String>,
    /// It declares a `service` or an `extend`.
    blocks: bool,
    messages: Vec<MsgAst>,
    enums: Vec<EnumAst>,
}

#[derive(Debug, Default, Clone)]
struct MsgAst {
    name: String,
    fields: Vec<FieldAst>,
    /// Nested messages in the order the file declares them, a `map` field's entry where the
    /// field is (as protoc makes one).
    nested: Vec<MsgAst>,
    enums: Vec<EnumAst>,
    map_entry: bool,
    /// A `map` field's entry, which the text does not declare: its fields read through it,
    /// but message indexes do not count it ([`Message::nested`]).
    synthetic: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LabelAst {
    None,
    Optional,
    Required,
    Repeated,
}

#[derive(Debug, Clone)]
struct FieldAst {
    name: String,
    number: u32,
    label: LabelAst,
    /// As written: a scalar's name, or a type's, relative to the message or with a leading `.`.
    ty: String,
    /// The `oneof` it is a member of, numbered within its message.
    oneof: Option<u32>,
    line: u32,
}

#[derive(Debug, Clone, Default)]
struct EnumAst {
    name: String,
    values: Vec<(String, i32)>,
}

struct Parser {
    toks: Vec<(Tok, u32)>,
    at: usize,
    oneofs: u32,
    /// How many message definitions the one being read is within.
    depth: usize,
    /// What every file the schema reads has declared so far: refused past [`MOST_TYPES`] and
    /// [`MOST_FIELDS`] as they are read, before a schema's files are all held.
    declared: Counted,
}

/// The messages and enums, and the fields, a schema's files have declared.
#[derive(Default, Clone, Copy)]
struct Counted {
    types: usize,
    fields: usize,
}

impl Parser {
    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.at).map(|(t, _)| t)
    }

    fn peek2(&self) -> Option<&Tok> {
        self.toks.get(self.at + 1).map(|(t, _)| t)
    }

    fn line(&self) -> u32 {
        self.toks
            .get(self.at)
            .or_else(|| self.toks.last())
            .map_or(1, |(_, l)| *l)
    }

    fn err<T>(&self, what: impl std::fmt::Display) -> Result<T, String> {
        Err(format!("line {}: {what}", self.line()))
    }

    /// One more message or enum.
    fn declare(&mut self) -> Result<(), String> {
        self.declared.types += 1;
        if self.declared.types > MOST_TYPES {
            return self.err(format!("more than {MOST_TYPES} messages and enums"));
        }
        Ok(())
    }

    /// One more field.
    fn count_field(&mut self) -> Result<(), String> {
        self.declared.fields += 1;
        if self.declared.fields > MOST_FIELDS {
            return self.err(format!("more than {MOST_FIELDS} fields"));
        }
        Ok(())
    }

    fn next(&mut self) -> Result<Tok, String> {
        match self.toks.get(self.at) {
            Some((t, _)) => {
                self.at += 1;
                Ok(t.clone())
            }
            None => self.err("the file ends early"),
        }
    }

    fn is_sym(&self, c: char) -> bool {
        self.peek() == Some(&Tok::Sym(c))
    }

    fn is_word(&self, w: &str) -> bool {
        matches!(self.peek(), Some(Tok::Ident(s)) if s == w)
    }

    fn sym(&mut self, c: char) -> Result<(), String> {
        match self.peek() {
            Some(Tok::Sym(s)) if *s == c => {
                self.at += 1;
                Ok(())
            }
            Some(t) => self.err(format!("`{c}` was expected, not {t}")),
            None => self.err(format!("the file ends where `{c}` was expected")),
        }
    }

    fn ident(&mut self) -> Result<String, String> {
        match self.next()? {
            Tok::Ident(s) => Ok(s),
            t => {
                self.at -= 1;
                self.err(format!("a name was expected, not {t}"))
            }
        }
    }

    /// `a.b.C`, or `.a.b.C`, as written.
    fn full_ident(&mut self) -> Result<String, String> {
        let mut s = String::new();
        if self.is_sym('.') {
            self.at += 1;
            s.push('.');
        }
        s.push_str(&self.ident()?);
        while self.is_sym('.') {
            self.at += 1;
            s.push('.');
            s.push_str(&self.ident()?);
        }
        Ok(s)
    }

    /// An integer: a sign, then decimal, `0x` hex or `0` octal digits.
    fn int(&mut self) -> Result<i64, String> {
        let negative = match self.peek() {
            Some(Tok::Sym('-')) => {
                self.at += 1;
                true
            }
            Some(Tok::Sym('+')) => {
                self.at += 1;
                false
            }
            _ => false,
        };
        let text = match self.next()? {
            Tok::Num(s) => s,
            t => {
                self.at -= 1;
                return self.err(format!("a number was expected, not {t}"));
            }
        };
        let parsed = if let Some(hex) = text.strip_prefix("0x").or(text.strip_prefix("0X")) {
            i128::from_str_radix(hex, 16)
        } else if text.len() > 1 && text.starts_with('0') {
            i128::from_str_radix(&text[1..], 8)
        } else {
            text.parse::<i128>()
        };
        let v = parsed.or_else(|_| self.err(format!("`{text}` is not an integer")))?;
        let v = if negative { -v } else { v };
        i64::try_from(v).or_else(|_| self.err(format!("`{text}` is too large")))
    }

    /// One string literal, or several written one after another.
    fn string(&mut self) -> Result<String, String> {
        let mut s = match self.next()? {
            Tok::Str(s) => s,
            t => {
                self.at -= 1;
                return self.err(format!("a string was expected, not {t}"));
            }
        };
        while let Some(Tok::Str(more)) = self.peek() {
            s.push_str(more);
            self.at += 1;
        }
        Ok(s)
    }

    /// Past what opens at the next token (`[`, `{` or `(`) and what it holds, to where it closes.
    fn skip_balanced(&mut self) -> Result<(), String> {
        let mut depth = 0usize;
        loop {
            match self.next()? {
                Tok::Sym('[' | '{' | '(') => depth += 1,
                Tok::Sym(']' | '}' | ')') => {
                    depth = depth
                        .checked_sub(1)
                        .ok_or_else(|| format!("line {}: a bracket closes none", self.line()))?;
                    if depth == 0 {
                        return Ok(());
                    }
                }
                _ if depth == 0 => {
                    self.at -= 1;
                    return self.err("a bracket was expected");
                }
                _ => {}
            }
        }
    }

    /// Past a statement, to its `;`: an option, `reserved`, `extensions`.
    fn skip_statement(&mut self) -> Result<(), String> {
        loop {
            match self.peek() {
                Some(Tok::Sym(';')) => {
                    self.at += 1;
                    return Ok(());
                }
                Some(Tok::Sym('[' | '{' | '(')) => self.skip_balanced()?,
                // A statement without its `;`, not the block around it closing early.
                Some(Tok::Sym(']' | '}' | ')')) => return self.err("`;` was expected"),
                Some(_) => self.at += 1,
                None => return self.err("the file ends inside a statement"),
            }
        }
    }

    /// Past a block and its head: a `service`, an `extend`.
    fn skip_block(&mut self) -> Result<(), String> {
        while !self.is_sym('{') {
            if self.is_sym(';') {
                return self.err("`{` was expected");
            }
            self.next()?;
        }
        self.skip_balanced()
    }

    fn file(&mut self) -> Result<FileAst, String> {
        let mut f = FileAst::default();
        let mut imported = HashSet::new();
        while let Some(t) = self.peek().cloned() {
            match &t {
                Tok::Ident(w) if w == "syntax" => {
                    self.at += 1;
                    self.sym('=')?;
                    let s = self.string()?;
                    self.sym(';')?;
                    f.proto3 = match s.as_str() {
                        "proto3" => true,
                        "proto2" => false,
                        other => {
                            return self.err(format!("syntax \"{other}\" is not proto2 or proto3"))
                        }
                    };
                }
                Tok::Ident(w) if w == "edition" => {
                    return self.err(
                        "an `edition` file: proto2 and proto3 files are read, editions not yet",
                    )
                }
                Tok::Ident(w) if w == "package" => {
                    self.at += 1;
                    f.package = self.full_ident()?;
                    self.sym(';')?;
                }
                Tok::Ident(w) if w == "import" => {
                    self.at += 1;
                    let public = self.is_word("public");
                    if public || self.is_word("weak") {
                        self.at += 1;
                    }
                    let name = self.string()?;
                    // As protoc refuses it: a file's imports are each read once.
                    if !imported.insert(name.clone()) {
                        return self.err(format!("import \"{name}\" is listed twice"));
                    }
                    if public {
                        f.public.push(name.clone());
                    }
                    f.imports.push(name);
                    self.sym(';')?;
                }
                Tok::Ident(w) if w == "option" => self.skip_statement()?,
                Tok::Ident(w) if w == "message" => {
                    self.at += 1;
                    f.messages.push(self.message()?);
                }
                Tok::Ident(w) if w == "enum" => {
                    self.at += 1;
                    f.enums.push(self.enumeration()?);
                }
                Tok::Ident(w) if w == "service" || w == "extend" => {
                    f.blocks = true;
                    self.skip_block()?
                }
                Tok::Sym(';') => self.at += 1,
                t => return self.err(format!("{t} begins no statement a .proto file holds")),
            }
        }
        Ok(f)
    }

    fn message(&mut self) -> Result<MsgAst, String> {
        if self.depth >= MOST_NESTING {
            return self.err(format!("messages nested past {MOST_NESTING} levels"));
        }
        self.declare()?;
        self.depth += 1;
        let mut m = MsgAst {
            name: self.ident()?,
            ..MsgAst::default()
        };
        self.sym('{')?;
        let oneofs = std::mem::replace(&mut self.oneofs, 0);
        loop {
            let Some(t) = self.peek().cloned() else {
                return self.err(format!("the file ends inside message `{}`", m.name));
            };
            // A statement by its first word, as protoc reads one: `message`, `enum`, `option`,
            // `reserved`, `extensions`, `extend` and `oneof` always begin their own; anything
            // else is a field.
            let keyword = |w: &str| matches!(&t, Tok::Ident(s) if s == w);
            match &t {
                Tok::Sym('}') => {
                    self.at += 1;
                    break;
                }
                Tok::Sym(';') => self.at += 1,
                _ if keyword("message") => {
                    self.at += 1;
                    let n = self.message()?;
                    m.nested.push(n);
                }
                _ if keyword("enum") => {
                    self.at += 1;
                    m.enums.push(self.enumeration()?);
                }
                // A map's entry written out, as a registry prints a schema it was given as a
                // descriptor: `repeated XEntry x = 1;` and `message XEntry { option map_entry =
                // true; ... }` are `map<K, V> x = 1;`.
                _ if keyword("option") => {
                    let at = self.at;
                    let entry = [
                        Tok::Ident("option".into()),
                        Tok::Ident("map_entry".into()),
                        Tok::Sym('='),
                        Tok::Ident("true".into()),
                        Tok::Sym(';'),
                    ];
                    if self
                        .toks
                        .get(at..at + 5)
                        .is_some_and(|t| t.iter().map(|(t, _)| t).eq(entry.iter()))
                    {
                        m.map_entry = true;
                    }
                    self.skip_statement()?
                }
                _ if keyword("reserved") || keyword("extensions") => self.skip_statement()?,
                _ if keyword("extend") => self.skip_block()?,
                _ if keyword("oneof") => {
                    self.at += 1;
                    self.oneof(&mut m)?;
                }
                _ if keyword("map") && matches!(self.peek2(), Some(Tok::Sym('<'))) => {
                    self.at += 1;
                    self.map_field(&mut m)?;
                }
                Tok::Ident(_) | Tok::Sym('.') => self.field(&mut m, None)?,
                t => return self.err(format!("{t} begins no field or statement a message holds")),
            }
        }
        self.oneofs = oneofs;
        self.depth -= 1;
        Ok(m)
    }

    fn oneof(&mut self, m: &mut MsgAst) -> Result<(), String> {
        self.ident()?;
        self.sym('{')?;
        let n = self.oneofs;
        self.oneofs += 1;
        loop {
            match self.peek() {
                Some(Tok::Sym('}')) => {
                    self.at += 1;
                    return Ok(());
                }
                Some(Tok::Sym(';')) => self.at += 1,
                Some(Tok::Ident(w)) if w == "option" => self.skip_statement()?,
                Some(_) => self.field(m, Some(n))?,
                None => return self.err("the file ends inside a oneof"),
            }
        }
    }

    fn field(&mut self, m: &mut MsgAst, oneof: Option<u32>) -> Result<(), String> {
        let line = self.line();
        let mut label = LabelAst::None;
        if oneof.is_none() {
            if let Some(Tok::Ident(w)) = self.peek() {
                label = match w.as_str() {
                    "optional" => LabelAst::Optional,
                    "required" => LabelAst::Required,
                    "repeated" => LabelAst::Repeated,
                    _ => LabelAst::None,
                };
                // A label, as protoc reads one, even before a type's full name:
                // `repeated .shop.Line lines = 1;` (a registry prints them so).
                if label != LabelAst::None {
                    self.at += 1;
                }
            }
        }
        if self.is_word("group") && matches!(self.peek2(), Some(Tok::Ident(_))) {
            return self.err(
                "a `group` (proto2's old nested field) is not read: declare the field as a message",
            );
        }
        let ty = self.full_ident()?;
        let name = self.ident()?;
        self.sym('=')?;
        let number = self.number()?;
        if self.is_sym('[') {
            self.skip_balanced()?;
        }
        self.sym(';')?;
        self.count_field()?;
        m.fields.push(FieldAst {
            name,
            number,
            label,
            ty,
            oneof,
            line,
        });
        Ok(())
    }

    fn number(&mut self) -> Result<u32, String> {
        let n = self.int()?;
        if !(1..=MOST_FIELD_NUMBER).contains(&n) {
            return self.err(format!(
                "field number {n} is not from 1 to {MOST_FIELD_NUMBER}"
            ));
        }
        Ok(n as u32)
    }

    /// `map<K, V> name = n;`: a repeated entry message, nested where the field is.
    fn map_field(&mut self, m: &mut MsgAst) -> Result<(), String> {
        let line = self.line();
        self.sym('<')?;
        let key = self.full_ident()?;
        self.sym(',')?;
        let value = self.full_ident()?;
        self.sym('>')?;
        let name = self.ident()?;
        self.sym('=')?;
        let number = self.number()?;
        if self.is_sym('[') {
            self.skip_balanced()?;
        }
        self.sym(';')?;
        let keyable = matches!(
            key.as_str(),
            "int32"
                | "int64"
                | "uint32"
                | "uint64"
                | "sint32"
                | "sint64"
                | "fixed32"
                | "fixed64"
                | "sfixed32"
                | "sfixed64"
                | "bool"
                | "string"
        );
        if !keyable {
            return Err(format!(
                "line {line}: map `{name}` is keyed by `{key}`: a map's key is an integer, a bool or a string"
            ));
        }
        // The entry is a message of two fields, counted as any other is, as it is read.
        self.declare()?;
        self.count_field()?;
        self.count_field()?;
        let entry = map_entry_name(&name);
        let part = |name: &str, number: u32, ty: String| FieldAst {
            name: name.into(),
            number,
            label: LabelAst::None,
            ty,
            oneof: None,
            line,
        };
        m.nested.push(MsgAst {
            name: entry.clone(),
            fields: vec![part("key", 1, key), part("value", 2, value)],
            map_entry: true,
            synthetic: true,
            ..MsgAst::default()
        });
        self.count_field()?;
        m.fields.push(FieldAst {
            name,
            number,
            label: LabelAst::Repeated,
            ty: entry,
            oneof: None,
            line,
        });
        Ok(())
    }

    fn enumeration(&mut self) -> Result<EnumAst, String> {
        self.declare()?;
        let mut e = EnumAst {
            name: self.ident()?,
            values: Vec::new(),
        };
        self.sym('{')?;
        loop {
            match self.peek() {
                Some(Tok::Sym('}')) => {
                    self.at += 1;
                    return Ok(e);
                }
                Some(Tok::Sym(';')) => self.at += 1,
                Some(Tok::Ident(w)) if w == "option" || w == "reserved" => self.skip_statement()?,
                Some(Tok::Ident(_)) => {
                    let name = self.ident()?;
                    self.sym('=')?;
                    let v = self.int()?;
                    let v = i32::try_from(v)
                        .or_else(|_| self.err(format!("enum value {v} is past 32 bits")))?;
                    if self.is_sym('[') {
                        self.skip_balanced()?;
                    }
                    self.sym(';')?;
                    e.values.push((name, v));
                }
                Some(t) => {
                    let t = t.clone();
                    return self.err(format!("{t} begins no value an enum holds"));
                }
                None => return self.err(format!("the file ends inside enum `{}`", e.name)),
            }
        }
    }
}

/// The name protoc gives a map field's entry message: `tag_counts` is `TagCountsEntry`.
fn map_entry_name(field: &str) -> String {
    let mut out = String::with_capacity(field.len() + 5);
    let mut cap = true;
    for c in field.chars() {
        if c == '_' {
            cap = true;
        } else if cap {
            out.extend(c.to_uppercase());
            cap = false;
        } else {
            out.push(c);
        }
    }
    out.push_str("Entry");
    out
}

/// One file, `declared` counting its messages, enums and fields on from the files read before
/// it.
fn parse_file(text: &str, declared: &mut Counted) -> Result<FileAst, String> {
    let toks = lex(text)?;
    let mut p = Parser {
        toks,
        at: 0,
        oneofs: 0,
        depth: 0,
        declared: *declared,
    };
    let f = p.file()?;
    *declared = p.declared;
    Ok(f)
}

/// The files Confluent's registry, and this reader, know without a reference: Google's
/// well-known types (`descriptor.proto` only for the options a file extends from it),
/// Confluent's own, and four of Google's common types (`google/type`: `date`, `timeofday`,
/// `latlng`, `money`). Each declares what the original does, as far as a value is concerned
/// (options and extensions go). A file the registry knows that this reader does not (the rest
/// of `google/type`) is refused by name, unless the schema's references give it.
fn builtin(name: &str) -> Option<&'static str> {
    Some(match name {
        "google/protobuf/timestamp.proto" => {
            "syntax = \"proto3\"; package google.protobuf;
             message Timestamp { int64 seconds = 1; int32 nanos = 2; }"
        }
        "google/protobuf/duration.proto" => {
            "syntax = \"proto3\"; package google.protobuf;
             message Duration { int64 seconds = 1; int32 nanos = 2; }"
        }
        "google/protobuf/wrappers.proto" => {
            "syntax = \"proto3\"; package google.protobuf;
             message DoubleValue { double value = 1; } message FloatValue { float value = 1; }
             message Int64Value { int64 value = 1; } message UInt64Value { uint64 value = 1; }
             message Int32Value { int32 value = 1; } message UInt32Value { uint32 value = 1; }
             message BoolValue { bool value = 1; } message StringValue { string value = 1; }
             message BytesValue { bytes value = 1; }"
        }
        "google/protobuf/struct.proto" => {
            "syntax = \"proto3\"; package google.protobuf;
             message Struct { map<string, Value> fields = 1; }
             message Value { oneof kind { NullValue null_value = 1; double number_value = 2;
               string string_value = 3; bool bool_value = 4; Struct struct_value = 5;
               ListValue list_value = 6; } }
             enum NullValue { NULL_VALUE = 0; }
             message ListValue { repeated Value values = 1; }"
        }
        "google/protobuf/empty.proto" => {
            "syntax = \"proto3\"; package google.protobuf; message Empty {}"
        }
        "google/protobuf/any.proto" => {
            "syntax = \"proto3\"; package google.protobuf;
             message Any { string type_url = 1; bytes value = 2; }"
        }
        "google/protobuf/field_mask.proto" => {
            "syntax = \"proto3\"; package google.protobuf;
             message FieldMask { repeated string paths = 1; }"
        }
        "google/protobuf/source_context.proto" => {
            "syntax = \"proto3\"; package google.protobuf;
             message SourceContext { string file_name = 1; }"
        }
        "google/protobuf/type.proto" => {
            "syntax = \"proto3\"; package google.protobuf;
             import \"google/protobuf/any.proto\"; import \"google/protobuf/source_context.proto\";
             message Type { string name = 1; repeated Field fields = 2; repeated string oneofs = 3;
               repeated Option options = 4; SourceContext source_context = 5; Syntax syntax = 6;
               string edition = 7; }
             message Field {
               enum Kind { TYPE_UNKNOWN = 0; TYPE_DOUBLE = 1; TYPE_FLOAT = 2; TYPE_INT64 = 3;
                 TYPE_UINT64 = 4; TYPE_INT32 = 5; TYPE_FIXED64 = 6; TYPE_FIXED32 = 7;
                 TYPE_BOOL = 8; TYPE_STRING = 9; TYPE_GROUP = 10; TYPE_MESSAGE = 11;
                 TYPE_BYTES = 12; TYPE_UINT32 = 13; TYPE_ENUM = 14; TYPE_SFIXED32 = 15;
                 TYPE_SFIXED64 = 16; TYPE_SINT32 = 17; TYPE_SINT64 = 18; }
               enum Cardinality { CARDINALITY_UNKNOWN = 0; CARDINALITY_OPTIONAL = 1;
                 CARDINALITY_REQUIRED = 2; CARDINALITY_REPEATED = 3; }
               Kind kind = 1; Cardinality cardinality = 2; int32 number = 3; string name = 4;
               string type_url = 6; int32 oneof_index = 7; bool packed = 8;
               repeated Option options = 9; string json_name = 10; string default_value = 11; }
             message Enum { string name = 1; repeated EnumValue enumvalue = 2;
               repeated Option options = 3; SourceContext source_context = 4; Syntax syntax = 5;
               string edition = 6; }
             message EnumValue { string name = 1; int32 number = 2; repeated Option options = 3; }
             message Option { string name = 1; Any value = 2; }
             enum Syntax { SYNTAX_PROTO2 = 0; SYNTAX_PROTO3 = 1; SYNTAX_EDITIONS = 2; }"
        }
        "google/protobuf/api.proto" => {
            "syntax = \"proto3\"; package google.protobuf;
             import \"google/protobuf/source_context.proto\"; import \"google/protobuf/type.proto\";
             message Api { string name = 1; repeated Method methods = 2;
               repeated Option options = 3; string version = 4; SourceContext source_context = 5;
               repeated Mixin mixins = 6; Syntax syntax = 7; string edition = 8; }
             message Method { string name = 1; string request_type_url = 2;
               bool request_streaming = 3; string response_type_url = 4;
               bool response_streaming = 5; repeated Option options = 6; Syntax syntax = 7;
               string edition = 8; }
             message Mixin { string name = 1; string root = 2; }"
        }
        // Imported for custom options, which are read past: a field of one of its types (a
        // `FileDescriptorProto`) names a type no file of the schema declares, and is refused.
        "google/protobuf/descriptor.proto" => "syntax = \"proto2\"; package google.protobuf;",
        "confluent/meta.proto" => {
            "syntax = \"proto3\"; package confluent;
             message Meta { string doc = 1; map<string, string> params = 2;
               repeated string tags = 3; }"
        }
        "confluent/type/decimal.proto" => {
            "syntax = \"proto3\"; package confluent.type;
             message Decimal { bytes value = 1; uint32 precision = 2; int32 scale = 3; }"
        }
        "google/type/date.proto" => {
            "syntax = \"proto3\"; package google.type;
             message Date { int32 year = 1; int32 month = 2; int32 day = 3; }"
        }
        "google/type/timeofday.proto" => {
            "syntax = \"proto3\"; package google.type;
             message TimeOfDay { int32 hours = 1; int32 minutes = 2; int32 seconds = 3;
               int32 nanos = 4; }"
        }
        "google/type/latlng.proto" => {
            "syntax = \"proto3\"; package google.type;
             message LatLng { double latitude = 1; double longitude = 2; }"
        }
        "google/type/money.proto" => {
            "syntax = \"proto3\"; package google.type;
             message Money { string currency_code = 1; int64 units = 2; int32 nanos = 3; }"
        }
        _ => return None,
    })
}

// ---------------------------------------------------------------------------------------------
// The schema: its messages and enums, their types resolved

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Double,
    Float,
    Int32,
    Int64,
    Uint32,
    Uint64,
    Sint32,
    Sint64,
    Fixed32,
    Fixed64,
    Sfixed32,
    Sfixed64,
    Bool,
    String,
    Bytes,
    Message(usize),
    Enum(usize),
}

impl Kind {
    fn scalar(name: &str) -> Option<Kind> {
        Some(match name {
            "double" => Kind::Double,
            "float" => Kind::Float,
            "int32" => Kind::Int32,
            "int64" => Kind::Int64,
            "uint32" => Kind::Uint32,
            "uint64" => Kind::Uint64,
            "sint32" => Kind::Sint32,
            "sint64" => Kind::Sint64,
            "fixed32" => Kind::Fixed32,
            "fixed64" => Kind::Fixed64,
            "sfixed32" => Kind::Sfixed32,
            "sfixed64" => Kind::Sfixed64,
            "bool" => Kind::Bool,
            "string" => Kind::String,
            "bytes" => Kind::Bytes,
            _ => return None,
        })
    }

    /// The wire type a value of it is written with (a repeated number may also be packed).
    fn wire(self) -> u8 {
        match self {
            Kind::Double | Kind::Fixed64 | Kind::Sfixed64 => 1,
            Kind::Float | Kind::Fixed32 | Kind::Sfixed32 => 5,
            Kind::String | Kind::Bytes | Kind::Message(_) => 2,
            _ => 0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Label {
    /// proto3's singular field: absent, it is its default.
    Implicit,
    /// A field with presence: absent, it is null.
    Explicit,
    Repeated,
}

#[derive(Debug, Clone)]
struct Field {
    name: String,
    kind: Kind,
    label: Label,
    oneof: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Wkt {
    None,
    Timestamp,
    Duration,
    Wrapper,
    Struct,
    Value,
    ListValue,
}

fn wkt_of(full: &str) -> Wkt {
    match full.strip_prefix("google.protobuf.") {
        Some("Timestamp") => Wkt::Timestamp,
        Some("Duration") => Wkt::Duration,
        Some(
            "DoubleValue" | "FloatValue" | "Int64Value" | "UInt64Value" | "Int32Value"
            | "UInt32Value" | "BoolValue" | "StringValue" | "BytesValue",
        ) => Wkt::Wrapper,
        Some("Struct") => Wkt::Struct,
        Some("Value") => Wkt::Value,
        Some("ListValue") => Wkt::ListValue,
        _ => Wkt::None,
    }
}

#[derive(Debug, Clone)]
struct Message {
    full: String,
    fields: Vec<Field>,
    by_number: HashMap<u32, usize>,
    /// The messages nested in it that the text declares, in its order: what message indexes
    /// count. A `map` field's entry is not among them unless the text writes it out as a
    /// message (`option map_entry = true`), as Confluent's Java serializer and deserializer
    /// count them against a schema's text.
    nested: Vec<usize>,
    map_entry: bool,
    wkt: Wkt,
    /// Its file is proto3, whose `string` must be UTF-8: Google's parsers refuse one that is
    /// not. A proto2 file's is read as they read it, its bytes whatever they are.
    proto3: bool,
}

#[derive(Debug, Clone)]
struct Enum {
    by_number: HashMap<i32, String>,
    /// Its value numbered 0, a proto3 field's default (else its first).
    default: String,
    /// A proto2 file's enum: a number it does not name is no value of it, and Google's parsers
    /// keep it aside as an unknown field. A proto3 enum is open: the number is the value.
    closed: bool,
}

#[derive(Debug, Clone, Copy)]
enum Sym {
    Message(usize),
    Enum(usize),
    Package,
}

/// A schema's `.proto` file, with the files it imports: the messages a record of it may be.
#[derive(Debug, Clone)]
pub struct ProtoSchema {
    messages: Vec<Message>,
    enums: Vec<Enum>,
    /// The file's own top-level messages, in its order: the first message index counts these.
    top: Vec<usize>,
    /// The values a record may decode to for each byte of it ([`crate::cap::registered`]).
    values_per_byte: u32,
}

#[derive(Default)]
struct Builder {
    messages: Vec<Message>,
    enums: Vec<Enum>,
    symbols: HashMap<String, Sym>,
    /// Each message's fields as written, to resolve once every name is known: the message, its
    /// fields, and whether its file is proto3.
    unresolved: Vec<(usize, Vec<FieldAst>, bool)>,
}

fn join(scope: &str, name: &str) -> String {
    if scope.is_empty() {
        name.to_string()
    } else {
        format!("{scope}.{name}")
    }
}

impl Builder {
    fn define(&mut self, full: &str, sym: Sym) -> Result<(), String> {
        if self.messages.len() + self.enums.len() > MOST_TYPES {
            return Err(format!("more than {MOST_TYPES} messages and enums"));
        }
        match self.symbols.get(full) {
            Some(Sym::Package) | None => {
                self.symbols.insert(full.to_string(), sym);
                Ok(())
            }
            Some(_) => Err(format!("`{full}` is declared twice")),
        }
    }

    /// Takes the message as parsed, so its fields move to [`Builder::unresolved`] rather than
    /// being copied.
    fn message(&mut self, m: MsgAst, scope: &str, proto3: bool) -> Result<usize, String> {
        let full = join(scope, &m.name);
        let id = self.messages.len();
        self.define(&full, Sym::Message(id))?;
        self.messages.push(Message {
            full: full.clone(),
            fields: Vec::new(),
            by_number: HashMap::new(),
            nested: Vec::new(),
            map_entry: m.map_entry,
            wkt: wkt_of(&full),
            proto3,
        });
        for n in m.nested {
            let synthetic = n.synthetic;
            let nid = self.message(n, &full, proto3)?;
            if !synthetic {
                self.messages[id].nested.push(nid);
            }
        }
        for e in &m.enums {
            self.enumeration(e, &full, !proto3)?;
        }
        self.unresolved.push((id, m.fields, proto3));
        Ok(id)
    }

    fn enumeration(&mut self, e: &EnumAst, scope: &str, closed: bool) -> Result<(), String> {
        let full = join(scope, &e.name);
        if e.values.is_empty() {
            return Err(format!("enum `{full}` has no values"));
        }
        let id = self.enums.len();
        self.define(&full, Sym::Enum(id))?;
        let mut by_number = HashMap::new();
        for (name, n) in &e.values {
            by_number.entry(*n).or_insert_with(|| name.clone());
        }
        let default = by_number
            .get(&0)
            .cloned()
            .unwrap_or_else(|| e.values[0].0.clone());
        self.enums.push(Enum {
            by_number,
            default,
            closed,
        });
        Ok(())
    }

    /// The type `name` names from within `scope`, as protoc finds it: the first part looked up
    /// in the scope, then in each one around it, and the rest within what it found.
    fn lookup(&self, name: &str, scope: &str) -> Option<Kind> {
        let kind = |s: Option<&Sym>| match s {
            Some(Sym::Message(i)) => Some(Kind::Message(*i)),
            Some(Sym::Enum(i)) => Some(Kind::Enum(*i)),
            _ => None,
        };
        if let Some(full) = name.strip_prefix('.') {
            return kind(self.symbols.get(full));
        }
        let first = name.split('.').next().unwrap_or(name);
        let mut scope = scope;
        loop {
            match self.symbols.get(&join(scope, first)) {
                // A package's name is passed over where the name is that alone.
                Some(Sym::Package) if first == name => {}
                Some(_) => return kind(self.symbols.get(&join(scope, name))),
                None => {}
            }
            if scope.is_empty() {
                return None;
            }
            scope = scope.rfind('.').map_or("", |i| &scope[..i]);
        }
    }

    fn resolve(&mut self) -> Result<(), String> {
        for (id, fields, proto3) in std::mem::take(&mut self.unresolved) {
            let scope = self.messages[id].full.clone();
            let map_entry = self.messages[id].map_entry;
            let mut out = Vec::with_capacity(fields.len());
            let mut by_number = HashMap::new();
            for f in fields {
                let kind = match Kind::scalar(&f.ty) {
                    Some(k) => k,
                    None => self.lookup(&f.ty, &scope).ok_or_else(|| {
                        format!(
                            "line {}: field `{}` of `{scope}` is of type `{}`, which no file \
                             of the schema declares",
                            f.line, f.name, f.ty
                        )
                    })?,
                };
                let label = if f.label == LabelAst::Repeated {
                    Label::Repeated
                } else if map_entry {
                    // An entry's key and value are their defaults when absent.
                    Label::Implicit
                } else if f.oneof.is_some()
                    || f.label != LabelAst::None
                    || !proto3
                    || matches!(kind, Kind::Message(_))
                {
                    Label::Explicit
                } else {
                    Label::Implicit
                };
                if by_number.insert(f.number, out.len()).is_some() {
                    return Err(format!(
                        "line {}: field number {} is used twice in `{scope}`",
                        f.line, f.number
                    ));
                }
                out.push(Field {
                    name: f.name,
                    kind,
                    label,
                    oneof: f.oneof,
                });
            }
            let m = &mut self.messages[id];
            m.fields = out;
            m.by_number = by_number;
        }
        Ok(())
    }
}

impl ProtoSchema {
    /// The schema whose file is `text`, with the files it imports: `imports` holds each by the
    /// name the `import` gives (a registry's `references`); one it lacks may be one this reader
    /// knows ([`builtin`]: Google's well-known types, Confluent's). Every file an import brings
    /// is read, at most [`MOST_PROTO_FILES`] files in all, `text`'s own among them.
    pub fn parse(text: &str, imports: &[(String, String)]) -> Result<ProtoSchema, JsonError> {
        let mut declared = Counted::default();
        let root = parse_file(text, &mut declared).map_err(|e| bad(format!("the schema, {e}")))?;
        let mut queue: Vec<String> = root.imports.iter().rev().cloned().collect();
        // A file that declares nothing and re-exports one other, as Confluent's registry keeps
        // a schema whose message another file declares: its records are that file's messages.
        let wrapped = match root.public.as_slice() {
            [one]
                if root.messages.is_empty()
                    && root.enums.is_empty()
                    && !root.blocks
                    && root
                        .imports
                        .iter()
                        .all(|i| i == one || i == "confluent/meta.proto") =>
            {
                Some(one.clone())
            }
            _ => None,
        };
        let mut files = vec![root];
        // Which of `files` declares the messages a record's first index counts.
        let mut top_file = 0;
        let mut read: HashSet<String> = HashSet::new();
        // Each imported file's text, to the index of `files` it was read to: one text is one
        // file, whatever names import it. (The schema's own text is not among them: an import
        // the same as it would declare its types again, and is refused for it.)
        let mut texts: HashMap<&str, usize> = HashMap::new();
        while let Some(name) = queue.pop() {
            if !read.insert(name.clone()) {
                continue;
            }
            let text = imports
                .iter()
                .find(|(n, _)| *n == name)
                .map(|(_, t)| t.as_str())
                .or_else(|| builtin(&name))
                .ok_or_else(|| {
                    bad(format!(
                        "the schema imports `{name}`, which the registry gave no reference for \
                         and this reader does not know"
                    ))
                })?;
            // One registered file imported by two names (two references to one subject's
            // version) is one file, not two declaring the same types: the re-exported file too,
            // if it was read by another name first.
            if let Some(&at) = texts.get(text) {
                if wrapped.as_ref() == Some(&name) {
                    top_file = at;
                }
                continue;
            }
            // Only a file not read yet counts toward the most a schema brings.
            if files.len() >= MOST_PROTO_FILES {
                return Err(bad(format!(
                    "the schema and its imports are more than {MOST_PROTO_FILES} files"
                )));
            }
            texts.insert(text, files.len());
            let f = parse_file(text, &mut declared).map_err(|e| bad(format!("`{name}`, {e}")))?;
            // A file names each import once (`import` refuses one listed twice); one read
            // already is not queued again.
            queue.extend(
                f.imports
                    .iter()
                    .rev()
                    .filter(|n| !read.contains(*n))
                    .cloned(),
            );
            if wrapped.as_ref() == Some(&name) {
                top_file = files.len();
            }
            files.push(f);
        }
        let mut b = Builder::default();
        let mut top = Vec::new();
        let err = |e: String| bad(format!("the schema: {e}"));
        for (i, f) in files.into_iter().enumerate() {
            let mut package = String::new();
            for part in f.package.split('.').filter(|p| !p.is_empty()) {
                package = join(&package, part);
                b.symbols.entry(package.clone()).or_insert(Sym::Package);
            }
            for m in f.messages {
                let id = b.message(m, &f.package, f.proto3).map_err(err)?;
                if i == top_file {
                    top.push(id);
                }
            }
            for e in &f.enums {
                b.enumeration(e, &f.package, !f.proto3).map_err(err)?;
            }
        }
        b.resolve().map_err(err)?;
        if top.is_empty() {
            return Err(bad("the schema declares no message"));
        }
        Ok(ProtoSchema {
            messages: b.messages,
            enums: b.enums,
            top,
            values_per_byte: shapeshift_core::KafkaRegistry::VALUES_PER_BYTE,
        })
    }

    /// The values a record may decode to for each byte of it, and 16 times as many bytes of
    /// text (`source.kafka.registry.values_per_byte`; [`crate::cap::registered`]).
    pub fn with_values_per_byte(mut self, n: u32) -> Self {
        self.values_per_byte = n;
        self
    }

    /// The message the indexes `path` name: the file's top-level message at the first, then the
    /// message nested in it at each next one.
    fn message_at(&self, path: &[usize]) -> Result<usize, JsonError> {
        let named = || {
            let list: Vec<String> = path.iter().map(usize::to_string).collect();
            bad(format!(
                "the message indexes [{}] name no message of the schema",
                list.join(", ")
            ))
        };
        let (first, rest) = path.split_first().ok_or_else(named)?;
        let mut id = *self.top.get(*first).ok_or_else(named)?;
        for &i in rest {
            id = *self.messages[id].nested.get(i).ok_or_else(named)?;
        }
        Ok(id)
    }

    /// The full name of the message `path` names, as the file declares it (`shop.Order`).
    pub fn name_at(&self, path: &[usize]) -> Option<&str> {
        let id = self.message_at(path).ok()?;
        Some(&self.messages[id].full)
    }

    /// A payload as Confluent's wire format has it after the schema id: the message indexes (a
    /// zigzag varint count and as many indexes, or a single 0 for the file's first message),
    /// then the message. Its path, and its value.
    pub fn decode_registered(&self, payload: &[u8]) -> Result<(Vec<usize>, Value), JsonError> {
        let mut r = Reader::new(payload);
        let path = message_indexes(&mut r)?;
        let id = self.message_at(&path)?;
        let mut budget = Budget::for_payload(payload.len(), self.values_per_byte);
        let value = self.message(id, &payload[r.at..], 0, &mut budget)?;
        Ok((path, value))
    }

    /// What the message `path` names declares, for its columns' types
    /// ([`shapeshift_core::Declared`]), as Avro's types do: every integer `int64` and `float`
    /// and `double` `float64` (a later version that widens a field keeps its column's type),
    /// `bool` a bool, `string` and an enum a string, `bytes` `binary`; a message a record of its
    /// fields, a `repeated` field an array, a `map` an object; a `Timestamp` `timestamptz`, a
    /// `Duration` a string, a wrapper its value's type, a `Struct` an object, a `ListValue` an
    /// array and a `Value` open. A message within itself is an object. At most
    /// [`MOST_DECLARED`] declarations, [`MOST_DECLARED_DEPTH`] deep: past them, open.
    pub fn declared(&self, path: &[usize]) -> Declared {
        let Ok(id) = self.message_at(path) else {
            return Declared::Open;
        };
        let mut left = MOST_DECLARED;
        self.declared_of(id, &mut Vec::new(), &mut left, 0)
    }

    fn declared_of(
        &self,
        id: usize,
        within: &mut Vec<usize>,
        left: &mut usize,
        depth: usize,
    ) -> Declared {
        if *left == 0 || depth >= MOST_DECLARED_DEPTH {
            return Declared::Open;
        }
        *left -= 1;
        let m = &self.messages[id];
        match m.wkt {
            Wkt::Timestamp => return Declared::Scalar(ColumnType::TimestampTz),
            Wkt::Duration => return Declared::Scalar(ColumnType::String),
            Wkt::Wrapper => {
                return match m.fields.first() {
                    Some(f) => self.kind_declared(f.kind, within, left, depth),
                    None => Declared::Open,
                }
            }
            Wkt::Struct => return Declared::Object,
            Wkt::ListValue => return Declared::Array,
            Wkt::Value => return Declared::Open,
            Wkt::None => {}
        }
        if within.contains(&id) {
            return Declared::Object;
        }
        within.push(id);
        let fields = m
            .fields
            .iter()
            .map(|f| {
                let d = match f.label {
                    Label::Repeated if *left == 0 => Declared::Open,
                    Label::Repeated => {
                        *left -= 1;
                        match f.kind {
                            Kind::Message(e) if self.messages[e].map_entry => Declared::Object,
                            _ => Declared::Array,
                        }
                    }
                    _ => self.kind_declared(f.kind, within, left, depth + 1),
                };
                (f.name.clone(), d)
            })
            .collect();
        within.pop();
        Declared::Record(fields)
    }

    fn kind_declared(
        &self,
        kind: Kind,
        within: &mut Vec<usize>,
        left: &mut usize,
        depth: usize,
    ) -> Declared {
        if let Kind::Message(id) = kind {
            return self.declared_of(id, within, left, depth);
        }
        if *left == 0 {
            return Declared::Open;
        }
        *left -= 1;
        Declared::Scalar(match kind {
            Kind::Double | Kind::Float => ColumnType::Float64,
            Kind::Bool => ColumnType::Bool,
            Kind::String | Kind::Enum(_) => ColumnType::String,
            Kind::Bytes => ColumnType::Binary,
            _ => ColumnType::Int64,
        })
    }

    fn message(
        &self,
        id: usize,
        bytes: &[u8],
        depth: usize,
        budget: &mut Budget,
    ) -> Result<Value, JsonError> {
        if depth >= MOST_DEPTH {
            return Err(bad(format!("a message nested past {MOST_DEPTH} levels")));
        }
        budget.value()?;
        let m = &self.messages[id];
        // Each field the bytes write, by its place in `m.fields`: only those are held while the
        // message is read, so what reading it holds grows with its bytes, at each level of a
        // message within a message, however many fields its type declares. Every other field is
        // a default, counted as it is added to the object below.
        let mut got: BTreeMap<usize, Slot> = BTreeMap::new();
        // Which member of each `oneof` was written last: the one it holds.
        let mut held: BTreeMap<u32, usize> = BTreeMap::new();
        let mut r = Reader::new(bytes);
        while !r.done() {
            let tag = r.varint()?;
            let (number, wire) = (tag >> 3, (tag & 7) as u8);
            if number == 0 {
                return Err(bad("a field numbered 0"));
            }
            let field = u32::try_from(number)
                .ok()
                .and_then(|n| m.by_number.get(&n).copied());
            let Some(fi) = field else {
                r.skip(wire, number, 0)?;
                continue;
            };
            let f = &m.fields[fi];
            let packed = f.label == Label::Repeated && wire == 2 && f.kind.wire() != 2;
            if !packed && wire != f.kind.wire() {
                // Written with a wire type its type is not: an unknown field, to Google's
                // parsers too.
                r.skip(wire, number, 0)?;
                continue;
            }
            if packed {
                let mut p = Reader::new(r.delimited()?);
                while !p.done() {
                    if let Some(v) = self.scalar(&mut p, f.kind, budget)? {
                        got.entry(fi).or_default().push(v);
                    }
                }
                continue;
            }
            let v = match f.kind {
                Kind::Message(e) if self.messages[e].map_entry => {
                    let data = r.delimited()?;
                    // Read whole first, so what is wrong with an entry is refused whatever its
                    // value. One whose value is a number its closed enum does not name is then
                    // no entry: Google's parsers keep it aside, and a value read before stays.
                    let (k, v) = self.entry(e, data, depth + 1, budget)?;
                    if self.unnamed_closed_value(e, data)? {
                        continue;
                    }
                    got.entry(fi).or_default().insert(k, v);
                    continue;
                }
                // A singular message written more than once is the merge of each: the parse of
                // their bytes one after another, each a whole message of its own.
                Kind::Message(_) if f.label != Label::Repeated => {
                    // (A `oneof` member's bytes went when another member was written.)
                    got.entry(fi).or_default().merge(r.delimited()?)?;
                    None
                }
                Kind::Message(_) | Kind::String | Kind::Bytes => {
                    let data = r.delimited()?;
                    Some(self.value_of(f.kind, !m.proto3, data, depth, budget)?)
                }
                _ => match self.scalar(&mut r, f.kind, budget)? {
                    Some(v) => Some(v),
                    // A closed enum's unknown number: no value of the field.
                    None => continue,
                },
            };
            if let Some(o) = f.oneof {
                if let Some(other) = held.insert(o, fi).filter(|other| *other != fi) {
                    // The member written before goes, but a message's bytes are read first, as
                    // a parser reads each when it comes: what is wrong with them is refused.
                    match got.remove(&other) {
                        Some(Slot::Part(b)) => {
                            self.value_of(m.fields[other].kind, !m.proto3, b, depth, budget)?;
                        }
                        Some(Slot::Parts(b)) => {
                            self.value_of(m.fields[other].kind, !m.proto3, &b, depth, budget)?;
                        }
                        _ => {}
                    }
                }
            }
            match (v, f.label) {
                (Some(v), Label::Repeated) => got.entry(fi).or_default().push(v),
                (Some(v), _) => {
                    got.insert(fi, Slot::One(v));
                }
                (None, _) => {}
            }
        }
        // Built as each field is counted, not sized by the fields the type declares.
        let mut out = Map::new();
        for (fi, f) in m.fields.iter().enumerate() {
            budget.text(f.name.len())?;
            let v = match got.remove(&fi).unwrap_or_default() {
                Slot::One(v) => v,
                Slot::Part(b) => self.value_of(f.kind, !m.proto3, b, depth, budget)?,
                Slot::Parts(b) => self.value_of(f.kind, !m.proto3, &b, depth, budget)?,
                Slot::List(items) => Value::Array(items),
                Slot::Entries(entries) => Value::Object(entries),
                // A default is a value too, though no byte wrote it.
                Slot::Absent => {
                    budget.value()?;
                    self.absent(f, depth, budget)?
                }
            };
            out.insert(f.name.clone(), v);
        }
        Ok(well_known(m.wkt, out))
    }

    /// A string's, bytes' or message's value from its bytes. A `string` of a proto2 file
    /// (`lossy`) that is not UTF-8 has each sequence that is no character read as U+FFFD, as
    /// Java's parser reads it: Google's parsers take such a string from a proto2 file, and
    /// refuse it from a proto3 one.
    fn value_of(
        &self,
        kind: Kind,
        lossy: bool,
        data: &[u8],
        depth: usize,
        budget: &mut Budget,
    ) -> Result<Value, JsonError> {
        match kind {
            Kind::String => {
                budget.value()?;
                let s = match std::str::from_utf8(data) {
                    Ok(s) => std::borrow::Cow::Borrowed(s),
                    Err(_) if lossy => String::from_utf8_lossy(data),
                    Err(_) => return Err(bad("a proto3 string that is not UTF-8")),
                };
                // Each U+FFFD is 3 bytes where it stands for 1.
                budget.text(s.len())?;
                Ok(Value::String(s.into_owned()))
            }
            Kind::Bytes => {
                budget.value()?;
                budget.text(data.len().div_ceil(3) * 4)?;
                Ok(Value::String(
                    base64::engine::general_purpose::STANDARD.encode(data),
                ))
            }
            Kind::Message(id) => self.message(id, data, depth + 1, budget),
            _ => Err(bad("a number written as bytes")),
        }
    }

    /// Whether the map entry `data` (of entry message `id`) holds, as its value, a number the
    /// value's closed (proto2) enum does not name: the last value written, as a parser reads it.
    fn unnamed_closed_value(&self, id: usize, data: &[u8]) -> Result<bool, JsonError> {
        let m = &self.messages[id];
        let Some(Kind::Enum(e)) = m.by_number.get(&2).map(|&fi| m.fields[fi].kind) else {
            return Ok(false);
        };
        if !self.enums[e].closed {
            return Ok(false);
        }
        let mut r = Reader::new(data);
        let mut last = None;
        while !r.done() {
            let tag = r.varint()?;
            let (number, wire) = (tag >> 3, (tag & 7) as u8);
            if number == 2 && wire == 0 {
                last = Some(r.varint()? as i32);
            } else {
                r.skip(wire, number, 0)?;
            }
        }
        Ok(last.is_some_and(|n| !self.enums[e].by_number.contains_key(&n)))
    }

    /// A map's entry: its key as text, and its value.
    fn entry(
        &self,
        id: usize,
        data: &[u8],
        depth: usize,
        budget: &mut Budget,
    ) -> Result<(String, Value), JsonError> {
        let Value::Object(mut kv) = self.message(id, data, depth, budget)? else {
            return Err(bad("a map entry that is not one"));
        };
        let key = match kv.remove("key") {
            Some(Value::String(s)) => s,
            Some(Value::Bool(b)) => b.to_string(),
            Some(Value::Number(n)) => n.to_string(),
            _ => String::new(),
        };
        budget.text(key.len())?;
        Ok((key, kv.remove("value").unwrap_or(Value::Null)))
    }

    /// The value of a field the message does not hold.
    fn absent(&self, f: &Field, depth: usize, budget: &mut Budget) -> Result<Value, JsonError> {
        Ok(match (f.label, f.kind) {
            (Label::Repeated, Kind::Message(e)) if self.messages[e].map_entry => {
                Value::Object(Map::new())
            }
            (Label::Repeated, _) => Value::Array(Vec::new()),
            (Label::Explicit, _) => Value::Null,
            // A map entry's message value: the message with nothing set.
            (Label::Implicit, Kind::Message(id)) => self.message(id, &[], depth + 1, budget)?,
            (Label::Implicit, Kind::Double | Kind::Float) => Value::from(0.0),
            (Label::Implicit, Kind::Bool) => Value::Bool(false),
            (Label::Implicit, Kind::String | Kind::Bytes) => Value::String(String::new()),
            (Label::Implicit, Kind::Enum(e)) => {
                let name = &self.enums[e].default;
                budget.text(name.len())?;
                Value::String(name.clone())
            }
            (Label::Implicit, _) => Value::from(0),
        })
    }

    /// A number, bool or enum, read as its wire type writes it: none for a number a closed enum
    /// does not name.
    fn scalar(
        &self,
        r: &mut Reader,
        kind: Kind,
        budget: &mut Budget,
    ) -> Result<Option<Value>, JsonError> {
        budget.value()?;
        Ok(Some(match kind {
            // An `int32` is written as its 64-bit sign extension: its low 32 bits are it.
            Kind::Int32 => Value::from(r.varint()? as i32),
            Kind::Int64 => Value::from(r.varint()? as i64),
            Kind::Uint32 => Value::from(r.varint()? as u32),
            Kind::Uint64 => Value::from(r.varint()?),
            Kind::Sint32 => {
                let v = r.varint()? as u32;
                Value::from(((v >> 1) as i32) ^ -((v & 1) as i32))
            }
            Kind::Sint64 => {
                let v = r.varint()?;
                Value::from(((v >> 1) as i64) ^ -((v & 1) as i64))
            }
            Kind::Bool => Value::Bool(r.varint()? != 0),
            Kind::Enum(e) => {
                let n = r.varint()? as i32;
                let name = match self.enums[e].by_number.get(&n) {
                    Some(name) => name.clone(),
                    None if self.enums[e].closed => return Ok(None),
                    None => n.to_string(),
                };
                budget.text(name.len())?;
                Value::String(name)
            }
            Kind::Fixed32 => Value::from(r.fixed32()?),
            Kind::Sfixed32 => Value::from(r.fixed32()? as i32),
            Kind::Fixed64 => Value::from(r.fixed64()?),
            Kind::Sfixed64 => Value::from(r.fixed64()? as i64),
            // As Avro's reader writes a float: its shortest text, so 0.1f is 0.1.
            Kind::Float => {
                let f = f32::from_bits(r.fixed32()?);
                number(f.to_string().parse().unwrap_or(f64::from(f)))
            }
            Kind::Double => number(f64::from_bits(r.fixed64()?)),
            Kind::String | Kind::Bytes | Kind::Message(_) => {
                return Err(bad("a string, bytes or message packed as a number"))
            }
        }))
    }
}

/// A field's value as a message is read: none yet, one, a message's bytes so far (as written
/// once, or the parts written more than once, one after another), a repeated field's items, a
/// map's entries.
#[derive(Debug, Clone, Default)]
enum Slot<'a> {
    #[default]
    Absent,
    One(Value),
    Part(&'a [u8]),
    Parts(Vec<u8>),
    List(Vec<Value>),
    Entries(Map<String, Value>),
}

impl<'a> Slot<'a> {
    fn push(&mut self, v: Value) {
        match self {
            Slot::List(items) => items.push(v),
            _ => *self = Slot::List(vec![v]),
        }
    }

    fn insert(&mut self, k: String, v: Value) {
        match self {
            Slot::Entries(m) => {
                m.insert(k, v);
            }
            _ => {
                let mut m = Map::new();
                m.insert(k, v);
                *self = Slot::Entries(m);
            }
        }
    }

    /// Another occurrence `b` of a singular message. Written more than once, each must be a
    /// whole message of its own: one cut short is not completed by the bytes of the next.
    fn merge(&mut self, b: &'a [u8]) -> Result<(), JsonError> {
        match self {
            Slot::Part(first) => {
                whole(first)?;
                whole(b)?;
                *self = Slot::Parts([*first, b].concat());
            }
            Slot::Parts(all) => {
                whole(b)?;
                all.extend_from_slice(b);
            }
            _ => *self = Slot::Part(b),
        }
        Ok(())
    }
}

/// `bytes` are whole fields, one after another: each tag with all its value.
fn whole(bytes: &[u8]) -> Result<(), JsonError> {
    let mut r = Reader::new(bytes);
    while !r.done() {
        let tag = r.varint()?;
        if tag >> 3 == 0 {
            return Err(bad("a field numbered 0"));
        }
        r.skip((tag & 7) as u8, tag >> 3, 0)?;
    }
    Ok(())
}

fn number(f: f64) -> Value {
    Number::from_f64(f).map_or(Value::Null, Value::Number)
}

/// A well-known type's value, from its fields as they were read.
///
/// A `Timestamp` or `Duration` its JSON mapping has no form for (an instant outside the years 1
/// to 9999, `nanos` past its range, a `Duration` of two signs or past 10,000 years) is the
/// message it is, its `seconds` and `nanos`. Google's parsers read such a value, and only their
/// JSON printers refuse it; no `timestamptz` or `string` column takes an object, so the spec's
/// `schema` decides, as for any value that does not fit its column, and one record does not
/// fail every run that reaches it.
fn well_known(wkt: Wkt, mut fields: Map<String, Value>) -> Value {
    let int = |fields: &Map<String, Value>, name: &str| {
        fields.get(name).and_then(Value::as_i64).unwrap_or(0)
    };
    match wkt {
        Wkt::None => Value::Object(fields),
        Wkt::Timestamp => {
            let (s, n) = (int(&fields, "seconds"), int(&fields, "nanos"));
            // 0001-01-01T00:00:00Z to 9999-12-31T23:59:59Z, as Timestamp allows.
            if !(-62_135_596_800..=253_402_300_799).contains(&s) || !(0..=999_999_999).contains(&n)
            {
                return Value::Object(fields);
            }
            crate::avro::instant(i128::from(s) * 1_000_000_000 + i128::from(n))
        }
        Wkt::Duration => {
            let (s, n) = (int(&fields, "seconds"), int(&fields, "nanos"));
            if s.unsigned_abs() > 315_576_000_000
                || n.unsigned_abs() > 999_999_999
                || (s != 0 && n != 0 && (s < 0) != (n < 0))
            {
                return Value::Object(fields);
            }
            Value::String(duration(s, n))
        }
        Wkt::Wrapper => fields.remove("value").unwrap_or(Value::Null),
        Wkt::Struct => fields
            .remove("fields")
            .unwrap_or_else(|| Value::Object(Map::new())),
        Wkt::ListValue => fields
            .remove("values")
            .unwrap_or_else(|| Value::Array(Vec::new())),
        // The member of `kind` it holds; `null_value` and none are null.
        Wkt::Value => {
            let held = [
                "number_value",
                "string_value",
                "bool_value",
                "struct_value",
                "list_value",
            ]
            .into_iter()
            .find_map(|k| fields.remove(k).filter(|v| !v.is_null()));
            held.unwrap_or(Value::Null)
        }
    }
}

/// A Duration as its JSON mapping writes it: seconds, with 3, 6 or 9 digits of fraction when it
/// has one, and `s`.
fn duration(s: i64, n: i64) -> String {
    let sign = if s < 0 || n < 0 { "-" } else { "" };
    let (s, n) = (s.unsigned_abs(), n.unsigned_abs());
    if n == 0 {
        return format!("{sign}{s}s");
    }
    let frac = if n % 1_000_000 == 0 {
        format!("{:03}", n / 1_000_000)
    } else if n % 1_000 == 0 {
        format!("{:06}", n / 1_000)
    } else {
        format!("{n:09}")
    };
    format!("{sign}{s}.{frac}s")
}

/// The message indexes at the start of a Confluent-framed Protobuf payload: a zigzag varint
/// count, then as many zigzag varint indexes; a count of 0 alone is the file's first message.
fn message_indexes(r: &mut Reader) -> Result<Vec<usize>, JsonError> {
    let zigzag = |v: u64| ((v >> 1) as i64) ^ -((v & 1) as i64);
    let n = zigzag(r.varint()?);
    if n == 0 {
        return Ok(vec![0]);
    }
    if !(1..=MOST_INDEXES as i64).contains(&n) {
        return Err(bad(format!(
            "the payload begins with {n} message indexes: is the topic written by a \
             Protobuf serializer of a registry's wire format?"
        )));
    }
    (0..n)
        .map(|_| {
            let i = zigzag(r.varint()?);
            usize::try_from(i).map_err(|_| bad(format!("a message index of {i}")))
        })
        .collect()
}

/// What a record has decoded to so far, and the most it may.
struct Budget {
    values: u64,
    text: u64,
    most_values: u64,
    most_text: u64,
    len: usize,
    per_byte: u32,
}

impl Budget {
    /// A record whose payload is `len` bytes, at `per_byte` values a byte
    /// ([`crate::cap::registered`]).
    fn for_payload(len: usize, per_byte: u32) -> Self {
        let (most_values, most_text) =
            crate::cap::registered(len, per_byte, MOST_VALUES, MOST_TEXT);
        Budget {
            values: 0,
            text: 0,
            most_values,
            most_text,
            len,
            per_byte,
        }
    }

    fn value(&mut self) -> Result<(), JsonError> {
        self.values += 1;
        if self.values > self.most_values {
            return Err(bad(format!(
                "a message of more than {} values{}",
                self.most_values,
                crate::cap::held(self.len, self.per_byte, self.most_values, MOST_VALUES)
            )));
        }
        Ok(())
    }

    fn text(&mut self, n: usize) -> Result<(), JsonError> {
        self.text += n as u64;
        if self.text > self.most_text {
            return Err(bad(format!(
                "a message of more than {} bytes of text{}",
                self.most_text,
                crate::cap::held(self.len, self.per_byte, self.most_text, MOST_TEXT)
            )));
        }
        Ok(())
    }
}

struct Reader<'a> {
    b: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn new(b: &'a [u8]) -> Self {
        Reader { b, at: 0 }
    }

    fn done(&self) -> bool {
        self.at >= self.b.len()
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], JsonError> {
        let end = self
            .at
            .checked_add(n)
            .filter(|e| *e <= self.b.len())
            .ok_or_else(|| bad("the message ends inside a field"))?;
        let s = &self.b[self.at..end];
        self.at = end;
        Ok(s)
    }

    fn varint(&mut self) -> Result<u64, JsonError> {
        let mut v = 0u64;
        for i in 0..10 {
            let b = self.take(1)?[0];
            if i == 9 && b > 1 {
                return Err(bad("a varint past 64 bits"));
            }
            v |= u64::from(b & 0x7f) << (7 * i);
            if b & 0x80 == 0 {
                return Ok(v);
            }
        }
        Err(bad("a varint past 64 bits"))
    }

    fn fixed32(&mut self) -> Result<u32, JsonError> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn fixed64(&mut self) -> Result<u64, JsonError> {
        let b = self.take(8)?;
        Ok(u64::from_le_bytes(b.try_into().expect("eight bytes")))
    }

    fn delimited(&mut self) -> Result<&'a [u8], JsonError> {
        let n = self.varint()?;
        let n = usize::try_from(n).map_err(|_| bad("a length past this machine's"))?;
        self.take(n)
    }

    /// Past a field of an unknown number, or written with another wire type; a group, to its end.
    fn skip(&mut self, wire: u8, number: u64, depth: usize) -> Result<(), JsonError> {
        match wire {
            0 => {
                self.varint()?;
            }
            1 => {
                self.take(8)?;
            }
            2 => {
                self.delimited()?;
            }
            5 => {
                self.take(4)?;
            }
            3 => {
                if depth >= MOST_DEPTH {
                    return Err(bad(format!("groups nested past {MOST_DEPTH} levels")));
                }
                loop {
                    let tag = self.varint()?;
                    let (n, w) = (tag >> 3, (tag & 7) as u8);
                    if n == 0 {
                        return Err(bad("a field numbered 0"));
                    }
                    if w == 4 {
                        if n != number {
                            return Err(bad("a group that ends with another's number"));
                        }
                        return Ok(());
                    }
                    self.skip(w, n, depth + 1)?;
                }
            }
            4 => return Err(bad("a group's end with no start")),
            w => return Err(bad(format!("wire type {w}, which protobuf has none of"))),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What an encoder writes, for these tests: tags, varints, lengths.
    #[derive(Default)]
    struct Enc(Vec<u8>);

    impl Enc {
        fn varint(mut self, mut v: u64) -> Self {
            loop {
                let b = (v & 0x7f) as u8;
                v >>= 7;
                if v == 0 {
                    self.0.push(b);
                    return self;
                }
                self.0.push(b | 0x80);
            }
        }
        fn tag(self, number: u64, wire: u64) -> Self {
            self.varint(number << 3 | wire)
        }
        fn bytes(self, number: u64, b: &[u8]) -> Self {
            let mut s = self.tag(number, 2).varint(b.len() as u64);
            s.0.extend_from_slice(b);
            s
        }
        fn fixed64(mut self, number: u64, v: u64) -> Self {
            self = self.tag(number, 1);
            self.0.extend_from_slice(&v.to_le_bytes());
            self
        }
        fn fixed32(mut self, number: u64, v: u32) -> Self {
            self = self.tag(number, 5);
            self.0.extend_from_slice(&v.to_le_bytes());
            self
        }
    }

    fn first(schema: &ProtoSchema, body: &[u8]) -> Value {
        let mut framed = vec![0];
        framed.extend_from_slice(body);
        schema.decode_registered(&framed).unwrap().1
    }

    /// Why `payload` is refused (never the value, which may be millions long, if it is not).
    fn refused(schema: &ProtoSchema, payload: &[u8]) -> String {
        match schema.decode_registered(payload) {
            Ok(_) => panic!("decoded"),
            Err(e) => e.to_string(),
        }
    }

    #[test]
    fn a_proto3_message_reads_with_its_defaults_and_its_presence() {
        let s = ProtoSchema::parse(
            r#"
            // A comment, /* and another */
            syntax = "proto3";
            package shop.v1;
            import "google/protobuf/timestamp.proto";
            option java_package = "com.example";
            message Order {
              int64 id = 1;
              string sku = 2 [deprecated = true];
              optional int32 qty = 3;
              Status status = 4;
              enum Status { NEW = 0; SHIPPED = 1; }
              Item item = 5;
              repeated string tags = 6;
              map<string, int64> counts = 7;
              google.protobuf.Timestamp at = 8;
              oneof pay { string card = 9; string iban = 10; }
              bytes blob = 11;
              sint64 delta = 12;
              double price = 13;
              float ratio = 14;
              bool rush = 15;
              reserved 20 to 30;
            }
            message Item { string name = 1; }
            "#,
            &[],
        )
        .unwrap();
        // Nothing written: every field is its default, or null where it has presence.
        assert_eq!(
            first(&s, &[]),
            serde_json::json!({
                "id": 0, "sku": "", "qty": null, "status": "NEW", "item": null, "tags": [],
                "counts": {}, "at": null, "card": null, "iban": null, "blob": "", "delta": 0,
                "price": 0.0, "ratio": 0.0, "rush": false,
            })
        );
        let entry = Enc::default().bytes(1, b"a").tag(2, 0).varint(3).0;
        let at = Enc::default()
            .tag(1, 0)
            .varint(1_700_000_000)
            .tag(2, 0)
            .varint(5)
            .0;
        let body = Enc::default()
            .tag(1, 0)
            .varint(u64::MAX) // -1 as an int64
            .bytes(2, b"S-1")
            .tag(3, 0)
            .varint(0) // set, to its default
            .tag(4, 0)
            .varint(1)
            .bytes(5, &Enc::default().bytes(1, b"pen").0)
            .bytes(6, b"x")
            .bytes(6, b"y")
            .bytes(7, &entry)
            .bytes(8, &at)
            .bytes(9, b"4111")
            .bytes(10, b"DE89") // the oneof's last member written is the one it holds
            .bytes(11, &[0xff, 0])
            .tag(12, 0)
            .varint(3) // zigzag: -2
            .fixed64(13, 2.5f64.to_bits())
            .fixed32(14, 0.1f32.to_bits())
            .tag(15, 0)
            .varint(1)
            .tag(99, 0)
            .varint(7) // unknown: read past
            .0;
        assert_eq!(
            first(&s, &body),
            serde_json::json!({
                "id": -1, "sku": "S-1", "qty": 0, "status": "SHIPPED", "item": {"name": "pen"},
                "tags": ["x", "y"], "counts": {"a": 3}, "at": "2023-11-14T22:13:20.000000005Z",
                "card": null, "iban": "DE89", "blob": "/wA=", "delta": -2, "price": 2.5,
                "ratio": 0.1, "rush": true,
            })
        );
        assert_eq!(s.name_at(&[0]), Some("shop.v1.Order"));
        assert_eq!(
            s.declared(&[0]),
            Declared::Record(
                [
                    ("id", Declared::Scalar(ColumnType::Int64)),
                    ("sku", Declared::Scalar(ColumnType::String)),
                    ("qty", Declared::Scalar(ColumnType::Int64)),
                    ("status", Declared::Scalar(ColumnType::String)),
                    (
                        "item",
                        Declared::Record(vec![(
                            "name".into(),
                            Declared::Scalar(ColumnType::String)
                        )])
                    ),
                    ("tags", Declared::Array),
                    ("counts", Declared::Object),
                    ("at", Declared::Scalar(ColumnType::TimestampTz)),
                    ("card", Declared::Scalar(ColumnType::String)),
                    ("iban", Declared::Scalar(ColumnType::String)),
                    ("blob", Declared::Scalar(ColumnType::Binary)),
                    ("delta", Declared::Scalar(ColumnType::Int64)),
                    ("price", Declared::Scalar(ColumnType::Float64)),
                    ("ratio", Declared::Scalar(ColumnType::Float64)),
                    ("rush", Declared::Scalar(ColumnType::Bool)),
                ]
                .into_iter()
                .map(|(n, d)| (n.to_string(), d))
                .collect()
            )
        );
    }

    #[test]
    fn a_proto2_string_that_is_not_utf8_is_read_as_googles_parsers_read_it() {
        // Google's parsers take a proto2 file's `string` whatever its bytes (Java reads each
        // sequence that is no character as U+FFFD), and refuse a proto3 file's that is not
        // UTF-8. Each message by its own file's syntax: a proto3 file's field of a proto2
        // file's message.
        let two = "syntax = \"proto2\"; message P { optional string s = 1; \
                   repeated string r = 2; map<string, string> m = 3; }";
        let s = ProtoSchema::parse(
            "syntax = \"proto3\"; import \"two.proto\"; message Q { string s = 1; P p = 2; }",
            &[("two.proto".to_string(), two.to_string())],
        )
        .unwrap();
        let bad = b"a\xffb\xc3";
        let entry = Enc::default().bytes(1, b"k\xff").bytes(2, "é".as_bytes()).0;
        let p = Enc::default()
            .bytes(1, bad)
            .bytes(2, b"ok")
            .bytes(2, b"\x80")
            .bytes(3, &entry)
            .0;
        assert_eq!(
            first(&s, &Enc::default().bytes(1, "é".as_bytes()).bytes(2, &p).0),
            serde_json::json!({
                "s": "é",
                "p": {"s": "a\u{FFFD}b\u{FFFD}", "r": ["ok", "\u{FFFD}"], "m": {"k\u{FFFD}": "é"}}
            })
        );
        let e = refused(&s, &[&[0][..], &Enc::default().bytes(1, bad).0].concat());
        assert!(e.contains("a proto3 string that is not UTF-8"), "{e}");
    }

    #[test]
    fn an_import_listed_twice_is_refused_as_protoc_refuses_it() {
        let one = (
            "one.proto".to_string(),
            "syntax = \"proto3\"; message A {}".to_string(),
        );
        let e = ProtoSchema::parse(
            "syntax = \"proto3\";\nimport \"one.proto\";\nimport public \"one.proto\";\n\
             message B { A a = 1; }",
            std::slice::from_ref(&one),
        )
        .unwrap_err()
        .to_string();
        assert!(
            e.contains("line 3: import \"one.proto\" is listed twice"),
            "{e}"
        );
        // Imported by two files, it is read once.
        let two = (
            "two.proto".to_string(),
            "syntax = \"proto3\"; import \"one.proto\"; message C { A a = 1; }".to_string(),
        );
        ProtoSchema::parse(
            "syntax = \"proto3\"; import \"one.proto\"; import \"two.proto\"; \
             message B { A a = 1; C c = 2; }",
            &[one, two],
        )
        .unwrap();
    }

    #[test]
    fn a_proto2_field_has_presence_and_numbers_may_be_packed_or_not() {
        let s = ProtoSchema::parse(
            "syntax = \"proto2\"; message M { optional int32 a = 1; required string b = 2; \
             repeated int32 c = 3 [packed = true]; repeated sint32 d = 4; }",
            &[],
        )
        .unwrap();
        assert_eq!(
            first(&s, &[]),
            serde_json::json!({"a": null, "b": null, "c": [], "d": []})
        );
        // `c` packed, `d` not, as either may be read whatever the file says.
        let packed = Enc::default().varint(1).varint(300).varint(u64::MAX).0;
        let body = Enc::default()
            .bytes(3, &packed)
            .tag(4, 0)
            .varint(1)
            .tag(4, 0)
            .varint(4)
            .0;
        assert_eq!(
            first(&s, &body),
            serde_json::json!({"a": null, "b": null, "c": [1, 300, -1], "d": [-1, 2]})
        );
    }

    #[test]
    fn message_indexes_name_a_nested_message_and_a_singular_message_merges() {
        let s = ProtoSchema::parse(
            "syntax = \"proto3\"; message A { int32 x = 1; } \
             message B { map<string, string> m = 1; message C { int32 y = 1; int32 z = 2; A a = 3; } }",
            &[],
        )
        .unwrap();
        // [1, 0]: B, then the first message it declares, C. The map's entry, which the text
        // does not declare, is not counted, as Confluent's Java deserializer reads the text.
        let mut framed = Enc::default().varint(4).varint(2).varint(0).0;
        let a1 = Enc::default().tag(1, 0).varint(5).0;
        framed.extend(
            Enc::default()
                .tag(1, 0)
                .varint(7)
                .bytes(3, &a1)
                .tag(2, 0)
                .varint(8)
                .bytes(3, &[])
                .0,
        );
        let (path, v) = s.decode_registered(&framed).unwrap();
        assert_eq!(path, [1, 0]);
        assert_eq!(v, serde_json::json!({"y": 7, "z": 8, "a": {"x": 5}}));
        assert_eq!(s.name_at(&[1, 0]), Some("B.C"));
        assert_eq!(s.name_at(&[1, 1]), None);
        let e = refused(&s, &Enc::default().varint(2).varint(4).0);
        assert!(e.contains("[2] name no message"), "{e}");
    }

    #[test]
    fn names_resolve_from_the_innermost_scope_out_and_by_their_full_name() {
        let s = ProtoSchema::parse(
            "syntax = \"proto3\"; package a.b; \
             message Kind { int32 outer = 1; } \
             message M { message Kind { int32 inner = 1; } Kind k = 1; .a.b.Kind o = 2; b.Kind p = 3; }",
            &[],
        )
        .unwrap();
        let k = Enc::default().tag(1, 0).varint(1).0;
        // The message index 0 is the file's first message, `Kind`.
        assert_eq!(first(&s, &[]), serde_json::json!({"outer": 0}));
        // The message index 1 is M.
        let mut framed = Enc::default().varint(2).varint(2).0;
        framed.extend(Enc::default().bytes(1, &k).bytes(2, &k).bytes(3, &k).0);
        let (_, v) = s.decode_registered(&framed).unwrap();
        assert_eq!(
            v,
            serde_json::json!({"k": {"inner": 1}, "o": {"outer": 1}, "p": {"outer": 1}})
        );
        let e = ProtoSchema::parse("syntax = \"proto3\"; message M { Nope n = 1; }", &[])
            .unwrap_err()
            .to_string();
        assert!(e.contains("type `Nope`"), "{e}");
    }

    #[test]
    fn imports_come_from_the_references_or_are_ones_this_reader_knows() {
        let common = ("acme/common.proto".to_string(), "syntax = \"proto3\"; package acme; message Money { string currency = 1; int64 units = 2; }".to_string());
        let s = ProtoSchema::parse(
            "syntax = \"proto3\"; import \"acme/common.proto\"; import \"google/protobuf/wrappers.proto\"; \
             import \"google/protobuf/struct.proto\"; import \"google/protobuf/duration.proto\"; \
             message M { acme.Money total = 1; google.protobuf.Int64Value n = 2; \
               google.protobuf.Struct extra = 3; google.protobuf.Duration took = 4; \
               google.protobuf.Value any = 5; }",
            &[common],
        )
        .unwrap();
        let money = Enc::default().bytes(1, b"EUR").tag(2, 0).varint(3).0;
        let wrapped = Enc::default().tag(1, 0).varint(9).0;
        let number = Enc::default().fixed64(2, 1.5f64.to_bits()).0;
        let list = Enc::default()
            .bytes(1, &Enc::default().tag(4, 0).varint(1).0)
            .0;
        let entry = Enc::default()
            .bytes(1, b"k")
            .bytes(2, &Enc::default().bytes(6, &list).0)
            .0;
        let took = Enc::default()
            .tag(1, 0)
            .varint(1)
            .tag(2, 0)
            .varint(500_000_000)
            .0;
        let body = Enc::default()
            .bytes(1, &money)
            .bytes(2, &wrapped)
            .bytes(3, &Enc::default().bytes(1, &entry).0)
            .bytes(4, &took)
            .bytes(5, &number)
            .0;
        assert_eq!(
            first(&s, &body),
            serde_json::json!({
                "total": {"currency": "EUR", "units": 3}, "n": 9, "extra": {"k": [true]},
                "took": "1.500s", "any": 1.5,
            })
        );
        let d = s.declared(&[0]);
        let Declared::Record(fields) = d else {
            panic!("{d:?}")
        };
        assert_eq!(fields[1].1, Declared::Scalar(ColumnType::Int64));
        assert_eq!(fields[2].1, Declared::Object);
        assert_eq!(fields[3].1, Declared::Scalar(ColumnType::String));
        assert_eq!(fields[4].1, Declared::Open);
        let e = ProtoSchema::parse(
            "syntax = \"proto3\"; import \"acme/missing.proto\"; message M {}",
            &[],
        )
        .unwrap_err()
        .to_string();
        assert!(e.contains("`acme/missing.proto`"), "{e}");
    }

    #[test]
    fn a_file_that_declares_nothing_and_re_exports_another_reads_as_that_file() {
        let common = (
            "acme/common.proto".to_string(),
            "syntax = \"proto3\"; package acme; message Money { string currency = 1; } \
             message Note { string text = 1; }"
                .to_string(),
        );
        // As Confluent's registry keeps a schema whose message another file declares.
        let s = ProtoSchema::parse(
            "syntax = \"proto3\"; import public \"acme/common.proto\"; \
             import \"confluent/meta.proto\"; \
             option (confluent.file_meta).params = { key: \"a\" value: \"b\" };",
            std::slice::from_ref(&common),
        )
        .unwrap();
        assert_eq!(s.name_at(&[1]), Some("acme.Note"));
        let (path, v) = s.decode_registered(&[2, 2, 0x0a, 1, b'x']).unwrap();
        assert_eq!((path, v), (vec![1], serde_json::json!({"text": "x"})));
        // The re-exported file read first by another name (the registry gave both names the
        // same file) is still the one whose messages a record's indexes count.
        let same = vec![
            ("confluent/meta.proto".to_string(), common.1.clone()),
            common.clone(),
        ];
        let s = ProtoSchema::parse(
            "syntax = \"proto3\"; import \"confluent/meta.proto\"; \
             import public \"acme/common.proto\";",
            &same,
        )
        .unwrap();
        assert_eq!(s.name_at(&[1]), Some("acme.Note"));
        // Not one: a file that declares something, or imports another file too.
        for text in [
            "syntax = \"proto3\"; import public \"acme/common.proto\"; \
             import \"google/protobuf/empty.proto\";",
            "syntax = \"proto3\"; import public \"acme/common.proto\"; \
             service S { rpc Do (acme.Money) returns (acme.Money); }",
        ] {
            let e = ProtoSchema::parse(text, std::slice::from_ref(&common))
                .unwrap_err()
                .to_string();
            assert!(e.contains("declares no message"), "{text}: {e}");
        }
    }

    #[test]
    fn what_this_reader_does_not_take_is_refused_by_name() {
        for (text, says) in [
            ("edition = \"2023\"; message M {}", "edition"),
            (
                "syntax = \"proto2\"; message M { optional group G = 1 { optional int32 a = 2; } }",
                "group",
            ),
            (
                "syntax = \"proto3\"; message M { int32 a = 1; int32 b = 1; }",
                "used twice",
            ),
            (
                "syntax = \"proto3\"; message M { int32 a = 0; }",
                "field number 0",
            ),
            (
                "syntax = \"proto3\"; message M { map<double, int32> m = 1; }",
                "keyed by",
            ),
            (
                "syntax = \"proto3\"; message M { int32 a = 1; ",
                "ends inside message",
            ),
            ("syntax = \"proto3\"; /* open", "never closed"),
            (
                "syntax = \"proto3\"; message M { option x = 1 }",
                "line 1: `;` was expected",
            ),
            ("syntax = \"proto3\";", "declares no message"),
            (
                "syntax = \"proto3\"; message M {} message M {}",
                "declared twice",
            ),
        ] {
            let e = ProtoSchema::parse(text, &[]).unwrap_err().to_string();
            assert!(e.contains(says), "{text}: {e}");
        }
        // A file is read to bounds: its messages nested, its tokens.
        let deep = format!(
            "syntax = \"proto3\"; {}{}",
            "message M { ".repeat(MOST_NESTING + 1),
            "}".repeat(MOST_NESTING + 1)
        );
        let e = ProtoSchema::parse(&deep, &[]).unwrap_err().to_string();
        assert!(e.contains("nested past 100 levels"), "{e}");
        let e = ProtoSchema::parse(&";".repeat(MOST_TOKENS + 1), &[])
            .unwrap_err()
            .to_string();
        assert!(e.contains("more than 1048576 tokens"), "{e}");
        // As many as it may hold is read, whatever follows the last that is not a token.
        let head = "syntax = \"proto3\"; message M {}";
        let full = format!("{head}{} // the end\n\n", ";".repeat(MOST_TOKENS - 8));
        assert_eq!(lex(&full).unwrap().len(), MOST_TOKENS);
        ProtoSchema::parse(&full, &[]).unwrap();
        let e = ProtoSchema::parse(&format!("{full};"), &[])
            .unwrap_err()
            .to_string();
        assert!(e.contains("line 3: more than 1048576 tokens"), "{e}");
        // Its messages and enums, counted across the files it imports as they are read.
        let many = |n: usize, at: usize| -> String {
            (at..at + n)
                .map(|i| format!("message M{i} {{}} "))
                .collect()
        };
        let half = MOST_TYPES / 2;
        let imported = format!("syntax = \"proto3\"; enum E {{ Z = 0; }} {}", many(half, 0));
        let root = format!(
            "syntax = \"proto3\"; import \"a.proto\"; {}",
            many(half, half)
        );
        let e = ProtoSchema::parse(&root, &[("a.proto".into(), imported)])
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("`a.proto`, line 1: more than 65536 messages and enums"),
            "{e}"
        );
        // A `map` field's entry is a message, counted as it is read.
        let maps = format!(
            "syntax = \"proto3\"; message A {{ {}}}",
            "map<int32, int32> m = 1; ".repeat(MOST_TYPES)
        );
        let e = ProtoSchema::parse(&maps, &[]).unwrap_err().to_string();
        assert!(
            e.contains("the schema, line 1: more than 65536 messages and enums"),
            "{e}"
        );
        // As deep as a record may nest is read, and its deepest message is a record's.
        let deep = format!(
            "syntax = \"proto3\"; {}{}",
            "message M { ".repeat(MOST_NESTING),
            "}".repeat(MOST_NESTING)
        );
        let s = ProtoSchema::parse(&deep, &[]).unwrap();
        let body = [&[0xc8, 0x01][..], &[0; MOST_NESTING]].concat();
        let (path, v) = s.decode_registered(&body).unwrap();
        assert_eq!((path.len(), v), (MOST_NESTING, serde_json::json!({})));
    }

    #[test]
    fn a_schema_brings_at_most_its_number_of_files_however_many_names_they_have() {
        let file = |i: usize| format!("syntax = \"proto3\"; message M{i} {{}}");
        let import = |names: &[String]| {
            names
                .iter()
                .map(|n| format!("import \"{n}\"; "))
                .collect::<String>()
        };
        // The root and 255 files it imports: as many as a schema may bring.
        let names: Vec<String> = (1..MOST_PROTO_FILES)
            .map(|i| format!("f{i}.proto"))
            .collect();
        let mut imports: Vec<(String, String)> = names
            .iter()
            .zip(1..)
            .map(|(n, i)| (n.clone(), file(i)))
            .collect();
        // One of them again, by another name (two references to one subject's version): the
        // same file, not one more.
        let mut all = names.clone();
        all.push("again.proto".into());
        imports.push(("again.proto".into(), file(1)));
        let root = format!("{}{}", import(&all), file(0));
        let s = ProtoSchema::parse(&root, &imports).unwrap();
        assert_eq!(s.name_at(&[0]), Some("M0"));
        // One file more is refused.
        all.push("more.proto".into());
        imports.push(("more.proto".into(), file(MOST_PROTO_FILES)));
        let root = format!("{}{}", import(&all), file(0));
        let e = ProtoSchema::parse(&root, &imports).unwrap_err().to_string();
        assert!(e.contains("its imports are more than 256 files"), "{e}");
    }

    #[test]
    fn a_schema_declaring_more_fields_than_it_may_is_refused_as_it_is_read() {
        // A field is 5 tokens, so a file holds about 200,000 of them: six files cross the cap,
        // the last in its middle, before every file is read.
        let file = |m: usize| {
            format!(
                "syntax = \"proto3\"; message M{m} {{ {}}}",
                "a b=1; ".repeat(190_000)
            )
        };
        let names = ["a.proto", "b.proto", "c.proto", "d.proto", "e.proto"];
        let imports: Vec<(String, String)> = names
            .iter()
            .enumerate()
            .map(|(i, n)| (n.to_string(), file(i + 1)))
            .collect();
        let root = format!(
            "{} {}",
            names.map(|n| format!("import \"{n}\";")).join(" "),
            file(0)
        );
        let e = ProtoSchema::parse(&root, &imports).unwrap_err().to_string();
        assert!(
            e.contains("`e.proto`, line 1: more than 1048576 fields"),
            "{e}"
        );
        // Five of them are read: the cap is what refuses the sixth.
        let e = ProtoSchema::parse(&root, &imports[..4])
            .unwrap_err()
            .to_string();
        assert!(e.contains("e.proto"), "{e}");
        assert!(!e.contains("fields"), "{e}");
    }

    #[test]
    fn a_wide_message_within_itself_holds_only_what_its_bytes_write() {
        // A message of 200,000 fields, the first itself, written 98 levels deep in under 300
        // bytes. Each level holds the fields its bytes write (one), not a place for each of the
        // 200,000 while the level within it is read; the deepest is refused as its defaults
        // are counted. (It peaks under 100 MB; holding a place for each, it took some 650 MB.)
        let fields: String = (2..=200_000)
            .map(|i| format!("int32 f{i} = {i}; "))
            .collect();
        let s = ProtoSchema::parse(
            &format!("syntax = \"proto3\"; message M {{ M m = 1; {fields}}}"),
            &[],
        )
        .unwrap();
        let mut body = Vec::new();
        for _ in 0..98 {
            body = Enc::default().bytes(1, &body).0;
        }
        let mut framed = vec![0];
        framed.extend_from_slice(&body);
        assert!(framed.len() < 300, "{}", framed.len());
        let e = refused(&s, &framed);
        assert!(e.contains("a message of more than 65536 values"), "{e}");
        // Fewer fields than the floor read, each level its defaults.
        let s = ProtoSchema::parse(
            "syntax = \"proto3\"; message M { M m = 1; int32 n = 2; }",
            &[],
        )
        .unwrap();
        let v = first(&s, &body);
        let mut level = &v;
        for _ in 0..98 {
            assert_eq!(level["n"], serde_json::json!(0));
            level = &level["m"];
        }
        assert_eq!(level, &serde_json::json!({"m": null, "n": 0}));
    }

    #[test]
    fn googles_api_and_type_files_need_no_reference() {
        let s = ProtoSchema::parse(
            "syntax = \"proto3\"; import \"google/protobuf/api.proto\";
             message R { google.protobuf.Api api = 1; google.protobuf.Type type = 2; }",
            &[],
        )
        .unwrap();
        // An `Api` and a `Type` Google's own Python library wrote (`SerializeToString`), each
        // a field of `R`.
        let body: [u8; 121] = [
            10, 78, 10, 11, 115, 104, 111, 112, 46, 79, 114, 100, 101, 114, 115, 18, 35, 10, 3, 71,
            101, 116, 18, 26, 116, 121, 112, 101, 46, 103, 111, 111, 103, 108, 101, 97, 112, 105,
            115, 46, 99, 111, 109, 47, 115, 104, 111, 112, 46, 81, 40, 1, 34, 2, 118, 49, 42, 12,
            10, 10, 115, 104, 111, 112, 46, 112, 114, 111, 116, 111, 50, 6, 10, 1, 109, 18, 1, 114,
            56, 1, 18, 39, 10, 6, 115, 104, 111, 112, 46, 81, 18, 14, 8, 14, 16, 3, 24, 3, 34, 4,
            116, 97, 103, 115, 64, 1, 34, 11, 10, 1, 111, 18, 6, 10, 1, 116, 18, 1, 1, 48, 2,
        ];
        assert_eq!(
            first(&s, &body),
            serde_json::json!({
                "api": {
                    "name": "shop.Orders",
                    "methods": [{
                        "name": "Get", "request_type_url": "type.googleapis.com/shop.Q",
                        "request_streaming": false, "response_type_url": "",
                        "response_streaming": true, "options": [], "syntax": "SYNTAX_PROTO2",
                        "edition": ""
                    }],
                    "options": [], "version": "v1",
                    "source_context": {"file_name": "shop.proto"},
                    "mixins": [{"name": "m", "root": "r"}],
                    "syntax": "SYNTAX_PROTO3", "edition": ""
                },
                "type": {
                    "name": "shop.Q",
                    "fields": [{
                        "kind": "TYPE_ENUM", "cardinality": "CARDINALITY_REPEATED", "number": 3,
                        "name": "tags", "type_url": "", "oneof_index": 0, "packed": true,
                        "options": [], "json_name": "", "default_value": ""
                    }],
                    "oneofs": [],
                    "options": [{"name": "o", "value": {"type_url": "t", "value": "AQ=="}}],
                    "source_context": null, "syntax": "SYNTAX_EDITIONS", "edition": ""
                }
            })
        );
        // `descriptor.proto` is known for the options a file extends from it, not its types.
        let e = ProtoSchema::parse(
            "syntax = \"proto3\"; import \"google/protobuf/descriptor.proto\";
             message R { google.protobuf.FileDescriptorProto file = 1; }",
            &[],
        )
        .unwrap_err()
        .to_string();
        assert!(e.contains("FileDescriptorProto"), "{e}");
        // Nor is the rest of `google/type`, which the schema's references must give.
        let e = ProtoSchema::parse(
            "syntax = \"proto3\"; import \"google/type/color.proto\"; message R {}",
            &[],
        )
        .unwrap_err()
        .to_string();
        assert!(
            e.contains("imports `google/type/color.proto`, which the registry gave no reference"),
            "{e}"
        );
    }

    #[test]
    fn options_services_and_extensions_are_read_past() {
        let s = ProtoSchema::parse(
            r#"syntax = "proto2";
            import "google/protobuf/descriptor.proto";
            import "confluent/meta.proto";
            option (confluent.file_meta) = { doc: "x", params: [{ key: "a" value: "b" }] };
            extend google.protobuf.FieldOptions { optional string pii = 50000; }
            service Shop { rpc Buy (M) returns (M) { option idempotency_level = IDEMPOTENT; } }
            message M {
              option (confluent.message_meta).doc = "m";
              extensions 100 to 200;
              optional string a = 1 [(pii) = "yes", default = "z"];
              enum E { option allow_alias = true; X = 0; Y = 0; Z = 1; reserved 5 to 9; }
              optional E e = 2;
            }"#,
            &[],
        )
        .unwrap();
        let body = Enc::default().bytes(1, b"q").tag(2, 0).varint(1).0;
        assert_eq!(first(&s, &body), serde_json::json!({"a": "q", "e": "Z"}));
    }

    #[test]
    fn a_hostile_payload_is_refused_within_bounds() {
        let s = ProtoSchema::parse(
            "syntax = \"proto3\"; message M { M m = 1; repeated M ms = 2; int32 a = 3; \
             int32 b = 4; int32 c = 5; }",
            &[],
        )
        .unwrap();
        // Nested past the depth a parser goes to.
        let mut body = Vec::new();
        for _ in 0..200 {
            body = Enc::default().bytes(1, &body).0;
        }
        let e = refused(&s, &[&[0][..], &body].concat());
        assert!(e.contains("nested past"), "{e}");
        // Millions of empty messages, each of five values: two bytes each.
        let empty = Enc::default().bytes(2, &[]).0;
        let body: Vec<u8> = std::iter::repeat(empty).take(1_000_000).flatten().collect();
        let e = refused(&s, &[&[0][..], &body].concat());
        assert!(e.contains("more than 4194304 values"), "{e}");
        // The ceiling is no setting's, so none is named.
        assert!(!e.contains("values_per_byte"), "{e}");
        // Far fewer, refused for the payload's length (64 values a byte, at least 65536), which
        // the ceiling above would read: 4,000 empty messages of 141 values each, 2 bytes each.
        let fields: String = (2..=140).map(|i| format!("int32 f{i} = {i}; ")).collect();
        let wide = ProtoSchema::parse(
            &format!("syntax = \"proto3\"; message W {{ repeated W ws = 1; {fields}}}"),
            &[],
        )
        .unwrap();
        let empties = |n: usize| -> Vec<u8> {
            let body: Vec<u8> = std::iter::repeat(Enc::default().bytes(1, &[]).0)
                .take(n)
                .flatten()
                .collect();
            [&[0][..], &body].concat()
        };
        let payload = empties(4_000);
        let e = refused(&wide, &payload);
        let most = 64 * payload.len();
        assert!(e.contains(&format!("more than {most} values")), "{e}");
        // Named with the setting that held it. Raised, the same record is read: messages of a
        // wide type, a field or two of each written, can want it.
        let held = |n: u32| {
            format!(
                "the most a record of {} bytes may decode to at \
                 `source.kafka.registry.values_per_byte: {n}`",
                payload.len()
            )
        };
        assert!(e.contains(&held(64)), "{e}");
        let wider = wide.clone().with_values_per_byte(128);
        assert_eq!(
            wider.decode_registered(&payload).unwrap().1["ws"]
                .as_array()
                .unwrap()
                .len(),
            4_000
        );
        // Four hundred of them are within the floor, which follows the setting too.
        assert!(wide.decode_registered(&empties(400)).is_ok());
        let e = refused(&wide.clone().with_values_per_byte(1), &empties(400));
        assert!(e.contains("more than 1024 values"), "{e}");
        // Text likewise, 1,024 bytes a byte (at least 1 MiB): a 3,000-character name copied
        // into 2,000 messages of 2 bytes each.
        let long = ProtoSchema::parse(
            &format!(
                "syntax = \"proto3\"; message L {{ repeated L ls = 1; int32 {} = 2; }}",
                "n".repeat(3000)
            ),
            &[],
        )
        .unwrap();
        let body: Vec<u8> = std::iter::repeat(Enc::default().bytes(1, &[]).0)
            .take(2_000)
            .flatten()
            .collect();
        let payload = [&[0][..], &body].concat();
        let e = refused(&long, &payload);
        let most = 1024 * payload.len();
        assert!(
            e.contains(&format!("more than {most} bytes of text")),
            "{e}"
        );
        assert!(
            e.contains("`source.kafka.registry.values_per_byte: 64`"),
            "{e}"
        );
        assert!(long
            .clone()
            .with_values_per_byte(128)
            .decode_registered(&payload)
            .is_ok());
        // Truncated, and a varint that does not end.
        for body in [vec![0, 0x0a, 5, 1], vec![0, 0x18, 0xff, 0xff]] {
            let e = refused(&s, &body);
            assert!(e.contains("ends inside"), "{e}");
        }
        let e = refused(
            &s,
            &[
                0, 0x18, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f,
            ],
        );
        assert!(e.contains("past 64 bits"), "{e}");
        // A message written twice, each part cut short, the next part's bytes completing it.
        let body = Enc::default().bytes(1, &[0x18]).bytes(1, &[0x07]).0;
        let e = refused(&s, &[&[0][..], &body].concat());
        assert!(e.contains("ends inside"), "{e}");
        // An index count no serializer writes.
        let e = refused(&s, &[0xfe, 0x01]);
        assert!(e.contains("message indexes"), "{e}");
        // Every type is declared once at most: a message within itself is an object.
        let Declared::Record(fields) = s.declared(&[0]) else {
            panic!()
        };
        assert_eq!(fields[0].1, Declared::Object);
    }

    /// A `Timestamp` or `Duration` its JSON mapping has no form for is the message it is, as
    /// Google's parsers read it (only their JSON printers refuse it): no `timestamptz` or
    /// `string` column takes an object, so the spec's `schema` decides what becomes of it, and
    /// one such record does not fail every run that reaches it.
    #[test]
    fn a_timestamp_or_duration_with_no_json_form_is_the_message_it_is() {
        let s = ProtoSchema::parse(
            "syntax = \"proto3\"; import \"google/protobuf/timestamp.proto\"; \
             import \"google/protobuf/duration.proto\"; \
             message M { google.protobuf.Timestamp t = 1; google.protobuf.Duration d = 2; }",
            &[],
        )
        .unwrap();
        let both = |t: &[u8], d: &[u8]| {
            first(
                &s,
                &[Enc::default().bytes(1, t).0, Enc::default().bytes(2, d).0].concat(),
            )
        };
        // Past the year 9999, and 1 second with nanos of -1: two signs, and nanos below 0.
        let far = Enc::default().tag(1, 0).varint(300_000_000_000).0;
        let mixed = Enc::default()
            .tag(1, 0)
            .varint(1)
            .tag(2, 0)
            .varint(u64::MAX)
            .0;
        assert_eq!(
            both(&far, &mixed),
            serde_json::json!({
                "t": {"seconds": 300_000_000_000_i64, "nanos": 0},
                "d": {"seconds": 1, "nanos": -1},
            })
        );
        // Before the year 1, and past 10,000 years.
        let early = Enc::default()
            .tag(1, 0)
            .varint((-62_135_596_801_i64) as u64)
            .0;
        let long = Enc::default().tag(1, 0).varint(315_576_000_001).0;
        assert_eq!(
            both(&early, &long),
            serde_json::json!({
                "t": {"seconds": -62_135_596_801_i64, "nanos": 0},
                "d": {"seconds": 315_576_000_001_i64, "nanos": 0},
            })
        );
        assert_eq!(
            both(&mixed, &far)["t"],
            serde_json::json!({"seconds": 1, "nanos": -1})
        );
        // Their bounds, and a value within them, have their JSON forms.
        let first_instant = Enc::default()
            .tag(1, 0)
            .varint((-62_135_596_800_i64) as u64)
            .0;
        let longest = Enc::default().tag(1, 0).varint(315_576_000_000).0;
        assert_eq!(
            both(&first_instant, &longest),
            serde_json::json!({"t": "0001-01-01T00:00:00Z", "d": "315576000000s"})
        );
        let half = Enc::default()
            .tag(1, 0)
            .varint(1)
            .tag(2, 0)
            .varint(500_000_000)
            .0;
        assert_eq!(
            both(&half, &half),
            serde_json::json!({"t": "1970-01-01T00:00:01.500Z", "d": "1.500s"})
        );
        assert_eq!(duration(-1, -500_000), "-1.000500s");
        assert_eq!(duration(0, 1), "0.000000001s");
        assert_eq!(duration(7, 0), "7s");
    }

    /// A file as a registry prints one it was given as a descriptor (a serializer's schema,
    /// not normalized): a map's entry written out as a message of its own, with `option
    /// map_entry`, and its field a repeated one of it, by its full name. It reads as
    /// `map<K, V>` does, and message indexes count it, as the text declares it.
    #[test]
    fn a_maps_entry_written_out_reads_as_the_map() {
        let printed = ProtoSchema::parse(
            "syntax = \"proto3\";\npackage shop.v1;\n\nmessage Order {\n  \
             repeated .shop.v1.Order.CountsEntry counts = 5;\n  \
             repeated .shop.v1.Order.Line lines = 6;\n\n  \
             message CountsEntry {\n    option map_entry = true;\n  \
             \n    string key = 1;\n    int64 value = 2;\n  }\n  \
             message Line {\n    string sku = 1;\n  }\n}\n",
            &[],
        )
        .unwrap();
        let written = ProtoSchema::parse(
            "syntax = \"proto3\"; package shop.v1; message Order { \
             map<string, int64> counts = 5; message Line { string sku = 1; } \
             repeated Line lines = 6; }",
            &[],
        )
        .unwrap();
        let entry = Enc::default().bytes(1, b"pens").tag(2, 0).varint(3).0;
        let line = Enc::default().bytes(1, b"pen").0;
        let body = Enc::default().bytes(5, &entry).bytes(6, &line).0;
        for s in [&printed, &written] {
            assert_eq!(
                first(s, &body),
                serde_json::json!({"counts": {"pens": 3}, "lines": [{"sku": "pen"}]})
            );
            let Declared::Record(fields) = s.declared(&[0]) else {
                panic!()
            };
            assert_eq!(fields[0], ("counts".to_string(), Declared::Object));
        }
        // Indexes count the messages the text declares, as Confluent's Java serializer and
        // deserializer do. Printed, the entry is `Order`'s first and `Line` its second; written
        // as `map<K, V>` (and as the registry normalizes it), `Line` is the first.
        assert_eq!(printed.name_at(&[0, 0]), Some("shop.v1.Order.CountsEntry"));
        assert_eq!(printed.name_at(&[0, 1]), Some("shop.v1.Order.Line"));
        assert_eq!(written.name_at(&[0, 0]), Some("shop.v1.Order.Line"));
        assert_eq!(written.name_at(&[0, 1]), None);
        let line_at = |path: &[usize]| {
            let mut framed = Enc::default().varint(2 * path.len() as u64).0;
            for i in path {
                framed.extend(Enc::default().varint(2 * *i as u64).0);
            }
            framed.extend(&line);
            framed
        };
        assert_eq!(
            written.decode_registered(&line_at(&[0, 0])).unwrap(),
            (vec![0, 0], serde_json::json!({"sku": "pen"}))
        );
        let e = refused(&written, &line_at(&[0, 1]));
        assert!(e.contains("name no message"), "{e}");
    }

    #[test]
    fn a_closed_enums_unknown_number_is_no_value_and_an_open_ones_is_its_number() {
        let s = ProtoSchema::parse(
            "syntax = \"proto2\"; message M { optional K k = 1; repeated K ks = 2; \
             oneof o { K pick = 3; string other = 4; } enum K { A = 1; B = 2; } }",
            &[],
        )
        .unwrap();
        // 9 names no `K`: Google's parsers keep it aside, and the field is as if unwritten.
        // A oneof member's unknown number leaves the member written before it held.
        let body = Enc::default()
            .tag(1, 0)
            .varint(2)
            .tag(1, 0)
            .varint(9)
            .tag(2, 0)
            .varint(9)
            .tag(2, 0)
            .varint(1)
            .bytes(4, b"x")
            .tag(3, 0)
            .varint(9)
            .0;
        assert_eq!(
            first(&s, &body),
            serde_json::json!({"k": "B", "ks": ["A"], "pick": null, "other": "x"})
        );
        let open = ProtoSchema::parse(
            "syntax = \"proto3\"; message M { K k = 1; enum K { A = 0; } }",
            &[],
        )
        .unwrap();
        let body = Enc::default().tag(1, 0).varint(9).0;
        assert_eq!(first(&open, &body), serde_json::json!({"k": "9"}));
        assert_eq!(first(&open, &[]), serde_json::json!({"k": "A"}));
        // A map's entry whose value is a closed enum's unnamed number is no entry: the value
        // read before for its key stays, and a key with none is not in the map.
        let s = ProtoSchema::parse(
            "syntax = \"proto2\"; message M { map<int32, K> m = 1; enum K { A = 1; B = 2; } }",
            &[],
        )
        .unwrap();
        let entry = |k: u64, v: u64| Enc::default().tag(1, 0).varint(k).tag(2, 0).varint(v).0;
        let body = Enc::default()
            .bytes(1, &entry(1, 2))
            .bytes(1, &entry(1, 9))
            .bytes(1, &entry(2, 9))
            .bytes(1, &entry(3, 1))
            .0;
        assert_eq!(
            first(&s, &body),
            serde_json::json!({"m": {"1": "B", "3": "A"}})
        );
        // A `oneof` member's message is read when it comes, though a member written after it
        // takes its place: one cut short is refused.
        let s = ProtoSchema::parse(
            "syntax = \"proto3\"; message M { oneof o { In a = 1; string b = 2; } } \
             message In { int64 n = 1; }",
            &[],
        )
        .unwrap();
        let cut = Enc::default().tag(1, 0).0;
        let whole = Enc::default().tag(1, 0).varint(5).0;
        for (inner, ok) in [(&cut, false), (&whole, true)] {
            let body = Enc::default().bytes(1, inner).bytes(2, b"x").0;
            let framed = [&[0][..], &body].concat();
            match s.decode_registered(&framed) {
                Ok((_, v)) => {
                    assert!(ok);
                    assert_eq!(v, serde_json::json!({"a": null, "b": "x"}));
                }
                Err(e) => assert!(!ok, "{e}"),
            }
        }
        // An entry is read whole before its value is found unnamed: one with a field numbered
        // 0 is refused, as it is with a named value.
        for v in [9, 1] {
            let broken = Enc::default().tag(0, 0).varint(1).0;
            let body = Enc::default()
                .bytes(1, &[&entry(1, v)[..], &broken].concat())
                .0;
            let e = refused(&s, &[&[0][..], &body].concat());
            assert!(e.contains("a field numbered 0"), "{v}: {e}");
        }
    }

    #[test]
    fn an_unknown_group_is_read_past_and_a_field_numbered_0_within_one_is_refused() {
        let s = ProtoSchema::parse(
            "syntax = \"proto3\"; message M { int64 n = 1; oneof o { In a = 2; string b = 3; } }
             message In { int64 n = 1; }",
            &[],
        )
        .unwrap();
        // A group of a number neither message declares, around one field.
        let group = |inner: u64| Enc::default().tag(9, 3).tag(inner, 0).varint(4).tag(9, 4).0;
        for (inner, ok) in [(1, true), (0, false)] {
            // In the message read, and in a `oneof` member a later one replaces.
            let read = [&Enc::default().tag(1, 0).varint(7).0[..], &group(inner)].concat();
            let replaced = Enc::default().bytes(2, &group(inner)).bytes(3, b"x").0;
            for (body, want) in [
                (read, serde_json::json!({"n": 7, "a": null, "b": null})),
                (replaced, serde_json::json!({"n": 0, "a": null, "b": "x"})),
            ] {
                let framed = [&[0][..], &body].concat();
                if ok {
                    assert_eq!(first(&s, &body), want);
                } else {
                    let e = refused(&s, &framed);
                    assert!(e.contains("a field numbered 0"), "{e}");
                }
            }
        }
    }
}
