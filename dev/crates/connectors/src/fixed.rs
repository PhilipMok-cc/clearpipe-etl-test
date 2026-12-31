//! Reading fixed-width records: how they follow each other in the file, which kind each one is,
//! and what its bytes mean. Several threads each read and decode a part of the file; rows keep the
//! order of the file whatever the number of threads.

use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use std::io::{BufRead, BufReader, Cursor, Read};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use anyhow::{anyhow, bail, Context, Result};
use chrono::{DateTime, NaiveDateTime};
use datafusion::arrow::array::{
    ArrayRef, Date32Builder, Decimal128Builder, Int64Array, Int64Builder, RecordBatch, StringArray, StringBuilder,
    TimestampMicrosecondBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use ir::fixed::{Extent, FixedColumn, FixedKind, FixedLayout, NullRule, RecordCheck};
use ir::schema_file::RecordEnd;
use operators::blocks::{in_order, is_plain_file, threads_for_file, Block, Blocks, Cut, Piece};
use operators::text_file::{open_file, Through};
use operators::{add_to_rows, BatchStep, RejectRows, SourceCounts, SOURCE_BATCH_ROWS};

use crate::copybook::decode_comp3;
use crate::host::HostPage;

/// How much of the file is looked at to tell its encoding and record ends.
const SAMPLE: usize = 256 << 10;
const CHUNK_BYTES: usize = 8 << 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TextEncoding {
    Ebcdic(HostPage),
    Ascii,
    Utf8,
    /// Big5 with the Hong Kong characters. Reading Big5 always knows them.
    Big5Hkscs,
    Other(&'static encoding_rs::Encoding),
}

impl TextEncoding {
    pub fn parse(name: &str) -> Result<Self> {
        let plain = ir::output::plain_name(name);
        if let Some(page) = HostPage::find(&plain) {
            return Ok(Self::Ebcdic(page));
        }
        Ok(match plain.as_str() {
            "ascii" => Self::Ascii,
            "utf8" => Self::Utf8,
            "big5" | "cp950" => Self::Other(encoding_rs::BIG5),
            "big5hkscs" => Self::Big5Hkscs,
            "shiftjis" | "sjis" | "cp932" => Self::Other(encoding_rs::SHIFT_JIS),
            "eucjp" => Self::Other(encoding_rs::EUC_JP),
            "gbk" | "gb2312" | "gb18030" | "cp936" => Self::Other(encoding_rs::GB18030),
            _ => bail!("unknown encoding '{name}' (expected {})", ir::output::ENCODINGS),
        })
    }

    /// What the CSV reader has to convert from. `None`: UTF-8, which ASCII is part of.
    pub fn for_reading(self) -> Option<&'static encoding_rs::Encoding> {
        match self {
            Self::Other(e) => Some(e),
            Self::Big5Hkscs => Some(encoding_rs::BIG5),
            _ => None,
        }
    }

    pub(crate) fn is_ebcdic(self) -> bool {
        matches!(self, Self::Ebcdic(_))
    }

    pub(crate) fn blank(self) -> u8 {
        if self.is_ebcdic() { 0x40 } else { b' ' }
    }

    /// Text without its padding.
    pub(crate) fn decode(self, bytes: &[u8]) -> Result<Cow<'_, str>, String> {
        if let Self::Ebcdic(page) = self {
            return page.decode(bytes).map(|t| Cow::Owned(unpadded(t)));
        }
        // Every byte below 0x80 means the same in all of these.
        if bytes.is_ascii() {
            let text = std::str::from_utf8(bytes).map_err(|e| e.to_string())?;
            return Ok(Cow::Borrowed(text.trim_end_matches(is_padding)));
        }
        match if self == Self::Big5Hkscs { Self::Other(encoding_rs::BIG5) } else { self } {
            Self::Ascii => Err("not ASCII text; set 'encoding' to utf-8, big5, shift_jis or another one".to_string()),
            Self::Utf8 => std::str::from_utf8(bytes)
                .map(|t| Cow::Borrowed(t.trim_end_matches(is_padding)))
                .map_err(|_| "not valid utf-8 text".to_string()),
            Self::Other(e) => match e.decode_without_bom_handling_and_without_replacement(bytes) {
                Some(Cow::Borrowed(t)) => Ok(Cow::Borrowed(t.trim_end_matches(is_padding))),
                Some(Cow::Owned(t)) => Ok(Cow::Owned(unpadded(t))),
                None => Err(format!("not valid {} text", e.name())),
            },
            Self::Ebcdic(_) | Self::Big5Hkscs => unreachable!("handled above"),
        }
    }

    /// The text of a field, without its padding.
    pub(crate) fn decode_field<'a>(self, kind: &FixedKind, bytes: &'a [u8]) -> Result<Cow<'a, str>, String> {
        match (kind, self) {
            (FixedKind::Graphic, Self::Ebcdic(page)) => {
                let mut text = String::new();
                page.decode_double(bytes, &mut text)?;
                Ok(Cow::Owned(unpadded(text)))
            }
            (FixedKind::National, _) => {
                let units = bytes.chunks_exact(2).map(|b| u16::from_be_bytes([b[0], b[1]]));
                let text: Result<String, _> = char::decode_utf16(units).collect();
                text.map(|t| Cow::Owned(unpadded(t))).map_err(|_| "not valid UTF-16 text".to_string())
            }
            _ => self.decode(bytes),
        }
    }

    /// The opposite of `decode_field`.
    pub(crate) fn encode_field(self, kind: &FixedKind, text: &str, out: &mut Vec<u8>) -> Result<(), String> {
        match (kind, self) {
            (FixedKind::Graphic, Self::Ebcdic(page)) => page.encode_double(text, out),
            (FixedKind::National, _) => {
                out.extend(text.encode_utf16().flat_map(u16::to_be_bytes));
                Ok(())
            }
            _ => self.encode(text, out),
        }
    }

    /// Add `text` to `out`. What the encoding cannot hold is an error, never a question mark.
    pub fn encode(self, text: &str, out: &mut Vec<u8>) -> Result<(), String> {
        let lacks = |c: char| {
            let hint = match self {
                Self::Ascii => "; set 'encoding' to utf-8, big5 or another one",
                Self::Other(e) if e == encoding_rs::BIG5 && hkscs().contains_key(&c) => "; it does in big5-hkscs",
                _ => "",
            };
            Err(format!("'{c}' (U+{:04X}) does not exist in {self}{hint}", c as u32))
        };
        match self {
            Self::Ebcdic(page) => return page.encode(text, out).or_else(lacks),
            // Every byte below 0x80 means the same in all of the others.
            _ if text.is_ascii() || self == Self::Utf8 => out.extend_from_slice(text.as_bytes()),
            Self::Other(e) => {
                let (bytes, ..) = e.encode(text);
                // The encoder has stand-ins, such as `\\` for `¥` in Shift-JIS, and does not tell.
                let same = |bytes: &[u8], text: &str| {
                    if e == encoding_rs::BIG5 && has_hong_kong_codes(bytes) {
                        return false;
                    }
                    e.decode_without_bom_handling_and_without_replacement(bytes).is_some_and(|t| t == text)
                };
                if !same(&bytes, text) {
                    let one = |c: &char| !same(&e.encode(c.encode_utf8(&mut [0; 4])).0, c.encode_utf8(&mut [0; 4]));
                    return lacks(text.chars().find(one).unwrap_or('?'));
                }
                out.extend_from_slice(&bytes);
            }
            Self::Big5Hkscs => {
                for c in text.chars() {
                    let mut buf = [0; 4];
                    let (bytes, _, missing) = encoding_rs::BIG5.encode(c.encode_utf8(&mut buf));
                    match hkscs().get(&c) {
                        _ if !missing => out.extend_from_slice(&bytes),
                        Some(code) => out.extend_from_slice(code),
                        None => return lacks(c),
                    }
                }
            }
            Self::Ascii | Self::Utf8 => return lacks(text.chars().find(|c| !c.is_ascii()).unwrap_or('?')),
        }
        Ok(())
    }

    /// EBCDIC writes blanks as 0x40 and digits as 0xF0-0xF9; ASCII uses 0x20 and 0x30-0x39.
    fn detect(sample: &[u8]) -> Self {
        let count = |blank: u8, digits: u8| {
            sample.iter().filter(|&&b| b == blank || (digits..digits + 10).contains(&b)).count()
        };
        if count(0x40, 0xF0) > count(0x20, 0x30) { Self::Ebcdic(HostPage::CP037) } else { Self::Ascii }
    }
}

fn is_padding(c: char) -> bool {
    c.is_whitespace() || c == '\0'
}

fn unpadded(mut text: String) -> String {
    text.truncate(text.trim_end_matches(is_padding).len());
    text
}

impl std::fmt::Display for TextEncoding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Ebcdic(page) => page.name(),
            Self::Ascii => "ascii",
            Self::Utf8 => "utf-8",
            Self::Big5Hkscs => "big5-hkscs",
            Self::Other(e) => e.name(),
        })
    }
}

/// Whether Big5 text uses codes outside of what Windows and mainframes know as Big5.
fn has_hong_kong_codes(bytes: &[u8]) -> bool {
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] < 0x80 {
            i += 1;
            continue;
        }
        if !matches!((bytes[i], bytes.get(i + 1)), (0xA1..=0xC5 | 0xC9..=0xF9, _) | (0xC6, Some(0x40..=0x7E))) {
            return true;
        }
        i += 2;
    }
    false
}

/// The two-byte codes of Big5 that only reading knows: the Hong Kong characters.
fn hkscs() -> &'static HashMap<char, [u8; 2]> {
    static CODES: OnceLock<HashMap<char, [u8; 2]>> = OnceLock::new();
    CODES.get_or_init(|| {
        let mut codes = HashMap::new();
        for lead in 0x81..=0xFE {
            for trail in (0x40..=0x7E).chain(0xA1..=0xFE) {
                let code = [lead, trail];
                let text = encoding_rs::BIG5.decode_without_bom_handling_and_without_replacement(&code).unwrap_or_default();
                let mut chars = text.chars();
                if let (Some(c), None) = (chars.next(), chars.next()) {
                    codes.entry(c).or_insert([lead, trail]);
                }
            }
        }
        codes
    })
}

/// One kind of record. Files with a single kind have one of these without `when`.
#[derive(Debug, Clone, Default)]
pub struct FixedType {
    pub name: String,
    pub when: Vec<String>,
    /// Without a layout the records are recognised and skipped.
    pub layout: Option<FixedLayout>,
    pub checks: Vec<RecordCheck>,
    pub carry: Vec<(String, String)>,
}

#[derive(Debug, Clone, Default)]
pub struct FixedSpec {
    pub types: Vec<FixedType>,
    /// Zero-based position and length of the field that tells the kinds apart.
    pub record_type: Option<(usize, usize)>,
    /// `None`: EBCDIC or ASCII, whichever the file looks like.
    pub encoding: Option<TextEncoding>,
    pub record_end: RecordEnd,
    /// The length of a record where it is longer than the layout.
    pub record_len: Option<usize>,
    /// The first record starts with `HDR`, the last with `TRL` and the number of records between.
    pub has_header_trailer: bool,
    pub threads: usize,
    pub through: Option<Arc<dyn Through>>,
    pub step: Option<Arc<dyn BatchStep>>,
}

/// Receives the rows of one kind of record (by its index), or rejected rows for `None`.
pub type FixedSink<'a> = dyn FnMut(Option<usize>, RecordBatch) -> Result<()> + 'a;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Framing {
    /// Records of this length, each followed by this many bytes of line end.
    Fixed { len: usize, end: usize },
    Lines,
    Length,
    /// Each as long as its lists of items make it, followed by this many bytes of line end.
    Computed { end: usize },
}

/// The line end that was looked for is not there.
#[derive(Debug)]
struct NoLineEnd(String);

impl std::fmt::Display for NoLineEnd {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for NoLineEnd {}

/// A check with its names looked up.
struct Check {
    trailer: usize,
    /// Position among the trailer's columns.
    column: usize,
    record: Option<usize>,
    sum: Option<usize>,
    text: String,
}

struct Plan<'a> {
    spec: &'a FixedSpec,
    schemas: Vec<SchemaRef>,
    checks: Vec<Check>,
    /// For each kind, `(kind, column)` of what it carries.
    carry: Vec<Vec<(usize, usize)>>,
    /// Kinds that others carry columns of.
    carried: Vec<bool>,
    /// Kinds listed after one that carries their columns: their record follows those that use it.
    follows: Vec<bool>,
    binary: bool,
}

fn columns(t: &FixedType) -> &[FixedColumn] {
    t.layout.as_ref().map_or(&[], |l| &l.columns)
}

fn find_column(t: &FixedType, name: &str) -> Result<usize> {
    let cols = columns(t);
    cols.iter().position(|c| c.name == name).or_else(|| cols.iter().position(|c| c.name.eq_ignore_ascii_case(name))).with_context(
        || {
            let names: Vec<_> = cols.iter().map(|c| c.name.as_str()).collect();
            format!("record '{}' has no column '{name}' (columns: {})", t.name, names.join(", "))
        },
    )
}

impl<'a> Plan<'a> {
    fn new(spec: &'a FixedSpec) -> Result<Self> {
        let find_type = |name: &str| {
            spec.types.iter().position(|t| t.name == name).with_context(|| format!("there is no [records.{name}]"))
        };
        let (mut checks, mut carry, mut schemas) = (Vec::new(), Vec::new(), Vec::new());
        let mut carried = vec![false; spec.types.len()];
        let mut follows = carried.clone();
        for (i, t) in spec.types.iter().enumerate() {
            for c in &t.checks {
                let record = c.record.as_deref().map(find_type).transpose()?;
                let sum = match (&c.sum, record) {
                    (Some(col), Some(r)) => Some(numeric(&spec.types[r], find_column(&spec.types[r], col)?)?),
                    _ => None,
                };
                let what = match (&c.record, &c.sum) {
                    (Some(r), Some(s)) => format!("sum({r}.{s})"),
                    (r, _) => format!("count({})", r.as_deref().unwrap_or("*")),
                };
                let column = numeric(t, find_column(t, &c.column)?)?;
                checks.push(Check { trailer: i, column, record, sum, text: what });
            }
            let mut own = Vec::new();
            let mut cols: Vec<&FixedColumn> = columns(t).iter().collect();
            for (from, col) in &t.carry {
                let k = find_type(from)?;
                let c = find_column(&spec.types[k], col)?;
                carried[k] = true;
                follows[k] |= k > i;
                own.push((k, c));
                cols.push(&columns(&spec.types[k])[c]);
            }
            let mut fields: Vec<Field> = Vec::with_capacity(cols.len() + 2);
            for c in cols {
                if fields.iter().any(|f| f.name().eq_ignore_ascii_case(&c.name)) {
                    bail!("record '{}' has two columns named '{}'", t.name, c.name);
                }
                fields.push(Field::new(&c.name, data_type(c), true));
            }
            fields.push(Field::new("_source_file", DataType::Utf8, false));
            fields.push(Field::new("_source_row", DataType::Int64, false));
            schemas.push(Arc::new(Schema::new(fields)));
            carry.push(own);
        }
        let all = || spec.types.iter().flat_map(columns);
        let binary = all().any(|c| c.kind.is_binary());
        Ok(Self { spec, schemas, checks, carry, carried, follows, binary })
    }

    fn layout_len(&self) -> usize {
        self.spec.types.iter().filter_map(|t| t.layout.as_ref()).map(|l| l.record_len).max().unwrap_or(0)
    }

    fn has_lists(&self) -> bool {
        self.spec.types.iter().filter_map(|t| t.layout.as_ref()).any(FixedLayout::has_lists)
    }

    /// Work out where records end by looking at the start of the file.
    fn framing(&self, sample: &[u8], whole: bool, enc: TextEncoding) -> Result<Framing> {
        let len = self.spec.record_len.unwrap_or(self.layout_len());
        if len < self.layout_len() {
            bail!("record_length = {len} is shorter than the layout, which takes {} bytes", self.layout_len());
        }
        if len == 0 {
            bail!("no record has a layout, so set record_length");
        }
        let newline = |at: usize| -> Option<usize> {
            match sample.get(at..)? {
                [0x15 | 0x25, ..] if enc.is_ebcdic() => Some(1),
                [b'\n', ..] if !enc.is_ebcdic() => Some(1),
                [b'\r', b'\n', ..] if !enc.is_ebcdic() => Some(2),
                _ => None,
            }
        };
        // Every record in the sample must be followed by the same line end: one byte that happens
        // to look like it proves nothing.
        let regular = || {
            let end = newline(len)?;
            let mut at = 0;
            while at + len + end <= sample.len() {
                if newline(at + len) != Some(end) {
                    return None;
                }
                at += len + end;
            }
            Some(end)
        };
        let lines = !self.binary && !enc.is_ebcdic();
        let varies = self.spec.record_len.is_none() && self.has_lists();
        if varies {
            match self.spec.record_end {
                RecordEnd::Length => return Ok(Framing::Length),
                RecordEnd::Newline if lines => return Ok(Framing::Lines),
                RecordEnd::Auto if lines && sample.contains(&b'\n') => return Ok(Framing::Lines),
                _ if self.spec.has_header_trailer => bail!("set record_length: only a list in it tells how long a record is, and HDR and TRL have none"),
                _ => return Ok(Framing::Computed { end: 0 }),
            }
        }
        Ok(match self.spec.record_end {
            RecordEnd::None => Framing::Fixed { len, end: 0 },
            RecordEnd::Length => Framing::Length,
            RecordEnd::Newline if lines => Framing::Lines,
            RecordEnd::Newline => match regular() {
                Some(end) => Framing::Fixed { len, end },
                None if whole && sample.len() <= len => Framing::Fixed { len, end: 0 },
                None => bail!("records of {len} bytes are not each followed by a line end; is the layout complete?"),
            },
            RecordEnd::Auto if lines && sample.contains(&b'\n') => Framing::Lines,
            RecordEnd::Auto => Framing::Fixed { len, end: regular().unwrap_or(0) },
        })
    }
}

fn numeric(t: &FixedType, i: usize) -> Result<usize> {
    let c = &columns(t)[i];
    match c.kind {
        FixedKind::Text | FixedKind::Graphic | FixedKind::National | FixedKind::Date(_) | FixedKind::Timestamp(_) | FixedKind::List { .. } => {
            bail!("column '{}' of record '{}' is not a number", c.name, t.name)
        }
        _ => Ok(i),
    }
}

fn scale_of(c: &FixedColumn) -> usize {
    match c.kind {
        FixedKind::Zoned { scale, .. }
        | FixedKind::Packed { scale, .. }
        | FixedKind::Binary { scale, .. }
        | FixedKind::Number { scale, .. } => scale,
        _ => 0,
    }
}

fn data_type(c: &FixedColumn) -> DataType {
    match &c.kind {
        FixedKind::Text | FixedKind::Graphic | FixedKind::National | FixedKind::List { .. } => DataType::Utf8,
        FixedKind::Date(_) => DataType::Date32,
        FixedKind::Timestamp(_) => DataType::Timestamp(TimeUnit::Microsecond, None),
        _ if c.integer => DataType::Int64,
        FixedKind::Zoned { digits, scale, .. }
        | FixedKind::Packed { digits, scale, .. }
        | FixedKind::Binary { digits, scale, .. }
        | FixedKind::Number { digits, scale, .. } => DataType::Decimal128(*digits as u8, *scale as i8),
    }
}

/// Double-byte EBCDIC text in what was read. Nothing about it is an error, but it may need a person.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DoubleByte {
    /// There was some. Another code page would read it as other characters.
    pub found: bool,
    /// Some of it is in the area that each company fills with characters of its own.
    pub own_characters: bool,
}

impl DoubleByte {
    fn add(&mut self, other: Self) {
        self.found |= other.found;
        self.own_characters |= other.own_characters;
    }
}

/// Stream files of fixed-width records. At least one (possibly empty) batch is given for every
/// kind of record that has a layout, and one for the rejected rows.
///
/// Also tells what double-byte EBCDIC text was found.
pub fn stream_fixed(paths: &[PathBuf], spec: &FixedSpec, sink: &mut FixedSink) -> Result<(SourceCounts, DoubleByte)> {
    let plan = Plan::new(spec)?;
    for (i, t) in spec.types.iter().enumerate() {
        if t.layout.is_some() {
            let none = RecordBatch::new_empty(plan.schemas[i].clone());
            sink(Some(i), match &spec.step {
                Some(step) => step.apply(i, none)?.valid,
                None => none,
            })?;
        }
    }
    sink(None, RejectRows::default().take_batch()?)?;
    let mut counts = SourceCounts::default();
    let mut double = DoubleByte::default();
    for path in paths {
        double.add(read_file(path, &plan, &mut counts, sink).with_context(|| format!("cannot read '{}'", path.display()))?);
    }
    Ok((counts, double))
}

struct Rec {
    at: usize,
    len: usize,
    /// Where blanks stand in for items that the record does not have, and how many.
    gaps: Vec<(usize, usize)>,
    row: i64,
    kind: Result<usize, String>,
    /// Which of the chunk's snapshots of carried records applies.
    snapshot: usize,
}

type Snapshot = Vec<Option<Arc<Vec<u8>>>>;

#[derive(Default)]
struct Chunk {
    data: Vec<u8>,
    recs: Vec<Rec>,
    snapshots: Vec<Snapshot>,
}

/// What a chunk adds to each check, up to and including a trailer (or the end of the chunk).
#[derive(Default)]
struct Segment {
    sums: Vec<i128>,
    seen: Vec<u64>,
    /// Rows that could not be read, so their amounts are missing from the sum.
    lost: Vec<u64>,
    /// Kind, row number and the trailer's own numbers.
    end: Option<(usize, i64, Vec<Option<i128>>)>,
}

struct Decoded {
    rows: Vec<(usize, RecordBatch)>,
    reject: RejectRows,
    segments: Vec<Segment>,
    valid: u64,
    double: DoubleByte,
    /// The row of a trailer that cannot be read, and why.
    broken: Option<(i64, String)>,
}

/// What one thread makes of its part of the file.
#[derive(Default)]
struct Part {
    chunks: Vec<Decoded>,
    /// The records in it, and how many came before it where the chunks do not know that.
    rows: u64,
    counted_from_one: bool,
    trailer: Option<u64>,
}

fn read_file(path: &Path, plan: &Plan, counts: &mut SourceCounts, sink: &mut FixedSink) -> Result<DoubleByte> {
    let spec = plan.spec;
    let label = path.file_name().and_then(|n| n.to_str()).unwrap_or("unknown.dat");
    let mut sample = Vec::new();
    let mut file = open_file(path, spec.through.as_deref())?;
    (&mut file).take(SAMPLE as u64).read_to_end(&mut sample)?;
    let bom = sample.starts_with(b"\xEF\xBB\xBF");
    if bom {
        sample.drain(..3);
    }
    let encoding = match spec.encoding {
        Some(e) => e,
        None if bom => TextEncoding::Utf8,
        None => TextEncoding::detect(&sample),
    };
    let framing = plan.framing(&sample, sample.len() < SAMPLE - 3, encoding)?;
    let mut when: Vec<Vec<Vec<u8>>> = Vec::new();
    for t in &spec.types {
        let mut codes = Vec::new();
        for w in &t.when {
            let mut code = Vec::new();
            encoding.encode(w, &mut code).map_err(|m| anyhow!("[records.{}] when: {m}", t.name))?;
            codes.push(code);
        }
        when.push(codes);
    }
    let threads = threads_for_file(path, spec.threads);
    let cut = match framing {
        // What a record carries may stand anywhere before it.
        _ if plan.carried.contains(&true) => None,
        Framing::Fixed { len, end } => Some(Cut::Every(len + end)),
        Framing::Lines => Some(Cut::After(b'\n')),
        // Only the records before it tell where a record starts.
        Framing::Length | Framing::Computed { .. } => None,
    };
    let mut frames = Frames {
        plan,
        framing,
        encoding,
        blank: encoding.blank(),
        when: &when,
        input: std::io::empty(),
        rec: Vec::new(),
        gaps: Vec::new(),
        row: 0,
        current: vec![None; spec.types.len()],
        ahead: Vec::new(),
        trailer: None,
        last: true,
        done: false,
    };
    if framing == (Framing::Computed { end: 0 }) && spec.record_end != RecordEnd::None {
        let ends: &[usize] = if encoding.is_ebcdic() { &[1] } else { &[1, 2] };
        match ends.iter().find(|end| frames.ends_with(&sample, **end)) {
            Some(end) => frames.framing = Framing::Computed { end: *end },
            None if spec.record_end == RecordEnd::Auto => {}
            None => bail!("the records are not each followed by a line end; is the layout complete?"),
        }
    }
    let Some(cut) = cut else {
        let empty = frames;
        let mut frames = empty.over(BufReader::with_capacity(1 << 20, Cursor::new(sample).chain(file)));
        if plan.follows.contains(&true) {
            let mut again = open_file(path, spec.through.as_deref())?;
            if bom {
                again.read_exact(&mut [0; 3])?;
            }
            frames.ahead = empty.over(BufReader::with_capacity(1 << 20, again)).look_ahead()?;
            frames.current = frames.ahead.iter().map(|a| a.front().cloned()).collect();
        }
        if spec.has_header_trailer {
            frames.header()?;
        }
        let chunks = std::iter::from_fn(|| (!frames.done).then(|| frames.chunk().map(|c| (c, frames.trailer))));
        let work = |chunk: Result<(Chunk, Option<u64>)>| {
            let (chunk, trailer) = chunk?;
            let decoded = Decoder::new(plan, encoding, label).chunk(&chunk)?;
            Ok(Part { rows: chunk.recs.len() as u64, chunks: vec![decoded], trailer, ..Part::default() })
        };
        return collect(plan, label, counts, sink, |each| in_order(threads, chunks, work, each));
    };
    let blocks = if spec.through.is_none() && is_plain_file(path) {
        Blocks::of_file(path, if bom { 3 } else { 0 }, cut)?
    } else {
        Blocks::of_stream(Box::new(Cursor::new(sample).chain(file)), cut)
    };
    let work = |piece: std::io::Result<Piece>| {
        let Block { data, at, last } = piece?.read()?;
        let mut part = Part::default();
        if data.is_empty() && at > 0 {
            return Ok(part);
        }
        let mut frames = frames.over(&data[..]);
        frames.last = last;
        let start = at == 0;
        match framing {
            Framing::Fixed { len, end } if !start => {
                frames.row = at as i64 / (len + end) as i64 - spec.has_header_trailer as i64;
            }
            _ => part.counted_from_one = true,
        }
        if start && spec.has_header_trailer {
            frames.header()?;
        }
        while !frames.done {
            let chunk = frames.chunk()?;
            part.rows += chunk.recs.len() as u64;
            part.chunks.push(Decoder::new(plan, encoding, label).chunk(&chunk)?);
        }
        part.trailer = frames.trailer;
        Ok(part)
    };
    collect(plan, label, counts, sink, |each| in_order(threads, blocks, work, each))
}

type NextPart<'n> = dyn FnMut() -> Result<Option<Result<Part>>> + 'n;

/// Give the parts to `sink` in the order of the file, and compare the totals with the trailers.
fn collect(
    plan: &Plan,
    label: &str,
    counts: &mut SourceCounts,
    sink: &mut FixedSink,
    read: impl FnOnce(&mut dyn FnMut(&mut NextPart) -> Result<()>) -> Result<()>,
) -> Result<DoubleByte> {
    let mut totals = Totals::new(plan);
    let mut trailer = None;
    let mut rows = 0;
    let mut double = DoubleByte::default();
    read(&mut |next| {
        while let Some(part) = next()? {
            let part = part?;
            let before = if part.counted_from_one { rows as i64 } else { 0 };
            for mut d in part.chunks {
                if let Some((row, m)) = d.broken {
                    bail!("TRAILER_UNREADABLE: {label} record {}: {m}", before + row);
                }
                double.add(d.double);
                counts.valid_rows += d.valid;
                counts.reject_rows += d.reject.len() as u64;
                for (kind, batch) in d.rows {
                    sink(Some(kind), add_to_rows(batch, before)?)?;
                }
                // Before the checks: an unreadable row is a better message than a wrong total.
                if !d.reject.is_empty() {
                    d.reject.add_to_rows(before);
                    sink(None, d.reject.take_batch()?)?;
                }
                for mut s in d.segments {
                    if let Some((_, row, _)) = &mut s.end {
                        *row += before;
                    }
                    totals.add(s, label)?;
                }
            }
            rows += part.rows;
            trailer = trailer.or(part.trailer);
        }
        Ok(())
    })?;
    totals.finish(label)?;
    if let Some(expected) = trailer {
        if expected != rows {
            bail!("TRAILER_COUNT_MISMATCH: trailer declared {expected} rows, actual body rows={rows}");
        }
    } else if plan.spec.has_header_trailer {
        bail!("COPYBOOK_TRAILER_ERROR: last record does not start with 'TRL'");
    }
    counts.raw_rows += rows;
    Ok(double)
}

struct Frames<'a, R> {
    plan: &'a Plan<'a>,
    framing: Framing,
    encoding: TextEncoding,
    blank: u8,
    when: &'a [Vec<Vec<u8>>],
    input: R,
    rec: Vec<u8>,
    /// See [`Rec`].
    gaps: Vec<(usize, usize)>,
    row: i64,
    current: Snapshot,
    /// Of the kinds that follow: the current record and those after it.
    ahead: Vec<VecDeque<Arc<Vec<u8>>>>,
    trailer: Option<u64>,
    /// Whether the end of the input is the end of the file.
    last: bool,
    done: bool,
}

impl<'a> Frames<'a, std::io::Empty> {
    /// The same for another input.
    fn over<R: BufRead>(&self, input: R) -> Frames<'a, R> {
        let Self { plan, framing, encoding, blank, when, row, trailer, last, done, .. } = *self;
        Frames { plan, framing, encoding, blank, when, input, rec: Vec::new(), gaps: Vec::new(), row, current: self.current.clone(), ahead: Vec::new(), trailer, last, done }
    }

    /// Whether every record in the sample is followed by a line end of `end` bytes.
    fn ends_with(&self, sample: &[u8], end: usize) -> bool {
        let mut f = self.over(sample);
        f.framing = Framing::Computed { end };
        loop {
            match f.next() {
                Ok((true, None)) => {}
                Ok(_) => return true,
                // Another fault is told when the file is read.
                Err(e) => return !e.is::<NoLineEnd>(),
            }
        }
    }
}

impl<R: BufRead> Frames<'_, R> {
    /// Read the next record into `rec`. `Ok(false)` at the end of the file; a message if the file
    /// ends in the middle of a record.
    fn next(&mut self) -> Result<(bool, Option<String>)> {
        self.rec.clear();
        self.gaps.clear();
        match self.framing {
            Framing::Computed { end } => self.computed(end),
            Framing::Lines => {
                if self.input.read_until(b'\n', &mut self.rec)? == 0 {
                    return Ok((false, None));
                }
                if self.rec.last() == Some(&b'\n') {
                    self.rec.pop();
                    if self.rec.last() == Some(&b'\r') {
                        self.rec.pop();
                    }
                }
                Ok((true, None))
            }
            Framing::Fixed { len, end } => {
                let got = (&mut self.input).take((len + end) as u64).read_to_end(&mut self.rec)?;
                if got == 0 {
                    return Ok((false, None));
                }
                let short = (got < len).then(|| format!("TRUNCATED_RECORD: expected {len} bytes, got {got}"));
                if !self.is_line_end(self.rec.get(len..).unwrap_or(&[]), end) {
                    bail!("record {} is not followed by a line end after {len} bytes; every later record would be shifted", self.row + 1);
                }
                self.rec.truncate(len);
                Ok((true, short))
            }
            Framing::Length => {
                let mut head = [0u8; 4];
                let got = (&mut self.input).take(4).read(&mut head)?;
                if got == 0 {
                    return Ok((false, None));
                }
                self.input.read_exact(&mut head[got..]).context("the file ends inside a record length")?;
                let len = u16::from_be_bytes([head[0], head[1]]) as usize;
                if len < 4 || head[2..] != [0, 0] {
                    bail!("record {} has no valid length before it ({})", self.row + 1, hex::encode_upper(head));
                }
                let got = (&mut self.input).take(len as u64 - 4).read_to_end(&mut self.rec)?;
                let short = got < len - 4;
                Ok((true, short.then(|| format!("TRUNCATED_RECORD: expected {} bytes, got {got}", len - 4))))
            }
        }
    }

    /// Whether `tail` is what follows a record: a line end of `end` bytes, which the last line may
    /// not have.
    fn is_line_end(&self, tail: &[u8], end: usize) -> bool {
        let (nl, cr): (&[u8], &[u8]) = if self.encoding.is_ebcdic() { (&[0x15, 0x25], &[]) } else { (b"\n", b"\r") };
        match tail {
            [] => true,
            [a] => end == 1 && nl.contains(a),
            [a, b] => cr.contains(a) && nl.contains(b),
            _ => false,
        }
    }

    /// Read on until `rec` has `len` bytes. `false` if the file ends before.
    fn fill(&mut self, len: usize) -> Result<bool> {
        let more = len.saturating_sub(self.rec.len());
        Ok((&mut self.input).take(more as u64).read_to_end(&mut self.rec)? == more)
    }

    /// The next record where only its own numbers of items tell how long it is. After one that
    /// cannot be told, nothing can be read.
    fn computed(&mut self, end: usize) -> Result<(bool, Option<String>)> {
        if self.at_end()? {
            return Ok((false, None));
        }
        let plan = self.plan;
        let short = |f: &Self| Ok((true, Some(format!("TRUNCATED_RECORD: the file ends after {} bytes of it", f.rec.len()))));
        if let Some((at, len)) = plan.spec.record_type {
            if !self.fill(at + len)? {
                return short(self);
            }
        }
        let row = self.row + 1;
        let lost = |m: String| anyhow!("record {row}: {m}; without its length no later record can be found");
        let kind = self.kind().map_err(lost)?;
        let t = &plan.spec.types[kind];
        let layout = t.layout.as_ref().ok_or_else(|| lost(format!("'{}' has no columns", t.name)))?;
        let len = loop {
            match self.extent(layout).map_err(lost)? {
                Extent::Known(len, _) => break len,
                Extent::Needs(n) => {
                    if !self.fill(n)? {
                        return short(self);
                    }
                }
            }
        };
        if !self.fill(len)? {
            return short(self);
        }
        self.fill(len + end)?;
        if !self.is_line_end(&self.rec[len..], end) {
            return Err(NoLineEnd(format!("record {row} is not followed by a line end after {len} bytes; every later record would be shifted")).into());
        }
        self.rec.truncate(len);
        Ok((true, None))
    }

    fn extent(&self, layout: &FixedLayout) -> Result<Extent, String> {
        layout.extent(&self.rec, |c, bytes| number(c, bytes, self.encoding))
    }

    fn at_end(&mut self) -> Result<bool> {
        Ok(self.input.fill_buf()?.is_empty())
    }

    fn header(&mut self) -> Result<()> {
        let (found, _) = self.next()?;
        if !found || (self.last && self.at_end()?) {
            bail!("COPYBOOK_HEADER_TRAILER_ERROR: expected at least HDR + TRL records");
        }
        if !self.start_of_record().starts_with("HDR") {
            bail!("COPYBOOK_HEADER_ERROR: first record does not start with 'HDR'");
        }
        Ok(())
    }

    fn start_of_record(&self) -> String {
        let start = &self.rec[..self.rec.len().min(40)];
        match self.encoding {
            // What it is looked at for comes before any double-byte text, which may be cut here.
            TextEncoding::Ebcdic(page) => start.iter().map_while(|b| page.decode(&[*b]).ok()).collect(),
            _ => String::from_utf8_lossy(start).into_owned(),
        }
    }

    /// All records of the kinds that follow those that use them.
    fn look_ahead(mut self) -> Result<Vec<VecDeque<Arc<Vec<u8>>>>> {
        let mut all = vec![VecDeque::new(); self.plan.spec.types.len()];
        loop {
            let (found, broken) = self.next()?;
            if !found {
                return Ok(all);
            }
            if broken.is_some() {
                continue;
            }
            if let Ok(k) = self.kind().and_then(|k| self.fit(k).map(|()| k)) {
                if self.plan.follows[k] {
                    all[k].push_back(Arc::new(self.rec.clone()));
                }
            }
        }
    }

    fn chunk(&mut self) -> Result<Chunk> {
        let mut c = Chunk { snapshots: vec![self.current.clone()], ..Chunk::default() };
        while c.recs.len() < SOURCE_BATCH_ROWS && c.data.len() < CHUNK_BYTES {
            let (found, broken) = self.next()?;
            if !found {
                self.done = true;
                break;
            }
            if self.last && self.plan.spec.has_header_trailer && broken.is_none() && self.at_end()? {
                let text = self.start_of_record();
                let Some(count) = text.strip_prefix("TRL") else {
                    bail!("COPYBOOK_TRAILER_ERROR: last record does not start with 'TRL'");
                };
                let digits: String = count.chars().take_while(char::is_ascii_digit).collect();
                let expected = digits.parse();
                self.trailer =
                    Some(expected.with_context(|| format!("COPYBOOK_TRAILER_ERROR: invalid count in '{text}'"))?);
                self.done = true;
                break;
            }
            self.row += 1;
            let kind = match broken {
                Some(m) => Err(m),
                None => self.kind().and_then(|k| self.fit(k).map(|()| k)),
            };
            if let Ok(k) = kind {
                if self.plan.carried[k] {
                    self.current[k] = match self.plan.follows[k] {
                        true => {
                            self.ahead[k].pop_front();
                            self.ahead[k].front().cloned()
                        }
                        false => Some(Arc::new(self.rec.clone())),
                    };
                    c.snapshots.push(self.current.clone());
                }
            }
            c.recs.push(Rec {
                at: c.data.len(),
                len: self.rec.len(),
                gaps: std::mem::take(&mut self.gaps),
                row: self.row,
                kind,
                snapshot: c.snapshots.len() - 1,
            });
            c.data.extend_from_slice(&self.rec);
        }
        Ok(c)
    }

    fn kind(&self) -> Result<usize, String> {
        let Some((at, len)) = self.plan.spec.record_type else { return Ok(0) };
        let found = self.rec.get(at..at + len).unwrap_or(&[]);
        let padded = |w: &[u8]| found.starts_with(w) && found[w.len()..].iter().all(|&b| b == self.blank);
        self.when.iter().position(|w| w.iter().any(|w| padded(w))).ok_or_else(|| {
            let shown = self.encoding.decode(found).map_or_else(|_| hex::encode_upper(found), |t| t.into_owned());
            format!("UNKNOWN_RECORD_TYPE: '{shown}'")
        })
    }

    /// Check the length of a record. Blanks that were cut off at the end of a line are put back,
    /// unless that would cut a number short.
    fn fit(&mut self, kind: usize) -> Result<(), String> {
        let Some(l) = &self.plan.spec.types[kind].layout else { return Ok(()) };
        if l.has_lists() {
            return self.fit_items(l);
        }
        let len = match self.framing {
            Framing::Fixed { .. } => return Ok(()),
            _ => self.plan.spec.record_len.unwrap_or(l.record_len),
        };
        let got = self.rec.len();
        if got > len {
            // Blanks after the last field do no harm.
            if self.rec[len..].iter().all(|&b| b == self.blank) {
                self.rec.truncate(len);
                return Ok(());
            }
            return Err(format!("RECORD_TOO_LONG: expected {len} bytes, got {got}"));
        }
        if got < l.record_len {
            let cut = |c: &&FixedColumn| {
                let end = c.offset + c.len;
                let whole = match c.kind {
                    FixedKind::Text => true,
                    FixedKind::Graphic => got <= c.offset || (got - c.offset) % 2 == 0,
                    _ => false,
                };
                end > got && !whole && (c.null == NullRule::Never || c.offset < got)
            };
            if let Some(c) = l.columns.iter().find(cut) {
                return Err(format!("RECORD_TOO_SHORT: expected {len} bytes, got {got}, so '{}' is incomplete", c.name));
            }
            self.rec.resize(l.record_len, self.blank);
        }
        Ok(())
    }
}

impl<R> Frames<'_, R> {
    /// The same for a record with lists: blanks take the place of the items it does not have, so
    /// that every column is where the layout says.
    fn fit_items(&mut self, l: &FixedLayout) -> Result<(), String> {
        let got = self.rec.len();
        let extent = l.extent(&self.rec, |c, bytes| number(c, bytes, self.encoding))?;
        let (len, gaps) = match extent {
            Extent::Needs(n) => return Err(format!("RECORD_TOO_SHORT: got {got} bytes, but the number of items ends at {n}")),
            Extent::Known(len, gaps) => (len, gaps),
        };
        let filled_up = matches!(self.framing, Framing::Fixed { .. });
        if got > len && !filled_up && !self.rec[len..].iter().all(|&b| b == self.blank) {
            return Err(format!("RECORD_TOO_LONG: with its number of items it takes {len} bytes, got {got}"));
        }
        self.rec.resize(len, self.blank);
        for (at, n) in &gaps {
            self.rec.splice(at..at, std::iter::repeat_n(self.blank, *n));
        }
        if got < len {
            // Where the record ended, in the positions of the layout.
            let mut end = got;
            for (at, n) in &gaps {
                end += if *at < end { *n } else { 0 };
            }
            let cut = |c: &FixedColumn, at: usize| {
                let whole = match c.kind {
                    FixedKind::Text => true,
                    FixedKind::Graphic => end <= at || (end - at) % 2 == 0,
                    _ => false,
                };
                at + c.len > end && !whole && (c.null == NullRule::Never || at < end)
            };
            for c in &l.columns {
                let incomplete = match &c.kind {
                    FixedKind::List { item, .. } => {
                        let used = c.len - gaps.iter().find(|(at, n)| *at + n == c.offset + c.len).map_or(0, |(_, n)| *n);
                        let mut starts = (c.offset..c.offset + used).step_by(item.record_len.max(1));
                        starts.any(|s| s >= end || item.columns.iter().any(|i| cut(i, s + i.offset)))
                    }
                    _ => cut(c, c.offset),
                };
                if incomplete {
                    return Err(format!("RECORD_TOO_SHORT: with its number of items it takes {len} bytes, got {got}, so '{}' is incomplete", c.name));
                }
            }
        }
        self.gaps = gaps;
        Ok(())
    }
}

/// Running totals of the checks across chunks.
struct Totals<'a> {
    plan: &'a Plan<'a>,
    sums: Vec<i128>,
    seen: Vec<u64>,
    lost: Vec<u64>,
    trailers: Vec<u64>,
}

impl<'a> Totals<'a> {
    fn new(plan: &'a Plan) -> Self {
        let n = plan.checks.len();
        Self { plan, sums: vec![0; n], seen: vec![0; n], lost: vec![0; n], trailers: vec![0; plan.spec.types.len()] }
    }

    fn add(&mut self, s: Segment, file: &str) -> Result<()> {
        for i in 0..self.sums.len() {
            self.sums[i] = self.sums[i].checked_add(s.sums[i]).context("a total has too many digits")?;
            self.seen[i] += s.seen[i];
            self.lost[i] += s.lost[i];
        }
        let Some((kind, row, declared)) = s.end else { return Ok(()) };
        self.trailers[kind] += 1;
        for (i, c) in self.plan.checks.iter().enumerate().filter(|(_, c)| c.trailer == kind) {
            let t = &self.plan.spec.types[kind];
            let column = &columns(t)[c.column];
            let name = format!("{}.{}", t.name, column.name);
            let declared = declared[c.column].with_context(|| format!("TRAILER_EMPTY: {file} record {row}: {name} has no value"))?;
            let actual = if c.sum.is_some() { self.sums[i] } else { self.seen[i] as i128 };
            let actual_scale = match (c.record, c.sum) {
                (Some(r), Some(s)) => scale_of(&columns(&self.plan.spec.types[r])[s]),
                _ => 0,
            };
            let scale = scale_of(column).max(actual_scale);
            let up = |v: i128, from: usize| v.checked_mul(10i128.pow((scale - from) as u32));
            if up(declared, scale_of(column)).zip(up(actual, actual_scale)).is_none_or(|(a, b)| a != b) {
                let code = if c.sum.is_some() { "TRAILER_TOTAL_MISMATCH" } else { "TRAILER_COUNT_MISMATCH" };
                let lost = match self.lost[i] {
                    0 => String::new(),
                    n => format!(" ({n} rows could not be read and are missing from it)"),
                };
                bail!(
                    "{code}: {file} record {row}: {name} says {}, but {} is {}{lost}",
                    decimal_text(declared, scale_of(column)),
                    c.text,
                    decimal_text(actual, actual_scale)
                );
            }
            (self.sums[i], self.seen[i], self.lost[i]) = (0, 0, 0);
        }
        Ok(())
    }

    fn finish(&self, file: &str) -> Result<()> {
        for (i, c) in self.plan.checks.iter().enumerate() {
            let trailer = &self.plan.spec.types[c.trailer].name;
            if self.trailers[c.trailer] == 0 {
                bail!("TRAILER_MISSING: {file} has no '{trailer}' record; the file may be incomplete");
            }
            if c.record.is_some() && self.seen[i] > 0 {
                bail!("TRAILER_MISSING: {file} has {} records after the last '{trailer}'", self.seen[i]);
            }
        }
        Ok(())
    }
}

pub(crate) fn decimal_text(v: i128, scale: usize) -> String {
    let digits = format!("{:0width$}", v.unsigned_abs(), width = scale + 1);
    let (a, b) = digits.split_at(digits.len() - scale);
    format!("{}{a}{}{b}", if v < 0 { "-" } else { "" }, if scale > 0 { "." } else { "" })
}

#[derive(Clone)]
enum Cell<'a> {
    Null,
    Text(Cow<'a, str>),
    Number(i128),
    Date(i32),
    Timestamp(i64),
}

enum ColBuf {
    Text(StringBuilder),
    Int(Int64Builder),
    Decimal(Decimal128Builder, u8, i8),
    Date(Date32Builder),
    Timestamp(TimestampMicrosecondBuilder),
}

impl ColBuf {
    fn new(dt: &DataType) -> Self {
        match dt {
            DataType::Int64 => Self::Int(Int64Builder::new()),
            DataType::Decimal128(p, s) => Self::Decimal(Decimal128Builder::new(), *p, *s),
            DataType::Date32 => Self::Date(Date32Builder::new()),
            DataType::Timestamp(..) => Self::Timestamp(TimestampMicrosecondBuilder::new()),
            _ => Self::Text(StringBuilder::new()),
        }
    }

    fn push(&mut self, cell: &Cell) {
        match (self, cell) {
            (Self::Text(b), Cell::Text(t)) => b.append_value(t),
            (Self::Text(b), _) => b.append_null(),
            // `number` has checked that integers fit.
            (Self::Int(b), Cell::Number(n)) => b.append_value(*n as i64),
            (Self::Int(b), _) => b.append_null(),
            (Self::Decimal(b, ..), Cell::Number(n)) => b.append_value(*n),
            (Self::Decimal(b, ..), _) => b.append_null(),
            (Self::Date(b), Cell::Date(d)) => b.append_value(*d),
            (Self::Date(b), _) => b.append_null(),
            (Self::Timestamp(b), Cell::Timestamp(t)) => b.append_value(*t),
            (Self::Timestamp(b), _) => b.append_null(),
        }
    }

    fn finish(self) -> Result<ArrayRef> {
        Ok(match self {
            Self::Text(mut b) => Arc::new(b.finish()),
            Self::Int(mut b) => Arc::new(b.finish()),
            Self::Decimal(mut b, p, s) => Arc::new(b.finish().with_precision_and_scale(p, s)?),
            Self::Date(mut b) => Arc::new(b.finish()),
            Self::Timestamp(mut b) => Arc::new(b.finish()),
        })
    }
}

struct Decoder<'a> {
    plan: &'a Plan<'a>,
    encoding: TextEncoding,
    file: &'a str,
    double: std::cell::Cell<DoubleByte>,
}

impl<'a> Decoder<'a> {
    fn new(plan: &'a Plan, encoding: TextEncoding, file: &'a str) -> Self {
        Self { plan, encoding, file, double: Default::default() }
    }

    fn chunk(&self, chunk: &Chunk) -> Result<Decoded> {
        let types = &self.plan.spec.types;
        let checks = &self.plan.checks;
        let mut bufs: Vec<Option<(Vec<ColBuf>, Vec<i64>)>> = types.iter().map(|_| None).collect();
        let segment = || Segment {
            sums: vec![0; checks.len()],
            seen: vec![0; checks.len()],
            lost: vec![0; checks.len()],
            end: None,
        };
        let (mut current, mut segments) = (segment(), Vec::new());
        let mut reject = RejectRows::default();
        let mut valid = 0u64;
        let mut broken = None;
        // What each kind carries, with the snapshot it was read from.
        let mut carried: Vec<Option<(usize, Result<Vec<Cell>, String>)>> = types.iter().map(|_| None).collect();
        let mut cells: Vec<Cell> = Vec::new();
        for r in &chunk.recs {
            let rec = &chunk.data[r.at..r.at + r.len];
            let mut result: Result<(), String> = Ok(());
            cells.clear();
            match &r.kind {
                Err(m) => result = Err(m.clone()),
                Ok(k) => {
                    for c in columns(&types[*k]) {
                        match self.value(columns(&types[*k]), c, rec) {
                            Ok(cell) => cells.push(cell),
                            Err(m) => {
                                result = Err(format!("field '{}': {m}", c.name));
                                break;
                            }
                        }
                    }
                    if result.is_ok() && !self.plan.carry[*k].is_empty() {
                        if carried[*k].as_ref().is_none_or(|(s, _)| *s != r.snapshot) {
                            carried[*k] = Some((r.snapshot, self.carried(*k, &chunk.snapshots[r.snapshot])));
                        }
                        match carried[*k].as_ref().map(|(_, c)| c) {
                            Some(Ok(more)) => cells.extend(more.iter().cloned()),
                            Some(Err(m)) => result = Err(m.clone()),
                            None => {}
                        }
                    }
                }
            }
            let kind = r.kind.as_ref().ok().copied();
            for (i, c) in checks.iter().enumerate() {
                if c.record.is_some() && c.record != kind {
                    continue;
                }
                current.seen[i] += 1;
                if let Some(col) = c.sum {
                    match (&result, cells.get(col)) {
                        (Ok(()), Some(Cell::Number(n))) => {
                            current.sums[i] = current.sums[i].checked_add(*n).context("a total has too many digits")?;
                        }
                        (Ok(()), _) => {}
                        (Err(_), _) => current.lost[i] += 1,
                    }
                }
            }
            match (result, kind) {
                (Ok(()), Some(k)) => {
                    if checks.iter().any(|c| c.trailer == k) {
                        let numbers = cells.iter().map(|c| if let Cell::Number(n) = c { Some(*n) } else { None });
                        current.end = Some((k, r.row, numbers.collect()));
                        segments.push(std::mem::replace(&mut current, segment()));
                    }
                    if types[k].layout.is_some() {
                        let (cols, rows) = bufs[k].get_or_insert_with(|| {
                            let fields = self.plan.schemas[k].fields();
                            let own = fields[..fields.len() - 2].iter();
                            (own.map(|f| ColBuf::new(f.data_type())).collect(), Vec::new())
                        });
                        for (b, c) in cols.iter_mut().zip(&cells) {
                            b.push(c);
                        }
                        rows.push(r.row);
                    }
                    valid += 1;
                }
                (Err(m), kind) => {
                    if kind.is_some_and(|k| checks.iter().any(|c| c.trailer == k)) {
                        broken = Some((r.row, m));
                        break;
                    }
                    reject.push(self.file, r.row, self.raw(rec, &r.gaps), m);
                }
                (Ok(()), None) => {}
            }
        }
        if !checks.is_empty() {
            segments.push(current);
        }
        let mut rows = Vec::new();
        for (k, buf) in bufs.into_iter().enumerate() {
            let Some((cols, numbers)) = buf else { continue };
            let mut arrays = cols.into_iter().map(ColBuf::finish).collect::<Result<Vec<_>>>()?;
            arrays.push(Arc::new(StringArray::from(vec![self.file; numbers.len()])));
            let numbers = Int64Array::from(numbers);
            arrays.push(Arc::new(numbers.clone()));
            let mut batch = RecordBatch::try_new(self.plan.schemas[k].clone(), arrays)?;
            if let Some(step) = &self.plan.spec.step {
                let raw = |i| {
                    let r = &chunk.recs[(numbers.value(i) - chunk.recs[0].row) as usize];
                    self.raw(&chunk.data[r.at..r.at + r.len], &r.gaps)
                };
                let bad = reject.len();
                batch = reject.after(step.as_ref(), (k, batch), self.file, |i| numbers.value(i), raw)?;
                valid -= (reject.len() - bad) as u64;
            }
            rows.push((k, batch));
        }
        Ok(Decoded { rows, reject, segments, valid, double: self.double.get(), broken })
    }

    /// A rejected record as text where it is text, otherwise in hexadecimal.
    fn raw(&self, rec: &[u8], gaps: &[(usize, usize)]) -> String {
        let mut without = Cow::Borrowed(rec);
        // From the last, because each stands where it is with those before it.
        for (at, n) in gaps.iter().rev() {
            without.to_mut().drain(at..&(at + n));
        }
        let rec = &without[..];
        match self.encoding.decode(rec) {
            Ok(t) if !self.plan.binary && !self.encoding.is_ebcdic() => t.into_owned(),
            _ => hex::encode_upper(rec),
        }
    }

    fn carried<'c>(&self, kind: usize, from: &'c Snapshot) -> Result<Vec<Cell<'c>>, String> {
        let types = &self.plan.spec.types;
        self.plan.carry[kind]
            .iter()
            .map(|&(k, col)| {
                let c = &columns(&types[k])[col];
                let rec = from[k].as_ref().ok_or_else(|| {
                    let place = if self.plan.follows[k] { "after" } else { "before" };
                    format!("NO_HEADER: no '{}' record comes {place} it", types[k].name)
                })?;
                self.value(columns(&types[k]), c, rec)
                    .map_err(|m| format!("its '{}' record, field '{}': {m}", types[k].name, c.name))
            })
            .collect()
    }

    fn value<'c>(&self, all: &[FixedColumn], c: &FixedColumn, rec: &'c [u8]) -> Result<Cell<'c>, String> {
        let bytes = &rec[c.offset..c.offset + c.len];
        let FixedKind::List { count, item, .. } = &c.kind else { return self.cell(c, bytes) };
        let count = all.iter().find(|c| c.name == *count).ok_or("its number of items is not read")?;
        let n = number(count, &rec[count.offset..count.offset + count.len], self.encoding)?;
        let mut out = String::from("[");
        // `fit_items` has checked the number.
        for i in 0..n as usize {
            out.push_str(if i > 0 { ",{" } else { "{" });
            let of_item = &bytes[i * item.record_len..];
            for (k, c) in item.columns.iter().enumerate() {
                let cell = self.cell(c, &of_item[c.offset..c.offset + c.len]).map_err(|m| format!("item {}, '{}': {m}", i + 1, c.name))?;
                let text = |t: &str| serde_json::Value::from(t).to_string();
                let value = match cell {
                    Cell::Null => "null".to_string(),
                    Cell::Text(t) => text(&t),
                    // A number with decimals as text: JSON readers would make it a floating-point one.
                    Cell::Number(n) if c.integer => n.to_string(),
                    Cell::Number(n) => text(&decimal_text(n, scale_of(c))),
                    Cell::Date(d) => text(&(DateTime::UNIX_EPOCH.date_naive() + chrono::TimeDelta::days(d as i64)).to_string()),
                    Cell::Timestamp(t) => text(&DateTime::from_timestamp_micros(t).unwrap_or_default().naive_utc().to_string()),
                };
                out.push_str(&format!("{}{}:{value}", if k > 0 { "," } else { "" }, text(&c.name)));
            }
            out.push('}');
        }
        out.push(']');
        Ok(Cell::Text(Cow::Owned(out)))
    }

    fn cell<'c>(&self, c: &FixedColumn, bytes: &'c [u8]) -> Result<Cell<'c>, String> {
        let enc = self.encoding;
        if means_null(c, bytes, enc) {
            return Ok(Cell::Null);
        }
        match &c.kind {
            FixedKind::List { .. } => Err("a list in a list is not supported".to_string()),
            FixedKind::Text | FixedKind::Graphic | FixedKind::National => {
                let text = enc.decode_field(&c.kind, bytes)?;
                if enc.is_ebcdic() && !text.is_empty() && (c.kind == FixedKind::Graphic || (c.kind == FixedKind::Text && bytes.contains(&0x0E))) {
                    let mut double = self.double.get();
                    let own_characters = text.chars().any(|c| ('\u{E000}'..='\u{F8FF}').contains(&c));
                    double.add(DoubleByte { found: true, own_characters });
                    self.double.set(double);
                }
                Ok(Cell::Text(text))
            }
            FixedKind::Date(p) => {
                let t = moment(p, &enc.decode(bytes)?)?;
                Ok(Cell::Date((t.date() - DateTime::UNIX_EPOCH.date_naive()).num_days() as i32))
            }
            FixedKind::Timestamp(p) => Ok(Cell::Timestamp(moment(p, &enc.decode(bytes)?)?.and_utc().timestamp_micros())),
            _ => number(c, bytes, enc).map(Cell::Number),
        }
    }
}

pub(crate) fn means_null(c: &FixedColumn, bytes: &[u8], enc: TextEncoding) -> bool {
    match &c.null {
        NullRule::Never => false,
        NullRule::Blank if c.kind == FixedKind::National => enc.decode_field(&c.kind, bytes).is_ok_and(|t| t.is_empty()),
        NullRule::Blank => {
            let zero = if enc.is_ebcdic() { 0xF0 } else { b'0' };
            let date = matches!(c.kind, FixedKind::Date(_) | FixedKind::Timestamp(_));
            let binary = matches!(c.kind, FixedKind::Packed { .. } | FixedKind::Binary { .. });
            // Zero bytes in a binary number are the number zero.
            let empty = |&b: &u8| b == enc.blank() || (b == 0 && !binary);
            bytes.iter().all(empty) || (date && bytes.iter().all(|&b| b == zero))
        }
        NullRule::Text(null) => match c.kind {
            FixedKind::Packed { scale, .. } | FixedKind::Binary { scale, .. } => {
                let v = parse_number(null, 38, scale, '.');
                v.is_ok() && v == number(c, bytes, enc)
            }
            _ => enc.decode_field(&c.kind, bytes).is_ok_and(|t| t.trim() == null.trim()),
        },
    }
}

fn moment(p: &ir::dates::DatePattern, text: &str) -> Result<NaiveDateTime, String> {
    p.parse(text).ok_or_else(|| format!("'{text}' is not a date written as {p}"))
}

/// The number without its decimal point.
fn number(c: &FixedColumn, bytes: &[u8], enc: TextEncoding) -> Result<i128, String> {
    let (v, digits) = match c.kind {
        FixedKind::Zoned { digits, scale, signed, leading, separate } => {
            (decode_zoned(bytes, scale, signed, leading, separate, enc.is_ebcdic())?, digits)
        }
        FixedKind::Packed { digits, .. } => (decode_comp3(bytes).map_err(|e| e.to_string())?, digits),
        FixedKind::Binary { digits, signed, little_endian, .. } => {
            let mut v = if signed && bytes[if little_endian { bytes.len() - 1 } else { 0 }] >= 0x80 { -1i128 } else { 0 };
            for i in 0..bytes.len() {
                v = v << 8 | bytes[if little_endian { bytes.len() - 1 - i } else { i }] as i128;
            }
            // A binary number can hold more than its picture says.
            (v, if c.integer { 38 } else { digits })
        }
        FixedKind::Number { digits, scale, point } => (parse_number(&enc.decode(bytes)?, digits, scale, point)?, digits),
        _ => return Err("not a number".to_string()),
    };
    if v.unsigned_abs() >= 10u128.pow(digits as u32) {
        return Err(format!("the number has more than {digits} digits"));
    }
    if c.integer && i64::try_from(v).is_err() {
        return Err("the number does not fit in 64 bits".to_string());
    }
    Ok(v)
}

/// Digits with a written decimal point. The sign may stand before or after them.
pub(crate) fn parse_number(text: &str, digits: usize, scale: usize, point: char) -> Result<i128, String> {
    let t = text.trim();
    let fail = || if t.is_empty() { "no digits".to_string() } else { format!("'{t}' is not a number") };
    let (negative, t) = match (t.strip_prefix('-').or(t.strip_suffix('-')), t.strip_prefix('+').or(t.strip_suffix('+'))) {
        (Some(r), _) => (true, r),
        (_, Some(r)) => (false, r),
        _ => (false, t),
    };
    let (whole, part) = t.split_once(point).unwrap_or((t, ""));
    if whole.len() + part.len() == 0 || !whole.bytes().chain(part.bytes()).all(|b| b.is_ascii_digit()) {
        return Err(fail());
    }
    let (kept, rest) = part.split_at(part.len().min(scale));
    if rest.bytes().any(|b| b != b'0') {
        return Err(format!("'{t}' has more than {scale} decimals"));
    }
    let mut v = 0i128;
    for b in whole.bytes().chain(kept.bytes()).chain(std::iter::repeat_n(b'0', scale - kept.len())) {
        v = v.checked_mul(10).and_then(|v| v.checked_add((b - b'0') as i128)).ok_or_else(|| format!("the number has more than {digits} digits"))?;
    }
    Ok(if negative { -v } else { v })
}

/// Decode zoned digits. The byte with the sign has EBCDIC zone `C`/`F` for plus and `D` for minus;
/// the ASCII form of the same bytes is `{A-I` for plus and `}J-R` for minus.
fn decode_zoned(
    bytes: &[u8],
    scale: usize,
    signed: bool,
    leading: bool,
    separate: bool,
    ebcdic: bool,
) -> Result<i128, String> {
    let (plus, minus, blank, point) = if ebcdic { (0x4E, 0x60, 0x40, 0x4B) } else { (b'+', b'-', b' ', b'.') };
    let mut b = bytes;
    let mut negative = false;
    let mut written = separate;
    if separate {
        let (sign, rest) = if leading { b.split_first() } else { b.split_last() }.ok_or("no digits")?;
        negative = match *sign {
            s if s == minus => true,
            s if s == plus || s == blank => false,
            s => return Err(format!("invalid sign byte 0x{s:02X}")),
        };
        b = rest;
    }
    while b.first() == Some(&blank) {
        b = &b[1..];
    }
    // With decimals the last digit's place matters, so blanks after it are an error.
    while scale == 0 && b.last() == Some(&blank) {
        b = &b[..b.len() - 1];
    }
    // A separate sign is not standard for these pictures but common in ASCII extracts.
    if signed && !separate && !ebcdic && matches!(b.first(), Some(b'+' | b'-')) {
        negative = b[0] == minus;
        b = &b[1..];
        written = true;
    }
    if b.is_empty() {
        return Err("no digits".to_string());
    }
    let mut value = 0i128;
    let sign_at = if leading { 0 } else { b.len() - 1 };
    for (i, &x) in b.iter().enumerate() {
        let sign_byte = signed && !written && i == sign_at;
        let digit = if ebcdic {
            match (x >> 4, x & 0x0F) {
                (0xF, d @ 0..=9) => d,
                (0xC, d @ 0..=9) if sign_byte => d,
                (0xD, d @ 0..=9) if sign_byte => {
                    negative = true;
                    d
                }
                _ if x == point => return Err(WRITTEN_POINT.to_string()),
                _ => return Err(format!("invalid zoned byte 0x{x:02X}")),
            }
        } else {
            match x {
                b'0'..=b'9' => x - b'0',
                b'{' if sign_byte => 0,
                b'A'..=b'I' if sign_byte => x - b'A' + 1,
                b'}' | b'J'..=b'R' if sign_byte => {
                    negative = true;
                    if x == b'}' { 0 } else { x - b'J' + 1 }
                }
                b'.' => return Err(WRITTEN_POINT.to_string()),
                _ => return Err(format!("invalid zoned byte 0x{x:02X}")),
            }
        };
        value = value.checked_mul(10).and_then(|v| v.checked_add(digit as i128)).ok_or("too many digits")?;
    }
    Ok(if negative { -value } else { value })
}

const WRITTEN_POINT: &str =
    "the decimal point is written in the file, but the layout says it is not; use \"decimal(p, s) width N\"";

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::datatypes::Int64Type;
    use operators::blocks::BLOCK_BYTES;

    /// A file of several blocks, where record `i` holds the number `i`, or a letter in every
    /// thousandth.
    #[test]
    fn rows_keep_their_order_and_number_over_the_cuts() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.dat");
        let count = 5 * BLOCK_BYTES as i64 / 2 / 41;
        let number = FixedKind::Number { digits: 10, scale: 0, point: '.' };
        let column = FixedColumn { name: "n".into(), offset: 0, len: 10, kind: number, null: NullRule::Never, integer: true };
        let layout = FixedLayout { columns: vec![column], record_len: 40 };
        for (binary_end, header) in [(false, false), (false, true), (true, false), (true, true)] {
            let end = if binary_end { "" } else { "\n" };
            let mut text = String::new();
            if header {
                text += &format!("{:<40}{end}", "HDR");
            }
            for i in 1..=count {
                text += &if i % 1000 == 0 { format!("{:<40}{end}", "x") } else { format!("{i:<40}{end}") };
            }
            if header {
                text += &format!("{:<40}{end}", format!("TRL{count}"));
            }
            std::fs::write(&path, &text).unwrap();
            for threads in [1, 4] {
                let spec = FixedSpec {
                    types: vec![FixedType { layout: Some(layout.clone()), ..Default::default() }],
                    encoding: Some(TextEncoding::Ascii),
                    record_end: if binary_end { RecordEnd::None } else { RecordEnd::Newline },
                    has_header_trailer: header,
                    threads,
                    ..Default::default()
                };
                let (mut good, mut bad) = (0, 0);
                let mut next = 1;
                let (counts, _) = stream_fixed(std::slice::from_ref(&path), &spec, &mut |kind, b| {
                    if kind.is_none() {
                        for row in b.column(1).as_primitive::<Int64Type>().values() {
                            bad += 1;
                            assert_eq!(*row, bad * 1000);
                        }
                        return Ok(());
                    }
                    let [n, row] = [0, 2].map(|c| b.column(c).as_primitive::<Int64Type>().values());
                    for (n, row) in n.iter().zip(row) {
                        next += (next % 1000 == 0) as i64;
                        assert_eq!((*n, *row), (next, next));
                        next += 1;
                        good += 1;
                    }
                    Ok(())
                })
                .unwrap();
                assert_eq!((good + bad, bad), (count, count / 1000));
                assert_eq!((counts.raw_rows as i64, counts.reject_rows as i64), (count, bad));
            }
        }
    }
}
