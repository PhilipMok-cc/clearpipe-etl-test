//! JSON and XML: nested documents to rows.
//!
//! The file is read once from front to back. The reader only finds where each unit (usually the
//! element that makes a row) begins and ends; threads take the units apart, and the rows are put
//! back in the order of the file.

use std::borrow::Cow;
use std::io::{self, BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{anyhow, bail, Context, Result};
use chrono::DateTime;
use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::Int64Type;
use encoding_rs::{Encoding, UTF_8};
use ir::tree::{TreeColumn, TreePath};
use ir::{ColumnSpec, FieldType};
use operators::text_file::{open_file, BadText, Through, Utf8Reader};
use operators::{parse_value, ParsedCell, RejectRows, RowBuilder, RowSink, SourceCounts, SOURCE_BATCH_ROWS};
use quick_xml::events::{BytesStart, Event};
use quick_xml::{Reader, XmlVersion};

/// Text handed to one thread at a time.
const CHUNK: usize = 1 << 20;
const MAX_DEPTH: usize = 200;
/// Each name is compared with those before it, so very many would take for ever.
const MAX_ATTRIBUTES: usize = 1000;

pub struct TreeSpec<'a> {
    pub xml: bool,
    pub rows: &'a [String],
    pub lines: Option<bool>,
    pub encoding: Option<&'a str>,
    pub schema: &'a [ColumnSpec],
    pub columns: &'a [TreeColumn],
    /// Append `_source_file` and `_source_row`.
    pub lineage: bool,
    /// Zone for times that are written with an offset.
    pub timezone: &'a str,
    pub threads: usize,
    pub through: Option<&'a dyn Through>,
}

/// Read the files; also returns remarks for the person who runs the job.
pub fn stream_tree(paths: &[PathBuf], spec: &TreeSpec, sink: &mut RowSink) -> Result<(SourceCounts, Vec<String>)> {
    let zone: chrono_tz::Tz =
        spec.timezone.parse().map_err(|_| anyhow!("the time zone '{}' is not known", spec.timezone))?;
    let mut counts = SourceCounts::default();
    let mut found = vec![false; spec.columns.len()];
    let mut notes = Vec::new();
    for path in paths {
        let label = path.file_name().and_then(|n| n.to_str()).unwrap_or("unknown");
        let at = || format!("cannot read '{}'", path.display());
        let encoding = file_encoding(path, spec).with_context(at)?;
        let open = || -> io::Result<_> {
            Ok(BufReader::with_capacity(1 << 17, Utf8Reader::new(open_file(path, spec.through)?, encoding, BadText::Refuse)))
        };
        let mut job = Job {
            taker: Taker { spec, zone, label, level: 0, outer: Vec::new() },
            queue: Vec::new(),
            current: Units::default(),
            counts: SourceCounts::default(),
            found: &mut found,
            seen: false,
            sink,
        };
        if spec.xml {
            read_xml(&mut job, open).with_context(at)?;
        } else {
            read_json(&mut job, open).with_context(at)?;
        }
        job.flush(true)?;
        let rows = spec.rows.join("/");
        if job.counts.raw_rows == 0 && !job.seen {
            bail!("ROWS_NOT_FOUND: '{}' has nothing at '{rows}'", path.display());
        }
        if job.counts.raw_rows == 0 {
            notes.push(format!("'{label}' has no rows at '{rows}'"));
        }
        counts.raw_rows += job.counts.raw_rows;
        counts.valid_rows += job.counts.valid_rows;
        counts.reject_rows += job.counts.reject_rows;
    }
    if counts.raw_rows > 0 {
        for (c, _) in spec.schema.iter().zip(&found).filter(|(_, f)| !**f) {
            notes.push(format!("column '{}' was not found in any row", c.name));
        }
    }
    Ok((counts, notes))
}

// --- Reading text ------------------------------------------------------------------------------

fn file_encoding(path: &Path, spec: &TreeSpec) -> Result<&'static Encoding> {
    let named = |n: &str| Encoding::for_label(n.as_bytes()).ok_or_else(|| anyhow!("the encoding '{n}' is not known"));
    if let Some(n) = spec.encoding {
        return named(n);
    }
    let mut start = Vec::new();
    open_file(path, spec.through)?.take(512).read_to_end(&mut start)?;
    if let Some((e, _)) = Encoding::for_bom(&start) {
        return Ok(e);
    }
    if spec.xml && start.starts_with(b"<?xml") {
        let text = String::from_utf8_lossy(&start);
        let declaration = text.split("?>").next().unwrap_or_default();
        if let Some((_, rest)) = declaration.split_once("encoding") {
            if let Some(n) = rest.split(['"', '\'']).nth(1) {
                return named(n);
            }
        }
    }
    Ok(UTF_8)
}

// --- Handing units to the threads --------------------------------------------------------------

#[derive(Default)]
struct Units {
    text: String,
    /// Where each unit ends in `text`.
    ends: Vec<usize>,
}

/// Takes units apart; shared by the threads.
struct Taker<'a> {
    spec: &'a TreeSpec<'a>,
    zone: chrono_tz::Tz,
    label: &'a str,
    /// How deep the units are: the number of names of `rows` that lead to them.
    level: usize,
    /// What is above the units, outermost first, each as a document of its own.
    outer: Vec<String>,
}

struct Job<'a, 's> {
    taker: Taker<'a>,
    queue: Vec<Units>,
    current: Units,
    counts: SourceCounts,
    found: &'a mut Vec<bool>,
    /// The place of the rows exists, even if nothing is there.
    seen: bool,
    sink: &'a mut RowSink<'s>,
}

impl Job<'_, '_> {
    /// Call after appending one unit to `current.text`.
    fn end_unit(&mut self) -> Result<()> {
        self.current.ends.push(self.current.text.len());
        if self.current.text.len() >= CHUNK {
            self.queue.push(std::mem::take(&mut self.current));
            if self.queue.len() >= self.taker.spec.threads.max(1) {
                self.flush(false)?;
            }
        }
        Ok(())
    }

    fn flush(&mut self, all: bool) -> Result<()> {
        if all {
            self.queue.push(std::mem::take(&mut self.current));
        }
        let queue = std::mem::take(&mut self.queue);
        let taker = &self.taker;
        let done: Vec<Result<Taken>> = if queue.len() == 1 {
            vec![taker.take(&queue[0])]
        } else {
            std::thread::scope(|s| {
                let running: Vec<_> = queue.iter().map(|u| s.spawn(move || taker.take(u))).collect();
                running.into_iter().map(|h| h.join().unwrap_or_else(|_| Err(anyhow!("a decoding thread failed")))).collect()
            })
        };
        for t in done {
            let mut t = t?;
            let before = self.counts.raw_rows as i64;
            self.counts.raw_rows += t.rows as u64;
            self.counts.reject_rows += t.reject.len() as u64;
            self.seen |= t.seen;
            for (a, b) in self.found.iter_mut().zip(t.found) {
                *a |= b;
            }
            t.reject.add_to_rows(before);
            let mut reject = Some(t.reject);
            for batch in t.valid {
                self.counts.valid_rows += batch.num_rows() as u64;
                let batch = if self.taker.spec.lineage { add_to_rows(batch, before)? } else { batch };
                (self.sink)(batch, reject.take().unwrap_or_default().take_batch()?)?;
            }
        }
        Ok(())
    }
}

/// The threads number the rows from 1; `before` rows came earlier in the file.
fn add_to_rows(batch: RecordBatch, before: i64) -> Result<RecordBatch> {
    let mut columns = batch.columns().to_vec();
    let last = columns.pop().context("no row numbers")?;
    let numbers = last.as_any().downcast_ref::<Int64Array>().context("no row numbers")?;
    columns.push(Arc::new(numbers.unary::<_, Int64Type>(|n| n + before)));
    Ok(RecordBatch::try_new(batch.schema(), columns)?)
}

// --- From a unit to rows -----------------------------------------------------------------------

/// A JSON value or an XML element.
#[derive(Debug, Default)]
struct Node<'t> {
    /// Text of a single value; `None` for null, and for anything with parts.
    text: Option<Cow<'t, str>>,
    /// A JSON list. Its elements stand for themselves wherever the list is mentioned.
    list: bool,
    /// Has parts, so it is not a single value.
    parts: bool,
    children: Vec<(Cow<'t, str>, Node<'t>)>,
}

impl<'t> Node<'t> {
    fn is_null(&self) -> bool {
        self.text.is_none() && !self.list && !self.parts
    }

    /// Give everything that `names` leads to.
    fn find<'n>(&'n self, names: &[String], hits: &mut Vec<&'n Node<'t>>) {
        if self.list {
            self.children.iter().for_each(|(_, c)| c.find(names, hits));
        } else if let Some((first, rest)) = names.split_first() {
            self.children.iter().filter(|(n, _)| n == first).for_each(|(_, c)| c.find(rest, hits));
        } else {
            hits.push(self);
        }
    }
}

/// More than one value where one is wanted.
pub const SEVERAL_VALUES: &str = "SEVERAL_VALUES";
/// An object, or an element with others inside.
pub const NOT_A_SINGLE_VALUE: &str = "NOT_A_SINGLE_VALUE";

/// The one value among what was found, or the code of what is wrong with it.
fn single<'n>(xml: bool, hits: &[&'n Node]) -> Result<Option<&'n str>, &'static str> {
    match hits {
        [] => Ok(None),
        [one] if one.parts => Err(NOT_A_SINGLE_VALUE),
        // An empty element is how XML writes "nothing".
        [one] => Ok(one.text.as_deref().filter(|t| !xml || !t.is_empty())),
        _ => Err(SEVERAL_VALUES),
    }
}

/// Why a text gives no value.
#[derive(Debug, PartialEq, Eq)]
pub enum NoValue {
    /// It is not correct JSON or XML; the message begins with its code.
    Unreadable(String),
    /// [`SEVERAL_VALUES`] or [`NOT_A_SINGLE_VALUE`].
    Unclear(&'static str),
}

/// The value at `names` in one JSON or XML text, found by the same rules as in a file. In XML the
/// first name is the outermost element.
pub fn value_at(xml: bool, text: &str, names: &[String]) -> Result<Option<String>, NoValue> {
    let text = text.trim_start_matches('\u{feff}');
    if text.trim().is_empty() {
        return Ok(None);
    }
    let node = if xml { parse_xml_document(text) } else { parse_json(text) }.map_err(NoValue::Unreadable)?;
    let mut hits = Vec::new();
    node.find(names, &mut hits);
    Ok(single(xml, &hits).map_err(NoValue::Unclear)?.map(String::from))
}

/// Whether a document has the place where the rows are, even if there are none. Fails when it is not
/// correct JSON or XML.
pub fn has_place(xml: bool, text: &str, names: &[String]) -> Result<bool, String> {
    fn has(node: &Node, names: &[String]) -> bool {
        match names {
            _ if node.list => node.children.is_empty() || node.children.iter().any(|(_, c)| has(c, names)),
            [] => true,
            [first, rest @ ..] => node.children.iter().any(|(n, c)| n == first && (rest.is_empty() || has(c, rest))),
        }
    }
    let node = if xml { parse_xml_document(text) } else { parse_json(text) }?;
    Ok(has(&node, names))
}

/// A whole XML document as a JSON value, `{"<outermost element>": …}`, with every value as text. An
/// attribute is `@name`, an element that repeats is a list, and one that is empty or marked as nil
/// is null. The text of an element that also has attributes has the name `""`.
pub fn xml_to_json(text: &str) -> Result<serde_json::Value, String> {
    fn value(node: Node) -> serde_json::Value {
        use serde_json::{map::Entry, Map, Value};
        let text = node.text.filter(|t| !t.is_empty()).map_or(Value::Null, |t| t.into_owned().into());
        if node.children.is_empty() {
            return text;
        }
        let mut all = Map::new();
        if !node.parts {
            all.insert(String::new(), text);
        }
        for (name, child) in node.children {
            let child = value(child);
            match all.entry(name) {
                Entry::Vacant(e) => drop(e.insert(child)),
                Entry::Occupied(mut e) => match e.get_mut() {
                    Value::Array(list) => list.push(child),
                    one => *one = Value::Array(vec![one.take(), child]),
                },
            }
        }
        Value::Object(all)
    }
    parse_xml_document(text.trim_start_matches('\u{feff}')).map(value)
}

struct Taken {
    valid: Vec<RecordBatch>,
    reject: RejectRows,
    rows: i64,
    found: Vec<bool>,
    seen: bool,
}

struct Rows<'a> {
    builder: RowBuilder<'a>,
    out: Taken,
}

impl Taker<'_> {
    fn take(&self, units: &Units) -> Result<Taken> {
        let outer = self.outer.iter().map(|t| self.parse(t).map_err(|m| anyhow!(m))).collect::<Result<Vec<_>>>()?;
        let mut rows = Rows {
            builder: RowBuilder::new(self.spec.schema, self.spec.lineage.then_some(self.label)),
            out: Taken {
                valid: Vec::new(),
                reject: RejectRows::default(),
                rows: 0,
                found: vec![false; self.spec.columns.len()],
                seen: false,
            },
        };
        let mut from = 0;
        for &end in &units.ends {
            let text = &units.text[from..end];
            from = end;
            match self.parse(text) {
                Ok(unit) => {
                    let mut above: Vec<&Node> = outer.iter().collect();
                    self.expand(&unit, &self.spec.rows[self.level..], &mut above, text, &mut rows)?;
                }
                Err(m) => {
                    rows.out.rows += 1;
                    rows.out.reject.push(self.label, rows.out.rows, shorten(text), m);
                }
            }
        }
        rows.out.valid.push(rows.builder.take_batch()?);
        Ok(rows.out)
    }

    fn parse<'t>(&self, text: &'t str) -> Result<Node<'t>, String> {
        if self.spec.xml { parse_xml(text) } else { parse_json(text) }
    }

    fn expand<'n, 't>(
        &self,
        node: &'n Node<'t>,
        names: &[String],
        above: &mut Vec<&'n Node<'t>>,
        text: &str,
        rows: &mut Rows,
    ) -> Result<()> {
        if node.list {
            for (_, c) in &node.children {
                self.expand(c, names, above, text, rows)?;
            }
            return Ok(());
        }
        let Some((first, rest)) = names.split_first() else { return self.row(node, above, text, rows) };
        above.push(node);
        for (_, c) in node.children.iter().filter(|(n, _)| n == first) {
            rows.out.seen |= rest.is_empty();
            if self.spec.xml || !c.is_null() {
                self.expand(c, rest, above, text, rows)?;
            }
        }
        above.pop();
        Ok(())
    }

    fn row(&self, node: &Node, above: &[&Node], text: &str, rows: &mut Rows) -> Result<()> {
        rows.out.rows += 1;
        let mut cells = Vec::with_capacity(self.spec.columns.len());
        let mut hits = Vec::new();
        for (i, (c, spec)) in self.spec.columns.iter().zip(self.spec.schema).enumerate() {
            let TreePath { up, names } = &c.path;
            hits.clear();
            if *up == 0 { node } else { above[above.len() - up] }.find(names, &mut hits);
            rows.out.found[i] |= !hits.is_empty();
            let cell = match single(self.spec.xml, &hits) {
                Ok(text) => self.cell(text, spec, c),
                Err(code) => Err(format!("{code}:{}", spec.name)),
            };
            match cell {
                Ok(v) => cells.push(v),
                Err(m) => {
                    rows.out.reject.push(self.label, rows.out.rows, shorten(text), m);
                    return Ok(());
                }
            }
        }
        rows.builder.push(cells, rows.out.rows);
        if rows.builder.len() >= SOURCE_BATCH_ROWS {
            rows.out.valid.push(rows.builder.take_batch()?);
        }
        Ok(())
    }

    fn cell(&self, text: Option<&str>, spec: &ColumnSpec, column: &TreeColumn) -> Result<ParsedCell, String> {
        let Some(text) = text else { return parse_value(None, spec, None) };
        if spec.field_type == FieldType::String {
            return parse_value(Some(text), spec, None);
        }
        let text = text.trim();
        if text.is_empty() {
            return parse_value(None, spec, None);
        }
        let pattern = column.pattern.as_ref();
        match spec.field_type {
            FieldType::Int64 | FieldType::Decimal { .. } => parse_value(Some(&plain_number(text)), spec, None),
            FieldType::Boolean if text == "1" || text == "0" => Ok(ParsedCell::Boolean(Some(text == "1"))),
            FieldType::Timestamp if pattern.is_none() => match DateTime::parse_from_rfc3339(text) {
                Ok(t) => {
                    let local = t.with_timezone(&self.zone).naive_local();
                    Ok(ParsedCell::Timestamp(Some(local.and_utc().timestamp_micros())))
                }
                Err(_) => parse_value(Some(text), spec, None),
            },
            // XML allows a zone after a date.
            FieldType::Date if pattern.is_none() && self.spec.xml => {
                let zone = text.get(10..).unwrap_or_default();
                let known = zone == "Z" || (zone.len() == 6 && zone.starts_with(['+', '-']) && zone.as_bytes()[3] == b':');
                parse_value(Some(if known { &text[..10] } else { text }), spec, None)
            }
            _ => parse_value(Some(text), spec, pattern),
        }
    }
}

fn shorten(text: &str) -> String {
    match text.char_indices().nth(2000) {
        Some((i, _)) => format!("{}…", &text[..i]),
        None => text.to_string(),
    }
}

/// `1.50e3` as `1500`, `2.500` as `2.5`; anything that is not a number stays as it is.
pub(crate) fn plain_number(text: &str) -> Cow<'_, str> {
    let (mantissa, exponent) = match text.split_once(['e', 'E']) {
        Some((m, e)) => match e.parse::<i32>() {
            Ok(e) if e.abs() <= 100 => (m, e),
            _ => return text.into(),
        },
        None => (text, 0),
    };
    if exponent == 0 && !mantissa.contains('.') {
        return mantissa.into();
    }
    let (sign, digits) = match mantissa.strip_prefix('-') {
        Some(d) => ("-", d),
        None => ("", mantissa),
    };
    let (whole, part) = digits.split_once('.').unwrap_or((digits, ""));
    if whole.is_empty() || !whole.bytes().chain(part.bytes()).all(|b| b.is_ascii_digit()) {
        return text.into();
    }
    let mut all = format!("{whole}{part}");
    let mut point = whole.len() as i32 + exponent;
    if point <= 0 {
        all.insert_str(0, &"0".repeat((1 - point) as usize));
        point = 1;
    }
    while (all.len() as i32) < point {
        all.push('0');
    }
    let (whole, part) = all.split_at(point as usize);
    let (whole, part) = (whole.trim_start_matches('0'), part.trim_end_matches('0'));
    let whole = if whole.is_empty() { "0" } else { whole };
    if part.is_empty() { format!("{sign}{whole}") } else { format!("{sign}{whole}.{part}") }.into()
}

// --- JSON --------------------------------------------------------------------------------------

fn parse_json(text: &str) -> Result<Node<'_>, String> {
    // This also limits how deep the text can be nested.
    serde_json::from_str::<serde::de::IgnoredAny>(text).map_err(|e| format!("JSON_PARSE_ERROR: {e}"))?;
    let mut at = 0;
    json_value(text, &mut at).ok_or_else(|| "JSON_PARSE_ERROR: wrong escape in a text".to_string())
}

/// `text` is known to be valid, except for what its escapes stand for.
fn json_value<'t>(text: &'t str, at: &mut usize) -> Option<Node<'t>> {
    let b = text.as_bytes();
    let space = |at: &mut usize| *at += b[*at..].iter().take_while(|c| c.is_ascii_whitespace()).count();
    space(at);
    let node = match *b.get(*at)? {
        b'"' => Node { text: Some(json_text(text, at)?), ..Node::default() },
        open @ (b'{' | b'[') => {
            *at += 1;
            let list = open == b'[';
            let mut children = Vec::new();
            loop {
                space(at);
                match *b.get(*at)? {
                    b'}' | b']' => break,
                    b',' => *at += 1,
                    _ => {
                        let mut name = Cow::Borrowed("");
                        if !list {
                            name = json_text(text, at)?;
                            space(at);
                            *at += 1;
                        }
                        children.push((name, json_value(text, at)?));
                    }
                }
            }
            *at += 1;
            Node { list, parts: !list, children, text: None }
        }
        _ => {
            let from = *at;
            *at += b[from..].iter().take_while(|c| !matches!(c, b',' | b']' | b'}') && !c.is_ascii_whitespace()).count();
            let word = &text[from..*at];
            Node { text: (word != "null").then_some(Cow::Borrowed(word)), ..Node::default() }
        }
    };
    Some(node)
}

fn json_text<'t>(text: &'t str, at: &mut usize) -> Option<Cow<'t, str>> {
    let from = *at;
    let b = text.as_bytes();
    let mut i = from + 1;
    let mut escaped = false;
    while *b.get(i)? != b'"' {
        if b[i] == b'\\' {
            escaped = true;
            i += 1;
        }
        i += 1;
    }
    *at = i + 1;
    if escaped { serde_json::from_str::<String>(&text[from..=i]).ok().map(Cow::Owned) } else { Some(text[from + 1..i].into()) }
}

/// Finds its way through JSON text without keeping it.
struct Scan<R> {
    input: R,
    at: u64,
}

impl<R: BufRead> Scan<R> {
    fn wrong<T>(&self, what: &str) -> Result<T> {
        bail!("JSON_PARSE_ERROR: {what} after {} bytes", self.at)
    }

    fn step(&mut self) {
        self.input.consume(1);
        self.at += 1;
    }

    /// The next byte that is not a blank, left in place.
    fn peek(&mut self) -> Result<Option<u8>> {
        loop {
            let b = self.input.fill_buf()?;
            if b.is_empty() {
                return Ok(None);
            }
            let n = b.iter().take_while(|c| c.is_ascii_whitespace()).count();
            let next = b.get(n).copied();
            self.input.consume(n);
            self.at += n as u64;
            if next.is_some() {
                return Ok(next);
            }
        }
    }

    /// Pass one value, and copy it to `out`.
    fn value(&mut self, mut out: Option<&mut Vec<u8>>) -> Result<()> {
        let first = match self.peek()? {
            Some(c) if !matches!(c, b',' | b':' | b']' | b'}') => c,
            _ => return self.wrong("a value is missing"),
        };
        let single = !matches!(first, b'{' | b'[' | b'"');
        let (mut depth, mut text, mut escape) = (0usize, false, false);
        loop {
            let b = self.input.fill_buf()?;
            if b.is_empty() {
                return if single { Ok(()) } else { self.wrong("the file ends in the middle of a value") };
            }
            let mut n = 0;
            let mut end = false;
            for &c in b {
                if single {
                    end = matches!(c, b',' | b']' | b'}') || c.is_ascii_whitespace();
                    if end {
                        break;
                    }
                } else if text {
                    match c {
                        _ if escape => escape = false,
                        b'\\' => escape = true,
                        b'"' => {
                            text = false;
                            end = depth == 0;
                        }
                        _ => {}
                    }
                } else {
                    match c {
                        b'"' => text = true,
                        b'{' | b'[' => depth += 1,
                        b'}' | b']' => {
                            depth -= 1;
                            end = depth == 0;
                        }
                        _ => {}
                    }
                }
                n += 1;
                if end {
                    break;
                }
            }
            if let Some(o) = out.as_deref_mut() {
                o.extend_from_slice(&b[..n]);
            }
            self.input.consume(n);
            self.at += n as u64;
            if end {
                return Ok(());
            }
        }
    }

    /// Between two members of a list or object: whether another one follows.
    fn another(&mut self, close: u8, first: &mut bool) -> Result<bool> {
        let was_first = std::mem::take(first);
        match self.peek()? {
            Some(c) if c == close => {
                self.step();
                Ok(false)
            }
            Some(_) if was_first => Ok(true),
            Some(b',') => {
                self.step();
                Ok(true)
            }
            Some(_) => self.wrong("a comma is missing"),
            None => self.wrong("the file ends too early"),
        }
    }

    fn name(&mut self) -> Result<String> {
        if self.peek()? != Some(b'"') {
            return self.wrong("a name in quotation marks is missing");
        }
        let mut raw = Vec::new();
        self.value(Some(&mut raw))?;
        if self.peek()? != Some(b':') {
            return self.wrong("a colon is missing");
        }
        self.step();
        serde_json::from_slice(&raw).or_else(|_| self.wrong("wrong name"))
    }
}

fn read_json<R: BufRead>(job: &mut Job, open: impl Fn() -> io::Result<R>) -> Result<()> {
    let spec = job.taker.spec;
    let lines = match spec.lines {
        Some(l) => l,
        None => {
            let name = job.taker.label.trim_end_matches(".gz");
            name.ends_with(".jsonl") || name.ends_with(".ndjson") || one_per_line(open()?)?
        }
    };
    if lines {
        let mut input = open()?;
        loop {
            let from = job.current.text.len();
            if input.read_line(&mut job.current.text)? == 0 {
                return Ok(());
            }
            if job.current.text[from..].trim().is_empty() {
                job.current.text.truncate(from);
            } else {
                job.end_unit()?;
            }
        }
    }
    if spec.columns.iter().any(|c| c.path.up > 0) {
        // What is above the list may come after it in the file.
        let mut scan = Scan { input: open()?, at: 0 };
        let mut outer = Vec::new();
        json_outer(&mut scan, spec, 0, &mut outer)?;
        job.taker.outer = outer;
    }
    let mut scan = Scan { input: open()?, at: 0 };
    if scan.peek()?.is_none() {
        // An empty file has no rows, like an empty list.
        job.seen = true;
        return Ok(());
    }
    json_units(&mut scan, job, 0)?;
    if scan.peek()?.is_some() {
        return scan.wrong("there is more than one document (if there is one per line, set lines = true)");
    }
    Ok(())
}

/// Whether the first line is a whole document and another one follows.
fn one_per_line(mut input: impl BufRead) -> Result<bool> {
    let mut line = Vec::new();
    while line.iter().all(u8::is_ascii_whitespace) {
        line.clear();
        if input.by_ref().take(CHUNK as u64).read_until(b'\n', &mut line)? == 0 {
            return Ok(false);
        }
    }
    let whole = line.ends_with(b"\n") && serde_json::from_slice::<serde::de::IgnoredAny>(&line).is_ok();
    Ok(whole && Scan { input, at: 0 }.peek()?.is_some())
}

/// Go down `rows` to the first list; its elements are the units.
fn json_units<R: BufRead>(scan: &mut Scan<R>, job: &mut Job, level: usize) -> Result<()> {
    let names = job.taker.spec.rows;
    let mut unit = Vec::new();
    let mut add = |scan: &mut Scan<R>, job: &mut Job| -> Result<()> {
        unit.clear();
        scan.value(Some(&mut unit))?;
        job.current.text.push_str(std::str::from_utf8(&unit)?);
        job.end_unit()
    };
    match scan.peek()? {
        Some(b'[') => {
            scan.step();
            job.taker.start(level);
            job.seen |= level == names.len();
            let mut first = true;
            while scan.another(b']', &mut first)? {
                add(scan, job)?;
            }
        }
        Some(b'{') if level < names.len() => {
            scan.step();
            let mut first = true;
            let mut before = false;
            while scan.another(b'}', &mut first)? {
                if scan.name()? != names[level] {
                    scan.value(None)?;
                } else if std::mem::replace(&mut before, true) {
                    return scan.wrong(&format!("there is a second '{}'", names[level]));
                } else {
                    job.seen |= level + 1 == names.len();
                    json_units(scan, job, level + 1)?;
                }
            }
        }
        Some(b'n') if level > 0 => scan.value(None)?,
        _ if level == names.len() => {
            job.taker.start(level);
            add(scan, job)?;
        }
        _ => scan.value(None)?,
    }
    Ok(())
}

/// The values that columns take from the objects above the first list.
fn json_outer<R: BufRead>(scan: &mut Scan<R>, spec: &TreeSpec, level: usize, outer: &mut Vec<String>) -> Result<()> {
    if level >= spec.rows.len() || scan.peek()? != Some(b'{') {
        return scan.value(None);
    }
    scan.step();
    outer.push(String::new());
    let mut kept = Vec::new();
    let mut first = true;
    while scan.another(b'}', &mut first)? {
        let name = scan.name()?;
        if name == spec.rows[level] {
            json_outer(scan, spec, level + 1, outer)?;
        } else if spec.wants(level, &name) {
            kept.extend_from_slice(if kept.is_empty() { b"{" } else { b"," });
            kept.extend_from_slice(serde_json::to_string(&name)?.as_bytes());
            kept.push(b':');
            scan.value(Some(&mut kept))?;
        } else {
            scan.value(None)?;
        }
    }
    kept.extend_from_slice(if kept.is_empty() { b"{}" } else { b"}" });
    outer[level] = String::from_utf8(kept)?;
    Ok(())
}

impl TreeSpec<'_> {
    /// Whether a column takes `name` from the element `level` names down.
    fn wants(&self, level: usize, name: &str) -> bool {
        self.columns.iter().any(|c| c.path.up > 0 && self.rows.len() - c.path.up == level && c.path.names[0] == name)
    }
}

impl Taker<'_> {
    /// Units begin at `level`; keep only what is above that.
    fn start(&mut self, level: usize) {
        self.level = level;
        self.outer.resize_with(level, || if self.spec.xml { String::new() } else { "{}".to_string() });
    }
}

// --- XML ---------------------------------------------------------------------------------------

/// One element, as text or as `<a/>` or `<a>…</a>`. Entities that a DTD defines are refused, so
/// nothing outside the text is ever read.
fn parse_xml(text: &str) -> Result<Node<'_>, String> {
    let element = xml_element(&mut Reader::from_str(text))?;
    Ok(element.map_or(Node { parts: true, ..Node::default() }, |(_, node)| node))
}

/// A whole document, as something that holds its outermost element.
fn parse_xml_document(text: &str) -> Result<Node<'_>, String> {
    let mut reader = Reader::from_str(text);
    let element = xml_element(&mut reader)?.ok_or("XML_PARSE_ERROR: there is no element")?;
    if xml_element(&mut reader)?.is_some() {
        return Err("XML_PARSE_ERROR: there is more than one outermost element".to_string());
    }
    Ok(Node { parts: true, children: vec![element], ..Node::default() })
}

/// The next element with everything in it; `None` at the end of the text.
fn xml_element<'t>(reader: &mut Reader<&'t [u8]>) -> Result<Option<(Cow<'t, str>, Node<'t>)>, String> {
    let mut open: Vec<(Cow<str>, Node, String)> = Vec::new();
    loop {
        let event = reader.read_event().map_err(|e| format!("XML_PARSE_ERROR: {e}"))?;
        let done = match event {
            Event::Start(e) => {
                if open.len() >= MAX_DEPTH {
                    return Err(format!("XML_PARSE_ERROR: more than {MAX_DEPTH} elements inside each other"));
                }
                open.push((xml_name(&e), xml_attributes(&e)?, String::new()));
                None
            }
            Event::Empty(e) => Some((xml_name(&e), xml_attributes(&e)?, String::new())),
            Event::End(_) => open.pop(),
            Event::Eof if open.is_empty() => return Ok(None),
            Event::Eof => return Err("XML_PARSE_ERROR: the text ends too early".to_string()),
            Event::Text(t) if open.is_empty() && t.xml10_content().trim().is_empty() => None,
            Event::Text(_) | Event::CData(_) | Event::GeneralRef(_) if open.is_empty() => {
                return Err("XML_PARSE_ERROR: there is text outside the outermost element".to_string());
            }
            Event::Text(t) => {
                if let Some((.., s)) = open.last_mut() {
                    s.push_str(&t.xml10_content());
                }
                None
            }
            Event::CData(t) => {
                if let Some((.., s)) = open.last_mut() {
                    s.push_str(&t.xml10_content());
                }
                None
            }
            Event::GeneralRef(r) => {
                let known = match r.resolve_char_ref() {
                    Ok(Some(c)) => Some(c.to_string()),
                    Ok(None) => quick_xml::escape::resolve_predefined_entity(&r).map(String::from),
                    Err(e) => return Err(format!("XML_PARSE_ERROR: {e}")),
                };
                let known = known.ok_or_else(|| format!("XML_PARSE_ERROR: '&{};' is not a known character", &*r))?;
                if let Some((.., s)) = open.last_mut() {
                    s.push_str(&known);
                }
                None
            }
            _ => None,
        };
        let Some((name, mut node, text)) = done else { continue };
        let nil = std::mem::take(&mut node.list);
        if node.children.iter().all(|(n, _)| n.starts_with('@')) && !nil {
            node.text = Some(text.into());
        }
        node.parts = node.text.is_none() && !nil;
        match open.last_mut() {
            Some((_, parent, _)) => parent.children.push((name, node)),
            None => return Ok(Some((name, node))),
        }
    }
}

/// The name without its prefix.
fn xml_name<'t>(e: &BytesStart<'t>) -> Cow<'t, str> {
    e.local_name().into_inner().to_string().into()
}

/// An element with its attributes; `list` says for a moment that it is marked as null.
fn xml_attributes<'t>(e: &BytesStart<'t>) -> Result<Node<'t>, String> {
    let mut node = Node::default();
    for (n, a) in e.attributes().enumerate() {
        if n >= MAX_ATTRIBUTES {
            return Err(format!("XML_PARSE_ERROR: an element has more than {MAX_ATTRIBUTES} attributes"));
        }
        let a = a.map_err(|e| format!("XML_PARSE_ERROR: {e}"))?;
        let name = a.key.0;
        if name == "xmlns" || name.starts_with("xmlns:") {
            continue;
        }
        let value = a.normalized_value(XmlVersion::Explicit1_0).map_err(|e| format!("XML_PARSE_ERROR: {e}"))?;
        if name.ends_with(":nil") {
            node.list = matches!(&*value, "true" | "1");
            continue;
        }
        let value = Node { text: Some(value.into_owned().into()), ..Node::default() };
        node.children.push((format!("@{}", a.key.local_name().into_inner()).into(), value));
    }
    Ok(node)
}

/// Copy the element that begins with `e` to `out`.
fn copy_element<R: BufRead>(
    reader: &mut Reader<R>,
    e: &BytesStart,
    empty: bool,
    out: &mut String,
    buf: &mut Vec<u8>,
) -> Result<()> {
    out.push('<');
    out.push_str(e);
    if empty {
        out.push_str("/>");
        return Ok(());
    }
    out.push('>');
    buf.clear();
    out.push_str(&reader.read_text_into(e.name(), buf)?);
    out.push_str("</");
    out.push_str(e.name().0);
    out.push('>');
    Ok(())
}

fn read_xml<R: BufRead>(job: &mut Job, open: impl Fn() -> io::Result<R>) -> Result<()> {
    let spec = job.taker.spec;
    let names = spec.rows;
    let mut level = names.len();
    if spec.columns.iter().any(|c| c.path.up > 0) {
        let (outer, counts) = xml_outer(Reader::from_reader(open()?), spec)?;
        // An element that occurs once is remembered; one that repeats is read as a whole.
        let used = |l: &usize| spec.columns.iter().any(|c| c.path.up > 0 && names.len() - c.path.up == *l);
        level = (1..names.len()).filter(used).find(|l| counts[*l] > 1).unwrap_or(level);
        job.taker.outer = outer;
    }
    job.taker.start(level);
    let mut reader = Reader::from_reader(open()?);
    let (mut buf, mut rest) = (Vec::new(), Vec::new());
    let mut depth = 0;
    let mut any = false;
    loop {
        buf.clear();
        let event = reader.read_event_into(&mut buf).map_err(|e| wrong_xml(&reader, e))?;
        let empty = matches!(event, Event::Empty(_));
        match event {
            Event::Start(e) | Event::Empty(e) => {
                any = true;
                if e.local_name().into_inner() != names[depth] {
                    if !empty {
                        rest.clear();
                        reader.read_to_end_into(e.name(), &mut rest).map_err(|e| wrong_xml(&reader, e))?;
                    }
                } else if depth + 1 == level {
                    job.seen = true;
                    copy_element(&mut reader, &e, empty, &mut job.current.text, &mut rest)
                        .map_err(|e| wrong_xml(&reader, e))?;
                    job.end_unit()?;
                } else {
                    job.seen |= depth + 2 == names.len();
                    depth += usize::from(!empty);
                }
            }
            Event::End(_) => depth -= 1,
            Event::Eof if depth > 0 || !any => bail!("XML_PARSE_ERROR: the file ends too early"),
            Event::Eof => return Ok(()),
            _ => {}
        }
    }
}

fn wrong_xml<R>(reader: &Reader<R>, e: impl std::fmt::Display) -> anyhow::Error {
    anyhow!("XML_PARSE_ERROR: {e} (near byte {})", reader.buffer_position())
}

/// The first element of each level above the rows, with the values that columns take from it, and
/// how many elements each level has.
fn xml_outer<R: BufRead>(mut reader: Reader<R>, spec: &TreeSpec) -> Result<(Vec<String>, Vec<usize>)> {
    let names = spec.rows;
    let mut outer = vec![String::new(); names.len()];
    let mut counts = vec![0usize; names.len() + 1];
    let (mut buf, mut rest) = (Vec::new(), Vec::new());
    let mut ends: Vec<String> = Vec::new();
    loop {
        buf.clear();
        let event = reader.read_event_into(&mut buf).map_err(|e| wrong_xml(&reader, e))?;
        let empty = matches!(event, Event::Empty(_));
        match event {
            Event::Start(e) | Event::Empty(e) => {
                let depth = ends.len();
                let name = e.local_name().into_inner();
                if name == names[depth] && depth + 1 < names.len() {
                    counts[depth + 1] += 1;
                    if counts[depth + 1] == 1 {
                        outer[depth + 1] = format!("<{}>", &*e);
                        if empty {
                            outer[depth + 1].push_str(&format!("</{}>", e.name().0));
                        }
                    }
                    if !empty {
                        ends.push(e.name().0.to_string());
                    }
                } else if name != names[depth] && counts[depth] == 1 && spec.wants(depth, name) {
                    copy_element(&mut reader, &e, empty, &mut outer[depth], &mut rest).map_err(|e| wrong_xml(&reader, e))?;
                } else if !empty {
                    rest.clear();
                    reader.read_to_end_into(e.name(), &mut rest).map_err(|e| wrong_xml(&reader, e))?;
                }
            }
            Event::End(_) => {
                let depth = ends.len();
                if let (Some(name), 1) = (ends.pop(), counts[depth]) {
                    outer[depth].push_str(&format!("</{name}>"));
                }
            }
            Event::Eof => return Ok((outer, counts)),
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_text_gives_one_value() {
        let get = |xml: bool, text: &str, path: &str| {
            value_at(xml, text, &ir::tree::value_path(xml, path).unwrap()).map(|v| v.unwrap_or("-".into())).unwrap_or_else(|e| match e {
                NoValue::Unreadable(m) => m[..m.find(':').unwrap()].to_string(),
                NoValue::Unclear(code) => code.to_string(),
            })
        };
        let json = r#" {"a": {"n": 12345678901234567890.10, "t": "\u9673\n", "e": "", "z": null, "b": true}, "l": [{"x": 1}], "m": [1, 2], "k": [], "d": 1, "d": 2, "p/q": 1.50e3} "#;
        for (path, want) in [
            ("a/n", "12345678901234567890.10"), ("/a/t", "陳\n"), ("a/e", ""), ("a/z", "-"), ("a/b", "true"), ("a/none/x", "-"), ("l/x", "1"),
            ("m", SEVERAL_VALUES), ("k", "-"), ("d", SEVERAL_VALUES), ("p~1q", "1.50e3"), ("a", NOT_A_SINGLE_VALUE), ("l", NOT_A_SINGLE_VALUE), (".", NOT_A_SINGLE_VALUE),
        ] {
            assert_eq!(get(false, json, path), want, "{path}");
        }
        for bad in ["{\"a\": 1", "{} {}", "abc", "{'a': 1}", r#"{"a": "\ud800"}"#] {
            assert_eq!(get(false, bad, "a"), "JSON_PARSE_ERROR", "{bad}");
        }
        let xml = "<?xml version=\"1.0\"?><!-- c -->\n<n:order xmlns:n=\"urn:x\" id=\"A&amp;1\"><amt ccy=\"HKD\">1.50</amt><e/><i>1</i><i>2</i><c><![CDATA[<b>]]></c></n:order>\n";
        for (path, want) in [
            ("order/@id", "A&1"), ("order/amt", "1.50"), ("order/amt/@ccy", "HKD"), ("order/e", "-"), ("order/c", "<b>"), ("order/none", "-"), ("amt", "-"),
            ("order/i", SEVERAL_VALUES), ("order", NOT_A_SINGLE_VALUE),
        ] {
            assert_eq!(get(true, xml, path), want, "{path}");
        }
        for bad in ["hello", "<a>1</a><b/>", "<a>1</a> x", "<a>1", "<a><b></a>", "x <a/>", "<a>&secret;</a>", "<!-- c -->", "<a/>&amp;"] {
            assert_eq!(get(true, bad, "a"), "XML_PARSE_ERROR", "{bad}");
        }
        for blank in ["", " \n", "\u{feff}"] {
            assert_eq!((get(true, blank, "a"), get(false, blank, "a")), ("-".into(), "-".into()));
        }
    }

    #[test]
    fn numbers_are_written_out() {
        for (from, to) in [
            ("1.50e3", "1500"), ("2.500", "2.5"), ("-1e-3", "-0.001"), ("7", "7"), ("5.0", "5"), ("12.34E1", "123.4"),
            ("0.00", "0"), ("1e999", "1e999"), ("abc", "abc"), ("1.2.3", "1.2.3"), ("+1.5", "+1.5"),
        ] {
            assert_eq!(plain_number(from), to, "{from}");
        }
    }
}
