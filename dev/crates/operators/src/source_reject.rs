use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
use datafusion::arrow::array::{
    ArrayRef, AsArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array, NullBufferBuilder, RecordBatch,
    StringArray, TimestampMicrosecondArray,
};
use datafusion::arrow::buffer::{Buffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema, TimeUnit};
use ir::dates::DatePattern;
use ir::format::Quote;
use ir::{parse_double, ColumnSpec, FieldType};

use crate::blocks::{in_order, is_plain_file, threads_for_file, Blocks, Cut, Piece};
use crate::text_file::{open_file, BadText, Through, Utf8Reader};

/// Result of reading a CSV file with row-level Source Reject routing.
#[derive(Debug)]
pub struct CsvRejectOutput {
    pub valid_batch: RecordBatch,
    pub reject_batch: RecordBatch,
    pub raw_rows: u64,
    pub valid_rows: u64,
    pub reject_rows: u64,
}

/// The values of a column, and which of them are there. Arrow's own builders cannot take back a value,
/// which is needed when a row turns out to be bad halfway.
struct Values<T> {
    vals: Vec<T>,
    given: NullBufferBuilder,
}

impl<T: Default> Values<T> {
    fn new(rows: usize) -> Self {
        Self { vals: Vec::with_capacity(rows), given: NullBufferBuilder::new(rows) }
    }

    fn push(&mut self, v: Option<T>) {
        self.given.append(v.is_some());
        self.vals.push(v.unwrap_or_default());
    }

    fn truncate(&mut self, rows: usize) {
        self.vals.truncate(rows);
        self.given.truncate(rows);
    }
}

/// Text values, one after the other, and where each one ends.
struct Texts {
    text: Vec<u8>,
    ends: Values<i32>,
}

impl Texts {
    fn push(&mut self, t: Option<&str>) {
        self.text.extend_from_slice(t.unwrap_or("").as_bytes());
        let end = i32::try_from(self.text.len()).expect("a batch holds less than 2 GB of text");
        self.ends.given.append(t.is_some());
        self.ends.vals.push(end);
    }

    fn truncate(&mut self, rows: usize) {
        self.ends.truncate(rows);
        self.text.truncate(self.ends.vals.last().map_or(0, |&end| end as usize));
    }

    fn finish(mut self) -> Result<ArrayRef> {
        let ends: Vec<i32> = std::iter::once(0).chain(self.ends.vals).collect();
        let ends = OffsetBuffer::new(ScalarBuffer::from(ends));
        Ok(Arc::new(StringArray::try_new(ends, Buffer::from_vec(self.text), self.ends.given.finish())?))
    }
}

enum ColBuilder {
    String(Texts),
    Int64(Values<i64>),
    Boolean(Values<bool>),
    Date(Values<i32>),
    Timestamp(Values<i64>),
    Decimal {
        precision: u8,
        scale: i8,
        vals: Values<i128>,
    },
    Double(Values<f64>),
}

impl ColBuilder {
    /// With room for so many rows, and bytes of text.
    fn new(ft: &FieldType, rows: usize, text: usize) -> Self {
        match ft {
            FieldType::String => {
                Self::String(Texts { text: Vec::with_capacity(text), ends: Values::new(rows) })
            }
            FieldType::Int64 => Self::Int64(Values::new(rows)),
            FieldType::Boolean => Self::Boolean(Values::new(rows)),
            FieldType::Date => Self::Date(Values::new(rows)),
            FieldType::Timestamp => Self::Timestamp(Values::new(rows)),
            FieldType::Decimal { precision, scale } => Self::Decimal {
                precision: *precision,
                scale: *scale,
                vals: Values::new(rows),
            },
            FieldType::Double => Self::Double(Values::new(rows)),
        }
    }

    fn push(&mut self, cell: ParsedCell) {
        match (self, cell) {
            (Self::String(v), ParsedCell::String(c)) => v.push(c.as_deref()),
            (Self::Int64(v), ParsedCell::Int64(c)) => v.push(c),
            (Self::Boolean(v), ParsedCell::Boolean(c)) => v.push(c),
            (Self::Date(v), ParsedCell::Date(c)) => v.push(c),
            (Self::Timestamp(v), ParsedCell::Timestamp(c)) => v.push(c),
            (Self::Decimal { vals, .. }, ParsedCell::Decimal(c)) => vals.push(c),
            (Self::Double(v), ParsedCell::Double(c)) => v.push(c),
            _ => unreachable!("builder and parsed cell type mismatch"),
        }
    }

    /// Take back what came after so many rows.
    fn truncate(&mut self, rows: usize) {
        match self {
            Self::String(v) => v.truncate(rows),
            Self::Int64(v) | Self::Timestamp(v) => v.truncate(rows),
            Self::Boolean(v) => v.truncate(rows),
            Self::Date(v) => v.truncate(rows),
            Self::Decimal { vals, .. } => vals.truncate(rows),
            Self::Double(v) => v.truncate(rows),
        }
    }

    fn text_len(&self) -> usize {
        if let Self::String(v) = self { v.text.len() } else { 0 }
    }

    fn finish(self) -> Result<ArrayRef> {
        match self {
            Self::String(v) => v.finish(),
            Self::Int64(mut v) => Ok(Arc::new(Int64Array::new(v.vals.into(), v.given.finish()))),
            Self::Boolean(mut v) => Ok(Arc::new(BooleanArray::new(v.vals.into(), v.given.finish()))),
            Self::Date(mut v) => Ok(Arc::new(Date32Array::new(v.vals.into(), v.given.finish()))),
            Self::Timestamp(mut v) => Ok(Arc::new(TimestampMicrosecondArray::new(v.vals.into(), v.given.finish()))),
            Self::Decimal { precision, scale, vals: mut v } => Ok(Arc::new(
                Decimal128Array::new(v.vals.into(), v.given.finish()).with_precision_and_scale(precision, scale)?,
            )),
            Self::Double(mut v) => Ok(Arc::new(Float64Array::new(v.vals.into(), v.given.finish()))),
        }
    }
}

/// A value converted to the type of its column.
pub enum ParsedCell {
    String(Option<String>),
    Int64(Option<i64>),
    Boolean(Option<bool>),
    Date(Option<i32>),
    Timestamp(Option<i64>),
    Decimal(Option<i128>),
    Double(Option<f64>),
}

/// Collects rows and gives them as batches.
pub struct RowBuilder<'a> {
    schema: &'a [ColumnSpec],
    builders: Vec<ColBuilder>,
    out: Arc<Schema>,
    /// Name of the file, when `_source_file` and `_source_row` are wanted.
    file: Option<&'a str>,
    rows: Vec<i64>,
}

impl<'a> RowBuilder<'a> {
    pub fn new(schema: &'a [ColumnSpec], file: Option<&'a str>) -> Self {
        let mut fields: Vec<Field> =
            schema.iter().map(|c| Field::new(&c.name, field_type_to_arrow(&c.field_type), c.nullable)).collect();
        if file.is_some() {
            fields.push(Field::new("_source_file", DataType::Utf8, false));
            fields.push(Field::new("_source_row", DataType::Int64, false));
        }
        let builders = schema.iter().map(|c| ColBuilder::new(&c.field_type, 0, 0)).collect();
        Self { schema, builders, out: Arc::new(Schema::new(fields)), file, rows: Vec::new() }
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// `cells` must be one per column, each made for that column.
    pub fn push(&mut self, cells: impl IntoIterator<Item = ParsedCell>, source_row: i64) {
        for (builder, cell) in self.builders.iter_mut().zip(cells) {
            builder.push(cell);
        }
        self.rows.push(source_row);
    }

    /// Add a row of a CSV file, unless a value in it is bad.
    fn push_record(&mut self, record: Fields, spec: &CsvReadSpec, positions: &[usize], source_row: i64) -> Result<(), String> {
        for (i, (column, &at)) in self.schema.iter().zip(positions).enumerate() {
            let raw = record.get(at).unwrap_or("");
            let exact = spec.format.exact && column.field_type == FieldType::String;
            let raw = if exact { raw } else { trimmed(raw) };
            if let ColBuilder::String(b) = &mut self.builders[i] {
                if !is_null(raw) || (exact && !raw.is_empty()) {
                    b.push(Some(raw));
                    continue;
                }
            }
            match parse_cell(raw, column) {
                Ok(cell) => self.builders[i].push(cell),
                Err(why) => {
                    let rows = self.rows.len();
                    self.builders[..i].iter_mut().for_each(|b| b.truncate(rows));
                    return Err(why);
                }
            }
        }
        self.rows.push(source_row);
        Ok(())
    }

    pub fn take_batch(&mut self) -> Result<RecordBatch> {
        // The next batch is probably about as large.
        let rows = self.rows.len();
        let next = self.schema.iter().zip(&self.builders);
        let next = next.map(|(c, b)| ColBuilder::new(&c.field_type, rows, b.text_len() + b.text_len() / 8)).collect();
        let builders = std::mem::replace(&mut self.builders, next);
        let mut cols = builders.into_iter().map(ColBuilder::finish).collect::<Result<Vec<_>>>()?;
        let rows = std::mem::take(&mut self.rows);
        if let Some(f) = self.file {
            cols.push(Arc::new(StringArray::from(vec![f; rows.len()])));
            cols.push(Arc::new(Int64Array::from(rows)));
        }
        Ok(RecordBatch::try_new(self.out.clone(), cols)?)
    }
}

/// Rows per batch handed to the caller while streaming a source file.
pub const SOURCE_BATCH_ROWS: usize = 8192;

/// Receives `(valid, reject)` batches; either may be empty. Both always carry their full schema.
pub type RowSink<'a> = dyn FnMut(RecordBatch, RecordBatch) -> Result<()> + 'a;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SourceCounts {
    pub raw_rows: u64,
    pub valid_rows: u64,
    pub reject_rows: u64,
}

/// What a [`BatchStep`] makes of a batch.
pub struct Stepped {
    pub valid: RecordBatch,
    /// The place of each bad row in the batch that was given, and the reason.
    pub bad: Vec<(usize, String)>,
}

/// Work on the rows of a source, done by the thread that has just read them. Rows keep their order,
/// and a batch never holds rows of two files.
pub trait BatchStep: std::fmt::Debug + Send + Sync {
    /// `kind` is the index of the record type, and 0 for files with one type. Also called with an
    /// empty batch, to tell the columns that come out.
    fn apply(&self, kind: usize, batch: RecordBatch) -> Result<Stepped>;

    /// Called once for each CSV file with a header, before its columns are looked up. An error stops
    /// the run.
    fn header(&self, _file: &Path, _names: &[String]) -> Result<()> {
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
pub struct CsvReadSpec<'a> {
    pub has_header: bool,
    pub schema: &'a [ColumnSpec],
    /// Append `_source_file` / `_source_row` to valid rows.
    pub lineage: bool,
    pub format: CsvFormat<'a>,
    pub step: Option<&'a dyn BatchStep>,
    /// The result does not depend on it.
    pub threads: usize,
}

/// How the text is written; the default is an ordinary CSV file.
#[derive(Debug, Clone, Copy, Default)]
pub struct CsvFormat<'a> {
    /// Text stays as it is written: with the spaces around it, and `NULL` is a word. Only an empty
    /// cell has no value. Columns of another type are read as always.
    pub exact: bool,
    pub delimiter: Option<u8>,
    pub quote: Quote,
    /// `None`: UTF-8.
    pub encoding: Option<&'static encoding_rs::Encoding>,
    pub through: Option<&'a dyn Through>,
    /// Lines before the header or the first row, such as the title of a report.
    pub skip_lines: usize,
}

impl CsvFormat<'_> {
    /// What a cell says, if it has a value.
    pub(crate) fn text<'t>(&self, cell: &'t str) -> Option<&'t str> {
        match self.exact {
            true => Some(cell).filter(|t| !t.is_empty()),
            false => Some(cell.trim()).filter(|t| !is_null(t)),
        }
    }

    /// The text of a file as UTF-8.
    pub fn open(&self, path: &Path, bad: BadText) -> Result<Box<dyn Read + Send>> {
        let file = open_file(path, self.through).with_context(|| format!("failed to open CSV '{}'", path.display()))?;
        Ok(match self.encoding {
            Some(e) => Box::new(Utf8Reader::new(file, e, bad)),
            None => file,
        })
    }
}

/// Rejected source rows collected for one batch.
#[derive(Default)]
pub struct RejectRows {
    files: Vec<String>,
    rows: Vec<i64>,
    raw: Vec<String>,
    reasons: Vec<String>,
}

impl RejectRows {
    pub fn push(&mut self, file: &str, row: i64, raw: String, reason: String) {
        self.files.push(file.to_string());
        self.rows.push(row);
        self.raw.push(raw);
        self.reasons.push(reason);
    }

    /// For rows numbered from 1 in a later part of the file.
    pub fn add_to_rows(&mut self, before: i64) {
        self.rows.iter_mut().for_each(|r| *r += before);
    }

    /// For rows that nobody has numbered: -1 is the first one after `before`.
    pub fn number_from(&mut self, before: i64) {
        self.rows.iter_mut().filter(|r| **r < 0).for_each(|r| *r = before - *r);
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Let `step` work on `batch`, and add the rows that it finds bad in the order of the file.
    /// `row` and `raw` tell the number and the text of a row of the batch.
    pub fn after(
        &mut self,
        step: &dyn BatchStep,
        (kind, batch): (usize, RecordBatch),
        file: &str,
        row: impl Fn(usize) -> i64,
        raw: impl Fn(usize) -> String,
    ) -> Result<RecordBatch> {
        let Stepped { valid, bad } = step.apply(kind, batch)?;
        if bad.is_empty() {
            return Ok(valid);
        }
        for (i, reason) in bad {
            self.push(file, row(i), raw(i), reason);
        }
        let mut order: Vec<usize> = (0..self.rows.len()).collect();
        order.sort_by_key(|&i| self.rows[i]);
        fn put<T: Default>(order: &[usize], from: &mut Vec<T>) {
            *from = order.iter().map(|&i| std::mem::take(&mut from[i])).collect();
        }
        put(&order, &mut self.files);
        put(&order, &mut self.raw);
        put(&order, &mut self.reasons);
        put(&order, &mut self.rows);
        Ok(valid)
    }

    pub fn take_batch(&mut self) -> Result<RecordBatch> {
        let me = std::mem::take(self);
        let schema = Arc::new(Schema::new(vec![
            Field::new("_source_file", DataType::Utf8, false),
            Field::new("_source_row", DataType::Int64, false),
            Field::new("_raw_line", DataType::Utf8, false),
            Field::new("_reject_reason", DataType::Utf8, false),
        ]));
        Ok(RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(me.files)),
                Arc::new(Int64Array::from(me.rows)),
                Arc::new(StringArray::from(me.raw)),
                Arc::new(StringArray::from(me.reasons)),
            ],
        )?)
    }
}

/// Read a whole CSV file into memory; see [`stream_csv`] for the bounded-memory version.
pub fn read_csv_with_reject(
    path: &Path,
    has_header: bool,
    schema: &[ColumnSpec],
) -> Result<CsvRejectOutput> {
    let mut valid = Vec::new();
    let mut reject = Vec::new();
    let spec = CsvReadSpec { has_header, schema, lineage: true, format: CsvFormat::default(), step: None, threads: 1 };
    let counts = stream_csv(&[path.to_path_buf()], &spec, &mut |v, r| {
        valid.push(v);
        reject.push(r);
        Ok(())
    })?;
    CsvRejectOutput::from_batches(valid, reject, counts)
}

impl CsvRejectOutput {
    pub fn from_batches(
        valid: Vec<RecordBatch>,
        reject: Vec<RecordBatch>,
        counts: SourceCounts,
    ) -> Result<Self> {
        let first = |b: &[RecordBatch]| b.first().map(|b| b.schema()).context("source emitted no batch");
        Ok(Self {
            valid_batch: concat_batches(&first(&valid)?, &valid)?,
            reject_batch: concat_batches(&first(&reject)?, &reject)?,
            raw_rows: counts.raw_rows,
            valid_rows: counts.valid_rows,
            reject_rows: counts.reject_rows,
        })
    }
}

/// Stream CSV files with strict schema validation, holding a few blocks in memory at a time. Several
/// threads each read a block and make its batches; what comes out is the same for any number.
///
/// Columns are matched to `[schema]` by header name (by position without a header), so a file
/// whose columns were reordered is read correctly and a missing column is an error. Malformed
/// rows go to the reject batch as `(_source_file, _source_row, _raw_line, _reject_reason)`.
/// At least one (possibly empty) batch is always emitted.
pub fn stream_csv(paths: &[PathBuf], spec: &CsvReadSpec, sink: &mut RowSink) -> Result<SourceCounts> {
    if spec.schema.is_empty() {
        bail!("reading a CSV with row-level checks requires an explicit [schema]");
    }
    let mut counts = SourceCounts::default();
    for path in paths {
        stream_one_csv(path, spec, &mut counts, sink)?;
    }
    Ok(counts)
}

/// The next record, taken apart.
struct Records {
    marks: Marks,
    /// Knows every way to write a record, one byte after the other.
    reader: csv_core::Reader,
    /// What the reader gives: the fields without their quotes, one after the other, and their ends.
    text: Vec<u8>,
    ends: Vec<usize>,
    /// Whether records may be found without the reader.
    simple: bool,
    /// Nothing was read yet, so a byte order mark may follow.
    start: bool,
    /// Where each field of the record is, in the data itself or in `text`.
    spans: Vec<(usize, usize)>,
    in_data: bool,
}

#[derive(PartialEq, Eq)]
enum Found {
    Record,
    End,
    /// The text ends within quotes.
    Unfinished,
}

/// How the file is divided into records and fields.
#[derive(Clone, Copy)]
struct Marks {
    delimiter: u8,
    quote: Option<u8>,
}

impl Records {
    /// `start` is for the start of the file, where a byte order mark is left out.
    fn new(marks: Marks, start: bool) -> Self {
        let mut reader = csv_core::ReaderBuilder::new()
            .delimiter(marks.delimiter)
            .quoting(marks.quote.is_some())
            .quote(marks.quote.unwrap_or(b'"'))
            .build();
        if !start {
            // An empty line gives nothing, but the reader no longer looks for the mark.
            reader.read_record(b"\n", &mut [0], &mut [0]);
        }
        Self { marks, reader, text: vec![0; 1024], ends: vec![0; 64], simple: false, start, spans: Vec::new(), in_data: false }
    }

    /// Leave most records where they are in the data, and look for their marks eight bytes at a
    /// time. Only for data that is UTF-8 as a whole.
    fn simple(&mut self) {
        let Marks { delimiter, quote } = self.marks;
        self.simple = delimiter.is_ascii() && !matches!(delimiter, b'\r' | b'\n') && quote != Some(delimiter);
    }

    /// Find a record of which every field is either without quotes around it, or has them only at
    /// its start and end, and which ends in a line end. Anything else is left to the reader.
    fn find(&mut self, data: &[u8], at: &mut usize) -> bool {
        let Marks { delimiter, quote } = self.marks;
        let mut from = *at;
        while matches!(data.get(from), Some(b'\r' | b'\n')) {
            from += 1;
        }
        self.spans.clear();
        loop {
            let end = if quote.is_some() && data.get(from).copied() == quote {
                let Some(close) = find_byte(data, from + 1, [quote.unwrap_or_default(); 3]) else { return false };
                self.spans.push((from + 1, close));
                close + 1
            } else {
                let Some(end) = find_byte(data, from, [delimiter, b'\n', b'\r']) else { return false };
                self.spans.push((from, end));
                end
            };
            from = end + 1;
            match data.get(end) {
                Some(&b) if b == delimiter => {}
                Some(b'\r' | b'\n') => {
                    *at = from;
                    return true;
                }
                // A quote within quotes, text behind them, or the end of the data.
                _ => return false,
            }
        }
    }

    /// Read from `at` on. The end of the data is the end of the last record only if it is the
    /// `last` data of the file.
    fn next(&mut self, data: &[u8], at: &mut usize, last: bool) -> Found {
        self.in_data = self.simple && !self.start && self.find(data, at);
        if self.in_data {
            return Found::Record;
        }
        let (found, fields) = self.read(data, at, last);
        self.start = false;
        self.spans.clear();
        let mut from = 0;
        self.spans.extend(self.ends[..fields].iter().map(|&end| (std::mem::replace(&mut from, end), end)));
        found
    }

    /// With the number of fields.
    fn read(&mut self, data: &[u8], at: &mut usize, last: bool) -> (Found, usize) {
        use csv_core::ReadRecordResult as Got;
        let (mut written, mut fields) = (0, 0);
        loop {
            if *at == data.len() && !last {
                return (if written + fields > 0 { Found::Unfinished } else { Found::End }, fields);
            }
            let (got, read, wrote, ended) =
                self.reader.read_record(&data[*at..], &mut self.text[written..], &mut self.ends[fields..]);
            *at += read;
            written += wrote;
            fields += ended;
            match got {
                Got::Record => return (Found::Record, fields),
                Got::End => return (Found::End, fields),
                Got::InputEmpty => {}
                Got::OutputFull => self.text.resize(self.text.len() * 2, 0),
                Got::OutputEndsFull => self.ends.resize(self.ends.len() * 2, 0),
            }
        }
    }

    /// `data` is what the record was read from.
    fn bytes<'a>(&'a self, data: &'a [u8]) -> impl Iterator<Item = &'a [u8]> {
        let text = if self.in_data { data } else { &self.text };
        self.spans.iter().map(move |&(from, end)| &text[from..end])
    }

    /// The fields, or the place of the first one that is not UTF-8. `data` is what the record was
    /// read from, if that is UTF-8.
    fn fields<'a>(&'a self, data: Option<&'a str>) -> Result<Fields<'a>, usize> {
        let spans = &self.spans;
        if let Some(text) = data.filter(|_| self.in_data) {
            return Ok(Fields { text, spans });
        }
        let text = &self.text[..spans.last().map_or(0, |s| s.1)];
        if !text.is_ascii() {
            if let Some(i) = self.bytes(&[]).position(|f| std::str::from_utf8(f).is_err()) {
                return Err(i);
            }
        }
        Ok(Fields { text: std::str::from_utf8(text).unwrap_or_default(), spans })
    }

    fn joined(&self, data: &[u8], delimiter: u8) -> String {
        let fields: Vec<_> = self.bytes(data).map(String::from_utf8_lossy).collect();
        fields.join(&char::from(delimiter).to_string())
    }
}

/// The first place from `from` on that holds one of three bytes.
#[inline]
fn find_byte(data: &[u8], mut from: usize, any: [u8; 3]) -> Option<usize> {
    const LOW: u64 = 0x7f7f_7f7f_7f7f_7f7f;
    let any_of_all = any.map(|b| u64::from_le_bytes([b; 8]));
    while let Some(eight) = data.get(from..from + 8) {
        let eight = u64::from_le_bytes(eight.try_into().unwrap_or_default());
        // The high bit of each byte tells whether it is something else than all three.
        let other = any_of_all.iter().fold(u64::MAX, |other, b| {
            let x = eight ^ b;
            other & (((x & LOW) + LOW) | x)
        });
        let found = !(other | LOW);
        if found != 0 {
            return Some(from + found.trailing_zeros() as usize / 8);
        }
        from += 8;
    }
    data.get(from..)?.iter().position(|b| any.contains(b)).map(|i| from + i)
}

#[derive(Clone, Copy)]
struct Fields<'a> {
    text: &'a str,
    spans: &'a [(usize, usize)],
}

impl<'a> Fields<'a> {
    fn get(&self, i: usize) -> Option<&'a str> {
        let &(from, end) = self.spans.get(i)?;
        self.text.get(from..end)
    }
}

/// What all parts of a file have in common.
struct CsvPlan<'a> {
    spec: &'a CsvReadSpec<'a>,
    marks: Marks,
    file: &'a str,
    /// Where the columns of the schema are.
    positions: Vec<usize>,
    width: usize,
    encoding: Option<&'static encoding_rs::Encoding>,
}

/// A part of the file, with its rows counted from 1.
struct Part {
    text: Vec<u8>,
    /// Where a record starts that ends in a later part.
    unfinished: Option<usize>,
    last: bool,
    rows: i64,
    /// An error only counts if this part really starts with a new record.
    batches: Result<Vec<(RecordBatch, RejectRows)>>,
}

/// Convert to UTF-8, with U+FFFD for what does not belong to the encoding.
fn as_utf8(data: Vec<u8>, encoding: Option<&'static encoding_rs::Encoding>) -> Vec<u8> {
    match encoding {
        Some(e) => e.decode_without_bom_handling(&data).0.into_owned().into_bytes(),
        None => data,
    }
}

impl CsvPlan<'_> {
    /// Read the records of `text`, supposing that it starts with a new one.
    fn part(&self, text: Vec<u8>, start: bool, last: bool) -> Part {
        let mut records = Records::new(self.marks, start);
        let (mut at, mut rows, mut unfinished) = (0, 0, None);
        let batches = self.batches(&text, &mut records, &mut at, &mut rows, &mut unfinished, last);
        Part { text, unfinished, last, rows, batches }
    }

    /// Whether the record has the right number of fields, and no text that could not be converted.
    fn check(&self, record: Fields, marked: bool) -> Result<(), String> {
        let got = record.spans.len();
        if got != self.width {
            return Err(format!("COLUMN_COUNT_MISMATCH: expected {}, got {got}", self.width));
        }
        if let Some(e) = self.spec.format.encoding.filter(|_| marked) {
            if let Some(i) = (0..got).find(|&i| record.get(i).is_some_and(|t| t.contains('\u{fffd}'))) {
                return Err(format!("INVALID_TEXT: column {} is not valid {} text", i + 1, e.name()));
            }
        }
        Ok(())
    }

    fn batches(
        &self,
        text: &[u8],
        records: &mut Records,
        at: &mut usize,
        rows: &mut i64,
        unfinished: &mut Option<usize>,
        last: bool,
    ) -> Result<Vec<(RecordBatch, RejectRows)>> {
        let whole = std::str::from_utf8(text).ok();
        if whole.is_some() {
            records.simple();
        }
        // Only text that was converted is searched for the mark of bytes that could not be.
        let marked = self.spec.format.encoding.is_some() && whole.is_none_or(|t| t.contains('\u{fffd}'));
        let mut out = Vec::new();
        let mut valid = RowBuilder::new(self.spec.schema, self.spec.lineage.then_some(self.file));
        let mut rejects = RejectRows::default();
        // Number and start of the valid rows, for a step that may still refuse them.
        let mut kept: Vec<(i64, usize)> = Vec::new();
        loop {
            let from = *at;
            let found = records.next(text, at, last);
            if found == Found::Record {
                *rows += 1;
                let added = match records.fields(whole) {
                    Ok(fields) => self.check(fields, marked).and_then(|()| valid.push_record(fields, self.spec, &self.positions, *rows)),
                    Err(i) => Err(format!(
                        "CSV_PARSE_ERROR: column {} is not valid utf-8 text; set 'encoding' if the file is not utf-8, for example to big5",
                        i + 1
                    )),
                };
                match added {
                    Ok(()) => {
                        if self.spec.step.is_some() {
                            kept.push((*rows, from));
                        }
                    }
                    Err(reason) => rejects.push(self.file, *rows, records.joined(text, self.marks.delimiter), reason),
                }
            } else if found == Found::Unfinished {
                *unfinished = Some(from);
            }
            let done = found != Found::Record;
            if valid.len() + rejects.len() >= if done { 1 } else { SOURCE_BATCH_ROWS } {
                let mut batch = valid.take_batch()?;
                if let Some(step) = self.spec.step {
                    let raw = |i: usize| {
                        let mut again = Records::new(self.marks, false);
                        let mut at = kept[i].1;
                        again.next(text, &mut at, last);
                        again.joined(text, self.marks.delimiter)
                    };
                    batch = rejects.after(step, (0, batch), self.file, |i| kept[i].0, raw)?;
                    kept.clear();
                }
                out.push((batch, std::mem::take(&mut rejects)));
            }
            if done {
                return Ok(out);
            }
        }
    }
}

/// Add to `_source_row` for rows numbered from 1 in a later part of the file.
pub fn add_to_rows(batch: RecordBatch, before: i64) -> Result<RecordBatch> {
    let Some((i, _)) = batch.schema().column_with_name("_source_row").filter(|_| before > 0) else { return Ok(batch) };
    let mut columns = batch.columns().to_vec();
    let rows = columns[i].as_primitive::<Int64Type>();
    columns[i] = Arc::new(rows.unary::<_, Int64Type>(|r| r + before));
    Ok(RecordBatch::try_new(batch.schema(), columns)?)
}

/// A file as blocks that hold whole lines, and the encoding that they are still in.
fn csv_blocks(
    path: &Path,
    format: &CsvFormat,
) -> std::io::Result<(Blocks, Option<&'static encoding_rs::Encoding>)> {
    let cut = Cut::After(b'\n');
    let any_place = format.through.is_none() && is_plain_file(path);
    let mut encoding = format.encoding;
    let mut from = 0;
    let mut file = open_file(path, format.through)?;
    let mut head = Vec::new();
    if encoding.is_some() {
        (&mut file).take(3).read_to_end(&mut head)?;
        // A byte order mark goes before what the settings say.
        if let Some((found, len)) = encoding_rs::Encoding::for_bom(&head) {
            if found != encoding_rs::UTF_8 {
                // The bytes of a line end mean something else here.
                let text = Utf8Reader::new(std::io::Cursor::new(head).chain(file), found, BadText::Mark);
                return Ok((Blocks::of_stream(Box::new(BufReader::with_capacity(1 << 17, text)), cut), None));
            }
            encoding = Some(found);
            from = len;
            head.clear();
        }
    }
    Ok(if any_place {
        (Blocks::of_file(path, from as u64, cut)?, encoding)
    } else {
        (Blocks::of_stream(Box::new(std::io::Cursor::new(head).chain(file)), cut), encoding)
    })
}

fn stream_one_csv(path: &Path, spec: &CsvReadSpec, counts: &mut SourceCounts, sink: &mut RowSink) -> Result<()> {
    let (blocks, encoding) = csv_blocks(path, &spec.format)
        .with_context(|| format!("failed to open CSV '{}'", path.display()))?;
    read_csv_blocks(path, spec, (blocks, encoding), threads_for_file(path, spec.threads), counts, sink)
}

fn read_csv_blocks(
    path: &Path,
    spec: &CsvReadSpec,
    (mut blocks, encoding): (Blocks, Option<&'static encoding_rs::Encoding>),
    threads: usize,
    counts: &mut SourceCounts,
    sink: &mut RowSink,
) -> Result<()> {
    let schema = spec.schema;
    let marks = Marks {
        delimiter: spec.format.delimiter.unwrap_or(b','),
        quote: match spec.format.quote {
            Quote::Double => Some(b'"'),
            Quote::Single => Some(b'\''),
            Quote::None => None,
        },
    };
    let failed = || format!("failed to read CSV '{}'", path.display());
    let file_label = path.file_name().and_then(|n| n.to_str()).unwrap_or("unknown.csv");

    let mut read = |text: &mut Vec<u8>| -> Result<bool> {
        let Some(piece) = blocks.next() else { return Ok(true) };
        let block = piece.and_then(Piece::read).with_context(failed)?;
        text.extend(as_utf8(block.data, encoding));
        Ok(block.last)
    };
    let mut text = Vec::new();
    let mut last = read(&mut text)?;
    for _ in 0..spec.format.skip_lines {
        while !text.contains(&b'\n') && !last {
            last = read(&mut text)?;
        }
        let end = text.iter().position(|b| *b == b'\n').map_or(text.len(), |i| i + 1);
        text.drain(..end);
    }
    let (positions, width) = if spec.has_header {
        let (header, after) = loop {
            let mut records = Records::new(marks, true);
            let mut at = 0;
            if records.next(&text, &mut at, last) != Found::Unfinished {
                let names = records.bytes(&text).map(|n| Ok(std::str::from_utf8(n)?.trim_start_matches('\u{feff}').trim().to_string()));
                break (names.collect::<Result<Vec<_>>>().with_context(|| format!("failed to read CSV header of '{}'", path.display()))?, at);
            }
            last = read(&mut text)?;
        };
        text.drain(..after);
        if let Some(step) = spec.step {
            step.header(path, &header)?;
        }
        let find = |name: &str| {
            header
                .iter()
                .position(|h| h == name)
                .or_else(|| header.iter().position(|h| h.eq_ignore_ascii_case(name)))
        };
        let positions = schema
            .iter()
            .map(|c| {
                find(&c.name).with_context(|| {
                    format!(
                        "CSV '{}' has no column '{}' (header: {})",
                        path.display(),
                        c.name,
                        header.join(", ")
                    )
                })
            })
            .collect::<Result<Vec<_>>>()?;
        (positions, header.len())
    } else {
        ((0..schema.len()).collect(), schema.len())
    };

    let plan = CsvPlan { spec, marks, file: file_label, positions, width, encoding };
    let mut none = RowBuilder::new(schema, spec.lineage.then_some(file_label)).take_batch()?;
    if let Some(step) = spec.step {
        none = step.apply(0, none)?.valid;
    }
    sink(none, RejectRows::default().take_batch()?)?;

    enum Job {
        Start(Vec<u8>, bool),
        Later(std::io::Result<Piece>),
    }
    let jobs = std::iter::once(Job::Start(text, last)).chain(blocks.map(Job::Later));
    let work = |job| -> Result<Part> {
        Ok(match job {
            Job::Start(text, last) => plan.part(text, !spec.has_header, last),
            Job::Later(piece) => {
                let block = piece.and_then(Piece::read).with_context(failed)?;
                plan.part(as_utf8(block.data, plan.encoding), false, block.last)
            }
        })
    };
    in_order(threads, jobs, work, |next| {
        let mut before = 0;
        let mut give = |batches: Result<Vec<(RecordBatch, RejectRows)>>, rows: i64| -> Result<()> {
            for (batch, mut rejects) in batches? {
                counts.valid_rows += batch.num_rows() as u64;
                counts.reject_rows += rejects.len() as u64;
                rejects.add_to_rows(before);
                sink(if spec.lineage { add_to_rows(batch, before)? } else { batch }, rejects.take_batch()?)?;
            }
            before += rows;
            counts.raw_rows += rows as u64;
            Ok(())
        };
        while let Some(part) = next()? {
            let mut part = part?;
            // A line end within quotes was taken for the end of a record. What was read after it is
            // wrong, so read it again, twice as much each time.
            let mut more = 1;
            while let Some(from) = part.unfinished {
                give(part.batches, part.rows)?;
                let mut text = part.text.split_off(from);
                let mut last = false;
                for _ in 0..more {
                    match next()? {
                        Some(p) if !last => {
                            let p = p?;
                            text.extend(p.text);
                            last = p.last;
                        }
                        Some(_) => {}
                        None => {
                            last = true;
                            break;
                        }
                    }
                }
                more *= 2;
                part = plan.part(text, false, last);
            }
            give(part.batches, part.rows)?;
        }
        Ok(())
    })
}

/// Convert a value where `None`, and nothing else, means NULL.
pub fn parse_value(raw: Option<&str>, spec: &ColumnSpec, pattern: Option<&DatePattern>) -> Result<ParsedCell, String> {
    let Some(raw) = raw else { return parse_cell("", spec) };
    if spec.field_type == FieldType::String {
        return Ok(ParsedCell::String(Some(raw.to_string())));
    }
    let raw = raw.trim();
    if raw.is_empty() {
        return Err(format!("NO_VALUE:{}", spec.name));
    }
    let moment = |p: &DatePattern| p.parse(raw);
    match (&spec.field_type, pattern) {
        (FieldType::Date, Some(p)) => moment(p)
            .map(|t| ParsedCell::Date(Some((t.date() - NaiveDate::default()).num_days() as i32)))
            .ok_or_else(|| format!("INVALID_DATE:{}", spec.name)),
        (FieldType::Timestamp, Some(p)) => moment(p)
            .map(|t| ParsedCell::Timestamp(Some(t.and_utc().timestamp_micros())))
            .ok_or_else(|| format!("INVALID_TIMESTAMP:{}", spec.name)),
        _ => parse_cell(raw, spec),
    }
}

pub(crate) fn is_null(raw: &str) -> bool {
    raw.is_empty() || raw.eq_ignore_ascii_case("NULL")
}

/// Without the spaces around it.
#[inline]
fn trimmed(raw: &str) -> &str {
    let seen = |b: Option<&u8>| b.is_some_and(|b| (0x21..0x7f).contains(b));
    let bytes = raw.as_bytes();
    if seen(bytes.first()) && seen(bytes.last()) { raw } else { raw.trim() }
}

fn parse_cell(raw: &str, spec: &ColumnSpec) -> Result<ParsedCell, String> {
    if is_null(raw) {
        if !spec.nullable {
            return Err(format!("NULL_NOT_ALLOWED:{}", spec.name));
        }
        return Ok(match spec.field_type {
            FieldType::String => ParsedCell::String(None),
            FieldType::Int64 => ParsedCell::Int64(None),
            FieldType::Boolean => ParsedCell::Boolean(None),
            FieldType::Date => ParsedCell::Date(None),
            FieldType::Timestamp => ParsedCell::Timestamp(None),
            FieldType::Decimal { .. } => ParsedCell::Decimal(None),
            FieldType::Double => ParsedCell::Double(None),
        });
    }

    match spec.field_type {
        FieldType::String => Ok(ParsedCell::String(Some(raw.to_string()))),
        FieldType::Int64 => raw
            .parse::<i64>()
            .map(|v| ParsedCell::Int64(Some(v)))
            .map_err(|_| format!("INVALID_INT:{}", spec.name)),
        FieldType::Boolean if raw.eq_ignore_ascii_case("true") => Ok(ParsedCell::Boolean(Some(true))),
        FieldType::Boolean if raw.eq_ignore_ascii_case("false") => Ok(ParsedCell::Boolean(Some(false))),
        FieldType::Boolean => Err(format!("INVALID_BOOL:{}", spec.name)),
        FieldType::Date => {
            let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
            plain_date(raw.as_bytes())
                .map_or_else(|| NaiveDate::parse_from_str(raw, "%Y-%m-%d"), Ok)
                .map(|d| ParsedCell::Date(Some((d - epoch).num_days() as i32)))
                .map_err(|_| format!("INVALID_DATE:{}", spec.name))
        }
        FieldType::Timestamp => parse_ts(raw)
            .map(|ts| ParsedCell::Timestamp(Some(ts)))
            .map_err(|_| format!("INVALID_TIMESTAMP:{}", spec.name)),
        FieldType::Decimal { precision, scale } => parse_dec(raw, scale)
            .and_then(|v| if v.unsigned_abs() < 10u128.pow(precision as u32) { Ok(v) } else { Err(()) })
            .map(|v| ParsedCell::Decimal(Some(v)))
            .map_err(|_| format!("INVALID_DECIMAL:{}", spec.name)),
        FieldType::Double => {
            parse_double(raw).map(|v| ParsedCell::Double(Some(v))).ok_or_else(|| format!("INVALID_DOUBLE:{}", spec.name))
        }
    }
}

/// `YYYY-MM-DD` written in full, which needs no pattern; `None` for all else, also a wrong date.
fn plain_date(s: &[u8]) -> Option<NaiveDate> {
    let &[a, b, c, d, b'-', e, f, b'-', g, h] = s else { return None };
    NaiveDate::from_ymd_opt((number([a, b])? * 100 + number([c, d])?) as i32, number([e, f])?, number([g, h])?)
}

/// `YYYY-MM-DD HH:MM:SS`, also with a `T`.
fn plain_moment(s: &[u8]) -> Option<NaiveDateTime> {
    let (date, time) = s.split_at_checked(10)?;
    let &[b' ' | b'T', a, b, b':', c, d, b':', e, f] = time else { return None };
    Some(plain_date(date)?.and_time(NaiveTime::from_hms_opt(number([a, b])?, number([c, d])?, number([e, f])?)?))
}

fn number(two: [u8; 2]) -> Option<u32> {
    let [a, b] = two.map(|b| b.wrapping_sub(b'0') as u32);
    (a < 10 && b < 10).then_some(a * 10 + b)
}

fn parse_ts(s: &str) -> Result<i64, ()> {
    if let Some(t) = plain_moment(s.as_bytes()) {
        return Ok(t.and_utc().timestamp_micros());
    }
    if let Ok(dt) = NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f") {
        return Ok(dt.and_utc().timestamp_micros());
    }
    if let Ok(dt) = NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S%.f") {
        return Ok(dt.and_utc().timestamp_micros());
    }
    Err(())
}

fn parse_dec(s: &str, scale: i8) -> Result<i128, ()> {
    let digits = s.strip_prefix(['-', '+']).unwrap_or(s).as_bytes();
    // The largest number that this can give is below 10^37, so nothing overflows.
    if digits.len() > 18 || scale > 19 {
        return parse_long_dec(s, scale);
    }
    let (mut val, mut point) = (0u64, None);
    for (i, b) in digits.iter().enumerate() {
        match b {
            b'0'..=b'9' => val = val * 10 + (b - b'0') as u64,
            b'.' if point.is_none() && i > 0 => point = Some(i),
            _ => return Err(()),
        }
    }
    let decimals = point.map_or(0, |i| digits.len() - i - 1);
    let missing = (scale.max(0) as usize).checked_sub(decimals).ok_or(())?;
    if digits.is_empty() {
        return Err(());
    }
    let val = val as i128 * TEN_TO[missing] as i128;
    Ok(if s.starts_with('-') { -val } else { val })
}

/// 10 to the power of the index.
const TEN_TO: [u64; 20] = {
    let mut all = [1; 20];
    let mut i = 1;
    while i < all.len() {
        all[i] = all[i - 1] * 10;
        i += 1;
    }
    all
};

fn parse_long_dec(s: &str, scale: i8) -> Result<i128, ()> {
    let (neg, unsigned) = if let Some(r) = s.strip_prefix('-') {
        (true, r)
    } else if let Some(r) = s.strip_prefix('+') {
        (false, r)
    } else {
        (false, s)
    };
    let (int_p, frac_p) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    if int_p.is_empty() || !int_p.bytes().all(|b| b.is_ascii_digit()) {
        return Err(());
    }
    if !frac_p.bytes().all(|b| b.is_ascii_digit()) {
        return Err(());
    }
    let sc = scale.max(0) as usize;
    if frac_p.len() > sc {
        return Err(());
    }
    let mut digits = String::with_capacity(int_p.len() + sc);
    digits.push_str(int_p);
    digits.push_str(frac_p);
    for _ in 0..(sc - frac_p.len()) {
        digits.push('0');
    }
    let val: i128 = digits.parse().map_err(|_| ())?;
    Ok(if neg { -val } else { val })
}

/// The Arrow type of a column type.
pub fn field_type_to_arrow(ft: &FieldType) -> DataType {
    match ft {
        FieldType::String => DataType::Utf8,
        FieldType::Int64 => DataType::Int64,
        FieldType::Boolean => DataType::Boolean,
        FieldType::Date => DataType::Date32,
        FieldType::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
        FieldType::Decimal { precision, scale } => DataType::Decimal128(*precision, *scale),
        FieldType::Double => DataType::Float64,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::compute::filter_record_batch;

    /// Refuses the rows whose first column holds an `x`.
    #[derive(Debug)]
    struct NoX;

    impl BatchStep for NoX {
        fn apply(&self, _: usize, batch: RecordBatch) -> Result<Stepped> {
            let good: Vec<bool> = batch.column(0).as_string::<i32>().iter().map(|t| !t.unwrap().contains('x')).collect();
            let bad = good.iter().enumerate().filter(|(_, g)| !**g).map(|(i, _)| (i, "HAS_X".to_string())).collect();
            Ok(Stepped { valid: filter_record_batch(&batch, &good.into())?, bad })
        }

        fn header(&self, _: &Path, names: &[String]) -> Result<()> {
            anyhow::ensure!(names == ["a", "b"], "not the columns that were promised: {names:?}");
            Ok(())
        }
    }

    #[test]
    fn a_step_sees_every_batch_and_its_rejects_keep_the_order_of_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.csv");
        let schema = ["a", "b"].map(|n| ColumnSpec { name: n.into(), field_type: FieldType::String, nullable: false, pii: false });
        let spec = CsvReadSpec { has_header: true, schema: &schema, lineage: false, format: CsvFormat::default(), step: Some(&NoX), threads: 1 };
        let read = |text: &str| {
            std::fs::write(&path, text).unwrap();
            let (mut valid, mut reject) = (Vec::new(), Vec::new());
            let counts = stream_csv(std::slice::from_ref(&path), &spec, &mut |v, r| {
                valid.push(v);
                reject.push(r);
                Ok(())
            })?;
            CsvRejectOutput::from_batches(valid, reject, counts)
        };
        let out = read("a,b\n1,p\n2x,q\n3\n4x,\"r,s\"\n5,t\n").unwrap();
        assert_eq!((out.raw_rows, out.valid_rows, out.reject_rows), (5, 2, 3));
        let text = |i: usize| out.reject_batch.column(i).as_string::<i32>().iter().flatten().collect::<Vec<_>>();
        assert_eq!(text(2), ["2x,q", "3", "4x,r,s"]);
        assert_eq!(text(3), ["HAS_X", "COLUMN_COUNT_MISMATCH: expected 2, got 1", "HAS_X"]);
        assert!(read("a,c\n1,2\n").unwrap_err().to_string().contains("promised"));
    }

    /// Every way to cut the file, and every number of threads, must give what the `csv` crate gives
    /// when it reads the file from start to end.
    #[test]
    fn a_csv_file_reads_the_same_wherever_it_is_cut() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.csv");
        let text = |name: &str| ColumnSpec { name: name.into(), field_type: FieldType::String, nullable: true, pii: false };
        let schema = [text("a"), text("b"), ColumnSpec { field_type: FieldType::Int64, ..text("n") }];
        // A small generator: the same texts on every run.
        let mut seed = 7u32;
        let mut pick = move |n: usize| {
            seed = seed.wrapping_mul(1_103_515_245).wrapping_add(12345);
            (seed >> 16) as usize % n
        };
        let pieces = [
            "x", "yy", "", " z ", "\"q\"", "\"a,b\"", "\"l1\nl2\"", "\"\r\n\n\"", "\"say \"\"hi\"\"\"", "5\" pipe", "中文", "\u{feff}m",
            "\"\n\"", "NULL", "\"x\"y",
        ];
        let mut texts = vec!["".to_string(), "\n\n".to_string(), "1,2,3".to_string(), "a,\"open\nb,c,1\nd,e,2\n".to_string(), "\u{feff}a,b,1\n".to_string()];
        for i in 0..60 {
            let end = ["\n", "\r\n", "\n\n"][i % 3];
            let lines = (0..pick(12)).map(|_| {
                let n = ["1", "22", "", "bad"][pick(4)];
                format!("{},{},{n}{}", pieces[pick(pieces.len())], pieces[pick(pieces.len())], if pick(9) == 0 { ",more" } else { "" })
            });
            texts.push(lines.map(|l| l + end).collect::<String>());
        }
        for (i, body) in texts.iter().enumerate() {
            let has_header = i % 2 == 0;
            let text = if has_header { format!("a,\"b\",n\r\n{}", body.trim_start_matches('\u{feff}')) } else { body.clone() };
            std::fs::write(&path, &text).unwrap();
            let expected: Vec<Vec<String>> = csv::ReaderBuilder::new()
                .has_headers(has_header)
                .flexible(true)
                .from_reader(text.as_bytes())
                .records()
                .map(|r| r.unwrap().iter().map(str::to_string).collect())
                .collect();
            let spec = CsvReadSpec { has_header, schema: &schema, lineage: true, format: CsvFormat::default(), step: None, threads: 1 };
            for size in (1..=text.len().min(40)).chain([1000]) {
                for threads in [1, 3] {
                    let blocks = Blocks::of_file(&path, 0, Cut::After(b'\n')).unwrap().with_size(size);
                    let (mut valid, mut reject, mut counts) = (Vec::new(), Vec::new(), SourceCounts::default());
                    read_csv_blocks(&path, &spec, (blocks, None), threads, &mut counts, &mut |v, r| {
                        valid.push(v);
                        reject.push(r);
                        Ok(())
                    })
                    .unwrap();
                    let out = CsvRejectOutput::from_batches(valid, reject, counts).unwrap();
                    assert_eq!(out.raw_rows as usize, expected.len(), "{text:?} in {size}");
                    let mut good = Vec::new();
                    let mut bad = Vec::new();
                    for (row, r) in expected.iter().enumerate() {
                        match r.as_slice() {
                            [a, b, n] if n != "bad" => {
                                let given = |t: &str| Some(t.trim().to_string()).filter(|t| !is_null(t));
                                good.push((row as i64 + 1, given(a), given(b), n.parse::<i64>().ok()));
                            }
                            _ => bad.push((row as i64 + 1, r.join(","))),
                        }
                    }
                    let (v, r) = (&out.valid_batch, &out.reject_batch);
                    let text_of = |c: usize| v.column(c).as_string::<i32>().iter().map(|t| t.map(str::to_string));
                    let ints = |b: &RecordBatch, c: usize| b.column(c).as_primitive::<Int64Type>().iter().collect::<Vec<_>>();
                    let rows = ints(v, 4).into_iter().flatten().zip(text_of(0)).zip(text_of(1)).zip(ints(v, 2));
                    assert_eq!(rows.map(|(((r, a), b), n)| (r, a, b, n)).collect::<Vec<_>>(), good, "{text:?} in {size}");
                    let raws = r.column(2).as_string::<i32>().iter().flatten().map(str::to_string);
                    assert_eq!(ints(r, 1).into_iter().flatten().zip(raws).collect::<Vec<_>>(), bad, "{text:?} in {size}");
                }
            }
        }
    }

    /// What is found eight bytes at a time is what the reader finds that knows every way.
    #[test]
    fn records_are_the_same_with_and_without_the_reader() {
        let mut seed = 11u32;
        let mut pick = move |n: usize| {
            seed = seed.wrapping_mul(1_103_515_245).wrapping_add(12345);
            (seed >> 16) as usize % n
        };
        let pieces = [
            ",", ",", ",", "\n", "\n", "\r\n", "\r", "\"", "\"", "\"\"", "\",\"", "\"\n\"", "'", ";", " ", "a", "long enough for two", "中文字", "\u{feff}",
            "\u{80}", "1.5", "NULL", "\0", "\u{7f}",
        ];
        for i in 0..20_000 {
            let text: String = (0..pick(24)).map(|_| pieces[pick(pieces.len())]).collect();
            let marks = [(b',', Some(b'"')), (b';', Some(b'\'')), (b',', None), (b' ', Some(b'"')), (b'"', Some(b'"'))][i % 5];
            let marks = Marks { delimiter: marks.0, quote: marks.1 };
            for (start, last) in [(false, false), (false, true), (true, true)] {
                let all = |simple: bool| {
                    let mut records = Records::new(marks, start);
                    if simple {
                        records.simple();
                    }
                    let (mut at, mut out) = (0, Vec::new());
                    loop {
                        let from = at;
                        let found = records.next(text.as_bytes(), &mut at, last);
                        let fields = records.fields(Some(&text)).ok().unwrap();
                        let fields: Vec<_> = (0..records.spans.len()).map(|i| fields.get(i).unwrap().to_string()).collect();
                        match found {
                            Found::Record => out.push((fields, records.joined(text.as_bytes(), b','))),
                            Found::End => return (out, None),
                            // It may start with the rest of the last line end.
                            Found::Unfinished => return (out, Some(text[from..].trim_start_matches(['\r', '\n']).to_string())),
                        }
                    }
                };
                assert_eq!(all(true), all(false), "{text:?} {} {start} {last}", i % 5);
            }
        }
    }

    #[test]
    fn numbers_and_dates_read_the_same_without_a_pattern() {
        let mut seed = 5u32;
        let mut pick = move |n: usize| {
            seed = seed.wrapping_mul(1_103_515_245).wrapping_add(12345);
            (seed >> 16) as usize % n
        };
        for _ in 0..40_000 {
            let len = pick(23);
            let text: String = (0..len).map(|_| char::from(b"0123456789012345678900000..-+ x"[pick(31)])).collect();
            for scale in [-2, 0, 2, 6, 19, 20, 38] {
                assert_eq!(parse_dec(&text, scale), parse_long_dec(&text, scale), "{text:?} {scale}");
            }
        }
        for text in ["", "-", "+", ".", ".5", "5.", "-5.", "+-5", "-0", "1.2.3", "999999999999999999", "９", "-.1"] {
            assert_eq!(parse_dec(text, 2), parse_long_dec(text, 2), "{text:?}");
        }
        let two = |n: usize| format!("{n:02}");
        for _ in 0..15_000 {
            let mut text = format!("{}{}-{}-{}", two(pick(100)), two(pick(100)), two(pick(14)), two(pick(33)));
            text += &format!("{}{}:{}:{}", ["T", " "][pick(2)], two(pick(26)), two(pick(62)), two(pick(62)));
            if pick(3) == 0 {
                let at = pick(text.len());
                text.replace_range(at..at + 1, ["", "7", "/", " ", "+"][pick(5)]);
            }
            let slow = ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f"].iter().find_map(|p| NaiveDateTime::parse_from_str(&text, p).ok());
            assert_eq!(parse_ts(&text).ok(), slow.map(|t| t.and_utc().timestamp_micros()), "{text:?}");
            let day = &text[..text.len().min(10)];
            if let Some(d) = plain_date(day.as_bytes()) {
                assert_eq!(NaiveDate::parse_from_str(day, "%Y-%m-%d"), Ok(d), "{day:?}");
            }
        }
    }

    #[test]
    fn text_in_other_encodings_is_cut_and_marked_as_a_whole_file_is() {
        let dir = tempfile::tempdir().unwrap();
        let schema = ["a", "b"].map(|n| ColumnSpec { name: n.into(), field_type: FieldType::String, nullable: true, pii: false });
        let big5: &[u8] = b"a,b\n\xA4\xA4,1\n\xA4\n\xA4,2\n3,\"\xA4\xE5\n\"\n";
        let utf16: Vec<u8> = "\u{feff}a,b\n中,1\n上\u{0a0a},2\n".encode_utf16().flat_map(u16::to_le_bytes).collect();
        let marked = "\u{feff}a,b\n中,1\n".as_bytes().to_vec();
        for (name, data, valid) in [("b.csv", big5.to_vec(), 2), ("u.csv", utf16, 2), ("m.csv", marked, 1)] {
            let path = dir.path().join(name);
            std::fs::write(&path, data).unwrap();
            let format = CsvFormat { encoding: Some(encoding_rs::BIG5), ..Default::default() };
            let spec = CsvReadSpec { has_header: true, schema: &schema, lineage: true, format, step: None, threads: 2 };
            for size in 1..30 {
                let (blocks, encoding) = csv_blocks(&path, &format).unwrap();
                let (mut first, mut counts) = (Vec::new(), SourceCounts::default());
                read_csv_blocks(&path, &spec, (blocks.with_size(size), encoding), 2, &mut counts, &mut |v, _| {
                    first.extend(v.column(0).as_string::<i32>().iter().flatten().map(str::to_string));
                    Ok(())
                })
                .unwrap();
                assert_eq!((counts.valid_rows, first[0].as_str()), (valid, "中"), "{name} in {size}");
            }
        }
    }
}
