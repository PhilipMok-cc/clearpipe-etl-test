//! CSV with settings of its own, and fixed-width records.

use std::io::{BufReader, Write};

use connectors::script::Script;
use connectors::{ExcelWriter, FixedWriteSpec, FixedWriter, TextEncoding};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray, StringBuilder};
use datafusion::arrow::csv::writer::Terminator;
use datafusion::arrow::csv::reader::Format;
use datafusion::arrow::csv::{QuoteStyle, ReaderBuilder, WriterBuilder};
use datafusion::arrow::datatypes::{Date32Type, Decimal128Type, TimeUnit, TimestampMicrosecondType, TimestampNanosecondType};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::execution::SendableRecordBatchStream;
use futures::StreamExt;
use ir::dates::DatePattern;
use ir::fixed::{FixedColumn, FixedKind, FixedLayout, NullRule};
use ir::frame::{FramePart, FrameValue};
use ir::format::FormatBody;
use ir::output::{is_ebcdic, BlankNulls, CsvOutput, CsvQuotes, FixedEnd, FixedOutput, FixedTarget};
use ir::schema_file::RecordEnd;
use operators::text_file::BadText;

use super::*;

type Written<T> = std::result::Result<T, DataFusionError>;

fn refuse(message: impl std::fmt::Display) -> DataFusionError {
    DataFusionError::Execution(message.to_string())
}

pub(super) async fn write_excel(
    mut rows: SendableRecordBatchStream,
    more: Vec<(String, DataFrame)>,
    path: &str,
    sheet: Option<&str>,
    has_header: bool,
) -> Written<u64> {
    let said = |e: anyhow::Error| refuse(format!("{e:#}"));
    let mut writer = ExcelWriter::new(&rows.schema(), sheet, has_header).map_err(said)?;
    while let Some(batch) = rows.next().await {
        writer.write(&batch?).map_err(said)?;
    }
    let first = writer.count();
    for (name, df) in more {
        let mut rows = df.execute_stream().await?;
        let said = |e: anyhow::Error| refuse(format!("sheet '{name}': {e:#}"));
        writer.next_sheet(&rows.schema(), &name, has_header).map_err(said)?;
        while let Some(batch) = rows.next().await {
            writer.write(&batch?).map_err(said)?;
        }
    }
    writer.save(Path::new(path)).map_err(said)?;
    Ok(first)
}

pub(super) async fn write_csv(mut rows: SendableRecordBatchStream, mut file: OutputFile, how: &CsvOutput, frame: &Frame) -> Written<u64> {
    let encoding = how.encoding.as_deref().map(TextEncoding::parse).transpose().map_err(refuse)?;
    let builder = WriterBuilder::new()
        .with_delimiter(how.delimiter)
        .with_null(how.null_text.clone())
        .with_line_terminator(if how.crlf { Terminator::CRLF } else { Terminator::Any(b'\n') })
        .with_quote_style(match how.quotes {
            CsvQuotes::Needed => QuoteStyle::Necessary,
            CsvQuotes::Always => QuoteStyle::Always,
            CsvQuotes::Never => QuoteStyle::Never,
        });
    if how.bom {
        file.write_all(b"\xEF\xBB\xBF")?;
    }
    let end = if how.crlf { FixedEnd::CrLf } else { FixedEnd::Newline };
    let mut totals = Totals::new(&rows.schema(), frame)?;
    file.write_all(&frame_line(&frame.header, &totals, encoding.unwrap_or(TextEncoding::Utf8), end, None)?)?;
    let (mut count, mut header) = (0, how.has_header);
    let (mut text, mut coded) = (Vec::new(), Vec::new());
    let first = RecordBatch::new_empty(rows.schema());
    let mut next = Some(Ok(first));
    while let Some(batch) = next {
        let batch = batch?;
        totals.add(&batch)?;
        let batch = dates_as_text(batch, how, count)?;
        no_false_nulls(&batch, how, count)?;
        text.clear();
        builder.clone().with_header(header).build(&mut text).write(&batch)?;
        if how.quotes == CsvQuotes::Never {
            nothing_needs_quotes(&batch, how, &text, header, count)?;
        }
        header = false;
        match encoding {
            None | Some(TextEncoding::Utf8) => file.write_all(&text)?,
            Some(e) => {
                coded.clear();
                let all = std::str::from_utf8(&text).map_err(refuse)?;
                e.encode(all, &mut coded).map_err(|m| which_text(&batch, e, count).unwrap_or_else(|| refuse(m)))?;
                file.write_all(&coded)?;
            }
        }
        count += batch.num_rows() as u64;
        next = rows.next().await;
    }
    file.write_all(&frame_line(&frame.trailer, &totals, encoding.unwrap_or(TextEncoding::Utf8), end, None)?)?;
    file.finish()?;
    Ok(count)
}

/// The first text that the encoding cannot hold.
fn which_text(batch: &RecordBatch, encoding: TextEncoding, before: u64) -> Option<DataFusionError> {
    for (f, c) in batch.schema().fields().iter().zip(batch.columns()) {
        let cells = ArrayFormatter::try_new(c.as_ref(), &FormatOptions::default()).ok()?;
        for r in 0..c.len() {
            if let Err(m) = encoding.encode(&cells.value(r).to_string(), &mut Vec::new()) {
                return Some(refuse(format!("row {}, column '{}': {m}", before + r as u64 + 1, f.name())));
            }
        }
    }
    None
}

/// Dates written in a pattern of the user's.
fn dates_as_text(batch: RecordBatch, how: &CsvOutput, before: u64) -> Written<RecordBatch> {
    if how.date_format.is_none() && how.timestamp_format.is_none() {
        return Ok(batch);
    }
    let schema = batch.schema();
    let (mut fields, mut columns) = (Vec::new(), Vec::new());
    for (f, c) in schema.fields().iter().zip(batch.columns()) {
        let written = match (c.data_type(), &how.date_format, &how.timestamp_format) {
            (DataType::Date32, Some(p), _) => {
                let days = c.as_primitive::<Date32Type>();
                Some(in_pattern(c, p, f.name(), before, |r| days.value_as_datetime(r))?)
            }
            (DataType::Timestamp(TimeUnit::Nanosecond, None), _, Some(p)) => {
                let at = c.as_primitive::<TimestampNanosecondType>();
                Some(in_pattern(c, p, f.name(), before, |r| at.value_as_datetime(r))?)
            }
            // Microseconds reach the year 9999, nanoseconds do not.
            (DataType::Timestamp(_, None), _, Some(p)) => {
                let exact = datafusion::arrow::compute::CastOptions { safe: false, ..Default::default() };
                let to = DataType::Timestamp(TimeUnit::Microsecond, None);
                let at = datafusion::arrow::compute::cast_with_options(c, &to, &exact)?;
                let at = at.as_primitive::<TimestampMicrosecondType>();
                Some(in_pattern(c, p, f.name(), before, |r| at.value_as_datetime(r))?)
            }
            _ => None,
        };
        fields.push(match written {
            Some(_) => Field::new(f.name(), DataType::Utf8, true),
            None => f.as_ref().clone(),
        });
        columns.push(written.map_or_else(|| c.clone(), |t| Arc::new(t) as ArrayRef));
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

fn in_pattern(
    from: &ArrayRef,
    pattern: &DatePattern,
    name: &str,
    before: u64,
    value: impl Fn(usize) -> Option<chrono::NaiveDateTime>,
) -> Written<StringArray> {
    let mut out = StringBuilder::new();
    let mut text = String::new();
    for r in 0..from.len() {
        if from.is_null(r) {
            out.append_null();
            continue;
        }
        text.clear();
        let t = value(r);
        if !t.is_some_and(|t| pattern.write(t, &mut text)) {
            let shown = t.map_or("a date out of range".to_string(), |t| t.to_string());
            return Err(refuse(format!("row {}, column '{name}': {shown} cannot be written whole as {pattern}", before + r as u64 + 1)));
        }
        out.append_value(&text);
    }
    Ok(out.finish())
}

/// With `null_text = "NULL"`, a text that says NULL would be read as no value.
fn no_false_nulls(batch: &RecordBatch, how: &CsvOutput, before: u64) -> Written<()> {
    if how.null_text.is_empty() {
        return Ok(());
    }
    for (f, c) in batch.schema().fields().iter().zip(batch.columns()) {
        let found = match c.data_type() {
            DataType::Utf8 => c.as_string::<i32>().iter().position(|t| t == Some(how.null_text.as_str())),
            DataType::LargeUtf8 => c.as_string::<i64>().iter().position(|t| t == Some(how.null_text.as_str())),
            DataType::Utf8View => c.as_string_view().iter().position(|t| t == Some(how.null_text.as_str())),
            _ => None,
        };
        if let Some(r) = found {
            return Err(refuse(format!(
                "row {}, column '{}': the text is '{}', which stands for NULL in this file; choose another 'null_text'",
                before + r as u64 + 1,
                f.name(),
                how.null_text
            )));
        }
    }
    Ok(())
}

/// Without quotes, a delimiter or line break inside a text would shift the columns.
fn nothing_needs_quotes(batch: &RecordBatch, how: &CsvOutput, text: &[u8], header: bool, before: u64) -> Written<()> {
    let (rows, columns) = (batch.num_rows() + header as usize, batch.num_columns());
    let count = |wanted: u8| text.iter().filter(|&&b| b == wanted).count();
    let regular = count(how.delimiter) == rows * columns.saturating_sub(1)
        && count(b'\n') == rows
        && count(b'\r') == if how.crlf { rows } else { 0 };
    if regular {
        return Ok(());
    }
    let breaks = |t: &str| t.bytes().any(|b| b == how.delimiter || b == b'\n' || b == b'\r');
    let options = FormatOptions::default().with_null(&how.null_text);
    for (f, c) in batch.schema().fields().iter().zip(batch.columns()) {
        if header && breaks(f.name()) {
            return Err(refuse(format!("the column name '{}' holds the delimiter; use quotes or another delimiter", f.name())));
        }
        let cells = ArrayFormatter::try_new(c.as_ref(), &options)?;
        for r in 0..c.len() {
            if breaks(&cells.value(r).try_to_string()?) {
                return Err(refuse(format!(
                    "row {}, column '{}' holds the delimiter or a line break; use quotes or another delimiter",
                    before + r as u64 + 1,
                    f.name()
                )));
            }
        }
    }
    Err(refuse("a value needs quotes; use quotes or another delimiter"))
}

pub(super) async fn write_fixed(mut rows: SendableRecordBatchStream, mut file: OutputFile, how: &FixedWriteSpec, frame: &Frame) -> Written<u64> {
    let (mut writer, _) = FixedWriter::new(&rows.schema(), how.clone()).map_err(|e| refuse(format!("{e:#}")))?;
    let mut count = 0;
    let mut buf = Vec::new();
    let mut totals = Totals::new(&rows.schema(), frame)?;
    // Without anything between the records, only their equal length tells them apart.
    let len = if how.end == FixedEnd::None { how.record_len.or(Some(how.layout.record_len)) } else { how.record_len };
    file.write_all(&frame_line(&frame.header, &totals, how.encoding, how.end, len)?)?;
    while let Some(batch) = rows.next().await {
        let batch = batch?;
        totals.add(&batch)?;
        buf.clear();
        writer.write(&batch, &mut buf).map_err(|e| refuse(format!("{e:#}")))?;
        file.write_all(&buf)?;
        count += batch.num_rows() as u64;
    }
    file.write_all(&frame_line(&frame.trailer, &totals, how.encoding, how.end, len)?)?;
    file.finish()?;
    Ok(count)
}

/// The lines around the rows, with their parameters filled in.
#[derive(Debug, Clone, Default)]
pub(super) struct Frame {
    header: Vec<FramePart>,
    trailer: Vec<FramePart>,
}

impl Frame {
    pub fn is_empty(&self) -> bool {
        self.header.is_empty() && self.trailer.is_empty()
    }
}

/// The number of rows and the exact sums that a trailer asks for.
struct Totals {
    rows: i64,
    /// Name, place among the columns, sum and its decimals.
    sums: Vec<(String, usize, i128, i8)>,
}

impl Totals {
    fn new(schema: &Schema, frame: &Frame) -> Written<Self> {
        let mut sums = Vec::new();
        for p in &frame.trailer {
            let FramePart::Value(FrameValue::Sum(name), _) = p else { continue };
            let at = schema.fields().iter().position(|f| f.name() == name).or_else(|| schema.fields().iter().position(|f| f.name().eq_ignore_ascii_case(name)));
            let at = at.ok_or_else(|| refuse(format!("trailer: the input has no column '{name}'")))?;
            let scale = match schema.field(at).data_type() {
                DataType::Decimal128(_, s) => *s,
                t if t.is_integer() => 0,
                t => return Err(refuse(format!("trailer: '{name}' is {t}; only decimal and int columns have an exact sum"))),
            };
            sums.push((name.clone(), at, 0, scale));
        }
        Ok(Self { rows: 0, sums })
    }

    fn add(&mut self, batch: &RecordBatch) -> Written<()> {
        self.rows += batch.num_rows() as i64;
        for (name, at, sum, scale) in &mut self.sums {
            let numbers = datafusion::arrow::compute::cast(batch.column(*at), &DataType::Decimal128(38, *scale))?;
            for v in numbers.as_primitive::<Decimal128Type>().iter().flatten() {
                *sum = sum.checked_add(v).ok_or_else(|| refuse(format!("trailer: the sum of '{name}' is too large")))?;
            }
        }
        Ok(())
    }
}

/// One line as a record of its own, so that it gets the same encoding, line end and length as the rows.
fn frame_line(parts: &[FramePart], totals: &Totals, encoding: TextEncoding, end: FixedEnd, record_len: Option<usize>) -> Written<Vec<u8>> {
    let mut out = Vec::new();
    if parts.is_empty() {
        return Ok(out);
    }
    let (mut layout, mut fields, mut columns) = (FixedLayout::default(), Vec::new(), Vec::<ArrayRef>::new());
    for p in parts {
        let name = format!("part {}", fields.len() + 1);
        let (mut to, value): (FixedColumn, ArrayRef) = match p {
            FramePart::Value(v, to) => {
                let (number, scale) = match v {
                    FrameValue::Count => (i128::from(totals.rows), 0),
                    FrameValue::Sum(c) => totals.sums.iter().find(|s| s.0 == *c).map(|s| (s.2, s.3)).expect("collected from the same trailer"),
                };
                let number = Decimal128Array::from(vec![number]).with_precision_and_scale(38, scale)?;
                match to {
                    Some(to) => (to.clone(), Arc::new(number)),
                    None => as_text(&number.value_as_string(0), encoding)?,
                }
            }
            FramePart::Text(t) => as_text(t, encoding)?,
        };
        to.name = name.clone();
        to.offset = layout.record_len;
        layout.record_len += to.len;
        fields.push(Field::new(name, value.data_type().clone(), false));
        columns.push(value);
        layout.columns.push(to);
    }
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?;
    let spec = FixedWriteSpec { layout, encoding, end, record_len };
    let said = |e: anyhow::Error| refuse(format!("header or trailer: {e:#}"));
    let (mut writer, _) = FixedWriter::new(&batch.schema(), spec).map_err(said)?;
    writer.write(&batch, &mut out).map_err(said)?;
    Ok(out)
}

/// A text that takes exactly the room it needs.
fn as_text(text: &str, encoding: TextEncoding) -> Written<(FixedColumn, ArrayRef)> {
    let mut bytes = Vec::new();
    encoding.encode(text, &mut bytes).map_err(|m| refuse(format!("header or trailer: {m}")))?;
    let column = FixedColumn { name: String::new(), offset: 0, len: bytes.len(), kind: FixedKind::Text, integer: false, null: NullRule::Never };
    Ok((column, Arc::new(StringArray::from(vec![text]))))
}

/// Read CSV files whose columns nobody has described, and that DataFusion cannot read by itself.
/// The types come from the first rows, as they do for an ordinary file.
pub(super) fn read_undescribed(
    paths: &[PathBuf],
    has_header: bool,
    how: &CsvFormat,
    exec: &Executor,
) -> Result<StageData> {
    let format = Format::default().with_header(has_header).with_delimiter(how.delimiter.unwrap_or(b','));
    let open = |p: &PathBuf| Ok::<_, anyhow::Error>(BufReader::with_capacity(1 << 20, how.open(p, BadText::Refuse)?));
    let (mut left, mut found) = (1000, None::<Vec<Field>>);
    for p in paths {
        if left == 0 {
            break;
        }
        let (schema, rows) = format.infer_schema(open(p)?, Some(left)).with_context(|| format!("cannot read '{}'", p.display()))?;
        left -= rows.min(left);
        let fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
        found = Some(match found {
            None => fields,
            Some(before) if before.len() != fields.len() => {
                bail!("'{}' has {} columns, but the files before it have {}", p.display(), fields.len(), before.len())
            }
            Some(before) => before.iter().zip(&fields).map(|(a, b)| a.clone().with_data_type(either(a.data_type(), b.data_type()))).collect(),
        });
    }
    let fields = found.unwrap_or_default().into_iter().map(|f| match f.data_type() {
        DataType::Null => f.with_data_type(DataType::Utf8),
        _ => f,
    });
    let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
    let mut out = exec.store.writer();
    out.push(RecordBatch::new_empty(schema.clone()))?;
    for p in paths {
        let rows = ReaderBuilder::new(schema.clone())
            .with_format(format.clone())
            .with_batch_size(operators::SOURCE_BATCH_ROWS)
            .build_buffered(open(p)?)?;
        for batch in rows {
            out.push(batch.with_context(|| format!("cannot read '{}'", p.display()))?)?;
        }
    }
    out.finish()
}

/// The columns of CSV files that nobody has described, all as text. Every file must have the same.
pub(super) fn all_text(paths: &[PathBuf], has_header: bool, how: &CsvFormat) -> Result<Vec<ColumnSpec>> {
    let mut first: Option<Vec<String>> = None;
    for p in paths {
        let mut reader = csv::ReaderBuilder::new()
            .has_headers(false)
            .delimiter(how.delimiter.unwrap_or(b','))
            .from_reader(BufReader::new(how.open(p, BadText::Refuse)?));
        let line = reader.records().next().transpose().with_context(|| format!("cannot read '{}'", p.display()))?;
        let line = line.with_context(|| format!("EMPTY_FILE: '{}' has no header", p.display()))?;
        let names: Vec<String> = match has_header {
            true => line.iter().map(|n| n.trim_start_matches('\u{feff}').trim().to_string()).collect(),
            false => (1..=line.len()).map(|n| format!("column_{n}")).collect(),
        };
        if let Some(n) = names.iter().enumerate().find(|(i, n)| names[..*i].iter().any(|m| m.eq_ignore_ascii_case(n))) {
            bail!("'{}' has the column '{}' twice", p.display(), n.1);
        }
        let sorted = |n: &[String]| n.iter().map(|n| n.to_lowercase()).collect::<std::collections::BTreeSet<_>>();
        match &first {
            None => first = Some(names),
            Some(f) if sorted(f) != sorted(&names) => bail!("'{}' has other columns than '{}'", p.display(), paths[0].display()),
            Some(_) => {}
        }
    }
    let names = first.unwrap_or_default();
    Ok(names.into_iter().map(|name| ColumnSpec { name, field_type: FieldType::String, nullable: true, pii: false }).collect())
}

/// The type that holds the values of both.
fn either(a: &DataType, b: &DataType) -> DataType {
    match (a, b) {
        _ if a == b => a.clone(),
        (DataType::Null, other) | (other, DataType::Null) => other.clone(),
        (DataType::Int64, DataType::Float64) | (DataType::Float64, DataType::Int64) => DataType::Float64,
        _ => DataType::Utf8,
    }
}

impl Executor<'_> {
    /// The script that the files of a node go through.
    pub(super) fn through(&self, stage: &StageNode) -> Result<Option<Arc<dyn Through>>> {
        let Some(c) = &stage.command else { return Ok(None) };
        let command: Result<Vec<_>, _> = c.command.iter().map(|a| expand_uri_template(a, self.resolved)).collect();
        let root = [&self.ir.defaults.root, &self.resolved.project_root].into_iter().find(|r| !r.as_os_str().is_empty()).map_or(Path::new(""), |r| r);
        let root = if root.as_os_str().is_empty() { Path::new(".") } else { root };
        let script = Script::new(root, &command?, &c.secret)?;
        // As in the arguments: a text stays as it is, although it may look like a date.
        let text = |p: &ParamValue| if p.param_type == FieldType::Date { ir::date_text(&p.value) } else { p.value.clone() };
        let script = self.resolved.params.iter().fold(script, |s, (name, p)| s.param(name, &text(p)));
        Ok(Some(Arc::new(FileScript { script, name: c.command[0].clone() })))
    }

    pub(super) fn frame(&self, stage: &StageNode) -> Result<Frame> {
        let fill = |line: &Option<ir::frame::FrameLine>, key: &str| -> Result<Vec<FramePart>> {
            let parts = line.iter().flat_map(|l| &l.parts).map(|p| match p {
                FramePart::Text(t) => match expand_uri_template(t, self.resolved)? {
                    t if t.contains(['\n', '\r']) => bail!("{key}: a parameter holds a line break"),
                    t => Ok(FramePart::Text(t)),
                },
                value => Ok(value.clone()),
            });
            parts.collect()
        };
        Ok(Frame { header: fill(&stage.frame.header, "header")?, trailer: fill(&stage.frame.trailer, "trailer")? })
    }

    pub(super) fn fixed_output(&self, how: &FixedOutput) -> Result<FixedWriteSpec> {
        let (mut layout, said) = match &how.layout {
            FixedTarget::Columns(l) => (l.clone(), None),
            FixedTarget::Format { format, .. } => {
                let (file, layout) = format.for_writing(self.flow_date()).map_err(anyhow::Error::msg)?;
                (layout.clone(), Some(&file.body))
            }
        };
        let (said_encoding, said_end, said_length) = match said {
            Some(FormatBody::Fixed { encoding, record_end, record_length, .. }) => (encoding.as_deref(), *record_end, *record_length),
            _ => (None, RecordEnd::Auto, None),
        };
        if let BlankNulls::Columns(names) = &how.blank_if_null {
            if let Some(n) = names.iter().find(|n| !layout.columns.iter().any(|c| c.name.eq_ignore_ascii_case(n))) {
                bail!("the layout has no column '{n}', which 'blank_if_null' mentions");
            }
        }
        for c in &mut layout.columns {
            let named = match &how.blank_if_null {
                BlankNulls::None => false,
                BlankNulls::All => true,
                BlankNulls::Columns(names) => names.iter().any(|n| c.name.eq_ignore_ascii_case(n)),
            };
            if named && c.null == NullRule::Never {
                c.null = NullRule::Blank;
            }
        }
        if said.is_some() && said_encoding.is_none() {
            // A wrong guess would only be noticed by whoever gets the file.
            bail!("the format file does not say which encoding to write; add encoding = \"cp037\" (EBCDIC), \"ascii\" or another one to it");
        }
        let encoding = how.encoding.as_deref().or(said_encoding).unwrap_or("ascii");
        let binary = layout.columns.iter().any(|c| c.kind.is_binary());
        let end = match (how.record_end, said_end) {
            (Some(e), _) => e,
            (None, RecordEnd::Newline) => FixedEnd::Newline,
            (None, RecordEnd::None) => FixedEnd::None,
            (None, RecordEnd::Length) => FixedEnd::Length,
            (None, RecordEnd::Auto) if binary || is_ebcdic(encoding) => FixedEnd::None,
            (None, RecordEnd::Auto) => FixedEnd::Newline,
        };
        Ok(FixedWriteSpec {
            layout,
            encoding: TextEncoding::parse(encoding)?,
            end,
            record_len: how.record_length.or(said_length),
        })
    }
}

/// Can these columns be written so? Returns a warning about the columns that are left out.
pub(super) fn check_fixed_output(id: &str, schema: &Schema, how: &FixedWriteSpec) -> Result<Vec<String>> {
    let (_, unused) = FixedWriter::new(schema, how.clone())?;
    let unused: Vec<_> = unused.into_iter().filter(|n| !n.starts_with("_source_")).collect();
    Ok(match unused.is_empty() {
        true => Vec::new(),
        false => vec![format!("{id}: not in the layout, so not written: {}", unused.join(", "))],
    })
}
