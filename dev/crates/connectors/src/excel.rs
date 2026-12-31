//! `format = "excel"`: reads .xlsx, .xlsm, .xlsb, .xls and .ods, writes .xlsx.

use std::borrow::Cow;
use std::fs::File;
use std::io::BufReader;
use std::path::{Path, PathBuf};

use anyhow::{anyhow, bail, Context, Result};
use calamine::{open_workbook_auto, Data, ExcelDateTime, Reader, SheetType, SheetVisible, Sheets};
use chrono::NaiveDate;
use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Date32Type, Float32Type, Float64Type, Schema, TimeUnit, TimestampMicrosecondType};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use ir::excel::{excel_column, excel_letters, plain_header, ExcelColumn, ExcelRange, ExcelSheets};
use ir::{ColumnSpec, FieldType};
use operators::{parse_value, ParsedCell, RejectRows, RowBuilder, RowSink, SourceCounts, SOURCE_BATCH_ROWS};
use rust_xlsxwriter::{DocProperties, ExcelDateTime as FileTime, Format, Workbook};

use crate::tree::plain_number;

pub struct ExcelSpec<'a> {
    pub sheets: &'a ExcelSheets,
    pub range: ExcelRange,
    pub has_header: bool,
    /// The names are in the first column and each further column is a row.
    pub header_left: bool,
    /// When several sheets are read, the last one is the name of the sheet.
    pub schema: &'a [ColumnSpec],
    pub columns: &'a [ExcelColumn],
    /// Append `_source_file` and `_source_row`.
    pub lineage: bool,
}

/// Read the files; also returns remarks for the person who runs the job.
pub fn stream_excel(paths: &[PathBuf], spec: &ExcelSpec, sink: &mut RowSink) -> Result<(SourceCounts, Vec<String>)> {
    let mut counts = SourceCounts::default();
    let mut notes = Vec::new();
    for path in paths {
        let label = path.file_name().and_then(|n| n.to_str()).unwrap_or("unknown");
        let mut rows = Rows {
            spec,
            range: if spec.header_left { spec.range.turned() } else { spec.range },
            sheet: None,
            label,
            place: label.to_string(),
            places: Vec::new(),
            builder: RowBuilder::new(spec.schema, spec.lineage.then_some(label)),
            reject: RejectRows::default(),
            counts: &mut counts,
            sink,
        };
        read_file(path, &mut rows, &mut notes).with_context(|| format!("cannot read '{}'", path.display()))?;
        rows.flush()?;
    }
    Ok((counts, notes))
}

/// A cell, and whether it is a formula whose result was never saved.
type Cell = (u32, Data, bool);

fn read_file(path: &Path, rows: &mut Rows, notes: &mut Vec<String>) -> Result<()> {
    let mut book = open_workbook_auto(path).map_err(|e| anyhow!("not an Excel file that can be opened: {e}"))?;
    let sheets = pick_sheets(&book, rows.spec.sheets)?;
    for sheet in sheets {
        if rows.spec.sheets.several() {
            rows.places.clear();
            rows.place = format!("{} [{sheet}]", rows.label);
            rows.sheet = Some(sheet.trim().to_string());
        }
        let read = read_sheet(&mut book, &sheet, rows, notes);
        if rows.spec.sheets.several() { read.with_context(|| format!("sheet '{sheet}'"))? } else { read? }
    }
    Ok(())
}

fn read_sheet(book: &mut Sheets<BufReader<File>>, sheet: &str, rows: &mut Rows, notes: &mut Vec<String>) -> Result<()> {
    let left = rows.spec.header_left;
    // Of a sheet that lies on its side, every row has a piece of each record, so it is read whole.
    let mut turned: std::collections::BTreeMap<u32, Vec<Cell>> = Default::default();
    let mut line: (u32, Vec<Cell>) = (0, Vec::new());
    match book {
        // Cell by cell, because a full sheet can be larger than memory.
        Sheets::Xlsx(book) => {
            let merged = book.merge_cells_by_sheet_name(sheet)?;
            let mut cells = book.worksheet_cells_reader(sheet)?;
            while let Some(c) = cells.next_cell_with_formula()? {
                let (row, column) = c.pos;
                let value = Data::from(c.value);
                let lost = c.formula.is_some() && value == Data::Empty;
                if left {
                    turned.entry(column).or_default().push((row, value, lost));
                    continue;
                }
                if row != line.0 {
                    if row < line.0 {
                        bail!("the rows of the sheet are not in order; open the file in Excel and save it again");
                    }
                    rows.row(line.0, &line.1)?;
                    line = (row, Vec::new());
                }
                line.1.push((column, value, lost));
            }
            rows.row(line.0, &line.1)?;
            rows.turned(std::mem::take(&mut turned))?;
            let across = |m: &calamine::Dimensions| if left { (m.start.0, m.end.0, m.end.1) } else { (m.start.1, m.end.1, m.end.0) };
            let inside: Vec<_> = merged
                .iter()
                .filter(|m| {
                    let (from, to, last) = across(m);
                    rows.places.iter().any(|(at, first)| from <= *at && *at <= to && last >= *first)
                })
                .filter(|m| rows.spec.range.last_row.is_none_or(|l| m.start.0 <= l) && rows.spec.range.last_column.is_none_or(|l| m.start.1 <= l))
                .collect();
            if let Some(m) = inside.first() {
                let at = |(r, c): (u32, u32)| format!("{}{}", excel_letters(c), r + 1);
                notes.push(format!(
                    "'{}' has {} merged areas in the columns that were read, such as {}:{}; only the first cell of each has \
                     a value, the others are NULL",
                    rows.place, inside.len(), at(m.start), at(m.end)
                ));
            }
        }
        book => {
            let formulas = book.worksheet_formula(sheet).ok();
            let range = book.worksheet_range(sheet).map_err(|e| anyhow!("{e}"))?;
            let (top, side) = range.start().unwrap_or_default();
            for (r, cells) in range.rows().enumerate() {
                let row = top + r as u32;
                line.1.clear();
                for (c, value) in cells.iter().enumerate() {
                    let at = (row, side + c as u32);
                    let formula = formulas.as_ref().and_then(|f| f.get_value(at)).is_some_and(|f| !f.is_empty());
                    let lost = formula && *value == Data::Empty;
                    match left {
                        true => turned.entry(at.1).or_default().push((at.0, value.clone(), lost)),
                        false => line.1.push((at.1, value.clone(), lost)),
                    }
                }
                rows.row(row, &line.1)?;
            }
            rows.turned(turned)?;
        }
    }
    if rows.places.is_empty() {
        // Old files have a blank Sheet2 and Sheet3 that nobody uses.
        if let ExcelSheets::Like(_) = rows.spec.sheets {
            notes.push(format!("'{}' has nothing in this range and was left out", rows.place));
            return Ok(());
        }
        bail!("ROWS_NOT_FOUND: the sheet '{sheet}' has nothing in this range");
    }
    Ok(())
}

/// The cells of a sheet as text, for a person or a draft; blank ones are left out.
pub struct SheetCells {
    pub name: String,
    /// The number of the row, and its cells with the number of their column.
    pub rows: Vec<(u32, Vec<(u32, String)>)>,
    /// Whether these are all the rows.
    pub whole: bool,
}

/// Cells looked at in one sheet; enough to see what a column holds.
const MOST_CELLS: usize = 400_000;

/// The start of each visible sheet, or of the named ones.
pub fn look_at_sheets(path: &Path, only: &[String]) -> Result<Vec<SheetCells>> {
    let mut book = open_workbook_auto(path).map_err(|e| anyhow!("not an Excel file that can be opened: {e}"))?;
    let wanted = if only.is_empty() { ExcelSheets::Like("*".to_string()) } else { ExcelSheets::List(only.to_vec()) };
    let mut out = Vec::new();
    for name in pick_sheets(&book, &wanted)? {
        let (mut rows, mut count, mut whole) = (Vec::<(u32, Vec<(u32, String)>)>::new(), 0, true);
        let mut add = |(row, column): (u32, u32), value: &Data| {
            let text = as_text(value).trim().to_string();
            if !text.is_empty() {
                if rows.last().is_none_or(|(r, _)| *r != row) {
                    // Only whole rows.
                    if count >= MOST_CELLS {
                        return false;
                    }
                    rows.push((row, Vec::new()));
                }
                count += 1;
                rows.last_mut().expect("just added").1.push((column, text));
            }
            true
        };
        match &mut book {
            Sheets::Xlsx(book) => {
                let mut cells = book.worksheet_cells_reader(&name)?;
                while let Some(c) = cells.next_cell()? {
                    if !add(c.get_position(), &Data::from(c.get_value().clone())) {
                        whole = false;
                        break;
                    }
                }
            }
            book => {
                let range = book.worksheet_range(&name).map_err(|e| anyhow!("{e}"))?;
                let (top, side) = range.start().unwrap_or_default();
                whole = range.used_cells().all(|(r, c, v)| add((top + r as u32, side + c as u32), v));
            }
        }
        out.push(SheetCells { name, rows, whole });
    }
    Ok(out)
}

fn pick_sheets(book: &Sheets<BufReader<File>>, wanted: &ExcelSheets) -> Result<Vec<String>> {
    let sheets: Vec<_> = book.sheets_metadata().iter().filter(|s| s.typ == SheetType::WorkSheet).collect();
    let list = |visible: bool| {
        let names = sheets.iter().filter(|s| !visible || s.visible == SheetVisible::Visible);
        names.map(|s| s.name.as_str()).collect::<Vec<_>>()
    };
    let named = |w: &String| match sheets.iter().find(|s| s.name.trim() == w.trim()) {
        Some(s) => Ok(s.name.clone()),
        None => bail!("there is no sheet '{w}'; the file has: {}", list(false).join(", ")),
    };
    match wanted {
        ExcelSheets::Named(w) => return Ok(vec![named(w)?]),
        ExcelSheets::List(all) => return all.iter().map(named).collect(),
        ExcelSheets::Like(pattern) => {
            let parts: Vec<String> = pattern.split('*').map(regex::escape).collect();
            let fits = regex::Regex::new(&format!("^{}$", parts.join(".*")))?;
            let found: Vec<String> = list(true).into_iter().filter(|n| fits.is_match(n.trim())).map(String::from).collect();
            if found.is_empty() {
                bail!("there is no sheet '{pattern}'; the file has: {}", list(false).join(", "));
            }
            return Ok(found);
        }
        ExcelSheets::Only => {}
    }
    match list(true)[..] {
        [one] => Ok(vec![one.to_string()]),
        ref several => bail!("say which sheet to read with 'sheet'; the file has: {}", several.join(", ")),
    }
}

struct Rows<'a, 's> {
    spec: &'a ExcelSpec<'a>,
    /// As the rows are read: turned when the names are at the left.
    range: ExcelRange,
    /// The sheet that is being read, when there are several.
    sheet: Option<String>,
    label: &'a str,
    /// The file, with the sheet when there are several.
    place: String,
    /// Where each column is, and the first row of data; found at the first row that is not blank.
    places: Vec<(u32, u32)>,
    builder: RowBuilder<'a>,
    reject: RejectRows,
    counts: &'a mut SourceCounts,
    sink: &'a mut RowSink<'s>,
}

impl Rows<'_, '_> {
    fn turned(&mut self, lines: std::collections::BTreeMap<u32, Vec<Cell>>) -> Result<()> {
        lines.iter().try_for_each(|(at, cells)| self.row(*at, cells))
    }

    /// What a person calls a line of cells, and a cell in it.
    fn line_name(&self, at: u32) -> String {
        if self.spec.header_left { format!("column {}", excel_letters(at)) } else { format!("row {}", at + 1) }
    }

    fn across_name(&self, at: u32) -> String {
        if self.spec.header_left { format!("row {}", at + 1) } else { format!("column {}", excel_letters(at)) }
    }

    fn cell_name(&self, at: u32) -> String {
        if self.spec.header_left { (at + 1).to_string() } else { excel_letters(at) }
    }

    fn row(&mut self, row: u32, cells: &[Cell]) -> Result<()> {
        let range = self.range;
        if row < range.first.0 || range.last_row.is_some_and(|l| row > l) {
            return Ok(());
        }
        let inside = |c: &&Cell| c.0 >= range.first.1 && range.last_column.is_none_or(|l| c.0 <= l);
        let cells: Vec<&Cell> = cells.iter().filter(inside).collect();
        // Cells that only have a colour or border count as blank.
        if cells.iter().all(|(_, v, lost)| !lost && matches!(v, Data::Empty)) {
            return Ok(());
        }
        if self.places.is_empty() {
            self.find_columns(row, &cells)?;
            if self.spec.has_header {
                return Ok(());
            }
        }
        self.counts.raw_rows += 1;
        let mut out = Vec::with_capacity(self.places.len());
        for ((at, _), (spec, column)) in self.places.iter().zip(self.spec.schema.iter().zip(self.spec.columns)) {
            let cell = cells.binary_search_by_key(at, |c| c.0).ok().map(|i| cells[i]);
            let value = match cell {
                None => parse_value(None, spec, None),
                Some((_, _, true)) => Err(format!("FORMULA_WITHOUT_RESULT:{}; open the file in Excel and save it", spec.name)),
                Some((_, v, _)) => cell_value(v, spec, column),
            };
            match value {
                Ok(v) => out.push(v),
                Err(why) => {
                    let raw: Vec<_> = cells.iter().map(|(c, v, _)| format!("{}={}", self.cell_name(*c), as_text(v))).collect();
                    let why = if self.spec.header_left { format!("{why} ({})", self.line_name(row)) } else { why };
                    self.reject.push(&self.place, i64::from(row) + 1, raw.join(" | "), why);
                    self.counts.reject_rows += 1;
                    return self.flush_when_full();
                }
            }
        }
        if let Some(sheet) = &self.sheet {
            out.push(ParsedCell::String(Some(sheet.clone())));
        }
        self.builder.push(out, i64::from(row) + 1);
        self.counts.valid_rows += 1;
        self.flush_when_full()
    }

    fn find_columns(&mut self, row: u32, cells: &[&Cell]) -> Result<()> {
        let data = row + u32::from(self.spec.has_header);
        let headers: Vec<(u32, String)> = cells.iter().map(|(c, v, _)| (*c, plain_header(&as_text(v)))).collect();
        let wanted = self.spec.schema.iter().zip(self.spec.columns).enumerate();
        for (i, (spec, column)) in wanted {
            let at = match (&column.at, self.spec.has_header) {
                (at, true) => {
                    let name = at.as_deref().unwrap_or(&spec.name);
                    let mut found = headers.iter().filter(|(_, h)| h == name);
                    let shown = || headers.iter().map(|(_, h)| h.as_str()).filter(|h| !h.is_empty()).collect::<Vec<_>>().join(", ");
                    match (found.next(), found.next()) {
                        (Some((c, _)), None) => *c,
                        (Some((a, _)), Some((b, _))) => bail!(
                            "the header '{name}' is in both {} and {}; narrow 'range', or use has_header = false \
                             and column letters",
                            self.across_name(*a),
                            self.across_name(*b)
                        ),
                        _ => bail!("{} has no header '{name}'; it has: {}", self.line_name(row), shown()),
                    }
                }
                (Some(letters), false) => excel_column(letters).context("not a column letter")?,
                (None, false) => self.range.first.1 + i as u32,
            };
            if at < self.range.first.1 || self.range.last_column.is_some_and(|l| at > l) {
                bail!("column '{}' is in {}, outside 'range'", spec.name, excel_letters(at));
            }
            self.places.push((at, data));
        }
        Ok(())
    }

    fn flush_when_full(&mut self) -> Result<()> {
        if self.builder.len() + self.reject.len() >= SOURCE_BATCH_ROWS {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        (self.sink)(self.builder.take_batch()?, self.reject.take_batch()?)
    }
}

fn cell_value(cell: &Data, spec: &ColumnSpec, column: &ExcelColumn) -> Result<ParsedCell, String> {
    let wrong = |what: &str| Err(format!("{what}:{}", spec.name));
    let pattern = column.pattern.as_ref();
    match (cell, &spec.field_type) {
        (Data::Empty, _) => parse_value(None, spec, None),
        (Data::Error(e), _) => Err(format!("EXCEL_ERROR {e}:{}", spec.name)),
        (_, FieldType::String) => parse_value(Some(&as_text(cell)), spec, None),
        (Data::String(s) | Data::DateTimeIso(s), _) if s.trim().is_empty() => parse_value(None, spec, None),
        (Data::Bool(b), FieldType::Boolean) => Ok(ParsedCell::Boolean(Some(*b))),
        (Data::Bool(_), _) => wrong("TRUE_OR_FALSE_NOT_EXPECTED"),
        (Data::DateTime(t), FieldType::Date | FieldType::Timestamp) => {
            if t.is_duration() || t.as_f64() < 1.0 {
                return wrong("TIME_WITHOUT_DATE");
            }
            let (y, m, d, h, min, s, ms) = t.to_ymd_hms_milli();
            let at = NaiveDate::from_ymd_opt(y.into(), m.into(), d.into())
                .and_then(|d| d.and_hms_milli_opt(h.into(), min.into(), s.into(), ms.into()));
            let Some(at) = at else { return wrong("INVALID_DATE") };
            match spec.field_type {
                FieldType::Timestamp => Ok(ParsedCell::Timestamp(Some(at.and_utc().timestamp_micros()))),
                _ if (h, min, s, ms) != (0, 0, 0, 0) => wrong("DATE_HAS_A_TIME"),
                _ => Ok(ParsedCell::Date(Some((at.date() - NaiveDate::default()).num_days() as i32))),
            }
        }
        (Data::DateTime(_) | Data::DurationIso(_), _) => wrong("DATE_NOT_EXPECTED"),
        // 20261231 is a date only when the column says how to read it.
        (Data::Float(_) | Data::Int(_), FieldType::Date | FieldType::Timestamp) if pattern.is_none() => wrong("NUMBER_IS_NOT_A_DATE"),
        (Data::DateTimeIso(s), FieldType::Date) => match s.split_once('T') {
            Some((d, t)) if t.chars().all(|c| "0:.Z".contains(c)) => parse_value(Some(d), spec, None),
            _ => parse_value(Some(s), spec, None),
        },
        (Data::DateTimeIso(s), FieldType::Timestamp) if !s.contains('T') => parse_value(Some(&format!("{s}T00:00:00")), spec, None),
        (Data::DateTimeIso(s), _) => parse_value(Some(s), spec, None),
        // As the file has it, which may be more digits than the cell shows.
        (Data::Float(f), FieldType::Double) => Ok(ParsedCell::Double(Some(f + 0.0))),
        (_, FieldType::Boolean) => match as_text(cell).trim() {
            "1" => Ok(ParsedCell::Boolean(Some(true))),
            "0" => Ok(ParsedCell::Boolean(Some(false))),
            t => parse_value(Some(t), spec, None),
        },
        _ => parse_value(Some(&as_text(cell)), spec, pattern),
    }
}

/// What a person sees in the cell, without its number format.
fn as_text(cell: &Data) -> Cow<'_, str> {
    match cell {
        Data::Empty => "".into(),
        Data::String(s) | Data::DateTimeIso(s) | Data::DurationIso(s) => s.into(),
        Data::Int(n) => n.to_string().into(),
        Data::Float(f) => number_text(*f).into(),
        Data::Bool(b) => b.to_string().into(),
        Data::Error(e) => e.to_string().into(),
        Data::DateTime(t) => time_text(t).into(),
    }
}

/// Excel keeps 15 digits. The file has 0.30000000000000004 for a cell that shows 0.3.
fn number_text(f: f64) -> String {
    match plain_number(&format!("{f:.14e}")).as_ref() {
        "-0" => "0".to_string(),
        t => t.to_string(),
    }
}

fn time_text(t: &ExcelDateTime) -> String {
    if t.is_duration() {
        let s = (t.as_f64() * 86_400.0).round() as i64;
        let (sign, s) = (if s < 0 { "-" } else { "" }, s.abs());
        return format!("{sign}{:02}:{:02}:{:02}", s / 3600, s / 60 % 60, s % 60);
    }
    let (y, m, d, h, min, s, ms) = t.to_ymd_hms_milli();
    let clock = if ms == 0 { format!("{h:02}:{min:02}:{s:02}") } else { format!("{h:02}:{min:02}:{s:02}.{ms:03}") };
    match (t.as_f64() < 1.0, (h, min, s, ms) == (0, 0, 0, 0)) {
        (true, _) => clock,
        (_, true) => format!("{y:04}-{m:02}-{d:02}"),
        _ => format!("{y:04}-{m:02}-{d:02} {clock}"),
    }
}

// --- Writing ------------------------------------------------------------------------------------

const MAX_ROWS: u64 = 1_048_576;
const MAX_COLUMNS: usize = 16_384;
const MAX_TEXT: usize = 32_767;

/// Writes a sheet after the other, row by row. A value that Excel cannot hold exactly is an error.
pub struct ExcelWriter {
    book: Workbook,
    /// Of the sheet that is being written.
    at: usize,
    formats: Vec<Option<Format>>,
    next: u64,
    count: u64,
}

impl ExcelWriter {
    pub fn new(schema: &Schema, sheet: Option<&str>, has_header: bool) -> Result<Self> {
        let mut book = Workbook::new();
        // The same rows must give the same file.
        book.set_properties(&DocProperties::new().set_creation_datetime(&FileTime::from_ymd(2000, 1, 1)?));
        let mut w = Self { book, at: 0, formats: Vec::new(), next: 0, count: 0 };
        w.start(schema, sheet.unwrap_or("Sheet1"), has_header)?;
        Ok(w)
    }

    /// What is written from now on goes to a new sheet.
    pub fn next_sheet(&mut self, schema: &Schema, name: &str, has_header: bool) -> Result<()> {
        self.at += 1;
        self.start(schema, name, has_header)
    }

    fn start(&mut self, schema: &Schema, name: &str, has_header: bool) -> Result<()> {
        if schema.fields().len() > MAX_COLUMNS {
            bail!("a sheet holds at most {MAX_COLUMNS} columns");
        }
        let page = self.book.add_worksheet_with_constant_memory()?;
        page.set_name(name)?;
        let mut formats = Vec::new();
        for (c, f) in schema.fields().iter().enumerate() {
            let look = match f.data_type() {
                DataType::Date32 | DataType::Date64 => Some(("yyyy-mm-dd".to_string(), 12)),
                DataType::Timestamp(..) => Some(("yyyy-mm-dd hh:mm:ss".to_string(), 20)),
                DataType::Decimal128(_, s) | DataType::Decimal256(_, s) if *s > 0 => {
                    Some((format!("0.{}", "0".repeat(*s as usize)), 14))
                }
                _ => None,
            };
            if let Some((_, width)) = &look {
                page.set_column_width(c as u16, *width)?;
            }
            formats.push(look.map(|(l, _)| Format::new().set_num_format(l)));
        }
        if has_header {
            page.set_freeze_panes(1, 0)?;
            let bold = Format::new().set_bold();
            for (c, f) in schema.fields().iter().enumerate() {
                page.write_string_with_format(0, c as u16, f.name(), &bold)?;
            }
        }
        (self.formats, self.next, self.count) = (formats, u64::from(has_header), 0);
        Ok(())
    }

    /// Rows in this sheet so far.
    pub fn count(&self) -> u64 {
        self.count
    }

    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        if self.next + batch.num_rows() as u64 > MAX_ROWS {
            bail!("EXCEL_CANNOT_HOLD: a sheet holds at most {MAX_ROWS} rows, header included; write CSV or Parquet, or split the rows");
        }
        let options = FormatOptions::default();
        let schema = batch.schema();
        let texts = batch.columns().iter().map(|c| ArrayFormatter::try_new(c.as_ref(), &options));
        let texts = texts.collect::<Result<Vec<_>, _>>()?;
        let page = self.book.worksheet_from_index(self.at)?;
        // Rows can only be written from top to bottom.
        for r in 0..batch.num_rows() {
            let row = (self.next + r as u64) as u32;
            for (c, values) in batch.columns().iter().enumerate() {
                if values.is_null(r) {
                    continue;
                }
                let fail = |why: String| anyhow!("EXCEL_CANNOT_HOLD: row {}, column '{}': {why}", self.count + r as u64 + 1, schema.field(c).name());
                let at = c as u16;
                let number = match values.data_type() {
                    DataType::Boolean => {
                        page.write_boolean(row, at, values.as_boolean().value(r))?;
                        continue;
                    }
                    DataType::Float32 => finite(values.as_primitive::<Float32Type>().value(r).into()).map_err(fail)?,
                    DataType::Float64 => finite(values.as_primitive::<Float64Type>().value(r)).map_err(fail)?,
                    DataType::Date32 => serial(i64::from(values.as_primitive::<Date32Type>().value(r)) * DAY).map_err(fail)?,
                    DataType::Timestamp(TimeUnit::Microsecond, None) => {
                        serial(values.as_primitive::<TimestampMicrosecondType>().value(r)).map_err(fail)?
                    }
                    t if t.is_numeric() => {
                        let text = texts[c].value(r).try_to_string()?;
                        exact(&text).map_err(fail)?
                    }
                    _ => {
                        let text = texts[c].value(r).try_to_string()?;
                        if text.encode_utf16().count() > MAX_TEXT {
                            return Err(fail(format!("the text is longer than the {MAX_TEXT} characters a cell holds")));
                        }
                        page.write_string(row, at, text)?;
                        continue;
                    }
                };
                match &self.formats[c] {
                    Some(f) => page.write_number_with_format(row, at, number, f)?,
                    None => page.write_number(row, at, number)?,
                };
            }
        }
        self.next += batch.num_rows() as u64;
        self.count += batch.num_rows() as u64;
        Ok(())
    }

    pub fn save(mut self, path: &Path) -> Result<()> {
        self.book.save(path)?;
        Ok(())
    }
}

/// A sheet of plain text: name, headings with the width of their column, and rows.
pub struct TextSheet {
    pub name: &'static str,
    pub columns: Vec<(&'static str, f64)>,
    pub rows: Vec<Vec<String>>,
}

/// Write a workbook for people to read, with filters on each sheet.
pub fn write_text_book(path: &Path, sheets: &[TextSheet]) -> Result<()> {
    let mut book = Workbook::new();
    book.set_properties(&DocProperties::new().set_creation_datetime(&FileTime::from_ymd(2000, 1, 1)?));
    let bold = Format::new().set_bold();
    let wrap = Format::new().set_text_wrap().set_align(rust_xlsxwriter::FormatAlign::Top);
    for s in sheets {
        if s.rows.len() as u64 >= MAX_ROWS {
            bail!("sheet '{}' would have more than the {MAX_ROWS} rows that Excel holds", s.name);
        }
        let page = book.add_worksheet();
        page.set_name(s.name)?.set_freeze_panes(1, 0)?;
        for (c, (title, width)) in s.columns.iter().enumerate() {
            page.set_column_width(c as u16, *width)?;
            page.write_string_with_format(0, c as u16, *title, &bold)?;
        }
        for (r, row) in s.rows.iter().enumerate() {
            for (c, text) in row.iter().enumerate().filter(|(_, t)| !t.is_empty()) {
                // A cell holds so much and no more.
                let text: String = if text.encode_utf16().count() > MAX_TEXT { text.chars().take(MAX_TEXT / 2).chain(" …".chars()).collect() } else { text.clone() };
                page.write_string_with_format(r as u32 + 1, c as u16, text, &wrap)?;
            }
        }
        if !s.columns.is_empty() {
            page.autofilter(0, 0, s.rows.len() as u32, s.columns.len() as u16 - 1)?;
        }
    }
    book.save(path)?;
    Ok(())
}

/// Microseconds in a day.
const DAY: i64 = 86_400_000_000;

fn finite(f: f64) -> Result<f64, String> {
    if f.is_finite() { Ok(f) } else { Err(format!("Excel has no number {f}")) }
}

fn exact(text: &str) -> Result<f64, String> {
    let digits = text.trim_start_matches('-').replace('.', "");
    if digits.trim_matches('0').len() > 15 {
        return Err(format!("{text} has more than the 15 digits Excel keeps; round the column, or turn it into text, first"));
    }
    text.parse().map_err(|_| format!("'{text}' is not a number"))
}

/// Days since the start of Excel's calendar.
fn serial(micros: i64) -> Result<f64, String> {
    let days = micros.div_euclid(DAY) + 25_569;
    let shown = || chrono::DateTime::from_timestamp_micros(micros).map_or_else(|| "this date".to_string(), |t| t.naive_utc().to_string());
    // Before March 1900 Excel counts a day that never was; after 9999 it shows nothing.
    if !(61..=2_958_465).contains(&days) {
        return Err(format!("{} is outside the dates of Excel (1900-03-01 to 9999-12-31)", shown()));
    }
    if micros % 1000 != 0 {
        return Err(format!("{} is more precise than the milliseconds Excel keeps", shown()));
    }
    Ok(days as f64 + micros.rem_euclid(DAY) as f64 / DAY as f64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_look_as_in_excel() {
        for (f, t) in [(0.1 + 0.2, "0.3"), (1234.5, "1234.5"), (-0.0, "0"), (1e20, "100000000000000000000"), (1.005e-3, "0.001005"), (20261231.0, "20261231")] {
            assert_eq!(number_text(f), t);
        }
    }

    #[test]
    fn only_exact_values_are_written() {
        assert_eq!(exact("-123456789012.345"), Ok(-123456789012.345));
        assert_eq!(exact("1000000000000000000"), Ok(1e18));
        assert!(exact("1234567890123456").is_err());
        assert_eq!(serial(0), Ok(25_569.0));
        assert!(serial(1).is_err() && serial(-25_600 * DAY).is_err());
    }
}
