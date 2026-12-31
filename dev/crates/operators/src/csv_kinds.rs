//! CSV files with several kinds of lines: a field of each line says which columns the line has, as
//! in `H,20261226` / `D,A001,12.50` / `T,1,12.50`.
//!
//! Such files are small or rare, so one thread reads them line by line.

use std::collections::VecDeque;
use std::io::Read;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use ir::dates::DatePattern;
use ir::format::Quote;
use ir::{ColumnSpec, FieldType};

use crate::source_reject::{
    is_null, parse_value, BatchStep, CsvFormat, ParsedCell, RejectRows, RowBuilder, SourceCounts, SOURCE_BATCH_ROWS,
};
use crate::text_file::BadText;
use datafusion::arrow::array::RecordBatch;

/// One kind of line.
#[derive(Debug, Clone, Default)]
pub struct CsvKind {
    pub name: String,
    pub when: Vec<String>,
    /// All columns by their place, as text. Without columns the lines are recognised and skipped.
    pub columns: Vec<ColumnSpec>,
    /// Added behind the columns.
    pub carry: Vec<CsvCarry>,
    /// This kind is a trailer with totals.
    pub checks: Vec<CsvCheck>,
}

/// A column that another kind of line gives.
#[derive(Debug, Clone)]
pub struct CsvCarry {
    pub kind: usize,
    pub column: usize,
    pub spec: ColumnSpec,
    pub pattern: Option<DatePattern>,
}

/// The number in `column` of a trailer is the count of the lines before it, or the sum of a column.
#[derive(Debug, Clone)]
pub struct CsvCheck {
    pub column: usize,
    /// `None`: all lines.
    pub kind: Option<usize>,
    pub sum: Option<usize>,
}

pub struct CsvKindsSpec<'a> {
    pub kinds: Vec<CsvKind>,
    /// The place of the field that tells the kinds apart, from 0.
    pub kind_at: usize,
    pub format: CsvFormat<'a>,
    pub step: Option<&'a dyn BatchStep>,
}

impl CsvKindsSpec<'_> {
    /// Whether the lines of a kind come after those that use a column of theirs. The kinds are
    /// listed in the order of the file.
    fn follows(&self, kind: usize) -> bool {
        self.kinds[..kind].iter().any(|k| k.carry.iter().any(|c| c.kind == kind))
    }

    fn kind_of(&self, line: &csv::StringRecord) -> Result<usize, String> {
        let found = line.get(self.kind_at).unwrap_or("").trim();
        let kind = self.kinds.iter().position(|k| k.when.iter().any(|w| w == found));
        kind.ok_or_else(|| format!("UNKNOWN_RECORD_TYPE: '{found}'"))
    }

    fn lines(&self, path: &Path) -> Result<csv::Reader<Box<dyn Read + Send>>> {
        let mut file = self.format.open(path, BadText::Mark)?;
        skip_lines(&mut file, self.format.skip_lines).with_context(|| format!("failed to read CSV '{}'", path.display()))?;
        let mut b = csv::ReaderBuilder::new();
        b.has_headers(false).flexible(true).delimiter(self.format.delimiter.unwrap_or(b','));
        match self.format.quote {
            Quote::Double => {}
            Quote::Single => {
                b.quote(b'\'');
            }
            Quote::None => {
                b.quoting(false);
            }
        }
        Ok(b.from_reader(file))
    }

    /// The columns of a kind, or why the line has others. Empty fields may follow.
    fn fit(&self, kind: usize, line: &csv::StringRecord) -> Result<(), String> {
        let wanted = self.kinds[kind].columns.len();
        if wanted == 0 {
            return Ok(());
        }
        if line.len() < wanted || line.iter().skip(wanted).any(|f| !f.trim().is_empty()) {
            return Err(format!("COLUMN_COUNT_MISMATCH: '{}' has {wanted} columns, got {}", self.kinds[kind].name, line.len()));
        }
        Ok(())
    }
}

/// Leave out the first lines, byte by byte, so that no more is taken.
fn skip_lines(file: &mut Box<dyn Read + Send>, lines: usize) -> std::io::Result<()> {
    let mut byte = [0];
    for _ in 0..lines {
        while file.read(&mut byte)? == 1 && byte[0] != b'\n' {}
    }
    Ok(())
}

/// Receives the rows of one kind of line (by its index), or rejected rows for `None`.
pub type CsvKindsSink<'a> = dyn FnMut(Option<usize>, RecordBatch) -> Result<()> + 'a;

/// Read the files. What a line carries comes from the last line of the other kind before it, or
/// from the next one if that kind is listed after its own.
pub fn stream_csv_kinds(paths: &[PathBuf], spec: &CsvKindsSpec, sink: &mut CsvKindsSink) -> Result<SourceCounts> {
    let mut counts = SourceCounts::default();
    for path in paths {
        read_one(path, spec, &mut counts, sink)?;
    }
    Ok(counts)
}

fn read_one(path: &Path, spec: &CsvKindsSpec, counts: &mut SourceCounts, sink: &mut CsvKindsSink) -> Result<()> {
    let label = path.file_name().and_then(|n| n.to_str()).unwrap_or("unknown.csv");
    let failed = || format!("failed to read CSV '{}'", path.display());
    let schemas: Vec<Vec<ColumnSpec>> =
        spec.kinds.iter().map(|k| k.columns.iter().chain(k.carry.iter().map(|c| &c.spec)).cloned().collect()).collect();
    let carried = |kind: usize| spec.kinds.iter().any(|k| k.carry.iter().any(|c| c.kind == kind));
    let follows: Vec<bool> = (0..spec.kinds.len()).map(|k| spec.follows(k)).collect();
    // The lines that are looked ahead to.
    let mut ahead: Vec<VecDeque<csv::StringRecord>> = vec![VecDeque::new(); spec.kinds.len()];
    if follows.contains(&true) {
        for line in spec.lines(path)?.records() {
            let line = line.with_context(failed)?;
            if let Ok(k) = spec.kind_of(&line).and_then(|k| spec.fit(k, &line).map(|()| k)) {
                if follows[k] {
                    ahead[k].push_back(line);
                }
            }
        }
    }
    let mut current: Vec<Option<csv::StringRecord>> = ahead.iter().map(|a| a.front().cloned()).collect();

    let mut totals: Vec<Vec<Total>> = spec.kinds.iter().map(|k| vec![Total::default(); k.checks.len()]).collect();
    let mut trailers = vec![0u64; spec.kinds.len()];
    let mut rows: Vec<RowBuilder> = schemas.iter().map(|s| RowBuilder::new(s, None)).collect();
    let mut kept: Vec<Vec<(i64, String)>> = vec![Vec::new(); spec.kinds.len()];
    let mut rejects = RejectRows::default();
    let mut held = 0;
    let delimiter = char::from(spec.format.delimiter.unwrap_or(b',')).to_string();
    let joined = |line: &csv::StringRecord| line.iter().collect::<Vec<_>>().join(&delimiter);

    let mut lines = spec.lines(path)?;
    let mut line = csv::StringRecord::new();
    let mut row = 0;
    // A total that does not agree. The rows before it are given first: bad ones explain it better.
    let mut wrong = None;
    loop {
        let more = lines.read_record(&mut line).with_context(failed)?;
        if more {
            row += 1;
            held += 1;
            let kind = spec.kind_of(&line).and_then(|k| spec.fit(k, &line).map(|()| k));
            let kind = kind.and_then(|k| match line.iter().any(|f| f.contains('\u{fffd}')) {
                true => Err("INVALID_TEXT: a column is not valid text in the encoding of the file".to_string()),
                false => Ok(k),
            });
            if let Ok(k) = kind {
                let own = &spec.kinds[k];
                if follows[k] {
                    ahead[k].pop_front();
                    current[k] = ahead[k].front().cloned();
                } else if carried(k) {
                    current[k] = Some(line.clone());
                }
                for (i, c) in own.checks.iter().enumerate() {
                    let t = &mut totals[k][i];
                    if let Err(e) = t.compare(spec, k, c, &line) {
                        wrong = wrong.or(Some(e.context(format!("{label} line {}", row + spec.format.skip_lines as i64))));
                    }
                    *t = Total::default();
                }
                trailers[k] += 1;
                if !own.columns.is_empty() {
                    let text = |f: &str| ParsedCell::String(Some(f.trim()).filter(|t| !is_null(t)).map(String::from));
                    let mut cells: Vec<ParsedCell> = line.iter().take(own.columns.len()).map(text).collect();
                    let without = own.carry.iter().find(|c| current[c.kind].is_none());
                    for c in &own.carry {
                        let from = current[c.kind].as_ref().and_then(|l| l.get(c.column)).map(str::trim).filter(|t| !is_null(t));
                        let missing = || parse_value(None, &c.spec, None);
                        // A value that cannot be read is told about where it stands.
                        cells.push(parse_value(from, &c.spec, c.pattern.as_ref()).or_else(|_| missing()).map_err(anyhow::Error::msg)?);
                    }
                    if let Some(c) = without {
                        let place = if follows[c.kind] { "comes after" } else { "comes before" };
                        rejects.push(label, row, joined(&line), format!("NO_HEADER: no '{}' line {place} it", spec.kinds[c.kind].name));
                    } else {
                        rows[k].push(cells, row);
                        kept[k].push((row, joined(&line)));
                    }
                }
            }
            for (own, all) in spec.kinds.iter().zip(&mut totals) {
                for (c, t) in own.checks.iter().zip(all) {
                    if c.kind.is_none() || c.kind.map(Ok) == Some(kind.clone()) {
                        t.add(c.sum.map(|s| line.get(s).unwrap_or("")));
                    }
                }
            }
            if let Err(why) = kind {
                rejects.push(label, row, joined(&line), why);
            }
        }
        if held >= SOURCE_BATCH_ROWS || !more || wrong.is_some() {
            for (k, b) in rows.iter_mut().enumerate().filter(|(k, _)| !spec.kinds[*k].columns.is_empty()) {
                let kept = std::mem::take(&mut kept[k]);
                let mut batch = b.take_batch()?;
                if let Some(step) = spec.step {
                    batch = rejects.after(step, (k, batch), label, |i| kept[i].0, |i| kept[i].1.clone())?;
                }
                counts.valid_rows += batch.num_rows() as u64;
                sink(Some(k), batch)?;
            }
            counts.reject_rows += rejects.len() as u64;
            sink(None, rejects.take_batch()?)?;
            held = 0;
        }
        if let Some(e) = wrong {
            return Err(e);
        }
        if !more {
            break;
        }
    }
    counts.raw_rows += row as u64;
    for (k, own) in spec.kinds.iter().enumerate().filter(|(_, k)| !k.checks.is_empty()) {
        if trailers[k] == 0 {
            bail!("TRAILER_MISSING: {label} has no '{}' line; the file may be incomplete", own.name);
        }
        if let Some(t) = own.checks.iter().zip(&totals[k]).find(|(c, t)| c.kind.is_some() && t.seen > 0).map(|(_, t)| t) {
            bail!("TRAILER_MISSING: {label} has {} lines after the last '{}'", t.seen, own.name);
        }
    }
    Ok(())
}

/// What has been counted and added up since the last trailer.
#[derive(Debug, Clone, Default)]
struct Total {
    seen: u64,
    sum: Amount,
    /// Lines whose amount could not be read.
    lost: u64,
}

/// A number with its count of decimals.
#[derive(Debug, Clone, Copy, Default)]
struct Amount(i128, u32);

impl Amount {
    fn parse(text: &str) -> Option<Self> {
        let t: String = text.trim().chars().filter(|c| *c != ',').collect();
        let (minus, digits) = match t.strip_prefix('-').or_else(|| t.strip_suffix('-')) {
            Some(d) => (true, d),
            None => (false, t.strip_prefix('+').unwrap_or(&t)),
        };
        let (whole, part) = digits.split_once('.').unwrap_or((digits, ""));
        let all = format!("{whole}{part}");
        if all.is_empty() || !all.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let n: i128 = all.parse().ok()?;
        Some(Self(if minus { -n } else { n }, part.len() as u32))
    }

    fn with(self, decimals: u32) -> Option<i128> {
        self.0.checked_mul(10i128.checked_pow(decimals.checked_sub(self.1)?)?)
    }

    fn plus(self, other: Self) -> Option<Self> {
        let d = self.1.max(other.1);
        Some(Self(self.with(d)?.checked_add(other.with(d)?)?, d))
    }

    fn is(self, other: Self) -> bool {
        let d = self.1.max(other.1);
        self.with(d).is_some() && self.with(d) == other.with(d)
    }
}

impl std::fmt::Display for Amount {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let d = self.1 as usize;
        let digits = format!("{:0width$}", self.0.unsigned_abs(), width = d + 1);
        let (whole, part) = digits.split_at(digits.len() - d);
        write!(f, "{}{whole}{}{part}", if self.0 < 0 { "-" } else { "" }, if d > 0 { "." } else { "" })
    }
}

impl Total {
    fn add(&mut self, amount: Option<&str>) {
        self.seen += 1;
        let Some(text) = amount.map(str::trim).filter(|t| !is_null(t)) else { return };
        match Amount::parse(text).and_then(|a| self.sum.plus(a)) {
            Some(sum) => self.sum = sum,
            None => self.lost += 1,
        }
    }

    fn compare(&self, spec: &CsvKindsSpec, trailer: usize, c: &CsvCheck, line: &csv::StringRecord) -> Result<()> {
        let own = &spec.kinds[trailer];
        let plain = |n: &str| n.rsplit('.').next().unwrap_or(n).to_string();
        let name = format!("{}.{}", own.name, plain(&own.columns[c.column].name));
        let said = line.get(c.column).unwrap_or("").trim();
        let declared = Amount::parse(said).with_context(|| format!("TRAILER_UNREADABLE: {name} should be a number, but is '{said}'"))?;
        let of = c.kind.map(|k| &spec.kinds[k]);
        let (code, what, actual) = match (of, c.sum) {
            (Some(k), Some(s)) => ("TRAILER_TOTAL_MISMATCH", format!("sum({}.{})", k.name, plain(&k.columns[s].name)), self.sum),
            _ => ("TRAILER_COUNT_MISMATCH", format!("count({})", of.map_or("*", |k| &k.name)), Amount(self.seen as i128, 0)),
        };
        if declared.is(actual) {
            return Ok(());
        }
        let lost = if self.lost > 0 && c.sum.is_some() { format!(" ({} lines could not be read and are missing from it)", self.lost) } else { String::new() };
        bail!("{code}: {name} says {declared}, but {what} is {actual}{lost}")
    }
}

/// The type of the columns of a kind: text, which a [`BatchStep`] converts.
pub fn text_column(name: String) -> ColumnSpec {
    ColumnSpec { name, field_type: FieldType::String, nullable: true, pii: false }
}
