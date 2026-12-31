//! A draft of a format file from one CSV file.

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::io::{BufReader, Read};
use std::path::Path;

use anyhow::{bail, Context, Result};
use chrono::NaiveDate;
use encoding_rs::Encoding;
use ir::dates::DatePattern;
use operators::text_file::{open_file, BadText, Utf8Reader};

use crate::format_draft::{toml_text, Draft, DraftColumn, DraftRecord};

/// Rows looked at; enough to see what a column holds.
const MOST_ROWS: usize = 200_000;
/// Rows that are shown.
const SHOWN_ROWS: usize = 8;
/// Text that is not in one of these is too rare to guess at.
const ENCODINGS: [&str; 3] = ["big5", "gb18030", "shift_jis"];

pub fn from_csv(path: &Path, title: &str) -> Result<Draft> {
    let file = path.file_name().unwrap_or_default().to_string_lossy().into_owned();
    let mut d = Draft { title: title.to_string(), source: format!("From: sample `{file}`"), ..Draft::default() };
    d.settings.push(format!("name = {}", toml_text(&name_pattern(&file, &mut d.remarks))));

    let mut start = Vec::new();
    open_file(path, None).with_context(|| format!("cannot read '{}'", path.display()))?.take(1 << 24).read_to_end(&mut start)?;
    if start.iter().take(4096).any(|b| *b == 0) {
        bail!("'{file}' is not a text file; for a mainframe file, give its copybook, or write the format file from its document");
    }
    let encoding = encoding(&start, &mut d)?;
    let text = encoding.map_or_else(|| String::from_utf8_lossy(&start), |e| e.decode_without_bom_handling(&start).0);
    let Some(delimiter) = delimiter(&text) else {
        bail!("'{file}' has no lines with the same number of fields; if it is a fixed-width file, give its copybook, or write the format file from its document");
    };
    if delimiter != b',' {
        d.settings.push(format!("delimiter = {}", toml_text(&char::from(delimiter).to_string())));
    }

    let input = open_file(path, None)?;
    let input: Box<dyn Read> = match encoding {
        Some(e) => Box::new(Utf8Reader::new(input, e, BadText::Mark)),
        None => Box::new(input),
    };
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(false)
        .flexible(true)
        .delimiter(delimiter)
        .from_reader(BufReader::with_capacity(1 << 20, input));
    let mut record = csv::ByteRecord::new();
    if !reader.read_byte_record(&mut record)? {
        bail!("'{file}' is empty");
    }
    let texts = |r: &csv::ByteRecord| r.iter().map(|f| String::from_utf8_lossy(f).trim_start_matches('\u{feff}').trim().to_string()).collect::<Vec<_>>();
    let first = texts(&record);
    let has_header = is_header(&first);
    if !has_header {
        d.settings.push("has_header = false".to_string());
    }
    let mut table = Table::new(first, has_header);
    while table.rows < MOST_ROWS && reader.read_byte_record(&mut record)? {
        table.add(record.len(), record.iter().map(String::from_utf8_lossy));
    }
    d.sample = std::mem::take(&mut table.sample);
    let columns = table.columns(&mut d);
    d.records.push(DraftRecord { columns, ..DraftRecord::default() });
    Ok(d)
}

/// Rows of a sample, and what is known of them so far.
pub(crate) struct Table {
    first: Vec<String>,
    has_header: bool,
    seen: Vec<Seen>,
    pub(crate) rows: usize,
    uneven: usize,
    /// The first rows, for a person to look at.
    pub(crate) sample: Vec<Vec<String>>,
}

impl Table {
    pub(crate) fn new(first: Vec<String>, has_header: bool) -> Self {
        let seen = first.iter().map(|_| Seen::default()).collect();
        let mut t = Self { first, has_header, seen, rows: 0, uneven: 0, sample: Vec::new() };
        if !has_header {
            let first = t.first.clone();
            t.add(first.len(), first.iter().map(|v| v.as_str().into()));
        }
        t
    }

    pub(crate) fn headings(&self) -> &[String] {
        &self.first
    }

    /// The same rows, with other names.
    pub(crate) fn with_names(self, names: Option<Vec<String>>) -> Self {
        Self { first: names.unwrap_or(self.first), ..self }
    }

    pub(crate) fn add<'a>(&mut self, fields: usize, row: impl Iterator<Item = Cow<'a, str>>) {
        self.rows += 1;
        if fields != self.first.len() {
            self.uneven += 1;
            return;
        }
        let keep = self.sample.len() < SHOWN_ROWS;
        let mut kept = Vec::new();
        for (v, s) in row.zip(&mut self.seen) {
            s.add(v.trim());
            if keep {
                kept.push(v.trim().chars().take(200).collect());
            }
        }
        if keep {
            self.sample.push(kept);
        }
    }

    pub(crate) fn columns(self, d: &mut Draft) -> Vec<DraftColumn> {
        let Self { first, has_header, seen, rows, uneven, .. } = self;
        if rows == 0 {
            d.remarks.push("The file has headings but no data, so everything is text".to_string());
        }
        if uneven > 0 {
            d.remarks.push(format!("{uneven} rows of the sample have a different number of columns from the headings; they would be bad rows"));
        }

        let mut columns: Vec<DraftColumn> = Vec::new();
        for (i, s) in seen.iter().enumerate() {
            let header = if has_header { first[i].clone() } else { String::new() };
            let mut name = column_name(&header).unwrap_or_else(|| format!("col_{}", i + 1));
            if columns.iter().any(|c| c.column == name) {
                name = (2..).map(|n| format!("{name}_{n}")).find(|n| !columns.iter().any(|c| c.column == *n)).expect("endless");
            }
            let mut c = DraftColumn { column: name.clone(), ..DraftColumn::default() };
            if has_header && !header.eq_ignore_ascii_case(&name) {
                c.from = format!("\"{}\"", header.replace('"', "\"\""));
            }
            if has_header && first[..i].iter().any(|h| h.eq_ignore_ascii_case(&header)) {
                d.remarks.push(format!("The heading {header:?} is there more than once; only the first can be read"));
            }
            let (kind, clean) = s.kind(&name, &mut d.remarks);
            let empty = s.blank > 0 || rows == 0 || clean.starts_with("nullif");
            c.kind = kind + if empty { "?" } else { "!" };
            c.clean = clean;
            // The same few values again and again are codes.
            if s.filled >= 100 && s.few && s.values.len() <= 10 && c.kind.starts_with("string") {
                c.add_note(&format!("the sample has only: {}", s.values.iter().cloned().collect::<Vec<_>>().join(", ")));
            }
            columns.push(c);
        }
        if columns.iter().any(|c| c.kind.ends_with('!')) {
            d.remarks.push(format!("! after a type means it always has a value, because all {rows} rows of the sample do; change it to ? where it may be empty"));
        }
        columns
    }
}

/// What a `source.file` needs to read one CSV file without a format file.
pub struct ReadWith {
    /// The heading in the file and the type.
    pub columns: Vec<(String, String)>,
    /// `delimiter`, `encoding` and `has_header`, only where they are not the usual ones.
    pub settings: serde_json::Map<String, serde_json::Value>,
    pub remarks: Vec<String>,
    pub sample: Vec<Vec<String>>,
}

pub fn read_with(path: &Path) -> Result<ReadWith> {
    let mut d = from_csv(path, "")?;
    let sample = std::mem::take(&mut d.sample);
    let mut settings = serde_json::Map::new();
    let lines: toml_edit::DocumentMut = d.settings.join("\n").parse()?;
    for (k, v) in lines.iter().filter(|(k, _)| *k != "name") {
        let v = v.as_str().map(|t| t.into()).or_else(|| v.as_bool().map(|b| b.into())).with_context(|| format!("cannot use '{k}'"))?;
        settings.insert(k.to_string(), v);
    }
    // The first is about the pattern of the file name, the one about ! about the format file.
    let mut remarks: Vec<String> = d.remarks.into_iter().skip(1).filter(|r| !r.starts_with("! ")).collect();
    let columns = d.records.into_iter().flat_map(|r| r.columns).map(|c| (c.header().replace("\"\"", "\""), uncleaned(&c, &mut remarks))).collect();
    Ok(ReadWith { columns, settings, remarks, sample })
}

/// The type of a column that is read as it is.
pub(crate) fn uncleaned(c: &DraftColumn, remarks: &mut Vec<String>) -> String {
    let must = c.kind.chars().last().filter(|m| ['!', '?'].contains(m)).unwrap_or('?');
    // Values are taken as they are here; what would have to be cleaned first stays text.
    match c.clean.as_str() {
        "" => c.kind.clone(),
        clean => {
            let name = c.header();
            remarks.push(if clean.starts_with("replace") {
                format!("{name} has numbers such as 1,234, so it is read as text; a format file can clean it")
            } else {
                format!("{name} has dates such as 00000000, so it is read as text; a format file can clean it")
            });
            format!("string{must}")
        }
    }
}

/// Where a date is in the name of a file.
pub struct DateIn {
    pub at: std::ops::Range<usize>,
    pub date: NaiveDate,
    /// `2026-12-22`, not `20261222`.
    pub dashes: bool,
}

/// The date in the last part of a path.
pub fn date_in(path: &str) -> Option<DateIn> {
    let start = path.rfind('/').map_or(0, |i| i + 1);
    let digits = regex::Regex::new(r"\d{8}|\d{4}-\d{2}-\d{2}").expect("valid regex");
    let found = digits.find_iter(&path[start..]).find_map(|m| {
        let date = NaiveDate::parse_from_str(&m.as_str().replace('-', ""), "%Y%m%d").ok().filter(|d| (1950..2100).contains(&chrono::Datelike::year(d)))?;
        Some(DateIn { at: start + m.start()..start + m.end(), date, dashes: m.as_str().contains('-') })
    });
    found
}

/// `cust_HK_20261222.csv`: the date becomes `{biz_date}`.
fn name_pattern(file: &str, remarks: &mut Vec<String>) -> String {
    let file = file.strip_suffix(".gz").unwrap_or(file);
    let Some(found) = date_in(file) else {
        remarks.push("The file name has no date; when other files have different parts in the name, write them as {name} in name".to_string());
        return file.to_string();
    };
    remarks.push(format!("In name only the date {} changes; when another part changes too, such as the region, write it as {{region}}", &file[found.at.clone()]));
    format!("{}{{biz_date}}{}", &file[..found.at.start], &file[found.at.end..])
}

fn encoding(start: &[u8], d: &mut Draft) -> Result<Option<&'static Encoding>> {
    // The sample may end in the middle of a character.
    let whole = start.iter().rposition(|b| *b == b'\n').map_or(start, |i| &start[..i]);
    if std::str::from_utf8(whole).is_ok() {
        return Ok(None);
    }
    let fits = |name: &&'static str| {
        let e = Encoding::for_label(name.as_bytes()).expect("a known name");
        (!e.decode_without_bom_handling(whole).1).then_some((*name, e))
    };
    let found: Vec<_> = ENCODINGS.iter().filter_map(fits).collect();
    let Some((name, e)) = found.first() else {
        bail!("the text is neither utf-8 nor {}; make the format file by hand and set 'encoding'", ENCODINGS.join(", "));
    };
    d.settings.push(format!("encoding = \"{name}\""));
    d.remarks.push(format!("The encoding was guessed from the content ({name}); check that the Chinese is right"));
    Ok(Some(e))
}

/// The one that cuts the first lines into the same number of fields, the most of them.
fn delimiter(text: &str) -> Option<u8> {
    let fields = |d: u8| {
        let mut r = csv::ReaderBuilder::new().has_headers(false).flexible(true).delimiter(d).from_reader(text.as_bytes());
        let widths: Vec<usize> = r.records().take(50).map_while(|r| r.ok()).map(|r| r.len()).collect();
        let first = *widths.first()?;
        let same = widths.iter().filter(|w| **w == first).count();
        (same * 10 >= widths.len() * 9).then_some((first, d))
    };
    let best = [b',', b'\t', b';', b'|'].into_iter().filter_map(fields).rev().max_by_key(|(n, _)| *n)?;
    // One column: any text looks like that, so its first line must be a name.
    (best.0 > 1 || text.lines().next().is_some_and(|l| l.len() <= 40 && !l.trim().contains(' '))).then_some(if best.0 > 1 { best.1 } else { b',' })
}

fn is_header(first: &[String]) -> bool {
    let named = |t: &String| !t.is_empty() && !t.starts_with(|c: char| c.is_ascii_digit() || ['-', '+', '.'].contains(&c));
    first.iter().all(named) && first.iter().collect::<BTreeSet<_>>().len() * 2 > first.len()
}

pub(crate) fn column_name(header: &str) -> Option<String> {
    let mut out = String::new();
    for c in header.chars() {
        if c.is_alphanumeric() || c == '_' {
            out.extend(c.to_lowercase());
        } else if !out.is_empty() && !out.ends_with('_') {
            out.push('_');
        }
    }
    let out = out.trim_end_matches('_').to_string();
    match out.chars().next()? {
        c if c.is_ascii_digit() => Some(format!("c_{out}")),
        _ => Some(out),
    }
}

/// How dates are written in files, the likelier first where two fit.
const DATES: [&str; 8] = ["yyyyMMdd", "yyyy-MM-dd", "yyyy/MM/dd", "dd/MM/yyyy", "MM/dd/yyyy", "dd-MM-yyyy", "dd-MMM-yyyy", "yyyy.MM.dd"];
const TIMES: [&str; 4] = ["yyyy-MM-dd HH:mm:ss", "yyyy/MM/dd HH:mm:ss", "yyyyMMddHHmmss", "dd/MM/yyyy HH:mm:ss"];

/// What the values of a column have in common.
struct Seen {
    filled: usize,
    blank: usize,
    int: bool,
    leading_zero: bool,
    commas: bool,
    decimal: bool,
    scale: usize,
    digits: usize,
    bool: bool,
    /// All zeros where the others are dates.
    zeros: usize,
    dates: Vec<(&'static str, DatePattern)>,
    times: Vec<(&'static str, DatePattern)>,
    values: BTreeSet<String>,
    few: bool,
}

impl Default for Seen {
    fn default() -> Self {
        let all = |l: &[&'static str]| l.iter().map(|t| (*t, DatePattern::from_letters(t).expect("a valid pattern"))).collect();
        Self {
            filled: 0,
            blank: 0,
            int: true,
            leading_zero: false,
            commas: false,
            decimal: true,
            scale: 0,
            digits: 0,
            bool: true,
            zeros: 0,
            dates: all(&DATES),
            times: all(&TIMES),
            values: BTreeSet::new(),
            few: true,
        }
    }
}

impl Seen {
    fn add(&mut self, v: &str) {
        if v.is_empty() || v.eq_ignore_ascii_case("null") {
            self.blank += 1;
            return;
        }
        self.filled += 1;
        if self.few && !self.values.contains(v) {
            self.few = self.values.len() < 20 && v.len() <= 20;
            if self.few {
                self.values.insert(v.to_string());
            }
        }
        if self.decimal {
            let number = v.strip_prefix(['-', '+']).unwrap_or(v);
            let (whole, part) = number.split_once('.').unwrap_or((number, ""));
            let groups: Vec<&str> = whole.split(',').collect();
            let grouped = groups.len() > 1 && !groups[0].is_empty() && groups[0].len() <= 3 && groups[1..].iter().all(|g| g.len() == 3);
            let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
            self.decimal = !(whole.is_empty() && part.is_empty()) && (groups.len() == 1 || grouped) && groups.iter().all(|g| digits(g)) && digits(part);
            self.int &= self.decimal && !number.contains('.') && groups.len() == 1;
            self.commas |= grouped;
            self.leading_zero |= whole.len() > 1 && whole.starts_with('0');
            self.scale = self.scale.max(part.len());
            self.digits = self.digits.max(whole.len() - (groups.len() - 1));
        }
        self.int &= self.decimal;
        self.bool &= ["true", "false"].contains(&v.to_ascii_lowercase().as_str());
        if v.len() == 8 && v.bytes().all(|b| b == b'0') {
            self.zeros += 1;
        } else if !self.dates.is_empty() {
            self.dates.retain(|(_, p)| p.parse(v).is_some_and(|t| (1900..=9999).contains(&chrono::Datelike::year(&t))));
        }
        if !self.times.is_empty() {
            self.times.retain(|(_, p)| p.parse(v).is_some());
        }
    }

    /// The type without `!` or `?`, and how to clean the values for it.
    fn kind(&self, name: &str, remarks: &mut Vec<String>) -> (String, String) {
        let plain = |k: &str| (k.to_string(), String::new());
        if self.filled == 0 {
            return plain("string");
        }
        if let ([(letters, _), others @ ..], true) = (&self.dates[..], self.zeros < self.filled) {
            if !others.is_empty() {
                let others: Vec<_> = others.iter().map(|o| o.0).collect();
                remarks.push(format!("The date in {name} could be {letters} or {}; please check", others.join(" or ")));
            }
            let clean = if self.zeros > 0 { format!("nullif({name}, '00000000')") } else { String::new() };
            return (if *letters == "yyyy-MM-dd" { "date".to_string() } else { format!("date({letters})") }, clean);
        }
        if let [(letters, _), ..] = &self.times[..] {
            return plain(&if *letters == TIMES[0] { "timestamp".to_string() } else { format!("timestamp({letters})") });
        }
        if self.bool {
            return plain("bool");
        }
        // Numbers that are names: a zero in front would be lost.
        let label = name.split('_').any(|p| ["id", "no", "code", "acct", "account", "tel", "phone", "mobile", "zip"].contains(&p)) || name.ends_with("id");
        if !self.decimal || self.leading_zero && self.scale == 0 && !self.commas || (label && self.int) || self.digits + self.scale > 38 {
            return plain("string");
        }
        if self.int && self.digits <= 18 {
            return plain("int");
        }
        let precision = (self.digits + self.scale).max(18);
        let clean = if self.commas { format!("replace({name}, ',', '')") } else { String::new() };
        (format!("decimal({precision}, {})", self.scale), clean)
    }
}
