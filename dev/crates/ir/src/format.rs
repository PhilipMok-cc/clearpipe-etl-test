//! Format files, `formats/<name>.format.md`: how a file is recognised, which columns it has, how they
//! are cleaned and what must be true of them. They only describe reading; `source.file` names one
//! with `format_file`.
//!
//! `<name>.format.md` is the first version, `<name>.20270401.format.md` the one for files of that
//! day and later. Every version is complete by itself.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use chrono::NaiveDate;
use pipemd::{parse_format_md, parse_pipe_md, AnchoredTable, BlockKind, PipeDocument};
use regex::Regex;
use toml_edit::{DocumentMut, Item, TableLike};

use crate::compiler::{
    fixed_column_spec, invalid, one_of, opt_bool, opt_str, parse_csv_encoding, parse_delimiter, parse_encoding,
    parse_functions, parse_record_end, parse_record_length, record_type_values, str_list,
};
use crate::dates::DatePattern;
use crate::fixed::{parse_fixed_columns, parse_with_items, parse_record_check, parse_record_type, FixedKind, FixedLayout, NullRule, RecordCheck};
use crate::defaults::ProjectDefaults;
use crate::fn_inline::{inline_functions, FnDef};
use crate::patterns::check_sql;
use crate::pieces::{Parts, Piece, PART};
use crate::rules::{holds_rules, Rules};
use crate::schema_file::RecordEnd;
use crate::sql_columns::{value_columns, Relation, Seen, SqlColumn};
use crate::tree::parse_typed;
use crate::{ColumnSpec, FieldType, IrError};

pub(crate) const ENDING: &str = ".format.md";

/// Functions that every format file can use.
pub const COMMON: &str = "formats/common.md";

/// All versions of a format.
#[derive(Debug, Clone)]
pub struct FormatFiles {
    /// As written in `format_file`.
    pub path: String,
    /// The oldest first.
    pub versions: Vec<FormatFile>,
    /// The project's directory, where the tables of `code(…)` are.
    pub root: PathBuf,
    /// What comes out of the reader, one row for each record.
    pub read: Vec<FormatOutput>,
    /// Set by [`Self::with_rows`].
    pub rows: Option<ItemRows>,
    /// What the node gives; the same as `read` without `rows`.
    pub outputs: Vec<FormatOutput>,
}

/// `rows = "items"`: each item of a list becomes a row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ItemRows {
    /// Index in `outputs`, and the place of the list among the columns that are read.
    pub output: usize,
    pub column: usize,
    /// The columns of an item under the names that they have in the list.
    pub items: Vec<ColumnSpec>,
}

/// What a source gives for one kind of record: the columns of all versions together.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FormatOutput {
    /// Empty when the file has one kind of record.
    pub name: String,
    pub schema: Vec<ColumnSpec>,
}

#[derive(Debug, Clone)]
pub struct FormatFile {
    pub path: String,
    /// The first day it is for; `None` for the first version.
    pub from: Option<NaiveDate>,
    pub name: Option<FileName>,
    /// For a file that comes in several pieces.
    pub parts: Option<Parts>,
    pub body: FormatBody,
    pub records: Vec<FormatRecord>,
    /// Conditions that stop the load.
    pub check: Vec<FileCheck>,
    /// Conditions that only give a notice.
    pub warn: Vec<FileCheck>,
    pub allow_empty: bool,
}

/// What may stand around a field.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Quote {
    #[default]
    Double,
    Single,
    /// A quote is a character like any other.
    None,
}

#[derive(Debug, Clone)]
pub enum FormatBody {
    Csv {
        has_header: bool,
        delimiter: Option<u8>,
        quote: Quote,
        encoding: Option<String>,
        /// Lines before the header, or before the first row.
        skip_lines: usize,
        /// The column that tells the kinds of lines apart, from 0.
        record_type: Option<usize>,
        /// Text columns keep their spaces, and the word NULL.
        keep_text: bool,
    },
    Fixed {
        encoding: Option<String>,
        record_end: RecordEnd,
        record_length: Option<usize>,
        /// Zero-based position and length.
        record_type: Option<(usize, usize)>,
    },
}

#[derive(Debug, Clone)]
pub struct FormatRecord {
    /// Empty when the file has one kind of record.
    pub name: String,
    pub when: Vec<String>,
    /// Of a fixed-width file. `None` with several kinds: recognised, but not loaded.
    pub layout: Option<FixedLayout>,
    /// Totals in a trailer.
    pub totals: Vec<RecordCheck>,
    pub columns: Vec<FormatColumn>,
    /// `(record, column)` used by expressions of this record.
    pub carry: Vec<(String, String)>,
}

#[derive(Debug, Clone)]
pub struct FormatColumn {
    pub name: String,
    pub source: ColumnSource,
    /// `None`: `skip`.
    pub output: Option<ColumnOutput>,
    pub clean: Option<String>,
    pub check: Option<String>,
    /// `check` as written, for messages; functions are written out in `check`.
    pub check_text: String,
    pub note: String,
}

#[derive(Debug, Clone)]
pub struct ColumnOutput {
    pub spec: ColumnSpec,
    pub pattern: Option<DatePattern>,
    /// A text of only spaces is a value.
    pub keep_text: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnSource {
    /// A column of the file with this name: the header of a CSV file, or the name in the layout.
    File(String),
    /// An added column: an SQL expression.
    Added(String),
}

/// A column as the reader gives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadColumn {
    pub name: String,
    /// The names it has in expressions.
    pub seen_as: Vec<String>,
    pub field_type: FieldType,
}

/// The name of a column among those of all records.
pub fn full_name(record: &str, column: &str) -> String {
    if record.is_empty() { column.to_string() } else { format!("{record}.{column}") }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileCheck {
    /// As written, for messages.
    pub text: String,
    /// Index in `records`.
    pub record: usize,
    pub sql: String,
}

/// `cust_{region}_{biz_date}.csv`.
#[derive(Debug, Clone)]
pub struct FileName {
    pub text: String,
    regex: Regex,
    parts: Vec<(String, Option<Option<DatePattern>>)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartValue {
    Text(String),
    Date(NaiveDate),
}

impl PartValue {
    pub fn text(&self) -> String {
        match self {
            Self::Text(t) => t.clone(),
            Self::Date(d) => d.to_string(),
        }
    }

    /// As an SQL literal.
    pub fn sql(&self) -> String {
        match self {
            Self::Text(t) => format!("'{}'", t.replace('\'', "''")),
            Self::Date(d) => format!("DATE '{d}'"),
        }
    }
}

/// What `file.` offers besides the parts of the name.
pub const FILE_FACTS: [&str; 2] = ["name", "arrived_at"];

impl FileName {
    pub fn parse(text: &str) -> Result<Self, String> {
        let mut regex = String::from("^");
        let mut parts: Vec<(String, Option<Option<DatePattern>>)> = Vec::new();
        let mut rest = text.trim();
        if rest.is_empty() || rest.contains(['/', '\\']) {
            return Err("'name' is the name of the file without its folder, such as \"cust_{region}_{biz_date}.csv\"".to_string());
        }
        while let Some((before, after)) = rest.split_once('{') {
            regex += &regex::escape(before);
            let (inside, after) = after.split_once('}').ok_or_else(|| format!("name = \"{text}\": a bracket is not closed"))?;
            let (name, letters) = inside.split_once(':').map_or((inside.trim(), None), |(n, l)| (n.trim(), Some(l.trim())));
            let plain = |n: &str| {
                n.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_') && n.starts_with(|c: char| c.is_ascii_lowercase())
            };
            if !plain(name) {
                return Err(format!("name = \"{text}\": '{name}' must be small letters, digits and _"));
            }
            if name == PART && inside != PART {
                return Err(format!("name = \"{text}\": write {{part}} without anything else in the brackets"));
            }
            if FILE_FACTS.contains(&name) || parts.iter().any(|(n, _)| n == name) {
                return Err(format!("name = \"{text}\": '{name}' is taken; use another name"));
            }
            let date = match letters {
                Some(l) => {
                    let p = DatePattern::from_letters(l).map_err(|m| format!("name = \"{text}\": {m}"))?;
                    regex += &p.width().map_or("(.+?)".to_string(), |n| format!("(.{{{n}}})"));
                    Some(Some(p))
                }
                None if name.ends_with("date") => {
                    regex += r"(\d{8}|\d{4}-\d{2}-\d{2})";
                    Some(None)
                }
                None => {
                    if before.is_empty() && parts.last().is_some_and(|(_, d)| d.is_none()) {
                        return Err(format!("name = \"{text}\": put something between two parts, so that they can be told apart"));
                    }
                    regex += "(.+?)";
                    None
                }
            };
            parts.push((name.to_string(), date));
            rest = after;
        }
        regex += &regex::escape(rest);
        // A compressed file keeps its name.
        regex += if rest.ends_with(".gz") { "$" } else { r"(?:\.gz)?$" };
        Ok(Self { text: text.trim().to_string(), regex: Regex::new(&regex).map_err(|e| e.to_string())?, parts })
    }

    /// The parts of a name, or `None` when it is another kind of file.
    pub fn read(&self, file: &str) -> Option<Vec<(String, PartValue)>> {
        let found = self.regex.captures(file)?;
        let mut out = Vec::new();
        for (i, (name, date)) in self.parts.iter().enumerate() {
            let text = &found[i + 1];
            let value = match date {
                None => PartValue::Text(text.to_string()),
                Some(Some(p)) => PartValue::Date(p.parse(text)?.date()),
                Some(None) => PartValue::Date(NaiveDate::parse_from_str(&text.replace('-', ""), "%Y%m%d").ok()?),
            };
            out.push((name.clone(), value));
        }
        Some(out)
    }

    fn is_dated(&self) -> bool {
        self.parts.iter().any(|(n, d)| n == "biz_date" && d.is_some())
    }

    /// The name without what differs from day to day, and the day: the same file of another day has
    /// the same name here.
    pub fn series(&self, file: &str) -> Option<(String, NaiveDate)> {
        let values = self.read(file)?;
        let day = values.iter().find_map(|(n, v)| match v {
            PartValue::Date(d) if n == "biz_date" => Some(*d),
            _ => None,
        })?;
        let found = self.regex.captures(file)?;
        let mut out = String::new();
        let mut end = 0;
        for (i, (name, _)) in self.parts.iter().enumerate() {
            let at = found.get(i + 1)?;
            out += &file[end..at.start()];
            if name == "biz_date" || name == PART {
                out += &format!("{{{name}}}");
            } else {
                out += at.as_str();
            }
            end = at.end();
        }
        out += &file[end..];
        let out = if self.text.ends_with(".gz") { out } else { out.trim_end_matches(".gz").to_string() };
        Some((out, day))
    }

    /// Which piece `file` is, for a name with `{part}`.
    pub(crate) fn piece(&self, file: &str) -> Option<Piece> {
        let (group, part) = self.without_part(file)?;
        // Pieces may be compressed one by one.
        let group = if self.text.ends_with(".gz") { group } else { group.trim_end_matches(".gz").to_string() };
        Some(Piece { group, part })
    }

    /// The name with `*` for `{part}`, and what is there.
    fn without_part(&self, file: &str) -> Option<(String, String)> {
        self.read(file)?;
        let at = self.parts.iter().position(|(n, _)| n == PART)?;
        let part = self.regex.captures(file)?.get(at + 1)?;
        Some((format!("{}*{}", &file[..part.start()], &file[part.end()..]), part.as_str().to_string()))
    }

    /// `cust_20261226.done` for `cust_20261226_HK.csv`: without the piece, the sign before it and
    /// the ending.
    pub(crate) fn marker(&self, piece: &str) -> Option<String> {
        let (group, _) = self.without_part(piece)?;
        let (before, after) = group.split_once('*')?;
        Some(self.marker_from(before, after))
    }

    /// [`Self::marker`] with the names of the other parts in it, to show it.
    pub fn marker_text(&self) -> Option<String> {
        let (before, after) = self.text.split_once("{part}")?;
        Some(self.marker_from(before, after))
    }

    fn marker_from(&self, before: &str, after: &str) -> String {
        let after = after.trim_end_matches(".gz");
        // The ending is what follows the last `.` that is not between two parts of the name.
        let tail = self.text.rsplit_once('}').map_or("", |(_, t)| t).trim_end_matches(".gz");
        let ending = tail.rfind('.').map_or(0, |i| tail.len() - i);
        let after = &after[..after.len() - ending];
        let sign = ['_', '-', '.'];
        // Of the signs on both sides one is left, and none at an end.
        let (before, after) = match (before.strip_suffix(sign), after.strip_prefix(sign)) {
            (Some(b), Some(_)) => (b, after),
            (Some(b), None) if after.is_empty() => (b, after),
            (None, Some(a)) if before.is_empty() => (before, a),
            _ => (before, after),
        };
        format!("{before}{after}.done")
    }

    /// Made-up values, to try expressions with.
    pub fn sample(&self) -> Vec<(String, PartValue)> {
        let value = |date: &Option<_>| match date {
            None => PartValue::Text("x".to_string()),
            Some(_) => PartValue::Date(NaiveDate::default()),
        };
        self.parts.iter().map(|(n, d)| (n.clone(), value(d))).collect()
    }

    /// A file name that fits, made up.
    fn example(&self) -> String {
        static PART: OnceLock<Regex> = OnceLock::new();
        let part = PART.get_or_init(|| Regex::new(r"\{([^{}:]*)(?::([^{}]*))?\}").expect("valid regex"));
        let value = |c: &regex::Captures| {
            let date = self.parts.iter().any(|(n, d)| n == c[1].trim() && d.is_some());
            let letters = c.get(2).map_or("yyyyMMdd", |m| m.as_str().trim());
            match date {
                true => letters.replace("yyyy", "1970").replace("yy", "70").replace("MM", "01").replace("dd", "01"),
                false => "x".to_string(),
            }
        };
        part.replace_all(&self.text, value).into_owned()
    }

    pub(crate) fn has(&self, part: &str) -> bool {
        self.parts.iter().any(|(n, _)| n == part)
    }
}

/// All formats of a folder, to find the one for a file that has arrived.
#[derive(Debug, Default)]
pub struct FormatFolder {
    /// By name, which is the file's without its ending: `cust` for `cust.format.md`.
    pub formats: BTreeMap<String, FormatFiles>,
    /// Those that cannot be used, with the reason. Files they would fit are not found.
    pub broken: BTreeMap<String, IrError>,
}

/// Which formats of a folder a file name fits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fit<'a> {
    None,
    One(&'a str),
    /// It cannot be told which is meant, so none may be used.
    Several(Vec<&'a str>),
}

impl FormatFolder {
    /// Read the formats directly in `folder`, a path from the project's directory.
    pub fn load(folder: &str, defaults: &ProjectDefaults) -> Result<Self, IrError> {
        let folder = folder.trim_end_matches('/');
        let listed = fs::read_dir(defaults.root.join(folder)).map_err(|e| invalid(folder, &format!("cannot open the folder: {e}")))?;
        let mut out = Self::default();
        let mut names: Vec<String> = Vec::new();
        for e in listed.flatten() {
            let file = e.file_name().to_string_lossy().into_owned();
            let Some(stem) = file.strip_suffix(ENDING) else { continue };
            names.push(stem.rsplit_once('.').filter(|(_, d)| is_digits(d)).map_or(stem, |(n, _)| n).to_string());
        }
        names.sort();
        names.dedup();
        for name in names {
            let path = join(folder, &name) + ENDING;
            // Rules for a table or a dataset describe no file that could be sent here.
            match Rules::load(&path, defaults) {
                Ok(None) => {}
                Ok(Some(_)) => continue,
                Err(e) => {
                    out.broken.insert(name, e);
                    continue;
                }
            }
            match FormatFiles::load(&path, defaults, &path) {
                Ok(f) => {
                    out.formats.insert(name, f);
                }
                Err(e) => {
                    out.broken.insert(name, e);
                }
            }
        }
        Ok(out)
    }

    /// The format for a file. A format without `name` fits no file by itself.
    pub fn find(&self, file: &str) -> Fit<'_> {
        let fits = |f: &&FormatFiles| f.versions.iter().any(|v| v.name.as_ref().is_some_and(|n| n.read(file).is_some()));
        let mut all: Vec<&str> = self.formats.iter().filter(|(_, f)| fits(f)).map(|(n, _)| n.as_str()).collect();
        match all.len() {
            0 => Fit::None,
            1 => Fit::One(all.remove(0)),
            _ => Fit::Several(all),
        }
    }

    /// Formats that would take each other's files, with a file name that shows it. A clash that
    /// needs a special value in the name is only noticed by [`Self::find`].
    pub fn clashes(&self) -> Vec<(String, Vec<&str>)> {
        let mut out: Vec<(String, Vec<&str>)> = Vec::new();
        for n in self.formats.values().flat_map(|f| &f.versions).filter_map(|v| v.name.as_ref()) {
            let file = n.example();
            if let Fit::Several(names) = self.find(&file) {
                if !out.iter().any(|(_, known)| *known == names) {
                    out.push((file, names));
                }
            }
        }
        out
    }
}

impl FormatFiles {
    /// Read the format that `path` names, with all its versions.
    pub fn load(path: &str, defaults: &ProjectDefaults, stage: &str) -> Result<Self, IrError> {
        let up = path.split(['/', '\\']).any(|s| s == "..");
        let stem = path.strip_suffix(ENDING).filter(|_| !up && !Path::new(path).is_absolute());
        let Some(stem) = stem.filter(|s| !s.is_empty() && !s.ends_with('/')) else {
            return Err(invalid(stage, &format!("'format_file' must be a {ENDING} file, as a path from the project's directory")));
        };
        let (folder, name) = stem.rsplit_once('/').unwrap_or(("", stem));
        if let Some((first, _)) = name.rsplit_once('.').filter(|(_, d)| is_digits(d)) {
            return Err(invalid(stage, &format!("write format_file = \"{}\"; the version is chosen by the date of the file", join(folder, first) + ENDING)));
        }
        let mut found = Vec::new();
        let listed = fs::read_dir(defaults.root.join(if folder.is_empty() { "." } else { folder }));
        for entry in listed.into_iter().flatten().flatten() {
            let file = entry.file_name().to_string_lossy().into_owned();
            let Some(version) = file.strip_suffix(ENDING).and_then(|f| f.strip_prefix(name)) else { continue };
            let from = match version.strip_prefix('.') {
                None if version.is_empty() => None,
                // `cust.2027-04-01` is a wrong date, `cust.old` another format.
                Some(v) if v.starts_with(|c: char| c.is_ascii_digit()) => {
                    let date = NaiveDate::parse_from_str(v, "%Y%m%d").ok().filter(|_| v.len() == 8 && is_digits(v));
                    Some(date.ok_or_else(|| {
                        invalid(stage, &format!("'{}': write the first day of a version as YYYYMMDD, such as {name}.20270401{ENDING}", join(folder, &file)))
                    })?)
                }
                _ => continue,
            };
            found.push((from, join(folder, &file)));
        }
        if found.is_empty() {
            return Err(invalid(stage, &format!("cannot find the format file '{path}'")));
        }
        found.sort();
        let mut versions = Vec::new();
        for (from, file) in found {
            let text = fs::read_to_string(defaults.root.join(&file)).map_err(|e| invalid(stage, &format!("cannot read '{file}': {e}")))?;
            versions.push(FormatFile::parse(&text, &file, from, defaults)?);
        }
        let outputs = outputs(&versions).map_err(|m| invalid(stage, &m))?;
        Ok(Self { path: path.to_string(), versions, root: defaults.root.clone(), read: outputs.clone(), rows: None, outputs })
    }

    /// The format for a path that has parameters in it, such as `formats/${param.format}.format.md`.
    /// Their values are only known when the pipeline runs; until then any file that fits will do.
    pub(crate) fn load_any(path: &str, defaults: &ProjectDefaults, stage: &str) -> Result<Self, IrError> {
        if !path.contains("${") {
            return Self::load(path, defaults, stage);
        }
        let fit = Self::fitting(path, defaults).map_err(|m| invalid(stage, &m))?;
        let first = fit.first().ok_or_else(|| invalid(stage, &format!("no format file fits '{path}'")))?;
        Self::load(first, defaults, stage)
    }

    /// The format files that a path with parameters can mean, without their versions.
    pub fn fitting(path: &str, defaults: &ProjectDefaults) -> Result<Vec<String>, String> {
        static PARAM: OnceLock<Regex> = OnceLock::new();
        let param = PARAM.get_or_init(|| Regex::new(r"\$\{param\.[A-Za-z0-9_-]+\}").expect("valid regex"));
        if param.replace_all(path, "").contains("${") {
            return Err("'format_file' can only have parameters in it, such as ${param.format}".to_string());
        }
        let mut found = vec![String::new()];
        let parts: Vec<&str> = path.split('/').collect();
        for (i, part) in parts.iter().enumerate() {
            let last = i + 1 == parts.len();
            if !param.is_match(part) {
                found = found.iter().map(|f| join(f, part)).filter(|f| defaults.root.join(f).exists()).collect();
                continue;
            }
            let plain: Vec<String> = param.split(part).map(regex::escape).collect();
            let like = Regex::new(&format!("^{}$", plain.join("(.+)"))).map_err(|e| e.to_string())?;
            let mut next = Vec::new();
            for f in &found {
                let folder = defaults.root.join(if f.is_empty() { "." } else { f });
                for e in fs::read_dir(folder).into_iter().flatten().flatten() {
                    let name = e.file_name().to_string_lossy().into_owned();
                    let version = name.strip_suffix(ENDING).and_then(|n| n.rsplit_once('.')).is_some_and(|(_, d)| is_digits(d));
                    if like.is_match(&name) && !name.starts_with('.') && !(last && version) && e.path().is_dir() != last {
                        next.push(join(f, &name));
                    }
                }
            }
            found = next;
        }
        found.sort();
        Ok(found)
    }

    /// The version for a file, and the parts of its name. `flow_date` is for names without a date.
    pub fn choose(&self, file: &str, flow_date: Option<NaiveDate>) -> Result<(&FormatFile, Vec<(String, PartValue)>), String> {
        let dated = self.versions.iter().any(|v| v.from.is_some());
        let mut date = None;
        let mut without_date = false;
        for v in &self.versions {
            let parts = match &v.name {
                None => Vec::new(),
                Some(n) => match n.read(file) {
                    Some(p) => p,
                    None => continue,
                },
            };
            if !dated {
                return Ok((v, parts));
            }
            let own = parts.iter().find_map(|(n, p)| match p {
                PartValue::Date(d) if n == "biz_date" => Some(*d),
                _ => None,
            });
            let Some(day) = own.or(flow_date) else {
                without_date = true;
                continue;
            };
            date = Some(day);
            if self.version_at(day).is_some_and(|c| c.path == v.path) {
                return Ok((v, parts));
            }
        }
        if without_date {
            return Err(format!(
                "'{}' has several versions, but '{file}' has no {{biz_date}} in its name and the pipeline has no parameter biz_date", self.path
            ));
        }
        match date.map(|d| (d, self.version_at(d))) {
            Some((d, None)) => Err(format!("'{file}' is of {d}, before the first version of '{}'; add a version for that time", self.path)),
            Some((d, Some(v))) => Err(format!("'{file}' is of {d}, for which '{}' applies, but its name does not fit: {}", v.path, v.name_text())),
            None => {
                let names: Vec<_> = self.versions.iter().map(FormatFile::name_text).collect();
                Err(format!("'{file}' does not fit the name in '{}': {}", self.path, names.join(" or ")))
            }
        }
    }

    fn version_at(&self, day: NaiveDate) -> Option<&FormatFile> {
        self.versions.iter().rev().find(|v| v.from.is_none_or(|f| f <= day))
    }

    /// The version for writing a fixed-width file, and its layout. A format file for `sink.file`
    /// describes one kind of record.
    pub fn for_writing(&self, flow_date: Option<NaiveDate>) -> Result<(&FormatFile, &FixedLayout), String> {
        let dated = self.versions.iter().any(|v| v.from.is_some());
        let v = match flow_date {
            _ if !dated => self.newest(),
            Some(d) => self.version_at(d).ok_or_else(|| format!("'{}' has no version for {d}", self.path))?,
            None => return Err(format!("'{}' has several versions; the pipeline needs a parameter biz_date to choose one", self.path)),
        };
        match (&v.records[..], &v.body) {
            ([FormatRecord { layout: Some(l), .. }], FormatBody::Fixed { record_type: None, .. }) => Ok((v, l)),
            (_, FormatBody::Csv { .. }) => Err(format!("'{}' describes a CSV file; sink.file takes a format file for fixed-width files only", v.path)),
            _ => Err(format!("'{}' has several kinds of records; sink.file writes one kind", v.path)),
        }
    }

    pub fn newest(&self) -> &FormatFile {
        self.versions.last().expect("at least one version")
    }

    /// The same with one row for each item of the list `rows`, such as `items` or `detail.items`.
    pub fn with_rows(mut self, rows: &str, stage: &str) -> Result<Self, IrError> {
        let fail = |m: String| invalid(stage, &m);
        let (record, list) = rows.split_once('.').unwrap_or(("", rows));
        let found = self.read.iter().position(|o| o.name == record);
        let place = found.and_then(|o| Some((o, self.read[o].schema.iter().position(|c| c.name == list)?)));
        let columns = |v: &FormatFile| -> Vec<ColumnSpec> {
            let layouts = v.records.iter().filter(|r| r.name == record).filter_map(|r| r.layout.as_ref());
            let lists = layouts.flat_map(|l| &l.columns).filter(|c| c.name == list);
            lists
                .filter_map(|c| match &c.kind {
                    FixedKind::List { item, .. } => Some(item.columns.iter().map(|c| ColumnSpec { nullable: true, ..fixed_column_spec(c, false) })),
                    _ => None,
                })
                .flatten()
                .collect()
        };
        let found: Vec<Vec<ColumnSpec>> = self.versions.iter().rev().map(columns).collect();
        let items = merged(&found.iter().map(|v| v.iter().collect()).collect::<Vec<_>>()).map_err(fail)?;
        let Some((output, column)) = place.filter(|_| !items.is_empty()) else {
            return Err(fail(format!("rows = \"{rows}\": '{}' has no column list(…) with this name", self.path)));
        };
        let list = self.outputs[output].schema.remove(column);
        for (i, c) in items.iter().enumerate() {
            let all = &mut self.outputs[output].schema;
            let taken = all.iter().any(|o| o.name.eq_ignore_ascii_case(&c.name));
            let name = if taken { format!("{}_{}", list.name, c.name) } else { c.name.clone() };
            all.insert(column + i, ColumnSpec { name, pii: list.pii, ..c.clone() });
        }
        self.rows = Some(ItemRows { output, column, items });
        Ok(self)
    }

    /// Several kinds of records, each with its own output.
    pub fn has_kinds(&self) -> bool {
        self.outputs.iter().any(|o| !o.name.is_empty())
    }

    /// The columns of all outputs.
    pub fn columns(&self) -> impl Iterator<Item = &ColumnSpec> {
        self.outputs.iter().flat_map(|o| &o.schema)
    }
}

impl FormatFile {
    pub fn parse(text: &str, path: &str, from: Option<NaiveDate>, defaults: &ProjectDefaults) -> Result<Self, IrError> {
        let fail = |m: String| invalid(path, &m);
        let doc = parse_format_md(text).map_err(|e| fail(e.to_string()))?;
        let mut blocks = doc.blocks_of_kind(BlockKind::Format);
        let (Some(block), None) = (blocks.next(), blocks.next()) else {
            return Err(fail("a format file has one ~~~~toml format block".to_string()));
        };
        let set = &block.doc;
        if holds_rules(set) {
            return Err(fail("it holds rules for a dataset, a table, or Excel, JSON, XML or Parquet files; it does not describe a CSV or fixed-width file".to_string()));
        }
        let fixed = match one_of(set.get("format"), "format", &["csv", "fixed"], path)?.as_deref() {
            Some(f) => f == "fixed",
            None => doc.tables.iter().any(|t| t.table.col_index("layout").is_some()),
        };
        check_settings(set, fixed, path)?;
        let name = opt_str(set.get("name")).map(|n| FileName::parse(&n)).transpose().map_err(fail)?;
        let functions = common_functions(defaults)?;
        let parts = Parts::parse(set.get("parts"), name.as_ref()).map_err(fail)?;
        let body = match fixed {
            false => FormatBody::Csv {
                has_header: (set.get("has_header").is_none() && set.get("records").is_none()) || opt_bool(set.get("has_header"), "has_header", path)?,
                delimiter: parse_delimiter(set, path)?,
                quote: match one_of(set.get("quote"), "quote", &["double", "single", "none"], path)?.as_deref() {
                    Some("single") => Quote::Single,
                    Some("none") => Quote::None,
                    _ => Quote::Double,
                },
                encoding: parse_csv_encoding(set, path)?.0,
                keep_text: opt_bool(set.get("keep_text"), "keep_text", path)?,
                skip_lines: match set.get("skip_lines").map(|v| v.as_integer()) {
                    None => 0,
                    Some(Some(n @ 1..=1000)) => n as usize,
                    Some(_) => return Err(fail("'skip_lines' is the number of lines before the header, such as 2".to_string())),
                },
                record_type: set
                    .get("record_type")
                    .map(|t| {
                        let n = t.as_str().and_then(|t| t.trim().strip_prefix("column")).and_then(|n| n.trim().parse::<usize>().ok());
                        n.filter(|n| *n > 0).map(|n| n - 1).ok_or_else(|| {
                            fail("'record_type' of a CSV file is the column that says what a line is, such as \"column 1\"".to_string())
                        })
                    })
                    .transpose()?,
            },
            true => FormatBody::Fixed {
                encoding: parse_encoding(set, path)?,
                record_end: parse_record_end(set, path)?,
                record_length: parse_record_length(set, path)?,
                record_type: opt_str(set.get("record_type"))
                    .map(|t| {
                        parse_record_type(&t)
                            .ok_or_else(|| fail("'record_type' must be the first byte and the length, such as \"1:1\"".to_string()))
                    })
                    .transpose()?,
            },
        };
        let mut file = Self {
            path: path.to_string(),
            from,
            name,
            parts,
            body,
            records: records(set, &doc, fixed, path, defaults, &functions)?,
            check: Vec::new(),
            warn: Vec::new(),
            allow_empty: opt_bool(set.get("allow_empty"), "allow_empty", path)?,
        };
        let by_type = match &file.body {
            FormatBody::Csv { record_type, .. } => record_type.is_some(),
            FormatBody::Fixed { record_type, .. } => record_type.is_some(),
        };
        let kinds = file.records.iter().any(|r| !r.name.is_empty());
        if kinds != by_type {
            return Err(fail("'record_type' and [records.<name>] go together".to_string()));
        }
        if let FormatBody::Csv { has_header, keep_text, .. } = &file.body {
            let outputs = file.records.iter_mut().flat_map(|r| &mut r.columns).filter_map(|c| c.output.as_mut());
            outputs.for_each(|o| o.keep_text = *keep_text);
            if kinds && *has_header {
                return Err(fail("a file with several kinds of lines has no header; its columns are found by their place".to_string()));
            }
            for r in &file.records {
                for t in &r.totals {
                    file.record_column(&r.name, &t.column).map_err(fail)?;
                    if let (Some(k), Some(s)) = (&t.record, &t.sum) {
                        file.record_column(k, s).map_err(fail)?;
                    }
                }
            }
        }
        if let FormatBody::Fixed { record_length, .. } = &file.body {
            for r in &file.records {
                let (Some(n), Some(l)) = (record_length, &r.layout) else { continue };
                if l.record_len != *n && !(l.has_lists() && l.record_len < *n) {
                    let whose = if r.name.is_empty() { String::new() } else { format!(" of '{}'", r.name) };
                    return Err(fail(format!("record_length = {n}, but the columns{whose} take {} bytes together", l.record_len)));
                }
            }
        }
        for i in 0..file.records.len() {
            file.records[i].carry = file.carried_by(i).map_err(fail)?;
        }
        file.mark_personal();
        for (key, warn) in [("check", false), ("warn", true)] {
            for text in str_list(set.get(key), key, path)? {
                let sql = inline_functions(&text, &functions).map_err(|e| fail(format!("{key} \"{text}\": {e}")))?;
                let c = check_sql(&sql).and_then(|()| file.file_check(&text, sql)).map_err(|m| fail(format!("{key} \"{text}\": {m}")))?;
                if warn { &mut file.warn } else { &mut file.check }.push(c);
            }
        }
        Ok(file)
    }

    /// A column that is made from personal data holds personal data too, unless it is masked.
    fn mark_personal(&mut self) {
        let mut all: Vec<(usize, usize, Vec<(String, String)>)> = Vec::new();
        for (i, r) in self.records.iter().enumerate() {
            all.extend(r.columns.iter().enumerate().map(|(j, c)| (i, j, self.shown_in(r, c))));
        }
        let personal = |c: &FormatColumn| c.output.as_ref().is_some_and(|o| o.spec.pii);
        loop {
            let marked: Vec<_> = self.records.iter().flat_map(|r| r.columns.iter().filter(|c| personal(c)).map(|c| (r.name.clone(), c.name.clone()))).collect();
            let mut more = false;
            for (i, j, from) in &all {
                if let Some(o) = &mut self.records[*i].columns[*j].output {
                    if !o.spec.pii && from.iter().any(|f| marked.contains(f)) {
                        o.spec.pii = true;
                        more = true;
                    }
                }
            }
            if !more {
                return;
            }
        }
    }

    /// The columns, each with its kind of record, whose values can be seen in column `c` of `r`.
    fn shown_in(&self, r: &FormatRecord, c: &FormatColumn) -> Vec<(String, String)> {
        let columns = self.records.iter().flat_map(|k| {
            k.columns.iter().map(move |c| {
                let name = if k.name == r.name { c.name.clone() } else { format!("{}.{}", k.name, c.name) };
                SqlColumn { name, ..SqlColumn::plain(&c.name, &k.name) }
            })
        });
        let known = Relation { columns: columns.collect(), ..Relation::default() };
        let shown = |sql: &str| -> Vec<(String, String)> {
            let sql = replace_dotted_names(sql, |prefix, name| match prefix {
                "file" => Some("''".to_string()),
                p if p == r.name => Some(name.to_string()),
                p => Some(format!("\"{p}.{name}\"")),
            });
            value_columns(&sql, known.clone()).from.into_iter().filter(|(_, seen)| *seen == Seen::Raw).map(|(from, _)| from).collect()
        };
        let own = (r.name.clone(), c.name.clone());
        let mut out = c.clean.as_deref().map_or_else(|| vec![own.clone()], shown);
        if !out.contains(&own) {
            return out;
        }
        out.retain(|f| *f != own);
        match &c.source {
            ColumnSource::Added(sql) => out.extend(shown(sql)),
            // Another column that is this one of the file as it stands.
            ColumnSource::File(_) => {
                let same = r.columns.iter().filter(|o| o.name != c.name && o.source == c.source && o.clean.is_none());
                out.extend(same.map(|o| (r.name.clone(), o.name.clone())));
            }
        }
        out
    }

    fn name_text(&self) -> String {
        self.name.as_ref().map_or("any name".to_string(), |n| n.text.clone())
    }

    /// Whether `file.<name>` exists.
    fn file_part(&self, name: &str) -> Result<(), String> {
        if FILE_FACTS.contains(&name) || self.name.as_ref().is_some_and(|n| n.has(name)) {
            return Ok(());
        }
        let parts = self.name.iter().flat_map(|n| n.parts.iter().map(|(n, _)| n.as_str())).chain(FILE_FACTS);
        let known: Vec<_> = parts.map(|p| format!("file.{p}")).collect();
        Err(format!("there is no 'file.{name}'; there are {}", known.join(", ")))
    }

    /// Look up the names with a dot in the expressions of a record.
    fn carried_by(&self, at: usize) -> Result<Vec<(String, String)>, String> {
        let r = &self.records[at];
        let mut carry: Vec<(String, String)> = Vec::new();
        for c in &r.columns {
            let added = match &c.source {
                ColumnSource::Added(sql) => Some(("from", sql)),
                ColumnSource::File(_) => None,
            };
            let all = added.into_iter().chain(c.clean.iter().map(|s| ("clean", s))).chain(c.check.iter().map(|s| ("check", s)));
            for (cell, sql) in all {
                check_sql(sql).map_err(|m| format!("column '{}', {cell}: {m}", c.name))?;
                for (prefix, name) in dotted_names(sql) {
                    let fail = |m: String| format!("column '{}', {cell}: {m}", c.name);
                    if prefix == "file" {
                        self.file_part(&name).map_err(fail)?;
                    } else if prefix == "last" {
                        return Err(fail("the previous load can only be used in the 'check' and 'warn' settings".to_string()));
                    } else if prefix == r.name {
                        continue;
                    } else if let Err(m) = self.record_column(&prefix, &name) {
                        return Err(fail(m));
                    } else if !carry.contains(&(prefix.clone(), name.clone())) {
                        carry.push((prefix, name));
                    }
                }
            }
        }
        Ok(carry)
    }

    fn record_column(&self, record: &str, column: &str) -> Result<(), String> {
        let Some(r) = self.records.iter().find(|r| r.name == record && !record.is_empty()) else {
            return Err(format!("'{record}.{column}' is not known; use 'file.' for a part of the file name, or the name of a record"));
        };
        let found = match &r.layout {
            Some(l) => l.columns.iter().any(|c| c.name == column),
            None => r.columns.iter().any(|c| c.name == column && c.output.is_some() && matches!(c.source, ColumnSource::File(_))),
        };
        found.then_some(()).ok_or_else(|| format!("record '{record}' has no column '{column}' that is in the file"))
    }

    fn file_check(&self, text: &str, mut sql: String) -> Result<FileCheck, String> {
        let mut last = Vec::new();
        // The totals are of the same kind as in this file, so names are looked up in the same way.
        let names = replace_last(&sql, |total| {
            last.push(total.to_string());
            total.to_string()
        })?;
        if !last.is_empty() && !self.name.as_ref().is_some_and(|n| n.is_dated()) {
            return Err("'last' is the load of an earlier day; write {biz_date} in 'name', so that the day of a file is known".to_string());
        }
        let mut record = None;
        let mut used = |name: &str| -> Result<(), String> {
            let i = self.records.iter().position(|r| r.name == name && !name.is_empty());
            let i = i.ok_or_else(|| format!("'{name}' is neither 'file' nor a kind of record"))?;
            match record.replace(i) {
                Some(old) if old != i => {
                    Err("it uses two kinds of records; write it into the 'check' column of one of them, or as the check of a trailer".to_string())
                }
                _ => Ok(()),
            }
        };
        for (prefix, name) in dotted_names(&names) {
            match prefix.as_str() {
                "file" => self.file_part(&name)?,
                p => used(p)?,
            }
        }
        for r in self.records.iter().filter(|r| !r.name.is_empty()) {
            let count = Regex::new(&format!(r"(?i)\bcount\(\s*{}\s*\)", r.name)).expect("valid regex");
            if count.is_match(&sql) {
                used(&r.name)?;
                sql = count.replace_all(&sql, "count(*)").into_owned();
            }
        }
        if record.is_none() && self.records.iter().any(|r| !r.name.is_empty()) {
            let names: Vec<_> = self.records.iter().map(|r| r.name.as_str()).collect();
            return Err(format!("say which kind of record, such as count({0}) or {0}.<column>; there are {1}", names[0], names.join(", ")));
        }
        let record = record.unwrap_or(0);
        if self.records[record].columns.is_empty() {
            return Err(format!("'{}' has no table of columns", self.records[record].name));
        }
        Ok(FileCheck { text: text.to_string(), record, sql })
    }

    /// What the reader is asked for: the columns of one kind of record in their order in its batches.
    pub fn read_columns(&self, record: usize) -> Vec<ReadColumn> {
        let r = &self.records[record];
        let mut out: Vec<ReadColumn> = Vec::new();
        let Some(layout) = &r.layout else {
            let by_place = matches!(self.body, FormatBody::Csv { has_header: false, .. });
            for c in &r.columns {
                let ColumnSource::File(header) = &c.source else { continue };
                let loaded = c.output.is_some().then(|| c.name.clone());
                match out.iter_mut().find(|o| o.name == *header && !by_place) {
                    Some(o) => o.seen_as.extend(loaded),
                    None if loaded.is_some() || by_place => {
                        let name = if r.name.is_empty() { header.clone() } else { full_name(&r.name, &c.name) };
                        out.push(ReadColumn { name, seen_as: loaded.into_iter().collect(), field_type: FieldType::String });
                    }
                    None => {}
                }
            }
            for (from, name) in &r.carry {
                let full = full_name(from, name);
                let (spec, _) = self.carried_column(from, name);
                out.push(ReadColumn { name: full.clone(), seen_as: vec![full], field_type: spec.field_type.clone() });
            }
            return out;
        };
        let column = |name: String, seen_as: String, c| ReadColumn { name, seen_as: vec![seen_as], field_type: fixed_column_spec(c, false).field_type };
        out.extend(layout.columns.iter().map(|c| column(full_name(&r.name, &c.name), c.name.clone(), c)));
        for (from, name) in &r.carry {
            let layouts = self.records.iter().filter(|r| r.name == *from).filter_map(|r| r.layout.as_ref());
            let c = layouts.flat_map(|l| &l.columns).find(|c| c.name == *name).expect("checked when the file was read");
            out.push(column(full_name(from, name), full_name(from, name), c));
        }
        out
    }

    /// A column of a kind of line in a CSV file that another kind uses: its type, before 'clean'.
    pub fn carried_column(&self, record: &str, column: &str) -> (&ColumnSpec, Option<&DatePattern>) {
        let r = self.records.iter().filter(|r| r.name == record).flat_map(|r| &r.columns);
        let o = r.filter(|c| c.name == column).find_map(|c| c.output.as_ref()).expect("checked when the file was read");
        (&o.spec, o.pattern.as_ref())
    }

    /// The headers that a CSV file must have, and those that it may have besides.
    pub fn headers(&self) -> (Vec<&str>, Vec<&str>) {
        let (mut needed, mut skipped) = (Vec::new(), Vec::new());
        for c in self.records.iter().flat_map(|r| &r.columns) {
            if let ColumnSource::File(h) = &c.source {
                if c.output.is_some() { &mut needed } else { &mut skipped }.push(h.as_str());
            }
        }
        (needed, skipped)
    }

    /// Every SQL expression, with the column it belongs to or the setting.
    pub fn expressions(&self) -> impl Iterator<Item = (&str, &str)> {
        let columns = self.records.iter().flat_map(|r| &r.columns).flat_map(|c| {
            let added = match &c.source {
                ColumnSource::Added(sql) => Some(sql),
                ColumnSource::File(_) => None,
            };
            added.into_iter().chain(&c.clean).chain(&c.check).map(|sql| (c.name.as_str(), sql.as_str()))
        });
        let check = self.check.iter().map(|c| ("check", c.sql.as_str()));
        columns.chain(check).chain(self.warn.iter().map(|c| ("warn", c.sql.as_str())))
    }

    /// The files behind `code('…', x)`.
    pub fn code_tables(&self) -> Vec<String> {
        static CODE: OnceLock<Regex> = OnceLock::new();
        let code = CODE.get_or_init(|| Regex::new(r"(?i)\bcode\s*\(\s*'([^']*)'").expect("valid regex"));
        let mut out: Vec<String> =
            self.expressions().flat_map(|(_, sql)| code.captures_iter(sql)).filter_map(|c| code_table_path(&c[1]).ok()).collect();
        out.sort();
        out.dedup();
        out
    }

    /// Things that are allowed but deserve a second look.
    pub fn remarks(&self) -> Vec<String> {
        let constant = |sql: &str| {
            let t = sql.trim_start_matches(['-', '(', ' ']);
            t.starts_with('\'') || t.starts_with(|c: char| c.is_ascii_digit()) || t.to_ascii_lowercase().starts_with("date '")
        };
        let columns = self.records.iter().flat_map(|r| &r.columns);
        let bare = columns.filter(|c| c.note.is_empty() && matches!(&c.source, ColumnSource::Added(s) if constant(s)));
        bare.map(|c| format!("{}: column '{}' always has the same value; say why in 'note'", self.path, c.name)).collect()
    }
}

/// Where the table of `code('<name>', x)` is, from the project's directory.
pub fn code_table_path(name: &str) -> Result<String, String> {
    let plain = !name.is_empty() && name.chars().all(|c| c.is_alphanumeric() || c == '_' || c == '-');
    plain.then(|| format!("codes/{name}.csv")).ok_or_else(|| format!("code('{name}', …): the name of a table has only letters, digits, _ and -"))
}

pub(crate) fn common_functions(defaults: &ProjectDefaults) -> Result<HashMap<String, FnDef>, IrError> {
    let text = match fs::read_to_string(defaults.root.join(COMMON)) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(HashMap::new()),
        Err(e) => return Err(invalid(COMMON, &format!("cannot read it: {e}"))),
    };
    let doc = parse_pipe_md(&text).map_err(|e| invalid(COMMON, &e.to_string()))?;
    let functions = parse_functions(&doc).map_err(|e| invalid(COMMON, &e.to_string()))?;
    if doc.blocks.iter().any(|b| b.kind != BlockKind::Fn) || !doc.tables.is_empty() {
        return Err(invalid(COMMON, "it only holds functions, each in a ~~~~toml fn block"));
    }
    if functions.len() < doc.blocks.len() {
        return Err(invalid(COMMON, "two functions have the same name"));
    }
    Ok(functions)
}

fn join(folder: &str, file: &str) -> String {
    if folder.is_empty() { file.to_string() } else { format!("{folder}/{file}") }
}

fn is_digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

fn check_settings(set: &DocumentMut, fixed: bool, path: &str) -> Result<(), IrError> {
    const BOTH: &[&str] = &["name", "parts", "format", "encoding", "check", "warn", "allow_empty"];
    let own: &[&str] = if fixed { &["record_end", "record_length", "record_type", "records"] } else { &["delimiter", "quote", "has_header", "skip_lines", "keep_text", "record_type", "records"] };
    for (key, _) in set.iter() {
        if ["connection", "table", "keys"].contains(&key) {
            return Err(invalid(path, &format!("'{key}' belongs in the sink.db of a pipeline; a format file only describes reading")));
        }
        if !BOTH.contains(&key) && !own.contains(&key) {
            let kind = if fixed { "fixed" } else { "csv" };
            let all = [BOTH, own].concat().join(", ");
            return Err(invalid(path, &format!("unknown setting '{key}'; a format file for {kind} has: {all}")));
        }
    }
    Ok(())
}

fn records(
    set: &DocumentMut,
    doc: &PipeDocument,
    fixed: bool,
    path: &str,
    defaults: &ProjectDefaults,
    functions: &HashMap<String, FnDef>,
) -> Result<Vec<FormatRecord>, IrError> {
    let table = |name: &str| -> Result<Option<&AnchoredTable>, IrError> {
        let mut found = doc.tables.iter().filter(|t| t.key == name);
        let first = found.next();
        match found.next() {
            Some(t) => Err(invalid(path, &format!("line {}: a second table of the same columns", t.span.start_line))),
            None => Ok(first),
        }
    };
    let mut out = Vec::new();
    if let Some(kinds) = set.get("records") {
        let kinds = kinds.as_table_like().ok_or_else(|| invalid(path, "write each kind of record as [records.<name>]"))?;
        for (name, item) in kinds.iter() {
            let whose = format!("{path}, [records.{name}]");
            let t: &dyn TableLike = item.as_table_like().ok_or_else(|| invalid(&whose, "must be a table"))?;
            if let Some((k, _)) = t.iter().find(|(k, _)| !["when", "check"].contains(k)) {
                return Err(invalid(&whose, &format!("unknown setting '{k}'; a record has: when, check")));
            }
            let plain = name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
            if !plain || ["reject", "file", "last"].contains(&name) {
                return Err(invalid(&whose, "use small letters, digits and _ for the name of a record; 'reject', 'file' and 'last' are taken"));
            }
            let totals = str_list(t.get("check"), "check", &whose)?
                .iter()
                .map(|c| parse_record_check(c).map_err(|m| invalid(&whose, &m)))
                .collect::<Result<Vec<_>, _>>()?;
            let columns = table(name)?;
            if columns.is_none() && !totals.is_empty() {
                return Err(invalid(&whose, &format!("'check' needs the table #### Columns: `{name}`")));
            }
            let mut r = match columns {
                Some(t) => record(name, t, fixed, path, defaults, functions)?,
                None => FormatRecord { name: name.to_string(), when: vec![], layout: None, totals: vec![], columns: vec![], carry: vec![] },
            };
            r.when = record_type_values(t.get("when"));
            if r.when.is_empty() || r.when.iter().any(String::is_empty) {
                return Err(invalid(&whose, "'when' must hold the record type, such as \"1\""));
            }
            r.totals = totals;
            out.push(r);
        }
        for n in out.iter().flat_map(|r: &FormatRecord| r.totals.iter().filter_map(|c| c.record.as_ref())) {
            if !out.iter().any(|r| r.name == *n) {
                return Err(invalid(path, &format!("a check mentions '{n}', but there is no [records.{n}]")));
            }
        }
        if out.iter().all(|r| r.columns.is_empty()) {
            return Err(invalid(path, "no kind of record has a table #### Columns: `<name>`"));
        }
    } else {
        let t = table("")?.ok_or_else(|| invalid(path, "the table of columns is missing; write it under the heading #### Columns"))?;
        out.push(record("", t, fixed, path, defaults, functions)?);
    }
    if let Some(t) = doc.tables.iter().find(|t| !out.iter().any(|r| r.name == t.key)) {
        let m = if t.key.is_empty() { "each kind of record needs its own heading, such as #### Columns: `detail`".to_string() } else { format!("there is no [records.{}]", t.key) };
        return Err(invalid(path, &format!("line {}: {m}", t.span.start_line)));
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn record(
    name: &str,
    table: &AnchoredTable,
    fixed: bool,
    path: &str,
    defaults: &ProjectDefaults,
    functions: &HashMap<String, FnDef>,
) -> Result<FormatRecord, IrError> {
    const HEADERS: &[&str] = &["column", "layout", "type", "from", "clean", "check", "note"];
    let whose = if name.is_empty() { path.to_string() } else { format!("{path}, Columns: `{name}`") };
    let fail = |m: String| invalid(&whose, &m);
    let t = &table.table;
    for (i, h) in t.headers.iter().enumerate() {
        if !HEADERS.contains(&h.as_str()) {
            return Err(fail(format!("unknown heading '{h}' in the table; there are {}", HEADERS.join(", "))));
        }
        if t.headers[..i].contains(h) {
            return Err(fail(format!("the table has two columns '{h}'")));
        }
    }
    if t.col_index("column").is_none() || (fixed && t.col_index("layout").is_none()) || (!fixed && t.col_index("type").is_none()) {
        let needs = if fixed { "'column' and 'layout'" } else { "'column' and 'type'" };
        return Err(fail(format!("the table needs {needs}")));
    }
    if !fixed && t.col_index("layout").is_some() {
        return Err(fail("'layout' is for fixed-width files; a CSV file has only 'type'".to_string()));
    }
    let cell = |row: &[Option<String>], head: &str| -> Option<String> {
        let i = t.col_index(head)?;
        // `NULL` is a value of SQL here, not an empty cell.
        Some(row.get(i)?.as_deref().unwrap_or("NULL").trim().to_string()).filter(|c| !c.is_empty())
    };

    let mut layouts = Vec::new();
    // The columns of an item, by the list that holds them.
    let mut items: Vec<(String, Vec<(String, String)>)> = Vec::new();
    let mut columns: Vec<FormatColumn> = Vec::new();
    for row in &t.rows {
        let column = cell(row, "column").ok_or_else(|| fail("a row has no name in 'column'".to_string()))?;
        let fail = |m: String| fail(format!("column '{column}': {m}"));
        let (layout, kind, from) = (cell(row, "layout"), cell(row, "type"), cell(row, "from"));
        if let (true, Some((list, own))) = (fixed, column.split_once('.')) {
            let Some(l) = layout.clone().filter(|_| kind.is_none() && from.is_none() && cell(row, "clean").is_none() && cell(row, "check").is_none()) else {
                return Err(fail(format!("a column of an item has only 'layout' and 'note'; to clean or check the items, read them as rows with rows = \"{list}\" in source.file")));
            };
            if !layouts.iter().any(|(n, l): &(String, String)| n == list && l.starts_with("list")) {
                return Err(fail(format!("write '{list}' before it, with a layout such as list(item_count, 50)")));
            }
            match items.iter_mut().find(|(n, _)| n == list) {
                Some((_, all)) => all.push((own.to_string(), l)),
                None => items.push((list.to_string(), vec![(own.to_string(), l)])),
            }
            continue;
        }
        let skip = if fixed { layout.as_deref().is_some_and(|l| l.starts_with("skip")) } else { kind.as_deref() == Some("skip") };
        let source = match &from {
            None if fixed && layout.is_none() => return Err(fail("give 'layout' for a column of the file, or 'from' for an added one".to_string())),
            None => ColumnSource::File(column.clone()),
            Some(_) if layout.is_some() => return Err(fail("a column has 'layout' or 'from', not both".to_string())),
            Some(f) => match quoted_name(f).filter(|_| !fixed) {
                Some(header) => ColumnSource::File(header),
                None => ColumnSource::Added(f.clone()),
            },
        };
        if let Some(l) = &layout {
            layouts.push((column.clone(), l.clone()));
        }
        let (clean, check) = (cell(row, "clean"), cell(row, "check"));
        let write_out = |sql: String| inline_functions(&sql, functions).map_err(|e| fail(e.to_string()));
        let source = match source {
            ColumnSource::Added(sql) => ColumnSource::Added(write_out(sql)?),
            s => s,
        };
        let check_text = check.clone().unwrap_or_default();
        let (clean, check) = (clean.map(write_out).transpose()?, check.map(write_out).transpose()?);
        if skip {
            if from.is_some() || clean.is_some() || check.is_some() || (fixed && kind.is_some()) {
                return Err(fail("it is skipped, so it cannot have 'type', 'from', 'clean' or 'check'".to_string()));
            }
        } else if columns.iter().any(|c| c.output.is_some() && c.name.eq_ignore_ascii_case(&column)) {
            return Err(fail("the name appears twice".to_string()));
        }
        // `$` in a text may be the end of a pattern.
        if clean.iter().chain(&check).any(|c| c.split('\'').step_by(2).any(|t| t.contains('$'))) {
            return Err(fail("a format file has no parameters; use file.<part> for a part of the file name".to_string()));
        }
        let output = match &kind {
            _ if skip => None,
            Some(k) => {
                let (spec, pattern) = parse_typed(&column, k, defaults.nullable).map_err(|m| self::invalid(&whose, &m))?;
                Some(ColumnOutput { spec, pattern, keep_text: false })
            }
            None if layout.is_some() => None,
            None => return Err(fail("'type' is empty".to_string())),
        };
        columns.push(FormatColumn { name: column, source, output, clean, check, check_text, note: cell(row, "note").unwrap_or_default() });
    }
    let layout = match fixed {
        false => None,
        true => {
            let mut each = HashMap::new();
            for (list, columns) in items {
                let mut item = parse_fixed_columns(&columns).map_err(|m| fail(format!("an item of '{list}': {m}")))?;
                for c in item.columns.iter_mut().filter(|c| c.kind.is_text()) {
                    c.null = NullRule::Blank;
                }
                each.insert(list, item);
            }
            let mut l = parse_with_items(&layouts, &each).map_err(fail)?;
            for c in &mut l.columns {
                if c.kind.is_text() {
                    c.null = NullRule::Blank;
                }
                let own = columns.iter_mut().find(|o| o.name == c.name && matches!(&o.source, ColumnSource::File(_)));
                if let Some(own @ FormatColumn { output: None, .. }) = own {
                    own.output = Some(ColumnOutput { spec: fixed_column_spec(c, false), pattern: None, keep_text: false });
                }
            }
            Some(l)
        }
    };
    if columns.iter().all(|c| c.output.is_none()) {
        return Err(fail("every column is skipped".to_string()));
    }
    Ok(FormatRecord { name: name.to_string(), when: Vec::new(), layout, totals: Vec::new(), columns, carry: Vec::new() })
}

/// `"Cust No"`: a header, not an expression.
fn quoted_name(text: &str) -> Option<String> {
    let inside = text.strip_prefix('"')?.strip_suffix('"')?;
    (!inside.is_empty() && !inside.replace("\"\"", "").contains('"')).then(|| inside.replace("\"\"", "\""))
}

/// The columns of all versions: the newest order first, then what only older versions have.
fn outputs(versions: &[FormatFile]) -> Result<Vec<FormatOutput>, String> {
    let mut out: Vec<FormatOutput> = Vec::new();
    for v in versions.iter().rev() {
        for r in v.records.iter().filter(|r| !r.columns.is_empty()) {
            if !out.iter().any(|o| o.name == r.name) {
                out.push(FormatOutput { name: r.name.clone(), schema: Vec::new() });
            }
        }
    }
    if out.len() > 1 && out.iter().any(|o| o.name.is_empty()) {
        return Err("one version has kinds of records and another has none; make it a format with another name".to_string());
    }
    for o in &mut out {
        let found: Vec<Vec<&ColumnSpec>> = versions
            .iter()
            .rev()
            .map(|v| {
                let r = v.records.iter().filter(|r| r.name == o.name);
                r.flat_map(|r| &r.columns).filter_map(|c| c.output.as_ref().map(|t| &t.spec)).collect()
            })
            .collect();
        o.schema = merged(&found)?;
    }
    Ok(out)
}

/// The columns of all versions, given the newest first.
fn merged(found: &[Vec<&ColumnSpec>]) -> Result<Vec<ColumnSpec>, String> {
    let mut schema: Vec<ColumnSpec> = Vec::new();
    for (i, columns) in found.iter().enumerate() {
        for c in columns {
            match schema.iter_mut().find(|s| s.name.eq_ignore_ascii_case(&c.name)) {
                None => schema.push(ColumnSpec { nullable: c.nullable || i > 0, ..(*c).clone() }),
                Some(s) => {
                    s.field_type = wider(&s.field_type, &c.field_type).ok_or_else(|| {
                        format!(
                            "column '{}' is {} in one version and {} in another; bring them to one type with 'clean', or use a new name",
                            c.name, s.field_type.to_sql_type(), c.field_type.to_sql_type()
                        )
                    })?;
                    s.nullable |= c.nullable;
                    s.pii |= c.pii;
                }
            }
        }
    }
    for s in &mut schema {
        s.nullable |= found.iter().any(|v| !v.iter().any(|c| c.name.eq_ignore_ascii_case(&s.name)));
    }
    Ok(schema)
}

/// A type that holds the values of both.
fn wider(a: &FieldType, b: &FieldType) -> Option<FieldType> {
    let digits = |t: &FieldType| match t {
        FieldType::Int64 => Some((19, 0)),
        FieldType::Decimal { precision, scale } => Some((*precision as i16 - *scale as i16, *scale)),
        _ => None,
    };
    if a == b {
        return Some(a.clone());
    }
    let ((wa, sa), (wb, sb)) = (digits(a)?, digits(b)?);
    let (whole, scale) = (wa.max(wb), sa.max(sb));
    let precision = whole + scale as i16;
    (precision <= 38).then_some(FieldType::Decimal { precision: precision as u8, scale })
}

/// The names with a dot in an SQL expression, such as `file.region`, without repeats.
pub fn dotted_names(sql: &str) -> Vec<(String, String)> {
    let mut found = Vec::new();
    replace_dotted_names(sql, |prefix, name| {
        let pair = (prefix.to_string(), name.to_string());
        if !found.contains(&pair) {
            found.push(pair);
        }
        None
    });
    found
}

/// Replace the totals of the load before: `with` is given `count(*)` for `last.count` and
/// `sum(balance)` for `last.sum(balance)`.
pub fn replace_last(sql: &str, mut with: impl FnMut(&str) -> String) -> Result<String, String> {
    let mut out = String::with_capacity(sql.len());
    let mut rest = sql;
    let word = |s: &str| s.find(|c: char| !(c.is_alphanumeric() || c == '_')).unwrap_or(s.len());
    while let Some(c) = rest.chars().next() {
        let mut take = c.len_utf8();
        if c == '\'' || c == '"' {
            take = rest[1..].find(c).map_or(rest.len(), |end| end + 2);
        } else if word(rest) > 0 {
            take = word(rest);
            if let (true, Some(after)) = (rest[..take].eq_ignore_ascii_case("last"), rest[take..].strip_prefix('.')) {
                let name = &after[..word(after)];
                let arguments = &after[name.len()..];
                if arguments.starts_with('(') {
                    let end = closing(arguments).ok_or_else(|| format!("a bracket of last.{name}( is not closed"))?;
                    out += &with(&after[..name.len() + end + 1]);
                    rest = &arguments[end + 1..];
                } else if name.eq_ignore_ascii_case("count") {
                    out += &with("count(*)");
                    rest = arguments;
                } else {
                    return Err(format!("write last.count or a total such as last.sum({})", if name.is_empty() { "amount" } else { name }));
                }
                continue;
            }
        }
        out += &rest[..take];
        rest = &rest[take..];
    }
    Ok(out)
}

/// Where the bracket that `text` starts with is closed.
fn closing(text: &str) -> Option<usize> {
    let (mut depth, mut quote) = (0, None);
    for (i, c) in text.char_indices() {
        match (quote, c) {
            (Some(q), _) => quote = Some(q).filter(|q| *q != c),
            (None, '\'' | '"') => quote = Some(c),
            (None, '(') => depth += 1,
            (None, ')') if depth == 1 => return Some(i),
            (None, ')') => depth -= 1,
            _ => {}
        }
    }
    None
}

/// Replace names such as `file.region`; `None` leaves one as it is. Texts in quotes stay untouched.
pub fn replace_dotted_names(sql: &str, mut with: impl FnMut(&str, &str) -> Option<String>) -> String {
    let word = |s: &str| {
        let n = s.find(|c: char| !(c.is_alphanumeric() || c == '_')).unwrap_or(s.len());
        n * !s.starts_with(|c: char| c.is_ascii_digit()) as usize
    };
    let mut out = String::with_capacity(sql.len());
    let mut rest = sql;
    while let Some(c) = rest.chars().next() {
        let mut take = c.len_utf8();
        if c == '\'' || c == '"' {
            take = rest[1..].find(c).map_or(rest.len(), |end| end + 2);
        } else if c.is_ascii_digit() {
            // `1.5` and `1e5` are numbers.
            take = rest.find(|c: char| !(c.is_ascii_alphanumeric() || c == '.')).unwrap_or(rest.len());
        } else if word(rest) > 0 {
            take = word(rest);
            let after = rest[take..].strip_prefix('.').unwrap_or("");
            let n = word(after);
            let call = after[n..].trim_start().starts_with('(');
            if n > 0 && !call {
                let new = with(&rest[..take].to_ascii_lowercase(), &after[..n]);
                take += 1 + n;
                out += new.as_deref().unwrap_or(&rest[..take]);
                rest = &rest[take..];
                continue;
            }
        }
        out += &rest[..take];
        rest = &rest[take..];
    }
    out
}

/// The `format_file` setting of a node.
pub(crate) fn format_file(item: Option<&Item>, stage: &str) -> Result<Option<String>, IrError> {
    match item {
        None => Ok(None),
        Some(_) => match opt_str(item) {
            None => Err(invalid(stage, "'format_file' is not filled in")),
            p => Ok(p),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> Result<FormatFile, String> {
        FormatFile::parse(text, "x.format.md", None, &ProjectDefaults::default()).map_err(|e| e.to_string())
    }

    fn csv(settings: &str, rows: &str) -> Result<FormatFile, String> {
        parse(&format!("~~~~toml format\nname = \"cust_{{region}}_{{biz_date}}.csv\"\n{settings}\n~~~~\n\n#### Columns\n\n| column | type | from | clean | check | note |\n|---|---|---|---|---|---|\n{rows}\n"))
    }

    fn day(s: &str) -> NaiveDate {
        s.parse().unwrap()
    }

    #[test]
    fn the_totals_of_the_load_before() {
        let mut found = Vec::new();
        let sql = replace_last("count(*) >= 0.7 * last.count and 'last.x' <> \"last.y\" and last.sum(case when a = ')' then 1 end) > blast.b", |t| {
            found.push(t.to_string());
            "1".to_string()
        });
        assert_eq!(sql.unwrap(), "count(*) >= 0.7 * 1 and 'last.x' <> \"last.y\" and 1 > blast.b");
        assert_eq!(found, ["count(*)", "sum(case when a = ')' then 1 end)"]);
        for bad in ["last.amount > 1", "last.sum(x > 1"] {
            assert!(replace_last(bad, |t| t.to_string()).is_err(), "{bad}");
        }
        let n = FileName::parse("cust_{region}_{biz_date}_{part}.csv").unwrap();
        let (series, day) = n.series("cust_HK_20261226_1.csv.gz").unwrap();
        assert_eq!((series.as_str(), day.to_string().as_str()), ("cust_HK_{biz_date}_{part}.csv", "2026-12-26"));
    }

    #[test]
    fn names_the_group_and_the_marker_of_a_piece() {
        for (name, file, group, marker) in [
            ("cust_{biz_date}_{part}.csv", "cust_20261226_HK.csv", "cust_20261226_*.csv", "cust_20261226.done"),
            ("cust_{biz_date}_{part}.csv", "cust_20261226_HK.csv.gz", "cust_20261226_*.csv", "cust_20261226.done"),
            ("{part}-cust-{biz_date}.csv.gz", "1-cust-20261226.csv.gz", "*-cust-20261226.csv.gz", "cust-20261226.done"),
            ("CUST.{part}.D{biz_date}", "CUST.HK.D20261226", "CUST.*.D20261226", "CUST.D20261226.done"),
            ("cust{part}.{biz_date}.v1.txt", "custA.20261226.v1.txt", "cust*.20261226.v1.txt", "cust.20261226.v1.done"),
        ] {
            let n = FileName::parse(name).unwrap();
            assert_eq!(n.piece(file).unwrap().group, group);
            assert_eq!(n.marker(file).as_deref(), Some(marker));
            assert!(n.marker_text().unwrap().ends_with(".done"));
        }
    }

    #[test]
    fn names_are_taken_apart() {
        let n = FileName::parse("cust_{region}_{biz_date}.csv").unwrap();
        let text = |s: &str| PartValue::Text(s.to_string());
        let got = n.read("cust_NEW_KLN_20261226.csv").unwrap();
        assert_eq!(got, [("region".to_string(), text("NEW_KLN")), ("biz_date".to_string(), PartValue::Date(day("2026-12-26")))]);
        assert!(n.read("cust_HK_2026-12-26.csv.gz").is_some());
        for other in ["cust_HK_20261326.csv", "cust_20261226.csv", "acct_HK_20261226.csv", "cust_HK_20261226.csv.bak"] {
            assert!(n.read(other).is_none(), "{other}");
        }
        let n = FileName::parse("a{biz_date:yyMMdd}.txt").unwrap();
        assert_eq!(n.read("a261226.txt").unwrap()[0].1, PartValue::Date(day("2026-12-26")));
        for bad in ["", "a/{x}.csv", "{a}{b}.csv", "{a.csv", "{A}.csv", "{name}.csv", "{a}_{a}.csv", "{part:x}.csv", "{d:qq}.csv"] {
            assert!(FileName::parse(bad).is_err(), "{bad}");
        }
        assert_eq!(text("O'Neil").sql(), "'O''Neil'");
    }

    #[test]
    fn columns_come_from_the_file_or_are_added() {
        let f = csv(
            "check = [\"count(*) > 0\"]\nwarn = [\"sum(bal) < 9\"]",
            "| id | string! | \"Cust No\" | upper(id) | length(id) = 8 | |\n| bal | decimal(9, 2)? | | | | |\n| f | skip | | | | |\n\
             | region | string! | file.region | | | |\n| sys | string! | 'CBS' | | | |",
        )
        .unwrap();
        let c = &f.records[0].columns;
        assert_eq!(c[0].source, ColumnSource::File("Cust No".to_string()));
        assert_eq!(c[1].source, ColumnSource::File("bal".to_string()));
        assert!(c[2].output.is_none());
        assert_eq!(c[3].source, ColumnSource::Added("file.region".to_string()));
        assert_eq!((f.check.len(), f.warn.len()), (1, 1));
        assert_eq!(f.remarks().len(), 1, "only the constant has no reason");
    }

    #[test]
    fn mistakes_are_named() {
        for (settings, rows, why) in [
            ("", "| a | string | file.regio | | | |", "column 'a', from: there is no 'file.regio'; there are file.region, file.biz_date"),
            ("", "| a | string | | | x.b > 1 | |", "'x.b' is not known"),
            ("", "| a | money | | | | |", "column 'a'"),
            ("", "| a | | | | | |", "'type' is empty"),
            ("", "| a | skip | | upper(a) | | |", "it is skipped"),
            ("", "| a | string | | | | |\n| A | string | | | | |", "appears twice"),
            ("", "| a | string | | $x | | |", "no parameters"),
            ("table = \"x\"", "| a | string | | | | |", "belongs in the sink.db"),
            ("encodig = \"big5\"", "| a | string | | | | |", "unknown setting 'encodig'"),
            ("record_length = 3", "| a | string | | | | |", "unknown setting 'record_length'"),
            ("check = [\"count(*) > last.a\"]", "| a | string | | | | |", "write last.count or a total"),
        ] {
            let e = csv(settings, rows).unwrap_err();
            assert!(e.contains(why), "{why}: {e}");
        }
        assert!(parse("#### Columns\n\n| column | type |\n|---|---|\n| a | string |\n").unwrap_err().contains("one ~~~~toml format block"));
        assert!(parse("~~~~toml format\n~~~~\n").unwrap_err().contains("table of columns is missing"));
        assert!(parse("~~~~toml format\n~~~~\n#### Columns\n\n| colum | type |\n|---|---|\n| a | string |\n").unwrap_err().contains("unknown heading 'colum'"));
        assert!(parse("~~~~toml node\n~~~~\n").unwrap_err().contains("does not belong in a format file"));
    }

    const PAYMENT: &str = "~~~~toml format\nname = \"pay_{biz_date}.dat\"\nformat = \"fixed\"\nrecord_length = 12\nrecord_type = \"1:1\"\n\
        check = [\"file.biz_date = header.day\", \"count(detail) > 0\"]\n[records.header]\nwhen = \"0\"\n[records.detail]\nwhen = \"1\"\n\
        [records.trailer]\nwhen = \"9\"\ncheck = [\"n = count(detail)\"]\n~~~~\n\n\
        #### Columns: `header`\n\n| column | layout |\n|---|---|\n| t | skip(1) |\n| day | date(yyyyMMdd) |\n| f | skip(3) |\n\n\
        #### Columns: `detail`\n\n| column | layout | type | from |\n|---|---|---|---|\n| t | skip(1) | | |\n| id | string(5) | | |\n\
        | amt | packed(11, 2) | | |\n| day | | date! | header.day |\n\n\
        #### Columns: `trailer`\n\n| column | layout |\n|---|---|\n| t | skip(1) |\n| n | int(11) |\n";

    #[test]
    fn kinds_of_records() {
        let f = parse(PAYMENT).unwrap();
        assert_eq!(f.records[1].carry, [("header".to_string(), "day".to_string())]);
        let types: Vec<_> = f.records[1].columns.iter().filter_map(|c| c.output.as_ref()).map(|o| (&*o.spec.name, o.spec.nullable)).collect();
        assert_eq!(types, [("id", true), ("amt", false), ("day", false)]);
        assert_eq!((f.check[0].record, f.check[1].record, f.check[1].sql.as_str()), (0, 1, "count(*) > 0"));
        for (from, to, why) in [
            ("record_length = 12", "record_length = 13", "record_length = 13, but the columns of 'header' take 12 bytes"),
            ("| header.day |", "| header.dag |", "record 'header' has no column 'dag'"),
            ("\"count(detail) > 0\"", "\"count(*) > 0\"", "say which kind of record"),
            ("\"count(detail) > 0\"", "\"detail.id = header.day\"", "two kinds of records"),
            ("n = count(detail)", "n = count(details)", "no [records.details]"),
            ("record_type = \"1:1\"\n", "", "go together"),
            ("#### Columns: `trailer`", "#### Columns: `tail`", "needs the table"),
        ] {
            let e = parse(&PAYMENT.replace(from, to)).unwrap_err();
            assert!(e.contains(why), "{why}: {e}");
        }
    }

    #[test]
    fn versions_follow_the_date_of_the_file() {
        let dir = std::env::temp_dir().join(format!("clearpipe-format-{}", std::process::id()));
        fs::create_dir_all(dir.join("formats")).unwrap();
        let write = |file: &str, name: &str, rows: &str| {
            let text = format!("~~~~toml format\nname = \"{name}\"\n~~~~\n\n#### Columns\n\n| column | type |\n|---|---|\n{rows}\n");
            fs::write(dir.join("formats").join(file), text).unwrap();
        };
        write("c.format.md", "c_{biz_date}.csv", "| id | int! |\n| old | string! |\n| amt | decimal(9, 2)! |");
        write("c.20270401.format.md", "c_{biz_date}.csv", "| id | int! |\n| amt | decimal(10, 4)! |\n| new | string! |");
        write("c.old.format.md", "x.csv", "| id | string! |");
        let defaults = ProjectDefaults { root: dir.clone(), ..ProjectDefaults::default() };
        let f = FormatFiles::load("formats/c.format.md", &defaults, "s").unwrap();
        let schema: Vec<_> = f.outputs[0].schema.iter().map(|c| (&*c.name, c.field_type.to_sql_type(), c.nullable)).collect();
        assert_eq!(
            schema,
            [("id", "BIGINT".into(), false), ("amt", "DECIMAL(11, 4)".into(), false), ("new", "VARCHAR".into(), true), ("old", "VARCHAR".into(), true)]
        );
        let version = |file: &str, d: Option<&str>| f.choose(file, d.map(day)).map(|(v, _)| v.path.clone());
        assert_eq!(version("c_20270331.csv", None).unwrap(), "formats/c.format.md");
        assert_eq!(version("c_20270401.csv", Some("2026-01-01")).unwrap(), "formats/c.20270401.format.md");
        assert!(version("d_20270401.csv", None).unwrap_err().contains("does not fit the name"));
        write("c.20280101.format.md", "c.csv", "| id | string! |");
        assert!(FormatFiles::load("formats/c.format.md", &defaults, "s").unwrap_err().to_string().contains("column 'id' is"));
        write("c.20280101.format.md", "c.csv", "| id | int! |");
        let f = FormatFiles::load("formats/c.format.md", &defaults, "s").unwrap();
        assert!(f.choose("c.csv", None).unwrap_err().contains("no {biz_date}"));
        assert!(f.choose("c.csv", Some(day("2028-01-01"))).is_ok());
        assert!(f.choose("c_20280101.csv", None).unwrap_err().contains("'formats/c.20280101.format.md' applies"));
        fs::rename(dir.join("formats/c.20280101.format.md"), dir.join("formats/c.2028-01-01.format.md")).unwrap();
        assert!(FormatFiles::load("formats/c.format.md", &defaults, "s").unwrap_err().to_string().contains("YYYYMMDD"));
        for bad in ["../c.format.md", "/c.format.md", "formats/c.md", "formats/none.format.md", "formats/c.20270401.format.md"] {
            assert!(FormatFiles::load(bad, &defaults, "s").is_err(), "{bad}");
        }
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn dotted_names_leave_texts_and_numbers_alone() {
        let new = replace_dotted_names("file.a || 'file.b' || \"file.c\" || 1.5 || Header.D || f(x.y)", |p, n| Some(format!("<{p}:{n}>")));
        assert_eq!(new, "<file:a> || 'file.b' || \"file.c\" || 1.5 || <header:D> || f(<x:y>)");
        assert_eq!(wider(&FieldType::Int64, &FieldType::Decimal { precision: 9, scale: 2 }), Some(FieldType::Decimal { precision: 21, scale: 2 }));
        assert_eq!(wider(&FieldType::String, &FieldType::Int64), None);
    }
}
