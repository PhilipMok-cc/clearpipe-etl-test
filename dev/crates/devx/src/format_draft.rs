//! Drafts of format files, from a COBOL copybook, a DataStage schema file or a sample of a CSV
//! file. What the source does not say is put to the person as a remark, not guessed silently.

use anyhow::{bail, Context, Result};
use connectors::copybook::{CopybookCondition, CopybookField, CopybookLayout};
use connectors::parse_copybook;
use ir::fixed::{FixedColumn, FixedKind, NullRule};
use ir::schema::FieldType;
use ir::schema_file::{parse_schema_file, CsvColumn, FixedFromSchema, RecordEnd};
use pipemd::{parse_format_md, AnchoredTable};

pub use crate::format_sample::{date_in, from_csv, read_with, ReadWith};

const HEADS: [&str; 7] = ["column", "layout", "type", "from", "clean", "check", "note"];

/// One row of the table of columns; the cells are in the order of [`HEADS`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DraftColumn {
    pub column: String,
    pub layout: String,
    pub kind: String,
    pub from: String,
    pub clean: String,
    pub check: String,
    pub note: String,
}

impl DraftColumn {
    fn cells(&self) -> [&str; 7] {
        [&self.column, &self.layout, &self.kind, &self.from, &self.clean, &self.check, &self.note]
    }

    /// The header in the file, or the column's own name.
    pub(crate) fn header(&self) -> &str {
        self.from.strip_prefix('"').and_then(|f| f.strip_suffix('"')).unwrap_or(&self.column)
    }

    fn is_added(&self) -> bool {
        self.layout.is_empty() && !self.from.is_empty() && !self.from.starts_with('"')
    }

    pub(crate) fn add_note(&mut self, note: &str) {
        if !self.note.is_empty() {
            self.note += "; ";
        }
        self.note += note;
    }
}

#[derive(Debug, Clone, Default)]
pub struct DraftRecord {
    /// Empty when the file has one kind of record.
    pub name: String,
    pub when: String,
    pub columns: Vec<DraftColumn>,
}

#[derive(Debug, Clone, Default)]
pub struct Draft {
    pub title: String,
    /// Where it was made from.
    pub source: String,
    /// Lines of the `~~~~toml format` block.
    pub settings: Vec<String>,
    pub records: Vec<DraftRecord>,
    /// What a person has to look at.
    pub remarks: Vec<String>,
    /// The first rows of the sample, where there is one.
    pub sample: Vec<Vec<String>>,
}

impl Draft {
    pub fn render(&self) -> String {
        let mut out = format!("# {}\n\n{}\n\n~~~~toml format\n", self.title, self.source);
        for s in &self.settings {
            out += &format!("{s}\n");
        }
        for r in self.records.iter().filter(|r| !r.name.is_empty()) {
            out += &format!("\n[records.{}]\nwhen = {}\n", r.name, toml_text(&r.when));
        }
        out += "~~~~\n";
        for r in &self.records {
            out += &match r.name.is_empty() {
                true => "\n#### Columns\n\n".to_string(),
                false => format!("\n#### Columns: `{}`\n\n", r.name),
            };
            out += &table(&r.columns);
        }
        out
    }
}

pub(crate) fn toml_text(s: &str) -> String {
    format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\"").replace('\t', "\\t"))
}

/// The table, with the headings that some row uses and those that a person usually fills in.
fn table(columns: &[DraftColumn]) -> String {
    let fixed = columns.iter().any(|c| !c.layout.is_empty());
    let shown: Vec<usize> = (0..HEADS.len())
        .filter(|&i| match HEADS[i] {
            "column" | "clean" | "check" | "note" => true,
            "layout" => fixed,
            "type" if !fixed => true,
            _ => columns.iter().any(|c| !c.cells()[i].is_empty()),
        })
        .collect();
    let mut rows = vec![shown.iter().map(|&i| HEADS[i].to_string()).collect::<Vec<_>>()];
    rows.extend(columns.iter().map(|c| shown.iter().map(|&i| c.cells()[i].replace('|', "\\|").replace('\n', " ")).collect()));
    // Chinese characters take the room of two.
    let wide = |s: &str| s.chars().map(|c| if c.is_ascii() { 1 } else { 2 }).sum::<usize>();
    let widths: Vec<usize> = (0..shown.len()).map(|i| rows.iter().map(|r| wide(&r[i])).max().unwrap_or(0).max(3)).collect();
    let mut out = String::new();
    for (n, r) in rows.iter().enumerate() {
        for (cell, w) in r.iter().zip(&widths) {
            out += &format!("| {cell}{} ", " ".repeat(w - wide(cell)));
        }
        out += "|\n";
        if n == 0 {
            out += &widths.iter().map(|w| format!("| {} ", "-".repeat(*w))).collect::<String>();
            out += "|\n";
        }
    }
    out
}

/// A name that a record or a format may have.
pub fn plain_name(text: &str) -> String {
    let mut out = String::new();
    for c in text.chars() {
        match c.to_ascii_lowercase() {
            c if c.is_ascii_alphanumeric() => out.push(c),
            _ if out.is_empty() || out.ends_with('_') => {}
            _ => out.push('_'),
        }
    }
    let out = out.trim_end_matches('_').to_string();
    if out.starts_with(|c: char| c.is_ascii_digit()) { format!("f_{out}") } else { out }
}

/// Whether a text is a copybook or a schema file, by what is in it.
pub fn is_schema_file(text: &str) -> bool {
    let t = text.trim_start_matches('\u{feff}').trim_start();
    t.starts_with("record") || (t.starts_with("//") && t.lines().any(|l| l.trim_start().starts_with("record")))
}

pub fn from_layout_text(text: &str, file: &str, title: &str) -> Result<Draft> {
    if is_schema_file(text) { from_schema_file(text, file, title) } else { from_copybook(text, file, title) }
}

pub fn from_copybook(text: &str, file: &str, title: &str) -> Result<Draft> {
    let layouts = parse_copybook(text)?;
    let mut d = Draft { title: title.to_string(), source: format!("From: copybook `{file}`"), ..Draft::default() };
    d.settings = vec![
        "# name = \"…_{biz_date}.dat\"   how the files are named; fill it in".to_string(),
        "format = \"fixed\"".to_string(),
        "# encoding = \"cp937\"          found from the content when left out; needed to write files".to_string(),
    ];
    let lengths: Vec<usize> = layouts.iter().map(|l| l.record_len).collect();
    if lengths.iter().all(|l| *l == lengths[0]) {
        let varies = layouts.iter().flat_map(|l| &l.fields).any(|f| matches!(f.kind, FixedKind::List { .. }));
        d.settings.push(match varies {
            true => format!("# record_length = {}         only when every record is filled up to the longest", lengths[0]),
            false => format!("record_length = {}", lengths[0]),
        });
    }
    let several = layouts.len() > 1;
    let kind = if several { record_kind(&layouts) } else { None };
    if several {
        let (at, len) = kind.as_ref().map_or((1, 1), |(at, len, _)| (at + 1, *len));
        d.settings.push(format!("record_type = \"{at}:{len}\""));
        if kind.is_none() {
            d.remarks.push("The copybook does not say how to tell the records apart; fill in record_type and the when of each".to_string());
        }
    }
    for (i, l) in layouts.iter().enumerate() {
        let mut r = DraftRecord { columns: copybook_columns(&l.fields, &mut d.remarks)?, ..DraftRecord::default() };
        if several {
            r.name = Some(plain_name(&l.name)).filter(|n| !n.is_empty()).unwrap_or_else(|| format!("record_{}", i + 1));
            r.when = kind.as_ref().map_or_else(|| "?".to_string(), |(_, _, values)| values[i].clone());
        }
        d.records.push(r);
    }
    Ok(d)
}

/// The first field of every record, where each has a value of its own there.
fn record_kind(layouts: &[CopybookLayout]) -> Option<(usize, usize, Vec<String>)> {
    let mut values: Vec<String> = Vec::new();
    let place = |l: &CopybookLayout| l.fields.first().map(|f| (f.offset, f.byte_len));
    let first = place(layouts.first()?)?;
    for l in layouts {
        let f = &l.fields[0];
        let only = match &f.conditions[..] {
            [CopybookCondition { values, .. }] if values.len() == 1 && values[0].1.is_none() => Some(&values[0].0),
            _ => None,
        };
        let v = f.value.as_ref().or(only)?;
        if place(l)? != first || v.len() != first.1 || values.contains(v) {
            return None;
        }
        values.push(v.clone());
    }
    Some((first.0, first.1, values))
}

fn copybook_columns(fields: &[CopybookField], remarks: &mut Vec<String>) -> Result<Vec<DraftColumn>> {
    let mut out = Vec::new();
    // `next` is where a row without `at` starts; `covered` is how far the record is described.
    let (mut next, mut covered) = (0, 0);
    let mut shared: Vec<&str> = Vec::new();
    for f in fields {
        let end = f.offset + f.byte_len;
        if f.filler && f.offset < covered {
            // Part of a second reading of the same bytes; the next column says where it is.
            continue;
        }
        let mut c = DraftColumn { column: f.name.clone(), ..DraftColumn::default() };
        if f.filler {
            let at = if f.offset == next { String::new() } else { format!(" at {}", f.offset + 1) };
            c.layout = format!("skip({}){at}", f.byte_len);
        } else {
            c.layout = f.column().layout_text(next).map_err(anyhow::Error::msg)?;
            conditions(f, &mut c, remarks);
            looks_like_date(f, &mut c, remarks);
            if let Some(target) = &f.redefines {
                c.add_note(&format!("same position as {target}"));
                if !shared.contains(&target.as_str()) {
                    shared.push(target);
                }
            }
        }
        next = end;
        covered = covered.max(end);
        out.push(c);
        let FixedKind::List { count, most, .. } = &f.kind else { continue };
        let last = out.len() - 1;
        out[last].add_note("the output is JSON");
        if let Some(n) = out.iter_mut().find(|c| c.column == *count).filter(|c| f.least > 0 && c.check.is_empty()) {
            n.check = format!("{count} between {} and {most}", f.least);
        }
        // Items are checked as rows of their own, so what is known about them becomes notes.
        for mut c in copybook_columns(&f.items, &mut Vec::new())? {
            c.column = format!("{}.{}", f.name, c.column);
            c.check.clear();
            out.push(c);
        }
        remarks.push(format!("{count} tells how many items {0} has, so it becomes one JSON column; to calculate or check each item, add rows = \"{0}\" to the source.file, for one row for each item", f.name));
    }
    for t in shared {
        remarks.push(format!("{t} has two groups of columns at the same place (REDEFINES). When another column tells which one applies, keep only the one that applies, or split them with record_type"));
    }
    if out.iter().all(|c| c.layout.starts_with("skip")) {
        bail!("the record has only FILLER");
    }
    Ok(out)
}

/// Level 88: the values as a check, and what they mean as a note.
fn conditions(f: &CopybookField, c: &mut DraftColumn, remarks: &mut Vec<String>) {
    let text = f.kind.is_text();
    let sql = |v: &str| match text {
        true => Some(format!("'{}'", v.trim_end().replace('\'', "''"))),
        false => v.parse::<f64>().ok().map(|_| v.to_string()),
    };
    let mut each = Vec::new();
    let mut ranges = Vec::new();
    for (from, to) in f.conditions.iter().flat_map(|c| &c.values) {
        match (sql(from), to) {
            // Blank text is NULL, which passes every check.
            (Some(v), None) if v != "''" && !each.contains(&v) => each.push(v),
            (Some(v), Some(to)) => ranges.extend(sql(to).map(|t| format!("{} between {v} and {t}", f.name))),
            _ => {}
        }
    }
    let shown = |v: &(String, Option<String>)| v.1.as_ref().map_or(v.0.clone(), |to| format!("{} to {to}", v.0));
    for k in &f.conditions {
        let values: Vec<_> = k.values.iter().map(shown).collect();
        c.add_note(&format!("{} = {}", values.join(", "), k.name));
    }
    // One value alone, such as a flag 'Y', does not say what else there can be.
    if each.len() + ranges.len() < 2 && ranges.is_empty() {
        return;
    }
    let mut all = ranges;
    match &each[..] {
        [] => {}
        [one] => all.insert(0, format!("{} = {one}", f.name)),
        _ => all.insert(0, format!("{} in ({})", f.name, each.join(", "))),
    }
    c.check = all.join(" or ");
    remarks.push(format!("The check of {} comes from level 88; make sure that there are no other values, or a file with a new value is not loaded", f.name));
}

fn looks_like_date(f: &CopybookField, c: &mut DraftColumn, remarks: &mut Vec<String>) {
    let named = f.name.split('_').any(|p| ["date", "dt", "dte", "ymd", "day"].contains(&p) || p.ends_with("date"));
    let digits = match &f.kind {
        FixedKind::Text => f.byte_len,
        FixedKind::Zoned { digits, scale: 0, .. } | FixedKind::Packed { digits, scale: 0, .. } | FixedKind::Binary { digits, scale: 0, .. } => *digits,
        _ => return,
    };
    if !named || digits != 8 && !(digits == 9 && matches!(f.kind, FixedKind::Packed { .. })) {
        return;
    }
    let how = match f.kind {
        FixedKind::Text | FixedKind::Zoned { signed: false, .. } => " layout to date(yyyyMMdd)",
        _ => " type to date(yyyyMMdd)",
    };
    c.add_note("looks like a date");
    remarks.push(format!("{} looks like a date; if so, change its{how}", f.name));
}

pub fn from_schema_file(text: &str, file: &str, title: &str) -> Result<Draft> {
    let schema = parse_schema_file(text).map_err(anyhow::Error::msg)?;
    let mut d = Draft { title: title.to_string(), source: format!("From: DataStage schema file `{file}`"), ..Draft::default() };
    d.settings.push("# name = \"…_{biz_date}.dat\"   how the files are named; fill it in".to_string());
    match (schema.fixed(), schema.delimited()) {
        // A schema without delimiters reads as either; one with varying lengths only as text.
        (Ok(f), Err(_)) => fixed_schema(f, &mut d)?,
        (Ok(f), Ok(_)) if text.contains("record_length") || text.contains("record_format") || text.contains("delim=none") => fixed_schema(f, &mut d)?,
        (_, Ok(s)) => {
            if let Some(end) = s.record_end {
                bail!("a record that ends with byte {end} instead of a new line is not supported");
            }
            d.settings.push("format = \"csv\"".to_string());
            if s.delimiter != b',' {
                d.settings.push(format!("delimiter = {}", toml_text(&char::from(s.delimiter).to_string())));
            }
            match s.quote {
                Some(b'"') => {}
                Some(b'\'') => d.settings.push("quote = \"single\"".to_string()),
                Some(q) => bail!("quotes written as '{}' are not supported", char::from(q)),
                None => d.settings.push("quote = \"none\"".to_string()),
            }
            let mut columns = s.columns.iter().map(csv_column).collect::<Result<Vec<_>>>()?;
            if s.final_delimiter {
                d.settings.push("has_header = false".to_string());
                columns.push(DraftColumn { column: "end".into(), kind: "skip".into(), note: "each line ends with one more separator".into(), ..Default::default() });
            } else {
                d.remarks.push("The schema file does not say whether the file has headings; if not, add has_header = false".to_string());
            }
            d.records.push(DraftRecord { columns, ..DraftRecord::default() });
        }
        (Err(a), Err(b)) if a == b => bail!(a),
        (Err(a), Err(b)) => bail!("as a fixed-width file: {a}; as a delimited file: {b}"),
    }
    Ok(d)
}

fn fixed_schema(f: FixedFromSchema, d: &mut Draft) -> Result<()> {
    d.settings.push("format = \"fixed\"".to_string());
    d.settings.push(match f.ebcdic {
        Some(true) => "encoding = \"cp037\"   # EBCDIC; cp937 when it has Chinese".to_string(),
        Some(false) => "encoding = \"ascii\"".to_string(),
        None => "# encoding = \"cp937\"          found from the content when left out; needed to write files".to_string(),
    });
    match f.record_end {
        RecordEnd::Auto => {}
        RecordEnd::Newline => d.settings.push("record_end = \"newline\"".to_string()),
        RecordEnd::None => d.settings.push("record_end = \"none\"".to_string()),
        RecordEnd::Length => d.settings.push("record_end = \"length\"".to_string()),
    }
    d.settings.push(format!("record_length = {}", f.layout.record_len));
    let mut columns = Vec::new();
    let mut next = 0;
    for c in &f.layout.columns {
        let mut c = c.clone();
        let mut row = DraftColumn { column: c.name.clone(), ..DraftColumn::default() };
        if c.integer && matches!(c.kind, FixedKind::Number { .. }) {
            row.kind = "int".to_string();
        }
        if let NullRule::Text(t) = std::mem::replace(&mut c.null, NullRule::Never) {
            row.add_note(&format!("empty is written as {t:?}"));
            if t.trim().is_empty() {
                c.null = NullRule::Blank;
            } else if c.kind.is_text() {
                row.clean = nullif(&c.name, &t);
            } else if matches!(c.kind, FixedKind::Date(_) | FixedKind::Timestamp(_) | FixedKind::Number { .. }) {
                // Read as text first, because it need not look like a date or a number.
                row.kind = text_kind(&c)? + "?";
                row.clean = nullif(&c.name, &t);
                c.kind = FixedKind::Text;
            } else {
                let n: f64 = t.trim().parse().with_context(|| format!("field '{}': null_field '{t}' is not a number", c.name))?;
                row.clean = format!("nullif({}, {n})", c.name);
                row.kind = text_kind(&c)? + "?";
            }
        } else if c.null == NullRule::Never && !c.kind.is_text() && !row.kind.is_empty() {
            row.kind += "!";
        }
        row.layout = c.layout_text(next).map_err(|m| anyhow::anyhow!("field '{}': {m}", c.name))?;
        next = c.offset + c.len;
        columns.push(row);
    }
    if next < f.layout.record_len {
        columns.push(DraftColumn { column: "filler".into(), layout: format!("skip({})", f.layout.record_len - next), ..Default::default() });
    }
    d.records.push(DraftRecord { columns, ..DraftRecord::default() });
    Ok(())
}

fn nullif(name: &str, text: &str) -> String {
    format!("nullif({name}, '{}')", text.trim().replace('\'', "''"))
}

/// The type of a column whose layout becomes text.
fn text_kind(c: &FixedColumn) -> Result<String> {
    let letters = |p: &ir::dates::DatePattern| p.letters().with_context(|| format!("field '{}': the date format {p} is not supported", c.name));
    Ok(match &c.kind {
        FixedKind::Date(p) => format!("date({})", letters(p)?),
        FixedKind::Timestamp(p) => format!("timestamp({})", letters(p)?),
        _ if c.integer => "int".to_string(),
        FixedKind::Number { digits, scale, .. } | FixedKind::Zoned { digits, scale, .. } | FixedKind::Packed { digits, scale, .. } | FixedKind::Binary { digits, scale, .. } => {
            format!("decimal({digits}, {scale})")
        }
        _ => "string".to_string(),
    })
}

fn csv_column(c: &CsvColumn) -> Result<DraftColumn> {
    let name = &c.spec.name;
    let mut out = DraftColumn { column: name.clone(), ..DraftColumn::default() };
    let pattern = c.pattern.as_ref().map(|p| p.letters().with_context(|| format!("field '{name}': the date format {p} is not supported"))).transpose()?;
    let kind = match (&c.spec.field_type, pattern) {
        // How it is written without a pattern.
        (FieldType::Date, Some(p)) if p != "yyyy-MM-dd" => format!("date({p})"),
        (FieldType::Timestamp, Some(p)) if p != "yyyy-MM-dd HH:mm:ss" => format!("timestamp({p})"),
        (FieldType::Decimal { precision, scale }, _) => format!("decimal({precision}, {scale})"),
        (t, _) => match t {
            FieldType::Int64 => "int",
            FieldType::Boolean => "bool",
            FieldType::Date => "date",
            FieldType::Timestamp => "timestamp",
            FieldType::Double => "double",
            _ => "string",
        }
        .to_string(),
    };
    let text = c.spec.field_type == FieldType::String;
    if text && !c.spec.nullable {
        out.add_note("the schema says it always has a value, but blank counts too");
    }
    out.kind = kind + if c.spec.nullable || text { "?" } else { "!" };
    let mut value = name.clone();
    if let NullRule::Text(t) = &c.null {
        out.add_note(&format!("empty is written as {t:?}"));
        // Blank and NULL are no value anyway.
        if !t.trim().is_empty() && !t.eq_ignore_ascii_case("null") {
            value = nullif(name, t);
        }
    }
    if matches!(c.spec.field_type, FieldType::Decimal { .. }) && c.point != '.' {
        value = format!("replace({value}, '{}', '.')", c.point);
    }
    if value != *name {
        out.clean = value;
    }
    Ok(out)
}

/// What a new version changes, one line each.
#[derive(Debug, Clone, Default)]
pub struct NewVersion {
    pub text: String,
    pub changes: Vec<String>,
    pub remarks: Vec<String>,
}

/// The format file `old` with the columns of `draft`. What a person wrote for a column stays with
/// it, by its name. `None` when nothing in the file has changed.
pub fn new_version(old: &str, draft: &Draft) -> Result<Option<NewVersion>> {
    let doc = parse_format_md(old)?;
    let mut out = NewVersion { text: old.to_string(), ..NewVersion::default() };
    let kinds = |t: &AnchoredTable| t.key.clone();
    let new_kinds: Vec<_> = draft.records.iter().filter(|r| !r.name.is_empty() && !doc.tables.iter().any(|t| t.key == r.name)).collect();
    if !new_kinds.is_empty() || doc.tables.iter().any(|t| !draft.records.iter().any(|r| r.name == t.key)) {
        let names = |v: Vec<String>| v.iter().map(|n| if n.is_empty() { "(one kind)" } else { n }).collect::<Vec<_>>().join(", ");
        bail!(
            "the kinds of records are not the same: the format file has {}, the new layout {}; draft it under another name and compare",
            names(doc.tables.iter().map(kinds).collect()),
            names(draft.records.iter().map(|r| r.name.clone()).collect())
        );
    }
    // From the end, so that the places of the earlier tables stay right.
    let mut tables: Vec<&AnchoredTable> = doc.tables.iter().collect();
    tables.sort_by_key(|t| std::cmp::Reverse(t.span.start));
    for t in tables {
        let r = draft.records.iter().find(|r| r.name == t.key).expect("checked above");
        let before = rows(t);
        let (after, changes) = keep_written(&before, &r.columns);
        if changes.is_empty() {
            continue;
        }
        let prefix = if t.key.is_empty() { String::new() } else { format!("{}.", t.key) };
        out.changes.extend(changes.into_iter().map(|c| format!("{prefix}{c}")));
        for gone in before.iter().filter(|b| !after.iter().any(|a| a.column == b.column)) {
            let word = regex::Regex::new(&format!(r"(?i)\b{}\b", regex::escape(&gone.column))).expect("valid regex");
            let users: Vec<_> = after.iter().filter(|a| [&a.from, &a.clean, &a.check].iter().any(|e| word.is_match(e))).map(|a| a.column.as_str()).collect();
            if !users.is_empty() {
                out.remarks.push(format!("{} is gone but still used in: {}", gone.column, users.join(", ")));
            }
        }
        out.text.replace_range(t.span.start..t.span.end, &table(&after));
    }
    let length = |line: &str| line.trim_start().strip_prefix("record_length").and_then(|l| l.trim_start().strip_prefix('=')).and_then(|n| n.split('#').next()?.trim().parse::<usize>().ok());
    if let Some(new) = draft.settings.iter().find_map(|s| length(s)) {
        let found = out.text.lines().find(|l| length(l).is_some_and(|n| n != new)).map(str::to_string);
        if let Some(line) = found {
            out.changes.push(format!("record_length: {} becomes {new}", length(&line).unwrap_or_default()));
            out.text = out.text.replacen(&line, &format!("record_length = {new}"), 1);
        }
    }
    Ok((!out.changes.is_empty()).then_some(out))
}

fn rows(t: &AnchoredTable) -> Vec<DraftColumn> {
    let t = &t.table;
    let cell = |row: &[Option<String>], head: &str| -> String {
        t.col_index(head).and_then(|i| row.get(i)).map(|c| c.as_deref().unwrap_or("NULL").trim().to_string()).unwrap_or_default()
    };
    t.rows
        .iter()
        .map(|r| DraftColumn {
            column: cell(r, "column"),
            layout: cell(r, "layout"),
            kind: cell(r, "type"),
            from: cell(r, "from"),
            clean: cell(r, "clean"),
            check: cell(r, "check"),
            note: cell(r, "note"),
        })
        .collect()
}

/// The new columns with the types, cleaning, checks and notes of the old ones, then the added
/// columns.
fn keep_written(old: &[DraftColumn], new: &[DraftColumn]) -> (Vec<DraftColumn>, Vec<String>) {
    let mut changes = Vec::new();
    let mut out: Vec<DraftColumn> = Vec::new();
    let from_file: Vec<&DraftColumn> = old.iter().filter(|c| !c.is_added()).collect();
    let mut used: Vec<&str> = Vec::new();
    for n in new {
        let same = from_file.iter().find(|o| !used.contains(&o.column.as_str()) && o.header().eq_ignore_ascii_case(n.header()));
        let Some(o) = same else {
            if !n.layout.starts_with("skip") {
                changes.push(format!("new column {} ({})", n.column, if n.layout.is_empty() { &n.kind } else { &n.layout }));
            }
            out.push(n.clone());
            continue;
        };
        used.push(&o.column);
        let mut c = (*o).clone();
        let at_end = |l: &str| l.split(" at ").next().unwrap_or(l).to_string();
        if at_end(&o.layout) != at_end(&n.layout) && !(o.layout.starts_with("date(") && n.note.contains("looks like a date")) {
            if !o.layout.starts_with("skip") || !n.layout.starts_with("skip") {
                changes.push(format!("{}: {} becomes {}", o.column, o.layout, n.layout));
            }
            c.layout = n.layout.clone();
        } else if o.layout != n.layout {
            // The same field in another place.
            c.layout = at_end(&o.layout) + n.layout.find(" at ").map_or("", |i| &n.layout[i..]);
        }
        out.push(c);
    }
    for o in &from_file {
        if !used.contains(&o.column.as_str()) && !o.layout.starts_with("skip") {
            changes.push(format!("column {} is gone", o.column));
        }
    }
    // Without a header the place of a column counts, and with fixed widths what comes before it.
    let order = |v: &[DraftColumn]| v.iter().map(|c| (c.column.clone(), c.layout.clone())).collect::<Vec<_>>();
    let kept: Vec<DraftColumn> = from_file.iter().filter(|o| used.contains(&o.column.as_str())).map(|o| (*o).clone()).collect();
    if changes.is_empty() && from_file.iter().any(|c| !c.layout.is_empty()) && order(&kept) != order(&out) {
        changes.push("the columns are at other positions".to_string());
    }
    out.extend(old.iter().filter(|c| c.is_added()).cloned());
    (out, changes)
}
