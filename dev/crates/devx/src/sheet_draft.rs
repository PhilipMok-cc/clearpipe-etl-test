//! A draft of how to read a sheet of an Excel file: where its table is, which way it lies, and
//! what its columns hold.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{bail, Result};
use connectors::SheetCells;
use ir::excel::{excel_letters, plain_header};
use serde_json::{json, Map, Value};

use crate::format_draft::Draft;
use crate::format_sample::{uncleaned, Table};

/// How to read one table.
#[derive(Debug, Clone)]
pub struct SheetDraft {
    /// `range`, `header`, `has_header` where they are needed, and `columns`.
    pub settings: Map<String, Value>,
    pub headings: Vec<String>,
    /// The first rows, turned when the names are at the left.
    pub sample: Vec<Vec<String>>,
    pub remarks: Vec<String>,
    /// How many columns hold only numbers or dates below a name: that is how a table shows
    /// which way it lies.
    sure: usize,
}

type Lines = Vec<(u32, Vec<(u32, String)>)>;

/// Where the table of a sheet is, counted as its rows are read.
struct Place {
    header: usize,
    named: bool,
    first: u32,
    last: u32,
}

/// Both ways to read a sheet, and whether the names seem to be at the left.
pub fn both(sheet: &SheetCells) -> (Option<SheetDraft>, Option<SheetDraft>, bool) {
    let (top, left) = (draft(std::slice::from_ref(sheet), false).ok(), draft(std::slice::from_ref(sheet), true).ok());
    let has_names = |d: &Option<SheetDraft>| d.as_ref().filter(|d| !d.settings.contains_key("has_header")).map_or(0, |d| d.sure);
    // A table of numbers with names on both sides is one with the names at the top.
    let turned = left.is_some() && (top.is_none() || has_names(&top) == 0 && has_names(&left) > 0);
    (top, left, turned)
}

/// Sheets of one kind are read with the same settings, so they are looked at together.
pub fn draft(sheets: &[SheetCells], left: bool) -> Result<SheetDraft> {
    let mut table: Option<(Table, Vec<String>, Map<String, Value>)> = None;
    let (mut d, mut remarks) = (Draft::default(), Vec::new());
    for s in sheets {
        let turned;
        let lines = if left { turned = turn(&s.rows); &turned } else { &s.rows };
        let Some(p) = place(lines, left) else { bail!("the sheet '{}' has no table", s.name) };
        if left && !p.named {
            bail!("the first column of the sheet '{}' has no names", s.name);
        }
        let across = |l: &(u32, Vec<(u32, String)>)| (p.first..=p.last).map(|c| l.1.iter().find(|(at, _)| *at == c).map_or(String::new(), |(_, t)| t.clone())).collect::<Vec<_>>();
        // Without names the first row is data.
        let head = if p.named { across(&lines[p.header]) } else { vec![String::new(); (p.last - p.first + 1) as usize] };
        let body = &lines[p.header + usize::from(p.named)..];
        let mut settings = Map::new();
        let mut names: Vec<String> = if p.named { head.iter().map(|h| plain_header(h)).collect() } else { head.clone() };
        let twice = |n: &String| names.iter().filter(|m| *m == n).count() > 1;
        // A name that is there twice, or none above values: only the letter tells which column it is.
        let by_letter = !left && (!p.named || names.iter().any(|n| n.is_empty() || twice(n)));
        let mut start = lines[p.header].0;
        if by_letter {
            settings.insert("has_header".into(), false.into());
            start += u32::from(p.named);
        }
        let beyond: BTreeSet<u32> = body.iter().flat_map(|l| l.1.iter().map(|c| c.0)).filter(|c| *c < p.first || *c > p.last).collect();
        if let (false, Some(c)) = (left, beyond.first()) {
            remarks.push(format!("Column {} of '{}' has values but no heading, so it is left out", excel_letters(*c), s.name));
        }
        if start > 0 || p.first > 0 || !beyond.is_empty() {
            settings.insert("range".into(), range(start, p.first, p.last, left).into());
        }
        if left {
            settings.insert("header".into(), "left".into());
            let doubled: BTreeSet<String> = names.iter().filter(|n| !n.is_empty() && twice(n)).cloned().collect();
            for n in &doubled {
                remarks.push(format!("The heading {n:?} is there more than once, so it is left out; give one of them another name in Excel"));
            }
            names.iter_mut().filter(|n| doubled.contains(*n)).for_each(|n| n.clear());
        }
        if let Some(gap) = body.windows(2).find(|w| w[1].0 > w[0].0 + 1 && w[1].1.len() * 2 <= w[0].1.len()) {
            let at = if left { format!("column {}", excel_letters(gap[1].0)) } else { format!("row {}", gap[1].0 + 1) };
            remarks.push(format!("After a blank line there is more in {at} of '{}'; if those are notes, end 'range' before them", s.name));
        }
        if !s.whole {
            remarks.push(format!("Only the first {} rows of '{}' were looked at", s.rows.len(), s.name));
        }
        match &table {
            None => table = Some((Table::new(names, true), head.clone(), settings)),
            // The columns can be in another order; the reader finds them by name.
            Some((t, _, before)) if *before == settings && !by_letter && same(t.headings(), &names) => {}
            _ => bail!("the sheets '{}' and '{}' do not have the same columns in the same place", sheets[0].name, s.name),
        }
        let t = &mut table.as_mut().expect("just made").0;
        let order: Vec<usize> = if by_letter { (0..head.len()).collect() } else { t.headings().iter().map(|h| if h.is_empty() { usize::MAX } else { names_at(&lines[p.header], &p, h) }).collect() };
        for l in body.iter().map(across).filter(|l| l.iter().any(|v| !v.is_empty())) {
            t.add(order.len(), order.iter().map(|i| l.get(*i).map_or("", |v| v.as_str()).into()));
        }
    }
    let Some((mut table, head, mut settings)) = table else { bail!("no sheet was chosen") };
    let by_letter = settings.contains_key("has_header");
    let sample = std::mem::take(&mut table.sample);
    let names = table.headings().to_vec();
    let first = place_first(&settings);
    let mut columns = Map::new();
    let mut shown = Vec::new();
    let mut sure = 0;
    let known = Table::with_names(table, by_letter.then(|| head.iter().map(|h| plain_header(h)).collect()));
    for (i, c) in known.columns(&mut d).iter().enumerate() {
        // Below a name that cannot be used, or with nothing in it.
        if !by_letter && names[i].is_empty() {
            continue;
        }
        let kind = uncleaned(c, &mut remarks);
        sure += usize::from(!kind.starts_with("string"));
        let at = if by_letter { excel_letters(first + i as u32) } else { names[i].clone() };
        columns.insert(c.column.clone(), if at == c.column { kind } else { format!("{kind} at {at}") }.into());
        shown.push(i);
    }
    let named = |i: &usize| if by_letter && plain_header(&head[*i]).is_empty() { excel_letters(first + *i as u32) } else { plain_header(if by_letter { &head[*i] } else { &names[*i] }) };
    let headings = shown.iter().map(named).collect();
    let sample = sample.into_iter().map(|r| shown.iter().map(|i| r[*i].clone()).collect()).collect();
    settings.insert("columns".into(), columns.into());
    remarks.splice(0..0, d.remarks.into_iter().filter(|r| !r.starts_with("The heading ")));
    Ok(SheetDraft { settings, headings, sample, remarks, sure })
}

/// What the page needs to show one sheet.
pub fn shown(sheet: &SheetCells) -> Value {
    let (top, left, turned) = both(sheet);
    let one = |d: Option<SheetDraft>| d.map(|d| json!({ "settings": d.settings, "headings": d.headings, "sample": d.sample, "remarks": d.remarks }));
    let (top, left) = (one(top), one(left));
    json!({ "name": sheet.name.trim(), "top": top, "left": left, "turned": turned })
}

fn same(a: &[String], b: &[String]) -> bool {
    a.iter().collect::<BTreeSet<_>>() == b.iter().collect::<BTreeSet<_>>()
}

fn names_at(line: &(u32, Vec<(u32, String)>), p: &Place, name: &str) -> usize {
    line.1.iter().find(|(c, h)| *c >= p.first && plain_header(h) == name).map_or(usize::MAX, |(c, _)| (c - p.first) as usize)
}

fn turn(rows: &Lines) -> Lines {
    let mut out: BTreeMap<u32, Vec<(u32, String)>> = BTreeMap::new();
    for (r, cells) in rows {
        for (c, v) in cells {
            out.entry(*c).or_default().push((*r, v.clone()));
        }
    }
    out.into_iter().collect()
}

/// `B4:F`: down to the last row. A table on its side goes on to the right instead: `B4:9`.
fn range(start: u32, first: u32, last: u32, left: bool) -> String {
    match left {
        false => format!("{}{}:{}", excel_letters(first), start + 1, excel_letters(last)),
        true => format!("{}{}:{}", excel_letters(start), first + 1, last + 1),
    }
}

fn place_first(settings: &Map<String, Value>) -> u32 {
    let range = settings.get("range").and_then(|r| r.as_str()).and_then(|r| ir::excel::parse_excel_range(r).ok());
    range.map_or(0, |r| r.first.1)
}

fn is_name(text: &str) -> bool {
    let year = text.parse::<u32>().is_ok_and(|y| (1900..=2100).contains(&y));
    year || !is_value(text)
}

/// A number or a date.
fn is_value(text: &str) -> bool {
    text.replace(',', "").trim_end_matches('%').parse::<f64>().is_ok() || text.get(..10).is_some_and(|t| chrono::NaiveDate::parse_from_str(t, "%Y-%m-%d").is_ok())
}

/// The first row that is about as wide as the widest: above it there are titles and notes.
fn place(lines: &Lines, left: bool) -> Option<Place> {
    let start = &lines[..lines.len().min(100)];
    let widest = start.iter().map(|l| l.1.len()).max()?;
    let wide = |l: &(u32, Vec<(u32, String)>)| l.1.len() * 10 >= widest * 9;
    let all_names = |cells: &[(u32, String)]| cells.iter().all(|(_, t)| is_name(t)) && !(cells.len() > 1 && cells.iter().all(|(_, t)| is_value(t)));
    // One column in four may have no name.
    let header = start.iter().position(|l| wide(l) || l.1.len() * 4 >= widest * 3 && all_names(&l.1))?;
    let mut cells = &lines[header].1[..];
    if left {
        // A title above the names, or a note below them, has nothing beside it.
        let beside: BTreeSet<u32> = lines[header + 1..].iter().flat_map(|l| l.1.iter().map(|c| c.0)).collect();
        let (from, to) = (cells.iter().position(|c| beside.contains(&c.0))?, cells.iter().rposition(|c| beside.contains(&c.0))?);
        cells = &cells[from..=to];
    }
    let named = all_names(cells);
    let (mut first, mut last) = (cells.first()?.0, cells.last()?.0);
    if !named {
        first = lines[header..].iter().filter_map(|l| l.1.first()).map(|c| c.0).min()?;
        last = lines[header..].iter().filter_map(|l| l.1.last()).map(|c| c.0).max()?;
    }
    Some(Place { header, named, first, last })
}
