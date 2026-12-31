//! The differing rows as an Excel file, for whoever has to look at them without ClearPipe.

use std::path::Path;
use std::sync::{Mutex, PoisonError};

use anyhow::Result;
use rust_xlsxwriter::{Format, Workbook, Worksheet};
use serde::Deserialize;

use crate::keep::{Explained, Found};
use crate::rows::{all, Columns, Row};

/// Rows of a sheet, one less than Excel allows.
const LINES: u32 = 1_048_575;
/// Characters of a cell.
const CHARACTERS: usize = 32_767;

/// The headings, in the language of whoever asks.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct Words {
    pub values: String,
    pub kinds: String,
    pub only_old: String,
    pub only_new: String,
    pub key: String,
    pub column: String,
    pub old: String,
    pub new: String,
    pub kind: String,
    pub rows: String,
    pub reason: String,
    pub shared: String,
    /// The kinds of difference by their places, if they are to be called something else.
    pub names: Vec<String>,
}

impl Default for Words {
    fn default() -> Self {
        let t = String::from;
        Self {
            values: t("Different values"),
            kinds: t("Kinds of difference"),
            only_old: t("Only old"),
            only_new: t("Only new"),
            key: t("Key"),
            column: t("Column"),
            old: t("Old"),
            new: t("New"),
            kind: t("Difference"),
            rows: t("Rows"),
            reason: t("Explained"),
            shared: t("All of them have"),
            names: Vec::new(),
        }
    }
}

/// Goes on in another sheet when one is full.
struct Sheets<'a> {
    /// Of `book`, which gives the sheets a place on the disk for what they hold.
    book: &'a Mutex<Workbook>,
    name: &'a str,
    head: Vec<&'a str>,
    done: Vec<Worksheet>,
    now: Option<(Worksheet, u32)>,
}

impl<'a> Sheets<'a> {
    fn new(book: &'a Mutex<Workbook>, name: &'a str, head: Vec<&'a str>) -> Self {
        Self { book, name, head, done: Vec::new(), now: None }
    }

    fn push(&mut self, bold: &Format, cells: &[Option<&str>]) -> Result<()> {
        if self.now.as_ref().is_some_and(|n| n.1 > LINES) {
            self.done.extend(self.now.take().map(|n| n.0));
        }
        if self.now.is_none() {
            let mut s = self.book.lock().unwrap_or_else(PoisonError::into_inner).new_worksheet_with_constant_memory()?;
            let n = self.done.len() + 1;
            // Excel takes 31 characters, and not these.
            let plain: String = self.name.chars().filter(|c| !"[]:*?/\\'".contains(*c)).take(27).collect();
            s.set_name(if n == 1 { plain } else { format!("{plain} {n}") })?;
            for (i, h) in self.head.iter().enumerate() {
                s.write_string_with_format(0, i as u16, *h, bold)?;
            }
            s.set_freeze_panes(1, 0)?;
            self.now = Some((s, 1));
        }
        let (s, at) = self.now.as_mut().expect("just made");
        for (i, c) in cells.iter().enumerate() {
            if let Some(c) = c {
                // As text, so that Excel leaves `0012` as it is.
                let c = if c.chars().count() > CHARACTERS { c.chars().take(CHARACTERS).collect() } else { c.to_string() };
                s.write_string(*at, i as u16, c)?;
            }
        }
        *at += 1;
        Ok(())
    }

    fn into(self) {
        let mut book = self.book.lock().unwrap_or_else(PoisonError::into_inner);
        for s in self.done.into_iter().chain(self.now.map(|n| n.0)) {
            book.push_worksheet(s);
        }
    }
}

/// `rows`: the file with the differing rows; `kind`: only those with this one.
pub async fn workbook(f: &Found, explained: &[Explained], rows: &Path, kind: Option<usize>, w: &Words) -> Result<Vec<u8>> {
    let bold = Format::new().set_bold();
    let by = f.judge(explained).by;
    let name = |i: usize| {
        let d = &f.differences[i];
        let text = w.names.get(i).filter(|n| !n.is_empty()).unwrap_or(&d.text).clone();
        d.column.as_ref().map_or(text.clone(), |c| format!("{c}: {text}"))
    };
    let place = Mutex::new(Workbook::new());
    let mut kinds = Sheets::new(&place, &w.kinds, vec![&w.kind, &w.rows, &w.shared, &w.reason]);
    for (i, d) in f.differences.iter().enumerate().filter(|(i, _)| kind.is_none_or(|k| k == *i)) {
        let shared = d.only.clone().or(d.shared.as_ref().map(|s| (s.column.clone(), s.value.clone()))).map(|(c, v)| format!("{c} = {v}"));
        kinds.push(&bold, &[Some(&name(i)), Some(&d.rows.to_string()), shared.as_deref(), by[i].map(|e| explained[e].reason.as_str())])?;
    }
    let columns = Columns::of(f);
    let names: Vec<&str> = columns.names.iter().map(String::as_str).collect();
    let mut values = Sheets::new(&place, &w.values, vec![&w.key, &w.column, &w.old, &w.new, &w.kind]);
    let (mut old, mut new) = (Sheets::new(&place, &w.only_old, names.clone()), Sheets::new(&place, &w.only_new, names.clone()));
    if f.kept_rows > 0 {
        let mut take = |r: Row| -> Result<()> {
            let text = |v: &Vec<Option<String>>| v.clone();
            match (&r.old, &r.new) {
                (Some(a), Some(b)) => {
                    for i in &r.differ {
                        // Which of the kinds of this row this column has.
                        let k = r.kinds.iter().find(|k| f.differences[**k].column.as_deref() == Some(names[*i])).copied();
                        if kind.is_some() && kind != k {
                            continue;
                        }
                        let k = k.map(name);
                        values.push(&bold, &[Some(&r.key), Some(names[*i]), a[*i].as_deref(), b[*i].as_deref(), k.as_deref()])?;
                    }
                }
                (Some(a), None) => old.push(&bold, &text(a).iter().map(Option::as_deref).collect::<Vec<_>>())?,
                (None, Some(b)) => new.push(&bold, &text(b).iter().map(Option::as_deref).collect::<Vec<_>>())?,
                (None, None) => {}
            }
            Ok(())
        };
        all(f, rows, kind, &columns, &mut take).await?;
    }
    [kinds, values, old, new].into_iter().for_each(Sheets::into);
    let mut book = place.into_inner().unwrap_or_else(PoisonError::into_inner);
    if book.worksheets().is_empty() {
        book.add_worksheet().set_name("-")?;
    }
    Ok(book.save_to_buffer()?)
}
