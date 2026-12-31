//! The differing rows that were kept, page by page.

use std::path::Path;

use anyhow::{Context, Result};
use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use datafusion::dataframe::DataFrame;
use datafusion::prelude::{col, lit, ParquetReadOptions, SessionConfig, SessionContext};
use datafusion::functions::string::expr_fn::contains;
use datafusion::logical_expr::Expr;
use serde::{Deserialize, Serialize};

use crate::keep::Found;
use crate::parity::kinds::{KEY, KINDS, NEW, OLD};
use crate::parity::same;

/// Rows of one page at most.
const MOST: usize = 200;

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct Asked {
    /// Only rows with this kind of difference, by its place.
    pub kind: Option<usize>,
    /// A part of the key.
    pub find: String,
    pub from: usize,
    pub most: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct Page {
    /// Rows that fit, on all pages.
    pub of: usize,
    /// What the columns of `old` and `new` are called: the names that both sides have come first,
    /// as they stand on the old side.
    pub columns: Vec<String>,
    pub rows: Vec<Row>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Row {
    pub key: String,
    /// Kinds of difference in this row, by their places.
    pub kinds: Vec<usize>,
    /// The values by `columns`; nothing for a side that does not have the row.
    pub old: Option<Vec<Option<String>>>,
    pub new: Option<Vec<Option<String>>>,
    /// Which columns differ, by place in `columns`. Empty when only one side has the row.
    pub differ: Vec<usize>,
}

/// Puts the values of both sides under the same columns.
pub(crate) struct Columns {
    pub names: Vec<String>,
    /// Place on each side.
    at: Vec<(Option<usize>, Option<usize>)>,
    /// Not compared.
    skipped: Vec<bool>,
}

impl Columns {
    pub fn of(f: &Found) -> Self {
        let find = |all: &[String], n: &str| all.iter().position(|x| x == n).or_else(|| all.iter().position(|x| x.eq_ignore_ascii_case(n)));
        let mut out = Self { names: Vec::new(), at: Vec::new(), skipped: Vec::new() };
        let mut add = |name: &String, at| {
            out.names.push(name.clone());
            out.at.push(at);
            out.skipped.push(f.skip.iter().any(|s| s.eq_ignore_ascii_case(name)));
        };
        for (i, n) in f.old_columns.iter().enumerate() {
            add(n, (Some(i), find(&f.new_columns, n)));
        }
        for (i, n) in f.new_columns.iter().enumerate().filter(|(_, n)| find(&f.old_columns, n).is_none()) {
            add(n, (None, Some(i)));
        }
        out
    }

    fn row(&self, f: &Found, key: Option<&str>, kinds: &str, old: Option<&str>, new: Option<&str>) -> Result<Row> {
        type Cells = Vec<Option<String>>;
        let read = |t: Option<&str>| t.map(serde_json::from_str::<Cells>).transpose();
        let (old, new) = (read(old)?, read(new)?);
        let put = |cells: &Option<Cells>, side: fn(&(Option<usize>, Option<usize>)) -> Option<usize>| {
            cells.as_ref().map(|c| self.at.iter().map(|a| c.get(side(a)?).cloned().flatten()).collect::<Cells>())
        };
        let numbers: Vec<u32> = kinds.split(',').filter_map(|n| n.parse().ok()).collect();
        let mut row = Row {
            key: key.unwrap_or_default().to_string(),
            kinds: f.differences.iter().enumerate().filter(|(_, d)| d.numbers.iter().any(|n| numbers.contains(n))).map(|x| x.0).collect(),
            old: put(&old, |a| a.0),
            new: put(&new, |a| a.1),
            differ: Vec::new(),
        };
        if let (Some(a), Some(b)) = (&row.old, &row.new) {
            let both = |i: &usize| !self.skipped[*i] && self.at[*i].0.is_some() && self.at[*i].1.is_some();
            // Two values with personal data can look the same once they are masked; their kind of
            // difference names the column.
            let named = |i: usize| row.kinds.iter().any(|k| f.differences[*k].column.as_ref() == Some(&self.names[i]));
            row.differ = (0..self.names.len()).filter(both).filter(|i| named(*i) || !same(a[*i].as_deref(), b[*i].as_deref(), f.empty_is_null)).collect();
        }
        Ok(row)
    }
}

async fn open(file: &Path) -> Result<DataFrame> {
    let config = SessionConfig::new().set_bool("datafusion.execution.parquet.schema_force_view_types", false);
    let ctx = SessionContext::new_with_config(config);
    let options = ParquetReadOptions { file_extension: ".parquet", ..Default::default() };
    ctx.read_parquet(file.to_str().context("the path is not valid text")?, options).await.context("the differing rows of this day are not kept any more")
}

fn with_kind(f: &Found, kind: usize) -> Result<Expr> {
    let k = f.differences.get(kind).context("there is no such difference")?;
    let one = |n: &u32| contains(col(KINDS), lit(format!(",{n},")));
    k.numbers.iter().map(one).reduce(Expr::or).context("there is no such difference")
}

pub async fn rows(f: &Found, file: &Path, asked: &Asked) -> Result<Page> {
    let mut df = open(file).await?;
    if let Some(k) = asked.kind {
        df = df.filter(with_kind(f, k)?)?;
    }
    if !asked.find.trim().is_empty() {
        df = df.filter(contains(col(KEY), lit(asked.find.trim())))?;
    }
    let columns = Columns::of(f);
    let of = df.clone().count().await?;
    let most = if asked.most == 0 { 50 } else { asked.most.min(MOST) };
    let sorted = df.sort(vec![col(KEY).sort(true, true), col(OLD).sort(true, true), col(NEW).sort(true, true)])?;
    let mut rows = Vec::new();
    for b in sorted.limit(asked.from, Some(most))?.collect().await? {
        each(f, &columns, &b, &mut |r| { rows.push(r); Ok(()) })?;
    }
    Ok(Page { of, columns: columns.names, rows })
}

pub(crate) async fn all(f: &Found, file: &Path, kind: Option<usize>, columns: &Columns, take: &mut (dyn FnMut(Row) -> Result<()> + Send)) -> Result<()> {
    let mut df = open(file).await?;
    if let Some(k) = kind {
        df = df.filter(with_kind(f, k)?)?;
    }
    let sorted = df.sort(vec![col(KEY).sort(true, true), col(OLD).sort(true, true), col(NEW).sort(true, true)])?;
    let mut stream = sorted.execute_stream().await?;
    while let Some(b) = futures::StreamExt::next(&mut stream).await {
        each(f, columns, &b?, take)?;
    }
    Ok(())
}

fn each(f: &Found, columns: &Columns, b: &RecordBatch, take: &mut dyn FnMut(Row) -> Result<()>) -> Result<()> {
    let text = |n: &str| Ok::<_, anyhow::Error>(b.column_by_name(n).with_context(|| format!("no {n}"))?.as_string::<i32>());
    let (kinds, key, old, new) = (text(KINDS)?, text(KEY)?, text(OLD)?, text(NEW)?);
    let get = |c: &'_ datafusion::arrow::array::StringArray, i: usize| c.is_valid(i).then(|| c.value(i).to_string());
    for i in 0..b.num_rows() {
        take(columns.row(f, get(key, i).as_deref(), kinds.value(i), get(old, i).as_deref(), get(new, i).as_deref())?)?;
    }
    Ok(())
}
