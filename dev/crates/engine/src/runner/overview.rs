//! What is in the rows of a source: how full each column is, which values it has, and what looks
//! wrong. It only looks and suggests. The same rows always give the same answer, so how much is read
//! depends on a number of rows and never on the time it takes.

use std::cmp::Reverse;
use std::collections::BTreeMap;

use chrono::{Datelike, Months, NaiveDate};
use datafusion::arrow::array::{Array, ArrayRef, Float64Array, Int64Array};
use serde::Serialize;

use super::*;
use crate::relational::quote;

/// Rows that are looked at. Reading and counting this many takes one or two seconds, and about
/// 1.3 GB of memory when most values differ; see docs/DECISIONS.md, ADR-082.
pub const OVERVIEW_ROWS: u64 = 5_000_000;
/// With more different values than this, a column holds names or numbers of things, not codes.
const FEW: usize = 200;
/// Values that are listed.
const LISTED: usize = 10;
/// Below this many rows, "nearly all" says nothing.
const ENOUGH: u64 = 20;
/// Dates that are written where there is none.
const NO_DATE: [(i32, u32, u32); 7] = [(1, 1, 1), (1900, 1, 1), (1970, 1, 1), (2099, 12, 31), (2999, 12, 31), (9999, 12, 31), (9999, 1, 1)];

#[derive(Debug, Clone, Serialize)]
pub struct Overview {
    /// Rows that were looked at, without the bad ones.
    pub rows: u64,
    /// Every row was looked at. If not, there are more than `rows`.
    pub whole: bool,
    /// Rows that cannot be read or do not meet a check of the source.
    pub bad: u64,
    /// About the source as a whole.
    pub notes: Vec<String>,
    pub columns: Vec<OverviewColumn>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct OverviewColumn {
    pub name: String,
    /// `text`, `whole number`, `decimal`, `number`, `date`, `time`, `boolean` or `other`.
    pub kind: &'static str,
    /// Holds personal data that whoever asks may not see: only counts are given.
    pub covered: bool,
    pub empty: u64,
    pub distinct: u64,
    /// The smallest and the largest number or date.
    pub range: Option<(String, String)>,
    /// The most frequent values, with their rows. Empty when hardly any value comes back.
    pub values: Vec<(String, u64)>,
    /// Numbers and dates by size: from, to (not included for numbers) and the rows.
    pub spread: Vec<(String, String, u64)>,
    /// What looks wrong.
    pub notes: Vec<String>,
    pub checks: Vec<SuggestedCheck>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct SuggestedCheck {
    /// A condition that every row must meet; for `unique`, the column.
    pub rule: String,
    /// No two rows may have the same value.
    pub unique: bool,
    /// Rows that do not meet it now.
    pub fails: u64,
}

/// Look at the rows of the source `id`. Runs only what the source needs and writes nothing.
pub async fn source_overview(ir: &PipelineIR, resolved: &ResolvedParams, cfg: &EngineConfig, id: &str, most: u64) -> Result<Overview> {
    let ir = &*ir.with_formats(&param_texts(resolved))?;
    let target = ir.actual_ref(id).to_string();
    let root = target.split('.').next().unwrap_or(&target);
    if !ir.stages.get(root).with_context(|| format!("there is no node '{id}'"))?.kind.is_source() {
        bail!("'{id}' does not read data from outside; an overview is made of a source");
    }
    let mut exec = Executor::new(ir, resolved, cfg, true)?;
    exec.collect_bad = true;
    exec.store = StageStore::sharing(exec.memory.clone(), cfg.progress.clone())?.at_most(most);
    let needed = needed_for(ir, root);
    let mut notes = Vec::new();
    let mut whole = true;
    let table = normalize_table_ref(&target);
    for stage_id in ir.topo_order.iter().filter(|s| needed.contains(s.as_str())) {
        let ran = Box::pin(exec.run_stage(exec.stage(stage_id)?)).await;
        let Err(e) = ran else { continue };
        if stage_id == root {
            if let Some(data) = exec.store.cut_short() {
                exec.register(&table, data)?;
                whole = false;
                break;
            }
            // Such as a total that does not agree: the rows are here all the same.
            if exec.ctx.table_exist(table.as_str())? {
                notes.push(shown_error(&e, &exec, &target));
                break;
            }
        }
        return Err(e.context(format!("stage '{stage_id}'")));
    }
    if !exec.ctx.table_exist(table.as_str())? {
        bail!("'{id}' has several kinds of rows; choose one of: {}", ir.named_outputs(&target).join(", "));
    }
    if !exec.tables.contains_key(&table) {
        // DataFusion only opened the file so far.
        let mut input = exec.open(&table).await?;
        let mut out = exec.store.writer();
        out.push(RecordBatch::new_empty(input.schema()))?;
        let mut read = Ok(());
        while let Some(b) = input.next().await? {
            read = out.push(b);
            if read.is_err() {
                break;
            }
        }
        let data = match (read, exec.store.cut_short()) {
            (Err(_), Some(data)) => {
                whole = false;
                data
            }
            (Err(e), None) => return Err(e),
            (Ok(()), _) => out.finish()?,
        };
        exec.register(&table, data)?;
    }
    if let Some(r) = exec.stage(root)?.rules.as_ref().filter(|_| !whole) {
        notes.push(format!("These rows are not cleaned or checked yet; '{}' does that when all are read", r.path));
    }
    look(&exec, &target, &table, whole, notes).await
}

/// The stages that `root` needs, and itself.
pub(super) fn needed_for<'i>(ir: &'i PipelineIR, root: &'i str) -> HashSet<&'i str> {
    let mut needed = HashSet::new();
    let mut todo = vec![root];
    while let Some(id) = todo.pop() {
        if needed.insert(id) {
            todo.extend(ir.stages.get(id).into_iter().flat_map(|s| s.dependencies.iter().map(String::as_str)));
        }
    }
    needed
}

fn covered(exec: &Executor<'_>, target: &str) -> HashSet<String> {
    if exec.cfg.personal == Personal::Plain { HashSet::new() } else { exec.pii.columns_for(target) }
}

/// A message can hold a value of any column.
fn shown_error(e: &anyhow::Error, exec: &Executor<'_>, target: &str) -> String {
    let text = format!("{e:#}");
    match covered(exec, target).is_empty() {
        true => text,
        false => code_of(&text),
    }
}

fn code_of(text: &str) -> String {
    let code = text.split(|c: char| !(c.is_ascii_uppercase() || c == '_')).find(|w| w.len() > 5 && w.contains('_'));
    code.unwrap_or("the details are not shown, because they may hold personal data").to_string()
}

async fn look(exec: &Executor<'_>, target: &str, table: &str, whole: bool, mut notes: Vec<String>) -> Result<Overview> {
    let data = exec.tables.get(table).context("the rows are gone")?;
    let (rows, schema) = (data.rows(), data.schema().clone());
    let threads = exec.threads_for(data.bytes());
    let hidden = covered(exec, target);
    let (bad, reasons) = bad_rows(exec, table)?;
    if bad > 0 {
        let of = |r: &str| if hidden.is_empty() { r.to_string() } else { code_of(r) };
        let mut by: BTreeMap<String, u64> = BTreeMap::new();
        reasons.into_iter().for_each(|(r, n)| *by.entry(of(&r)).or_default() += n);
        let mut by: Vec<_> = by.into_iter().collect();
        by.sort_by_key(|(_, n)| Reverse(*n));
        notes.push(match bad {
            1 => "1 bad row is left out here".to_string(),
            n => format!("{n} bad rows are left out here"),
        });
        notes.extend(by.into_iter().take(3).map(|(r, _)| r));
    }

    // The ends of numbers and dates, to know how to divide them.
    let fields: Vec<&Field> = schema.fields().iter().map(|f| &**f).filter(|f| !f.name().starts_with("_source_")).collect();
    let sized: Vec<&&Field> = fields.iter().filter(|f| has_size(f.data_type())).collect();
    let mut ends: HashMap<&str, (ArrayRef, ArrayRef)> = HashMap::new();
    if !sized.is_empty() && rows > 0 {
        let each: Vec<String> = sized.iter().map(|f| format!("min({0}), max({0})", quote(f.name()))).collect();
        let sql = format!("SELECT {} FROM {}", each.join(", "), quote(table));
        let got = exec.stream_sql_on(threads, &sql, || None, |all, b| {
            if b.num_rows() > 0 {
                *all = Some(b);
            }
            Ok(())
        });
        if let Some(b) = got.await? {
            for (i, f) in sized.iter().enumerate() {
                ends.insert(f.name(), (b.column(i * 2).clone(), b.column(i * 2 + 1).clone()));
            }
        }
    }

    let mut found = Vec::with_capacity(fields.len());
    for f in &fields {
        let scale = ends.get(f.name().as_str()).and_then(|(a, b)| Scale::between(a, b));
        let start = || Tally::new(f.data_type(), scale.clone());
        // `count` is the same for every order of the rows, and so is all that is made of it.
        let sql = format!("SELECT {0} AS v, count(*) AS n FROM {1} GROUP BY {0}", quote(f.name()), quote(table));
        let tally = match can_be_grouped(f.data_type()) {
            true => exec.stream_sql_on(threads, &sql, start, |t, b| t.add(&b)).await?,
            false => start(),
        };
        let range = ends.get(f.name().as_str()).filter(|(a, _)| !a.is_null(0)).map(|(a, b)| (cell(a, 0), cell(b, 0)));
        found.push((f.name().clone(), kind_of(f.data_type()), range, tally));
    }

    let key = key_column(&found, rows);
    let columns = found.into_iter().enumerate().map(|(i, (name, kind, range, tally))| {
        let mut c = OverviewColumn { covered: hidden.contains(&name), name, kind, ..OverviewColumn::default() };
        tally.describe(&mut c, rows, range);
        if key == Some(i) {
            tally.as_key(&mut c, whole);
        }
        if c.covered {
            // A list of values, a range or an example would tell what is covered.
            c.values.clear();
            c.spread.clear();
            c.range = None;
            c.notes = tally.covered_notes(&c, rows, key == Some(i));
            c.checks.retain(|k| k.unique || k.rule.ends_with(" is not null"));
        }
        c
    });
    Ok(Overview { rows, whole, bad, columns: columns.collect(), notes })
}

fn bad_rows(exec: &Executor<'_>, table: &str) -> Result<(u64, Vec<(String, u64)>)> {
    let batches: Vec<RecordBatch> = match exec.tables.get(&format!("{table}_reject")) {
        Some(d) => d.read()?.collect::<Result<_>>()?,
        None => exec.store.bad_rows(),
    };
    let mut reasons: BTreeMap<String, u64> = BTreeMap::new();
    let mut bad = 0;
    for b in &batches {
        bad += b.num_rows() as u64;
        let Some(why) = b.column_by_name("_reject_reason") else { continue };
        for i in 0..b.num_rows() {
            let why = format_cell(why, i);
            // Without end when every value is another one.
            if reasons.len() < 1000 || reasons.contains_key(&why) {
                *reasons.entry(why).or_default() += 1;
            }
        }
    }
    Ok((bad, reasons.into_iter().collect()))
}

fn is_text(t: &DataType) -> bool {
    matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
}

fn is_date(t: &DataType) -> bool {
    matches!(t, DataType::Date32 | DataType::Timestamp(..))
}

fn has_size(t: &DataType) -> bool {
    t.is_numeric() || is_date(t)
}

fn can_be_grouped(t: &DataType) -> bool {
    is_text(t) || has_size(t) || *t == DataType::Boolean
}

fn kind_of(t: &DataType) -> &'static str {
    match t {
        t if is_text(t) => "text",
        t if t.is_integer() => "whole number",
        DataType::Decimal128(..) | DataType::Decimal256(..) => "decimal",
        t if t.is_numeric() => "number",
        DataType::Date32 => "date",
        DataType::Timestamp(..) => "time",
        DataType::Boolean => "boolean",
        _ => "other",
    }
}

fn cell(a: &ArrayRef, row: usize) -> String {
    let text = format_cell(a, row);
    match a.data_type() {
        DataType::Timestamp(..) => text.strip_suffix(" 00:00:00").map(str::to_string).unwrap_or(text),
        _ => text,
    }
}

/// Days since 1970 of dates and times; numbers as they are. Only to sort values into parts, so a
/// little inexactness of large numbers does not matter.
fn sizes(a: &ArrayRef) -> Result<Float64Array> {
    let numbers = match a.data_type() {
        DataType::Date32 => cast(&cast(a, &DataType::Int32)?, &DataType::Float64)?,
        DataType::Timestamp(..) => cast(&cast(&cast(a, &DataType::Date32)?, &DataType::Int32)?, &DataType::Float64)?,
        _ => cast(a, &DataType::Float64)?,
    };
    Ok(numbers.as_any().downcast_ref::<Float64Array>().context("numbers")?.clone())
}

fn day(n: f64) -> Option<NaiveDate> {
    NaiveDate::from_ymd_opt(1970, 1, 1)?.checked_add_signed(chrono::TimeDelta::try_days(n as i64)?)
}

/// Equal parts with round ends, about ten of them.
#[derive(Debug, Clone)]
enum Scale {
    Numbers { step: f64, from: f64, decimals: usize },
    /// By this many months, or by days.
    Months(i32),
    Days,
}

impl Scale {
    fn between(least: &ArrayRef, most: &ArrayRef) -> Option<Self> {
        if least.is_null(0) {
            return None;
        }
        let (a, b) = (sizes(least).ok()?.value(0), sizes(most).ok()?.value(0));
        if is_date(least.data_type()) {
            let months = i64::from(day(b)?.year() - day(a)?.year()) * 12 + i64::from(day(b)?.month()) - i64::from(day(a)?.month()) + 1;
            return Some(match months {
                _ if b - a < 14.0 => Self::Days,
                m => Self::Months([1, 3, 12, 24, 60, 120, 240, 600, 1200, 12_000].into_iter().find(|s| m <= i64::from(*s) * 12).unwrap_or(120_000)),
            });
        }
        if !(a.is_finite() && b.is_finite() && b > a) {
            return None;
        }
        let rough = (b - a) / 10.0;
        let ten = 10f64.powf(rough.log10().floor());
        let mut step = [1.0, 2.0, 5.0, 10.0].into_iter().map(|m| m * ten).find(|s| *s >= rough * 0.999).unwrap_or(ten * 10.0);
        if least.data_type().is_integer() {
            step = step.max(1.0);
        }
        let decimals = if step < 1.0 { (-step.log10()).ceil() as usize } else { 0 };
        Some(Self::Numbers { step, from: (a / step).floor(), decimals })
    }

    fn part(&self, v: f64) -> Option<i64> {
        match self {
            Self::Numbers { step, from, .. } => Some((v / step).floor() as i64 - *from as i64),
            Self::Days => Some(v as i64),
            Self::Months(m) => day(v).map(|d| i64::from((d.year() * 12 + d.month0() as i32).div_euclid(*m))),
        }
    }

    /// Where a part begins and ends, for a person to read.
    fn ends(&self, part: i64) -> Option<(String, String)> {
        Some(match self {
            Self::Numbers { step, from, decimals } => {
                let at = |n: f64| format!("{:.decimals$}", (from + n) * step + 0.0);
                (at(part as f64), at(part as f64 + 1.0))
            }
            Self::Days => (day(part as f64)?.to_string(), day(part as f64)?.to_string()),
            Self::Months(m) => {
                let start = part as i32 * m;
                let first = NaiveDate::from_ymd_opt(start.div_euclid(12), start.rem_euclid(12) as u32 + 1, 1)?;
                (first.to_string(), first.checked_add_months(Months::new(*m as u32))?.pred_opt()?.to_string())
            }
        })
    }
}

/// What the different values of one column tell, collected as they come.
struct Tally {
    data_type: DataType,
    scale: Option<Scale>,
    parts: BTreeMap<i64, u64>,
    empty: u64,
    /// Of `empty`, text with nothing in it, which is not NULL.
    blank: u64,
    distinct: u64,
    filled: u64,
    /// Values that are there more than once, and their rows.
    repeated: u64,
    /// All values while they are few.
    all: BTreeMap<String, u64>,
    /// The most frequent ones, the least of them first.
    top: std::collections::BTreeSet<(u64, Reverse<String>)>,
    below_zero: u64,
    no_date: BTreeMap<String, u64>,
    beyond: u64,
    /// Text that is a number, or a date, and some that is neither.
    numbers: u64,
    dates: u64,
    neither: Option<BTreeMap<String, u64>>,
}

impl Tally {
    fn new(data_type: &DataType, scale: Option<Scale>) -> Self {
        Self {
            data_type: data_type.clone(),
            scale,
            parts: BTreeMap::new(),
            empty: 0,
            blank: 0,
            distinct: 0,
            filled: 0,
            repeated: 0,
            all: BTreeMap::new(),
            top: Default::default(),
            below_zero: 0,
            no_date: BTreeMap::new(),
            beyond: 0,
            numbers: 0,
            dates: 0,
            neither: Some(BTreeMap::new()),
        }
    }

    fn add(&mut self, b: &RecordBatch) -> Result<()> {
        if b.num_rows() == 0 {
            return Ok(());
        }
        let v = if is_text(&self.data_type) { cast(b.column(0), &DataType::Utf8)? } else { b.column(0).clone() };
        let n = cast(b.column(1), &DataType::Int64)?;
        let n = n.as_any().downcast_ref::<Int64Array>().context("counts")?;
        let text = v.as_any().downcast_ref::<StringArray>();
        let size = if has_size(&self.data_type) { Some(sizes(&v)?) } else { None };
        for i in 0..b.num_rows() {
            let n = n.value(i) as u64;
            if v.is_null(i) {
                self.empty += n;
                continue;
            }
            if text.is_some_and(|t| t.value(i).trim().is_empty()) {
                self.empty += n;
                self.blank += n;
                continue;
            }
            self.distinct += 1;
            self.filled += n;
            self.repeated += u64::from(n > 1);
            if self.distinct as usize <= FEW + 1 {
                self.all.insert(cell(&v, i), n);
            }
            // Of values that are there once, any ten would do; none is shown then.
            if n > 1 && (self.top.len() < LISTED || self.top.first().is_some_and(|t| n >= t.0)) {
                self.top.insert((n, Reverse(cell(&v, i))));
                if self.top.len() > LISTED {
                    self.top.pop_first();
                }
            }
            if let Some(t) = text {
                self.add_text(t.value(i).trim(), n);
            }
            if let Some(s) = &size {
                self.add_size(s.value(i), n);
            }
        }
        Ok(())
    }

    fn add_text(&mut self, t: &str, n: u64) {
        if is_number(t) {
            self.numbers += n;
        } else if is_day(t) {
            self.dates += n;
        } else if let Some(all) = &mut self.neither {
            *all.entry(t.chars().take(40).collect()).or_default() += n;
            if all.len() > FEW {
                self.neither = None;
            }
        }
    }

    fn add_size(&mut self, v: f64, n: u64) {
        if let Some(p) = self.scale.as_ref().and_then(|s| s.part(v)) {
            *self.parts.entry(p).or_default() += n;
        }
        if !is_date(&self.data_type) {
            self.below_zero += if v < 0.0 { n } else { 0 };
        } else if let Some(d) = day(v) {
            if NO_DATE.contains(&(d.year(), d.month(), d.day())) {
                *self.no_date.entry(d.to_string()).or_default() += n;
            } else if !(1900..=2100).contains(&d.year()) {
                self.beyond += n;
            }
        }
    }

    fn describe(&self, c: &mut OverviewColumn, rows: u64, range: Option<(String, String)>) {
        c.empty = self.empty;
        c.distinct = self.distinct;
        c.range = range;
        if self.repeated > 0 {
            c.values = self.top.iter().rev().map(|(n, v)| (v.0.clone(), *n)).collect();
        }
        if let Some(s) = &self.scale {
            c.spread = self.parts.iter().filter_map(|(p, n)| s.ends(*p).map(|(a, b)| (a, b, *n))).collect();
        }
        let name = plain_or_quoted(&c.name);
        let label = is_label(&c.name);

        // Hardly any row without a value: those are likelier mistakes than the rule.
        if self.filled > 0 && self.empty > 0 && self.empty * 100 <= rows && rows >= 100 {
            c.notes.push(match self.empty {
                1 => "Only 1 row has no value".to_string(),
                n => format!("Only {n} rows have no value"),
            });
            let rule = if self.blank > 0 { format!("coalesce(trim({name}), '') <> ''") } else { format!("{name} is not null") };
            c.checks.push(SuggestedCheck { rule, unique: false, fails: self.empty });
        } else if rows >= ENOUGH && self.filled == 0 {
            c.notes.push("No row has a value".to_string());
        } else if rows >= ENOUGH && self.empty * 2 >= rows {
            c.notes.push(format!("{}% of the rows have no value", ((self.empty * 100 + rows / 2) / rows).min(99)));
        }

        if is_text(&self.data_type) {
            self.describe_text(c, &name, label);
        } else if is_date(&self.data_type) {
            self.describe_dates(c, &name);
        } else if !label && self.below_zero > 0 && self.filled >= ENOUGH && self.below_zero * 20 <= self.filled {
            let least = c.range.as_ref().map_or("", |r| &r.0);
            c.notes.push(match self.below_zero {
                1 => format!("1 row is below 0: {least}"),
                n => format!("{n} rows are below 0, the lowest is {least}"),
            });
            c.checks.push(SuggestedCheck { rule: format!("{name} >= 0"), unique: false, fails: self.below_zero });
        }
    }

    fn describe_text(&self, c: &mut OverviewColumn, name: &str, label: bool) {
        // Values that come back again and again, few enough to look at each.
        let codes = self.distinct as usize <= FEW && self.filled >= self.distinct * 5;
        let mut main: Vec<(&str, u64)> = Vec::new();
        let mut others = 0;
        if codes {
            let mut same: BTreeMap<String, Vec<(&str, u64)>> = BTreeMap::new();
            for (v, n) in &self.all {
                let plain = v.split_whitespace().collect::<Vec<_>>().join(" ").to_lowercase();
                same.entry(plain).or_default().push((v, *n));
            }
            for (_, mut ways) in same {
                ways.sort_by_key(|(v, n)| (Reverse(*n), *v));
                if ways.len() > 1 {
                    let list: Vec<String> = ways.iter().map(|(v, n)| format!("{v:?} ({n})")).collect();
                    c.notes.push(format!("The same value is written in different ways: {}", list.join(" / ")));
                }
                others += ways[1..].iter().map(|w| w.1).sum::<u64>();
                main.push(ways[0]);
            }
        }
        // A list is only suggested for codes, each of them common enough not to be a mistake itself.
        let code = |v: &str| v.len() <= 12 && v.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
        if codes && !label && (2..=LISTED).contains(&main.len()) && self.filled >= 100 && main.iter().all(|(v, n)| code(v) && *n >= 5) {
            let list: Vec<String> = main.iter().map(|(v, _)| format!("'{v}'")).collect();
            c.checks.push(SuggestedCheck { rule: format!("{name} in ({})", list.join(", ")), unique: false, fails: others });
        }
        if label || self.filled < ENOUGH {
            return;
        }
        for (n, number) in [(self.numbers, true), (self.dates, false)] {
            let rest = self.filled - n;
            if let (true, Some(all)) = (rest > 0 && rest * 20 <= self.filled, &self.neither) {
                let mut all: Vec<_> = all.iter().collect();
                all.sort_by_key(|(v, n)| (Reverse(**n), *v));
                let list = all.iter().take(3).map(|(v, _)| format!("{v:?}")).collect::<Vec<_>>().join(" / ");
                c.notes.push(match number {
                    true => format!("All but {rest} of the values are numbers: {list}"),
                    false => format!("All but {rest} of the values are dates: {list}"),
                });
            }
        }
    }

    fn describe_dates(&self, c: &mut OverviewColumn, name: &str) {
        for (d, n) in &self.no_date {
            // For the end of something, such a date is usual.
            let end = is_end(&c.name);
            c.notes.push(match (n, end) {
                (1, false) => format!("1 row has {d}, which often stands for no date"),
                (n, false) => format!("{n} rows have {d}, which often stands for no date"),
                (1, true) => format!("1 row has {d}, which often stands for no end"),
                (n, true) => format!("{n} rows have {d}, which often stands for no end"),
            });
            if !end {
                c.checks.push(SuggestedCheck { rule: format!("{name} <> DATE '{d}'"), unique: false, fails: *n });
            }
        }
        if self.beyond > 0 {
            c.notes.push(match self.beyond {
                1 => "1 row has a date before 1900 or after 2100".to_string(),
                n => format!("{n} rows have a date before 1900 or after 2100"),
            });
            c.checks.push(SuggestedCheck { rule: format!("{name} between DATE '1900-01-01' and DATE '2100-12-31'"), unique: false, fails: self.beyond });
        }
    }

    /// This column seems to tell the rows apart.
    fn as_key(&self, c: &mut OverviewColumn, whole: bool) {
        let fails = self.filled - self.distinct;
        if fails > 0 {
            let (rows, example) = self.top.last().map_or((0, ""), |(n, v)| (*n, v.0.as_str()));
            c.notes.insert(0, match self.repeated {
                1 => format!("1 value is there more than once: {example} ({rows} rows)"),
                n => format!("{n} values are there more than once, such as {example} ({rows} rows)"),
            });
        } else if whole {
            c.notes.insert(0, "Every row has its own value".to_string());
        } else {
            c.notes.insert(0, "No value came twice in the rows that were read".to_string());
        }
        c.checks.insert(0, SuggestedCheck { rule: plain_or_quoted(&c.name), unique: true, fails });
    }

    /// What can be said without telling a value.
    fn covered_notes(&self, c: &OverviewColumn, rows: u64, key: bool) -> Vec<String> {
        let told = |n: &String| n.starts_with("Only ") || n.starts_with("No ") || n.starts_with("Every ") || n.contains("% of the rows have no value");
        let mut out: Vec<String> = c.notes.iter().filter(|n| rows > 0 && told(n)).cloned().collect();
        if key && self.repeated > 0 {
            out.insert(0, match self.repeated {
                1 => "1 value is there more than once".to_string(),
                n => format!("{n} values are there more than once"),
            });
        }
        out
    }
}

type Found = (String, &'static str, Option<(String, String)>, Tally);

/// The column that tells the rows apart: by its name, and because all its values differ. Without
/// one, a column where nearly all do. Never more than one, and none when that is a guess.
fn key_column(all: &[Found], rows: u64) -> Option<usize> {
    if rows < ENOUGH {
        return None;
    }
    let labels = || all.iter().enumerate().filter(|(_, (name, kind, _, t))| is_label(name) && ["text", "whole number"].contains(kind) && t.filled > 0);
    let whole = labels().find(|(_, (.., t))| t.distinct == rows).map(|(i, _)| i);
    whole.or_else(|| labels().find(|(_, (.., t))| t.distinct * 20 >= t.filled * 19 && t.empty * 100 <= rows).map(|(i, _)| i))
}

/// A name for something that is numbered or coded, by the name of the column.
fn is_label(name: &str) -> bool {
    let lower = name.to_lowercase();
    let last = lower.split(|c: char| !c.is_alphanumeric()).rfind(|p| !p.is_empty()).unwrap_or_default();
    ["id", "no", "num", "number", "key", "ref", "code", "uuid"].contains(&last)
        || name.ends_with("ID") || name.ends_with("Id") || name.ends_with("No")
        || ["編號", "號碼", "代碼", "代號", "编号", "号码", "代码", "番号", "コード"].iter().any(|w| name.ends_with(w))
}

/// When something ends: a date far away is usual there.
fn is_end(name: &str) -> bool {
    let lower = name.to_lowercase();
    let words = ["end", "expiry", "expire", "expires", "expiration", "maturity", "to", "until", "till", "close", "closed", "through", "termination"];
    lower.split(|c: char| !c.is_alphanumeric()).any(|p| words.contains(&p)) || ["到期", "結束", "终", "終", "屆滿", "满期", "満期"].iter().any(|w| name.contains(w))
}

fn is_number(t: &str) -> bool {
    let t = t.strip_prefix(['-', '+']).unwrap_or(t);
    let digits = t.bytes().filter(u8::is_ascii_digit).count();
    // A zero in front: a code, not a number.
    let code = t.len() > 1 && t.starts_with('0') && !t.starts_with("0.");
    digits > 0 && !code && t.starts_with(|c: char| c.is_ascii_digit() || c == '.') && t.bytes().all(|b| b.is_ascii_digit() || b == b'.' || b == b',') && t.matches('.').count() <= 1
}

fn is_day(t: &str) -> bool {
    let day = t.get(..10).unwrap_or(t);
    let rest = t.get(10..).unwrap_or_default();
    (rest.is_empty() || rest.starts_with([' ', 'T'])) && ["%Y-%m-%d", "%Y/%m/%d", "%d/%m/%Y"].iter().any(|p| NaiveDate::parse_from_str(day, p).is_ok_and(|d| d.year() > 999))
}

/// As it is written in SQL.
fn plain_or_quoted(name: &str) -> String {
    const WORDS: [&str; 34] = [
        "all", "and", "any", "as", "between", "by", "case", "date", "desc", "distinct", "else", "end", "false", "from", "group", "having", "in", "interval", "is", "join", "like", "limit", "not", "null", "on", "or",
        "order", "select", "table", "time", "timestamp", "true", "values", "where",
    ];
    let plain = name.starts_with(|c: char| c.is_ascii_lowercase() || c == '_') && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    if plain && !WORDS.contains(&name) { name.to_string() } else { quote(name) }
}
