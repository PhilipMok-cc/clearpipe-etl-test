//! Differences of the same kind are put together, so that a person looks for a few causes and not
//! at every row: what kind it is, how many rows, which value all of them share, and how much of the
//! difference in the totals comes from it.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::{Array, StringArray};
use operators::mask_pii_value;

use anyhow::Result;
use datafusion::arrow::array::{ArrayRef, RecordBatch, StringBuilder};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::basic::{Compression, ZstdLevel};
use datafusion::parquet::file::properties::WriterProperties;
use serde::{Deserialize, Serialize};

use super::{cell, ComparedColumn, Comparison, Number, ParityReport};

const EXAMPLES: usize = 3;
/// A column with more pairs of values than this does not have a few codes that were translated.
const PAIRS: usize = 20;
/// Rows that share a value by chance do not point to a cause.
const CHANCE: f64 = 0.001;
/// Kinds that hold a number, such as days, in one column. What comes after these is `Different`.
const NUMBERS: usize = 30;
/// Combinations of kinds that are counted.
const COMBINATIONS: usize = 2000;
/// Different rows that are kept, and rows of each kind that are kept in any case.
const KEPT: usize = 1_000_000;
const KEPT_OF_KIND: usize = 1000;

/// What is different between two values. Narrow on purpose: rows are only put together when the
/// same thing happened to them.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Kind {
    OnlyOld,
    OnlyNew,
    EmptyInNew,
    EmptyInOld,
    SignReversed,
    /// The last decimal differs by one, such as `0.01`.
    LastDecimal(String),
    /// The new number is the old one times this power of ten, or divided by it.
    Times(String),
    DividedBy(String),
    LeadingZeros,
    Spaces,
    UpperLower,
    /// The new date is this many days later; negative is earlier.
    Days(i64),
    /// The same date, written in another way.
    DateFormat,
    /// The new text is the beginning of the old one, with this many characters.
    CutAt(usize),
    /// One value always became another one.
    Replaced(String, String),
    Different,
}

/// Differences of one kind in one column, or rows that only one side has.
#[derive(Debug, Clone)]
pub struct Difference {
    /// None for rows that only one side has.
    pub column: Option<String>,
    pub kind: Kind,
    /// By which it is found in the kept rows.
    pub numbers: Vec<u32>,
    pub rows: usize,
    /// The rule that these rows fall under, by its place.
    pub rule: Option<usize>,
    pub shared: Option<Shared>,
    /// New minus old, for each amount.
    pub amounts: Vec<(String, String)>,
    /// Key, old value and new value. The values are empty for rows that only one side has.
    pub examples: Vec<(String, Option<String>, Option<String>)>,
}

/// All rows of a difference have this value.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Shared {
    pub column: String,
    pub value: String,
    /// Rows with this value on that side, with and without the difference.
    pub of: usize,
}

/// Rows that have the same kinds of difference.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Together {
    pub kinds: Vec<usize>,
    pub rows: usize,
}

/// A difference that somebody has explained: this kind in this column, if the row has that value.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Rule {
    pub column: Option<String>,
    /// [`Kind::id`].
    pub kind: String,
    /// Column and value; for rows that only the new side has, of the new side.
    pub only: Option<(String, String)>,
}

/// The rules by compared column.
pub(super) struct Rules(HashMap<usize, Vec<OneRule>>);

struct OneRule {
    kind: String,
    /// Its place among the rules.
    at: usize,
    only: Option<(usize, String)>,
}

impl Rules {
    pub fn new(all: &[Rule], columns: &[ComparedColumn], old: &Schema, new: &Schema) -> Self {
        let mut out: HashMap<usize, Vec<OneRule>> = HashMap::new();
        for (at, r) in all.iter().enumerate() {
            let column = match &r.column {
                None => ROW,
                Some(c) => match columns.iter().position(|m| m.name.eq_ignore_ascii_case(c)) {
                    Some(i) => i,
                    None => continue,
                },
            };
            let side = if r.kind == Kind::OnlyNew.id() { new } else { old };
            let only = match &r.only {
                None => None,
                Some((c, v)) => match super::find_column(side, c) {
                    Some(i) => Some((i, v.clone())),
                    // Without the column nobody can say that a row is one of them.
                    None => continue,
                },
            };
            out.entry(column).or_default().push(OneRule { kind: r.kind.clone(), at, only });
        }
        Self(out)
    }

    fn of(&self, column: usize, kind: &Kind, row: Row) -> Option<usize> {
        let rules = self.0.get(&column)?;
        let id = kind.id();
        let fits = |r: &&OneRule| r.kind == id && r.only.as_ref().is_none_or(|(i, v)| cell(row.cols[*i], row.at).unwrap_or("") == v);
        rules.iter().find(fits).map(|r| r.at)
    }
}

/// The total of a column with amounts.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Total {
    pub column: String,
    pub old: String,
    pub new: String,
    pub difference: String,
    /// The part of the difference that the tolerance allowed.
    pub allowed: String,
}

/// An exact sum. None after a value that does not fit.
#[derive(Debug, Clone, Copy)]
pub(super) struct Sum(Option<Number>);

impl Default for Sum {
    fn default() -> Self {
        Sum(Some(Number { mantissa: 0, scale: 0 }))
    }
}

impl Sum {
    fn add(&mut self, n: Number, minus: bool) {
        self.0 = self.0.and_then(|s| {
            let scale = s.scale.max(n.scale);
            let v = n.at(scale)?;
            Some(Number { mantissa: s.at(scale)?.checked_add(if minus { v.checked_neg()? } else { v })?, scale })
        });
    }

    fn join(&mut self, other: Sum) {
        match other.0 {
            Some(n) => self.add(n, false),
            None => self.0 = None,
        }
    }

    fn text(self, scale: u32) -> Option<String> {
        self.0.and_then(|n| n.text(scale))
    }
}

/// A column that may hold amounts: every value is a number, and some have decimals. Numbers without
/// decimals are mostly codes, and a total of them says nothing.
#[derive(Default, Clone)]
struct Amount {
    no: bool,
    scale: u32,
    old: Sum,
    new: Sum,
    allowed: Sum,
}

#[derive(Default)]
struct Group {
    numbers: Vec<u32>,
    rows: usize,
    /// The value of each column that all rows had until now.
    shared: Vec<Option<String>>,
    amounts: HashMap<usize, Sum>,
    examples: Vec<(String, Option<String>, Option<String>)>,
}

/// Collects differences while the partitions are compared.
#[derive(Default)]
pub(super) struct Kinds {
    /// By compared column, `usize::MAX` for whole rows; and by the rule that explains it.
    groups: HashMap<(usize, Kind, Option<usize>), Group>,
    /// Given to the groups as they come, because their order is only known at the end.
    next: u32,
    pairs: HashMap<usize, usize>,
    many: HashSet<usize>,
    numbers: HashMap<usize, usize>,
    amounts: Vec<Amount>,
    together: BTreeMap<Vec<u32>, usize>,
    others: usize,
    rows: Option<KeptRows>,
}

const ROW: usize = usize::MAX;

/// A row of one side.
#[derive(Clone, Copy)]
pub(super) struct Row<'a> {
    pub cols: &'a [&'a StringArray],
    pub keys: &'a [usize],
    pub at: usize,
}

impl Kinds {
    pub fn new(columns: usize, rows: Option<KeptRows>) -> Self {
        Self { amounts: vec![Amount::default(); columns], rows, ..Default::default() }
    }

    /// Adds the amounts of a whole side of a partition to the totals.
    pub fn total(&mut self, cmp: &Comparison, cols: &[&StringArray], old: bool) {
        for (m, a) in cmp.columns.iter().zip(&mut self.amounts) {
            a.no |= m.pii;
            if a.no {
                continue;
            }
            let col = cols[if old { m.legacy } else { m.candidate }];
            for v in col.iter().flatten().filter(|v| !v.is_empty()) {
                let Some(n) = Number::parse(v) else {
                    a.no = true;
                    break;
                };
                a.scale = a.scale.max(decimals(v));
                if old { a.old.add(n, false) } else { a.new.add(n, false) }
            }
        }
    }

    pub fn allowed(&mut self, column: usize, old: &str, new: &str) {
        if let (Some(a), Some(b)) = (Number::parse(old), Number::parse(new)) {
            let sum = &mut self.amounts[column].allowed;
            sum.add(b, false);
            sum.add(a, true);
        }
    }

    pub fn cell(&mut self, cmp: &Comparison, column: usize, l: Row, old: Option<&str>, new: Option<&str>) -> u32 {
        let m = &cmp.columns[column];
        let mut kind = kind_of(old, new);
        // A value of personal data must not be in the name of a kind.
        if m.pii && matches!(kind, Kind::Replaced(..)) {
            kind = Kind::Different;
        }
        let rule = cmp.rules.of(column, &kind, l);
        let known = rule.is_some() || self.groups.contains_key(&(column, kind.clone(), None));
        if matches!(kind, Kind::Replaced(..)) && rule.is_none() {
            if self.many.contains(&column) {
                kind = Kind::Different;
            } else if !known {
                let n = self.pairs.entry(column).or_default();
                *n += 1;
                if *n > PAIRS {
                    self.many.insert(column);
                    self.put_pairs_together(column);
                    kind = Kind::Different;
                }
            }
        } else if matches!(kind, Kind::Days(_) | Kind::CutAt(_) | Kind::Times(_) | Kind::DividedBy(_)) && !known {
            let n = self.numbers.entry(column).or_default();
            if *n == NUMBERS {
                kind = Kind::Different;
            } else {
                *n += 1;
            }
        }
        let g = self.groups.entry((column, kind, rule)).or_default();
        let number = g.number(&mut self.next);
        g.see(cmp, l, true);
        let sum = g.amounts.entry(column).or_default();
        for (v, minus) in [(old, true), (new, false)] {
            if let Some(n) = v.and_then(Number::parse) {
                sum.add(n, minus);
            }
        }
        if g.examples.len() < EXAMPLES {
            let show = |v: Option<&str>| v.map(|v| if m.pii { mask_pii_value(v) } else { v.to_string() });
            g.examples.push((cmp.show_key(l.cols, l.keys, l.at), show(old), show(new)));
        }
        number
    }

    pub fn row(&mut self, cmp: &Comparison, row: Row, old: bool) -> Result<()> {
        let kind = if old { Kind::OnlyOld } else { Kind::OnlyNew };
        let rule = cmp.rules.of(ROW, &kind, row);
        let g = self.groups.entry((ROW, kind, rule)).or_default();
        let number = g.number(&mut self.next);
        g.see(cmp, row, old);
        for (i, m) in cmp.columns.iter().enumerate() {
            if self.amounts[i].no {
                continue;
            }
            let v = cell(row.cols[if old { m.legacy } else { m.candidate }], row.at);
            if let Some(n) = v.and_then(Number::parse) {
                g.amounts.entry(i).or_default().add(n, old);
            }
        }
        if g.examples.len() < EXAMPLES {
            g.examples.push((cmp.show_key(row.cols, row.keys, row.at), None, None));
        }
        self.keep(cmp, vec![number], old.then_some(row), (!old).then_some(row))
    }

    /// Counts a different row by its kinds, and keeps it.
    pub fn keep(&mut self, cmp: &Comparison, mut kinds: Vec<u32>, old: Option<Row>, new: Option<Row>) -> Result<()> {
        kinds.sort_unstable();
        if let Some(rows) = &mut self.rows {
            rows.push(cmp, &kinds, old, new)?;
        }
        let full = self.together.len() == COMBINATIONS;
        match self.together.get_mut(&kinds) {
            Some(n) => *n += 1,
            None if full => self.others += 1,
            None => _ = self.together.insert(kinds, 1),
        }
        Ok(())
    }

    fn put_pairs_together(&mut self, column: usize) {
        let mut pairs: Vec<Kind> =
            self.groups.keys().filter(|(c, k, rule)| *c == column && rule.is_none() && matches!(k, Kind::Replaced(..))).map(|(_, k, _)| k.clone()).collect();
        pairs.sort();
        for k in pairs {
            let from = self.groups.remove(&(column, k, None)).expect("it was in the list");
            self.groups.entry((column, Kind::Different, None)).or_default().join(from);
        }
    }

    /// Which values must be counted on each side to know whether a shared one means anything.
    pub fn questions(&self) -> Counts {
        let mut out = Counts::default();
        // A group of one row shares everything with itself; `finish` asks for more than one.
        for ((_, kind, _), g) in self.groups.iter().filter(|(_, g)| g.rows > 1) {
            let side = if *kind == Kind::OnlyNew { &mut out.new } else { &mut out.old };
            for (i, v) in g.shared.iter().enumerate() {
                if let Some(v) = v {
                    side.entry(i).or_default().entry(v.clone()).or_default();
                }
            }
        }
        out
    }

    pub fn finish(mut self, cmp: &Comparison, counts: &Counts, report: &mut ParityReport) -> Result<()> {
        let rows = (report.legacy_rows, report.candidate_rows);
        report.kept_rows = self.rows.take().map(KeptRows::finish).transpose()?.unwrap_or_default();
        let amounts = &self.amounts;
        let is_amount = |i: usize| !amounts[i].no && amounts[i].scale > 0;
        let name = |i: usize| cmp.columns[i].name.clone();
        let mut groups: Vec<_> = self.groups.into_iter().collect();
        // Most rows first, then in the order of the columns, so that reports are repeatable.
        groups.sort_by(|((ac, ak, ar), a), ((bc, bk, br), b)| b.rows.cmp(&a.rows).then(ac.cmp(bc)).then(ak.cmp(bk)).then(ar.cmp(br)));
        let place: HashMap<u32, usize> = groups.iter().enumerate().flat_map(|(i, (_, g))| g.numbers.iter().map(move |n| (*n, i))).collect();
        let mut together: BTreeMap<Vec<usize>, usize> = BTreeMap::new();
        for (kinds, n) in self.together {
            let mut at: Vec<usize> = kinds.iter().map(|k| place[k]).collect();
            at.sort_unstable();
            *together.entry(at).or_default() += n;
        }
        report.together = together.into_iter().map(|(kinds, rows)| Together { kinds, rows }).collect();
        report.others = self.others;
        report.differences = groups
            .into_iter()
            .map(|((column, kind, rule), g)| {
                let new_side = kind == Kind::OnlyNew;
                let (names, counted, all) =
                    if new_side { (&cmp.new_names, &counts.new, rows.1) } else { (&cmp.old_names, &counts.old, rows.0) };
                let own = (column != ROW).then(|| cmp.columns[column].legacy);
                let shared = g
                    .shared
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| Some(*i) != own)
                    .filter_map(|(i, v)| {
                        let v = v.as_ref()?;
                        let of = *counted.get(&i)?.get(v)?;
                        let chance = (of as f64 / all as f64).powf(g.rows as f64);
                        (g.rows > 1 && chance <= CHANCE).then(|| Shared { column: names[i].clone(), value: v.clone(), of })
                    })
                    .min_by_key(|s| s.of);
                let mut sums: Vec<_> = g.amounts.into_iter().filter(|(i, _)| is_amount(*i)).collect();
                sums.sort_by_key(|(i, _)| *i);
                Difference {
                    column: (column != ROW).then(|| name(column)),
                    kind,
                    numbers: g.numbers,
                    rows: g.rows,
                    rule,
                    shared,
                    amounts: sums.into_iter().filter_map(|(i, s)| Some((name(i), s.text(amounts[i].scale)?))).collect(),
                    examples: g.examples,
                }
            })
            .collect();
        report.totals = (0..amounts.len())
            .filter(|&i| is_amount(i))
            .filter_map(|i| {
                let a = &amounts[i];
                let mut difference = a.new;
                difference.add(a.old.0?, true);
                Some(Total {
                    column: name(i),
                    old: a.old.text(a.scale)?,
                    new: a.new.text(a.scale)?,
                    difference: difference.text(a.scale)?,
                    allowed: a.allowed.text(a.scale)?,
                })
            })
            .collect();
        Ok(())
    }
}

impl Group {
    fn number(&mut self, next: &mut u32) -> u32 {
        if self.numbers.is_empty() {
            self.numbers.push(*next);
            *next += 1;
        }
        self.numbers[0]
    }

    fn see(&mut self, cmp: &Comparison, row: Row, old: bool) {
        let personal = if old { &cmp.old_pii } else { &cmp.new_pii };
        let value = |i: usize| cell(row.cols[i], row.at).unwrap_or("");
        if self.rows == 0 {
            self.shared = (0..row.cols.len()).map(|i| (!personal[i]).then(|| value(i).to_string())).collect();
        } else {
            for (i, s) in self.shared.iter_mut().enumerate() {
                if s.as_deref().is_some_and(|s| s != value(i)) {
                    *s = None;
                }
            }
        }
        self.rows += 1;
    }

    fn join(&mut self, other: Group) {
        if self.rows == 0 {
            self.shared = other.shared;
        } else {
            for (a, b) in self.shared.iter_mut().zip(other.shared) {
                if *a != b {
                    *a = None;
                }
            }
        }
        self.numbers.extend(other.numbers);
        self.rows += other.rows;
        for (i, s) in other.amounts {
            self.amounts.entry(i).or_default().join(s);
        }
        self.examples.extend(other.examples);
        self.examples.truncate(EXAMPLES);
    }
}

/// The columns of the file with the kept rows. Each row is one text for each side, a JSON list.
pub(crate) const KINDS: &str = "kinds";
pub(crate) const KEY: &str = "key";
pub(crate) const OLD: &str = "old";
pub(crate) const NEW: &str = "new";

/// The different rows, with personal data masked.
pub(super) struct KeptRows {
    out: ArrowWriter<File>,
    schema: Arc<Schema>,
    columns: [StringBuilder; 4],
    waiting: usize,
    rows: usize,
    of_kind: HashMap<u32, usize>,
}

impl KeptRows {
    pub fn create(path: &Path) -> Result<Self> {
        let schema = Arc::new(Schema::new([KINDS, KEY, OLD, NEW].map(|n| Field::new(n, DataType::Utf8, true)).to_vec()));
        let props = WriterProperties::builder().set_compression(Compression::ZSTD(ZstdLevel::default())).build();
        let out = ArrowWriter::try_new(File::create(path)?, schema.clone(), Some(props))?;
        Ok(Self { out, schema, columns: Default::default(), waiting: 0, rows: 0, of_kind: HashMap::new() })
    }

    fn push(&mut self, cmp: &Comparison, kinds: &[u32], old: Option<Row>, new: Option<Row>) -> Result<()> {
        // A kind with few rows must not be crowded out by one with many.
        let rare = kinds.iter().any(|k| self.of_kind.get(k).is_none_or(|n| *n < KEPT_OF_KIND));
        if self.rows >= KEPT && !rare {
            return Ok(());
        }
        kinds.iter().for_each(|k| *self.of_kind.entry(*k).or_default() += 1);
        let text = |row: Row, personal: &[bool]| {
            let one = |(c, personal): (&&StringArray, &bool)| cell(c, row.at).map(|v| if *personal { mask_pii_value(v) } else { v.to_string() });
            serde_json::to_string(&row.cols.iter().zip(personal).map(one).collect::<Vec<_>>())
        };
        let key = old.or(new).map(|r| cmp.show_key(r.cols, r.keys, r.at));
        let kinds: String = kinds.iter().map(|k| format!(",{k}")).collect();
        self.columns[0].append_value(format!("{kinds},"));
        self.columns[1].append_option(key.filter(|_| !cmp.whole_rows));
        self.columns[2].append_option(old.map(|r| text(r, &cmp.old_pii)).transpose()?);
        self.columns[3].append_option(new.map(|r| text(r, &cmp.new_pii)).transpose()?);
        (self.rows, self.waiting) = (self.rows + 1, self.waiting + 1);
        if self.waiting == 4096 {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        let all: Vec<ArrayRef> = self.columns.iter_mut().map(|c| Arc::new(c.finish()) as ArrayRef).collect();
        self.out.write(&RecordBatch::try_new(self.schema.clone(), all)?)?;
        self.waiting = 0;
        Ok(())
    }

    fn finish(mut self) -> Result<usize> {
        self.flush()?;
        self.out.close()?;
        Ok(self.rows)
    }
}

/// How often a value occurs, by position of the column.
#[derive(Default)]
pub(super) struct Counts {
    pub old: HashMap<usize, HashMap<String, usize>>,
    pub new: HashMap<usize, HashMap<String, usize>>,
}

impl Counts {
    pub fn count(side: &mut HashMap<usize, HashMap<String, usize>>, cols: &[&StringArray]) {
        for (&i, values) in side {
            for r in 0..cols[i].len() {
                if let Some(n) = values.get_mut(cell(cols[i], r).unwrap_or("")) {
                    *n += 1;
                }
            }
        }
    }
}

fn decimals(s: &str) -> u32 {
    s.split_once('.').map_or(0, |(_, f)| f.len() as u32)
}

fn kind_of(old: Option<&str>, new: Option<&str>) -> Kind {
    let (a, b) = match (old, new) {
        (Some(a), Some(b)) => (a, b),
        (Some(_), None) => return Kind::EmptyInNew,
        _ => return Kind::EmptyInOld,
    };
    if a.trim() == b.trim() {
        return Kind::Spaces;
    }
    if let (Some(x), Some(y)) = (Number::parse(a), Number::parse(b)) {
        if x.mantissa == -y.mantissa && x.scale == y.scale {
            return Kind::SignReversed;
        }
        let scale = decimals(a).max(decimals(b));
        if let (true, Some(p), Some(q)) = (scale > 0, x.at(scale), y.at(scale)) {
            if p.checked_sub(q).is_some_and(|d| d.unsigned_abs() == 1) {
                return Kind::LastDecimal(Number { mantissa: 1, scale }.text(scale).unwrap_or_default());
            }
        }
        // Without trailing zeros, numbers that differ by a power of ten have the same digits.
        if let (Some((m, e)), Some((n, f))) = (x.digits(), y.digits()) {
            if m == n && e != f {
                let by = format!("1{}", "0".repeat(e.abs_diff(f) as usize));
                return if f > e { Kind::Times(by) } else { Kind::DividedBy(by) };
            }
        }
        if decimals(a) + decimals(b) > 0 {
            return Kind::Different;
        }
        return Kind::Replaced(a.into(), b.into());
    }
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    if let (Some(x), Some(y)) = (date(a), date(b)) {
        // Digits alone are only a date when the other side is written as one.
        if !(digits(a) && digits(b)) {
            return match (y - x).num_days() {
                0 => Kind::DateFormat,
                n => Kind::Days(n),
            };
        }
    }
    if digits(a) && digits(b) && a.trim_start_matches('0') == b.trim_start_matches('0') {
        return Kind::LeadingZeros;
    }
    if a.to_lowercase() == b.to_lowercase() {
        return Kind::UpperLower;
    }
    if !b.is_empty() && a.starts_with(b) {
        return Kind::CutAt(b.chars().count());
    }
    Kind::Replaced(a.into(), b.into())
}

/// A date, also one with the time 00:00:00: a DATE of Oracle always has a time.
fn date(s: &str) -> Option<chrono::NaiveDate> {
    let s = s.strip_suffix("00:00:00").and_then(|d| d.strip_suffix([' ', 'T'])).unwrap_or(s);
    if s.len() != 8 && s.len() != 10 {
        return None;
    }
    ["%Y-%m-%d", "%Y%m%d", "%Y/%m/%d"].iter().find_map(|f| chrono::NaiveDate::parse_from_str(s, f).ok())
}

impl Kind {
    /// One name for each kind, to recognise it on another day.
    pub fn id(&self) -> String {
        match self {
            Kind::OnlyOld => "only_old".into(),
            Kind::OnlyNew => "only_new".into(),
            Kind::EmptyInNew => "empty_in_new".into(),
            Kind::EmptyInOld => "empty_in_old".into(),
            Kind::SignReversed => "sign_reversed".into(),
            Kind::LastDecimal(by) => format!("last_decimal:{by}"),
            Kind::Times(by) => format!("times:{by}"),
            Kind::DividedBy(by) => format!("divided_by:{by}"),
            Kind::LeadingZeros => "leading_zeros".into(),
            Kind::Spaces => "spaces".into(),
            Kind::UpperLower => "upper_lower".into(),
            Kind::Days(n) => format!("days:{n}"),
            Kind::DateFormat => "date_format".into(),
            Kind::CutAt(n) => format!("cut_at:{n}"),
            Kind::Replaced(a, b) => format!("replaced:{}:{a}:{b}", a.len()),
            Kind::Different => "different".into(),
        }
    }
}

impl std::fmt::Display for Kind {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            Kind::OnlyOld => write!(f, "only the old side has the row"),
            Kind::OnlyNew => write!(f, "only the new side has the row"),
            Kind::EmptyInNew => write!(f, "empty on the new side"),
            Kind::EmptyInOld => write!(f, "empty on the old side"),
            Kind::SignReversed => write!(f, "plus and minus are reversed"),
            Kind::LastDecimal(by) => write!(f, "differs by {by}"),
            Kind::Times(by) => write!(f, "new is {by} times old"),
            Kind::DividedBy(by) => write!(f, "new is old divided by {by}"),
            Kind::LeadingZeros => write!(f, "only leading zeros differ"),
            Kind::Spaces => write!(f, "only spaces around the text differ"),
            Kind::UpperLower => write!(f, "only upper and lower case differ"),
            Kind::Days(n) if *n > 0 => write!(f, "new is {n} day(s) later"),
            Kind::Days(n) => write!(f, "new is {} day(s) earlier", n.abs()),
            Kind::DateFormat => write!(f, "the same date, written differently"),
            Kind::CutAt(n) => write!(f, "new is cut after {n} characters"),
            Kind::Replaced(a, b) => write!(f, "'{a}' became '{b}'"),
            Kind::Different => write!(f, "other values"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kinds_are_narrow() {
        let k = |a: &str, b: &str| kind_of(Some(a), Some(b)).id();
        for (a, b, id) in [
            ("125.35", "125.34", "last_decimal:0.01"), ("10", "10.01", "last_decimal:0.01"), ("10.5", "10.6", "last_decimal:0.1"),
            ("125.35", "125.33", "different"), ("10.00", "10.49", "different"),
            ("1250.00", "-1250.0", "sign_reversed"), ("0.05", "-0.05", "sign_reversed"),
            ("12.34", "1234", "times:100"), ("1234", "12.34", "divided_by:100"), ("5", "500", "times:100"), ("0", "100", "replaced:1:0:100"),
            ("0012", "12", "leading_zeros"), ("12", "0012", "leading_zeros"), ("0012", "13", "replaced:4:0012:13"),
            ("AB ", "AB", "spaces"), ("ab", "AB", "upper_lower"), ("ABCDE", "ABC", "cut_at:3"),
            ("2026-12-28", "2026-12-29", "days:1"), ("2026-12-28", "20261228", "date_format"), ("20261228", "2026/12/27", "days:-1"),
            ("2026-12-28", "2026-12-28 00:00:00", "date_format"), ("2026-12-28T00:00:00", "2026-12-28", "date_format"),
            ("2026-12-28", "2026-12-29 00:00:00", "days:1"), ("2026-12-28", "2026-12-28 00:00:01", "replaced:10:2026-12-28:2026-12-28 00:00:01"),
            ("A", "01", "replaced:1:A:01"), ("5", "6", "replaced:1:5:6"),
        ] {
            assert_eq!(k(a, b), id, "{a} {b}");
        }
        assert_eq!(kind_of(Some("a"), None), Kind::EmptyInNew);
        assert_eq!(kind_of(None, Some("a")), Kind::EmptyInOld);
    }
}
