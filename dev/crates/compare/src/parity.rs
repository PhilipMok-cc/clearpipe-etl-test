//! Compare a legacy output with a ClearPipe output, in bounded memory.
//!
//! Both files are streamed once and split by key hash into temporary partitions; each partition
//! is then compared on its own. Every cell is compared as text in a canonical form, so `10.0` in
//! a CSV equals a decimal `10.00` in Parquet, while `00123` and `123` stay different.

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::BufReader;
use std::path::Path;
use std::sync::{Arc, OnceLock};

use anyhow::{bail, Context, Result};
use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, StringArray, UInt32Array};
use datafusion::arrow::compute::{cast, concat_batches, take_record_batch};
use datafusion::arrow::csv::ReaderBuilder;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
use engine::convert::{format_cell, parse_timestamp_micros};
use engine::{StageData, StageStore, StageWriter};
use futures::StreamExt;
use operators::mask_pii_value;
use regex::Regex;

pub(crate) mod kinds;

pub use kinds::{Difference, Kind, Rule, Shared, Together, Total};
use kinds::{Counts, KeptRows, Kinds, Row, Rules};

const MAX_SAMPLES: usize = 10;
/// Aim for this much text per partition, on each side.
const PARTITION_BYTES: u64 = 64 << 20;
const MEMORY_BUDGET: usize = 256 << 20;

#[derive(Debug, Clone, Default)]
pub struct ParityReport {
    pub legacy_rows: usize,
    pub candidate_rows: usize,
    pub only_in_legacy: usize,
    pub only_in_candidate: usize,
    /// Rows paired by key.
    pub matched_keys: usize,
    pub column_mismatches: HashMap<String, usize>,
    /// Keys that occur more than once on either side. Allowed when both sides hold the same rows.
    pub duplicate_keys: usize,
    /// Legacy columns the candidate does not have. Any entry fails the comparison.
    pub missing_columns: Vec<String>,
    /// Columns that both sides have, without the key.
    pub compared_columns: usize,
    /// Candidate columns the legacy file does not have; reported only.
    pub extra_columns: Vec<String>,
    pub sample_diffs: Vec<String>,
    /// Paired rows with at least one difference.
    pub different_rows: usize,
    /// The differences by kind, most rows first. A row with two differences is in two of them.
    pub differences: Vec<Difference>,
    pub totals: Vec<Total>,
    /// Which kinds the different rows have, by place in `differences`, and how many rows.
    pub together: Vec<Together>,
    /// Rows whose combination of kinds is not in `together`, because there are too many.
    pub others: usize,
    /// All columns of each side, in the order of the kept rows.
    pub old_columns: Vec<String>,
    pub new_columns: Vec<String>,
    /// Different rows that were kept, if asked for.
    pub kept_rows: usize,
    pub passed: bool,
}

/// What to compare, and how.
#[derive(Default)]
pub struct Ask<'a> {
    /// Which row belongs to which. Without any, whole rows are compared.
    pub keys: &'a [String],
    /// Columns of either side that are not compared.
    pub skip: &'a [String],
    /// Differences between numbers up to this one are allowed; empty is none.
    pub tolerance: &'a str,
    /// Columns with personal data, which are masked wherever a value is shown or kept.
    pub personal: HashSet<String>,
    /// Differences that somebody has explained; their rows are counted apart.
    pub explained: &'a [Rule],
    /// Keep the rows with a difference in this file.
    pub rows: Option<&'a Path>,
    /// Ends the work between two parts when a person stops it.
    pub live: Option<&'a engine::Progress>,
}

/// Compare legacy DataStage output against candidate ClearPipe output column by column.
///
/// Supports CSV and Parquet in any combination. `tolerance` applies to numbers. Values of
/// `pii_cols`, including key columns, are masked in the samples.
pub async fn verify_parity(
    legacy_path: &Path,
    candidate_path: &Path,
    key_cols: &[String],
    tolerance: &str,
    pii_cols: &HashSet<String>,
) -> Result<ParityReport> {
    if key_cols.is_empty() {
        bail!("parity needs at least one key column");
    }
    verify_files(legacy_path, candidate_path, &Ask { keys: key_cols, tolerance, personal: pii_cols.clone(), ..Ask::default() }).await
}

/// Compare two files, CSV or Parquet.
pub async fn verify_files(old: &Path, new: &Path, ask: &Ask<'_>) -> Result<ParityReport> {
    let store = StageStore::new(MEMORY_BUDGET)?;
    let parts = parts_for(text_size(old)?.max(text_size(new)?));
    let mut a = Reading::new("legacy", ask, parts, &store);
    a.file(old).await?;
    let mut b = Reading::new("candidate", ask, parts, &store);
    b.file(new).await?;
    // A CSV cannot tell an empty string from NULL.
    compare_sides(a.finish()?, b.finish()?, is_csv(old) || is_csv(new), ask)
}

/// Compare two sides that were read completely.
/// `empty_is_null`: one of them cannot tell an empty text from no value.
pub fn compare_sides(old: Side, new: Side, empty_is_null: bool, ask: &Ask) -> Result<ParityReport> {
    let tolerance = if ask.tolerance.trim().is_empty() { "0" } else { ask.tolerance.trim() };
    let tolerance = Number::parse(tolerance)
        .filter(|n| n.mantissa >= 0)
        .with_context(|| format!("invalid tolerance '{tolerance}' (expected a number such as 0.01)"))?;
    let skips = |name: &str| ask.skip.iter().any(|s| s.eq_ignore_ascii_case(name));
    for s in ask.skip {
        // A name that is on no side is a typing mistake, and must not be passed over.
        if find_column(&old.schema, s).is_none() && find_column(&new.schema, s).is_none() {
            bail!("neither side has the column '{s}' to leave out");
        }
        if ask.keys.iter().any(|k| k.eq_ignore_ascii_case(s)) {
            bail!("the key column '{s}' cannot be left out");
        }
    }

    let mut report = ParityReport { legacy_rows: old.rows(), candidate_rows: new.rows(), ..Default::default() };
    let whole_rows = ask.keys.is_empty();
    let mut columns = Vec::new();
    let mut used: HashSet<usize> = if whole_rows { HashSet::new() } else { new.keys.iter().copied().collect() };
    for (li, f) in old.schema.fields().iter().enumerate() {
        if !whole_rows && old.keys.contains(&li) || skips(f.name()) {
            continue;
        }
        match find_column(&new.schema, f.name()) {
            Some(ci) => {
                used.insert(ci);
                columns.push(ComparedColumn { name: f.name().clone(), legacy: li, candidate: ci, pii: is_pii(&ask.personal, f.name()) });
            }
            None => report.missing_columns.push(f.name().clone()),
        }
    }
    for (ci, f) in new.schema.fields().iter().enumerate() {
        if !used.contains(&ci) && !skips(f.name()) {
            report.extra_columns.push(f.name().clone());
        }
    }
    if whole_rows && !(report.missing_columns.is_empty() && report.extra_columns.is_empty()) {
        let all: Vec<&str> = report.missing_columns.iter().chain(&report.extra_columns).map(String::as_str).collect();
        bail!("without a key both sides must have the same columns; only one side has: {}", all.join(", "));
    }

    report.compared_columns = columns.len();
    let names = |s: &Schema| s.fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>();
    let personal = |s: &Schema| s.fields().iter().map(|f| is_pii(&ask.personal, f.name())).collect::<Vec<_>>();
    (report.old_columns, report.new_columns) = (names(&old.schema), names(&new.schema));
    let cmp = Comparison {
        rules: Rules::new(ask.explained, &columns, &old.schema, &new.schema),
        columns,
        old_names: names(&old.schema),
        new_names: names(&new.schema),
        old_pii: personal(&old.schema),
        new_pii: personal(&new.schema),
        key_pii: old.keys.iter().map(|k| is_pii(&ask.personal, old.schema.field(*k).name())).collect(),
        tolerance,
        empty_is_null,
        whole_rows,
    };
    let mut kinds = Kinds::new(cmp.columns.len(), ask.rows.map(KeptRows::create).transpose()?);
    let go_on = || match ask.live.is_some_and(engine::Progress::stopped) {
        true => bail!("stopped"),
        false => Ok(()),
    };
    for (l, c) in old.parts.iter().zip(&new.parts) {
        go_on()?;
        cmp.partition(&load(l)?, &old.keys, &load(c)?, &new.keys, &mut report, &mut kinds)?;
    }
    let mut counts = kinds.questions();
    for (side, parts) in [(&mut counts.old, &old.parts), (&mut counts.new, &new.parts)] {
        // Nothing to ask: do not read the side again.
        if side.is_empty() {
            continue;
        }
        for part in parts {
            go_on()?;
            Counts::count(side, &text_columns(&load(part)?));
        }
    }
    kinds.finish(&cmp, &counts, &mut report)?;

    report.passed = report.only_in_legacy == 0
        && report.only_in_candidate == 0
        && report.column_mismatches.is_empty()
        && report.missing_columns.is_empty()
        && report.legacy_rows == report.candidate_rows;
    Ok(report)
}

fn is_pii(pii_cols: &HashSet<String>, name: &str) -> bool {
    pii_cols.iter().any(|p| p.eq_ignore_ascii_case(name))
}

/// Exact name first, then ignoring case (legacy exports are often upper case).
fn find_column(schema: &Schema, name: &str) -> Option<usize> {
    let fields = schema.fields();
    fields
        .iter()
        .position(|f| f.name() == name)
        .or_else(|| fields.iter().position(|f| f.name().eq_ignore_ascii_case(name)))
}

fn is_csv(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("csv") || e.eq_ignore_ascii_case("txt"))
}

/// About how much text a file or a folder with files holds.
pub(crate) fn text_size(path: &Path) -> Result<u64> {
    let size = |p: &Path| std::fs::metadata(p).map(|m| m.len());
    let bytes = if path.is_dir() {
        std::fs::read_dir(path)?.filter_map(|e| size(&e.ok()?.path()).ok()).sum()
    } else {
        size(path).with_context(|| format!("cannot open '{}'", path.display()))?
    };
    // Parquet expands a lot when turned into text.
    Ok(if is_csv(path) { bytes } else { bytes.saturating_mul(8) })
}

/// Both sides must be split into the same number of parts.
pub(crate) fn parts_for(text: u64) -> usize {
    (text / PARTITION_BYTES + 1).min(512) as usize
}

/// One side as text columns, split by key hash.
pub struct Side {
    schema: SchemaRef,
    keys: Vec<usize>,
    parts: Vec<StageData>,
}

impl Side {
    pub fn rows(&self) -> usize {
        self.parts.iter().map(|p| p.rows() as usize).sum()
    }
}

/// Takes the rows of one side.
pub struct Reading {
    label: &'static str,
    key_cols: Vec<String>,
    skip: Vec<String>,
    keys: Vec<usize>,
    writers: Vec<StageWriter>,
    schema: Option<SchemaRef>,
}

impl Reading {
    pub fn new(label: &'static str, ask: &Ask, parts: usize, store: &StageStore) -> Self {
        let writers = if parts == 1 { vec![store.writer()] } else { store.spill_writers(parts) };
        Self { label, key_cols: ask.keys.to_vec(), skip: ask.skip.to_vec(), keys: Vec::new(), writers, schema: None }
    }

    async fn file(&mut self, path: &Path) -> Result<()> {
        if is_csv(path) {
            return read_csv_text(path, self);
        }
        let config = SessionConfig::new()
            .with_target_partitions(1)
            .set_bool("datafusion.execution.parquet.schema_force_view_types", false);
        let ctx = SessionContext::new_with_config(config);
        let p = path.to_str().context("non-UTF8 dataset path")?;
        let df = ctx
            .read_parquet(p, ParquetReadOptions::default())
            .await
            .with_context(|| format!("cannot read {} '{p}'", self.label))?;
        let mut stream = df.execute_stream().await?;
        self.push(&RecordBatch::new_empty(stream.schema()))?;
        while let Some(b) = stream.next().await {
            self.push(&b?)?;
        }
        Ok(())
    }

    /// The first batch, which may be empty, says which columns there are.
    pub fn push(&mut self, batch: &RecordBatch) -> Result<()> {
        self.push_text(&as_text(batch)?)
    }

    pub fn finish(self) -> Result<Side> {
        let schema = self.schema.with_context(|| format!("the {} side has no columns", self.label))?;
        let parts = self.writers.into_iter().map(StageWriter::finish).collect::<Result<_>>()?;
        Ok(Side { schema, keys: self.keys, parts })
    }

    fn push_text(&mut self, batch: &RecordBatch) -> Result<()> {
        if self.schema.is_none() {
            let schema = batch.schema();
            self.keys = if self.key_cols.is_empty() {
                // All columns, in an order that does not depend on the side.
                let of = |i: &usize| schema.field(*i).name().to_lowercase();
                let mut all: Vec<usize> = (0..schema.fields().len()).filter(|i| !self.skip.iter().any(|s| s.to_lowercase() == of(i))).collect();
                all.sort_by_key(of);
                all
            } else {
                let one = |k: &String| find_column(&schema, k).with_context(|| format!("{} dataset missing key column '{k}'", self.label));
                self.key_cols.iter().map(one).collect::<Result<_>>()?
            };
            for w in &mut self.writers {
                w.push(RecordBatch::new_empty(schema.clone()))?;
            }
            self.schema = Some(schema);
        }
        if self.writers.len() == 1 {
            return self.writers[0].push(batch.clone());
        }
        let n = self.writers.len();
        let mut rows: Vec<Vec<u32>> = vec![Vec::new(); n];
        let cols = text_columns(batch);
        for r in 0..batch.num_rows() {
            let mut h = DefaultHasher::new();
            row_key(&cols, &self.keys, r).hash(&mut h);
            rows[(h.finish() % n as u64) as usize].push(r as u32);
        }
        for (w, r) in self.writers.iter_mut().zip(rows) {
            if !r.is_empty() {
                w.push(take_record_batch(batch, &UInt32Array::from(r))?)?;
            }
        }
        Ok(())
    }
}

/// Read every CSV column as text: guessing types would turn `00123` into 123.
fn read_csv_text(path: &Path, out: &mut Reading) -> Result<()> {
    let open = || File::open(path).with_context(|| format!("cannot open '{}'", path.display()));
    let header = csv::ReaderBuilder::new()
        .from_reader(BufReader::new(open()?))
        .headers()
        .with_context(|| format!("cannot read the header of '{}'", path.display()))?
        .clone();
    let fields: Vec<Field> = header
        .iter()
        .map(|h| Field::new(h.trim_start_matches('\u{feff}').trim(), DataType::Utf8, true))
        .collect();
    let schema = Arc::new(Schema::new(fields));
    out.push_text(&RecordBatch::new_empty(schema.clone()))?;
    let reader = ReaderBuilder::new(schema)
        .with_header(true)
        .with_batch_size(8192)
        .build_buffered(BufReader::with_capacity(1 << 20, open()?))?;
    for batch in reader {
        out.push_text(&batch.with_context(|| format!("bad CSV row in '{}'", path.display()))?)?;
    }
    Ok(())
}

pub(crate) fn as_text(batch: &RecordBatch) -> Result<RecordBatch> {
    let cols = batch
        .columns()
        .iter()
        .map(|c| -> Result<ArrayRef> {
            Ok(match c.data_type() {
                DataType::Timestamp(_, _) | DataType::Float32 | DataType::Float64 => {
                    let text: StringArray =
                        (0..c.len()).map(|r| c.is_valid(r).then(|| format_cell(c, r))).collect();
                    Arc::new(text)
                }
                _ => cast(c, &DataType::Utf8)
                    .with_context(|| format!("cannot compare a column of type {}", c.data_type()))?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let fields: Vec<Field> = batch
        .schema()
        .fields()
        .iter()
        .map(|f| Field::new(f.name(), DataType::Utf8, true))
        .collect();
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?)
}

fn load(part: &StageData) -> Result<RecordBatch> {
    Ok(concat_batches(part.schema(), &part.load()?)?)
}

fn text_columns(batch: &RecordBatch) -> Vec<&StringArray> {
    batch
        .columns()
        .iter()
        .map(|c| c.as_any().downcast_ref::<StringArray>().expect("all columns are text"))
        .collect()
}

fn cell(col: &StringArray, row: usize) -> Option<&str> {
    col.is_valid(row).then(|| col.value(row))
}

/// Unambiguous composite key: `("a", "bc")` and `("ab", "c")` differ. An empty key equals NULL.
fn row_key(cols: &[&StringArray], keys: &[usize], row: usize) -> String {
    let mut out = String::new();
    for &k in keys {
        let v = canonical(cell(cols[k], row).unwrap_or(""));
        out.push_str(&format!("{}:{v}", v.len()));
    }
    out
}

/// Plain decimal number. `None` for anything else, including digits with extra leading zeros,
/// which are codes rather than amounts.
#[derive(Debug, Clone, Copy)]
struct Number {
    mantissa: i128,
    scale: u32,
}

impl Number {
    fn parse(s: &str) -> Option<Self> {
        let unsigned = s.strip_prefix('-').unwrap_or(s);
        let (int, frac) = unsigned.split_once('.').unwrap_or((unsigned, ""));
        let digits = |t: &str| t.bytes().all(|b| b.is_ascii_digit());
        if int.is_empty() || !digits(int) || !digits(frac) || (int.len() > 1 && int.starts_with('0')) {
            return None;
        }
        let frac = frac.trim_end_matches('0');
        let mut mantissa = 0i128;
        for b in int.bytes().chain(frac.bytes()) {
            mantissa = mantissa.checked_mul(10)?.checked_add((b - b'0') as i128)?;
        }
        Some(Self {
            mantissa: if s.starts_with('-') { -mantissa } else { mantissa },
            scale: frac.len() as u32,
        })
    }

    fn at(self, scale: u32) -> Option<i128> {
        self.mantissa.checked_mul(10i128.checked_pow(scale - self.scale)?)
    }

    /// Digits without trailing zeros, and the power of ten they stand for. None for zero.
    fn digits(self) -> Option<(i128, i64)> {
        let (mut m, mut e) = (self.mantissa, -i64::from(self.scale));
        while m != 0 && m % 10 == 0 {
            (m, e) = (m / 10, e + 1);
        }
        (m != 0).then_some((m, e))
    }

    /// With this many decimals, which must be enough for the number.
    fn text(self, scale: u32) -> Option<String> {
        let m = self.at(scale.max(self.scale))?;
        let scale = scale.max(self.scale) as usize;
        let digits = format!("{:0>1$}", m.unsigned_abs(), scale + 1);
        let (int, frac) = digits.split_at(digits.len() - scale);
        Some(format!("{}{int}{}{frac}", if m < 0 { "-" } else { "" }, if scale > 0 { "." } else { "" }))
    }

    fn within(self, other: Self, tolerance: Self) -> bool {
        let scale = self.scale.max(other.scale).max(tolerance.scale);
        let diff = || self.at(scale)?.checked_sub(other.at(scale)?)?.checked_abs();
        matches!((diff(), tolerance.at(scale)), (Some(d), Some(t)) if d <= t)
    }
}

/// One spelling per value: trailing decimal zeros and timestamp layout do not matter.
pub(crate) fn canonical_text(s: &str) -> String {
    canonical(s)
}

/// One spelling per value.
fn canonical(s: &str) -> String {
    static TS: OnceLock<Regex> = OnceLock::new();
    if let Some(n) = Number::parse(s) {
        return format!("{}e-{}", n.mantissa, n.scale);
    }
    let ts = TS.get_or_init(|| {
        Regex::new(r"^\d{4}-\d\d-\d\d[ T]\d\d:\d\d:\d\d(\.\d{1,6}0*)?$").expect("valid regex")
    });
    if s.len() >= 19 && ts.is_match(s) {
        if let Ok(micros) = parse_timestamp_micros(s) {
            return format!("ts{micros}");
        }
    }
    s.to_string()
}

/// Whether two values are the same when no difference is allowed.
pub(crate) fn same(a: Option<&str>, b: Option<&str>, empty_is_null: bool) -> bool {
    let value = |v: Option<&str>| v.filter(|v| !(empty_is_null && v.is_empty())).map(canonical);
    a == b || value(a) == value(b)
}

struct ComparedColumn {
    name: String,
    legacy: usize,
    candidate: usize,
    pii: bool,
}

struct Comparison {
    columns: Vec<ComparedColumn>,
    old_names: Vec<String>,
    new_names: Vec<String>,
    old_pii: Vec<bool>,
    new_pii: Vec<bool>,
    key_pii: Vec<bool>,
    tolerance: Number,
    empty_is_null: bool,
    /// There is no key: a row is only there or not.
    whole_rows: bool,
    rules: Rules,
}

impl Comparison {
    fn partition(
        &self,
        l_batch: &RecordBatch,
        l_keys: &[usize],
        c_batch: &RecordBatch,
        c_keys: &[usize],
        report: &mut ParityReport,
        kinds: &mut Kinds,
    ) -> Result<()> {
        let (l, c) = (text_columns(l_batch), text_columns(c_batch));
        kinds.total(self, &l, true);
        kinds.total(self, &c, false);
        // Rows by key, in order of first appearance so that reports are repeatable.
        let mut index: HashMap<String, usize> = HashMap::new();
        let mut groups: Vec<(Vec<usize>, Vec<usize>)> = Vec::new();
        let mut group_of = |key: String, groups: &mut Vec<(Vec<usize>, Vec<usize>)>| {
            *index.entry(key).or_insert_with(|| {
                groups.push((Vec::new(), Vec::new()));
                groups.len() - 1
            })
        };
        for r in 0..l_batch.num_rows() {
            let g = group_of(row_key(&l, l_keys, r), &mut groups);
            groups[g].0.push(r);
        }
        for r in 0..c_batch.num_rows() {
            let g = group_of(row_key(&c, c_keys, r), &mut groups);
            groups[g].1.push(r);
        }

        for (mut lr, mut cr) in groups {
            if (lr.len() > 1 || cr.len() > 1) && !self.whole_rows {
                report.duplicate_keys += 1;
                self.drop_identical_rows(&l, &mut lr, &c, &mut cr, report);
            }
            let pairs = lr.len().min(cr.len());
            report.matched_keys += pairs;
            for (&a, &b) in lr.iter().zip(&cr) {
                self.compare_row(Row { cols: &l, keys: l_keys, at: a }, Row { cols: &c, keys: c_keys, at: b }, report, kinds)?;
            }
            report.only_in_legacy += lr.len() - pairs;
            report.only_in_candidate += cr.len() - pairs;
            for &r in &lr[pairs..] {
                kinds.row(self, Row { cols: &l, keys: l_keys, at: r }, true)?;
                self.sample(report, || format!("ONLY_LEGACY key={}", self.show_key(&l, l_keys, r)));
            }
            for &r in &cr[pairs..] {
                kinds.row(self, Row { cols: &c, keys: c_keys, at: r }, false)?;
                self.sample(report, || format!("ONLY_CANDIDATE key={}", self.show_key(&c, c_keys, r)));
            }
        }
        Ok(())
    }

    /// Rows sharing a key are compared as a set: first remove those that are the same on both
    /// sides, then put the rest in a fixed order so they can be paired.
    fn drop_identical_rows(
        &self,
        l: &[&StringArray],
        lr: &mut Vec<usize>,
        c: &[&StringArray],
        cr: &mut Vec<usize>,
        report: &mut ParityReport,
    ) {
        let row = |cols: &[&StringArray], idx: fn(&ComparedColumn) -> usize, r: usize| -> Vec<Option<String>> {
            self.columns.iter().map(|m| self.value(cols[idx(m)], r).map(canonical)).collect()
        };
        let mut unmatched: HashMap<Vec<Option<String>>, Vec<usize>> = HashMap::new();
        for &r in cr.iter() {
            unmatched.entry(row(c, |m| m.candidate, r)).or_default().push(r);
        }
        let before = lr.len();
        lr.retain(|&r| unmatched.get_mut(&row(l, |m| m.legacy, r)).and_then(Vec::pop).is_none());
        report.matched_keys += before - lr.len();
        *cr = unmatched.into_values().flatten().collect();
        lr.sort_by_cached_key(|&r| row(l, |m| m.legacy, r));
        cr.sort_by_cached_key(|&r| row(c, |m| m.candidate, r));
    }

    fn compare_row(
        &self,
        l: Row,
        c: Row,
        report: &mut ParityReport,
        kinds: &mut Kinds,
    ) -> Result<()> {
        let mut groups = Vec::new();
        for (i, m) in self.columns.iter().enumerate() {
            let (a, b) = (self.value(l.cols[m.legacy], l.at), self.value(c.cols[m.candidate], c.at));
            if a == b {
                continue;
            }
            if self.equal(a, b) {
                if let (Some(a), Some(b)) = (a, b) {
                    kinds.allowed(i, a, b);
                }
                continue;
            }
            groups.push(kinds.cell(self, i, l, a, b));
            *report.column_mismatches.entry(m.name.clone()).or_default() += 1;
            self.sample(report, || {
                let show = |v: Option<&str>| match v {
                    None => "NULL".to_string(),
                    Some(v) if m.pii => mask_pii_value(v),
                    Some(v) => v.to_string(),
                };
                format!(
                    "MISMATCH key={} col={} legacy='{}' candidate='{}'",
                    self.show_key(l.cols, l.keys, l.at),
                    m.name,
                    show(a),
                    show(b)
                )
            });
        }
        if !groups.is_empty() {
            report.different_rows += 1;
            kinds.keep(self, groups, Some(l), Some(c))?;
        }
        Ok(())
    }

    fn value<'a>(&self, col: &'a StringArray, row: usize) -> Option<&'a str> {
        cell(col, row).filter(|v| !(self.empty_is_null && v.is_empty()))
    }

    fn equal(&self, a: Option<&str>, b: Option<&str>) -> bool {
        let (Some(a), Some(b)) = (a, b) else {
            return a.is_none() && b.is_none();
        };
        if a == b {
            return true;
        }
        match (Number::parse(a), Number::parse(b)) {
            (Some(x), Some(y)) => x.within(y, self.tolerance),
            _ => canonical(a) == canonical(b),
        }
    }

    fn show_key(&self, cols: &[&StringArray], keys: &[usize], row: usize) -> String {
        keys.iter()
            .zip(&self.key_pii)
            .map(|(&k, &pii)| match cell(cols[k], row) {
                None => "NULL".to_string(),
                Some(v) if pii => mask_pii_value(v),
                Some(v) => v.to_string(),
            })
            .collect::<Vec<_>>()
            .join("|")
    }

    fn sample(&self, report: &mut ParityReport, text: impl FnOnce() -> String) {
        if report.sample_diffs.len() < MAX_SAMPLES {
            report.sample_diffs.push(text());
        }
    }
}
