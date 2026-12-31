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
    /// Candidate columns the legacy file does not have; reported only.
    pub extra_columns: Vec<String>,
    pub sample_diffs: Vec<String>,
    pub passed: bool,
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
    let tolerance = Number::parse(tolerance.trim())
        .filter(|n| n.mantissa >= 0)
        .with_context(|| format!("invalid tolerance '{tolerance}' (expected a number such as 0.01)"))?;

    let store = StageStore::new(MEMORY_BUDGET)?;
    let parts = estimate_partitions(legacy_path)?.max(estimate_partitions(candidate_path)?);
    let legacy = Side::read(legacy_path, "legacy", key_cols, parts, &store).await?;
    let candidate = Side::read(candidate_path, "candidate", key_cols, parts, &store).await?;

    let mut report = ParityReport {
        legacy_rows: legacy.rows(),
        candidate_rows: candidate.rows(),
        ..Default::default()
    };
    let mut columns = Vec::new();
    let mut used: HashSet<usize> = candidate.keys.iter().copied().collect();
    for (li, f) in legacy.schema.fields().iter().enumerate() {
        if legacy.keys.contains(&li) {
            continue;
        }
        match find_column(&candidate.schema, f.name()) {
            Some(ci) => {
                used.insert(ci);
                columns.push(ComparedColumn {
                    name: f.name().clone(),
                    legacy: li,
                    candidate: ci,
                    pii: is_pii(pii_cols, f.name()),
                });
            }
            None => report.missing_columns.push(f.name().clone()),
        }
    }
    for (ci, f) in candidate.schema.fields().iter().enumerate() {
        if !used.contains(&ci) {
            report.extra_columns.push(f.name().clone());
        }
    }

    let cmp = Comparison {
        columns,
        key_pii: key_cols.iter().map(|k| is_pii(pii_cols, k)).collect(),
        tolerance,
        // A CSV cannot tell an empty string from NULL.
        empty_is_null: is_csv(legacy_path) || is_csv(candidate_path),
    };
    for (l, c) in legacy.parts.iter().zip(&candidate.parts) {
        cmp.partition(&load(l)?, &legacy.keys, &load(c)?, &candidate.keys, &mut report);
    }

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

fn estimate_partitions(path: &Path) -> Result<usize> {
    let size = |p: &Path| std::fs::metadata(p).map(|m| m.len());
    let bytes = if path.is_dir() {
        std::fs::read_dir(path)?.filter_map(|e| size(&e.ok()?.path()).ok()).sum()
    } else {
        size(path).with_context(|| format!("cannot open '{}'", path.display()))?
    };
    // Parquet expands a lot when turned into text.
    let text = if is_csv(path) { bytes } else { bytes.saturating_mul(8) };
    Ok((text / PARTITION_BYTES + 1).min(512) as usize)
}

/// One input file as text columns, split by key hash.
struct Side {
    schema: SchemaRef,
    keys: Vec<usize>,
    parts: Vec<StageData>,
}

impl Side {
    async fn read(
        path: &Path,
        label: &str,
        key_cols: &[String],
        parts: usize,
        store: &StageStore,
    ) -> Result<Self> {
        let mut splitter = Splitter {
            label,
            key_cols,
            keys: Vec::new(),
            writers: if parts == 1 { vec![store.writer()] } else { store.spill_writers(parts) },
            schema: None,
        };
        if is_csv(path) {
            read_csv_text(path, &mut splitter)?;
        } else {
            let config = SessionConfig::new()
                .with_target_partitions(1)
                .set_bool("datafusion.execution.parquet.schema_force_view_types", false);
            let ctx = SessionContext::new_with_config(config);
            let p = path.to_str().context("non-UTF8 dataset path")?;
            let df = ctx
                .read_parquet(p, ParquetReadOptions::default())
                .await
                .with_context(|| format!("cannot read {label} '{p}'"))?;
            let mut stream = df.execute_stream().await?;
            splitter.push(&as_text(&RecordBatch::new_empty(stream.schema()))?)?;
            while let Some(b) = stream.next().await {
                splitter.push(&as_text(&b?)?)?;
            }
        }
        let schema = splitter.schema.context("input has no columns")?;
        let parts = splitter.writers.into_iter().map(StageWriter::finish).collect::<Result<_>>()?;
        Ok(Self { schema, keys: splitter.keys, parts })
    }

    fn rows(&self) -> usize {
        self.parts.iter().map(|p| p.rows() as usize).sum()
    }
}

struct Splitter<'a> {
    label: &'a str,
    key_cols: &'a [String],
    keys: Vec<usize>,
    writers: Vec<StageWriter>,
    schema: Option<SchemaRef>,
}

impl Splitter<'_> {
    fn push(&mut self, batch: &RecordBatch) -> Result<()> {
        if self.schema.is_none() {
            let schema = batch.schema();
            self.keys = self
                .key_cols
                .iter()
                .map(|k| {
                    find_column(&schema, k)
                        .with_context(|| format!("{} dataset missing key column '{k}'", self.label))
                })
                .collect::<Result<_>>()?;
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
fn read_csv_text(path: &Path, out: &mut Splitter) -> Result<()> {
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
    out.push(&RecordBatch::new_empty(schema.clone()))?;
    let reader = ReaderBuilder::new(schema)
        .with_header(true)
        .with_batch_size(8192)
        .build_buffered(BufReader::with_capacity(1 << 20, open()?))?;
    for batch in reader {
        out.push(&batch.with_context(|| format!("bad CSV row in '{}'", path.display()))?)?;
    }
    Ok(())
}

fn as_text(batch: &RecordBatch) -> Result<RecordBatch> {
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

fn cell<'a>(col: &'a StringArray, row: usize) -> Option<&'a str> {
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
        let mantissa: i128 = format!("{int}{frac}").parse().ok()?;
        Some(Self {
            mantissa: if s.starts_with('-') { -mantissa } else { mantissa },
            scale: frac.len() as u32,
        })
    }

    fn at(self, scale: u32) -> Option<i128> {
        self.mantissa.checked_mul(10i128.checked_pow(scale - self.scale)?)
    }

    fn within(self, other: Self, tolerance: Self) -> bool {
        let scale = self.scale.max(other.scale).max(tolerance.scale);
        let diff = || self.at(scale)?.checked_sub(other.at(scale)?)?.checked_abs();
        matches!((diff(), tolerance.at(scale)), (Some(d), Some(t)) if d <= t)
    }
}

/// One spelling per value: trailing decimal zeros and timestamp layout do not matter.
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

struct ComparedColumn {
    name: String,
    legacy: usize,
    candidate: usize,
    pii: bool,
}

struct Comparison {
    columns: Vec<ComparedColumn>,
    key_pii: Vec<bool>,
    tolerance: Number,
    empty_is_null: bool,
}

impl Comparison {
    fn partition(
        &self,
        l_batch: &RecordBatch,
        l_keys: &[usize],
        c_batch: &RecordBatch,
        c_keys: &[usize],
        report: &mut ParityReport,
    ) {
        let (l, c) = (text_columns(l_batch), text_columns(c_batch));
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
            if lr.len() > 1 || cr.len() > 1 {
                report.duplicate_keys += 1;
                self.drop_identical_rows(&l, &mut lr, &c, &mut cr, report);
            }
            let pairs = lr.len().min(cr.len());
            report.matched_keys += pairs;
            for (&a, &b) in lr.iter().zip(&cr) {
                self.compare_row(&l, a, l_keys, &c, b, report);
            }
            report.only_in_legacy += lr.len() - pairs;
            report.only_in_candidate += cr.len() - pairs;
            for &r in &lr[pairs..] {
                self.sample(report, || format!("ONLY_LEGACY key={}", self.show_key(&l, l_keys, r)));
            }
            for &r in &cr[pairs..] {
                self.sample(report, || format!("ONLY_CANDIDATE key={}", self.show_key(&c, c_keys, r)));
            }
        }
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
        l: &[&StringArray],
        lr: usize,
        l_keys: &[usize],
        c: &[&StringArray],
        cr: usize,
        report: &mut ParityReport,
    ) {
        for m in &self.columns {
            let (a, b) = (self.value(l[m.legacy], lr), self.value(c[m.candidate], cr));
            if self.equal(a, b) {
                continue;
            }
            *report.column_mismatches.entry(m.name.clone()).or_default() += 1;
            self.sample(report, || {
                let show = |v: Option<&str>| match v {
                    None => "NULL".to_string(),
                    Some(v) if m.pii => mask_pii_value(v),
                    Some(v) => v.to_string(),
                };
                format!(
                    "MISMATCH key={} col={} legacy='{}' candidate='{}'",
                    self.show_key(l, l_keys, lr),
                    m.name,
                    show(a),
                    show(b)
                )
            });
        }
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
