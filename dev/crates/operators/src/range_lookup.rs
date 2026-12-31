use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use datafusion::arrow::array::{
    Array, ArrayRef, Date32Array, Date64Array, Decimal128Array, Int64Array, RecordBatch,
    StringArray, TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt32Array,
};
use datafusion::arrow::compute::{cast_with_options, concat_batches, take, CastOptions};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::arrow::util::display::array_value_to_string;

const DAY_NANOS: i128 = 86_400_000_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeMode {
    Interval,
    AsOf,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverlapPolicy {
    FailJob,
    TakeLatest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MissPolicy {
    NullFill,
    Reject,
    FailJob,
}

#[derive(Debug, Clone)]
pub struct RangeLookupConfig {
    pub eq_keys: Vec<String>,
    pub mode: RangeMode,
    pub probe_col: String,
    pub range_from: String,
    pub range_to: Option<String>,
    pub inclusive_to: bool,
    pub non_overlapping: bool,
    pub on_overlap: OverlapPolicy,
    pub on_miss: MissPolicy,
    pub select: Vec<String>,
}

#[derive(Debug, Clone)]
struct IntervalEntry {
    from: i128,
    to: i128,
    prefix_max_to: i128,
    ref_row: u32,
}

/// Reference side of a range lookup, indexed once and probed batch by batch.
///
/// - Non-overlapping intervals & AS-OF: O(log M) binary search per probe row.
/// - Overlapping intervals: sorted augmented max-end interval search O(log M + k).
/// - Validates `non_overlapping` in O(M) during build phase to prevent silent row amplification.
///
/// A NULL `range_from` / `range_to` is an open end. NULL equality keys never match.
#[derive(Debug)]
pub struct RangeIndex {
    cfg: RangeLookupConfig,
    ref_batch: RecordBatch,
    groups: HashMap<String, Vec<IntervalEntry>>,
    axis: Axis,
    select: Vec<usize>,
}

/// How range bounds and probe values are mapped to one comparable integer axis.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Axis {
    /// Nanoseconds since the epoch; dates are midnight.
    Time,
    /// Decimals and integers at one common scale.
    Number { scale: i8 },
}

impl Axis {
    fn pick(columns: &[(&str, &DataType)]) -> Result<Self> {
        let mut axis: Option<Self> = None;
        for (name, dt) in columns {
            let this = match dt {
                DataType::Null => continue,
                DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) => Self::Time,
                DataType::Decimal128(_, s) => Self::Number { scale: *s },
                t if t.is_integer() => Self::Number { scale: 0 },
                other => bail!("unsupported range lookup column type {other} for '{name}'"),
            };
            axis = Some(match (axis, this) {
                (None, t) => t,
                (Some(Self::Time), Self::Time) => Self::Time,
                (Some(Self::Number { scale: a }), Self::Number { scale: b }) => {
                    Self::Number { scale: a.max(b) }
                }
                _ => bail!("range lookup: cannot compare a date/time column with a number column"),
            });
        }
        Ok(axis.unwrap_or(Self::Number { scale: 0 }))
    }

    fn values(self, col: &ArrayRef) -> Result<Vec<Option<i128>>> {
        if matches!(col.data_type(), DataType::Null) {
            return Ok(vec![None; col.len()]);
        }
        match self {
            Self::Time => (0..col.len()).map(|r| time_nanos(col, r)).collect(),
            Self::Number { scale } => {
                let options = CastOptions { safe: false, ..Default::default() };
                let cast = cast_with_options(col, &DataType::Decimal128(38, scale), &options)?;
                let arr = cast.as_any().downcast_ref::<Decimal128Array>().context("decimal cast")?;
                Ok(arr.iter().collect())
            }
        }
    }
}

impl RangeIndex {
    /// `probe_type` is the type of the main side's `probe_col`.
    pub fn build(
        ref_batch: RecordBatch,
        probe_type: &DataType,
        cfg: &RangeLookupConfig,
    ) -> Result<Self> {
        let ref_schema = ref_batch.schema();
        let find = |col: &str, what: &str| {
            ref_schema
                .index_of(col)
                .with_context(|| format!("range lookup: missing ref {what} '{col}'"))
        };
        let from_col = ref_batch.column(find(&cfg.range_from, "range_from")?);
        let to_col = match (cfg.mode, &cfg.range_to) {
            (RangeMode::Interval, Some(col)) => Some(ref_batch.column(find(col, "range_to")?)),
            (RangeMode::Interval, None) => bail!("range lookup: mode=interval requires range_to"),
            (RangeMode::AsOf, _) => None,
        };
        let eq_idx = cfg.eq_keys.iter().map(|k| find(k, "eq_key")).collect::<Result<Vec<_>>>()?;
        let select = cfg
            .select
            .iter()
            .map(|s| find(s, "select column"))
            .collect::<Result<Vec<_>>>()?;

        let mut axis_cols = vec![
            (cfg.probe_col.as_str(), probe_type),
            (cfg.range_from.as_str(), from_col.data_type()),
        ];
        if let (Some(c), Some(n)) = (to_col, &cfg.range_to) {
            axis_cols.push((n.as_str(), c.data_type()));
        }
        let axis = Axis::pick(&axis_cols)?;
        let from_vals = axis.values(from_col)?;
        let to_vals = to_col.map(|c| axis.values(c)).transpose()?;
        // An inclusive end date covers that whole day when the probe carries a time of day.
        let end_of_day = if cfg.inclusive_to
            && matches!(probe_type, DataType::Timestamp(_, _))
            && to_col.is_some_and(|c| matches!(c.data_type(), DataType::Date32))
        {
            DAY_NANOS - 1
        } else {
            0
        };

        let mut groups: HashMap<String, Vec<IntervalEntry>> = HashMap::new();
        for r in 0..ref_batch.num_rows() {
            if has_null_key(&ref_batch, &eq_idx, r) {
                continue;
            }
            let from = match (from_vals[r], cfg.mode) {
                (Some(v), _) => v,
                (None, RangeMode::Interval) => i128::MIN,
                (None, RangeMode::AsOf) => continue,
            };
            let to = match &to_vals {
                Some(v) => v[r].map_or(i128::MAX, |v| v + end_of_day),
                None => i128::MAX,
            };
            groups
                .entry(build_composite_key(&ref_batch, &eq_idx, r))
                .or_default()
                .push(IntervalEntry { from, to, prefix_max_to: to, ref_row: r as u32 });
        }

        for (group_key, entries) in groups.iter_mut() {
            entries.sort_by_key(|e| (e.from, e.to));
            let mut running_max = i128::MIN;
            for i in 0..entries.len() {
                if i > 0
                    && cfg.mode == RangeMode::Interval
                    && cfg.non_overlapping
                    && cfg.on_overlap == OverlapPolicy::FailJob
                {
                    let overlaps = if cfg.inclusive_to {
                        running_max >= entries[i].from
                    } else {
                        running_max > entries[i].from
                    };
                    if overlaps {
                        bail!(
                            "RANGE_OVERLAP detected in key '{group_key}' between reference rows {} and {}",
                            entries[i - 1].ref_row + 1,
                            entries[i].ref_row + 1
                        );
                    }
                }
                running_max = running_max.max(entries[i].to);
                entries[i].prefix_max_to = running_max;
            }
        }

        Ok(Self { cfg: cfg.clone(), ref_batch, groups, axis, select })
    }

    /// Probe one main batch. Returns `(matched, rejected)`; both always carry their schema, even
    /// with zero rows, so a wired reject port exists on clean days too.
    pub fn probe(&self, main: &RecordBatch) -> Result<(RecordBatch, RecordBatch)> {
        let cfg = &self.cfg;
        let main_schema = main.schema();
        let probe_idx = main_schema
            .index_of(&cfg.probe_col)
            .with_context(|| format!("range lookup: missing main probe_col '{}'", cfg.probe_col))?;
        let eq_idx = cfg
            .eq_keys
            .iter()
            .map(|k| {
                main_schema
                    .index_of(k)
                    .with_context(|| format!("range lookup: missing main eq_key '{k}'"))
            })
            .collect::<Result<Vec<_>>>()?;
        let probes = self.axis.values(main.column(probe_idx))?;

        let mut main_rows: Vec<u32> = Vec::with_capacity(main.num_rows());
        let mut ref_rows: Vec<Option<u32>> = Vec::with_capacity(main.num_rows());
        let mut rejected: Vec<u32> = Vec::new();
        for (r, probe) in probes.iter().enumerate() {
            let hits = match probe {
                Some(p) if !has_null_key(main, &eq_idx, r) => self
                    .groups
                    .get(&build_composite_key(main, &eq_idx, r))
                    .map(|entries| probe_group(entries, *p, cfg))
                    .unwrap_or_default(),
                _ => Vec::new(),
            };
            if hits.is_empty() {
                match cfg.on_miss {
                    MissPolicy::NullFill => {
                        main_rows.push(r as u32);
                        ref_rows.push(None);
                    }
                    MissPolicy::Reject => rejected.push(r as u32),
                    MissPolicy::FailJob => bail!("RANGE_LOOKUP_MISS at main row {}", r + 1),
                }
            }
            for ref_r in hits {
                main_rows.push(r as u32);
                ref_rows.push(Some(ref_r));
            }
        }

        let main_rows = UInt32Array::from(main_rows);
        let ref_rows = UInt32Array::from(ref_rows);
        let ref_schema = self.ref_batch.schema();
        let mut fields: Vec<Field> = main_schema.fields().iter().map(|f| (**f).clone()).collect();
        // Every row is there once and in its place, which is the usual case: no copy is needed.
        let mut cols = if rejected.is_empty() && main_rows.len() == main.num_rows() { main.columns().to_vec() } else { take_all(main, &main_rows)? };
        for &ri in &self.select {
            let f = ref_schema.field(ri);
            fields.push(Field::new(f.name(), f.data_type().clone(), true));
            cols.push(take(self.ref_batch.column(ri).as_ref(), &ref_rows, None)?);
        }
        let matched = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?;

        let reasons = StringArray::from(vec!["RANGE_LOOKUP_MISS"; rejected.len()]);
        let mut fields: Vec<Field> = main_schema.fields().iter().map(|f| (**f).clone()).collect();
        fields.push(Field::new("_reject_reason", DataType::Utf8, false));
        let mut cols = take_all(main, &UInt32Array::from(rejected))?;
        cols.push(Arc::new(reasons));
        let rejected = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?;
        Ok((matched, rejected))
    }
}

fn take_all(batch: &RecordBatch, rows: &UInt32Array) -> Result<Vec<ArrayRef>> {
    batch
        .columns()
        .iter()
        .map(|c| Ok(take(c.as_ref(), rows, None)?))
        .collect()
}

/// In-memory convenience wrapper around [`RangeIndex`]. Returns `(matched, rejected)` batches.
pub fn execute_range_lookup(
    main_batches: &[RecordBatch],
    ref_batches: &[RecordBatch],
    cfg: &RangeLookupConfig,
) -> Result<(Vec<RecordBatch>, Vec<RecordBatch>)> {
    let Some(first) = main_batches.first() else {
        return Ok((Vec::new(), Vec::new()));
    };
    let Some(first_ref) = ref_batches.first() else {
        bail!("range lookup: reference dataset has no schema");
    };
    let probe_type = first
        .schema()
        .field_with_name(&cfg.probe_col)
        .with_context(|| format!("range lookup: missing main probe_col '{}'", cfg.probe_col))?
        .data_type()
        .clone();
    let ref_batch = concat_batches(&first_ref.schema(), ref_batches)?;
    let index = RangeIndex::build(ref_batch, &probe_type, cfg)?;
    let mut matched = Vec::with_capacity(main_batches.len());
    let mut rejected = Vec::with_capacity(main_batches.len());
    for b in main_batches {
        let (m, r) = index.probe(b)?;
        matched.push(m);
        rejected.push(r);
    }
    Ok((matched, rejected))
}

fn probe_group(entries: &[IntervalEntry], probe: i128, cfg: &RangeLookupConfig) -> Vec<u32> {
    if entries.is_empty() {
        return Vec::new();
    }
    match cfg.mode {
        RangeMode::AsOf => {
            // Find the last entry with `from <= probe` via O(log M) binary search.
            let pos = entries.partition_point(|e| e.from <= probe);
            if pos == 0 {
                Vec::new()
            } else {
                vec![entries[pos - 1].ref_row]
            }
        }
        RangeMode::Interval if cfg.non_overlapping && cfg.on_overlap == OverlapPolicy::FailJob => {
            let pos = entries.partition_point(|e| e.from <= probe);
            if pos == 0 {
                return Vec::new();
            }
            let cand = &entries[pos - 1];
            let inside = if cfg.inclusive_to {
                probe <= cand.to
            } else {
                probe < cand.to
            };
            if inside {
                vec![cand.ref_row]
            } else {
                Vec::new()
            }
        }
        RangeMode::Interval => {
            // Overlapping interval search using augmented `prefix_max_to` pruning: O(log M + k).
            let upper = entries.partition_point(|e| e.from <= probe);
            let mut hits = Vec::new();
            for i in (0..upper).rev() {
                let e = &entries[i];
                if e.prefix_max_to < probe {
                    break;
                }
                let inside = if cfg.inclusive_to {
                    probe <= e.to
                } else {
                    probe < e.to
                };
                if inside {
                    hits.push(e.ref_row);
                    if cfg.non_overlapping {
                        break; // take_latest: the covering interval that started last wins
                    }
                }
            }
            hits.reverse();
            hits
        }
    }
}

pub fn build_composite_key(batch: &RecordBatch, key_indices: &[usize], row: usize) -> String {
    if key_indices.is_empty() {
        return String::new();
    }
    let mut out = String::new();
    for (idx, &ci) in key_indices.iter().enumerate() {
        if idx > 0 {
            out.push('\x1f');
        }
        let col = batch.column(ci);
        if col.is_null(row) {
            out.push_str("\x00NULL");
        } else {
            out.push_str(&cell_to_key_str(col, row));
        }
    }
    out
}

/// True when any key column is NULL; SQL equality never matches such a row.
pub fn has_null_key(batch: &RecordBatch, key_indices: &[usize], row: usize) -> bool {
    key_indices.iter().any(|&ci| {
        let c = batch.column(ci);
        matches!(c.data_type(), DataType::Null) || c.is_null(row)
    })
}

/// Text form of a key cell that is equal for equal values regardless of integer width, decimal
/// scale or string layout.
fn cell_to_key_str(col: &ArrayRef, row: usize) -> String {
    match col.data_type() {
        DataType::Utf8 => col.as_any().downcast_ref::<StringArray>().unwrap().value(row).to_string(),
        DataType::Int64 => col.as_any().downcast_ref::<Int64Array>().unwrap().value(row).to_string(),
        DataType::Decimal128(_, scale) => {
            let mut v = col.as_any().downcast_ref::<Decimal128Array>().unwrap().value(row);
            let mut s = *scale;
            while s > 0 && v % 10 == 0 {
                v /= 10;
                s -= 1;
            }
            if s == 0 { v.to_string() } else { format!("{v}e-{s}") }
        }
        DataType::Timestamp(_, _) => match time_nanos(col, row) {
            Ok(Some(v)) => v.to_string(),
            _ => String::new(),
        },
        _ => array_value_to_string(col, row).unwrap_or_default(),
    }
}

fn time_nanos(col: &ArrayRef, row: usize) -> Result<Option<i128>> {
    if col.is_null(row) {
        return Ok(None);
    }
    let any = col.as_any();
    let v = match col.data_type() {
        DataType::Timestamp(TimeUnit::Second, _) => {
            any.downcast_ref::<TimestampSecondArray>().unwrap().value(row) as i128 * 1_000_000_000
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            any.downcast_ref::<TimestampMillisecondArray>().unwrap().value(row) as i128 * 1_000_000
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            any.downcast_ref::<TimestampMicrosecondArray>().unwrap().value(row) as i128 * 1_000
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            any.downcast_ref::<TimestampNanosecondArray>().unwrap().value(row) as i128
        }
        DataType::Date32 => any.downcast_ref::<Date32Array>().unwrap().value(row) as i128 * DAY_NANOS,
        DataType::Date64 => any.downcast_ref::<Date64Array>().unwrap().value(row) as i128 * 1_000_000,
        other => bail!("unsupported range lookup time type: {other}"),
    };
    Ok(Some(v))
}
