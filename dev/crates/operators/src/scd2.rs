use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use chrono::NaiveDate;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Date32Array, Int64Array, RecordBatch, UInt32Array,
};
use datafusion::arrow::compute::{cast_with_options, concat_batches, max, take, take_record_batch, CastOptions};
use datafusion::arrow::datatypes::{DataType, Date32Type, Field, Int64Type, Schema, SchemaRef};

use crate::range_lookup::build_composite_key;

/// Epoch offset for Arrow `Date32` (days since 1970-01-01).
const EPOCH_CE_DAYS: i32 = 719_163;
/// High-water effective end date for active SCD Type 2 rows (`9999-12-31`).
pub const MAX_EFF_TO_DAYS: i32 = 2_932_896;

#[derive(Debug, Clone)]
pub struct Scd2Config {
    pub business_keys: Vec<String>,
    pub tracked_cols: Vec<String>,
    pub eff_from_col: String,
    pub eff_to_col: String,
    pub is_current_col: String,
    pub surrogate_key_col: String,
    pub biz_date_days: i32,
}

#[derive(Debug, Clone)]
pub struct Scd2Output {
    pub active_batch: RecordBatch,
    pub expired_batch: Option<RecordBatch>,
    pub inserted: usize,
    pub updated: usize,
    pub unchanged: usize,
    /// New versions that took their surrogate key from `given`.
    pub reused: usize,
}

/// Convert `"YYYY-MM-DD"` into Arrow `Date32` days since 1970-01-01.
pub fn parse_naive_date_to_days(raw: &str) -> Result<i32> {
    use chrono::Datelike;
    let d = NaiveDate::parse_from_str(raw.trim(), "%Y-%m-%d")
        .with_context(|| format!("invalid date '{raw}' (expected YYYY-MM-DD)"))?;
    Ok(d.num_days_from_ce() - EPOCH_CE_DAYS)
}

/// Execute SCD Type 2 merge using **Active / Historical physical split**.
///
/// Only the small `existing_active` partition (`is_current = true`) is compared against `incoming`.
/// Changed rows produce expired historical versions in `expired_batch` (`eff_to = biz_date`,
/// `is_current = false`) and new active rows with bumped surrogate keys in `active_batch`.
pub fn execute_scd2(
    incoming: &[RecordBatch],
    existing_active: &[RecordBatch],
    cfg: &Scd2Config,
) -> Result<Scd2Output> {
    let mut next_sk = max_surrogate_key(existing_active, cfg);
    execute_scd2_from(incoming, existing_active, cfg, &mut next_sk, &HashMap::new())
}

/// Highest surrogate key already used in `existing_active` (0 when there is none).
pub fn max_surrogate_key(existing_active: &[RecordBatch], cfg: &Scd2Config) -> i64 {
    existing_active
        .iter()
        .filter_map(|b| b.column_by_name(&cfg.surrogate_key_col))
        .filter_map(|c| c.as_any().downcast_ref::<Int64Array>().and_then(max))
        .max()
        .unwrap_or(0)
        .max(0)
}

/// Same as [`execute_scd2`] for one key partition of a larger dimension: surrogate keys continue
/// from `next_sk`, which is advanced so partitions never reuse a key.
///
/// Duplicate incoming business keys are an error: which version wins would be arbitrary.
///
/// `given` holds surrogate keys to use for new versions of these business keys.
pub fn execute_scd2_from(
    incoming: &[RecordBatch],
    existing_active: &[RecordBatch],
    cfg: &Scd2Config,
    next_sk: &mut i64,
    given: &HashMap<String, i64>,
) -> Result<Scd2Output> {
    if cfg.business_keys.is_empty() {
        bail!("transform.scd2 requires non-empty business_keys");
    }

    let (inc_batch, base_schema) = if incoming.is_empty() {
        if existing_active.is_empty() {
            bail!("transform.scd2 requires non-empty incoming or existing_active schema");
        }
        let ex_schema = existing_active[0].schema();
        let ex_cat = concat_batches(&ex_schema, existing_active)?;
        return Ok(Scd2Output {
            unchanged: ex_cat.num_rows(),
            active_batch: ex_cat,
            expired_batch: None,
            inserted: 0,
            updated: 0,
            reused: 0,
        });
    } else {
        let s = incoming[0].schema();
        let b = if incoming.len() == 1 {
            incoming[0].clone()
        } else {
            concat_batches(&s, incoming)?
        };
        (b, s)
    };

    let inc_key_idx = resolve_indices(&base_schema, &cfg.business_keys, "incoming business_keys")?;
    let tracked_names: Vec<String> = if cfg.tracked_cols.is_empty() {
        base_schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .filter(|n| {
                !cfg.business_keys.contains(n)
                    && n != &cfg.eff_from_col
                    && n != &cfg.eff_to_col
                    && n != &cfg.is_current_col
                    && n != &cfg.surrogate_key_col
            })
            .collect()
    } else {
        cfg.tracked_cols.clone()
    };
    let inc_track_idx = resolve_indices(&base_schema, &tracked_names, "incoming tracked_cols")?;

    // Output base columns exclude any pre-existing SCD2 metadata columns from incoming.
    let data_col_indices: Vec<usize> = base_schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| {
            let n = f.name();
            n != &cfg.eff_from_col
                && n != &cfg.eff_to_col
                && n != &cfg.is_current_col
                && n != &cfg.surrogate_key_col
        })
        .map(|(i, _)| i)
        .collect();

    let mut out_fields: Vec<Arc<Field>> = data_col_indices
        .iter()
        .map(|&i| base_schema.field(i).clone().into())
        .collect();
    out_fields.push(Arc::new(Field::new(
        &cfg.surrogate_key_col,
        DataType::Int64,
        false,
    )));
    out_fields.push(Arc::new(Field::new(
        &cfg.eff_from_col,
        DataType::Date32,
        false,
    )));
    out_fields.push(Arc::new(Field::new(
        &cfg.eff_to_col,
        DataType::Date32,
        false,
    )));
    out_fields.push(Arc::new(Field::new(
        &cfg.is_current_col,
        DataType::Boolean,
        false,
    )));
    let out_schema = Arc::new(Schema::new(out_fields));

    // Align & index existing active batch (if non-empty).
    let existing_cat = if existing_active.is_empty() {
        None
    } else {
        let s = existing_active[0].schema();
        let b = if existing_active.len() == 1 {
            existing_active[0].clone()
        } else {
            concat_batches(&s, existing_active)?
        };
        if b.num_rows() == 0 {
            None
        } else {
            Some(align_types(b, &out_schema)?)
        }
    };

    let mut existing_map: HashMap<String, (usize, String)> = HashMap::new();
    let mut ex_data_col_indices: Vec<usize> = Vec::new();
    let mut ex_sk_idx: Option<usize> = None;
    let mut ex_from_idx: Option<usize> = None;

    if let Some(ex) = &existing_cat {
        let es = ex.schema();
        let ex_key_idx = resolve_indices(&es, &cfg.business_keys, "existing business_keys")?;
        let ex_track_idx = resolve_indices(&es, &tracked_names, "existing tracked_cols")?;
        for &di in &data_col_indices {
            let name = base_schema.field(di).name();
            ex_data_col_indices.push(
                es.index_of(name)
                    .with_context(|| format!("existing_active missing column '{name}'"))?,
            );
        }
        ex_sk_idx = es.index_of(&cfg.surrogate_key_col).ok();
        ex_from_idx = es.index_of(&cfg.eff_from_col).ok();

        for r in 0..ex.num_rows() {
            let bk = build_composite_key(ex, &ex_key_idx, r);
            let tv = build_composite_key(ex, &ex_track_idx, r);
            if existing_map.insert(bk.clone(), (r, tv)).is_some() {
                bail!("SCD2_CORRUPT_DIMENSION: more than one active row for business key '{bk}'");
            }
        }
    }

    let mut inserted = 0usize;
    let mut updated = 0usize;
    let mut unchanged = 0usize;
    let mut reused = 0usize;
    let mut new_key = |bk: &str| match given.get(bk) {
        Some(k) => {
            reused += 1;
            *k
        }
        None => {
            *next_sk += 1;
            *next_sk
        }
    };

    let mut inc_active_rows: Vec<u32> = Vec::new();
    let mut inc_active_sk: Vec<i64> = Vec::new();

    let mut kept_ex_rows: Vec<u32> = Vec::new();
    let mut expired_ex_rows: Vec<u32> = Vec::new();
    let mut seen_keys: HashSet<String> = HashSet::with_capacity(inc_batch.num_rows());

    for r in 0..inc_batch.num_rows() {
        let bk = build_composite_key(&inc_batch, &inc_key_idx, r);
        let tv = build_composite_key(&inc_batch, &inc_track_idx, r);
        if !seen_keys.insert(bk.clone()) {
            bail!(
                "SCD2_DUPLICATE_KEY: business key '{bk}' appears more than once in the input; add a transform.dedup before it"
            );
        }
        match existing_map.get(&bk) {
            None => {
                inc_active_rows.push(r as u32);
                inc_active_sk.push(new_key(&bk));
                inserted += 1;
            }
            Some((ex_row, ex_tv)) => {
                if ex_tv == &tv {
                    kept_ex_rows.push(*ex_row as u32);
                    unchanged += 1;
                } else {
                    expired_ex_rows.push(*ex_row as u32);
                    inc_active_rows.push(r as u32);
                    inc_active_sk.push(new_key(&bk));
                    updated += 1;
                }
            }
        }
    }

    // Any existing active row not touched by incoming stays active unchanged.
    if existing_cat.is_some() {
        for (bk, (ex_row, _)) in &existing_map {
            if !seen_keys.contains(bk) {
                kept_ex_rows.push(*ex_row as u32);
                unchanged += 1;
            }
        }
        kept_ex_rows.sort_unstable();
        expired_ex_rows.sort_unstable();
    }

    let mut active_parts: Vec<RecordBatch> = Vec::new();

    if let Some(ex) = &existing_cat {
        if !kept_ex_rows.is_empty() {
            active_parts.push(slice_existing_with_meta(
                ex,
                &ex_data_col_indices,
                ex_sk_idx,
                ex_from_idx,
                &kept_ex_rows,
                MAX_EFF_TO_DAYS,
                true,
                cfg.biz_date_days,
                &out_schema,
            )?);
        }
    }

    if !inc_active_rows.is_empty() {
        let idx = UInt32Array::from(inc_active_rows.clone());
        let mut cols: Vec<ArrayRef> = data_col_indices
            .iter()
            .map(|&ci| take(inc_batch.column(ci).as_ref(), &idx, None))
            .collect::<Result<Vec<_>, _>>()?;
        let n = inc_active_rows.len();
        cols.push(Arc::new(Int64Array::from(inc_active_sk)));
        cols.push(Arc::new(Date32Array::from(vec![cfg.biz_date_days; n])));
        cols.push(Arc::new(Date32Array::from(vec![MAX_EFF_TO_DAYS; n])));
        cols.push(Arc::new(BooleanArray::from(vec![true; n])));
        active_parts.push(RecordBatch::try_new(out_schema.clone(), cols)?);
    }

    let active_batch = if active_parts.is_empty() {
        RecordBatch::new_empty(out_schema.clone())
    } else if active_parts.len() == 1 {
        active_parts.pop().unwrap()
    } else {
        concat_batches(&out_schema, &active_parts)?
    };

    let expired_batch = match (&existing_cat, expired_ex_rows.is_empty()) {
        (Some(ex), false) => Some(slice_existing_with_meta(
            ex,
            &ex_data_col_indices,
            ex_sk_idx,
            ex_from_idx,
            &expired_ex_rows,
            cfg.biz_date_days,
            false,
            cfg.biz_date_days,
            &out_schema,
        )?),
        _ => None,
    };

    Ok(Scd2Output {
        active_batch,
        expired_batch,
        inserted,
        updated,
        unchanged,
        reused,
    })
}

/// The active rows at the end of `day`, in the order of their surrogate keys, taken from all
/// versions that were active then or later.
pub fn active_as_of(versions: &[RecordBatch], schema: &SchemaRef, day: i32, cfg: &Scd2Config) -> Result<RecordBatch> {
    let all = concat_batches(schema, versions)?;
    let dates = |name: &str| {
        let c = all.column_by_name(name).and_then(|c| c.as_primitive_opt::<Date32Type>());
        c.with_context(|| format!("existing dimension has no date column '{name}'"))
    };
    let (from, to) = (dates(&cfg.eff_from_col)?, dates(&cfg.eff_to_col)?);
    let mut rows: Vec<u32> =
        (0..all.num_rows()).filter(|&r| from.value(r) <= day && to.value(r) > day).map(|r| r as u32).collect();
    let sk = all
        .column_by_name(&cfg.surrogate_key_col)
        .and_then(|c| c.as_primitive_opt::<Int64Type>())
        .with_context(|| format!("existing dimension has no key column '{}'", cfg.surrogate_key_col))?;
    rows.sort_by_key(|r| sk.value(*r as usize));
    let active = take_record_batch(&all, &UInt32Array::from(rows))?;
    let n = active.num_rows();
    let columns = schema.fields().iter().zip(active.columns()).map(|(f, c)| -> ArrayRef {
        if f.name() == &cfg.eff_to_col {
            Arc::new(Date32Array::from(vec![MAX_EFF_TO_DAYS; n]))
        } else if f.name() == &cfg.is_current_col {
            Arc::new(BooleanArray::from(vec![true; n]))
        } else {
            c.clone()
        }
    });
    Ok(RecordBatch::try_new(schema.clone(), columns.collect())?)
}

/// Cast stored columns to the types the new output uses (a Parquet round trip may return a
/// different string layout, for example). A value that cannot be represented is an error.
fn align_types(batch: RecordBatch, target: &Schema) -> Result<RecordBatch> {
    let options = CastOptions { safe: false, ..Default::default() };
    let mut fields = Vec::with_capacity(batch.num_columns());
    let mut cols = Vec::with_capacity(batch.num_columns());
    for (f, c) in batch.schema().fields().iter().zip(batch.columns()) {
        match target.field_with_name(f.name()) {
            Ok(t) if t.data_type() != f.data_type() => {
                cols.push(cast_with_options(c, t.data_type(), &options).with_context(|| {
                    format!("existing dimension column '{}' cannot become {}", f.name(), t.data_type())
                })?);
                fields.push(Field::new(f.name(), t.data_type().clone(), true));
            }
            _ => {
                cols.push(Arc::clone(c));
                fields.push((**f).clone());
            }
        }
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?)
}

#[allow(clippy::too_many_arguments)]
fn slice_existing_with_meta(
    ex: &RecordBatch,
    data_col_indices: &[usize],
    ex_sk_idx: Option<usize>,
    ex_from_idx: Option<usize>,
    rows: &[u32],
    eff_to_days: i32,
    is_current: bool,
    fallback_from_days: i32,
    out_schema: &Arc<Schema>,
) -> Result<RecordBatch> {
    let idx = UInt32Array::from(rows.to_vec());
    let n = rows.len();
    let mut cols: Vec<ArrayRef> = data_col_indices
        .iter()
        .map(|&ci| take(ex.column(ci).as_ref(), &idx, None))
        .collect::<Result<Vec<_>, _>>()?;

    let sk_arr: ArrayRef = match ex_sk_idx {
        Some(si) => take(ex.column(si).as_ref(), &idx, None)?,
        None => Arc::new(Int64Array::from(vec![0i64; n])),
    };
    let from_arr: ArrayRef = match ex_from_idx {
        Some(fi) => take(ex.column(fi).as_ref(), &idx, None)?,
        None => Arc::new(Date32Array::from(vec![fallback_from_days; n])),
    };
    cols.push(sk_arr);
    cols.push(from_arr);
    cols.push(Arc::new(Date32Array::from(vec![eff_to_days; n])));
    cols.push(Arc::new(BooleanArray::from(vec![is_current; n])));
    Ok(RecordBatch::try_new(out_schema.clone(), cols)?)
}

fn resolve_indices(schema: &Schema, cols: &[String], ctx: &str) -> Result<Vec<usize>> {
    cols.iter()
        .map(|c| {
            schema
                .index_of(c)
                .with_context(|| format!("{ctx}: missing column '{c}'"))
        })
        .collect()
}
