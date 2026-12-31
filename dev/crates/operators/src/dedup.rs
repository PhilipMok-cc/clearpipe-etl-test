use std::cmp::Ordering;
use std::collections::HashMap;

use anyhow::{bail, Context, Result};
use datafusion::arrow::array::{ArrayRef, RecordBatch, UInt32Array};
use datafusion::arrow::compute::{concat_batches, take, SortOptions};
use datafusion::arrow::array::make_comparator;

use crate::range_lookup::build_composite_key;

/// Deduplicate batches by `keys`, optionally ordered by `order_by` (`(col_name, desc)`),
/// keeping either the first or last row per key. The rows that stay keep their places.
pub fn execute_dedup(
    batches: &[RecordBatch],
    keys: &[String],
    order_by: &[(String, bool)],
    keep_last: bool,
) -> Result<Vec<RecordBatch>> {
    if keys.is_empty() {
        bail!("transform.dedup requires non-empty keys");
    }
    if batches.is_empty() {
        return Ok(Vec::new());
    }
    let schema = batches[0].schema();
    let batch = if batches.len() == 1 {
        batches[0].clone()
    } else {
        concat_batches(&schema, batches)?
    };
    if batch.num_rows() == 0 {
        return Ok(vec![batch]);
    }

    let key_indices: Vec<usize> = keys
        .iter()
        .map(|k| {
            schema
                .index_of(k)
                .with_context(|| format!("transform.dedup missing key column '{k}'"))
        })
        .collect::<Result<Vec<_>>>()?;

    let order_indices: Vec<(usize, bool)> = order_by
        .iter()
        .map(|(c, desc)| {
            schema
                .index_of(c)
                .with_context(|| format!("transform.dedup missing order_by column '{c}'"))
                .map(|i| (i, *desc))
        })
        .collect::<Result<Vec<_>>>()?;

    let mut row_order: Vec<usize> = (0..batch.num_rows()).collect();
    if !order_indices.is_empty() {
        // NULL counts as the smallest value in both directions.
        let comparators = order_indices
            .iter()
            .map(|&(ci, desc)| {
                let opts = SortOptions { descending: desc, nulls_first: !desc };
                Ok(make_comparator(batch.column(ci), batch.column(ci), opts)?)
            })
            .collect::<Result<Vec<_>>>()?;
        row_order.sort_by(|&a, &b| {
            for compare in &comparators {
                let cmp = compare(a, b);
                if cmp != Ordering::Equal {
                    return cmp;
                }
            }
            a.cmp(&b)
        });
    }

    // Key -> position in `kept`.
    let mut selected: HashMap<String, usize> = HashMap::new();
    let mut kept: Vec<u32> = Vec::new();
    for r in row_order {
        let k = build_composite_key(&batch, &key_indices, r);
        match selected.get(&k) {
            None => {
                selected.insert(k, kept.len());
                kept.push(r as u32);
            }
            Some(&at) if keep_last => kept[at] = r as u32,
            Some(_) => {}
        }
    }

    kept.sort_unstable();
    let idx_arr = UInt32Array::from(kept);
    let cols: Vec<ArrayRef> = batch
        .columns()
        .iter()
        .map(|c| take(c.as_ref(), &idx_arr, None))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(vec![RecordBatch::try_new(schema, cols)?])
}
