use std::cmp::Ordering;
use std::collections::HashMap;

use anyhow::{bail, Context, Result};
use datafusion::arrow::array::{ArrayRef, RecordBatch, UInt32Array};
use datafusion::arrow::compute::{concat_batches, take, SortOptions};
use datafusion::arrow::array::make_comparator;
use datafusion::arrow::row::{Row, RowConverter, SortField};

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

    // Key -> position in `kept`. The keys are compared in the row form of Arrow, which costs no
    // text for each row; a type it does not know is compared as text, as before.
    let key_columns: Vec<ArrayRef> = key_indices.iter().map(|&i| batch.column(i).clone()).collect();
    let fields = key_columns.iter().map(|c| SortField::new(c.data_type().clone())).collect();
    let rows = RowConverter::new(fields).and_then(|c| c.convert_columns(&key_columns)).ok();
    let mut kept: Vec<u32> = Vec::new();
    let mut keep = |seen: Option<usize>, r: usize| match seen {
        None => kept.push(r as u32),
        Some(at) if keep_last => kept[at] = r as u32,
        Some(_) => {}
    };
    match &rows {
        Some(rows) => {
            let mut selected: HashMap<Row, usize> = HashMap::with_capacity(batch.num_rows());
            for r in row_order {
                let places = selected.len();
                let at = *selected.entry(rows.row(r)).or_insert(places);
                keep((at != places).then_some(at), r);
            }
        }
        None => {
            let mut selected: HashMap<String, usize> = HashMap::new();
            for r in row_order {
                let places = selected.len();
                let at = *selected.entry(build_composite_key(&batch, &key_indices, r)).or_insert(places);
                keep((at != places).then_some(at), r);
            }
        }
    }

    // Nothing was left out: the rows are the ones that came in, and need no copy.
    if kept.len() == batch.num_rows() {
        return Ok(vec![batch]);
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Decimal128Array, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};

    use super::*;

    /// What dedup did before it compared keys in the row form: one text for each row.
    fn by_text(batch: &RecordBatch, keys: &[usize], keep_last: bool) -> Vec<u32> {
        let mut selected: HashMap<String, usize> = HashMap::new();
        let mut kept: Vec<u32> = Vec::new();
        for r in 0..batch.num_rows() {
            let k = build_composite_key(batch, keys, r);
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
        kept
    }

    #[test]
    fn the_same_rows_stay_as_with_keys_of_text() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("n", DataType::Int64, true),
            Field::new("amount", DataType::Decimal128(18, 2), true),
            Field::new("row", DataType::Int64, false),
        ]));
        // Few values of each, with empty ones, so that every combination comes more than once.
        let rows = 4000_i64;
        let names = ["", "a", "A", "a ", "ab", "b"];
        let name = StringArray::from_iter((0..rows).map(|i| (i % 7 != 0).then(|| names[(i * 31 % 6) as usize])));
        let n = Int64Array::from_iter((0..rows).map(|i| (i % 5 != 0).then_some(i * 17 % 4 - 1)));
        let amount = Decimal128Array::from_iter((0..rows).map(|i| (i % 11 != 0).then_some(((i * 13 % 3) * 50) as i128)))
            .with_precision_and_scale(18, 2)
            .unwrap();
        let row = Int64Array::from_iter_values(0..rows);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(name), Arc::new(n), Arc::new(amount), Arc::new(row)]).unwrap();
        for keys in [vec!["name"], vec!["n"], vec!["amount"], vec!["name", "n"], vec!["name", "n", "amount"]] {
            let indices: Vec<usize> = keys.iter().map(|k| batch.schema().index_of(k).unwrap()).collect();
            let keys: Vec<String> = keys.iter().map(|k| k.to_string()).collect();
            for keep_last in [false, true] {
                let out = execute_dedup(&[batch.slice(0, 1500), batch.slice(1500, 2500)], &keys, &[], keep_last).unwrap();
                let got = out[0].column(3).as_any().downcast_ref::<Int64Array>().unwrap().values().iter().map(|v| *v as u32).collect::<Vec<_>>();
                assert_eq!(got, by_text(&batch, &indices, keep_last), "{keys:?} keep_last = {keep_last}");
                assert!(got.len() < 200, "{} rows stayed for {keys:?}", got.len());
            }
        }
    }
}
