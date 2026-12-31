use anyhow::{bail, Result};
use datafusion::arrow::array::{BooleanArray, Int32Array, Int64Array, RecordBatch, UInt8Array};
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::DataType;

/// Split a single tagged `RecordBatch` containing a `_port_id` column (`UInt8`, `Int32`, or `Int64`)
/// into per-port sub-batches in ONE pass over the upstream batch (avoiding upstream rescanning).
pub fn split_batch_by_port_id(
    batch: &RecordBatch,
    port_col_idx: usize,
    num_ports: usize,
) -> Result<Vec<Option<RecordBatch>>> {
    let col = batch.column(port_col_idx);
    let mut out = Vec::with_capacity(num_ports);

    for port_id in 0..num_ports {
        let mask: BooleanArray = match col.data_type() {
            DataType::UInt8 => col
                .as_any()
                .downcast_ref::<UInt8Array>()
                .unwrap()
                .iter()
                .map(|v| Some(v == Some(port_id as u8)))
                .collect(),
            DataType::Int32 => col
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .iter()
                .map(|v| Some(v == Some(port_id as i32)))
                .collect(),
            DataType::Int64 => col
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .map(|v| Some(v == Some(port_id as i64)))
                .collect(),
            other => bail!("_port_id column must be UInt8/Int32/Int64, got {other}"),
        };
        let filtered = filter_record_batch(batch, &mask)?;
        if filtered.num_rows() == 0 {
            out.push(None);
        } else {
            out.push(Some(filtered));
        }
    }
    Ok(out)
}
