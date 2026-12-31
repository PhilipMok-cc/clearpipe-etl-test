use std::sync::Arc;

use anyhow::{bail, Context, Result};
use chrono::{DateTime, NaiveDate, NaiveDateTime};
use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array,
    RecordBatch, StringArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::common::ScalarValue;
use pipemd::MarkdownTable;
use ir::{FieldType, ParamValue};

/// UNIX epoch date `1970-01-01` for Arrow `Date32` day conversion.
fn epoch_date() -> NaiveDate {
    NaiveDate::from_ymd_opt(1970, 1, 1).expect("valid epoch")
}

pub use operators::source_reject::field_type_to_arrow;

/// Convert a resolved `ParamValue` into a strongly-typed DataFusion `ScalarValue`.
pub fn param_to_scalar(param: &ParamValue) -> Result<ScalarValue> {
    match &param.param_type {
        FieldType::String => Ok(ScalarValue::Utf8(Some(param.value.clone()))),
        FieldType::Int64 => {
            let v = param
                .value
                .trim()
                .parse::<i64>()
                .with_context(|| format!("invalid int64 parameter '{}'", param.value))?;
            Ok(ScalarValue::Int64(Some(v)))
        }
        FieldType::Boolean => {
            let v = param
                .value
                .trim()
                .parse::<bool>()
                .with_context(|| format!("invalid boolean parameter '{}'", param.value))?;
            Ok(ScalarValue::Boolean(Some(v)))
        }
        FieldType::Date => {
            let d = ir::dates::parse_day(param.value.trim())
                .with_context(|| format!("invalid date parameter '{}' (expected 20261222 or 2026-12-22)", param.value))?;
            let days = (d - epoch_date()).num_days() as i32;
            Ok(ScalarValue::Date32(Some(days)))
        }
        FieldType::Timestamp => {
            let ts = parse_timestamp_micros(param.value.trim())?;
            Ok(ScalarValue::TimestampMicrosecond(Some(ts), None))
        }
        FieldType::Decimal { precision, scale } => {
            let scaled = parse_decimal_i128(param.value.trim(), *scale)?;
            Ok(ScalarValue::Decimal128(Some(scaled), *precision, *scale))
        }
        FieldType::Double => Ok(ScalarValue::Float64(Some(double(param.value.trim())?))),
    }
}

/// Build an Arrow `RecordBatch` from a `MarkdownTable`.
/// Uses explicit `(column_name -> FieldType)` hints when available; infers otherwise.
pub fn markdown_table_to_batch(
    table: &MarkdownTable,
    type_hints: &std::collections::HashMap<String, FieldType>,
) -> Result<RecordBatch> {
    let mut fields = Vec::with_capacity(table.headers.len());
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(table.headers.len());

    for (col_idx, col_name) in table.headers.iter().enumerate() {
        let cells: Vec<Option<&str>> = table
            .rows
            .iter()
            .map(|r| r[col_idx].as_deref())
            .collect();

        let ft = match type_hints.get(col_name) {
            Some(t) => t.clone(),
            None => infer_field_type(&cells),
        };
        let dt = field_type_to_arrow(&ft);
        let arr = build_array(&ft, &cells)
            .with_context(|| format!("column '{col_name}' ({ft:?})"))?;
        fields.push(Field::new(col_name, dt, true));
        columns.push(arr);
    }

    let schema = Arc::new(Schema::new(fields));
    RecordBatch::try_new(schema, columns).context("failed to build Arrow RecordBatch from fixture")
}

/// Infer column `FieldType` from fixture string cells when no schema hint is provided.
fn infer_field_type(cells: &[Option<&str>]) -> FieldType {
    let non_null: Vec<&str> = cells.iter().filter_map(|c| *c).collect();
    if non_null.is_empty() {
        return FieldType::String;
    }
    if non_null.iter().all(|s| *s == "true" || *s == "false") {
        return FieldType::Boolean;
    }
    if non_null.iter().all(|s| s.parse::<i64>().is_ok()) {
        return FieldType::Int64;
    }
    if non_null
        .iter()
        .all(|s| NaiveDate::parse_from_str(s, "%Y-%m-%d").is_ok())
    {
        return FieldType::Date;
    }
    if non_null.iter().all(|s| parse_timestamp_micros(s).is_ok()) {
        return FieldType::Timestamp;
    }
    if non_null.iter().all(|s| parse_decimal_i128(s, 18).is_ok() && s.contains('.')) {
        let max_scale = non_null
            .iter()
            .filter_map(|s| s.split_once('.').map(|(_, frac)| frac.len() as i8))
            .max()
            .unwrap_or(2);
        return FieldType::Decimal {
            precision: 18,
            scale: max_scale,
        };
    }
    FieldType::String
}

fn build_array(ft: &FieldType, cells: &[Option<&str>]) -> Result<ArrayRef> {
    match ft {
        FieldType::String => {
            let arr = StringArray::from(cells.to_vec());
            Ok(Arc::new(arr))
        }
        FieldType::Int64 => {
            let mut vals = Vec::with_capacity(cells.len());
            for c in cells {
                match c {
                    None => vals.push(None),
                    Some(s) => vals.push(Some(s.parse::<i64>()?)),
                }
            }
            Ok(Arc::new(Int64Array::from(vals)))
        }
        FieldType::Boolean => {
            let mut vals = Vec::with_capacity(cells.len());
            for c in cells {
                match c {
                    None => vals.push(None),
                    Some(s) => vals.push(Some(s.parse::<bool>()?)),
                }
            }
            Ok(Arc::new(BooleanArray::from(vals)))
        }
        FieldType::Date => {
            let mut vals = Vec::with_capacity(cells.len());
            for c in cells {
                match c {
                    None => vals.push(None),
                    Some(s) => {
                        let Ok(d) = NaiveDate::parse_from_str(s, "%Y-%m-%d") else {
                            // The way of the file does not count here: the table has the value, not the text.
                            let example = ir::dates::parse_day(s).unwrap_or_else(|| NaiveDate::from_ymd_opt(2026, 12, 22).expect("a date"));
                            bail!("'{s}' is not a date for this table; write it like {example}");
                        };
                        vals.push(Some((d - epoch_date()).num_days() as i32));
                    }
                }
            }
            Ok(Arc::new(Date32Array::from(vals)))
        }
        FieldType::Timestamp => {
            let mut vals = Vec::with_capacity(cells.len());
            for c in cells {
                match c {
                    None => vals.push(None),
                    Some(s) => vals.push(Some(parse_timestamp_micros(s)?)),
                }
            }
            Ok(Arc::new(TimestampMicrosecondArray::from(vals)))
        }
        FieldType::Decimal { precision, scale } => {
            let mut vals = Vec::with_capacity(cells.len());
            for c in cells {
                match c {
                    None => vals.push(None),
                    Some(s) => vals.push(Some(parse_decimal_i128(s, *scale)?)),
                }
            }
            let arr = Decimal128Array::from(vals).with_precision_and_scale(*precision, *scale)?;
            Ok(Arc::new(arr))
        }
        FieldType::Double => {
            let vals = cells.iter().map(|c| c.map(double).transpose()).collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(Float64Array::from(vals)))
        }
    }
}

fn double(s: &str) -> Result<f64> {
    ir::parse_double(s).with_context(|| format!("'{s}' is not a number"))
}

/// Accepts `YYYY-MM-DD HH:MM:SS` (or `T`) with an optional fraction of up to six digits.
pub fn parse_timestamp_micros(s: &str) -> Result<i64> {
    for format in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f"] {
        if let Ok(dt) = NaiveDateTime::parse_from_str(s, format) {
            return Ok(dt.and_utc().timestamp_micros());
        }
    }
    bail!("invalid timestamp '{s}' (expected YYYY-MM-DD HH:MM:SS)")
}

/// Parse a plain decimal at `target_scale`. Digits beyond the scale must be zero: dropping them
/// silently would change an amount.
pub fn parse_decimal_i128(s: &str, target_scale: i8) -> Result<i128> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        bail!("empty decimal string");
    }
    let (neg, unsigned) = if let Some(rest) = trimmed.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = trimmed.strip_prefix('+') {
        (false, rest)
    } else {
        (false, trimmed)
    };

    let (int_part, frac_part) = match unsigned.split_once('.') {
        Some((i, f)) => (i, f),
        None => (unsigned, ""),
    };
    if int_part.is_empty() || !int_part.bytes().all(|b| b.is_ascii_digit()) {
        bail!("invalid decimal integer part in '{s}'");
    }
    if !frac_part.bytes().all(|b| b.is_ascii_digit()) {
        bail!("invalid decimal fractional part in '{s}'");
    }

    let scale_usize = target_scale.max(0) as usize;
    if frac_part.bytes().skip(scale_usize).any(|b| b != b'0') {
        bail!("'{s}' has more than {scale_usize} decimal places");
    }
    let mut digits = String::with_capacity(int_part.len() + scale_usize);
    digits.push_str(int_part);
    if frac_part.len() >= scale_usize {
        digits.push_str(&frac_part[..scale_usize]);
    } else {
        digits.push_str(frac_part);
        for _ in 0..(scale_usize - frac_part.len()) {
            digits.push('0');
        }
    }

    let val: i128 = digits
        .parse()
        .with_context(|| format!("decimal overflow parsing '{s}'"))?;
    Ok(if neg { -val } else { val })
}

/// Format an Arrow cell value at `(col, row)` into a normalized string for exact diff comparison.
/// Timestamps keep their sub-second digits when there are any.
pub fn format_cell(col: &ArrayRef, row: usize) -> String {
    if matches!(col.data_type(), DataType::Null) || col.is_null(row) {
        return "NULL".to_string();
    }
    let any = col.as_any();
    let instant = match col.data_type() {
        DataType::Utf8 => return any.downcast_ref::<StringArray>().unwrap().value(row).to_string(),
        DataType::Int64 => return any.downcast_ref::<Int64Array>().unwrap().value(row).to_string(),
        DataType::Decimal128(_, scale) => {
            return format_decimal_i128(any.downcast_ref::<Decimal128Array>().unwrap().value(row), *scale)
        }
        DataType::Float64 => return any.downcast_ref::<Float64Array>().unwrap().value(row).to_string(),
        DataType::Timestamp(TimeUnit::Second, _) => {
            DateTime::from_timestamp(any.downcast_ref::<TimestampSecondArray>().unwrap().value(row), 0)
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => DateTime::from_timestamp_millis(
            any.downcast_ref::<TimestampMillisecondArray>().unwrap().value(row),
        ),
        DataType::Timestamp(TimeUnit::Microsecond, _) => DateTime::from_timestamp_micros(
            any.downcast_ref::<TimestampMicrosecondArray>().unwrap().value(row),
        ),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => Some(DateTime::from_timestamp_nanos(
            any.downcast_ref::<TimestampNanosecondArray>().unwrap().value(row),
        )),
        _ => return array_value_to_string(col, row).unwrap_or_else(|e| format!("<{e}>")),
    };
    match instant {
        Some(dt) => dt.format("%Y-%m-%d %H:%M:%S%.f").to_string(),
        None => "<timestamp out of range>".to_string(),
    }
}

pub fn format_decimal_i128(val: i128, scale: i8) -> String {
    if scale <= 0 {
        return val.to_string();
    }
    let neg = val < 0;
    let abs_str = val.unsigned_abs().to_string();
    let s = scale as usize;
    let body = if abs_str.len() <= s {
        let zeros = "0".repeat(s - abs_str.len());
        format!("0.{zeros}{abs_str}")
    } else {
        let split = abs_str.len() - s;
        format!("{}.{}", &abs_str[..split], &abs_str[split..])
    };
    if neg {
        format!("-{body}")
    } else {
        body
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_date_as_in_the_file_says_how_the_table_wants_it() {
        let why = |s: &str| build_array(&FieldType::Date, &[Some(s)]).unwrap_err().to_string();
        assert_eq!(why("20261221"), "'20261221' is not a date for this table; write it like 2026-12-21");
        assert_eq!(why("soon"), "'soon' is not a date for this table; write it like 2026-12-22");
        assert!(build_array(&FieldType::Date, &[Some("2026-12-21"), None]).is_ok());
    }
}
