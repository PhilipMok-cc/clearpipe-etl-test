use std::collections::HashSet;
use std::sync::Arc;

use anyhow::{Context, Result};
use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PiiTransformMode {
    /// Irreversible mask for logs, debug peek, and test fixture captures.
    Mask,
    /// Deterministic keyed token for Reject tables and UAT reconciliation.
    Tokenize,
    /// The shape only, see [`shape_of`].
    Shape,
}

/// The first letter or digit stays, every other one becomes `*`. Spaces, marks and broken characters
/// stay as they are, and so does the length, so that a value cut in the wrong place can be seen:
/// `陳大文` -> `陳**`, `HK-0012 ` -> `H*-**** `.
pub fn shape_of(raw: &str) -> String {
    let mut first = true;
    raw.chars().map(|c| if c.is_alphanumeric() && !std::mem::replace(&mut first, false) { '*' } else { c }).collect()
}

/// Irreversibly mask a PII string while keeping minimal shape cues (`"C10099"` -> `"C****9"`).
pub fn mask_pii_value(raw: &str) -> String {
    let chars: Vec<char> = raw.chars().collect();
    if chars.len() <= 2 {
        return "***".to_string();
    }
    let stars = (chars.len() - 2).clamp(3, 6);
    let mut out = String::with_capacity(stars + 2);
    out.push(chars[0]);
    for _ in 0..stars {
        out.push('*');
    }
    out.push(chars[chars.len() - 1]);
    out
}

/// Deterministically tokenize a PII string using SHA-256 keyed digest (`"tok_<12 hex>"`).
pub fn tokenize_pii_value(raw: &str, key: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(key.as_bytes());
    hasher.update(b":");
    hasher.update(raw.as_bytes());
    let digest = hasher.finalize();
    let hex_str = hex::encode(digest);
    format!("tok_{}", &hex_str[..12])
}

/// Apply irreversible masking or deterministic tokenization to matching columns of any type.
/// Preserves NULL values; transformed columns become `Utf8`.
pub fn apply_pii_to_batches(
    batches: &[RecordBatch],
    pii_cols: &HashSet<String>,
    mode: PiiTransformMode,
    key: &str,
) -> Result<Vec<RecordBatch>> {
    if batches.is_empty() || pii_cols.is_empty() {
        return Ok(batches.to_vec());
    }

    let mut out = Vec::with_capacity(batches.len());
    for batch in batches {
        let schema = batch.schema();
        let mut new_fields = Vec::with_capacity(schema.fields().len());
        let mut new_cols = Vec::with_capacity(batch.num_columns());

        for (i, field) in schema.fields().iter().enumerate() {
            let col = batch.column(i);
            if pii_cols.contains(field.name()) {
                // Numbers and dates identify people too, so every type is masked through its text.
                let text = cast(col, &DataType::Utf8)?;
                let arr = text.as_any().downcast_ref::<StringArray>().context("text cast")?;
                let masked: StringArray =
                    arr.iter().map(|v| v.map(|v| transform_str(v, mode, key))).collect();
                new_fields.push(Arc::new(Field::new(
                    field.name(),
                    DataType::Utf8,
                    field.is_nullable(),
                )));
                new_cols.push(Arc::new(masked) as ArrayRef);
                continue;
            }
            new_fields.push(field.clone());
            new_cols.push(col.clone());
        }

        let new_schema = Arc::new(Schema::new(new_fields));
        out.push(RecordBatch::try_new(new_schema, new_cols)?);
    }

    Ok(out)
}

fn transform_str(raw: &str, mode: PiiTransformMode, key: &str) -> String {
    match mode {
        PiiTransformMode::Mask => mask_pii_value(raw),
        PiiTransformMode::Shape => shape_of(raw),
        PiiTransformMode::Tokenize => tokenize_pii_value(raw, key),
    }
}
