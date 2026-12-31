use std::collections::HashSet;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use datafusion::arrow::array::{ArrayRef, RecordBatch, UInt32Array};
use datafusion::arrow::compute::{concat_batches, take};

use crate::range_lookup::{build_composite_key, has_null_key};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cardinality {
    ManyToOne,
    OneToOne,
    ManyToMany,
}

impl Cardinality {
    pub fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "many_to_one" => Ok(Self::ManyToOne),
            "one_to_one" => Ok(Self::OneToOne),
            "many_to_many" => Ok(Self::ManyToMany),
            other => bail!("invalid join cardinality '{other}'"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ViolationPolicy {
    FailJob,
    TakeFirst,
}

impl ViolationPolicy {
    pub fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "fail_job" => Ok(Self::FailJob),
            "take_first" => Ok(Self::TakeFirst),
            other => bail!("invalid on_violation policy '{other}' (expected fail_job or take_first)"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdaptiveJoinStrategy {
    Broadcast,
    PartitionedHash,
}

#[derive(Debug)]
pub struct BuildPrepResult {
    pub strategy: AdaptiveJoinStrategy,
    pub rows: usize,
    pub bytes: usize,
    pub duplicates_found: usize,
    pub batches: Vec<RecordBatch>,
}

/// Build-First preparation: measures exact materialized build-side memory size to select
/// `Broadcast` vs `PartitionedHash` AND enforces join cardinality uniqueness contracts.
pub fn prepare_build_side(
    ref_batches: &[RecordBatch],
    key_cols: &[String],
    cardinality: Cardinality,
    on_violation: ViolationPolicy,
    broadcast_threshold_bytes: usize,
) -> Result<BuildPrepResult> {
    if ref_batches.is_empty() {
        return Ok(BuildPrepResult {
            strategy: AdaptiveJoinStrategy::Broadcast,
            rows: 0,
            bytes: 0,
            duplicates_found: 0,
            batches: Vec::new(),
        });
    }

    let schema = ref_batches[0].schema();
    let merged = if ref_batches.len() == 1 {
        ref_batches[0].clone()
    } else {
        concat_batches(&schema, ref_batches)?
    };
    let rows = merged.num_rows();
    let bytes: usize = ref_batches.iter().map(|b| b.get_array_memory_size()).sum();
    let strategy = if bytes <= broadcast_threshold_bytes {
        AdaptiveJoinStrategy::Broadcast
    } else {
        AdaptiveJoinStrategy::PartitionedHash
    };

    if cardinality != Cardinality::ManyToMany && key_cols.is_empty() {
        bail!("JOIN_CARDINALITY_UNCHECKED: no join keys known; add keys = [\"...\"] to the join contract");
    }
    if cardinality == Cardinality::ManyToMany {
        return Ok(BuildPrepResult {
            strategy,
            rows,
            bytes,
            duplicates_found: 0,
            batches: vec![merged],
        });
    }

    let mut key_indices = Vec::with_capacity(key_cols.len());
    for k in key_cols {
        let idx = schema
            .index_of(k)
            .with_context(|| format!("join cardinality check missing key column '{k}'"))?;
        key_indices.push(idx);
    }

    let mut seen = HashSet::with_capacity(rows);
    let mut keep_indices: Vec<u32> = Vec::with_capacity(rows);
    let mut duplicates_found = 0usize;

    for r in 0..rows {
        if has_null_key(&merged, &key_indices, r) {
            keep_indices.push(r as u32); // NULL keys never join, so they cannot fan out
            continue;
        }
        let key = build_composite_key(&merged, &key_indices, r);
        if !seen.insert(key.clone()) {
            duplicates_found += 1;
            match on_violation {
                ViolationPolicy::FailJob => {
                    bail!(
                        "JOIN_CARDINALITY_VIOLATION ({:?}): duplicate key '{}' on columns {:?}",
                        cardinality,
                        key,
                        key_cols
                    );
                }
                ViolationPolicy::TakeFirst => continue,
            }
        }
        keep_indices.push(r as u32);
    }

    let out_batch = if duplicates_found == 0 {
        merged
    } else {
        let idx_arr = UInt32Array::from(keep_indices);
        let cols: Vec<ArrayRef> = merged
            .columns()
            .iter()
            .map(|c| take(c.as_ref(), &idx_arr, None))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        RecordBatch::try_new(Arc::clone(&schema), cols)?
    };

    Ok(BuildPrepResult {
        strategy,
        rows: out_batch.num_rows(),
        bytes,
        duplicates_found,
        batches: vec![out_batch],
    })
}
