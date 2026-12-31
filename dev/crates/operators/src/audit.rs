use std::collections::{BTreeMap, HashMap};

use anyhow::{anyhow, bail, Context, Result};
use datafusion::arrow::array::{
    Array, ArrayRef, Decimal128Array, LargeStringArray, RecordBatch, StringArray, StringViewArray,
};
use datafusion::arrow::datatypes::DataType;

/// Exact integer audit counters collected while streaming batches (zero floating-point error).
#[derive(Debug, Clone, Default)]
pub struct StageAuditStats {
    pub raw_count: u64,
    pub parsed_count: u64,
    pub row_count: u64,
    pub currency_sums: HashMap<String, i128>,
    pub decimal_scale: i8,
}

#[derive(Debug, Clone)]
pub struct ContractCheck {
    pub id: String,
    pub assertion: String,
    pub tolerance: Option<String>,
    pub on_fail: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContractOutcome {
    pub id: String,
    pub passed: bool,
    pub message: String,
    pub groups: usize,
    /// How many of them are not as they must be.
    pub unmet: usize,
    /// At most [`COMPARED`] of the groups, those that are not as they must be first.
    pub compared: Vec<Compared>,
}

/// Groups to name in an outcome; a contract can have one for each account.
pub const COMPARED: usize = 100;

/// Both sides of one group.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Compared {
    /// Empty for a number of rows.
    pub group: String,
    pub left: String,
    pub right: String,
    /// Left minus right.
    pub difference: String,
    pub passed: bool,
}

/// Collect exact row count and per-currency decimal checksums from a slice of `RecordBatch`es.
pub fn collect_audit_stats(
    batches: &[RecordBatch],
    currency_col: Option<&str>,
    amount_col: Option<&str>,
    target_scale: i8,
) -> StageAuditStats {
    let mut stats = StageAuditStats {
        decimal_scale: target_scale,
        ..Default::default()
    };

    for batch in batches {
        let n = batch.num_rows() as u64;
        stats.row_count += n;
        stats.raw_count += n;
        stats.parsed_count += n;

        if let (Some(ccy_name), Some(amt_name)) = (currency_col, amount_col) {
            let schema = batch.schema();
            if let (Ok(ci), Ok(ai)) = (schema.index_of(ccy_name), schema.index_of(amt_name)) {
                let ccy_arr = batch.column(ci);
                let amt_arr = batch.column(ai);
                for r in 0..batch.num_rows() {
                    if ccy_arr.is_null(r) || amt_arr.is_null(r) {
                        continue;
                    }
                    let ccy = extract_str(ccy_arr, r);
                    if let Some(scaled) = extract_decimal_scaled(amt_arr, r, target_scale) {
                        *stats.currency_sums.entry(ccy).or_insert(0) += scaled;
                    }
                }
            }
        }
    }

    stats
}

pub use ir::contract::{Contract, ContractMetric, ContractTerm};
use ir::contract::{ContractOp, ContractSide};

/// [`ir::contract::parse_contract`], which `validate` uses too, with the id of the contract in the error.
pub fn parse_contract(id: &str, assertion: &str) -> Result<Contract> {
    ir::contract::parse_contract(assertion).map_err(|e| anyhow!("contract '{id}': {e}"))
}

/// Evaluate reconciliation contracts (row-count conservation and per-group amount conservation
/// with exact fixed-point `tolerance`). `audits` must hold every stage a contract names.
pub fn verify_contracts(
    contracts: &[ContractCheck],
    audits: &HashMap<String, StageAuditStats>,
) -> Result<Vec<ContractOutcome>> {
    contracts
        .iter()
        .map(|c| {
            let contract = parse_contract(&c.id, &c.assertion)?;
            let find = |terms: &[ContractTerm]| -> Result<Vec<StageAuditStats>> {
                terms
                    .iter()
                    .map(|t| {
                        audits.get(&t.stage).cloned().with_context(|| {
                            format!("contract '{}' refers to unknown stage '{}'", c.id, t.stage)
                        })
                    })
                    .collect()
            };
            evaluate_contract(c, &contract, &find(&contract.left.terms)?, &find(&contract.right.terms)?)
        })
        .collect()
}

/// Evaluate one parsed contract; `lhs_stats[i]` holds the figures for `contract.left.terms[i]`.
pub fn evaluate_contract(
    c: &ContractCheck,
    contract: &Contract,
    lhs_stats: &[StageAuditStats],
    rhs_stats: &[StageAuditStats],
) -> Result<ContractOutcome> {
    let outcome = |message: String, unmet: usize, groups: usize, compared: Vec<Compared>| ContractOutcome {
        id: c.id.clone(),
        passed: unmet == 0,
        message,
        groups,
        unmet,
        compared,
    };
    let Contract { left, op, right } = contract;
    let sign = op.sign();
    // `<=` and `>=` say what is allowed, so the message gives what was found.
    let holds = |l: i128, r: i128, tol: i128| match op {
        ContractOp::Equal => (l - r).abs() <= tol,
        ContractOp::AtMost => l - r <= tol,
        ContractOp::AtLeast => r - l <= tol,
    };
    if !contract.sums() {
        let total = |side: &ContractSide, stats: &[StageAuditStats]| -> Result<i128> {
            let count = |(t, s): (&ContractTerm, &StageAuditStats)| match t.metric {
                ContractMetric::RawCount => s.raw_count,
                _ => s.row_count,
            };
            let rows: u64 = side.terms.iter().zip(stats).map(count).sum();
            let number: u64 = side.number.as_deref().map_or(Ok(0), str::parse)?;
            Ok(i128::from(rows) + i128::from(number))
        };
        let (l, r) = (total(left, lhs_stats)?, total(right, rhs_stats)?);
        let passed = holds(l, r, 0);
        let message = match (passed, op) {
            (true, ContractOp::Equal) => format!("row counts agree ({l} == {r})"),
            (true, _) => format!("row count as required ({l} {sign} {r})"),
            (false, ContractOp::Equal) => format!("row count mismatch: lhs={l} != rhs={r}"),
            (false, _) => format!("row count out of range: {l} is not {sign} {r}"),
        };
        let rows = Compared { group: String::new(), left: l.to_string(), right: r.to_string(), difference: (l - r).to_string(), passed };
        return Ok(outcome(message, usize::from(!passed), 1, vec![rows]));
    }

    let tol = c.tolerance.as_deref().unwrap_or("0.00").trim();
    let tol_scale = tol.split_once('.').map_or(0, |(_, f)| f.len()) as i8;
    let digits = |n: &String| n.split_once('.').map_or(0, |(_, f)| f.len()) as i8;
    let scale = lhs_stats
        .iter()
        .chain(rhs_stats)
        .map(|s| s.decimal_scale)
        .chain([left, right].into_iter().filter_map(|s| s.number.as_ref()).map(digits))
        .fold(tol_scale, i8::max);
    let tol = parse_fixed_point(tol, scale)
        .with_context(|| format!("invalid tolerance '{tol}' in contract '{}'", c.id))?;

    let mut groups: BTreeMap<&str, (i128, i128)> = BTreeMap::new();
    for (stats, left) in lhs_stats.iter().map(|s| (s, true)).chain(rhs_stats.iter().map(|s| (s, false))) {
        for (key, v) in &stats.currency_sums {
            let v = 10i128
                .checked_pow((scale - stats.decimal_scale) as u32)
                .and_then(|m| v.checked_mul(m))
                .with_context(|| format!("contract '{}' amount overflow", c.id))?;
            let slot = groups.entry(key).or_default();
            if left {
                slot.0 += v;
            } else {
                slot.1 += v;
            }
        }
    }
    // A number stands for the same amount in every group.
    let number = |side: &ContractSide| -> Result<i128> {
        let Some(n) = &side.number else { return Ok(0) };
        let v = parse_fixed_point(n.trim_start_matches('-'), scale)?;
        Ok(if n.starts_with('-') { -v } else { v })
    };
    let (more_left, more_right) = (number(left)?, number(right)?);
    for slot in groups.values_mut() {
        slot.0 += more_left;
        slot.1 += more_right;
    }
    let show = |v: i128| fixed_to_string(v, scale);
    let broken = |(_, (l, r)): &(&&str, &(i128, i128))| !holds(*l, *r, tol);
    let diffs: Vec<String> = groups
        .iter()
        .filter(broken)
        .map(|(k, (l, r))| format!("{k}: lhs={} vs rhs={} (diff={})", show(*l), show(*r), show((l - r).abs())))
        .collect();
    let compared = groups
        .iter()
        .filter(broken)
        .chain(groups.iter().filter(|g| !broken(g)))
        .take(COMPARED)
        .map(|(k, (l, r))| Compared { group: k.to_string(), left: show(*l), right: show(*r), difference: show(l - r), passed: holds(*l, *r, tol) })
        .collect();
    let message = if diffs.is_empty() {
        match op {
            ContractOp::Equal => "the amounts of every group agree".to_string(),
            _ => format!("amount of every group as required ({sign})"),
        }
    } else {
        let what = if *op == ContractOp::Equal { "amount mismatch".to_string() } else { format!("amount not {sign}") };
        format!("{what}: {}", diffs.join("; "))
    };
    Ok(outcome(message, diffs.len(), groups.len(), compared))
}

fn fixed_to_string(v: i128, scale: i8) -> String {
    let digits = format!("{:0>width$}", v.unsigned_abs(), width = scale as usize + 1);
    let (int, frac) = digits.split_at(digits.len() - scale as usize);
    let sign = if v < 0 { "-" } else { "" };
    if frac.is_empty() { format!("{sign}{int}") } else { format!("{sign}{int}.{frac}") }
}

fn extract_str(col: &ArrayRef, row: usize) -> String {
    match col.data_type() {
        DataType::Utf8 => col.as_any().downcast_ref::<StringArray>().unwrap().value(row).to_string(),
        DataType::LargeUtf8 => col.as_any().downcast_ref::<LargeStringArray>().unwrap().value(row).to_string(),
        DataType::Utf8View => col.as_any().downcast_ref::<StringViewArray>().unwrap().value(row).to_string(),
        _ => format!("{:?}", col.slice(row, 1)),
    }
}

fn extract_decimal_scaled(col: &ArrayRef, row: usize, target_scale: i8) -> Option<i128> {
    match col.data_type() {
        DataType::Decimal128(_, cur_scale) => {
            let v = col.as_any().downcast_ref::<Decimal128Array>().unwrap().value(row);
            if *cur_scale == target_scale {
                Some(v)
            } else if target_scale > *cur_scale {
                Some(v * 10i128.pow((target_scale - *cur_scale) as u32))
            } else {
                Some(v / 10i128.pow((*cur_scale - target_scale) as u32))
            }
        }
        _ => None,
    }
}

/// Parse a non-negative plain decimal at `scale`; `scale` must keep every digit of `s`.
fn parse_fixed_point(s: &str, scale: i8) -> Result<i128> {
    let (int_p, frac_p) = s.split_once('.').unwrap_or((s, ""));
    let digits = format!("{int_p}{frac_p:0<width$}", width = scale.max(0) as usize);
    if !digits.bytes().all(|b| b.is_ascii_digit()) || frac_p.len() > scale.max(0) as usize {
        bail!("expected a non-negative number such as 0.01");
    }
    digits.parse::<i128>().context("invalid fixed-point number")
}
