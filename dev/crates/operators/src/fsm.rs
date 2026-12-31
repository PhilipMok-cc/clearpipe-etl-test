use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Decimal128Array, Float32Array, Float64Array, Int32Array,
    Int64Array, RecordBatch, StringArray,
};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use ir::fsm::{format_when_error, parse_pred, CmpOp, FieldRef, Num, Pred};

const TERMINAL: usize = usize::MAX;

#[derive(Debug, Clone)]
pub struct FsmTransitionSpec {
    pub state: String,
    pub when: String,
    pub target: String,
    pub score_delta: i64,
    pub reason: String,
}

#[derive(Debug, Clone)]
pub struct FsmConfig {
    pub initial_state: String,
    pub pools: Vec<String>,
    pub base_score: i64,
    pub pool_col: String,
    pub score_col: String,
    pub path_col: String,
    pub reasons_col: Option<String>,
    pub max_steps: usize,
    pub transitions: Vec<FsmTransitionSpec>,
}

#[derive(Debug, Clone)]
struct CompiledRule {
    pred: Pred,
    next_state: usize,
    score_delta: i64,
    pool: String,
    reason: String,
}

struct CompiledFsm {
    initial_state: usize,
    state_names: Vec<String>,
    rules_by_state: Vec<Vec<CompiledRule>>,
}

/// Compile FSM transitions into dense integer state IDs and fixed-point predicate ASTs.
fn compile_fsm(cfg: &FsmConfig) -> Result<CompiledFsm> {
    let mut name_to_id: HashMap<String, usize> = HashMap::new();
    let mut state_names: Vec<String> = Vec::new();
    for tr in &cfg.transitions {
        if !name_to_id.contains_key(&tr.state) {
            let id = state_names.len();
            name_to_id.insert(tr.state.clone(), id);
            state_names.push(tr.state.clone());
        }
    }

    let &initial_state = name_to_id
        .get(&cfg.initial_state)
        .with_context(|| format!("FSM initial_state '{}' not found", cfg.initial_state))?;

    let pool_set: HashSet<&str> = cfg.pools.iter().map(|s| s.as_str()).collect();
    let mut rules_by_state: Vec<Vec<CompiledRule>> = vec![Vec::new(); state_names.len()];
    for tr in &cfg.transitions {
        let src_id = name_to_id[&tr.state];
        let is_terminal = if !pool_set.is_empty() {
            pool_set.contains(tr.target.as_str())
        } else {
            !name_to_id.contains_key(&tr.target)
                && (tr.target.eq_ignore_ascii_case("END")
                    || tr.target.to_ascii_uppercase().starts_with("POOL_"))
        };
        let (next_state, pool) = if is_terminal {
            (TERMINAL, tr.target.clone())
        } else {
            let id = *name_to_id
                .get(&tr.target)
                .with_context(|| format!("FSM unknown target state '{}'", tr.target))?;
            (id, String::new())
        };
        let pred = parse_pred(&tr.when)
            .map_err(|reason| anyhow::anyhow!("{}", format_when_error(&tr.state, &tr.when, &reason)))?;
        rules_by_state[src_id].push(CompiledRule {
            pred,
            next_state,
            score_delta: tr.score_delta,
            pool,
            reason: tr.reason.clone(),
        });
    }

    Ok(CompiledFsm {
        initial_state,
        state_names,
        rules_by_state,
    })
}

fn bind_pred_columns(pred: &Pred, schema: &Schema) -> Result<Pred> {
    let bind_field = |f: &FieldRef| -> Result<FieldRef> {
        match f {
            FieldRef::Score => Ok(FieldRef::Score),
            FieldRef::ColIdx(i) => Ok(FieldRef::ColIdx(*i)),
            FieldRef::ColName(name) => {
                let idx = schema
                    .index_of(name)
                    .with_context(|| format!("FSM predicate references unknown column '{name}'"))?;
                Ok(FieldRef::ColIdx(idx))
            }
        }
    };

    // Comparing a column with the wrong kind of literal would never match, so refuse it up front.
    let bind_typed = |f: &FieldRef, ok: fn(&DataType) -> bool, want: &str| -> Result<FieldRef> {
        let bound = bind_field(f)?;
        if let FieldRef::ColIdx(i) = bound {
            let field = schema.field(i);
            if !matches!(field.data_type(), DataType::Null) && !ok(field.data_type()) {
                bail!(
                    "FSM predicate compares column '{}' ({}) with {want}",
                    field.name(),
                    field.data_type()
                );
            }
        }
        Ok(bound)
    };

    Ok(match pred {
        Pred::Always => Pred::Always,
        Pred::And(a, b) => Pred::And(
            Box::new(bind_pred_columns(a, schema)?),
            Box::new(bind_pred_columns(b, schema)?),
        ),
        Pred::Or(a, b) => Pred::Or(
            Box::new(bind_pred_columns(a, schema)?),
            Box::new(bind_pred_columns(b, schema)?),
        ),
        Pred::Not(a) => Pred::Not(Box::new(bind_pred_columns(a, schema)?)),
        Pred::IsNull(f) => Pred::IsNull(bind_field(f)?),
        Pred::IsNotNull(f) => Pred::IsNotNull(bind_field(f)?),
        Pred::CmpNum { field, op, rhs } => Pred::CmpNum {
            field: bind_typed(field, is_numeric, "a number")?,
            op: *op,
            rhs: *rhs,
        },
        Pred::CmpStr { field, eq, rhs } => Pred::CmpStr {
            field: bind_typed(field, is_textual, "text")?,
            eq: *eq,
            rhs: rhs.clone(),
        },
        Pred::InStr {
            field,
            negated,
            values,
        } => Pred::InStr {
            field: bind_typed(field, is_textual, "text")?,
            negated: *negated,
            values: values.clone(),
        },
    })
}

/// Execute a native single-pass, L1-cache-resident Decision FSM across wide Arrow `RecordBatch`es.
///
/// - **Zero row amplification** (no Unpivot, no `GROUP BY`, no copying of input columns).
/// - **Short-circuit execution** on knock-out rules jumping straight to a terminal pool.
/// - Appends `pool_col` (`Utf8`), `score_col` (`Int64`), `path_col` (`Utf8`), and optionally
///   `reasons_col` (`Utf8`) when configured.
pub fn execute_decision_fsm(
    batches: &[RecordBatch],
    cfg: &FsmConfig,
) -> Result<Vec<RecordBatch>> {
    if batches.is_empty() {
        return Ok(Vec::new());
    }
    let compiled = compile_fsm(cfg)?;
    let schema = batches[0].schema();

    // Bind column indices ONCE against the shared schema (zero string lookups in row loop!).
    let bound_rules: Vec<Vec<CompiledRule>> = compiled
        .rules_by_state
        .iter()
        .map(|rules| {
            rules
                .iter()
                .map(|r| {
                    Ok(CompiledRule {
                        pred: bind_pred_columns(&r.pred, &schema)?,
                        next_state: r.next_state,
                        score_delta: r.score_delta,
                        pool: r.pool.clone(),
                        reason: r.reason.clone(),
                    })
                })
                .collect::<Result<Vec<_>>>()
        })
        .collect::<Result<Vec<_>>>()?;

    let include_reasons = cfg.reasons_col.is_some();
    let mut out_fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
    out_fields.push(Arc::new(Field::new(&cfg.pool_col, DataType::Utf8, false)));
    out_fields.push(Arc::new(Field::new(&cfg.score_col, DataType::Int64, false)));
    out_fields.push(Arc::new(Field::new(&cfg.path_col, DataType::Utf8, false)));
    if let Some(rc) = &cfg.reasons_col {
        out_fields.push(Arc::new(Field::new(rc, DataType::Utf8, false)));
    }
    let out_schema = Arc::new(Schema::new(out_fields));

    let mut out_batches = Vec::with_capacity(batches.len());
    let max_steps = cfg.max_steps.max(1);

    for batch in batches {
        let n = batch.num_rows();
        let cols = batch.columns();

        let mut pools: Vec<String> = Vec::with_capacity(n);
        let mut scores: Vec<i64> = Vec::with_capacity(n);
        let mut paths: Vec<String> = Vec::with_capacity(n);
        let mut reasons_out: Vec<String> = if include_reasons {
            Vec::with_capacity(n)
        } else {
            Vec::new()
        };

        // Reuse scratch buffers across rows for minimal allocations.
        let mut path_buf = String::with_capacity(96);
        let mut reason_buf = String::with_capacity(if include_reasons { 64 } else { 0 });

        for row in 0..n {
            let mut state = compiled.initial_state;
            let mut score = cfg.base_score;
            let mut pool = "";
            let mut steps = 0usize;

            path_buf.clear();
            if include_reasons {
                reason_buf.clear();
            }
            path_buf.push_str(&compiled.state_names[state]);

            while state != TERMINAL {
                if steps >= max_steps {
                    bail!(
                        "FSM_MAX_STEPS_EXCEEDED: row {row} exceeded max_steps={max_steps} at state '{}'",
                        compiled.state_names[state]
                    );
                }
                steps += 1;

                let rules = &bound_rules[state];
                let mut matched = false;
                for rule in rules {
                    if eval_pred(&rule.pred, cols, row, score) == Some(true) {
                        score += rule.score_delta;
                        if !rule.pool.is_empty() {
                            pool = rule.pool.as_str();
                        }
                        if include_reasons && !rule.reason.is_empty() {
                            if !reason_buf.is_empty() {
                                reason_buf.push_str("; ");
                            }
                            reason_buf.push_str(&rule.reason);
                        }
                        state = rule.next_state;
                        path_buf.push_str(" -> ");
                        if state == TERMINAL {
                            path_buf.push_str(if pool.is_empty() { "END" } else { pool });
                        } else {
                            path_buf.push_str(&compiled.state_names[state]);
                        }
                        matched = true;
                        break;
                    }
                }
                if !matched {
                    // Unmatched state falls through safely to terminal.
                    if pool.is_empty() {
                        pool = "UNMATCHED";
                    }
                    path_buf.push_str(" -> ");
                    path_buf.push_str(pool);
                    break;
                }
            }

            pools.push(if pool.is_empty() {
                "DEFAULT".to_string()
            } else {
                pool.to_string()
            });
            scores.push(score);
            paths.push(path_buf.clone());
            if include_reasons {
                reasons_out.push(if reason_buf.is_empty() {
                    "NONE".to_string()
                } else {
                    reason_buf.clone()
                });
            }
        }

        let extra_cols = if include_reasons { 4 } else { 3 };
        let mut new_cols: Vec<ArrayRef> = Vec::with_capacity(cols.len() + extra_cols);
        new_cols.extend(cols.iter().cloned());
        new_cols.push(Arc::new(StringArray::from(pools)));
        new_cols.push(Arc::new(Int64Array::from(scores)));
        new_cols.push(Arc::new(StringArray::from(paths)));
        if include_reasons {
            new_cols.push(Arc::new(StringArray::from(reasons_out)));
        }
        out_batches.push(RecordBatch::try_new(out_schema.clone(), new_cols)?);
    }

    Ok(out_batches)
}

fn is_numeric(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int64
            | DataType::Int32
            | DataType::Decimal128(_, _)
            | DataType::Float64
            | DataType::Float32
            | DataType::Boolean
    )
}

fn is_textual(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Int64
            | DataType::Int32
            | DataType::Boolean
            | DataType::Date32
    )
}

/// SQL three-valued logic: `None` is UNKNOWN, and a transition fires only on `Some(true)`.
#[inline]
fn eval_pred(pred: &Pred, cols: &[ArrayRef], row: usize, cur_score: i64) -> Option<bool> {
    match pred {
        Pred::Always => Some(true),
        Pred::And(a, b) => match eval_pred(a, cols, row, cur_score) {
            Some(false) => Some(false),
            l => match (l, eval_pred(b, cols, row, cur_score)) {
                (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            },
        },
        Pred::Or(a, b) => match eval_pred(a, cols, row, cur_score) {
            Some(true) => Some(true),
            l => match (l, eval_pred(b, cols, row, cur_score)) {
                (_, Some(true)) => Some(true),
                (Some(false), Some(false)) => Some(false),
                _ => None,
            },
        },
        Pred::Not(a) => eval_pred(a, cols, row, cur_score).map(|v| !v),
        Pred::IsNull(f) => Some(field_is_null(f, cols, row)),
        Pred::IsNotNull(f) => Some(!field_is_null(f, cols, row)),
        Pred::CmpNum { field, op, rhs } => {
            let ord = match field {
                FieldRef::Score => Num { mantissa: cur_score as i128, scale: 0 }.cmp_exact(*rhs),
                FieldRef::ColIdx(i) => cmp_cell(&cols[*i], row, *rhs)?,
                FieldRef::ColName(_) => return None,
            };
            Some(match op {
                CmpOp::Lt => ord.is_lt(),
                CmpOp::Le => ord.is_le(),
                CmpOp::Gt => ord.is_gt(),
                CmpOp::Ge => ord.is_ge(),
                CmpOp::Eq => ord.is_eq(),
                CmpOp::Ne => ord.is_ne(),
            })
        }
        Pred::CmpStr { field, eq, rhs } => {
            read_field_str(field, cols, row, cur_score).map(|lv| (lv == *rhs) == *eq)
        }
        Pred::InStr {
            field,
            negated,
            values,
        } => read_field_str(field, cols, row, cur_score)
            .map(|lv| values.iter().any(|v| *v == lv) != *negated),
    }
}

fn field_is_null(f: &FieldRef, cols: &[ArrayRef], row: usize) -> bool {
    match f {
        FieldRef::ColIdx(i) => cell_is_null(&cols[*i], row),
        FieldRef::Score | FieldRef::ColName(_) => false,
    }
}

fn cell_is_null(col: &ArrayRef, row: usize) -> bool {
    matches!(col.data_type(), DataType::Null) || col.is_null(row)
}

fn read_field_str(f: &FieldRef, cols: &[ArrayRef], row: usize, cur_score: i64) -> Option<String> {
    match f {
        FieldRef::ColIdx(i) => read_str(&cols[*i], row),
        FieldRef::Score => Some(cur_score.to_string()),
        FieldRef::ColName(_) => None,
    }
}

#[inline]
fn cmp_cell(col: &ArrayRef, row: usize, rhs: Num) -> Option<Ordering> {
    if cell_is_null(col, row) {
        return None;
    }
    let int = |v: i128| Num { mantissa: v, scale: 0 };
    let lhs = match col.data_type() {
        DataType::Int64 => int(col.as_any().downcast_ref::<Int64Array>()?.value(row) as i128),
        DataType::Int32 => int(col.as_any().downcast_ref::<Int32Array>()?.value(row) as i128),
        DataType::Boolean => int(col.as_any().downcast_ref::<BooleanArray>()?.value(row) as i128),
        DataType::Decimal128(_, scale) => Num {
            mantissa: col.as_any().downcast_ref::<Decimal128Array>()?.value(row),
            scale: *scale,
        },
        DataType::Float64 => {
            let v = col.as_any().downcast_ref::<Float64Array>()?.value(row);
            return v.partial_cmp(&rhs.to_f64());
        }
        DataType::Float32 => {
            let v = col.as_any().downcast_ref::<Float32Array>()?.value(row);
            return (v as f64).partial_cmp(&rhs.to_f64());
        }
        _ => return None,
    };
    Some(lhs.cmp_exact(rhs))
}

#[inline]
fn read_str(col: &ArrayRef, row: usize) -> Option<String> {
    if cell_is_null(col, row) {
        return None;
    }
    match col.data_type() {
        DataType::Utf8 => Some(col.as_any().downcast_ref::<StringArray>()?.value(row).to_string()),
        _ => array_value_to_string(col, row).ok(),
    }
}
