//! Row order of `transform.sql`. A query on several threads returns its rows in the order the
//! threads happen to finish, and picks any of the rows that `ORDER BY` leaves equal. Here a query
//! is changed so that the same input always gives the same rows in the same order:
//!
//! - Selecting and filtering keeps the order of the input.
//! - `ORDER BY` is followed by all other columns, so that no two different rows are equal.
//! - Joins, groups and other queries without `ORDER BY` are sorted by all columns, left to right.

use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::expr::Sort as SortKey;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{
    Aggregate, Distinct, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Sort, WindowFrameUnits,
};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
#[allow(deprecated)]
use datafusion::physical_plan::coalesce_batches::CoalesceBatchesExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::joins::CrossJoinExec;
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties};
use futures::{stream, TryStreamExt};

/// A query that returns its rows in a fixed order.
pub struct Settled {
    pub plan: LogicalPlan,
    /// Rows must be read one after the other, on one thread and through [`in_turn`].
    pub in_turn: bool,
}

pub fn settle(plan: LogicalPlan) -> Result<Settled> {
    let mut in_turn = false;
    let plan = plan
        .transform_up_with_subqueries(|p| {
            Ok(match p {
                LogicalPlan::Sort(mut s) => {
                    in_turn |= !add_keys(&mut s.expr, s.input.schema());
                    Transformed::yes(LogicalPlan::Sort(s))
                }
                LogicalPlan::Window(w) => {
                    let input = w.input.clone();
                    let needs: Vec<Need> = w.window_expr.iter().map(|e| window_needs(e, input.schema())).collect::<Result<_>>()?;
                    if needs.iter().any(|n| *n != Need::MoreKeys) {
                        // All functions of a node share their sort keys.
                        in_turn |= needs.iter().any(|n| *n != Need::Nothing);
                        return Ok(Transformed::no(LogicalPlan::Window(w)));
                    }
                    let names = NamePreserver::new_for_projection();
                    LogicalPlan::Window(w).map_expressions(|e| {
                        let name = names.save(&e);
                        e.transform_up(|e| match e {
                            Expr::WindowFunction(mut f) => {
                                in_turn |= !add_keys(&mut f.params.order_by, input.schema());
                                Ok(Transformed::yes(Expr::WindowFunction(f)))
                            }
                            e => Ok(Transformed::no(e)),
                        })
                        .map(|t| t.update_data(|e| name.restore(e)))
                    })?
                }
                LogicalPlan::Aggregate(a) => {
                    in_turn |= !a.aggr_expr.iter().all(|e| any_order(e, &a));
                    Transformed::no(LogicalPlan::Aggregate(a))
                }
                LogicalPlan::Limit(l) => {
                    in_turn |= !is_sorted(&l.input);
                    Transformed::no(LogicalPlan::Limit(l))
                }
                LogicalPlan::Distinct(Distinct::On(d)) => {
                    in_turn = true;
                    Transformed::no(LogicalPlan::Distinct(Distinct::On(d)))
                }
                p => Transformed::no(p),
            })
        })
        .data()?;
    if is_sorted(&plan) {
        return Ok(Settled { plan, in_turn });
    }
    if keeps_order(&plan)? {
        return Ok(Settled { plan, in_turn: true });
    }
    let mut keys = Vec::new();
    in_turn |= !add_keys(&mut keys, plan.schema());
    let plan = if keys.is_empty() { plan } else { LogicalPlanBuilder::from(plan).sort(keys)?.build()? };
    Ok(Settled { plan, in_turn })
}

/// Add every column that is not a key yet. `false` if a column cannot be compared.
fn add_keys(keys: &mut Vec<SortKey>, schema: &DFSchema) -> bool {
    let mut all = true;
    for (column, field) in schema.columns().into_iter().zip(schema.fields()) {
        let column = Expr::Column(column);
        if field.data_type().is_nested() {
            all = false;
        } else if !keys.iter().any(|k| k.expr == column) {
            keys.push(column.sort(true, false));
        }
    }
    all
}

/// What it takes to make a window function independent of the order of equal rows.
#[derive(PartialEq)]
enum Need {
    Nothing,
    MoreKeys,
    InTurn,
}

fn window_needs(e: &Expr, schema: &DFSchema) -> Result<Need> {
    let f = match e {
        Expr::Alias(a) => return window_needs(&a.expr, schema),
        Expr::WindowFunction(f) => f,
        _ => return Ok(Need::InTurn),
    };
    let name = f.fun.name().to_ascii_lowercase();
    Ok(match name.as_str() {
        "rank" | "dense_rank" | "percent_rank" | "cume_dist" => Need::Nothing,
        "row_number" | "ntile" | "lag" | "lead" => Need::MoreKeys,
        "count" | "min" | "max" | "sum" | "avg"
            if exact(&name, &f.params.args, schema)? && f.params.window_frame.units != WindowFrameUnits::Rows =>
        {
            Need::Nothing
        }
        _ => Need::InTurn,
    })
}

/// Whether an aggregate gives the same result in whatever order its rows arrive.
fn any_order(e: &Expr, a: &Aggregate) -> bool {
    match e {
        Expr::Alias(inner) => any_order(&inner.expr, a),
        Expr::AggregateFunction(f) => {
            exact(&f.func.name().to_ascii_lowercase(), &f.params.args, a.input.schema()).unwrap_or(false)
        }
        // `GROUPING SETS` numbers and the like.
        Expr::Column(_) | Expr::Literal(..) => true,
        _ => false,
    }
}

fn exact(name: &str, args: &[Expr], schema: &DFSchema) -> Result<bool> {
    Ok(match name {
        "count" | "min" | "max" | "bool_and" | "bool_or" | "bit_and" | "bit_or" | "bit_xor" | "grouping" => true,
        // The last digit of a sum of floating point numbers depends on the order.
        "sum" | "avg" => {
            let mut whole = true;
            for a in args {
                whole &= !matches!(a.get_type(schema)?, DataType::Float16 | DataType::Float32 | DataType::Float64);
            }
            whole
        }
        _ => false,
    })
}

fn is_sorted(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Sort(Sort { .. }) => true,
        LogicalPlan::Projection(p) => is_sorted(&p.input),
        LogicalPlan::SubqueryAlias(a) => is_sorted(&a.input),
        LogicalPlan::Limit(l) => is_sorted(&l.input),
        _ => false,
    }
}

/// Whether every row comes from one input row, so that the order of the input can be kept.
fn keeps_order(plan: &LogicalPlan) -> Result<bool> {
    let mut keeps = true;
    plan.apply(|p| {
        keeps &= matches!(
            p,
            LogicalPlan::Projection(_)
                | LogicalPlan::Filter(_)
                | LogicalPlan::SubqueryAlias(_)
                | LogicalPlan::TableScan(_)
                | LogicalPlan::Union(_)
                | LogicalPlan::Limit(_)
                | LogicalPlan::Values(_)
                | LogicalPlan::EmptyRelation(_)
        );
        // `WHERE id IN (SELECT ...)` becomes a join.
        for e in p.expressions() {
            keeps &= !e.exists(|e| {
                Ok(matches!(e, Expr::InSubquery(_) | Expr::Exists(_) | Expr::ScalarSubquery(_) | Expr::SetComparison(_)))
            })?;
        }
        Ok(if keeps { TreeNodeRecursion::Continue } else { TreeNodeRecursion::Stop })
    })?;
    Ok(keeps)
}

/// A cross join gives one small piece for each row of one side, and a sort of very many pieces is slow.
/// So its pieces are put together first.
#[allow(deprecated)]
pub fn fill_batches(plan: Arc<dyn ExecutionPlan>, rows: usize) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_up(|p| {
        Ok(if p.downcast_ref::<CrossJoinExec>().is_some() {
            Transformed::yes(Arc::new(CoalesceBatchesExec::new(p, rows)) as Arc<dyn ExecutionPlan>)
        } else {
            Transformed::no(p)
        })
    })
    .data()
}

/// Read parts one after the other wherever they would be read as they come.
pub fn in_turn(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    let plan = plan
        .transform_up(|p| {
            let Some(c) = p.downcast_ref::<CoalescePartitionsExec>() else { return Ok(Transformed::no(p)) };
            let parts: Arc<dyn ExecutionPlan> = Arc::new(InTurnExec::new(c.input().clone()));
            Ok(Transformed::yes(match c.fetch() {
                Some(n) => Arc::new(GlobalLimitExec::new(parts, 0, Some(n))),
                None => parts,
            }))
        })
        .data()?;
    let parts = plan.properties().output_partitioning().partition_count();
    Ok(if parts > 1 { Arc::new(InTurnExec::new(plan)) } else { plan })
}

#[derive(Debug)]
struct InTurnExec {
    input: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
}

impl InTurnExec {
    fn new(input: Arc<dyn ExecutionPlan>) -> Self {
        let properties = PlanProperties::new(
            EquivalenceProperties::new(input.schema()),
            Partitioning::UnknownPartitioning(1),
            input.pipeline_behavior(),
            input.boundedness(),
        );
        Self { input, properties: Arc::new(properties) }
    }
}

impl DisplayAs for InTurnExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "InTurnExec")
    }
}

impl ExecutionPlan for InTurnExec {
    fn name(&self) -> &'static str {
        "InTurnExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(self: Arc<Self>, mut children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::new(children.swap_remove(0))))
    }

    fn execute(&self, _: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let input = self.input.clone();
        let parts = input.properties().output_partitioning().partition_count();
        let rows = stream::iter((0..parts).map(move |i| input.execute(i, context.clone()))).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.input.schema(), rows)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::physical_plan::displayable;
    use datafusion::prelude::SessionContext;

    #[tokio::test]
    async fn a_cross_join_gives_full_batches() {
        let sql = "SELECT v, i FROM (SELECT unnest(range(0, 5000)) AS v) CROSS JOIN (SELECT unnest(range(0, 3)) AS i) ORDER BY v, i";
        let ctx = SessionContext::new();
        let before = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let plan = fill_batches(ctx.sql(sql).await.unwrap().create_physical_plan().await.unwrap(), 8192).unwrap();
        let text = displayable(plan.as_ref()).indent(false).to_string();
        let lines: Vec<&str> = text.lines().map(str::trim).collect();
        let at = lines.iter().position(|l| l.starts_with("CrossJoinExec")).expect("a cross join");
        assert!(lines[at - 1].starts_with("CoalesceBatchesExec"), "{text}");
        let after = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await.unwrap();
        let rows = |b: &[datafusion::arrow::array::RecordBatch]| datafusion::arrow::compute::concat_batches(&b[0].schema(), b).unwrap();
        assert_eq!(rows(&before), rows(&after));
    }
}
