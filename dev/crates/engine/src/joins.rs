//! Joins without an equality (`a.amount < b.amount`).
//!
//! They compare every row of one side with all rows of the other, so one batch can take a second, or
//! minutes when the other side is large. DataFusion lets others have their turn only after 128 batches
//! that it read, and until then a run cannot be stopped. Here there is a pause between the batches
//! that such a join reads and between those that it gives.
//!
//! DataFusion 55 also lost or repeated rows when the left side did not fit in memory, and we had a
//! correction of our own (ADR-089). 56 has it right; the tests stay, so that another version of it
//! cannot bring the wrong answers back.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::Result;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, SessionStateBuilder, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion::physical_plan::joins::{CrossJoinExec, NestedLoopJoinExec};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::{Stream, StreamExt};

/// Every context that runs a query of a user comes from here.
pub fn context(config: SessionConfig, runtime: Arc<RuntimeEnv>) -> SessionContext {
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_runtime_env(runtime)
        .with_default_features()
        .with_physical_optimizer_rule(Arc::new(Pauses))
        .build();
    SessionContext::new_with_state(state)
}

#[derive(Debug)]
struct Pauses;

impl PhysicalOptimizerRule for Pauses {
    fn name(&self) -> &str {
        "pauses_in_joins"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|p| {
            let (left, right) = if let Some(join) = p.downcast_ref::<NestedLoopJoinExec>() {
                (join.left().clone(), join.right().clone())
            } else if let Some(join) = p.downcast_ref::<CrossJoinExec>() {
                (join.left().clone(), join.right().clone())
            } else {
                return Ok(Transformed::no(p));
            };
            // It has the properties of what is below it.
            let join = p.replace_children(vec![left, Arc::new(PauseExec(right))], ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep))?;
            Ok(Transformed::yes(Arc::new(PauseExec(join)) as Arc<dyn ExecutionPlan>))
        })
        .data()
    }
}

/// The same rows, with pauses.
#[derive(Debug)]
struct PauseExec(Arc<dyn ExecutionPlan>);

impl DisplayAs for PauseExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "PauseExec")
    }
}

impl ExecutionPlan for PauseExec {
    fn name(&self) -> &'static str {
        "PauseExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.0.properties()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.0]
    }

    fn apply_expressions(&self, _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(self: Arc<Self>, mut children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self(children.swap_remove(0))))
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        Ok(Box::pin(Paused { rows: self.0.execute(partition, context)?, last: Instant::now(), paused: false }))
    }
}

struct Paused {
    rows: SendableRecordBatchStream,
    last: Instant,
    /// Now it is the turn of the rows, however long the others took.
    paused: bool,
}

/// Seldom enough to cost nothing.
const PAUSE_EVERY: Duration = Duration::from_millis(20);

impl Stream for Paused {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if std::mem::take(&mut self.paused) {
            self.last = Instant::now();
        } else if self.last.elapsed() >= PAUSE_EVERY {
            self.paused = true;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        self.rows.poll_next_unpin(cx)
    }
}

impl RecordBatchStream for Paused {
    fn schema(&self) -> SchemaRef {
        self.rows.schema()
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::common::Result;
    use datafusion::execution::memory_pool::FairSpillPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::prelude::{CsvReadOptions, ParquetReadOptions, SessionConfig, SessionContext};
    use std::path::Path;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    /// 1,200 rows in four files of each kind: `n` is 0 to 1199, `v` is `n % 97`.
    async fn files(folder: &Path) {
        let ctx = SessionContext::new();
        for part in 0..4 {
            let df = ctx.sql(&format!("SELECT value AS n, value % 97 AS v FROM range({}, {})", part * 300, (part + 1) * 300)).await.unwrap();
            let at = |kind: &str| folder.join(kind).join(format!("{part}.{kind}")).to_string_lossy().into_owned();
            df.clone().write_csv(&at("csv"), Default::default(), None).await.unwrap();
            df.write_parquet(&at("parquet"), Default::default(), None).await.unwrap();
        }
    }

    async fn open(folder: &Path, kind: &str, threads: usize, memory: Option<usize>, reorder: bool) -> SessionContext {
        let mut runtime = RuntimeEnvBuilder::new();
        if let Some(bytes) = memory {
            runtime = runtime.with_memory_pool(Arc::new(FairSpillPool::new(bytes)));
        }
        let config = SessionConfig::new().with_target_partitions(threads).set_bool("datafusion.optimizer.join_reordering", reorder);
        let ctx = super::context(config, runtime.build_arc().unwrap());
        let path = folder.join(kind).to_string_lossy().into_owned();
        match kind {
            "csv" => ctx.register_csv("t", &path, CsvReadOptions::new()).await.unwrap(),
            _ => ctx.register_parquet("t", &path, ParquetReadOptions::default()).await.unwrap(),
        }
        ctx
    }

    async fn answer(ctx: &SessionContext, sql: &str) -> Result<String> {
        Ok(pretty_format_batches(&ctx.sql(sql).await?.collect().await?)?.to_string())
    }

    /// 700,000 pairs, 11 MB, on the left side.
    const MANY: &str = "(SELECT b.v, b.n FROM t a JOIN t b ON a.v < b.v)";
    const TIGHT: usize = 6 << 20;
    const FEW: &str = "(SELECT v FROM t WHERE n < 5)";

    #[tokio::test(flavor = "multi_thread")]
    async fn a_left_side_that_does_not_fit_gives_the_same_answer() {
        let dir = tempfile::tempdir().unwrap();
        files(dir.path()).await;
        let joins = [
            ("inner", format!("SELECT count(*), sum(x.v), sum(d.v) FROM {MANY} x JOIN {FEW} d ON d.v < x.v")),
            ("right", format!("SELECT count(*), sum(x.v), sum(d.v) FROM {MANY} x RIGHT JOIN {FEW} d ON d.v > x.v + 1")),
            ("left", format!("SELECT count(*), sum(x.v), sum(d.v) FROM {MANY} x LEFT JOIN {FEW} d ON d.v > x.v + 1")),
            ("full", format!("SELECT count(*), sum(x.v), sum(d.v) FROM {MANY} x FULL JOIN {FEW} d ON d.v > x.v + 1")),
            ("semi", format!("SELECT count(*), sum(x.v) FROM {MANY} x WHERE EXISTS (SELECT 1 FROM {FEW} d WHERE d.v > x.v + 1)")),
            ("anti", format!("SELECT count(*), sum(x.v) FROM {MANY} x WHERE NOT EXISTS (SELECT 1 FROM {FEW} d WHERE d.v > x.v + 1)")),
            ("first", format!("SELECT count(*), sum(x.v), sum(d.v) FROM (SELECT b.v FROM t a JOIN (SELECT * FROM t ORDER BY v DESC, n LIMIT 1100) b ON a.v < b.v) x JOIN {FEW} d ON d.v < x.v")),
            ("nested", format!("SELECT count(*), sum(y.v) FROM (SELECT x.v FROM {MANY} x JOIN {FEW} d ON d.v = x.v + 1 OR d.v < x.v - 95) y JOIN {FEW} e ON e.v < y.v")),
        ];
        for kind in ["csv", "parquet"] {
            for threads in [1, 4] {
                // The sides stay as they are written.
                let (roomy, tight) = (open(dir.path(), kind, threads, None, false).await, open(dir.path(), kind, threads, Some(TIGHT), false).await);
                for (name, sql) in &joins {
                    let right = answer(&roomy, sql).await.unwrap();
                    assert_eq!(answer(&tight, sql).await.unwrap(), right, "{kind}, {threads} threads: {name}");
                }
            }
        }
    }

    /// As it was found on the page: "All data" said 0, or showed a panic.
    #[tokio::test(flavor = "multi_thread")]
    async fn three_tables_with_a_limit() {
        let dir = tempfile::tempdir().unwrap();
        files(dir.path()).await;
        // Less than TIGHT: one column of the left side is enough here, which would fit.
        let (roomy, tight) = (open(dir.path(), "csv", 4, None, true).await, open(dir.path(), "csv", 4, Some(TIGHT / 2), true).await);
        for few in [5, 40] {
            let sql = format!("SELECT count(*) FROM t a JOIN t b ON a.v < b.v JOIN (SELECT * FROM t ORDER BY n LIMIT {few}) d ON d.v < b.v");
            assert_eq!(answer(&tight, &sql).await.unwrap(), answer(&roomy, &sql).await.unwrap());
            let any = answer(&tight, &sql.replace("ORDER BY n ", "")).await.unwrap();
            assert!(!any.contains("| 0 "), "{any}");
        }
    }

    #[tokio::test]
    async fn an_error_on_the_left_side_is_the_error_of_the_query() {
        let dir = tempfile::tempdir().unwrap();
        files(dir.path()).await;
        let ctx = open(dir.path(), "csv", 4, Some(TIGHT), true).await;
        let e = answer(&ctx, &format!("SELECT count(*) FROM {MANY} x JOIN {FEW} d ON d.v < 10 / (x.n - 1199)")).await.unwrap_err();
        assert!(e.to_string().contains("zero"), "{e}");
        let ok = ctx.sql("SELECT count(*) FROM t").await.unwrap().collect().await.unwrap();
        assert_eq!(ok[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 1200);
    }

    /// Ctrl+C and leaving a page end the query between two batches; the answer itself takes hours.
    #[test]
    fn a_join_can_be_stopped() {
        let dir = tempfile::tempdir().unwrap();
        for threads in [1, 4] {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            runtime.block_on(async {
                files(dir.path()).await;
                let ctx = open(dir.path(), "csv", threads, None, true).await;
                let endless = "SELECT count(*) FROM t a, t b, t c, t d WHERE a.v + b.v > c.v * 3 AND b.v + c.v > d.v * 3";
                assert!(tokio::time::timeout(Duration::from_secs(1), answer(&ctx, endless)).await.is_err());
            });
            let since = Instant::now();
            drop(runtime);
            assert!(since.elapsed() < Duration::from_secs(10), "{threads} threads: {:?}", since.elapsed());
        }
    }

    /// Few batches with much to compare each, whichever side is the large one.
    #[test]
    fn a_join_with_large_batches_can_be_stopped() {
        for threads in [1, 4] {
            let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
            let config = SessionConfig::new().with_target_partitions(threads);
            let ctx = super::context(config, RuntimeEnvBuilder::new().build_arc().unwrap());
            let (many, few) = ("(SELECT value AS n FROM range(0, 1000000))", "(SELECT value AS n FROM range(0, 5000))");
            let since = Instant::now();
            // As in a run: what waits for the stop has its turn only when the query pauses.
            runtime.block_on(async {
                for (a, b, on) in [(many, few, "JOIN"), (few, many, "JOIN"), (many, few, "CROSS JOIN"), (few, many, "CROSS JOIN")] {
                    let on = if on == "JOIN" { format!("{on} {b} b ON a.n % 1009 < b.n % 1013") } else { format!("{on} {b} b") };
                    let long = format!("SELECT a.n % 7, sum(b.n % 1013) FROM {a} a {on} GROUP BY 1");
                    assert!(tokio::time::timeout(Duration::from_millis(500), answer(&ctx, &long)).await.is_err(), "{long}");
                }
            });
            drop(runtime);
            assert!(since.elapsed() < Duration::from_secs(20), "{threads} threads: {:?}", since.elapsed());
        }
    }

    /// Other work can keep the threads busy for longer than the time between two pauses.
    #[test]
    fn after_a_pause_the_rows_have_their_turn() {
        use datafusion::arrow::array::RecordBatch;
        use datafusion::arrow::datatypes::Schema;
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use futures::StreamExt;
        let schema = Arc::new(Schema::empty());
        let one = futures::stream::iter([Ok(RecordBatch::new_empty(schema.clone()))]);
        let mut rows = super::Paused { rows: Box::pin(RecordBatchStreamAdapter::new(schema, one)), last: Instant::now(), paused: false };
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        let polls = (1..=5).take_while(|_| {
            std::thread::sleep(super::PAUSE_EVERY * 2);
            rows.poll_next_unpin(&mut cx).is_pending()
        });
        assert_eq!(polls.count(), 1);
    }
}
