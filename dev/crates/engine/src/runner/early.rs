//! Which nodes work at the same time. A run computes one node after the other, except at its two
//! ends: a file is read while the first node works on it (see [`super::live`]), and output files are
//! written while the rows for them are computed.

use datafusion::execution::TaskContext;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use tokio::task::JoinHandle;

use super::*;
use crate::store::{tap, Tap, TapReader, Waiting};

/// Batches that may wait for a file to be written before the calculation waits too.
const WAITING: usize = 64;

/// How the nodes of a run follow each other.
#[derive(Debug, Default)]
pub(super) struct Flow {
    pub order: Vec<String>,
    /// Sources whose rows go to one node as they are read.
    pub streamed: HashSet<String>,
    /// Sinks that can write while the table they read is computed.
    pub early: HashMap<String, Vec<String>>,
    /// Tables that nobody else reads, so that their rows need not be kept.
    pub passed_on: HashSet<String>,
}

fn is_file_sink(k: &StageKind) -> bool {
    k.is_sink() && !matches!(k, StageKind::SinkDb { .. })
}

/// Can this node take the rows of `table` one by one?
fn takes_rows(k: &StageKind, table: &str) -> bool {
    let is = |r: &str| normalize_table_ref(r) == table;
    match k {
        StageKind::TransformMap { .. } | StageKind::TransformAggregate { .. } => true,
        StageKind::TransformSql { inputs, join_contracts, sql, .. } => {
            join_contracts.is_empty() && inputs.len() == 1 && inputs.keys().all(|alias| names_once(sql, alias))
        }
        StageKind::TransformLookup { main, steps } => is(main) && !steps.iter().any(|s| is(&s.ref_stage)),
        StageKind::TransformJoin { left, steps } => {
            is(left) && !steps.iter().any(|s| is(&s.right) || s.how == "full")
        }
        k => is_file_sink(k) && k.inputs().len() == 1,
    }
}

/// Does the query name this table once? A second reading would take the whole file again.
fn names_once(sql: &str, table: &str) -> bool {
    let word = Regex::new(&format!(r"(?i)\b{}\b(\s*\.)?", regex::escape(table)));
    word.is_ok_and(|w| w.captures_iter(sql).filter(|c| c.get(1).is_none()).count() == 1)
}

impl Flow {
    /// `kept`: stages that are read once more at the end of the run.
    pub fn plan(ir: &PipelineIR, kept: &HashSet<String>) -> Self {
        let mut flow = Self { order: ir.topo_order.clone(), ..Self::default() };
        let stages = || ir.topo_order.iter().filter_map(|id| ir.stages.get(id));
        for s in stages() {
            // Every reader, with the outputs that it reads. None of them may read in another way.
            let readers: Vec<(&StageNode, Vec<String>)> = stages()
                .filter(|r| r.dependencies.contains(&s.id))
                .map(|r| {
                    let inputs = r.kind.inputs();
                    let own = inputs.iter().filter(|(_, i)| i.split('.').next() == Some(s.id.as_str()));
                    (r, own.map(|(_, i)| normalize_table_ref(i)).collect())
                })
                .collect();
            if readers.iter().any(|(_, tables)| tables.is_empty()) {
                continue;
            }
            match &s.kind {
                StageKind::SourceCsv { .. } | StageKind::SourceFixed { .. } | StageKind::SourceFormat { .. }
                    if !kept.contains(&s.id) =>
                {
                    if let Some(order) = flow.streaming_order(ir, &s.id, &readers) {
                        flow.order = order;
                        flow.streamed.insert(s.id.clone());
                    }
                }
                StageKind::TransformMap { .. }
                | StageKind::TransformSql { .. }
                | StageKind::TransformLookup { .. }
                | StageKind::TransformJoin { .. }
                    if !ir.deterministic =>
                {
                    let mut others = HashSet::new();
                    for (r, tables) in &readers {
                        let early = is_file_sink(&r.kind) && r.remote.is_none() && r.command.is_none() && !writes_directly(&r.kind);
                        for t in tables {
                            match early {
                                true => flow.early.entry(t.clone()).or_default().push(r.id.clone()),
                                false => {
                                    others.insert(t.clone());
                                }
                            }
                        }
                    }
                    if !kept.contains(&s.id) {
                        let tables = readers.iter().flat_map(|(_, t)| t).filter(|t| !others.contains(*t));
                        flow.passed_on.extend(tables.cloned());
                    }
                }
                _ => {}
            }
        }
        flow
    }

    /// The order of the nodes if `source` goes to its only reader as it is read. Its bad rows are
    /// complete only after that, so their readers move behind it.
    fn streaming_order(&self, ir: &PipelineIR, source: &str, readers: &[(&StageNode, Vec<String>)]) -> Option<Vec<String>> {
        let rejects = format!("{source}_reject");
        let mut taker = None;
        let mut later = Vec::new();
        for (r, tables) in readers {
            match tables.as_slice() {
                [t] if t == source && taker.is_none() && takes_rows(&r.kind, source) => taker = Some(r.id.as_str()),
                all if all.iter().all(|t| *t == rejects) => later.push(r.id.as_str()),
                _ => return None,
            }
        }
        let place = |id: &str| self.order.iter().position(|o| o == id);
        let (from, to) = (place(source)?, place(taker?)?);
        let between = &self.order[from + 1..to];
        // Statements must not run before the file is known to be good.
        if between.iter().any(|id| matches!(ir.stages[id].kind, StageKind::ExecDb { .. } | StageKind::SourceDb { .. })) {
            return None;
        }
        let moved: Vec<String> = between.iter().filter(|id| later.contains(&id.as_str())).cloned().collect();
        let needed = |id: &String| ir.stages[id].dependencies.iter().any(|d| moved.contains(d));
        if self.order[from + 1..=to].iter().any(needed) {
            return None;
        }
        let mut order: Vec<String> = self.order.iter().filter(|id| !moved.contains(id)).cloned().collect();
        let after = order.iter().position(|id| Some(id.as_str()) == taker)? + 1;
        order.splice(after..after, moved);
        Some(order)
    }
}

fn writes_directly(k: &StageKind) -> bool {
    match k {
        StageKind::SinkParquet { commit_protocol, .. }
        | StageKind::SinkTree { commit_protocol, .. }
        | StageKind::SinkFixed { commit_protocol, .. }
        | StageKind::SinkCsv { commit_protocol, .. } => commit_protocol.as_deref() == Some("direct"),
        // One sheet after the other, so further sheets wait for their rows.
        StageKind::SinkExcel { commit_protocol, more_sheets, .. } => commit_protocol.as_deref() == Some("direct") || !more_sheets.is_empty(),
        _ => true,
    }
}

/// A sink that writes its file while the rows are computed.
pub(super) struct EarlySink {
    pub id: String,
    pub format: Arc<FileFormat>,
    pub path: String,
    running: Mutex<Option<Running>>,
}

struct Running {
    task: JoinHandle<Result<Written>>,
    waiting: Arc<Waiting>,
}

impl Running {
    /// End the file where it is and wait for it. Aborting would not do: a file that is just being
    /// opened, which happens on a thread of its own, would appear after the folder was removed.
    async fn stop(self) {
        self.waiting.end();
        let _ = self.task.await;
    }
}

pub(super) struct Written {
    pub rows: u64,
    pub notes: Vec<String>,
}

impl EarlySink {
    pub fn new(id: &str, format: Arc<FileFormat>, path: String) -> Self {
        Self { id: id.to_string(), format, path, running: Mutex::default() }
    }

    /// Start to write the rows that come through the tap. A calculation that starts again starts
    /// this again too.
    fn start(&self, ctx: &SessionContext, threads: usize) -> Tap {
        let mut running = self.running.lock().unwrap();
        let before = running.take();
        let (tap, rows, waiting) = tap();
        let work = write_early(self.id.clone(), ctx.clone(), rows, self.format.clone(), self.path.clone(), threads);
        let task = tokio::spawn(async move {
            if let Some(r) = before {
                r.stop().await;
            }
            work.await
        });
        *running = Some(Running { task, waiting });
        tap
    }

    /// The result, or `None` if the rows were stored instead.
    pub async fn result(&self) -> Option<Result<Written>> {
        let running = self.running.lock().unwrap().take()?;
        Some(running.task.await.context("a file writer failed").and_then(|r| r))
    }

    pub async fn stop(&self) {
        let running = self.running.lock().unwrap().take();
        if let Some(r) = running {
            r.stop().await;
        }
    }
}

async fn write_early(
    id: String,
    ctx: SessionContext,
    mut rows: TapReader,
    format: Arc<FileFormat>,
    path: String,
    threads: usize,
) -> Result<Written> {
    let schema = rows.next().await.context("no rows arrived")?.schema();
    let notes = match &*format {
        FileFormat::Fixed(f, _) => files::check_fixed_output(&id, &schema, f)?,
        _ => Vec::new(),
    };
    let rows = Arc::new(TapRows { schema: schema.clone(), rows: Mutex::new(Some(rows)) });
    let df = on_one_thread(ctx.read_table(Arc::new(StreamingTable::try_new(schema.clone(), vec![rows])?))?);
    let rows = write_file(df, Vec::new(), &path, &format, threads, None).await.with_context(|| format!("writing '{path}'"))?;
    Ok(Written { rows, notes })
}

#[derive(Debug)]
struct TapRows {
    schema: SchemaRef,
    rows: Mutex<Option<TapReader>>,
}

impl PartitionStream for TapRows {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let rows = futures::stream::unfold(self.rows.lock().unwrap().take(), |rows| async move {
            let mut rows = rows?;
            Some((Ok(rows.next().await?), Some(rows)))
        });
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), rows))
    }
}

impl Executor<'_> {
    /// Get the files ready that are written while `stage` is computed.
    pub(super) fn prepare_sinks(&mut self, stage: &StageNode) -> Result<()> {
        let tables: Vec<(String, Vec<String>)> = self
            .flow
            .early
            .iter()
            .filter(|(_, sinks)| sinks.iter().any(|s| self.ir.stages[s].dependencies.contains(&stage.id)))
            .map(|(t, s)| (t.clone(), s.clone()))
            .collect();
        for (table, sinks) in tables {
            for id in sinks {
                let sink = self.stage(&id)?;
                let prepared = self.file_format(sink).and_then(|f| Ok((Arc::new(f), self.sink_target(sink)?)));
                let (format, target) = prepared.with_context(|| format!("sink '{id}'"))?;
                let early = Arc::new(EarlySink::new(&id, format, target.path.clone()));
                self.targets.insert(id, (early.clone(), target));
                self.writing.entry(table.clone()).or_default().push(early);
            }
        }
        Ok(())
    }

    /// Where the rows of a table go: into the store, into the files that can be written already, or
    /// both.
    pub(super) fn output(&self, table: &str) -> StageWriter {
        let Some(sinks) = self.writing.get(table) else { return self.store.writer() };
        let taps = sinks.iter().map(|s| s.start(&self.ctx, self.max_threads)).collect();
        self.store.tapped(taps, !self.flow.passed_on.contains(table))
    }

    /// Wait until the files have nearly caught up, so that few rows wait in memory.
    pub(super) async fn sinks_have_room(&self) {
        for s in self.writing.values().flatten() {
            let waiting = s.running.lock().unwrap().as_ref().map(|r| r.waiting.clone());
            if let Some(w) = waiting {
                w.room(WAITING).await;
            }
        }
    }

    /// After an error: nothing may still write when the unfinished files are removed.
    pub(super) async fn stop_sinks(&self) {
        for s in self.writing.values().flatten() {
            s.stop().await;
        }
    }
}
