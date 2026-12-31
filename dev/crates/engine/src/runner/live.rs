//! Files that are read while the next node already works on their rows. The rows are not kept, so a
//! file may be larger than the memory. A query that has to start again reads the file again.

use std::sync::OnceLock;

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::datasource::TableType;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;

use super::*;

/// Batches that wait between the reader and the threads that use them.
const WAITING: usize = 16;

/// Reads the whole file and hands over valid and bad rows. The first batches are empty and carry
/// the columns.
pub(super) type ReadRows = dyn Fn(&mut RowSink) -> Result<ReadEnd> + Send + Sync;

pub(super) struct ReadEnd {
    pub counts: SourceCounts,
    /// Warnings.
    pub notes: Vec<String>,
}

/// How a reading ended.
pub(super) struct End {
    pub rows: u64,
    pub rejects: StageData,
    pub result: Result<ReadEnd>,
}

/// Set when the last row has been handed over, and not at all if nobody wanted the rest.
type Ending = Arc<Mutex<Option<End>>>;

#[derive(Clone)]
pub(super) struct Live(Arc<Inner>);

struct Inner {
    read: Box<ReadRows>,
    store: StageStore,
    /// Why a bad row ends the reading, if it does.
    lost: Option<String>,
    schema: OnceLock<SchemaRef>,
    run: Mutex<Run>,
}

#[derive(Default)]
struct Run {
    /// Started, but nobody reads it yet.
    ready: Option<mpsc::Receiver<RecordBatch>>,
    ending: Ending,
}

impl std::fmt::Debug for Live {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Live({:?})", self.0.schema.get())
    }
}

impl Live {
    /// Start reading. The error is that of the file, if it cannot even be opened.
    pub async fn start(read: Box<ReadRows>, store: StageStore, lost: Option<String>) -> Result<Self> {
        let live = Self(Arc::new(Inner { read, store, lost, schema: OnceLock::new(), run: Mutex::default() }));
        let (mut rows, ending) = live.open()?;
        let Some(first) = rows.recv().await else {
            let end = ending.lock().unwrap().take();
            end.context("the reader stopped")?.result?;
            bail!("the reader gave no columns");
        };
        live.0.schema.set(first.schema()).ok();
        live.0.run.lock().unwrap().ready = Some(rows);
        Ok(live)
    }

    pub fn schema(&self) -> SchemaRef {
        self.0.schema.get().expect("set by start").clone()
    }

    /// The rows from the start of the file.
    fn open(&self) -> Result<(mpsc::Receiver<RecordBatch>, Ending)> {
        let mut run = self.0.run.lock().unwrap();
        if let Some(rows) = run.ready.take() {
            return Ok((rows, run.ending.clone()));
        }
        let (tx, rows) = mpsc::channel(WAITING);
        let ending = Ending::default();
        run.ending = ending.clone();
        let live = self.clone();
        std::thread::Builder::new().name("reader".into()).spawn(move || live.read(tx, &ending))?;
        Ok((rows, run.ending.clone()))
    }

    fn read(&self, tx: mpsc::Sender<RecordBatch>, ending: &Mutex<Option<End>>) {
        let store = &self.0.store;
        let mut rejects = store.writer();
        let mut schema: Option<SchemaRef> = None;
        let (mut rows, mut unwanted) = (0, false);
        let result = (self.0.read)(&mut |valid, bad| {
            if let (Some(hint), true) = (&self.0.lost, bad.num_rows() > 0) {
                bail!("BAD_SOURCE_ROW: {} ({hint})", describe_rejects(&bad));
            }
            store.count_read(valid.num_rows())?;
            rejects.push(bad)?;
            let first = schema.is_none();
            let schema = schema.get_or_insert_with(|| valid.schema());
            let valid = match valid.schema() == *schema {
                true => valid,
                false => RecordBatch::try_new(schema.clone(), valid.columns().to_vec())?,
            };
            rows += valid.num_rows() as u64;
            let mut send = |b: RecordBatch| {
                unwanted = tx.blocking_send(b).is_err();
                if unwanted {
                    bail!("nobody reads the rest");
                }
                Ok(())
            };
            if first {
                send(valid.slice(0, 0))?;
            }
            (0..valid.num_rows())
                .step_by(MAX_BATCH_ROWS)
                .try_for_each(|at| send(valid.slice(at, MAX_BATCH_ROWS.min(valid.num_rows() - at))))
        });
        if !unwanted {
            let end = match (rejects.finish(), result) {
                (Ok(rejects), result) => Some(End { rows, rejects, result }),
                // It failed before the first row.
                (Err(_), Err(e)) => Some(End { rows, rejects: StageData::empty(), result: Err(e) }),
                (Err(_), Ok(_)) => None,
            };
            *ending.lock().unwrap() = end;
        }
        // Only now does the receiver see that there is nothing more.
        drop(tx);
    }

    /// Put all rows into `out`. An error of the file itself is left for [`Self::finish`].
    pub async fn read_into(&self, out: &mut StageWriter) -> Result<()> {
        out.push(RecordBatch::new_empty(self.schema()))?;
        let (mut rows, ending) = self.open()?;
        while let Some(b) = rows.recv().await {
            out.push(b)?;
        }
        ended_well(&ending)
    }

    /// How the last reading ended, `None` if it was cut short.
    pub fn ending(&self) -> Option<End> {
        self.0.run.lock().unwrap().ending.lock().unwrap().take()
    }

    /// The end of a complete reading. A query may not have wanted all rows; the rest is still
    /// checked and counted.
    pub async fn finish(&self) -> Result<End> {
        if let Some(end) = self.ending() {
            return Ok(end);
        }
        let (mut rows, ending) = self.open()?;
        while rows.recv().await.is_some() {}
        let end = ending.lock().unwrap().take();
        end.context("the reader stopped")
    }

    /// The rows for SQL, with batch `i` in partition `i % partitions`; without `partitions`, on as
    /// many threads as the query has.
    pub fn table(&self, partitions: Option<usize>) -> Arc<dyn TableProvider> {
        Arc::new(LiveTable { live: self.clone(), partitions })
    }
}

fn ended_well(ending: &Mutex<Option<End>>) -> Result<()> {
    match ending.lock().unwrap().as_ref() {
        Some(End { result: Ok(_), .. }) => Ok(()),
        Some(End { result: Err(e), .. }) => bail!("reading the source failed: {e:#}"),
        None => bail!("the reader stopped"),
    }
}

#[derive(Debug)]
struct LiveTable {
    live: Live,
    partitions: Option<usize>,
}

#[async_trait]
impl TableProvider for LiveTable {
    fn schema(&self) -> SchemaRef {
        self.live.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let of = self.partitions.unwrap_or(state.config().target_partitions()).max(1);
        let scan = Arc::new(Scan { live: self.live.clone(), schema: self.live.schema(), parts: Mutex::default() });
        let part = |part| Arc::new(LivePart { scan: scan.clone(), part, of }) as Arc<dyn PartitionStream>;
        let table = StreamingTable::try_new(self.live.schema(), (0..of).map(part).collect())?;
        table.scan(state, projection, filters, limit).await
    }
}

type Rows = datafusion::error::Result<RecordBatch>;

/// One reading, shared by the partitions of a query.
#[derive(Debug)]
struct Scan {
    live: Live,
    schema: SchemaRef,
    parts: Mutex<Vec<Option<mpsc::Receiver<Rows>>>>,
}

#[derive(Debug)]
struct LivePart {
    scan: Arc<Scan>,
    part: usize,
    of: usize,
}

impl Scan {
    fn part(&self, part: usize, of: usize) -> Result<mpsc::Receiver<Rows>> {
        let mut parts = self.parts.lock().unwrap();
        if let Some(rows) = parts.get_mut(part).and_then(Option::take) {
            return Ok(rows);
        }
        // The first partition that starts, or a plan that is carried out once more.
        let (mut rows, ending) = self.live.open()?;
        let (to, from): (Vec<_>, Vec<_>) = (0..of).map(|_| mpsc::channel::<Rows>(2)).unzip();
        tokio::spawn(async move {
            let mut next = 0;
            while let Some(b) = rows.recv().await {
                if b.num_rows() == 0 {
                    continue;
                }
                if to[next % of].send(Ok(b)).await.is_err() {
                    return;
                }
                next += 1;
            }
            if let Err(e) = ended_well(&ending) {
                // The error is made up again for every part, so that none takes the end for good.
                for t in &to {
                    let _ = t.send(Err(DataFusionError::External(anyhow::anyhow!("{e:#}").into()))).await;
                }
            }
        });
        *parts = from.into_iter().map(Some).collect();
        parts[part].take().context("no such partition")
    }
}

impl PartitionStream for LivePart {
    fn schema(&self) -> &SchemaRef {
        &self.scan.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let (rows, failed) = match self.scan.part(self.part, self.of) {
            Ok(rows) => (Some(rows), None),
            Err(e) => (None, Some(Err(DataFusionError::External(e.into())))),
        };
        let rows = futures::stream::unfold(rows, |rows| async move {
            let mut rows = rows?;
            Some((rows.recv().await?, Some(rows)))
        });
        let rows = futures::stream::iter(failed).chain(rows);
        Box::pin(RecordBatchStreamAdapter::new(self.scan.schema.clone(), rows))
    }
}

/// What to do at the end of a source.
pub(super) struct Closing {
    /// Bad rows were collected only to show them: they stop the run.
    pub explain_bad: bool,
    pub preflight: Option<PreflightConfig>,
}

impl Executor<'_> {
    /// Give the rows of a source to the next node, while they are read if the plan allows that.
    pub(super) async fn read_rows(
        &mut self,
        id: &str,
        lost: Option<String>,
        closing: Closing,
        read: Box<ReadRows>,
    ) -> Result<()> {
        let live = Live::start(read, self.store.clone(), lost).await?;
        self.ctx.deregister_table(id)?;
        self.ctx.register_table(id, live.table(None))?;
        self.live.insert(id.to_string(), (live, closing));
        if self.flow.streamed.contains(id) {
            return Ok(());
        }
        let stored = self.settle_live(id).await;
        self.finish_live(id).await?;
        stored
    }

    /// Store the rows of a source after all, for a node that has to read them more than once.
    pub(super) async fn settle_live(&mut self, table: &str) -> Result<()> {
        let Some((live, _)) = self.live.get(table) else { return Ok(()) };
        let mut out = self.store.writer();
        let read = live.read_into(&mut out).await;
        if read.is_err() && self.store.is_cut_short() {
            // The rest of the file is not wanted.
            self.live.remove(table);
        }
        read?;
        self.register(table, out.finish()?)
    }

    /// Count what the source has given, and judge it.
    pub(super) async fn finish_live(&mut self, id: &str) -> Result<()> {
        let Some((live, closing)) = self.live.remove(id) else { return Ok(()) };
        if !self.tables.contains_key(id) {
            self.ctx.deregister_table(id)?;
        }
        let end = live.finish().await?;
        self.close_source(id, closing, end).await
    }

    async fn close_source(&mut self, id: &str, closing: Closing, end: End) -> Result<()> {
        let explain = closing.explain_bad && end.rejects.rows() > 0;
        let ReadEnd { counts, notes } = match end.result {
            Ok(read) => read,
            // A total that does not agree is often only the result of the bad rows.
            Err(e) if explain => return Err(e.context(self.bad_rows(id, &end.rejects, None)?)),
            Err(e) => return Err(e),
        };
        self.out.warnings.extend(notes);
        self.source_counts.insert(id.to_string(), counts);
        if explain {
            bail!("{}", self.bad_rows(id, &end.rejects, Some(counts))?);
        }
        self.row_counts.insert(id.to_string(), end.rows);
        self.register(&format!("{id}_reject"), end.rejects)?;
        self.check_source_rows(id, closing.preflight.as_ref()).await
    }

    /// Close the sources that `stage` has read as they came. An error in a file is reported as the
    /// file's, not as that of the node that asked for the rows.
    pub(super) async fn after_reading(&mut self, stage: &StageNode, done: Result<()>) -> Result<()> {
        for id in &stage.dependencies {
            if !self.live.contains_key(id) {
                continue;
            }
            if done.is_ok() {
                self.finish_live(id).await.with_context(|| format!("stage '{id}'"))?;
            } else if let Some((live, closing)) = self.live.remove(id) {
                if let Some(end) = live.ending() {
                    self.close_source(id, closing, end).await.with_context(|| format!("stage '{id}'"))?;
                }
            }
        }
        done
    }
}
