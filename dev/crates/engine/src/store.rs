//! Stage outputs that stay in memory while small and spill to a private temp directory when large.
//!
//! A stage is computed once, written batch by batch, and can then be read any number of times.
//! Memory use is bounded by [`Memory`], which all stages of a run share.

use std::fs::File;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::arrow::ipc::reader::FileReader;
use datafusion::arrow::ipc::writer::{FileWriter, IpcWriteOptions};
use datafusion::arrow::ipc::CompressionType;
use datafusion::catalog::streaming::StreamingTable;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::DataFusionError;
use datafusion::datasource::{MemTable, TableType};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::physical_plan::ExecutionPlan;
use tempfile::TempDir;
use tokio::sync::{mpsc, Notify};

use crate::memory::Memory;
use crate::progress::Progress;

/// Larger batches are cut up, because readers hold at least one batch per thread.
pub const MAX_BATCH_ROWS: usize = 8192;

const TEMP_PREFIXES: [&str; 5] = [
    "clearpipe-look-",
    "clearpipe-spill-",
    "clearpipe-in-",
    "clearpipe-out-",
    "clearpipe-sort-",
];

/// A private temporary directory marked with `.owner` so a leftover from a killed run can be swept.
#[derive(Debug)]
pub(crate) struct Temporary {
    // Dropped first so the lock and handle close before `TempDir` removes the folder.
    _owner: Option<File>,
    dir: TempDir,
}

impl Temporary {
    pub(crate) fn new(prefix: &str) -> std::io::Result<Self> {
        Self::new_in(&std::env::temp_dir(), prefix)
    }

    pub(crate) fn new_in(folder: &std::path::Path, prefix: &str) -> std::io::Result<Self> {
        let dir = tempfile::Builder::new().prefix(prefix).tempdir_in(folder)?;
        let _owner = operators::owner::own(dir.path());
        Ok(Self { _owner, dir })
    }

    pub(crate) fn path(&self) -> &std::path::Path {
        self.dir.path()
    }
}

/// Delete abandoned ClearPipe temporary folders in the system temp directory.
pub(crate) fn sweep_temp_dirs() {
    let Ok(entries) = std::fs::read_dir(std::env::temp_dir()) else { return };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if !TEMP_PREFIXES.iter().any(|p| name.starts_with(p)) {
            continue;
        }
        if !entry.file_type().is_ok_and(|t| t.is_dir()) {
            continue;
        }
        let path = entry.path();
        if operators::owner::abandoned(&path) {
            let _ = std::fs::remove_dir_all(&path);
        }
    }
}

#[derive(Debug, Clone)]
pub struct StageStore {
    inner: Arc<StoreInner>,
}

#[derive(Debug)]
struct StoreInner {
    dir: Temporary,
    memory: Arc<Memory>,
    /// Bytes that did not fit and went to disk, before compression.
    spilled: AtomicUsize,
    next_file: AtomicUsize,
    progress: Arc<Progress>,
    limit: Option<Limit>,
}

/// Rows after which a stage is not read any further.
#[derive(Debug)]
struct Limit {
    most: u64,
    /// The rows until then.
    kept: Mutex<Option<StageData>>,
    /// Rows that could not be read. They have a writer of their own, which is lost when the reading
    /// is cut short.
    bad: Mutex<Vec<RecordBatch>>,
}

impl StageStore {
    /// `budget` is the number of bytes all stages together may keep in memory.
    /// The spill directory is readable by the current user only and removed on drop.
    pub fn new(budget: usize) -> Result<Self> {
        Self::sharing(Memory::of(budget * 4), Arc::default())
    }

    /// Every row written is counted, and a stop request ends the writing.
    pub fn sharing(memory: Arc<Memory>, progress: Arc<Progress>) -> Result<Self> {
        let dir = Temporary::new("clearpipe-spill-")
            .context("failed to create spill directory")?;
        progress.uses(dir.path());
        Ok(Self {
            inner: Arc::new(StoreInner {
                dir,
                memory,
                spilled: AtomicUsize::new(0),
                next_file: AtomicUsize::new(0),
                progress,
                limit: None,
            }),
        })
    }

    /// Stop every writer after this many rows. It fails then; what it had is in [`Self::cut_short`].
    /// Only for a store that nobody uses yet.
    pub fn at_most(mut self, most: u64) -> Self {
        if let Some(s) = Arc::get_mut(&mut self.inner) {
            s.limit = Some(Limit { most, kept: Mutex::default(), bad: Mutex::default() });
        }
        self
    }

    pub fn is_cut_short(&self) -> bool {
        self.inner.limit.as_ref().is_some_and(|l| l.kept.lock().unwrap_or_else(|e| e.into_inner()).is_some())
    }

    pub fn cut_short(&self) -> Option<StageData> {
        self.inner.limit.as_ref()?.kept.lock().unwrap_or_else(|e| e.into_inner()).take()
    }

    /// The rows that could not be read before the reading was cut short.
    pub fn bad_rows(&self) -> Vec<RecordBatch> {
        self.inner.limit.as_ref().map(|l| l.bad.lock().unwrap_or_else(|e| e.into_inner()).clone()).unwrap_or_default()
    }

    pub fn budget(&self) -> usize {
        self.inner.memory.most_for_rows()
    }

    /// Bytes that went to disk because the memory was full.
    pub fn spilled(&self) -> usize {
        self.inner.spilled.load(Ordering::Relaxed)
    }

    pub fn writer(&self) -> StageWriter {
        StageWriter {
            store: self.inner.clone(),
            schema: None,
            memory: Reserved::new(self.inner.clone()),
            batches: Vec::new(),
            file: None,
            rows: 0,
            bytes: 0,
            taps: Vec::new(),
            keep: true,
        }
    }

    /// A writer whose rows also go to `taps`. Without `keep`, they go nowhere else.
    pub fn tapped(&self, taps: Vec<Tap>, keep: bool) -> StageWriter {
        StageWriter { taps, keep, ..self.writer() }
    }

    /// Count rows that are read but not stored here. An error if someone asked the run to stop.
    pub fn count_read(&self, rows: usize) -> Result<()> {
        self.inner.progress.add_read(rows as u64)
    }

    /// One writer per hash partition; these go straight to disk because there may be many.
    pub fn spill_writers(&self, count: usize) -> Vec<StageWriter> {
        (0..count)
            .map(|_| {
                let mut w = self.writer();
                w.memory.disabled = true;
                w
            })
            .collect()
    }
}

/// Bytes counted against the store budget; returned to it on drop.
#[derive(Debug)]
struct Reserved {
    store: Arc<StoreInner>,
    bytes: usize,
    disabled: bool,
}

impl Reserved {
    fn new(store: Arc<StoreInner>) -> Self {
        Self { store, bytes: 0, disabled: false }
    }

    fn try_grow(&mut self, by: usize) -> bool {
        if self.disabled || !self.store.memory.take_for_rows(by) {
            return false;
        }
        self.bytes += by;
        true
    }

    fn release(&mut self) {
        self.store.memory.return_from_rows(self.bytes);
        self.bytes = 0;
    }
}

impl Drop for Reserved {
    fn drop(&mut self) {
        self.release();
    }
}

pub struct StageWriter {
    store: Arc<StoreInner>,
    schema: Option<SchemaRef>,
    memory: Reserved,
    batches: Vec<RecordBatch>,
    file: Option<(PathBuf, FileWriter<std::io::BufWriter<File>>)>,
    rows: u64,
    bytes: usize,
    taps: Vec<Tap>,
    keep: bool,
}

/// Passes rows on while they are written. The receiver keeps count of what still waits, because a
/// writer cannot wait itself.
#[derive(Debug)]
pub struct Tap {
    to: mpsc::UnboundedSender<RecordBatch>,
    waiting: Arc<Waiting>,
}

/// Batches on their way to a [`TapReader`].
#[derive(Debug, Default)]
pub struct Waiting {
    batches: AtomicUsize,
    closed: AtomicBool,
    fewer: Notify,
    enough: Notify,
}

impl Waiting {
    /// Wait until the receiver has caught up. One task at a time may wait.
    pub async fn room(&self, most: usize) {
        while self.batches.load(Ordering::SeqCst) > most && !self.closed.load(Ordering::SeqCst) {
            self.fewer.notified().await;
        }
    }

    /// Let the receiver see the end of the rows now, whatever still waits.
    pub fn end(&self) {
        self.enough.notify_one();
    }
}

#[derive(Debug)]
pub struct TapReader {
    from: mpsc::UnboundedReceiver<RecordBatch>,
    waiting: Arc<Waiting>,
}

pub fn tap() -> (Tap, TapReader, Arc<Waiting>) {
    let (to, from) = mpsc::unbounded_channel();
    let waiting = Arc::new(Waiting::default());
    (Tap { to, waiting: waiting.clone() }, TapReader { from, waiting: waiting.clone() }, waiting)
}

impl TapReader {
    /// The first batch, which may be empty, tells the columns.
    pub async fn next(&mut self) -> Option<RecordBatch> {
        let b = tokio::select! {
            biased;
            () = self.waiting.enough.notified() => None,
            b = self.from.recv() => b,
        }?;
        self.waiting.batches.fetch_sub(1, Ordering::SeqCst);
        self.waiting.fewer.notify_one();
        Some(b)
    }
}

impl Drop for TapReader {
    fn drop(&mut self) {
        self.waiting.closed.store(true, Ordering::SeqCst);
        self.waiting.fewer.notify_one();
    }
}

impl StageWriter {
    pub fn rows(&self) -> u64 {
        self.rows
    }

    /// Append a batch. The first batch, which may be empty, fixes the schema.
    pub fn push(&mut self, batch: RecordBatch) -> Result<()> {
        let first = self.schema.is_none();
        let schema = self.schema.get_or_insert_with(|| batch.schema()).clone();
        if first {
            self.pass_on(&RecordBatch::new_empty(schema.clone()));
        }
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let batch = if batch.schema() == schema {
            batch
        } else {
            RecordBatch::try_new(schema.clone(), batch.columns().to_vec())
                .context("stage produced batches with different schemas")?
        };
        let store = self.store.clone();
        let (batch, last) = match &store.limit {
            Some(l) if batch.schema().index_of("_reject_reason").is_ok() => {
                let mut bad = l.bad.lock().unwrap_or_else(|e| e.into_inner());
                // Enough to say what is wrong.
                if bad.iter().map(|b| b.num_rows()).sum::<usize>() < 100_000 {
                    bad.push(batch.clone());
                }
                (batch, false)
            }
            Some(l) if self.rows + batch.num_rows() as u64 > l.most => (batch.slice(0, (l.most - self.rows) as usize), true),
            _ => (batch, false),
        };
        self.write(batch)?;
        if let (true, Some(l)) = (last, &store.limit) {
            let whole = std::mem::replace(self, StageStore { inner: store.clone() }.writer());
            *l.kept.lock().unwrap_or_else(|e| e.into_inner()) = Some(whole.finish()?);
            bail!("enough rows were read");
        }
        Ok(())
    }

    fn write(&mut self, batch: RecordBatch) -> Result<()> {
        let schema = batch.schema();
        self.rows += batch.num_rows() as u64;
        // Rows sorted into hash partitions are written once more later; count them then.
        self.store.progress.add_rows(if self.memory.disabled { 0 } else { batch.num_rows() as u64 })?;
        let pieces = (0..batch.num_rows())
            .step_by(MAX_BATCH_ROWS)
            .map(|at| batch.slice(at, MAX_BATCH_ROWS.min(batch.num_rows() - at)));
        if !self.taps.is_empty() {
            pieces.clone().for_each(|b| self.pass_on(&b));
        }
        if !self.keep {
            return Ok(());
        }
        let size = rows_size(&batch);
        self.bytes += size;
        if self.file.is_none() {
            if self.memory.try_grow(size) {
                self.batches.extend(pieces);
                return Ok(());
            }
            self.store.spilled.fetch_add(self.bytes - size, Ordering::Relaxed);
            self.start_spill(&schema)?;
        }
        self.store.spilled.fetch_add(size, Ordering::Relaxed);
        let (_, writer) = self.file.as_mut().expect("spill file is open");
        for piece in pieces {
            writer.write(&piece).context("failed to write spill file (disk full?)")?;
        }
        Ok(())
    }

    fn pass_on(&self, batch: &RecordBatch) {
        for t in &self.taps {
            t.waiting.batches.fetch_add(1, Ordering::SeqCst);
            // A receiver that is gone has its own error, which is reported in its turn.
            let _ = t.to.send(batch.clone());
        }
    }

    fn start_spill(&mut self, schema: &SchemaRef) -> Result<()> {
        let n = self.store.next_file.fetch_add(1, Ordering::Relaxed);
        let path = self.store.dir.path().join(format!("{n}.arrow"));
        let options = IpcWriteOptions::default()
            .try_with_compression(Some(CompressionType::LZ4_FRAME))?;
        let file = std::io::BufWriter::with_capacity(1 << 20, File::create(&path)?);
        let mut writer = FileWriter::try_new_with_options(file, schema, options)?;
        for b in self.batches.drain(..) {
            writer.write(&b).context("failed to write spill file (disk full?)")?;
        }
        self.memory.release();
        self.file = Some((path, writer));
        Ok(())
    }

    pub fn finish(self) -> Result<StageData> {
        let schema = self.schema.context("stage produced no schema")?;
        let body = match self.file {
            None if !self.keep => Body::PassedOn,
            Some((path, mut writer)) => {
                writer.finish()?;
                writer.into_inner()?;
                Body::File(Arc::new(SpillFile { path, _store: self.store }))
            }
            None => Body::Memory(Arc::new((self.batches, self.memory))),
        };
        Ok(StageData { schema, rows: self.rows, bytes: self.bytes, body })
    }
}

/// The bytes that the rows of a batch take. A batch cut from a larger one shares its buffers, and
/// `get_array_memory_size` would count all of them again for every piece.
pub fn rows_size(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|c| match c.data_type() {
            DataType::Utf8View => 16 * c.len() + c.as_string_view().total_buffer_bytes_used(),
            DataType::BinaryView => 16 * c.len() + c.as_binary_view().total_buffer_bytes_used(),
            _ => c.to_data().get_slice_memory_size().unwrap_or_else(|_| c.get_array_memory_size()),
        })
        .sum()
}

pub fn columns_named(schema: &Schema, names: &[&str]) -> Vec<usize> {
    (0..schema.fields().len()).filter(|i| names.contains(&schema.field(*i).name().as_str())).collect()
}

#[derive(Debug)]
struct SpillFile {
    path: PathBuf,
    _store: Arc<StoreInner>,
}

impl Drop for SpillFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

#[derive(Debug, Clone)]
enum Body {
    Memory(Arc<(Vec<RecordBatch>, Reserved)>),
    File(Arc<SpillFile>),
    /// The rows went to the only nodes that want them, and only their number is left.
    PassedOn,
}

/// A finished stage output. Cloning is cheap; the data is freed with the last clone.
#[derive(Debug, Clone)]
pub struct StageData {
    schema: SchemaRef,
    rows: u64,
    bytes: usize,
    body: Body,
}

impl StageData {
    /// No rows and no columns.
    pub fn empty() -> Self {
        Self { schema: Arc::new(Schema::empty()), rows: 0, bytes: 0, body: Body::PassedOn }
    }

    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub fn rows(&self) -> u64 {
        self.rows
    }

    /// Uncompressed in-memory size.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    pub fn is_spilled(&self) -> bool {
        matches!(self.body, Body::File(_))
    }

    /// Read every batch in the order it was written.
    pub fn read(&self) -> Result<BatchReader> {
        self.read_part(0, 1)
    }

    /// Read every `of`-th batch, starting at `part`.
    fn read_part(&self, part: usize, of: usize) -> Result<BatchReader> {
        let file = match &self.body {
            Body::Memory(_) => None,
            Body::PassedOn => anyhow::bail!("internal error: these rows were not kept"),
            Body::File(f) => Some(FileReader::try_new_buffered(File::open(&f.path)?, None)?),
        };
        let total = match (&self.body, &file) {
            (Body::Memory(m), _) => m.0.len(),
            (_, Some(f)) => f.num_batches(),
            _ => 0,
        };
        Ok(BatchReader { data: self.clone(), file, next: part, step: of, total })
    }

    /// The batches with only the columns in `names`; the others are not read from disk.
    pub fn read_columns(&self, names: &[&str]) -> Result<Box<dyn Iterator<Item = Result<RecordBatch>> + Send>> {
        let keep = columns_named(&self.schema, names);
        if let Body::File(f) = &self.body {
            let held = f.clone();
            let rows = FileReader::try_new_buffered(File::open(&f.path)?, Some(keep))?;
            return Ok(Box::new(rows.map(move |b| {
                let _ = &held;
                b.context("failed to read spill file")
            })));
        }
        Ok(Box::new(self.read()?.map(move |b| Ok(b?.project(&keep)?))))
    }

    /// Some columns of all rows; always at least one (possibly empty) batch, so the schema is known.
    pub fn load_columns(&self, names: &[&str]) -> Result<Vec<RecordBatch>> {
        let mut out = self.read_columns(names)?.collect::<Result<Vec<_>>>()?;
        if out.is_empty() {
            out.push(RecordBatch::new_empty(Arc::new(self.schema.project(&columns_named(&self.schema, names))?)));
        }
        Ok(out)
    }

    /// All rows in memory; always at least one (possibly empty) batch, so the schema is known.
    pub fn load(&self) -> Result<Vec<RecordBatch>> {
        let mut out = self.read()?.collect::<Result<Vec<_>>>()?;
        if out.is_empty() {
            out.push(RecordBatch::new_empty(self.schema.clone()));
        }
        Ok(out)
    }

    /// Expose the data to SQL, in at most `partitions` partitions.
    pub fn table(&self, partitions: usize) -> Result<Arc<dyn TableProvider>> {
        if let Body::Memory(m) = &self.body {
            return Ok(Arc::new(MemTable::try_new(self.schema.clone(), vec![m.0.clone()])?));
        }
        Ok(Arc::new(SpilledTable { data: self.clone(), partitions }))
    }

    /// Expose the data to SQL with batch `i` in partition `i % partitions`.
    pub fn table_by_batch(&self, partitions: usize) -> Result<Arc<dyn TableProvider>> {
        let of = partitions.max(1);
        let parts = (0..of)
            .map(|part| {
                Arc::new(StagePartition { data: self.clone(), part, of }) as Arc<dyn PartitionStream>
            })
            .collect();
        Ok(Arc::new(StreamingTable::try_new(self.schema.clone(), parts)?))
    }
}

/// A spilled stage output. A query that runs on fewer threads to save memory also reads fewer
/// partitions; each of them may need its own sort buffer.
#[derive(Debug)]
struct SpilledTable {
    data: StageData,
    partitions: usize,
}

#[async_trait]
impl TableProvider for SpilledTable {
    fn schema(&self) -> SchemaRef {
        self.data.schema.clone()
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
        let partitions = self.partitions.min(state.config().target_partitions());
        let table = self.data.table_by_batch(partitions).map_err(|e| DataFusionError::External(e.into()))?;
        table.scan(state, projection, filters, limit).await
    }
}

pub struct BatchReader {
    data: StageData,
    file: Option<FileReader<std::io::BufReader<File>>>,
    next: usize,
    step: usize,
    total: usize,
}

impl Iterator for BatchReader {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.next >= self.total {
            return None;
        }
        let i = self.next;
        self.next += self.step;
        match (&self.data.body, &mut self.file) {
            (Body::Memory(m), _) => Some(Ok(m.0[i].clone())),
            (_, Some(f)) => {
                if let Err(e) = f.set_index(i) {
                    return Some(Err(e.into()));
                }
                f.next().map(|b| b.context("failed to read spill file"))
            }
            _ => None,
        }
    }
}

#[derive(Debug)]
struct StagePartition {
    data: StageData,
    part: usize,
    of: usize,
}

impl PartitionStream for StagePartition {
    fn schema(&self) -> &SchemaRef {
        &self.data.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let to_df = |e: anyhow::Error| DataFusionError::External(e.into());
        let batches: Box<dyn Iterator<Item = _> + Send> = match self.data.read_part(self.part, self.of) {
            Ok(reader) => Box::new(reader.map(move |b| b.map_err(to_df))),
            Err(e) => Box::new(std::iter::once(Err(to_df(e)))),
        };
        Box::pin(RecordBatchStreamAdapter::new(
            self.data.schema.clone(),
            futures::stream::iter(batches),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::prelude::SessionContext;

    fn batch(from: i64) -> RecordBatch {
        let ids: Vec<i64> = (from..from + 100).collect();
        let txt: Vec<String> = ids.iter().map(|i| format!("row {i}")).collect();
        RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(ids)) as _),
            ("txt", Arc::new(StringArray::from(txt)) as _),
        ])
        .unwrap()
    }

    #[test]
    fn pieces_of_a_batch_are_counted_once() {
        let n = 100_000;
        let ids = Int64Array::from_iter_values(0..n);
        let names = StringArray::from_iter_values((0..n).map(|i| format!("customer {i}")));
        let views = datafusion::arrow::array::StringViewArray::from_iter_values((0..n).map(|i| format!("customer number {i}")));
        let whole = RecordBatch::try_from_iter([
            ("id", Arc::new(ids) as datafusion::arrow::array::ArrayRef),
            ("name", Arc::new(names)),
            ("view", Arc::new(views)),
        ])
        .unwrap();
        let pieces: usize = (0..100).map(|i| rows_size(&whole.slice(i * 1000, 1000))).sum();
        let all = rows_size(&whole);
        assert!(pieces >= all && pieces < all + all / 50, "{pieces} {all}");
    }

    #[tokio::test]
    async fn spilled_stage_reads_back_in_order_and_through_sql() {
        let store = StageStore::new(20_000).unwrap();
        let mut w = store.writer();
        for i in 0..50 {
            w.push(batch(i * 100)).unwrap();
        }
        let data = w.finish().unwrap();
        assert!(data.is_spilled());
        assert_eq!(store.inner.memory.rows(), 0);
        let ids: Vec<i64> = data
            .read()
            .unwrap()
            .flat_map(|b| {
                let b = b.unwrap();
                b.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec()
            })
            .collect();
        assert_eq!(ids, (0..5000).collect::<Vec<_>>());

        let ctx = SessionContext::new();
        ctx.register_table("t", data.table(4).unwrap()).unwrap();
        let got = ctx.sql("SELECT count(*), sum(id) FROM t").await.unwrap().collect().await.unwrap();
        let sum = got[0].column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
        assert_eq!(sum, 4999 * 5000 / 2);

        ctx.deregister_table("t").unwrap();
        drop(data);
        let left: Vec<_> = std::fs::read_dir(store.inner.dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .filter(|n| n != operators::owner::FILE)
            .collect();
        assert!(left.is_empty(), "{left:?}");
    }

    #[test]
    fn a_huge_batch_is_stored_in_small_pieces() {
        for budget in [0, 1 << 30] {
            let mut w = StageStore::new(budget).unwrap().writer();
            let ids = Int64Array::from_iter_values(0..20_000);
            w.push(RecordBatch::try_from_iter([("id", Arc::new(ids) as _)]).unwrap()).unwrap();
            let data = w.finish().unwrap();
            assert_eq!(data.is_spilled(), budget == 0);
            let sizes: Vec<usize> = data.read().unwrap().map(|b| b.unwrap().num_rows()).collect();
            assert_eq!(sizes, [8192, 8192, 3616]);
            let last = data.load().unwrap().pop().unwrap();
            let ids = last.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            assert_eq!(ids.value(ids.len() - 1), 19_999);
        }
    }

    #[test]
    fn small_stage_stays_in_memory_and_empty_stage_keeps_its_schema() {
        let store = StageStore::new(1 << 20).unwrap();
        let mut w = store.writer();
        w.push(batch(0)).unwrap();
        let data = w.finish().unwrap();
        assert!(!data.is_spilled());
        drop(data);
        assert_eq!(store.inner.memory.rows(), 0);

        let mut w = store.writer();
        w.push(batch(0).slice(0, 0)).unwrap();
        let data = w.finish().unwrap();
        assert_eq!((data.rows(), data.load().unwrap()[0].num_columns()), (0, 2));
    }
}
