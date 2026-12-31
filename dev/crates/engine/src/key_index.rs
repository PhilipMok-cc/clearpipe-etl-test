//! The smaller side of a join or lookup, held in memory and found by key.
//!
//! The rows of the main side are looked up batch by batch, on any thread, so they keep their order
//! and need neither a sort nor a place to wait in.

use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::sync::Arc;

use anyhow::{bail, Result};
use datafusion::arrow::array::{new_null_array, Array, ArrayRef, RecordBatch, UInt32Array};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::{cast, interleave, take};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::row::{RowConverter, Rows, SortField};
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion::common::hash_utils::{create_hashes, RandomState};

/// Ends a chain of rows, and marks a main row without a partner.
const NONE: u32 = u32::MAX;
/// Longer results are cut up: one row may have many partners.
const MOST_ROWS: usize = 1 << 16;

/// Turns key columns into bytes and hashes. Both sides are first converted to the same types.
#[derive(Debug)]
pub struct KeyReader {
    types: Vec<DataType>,
    converter: RowConverter,
}

#[derive(Debug)]
pub struct Keys {
    bytes: Rows,
    hashes: Vec<u32>,
    /// Rows with an empty key, which match nothing.
    filled: Option<NullBuffer>,
}

impl KeyReader {
    pub fn new(types: Vec<DataType>) -> Result<Self> {
        let converter = RowConverter::new(types.iter().cloned().map(SortField::new).collect())?;
        Ok(Self { types, converter })
    }

    pub fn read(&self, columns: &[ArrayRef]) -> Result<Keys> {
        let columns =
            columns.iter().zip(&self.types).map(|(c, t)| Ok(cast(c, t)?)).collect::<Result<Vec<_>>>()?;
        let mut hashes = vec![0u64; columns.first().map_or(0, |c| c.len())];
        create_hashes(&columns, &RandomState::with_seed(0x6b65_7973), &mut hashes)?;
        let filled = columns.iter().fold(None, |all, c| NullBuffer::union(all.as_ref(), c.logical_nulls().as_ref()));
        Ok(Keys {
            bytes: self.converter.convert_columns(&columns)?,
            hashes: hashes.into_iter().map(|h| (h >> 32) as u32).collect(),
            filled,
        })
    }
}

impl Keys {
    fn has(&self, row: usize) -> bool {
        self.filled.as_ref().is_none_or(|f| f.is_valid(row))
    }

    /// Memory that these keys take, together with their places in the index.
    pub fn size(&self) -> usize {
        self.bytes.size() + self.hashes.len() * 24
    }
}

/// What happens to a main row without a partner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Miss {
    Drop,
    /// Kept, with empty columns.
    Fill,
    /// Handed over separately.
    Split,
}

pub struct Probed {
    pub rows: Vec<RecordBatch>,
    pub missed: RecordBatch,
    pub hits: u64,
}

#[derive(Debug)]
pub struct KeyIndex {
    reader: Arc<KeyReader>,
    _memory: MemoryReservation,
    batches: Vec<(RecordBatch, Keys)>,
    /// Batch and row of every row.
    places: Vec<(u32, u32)>,
    hashes: Vec<u32>,
    /// First row of every bucket, then the next row of the same bucket. Rows keep their order.
    first: Vec<AtomicU32>,
    next: Vec<AtomicU32>,
    /// Main columns, then the columns that the batches hold.
    schema: SchemaRef,
}

impl KeyIndex {
    pub fn build(
        reader: Arc<KeyReader>,
        batches: Vec<(RecordBatch, Keys)>,
        schema: SchemaRef,
        threads: usize,
        memory: MemoryReservation,
    ) -> Result<Self> {
        let rows: usize = batches.iter().map(|(b, _)| b.num_rows()).sum();
        if rows >= NONE as usize {
            bail!("the reference input has {rows} rows; at most {NONE} can be looked up");
        }
        let mut places = Vec::with_capacity(rows);
        let mut hashes = Vec::with_capacity(rows);
        for (i, (b, keys)) in batches.iter().enumerate() {
            places.extend((0..b.num_rows()).map(|r| (i as u32, r as u32)));
            hashes.extend_from_slice(&keys.hashes);
        }
        let empty = |n: usize| (0..n).map(|_| AtomicU32::new(NONE)).collect::<Vec<_>>();
        let index = Self {
            reader,
            _memory: memory,
            batches,
            places,
            hashes,
            first: empty(rows.max(1).next_power_of_two()),
            next: empty(rows),
            schema,
        };
        let threads = if rows < 100_000 { 1 } else { threads.max(1) };
        let share = index.first.len().div_ceil(threads);
        std::thread::scope(|s| {
            // Every thread fills its own buckets, from the last row to the first.
            for t in 1..threads {
                let index = &index;
                s.spawn(move || index.fill(t * share..(t + 1) * share));
            }
            index.fill(0..share);
        });
        Ok(index)
    }

    fn fill(&self, buckets: std::ops::Range<usize>) {
        for row in (0..self.hashes.len()).rev() {
            let bucket = self.bucket(self.hashes[row]);
            let (batch, at) = self.places[row];
            if buckets.contains(&bucket) && self.batches[batch as usize].1.has(at as usize) {
                self.next[row].store(self.first[bucket].load(Relaxed), Relaxed);
                self.first[bucket].store(row as u32, Relaxed);
            }
        }
    }

    fn bucket(&self, hash: u32) -> usize {
        hash as usize & (self.first.len() - 1)
    }

    /// Look up the rows of `main`, whose keys are `keys`.
    pub fn probe(&self, main: &RecordBatch, keys: &[ArrayRef], miss: Miss) -> Result<Probed> {
        let keys = self.reader.read(keys)?;
        let mut from: Vec<u32> = Vec::with_capacity(main.num_rows());
        let mut to: Vec<u32> = Vec::with_capacity(main.num_rows());
        let mut missed: Vec<u32> = Vec::new();
        let mut hits = 0;
        for row in 0..main.num_rows() {
            let before = to.len();
            if keys.has(row) {
                let (hash, key) = (keys.hashes[row], keys.bytes.row(row));
                let mut at = self.first[self.bucket(hash)].load(Relaxed);
                while at != NONE {
                    let (batch, r) = self.places[at as usize];
                    if self.hashes[at as usize] == hash
                        && self.batches[batch as usize].1.bytes.row(r as usize).as_ref() == key.as_ref()
                    {
                        from.push(row as u32);
                        to.push(at);
                    }
                    at = self.next[at as usize].load(Relaxed);
                }
            }
            hits += (to.len() - before) as u64;
            if to.len() == before {
                match miss {
                    Miss::Drop => {}
                    Miss::Fill => {
                        from.push(row as u32);
                        to.push(NONE);
                    }
                    Miss::Split => missed.push(row as u32),
                }
            }
        }
        // Emit an empty batch with the output schema so empty inputs or 0-match inner/reject lookups still define columns.
        let rows = if from.is_empty() {
            vec![RecordBatch::new_empty(self.schema.clone())]
        } else {
            from.chunks(MOST_ROWS)
                .zip(to.chunks(MOST_ROWS))
                .map(|(from, to)| self.rows(main, from, to))
                .collect::<Result<_>>()?
        };
        let missed = UInt32Array::from(missed);
        let columns = main.columns().iter().map(|c| Ok(take(c, &missed, None)?)).collect::<Result<Vec<_>>>()?;
        let missed = RecordBatch::try_new(main.schema(), columns)?;
        Ok(Probed { rows, missed, hits })
    }

    fn rows(&self, main: &RecordBatch, from: &[u32], to: &[u32]) -> Result<RecordBatch> {
        let all = from.len() == main.num_rows() && from.iter().enumerate().all(|(i, r)| i == *r as usize);
        let mut columns = match all {
            true => main.columns().to_vec(),
            false => {
                let from = UInt32Array::from(from.to_vec());
                main.columns().iter().map(|c| Ok(take(c, &from, None)?)).collect::<Result<Vec<_>>>()?
            }
        };
        // Only the batches that are needed, and one empty row for those without a partner.
        let mut slot = vec![0; self.batches.len()];
        let mut used: Vec<usize> = Vec::new();
        let places: Vec<(usize, usize)> = to
            .iter()
            .map(|at| {
                if *at == NONE {
                    return (0, 0);
                }
                let (batch, row) = self.places[*at as usize];
                let slot = &mut slot[batch as usize];
                if *slot == 0 {
                    used.push(batch as usize);
                    *slot = used.len();
                }
                (*slot, row as usize)
            })
            .collect();
        for (i, field) in self.schema.fields().iter().skip(columns.len()).enumerate() {
            let empty = new_null_array(field.data_type(), 1);
            let parts: Vec<&dyn Array> =
                std::iter::once(empty.as_ref()).chain(used.iter().map(|b| self.batches[*b].0.column(i).as_ref())).collect();
            columns.push(interleave(&parts, &places)?);
        }
        Ok(RecordBatch::try_new(self.schema.clone(), columns)?)
    }
}
