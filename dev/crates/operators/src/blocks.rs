//! Reading one file with several threads. The file is cut into blocks that hold whole lines or
//! whole records; each thread takes the next block, reads it and works on it, and the results come
//! back in the order of the file. Where the cuts are does not depend on the number of threads.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Condvar, Mutex, PoisonError};

use anyhow::{anyhow, Result};

/// Large enough that starting on a block costs nothing, small enough that a file of some megabytes
/// already keeps several threads busy.
pub const BLOCK_BYTES: usize = 4 << 20;

/// How far to read on, at a time, for the end of the last line of a block.
const MORE_BYTES: usize = 64 << 10;

/// Threads worth using to read a file, out of `most`.
pub fn threads_for_file(path: &Path, most: usize) -> usize {
    let len = std::fs::metadata(path).map_or(0, |m| m.len()) as usize;
    // Unpacked text is several times as long as the file.
    let len = if crate::text_file::is_gzip(path) { len * 8 } else { len };
    most.clamp(1, len / BLOCK_BYTES + 1)
}

/// Whether the content of a file is what is stored, so that it can be read at any place.
pub fn is_plain_file(path: &Path) -> bool {
    !crate::text_file::is_gzip(path) && std::fs::metadata(path).is_ok_and(|m| m.is_file())
}

/// Where a file may be cut.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cut {
    /// After this byte. A line belongs to the block that it starts in.
    After(u8),
    /// After every so many bytes.
    Every(usize),
}

/// A part of a file.
#[derive(Debug, Default)]
pub struct Block {
    pub data: Vec<u8>,
    /// Where it starts, counted from the first block. Not known for lines in a stream.
    pub at: u64,
    /// Nothing follows it but empty blocks.
    pub last: bool,
}

/// A block that may still have to be read.
pub struct Piece(Source);

enum Source {
    Read(Block),
    File { path: PathBuf, from: u64, range: Range<u64>, len: u64, cut: Cut },
}

impl Piece {
    pub fn read(self) -> io::Result<Block> {
        match self.0 {
            Source::Read(b) => Ok(b),
            Source::File { path, from, range, len, cut } => {
                read_range(&mut File::open(path)?, from, range, len, cut)
            }
        }
    }
}

impl From<Block> for Piece {
    fn from(b: Block) -> Self {
        Self(Source::Read(b))
    }
}

/// `range` and `len` are counted from `from`.
fn read_range(file: &mut File, from: u64, range: Range<u64>, len: u64, cut: Cut) -> io::Result<Block> {
    // With the byte before it, so that a line that starts exactly here is seen to do so.
    let before = (matches!(cut, Cut::After(_)) && range.start > 0) as u64;
    file.seek(SeekFrom::Start(from + range.start - before))?;
    let mut data = Vec::with_capacity((range.end - range.start) as usize + MORE_BYTES);
    file.take(range.end - range.start + before).read_to_end(&mut data)?;
    let Cut::After(end) = cut else {
        return Ok(Block { data, at: range.start, last: range.end == len });
    };
    let mut seen = data.len().saturating_sub(1);
    let stop = loop {
        if let Some(i) = data[seen..].iter().position(|&b| b == end) {
            break seen + i + 1;
        }
        seen = data.len();
        if file.take(MORE_BYTES as u64).read_to_end(&mut data)? == 0 {
            break seen;
        }
    };
    let start = match before {
        0 => 0,
        _ => data[..stop].iter().position(|&b| b == end).map_or(stop, |i| i + 1),
    };
    let last = range.end == len || range.start - before + stop as u64 >= len;
    data.truncate(stop);
    data.drain(..start);
    Ok(Block { data, at: range.start - before + start as u64, last })
}

/// The blocks of a file or stream, in order.
pub struct Blocks {
    cut: Cut,
    size: usize,
    next: Next,
}

enum Next {
    File { path: PathBuf, from: u64, at: u64, len: u64 },
    Stream { from: Box<dyn Read + Send>, kept: Vec<u8>, at: u64, done: bool },
}

impl Blocks {
    /// Of a file that can be read at any place, from byte `from` on.
    pub fn of_file(path: &Path, from: u64, cut: Cut) -> io::Result<Self> {
        let len = std::fs::metadata(path)?.len().saturating_sub(from);
        Ok(Self::new(cut, Next::File { path: path.to_path_buf(), from, at: 0, len }))
    }

    /// Of something that can only be read from start to end.
    pub fn of_stream(from: Box<dyn Read + Send>, cut: Cut) -> Self {
        Self::new(cut, Next::Stream { from, kept: Vec::new(), at: 0, done: false })
    }

    fn new(cut: Cut, next: Next) -> Self {
        let size = match cut {
            Cut::After(_) => BLOCK_BYTES,
            Cut::Every(n) => (BLOCK_BYTES / n.max(1)).max(1) * n.max(1),
        };
        Self { cut, size, next }
    }

    /// For tests, which want to see every cut.
    pub fn with_size(mut self, size: usize) -> Self {
        self.size = size;
        self
    }
}

impl Iterator for Blocks {
    type Item = io::Result<Piece>;

    /// Always gives at least one block, which is empty for an empty file.
    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.next {
            Next::File { path, from, at, len } => {
                if *at >= *len && (*at > 0 || *len > 0) {
                    return None;
                }
                let end = (*at + self.size as u64).min(*len);
                let range = *at..end;
                let piece = Source::File { path: path.clone(), from: *from, range, len: *len, cut: self.cut };
                // One past the end of an empty file, so that it is given only once.
                (*at, *len) = (end.max(1), *len);
                Some(Ok(Piece(piece)))
            }
            Next::Stream { done: true, .. } => None,
            Next::Stream { from, kept, at, done } => {
                let mut data = std::mem::take(kept);
                let (mut seen, mut full) = (0, 0);
                loop {
                    // One byte more than is given out, to know whether anything follows.
                    full += self.size;
                    let want = (full + 1).saturating_sub(data.len()) as u64;
                    match from.take(want).read_to_end(&mut data) {
                        Err(e) => {
                            *done = true;
                            return Some(Err(e));
                        }
                        Ok(got) if (got as u64) < want => {
                            *done = true;
                            break;
                        }
                        Ok(_) => {}
                    }
                    let whole = data.len() - 1;
                    let stop = match self.cut {
                        Cut::After(end) => data[seen..whole].iter().rposition(|&b| b == end).map(|i| seen + i + 1),
                        Cut::Every(_) => Some(full),
                    };
                    if let Some(stop) = stop {
                        *kept = data.split_off(stop);
                        break;
                    }
                    seen = whole;
                }
                let block = Block { at: *at, last: *done, data };
                *at += block.data.len() as u64;
                Some(Ok(Piece::from(block)))
            }
        }
    }
}

struct Queue<J, R> {
    jobs: J,
    /// Jobs handed out and results taken, both counted from 0.
    given: usize,
    taken: usize,
    ready: BTreeMap<usize, R>,
    /// No more jobs, or nobody wants the results any more.
    done: bool,
    working: usize,
}

struct Shared<J, R> {
    queue: Mutex<Queue<J, R>>,
    changed: Condvar,
}

/// Tells the others, also when this thread fails.
struct Leaving<'a, J, R>(&'a Shared<J, R>, bool);

impl<J, R> Drop for Leaving<'_, J, R> {
    fn drop(&mut self) {
        let mut q = self.0.queue.lock().unwrap_or_else(PoisonError::into_inner);
        if self.1 {
            q.working -= 1;
        }
        q.done |= !self.1 || std::thread::panicking();
        self.0.changed.notify_all();
    }
}

/// Do `work` on the jobs with several threads, and give the results to `each` in the order of the
/// jobs. The jobs are taken one at a time, so they may come from a stream. Only a few results wait
/// at any time.
///
/// `each` gets a function for the next result, for the case that it has to see more than one.
pub fn in_order<T: Send, R: Send>(
    threads: usize,
    mut jobs: impl Iterator<Item = T> + Send,
    work: impl Fn(T) -> R + Sync,
    each: impl FnOnce(&mut dyn FnMut() -> Result<Option<R>>) -> Result<()>,
) -> Result<()> {
    if threads <= 1 {
        return each(&mut || Ok(jobs.next().map(&work)));
    }
    let queue = Queue { jobs, given: 0, taken: 0, ready: BTreeMap::new(), done: false, working: threads };
    let shared = Shared { queue: Mutex::new(queue), changed: Condvar::new() };
    let broken = || anyhow!("internal error: a reading thread failed");
    std::thread::scope(|s| {
        for _ in 0..threads {
            s.spawn(|| {
                let _leaving = Leaving(&shared, true);
                loop {
                    let Ok(mut q) = shared.queue.lock() else { return };
                    while !q.done && q.given >= q.taken + threads * 2 {
                        let Ok(again) = shared.changed.wait(q) else { return };
                        q = again;
                    }
                    if q.done {
                        return;
                    }
                    let Some(job) = q.jobs.next() else {
                        q.done = true;
                        return;
                    };
                    let i = q.given;
                    q.given += 1;
                    drop(q);
                    let result = work(job);
                    let Ok(mut q) = shared.queue.lock() else { return };
                    q.ready.insert(i, result);
                    shared.changed.notify_all();
                }
            });
        }
        let _leaving = Leaving(&shared, false);
        each(&mut || {
            let mut q = shared.queue.lock().map_err(|_| broken())?;
            loop {
                let i = q.taken;
                if let Some(r) = q.ready.remove(&i) {
                    q.taken += 1;
                    shared.changed.notify_all();
                    return Ok(Some(r));
                }
                if q.working == 0 {
                    return if q.given == q.taken { Ok(None) } else { Err(broken()) };
                }
                q = shared.changed.wait(q).map_err(|_| broken())?;
            }
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn blocks(b: Blocks) -> Vec<Block> {
        b.map(|p| p.unwrap().read().unwrap()).collect()
    }

    #[test]
    fn every_line_is_in_one_block_wherever_the_cuts_are() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.txt");
        for text in ["", "\n", "a", "a\n", "ab\ncd", "a\nbcdefghij\n\nk\nlm\n", "abcdefghijklmnop"] {
            File::create(&path).unwrap().write_all(format!("???{text}").as_bytes()).unwrap();
            for size in 1..=text.len() + 1 {
                let file = Blocks::of_file(&path, 3, Cut::After(b'\n')).unwrap().with_size(size);
                let stream = Blocks::of_stream(Box::new(io::Cursor::new(text.to_string())), Cut::After(b'\n')).with_size(size);
                for found in [blocks(file), blocks(stream)] {
                    let mut at = 0;
                    for b in found.iter().filter(|b| !b.data.is_empty()) {
                        assert_eq!(b.at, at, "{text:?} in {size}");
                        at += b.data.len() as u64;
                        assert_eq!(b.last, at as usize == text.len() || b.data.last() != Some(&b'\n'), "{text:?} in {size}");
                        assert!(b.last || b.data.last() == Some(&b'\n'));
                    }
                    assert!(found.last().unwrap().last);
                    let whole: Vec<u8> = found.into_iter().flat_map(|b| b.data).collect();
                    assert_eq!(whole, text.as_bytes(), "in {size}");
                }
            }
        }
    }

    #[test]
    fn records_are_never_cut() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.dat");
        std::fs::write(&path, vec![7; 1000]).unwrap();
        let found = blocks(Blocks::of_file(&path, 10, Cut::Every(30)).unwrap().with_size(90));
        assert_eq!(found.iter().map(|b| b.data.len()).sum::<usize>(), 990);
        assert!(found.iter().all(|b| b.at % 30 == 0));
        assert!(found.iter().rev().skip(1).all(|b| !b.last && b.data.len() == 90));
    }

    #[test]
    fn results_come_in_order_and_an_error_or_a_panic_ends_the_work() {
        let square = |i: u64| {
            std::thread::sleep(std::time::Duration::from_micros(i * 7919 % 300));
            i * i
        };
        for threads in [1, 2, 7] {
            let mut got = Vec::new();
            in_order(threads, 0..200, square, |next| {
                while let Some(r) = next()? {
                    got.push(r);
                }
                Ok(())
            })
            .unwrap();
            assert_eq!(got, (0..200).map(|i| i * i).collect::<Vec<u64>>());
            let stopped = in_order(threads, 0.., square, |next| {
                while next()?.is_some_and(|r| r < 100) {}
                Err(anyhow!("enough"))
            });
            assert_eq!(stopped.unwrap_err().to_string(), "enough");
        }
        let failed = std::panic::catch_unwind(|| {
            in_order(3, 0..100, |i| if i == 50 { panic!("on purpose") } else { i }, |next| {
                while next()?.is_some() {}
                Ok(())
            })
        });
        assert!(failed.is_err() || failed.unwrap().is_err());
    }
}
