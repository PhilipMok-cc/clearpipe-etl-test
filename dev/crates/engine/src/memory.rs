//! How much memory a run may use, and who has how much of it. Rows between nodes and the working
//! memory of queries come out of one limit, so that neither is kept free for nothing. The automatic
//! limit is what the machine has to spare at this moment, so that jobs in other programs count too.

use std::collections::BTreeMap;
use std::fmt::{Display, Formatter};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use datafusion::common::DataFusionError;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation};

use crate::store::Temporary;

const GB: usize = 1 << 30;

/// Queries can count on this much, or on three quarters of a smaller limit. A sort or join that has
/// less writes its rows to disk several times, which costs more than a node output on disk.
const FOR_QUERIES: usize = 2 * GB;

/// Kept free for the operating system and other programs: a tenth of the memory, but at least this.
const FOR_THE_SYSTEM: usize = 2 * GB;

#[derive(Debug)]
pub struct Memory(Mutex<State>);

#[derive(Debug, Default)]
struct State {
    limit: usize,
    /// What the queries together can always have.
    sure: usize,
    /// Rows between nodes.
    rows: usize,
    /// What the queries of each run have.
    queries: BTreeMap<u64, usize>,
    next_run: u64,
    /// The limit is what the machine has to spare. It is seen anew all the time, and what the program
    /// really takes must fit too.
    of_machine: bool,
    looked: Option<Instant>,
    tidied: Option<Instant>,
    full: bool,
}

impl State {
    fn new(limit: usize) -> Self {
        let mut s = Self { limit, ..Self::default() };
        s.sure = limit - s.most_for_rows();
        s
    }

    fn most_for_rows(&self) -> usize {
        self.limit - (self.limit / 4 * 3).min((self.limit / 4).max(FOR_QUERIES))
    }

    /// What the queries of each run can always have, whatever the others do. Without it, a sort that
    /// cannot even start would end the run.
    fn sure_for_queries(&self) -> usize {
        self.sure / self.queries.len().max(1)
    }

    /// What is left for the queries of `run` and for rows, with what `run` has now.
    fn left_by_others(&self, run: u64) -> usize {
        let sure = self.sure_for_queries();
        let others: usize = self.queries.iter().filter(|(r, _)| **r != run).map(|(_, q)| *q.max(&sure)).sum();
        self.limit.saturating_sub(self.rows + others)
    }

    /// Whether the program really takes more than the limit. That is more than was asked for: rows
    /// that are just being read, and memory that was freed but that the allocator keeps.
    fn is_full(&mut self) -> bool {
        let long_ago = |t: Option<Instant>, ms| t.is_none_or(|t| t.elapsed() > Duration::from_millis(ms));
        if self.of_machine && long_ago(self.looked, 50) {
            let look = |s: &mut Self| {
                let (limit, taken) = to_spare();
                (s.limit, s.full) = (limit, taken > limit);
            };
            look(self);
            if self.full && long_ago(self.tidied, 1000) {
                give_back_freed_memory();
                look(self);
                self.tidied = Some(Instant::now());
            }
            self.looked = Some(Instant::now());
        }
        self.full
    }
}

impl Memory {
    pub fn of(limit: usize) -> Arc<Self> {
        Arc::new(Self(Mutex::new(State::new(limit))))
    }

    /// What this machine has to spare.
    pub fn of_this_machine() -> Arc<Self> {
        static SHARED: OnceLock<Arc<Memory>> = OnceLock::new();
        let shared = SHARED.get_or_init(|| Memory::of(0));
        let now = State::new(to_spare().0);
        let mut s = shared.lock();
        (s.limit, s.sure, s.of_machine) = (now.limit, now.sure, true);
        drop(s);
        shared.clone()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn limit(&self) -> usize {
        self.lock().limit
    }

    /// The most that rows between nodes may take.
    pub fn most_for_rows(&self) -> usize {
        self.lock().most_for_rows()
    }

    #[cfg(test)]
    pub fn rows(&self) -> usize {
        self.lock().rows
    }

    /// Take memory for rows between nodes. `false`: they have to go to disk.
    pub fn take_for_rows(&self, bytes: usize) -> bool {
        let mut s = self.lock();
        if s.is_full() || s.rows + bytes > s.most_for_rows() || s.rows + s.queries.values().sum::<usize>() + bytes > s.limit {
            return false;
        }
        s.rows += bytes;
        true
    }

    pub fn return_from_rows(&self, bytes: usize) {
        self.lock().rows -= bytes;
    }
}

/// What Activity Monitor shows. Unlike the resident size, it has the memory that macOS compresses or
/// swaps out, which is what happens first when there is too little.
#[cfg(target_os = "macos")]
fn taken_by_this_program() -> usize {
    // SAFETY: the call fills in the struct of the version that is asked for.
    unsafe {
        let mut usage: libc::rusage_info_v4 = std::mem::zeroed();
        let to = (&raw mut usage).cast();
        match libc::proc_pid_rusage(libc::getpid(), libc::RUSAGE_INFO_V4, to) {
            0 => usage.ri_phys_footprint as usize,
            _ => 0,
        }
    }
}

#[cfg(not(target_os = "macos"))]
fn taken_by_this_program() -> usize {
    use sysinfo::{ProcessRefreshKind, ProcessesToUpdate, System};
    let (Ok(mut system), Ok(me)) = (System::new(), sysinfo::get_current_pid()) else { return 0 };
    let kind = ProcessRefreshKind::nothing().with_memory();
    system.refresh_processes_specifics(ProcessesToUpdate::Some(&[me]), false, kind);
    system.process(me).map_or(0, |p| p.memory() as usize)
}

/// The most memory that this program has had at any time, in bytes; `None` where the system does not say.
pub fn most_memory_used() -> Option<u64> {
    // What `getrusage` says on Linux has the memory of the program that started this one in it.
    #[cfg(target_os = "linux")]
    {
        let status = std::fs::read_to_string("/proc/self/status").ok()?;
        let line = status.lines().find_map(|l| l.strip_prefix("VmHWM:"))?;
        Some(line.trim().trim_end_matches("kB").trim().parse::<u64>().ok()? << 10)
    }
    #[cfg(all(unix, not(target_os = "linux")))]
    {
        Some(usage()?.ru_maxrss as u64)
    }
    #[cfg(not(unix))]
    None
}

/// What this program has taken of all cores together.
pub fn cpu_time() -> Option<Duration> {
    #[cfg(unix)]
    {
        let u = usage()?;
        let of = |t: libc::timeval| Duration::new(t.tv_sec as u64, t.tv_usec as u32 * 1000);
        Some(of(u.ru_utime) + of(u.ru_stime))
    }
    #[cfg(not(unix))]
    None
}

#[cfg(unix)]
fn usage() -> Option<libc::rusage> {
    let mut u = std::mem::MaybeUninit::<libc::rusage>::zeroed();
    // SAFETY: the system fills in the whole struct, of which all zeros is valid too.
    unsafe { (libc::getrusage(libc::RUSAGE_SELF, u.as_mut_ptr()) == 0).then(|| u.assume_init()) }
}

/// The allocators of Linux and macOS keep much of what is freed, for the next time.
fn give_back_freed_memory() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    // SAFETY: may be called at any time, from any thread.
    unsafe {
        libc::malloc_trim(0);
    }
    #[cfg(target_os = "macos")]
    {
        extern "C" {
            fn malloc_zone_pressure_relief(zone: *mut std::ffi::c_void, goal: usize) -> usize;
        }
        // SAFETY: no zone means all of them, and no goal as much as possible.
        unsafe { malloc_zone_pressure_relief(std::ptr::null_mut(), 0) };
    }
}

static LEFT_ALONE: AtomicUsize = AtomicUsize::new(0);

/// Keep so many bytes of this machine for other programs, from now on.
pub fn leave_memory(bytes: usize) {
    LEFT_ALONE.store(bytes, Ordering::Relaxed);
}

/// Environment variable with the most memory, in MB, that all ClearPipe programs on this machine may
/// use together. Programs that one of them starts get it too.
pub const MOST_MEMORY: &str = "CLEARPIPE_MEMORY_MB";

fn most_together() -> Option<u64> {
    static MOST: OnceLock<Option<u64>> = OnceLock::new();
    *MOST.get_or_init(|| std::env::var(MOST_MEMORY).ok()?.trim().parse::<u64>().ok().filter(|m| *m > 0).map(|m| m << 20))
}

/// What the other ClearPipe programs take. Looking at all programs is slow, so not every time.
fn taken_by_the_others() -> u64 {
    static SEEN: Mutex<Option<(Instant, u64)>> = Mutex::new(None);
    let mut seen = SEEN.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some((at, taken)) = *seen {
        if at.elapsed() < Duration::from_secs(1) {
            return taken;
        }
    }
    use sysinfo::{ProcessRefreshKind, ProcessesToUpdate, System, UpdateKind};
    let (Ok(mut system), Ok(me), Ok(own)) = (System::new(), sysinfo::get_current_pid(), std::env::current_exe()) else { return 0 };
    let kind = ProcessRefreshKind::nothing().with_memory().with_exe(UpdateKind::Always);
    system.refresh_processes_specifics(ProcessesToUpdate::All, true, kind);
    let others = system.processes().values().filter(|p| p.pid() != me && p.thread_kind().is_none() && p.exe() == Some(own.as_path()));
    let taken = others.map(|p| p.memory()).sum();
    *seen = Some((Instant::now(), taken));
    taken
}

/// What a new run could use now, in bytes.
pub fn memory_to_spare() -> usize {
    to_spare().0
}

/// Free memory without what the operating system needs, and what this program takes.
fn to_spare() -> (usize, usize) {
    use sysinfo::{ProcessRefreshKind, ProcessesToUpdate, System};
    let Ok(mut system) = System::new() else { return (GB, 0) };
    system.refresh_memory();
    let (mut total, mut free) = (system.total_memory(), system.available_memory());
    if cfg!(target_os = "macos") {
        // Here "available" has the memory that other programs are using at this moment.
        free = total.saturating_sub(system.used_memory());
    }
    let me = sysinfo::get_current_pid().ok();
    if let Some(me) = me {
        let kind = ProcessRefreshKind::nothing().with_memory();
        system.refresh_processes_specifics(ProcessesToUpdate::Some(&[me]), false, kind);
    }
    let me = me.and_then(|me| system.process(me));
    // In a container, or a service with a limit, that limit counts. What it calls free leaves out the
    // files that Linux keeps in memory only as long as nobody else needs it.
    if let Some(c) = me.and_then(|p| p.cgroup_limits()).or_else(|| system.cgroup_limits()) {
        total = total.min(c.total_memory);
        free = free.min(c.total_memory.saturating_sub(c.rss));
    }
    // What this program holds is used by its runs or can be used again.
    let taken = if cfg!(target_os = "macos") { taken_by_this_program() } else { me.map_or(0, |p| p.memory() as usize) };
    let whole = spare(total as usize, free as usize + taken);
    // Nothing is kept free inside this limit: the rest of the machine is.
    let most = most_together().map_or(usize::MAX, |m| m.saturating_sub(taken_by_the_others()) as usize);
    (whole.min(most.max(GB / 4)), taken)
}

fn spare(total: usize, free: usize) -> usize {
    let kept = (total / 10).max(FOR_THE_SYSTEM);
    // On a small or busy machine, half of what is free.
    free.min(total).saturating_sub(kept).max(free / 2).saturating_sub(LEFT_ALONE.load(Ordering::Relaxed)).max(GB / 4)
}

/// Gives the queries of one run their memory. Those that can write to disk get equal shares, as in
/// DataFusion's `FairSpillPool`.
#[derive(Debug)]
pub struct QueryPool {
    memory: Arc<Memory>,
    run: u64,
    state: Mutex<Queries>,
    /// DataFusion spill directory kept alive for the session.
    temp: Option<Temporary>,
}

#[derive(Debug, Default)]
struct Queries {
    spillers: usize,
    spillable: usize,
    fixed: usize,
}

/// Whether a consumer gets an equal share. A merge join can write to disk too, but it keeps little and
/// does so when it is refused: a share of its own would be taken from the sorts below it.
fn shares(c: &MemoryConsumer) -> bool {
    c.can_spill() && !c.name().starts_with("SMJStream")
}

impl QueryPool {
    #[cfg(test)]
    pub fn new(memory: Arc<Memory>) -> Self {
        Self::create(memory, None)
    }

    pub(crate) fn with_temp(memory: Arc<Memory>, temp: Temporary) -> Self {
        Self::create(memory, Some(temp))
    }

    fn create(memory: Arc<Memory>, temp: Option<Temporary>) -> Self {
        let mut m = memory.lock();
        let run = m.next_run;
        m.next_run += 1;
        m.queries.insert(run, 0);
        drop(m);
        Self { memory, run, state: Mutex::default(), temp }
    }

    pub(crate) fn temp_path(&self) -> Option<&Path> {
        self.temp.as_ref().map(Temporary::path)
    }

    /// What queries can count on, also when other runs are large.
    pub fn sure(&self) -> usize {
        self.memory.lock().sure_for_queries()
    }

    /// What this run could still take for queries and rows together.
    pub fn unused(&self) -> usize {
        let m = self.memory.lock();
        m.left_by_others(self.run).saturating_sub(m.queries[&self.run])
    }

    fn state(&self) -> MutexGuard<'_, Queries> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn change(&self, r: &MemoryReservation, by: impl Fn(&mut usize)) {
        let mut q = self.state();
        by(if shares(r.consumer()) { &mut q.spillable } else { &mut q.fixed });
        by(self.memory.lock().queries.entry(self.run).or_default());
    }
}

impl Drop for QueryPool {
    fn drop(&mut self) {
        self.memory.lock().queries.remove(&self.run);
    }
}

impl MemoryPool for QueryPool {
    fn name(&self) -> &str {
        "clearpipe"
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.state().spillers += shares(consumer) as usize;
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.state().spillers -= shares(consumer) as usize;
    }

    fn grow(&self, r: &MemoryReservation, by: usize) {
        self.change(r, |n| *n += by);
    }

    fn shrink(&self, r: &MemoryReservation, by: usize) {
        self.change(r, |n| *n -= by);
    }

    fn try_grow(&self, r: &MemoryReservation, by: usize) -> Result<(), DataFusionError> {
        let mut q = self.state();
        let mut m = self.memory.lock();
        let full = m.is_full();
        let sure = m.sure_for_queries();
        let spills = shares(r.consumer());
        // What cannot go to disk may go on when the program takes too much: the run would fail.
        let pool = match m.left_by_others(self.run).min(m.limit / 4 * 3).max(sure) {
            more if more > sure && spills && full => sure,
            pool => pool,
        };
        let left = if spills {
            (pool.saturating_sub(q.fixed) / q.spillers.max(1)).saturating_sub(r.size())
        } else {
            pool.saturating_sub(q.fixed + q.spillable)
        };
        if by > left {
            return Err(DataFusionError::ResourcesExhausted(format!(
                "{} needs {} MB more memory, but only {} MB of {} MB are left for it",
                r.consumer().name(),
                by.div_ceil(1 << 20),
                left >> 20,
                m.limit >> 20
            )));
        }
        *(if spills { &mut q.spillable } else { &mut q.fixed }) += by;
        *m.queries.entry(self.run).or_default() += by;
        Ok(())
    }

    fn reserved(&self) -> usize {
        let q = self.state();
        q.spillable + q.fixed
    }

    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.memory.limit() / 4 * 3)
    }
}

impl Display for QueryPool {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}({} MB)", self.name(), self.memory.limit() >> 20)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_system_keeps_its_part() {
        assert_eq!(spare(64 * GB, 60 * GB), 60 * GB - 64 * GB / 10);
        assert_eq!(spare(16 * GB, 13 * GB), 11 * GB);
        assert_eq!(spare(16 * GB, 3 * GB), 3 * GB / 2);
        assert_eq!(spare(2 * GB, GB / 8), GB / 4);
        assert!(to_spare().0 >= GB / 4);
    }

    /// Memory that was written to counts, and what others use is not to spare.
    #[test]
    fn what_programs_use_is_seen() {
        let before = taken_by_this_program();
        let held = vec![1u8; 256 << 20];
        assert!(taken_by_this_program() >= before + (200 << 20), "{before}");
        drop(std::hint::black_box(held));
        let mut system = sysinfo::System::new().unwrap();
        system.refresh_memory();
        let unused = system.total_memory().saturating_sub(system.used_memory()) as usize + taken_by_this_program();
        if cfg!(target_os = "macos") {
            assert!(to_spare().0 <= unused.max(GB / 4) + GB, "{} of {unused}", to_spare().0);
        }
    }

    #[test]
    fn rows_and_queries_share_one_limit() {
        let memory = Memory::of(16 * GB);
        assert_eq!(memory.most_for_rows(), 12 * GB);
        assert_eq!(Memory::of(GB).most_for_rows(), GB / 4);
        let run = Arc::new(QueryPool::new(memory.clone()));
        let pool: Arc<dyn MemoryPool> = run.clone();
        let hash = MemoryConsumer::new("hash").register(&pool);
        let sorts = [1, 2].map(|_| MemoryConsumer::new("sort").with_can_spill(true).register(&pool));

        assert!(memory.take_for_rows(10 * GB));
        assert_eq!(run.unused(), 6 * GB);
        assert!(hash.try_grow(2 * GB).is_ok());
        // Two sorts share the four that are left.
        assert!(sorts[0].try_grow(2 * GB).is_ok());
        assert!(sorts[0].try_grow(1).is_err());
        assert!(sorts[1].try_grow(2 * GB).is_ok());
        assert!(hash.try_grow(1).is_err());
        assert!(!memory.take_for_rows(1));
        drop((hash, sorts));
        assert_eq!((run.reserved(), run.unused()), (0, 6 * GB));
        memory.return_from_rows(10 * GB);
        assert_eq!(run.unused(), 16 * GB);
    }

    #[test]
    fn every_run_is_sure_of_a_part() {
        let memory = Memory::of(16 * GB);
        let runs = [1, 2].map(|_| Arc::new(QueryPool::new(memory.clone())));
        let sort = |i: usize| {
            let pool: Arc<dyn MemoryPool> = runs[i].clone();
            MemoryConsumer::new("sort").with_can_spill(true).register(&pool)
        };
        let (first, second) = (sort(0), sort(1));
        assert!(memory.take_for_rows(12 * GB));
        assert_eq!(runs[0].sure(), 2 * GB);
        // What the other run has not yet asked for stays free.
        assert!(first.try_grow(2 * GB).is_ok());
        assert!(first.try_grow(1).is_err());
        assert!(second.try_grow(2 * GB).is_ok());

        // A third run gets its part although the others already have it.
        let late = Arc::new(QueryPool::new(memory.clone()));
        let pool: Arc<dyn MemoryPool> = late.clone();
        assert!(MemoryConsumer::new("late").register(&pool).try_grow(late.sure()).is_ok());
        drop((pool, late));
        assert_eq!(runs[0].sure(), 2 * GB);
    }
}
