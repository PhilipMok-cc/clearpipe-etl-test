//! A pipeline job in a program of its own. When it uses up the memory or crashes, only that job ends.
//!
//! Both sides write one JSON value per line. The master sends the [`Order`] first. The job then
//! tells its phase and waits for the answer, so that nothing is published before the master has it
//! on record. When the master is gone, the input ends and the job stops at once.

use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, ExitStatus, Stdio};
use std::sync::mpsc::{channel, RecvTimeoutError};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::{Context, Result};
use engine::runner::unfinished_folders;
use engine::{Progress, Snapshot};
use serde::{Deserialize, Serialize};

use crate::project::Project;
use crate::runner::{Class, LocalRunner, Outcome, Runner, Task, Work};
use crate::state::UsedParam;

/// How often the job looks whether there is progress to tell.
const TELL_EVERY: Duration = Duration::from_millis(200);

/// The environment variable that tells a job on which machine it is.
pub const MACHINE: &str = "CLEARPIPE_MACHINE";

const TEMPORARY: &str = "clearpipe-job-";

/// What the program needs to run the job exactly as the master prepared it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Order {
    /// The pipeline; empty for a comparison.
    pub file: String,
    #[serde(default)]
    pub compare: Option<Compare>,
    /// The master's environment; a worker may have another one.
    pub env: String,
    pub values: Vec<UsedParam>,
    /// The values of `${sys.*}`.
    pub sys: std::collections::HashMap<String, String>,
    /// The package whose design the run works with; empty for the files of the project.
    #[serde(default)]
    pub release: String,
    pub mem_mb: usize,
    pub timeout_ms: Option<u64>,
    /// Where each earlier attempt of the same job kept its unfinished files. This one cleans up
    /// what an attempt left that was cut off together with everything around it.
    pub earlier: Vec<Vec<PathBuf>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Compare {
    pub id: String,
    pub day: chrono::NaiveDate,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum FromMaster {
    Run(Order),
    /// The phase is on record.
    Noted,
    Stop,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum FromJob {
    Phase(String),
    At(Snapshot),
    Ended(Outcome),
}

fn say(to: &mut impl Write, what: &impl Serialize) -> Result<()> {
    let mut line = serde_json::to_vec(what)?;
    line.push(b'\n');
    to.write_all(&line)?;
    Ok(to.flush()?)
}

// ---- the master's side ----

/// Ends the program when the thread that watches it gives up.
struct Started(Child);

impl Drop for Started {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

pub struct Apart {
    /// The executable of ClearPipe.
    pub program: PathBuf,
    pub root: PathBuf,
    pub order: Order,
    /// The name of the worker, or empty on the master's machine.
    pub machine: String,
    /// Where the job keeps its output files until they are published.
    pub unfinished: Vec<PathBuf>,
}

enum Ended {
    Told(Outcome),
    /// Whoever asked for it does not want it any more.
    Cut,
    /// It ended without a result.
    Silent(ExitStatus),
}

impl Apart {
    /// Start the program and wait for the result.
    pub fn run(self, live: &Progress, phase: &dyn Fn(&str)) -> Outcome {
        let phase = |p: &str| {
            phase(p);
            true
        };
        self.run_until(live, &phase, &|| false).unwrap_or_else(|_| unreachable!("never cut"))
    }

    /// The same, but `cut` ends the program at once, and so does `phase` when it does not allow the
    /// next phase. The error is the phase it was in.
    pub fn run_until(self, live: &Progress, phase: &dyn Fn(&str) -> bool, cut: &dyn Fn() -> bool) -> Result<Outcome, String> {
        let mut now = "starting".to_string();
        let mut note = |p: &str| {
            let go = phase(p);
            if go {
                now = p.to_string();
            }
            go
        };
        let ended = self.watch(live, &mut note, cut);
        if matches!(ended, Ok(Ended::Silent(_) | Ended::Cut)) && nothing_published(&now) {
            self.unfinished.iter().for_each(|d| _ = std::fs::remove_dir_all(d));
        }
        match ended {
            Ok(Ended::Told(o)) => Ok(o),
            Ok(Ended::Cut) => Err(now),
            Ok(Ended::Silent(status)) => Ok(died(status, &now, live.stopped())),
            Err(e) => Ok(Outcome::failed(Class::Machine, format!("cannot start the program of the job: {e:#}"))),
        }
    }

    fn watch(&self, live: &Progress, phase: &mut dyn FnMut(&str) -> bool, cut: &dyn Fn() -> bool) -> Result<Ended> {
        // Deleted here, because a program that is ended by the system cannot do it.
        let temporary = tempfile::Builder::new().prefix(TEMPORARY).tempdir()?;
        let mut c = Command::new(&self.program);
        c.args(["schedule", "run-job"]).current_dir(&self.root).stdin(Stdio::piped()).stdout(Stdio::piped());
        c.env(MACHINE, &self.machine);
        c.env(ir::defaults::ENVIRONMENT, &self.order.env);
        c.env(if cfg!(windows) { "TMP" } else { "TMPDIR" }, temporary.path());
        // Ctrl+C in a terminal is for the master, which then ends its jobs.
        #[cfg(unix)]
        std::os::unix::process::CommandExt::process_group(&mut c, 0);
        let mut job = Started(c.spawn()?);
        let mut to: ChildStdin = job.0.stdin.take().context("no input")?;
        let from = BufReader::new(job.0.stdout.take().context("no output")?);
        let (tx, rx) = channel();
        std::thread::spawn(move || {
            // A library may write something of its own.
            for m in from.lines().map_while(Result::ok).filter_map(|l| serde_json::from_str::<FromJob>(&l).ok()) {
                if tx.send(m).is_err() {
                    break;
                }
            }
        });
        // Writing fails when the program has ended; how it ended says more.
        let _ = say(&mut to, &FromMaster::Run(self.order.clone()));
        let mut asked = false;
        loop {
            if cut() {
                return Ok(Ended::Cut);
            }
            pass_on_stop(live, &mut asked, &mut to);
            match rx.recv_timeout(Duration::from_millis(100)) {
                Ok(FromJob::Phase(p)) => {
                    if !phase(&p) {
                        return Ok(Ended::Cut);
                    }
                    // Before the answer: with that the job begins to publish.
                    pass_on_stop(live, &mut asked, &mut to);
                    let _ = say(&mut to, &FromMaster::Noted);
                }
                Ok(FromJob::At(s)) => live.set(s),
                Ok(FromJob::Ended(o)) => {
                    // It has nothing more to do than to give back its memory.
                    return Ok(Ended::Told(o));
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => return Ok(Ended::Silent(job.0.wait()?)),
            }
        }
    }
}

fn pass_on_stop(live: &Progress, asked: &mut bool, to: &mut ChildStdin) {
    if live.stopped() && !*asked {
        *asked = true;
        let _ = say(to, &FromMaster::Stop);
    }
}

/// Is what a job keeps in its folders in this phase of no use to anyone else?
fn nothing_published(phase: &str) -> bool {
    ["starting", "computing", "changing"].contains(&phase)
}

/// A job that ended in `phase` without a result, for a reason that has nothing to do with the job.
pub fn broken_off(phase: &str, why: &str) -> Outcome {
    match phase {
        "appending" => Outcome::failed(Class::Unsure, format!("{why}. It was writing to a table, so the rows may be there already. Check first, then decide whether to resume")),
        "changing" => Outcome::failed(Class::Unsure, format!("{why}. The pipeline has SQL that takes effect at once and cannot be undone. Check first, then decide whether to resume")),
        _ => Outcome::failed(Class::Machine, why),
    }
}

/// What it means that the program ended without a result.
fn died(status: ExitStatus, phase: &str, stopped: bool) -> Outcome {
    #[cfg(unix)]
    let killed = std::os::unix::process::ExitStatusExt::signal(&status) == Some(libc::SIGKILL);
    #[cfg(not(unix))]
    let killed = false;
    let why = match killed {
        true => "the system stopped the program of the job, most likely because memory ran out".to_string(),
        false => format!("the program of the job stopped unexpectedly ({})", crate::runner::problem(status).unwrap_or_default()),
    };
    match phase {
        "appending" | "changing" => broken_off(phase, &why),
        _ if stopped => Outcome::failed(Class::Stopped, "Nothing was published"),
        _ if killed => Outcome::failed(Class::Resource, why),
        _ => Outcome::failed(Class::Unknown, why),
    }
}

// ---- the job's side ----

/// Do the job that the master sends, and end the program.
pub fn serve(root: &Path) -> ! {
    // What the system ends first when there is too little memory: a job, not the master.
    #[cfg(target_os = "linux")]
    let _ = std::fs::write("/proc/self/oom_score_adj", "500");
    let outcome = take(root).unwrap_or_else(|e| Outcome::failed(crate::runner::classify(&e), format!("{e:#}")));
    tell(&FromJob::Ended(outcome));
    // Without waiting for threads that are still busy, or for memory to be freed piece by piece.
    std::process::exit(0)
}

fn tell(what: &FromJob) {
    if say(&mut std::io::stdout().lock(), what).is_err() {
        gone();
    }
}

/// Where this job keeps its output files, as long as nothing is published.
static UNPUBLISHED: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// The master is gone. It cannot delete the temporary files of this job any more.
fn gone() -> ! {
    // Held until the end, so that publishing cannot begin meanwhile.
    let folders = UNPUBLISHED.lock().unwrap_or_else(PoisonError::into_inner);
    folders.iter().for_each(|d| remove(d));
    let dir = std::env::temp_dir();
    if dir.file_name().is_some_and(|n| n.to_string_lossy().starts_with(TEMPORARY)) {
        let _ = std::fs::remove_dir_all(dir);
    }
    std::process::exit(1)
}

/// Other threads of this program may still be writing there.
fn remove(folder: &Path) {
    for _ in 0..50 {
        match std::fs::remove_dir_all(folder) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => std::thread::sleep(Duration::from_millis(10)),
            _ => return,
        }
    }
}

/// Delete what earlier attempts left. One that was cut off while publishing has set aside the files
/// from before; those stay until the job has `succeeded`.
fn clean_up(earlier: &[Vec<PathBuf>], succeeded: bool) {
    for folders in earlier {
        let aside: Vec<PathBuf> = folders.iter().flat_map(|d| set_aside(d)).collect();
        if succeeded {
            for old in &aside {
                // The pipeline may have changed since, and not write this file any more.
                let target = old.ancestors().nth(3).zip(old.file_stem()).map(|(dir, name)| dir.join(name));
                if let Some(t) = target.filter(|t| !t.exists()) {
                    let _ = std::fs::rename(old, t);
                }
            }
        }
        if succeeded || aside.is_empty() {
            folders.iter().for_each(|d| remove(d));
        }
    }
}

fn set_aside(folder: &Path) -> Vec<PathBuf> {
    let all = std::fs::read_dir(folder).into_iter().flatten().flatten().map(|e| e.path());
    all.filter(|p| p.extension().is_some_and(|x| x == "previous")).collect()
}

fn take(root: &Path) -> Result<Outcome> {
    let mut input = std::io::stdin().lines();
    let first = input.next().context("the master sent nothing")??;
    drop(input);
    let FromMaster::Run(order) = serde_json::from_str(&first).context("the master and the job are different versions")? else {
        anyhow::bail!("the master sent no job");
    };
    let live = Arc::<Progress>::default();
    let (tx, noted) = channel();
    let l = Arc::clone(&live);
    std::thread::spawn(move || {
        for line in std::io::stdin().lines().map_while(Result::ok) {
            match serde_json::from_str(&line) {
                Ok(FromMaster::Stop) => l.stop(),
                Ok(FromMaster::Noted) => _ = tx.send(()),
                _ => {}
            }
        }
        gone()
    });
    let l = Arc::clone(&live);
    std::thread::spawn(move || {
        let mut last = Snapshot::default();
        loop {
            std::thread::sleep(TELL_EVERY);
            let s = l.snapshot();
            if s != last {
                tell(&FromJob::At(s.clone()));
                last = s;
            }
        }
    });
    let project = Project::of_release(root, &order.release)?;
    let work = if let Some(what) = order.compare.clone() {
        Work::Compare { design: project.design, env: order.env.clone(), what, mem_mb: order.mem_mb }
    } else {
        let p = project.resolve(&order)?;
        clean_up(&order.earlier, false);
        *UNPUBLISHED.lock().unwrap_or_else(PoisonError::into_inner) = unfinished_folders(&p.0, &p.1);
        Work::Pipeline { ir: Box::new(p.0), resolved: Box::new(p.1), mem_mb: order.mem_mb }
    };
    let task = Task {
        batch_id: 0,
        job_id: String::new(),
        attempt: 0,
        timeout: order.timeout_ms.map(Duration::from_millis),
        live,
        work,
    };
    let noted = Mutex::new(noted);
    let phase = |p: &str| {
        tell(&FromJob::Phase(p.to_string()));
        if noted.lock().unwrap_or_else(PoisonError::into_inner).recv().is_err() {
            gone();
        }
        if !nothing_published(p) {
            UNPUBLISHED.lock().unwrap_or_else(PoisonError::into_inner).clear();
        }
    };
    let begun = std::time::Instant::now();
    let mut outcome = LocalRunner.run(task, &phase);
    if let Outcome::Done { usage, .. } = &mut outcome {
        if let Some(u) = usage {
            u.peak_mb = engine::most_memory_used().unwrap_or(0) >> 20;
            u.cores = engine::cpu_time().unwrap_or_default().as_secs_f32() / begun.elapsed().as_secs_f32().max(0.001);
            u.had_cores = std::thread::available_parallelism().map_or(1, |n| n.get());
        }
        clean_up(&order.earlier, true);
    }
    Ok(outcome)
}

/// For what people look at: jobs come first.
pub fn at_low_priority(program: &Path) -> Command {
    #[cfg(unix)]
    {
        let mut c = Command::new("nice");
        c.args(["-n", "10"]).arg(program);
        c
    }
    #[cfg(windows)]
    {
        const BELOW_NORMAL: u32 = 0x4000;
        let mut c = Command::new(program);
        std::os::windows::process::CommandExt::creation_flags(&mut c, BELOW_NORMAL);
        c
    }
}

/// The executable that is running now.
pub fn this_program() -> Result<PathBuf> {
    std::env::current_exe().context("the ClearPipe program itself was not found")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn files_from_before_stay_until_the_job_has_succeeded() {
        let t = tempfile::tempdir().unwrap();
        let folder = |n: &str| t.path().join("_runs").join(n);
        let files = |n: &str, all: &[&str]| {
            std::fs::create_dir_all(folder(n)).unwrap();
            all.iter().for_each(|f| std::fs::write(folder(n).join(f), n).unwrap());
        };
        files("a_1", &["x.csv"]);
        files("b_2", &["x.csv.previous", "gone.csv.previous"]);
        files("b_2_inputs", &["y.csv"]);
        files("other", &["x.csv"]);
        std::fs::write(t.path().join("x.csv"), "new").unwrap();
        let earlier = [vec![folder("a_1")], vec![folder("b_2_inputs"), folder("b_2")]];
        let left = || ["a_1", "b_2", "b_2_inputs", "other"].map(|n| folder(n).exists());
        clean_up(&earlier, false);
        assert_eq!(left(), [false, true, true, true]);
        clean_up(&earlier, true);
        assert_eq!(left(), [false, false, false, true]);
        let read = |f: &str| std::fs::read_to_string(t.path().join(f)).unwrap();
        assert_eq!((read("x.csv"), read("gone.csv")), ("new".into(), "b_2".into()));
    }
}
