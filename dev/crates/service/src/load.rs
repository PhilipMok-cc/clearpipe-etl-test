//! One load, in a program of its own: a large file that uses up the memory must not take the
//! services with it.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Result};
use scheduler::runner::{classify, LocalRunner, Outcome, Runner, Task, Work};

use crate::arrive::Plan;
use crate::settings::Settings;
use crate::{def, inbox, store};

const BEAT: Duration = Duration::from_secs(2);

/// Run the load `id`, which has been marked as running, and write down what became of it.
pub fn run(root: &Path, id: i64) -> Result<()> {
    let db = store::open(root)?;
    let l = inbox::load(&db, id)?;
    if l.state != "running" {
        bail!("the load number {id} is not running");
    }
    let ended = Arc::new(AtomicBool::new(false));
    let beat = std::thread::spawn({
        let (db, ended) = (store::open(root)?, ended.clone());
        move || {
            while !ended.load(Ordering::Relaxed) {
                let _ = inbox::beat(&db, id);
                std::thread::park_timeout(BEAT);
            }
        }
    });
    let outcome = work(root, &l).map_or_else(
        |e| Outcome::failed(classify(&e), format!("{e:#}")),
        |task| {
            let phase = |p: &str| {
                let _ = inbox::set_phase(&db, id, p);
            };
            LocalRunner.run(task, &phase)
        },
    );
    ended.store(true, Ordering::Relaxed);
    beat.thread().unpark();
    let _ = beat.join();
    inbox::finish(&db, &l, &outcome)
}

fn work(root: &Path, l: &inbox::Load) -> Result<Task> {
    let settings = Settings::load(root)?;
    let plan = Plan::load(root, def::load(root, &l.service)?, &settings.env)?;
    let mut resolved = plan.resolve(root, &settings.env, &l.params)?;
    resolved.sys.insert("attempt_id".into(), l.attempt.to_string());
    let timeout = (plan.service.timeout != Duration::MAX).then_some(plan.service.timeout);
    Ok(Task {
        batch_id: 0,
        job_id: l.service.clone(),
        attempt: l.attempt.into(),
        timeout,
        live: Arc::default(),
        work: Work::Pipeline { ir: Box::new(plan.ir), resolved: Box::new(resolved), mem_mb: settings.memory_mb },
    })
}
