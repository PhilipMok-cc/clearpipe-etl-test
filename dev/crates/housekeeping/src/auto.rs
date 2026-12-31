//! The daily backup and cleaning. The master looks whether it is time and starts a program of its
//! own for it, so that a large copy does not slow the schedules down.

use std::path::Path;
use std::process::{Child, Stdio};
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

use anyhow::Result;
use chrono::{DateTime, Local, TimeZone, Utc};
use chrono_tz::Tz;
use ir::housekeeping::Housekeeping;
use scheduler::Project;

use crate::{backup, clean, size_text, turn, Place, Status};

const LOOK_EVERY: Duration = Duration::from_secs(5);
/// After a failure, such as a disk that is not connected.
const AGAIN: chrono::Duration = chrono::Duration::hours(1);
/// A program that ended before it could write anything down is not started over and over.
const NOT_BEFORE: Duration = Duration::from_secs(600);

/// Until `stopped`. `in_charge`: this is the master, not one that waits to take over.
pub fn watch(root: &Path, program: &Path, in_charge: &dyn Fn() -> bool, stopped: &Receiver<()>) {
    let mut child: Option<Child> = None;
    let mut started: Option<Instant> = None;
    let mut told = String::new();
    while let Err(RecvTimeoutError::Timeout) = stopped.recv_timeout(LOOK_EVERY) {
        if child.as_mut().is_some_and(|c| matches!(c.try_wait(), Ok(None))) {
            continue;
        }
        child = None;
        if !in_charge() || started.is_some_and(|t| t.elapsed() < NOT_BEFORE) {
            continue;
        }
        let mut go = || -> Result<()> {
            if !is_time(root)? {
                return Ok(());
            }
            started = Some(Instant::now());
            let mut c = scheduler::program::at_low_priority(program);
            child = Some(c.arg("housekeep").current_dir(root).stdin(Stdio::null()).stdout(Stdio::null()).spawn()?);
            Ok(())
        };
        match go() {
            Ok(()) => told.clear(),
            // The same mistake is there every time.
            Err(e) => {
                let e = format!("Housekeeping: {e:#}");
                if e != told {
                    engine::log!("{e}");
                    told = e;
                }
            }
        }
    }
    if let Some(mut c) = child {
        // What it wrote so far is taken away by the next one.
        let _ = c.kill();
        let _ = c.wait();
    }
}

fn is_time(root: &Path) -> Result<bool> {
    let p = Project::open(root)?;
    let set = p.defaults.housekeeping.of(&p.settings.env);
    let s = Status::read(root)?;
    if !set.enabled {
        if s.cleans_since.is_some() {
            // Whoever turns it on again sees first what would be deleted, as at the beginning.
            Status::change(root, |s| (s.cleans_since, s.told_waiting) = (None, false))?;
        }
        return Ok(false);
    }
    let zone: Tz = p.defaults.timezone.parse().unwrap_or(chrono_tz::UTC);
    Ok(due(set, &s, zone, Utc::now()))
}

fn due(set: &Housekeeping, s: &Status, zone: Tz, now: DateTime<Utc>) -> bool {
    let Some(tried) = s.tried_at.map(|t| t.with_timezone(&Utc)) else { return true };
    // The master was stopped in the middle of it. While it works, nobody asks.
    if s.at_work {
        return true;
    }
    let today = now.with_timezone(&zone).date_naive();
    // The hour that a change of the clocks leaves out is made up for by the day before.
    let at = |d: chrono::NaiveDate| zone.from_local_datetime(&d.and_time(set.time)).earliest().map(|t| t.with_timezone(&Utc));
    let last = [Some(today), today.pred_opt()].into_iter().flatten().filter_map(at).find(|t| *t <= now);
    last.is_some_and(|l| tried < l) || s.problem.is_some() && now - tried >= AGAIN
}

/// Back up, then clean, and tell people when something is wrong.
pub fn run(p: &Place) -> Result<()> {
    let _turn = turn(&p.root)?;
    if !p.settings().enabled {
        return Ok(());
    }
    Status::change(&p.root, |s| (s.tried_at, s.at_work) = (Some(Local::now()), true))?;
    let mut wrong: Vec<String> = Vec::new();
    match backup::make_now(p, None, false, true) {
        Ok(m) => {
            engine::tell!("Backup: '{}', {}{}", m.file.display(), size_text(m.bytes), if m.same_disk { "; it is on the same disk as the project, so both are lost when that disk breaks" } else { "" });
            m.about.left_out.iter().for_each(|l| engine::log!("Backup: not in it: {l}"));
            m.deleted.iter().for_each(|f| engine::tell!("Backup: deleted the old one '{}'", f.display()));
        }
        Err(e) => wrong.push(format!("The backup failed: {e:#}")),
    }
    // What it deletes was never meant to be in a backup, so it does not wait for one.
    match cleaning(p) {
        Ok(()) => {}
        Err(e) => wrong.push(format!("Old records could not be deleted: {e:#}")),
    }
    wrong.iter().for_each(|w| engine::log!("Housekeeping: {w}"));

    let today = p.today();
    let s = Status::read(&p.root)?;
    let mut told_on = s.told_on;
    if !wrong.is_empty() && s.told_on != Some(today) {
        let last = s.backup_at.map_or("There is no backup yet.".to_string(), |t| format!("The last good backup is of {}.", t.format("%Y-%m-%d %H:%M")));
        tell(p, "the daily backup and cleaning failed", &format!("{}\n\n{last} It is tried again every hour.", wrong.join("\n")));
        told_on = Some(today);
    } else if wrong.is_empty() && s.told_on.is_some() {
        tell(p, "the daily backup and cleaning works again", "The backup is made and checked.");
        told_on = None;
    }
    let problem = (!wrong.is_empty()).then(|| wrong.join("\n"));
    Status::change(&p.root, |s| (s.problem, s.told_on, s.at_work) = (problem, told_on, false))
}

fn cleaning(p: &Place) -> Result<()> {
    let s = Status::read(&p.root)?;
    if s.cleans_since.is_none() {
        let old = clean::look(p)?;
        if old.is_empty() && !old.skipped.is_empty() {
            // Not looked at is not the same as nothing old: nobody has agreed by that.
            anyhow::bail!("{}", old.skipped.join("\n"));
        }
        if !old.is_empty() {
            let lines = old.lines(false).join("\n");
            engine::tell!("Cleaning: nothing is deleted before somebody has agreed once. See it with `clearpipe clean`, agree with `clearpipe clean --yes`");
            if !s.told_waiting {
                tell(p, "the first cleaning waits for you", &format!("This would be deleted, and nothing is before somebody agrees:\n\n{lines}\n\nIn the project folder, `clearpipe clean` shows it again, and `clearpipe clean --yes` agrees. After that it is done every day."));
                Status::change(&p.root, |s| s.told_waiting = true)?;
            }
            return Ok(());
        }
    }
    // Where nothing is old yet, there is nothing to agree to.
    let done = clean::clean_now(p, true)?;
    if !done.is_empty() || !done.skipped.is_empty() {
        engine::tell!("Cleaning: {}", done.lines(true).join("\n"));
    }
    Ok(())
}

/// Those whom the project tells when a schedule fails.
fn tell(p: &Place, what: &str, body: &str) {
    let env = &p.project.settings.env;
    for to in p.project.defaults.care(env).0.alert.unwrap_or_default() {
        let subject = format!("ClearPipe {} ({env}): {what}", p.name);
        if let Err(e) = scheduler::alert::send(p.project.settings.mail.as_ref(), &to, &subject, body, &format!("housekeeping-{}", Utc::now().timestamp())) {
            engine::log!("Housekeeping: could not tell {to}: {e:#}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn once_a_day_also_when_the_time_was_missed() {
        let (set, zone) = (Housekeeping::default(), chrono_tz::Asia::Hong_Kong);
        let at = |t: &str| DateTime::parse_from_rfc3339(&format!("2026-12-{t}:00+08:00")).unwrap().with_timezone(&Utc);
        let s = |tried: &str, bad: bool| Status { tried_at: Some(at(tried).with_timezone(&Local)), problem: bad.then(String::new), ..Status::default() };
        assert!(due(&set, &Status::default(), zone, at("30T15:00")), "the first time at once");
        assert!(!due(&set, &s("30T07:00", false), zone, at("30T23:00")));
        assert!(!due(&set, &s("30T07:00", false), zone, at("31T06:59")));
        assert!(due(&set, &s("30T07:00", false), zone, at("31T07:00")));
        // The master was off in the morning.
        assert!(due(&set, &s("28T07:00", false), zone, at("31T03:00")));
        assert!(!due(&set, &s("31T03:00", false), zone, at("31T06:00")));
        // Cut off: at once when the master is there again.
        assert!(due(&set, &Status { at_work: true, ..s("31T07:00", false) }, zone, at("31T07:01")));
        // After a failure every hour.
        assert!(!due(&set, &s("30T07:00", true), zone, at("30T07:59")) && due(&set, &s("30T07:00", true), zone, at("30T08:00")));
    }
}
