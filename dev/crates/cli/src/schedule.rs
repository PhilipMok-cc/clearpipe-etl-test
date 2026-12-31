//! `clearpipe schedule …`

use std::io::IsTerminal;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result};
use chrono::{DateTime, Local, NaiveDate};
use clap::Subcommand;
use scheduler::def::{Param, Schedule};
use scheduler::{clock_text, state, Scheduler};

#[derive(Subcommand)]
pub enum Command {
    /// List all schedules and how they are
    List,
    /// Check the schedule files; exit code 1 when one cannot start
    Check {
        /// Id of the schedule; checks all when left out
        #[arg(value_name = "SCHEDULE")]
        id: Option<String>,
    },
    /// Run one business day
    Start {
        /// Id of the schedule
        #[arg(value_name = "SCHEDULE")]
        id: String,
        /// Business day, e.g. 20261223
        #[arg(long, value_name = "DATE", value_parser = day)]
        date: NaiveDate,
        /// Which run, when a day has several: the time (1030) or the id of a when (month_end)
        #[arg(long, value_name = "WHICH")]
        at: Option<String>,
        /// Parameter for this run only; can be repeated, e.g. -p region=JP
        #[arg(short = 'p', long = "param", value_name = "NAME=VALUE")]
        params: Vec<String>,
        /// Start over even if the day has a result; the old log is kept
        #[arg(long)]
        redo: bool,
    },
    /// Backfill: run the business days in a range that are not done
    Backfill {
        /// Id of the schedule
        #[arg(value_name = "SCHEDULE")]
        id: String,
        /// From which day
        #[arg(long, value_name = "DATE", value_parser = day)]
        from: NaiveDate,
        /// To which day, that day included
        #[arg(long, value_name = "DATE", value_parser = day)]
        to: NaiveDate,
        /// Only this start: the time (1030) or the id of a when (month_end)
        #[arg(long, value_name = "WHICH")]
        at: Option<String>,
        /// Parameter for this run only; can be repeated, e.g. -p region=JP
        #[arg(short = 'p', long = "param", value_name = "NAME=VALUE")]
        params: Vec<String>,
        /// Also run days that are done again from the start
        #[arg(long)]
        redo: bool,
    },
    /// Go on from where it stopped; jobs that are done are not run again
    Resume {
        /// Id of the schedule
        #[arg(value_name = "SCHEDULE")]
        id: String,
        /// Business day, e.g. 20261223
        #[arg(long, value_name = "DATE", value_parser = day)]
        date: NaiveDate,
        /// Which run, when a day has several: the time (1030) or the id of a when (month_end)
        #[arg(long, value_name = "WHICH")]
        at: Option<String>,
        /// Start from this job instead, and run it and those after it again
        #[arg(long, value_name = "JOB")]
        from_job: Option<String>,
    },
    /// Stop a day: no new jobs start, running ones stop and results that are not complete are not published; resume goes on later
    Stop {
        /// Id of the schedule
        #[arg(value_name = "SCHEDULE")]
        id: String,
        /// Business day, e.g. 20261223
        #[arg(long, value_name = "DATE", value_parser = day)]
        date: NaiveDate,
        /// Which run, when a day has several: the time (1030) or the id of a when (month_end)
        #[arg(long, value_name = "WHICH")]
        at: Option<String>,
        /// Stop only this job; the rest go on
        #[arg(long, value_name = "JOB")]
        job: Option<String>,
        /// Let the running jobs finish and only start no new ones
        #[arg(long, conflicts_with = "job")]
        let_finish: bool,
    },
    /// Show the jobs of a day, the conditions they wait for and the log
    Status {
        /// Id of the schedule
        #[arg(value_name = "SCHEDULE")]
        id: String,
        /// Business day; the latest that has run when left out
        #[arg(long, value_name = "DATE", value_parser = day)]
        date: Option<NaiveDate>,
        /// Which run, when a day has several: the time (1030) or the id of a when (month_end)
        #[arg(long, value_name = "WHICH")]
        at: Option<String>,
    },
    /// Record that a day is not to run
    Skip {
        /// Id of the schedule
        #[arg(value_name = "SCHEDULE")]
        id: String,
        /// Business day, e.g. 20261223
        #[arg(long, value_name = "DATE", value_parser = day)]
        date: NaiveDate,
        /// Which run, when a day has several: the time (1030) or the id of a when (month_end)
        #[arg(long, value_name = "WHICH")]
        at: Option<String>,
        /// Reason, kept in the log
        #[arg(long, value_name = "TEXT")]
        reason: String,
    },
    /// Wait no more for conditions and let a job start
    Release {
        /// Id of the schedule
        #[arg(value_name = "SCHEDULE")]
        id: String,
        /// Business day, e.g. 20261223
        #[arg(long, value_name = "DATE", value_parser = day)]
        date: NaiveDate,
        /// Which run, when a day has several: the time (1030) or the id of a when (month_end)
        #[arg(long, value_name = "WHICH")]
        at: Option<String>,
        /// Id of the job
        #[arg(long, value_name = "JOB")]
        job: String,
        /// Reason, kept in the log
        #[arg(long, value_name = "TEXT")]
        reason: String,
    },
    /// After checking the result, count a failed job as done and go on with the rest
    Accept {
        /// Id of the schedule
        #[arg(value_name = "SCHEDULE")]
        id: String,
        /// Business day, e.g. 20261223
        #[arg(long, value_name = "DATE", value_parser = day)]
        date: NaiveDate,
        /// Which run, when a day has several: the time (1030) or the id of a when (month_end)
        #[arg(long, value_name = "WHICH")]
        at: Option<String>,
        /// Id of the job
        #[arg(long, value_name = "JOB")]
        job: String,
        /// Reason, kept in the log
        #[arg(long, value_name = "TEXT")]
        reason: String,
    },
    /// Tell a schedule that outside data or a system is ready
    Notify {
        /// Name of the signal, as written in the condition of the job
        #[arg(value_name = "NAME")]
        name: String,
        /// Business day, e.g. 20261223
        #[arg(long, value_name = "DATE", value_parser = day)]
        date: NaiveDate,
    },
    /// Send a test message to the alert list of the schedule
    TestAlert {
        /// Id of the schedule
        #[arg(value_name = "SCHEDULE")]
        id: String,
    },
    /// Run one job; used by the scheduler
    #[command(hide = true)]
    RunJob,
    /// Turn on automatic start; needs a running `clearpipe master`
    Enable {
        /// Id of the schedule
        #[arg(value_name = "SCHEDULE")]
        id: String,
    },
    /// Turn off automatic start
    Disable {
        /// Id of the schedule
        #[arg(value_name = "SCHEDULE")]
        id: String,
    },
}

/// `false` means the command worked but the answer is bad news.
pub fn run(root: &Path, command: Command) -> Result<bool> {
    if let Command::RunJob = command {
        let machine = std::env::var(scheduler::program::MACHINE).unwrap_or_default();
        service::reserve::follow(root.to_path_buf(), machine, true);
        scheduler::program::serve(root);
    }
    let s = Scheduler::open(root)?;
    s.run_apart(scheduler::program::this_program()?);
    if !matches!(command, Command::List | Command::Check { .. } | Command::Status { .. } | Command::TestAlert { .. }) {
        s.check_alone()?;
    }
    let seen = state::last_event(&s.db())?;
    match command {
        Command::RunJob => unreachable!("done above"),
        Command::List => {
            for l in s.project().load_all() {
                let v = match &l.parsed {
                    Err(e) => {
                        println!("{:<16} the file has errors: {e}", l.id);
                        continue;
                    }
                    Ok(_) => s.detail(&l.id, None, None, None, None)?,
                };
                let text = |k: &str| v["facts"][k].as_str().unwrap_or("none").to_string();
                println!(
                    "{:<16} {}  current {}  all done up to {}  next {}  automatic start: {}",
                    l.id,
                    v["schedule"]["name"].as_str().unwrap_or_default(),
                    text("current"),
                    text("through"),
                    text("next"),
                    if v["enabled"].is_null() { "off" } else { "on" }
                );
            }
        }
        Command::Check { id } => {
            let mut good = true;
            let all = match id {
                Some(id) => vec![s.project().load(&id)?],
                None => s.project().load_all(),
            };
            for l in all {
                let found = match &l.parsed {
                    Err(e) => vec![e.clone()],
                    Ok((d, _)) => s
                        .project()
                        .issues(d)
                        .into_iter()
                        .map(|i| i.job.map_or(i.text.clone(), |j| format!("{j}: {}", i.text)))
                        .collect(),
                };
                println!("{} {}", if found.is_empty() { "OK  " } else { "FAIL" }, l.id);
                for f in &found {
                    println!("     {f}");
                }
                for w in l.parsed.iter().flat_map(|x| s.project().warnings(&x.0)) {
                    println!("     Note: {}", w.text);
                }
                if let Ok((d, _)) = &l.parsed {
                    settings(&s, d);
                    next_starts(&s, d);
                }
                good &= found.is_empty();
            }
            return Ok(good);
        }
        Command::Start { id, date, at, params, redo } => {
            let b = s.start(&id, date, at.as_deref(), &pairs(&params)?, redo, "Started by command")?;
            return follow(&s, &[b], seen);
        }
        Command::Backfill { id, from, to, at, params, redo } => {
            let runs = s.backfill(&id, from, to, at.as_deref(), &pairs(&params)?, redo)?;
            println!("{} runs to backfill", runs.len());
            let ids: Vec<i64> = runs.iter().map(|r| batch(&s, &id, r.date, Some(&r.slot.key()))).collect::<Result<_>>()?;
            return follow(&s, &ids, seen);
        }
        Command::Resume { id, date, at, from_job } => {
            // Jobs of a program that is gone are settled first, or they would look as if they still ran.
            let mine = s.take_over()?;
            let b = batch(&s, &id, date, at.as_deref())?;
            let open = ["queued", "running"].contains(&state::batch_by_id(&s.db(), b)?.status.as_str());
            if !(mine && open && from_job.is_none()) {
                s.resume(b, from_job.as_deref())?;
            }
            return follow(&s, &[b], seen);
        }
        Command::Stop { id, date, at, job, let_finish } => {
            let b = batch(&s, &id, date, at.as_deref())?;
            if let_finish { s.pause(b)? } else { s.stop(b, job.as_deref())? }
        }
        Command::TestAlert { id } => println!("Sent {}", s.test_alert(&id)?.join(", ")),
        Command::Status { id, date, at } => status(&s, &id, date, at)?,
        Command::Skip { id, date, at, reason } => s.skip(&id, date, at.as_deref(), &reason)?,
        Command::Release { id, date, at, job, reason } => s.release(batch(&s, &id, date, at.as_deref())?, &job, &reason)?,
        Command::Accept { id, date, at, job, reason } => {
            let b = batch(&s, &id, date, at.as_deref())?;
            s.accept(b, &job, &reason)?;
            return follow(&s, &[b], seen);
        }
        Command::Notify { name, date } => s.notify(&name, date)?,
        Command::Enable { id } => {
            if let Some(d) = s.enable(&id, true)? {
                println!("Starts by itself from {d}. A `clearpipe master` must be running.");
            }
        }
        Command::Disable { id } => {
            s.enable(&id, false)?;
        }
    }
    Ok(true)
}

/// The next dates, so that a holiday that moves a start can be checked by eye.
fn next_starts(s: &Scheduler, d: &scheduler::def::Schedule) {
    for w in d.starts() {
        println!("     {}{}", if w.id.is_empty() { String::new() } else { format!("{}: ", w.id) }, w.describe());
    }
    if let Ok(runs) = s.project().upcoming(d, s.now(), 5) {
        for r in runs {
            let from = r.moved_from.map_or(String::new(), |f| format!(" (was {f})"));
            let line = format!("       {} {} {}{from}", r.date, s.project().local_time(d, r.at), r.slot.key());
            println!("{}", line.trim_end());
        }
    }
}

fn pairs(raw: &[String]) -> Result<Vec<Param>> {
    let map = crate::parse_kv_args(raw)?;
    Ok(map.into_iter().map(|(name, value)| Param::new(name, value)).collect())
}

/// `20261222` or `2026-12-22`.
fn day(text: &str) -> Result<NaiveDate, String> {
    ir::dates::parse_day(text).ok_or_else(|| "Write a date as 20261222 or 2026-12-22".to_string())
}

/// The newest batch of a date, or of the run `at` when the date has several.
fn batch(s: &Scheduler, id: &str, d: NaiveDate, at: Option<&str>) -> Result<i64> {
    let at = at.map(|a| a.trim().replace(':', "")).filter(|a| !a.is_empty());
    let mut all = state::batches_on(&s.db(), id, d)?;
    if all.is_empty() {
        anyhow::bail!("“{id}” has not run {d}");
    }
    if let Some(a) = &at {
        let exact = all.iter().any(|b| b.slot.key() == *a);
        all.retain(|b| if exact { b.slot.key() == *a } else { b.slot.when == *a || b.slot.time == *a });
    }
    let last = all.last().with_context(|| format!("“{id}” has not run “{}” of {d}", at.unwrap_or_default()))?;
    let mut keys: Vec<String> = all.iter().map(|b| b.slot.key()).collect();
    keys.dedup();
    if keys.iter().any(|k| *k != last.slot.key()) {
        anyhow::bail!("{d} has several runs; choose one with --at: {}", keys.join(", "));
    }
    Ok(last.id)
}

/// ` 2026-12-30 1030`
fn run_text(b: &state::Batch) -> String {
    format!("{} {} {}", b.schedule_id, b.biz_date, b.slot.key()).trim_end().to_string()
}

fn hms(ms: i64) -> String {
    DateTime::from_timestamp_millis(ms).map(|t| t.with_timezone(&Local).format("%m-%d %H:%M:%S").to_string()).unwrap_or_default()
}

/// What holds for a schedule and where each setting comes from.
fn settings(s: &Scheduler, d: &Schedule) {
    let p = &s.project();
    let (calendar, alert, retry, timeout) = (p.calendar_id(d), p.alert(d), p.retry(d, None), p.timeout(d, None));
    println!("     Environment: {}", p.settings.env);
    println!("     Calendar: {} ({})", calendar.value, calendar.from);
    println!("     Time zone: {} ({})", p.zone(d), if d.timezone.is_some() { "schedule" } else if p.defaults.own_timezone { "project [defaults]" } else { "usual" });
    println!("     Tells when it fails: {} ({})", if alert.value.is_empty() { "nobody".into() } else { alert.value.join(", ") }, alert.from);
    println!("     Tries again: {} times ({})", retry.value, retry.from);
    println!("     Time limit: {} ({})", timeout.value.as_deref().unwrap_or("none"), timeout.from);
    for j in d.jobs.iter().filter(|j| j.retry.is_some() || j.timeout.is_some()) {
        println!("     Job “{}” has its own: tries again {} times, time limit {}", j.name, p.retry(d, Some(j)).value, p.timeout(d, Some(j)).value.as_deref().unwrap_or("none"));
    }
}

/// Run the batches here, or watch them when another process is already the master. Log lines up
/// to `seen` were there before this command and are not shown again.
fn follow(s: &Scheduler, ids: &[i64], seen: i64) -> Result<bool> {
    let mut ids = ids.to_vec();
    // The jobs that are scripts run in this program.
    service::reserve::follow(s.project().root.clone(), String::new(), false);
    let mut mine = s.take_over()?;
    if !mine {
        println!("Handed to the ClearPipe that is running. Ctrl+C leaves; the work goes on.");
    }
    let mut shown = vec![seen; ids.len()];
    loop {
        if !mine && s.take_over()? {
            mine = true;
            println!("The ClearPipe in charge has stopped, so the work goes on here.");
        }
        if mine {
            s.round(false)?;
        }
        for (i, id) in ids.iter().enumerate() {
            let (b, log) = {
                let db = s.db();
                (state::batch_by_id(&db, *id)?, state::events(&db, *id)?)
            };
            if std::io::stderr().is_terminal() && log.first().is_some_and(|e| e.id > shown[i]) {
                eprint!("\r\x1b[2K");
            }
            for e in log.iter().rev().filter(|e| e.id > shown[i]) {
                println!("{} [{}] {}", hms(e.at), run_text(&b), e.text);
            }
            shown[i] = log.first().map_or(shown[i], |e| e.id.max(shown[i]));
        }
        if !s.working(&ids)? && (!s.active(&ids)? || s.stuck(&ids)?) {
            // A ClearPipe that stays goes on with the days that waited for these; here nobody else would.
            let next = if mine { s.next_in_line(&ids)? } else { Vec::new() };
            if next.is_empty() {
                break;
            }
            for id in &next {
                println!("{} waited, and goes on now", run_text(&state::batch_by_id(&s.db(), *id)?));
            }
            shown.resize(ids.len() + next.len(), seen);
            ids.extend(next);
        }
        if std::io::stderr().is_terminal() {
            live_line(s, &ids)?;
        }
        s.wait(Duration::from_millis(200));
    }
    if mine {
        s.finish_alerts(Duration::from_secs(40))?;
    }
    let db = s.db();
    let mut good = true;
    for id in &ids {
        let b = state::batch_by_id(&db, *id)?;
        if b.status != "done" {
            good = false;
            println!("{} did not finish ({})", run_text(&b), if b.status == "queued" { "waits for the day before" } else { status_text(&b.status) });
        }
    }
    Ok(good)
}

/// One line at the bottom of the terminal that shows how far the running jobs are.
fn live_line(s: &Scheduler, ids: &[i64]) -> Result<()> {
    let jobs = state::running_jobs(&s.db())?;
    let text: Vec<String> = jobs
        .iter()
        .filter(|j| ids.contains(&j.batch_id))
        .filter_map(|j| Some(format!("{} {}", j.job_id, step_text(j.progress.as_ref()?))))
        .collect();
    // Cut off rather than wrapped, or the line could not be wiped again.
    let line: String = text.join("; ").chars().take(38).collect();
    eprint!("\r\x1b[2K{line}");
    Ok(())
}

fn step_text(p: &state::Step) -> String {
    format!("step {}/{} {}, {} rows", p.step, p.steps, p.stage, p.rows)
}

fn status(s: &Scheduler, id: &str, date: Option<NaiveDate>, at: Option<String>) -> Result<()> {
    let at = at.map(|a| a.trim().replace(':', ""));
    let (date, at) = match date {
        Some(d) => (Some(d), at),
        // The run that started last. A date only waiting in line has not started.
        None => {
            let all = state::latest_batches(&s.db(), id)?;
            let last = all.iter().filter(|b| b.started_at.is_some()).max_by_key(|b| (b.started_at, b.id));
            (last.map(|b| b.biz_date), at.or(last.map(|b| b.slot.key())))
        }
    };
    let v = s.detail(id, None, date, at.as_deref(), None)?;
    if let Some(e) = v["error"].as_str().or(v["calendar_error"].as_str()) {
        anyhow::bail!("{e}");
    }
    let slots = v["slots"].as_array().cloned().unwrap_or_default();
    if let Some(a) = at.filter(|a| !a.is_empty() && slots.iter().all(|x| x["key"] != a.as_str())) {
        anyhow::bail!("This day has no run “{a}”");
    }
    if slots.len() > 1 {
        for x in &slots {
            println!("  {} {}", pad(x["key"].as_str().unwrap_or_default(), 20), status_text(x["status"].as_str().unwrap_or_default()));
        }
        println!();
    }
    let which = [v["date"].as_str().unwrap_or_default(), v["slot"].as_str().unwrap_or_default()].join(" ");
    println!("{} {}: {}", v["schedule"]["name"].as_str().unwrap_or(id), which.trim_end(), status_text(v["date_status"].as_str().unwrap_or_default()));
    let db = s.db();
    let Some(b) = v["batch"]["batch"]["id"].as_i64() else { return Ok(()) };
    let b = state::batch_by_id(&db, b)?;
    let conditions = state::conditions(&db, b.id)?;
    for j in state::jobs(&db, b.id)? {
        let took = j.started_at.map(|t| clock_text(j.ended_at.unwrap_or_else(|| s.now()) - t)).unwrap_or_default();
        let text = j.progress.as_ref().filter(|_| j.status == "run").map(step_text).or(j.message).unwrap_or_default();
        println!("  {} {} {took:>8}  {text}", pad(&j.job_id, 16), pad(status_text(&j.status), 10));
        if let Some(n) = j.nodes.iter().max_by_key(|n| n.ms).filter(|n| j.status == "done" && n.ms >= 1000) {
            println!("  {:<16} slowest node: {}, {}", "", n.node, clock_text(n.ms as i64));
        }
        for k in conditions.iter().filter(|k| k.job_id == j.job_id && k.met_at.is_none() && j.status == "wait") {
            println!("  {:<16} waits: {}", "", k.detail);
        }
    }
    println!();
    let mut log = state::events(&db, b.id)?;
    log.reverse();
    for e in log {
        println!("{}  {}", hms(e.at), e.text);
    }
    Ok(())
}

/// The same words as on the schedule page.
fn status_text(status: &str) -> &str {
    match status {
        "done" => "done",
        "failed" => "failed",
        "hold" => "waits for the day before",
        "queued" => "in the queue",
        "next" => "not started",
        "running" | "run" => "running",
        "paused" => "paused",
        "skipped" => "skipped",
        "off" => "rest day",
        "unknown" => "the calendar does not have this year yet",
        "wait" => "waiting",
        "retry" => "waits to try again",
        s => s,
    }
}

/// Chinese characters take two columns on a terminal.
fn pad(text: &str, width: usize) -> String {
    let used: usize = text.chars().map(|c| if c.is_ascii() { 1 } else { 2 }).sum();
    format!("{text}{}", " ".repeat(width.saturating_sub(used)))
}
