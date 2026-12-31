//! What the schedule page and the command line show.

use std::cell::RefCell;
use std::collections::HashMap;
use std::fs;
use std::rc::Rc;

use anyhow::{bail, Context, Result};
use chrono::{Datelike, Months, NaiveDate};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::calendar::{Calendar, DayWord, Workdays};
use crate::def::{self, base_id, Document, Schedule, VARIABLES};
use crate::master::Scheduler;
use crate::project::{variables, Loaded, Run};
use crate::state::{self, Batch, JobRow};
use crate::when::{Slot, When};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Layout {
    pub positions: HashMap<String, [f64; 2]>,
}

/// The starts of one schedule and the newest run of each, worked out month by month as needed.
struct Dates<'a> {
    of: &'a Scheduler,
    s: &'a Schedule,
    cal: &'a Calendar,
    c: &'a Connection,
    /// The runs of the months that were looked at, by the first day of the month. A schedule
    /// that has run for years has thousands, and a page shows one month.
    batches: RefCell<HashMap<NaiveDate, Rc<Vec<Batch>>>>,
    /// The first thing that could not be read from the state file.
    failed: RefCell<Option<anyhow::Error>>,
    today: NaiveDate,
    now: i64,
    /// By the first day of the month; `None` when the holiday table does not have it.
    months: HashMap<NaiveDate, Option<Vec<Run>>>,
}

/// What needs a person comes first, then what moves, then what is over.
const DAY_ORDER: [&str; 8] = ["failed", "paused", "running", "queued", "hold", "next", "done", "skipped"];
/// How many months to look back or ahead for a schedule that seldom runs.
const MONTHS: usize = 14;

impl Dates<'_> {
    fn month(&mut self, d: NaiveDate) -> Option<&[Run]> {
        let first = d.with_day(1)?;
        let (of, s, cal) = (self.of, self.s, self.cal);
        let runs = self.months.entry(first).or_insert_with(|| {
            let last = first.checked_add_months(Months::new(1))?.pred_opt()?;
            of.project().runs_with(cal, s, first, last).ok()
        });
        runs.as_deref()
    }

    /// What the state file gave, or nothing, with the reason kept for [`Dates::read`].
    fn kept<T: Default>(&self, found: Result<T>) -> T {
        found.unwrap_or_else(|e| {
            self.failed.borrow_mut().get_or_insert(e);
            T::default()
        })
    }

    /// Whether everything could be read. A page built on half of the runs would show days as
    /// not run that did run.
    fn read(&self) -> Result<()> {
        self.failed.borrow_mut().take().map_or(Ok(()), Err)
    }

    /// The newest run of every start of the dates in the month of `d`, oldest first.
    fn runs_of(&self, d: NaiveDate) -> Rc<Vec<Batch>> {
        let Some(first) = d.with_day(1) else { return Rc::default() };
        if let Some(found) = self.batches.borrow().get(&first) {
            return found.clone();
        }
        let next = first.checked_add_months(Months::new(1)).unwrap_or(NaiveDate::MAX);
        let found = Rc::new(self.kept(state::latest_batches_between(self.c, &self.s.id, first, next)));
        self.batches.borrow_mut().insert(first, found.clone());
        found
    }

    fn batch(&self, d: NaiveDate, slot: &Slot) -> Option<Batch> {
        self.runs_of(d).iter().find(|b| b.biz_date == d && b.slot == *slot).cloned()
    }

    /// The runs in one of these states, whatever their date, oldest first.
    fn in_state(&self, states: &[&str]) -> Vec<Batch> {
        self.kept(state::latest_batches_in(self.c, &self.s.id, states))
    }

    /// The runs of a date: those the schedule plans, and others that were made before it changed.
    fn on(&mut self, d: NaiveDate) -> Vec<Run> {
        let mut out: Vec<Run> = self.month(d).unwrap_or_default().iter().filter(|r| r.date == d).cloned().collect();
        for b in self.runs_of(d).iter().filter(|b| b.biz_date == d) {
            if !out.iter().any(|r| r.slot == b.slot) {
                out.push(Run { date: d, at: b.created_at, slot: b.slot.clone(), label: b.slot.key(), moved_from: None, by_hand: false });
            }
        }
        out
    }

    fn step(&self, d: NaiveDate, back: bool) -> Option<NaiveDate> {
        if back { d.with_day(1)?.pred_opt() } else { d.with_day(1)?.checked_add_months(Months::new(1)) }
    }

    /// The nearest date with a start before `d`, `d` itself included when `with` is set.
    fn before(&mut self, d: NaiveDate, with: bool) -> Option<NaiveDate> {
        let mut at = d;
        for _ in 0..MONTHS {
            let found = self.month(at)?.iter().map(|r| r.date).filter(|x| *x < d || (with && *x == d)).max();
            if found.is_some() {
                return found;
            }
            at = self.step(at, true)?;
        }
        None
    }

    fn after(&mut self, d: NaiveDate) -> Option<NaiveDate> {
        let mut at = d;
        for _ in 0..MONTHS {
            let found = self.month(at)?.iter().map(|r| r.date).filter(|x| *x > d).min();
            if found.is_some() {
                return found;
            }
            at = self.step(at, false)?;
        }
        None
    }

    /// The status of the batch, or `next`, or `hold` while an earlier run is not done.
    fn status(&mut self, c: &Connection, d: NaiveDate, slot: &Slot) -> String {
        let batch = self.batch(d, slot).map(|b| b.status.clone());
        if let Some(st) = batch.as_ref().filter(|st| *st != "queued") {
            return st.clone();
        }
        let waits = || self.of.blocked_by(c, &self.s.at(slot)?, d).ok()?;
        let hold = self.s.needs_previous() && d <= self.today && waits().is_some();
        if hold { "hold" } else if batch.is_some() { "queued" } else { "next" }.into()
    }

    /// `off`, `unknown`, or the status of the run of that date that matters most.
    fn day(&mut self, c: &Connection, d: NaiveDate) -> String {
        let runs = self.on(d);
        if runs.is_empty() {
            return if self.month(d).is_some() { "off" } else { "unknown" }.into();
        }
        // A start by hand that nobody asked for says nothing about a day with other runs.
        let asked = |r: &&Run| !r.by_hand || runs.iter().all(|r| r.by_hand) || self.batch(d, &r.slot).is_some();
        let asked: Vec<Slot> = runs.iter().filter(asked).map(|r| r.slot.clone()).collect();
        let all: Vec<String> = asked.iter().map(|slot| self.status(c, d, slot)).collect();
        DAY_ORDER.iter().find(|x| all.iter().any(|a| a == *x)).unwrap_or(&"next").to_string()
    }

    /// The run a person most likely wants to look at.
    fn focus(&mut self) -> (NaiveDate, Slot) {
        for want in [&["running"][..], &["failed", "paused"], &["queued"]] {
            if let Some(b) = self.in_state(want).first() {
                return (b.biz_date, b.slot.clone());
            }
        }
        let last = self.before(self.today, true).unwrap_or(self.today);
        let runs = self.on(last);
        let seen = |r: &&Run| (!r.by_hand && r.at <= self.now) || self.batch(last, &r.slot).is_some();
        if let Some(r) = runs.iter().rev().find(seen) {
            return (last, r.slot.clone());
        }
        // Before today's start time, yesterday's result says more than an empty today.
        match self.kept(state::last_latest_batch(self.c, &self.s.id, false)) {
            Some(b) => (b.biz_date, b.slot),
            None => (last, runs.first().map(|r| r.slot.clone()).unwrap_or_default()),
        }
    }

    fn facts(&mut self) -> Value {
        let current = self.kept(state::last_latest_batch(self.c, &self.s.id, true)).map(|b| b.biz_date);
        if self.s.only_by_hand() {
            return json!({ "current": current });
        }
        // Walk forward from the first date ever run until something is missing.
        let (mut through, mut next) = (None, self.kept(state::first_date(self.c, &self.s.id)));
        while let Some(d) = next.filter(|d| *d <= self.today) {
            let runs = self.on(d);
            let over = |r: &Run| self.batch(d, &r.slot).is_some_and(|b| ["done", "skipped"].contains(&b.status.as_str()));
            if !runs.iter().filter(|r| !r.by_hand).all(over) {
                break;
            }
            through = Some(d);
            next = self.after(d);
        }
        let next = next.or_else(|| self.before(self.today, true)).or(self.s.first());
        json!({ "current": current, "through": through, "next": next })
    }
}

pub fn content_hash(raw: &str) -> String {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let mut h = DefaultHasher::new();
    raw.hash(&mut h);
    format!("{:016x}", h.finish())
}

impl Scheduler {
    fn dates<'a>(&'a self, c: &'a Connection, s: &'a Schedule, cal: &'a Calendar) -> Result<Dates<'a>> {
        let now = self.now();
        let (batches, failed) = Default::default();
        Ok(Dates { of: self, s, cal, c, batches, failed, today: self.project().today(s, now), now, months: HashMap::new() })
    }

    pub fn overview(&self) -> Result<Value> {
        let db = self.db();
        let mut out = Vec::new();
        for l in self.project().load_all() {
            out.push(match &l.parsed {
                Err(e) => json!({ "id": l.id, "name": l.id, "error": e, "status": "failed", "jobs": [], "days": [] }),
                Ok((s, _)) => self.tile(&db, s)?,
            });
        }
        Ok(json!({ "schedules": out, "machines": self.machines(&db)?, "env": self.project().settings.env, "now": self.now() }))
    }

    /// Every run of every schedule in a month, for the calendar of the overview.
    pub fn month(&self, month: Option<NaiveDate>) -> Result<Value> {
        let c = self.db();
        let now = self.now();
        let (mut runs, mut schedules, mut open, mut today) = (Vec::new(), Vec::new(), Vec::new(), None);
        let loaded = self.project().load_all();
        let parsed: Vec<&Schedule> = loaded.iter().filter_map(|l| Some(&l.parsed.as_ref().ok()?.0)).collect();
        let first = match month {
            Some(m) => m,
            None => parsed.iter().map(|s| self.project().today(s, now)).max().unwrap_or_else(|| self.project().today_here(now)),
        };
        let first = first.with_day(1).context("the date is out of range")?;
        let next = first.checked_add_months(Months::new(1)).context("the date is out of range")?;
        for l in &loaded {
            let s = match &l.parsed {
                Ok((s, _)) => s,
                Err(e) => {
                    schedules.push(json!({ "id": l.id, "name": l.id, "error": e }));
                    continue;
                }
            };
            let from = state::enabled_from(&c, &s.id)?;
            let mut about = json!({ "id": s.id, "name": s.name, "enabled": from, "timezone": self.project().zone(s).name() });
            let cal = match self.project().calendar(s) {
                Ok(cal) => cal,
                Err(e) => {
                    about["error"] = json!(format!("{e:#}"));
                    schedules.push(about);
                    continue;
                }
            };
            schedules.push(about);
            let mut dates = self.dates(&c, s, &cal)?;
            today = today.max(Some(dates.today));
            // Whatever the month: a run that has stopped waits for a person until it is dealt with.
            open.extend(dates.in_state(&["failed", "paused"]).iter().map(|b| json!({ "schedule": s.id, "date": b.biz_date, "slot": b.slot.key(), "status": b.status })));
            let mut usual: HashMap<String, Option<i64>> = HashMap::new();
            for d in first.iter_days().take_while(|d| *d < next) {
                for r in dates.on(d) {
                    let b = dates.batch(d, &r.slot);
                    // Nobody expects a run of a schedule that does not start by itself.
                    let status = match &b {
                        None if r.by_hand || from.is_none_or(|f| d < f) => "off".to_string(),
                        None if r.at > now => "next".to_string(),
                        _ => match dates.status(&c, d, &r.slot) {
                            st if st == "next" => "missed".to_string(),
                            st => st,
                        },
                    };
                    let doing = match &b {
                        Some(b) if ["running", "failed", "paused"].contains(&b.status.as_str()) => state::jobs(&c, b.id)?
                            .into_iter()
                            .filter(|j| ["run", "retry", "failed"].contains(&j.status.as_str()))
                            .map(|j| json!({ "job": j.job_id, "status": j.status, "class": j.class, "message": j.message }))
                            .collect(),
                        _ => Vec::new(),
                    };
                    if !usual.contains_key(&r.slot.when) {
                        usual.insert(r.slot.when.clone(), state::usual(&c, &s.id, &r.slot.when)?.0);
                    }
                    let b = b.as_ref();
                    runs.push(json!({
                        "schedule": s.id, "date": d, "slot": r.slot.key(), "label": r.label, "at": r.at, "status": status,
                        "started_at": b.and_then(|b| b.started_at), "ended_at": b.and_then(|b| b.ended_at),
                        "late": b.is_some_and(|b| b.late_at.is_some()), "usual": usual[&r.slot.when], "jobs": doing,
                    }));
                }
            }
            dates.read()?;
        }
        Ok(json!({
            "month": first, "today": today.unwrap_or_else(|| self.project().today_here(now)), "open": open, "now": now, "env": self.project().settings.env, "schedules": schedules, "runs": runs,
            "timezone": self.project().defaults.timezone,
        }))
    }

    fn tile(&self, c: &Connection, s: &Schedule) -> Result<Value> {
        let mut v = json!({
            "id": s.id, "name": s.name, "starts": starts_text(s), "calendar": self.project().calendar_id(s).value,
            "region": s.params.iter().find(|p| p.name == "region").map(|p| if p.list.is_empty() { p.value.clone() } else { p.list.join(", ") }),
            "enabled": state::enabled_from(c, &s.id)?, "issues": self.project().issues(s),
            "usual": state::usual(c, &s.id, "")?.0, "positions": self.layout(&s.id).positions,
        });
        let cal = match self.project().calendar(s) {
            Ok(c) => c,
            Err(e) => {
                v["error"] = json!(format!("{e:#}"));
                v["status"] = json!("failed");
                v["jobs"] = json!([]);
                v["days"] = json!([]);
                return Ok(v);
            }
        };
        let mut dates = self.dates(c, s, &cal)?;
        let (d, slot) = dates.focus();
        let b = dates.batch(d, &slot);
        let rows = b.as_ref().map(|b| state::jobs(c, b.id)).transpose()?.unwrap_or_default();
        let status = |id: &str| group_status(&of_job(&rows, id));
        let jobs: Vec<Value> = s
            .jobs
            .iter()
            .map(|j| {
                json!({ "id": j.id, "after": j.after, "api": j.call.is_some() || !j.command.is_empty(), "status": status(&j.id) })
            })
            .collect();
        let mut days = Vec::new();
        let mut at = dates.before(dates.today, true);
        while let Some(x) = at.filter(|_| days.len() < 12) {
            days.push(json!(dates.day(c, x)));
            at = dates.before(x, false);
        }
        days.reverse();
        if !slot.when.is_empty() {
            v["usual"] = json!(state::usual(c, &s.id, &slot.when)?.0);
        }
        let b = b.as_ref();
        v["label"] = json!(s.at(&slot).map(|x| x.slot_label));
        v["calendar_name"] = json!(cal.name);
        v["date"] = json!(d);
        v["status"] = json!(dates.status(c, d, &slot));
        v["waiting"] = json!(self.waiting_on(c, b)?);
        v["started_at"] = json!(b.and_then(|b| b.started_at));
        v["ended_at"] = json!(b.and_then(|b| b.ended_at));
        v["jobs"] = json!(jobs);
        v["days"] = json!(days);
        dates.read()?;
        Ok(v)
    }

    /// When nothing runs, the first condition that holds a batch back.
    fn waiting_on(&self, c: &Connection, b: Option<&Batch>) -> Result<Option<String>> {
        let Some(b) = b.filter(|b| b.status == "running") else { return Ok(None) };
        let jobs = state::jobs(c, b.id)?;
        if jobs.iter().any(|j| ["run", "retry"].contains(&j.status.as_str())) {
            return Ok(None);
        }
        let wait: Vec<&str> =
            jobs.iter().filter(|j| j.status == "wait" && j.ready_at.is_some()).map(|j| j.job_id.as_str()).collect();
        let all = state::conditions(c, b.id)?;
        Ok(all.into_iter().find(|k| k.met_at.is_none() && wait.contains(&k.job_id.as_str())).map(|k| k.detail))
    }

    /// Everything the page needs for one schedule: definition, one month, and one date's run.
    /// `at` is the key of one of the date's runs.
    pub fn detail(
        &self,
        id: &str,
        month: Option<NaiveDate>,
        date: Option<NaiveDate>,
        at: Option<&str>,
        run: Option<i64>,
    ) -> Result<Value> {
        let l = self.project().load(id)?;
        let (s, doc) = match &l.parsed {
            Ok(x) => x,
            Err(e) => return Ok(json!({ "id": id, "error": e, "raw": l.raw, "hash": content_hash(&l.raw) })),
        };
        let cals = self.project().calendars();
        let mut v = json!({
            "id": id, "schedule": s, "starts": starts_text(s), "sections": def::sections(s, doc), "raw": l.raw,
            "hash": content_hash(&l.raw), "issues": self.project().issues(s), "warnings": self.project().warnings(s), "positions": self.layout(id).positions,
            "timezone": self.project().zone(s).name(), "env": self.project().settings.env, "pipes": self.project().pipes(), "file_servers": self.project().file_servers(), "compares": self.project().comparisons(), "now": self.now(),
            "calendars": cals.iter().map(|(id, c)| json!({
                "id": id, "name": c.as_ref().map_or(id.as_str(), |c| &c.name), "error": c.as_ref().err() })).collect::<Vec<_>>(),
            "above": self.above(s),
            "schedules": self.project().load_all().iter().map(|l| json!({
                "id": l.id, "name": l.parsed.as_ref().map_or(l.id.as_str(), |x| &x.0.name) })).collect::<Vec<_>>(),
        });
        v["lists"] = json!({});
        v["params"] = json!(s.params);
        let cal = match self.project().calendar(s) {
            Ok(c) => c,
            Err(e) => {
                v["calendar_error"] = json!(format!("{e:#}"));
                return Ok(v);
            }
        };
        let c = self.db();
        let mut dates = self.dates(&c, s, &cal)?;
        let (focus, focus_slot) = dates.focus();
        let d = date.unwrap_or(focus);
        let on = dates.on(d);
        // Of several runs of a date: the one asked for, the one that matters most, or the last one due.
        let slot = at.and_then(|k| on.iter().find(|r| r.slot.key() == k)).map(|r| r.slot.clone());
        let slot = slot.unwrap_or_else(|| {
            let active = |r: &&Run| dates.batch(d, &r.slot).is_some_and(|b| ["running", "failed", "paused"].contains(&b.status.as_str()));
            let due = |r: &&Run| r.at <= self.now() || dates.batch(d, &r.slot).is_some();
            match on.iter().find(active).or(on.iter().rev().find(due)).or(on.first()) {
                _ if d == focus => focus_slot,
                Some(r) => r.slot.clone(),
                None => Slot::default(),
            }
        });
        // What this run sees: its own parameters and deadline.
        let one = s.at(&slot).unwrap_or(s.clone());
        // The list each job runs through, its own or the schedule's.
        let shared = self.project().share_lists(&one);
        let lists: HashMap<&str, _> = shared.jobs.iter().filter_map(|j| Some((j.id.as_str(), j.each()?))).collect();
        v["lists"] = json!(lists);
        v["params"] = json!(one.params);
        v["slot"] = json!(slot.key());
        v["slots"] = on.iter().map(|r| json!({
            "key": r.slot.key(), "label": r.label, "at": r.at, "moved_from": r.moved_from, "status": dates.status(&c, d, &r.slot),
        })).collect();
        v["upcoming"] = json!(self.project().upcoming(s, self.now(), 8).unwrap_or_default());
        v["deadline_at"] = json!(self.project().deadline_at(&one, d));
        v["start_at"] = json!((!one.only_by_hand()).then(|| self.project().start_at(&one, d)));
        v["by_hand"] = json!(s.only_by_hand());
        let first = month.unwrap_or(d).with_day(1).context("the date is out of range")?;
        let next = first.checked_add_months(Months::new(1)).context("the date is out of range")?;
        let days: Vec<Value> = first
            .iter_days()
            .take_while(|x| *x < next)
            .map(|x| {
                let runs = dates.on(x);
                let took = |r: &Run| dates.batch(x, &r.slot).and_then(|b| Some(b.ended_at? - b.started_at?));
                let took = runs.iter().filter_map(took).reduce(|a, b| a + b);
                json!({ "date": x, "status": dates.day(&c, x), "took": took, "count": runs.len() })
            })
            .collect();
        v["calendar_name"] = json!(cal.name);
        v["month"] = json!(first);
        v["today"] = json!(dates.today);
        v["days"] = json!(days);
        v["date"] = json!(d);
        v["date_status"] = json!(if on.is_empty() { dates.day(&c, d) } else { dates.status(&c, d, &slot) });
        v["blocked_by"] = json!(self.blocked_by(&c, &one, d).ok().flatten().map(|x| x.0));
        v["enabled"] = json!(state::enabled_from(&c, id)?);
        v["facts"] = dates.facts();
        dates.read()?;
        let usual = state::usual(&c, id, &slot.when)?;
        v["usual"] = json!({ "batch": usual.0, "jobs": usual.1.into_iter().collect::<HashMap<_, _>>() });
        v["variables"] = json!(VARIABLES
            .iter()
            .map(|n| (n.to_string(), variables(&format!("${{schedule.{n}}}"), d, &one.start_time().format("%H%M").to_string(), &cal).unwrap_or_default()))
            .collect::<HashMap<_, _>>());
        // What a pipeline or a parameter says about a date, such as `last_month_end_business`.
        let workdays = Workdays::with(cal.clone(), d);
        let given = one.params.iter().chain(one.jobs.iter().flat_map(|j| &j.params)).map(|p| p.value.clone());
        let usual = one.jobs.iter().filter_map(|j| self.project().pipe(j.pipeline.as_ref()?).ok()).flat_map(|p| p.params).filter(|p| p.date).filter_map(|p| p.default);
        v["day_words"] = json!(given.chain(usual).filter_map(|t| Some((workdays.day(DayWord::parse(&t)?).ok()?.to_string(), t))).map(|(d, t)| (t, d)).collect::<HashMap<_, _>>());
        // Counted from 1 for each start, although the file counts all runs of a date together.
        let runs: Vec<Batch> = state::batches_on(&c, id, d)?.into_iter().filter(|b| b.slot == slot).collect();
        let runs: Vec<(i64, i64)> = runs.iter().zip(1..).map(|(b, n)| (b.id, n)).collect();
        v["runs"] = json!(runs.iter().map(|r| json!({ "id": r.0, "run_no": r.1 })).collect::<Vec<_>>());
        let chosen = run.and_then(|n| runs.iter().find(|r| r.1 == n)).or(runs.last());
        if let Some((batch, n)) = chosen {
            v["batch"] = self.batch(&c, &state::batch_by_id(&c, *batch)?)?;
            v["batch"]["batch"]["run_no"] = json!(n);
        }
        Ok(v)
    }

    /// The files that a finished job wrote, as its audit file tells.
    pub fn outputs(&self, batch: i64, job: &str) -> Result<Vec<Value>> {
        let Some(audit) = state::job_by_id(&self.db(), batch, job)?.context("this run does not have the job")?.audit else { return Ok(Vec::new()) };
        // Somebody may have cleared the folder since.
        let Ok(text) = fs::read_to_string(self.project().root.join(audit)) else { return Ok(Vec::new()) };
        let v: Value = serde_json::from_str(&text)?;
        let all = v["payload"]["artifacts"].as_array().cloned().unwrap_or_default();
        Ok(all.iter().map(|a| json!({ "node": a["stage_id"], "path": a["target_path"], "rows": a["rows"] })).collect())
    }

    pub fn batch(&self, c: &Connection, b: &Batch) -> Result<Value> {
        let names: HashMap<String, String> = def::parse(&b.def_md)
            .map(|(s, _)| s.for_run(&b.manual).jobs.into_iter().chain(s.jobs).map(|j| (j.id, j.name)).collect())
            .unwrap_or_default();
        let rows = state::jobs(c, b.id)?;
        let mut jobs = rows.iter().map(|r| json!(r)).collect::<Vec<Value>>();
        // The diagram has one node for a list, so it also gets one row that sums up its values.
        let mut lists: Vec<&str> = rows.iter().map(|r| r.job_id.as_str()).filter(|i| i.contains(':')).map(base_id).collect();
        lists.dedup();
        for id in lists {
            jobs.push(group_row(id, &of_job(&rows, id)));
        }
        Ok(json!({
            "batch": b, "names": names, "jobs": jobs,
            "conditions": state::conditions(c, b.id)?, "events": state::events(c, b.id)?,
            "usual_nodes": state::usual_nodes(c, b)?,
        }))
    }

    // ---- editing ----

    pub fn layout(&self, id: &str) -> Layout {
        let Ok(p) = self.project().schedule_path(id) else { return Layout::default() };
        fs::read_to_string(p.with_extension("layout.json")).ok().and_then(|r| serde_json::from_str(&r).ok()).unwrap_or_default()
    }

    pub fn save_layout(&self, id: &str, l: &Layout) -> Result<()> {
        let p = self.project().schedule_path(id)?.with_extension("layout.json");
        let sorted: std::collections::BTreeMap<_, _> = l.positions.iter().collect();
        write(&p, &(serde_json::to_string_pretty(&json!({ "positions": sorted }))? + "\n"))
    }

    fn unchanged(&self, id: &str, hash: &str) -> Result<Loaded> {
        let l = self.project().load(id)?;
        if content_hash(&l.raw) != hash {
            bail!("The file has just been changed elsewhere and is read again; make your change once more");
        }
        Ok(l)
    }

    /// Save an edit made on the diagram.
    pub fn save_model(&self, s: &Schedule, hash: &str) -> Result<()> {
        let l = self.unchanged(&s.id, hash)?;
        let old = l.parsed.map(|x| x.1).unwrap_or_default();
        self.save(&s.id, &def::render(s, &old))
    }

    /// What holds when the schedule leaves a setting out, and what then holds for a job.
    fn above(&self, s: &Schedule) -> Value {
        let (p, none) = (&self.project(), Schedule::default());
        json!({
            "calendar": p.calendar_id(&none), "alert": p.alert(&none), "retry": p.retry(&none, None), "timeout": p.timeout(&none, None),
            "job": { "retry": p.retry(s, None), "timeout": p.timeout(s, None) }, "alert_now": p.alert(s).value,
        })
    }

    /// Save an edit to one section of the text, or to `all` of it.
    pub fn save_text(&self, id: &str, hash: &str, section: &str, text: &str) -> Result<()> {
        let l = self.unchanged(id, hash)?;
        let raw = if section == "all" {
            text.to_string()
        } else {
            let (s, doc): (Schedule, Document) = l.parsed.map_err(|e| anyhow::anyhow!(e))?;
            let mut all = def::sections(&s, &doc);
            all.iter_mut().find(|x| x.key == section).with_context(|| format!("the part “{section}” was not found"))?.text = text.into();
            all.iter().map(|x| x.text.as_str()).collect::<Vec<_>>().join("\n\n")
        };
        let (s, doc) = def::parse(&raw)?;
        if s.id != id {
            bail!("schedule settings: the id cannot be changed here");
        }
        self.save(id, &def::render(&s, &doc))
    }

    /// Nothing reaches the disk that cannot be read back.
    fn save(&self, id: &str, raw: &str) -> Result<()> {
        def::parse(raw)?;
        write(&self.project().schedule_path(id)?, raw)
    }

    pub fn create(&self, id: &str, name: &str) -> Result<()> {
        let pipe = self.project().pipes().into_iter().next().map_or("example.pipe.md".into(), |p| p.file);
        let job = def::Job { id: "job_1".into(), name: "First job".into(), pipeline: Some(pipe), ..Default::default() };
        self.create_with(id, name, "22:00", job)
    }

    /// A schedule that compares old and new every day. Nobody has turned it on yet.
    pub fn create_comparison(&self, id: &str, name: &str, start: &str, comparison: &str, waits: Vec<def::Condition>) -> Result<()> {
        let job = def::Job { id: "compare".into(), name: "Compare old and new".into(), compare: Some(comparison.into()), conditions: waits, ..Default::default() };
        self.create_with(id, name, start, job)
    }

    fn create_with(&self, id: &str, name: &str, start: &str, job: def::Job) -> Result<()> {
        let p = self.project().schedule_path(id)?;
        if p.exists() {
            bail!("there is already a schedule “{id}”");
        }
        let calendars = self.project().calendars();
        // Left out when the project or the convention has one.
        let calendar = match self.project().calendar_id(&Schedule::default()) {
            c if calendars.contains_key(&c.value) => String::new(),
            c => match calendars.keys().next() {
                Some(first) => first.clone(),
                // A project without any gets the one that the convention names: every day.
                None if c.value == ir::defaults::CALENDAR => {
                    let daily = self.project().root.join("calendars").join(format!("{}.toml", c.value));
                    fs::create_dir_all(daily.parent().context("no folder")?)?;
                    write(&daily, "name = \"Every day\"\nevery_day = true\n")?;
                    String::new()
                }
                None => bail!("the calendar calendars/{}.toml was not found ({})", c.value, c.from),
            },
        };
        let s = Schedule {
            id: id.into(),
            name: if name.trim().is_empty() { id.into() } else { name.trim().into() },
            calendar,
            start: vec![start.into()],
            previous: "independent".into(),
            run_on: "local".into(),
            when_off: "ask".into(),
            jobs: vec![def::Job { wait: "no".into(), ..job }],
            ..Default::default()
        };
        def::check(&s)?;
        fs::create_dir_all(p.parent().context("no folder")?)?;
        write(&p, &def::render(&s, &Document::default()))
    }
}

/// Every kind of start in words.
fn starts_text(s: &Schedule) -> Vec<String> {
    let name = |w: &When| if w.name.is_empty() { w.id.clone() } else { w.name.clone() };
    s.starts().iter().map(|w| if w.id.is_empty() { w.describe() } else { format!("{}: {}", name(w), w.describe()) }).collect()
}

fn of_job<'a>(rows: &'a [JobRow], id: &str) -> Vec<&'a JobRow> {
    rows.iter().filter(|r| r.job_id == id || base_id(&r.job_id) == id).collect()
}

/// What moves comes first, then what needs a person.
fn group_status(rows: &[&JobRow]) -> &'static str {
    let any = |st: &str| rows.iter().any(|r| r.status == st);
    ["run", "retry", "failed", "wait", "done", "skipped"].into_iter().find(|st| any(st)).unwrap_or("")
}

fn group_row(id: &str, rows: &[&JobRow]) -> Value {
    let count = |st: &str| rows.iter().filter(|r| r.status == st).count();
    let status = group_status(rows);
    let over = ["done", "failed", "skipped"].contains(&status);
    let first = rows.iter().find(|r| r.status == status);
    json!({
        "job_id": id, "status": status, "phase": "", "params": [],
        "items": rows.iter().map(|r| &r.job_id).collect::<Vec<_>>(), "done": count("done") + count("skipped"), "failed": count("failed"),
        "attempt": rows.iter().map(|r| r.attempt).max(),
        "retry_at": rows.iter().filter_map(|r| r.retry_at).min(),
        "started_at": rows.iter().filter_map(|r| r.started_at).min(),
        "ended_at": rows.iter().filter_map(|r| r.ended_at).max().filter(|_| over),
        "class": first.and_then(|r| r.class.as_ref()), "message": first.and_then(|r| r.message.as_ref()),
        "rows": rows.iter().filter_map(|r| r.rows).reduce(|a, b| a + b),
        "released": first.and_then(|r| r.released.as_ref()),
    })
}

fn write(path: &std::path::Path, text: &str) -> Result<()> {
    let tmp = path.with_extension("tmp");
    fs::write(&tmp, text)?;
    fs::rename(&tmp, path)?;
    Ok(())
}
