//! When a schedule starts: on which dates, moved which way when that is a holiday, at what times.

use std::collections::BTreeMap;

use anyhow::{bail, Context, Result};
use chrono::{Datelike, Days, Months, NaiveDate, NaiveTime, Weekday};
use serde::{Deserialize, Serialize};

use crate::calendar::Calendar;
use crate::def::{parse_span, parse_time, Param};

/// One kind of start. A schedule without `when` sections has exactly one, without an id.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct When {
    pub id: String,
    pub name: String,
    pub note: String,
    /// `20`, `mon, fri`, `month_end - 1`; empty for every business day.
    pub days: String,
    /// `before`, `after` or `skip`.
    pub holiday: String,
    /// `22:00`, or `09:00-17:00/30m`.
    pub start: Vec<String>,
    pub deadline: Option<String>,
    pub params: Vec<Param>,
}

/// One of the runs that a date can have.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Slot {
    pub when: String,
    /// `1030`; empty when there is only one time.
    pub time: String,
}

impl Slot {
    /// What a person types to choose this run: `1030`, `month_end` or `intraday_1030`.
    pub fn key(&self) -> String {
        [self.when.as_str(), self.time.as_str()].into_iter().filter(|x| !x.is_empty()).collect::<Vec<_>>().join("_")
    }
}

/// `start` of a schedule that a person or another system starts.
pub const MANUAL: &str = "manual";

impl When {
    /// It never starts by itself.
    pub fn by_hand(&self) -> bool {
        self.start.iter().any(|s| s.trim() == MANUAL)
    }

    pub fn check(&self) -> Result<()> {
        parse_days(&self.days)?;
        if !self.by_hand() {
            times(&self.start)?;
        } else if self.start.len() > 1 {
            bail!("“manual” in start stands alone; for fixed times as well, write several starts, each with its own when block");
        } else if self.deadline.is_some() {
            bail!("a start by hand has no time of its own, so it cannot have a deadline");
        }
        if let Some(d) = &self.deadline {
            if parse_time(d).is_none() && parse_span(d).is_none() {
                bail!("write deadline as a time \"06:30\", or as how long after the start, e.g. \"2h\"");
            }
        }
        if !["", "before", "after", "skip"].contains(&self.holiday.as_str()) {
            bail!("holiday can only be before, after or skip");
        }
        Ok(())
    }

    /// The runs of one date, earliest first.
    pub fn slots(&self) -> Vec<(Slot, NaiveTime)> {
        let all = if self.by_hand() { vec![NaiveTime::MIN] } else { times(&self.start).unwrap_or_default() };
        let many = all.len() > 1;
        let slot = |t: &NaiveTime| Slot {
            when: self.id.clone(),
            time: if many { t.format("%H%M").to_string() } else { String::new() },
        };
        all.iter().map(|t| (slot(t), *t)).collect()
    }

    pub fn label(&self, slot: &Slot) -> String {
        let time = slot.time.split_at_checked(2).map_or(String::new(), |(h, m)| format!("{h}:{m}"));
        let name = if self.name.is_empty() { &self.id } else { &self.name };
        [name.as_str(), time.as_str()].into_iter().filter(|x| !x.is_empty()).collect::<Vec<_>>().join(" ")
    }

    /// In words, for the text of the schedule.
    pub fn describe(&self) -> String {
        // Whole phrases, so that the pages can translate them.
        let shift = |s: &Shift, place: &str| match s {
            Shift::Open(0) => place.to_string(),
            Shift::Open(-1) => format!("1 business day before the {place}"),
            Shift::Open(1) => format!("1 business day after the {place}"),
            Shift::Open(k) if *k < 0 => format!("{} business days before the {place}", -k),
            Shift::Open(k) => format!("{k} business days after the {place}"),
            Shift::Calendar(-1) => format!("1 calendar day before the {place}"),
            Shift::Calendar(1) => format!("1 calendar day after the {place}"),
            Shift::Calendar(k) if *k < 0 => format!("{} calendar days before the {place}", -k),
            Shift::Calendar(k) => format!("{k} calendar days after the {place}"),
        };
        let day = |r: &Rule| match r {
            Rule::Week(w) => {
                let i = w.num_days_from_sunday() as usize;
                ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"][i].to_string()
            }
            Rule::Day(d) => format!("day {d} of each month"),
            Rule::Month(end, s) => shift(s, if *end { "month end" } else { "month start" }),
        };
        let rules = parse_days(&self.days).unwrap_or_default();
        let dates = if rules.is_empty() { "every business day".into() } else { rules.iter().map(day).collect::<Vec<_>>().join(", ") };
        if self.by_hand() {
            return match (rules.is_empty(), self.holiday.as_str()) {
                (true, _) => format!("{dates}, only when somebody starts it"),
                (_, "after") => format!("{dates}, only when somebody starts it, moved later on a holiday"),
                (_, "skip") => format!("{dates}, only when somebody starts it, not run on a holiday"),
                _ => format!("{dates}, only when somebody starts it, moved earlier on a holiday"),
            };
        }
        let start = self.start.join(", ");
        match (rules.is_empty(), self.holiday.as_str()) {
            (true, _) => format!("{dates} at {start}"),
            (_, "after") => format!("{dates} at {start}, moved later on a holiday"),
            (_, "skip") => format!("{dates} at {start}, not run on a holiday"),
            _ => format!("{dates} at {start}, moved earlier on a holiday"),
        }
    }
}

/// Steps from a day: business days, or days on the calendar.
#[derive(Debug, Clone, PartialEq)]
enum Shift {
    Open(i64),
    Calendar(i64),
}

#[derive(Debug, Clone, PartialEq)]
enum Rule {
    Week(Weekday),
    /// A month that is too short uses its last day.
    Day(u32),
    /// The last day of the month when `true`, otherwise the first.
    Month(bool, Shift),
}

fn parse_days(text: &str) -> Result<Vec<Rule>> {
    let how = || {
        format!("cannot read days “{text}”. It can be \"20\", \"10, 20\", \"mon, fri\", \"month_end\", \"month_end - 1\" (business days) or \"month_end - 1d\" (calendar days)")
    };
    let mut out = Vec::new();
    for part in text.split(',').map(str::trim) {
        if part.is_empty() && text.trim().is_empty() {
            break;
        }
        let compact: String = part.split_whitespace().collect::<String>().to_ascii_lowercase();
        let month = [("month_end", true), ("month_start", false)].into_iter().find_map(|(w, e)| Some((compact.strip_prefix(w)?, e)));
        out.push(if let Some((rest, end)) = month {
            let shift = match rest {
                "" => Shift::Open(0),
                _ if !rest.starts_with(['+', '-']) => bail!(how()),
                _ => match rest.strip_suffix('d') {
                    Some(n) => Shift::Calendar(n.parse().ok().filter(|n: &i64| n.abs() <= 31).with_context(how)?),
                    None => Shift::Open(rest.parse().ok().filter(|n: &i64| n.abs() <= 31).with_context(how)?),
                },
            };
            Rule::Month(end, shift)
        } else if let Some(d) = compact.parse::<u32>().ok().filter(|d| (1..=31).contains(d)) {
            Rule::Day(d)
        } else if let Some(w) = compact.parse::<Weekday>().ok().filter(|_| compact.len() == 3) {
            Rule::Week(w)
        } else {
            bail!(how());
        });
    }
    Ok(out)
}

/// The times of a day, sorted. `09:00-17:00/30m` includes both ends.
fn times(start: &[String]) -> Result<Vec<NaiveTime>> {
    let mut out = Vec::new();
    for s in start {
        let how = || format!("write start “{s}” as \"22:00\" or \"09:00-17:00/30m\"");
        let compact: String = s.split_whitespace().collect();
        let Some((range, step)) = compact.split_once('/') else {
            out.push(parse_time(&compact).with_context(how)?);
            continue;
        };
        let (from, to) = range.split_once('-').with_context(how)?;
        let (from, to) = (parse_time(from).with_context(how)?, parse_time(to).with_context(how)?);
        let step = parse_span(step).filter(|s| s % 60 == 0).with_context(how)?;
        if from >= to {
            bail!(how());
        }
        let mut at = from;
        while at <= to {
            out.push(at);
            let (next, wrapped) = at.overflowing_add_signed(chrono::Duration::seconds(step));
            if wrapped != 0 {
                break;
            }
            at = next;
        }
    }
    out.sort();
    out.dedup();
    if out.is_empty() {
        bail!("start is missing, e.g. start = \"22:00\"");
    }
    if out.len() > 288 {
        bail!("start can be at most 288 times a day");
    }
    Ok(out)
}

/// The dates of one kind of start. Has the same questions as a [`Calendar`], so that a schedule
/// that runs once a month simply has more days off.
pub struct Rhythm<'a> {
    pub cal: &'a Calendar,
    rules: Vec<Rule>,
    holiday: String,
}

impl<'a> Rhythm<'a> {
    pub fn new(cal: &'a Calendar, w: &When) -> Self {
        Self { cal, rules: parse_days(&w.days).unwrap_or_default(), holiday: w.holiday.clone() }
    }

    /// Dates in `from..=to`, each with the day it stands for when a holiday moved it.
    pub fn dates(&self, from: NaiveDate, to: NaiveDate) -> Result<BTreeMap<NaiveDate, NaiveDate>> {
        if self.rules.is_empty() {
            return Ok(self.cal.open_days(from, to)?.into_iter().map(|d| (d, d)).collect());
        }
        let mut out = BTreeMap::new();
        // A day outside the range matters only as far as it could still be moved into it.
        let near = |d: NaiveDate, steps: i64| {
            let far = Days::new(5 + 2 * steps.unsigned_abs());
            let back = steps < 0 || (steps == 0 && !["after", "skip"].contains(&self.holiday.as_str()));
            let on = steps > 0 || (steps == 0 && self.holiday == "after");
            (from..=to).contains(&d) || (d > to && back && d <= to + far) || (d < from && on && d + far >= from)
        };
        let first = from.with_day(1).and_then(|d| d.checked_sub_months(Months::new(2))).context("the date is out of range")?;
        let mut month = first;
        while month <= to + Days::new(62) {
            let next = month.checked_add_months(Months::new(1)).context("the date is out of range")?;
            let last = next.pred_opt().context("the date is out of range")?;
            for r in &self.rules {
                let nominal: Vec<(NaiveDate, i64)> = match r {
                    Rule::Week(w) => month.iter_days().take_while(|d| *d < next).filter(|d| d.weekday() == *w).map(|d| (d, 0)).collect(),
                    Rule::Day(n) => vec![(month.with_day(*n).unwrap_or(last), 0)],
                    Rule::Month(end, s) => {
                        let base = if *end { last } else { month };
                        match s {
                            Shift::Open(n) => vec![(base, *n)],
                            Shift::Calendar(n) => vec![(base + chrono::Duration::days(*n), 0)],
                        }
                    }
                };
                for (day, steps) in nominal {
                    match self.settle(day, steps) {
                        Ok(Some(d)) if d >= from && d <= to => {
                            out.entry(d).or_insert(if steps == 0 { day } else { d });
                        }
                        Ok(_) => {}
                        Err(e) if near(day, steps) => return Err(e),
                        // A year without a holiday table that is of no concern here.
                        Err(_) => {}
                    }
                }
            }
            month = next;
        }
        Ok(out)
    }

    fn settle(&self, day: NaiveDate, steps: i64) -> Result<Option<NaiveDate>> {
        let mut d = if self.cal.is_open(day)? {
            day
        } else {
            match self.holiday.as_str() {
                "skip" => return Ok(None),
                "after" => self.cal.next(day)?,
                _ => self.cal.prev(day)?,
            }
        };
        for _ in 0..steps.abs() {
            d = if steps < 0 { self.cal.prev(d)? } else { self.cal.next(d)? };
        }
        Ok(Some(d))
    }

    pub fn is_open(&self, d: NaiveDate) -> Result<bool> {
        if self.rules.is_empty() {
            return self.cal.is_open(d);
        }
        Ok(self.dates(d, d)?.contains_key(&d))
    }

    pub fn prev(&self, d: NaiveDate) -> Result<NaiveDate> {
        if self.rules.is_empty() {
            return self.cal.prev(d);
        }
        let mut to = d.pred_opt().context("the date is out of range")?;
        for _ in 0..14 {
            let from = to - Days::new(31);
            if let Some((x, _)) = self.dates(from, to)?.pop_last() {
                return Ok(x);
            }
            to = from.pred_opt().context("the date is out of range")?;
        }
        bail!("there is no start date in the year before {d}")
    }

    pub fn next(&self, d: NaiveDate) -> Result<NaiveDate> {
        if self.rules.is_empty() {
            return self.cal.next(d);
        }
        let mut from = d.succ_opt().context("the date is out of range")?;
        for _ in 0..14 {
            let to = from + Days::new(31);
            if let Some((x, _)) = self.dates(from, to)?.pop_first() {
                return Ok(x);
            }
            from = to.succ_opt().context("the date is out of range")?;
        }
        bail!("there is no start date in the year after {d}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(s: &str) -> NaiveDate {
        s.parse().unwrap()
    }

    fn when(days: &str, holiday: &str) -> When {
        When { days: days.into(), holiday: holiday.into(), start: vec!["22:00".into()], ..Default::default() }
    }

    #[test]
    fn days_move_with_the_holidays() {
        let cal = Calendar::parse("hkg", include_str!("../../../../demo/calendars/hkg.toml")).unwrap();
        let run = |days: &str, holiday: &str, from: &str, to: &str| -> Vec<String> {
            let w = when(days, holiday);
            w.check().unwrap();
            Rhythm::new(&cal, &w).dates(d(from), d(to)).unwrap().keys().map(|x| x.format("%m-%d").to_string()).collect()
        };
        // 2026-09-20 is a Sunday, 2026-12-20 too.
        assert_eq!(run("20", "before", "2026-09-01", "2026-12-31"), ["09-18", "10-20", "11-20", "12-18"]);
        assert_eq!(run("20", "after", "2026-09-01", "2026-12-31"), ["09-21", "10-20", "11-20", "12-21"]);
        assert_eq!(run("20", "skip", "2026-09-01", "2026-12-31"), ["10-20", "11-20"]);
        // The last day of October is a Saturday.
        assert_eq!(run("month_end", "", "2026-10-01", "2026-11-30"), ["10-30", "11-30"]);
        assert_eq!(run("month_end", "after", "2026-10-01", "2026-11-30"), ["11-02", "11-30"]);
        assert_eq!(run("month_end - 1", "", "2026-10-01", "2026-12-31"), ["10-29", "11-27", "12-30"]);
        assert_eq!(run("month_end-1d", "", "2026-10-01", "2026-12-31"), ["10-30", "11-27", "12-30"]);
        assert_eq!(run("month_end + 2", "", "2026-10-01", "2026-12-31"), ["10-05", "11-03", "12-02"]);
        assert_eq!(run("month_start + 1", "after", "2026-10-01", "2026-11-30"), ["10-05", "11-03"]);
        assert_eq!(run("31", "", "2027-02-01", "2027-03-31"), ["02-26", "03-31"]);
        assert_eq!(run("fri", "after", "2026-12-18", "2026-12-31"), ["12-18", "12-28"]);
        assert_eq!(run("10, month_end", "", "2026-12-01", "2026-12-31"), ["12-10", "12-31"]);
        assert_eq!(run("", "", "2026-12-23", "2026-12-28"), ["12-23", "12-24", "12-28"]);
        let w = when("month_end", "");
        let r = Rhythm::new(&cal, &w);
        assert_eq!((r.prev(d("2026-10-30")).unwrap(), r.next(d("2026-10-30")).unwrap()), (d("2026-09-30"), d("2026-11-30")));
        assert!(r.is_open(d("2026-10-30")).unwrap() && !r.is_open(d("2026-10-31")).unwrap());
        // A missing year is said, not skipped over.
        assert!(r.dates(d("2028-01-01"), d("2028-01-31")).unwrap_err().to_string().contains("does not have 20"));
    }

    #[test]
    fn times_and_words() {
        let mut w = when("month_end - 1, mon", "after");
        w.start = vec!["14:00".into(), "09:00 - 10:00 / 30m".into()];
        let keys: Vec<String> = w.slots().iter().map(|x| x.0.key()).collect();
        assert_eq!(keys, ["0900", "0930", "1000", "1400"]);
        (w.id, w.name) = ("eom".into(), "month end".into());
        assert_eq!((w.slots()[1].0.key().as_str(), w.label(&w.slots()[1].0).as_str()), ("eom_0930", "month end 09:30"));
        assert!(w.describe().starts_with("1 business day before the month end, Mon ") && w.describe().ends_with("moved later on a holiday"), "{}", w.describe());
        for bad in ["32", "month_end - x", "month_end 1", "monday", "20,", "0"] {
            assert!(when(bad, "").check().is_err(), "{bad}");
        }
        w.start = vec![MANUAL.into()];
        assert_eq!((w.slots().len(), w.slots()[0].0.key().as_str()), (1, "eom"));
        w.check().unwrap();
        w.start.push("22:00".into());
        assert!(w.check().unwrap_err().to_string().contains("stands alone"));
        for bad in ["25:00", "10:00-09:00/30m", "09:00-10:00/30s", "09:00-10:00"] {
            assert!(When { start: vec![bad.into()], ..Default::default() }.check().is_err(), "{bad}");
        }
        assert!(When { deadline: Some("soon".into()), ..when("", "") }.check().is_err());
    }
}
