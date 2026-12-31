//! Holiday tables: `calendars/<id>.toml`.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use anyhow::{bail, Context, Result};
use chrono::{Datelike, NaiveDate, Weekday};

#[derive(Debug, Clone)]
pub struct Calendar {
    pub id: String,
    pub name: String,
    days: Days,
}

#[derive(Debug, Clone)]
enum Days {
    Every,
    /// Monday to Friday, for a project without a calendar.
    Weekdays,
    /// A year that is not listed is an error, never "no holidays".
    But { rest: Vec<Weekday>, holidays: BTreeMap<i32, BTreeSet<NaiveDate>> },
}

impl Calendar {
    pub fn parse(id: &str, raw: &str) -> Result<Self> {
        let at = format!("calendars/{id}.toml");
        let doc: toml_edit::DocumentMut = raw.parse().with_context(|| at.clone())?;
        for (k, _) in doc.iter() {
            if !["name", "every_day", "rest", "holidays"].contains(&k) {
                bail!("{at}: unknown setting “{k}”");
            }
        }
        let mut rest = Vec::new();
        if let Some(v) = doc.get("rest") {
            for d in v.as_array().with_context(|| format!("{at}: write rest as [\"sat\", \"sun\"]"))? {
                let d = d.as_str().unwrap_or_default();
                rest.push(d.parse::<Weekday>().ok().with_context(|| format!("{at}: unknown weekday “{d}”"))?);
            }
        }
        let every_day = doc.get("every_day").and_then(|v| v.as_bool()).unwrap_or(false);
        let mut holidays = BTreeMap::new();
        if let Some(t) = doc.get("holidays") {
            let t = t.as_table_like().with_context(|| format!("{at}: write [holidays] year by year, e.g. 2026 = [\"2026-01-01\"]"))?;
            for (year, dates) in t.iter() {
                let y: i32 = year.parse().ok().with_context(|| format!("{at}: unknown year “{year}”"))?;
                let mut set = BTreeSet::new();
                for d in dates.as_array().with_context(|| format!("{at}: {y} must be a list of dates"))? {
                    let d = d.as_str().unwrap_or_default();
                    let day: NaiveDate = d.parse().ok().with_context(|| format!("{at}: cannot read the date “{d}”; write \"{y}-01-01\""))?;
                    if day.year() != y {
                        bail!("{at}: {day} is not in {y}");
                    }
                    set.insert(day);
                }
                holidays.insert(y, set);
            }
        }
        if !every_day && holidays.is_empty() {
            bail!("{at}: needs [holidays], or every_day = true");
        }
        if every_day && !(rest.is_empty() && holidays.is_empty()) {
            bail!("{at}: every_day = true cannot go with rest days");
        }
        let name = doc.get("name").and_then(|v| v.as_str()).unwrap_or(id).to_string();
        let days = if every_day { Days::Every } else { Days::But { rest, holidays } };
        Ok(Self { id: id.to_string(), name, days })
    }

    pub fn is_open(&self, d: NaiveDate) -> Result<bool> {
        let (rest, holidays) = match &self.days {
            Days::Every => return Ok(true),
            Days::Weekdays => return Ok(!matches!(d.weekday(), Weekday::Sat | Weekday::Sun)),
            Days::But { rest, holidays } => (rest, holidays),
        };
        let Some(year) = holidays.get(&d.year()) else {
            bail!("The calendar “{}” does not have {}; add it in calendars/{}.toml", self.name, d.year(), self.id);
        };
        Ok(!rest.contains(&d.weekday()) && !year.contains(&d))
    }

    /// The last open day before `d`.
    pub fn prev(&self, d: NaiveDate) -> Result<NaiveDate> {
        self.search(d.pred_opt(), |x| x.pred_opt())
    }

    /// `d` itself when open, otherwise the last open day before it.
    pub fn on_or_before(&self, d: NaiveDate) -> Result<NaiveDate> {
        self.search(Some(d), |x| x.pred_opt())
    }

    /// The first open day after `d`.
    pub fn next(&self, d: NaiveDate) -> Result<NaiveDate> {
        self.search(d.succ_opt(), |x| x.succ_opt())
    }

    fn search(&self, from: Option<NaiveDate>, step: impl Fn(NaiveDate) -> Option<NaiveDate>) -> Result<NaiveDate> {
        let mut at = from;
        for _ in 0..366 {
            let Some(d) = at else { break };
            if self.is_open(d)? {
                return Ok(d);
            }
            at = step(d);
        }
        bail!("The calendar “{}” has no business day", self.name)
    }

    /// Open days in `from..=to`, oldest first.
    pub fn open_days(&self, from: NaiveDate, to: NaiveDate) -> Result<Vec<NaiveDate>> {
        let mut out = Vec::new();
        for d in from.iter_days().take_while(|d| *d <= to) {
            if self.is_open(d)? {
                out.push(d);
            }
        }
        Ok(out)
    }
}

/// A date that is worked out from the business date: a [`Base`], with steps such as `- 1` (business
/// days) or `- 1d` (days on the calendar) after it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DayWord {
    base: Base,
    steps: i32,
    /// The steps are days on the calendar.
    any_day: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Base {
    /// The business day before.
    Previous,
    /// The last business day of the month before.
    MonthEndBusiness,
    /// The last day of the month before, open or not.
    MonthEndCalendar,
}

impl DayWord {
    pub const EXAMPLES: &str = "\"previous\", \"last_month_end_business\" or \"last_month_end_calendar\", also with \"- 1\" (business day) or \"- 1d\" (calendar day) after it";
    const BASES: [(&str, Base); 3] = [
        ("previous", Base::Previous),
        ("last_month_end_business", Base::MonthEndBusiness),
        ("last_month_end_calendar", Base::MonthEndCalendar),
    ];

    /// `None` for any other text.
    pub fn parse(text: &str) -> Option<Self> {
        let t: String = text.split_whitespace().collect();
        let (rest, base) = Self::BASES.into_iter().find_map(|(w, b)| Some((t.strip_prefix(w)?, b)))?;
        if rest.is_empty() {
            return Some(Self { base, steps: 0, any_day: false });
        }
        let (sign, n) = if let Some(n) = rest.strip_prefix('-') { (-1, n) } else { (1, rest.strip_prefix('+')?) };
        let (n, any_day) = n.strip_suffix('d').map_or((n, false), |n| (n, true));
        let steps = n.parse::<i32>().ok().filter(|k| *k <= 366 && n.bytes().all(|b| b.is_ascii_digit()))?;
        Some(Self { base, steps: sign * steps, any_day })
    }

    pub fn previous() -> Self {
        Self { base: Base::Previous, steps: 0, any_day: false }
    }

    /// The word as part of a placeholder, `${sys.last_month_end_business-1}`.
    pub fn key(self) -> String {
        let name = Self::BASES.iter().find(|(_, b)| *b == self.base).map_or("", |(n, _)| n);
        match self.steps {
            0 if self.base == Base::Previous => "prev_biz_date".to_string(),
            0 => name.to_string(),
            n => format!("{name}{n:+}{}", if self.any_day { "d" } else { "" }),
        }
    }
}

/// What a [`DayWord`] counts from.
#[derive(Debug, Clone)]
pub struct Workdays {
    pub biz_date: NaiveDate,
    /// `None`: the project has no calendar, so Monday to Friday. A broken one only matters when it
    /// is asked.
    calendar: Option<Result<Calendar, String>>,
}

impl Workdays {
    /// `named`: somebody wrote down which calendar. The calendar "" has every year and rests at weekends:
    /// for checks with a date that nobody will run.
    pub fn load(root: &Path, id: &str, named: bool, biz_date: NaiveDate) -> Self {
        if id.is_empty() {
            return Self { biz_date, calendar: None };
        }
        let found = fs::read_to_string(root.join("calendars").join(format!("{id}.toml")));
        let calendar = match found {
            Ok(raw) => Some(Calendar::parse(id, &raw).map_err(|e| format!("{e:#}"))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && !named => None,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Some(Err(format!("the calendar calendars/{id}.toml was not found"))),
            Err(e) => Some(Err(format!("calendars/{id}.toml: {e}"))),
        };
        Self { biz_date, calendar }
    }

    pub fn with(calendar: Calendar, biz_date: NaiveDate) -> Self {
        Self { biz_date, calendar: Some(Ok(calendar)) }
    }

    pub fn day(&self, word: DayWord) -> Result<NaiveDate, String> {
        self.find(word).map_err(|e| format!("{e:#}"))
    }

    fn find(&self, word: DayWord) -> Result<NaiveDate> {
        let weekdays;
        let cal = match &self.calendar {
            Some(Ok(c)) => c,
            Some(Err(e)) => bail!("{e}"),
            None => {
                weekdays = Calendar { id: String::new(), name: String::new(), days: Days::Weekdays };
                &weekdays
            }
        };
        let last = || self.biz_date.with_day(1).and_then(|d| d.pred_opt()).context("the date is out of range");
        let from = match word.base {
            Base::Previous => cal.prev(self.biz_date)?,
            Base::MonthEndBusiness => cal.on_or_before(last()?)?,
            Base::MonthEndCalendar => last()?,
        };
        if word.any_day {
            return Ok(from + chrono::Duration::days(word.steps.into()));
        }
        (0..word.steps.abs()).try_fold(from, |d, _| if word.steps < 0 { cal.prev(d) } else { cal.next(d) })
    }
}

/// All calendars of a project; a broken file is reported under its own id.
pub fn load_calendars(root: &Path) -> BTreeMap<String, Result<Calendar, String>> {
    let mut out = BTreeMap::new();
    let Ok(dir) = fs::read_dir(root.join("calendars")) else { return out };
    for e in dir.flatten() {
        let name = e.file_name().to_string_lossy().to_string();
        let Some(id) = name.strip_suffix(".toml") else { continue };
        let cal = fs::read_to_string(e.path())
            .with_context(|| format!("calendars/{name}"))
            .and_then(|raw| Calendar::parse(id, &raw))
            .map_err(|e| format!("{e:#}"));
        out.insert(id.to_string(), cal);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(s: &str) -> NaiveDate {
        s.parse().unwrap()
    }

    #[test]
    fn hong_kong_holidays_and_missing_year() {
        let c = Calendar::parse("hkg", include_str!("../../../../demo/calendars/hkg.toml")).unwrap();
        assert_eq!(c.prev(d("2026-12-28")).unwrap(), d("2026-12-24"));
        assert_eq!(c.next(d("2027-02-05")).unwrap(), d("2027-02-10"));
        assert_eq!(c.on_or_before(d("2026-12-25")).unwrap(), d("2026-12-24"));
        assert!(c.is_open(d("2030-01-02")).unwrap_err().to_string().contains("does not have 2030"));
        let sat = Calendar::parse("hkg_sat", include_str!("../../../../demo/calendars/hkg_sat.toml")).unwrap();
        assert!(sat.is_open(d("2026-12-19")).unwrap() && !c.is_open(d("2026-12-19")).unwrap());
    }

    #[test]
    fn a_table_without_holidays_is_refused() {
        assert!(Calendar::parse("x", "rest = [\"sun\"]").is_err());
        assert!(Calendar::parse("x", "[holidays]\n2026 = [\"2027-01-01\"]").is_err());
        assert!(Calendar::parse("x", "every_day = true").unwrap().is_open(d("2031-01-01")).unwrap());
    }

    #[test]
    fn days_are_worked_out_from_the_business_date() {
        let c = Calendar::parse("hkg", include_str!("../../../../demo/calendars/hkg.toml")).unwrap();
        let of = |day: &str, word: &str| Workdays::with(c.clone(), d(day)).day(DayWord::parse(word).unwrap()).unwrap().to_string();
        // 31 May 2026 is a Sunday.
        for (word, day) in [
            ("last_month_end_business", "2026-05-29"),
            ("last_month_end_business - 1", "2026-05-28"),
            ("last_month_end_calendar", "2026-05-31"),
            ("last_month_end_calendar - 1", "2026-05-29"),
            ("last_month_end_calendar-1d", "2026-05-30"),
            ("last_month_end_calendar + 1d", "2026-06-01"),
        ] {
            assert_eq!(of("2026-06-15", word), day, "{word}");
        }
        // 30 November 2026 is a Monday.
        assert_eq!(of("2026-12-15", "last_month_end_business"), "2026-11-30");
        assert_eq!(of("2026-12-15", "last_month_end_calendar"), "2026-11-30");
        assert_eq!(of("2026-12-15", "last_month_end_business - 1"), "2026-11-27");
        assert_eq!(of("2026-12-15", "last_month_end_business - 1d"), "2026-11-29");
        // 25 and 26 December are holidays.
        assert_eq!(of("2026-12-28", "previous"), "2026-12-24");
        assert_eq!(of("2026-12-28", "previous - 1"), "2026-12-23");
        assert_eq!(of("2027-01-01", "last_month_end_business"), "2026-12-31");
        // The month before, also on the last day of a month.
        assert_eq!(of("2026-11-30", "last_month_end_business"), "2026-10-30");
        let c = "last_month_end_calendar";
        for word in ["yesterday", "last_month_end", "previous 1", &format!("{c} - x"), &format!("{c} - +1"), &format!("{c} -"), &format!("{c}s"), "2026-10-31", ""] {
            assert_eq!(DayWord::parse(word), None, "{word}");
        }
        for word in ["previous", "previous - 2", c, "last_month_end_business - 1", "last_month_end_calendar + 2d"] {
            let w = DayWord::parse(word).unwrap();
            assert!(w.key() == "prev_biz_date" || DayWord::parse(&w.key()) == Some(w), "{word}");
        }
    }

    #[test]
    fn a_project_without_a_calendar_works_from_monday_to_friday() {
        let dir = tempfile::tempdir().unwrap();
        let day = |id: &str, named, word: &str| Workdays::load(dir.path(), id, named, d("2026-12-28")).day(DayWord::parse(word).unwrap());
        assert_eq!(day("daily", false, "previous").unwrap(), d("2026-12-25"));
        assert_eq!(day("daily", false, "last_month_end_calendar").unwrap(), d("2026-11-30"));
        assert!(day("hkg", true, "previous").unwrap_err().contains("calendars/hkg.toml was not found"));
    }
}
