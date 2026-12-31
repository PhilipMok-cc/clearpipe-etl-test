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
    every_day: bool,
    rest: Vec<Weekday>,
    /// A year that is not listed is an error, never "no holidays".
    holidays: BTreeMap<i32, BTreeSet<NaiveDate>>,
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
        Ok(Self { id: id.to_string(), name, every_day, rest, holidays })
    }

    pub fn is_open(&self, d: NaiveDate) -> Result<bool> {
        if self.every_day {
            return Ok(true);
        }
        let Some(year) = self.holidays.get(&d.year()) else {
            bail!("The calendar “{}” does not have {}; add it in calendars/{}.toml", self.name, d.year(), self.id);
        };
        Ok(!self.rest.contains(&d.weekday()) && !year.contains(&d))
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
}
