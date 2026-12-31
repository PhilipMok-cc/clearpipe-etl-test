//! What a comparison found, day by day, and which differences somebody has explained:
//! `state/<env>/compares/<id>/<day>/<run>.json`, with the differing rows in a Parquet file next to
//! it for as long as the project keeps them, and `explained.json`.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use chrono::NaiveDate;
use serde::{Deserialize, Serialize};

use crate::parity::{Rule, Shared, Together, Total};

const EXPLAINED: &str = "explained.json";
const ROWS: &str = ".rows.parquet";

/// The result of comparing one day once.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Found {
    pub id: String,
    pub day: NaiveDate,
    /// Names the files; later ones sort after earlier ones.
    pub run: String,
    pub finished_at: String,
    pub took_ms: u64,
    /// Why nothing could be compared, such as a side that is not there yet.
    pub error: Option<String>,
    pub old_from: String,
    pub new_from: String,
    pub key: Vec<String>,
    pub skip: Vec<String>,
    pub personal: Vec<String>,
    pub old_rows: usize,
    pub new_rows: usize,
    /// Rows without any difference.
    pub same_rows: usize,
    pub duplicate_keys: usize,
    pub missing: Vec<String>,
    pub extra: Vec<String>,
    pub compared: usize,
    pub differing_columns: usize,
    pub differences: Vec<Kind>,
    pub totals: Vec<Total>,
    pub together: Vec<Together>,
    pub others: usize,
    pub old_columns: Vec<String>,
    pub new_columns: Vec<String>,
    pub empty_is_null: bool,
    /// Differing rows that were written down.
    pub kept_rows: usize,
    /// Of the pipelines and what they use, to see whether something was changed between two days.
    pub design: String,
    pub warnings: Vec<String>,
}

/// Rows with the same kind of difference.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Kind {
    pub column: Option<String>,
    pub kind: String,
    /// The same in words.
    pub text: String,
    pub rows: usize,
    pub numbers: Vec<u32>,
    pub shared: Option<Shared>,
    /// Only rows with this value are in it, because an explanation is for them alone.
    pub only: Option<(String, String)>,
    pub amounts: Vec<(String, String)>,
    pub examples: Vec<(String, Option<String>, Option<String>)>,
}

/// A difference that need not go away, with the reason. It holds from the day it was given for.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Explained {
    #[serde(flatten)]
    pub rule: Rule,
    pub text: String,
    pub reason: String,
    pub by: Option<String>,
    pub at: String,
    pub from: NaiveDate,
}

/// What a result comes to with the explanations of now.
#[derive(Debug, Clone, Default, Serialize)]
pub struct Verdict {
    pub passed: bool,
    pub unexplained_rows: usize,
    pub explained_rows: usize,
    /// For each kind of difference its explanation, by place.
    pub by: Vec<Option<usize>>,
}

impl Found {
    pub fn judge(&self, all: &[Explained]) -> Verdict {
        let fits = |k: &Kind, e: &Explained| {
            let shared = k.shared.as_ref().map(|s| (s.column.as_str(), s.value.as_str()));
            let own = k.only.as_ref().map(|(c, v)| (c.as_str(), v.as_str()));
            let only = e.rule.only.as_ref().map(|(c, v)| (c.as_str(), v.as_str()));
            e.from <= self.day && e.rule.kind == k.kind && e.rule.column == k.column && (only.is_none() || only == own || only == shared)
        };
        let by: Vec<Option<usize>> = self.differences.iter().map(|k| all.iter().position(|e| fits(k, e))).collect();
        let open = |i: &usize| by.get(*i).is_none_or(Option::is_none);
        let any = by.iter().any(Option::is_none);
        let (mut unexplained, mut explained) = (0, 0);
        for t in &self.together {
            if t.kinds.iter().any(open) { unexplained += t.rows } else { explained += t.rows }
        }
        if any { unexplained += self.others } else { explained += self.others }
        let passed = self.error.is_none() && !any && self.missing.is_empty() && self.extra.is_empty();
        Verdict { passed, unexplained_rows: unexplained, explained_rows: explained, by }
    }
}

/// The results of one comparison in one environment.
pub struct Kept {
    dir: PathBuf,
}

impl Kept {
    pub fn of(state: &Path, id: &str) -> Self {
        Self { dir: state.join("compares").join(id) }
    }

    fn day_dir(&self, day: NaiveDate) -> PathBuf {
        self.dir.join(day.to_string())
    }

    /// Where the differing rows of a run go, and stay.
    pub fn rows_file(&self, day: NaiveDate, run: &str) -> Result<PathBuf> {
        // It comes from an address too.
        if run.is_empty() || !run.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') {
            bail!("'{run}' is not a run");
        }
        Ok(self.day_dir(day).join(format!("{run}{ROWS}")))
    }

    pub fn make_day(&self, day: NaiveDate) -> Result<()> {
        Ok(fs::create_dir_all(self.day_dir(day))?)
    }

    pub fn save(&self, f: &Found) -> Result<()> {
        self.make_day(f.day)?;
        write(&self.day_dir(f.day).join(format!("{}.json", f.run)), f)
    }

    /// Delete the differing rows of days that are more than `keep` days before the newest, and of
    /// earlier runs of `day`. The results themselves stay.
    pub fn clean(&self, day: NaiveDate, run: &str, keep: u32) {
        let days = self.days();
        // A day after today does not count: a run with a mistyped year would delete all the rows.
        let latest = chrono::Local::now().date_naive() + chrono::Days::new(1);
        let newest = days.iter().copied().filter(|d| *d <= latest).max().unwrap_or(day);
        for d in days {
            let old = (newest - d).num_days() > i64::from(keep);
            for f in fs::read_dir(self.day_dir(d)).into_iter().flatten().flatten().map(|e| e.path()) {
                let name = f.file_name().unwrap_or_default().to_string_lossy().into_owned();
                let Some(of) = name.strip_suffix(ROWS) else { continue };
                if d == day && of != run || d != day && old {
                    let _ = fs::remove_file(f);
                }
            }
        }
    }

    pub fn days(&self) -> Vec<NaiveDate> {
        let all = fs::read_dir(&self.dir).into_iter().flatten().flatten();
        let mut days: Vec<NaiveDate> = all.filter_map(|e| e.file_name().to_str()?.parse().ok()).collect();
        days.sort();
        days
    }

    /// The runs of a day, the first one first.
    pub fn runs(&self, day: NaiveDate) -> Vec<String> {
        let all = fs::read_dir(self.day_dir(day)).into_iter().flatten().flatten();
        let mut runs: Vec<String> = all.filter_map(|e| e.file_name().to_str()?.strip_suffix(".json").filter(|n| !n.starts_with('.')).map(String::from)).collect();
        runs.sort();
        runs
    }

    pub fn read(&self, day: NaiveDate, run: &str) -> Result<Found> {
        let at = self.rows_file(day, run)?.with_file_name(format!("{run}.json"));
        let text = fs::read_to_string(&at).with_context(|| format!("there is no result {run} of {day}"))?;
        serde_json::from_str(&text).with_context(|| format!("cannot read '{}'", at.display()))
    }

    /// The last run of a day is the one that counts.
    pub fn last(&self, day: NaiveDate) -> Option<Found> {
        self.read(day, self.runs(day).last()?).ok()
    }

    pub fn explained(&self) -> Result<Vec<Explained>> {
        match fs::read_to_string(self.dir.join(EXPLAINED)) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            t => serde_json::from_str(&t?).with_context(|| format!("cannot read '{}'", self.dir.join(EXPLAINED).display())),
        }
    }

    /// Explain a kind of difference of a result. `only_shared`: only for rows that have the value
    /// which all of them share.
    pub fn explain(&self, f: &Found, kind: usize, only_shared: bool, reason: &str, by: Option<String>) -> Result<()> {
        let k = f.differences.get(kind).context("there is no such difference")?;
        if k.kind == crate::parity::Kind::Different.id() {
            // It would hide every new mistake in this column.
            bail!("other values have nothing in common, so they cannot be explained together");
        }
        let reason = reason.trim();
        if reason.is_empty() {
            bail!("write down the reason");
        }
        let mut all = self.explained()?;
        if f.judge(&all).by[kind].is_some() {
            bail!("this difference is explained already");
        }
        let only = match (&k.only, only_shared) {
            (Some(o), _) => Some(o.clone()),
            (None, true) => Some(k.shared.as_ref().map(|s| (s.column.clone(), s.value.clone())).context("these rows share no value")?),
            (None, false) => None,
        };
        all.push(Explained {
            rule: Rule { column: k.column.clone(), kind: k.kind.clone(), only },
            text: k.text.clone(),
            reason: reason.to_string(),
            by,
            at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            from: f.day,
        });
        write(&self.dir.join(EXPLAINED), &all)
    }

    /// Take an explanation back. Its rows count as differences again, on every day.
    pub fn unexplain(&self, what: &Rule) -> Result<()> {
        let mut all = self.explained()?;
        let before = all.len();
        all.retain(|e| e.rule != *what);
        if all.len() == before {
            bail!("this explanation is not there any more");
        }
        write(&self.dir.join(EXPLAINED), &all)
    }

    /// Remove everything that was found.
    pub fn delete(&self) -> Result<()> {
        match fs::remove_dir_all(&self.dir) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e.into()),
            _ => Ok(()),
        }
    }

    /// The last result of each of the newest `most` days, with what it comes to.
    pub fn history(&self, most: usize) -> Result<BTreeMap<NaiveDate, (Found, Verdict)>> {
        let explained = self.explained()?;
        let days = self.days();
        let newest = days.iter().rev().take(most);
        Ok(newest.filter_map(|d| self.last(*d).map(|f| (*d, f))).map(|(d, f)| (d, { let v = f.judge(&explained); (f, v) })).collect())
    }
}

/// How many of the last days passed in a row. `expected`: days on which there should be a result;
/// one without it ends the row.
pub fn in_a_row(passed: &BTreeMap<NaiveDate, bool>, expected: &[NaiveDate]) -> usize {
    let Some(newest) = passed.keys().next_back() else { return 0 };
    let mut days: Vec<NaiveDate> = passed.keys().chain(expected.iter().filter(|d| *d <= newest)).copied().collect();
    days.sort();
    days.dedup();
    let first = passed.keys().next().expect("not empty");
    days.iter().rev().take_while(|d| *d >= first && passed.get(d).copied().unwrap_or(false)).count()
}

fn write(at: &Path, what: &impl Serialize) -> Result<()> {
    // Whoever reads the folder now must not find half a file.
    let name = at.file_name().unwrap_or_default().to_string_lossy().into_owned();
    let unfinished = at.with_file_name(format!(".{name}.{}.part", std::process::id()));
    fs::write(&unfinished, serde_json::to_string(what)?)?;
    Ok(fs::rename(&unfinished, at)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_day_without_a_result_ends_the_row() {
        let d = |n: u32| NaiveDate::from_ymd_opt(2026, 12, n).unwrap();
        let passed = BTreeMap::from([(d(21), false), (d(22), true), (d(23), true), (d(28), true)]);
        assert_eq!(in_a_row(&passed, &[]), 3);
        assert_eq!(in_a_row(&passed, &[d(21), d(22), d(23), d(24), d(28), d(29)]), 1);
        assert_eq!(in_a_row(&BTreeMap::from([(d(28), false)]), &[]), 0);
        assert_eq!(in_a_row(&BTreeMap::new(), &[d(1)]), 0);
    }
}
