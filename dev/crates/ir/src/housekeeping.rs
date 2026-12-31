//! `[housekeeping]` of `clearpipe.toml`: the automatic backup, and how long old records are kept.
//! Nothing happens by itself until somebody writes `enabled = true`.

use std::collections::BTreeMap;
use std::path::PathBuf;

use chrono::NaiveTime;
use toml_edit::{DocumentMut, Item, TableLike};

const FOREVER: &str = "forever";
const KEYS: [&str; 8] = ["enabled", "time", "backup_dir", "copies", "rejects", "logs", "run_details", "scd2_inputs"];

/// What holds in one environment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Housekeeping {
    pub enabled: bool,
    /// In the timezone of the project.
    pub time: NaiveTime,
    /// `None`: in the home folder.
    pub backup_dir: Option<PathBuf>,
    /// Automatic backups to keep.
    pub copies: usize,
    pub keep: Keep,
}

/// Days for which each kind of old record is kept; `None`: nothing of it is ever deleted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Keep {
    pub rejects: Option<u32>,
    pub logs: Option<u32>,
    pub run_details: Option<u32>,
    pub scd2_inputs: Option<u32>,
}

impl Default for Housekeeping {
    fn default() -> Self {
        Self {
            enabled: false,
            time: NaiveTime::from_hms_opt(7, 0, 0).expect("a time"),
            backup_dir: None,
            copies: 7,
            keep: Keep { rejects: Some(30), logs: Some(180), run_details: Some(400), scd2_inputs: Some(400) },
        }
    }
}

/// `[housekeeping]`, and `[housekeeping.prod]` for what is different in one environment.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HousekeepingSettings {
    all: Housekeeping,
    by_env: BTreeMap<String, Housekeeping>,
}

impl HousekeepingSettings {
    pub(crate) fn read(doc: &DocumentMut) -> Result<Self, String> {
        let Some(item) = doc.get("housekeeping") else { return Ok(Self::default()) };
        let t = item.as_table_like().ok_or("[housekeeping] must be a table")?;
        let mut all = Housekeeping::default();
        all.read(t, "[housekeeping]", true)?;
        let mut by_env = BTreeMap::new();
        for (env, own) in t.iter().filter(|(k, _)| !KEYS.contains(k)).filter_map(|(k, v)| Some((k, v.as_table_like()?))) {
            let mut mine = all.clone();
            mine.read(own, &format!("[housekeeping.{env}]"), false)?;
            by_env.insert(env.to_string(), mine);
        }
        Ok(Self { all, by_env })
    }

    pub fn of(&self, env: &str) -> &Housekeeping {
        self.by_env.get(env).unwrap_or(&self.all)
    }
}

impl Housekeeping {
    fn read(&mut self, t: &dyn TableLike, at: &str, envs: bool) -> Result<(), String> {
        for (k, v) in t.iter() {
            let text = v.as_str().map(str::trim).filter(|s| !s.is_empty());
            match k {
                "enabled" => self.enabled = v.as_bool().ok_or(format!("{at} enabled must be true or false"))?,
                "time" => {
                    let time = text.filter(|s| s.len() == 5).and_then(|s| NaiveTime::parse_from_str(s, "%H:%M").ok());
                    self.time = time.ok_or(format!("{at} time must be a time of day, such as \"07:00\""))?;
                }
                "backup_dir" => {
                    let dir = text.map(PathBuf::from).filter(|d| d.is_absolute());
                    self.backup_dir = Some(dir.ok_or(format!("{at} backup_dir must be the whole path of a folder, such as \"/backup/clearpipe\""))?);
                }
                "copies" => {
                    let n = v.as_integer().and_then(|n| usize::try_from(n).ok()).filter(|n| (1..=1000).contains(n));
                    self.copies = n.ok_or(format!("{at} copies must be a number from 1 to 1000"))?;
                }
                "rejects" => self.keep.rejects = days(v, at, k)?,
                "logs" => self.keep.logs = days(v, at, k)?,
                "run_details" => self.keep.run_details = days(v, at, k)?,
                "scd2_inputs" => self.keep.scd2_inputs = days(v, at, k)?,
                _ if envs && v.is_table_like() => {}
                _ => return Err(format!("{at} has no setting '{k}'; it has: {}", KEYS.join(", "))),
            }
        }
        Ok(())
    }
}

fn days(v: &Item, at: &str, key: &str) -> Result<Option<u32>, String> {
    match v.as_str().map(str::trim) {
        Some(FOREVER) => Ok(None),
        // More than a thousand years would not be a date any more.
        text => match text.and_then(|t| t.strip_suffix('d')).and_then(|n| n.trim().parse().ok()).filter(|n| (1..=365_000).contains(n)) {
            Some(n) => Ok(Some(n)),
            None => Err(format!("{at} {key} must be a number of days, such as \"90d\", or \"forever\"")),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(text: &str) -> Result<HousekeepingSettings, String> {
        HousekeepingSettings::read(&text.parse().unwrap())
    }

    #[test]
    fn it_is_off_until_somebody_turns_it_on_and_then_has_everything_it_needs() {
        assert!(!read("").unwrap().of("prod").enabled);
        // Settings alone do not turn it on.
        assert!(!read("[housekeeping]\ncopies = 3").unwrap().of("prod").enabled);
        let s = read("[housekeeping]\nenabled = true").unwrap();
        assert_eq!(*s.of("prod"), Housekeeping { enabled: true, ..Housekeeping::default() });
    }

    #[test]
    fn an_environment_changes_only_what_it_names() {
        let s = read("[housekeeping]\nlogs = \"90d\"\n[housekeeping.prod]\nenabled = true\ncopies = 30\nscd2_inputs = \"forever\"").unwrap();
        let (p, d) = (s.of("prod"), s.of("dev"));
        assert_eq!((p.enabled, p.copies, p.keep.logs, p.keep.scd2_inputs), (true, 30, Some(90), None));
        assert_eq!((d.enabled, d.copies, d.keep.logs, d.keep.scd2_inputs), (false, 7, Some(90), Some(400)));
    }

    #[test]
    fn a_mistake_is_an_error() {
        let e = |t: &str| read(&format!("[housekeeping]\n{t}")).unwrap_err();
        assert!(e("enable = true").contains("no setting 'enable'"));
        assert!(e("[housekeeping.prod]\nkeep = \"3d\"").contains("[housekeeping.prod] has no setting 'keep'"));
        assert!(e("logs = 90").contains("90d") && e("logs = \"0d\"").contains("90d") && e("rejects = \"x\"").contains("rejects"));
        assert!(e("time = \"7am\"").contains("07:00") && e("time = \"7:00\"").contains("07:00"));
        assert!(e("copies = 0").contains("1 to 1000"));
        assert!(e("backup_dir = \"backup\"").contains("whole path"));
        assert!(e("enabled = \"yes\"").contains("true or false"));
    }
}
