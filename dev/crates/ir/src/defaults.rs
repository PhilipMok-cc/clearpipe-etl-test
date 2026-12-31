//! `[defaults]` of `clearpipe.toml`: what holds for a project unless a schedule, a job, a node or a
//! column says something else. What nobody wrote down follows the convention in [`Default`].

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use toml_edit::{DocumentMut, Item, TableLike};

use crate::dataset::DatasetSettings;
use crate::housekeeping::HousekeepingSettings;
use crate::{IrError, UnmappedPolicy};

/// The calendar of a schedule when neither it nor the project names one.
pub const CALENDAR: &str = "daily";
/// How often a job is tried again when nobody says.
pub const RETRY: u32 = 3;
pub const MOST_RETRIES: u32 = 20;

#[derive(Debug, Clone)]
pub struct ProjectDefaults {
    pub pii_propagation: bool,
    pub nullable: bool,
    pub timezone: String,
    pub own_timezone: bool,
    pub unmapped: String,
    /// `None`: not written.
    pub calendar: Option<String>,
    /// See [`Self::care`], which knows the environment.
    pub usual: Care,
    /// `[defaults.prod]`: what is different in one environment.
    pub by_env: BTreeMap<String, Care>,
    pub dataset: DatasetSettings,
    /// `[compare] keep`: days for which the rows with a difference are kept.
    pub compare_keep: u32,
    pub housekeeping: HousekeepingSettings,
    /// The project's directory; empty is the current one.
    pub root: PathBuf,
}

/// How jobs are looked after. It never changes what comes out, so it may differ between
/// environments.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Care {
    /// An empty list is written down too: nobody.
    pub alert: Option<Vec<String>>,
    pub retry: Option<u32>,
    pub timeout: Option<String>,
}

/// Days for which the differing rows of a comparison are kept when the project does not say it.
pub const COMPARE_KEEP: u32 = 30;
const CARE: [&str; 3] = ["alert", "retry", "timeout"];
const ALL: [&str; 8] = ["timezone", "calendar", "nullable", "unmapped", "pii_propagation", "alert", "retry", "timeout"];
/// Settings that never did anything, with the only value that says what happens.
const GONE: [(&str, &str); 3] = [("partition", "auto"), ("commit_protocol", "two_phase_staging"), ("decimal_rounding", "HALF_UP")];

impl Default for ProjectDefaults {
    fn default() -> Self {
        Self {
            pii_propagation: true,
            nullable: false,
            timezone: "Asia/Hong_Kong".to_string(),
            own_timezone: false,
            unmapped: "drop".to_string(),
            calendar: None,
            usual: Care::default(),
            by_env: BTreeMap::new(),
            dataset: DatasetSettings::default(),
            compare_keep: COMPARE_KEEP,
            housekeeping: HousekeepingSettings::default(),
            root: PathBuf::new(),
        }
    }
}

impl ProjectDefaults {
    /// Load `clearpipe.toml` from the given directory if present, otherwise use the conventions.
    pub fn load_from_dir(dir: &Path) -> Result<Self, IrError> {
        let path = dir.join("clearpipe.toml");
        let mut d = Self { root: dir.to_path_buf(), ..Self::default() };
        if !path.exists() {
            return Ok(d);
        }
        let raw = fs::read_to_string(&path).map_err(|e| IrError::Io { path: path.display().to_string(), source: e })?;
        let fail = |message: String| IrError::ConfigParse { path: path.display().to_string(), message };
        let doc = raw.parse::<DocumentMut>().map_err(|e| fail(e.to_string()))?;
        d.dataset = DatasetSettings::read(&doc).map_err(fail)?;
        d.housekeeping = HousekeepingSettings::read(&doc).map_err(fail)?;
        if let Some(t) = doc.get("compare") {
            let t = t.as_table_like().ok_or_else(|| fail("[compare] must be a table".into()))?;
            for (k, v) in t.iter() {
                if k != "keep" {
                    return Err(fail(format!("[compare] has no setting '{k}'; it has: keep")));
                }
                let days = v.as_str().and_then(|t| t.trim().strip_suffix('d')).and_then(|n| n.trim().parse().ok()).filter(|n| *n > 0);
                d.compare_keep = days.ok_or_else(|| fail("[compare] keep must be a number of days, such as \"30d\"".into()))?;
            }
        }
        if let Some(t) = doc.get("defaults") {
            let t = t.as_table_like().ok_or_else(|| fail("defaults must be written as [defaults]".into()))?;
            d.read(t).map_err(|m| fail(format!("[defaults] {m}")))?;
        }
        Ok(d)
    }

    fn read(&mut self, t: &dyn TableLike) -> Result<(), String> {
        for (k, v) in t.iter() {
            if let Some((_, only)) = GONE.iter().find(|(n, _)| *n == k) {
                if v.as_str() != Some(only) {
                    return Err(format!("{k} has no effect and ClearPipe always works as with \"{only}\"; take the line out"));
                }
            } else if let Some(own) = v.as_table_like().filter(|_| !ALL.contains(&k)) {
                if let Some((x, _)) = own.iter().find(|(x, _)| !CARE.contains(x)) {
                    let why = if ALL.contains(&x) { "changes results, so it is the same in every environment: write it in [defaults]" } else { "is not known" };
                    return Err(format!("{x} in [defaults.{k}] {why}; here you can use {}", CARE.join(", ")));
                }
                self.by_env.insert(k.to_string(), Care::read(own).map_err(|m| format!("[defaults.{k}] {m}"))?);
            } else if !ALL.contains(&k) {
                return Err(format!("{k} is not known; use {}, or [defaults.<environment>]", ALL.join(", ")));
            }
        }
        let yes = |k: &str, was: bool| t.get(k).map_or(Ok(was), |v| v.as_bool().ok_or(format!("{k} must be true or false")));
        (self.nullable, self.pii_propagation) = (yes("nullable", self.nullable)?, yes("pii_propagation", self.pii_propagation)?);
        if let Some(z) = text(t, "timezone")? {
            z.parse::<chrono_tz::Tz>().map_err(|_| format!("the timezone '{z}' is not known; write it like \"Asia/Hong_Kong\""))?;
            self.timezone = z;
            self.own_timezone = true;
        }
        if let Some(u) = text(t, "unmapped")? {
            UnmappedPolicy::parse(&u).map_err(|e| e.to_string())?;
            self.unmapped = u;
        }
        self.calendar = text(t, "calendar")?;
        self.usual = Care::read(t)?;
        Ok(())
    }

    /// Everybody who may be told, in any environment.
    pub fn targets(&self) -> impl Iterator<Item = &String> {
        [&self.usual].into_iter().chain(self.by_env.values()).filter_map(|c| c.alert.as_ref()).flatten()
    }

    /// What holds in one environment, each with the place where it is written.
    pub fn care(&self, env: &str) -> (Care, Places) {
        let own = self.by_env.get(env).cloned().unwrap_or_default();
        let here = format!("[defaults.{env}]");
        let all = &self.usual;
        let place = |own: bool, all: bool| if own { Some(here.clone()) } else { all.then(|| "[defaults]".to_string()) };
        let places = Places {
            alert: place(own.alert.is_some(), all.alert.is_some()),
            retry: place(own.retry.is_some(), all.retry.is_some()),
            timeout: place(own.timeout.is_some(), all.timeout.is_some()),
        };
        let care = Care {
            alert: own.alert.or_else(|| all.alert.clone()),
            retry: own.retry.or(all.retry),
            timeout: own.timeout.or_else(|| all.timeout.clone()),
        };
        (care, places)
    }
}

/// Where each part of a [`Care`] is written; `None` for nowhere.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Places {
    pub alert: Option<String>,
    pub retry: Option<String>,
    pub timeout: Option<String>,
}

impl Care {
    fn read(t: &dyn TableLike) -> Result<Self, String> {
        let alert = match t.get("alert") {
            None => None,
            Some(v) => {
                let list = v.as_array().map(|a| a.iter().map(|x| x.as_str().map(String::from)).collect::<Option<Vec<_>>>());
                Some(list.flatten().ok_or("alert must be a list such as [\"ops@example.com\"]")?)
            }
        };
        let retry = match t.get("retry") {
            None => None,
            Some(v) => {
                let n = v.as_integer().and_then(|n| u32::try_from(n).ok()).filter(|n| *n <= MOST_RETRIES);
                Some(n.ok_or(format!("retry must be a number from 0 to {MOST_RETRIES}"))?)
            }
        };
        let timeout = text(t, "timeout")?;
        if timeout.as_deref().is_some_and(|s| parse_span(s).is_none()) {
            return Err("timeout must be written like \"30m\" or \"2h\"".into());
        }
        Ok(Self { alert, retry, timeout })
    }
}

fn text(t: &dyn TableLike, k: &str) -> Result<Option<String>, String> {
    match t.get(k).map(Item::as_str) {
        None => Ok(None),
        Some(Some(s)) if !s.trim().is_empty() => Ok(Some(s.trim().to_string())),
        Some(_) => Err(format!("{k} must be text in quotation marks")),
    }
}

/// `90s`, `30m` or `2h`, in seconds.
pub fn parse_span(s: &str) -> Option<i64> {
    let (n, unit) = s.split_at_checked(s.len().checked_sub(1)?)?;
    let n: i64 = n.parse().ok().filter(|n| (1..=100_000).contains(n))?;
    match unit {
        "s" => Some(n),
        "m" => Some(n * 60),
        "h" => Some(n * 3600),
        _ => None,
    }
}

/// Below the project: the design files of every package that was installed, each in its own folder.
pub const RELEASES: &str = ".clearpipe/releases";

/// The project whose data a folder with design files works on. That is the folder itself, except
/// for an installed package, which lies inside its project.
pub fn project_of(design: &Path) -> PathBuf {
    let found = design.parent().filter(|p| p.ends_with(RELEASES)).and_then(|p| p.ancestors().nth(2));
    found.unwrap_or(design).to_path_buf()
}

/// The whole path with links followed. Windows writes it as `\\?\C:\data`, which other programs and
/// DataFusion do not take and nobody wants to read, so it becomes `C:\data`.
pub fn canonical(path: &Path) -> std::io::Result<PathBuf> {
    let full = path.canonicalize()?;
    if cfg!(windows) {
        if let Some(plain) = full.to_str().and_then(|p| p.strip_prefix(r"\\?\")) {
            // Without it, a path cannot be longer than this, and one on a network starts with another word.
            if plain.as_bytes().get(1) == Some(&b':') && plain.len() < 248 {
                return Ok(PathBuf::from(plain));
            }
        }
    }
    Ok(full)
}

/// The variable with the name of this machine's environment. `config.toml` of the home folder says it
/// too; the program then sets the variable for itself and for those that it starts.
pub const ENVIRONMENT: &str = "CLEARPIPE_ENV";

/// Set on a machine whose design may only come from packages. `deploy_only` in `config.toml` of the
/// home folder says the same. The name of the environment has no say in it.
pub const DEPLOY_ONLY: &str = "CLEARPIPE_DEPLOY_ONLY";

/// Whether nothing may be changed on this machine, only installed.
pub fn deploy_only() -> bool {
    std::env::var(DEPLOY_ONLY).is_ok_and(|v| is_yes(&v))
}

/// Whoever writes something here wants the lock, so only a clear no is one.
fn is_yes(v: &str) -> bool {
    !["", "0", "false", "no", "off"].contains(&v.trim().to_ascii_lowercase().as_str())
}

/// The name of the environment that schedules and services work in. When nobody says it, that is
/// `dev`: never one where a mistake counts.
pub fn environment(project_root: &Path) -> Result<String, String> {
    choose_environment(std::env::var(ENVIRONMENT).ok(), &fs::read_to_string(project_root.join("clearpipe.toml")).unwrap_or_default())
}

fn choose_environment(machine: Option<String>, project: &str) -> Result<String, String> {
    let machine = machine.map(|m| m.trim().to_string()).filter(|m| !m.is_empty());
    let doc: DocumentMut = project.parse().map_err(|e: toml_edit::TomlError| format!("clearpipe.toml: {e}"))?;
    // Where it was written before machines had a name for it.
    let written = match doc.get("scheduler").and_then(|s| s.get("env")).map(Item::as_str) {
        None => None,
        Some(Some(e)) if !e.trim().is_empty() => Some(e.trim().to_string()),
        Some(_) => return Err("clearpipe.toml [scheduler]: env must be text in quotes".to_string()),
    };
    match (machine, written) {
        (Some(m), Some(p)) if m != p => Err(format!(
            "The environment of this machine is “{m}” (config.toml in home, or the environment variable {ENVIRONMENT}), but clearpipe.toml [scheduler] has env = \"{p}\". Delete that line of clearpipe.toml, so that each machine names its own environment"
        )),
        (Some(e), _) | (None, Some(e)) => Ok(e),
        (None, None) => Ok("dev".to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_clear_no_leaves_the_design_open() {
        assert!(["1", "true", "yes", "ON"].iter().all(|v| is_yes(v)));
        assert!(["", " ", "0", "False", "no", "off"].iter().all(|v| !is_yes(v)));
    }

    fn load(text: &str) -> Result<ProjectDefaults, String> {
        let d = tempfile::tempdir().unwrap();
        fs::write(d.path().join("clearpipe.toml"), text).unwrap();
        ProjectDefaults::load_from_dir(d.path()).map_err(|e| e.to_string())
    }

    #[test]
    fn an_environment_changes_only_what_it_names() {
        let d = load("[defaults]\nretry = 1\nalert = [\"a@example.com\"]\ncalendar = \"hkg\"\n[defaults.prod]\nalert = [\"ops\"]\ntimeout = \"2h\"").unwrap();
        let (c, at) = d.care("prod");
        assert_eq!((c.alert, c.retry, c.timeout), (Some(vec!["ops".to_string()]), Some(1), Some("2h".to_string())));
        assert_eq!((at.alert.as_deref(), at.retry.as_deref()), (Some("[defaults.prod]"), Some("[defaults]")));
        let (c, at) = d.care("dev");
        assert_eq!((c.alert.unwrap().len(), c.timeout, at.timeout), (1, None, None));
        assert_eq!(d.calendar.as_deref(), Some("hkg"));
        assert_eq!(load("[defaults]\nalert = []").unwrap().care("dev").0.alert, Some(vec![]));
    }

    #[test]
    fn the_machine_names_the_environment() {
        let e = |m: Option<&str>, p: &str| choose_environment(m.map(String::from), p);
        assert_eq!(e(None, "").unwrap(), "dev");
        assert_eq!(e(Some("prod"), "").unwrap(), "prod");
        assert_eq!(e(None, "[scheduler]\nenv = \"uat\"").unwrap(), "uat");
        assert_eq!(e(Some("uat"), "[scheduler]\nenv = \"uat\"").unwrap(), "uat");
        assert!(e(Some("prod"), "[scheduler]\nenv = \"dev\"").unwrap_err().contains("Delete that line"));
        assert!(e(None, "[scheduler]\nenv = 1").is_err());
    }

    #[test]
    fn rows_of_a_comparison_are_kept_as_long_as_the_project_says() {
        assert_eq!(load("").unwrap().compare_keep, 30);
        assert_eq!(load("[compare]\nkeep = \"7d\"").unwrap().compare_keep, 7);
        assert!(load("[compare]\nkeep = 7").unwrap_err().contains("30d"));
        assert!(load("[compare]\nkeeps = \"7d\"").unwrap_err().contains("no setting 'keeps'"));
    }

    #[test]
    fn what_is_not_known_or_does_nothing_is_an_error() {
        let e = |t: &str| load(&format!("[defaults]\n{t}")).unwrap_err();
        assert!(e("timezon = \"UTC\"").contains("timezon is not known"));
        assert!(e("timezone = \"Hong Kong\"").contains("is not known"));
        assert!(e("nullable = \"yes\"").contains("true or false"));
        assert!(e("retry = 21").contains("0 to 20") && e("timeout = \"2 hours\"").contains("2h"));
        assert!(e("decimal_rounding = \"HALF_EVEN\"").contains("no effect"));
        assert!(e("[defaults.prod]\ntimezone = \"UTC\"").contains("changes results"));
        assert!(e("[defaults.prod]\nretries = 2").contains("retries in [defaults.prod] is not known"));
        // Old files say what was done all along.
        assert!(load("[defaults]\npartition = \"auto\"\ncommit_protocol = \"two_phase_staging\"\ndecimal_rounding = \"HALF_UP\"").is_ok());
    }
}
