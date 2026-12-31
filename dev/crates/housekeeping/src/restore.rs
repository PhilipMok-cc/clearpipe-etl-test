//! A project from its backup, in a place where nothing is yet. Every schedule and service is off
//! afterwards: what ran since the backup is no longer on record, and only a person can tell what of
//! it has to run again.

use std::fs::{self, File};
use std::io::BufReader;
use std::path::{Component, Path, PathBuf};

use anyhow::{bail, ensure, Context, Result};
use chrono::{DateTime, FixedOffset, NaiveDate};
use rusqlite::{params, Connection};
use scheduler::{state, Project};
use zip::ZipArchive;

use crate::backup::{check, copy, read_about, About};
use crate::plain;

/// Where files lie until all of them are there.
const UNFINISHED: &str = ".restoring";
/// The only kinds of file that a backup may put outside the project.
const DATA: [&str; 4] = ["parquet", "json", "jsonl", "db"];

#[derive(Debug)]
pub struct Restored {
    pub made_at: DateTime<FixedOffset>,
    /// The name and environment that the project had.
    pub project: String,
    pub env: String,
    pub outside: Vec<PathBuf>,
    pub accounts: Accounts,
    pub schedules_on: Vec<String>,
    pub services_on: Vec<String>,
    /// Runs that were not finished at the time of the backup.
    pub unfinished: Vec<(String, NaiveDate)>,
    /// The dates that came due since, of the schedules that were on.
    pub due: Vec<(String, Result<Vec<NaiveDate>, String>)>,
    pub left_out: Vec<String>,
}

#[derive(Debug, PartialEq)]
pub enum Accounts {
    /// The backup has none.
    None,
    Restored,
    /// This machine has its own, which stay.
    Kept,
}

/// `file` is a backup, `to` a folder that is empty or not there, `home` the home folder of this machine.
pub fn restore(file: &Path, to: &Path, home: &Path) -> Result<Restored> {
    let about = read_about(file)?;
    ensure!(!newer(&about.version, env!("CARGO_PKG_VERSION")), "'{}' was made by ClearPipe {}, which is newer than this one ({}); update this one first", file.display(), about.version, env!("CARGO_PKG_VERSION"));
    for name in about.files.keys() {
        fits(name, &about).with_context(|| format!("'{}' was changed: {name}", file.display()))?;
    }
    check(file, &about)?;

    let to = plain(&std::env::current_dir()?.join(to));
    empty(&to, false).context("nothing was restored")?;
    for o in &about.outside {
        ensure!(o.path.is_absolute() && plain(&o.path) == o.path, "nothing was restored: '{}' was outside the project, and this machine cannot have such a path", o.path.display());
        empty(&o.path, o.file).context("nothing was restored; this was outside the project and goes back to the same place")?;
    }

    let mut new = New::default();
    let project = new.folder(&to)?;
    let mut outside = Vec::new();
    for o in &about.outside {
        outside.push(if o.file { new.file(&o.path)? } else { new.folder(&o.path)? });
    }
    let own_accounts = accounts::Accounts::find(&accounts::file_in(home))?.is_some();
    let has_accounts = about.files.contains_key(&format!("home/{}", accounts::FILE));
    let accounts_part = home.join(format!("{}{UNFINISHED}", accounts::FILE));

    let mut zip = ZipArchive::new(BufReader::new(File::open(file)?))?;
    for (name, e) in &about.files {
        let (first, rest) = name.split_once('/').expect("looked at above");
        let path = match first {
            "project" => project.join(rest),
            "outside" => match rest.split_once('/') {
                Some((n, rest)) => outside[n.parse::<usize>()?].join(rest),
                None => outside[rest.parse::<usize>()?].clone(),
            },
            _ if rest == accounts::FILE && !own_accounts => {
                fs::create_dir_all(home)?;
                new.made.push(accounts_part.clone());
                accounts_part.clone()
            }
            _ => continue,
        };
        fs::create_dir_all(path.parent().context("no folder")?)?;
        let mut o = fs::OpenOptions::new();
        o.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut o, if first == "home" { 0o600 } else if e.program { 0o777 } else { 0o666 });
        let mut f = o.open(&path).with_context(|| format!("cannot write '{}'", path.display()))?;
        let got = copy(&mut zip.by_name(name)?, &mut f).with_context(|| format!("cannot write '{}'", path.display()))?;
        ensure!(got == (e.size, e.sha256.clone()), "'{}' was changed while it was read: {name}", file.display());
        f.sync_all()?;
    }

    let mut unfinished = Vec::new();
    if let Some(name) = &about.state_file {
        let path = match name.split_once('/') {
            Some(("project", rest)) => project.join(rest),
            Some((_, n)) => outside[n.parse::<usize>()?].clone(),
            None => bail!("'{}' was changed: {name}", file.display()),
        };
        unfinished = rest_schedules(&path)?;
    }
    let services = project.join(service::store::FILE);
    if services.is_file() {
        rest_services(&services)?;
    }
    let mut accounts = Accounts::None;
    if has_accounts {
        accounts = if own_accounts { Accounts::Kept } else { Accounts::Restored };
    }
    if accounts == Accounts::Restored {
        // Whoever was signed in when the backup was made has to sign in again.
        Connection::open(&accounts_part)?.execute_batch("DELETE FROM sessions; DELETE FROM tries;")?;
    }

    // Everything is there and right, so it goes to its place. The project comes last.
    for (o, part) in about.outside.iter().zip(&outside) {
        new.place(part, &o.path, o.file)?;
    }
    new.place(&project, &to, false)?;
    if accounts == Accounts::Restored {
        let file = accounts::file_in(home);
        if file.exists() {
            // Without an account in it, but it may have records. What SQLite keeps beside it goes along:
            // it must not be taken for a part of the new one.
            for end in ["", "-wal", "-shm"] {
                let beside = |f: &Path| PathBuf::from(format!("{}{end}", f.display()));
                let from = beside(&file);
                if from.exists() {
                    fs::rename(from, beside(&file.with_extension("db.before-restore")))?;
                }
            }
        }
        fs::rename(&accounts_part, &file)?;
    }
    new.keep();

    let due = Project::open(&to).map_or_else(|e| about.schedules_on.iter().map(|s| (s.clone(), Err(format!("{e:#}")))).collect(), |p| due(&p, &about));
    Ok(Restored {
        made_at: about.made_at,
        project: about.project,
        env: about.env,
        outside: about.outside.into_iter().map(|o| o.path).collect(),
        accounts,
        schedules_on: about.schedules_on,
        services_on: about.services_on,
        unfinished,
        due,
        left_out: about.left_out,
    })
}

fn newer(made: &str, this: &str) -> bool {
    let parts = |v: &str| v.split(['.', '-', '+']).take(3).map(|n| n.parse::<u32>().unwrap_or(0)).collect::<Vec<_>>();
    parts(made) > parts(this)
}

/// A name in a backup only leads to where a backup puts something.
fn fits(name: &str, about: &About) -> Result<()> {
    let outside = &about.outside;
    // On Windows `a/C:/b` would lead to the disk C, and `a:b` to a part of a file that nobody sees.
    let normal = |p: &str| !p.is_empty() && !p.contains('\\') && !(cfg!(windows) && p.contains(':')) && Path::new(p).components().all(|c| matches!(c, Component::Normal(_))) && p.split('/').all(|x| !x.is_empty() && x != "." && x != "..");
    let good = normal(name)
        && match name.split_once('/') {
            Some(("project", _)) => true,
            Some(("home", rest)) => [accounts::FILE, "config.toml"].contains(&rest),
            Some(("outside", rest)) => {
                let (n, below) = rest.split_once('/').map_or((rest, None), |(n, b)| (n, Some(b)));
                let place = n.parse::<usize>().ok().and_then(|n| outside.get(n));
                let end = |p: &Path| p.extension().and_then(|e| e.to_str()).is_some_and(|e| DATA.contains(&e));
                match (place, below) {
                    // The only single file is the record of the schedules, which is checked to be one.
                    (Some(o), None) => o.file && about.state_file.as_deref() == Some(name),
                    (Some(o), Some(b)) => !o.file && end(Path::new(b)),
                    _ => false,
                }
            }
            _ => false,
        };
    ensure!(good, "this is not a file that a backup has");
    Ok(())
}

fn empty(path: &Path, file: bool) -> Result<()> {
    if file {
        for end in ["", "-wal", "-shm"] {
            let beside = PathBuf::from(format!("{}{end}", path.display()));
            ensure!(fs::symlink_metadata(&beside).is_err(), "'{}' is there already; move it away first", beside.display());
        }
        return Ok(());
    }
    match fs::read_dir(path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e).with_context(|| format!("cannot read '{}'", path.display())),
        Ok(mut d) => match d.next() {
            None => Ok(()),
            Some(_) => bail!("'{}' is not empty. A backup never goes over or together with what is there: rename that folder first, and delete it yourself when all is well", path.display()),
        },
    }
}

/// What this restore made. All of it goes away again when something fails before the end.
#[derive(Default)]
struct New {
    made: Vec<PathBuf>,
    folders: Vec<PathBuf>,
}

impl New {
    /// A place for the files of `dir` on the same disk.
    fn folder(&mut self, dir: &Path) -> Result<PathBuf> {
        let mut missing: Vec<PathBuf> = dir.ancestors().take_while(|d| !d.exists()).map(Path::to_path_buf).collect();
        missing.reverse();
        for d in missing {
            fs::create_dir(&d).with_context(|| format!("cannot make '{}'", d.display()))?;
            self.folders.push(d);
        }
        let part = dir.join(UNFINISHED);
        fs::create_dir(&part).with_context(|| format!("cannot write in '{}'", dir.display()))?;
        self.made.push(part.clone());
        Ok(part)
    }

    fn file(&mut self, file: &Path) -> Result<PathBuf> {
        let dir = file.parent().context("no folder")?;
        let part = self.folder(dir)?;
        Ok(part.join(file.file_name().context("no name")?))
    }

    fn place(&mut self, part: &Path, to: &Path, file: bool) -> Result<()> {
        let what = || format!("cannot write '{}'", to.display());
        if file {
            fs::rename(part, to).with_context(what)?;
            self.made.push(to.to_path_buf());
            return fs::remove_dir(part.parent().context("no folder")?).with_context(what);
        }
        for e in fs::read_dir(part)? {
            let e = e?;
            let new = to.join(e.file_name());
            fs::rename(e.path(), &new).with_context(what)?;
            self.made.push(new);
        }
        fs::remove_dir(part).with_context(what)
    }

    fn keep(&mut self) {
        self.made.clear();
        self.folders.clear();
    }
}

impl Drop for New {
    fn drop(&mut self) {
        for p in self.made.iter().rev() {
            let _ = if p.is_dir() { fs::remove_dir_all(p) } else { fs::remove_file(p) };
        }
        for d in self.folders.iter().rev() {
            let _ = fs::remove_dir(d);
        }
    }
}

const CUT: &str = "This run was not finished when the backup was made that the project was restored from. It may have finished since: check what it wrote before you resume";

/// Nothing starts by itself, and nobody is told about what happened before the backup.
fn rest_schedules(path: &Path) -> Result<Vec<(String, NaiveDate)>> {
    let now = chrono::Utc::now().timestamp_millis();
    let mut db = state::open(path)?;
    let tx = state::begin(&mut db)?;
    let mut open = state::batches_with(&tx, "queued")?;
    open.extend(state::batches_with(&tx, "running")?);
    open.sort_by_key(|b| b.id);
    tx.execute("UPDATE schedules SET enabled = 0", [])?;
    tx.execute("UPDATE jobs SET status = 'failed', class = 'unsure', message = ?1, phase = '', ended_at = ?2, retry_at = NULL, stop = 0 WHERE status IN ('run', 'retry')", params![CUT, now])?;
    for b in &open {
        state::set_batch(&tx, b.id, "failed", Some(now))?;
        state::log(&tx, b.id, now, CUT)?;
    }
    tx.execute("UPDATE batches SET deadline_at = NULL WHERE status IN ('failed', 'paused')", [])?;
    tx.execute("DELETE FROM alerts WHERE sent_at IS NULL", [])?;
    tx.commit()?;
    db.pragma_update(None, "journal_mode", "DELETE")?;
    Ok(open.into_iter().map(|b| (b.schedule_id, b.biz_date)).collect())
}

fn rest_services(path: &Path) -> Result<()> {
    let db = service::store::open_file(path)?;
    db.execute_batch("UPDATE services SET enabled = 0; DELETE FROM process; DELETE FROM status; DELETE FROM renew;")?;
    db.execute("UPDATE loads SET state = 'failed', class = 'unsure', reason = ?1, alerted = 1 WHERE state IN ('queued', 'running')", [CUT])?;
    db.pragma_update(None, "journal_mode", "DELETE")?;
    Ok(())
}

/// The dates that each schedule should have run between the backup and now, in order.
fn due(p: &Project, about: &About) -> Vec<(String, Result<Vec<NaiveDate>, String>)> {
    let (then, now) = (about.made_at.timestamp_millis(), chrono::Utc::now().timestamp_millis());
    let of = |id: &String| -> Result<Vec<NaiveDate>> {
        let (s, _) = p.schedule(id)?;
        let runs = p.runs(&s, p.today(&s, then), p.today(&s, now))?;
        let mut dates: Vec<NaiveDate> = runs.iter().filter(|r| !r.by_hand && r.at > then && r.at <= now).map(|r| r.date).collect();
        dates.sort();
        dates.dedup();
        Ok(dates)
    };
    about.schedules_on.iter().map(|id| (id.clone(), of(id).map_err(|e| format!("{e:#}")))).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backup::Outside;

    #[test]
    fn a_name_cannot_lead_anywhere_else() {
        let outside = vec![Outside { path: "/data/dim".into(), file: false }, Outside { path: "/var/state.db".into(), file: true }, Outside { path: "/home/me/.profile".into(), file: true }];
        let about = About { outside, state_file: Some("outside/1".into()), ..about() };
        let ok = |n: &str| fits(n, &about).is_ok();
        assert!(ok("project/pipelines/a.pipe.md") && ok("home/accounts.db") && ok("outside/0/active.parquet") && ok("outside/1"));
        for bad in ["project/../x", "/etc/passwd", "project//x", "project/a\\..\\b", "home/passwords.key", "outside/2", "outside/3", "outside/2/a.parquet", "outside/0/run.sh", "outside/0", "outside/1/a.db", "outside/0/../a.db", "x", "other/a"] {
            assert!(!ok(bad), "{bad}");
        }
        assert_eq!(ok("project/C:/Windows/x.dll") || ok("project/a.md:hidden"), !cfg!(windows));
    }

    fn about() -> About {
        About {
            format: 1,
            version: "0.2.0".into(),
            made_at: DateTime::parse_from_rfc3339("2026-12-31T07:00:00+08:00").unwrap(),
            project: "p".into(),
            id: "1".into(),
            root: "/p".into(),
            env: "dev".into(),
            automatic: false,
            all: false,
            outside: Vec::new(),
            state_file: None,
            schedules_on: Vec::new(),
            services_on: Vec::new(),
            left_out: Vec::new(),
            files: Default::default(),
        }
    }

    #[test]
    fn a_newer_version_is_recognised() {
        assert!(newer("0.10.0", "0.9.9") && newer("1.0.0", "0.2.0") && !newer("0.2.0", "0.2.0") && !newer("0.1.9", "0.2.0"));
    }

    #[test]
    fn what_fails_leaves_nothing_behind() {
        let t = tempfile::tempdir().unwrap();
        fs::write(t.path().join("mine"), "x").unwrap();
        {
            let mut n = New::default();
            let part = n.folder(&t.path().join("a/b")).unwrap();
            fs::write(part.join("f"), "x").unwrap();
            n.place(&part, &t.path().join("a/b"), false).unwrap();
            assert!(t.path().join("a/b/f").is_file());
        }
        assert_eq!(fs::read_dir(t.path()).unwrap().count(), 1);
    }
}
