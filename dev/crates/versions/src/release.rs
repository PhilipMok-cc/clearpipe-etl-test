//! The packages that were installed in a project. Each stays in a folder of its own, so that a run
//! that began with one also ends with it, and so that it can be chosen again.

use std::collections::BTreeSet;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use anyhow::{bail, ensure, Context, Result};
use chrono::{DateTime, FixedOffset, Local};
use serde::{Deserialize, Serialize};

use crate::files;
use crate::package::{entries, Info, Package, ABOUT};
use crate::store::write;

const NOW: &str = "installed.json";
/// Begins the name of a folder with the design that a package replaced. No baseline has such a name.
const BEFORE: &str = "_before-";

/// The package that a project works with now.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Installed {
    pub name: String,
    pub fingerprint: String,
    pub at: DateTime<FixedOffset>,
    /// Its files are not all in the project yet.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub copying: bool,
    /// Every change so far, the newest last.
    #[serde(default)]
    pub log: Vec<Step>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Step {
    pub name: String,
    pub at: DateTime<FixedOffset>,
}

fn releases(root: &Path) -> PathBuf {
    root.join(ir::RELEASES)
}

pub fn release_folder(root: &Path, name: &str) -> PathBuf {
    releases(root).join(name)
}

/// `None`: the design is made in this project itself.
pub fn installed(root: &Path) -> Result<Option<Installed>> {
    let path = releases(root).join(NOW);
    match fs::read(&path) {
        Ok(b) => Ok(Some(serde_json::from_slice(&b).with_context(|| format!("cannot read '{}'", path.display()))?)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e).with_context(|| format!("cannot read '{}'", path.display())),
    }
}

/// The packages that are here, the newest baseline first.
pub fn kept(root: &Path) -> Result<Vec<Info>> {
    let mut all: Vec<Info> = Vec::new();
    for e in fs::read_dir(releases(root)).into_iter().flatten() {
        let folder = e?.path();
        let hidden = folder.file_name().is_none_or(|n| n.to_string_lossy().starts_with(['.', '_']));
        if let (false, Ok(b)) = (hidden, fs::read(folder.join(ABOUT))) {
            all.push(serde_json::from_slice(&b).with_context(|| format!("cannot read '{}'", folder.display()))?);
        }
    }
    all.sort_by(|a, b| b.made_at.cmp(&a.made_at).then_with(|| b.name.cmp(&a.name)));
    Ok(all)
}

/// A package that is here, checked again.
pub fn kept_package(root: &Path, name: &str) -> Result<Package> {
    let info = kept(root)?.into_iter().find(|i| i.name == name).with_context(|| format!("the package {name} is not in this project"))?;
    let folder = release_folder(root, name);
    let mut found = files::collect(&folder)?.files;
    // Where a system cannot tell what a program is, the package can.
    found.iter_mut().for_each(|(p, f)| f.program = info.files.get(p).map_or(f.program, |e| e.program));
    let p = Package::new(&info.project, name, info.made_at, info.about.clone(), found);
    ensure!(p.info.fingerprint == info.fingerprint, "the files of {name} in '{}' were changed; install the package again from its file", folder.display());
    Ok(p)
}

/// The files of a package in a folder that goes away again, to try them where they will be used.
pub fn on_trial(root: &Path, p: &Package) -> Result<tempfile::TempDir> {
    let all = releases(root);
    fs::create_dir_all(&all).with_context(|| format!("cannot make '{}'", all.display()))?;
    let t = tempfile::Builder::new().prefix(".trial-").tempdir_in(&all)?;
    write_files(t.path(), p)?;
    Ok(t)
}

fn write_files(folder: &Path, p: &Package) -> Result<()> {
    p.files.iter().try_for_each(|(path, f)| write(&folder.join(path), f))
}

/// Keep a package in the project. Nothing uses it yet.
pub fn keep(root: &Path, p: &Package) -> Result<()> {
    let name = &p.info.name;
    if let Some(same) = kept(root)?.iter().find(|i| i.name.eq_ignore_ascii_case(name)) {
        if same.name != *name || same.fingerprint != p.info.fingerprint {
            bail!("another package with the name {} was installed here before; a baseline never changes, so this one needs another name", same.name);
        }
        if kept_package(root, name).is_ok() {
            return Ok(());
        }
    }
    // Complete, or not there at all.
    let t = on_trial(root, p)?;
    fs::write(t.path().join(ABOUT), serde_json::to_vec_pretty(&p.info)?)?;
    let to = release_folder(root, name);
    if to.exists() {
        fs::remove_dir_all(&to).with_context(|| format!("cannot replace '{}'", to.display()))?;
    }
    fs::rename(t.path(), &to).with_context(|| format!("cannot write '{}'", to.display()))
}

/// The files of the project that are not as in its package, also those that no version can be made of.
pub fn changed(root: &Path, name: &str) -> Result<Vec<String>> {
    let info = kept(root)?.into_iter().find(|i| i.name == name).with_context(|| format!("the package {name} is not in this project"))?;
    let now = files::collect(root)?;
    let found = entries(&now.files);
    let mut all: BTreeSet<String> = info.files.keys().chain(found.keys()).filter(|p| info.files.get(*p) != found.get(*p)).cloned().collect();
    all.extend(now.left_out.into_iter().map(|l| l.file));
    Ok(all.into_iter().collect())
}

/// Where new runs get their design: from this package, or from the project itself when that is
/// empty. Changes that were made after the installation count, unless this machine only takes packages.
pub fn in_use(root: &Path) -> Result<String> {
    let Some(i) = installed(root)? else { return Ok(String::new()) };
    if i.copying || ir::defaults::deploy_only() {
        return Ok(i.name);
    }
    // Without its package, the files of the project are all there is.
    Ok(if changed(root, &i.name).is_ok_and(|c| c.is_empty()) { i.name } else { String::new() })
}

/// Keep the design of the project as it is now, for the runs that began with it.
pub fn keep_before(root: &Path) -> Result<String> {
    let name = format!("{BEFORE}{}", Local::now().format("%Y%m%d%H%M%S%3f"));
    let to = release_folder(root, &name);
    fs::create_dir_all(&to)?;
    let now = files::collect(root)?;
    now.files.iter().try_for_each(|(path, f)| write(&to.join(path), f))?;
    for l in &now.left_out {
        let to = to.join(&l.file);
        fs::create_dir_all(to.parent().context("no folder")?)?;
        fs::copy(root.join(&l.file), &to).with_context(|| format!("cannot copy {}", l.file))?;
    }
    Ok(name)
}

/// Take away what [`keep_before`] kept, once no run needs it.
pub fn forget_before(root: &Path, needed: &[String]) -> Result<()> {
    for e in fs::read_dir(releases(root)).into_iter().flatten() {
        let e = e?;
        let name = e.file_name().to_string_lossy().into_owned();
        if name.starts_with(BEFORE) && !needed.contains(&name) {
            fs::remove_dir_all(e.path())?;
        }
    }
    Ok(())
}

/// All files of the package are in the project.
pub fn copied(root: &Path) -> Result<()> {
    let now = installed(root)?.context("no package was installed")?;
    write_now(root, &Installed { copying: false, ..now })
}

fn write_now(root: &Path, i: &Installed) -> Result<()> {
    write(&releases(root).join(NOW), &files::File { bytes: serde_json::to_vec_pretty(i)?, program: false })
}

/// Undo [`switch`], when the rest of an installation failed.
pub fn switch_back(root: &Path, before: Option<&Installed>) -> Result<()> {
    let path = releases(root).join(NOW);
    match before {
        Some(b) => write_now(root, b),
        None => fs::remove_file(&path).with_context(|| format!("cannot take away '{}'", path.display())),
    }
}

/// From now on, new runs work with this package. [`copied`] follows when the project has its files.
pub fn switch(root: &Path, info: &Info) -> Result<()> {
    let at = Local::now().fixed_offset();
    let mut log = installed(root)?.map(|i| i.log).unwrap_or_default();
    log.push(Step { name: info.name.clone(), at });
    let now = Installed { name: info.name.clone(), fingerprint: info.fingerprint.clone(), at, copying: true, log };
    write_now(root, &now)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{About, How, Store};

    fn design(root: &Path, text: &str) {
        fs::create_dir_all(root.join("pipelines")).unwrap();
        fs::write(root.join("pipelines/a.pipe.md"), text).unwrap();
        fs::write(root.join("clearpipe.toml"), "").unwrap();
    }

    fn package(root: &Path, name: &str) -> Package {
        let s = Store::open(root).unwrap();
        s.record(&How::Page).unwrap();
        s.name_version(&s.latest().unwrap().unwrap(), name, &About { note: "first".into(), ..About::default() }).unwrap();
        let b = s.baseline(name).unwrap();
        Package::new("p", name, b.at, b.about, s.files(&b.id).unwrap())
    }

    #[test]
    fn a_baseline_never_changes() {
        let d = tempfile::tempdir().unwrap();
        design(d.path(), "# A\n");
        let p = package(d.path(), "v1");
        design(d.path(), "# B\n");
        let s = Store::open(d.path()).unwrap();
        s.record(&How::Page).unwrap();
        let id = s.latest().unwrap().unwrap();
        for bad in ["v1", "V1", "", "../x", "a b", ".x", "a..b", "x.lock", "_before"] {
            assert!(s.name_version(&id, bad, &About::default()).is_err(), "{bad}");
        }
        let b = s.baseline("v1").unwrap();
        assert_eq!((b.about.note.as_str(), s.files(&b.id).unwrap()), ("first", p.files));
    }

    #[test]
    fn a_package_arrives_as_it_was_made_or_not_at_all() {
        let d = tempfile::tempdir().unwrap();
        design(d.path(), "# A\n");
        let p = package(d.path(), "v1");
        let bytes = p.write().unwrap();
        assert_eq!(bytes, p.write().unwrap());
        assert_eq!(Package::read(&bytes).unwrap(), p);
        assert!(Package::read(b"no").is_err() && Package::read(&bytes[..bytes.len() - 9]).is_err());

        let with = |change: &dyn Fn(&mut Package)| {
            let mut p = p.clone();
            change(&mut p);
            Package::read(&p.write().unwrap()).unwrap_err().to_string()
        };
        let file = |t: &str| files::File { bytes: t.into(), program: false };
        assert!(with(&|p| _ = p.files.insert("pipelines/a.pipe.md".into(), file("# X\n"))).contains("is not as it was"));
        assert!(with(&|p| _ = p.files.insert("pipelines/b.pipe.md".into(), file("# X\n"))).contains("does not belong"));
        assert!(with(&|p| _ = p.files.remove("pipelines/a.pipe.md")).contains("is missing"));
        assert!(with(&|p| p.info.name = "../v1".into()).contains("cannot be the name"));
        for path in ["../evil.pipe.md", "data/a.csv", "/etc/x", ".clearpipe/x"] {
            let mut q = p.clone();
            q.files.insert(path.into(), file("x"));
            let q = Package::new("p", "v1", p.info.made_at, About::default(), q.files);
            assert!(Package::read(&q.write().unwrap()).is_err(), "{path}");
        }
    }

    #[test]
    fn installed_packages_stay_and_are_checked() {
        let (dev, prod) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        design(dev.path(), "# A\n");
        let one = package(dev.path(), "v1");
        design(dev.path(), "# B\n");
        let two = package(dev.path(), "v2");
        let root = prod.path();
        design(root, "# before\n");
        assert_eq!(installed(root).unwrap(), None);
        let before = keep_before(root).unwrap();
        for p in [&one, &two, &one] {
            keep(root, p).unwrap();
            switch(root, &p.info).unwrap();
        }
        let now = installed(root).unwrap().unwrap();
        assert_eq!((now.name.as_str(), now.log.iter().map(|s| s.name.as_str()).collect::<Vec<_>>()), ("v1", vec!["v1", "v2", "v1"]));
        assert_eq!(kept(root).unwrap().len(), 2, "without the design from before");
        assert_eq!(fs::read_to_string(release_folder(root, &before).join("pipelines/a.pipe.md")).unwrap(), "# before\n");
        assert_eq!(ir::project_of(&release_folder(root, "v1")), root);
        assert_eq!(kept_package(root, "v2").unwrap().files, two.files);
        // The files of the project count once they are complete and somebody changed them.
        assert_eq!(in_use(root).unwrap(), "v1", "still being copied");
        copied(root).unwrap();
        assert_eq!((in_use(root).unwrap(), changed(root, "v1").unwrap()), (String::new(), vec!["pipelines/a.pipe.md".to_string()]));
        design(root, "# A\n");
        assert_eq!(in_use(root).unwrap(), "v1");
        fs::write(root.join("connections.toml"), "[prod.a]\npassword = \"hunter2hunter2\"\n").unwrap();
        assert_eq!(in_use(root).unwrap(), "", "a file that has no version counts too");
        let with_it = keep_before(root).unwrap();
        assert!(release_folder(root, &with_it).join("connections.toml").exists());
        forget_before(root, &[with_it.clone()]).unwrap();
        assert!(!release_folder(root, &before).exists() && release_folder(root, &with_it).exists());

        let other = Package::new("p", "v2", two.info.made_at, About::default(), one.files.clone());
        assert!(keep(root, &other).unwrap_err().to_string().contains("never changes"));
        fs::write(release_folder(root, "v2").join("pipelines/a.pipe.md"), "# touched\n").unwrap();
        assert!(kept_package(root, "v2").is_err());
        keep(root, &two).unwrap();
        assert_eq!(kept_package(root, "v2").unwrap().files, two.files, "mended by the file");
    }
}
