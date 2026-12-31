use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Once;

use anyhow::{bail, Context, Result};
use chrono::{DateTime, FixedOffset, Local};
use git2::{Commit, Delta, DiffFindOptions, DiffLineType, DiffOptions, ErrorCode, Index, IndexEntry, IndexTime, ObjectType, Oid, Patch, Repository, RepositoryInitOptions, Signature, Time, Tree};
use serde::Serialize;

use crate::files::{self, File, LeftOut};

/// Below the project.
pub const FOLDER: &str = ".clearpipe/history.git";
const HEAD: &str = "refs/heads/history";
const PLAIN: i32 = 0o100644;
const PROGRAM: i32 = 0o100755;
/// Moving nodes about saves the picture each time. Within this many seconds that is one version.
const ONE_MOVE: i64 = 30 * 60;

/// How a version came to be.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "how", content = "of", rename_all = "snake_case")]
pub enum How {
    /// The first one.
    First,
    /// Saved on a page.
    Page,
    /// The files were changed with something else.
    Outside,
    /// Put back from this version.
    Restored(String),
    /// From a package with this name.
    Installed(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum State {
    Added,
    Changed,
    Removed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Change {
    pub file: String,
    /// Its name before, when it got another one.
    pub was: Option<String>,
    pub state: State,
}

#[derive(Debug, Clone, Serialize)]
pub struct Version {
    pub id: String,
    pub before: Option<String>,
    pub at: DateTime<FixedOffset>,
    #[serde(flatten)]
    pub how: How,
    /// Whose account made it; empty when that is not known.
    pub by: String,
    pub changes: Vec<Change>,
}

/// One line of a comparison.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Line {
    /// ` `, `+`, `-`, or `…` where equal lines are left out.
    pub k: char,
    pub t: String,
}

pub struct Store {
    root: PathBuf,
    pub(crate) repo: Repository,
    pub(crate) by: Option<String>,
}

type Listed = BTreeMap<String, (Oid, i32)>;

/// Only the picture of a pipeline or schedule: where its nodes stand.
pub fn layout_only(changes: &[Change]) -> bool {
    !changes.is_empty() && changes.iter().all(|c| c.file.ends_with(".layout.json") && c.was.is_none())
}

impl Store {
    /// The versions of this project. The first call makes the place for them.
    pub fn open(root: &Path) -> Result<Self> {
        static ONCE: Once = Once::new();
        ONCE.call_once(|| {
            // The settings of git on this machine do not count here, and on a shared disk the files
            // may belong to somebody else.
            // SAFETY: called once, before anything else of the library is used.
            unsafe {
                let _ = git2::opts::set_verify_owner_validation(false);
                for level in [git2::ConfigLevel::System, git2::ConfigLevel::XDG, git2::ConfigLevel::Global] {
                    let _ = git2::opts::set_search_path(level, "/nowhere/clearpipe");
                }
            }
        });
        let dir = root.join(FOLDER);
        let repo = match Repository::open_bare(&dir) {
            Ok(r) => r,
            Err(e) if e.code() == ErrorCode::NotFound && !dir.join("objects").exists() => {
                std::fs::create_dir_all(&dir).with_context(|| format!("cannot make '{}'", dir.display()))?;
                let mut o = RepositoryInitOptions::new();
                o.bare(true).external_template(false).initial_head(HEAD)?;
                Repository::init_opts(&dir, &o).with_context(|| format!("cannot make '{}'", dir.display()))?
            }
            Err(e) => return Err(e).with_context(|| format!("cannot read the versions in '{}'", dir.display())),
        };
        Ok(Self { root: root.to_path_buf(), repo, by: None })
    }

    /// Whose work the next versions are.
    pub fn by(mut self, account: Option<String>) -> Self {
        self.by = account;
        self
    }

    fn head(&self) -> Result<Option<Commit<'_>>> {
        match self.repo.find_reference(HEAD) {
            Ok(r) => Ok(Some(r.peel_to_commit()?)),
            Err(e) if e.code() == ErrorCode::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// The latest version.
    pub fn latest(&self) -> Result<Option<String>> {
        Ok(self.head()?.map(|c| c.id().to_string()))
    }

    /// Keep the files as they are now, when they differ from the latest version. A file that
    /// cannot be kept stays in the versions as it was, and is named in the result.
    pub fn record(&self, how: &How) -> Result<Vec<LeftOut>> {
        let found = files::collect(&self.root)?;
        for _ in 0..5 {
            let last = self.head()?;
            let old = last.as_ref().map(|c| self.listed(&c.tree()?)).transpose()?.unwrap_or_default();
            if found.files.is_empty() && !old.is_empty() && found.left_out.is_empty() {
                bail!("the project has no files any more, so no version was made of it");
            }
            let mut new = Listed::new();
            for (path, f) in &found.files {
                new.insert(path.clone(), (self.repo.blob(&f.bytes)?, if f.program { PROGRAM } else { PLAIN }));
            }
            // What a machine cannot tell about programs is as it was.
            if cfg!(not(unix)) {
                new.iter_mut().for_each(|(p, n)| n.1 = old.get(p).map_or(n.1, |o| o.1));
            }
            for l in &found.left_out {
                if let Some(was) = old.get(&l.file) {
                    new.insert(l.file.clone(), *was);
                }
            }
            if last.is_some() && new == old {
                return Ok(found.left_out);
            }
            let tree = self.repo.find_tree(self.tree_of(&new)?)?;
            if self.add(last.as_ref(), &tree, how)? {
                return Ok(found.left_out);
            }
            // Somebody else has just added one.
        }
        bail!("another program keeps adding versions; try again")
    }

    /// False when `last` is no longer the latest.
    fn add(&self, last: Option<&Commit>, tree: &Tree, how: &How) -> Result<bool> {
        let how = if last.is_none() && !matches!(how, How::Installed(_)) { &How::First } else { how };
        let mut parent = last.cloned();
        let now = Local::now();
        if let Some(l) = last {
            let moved = |c: &Commit, t: &Tree| -> Result<bool> { Ok(how_of(c) == How::Page && layout_only(&self.changes(c.parent(0).ok().as_ref(), t)?)) };
            let recent = now.timestamp() - l.time().seconds() < ONE_MOVE;
            if *how == How::Page && recent && author(l) == self.by.as_deref().unwrap_or_default() && l.parent_count() == 1 && !self.has_name(l.id())? && moved(l, &l.tree()?)? && moved(l, tree)? {
                parent = Some(l.parent(0)?);
            }
        }
        let changes = self.changes(parent.as_ref(), tree)?;
        // A change from outside is nobody's: the person on the page only came after it.
        let by = self.by.as_deref().filter(|_| *how != How::Outside);
        let who = who(by)?;
        let id = match &parent {
            // Everything stands again where it stood before.
            Some(p) if changes.is_empty() => p.id(),
            _ => self.repo.commit(None, &who, &who, &message(&changes, how), tree, &parent.iter().collect::<Vec<_>>())?,
        };
        let done = match last {
            Some(l) => self.repo.reference_matching(HEAD, id, true, l.id(), "record"),
            None => self.repo.reference(HEAD, id, false, "record"),
        };
        match done {
            Ok(_) => Ok(true),
            Err(e) if [ErrorCode::Modified, ErrorCode::Exists, ErrorCode::Locked, ErrorCode::NotFound].contains(&e.code()) => {
                std::thread::sleep(std::time::Duration::from_millis(50));
                Ok(false)
            }
            Err(e) => Err(e).context("cannot keep this version"),
        }
    }

    fn has_name(&self, id: Oid) -> Result<bool> {
        for r in self.repo.references_glob("refs/tags/*")? {
            if r?.peel_to_commit().is_ok_and(|c| c.id() == id) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn tree_of(&self, files: &Listed) -> Result<Oid> {
        let mut index = Index::new()?;
        for (path, (id, mode)) in files {
            let zero = IndexTime::new(0, 0);
            index.add(&IndexEntry { ctime: zero, mtime: zero, dev: 0, ino: 0, mode: *mode as u32, uid: 0, gid: 0, file_size: 0, id: *id, flags: 0, flags_extended: 0, path: path.clone().into_bytes() })?;
        }
        Ok(index.write_tree_to(&self.repo)?)
    }

    fn listed(&self, tree: &Tree) -> Result<Listed> {
        let mut out = Listed::new();
        let mut folders = vec![(String::new(), tree.clone())];
        while let Some((at, t)) = folders.pop() {
            for e in t.iter() {
                let path = format!("{at}{}", e.name().ok().context("name")?);
                match e.kind() {
                    Some(ObjectType::Tree) => folders.push((format!("{path}/"), self.repo.find_tree(e.id())?)),
                    _ => {
                        out.insert(path, (e.id(), e.filemode()));
                    }
                }
            }
        }
        Ok(out)
    }

    fn changes(&self, old: Option<&Commit>, new: &Tree) -> Result<Vec<Change>> {
        let old = old.map(Commit::tree).transpose()?;
        let mut d = self.repo.diff_tree_to_tree(old.as_ref(), Some(new), Some(DiffOptions::new().context_lines(0)))?;
        d.find_similar(Some(DiffFindOptions::new().renames(true)))?;
        let name = |f: git2::DiffFile| f.path().map(|p| p.to_string_lossy().replace('\\', "/")).unwrap_or_default();
        Ok(d.deltas()
            .map(|x| {
                let (a, b) = (name(x.old_file()), name(x.new_file()));
                match x.status() {
                    Delta::Added => Change { file: b, was: None, state: State::Added },
                    Delta::Deleted => Change { file: a, was: None, state: State::Removed },
                    _ => Change { was: (a != b).then_some(a), file: b, state: State::Changed },
                }
            })
            .collect())
    }

    /// What differs from one version to another.
    pub fn between(&self, old: &str, new: &str) -> Result<Vec<Change>> {
        self.changes(Some(&self.commit(old)?), &self.commit(new)?.tree()?)
    }

    pub(crate) fn commit(&self, id: &str) -> Result<Commit<'_>> {
        Oid::from_str(id).and_then(|o| self.repo.find_commit(o)).ok().with_context(|| format!("there is no version {id}"))
    }

    fn version(&self, c: &Commit) -> Result<Version> {
        let parent = c.parent(0).ok();
        let t = c.time();
        let zone = FixedOffset::east_opt(t.offset_minutes() * 60).context("zone")?;
        Ok(Version {
            id: c.id().to_string(),
            before: parent.as_ref().map(|p| p.id().to_string()),
            at: DateTime::from_timestamp(t.seconds(), 0).context("time")?.with_timezone(&zone),
            how: how_of(c),
            by: author(c),
            changes: self.changes(parent.as_ref(), &c.tree()?)?,
        })
    }

    pub fn get(&self, id: &str) -> Result<Version> {
        self.version(&self.commit(id)?)
    }

    /// The versions from `from` on, or from the latest, the newest first.
    pub fn list(&self, from: Option<&str>) -> Result<impl Iterator<Item = Result<Version>> + '_> {
        let mut next = match from {
            Some(id) => Some(self.commit(id)?),
            None => self.head()?,
        };
        Ok(std::iter::from_fn(move || {
            let c = next.take()?;
            next = c.parent(0).ok();
            Some(self.version(&c))
        }))
    }

    /// The paths of a version. Equal contents have equal numbers.
    pub fn paths(&self, id: &str) -> Result<BTreeMap<String, String>> {
        Ok(self.listed(&self.commit(id)?.tree()?)?.into_iter().map(|(p, (o, mode))| (p, format!("{o}{mode}"))).collect())
    }

    /// A file of a version.
    pub fn file(&self, id: &str, path: &str) -> Result<Option<File>> {
        let tree = self.commit(id)?.tree()?;
        match tree.get_path(Path::new(path)) {
            Ok(e) => Ok(Some(File { bytes: self.repo.find_blob(e.id())?.content().to_vec(), program: e.filemode() == PROGRAM })),
            Err(e) if e.code() == ErrorCode::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    pub fn text(&self, id: &str, path: &str) -> Result<Option<String>> {
        Ok(self.file(id, path)?.map(|f| String::from_utf8_lossy(&f.bytes).into_owned()))
    }

    /// Write all files of a version below `to`.
    pub fn write_out(&self, id: &str, to: &Path) -> Result<()> {
        for path in self.paths(id)?.into_keys() {
            let f = self.file(id, &path)?.with_context(|| format!("cannot read {path}"))?;
            write(&to.join(&path), &f)?;
        }
        Ok(())
    }

    /// Put these files in place: `None` takes one away. All of it or nothing.
    pub fn put(&self, files: &BTreeMap<String, Option<File>>, how: &How) -> Result<()> {
        if let Some(bad) = files.keys().find(|f| !files::is_design(f)) {
            bail!("{bad} is not a file of the design");
        }
        // Whatever is there now can be put back again.
        let left_out = self.record(&How::Outside)?;
        if let Some(l) = left_out.iter().find(|l| files.contains_key(&l.file)) {
            bail!("{} would be lost, because no version can be made of it: {}", l.file, l.why);
        }
        let now = files::collect(&self.root)?.files;
        let mut done = Vec::new();
        let set = |path: &str, f: Option<&File>| match f {
            Some(f) => write(&self.root.join(path), f),
            None => match std::fs::remove_file(self.root.join(path)) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e).with_context(|| format!("cannot take away {path}")),
                _ => Ok(()),
            },
        };
        for (path, f) in files {
            done.push(path);
            if let Err(e) = set(path, f.as_ref()) {
                for p in done {
                    let _ = set(p, now.get(p));
                }
                return Err(e);
            }
        }
        self.record(how)?;
        Ok(())
    }

    /// Is this very file, as it is now, in the latest version?
    pub fn is_kept(&self, files: &BTreeSet<String>) -> Result<bool> {
        let Some(id) = self.latest()? else { return Ok(false) };
        for f in files {
            let now = std::fs::read(self.root.join(f)).with_context(|| format!("cannot read {f}"))?;
            if self.file(&id, f)?.is_none_or(|x| x.bytes != now) {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

pub(crate) fn write(path: &Path, f: &File) -> Result<()> {
    let folder = path.parent().context("no folder")?;
    let make = || -> std::io::Result<()> {
        std::fs::create_dir_all(folder)?;
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        let tmp = folder.join(format!(".{name}.tmp"));
        std::fs::write(&tmp, &f.bytes)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(path).or_else(|_| std::fs::metadata(&tmp))?.permissions().mode() & 0o777;
            let mode = if f.program { mode | ((mode & 0o444) >> 2) } else { mode & !0o111 };
            std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(mode))?;
        }
        std::fs::rename(&tmp, path)
    };
    make().with_context(|| format!("cannot write '{}'", path.display()))
}

const NOBODY: &str = "ClearPipe";

pub(crate) fn who(by: Option<&str>) -> Result<Signature<'static>> {
    let now = Local::now();
    Ok(Signature::new(by.unwrap_or(NOBODY), "clearpipe@localhost", &Time::new(now.timestamp(), now.offset().local_minus_utc() / 60))?)
}

fn message(changes: &[Change], how: &How) -> String {
    // For who looks with git itself.
    let one = |c: &Change| match (&c.was, c.state) {
        (Some(w), _) => ["rename", w, "to", &c.file].join(" "),
        (_, State::Added) => ["add", &c.file].join(" "),
        (_, State::Removed) => ["remove", &c.file].join(" "),
        _ => ["change", &c.file].join(" "),
    };
    let more = changes.len().saturating_sub(1);
    let head = changes.iter().find(|c| !layout_only(std::slice::from_ref(c))).or(changes.first()).map(one).unwrap_or_default() + &if more > 0 { format!(" (+{more})") } else { String::new() };
    let (how, of) = match how {
        How::First => ("first", None),
        How::Page => ("page", None),
        How::Outside => ("outside", None),
        How::Restored(id) => ("restored", Some(id)),
        How::Installed(name) => ("installed", Some(name)),
    };
    let of = of.map(|o| ["Of:", o].join(" ")).unwrap_or_default();
    [head.as_str(), "", &["How:", how].join(" "), &of].join("\n")
}

fn author(c: &Commit) -> String {
    c.author().name().ok().filter(|n| *n != NOBODY).unwrap_or_default().to_string()
}

fn how_of(c: &Commit) -> How {
    let text = c.message().unwrap_or_default();
    let get = |k: &str| text.lines().rev().find_map(|l| l.strip_prefix(k)).map(str::to_string);
    match get("How: ").as_deref() {
        Some("first") => How::First,
        Some("page") => How::Page,
        Some("restored") => How::Restored(get("Of: ").unwrap_or_default()),
        Some("installed") => How::Installed(get("Of: ").unwrap_or_default()),
        _ => How::Outside,
    }
}

/// The lines that differ, with a few equal ones around them.
pub fn diff(old: &str, new: &str) -> Result<Vec<Line>> {
    let mut o = DiffOptions::new();
    o.context_lines(3).interhunk_lines(2).force_text(true);
    let mut p = Patch::from_buffers(old.as_bytes(), None, new.as_bytes(), None, Some(&mut o))?;
    let mut out = Vec::new();
    p.print(&mut |_, _, l| {
        let k = match l.origin_value() {
            DiffLineType::HunkHeader => '…',
            DiffLineType::Context => ' ',
            DiffLineType::Addition => '+',
            DiffLineType::Deletion => '-',
            _ => return true,
        };
        let t = if k == '…' { String::new() } else { String::from_utf8_lossy(l.content()).trim_end_matches(['\n', '\r']).to_string() };
        out.push(Line { k, t });
        true
    })?;
    // Nothing is left out before the first line of the file.
    if out.first().is_some_and(|l| l.k == '…') {
        out.remove(0);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn project() -> (tempfile::TempDir, Store) {
        let d = tempfile::tempdir().unwrap();
        fs::create_dir_all(d.path().join("pipelines")).unwrap();
        fs::write(d.path().join("clearpipe.toml"), "[defaults]\n").unwrap();
        fs::write(d.path().join("pipelines/a.pipe.md"), "# A\none\ntwo\n").unwrap();
        let s = Store::open(d.path()).unwrap();
        (d, s)
    }

    fn all(s: &Store) -> Vec<Version> {
        s.list(None).unwrap().collect::<Result<_>>().unwrap()
    }

    #[test]
    fn a_version_says_whose_it_is() {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(d.path().join("pipelines")).unwrap();
        let write = |n: usize| std::fs::write(d.path().join("pipelines/a.pipe.layout.json"), format!("{{\"n\":{n}}}")).unwrap();
        let save = |by: Option<&str>, how: &How| Store::open(d.path()).unwrap().by(by.map(String::from)).record(how).unwrap();
        write(0);
        save(None, &How::Page);
        // Moves of one person become one version, those of two people do not.
        for (n, by) in [(1, Some("amy")), (2, Some("amy")), (3, Some("ben")), (4, None)] {
            write(n);
            save(by, &How::Page);
        }
        write(5);
        save(Some("amy"), &How::Outside);
        let all: Vec<String> = Store::open(d.path()).unwrap().list(None).unwrap().map(|v| v.unwrap().by).collect();
        assert_eq!(all, ["", "", "ben", "amy", ""]);
    }

    #[test]
    fn every_save_is_a_version_and_can_be_put_back() {
        let (d, s) = project();
        let put = |f: &str, t: &str| fs::write(d.path().join(f), t).unwrap();
        s.record(&How::Page).unwrap();
        s.record(&How::Page).unwrap();
        assert_eq!(all(&s).len(), 1, "nothing changed, so nothing new");
        assert_eq!(all(&s)[0].how, How::First);
        put("pipelines/a.pipe.md", "# A\none\nthree\n");
        fs::create_dir_all(d.path().join("data")).unwrap();
        put("data/a.csv", "1\n");
        s.record(&How::Page).unwrap();
        fs::rename(d.path().join("pipelines/a.pipe.md"), d.path().join("pipelines/b.pipe.md")).unwrap();
        s.record(&How::Outside).unwrap();
        let v = all(&s);
        assert_eq!(v.len(), 3);
        assert_eq!(v[0].changes, [Change { file: "pipelines/b.pipe.md".into(), was: Some("pipelines/a.pipe.md".into()), state: State::Changed }]);
        assert_eq!(v[1].changes, [Change { file: "pipelines/a.pipe.md".into(), was: None, state: State::Changed }]);
        assert!(!s.paths(&v[0].id).unwrap().contains_key("data/a.csv"));

        let old = s.file(&v[2].id, "pipelines/a.pipe.md").unwrap();
        put("clearpipe.toml", "[defaults]\nretry = 1\n");
        let files = BTreeMap::from([("pipelines/a.pipe.md".to_string(), old), ("pipelines/b.pipe.md".to_string(), None)]);
        s.put(&files, &How::Restored(v[2].id.clone())).unwrap();
        assert_eq!(fs::read_to_string(d.path().join("pipelines/a.pipe.md")).unwrap(), "# A\none\ntwo\n");
        assert!(!d.path().join("pipelines/b.pipe.md").exists());
        let now = all(&s);
        assert_eq!((now.len(), &now[0].how), (5, &How::Restored(v[2].id.clone())), "the change that was not kept yet came first");
        let outside = BTreeMap::from([("data/a.csv".to_string(), None)]);
        assert!(s.put(&outside, &How::Page).is_err() && d.path().join("data/a.csv").exists());
    }

    #[test]
    fn a_project_inside_another_repository_leaves_it_alone() {
        let outer = tempfile::tempdir().unwrap();
        Repository::init(outer.path()).unwrap();
        let root = outer.path().join("p");
        fs::create_dir_all(root.join("pipelines")).unwrap();
        fs::write(root.join("pipelines/a.pipe.md"), "# A\n").unwrap();
        let before = fs::read_dir(outer.path().join(".git")).unwrap().count();
        Store::open(&root).unwrap().record(&How::Page).unwrap();
        let repo = Repository::open(outer.path()).unwrap();
        assert!(repo.is_empty().unwrap() && repo.references().unwrap().count() == 0);
        assert_eq!(fs::read_dir(outer.path().join(".git")).unwrap().count(), before);
        assert!(!root.join(".git").exists());
    }

    #[test]
    fn passwords_and_a_lost_disk_make_no_version() {
        let (d, s) = project();
        let con = d.path().join("connections.toml");
        fs::write(&con, "[dev.a]\nhost = \"h\"\n").unwrap();
        s.record(&How::Page).unwrap();
        fs::write(&con, "[dev.a]\nhost = \"h\"\npassword = \"hunter2\"\n").unwrap();
        let left = s.record(&How::Page).unwrap();
        assert!(left.len() == 1 && left[0].why.starts_with("line 3 "), "{left:?}");
        assert_eq!(all(&s).len(), 1, "the file stays as it was in the version");
        // Never written over, as there is no way back.
        let files = BTreeMap::from([("connections.toml".to_string(), None)]);
        assert!(s.put(&files, &How::Page).is_err() && con.exists());
        assert!(!s.is_kept(&BTreeSet::from(["connections.toml".to_string()])).unwrap());

        for f in ["clearpipe.toml", "connections.toml", "pipelines/a.pipe.md"] {
            fs::remove_file(d.path().join(f)).unwrap();
        }
        assert!(s.record(&How::Outside).is_err());
        assert_eq!(all(&s).len(), 1);
    }

    #[test]
    fn moving_nodes_about_is_one_version() {
        let (d, s) = project();
        let layout = d.path().join("pipelines/a.pipe.layout.json");
        fs::write(&layout, "{}").unwrap();
        s.record(&How::Page).unwrap();
        for n in 1..5 {
            fs::write(&layout, format!("{{\"x\": {n}}}")).unwrap();
            s.record(&How::Page).unwrap();
        }
        let v = all(&s);
        assert_eq!(v.len(), 2);
        assert_eq!(s.text(&v[0].id, "pipelines/a.pipe.layout.json").unwrap().unwrap(), "{\"x\": 4}");
        assert!(layout_only(&v[0].changes));
    }

    #[test]
    fn several_programs_at_once() {
        let (d, s) = project();
        s.record(&How::Page).unwrap();
        std::thread::scope(|t| {
            for n in 0..8 {
                let root = d.path();
                t.spawn(move || {
                    let s = Store::open(root).unwrap();
                    fs::write(root.join(format!("pipelines/p{n}.pipe.md")), format!("# {n}\n")).unwrap();
                    s.record(&How::Page).unwrap();
                });
            }
        });
        s.record(&How::Page).unwrap();
        assert_eq!(s.paths(&s.latest().unwrap().unwrap()).unwrap().len(), 10);
    }

    #[cfg(unix)]
    #[test]
    fn a_script_stays_a_program() {
        use std::os::unix::fs::PermissionsExt;
        let (d, s) = project();
        let f = d.path().join("scripts/run.sh");
        fs::create_dir_all(f.parent().unwrap()).unwrap();
        fs::write(&f, "#!/bin/sh\n").unwrap();
        fs::set_permissions(&f, fs::Permissions::from_mode(0o755)).unwrap();
        s.record(&How::Page).unwrap();
        let id = s.latest().unwrap().unwrap();
        fs::remove_file(&f).unwrap();
        let files = BTreeMap::from([("scripts/run.sh".to_string(), s.file(&id, "scripts/run.sh").unwrap())]);
        s.put(&files, &How::Restored(id)).unwrap();
        assert_eq!(fs::metadata(&f).unwrap().permissions().mode() & 0o777, 0o755);
    }

    #[test]
    fn lines_that_differ() {
        let l = diff("a\nb\nc\n", "a\nx\nc\n").unwrap();
        assert_eq!(l.iter().map(|l| format!("{}{}", l.k, l.t)).collect::<Vec<_>>(), [" a", "-b", "+x", " c"]);
        assert!(diff("a\n", "a\n").unwrap().is_empty());
        assert_eq!(diff("", "a\n").unwrap().len(), 1);
    }
}
