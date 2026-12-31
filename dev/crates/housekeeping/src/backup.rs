//! One zip file with everything that cannot be made again: key maps, dimensions, what was sent, the
//! record of the schedules and services, the design with its history, and the accounts.
//!
//! The databases are copied first and the data after them. So the data can only be newer than the
//! record: a run that counts as not done is done again and gives the same, while a run that counts
//! as done can never lack its keys.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use anyhow::{bail, ensure, Context, Result};
use chrono::{DateTime, FixedOffset, Local};
use engine::dimension;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use zip::write::SimpleFileOptions;
use zip::{CompressionMethod, ZipArchive, ZipWriter};

use crate::{disk, plain, size_text, turn, Place, Status};

/// What a backup says about itself; the last file in it.
pub const ABOUT: &str = "backup.json";
pub(crate) const FORMAT: u32 = 1;
/// As long as a run waits for another one that uses the same dimension.
const MOST_WAIT: Duration = Duration::from_secs(3600);
/// The inputs of a dimension that every backup has.
const NEWEST_INPUTS: usize = 3;
/// Files next to the design that are not part of it.
const BESIDE: [&str; 4] = [".gitignore", "AGENTS.md", "CLAUDE.md", "README.md"];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct About {
    pub format: u32,
    /// The ClearPipe that made it.
    pub version: String,
    pub made_at: DateTime<FixedOffset>,
    pub project: String,
    /// Which copy of the project.
    pub id: String,
    pub root: PathBuf,
    pub env: String,
    /// Made by itself, so that it is also deleted by itself.
    pub automatic: bool,
    /// With all saved inputs of dimensions and all datasets.
    pub all: bool,
    /// What lies outside the project: `outside/0` in the backup is the first, and so on.
    pub outside: Vec<Outside>,
    /// The state file of the schedules, as named in the backup.
    pub state_file: Option<String>,
    pub schedules_on: Vec<String>,
    pub services_on: Vec<String>,
    /// What had to be left out, and why.
    pub left_out: Vec<String>,
    pub files: BTreeMap<String, Entry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Outside {
    pub path: PathBuf,
    /// One file, not a folder.
    pub file: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Entry {
    pub size: u64,
    pub sha256: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub program: bool,
}

#[derive(Debug)]
pub struct Made {
    pub file: PathBuf,
    pub bytes: u64,
    pub about: About,
    /// Older automatic backups that were deleted.
    pub deleted: Vec<PathBuf>,
    /// The project and the backup are lost together when this disk breaks.
    pub same_disk: bool,
}

/// Where automatic backups go.
pub fn folder(p: &Place) -> PathBuf {
    p.settings().backup_dir.clone().unwrap_or_else(|| p.home.join("backups").join(&p.name))
}

/// `to`: a folder, or the name of the new file; without it, where automatic backups go.
pub fn make(p: &Place, to: Option<&Path>, all: bool) -> Result<Made> {
    let _turn = turn(&p.root)?;
    make_now(p, to, all, false)
}

pub(crate) fn make_now(p: &Place, to: Option<&Path>, all: bool, automatic: bool) -> Result<Made> {
    let id = Status::own_id(&p.root)?;
    clear_unfinished(&p.root)?;
    if to.is_none() {
        is_connected(p)?;
    }
    let file = target(p, to)?;
    let dir = file.parent().context("the backup needs a folder")?.to_path_buf();
    clear_parts(&dir, &id);
    let root = ir::canonical(&p.root)?;
    if ir::canonical(&dir)?.starts_with(&root) {
        bail!("the backup would be inside the project itself ('{}'); choose a folder elsewhere, best on another disk", dir.display());
    }

    // First only to see whether there is room.
    let mut all_of_it = Gather::new(p);
    all_of_it.databases()?;
    all_of_it.rest(all)?;
    for d in all_of_it.dimensions.clone() {
        // One that is being published right now is counted a moment later, when it is copied.
        let _ = all_of_it.dimension(&d, all);
    }
    let databases = all_of_it.databases.iter().filter_map(|d| d.0.metadata().ok()).map(|m| m.len());
    let need = databases.chain(all_of_it.items.iter().map(Item::size)).sum::<u64>();
    if let Some(free) = disk::free(&dir).filter(|f| *f < need + need / 20) {
        bail!("there is not enough room in '{}' for another backup: it can take {}, and {} is free; nothing was written", dir.display(), size_text(need), size_text(free));
    }

    let name = file.file_name().context("the backup needs a name")?.to_string_lossy();
    let part = dir.join(format!(".{name}.{id}.part"));
    Status::change(&p.root, |s| s.writing = Some(part.clone()))?;
    let made = write(p, &part, all, automatic, id.clone()).and_then(|about| {
        check(&part, &about)?;
        ensure!(!file.exists(), "'{}' is there already", file.display());
        fs::rename(&part, &file).with_context(|| format!("cannot write '{}'", file.display()))?;
        sync_folder(&dir);
        Ok(about)
    });
    if made.is_err() {
        let _ = fs::remove_file(&part);
    }
    Status::change(&p.root, |s| s.writing = None)?;
    let about = made?;
    let bytes = file.metadata()?.len();
    let same_disk = disk::same(&p.root, &dir);
    Status::change(&p.root, |s| {
        (s.backup_at, s.backup) = (Some(Local::now()), Some(file.clone()));
        if to.is_none() {
            s.own_disk = (!same_disk).then(|| dir.clone());
        }
    })?;
    // The new one counts, also when an old one cannot be deleted.
    let deleted = if automatic { delete_old(&dir, &id, p.settings().copies).with_context(|| format!("'{}' is made and good, but", file.display()))? } else { Vec::new() };
    Ok(Made { bytes, about, deleted, same_disk, file })
}

/// What an earlier backup left that was cut off. Only called when no other one is at work.
fn clear_unfinished(root: &Path) -> Result<()> {
    if let Some(f) = Status::read(root)?.writing {
        if f.extension().is_some_and(|e| e == "part") {
            let _ = fs::remove_file(f);
        }
        Status::change(root, |s| s.writing = None)?;
    }
    Ok(())
}

/// The same in the folder of the backups. A network disk that went away kept its part, and nobody
/// could delete it then.
fn clear_parts(dir: &Path, id: &str) {
    let end = format!(".{id}.part");
    for e in fs::read_dir(dir).into_iter().flatten().flatten() {
        if e.file_name().to_string_lossy().ends_with(&end) {
            let _ = fs::remove_file(e.path());
        }
    }
}

/// The place where a disk belongs is an ordinary folder while the disk is away. A backup in it would
/// count as good, and be lost together with the project.
fn is_connected(p: &Place) -> Result<()> {
    let dir = folder(p);
    if Status::read(&p.root)?.own_disk.as_deref() != Some(&dir) {
        return Ok(());
    }
    let there = dir.ancestors().find(|d| d.is_dir()).unwrap_or(&dir);
    ensure!(!disk::same(&p.root, there), "'{}' was on another disk than the project and is not now; is its disk connected? If it is meant to be so, choose another folder", dir.display());
    Ok(())
}

fn target(p: &Place, to: Option<&Path>) -> Result<PathBuf> {
    if let Some(f) = to.filter(|f| !f.is_dir()) {
        ensure!(f.extension().is_some_and(|e| e == "zip"), "'{}' is not a folder that exists; to name the file itself, end it with .zip", f.display());
        ensure!(!f.exists(), "'{}' is there already; choose another name", f.display());
        let dir = f.parent().filter(|d| !d.as_os_str().is_empty()).unwrap_or(Path::new("."));
        ensure!(dir.is_dir(), "there is no folder '{}'", dir.display());
        return Ok(dir.join(f.file_name().context("the backup needs a name")?));
    }
    let dir = to.map_or_else(|| folder(p), Path::to_path_buf);
    // A disk that is not connected must not become a folder on this one.
    if !dir.is_dir() {
        ensure!(p.settings().backup_dir.is_none() || dir.parent().is_some_and(Path::is_dir), "there is no folder '{}'; is its disk connected?", dir.display());
        private_folder(&dir)?;
    }
    let start = format!("{}-{}-{}", p.name, p.project.settings.env, Local::now().format("%Y%m%d-%H%M"));
    let free = (1..).map(|n| dir.join(if n == 1 { format!("{start}.zip") } else { format!("{start}-{n}.zip") })).find(|f| !f.exists());
    Ok(free.expect("a free name"))
}

fn private_folder(dir: &Path) -> Result<()> {
    let mut b = fs::DirBuilder::new();
    b.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut b, 0o700);
    b.create(dir).with_context(|| format!("cannot make '{}'", dir.display()))
}

/// Not every system and network disk can do it.
fn sync_folder(dir: &Path) {
    if cfg!(unix) {
        let _ = File::open(dir).and_then(|f| f.sync_all());
    }
}

/// Only automatic backups of this same project, and never the newest `copies`.
fn delete_old(dir: &Path, id: &str, copies: usize) -> Result<Vec<PathBuf>> {
    let mut mine: Vec<(DateTime<FixedOffset>, PathBuf)> = Vec::new();
    for e in fs::read_dir(dir)?.flatten() {
        let path = e.path();
        if path.extension().is_some_and(|x| x == "zip") {
            if let Ok(a) = read_about(&path) {
                if a.automatic && a.id == id {
                    mine.push((a.made_at, path));
                }
            }
        }
    }
    mine.sort();
    let (mut gone, mut stays) = (Vec::new(), None);
    for (_, f) in mine.into_iter().rev().skip(copies) {
        match fs::remove_file(&f) {
            Ok(()) => gone.push(f),
            // The others go all the same, so that they do not become more every hour.
            Err(e) => stays = Some((f, e)),
        }
    }
    match stays {
        Some((f, e)) => Err(e).with_context(|| format!("cannot delete the old backup '{}'", f.display())),
        None => Ok(gone),
    }
}

pub(crate) fn read_about(file: &Path) -> Result<About> {
    let what = || format!("'{}' is not a backup of ClearPipe, or it is damaged", file.display());
    let mut zip = ZipArchive::new(BufReader::new(File::open(file).with_context(|| format!("cannot open '{}'", file.display()))?)).with_context(what)?;
    let mut text = String::new();
    zip.by_name(ABOUT).with_context(what)?.read_to_string(&mut text).with_context(what)?;
    let format = serde_json::from_str::<serde_json::Value>(&text).with_context(what)?["format"].as_u64().with_context(what)?;
    ensure!(format <= FORMAT.into(), "'{}' was made by a newer ClearPipe; update this one first", file.display());
    serde_json::from_str(&text).with_context(what)
}

/// Every file is there with the content it had, and nothing else is.
pub(crate) fn check(file: &Path, about: &About) -> Result<()> {
    let mut zip = ZipArchive::new(BufReader::new(File::open(file)?)).with_context(|| format!("'{}' is damaged", file.display()))?;
    ensure!(zip.len() == about.files.len() + 1, "'{}' is damaged: it has {} files, not {}", file.display(), zip.len(), about.files.len() + 1);
    for (name, e) in &about.files {
        let what = || format!("'{}' is damaged: {name}", file.display());
        let found = copy(&mut zip.by_name(name).with_context(what)?, &mut std::io::sink()).with_context(what)?;
        ensure!(found == (e.size, e.sha256.clone()), what());
    }
    Ok(())
}

/// Size and SHA-256 of what went through.
pub(crate) fn copy(from: &mut dyn Read, to: &mut dyn Write) -> std::io::Result<(u64, String)> {
    let (mut hash, mut size, mut block) = (Sha256::new(), 0, vec![0; 1 << 17]);
    loop {
        let n = match from.read(&mut block) {
            Ok(0) => return Ok((size, hex::encode(hash.finalize()))),
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        hash.update(&block[..n]);
        to.write_all(&block[..n])?;
        size += n as u64;
    }
}

// ---- what goes into it ----

enum From {
    File(PathBuf),
    /// Lines are added to it all the time: only the whole ones.
    Lines(PathBuf),
    Bytes(Vec<u8>),
}

struct Item {
    from: From,
    name: String,
    program: bool,
    /// ClearPipe deletes such files by itself, so it can be gone by now.
    may_go: bool,
}

impl Item {
    fn size(&self) -> u64 {
        match &self.from {
            From::File(p) | From::Lines(p) => p.metadata().map_or(0, |m| m.len()),
            From::Bytes(b) => b.len() as u64,
        }
    }
}

struct Gather<'a> {
    p: &'a Place,
    root: PathBuf,
    outside: Vec<Outside>,
    items: Vec<Item>,
    dimensions: Vec<PathBuf>,
    databases: Vec<(PathBuf, String)>,
    left_out: Vec<String>,
    /// Before the databases were copied.
    since: SystemTime,
}

impl<'a> Gather<'a> {
    fn new(p: &'a Place) -> Self {
        Self { p, root: plain(&p.root), outside: Vec::new(), items: Vec::new(), dimensions: Vec::new(), databases: Vec::new(), left_out: Vec::new(), since: SystemTime::now() }
    }

    /// Everything but the databases, and only the folders of the dimensions.
    fn rest(&mut self, all: bool) -> Result<()> {
        self.design()?;
        self.state()?;
        self.datasets(all)?;
        let (dimensions, unknown) = self.p.dimensions()?;
        self.left_out.extend(unknown.into_iter().map(|u| format!("the dimension of {u}: no run says where it is, so it was not looked for")));
        self.dimensions = dimensions;
        Ok(())
    }

    /// The name in the backup for a folder or file.
    fn name(&mut self, path: &Path, file: bool) -> Result<String> {
        let path = plain(path);
        let inside = match path.strip_prefix(&self.root) {
            Ok(rest) => Some(rest.to_path_buf()),
            Err(_) => ir::canonical(&path).ok().and_then(|p| Some(p.strip_prefix(ir::canonical(&self.root).ok()?).ok()?.to_path_buf())),
        };
        if let Some(rest) = inside {
            return Ok(format!("project/{}", slashes(&rest)?));
        }
        let n = match self.outside.iter().position(|o| o.path == path) {
            Some(n) => n,
            None => {
                self.outside.push(Outside { path, file });
                self.outside.len() - 1
            }
        };
        Ok(format!("outside/{n}"))
    }

    fn databases(&mut self) -> Result<()> {
        let state = self.p.project.settings.state_file.clone();
        if state.is_file() {
            let name = self.name(&state, true)?;
            self.databases.push((state, name));
        }
        let services = self.p.root.join(service::store::FILE);
        if services.is_file() {
            self.databases.push((services, format!("project/{}", service::store::FILE)));
        }
        let accounts = accounts::file_in(&self.p.home);
        if accounts.is_file() {
            self.databases.push((accounts, format!("home/{}", accounts::FILE)));
        }
        Ok(())
    }

    fn design(&mut self) -> Result<()> {
        let found = versions::collect(&self.p.root)?;
        // What a version may not hold is only named. But a file that another program has locked just
        // now would be missing without need, while older and whole backups are deleted.
        for l in &found.left_out {
            let path = self.p.root.join(&l.file);
            if fs::symlink_metadata(&path).is_ok_and(|m| m.is_file()) {
                let read = File::open(&path).and_then(|mut f| f.read(&mut [0; 1]));
                read.with_context(|| format!("cannot read '{}'", path.display()))?;
            }
        }
        self.left_out.extend(found.left_out.into_iter().map(|l| format!("{}: {}", l.file, l.why)));
        for (file, f) in found.files {
            self.items.push(Item { from: From::Bytes(f.bytes), name: format!("project/{file}"), program: f.program, may_go: false });
        }
        for file in BESIDE {
            let path = self.p.root.join(file);
            if path.is_file() {
                self.items.push(Item { from: From::File(path), name: format!("project/{file}"), program: false, may_go: true });
            }
        }
        let config = self.p.home.join("config.toml");
        if config.is_file() {
            self.items.push(Item { from: From::File(config), name: "home/config.toml".into(), program: false, may_go: true });
        }
        // What points to a version goes before the versions, so that it never points to nothing.
        let history = self.p.root.join(versions::FOLDER);
        for part in ["HEAD", "config", "packed-refs", "refs", "objects"] {
            self.walk(&history.join(part), &format!("project/{}/{part}", versions::FOLDER), &|_| Take::Must)?;
        }
        self.walk(&self.p.root.join(ir::RELEASES), &format!("project/{}", ir::RELEASES), &|_| Take::Must)
    }

    fn state(&mut self) -> Result<()> {
        for (_, dir) in self.p.environments()? {
            if !dir.is_dir() {
                continue;
            }
            let name = self.name(&dir, false)?;
            self.walk(&dir, &name, &|rest| match rest.split('/').next() {
                Some("sent") if rest.ends_with(".jsonl") => Take::Lines,
                Some("keys" | "sent") => Take::Must,
                // Rows of a comparison: they can be made again, and are deleted after a while.
                Some("compares") if rest.ends_with(".rows.parquet") => Take::Not,
                _ => Take::May,
            })?;
        }
        Ok(())
    }

    /// Those that hold what a later run goes on from, or all.
    fn datasets(&mut self, all: bool) -> Result<()> {
        let from: Vec<String> = self.p.pipelines().iter().flat_map(|(_, ir)| ir.params.iter().filter_map(|p| Some(p.from.as_ref()?.dataset.clone())).collect::<Vec<_>>()).collect();
        for (env, _) in self.p.environments()? {
            let places = engine::query::dataset_places(&self.p.project.design, &self.p.project.defaults, &env)?;
            let mut names = if all { places.names()? } else { from.clone() };
            names.sort();
            names.dedup();
            for n in names {
                let dir = places.folder(&n)?;
                if dir.is_dir() {
                    let name = self.name(&dir, false)?;
                    self.walk(&dir, &name, &|_| Take::May)?;
                }
            }
        }
        Ok(())
    }

    fn dimension(&mut self, dir: &Path, all: bool) -> Result<()> {
        let name = self.name(dir, false)?;
        let mut files = dimension::files(dir)?;
        // A day that was published just before or after the databases were copied counts there as not
        // done. It is run again, and that needs its input.
        let inputs = dimension::inputs(dir)?;
        let newest = inputs.len().saturating_sub(NEWEST_INPUTS);
        let since = |f: &Path| f.metadata().and_then(|m| m.modified()).is_ok_and(|t| t >= self.since);
        files.extend(inputs.into_values().enumerate().filter(|(n, f)| all || *n >= newest || since(f)).map(|(_, f)| f));
        for f in files {
            let rest = slashes(f.strip_prefix(dir)?)?;
            self.items.push(Item { from: From::File(f), name: format!("{name}/{rest}"), program: false, may_go: false });
        }
        Ok(())
    }

    /// The files of a folder, apart from locks and what is not finished.
    fn walk(&mut self, path: &Path, name: &str, take: &dyn Fn(&str) -> Take) -> Result<()> {
        self.walk_below(path, name, "", take)
    }

    fn walk_below(&mut self, path: &Path, name: &str, rest: &str, take: &dyn Fn(&str) -> Take) -> Result<()> {
        let kind = match fs::symlink_metadata(path) {
            Ok(m) => m.file_type(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e).with_context(|| format!("cannot read '{}'", path.display())),
        };
        // The folder that was asked for may itself be a link to another disk.
        let folder = kind.is_dir() || rest.is_empty() && path.is_dir();
        if folder {
            let mut all = Vec::new();
            for e in fs::read_dir(path).with_context(|| format!("cannot read '{}'", path.display()))? {
                all.push(e?.path());
            }
            all.sort();
            for p in all {
                let Some(n) = p.file_name().and_then(|n| n.to_str()) else {
                    self.left_out.push(format!("'{}': its name cannot be written in a backup", p.display()));
                    continue;
                };
                // A package is only good with every file it came with.
                let package = name.contains(ir::RELEASES);
                if !n.starts_with('.') && (package || !n.ends_with(".lock") && !n.ends_with(".part") && n != "_runs") {
                    let below = if rest.is_empty() { n.to_string() } else { format!("{rest}/{n}") };
                    self.walk_below(&p, &format!("{name}/{n}"), &below, take)?;
                }
            }
            return Ok(());
        }
        if !kind.is_file() {
            self.left_out.push(format!("'{}': it is a link", path.display()));
            return Ok(());
        }
        let (from, may_go) = match take(rest) {
            Take::Not => return Ok(()),
            Take::Must => (From::File(path.to_path_buf()), false),
            Take::Lines => (From::Lines(path.to_path_buf()), false),
            Take::May => (From::File(path.to_path_buf()), true),
        };
        self.items.push(Item { from, name: name.to_string(), program: is_program(path), may_go });
        Ok(())
    }
}

enum Take {
    Must,
    Lines,
    May,
    Not,
}

fn slashes(path: &Path) -> Result<String> {
    let parts: Option<Vec<&str>> = path.components().map(|c| c.as_os_str().to_str()).collect();
    Ok(parts.with_context(|| format!("the name '{}' cannot be written in a backup", path.display()))?.join("/"))
}

#[cfg(unix)]
fn is_program(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    path.metadata().is_ok_and(|m| m.permissions().mode() & 0o100 != 0)
}

#[cfg(not(unix))]
fn is_program(_: &Path) -> bool {
    false
}

// ---- writing it ----

struct Zip {
    to: ZipWriter<BufWriter<File>>,
    files: BTreeMap<String, Entry>,
}

impl Zip {
    fn add(&mut self, name: &str, from: &mut dyn Read, size: u64, program: bool) -> Result<()> {
        if self.files.contains_key(name) {
            return Ok(());
        }
        // Parquet and the versions are compressed already.
        let packed = name.ends_with(".parquet") || name.contains("/history.git/objects/");
        let how = SimpleFileOptions::default()
            .compression_method(if packed { CompressionMethod::Stored } else { CompressionMethod::Deflated })
            .unix_permissions(if program { 0o700 } else { 0o600 })
            // It can grow while it is read.
            .large_file(size > 1 << 31);
        self.to.start_file(name, how)?;
        let (size, sha256) = copy(from, &mut self.to).with_context(|| format!("cannot copy {name}"))?;
        self.files.insert(name.to_string(), Entry { size, sha256, program });
        Ok(())
    }

    fn item(&mut self, i: &Item) -> Result<()> {
        let open = |p: &Path| match File::open(p) {
            Err(e) if i.may_go && e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            f => f.map(Some).with_context(|| format!("cannot read '{}'", p.display())),
        };
        match &i.from {
            From::Bytes(b) => self.add(&i.name, &mut b.as_slice(), b.len() as u64, i.program),
            From::File(p) => {
                let Some(mut f) = open(p)? else { return Ok(()) };
                let size = f.metadata()?.len();
                self.add(&i.name, &mut f, size, i.program)
            }
            From::Lines(p) => {
                let Some(mut f) = open(p)? else { return Ok(()) };
                let size = whole_lines(&mut f)?;
                self.add(&i.name, &mut f.take(size), size, false)
            }
        }
    }
}

/// How much of the file ends with the end of a line; it is then read from its start.
fn whole_lines(f: &mut File) -> std::io::Result<u64> {
    let mut end = f.metadata()?.len();
    while end > 0 {
        let from = end.saturating_sub(4096);
        let mut block = vec![0; (end - from) as usize];
        f.seek(SeekFrom::Start(from))?;
        f.read_exact(&mut block)?;
        if let Some(n) = block.iter().rposition(|b| *b == b'\n') {
            end = from + n as u64 + 1;
            break;
        }
        end = from;
    }
    f.rewind()?;
    Ok(end)
}

fn write(p: &Place, part: &Path, all: bool, automatic: bool, id: String) -> Result<About> {
    let made_at = Local::now().fixed_offset();
    let mut o = fs::OpenOptions::new();
    o.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut o, 0o600);
    let file = o.open(part).with_context(|| format!("cannot write '{}'", part.display()))?;
    let mut zip = Zip { to: ZipWriter::new(BufWriter::new(file)), files: BTreeMap::new() };

    // The databases before anything is even listed: see at the top.
    let mut g = Gather::new(p);
    g.databases()?;
    let copies = tempfile::tempdir()?;
    let state = p.project.settings.state_file.clone();
    let (mut schedules_on, mut services_on, mut state_file) = (Vec::new(), Vec::new(), None);
    for (n, (from, name)) in g.databases.iter().enumerate() {
        let copy = copies.path().join(n.to_string());
        let db = Connection::open(from).and_then(|c| {
            c.busy_timeout(Duration::from_secs(30))?;
            c.execute("VACUUM INTO ?1", [copy.to_string_lossy()])?;
            Connection::open(&copy)
        });
        let db = db.with_context(|| format!("cannot copy '{}'", from.display()))?;
        if *from == state {
            schedules_on = names(&db, "SELECT id FROM schedules WHERE enabled = 1 ORDER BY id")?;
            state_file = Some(name.clone());
        } else if name.ends_with(service::store::FILE) {
            services_on = names(&db, "SELECT id FROM services WHERE enabled = 1 ORDER BY id")?;
        }
        drop(db);
        let mut f = File::open(&copy)?;
        let size = f.metadata()?.len();
        zip.add(name, &mut f, size, false)?;
    }

    g.rest(all)?;
    for i in std::mem::take(&mut g.items) {
        zip.item(&i)?;
    }
    for d in std::mem::take(&mut g.dimensions) {
        let held = dimension::hold(&d, MOST_WAIT)?.with_context(|| format!("a run has used the dimension '{}' for over an hour; back up again when it has ended", d.display()))?;
        g.dimension(&d, all)?;
        for i in std::mem::take(&mut g.items) {
            zip.item(&i)?;
        }
        drop(held);
    }

    let about = About {
        format: FORMAT,
        version: env!("CARGO_PKG_VERSION").to_string(),
        made_at,
        project: p.name.clone(),
        id,
        root: p.root.clone(),
        env: p.project.settings.env.clone(),
        automatic,
        all,
        outside: g.outside,
        state_file,
        schedules_on,
        services_on,
        left_out: g.left_out,
        files: zip.files,
    };
    zip.to.start_file(ABOUT, SimpleFileOptions::default().unix_permissions(0o600))?;
    zip.to.write_all(&serde_json::to_vec_pretty(&about)?)?;
    let file = zip.to.finish()?.into_inner().map_err(|e| e.into_error())?;
    file.sync_all()?;
    Ok(about)
}

fn names(db: &Connection, sql: &str) -> Result<Vec<String>> {
    let mut q = db.prepare(sql)?;
    let all = q.query_map([], |r| r.get(0))?.collect::<rusqlite::Result<_>>()?;
    Ok(all)
}
