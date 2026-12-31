//! Backup, restore, and taking old records away. By itself nothing of this happens until
//! `[housekeeping] enabled = true` stands in `clearpipe.toml`; a person can always ask for it.

pub mod auto;
pub mod backup;
pub mod clean;
mod disk;
pub mod restore;
mod status;

use std::fs::{self, File};
use std::path::{Component, Path, PathBuf};

use anyhow::{bail, Context, Result};
use chrono::NaiveDate;
use engine::dimension;
use ir::housekeeping::Housekeeping;
use scheduler::Project;

pub use status::Status;

/// A project and the machine that it is on.
pub struct Place {
    pub root: PathBuf,
    pub project: Project,
    /// The name of the project on this machine.
    pub name: String,
    /// The home folder, which need not be there.
    pub home: PathBuf,
    /// The other projects of the home folder. The logs of the programs are shared with them.
    pub others: Vec<PathBuf>,
}

impl Place {
    pub fn open(root: &Path, name: &str, home: &Path, others: Vec<PathBuf>) -> Result<Self> {
        Ok(Self { root: root.to_path_buf(), project: Project::open(root)?, name: name.to_string(), home: home.to_path_buf(), others })
    }

    pub fn settings(&self) -> &Housekeeping {
        self.project.defaults.housekeeping.of(&self.project.settings.env)
    }

    fn today(&self) -> NaiveDate {
        self.project.today_here(chrono::Utc::now().timestamp_millis())
    }

    /// Every environment that has state, and the one of this machine.
    fn environments(&self) -> Result<Vec<(String, PathBuf)>> {
        let own = ir::state_dir(&self.project.design, &self.project.settings.env)?;
        let base = own.parent().context("the state folder has no folder above it")?;
        let mut all = vec![self.project.settings.env.clone()];
        for e in fs::read_dir(base).into_iter().flatten().flatten() {
            let name = e.file_name().to_string_lossy().into_owned();
            if e.path().is_dir() && !name.starts_with(['.', '_']) {
                all.push(name);
            }
        }
        all.sort();
        all.dedup();
        Ok(all.into_iter().map(|e| (e.clone(), base.join(e))).collect())
    }

    /// The folder of every dimension that a run wrote or a pipeline names, and the nodes whose folder
    /// cannot be told.
    fn dimensions(&self) -> Result<(Vec<PathBuf>, Vec<String>)> {
        let mut found: Vec<PathBuf> = Vec::new();
        let mut add = |dir: &str| {
            let dir = self.root.join(dir.trim_start_matches("./"));
            let there = dimension::is_there(&dir);
            // The same folder can be written in several ways.
            let same = |a: &Path| a == dir || ir::canonical(a).ok().is_some_and(|a| ir::canonical(&dir).is_ok_and(|b| a == b));
            if there && !found.iter().any(|a| same(a)) {
                found.push(dir);
            }
            there
        };
        let mut known: Vec<(String, String)> = Vec::new();
        let envs = self.environments()?;
        for (_, state) in &envs {
            for r in engine::run_records(state, usize::MAX) {
                for w in r.written.iter().filter(|w| w.kind == "file" && w.connection.is_none()) {
                    if add(&w.name) {
                        known.push((r.pipeline.clone(), w.node.clone()));
                    }
                }
            }
        }
        let mut unknown = Vec::new();
        for (file, ir) in self.pipelines() {
            for s in ir.stages.values() {
                let ir::StageKind::TransformScd2 { target_uri, .. } = &s.kind else { continue };
                let mut told = known.contains(&(ir.id.clone(), s.id.clone()));
                for (env, _) in &envs {
                    let resolved = ir::resolve_params(&self.project.design, &ir.param_sets, &ir.params, env, &Default::default(), None);
                    if let Some(dir) = resolved.ok().and_then(|r| ir::expand_uri_template(target_uri, &r).ok()) {
                        told = true;
                        add(&dir);
                    }
                }
                if !told {
                    unknown.push(format!("{file}, {}: {target_uri}", s.id));
                }
            }
        }
        found.sort();
        unknown.sort();
        Ok((found, unknown))
    }

    fn pipelines(&self) -> Vec<(String, ir::PipelineIR)> {
        let mut files: Vec<PathBuf> = fs::read_dir(self.project.design.join("pipelines")).into_iter().flatten().flatten().map(|e| e.path()).collect();
        files.retain(|p| p.to_string_lossy().ends_with(".pipe.md"));
        files.sort();
        let read = |p: &PathBuf| ir::compile_pipeline(&pipemd::parse_pipe_md(&fs::read_to_string(p).ok()?).ok()?, &self.project.defaults).ok();
        ir::dataset::remember(|| files.iter().filter_map(|p| Some((p.file_name()?.to_string_lossy().into_owned(), read(p)?))).collect())
    }
}

/// Only one of backup, restore and cleaning works on a project at a time.
struct Turn(#[allow(dead_code)] File);

fn turn(root: &Path) -> Result<Turn> {
    let dir = root.join(".clearpipe");
    fs::create_dir_all(&dir).with_context(|| format!("cannot make '{}'", dir.display()))?;
    let file = File::options().create(true).truncate(false).write(true).open(dir.join("housekeeping.lock"))?;
    match file.try_lock() {
        Ok(()) => Ok(Turn(file)),
        Err(fs::TryLockError::WouldBlock) => bail!("a backup or a cleaning of this project is running already; try again when it has ended"),
        Err(fs::TryLockError::Error(e)) => Err(e).context("cannot lock .clearpipe/housekeeping.lock"),
    }
}

/// `a/../b` and `./a` as they are meant, without looking at the disk.
fn plain(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for c in path.components() {
        match c {
            Component::CurDir => {}
            Component::ParentDir => _ = out.pop(),
            c => out.push(c),
        }
    }
    out
}

/// 1.2 GB
pub fn size_text(bytes: u64) -> String {
    let mut n = bytes as f64;
    for unit in ["bytes", "KB", "MB", "GB"] {
        if n < 1000.0 {
            return if unit == "bytes" { format!("{bytes} bytes") } else { format!("{n:.1} {unit}") };
        }
        n /= 1000.0;
    }
    format!("{n:.1} TB")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_and_sizes_are_easy_to_read() {
        assert_eq!(plain(Path::new("/a/./b/../c")), Path::new("/a/c"));
        assert_eq!([0, 999, 1500, 2_500_000, 7_000_000_000_000].map(size_text), ["0 bytes", "999 bytes", "1.5 KB", "2.5 MB", "7.0 TB"]);
    }
}
