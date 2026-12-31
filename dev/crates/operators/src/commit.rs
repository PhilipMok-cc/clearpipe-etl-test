use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock, PoisonError};

use anyhow::{bail, Context, Result};
use chrono::Utc;
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::owner;

fn owners() -> &'static Mutex<HashMap<PathBuf, File>> {
    static HELD: OnceLock<Mutex<HashMap<PathBuf, File>>> = OnceLock::new();
    HELD.get_or_init(Mutex::default)
}

#[derive(Debug, Clone)]
pub struct StagingArtifact {
    pub stage_id: String,
    pub target_uri: String,
    pub staging_path: PathBuf,
    pub rows: u64,
}

#[derive(Debug, Serialize)]
struct ManifestEntry {
    stage_id: String,
    target_path: String,
    rows: u64,
}

#[derive(Debug, Serialize)]
struct CommitManifest {
    run_id: String,
    attempt_id: u64,
    epoch: u64,
    committed_at: String,
    files: Vec<ManifestEntry>,
}

#[derive(Debug, Clone, Serialize)]
pub struct AuditBundleParam {
    pub name: String,
    pub value: String,
    pub source: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct AuditBundleContract {
    pub id: String,
    pub passed: bool,
    pub message: String,
}

/// One database table written by the run.
#[derive(Debug, Clone, Serialize)]
pub struct AuditBundleTable {
    pub stage_id: String,
    pub target: String,
    pub mode: String,
    /// The load method that was picked, such as `COPY`.
    pub method: String,
    pub rows: u64,
}

#[derive(Debug, Clone)]
pub struct AuditBundleInput {
    pub pipeline_id: String,
    pub pipeline_version: String,
    pub run_id: String,
    pub attempt_id: u64,
    pub epoch: u64,
    pub git_commit: String,
    pub binary_version: String,
    pub params: Vec<AuditBundleParam>,
    /// What the run read: files and tables.
    pub inputs: serde_json::Value,
    pub artifacts: Vec<StagingArtifact>,
    pub tables: Vec<AuditBundleTable>,
    pub contracts: Vec<AuditBundleContract>,
    pub pii_tainted_stages: HashMap<String, Vec<String>>,
}

#[derive(Debug, Serialize)]
struct SignedArtifactEntry {
    stage_id: String,
    target_path: String,
    rows: u64,
    sha256: String,
}

#[derive(Debug, Serialize)]
struct AuditBundlePayload {
    pipeline_id: String,
    pipeline_version: String,
    run_id: String,
    attempt_id: u64,
    epoch: u64,
    git_commit: String,
    binary_version: String,
    committed_at: String,
    params: Vec<AuditBundleParam>,
    inputs: serde_json::Value,
    artifacts: Vec<SignedArtifactEntry>,
    tables: Vec<AuditBundleTable>,
    contracts: Vec<AuditBundleContract>,
    pii_tainted_stages: HashMap<String, Vec<String>>,
}

#[derive(Debug, Serialize)]
struct SignedAuditBundle {
    payload: AuditBundlePayload,
    bundle_signature: String,
}

/// Write the Audit Bundle JSON (`_audit_<run_id>.json`) atomically.
///
/// `bundle_signature` is a plain SHA-256 of the payload: it detects accidental damage, but anyone
/// who edits the payload can recompute it. It is not a cryptographic signature.
pub fn write_signed_audit_bundle(out_dir: &Path, input: &AuditBundleInput) -> Result<PathBuf> {
    fs::create_dir_all(out_dir)?;
    let mut signed_artifacts = Vec::with_capacity(input.artifacts.len());
    for art in &input.artifacts {
        // A file that went to a server is still here; a local one has moved to its target.
        let here = if art.staging_path.exists() { &art.staging_path } else { Path::new(&art.target_uri) };
        let hash = sha256_file_if_exists(here);
        signed_artifacts.push(SignedArtifactEntry {
            stage_id: art.stage_id.clone(),
            target_path: art.target_uri.clone(),
            rows: art.rows,
            sha256: hash,
        });
    }

    let payload = AuditBundlePayload {
        pipeline_id: input.pipeline_id.clone(),
        pipeline_version: input.pipeline_version.clone(),
        run_id: input.run_id.clone(),
        attempt_id: input.attempt_id,
        epoch: input.epoch,
        git_commit: input.git_commit.clone(),
        binary_version: input.binary_version.clone(),
        committed_at: Utc::now().to_rfc3339(),
        params: input.params.clone(),
        inputs: input.inputs.clone(),
        artifacts: signed_artifacts,
        tables: input.tables.clone(),
        contracts: input.contracts.clone(),
        pii_tainted_stages: input.pii_tainted_stages.clone(),
    };

    let canonical_payload = serde_json::to_string(&payload)?;
    let sig_digest = Sha256::digest(canonical_payload.as_bytes());
    let bundle_signature = hex::encode(sig_digest);

    let bundle = SignedAuditBundle {
        payload,
        bundle_signature,
    };
    let json = serde_json::to_string_pretty(&bundle)?;
    let tmp_path = out_dir.join(format!("_audit_{}.json.tmp", input.run_id));
    let final_path = out_dir.join(format!("_audit_{}.json", input.run_id));
    fs::write(&tmp_path, json)?;
    fs::rename(&tmp_path, &final_path)?;
    Ok(final_path)
}

fn sha256_file_if_exists(path: &Path) -> String {
    let Ok(mut f) = File::open(path) else {
        return "missing".to_string();
    };
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 8192];
    loop {
        match f.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => hasher.update(&buf[..n]),
            Err(_) => return "unreadable".to_string(),
        }
    }
    hex::encode(hasher.finalize())
}

/// `path` in the way that is equal for all names of one file: Windows and macOS take `A.csv` for
/// `a.csv`, and Windows takes `\\` and `/` for the same.
fn same_file(path: &str) -> String {
    let path = if cfg!(windows) { path.replace('\\', "/") } else { path.to_string() };
    if cfg!(any(windows, target_os = "macos")) { path.to_lowercase() } else { path }
}

/// Windows would write `a:b.csv` into a part of the file `a` that nobody sees, and refuses the others
/// with a message that does not say why.
fn check_name(name: &str) -> Result<()> {
    if name.contains(['<', '>', ':', '"', '|', '?', '*']) || name.ends_with([' ', '.']) {
        bail!("'{name}' cannot be the name of a file on Windows: leave out < > : \" | ? * and a space or point at the end");
    }
    Ok(())
}

/// What to do when another program, such as Excel, keeps the file from being replaced.
fn held(target: &Path, e: std::io::Error) -> anyhow::Error {
    // Sharing violation, lock violation.
    let open = cfg!(windows) && matches!(e.raw_os_error(), Some(32 | 33));
    let e = anyhow::Error::from(e);
    if open {
        return e.context(format!("'{}' is open in another program, such as Excel; close it there and run again", target.display()));
    }
    e
}

/// Compute an isolated staging path `<parent>/_runs/{run_id}_{attempt_id}/<filename>`
/// so crashed writes never corrupt the live target dataset.
pub fn prepare_staging_path(target_uri: &str, run_id: &str, attempt_id: u64) -> Result<PathBuf> {
    let target = Path::new(target_uri);
    let parent = target.parent().unwrap_or_else(|| Path::new("."));
    let filename = target
        .file_name()
        .context("sink target URI missing filename")?;
    if cfg!(windows) {
        check_name(&filename.to_string_lossy())?;
    }
    let staging_dir = staging_folder(parent, run_id, attempt_id);
    fs::create_dir_all(&staging_dir)
        .with_context(|| format!("failed to create staging dir '{}'", staging_dir.display()))?;
    let mut held = owners().lock().unwrap_or_else(PoisonError::into_inner);
    if !held.contains_key(&staging_dir) {
        if let Some(lock) = owner::own(&staging_dir) {
            held.insert(staging_dir.clone(), lock);
        }
    }
    Ok(staging_dir.join(filename))
}

/// Multi-sink publish barrier: called ONLY after all sinks finished writing to staging AND all
/// production reconciliation contracts passed.
///
/// Every target is replaced by a rename. If any step fails, targets already replaced are put
/// back, so an error never leaves a mix of old and new outputs. A power loss in the middle of
/// the renames can still do so; the previous files then remain under `_runs/`.
pub fn publish_staging_barrier(
    artifacts: &[StagingArtifact],
    run_id: &str,
    attempt_id: u64,
) -> Result<Vec<PathBuf>> {
    let mut seen = HashSet::new();
    for art in artifacts {
        if !seen.insert(same_file(&art.target_uri)) {
            bail!("two outputs publish to the same path '{}'", art.target_uri);
        }
        if !art.staging_path.exists() {
            bail!("staged output '{}' is missing", art.staging_path.display());
        }
    }

    let mut done: Vec<Published> = Vec::with_capacity(artifacts.len());
    for art in artifacts {
        let target = PathBuf::from(&art.target_uri);
        match swap_in(&art.staging_path, &target) {
            Ok(backup) => {
                let mine = stamp(&target);
                done.push((target, backup, mine));
            }
            Err(e) => {
                put_back(done);
                return Err(e.context("publish failed; earlier outputs were put back"));
            }
        }
    }

    let mut dirs: Vec<PathBuf> = Vec::new();
    for (target, ..) in &done {
        let dir = target.parent().unwrap_or(Path::new("")).to_path_buf();
        if !dirs.contains(&dir) {
            dirs.push(dir);
        }
    }
    let manifest = CommitManifest {
        run_id: run_id.to_string(),
        attempt_id,
        epoch: attempt_id,
        committed_at: Utc::now().to_rfc3339(),
        files: artifacts
            .iter()
            .map(|art| ManifestEntry {
                stage_id: art.stage_id.clone(),
                target_path: art.target_uri.clone(),
                rows: art.rows,
            })
            .collect(),
    };
    let manifest_json = serde_json::to_string_pretty(&manifest)?;
    for dir in &dirs {
        let manifest_tmp = dir.join(format!("_manifest.json.{run_id}.tmp"));
        fs::write(&manifest_tmp, &manifest_json)?;
        fs::rename(&manifest_tmp, dir.join("_manifest.json"))?;
    }
    // The folder written last goes first: as long as it is there, the publish counts as unfinished.
    for dir in dirs.iter().rev() {
        discard_staging(dir, run_id, attempt_id);
    }

    Ok(done.into_iter().map(|(t, ..)| t).collect())
}

/// Best-effort removal of this run's staging directory under `dir`.
pub fn discard_staging(dir: &Path, run_id: &str, attempt_id: u64) {
    let folder = staging_folder(dir, run_id, attempt_id);
    release_staging(&folder);
    let _ = fs::remove_dir_all(folder);
}

/// Release the ownership lock held for `folder`, if this process holds one.
pub fn release_staging(folder: &Path) {
    owners().lock().unwrap_or_else(PoisonError::into_inner).remove(folder);
}

/// Clean abandoned staging folders under `<dir>/_runs/*` for each output folder in `dirs`.
///
/// An abandoned folder without any `*.previous` file is deleted. One that holds `.previous`
/// files (or belongs to the same run as one that does) was cut off while publishing and is kept
/// and returned.
pub fn sweep_staging(dirs: &[PathBuf]) -> Vec<PathBuf> {
    let mut seen_dirs = HashSet::new();
    let mut candidates: Vec<(PathBuf, OsString, bool)> = Vec::new();
    for dir in dirs {
        if !seen_dirs.insert(dir.as_path()) {
            continue;
        }
        let Ok(entries) = fs::read_dir(dir.join("_runs")) else { continue };
        for entry in entries.flatten() {
            if !entry.file_type().is_ok_and(|t| t.is_dir()) {
                continue;
            }
            let folder = entry.path();
            if !owner::abandoned(&folder) {
                continue;
            }
            match has_previous(&folder) {
                Some(prev) => candidates.push((folder, entry.file_name(), prev)),
                None => continue,
            }
        }
    }
    let cut_runs: HashSet<OsString> = candidates
        .iter()
        .filter(|(_, _, prev)| *prev)
        .map(|(_, run, _)| run.clone())
        .collect();
    let mut kept = Vec::new();
    for (folder, run, prev) in candidates {
        if prev || cut_runs.contains(&run) {
            kept.push(folder);
        } else {
            let _ = fs::remove_dir_all(&folder);
        }
    }
    kept.sort();
    kept
}

fn has_previous(folder: &Path) -> Option<bool> {
    let entries = fs::read_dir(folder).ok()?;
    for entry in entries {
        let entry = entry.ok()?;
        if entry.path().extension().is_some_and(|e| e == "previous") {
            return Some(true);
        }
    }
    Some(false)
}

pub fn staging_folder(dir: &Path, run_id: &str, attempt_id: u64) -> PathBuf {
    dir.join("_runs").join(format!("{run_id}_{attempt_id}"))
}

/// Tells a file from another one with the same name.
type Stamp = (u64, std::time::SystemTime);

fn stamp(path: &Path) -> Option<Stamp> {
    let m = fs::metadata(path).ok()?;
    Some((m.len(), m.modified().ok()?))
}

/// A target that this run replaced, where the file from before is, and what the new one looks like.
type Published = (PathBuf, Option<PathBuf>, Option<Stamp>);

/// Undo what was published, the last one first.
fn put_back(done: Vec<Published>) {
    for (target, backup, mine) in done.into_iter().rev() {
        // This machine may have been cut off or asleep, and another one has done the job meanwhile.
        // What that one published is not ours to take away.
        if stamp(&target).zip(mine).is_some_and(|(now, mine)| now != mine) {
            continue;
        }
        let _ = remove_any(&target);
        if let Some(b) = backup {
            let _ = fs::rename(&b, &target);
        }
    }
}

/// Move `staged` to `target`; an existing target is first moved next to the staged file.
fn swap_in(staged: &Path, target: &Path) -> Result<Option<PathBuf>> {
    let backup = if target.exists() {
        let mut name = staged.as_os_str().to_owned();
        name.push(".previous");
        let backup = PathBuf::from(name);
        fs::rename(target, &backup)
            .map_err(|e| held(target, e))
            .with_context(|| format!("failed to set aside '{}'", target.display()))?;
        Some(backup)
    } else {
        None
    };
    if let Err(e) = fs::rename(staged, target) {
        if let Some(b) = &backup {
            let _ = fs::rename(b, target);
        }
        return Err(e).with_context(|| {
            format!("failed to publish '{}' -> '{}'", staged.display(), target.display())
        });
    }
    Ok(backup)
}

fn remove_any(path: &Path) -> std::io::Result<()> {
    if path.is_dir() {
        fs::remove_dir_all(path)
    } else {
        fs::remove_file(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn undoing_leaves_alone_what_another_machine_has_published_since() {
        let dir = tempfile::tempdir().unwrap();
        let at = |n: &str| dir.path().join(n);
        let publish = |n: &str| {
            fs::write(at(n), "old").unwrap();
            fs::write(at("staged"), "mine").unwrap();
            let backup = at(&format!("{n}.previous"));
            fs::rename(at(n), &backup).unwrap();
            fs::rename(at("staged"), at(n)).unwrap();
            (at(n), Some(backup), stamp(&at(n)))
        };
        let done = vec![publish("a"), publish("b")];
        fs::write(at("staged"), "of another machine").unwrap();
        fs::rename(at("staged"), at("a")).unwrap();
        put_back(done);
        let read = |n: &str| fs::read_to_string(at(n)).unwrap();
        assert_eq!((read("a"), read("b")), ("of another machine".into(), "old".into()));
    }
}
