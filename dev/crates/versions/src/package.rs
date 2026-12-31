//! A baseline in one file, to be carried to another machine: a zip with the design files and
//! `package.json`, which says what they must look like.

use std::collections::BTreeMap;
use std::io::{Cursor, Read, Write};

use anyhow::{bail, ensure, Context, Result};
use chrono::{DateTime, FixedOffset};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use zip::write::SimpleFileOptions;
use zip::{ZipArchive, ZipWriter};

use crate::baseline::{check_name, About};
use crate::files::{is_design, File, LARGEST};

pub const ENDING: &str = ".clearpipe";
pub const ABOUT: &str = "package.json";
const FORMAT: u32 = 1;
/// More than any design. Something larger is not a package of ours.
const LARGEST_PACKAGE: u64 = 64 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Info {
    pub format: u32,
    pub project: String,
    /// Of the baseline.
    pub name: String,
    pub made_at: DateTime<FixedOffset>,
    #[serde(flatten)]
    pub about: About,
    /// Of all files together: two packages with the same one hold the same design.
    pub fingerprint: String,
    pub files: BTreeMap<String, Entry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub sha256: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub program: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Package {
    pub info: Info,
    pub files: BTreeMap<String, File>,
}

fn hex(bytes: impl AsRef<[u8]>) -> String {
    bytes.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

/// Equal texts have equal stamps.
pub fn stamp_of(texts: &[&str]) -> String {
    hex(Sha256::digest(texts.join("\0")))
}

pub(crate) fn entries(files: &BTreeMap<String, File>) -> BTreeMap<String, Entry> {
    files.iter().map(|(p, f)| (p.clone(), Entry { sha256: hex(Sha256::digest(&f.bytes)), program: f.program })).collect()
}

fn fingerprint(files: &BTreeMap<String, Entry>) -> String {
    let mut h = Sha256::new();
    for (path, e) in files {
        h.update([path.as_str(), "\0", &e.sha256, if e.program { "x" } else { "" }, "\n"].concat());
    }
    hex(h.finalize())
}

impl Package {
    pub fn new(project: &str, name: &str, made_at: DateTime<FixedOffset>, about: About, files: BTreeMap<String, File>) -> Self {
        let list = entries(&files);
        let info = Info { format: FORMAT, project: project.to_string(), name: name.to_string(), made_at, about, fingerprint: fingerprint(&list), files: list };
        Self { info, files }
    }

    /// The same package gives the same bytes every time.
    pub fn write(&self) -> Result<Vec<u8>> {
        let mut z = ZipWriter::new(Cursor::new(Vec::new()));
        let plain = SimpleFileOptions::default().last_modified_time(zip::DateTime::default());
        z.start_file(ABOUT, plain)?;
        z.write_all(serde_json::to_string_pretty(&self.info)?.as_bytes())?;
        for (path, f) in &self.files {
            z.start_file(path, plain.unix_permissions(if f.program { 0o755 } else { 0o644 }))?;
            z.write_all(&f.bytes)?;
        }
        Ok(z.finish()?.into_inner())
    }

    /// Read a package and check that nothing in it was changed or lost on the way.
    pub fn read(bytes: &[u8]) -> Result<Self> {
        let mut z = ZipArchive::new(Cursor::new(bytes)).ok().context("this is not a package of ClearPipe, or it is damaged")?;
        let mut left = LARGEST_PACKAGE;
        let mut take = |z: &mut ZipArchive<_>, path: &str, most: u64| -> Result<Vec<u8>> {
            let f = z.by_name(path).ok().with_context(|| format!("{path} is missing in the package"))?;
            let mut out = Vec::new();
            f.take(most.min(left) + 1).read_to_end(&mut out).ok().with_context(|| format!("the package is damaged at {path}"))?;
            ensure!(out.len() as u64 <= most.min(left), "{path} in the package is too large");
            left -= out.len() as u64;
            Ok(out)
        };
        let about = take(&mut z, ABOUT, LARGEST_PACKAGE).context("this is not a package of ClearPipe")?;
        let format = serde_json::from_slice::<serde_json::Value>(&about).ok().and_then(|v| v["format"].as_u64()).context("this is not a package of ClearPipe")?;
        ensure!(format == u64::from(FORMAT), "the package was made by a newer ClearPipe; update this one first");
        let info: Info = serde_json::from_slice(&about).context("this is not a package of ClearPipe")?;
        check_name(&info.name)?;
        if let Some(extra) = z.file_names().map(|n| n.map_or_else(|_| "a file without a name".to_string(), |n| n.into_owned())).find(|n| n != ABOUT && !info.files.contains_key(n)) {
            bail!("{extra} does not belong to the package");
        }
        let mut files = BTreeMap::new();
        for (path, e) in &info.files {
            ensure!(is_design(path), "{path} is not a file of the design");
            files.insert(path.clone(), File { bytes: take(&mut z, path, LARGEST)?, program: e.program });
        }
        let found = entries(&files);
        if let Some((path, _)) = info.files.iter().find(|(p, e)| found.get(*p) != Some(e)) {
            bail!("{path} is not as it was when the package was made; get the package again");
        }
        ensure!(fingerprint(&found) == info.fingerprint, "the package is not as it was made; get it again");
        Ok(Self { info, files })
    }

    /// The usual name of the file.
    pub fn file_name(&self) -> String {
        let project: String = self.info.project.chars().map(|c| if c.is_ascii_alphanumeric() || "_-".contains(c) { c } else { '_' }).collect();
        [project.as_str(), "-", &self.info.name, ENDING].concat()
    }
}
