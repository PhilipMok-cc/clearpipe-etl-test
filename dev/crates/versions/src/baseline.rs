//! Versions that people gave a name to. A baseline is a tag of git: it never moves.

use std::collections::BTreeMap;

use anyhow::{bail, Context, Result};
use chrono::{DateTime, FixedOffset};
use git2::ErrorCode;
use serde::{Deserialize, Serialize};

use crate::files::File;
use crate::store::Store;

/// What is known about a baseline besides its files.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct About {
    #[serde(default)]
    pub note: String,
    /// The version of ClearPipe that checked it.
    pub program: String,
    pub pipelines: usize,
    pub tests: usize,
    /// The environment variables that it needs where it runs.
    pub needs: Vec<Need>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Need {
    pub name: String,
    /// The environment that needs it; empty for all.
    pub env: String,
    /// What it is for.
    pub what: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct Baseline {
    pub name: String,
    /// The version that got the name.
    pub id: String,
    pub at: DateTime<FixedOffset>,
    #[serde(flatten)]
    pub about: About,
}

/// It becomes the name of a file and of a folder on any system.
pub fn check_name(name: &str) -> Result<()> {
    let good = |c: char| c.is_ascii_alphanumeric() || "._-".contains(c);
    let fine = name.starts_with(|c: char| c.is_ascii_alphanumeric()) && name.chars().all(good) && name.len() <= 60 && !name.contains("..") && !name.ends_with('.') && !name.to_ascii_lowercase().ends_with(".lock");
    if !fine {
        bail!("\"{name}\" cannot be the name of a baseline; use letters, digits, . _ and -, such as v1.2");
    }
    Ok(())
}

impl Store {
    /// The newest first.
    pub fn baselines(&self) -> Result<Vec<Baseline>> {
        let mut all = Vec::new();
        for r in self.repo.references_glob("refs/tags/*")? {
            let Ok(tag) = r?.peel_to_tag() else { continue };
            let when = tag.tagger().context("a baseline without a time")?.when();
            let zone = FixedOffset::east_opt(when.offset_minutes() * 60).context("zone")?;
            all.push(Baseline {
                name: tag.name().unwrap_or_default().to_string(),
                id: tag.target_id().to_string(),
                at: DateTime::from_timestamp(when.seconds(), 0).context("time")?.with_timezone(&zone),
                about: serde_json::from_str(tag.message().ok().flatten().unwrap_or_default()).unwrap_or_default(),
            });
        }
        all.sort_by(|a, b| b.at.cmp(&a.at).then_with(|| b.name.cmp(&a.name)));
        Ok(all)
    }

    pub fn baseline(&self, name: &str) -> Result<Baseline> {
        self.baselines()?.into_iter().find(|b| b.name == name).with_context(|| format!("there is no baseline \"{name}\""))
    }

    /// An error when a baseline cannot get this name.
    pub fn is_free(&self, name: &str) -> Result<()> {
        check_name(name)?;
        // Some systems do not tell V1 from v1.
        if let Some(b) = self.baselines()?.iter().find(|b| b.name.eq_ignore_ascii_case(name)) {
            bail!("there is a baseline \"{}\" already, and a baseline never changes; choose another name", b.name);
        }
        Ok(())
    }

    /// Give a version a name for good.
    pub fn name_version(&self, id: &str, name: &str, about: &About) -> Result<()> {
        self.is_free(name)?;
        let commit = self.commit(id)?;
        match self.repo.tag(name, commit.as_object(), &crate::store::who(self.by.as_deref())?, &serde_json::to_string_pretty(about)?, false) {
            Err(e) if e.code() == ErrorCode::Exists => bail!("there is a baseline \"{name}\" already"),
            done => done.map(|_| ()).context("cannot make the baseline"),
        }
    }

    /// All files of a version.
    pub fn files(&self, id: &str) -> Result<BTreeMap<String, File>> {
        self.paths(id)?.into_keys().map(|p| Ok((p.clone(), self.file(id, &p)?.with_context(|| format!("cannot read {p}"))?))).collect()
    }
}
