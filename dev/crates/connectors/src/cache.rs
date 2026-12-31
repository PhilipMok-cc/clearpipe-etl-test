use std::fs;
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use anyhow::{Context, Result};
use sha2::{Digest, Sha256};

/// Local NVMe read-through cache for hot Parquet dimension snapshots.
/// Keyed by SHA-256 of `(canonical_path, byte_len, modified_nanos)`.
#[derive(Debug, Clone)]
pub struct NvmeCache {
    pub root: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheLookup {
    pub path: PathBuf,
    pub hit: bool,
}

impl NvmeCache {
    pub fn new(root: PathBuf) -> Self {
        Self { root }
    }

    /// Return the cached local Parquet path, atomically populating it on cache miss.
    pub fn get_or_populate(&self, src_path: &Path) -> Result<CacheLookup> {
        fs::create_dir_all(&self.root)
            .with_context(|| format!("failed to create cache dir '{}'", self.root.display()))?;
        let canon = ir::canonical(src_path)
            .with_context(|| format!("failed to canonicalize '{}'", src_path.display()))?;
        let meta = fs::metadata(&canon)
            .with_context(|| format!("failed to stat '{}'", canon.display()))?;
        let len = meta.len();
        let mtime_ns = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_nanos())
            .unwrap_or(0);

        let mut hasher = Sha256::new();
        hasher.update(canon.to_string_lossy().as_bytes());
        hasher.update(b"|");
        hasher.update(len.to_le_bytes());
        hasher.update(mtime_ns.to_le_bytes());
        let key = hex::encode(hasher.finalize());

        let cached_path = self.root.join(format!("{key}.parquet"));
        if cached_path.exists() {
            return Ok(CacheLookup {
                path: cached_path,
                hit: true,
            });
        }

        let tmp_path = self.root.join(format!("{key}.parquet.tmp"));
        fs::copy(&canon, &tmp_path).with_context(|| {
            format!(
                "failed to populate NVMe cache '{}' -> '{}'",
                canon.display(),
                tmp_path.display()
            )
        })?;
        fs::rename(&tmp_path, &cached_path)?;

        Ok(CacheLookup {
            path: cached_path,
            hit: false,
        })
    }

    /// Return `(entry_count, total_bytes)` currently stored in the cache directory.
    pub fn stats(&self) -> Result<(usize, u64)> {
        if !self.root.is_dir() {
            return Ok((0, 0));
        }
        let mut count = 0usize;
        let mut bytes = 0u64;
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            let p = entry.path();
            if p.is_file()
                && p.extension()
                    .and_then(|e| e.to_str())
                    .map(|e| e == "parquet")
                    .unwrap_or(false)
            {
                count += 1;
                bytes += entry.metadata().map(|m| m.len()).unwrap_or(0);
            }
        }
        Ok((count, bytes))
    }
}
