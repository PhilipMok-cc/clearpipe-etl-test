use std::fs;
use std::path::Path;
use std::time::SystemTime;

use anyhow::{bail, Context, Result};
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::prelude::{ParquetReadOptions, SessionContext};

#[derive(Debug, Clone)]
pub struct CompactReport {
    pub input_files: usize,
    pub output_rows: usize,
    pub output_path: String,
}

#[derive(Debug, Clone)]
pub struct VacuumReport {
    pub removed_dirs: usize,
    pub kept_dirs: usize,
}

/// Merge all `*.parquet` files inside `dir` into a single compacted Parquet file at `output_file`.
pub async fn compact_parquet_dir(dir: &Path, output_file: &Path) -> Result<CompactReport> {
    if !dir.is_dir() {
        bail!("compact source '{}' is not a directory", dir.display());
    }
    let mut parquet_files = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let p = entry.path();
        if p.is_file()
            && p.extension()
                .and_then(|e| e.to_str())
                .map(|e| e.eq_ignore_ascii_case("parquet"))
                .unwrap_or(false)
        {
            if let Ok(canon_out) = output_file.canonicalize() {
                if let Ok(canon_p) = p.canonicalize() {
                    if canon_p == canon_out {
                        continue;
                    }
                }
            }
            parquet_files.push(p);
        }
    }
    parquet_files.sort();
    if parquet_files.is_empty() {
        bail!("no *.parquet files found under '{}'", dir.display());
    }

    if let Some(parent) = output_file.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }

    let ctx = SessionContext::new();
    let mut combined = ctx
        .read_parquet(
            parquet_files[0]
                .to_str()
                .context("non-UTF8 parquet path")?,
            ParquetReadOptions::default(),
        )
        .await?;
    for p in &parquet_files[1..] {
        let next = ctx
            .read_parquet(p.to_str().context("non-UTF8 parquet path")?, ParquetReadOptions::default())
            .await?;
        combined = combined.union(next)?;
    }
    let output_rows = combined.clone().count().await?;
    let tmp_out = output_file.with_extension("parquet.compact_tmp");
    if tmp_out.exists() {
        let _ = fs::remove_file(&tmp_out);
    }
    combined
        .write_parquet(
            tmp_out.to_str().context("non-UTF8 output path")?,
            DataFrameWriteOptions::new(),
            None,
        )
        .await?;
    if output_file.exists() {
        if output_file.is_dir() {
            fs::remove_dir_all(output_file)?;
        } else {
            fs::remove_file(output_file)?;
        }
    }
    fs::rename(&tmp_out, output_file)?;

    Ok(CompactReport {
        input_files: parquet_files.len(),
        output_rows,
        output_path: output_file.display().to_string(),
    })
}

/// Remove stale staging directories under `<out_dir>/_runs/`, keeping the newest `keep_latest`.
pub fn vacuum_staging_runs(out_dir: &Path, keep_latest: usize) -> Result<VacuumReport> {
    let runs_dir = out_dir.join("_runs");
    if !runs_dir.is_dir() {
        return Ok(VacuumReport {
            removed_dirs: 0,
            kept_dirs: 0,
        });
    }

    let mut dirs: Vec<(SystemTime, std::path::PathBuf)> = Vec::new();
    for entry in fs::read_dir(&runs_dir)? {
        let entry = entry?;
        let p = entry.path();
        if p.is_dir() {
            let mtime = entry
                .metadata()
                .and_then(|m| m.modified())
                .unwrap_or(SystemTime::UNIX_EPOCH);
            dirs.push((mtime, p));
        }
    }
    // Newest first.
    dirs.sort_by(|a, b| b.0.cmp(&a.0));

    let mut kept_dirs = 0usize;
    let mut removed_dirs = 0usize;
    for (idx, (_, path)) in dirs.into_iter().enumerate() {
        if idx < keep_latest {
            kept_dirs += 1;
        } else {
            fs::remove_dir_all(&path)
                .with_context(|| format!("failed to remove stale run dir '{}'", path.display()))?;
            removed_dirs += 1;
        }
    }

    Ok(VacuumReport {
        removed_dirs,
        kept_dirs,
    })
}
