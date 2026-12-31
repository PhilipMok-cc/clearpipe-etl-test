use std::path::{Path, PathBuf};

use anyhow::{bail, Result};

#[derive(Debug, Clone, Default)]
pub struct PreflightSpec {
    pub require_done_file: bool,
    pub min_rows: Option<u64>,
}

#[derive(Debug, Clone, Default)]
pub struct CircuitBreakerSpec {
    pub max_reject_rate: Option<f64>,
    pub max_row_drop_pct: Option<f64>,
}

/// Verify source readiness (existence and optional `.done` / `_SUCCESS` trigger file)
/// before committing compute resources.
pub fn check_preflight(uri: &str, spec: &PreflightSpec) -> Result<()> {
    let path = Path::new(uri);
    if !path.exists() {
        bail!("PREFLIGHT_FAILED: source path '{uri}' does not exist");
    }
    if spec.require_done_file {
        let done_path = PathBuf::from(format!("{uri}.done"));
        let success_marker = path
            .parent()
            .map(|p| p.join("_SUCCESS"))
            .unwrap_or_else(|| PathBuf::from("_SUCCESS"));
        if !done_path.exists() && !success_marker.exists() {
            bail!(
                "PREFLIGHT_FAILED: missing trigger marker '{}' (or '{}')",
                done_path.display(),
                success_marker.display()
            );
        }
    }
    Ok(())
}

/// Enforce `preflight.min_rows` once the source row count is known.
pub fn check_min_rows(stage_id: &str, rows: u64, min_rows: Option<u64>) -> Result<()> {
    match min_rows {
        Some(min) if rows < min => {
            bail!("PREFLIGHT_FAILED [{stage_id}]: source has {rows} rows, min_rows={min}")
        }
        _ => Ok(()),
    }
}

/// Evaluate pre-publish circuit breaker thresholds against actual batch row counts.
pub fn check_circuit_breaker(
    stage_id: &str,
    valid_rows: u64,
    reject_rows: u64,
    source_rows: u64,
    spec: &CircuitBreakerSpec,
) -> Result<()> {
    if let Some(max_rej) = spec.max_reject_rate {
        let denom = valid_rows + reject_rows;
        if denom > 0 {
            let rate = reject_rows as f64 / denom as f64;
            if rate > max_rej {
                bail!(
                    "CIRCUIT_BREAKER_TRIPPED [{stage_id}]: reject_rate={rate:.4} exceeds max_reject_rate={max_rej:.4} (valid={valid_rows}, reject={reject_rows})"
                );
            }
        }
    }
    if let Some(max_drop) = spec.max_row_drop_pct {
        if source_rows > 0 {
            let dropped = source_rows.saturating_sub(valid_rows);
            let drop_pct = dropped as f64 / source_rows as f64;
            if drop_pct > max_drop {
                bail!(
                    "CIRCUIT_BREAKER_TRIPPED [{stage_id}]: row_drop_pct={drop_pct:.4} exceeds max_row_drop_pct={max_drop:.4} (source={source_rows}, valid={valid_rows})"
                );
            }
        }
    }
    Ok(())
}
