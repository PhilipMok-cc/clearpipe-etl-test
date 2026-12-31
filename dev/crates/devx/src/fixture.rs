use std::collections::HashSet;
use std::path::Path;

use anyhow::{Context, Result};
use datafusion::prelude::{CsvReadOptions, ParquetReadOptions, SessionContext};
use engine::convert::format_cell;
use operators::{apply_pii_to_batches, PiiTransformMode};

/// Capture a bounded sample of a Parquet or CSV dataset as a ready-to-paste `~~~~toml test`
/// block with an anchored native GFM Markdown table, irreversibly masking all `pii_cols`.
pub async fn capture_fixture_markdown(
    data_path: &Path,
    test_id: &str,
    target_stage: &str,
    input_alias: &str,
    limit: usize,
    pii_cols: &HashSet<String>,
) -> Result<String> {
    let ctx = SessionContext::new();
    let ext = data_path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    let p_str = data_path.to_str().context("non-UTF8 data path")?;
    let df = if ext == "csv" {
        ctx.read_csv(p_str, CsvReadOptions::new().has_header(true))
            .await?
    } else {
        ctx.read_parquet(p_str, ParquetReadOptions::default())
            .await?
    };
    let df = df.limit(0, Some(limit))?;
    let batches = df.collect().await?;
    let safe_batches = apply_pii_to_batches(&batches, pii_cols, PiiTransformMode::Mask, "")?;

    let mut out = String::new();
    out.push_str("~~~~toml test\n");
    out.push_str(&format!("id = \"{test_id}\"\n"));
    out.push_str(&format!("target = \"{target_stage}\"\n"));
    out.push_str("match_mode = \"exact\"\n");
    out.push_str("~~~~\n\n");
    out.push_str(&format!("#### Input: `{test_id}.{input_alias}`\n\n"));

    if let Some(first) = safe_batches.first() {
        let schema = first.schema();
        let headers: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
        out.push_str(&format!("| {} |\n", headers.join(" | ")));
        let seps: Vec<&str> = headers.iter().map(|_| ":---").collect();
        out.push_str(&format!("| {} |\n", seps.join(" | ")));

        let mut emitted = 0usize;
        for batch in &safe_batches {
            for r in 0..batch.num_rows() {
                if emitted >= limit {
                    break;
                }
                let cells: Vec<String> = (0..batch.num_columns())
                    .map(|c| {
                        let v = format_cell(batch.column(c), r);
                        if v == "NULL" {
                            "NULL".to_string()
                        } else {
                            v.replace('|', "\\|")
                        }
                    })
                    .collect();
                out.push_str(&format!("| {} |\n", cells.join(" | ")));
                emitted += 1;
            }
        }
    } else {
        out.push_str("<!-- empty dataset -->\n");
    }

    Ok(out)
}
