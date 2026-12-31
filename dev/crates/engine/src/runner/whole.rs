//! The rows of one source, without a pipeline around it, for a comparison.

use super::overview::needed_for;
use super::*;

/// Read the source `id` to its end and give its rows to `push`. The first batch may be empty; it
/// has the columns. A file that cannot be read completely and correctly is an error. Returns the
/// warnings, and the columns with personal data.
pub async fn read_source(
    ir: &PipelineIR,
    resolved: &ResolvedParams,
    cfg: &EngineConfig,
    id: &str,
    push: &mut (dyn FnMut(&RecordBatch) -> Result<()> + Send),
) -> Result<(Vec<String>, HashSet<String>)> {
    let ir = &*ir.with_formats(&param_texts(resolved))?;
    let target = ir.actual_ref(id).to_string();
    let root = target.split('.').next().unwrap_or(&target);
    let mut exec = Executor::new(ir, resolved, cfg, true)?;
    exec.as_text = true;
    exec.flow.streamed.insert(root.to_string());
    let needed = needed_for(ir, root);
    for stage_id in ir.topo_order.iter().filter(|s| needed.contains(s.as_str())) {
        Box::pin(exec.run_stage(exec.stage(stage_id)?)).await?;
    }
    let table = normalize_table_ref(&target);
    if !exec.ctx.table_exist(table.as_str())? {
        bail!("the file has several kinds of rows; choose one of: {}", ir.named_outputs(&target).join(", "));
    }
    let mut input = exec.open(&table).await?;
    push(&RecordBatch::new_empty(input.schema()))?;
    while let Some(b) = input.next().await? {
        if cfg.progress.stopped() {
            bail!(STOPPED);
        }
        push(&b)?;
    }
    drop(input);
    // Only now is it known whether the rows and the totals of the file are right.
    exec.finish_live(root).await?;
    Ok((std::mem::take(&mut exec.out.warnings), exec.pii.columns_for(&target)))
}
