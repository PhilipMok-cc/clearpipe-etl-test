//! The types of all columns of a pipeline, found by computing it without any rows.

use ir::lineage::lineage_across;

use super::record::columns_of;
use super::*;

/// For `node` or `node.output`, each column with its type. What cannot be told is left out: a source
/// without `[schema]`, and whatever needs it.
pub async fn output_types(ir: &PipelineIR, resolved: &ResolvedParams) -> Result<HashMap<String, HashMap<String, String>>> {
    // Which format file is used can depend on a parameter that only a run has.
    let read = ir.with_formats(&param_texts(resolved));
    let ir = read.as_deref().unwrap_or(ir);
    let cfg = EngineConfig { emit_audit_bundle: false, target_partitions: 1, ..EngineConfig::default() };
    let mut exec = Executor::new(ir, resolved, &cfg, true)?;
    let known = lineage_across(ir);
    let mut out = HashMap::new();
    for id in &ir.topo_order {
        let stage = exec.stage(id)?;
        let ports: Vec<&String> = known.ports.keys().filter(|k| *k == id || k.strip_prefix(id.as_str()).is_some_and(|r| r.starts_with('.'))).collect();
        let arrow = |t: &FieldType| crate::convert::field_type_to_arrow(t);
        match &stage.kind {
            StageKind::ExecDb { .. } | StageKind::Subflow { .. } => continue,
            k if k.is_sink() => continue,
            k if k.is_source() => {
                for p in &ports {
                    let fields = known.ports[*p].columns.iter().filter_map(|c| Some(Field::new(&c.name, arrow(c.kind.as_ref()?), true)));
                    let _ = exec.register_empty(p, Schema::new(fields.collect::<Vec<_>>()));
                }
            }
            // These two look at what earlier runs have left.
            StageKind::TransformScd2 { input, eff_from_col, eff_to_col, is_current_col, surrogate_key_col, .. } => {
                let more = [(surrogate_key_col, DataType::Int64), (eff_from_col, DataType::Date32), (eff_to_col, DataType::Date32), (is_current_col, DataType::Boolean)];
                exec.with_more(&ports, input, &more).await;
            }
            StageKind::TransformSurrogateKey { input, output, format, .. } => {
                let kind = if format.is_empty() { DataType::Int64 } else { DataType::Utf8 };
                exec.with_more(&ports, input, &[(output, kind)]).await;
            }
            // Boxed: with every node in it, this is too large for the stack of a thread.
            _ => {
                let _ = Box::pin(exec.run_stage(stage)).await;
            }
        }
        for p in ports {
            if let Ok((_, schema)) = exec.input_schema(p).await {
                out.insert(p.clone(), columns_of(&schema).into_iter().collect());
            }
        }
    }
    Ok(out)
}

impl Executor<'_> {
    fn register_empty(&mut self, port: &str, schema: Schema) -> Result<()> {
        let mut w = self.store.writer();
        w.push(RecordBatch::new_empty(Arc::new(schema)))?;
        let data = w.finish()?;
        self.register(&normalize_table_ref(port), data)
    }

    /// The columns of an input and some new ones.
    async fn with_more(&mut self, ports: &[&String], input: &str, more: &[(&String, DataType)]) {
        let Ok((_, schema)) = self.input_schema(input).await else { return };
        let own = schema.fields().iter().filter(|f| !more.iter().any(|(n, _)| n.eq_ignore_ascii_case(f.name()))).map(|f| (**f).clone());
        let fields: Vec<Field> = own.chain(more.iter().map(|(n, t)| Field::new(*n, t.clone(), true))).collect();
        for p in ports {
            let _ = self.register_empty(p, Schema::new(fields.clone()));
        }
    }
}
