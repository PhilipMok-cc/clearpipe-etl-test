//! The types of all columns of a pipeline, found by computing it without any rows.

use ir::lineage::lineage_across;

use datafusion::common::SchemaError;

use super::record::columns_of;
use super::*;

/// For `node` or `node.output`, each column with its type. What cannot be told is left out: a source
/// without `[schema]`, and whatever needs it.
pub async fn output_types(ir: &PipelineIR, resolved: &ResolvedParams) -> Result<HashMap<String, HashMap<String, String>>> {
    Ok(without_rows(ir, resolved).await?.0)
}

/// Fails when SQL or an expression of a node calls a function that does not exist, gives it values of
/// a type that it does not take, or names a column in the wrong way. The engine prepares each node as
/// for a run, so both always agree. SQL that a database runs is not looked at.
pub async fn check_expressions(root: &Path, ir: &PipelineIR, env: &str) -> Result<()> {
    let resolved = resolve_stand_ins(root, ir, env)?;
    match without_rows(ir, &resolved).await?.1.into_iter().next() {
        Some((id, wrong)) => Err(anyhow::anyhow!(wrong).context(format!("stage '{id}'"))),
        None => Ok(()),
    }
}

type Types = HashMap<String, HashMap<String, String>>;

/// The types, and for each node that cannot be prepared the reason.
async fn without_rows(ir: &PipelineIR, resolved: &ResolvedParams) -> Result<(Types, Vec<(String, String)>)> {
    // Which format file is used can depend on a parameter that only a run has.
    let read = ir.with_formats(&param_texts(resolved));
    let ir = read.as_deref().unwrap_or(ir);
    let cfg = EngineConfig { emit_audit_bundle: false, target_partitions: 1, ..EngineConfig::default() };
    let mut exec = Executor::new(ir, resolved, &cfg, true)?;
    let known = lineage_across(ir);
    let (mut out, mut wrong) = (HashMap::new(), Vec::new());
    // Tables of which some columns or types are not known. What is made from them may be right.
    let mut unsure: HashSet<String> = HashSet::new();
    for id in &ir.topo_order {
        let stage = exec.stage(id)?;
        let ports: Vec<&String> = known.ports.keys().filter(|k| *k == id || k.strip_prefix(id.as_str()).is_some_and(|r| r.starts_with('.'))).collect();
        let arrow = |t: &FieldType| crate::convert::field_type_to_arrow(t);
        let mut sure = !stage.kind.inputs().iter().any(|(_, r)| unsure.contains(&normalize_table_ref(r)));
        match &stage.kind {
            StageKind::ExecDb { .. } | StageKind::Subflow { .. } => continue,
            k if k.is_sink() => continue,
            k if k.is_source() => {
                sure = ports.iter().map(|p| &known.ports[*p]).all(|p| p.is_complete() && !p.columns.is_empty() && p.columns.iter().all(|c| c.kind.is_some()));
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
                if let Err(e) = Box::pin(exec.run_stage(stage)).await {
                    let why = if sure { not_planned(&e) } else { exec.unknown_function(&stage.kind) };
                    wrong.extend(why.map(|w| (id.clone(), w)));
                    sure = false;
                }
            }
        }
        if !sure {
            unsure.extend(ports.iter().map(|p| normalize_table_ref(p)));
        }
        for p in ports {
            if let Ok((_, schema)) = exec.input_schema(p).await {
                out.insert(p.clone(), columns_of(&schema).into_iter().collect());
            }
        }
    }
    Ok((out, wrong))
}

/// Why the engine cannot prepare a query. `None` for what may depend on the values of rows or
/// parameters, which are not those of a run.
fn not_planned(e: &anyhow::Error) -> Option<String> {
    match e.chain().find_map(|c| c.downcast_ref::<DataFusionError>())?.find_root() {
        DataFusionError::SchemaError(e, _) => Some(match &**e {
            SchemaError::FieldNotFound { field, valid_fields } => {
                let same = valid_fields.iter().find(|f| f.name != field.name && f.name.eq_ignore_ascii_case(&field.name));
                let names: Vec<&str> = valid_fields.iter().map(|f| f.name.as_str()).collect();
                match same {
                    Some(f) => format!("SQL reads '{0}' without quotes as small letters, but the column is '{1}'; write \"{1}\" in double quotes", field.name, f.name),
                    None => format!("there is no column '{}' (columns: {})", field.name, names.join(", ")),
                }
            }
            e => e.to_string(),
        }),
        DataFusionError::Plan(m) => Some(plan_message(m)),
        DataFusionError::NotImplemented(m) => Some(m.clone()),
        DataFusionError::SQL(e, _) => Some(e.to_string()),
        _ => None,
    }
}

/// The words of the planner, shorter where they are known.
fn plan_message(m: &str) -> String {
    if let Some(name) = m.strip_prefix("Invalid function '").and_then(|m| m.split('\'').next()) {
        // It always proposes one, however different.
        let like = m.lines().nth(1).and_then(|l| l.split('\'').nth(1));
        return no_function(name, like.filter(|l| l.contains(name) || name.contains(l) || l.get(..2) == name.get(..2)));
    }
    let given = m.split_once(r" types '").and_then(|(_, m)| m.split_once("'. "));
    if let (Some((call, _)), Some((_, takes))) = (given, m.split_once(r"Candidate functions:")) {
        let takes: Vec<&str> = takes.lines().map(str::trim).filter(|l| !l.is_empty()).collect();
        return format!("{call} does not fit the types that the function takes: {}", takes.join(", "));
    }
    m.to_string()
}

fn no_function(name: &str, like: Option<&str>) -> String {
    match like {
        Some(l) => format!("there is no function '{name}'; did you mean '{l}'?"),
        None => format!("there is no function '{name}'"),
    }
}

impl Executor<'_> {
    /// A function that does not exist, in the SQL of a node of which the inputs are not all known.
    fn unknown_function(&self, kind: &StageKind) -> Option<String> {
        use datafusion::sql::sqlparser::{ast, dialect::GenericDialect, parser::Parser};
        // The planner has these by itself.
        const OWN: [&str; 2] = ["unnest", "grouping"];
        let sql: Vec<&str> = match kind {
            StageKind::TransformSql { compiled_sql, .. } => vec![compiled_sql],
            StageKind::TransformMap { outputs, .. } => outputs.iter().map(|o| o.compiled_sql.as_str()).collect(),
            _ => Vec::new(),
        };
        let state = self.ctx.state();
        let has = |n: &str| state.scalar_functions().contains_key(n) || state.aggregate_functions().contains_key(n) || state.window_functions().contains_key(n) || OWN.contains(&n);
        sql.into_iter().filter_map(|s| Parser::parse_sql(&GenericDialect {}, s).ok()).flatten().find_map(|s| {
            let found = ast::visit_expressions(&s, |e| match e {
                ast::Expr::Function(f) if f.name.0.len() == 1 => {
                    let name = f.name.0[0].as_ident().map(|i| i.value.to_lowercase()).unwrap_or_default();
                    if has(&name) { std::ops::ControlFlow::Continue(()) } else { std::ops::ControlFlow::Break(name) }
                }
                _ => std::ops::ControlFlow::Continue(()),
            });
            found.break_value().map(|n| no_function(&n, None))
        })
    }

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
