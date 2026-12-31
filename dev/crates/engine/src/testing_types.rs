//! The column types of the tables in a test. They are those of the node that the input comes from:
//! the same name can be text in a file and an amount further on.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{Field, Schema};
use ir::{normalize_table_ref, FieldType, ParamSource, ParamValue, PipelineIR, ResolvedParams, StageKind, StageNode};

use crate::convert::field_type_to_arrow;
use crate::runner::{expected_columns, field_type_of, run_single_stage};

pub(crate) struct InputTypes {
    /// The columns of each input, by the names a test may give it.
    inputs: HashMap<String, Arc<Schema>>,
    /// For columns that the input does not have as far as is known, the first node that has them.
    by_name: HashMap<String, FieldType>,
}

impl InputTypes {
    /// Compute the nodes before `target` without any rows. That gives their columns.
    pub async fn new(ir: &PipelineIR, target: &StageNode, params: &HashMap<String, ParamValue>) -> Self {
        let mut resolved = ResolvedParams { params: params.clone(), ..Default::default() };
        for p in &ir.params {
            // A test of this node need not give the parameters of others. Only the type counts.
            resolved.params.entry(p.name.clone()).or_insert_with(|| ParamValue {
                value: any_value(&p.param_type).to_string(),
                param_type: p.param_type.clone(),
                source: ParamSource::Default,
            });
        }
        let before = all_before(ir, target);
        let mut tables: HashMap<String, Arc<Schema>> = HashMap::new();
        let mut by_name = HashMap::new();
        for s in ir.topo_order.iter().filter_map(|id| ir.stages.get(id)) {
            let mut declared = declared(s);
            if let (true, Some(d)) = (declared.is_empty(), &s.dataset) {
                let columns = expected_columns(d, &ir.defaults).into_iter().filter_map(|(n, t)| Some((n, t?)));
                declared.push((s.id.clone(), columns.collect()));
            }
            for (_, columns) in &declared {
                for (name, t) in columns {
                    by_name.entry(name.clone()).or_insert_with(|| t.clone());
                }
            }
            if !before.contains(s.id.as_str()) {
                continue;
            }
            if declared.is_empty() {
                tables.extend(computed(ir, &resolved, s, &tables).await);
            }
            for (table, columns) in declared {
                let fields: Vec<Field> = columns.iter().map(|(n, t)| Field::new(n, field_type_to_arrow(t), true)).collect();
                tables.insert(table, Arc::new(Schema::new(fields)));
            }
        }
        let mut inputs = HashMap::new();
        let all = target.kind.inputs();
        for (alias, reference) in &all {
            let table = normalize_table_ref(reference);
            let Some(schema) = tables.get(&table) else { continue };
            let lone = (all.len() == 1).then_some("main");
            for name in [Some(table.as_str()), Some(*reference), lone, *alias].into_iter().flatten() {
                inputs.insert(name.to_string(), schema.clone());
            }
        }
        Self { inputs, by_name }
    }

    /// The types for the table that a test gives as `input`. A column that is missing here has a
    /// type that a file cannot declare; its values tell what it is.
    pub fn of(&self, input: &str) -> HashMap<String, FieldType> {
        let mut out = self.by_name.clone();
        for f in self.inputs.get(input).iter().flat_map(|s| s.fields()) {
            match field_type_of(f.data_type()) {
                Some(t) => out.insert(f.name().clone(), t),
                None => out.remove(f.name()),
            };
        }
        out
    }
}

fn all_before<'a>(ir: &'a PipelineIR, target: &'a StageNode) -> HashSet<&'a str> {
    let mut found = HashSet::new();
    let mut todo = vec![target];
    while let Some(s) = todo.pop() {
        for d in &s.dependencies {
            if let (true, Some(next)) = (found.insert(d.as_str()), ir.stages.get(d)) {
                todo.push(next);
            }
        }
    }
    found
}

type Columns = Vec<(String, FieldType)>;

/// The tables of a node whose columns are written down.
fn declared(s: &StageNode) -> Vec<(String, Columns)> {
    match &s.kind {
        StageKind::FlowInput { schema }
        | StageKind::SourceCsv { schema, .. }
        | StageKind::SourceParquet { schema, .. }
        | StageKind::SourceFixed { schema, .. }
        | StageKind::SourceTree { schema, .. }
        | StageKind::SourceExcel { schema, .. }
        | StageKind::SourceDb { schema, .. }
            if !schema.is_empty() =>
        {
            vec![(s.id.clone(), schema.iter().map(|c| (c.name.clone(), c.field_type.clone())).collect())]
        }
        StageKind::SourceFormat { format, .. } => {
            let table = |name: &str| if name.is_empty() { s.id.clone() } else { format!("{}_{name}", s.id) };
            let columns = |o: &ir::format::FormatOutput| o.schema.iter().map(|c| (c.name.clone(), c.field_type.clone())).collect();
            format.outputs.iter().map(|o| (table(&o.name), columns(o))).collect()
        }
        StageKind::TransformMap { outputs, .. } => {
            let columns = |o: &ir::MapOutput| o.mapping.iter().map(|m| (m.target.clone(), m.field_type.clone())).collect();
            outputs.iter().map(|o| (format!("{}_{}", s.id, o.port), columns(o))).collect()
        }
        _ => Vec::new(),
    }
}

/// The tables of a node that is computed from others. One that cannot be computed here, or that keeps
/// something between runs, is taken to pass its input on.
async fn computed(ir: &PipelineIR, resolved: &ResolvedParams, s: &StageNode, tables: &HashMap<String, Arc<Schema>>) -> Vec<(String, Arc<Schema>)> {
    let inputs = s.kind.inputs();
    let known: Vec<(&str, &Arc<Schema>)> = inputs.iter().filter_map(|(_, r)| Some((*r, tables.get(&normalize_table_ref(r))?))).collect();
    let can_run = matches!(
        s.kind,
        StageKind::TransformSql { .. }
            | StageKind::TransformJoin { .. }
            | StageKind::TransformLookup { .. }
            | StageKind::TransformAggregate { .. }
            | StageKind::TransformPivot { .. }
            | StageKind::TransformUnpivot { .. }
            | StageKind::TransformUnion { .. }
            | StageKind::TransformDedup { .. }
            | StageKind::TransformChangeCapture { .. }
    );
    if can_run && known.len() == inputs.len() {
        let batches = known.iter().map(|(r, s)| (r.to_string(), RecordBatch::new_empty((*s).clone()))).collect();
        if let Ok(out) = run_single_stage(ir, resolved, s, batches).await {
            let table = |port: &str| if port == "out" { s.id.clone() } else { format!("{}_{port}", s.id) };
            return out.iter().filter_map(|(port, b)| Some((table(port), b.first()?.schema()))).collect();
        }
    }
    let mut seen = BTreeSet::new();
    let fields: Vec<_> = known.iter().flat_map(|(_, s)| s.fields().iter()).filter(|f| seen.insert(f.name().clone())).cloned().collect();
    if fields.is_empty() {
        return Vec::new();
    }
    vec![(s.id.clone(), Arc::new(Schema::new(fields)))]
}

fn any_value(t: &FieldType) -> &'static str {
    match t {
        FieldType::String => "",
        FieldType::Int64 | FieldType::Decimal { .. } | FieldType::Double => "0",
        FieldType::Boolean => "false",
        FieldType::Date => "2000-01-01",
        FieldType::Timestamp => "2000-01-01 00:00:00",
    }
}
