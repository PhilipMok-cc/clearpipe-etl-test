//! What each column of a pipeline is made from. The tracking of personal data (`pii.rs`), the checks
//! for column names and the data dictionary all use it.

use std::collections::{BTreeMap, HashMap, HashSet};

use crate::compiler::{PipelineIR, StageKind, StageNode, UnmappedPolicy};
use crate::compiler::{JoinKey, KeyPart, CHANGE_COLUMNS};
use crate::format::{ColumnSource, FormatFiles};
use crate::output::FixedTarget;
use crate::pii::RIGHT_SUFFIX;
use crate::rules::{columns_in, Rules};
use crate::schema::{ColumnSpec, FieldType};
use crate::sql_columns::{query_columns, unknown_columns, value_columns, Origins, Relation, Seen, SqlColumn};

/// Written in place of a node for values that come from outside the pipeline.
const FILE: &str = "@file";
const TABLE: &str = "@table:";

/// Where the value of a column comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Place<'a> {
    /// `node` or `node.output` of the same pipeline.
    Port(&'a str),
    /// The file that a source reads.
    File,
    /// A table in the database that a source reads.
    Table(&'a str),
}

impl<'a> Place<'a> {
    pub fn of(text: &'a str) -> Self {
        match text.strip_prefix(TABLE) {
            Some(t) => Self::Table(t),
            None if text == FILE => Self::File,
            None => Self::Port(text),
        }
    }
}

pub fn table_place(name: &str) -> String {
    format!("{TABLE}{name}")
}

/// One column of what a node gives.
#[derive(Debug, Clone, Default)]
pub struct Column {
    pub name: String,
    /// As far as it is written down.
    pub kind: Option<FieldType>,
    /// Place (see [`Place::of`]) and column.
    pub from: Origins,
    /// The formula; `None` for a value taken over as it is.
    pub how: Option<String>,
    pub note: String,
    /// Why `from` may be wrong or incomplete.
    pub unclear: Option<String>,
    /// Marked as personal data here, where it is read.
    pub pii: bool,
    /// Columns that a join finds equal to this one.
    pub same_as: Vec<(String, String)>,
    pub nameless: bool,
}

#[derive(Debug, Clone, Default)]
pub struct Port {
    pub columns: Vec<Column>,
    /// Places that may give more columns, under the names they have there.
    pub rest: Vec<String>,
    pub unclear: Option<String>,
    /// `tokenize` or `mask` for every column with personal data.
    pub policy: Option<String>,
}

impl Port {
    pub fn is_complete(&self) -> bool {
        self.rest.is_empty() && self.unclear.is_none()
    }

    pub fn column(&self, name: &str) -> Option<&Column> {
        self.columns.iter().find(|c| c.name == name).or_else(|| self.columns.iter().find(|c| c.name.eq_ignore_ascii_case(name)))
    }

    fn new(columns: Vec<Column>) -> Self {
        Self { columns, ..Self::default() }
    }

    pub(crate) fn of(r: Relation) -> Self {
        let column = |c: SqlColumn| Column { name: c.name, from: c.from, how: c.how, unclear: c.unclear, nameless: c.nameless, ..Column::default() };
        Self { columns: r.columns.into_iter().map(column).collect(), rest: r.rest, unclear: r.unclear, policy: None }
    }
}

/// Every `node` and `node.output` with its columns.
#[derive(Debug, Clone, Default)]
pub struct Lineage {
    pub ports: BTreeMap<String, Port>,
    /// Take the columns of a source from the pipeline that writes them, where the source does not
    /// name them itself.
    across: bool,
}

/// A value where it enters the pipeline.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Root {
    /// The source node.
    pub node: String,
    /// See [`Place::of`].
    pub place: String,
    pub column: String,
}

/// Where a column comes from in the end.
#[derive(Debug, Clone, Default)]
pub struct Trace {
    /// How much of each value shows, and whether it is personal data.
    pub roots: BTreeMap<Root, (Seen, bool)>,
    /// Nodes with their formulas, the last one first.
    pub steps: Vec<(String, String)>,
    pub unclear: Vec<String>,
}

fn made(name: &str, how: &str) -> Column {
    Column { name: name.to_string(), how: Some(how.to_string()), ..Column::default() }
}

fn from(place: &str, column: &str, seen: Seen) -> Origins {
    Origins::from([((place.to_string(), column.to_string()), seen)])
}

fn is(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b)
}

/// Follow every column of the pipeline.
pub fn lineage(ir: &PipelineIR) -> Lineage {
    trace_all(ir, false)
}

/// The same for a description of the project: it also uses what other pipelines write, although the
/// real table or file may have other columns.
pub fn lineage_across(ir: &PipelineIR) -> Lineage {
    trace_all(ir, true)
}

fn trace_all(ir: &PipelineIR, across: bool) -> Lineage {
    let mut out = Lineage { across, ..Lineage::default() };
    for id in &ir.topo_order {
        let Some(node) = ir.stages.get(id) else { continue };
        for (key, mut port) in out.stage(node) {
            for c in &mut port.columns {
                if let (None, 1, Some(((place, name), _))) = (&c.how, c.from.len(), c.from.first_key_value()) {
                    if let Some(before) = out.get(place).and_then(|p| p.column(name)) {
                        c.kind = c.kind.take().or_else(|| before.kind.clone());
                        if c.note.is_empty() {
                            c.note = before.note.clone();
                        }
                    }
                }
            }
            out.ports.insert(key, port);
        }
    }
    out
}

impl Lineage {
    /// `node`, `node.output`, or `node_output` as SQL writes it.
    pub fn get(&self, reference: &str) -> Option<&Port> {
        self.ports
            .get(reference)
            .or_else(|| self.ports.iter().find(|(k, _)| k.contains('.') && !reference.contains('.') && k.replace('.', "_") == reference).map(|(_, p)| p))
            .or_else(|| self.ports.get(reference.split('.').next().unwrap_or(reference)))
    }

    /// The names of the columns where they are all known.
    pub fn known_columns(&self) -> HashMap<String, HashSet<String>> {
        let sure = |p: &&Port| p.is_complete() && !p.columns.iter().any(|c| c.nameless);
        self.ports.iter().filter(|(_, p)| sure(p)).map(|(k, p)| (k.clone(), p.columns.iter().map(|c| c.name.clone()).collect())).collect()
    }

    fn relation(&self, reference: &str) -> Relation {
        let Some(p) = self.get(reference) else {
            return Relation { rest: vec![reference.to_string()], ..Relation::default() };
        };
        Relation {
            columns: p.columns.iter().map(|c| SqlColumn { nameless: c.nameless, ..SqlColumn::plain(&c.name, reference) }).collect(),
            rest: if p.is_complete() { Vec::new() } else { vec![reference.to_string()] },
            unclear: None,
        }
    }

    /// Columns in the SQL of a node that its inputs surely do not have, with the names to choose from.
    pub fn unknown_in_sql(&self, inputs: &HashMap<String, String>, sql: &str) -> Vec<(String, Vec<String>)> {
        unknown_columns(sql, &|name| self.sql_table(inputs, name))
    }

    /// A table in the SQL of a node, under its name in `[inputs]`.
    fn sql_table(&self, inputs: &HashMap<String, String>, name: &str) -> Relation {
        let input = inputs.iter().find(|(a, _)| *a == name).or_else(|| inputs.iter().find(|(a, _)| is(a, name)));
        self.relation(input.map_or(name, |(_, r)| r))
    }

    /// The same columns as an input.
    fn copy(&self, reference: &str) -> Port {
        Port::of(self.relation(reference))
    }

    /// The columns of several inputs, by name.
    fn all_of<'r>(&self, inputs: impl Iterator<Item = &'r str>) -> Port {
        let mut p = Port::default();
        for i in inputs {
            let next = self.copy(i);
            for c in next.columns {
                match p.columns.iter_mut().find(|x| x.name == c.name) {
                    Some(x) => x.from.extend(c.from),
                    None => p.columns.push(c),
                }
            }
            p.rest.extend(next.rest);
        }
        // One type for all inputs, if they agree.
        for c in &mut p.columns {
            let mut kinds = c.from.keys().map(|(t, n)| self.get(t).and_then(|p| p.column(n)?.kind.clone()));
            let first = kinds.next().flatten();
            c.kind = first.filter(|f| kinds.all(|k| k.as_ref() == Some(f)));
        }
        p
    }

    /// A value that some columns of an input decide.
    fn decided(&self, name: &str, how: &str, input: &str, columns: &[&str]) -> Column {
        let from = columns.iter().map(|c| ((input.to_string(), c.to_string()), Seen::Counted)).collect();
        Column { from, ..made(name, how) }
    }

    fn formula(&self, name: &str, text: &str, columns: Relation) -> Column {
        let c = value_columns(text, columns);
        Column { name: name.to_string(), from: c.from, how: c.how, unclear: c.unclear, ..Column::default() }
    }

    /// Where a column comes from in the end.
    pub fn trace(&self, reference: &str, column: &str) -> Trace {
        let mut out = Trace::default();
        self.follow(reference, column, (Seen::Raw, false), &mut Vec::new(), &mut out);
        out.steps.dedup();
        out
    }

    fn follow(&self, reference: &str, column: &str, state: (Seen, bool), way: &mut Vec<(String, String)>, out: &mut Trace) {
        let here = (reference.to_string(), column.to_lowercase());
        // An SQL text can use a column many times over; each way in is followed once.
        if way.contains(&here) {
            return;
        }
        let unclear = |out: &mut Trace, why: String| {
            if !out.unclear.contains(&why) {
                out.unclear.push(why);
            }
        };
        let Some(port) = self.get(reference) else {
            return unclear(out, format!("'{reference}' is not known"));
        };
        way.push(here);
        let (mut seen, mut pii) = state;
        if port.policy.is_some() {
            seen = seen.min(Seen::Masked);
        }
        let node = reference.split('.').next().unwrap_or(reference);
        let through = |place: &str, name: &str, seen: Seen, pii: bool, way: &mut Vec<(String, String)>, out: &mut Trace| match Place::of(place) {
            Place::Port(p) => self.follow(p, name, (seen, pii), way, out),
            _ => {
                let root = Root { node: node.to_string(), place: place.to_string(), column: name.to_string() };
                let e = out.roots.entry(root).or_insert((seen, pii));
                *e = (e.0.max(seen), e.1 || pii);
            }
        };
        match port.column(column) {
            Some(c) => {
                pii |= c.pii;
                if let Some(h) = &c.how {
                    let step = (node.to_string(), h.clone());
                    if !out.steps.contains(&step) {
                        out.steps.push(step);
                    }
                }
                if let Some(u) = &c.unclear {
                    unclear(out, u.clone());
                }
                for ((place, name), s) in &c.from {
                    through(place, name, seen.min(*s), pii, way, out);
                }
            }
            None => {
                match (&port.unclear, port.rest.as_slice()) {
                    (Some(u), _) => unclear(out, u.clone()),
                    (None, [_]) => {}
                    (None, []) => unclear(out, format!("'{reference}' has no column '{column}'")),
                    (None, all) => unclear(out, format!("'{column}' may come from {}", all.iter().map(|p| shown(p)).collect::<Vec<_>>().join(" or "))),
                }
                for place in &port.rest {
                    through(place, column, seen, pii, way, out);
                }
            }
        }
        way.pop();
    }

    fn stage(&self, node: &StageNode) -> Vec<(String, Port)> {
        let id = node.id.clone();
        let port = |name: &str| format!("{id}.{name}");
        match &node.kind {
            StageKind::ExecDb { .. } | StageKind::Subflow { .. } => Vec::new(),
            k if k.is_source() => self.source(node),
            StageKind::TransformSql { inputs, compiled_sql, .. } => {
                let table = |name: &str| self.sql_table(inputs, name);
                let p = query_columns(compiled_sql, &table).map(Port::of).unwrap_or_else(|e| Port {
                    // Anything may be in it.
                    columns: inputs.values().flat_map(|i| self.copy(i).columns).map(|c| Column { unclear: Some(e.clone()), ..c }).collect(),
                    unclear: Some(e),
                    ..Port::default()
                });
                vec![(id, p)]
            }
            StageKind::TransformMap { input, stage_vars, outputs, .. } => {
                let mut columns = self.relation(input);
                let mut vars: Vec<SqlColumn> = Vec::new();
                for (name, text) in stage_vars {
                    let value = value_columns(text, columns.clone());
                    let value = SqlColumn { name: name.clone(), ..value };
                    // Later variables and the mapping can use it.
                    columns.columns.retain(|c| !is(&c.name, name));
                    columns.columns.push(value.clone());
                    vars.push(value);
                }
                let mut all = Vec::new();
                for o in outputs {
                    let mut p = Port { policy: o.pii_policy.clone().filter(|p| ["tokenize", "mask"].contains(&p.as_str())), ..Port::default() };
                    for m in &o.mapping {
                        let c = self.formula(&m.target, &m.expr, columns.clone());
                        // Which variable was used is in the formula; what that is made from too.
                        let var = vars.iter().find(|v| is(&v.name, m.raw_expr.trim()));
                        let how = c.how.map(|how| var.and_then(|v| v.how.clone()).unwrap_or(if how == m.expr { m.raw_expr.clone() } else { how }));
                        p.columns.push(Column { kind: Some(m.field_type.clone()), note: m.note.clone(), how, ..c });
                    }
                    if o.unmapped == UnmappedPolicy::Passthrough {
                        let rest = self.copy(input);
                        let taken: HashSet<String> = p.columns.iter().map(|c| c.name.to_lowercase()).chain(o.drop_cols.iter().map(|c| c.to_lowercase())).collect();
                        let shown = vars.iter().filter(|v| !v.name.starts_with("sv_"));
                        let shown = shown.map(|v| Column { name: v.name.clone(), from: v.from.clone(), how: v.how.clone(), unclear: v.unclear.clone(), ..Column::default() });
                        p.columns.extend(rest.columns.into_iter().chain(shown).filter(|c| !taken.contains(&c.name.to_lowercase())));
                        p.rest = rest.rest;
                        p.unclear = rest.unclear;
                    }
                    all.push((port(&o.port), p));
                }
                all
            }
            StageKind::TransformJoin { left, steps } => {
                let steps: Vec<_> = steps.iter().map(|s| (s.right.as_str(), s.keys.as_slice(), s.select.as_slice(), Vec::new())).collect();
                vec![(id, self.join(left, &steps))]
            }
            StageKind::TransformLookup { main, steps } => {
                let mut reject = self.copy(main);
                reject.columns.push(made("_reject_reason", "why the row was refused"));
                let range = |s: &crate::compiler::LookupStep| s.range.iter().flat_map(|r| std::iter::once(&r.from).chain(&r.to)).cloned().collect::<Vec<_>>();
                let steps: Vec<_> = steps.iter().map(|s| (s.ref_stage.as_str(), s.keys.as_slice(), s.select.as_slice(), range(s))).collect();
                vec![(port("reject"), reject), (id, self.join(main, &steps))]
            }
            StageKind::TransformDedup { input, .. } => vec![(id, self.copy(input))],
            StageKind::TransformScd2 { input, eff_from_col, eff_to_col, is_current_col, surrogate_key_col, business_keys, .. } => {
                let mut p = self.copy(input);
                let keys: Vec<&str> = business_keys.iter().map(String::as_str).collect();
                let new = [
                    self.decided(surrogate_key_col, "a number for each version of a row", input, &keys),
                    made(eff_from_col, "the business date on which the version starts"),
                    made(eff_to_col, "the business date on which the version ends"),
                    made(is_current_col, "whether it is the latest version"),
                ];
                p.columns.retain(|c| !new.iter().any(|n| is(&n.name, &c.name)));
                p.columns.extend(new);
                vec![(port("expired"), p.clone()), (id, p)]
            }
            StageKind::TransformFsm { input, pool_col, score_col, path_col, reasons_col, transitions, .. } => {
                let mut p = self.copy(input);
                let mut used: Vec<String> = Vec::new();
                for t in transitions {
                    if let Ok(pred) = crate::fsm::parse_pred(&t.when) {
                        let mut found = Vec::new();
                        pred.referenced_columns(&mut found);
                        used.extend(found.into_iter().map(|c| c.to_string()));
                    }
                }
                used.sort();
                used.dedup();
                let used: Vec<&str> = used.iter().map(String::as_str).collect();
                let new = [
                    (Some(pool_col), "the pool that the rules choose"),
                    (Some(score_col), "the score that the rules add up"),
                    (Some(path_col), "the rules that the row went through"),
                    (reasons_col.as_ref(), "the reasons that the rules give"),
                ];
                for (name, how) in new {
                    let Some(name) = name else { continue };
                    p.columns.retain(|c| !is(&c.name, name));
                    p.columns.push(self.decided(name, how, input, &used));
                }
                vec![(id, p)]
            }
            StageKind::TransformWaterfall { supply, demand, supply_key, supply_amt, demand_key, demand_amt, links, link_eff_col, .. } => {
                let key = |name: &str, input: &str| Column { name: name.to_string(), from: from(input, name, Seen::Raw), ..Column::default() };
                let amount = |name: &str, how: &str, of: &[(&str, &str)]| {
                    let from = of.iter().map(|(t, c)| ((t.to_string(), c.to_string()), Seen::Raw)).collect();
                    Column { from, ..made(name, how) }
                };
                let both = [(supply.as_str(), supply_amt.as_str()), (demand.as_str(), demand_amt.as_str())];
                let share = "the amount that the waterfall gives";
                let group = || made("group_id", "a number for the rows that are linked");
                let factor = link_eff_col.as_ref().map(|c| (links.as_str(), c.as_str()));
                let given = Port::new(vec![
                    group(),
                    made("pass_name", "the pass of the waterfall"),
                    key(demand_key, demand),
                    key(supply_key, supply),
                    amount("supply_used", share, &both),
                    amount("demand_covered", share, &both),
                    amount("efficiency", "the factor of the link", factor.as_slice()),
                    made("alloc_seq", "the order of the amounts"),
                ]);
                let left = |name: &str, input: &str, amt: &str, used: &str| {
                    let first = Column { name: "orig_amt".to_string(), from: from(input, amt, Seen::Raw), ..Column::default() };
                    Port::new(vec![group(), key(name, input), first, amount(used, share, &both), amount("remaining_amt", "what the waterfall leaves", &both)])
                };
                vec![
                    (port("allocations"), given.clone()),
                    (port("demand_residuals"), left(demand_key, demand, demand_amt, "covered_amt")),
                    (port("supply_residuals"), left(supply_key, supply, supply_amt, "used_amt")),
                    (id, given),
                ]
            }
            StageKind::TransformPivot { input, keys, names_from, function, .. } => {
                let column = |(name, taken, value): (String, Option<&str>, Option<&str>)| match (taken, value) {
                    (Some(c), Some(v)) => {
                        let text = function.as_ref().map_or_else(|| c.to_string(), |f| format!("{f}({c})"));
                        Column { from: from(input, c, Seen::Raw), ..made(&name, &format!("{text} where {names_from} = '{v}'")) }
                    }
                    _ => Column { from: from(input, &name, Seen::Raw), name, ..Column::default() },
                };
                debug_assert!(!keys.is_empty() || node.kind.pivot_columns().iter().all(|c| c.1.is_some()));
                vec![(id, Port::new(node.kind.pivot_columns().into_iter().map(column).collect()))]
            }
            StageKind::TransformUnpivot { input, values, name_to, index_to, .. } => {
                let mut p = self.copy(input);
                p.columns.retain(|c| !values.iter().any(|(_, from)| from.iter().any(|f| is(f, &c.name))));
                for (name, columns) in values {
                    let from = columns.iter().map(|c| ((input.clone(), c.clone()), Seen::Raw)).collect();
                    p.columns.push(Column { from, ..made(name, &format!("one row for each of {}", columns.join(", "))) });
                }
                p.columns.extend(name_to.iter().map(|n| made(n, "the name of the column it was in")));
                p.columns.extend(index_to.iter().map(|n| made(n, "the place in the list, from 1")));
                vec![(id, p)]
            }
            StageKind::TransformAggregate { input, group_by, results } => {
                let mut columns: Vec<Column> = group_by.iter().map(|g| Column { name: g.clone(), from: from(input, g, Seen::Raw), ..Column::default() }).collect();
                for r in results {
                    let count = r.function.starts_with("count");
                    let origin = r.column.as_ref().map(|c| from(input, c, if count { Seen::Counted } else { Seen::Raw }));
                    let same = ["min", "max", "first", "last"].contains(&r.function.as_str());
                    let kind = match &r.column {
                        _ if count => Some(FieldType::Int64),
                        Some(c) if same => self.get(input).and_then(|p| p.column(c)?.kind.clone()),
                        _ => None,
                    };
                    let how = format!("{}({})", r.function, r.column.as_deref().unwrap_or("*"));
                    columns.push(Column { from: origin.unwrap_or_default(), kind, ..made(&r.name, &how) });
                }
                vec![(id, Port::new(columns))]
            }
            StageKind::TransformUnion { inputs, .. } => vec![(id, self.all_of(inputs.iter().map(String::as_str)))],
            // Columns of the same name on several sheets are one, for whoever looks for personal data.
            StageKind::SinkExcel { more_sheets, .. } if !more_sheets.is_empty() => {
                vec![(id, self.all_of(node.kind.inputs().into_iter().map(|(_, i)| i)))]
            }
            StageKind::TransformChangeCapture { before, after, .. } => {
                let mut p = self.copy(after);
                // A deleted row is shown with its old values.
                for c in &mut p.columns {
                    if self.get(before).is_some_and(|b| b.column(&c.name).is_some()) {
                        c.from.insert((before.clone(), c.name.clone()), Seen::Raw);
                    }
                    c.kind = self.get(after).and_then(|a| a.column(&c.name)?.kind.clone());
                }
                p.columns.push(made("change_type", "whether the row is new, changed or gone"));
                p.columns.push(made("changed_columns", "the names of the columns that changed"));
                vec![(id, p)]
            }
            StageKind::TransformSurrogateKey { input, keys, output, format, .. } => {
                let mut p = self.copy(input);
                let mut from: Origins = keys.iter().map(|k| ((input.clone(), k.clone()), Seen::Counted)).collect();
                for part in format {
                    if let KeyPart::Column(c) = part {
                        from.insert((input.clone(), c.clone()), Seen::Raw);
                    }
                }
                let text: String = format.iter().map(|k| k.to_string()).collect();
                let how = if text.is_empty() { "a new number for each key".to_string() } else { format!("a new key: {text}") };
                p.columns.retain(|c| !is(&c.name, output));
                p.columns.push(Column { from, ..made(output, &how) });
                vec![(id, p)]
            }
            StageKind::SinkFixed { input, fixed, .. } => {
                let of = |l: &crate::fixed::FixedLayout| l.columns.iter().map(|c| crate::compiler::fixed_column_spec(c, false)).collect::<Vec<_>>();
                let (columns, notes) = match &fixed.layout {
                    FixedTarget::Columns(l) => (of(l), HashMap::new()),
                    FixedTarget::Format { format, .. } => {
                        let v = format.versions.last();
                        let columns = v.and_then(|v| v.records.iter().find_map(|r| r.layout.as_ref())).map(of).unwrap_or_default();
                        (columns, format_notes(format, ""))
                    }
                };
                let input_columns = self.copy(input);
                let column = |c: ColumnSpec| {
                    let given = input_columns.columns.iter().find(|x| is(&x.name, &c.name)).cloned();
                    let given = given.unwrap_or_else(|| Column { from: from(input, &c.name, Seen::Raw), ..Column::default() });
                    let note = node.notes.get(&c.name).or_else(|| notes.get(&c.name)).cloned().unwrap_or_default();
                    Column { name: c.name, kind: Some(c.field_type), note, ..given }
                };
                vec![(id, Port::new(columns.into_iter().map(column).collect()))]
            }
            StageKind::SinkDb { input, delete_when, .. } => {
                let mut written = self.copy(input);
                if delete_when.is_some() {
                    // They only say what to do with the row.
                    written.columns.retain(|c| !CHANGE_COLUMNS.iter().any(|n| is(n, &c.name)));
                }
                let mut reject = written.clone();
                reject.columns.push(made("_reject_reason", "why the row was refused"));
                vec![(port("reject"), reject), (id, written)]
            }
            k => k.sink_input().map(|i| (id, self.copy(i))).into_iter().collect(),
        }
    }

    /// `right`, keys, `select`, and columns of a range that are not taken over by themselves.
    fn join(&self, left: &str, steps: &[(&str, &[JoinKey], &[String], Vec<String>)]) -> Port {
        let mut p = self.copy(left);
        for (right, keys, select, range) in steps {
            let other = self.relation(right);
            for k in *keys {
                let (same, open) = ((right.to_string(), k.right.clone()), !p.is_complete());
                // The values are the same on both sides, whatever the columns are called.
                match p.columns.iter_mut().find(|c| is(&c.name, &k.left)) {
                    Some(c) => c.same_as.push(same),
                    None if open => {
                        let from = p.rest.iter().map(|r| ((r.clone(), k.left.clone()), Seen::Raw)).collect();
                        p.columns.push(Column { name: k.left.clone(), from, same_as: vec![same], ..Column::default() });
                    }
                    None => {}
                }
            }
            let added: Vec<String> = match select.is_empty() {
                false => select.to_vec(),
                true => {
                    let hidden = |c: &str| keys.iter().any(|k| k.left == c && k.right == c) || range.iter().any(|r| r == c);
                    p.rest.extend(other.rest.iter().cloned());
                    other.columns.iter().map(|c| c.name.clone()).filter(|c| !hidden(c)).collect()
                }
            };
            let unsure = !p.is_complete();
            for c in added {
                let key = keys.iter().find(|k| is(&k.right, &c)).map(|k| (left.to_string(), k.left.clone()));
                let new = |name: String| Column { name, from: from(right, &c, Seen::Raw), same_as: key.clone().into_iter().collect(), ..Column::default() };
                let taken = p.columns.iter().any(|x| is(&x.name, &c));
                if taken || unsure {
                    // Which of the two names is used depends on columns that are not known.
                    p.columns.push(new(format!("{c}{RIGHT_SUFFIX}")));
                }
                if !taken {
                    p.columns.push(new(c.clone()));
                }
            }
        }
        p
    }

    pub(crate) fn source(&self, node: &StageNode) -> Vec<(String, Port)> {
        let id = &node.id;
        let read = |c: &ColumnSpec, at: &str, place: &str| Column {
            name: c.name.clone(),
            kind: Some(c.field_type.clone()),
            from: from(place, at, Seen::Raw),
            note: node.notes.get(&c.name).cloned().unwrap_or_default(),
            pii: c.pii,
            ..Column::default()
        };
        let facts = || {
            let kind = |n: &str| Some(if n == "_source_row" { FieldType::Int64 } else { FieldType::String });
            [("_source_file", "the name of the file"), ("_source_row", "the number of the row in the file")].map(|(n, how)| Column { kind: kind(n), ..made(n, how) })
        };
        let reject = |ports: &[(String, Port)]| {
            let raw = Column { from: from(FILE, "(the whole line)", Seen::Raw), pii: ports.iter().any(|(_, p)| p.columns.iter().any(|c| c.pii)), ..made("_raw_line", "the line as it was") };
            let [file, row] = facts();
            (format!("{id}.reject"), Port::new(vec![file, row, raw, made("_reject_reason", "why the row was refused")]))
        };
        let open = |mut p: Port, place: &str| {
            p.rest.push(place.to_string());
            p
        };
        let mut out: Vec<(String, Port)> = Vec::new();
        match &node.kind {
            StageKind::FlowInput { schema } => {
                let p = Port::new(schema.iter().map(|c| read(c, &c.name, FILE)).collect());
                out.push((id.clone(), if schema.is_empty() { open(p, FILE) } else { p }));
            }
            StageKind::SourceParquet { schema, .. } => {
                let pii = |n: &str| node.dataset.as_ref().is_some_and(|d| d.pii.iter().any(|p| p == n));
                let own = schema.iter().map(|c| Column { pii: c.pii || pii(&c.name), ..read(c, &c.name, FILE) });
                let known = node.dataset.iter().flat_map(|d| &d.columns).filter(|_| schema.is_empty());
                let known = known.map(|(n, t)| Column { name: n.clone(), kind: t.clone(), pii: pii(n), from: from(FILE, n, Seen::Raw), ..Column::default() });
                let mut p = Port::new(own.chain(known).collect());
                if p.columns.is_empty() {
                    // What is known of a dataset can be just which columns hold personal data.
                    let marked = node.dataset.iter().flat_map(|d| &d.pii);
                    p.columns = marked.map(|n| Column { name: n.clone(), pii: true, from: from(FILE, n, Seen::Raw), ..Column::default() }).collect();
                    p = open(p, FILE);
                }
                out.push((id.clone(), p));
            }
            StageKind::SourceCsv { schema, .. } => {
                let p = Port::new(schema.iter().map(|c| read(c, &c.name, FILE)).collect());
                out.push((id.clone(), if schema.is_empty() { open(p, FILE) } else { p }));
            }
            StageKind::SourceTree { schema, columns, input, .. } => {
                let at = |i: usize, c: &ColumnSpec| columns.get(i).map(|t| "../".repeat(t.path.up) + &t.path.names.join("/")).filter(|p| !p.is_empty()).unwrap_or_else(|| c.name.clone());
                let asked = if input.is_some() { crate::row_columns(node) } else { Vec::new() };
                let column = |(i, c): (usize, &ColumnSpec)| match input {
                    // From the row that was asked about.
                    Some(input) if asked.contains(&c.name) => read(c, &c.name, input),
                    _ => read(c, &at(i, c), FILE),
                };
                out.push((id.clone(), Port::new(schema.iter().enumerate().map(column).collect())));
            }
            StageKind::SourceExcel { schema, columns, .. } => {
                let at = |i: usize, c: &ColumnSpec| columns.get(i).and_then(|x| x.at.clone()).unwrap_or_else(|| c.name.clone());
                let column = |(i, c): (usize, &ColumnSpec)| match i < columns.len() {
                    true => read(c, &at(i, c), FILE),
                    false => Column { kind: Some(c.field_type.clone()), ..made(&c.name, "the name of the sheet") },
                };
                let p = Port::new(schema.iter().enumerate().map(column).collect());
                out.push((id.clone(), if schema.is_empty() { open(p, FILE) } else { p }));
            }
            StageKind::SourceFixed { layout, records, schema, pii, .. } => {
                let kinds: Vec<Option<&str>> = if records.is_empty() { vec![None] } else { records.iter().map(|r| Some(r.name.as_str())).collect() };
                for kind in kinds {
                    let columns = node.kind.source_schema(kind).unwrap_or_default();
                    let mut p = Port::new(columns.iter().map(|c| read(c, &c.name, FILE)).collect());
                    let layout_known = if records.is_empty() { layout.is_some() && !schema.is_empty() } else { !columns.is_empty() };
                    // Marks in `pii` for columns that only the layout file has.
                    let missing = pii.iter().filter(|n| p.column(n).is_none());
                    let missing: Vec<Column> = missing.map(|n| Column { name: n.clone(), pii: true, from: from(FILE, n, Seen::Raw), ..Column::default() }).collect();
                    if !layout_known {
                        p.columns.extend(missing);
                        p = open(p, FILE);
                    }
                    p.columns.extend(facts());
                    out.push((kind.map_or_else(|| id.clone(), |k| format!("{id}.{k}")), p));
                }
            }
            StageKind::SourceFormat { path, format, .. } => {
                for o in &format.outputs {
                    let notes = format_notes(format, &o.name);
                    let columns = o.schema.iter().map(|c| {
                        let (at, how) = format_origin(format, &o.name, &c.name);
                        let note = notes.get(&c.name).cloned().unwrap_or_default();
                        let from = at.map(|a| from(FILE, &a, Seen::Raw)).unwrap_or_default();
                        Column { from, how, note, ..read(c, &c.name, FILE) }
                    });
                    let mut p = Port::new(columns.collect());
                    if path.contains("${") {
                        p.unclear = Some(format!("a parameter chooses the format file '{path}'"));
                    }
                    out.push((if o.name.is_empty() { id.clone() } else { format!("{id}.{}", o.name) }, p));
                }
            }
            StageKind::SourceDb { table, sql, schema, .. } => {
                let mut p = match (table, sql) {
                    (Some(t), _) => open(Port::default(), &table_place(t)),
                    (None, Some(sql)) => {
                        let outside = |t: &str| Relation { rest: vec![table_place(t)], ..Relation::default() };
                        query_columns(sql, &outside).map(Port::of).unwrap_or_else(|e| Port { unclear: Some(e), ..Port::default() })
                    }
                    (None, None) => Port::default(),
                };
                for c in schema {
                    let found = p.columns.iter_mut().find(|x| is(&x.name, &c.name));
                    let described = read(c, &c.name, FILE);
                    match found {
                        Some(x) => *x = Column { from: x.from.clone(), how: x.how.clone(), unclear: x.unclear.clone(), ..described },
                        None => {
                            let from = p.rest.iter().map(|r| ((r.clone(), c.name.clone()), Seen::Raw)).collect();
                            let unclear = p.unclear.clone().or_else(|| (p.rest.len() > 1).then(|| format!("'{}' may come from {}", c.name, p.rest.iter().map(|p| shown(p)).collect::<Vec<_>>().join(" or "))));
                            p.columns.push(Column { from, unclear, ..described });
                        }
                    }
                }
                out.push((id.clone(), p));
            }
            _ => {}
        }
        if let Some(rules) = &node.rules {
            out.iter_mut().for_each(|(_, p)| clean(p, rules));
        }
        if matches!(node.kind, StageKind::SourceFormat { .. }) || node.kind.reject_route().is_some() || node.rules.is_some() {
            let r = reject(&out);
            if !matches!(node.kind, StageKind::SourceFixed { .. } | StageKind::SourceFormat { .. }) && node.kind.reject_route().is_some() {
                out.iter_mut().for_each(|(_, p)| p.columns.extend(facts()));
            }
            out.push(r);
        }
        for c in out.iter_mut().filter(|(k, _)| !k.ends_with(".reject")).flat_map(|(_, p)| &mut p.columns) {
            c.pii |= node.inherited_pii.iter().any(|n| is(n, &c.name));
        }
        for (_, p) in out.iter_mut().filter(|(k, p)| !k.ends_with(".reject") && !p.rest.is_empty()) {
            let more = node.inherited_pii.iter().filter(|n| p.column(n).is_none()).map(|n| {
                let from = p.rest.iter().map(|r| ((r.clone(), n.clone()), Seen::Raw)).collect();
                Column { name: n.clone(), from, pii: true, ..Column::default() }
            });
            let more: Vec<Column> = more.collect();
            p.columns.extend(more);
        }
        if self.across && !node.upstream_columns.is_empty() {
            for (_, p) in out.iter_mut().filter(|(k, p)| !k.ends_with(".reject") && p.rest.len() == 1) {
                let place = p.rest.remove(0);
                for (name, kind) in &node.upstream_columns {
                    match p.columns.iter_mut().find(|c| is(&c.name, name)) {
                        Some(c) => c.kind = c.kind.take().or_else(|| kind.clone()),
                        None => {
                            let from = [((place.clone(), name.clone()), Seen::Raw)].into();
                            p.columns.push(Column { name: name.clone(), kind: kind.clone(), from, ..Column::default() });
                        }
                    }
                }
            }
        }
        out
    }
}

/// Say which columns the rules change, and from what.
fn clean(p: &mut Port, rules: &Rules) {
    let before = p.columns.clone();
    for r in &rules.columns {
        let known = before.iter().find(|c| is(&c.name, &r.name));
        let open = |name: &str| p.rest.iter().map(|x| ((x.clone(), name.to_string()), Seen::Raw)).collect::<Origins>();
        let mut new = known.cloned().unwrap_or_else(|| Column { name: r.name.clone(), from: open(&r.name), ..Column::default() });
        if new.note.is_empty() {
            new.note = r.note.clone();
        }
        if let Some(sql) = &r.clean {
            new.how = Some(sql.clone());
            new.from = Origins::default();
            for name in columns_in(sql) {
                match before.iter().find(|c| is(&c.name, &name)) {
                    Some(c) => {
                        new.pii |= c.pii;
                        new.from.extend(c.from.clone());
                    }
                    None => new.from.extend(open(&name)),
                }
            }
        }
        match p.columns.iter_mut().find(|c| is(&c.name, &r.name)) {
            Some(c) => *c = new,
            None => p.columns.push(new),
        }
    }
}

fn shown(place: &str) -> &str {
    match Place::of(place) {
        Place::Port(p) => p,
        Place::File => "the file",
        Place::Table(t) => t,
    }
}

/// The notes of a format file, from the newest version that has one.
fn format_notes(format: &FormatFiles, record: &str) -> HashMap<String, String> {
    let columns = format.versions.iter().flat_map(|v| &v.records).filter(|r| record.is_empty() || r.name == record).flat_map(|r| &r.columns);
    let noted = columns.filter(|c| !c.note.is_empty());
    noted.map(|c| (c.name.clone(), c.note.clone())).collect()
}

/// What a column is called in the file, and what is done to it.
fn format_origin(format: &FormatFiles, record: &str, column: &str) -> (Option<String>, Option<String>) {
    let columns = format.versions.iter().rev().flat_map(|v| v.records.iter().filter(|r| r.name == record)).flat_map(|r| &r.columns);
    match columns.into_iter().find(|c| is(&c.name, column)) {
        Some(c) => match &c.source {
            ColumnSource::File(name) => (Some(name.clone()), c.clean.clone()),
            // Other columns of the line, its name or its date.
            ColumnSource::Added(text) => (None, Some(text.clone())),
        },
        None => (Some(column.to_string()), None),
    }
}
