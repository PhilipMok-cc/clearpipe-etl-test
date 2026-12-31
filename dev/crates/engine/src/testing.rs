use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::slice;
use std::sync::{Arc, OnceLock};

use anyhow::{bail, Context, Result};
use datafusion::arrow::array::{
    Array, ArrayRef, Decimal128Array, Float32Array, Float64Array, Int64Array, RecordBatch, StringArray,
};
use datafusion::arrow::datatypes::DataType;
use datafusion::prelude::SessionContext;
use pipemd::MarkdownTable;
use ir::format::FormatFiles;
use ir::{
    inline_functions, load_param_set, normalize_table_ref, parse_column_spec, parse_nonneg_decimal, parse_nonneg_f64,
    ColumnSpec, FieldType, MatchMode, ParamSource, ParamValue, PipelineIR, ResolvedParams, StageKind, TestSpec,
};
use operators::{
    execute_decision_fsm, execute_waterfall, parse_contract, FsmConfig, FsmTransitionSpec, SourceCounts,
};
use regex::{Captures, Regex};

use crate::convert::{format_cell, markdown_table_to_batch};
use crate::runner::call::{call_test, prepare};
use crate::runner::format::clean_tables;
use crate::runner::rules::clean_rows;
use crate::runner::{bind_sql_params, peek_pipeline_stage, run_single_stage, waterfall_config, EngineConfig};
use crate::testing_types::InputTypes;
use crate::udf::register_builtin_udfs;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TestStatus {
    Passed,
    Failed(String),
    Skipped(String),
}

#[derive(Debug, Clone)]
pub struct TestOutcome {
    pub id: String,
    pub target: String,
    pub status: TestStatus,
}

/// A table of a test, as text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TestTable {
    pub name: String,
    pub headers: Vec<String>,
    pub rows: Vec<Vec<String>>,
    /// Columns that are there too, but that the test does not need.
    pub left_out: Vec<String>,
}

tokio::task_local! {
    /// Where the result of a test goes when somebody wants to see it, in place of a comparison.
    static RESULT: std::cell::RefCell<Option<TestTable>>;
}

/// Whether a test can give such a node its rows.
pub fn testable(kind: &StageKind) -> bool {
    matches!(
        kind,
        StageKind::TransformSql { .. }
            | StageKind::TransformMap { .. }
            | StageKind::TransformFsm { .. }
            | StageKind::TransformWaterfall { .. }
            | StageKind::TransformJoin { .. }
            | StageKind::TransformLookup { .. }
            | StageKind::TransformChangeCapture { .. }
            | StageKind::TransformSurrogateKey { .. }
            | StageKind::TransformAggregate { .. }
            | StageKind::TransformPivot { .. }
            | StageKind::TransformUnpivot { .. }
            | StageKind::TransformUnion { .. }
    )
}

/// The inputs of a new test with the first rows of the data, personal data masked. `target` is a
/// node, or nothing for the whole pipeline. A column whose type is not known gets it in its header.
/// Without `all` only the columns that the node names are given, or that some node names for a test
/// of the whole pipeline.
pub async fn tables_for_test(
    ir: &PipelineIR,
    resolved: &ResolvedParams,
    cfg: &EngineConfig,
    target: Option<&str>,
    rows: usize,
    all: bool,
) -> Result<Vec<TestTable>> {
    let named = Named::by(ir, target);
    let mut wanted: Vec<(String, String, HashMap<String, FieldType>)> = Vec::new();
    if let Some(target) = target {
        let stage = ir.stages.get(target).with_context(|| format!("there is no node '{target}'"))?;
        if !testable(&stage.kind) {
            bail!("a test cannot give rows to '{target}' ({})", stage.kind.type_name());
        }
        let types = InputTypes::new(ir, stage, &resolved.params).await;
        let all = stage.kind.inputs();
        for (alias, reference) in &all {
            let name = match alias {
                Some(a) => a.to_string(),
                None if all.len() == 1 => "main".to_string(),
                None => normalize_table_ref(reference),
            };
            let known = types.of(&name);
            wanted.push((name, reference.to_string(), known));
        }
    } else {
        for id in &ir.topo_order {
            let Some(schema) = ir.stages.get(id).filter(|s| s.kind.is_source()).and_then(|s| s.source_schema(None)) else { continue };
            wanted.push((id.clone(), id.clone(), schema.into_iter().map(|c| (c.name, c.field_type)).collect()));
        }
    }
    let mut out = Vec::new();
    for (name, reference, known) in wanted {
        let seen = peek_pipeline_stage(ir, resolved, cfg, &reference, rows).await?;
        let headers = seen.columns.iter().zip(&seen.types).map(|(c, t)| match t {
            Some(t) if known.get(c) != Some(t) && !c.contains(char::is_whitespace) => format!("{c} {t}"),
            _ => c.clone(),
        });
        // A test of the whole pipeline takes the declared columns of a source, not where a row stood.
        let own = |c: &String| target.is_some() || known.is_empty() || known.contains_key(c);
        let used: Vec<bool> = seen.columns.iter().map(|c| own(c) && (all || named.has(c))).collect();
        // Nothing is named when a node takes the rows as they are.
        let used = if used.contains(&true) { used } else { vec![true; used.len()] };
        let keep = |list: Vec<String>, want: bool| list.into_iter().zip(&used).filter(|(_, u)| **u == want).map(|(v, _)| v).collect::<Vec<_>>();
        let headers = headers.collect();
        out.push(TestTable { name, headers: keep(headers, true), rows: seen.rows.into_iter().map(|r| keep(r, true)).collect(), left_out: keep(seen.columns.clone(), false).into_iter().filter(own).collect() });
    }
    Ok(out)
}

/// The words in the settings of the nodes that a test runs.
struct Named {
    words: HashSet<String>,
    text: String,
    everything: bool,
}

impl Named {
    fn by(ir: &PipelineIR, target: Option<&str>) -> Self {
        let kinds: Vec<&StageKind> = match target {
            Some(t) => ir.stages.get(t).map(|s| &s.kind).into_iter().collect(),
            None => ir.stages.values().map(|s| &s.kind).filter(|k| !k.is_source()).collect(),
        };
        let mut text = kinds.iter().map(|k| format!("{k:?}")).collect::<Vec<_>>().join(" ");
        if target.is_none() {
            text += &ir.tests.iter().filter(|t| matches!(t, TestSpec::ContractTest { .. })).map(|t| format!(" {t:?}")).collect::<String>();
        }
        let text = text.replace("\\n", " ").replace("\\t", " ").replace('\\', "").to_lowercase();
        let words = text.split(|c: char| !c.is_alphanumeric() && c != '_').map(String::from).collect();
        // The rows of a union must fit each other, though it names no column.
        let everything = target.is_some() && kinds.iter().any(|k| matches!(k, StageKind::TransformUnion { .. }));
        Named { words, text, everything }
    }

    fn has(&self, column: &str) -> bool {
        let c = column.to_lowercase();
        let word = c.chars().all(|c| c.is_alphanumeric() || c == '_');
        self.everything || if word { self.words.contains(&c) } else { self.text.contains(&c) }
    }
}

/// What the test gives now for each table that it expects, to be read by a person.
pub async fn result_of_test(ir: &PipelineIR, test: &TestSpec) -> Result<Vec<TestTable>> {
    let mut test = test.clone();
    let (TestSpec::StageTest { expect, .. } | TestSpec::FlowTest { expect, .. }) = &mut test else {
        bail!("this kind of test has no tables of results");
    };
    let mut names: Vec<String> = std::mem::take(expect).into_keys().collect();
    names.sort();
    let mut out = Vec::new();
    let mut ir = ir.clone();
    for name in names {
        if let TestSpec::StageTest { expect, .. } | TestSpec::FlowTest { expect, .. } = &mut test {
            *expect = HashMap::from([(name.clone(), MarkdownTable { headers: Vec::new(), rows: Vec::new() })]);
        }
        ir.tests.retain(|t| matches!(t, TestSpec::ContractTest { .. }));
        ir.tests.push(test.clone());
        let (outcomes, table) = RESULT
            .scope(Default::default(), async {
                let outcomes = run_pipeline_tests(&ir).await;
                (outcomes, RESULT.with(|r| r.borrow_mut().take()))
            })
            .await;
        if let Some(TestStatus::Failed(why)) = outcomes?.pop().map(|o| o.status) {
            bail!("{why}");
        }
        let table = table.with_context(|| format!("no rows came out for '{name}'"))?;
        out.push(TestTable { name, ..table });
    }
    Ok(out)
}

/// The rows of a test for a node. A header may have the type after the name, as in a test of a flow.
fn input_batch(table: &MarkdownTable, known: &HashMap<String, FieldType>) -> Result<RecordBatch> {
    let mut hints = known.clone();
    let mut headers = Vec::with_capacity(table.headers.len());
    for h in &table.headers {
        match parse_typed_header(h) {
            Ok((name, Some(t))) => {
                hints.insert(name.clone(), t);
                headers.push(name);
            }
            _ => headers.push(h.clone()),
        }
    }
    markdown_table_to_batch(&MarkdownTable { headers, rows: table.rows.clone() }, &hints)
}

/// Execute all offline unit tests declared in a compiled `PipelineIR`.
/// Production `type = "contract"` blocks are reported as `Skipped`.
pub async fn run_pipeline_tests(ir: &PipelineIR) -> Result<Vec<TestOutcome>> {
    let mut outcomes = Vec::new();

    for spec in &ir.tests {
        match spec {
            TestSpec::ContractTest { id, .. } => {
                outcomes.push(TestOutcome {
                    id: id.clone(),
                    target: "contract".to_string(),
                    status: TestStatus::Skipped("production contract (run on batch)".to_string()),
                });
            }
            TestSpec::FnTest {
                id,
                fn_name,
                cases,
            } => {
                let status = run_fn_test(ir, fn_name, cases).await;
                outcomes.push(TestOutcome {
                    id: id.clone(),
                    target: format!("fn:{fn_name}"),
                    status,
                });
            }
            TestSpec::StageTest {
                id,
                target,
                match_mode,
                file,
                tolerance,
                relative_tolerance,
                params,
                inputs,
                expect,
            } => {
                let tol = match Tolerances::parse(tolerance.as_deref(), relative_tolerance.as_deref()) {
                    Ok(t) => t,
                    Err(e) => {
                        outcomes.push(TestOutcome {
                            id: id.clone(),
                            target: target.clone(),
                            status: TestStatus::Failed(format!("{e:#}")),
                        });
                        continue;
                    }
                };
                let status = match ir.stages.get(target).map(|s| &s.kind) {
                    Some(StageKind::SourceFormat { format, .. }) => {
                        if !tol.is_none() {
                            TestStatus::Failed(
                                "'tolerance' and 'relative_tolerance' are not supported for source.file with format_file"
                                    .to_string(),
                            )
                        } else {
                            let day = params.get("biz_date").or_else(|| ir.params.iter().find(|p| p.name == "biz_date")?.default.as_ref());
                            match run_format_test(format, file.as_deref(), day.and_then(|d| d.parse().ok()), *match_mode, inputs, expect) {
                                Ok(()) => TestStatus::Passed,
                                Err(e) => TestStatus::Failed(format!("{e:#}")),
                            }
                        }
                    }
                    Some(_) if ir.stages[target].rules.is_some() && file.is_none() => match run_rules_test(ir, target, *match_mode, tol, params, inputs, expect).await {
                        Ok(()) => TestStatus::Passed,
                        Err(e) => TestStatus::Failed(format!("{e:#}")),
                    },
                    _ if file.is_some() => TestStatus::Failed(format!("'file' is only for a source.file with a format_file, which '{target}' is not")),
                    _ => run_stage_test(ir, target, *match_mode, tol, params, inputs, expect).await,
                };
                outcomes.push(TestOutcome {
                    id: id.clone(),
                    target: target.clone(),
                    status,
                });
            }
            TestSpec::FlowTest {
                id,
                read_files,
                match_mode,
                tolerance,
                relative_tolerance,
                params,
                inputs,
                expect,
            } => {
                let status = run_flow_test(
                    ir,
                    read_files,
                    *match_mode,
                    tolerance.as_deref(),
                    relative_tolerance.as_deref(),
                    params,
                    inputs,
                    expect,
                )
                .await;
                outcomes.push(TestOutcome {
                    id: id.clone(),
                    target: "flow".to_string(),
                    status,
                });
            }
        }
    }

    Ok(outcomes)
}

async fn run_fn_test(ir: &PipelineIR, fn_name: &str, cases: &MarkdownTable) -> TestStatus {
    let Some(def) = ir.functions.get(fn_name) else {
        return TestStatus::Failed(format!("function '{fn_name}' not found"));
    };
    if cases.col_index("expect").is_none() {
        return TestStatus::Failed("fn test table missing 'expect' column".to_string());
    }

    let mut type_hints: HashMap<String, FieldType> = def
        .params
        .iter()
        .map(|(n, t)| (n.clone(), t.clone()))
        .collect();
    type_hints.insert("expect".to_string(), def.returns.clone());

    let batch = match markdown_table_to_batch(cases, &type_hints) {
        Ok(b) => b,
        Err(e) => return TestStatus::Failed(format!("invalid fixture batch: {e:#}")),
    };

    let ctx = SessionContext::new();
    register_builtin_udfs(&ctx);
    if let Err(e) = ctx.register_batch("_cases", batch) {
        return TestStatus::Failed(format!("register_batch failed: {e:#}"));
    }

    let arg_list = def
        .params
        .iter()
        .map(|(n, _)| n.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    let call_expr = format!("{fn_name}({arg_list})");
    let expanded = match inline_functions(&call_expr, &ir.functions) {
        Ok(s) => s,
        Err(e) => return TestStatus::Failed(format!("inline failed: {e:#}")),
    };
    let sql = format!(
        "SELECT CAST(({expanded}) AS {}) AS _actual, expect FROM _cases",
        def.returns.to_sql_type()
    );

    let batches = match ctx.sql(&sql).await {
        Ok(df) => match df.collect().await {
            Ok(b) => b,
            Err(e) => return TestStatus::Failed(format!("fn execution failed: {e:#}")),
        },
        Err(e) => return TestStatus::Failed(format!("fn SQL error: {e:#}")),
    };

    let mut row_num = 1usize;
    for b in batches {
        let actual_col = b.column(0);
        let expect_col = b.column(1);
        for r in 0..b.num_rows() {
            let act = format_cell(actual_col, r);
            let exp = format_cell(expect_col, r);
            if act != exp {
                return TestStatus::Failed(format!(
                    "row {row_num}: expected '{exp}', got '{act}'"
                ));
            }
            row_num += 1;
        }
    }
    TestStatus::Passed
}

/// Clean the rows of `inputs` as if they had come from `file`.
fn run_format_test(
    format: &FormatFiles,
    file: Option<&str>,
    day: Option<chrono::NaiveDate>,
    match_mode: MatchMode,
    inputs: &HashMap<String, MarkdownTable>,
    expect: &HashMap<String, MarkdownTable>,
) -> Result<()> {
    if expect.is_empty() {
        bail!("the test has no expected result, so it checks nothing");
    }
    let (out, refused) = clean_tables(format, file, day, inputs)?;
    if let (Some((_, _, row, why)), None) = (refused.first(), expect.get("reject")) {
        bail!("row {row} of the input is a bad row: {why}");
    }
    for (port, wanted) in expect {
        let batch = match port.as_str() {
            "reject" => {
                let column = |i: usize| -> ArrayRef { Arc::new(refused.iter().map(|r| Some([&r.0, &r.1, &r.3][i].as_str())).collect::<StringArray>()) };
                let rows: ArrayRef = Arc::new(refused.iter().map(|r| Some(r.2 as i64)).collect::<Int64Array>());
                RecordBatch::try_from_iter([("_source_file", column(0)), ("record", column(1)), ("_source_row", rows), ("_reject_reason", column(2))])?
            }
            p => match out.get(if format.has_kinds() { p } else { "" }) {
                Some(b) if format.has_kinds() || matches!(p, "out" | "valid") => b.clone(),
                _ => bail!("the source has no output '{port}'"),
            },
        };
        let mode = if port == "reject" { MatchMode::Subset } else { match_mode };
        compare_batches_to_table(&[batch], wanted, mode, Tolerances::default()).with_context(|| format!("port '{port}'"))?;
    }
    Ok(())
}

/// The rules of a source, on rows as they are read.
async fn run_rules_test(
    ir: &PipelineIR,
    target: &str,
    match_mode: MatchMode,
    tol: Tolerances,
    params: &HashMap<String, String>,
    inputs: &HashMap<String, MarkdownTable>,
    expect: &HashMap<String, MarkdownTable>,
) -> Result<()> {
    if expect.is_empty() {
        bail!("the test has no expected result, so it checks nothing");
    }
    let stage = &ir.stages[target];
    let rules = stage.rules.as_ref().context("the source has no rules")?;
    let given = match inputs.iter().collect::<Vec<_>>().as_slice() {
        [(name, t)] if *name == "main" || *name == target => *t,
        _ => bail!("the test of a source has one Input, 'main', with the rows as they are read"),
    };
    let types = InputTypes::new(ir, stage, &build_test_params(ir, params)).await;
    let (good, bad) = clean_rows(rules, &ir.defaults.root, input_batch(given, &types.of("main"))?)?;
    if let (Some((row, why)), None) = (bad.first(), expect.get("reject")) {
        bail!("row {} of the input is a bad row: {why}", row + 1);
    }
    for (port, wanted) in expect {
        let (batch, mode) = match port.as_str() {
            "out" | "valid" => (good.clone(), match_mode),
            "reject" => {
                let rows: ArrayRef = Arc::new(bad.iter().map(|b| Some(b.0 as i64 + 1)).collect::<Int64Array>());
                let why: ArrayRef = Arc::new(bad.iter().map(|b| Some(b.1.as_str())).collect::<StringArray>());
                (RecordBatch::try_from_iter([("_source_row", rows), ("_reject_reason", why)])?, MatchMode::Subset)
            }
            _ => bail!("the source has no output '{port}'"),
        };
        compare_batches_to_table(&[batch], wanted, mode, tol).with_context(|| format!("port '{port}'"))?;
    }
    Ok(())
}

/// A test may leave out a date that is worked out from its `biz_date`, such as `last_month_end_business`.
fn worked_out(ir: &PipelineIR, params: &HashMap<String, ParamValue>, value: &str) -> Option<String> {
    let word = ir::calendar::DayWord::parse(value)?;
    let day = ir::dates::parse_day(&params.get("biz_date")?.value)?;
    let (id, named) = ir.defaults.calendar.as_ref().map_or((ir::defaults::CALENDAR, false), |c| (c, true));
    Some(ir::calendar::Workdays::load(&ir.defaults.root, id, named, day).day(word).ok()?.to_string())
}

fn build_test_params(ir: &PipelineIR, test_params: &HashMap<String, String>) -> HashMap<String, ParamValue> {
    let mut param_map: HashMap<String, ParamValue> = HashMap::new();
    for def in &ir.params {
        if let Some(v) = test_params.get(&def.name) {
            param_map.insert(
                def.name.clone(),
                ParamValue {
                    value: v.clone(),
                    param_type: def.param_type.clone(),
                    source: ParamSource::Runtime,
                },
            );
        } else if let Some(d) = &def.default {
            param_map.insert(
                def.name.clone(),
                ParamValue {
                    value: d.clone(),
                    param_type: def.param_type.clone(),
                    source: ParamSource::Default,
                },
            );
        }
    }
    let days: Vec<(String, String)> = param_map
        .iter()
        .filter(|(_, p)| p.param_type == ir::FieldType::Date)
        .filter_map(|(n, p)| Some((n.clone(), worked_out(ir, &param_map, &p.value)?)))
        .collect();
    for (name, day) in days {
        param_map.entry(name).and_modify(|p| p.value = day);
    }
    param_map
}

async fn run_stage_test(
    ir: &PipelineIR,
    target: &str,
    match_mode: MatchMode,
    tol: Tolerances,
    test_params: &HashMap<String, String>,
    inputs: &HashMap<String, MarkdownTable>,
    expect: &HashMap<String, MarkdownTable>,
) -> TestStatus {
    let Some(stage) = ir.stages.get(target) else {
        return TestStatus::Failed(match ir.aliases.contains_key(target) {
            true => format!("'{target}' is a subflow; put the tests of its nodes in its own file"),
            false => format!("target stage '{target}' not found"),
        });
    };
    if expect.is_empty() {
        return TestStatus::Failed("the test has no expected result, so it checks nothing".to_string());
    }

    let ctx = SessionContext::new();
    register_builtin_udfs(&ctx);

    let param_map = build_test_params(ir, test_params);

    let types = InputTypes::new(ir, stage, &param_map).await;

    for (alias, tbl) in inputs {
        let batch = match input_batch(tbl, &types.of(alias)) {
            Ok(b) => b,
            Err(e) => return TestStatus::Failed(format!("input '{alias}' error: {e:#}")),
        };
        if let Err(e) = ctx.register_batch(alias, batch) {
            return TestStatus::Failed(format!("failed to register input '{alias}': {e:#}"));
        }
    }

    match &stage.kind {
        StageKind::TransformSql { compiled_sql, .. } => {
            let expected = match expect.get("out").or_else(|| expect.get("valid")) {
                Some(t) => t,
                None => {
                    return TestStatus::Failed(
                        "transform.sql test requires [expect].out or [expect].valid".to_string(),
                    );
                }
            };
            match exec_sql_and_compare(&ctx, compiled_sql, &param_map, expected, match_mode, tol).await {
                Ok(()) => TestStatus::Passed,
                Err(e) => TestStatus::Failed(format!("{e:#}")),
            }
        }
        StageKind::TransformMap { input, outputs, .. } => {
            // Also register the single input under its normalized upstream stage name if fixture uses `main`.
            let normalized_input = ir::normalize_table_ref(input);
            if ctx.table_exist(&normalized_input).unwrap_or(false) == false {
                if let Some(main_tbl) = inputs.get("main") {
                    if let Ok(b) = input_batch(main_tbl, &types.of("main")) {
                        let _ = ctx.register_batch(&normalized_input, b);
                    }
                }
            }

            for (port, expected_tbl) in expect {
                let Some(out_def) = outputs.iter().find(|o| o.port == *port) else {
                    return TestStatus::Failed(format!(
                        "stage '{target}' has no output port '{port}'"
                    ));
                };
                if let Err(e) =
                    exec_sql_and_compare(&ctx, &out_def.compiled_sql, &param_map, expected_tbl, match_mode, tol)
                        .await
                {
                    return TestStatus::Failed(format!("port '{port}': {e:#}"));
                }
            }
            TestStatus::Passed
        }
        StageKind::TransformFsm {
            initial_state,
            pools,
            base_score,
            pool_col,
            score_col,
            path_col,
            reasons_col,
            max_steps,
            transitions,
            ..
        } => {
            let main_tbl = match inputs.get("main") {
                Some(t) => t,
                None => return TestStatus::Failed("transform.fsm test requires Input 'main'".to_string()),
            };
            let main_b = match input_batch(main_tbl, &types.of("main")) {
                Ok(b) => b,
                Err(e) => return TestStatus::Failed(format!("input 'main' error: {e:#}")),
            };
            let fsm_cfg = FsmConfig {
                initial_state: initial_state.clone(),
                pools: pools.clone(),
                base_score: *base_score,
                pool_col: pool_col.clone(),
                score_col: score_col.clone(),
                path_col: path_col.clone(),
                reasons_col: reasons_col.clone(),
                max_steps: *max_steps,
                transitions: transitions
                    .iter()
                    .map(|t| FsmTransitionSpec {
                        state: t.state.clone(),
                        when: t.when.clone(),
                        target: t.target.clone(),
                        score_delta: t.score_delta,
                        reason: t.reason.clone(),
                    })
                    .collect(),
            };
            let out_batches = match execute_decision_fsm(&[main_b], &fsm_cfg) {
                Ok(b) => b,
                Err(e) => return TestStatus::Failed(format!("{e:#}")),
            };
            for (port, expected_tbl) in expect {
                if let Err(e) = compare_batches_to_table(&out_batches, expected_tbl, match_mode, tol) {
                    return TestStatus::Failed(format!("port '{port}': {e:#}"));
                }
            }
            TestStatus::Passed
        }
        kind @ StageKind::TransformWaterfall { .. } => {
            let Some(s_tbl) = inputs.get("supply") else {
                return TestStatus::Failed("transform.waterfall test requires Input 'supply'".to_string());
            };
            let Some(d_tbl) = inputs.get("demand") else {
                return TestStatus::Failed("transform.waterfall test requires Input 'demand'".to_string());
            };
            let Some(l_tbl) = inputs.get("links") else {
                return TestStatus::Failed("transform.waterfall test requires Input 'links'".to_string());
            };
            let s_b = match input_batch(s_tbl, &types.of("supply")) {
                Ok(b) => b,
                Err(e) => return TestStatus::Failed(format!("input 'supply' error: {e:#}")),
            };
            let d_b = match input_batch(d_tbl, &types.of("demand")) {
                Ok(b) => b,
                Err(e) => return TestStatus::Failed(format!("input 'demand' error: {e:#}")),
            };
            let l_b = match input_batch(l_tbl, &types.of("links")) {
                Ok(b) => b,
                Err(e) => return TestStatus::Failed(format!("input 'links' error: {e:#}")),
            };
            let wf_cfg = match waterfall_config(kind, slice::from_ref(&s_b), slice::from_ref(&d_b), slice::from_ref(&l_b)) {
                Ok(c) => c,
                Err(e) => return TestStatus::Failed(format!("{e:#}")),
            };
            let out = match execute_waterfall(&[s_b], &[d_b], &[l_b], &wf_cfg) {
                Ok(o) => o,
                Err(e) => return TestStatus::Failed(format!("{e:#}")),
            };
            for (port, expected_tbl) in expect {
                let target_batches = match port.as_str() {
                    "demand_residuals" => &out.demand_residuals,
                    "supply_residuals" => &out.supply_residuals,
                    _ => &out.allocations,
                };
                if let Err(e) = compare_batches_to_table(target_batches, expected_tbl, match_mode, tol) {
                    return TestStatus::Failed(format!("port '{port}': {e:#}"));
                }
            }
            TestStatus::Passed
        }
        kind @ (StageKind::TransformJoin { .. }
        | StageKind::TransformLookup { .. }
        | StageKind::TransformChangeCapture { .. }
        | StageKind::TransformSurrogateKey { .. }
        | StageKind::TransformAggregate { .. }
        | StageKind::TransformPivot { .. }
        | StageKind::TransformUnpivot { .. }
        | StageKind::TransformUnion { .. }) => {
            let mut batches = Vec::new();
            for (alias, reference) in kind.inputs() {
                // A lone input may be called `main`; inputs of a union go by their stage name.
                let table = normalize_table_ref(reference);
                let names = [alias.unwrap_or(&table), reference, "main"];
                let names = if alias.is_some() { &names[..1] } else { &names[..] };
                let Some(tbl) = names.iter().find_map(|n| inputs.get(*n)) else {
                    return TestStatus::Failed(format!("{} test requires Input '{}'", kind.type_name(), names[0]));
                };
                match input_batch(tbl, &types.of(names[0])) {
                    Ok(b) => batches.push((reference.to_string(), b)),
                    Err(e) => return TestStatus::Failed(format!("input '{}' error: {e:#}", names[0])),
                }
            }
            let resolved = ResolvedParams { params: param_map, ..Default::default() };
            let out = match run_single_stage(ir, &resolved, stage, batches).await {
                Ok(o) => o,
                Err(e) => return TestStatus::Failed(format!("{e:#}")),
            };
            for (port, expected_tbl) in expect {
                let key = if port == "reject" { "reject" } else { "out" };
                let Some(actual) = out.get(key) else {
                    return TestStatus::Failed(format!("{} has no port '{port}'", kind.type_name()));
                };
                if let Err(e) = compare_batches_to_table(actual, expected_tbl, match_mode, tol) {
                    return TestStatus::Failed(format!("port '{port}': {e:#}"));
                }
            }
            TestStatus::Passed
        }
        other => TestStatus::Failed(format!("offline stage test unsupported for {other:?}")),
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_flow_test(
    ir: &PipelineIR,
    read_files: &[String],
    match_mode: MatchMode,
    tolerance: Option<&str>,
    relative_tolerance: Option<&str>,
    test_params: &HashMap<String, String>,
    inputs: &HashMap<String, MarkdownTable>,
    expect: &HashMap<String, MarkdownTable>,
) -> TestStatus {
    match run_flow_test_inner(ir, read_files, match_mode, tolerance, relative_tolerance, test_params, inputs, expect).await {
        Ok(()) => TestStatus::Passed,
        Err(e) => TestStatus::Failed(format!("{e:#}")),
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_flow_test_inner(
    ir: &PipelineIR,
    read_files: &[String],
    match_mode: MatchMode,
    tolerance: Option<&str>,
    relative_tolerance: Option<&str>,
    test_params: &HashMap<String, String>,
    inputs: &HashMap<String, MarkdownTable>,
    expect: &HashMap<String, MarkdownTable>,
) -> Result<()> {
    let tol = Tolerances::parse(tolerance, relative_tolerance)?;
    if expect.is_empty() {
        bail!("the test has no expected result, so it checks nothing");
    }

    let param_map = build_test_params(ir, test_params);
    let param_texts: HashMap<String, String> =
        param_map.iter().map(|(k, v)| (k.clone(), v.value.clone())).collect();
    let ir = ir.with_formats(&param_texts)?;
    let ir = ir.as_ref();

    for id in &ir.topo_order {
        let Some(stage) = ir.stages.get(id) else { continue };
        match &stage.kind {
            StageKind::ExecDb { .. }
            | StageKind::TransformScd2 { .. }
            | StageKind::TransformSurrogateKey { .. } => {
                bail!(
                    "stage '{}' ({}) is not supported in flow tests because it touches external state or a database",
                    id,
                    stage.kind.type_name()
                );
            }
            _ => {}
        }
    }

    let mut sink_inputs: HashMap<String, String> = HashMap::new();
    for (id, stage) in &ir.stages {
        if let Some(inp) = stage.kind.sink_input() {
            sink_inputs.insert(id.clone(), inp.to_string());
        }
    }
    for id in &ir.topo_order {
        let Some(stage) = ir.stages.get(id) else { continue };
        if stage.kind.is_sink() {
            continue;
        }
        for (_, inp) in stage.kind.inputs() {
            let root = inp.split('.').next().unwrap_or(inp);
            if sink_inputs.contains_key(root) {
                bail!(
                    "stage '{id}' reads '{inp}', which requires a database connection and is not supported in flow tests"
                );
            }
        }
    }

    let mut expect_keys: Vec<&String> = expect.keys().collect();
    expect_keys.sort();
    let mut outputs: Vec<(String, String)> = Vec::with_capacity(expect_keys.len());
    for key in &expect_keys {
        outputs.push(((*key).clone(), resolve_flow_expect(ir, key)?));
    }

    let mut rewritten_tests = Vec::new();
    let mut contract_refs: HashSet<String> = HashSet::new();
    for t in &ir.tests {
        let TestSpec::ContractTest { id, assertion, tolerance, on_fail } = t else { continue };
        let rewritten = rewrite_contract_sinks(assertion, &sink_inputs)?;
        let contract = parse_contract(id, &rewritten)?;
        for term in contract.terms() {
            contract_refs.insert(term.stage.clone());
        }
        rewritten_tests.push(TestSpec::ContractTest {
            id: id.clone(),
            assertion: rewritten,
            tolerance: tolerance.clone(),
            on_fail: on_fail.clone(),
        });
    }

    let mut input_keys: Vec<&String> = inputs.keys().collect();
    input_keys.sort();
    let mut provided: HashMap<String, RecordBatch> = HashMap::new();
    for key in input_keys {
        let tbl = &inputs[key];
        let (root, port) = key.split_once('.').map_or((key.as_str(), None), |(a, b)| (a, Some(b)));
        let Some(stage) = ir.stages.get(root) else {
            bail!("input '{key}' is not a source node (no stage named '{root}')");
        };
        if !stage.kind.is_source() {
            bail!(
                "input '{key}' is not a source node ('{root}' is a {})",
                stage.kind.type_name()
            );
        }
        let Some(schema) = stage.source_schema(port) else {
            bail!("source '{root}' has no output '{key}'");
        };
        let allow_lineage = port.is_none() && stage.kind.reject_route().is_some();
        let batch = build_flow_input_batch(key, tbl, &schema, allow_lineage)?;
        provided.insert(key.clone(), batch);
    }

    let reads_file = |id: &str| read_files.iter().any(|f| f == id);
    for id in read_files {
        let Some(stage) = ir.stages.get(id) else { bail!("read_files: there is no node '{id}'") };
        let from_file = stage.kind.type_name() == "source.file" && stage.remote.is_none();
        if !from_file || !stage.kind.is_source() {
            bail!("read_files: '{id}' does not read a file of this computer");
        }
        if inputs.keys().any(|k| k.split('.').next() == Some(id.as_str())) {
            bail!("read_files: '{id}' also has an Input; keep one of them");
        }
    }

    let mut used_refs: HashSet<String> = HashSet::new();
    for stage in ir.stages.values() {
        for (_, inp) in stage.kind.inputs() {
            used_refs.insert(inp.to_string());
        }
        if let StageKind::TransformSql { sql, .. } = &stage.kind {
            for (id, s) in &ir.stages {
                if s.kind.is_source() && sql.contains(&format!("{id}_reject")) {
                    used_refs.insert(format!("{id}.reject"));
                }
            }
        }
    }
    used_refs.extend(contract_refs.iter().cloned());
    used_refs.extend(outputs.iter().map(|(_, r)| r.clone()));

    let mut sorted_used: Vec<&String> = used_refs.iter().collect();
    sorted_used.sort();
    for reference in sorted_used {
        let (root, port) = reference
            .split_once('.')
            .map_or((reference.as_str(), None), |(a, b)| (a, Some(b)));
        let Some(stage) = ir.stages.get(root) else { continue };
        if !stage.kind.is_source() || provided.contains_key(reference) || reads_file(root) {
            continue;
        }
        if port == Some("reject") {
            let Some(schema) = stage.source_schema(Some("reject")) else {
                bail!("cannot synthesize empty '{reference}': source '{root}' has no reject schema");
            };
            provided.insert(reference.clone(), empty_batch_for_schema(&schema)?);
        } else {
            bail!("missing Input for source '{reference}'; to read its own file, add it to read_files");
        }
    }

    let mut done_stages: HashSet<String> = HashSet::new();
    let mut valid_counts: HashMap<String, u64> = HashMap::new();
    let mut reject_counts: HashMap<String, u64> = HashMap::new();
    let mut call_inputs: Vec<(String, RecordBatch)> = Vec::new();
    let mut provided_keys: Vec<String> = provided.keys().cloned().collect();
    provided_keys.sort();
    for key in provided_keys {
        let batch = provided.remove(&key).unwrap();
        let rows = batch.num_rows() as u64;
        let (root, port) = key.split_once('.').map_or((key.as_str(), None), |(a, b)| (a, Some(b)));
        done_stages.insert(root.to_string());
        if port == Some("reject") {
            *reject_counts.entry(root.to_string()).or_default() += rows;
        } else {
            *valid_counts.entry(root.to_string()).or_default() += rows;
        }
        call_inputs.push((normalize_table_ref(&key), batch));
    }
    let mut source_counts: HashMap<String, SourceCounts> = HashMap::new();
    for root in &done_stages {
        let valid = valid_counts.get(root).copied().unwrap_or(0);
        let reject = reject_counts.get(root).copied().unwrap_or(0);
        source_counts.insert(
            root.clone(),
            SourceCounts { raw_rows: valid + reject, valid_rows: valid, reject_rows: reject },
        );
    }

    let mut flow_ir = ir.clone();
    flow_ir.tests = rewritten_tests;
    flow_ir.outputs = outputs;
    flow_ir.stages.retain(|id, s| {
        if s.kind.is_sink() {
            return false;
        }
        if s.kind.is_source() && !done_stages.contains(id) && !reads_file(id) {
            return false;
        }
        true
    });
    for (id, s) in &mut flow_ir.stages {
        if s.kind.is_source() && !reads_file(id) {
            let schema = s.kind.source_schema(None).unwrap_or_default();
            s.kind = StageKind::FlowInput { schema };
            s.remote = None;
            s.command = None;
            s.rules = None;
            s.dependencies.clear();
        }
    }
    flow_ir.topo_order.retain(|id| flow_ir.stages.contains_key(id));

    let mut resolved =
        ResolvedParams { params: param_map, project_root: ir.defaults.root.clone(), ..Default::default() };
    if !read_files.is_empty() {
        // Only the folders and other plain settings; a test gets no connections.
        for set in &ir.param_sets {
            resolved.env.extend(load_param_set(&ir.defaults.root, set, "dev")?);
        }
    }
    let cfg = EngineConfig { emit_audit_bundle: false, ..Default::default() };
    let shared = prepare(&flow_ir, &resolved, &cfg).await?;
    let reply = call_test(&flow_ir, &resolved, &cfg, &shared, call_inputs, done_stages, source_counts).await?;

    for (name, batches) in &reply.outputs {
        compare_batches_to_table(batches, &expect[name], match_mode, tol)
            .with_context(|| format!("expect '{name}'"))?;
    }
    Ok(())
}

fn resolve_flow_expect(ir: &PipelineIR, key: &str) -> Result<String> {
    let actual = ir.actual_ref(key);
    let (root, port) = actual.split_once('.').map_or((actual, None), |(a, b)| (a, Some(b)));
    let Some(stage) = ir.stages.get(root) else {
        bail!("expect '{key}' refers to unknown stage '{root}'");
    };
    if let Some(inp) = stage.kind.sink_input() {
        return match port {
            None => Ok(inp.to_string()),
            Some("reject") if matches!(stage.kind, StageKind::SinkDb { .. }) => {
                bail!("expect '{key}': sink.db reject output is not supported in flow tests without a database")
            }
            Some(p) => bail!("expect '{key}': sink '{root}' has no output port '{p}'"),
        };
    }
    match &stage.kind {
        StageKind::TransformMap { outputs, .. } => {
            let Some(p) = port else {
                let ports: Vec<_> = outputs.iter().map(|o| format!("{root}.{}", o.port)).collect();
                bail!("expect '{key}': stage '{root}' has named outputs; choose one of: {}", ports.join(", "));
            };
            if !outputs.iter().any(|o| o.port == p) {
                bail!("expect '{key}': stage '{root}' has no output port '{p}'");
            }
        }
        StageKind::TransformLookup { .. } => {
            if let Some(p) = port.filter(|p| *p != "reject") {
                bail!("expect '{key}': stage '{root}' has no output port '{p}'");
            }
        }
        StageKind::TransformWaterfall { .. } => {
            if let Some(p) = port.filter(|p| !matches!(*p, "allocations" | "demand_residuals" | "supply_residuals")) {
                bail!("expect '{key}': stage '{root}' has no output port '{p}'");
            }
        }
        k if k.is_source() => {
            if stage.source_schema(port).is_none() {
                bail!("expect '{key}': source '{root}' has no output '{actual}'");
            }
        }
        _ => {
            if let Some(p) = port {
                bail!("expect '{key}': stage '{root}' has no output port '{p}'");
            }
        }
    }
    Ok(actual.to_string())
}

fn rewrite_contract_sinks(assertion: &str, sink_inputs: &HashMap<String, String>) -> Result<String> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(r"\b([A-Za-z_][A-Za-z0-9_]*(?:\.[a-z_][A-Za-z0-9_]*)?)\.(RAW_COUNT|COUNT|PARSED|GROUP_BY)\b")
            .expect("valid contract rewrite regex")
    });
    let mut err = None;
    let out = re.replace_all(assertion, |c: &Captures| {
        let stage_ref = &c[1];
        if let Some(inp) = sink_inputs.get(stage_ref) {
            return format!("{inp}.{}", &c[2]);
        }
        if let Some((root, "reject")) = stage_ref.split_once('.') {
            if sink_inputs.contains_key(root) {
                err.get_or_insert_with(|| {
                    format!("contract refers to '{stage_ref}', which requires a database connection")
                });
            }
        }
        c[0].to_string()
    });
    if let Some(msg) = err {
        bail!("{msg}");
    }
    Ok(out.into_owned())
}

fn build_flow_input_batch(
    input_name: &str,
    table: &MarkdownTable,
    schema: &[ColumnSpec],
    allow_lineage: bool,
) -> Result<RecordBatch> {
    if !schema.is_empty() {
        let mut seen = HashSet::new();
        let mut extra_lineage: Vec<(&str, FieldType)> = Vec::new();
        for h in &table.headers {
            if !seen.insert(h.as_str()) {
                bail!("input '{input_name}' has duplicate column '{h}'");
            }
            if schema.iter().any(|c| c.name == *h) {
                continue;
            }
            if allow_lineage && h == "_source_file" {
                extra_lineage.push(("_source_file", FieldType::String));
                continue;
            }
            if allow_lineage && h == "_source_row" {
                extra_lineage.push(("_source_row", FieldType::Int64));
                continue;
            }
            let known: Vec<&str> = schema.iter().map(|c| c.name.as_str()).collect();
            bail!(
                "input '{input_name}' has unknown column '{h}' (source schema has: {})",
                known.join(", ")
            );
        }
        let mut ordered_headers = Vec::with_capacity(schema.len() + extra_lineage.len());
        let mut type_hints = HashMap::with_capacity(schema.len() + extra_lineage.len());
        let mut col_map: Vec<Option<usize>> = Vec::with_capacity(schema.len() + extra_lineage.len());
        for c in schema {
            ordered_headers.push(c.name.clone());
            type_hints.insert(c.name.clone(), c.field_type.clone());
            col_map.push(table.col_index(&c.name));
        }
        for (name, ft) in extra_lineage {
            ordered_headers.push(name.to_string());
            type_hints.insert(name.to_string(), ft);
            col_map.push(table.col_index(name));
        }
        let ordered_rows: Vec<Vec<Option<String>>> = table
            .rows
            .iter()
            .map(|row| col_map.iter().map(|idx| idx.and_then(|i| row[i].clone())).collect())
            .collect();
        let ordered = MarkdownTable { headers: ordered_headers, rows: ordered_rows };
        return markdown_table_to_batch(&ordered, &type_hints)
            .with_context(|| format!("input '{input_name}'"));
    }

    // Schemaless source: headers may carry types such as `ead decimal(18, 2)`.
    let mut headers = Vec::with_capacity(table.headers.len());
    let mut type_hints = HashMap::new();
    let mut seen = HashSet::new();
    for raw in &table.headers {
        let (name, hint) = parse_typed_header(raw).with_context(|| format!("input '{input_name}'"))?;
        if !seen.insert(name.clone()) {
            bail!("input '{input_name}' has duplicate column '{name}'");
        }
        if let Some(ft) = hint {
            type_hints.insert(name.clone(), ft);
        }
        headers.push(name);
    }
    let clean = MarkdownTable { headers, rows: table.rows.clone() };
    markdown_table_to_batch(&clean, &type_hints).with_context(|| format!("input '{input_name}'"))
}

fn parse_typed_header(raw: &str) -> Result<(String, Option<FieldType>)> {
    let trimmed = raw.trim();
    let Some((name, ty_raw)) = trimmed.split_once(char::is_whitespace) else {
        return Ok((trimmed.to_string(), None));
    };
    let ty_str = ty_raw.trim();
    if ty_str.is_empty() {
        return Ok((name.to_string(), None));
    }
    let spec = parse_column_spec(name, ty_str, true)
        .with_context(|| format!("invalid type '{ty_str}' in input header '{raw}'"))?;
    Ok((name.to_string(), Some(spec.field_type)))
}

fn empty_batch_for_schema(schema: &[ColumnSpec]) -> Result<RecordBatch> {
    let empty = MarkdownTable {
        headers: schema.iter().map(|c| c.name.clone()).collect(),
        rows: Vec::new(),
    };
    let hints: HashMap<String, FieldType> =
        schema.iter().map(|c| (c.name.clone(), c.field_type.clone())).collect();
    markdown_table_to_batch(&empty, &hints)
}

#[derive(Debug, Clone, Copy, Default)]
struct Tolerances {
    abs: Option<(i128, u32)>,
    rel: Option<f64>,
}

impl Tolerances {
    fn parse(abs: Option<&str>, rel: Option<&str>) -> Result<Self> {
        let abs = abs
            .map(|s| parse_nonneg_decimal(s).map_err(|m| anyhow::anyhow!("invalid tolerance '{s}': {m}")))
            .transpose()?;
        let rel = rel
            .map(|s| parse_nonneg_f64(s).map_err(|m| anyhow::anyhow!("invalid relative_tolerance '{s}': {m}")))
            .transpose()?;
        Ok(Self { abs, rel })
    }

    fn is_none(&self) -> bool {
        self.abs.is_none() && self.rel.is_none()
    }
}

#[derive(Debug, Clone)]
enum ApproxCell {
    Null,
    Dec(i128, u32),
    Float(f64),
    Invalid(String),
}

fn is_approx_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
            | DataType::Float16
            | DataType::Float32
            | DataType::Float64
    )
}

fn norm_dec(mut m: i128, mut s: u32) -> (i128, u32) {
    if m == 0 {
        return (0, 0);
    }
    while s > 0 && m % 10 == 0 {
        m /= 10;
        s -= 1;
    }
    (m, s)
}

fn split_dec(m: i128, s: u32) -> (i128, u128) {
    if s == 0 {
        return (m, 0);
    }
    let base = 10i128.pow(s);
    (m.div_euclid(base), m.rem_euclid(base) as u128)
}

fn cmp_dec(a: (i128, u32), b: (i128, u32)) -> Ordering {
    let (am, as_) = norm_dec(a.0, a.1);
    let (bm, bs) = norm_dec(b.0, b.1);
    let (qa, ra) = split_dec(am, as_);
    let (qb, rb) = split_dec(bm, bs);
    qa.cmp(&qb).then_with(|| {
        let s = as_.max(bs);
        let ra = ra * 10u128.pow(s - as_);
        let rb = rb * 10u128.pow(s - bs);
        ra.cmp(&rb)
    })
}

/// Exact `|a - b| <= tol` using integer arithmetic only (no floating-point conversion).
fn dec_within_abs(a: (i128, u32), b: (i128, u32), tol: (i128, u32)) -> bool {
    let (a, b) = if cmp_dec(a, b) == Ordering::Less { (b, a) } else { (a, b) };
    let (am, as_) = norm_dec(a.0, a.1);
    let (bm, bs) = norm_dec(b.0, b.1);
    let (tm, ts) = norm_dec(tol.0, tol.1);
    let (qa, ra) = split_dec(am, as_);
    let (qb, rb) = split_dec(bm, bs);
    let (qt, rt) = split_dec(tm, ts);
    let qt = qt as u128;

    let ab_s = as_.max(bs);
    let ra = ra * 10u128.pow(ab_s - as_);
    let rb = rb * 10u128.pow(ab_s - bs);
    let dq = qa.abs_diff(qb);
    let (diff_q, diff_r) = if ra >= rb {
        (dq, ra - rb)
    } else {
        (dq - 1, 10u128.pow(ab_s) + ra - rb)
    };
    if diff_q != qt {
        return diff_q < qt;
    }
    let s = ab_s.max(ts);
    let diff_r = diff_r * 10u128.pow(s - ab_s);
    let rt = rt * 10u128.pow(s - ts);
    diff_r <= rt
}

fn dec_to_f64(m: i128, s: u32) -> f64 {
    (m as f64) / 10f64.powi(s as i32)
}

fn dec_within_rel(a: (i128, u32), b: (i128, u32), rel: f64) -> bool {
    if rel == 0.0 {
        return cmp_dec(a, b) == Ordering::Equal;
    }
    let af = dec_to_f64(a.0, a.1);
    let bf = dec_to_f64(b.0, b.1);
    (af - bf).abs() <= rel * af.abs().max(bf.abs())
}

fn float_within(a: f64, b: f64, tol: Tolerances) -> bool {
    if a.is_nan() || b.is_nan() {
        return false;
    }
    let diff = (a - b).abs();
    let abs_ok = tol.abs.is_some_and(|(m, s)| diff <= dec_to_f64(m, s));
    let rel_ok = tol.rel.is_some_and(|r| diff <= r * a.abs().max(b.abs()));
    abs_ok || rel_ok
}

fn parse_signed_decimal(raw: &str) -> Option<(i128, u32)> {
    let s = raw.trim();
    if let Some(rest) = s.strip_prefix('-') {
        let (m, scale) = parse_nonneg_decimal(rest).ok()?;
        Some((-m, scale))
    } else if let Some(rest) = s.strip_prefix('+') {
        parse_nonneg_decimal(rest).ok()
    } else {
        parse_nonneg_decimal(s).ok()
    }
}

fn extract_approx(col: &ArrayRef, row: usize) -> ApproxCell {
    if matches!(col.data_type(), DataType::Null) || col.is_null(row) {
        return ApproxCell::Null;
    }
    match col.data_type() {
        DataType::Decimal128(_, scale) => {
            let v = col.as_any().downcast_ref::<Decimal128Array>().unwrap().value(row);
            if *scale >= 0 {
                ApproxCell::Dec(v, *scale as u32)
            } else {
                match 10i128.checked_pow((-*scale) as u32).and_then(|m| v.checked_mul(m)) {
                    Some(scaled) => ApproxCell::Dec(scaled, 0),
                    None => ApproxCell::Float((v as f64) * 10f64.powi(-(*scale as i32))),
                }
            }
        }
        DataType::Float64 => ApproxCell::Float(col.as_any().downcast_ref::<Float64Array>().unwrap().value(row)),
        DataType::Float32 => ApproxCell::Float(col.as_any().downcast_ref::<Float32Array>().unwrap().value(row) as f64),
        _ => {
            let s = format_cell(col, row);
            match parse_signed_decimal(&s) {
                Some((m, sc)) => ApproxCell::Dec(m, sc),
                None => match s.parse::<f64>() {
                    Ok(v) if !v.is_nan() => ApproxCell::Float(v),
                    _ => ApproxCell::Invalid(s),
                },
            }
        }
    }
}

fn parse_expected_approx(cell: Option<&str>, dt: &DataType) -> ApproxCell {
    let Some(raw) = cell else { return ApproxCell::Null };
    match dt {
        DataType::Float16 | DataType::Float32 | DataType::Float64 => match raw.trim().parse::<f64>() {
            Ok(v) if !v.is_nan() => ApproxCell::Float(v),
            _ => ApproxCell::Invalid(raw.to_string()),
        },
        _ => match parse_signed_decimal(raw) {
            Some((m, s)) => ApproxCell::Dec(m, s),
            None => ApproxCell::Invalid(raw.to_string()),
        },
    }
}

fn cmp_approx(a: &ApproxCell, b: &ApproxCell) -> Ordering {
    match (a, b) {
        (ApproxCell::Null, ApproxCell::Null) => Ordering::Equal,
        (ApproxCell::Null, _) => Ordering::Less,
        (_, ApproxCell::Null) => Ordering::Greater,
        (ApproxCell::Invalid(x), ApproxCell::Invalid(y)) => x.cmp(y),
        (ApproxCell::Invalid(_), _) => Ordering::Greater,
        (_, ApproxCell::Invalid(_)) => Ordering::Less,
        (ApproxCell::Dec(am, as_), ApproxCell::Dec(bm, bs)) => cmp_dec((*am, *as_), (*bm, *bs)),
        (ApproxCell::Float(af), ApproxCell::Float(bf)) => af.total_cmp(bf),
        (ApproxCell::Dec(am, as_), ApproxCell::Float(bf)) => dec_to_f64(*am, *as_).total_cmp(bf),
        (ApproxCell::Float(af), ApproxCell::Dec(bm, bs)) => af.total_cmp(&dec_to_f64(*bm, *bs)),
    }
}

fn approx_equal(a: &ApproxCell, b: &ApproxCell, tol: Tolerances) -> bool {
    match (a, b) {
        (ApproxCell::Null, ApproxCell::Null) => true,
        (ApproxCell::Dec(am, as_), ApproxCell::Dec(bm, bs)) => {
            let abs_ok = tol.abs.is_some_and(|t| dec_within_abs((*am, *as_), (*bm, *bs), t));
            let rel_ok = tol.rel.is_some_and(|r| dec_within_rel((*am, *as_), (*bm, *bs), r));
            abs_ok || rel_ok
        }
        (ApproxCell::Float(af), ApproxCell::Float(bf)) => float_within(*af, *bf, tol),
        (ApproxCell::Dec(am, as_), ApproxCell::Float(bf)) => float_within(dec_to_f64(*am, *as_), *bf, tol),
        (ApproxCell::Float(af), ApproxCell::Dec(bm, bs)) => float_within(*af, dec_to_f64(*bm, *bs), tol),
        _ => false,
    }
}

async fn exec_sql_and_compare(
    ctx: &SessionContext,
    sql: &str,
    params: &HashMap<String, ParamValue>,
    expected: &MarkdownTable,
    match_mode: MatchMode,
    tol: Tolerances,
) -> Result<()> {
    let df = ctx.sql(sql).await.context("SQL error")?;
    let bound = bind_sql_params(sql, params)?;
    let df = if bound.is_empty() {
        df
    } else {
        df.with_param_values(bound)?
    };
    let batches = df.collect().await.context("execution error")?;
    compare_batches_to_table(&batches, expected, match_mode, tol)
}

fn compare_batches_to_table(
    batches: &[RecordBatch],
    expected: &MarkdownTable,
    match_mode: MatchMode,
    tol: Tolerances,
) -> Result<()> {
    if let Ok(done) = RESULT.try_with(|r| {
        let headers = batches.first().map(|b| b.schema().fields().iter().map(|f| f.name().clone()).collect()).unwrap_or_default();
        let row = |b: &RecordBatch, r: usize| b.columns().iter().map(|c| format_cell(c, r)).collect();
        let rows = batches.iter().flat_map(|b| (0..b.num_rows()).map(move |r| row(b, r))).collect();
        *r.borrow_mut() = Some(TestTable { name: String::new(), headers, rows, left_out: Vec::new() });
    }) {
        return Ok(done);
    }
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    if total_rows != expected.rows.len() {
        anyhow::bail!(
            "row count mismatch: expected {}, got {}",
            expected.rows.len(),
            total_rows
        );
    }
    if total_rows == 0 {
        return Ok(());
    }

    let schema = batches[0].schema();
    if match_mode == MatchMode::Exact && schema.fields().len() != expected.headers.len() {
        let actual_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        anyhow::bail!(
            "column count mismatch (exact mode): expected {:?}, got {:?}",
            expected.headers,
            actual_names
        );
    }

    let mut col_indices = Vec::with_capacity(expected.headers.len());
    for h in &expected.headers {
        let idx = schema
            .index_of(h)
            .with_context(|| format!("missing expected column '{h}' in actual output"))?;
        col_indices.push(idx);
    }

    if tol.is_none() {
        let mut actual_rows: Vec<Vec<String>> = Vec::with_capacity(total_rows);
        for batch in batches {
            for r in 0..batch.num_rows() {
                let row = col_indices
                    .iter()
                    .map(|&ci| format_cell(&Arc::clone(batch.column(ci)), r))
                    .collect();
                actual_rows.push(row);
            }
        }

        let mut exp_rows: Vec<Vec<String>> = expected
            .rows
            .iter()
            .map(|row| {
                row.iter()
                    .map(|cell| cell.clone().unwrap_or_else(|| "NULL".to_string()))
                    .collect()
            })
            .collect();

        // Sort both sides for deterministic comparison in Phase 0 tests.
        actual_rows.sort();
        exp_rows.sort();

        for (idx, (act, exp)) in actual_rows.iter().zip(exp_rows.iter()).enumerate() {
            if act != exp {
                let differ: Vec<&str> = expected.headers.iter().zip(act.iter().zip(exp)).filter(|(_, (a, e))| a != e).map(|(h, _)| h.as_str()).collect();
                anyhow::bail!("row {} mismatch in {}:\n  expected: {:?}\n  actual:   {:?}", idx + 1, differ.join(", "), exp, act);
            }
        }
        return Ok(());
    }

    let approx_flags: Vec<bool> = col_indices
        .iter()
        .map(|&ci| is_approx_type(schema.field(ci).data_type()))
        .collect();

    struct Row {
        text: Vec<String>,
        approx: Vec<Option<ApproxCell>>,
    }

    let mut actual_rows: Vec<Row> = Vec::with_capacity(total_rows);
    for batch in batches {
        for r in 0..batch.num_rows() {
            let mut text = Vec::with_capacity(col_indices.len());
            let mut approx = Vec::with_capacity(col_indices.len());
            for (&ci, &is_approx) in col_indices.iter().zip(&approx_flags) {
                let col = batch.column(ci);
                text.push(format_cell(col, r));
                approx.push(if is_approx { Some(extract_approx(col, r)) } else { None });
            }
            actual_rows.push(Row { text, approx });
        }
    }

    let mut exp_rows: Vec<Row> = Vec::with_capacity(expected.rows.len());
    for row in &expected.rows {
        let mut text = Vec::with_capacity(col_indices.len());
        let mut approx = Vec::with_capacity(col_indices.len());
        for ((cell, &ci), &is_approx) in row.iter().zip(&col_indices).zip(&approx_flags) {
            text.push(cell.clone().unwrap_or_else(|| "NULL".to_string()));
            approx.push(if is_approx {
                Some(parse_expected_approx(cell.as_deref(), schema.field(ci).data_type()))
            } else {
                None
            });
        }
        exp_rows.push(Row { text, approx });
    }

    // Group by non-decimal columns first, then pair numerically within each group.
    let cmp_rows = |a: &Row, b: &Row| -> Ordering {
        for (j, &is_approx) in approx_flags.iter().enumerate() {
            if !is_approx {
                let ord = a.text[j].cmp(&b.text[j]);
                if ord != Ordering::Equal {
                    return ord;
                }
            }
        }
        for (j, &is_approx) in approx_flags.iter().enumerate() {
            if is_approx {
                let ord = cmp_approx(
                    a.approx[j].as_ref().unwrap(),
                    b.approx[j].as_ref().unwrap(),
                );
                if ord != Ordering::Equal {
                    return ord;
                }
            }
        }
        Ordering::Equal
    };
    actual_rows.sort_by(cmp_rows);
    exp_rows.sort_by(cmp_rows);

    for (idx, (act, exp)) in actual_rows.iter().zip(exp_rows.iter()).enumerate() {
        for (j, &is_approx) in approx_flags.iter().enumerate() {
            let ok = if is_approx {
                approx_equal(
                    act.approx[j].as_ref().unwrap(),
                    exp.approx[j].as_ref().unwrap(),
                    tol,
                )
            } else {
                act.text[j] == exp.text[j]
            };
            if !ok {
                anyhow::bail!(
                    "row {} mismatch (column '{}'):\n  expected: {:?}\n  actual:   {:?}",
                    idx + 1,
                    expected.headers[j],
                    exp.text,
                    act.text
                );
            }
        }
    }
    Ok(())
}
