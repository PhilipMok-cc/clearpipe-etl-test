//! The tests of a pipeline on its page: tables of rows for a step or for the whole pipeline, and
//! checks of counts and totals on every run.

use std::collections::HashMap;
use std::ops::Range;
use std::path::Path;

use anyhow::{bail, Context, Result};
use engine::{EngineConfig, TestTable};
use ir::{compile_pipeline, resolve_params, PipelineIR, ProjectDefaults, StageKind, TestSpec};
use pipemd::{parse_pipe_md, render_gfm_table, AnchoredTable, BlockKind, PipeDocument, TableAnchorKind, TomlBlock};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Grid {
    pub name: String,
    pub headers: Vec<String>,
    pub rows: Vec<Vec<String>>,
    /// Columns of the data that a new test leaves out, because nothing in it needs them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub left_out: Vec<String>,
}

impl From<TestTable> for Grid {
    fn from(t: TestTable) -> Self {
        Grid { name: t.name, headers: t.headers, rows: t.rows, left_out: t.left_out }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Test {
    pub id: String,
    /// `step`, `flow`, `check` or `function`.
    pub kind: String,
    pub target: String,
    pub settings: serde_json::Map<String, Value>,
    pub inputs: Vec<Grid>,
    pub expect: Vec<Grid>,
}

#[derive(Deserialize)]
pub struct Start {
    #[serde(default)]
    target: String,
    #[serde(default)]
    env: String,
    #[serde(default)]
    params: HashMap<String, String>,
    /// Every column, also those that the test does not need.
    #[serde(default)]
    all: bool,
}

/// `was` is the test that this one takes the place of; without `test` that one is taken out.
#[derive(Deserialize)]
pub struct Change {
    was: Option<String>,
    test: Option<Test>,
}

fn text(b: &TomlBlock, key: &str) -> String {
    b.doc.get(key).and_then(|v| v.as_str()).unwrap_or_default().to_string()
}

fn kind_of(b: &TomlBlock) -> &'static str {
    match text(b, "type").as_str() {
        "contract" => "check",
        "flow" => "flow",
        _ if text(b, "target").starts_with("fn:") => "function",
        _ => "step",
    }
}

fn grid(name: &str, t: &pipemd::MarkdownTable) -> Grid {
    let cell = |c: &Option<String>| c.clone().unwrap_or_else(|| "NULL".to_string());
    Grid { name: name.to_string(), headers: t.headers.clone(), rows: t.rows.iter().map(|r| r.iter().map(cell).collect()).collect(), left_out: Vec::new() }
}

fn grids(doc: &PipeDocument, b: &TomlBlock, kind: TableAnchorKind, id: &str) -> Result<Vec<Grid>> {
    // The older way to write the tables is inside the block.
    let key = if kind == TableAnchorKind::Input { "inputs" } else { "expect" };
    let mut out = Vec::new();
    for (name, v) in b.doc.get(key).and_then(|v| v.as_table_like()).iter().flat_map(|t| t.iter()) {
        out.push(grid(name, &pipemd::parse_markdown_table(v.as_str().unwrap_or_default())?));
    }
    for (name, t) in doc.tables_with_prefix(kind, &format!("{id}.")) {
        out.push(grid(name, &t.table));
    }
    Ok(out)
}

const HERE: [&str; 5] = ["id", "type", "target", "inputs", "expect"];

fn plain(item: &toml_edit::Item) -> Value {
    if let Some(t) = item.as_table_like() {
        return Value::Object(t.iter().map(|(k, v)| (k.to_string(), plain(v))).collect());
    }
    match item.as_value() {
        Some(toml_edit::Value::String(s)) => json!(s.value()),
        Some(toml_edit::Value::Boolean(b)) => json!(b.value()),
        Some(toml_edit::Value::Integer(i)) => json!(i.value()),
        Some(toml_edit::Value::Array(a)) => json!(a.iter().filter_map(|v| v.as_str()).collect::<Vec<_>>()),
        Some(v) => json!(v.to_string().trim()),
        None => Value::Null,
    }
}

/// The tests in the file, the steps that can have one, and what each gives.
pub fn list(raw: &str, defaults: &ProjectDefaults) -> Result<Value> {
    let doc = parse_pipe_md(raw)?;
    let mut tests = Vec::new();
    for b in doc.blocks_of_kind(BlockKind::Test) {
        let id = b.id().unwrap_or_default().to_string();
        let settings = b.doc.iter().filter(|(k, _)| !HERE.contains(k)).map(|(k, v)| (k.to_string(), plain(v))).collect();
        tests.push(Test {
            kind: kind_of(b).to_string(),
            target: text(b, "target"),
            settings,
            inputs: grids(&doc, b, TableAnchorKind::Input, &id)?,
            expect: grids(&doc, b, TableAnchorKind::Expect, &id)?,
            id,
        });
    }
    let (mut steps, mut results) = (Vec::new(), Vec::new());
    if let Ok(ir) = compile_pipeline(&doc, defaults) {
        for id in &ir.topo_order {
            // The steps of a subflow are tested in its own file.
            let Some(s) = ir.stages.get(id).filter(|_| doc.find_node(id).is_some()) else { continue };
            if s.kind.is_sink() {
                results.push(id.clone());
            }
            if engine::testable(&s.kind) {
                steps.push(json!({ "id": id, "outputs": outputs(&s.kind) }));
            }
        }
    }
    Ok(json!({ "tests": tests, "steps": steps, "sinks": results }))
}

fn outputs(kind: &StageKind) -> Vec<String> {
    match kind {
        StageKind::TransformMap { outputs, .. } => outputs.iter().map(|o| o.port.clone()).collect(),
        StageKind::TransformWaterfall { .. } => ["allocations", "demand_residuals", "supply_residuals"].map(String::from).to_vec(),
        _ => vec!["out".to_string()],
    }
}

fn check_id(id: &str) -> Result<()> {
    if id.is_empty() || !id.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        bail!("the name of a test has only letters, digits and _: '{id}'");
    }
    Ok(())
}

/// The block and the tables of a test, as in the file.
fn written(t: &Test, before: Option<&TomlBlock>) -> Result<(String, String)> {
    check_id(&t.id)?;
    let mut doc = before.map(|b| b.doc.clone()).unwrap_or_default();
    let old: Vec<String> = doc.iter().map(|(k, _)| k.to_string()).filter(|k| k != "id" && k != "type" && k != "target").collect();
    old.iter().filter(|k| !t.settings.contains_key(*k)).for_each(|k| { doc.remove(k); });
    let mut set = |k: &str, v: &str| match doc.get_mut(k).and_then(|i| i.as_value_mut()) {
        // Keeps a remark behind the value.
        Some(old) => {
            let look = old.decor().clone();
            *old = v.into();
            *old.decor_mut() = look;
        }
        None => doc[k] = toml_edit::value(v),
    };
    set("id", &t.id);
    match t.kind.as_str() {
        "step" => set("target", &t.target),
        "flow" => set("type", "flow"),
        "check" => set("type", "contract"),
        k => bail!("a test of the kind '{k}' is changed in the file"),
    }
    for (k, v) in &t.settings {
        if HERE.contains(&k.as_str()) {
            bail!("'{k}' is not a setting");
        }
        if before.and_then(|b| b.doc.get(k)).is_some_and(|was| plain(was) == *v) {
            continue;
        }
        match crate::server::json_to_toml(v)? {
            Some(item) => doc[k] = item,
            None => { doc.remove(k); }
        }
    }
    let mut block = doc.to_string();
    if block.contains("~~~~") {
        bail!("a test cannot contain ~~~~");
    }
    if !block.ends_with('\n') {
        block.push('\n');
    }
    let mut tables = String::new();
    if t.kind != "check" {
        for (label, list) in [("Input", &t.inputs), ("Expect", &t.expect)] {
            for g in list {
                if g.headers.is_empty() {
                    bail!("{label} '{}' has no columns", g.name);
                }
                tables += &format!("\n\n#### {label}: `{}.{}`\n\n{}", t.id, g.name, render_gfm_table(&g.headers, &g.rows).trim_end());
            }
        }
    }
    Ok((block, tables))
}

/// From the heading over a table to its last line, with the blank lines before.
fn with_heading(raw: &str, t: &AnchoredTable) -> Range<usize> {
    let start = raw[..t.span.start].rfind("####").unwrap_or(t.span.start);
    raw[..start].trim_end().len()..raw[..t.span.end].trim_end().len()
}

/// The file with the change, which is still a pipeline that compiles.
pub fn changed(raw: &str, defaults: &ProjectDefaults, r: &Change) -> Result<String> {
    let doc = parse_pipe_md(raw)?;
    let find = |id: &str| doc.blocks_of_kind(BlockKind::Test).find(|b| b.id() == Some(id));
    if let Some(t) = r.test.as_ref().filter(|t| Some(&t.id) != r.was.as_ref()) {
        if find(&t.id).is_some() {
            bail!("there is already a test '{}'", t.id);
        }
    }
    let mut out = raw.to_string();
    match &r.was {
        None => {
            let t = r.test.as_ref().context("no test given")?;
            let (block, tables) = written(t, None)?;
            out = format!("{}\n\n### `{}`\n\n~~~~toml test\n{block}~~~~{tables}\n", raw.trim_end(), t.id);
        }
        Some(was) => {
            let b = find(was).with_context(|| format!("there is no test '{was}' any more"))?;
            let prefix = format!("{was}.");
            let own = |t: &&AnchoredTable| match t.kind {
                TableAnchorKind::Input | TableAnchorKind::Expect => t.key.starts_with(&prefix),
                TableAnchorKind::Cases => r.test.is_none() && t.key == *was,
                _ => false,
            };
            let mut edits: Vec<(Range<usize>, String)> = doc.tables.iter().filter(own).map(|t| (with_heading(raw, t), String::new())).collect();
            match &r.test {
                Some(t) => {
                    let (block, tables) = written(t, Some(b))?;
                    edits.push((b.body_span.start..b.body_span.end, block));
                    let end = raw[..b.span.end].trim_end().len();
                    edits.push((end..end, tables));
                    if let Some((at, line)) = heading(raw, b.span.start, was) {
                        edits.push((at, line.replace(&format!("`{was}`"), &format!("`{}`", t.id))));
                    }
                }
                None => {
                    let start = heading(raw, b.span.start, was).map_or(b.span.start, |(at, _)| at.start);
                    edits.push((raw[..start].trim_end().len()..raw[..b.span.end].trim_end().len(), String::new()));
                }
            }
            // From the end, so that places before stay right.
            edits.sort_by_key(|(at, _)| std::cmp::Reverse((at.start, at.end)));
            for (at, new) in edits {
                out.replace_range(at, &new);
            }
        }
    }
    compile_pipeline(&parse_pipe_md(&out)?, defaults)?;
    Ok(out)
}

/// The heading right above a test, when it has the name of the test in it.
fn heading(raw: &str, block: usize, id: &str) -> Option<(Range<usize>, String)> {
    let end = raw[..block].trim_end().len();
    let start = raw[..end].rfind('\n').map_or(0, |i| i + 1);
    let line = &raw[start..end];
    (line.starts_with("###") && line.contains(&format!("`{id}`"))).then(|| (start..end, line.to_string()))
}

const FIRST_ROWS: usize = 3;

/// The tables of a new test, with the first rows of the data.
pub async fn start(root: &Path, ir: &PipelineIR, r: Start) -> Result<Value> {
    let env = if r.env.is_empty() { "dev" } else { &r.env };
    let resolved = resolve_params(root, &ir.param_sets, &ir.params, env, &r.params, None)?;
    let target = Some(r.target.as_str()).filter(|t| !t.is_empty());
    let tables = engine::tables_for_test(ir, &resolved, &EngineConfig::default(), target, FIRST_ROWS, r.all).await?;
    Ok(json!({ "inputs": tables.into_iter().map(Grid::from).collect::<Vec<_>>() }))
}

/// What a test, as it is on the screen, gives now for each table that it expects.
pub async fn result(raw: &str, defaults: &ProjectDefaults, was: Option<String>, mut test: Test) -> Result<Value> {
    // Only the names of these count.
    for g in &mut test.expect {
        *g = Grid { name: g.name.clone(), headers: vec!["any".to_string()], rows: Vec::new(), left_out: Vec::new() };
    }
    let id = test.id.clone();
    let md = changed(raw, defaults, &Change { was, test: Some(test) })?;
    let ir = compile_pipeline(&parse_pipe_md(&md)?, defaults)?;
    let spec = ir.tests.iter().find(|t| matches!(t, TestSpec::StageTest { id: i, .. } | TestSpec::FlowTest { id: i, .. } if *i == id)).context("this kind of test has no tables")?;
    let tables = engine::result_of_test(&ir, spec).await?;
    Ok(json!({ "expect": tables.into_iter().map(Grid::from).collect::<Vec<_>>() }))
}

#[cfg(test)]
mod tests {
    use super::*;

    const FLOW: &str = "# P\n\n~~~~toml pipeline\nid = \"p\"\n~~~~\n\n~~~~toml node\nid = \"src\"\ntype = \"source.file\"\nuri = \"x.csv\"\n[schema]\nid = \"string\"\namt = \"decimal(18, 2)\"\n~~~~\n\n~~~~toml node\nid = \"calc\"\ntype = \"transform.sql\"\nsql = \"SELECT id, CAST(amt * 2 AS decimal(18, 2)) AS twice FROM t\"\n[inputs]\nt = \"src\"\n~~~~\n";

    fn test(id: &str) -> Test {
        let table = |name: &str, h: [&str; 2], r: [&str; 2]| Grid { name: name.into(), headers: h.map(String::from).to_vec(), rows: vec![r.map(String::from).to_vec()], ..Grid::default() };
        Test {
            id: id.into(),
            kind: "step".into(),
            target: "calc".into(),
            inputs: vec![table("t", ["id", "amt"], ["a|b", "1.50"])],
            expect: vec![table("out", ["id", "twice"], ["a|b", "3.00"])],
            ..Test::default()
        }
    }

    #[tokio::test]
    async fn a_test_is_added_changed_and_taken_out() {
        let d = ProjectDefaults::default();
        let added = changed(FLOW, &d, &Change { was: None, test: Some(test("tc_a")) }).unwrap();
        let ir = compile_pipeline(&parse_pipe_md(&added).unwrap(), &d).unwrap();
        assert_eq!(engine::run_pipeline_tests(&ir).await.unwrap()[0].status, engine::TestStatus::Passed, "{added}");
        assert_eq!(list(&added, &d).unwrap()["tests"][0]["inputs"][0]["rows"][0][0], "a|b");

        // A remark and what stands between the tables stay.
        let own = added.replace("target = \"calc\"", "target = \"calc\" # why").replace("\n\n#### Expect", "\n\nTwice as much.\n\n#### Expect");
        let mut t = test("tc_b");
        t.settings.insert("match_mode".into(), json!("subset"));
        t.expect[0] = Grid { name: "out".into(), headers: vec!["twice".into()], rows: vec![vec!["3.00".into()]], ..Grid::default() };
        let now = changed(&own, &d, &Change { was: Some("tc_a".into()), test: Some(t) }).unwrap();
        assert!(now.contains("# why") && now.contains("Twice as much.") && now.contains("### `tc_b`") && !now.contains("tc_a"), "{now}");
        let shown = &list(&now, &d).unwrap()["tests"][0];
        assert_eq!((&shown["settings"]["match_mode"], &shown["expect"][0]["headers"]), (&json!("subset"), &json!(["twice"])));

        assert_eq!(changed(&added, &d, &Change { was: Some("tc_a".into()), test: None }).unwrap().trim_end(), FLOW.trim_end());
        assert!(changed(&added, &d, &Change { was: None, test: Some(test("tc_a")) }).is_err());
    }

    #[tokio::test]
    async fn the_result_can_be_filled_in() {
        let mut t = test("tc_a");
        t.expect[0].rows.clear();
        let r = result(FLOW, &ProjectDefaults::default(), None, t).await.unwrap();
        assert_eq!(r["expect"][0], json!({ "name": "out", "headers": ["id", "twice"], "rows": [["a|b", "3.00"]] }));
    }
}
