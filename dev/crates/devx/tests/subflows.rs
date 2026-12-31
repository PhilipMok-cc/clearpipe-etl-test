//! `subflow`: a pipeline that uses another file gives the same rows as one written out in full.

use std::collections::HashMap;
use std::fs;
use std::path::Path;

use engine::{peek_pipeline_stage, run_pipeline_tests, run_pipeline_with_config, EngineConfig, RunSummary, TestStatus};
use ir::{compile_outline, compile_pipeline, compile_ready_nodes, resolve_params, PipelineIR, ProjectDefaults, StageKind};
use pipemd::parse_pipe_md;
use tempfile::TempDir;

/// Splits rows at a limit and has a contract and a test of its own.
const SPLIT: &str = r#"~~~~toml pipeline
id = "split"
version = "1"
inputs = ["raw"]
outputs = { big = "tr_map.big", small = "tr_map.small" }

[params]
limit = { type = "int", default = "100" }
~~~~

~~~~toml node
id = "tr_map"
type = "transform.map"
input = "raw"

[outputs.big]
when = "amt >= $limit"

[outputs.small]
otherwise = true
~~~~

#### Mapping: `tr_map.big`

| target | type | expr |
| --- | --- | --- |
| id | string | id |
| amt | int64 | amt |

#### Mapping: `tr_map.small`

| target | type | expr |
| --- | --- | --- |
| id | string | id |

~~~~toml test
type = "contract"
on_fail = "fail_job"
id = "all_rows"
assert = "tr_map.big.COUNT() + tr_map.small.COUNT() == raw.COUNT()"
~~~~

~~~~toml test
id = "limit_is_big"
target = "tr_map"
~~~~

#### Input: `limit_is_big.raw`

| id | amt |
| --- | --- |
| a | 100 |
| b | 99 |

#### Expect: `limit_is_big.big`

| id | amt |
| --- | --- |
| a | 100 |
"#;

/// Uses [`SPLIT`], and gives one output only.
const TOTAL: &str = r#"~~~~toml pipeline
id = "total"
version = "1"
inputs = ["rows"]
outputs = { sum = "agg" }

[params]
from = { type = "int", required = true }
~~~~

~~~~toml node
id = "parts"
type = "subflow"
pipe = "pipelines/split.pipe.md"

[inputs]
raw = "rows"

[params]
limit = "$from"
~~~~

~~~~toml node
id = "agg"
type = "transform.aggregate"
input = "parts.big"

[results]
total = "sum(amt)"
n = "count(*)"
~~~~
"#;

struct Project {
    dir: TempDir,
}

impl Project {
    fn new() -> Self {
        let p = Self { dir: tempfile::tempdir().unwrap() };
        fs::create_dir(p.path().join("pipelines")).unwrap();
        p.file("split", SPLIT);
        p.file("total", TOTAL);
        fs::write(p.path().join("in.csv"), "id,amt\nx,250\ny,30\nz,100\nw,120\n").unwrap();
        p
    }

    fn path(&self) -> &Path {
        self.dir.path()
    }

    fn file(&self, name: &str, text: &str) {
        fs::write(self.path().join(format!("pipelines/{name}.pipe.md")), text).unwrap();
    }

    fn defaults(&self) -> ProjectDefaults {
        ProjectDefaults { root: self.path().to_path_buf(), ..Default::default() }
    }

    /// A source `src`, then `body`, then one CSV file for each of `outs`.
    fn text(&self, params: &str, body: &str, outs: &[(&str, &str)]) -> String {
        let at = |f: &str| self.path().join(f).display().to_string().replace('\\', "/");
        let mut s = format!(
            "~~~~toml pipeline\nid = \"main\"\nversion = \"1\"\n[params]\n{params}\n~~~~\n\n~~~~toml node\nid = \"src\"\ntype = \"source.file\"\nformat = \"csv\"\nuri = \"{}\"\n[schema]\nid = \"string\"\namt = \"int\"\n~~~~\n\n{body}\n",
            at("in.csv")
        );
        for (id, input) in outs {
            s += &format!(
                "~~~~toml node\nid = \"{id}\"\ntype = \"sink.file\"\nformat = \"csv\"\ninput = \"{input}\"\nuri = \"{}\"\n~~~~\n\n",
                at(&format!("{id}.csv"))
            );
        }
        s
    }

    fn compile(&self, text: &str) -> anyhow::Result<PipelineIR> {
        Ok(compile_pipeline(&parse_pipe_md(text)?, &self.defaults())?)
    }

    async fn run(&self, text: &str) -> anyhow::Result<RunSummary> {
        self.run_params(text, &[]).await
    }

    async fn run_params(&self, text: &str, over: &[(&str, &str)]) -> anyhow::Result<RunSummary> {
        let ir = self.compile(text)?;
        let over: HashMap<_, _> = over.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        let resolved = resolve_params(self.path(), &ir.param_sets, &ir.params, "dev", &over, None)?;
        run_pipeline_with_config(&ir, &resolved, &EngineConfig::default()).await
    }

    #[track_caller]
    fn error(&self, body: &str, input: &str) -> String {
        format!("{:#}", self.compile(&self.text("", body, &[("o", input)])).err().expect("should fail"))
    }

    fn read(&self, id: &str) -> String {
        fs::read_to_string(self.path().join(format!("{id}.csv"))).unwrap()
    }
}

fn subflow(id: &str, file: &str, rest: &str) -> String {
    format!("~~~~toml node\nid = \"{id}\"\ntype = \"subflow\"\npipe = \"pipelines/{file}.pipe.md\"\n{rest}\n~~~~\n\n")
}

#[tokio::test]
async fn gives_the_same_as_the_nodes_written_out() {
    let p = Project::new();
    let used = p.text("", &subflow("s", "split", "[inputs]\nraw = \"src\""), &[("big", "s.big"), ("small", "s.small")]);
    let ran = p.run(&used).await.unwrap();
    let got = (p.read("big"), p.read("small"));
    assert_eq!(got, ("id,amt\nx,250\nz,100\nw,120\n".to_string(), "id\ny\n".to_string()));
    assert!(ran.contracts.iter().any(|c| c.id == "s__all_rows" && c.passed), "{:?}", ran.contracts);

    let nodes = SPLIT.split_once("~~~~toml node").unwrap().1.split_once("~~~~toml test").unwrap().0;
    let flat = format!("~~~~toml node{nodes}").replace("\"raw\"", "\"src\"");
    let flat = p.text("limit = { type = \"int\", default = \"100\" }", &flat, &[("big", "tr_map.big"), ("small", "tr_map.small")]);
    p.run(&flat).await.unwrap();
    assert_eq!((p.read("big"), p.read("small")), got);
}

#[tokio::test]
async fn one_file_may_be_used_twice_with_other_parameters() {
    let p = Project::new();
    let body = subflow("a", "split", "[inputs]\nraw = \"src\"\n[params]\nlimit = 200") + &subflow("b", "split", "[inputs]\nraw = \"a.small_rows\"");
    let e = p.error(&body, "b.big");
    assert!(e.contains("'a.small_rows' is not an output") && e.contains("a.big, a.small"), "{e}");

    let body = subflow("a", "split", "[inputs]\nraw = \"src\"\n[params]\nlimit = 200") + &subflow("b", "split", "[inputs]\nraw = \"a.big\"\n[params]\nlimit = 251");
    p.run(&p.text("", &body, &[("o", "b.small"), ("rest", "a.small")])).await.unwrap();
    assert_eq!((p.read("o").as_str(), p.read("rest").as_str()), ("id\nx\n", "id\ny\nz\nw\n"));
}

#[tokio::test]
async fn files_may_use_files_and_pass_parameters_on() {
    let p = Project::new();
    let body = subflow("t", "total", "[inputs]\nrows = \"src\"\n[params]\nfrom = \"${param.start}\"");
    let text = p.text("start = { type = \"int\", default = \"110\" }", &body, &[("o", "t")]);
    p.run(&text).await.unwrap();
    assert_eq!(p.read("o"), "total,n\n370,2\n");
    p.run_params(&text, &[("start", "30")]).await.unwrap();
    assert_eq!(p.read("o"), "total,n\n500,4\n");
    assert!(p.compile(&text).unwrap().stages.contains_key("t__parts__tr_map"));

    // The same name needs no mention.
    let body = subflow("t", "total", "[inputs]\nrows = \"src\"");
    p.run(&p.text("from = { type = \"int\", default = \"200\" }", &body, &[("o", "t.sum")])).await.unwrap();
    assert_eq!(p.read("o"), "total,n\n250,1\n");
}

#[tokio::test]
async fn mistakes_are_named_with_their_file() {
    let p = Project::new();
    let e = p.error(&subflow("s", "split", ""), "s.big");
    assert!(e.contains("input 'raw' of 'pipelines/split.pipe.md' is not connected"), "{e}");
    let e = p.error(&subflow("s", "split", "[inputs]\nraw = \"src\"\nmore = \"src\""), "s.big");
    assert!(e.contains("has no input 'more' (inputs: raw)"), "{e}");
    let e = p.error(&subflow("s", "split", "[inputs]\nraw = \"src\""), "s");
    assert!(e.contains("choose one of: s.big, s.small"), "{e}");
    let e = p.error(&subflow("s", "split", "[inputs]\nraw = \"src\"\n[params]\nlimits = 1"), "s.big");
    assert!(e.contains("has no parameter 'limits' (parameters: limit)"), "{e}");
    let e = p.error(&subflow("s", "split", "[inputs]\nraw = \"src\"\n[params]\nlimit = \"1$biz_date\""), "s.big");
    assert!(e.contains("mixes text and parameters"), "{e}");
    let e = p.error(&subflow("t", "total", "[inputs]\nrows = \"src\""), "t");
    assert!(e.contains("needs parameter 'from'"), "{e}");
    let e = p.error(&subflow("s", "none", "[inputs]\nraw = \"src\""), "s.big");
    assert!(e.contains("cannot read 'pipelines/none.pipe.md'"), "{e}");
    let e = p.error(&subflow("s", "../../x", ""), "s");
    assert!(e.contains("path from the project's directory"), "{e}");
    let e = p.error(&subflow("s", "split", "[inputs]\nraw = \"nothing\""), "s.big");
    assert!(e.contains("nothing"), "{e}");

    p.file("loop", &TOTAL.replace("pipelines/split", "pipelines/loop").replace("raw =", "rows ="));
    let e = p.error(&subflow("t", "loop", "[inputs]\nrows = \"src\"\n[params]\nfrom = 1"), "t");
    assert!(e.contains("uses itself"), "{e}");
    p.file("bad", &SPLIT.replace("\"tr_map.big\"", "\"tr_mpa.big\""));
    let e = p.error(&subflow("s", "bad", "[inputs]\nraw = \"src\""), "s.big");
    assert!(e.contains("pipelines/bad.pipe.md") && e.contains("no node 'tr_mpa'"), "{e}");
    p.file("bad", &SPLIT.replace("tr_map.big\", small", "tr_map.huge\", small"));
    let e = p.run(&p.text("", &subflow("s", "bad", "[inputs]\nraw = \"src\""), &[("o", "s.big")])).await.unwrap_err();
    assert!(format!("{e:#}").contains("huge"), "{e:#}");
    // A clash of the names that are made.
    let clash = subflow("s", "split", "[inputs]\nraw = \"src\"") + "~~~~toml node\nid = \"s__tr_map\"\ntype = \"transform.sql\"\nsql = \"SELECT 1 AS a\"\n~~~~\n\n";
    let e = p.error(&clash, "s.big");
    assert!(e.contains("s__tr_map"), "{e}");
}

#[tokio::test]
async fn sql_and_contracts_read_outputs_by_name() {
    let p = Project::new();
    let body = subflow("s", "split", "[inputs]\nraw = \"src\"")
        + "~~~~toml node\nid = \"q\"\ntype = \"transform.sql\"\nsql = \"SELECT b.id FROM b LEFT JOIN l ON b.id = l.id\"\n[inputs]\nb = \"s.big\"\nl = \"s.small\"\n~~~~\n\n~~~~toml test\ntype = \"contract\"\non_fail = \"fail_job\"\nid = \"c\"\nassert = \"s.big.COUNT() == q.COUNT()\"\n~~~~\n\n";
    let ran = p.run(&p.text("", &body, &[("o", "q")])).await.unwrap();
    assert_eq!(p.read("o"), "id\nw\nx\nz\n");
    assert_eq!(ran.contracts.iter().filter(|c| c.passed).count(), 2, "{:?}", ran.contracts);

    p.file("strict", &SPLIT.replace("== raw.COUNT()", "== raw.COUNT() + raw.COUNT()"));
    let e = p.run(&p.text("", &subflow("s", "strict", "[inputs]\nraw = \"src\""), &[("o", "s.big")])).await.unwrap_err();
    assert!(format!("{e:#}").contains("s__all_rows"), "{e:#}");
}

#[tokio::test]
async fn an_input_may_be_given_out_as_it_is() {
    let p = Project::new();
    p.file("pass", "~~~~toml pipeline\nid = \"p\"\nversion = \"1\"\ninputs = [\"raw\"]\noutputs = { same = \"raw\" }\n~~~~\n");
    p.run(&p.text("", &subflow("s", "pass", "[inputs]\nraw = \"src\""), &[("o", "s")])).await.unwrap();
    assert_eq!(p.read("o").lines().count(), 5);
}

#[tokio::test]
async fn the_file_itself_is_tested_but_not_run() {
    let p = Project::new();
    let ir = p.compile(SPLIT).unwrap();
    assert!(matches!(ir.stages["raw"].kind, StageKind::FlowInput { .. }));
    let tests = run_pipeline_tests(&ir).await.unwrap();
    assert!(tests.len() == 2 && matches!(tests[1].status, TestStatus::Passed), "{tests:?}");
    let e = format!("{:#}", p.run(SPLIT).await.unwrap_err());
    assert!(e.contains("'raw' is an input of this file") && e.contains("subflow"), "{e}");

    let text = p.text("", &subflow("s", "split", "[inputs]\nraw = \"src\""), &[("o", "s.big")]);
    assert!(run_pipeline_tests(&p.compile(&text).unwrap()).await.unwrap().iter().all(|t| t.id == "s__all_rows"), "its tests belong to its own file");
    let text = text + "~~~~toml test\nid = \"t\"\ntarget = \"s\"\n~~~~\n\n#### Expect: `t.big`\n\n| id |\n| --- |\n| a |\n";
    let tests = match p.compile(&text) {
        Ok(ir) => format!("{:?}", run_pipeline_tests(&ir).await.unwrap()),
        Err(e) => e.to_string(),
    };
    assert!(tests.contains("subflow"), "{tests}");
}

#[tokio::test]
async fn preview_and_drawing_use_the_names_of_the_file() {
    let p = Project::new();
    let text = p.text("", &subflow("s", "split", "[inputs]\nraw = \"src\""), &[("o", "s.big")]);
    let ir = p.compile(&text).unwrap();
    let resolved = resolve_params(p.path(), &[], &ir.params, "dev", &HashMap::new(), None).unwrap();
    let cfg = EngineConfig::default();
    let small = peek_pipeline_stage(&ir, &resolved, &cfg, "s.small", 10).await.unwrap();
    assert_eq!((small.columns, small.total_rows), (vec!["id".to_string()], 1));
    let whole = peek_pipeline_stage(&ir, &resolved, &cfg, "s", 10).await.unwrap();
    assert_eq!((whole.total_rows, whole.outputs), (3, vec!["s.big".to_string(), "s.small".to_string()]));

    let doc = parse_pipe_md(&text).unwrap();
    let drawn = compile_outline(&doc, &p.defaults()).unwrap();
    assert_eq!(drawn.topo_order, ["src", "s", "o"]);
    assert_eq!(drawn.stages["o"].kind.inputs(), [(None, "s.big")]);
    // Something unfinished elsewhere does not hide what is known.
    let half = text + &subflow("later", "none", "");
    assert!(compile_ready_nodes(&parse_pipe_md(&half).unwrap(), &p.defaults()).unwrap().stages.contains_key("s__tr_map"));
}

#[test]
fn renaming_follows_the_references() {
    let p = Project::new();
    let text = p.text("", &subflow("s", "split", "[inputs]\nraw = \"src\""), &[("o", "s.big")]);
    let new = parse_pipe_md(&text).unwrap().rename_node("s", "cut").unwrap();
    assert!(new.contains("input = \"cut.big\"") && p.compile(&new).is_ok(), "{new}");
    let new = parse_pipe_md(&new).unwrap().rename_node("src", "txn").unwrap();
    assert!(new.contains("raw = \"txn\"") && p.compile(&new).is_ok(), "{new}");
    // In the used file the outputs follow.
    let new = parse_pipe_md(SPLIT).unwrap().rename_node("tr_map", "cut").unwrap();
    assert!(new.contains("big = \"cut.big\"") && p.compile(&new).is_ok(), "{new}");
}

#[tokio::test]
async fn sources_sinks_and_rejects_may_be_inside() {
    let p = Project::new();
    let at = |f: &str| p.path().join(f).display().to_string().replace('\\', "/");
    fs::write(p.path().join("bad.csv"), "id,amt\nx,1\ny,oops\n").unwrap();
    p.file(
        "read",
        &format!(
            "~~~~toml pipeline\nid = \"r\"\nversion = \"1\"\noutputs = {{ good = \"f\", bad = \"f.reject\" }}\n~~~~\n\n~~~~toml node\nid = \"f\"\ntype = \"source.file\"\nformat = \"csv\"\nuri = \"{}\"\n[schema]\nid = \"string\"\namt = \"int\"\n[on_parse_error]\nroute_to = \"reject\"\n~~~~\n\n~~~~toml node\nid = \"copy\"\ntype = \"sink.file\"\nformat = \"csv\"\ninput = \"f\"\nuri = \"{}\"\n~~~~\n",
            at("bad.csv"),
            at("copy.csv")
        ),
    );
    p.run(&p.text("", &subflow("r", "read", ""), &[("good", "r.good"), ("bad", "r.bad")])).await.unwrap();
    assert_eq!((p.read("good").as_str(), p.read("copy").as_str()), ("id,amt,_source_file,_source_row\nx,1,bad.csv,1\n", "id,amt,_source_file,_source_row\nx,1,bad.csv,1\n"));
    assert!(p.read("bad").contains("oops"));
}

#[test]
fn waiting_for_a_subflow_waits_for_all_of_it() {
    let p = Project::new();
    p.file(
        "store",
        "~~~~toml pipeline\nid = \"st\"\nversion = \"1\"\ninputs = [\"rows\"]\n~~~~\n\n~~~~toml node\nid = \"w\"\ntype = \"sink.db\"\nconnection = \"db\"\ninput = \"rows\"\ntable = \"t\"\n~~~~\n\n~~~~toml node\nid = \"x\"\ntype = \"exec.db\"\nconnection = \"db\"\nsql = \"SELECT 1\"\nafter = [\"w\"]\n~~~~\n",
    );
    let body = subflow("s", "store", "[inputs]\nrows = \"src\"") + "~~~~toml node\nid = \"end\"\ntype = \"exec.db\"\nconnection = \"db\"\nsql = \"SELECT 2\"\nafter = [\"s\"]\n~~~~\n\n";
    let ir = p.compile(&p.text("", &body, &[])).unwrap();
    let StageKind::ExecDb { after, .. } = &ir.stages["end"].kind else { panic!() };
    assert_eq!(after, &["s__w", "s__x"]);
    let e = p.error(&body, "s");
    assert!(e.contains("subflow 's' has no outputs"), "{e}");
}

#[test]
fn personal_data_is_followed_through() {
    let p = Project::new();
    let text = p.text("", &subflow("s", "split", "[inputs]\nraw = \"src\""), &[("o", "s.small")]);
    let ir = p.compile(&text.replace("id = \"string\"", "id = \"string pii\"")).unwrap();
    let found = ir::analyze_pii_lineage(&ir);
    assert!(found.stage_pii["s.small"].contains("id") && found.stage_pii["o"].contains("id"), "{found:?}");
}

const TYPED: &str = "outputs = { big = \"tr_map.big\", small = \"tr_map.small\" }\n\n[input.raw]\nid = \"string! pii\"\namt = \"int64\"\n";

#[tokio::test]
async fn an_input_may_say_which_columns_it_needs() {
    let p = Project::new();
    let typed = SPLIT.replace("inputs = [\"raw\"]\n", "").replace("outputs = { big = \"tr_map.big\", small = \"tr_map.small\" }\n", TYPED);
    p.file("typed", &typed);
    let ir = p.compile(&typed).unwrap();
    let StageKind::FlowInput { schema } = &ir.stages["raw"].kind else { panic!("{:?}", ir.stages["raw"]) };
    assert_eq!(schema.iter().map(|c| (c.name.as_str(), c.nullable, c.pii)).collect::<Vec<_>>(), [("id", false, true), ("amt", false, false)]);
    assert_eq!(ir.outputs, [("big".to_string(), "tr_map.big".to_string()), ("small".to_string(), "tr_map.small".to_string())]);
    assert!(run_pipeline_tests(&ir).await.unwrap().iter().all(|t| !matches!(t.status, TestStatus::Failed(_))));

    let body = subflow("s", "typed", "[inputs]\nraw = \"src\"");
    p.run(&p.text("", &body, &[("o", "s.big")])).await.unwrap();
    assert_eq!(p.read("o"), "id,amt\nx,250\nz,100\nw,120\n");

    // What is connected must have these columns, with these types.
    p.file("other", &typed.replace("amt = \"int64\"", "amt = \"decimal(18, 2)\""));
    let e = p.run(&p.text("", &body.replace("typed", "other"), &[("o", "s.big")])).await.unwrap_err();
    assert!(format!("{e:#}").contains("'src' as input 'raw' of subflow 's': column 'amt' is Int64, but the subflow asks for DECIMAL(18, 2)"), "{e:#}");
    p.file("other", &typed.replace("amt = \"int64\"", "amt = \"int64\"\nccy = \"string\""));
    let e = p.run(&p.text("", &body.replace("typed", "other"), &[("o", "s.big")])).await.unwrap_err();
    assert!(format!("{e:#}").contains("has no column 'ccy' (columns: id, amt)"), "{e:#}");
}

#[test]
fn mistakes_in_the_columns_of_an_input_are_named() {
    let p = Project::new();
    let wrong = |from: &str, to: &str| {
        let text = SPLIT.replace("inputs = [\"raw\"]\n", "").replace("outputs = { big = \"tr_map.big\", small = \"tr_map.small\" }\n", TYPED);
        assert!(text.contains(from));
        format!("{:#}", p.compile(&text.replace(from, to)).err().expect("should fail"))
    };
    assert!(wrong("\"int64\"", "\"float\"").contains("[input.raw]"));
    assert!(wrong("amt = \"int64\"", "amt = 1").contains("'input.raw.amt' must be a type in quotes"));
    assert!(wrong("version = \"1\"", "inputs = [\"raw\"]").contains("keep [input.raw] only"));
    assert!(wrong("id = \"string! pii\"\namt = \"int64\"\n", "").contains("[input.raw] has no columns"));
}

/// What is marked as unfinished stops the pipeline, says all of it, and is shown on its node.
#[test]
fn an_unfinished_pipeline_does_not_compile_and_says_what_is_to_be_done() {
    let p = Project::new();
    let whole = p.text("", &subflow("s", "split", "[inputs]\nraw = \"src\""), &[("o", "s.big")]);
    let said = |text: &str| p.compile(text).unwrap_err().to_string();
    p.compile(&whole).unwrap();
    // On the pipeline, on a node, and more than one.
    let marked = whole.replacen("id = \"src\"", "id = \"src\"\nunfinished = [\"which file?\", \"ask risk\"]", 1);
    let marked = marked.replacen("~~~~toml pipeline\n", "~~~~toml pipeline\nunfinished = \"from job J1\"\n", 1);
    let e = said(&marked);
    assert!(e.contains("\n- from job J1\n- src: which file?\n- src: ask risk\n"), "{e}");
    // Another mistake is said together with it.
    let e = said(&marked.replacen("s.big", "s.none", 1));
    assert!(e.contains("- src: ask risk\n- ") && e.contains("none"), "{e}");
    // A mark that says nothing is a mistake.
    for bad in ["true", "\"\"", "[]", "[1]"] {
        let e = said(&whole.replacen("id = \"src\"", &format!("id = \"src\"\nunfinished = {bad}"), 1));
        assert!(e.contains("'unfinished' says what is still to be done"), "{bad}: {e}");
    }
    // The rest of the pipeline can still be looked at.
    assert!(compile_ready_nodes(&parse_pipe_md(&marked).unwrap(), &p.defaults()).unwrap().stages.contains_key("src"));
    // In the file of a subflow.
    let file = p.path().join("pipelines/split.pipe.md");
    let text = std::fs::read_to_string(&file).unwrap();
    std::fs::write(&file, text.replacen("~~~~toml pipeline\n", "~~~~toml pipeline\nunfinished = \"the limit\"\n", 1)).unwrap();
    let e = said(&whole);
    assert!(e.contains("- s (pipelines/split.pipe.md): the limit"), "{e}");
}
