//! Files are read while the next node works on their rows, and written while the rows are computed.
//! That must not change any result, count or error.

mod common;

use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::time::Duration;

use common::Job;
use engine::{run_pipeline_with_config, EngineConfig, RunSummary};
use ir::{compile_pipeline, resolve_params, ProjectDefaults};
use pipemd::parse_pipe_md;

const ROWS: usize = 60_000;

async fn run(body: &str, dir: &Path, memory: usize) -> anyhow::Result<RunSummary> {
    let head = "~~~~toml pipeline\nid = \"t\"\nversion = \"1\"\n~~~~\n\n";
    let md = format!("{head}{}", body.replace("@DIR@", &dir.to_str().unwrap().replace('\\', "/")));
    let ir = compile_pipeline(&parse_pipe_md(&md)?, &ProjectDefaults::default())?;
    let resolved = resolve_params(dir, &ir.param_sets, &ir.params, "dev", &HashMap::new(), None)?;
    let cfg = EngineConfig { memory_limit_mb: memory, ..Default::default() };
    // Nodes that wait for each other must not wait for ever.
    tokio::time::timeout(Duration::from_secs(120), run_pipeline_with_config(&ir, &resolved, &cfg)).await?
}

fn node(toml: &str) -> String {
    format!("~~~~toml node\n{toml}\n~~~~\n\n")
}

fn source(more: &str) -> String {
    node(&format!(
        "id = \"src\"\ntype = \"source.file\"\nuri = \"@DIR@/a.csv\"\n{more}\n[schema]\nid = \"int\"\nccy = \"string\"\namt = \"decimal(18, 2)\"\nnote = \"string?\""
    ))
}

fn sink(id: &str, input: &str) -> String {
    node(&format!("id = \"{id}\"\ntype = \"sink.file\"\ninput = \"{input}\"\nuri = \"@DIR@/{id}.csv\""))
}

fn sql(id: &str, text: &str) -> String {
    node(&format!("id = \"{id}\"\ntype = \"transform.sql\"\nsql = \"{text}\"\n[inputs]\nmain = \"src\""))
}

/// Reads the source in another way: a contract needs all its rows at the end.
const KEEP: &str = "~~~~toml test\nid = \"keep\"\ntype = \"contract\"\nassert = \"src.COUNT() == src.COUNT()\"\non_fail = \"fail_job\"\n~~~~\n\n";

fn write_input(dir: &Path, bad: &[usize]) {
    let mut a = String::from("id,ccy,amt,note\n");
    for i in 0..ROWS {
        let ccy = ["USD", "HKD", "JPY", "XXX"][i % 7 % 4];
        let amt = if bad.contains(&i) { "bad".to_string() } else { format!("{}.{:02}", i * 37 % 1000, i % 100) };
        a += &format!("{i},{ccy},{amt},{:0>60}\n", i * 7919 % ROWS);
    }
    fs::write(dir.join("a.csv"), a).unwrap();
    fs::write(dir.join("fx.csv"), "ccy,rate\nUSD,7.8\nHKD,1.0\nJPY,0.05\n").unwrap();
}

fn files(dir: &Path) -> Vec<(String, String)> {
    let mut out: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.is_file() && p.extension().is_some_and(|e| e == "csv"))
        .map(|p| (p.file_name().unwrap().to_string_lossy().to_string(), fs::read_to_string(&p).unwrap()))
        .filter(|(n, _)| n != "a.csv" && n != "fx.csv")
        .collect();
    out.sort();
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn streaming_gives_the_same_files_and_counts() {
    let fx = node("id = \"fx\"\ntype = \"source.file\"\nuri = \"@DIR@/fx.csv\"\n[schema]\nccy = \"string\"\nrate = \"decimal(9, 4)\"");
    let lookup = node("id = \"lk\"\ntype = \"transform.lookup\"\nmain = \"src\"\nref = \"fx\"\nkeys = [\"ccy\"]\non_miss = \"reject\"");
    let map = "~~~~toml node\nid = \"m\"\ntype = \"transform.map\"\ninput = \"src\"\n[outputs.big]\nwhen = \"amt > 500\"\n[outputs.rest]\notherwise = true\n~~~~\n\n#### Mapping: `m.big`\n\n| target | type | expr |\n|---|---|---|\n| `id` | `int` | `id` |\n| `n` | `string` | `upper(note)` |\n\n#### Mapping: `m.rest`\n\n| target | type | expr |\n|---|---|---|\n| `id` | `int` | `id` |\n| `a` | `decimal(18, 2)` | `amt * 2` |\n\n";
    let collect = "[on_parse_error]\nroute_to = \"reject\"";
    let cases = [
        ("copy", sink("o", "src")),
        ("map", map.to_string() + &sink("o1", "m.big") + &sink("o2", "m.rest")),
        ("lookup", fx + &lookup + &sink("o1", "lk") + &sink("o2", "lk.reject") + &sql("n", "SELECT 1 AS one").replace("main = \"src\"", "main = \"lk\"") + &sink("o3", "n")),
        ("filter", sql("f", "SELECT id, amt FROM main WHERE ccy = 'USD' AND id % 3 = 0") + &sink("o", "f")),
        ("sort", sql("f", "SELECT note, id FROM main ORDER BY note DESC") + &sink("o", "f")),
        ("twice", sql("f", "SELECT a.id, b.amt FROM main a JOIN main b ON a.id = b.id + 1") + &sink("o", "f")),
        ("with", sql("f", "WITH x AS (SELECT id, amt FROM main) SELECT a.id, b.amt FROM x a JOIN x b ON a.id = b.id + 1") + &sink("o", "f")),
        ("limit", sql("f", "SELECT id FROM main LIMIT 5") + &sink("o", "f")),
        ("group", node("id = \"g\"\ntype = \"transform.aggregate\"\ninput = \"src\"\ngroup_by = [\"ccy\"]\n[results]\nn = \"count(*)\"\ns = \"sum(amt)\"") + &sink("o", "g")),
        ("many groups", node("id = \"g\"\ntype = \"transform.aggregate\"\ninput = \"src\"\ngroup_by = [\"note\"]\n[results]\nn = \"count(*)\"") + &sink("o", "g")),
    ];
    for (name, rest) in cases {
        // The bad rows are written by a node that comes before the others.
        let body = source(collect) + &sink("aa_bad", "src.reject") + &rest;
        let mut results = Vec::new();
        for (keep, memory) in [("", 4096), (KEEP, 4096), ("", 48)] {
            let d = tempfile::tempdir().unwrap();
            write_input(d.path(), &[5, 40_000, ROWS - 1]);
            let s = run(&(body.clone() + keep), d.path(), memory).await.unwrap_or_else(|e| panic!("{name}, {memory} MB: {e:#}"));
            let sinks: Vec<_> = s.sinks.iter().map(|s| (s.stage_id.clone(), s.rows)).collect();
            let place = d.path().to_string_lossy().to_string();
            let got: Vec<_> = files(d.path()).into_iter().map(|(n, t)| (n, t.replace(&place, ""))).collect();
            results.push((sinks, got));
        }
        assert_eq!(results[0].0, results[1].0, "{name}");
        assert_eq!(results[0].0[0], ("aa_bad".to_string(), 3), "{name}");
        for other in &results[1..] {
            for (a, b) in results[0].1.iter().zip(&other.1) {
                assert!(a == b, "{name}: {} differs from {}", a.0, b.0);
            }
        }
    }
}

/// The tables show what is counted where, whether rows were kept or passed on.
#[tokio::test(flavor = "multi_thread")]
async fn every_node_has_its_time_and_rows() {
    let map = "~~~~toml node\nid = \"m\"\ntype = \"transform.map\"\ninput = \"src\"\n[outputs.big]\nwhen = \"amt > 500\"\n[outputs.rest]\notherwise = true\n~~~~\n\n#### Mapping: `m.big`\n\n| target | type | expr |\n|---|---|---|\n| `id` | `int` | `id` |\n\n#### Mapping: `m.rest`\n\n| target | type | expr |\n|---|---|---|\n| `id` | `int` | `id` |\n\n";
    let body = source("[on_parse_error]\nroute_to = \"reject\"") + &sink("bad", "src.reject") + map + &sink("o1", "m.big") + &sink("o2", "m.rest");
    for keep in ["", KEEP] {
        let d = tempfile::tempdir().unwrap();
        write_input(d.path(), &[5, 40_000]);
        let s = run(&(body.clone() + keep), d.path(), 4096).await.unwrap();
        let of = |id: &str| s.nodes.iter().find(|n| n.node == id).unwrap_or_else(|| panic!("no {id}: {:?}", s.nodes)).clone();
        assert_eq!(s.nodes.len(), 5, "{:?}", s.nodes);
        let good = ROWS as u64 - 2;
        assert_eq!((of("src").rows, of("src").rejected), (Some(good), 2));
        assert_eq!(of("m").rows, Some(good));
        assert_eq!(of("o1").rows.unwrap() + of("o2").rows.unwrap(), good);
        assert_eq!(of("bad").rows, Some(2));
        assert_eq!(of("src").within.as_deref(), keep.is_empty().then_some("m"));
        assert_eq!(of("o1").within.as_deref(), Some("m"));
        assert!(of("m").ms > 0);
    }
}

fn error(r: anyhow::Result<RunSummary>) -> String {
    format!("{:#}", r.err().expect("the run must fail"))
}

fn is_clean(dir: &Path) {
    let left: Vec<_> = fs::read_dir(dir).unwrap().map(|e| e.unwrap().file_name().to_string_lossy().to_string()).collect();
    let mut left: Vec<_> = left.into_iter().filter(|n| n != "a.csv" && n != "fx.csv").collect();
    left.retain(|n| !dir.join(n).is_dir() || fs::read_dir(dir.join(n)).unwrap().next().is_some());
    assert!(left.is_empty(), "{left:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_error_in_the_file_is_reported_as_the_files() {
    let d = tempfile::tempdir().unwrap();
    write_input(d.path(), &[ROWS - 2]);
    // Also in rows that the query would not have read.
    for text in ["SELECT id FROM main WHERE id > 5", "SELECT id FROM main LIMIT 5", "SELECT ccy, count(*) AS n FROM main GROUP BY ccy"] {
        let e = error(run(&(source("") + &sql("f", text) + &sink("o", "f")), d.path(), 4096).await);
        assert!(e.starts_with("stage 'src': BAD_SOURCE_ROW: a.csv row 59999"), "{text}: {e}");
        is_clean(d.path());
    }
    write_input(d.path(), &[]);
    let few = "preflight = { min_rows = 60001 }";
    let e = error(run(&(source(few) + &sql("f", "SELECT id FROM main LIMIT 5") + &sink("o", "f")), d.path(), 4096).await);
    assert!(e.starts_with("stage 'src'") && e.contains("60001"), "{e}");
    is_clean(d.path());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_error_of_the_next_node_stops_the_reader_and_the_writer() {
    let d = tempfile::tempdir().unwrap();
    write_input(d.path(), &[]);
    let body = source("") + &sql("f", "SELECT id, CAST(ccy AS INT) AS x FROM main WHERE id > 30000") + &sink("o", "f");
    let e = error(run(&body, d.path(), 4096).await);
    assert!(e.starts_with("stage 'f'"), "{e}");
    is_clean(d.path());
    // An output that cannot be written is the sink's error, and nobody waits for it.
    let body = source("") + &sql("f", "SELECT id FROM main") + &node("id = \"o\"\ntype = \"sink.file\"\nformat = \"fixed\"\ninput = \"f\"\nuri = \"@DIR@/o.dat\"\n[columns]\nid = \"int(2)\"");
    let e = error(run(&body, d.path(), 4096).await);
    assert!(e.starts_with("sink 'o'"), "{e}");
    is_clean(d.path());
}

/// A join without an equality whose left side does not fit in memory: never fewer rows, and never a row twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_join_that_does_not_fit_in_memory_never_gives_another_answer() {
    // Wide rows, or the query would run on one thread.
    let wide = "x".repeat(5000);
    let rows: String = (0..3000).map(|i| format!("{i},{},{wide}\n", i % 97)).collect();
    let many = "(SELECT b.v, b.n FROM t a JOIN t b ON a.v < b.v) x";
    let few = "(SELECT v FROM t WHERE n < 5) d";
    for (name, sql) in [
        ("inner", format!("SELECT count(*) AS n, sum(x.v) AS v FROM {many} JOIN {few} ON d.v < x.v")),
        ("right", format!("SELECT count(*) AS n, sum(x.v) AS v FROM {many} RIGHT JOIN {few} ON d.v > x.v + 1")),
        ("left", format!("SELECT count(*) AS n, sum(x.v) AS v FROM {many} LEFT JOIN {few} ON d.v > x.v + 1")),
        ("not exists", format!("SELECT count(*) AS n, sum(x.v) AS v FROM {many} WHERE NOT EXISTS (SELECT 1 FROM {few} WHERE d.v > x.v + 1)")),
    ] {
        let job = Job::new()
            .csv("src", "n = \"int64\"\nv = \"int64\"\nwide = \"string\"", &format!("n,v,wide\n{rows}"))
            .node("q", "transform.sql", &format!("sql = \"\"\"{sql}\"\"\"\n[inputs]\nt = \"src\""))
            .out("out", "q");
        let run = async |memory| {
            let cfg = EngineConfig { target_partitions: 4, memory_limit_mb: memory, ..Default::default() };
            job.run_with(&cfg).await.map(|_| std::fs::read_to_string(job.path().join("out.csv")).unwrap())
        };
        let right = run(4000).await.unwrap();
        assert_eq!(run(64).await.unwrap(), right, "{name}");
    }
}
