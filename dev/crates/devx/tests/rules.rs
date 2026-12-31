//! Rules in `formats/` for data whose columns are known: datasets, tables, Excel, JSON and Parquet.

use std::fs;
use std::path::Path;

use datafusion::arrow::array::{ArrayRef, Decimal128Array, Float64Array, Int32Array, RecordBatch, StringArray};
use datafusion::parquet::arrow::ArrowWriter;
use engine::run_pipeline;

mod common;
use common::Job;

fn rules(root: &Path, name: &str, settings: &str, rows: &str) {
    let table = if rows.is_empty() { String::new() } else { format!("#### Columns\n\n| column | clean | check | note |\n|---|---|---|---|\n{rows}\n") };
    fs::create_dir_all(root.join("formats")).unwrap();
    fs::write(root.join(format!("formats/{name}.format.md")), format!("# {name}\n\n~~~~toml format\n{settings}\n~~~~\n\n{table}")).unwrap();
}

/// A project in which `w` writes the dataset `risk.customer` and others read it.
struct Project(tempfile::TempDir);

const DAY: &str = "[params]\nbiz_date = { type = \"date\", required = true }\n";

impl Project {
    fn new() -> Self {
        let p = Self(tempfile::tempdir().unwrap());
        fs::create_dir(p.root().join("pipelines")).unwrap();
        fs::write(p.root().join("clearpipe.toml"), "").unwrap();
        p.pipe(
            "w",
            "~~~~toml node\nid = \"src\"\ntype = \"source.file\"\nuri = \"$ROOT/cust.csv\"\nformat = \"csv\"\n[schema]\nid = \"string\"\ntier = \"string?\"\nbal = \"decimal(18, 2)?\"\n~~~~\n\n~~~~toml node\nid = \"out\"\ntype = \"sink.file\"\ninput = \"src\"\ndataset = \"risk.customer\"\n~~~~\n",
        );
        p.reader("r", "", "");
        p
    }

    fn root(&self) -> &Path {
        self.0.path()
    }

    fn pipe(&self, id: &str, body: &str) {
        let text = format!("~~~~toml pipeline\nid = \"{id}\"\n{DAY}~~~~\n\n{body}").replace("$ROOT", &self.root().display().to_string().replace('\\', "/"));
        fs::write(self.root().join(format!("pipelines/{id}.pipe.md")), text).unwrap();
    }

    fn reader(&self, id: &str, more: &str, rest: &str) {
        self.pipe(id, &format!("~~~~toml node\nid = \"d\"\ntype = \"source.file\"\ndataset = \"risk.customer\"\n{more}\n~~~~\n\n~~~~toml node\nid = \"o\"\ntype = \"sink.file\"\ninput = \"d\"\nuri = \"$ROOT/{id}.csv\"\n~~~~\n{rest}"));
    }

    fn compile(&self, id: &str) -> anyhow::Result<ir::PipelineIR> {
        let defaults = ir::ProjectDefaults::load_from_dir(self.root())?;
        let raw = fs::read_to_string(self.root().join(format!("pipelines/{id}.pipe.md")))?;
        let p = ir::compile_pipeline(&pipemd::parse_pipe_md(&raw)?, &defaults)?;
        engine::check_env(self.root(), &p, "dev")?;
        Ok(p)
    }

    async fn run(&self, id: &str, day: &str) -> anyhow::Result<Vec<String>> {
        let p = self.compile(id)?;
        let given = [("biz_date".to_string(), day.to_string())].into();
        let resolved = ir::resolve_params(self.root(), &p.param_sets, &p.params, "dev", &given, None)?;
        Ok(run_pipeline(&p, &resolved).await?.warnings)
    }

    /// Write the dataset for a day.
    async fn write(&self, day: &str, rows: &str) {
        fs::write(self.root().join("cust.csv"), format!("id,tier,bal\n{rows}")).unwrap();
        self.run("w", day).await.unwrap();
    }

    fn wrong(&self, id: &str) -> String {
        format!("{:#}", self.compile(id).expect_err("should not compile"))
    }

    fn read(&self, id: &str) -> String {
        fs::read_to_string(self.root().join(format!("{id}.csv"))).unwrap()
    }
}

#[tokio::test]
async fn every_reader_of_a_dataset_gets_clean_and_checked_rows() {
    let p = Project::new();
    rules(p.root(), "customer", "dataset = \"risk.customer\"\ncheck = [\"count(*) >= 2\", \"bal < 1000 or tier = 'A'\"]", "| tier | upper(trim(tier)) | tier in ('A', 'B') | |\n| bal | coalesce(bal, 0) | bal >= 0 | |");
    p.write("2026-12-22", "1, a ,5.10\n2,B,\n").await;
    p.reader("second", "", "");
    for id in ["r", "second"] {
        p.run(id, "2026-12-22").await.unwrap();
        // The check sees what cleaning gives: ' a ' became 'A'.
        assert_eq!(p.read(id), "id,tier,bal\n1,A,5.10\n2,B,0.00\n");
    }
    p.write("2026-12-23", "1,x,5\n2,B,-1\n3,B,2000\n4,,1\n").await;
    let e = format!("{:#}", p.run("r", "2026-12-23").await.unwrap_err());
    for why in ["BAD_SOURCE_ROW: 3 bad rows of 4", "risk.customer row 1: CHECK:tier: tier in ('A', 'B')", "row 2: CHECK:bal: bal >= 0", "row 3: CHECK: bal < 1000 or tier = 'A'", "formats/customer.format.md"] {
        assert!(e.contains(why), "{why}: {e}");
    }
    p.write("2026-12-24", "1,A,5\n").await;
    let e = format!("{:#}", p.run("r", "2026-12-24").await.unwrap_err());
    assert!(e.contains("CHECK_FAILED: 'risk.customer'") && e.contains("count(*) >= 2 (here count(*) is 1)"), "{e}");
}

#[tokio::test]
async fn bad_rows_go_to_the_node_that_reads_them() {
    let p = Project::new();
    rules(p.root(), "customer", "dataset = \"risk.customer\"\ncheck = [\"count(*) >= 0.5 * last.count\"]", "| bal | | bal >= 0 | |");
    p.reader("r", "", "\n~~~~toml node\nid = \"bad\"\ntype = \"sink.file\"\ninput = \"d.reject\"\nuri = \"$ROOT/bad.csv\"\n~~~~\n");
    p.write("2026-12-21", "1,A,1\n2,A,1\n").await;
    p.run("r", "2026-12-21").await.unwrap();
    assert_eq!(p.read("bad"), "_source_file,_source_row,_raw_line,_reject_reason\n");
    p.write("2026-12-22", "1,A,1\n2,A,-1\n3,A,2\n4,A,3\n5,A,3\n").await;
    p.run("r", "2026-12-22").await.unwrap();
    assert_eq!(p.read("r").lines().count(), 5);
    let bad = p.read("bad");
    assert!(bad.contains("risk.customer,2,") && bad.contains("CHECK:bal: bal >= 0") && bad.lines().count() == 2, "{bad}");
    // A load with rows left out is not what the next one is compared with.
    p.write("2026-12-23", "1,A,1\n").await;
    p.run("r", "2026-12-23").await.unwrap();
}

#[tokio::test]
async fn a_dataset_is_compared_with_the_day_before() {
    let p = Project::new();
    rules(p.root(), "customer", "dataset = \"risk.customer\"\ncheck = [\"count(*) >= 0.7 * last.count\"]\nwarn = [\"sum(bal) <= 1.5 * last.sum(bal)\"]", "");
    p.write("2026-12-21", &"1,A,1\n".repeat(10)).await;
    let w = p.run("r", "2026-12-21").await.unwrap();
    assert!(w.len() == 1 && w[0].contains("no earlier load to compare with"), "{w:?}");
    p.write("2026-12-22", &"1,A,1\n".repeat(6)).await;
    let e = format!("{:#}", p.run("r", "2026-12-22").await.unwrap_err());
    assert!(e.contains("here count(*) is 6, last.count is 10"), "{e}");
    p.write("2026-12-22", &"1,A,3\n".repeat(7)).await;
    let w = p.run("r", "2026-12-22").await.unwrap();
    assert!(w.len() == 1 && w[0].contains("sum(bal) is 21.00, last.sum(bal) is 10.00"), "{w:?}");
    // Another pipeline that reads the same day is compared with the same load.
    p.reader("second", "", "");
    assert_eq!(p.run("second", "2026-12-22").await.unwrap().len(), 1);
    // `date` says which day is read, so that is the day of the load.
    p.reader("old", "date = \"previous\"", "");
    let w = p.run("old", "2026-12-22").await.unwrap();
    assert!(w.len() == 1 && w[0].contains("no earlier load"), "{w:?}");
}

#[tokio::test]
async fn a_node_that_takes_few_columns_is_checked_all_the_same() {
    let p = Project::new();
    rules(p.root(), "customer", "dataset = \"risk.customer\"\ncheck = [\"sum(bal) > 5\"]", "| id | id \\|\\| tier | bal > 0 | |");
    p.reader("r", "[schema]\nid = \"string\"", "");
    p.write("2026-12-22", "1,A,5\n2,B,1\n").await;
    p.run("r", "2026-12-22").await.unwrap();
    assert_eq!(p.read("r"), "id\n1A\n2B\n");
    p.write("2026-12-22", "1,A,5\n2,B,-1\n").await;
    assert!(format!("{:#}", p.run("r", "2026-12-22").await.unwrap_err()).contains("CHECK:id: bal > 0"));
    // Nothing to clean and nothing bad: the rows are not copied.
    rules(p.root(), "customer", "dataset = \"risk.customer\"\ncheck = [\"sum(bal) > 5\", \"bal > 0\"]", "");
    p.write("2026-12-22", "1,A,5\n2,B,1\n").await;
    p.run("r", "2026-12-22").await.unwrap();
    assert_eq!(p.read("r"), "id\n1\n2\n");
}

#[tokio::test]
async fn mistakes_are_found_before_a_run() {
    let p = Project::new();
    p.write("2026-12-22", "1,A,5\n").await;
    for (settings, rows, why) in [
        ("dataset = \"risk.customer\"", "| ballance | | ballance > 0 | |", "there is no column 'ballance' (columns: "),
        ("dataset = \"risk.customer\"", "| bal | to_float(bal) | | |", "floating-point number"),
        ("dataset = \"risk.customer\"", "| bal | | bal + 1 | |", "it must be a condition"),
        ("dataset = \"risk.customer\"", "| bal | | bal > sum(bal) | |", "looks at the whole"),
        ("dataset = \"risk.customer\"\ncheck = [\"count(*) >\"]", "", "count(*) >"),
        ("dataset = \"risk.customer\"\ncheck = [\"max(code('x', tier)) = 'A'\"]", "", "code() is for the columns"),
        ("dataset = \"risk.customer\"\nchek = [\"count(*) > 1\"]", "", "unknown setting 'chek'"),
    ] {
        rules(p.root(), "customer", settings, rows);
        let e = p.wrong("r");
        assert!(e.contains(why) && e.contains("formats/customer.format.md"), "{settings} {rows}: {e}");
    }
    rules(p.root(), "customer", "dataset = \"risk.customer\"\ncheck = [\"count(*) > 1\"]", "");
    rules(p.root(), "sub", "dataset = \"risk.customer\"\ncheck = [\"count(*) > 2\"]", "");
    assert!(p.wrong("r").contains("has rules in several files; put them into one: formats/customer.format.md, formats/sub.format.md"));
    // A file that cannot be read may hold the rules; they are not left out in silence.
    fs::remove_file(p.root().join("formats/sub.format.md")).unwrap();
    fs::write(p.root().join("formats/customer.format.md"), "~~~~toml format\ndataset = \"risk.customer\"\ncheck = [\n~~~~\n").unwrap();
    assert!(p.wrong("r").contains("may hold the rules of 'risk.customer'"), "{}", p.wrong("r"));
    // The dataset of the day of the run needs no parameter, but a comparison needs a day.
    rules(p.root(), "customer", "format = \"excel\"\ncheck = [\"count(*) > 1\"]", "");
    p.pipe("c", "~~~~toml node\nid = \"s\"\ntype = \"source.file\"\nformat = \"csv\"\nformat_file = \"formats/customer.format.md\"\nuri = \"$ROOT/cust.csv\"\n~~~~\n\n~~~~toml node\nid = \"o\"\ntype = \"sink.file\"\ninput = \"s\"\nuri = \"$ROOT/c.csv\"\n~~~~\n");
    assert!(p.wrong("c").contains("holds rules for Excel files, which this node does not read"), "{}", p.wrong("c"));
}

#[tokio::test]
async fn the_folder_is_checked_with_the_formats() {
    let p = Project::new();
    rules(p.root(), "customer", "dataset = \"risk.customer\"\ncheck = [\"count(*) > 1\"]", "");
    rules(p.root(), "typo", "dataset = \"risk.custmer\"\ncheck = [\"count(*) > 1\"]", "");
    rules(p.root(), "table", "connection = \"dwh\"\ntable = \"public.cust\"\ncheck = [\"count(*) > 1\"]", "");
    let defaults = ir::ProjectDefaults::load_from_dir(p.root()).unwrap();
    let (good, wrong) = engine::check_format_folder("formats", &defaults).unwrap();
    assert!(good.is_empty() && wrong.is_empty(), "{good:?} {wrong:?}");
    let found = engine::check_rules_folder("formats", &defaults);
    let text = |n: &str| match &found.iter().find(|(name, _)| name == n).unwrap().1 {
        Ok(t) => t.clone(),
        Err(e) => format!("wrong: {e:#}"),
    };
    assert_eq!(text("customer"), "rules for the dataset 'risk.customer', read by r.pipe.md");
    assert!(text("typo").starts_with("wrong: no pipeline in pipelines/ writes dataset 'risk.custmer'"));
    assert!(text("table").contains("no pipeline reads it yet"));
}

#[tokio::test]
async fn rules_can_be_tested_with_a_few_rows() {
    let p = Project::new();
    rules(p.root(), "customer", "dataset = \"risk.customer\"\ncheck = [\"count(*) >= 1000\"]", "| tier | upper(tier) | tier in ('A') | |");
    let test = "\n~~~~toml test\nid = \"t\"\ntarget = \"d\"\n~~~~\n\n#### Input: `t.main`\n| id | tier | bal |\n|---|---|---|\n| 1 | a | 1.00 |\n| 2 | b | 1.00 |\n\n#### Expect: `t.out`\n| id | tier | bal |\n|---|---|---|\n| 1 | A | 1.00 |\n";
    let reject = "\n#### Expect: `t.reject`\n| _source_row | _reject_reason |\n|---|---|\n| 2 | CHECK:tier: tier in ('A') |\n";
    p.reader("r", "", &format!("{test}{reject}"));
    let done = engine::testing::run_pipeline_tests(&p.compile("r").unwrap()).await.unwrap();
    assert!(matches!(done[0].status, engine::testing::TestStatus::Passed), "{:?}", done[0].status);
    p.reader("r", "", test);
    let done = engine::testing::run_pipeline_tests(&p.compile("r").unwrap()).await.unwrap();
    assert!(format!("{:?}", done[0].status).contains("row 2 of the input is a bad row"), "{:?}", done[0].status);
}

fn named(kind: &str, name: &str, node: &str, settings: &str, rows: &str) -> Job {
    let j = Job::new();
    rules(j.path(), name, &format!("format = \"{kind}\"\n{settings}"), rows);
    let at = j.path().display().to_string().replace('\\', "/");
    j.node("s", "source.file", &node.replace("$AT", &at).replace("$RULES", &format!("format_file = \"formats/{name}.format.md\""))).out("o", "s")
}

#[tokio::test]
async fn excel_json_and_xml_files_name_their_rules() {
    let report = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/data/report.xlsx");
    let node = format!("uri = '{report}'\nrange = \"A3:F\"\non_parse_error = {{ route_to = \"reject\" }}\n$RULES\n[columns]\nid = \"string! at 編號\"\namt = \"decimal(9, 2) at 金額 (HKD)\"\nd = \"date(yyyyMMdd) at 日期\"");
    let j = named("excel", "x", &node, "", "| id | lpad(id, 4, '0') | | |\n| amt | | amt < 1000 | |").out("bad", "s.reject");
    j.run().await.unwrap();
    assert!(j.read("o").contains("\n0001,0.30,") && j.read("o").contains("\n0006,6.00,"), "{}", j.read("o"));
    let bad = j.read("bad");
    // Those that could not be read, and the one that breaks the rule with its place in the file.
    assert!(bad.contains("INVALID_DECIMAL:amt") && bad.contains("report.xlsx,5,") && bad.contains("CHECK:amt: amt < 1000"), "{bad}");

    let j = named("json", "x", "uri = \"$AT/a.json\"\nformat = \"json\"\n$RULES\n[columns]\nid = \"int\"\nn = \"string?\"", "check = [\"count(*) = 2\"]", "| n | nullif(n, '-') | | |");
    fs::write(j.path().join("a.json"), "[{\"id\": 1, \"n\": \"-\"}, {\"id\": 2, \"n\": \"x\"}]").unwrap();
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "id,n\n1,\n2,x\n");

    let node = "uri = \"$AT/a.xml\"\nformat = \"xml\"\nrows = \"list/item\"\n$RULES\n[columns]\nid = \"int at @id\"\nn = \"string?\"\namt = \"decimal(9, 2)\"";
    let j = named("xml", "x", node, "check = [\"count(*) >= 2\", \"sum(amt) > 2\"]", "| n | upper(trim(n)) | n in ('A', 'B') | |\n| amt | | amt > 0 | |");
    let write = |rows: &str| fs::write(j.path().join("a.xml"), format!("<list>{rows}</list>")).unwrap();
    let good = "<item id=\"1\"><n> a </n><amt>1.50</amt></item><item id=\"2\"><n>b</n><amt>1.00</amt></item>";
    write(good);
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "id,n,amt\n1,A,1.50\n2,B,1.00\n");
    write(&format!("{good}<item id=\"3\"><n>c</n><amt>-1.00</amt></item>"));
    let e = j.error().await;
    assert!(e.contains("BAD_SOURCE_ROW: 1 bad rows of 3") && e.contains("CHECK:n: n in ('A', 'B')") && e.contains("CHECK:amt: amt > 0"), "{e}");
    write("<item id=\"1\"><n>a</n><amt>5.00</amt></item>");
    assert!(j.error().await.contains("count(*) >= 2 (here count(*) is 1)"));
}

#[tokio::test]
async fn columns_keep_the_types_and_names_of_a_parquet_file() {
    let node = "uri = \"$AT/a.parquet\"\n$RULES";
    let j = named("parquet", "x", node, "check = [\"min(rate) > 0\", \"\\\"CUST_ID\\\" > 0\"]", "| cust_id | cust_id * 10 | cust_id < 100 | |\n| rate | rate * 2 | | |\n| Amt | round(amt / 3, 2) | | |");
    let write = |ids: Vec<i32>| {
        let n = ids.len();
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("CUST_ID", std::sync::Arc::new(Int32Array::from(ids))),
            ("Amt", std::sync::Arc::new(Decimal128Array::from(vec![1000; n]).with_precision_and_scale(18, 2).unwrap())),
            ("RATE", std::sync::Arc::new(Float64Array::from(vec![0.25; n]))),
            ("NAME", std::sync::Arc::new(StringArray::from(vec!["x"; n]))),
        ];
        let b = RecordBatch::try_from_iter(columns).unwrap();
        let mut w = ArrowWriter::try_new(fs::File::create(j.path().join("a.parquet")).unwrap(), b.schema(), None).unwrap();
        w.write(&b).unwrap();
        w.close().unwrap();
    };
    write(vec![1, 2]);
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "CUST_ID,Amt,RATE,NAME\n10,3.33,0.5,x\n20,3.33,0.5,x\n");
    // The result does not fit the column: a bad row, not another value.
    write(vec![1, 2_000_000_000]);
    let e = j.error().await;
    assert!(e.contains("a.parquet row 2: "), "{e}");
}

#[tokio::test]
async fn the_overview_shows_the_rows_even_when_a_check_fails() {
    let p = Project::new();
    rules(p.root(), "customer", "dataset = \"risk.customer\"\ncheck = [\"count(*) >= 5\"]", "| tier | upper(tier) | tier <> 'X' | |");
    p.write("2026-12-22", "1,a,1\n2,x,1\n3,b,1\n").await;
    let ir = p.compile("r").unwrap();
    let given = [("biz_date".to_string(), "2026-12-22".to_string())].into();
    let resolved = ir::resolve_params(p.root(), &ir.param_sets, &ir.params, "dev", &given, None).unwrap();
    let cfg = engine::EngineConfig::default();
    let look = |most| Box::pin(engine::source_overview(&ir, &resolved, &cfg, "d", most));
    let o = serde_json::to_value(look(1000).await.unwrap()).unwrap().to_string();
    assert!(o.contains("count(*) >= 5") && o.contains("1 bad row is left out here") && o.contains("CHECK:tier"), "{o}");
    let o = serde_json::to_value(look(1).await.unwrap()).unwrap().to_string();
    assert!(o.contains("not cleaned or checked yet"), "{o}");
}

#[tokio::test]
async fn codes_and_shared_functions_can_be_used() {
    let p = Project::new();
    fs::create_dir_all(p.root().join("codes")).unwrap();
    fs::write(p.root().join("codes/tier.csv"), "old,new\na,GOLD\nb,SILVER\n").unwrap();
    rules(p.root(), "customer", "dataset = \"risk.customer\"", "| tier | code('tier', low(tier)) | | |");
    fs::write(p.root().join("formats/common.md"), "~~~~toml fn\nname = \"low\"\nparams = [{ name = \"x\", type = \"string\" }]\nreturns = \"string\"\nbody = \"lower(trim(x))\"\n~~~~\n").unwrap();
    p.write("2026-12-22", "1, A,1\n2,b,1\n").await;
    p.run("r", "2026-12-22").await.unwrap();
    assert_eq!(p.read("r"), "id,tier,bal\n1,GOLD,1.00\n2,SILVER,1.00\n");
    p.write("2026-12-22", "1,c,1\n").await;
    let e = format!("{:#}", p.run("r", "2026-12-22").await.unwrap_err());
    assert!(e.contains("CODE_NOT_FOUND"), "{e}");
}
