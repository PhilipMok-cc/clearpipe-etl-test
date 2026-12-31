//! Parquet between pipelines: what `[schema]` promises, and datasets by name.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, Date32Array, Decimal128Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};

mod common;
use common::Job;

fn parquet(path: &Path, statistics: bool, columns: Vec<(&str, ArrayRef)>) {
    let batch = RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(n, a)| (n, a, true))).unwrap();
    let level = if statistics { EnabledStatistics::Page } else { EnabledStatistics::None };
    let props = WriterProperties::builder().set_statistics_enabled(level).build();
    let mut w = ArrowWriter::try_new(fs::File::create(path).unwrap(), batch.schema(), Some(props)).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

fn texts(v: &[Option<&str>]) -> ArrayRef {
    Arc::new(StringArray::from(v.to_vec()))
}

fn ints(v: &[i64]) -> ArrayRef {
    Arc::new(Int64Array::from(v.to_vec()))
}

fn money(v: i128, precision: u8, scale: i8) -> ArrayRef {
    Arc::new(Decimal128Array::from(vec![v]).with_precision_and_scale(precision, scale).unwrap())
}

/// A job that copies `in/*.parquet` to a CSV file.
fn copy(schema: &str) -> (Job, PathBuf) {
    let j = Job::new();
    let dir = j.path().join("in");
    fs::create_dir(&dir).unwrap();
    let j = j.node("p", "source.file", &format!("format = \"parquet\"\nuri = \"{}\"\n{schema}", dir.display().to_string().replace('\\', "/"))).out("o", "p");
    (j, dir)
}

#[tokio::test]
async fn schema_gives_its_columns_and_types_whatever_the_order_in_the_file() {
    let (j, dir) = copy("[schema]\namt = \"decimal(18, 2)\"\nid = \"int\"\nd = \"date\"");
    let day: ArrayRef = Arc::new(Date32Array::from(vec![20_000]));
    let small: ArrayRef = Arc::new(Int32Array::from(vec![7]));
    parquet(&dir.join("a.parquet"), true, vec![("id", small), ("extra", texts(&[Some("x")])), ("d", day.clone()), ("amt", money(125, 9, 1))]);
    parquet(&dir.join("b.parquet"), true, vec![("d", day), ("amt", ints(&[3])), ("id", ints(&[8]))]);
    let s = j.run().await.unwrap();
    assert_eq!(j.read("o"), "amt,id,d\n12.50,7,2024-10-04\n3.00,8,2024-10-04\n");
    assert!(s.warnings.is_empty(), "{:?}", s.warnings);
}

#[tokio::test]
async fn a_file_that_is_not_what_schema_says_stops_the_run() {
    for (schema, wanted) in [
        ("nid = \"string!\"", "no column 'nid'"),
        ("ID = \"int\"", "it is written 'id' there"),
        ("id = \"string\"", "column 'id' is int, not string"),
        ("name = \"string!\"", "column 'name' has no value in 1 rows"),
        ("name = \"string\"", "write '?' after its type"),
        ("amt = \"decimal(18, 1)\"", "column 'amt' is decimal(18, 2), not decimal(18, 1)"),
        ("rate = \"decimal(9, 4)\"", "is double, not decimal(9, 4)"),
    ] {
        for statistics in [true, false] {
            let (j, dir) = copy(&format!("[schema]\n{schema}"));
            let rate: ArrayRef = Arc::new(Float64Array::from(vec![0.5, 0.5]));
            let amt: ArrayRef = Arc::new(Decimal128Array::from(vec![1, 2]).with_precision_and_scale(18, 2).unwrap());
            parquet(&dir.join("a.parquet"), statistics, vec![("id", ints(&[1, 2])), ("name", texts(&[Some("A"), None])), ("amt", amt), ("rate", rate)]);
            let e = j.error().await;
            assert!(e.contains("SCHEMA_MISMATCH") && e.contains(wanted), "{schema}: {e}");
            assert!(!j.path().join("o.csv").exists());
        }
    }
}

#[tokio::test]
async fn one_wrong_file_of_many_is_named_and_an_optional_column_may_be_empty() {
    let (j, dir) = copy("[schema]\nid = \"int\"\nname = \"string?\"");
    parquet(&dir.join("a.parquet"), true, vec![("id", ints(&[1])), ("name", texts(&[None]))]);
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "id,name\n1,\n");
    parquet(&dir.join("b.parquet"), true, vec![("id", ints(&[2]))]);
    let e = j.error().await;
    assert!(e.contains("b.parquet") && e.contains("no column 'name'"), "{e}");
}

#[tokio::test]
async fn a_value_too_large_for_the_declared_type_stops_the_run() {
    let (j, dir) = copy("[schema]\namt = \"decimal(5, 2)\"");
    parquet(&dir.join("a.parquet"), true, vec![("amt", money(1_234_567, 18, 2))]);
    let e = j.error().await;
    assert!(e.contains("too large") || e.contains("precision"), "{e}");
}

#[tokio::test]
async fn times_with_a_zone_become_times_of_the_pipeline() {
    let (j, dir) = copy("[schema]\nt = \"timestamp\"");
    let t: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![1_766_361_600_000_000]).with_timezone("UTC"));
    parquet(&dir.join("a.parquet"), true, vec![("t", t)]);
    j.run().await.unwrap();
    assert!(j.read("o").contains("2025-12-22T08:00:00") || j.read("o").contains("2025-12-22 08:00:00"), "{}", j.read("o"));
}

#[tokio::test]
async fn without_schema_uneven_files_are_reported() {
    let (j, dir) = copy("");
    parquet(&dir.join("a.parquet"), true, vec![("id", ints(&[1])), ("x", ints(&[5]))]);
    parquet(&dir.join("b.parquet"), true, vec![("id", ints(&[2]))]);
    let s = j.run().await.unwrap();
    assert_eq!(j.read("o"), "id,x\n1,5\n2,\n");
    assert!(s.warnings.iter().any(|w| w.contains("'x' (not in") && w.contains("b.parquet")), "{:?}", s.warnings);
}

const DAY: &str = "[params]\nbiz_date = { type = \"date\", default = \"2026-12-22\" }\nregion = { type = \"string\", default = \"HK\" }\n";

/// A project with pipelines that hand datasets to each other.
struct Project {
    dir: tempfile::TempDir,
}

impl Project {
    fn new(settings: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("pipelines")).unwrap();
        fs::write(dir.path().join("clearpipe.toml"), settings).unwrap();
        fs::write(dir.path().join("cust.csv"), "cust_id,name,bal\nC1,Ann,10.50\nC2,Bob,3.00\n").unwrap();
        Self { dir }
    }

    /// `head` is what follows the id, such as the parameters.
    fn pipe(&self, id: &str, head: &str, body: &str) -> &Self {
        let text = format!("~~~~toml pipeline\nid = \"{id}\"\n{head}~~~~\n\n{body}").replace("$ROOT", &self.dir.path().display().to_string().replace('\\', "/"));
        fs::write(self.dir.path().join(format!("pipelines/{id}.pipe.md")), text).unwrap();
        self
    }

    /// A pipeline that writes `risk.customer` from the CSV file.
    fn writer(&self, head: &str, more: &str) -> &Self {
        self.pipe("w", head, &(source() + &node("out", "sink.file", &format!("input = \"src\"\ndataset = \"risk.customer\"\n{more}"))))
    }

    /// A pipeline that copies `risk.customer` to `<id>.csv`.
    fn reader(&self, id: &str, head: &str, more: &str) -> &Self {
        let out = format!("input = \"d\"\nuri = \"$ROOT/{id}.csv\"");
        self.pipe(id, head, &(node("d", "source.file", &format!("dataset = \"risk.customer\"\n{more}")) + &node("o", "sink.file", &out)))
    }

    fn compile(&self, id: &str) -> anyhow::Result<ir::PipelineIR> {
        let defaults = ir::ProjectDefaults::load_from_dir(self.dir.path())?;
        let raw = fs::read_to_string(self.dir.path().join(format!("pipelines/{id}.pipe.md")))?;
        let p = ir::compile_pipeline(&pipemd::parse_pipe_md(&raw)?, &defaults)?;
        engine::check_env(self.dir.path(), &p, "dev")?;
        Ok(p)
    }

    fn resolved(&self, p: &ir::PipelineIR, values: &[(&str, &str)]) -> ir::ResolvedParams {
        let given = values.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        ir::resolve_params(self.dir.path(), &p.param_sets, &p.params, "dev", &given, None).unwrap()
    }

    async fn run(&self, id: &str, values: &[(&str, &str)]) -> anyhow::Result<engine::RunSummary> {
        let p = self.compile(id)?;
        let resolved = engine::with_remembered(&p, self.resolved(&p, values))?;
        engine::run_pipeline_with_config(&p, &resolved, &engine::EngineConfig::default()).await
    }

    async fn error(&self, id: &str, values: &[(&str, &str)]) -> String {
        format!("{:#}", self.run(id, values).await.expect_err("should fail"))
    }

    fn read(&self, file: &str) -> String {
        fs::read_to_string(self.dir.path().join(file)).unwrap()
    }

    fn files(&self) -> Vec<String> {
        let folder = self.dir.path().join("datasets/dev/risk/customer");
        let days = engine::dataset_days(&folder).unwrap();
        let mut all: Vec<String> = days.iter().flat_map(|d| &d.files).map(|(_, f)| f.strip_prefix(&folder).unwrap().display().to_string().replace('\\', "/")).collect();
        all.sort();
        all
    }
}

fn node(id: &str, ty: &str, rest: &str) -> String {
    format!("~~~~toml node\nid = \"{id}\"\ntype = \"{ty}\"\n{rest}\n~~~~\n\n")
}

fn source() -> String {
    node("src", "source.file", "uri = \"$ROOT/cust.csv\"\n[schema]\ncust_id = \"string! pii\"\nname = \"string pii\"\nbal = \"decimal(18, 2)\"")
}

#[tokio::test]
async fn a_dataset_goes_from_one_pipeline_to_another_by_name_and_day() {
    let p = Project::new("");
    p.writer(DAY, "").reader("r", DAY, "").reader("prev", DAY, "date = \"previous\"").reader("fixed", "", "date = \"2026-12-21\"");
    p.run("w", &[("biz_date", "2026-12-21")]).await.unwrap();
    let e = p.error("r", &[]).await;
    assert!(e.contains("DATASET_DAY_MISSING") && e.contains("20261221"), "{e}");
    p.run("w", &[]).await.unwrap();
    p.run("w", &[]).await.unwrap();
    assert_eq!(p.files(), ["20261221.parquet", "20261222.parquet"]);
    for r in ["r", "prev", "fixed"] {
        p.run(r, &[]).await.unwrap();
        assert_eq!(p.read(&format!("{r}.csv")), "cust_id,name,bal\nC1,Ann,10.50\nC2,Bob,3.00\n", "{r}");
    }
    assert!(!p.dir.path().join("datasets/dev/risk/customer").read_dir().unwrap().any(|f| f.unwrap().file_name().to_string_lossy().starts_with("_audit")));
}

#[tokio::test]
async fn parts_are_written_apart_and_read_together_or_one_by_one() {
    let p = Project::new("");
    p.writer(DAY, "part = \"${param.region}\"").reader("all", DAY, "").reader("one", DAY, "part = \"KLN\"").reader("none", DAY, "part = \"NT\"");
    p.run("w", &[]).await.unwrap();
    p.run("w", &[("region", "KLN")]).await.unwrap();
    assert_eq!(p.files(), ["20261222/HK.parquet", "20261222/KLN.parquet"]);
    p.run("all", &[]).await.unwrap();
    assert_eq!(p.read("all.csv").lines().count(), 5);
    p.run("one", &[]).await.unwrap();
    assert_eq!(p.read("one.csv").lines().count(), 3);
    let e = p.error("none", &[]).await;
    assert!(e.contains("DATASET_PART_MISSING") && e.contains("HK, KLN"), "{e}");
    let e = p.error("w", &[("region", "a/b")]).await;
    assert!(e.contains("cannot be the name of a file"), "{e}");
    // The same day as a whole would count every row twice.
    p.writer(DAY, "");
    let e = p.error("w", &[]).await;
    assert!(e.contains("rows could count twice"), "{e}");
}

#[tokio::test]
async fn a_dataset_without_dates_has_one_copy() {
    let p = Project::new("");
    p.writer("", "").reader("r", "", "").reader("dated", DAY, "");
    p.run("w", &[]).await.unwrap();
    p.run("w", &[]).await.unwrap();
    assert_eq!(p.files(), ["latest.parquet"]);
    p.run("r", &[]).await.unwrap();
    p.run("dated", &[]).await.unwrap();
    assert_eq!(p.read("dated.csv"), p.read("r.csv"));
}

#[tokio::test]
async fn personal_data_stays_marked_from_pipeline_to_pipeline() {
    let p = Project::new("");
    p.writer(DAY, "").reader("r", DAY, "");
    p.run("w", &[]).await.unwrap();
    let hidden = |ir: ir::PipelineIR| {
        let r = p.resolved(&ir, &[]);
        async move { engine::peek_pipeline_stage(&ir, &r, &engine::EngineConfig::default(), "d", 5).await.unwrap() }
    };
    let seen = hidden(p.compile("r").unwrap()).await;
    assert!(!format!("{:?}", seen.rows).contains("Ann") && format!("{:?}", seen.rows).contains("10.50"), "{:?}", seen.rows);
    // The file still says so when the pipeline that wrote it is gone.
    fs::remove_file(p.dir.path().join("pipelines/w.pipe.md")).unwrap();
    let ir = p.compile("r").unwrap();
    assert!(ir.stages["d"].dataset.as_ref().unwrap().pii.is_empty());
    let seen = hidden(ir).await;
    assert!(!format!("{:?}", seen.rows).contains("Ann"), "{:?}", seen.rows);
}

#[tokio::test]
async fn validate_knows_what_a_dataset_holds_before_it_exists() {
    let p = Project::new("");
    p.writer(DAY, "").reader("r", DAY, "");
    let d = p.compile("r").unwrap().stages["d"].dataset.clone().unwrap();
    assert_eq!(d.pii, ["cust_id", "name"]);
    let types: Vec<String> = d.columns.iter().map(|(n, t)| format!("{n} {}", t.as_ref().unwrap().to_sql_type())).collect();
    assert_eq!(types, ["bal DECIMAL(18, 2)", "cust_id VARCHAR", "name VARCHAR"]);
    let test = "~~~~toml test\nid = \"c\"\ntype = \"contract\"\nassert = \"d.GROUP_BY(nid).SUM(bal) == o.GROUP_BY(nid).SUM(bal)\"\n~~~~\n";
    let raw = p.read("pipelines/r.pipe.md") + test;
    fs::write(p.dir.path().join("pipelines/r.pipe.md"), raw).unwrap();
    let e = format!("{:#}", p.compile("r").unwrap_err());
    assert!(e.contains("has no column 'nid'"), "{e}");
}

#[test]
fn settings_that_do_not_fit_together_are_refused() {
    let check = |head: &str, ty: &str, more: &str, wanted: &str| {
        let p = Project::new("");
        p.writer(DAY, "").pipe("x", head, &(source() + &node("n", ty, more)));
        let e = format!("{:#}", p.compile("x").expect_err(more));
        assert!(e.contains(wanted), "{more}: {e}");
    };
    check(DAY, "source.file", "dataset = \"Risk.customer\"", "lower-case letters");
    check(DAY, "source.file", "dataset = \"customer\"", "must be a prefix and a name");
    check(DAY, "source.file", "dataset = \"risk.customer\"\nuri = \"a.parquet\"", "not both");
    check(DAY, "source.file", "dataset = \"risk.custmer\"", "no pipeline in pipelines/ writes dataset 'risk.custmer'; those that are written: risk.customer");
    check("", "source.file", "dataset = \"risk.customer\"", "write which one in 'date'");
    check(DAY, "source.file", "dataset = \"risk.customer\"\ndate = \"yesterday\"", "must be \"previous\"");
    check(DAY, "source.file", "uri = \"a.parquet\"\ndate = \"previous\"", "'date' goes with 'dataset'");
    check(DAY, "sink.file", "input = \"src\"\ndataset = \"risk.other\"\ndate = \"previous\"", "'date' is for reading");
    check(DAY, "sink.file", "input = \"src\"\ndataset = \"risk.other\"\nformat = \"csv\"", "always a Parquet file");
    check(DAY, "sink.file", "input = \"src\"\ndataset = \"risk.other\"\ncommit_protocol = \"direct\"", "half a file");
    check(DAY, "sink.file", "input = \"src\"\ndataset = \"risk.customer\"", "is written by 'w'");
    check(DAY, "sink.file", "input = \"src\"\ndatasett = \"risk.other\"\nuri = \"a.csv\"", "unknown setting 'datasett'");
}

/// A list of all pipelines keeps what it finds out about the pipelines above each one. What it
/// then says must be what each pipeline says by itself, in whatever order they are compiled, also
/// when pipelines read each other in a circle.
#[test]
fn remembered_answers_are_those_of_each_pipeline_alone() {
    let p = Project::new("");
    let source = "~~~~toml node\nid = \"f\"\ntype = \"source.file\"\nuri = \"$ROOT/in.csv\"\n[schema]\nk = \"string\"\nname = \"string pii\"\nv = \"decimal(18, 2)\"\n~~~~\n\n";
    let pipe = |id: &str, reads: &[&str], writes: &str| {
        let mut body = source.to_string();
        for (n, r) in reads.iter().enumerate() {
            body += &format!("~~~~toml node\nid = \"s{n}\"\ntype = \"source.file\"\ndataset = \"c.{r}\"\ndate = \"previous\"\n~~~~\n\n");
        }
        let input = if reads.is_empty() { "f" } else { "s0" };
        body += &format!("~~~~toml node\nid = \"out\"\ntype = \"sink.file\"\ninput = \"{input}\"\ndataset = \"c.{writes}\"\n~~~~\n");
        p.pipe(id, DAY, &body);
    };
    // a, b and c in a circle; d reads all of them; e to k in a row.
    pipe("a", &["z"], "x");
    pipe("b", &["x"], "y");
    pipe("c", &["y"], "z");
    pipe("d", &["x", "y", "z"], "w");
    pipe("e", &[], "r0");
    for (n, id) in ["g", "h", "i", "j", "k"].iter().enumerate() {
        pipe(id, &[&format!("r{n}"), "w"], &format!("r{}", n + 1));
    }
    let ids = ["a", "b", "c", "d", "e", "g", "h", "i", "j", "k"];
    let said = |id: &str| {
        let ir = p.compile(id).unwrap();
        let mut all: Vec<String> = ir.stages.values().map(|s| format!("{} {:?}", s.id, s.dataset)).collect();
        all.sort();
        all.join("\n")
    };
    let alone: Vec<String> = ids.iter().map(|id| said(id)).collect();
    assert!(alone[9].contains("name") && alone[3].contains("pii"), "the rows above are known: {}", alone[9]);
    for order in [[0, 1, 2, 3, 4, 5, 6, 7, 8, 9], [9, 8, 7, 6, 5, 4, 3, 2, 1, 0], [3, 9, 1, 5, 0, 8, 2, 6, 4, 7]] {
        let together: Vec<(usize, String)> = ir::dataset::remember(|| order.iter().map(|&n| (n, said(ids[n]))).collect());
        for (n, text) in together {
            assert_eq!(text, alone[n], "{} in the order {order:?}", ids[n]);
        }
    }
    // Nothing stays behind: a changed file is seen at once.
    pipe("e", &[], "other");
    assert!(p.compile("g").is_err(), "nothing writes c.r0 any more");
}

/// One run with a wrong year must not cost the history of a dataset.
#[tokio::test]
async fn a_day_in_the_future_deletes_nothing() {
    let p = Project::new("[dataset]\nkeep = \"7d\"\n");
    p.writer(DAY, "");
    let day = |before: u64| (chrono::Local::now().date_naive() - chrono::Days::new(before)).to_string();
    let file = |day: &str| format!("{}.parquet", day.replace('-', ""));
    for d in [day(20), day(3), day(1)] {
        p.run("w", &[("biz_date", &d)]).await.unwrap();
    }
    assert_eq!(p.files(), vec![file(&day(3)), file(&day(1))], "twenty days ago is too old");
    p.run("w", &[("biz_date", "2099-12-01")]).await.unwrap();
    assert_eq!(p.files(), vec![file(&day(3)), file(&day(1)), "20991201.parquet".to_string()]);
    // The days go on from the real ones.
    p.run("w", &[("biz_date", &day(0))]).await.unwrap();
    assert_eq!(p.files(), vec![file(&day(3)), file(&day(1)), file(&day(0)), "20991201.parquet".to_string()]);
}

#[tokio::test]
async fn old_days_are_deleted_only_when_asked() {
    for (settings, left) in [
        ("", vec!["20260901.parquet", "20260923.parquet", "20261222.parquet"]),
        ("[dataset]\nkeep = \"90d\"\n", vec!["20260923.parquet", "20261222.parquet"]),
    ] {
        let p = Project::new(settings);
        p.writer(DAY, "");
        for day in ["2026-09-01", "2026-09-23", "2026-12-22"] {
            p.run("w", &[("biz_date", day)]).await.unwrap();
        }
        assert_eq!(p.files(), left, "{settings}");
        // A day that is made again stays, however old it is.
        p.run("w", &[("biz_date", "2026-08-01")]).await.unwrap();
        assert!(p.files().contains(&"20260801.parquet".to_string()));
    }
    let e = ir::ProjectDefaults::load_from_dir(Project::new("[dataset]\nkeep = \"3 months\"\n").dir.path()).unwrap_err();
    assert!(e.to_string().contains("\"90d\""), "{e}");
}

/// Four groups of sources, each with its own date, in one pipeline.
#[tokio::test]
async fn each_source_reads_the_day_it_asks_for() {
    let p = Project::new("[defaults]\ncalendar = \"hkg\"\n");
    fs::create_dir(p.dir.path().join("calendars")).unwrap();
    fs::copy(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../demo/calendars/hkg.toml"), p.dir.path().join("calendars/hkg.toml")).unwrap();
    let head = "[params]\nbiz_date = { type = \"date\", required = true }\nlast_day = { type = \"date\", default = \"previous\" }\nmonth_end = { type = \"date\", default = \"last_month_end_business\" }\n";
    p.writer(DAY, "");
    // 31 May 2026 is a Sunday, 19 June a holiday.
    for (day, bal) in [("2026-05-28", "28"), ("2026-05-29", "29"), ("2026-06-18", "18"), ("2026-06-22", "22")] {
        fs::write(p.dir.path().join("cust.csv"), format!("cust_id,name,bal\nC1,Ann,{bal}\n")).unwrap();
        p.run("w", &[("biz_date", day)]).await.unwrap();
    }
    let read = |id: &str, date: &str| node(id, "source.file", &format!("dataset = \"risk.customer\"\n{date}"));
    let sql = "sql = \"SELECT a.bal AS today, b.bal AS last_day, c.bal AS month_end, d.bal AS before_it, $month_end AS day FROM a JOIN b ON b.cust_id = a.cust_id JOIN c ON c.cust_id = a.cust_id JOIN d ON d.cust_id = a.cust_id\"\n[inputs]\na = \"a\"\nb = \"b\"\nc = \"c\"\nd = \"d\"";
    let body = read("a", "") + &read("b", "date = \"previous\"") + &read("c", "date = \"${param.month_end}\"") + &read("d", "date = \"last_month_end_business - 1\"")
        + &node("q", "transform.sql", sql)
        + &node("o", "sink.file", "input = \"q\"\nuri = \"$ROOT/out_${param.month_end}_${sys.last_month_end_calendar}.csv\"");
    p.pipe("four", head, &body);
    p.run("four", &[("biz_date", "2026-06-22")]).await.unwrap();
    assert_eq!(p.read("out_20260529_20260531.csv"), "today,last_day,month_end,before_it,day\n22.00,18.00,29.00,28.00,2026-05-29\n");
    // Another day can still be given, also in words.
    let ir = p.compile("four").unwrap();
    let day = |given: &str| p.resolved(&ir, &[("biz_date", "2026-06-22"), ("month_end", given)]).params["month_end"].value.clone();
    assert_eq!([day("2026-04-30"), day("last_month_end_calendar - 1d")], ["2026-04-30", "2026-05-30"]);

    // The calendar is needed only by those who ask.
    let resolve = |id: &str| {
        let ir = p.compile(id).unwrap();
        ir::resolve_params(p.dir.path(), &ir.param_sets, &ir.params, "dev", &[("biz_date".to_string(), "2031-06-20".to_string())].into(), None)
    };
    assert!(resolve("w").is_ok());
    assert!(resolve("four").unwrap_err().to_string().contains("does not have 2031"));
    p.pipe("wrong", "[params]\nd = { type = \"date\", default = \"last_month_end\" }\n", &(source() + &node("o", "sink.file", "input = \"src\"\nuri = \"$ROOT/o.csv\"")));
    let e = p.compile("wrong").unwrap_err().to_string();
    assert!(e.contains("last_month_end_business") && e.contains("last_month_end_calendar"), "{e}");
}

#[tokio::test]
async fn a_prefix_has_its_own_folder_and_time_to_keep() {
    let p = Project::new("[dataset]\nkeep = \"7d\"\n");
    let clear = |text: &str| fs::write(p.dir.path().join("clearpipe.toml"), text).unwrap();
    p.writer(DAY, "").reader("r", DAY, "");
    p.pipe("t", DAY, &(source() + &node("out", "sink.file", "input = \"src\"\ndataset = \"tmp.step\"")));
    p.run("w", &[("biz_date", "2026-12-21")]).await.unwrap();

    // The older day stays where it was: that is said, and nothing reads past it silently.
    clear("[dataset]\nkeep = \"7d\"\n[dataset.risk]\ndir = \"archive\"\nkeep = \"forever\"\n");
    let e = p.error("r", &[("biz_date", "2026-12-21")]).await;
    assert!(e.contains("DATASET_DAY_MISSING") && e.contains("1 days are still in") && e.contains("archive"), "{e}");
    assert!(ask(&p, "SELECT * FROM risk.customer", 9).await.unwrap_err().to_string().contains("are still in"));
    let s = p.run("w", &[]).await.unwrap();
    assert!(s.warnings.iter().any(|w| w.contains("move them to")), "{:?}", s.warnings);
    assert!(p.dir.path().join("archive/dev/risk/customer/20261222.parquet").exists());
    assert!(ask(&p, "SELECT * FROM risk.customer", 9).await.unwrap().notes.iter().any(|n| n.contains("are still in")));

    // From one folder of its own to the next, which clearpipe.toml no longer names.
    fs::rename(p.dir.path().join("datasets/dev/risk/customer/20261221.parquet"), p.dir.path().join("archive/dev/risk/customer/20261221.parquet")).unwrap();
    assert!(p.run("w", &[]).await.unwrap().warnings.is_empty());
    clear("[dataset]\nkeep = \"7d\"\n[dataset.risk]\ndir = \"archive2\"\nkeep = \"forever\"\n");
    let e = p.error("r", &[]).await;
    assert!(e.contains("2 days are still in") && e.contains("archive2"), "{e}");
    fs::rename(p.dir.path().join("archive"), p.dir.path().join("archive2")).unwrap();
    p.run("r", &[]).await.unwrap();

    for id in ["w", "t"] {
        for day in ["2026-01-02", "2026-12-22"] {
            p.run(id, &[("biz_date", day)]).await.unwrap();
        }
    }
    let days = |f: &str| engine::dataset_days(&p.dir.path().join(f)).unwrap().into_iter().map(|d| d.day).collect::<Vec<_>>();
    assert_eq!(days("archive2/dev/risk/customer"), ["20260102", "20261221", "20261222"]);
    assert_eq!(days("datasets/dev/tmp/step"), ["20261222"]);
    let defaults = ir::ProjectDefaults::load_from_dir(p.dir.path()).unwrap();
    let all = engine::query::list_datasets(&engine::query::Datasets { root: p.dir.path(), defaults: &defaults, env: "dev", personal: Default::default() }).unwrap();
    assert_eq!(all.iter().map(|d| (d.name.as_str(), d.days.len(), d.left_behind.len())).collect::<Vec<_>>(), [("risk.customer", 3, 0), ("tmp.step", 1, 0)]);
    let a = ask(&p, "SELECT count(*) FROM risk.customer a JOIN tmp.step b ON a.cust_id = b.cust_id AND a._biz_date = b._biz_date", 9).await.unwrap();
    assert_eq!(cells(&a), "2");

    // A folder that needs a parameter matters only to those who use it.
    clear("[dataset.risk]\ndir = \"${env.archive}/x\"\n");
    p.run("t", &[]).await.unwrap();
    assert!(p.run("w", &[]).await.is_err());
    for (text, wanted) in [("[dataset.Risk]\ndir = \"a\"\n", "lower-case"), ("[dataset.risk]\ndirr = \"a\"\n", "[dataset.risk] has no setting 'dirr'"), ("[dataset.risk]\nkeep = 7\n", "forever")] {
        clear(text);
        assert!(ir::ProjectDefaults::load_from_dir(p.dir.path()).unwrap_err().to_string().contains(wanted), "{text}");
    }
}

async fn ask(p: &Project, sql: &str, rows: usize) -> anyhow::Result<engine::query::Answer> {
    let defaults = ir::ProjectDefaults::load_from_dir(p.dir.path())?;
    let from = engine::query::Datasets { root: p.dir.path(), defaults: &defaults, env: "dev", personal: Default::default() };
    engine::query::query_rows(&from, sql, engine::query::Limits { rows, memory_mb: 256 }).await
}

fn cells(a: &engine::query::Answer) -> String {
    let line = |r: &Vec<Option<String>>| r.iter().map(|c| c.clone().unwrap_or("NULL".into())).collect::<Vec<_>>().join(",");
    a.rows.iter().map(line).collect::<Vec<_>>().join("\n")
}

#[tokio::test]
async fn a_query_shows_the_shape_of_personal_data_and_does_not_let_it_be_guessed() {
    use engine::Personal::{Plain, Shape};
    let p = Project::new("");
    p.writer(DAY, "");
    p.run("w", &[("biz_date", "2026-12-22")]).await.unwrap();
    let defaults = ir::ProjectDefaults::load_from_dir(p.dir.path()).unwrap();
    let ask = |sql: &str, personal| {
        let (sql, from) = (sql.to_string(), engine::query::Datasets { root: p.dir.path(), defaults: &defaults, env: "dev", personal });
        async move { engine::query::query_rows(&from, &sql, engine::query::Limits { rows: 9, memory_mb: 256 }).await }
    };
    let plain = ask("SELECT name FROM risk.customer ORDER BY name", Plain).await.unwrap();
    let names: Vec<String> = plain.rows.iter().map(|r| r[0].clone().unwrap()).collect();
    assert!(names.iter().any(|n| n.starts_with("Ann")) && plain.notes.is_empty(), "{names:?}");

    // Another name, a calculation and a condition work on what is covered.
    let a = ask("SELECT upper(name) AS x, name || cust_id AS y, split_part(name, '~', 1) AS z FROM risk.customer ORDER BY bal", Shape).await.unwrap();
    let text = cells(&a);
    assert!(!text.to_uppercase().contains("ANN") && text.contains("A**") && a.notes.iter().any(|n| n.contains("covered in cust_id, name")), "{text} {:?}", a.notes);
    for name in &names {
        for guess in [format!("name = '{name}'"), format!("name = tokenize_pii('{name}')"), format!("name LIKE '{name}%'"), format!("split_part(name, '~', 2) = substr(tokenize_pii('{name}'), 5)")] {
            assert_eq!(cells(&ask(&format!("SELECT count(*) FROM risk.customer WHERE {guess}"), Shape).await.unwrap()), "0", "{guess}");
        }
        assert!(ask(&format!("SELECT covered('{name}')"), Shape).await.is_err());
    }
    // Joins and counts are right all the same.
    let n = cells(&ask("SELECT count(DISTINCT a.name) FROM risk.customer a JOIN risk.customer b ON a.cust_id = b.cust_id", Shape).await.unwrap());
    assert_eq!(n, cells(&ask("SELECT count(DISTINCT name) FROM risk.customer", Plain).await.unwrap()));
    for sql in ["EXPLAIN VERBOSE SELECT name FROM risk.customer", "EXPLAIN ANALYZE SELECT name FROM risk.customer"] {
        assert!(ask(sql, Shape).await.unwrap_err().to_string().contains("EXPLAIN"));
    }
}

#[tokio::test]
async fn sql_reads_datasets_by_name_without_personal_data() {
    let p = Project::new("");
    p.writer(DAY, "part = \"${param.region}\"");
    for (day, region) in [("2026-12-21", "HK"), ("2026-12-22", "HK"), ("2026-12-22", "KLN")] {
        p.run("w", &[("biz_date", day), ("region", region)]).await.unwrap();
    }
    let a = ask(&p, "SELECT _biz_date, _part, count(*) AS n, sum(bal) AS total FROM risk.customer GROUP BY 1, 2 ORDER BY 1, 2", 100).await.unwrap();
    assert_eq!(cells(&a), "2026-12-21,HK,2,13.50\n2026-12-22,HK,2,13.50\n2026-12-22,KLN,2,13.50");

    // Tokens replace the values before the query sees them, so no expression can show them.
    let sql = "SELECT upper(name) || '-' || cust_id AS x, bal FROM risk.customer WHERE _biz_date = '2026-12-22' AND _part = 'HK' ORDER BY bal";
    let a = ask(&p, sql, 100).await.unwrap();
    let text = cells(&a);
    assert!(a.rows.len() == 2 && text.contains("TOK_") && !text.to_uppercase().contains("ANN") && !text.contains("C1"), "{text}");
    assert!(a.notes.iter().any(|n| n.contains("cust_id, name")) && !a.notes.iter().any(|n| n.contains("days were read")), "{:?}", a.notes);
    let a = ask(&p, "SELECT count(*) FROM risk.customer a JOIN risk.customer b ON a.cust_id = b.cust_id WHERE a._part = 'KLN' AND b._biz_date = date '2026-12-21'", 9).await.unwrap();
    assert_eq!(cells(&a), "2");
    let a = ask(&p, "SELECT bal FROM risk.customer WHERE cust_id = 'C1'", 9).await.unwrap();
    assert!(a.rows.is_empty());
    let a = ask(&p, "SELECT * FROM risk.customer WHERE _biz_date = '2020-01-01'", 9).await.unwrap();
    assert!(a.rows.is_empty() && a.columns.len() == 5, "{:?}", a.columns);
    let a = ask(&p, "SELECT bal FROM risk.customer", 3).await.unwrap();
    assert!(a.rows.len() == 3 && a.more);
    assert!(a.notes.iter().any(|n| n.contains("all 2 days were read")), "{:?}", a.notes);
}

#[tokio::test]
async fn sql_opens_only_the_days_it_asks_for_and_takes_added_columns() {
    let p = Project::new("");
    p.writer(DAY, "");
    p.run("w", &[("biz_date", "2026-12-21")]).await.unwrap();
    fs::write(p.dir.path().join("datasets/dev/risk/customer/20261220.parquet"), "not a Parquet file").unwrap();
    let more = "~~~~toml node\nid = \"sq\"\ntype = \"transform.sql\"\nsql = \"SELECT *, 7 AS extra FROM main\"\n[inputs]\nmain = \"src\"\n~~~~\n\n";
    p.pipe("w", DAY, &(source() + more + &node("out", "sink.file", "input = \"sq\"\ndataset = \"risk.customer\"")));
    p.run("w", &[]).await.unwrap();
    let a = ask(&p, "SELECT _biz_date, max(extra) FROM risk.customer WHERE _biz_date BETWEEN '2026-12-21' AND '2026-12-22' GROUP BY 1 ORDER BY 1", 9).await.unwrap();
    assert_eq!(cells(&a), "2026-12-21,NULL\n2026-12-22,7");
    let a = ask(&p, "SELECT count(*) FROM risk.customer WHERE _biz_date = (SELECT max(d) FROM (VALUES (date '2026-12-22')) t(d))", 9).await;
    assert!(a.is_err(), "the broken day is read, because the date is only known later");
}

#[tokio::test]
async fn sql_changes_nothing_and_says_what_is_wrong() {
    let p = Project::new("");
    p.writer(DAY, "");
    p.run("w", &[]).await.unwrap();
    for (sql, wanted) in [
        ("SELECT * FROM risk.custmer", "dataset 'risk.custmer' has no data in environment 'dev'; those with data: risk.customer"),
        ("SELECT * FROM customer", "a dataset is written as prefix.name"),
        ("SELECT * FROM \"..\".\"..\"", "has no data"),
        ("SELECT * FROM '/etc/hosts'", "there is no table"),
        ("CREATE TABLE x AS SELECT 1", "only a SELECT is allowed"),
        ("INSERT INTO risk.customer SELECT * FROM risk.customer", "only a SELECT is allowed"),
        ("COPY (SELECT 1) TO 'x.csv'", "only a SELECT is allowed"),
        ("DROP TABLE risk.customer", "only a SELECT is allowed"),
        ("CREATE EXTERNAL TABLE x STORED AS CSV LOCATION '/etc/hosts'", "only a SELECT is allowed"),
        ("SELECT nope FROM risk.customer", "nope"),
    ] {
        let e = format!("{:#}", ask(&p, sql, 9).await.map(|a| cells(&a)).expect_err(sql));
        assert!(e.contains(wanted), "{sql}: {e}");
    }
}

/// A pipeline that loads the orders after the last time that it saw, and keeps the new last time.
fn increment(p: &Project, first: &str, more: &str) {
    let head = format!("[params]\nbiz_date = {{ type = \"date\", default = \"2026-12-22\" }}\nregion = {{ type = \"string\", default = \"HK\" }}\nlast_ts = {{ type = \"timestamp\", from = \"state.orders.last_ts\"{first} }}\n");
    let sql = |id: &str, q: &str| format!("~~~~toml node\nid = \"{id}\"\ntype = \"transform.sql\"\nsql = \"{q}\"\n[inputs]\no = \"o\"\n~~~~\n\n");
    let body = node("o", "source.file", "uri = \"$ROOT/orders.csv\"\n[schema]\nid = \"int\"\nts = \"timestamp\"")
        + &sql("new", "SELECT id FROM o WHERE ts > $last_ts AND ts < CAST($biz_date AS TIMESTAMP) + INTERVAL '1 day' ORDER BY id")
        + &sql("last", "SELECT COALESCE(max(ts), $last_ts) AS last_ts, count(*) AS n FROM o WHERE ts > $last_ts AND ts < CAST($biz_date AS TIMESTAMP) + INTERVAL '1 day'")
        + &node("out", "sink.file", "input = \"new\"\nuri = \"$ROOT/new_${param.region}_${param.biz_date}.csv\"")
        + &node("keep", "sink.file", &format!("input = \"last\"\ndataset = \"state.orders\"{more}"));
    p.pipe("inc", &head, &body);
}

const FIRST: &str = ", default = \"2020-01-01 00:00:00\"";

#[tokio::test]
async fn a_parameter_takes_what_an_earlier_day_left() {
    let p = Project::new("");
    fs::write(p.dir.path().join("orders.csv"), "id,ts\n1,2026-12-21 09:00:00\n2,2026-12-22 10:00:00.123456\n3,2026-12-24 11:00:00\n").unwrap();
    increment(&p, FIRST, "");
    let day = |d: &'static str| [("biz_date", d)];
    let read = |d: &str| p.read(&format!("new_HK_{d}.csv")).replace("id\n", "").replace('\n', " ");
    for (d, new) in [("2026-12-21", "1 "), ("2026-12-22", "2 "), ("2026-12-23", ""), ("2026-12-24", "3 ")] {
        p.run("inc", &day(d)).await.unwrap();
        assert_eq!(read(&d.replace('-', "")), new, "{d}");
    }
    // An old day again: neither its own value nor that of a newer day.
    let (before, kept) = (read("20261222"), p.dir.path().join("datasets/dev/state/orders/20261222.parquet"));
    p.run("inc", &day("2026-12-22")).await.unwrap();
    assert_eq!(read("20261222"), before);
    // The day before is not there, so the newest one before it counts, to the microsecond.
    p.run("inc", &day("2026-12-28")).await.unwrap();
    let ir = p.compile("inc").unwrap();
    let value = |d: &'static str| engine::with_remembered(&ir, p.resolved(&ir, &day(d))).unwrap().params["last_ts"].clone();
    assert_eq!(value("2026-12-23").value, "2026-12-22 10:00:00.123456");
    assert_eq!(value("2026-12-23").source.to_string(), "dataset:state.orders 20261222");
    assert_eq!(value("2027-01-31").source.to_string(), "dataset:state.orders 20261228");
    // Before the first day it is a first run.
    assert_eq!(value("2026-12-21").source.to_string(), "default");
    // What somebody gives comes first.
    p.run("inc", &[("biz_date", "2026-12-24"), ("last_ts", "2026-12-21 00:00:00")]).await.unwrap();
    assert_eq!(read("20261224"), "1 2 3 ");
    // A run that fails leaves nothing for the next.
    fs::remove_file(&kept).unwrap();
    fs::write(p.dir.path().join("orders.csv"), "id,ts\nx,2026-12-22 10:00:00\n").unwrap();
    p.run("inc", &day("2026-12-22")).await.unwrap_err();
    assert!(!kept.exists());
    // Nobody can start a run with the value left out.
    let e = engine::run_pipeline_with_config(&ir, &p.resolved(&ir, &[]), &engine::EngineConfig::default()).await.unwrap_err();
    assert!(e.to_string().contains("was not read"), "{e:#}");
}

#[tokio::test]
async fn each_part_has_its_own_earlier_value() {
    let p = Project::new("");
    fs::write(p.dir.path().join("orders.csv"), "id,ts\n1,2026-12-21 09:00:00\n2,2026-12-22 10:00:00\n").unwrap();
    increment(&p, &format!("{FIRST}, part = \"${{param.region}}\""), "\npart = \"${param.region}\"");
    p.run("inc", &[("biz_date", "2026-12-21")]).await.unwrap();
    p.run("inc", &[]).await.unwrap();
    p.run("inc", &[("region", "JP")]).await.unwrap();
    assert_eq!((p.read("new_HK_20261222.csv"), p.read("new_JP_20261222.csv")), ("id\n2\n".into(), "id\n1\n2\n".into()));
    increment(&p, FIRST, "\npart = \"${param.region}\"");
    let e = format!("{:#}", p.compile("inc").unwrap_err());
    assert!(e.contains("name the part here too"), "{e}");
}

#[tokio::test]
async fn an_earlier_value_that_cannot_be_right_stops_the_run() {
    let p = Project::new("[dataset]\nkeep = \"30d\"\n");
    fs::write(p.dir.path().join("orders.csv"), "id,ts\n1,2026-12-21 09:00:00\n").unwrap();
    increment(&p, "", "");
    let e = |values: &'static [(&'static str, &'static str)]| {
        let p = &p;
        async move {
            let ir = p.compile("inc").unwrap();
            format!("{:#}", engine::with_remembered(&ir, p.resolved(&ir, values)).unwrap_err())
        }
    };
    // The first run has no value, and only a person can say which one is right.
    assert!(e(&[]).await.contains("For the first run"));
    let ir = p.compile("inc").unwrap();
    let r = engine::with_remembered(&ir, p.resolved(&ir, &[("last_ts", "2020-01-01 00:00:00")])).unwrap();
    engine::run_pipeline_with_config(&ir, &r, &engine::EngineConfig::default()).await.unwrap();
    // Older days may have been deleted, so this need not be a first run.
    increment(&p, FIRST, "");
    assert!(e(&[("biz_date", "2026-12-01")]).await.contains("because of 'keep'"));

    // Not one row, or no value in it.
    let folder = p.dir.path().join("datasets/dev/state/orders");
    let ts = |v: Vec<Option<i64>>| -> ArrayRef { Arc::new(TimestampMicrosecondArray::from(v)) };
    for (rows, wanted) in [(vec![], "no row"), (vec![Some(1), Some(2)], "more than one row"), (vec![None], "is NULL")] {
        parquet(&folder.join("20261222.parquet"), true, vec![("last_ts", ts(rows))]);
        let e = e(&[("biz_date", "2026-12-23")]).await;
        assert!(e.contains(wanted) && e.contains("last_ts"), "{e}");
    }
    fs::write(folder.join("latest.parquet"), "").unwrap();
    assert!(e(&[("biz_date", "2026-12-23")]).await.contains("without a date"));
}

#[test]
fn what_a_parameter_names_must_exist() {
    let p = Project::new("");
    let wrong = |head: &str, wanted: &str| {
        p.pipe("r", head, &(source() + &node("o", "sink.file", "input = \"src\"\nuri = \"$ROOT/x.csv\"")));
        let e = format!("{:#}", p.compile("r").unwrap_err());
        assert!(e.contains(wanted), "{wanted}: {e}");
    };
    let with = |x: &str| format!("{DAY}x = {{ type = \"string\", {x} }}\n");
    wrong("[params]\nx = { type = \"string\", from = \"risk.customer.name\" }\n", "needs the parameter biz_date");
    wrong(&with("from = \"customer.name\""), "must be a dataset and one of its columns");
    wrong(&with("part = \"HK\""), "goes with 'from'");
    wrong(&with("from = \"risk.customer.bal\""), "no pipeline in pipelines/ writes");
    p.writer(DAY, "");
    wrong(&with("from = \"risk.customer.nothing\""), "it has: bal, cust_id, name");
    wrong(&with("from = \"risk.customer.name\""), "personal data");
    wrong(&with("from = \"risk.customer.bal\", part = \"HK\""), "without 'part'");
    p.pipe("r", &with("from = \"risk.customer.bal\""), &(source() + &node("o", "sink.file", "input = \"src\"\nuri = \"$ROOT/x.csv\"")));
    p.compile("r").unwrap();
    let used = ir::dataset_nodes(&ir::ProjectDefaults::load_from_dir(p.dir.path()).unwrap());
    assert_eq!(used["risk.customer"].readers[0].node, "params.x");
    p.writer("", "");
    wrong(&with("from = \"risk.customer.bal\""), "without a date");
}
