//! End-to-end regressions: each test writes a small pipeline and runs it through the real engine.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::Path;

mod common;
use devx::verify_parity;
use engine::{peek_pipeline_stage, run_pipeline_with_config, EngineConfig, RunSummary};
use ir::{compile_pipeline, resolve_params, PipelineIR, ProjectDefaults, ResolvedParams};
use pipemd::parse_pipe_md;

const HEAD: &str = "~~~~toml pipeline\nid = \"t\"\nversion = \"1\"\n[params]\nbiz_date = { type = \"date\", default = \"2026-12-23\" }\n~~~~\n\n";

fn build(body: &str, dir: &Path, params: &[(&str, &str)]) -> anyhow::Result<(PipelineIR, ResolvedParams)> {
    let md = format!("{HEAD}{}", body.replace("@DIR@", &dir.to_str().unwrap().replace('\\', "/")));
    let ir = compile_pipeline(&parse_pipe_md(&md)?, &ProjectDefaults::default())?;
    let rt: HashMap<String, String> = params.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
    let resolved = resolve_params(dir, &ir.param_sets, &ir.params, "dev", &rt, None)?;
    Ok((ir, resolved))
}

async fn run(body: &str, dir: &Path, params: &[(&str, &str)]) -> anyhow::Result<RunSummary> {
    let (ir, resolved) = build(body, dir, params)?;
    run_pipeline_with_config(&ir, &resolved, &EngineConfig::default()).await
}

fn node(toml: &str) -> String {
    format!("~~~~toml node\n{toml}\n~~~~\n\n")
}

fn contract(id: &str, assertion: &str) -> String {
    format!("~~~~toml test\nid = \"{id}\"\ntype = \"contract\"\nassert = \"{assertion}\"\non_fail = \"fail_job\"\n~~~~\n\n")
}

fn csv_source(id: &str, file: &str, schema: &str) -> String {
    node(&format!("id = \"{id}\"\ntype = \"source.file\"\nformat = \"csv\"\nuri = \"@DIR@/{file}\"\n[schema]\n{schema}"))
}

fn csv_sink(id: &str, input: &str) -> String {
    node(&format!("id = \"{id}\"\ntype = \"sink.file\"\nformat = \"csv\"\ninput = \"{input}\"\nuri = \"@DIR@/{id}.csv\"\ncommit_protocol = \"two_phase_staging\""))
}

fn read(dir: &Path, f: &str) -> String {
    fs::read_to_string(dir.join(f)).unwrap_or_default()
}

async fn parity(l: &str, c: &str, keys: &[&str]) -> anyhow::Result<devx::ParityReport> {
    let d = tempfile::tempdir()?;
    fs::write(d.path().join("l.csv"), l)?;
    fs::write(d.path().join("c.csv"), c)?;
    let keys: Vec<String> = keys.iter().map(|s| s.to_string()).collect();
    verify_parity(&d.path().join("l.csv"), &d.path().join("c.csv"), &keys, "0.00", &HashSet::new()).await
}

#[tokio::test]
async fn parity_fails_on_duplicate_keys_with_different_row_counts() {
    let r = parity("id,amt\n1,10\n1,20\n2,5\n", "id,amt\n1,20\n2,5\n", &["id"]).await.unwrap();
    assert!(!r.passed);
}

#[tokio::test]
async fn parity_fails_when_a_column_is_missing() {
    let r = parity("id,amt,fee\n1,10,3\n", "id,amt\n1,10\n", &["id"]).await.unwrap();
    assert!(!r.passed);
}

#[tokio::test]
async fn parity_sees_sub_second_differences() {
    let r = parity("id,ts\n1,2026-12-23T10:00:00.100\n", "id,ts\n1,2026-12-23T10:00:00.900\n", &["id"]).await.unwrap();
    assert!(!r.passed);
}

#[tokio::test]
async fn contract_with_unknown_stage_does_not_pass() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id\n1\n").unwrap();
    let body = csv_source("src", "a.csv", "id = \"int\"") + &csv_sink("snk", "src")
        + &contract("c", "srcc.RAW_COUNT() == snkk.COUNT()");
    assert!(run(&body, d.path(), &[]).await.is_err());
}

#[tokio::test]
async fn contract_uses_the_columns_it_names() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id,ccy,amt\n1,HKD,10.00\n2,HKD,20.00\n").unwrap();
    let body = csv_source("src", "a.csv", "id = \"int\"\nccy = \"string\"\namt = \"decimal(18, 2)\"")
        + &node("id = \"f\"\ntype = \"transform.sql\"\nsql = \"SELECT * FROM main WHERE id = 1\"\n[inputs]\nmain = \"src\"")
        + &csv_sink("snk", "f")
        + &contract("c", "src.PARSED.GROUP_BY(ccy).SUM(amt) == snk.GROUP_BY(ccy).SUM(amt)");
    assert!(run(&body, d.path(), &[]).await.is_err(), "20.00 went missing");
}

#[tokio::test]
async fn plain_csv_source_is_counted_by_contracts() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id\n1\n2\n").unwrap();
    let body = csv_source("src", "a.csv", "id = \"int\"") + &csv_sink("snk", "src")
        + &contract("c", "src.RAW_COUNT() == snk.COUNT()");
    run(&body, d.path(), &[]).await.unwrap();
}

#[tokio::test]
async fn csv_schema_applies_without_on_parse_error() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "acct,amt\n00123,0.10\n").unwrap();
    let body = csv_source("src", "a.csv", "acct = \"string\"\namt = \"decimal(18, 2)\"") + &csv_sink("snk", "src");
    run(&body, d.path(), &[]).await.unwrap();
    assert!(read(d.path(), "snk.csv").contains("00123,0.10"), "{}", read(d.path(), "snk.csv"));
}

#[tokio::test]
async fn bad_row_without_reject_route_fails_the_job() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id,amt\n1,10.00\n2,abc\n").unwrap();
    let body = csv_source("src", "a.csv", "id = \"int\"\namt = \"decimal(18, 2)\"") + &csv_sink("snk", "src");
    assert!(run(&body, d.path(), &[]).await.is_err());
}

#[tokio::test]
async fn decimal_over_declared_precision_is_rejected() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id,amt\n1,123456.00\n").unwrap();
    let body = csv_source("src", "a.csv", "id = \"int\"\namt = \"decimal(5, 2)\"") + &csv_sink("snk", "src");
    assert!(run(&body, d.path(), &[]).await.is_err());
}

#[tokio::test]
async fn preflight_min_rows_is_enforced() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id\n1\n").unwrap();
    let body = node("id = \"src\"\ntype = \"source.file\"\nformat = \"csv\"\nuri = \"@DIR@/a.csv\"\npreflight = { min_rows = 100 }\n[schema]\nid = \"int\"")
        + &csv_sink("snk", "src");
    assert!(run(&body, d.path(), &[]).await.is_err());
}

#[tokio::test]
async fn row_drop_breaker_works_for_plain_sources() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id\n1\n2\n3\n4\n").unwrap();
    let body = csv_source("src", "a.csv", "id = \"int\"")
        + &node("id = \"f\"\ntype = \"transform.sql\"\nsql = \"SELECT * FROM main WHERE id = 1\"\n[inputs]\nmain = \"src\"")
        + &node("id = \"snk\"\ntype = \"sink.file\"\nformat = \"csv\"\ninput = \"f\"\nuri = \"@DIR@/snk.csv\"\ncommit_protocol = \"two_phase_staging\"\ncircuit_breaker = { max_row_drop_pct = \"0.30\" }");
    assert!(run(&body, d.path(), &[]).await.is_err());
}

const FX_REF: &str = "ccy = \"string\"\nf = \"date\"\nt = \"date?\"\nrate = \"decimal(18, 4)\"";

fn lookup(extra: &str) -> String {
    let (node_extra, range_extra) = if extra.starts_with("on_overlap") { ("", extra) } else { (extra, "") };
    csv_source("src", "a.csv", "id = \"int\"\nccy = \"string\"\nd = \"date\"")
        + &csv_source("fx", "fx.csv", FX_REF)
        + &node(&format!("id = \"lk\"\ntype = \"transform.lookup\"\nmain = \"src\"\nref = \"fx\"\nkeys = [\"ccy\"]\nselect = [\"rate\"]\n{node_extra}\n[range]\nvalue = \"d\"\nfrom = \"f\"\nto = \"t\"\n{range_extra}"))
        + &csv_sink("snk", "lk")
}

#[tokio::test]
async fn range_lookup_treats_null_end_as_open() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id,ccy,d\n1,USD,2026-12-23\n").unwrap();
    fs::write(d.path().join("fx.csv"), "ccy,f,t,rate\nUSD,2026-01-01,,7.8000\n").unwrap();
    run(&lookup(""), d.path(), &[]).await.unwrap();
    assert!(read(d.path(), "snk.csv").contains("7.8"), "{}", read(d.path(), "snk.csv"));
}

#[tokio::test]
async fn range_lookup_take_latest_keeps_uncovered_part() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id,ccy,d\n1,USD,2026-01-05\n2,USD,2026-02-05\n").unwrap();
    fs::write(d.path().join("fx.csv"), "ccy,f,t,rate\nUSD,2026-01-01,2026-12-31,7.1000\nUSD,2026-02-01,2026-03-01,7.2000\n").unwrap();
    run(&lookup("on_overlap = \"take_latest\""), d.path(), &[]).await.unwrap();
    let out = read(d.path(), "snk.csv");
    assert!(out.contains("7.1") && out.contains("7.2"), "{out}");
}

#[tokio::test]
async fn zero_rows_flow_through_every_operator() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id,ccy,d\n1,USD,2026-12-23\n").unwrap();
    fs::write(d.path().join("fx.csv"), "ccy,f,t,rate\nUSD,2026-01-01,2026-12-31,7.8000\n").unwrap();
    let body = csv_source("src", "a.csv", "id = \"int\"\nccy = \"string\"\nd = \"date\"")
        + &csv_source("fx", "fx.csv", FX_REF)
        + &node("id = \"f\"\ntype = \"transform.sql\"\nsql = \"SELECT * FROM main WHERE id = 99\"\n[inputs]\nmain = \"src\"")
        + &node("id = \"dd\"\ntype = \"transform.dedup\"\ninput = \"f\"\nkeys = [\"id\"]")
        + &node("id = \"lk\"\ntype = \"transform.lookup\"\nmain = \"dd\"\nref = \"fx\"\nkeys = [\"ccy\"]\nselect = [\"rate\"]\n[range]\nvalue = \"d\"\nfrom = \"f\"\nto = \"t\"")
        + &csv_sink("snk", "lk");
    run(&body, d.path(), &[]).await.unwrap();
}

const SCD: &str = "id = \"dim\"\ntype = \"transform.scd2\"\ninput = \"src\"\ntarget_uri = \"@DIR@/dim\"\nbusiness_keys = [\"id\"]\ntracked_cols = [\"tier\"]";

fn scd(extra: &str) -> String {
    csv_source("src", "a.csv", "id = \"int\"\ntier = \"string\"") + &node(SCD) + &csv_sink("snk", "dim") + extra
}

async fn parquet_rows(dir: &Path, glob: &str) -> usize {
    use datafusion::prelude::*;
    let mut n = 0;
    for e in fs::read_dir(dir.join("dim")).unwrap() {
        let p = e.unwrap().path();
        if p.file_name().unwrap().to_str().unwrap().starts_with(glob) {
            n += SessionContext::new().read_parquet(p.to_str().unwrap(), ParquetReadOptions::default()).await.unwrap().count().await.unwrap();
        }
    }
    n
}

#[tokio::test]
async fn scd2_second_day_keeps_one_active_and_one_history_row() {
    let d = tempfile::tempdir().unwrap();
    for (day, tier) in [("2026-12-21", "A"), ("2026-12-22", "B")] {
        fs::write(d.path().join("a.csv"), format!("id,tier\n1,{tier}\n")).unwrap();
        run(&scd(""), d.path(), &[("biz_date", day)]).await.unwrap();
    }
    assert_eq!(parquet_rows(d.path(), "active").await, 1);
    assert_eq!(parquet_rows(d.path(), "history").await, 1);
}

/// Every version in a dimension: sk, id, tier, note, eff_from, eff_to, is_current.
async fn versions(dir: &Path) -> Vec<String> {
    use datafusion::prelude::*;
    let mut out = Vec::new();
    for e in fs::read_dir(dir.join("dim")).unwrap() {
        let p = e.unwrap().path();
        if p.extension().is_some_and(|x| x == "parquet") {
            let df = SessionContext::new().read_parquet(p.to_str().unwrap(), ParquetReadOptions::default()).await.unwrap();
            let df = df.select_columns(&["sk_id", "id", "tier", "note", "eff_from", "eff_to", "is_current"]).unwrap();
            for b in df.collect().await.unwrap() {
                out.extend((0..b.num_rows()).map(|r| {
                    b.columns().iter().map(|c| engine::convert::format_cell(c, r)).collect::<Vec<_>>().join("|")
                }));
            }
        }
    }
    out.sort();
    out
}

fn without_sk(v: &[String]) -> Vec<String> {
    let mut v: Vec<String> = v.iter().map(|r| r.split_once('|').unwrap().1.to_string()).collect();
    v.sort();
    v
}

async fn scd2_day(dir: &Path, extra: &str, day: &str, rows: &str, memory_mb: usize) -> anyhow::Result<RunSummary> {
    fs::write(dir.join("a.csv"), format!("id,tier,note\n{rows}")).unwrap();
    let body = csv_source("src", "a.csv", "id = \"int\"\ntier = \"string\"\nnote = \"string?\"")
        + &node(&format!("{SCD}\n{extra}"))
        + &csv_sink("snk", "dim")
        + &csv_sink("gone", "dim.expired");
    let (ir, r) = build(&body, dir, &[("biz_date", day)])?;
    engine::run_pipeline_with_config(&ir, &r, &EngineConfig { memory_limit_mb: memory_mb, ..Default::default() }).await
}

/// Late and corrected days, in any order, must give the dimension that running every day once, in
/// order and with the final inputs, gives.
#[tokio::test]
async fn scd2_reruns_equal_running_every_day_in_order() {
    // The first day and a middle day come late.
    check_reruns(12, 9, 512, 0, &[1, 2, 4, 5, 3, 0], &[5, 2, 0]).await;
}

/// Rows so wide that every step works on key partitions.
#[tokio::test]
async fn scd2_reruns_in_partitions_equal_running_every_day_in_order() {
    check_reruns(1, 1200, 64, 20_000, &[0, 2, 1], &[1]).await;
}

async fn check_reruns(cases: u64, keys: u64, memory_mb: usize, pad: usize, order: &[usize], corrected: &[usize]) {
    for case in 0..cases {
        let mut seed = case * 7919 + 17;
        let mut random = |n: u64| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (seed >> 33) % n
        };
        let mut input = || -> String {
            (0..keys)
                .filter_map(|k| (random(4) > 0).then(|| format!("{k},T{},n{}{}\n", random(3), random(50), "x".repeat(pad))))
                .collect()
        };
        let days: Vec<String> = (0..order.len()).map(|d| format!("2026-12-{}", d + 10)).collect();
        let mut inputs: Vec<String> = days.iter().map(|_| input()).collect();
        let whole = "rerun_input = \"whole_day\"";
        let d = tempfile::tempdir().unwrap();
        for &i in order {
            scd2_day(d.path(), whole, &days[i], &inputs[i], memory_mb).await.unwrap();
        }
        for &i in corrected {
            inputs[i] = input();
            scd2_day(d.path(), whole, &days[i], &inputs[i], memory_mb).await.unwrap();
        }
        let fresh = tempfile::tempdir().unwrap();
        let mut shown = Vec::new();
        let sorted = |dir: &Path, f: &str| {
            let text = read(dir, f);
            let mut l: Vec<String> = text.lines().map(|l| {
                let mut c: Vec<&str> = l.split(',').collect();
                // Without the surrogate key.
                c.remove(3);
                c.join(",")
            }).collect();
            l.sort();
            l
        };
        for (day, rows) in days.iter().zip(&inputs) {
            scd2_day(fresh.path(), "", day, rows, memory_mb).await.unwrap();
            shown.push((sorted(fresh.path(), "snk.csv"), sorted(fresh.path(), "gone.csv")));
        }
        let (a, b) = (versions(d.path()).await, versions(fresh.path()).await);
        assert!(without_sk(&a) == without_sk(&b), "case {case}, memory {memory_mb}");
        let keys: HashSet<&str> = a.iter().map(|v| v.split_once('|').unwrap().0).collect();
        assert_eq!(keys.len(), a.len(), "surrogate keys stay unique");
        // The same input once more changes nothing, and shows the dimension as it was that day.
        for (i, day) in days.iter().enumerate() {
            scd2_day(d.path(), "", day, &inputs[i], memory_mb).await.unwrap();
            assert!((sorted(d.path(), "snk.csv"), sorted(d.path(), "gone.csv")) == shown[i], "case {case}, {day}");
        }
        assert!(versions(d.path()).await == a);
    }
}

#[tokio::test]
async fn scd2_correction_keeps_the_surrogate_keys_of_other_versions() {
    let d = tempfile::tempdir().unwrap();
    let go = |day: &'static str, rows: &'static str| scd2_day(d.path(), "", day, rows, 512);
    go("2026-12-20", "1,A,\n2,A,\n").await.unwrap();
    go("2026-12-21", "1,B,\n2,A,\n").await.unwrap();
    go("2026-12-22", "1,C,\n2,B,\n3,A,\n").await.unwrap();
    // Key 1 was B on the 21st by mistake: that version goes, all others keep their number.
    let s = go("2026-12-21", "1,A,\n2,A,\n").await.unwrap();
    assert!(s.warnings.iter().any(|w| w.contains("1 later days (2026-12-22 to 2026-12-22)")), "{:?}", s.warnings);
    assert!(s.warnings.iter().any(|w| w.contains("1 versions no longer exist")), "{:?}", s.warnings);
    let rows = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    assert_eq!(versions(d.path()).await, rows(&[
        "1|1|A|NULL|2026-12-20|2026-12-22|false",
        "2|2|A|NULL|2026-12-20|2026-12-22|false",
        "4|1|C|NULL|2026-12-22|9999-12-31|true",
        "5|2|B|NULL|2026-12-22|9999-12-31|true",
        "6|3|A|NULL|2026-12-22|9999-12-31|true",
    ]));
    // A number that is free again is never given to another version.
    go("2026-12-22", "1,A,\n2,A,\n3,A,\n").await.unwrap();
    go("2026-12-23", "4,A,\n").await.unwrap();
    assert!(versions(d.path()).await.contains(&"7|4|A|NULL|2026-12-23|9999-12-31|true".to_string()));
}

/// Power is lost at any point while a correction is published. The same run again must end as if
/// nothing had happened, and not take the half-published input for one that was applied.
#[tokio::test]
async fn scd2_is_whole_again_after_a_publish_that_was_cut_off() {
    const DAYS: [(&str, &str); 2] = [("2026-12-20", "1,A,\n2,A,\n"), ("2026-12-21", "1,B,\n2,A,\n")];
    const FILES: [&str; 5] = [
        "_inputs/2026-12-20.parquet", "history_2026-12-20.parquet", "history_2026-12-21.parquet", "active.parquet", "",
    ];
    let correction = "1,C,\n2,B,\n";
    let start = || async {
        let d = tempfile::tempdir().unwrap();
        for (day, rows) in DAYS {
            scd2_day(d.path(), "", day, rows, 512).await.unwrap();
        }
        d
    };
    let good = start().await;
    scd2_day(good.path(), "", DAYS[0].0, correction, 512).await.unwrap();
    let want = versions(good.path()).await;
    // Every step is two renames: the old file goes away, the new one comes.
    for step in 0..FILES.len() * 2 - 1 {
        let d = start().await;
        let dim = d.path().join("dim");
        for (i, file) in FILES.iter().filter(|f| !f.is_empty()).enumerate() {
            let target = dim.join(file);
            let staged = target.parent().unwrap().join("_runs/cut_1").join(target.file_name().unwrap());
            fs::create_dir_all(staged.parent().unwrap()).unwrap();
            fs::copy(good.path().join("dim").join(file), &staged).unwrap();
            if step > i * 2 {
                fs::rename(&target, staged.with_extension("parquet.previous")).unwrap();
            }
            if step > i * 2 + 1 {
                fs::rename(&staged, &target).unwrap();
            }
        }
        let s = scd2_day(d.path(), "", DAYS[0].0, correction, 512).await.unwrap();
        assert_eq!(s.warnings.iter().any(|w| w.contains("was put back first")), step > 0, "{step}: {:?}", s.warnings);
        assert_eq!(versions(d.path()).await, want, "cut after {step} renames");
        assert!(!dim.join("_runs/cut_1").exists());
    }
}

/// Whoever cleans up after a run that was cut off has to know both folders of a dimension.
#[test]
fn the_unfinished_files_of_a_dimension_can_be_found() {
    let d = tempfile::tempdir().unwrap();
    let (ir, resolved) = build(&scd(""), d.path(), &[]).unwrap();
    let folders = engine::runner::unfinished_folders(&ir, &resolved);
    let run = format!("{}_1", resolved.sys["run_id"]);
    for dir in ["dim/_runs", "dim/_inputs/_runs"] {
        assert!(folders.contains(&d.path().join(dir).join(&run)), "{folders:?}");
    }
}

#[tokio::test]
async fn next_run_cleans_abandoned_staging_and_handles_previous() {
    if operators::owner::machine().is_none() {
        return;
    }
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id\n1\n2\n").unwrap();
    let body = csv_source("src", "a.csv", "id = \"int\"") + &csv_sink("snk", "src");

    let mk = |name: &str| {
        let p = d.path().join("_runs").join(name);
        fs::create_dir_all(&p).unwrap();
        p
    };
    let dead = mk("dead_1");
    drop(operators::owner::own(&dead).unwrap());
    fs::write(dead.join("snk.csv"), "dead").unwrap();

    let live = mk("live_1");
    let _held = operators::owner::own(&live).unwrap();
    fs::write(live.join("snk.csv"), "live").unwrap();

    let other = mk("other_1");
    fs::write(other.join(operators::owner::FILE), "other-machine").unwrap();
    fs::write(other.join("snk.csv"), "other").unwrap();

    let unowned = mk("unowned_1");
    fs::write(unowned.join("snk.csv"), "unowned").unwrap();

    let prev_same = mk("prev_same_1");
    drop(operators::owner::own(&prev_same).unwrap());
    fs::write(prev_same.join("snk.csv.previous"), "before").unwrap();

    let prev_other = mk("prev_other_1");
    drop(operators::owner::own(&prev_other).unwrap());
    fs::write(prev_other.join("snk.csv.previous"), "before").unwrap();
    fs::write(prev_other.join("other.csv.previous"), "other_before").unwrap();

    let dead_tmp = std::env::temp_dir().join(format!("clearpipe-spill-test-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dead_tmp);
    fs::create_dir_all(&dead_tmp).unwrap();
    drop(operators::owner::own(&dead_tmp).unwrap());

    let live_tmp = tempfile::Builder::new().prefix("clearpipe-spill-").tempdir().unwrap();
    let _live_tmp_owner = operators::owner::own(live_tmp.path()).unwrap();

    let foreign_tmp = tempfile::Builder::new().prefix("clearpipe-job-").tempdir().unwrap();
    drop(operators::owner::own(foreign_tmp.path()).unwrap());

    let s = run(&body, d.path(), &[]).await.unwrap();

    assert_eq!(read(d.path(), "snk.csv").trim(), "id\n1\n2");
    assert!(!dead.exists(), "abandoned folder without .previous must be deleted");
    assert!(live.exists(), "folder of a live owner must stay");
    assert!(other.exists(), "folder of another machine must stay");
    assert!(unowned.exists(), "folder without .owner must stay");
    assert!(!prev_same.exists(), ".previous folder for the same published target must be deleted");
    assert!(prev_other.exists(), ".previous folder with another target must stay");

    let want = format!(
        "an earlier run was cut off while publishing; the files from before are kept in '{}'",
        prev_other.display().to_string().replace('\\', "/")
    );
    assert!(s.warnings.iter().any(|w| w == &want), "missing warning {want:?} in {:?}", s.warnings);
    assert!(!s.warnings.iter().any(|w| w.contains("prev_same_1")), "{:?}", s.warnings);

    let mut left: Vec<String> = fs::read_dir(d.path().join("_runs"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    left.sort();
    assert_eq!(left, ["live_1", "other_1", "prev_other_1", "unowned_1"]);

    assert!(!dead_tmp.exists(), "abandoned temp folder must be deleted");
    assert!(live_tmp.path().exists(), "live temp folder must stay");
    assert!(foreign_tmp.path().exists(), "scheduler temp folder must not be touched");
    drop(_live_tmp_owner);
    let _ = fs::remove_dir_all(&dead_tmp);
}

#[cfg(unix)]
#[test]
fn killed_process_leaves_folder_abandoned() {
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::process::ExitStatusExt;
    use std::process::{Command, Stdio};

    const HOLD: &str = "CLEARPIPE_TEST_HOLD_FOLDER";
    if let Ok(path) = std::env::var(HOLD) {
        let _held = operators::owner::own(Path::new(&path)).expect("own folder");
        println!("OWNED");
        std::io::stdout().flush().unwrap();
        std::thread::sleep(std::time::Duration::from_secs(60));
        return;
    }
    if operators::owner::machine().is_none() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let exe = std::env::current_exe().unwrap();
    let mut child = Command::new(exe)
        .args(["--exact", "killed_process_leaves_folder_abandoned", "--nocapture"])
        .env(HOLD, dir.path())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let ready = lines.any(|l| l.is_ok_and(|l| l.trim() == "OWNED"));
    if !ready {
        let _ = child.kill();
        let _ = child.wait();
        panic!("child did not report owning the folder");
    }
    assert!(!operators::owner::abandoned(dir.path()), "folder must not be abandoned while child lives");
    // `Child::kill` sends SIGKILL on Unix.
    child.kill().unwrap();
    let status = child.wait().unwrap();
    assert_eq!(status.signal(), Some(9));
    assert!(operators::owner::abandoned(dir.path()), "folder must be abandoned after SIGKILL");
}

#[tokio::test]
async fn scd2_rerun_with_fewer_keys_is_never_silent() {
    let run_with = |extra: &'static str| async move {
        let d = tempfile::tempdir().unwrap();
        scd2_day(d.path(), extra, "2026-12-20", "1,A,\n2,A,\n", 512).await.unwrap();
        scd2_day(d.path(), extra, "2026-12-21", "1,B,\n2,B,\n", 512).await.unwrap();
        let before = versions(d.path()).await;
        let r = scd2_day(d.path(), extra, "2026-12-21", "1,C,\n", 512).await;
        (r, before, versions(d.path()).await, d)
    };
    let (r, before, after, _d) = run_with("").await;
    let e = err_text(r);
    assert!(e.contains("SCD2_RERUN_INCOMPLETE: 1 of the 2 keys") && e.contains("corrections"), "{e}");
    assert_eq!(before, after);

    let (r, _, after, d) = run_with("rerun_input = \"corrections\"").await;
    assert!(r.unwrap().warnings.iter().any(|w| w.contains("their earlier rows are kept")));
    assert!(after.iter().any(|v| v.contains("|1|C|")) && after.iter().any(|v| v.contains("|2|B|")), "{after:?}");
    // What was saved is the whole day, so a later correction of an earlier day still sees key 2.
    scd2_day(d.path(), "", "2026-12-20", "1,A,\n2,Z,\n", 512).await.unwrap();
    assert!(versions(d.path()).await.iter().any(|v| v.contains("|2|B|")));

    let (r, _, after, _d) = run_with("rerun_input = \"whole_day\"").await;
    assert!(r.unwrap().warnings.iter().any(|w| w.contains("not changed on that day")));
    assert!(after.iter().any(|v| v.contains("|2|A|NULL|2026-12-20|9999-12-31|true")), "{after:?}");
}

/// A corrected file is normally the whole day; one wrong row less must not stop it.
#[tokio::test]
async fn scd2_rerun_may_lack_a_few_keys() {
    let d = tempfile::tempdir().unwrap();
    let rows = |from: usize, tier: &str| (from..20).map(|k| format!("{k},{tier},\n")).collect::<String>();
    scd2_day(d.path(), "", "2026-12-20", &rows(0, "A"), 512).await.unwrap();
    let s = scd2_day(d.path(), "", "2026-12-20", &rows(2, "B"), 512).await.unwrap();
    assert!(s.warnings.iter().any(|w| w.contains("2 of the 20 keys")), "{:?}", s.warnings);
    assert_eq!(versions(d.path()).await.len(), 18);
    let e = err_text(scd2_day(d.path(), "", "2026-12-20", &rows(4, "B"), 512).await);
    assert!(e.contains("SCD2_RERUN_INCOMPLETE: 2 of the 18 keys"), "{e}");
}

#[tokio::test]
async fn scd2_rerun_stops_when_a_day_cannot_be_restored() {
    let d = tempfile::tempdir().unwrap();
    for (day, rows) in [("2026-12-20", "1,A,\n"), ("2026-12-21", "1,B,\n"), ("2026-12-22", "1,C,\n")] {
        scd2_day(d.path(), "", day, rows, 512).await.unwrap();
    }
    let before = versions(d.path()).await;
    let input = d.path().join("dim/_inputs/2026-12-21.parquet");
    fs::rename(&input, d.path().join("aside")).unwrap();
    assert!(err_text(scd2_day(d.path(), "", "2026-12-20", "1,X,\n", 512).await).contains("SCD2_INPUT_NOT_SAVED"));
    fs::rename(d.path().join("aside"), &input).unwrap();
    let history = d.path().join("dim/history_2026-12-22.parquet");
    fs::rename(&history, d.path().join("aside")).unwrap();
    assert!(err_text(scd2_day(d.path(), "", "2026-12-20", "1,X,\n", 512).await).contains("SCD2_HISTORY_MISSING"));
    fs::rename(d.path().join("aside"), &history).unwrap();
    assert_eq!(versions(d.path()).await, before);
}

/// Two runs of one dimension at the same time must not lose the changes of one of them.
#[tokio::test]
async fn scd2_runs_of_one_dimension_wait_for_each_other() {
    let d = tempfile::tempdir().unwrap();
    let source = |id: &str, f: &str| csv_source(id, f, "id = \"int\"\ntier = \"string\"");
    fs::write(d.path().join("a.csv"), "id,tier\n1,A\n").unwrap();
    fs::write(d.path().join("b.csv"), "id,tier\n2,A\n").unwrap();
    let one = source("src", "a.csv") + &node(SCD) + &csv_sink("s1", "dim");
    let two = source("src", "b.csv") + &node(SCD) + &csv_sink("s2", "dim");
    let (a, b) = tokio::join!(
        run(&one, d.path(), &[("biz_date", "2026-12-20")]),
        run(&two, d.path(), &[("biz_date", "2026-12-21")])
    );
    a.unwrap();
    b.unwrap();
    assert_eq!(parquet_rows(d.path(), "active").await, 2);
}

#[tokio::test]
async fn scd2_rejects_duplicate_business_keys() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id,tier\n1,A\n1,B\n").unwrap();
    assert!(run(&scd(""), d.path(), &[]).await.is_err());
}

#[tokio::test]
async fn scd2_dimension_is_untouched_when_a_contract_fails() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id,tier\n1,A\n").unwrap();
    let body = scd("") + &csv_source("two", "b.csv", "id = \"int\"") + &csv_sink("s2", "two") + &contract("c", "snk.COUNT() == s2.COUNT()");
    fs::write(d.path().join("b.csv"), "id\n1\n2\n").unwrap();
    assert!(run(&body, d.path(), &[]).await.is_err());
    assert!(!d.path().join("dim/active.parquet").exists());
}

fn fsm(when: &str) -> String {
    csv_source("src", "a.csv", "id = \"int\"\nage = \"int?\"\ndti = \"decimal(18, 6)?\"")
        + &node("id = \"f\"\ntype = \"transform.fsm\"\ninput = \"src\"\ninitial_state = \"START\"\npools = [\"POOL_OK\", \"POOL_REVIEW\"]")
        + &format!("#### Transitions: `f`\n\n| state | when | target | score_delta |\n| :--- | :--- | :--- | :--- |\n| `START` | `{when}` | `POOL_OK` | 0 |\n| `START` | `OTHERWISE` | `POOL_REVIEW` | 0 |\n\n")
        + &csv_sink("snk", "f")
}

#[tokio::test]
async fn fsm_not_on_null_is_not_true() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id,age,dti\n1,,0.1\n").unwrap();
    run(&fsm("NOT (age < 18)"), d.path(), &[]).await.unwrap();
    assert!(read(d.path(), "snk.csv").contains("POOL_REVIEW"), "{}", read(d.path(), "snk.csv"));
}

#[tokio::test]
async fn fsm_compares_beyond_four_decimals() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id,age,dti\n1,30,0.430050\n").unwrap();
    run(&fsm("dti <= 0.43"), d.path(), &[]).await.unwrap();
    assert!(read(d.path(), "snk.csv").contains("POOL_REVIEW"), "{}", read(d.path(), "snk.csv"));
}

#[tokio::test]
async fn waterfall_fails_when_cap_column_is_missing() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("s.csv"), "sid,amt\nS1,100.00\n").unwrap();
    fs::write(d.path().join("d.csv"), "did,amt\nD1,100.00\n").unwrap();
    fs::write(d.path().join("l.csv"), "sid,did,cap\nS1,D1,10.00\n").unwrap();
    let body = csv_source("s", "s.csv", "sid = \"string\"\namt = \"decimal(18, 2)\"")
        + &csv_source("dm", "d.csv", "did = \"string\"\namt = \"decimal(18, 2)\"")
        + &csv_source("l", "l.csv", "sid = \"string\"\ndid = \"string\"\ncap = \"decimal(18, 2)\"")
        + &node("id = \"w\"\ntype = \"transform.waterfall\"\nsupply = \"s\"\ndemand = \"dm\"\nlinks = \"l\"\nsupply_key = \"sid\"\nsupply_amt = \"amt\"\ndemand_key = \"did\"\ndemand_amt = \"amt\"\nlink_supply_key = \"sid\"\nlink_demand_key = \"did\"\nlink_cap_col = \"capp\"\n[[passes]]\nname = \"p\"\nmode = \"priority\"")
        + &csv_sink("snk", "w.allocations");
    let r = run(&body, d.path(), &[]).await;
    assert!(r.is_err(), "typo in cap column removed the cap: {}", read(d.path(), "snk.csv"));
}

#[tokio::test]
async fn join_contract_without_detectable_keys_is_an_error() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id\n1\n").unwrap();
    fs::write(d.path().join("b.csv"), "id,x\n1,1\n1,2\n").unwrap();
    let body = csv_source("a", "a.csv", "id = \"int\"") + &csv_source("b", "b.csv", "id = \"int\"\nx = \"int\"")
        + &node("id = \"j\"\ntype = \"transform.sql\"\nsql = \"SELECT m.id, r.x FROM m JOIN r USING (id)\"\n[inputs]\nm = \"a\"\nr = \"b\"\n[join_contracts.r]\ncardinality = \"many_to_one\"")
        + &csv_sink("snk", "j");
    assert!(run(&body, d.path(), &[]).await.is_err());
}

#[tokio::test]
async fn unknown_runtime_param_is_an_error() {
    let d = tempfile::tempdir().unwrap();
    assert!(build(&csv_source("a", "a.csv", "id = \"int\""), d.path(), &[("biz_dat", "2026-01-01")]).is_err());
}

#[tokio::test]
async fn peek_masks_non_text_pii() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "phone,dob\n91234567,1990-05-06\n").unwrap();
    let body = csv_source("src", "a.csv", "phone = \"int pii\"\ndob = \"date pii\"") + &csv_sink("snk", "src");
    let (ir, rp) = build(&body, d.path(), &[]).unwrap();
    let p = peek_pipeline_stage(&ir, &rp, &EngineConfig::default(), "src", 5).await.unwrap();
    let txt = format!("{:?}", p.rows);
    assert!(!txt.contains("91234567") && !txt.contains("1990-05-06"), "{txt}");
}

#[tokio::test]
async fn two_runs_in_one_second_keep_both_audit_bundles() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id\n1\n").unwrap();
    let body = csv_source("src", "a.csv", "id = \"int\"") + &csv_sink("snk", "src");
    let a = run(&body, d.path(), &[]).await.unwrap().audit_bundle_path;
    let b = run(&body, d.path(), &[]).await.unwrap().audit_bundle_path;
    assert_ne!(a, b);
}

#[tokio::test]
async fn deterministic_sort_accepts_mixed_case_columns() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "CustId\n2\n1\n").unwrap();
    let md = HEAD.replace("version = \"1\"", "version = \"1\"\ndeterministic = true")
        + &(csv_source("src", "a.csv", "CustId = \"int\"") + &csv_sink("snk", "src")).replace("@DIR@", &d.path().to_str().unwrap().replace('\\', "/"));
    let ir = compile_pipeline(&parse_pipe_md(&md).unwrap(), &ProjectDefaults::default()).unwrap();
    let rp = resolve_params(d.path(), &[], &ir.params, "dev", &HashMap::new(), None).unwrap();
    run_pipeline_with_config(&ir, &rp, &EngineConfig::default()).await.unwrap();
}

/// The rows that a copybook gives for `data`.
async fn copybook(fields: &str, data: &str) -> String {
    let j = common::Job::new().format("t", fields, "encoding = \"ascii\"");
    fs::write(j.path().join("t.dat"), data).unwrap();
    let uri = j.path().join("t.dat").display().to_string().replace('\\', "/");
    let j = j.node("t", "source.file", &format!("uri = \"{uri}\"\nformat_file = \"formats/t.format.md\"")).out("o", "t");
    j.run().await.unwrap();
    j.read("o")
}

#[test]
fn copybook_refuses_clauses_it_cannot_lay_out() {
    for bad in ["05 PH PIC X(2) OCCURS 1 TO 3 DEPENDING ON N.", "05 N PIC S9(4) COMP SYNC.", "05 N\n       COMP-1."] {
        let r = connectors::parse_copybook(&format!("01 R.\n  05 A PIC X(2).\n  {bad}\n  05 B PIC X(2).\n"));
        assert!(r.is_err(), "{bad} was skipped silently: {:?}", r.unwrap());
    }
}

#[tokio::test]
async fn copybook_reads_signed_zoned_overpunch() {
    // "12C" = +123, "12L" = -123 in IBM sign overpunch.
    assert_eq!(copybook("01 R.\n  05 N PIC S9(3).\n", "12C12L").await, "n\n123\n-123\n");
}

// --- Found while rebuilding the engine -------------------------------------------------------

fn map_node(id: &str, input: &str, ports: &str, mappings: &[(&str, &str)]) -> String {
    let mut s = node(&format!("id = \"{id}\"\ntype = \"transform.map\"\ninput = \"{input}\"\n{ports}"));
    for (port, rows) in mappings {
        s += &format!("#### Mapping: `{id}.{port}`\n\n| target | type | expr |\n| :--- | :--- | :--- |\n{rows}\n\n");
    }
    s
}

fn err_text(r: anyhow::Result<RunSummary>) -> String {
    format!("{:#}", r.expect_err("must fail"))
}

/// The policy was reported as applied, but the file held the original values.
#[tokio::test]
async fn pii_policy_on_a_port_really_protects_the_output() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id,hkid,dob\n1,A1234563,1990-05-06\n").unwrap();
    for policy in ["tokenize", "mask"] {
        let body = csv_source("src", "a.csv", "id = \"int\"\nhkid = \"string pii\"\ndob = \"date pii\"")
            + &map_node("m", "src", &format!("[outputs.out]\notherwise = true\npii_policy = \"{policy}\""),
                &[("out", "| `id` | `int` | `id` |\n| `h` | `string` | `hkid` |\n| `dob` | `date` | `dob` |")])
            + &csv_sink("snk", "m.out");
        let s = run(&body, d.path(), &[]).await.unwrap();
        let out = read(d.path(), "snk.csv");
        assert!(!out.contains("A1234563") && !out.contains("1990-05-06"), "{policy}: {out}");
        assert!(out.contains("\n1,"), "{out}");
        assert_eq!(s.warnings.iter().any(|w| w.contains("CLEARPIPE_PII_KEY")), policy == "tokenize");
    }
}

/// Outside `dev`, tokens are only made with a key of the machine's own; work without tokens needs none.
#[tokio::test]
async fn tokens_need_a_key_of_their_own_outside_dev() {
    assert!(std::env::var("CLEARPIPE_PII_KEY").is_err(), "this test is for a machine without the key");
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id,hkid\n1,A1234563\n").unwrap();
    let src = csv_source("src", "a.csv", "id = \"int\"\nhkid = \"string pii\"");
    let port = |policy: &str| {
        src.clone()
            + &map_node("m", "src", &format!("[outputs.out]\notherwise = true\n{policy}"), &[("out", "| `id` | `int` | `id` |\n| `h` | `string` | `hkid` |")])
            + &csv_sink("snk", "m.out")
    };
    let sql = |expr: &str| src.clone() + &node(&format!("id = \"f\"\ntype = \"transform.sql\"\nsql = \"SELECT id, {expr} AS h FROM main\"\n[inputs]\nmain = \"src\"")) + &csv_sink("snk", "f");
    let run_in = |body: String, env: &'static str| {
        let dir = d.path().to_path_buf();
        async move {
            let (ir, _) = build(&body, &dir, &[])?;
            let resolved = resolve_params(&dir, &ir.param_sets, &ir.params, env, &HashMap::new(), None)?;
            run_pipeline_with_config(&ir, &resolved, &EngineConfig::default()).await
        }
    };
    for body in [port("pii_policy = \"tokenize\""), sql("TOKENIZE_PII(hkid)")] {
        let e = err_text(run_in(body.clone(), "prod").await);
        assert!(e.contains("NO_TOKEN_KEY") && e.contains("CLEARPIPE_PII_KEY") && e.contains("'prod'"), "{e}");
        let s = run_in(body, "dev").await.unwrap();
        assert!(s.warnings.iter().any(|w| w.contains("CLEARPIPE_PII_KEY")), "{:?}", s.warnings);
        assert!(read(d.path(), "snk.csv").contains("tok_"));
    }
    for body in [port("pii_policy = \"mask\""), port(""), sql("MASK_PII(hkid)")] {
        let s = run_in(body, "prod").await.unwrap();
        assert!(!s.warnings.iter().any(|w| w.contains("CLEARPIPE_PII_KEY")), "{:?}", s.warnings);
    }
}

#[tokio::test]
async fn map_reports_unrouted_rows_and_unexpected_nulls() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id,x\n1,\n2,5\n3,6\n").unwrap();
    let body = csv_source("src", "a.csv", "id = \"int\"\nx = \"int?\"")
        + &map_node("m", "src", "[outputs.out]\nwhen = \"id < 3\"", &[("out", "| `id` | `int!` | `id` |\n| `x` | `int!` | `x` |")])
        + &csv_sink("snk", "m.out");
    let w = run(&body, d.path(), &[]).await.unwrap().warnings;
    assert!(w.iter().any(|w| w.contains("1 rows match no output")), "{w:?}");
    assert!(w.iter().any(|w| w.contains("1 NULLs in 'x'")), "{w:?}");
}

#[tokio::test]
async fn unsupported_routing_is_refused() {
    let d = tempfile::tempdir().unwrap();
    let body = csv_source("src", "a.csv", "id = \"int\"")
        + &map_node("m", "src", "routing = \"all_match\"\n[outputs.out]\notherwise = true", &[("out", "| `id` | `int` | `id` |")]);
    assert!(build(&body, d.path(), &[]).is_err());
}

#[test]
fn misspelt_options_are_refused() {
    let d = tempfile::tempdir().unwrap();
    let map = csv_source("src", "a.csv", "id = \"int\"")
        + &map_node("m", "src", "[outputs.out]\notherwise = true\npii_policy = \"tokenise\"", &[("out", "| `id` | `int` | `id` |")]);
    for body in [map, lookup("on_miss = \"rejct\""), lookup("on_overlap = \"latest\"")] {
        let e = format!("{:#}", build(&body, d.path(), &[]).err().expect("must fail"));
        assert!(e.contains("is not one of"), "{e}");
    }
}

#[tokio::test]
async fn lookup_reject_sink_works_when_nothing_is_rejected() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id,ccy,d\n1,USD,2026-12-23\n").unwrap();
    fs::write(d.path().join("fx.csv"), "ccy,f,t,rate\nUSD,2026-01-01,,7.8000\n").unwrap();
    let body = lookup("on_miss = \"reject\"") + &csv_sink("rej", "lk.reject");
    run(&body, d.path(), &[]).await.unwrap();
    assert_eq!(read(d.path(), "rej.csv").trim(), "id,ccy,d,_reject_reason");
}

#[tokio::test]
async fn lookup_never_matches_null_keys() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id,ccy,d\n1,,2026-12-23\n").unwrap();
    fs::write(d.path().join("fx.csv"), "ccy,f,t,rate\n,2026-01-01,,7.8000\n").unwrap();
    let body = lookup("").replace("ccy = \"string\"", "ccy = \"string?\"");
    run(&body, d.path(), &[]).await.unwrap();
    assert!(!read(d.path(), "snk.csv").contains("7.8"), "{}", read(d.path(), "snk.csv"));
}

#[tokio::test]
async fn lookup_compares_timestamps_with_dates() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id,ccy,d\n1,USD,2026-02-15 10:30:00\n").unwrap();
    fs::write(d.path().join("fx.csv"), "ccy,f,t,rate\nUSD,2026-01-01,2026-02-01,7.1000\nUSD,2026-02-01,2026-03-01,7.2000\n").unwrap();
    let body = lookup("").replace("d = \"date\"", "d = \"timestamp\"");
    run(&body, d.path(), &[]).await.unwrap();
    assert!(read(d.path(), "snk.csv").contains("7.2"), "{}", read(d.path(), "snk.csv"));
}

#[tokio::test]
async fn csv_columns_are_matched_by_header_name() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "\u{feff}fee,amt\n1,2\n").unwrap();
    let body = csv_source("src", "a.csv", "amt = \"int\"\nfee = \"int\"") + &csv_sink("snk", "src");
    run(&body, d.path(), &[]).await.unwrap();
    assert_eq!(read(d.path(), "snk.csv").trim(), "amt,fee\n2,1");
    let missing = csv_source("src", "a.csv", "amount = \"int\"") + &csv_sink("snk", "src");
    assert!(err_text(run(&missing, d.path(), &[]).await).contains("no column 'amount'"));
}

#[tokio::test]
async fn csv_source_reads_a_folder_and_a_pattern() {
    let d = tempfile::tempdir().unwrap();
    fs::create_dir(d.path().join("in")).unwrap();
    for (f, id) in [("x1", 1), ("x2", 2), ("y1", 3)] {
        fs::write(d.path().join(format!("in/{f}.csv")), format!("id\n{id}\n")).unwrap();
    }
    for (uri, want) in [("in", "id\n1\n2\n3"), ("in/x*.csv", "id\n1\n2")] {
        let body = csv_source("src", uri, "id = \"int\"") + &csv_sink("snk", "src");
        run(&body, d.path(), &[]).await.unwrap();
        assert_eq!(read(d.path(), "snk.csv").trim(), want);
    }
}

#[tokio::test]
async fn contract_refuses_operators_it_does_not_know() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id\n1\n").unwrap();
    let body = csv_source("src", "a.csv", "id = \"int\"") + &csv_sink("snk", "src")
        + &contract("c", "src.COUNT() == snk.COUNT() - snk.COUNT()");
    assert!(err_text(run(&body, d.path(), &[]).await).contains("cannot understand"));
}

/// There is no input file here, so an error about the contract comes before anything is read.
#[tokio::test]
async fn contracts_are_checked_before_a_run() {
    let d = tempfile::tempdir().unwrap();
    let flow = csv_source("src", "none.csv", "ccy = \"string\"\namt = \"decimal(18,2)\"") + &csv_sink("snk", "src");
    for (assertion, want) in [
        ("src.SUM(amt) == snk.SUM(amt)", "write src.GROUP_BY(column).SUM(amt)"),
        ("src.COUNT() = snk.COUNT()", "must contain '=='"),
        ("src.COUNT() == snk.GROUP_BY(ccy).SUM(amt)", "mixes row counts and amounts"),
        ("src.COUNT() == 0.5", "cannot be a number of rows"),
        ("src.COUNT() == -1", "cannot be a number of rows"),
        ("src.COUNT() < 5", "must contain '==', '<=' or '>='"),
        ("0 == 0", "it names no node"),
        ("src.COUNT() == 1 + 2", "two numbers"),
        ("src.COUNT() == snk.COUNT() + 1,000", "cannot understand '1,000'"),
        ("src.COUNT() + 5 >= src.GROUP_BY(ccy).SUM(amt)", "mixes row counts and amounts"),
        ("src.COUNT() == snkk.COUNT()", "unknown stage 'snkk'"),
        ("src.GROUP_BY(ccy).SUM(amount) == snk.GROUP_BY(ccy).SUM(amt)", "'src' has no column 'amount'; it has: amt, ccy"),
        ("src.GROUP_BY(ccy).SUM(amt) == snk.GROUP_BY(currency).SUM(amt)", "'snk' has no column 'currency'"),
    ] {
        let e = err_text(run(&(flow.clone() + &contract("c", assertion)), d.path(), &[]).await);
        assert!(e.contains(want), "{assertion}: {e}");
    }
    fs::write(d.path().join("none.csv"), "ccy,amt\nHKD,1.00\n").unwrap();
    let good = flow + &contract("c", "src.PARSED.GROUP_BY(CCY).SUM(amt) == COALESCE(snk.GROUP_BY(ccy).SUM(amt), 0)");
    run(&good, d.path(), &[]).await.unwrap();
}

#[tokio::test]
async fn contracts_compare_with_numbers() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("in.csv"), "ccy,amt\nHKD,1.50\nHKD,-1.50\nUSD,0.01\n").unwrap();
    let flow = csv_source("src", "in.csv", "ccy = \"string\"\namt = \"decimal(18,2)\"") + &csv_sink("snk", "src");
    for (assertion, wrong) in [
        ("src.COUNT() == 3", None),
        ("0 == src.COUNT()", Some("lhs=0 != rhs=3")),
        ("src.COUNT() >= 1", None),
        ("src.COUNT() <= 2", Some("3 is not <= 2")),
        ("src.COUNT() <= 1 + snk.COUNT()", None),
        ("snk.COUNT() >= src.COUNT() + 1", Some("3 is not >= 4")),
        ("src.GROUP_BY(ccy).SUM(amt) >= 0", None),
        ("src.GROUP_BY(ccy).SUM(amt) == 0", Some("USD: lhs=0.01 vs rhs=0.00 (diff=0.01)")),
        ("src.GROUP_BY(ccy).SUM(amt) <= 0.005", Some("USD: lhs=0.010 vs rhs=0.005")),
        ("src.GROUP_BY(ccy).SUM(amt) >= -0.5", None),
    ] {
        let done = run(&(flow.clone() + &contract("c", assertion)), d.path(), &[]).await;
        match wrong {
            None => assert!(done.is_ok(), "{assertion}: {}", err_text(done)),
            Some(w) => {
                let e = err_text(done);
                assert!(e.contains("RECONCILIATION_CONTRACT_FAILED") && e.contains(w), "{assertion}: {e}");
            }
        }
    }
}

/// Every check of every run stays to be seen with both sides, also when it stopped the run.
#[tokio::test]
async fn results_of_checks_are_kept() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("in.csv"), "cust,ccy,amt\nCHAN,HKD,1.50\nWONG,USD,20.00\n").unwrap();
    let flow = csv_source("src", "in.csv", "cust = \"string pii\"\nccy = \"string\"\namt = \"decimal(18,2)\"")
        + &node("id = \"f\"\ntype = \"transform.sql\"\nsql = \"SELECT * FROM main WHERE ccy = 'HKD'\"\n[inputs]\nmain = \"src\"")
        + &csv_sink("snk", "f");
    let sums = "src.GROUP_BY(ccy).SUM(amt) == snk.GROUP_BY(ccy).SUM(amt)";
    let warn = |c: String| c.replace("fail_job", "warn");
    let state = ir::state_dir(d.path(), "dev").unwrap();
    let day = "2026-12-23".parse().unwrap();
    let only = || {
        let (mut runs, more) = engine::checked_runs(&state, day, 10);
        assert_eq!((runs.len(), more), (1, 0));
        runs.remove(0)
    };

    run(&(flow.clone() + &contract("rows", "snk.COUNT() == 1") + &warn(contract("sums", sums))), d.path(), &[]).await.unwrap();
    let r = only();
    assert!(r.published && r.checks[0].passed && !r.checks[1].passed && r.checks[1].warns);
    let shown: Vec<String> = r.checks.iter().flat_map(|c| &c.compared).map(|g| format!("{}|{}|{}|{}|{}", g.group, g.left, g.right, g.difference, g.passed)).collect();
    // What does not agree comes first.
    assert_eq!(shown, ["|1|1|0|true", "USD|20.00|0.00|20.00|false", "HKD|1.50|1.50|0.00|true"]);
    assert_eq!((r.checks[1].groups, r.checks[1].unmet), (2, 1));
    fs::remove_dir_all(state.join("checks")).unwrap();

    // The first of them stops the run; the others are looked at all the same.
    let e = err_text(run(&(flow.clone() + &contract("sums", sums) + &contract("rows", "src.COUNT() == snk.COUNT()") + &contract("one", "snk.COUNT() == 1")), d.path(), &[]).await);
    assert!(e.contains("RECONCILIATION_CONTRACT_FAILED [sums]"), "{e}");
    let r = only();
    assert_eq!((r.published, r.checks.iter().map(|c| c.passed).collect::<Vec<_>>()), (false, vec![false, false, true]));
    assert_eq!(engine::checked_days(&state)[&day], engine::CheckedDay { passed: 0, unmet: 1 });
    assert!(engine::run_records(&state, 10).iter().all(|r| r.run_id != only().run_id), "the dictionary only knows runs that wrote something");
    fs::remove_dir_all(state.join("checks")).unwrap();

    // Names of customers do not go into a file that nobody covers.
    let by_name = "src.GROUP_BY(CUST).SUM(amt) == snk.GROUP_BY(cust).SUM(amt)";
    run(&(flow + &warn(contract("names", by_name))), d.path(), &[]).await.unwrap();
    let r = only();
    assert!(r.checks[0].personal && r.checks[0].compared.is_empty() && r.checks[0].unmet == 1);
    let file = fs::read_dir(state.join("checks/2026-12-23")).unwrap().next().unwrap().unwrap().path();
    assert!(!fs::read_to_string(file).unwrap().contains("WONG"));
}

#[tokio::test]
async fn sql_alias_may_equal_another_stage_name() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id\n1\n").unwrap();
    fs::write(d.path().join("b.csv"), "id\n2\n").unwrap();
    let body = csv_source("a", "a.csv", "id = \"int\"") + &csv_source("b", "b.csv", "id = \"int\"")
        + &node("id = \"s1\"\ntype = \"transform.sql\"\nsql = \"SELECT b.id AS x FROM b\"\n[inputs]\nb = \"a\"")
        + &node("id = \"s2\"\ntype = \"transform.sql\"\nsql = \"SELECT q.id AS y FROM q CROSS JOIN s1\"\n[inputs]\nq = \"b\"\ns1 = \"s1\"")
        + &csv_sink("k1", "s1") + &csv_sink("k2", "s2");
    run(&body, d.path(), &[]).await.unwrap();
    assert_eq!((read(d.path(), "k1.csv").trim(), read(d.path(), "k2.csv").trim()), ("x\n1", "y\n2"));
}

#[tokio::test]
async fn failed_publish_puts_every_old_output_back() {
    let d = tempfile::tempdir().unwrap();
    let staged = |n: &str, v: &str| {
        let p = d.path().join(format!("{n}.new"));
        fs::write(&p, v).unwrap();
        fs::write(d.path().join(n), "old").unwrap();
        operators::StagingArtifact { stage_id: n.into(), target_uri: d.path().join(n).to_string_lossy().into(), staging_path: p, rows: 1 }
    };
    let mut arts = vec![staged("a", "new"), staged("b", "new")];
    // Publishing `b` fails: a file stands where its parent folder should be.
    arts[1].target_uri = d.path().join("a.new/b").to_string_lossy().into();
    arts[0].target_uri = d.path().join("a").to_string_lossy().into();
    assert!(operators::publish_staging_barrier(&arts, "r", 1).is_err());
    assert_eq!(read(d.path(), "a"), "old");
}

#[test]
fn prev_biz_date_follows_the_date_being_run() {
    let d = tempfile::tempdir().unwrap();
    let (_, r) = build(&csv_source("a", "a.csv", "id = \"int\""), d.path(), &[("biz_date", "2026-12-21")]).unwrap();
    assert_eq!(r.sys["prev_biz_date"], "2026-12-18");
}

#[tokio::test]
async fn copybook_redefines_of_a_group_overlays_it() {
    let out = copybook("01 R.\n 05 G1.\n  10 A PIC X(2).\n  10 B PIC X(2).\n 05 G2 REDEFINES G1.\n  10 C PIC X(3).\n 05 T PIC X(1).\n", "ABCDE").await;
    assert_eq!(out, "a,b,c,t\nAB,CD,ABC,E\n");
}

/// A tiny memory budget forces every operator through its spilling path; results must not change.
#[tokio::test]
async fn results_are_the_same_when_everything_spills() {
    let d = tempfile::tempdir().unwrap();
    let n = 400_000;
    let mut a = String::from("id,ccy,d,pad\n");
    for i in 0..n {
        a += &format!("{},{},2026-02-{:02},some padding text {i}\n", i / 2, if i % 3 == 0 { "USD" } else { "HKD" }, i % 28 + 1);
    }
    fs::write(d.path().join("a.csv"), a).unwrap();
    fs::write(d.path().join("fx.csv"), "ccy,f,t,rate\nUSD,2026-01-01,,7.8000\nHKD,2026-01-01,,1.0000\n").unwrap();
    let body = csv_source("src", "a.csv", "id = \"int\"\nccy = \"string\"\nd = \"date\"\npad = \"string\"")
        + &csv_source("fx", "fx.csv", FX_REF)
        + &node("id = \"dd\"\ntype = \"transform.dedup\"\ninput = \"src\"\nkeys = [\"id\"]\norder_by = [\"pad\"]")
        + &node("id = \"lk\"\ntype = \"transform.lookup\"\nmain = \"dd\"\nref = \"fx\"\nkeys = [\"ccy\"]\nselect = [\"rate\"]\n[range]\nvalue = \"d\"\nfrom = \"f\"\nto = \"t\"")
        + &node("id = \"dim\"\ntype = \"transform.scd2\"\ninput = \"lk\"\ntarget_uri = \"@DIR@/dim\"\nbusiness_keys = [\"id\"]\ntracked_cols = [\"pad\"]")
        + &map_node("m", "dim", "[outputs.usd]\nwhen = \"ccy = 'USD'\"\n[outputs.rest]\notherwise = true",
            &[("usd", "| `id` | `int` | `id` |\n| `r` | `decimal(18, 4)` | `rate` |"), ("rest", "| `id` | `int` | `id` |\n| `r` | `decimal(18, 4)` | `rate` |")])
        + &csv_sink("usd", "m.usd") + &csv_sink("rest", "m.rest")
        + &contract("c", "dim.COUNT() == usd.COUNT() + rest.COUNT()")
        + &contract("s", "lk.GROUP_BY(ccy).SUM(rate) == dim.GROUP_BY(ccy).SUM(rate)");
    let mut results = Vec::new();
    for mem in [64, 4096] {
        let _ = fs::remove_dir_all(d.path().join("dim"));
        let mut counts = Vec::new();
        for day in ["2026-12-21", "2026-12-22"] {
            let (ir, rp) = build(&body, d.path(), &[("biz_date", day)]).unwrap();
            let cfg = EngineConfig { memory_limit_mb: mem, ..Default::default() };
            let s = run_pipeline_with_config(&ir, &rp, &cfg).await.unwrap();
            counts.push(s.sinks.iter().map(|s| s.rows).collect::<Vec<_>>());
        }
        let sorted = |f: &str| {
            let mut v: Vec<String> = read(d.path(), f).lines().map(String::from).collect();
            v.sort();
            v
        };
        assert_eq!(parquet_rows(d.path(), "active").await, n / 2);
        assert_eq!(parquet_rows(d.path(), "history").await, 0);
        results.push((counts, sorted("usd.csv"), sorted("rest.csv")));
    }
    assert!(results[0] == results[1]);
    assert_eq!(results[0].1.len() + results[0].2.len(), n / 2 + 2);
}

/// A small reference is found by key in memory, a large one is joined by sorting.
#[tokio::test]
async fn both_ways_to_join_give_the_same_rows_in_the_same_order() {
    let d = tempfile::tempdir().unwrap();
    let mut a = String::from("n,id,part\n");
    for i in 0..60_000u64 {
        let id = (i * 7919) % 200_000;
        a += &match i % 50 {
            0 => format!("{i},,x\n"),
            _ => format!("{i},{id},{}\n", if i % 2 == 0 { "x" } else { "y" }),
        };
    }
    fs::write(d.path().join("a.csv"), a).unwrap();
    let mut b = String::from("id,part,name,rank\n");
    for i in 0..200_000u64 {
        // Two rows for most keys, far apart.
        let key = if i % 97 == 0 { String::new() } else { ((i * 31) % 130_000).to_string() };
        b += &format!("{key},{},{i:0>120},{}\n", if i % 3 == 0 { "x" } else { "y" }, i % 5);
    }
    fs::write(d.path().join("b.csv"), b).unwrap();
    let join = |id: &str, more: &str| {
        node(&format!("id = \"{id}\"\ntype = \"transform.join\"\nleft = \"a\"\nright = \"b\"\n{more}")) + &csv_sink(&format!("o_{id}"), id)
    };
    let body = csv_source("a", "a.csv", "n = \"int\"\nid = \"int?\"\npart = \"string\"")
        + &csv_source("b", "b.csv", "id = \"decimal(12, 2)?\"\npart = \"string\"\nname = \"string\"\nrank = \"int\"")
        + &join("inner", "keys = [\"id\"]\nhow = \"inner\"\non_duplicate = \"keep_all\"")
        + &join("outer", "keys = [\"id\", \"part\"]\nhow = \"left\"\non_duplicate = \"keep_all\"\nright_filter = \"rank < 4\"")
        + &node("id = \"lk\"\ntype = \"transform.lookup\"\nmain = \"a\"\nref = \"b\"\nkeys = [\"id\"]\nselect = [\"name\"]\non_duplicate = \"keep_first\"\norder_by = [\"rank desc\"]\non_miss = \"reject\"")
        + &csv_sink("o_lk", "lk")
        + &csv_sink("o_bad", "lk.reject");
    let mut results = Vec::new();
    for mem in [64, 4096] {
        let (ir, rp) = build(&body, d.path(), &[]).unwrap();
        let cfg = EngineConfig { memory_limit_mb: mem, ..Default::default() };
        let s = run_pipeline_with_config(&ir, &rp, &cfg).await.unwrap();
        let files = ["o_inner", "o_outer", "o_lk", "o_bad"].map(|f| read(d.path(), &format!("{f}.csv")));
        results.push((s.warnings.iter().filter(|w| !w.contains("went to disk")).cloned().collect::<Vec<_>>(), files));
    }
    assert_eq!(results[0].0, results[1].0);
    for (small, large) in results[0].1.iter().zip(&results[1].1) {
        assert!(small.lines().count() > 1000, "{}", small.lines().count());
        assert!(small == large);
    }
}

#[tokio::test]
async fn parity_accepts_the_same_rows_in_other_spellings() {
    let r = parity("ID,amt,ts,code\n1,10.0,2026-12-23 10:00:00,007\n1,20,2026-12-23 10:00:00.5,007\n2,,2026-12-23 10:00:00,008\n",
        "id,ts,amt,code,extra\n2,2026-12-23T10:00:00,,008,x\n1,2026-12-23T10:00:00.500,20.00,007,x\n1,2026-12-23T10:00:00,10.00,007,x\n", &["id"]).await.unwrap();
    assert!(r.passed, "{r:?}");
    assert_eq!((r.duplicate_keys, r.extra_columns.len(), r.matched_keys), (1, 1, 3));
}

#[tokio::test]
async fn parity_keeps_leading_zeros_and_masks_keys() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("l.csv"), "cust,code\nC10099,00123\n").unwrap();
    fs::write(d.path().join("c.csv"), "cust,code\nC10099,123\n").unwrap();
    let pii = HashSet::from(["cust".to_string()]);
    let go = |tol: &'static str| {
        let (l, c, pii) = (d.path().join("l.csv"), d.path().join("c.csv"), pii.clone());
        async move { verify_parity(&l, &c, &["cust".to_string()], tol, &pii).await }
    };
    let r = go("0.00").await.unwrap();
    assert!(!r.passed && !r.sample_diffs[0].contains("C10099"), "{r:?}");
    assert!(go("abc").await.is_err());
}

// --- Settings and values that used to be ignored ----------------------------------------------

const BAD_ROWS: &str = "id,amt\n1,x\n2,5\n3,y\n";
const ID_AMT: &str = "id = \"int\"\namt = \"int\"";

#[tokio::test]
async fn bad_rows_never_disappear() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), BAD_ROWS).unwrap();
    let src = |route: &str| csv_source("src", "a.csv", &format!("{ID_AMT}\n{route}"));
    let sink = csv_sink("snk", "src");
    // Both spellings collect the rows when a node reads them.
    let inline = node(&format!("id = \"src\"\ntype = \"source.file\"\nformat = \"csv\"\nuri = \"@DIR@/a.csv\"\non_parse_error = {{ route_to = \"rej\" }}\n[schema]\n{ID_AMT}"));
    for source in [src("[on_parse_error]\nroute_to = \"rej\""), src("[on_parse_error]\nroute_to = \"reject\""), inline] {
        run(&(source + &sink + &csv_sink("rej", "src.reject")), d.path(), &[]).await.unwrap();
        assert_eq!(read(d.path(), "rej.csv").lines().count(), 3);
        assert!(read(d.path(), "snk.csv").contains("\n2,5,"));
    }
    // Nobody reads them: stop, and publish nothing.
    fs::remove_file(d.path().join("snk.csv")).unwrap();
    let e = err_text(run(&(src("[on_parse_error]\nroute_to = \"reject\"") + &sink), d.path(), &[]).await);
    assert!(e.contains("BAD_SOURCE_ROW") && e.contains("no node reads 'src.reject'"), "{e}");
    assert!(!d.path().join("snk.csv").exists());
    // `route_to` must be true.
    let e = format!("{:#}", build(&(src("[on_parse_error]\nroute_to = \"rejj\"") + &sink + &csv_sink("rej", "src.reject")), d.path(), &[]).err().unwrap());
    assert!(e.contains("no node 'rejj' reads 'src.reject'"), "{e}");
}

#[tokio::test]
async fn lookup_misses_nobody_reads_are_reported() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id,ccy,d\n1,EUR,2026-12-23\n").unwrap();
    fs::write(d.path().join("fx.csv"), "ccy,f,t,rate\nUSD,2026-01-01,,7.8000\n").unwrap();
    let body = lookup("on_miss = \"reject\"");
    let warned = |s: RunSummary| s.warnings.iter().any(|w| w.contains("1 rows found no match and are lost"));
    assert!(warned(run(&body, d.path(), &[]).await.unwrap()));
    assert!(!warned(run(&(body + &csv_sink("rej", "lk.reject")), d.path(), &[]).await.unwrap()));
}

#[test]
fn parameters_must_fit_their_type() {
    let d = tempfile::tempdir().unwrap();
    let doc = |ty: &str, default: &str| {
        pipemd::parse_pipe_md(&format!("~~~~toml pipeline\nid = \"p\"\n[params]\nv = {{ type = \"{ty}\"{default} }}\n~~~~\n")).unwrap()
    };
    let resolve = |ty: &str, default: &str, v: Option<&str>| {
        let ir = ir::compile_pipeline(&doc(ty, default), &ir::ProjectDefaults::default()).unwrap();
        let given = v.map(|v| ("v".to_string(), v.to_string())).into_iter().collect();
        ir::resolve_params(d.path(), &ir.param_sets, &ir.params, "dev", &given, None).map(|r| r.params["v"].value.clone())
    };
    for (ty, v) in [
        ("date", "2026-12-22"), ("date", "2024-02-29"), ("int", "-5"), ("boolean", "true"), ("decimal(5, 2)", "-123.4500"),
        ("decimal(5, 2)", "0.00"), ("timestamp", "2026-12-22 18:30:00"), ("timestamp", "2026-12-22T18:30:00.5"), ("string", " a "), ("string", ""),
    ] {
        assert_eq!(resolve(ty, "", Some(v)).unwrap(), v);
    }
    for v in [" 2026-12-22 ", "20261222"] {
        assert_eq!(resolve("date", "", Some(v)).unwrap(), "2026-12-22");
    }
    for (ty, v) in [
        ("date", "20261301"), ("date", "2026-1-5"), ("date", "2026-02-30"), ("date", ""), ("int", "1.5"), ("boolean", "yes"),
        ("decimal(5, 2)", "1.234"), ("decimal(5, 2)", "1234.00"), ("decimal(5, 2)", "1,000"), ("timestamp", "2026-12-22"),
    ] {
        let e = resolve(ty, "", Some(v)).unwrap_err().to_string();
        assert!(e.contains("parameter 'v'"), "{ty} {v}: {e}");
    }
    // A default that is no date is found before anybody runs it.
    assert!(ir::compile_pipeline(&doc("date", ", default = \"22/12/2026\""), &ir::ProjectDefaults::default()).is_err());
}

/// Every node: a correct one compiles, the same with one unknown setting does not.
#[test]
fn unknown_settings_are_refused() {
    let map = |extra: &str| map_node("n", "src", &format!("{extra}[outputs.out]\notherwise = true"), &[("out", "| `id` | `int` | `id` |")]);
    let fsm = |extra: &str| node(&format!("id = \"n\"\ntype = \"transform.fsm\"\ninput = \"src\"\npools = [\"OK\"]\n{extra}"))
        + "#### Transitions: `n`\n\n| state | when | target | score_delta |\n| :--- | :--- | :--- | :--- |\n| `START` | `OTHERWISE` | `OK` | 0 |\n\n";
    let plain = |ty: &str, s: &str, extra: &str| node(&format!("id = \"n\"\ntype = \"{ty}\"\n{s}\n{extra}"));
    let d = tempfile::tempdir().unwrap();
    let compile = |body: String| build(&(csv_source("src", "a.csv", "id = \"int\"") + &body), d.path(), &[]).map(|_| ()).map_err(|e| format!("{e:#}"));
    let nodes: [(&str, &dyn Fn(&str) -> String); 10] = [
        ("source.csv", &|x| plain("source.file", "format = \"csv\"\nuri = \"a.csv\"", x)),
        ("source.parquet", &|x| plain("source.file", "format = \"parquet\"\nuri = \"a.parquet\"", x)),
        ("transform.sql", &|x| plain("transform.sql", "sql = \"SELECT 1 AS a\"", x)),
        ("transform.map", &map),
        ("transform.dedup", &|x| plain("transform.dedup", "input = \"src\"\nkeys = [\"id\"]", x)),
        ("transform.scd2", &|x| plain("transform.scd2", "input = \"src\"\nbusiness_keys = [\"id\"]", x)),
        ("transform.fsm", &fsm),
        ("transform.waterfall", &|x| plain("transform.waterfall", "supply = \"src\"\ndemand = \"src\"\nlinks = \"src\"", x)),
        ("sink.csv", &|x| plain("sink.file", "format = \"csv\"\ninput = \"src\"\nuri = \"o.csv\"", x)),
        ("sink.parquet", &|x| plain("sink.file", "format = \"parquet\"\ninput = \"src\"\nuri = \"o.parquet\"", x)),
    ];
    for (ty, make) in nodes {
        compile(make("")).unwrap_or_else(|e| panic!("{ty}: {e}"));
        let e = compile(make("no_such_setting = 1\n")).expect_err(ty);
        assert!(e.contains("unknown setting 'no_such_setting'"), "{ty}: {e}");
    }
    // Inside a setting, and of the wrong kind.
    for (body, want) in [
        (plain("sink.file", "format = \"csv\"\ninput = \"src\"\nuri = \"o\"", "circuit_breaker = { max_rejct_rate = 0.1 }"), "unknown setting 'circuit_breaker.max_rejct_rate'"),
        (plain("sink.file", "format = \"json\"\ninput = \"src\"\nuri = \"o\"", "circuit_breaker = { max_rejct_rate = 0.1 }"), "unknown setting 'circuit_breaker.max_rejct_rate'"),
        (plain("source.file", "format = \"csv\"\nuri = \"a\"", "preflight = { min_row = 5 }"), "unknown setting 'preflight.min_row'"),
        (plain("source.file", "format = \"csv\"\nuri = \"a\"", "has_header = \"false\""), "'has_header' must be true or false"),
        (plain("transform.dedup", "input = \"src\"", "keys = \"id\""), "'keys' must be a list"),
        (map_node("n", "src", "[outputs.out]\notherwise = true\npii = \"mask\"", &[("out", "| `id` | `int` | `id` |")]), "unknown setting 'outputs.out.pii'"),
        (plain("transform.waterfall", "supply = \"src\"\ndemand = \"src\"\nlinks = \"src\"", "passes = [{ mod = \"pro_rata\" }]"), "unknown setting 'passes[1].mod'"),
    ] {
        let e = compile(body).expect_err(want);
        assert!(e.contains(want), "{e}");
    }
    // The pipeline block.
    let pipeline = |s: &str| ir::compile_pipeline(&pipemd::parse_pipe_md(&format!("~~~~toml pipeline\nid = \"p\"\n{s}\n~~~~\n")).unwrap(), &ir::ProjectDefaults::default()).map(|_| ());
    pipeline("owner = \"a\"\ntags = [\"x\"]\nsla = \"06:30\"\nparams = { biz_date = { type = \"date\" } }").unwrap();
    for bad in ["determinstic = true", "deterministic = \"true\"", "param_set = [\"a\"]", "[params]\nd = { type = \"date\", defualt = \"x\" }"] {
        assert!(pipeline(bad).is_err(), "{bad}");
    }
}

/// One-line tables used to be skipped, which switched off the schema or the join check.
#[tokio::test]
async fn one_line_tables_mean_the_same() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("a.csv"), "id\n007\n").unwrap();
    fs::write(d.path().join("b.csv"), "id,x\n007,1\n007,2\n").unwrap();
    let src = |id: &str, s: &str| node(&format!("id = \"{id}\"\ntype = \"source.file\"\nformat = \"csv\"\nuri = \"@DIR@/{id}.csv\"\nschema = {{ {s} }}"));
    let both = src("a", "id = \"string\"") + &src("b", "id = \"string\", x = \"int\"");
    let sql = |contract: &str| both.clone()
        + &node(&format!("id = \"j\"\ntype = \"transform.sql\"\nsql = \"SELECT m.id, r.x FROM m JOIN r ON m.id = r.id\"\ninputs = {{ m = \"a\", r = \"b\" }}\n{contract}"))
        + &csv_sink("snk", "j");
    run(&sql(""), d.path(), &[]).await.unwrap();
    assert!(read(d.path(), "snk.csv").contains("007,1"), "{}", read(d.path(), "snk.csv"));
    assert!(run(&sql("join_contracts = { r = { cardinality = \"many_to_one\" } }"), d.path(), &[]).await.is_err());
}

/// A misspelt `on_fail` let a failed check publish; other misspelt names made a test check less.
#[test]
fn unknown_settings_in_tests_and_functions_are_refused() {
    let compile = |tag: &str, s: &str| {
        let doc = pipemd::parse_pipe_md(&format!("~~~~toml pipeline\nid = \"p\"\n~~~~\n\n{}~~~~toml {tag}\n{s}\n~~~~\n", csv_source("a", "a.csv", "id = \"int\""))).unwrap();
        ir::compile_pipeline(&doc, &ir::ProjectDefaults::default()).map_err(|e| e.to_string())
    };
    let contract = "id = \"t\"\ntype = \"contract\"\nassert = \"a.COUNT() == a.RAW_COUNT()\"\n";
    let stage = "id = \"t\"\ntarget = \"n\"\n";
    let cases = "id = \"t\"\ntarget = \"fn:f\"\n";
    let table = "\"\"\"\n| a | expect |\n| :--- | :--- |\n| 1 | 1 |\n\"\"\"";
    let func = "name = \"f\"\nreturns = \"int\"\nbody = \"a\"\n";
    for (tag, s) in [
        ("test", format!("{contract}tolerance = \"0.01\"\non_fail = \"warn\"")),
        ("test", format!("{contract}tolerance = 0.01\non_fail = \"fail_job\"")),
        ("test", format!("{stage}match_mode = \"subset\"\n[params]\nd = \"x\"\n[expect]\nout = {table}")),
        ("test", format!("{cases}[cases]\ntable = {table}")),
        ("fn", format!("{func}params = [{{ name = \"a\", type = \"int\" }}]")),
    ] {
        compile(tag, &s).unwrap_or_else(|e| panic!("{s}: {e}"));
    }
    for (tag, s, want) in [
        ("test", format!("{contract}on_fail = \"fail_jb\""), "on_fail = 'fail_jb'"),
        ("test", format!("{contract}on_fial = \"warn\""), "unknown setting 'on_fial'"),
        ("test", format!("{contract}tolerence = \"0.01\""), "unknown setting 'tolerence'"),
        ("test", format!("{stage}type = \"contrct\""), "'type' of a test"),
        ("test", format!("{stage}match_mod = \"subset\""), "unknown setting 'match_mod'"),
        ("test", format!("{stage}match_mode = true"), "'match_mode' must be text"),
        ("test", format!("{stage}[expct]\nout = {table}"), "unknown setting 'expct'"),
        ("test", format!("{stage}params = 1"), "'params' must be a table"),
        ("test", format!("{cases}case = 1\n[cases]\ntable = {table}"), "unknown setting 'case'"),
        ("fn", format!("{func}param = []"), "unknown setting 'param'"),
        ("fn", format!("{func}type = \"int\""), "unknown setting 'type'"),
        ("fn", format!("{func}[params]\na = \"int\""), "'params' must be a list"),
        ("fn", format!("{func}params = [{{ name = \"a\", type = \"int\", defualt = 1 }}]"), "unknown setting 'params[1].defualt'"),
    ] {
        let e = compile(tag, &s).expect_err(want);
        assert!(e.contains(want), "{want}: {e}");
    }
    // One-line tables count too.
    let ir = compile("test", &format!("{stage}params = {{ d = \"x\" }}\nexpect = {{ out = \"| a |\\n| :--- |\\n| 1 |\" }}")).unwrap();
    assert!(matches!(&ir.tests[0], ir::TestSpec::StageTest { params, expect, .. } if params["d"] == "x" && expect.contains_key("out")));
}

#[tokio::test]
async fn a_test_without_expected_result_fails() {
    let body = map_node("n", "src", "[outputs.out]\notherwise = true", &[("out", "| `id` | `int` | `id` |")])
        + "~~~~toml test\nid = \"t\"\ntarget = \"n\"\n~~~~\n\n#### Input: `t.src`\n\n| id |\n| :--- |\n| 1 |\n\n";
    let d = tempfile::tempdir().unwrap();
    let (ir, _) = build(&(csv_source("src", "a.csv", "id = \"int\"") + &body), d.path(), &[]).unwrap();
    let out = engine::run_pipeline_tests(&ir).await.unwrap();
    assert!(matches!(&out[0].status, engine::TestStatus::Failed(m) if m.contains("no expected result")), "{:?}", out[0].status);
}

/// The amount is text in the file, a number further on, and text again at the end.
#[tokio::test]
async fn a_test_uses_the_column_types_of_the_node_before() {
    let sql = |id: &str, text: &str, from: &str| node(&format!("id = \"{id}\"\ntype = \"transform.sql\"\nsql = \"{text}\"\n[inputs]\nmain = \"{from}\""));
    let case = |target: &str, given: &str, wanted: &str| {
        let table = |v: &str| format!("\"| amount |\\n| :--- |\\n| {v} |\"");
        format!("~~~~toml test\nid = \"t_{target}\"\ntarget = \"{target}\"\ninputs = {{ main = {} }}\nexpect = {{ out = {} }}\n~~~~\n\n", table(given), table(wanted))
    };
    let body = csv_source("src", "a.csv", "amount = \"string\"")
        + &sql("parse", "SELECT CAST(replace(amount, ',', '') AS DECIMAL(18, 2)) AS amount FROM main WHERE $biz_date IS NOT NULL", "src")
        + &sql("twice", "SELECT amount * 2 AS amount FROM main", "parse")
        + &map_node("m", "twice", "[outputs.out]\notherwise = true", &[("out", "| `amount` | `string` | `concat('HKD ', amount)` |")])
        + &sql("short", "SELECT substr(amount, 5) AS amount FROM main", "m.out")
        + &case("parse", "1,234.5", "1234.50")
        + &case("twice", "7", "14.00")
        + &case("m", "7", "HKD 7.00")
        + &case("short", "HKD 7", "7");
    // Only the test of the node that uses the parameter has to give it.
    let body = body.replace("id = \"t_parse\"", "id = \"t_parse\"\nparams = { biz_date = \"2026-12-23\" }");
    let md = HEAD.replace("default = \"2026-12-23\"", "required = true") + &body;
    // The order of the nodes in memory differs from one time to the next.
    for _ in 0..20 {
        let ir = compile_pipeline(&parse_pipe_md(&md).unwrap(), &ProjectDefaults::default()).unwrap();
        for t in engine::run_pipeline_tests(&ir).await.unwrap() {
            assert_eq!(t.status, engine::TestStatus::Passed, "{}", t.id);
        }
    }
}

#[tokio::test]
async fn a_failing_test_tells_what_is_wrong_with_its_sql() {
    let table = "{ out = \"| id |\\n| :--- |\\n| 1 |\" }";
    let body = csv_source("src", "a.csv", "id = \"int\"")
        + &node("id = \"f\"\ntype = \"transform.sql\"\nsql = \"SELECT id FROM main ORDER BY nosuch\"\n[inputs]\nmain = \"src\"")
        + &format!("~~~~toml test\nid = \"t\"\ntarget = \"f\"\ninputs = {}\nexpect = {table}\n~~~~\n", table.replace("out", "main"));
    let d = tempfile::tempdir().unwrap();
    let (ir, _) = build(&body, d.path(), &[]).unwrap();
    let out = engine::run_pipeline_tests(&ir).await.unwrap();
    assert!(matches!(&out[0].status, engine::TestStatus::Failed(m) if m.contains("nosuch")), "{:?}", out[0].status);
    // Elsewhere in the SQL, it is noticed before anything runs.
    for sql in ["SELECT nosuch FROM main", "SELECT id FROM main WHERE nosuch > 0"] {
        let e = build(&body.replace("SELECT id FROM main ORDER BY nosuch", sql), d.path(), &[]).err().map(|e| format!("{e:#}")).unwrap_or_default();
        assert!(e.contains("'f'") && e.contains("the column 'nosuch', which its tables do not have; they have: id"), "{e}");
    }
    let e = build(&body.replace("id = \"int\"", "id = \"int32!\""), d.path(), &[]).err().map(|e| format!("{e:#}")).unwrap_or_default();
    assert!(e.contains("'src'") && e.contains("'id'") && e.contains("timestamp or decimal"), "{e}");
}

// --- Differences put together by kind ---------------------------------------------------------

/// Old and new loans with four causes, and the parts of the totals they explain.
fn loans(rows: usize) -> (String, String) {
    let (mut l, mut c) = ("id,src,status,branch,balance,interest\n".to_string(), "id,src,status,branch,balance,interest\n".to_string());
    for i in 0..rows {
        let (src, status) = (if i % 50 == 7 { "CORE2" } else { "CORE1" }, if i % 40 == 3 { "WRITEOFF" } else if i % 60 == 5 { "CLOSED" } else { "OPEN" });
        let (branch, balance, interest) = (i % 90 + 1, i * 3 + 1, i % 700);
        l += &format!("L{i},{src},{status},{branch:04},{balance}.25,{interest}.10\n");
        if status == "CLOSED" {
            continue;
        }
        let branch = if src == "CORE2" { branch.to_string() } else { format!("{branch:04}") };
        let sign = if status == "WRITEOFF" { "-" } else { "" };
        c += &format!("L{i},{src},{status},{branch},{sign}{balance}.25,{interest}.{}\n", if i % 9 == 0 { "11" } else { "10" });
    }
    (l, c)
}

#[tokio::test]
async fn differences_of_one_kind_are_together_with_what_they_share() {
    let (l, c) = loans(6000);
    let r = parity(&l, &c, &["id"]).await.unwrap();
    let find = |id: &str| r.differences.iter().find(|d| d.kind.id() == id).unwrap_or_else(|| panic!("{id}: {:?}", r.differences));
    let shared = |id: &str| find(id).shared.as_ref().map(|s| format!("{}={} {}", s.column, s.value, s.of));
    assert_eq!(r.differences.len(), 4, "{:?}", r.differences);
    assert_eq!((shared("leading_zeros").unwrap(), find("leading_zeros").rows), ("src=CORE2 120".into(), 120));
    assert_eq!((shared("sign_reversed").unwrap(), find("sign_reversed").rows), ("status=WRITEOFF 150".into(), 150));
    assert_eq!((shared("only_old").unwrap(), find("only_old").rows), ("status=CLOSED 100".into(), 100));
    assert_eq!(shared("last_decimal:0.01"), None, "rows spread over all values have no cause to show");
    // Every part of a difference in the totals belongs to a kind.
    assert_eq!(r.totals.iter().map(|t| t.column.as_str()).collect::<Vec<_>>(), ["balance", "interest"], "codes have no total");
    for t in &r.totals {
        let cents = |s: &str| s.replace('.', "").parse::<i64>().unwrap();
        let parts: i64 = r.differences.iter().flat_map(|d| &d.amounts).filter(|(n, _)| *n == t.column).map(|(_, v)| cents(v)).sum();
        assert_eq!(parts, cents(&t.difference), "{t:?}");
        assert_eq!(cents(&t.new) - cents(&t.old), parts);
        assert_ne!(parts, 0);
    }
    assert_eq!(r.matched_keys - r.different_rows, l.lines().filter(|x| c.contains(&format!("{x}\n"))).count() - 1);
}

#[tokio::test]
async fn a_tolerance_shows_what_it_allowed_in_the_totals() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("l.csv"), "id,amt\n1,10.00\n2,20.00\n").unwrap();
    fs::write(d.path().join("c.csv"), "id,amt\n1,10.01\n2,20.01\n").unwrap();
    let r = verify_parity(&d.path().join("l.csv"), &d.path().join("c.csv"), &["id".into()], "0.01", &HashSet::new()).await.unwrap();
    assert!(r.passed && r.differences.is_empty());
    assert_eq!((r.totals[0].difference.as_str(), r.totals[0].allowed.as_str()), ("0.02", "0.02"));
}

#[tokio::test]
async fn translated_codes_are_named_and_free_text_is_not() {
    let make = |f: &dyn Fn(usize) -> (String, String)| (0..200).map(|i| { let (a, b) = f(i); format!("{i},{a},{b}\n") }).collect::<String>();
    let l = format!("id,code,note\n{}", make(&|i| (["A", "B"][i % 2].into(), format!("x{i}"))));
    let c = format!("id,code,note\n{}", make(&|i| (["01", "02"][i % 2].into(), format!("y{i}"))));
    let r = parity(&l, &c, &["id"]).await.unwrap();
    let got: Vec<_> = r.differences.iter().map(|d| (d.column.clone().unwrap(), d.kind.to_string(), d.rows)).collect();
    assert_eq!(got, [("note".into(), "other values".into(), 200), ("code".into(), "'A' became '01'".to_string(), 100), ("code".into(), "'B' became '02'".into(), 100)]);
}

#[tokio::test]
async fn personal_data_is_not_in_the_kinds() {
    let d = tempfile::tempdir().unwrap();
    let rows = |to: &str| (0..50).map(|i| format!("{i},Chan Tai Man,{to}\n")).collect::<String>();
    fs::write(d.path().join("l.csv"), format!("id,name,phone\n{}", rows("91234567"))).unwrap();
    fs::write(d.path().join("c.csv"), format!("id,name,phone\n{}", rows("61234568"))).unwrap();
    let pii = HashSet::from(["NAME".to_string(), "phone".to_string()]);
    let r = verify_parity(&d.path().join("l.csv"), &d.path().join("c.csv"), &["id".into()], "0", &pii).await.unwrap();
    let all = format!("{:?}", r);
    assert!(!all.contains("91234567") && !all.contains("61234568") && !all.contains("Chan Tai"), "{all}");
    assert_eq!(r.differences.len(), 1);
}

#[tokio::test]
async fn columns_that_are_not_compared_must_exist() {
    let d = tempfile::tempdir().unwrap();
    let (l, c) = (d.path().join("l.csv"), d.path().join("c.csv"));
    fs::write(&l, "ID,bal,ts\n1,5.00,a\n2,6.00,b\n").unwrap();
    fs::write(&c, "id,BAL,loaded\n1,5.00,x\n2,7.00,y\n").unwrap();
    let go = |keys: &'static [&'static str], skip: &'static [&'static str]| {
        let (l, c) = (l.clone(), c.clone());
        async move {
            let text = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
            compare::verify_files(&l, &c, &compare::Ask { keys: &text(keys), skip: &text(skip), ..Default::default() }).await
        }
    };
    let r = go(&["id"], &["TS", "loaded"]).await.unwrap();
    assert_eq!((r.matched_keys, r.compared_columns, r.column_mismatches["bal"]), (2, 1, 1), "{r:?}");
    assert!(r.missing_columns.is_empty() && r.extra_columns.is_empty());
    // A column that only one side has is said, not passed over.
    let r = go(&["id"], &[]).await.unwrap();
    assert_eq!((r.missing_columns, r.extra_columns), (vec!["ts".to_string()], vec!["loaded".to_string()]));
    for (keys, skip, why) in [(&["id"][..], &["x"][..], "neither side"), (&["id"], &["ID"], "cannot be left out"), (&["no"], &[], "missing key column 'no'"), (&[], &["ts"], "the same columns")] {
        let e = format!("{:#}", go(keys, skip).await.unwrap_err());
        assert!(e.contains(why), "{e}");
    }
}
