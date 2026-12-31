//! `source.file` with `format_file`: cleaning, added columns, checks, versions and kinds of records.

use std::fs;

mod common;
use common::Job;
use engine::{peek_pipeline_stage, EngineConfig};

const CUST: &str = "~~~~toml format
name = \"cust_{region}_{biz_date}.csv\"
SETTINGS
~~~~

#### Columns

| column | type | from | clean | check | note |
|---|---|---|---|---|---|
| cust_id | string! | \"Cust No\" | upper(cust_id) | length(cust_id) = 4 | |
| open_date | date(yyyyMMdd)? | | nullif(open_date, '00000000') | open_date <= account_date | |
| balance | decimal(18, 2)! | | replace(balance, ',', '') | balance between -100 and 9999999 | |
| currency | string! | | coalesce(currency, 'HKD') | currency in ('HKD', 'USD') | |
| filler | skip | | | | |
| region | string! | file.region | lower(region) | | |
| account_date | date! | file.biz_date | | | |
| source | string! | 'CBS' | | | not sent |
| pair | string? | cust_id \\|\\| '/' \\|\\| file.name | | | |
";

const HEAD: &str = "Cust No,balance,open_date,currency,filler\n";

/// A job in whose folder `formats/cust.format.md` and the given files are.
fn job(settings: &str, files: &[(&str, &str)]) -> Job {
    let j = Job::new();
    fs::create_dir(j.path().join("formats")).unwrap();
    fs::write(j.path().join("formats/cust.format.md"), CUST.replace("SETTINGS", settings)).unwrap();
    for (name, text) in files {
        fs::write(j.path().join(name), text).unwrap();
    }
    let uri = j.path().join("cust_*.csv").display().to_string().replace('\\', "/");
    j.node("src", "source.file", &format!("uri = \"{uri}\"\nformat_file = \"formats/cust.format.md\""))
}

fn day(rows: &str) -> Vec<(&'static str, String)> {
    vec![("cust_HK_20261226.csv", format!("{HEAD}{rows}"))]
}

fn one(settings: &str, rows: &str) -> Job {
    let files = day(rows);
    job(settings, &[(files[0].0, &files[0].1)]).out("out", "src")
}

#[tokio::test]
async fn cleans_then_converts_and_adds_columns() {
    let j = one("", "ab12,\"1,234.50\",20200101,,x\n CD34 , -5 ,00000000,USD,\n");
    let s = j.run().await.unwrap();
    assert!(s.warnings.is_empty(), "{:?}", s.warnings);
    assert_eq!(
        j.read("out"),
        "cust_id,open_date,balance,currency,region,account_date,source,pair\n\
         AB12,2020-01-01,1234.50,HKD,hk,2026-12-26,CBS,ab12/cust_HK_20261226.csv\n\
         CD34,,-5.00,USD,hk,2026-12-26,CBS,CD34/cust_HK_20261226.csv\n"
    );
}

#[tokio::test]
async fn one_bad_row_stops_the_file_and_all_bad_rows_are_listed() {
    let rows = "ab12,1,20200101,,\nab1,x,20200101,,\nab13,1,20270101,EUR,\n,-101,2020-1-1,,\nab14,1\n";
    let j = one("", rows);
    let e = j.error().await;
    for part in [
        "BAD_SOURCE_ROW: 4 bad rows of 5, so nothing is loaded",
        "cust_HK_20261226.csv row 2: INVALID_DECIMAL:balance; CHECK:cust_id: length(cust_id) = 4",
        "row 3: CHECK:open_date: open_date <= account_date; CHECK:currency: currency in ('HKD', 'USD')",
        "row 4: NULL_NOT_ALLOWED:cust_id; INVALID_DATE:open_date; CHECK:balance",
        "; …. All of them",
        "connect a node to 'src.reject'",
    ] {
        assert!(e.contains(part), "{part}: {e}");
    }
    assert!(!j.path().join("out.csv").exists());
    let kept = fs::read_dir(j.path().join(".clearpipe/rejects/t")).unwrap().next().unwrap().unwrap().path();
    let kept = fs::read_to_string(kept).unwrap();
    assert_eq!(kept.lines().count(), 5);
    assert!(kept.contains("5,\"ab14,1\",\"COLUMN_COUNT_MISMATCH: expected 5, got 2\""), "{kept}");

    let j = one("", rows).out("bad", "src.reject");
    j.run().await.unwrap();
    assert_eq!((j.read("out").lines().count(), j.read("bad").lines().count()), (2, 5));
}

#[tokio::test]
async fn an_expression_that_fails_for_one_row_names_that_row() {
    let j = one("", "ab12,1,20200101,,\nab13,1,20200101,,\n");
    let file = j.path().join("formats/cust.format.md");
    let text = fs::read_to_string(&file).unwrap();
    fs::write(&file, text.replace("replace(balance, ',', '')", "100 / (cast(substr(cust_id, 3) as int) - 13)")).unwrap();
    assert!(j.error().await.contains("1 bad rows of 2, so nothing is loaded. cust_HK_20261226.csv row 2: CLEAN_FAILED:balance"));
}

#[tokio::test]
async fn conditions_about_rows_and_about_the_whole_file() {
    let rows = "ab12,1,20200101,,\nab13,2,20200101,USD,\n";
    let ok = "check = [\"count(*) between 1 and 2\", \"sum(balance) = 3\", \"count(distinct cust_id) = count(*)\", \"currency = 'HKD' or balance > 1\"]";
    let j = one(ok, rows);
    assert!(j.run().await.unwrap().warnings.is_empty());
    let e = one("check = [\"sum(balance) > 3 and count(*) > 1\", \"file.region = 'KLN' or max(balance) < 2\"]", rows).error().await;
    assert!(e.contains("CHECK_FAILED: 'cust_HK_20261226.csv' does not meet the conditions of 'formats/cust.format.md'"), "{e}");
    assert!(e.contains("is 3.00, count(*) is 2); file.region") && e.contains("(here max("), "{e}");
    let e = one("check = [\"currency = 'HKD' and balance = 1\"]", rows).error().await;
    assert!(e.contains("row 2: CHECK: currency = 'HKD' and balance = 1"), "{e}");
    let w = one("warn = [\"count(*) > 5\", \"balance > 1\", \"sum(balance) > 0\"]", rows).run().await.unwrap().warnings;
    assert_eq!(w.len(), 2, "{w:?}");
    assert!(w[0].contains("CHECK_WARNING") && w[0].contains("count(*) is 2") && w[1].contains("1 rows are different"), "{w:?}");
    assert!(one("check = [\"sum(balance)\"]", rows).error().await.contains("must be a condition"));
}

#[tokio::test]
async fn several_files_are_judged_one_by_one() {
    let hk = format!("{HEAD}ab12,1,20200101,,\n");
    let kln = format!("{HEAD}ab13,2,20200101,,\nab14,3,20200101,,\n");
    let files = [("cust_HK_20261226.csv", hk.as_str()), ("cust_KLN_20261226.csv", kln.as_str())];
    let j = job("check = [\"count(*) = 1 or file.region = 'KLN'\"]", &files).out("out", "src");
    j.run().await.unwrap();
    let out = j.read("out");
    let ids: Vec<_> = out.lines().skip(1).map(|l| &l[..4]).collect();
    assert_eq!(ids, ["AB12", "AB13", "AB14"]);
    let e = job("check = [\"count(*) = 1\"]", &files).out("out", "src").error().await;
    assert!(e.contains("'cust_KLN_20261226.csv' does not meet"), "{e}");
}

#[tokio::test]
async fn the_file_must_be_what_the_format_says() {
    let e = job("", &[("cust_HK_20261226.csv", "Cust No,currency,Balances,filler\nab12,,1,\n")]).out("out", "src").error().await;
    assert!(e.contains("MISSING_COLUMN: 'cust_HK_20261226.csv' has no column [open_date, balance]") && e.contains("also has [Balances]"), "{e}");
    let more = "extra,Cust No,balance,open_date,currency\n9,ab12,1,,\n";
    let w = job("", &[("cust_HK_20261226.csv", more)]).out("out", "src").run().await.unwrap().warnings;
    assert!(w.len() == 1 && w[0].contains("they are not loaded: extra"), "{w:?}");
    assert!(job("", &[("cust_x.csv", HEAD)]).out("out", "src").error().await.contains("WRONG_FILE: 'cust_x.csv' does not fit the name"));
    assert!(one("", "").error().await.contains("EMPTY_FILE"));
    one("allow_empty = true", "").run().await.unwrap();
}

#[tokio::test]
async fn regular_expressions_clean_and_check() {
    let with = |from: &str, to: &str| {
        let j = one("check = [\"count(*) filter (where regexp_like(currency, '^U')) = 1\"]", "ab-12,1,,,\nCD.34,2,,USD,\n");
        let file = j.path().join("formats/cust.format.md");
        let text = fs::read_to_string(&file).unwrap();
        assert!(text.contains(from));
        fs::write(&file, text.replace(from, to).replace("upper(cust_id)", r"upper(regexp_replace(cust_id, '[^\p{Han}A-Za-z0-9]', '', 'g'))")).unwrap();
        j
    };
    let j = with("length(cust_id) = 4", r"regexp_like(cust_id, '^(AB\|CD)\d+$')");
    j.run().await.unwrap();
    let ids: Vec<_> = j.read("out").lines().map(|l| l[..4].to_string()).collect();
    assert_eq!(ids, ["cust", "AB12", "CD34"]);
    let j = with("length(cust_id) = 4", r"regexp_like(cust_id, '^AB\d+$')");
    assert!(j.error().await.contains(r"row 2: CHECK:cust_id: regexp_like(cust_id, '^AB\d+$')"));

    // The same letter twice is refused; a value that takes too long says so.
    let j = with("length(cust_id) = 4", r"regexp_like(cust_id, '^(?!.*(.)\1)')").out("bad", "src.reject");
    j.run().await.unwrap();
    assert_eq!(j.read("out").lines().count(), 3);
    let j = with("length(cust_id) = 4", r"NOT regexp_like(repeat('a', 60) \|\| cust_id, '^(a+)+\1$')");
    let e = j.error().await;
    assert!(e.contains("REGEXP_TOO_SLOW:cust_id") && !e.contains("CHECK:cust_id"), "{e}");

    for (to, why) in [
        ("regexp_like(cust_id, '^(AB|CD)$')", r"write \| for a | inside a cell"),
        ("regexp_like(cust_id, '^(AB')", "column 'cust_id', check: the regular expression '^(AB' cannot be used: unclosed group"),
    ] {
        let e = format!("{:#}", with("length(cust_id) = 4", to).build().unwrap_err());
        assert!(e.contains(why), "{why}: {e}");
    }
}

#[tokio::test]
async fn mistakes_in_expressions_are_found_before_a_file_arrives() {
    for (from, to, why) in [
        ("upper(cust_id)", "uper(cust_id)", "column 'cust_id', clean"),
        ("upper(cust_id)", "upper(cust_no)", "cust_no"),
        ("length(cust_id) = 4", "length(cust_id)", "must be a condition"),
        ("length(cust_id) = 4", "count(*) = 4", "looks at the whole file"),
        ("replace(balance, ',', '')", "cast(balance as double) * 0.1", "floating-point"),
        ("upper(cust_id)", "cust_id \\|\\| random()", "gives another value every time"),
    ] {
        let j = one("", "");
        let file = j.path().join("formats/cust.format.md");
        let text = fs::read_to_string(&file).unwrap();
        assert!(text.contains(from));
        fs::write(&file, text.replace(from, to)).unwrap();
        let (ir, _) = j.build().unwrap();
        let e = format!("{:#}", engine::check_env(j.path(), &ir, "dev").unwrap_err());
        assert!(e.contains(why) && e.contains("formats/cust.format.md"), "{why}: {e}");
    }
    let j = one("", "");
    engine::check_env(j.path(), &j.build().unwrap().0, "dev").unwrap();
}

#[tokio::test]
async fn versions_and_a_file_without_header() {
    let format = |file: &str, rows: &str| {
        format!("~~~~toml format\nname = \"acct_{{biz_date}}.txt\"\ndelimiter = \"|\"\nhas_header = false\nencoding = \"big5\"\n~~~~\n#### Columns: \n{file}\n#### Columns\n\n| column | type | from |\n|---|---|---|\n{rows}")
    };
    let j = Job::new();
    fs::create_dir(j.path().join("formats")).unwrap();
    fs::write(j.path().join("formats/a.format.md"), format("", "| id | int! | |\n| gap | skip | |\n| name | string? | |\n| amt | decimal(9, 2)! | |\n")).unwrap();
    fs::write(
        j.path().join("formats/a.20270401.format.md"),
        format("", "| amt | decimal(12, 4)! | |\n| id | int! | |\n| kind | string! | |\n"),
    )
    .unwrap();
    fs::write(j.path().join("acct_20270331.txt"), b"1|x|\xb3\xaf|1.5\n").unwrap();
    fs::write(j.path().join("acct_20270401.txt"), "2.1234|2|K\n").unwrap();
    let uri = j.path().join("acct_*.txt").display().to_string().replace('\\', "/");
    let j = j.node("s", "source.file", &format!("uri = \"{uri}\"\nformat_file = \"formats/a.format.md\"")).out("out", "s");
    j.run().await.unwrap();
    assert_eq!(j.read("out"), "amt,id,kind,name\n1.5000,1,,陳\n2.1234,2,K,\n");
}

const PAY: &str = "~~~~toml format
name = \"pay_{biz_date}.dat\"
format = \"fixed\"
encoding = \"cp037\"
record_length = 14
record_type = \"1:1\"
check = [\"file.biz_date = header.day\", \"sum(detail.amt) > 0\"]
[records.header]
when = \"0\"
[records.detail]
when = \"1\"
[records.trailer]
when = \"9\"
check = [\"n = count(detail)\", \"total = sum(detail.amt)\"]
~~~~

#### Columns: `header`

| column | layout |
|---|---|
| t | skip(1) |
| day | packed(8, 0) |
| f | skip(8) |

#### Columns: `detail`

| column | layout | type | from | clean | check |
|---|---|---|---|---|---|
| t | skip(1) | | | | |
| id | string(4) | string! | | | |
| amt | packed(5, 2) | | | | amt > 0 |
| day | packed(7, 0)? | date(yyyyMMdd)? | | day + 19000000 | day <= header.day2 |
| f | skip(2) | | | | |
| account_date | | date(yyyyMMdd)! | header.day | | |

#### Columns: `trailer`

| column | layout |
|---|---|
| t | skip(1) |
| n | int(4) |
| total | packed(9, 2) |
| f | skip(4) |
";

/// Digits as a packed field, with a plus sign.
fn packed(digits: &str) -> Vec<u8> {
    let d: Vec<u8> = digits.bytes().map(|b| b - b'0').chain([0xC]).collect();
    d.chunks(2).map(|p| p[0] << 4 | p[1]).collect()
}

fn ebcdic(text: &str) -> Vec<u8> {
    text.bytes().map(|b| match b {
        b' ' => 0x40,
        b'0'..=b'9' => 0xF0 + (b - b'0'),
        b'A'..=b'I' => 0xC1 + (b - b'A'),
        b'J'..=b'R' => 0xD1 + (b - b'J'),
        _ => 0xE2 + (b - b'S'),
    }).collect()
}

fn payment(details: &[(&str, &str, &[u8])], total: &str) -> Vec<u8> {
    let mut out = [ebcdic("0"), packed("020261226"), ebcdic("        ")].concat();
    for (id, amt, day) in details {
        out.extend([ebcdic("1"), ebcdic(id), packed(amt), day.to_vec(), ebcdic("  ")].concat());
    }
    out.extend([ebcdic("9"), ebcdic(&format!("{:04}", details.len())), packed(total), ebcdic("    ")].concat());
    out
}

fn pay_job(format: &str, data: Vec<u8>) -> Job {
    let j = Job::new();
    fs::create_dir(j.path().join("formats")).unwrap();
    fs::write(j.path().join("formats/pay.format.md"), format).unwrap();
    fs::write(j.path().join("pay_20261226.dat"), data).unwrap();
    let uri = j.path().join("pay_20261226.dat").display().to_string().replace('\\', "/");
    j.node("src", "source.file", &format!("uri = \"{uri}\"\nformat_file = \"formats/pay.format.md\"")).out("out", "src.detail")
}

#[tokio::test]
async fn packed_dates_header_values_and_trailer_totals() {
    let format = PAY.replace("header.day2", "file.biz_date").replace("\"file.biz_date = header.day\", ", "");
    let day = packed("1261225");
    let good = [("AB1 ", "00150", day.as_slice()), ("AB2 ", "00250", &[0x40; 4])];
    let j = pay_job(&format, payment(&good, "000000400"));
    j.run().await.unwrap();
    assert_eq!(j.read("out"), "id,amt,day,account_date\nAB1,1.50,2026-12-25,2026-12-26\nAB2,2.50,,2026-12-26\n");

    let e = pay_job(&format, payment(&good, "000000401")).error().await;
    assert!(e.contains("total"), "{e}");
    let bad = [("AB1 ", "00000", day.as_slice()), ("    ", "00250", day.as_slice())];
    let e = pay_job(&format, payment(&bad, "000000250")).error().await;
    assert!(e.contains("row 2: CHECK:amt: amt > 0") && e.contains("row 3: NULL_NOT_ALLOWED:id"), "{e}");
    let none = payment(&[], "000000000");
    let e = pay_job(&format, none).error().await;
    assert!(e.contains("sum(detail.amt) > 0") && e.contains("CHECK_FAILED"), "{e}");
}

#[tokio::test]
async fn a_trailer_gives_a_value_to_the_rows_before_it() {
    let format = PAY.replace("header.day2", "file.biz_date").replace("\"file.biz_date = header.day\", ", "").replace(
        "| account_date |",
        "| batch | | decimal(9, 2)! | trailer.total | | batch >= amt |\n| account_date |",
    );
    let day = packed("1261225");
    // Two batches in one file; each row gets the total of its own.
    let one = payment(&[("AB1 ", "00150", day.as_slice()), ("AB2 ", "00250", day.as_slice())], "000000400");
    let two = payment(&[("AB3 ", "00100", day.as_slice())], "000000100");
    let j = pay_job(&format, [one.clone(), two].concat());
    j.run().await.unwrap();
    let out: Vec<String> = j.read("out").lines().skip(1).map(|l| l.split(',').take(4).collect::<Vec<_>>().join(",")).collect();
    assert_eq!(out, ["AB1,1.50,2026-12-25,4.00", "AB2,2.50,2026-12-25,4.00", "AB3,1.00,2026-12-25,1.00"]);
    let e = pay_job(&format, one[..one.len() - 14].to_vec()).error().await;
    assert!(e.contains("NO_HEADER: no 'trailer' record comes after it"), "{e}");
}

#[tokio::test]
async fn a_condition_about_the_header() {
    let day = packed("1261225");
    let good = [("AB1 ", "00150", day.as_slice())];
    let format = PAY.replace("header.day2", "file.biz_date").replace("file.biz_date = header.day", "header.day = 20261226");
    pay_job(&format, payment(&good, "000000150")).run().await.unwrap();
    let e = pay_job(&format.replace("= 20261226", "= 20261225"), payment(&good, "000000150")).error().await;
    assert!(e.contains("row 1: CHECK: header.day = 20261225"), "{e}");
    let e = pay_job(PAY, payment(&good, "000000150")).build().err().map(|e| format!("{e:#}")).unwrap();
    assert!(e.contains("record 'header' has no column 'day2'"), "{e}");
}

#[tokio::test]
async fn personal_data_stays_marked() {
    let j = one("", "ab12,1,20200101,,\n");
    let file = j.path().join("formats/cust.format.md");
    let text = fs::read_to_string(&file).unwrap();
    fs::write(&file, text.replace("| cust_id | string! |", "| cust_id | string! pii |")).unwrap();
    let (ir, resolved) = j.build().unwrap();
    let p = peek_pipeline_stage(&ir, &resolved, &EngineConfig::default(), "src", 10).await.unwrap();
    // `pair` is made from it.
    assert_eq!(p.masked_columns, ["cust_id", "pair"]);
}

#[tokio::test]
async fn a_preview_of_a_file_with_kinds_of_records() {
    let day = packed("1261225");
    let format = PAY.replace("header.day2", "file.biz_date").replace("file.biz_date = header.day", "header.day = 20261226").replace("| id | string(4) | string! |", "| id | string(4) | string! pii |");
    let j = pay_job(&format, payment(&[("AB1 ", "00150", &day), ("AB2 ", "00250", &day)], "000000400"));
    let (ir, resolved) = j.build().unwrap();
    let peek = |target: &'static str| {
        let (ir, resolved) = (&ir, &resolved);
        async move { peek_pipeline_stage(ir, resolved, &EngineConfig::default(), target, 10).await.unwrap() }
    };
    // The node itself has no rows: the output with the most of them is shown, with its personal data covered.
    let p = peek("src").await;
    assert_eq!((p.stage_id.as_str(), p.total_rows), ("src.detail", 2));
    assert_eq!(p.outputs, ["src.header", "src.detail", "src.trailer"]);
    assert_eq!(p.masked_columns, ["id"]);
    assert!(!format!("{:?}", p.rows).contains("AB1"), "{:?}", p.rows);
    let viewer = EngineConfig { personal: engine::Personal::Shape, ..EngineConfig::default() };
    let p = peek_pipeline_stage(&ir, &resolved, &viewer, "src", 10).await.unwrap();
    assert_eq!((p.stage_id.as_str(), p.masked_columns.as_slice()), ("src.detail", ["id".to_string()].as_slice()));
    assert!(!format!("{:?}", p.rows).contains("AB1"), "{:?}", p.rows);
    let p = peek("src.trailer").await;
    assert_eq!((p.stage_id.as_str(), p.total_rows, p.outputs.len()), ("src.trailer", 1, 3));
}

#[tokio::test]
async fn a_preview_offers_the_lines_that_were_rejected() {
    let mut j = one("", "ab12,1,20200101,,\nCD34,x,20200101,,\n").out("bad", "src.reject");
    let file = j.path().join("formats/cust.format.md");
    let text = fs::read_to_string(&file).unwrap();
    fs::write(&file, text.replace("| cust_id | string! |", "| cust_id | string! pii |")).unwrap();
    j.body = j.body.replacen("format_file =", "on_parse_error = { route_to = \"reject\" }\nformat_file =", 1);
    let (ir, resolved) = j.build().unwrap();
    let cfg = EngineConfig { personal: engine::Personal::Shape, ..EngineConfig::default() };
    let p = peek_pipeline_stage(&ir, &resolved, &cfg, "src", 10).await.unwrap();
    assert_eq!((p.stage_id.as_str(), p.total_rows), ("src", 1));
    assert_eq!(p.outputs, ["src", "src.reject"]);
    let p = peek_pipeline_stage(&ir, &resolved, &cfg, "src.reject", 10).await.unwrap();
    assert_eq!(p.outputs, ["src", "src.reject"]);
    assert_eq!(p.total_rows, 1);
    assert!(!format!("{:?}", p.rows).contains("CD34"), "{:?} {:?}", p.columns, p.rows);
}

/// A fixed-width loan file in Big5, with a header, a trailer and a personal column.
#[tokio::test]
async fn a_loan_file_with_three_kinds_of_records_can_be_looked_at() {
    let root = ir::canonical(&std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/loan_file")).unwrap();
    // A test does not run in the folder of the project.
    let data = format!("\"{}/data/", root.display().to_string().replace('\\', "/"));
    let text = fs::read_to_string(root.join("pipelines/load_loans.pipe.md")).unwrap().replace("\"data/", &data);
    let doc = pipemd::parse_pipe_md(&text).unwrap();
    let ir = ir::compile_pipeline(&doc, &ir::ProjectDefaults::load_from_dir(&root).unwrap()).unwrap();
    let day = [("biz_date".to_string(), "2026-10-30".to_string())].into();
    let resolved = ir::resolve_params(&root, &ir.param_sets, &ir.params, "dev", &day, None).unwrap();
    let p = peek_pipeline_stage(&ir, &resolved, &EngineConfig::default(), "src_loan", 1000).await.unwrap();
    assert_eq!((p.stage_id.as_str(), p.total_rows), ("src_loan.loan", 5));
    assert_eq!(p.masked_columns, ["customer_name"]);
    let name = p.columns.iter().position(|c| c == "customer_name").unwrap();
    assert!(p.rows.iter().all(|r| r[name].contains("***")), "{:?}", p.rows[0]);
}

/// The result of a `toml test` for the node `src`.
async fn tested(j: &mut Job, test: &str, tables: String) -> String {
    let len = j.body.len();
    j.body += &format!("~~~~toml test\nid = \"t\"\ntarget = \"src\"\n{test}\n~~~~\n{tables}");
    let built = j.build();
    j.body.truncate(len);
    format!("{:?}", engine::testing::run_pipeline_tests(&built.unwrap().0).await.unwrap()[0].status)
}

#[tokio::test]
async fn a_test_gives_raw_rows_and_expects_clean_ones() {
    let table = |name: &str, text: &str| format!("\n#### {name}\n\n{text}\n");
    let rows = "| Cust No | balance | open_date | currency |\n|---|---|---|---|\n| ab12 | 1,234.5 | 20200101 | |\n| ab1 | x | | |";
    let clean = "| cust_id | balance | open_date | currency | region |\n|---|---|---|---|---|\n| AB12 | 1234.50 | 2020-01-01 | HKD | hk |";
    let bad = "| _source_row | _reject_reason |\n|---|---|\n| 2 | INVALID_DECIMAL:balance; CHECK:cust_id: length(cust_id) = 4 |";
    let mut j = one("check = [\"count(*) > 1000\"]", "");
    let file = "file = \"cust_HK_20261226.csv\"\nmatch_mode = \"subset\"";
    let all = table("Input: `t.main`", rows) + &table("Expect: `t.out`", clean);
    assert_eq!(tested(&mut j, file, all.clone() + &table("Expect: `t.reject`", bad)).await, "Passed");
    assert!(tested(&mut j, file, all.clone()).await.contains("row 2 of the input is a bad row: INVALID_DECIMAL:balance"));
    assert!(tested(&mut j, "", all.clone()).await.contains("a name like 'cust_{region}_{biz_date}.csv'"));
    assert!(tested(&mut j, file, all.replace("| currency |", "| curency |")).await.contains("the input has a column 'curency'"));
    assert!(tested(&mut j, file, all.replace("1234.50", "1234.51") + &table("Expect: `t.reject`", bad)).await.contains("1234.51"));

    let mut j = pay_job(&PAY.replace("header.day2", "file.biz_date").replace("\"file.biz_date = header.day\", ", ""), Vec::new());
    let tables = table("Input: `t.header`", "| day |\n|---|\n| 20261226 |")
        + &table("Input: `t.detail`", "| id | amt | day |\n|---|---|---|\n| AB1 | 1.50 | 1261225 |")
        + &table("Expect: `t.detail`", "| id | amt | day | account_date |\n|---|---|---|---|\n| AB1 | 1.50 | 2026-12-25 | 2026-12-26 |");
    assert_eq!(tested(&mut j, "file = \"pay_20261226.dat\"", tables).await, "Passed");

    // A CSV file with a header line, whose date goes to the rows: both tables have the text of the file.
    let format = "~~~~toml format\nname = \"p_{biz_date}.csv\"\nrecord_type = \"column 1\"\n[records.header]\nwhen = \"H\"\n[records.detail]\nwhen = \"D\"\n~~~~\n\n\
        #### Columns: `header`\n\n| column | type |\n|---|---|\n| kind | skip |\n| day | date(ddMMyyyy)! |\n| at | timestamp(yyyyMMddHHmmss)? |\n\n\
        #### Columns: `detail`\n\n| column | type | from |\n|---|---|---|\n| kind | skip | |\n| id | string! | |\n| day | date! | header.day |\n| at | timestamp? | header.at |\n";
    let mut j = pay_job(format, Vec::new());
    let tables = |day: &str| {
        table("Input: `t.header`", &format!("| day | at |\n|---|---|\n| {day} | 20261226093000 |"))
            + &table("Input: `t.detail`", "| id |\n|---|\n| A |")
            + &table("Expect: `t.detail`", "| id | day | at |\n|---|---|---|\n| A | 2026-12-26 | 2026-12-26 09:30:00 |")
    };
    assert_eq!(tested(&mut j, "file = \"p_20261226.csv\"", tables("26122026")).await, "Passed");
    assert!(tested(&mut j, "file = \"p_20261226.csv\"", tables("20261226")).await.contains("INVALID_DATE:day"));
}

#[tokio::test]
async fn one_pipeline_loads_several_formats() {
    let mut j = one("", "ab12,1,20200101,,\n");
    j.body = j.body.replace("formats/cust.format.md", "formats/${param.format}.format.md");
    let write = |name: &str, text: &str| fs::write(j.path().join("formats").join(name), text).unwrap();
    write("fx.format.md", "~~~~toml format\nname = \"fx_{biz_date}.csv\"\n~~~~\n\n#### Columns\n\n| column | type |\n|---|---|\n| ccy | string! |\n| rate | decimal(9, 4)! |\n");
    fs::write(j.path().join("fx_20261226.csv"), "ccy,rate\nUSD,7.8\n").unwrap();
    let go = |j: &Job, format: &str, file: &str| {
        let text = j.body.replace("cust_*.csv", file);
        let head = "~~~~toml pipeline\nid = \"t\"\n[params]\nformat = { type = \"string\" }\n~~~~\n\n";
        let doc = pipemd::parse_pipe_md(&format!("{head}{text}")).unwrap();
        let ir = ir::compile_pipeline(&doc, &ir::ProjectDefaults { root: j.path().to_path_buf(), ..Default::default() }).unwrap();
        engine::check_formats(&ir).unwrap();
        let given = [("format".to_string(), format.to_string())].into();
        let resolved = ir::resolve_params(j.path(), &ir.param_sets, &ir.params, "dev", &given, None).unwrap();
        (ir, resolved)
    };
    let (ir, resolved) = go(&j, "fx", "fx_*.csv");
    engine::run_pipeline(&ir, &resolved).await.unwrap();
    assert_eq!(j.read("out"), "ccy,rate\nUSD,7.8000\n");
    let (ir, resolved) = go(&j, "cust", "cust_*.csv");
    engine::run_pipeline(&ir, &resolved).await.unwrap();
    assert!(j.read("out").contains("\nAB12,2020-01-01,"));
    let (ir, resolved) = go(&j, "none", "cust_*.csv");
    let e = format!("{:#}", engine::run_pipeline(&ir, &resolved).await.unwrap_err());
    assert!(e.contains("cannot find the format file 'formats/none.format.md'"), "{e}");
    let (ir, resolved) = go(&j, "../formats/cust", "cust_*.csv");
    assert!(engine::run_pipeline(&ir, &resolved).await.is_err());

    // Every format is checked beforehand, also those that no default names.
    write("wrong.format.md", "~~~~toml format\n~~~~\n\n#### Columns\n\n| column | type | clean |\n|---|---|---|\n| a | string | upper(b) |\n");
    let e = format!("{:#}", engine::check_formats(&ir).unwrap_err());
    assert!(e.contains("formats/wrong.format.md") && e.contains("column 'a', clean"), "{e}");
    j.body = j.body.replace("${param.format}", "${env.format}");
    assert!(format!("{:#}", j.build().unwrap_err()).contains("can only have parameters"));
}

#[test]
fn a_folder_of_formats_finds_the_one_for_a_file() {
    use ir::format::{Fit, FormatFolder};
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join("formats")).unwrap();
    let write = |file: &str, name: &str, rows: &str| {
        let text = format!("~~~~toml format\n{name}\n~~~~\n\n#### Columns\n\n| column | type | clean |\n|---|---|---|\n{rows}\n");
        fs::write(dir.path().join("formats").join(file), text).unwrap();
    };
    write("cust.format.md", "name = \"cust_{region}_{biz_date}.csv\"", "| a | int | |");
    write("cust.20270401.format.md", "name = \"customer_{region}_{biz_date}.csv\"", "| a | int | |");
    write("fx.format.md", "name = \"fx_{biz_date:yyMMdd}.csv\"", "| a | int | |");
    write("plain.format.md", "", "| a | int | upper(b) |");
    let defaults = ir::ProjectDefaults { root: dir.path().to_path_buf(), ..Default::default() };
    let f = FormatFolder::load("formats/", &defaults).unwrap();
    assert_eq!(f.formats.keys().collect::<Vec<_>>(), ["cust", "fx", "plain"]);
    assert_eq!(f.find("cust_HK_20261226.csv"), Fit::One("cust"));
    assert_eq!(f.find("customer_HK_20270401.csv"), Fit::One("cust"));
    assert_eq!(f.find("fx_261226.csv"), Fit::One("fx"));
    assert_eq!(f.find("fx_269926.csv"), Fit::None);
    assert!(f.clashes().is_empty());

    write("hk.format.md", "name = \"cust_HK_{biz_date}.csv\"", "| a | int | |");
    write("broken.format.md", "nam = \"x\"", "| a | int | |");
    let f = FormatFolder::load("formats", &defaults).unwrap();
    assert_eq!(f.find("cust_HK_20261226.csv"), Fit::Several(vec!["cust", "hk"]));
    assert_eq!(f.find("cust_KLN_20261226.csv"), Fit::One("cust"));
    let (good, wrong) = engine::check_format_folder("formats", &defaults).unwrap();
    let wrong: Vec<String> = wrong.into_iter().map(|(n, e)| format!("{n}: {e:#}")).collect();
    assert_eq!(good, ["fx"]);
    assert_eq!(wrong.len(), 3, "{wrong:?}");
    assert!(wrong[0].starts_with("plain: ") && wrong[1].starts_with("cust, hk: they all fit 'cust_HK_19700101.csv'") && wrong[2].contains("unknown setting 'nam'"), "{wrong:?}");
}

#[test]
fn a_copybook_becomes_a_format_file() {
    let cpy = "01 CUST-REC.\n 05 CUST-NO PIC X(10).\n 05 STATUS PIC X.\n  88 ACTIVE VALUE 'A'.\n  88 GONE VALUES 'C' 'X'.\n \
         05 OPEN-DATE PIC 9(8).\n 05 AMT PIC S9(9)V99 COMP-3 OCCURS 2.\n 05 GRADE PIC 99.\n  88 LOW VALUES 1 THRU 5.\n \
         05 FLAG PIC X.\n  88 VIP VALUE 'Y'.\n 05 FLAG-N REDEFINES FLAG PIC 9 BLANK WHEN ZERO.\n 05 FILLER PIC X(4).\n";
    let d = devx::format_draft::from_copybook(cpy, "CUST.cpy", "cust").unwrap();
    let rows: Vec<_> = d.records[0].columns.iter().map(|c| format!("{}|{}|{}|{}", c.column, c.layout, c.check, c.note)).collect();
    assert_eq!(
        rows,
        [
            "cust_no|string(10)||",
            "status|string(1)|status in ('A', 'C', 'X')|A = active; C, X = gone",
            "open_date|int(8) unsigned||looks like a date",
            "amt_1|packed(11, 2)||",
            "amt_2|packed(11, 2)||",
            "grade|int(2) unsigned|grade between 1 and 5|1 to 5 = low",
            "flag|string(1)||Y = vip",
            "flag_n|int(1) unsigned at 34?||same position as flag",
            "filler|skip(4)||",
        ]
    );
    assert!(d.render().contains("record_length = 38\n"), "{}", d.render());
    // A new copybook keeps what people wrote.
    let old = d.render().replace("| cust_no   | string(10)             |       |", "| cust_no | string(10) | upper(cust_no) |");
    assert!(old.contains("upper(cust_no)"), "{old}");
    let newer = devx::format_draft::from_copybook(&cpy.replace("PIC X(10)", "PIC X(12)").replace(" 05 GRADE PIC 99.\n  88 LOW VALUES 1 THRU 5.\n", " 05 EMAIL PIC X(9).\n"), "CUST.cpy", "cust").unwrap();
    let v = devx::format_draft::new_version(&old, &newer).unwrap().unwrap();
    assert_eq!(v.changes, ["cust_no: string(10) becomes string(12)", "new column email (string(9))", "column grade is gone", "record_length: 38 becomes 47"]);
    assert!(v.text.contains("| string(12)") && v.text.contains("upper(cust_no)") && v.text.contains("flag_n") && v.text.contains("at 43?"), "{}", v.text);
    assert!(devx::format_draft::new_version(&v.text, &newer).unwrap().is_none());
}

#[test]
fn several_records_in_a_copybook_are_told_apart() {
    let cpy = "01 H.\n 05 T PIC X VALUE 'H'.\n 05 D PIC 9(8).\n01 R.\n 05 T PIC X VALUE 'R'.\n 05 V PIC X(8).\n";
    let d = devx::format_draft::from_copybook(cpy, "a", "a").unwrap();
    assert!(d.render().contains("record_type = \"1:1\"\n\n[records.h]\nwhen = \"H\"\n\n[records.r]\nwhen = \"R\"\n"), "{}", d.render());
    let d = devx::format_draft::from_copybook(&cpy.replace(" VALUE 'R'", ""), "a", "a").unwrap();
    assert!(d.remarks.iter().any(|r| r.contains("how to tell the records apart")), "{:?}", d.remarks);
}

#[tokio::test]
async fn a_sample_becomes_a_format_file_that_reads_it() {
    let j = Job::new();
    let text = "Cust No,Name,Open Date,Balance,Rate,Active,Changed,Day,客戶 類別\n\
         0001,\"a,b\",20200101,\"1,234.50\",0.125,true,2026-12-22 10:00:01,31/12/2026,甲\n0002,,00000000,-3.5,2,FALSE,,01/02/2026,乙\n";
    let file = j.path().join("cust_HK_20261222.csv");
    fs::write(&file, text).unwrap();
    let d = devx::format_draft::from_csv(&file, "cust").unwrap();
    let rows: Vec<_> = d.records[0].columns.iter().map(|c| format!("{}|{}|{}|{}", c.column, c.kind, c.from, c.clean)).collect();
    assert_eq!(
        rows,
        [
            "cust_no|string!|\"Cust No\"|",
            "name|string?||",
            "open_date|date(yyyyMMdd)?|\"Open Date\"|nullif(open_date, '00000000')",
            "balance|decimal(18, 2)!||replace(balance, ',', '')",
            "rate|decimal(18, 3)!||",
            "active|bool!||",
            "changed|timestamp?||",
            "day|date(dd/MM/yyyy)!||",
            "客戶_類別|string!|\"客戶 類別\"|",
        ]
    );
    fs::create_dir(j.path().join("formats")).unwrap();
    fs::write(j.path().join("formats/cust.format.md"), d.render()).unwrap();
    let defaults = ir::ProjectDefaults { root: j.path().to_path_buf(), ..Default::default() };
    let how = engine::TrialOptions { samples: 1, bad_rows: 9, day: None };
    let t = engine::try_format(j.path(), &defaults, &file, "formats/cust.format.md", &how).await.unwrap();
    assert_eq!((t.rows, t.bad, t.samples.len(), t.problem.as_ref()), (2, 0, 1, None));
    let after = t.samples[0].after.as_ref().unwrap();
    assert!(t.samples[0].before.contains(&("open_date".into(), "20200101".into())) && after.contains(&("open_date".into(), "2020-01-01".into())), "{t:?}");
    let open = &t.outputs[0].columns[2];
    assert_eq!((open.empty, open.least.as_str()), (1, "2020-01-01"));

    // Bad rows are listed with their reasons, and personal data is hidden.
    let secret = d.render().replacen("| string? ", "| string? pii ", 1);
    assert!(secret.contains("pii"), "{secret}");
    fs::write(j.path().join("formats/cust.format.md"), secret).unwrap();
    fs::write(&file, text.replace("20200101", "2020x")).unwrap();
    let t = engine::try_format(j.path(), &defaults, &file, "formats/cust.format.md", &how).await.unwrap();
    assert_eq!((t.bad, &t.reasons[..], t.bad_rows[0].0.as_str()), (1, &[("INVALID_DATE:open_date".to_string(), 1)][..], "1"));
    assert!(t.samples[0].before.contains(&("name".into(), "***".into())), "{:?}", t.samples);
}

#[test]
fn a_sample_says_how_it_is_written() {
    let dir = tempfile::tempdir().unwrap();
    let draft = |name: &str, bytes: &[u8]| {
        fs::write(dir.path().join(name), bytes).unwrap();
        devx::format_draft::from_csv(&dir.path().join(name), "x")
    };
    let big5 = encoding_rs::BIG5.encode("代號|名稱\n1|陳大文\n2|李小明\n").0.into_owned();
    let d = draft("a.txt", &big5).unwrap();
    assert_eq!(d.settings, ["name = \"a.txt\"", "encoding = \"big5\"", "delimiter = \"|\""]);
    let d = draft("b.csv", b"1\t20260102\n2\t20260103\n").unwrap();
    assert_eq!(d.settings[1..], ["delimiter = \"\\t\"", "has_header = false"]);
    assert_eq!(d.records[0].columns[1].kind, "date(yyyyMMdd)!");
    let e = draft("c.dat", b"A\0\x01\n").unwrap_err().to_string();
    assert!(e.contains("give its copybook"), "{e}");
}

const PIECES: &str = "~~~~toml format
name = \"NAME\"
SETTINGS
~~~~

#### Columns

| column | type | from |
|---|---|---|
| id | string! | |
| amt | int64! | |
| part | string! | file.part |
";

/// A job that reads `uri` in a folder with a format for pieces and the given files.
fn pieces(name: &str, settings: &str, uri: &str, files: &[(&str, &str)]) -> Job {
    let j = Job::new();
    fs::create_dir(j.path().join("formats")).unwrap();
    fs::write(j.path().join("formats/cust.format.md"), PIECES.replace("NAME", name).replace("SETTINGS", settings)).unwrap();
    for (name, text) in files {
        fs::write(j.path().join(name), text).unwrap();
    }
    let uri = j.path().join(uri).display().to_string().replace('\\', "/");
    j.node("src", "source.file", &format!("uri = \"{uri}\"\nformat_file = \"formats/cust.format.md\"")).out("out", "src")
}

#[tokio::test]
async fn pieces_are_loaded_as_one_file_or_not_at_all() {
    const NAME: &str = "cust_{biz_date}_{part}.csv";
    let hk = ("cust_20261226_HK.csv", "id,amt\na,1\n");
    let kln = ("cust_20261226_KLN.csv", "id,amt\n");
    let nt = ("cust_20261226_NT.csv", "id,amt\nb,2\nc,3\n");
    let old = ("cust_20261225_HK.csv", "id,amt\nz,9\n");
    let named = "parts = [\"HK\", \"KLN\", \"NT\"]\ncheck = [\"count(*) = 3\", \"sum(amt) = 6\"]";
    // One piece stands for all; other days do not matter. A piece without rows is fine.
    for uri in ["cust_20261226_*.csv", "cust_20261226_NT.csv"] {
        let j = pieces(NAME, named, uri, &[hk, kln, nt, old]);
        j.run().await.unwrap();
        assert_eq!(j.read("out"), "id,amt,part\na,1,HK\nb,2,NT\nc,3,NT\n");
    }
    let e = pieces(NAME, named, "cust_*.csv", &[hk, kln, nt, old]).error().await;
    assert!(e.contains("INCOMPLETE_FILE: 'cust_20261225_*.csv'") && e.contains("missing: KLN, NT"), "{e}");
    let e = pieces(NAME, named, "cust_*.csv", &[hk, nt]).error().await;
    assert!(e.contains("missing: KLN"), "{e}");
    let e = pieces(NAME, &named.replace("= 6", "= 7"), "cust_*.csv", &[hk, kln, nt]).error().await;
    assert!(e.contains("'cust_20261226_*.csv' does not meet") && e.contains("sum(amt) is 6"), "{e}");
    let e = pieces(NAME, "parts = 3", "cust_*.csv", &[hk, kln, ("cust_20261226_NT.csv", "id,amt\nb,x\n")]).error().await;
    assert!(e.contains("BAD_SOURCE_ROW: 1 bad rows of 2"), "{e}");
    let e = pieces(NAME, "parts = 2", "cust_*.csv", &[hk, kln, nt]).error().await;
    assert!(e.contains("WRONG_FILE: there should be 2 pieces, but there are 3: HK, KLN, NT"), "{e}");
    let e = pieces(NAME, "parts = [\"HK\", \"KLN\"]", "cust_*.csv", &[hk, kln, nt]).error().await;
    assert!(e.contains("is piece 'NT', which is not in parts"), "{e}");
    let e = pieces(NAME, "parts = 2", "cust_*", &[hk, kln, ("cust_20261226_HK.csv.gz", "")]).error().await;
    assert!(e.contains("are both piece 'HK'"), "{e}");
    // The last file says that all have been sent.
    let e = pieces(NAME, "parts = \"done\"", "cust_*.csv", &[hk, nt]).error().await;
    assert!(e.contains("missing: cust_20261226.done"), "{e}");
    pieces(NAME, "parts = \"done\"", "cust_*.csv", &[hk, nt, ("cust_20261226.done", "")]).run().await.unwrap();
}

#[tokio::test]
async fn the_name_may_say_how_many_pieces_there_are() {
    const NAME: &str = "cust_{biz_date}_{part}of{total}.csv";
    let set = "parts = \"file.total\"\ncheck = [\"count(*) = 2 * cast(file.total as int)\"]";
    let all: Vec<(String, String)> = (1..=3).map(|i| (format!("cust_20261226_{i}of3.csv"), format!("id,amt\na{i},1\nb{i},1\n"))).collect();
    let all: Vec<(&str, &str)> = all.iter().map(|(n, t)| (n.as_str(), t.as_str())).collect();
    pieces(NAME, set, "cust_20261226_2of3.csv", &all).run().await.unwrap();
    let e = pieces(NAME, set, "cust_*.csv", &[all[0], all[2]]).error().await;
    assert!(e.contains("missing: 2"), "{e}");
}

#[tokio::test]
async fn mistakes_about_pieces_are_found_before_a_file_arrives() {
    for (name, set, why) in [
        ("cust_{part}.csv", "", "{part} in 'name' needs 'parts'"),
        ("cust_{id}.csv", "parts = 3", "write {part} in 'name'"),
        ("cust_{part}.csv", "parts = 1", "2 or more"),
        ("cust_{part}.csv", "parts = \"all\"", "\"done\""),
        ("cust_{part}.csv", "parts = \"file.total\"", "write {total} in 'name' too"),
        ("cust_{part}.csv", "parts = [\"A\", \"A\"]", "'A' twice"),
    ] {
        let e = pieces(name, set, "cust_*.csv", &[("cust_1.csv", "id,amt\na,1\n"), ("cust_2.csv", "id,amt\na,1\n")]).error().await;
        assert!(e.contains(why), "{set}: {e}");
    }
    let j = pieces("cust_{part}.csv", "parts = 2\ncheck = [\"count(*) = cast(file.part as int)\"]", "cust_*.csv", &[]);
    let e = format!("{:#}", engine::check_env(j.path(), &j.build().unwrap().0, "dev").unwrap_err());
    assert!(e.contains("judged for all pieces together"), "{e}");
}

/// A CSV job with the columns `id` and `branch`, a table of codes and shared functions.
fn coded(clean: &str, settings: &str, codes: &str, rows: &str) -> Job {
    let j = Job::new();
    for d in ["formats", "codes"] {
        fs::create_dir(j.path().join(d)).unwrap();
    }
    fs::write(j.path().join("codes/branch.csv"), codes).unwrap();
    fs::write(
        j.path().join("formats/common.md"),
        "# 共用\n\n~~~~toml fn\nname = \"clean_id\"\nparams = [{ name = \"x\", type = \"string\" }]\nreturns = \"string\"\nbody = \"upper(replace(x, '-', ''))\"\n~~~~\n\n\
         ~~~~toml fn\nname = \"good_id\"\nparams = [{ name = \"x\", type = \"string\" }]\nreturns = \"boolean\"\nbody = \"length(clean_id(x)) = 3\"\n~~~~\n",
    )
    .unwrap();
    let format = format!(
        "~~~~toml format\n{settings}\n~~~~\n\n#### Columns\n\n| column | type | clean | check |\n|---|---|---|---|\n\
         | id | string! | clean_id(id) | good_id(id) |\n| branch | string? | {clean} | |\n"
    );
    fs::write(j.path().join("formats/a.format.md"), format).unwrap();
    fs::write(j.path().join("a.csv"), format!("id,branch\n{rows}")).unwrap();
    let uri = j.path().join("a.csv").display().to_string().replace('\\', "/");
    j.node("src", "source.file", &format!("uri = \"{uri}\"\nformat_file = \"formats/a.format.md\"")).out("out", "src")
}

const CODES: &str = "\u{feff}old,new,note\n01,101,\n02, 102 ,moved\n01,101,again\n";

#[tokio::test]
async fn codes_come_from_a_table_and_functions_are_shared() {
    let j = coded("code('branch', branch)", "", CODES, "a-1b,01\nc2d,02\ne3f,\n");
    j.run().await.unwrap();
    assert_eq!(j.read("out"), "id,branch\nA1B,101\nC2D,102\nE3F,\n");
    let e = coded("code('branch', branch)", "", CODES, "a1b,01\nc2d,77\n").error().await;
    assert!(e.contains("1 bad rows of 2") && e.contains("CODE_NOT_FOUND codes/branch.csv:branch"), "{e}");
    let j = coded("code('branch', branch, '999')", "", CODES, "a1b,01\nc2d,77\n");
    j.run().await.unwrap();
    assert_eq!(j.read("out"), "id,branch\nA1B,101\nC2D,999\n");
    // A check is shown as it was written.
    let e = coded("branch", "", CODES, "a1bc,01\n").error().await;
    assert!(e.contains("CHECK:id: good_id(id)"), "{e}");
}

#[tokio::test]
async fn mistakes_in_codes_are_found_before_a_file_arrives() {
    for (clean, settings, codes, why) in [
        ("code('brunch', branch)", "", CODES, "there is no 'codes/brunch.csv'"),
        ("code('../x', branch)", "", CODES, "only letters, digits"),
        ("code(branch, branch)", "", CODES, "name of the table as a text"),
        ("code('branch', branch)", "", "old,new\n01,1\n01,2\n", "line 3: '01' is there twice"),
        ("code('branch', branch)", "", "old,new\n01,\n", "line 2: it needs an old code and a new one"),
        ("code('branch', branch)", "", "old,new\n", "no codes below its header"),
        ("branch", "check = [\"count(distinct code('branch', branch)) > 1\"]", CODES, "cannot be used in a condition about the whole file"),
        ("clean_id(branch, 1)", "", CODES, "clean_id"),
    ] {
        let j = coded(clean, settings, codes, "a1b,01\n");
        let e = match j.build() {
            Ok((ir, _)) => format!("{:#}", engine::check_env(j.path(), &ir, "dev").unwrap_err()),
            Err(e) => format!("{e:#}"),
        };
        assert!(e.contains(why), "{why}: {e}");
    }
}

/// Take away the files that are there, and put another one.
fn send(j: &Job, file: &str, rows: usize, balance: &str) {
    for f in fs::read_dir(j.path()).unwrap().flatten() {
        if f.file_name().to_string_lossy().starts_with("cust_") {
            fs::remove_file(f.path()).unwrap();
        }
    }
    fs::write(j.path().join(file), format!("{HEAD}{}", format!("ab12,{balance},20200101,,\n").repeat(rows))).unwrap();
}

#[tokio::test]
async fn a_load_is_compared_with_the_one_before() {
    let set = "check = [\"count(*) >= 0.7 * last.count\", \"count(*) > 0\"]\nwarn = [\"sum(balance) <= 1.5 * last.sum(balance)\"]";
    let j = job(set, &[]).out("out", "src");
    send(&j, "cust_HK_20261222.csv", 10, "1.5");
    let w = j.run().await.unwrap().warnings;
    assert!(w.len() == 1 && w[0].contains("no earlier load to compare with") && w[0].contains("last.count"), "{w:?}");
    // Another region has no earlier load.
    send(&j, "cust_KLN_20261223.csv", 2, "1.5");
    assert_eq!(j.run().await.unwrap().warnings.len(), 1);
    // A load that fails is not compared with later.
    send(&j, "cust_HK_20261223.csv", 6, "1.5");
    let e = j.error().await;
    assert!(e.contains("count(*) >= 0.7 * last.count (here count(*) is 6, last.count is 10)"), "{e}");
    send(&j, "cust_HK_20261224.csv", 7, "4");
    let w = j.run().await.unwrap().warnings;
    assert!(w.len() == 1 && w[0].contains("sum(balance) is 28.00, last.sum(balance) is 15.00"), "{w:?}");
    // A correction is compared with the day before it, not with what it corrects.
    send(&j, "cust_HK_20261224.csv", 20, "1");
    assert_eq!(j.run().await.unwrap().warnings.len(), 0);
    send(&j, "cust_HK_20261225.csv", 13, "1");
    assert!(j.error().await.contains("last.count is 20"));
}

#[tokio::test]
async fn a_load_without_its_bad_rows_is_not_compared_with_later() {
    let j = job("check = [\"count(*) >= 0.7 * last.count\", \"count(*) >= 2\"]", &[]).out("out", "src").out("bad", "src.reject");
    send(&j, "cust_HK_20261222.csv", 10, "1.5");
    let at = j.path().join("cust_HK_20261222.csv");
    fs::write(&at, fs::read_to_string(&at).unwrap() + "ab12,much,20200101,,\n").unwrap();
    j.run().await.unwrap();
    assert_eq!(j.read("bad").lines().count(), 2, "{}", j.read("bad"));
    send(&j, "cust_HK_20261223.csv", 3, "1.5");
    let w = j.run().await.unwrap().warnings;
    assert!(w.iter().any(|w| w.contains("no earlier load to compare with")), "{w:?}");
    // The rows that are loaded still have to be enough.
    send(&j, "cust_HK_20261224.csv", 1, "1.5");
    let at = j.path().join("cust_HK_20261224.csv");
    fs::write(&at, fs::read_to_string(&at).unwrap() + "ab12,much,20200101,,\n").unwrap();
    assert!(j.error().await.contains("count(*) >= 2 (here count(*) is 1"));
}

#[tokio::test]
async fn mistakes_about_the_load_before_are_found_early() {
    for (set, why) in [
        ("check = [\"count(*) > last.sum(nothing)\"]", "nothing"),
        ("check = [\"count(*) > last.balance\"]", "write last.count or a total such as last.sum(balance)"),
    ] {
        let j = one(set, "");
        let e = match j.build() {
            Ok((ir, _)) => format!("{:#}", engine::check_env(j.path(), &ir, "dev").unwrap_err()),
            Err(e) => format!("{e:#}"),
        };
        assert!(e.contains(why), "{set}: {e}");
    }
}

const LINES: &str = "~~~~toml format
name = \"pay_{biz_date}.csv\"
skip_lines = 2
record_type = \"column 1\"
check = [\"file.biz_date = head.day\", \"sum(row.amt) < 100\"]

[records.head]
when = \"H\"

[records.row]
when = [\"D\", \"E\"]

[records.end]
when = \"T\"
check = [\"n = count(row)\", \"total = sum(row.amt)\"]
~~~~

#### Columns: `head`

| column | type |
|---|---|
| kind | skip |
| day | date(yyyyMMdd)! |

#### Columns: `row`

| column | type | from | check |
|---|---|---|---|
| kind | skip | | |
| id | string! | | |
| amt | decimal(9, 2)! | | amt > 0 |
| day | date! | head.day | |
| batch_total | decimal(9, 2)! | end.total | batch_total >= amt |

#### Columns: `end`

| column | type |
|---|---|
| kind | skip |
| n | int! |
| total | decimal(11, 2)! |
";

fn lines(text: &str) -> Job {
    let j = Job::new();
    fs::create_dir(j.path().join("formats")).unwrap();
    fs::write(j.path().join("formats/pay.format.md"), LINES).unwrap();
    fs::write(j.path().join("pay_20261226.csv"), text).unwrap();
    let uri = j.path().join("pay_20261226.csv").display().to_string().replace('\\', "/");
    j.node("src", "source.file", &format!("uri = \"{uri}\"\nformat_file = \"formats/pay.format.md\"")).out("out", "src.row")
}

#[tokio::test]
async fn a_csv_file_with_several_kinds_of_lines() {
    let good = "Payments of today\n\"page 1\nH,20261226\nD,a1,1.50\nE,\"a,2\",\"1,000.5\",,\nT,2,1002.00,,\n";
    let good = good.replace("1,000.5", "10.5").replace("1002.00", "12.0");
    let j = lines(&good);
    j.run().await.unwrap();
    assert_eq!(j.read("out"), "id,amt,day,batch_total\na1,1.50,2026-12-26,12.00\n\"a,2\",10.50,2026-12-26,12.00\n");
    for (from, to, why) in [
        ("T,2,12.0", "T,3,12.0", "TRAILER_COUNT_MISMATCH: end.n says 3, but count(row) is 2"),
        ("T,2,12.0", "T,2,12.01", "TRAILER_TOTAL_MISMATCH: end.total says 12.01, but sum(row.amt) is 12.00"),
        ("T,2,12.0,,\n", "", "TRAILER_MISSING"),
        ("T,2,", "X,2,", "TRAILER_MISSING"),
        ("D,a1,1.50", "D,a1", "BAD_SOURCE_ROW: 1 bad rows, so nothing is loaded. pay_20261226.csv row 2: COLUMN_COUNT_MISMATCH: 'row' has 3 columns, got 2"),
        ("D,a1,1.50\n", "Q,1\nD,a1,1.50\n", "UNKNOWN_RECORD_TYPE: 'Q'"),
        ("H,20261226", "H,20261225", "row 1: CHECK: file.biz_date = head.day"),
        ("D,a1,1.50", "D,a1,x", "BAD_SOURCE_ROW"),
    ] {
        assert!(good.contains(from));
        let e = lines(&good.replace(from, to)).error().await;
        assert!(e.contains(why), "{why}: {e}");
    }
}

#[tokio::test]
async fn lines_before_the_header() {
    let text = format!("Report\n\n{HEAD}ab12,1,20200101,,\n");
    let j = job("skip_lines = 2", &[("cust_HK_20261226.csv", &text)]).out("out", "src");
    j.run().await.unwrap();
    assert_eq!(j.read("out").lines().count(), 2);
    let e = job("skip_lines = 9", &[("cust_HK_20261226.csv", &text)]).out("out", "src").error().await;
    assert!(e.contains("MISSING_COLUMN"), "{e}");
}

const ORDERS: &str = "~~~~toml format
format = \"fixed\"
SETTINGS
check = [\"sum(item_count) = 3\", \"count(*) = 3\"]
~~~~

#### Columns

| column | layout | type | from | check | note |
|---|---|---|---|---|---|
| order_no | string(4) | | | | |
| item_count | COUNT | | | | |
| items | list(item_count, 5) | | | | output is JSON |
| items.sku | string(3) | | | | |
| items.gap | skip(1) | | | | |
| items.amt | AMOUNT | | | | |
| status | string(2) | | | status in ('OK', 'NG') | |
| source | | string! | 'POS' | | |
";

/// `binary`: with a two-byte count and packed amounts.
fn orders(settings: &str, binary: bool, data: &[u8], rows: &str) -> Job {
    let j = Job::new();
    fs::create_dir(j.path().join("formats")).unwrap();
    let (count, amount) = if binary { ("binary(4)", "packed(5, 2)") } else { ("int(2)", "decimal(4, 2) width 5") };
    let text = ORDERS.replace("SETTINGS", settings).replace("COUNT", count).replace("AMOUNT", amount);
    fs::write(j.path().join("formats/o.format.md"), text).unwrap();
    fs::write(j.path().join("o.dat"), data).unwrap();
    let uri = j.path().join("o.dat").display().to_string().replace('\\', "/");
    j.node("src", "source.file", &format!("uri = \"{uri}\"\nformat_file = \"formats/o.format.md\"\n{rows}")).out("out", "src")
}

const ORDERS_JSON: &str = r#"order_no,item_count,items,status,source
A001,2,"[{""sku"":""X01"",""amt"":""1.50""},{""sku"":""X 2"",""amt"":""2.25""}]",OK,POS
A002,0,[],OK,POS
A003,1,"[{""sku"":null,""amt"":""0.00""}]",NG,POS
"#;
const ORDERS_ROWS: &str = "order_no,item_count,sku,amt,status,source\nA001,2,X01,1.50,OK,POS\nA001,2,X 2,2.25,OK,POS\nA003,1,,0.00,NG,POS\n";

#[tokio::test]
async fn as_many_items_as_a_column_says_become_json_or_rows() {
    let text = b"A00102X01  1.50X 2  2.25OK\nA00200OK   \nA00301     0.00NG";
    let j = orders("", false, text, "");
    assert!(j.run().await.unwrap().warnings.is_empty());
    assert_eq!(j.read("out"), ORDERS_JSON);
    let j = orders("", false, text, "rows = \"items\"");
    j.run().await.unwrap();
    assert_eq!(j.read("out"), ORDERS_ROWS);

    let sku = |s: &str| ebcdic(s);
    let records = [
        [ebcdic("A001"), vec![0, 2], sku("X01 "), packed("00150"), sku("X 2 "), packed("00225"), ebcdic("OK")].concat(),
        [ebcdic("A002"), vec![0, 0], ebcdic("OK")].concat(),
        [ebcdic("A003"), vec![0, 1], sku("    "), packed("00000"), ebcdic("NG")].concat(),
    ];
    let each = |f: &dyn Fn(&Vec<u8>) -> Vec<u8>| records.iter().flat_map(f).collect::<Vec<u8>>();
    let filled_up = each(&|r| [&r[..], &vec![0x40; 43 - r.len()]].concat());
    for (settings, data) in [
        ("record_end = \"length\"", each(&|r| [&[0, r.len() as u8 + 4, 0, 0], &r[..]].concat())),
        ("record_end = \"none\"", records.concat()),
        ("", records.concat()),
        ("", each(&|r| [&r[..], &[0x15]].concat())),
        ("record_end = \"newline\"", each(&|r| [&r[..], &[0x25]].concat())),
        ("record_length = 43", filled_up),
    ] {
        let settings = format!("encoding = \"cp037\"\n{settings}");
        let j = orders(&settings, true, &data, "");
        j.run().await.unwrap_or_else(|e| panic!("{settings}: {e:#}"));
        assert_eq!(j.read("out"), ORDERS_JSON, "{settings}");
        let j = orders(&settings, true, &data, "rows = \"items\"");
        j.run().await.unwrap();
        assert_eq!(j.read("out"), ORDERS_ROWS, "{settings}");
    }
    // Without a length before each record, a wrong number loses every record after it.
    let mut wrong = records.concat();
    wrong[5] = 9;
    let e = orders("encoding = \"cp037\"", true, &wrong, "").error().await;
    assert!(e.contains("record 1: WRONG_COUNT: item_count is 9, but 'items' has 0 to 5 items; without its length"), "{e}");
}

#[tokio::test]
async fn a_record_that_does_not_fit_its_number_of_items_is_a_bad_row() {
    let lines = "A00103X01  1.50OK\nA00201X01  1.50X02  1.00OK\nA00306OK\nA00401X01  1,50OK\nA00502X01  1.50\n";
    let e = orders("", false, lines.as_bytes(), "rows = \"items\"").error().await;
    for part in [
        "5 bad rows of 5",
        "row 1: RECORD_TOO_SHORT: with its number of items it takes 35 bytes, got 17, so 'items' is incomplete",
        "row 2: RECORD_TOO_LONG: with its number of items it takes 17 bytes, got 26",
        "row 3: WRONG_COUNT: item_count is 6, but 'items' has 0 to 5 items",
    ] {
        assert!(e.contains(part), "{part}: {e}");
    }
    let read = |rows: &str| orders("", false, b"", rows);
    let e = read("rows = \"item\"").error().await;
    assert!(e.contains("rows = \"item\": 'formats/o.format.md' has no column list(…) with this name"), "{e}");
}

#[tokio::test]
async fn occurs_depending_on_in_a_copybook_becomes_a_list() {
    let cpy = "01 ORDER-REC.\n 05 ORDER-NO PIC X(4).\n 05 ITEM-COUNT PIC S9(4) COMP.\n 05 ITEMS OCCURS 1 TO 5 TIMES DEPENDING ON ITEM-COUNT.\n  \
         10 SKU PIC X(3).\n  10 FILLER PIC X.\n  10 AMT PIC S9(3)V99 COMP-3.\n 05 STATUS PIC XX.\n";
    let d = devx::format_draft::from_copybook(cpy, "ORDER.cpy", "o").unwrap();
    let rows: Vec<_> = d.records[0].columns.iter().map(|c| format!("{}|{}|{}|{}", c.column, c.layout, c.check, c.note)).collect();
    assert_eq!(
        rows,
        [
            "order_no|string(4)||",
            "item_count|binary(4)|item_count between 1 and 5|",
            "items|list(item_count, 5)||the output is JSON",
            "items.sku|string(3)||",
            "items.filler|skip(1)||",
            "items.amt|packed(5, 2)||",
            "status|string(2)||",
        ]
    );
    let text = d.render();
    assert!(text.contains("# record_length = 43 ") && d.remarks.iter().any(|r| r.contains("rows = \"items\"")), "{text}");
    let data = [ebcdic("A001"), vec![0, 1], ebcdic("X01 "), packed("00150"), ebcdic("OK")].concat();
    let j = orders("", true, &data, "rows = \"items\"");
    fs::write(j.path().join("formats/o.format.md"), &text).unwrap();
    j.run().await.unwrap();
    assert_eq!(j.read("out"), "order_no,item_count,sku,amt,status\nA001,1,X01,1.50,OK\n");
    for (bad, why) in [
        (cpy.replace("ON ITEM-COUNT", "ON N"), "no whole number 'n' before it"),
        (cpy.replace("DEPENDING ON ITEM-COUNT", ""), "needs DEPENDING ON"),
        (cpy.replace("PIC X(3)", "OCCURS 1 TO 2 DEPENDING ON ITEM-COUNT PIC X(3)"), "'sku'"),
    ] {
        let e = format!("{:#}", devx::format_draft::from_copybook(&bad, "a", "a").unwrap_err());
        assert!(e.contains(why), "{e}");
    }
}

#[tokio::test]
async fn items_of_one_kind_of_record_become_rows() {
    let j = Job::new();
    fs::create_dir(j.path().join("formats")).unwrap();
    let format = "~~~~toml format\nformat = \"fixed\"\nrecord_type = \"1:1\"\n[records.header]\nwhen = \"H\"\n[records.detail]\nwhen = \"D\"\n~~~~\n\n\
        #### Columns: `header`\n\n| column | layout |\n|---|---|\n| t | skip(1) |\n| day | date(yyyyMMdd) |\n\n\
        #### Columns: `detail`\n\n| column | layout | type | from |\n|---|---|---|---|\n| t | skip(1) | | |\n| n | int(1) | | |\n| code | string(2) | | |\n\
        | items | list(n, 3) | | |\n| items.code | string(1) | | |\n| items.qty | int(2) | | |\n| day | | date | header.day |\n";
    fs::write(j.path().join("formats/a.format.md"), format).unwrap();
    fs::write(j.path().join("a.dat"), "H20261226\nD2AAx01y02\nD1BBz03\n").unwrap();
    let uri = j.path().join("a.dat").display().to_string().replace('\\', "/");
    let j = j.node("src", "source.file", &format!("uri = \"{uri}\"\nformat_file = \"formats/a.format.md\"\nrows = \"detail.items\"")).out("out", "src.detail");
    j.run().await.unwrap();
    assert_eq!(j.read("out"), "n,code,items_code,qty,day\n2,AA,x,1,2026-12-26\n2,AA,y,2,2026-12-26\n1,BB,z,3,2026-12-26\n");
}

const LOG: &str = "~~~~toml format
name = \"log_{biz_date}.csv\"
~~~~

#### Columns

| column | type | from | clean | check |
|---|---|---|---|---|
| id | int! | | | |
| payload | string? pii | | | |
| name | string? | json_get(payload, 'customer/name') | upper(name) | |
| amt | decimal(18, 2)? | | json_get(amt, 'total') | amt > 0 |
| who | string? | mask_pii(json_get(payload, 'customer/name')) | | |
| ccy | string? | \"amt\" | json_get(ccy, 'ccy') | |
";

/// Bad rows with their reasons, and columns made from personal data that nobody marked.
#[tokio::test]
async fn values_are_taken_out_of_json_while_cleaning() {
    let j = Job::new();
    fs::create_dir(j.path().join("formats")).unwrap();
    fs::write(j.path().join("formats/log.format.md"), LOG).unwrap();
    let rows = "id,payload,amt\n\
        1,\"{\"\"customer\"\": {\"\"name\"\": \"\"Chan\"\"}}\",\"{\"\"total\"\": 1.50, \"\"ccy\"\": \"\"HKD\"\"}\"\n\
        2,,\n\
        3,,\"{\"\"total\"\": 1.505}\"\n\
        4,,\"{\"\"total\"\": 1\"\n\
        5,\"{\"\"customer\"\": {\"\"name\"\": {}}}\",\n\
        6,,\"{\"\"total\"\": [1, 2]}\"\n";
    fs::write(j.path().join("log_20261226.csv"), rows).unwrap();
    let uri = j.path().join("log_*.csv").display().to_string().replace('\\', "/");
    let j = j.node("src", "source.file", &format!("uri = \"{uri}\"\nformat_file = \"formats/log.format.md\"\non_parse_error = {{ route_to = \"reject\" }}"));
    let j = j.out("o", "src").out("bad", "src.reject");
    j.run().await.unwrap();
    let good = j.read("o");
    assert!(good.starts_with("id,payload,name,amt,who,ccy\n1,") && good.contains(",CHAN,1.50,") && good.contains(",HKD\n2,,,,,\n"), "{good}");
    assert_eq!(good.lines().count(), 3);
    let bad = j.read("bad");
    for why in ["INVALID_DECIMAL:amt", "JSON_PARSE_ERROR:amt", "NOT_A_SINGLE_VALUE:name", "SEVERAL_VALUES:amt"] {
        assert!(bad.contains(why), "{why}: {bad}");
    }
    let (ir, _) = j.build().unwrap();
    let personal = ir::analyze_pii_lineage(&ir).columns_for("src");
    let mut personal: Vec<_> = personal.iter().map(String::as_str).collect();
    personal.sort();
    assert_eq!(personal, ["name", "payload"]);

    let wrong = LOG.replace("'customer/name') | upper", "'customer[0]') | upper");
    fs::write(j.path().join("formats/log.format.md"), wrong).unwrap();
    let e = format!("{:#}", j.build().unwrap_err());
    assert!(e.contains("column 'name', from: the path of json_get"), "{e}");
}

#[tokio::test]
async fn text_can_be_kept_as_it_is_written() {
    let row = "k001, 1 ,20260101, USD ,x\n";
    let e = one("keep_text = true", row).error().await;
    assert!(e.contains("CHECK:currency"), "{e}");
    one("", row).run().await.unwrap();
    // Kinds of lines, and a value that another kind gives.
    for (setting, want) in [("", "id,note,day,n\n1,,a,5\n2,,a,\n3,x,a,7\n"), ("keep_text = true", "id,note,day,n\n1,NULL, a ,5\n2,  , a ,\n3, x , a ,7\n")] {
        let j = Job::new();
        fs::create_dir(j.path().join("formats")).unwrap();
        fs::write(
            j.path().join("formats/pay.format.md"),
            format!(
                "~~~~toml format\nname = \"pay.csv\"\nrecord_type = \"column 1\"\n{setting}\n[records.header]\nwhen = \"H\"\n[records.detail]\nwhen = \"D\"\n~~~~\n\n\
                 #### Columns: `header`\n\n| column | type | from | clean | check | note |\n|---|---|---|---|---|---|\n| k | skip | | | | |\n| day | string! | | | | |\n\n\
                 #### Columns: `detail`\n\n| column | type | from | clean | check | note |\n|---|---|---|---|---|---|\n| k | skip | | | | |\n| id | int! | | | | |\n| note | string? | | | | |\n| n | int? | | | | |\n| day | string! | header.day | | | |\n"
            ),
        )
        .unwrap();
        fs::write(j.path().join("pay.csv"), "H, a \nD, 1 ,NULL, 5\nD,2,  ,NULL\nD,3, x ,7\n").unwrap();
        let uri = j.path().join("pay.csv").display().to_string().replace('\\', "/");
        let j = j.node("src", "source.file", &format!("uri = \"{uri}\"\nformat_file = \"formats/pay.format.md\""))
            .node("q", "transform.sql", "sql = \"SELECT id, note, day, n FROM x ORDER BY id\"\n[inputs]\nx = \"src.detail\"")
            .out("o", "q");
        j.run().await.unwrap();
        assert_eq!(j.read("o"), want, "{setting}");
    }
}

#[tokio::test]
async fn a_double_can_be_cleaned_and_checked() {
    let run = |kind: &'static str, clean: &'static str| {
        let j = Job::new();
        fs::create_dir(j.path().join("formats")).unwrap();
        fs::write(
            j.path().join("formats/pd.format.md"),
            format!(
                "~~~~toml format\nname = \"pd.csv\"\n~~~~\n\n#### Columns\n\n| column | type | from | clean | check | note |\n|---|---|---|---|---|---|\n\
                 | id | int! | | | | |\n| pd | {kind} | | {clean} | pd between 0 and 1 | |\n"
            ),
        )
        .unwrap();
        fs::write(j.path().join("pd.csv"), "id,pd\n1,12.5\n2,1.5e-8\n").unwrap();
        let uri = j.path().join("pd.csv").display().to_string().replace('\\', "/");
        j.node("src", "source.file", &format!("uri = \"{uri}\"\nformat_file = \"formats/pd.format.md\"")).out("o", "src")
    };
    let j = run("double!", "cast(pd as double) / 100");
    assert_eq!(ir::lint_pipeline(&j.build().unwrap().0), []);
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "id,pd\n1,0.125\n2,1.5e-10\n");
    let e = run("double!", "").error().await;
    assert!(e.contains("row 1: CHECK:pd"), "{e}");
    let e = run("double!", "case when pd like '%e%' then fail('no exponents, please') else 0.5 end").error().await;
    assert!(e.contains("row 2: STOPPED_BY_RULE:pd: no exponents, please") && !e.contains("row 1"), "{e}");
    let e = run("decimal(9, 4)!", "cast(pd as double) / 100").error().await;
    assert!(e.contains("becomes a floating-point number"), "{e}");
}
