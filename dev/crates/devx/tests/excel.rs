//! `format = "excel"`. `data/report.xlsx` was made with openpyxl and has what real reports have: a
//! title, blank rows, merged cells, notes at the side, and a formula that was never calculated.

use std::fs;

mod common;
use common::Job;

const REPORT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/data/report.xlsx");
const COLUMNS: &str = "id = \"string! at 編號\"\namt = \"decimal(9, 2) at 金額 (HKD)\"\nd = \"date(yyyyMMdd) at 日期\"\nok = \"boolean at 有效\"\nnote = \"string? at 備註\"\nt = \"timestamp? at 時間\"";

fn report(settings: &str, columns: &str) -> Job {
    Job::new()
        .node("s", "source.file", &format!("uri = '{REPORT}'\n{settings}\n[columns]\n{columns}"))
        .out("w", "s")
}

#[tokio::test]
async fn a_report_is_read_and_bad_rows_are_kept_apart() {
    let j = report("range = \"A3:F\"\non_parse_error = { route_to = \"reject\" }", COLUMNS).out("bad", "s.reject");
    let done = j.run().await.unwrap();
    let good = j.read("w");
    let lines: Vec<&str> = good.lines().collect();
    assert_eq!(lines[1], "1,0.30,2026-12-23,true,甲,2026-12-23T01:02:03,report.xlsx,4");
    assert_eq!(lines[2], "0002,1234.50,2026-12-24,false,,,report.xlsx,5");
    assert_eq!(lines[3..], ["6,6.00,2026-01-02,true,merged,,report.xlsx,10", "7,7.00,2026-01-02,true,,,report.xlsx,11"]);
    let bad = j.read("bad");
    for why in ["7,", "FORMULA_WITHOUT_RESULT:amt", "INVALID_DECIMAL:amt", "INVALID_DATE:d"] {
        assert!(bad.contains(why), "{why}: {bad}");
    }
    assert_eq!(bad.lines().count(), 4, "{bad}");
    assert!(done.warnings.iter().any(|w| w.contains("merged") && w.contains("E10:E11")), "{:?}", done.warnings);
}

#[tokio::test]
async fn reading_says_what_is_wrong() {
    let e = report("range = \"A3\"", COLUMNS).error().await;
    assert!(e.contains("BAD_SOURCE_ROW: report.xlsx row 7: FORMULA_WITHOUT_RESULT"), "{e}");
    for (settings, columns, why) in [
        ("", "id = \"string at 編號\"", "row 1 has no header '編號'; it has: 2026 年 12 月報表"),
        ("sheet = \"x\"", "id = \"string\"", "there is no sheet 'x'; the file has: 交易, hidden"),
        ("range = \"A3:B\"", "d = \"string at 日期\"", "no header '日期'; it has: 編號, 金額 (HKD)"),
        ("range = \"A30\"", "d = \"string\"", "has nothing in this range"),
        ("range = \"3A\"", "d = \"string\"", "must look like"),
        ("has_header = false", "a = \"string at 編號\"", "column letter"),
        ("has_header = false", "a = \"string at A\"\nb = \"string\"", "for every column or for none"),
        ("shet = \"x\"", "d = \"string\"", "unknown setting 'shet'"),
        ("range = \"A4\"\nhas_header = false", "a = \"int at C\"", "DATE_NOT_EXPECTED:a"),
        ("range = \"A9\"\nhas_header = false", "a = \"date at C\"", "NUMBER_IS_NOT_A_DATE:a"),
    ] {
        let e = report(settings, columns).error().await;
        assert!(e.contains(why), "{settings}: {e}");
    }
    let j = report("range = \"A4:D4\"\nhas_header = false", "a = \"int\"\nb = \"string\"\nc = \"string\"");
    j.run().await.unwrap();
    assert_eq!(j.read("w"), "a,b,c\n1,0.3,2026-12-23\n", "without a header the columns go from left to right");
    let old = Job::new().node("s", "source.excel", "uri = \"a.xlsx\"").error().await;
    assert!(old.contains("source.file"), "{old}");
}

const ROWS: (&str, &str) = (
    "id = \"int\"\nname = \"string?\"\namt = \"decimal(15, 2)?\"\nd = \"date?\"\nt = \"timestamp?\"\nok = \"boolean?\"",
    "id,name,amt,d,t,ok\n1,\"=1+1, 陳\n<&> \",-1234567890123.45,1900-03-01,2026-01-02 03:04:05.678,true\n2,,,,,\n3,007,0.10,9999-12-31,1999-12-31 23:59:59.999,false\n",
);

fn write(schema: &str, data: &str, settings: &str) -> Job {
    let j = Job::new().csv("s", schema, data);
    let out = j.path().join("out.xlsx").display().to_string().replace('\\', "/");
    j.node("x", "sink.file", &format!("input = \"s\"\nuri = \"{out}\"\n{settings}"))
}

#[tokio::test]
async fn what_is_written_is_read_back_the_same() {
    let j = write(ROWS.0, ROWS.1, "sheet = \"資料\"");
    j.run().await.unwrap();
    let file = j.path().join("out.xlsx");
    let bytes = fs::read(&file).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(1100));
    j.run().await.unwrap();
    assert!(fs::read(&file).unwrap() == bytes, "the same rows must give the same file");
    let back = Job::new()
        .node("s", "source.file", &format!("uri = \"{}\"\nsheet = \"資料\"\n[columns]\n{}", file.display().to_string().replace('\\', "/"), ROWS.0))
        .out("w", "s");
    back.run().await.unwrap();
    let plain = Job::new().csv("s", ROWS.0, ROWS.1).out("w", "s");
    plain.run().await.unwrap();
    assert_eq!(back.read("w"), plain.read("w"));
}

#[tokio::test]
async fn excel_never_changes_a_value() {
    for (kind, value, why) in [
        ("decimal(20, 2)", "12345678901234.56", "more than the 15 digits"),
        ("int", "1234567890123456", "more than the 15 digits"),
        ("date", "1899-12-31", "outside the dates of Excel"),
        ("timestamp", "2026-01-01 00:00:00.123456", "more precise"),
    ] {
        let e = write(&format!("a = \"{kind}\""), &format!("a\n{value}\n"), "").error().await;
        assert!(e.contains(&format!("row 1, column 'a'")) && e.contains(why), "{value}: {e}");
    }
    let long = "x".repeat(32_768);
    let e = write("a = \"string\"", &format!("a\n{long}\n"), "").error().await;
    assert!(e.contains("longer than the 32767"), "{e}");
    let e = write("a = \"string\"", "a\nx\n", "sheet = \"a/b\"").error().await;
    assert!(e.contains("sheet name"), "{e}");
    let empty = write("a = \"string\"", "a\n", "");
    empty.run().await.unwrap();
    assert!(empty.path().join("out.xlsx").exists());
}

fn write_and_check(assert: &str) -> Job {
    let mut j = write("k = \"string\"\na = \"decimal(9, 2)\"", "k,a\nx,1.00\nx,2.50\ny,3.00\n", "");
    j.body += &format!("~~~~toml test\nid = \"c\"\ntype = \"contract\"\nassert = \"{assert}\"\n~~~~\n\n");
    j
}

#[tokio::test]
async fn a_contract_can_add_up_what_goes_to_excel() {
    write_and_check("s.GROUP_BY(k).SUM(a) == x.GROUP_BY(k).SUM(a)").run().await.unwrap();
    write_and_check("s.COUNT() == x.COUNT()").run().await.unwrap();
    let j = write_and_check("x.GROUP_BY(k).SUM(a) <= 3");
    let e = j.error().await;
    assert!(e.contains("RECONCILIATION_CONTRACT_FAILED") && e.contains("3.50"), "{e}");
    assert!(!j.path().join("out.xlsx").exists());
}

#[test]
fn a_contract_on_excel_with_an_unknown_column_is_found_before_the_run() {
    let e = format!("{:#}", write_and_check("s.GROUP_BY(k).SUM(a) == x.GROUP_BY(k).SUM(b)").build().unwrap_err());
    assert!(e.contains('b') && e.contains("contract"), "{e}");
}

/// A book with a total for each key and the rows behind it.
fn book(more: &str) -> Job {
    let mut j = Job::new().csv("s", "k = \"string\"\na = \"decimal(9, 2)\"", "k,a\nx,1.00\nx,2.50\ny,3.00\n");
    j = j.node("t", "transform.aggregate", "input = \"s\"\ngroup_by = [\"k\"]\n[results]\ntotal = \"sum(a)\"");
    let out = j.path().join("out.xlsx").display().to_string().replace('\\', "/");
    j.node("x", "sink.file", &format!("input = \"t\"\nuri = \"{out}\"\nsheet = \"Total\"\n[more_sheets]\n{more}"))
}

#[tokio::test]
async fn one_file_can_have_several_sheets() {
    let mut j = book("\"明細 1\" = \"s\"\nAgain = \"t\"");
    // Checks are about the first sheet.
    j.body += "~~~~toml test\nid = \"c\"\ntype = \"contract\"\nassert = \"t.COUNT() == x.COUNT()\"\n~~~~\n\n";
    j.run().await.unwrap();
    let file = j.path().join("out.xlsx");
    let bytes = fs::read(&file).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(1100));
    j.run().await.unwrap();
    assert!(fs::read(&file).unwrap() == bytes, "the same rows must give the same file");
    for (sheet, columns, rows) in [
        ("Total", "k = \"string\"\ntotal = \"decimal(19, 2)\"", vec!["k,total", "x,3.50", "y,3.00"]),
        ("明細 1", "k = \"string\"\na = \"decimal(9, 2)\"", vec!["k,a", "x,1.00", "x,2.50", "y,3.00"]),
        ("Again", "k = \"string\"\ntotal = \"decimal(19, 2)\"", vec!["k,total", "x,3.50", "y,3.00"]),
    ] {
        let back = Job::new().node("s", "source.file", &format!("uri = \"{}\"\nsheet = \"{sheet}\"\n[columns]\n{columns}", file.display().to_string().replace('\\', "/"))).out("w", "s");
        back.run().await.unwrap();
        let text = back.read("w");
        let mut got: Vec<&str> = text.lines().collect();
        got[1..].sort_unstable();
        assert_eq!(got, rows, "{sheet}");
    }
}

#[tokio::test]
async fn what_is_wrong_with_a_further_sheet_is_said() {
    for (more, why) in [
        ("total = \"s\"", "two sheets have the name"),
        ("\"a/b\" = \"s\"", "a sheet name"),
        ("Details = \"\"", "one line for each further sheet"),
        ("Details = \"nobody\"", "nobody"),
    ] {
        let e = book(more).error().await;
        assert!(e.contains(why), "{more}: {e}");
    }
    let mut j = Job::new().csv("s", "k = \"string\"", "k\nx\n").csv("long", "n = \"int\"", "n\n1234567890123456\n");
    let out = j.path().join("out.xlsx").display().to_string().replace('\\', "/");
    j = j.node("x", "sink.file", &format!("input = \"s\"\nuri = \"{out}\"\n[more_sheets]\nLong = \"long\""));
    let e = j.error().await;
    assert!(e.contains("sheet 'Long'") && e.contains("row 1, column 'n'"), "{e}");
    assert!(!j.path().join("out.xlsx").exists());
}

#[test]
fn personal_data_on_a_further_sheet_is_known() {
    let mut j = Job::new().csv("s", "k = \"string\"", "k\nx\n").csv("who", "name = \"string pii\"", "name\nAnn\n");
    j = j.node("x", "sink.file", "input = \"s\"\nuri = \"out.xlsx\"\n[more_sheets]\nWho = \"who\"");
    let (ir, _) = j.build().unwrap();
    assert!(ir::analyze_pii_lineage(&ir).columns_for("x").contains("name"));
}

/// A book with these sheets of plain cells; a cell that is a number is one in the file.
fn plain_book(sheets: &[(&str, &[&[&str]])]) -> (tempfile::TempDir, String) {
    let t = tempfile::tempdir().unwrap();
    let mut b = rust_xlsxwriter::Workbook::new();
    for (name, rows) in sheets {
        let page = b.add_worksheet().set_name(*name).unwrap();
        for (r, row) in rows.iter().enumerate() {
            for (c, text) in row.iter().enumerate().filter(|(_, t)| !t.is_empty()) {
                match text.parse::<f64>() {
                    Ok(n) => page.write_number(r as u32, c as u16, n).unwrap(),
                    Err(_) => page.write_string(r as u32, c as u16, *text).unwrap(),
                };
            }
        }
    }
    let file = t.path().join("book.xlsx");
    b.save(&file).unwrap();
    let uri = file.display().to_string().replace('\\', "/");
    (t, uri)
}

fn read_book(uri: &str, settings: &str, columns: &str) -> Job {
    Job::new().node("s", "source.file", &format!("uri = \"{uri}\"\n{settings}\n[columns]\n{columns}")).out("w", "s")
}

#[tokio::test]
async fn sheets_of_one_kind_become_one_table() {
    let (_t, uri) = plain_book(&[
        ("Notes", &[&["read me"]]),
        ("2026-01", &[&["amt", "id"], &["1.5", "a"], &["2", "b"]]),
        ("2026-02", &[&["id", "x", "amt"], &["c", "?", "3"], &["d", "?", "bad"]]),
        ("2026-03", &[]),
    ]);
    let columns = "id = \"string\"\namt = \"decimal(9, 2)\"";
    let reject = "on_parse_error = { route_to = \"reject\" }";
    let j = read_book(&uri, &format!("sheet = \"2026-*\"\n{reject}"), columns).out("bad", "s.reject");
    let done = j.run().await.unwrap();
    assert_eq!(j.read("w"), "id,amt,_source_sheet,_source_file,_source_row\na,1.50,2026-01,book.xlsx,2\nb,2.00,2026-01,book.xlsx,3\nc,3.00,2026-02,book.xlsx,2\n");
    assert!(j.read("bad").contains("book.xlsx [2026-02],3"), "{}", j.read("bad"));
    assert!(done.warnings.iter().any(|w| w.contains("book.xlsx [2026-03]") && w.contains("left out")), "{:?}", done.warnings);

    // The order is the one of the list, and the name can be used like any column.
    let j = read_book(&uri, "sheet = [\"2026-02\", \"2026-01\"]", "id = \"string\"").node("m", "transform.sql", "sql = \"SELECT _source_sheet || id AS k FROM s\"\n[inputs]\ns = \"s\"").out("k", "m");
    j.run().await.unwrap();
    assert_eq!(j.read("w"), "id,_source_sheet\nc,2026-02\nd,2026-02\na,2026-01\nb,2026-01\n");
    assert!(j.read("k").contains("2026-02c"));

    for (sheet, why) in [
        ("\"*\"", "sheet 'Notes': row 1 has no header 'id'; it has: read me"),
        ("\"2025-*\"", "there is no sheet '2025-*'; the file has: Notes, 2026-01"),
        ("[\"2026-01\", \"x\"]", "there is no sheet 'x'"),
        ("[\"2026-03\"]", "has nothing in this range"),
        ("[\"a\", \"a\"]", "a"),
        ("[]", "a list of names"),
        ("3", "a list of names"),
    ] {
        let e = read_book(&uri, &format!("sheet = {sheet}"), columns).error().await;
        assert!(e.contains(why), "{sheet}: {e}");
    }
    let e = read_book(&uri, "sheet = \"*\"", "_source_sheet = \"string\"").error().await;
    assert!(e.contains("_source_sheet"), "{e}");
}

#[tokio::test]
async fn a_table_on_its_side_is_read_by_columns() {
    let (_t, uri) = plain_book(&[
        ("Branches", &[&["Branches of the bank"], &["", "branch no", "001", "002", "", "003"], &["", "name", "Central", "Mong Kok"], &["", "staff", "12", "8", "", "many"], &["", "total", "20"]]),
        ("Old", &[&["branch no", "7"], &["staff", "1"]]),
    ]);
    let columns = "no = \"string at branch no\"\nname = \"string?\"\nstaff = \"int\"";
    let j = read_book(&uri, "sheet = \"Branches\"\nheader = \"left\"\nrange = \"B2:F4\"\non_parse_error = { route_to = \"reject\" }", columns).out("bad", "s.reject");
    j.run().await.unwrap();
    assert_eq!(j.read("w"), "no,name,staff,_source_file,_source_row\n1,Central,12,book.xlsx,3\n2,Mong Kok,8,book.xlsx,4\n");
    let bad = j.read("bad");
    assert!(bad.contains("(column F)") && bad.contains("2=3 | 4=many"), "{bad}");

    let j = read_book(&uri, "sheet = [\"Old\", \"Branches\"]\nheader = \"left\"\nrange = \"A1:D9\"", "staff = \"int\"");
    let e = j.error().await;
    assert!(e.contains("sheet 'Branches': column A has no header 'staff'; it has: Branches of the bank"), "{e}");
    let e = read_book(&uri, "sheet = \"Old\"\nheader = \"left\"\nhas_header = false", "staff = \"int\"").error().await;
    assert!(e.contains("does not go with has_header"), "{e}");
    let e = read_book(&uri, "sheet = \"Old\"\nheader = \"right\"", "staff = \"int\"").error().await;
    assert!(e.contains("header"), "{e}");
}
