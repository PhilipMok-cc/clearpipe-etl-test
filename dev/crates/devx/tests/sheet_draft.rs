//! What is drafted for a sheet must also read that sheet.

use devx::sheet_draft::{both, draft, SheetDraft};
use serde_json::Value;

mod common;
use common::Job;

type Rows<'a> = &'a [&'a [&'a str]];

fn book(sheets: &[(&str, Rows)]) -> (tempfile::TempDir, std::path::PathBuf) {
    let t = tempfile::tempdir().unwrap();
    let mut b = rust_xlsxwriter::Workbook::new();
    let day = rust_xlsxwriter::Format::new().set_num_format("yyyy-mm-dd");
    for (name, rows) in sheets {
        let page = b.add_worksheet().set_name(*name).unwrap();
        for (r, row) in rows.iter().enumerate() {
            for (c, text) in row.iter().enumerate().filter(|(_, t)| !t.is_empty()) {
                let (r, c) = (r as u32, c as u16);
                if let Ok(n) = text.parse::<f64>() {
                    page.write_number(r, c, n).unwrap();
                } else if let Ok(d) = rust_xlsxwriter::ExcelDateTime::parse_from_str(text) {
                    page.write_datetime_with_format(r, c, d, &day).unwrap();
                } else {
                    page.write_string(r, c, *text).unwrap();
                }
            }
        }
    }
    let file = t.path().join("book.xlsx");
    b.save(&file).unwrap();
    (t, file)
}

/// The rows that the draft reads.
async fn read(file: &std::path::Path, sheet: &str, d: &SheetDraft) -> String {
    let mut text = format!("uri = \"{}\"\nsheet = {sheet}\n", file.display().to_string().replace('\\', "/"));
    let of = |v: &Value| v.to_string();
    for (k, v) in d.settings.iter().filter(|(k, _)| *k != "columns") {
        text += &format!("{k} = {}\n", of(v));
    }
    text += "[columns]\n";
    for (k, v) in d.settings["columns"].as_object().unwrap() {
        text += &format!("\"{k}\" = {}\n", of(v));
    }
    let j = Job::new().node("s", "source.file", &text).out("w", "s");
    j.run().await.unwrap_or_else(|e| panic!("{e:#}\n{text}"));
    j.read("w")
}

#[tokio::test]
async fn a_table_is_found_below_titles_and_beside_notes() {
    let (_t, file) = book(&[(
        "交易",
        &[&["Report of December"], &[], &["", "Txn No", "金額", "Date", "Note"], &["", "1", "1.5", "2026-12-01", "x"], &["", "2", "20", "2026-12-02", "", "", "by Ann"]],
    )]);
    let sheets = connectors::look_at_sheets(&file, &[]).unwrap();
    let (top, _, turned) = both(&sheets[0]);
    let top = top.unwrap();
    assert!(!turned);
    assert_eq!(top.settings["range"], "B3:E");
    assert_eq!(top.settings["columns"], serde_json::json!({ "txn_no": "string! at Txn No", "金額": "decimal(18, 1)!", "date": "date! at Date", "note": "string? at Note" }));
    assert_eq!(top.headings, ["Txn No", "金額", "Date", "Note"]);
    assert_eq!(top.sample[1], ["2", "20", "2026-12-02", ""]);
    assert_eq!(read(&file, "\"交易\"", &top).await, "txn_no,金額,date,note\n1,1.5,2026-12-01,x\n2,20.0,2026-12-02,\n");
}

#[tokio::test]
async fn which_way_a_table_lies_is_guessed_and_both_ways_can_be_read() {
    let (_t, file) = book(&[
        ("Side", &[&["Branches"], &["Branch no", "001", "002", "003"], &["Name", "Central", "Mong Kok", "Sha Tin"], &["Staff", "12", "8", "9"], &["Opened", "2001-02-03", "2002-02-03", "2003-02-03"]]),
        ("Cross", &[&["Name", "Jan", "Feb"], &["A", "1", "2"], &["B", "3", "4"], &["C", "3", "4"]]),
        ("Years", &[&["Name", "2025", "2026"], &["A", "1", "2"], &["B", "3", "4"]]),
        ("Words", &[&["Code", "Text"], &["A", "one"], &["B", "two"]]),
        ("Empty", &[]),
    ]);
    let all = connectors::look_at_sheets(&file, &[]).unwrap();
    let turned: Vec<bool> = all.iter().map(|s| both(s).2).collect();
    assert_eq!(turned, [true, false, false, false, false]);
    let side = both(&all[0]).1.unwrap();
    assert_eq!((&side.settings["header"], &side.settings["range"]), (&"left".into(), &"A2:5".into()));
    assert_eq!(read(&file, "\"Side\"", &side).await, "branch_no,name,staff,opened\n1,Central,12,2001-02-03\n2,Mong Kok,8,2002-02-03\n3,Sha Tin,9,2003-02-03\n");
    assert_eq!(read(&file, "\"Cross\"", &both(&all[1]).0.unwrap()).await, "name,jan,feb\nA,1,2\nB,3,4\nC,3,4\n");
    assert_eq!(read(&file, "\"Cross\"", &both(&all[1]).1.unwrap()).await, "name,a,b,c\nJan,1,3,3\nFeb,2,4,4\n");
    assert_eq!(read(&file, "\"Years\"", &both(&all[2]).0.unwrap()).await, "name,c_2025,c_2026\nA,1,2\nB,3,4\n");
    let empty = both(&all[4]);
    assert!(empty.0.is_none() && empty.1.is_none());
}

#[tokio::test]
async fn names_that_are_missing_or_there_twice_are_read_by_letter() {
    let (_t, file) = book(&[("a", &[&["Id", "Amt", "Amt", ""], &["x", "1", "2", "3"]]), ("b", &[&["7", "1.25"], &["8", "2"]])]);
    let all = connectors::look_at_sheets(&file, &[]).unwrap();
    let a = both(&all[0]).0.unwrap();
    assert_eq!(a.settings["has_header"], false);
    assert!(a.remarks.iter().any(|r| r.contains("Column D")), "{:?}", a.remarks);
    assert_eq!(read(&file, "\"a\"", &a).await, "id,amt,amt_2\nx,1,2\n");
    let b = both(&all[1]).0.unwrap();
    assert_eq!(read(&file, "\"b\"", &b).await, "col_1,col_2\n7,1.25\n8,2.00\n");
}

#[tokio::test]
async fn sheets_of_one_kind_are_drafted_together() {
    let (_t, file) = book(&[
        ("Jan", &[&["Id", "Amt"], &["a", "1"]]),
        ("Feb", &[&["Amt", "Id"], &["2.25", "b"], &["", "c"]]),
        ("Other", &[&["Id", "Name"], &["a", "x"]]),
    ]);
    let all = connectors::look_at_sheets(&file, &["Jan".to_string(), "Feb".to_string()]).unwrap();
    let d = draft(&all, false).unwrap();
    assert_eq!(d.settings["columns"], serde_json::json!({ "id": "string! at Id", "amt": "decimal(18, 2)? at Amt" }));
    assert_eq!(read(&file, "[\"Jan\", \"Feb\"]", &d).await, "id,amt,_source_sheet\na,1.00,Jan\nb,2.25,Feb\nc,,Feb\n");
    let all = connectors::look_at_sheets(&file, &[]).unwrap();
    assert!(draft(&all, false).unwrap_err().to_string().contains("'Jan' and 'Other'"));
}
