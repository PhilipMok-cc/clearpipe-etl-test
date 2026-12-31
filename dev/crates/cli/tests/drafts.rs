//! A file that a person chooses on a page becomes a pipeline that can be run as it is.
use std::fs;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::{json, Value};

mod common;
use common::free_port;

struct Pages(Child, u16);
impl Drop for Pages {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn command(root: &Path, args: &[&str]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_clearpipe"));
    c.args(args).current_dir(root).env("HOME", root).env("CLEARPIPE_HOME", root.join("never"));
    c
}

impl Pages {
    fn open(root: &Path) -> Self {
        let port = free_port();
        let child = command(root, &["ui", "--port", &port.to_string()]).stdout(Stdio::null()).stderr(Stdio::null()).spawn().unwrap();
        let p = Self(child, port);
        let until = Instant::now() + Duration::from_secs(20);
        while ureq::get(&format!("http://127.0.0.1:{port}/api/pipelines")).call().is_err() {
            assert!(Instant::now() < until, "the pages do not answer");
            std::thread::sleep(Duration::from_millis(50));
        }
        p
    }

    fn post(&self, path: &str, body: &[u8]) -> Result<Value, String> {
        let r = ureq::post(&format!("http://127.0.0.1:{}{path}", self.1)).config().http_status_as_error(false).build().send(body).unwrap();
        let ok = r.status() == 200;
        let v: Value = serde_json::from_str(&r.into_body().read_to_string().unwrap()).unwrap();
        if ok { Ok(v) } else { Err(v["error"].as_str().unwrap_or_default().to_string()) }
    }

    fn ask(&self, path: &str, body: Value) -> Result<Value, String> {
        self.post(path, body.to_string().as_bytes())
    }
}

fn good(root: &Path, args: &[&str]) {
    let o = command(root, args).output().unwrap();
    assert!(o.status.success(), "{args:?}: {}{}", String::from_utf8_lossy(&o.stdout), String::from_utf8_lossy(&o.stderr));
}

/// All that has to be right before a pipeline counts as done.
fn runs(root: &Path, name: &str) {
    let file = format!("pipelines/{name}.pipe.md");
    good(root, &["validate", &file]);
    good(root, &["lint", &file]);
    good(root, &["test", &file]);
    good(root, &["run", &file]);
}

fn project() -> tempfile::TempDir {
    let t = tempfile::tempdir().unwrap();
    fs::write(t.path().join("clearpipe.toml"), "name = \"drafts\"\n").unwrap();
    t
}

#[test]
fn a_text_file_becomes_a_format_and_a_pipeline() {
    let t = project();
    let p = Pages::open(t.path());
    let csv = "Order ID,date,amount\nA1,2026-12-01,\"1,234.50\"\nA2,2026-12-02,3.00\n";
    let kept = p.post("/api/file?name=orders_2026-12-28.csv", csv.as_bytes()).unwrap();
    let uri = kept["uri"].as_str().unwrap();
    let seen = p.ask("/api/file/look", json!({ "uri": uri })).unwrap();
    assert_eq!(seen["headings"], json!(["Order ID", "date", "amount"]));
    assert_eq!(seen["sample"][0], json!(["A1", "2026-12-01", "1,234.50"]));
    let new = json!({ "kind": "pipeline", "name": "orders", "sample": uri });
    let made = p.ask("/api/new", new.clone()).unwrap();
    assert_eq!((&made["id"], &made["node"]), (&json!("pipelines/orders.pipe.md"), &json!("src_orders")));
    runs(t.path(), "orders");
    assert_eq!(fs::read_to_string(t.path().join("data/out/orders_20261228.csv")).unwrap(), "order_id,date,amount\nA1,2026-12-01,1234.50\nA2,2026-12-02,3.00\n");
    assert!(p.ask("/api/new", new).unwrap_err().contains("already"));

    // Another separator, and an ending that does not say csv.
    p.post("/api/file?name=rates.txt", b"ccy;rate\nUSD;7.8\nEUR;9\n").unwrap();
    p.ask("/api/new", json!({ "kind": "pipeline", "name": "rates", "sample": "data/in/rates.txt" })).unwrap();
    runs(t.path(), "rates");
    assert_eq!(fs::read_to_string(t.path().join("data/out/rates.csv")).unwrap(), "ccy,rate\nUSD,7.8\nEUR,9.0\n");

    p.post("/api/file?name=a.json", b"[]").unwrap();
    assert!(p.ask("/api/new", json!({ "kind": "pipeline", "name": "a", "sample": "data/in/a.json" })).unwrap_err().contains("JSON"));
    assert!(p.ask("/api/new", json!({ "kind": "pipeline", "name": "a", "sample": "../a.csv" })).unwrap_err().contains("not a file in this project"));
    assert!(!t.path().join("pipelines/a.pipe.md").exists());
}

#[test]
fn the_sheets_that_were_chosen_become_steps() {
    let t = project();
    let mut b = rust_xlsxwriter::Workbook::new();
    let mut sheet = |name: &str, rows: &[&[&str]]| {
        let page = b.add_worksheet().set_name(name).unwrap();
        for (r, row) in rows.iter().enumerate() {
            for (c, text) in row.iter().enumerate() {
                match text.parse::<f64>() {
                    Ok(n) => page.write_number(r as u32, c as u16, n).unwrap(),
                    Err(_) => page.write_string(r as u32, c as u16, *text).unwrap(),
                };
            }
        }
    };
    sheet("1 月", &[&["編號", "金額"], &["a", "1.5"]]);
    sheet("2 月", &[&["編號", "金額"], &["b", "2"], &["c", "3"]]);
    sheet("Branches", &[&["Name", "Central", "Mong Kok"], &["Head", "Ann", "Bo"], &["Rent", "3.5", "2"]]);
    let bytes = b.save_to_buffer().unwrap();
    let p = Pages::open(t.path());
    let uri = p.post("/api/file?name=book.xlsx", &bytes).unwrap()["uri"].clone();
    let seen = p.ask("/api/file/look", json!({ "uri": uri })).unwrap();
    let sheets = seen["sheets"].as_array().unwrap();
    assert_eq!(sheets.iter().map(|s| s["name"].as_str().unwrap()).collect::<Vec<_>>(), ["1 月", "2 月", "Branches"]);
    assert_eq!(sheets.iter().map(|s| s["turned"].as_bool().unwrap()).collect::<Vec<_>>(), [false, false, true]);
    assert_eq!(sheets[2]["left"]["sample"], json!([["Central", "Ann", "3.5"], ["Mong Kok", "Bo", "2"]]));

    let made = p.ask("/api/new", json!({ "kind": "pipeline", "name": "book", "sample": uri, "sheets": [{ "name": "1 月" }, { "name": "Branches", "left": true }] })).unwrap();
    assert_eq!(made["node"], "src_1");
    runs(t.path(), "book");
    let out = |f: &str| fs::read_to_string(t.path().join("data/out").join(f)).unwrap();
    assert_eq!(out("book_1.csv"), "編號,金額\na,1.5\n");
    assert_eq!(out("book_branches.csv"), "name,head,rent\nCentral,Ann,3.5\nMong Kok,Bo,2.0\n");

    p.ask("/api/new", json!({ "kind": "pipeline", "name": "year", "sample": uri, "together": true, "sheets": [{ "name": "1 月" }, { "name": "2 月" }] })).unwrap();
    runs(t.path(), "year");
    assert_eq!(out("year.csv"), "編號,金額,_source_sheet\na,1.5,1 月\nb,2.0,2 月\nc,3.0,2 月\n");
    let e = p.ask("/api/new", json!({ "kind": "pipeline", "name": "x", "sample": uri, "sheets": [] })).unwrap_err();
    assert!(e.contains("at least one sheet"), "{e}");
}
