//! The overview of what is in a file or a source, and the checks that somebody takes from it.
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

fn project() -> tempfile::TempDir {
    let t = tempfile::tempdir().unwrap();
    fs::write(t.path().join("clearpipe.toml"), "name = \"overview\"\n").unwrap();
    fs::create_dir_all(t.path().join("data/in")).unwrap();
    t
}

fn fails(root: &Path, args: &[&str]) -> String {
    let o = command(root, args).output().unwrap();
    assert!(!o.status.success(), "{args:?} did not fail");
    String::from_utf8_lossy(&o.stderr).into_owned()
}

fn look(root: &Path, args: &[&str]) -> Value {
    let o = command(root, &[&["overview", "--json"], args].concat()).output().unwrap();
    assert!(o.status.success(), "{args:?}: {}", String::from_utf8_lossy(&o.stderr));
    serde_json::from_slice(&o.stdout).unwrap()
}

fn column<'a>(o: &'a Value, name: &str) -> &'a Value {
    o["columns"].as_array().unwrap().iter().find(|c| c["name"] == name).unwrap_or_else(|| panic!("no column {name}: {o}"))
}

fn checks(o: &Value, name: &str) -> Vec<(String, bool, u64)> {
    column(o, name)["checks"].as_array().unwrap().iter().map(|k| (k["rule"].as_str().unwrap().to_string(), k["unique"].as_bool().unwrap(), k["fails"].as_u64().unwrap())).collect()
}

/// 400 rows: one key twice, 5 hkd, 2 amounts below 0, a date for "no date", one branch missing.
fn trades(good: bool) -> String {
    let mut out = "txn_id,currency,amount,post_date,end_date,branch\n".to_string();
    for i in 0..400 {
        let bad = |n: usize| !good && i % 400 == n;
        let id = if bad(9) { 8 } else { i };
        let currency = if !good && i % 80 == 7 { "hkd" } else { ["HKD", "USD"][i % 2] };
        let amount = if !good && i % 200 == 3 { "-5.25".to_string() } else { format!("{}.50", i * 10) };
        let post = if bad(20) { "1900-01-01".to_string() } else { format!("2026-{:02}-{:02}", i % 12 + 1, i % 28 + 1) };
        let end = if i % 3 == 0 { "2099-12-31" } else { "2027-06-30" };
        let branch = if bad(30) { "" } else { ["N1", "N2"][i % 2] };
        out += &format!("T{id:05},{currency},{amount},{post},{end},{branch}\n");
    }
    out
}

#[test]
fn it_finds_what_looks_wrong_and_says_the_same_every_time() {
    let t = project();
    let root = t.path();
    fs::write(root.join("data/in/trades.csv"), trades(false)).unwrap();
    let o = look(root, &["data/in/trades.csv"]);
    assert_eq!((&o["rows"], &o["whole"], &o["bad"]), (&json!(400), &json!(true), &json!(0)), "{o}");
    let one = |rule: &str, fails: u64| vec![(rule.to_string(), false, fails)];
    assert_eq!(checks(&o, "txn_id"), [("txn_id".to_string(), true, 1)]);
    assert_eq!(column(&o, "txn_id")["notes"], json!(["1 value is there more than once: T00008 (2 rows)"]));
    assert_eq!(checks(&o, "currency"), one("currency in ('HKD', 'USD')", 5));
    assert_eq!(checks(&o, "amount"), one("amount >= 0", 2));
    assert_eq!(checks(&o, "post_date"), one("post_date <> DATE '1900-01-01'", 1));
    // Such a date is usual for an end, so it is told and no check is suggested.
    assert_eq!(checks(&o, "end_date"), []);
    assert!(column(&o, "end_date")["notes"][0].as_str().unwrap().contains("no end"), "{o}");
    assert_eq!(checks(&o, "branch")[0], ("branch is not null".to_string(), false, 1));
    assert_eq!(column(&o, "currency")["values"][0], json!(["HKD", 200]));
    assert_eq!(column(&o, "amount")["range"], json!(["-5.25", "3990.50"]));
    let spread: u64 = column(&o, "amount")["spread"].as_array().unwrap().iter().map(|s| s[2].as_u64().unwrap()).sum();
    assert_eq!(spread, 400);
    assert_eq!(o, look(root, &["data/in/trades.csv"]));
    // Nothing was made in the project.
    assert!(!root.join("formats").exists() && !root.join("pipelines").exists());

    // Good data: nothing that warns.
    fs::write(root.join("data/in/good.csv"), trades(true)).unwrap();
    let o = look(root, &["data/in/good.csv"]);
    assert_eq!(column(&o, "txn_id")["notes"], json!(["Every row has its own value"]));
    assert!(["currency", "amount", "post_date", "branch"].iter().all(|c| column(&o, c)["notes"] == json!([])), "{o}");

    // Read in part, it does not say that a value comes only once in the file.
    let o = look(root, &["data/in/good.csv", "--rows", "100"]);
    assert_eq!((&o["rows"], &o["whole"]), (&json!(100), &json!(false)));
    assert_eq!(column(&o, "txn_id")["notes"], json!(["No value came twice in the rows that were read"]));
    // As many rows as the limit is still all of them.
    assert_eq!(look(root, &["data/in/good.csv", "--rows", "400"])["whole"], true);

    fs::write(root.join("data/in/none.csv"), "a,b\n").unwrap();
    let o = look(root, &["data/in/none.csv"]);
    assert_eq!((&o["rows"], &column(&o, "a")["checks"]), (&json!(0), &json!([])));
}

#[test]
fn checks_that_are_taken_stop_a_run() {
    let t = project();
    let root = t.path();
    let p = Pages::open(root);
    for (name, right) in [("bad", false), ("fine", true)] {
        let uri = format!("data/in/{name}.csv");
        fs::write(root.join(&uri), trades(right)).unwrap();
        let o = p.ask("/api/file/overview", json!({ "sample": uri })).unwrap()[0].clone();
        let all: Vec<Value> = o["columns"].as_array().unwrap().iter().flat_map(|c| c["checks"].as_array().unwrap().iter().map(move |k| json!({ "column": c["name"], "rule": k["rule"], "unique": k["unique"] }))).collect();
        assert!(all.len() >= 3, "{o}");
        let file = format!("pipelines/{name}.pipe.md");

        // Into the draft.
        p.ask("/api/new", json!({ "kind": "pipeline", "name": name, "sample": uri, "checks": all })).unwrap();
        assert!(fs::read_to_string(root.join(format!("formats/{name}.format.md"))).unwrap().contains("count(distinct txn_id) = count(txn_id)"));
        for c in ["validate", "lint", "test"] {
            good(root, &[c, &file]);
        }
        match right {
            true => good(root, &["run", &file]),
            false => assert!(fails(root, &["run", &file]).contains("BAD_SOURCE_ROW")),
        }

        // Without a choice nothing is added; below a source that is there already, a step is.
        let (later, src) = (format!("later_{name}"), format!("src_later_{name}"));
        let file = format!("pipelines/{later}.pipe.md");
        p.ask("/api/new", json!({ "kind": "pipeline", "name": later, "sample": uri })).unwrap();
        let before = fs::read_to_string(root.join(&file)).unwrap();
        assert!(!before.contains("chk_") && !fs::read_to_string(root.join(format!("formats/{later}.format.md"))).unwrap().contains("amount >= 0"));
        let o = p.ask("/api/pipeline/overview", json!({ "file": file, "target": src, "env": "dev", "params": {} })).unwrap();
        assert_eq!(o["rows"], 400);
        assert_eq!(fs::read_to_string(root.join(&file)).unwrap(), before);
        p.ask("/api/pipeline/add-checks", json!({ "file": file, "target": src, "checks": all })).unwrap();
        for c in ["validate", "lint", "test"] {
            good(root, &[c, &file]);
        }
        match right {
            true => good(root, &["run", &file]),
            false => {
                assert!(fails(root, &["run", &file]).contains("RECONCILIATION_CONTRACT_FAILED"));
                assert!(!root.join(format!("data/out/{later}.csv")).exists());
            }
        }
    }
    assert!(p.ask("/api/pipeline/add-checks", json!({ "file": "pipelines/fine.pipe.md", "target": "src_fine", "checks": [] })).unwrap_err().contains("no check was chosen"));
}

#[test]
fn checks_of_a_sheet_are_a_step() {
    let t = project();
    let root = t.path();
    fs::copy(concat!(env!("CARGO_MANIFEST_DIR"), "/../devx/tests/data/report.xlsx"), root.join("data/in/report.xlsx")).unwrap();
    let o = look(root, &["data/in/report.xlsx"]);
    assert_eq!(o["bad"], 1, "{o}");
    assert!(o["notes"][1].as_str().unwrap().contains("FORMULA_WITHOUT_RESULT"), "{o}");
    assert!(fails(root, &["overview", "data/in/report.xlsx", "--sheet", "nope"]).contains("there is no sheet 'nope'"));

    let p = Pages::open(root);
    let sheet = "\u{4ea4}\u{6613}";
    p.ask("/api/new", json!({ "kind": "pipeline", "name": "book", "sample": "data/in/report.xlsx", "sheets": [{ "name": sheet, "left": false }], "together": false, "checks": [{ "sheet": sheet, "column": "a", "rule": "1 = 1", "unique": false }] })).unwrap();
    let text = fs::read_to_string(root.join("pipelines/book.pipe.md")).unwrap();
    assert_eq!(text.matches("type = \"transform.sql\"").count(), 1, "{text}");
    good(root, &["validate", "pipelines/book.pipe.md"]);
}

#[test]
fn personal_data_is_only_counted() {
    let t = project();
    let root = t.path();
    fs::create_dir_all(root.join("pipelines")).unwrap();
    let rows: String = (0..200).map(|i| format!("C{:04},Name{},{}\n", i / 2 * 2, i % 5, i)).collect();
    fs::write(root.join("data/in/people.csv"), format!("cust_id,name,n\n{rows}")).unwrap();
    fs::write(root.join("pipelines/people.pipe.md"), "# People\n\n~~~~toml pipeline\nid = \"people\"\n~~~~\n\n### `src` \u{b7} `source.file`\n\n~~~~toml node\nid = \"src\"\ntype = \"source.file\"\nuri = \"data/in/people.csv\"\n\n[schema]\ncust_id = \"string! pii\"\nname = \"string! pii\"\nn = \"int64!\"\n~~~~\n").unwrap();
    let o = look(root, &["pipelines/people.pipe.md"]);
    for c in ["cust_id", "name"] {
        let c = column(&o, c);
        assert_eq!((&c["covered"], &c["values"], &c["range"]), (&json!(true), &json!([]), &json!(null)), "{c}");
    }
    assert!(!o.to_string().contains("Name1") && !o.to_string().contains("C0002"), "{o}");
    assert_eq!(column(&o, "name")["distinct"], 5);
    assert_eq!(column(&o, "n")["covered"], false);
}

/// Drafting needs no database, only looking does.
#[test]
fn a_pipeline_starts_from_a_table_or_one_select() {
    let t = project();
    let root = t.path();
    fs::write(root.join("connections.toml"), "[dev.dwh]\ntype = \"postgres\"\nhost = \"127.0.0.1\"\nport = 1\ndatabase = \"d\"\nuser = \"u\"\ntls = false\n").unwrap();
    let p = Pages::open(root);
    let new = |name: &str, more: Value| {
        let mut b = json!({ "kind": "pipeline", "name": name, "connection": "dwh" });
        b.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        p.ask("/api/new", b)
    };

    new("customer", json!({ "table": "public.customer", "columns": [["id", "int64?"], ["net amount", "decimal(18, 2)?"]],
        "checks": [{ "column": "id", "rule": "id IS NOT NULL" }] }))
    .unwrap();
    let text = fs::read_to_string(root.join("pipelines/customer.pipe.md")).unwrap();
    for part in ["type = \"source.db\"", "connection = \"dwh\"", "table = \"public.customer\"", "\"net amount\" = \"decimal(18, 2)?\"", "rows_customer", "chk_customer", "data/out/customer.csv"] {
        assert!(text.contains(part), "no {part} in {text}");
    }
    new("totals", json!({ "sql": "SELECT region, SUM(amount) AS total\nFROM sales\nGROUP BY region;" })).unwrap();
    let text = fs::read_to_string(root.join("pipelines/totals.pipe.md")).unwrap();
    assert!(text.contains("GROUP BY region\"\"\"") && !text.contains("table ="), "{text}");
    for f in ["customer", "totals"] {
        good(root, &["validate", &format!("pipelines/{f}.pipe.md")]);
    }

    // A condition goes to the database, with the name of the table as the database wants it.
    new("hk", json!({ "table": "public.customer", "condition": "where country = 'HK' -- only here", "columns": [["id", "int64?"]] })).unwrap();
    let text = fs::read_to_string(root.join("pipelines/hk.pipe.md")).unwrap();
    assert!(text.contains("SELECT * FROM \"public\".\"customer\"\nWHERE country = 'HK' -- only here") && text.contains("id = \"int64?\"") && !text.contains("LIMIT"), "{text}");
    good(root, &["validate", "pipelines/hk.pipe.md"]);
    for more in ["1 = 1; DELETE FROM sales", "id IN (DELETE FROM sales RETURNING id)"] {
        assert!(p.ask("/api/connection/overview", json!({ "id": "dwh", "table": "sales", "condition": more })).is_err());
        assert!(new("no", json!({ "table": "sales", "condition": more })).unwrap_err().contains("may only read"));
    }

    // Refused before anything is asked of the database, and nothing is written.
    for sql in ["DELETE FROM sales", "SELECT 1; DROP TABLE sales", "WITH a AS (DELETE FROM sales RETURNING *) SELECT * FROM a"] {
        for e in [new("no", json!({ "sql": sql })).unwrap_err(), p.ask("/api/connection/overview", json!({ "id": "dwh", "sql": sql })).unwrap_err()] {
            assert!(e.contains("may only read"), "{sql}: {e}");
        }
    }
    assert!(new("no", json!({})).unwrap_err().contains("choose a table"));
    assert!(new("no", json!({ "table": "a", "sql": "SELECT 1" })).unwrap_err().contains("choose a table"));
    assert!(!root.join("pipelines/no.pipe.md").exists());
    assert!(p.ask("/api/connection/overview", json!({ "id": "dwh", "table": "sales" })).is_err());
}
