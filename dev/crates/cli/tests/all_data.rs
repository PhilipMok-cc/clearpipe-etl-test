//! "All data" as the pages use it: the master, the program that reads, and the folder between them.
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
    let tmp = root.join("tmp");
    c.args(args).current_dir(root).env("HOME", root).env("CLEARPIPE_HOME", root.join("never")).env("TMPDIR", &tmp).env("TMP", &tmp).env("TEMP", &tmp);
    c
}

impl Pages {
    fn open(root: &Path) -> Self {
        let port = free_port();
        let said = root.join("ui.log");
        let child = command(root, &["ui", "--port", &port.to_string()]).stdout(Stdio::null()).stderr(fs::File::create(&said).unwrap()).spawn().unwrap();
        let mut p = Self(child, port);
        let until = Instant::now() + Duration::from_secs(20);
        while ureq::get(&format!("http://127.0.0.1:{port}/api/pipelines")).call().is_err() {
            assert!(Instant::now() < until, "the pages do not answer at {port}, {:?}: {}", p.0.try_wait(), fs::read_to_string(&said).unwrap_or_default());
            std::thread::sleep(Duration::from_millis(50));
        }
        p
    }

    /// The type, the name and the bytes of a download, or why there is none.
    fn download(&self, asked: &Value, format: &str) -> Result<(String, Vec<u8>), String> {
        let url = format!("http://127.0.0.1:{}/api/data/download?id={}&result={}&format={format}", self.1, asked["id"].as_str().unwrap(), asked["result"]);
        let mut r = ureq::get(&url).config().http_status_as_error(false).build().call().unwrap();
        let ok = r.status() == 200;
        let name = r.headers().get("content-disposition").map(|v| v.to_str().unwrap().to_string()).unwrap_or_default();
        let body = r.body_mut().with_config().limit(1 << 30).read_to_vec().unwrap();
        if ok { Ok((name, body)) } else { Err(String::from_utf8(body).unwrap()) }
    }

    fn post(&self, path: &str, body: Value) -> Result<Value, String> {
        let url = format!("http://127.0.0.1:{}/api/data/{path}", self.1);
        let r = ureq::post(&url).config().http_status_as_error(false).build().send(body.to_string().as_bytes()).unwrap();
        let ok = r.status() == 200;
        let v: Value = serde_json::from_str(&r.into_body().read_to_string().unwrap()).unwrap();
        if ok { Ok(v) } else { Err(v["error"].as_str().unwrap_or_default().to_string()) }
    }

    /// Ask, and wait for the end. Gives the number of the window and the last answer.
    fn look(&self, id: Option<&str>, from: &Value, sql: Option<&str>) -> (String, Value, Value) {
        let asked = self.post("ask", json!({ "id": id, "from": from, "sql": sql })).unwrap();
        let until = Instant::now() + Duration::from_secs(60);
        loop {
            let v = self.post("rows", json!({ "id": asked["id"], "result": asked["result"], "from": 0, "count": 5 })).unwrap();
            if v["done"] == true {
                return (asked["id"].as_str().unwrap().to_string(), v, asked);
            }
            assert!(Instant::now() < until, "{v}");
            std::thread::sleep(Duration::from_millis(30));
        }
    }
}

fn folders(root: &Path) -> usize {
    fs::read_dir(root.join("tmp")).unwrap().flatten().filter(|e| e.file_name().to_string_lossy().starts_with("clearpipe-look-")).count()
}

fn until(what: &str, mut done: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(40);
    while !done() {
        assert!(Instant::now() < end, "{what}");
        std::thread::sleep(Duration::from_millis(30));
    }
}

fn project(rows: usize) -> tempfile::TempDir {
    let t = tempfile::tempdir().unwrap();
    for d in ["tmp", "data", "pipelines"] {
        fs::create_dir_all(t.path().join(d)).unwrap();
    }
    fs::write(t.path().join("clearpipe.toml"), "name = \"all\"\n").unwrap();
    let csv: String = (0..rows).map(|i| format!("{i},Name{i},{}.50\n", i % 10)).collect();
    fs::write(t.path().join("data/in.csv"), format!("id,who,amount\n{csv}")).unwrap();
    fs::write(t.path().join("pipelines/p.pipe.md"), pipeline("amount > 3")).unwrap();
    t
}

fn pipeline(rule: &str) -> String {
    format!(
        "# p\n\n~~~~toml pipeline\nid = \"p\"\nversion = \"1.0.0\"\n~~~~\n\n~~~~toml node\nid = \"src\"\ntype = \"source.file\"\nformat = \"csv\"\nuri = \"data/in.csv\"\n\n[schema]\nid = \"int64\"\nwho = \"string pii\"\namount = \"decimal(18, 2)\"\n~~~~\n\n\
         ~~~~toml node\nid = \"q\"\ntype = \"transform.sql\"\nsql = \"SELECT * FROM src WHERE {rule}\"\n\n[inputs]\nsrc = \"src\"\n~~~~\n\n\
         ~~~~toml node\nid = \"out\"\ntype = \"sink.file\"\nformat = \"csv\"\ninput = \"q\"\nuri = \"data/out/o.csv\"\n~~~~\n"
    )
}

#[test]
fn a_window_reads_once_and_leaves_nothing_behind() {
    let t = project(1000);
    let p = Pages::open(t.path());
    let from = |target: &str| json!({ "kind": "step", "file": "pipelines/p.pipe.md", "target": target });
    let (id, v, _) = p.look(None, &from("src"), None);
    assert_eq!((&v["total"], &v["error"], &v["columns"][2]), (&json!(1000), &Value::Null, &json!(["amount", "decimal(18, 2)"])));
    assert_eq!(v["rows"][3][0], "3");
    assert!(!v.to_string().contains("Name3"), "personal data: {v}");
    let (same, v, asked) = p.look(Some(&id), &from("src"), Some("SELECT count(*), sum(amount) FROM src;"));
    assert_eq!((same.as_str(), &v["rows"], &asked["changed"]), (id.as_str(), &json!([["1000", "5000.00"]]), &json!(false)));
    assert_eq!(folders(t.path()), 1);
    // An answer that was replaced is not mixed up with the new one.
    assert!(p.post("rows", json!({ "id": id, "result": 1 })).unwrap_err().contains("newer question"));

    // Another rule: what was computed with the old one is not used.
    let (_, v, _) = p.look(Some(&id), &from("q"), None);
    assert_eq!(v["total"], 700);
    fs::write(t.path().join("pipelines/p.pipe.md"), pipeline("amount > 8")).unwrap();
    let (_, v, asked) = p.look(Some(&id), &from("q"), Some("SELECT count(*) FROM q"));
    assert_eq!((&v["rows"], &asked["changed"]), (&json!([["200"]]), &json!(true)));

    let (_, v, _) = p.look(Some(&id), &from("q"), Some("DROP TABLE q"));
    assert!(v["error"].as_str().unwrap().contains("only a SELECT"), "{v}");
    p.post("close", json!({ "id": id })).unwrap();
    until("the folder is still there", || folders(t.path()) == 0);
    assert!(p.post("rows", json!({ "id": id, "result": 9 })).unwrap_err().contains("read them again"));
}

#[test]
fn an_output_file_can_be_seen_but_nothing_outside_the_project() {
    let t = project(100);
    let o = command(t.path(), &["run", "pipelines/p.pipe.md"]).output().unwrap();
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let p = Pages::open(t.path());
    let (_, v, _) = p.look(None, &json!({ "kind": "output", "path": "data/out/o.csv" }), Some("SELECT sum(amount::decimal(18, 2)) FROM output"));
    assert_eq!(v["rows"], json!([["455.00"]]), "{v}");
    assert!(p.post("ask", json!({ "from": { "kind": "output", "path": "../secret.csv" } })).is_err());
    assert!(p.post("ask", json!({ "from": { "kind": "dataset", "name": "../x" } })).unwrap_err().contains("not the name of a dataset"));
}

#[test]
fn reading_can_be_stopped_and_keeps_what_there_is() {
    let t = project(400_000);
    let p = Pages::open(t.path());
    // Never ends by itself.
    let from = json!({ "kind": "step", "file": "pipelines/p.pipe.md", "target": "src" });
    let endless = "SELECT a.id FROM src a CROSS JOIN src b WHERE a.id + b.id >= 0";
    let a = p.post("ask", json!({ "from": from, "sql": endless })).unwrap();
    let rows = || p.post("rows", json!({ "id": a["id"], "result": a["result"], "count": 1 })).unwrap();
    until("no rows come", || rows()["total"].as_u64().unwrap() > 0);
    assert_eq!(rows()["done"], false);
    p.post("stop", json!({ "id": a["id"] })).unwrap();
    until("it goes on", || rows()["done"] == true);
    let v = rows();
    assert_eq!((&v["stopped"], &v["error"]), (&json!(true), &Value::Null));
    let total = v["total"].as_u64().unwrap();
    assert!(total > 0);
    std::thread::sleep(Duration::from_millis(600));
    assert_eq!(rows()["total"], total, "the program still writes");
}

#[test]
fn a_dataset_is_seen_with_all_its_days() {
    let t = project(100);
    let flow = pipeline("amount > 3").replace("uri = \"data/out/o.csv\"", "dataset = \"risk.cust\"").replace("format = \"csv\"\ninput", "input").replace("version = \"1.0.0\"\n", "version = \"1.0.0\"\n\n[params]\nbiz_date = { type = \"date\", required = true }\n");
    fs::write(t.path().join("pipelines/p.pipe.md"), flow).unwrap();
    for day in ["2026-12-22", "2026-12-23"] {
        let o = command(t.path(), &["run", "pipelines/p.pipe.md", "-p", &format!("biz_date={day}")]).output().unwrap();
        assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    }
    let p = Pages::open(t.path());
    let from = json!({ "kind": "dataset", "name": "risk.cust" });
    let (id, v, _) = p.look(None, &from, None);
    assert_eq!((&v["total"], &v["error"]), (&json!(140), &Value::Null), "{v}");
    assert!(!v["rows"].to_string().contains("Name"), "personal data: {v}");
    let (_, v, _) = p.look(Some(&id), &from, Some("SELECT count(*) FROM risk.cust WHERE _biz_date = '2026-12-22'"));
    assert_eq!(v["rows"], json!([["70"]]));
    // A node of a pipeline can be compared with it.
    let step = json!({ "kind": "step", "file": "pipelines/p.pipe.md", "target": "q", "params": { "biz_date": "2026-12-22" } });
    let (_, v, _) = p.look(None, &step, Some("SELECT count(*) FROM q JOIN risk.cust c ON c.id = q.id AND c.who = q.who"));
    assert_eq!(v["rows"], json!([["140"]]), "{v}");
}

/// What the page of the datasets asks: every row, for as long as it takes, a few at a time.
#[test]
fn the_page_of_datasets_has_no_limit_of_rows_or_time_and_queries_wait_in_line() {
    let t = project(3000);
    let flow = pipeline("true").replace("uri = \"data/out/o.csv\"", "dataset = \"risk.cust\"").replace("format = \"csv\"\ninput", "input");
    fs::write(t.path().join("pipelines/p.pipe.md"), flow).unwrap();
    let o = command(t.path(), &["run", "pipelines/p.pipe.md"]).output().unwrap();
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let p = Pages::open(t.path());
    let from = json!({ "kind": "dataset", "name": "risk.cust" });
    let (id, v, asked) = p.look(None, &from, Some("SELECT id, who, amount FROM risk.cust ORDER BY id"));
    assert_eq!((&v["total"], &v["rows"][1][2]), (&json!(3000), &json!("1.50")));
    assert!(v["rows"][0][1].as_str().unwrap().starts_with("tok_"), "{v}");
    let last = p.post("rows", json!({ "id": id, "result": asked["result"], "from": 2999, "count": 5 })).unwrap();
    assert_eq!(last["rows"][0][0], "2999");

    // The whole answer, with what this person may see and nothing more.
    let (name, csv) = p.download(&asked, "csv").unwrap();
    let csv = String::from_utf8(csv).unwrap();
    assert!(name.contains("query.csv") && csv.starts_with("id,who,amount\n0,tok_") && csv.lines().count() == 3001 && csv.contains("\n2999,tok_") && !csv.contains("Name"), "{name}");
    let (name, parquet) = p.download(&asked, "parquet").unwrap();
    assert!(name.contains("query.parquet"));
    fs::write(t.path().join("got.parquet"), parquet).unwrap();
    let o = command(t.path(), &["query", "SELECT count(*), sum(amount), max(id), min(who) LIKE 'tok_%' FROM g", "-t", "g=got.parquet"]).output().unwrap();
    assert!(String::from_utf8_lossy(&o.stdout).contains("\n3000,15000.00,2999,true"), "{o:?}");
    assert!(p.download(&json!({ "id": id, "result": 99 }), "csv").unwrap_err().contains("read them again"));
    assert!(p.download(&json!({ "id": "somebody-else", "result": 1 }), "csv").is_err());
    assert!(p.download(&asked, "exe").is_err());

    let (_, v, _) = p.look(Some(&id), &from, Some("DELETE FROM risk.cust"));
    assert!(v["error"].as_str().unwrap().contains("only a SELECT is allowed"), "{v}");
    let (_, v, asked) = p.look(Some(&id), &from, None);
    assert_eq!(v["total"], 3000);
    assert!(p.download(&asked, "csv").unwrap().0.contains("risk.cust.csv"));

    // Two work, the third and the fourth wait for their turn.
    let endless = "SELECT count(*) FROM risk.cust a, risk.cust b, risk.cust c WHERE a.amount + b.amount > c.amount * 3";
    let ask = |sql: &str| p.post("ask", json!({ "from": from, "sql": sql })).unwrap();
    let rows = |a: &Value| p.post("rows", json!({ "id": a["id"], "result": a["result"], "count": 1 })).unwrap();
    let long = [ask(endless), ask(endless)];
    until("they do not start", || long.iter().all(|a| rows(a)["waiting"].is_null()));
    let third = ask("SELECT 1 AS x");
    until("it does not wait", || rows(&third)["waiting"] == 1);
    let fourth = ask("SELECT 2 AS x");
    until("it does not wait", || rows(&fourth)["waiting"] == 2);
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!((&rows(&third)["done"], &rows(&long[0])["done"]), (&json!(false), &json!(false)));
    assert!(p.download(&third, "csv").unwrap_err().contains("complete"));
    // Who no longer wants it leaves the line.
    p.post("stop", json!({ "id": third["id"] })).unwrap();
    until("it still waits", || rows(&third)["stopped"] == true);
    until("nobody moves up", || rows(&fourth)["waiting"] == 1);
    p.post("stop", json!({ "id": long[0]["id"] })).unwrap();
    until("it has no turn", || rows(&fourth)["done"] == true);
    assert_eq!((&rows(&fourth)["rows"], &rows(&long[1])["done"]), (&json!([["2"]]), &json!(false)));
    p.post("close", json!({ "id": long[1]["id"] })).unwrap();
}

/// The master only hands out: Workers read the rows, into a folder that both can reach.
#[cfg(unix)]
#[test]
fn a_worker_reads_and_another_one_begins_again_when_it_is_gone() {
    let t = project(3000);
    let settings = fs::read_to_string(t.path().join("clearpipe.toml")).unwrap_or_default();
    fs::write(t.path().join("clearpipe.toml"), settings + "\n[scheduler]\nworkers = \"127.0.0.1:0\"\nmaster_runs_pipelines = false\n").unwrap();
    let p = Pages::open(t.path());
    // The pages answer a little earlier; what is asked then, the master reads itself.
    until("it accepts no workers", || {
        let v: Value = serde_json::from_str(&ureq::get(&format!("http://127.0.0.1:{}/api/schedules", p.1)).call().unwrap().into_body().read_to_string().unwrap()).unwrap();
        v["machines"].as_array().is_some_and(|m| !m.is_empty())
    });
    let from = json!({ "kind": "step", "file": "pipelines/p.pipe.md", "target": "q" });
    let ask = |sql: &str| p.post("ask", json!({ "from": from, "sql": sql })).unwrap();
    let rows = |a: &Value| p.post("rows", json!({ "id": a["id"], "result": a["result"], "count": 5 })).unwrap();
    let worker = |name: &str| Pages(command(t.path(), &["worker", "--name", name]).stdout(Stdio::null()).stderr(Stdio::null()).spawn().unwrap(), 0);
    let kept = || fs::read_dir(t.path().join(".clearpipe/looks")).map_or(0, |d| d.count());

    let first = ask("SELECT id, who FROM q ORDER BY id");
    until("nobody says why", || rows(&first)["on"]["held"] == "no Worker is connected");
    let one = worker("one");
    until("the worker does not read", || rows(&first)["done"] == true);
    let v = rows(&first);
    assert_eq!((&v["total"], &v["error"], &v["on"]["machine"], &v["on"]["moved"]), (&json!(2100), &Value::Null, &json!("one"), &json!(0)), "{v}");
    assert!(v["rows"][0][1].as_str().unwrap().starts_with("tok_"), "{v}");
    assert_eq!((folders(t.path()), kept()), (0, 1));
    assert_eq!(p.download(&first, "csv").unwrap().1.split(|b| *b == b'\n').count(), 2102);
    let wrong = ask("SELECT nothing FROM q");
    until("no error", || rows(&wrong)["error"].as_str().is_some_and(|e| e.contains("nothing")));

    let endless = "SELECT count(*) FROM q a, q b, q c WHERE a.amount + b.amount > c.amount * 3";
    let programs = || String::from_utf8(Command::new("pgrep").args(["-f", &format!("look --project {}", t.path().canonicalize().unwrap().display())]).output().unwrap().stdout).unwrap().lines().count();
    let long = ask(endless);
    until("it does not run", || programs() == 1);
    let two = worker("two");
    drop(one);
    until("nobody begins again", || rows(&long)["on"]["moved"] == 1 && programs() >= 1);
    assert_eq!((&rows(&long)["on"]["machine"], &rows(&long)["done"]), (&json!("two"), &json!(false)));
    // One that leaves does not wait until a query is done.
    let long = { p.post("close", json!({ "id": long["id"] })).unwrap(); ask(endless) };
    until("it does not run", || rows(&long)["on"]["machine"] == "two" && programs() == 1);
    let _three = worker("three");
    assert!(Command::new("kill").args(["-s", "TERM", &two.0.id().to_string()]).status().unwrap().success());
    until("nobody takes over", || rows(&long)["on"]["machine"] == "three");
    p.post("stop", json!({ "id": long["id"] })).unwrap();
    until("it does not stop", || rows(&long)["stopped"] == true && programs() == 0);
    for a in [&first, &wrong, &long] {
        p.post("close", json!({ "id": a["id"] })).unwrap();
    }
    until("rows are left", || kept() == 0);
}
