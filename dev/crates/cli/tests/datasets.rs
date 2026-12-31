//! Datasets from the command line, in a schedule and on the page, on a project of two pipelines.
use std::fs;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const LOAD: &str = r#"
~~~~toml pipeline
id = "load"
version = "1.0.0"

[params]
biz_date = { type = "date", required = true }
~~~~

~~~~toml node
id = "src"
type = "source.file"
uri = "data/cust.csv"

[schema]
cust_id = "string! pii"
region = "string"
balance = "decimal(18, 2)"
~~~~

~~~~toml node
id = "out"
type = "sink.file"
input = "src"
dataset = "risk.customer"
~~~~
"#;
const READ: &str = r#"
~~~~toml pipeline
id = "total"
version = "1.0.0"

[params]
biz_date = { type = "date", required = true }
~~~~

~~~~toml node
id = "cust"
type = "source.file"
dataset = "risk.customer"
~~~~

~~~~toml node
id = "tot"
type = "transform.aggregate"
input = "cust"
group_by = ["region"]

[results]
total = "sum(balance)"
~~~~

~~~~toml node
id = "out"
type = "sink.file"
input = "tot"
uri = "data/out/total_${param.biz_date}.csv"
~~~~
"#;

fn project() -> tempfile::TempDir {
    let t = tempfile::tempdir().unwrap();
    let write = |name: &str, text: &str| {
        let p = t.path().join(name);
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        fs::write(p, text).unwrap();
    };
    write("clearpipe.toml", "[scheduler]\nworkers = \"127.0.0.1:0\"\n");
    write("data/cust.csv", "cust_id,region,balance\nC1,HK,10.10\nC2,HK,0.20\nC3,NT,5\n");
    write("pipelines/load.pipe.md", LOAD);
    write("pipelines/total.pipe.md", READ);
    write("calendars/daily.toml", &fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../demo/calendars/daily.toml")).unwrap());
    t
}

fn cp(dir: &Path, args: &[&str]) -> (bool, String) {
    let o = Command::new(env!("CARGO_BIN_EXE_clearpipe")).current_dir(dir).args(args).output().unwrap();
    (o.status.success(), String::from_utf8(o.stdout).unwrap() + &String::from_utf8(o.stderr).unwrap())
}

#[test]
fn a_dataset_is_listed_and_queried_by_name() {
    let t = project();
    let (ok, out) = cp(t.path(), &["dataset", "list"]);
    assert!(ok && out.contains("written by: load (out)\n  read by:    total (cust)\n  days:       none yet"), "{out}");
    let (ok, out) = cp(t.path(), &["run", "pipelines/load.pipe.md", "-p", "biz_date=2026-12-22"]);
    assert!(ok, "{out}");
    let (ok, out) = cp(t.path(), &["dataset", "list"]);
    assert!(ok && out.contains("1, newest 2026-12-22") && out.contains("cust_id string, personal data"), "{out}");
    let (ok, out) = cp(t.path(), &["query", "SELECT cust_id, balance FROM risk.customer WHERE _biz_date = '2026-12-22' ORDER BY balance LIMIT 1"]);
    assert!(ok && out.starts_with("cust_id,balance\ntok_") && out.contains(",0.20\n") && !out.contains("C2"), "{out}");
}

#[test]
fn a_schedule_warns_when_a_reader_does_not_wait_for_the_writer() {
    let t = project();
    fs::create_dir(t.path().join("schedules")).unwrap();
    let write = |previous: &str, after: &str| {
        let text = format!(
            "# S\n\n~~~~toml schedule\nid = \"s\"\ncalendar = \"daily\"\nstart = \"23:00\"\nprevious = \"{previous}\"\n~~~~\n\n\
             ### Load\n\n~~~~toml job\nid = \"load\"\npipeline = \"load.pipe.md\"\n~~~~\n\n\
             ### Total\n\n~~~~toml job\nid = \"total\"\npipeline = \"total.pipe.md\"\n{after}~~~~\n"
        );
        fs::write(t.path().join("schedules/s.sched.md"), text).unwrap();
        cp(t.path(), &["schedule", "check", "s"])
    };
    let wait = "after = [\\\"load\\\"]".replace('\\', "");
    let (ok, out) = write("independent", "");
    assert!(ok && out.contains("risk.customer") && out.contains(&wait), "{out}");
    let (ok, out) = write("independent", &format!("{wait}\n"));
    assert!(ok && !out.contains("risk.customer"), "{out}");
    // The date before is another date of the same schedule.
    fs::write(t.path().join("pipelines/total.pipe.md"), READ.replace("dataset = \"risk.customer\"", "dataset = \"risk.customer\"\ndate = \"previous\"")).unwrap();
    let (ok, out) = write("independent", "");
    assert!(!ok && out.contains("previous = \"required\""), "{out}");
    let (ok, out) = write("required", "");
    assert!(ok, "{out}");
}

struct Program(Child);

impl Drop for Program {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn the_page_runs_one_query_at_a_time_and_stops_it() {
    let t = project();
    fs::write(t.path().join("data/cust.csv"), "cust_id,region,balance\n".to_string() + &(0..3000).map(|i| format!("C{i},HK,{i}.50\n")).collect::<String>()).unwrap();
    assert!(cp(t.path(), &["run", "pipelines/load.pipe.md", "-p", "biz_date=2026-12-22"]).0);
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port().to_string();
    let mut c = Command::new(env!("CARGO_BIN_EXE_clearpipe"));
    let _master = Program(c.current_dir(t.path()).args(["ui", "--port", &port]).stdout(Stdio::null()).spawn().unwrap());
    let ask = |what: &str, body: serde_json::Value| -> String {
        let agent: ureq::Agent = ureq::Agent::config_builder().http_status_as_error(false).proxy(None).build().into();
        let end = Instant::now() + Duration::from_secs(20);
        loop {
            match agent.post(format!("http://127.0.0.1:{port}/api/dataset/{what}")).send(body.to_string()) {
                Ok(mut r) => return r.body_mut().read_to_string().unwrap(),
                Err(e) => assert!(Instant::now() < end, "{e}"),
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    let sql = |id: &str, sql: &str| serde_json::json!({ "id": id, "env": "dev", "sql": sql });
    let out = ask("query", sql("a", "SELECT cust_id, balance FROM risk.customer ORDER BY balance"));
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert!(v["rows"].as_array().unwrap().len() == 1000 && v["more"] == true && v["rows"][1][1] == "1.50", "{v}");
    assert!(v["rows"][0][0].as_str().unwrap().starts_with("tok_"), "{v}");
    assert!(ask("query", sql("b", "DELETE FROM risk.customer")).contains("only a SELECT is allowed"));

    let long = "SELECT count(*) FROM risk.customer a, risk.customer b, risk.customer c WHERE a.balance + b.balance > c.balance * 3";
    std::thread::scope(|s| {
        let long = s.spawn(|| loop {
            // It may meet one of the short queries below.
            let out = ask("query", sql("long", long));
            if !out.contains("another query is running") {
                return out;
            }
        });
        let end = Instant::now() + Duration::from_secs(20);
        while !ask("stop", serde_json::json!({ "id": "long" })).contains("true") {
            assert!(ask("stop", serde_json::json!({ "id": "other" })).contains("false"));
            assert!(ask("query", sql("d", "SELECT 1")).contains("rror") || Instant::now() < end && !long.is_finished());
        }
        assert!(long.join().unwrap().contains("the query was stopped"));
    });
    assert!(ask("query", sql("e", "SELECT 1 AS x")).contains("\"1\""));
}
