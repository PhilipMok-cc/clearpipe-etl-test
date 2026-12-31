//! Calls over HTTP to a program that serves, as other systems make them.

use std::fs;
use std::path::Path;
use std::sync::Once;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use service::live::Live;
use service::{serve::serve, store, view};
use tempfile::TempDir;

const RULES: &str = r#"~~~~toml pipeline
id = "rules"
version = "1"
outputs = { result = "priced", low = "split.low" }

[params]
limit = { type = "int", default = "100" }

[input.txn]
id = "string!"
ccy = "string!"
amt = "decimal(18, 2)!"

[input.cust]
cust_id = "string!"
name = "string? pii"
~~~~

~~~~toml node
id = "fx"
type = "source.file"
uri = "fx.csv"

[schema]
ccy = "string!"
rate = "decimal(9, 4)!"
~~~~

~~~~toml node
id = "split"
type = "transform.map"
input = "txn"

[outputs.high]
when = "amt >= $limit"

[outputs.low]
otherwise = true
~~~~

#### Mapping: `split.high`

| target | type | expr |
| --- | --- | --- |
| id | string | id |
| ccy | string | ccy |
| amt | decimal(18, 2) | amt |

#### Mapping: `split.low`

| target | type | expr |
| --- | --- | --- |
| id | string | id |

~~~~toml node
id = "rated"
type = "transform.lookup"
main = "split.high"
ref = "fx"
keys = ["ccy"]
on_miss = "fail_job"
~~~~

~~~~toml node
id = "priced"
type = "transform.sql"
sql = "SELECT id, CAST(ROUND(amt * rate, 2) AS DECIMAL(18, 2)) AS hkd, (SELECT count(*) FROM cust) AS customers FROM main ORDER BY id"

[inputs]
main = "rated"
cust = "cust"
~~~~

~~~~toml test
type = "contract"
on_fail = "fail_job"
id = "all_rows"
assert = "txn.COUNT() == split.high.COUNT() + split.low.COUNT()"
~~~~
"#;

const SERVICE: &str = "# 折算港元\n\n~~~~toml service\nid = \"price\"\npipe = \"pipelines/rules.pipe.md\"\nfrom = \"api\"\ncallers = [\"SVC_TEST_A\", \"SVC_TEST_B\"]\n~~~~\n";
const KEY_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaa";
const KEY_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbb";
const GOOD: &str = r#"{"txn":[{"id":"t2","ccy":"USD","amt":"200.00"},{"id":"t1","ccy":"JPY","amt":"100"},{"id":"t3","ccy":"USD","amt":"99.99"}],"cust":[{"cust_id":"c1"}]}"#;

fn project() -> TempDir {
    static KEYS: Once = Once::new();
    KEYS.call_once(|| {
        std::env::set_var("SVC_TEST_A", KEY_A);
        std::env::set_var("SVC_TEST_B", KEY_B);
    });
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for d in ["pipelines", "services"] {
        fs::create_dir(root.join(d)).unwrap();
    }
    fs::write(root.join("clearpipe.toml"), "[service]\naddress = \"127.0.0.1:0\"\n").unwrap();
    // Files are found from the project's directory, where the program runs.
    fs::write(root.join("pipelines/rules.pipe.md"), RULES.replace("fx.csv", &root.join("fx.csv").display().to_string().replace('\\', "/"))).unwrap();
    fs::write(root.join("services/price.svc.md"), SERVICE).unwrap();
    fs::write(root.join("fx.csv"), "ccy,rate\nUSD,7.8000\nJPY,0.0520\n").unwrap();
    dir
}

struct Running {
    dir: TempDir,
    url: String,
    task: tokio::task::JoinHandle<anyhow::Result<()>>,
}

impl Running {
    async fn start() -> Self {
        Self::start_with(|_| ()).await
    }

    async fn start_with(prepare: impl FnOnce(&Path)) -> Self {
        let dir = project();
        prepare(dir.path());
        view::switch(dir.path(), "price", true, true).unwrap();
        let task = tokio::spawn(serve(dir.path().to_path_buf()));
        let url = until(|| store::process(&store::open(dir.path()).unwrap()).unwrap().map(|p| p.address)).await;
        let r = Self { dir, url, task };
        r.wait(|s| s.state == "ready").await;
        r
    }

    fn root(&self) -> &Path {
        self.dir.path()
    }

    async fn wait(&self, ok: impl Fn(&view::Row) -> bool) -> view::Row {
        until(|| view::list(self.root()).unwrap().into_iter().find(|r| r.id == "price").filter(&ok)).await
    }

    async fn send(&self, key: Option<&str>, body: &str) -> (u16, Value) {
        send(format!("{}/service/price", self.url), key, body).await
    }

    async fn stop(self) {
        store::ask_to_stop(&store::open(self.root()).unwrap()).unwrap();
        self.task.await.unwrap().unwrap();
        assert!(store::process(&store::open(self.dir.path()).unwrap()).unwrap().is_none());
    }
}

async fn until<T>(mut look: impl FnMut() -> Option<T>) -> T {
    let start = Instant::now();
    loop {
        if let Some(t) = look() {
            return t;
        }
        assert!(start.elapsed() < Duration::from_secs(30), "waited too long");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn send(url: String, key: Option<&str>, body: &str) -> (u16, Value) {
    let (key, body) = (key.map(String::from), body.to_string());
    tokio::task::spawn_blocking(move || {
        let agent: ureq::Agent = ureq::Agent::config_builder().http_status_as_error(false).build().into();
        let mut r = agent.post(&url);
        if let Some(k) = key {
            r = r.header("Authorization", format!("Bearer {k}"));
        }
        let mut answer = r.send(&body).unwrap();
        (answer.status().as_u16(), serde_json::from_str(&answer.body_mut().read_to_string().unwrap()).unwrap())
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_gets_its_rows_back() {
    let r = Running::start().await;
    let (status, body) = r.send(Some(KEY_A), GOOD).await;
    assert_eq!(status, 200, "{body}");
    let want = json!({
        "result": [{"id": "t1", "hkd": "5.20", "customers": 1}, {"id": "t2", "hkd": "1560.00", "customers": 1}],
        "low": [{"id": "t3"}]
    });
    assert_eq!(body, want);

    // Who may call.
    assert_eq!(r.send(None, GOOD).await.0, 401);
    let (status, body) = r.send(Some("aaaaaaaaaaaaaaaaaaaaaaab"), GOOD).await;
    assert_eq!((status, &body["error"]["code"]), (401, &json!("wrong_key")));
    assert_eq!(send(format!("{}/service/none", r.url), Some(KEY_A), GOOD).await.0, 404);

    // What may be sent.
    let (status, body) = r.send(Some(KEY_B), &GOOD.replace("\"amt\":\"100\"", "\"amount\":\"100\"")).await;
    assert_eq!((status, &body["error"]["code"]), (400, &json!("unknown_column")), "{body}");
    assert!(body["error"]["message"].as_str().unwrap().contains("txn[1]"), "{body}");
    let (status, body) = r.send(Some(KEY_B), &GOOD.replace("JPY", "EUR")).await;
    assert_eq!((status, &body["error"]["code"]), (422, &json!("refused_by_rules")), "{body}");
    assert!(body["error"]["message"].as_str().unwrap().contains("LOOKUP_MISS"), "{body}");

    // What the page shows, without anything that was sent.
    let row = r.wait(|s| s.calls >= 5).await;
    assert_eq!((row.failed, row.status.unwrap().shared_rows), (0, 2));
    let detail = view::detail(r.root(), "price").unwrap();
    let problems = detail["problems"].as_array().unwrap();
    assert_eq!(problems.iter().map(|p| p["status"].as_u64().unwrap()).collect::<Vec<_>>(), [422, 400, 401, 401]);
    assert_eq!(problems[0]["caller"], "SVC_TEST_B");
    assert!(!detail.to_string().contains("t2") && !detail.to_string().contains(KEY_A), "{detail}");
    assert_eq!(detail["interface"]["inputs"]["cust"], json!({"cust_id": "string!", "name": "string? pii"}));
    r.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn changes_take_effect_without_a_break() {
    let r = Running::start().await;
    let first = |body: &Value| body["result"][0]["hkd"].as_str().map(String::from);
    let fx = r.root().join("fx.csv");

    // New reference data.
    fs::write(&fx, "ccy,rate\nUSD,7.8000\nJPY,0.0600\n").unwrap();
    let start = Instant::now();
    loop {
        let (status, body) = r.send(Some(KEY_A), GOOD).await;
        assert_eq!(status, 200, "{body}");
        if first(&body).as_deref() == Some("6.00") {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(20));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Broken reference data: the old rows stay in use, and the page says so.
    fs::write(&fx, "ccy,rate\nUSD,much\n").unwrap();
    let row = r.wait(|s| !s.message.is_empty()).await;
    assert_eq!(row.state, "ready");
    assert!(row.message.contains("fx"), "{}", row.message);
    assert_eq!(first(&r.send(Some(KEY_A), GOOD).await.1).as_deref(), Some("6.00"));
    fs::write(&fx, "ccy,rate\nUSD,7.8000\nJPY,0.0700\n").unwrap();
    r.wait(|s| s.message.is_empty()).await;
    assert_eq!(first(&r.send(Some(KEY_A), GOOD).await.1).as_deref(), Some("7.00"));

    // A new version of the rules.
    let rules = r.root().join("pipelines/rules.pipe.md");
    let text = fs::read_to_string(&rules).unwrap();
    fs::write(&rules, text.replace("version = \"1\"", "version = \"2\"").replace("default = \"100\"", "default = \"150\"")).unwrap();
    r.wait(|s| s.status.as_ref().is_some_and(|x| x.version == "2")).await;
    assert_eq!(first(&r.send(Some(KEY_A), GOOD).await.1).as_deref(), Some("1560.00"));

    // A design that names a column or a function that does not exist never takes the place of
    // one that works. The first is seen when the file is checked, the second when it is loaded.
    let good = fs::read_to_string(&rules).unwrap();
    for (wrong, says) in [("amt >= $limit", "amtX >= $limit"), ("| amt | decimal(18, 2) | amt |", "| amt | decimal(18, 2) | no_such_function(amt) |")].map(|(a, b)| (good.replace(a, b), b)) {
        assert_ne!(wrong, good);
        fs::write(&rules, &wrong).unwrap();
        let row = r.wait(|s| !s.message.is_empty()).await;
        let word = says.split(['(', ' ']).find(|w| w.contains("amtX") || w.contains("no_such")).unwrap();
        assert!(row.state == "ready" && row.message.contains(word), "{}", row.message);
        assert_eq!(row.status.unwrap().version, "2");
        assert_eq!(first(&r.send(Some(KEY_A), GOOD).await.1).as_deref(), Some("1560.00"));
        assert!(!service::live::check(r.root(), "price", "dev").is_empty() || says.contains("no_such"));
        fs::write(&rules, &good).unwrap();
        r.wait(|s| s.message.is_empty()).await;
    }

    // Off, and on again.
    view::switch(r.root(), "price", false, true).unwrap();
    until(|| store::statuses(&store::open(r.root()).unwrap()).unwrap().is_empty().then_some(())).await;
    assert_eq!(r.send(Some(KEY_A), GOOD).await.0, 404);
    view::switch(r.root(), "price", true, true).unwrap();
    r.wait(|s| s.state == "ready").await;
    assert_eq!(r.send(Some(KEY_A), GOOD).await.0, 200);
    r.stop().await;
}

/// Somebody who is still changing the design saves more than once. In `dev` the service waits
/// until the files have been left alone for three seconds.
#[tokio::test(flavor = "multi_thread")]
async fn in_dev_a_design_that_is_still_changing_is_not_used() {
    let r = Running::start().await;
    let rules = r.root().join("pipelines/rules.pipe.md");
    let text = fs::read_to_string(&rules).unwrap();
    let version = || store::statuses(&store::open(r.root()).unwrap()).unwrap()["price"].version.clone();
    for half in ["1a", "1b", "1c"] {
        fs::write(&rules, text.replace("version = \"1\"", &format!("version = \"{half}\""))).unwrap();
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert_eq!(version(), "1", "a design that was saved {half} is not finished");
    }
    fs::write(&rules, text.replace("version = \"1\"", "version = \"2\"")).unwrap();
    let start = Instant::now();
    loop {
        // Asked once a round: it may change between two questions.
        let now = version();
        if now == "2" {
            break;
        }
        assert!(now == "1" && start.elapsed() < Duration::from_secs(20), "{now}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(start.elapsed() >= Duration::from_millis(2500), "used after {:?}", start.elapsed());
    r.stop().await;
}

/// Outside `dev` a service that works keeps its design, and the data that came with it, until
/// somebody chooses the new one.
#[tokio::test(flavor = "multi_thread")]
async fn outside_dev_a_new_design_waits_until_it_is_chosen() {
    let r = Running::start_with(|root| {
        fs::write(root.join("clearpipe.toml"), "[service]\naddress = \"127.0.0.1:0\"\n\n[scheduler]\nenv = \"uat\"\n").unwrap();
        fs::write(root.join("services/price.svc.md"), SERVICE.replace("from = \"api\"", "from = \"api\"\nrefresh = \"1s\"")).unwrap();
    })
    .await;
    let first = |body: &Value| body["result"][0]["hkd"].as_str().map(String::from);
    let (fx, rules) = (r.root().join("fx.csv"), r.root().join("pipelines/rules.pipe.md"));
    let text = fs::read_to_string(&rules).unwrap();
    assert!(!r.wait(|_| true).await.changed);

    // New reference data alone is read at the next `refresh`.
    fs::write(&fx, "ccy,rate\nUSD,7.8000\nJPY,0.0600\n").unwrap();
    let start = Instant::now();
    while first(&r.send(Some(KEY_A), GOOD).await.1).as_deref() != Some("6.00") {
        assert!(start.elapsed() < Duration::from_secs(20));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // A new design is not used, however long it is left alone, and neither is data that comes with it.
    fs::write(&rules, text.replace("version = \"1\"", "version = \"2\"").replace("default = \"100\"", "default = \"150\"")).unwrap();
    fs::write(&fx, "ccy,rate\nUSD,7.8000\nJPY,0.0700\n").unwrap();
    let row = r.wait(|s| s.changed).await;
    assert_eq!((row.state.as_str(), row.message.as_str()), ("ready", ""));
    tokio::time::sleep(Duration::from_secs(5)).await;
    let row = r.wait(|_| true).await;
    assert!(row.changed && row.status.unwrap().version == "1");
    let (status, body) = r.send(Some(KEY_A), GOOD).await;
    assert_eq!((status, first(&body).as_deref()), (200, Some("6.00")), "{body}");

    // A design with a mistake is refused when it is chosen, and the earlier one goes on.
    fs::write(&rules, text.replace("type = \"transform.lookup\"", "type = \"transform.nothing\"")).unwrap();
    assert!(view::use_new(r.root(), "price").is_err());
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(first(&r.send(Some(KEY_A), GOOD).await.1).as_deref(), Some("6.00"));

    // Chosen: the design and the data are used.
    fs::write(&rules, text.replace("version = \"1\"", "version = \"2\"").replace("default = \"100\"", "default = \"150\"")).unwrap();
    view::use_new(r.root(), "price").unwrap();
    let row = r.wait(|s| s.status.as_ref().is_some_and(|x| x.version == "2")).await;
    assert!(!row.changed);
    assert_eq!(first(&r.send(Some(KEY_A), GOOD).await.1).as_deref(), Some("1560.00"));

    // One that is off, or unknown, has nothing to choose.
    assert!(view::use_new(r.root(), "nothing").is_err());
    r.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn too_many_calls_are_turned_away() {
    let dir = project();
    let path = dir.path().join("services/price.svc.md");
    fs::write(&path, SERVICE.replace("from =", "max_running = 1\nfrom =")).unwrap();
    let live = std::sync::Arc::new(Live::load_without_keys(dir.path(), "price", "dev", 256).await.unwrap());
    let calls: Vec<_> = (0..30)
        .map(|n| {
            let live = live.clone();
            tokio::spawn(async move { live.call(GOOD.as_bytes(), None, &format!("c{n}")).await.status })
        })
        .collect();
    let mut seen = Vec::new();
    for c in calls {
        seen.push(c.await.unwrap());
    }
    assert!(seen.contains(&200) && seen.contains(&429), "{seen:?}");
    assert!(seen.iter().all(|s| [200, 429].contains(s)), "{seen:?}");
    assert_eq!(live.call(GOOD.as_bytes(), None, "later").await.status, 200);
}

#[test]
fn only_what_can_work_is_switched_on() {
    let dir = project();
    let root = dir.path();
    let rules = root.join("pipelines/rules.pipe.md");
    let good = fs::read_to_string(&rules).unwrap();
    let wrong = |from: &str, to: &str| {
        assert!(good.contains(from), "{from}");
        fs::write(&rules, good.replace(from, to)).unwrap();
        format!("{:#}", view::switch(root, "price", true, true).unwrap_err())
    };
    let sink = |settings: &str| format!("~~~~toml node\nid = \"out\"\ntype = \"sink.db\"\ninput = \"priced\"\nconnection = \"dwh\"\ntable = \"t\"\n{settings}\n~~~~\n\n~~~~toml node\nid = \"priced\"");
    assert!(wrong("~~~~toml node\nid = \"priced\"", &sink("mode = \"insert\"")).contains("mode = \"merge\""));
    let e = wrong("~~~~toml node\nid = \"priced\"", &sink("mode = \"merge\"\nkeys = [\"id\"]\npre_sql = \"DELETE FROM t\""));
    assert!(e.contains("pre_sql"), "{e}");
    let e = wrong("~~~~toml node\nid = \"priced\"", "~~~~toml node\nid = \"out\"\ntype = \"sink.file\"\ninput = \"split.low\"\nuri = \"a.csv\"\n~~~~\n\n~~~~toml node\nid = \"priced\"");
    assert!(e.contains("a service writes no files"), "{e}");
    let e = wrong("limit = {", "biz_date = { type = \"date\", required = true }\nlimit = {");
    assert!(e.contains("calendar"), "{e}");
    let e = wrong("limit = { type = \"int\",", "biz_date = { type = \"date\", default = \"2026-12-22\" }\nlimit = { type = \"int\", from = \"state.x.n\",");
    assert!(e.contains("only for batch runs"), "{e}");
    let e = wrong("[input.txn]\nid = \"string!\"\nccy = \"string!\"\namt = \"decimal(18, 2)!\"\n", "").to_string();
    assert!(e.contains("txn"), "{e}");
    fs::write(&rules, &good).unwrap();
    let file = root.join("services/price.svc.md");
    fs::write(&file, SERVICE.replace("SVC_TEST_A", "SVC_TEST_NONE")).unwrap();
    assert!(view::switch(root, "price", true, true).unwrap_err().to_string().contains("set the environment variable SVC_TEST_NONE"));
    fs::write(&file, SERVICE).unwrap();
    view::switch(root, "price", true, true).unwrap();
    assert_eq!(view::list(root).unwrap()[0].state, "waiting");
    assert!(view::switch(root, "other", true, true).is_err());
}

/// `CLEARPIPE_TEST_DB=postgres:host:port:database:user cargo test -p service -- --ignored`
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn a_call_writes_and_may_be_sent_again() {
    let at = std::env::var("CLEARPIPE_TEST_DB").expect("set CLEARPIPE_TEST_DB=type:host:port:database:user");
    let p: Vec<&str> = at.split(':').collect();
    let dir = project();
    let root = dir.path();
    let connection = |port: &str| {
        format!(
            "[dev.dwh]\ntype = \"{}\"\nhost = \"{}\"\nport = {port}\ndatabase = \"{}\"\nuser = \"{}\"\npassword_env = \"CLEARPIPE_TEST_DB_PASSWORD\"\n",
            p[0], p[1], p[3], p[4]
        )
    };
    fs::write(root.join("connections.toml"), connection(p[2])).unwrap();
    let c = &ir::load_connections(root, "dev").unwrap()["dwh"];
    let mut db = connectors::db::Database::connect(c, "Asia/Hong_Kong").await.unwrap();
    let _ = db.execute("DROP TABLE svc_price").await;
    db.execute("CREATE TABLE svc_price (id VARCHAR(20) PRIMARY KEY, hkd DECIMAL(18, 2), customers BIGINT)").await.unwrap();
    let rules = root.join("pipelines/rules.pipe.md");
    let text = fs::read_to_string(&rules).unwrap();
    let sink = "~~~~toml node\nid = \"out\"\ntype = \"sink.db\"\ninput = \"priced\"\nconnection = \"dwh\"\ntable = \"svc_price\"\nmode = \"merge\"\nkeys = [\"id\"]\n~~~~\n\n~~~~toml test";
    fs::write(&rules, text.replacen("~~~~toml test", sink, 1)).unwrap();

    let live = std::sync::Arc::new(Live::load_without_keys(root, "price", "dev", 256).await.unwrap());
    // The same call many times, next to calls with rows of their own.
    let calls: Vec<_> = (0..12)
        .map(|n| {
            let live = live.clone();
            let body = if n % 2 == 0 { GOOD.to_string() } else { GOOD.replace("t2", &format!("x{n}")) };
            tokio::spawn(async move { live.call(body.as_bytes(), None, &service::live::request_id()).await })
        })
        .collect();
    for c in calls {
        let a = c.await.unwrap();
        assert!(a.status == 200, "{a:?}");
    }
    let q = connectors::db::BoundSql { sql: "SELECT id FROM svc_price ORDER BY id".into(), values: Vec::new() };
    let mut rows = 0;
    db.read_query(&q, &[], false, |b| {
        rows += b.num_rows();
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(rows, 8, "t1, t2 and six of x");
    // Calls that are refused write nothing, and a database that is away is not the caller's fault.
    assert_eq!(live.call(GOOD.replace("JPY", "EUR").as_bytes(), None, "bad").await.status, 422);
    db.execute("DROP TABLE svc_price").await.unwrap();
    fs::write(root.join("connections.toml"), connection("1")).unwrap();
    let live = Live::load_without_keys(root, "price", "dev", 256).await.unwrap();
    let a = live.call(GOOD.as_bytes(), None, "away").await;
    assert_eq!((a.status, a.code.as_str()), (503, "unavailable"), "{a:?}");
    assert!(a.detail.is_some() && !String::from_utf8_lossy(&a.body).contains("dwh"));
}

/// The parameters of the service choose the format file, as they do for a run, not the defaults of
/// the pipeline.
#[tokio::test]
async fn the_parameters_of_a_service_choose_the_format_file() {
    let dir = project();
    let root = dir.path();
    let format = |clean: &str| {
        format!(
            "# Rates\n\n~~~~toml format\nname = \"fx.csv\"\n~~~~\n\n#### Columns\n\n| column | type | from | clean | check | note |\n| --- | --- | --- | --- | --- | --- |\n| ccy | string! | | | | |\n| rate | decimal(9, 4)! | | {clean} | | |\n"
        )
    };
    fs::write(root.join("plain.format.md"), format("")).unwrap();
    fs::write(root.join("one.format.md"), format("'1'")).unwrap();
    let file = root.join("pipelines/rules.pipe.md");
    let rules = fs::read_to_string(&file)
        .unwrap()
        .replace("[params]\n", "[params]\nformat = { type = \"string\", default = \"plain\" }\n")
        .replace("\n[schema]\nccy = \"string!\"\nrate = \"decimal(9, 4)!\"\n", "format_file = \"${param.format}.format.md\"\n");
    fs::write(&file, rules).unwrap();
    let hkd = || async {
        let live = Live::load_without_keys(root, "price", "dev", 256).await.unwrap();
        let a = live.call(GOOD.as_bytes(), None, "r1").await;
        let body: Value = serde_json::from_slice(&a.body).unwrap();
        assert_eq!(a.status, 200, "{body}");
        body["result"][1]["hkd"].clone()
    };
    assert_eq!(hkd().await, json!("1560.00"));
    fs::write(root.join("services/price.svc.md"), SERVICE.replace("SVC_TEST_B\"]\n", "SVC_TEST_B\"]\n\n[params]\nformat = \"one\"\n")).unwrap();
    assert_eq!(hkd().await, json!("200.00"));
    fs::write(root.join("services/price.svc.md"), SERVICE.replace("SVC_TEST_B\"]\n", "SVC_TEST_B\"]\n\n[params]\nformat = \"gone\"\n")).unwrap();
    let wrong = service::live::check(root, "price", "dev");
    assert!(wrong.iter().any(|w| w.contains("gone")), "{wrong:?}");

    // The functions that all format files share are part of the service too.
    fs::write(&file, fs::read_to_string(&file).unwrap().replace("default = \"plain\"", "default = \"shared\"")).unwrap();
    fs::write(root.join("services/price.svc.md"), SERVICE).unwrap();
    fs::write(root.join("shared.format.md"), format("fixed_rate(rate)")).unwrap();
    fs::create_dir_all(root.join("formats")).unwrap();
    let common = |rate: &str| {
        let f = format!("# Shared\n\n~~~~toml fn\nname = \"fixed_rate\"\nparams = [{{ name = \"x\", type = \"string\" }}]\nreturns = \"string\"\nbody = \"'{rate}'\"\n~~~~\n");
        fs::write(root.join("formats/common.md"), f).unwrap();
    };
    common("1");
    let live = Live::load_without_keys(root, "price", "dev", 256).await.unwrap();
    let before = live.stamp_now(root).unwrap();
    assert_eq!(hkd().await, json!("200.00"));
    common("10");
    assert!(live.stamp_now(root).unwrap() != before, "a change in formats/common.md is not seen");
    assert_eq!(hkd().await, json!("2000.00"));
}

#[test]
fn a_service_that_writes_names_its_keys() {
    let dir = project();
    let root = dir.path();
    let sink = |keys: &str| format!("{RULES}\n~~~~toml node\nid = \"save\"\ntype = \"sink.db\"\ninput = \"priced\"\nconnection = \"core\"\ntable = \"public.priced\"\nmode = \"merge\"\n{keys}~~~~\n");
    for (keys, asked) in [("", true), ("keys = [\"id\"]\n", false)] {
        fs::write(root.join("pipelines/rules.pipe.md"), sink(keys)).unwrap();
        let wrong = service::live::check(root, "price", "dev");
        assert_eq!(wrong.iter().any(|w| w.contains("keys")), asked, "{wrong:?}");
    }
}

/// Another system sends its own names: checked, tried, saved and called.
#[tokio::test]
async fn a_body_with_other_names() {
    let dir = project();
    let root = dir.path();
    let file = root.join("services/price.svc.md");
    let good = SERVICE.replace("from = \"api\"\n", "from = \"api\"   # calls\n");
    fs::write(&file, &good).unwrap();
    let body = r#"{"bank":"X","deals":[{"ref":"t2","money":{"ccy":"USD","amt":"200.00"}},{"ref":"t1","money":{"ccy":"JPY","amt":"100"}}],"cust":[]}"#;
    let maps = |v: Value| serde_json::from_value::<service::mapping::Maps>(v).unwrap();
    let map = json!({"txn": {"rows": "deals", "columns": {"id": "ref", "ccy": "money/ccy", "amt": "money/amt"}}, "cust": {"columns": {"name": "name"}}});

    // Tried before it is saved.
    assert_eq!(service::live::try_body(root, "price", None, body.as_bytes()).unwrap().unwrap_err().code, "unknown_input");
    let t = service::live::try_body(root, "price", Some(maps(map.clone())), body.as_bytes()).unwrap().unwrap();
    assert!(String::from_utf8(t.rows).unwrap().starts_with(r#"{"cust":[],"txn":[{"id":"t2","ccy":"USD","amt":"200.00"}"#));
    assert_eq!(t.leftover.unused, ["bank"]);

    // What does not fit is not saved.
    let wrong = service::mapping::save(root, "price", &maps(json!({"txn": {"columns": {"idd": "ref"}}}))).unwrap_err();
    assert!(wrong.to_string().contains("idd"), "{wrong}");
    assert_eq!(fs::read_to_string(&file).unwrap(), good);
    service::mapping::save(root, "price", &maps(map)).unwrap();
    let text = fs::read_to_string(&file).unwrap();
    let written = "\n[map.txn]\nrows = \"deals\"\n\n[map.txn.columns]\nid = \"ref\"\nccy = \"money/ccy\"\namt = \"money/amt\"\n~~~~\n";
    assert_eq!(text, good.replace("\n~~~~\n", &format!("\n{written}")).replace("]\n\n\n", "]\n\n"), "{text}");
    assert_eq!(service::live::check(root, "price", "dev"), Vec::<String>::new());

    let live = Live::load_without_keys(root, "price", "dev", 256).await.unwrap();
    let a = live.call(body.as_bytes(), None, "r1").await;
    let answer: Value = serde_json::from_slice(&a.body).unwrap();
    assert_eq!(answer["result"], json!([{"id": "t1", "hkd": "5.20", "customers": 0}, {"id": "t2", "hkd": "1560.00", "customers": 0}]), "{answer}");
    assert_eq!(live.call(GOOD.as_bytes(), None, "r2").await.code, "missing_input");
    assert_eq!(live.describe()["body"]["deals"][0]["money"]["amt"], "decimal(18, 2)!");
    let detail = view::detail(root, "price").unwrap();
    assert_eq!(detail["map"]["txn"]["rows"], "deals");

    // Remarks stay, and without maps the file is as it was.
    fs::write(&file, text.replace("id = \"ref\"", "id = \"ref\"  # their number")).unwrap();
    service::mapping::save(root, "price", &maps(json!({"txn": {"rows": "deals", "columns": {"id": "number", "amt": "amt"}}}))).unwrap();
    let text = fs::read_to_string(&file).unwrap();
    assert!(text.contains("id = \"number\"  # their number\n~~~~"), "{text}");
    service::mapping::save(root, "price", &maps(json!({"txn": {"columns": {"id": "number"}}}))).unwrap();
    let text = fs::read_to_string(&file).unwrap();
    assert!(text.contains("[map.txn.columns]") && !text.contains("[map.txn]"), "{text}");
    service::mapping::save(root, "price", &maps(json!({}))).unwrap();
    assert_eq!(fs::read_to_string(&file).unwrap(), good);

    // A mistake in the file is found by the check.
    fs::write(&file, good.replace("\n~~~~\n", "\n\n[map.trade]\nrows = \"deals\"\n~~~~\n")).unwrap();
    assert!(service::live::check(root, "price", "dev")[0].contains("it can be: cust, txn"));
}

/// The answer can be seen before anything is switched on, and nothing is written for it. The
/// database here does not exist, so a connection would fail.
#[tokio::test]
async fn an_answer_without_writing() {
    let dir = project();
    let root = dir.path();
    let rules = root.join("pipelines/rules.pipe.md");
    let text = fs::read_to_string(&rules).unwrap();
    let sink = "~~~~toml node\nid = \"out\"\ntype = \"sink.db\"\ninput = \"priced\"\nconnection = \"dwh\"\ntable = \"svc_price\"\nmode = \"merge\"\nkeys = [\"id\"]\n~~~~\n\n~~~~toml node\nid = \"wrong\"\ntype = \"transform.sql\"\nsql = \"SELECT id FROM main\"\n\n[inputs]\nmain = \"out.reject\"\n~~~~\n\n~~~~toml test";
    let text = text.replacen("~~~~toml test", sink, 1).replace("low = \"split.low\"", "low = \"split.low\", rejected = \"wrong\"");
    fs::write(&rules, text).unwrap();
    fs::write(root.join("connections.toml"), "[dev.dwh]\ntype = \"postgres\"\nhost = \"127.0.0.1\"\nport = 1\ndatabase = \"x\"\nuser = \"x\"\npassword_env = \"NOT_SET\"\n").unwrap();

    let t = service::live::try_reply(root, "price", None, GOOD.as_bytes(), "dev", 256).await.unwrap().unwrap();
    let answer: Value = serde_json::from_slice(&t.body).unwrap();
    assert_eq!(answer, json!({"result": [{"id": "t1", "hkd": "5.20", "customers": 1}, {"id": "t2", "hkd": "1560.00", "customers": 1}], "low": [{"id": "t3"}]}));
    assert_eq!((t.writes, t.unknown), (vec!["out".to_string()], vec!["rejected".to_string()]));

    let no_rate = service::live::try_reply(root, "price", None, GOOD.replace("JPY", "EUR").as_bytes(), "dev", 256).await.unwrap().unwrap_err();
    assert_eq!(no_rate.code, "refused_by_rules");
    let wrong = service::live::try_reply(root, "price", None, b"{}", "dev", 256).await.unwrap().unwrap_err();
    assert_eq!(wrong.code, "missing_input");

    let shape = service::live::reply_columns(root, "price", "dev").await.unwrap();
    assert_eq!(shape["outputs"][0]["name"], "result");
    let columns: Vec<_> = shape["outputs"][0]["columns"].as_array().unwrap().iter().map(|c| (c["name"].as_str().unwrap(), c["type"].as_str().unwrap())).collect();
    assert_eq!(columns, [("id", "string"), ("hkd", "decimal(18, 2)"), ("customers", "int")]);
}

/// Sends a body as it is, and gives the status, the type and the text of the answer.
async fn post(url: String, headers: &[(&str, &str)], body: Vec<u8>) -> (u16, String, String) {
    let headers: Vec<(String, String)> = headers.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
    tokio::task::spawn_blocking(move || {
        let agent: ureq::Agent = ureq::Agent::config_builder().http_status_as_error(false).proxy(None).build().into();
        let mut r = agent.post(&url);
        for (k, v) in headers {
            r = r.header(k, v);
        }
        let mut answer = r.send(&body[..]).unwrap();
        let kind = answer.headers()["content-type"].to_str().unwrap().to_string();
        (answer.status().as_u16(), kind, answer.body_mut().read_to_string().unwrap())
    })
    .await
    .unwrap()
}

const XML: &str = r#"<b:PriceRequest xmlns:b="urn:bank"><b:txn><b:id>t2</b:id><b:ccy>USD</b:ccy><b:amt>200.00</b:amt></b:txn><b:txn><b:id>t1 &amp; 陳</b:id><b:ccy>JPY</b:ccy><b:amt> 100 </b:amt></b:txn><b:txn><b:id>t3</b:id><b:ccy>USD</b:ccy><b:amt>99.99</b:amt></b:txn><b:cust><b:cust_id>c1</b:cust_id></b:cust></b:PriceRequest>"#;
const PRICED: &str = r#"<PriceResponse xmlns="urn:bank"><result><id>t1 &amp; 陳</id><hkd>5.20</hkd><customers>1</customers></result><result><id>t2</id><hkd>1560.00</hkd><customers>1</customers></result><low><id>t3</id></low></PriceResponse>"#;
const DECLARED: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n";

fn in_soap(space: &str, header: &str, body: &str) -> String {
    format!("{DECLARED}<soap:Envelope xmlns:soap=\"{space}\">{header}<soap:Body>{body}</soap:Body></soap:Envelope>")
}

#[tokio::test(flavor = "multi_thread")]
async fn xml_and_soap_are_answered_in_kind() {
    let r = Running::start().await;
    let url = format!("{}/service/price", r.url);
    let key = ("X-Api-Key", KEY_A);
    let call = |headers: Vec<(&'static str, &'static str)>, body: String| {
        let (url, headers) = (url.clone(), [vec![key], headers].concat());
        async move { post(url, &headers, body.into_bytes()).await }
    };

    // The same service takes all three.
    assert_eq!(r.send(Some(KEY_A), GOOD).await.0, 200);
    let got = call(vec![], XML.to_string()).await;
    assert_eq!(got, (200, "application/xml;charset=utf-8".into(), format!("{DECLARED}{PRICED}")));
    for (space, kind) in [(ir::SOAP_11, "text/xml;charset=utf-8"), (ir::SOAP_12, "application/soap+xml;charset=utf-8")] {
        let got = call(vec![("Content-Type", kind)], in_soap(space, "<soap:Header><x/></soap:Header>", XML)).await;
        assert_eq!(got, (200, kind.to_string(), in_soap(space, "", PRICED)));
    }
    // Another encoding.
    let (big5, ..) = encoding_rs::BIG5.encode(XML);
    assert_eq!(post(url.clone(), &[key, ("Content-Type", "text/xml; charset=big5")], big5.to_vec()).await.0, 200);
    // Without a namespace, and with an input that has no rows.
    let plain = "<call><txn><id>t1</id><ccy>JPY</ccy><amt>100</amt></txn></call>";
    let (status, _, text) = call(vec![], plain.to_string()).await;
    assert_eq!((status, text), (200, format!("{DECLARED}<callResponse><result><id>t1</id><hkd>5.20</hkd><customers>0</customers></result></callResponse>")));

    // Mistakes come back in the same form.
    let fault = |space: &str, kind: &str, code: &str, text: &str| match kind {
        "1.1" => in_soap(space, "", &format!("<soap:Fault><faultcode>soap:{code}</faultcode><faultstring>{text}</faultstring>")),
        _ => in_soap(space, "", &format!("<soap:Fault><soap:Code><soap:Value>soap:{code}</soap:Value></soap:Code><soap:Reason><soap:Text xml:lang=\"en\">{text}")),
    }
    .split("</soap:Body>")
    .next()
    .unwrap()
    .to_string();
    let wrong = XML.replace("<b:amt>200.00</b:amt>", "<b:amount>200.00</b:amount>");
    let why = "PriceRequest/txn[0]: unknown column 'amount' (columns: id, ccy, amt)";
    let (status, _, text) = call(vec![], wrong.clone()).await;
    assert_eq!((status, text), (400, format!("{DECLARED}<error><code>unknown_column</code><message>{why}</message></error>")));
    let (status, _, text) = call(vec![], in_soap(ir::SOAP_11, "", &wrong)).await;
    assert_eq!(status, 500);
    assert!(text.starts_with(&fault(ir::SOAP_11, "1.1", "Client", why)) && text.contains("<detail><error><code>unknown_column</code></error></detail>"), "{text}");
    let (status, _, text) = call(vec![], in_soap(ir::SOAP_12, "", &wrong)).await;
    assert!(status == 400 && text.starts_with(&fault(ir::SOAP_12, "1.2", "Sender", why)), "{status} {text}");
    let (status, _, text) = call(vec![], in_soap(ir::SOAP_11, "", &XML.replace("JPY", "EUR"))).await;
    assert!(status == 500 && text.contains("LOOKUP_MISS") && text.contains("soap:Client"), "{status} {text}");
    let must = "<soap:Header><w:Security xmlns:w=\"urn:w\" soap:mustUnderstand=\"1\"/></soap:Header>";
    let (_, _, text) = call(vec![], in_soap(ir::SOAP_11, must, XML)).await;
    assert!(text.contains("soap:MustUnderstand") && text.contains("'Security'"), "{text}");
    let (status, _, text) = post(url.clone(), &[("Content-Type", "text/xml"), ("SOAPAction", "\"\"")], XML.into()).await;
    assert!(status == 401 && text.contains("<faultcode>soap:Client</faultcode>"), "{status} {text}");
    for (bad, code) in [
        ("<a><b></a>".to_string(), "invalid_xml"),
        (format!("<!DOCTYPE a [<!ENTITY e SYSTEM \"file:///etc/passwd\">]>{}", XML.replace("t2", "&e;")), "invalid_xml"),
        (XML.replace("t2", "&e;"), "invalid_xml"),
        ("<call/>".to_string(), "missing_input"),
        (XML.replace("<b:id>t2</b:id>", "<b:id>t2</b:id><b:id>t4</b:id>"), "invalid_value"),
        (XML.replace("<b:id>t2</b:id>", "<b:id/>"), "missing_value"),
        (XML.replace("200.00", "200.005"), "invalid_value"),
        (XML.replace("b:cust>", "b:customer>"), "unknown_input"),
    ] {
        let (status, _, text) = call(vec![], bad.clone()).await;
        assert!(status == 400 && text.contains(&format!("<code>{code}</code>")), "{bad}\n{status} {text}");
    }
    r.stop().await;
}

#[test]
fn a_map_fits_json_and_xml() {
    let dir = project();
    let map = "\n[map.txn]\nrows = \"order/item\"\n\n[map.txn.columns]\nid = \"@no\"\nccy = \"amt/@ccy\"\n\n[map.cust]\nrows = \"order\"\n\n[map.cust.columns]\ncust_id = \"../by\"\n~~~~\n";
    let text = SERVICE.strip_suffix("~~~~\n").unwrap().to_string() + map;
    fs::write(dir.path().join("services/price.svc.md"), text).unwrap();
    let rows = |body: &str| {
        let t = service::live::try_body(dir.path(), "price", None, body.as_bytes()).unwrap().unwrap();
        (String::from_utf8(t.rows).unwrap(), t.leftover.unused.join(","))
    };
    let items = "<item no=\"t1\"><amt ccy=\"HKD\">1.50</amt><day/></item><item no=\"t2\"><amt ccy=\"JPY\">2</amt></item>";
    let want = r#"{"cust":[{"cust_id":"c1","name":null}],"txn":[{"id":"t1","ccy":"HKD","amt":"1.50"},{"id":"t2","ccy":"JPY","amt":"2.00"}]}"#;
    // The places may begin at the outermost element or in it.
    assert_eq!(rows(&format!("<call><by>c1</by><order>{items}</order></call>")), (want.to_string(), "call/order/item/day".to_string()));
    let json = r#"{"by":"c1","order":{"item":[{"@no":"t1","amt":{"@ccy":"HKD","":"1.50"}}]}}"#;
    assert!(service::live::try_body(dir.path(), "price", None, json.as_bytes()).unwrap().is_err(), "only XML has text beside attributes");
    let text = fs::read_to_string(dir.path().join("services/price.svc.md")).unwrap();
    fs::write(dir.path().join("services/price.svc.md"), text.replace("\"order", "\"call/order")).unwrap();
    assert_eq!(rows(&format!("<call><by>c1</by><order>{items}</order></call>")).0, want);
}

/// The caller gets the message of the rule and nothing about how the pipeline is built.
#[tokio::test]
async fn a_rule_can_refuse_with_its_own_message() {
    let dir = project();
    let root = dir.path();
    let rules = root.join("pipelines/rules.pipe.md");
    let text = fs::read_to_string(&rules).unwrap();
    let column = "| amt | decimal(18, 2) | amt |";
    assert_eq!(text.matches(column).count(), 1);
    fs::write(&rules, text.replace(column, "| amt | decimal(18, 2) | CASE WHEN ccy = 'JPY' THEN fail(concat(id, ' is in a currency that we do not trade')) ELSE amt END |")).unwrap();
    let refused = service::live::try_reply(root, "price", None, GOOD.as_bytes(), "dev", 256).await.unwrap().unwrap_err();
    assert_eq!((refused.code, refused.message.as_str()), ("refused_by_rules", "t1 is in a currency that we do not trade"));
    let rest = GOOD.replace("JPY", "USD");
    service::live::try_reply(root, "price", None, rest.as_bytes(), "dev", 256).await.unwrap().unwrap();
}
