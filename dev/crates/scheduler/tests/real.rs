//! The real engine and real HTTP calls.
mod common;

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::*;
use scheduler::runner::{Call, Class, LocalRunner, Outcome, Runner, Task, Work};
use scheduler::{Project, Scheduler};

/// A web server that answers from a script and remembers the requests, headers included.
fn server(answer: impl Fn(&str, usize) -> (u16, String) + Send + 'static) -> (String, Arc<Mutex<Vec<String>>>) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&seen);
    std::thread::spawn(move || {
        for s in l.incoming() {
            let mut s = s.unwrap();
            let mut r = BufReader::new(s.try_clone().unwrap());
            let (mut text, mut len) = (String::new(), 0);
            loop {
                let mut line = String::new();
                if r.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                    break;
                }
                if let Some(n) = line.to_lowercase().strip_prefix("content-length:") {
                    len = n.trim().parse().unwrap();
                }
                text.push_str(&line);
            }
            let mut body = vec![0; len];
            r.read_exact(&mut body).unwrap();
            text.push_str(&String::from_utf8(body).unwrap());
            let n = log.lock().unwrap().len();
            log.lock().unwrap().push(text.clone());
            let (code, reply) = answer(&text, n);
            if code == 0 {
                continue; // hang up without an answer
            }
            write!(s, "HTTP/1.1 {code} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}", reply.len()).unwrap();
        }
    });
    (base, seen)
}

fn call(url: String, wait: &str, repeatable: bool) -> Outcome {
    let c = Call {
        method: "POST".into(),
        url,
        token: Some("s3cret".into()),
        request_id: "r-1".into(),
        body: serde_json::json!({ "biz_date": "2026-12-22" }),
        repeatable,
        wait: wait.into(),
        poll: None,
    };
    let t = Task { batch_id: 1, job_id: "x".into(), attempt: 1, timeout: None, live: Arc::default(), work: Work::Call(c) };
    LocalRunner.run(t, &|_| ())
}

fn class(o: Outcome) -> Class {
    match o {
        Outcome::Failed { class, .. } => class,
        o => panic!("{o:?}"),
    }
}

#[test]
fn answers_from_the_other_side_are_understood() {
    let (base, seen) = server(|r, _| {
        let path = r.split(' ').nth(1).unwrap();
        match path.trim_start_matches('/') {
            "ok" => (200, String::new()),
            "hang" => (0, String::new()),
            "jump" => (200, r#"{"status_url":"http://elsewhere.example/1"}"#.into()),
            code => (code.parse().unwrap(), "說明".into()),
        }
    });
    assert_eq!(call(format!("{base}/ok"), "no", false), Outcome::done());
    assert_eq!(call(format!("{base}/202"), "callback", false), Outcome::Waiting { poll_url: None });
    let got = |p: &str, rep| class(call(format!("{base}/{p}"), "no", rep));
    assert_eq!([got("422", false), got("401", false), got("302", false), got("503", false)], [Class::Data, Class::Config, Class::Config, Class::Machine]);
    // Whether an unclear failure may be sent again depends on the other side.
    assert_eq!([got("500", false), got("500", true), got("hang", false), got("hang", true)], [Class::Unsure, Class::Machine, Class::Unsure, Class::Machine]);
    assert_eq!(class(call("http://127.0.0.1:1/x".into(), "no", false)), Class::Machine);
    assert_eq!(class(call(format!("{base}/jump"), "poll", false)), Class::Config);
    let first = seen.lock().unwrap()[0].to_lowercase();
    assert!(first.contains("idempotency-key: r-1") && first.contains("authorization: bearer s3cret"), "{first}");
}

fn until(s: &Scheduler, what: &str, ok: impl Fn(&Scheduler) -> bool) {
    let end = Instant::now() + Duration::from_secs(30);
    while !ok(s) {
        s.round(false).unwrap();
        assert!(Instant::now() < end, "never happened: {what}\n{:#}", s.detail("eod", None, Some(d("2026-12-22")), None, None).unwrap()["batch"]);
        s.wait(Duration::from_millis(20));
    }
}

#[test]
fn a_schedule_runs_pipelines_and_calls_end_to_end() {
    let t = project();
    let (base, seen) = server(|r, _| match r.split(' ').next() {
        Some("POST") => (202, r#"{"status_url":"/"}"#.replace("\"/\"", &format!("\"http://{}/st\"", r.lines().find(|l| l.to_lowercase().starts_with("host:")).unwrap()[5..].trim()))),
        _ => (200, r#"{"status":"done"}"#.into()),
    });
    let data = t.path().join("data");
    fs::write(data.join("in_20261222.csv"), "id,amount\n1,10.00\n2,20.50\n").unwrap();
    let checked = PIPE.replace("PIPE", "b")
        + "\n~~~~toml test\nid = \"same\"\ntype = \"contract\"\nassert = \"src.COUNT() == snk.COUNT()\"\non_fail = \"fail_job\"\n~~~~\n"
        + "\n~~~~toml test\nid = \"one_row\"\ntype = \"contract\"\nassert = \"src.COUNT() == 1\"\non_fail = \"warn\"\n~~~~\n";
    fs::write(t.path().join("pipelines/b.pipe.md"), &checked).unwrap();
    schedule(
        t.path(),
        "eod",
        "calendar = \"hkg\"\n[params]\nregion = \"HK\"",
        &[
            "id = \"one\"\npipeline = \"a.pipe.md\"\nrequire = { all = [ { file = \"${env.dir}/in_${param.biz_date}.csv\" } ] }",
            "id = \"two\"\npipeline = \"b.pipe.md\"\nafter = [\"one\"]",
            &format!("id = \"tell\"\ncall = \"POST {base}/x/${{param.region}}\"\nwait = \"poll\"\nafter = [\"two\"]"),
        ],
    );
    let begun = Instant::now();
    let mut p = Project::open(t.path()).unwrap();
    p.settings = scheduler::Settings { poll_every_ms: 50, ..settings(t.path()) };
    let clock = move || hk("2026-12-22 23:00") + begun.elapsed().as_millis() as i64;
    let s = Scheduler::with(p, Arc::new(LocalRunner), Box::new(clock)).unwrap();
    s.take_over().unwrap();
    s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    let status = |s: &Scheduler| s.detail("eod", None, Some(d("2026-12-22")), None, None).unwrap()["date_status"].as_str().unwrap().to_string();
    until(&s, "done", |s| status(s) == "done");
    for p in ["a", "b"] {
        let out = fs::read_to_string(data.join(format!("out/{p}_HK_20261222.csv"))).unwrap();
        assert_eq!(out.lines().count(), 3, "{out}");
    }
    let v = s.detail("eod", None, Some(d("2026-12-22")), None, None).unwrap();
    assert_eq!(v["batch"]["jobs"][0]["rows"], 2);
    assert_eq!(v["batch"]["jobs"][1]["message"], "RECONCILIATION_CONTRACT_FAILED [one_row]: row count mismatch: lhs=2 != rhs=1 (only a warning)");
    let nodes = v["batch"]["jobs"][0]["nodes"].as_array().unwrap();
    assert!(nodes.iter().any(|n| n["node"] == "snk" && n["rows"] == 2), "{nodes:?}");
    let calls = seen.lock().unwrap();
    assert!(calls[0].starts_with("POST /x/HK ") && calls[1].starts_with("GET /st "), "{calls:?}");
}

/// A dimension with history takes its days in any order: a missed one, then a corrected one.
#[test]
fn days_of_a_dimension_can_be_filled_in_and_corrected_later() {
    let t = project();
    let data = t.path().join("data");
    let dim = "\n~~~~toml node\nid = \"dim\"\ntype = \"transform.scd2\"\ninput = \"src\"\n\
               target_uri = \"${env.dir}/dim\"\nbusiness_keys = [\"id\"]\ntracked_cols = [\"amount\"]\n~~~~\n";
    let pipe = PIPE.replace("PIPE", "a").replace("input = \"src\"", "input = \"dim\"") + dim;
    fs::write(t.path().join("pipelines/a.pipe.md"), pipe).unwrap();
    schedule(t.path(), "eod", "calendar = \"hkg\"", &["id = \"one\"\npipeline = \"a.pipe.md\""]);
    let input = |day: &str, amount: &str| {
        fs::write(data.join(format!("in_{}.csv", day.replace('-', ""))), format!("id,amount\n1,{amount}\n")).unwrap();
    };
    for (day, amount) in [("2026-12-21", "1.00"), ("2026-12-22", "2.00"), ("2026-12-23", "3.00")] {
        input(day, amount);
    }
    let mut p = Project::open(t.path()).unwrap();
    p.settings = settings(t.path());
    let s = Scheduler::with(p, Arc::new(LocalRunner), Box::new(|| hk("2026-12-23 23:00"))).unwrap();
    s.take_over().unwrap();
    let job = |day: &str| s.detail("eod", None, Some(d(day)), None, None).unwrap()["batch"]["jobs"][0].clone();
    let run = |day: &str| {
        s.start("eod", d(day), None, &[], true, "me").unwrap();
        until(&s, day, |_| ["done", "failed"].contains(&job(day)["status"].as_str().unwrap()));
        let j = job(day);
        assert_eq!(j["status"], "done", "{j:#}");
        j["message"].as_str().unwrap_or_default().to_string()
    };
    run("2026-12-21");
    run("2026-12-23");
    assert!(run("2026-12-22").contains("(2026-12-23 to 2026-12-23)"));
    input("2026-12-21", "9.00");
    assert!(run("2026-12-21").contains("2 later days (2026-12-22 to 2026-12-23)"));
    // The dimension of the last day follows from all corrected days; running it again shows that.
    run("2026-12-23");
    let out = fs::read_to_string(data.join("out/a_XX_20261223.csv")).unwrap();
    assert!(out.contains("3.00") && out.contains("2026-12-23"), "{out}");
    for day in ["2026-12-21", "2026-12-22", "2026-12-23"] {
        assert!(data.join(format!("dim/_inputs/{day}.parquet")).exists());
    }
}

#[test]
fn old_and_new_are_compared_by_a_schedule() {
    let t = project();
    fs::create_dir_all(t.path().join("compares")).unwrap();
    let at = t.path().join("data");
    let side = |s: &str| format!("[{s}]\nuri = \"{}/{s}_${{param.biz_date}}.csv\"\n", at.to_str().unwrap().replace('\\', "/"));
    fs::write(t.path().join("compares/loans.compare.md"), format!("# Loans\n\n~~~~toml compare\nid = \"loans\"\nkey = [\"id\"]\n{}{}~~~~\n", side("old"), side("new"))).unwrap();
    schedule(t.path(), "both", "calendar = \"daily\"", &["id = \"one\"\ncompare = \"loans\""]);
    let put = |side: &str, day: &str, amount: &str| fs::write(at.join(format!("{side}_{day}.csv")), format!("id,amount\n1,{amount}\n2,5\n")).unwrap();
    put("old", "20261221", "3");
    put("new", "20261221", "3.00");
    put("old", "20261222", "3");
    put("new", "20261222", "4");
    let mut p = Project::open(t.path()).unwrap();
    p.settings = settings(t.path());
    let s = Scheduler::with(p, Arc::new(LocalRunner), Box::new(|| hk("2026-12-23 23:00"))).unwrap();
    s.take_over().unwrap();
    let run = |day: &str| {
        s.start("both", d(day), None, &[], true, "me").unwrap();
        let job = || s.detail("both", None, Some(d(day)), None, None).unwrap()["batch"]["jobs"][0].clone();
        until(&s, day, |_| ["done", "failed"].contains(&job()["status"].as_str().unwrap()));
        job()
    };
    let same = run("2026-12-21");
    assert_eq!(same["status"], "done", "{same:#}");
    // A difference is a result, not a failure: whatever comes after goes on.
    let other = run("2026-12-22");
    assert_eq!(other["status"], "done", "{other:#}");
    assert!(other["message"].as_str().unwrap().contains('1'), "{other:#}");
    // Without the data there is nothing to say.
    let none = run("2026-12-23");
    assert_eq!(none["status"], "failed", "{none:#}");
    let p = s.project();
    let place = compare::Place { design: &p.design, defaults: &p.defaults, env: &p.settings.env };
    let passed: Vec<bool> = place.kept("loans").unwrap().history(9).unwrap().values().map(|(_, v)| v.passed).collect();
    assert_eq!(passed, [true, false, false]);
}

#[test]
fn a_missing_source_file_stops_without_pointless_retries() {
    let t = project();
    schedule(t.path(), "eod", "calendar = \"hkg\"", &["id = \"one\"\npipeline = \"a.pipe.md\""]);
    let mut p = Project::open(t.path()).unwrap();
    p.settings = settings(t.path());
    let s = Scheduler::with(p, Arc::new(LocalRunner), Box::new(|| hk("2026-12-22 23:00"))).unwrap();
    s.take_over().unwrap();
    s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    let job = |s: &Scheduler| s.detail("eod", None, Some(d("2026-12-22")), None, None).unwrap()["batch"]["jobs"][0].clone();
    until(&s, "failed", |s| job(s)["status"] == "failed" || job(s)["status"] == "retry");
    let j = job(&s);
    assert_eq!((j["status"].as_str(), j["class"].as_str()), (Some("failed"), Some("data")), "{j:#}");
}

/// A run that fails while its SQL is not committed yet is undone and may be retried: the person's own
/// SQL counts once. Needs a PostgreSQL server:
/// `CLEARPIPE_TEST_PG=host:port:database:user cargo test -p scheduler --test real -- --ignored`
#[test]
#[ignore]
fn own_sql_takes_effect_once_however_often_the_run_is_retried() {
    let t = project();
    let at = std::env::var("CLEARPIPE_TEST_PG").expect("set CLEARPIPE_TEST_PG=host:port:database:user");
    let v: Vec<&str> = at.split(':').collect();
    let conn = format!(
        "[dev.db]\ntype = \"postgres\"\nhost = \"{}\"\nport = {}\ndatabase = \"{}\"\nuser = \"{}\"\npassword_env = \"CLEARPIPE_TEST_PG_PASSWORD\"\n",
        v[0], v[1], v[2], v[3]
    );
    fs::write(t.path().join("connections.toml"), conn).unwrap();
    fs::write(t.path().join("data/in_20261222.csv"), "id,amount\na,1.00\nb,2.00\n").unwrap();
    let node = |body: &str| format!("\n~~~~toml node\nconnection = \"db\"\n{body}\n~~~~\n");
    // The first call fails like a deadlock does; a sequence is not undone, so the second call passes.
    let setup = r#"id = "setup"
type = "exec.db"
sql = """DROP TABLE IF EXISTS sched_log; CREATE TABLE sched_log (what text);
DROP TABLE IF EXISTS sched_rows; CREATE TABLE sched_rows (id text, amount numeric(18, 2));
DROP SEQUENCE IF EXISTS sched_n; CREATE SEQUENCE sched_n;
CREATE OR REPLACE FUNCTION sched_once() RETURNS void LANGUAGE plpgsql AS '
  BEGIN IF nextval(''sched_n'') = 1 THEN RAISE EXCEPTION ''busy'' USING ERRCODE = ''40P01''; END IF; END'""""#;
    let load = r#"id = "tab"
type = "sink.db"
input = "src"
table = "public.sched_rows"
pre_sql = "INSERT INTO sched_log VALUES ('before')"
post_sql = "SELECT sched_once()""#;
    let step = r#"id = "step"
type = "exec.db"
sql = "INSERT INTO sched_log VALUES ('step')"
after = ["tab"]"#;
    let check = r#"id = "log"
type = "source.db"
sql = "SELECT (SELECT count(*) FROM sched_log) AS logs, (SELECT count(*) FROM sched_rows) AS rows, (SELECT last_value FROM sched_n) AS tries""#;
    let head = |name: &str| PIPE.replace("PIPE", name).split("\n~~~~toml node").next().unwrap().to_string();
    let out = "\n~~~~toml node\nid = \"snk\"\ntype = \"sink.file\"\ninput = \"log\"\nuri = \"${env.dir}/out/log.csv\"\n~~~~\n";
    fs::write(t.path().join("pipelines/setup.pipe.md"), head("setup") + &node(setup)).unwrap();
    fs::write(t.path().join("pipelines/load.pipe.md"), PIPE.replace("PIPE", "load") + &node(load) + &node(step)).unwrap();
    fs::write(t.path().join("pipelines/check.pipe.md"), head("check") + &node(check) + out).unwrap();
    schedule(
        t.path(),
        "eod",
        "calendar = \"hkg\"",
        &[
            "id = \"setup\"\npipeline = \"setup.pipe.md\"",
            "id = \"load\"\npipeline = \"load.pipe.md\"\nafter = [\"setup\"]",
            "id = \"check\"\npipeline = \"check.pipe.md\"\nafter = [\"load\"]",
        ],
    );
    let mut p = Project::open(t.path()).unwrap();
    p.settings = settings(t.path());
    p.settings.retry_wait_ms = 10;
    let s = Scheduler::for_project(p).unwrap();
    assert!(s.take_over().unwrap());
    let id = s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    until(&s, "finished", |s| !s.active(&[id]).unwrap());
    let events = scheduler::state::events(&s.db(), id).unwrap();
    let log = fs::read_to_string(t.path().join("data/out/log.csv")).unwrap_or_else(|e| panic!("{e}: {events:#?}"));
    assert_eq!(log.trim().lines().last(), Some("2,2,2"), "{events:#?}");
}

/// A mail server without encryption or sign-in that keeps every message.
fn mail_server() -> (u16, Arc<Mutex<Vec<String>>>) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&seen);
    std::thread::spawn(move || {
        for s in l.incoming() {
            let mut s = s.unwrap();
            let r = BufReader::new(s.try_clone().unwrap());
            s.write_all(b"220 test\r\n").unwrap();
            let (mut text, mut data) = (String::new(), false);
            for line in r.lines() {
                let line = line.unwrap();
                text.push_str(&format!("{line}\n"));
                let answer = match line.to_ascii_uppercase() {
                    _ if data && line != "." => continue,
                    _ if data => {
                        data = false;
                        "250 kept"
                    }
                    l if l.starts_with("DATA") => {
                        data = true;
                        "354 go on"
                    }
                    l if l.starts_with("QUIT") => break,
                    _ => "250 ok",
                };
                s.write_all(format!("{answer}\r\n").as_bytes()).unwrap();
            }
            log.lock().unwrap().push(text);
        }
    });
    (port, seen)
}

#[test]
fn failures_are_told_by_mail_and_in_a_channel() {
    let t = project();
    let (port, mails) = mail_server();
    // The first post is refused, so it is sent again later. The second is answered late, while the
    // clock already moves on, which must not send it twice.
    let (url, posts) = server(|_, n| {
        if n == 1 {
            std::thread::sleep(Duration::from_millis(150));
        }
        if n == 0 { (500, "busy".into()) } else { (200, "ok".into()) }
    });
    std::env::set_var("OPS_CHAT", format!("{url}/hook/secret"));
    fs::write(
        t.path().join("clearpipe.toml"),
        format!("[scheduler]\npublic_url = \"http://etl:7421\"\n[mail]\nserver = \"127.0.0.1:{port}\"\nfrom = \"ETL <etl@example.com>\"\n"),
    )
    .unwrap();
    schedule(
        t.path(),
        "eod",
        "calendar = \"hkg\"\nalert = [\"ops@example.com\", \"ops_chat\"]",
        &[
            "id = \"bad\"\npipeline = \"a.pipe.md\"",
            "id = \"slow\"\npipeline = \"b.pipe.md\"",
            "id = \"late\"\npipeline = \"c.pipe.md\"",
            "id = \"halt\"\npipeline = \"c.pipe.md\"",
        ],
    );
    let b = bench(t.path(), "2026-12-22 23:00", |s| match s.job.as_str() {
        "slow" => Outcome::done(),
        _ => Outcome::failed(Class::Data, "合計不符"),
    });
    b.fake.stay_computing();
    ["slow", "late", "halt"].iter().for_each(|j| b.fake.hold(j));
    let id = b.s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.until("first mail", |_| mails.lock().unwrap().len() == 1 && posts.lock().unwrap().len() == 1);
    b.fake.let_go("late");
    b.s.stop(id, Some("halt")).unwrap();
    b.until("more failed", |b| ["late", "halt"].iter().all(|j| b.job("eod", "2026-12-22", j).status == "failed"));
    b.idle();
    assert_eq!(mails.lock().unwrap().len(), 1, "a second failure within ten minutes waits");
    b.fake.let_go("slow");
    b.until("batch ended", |b| b.status("eod", "2026-12-22") == "failed");
    b.until("second mail", |_| mails.lock().unwrap().len() == 2);
    b.later(61);
    b.until("channel", |_| posts.lock().unwrap().len() == 3);
    b.later(100_000);
    b.idle();
    assert_eq!((mails.lock().unwrap().len(), posts.lock().unwrap().len()), (2, 3), "nothing is sent twice");
    let mail = mails.lock().unwrap()[0].clone();
    assert!(mail.contains("RCPT TO:<ops@example.com>") && mail.contains("Subject: "), "{mail}");
    let posts = posts.lock().unwrap();
    assert!(posts[0].contains("eod 2026-12-22: bad failed") && posts[0].contains("http://etl:7421/schedule#eod"), "{}", posts[0]);
    assert!(posts.iter().any(|p| p.contains("late failed")) && !posts.iter().any(|p| p.contains("halt")));
    let log = scheduler::state::events(&b.s.db(), id).unwrap();
    assert!(log.iter().any(|e| e.text.contains("Could not tell ops_chat")) && !log.iter().any(|e| e.text.contains("secret")));
}

/// The other side can have a message long before it says so. Until then nothing is sent again.
#[test]
fn a_slow_answer_does_not_send_a_message_twice() {
    let t = project();
    let (go, wait) = std::sync::mpsc::channel::<()>();
    // The first answer comes only when the test says so, and it is a refusal.
    let (url, posts) = server(move |_, n| {
        if n == 0 {
            wait.recv().unwrap();
        }
        (if n == 0 { 500 } else { 200 }, String::new())
    });
    std::env::set_var("SLOW_CHAT", url);
    schedule(t.path(), "eod", "calendar = \"hkg\"\nalert = [\"slow_chat\"]", &["id = \"bad\"\npipeline = \"a.pipe.md\""]);
    let b = bench(t.path(), "2026-12-22 23:00", |_| Outcome::failed(Class::Data, "合計不符"));
    let id = b.s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.until("the message arrived", |_| posts.lock().unwrap().len() == 1);
    let tries = || -> i64 { b.s.db().query_row("SELECT tries FROM alerts WHERE batch_id = ?1", [id], |r| r.get(0)).unwrap() };
    b.later(3600);
    b.idle();
    assert_eq!(tries(), 1, "still waiting for the first answer");
    go.send(()).unwrap();
    // A refusal is a reason to send it again.
    b.until("sent again", |_| posts.lock().unwrap().len() == 2);
    b.until("noted", |b| scheduler::state::events(&b.s.db(), id).unwrap().iter().any(|e| e.text.contains("Told ")));
    b.later(100_000);
    b.idle();
    assert_eq!((tries(), posts.lock().unwrap().len()), (2, 2));
}

#[test]
fn a_real_run_shows_its_progress_and_can_be_stopped() {
    let t = project();
    // Enough that a fast machine is still reading when the test looks.
    let some: String = (0..1_000_000).map(|i| format!("{i},{i}.25\n")).collect();
    let csv = format!("id,amount\n{}", some.repeat(15));
    fs::write(t.path().join("data/in_20261222.csv"), csv).unwrap();
    schedule(t.path(), "eod", "calendar = \"hkg\"", &["id = \"load\"\npipeline = \"a.pipe.md\""]);
    let mut p = Project::open(t.path()).unwrap();
    p.settings.progress_every_ms = 0;
    let s = Scheduler::for_project(p).unwrap();
    assert!(s.take_over().unwrap());
    let id = s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    let job = |s: &Scheduler| scheduler::state::job_by_id(&s.db(), id, "load").unwrap().unwrap();
    until(&s, "rows counted", |s| job(s).progress.is_some_and(|p| p.rows > 0));
    let p = job(&s).progress.unwrap();
    // The file is read while the next node works on its rows, so that is the node that is shown.
    assert_eq!((p.stage.as_str(), p.step, p.steps), ("snk", 2, 2));
    s.stop(id, Some("load")).unwrap();
    until(&s, "stopped", |s| job(s).status == "failed");
    assert_eq!(job(&s).class.as_deref(), Some("stopped"));
    assert!(!t.path().join("data/out/a_XX_20261222.csv").exists());
}

/// Stops the job when it is ready to publish, just before that is on record.
#[derive(Default)]
struct StopsLate(std::sync::OnceLock<Arc<Scheduler>>);

impl scheduler::runner::Runner for StopsLate {
    fn run(&self, t: scheduler::runner::Task, phase: &dyn Fn(&str)) -> scheduler::runner::Outcome {
        let batch = t.batch_id;
        LocalRunner.run(t, &|p| {
            if p == "publishing" {
                self.0.get().unwrap().stop(batch, Some("load")).unwrap();
            }
            phase(p);
        })
    }
}

#[test]
fn a_job_that_was_told_to_stop_does_not_publish_after_all() {
    let t = project();
    fs::write(t.path().join("data/in_20261222.csv"), "id,amount\n1,10.00\n").unwrap();
    schedule(t.path(), "eod", "calendar = \"hkg\"", &["id = \"load\"\npipeline = \"a.pipe.md\""]);
    let runner = Arc::new(StopsLate::default());
    let s = Scheduler::with(Project::open(t.path()).unwrap(), runner.clone(), Box::new(|| hk("2026-12-22 23:00"))).unwrap();
    assert!(runner.0.set(s.clone()).is_ok());
    assert!(s.take_over().unwrap());
    let id = s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    let job = |s: &Scheduler| scheduler::state::job_by_id(&s.db(), id, "load").unwrap().unwrap();
    until(&s, "ended", |s| ["failed", "done"].contains(&job(s).status.as_str()));
    assert_eq!(job(&s).class.as_deref(), Some("stopped"));
    assert!(!t.path().join("data/out/a_XX_20261222.csv").exists());
}

/// Needs an S3 or SFTP server, described as `[dev.files]` in a file like `connections.toml`:
/// `CLEARPIPE_TEST_FILES=/tmp/s3.toml cargo test -p scheduler --test real -- --ignored`
#[test]
#[ignore = "needs a file server"]
fn a_job_waits_for_a_file_on_a_server() {
    use connectors::remote::Remote;
    let toml = fs::read_to_string(std::env::var("CLEARPIPE_TEST_FILES").expect("set CLEARPIPE_TEST_FILES")).unwrap();
    let t = project();
    let gone = "\n[dev.gone]\ntype = \"sftp\"\nhost = \"127.0.0.1\"\nport = 1\nuser = \"u\"\n";
    fs::write(t.path().join("connections.toml"), toml + gone).unwrap();
    let data = t.path().join("data");
    fs::write(data.join("in_20261222.csv"), "id,amount\n1,10.00\n").unwrap();
    let folder = format!("wait_{}", std::process::id());
    let job = |id: &str, pipe: &str, file: &str, on: &str| {
        format!("id = \"{id}\"\npipeline = \"{pipe}.pipe.md\"\nrequire = {{ all = [ {{ file = \"{folder}/{file}_${{param.biz_date}}.csv\", connection = \"{on}\" }} ] }}")
    };
    schedule(t.path(), "eod", "calendar = \"hkg\"", &[&job("marked", "a", "m", "files"), &job("quiet", "b", "q", "files"), &job("away", "c", "x", "gone")]);

    let mut p = Project::open(t.path()).unwrap();
    p.settings = scheduler::Settings { poll_every_ms: 100, file_quiet_ms: 1500, ..settings(t.path()) };
    let begun = Instant::now();
    let clock = move || hk("2026-12-22 23:00") + begun.elapsed().as_millis() as i64;
    let s = Scheduler::with(p, Arc::new(LocalRunner), Box::new(clock)).unwrap();
    s.take_over().unwrap();
    s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    let seen = |s: &Scheduler| {
        let v = s.detail("eod", None, Some(d("2026-12-22")), None, None).unwrap();
        let of = |list: &str, id: &str, what: &str| {
            let row = v["batch"][list].as_array().unwrap().iter().find(|j| j["job_id"] == id).unwrap().clone();
            row[what].as_str().unwrap_or_default().to_string()
        };
        ["marked", "quiet", "away"].map(|id| (of("jobs", id, "status"), of("conditions", id, "detail")))
    };
    // A round never waits for a server.
    let rounds = Instant::now();
    s.round(true).unwrap();
    assert!(rounds.elapsed() < Duration::from_secs(1), "{:?}", rounds.elapsed());
    until(&s, "told that a server is away", |s| seen(s)[2].1.contains("cannot check"));
    assert!(seen(&s).iter().all(|(status, _)| status == "wait"), "{:?}", seen(&s));

    let rt = tokio::runtime::Runtime::new().unwrap();
    let server = ir::load_file_servers(t.path(), "dev").unwrap().remove("files").unwrap();
    let remote = rt.block_on(Remote::connect(&server)).unwrap();
    let send = |name: &str| {
        let path = format!("{folder}/{name}_20261222.csv");
        rt.block_on(async {
            let mut up = remote.upload(&data.join("in_20261222.csv"), &path, "r").await.unwrap();
            remote.publish(&mut up).await.unwrap();
        });
        path
    };
    let marked = send("m");
    rt.block_on(remote.mark(&format!("{marked}.done"))).unwrap();
    let sent = Instant::now();
    let quiet = send("q");
    until(&s, "both files came", |s| seen(s)[..2].iter().all(|(status, _)| status == "done"));
    if matches!(server.kind, ir::FileServerKind::Sftp { .. }) {
        assert!(sent.elapsed() >= Duration::from_millis(1500), "an unmarked file was read too early");
    }
    assert!(seen(&s)[0].1.contains(&marked), "{:?}", seen(&s));
    assert_eq!(seen(&s)[2].0, "wait");
    for path in [format!("{marked}.done"), marked, quiet] {
        rt.block_on(remote.unmark(&path)).unwrap();
    }
}
