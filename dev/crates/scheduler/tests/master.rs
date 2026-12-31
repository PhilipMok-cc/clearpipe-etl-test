mod common;

use std::fs;

use common::*;
use scheduler::def::Param;
use scheduler::runner::{Class, Outcome};

fn ok(_: &Seen) -> Outcome {
    Outcome::done()
}

const DIAMOND: &[&str] = &[
    "id = \"load\"\npipeline = \"a.pipe.md\"",
    "id = \"side\"\npipeline = \"b.pipe.md\"\nrequire = { all = [ { file = \"${env.dir}/fx_${param.biz_date}.csv\" } ] }",
    "id = \"calc\"\npipeline = \"b.pipe.md\"\nafter = [\"load\"]",
    "id = \"report\"\npipeline = \"c.pipe.md\"\nafter = [\"calc\", \"side\"]",
];

#[test]
fn a_branch_that_is_ready_does_not_wait_for_the_others() {
    let t = project();
    schedule(t.path(), "eod", "calendar = \"hkg\"", DIAMOND);
    let b = bench(t.path(), "2026-12-22 23:00", ok);
    b.s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.until("calc done", |b| b.job("eod", "2026-12-22", "calc").status == "done");
    b.idle();
    assert_eq!(b.fake.order(), ["load", "calc"]);
    assert_eq!(b.status("eod", "2026-12-22"), "running");
    fs::write(t.path().join("data/fx_20261222.csv"), "x").unwrap();
    b.until("all done", |b| b.status("eod", "2026-12-22") == "done");
    assert_eq!(b.fake.order(), ["load", "calc", "side", "report"]);
}

#[test]
fn values_follow_manual_then_job_then_schedule_then_pipeline() {
    let t = project();
    schedule(
        t.path(),
        "eod",
        "calendar = \"hkg\"\n[params]\nregion = \"HK\"\nunused_here = \"${schedule.month_end}\"",
        &[
            "id = \"plain\"\npipeline = \"a.pipe.md\"",
            "id = \"own\"\npipeline = \"b.pipe.md\"\nparams = { region = \"JP\", biz_date = \"${schedule.prev_biz_date}\" }",
        ],
    );
    schedule(t.path(), "bare", "calendar = \"hkg\"", &["id = \"dflt\"\npipeline = \"a.pipe.md\""]);
    let b = bench(t.path(), "2026-12-28 23:00", ok);
    b.s.start("eod", d("2026-12-28"), None, &[], false, "me").unwrap();
    b.s.start("bare", d("2026-12-28"), None, &[], false, "me").unwrap();
    b.until("done", |b| b.status("eod", "2026-12-28") == "done" && b.status("bare", "2026-12-28") == "done");
    let get = |job: &str| b.fake.seen.lock().unwrap().iter().rev().find(|s| s.job == job).unwrap().clone();
    assert_eq!(get("plain").params["region"], "HK");
    assert_eq!(get("dflt").params["region"], "XX");
    assert_eq!(get("own").params["region"], "JP");
    // The day before 28 December skips the weekend and both Christmas holidays.
    assert_eq!(get("own").params["biz_date"], "2026-12-24");
    assert_eq!((get("plain").params["biz_date"].as_str(), get("plain").prev_biz_date.as_str()), ("2026-12-28", "2026-12-24"));
    let from = |id: &str, j: &str, p: &str| {
        b.job(id, "2026-12-28", j).params.into_iter().find(|x| x.name == p).unwrap().from
    };
    assert_eq!([from("eod", "plain", "region"), from("eod", "own", "region"), from("bare", "dflt", "region")], ["schedule", "job", "pipeline"]);

    let manual = [Param::new("region", "UK")];
    b.s.start("eod", d("2026-12-28"), None, &manual, true, "me").unwrap();
    b.until("redone", |b| b.status("eod", "2026-12-28") == "done");
    assert_eq!(get("own").params["region"], "UK");
    let typo = [Param::new("regoin", "UK")];
    assert!(b.s.start("eod", d("2026-12-28"), None, &typo, true, "me").unwrap_err().to_string().contains("regoin"));
}

#[test]
fn what_is_not_written_comes_from_the_nearest_place_above() {
    let t = project();
    let write = |s: &str| fs::write(t.path().join("clearpipe.toml"), s).unwrap();
    let job = |id: &str, more: &str| format!("id = \"{id}\"\npipeline = \"a.pipe.md\"\n{more}");
    schedule(t.path(), "short", "", &[&job("one", "")]);
    schedule(t.path(), "own", "retry = 2\nalert = []", &[&job("one", ""), &job("two", "retry = 5\ntimeout = \"1h\"")]);
    let all = |id: &str, n: usize| {
        let p = scheduler::Project::open(t.path()).unwrap();
        let s = p.schedule(id).unwrap().0;
        let j = Some(&s.jobs[n]);
        assert!(p.issues(&s).is_empty(), "{:?}", p.issues(&s));
        (p.calendar_id(&s).value, p.alert(&s).value.join(","), p.retry(&s, j).value, p.timeout(&s, j).value, p.retry(&s, j).from)
    };
    write("");
    assert_eq!(all("short", 0), ("daily".into(), "".into(), 3, None, "usual".into()));
    write("[defaults]\ncalendar = \"hkg\"\nretry = 1\nalert = [\"ops\"]\ntimeout = \"3h\"\n[defaults.prod]\nretry = 4\n");
    assert_eq!(all("short", 0), ("hkg".into(), "ops".into(), 1, Some("3h".into()), "project [defaults]".into()));
    assert_eq!(all("own", 0), ("hkg".into(), "".into(), 2, Some("3h".into()), "schedule".into()));
    assert_eq!(all("own", 1), ("hkg".into(), "".into(), 5, Some("1h".into()), "job".into()));
    write("[defaults]\nretry = 0\n");
    let b = bench(t.path(), "2026-12-22 23:00", |_| Outcome::failed(Class::Machine, "network"));
    b.s.start("short", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.until("given up at once", |b| b.job("short", "2026-12-22", "one").status == "failed");
    assert_eq!(b.fake.order().len(), 1);
    write("[defaults]\nalert = [\"no address\"]\n");
    assert!(scheduler::Project::open(t.path()).is_err());
}

#[test]
fn each_kind_of_failure_is_retried_in_its_own_way() {
    let t = project();
    let settings = fs::read_to_string(t.path().join("clearpipe.toml")).unwrap();
    fs::write(t.path().join("clearpipe.toml"), settings + "[scheduler]\njob_memory_mb = 1024\n").unwrap();
    let job = |id: &str| format!("id = \"{id}\"\npipeline = \"a.pipe.md\"\nretry = 2");
    let jobs = ["machine", "memory", "data", "odd"].map(job);
    schedule(t.path(), "eod", "calendar = \"hkg\"", &jobs.iter().map(String::as_str).collect::<Vec<_>>());
    let b = bench(t.path(), "2026-12-22 23:00", |s| match (s.job.as_str(), s.attempt) {
        ("machine", 1 | 2) => Outcome::failed(Class::Machine, "network"),
        ("memory", 1) => Outcome::failed(Class::Resource, "full"),
        ("data", 1) => Outcome::failed(Class::Data, "1 != 2"),
        ("odd", 1 | 2) => Outcome::failed(Class::Unknown, "?"),
        _ => Outcome::done(),
    });
    b.s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.until("first tries", |b| b.fake.order().len() == 4 && b.job("eod", "2026-12-22", "data").status == "failed"
        && ["machine", "memory", "odd"].iter().all(|j| b.job("eod", "2026-12-22", j).status == "retry"));
    b.idle();
    assert_eq!(b.fake.order().len(), 4, "a retry waits first");
    b.later(61);
    b.until("second tries", |b| b.job("eod", "2026-12-22", "odd").status == "failed" && b.job("eod", "2026-12-22", "memory").status == "done"
        && b.job("eod", "2026-12-22", "machine").status == "retry");
    b.later(121);
    b.until("stopped", |b| b.status("eod", "2026-12-22") == "failed");
    assert_eq!(b.job("eod", "2026-12-22", "machine").attempt, 3);
    let mem: Vec<usize> = b.fake.seen.lock().unwrap().iter().filter(|s| s.job == "memory").map(|s| s.mem_mb).collect();
    assert_eq!(mem, [1024, 2048]);

    // Going on repeats only what failed.
    let id = b.get("eod", "2026-12-22").unwrap().id;
    b.s.resume(id, None).unwrap();
    b.until("done", |b| b.status("eod", "2026-12-22") == "done");
    let again: Vec<String> = b.fake.order().split_off(8);
    assert_eq!(again.len(), 2);
    assert!(again.contains(&"data".to_string()) && again.contains(&"odd".to_string()));
}

#[test]
fn resuming_uses_the_corrected_definition_and_can_restart_from_a_job() {
    let t = project();
    schedule(t.path(), "eod", "calendar = \"hkg\"", DIAMOND);
    fs::write(t.path().join("data/fx_20261222.csv"), "x").unwrap();
    let b = bench(t.path(), "2026-12-22 23:00", |s| match s.job.as_str() {
        "calc" if s.params["region"] == "XX" => Outcome::failed(Class::Config, "wrong region"),
        _ => Outcome::done(),
    });
    let id = b.s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.until("failed", |b| b.status("eod", "2026-12-22") == "failed");
    assert_eq!(b.job("eod", "2026-12-22", "side").status, "done", "the other branch still finishes");
    schedule(t.path(), "eod", "calendar = \"hkg\"\n[params]\nregion = \"HK\"", DIAMOND);
    b.s.resume(id, None).unwrap();
    b.until("done", |b| b.status("eod", "2026-12-22") == "done");
    assert_eq!(b.fake.order().iter().filter(|j| *j == "load").count(), 1);
    b.s.resume(id, Some("calc")).unwrap();
    b.until("done again", |b| b.status("eod", "2026-12-22") == "done");
    assert_eq!(b.fake.order().split_off(5), ["calc", "report"]);
}

#[test]
fn backfill_keeps_the_order_when_each_date_needs_the_one_before() {
    let t = project();
    schedule(t.path(), "eod", "calendar = \"hkg\"\nprevious = \"required\"", &["id = \"load\"\npipeline = \"a.pipe.md\""]);
    let b = bench(t.path(), "2026-12-30 23:00", |s| {
        if s.params["biz_date"] == "2026-12-24" && s.attempt == 1 {
            Outcome::failed(Class::Data, "bad")
        } else {
            Outcome::done()
        }
    });
    let days = b.s.backfill("eod", d("2026-12-22"), d("2026-12-30"), None, &[], false).unwrap();
    assert_eq!(days.iter().map(|r| r.date).collect::<Vec<_>>(), ["2026-12-22", "2026-12-23", "2026-12-24", "2026-12-28", "2026-12-29", "2026-12-30"].map(d));
    b.until("stopped on 24", |b| b.status("eod", "2026-12-24") == "failed");
    b.idle();
    assert_eq!(b.status("eod", "2026-12-28"), "queued");
    let v = b.s.detail("eod", None, Some(d("2026-12-28")), None, None).unwrap();
    assert_eq!((v["date_status"].as_str(), v["blocked_by"].as_str()), (Some("hold"), Some("2026-12-24")));
    assert_eq!((v["facts"]["current"].as_str(), v["facts"]["next"].as_str()), (Some("2026-12-23"), Some("2026-12-24")));
    b.s.resume(b.get("eod", "2026-12-24").unwrap().id, None).unwrap();
    b.until("all", |b| b.status("eod", "2026-12-30") == "done");
    let dates: Vec<String> = b.fake.seen.lock().unwrap().iter().map(|s| s.params["biz_date"].clone()).collect();
    assert_eq!(dates, ["2026-12-22", "2026-12-23", "2026-12-24", "2026-12-24", "2026-12-28", "2026-12-29", "2026-12-30"]);

    // An older date finished later does not become the current one.
    b.s.start("eod", d("2026-12-22"), None, &[], true, "me").unwrap();
    b.until("redone", |b| b.status("eod", "2026-12-22") == "done");
    let v = b.s.detail("eod", None, None, None, None).unwrap();
    assert_eq!((v["facts"]["current"].as_str(), v["facts"]["through"].as_str()), (Some("2026-12-30"), Some("2026-12-30")));
    assert!(b.s.start("eod", d("2026-12-25"), None, &[], false, "me").unwrap_err().to_string().contains("is a rest day"));
    assert!(b.s.start("eod", d("2026-12-31"), None, &[], false, "me").unwrap_err().to_string().contains("has not come yet"));
    assert!(b.s.start("eod", d("2026-12-30"), None, &[], false, "me").unwrap_err().to_string().contains("is done"));
}

#[test]
fn a_skipped_date_lets_the_next_one_run() {
    let t = project();
    schedule(t.path(), "eod", "calendar = \"hkg\"\nprevious = \"required\"", &["id = \"load\"\npipeline = \"a.pipe.md\""]);
    let b = bench(t.path(), "2026-12-24 23:00", ok);
    b.s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.until("first", |b| b.status("eod", "2026-12-22") == "done");
    let e = b.s.start("eod", d("2026-12-24"), None, &[], false, "me").unwrap_err().to_string();
    assert!(e.contains("waits for 2026-12-23"), "{e}");
    assert!(b.s.skip("eod", d("2026-12-23"), None, " ").is_err());
    b.s.skip("eod", d("2026-12-23"), None, "上游停機").unwrap();
    b.s.start("eod", d("2026-12-24"), None, &[], false, "me").unwrap();
    b.until("third", |b| b.status("eod", "2026-12-24") == "done");
}

#[test]
fn the_clock_starts_due_dates_and_catches_up_but_never_reaches_back() {
    let t = project();
    schedule(t.path(), "eod", "calendar = \"hkg\"", &["id = \"load\"\npipeline = \"a.pipe.md\""]);
    let b = bench(t.path(), "2026-12-22 23:00", ok);
    b.idle();
    assert_eq!(b.fake.order().len(), 0, "off until someone turns it on");
    assert_eq!(b.s.enable("eod", true).unwrap(), Some(d("2026-12-23")));
    b.idle();
    assert_eq!(b.status("eod", "2026-12-22"), "none");
    b.at("2026-12-23 21:59");
    b.idle();
    assert_eq!(b.status("eod", "2026-12-23"), "none");
    b.at("2026-12-23 22:00");
    b.until("on time", |b| b.status("eod", "2026-12-23") == "done");
    // The machine was off over Christmas.
    b.at("2026-12-29 09:00");
    b.until("caught up", |b| ["24", "28"].iter().all(|x| b.status("eod", &format!("2026-12-{x}")) == "done"));
    let ran = ["24", "25", "28", "29"].map(|x| b.status("eod", &format!("2026-12-{x}")));
    assert_eq!(ran, ["done", "none", "done", "none"]);
    b.s.enable("eod", false).unwrap();
    b.at("2026-12-30 09:00");
    b.idle();
    assert_eq!(b.status("eod", "2026-12-29"), "none");
}

#[test]
fn conditions_on_other_schedules_time_and_notices() {
    let t = project();
    let one = &["id = \"load\"\npipeline = \"a.pipe.md\""][..];
    schedule(t.path(), "fx", "calendar = \"hkg\"", one);
    schedule(
        t.path(),
        "arc",
        "calendar = \"daily\"\nwhen_off = \"latest\"",
        &[
            "id = \"fxjob\"\npipeline = \"a.pipe.md\"\nrequire = { all = [ { schedule = \"fx\" } ] }",
            "id = \"either\"\npipeline = \"a.pipe.md\"\nrequire = { any = [ { notify = \"core\" }, { time = \"01:30\" } ] }",
            "id = \"told\"\npipeline = \"a.pipe.md\"\nrequire = { all = [ { notify = \"core\" }, { time = \"22:30\" } ] }",
        ],
    );
    let b = bench(t.path(), "2026-12-26 22:10", ok);
    // 25 and 26 December are holidays for fx, so 24 December counts.
    b.s.start("arc", d("2026-12-26"), None, &[], false, "me").unwrap();
    b.idle();
    assert_eq!(b.fake.order().len(), 0);
    let detail = b.s.detail("arc", None, None, None, None).unwrap()["batch"]["conditions"].to_string();
    assert!(detail.contains("fx 2026-12-24 is done"), "{detail}");
    b.s.start("fx", d("2026-12-24"), None, &[], false, "me").unwrap();
    b.until("fx", |b| b.job("arc", "2026-12-26", "fxjob").status == "done");
    b.at("2026-12-26 22:40");
    b.idle();
    assert_eq!(b.job("arc", "2026-12-26", "told").status, "wait");
    b.at("2026-12-27 01:30");
    b.until("next morning", |b| b.job("arc", "2026-12-26", "either").status == "done");
    b.s.notify("core", d("2026-12-26")).unwrap();
    b.until("told", |b| b.status("arc", "2026-12-26") == "done");
}

#[test]
fn waiting_has_a_limit_and_a_person_can_let_a_job_go() {
    let t = project();
    let wait = "id = \"w\"\npipeline = \"a.pipe.md\"\nwait_limit = \"30m\"\nrequire = { all = [ { notify = \"core\" } ] }";
    schedule(t.path(), "eod", "calendar = \"hkg\"", &[wait]);
    let b = bench(t.path(), "2026-12-22 22:00", ok);
    let id = b.s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.idle();
    b.later(31 * 60);
    b.until("late", |b| b.status("eod", "2026-12-22") == "failed");
    assert_eq!(b.job("eod", "2026-12-22", "w").class.as_deref(), Some("late"));
    b.s.resume(id, None).unwrap();
    b.idle();
    b.s.release(id, "w", "電話確認了").unwrap();
    b.until("released", |b| b.status("eod", "2026-12-22") == "done");
}

#[test]
fn a_crash_is_picked_up_where_it_stopped() {
    let t = project();
    schedule(
        t.path(),
        "eod",
        "calendar = \"hkg\"",
        &[
            "id = \"first\"\npipeline = \"a.pipe.md\"",
            "id = \"second\"\npipeline = \"b.pipe.md\"\nafter = [\"first\"]",
            "id = \"tell\"\ncall = \"POST https://example.com/x\"\nafter = [\"first\"]",
        ],
    );
    let b = bench(t.path(), "2026-12-22 23:00", ok);
    b.fake.hold("second");
    b.fake.hold("tell");
    b.s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.until("both going", |b| b.fake.order().len() == 3);
    let old = b.fake.clone();
    drop(b); // the lock goes with it, the jobs never report back

    let b = bench(t.path(), "2026-12-22 23:05", ok);
    b.until("settled", |b| b.status("eod", "2026-12-22") == "failed");
    assert_eq!(b.fake.order(), ["second"], "the finished job is not repeated and the call is not sent twice");
    assert_eq!(b.job("eod", "2026-12-22", "second").attempt, 2);
    assert_eq!(b.job("eod", "2026-12-22", "tell").class.as_deref(), Some("unsure"));
    // Someone asked the other side: it did arrive.
    let id = b.get("eod", "2026-12-22").unwrap().id;
    assert!(b.s.accept(id, "tell", "").is_err());
    b.s.accept(id, "tell", "對方確認收到").unwrap();
    b.until("done", |b| b.status("eod", "2026-12-22") == "done");
    assert_eq!(b.fake.order(), ["second"], "still sent only once");
    old.let_go("second");
    old.let_go("tell");
}

#[test]
fn a_table_is_never_written_twice_after_a_crash() {
    let t = project();
    fs::write(t.path().join("clearpipe.toml"), "[defaults]\ntimezone = \"Asia/Hong_Kong\"\n[scheduler]\nmax_jobs = 8\n").unwrap();
    fs::write(
        t.path().join("connections.toml"),
        "[dev.db]\ntype = \"postgres\"\nhost = \"localhost\"\ndatabase = \"d\"\nuser = \"u\"\n",
    )
    .unwrap();
    // Name, settings, whether a run that stopped while publishing may simply start again.
    let sinks = [
        ("standard", "", false),
        ("insert", "mode = \"insert\"", false),
        ("own_sql", "mode = \"truncate\"\npost_sql = [\"INSERT INTO log VALUES (1)\"]", false),
        ("truncate", "mode = \"truncate\"", true),
        ("merge", "mode = \"merge\"\nkeys = [\"id\"]", true),
        ("file", "", true),
        ("read_sql", "type = \"source.db\"\ntable = \"t\"\npre_sql = \"INSERT INTO log VALUES (1)\"", false),
        ("step", "type = \"exec.db\"\nsql = \"INSERT INTO log VALUES (1)\"", false),
    ];
    let mut jobs = Vec::new();
    for (name, set, _) in &sinks {
        let mut p = PIPE.replace("PIPE", name);
        if *name != "file" {
            let sink = "type = \"sink.db\"\ninput = \"src\"\ntable = \"t\"\n";
            let kind = if set.contains("type = ") { "" } else { sink };
            p.push_str(&format!("\n~~~~toml node\nid = \"tab\"\nconnection = \"db\"\n{kind}{set}\n~~~~\n"));
        }
        fs::write(t.path().join(format!("pipelines/{name}.pipe.md")), p).unwrap();
        jobs.push(format!("id = \"{name}\"\npipeline = \"{name}.pipe.md\""));
    }
    schedule(t.path(), "eod", "calendar = \"hkg\"", &jobs.iter().map(String::as_str).collect::<Vec<_>>());
    let b = bench(t.path(), "2026-12-22 23:00", ok);
    sinks.iter().for_each(|s| b.fake.hold(s.0));
    b.s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.until("all publishing", |b| b.fake.order().len() == sinks.len());
    let old = b.fake.clone();
    drop(b);

    let b = bench(t.path(), "2026-12-22 23:05", ok);
    b.until("settled", |b| b.status("eod", "2026-12-22") == "failed");
    for (name, _, again) in &sinks {
        let j = b.job("eod", "2026-12-22", name);
        assert_eq!((j.status.as_str(), j.attempt), if *again { ("done", 2) } else { ("failed", 1) }, "{name}");
        assert_eq!(j.class.as_deref() == Some("unsure"), !again, "{name}");
    }
    sinks.iter().for_each(|s| old.let_go(s.0));
}

/// MySQL makes `TRUNCATE` permanent at once, so stopping while still computing leaves something behind.
#[test]
fn sql_that_cannot_be_undone_is_not_repeated() {
    let t = project();
    fs::write(
        t.path().join("connections.toml"),
        "[dev.my]\ntype = \"mysql\"\nhost = \"localhost\"\ndatabase = \"d\"\nuser = \"u\"\n",
    )
    .unwrap();
    for (name, sql) in [("wipe", "TRUNCATE TABLE t"), ("remove", "DELETE FROM t")] {
        let p = PIPE.replace("PIPE", name)
            + &format!("\n~~~~toml node\nid = \"step\"\ntype = \"exec.db\"\nconnection = \"my\"\nsql = \"{sql}\"\n~~~~\n");
        fs::write(t.path().join(format!("pipelines/{name}.pipe.md")), p).unwrap();
    }
    schedule(
        t.path(),
        "eod",
        "calendar = \"hkg\"",
        &["id = \"wipe\"\npipeline = \"wipe.pipe.md\"", "id = \"remove\"\npipeline = \"remove.pipe.md\""],
    );
    let b = bench(t.path(), "2026-12-22 23:00", ok);
    b.fake.stay_computing();
    ["wipe", "remove"].iter().for_each(|j| b.fake.hold(j));
    b.s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.until("both computing", |b| b.fake.order().len() == 2);
    let old = b.fake.clone();
    drop(b);
    let b = bench(t.path(), "2026-12-22 23:05", ok);
    b.until("settled", |b| b.status("eod", "2026-12-22") == "failed");
    assert_eq!(b.job("eod", "2026-12-22", "wipe").class.as_deref(), Some("unsure"));
    assert_eq!(b.job("eod", "2026-12-22", "remove").status, "done");
    ["wipe", "remove"].iter().for_each(|j| old.let_go(j));
}

#[test]
fn only_one_master_at_a_time() {
    let t = project();
    let a = bench(t.path(), "2026-12-22 23:00", ok);
    let other = scheduler::Scheduler::open(t.path()).unwrap();
    assert!(!other.take_over().unwrap());
    drop(a);
    assert!(other.take_over().unwrap());
}

#[test]
fn calls_wait_for_the_answer_and_keep_their_request_id() {
    let t = project();
    schedule(
        t.path(),
        "eod",
        "calendar = \"hkg\"\n[params]\nregion = \"HK\"",
        &[
            "id = \"cb\"\ncall = \"POST https://example.com/${param.region}/${param.biz_date}\"\nwait = \"callback\"\nrepeatable = true",
            "id = \"pl\"\ncall = \"POST https://example.com/p\"\nwait = \"poll\"\npoll = \"https://example.com/p/1\"",
        ],
    );
    let polls = std::sync::atomic::AtomicUsize::new(0);
    let b = bench(t.path(), "2026-12-22 23:00", move |s| match (s.job.as_str(), s.attempt) {
        ("cb", 1) => Outcome::failed(Class::Machine, "no answer"),
        ("pl", _) if s.params.contains_key("poll") && polls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 1 => Outcome::done(),
        _ => Outcome::Waiting { poll_url: (s.job == "pl").then(|| "https://example.com/p/1".into()) },
    });
    b.s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.until("first", |b| b.job("eod", "2026-12-22", "cb").status == "retry" && b.job("eod", "2026-12-22", "pl").phase == "poll");
    b.later(61);
    b.until("called", |b| b.job("eod", "2026-12-22", "cb").phase == "callback" && b.job("eod", "2026-12-22", "pl").phase == "poll");
    b.later(31);
    b.until("polled", |b| b.job("eod", "2026-12-22", "pl").status == "done");
    let calls: Vec<Seen> = b.fake.seen.lock().unwrap().iter().filter(|s| s.job == "cb").cloned().collect();
    assert_eq!(calls[0].request_id, calls[1].request_id);
    assert_eq!(calls[0].params["url"], "https://example.com/HK/20261222");
    assert!(calls[0].params["body"].contains("\"region\":\"HK\"") && calls[0].params["body"].contains("callback_url"));
    let answer = |id: &str, st: &str| b.s.callback(&serde_json::json!({ "request_id": id, "status": st }));
    assert!(answer("nope", "done").is_err());
    assert!(answer(&calls[0].request_id, "maybe").is_err());
    answer(&calls[0].request_id, "done").unwrap();
    answer(&calls[0].request_id, "done").unwrap();
    b.until("done", |b| b.status("eod", "2026-12-22") == "done");
}

#[test]
fn problems_are_listed_before_anything_starts() {
    let t = project();
    let needs = PIPE.replace("PIPE", "n").replace("region = { type = \"string\", default = \"XX\" }", "region = { type = \"string\" }");
    fs::write(t.path().join("pipelines/n.pipe.md"), needs).unwrap();
    schedule(
        t.path(),
        "x",
        "calendar = \"moon\"",
        &[
            "id = \"n\"\npipeline = \"n.pipe.md\"",
            "id = \"gone\"\npipeline = \"gone.pipe.md\"",
            "id = \"odd\"\npipeline = \"a.pipe.md\"\nparams = { regoin = \"HK\" }\nrequire = { all = [ { schedule = \"y\" }, { file = \"${param.zone}.csv\" } ] }",
            "id = \"api\"\ncall = \"POST https://example.com\"\nsecret = \"no_such_secret_here\"",
            "id = \"far\"\npipeline = \"a.pipe.md\"\nrequire = { all = [ { file = \"a.csv\", connection = \"nowhere\" }, { file = \"a.csv\", connection = \"rest\" }, { file = \"in/*.csv\", connection = \"bank\" } ] }",
        ],
    );
    let servers = "[dev.rest]\ntype = \"http\"\nurl = \"https://example.com\"\n[dev.bank]\ntype = \"sftp\"\nhost = \"example.com\"\nuser = \"u\"\n";
    fs::write(t.path().join("connections.toml"), servers).unwrap();
    schedule(t.path(), "y", "calendar = \"hkg\"", &["id = \"b\"\npipeline = \"a.pipe.md\"\nrequire = { all = [ { schedule = \"x\" } ] }"]);
    let b = bench(t.path(), "2026-12-22 23:00", ok);
    let (s, _) = b.s.project().schedule("x").unwrap();
    let all: String = b.s.project().issues(&s).iter().map(|i| format!("{}\n", i.text)).collect();
    for want in ["calendars/moon.toml", "the parameter region is missing", "pipelines/gone.pipe.md", "regoin", "wait for each other", "param.zone", "NO_SUCH_SECRET_HERE", "“nowhere”", "“rest” is a REST API", "in/*.csv"] {
        assert!(all.contains(want), "missing {want} in\n{all}");
    }
    assert!(b.s.start("x", d("2026-12-22"), None, &[], false, "me").is_err());
}

#[test]
fn edits_are_saved_only_when_nobody_else_changed_the_file() {
    let t = project();
    schedule(t.path(), "eod", "calendar = \"hkg\" # 註解", DIAMOND);
    let b = bench(t.path(), "2026-12-22 23:00", ok);
    let v = b.s.detail("eod", None, None, None, None).unwrap();
    let hash = v["hash"].as_str().unwrap();
    let mut s: scheduler::def::Schedule = serde_json::from_value(v["schedule"].clone()).unwrap();
    s.start = vec!["21:00".into()];
    b.s.save_model(&s, hash).unwrap();
    let raw = b.s.project().load("eod").unwrap().raw;
    assert!(raw.contains("21:00") && raw.contains("# 註解") && raw.contains("## 2. Jobs"));
    assert!(b.s.save_model(&s, hash).unwrap_err().to_string().contains("changed elsewhere"));
    let hash = scheduler::view::content_hash(&raw);
    let job = "### 計算\n\n新說明\n\n~~~~toml job\nid = \"calc\"\npipeline = \"c.pipe.md\"\n~~~~";
    b.s.save_text("eod", &hash, "calc", job).unwrap();
    let (s, l) = b.s.project().schedule("eod").unwrap();
    assert_eq!((s.jobs.len(), s.job("calc").unwrap().note.as_str()), (4, "新說明"));
    let hash = scheduler::view::content_hash(&l.raw);
    assert!(b.s.save_text("eod", &hash, "side", "### x\n").is_err(), "report still needs it");
    assert_eq!(b.s.project().load("eod").unwrap().raw, l.raw);
    assert!(b.s.create("eod", "").is_err());
    b.s.create("fresh", "新排程").unwrap();
    assert!(b.s.project().schedule("fresh").is_ok());
}

#[test]
fn stopping_a_batch_stops_what_runs_and_going_on_starts_it_again() {
    let t = project();
    schedule(
        t.path(),
        "eod",
        "calendar = \"hkg\"",
        &[
            "id = \"load\"\npipeline = \"a.pipe.md\"",
            "id = \"first\"\npipeline = \"b.pipe.md\"",
            "id = \"flaky\"\npipeline = \"b.pipe.md\"",
            "id = \"ledger\"\ncall = \"POST https://example.com/\"\nwait = \"callback\"",
            "id = \"report\"\npipeline = \"c.pipe.md\"\nafter = [\"load\"]",
        ],
    );
    let b = bench(t.path(), "2026-12-22 23:00", |s| match s.job.as_str() {
        "ledger" => Outcome::Waiting { poll_url: None },
        "flaky" if s.attempt == 1 => Outcome::failed(Class::Machine, "network"),
        _ => Outcome::done(),
    });
    b.fake.stay_computing();
    b.fake.hold("load");
    let id = b.s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    let st = |b: &Bench, j: &str| b.job("eod", "2026-12-22", j).status;
    b.until("under way", |b| {
        st(b, "first") == "done" && st(b, "flaky") == "retry" && b.job("eod", "2026-12-22", "ledger").phase == "callback"
            && b.job("eod", "2026-12-22", "load").phase == "computing"
    });
    b.s.stop(id, None).unwrap();
    b.until("stopped", |b| st(b, "load") == "failed");
    b.later(3600);
    b.idle();
    let class = |j: &str| b.job("eod", "2026-12-22", j).class.unwrap();
    assert_eq!([class("load"), class("flaky"), class("ledger")], ["stopped", "stopped", "unsure"]);
    assert_eq!((st(&b, "report").as_str(), b.fake.order().len()), ("wait", 4));
    assert_eq!(b.status("eod", "2026-12-22"), "failed", "nothing is left that could go on");
    assert!(b.s.stop(id, None).is_err());

    b.fake.let_go("load");
    b.s.resume(id, None).unwrap();
    b.until("asked again", |b| b.job("eod", "2026-12-22", "ledger").phase == "callback" && st(b, "report") == "done");
    let again = b.fake.order().split_off(4);
    assert_eq!(again.len(), 4, "{again:?}");
    assert!(!again.contains(&"first".to_string()));
}

#[test]
fn one_job_can_be_stopped_but_not_while_it_publishes() {
    let t = project();
    schedule(t.path(), "eod", "calendar = \"hkg\"", DIAMOND);
    fs::write(t.path().join("data/fx_20261222.csv"), "x").unwrap();
    let b = bench(t.path(), "2026-12-22 23:00", ok);
    b.fake.hold("load");
    let id = b.s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.until("publishing", |b| b.job("eod", "2026-12-22", "load").phase == "publishing");
    assert!(b.s.stop(id, Some("load")).unwrap_err().to_string().contains("is publishing"));
    assert!(b.s.stop(id, Some("report")).unwrap_err().to_string().contains("is not running"));
    b.fake.stay_computing();
    b.fake.hold("calc");
    b.fake.let_go("load");
    b.until("computing", |b| b.job("eod", "2026-12-22", "calc").phase == "computing");
    b.s.stop(id, Some("calc")).unwrap();
    b.until("batch ended", |b| b.status("eod", "2026-12-22") == "failed");
    assert_eq!(b.job("eod", "2026-12-22", "side").status, "done");
    assert_eq!(b.job("eod", "2026-12-22", "calc").class.as_deref(), Some("stopped"));
}

#[test]
fn a_list_runs_the_job_once_for_every_value() {
    let t = project();
    let jobs = |more: &str| {
        [
            format!("id = \"load\"\npipeline = \"a.pipe.md\"\nparams = {{ region = [\"HK\", \"JP\", \"SG\"] }}{more}"),
            "id = \"report\"\npipeline = \"c.pipe.md\"\nafter = [\"load\"]".to_string(),
        ]
    };
    let write = |id: &str, more: &str| {
        let j = jobs(more);
        schedule(t.path(), id, "calendar = \"hkg\"", &[&j[0], &j[1]]);
    };
    write("eod", "");
    write("slow", "\none_by_one = true");
    let b = bench(t.path(), "2026-12-22 23:00", |s| {
        if s.params["region"] == "JP" && s.attempt == 1 { Outcome::failed(Class::Data, "bad") } else { Outcome::done() }
    });
    let id = b.s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.until("stopped", |b| b.status("eod", "2026-12-22") == "failed");
    let mut ran = b.fake.order();
    ran.sort();
    assert_eq!(ran, ["load:HK", "load:JP", "load:SG"], "the next job waits for every value");
    let v = b.s.detail("eod", None, Some(d("2026-12-22")), None, None).unwrap();
    let sum = v["batch"]["jobs"].as_array().unwrap().iter().find(|j| j["job_id"] == "load").unwrap();
    assert_eq!((sum["status"].as_str(), sum["done"].as_u64(), sum["failed"].as_u64()), (Some("failed"), Some(2), Some(1)));
    b.s.resume(id, None).unwrap();
    b.until("done", |b| b.status("eod", "2026-12-22") == "done");
    assert_eq!(b.fake.order().split_off(3), ["load:JP", "report"], "only the failed value runs again");
    assert_eq!(b.fake.seen.lock().unwrap()[3].params["region"], "JP");

    // From the job as a whole, or from one of its values.
    b.s.resume(id, Some("load:SG")).unwrap();
    b.until("done", |b| b.status("eod", "2026-12-22") == "done");
    assert_eq!(b.fake.order().split_off(5), ["load:SG", "report"]);
    b.s.resume(id, Some("load")).unwrap();
    b.until("done", |b| b.status("eod", "2026-12-22") == "done");
    assert_eq!(b.fake.order().len(), 11);

    // A value for this run only takes the place of the list.
    b.s.start("eod", d("2026-12-22"), None, &[Param::new("region", "SG")], true, "me").unwrap();
    b.until("done", |b| b.status("eod", "2026-12-22") == "done");
    assert_eq!(b.fake.order().split_off(11), ["load:SG", "report"]);

    // One by one, a failure keeps the rest from starting.
    b.s.start("slow", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.until("stopped", |b| b.status("slow", "2026-12-22") == "failed");
    assert_eq!(b.fake.order().split_off(13), ["load:HK", "load:JP"]);
}

/// A list written once, on the schedule: every job that uses the parameter gets a branch per value.
#[test]
fn a_list_on_the_schedule_makes_branches_that_run_side_by_side() {
    let t = project();
    let total = PIPE.replace("PIPE", "total").replace("region = { type = \"string\", default = \"XX\" }\n", "").replace("${param.region}", "all");
    fs::write(t.path().join("pipelines/total.pipe.md"), total).unwrap();
    let write = |lists: &str| {
        schedule(
            t.path(),
            "eod",
            &format!("calendar = \"hkg\"\n\n[params]\n{lists}"),
            &[
                "id = \"extract\"\npipeline = \"a.pipe.md\"",
                "id = \"load\"\npipeline = \"b.pipe.md\"\nafter = [\"extract\"]",
                "id = \"tell\"\ncall = \"POST http://x/${param.region}\"\nafter = [\"load\"]",
                "id = \"total\"\npipeline = \"total.pipe.md\"\nafter = [\"tell\"]",
            ],
        );
    };
    write("region = [\"HK\", \"JP\", \"SG\"]");
    let b = bench(t.path(), "2026-12-23 23:00", |s| {
        if s.job == "load:JP" && s.attempt == 1 { Outcome::failed(Class::Data, "bad") } else { Outcome::done() }
    });
    // HK goes all the way while SG is still at its first job, and the failure of JP stops only JP.
    b.fake.hold("extract:SG");
    let id = b.s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.until("HK is through", |b| b.fake.order().contains(&"tell:HK".to_string()));
    b.until("JP failed", |b| b.fake.order().contains(&"load:JP".to_string()));
    assert!(!b.fake.order().contains(&"load:SG".to_string()));
    b.fake.let_go("extract:SG");
    b.until("stopped", |b| b.status("eod", "2026-12-22") == "failed");
    let ran = b.fake.order();
    assert!(ran.contains(&"tell:SG".to_string()) && !ran.iter().any(|j| j == "tell:JP" || j == "total"), "{ran:?}");
    assert_eq!(ran.len(), 7 + 1, "{ran:?}");
    assert_eq!(b.fake.seen.lock().unwrap().iter().find(|s| s.job == "load:JP").unwrap().params["region"], "JP");

    // Going on takes up JP only, then the job that waits for all branches.
    b.s.resume(id, None).unwrap();
    b.until("done", |b| b.status("eod", "2026-12-22") == "done");
    assert_eq!(b.fake.order().split_off(8), ["load:JP", "tell:JP", "total"]);
    b.s.resume(id, Some("load:HK")).unwrap();
    b.until("again", |b| b.status("eod", "2026-12-22") == "done");
    assert_eq!(b.fake.order().split_off(11), ["load:HK", "tell:HK", "total"]);
    b.s.start("eod", d("2026-12-22"), None, &[Param::new("region", "SG")], true, "me").unwrap();
    b.until("one branch", |b| b.status("eod", "2026-12-22") == "done");
    assert_eq!(b.fake.order().split_off(14), ["extract:SG", "load:SG", "tell:SG", "total"]);

    // Backfill works through the branches of every date.
    b.s.backfill("eod", d("2026-12-21"), d("2026-12-23"), None, &[], false).unwrap();
    b.until("filled", |b| ["2026-12-21", "2026-12-23"].iter().all(|x| b.status("eod", x) == "failed"));
    assert_eq!(b.fake.order().len(), 18 + 2 * 8);

    write("region = [\"HK\", \"HK\"]");
    assert!(b.s.start("eod", d("2026-12-22"), None, &[], true, "me").unwrap_err().to_string().contains("“HK” twice"));
    write("region = [\"HK\", \"JP\"]\nbiz_day = [\"1\", \"2\"]");
    let two = PIPE.replace("PIPE", "a").replace("region = {", "biz_day = { type = \"string\", default = \"1\" }\nregion = {");
    fs::write(t.path().join("pipelines/a.pipe.md"), two).unwrap();
    assert!(b.s.start("eod", d("2026-12-22"), None, &[], true, "me").unwrap_err().to_string().contains("lists together"));
}

#[test]
fn paths_and_subflows_are_checked_before_a_schedule_starts() {
    let t = project();
    let file = |name: &str, text: String| fs::write(t.path().join("pipelines").join(name), text).unwrap();
    schedule(t.path(), "eod", "calendar = \"hkg\"", &["id = \"load\"\npipeline = \"a.pipe.md\""]);
    let b = bench(t.path(), "2026-12-22 23:00", ok);
    let problem = || b.s.start("eod", d("2026-12-22"), None, &[], false, "me").map(|_| ()).map_err(|e| e.to_string());
    file("a.pipe.md", PIPE.replace("PIPE", "a").replace("${env.dir}/in", "${env.nowhere}/in"));
    let e = problem().unwrap_err();
    assert!(e.contains("env.nowhere") && e.contains("src"), "{e}");
    // Only another pipeline can give it rows.
    let part = "~~~~toml pipeline\nid = \"part\"\ninputs = [\"raw\"]\noutputs = { out = \"same\" }\n~~~~\n\n\
                ~~~~toml node\nid = \"same\"\ntype = \"transform.dedup\"\ninput = \"raw\"\nkeys = [\"id\"]\norder_by = [\"amount\"]\n~~~~\n";
    file("a.pipe.md", part.replace("part", "a"));
    assert!(problem().unwrap_err().contains("is a subflow"));
    file("part.pipe.md", part.into());
    let call = "\n~~~~toml node\nid = \"s\"\ntype = \"subflow\"\npipe = \"pipelines/part.pipe.md\"\n\n[inputs]\nraw = \"src\"\n~~~~\n";
    file("a.pipe.md", PIPE.replace("PIPE", "a").replace("input = \"src\"", "input = \"s.out\"") + call);
    assert_eq!(problem(), Ok(()));
}

#[test]
fn a_list_whose_values_would_overwrite_each_other_does_not_start() {
    let t = project();
    let one = PIPE.replace("PIPE", "one").replace("_${param.region}", "");
    fs::write(t.path().join("pipelines/one.pipe.md"), one).unwrap();
    schedule(t.path(), "eod", "calendar = \"hkg\"", &["id = \"load\"\npipeline = \"one.pipe.md\"\nparams = { region = [\"HK\", \"JP\"] }"]);
    let b = bench(t.path(), "2026-12-22 23:00", ok);
    let e = b.s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap_err().to_string();
    assert!(e.contains("replaces the others") && e.contains("${param.region}"), "{e}");
}

#[test]
fn a_state_file_of_the_first_version_is_brought_up_to_date() {
    let t = project();
    schedule(t.path(), "eod", "calendar = \"hkg\"", &["id = \"load\"\npipeline = \"a.pipe.md\""]);
    let b = bench(t.path(), "2026-12-22 23:00", ok);
    b.s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.until("done", |b| b.status("eod", "2026-12-22") == "done");
    b.s.db()
        .execute_batch(
            "DROP TABLE alerts; ALTER TABLE jobs DROP COLUMN stop; ALTER TABLE jobs DROP COLUMN progress;
             ALTER TABLE jobs DROP COLUMN told; ALTER TABLE jobs DROP COLUMN worker;
             ALTER TABLE jobs DROP COLUMN nodes; ALTER TABLE jobs DROP COLUMN usage;
             ALTER TABLE attempts DROP COLUMN unfinished;
             ALTER TABLE batches DROP COLUMN slot_when; ALTER TABLE batches DROP COLUMN slot_time;
             ALTER TABLE batches DROP COLUMN deadline_at; ALTER TABLE batches DROP COLUMN warned_at;
             ALTER TABLE batches DROP COLUMN late_at; ALTER TABLE schedules DROP COLUMN checked_at;
             ALTER TABLE batches DROP COLUMN release; PRAGMA user_version = 1;",
        )
        .unwrap();
    drop(b);
    let b = bench(t.path(), "2026-12-22 23:00", ok);
    assert_eq!(b.job("eod", "2026-12-22", "load").status, "done");
    b.s.start("eod", d("2026-12-22"), None, &[], true, "me").unwrap();
    b.until("done again", |b| b.get("eod", "2026-12-22").unwrap().run_no == 2 && b.status("eod", "2026-12-22") == "done");
}

#[test]
fn a_schedule_that_rests_makes_the_other_wait_for_a_person() {
    let t = project();
    schedule(t.path(), "fx", "calendar = \"hkg\"", &["id = \"load\"\npipeline = \"a.pipe.md\""]);
    schedule(
        t.path(),
        "arc",
        "calendar = \"daily\"\nalert = [\"nobody_there\"]",
        &["id = \"fxjob\"\npipeline = \"a.pipe.md\"\nrequire = { all = [ { schedule = \"fx\" } ] }"],
    );
    let b = bench(t.path(), "2026-12-24 22:10", ok);
    for day in ["2026-12-24", "2026-12-26"] {
        b.at(&format!("{day} 22:10"));
        b.s.start("arc", d(day), None, &[], false, "me").unwrap();
    }
    b.s.start("fx", d("2026-12-24"), None, &[], false, "me").unwrap();
    // On a day that fx works, nothing is asked.
    b.until("same day", |b| b.status("arc", "2026-12-24") == "done");
    b.idle();
    assert_eq!(b.job("arc", "2026-12-26", "fxjob").status, "wait");
    let id = b.get("arc", "2026-12-26").unwrap().id;
    let alerts: i64 = b.s.db().query_row("SELECT COUNT(*) FROM alerts WHERE batch_id = ?1", [id], |r| r.get(0)).unwrap();
    assert_eq!(alerts, 1, "asked once");
    b.s.release(id, "fxjob", "用 24 日的匯率").unwrap();
    b.until("released", |b| b.status("arc", "2026-12-26") == "done");
}

/// A check that only warns lets the result through, so somebody has to hear of it.
#[test]
fn a_check_that_only_warns_is_told() {
    let t = project();
    schedule(t.path(), "eod", "calendar = \"daily\"\nalert = [\"nobody_there\"]", &["id = \"load\"\npipeline = \"a.pipe.md\"", "id = \"next\"\npipeline = \"b.pipe.md\"\nafter = [\"load\"]"]);
    let b = bench(t.path(), "2026-12-22 23:00", |s| match (s.job.as_str(), Outcome::done()) {
        ("load", Outcome::Done { rows, run_id, audit, nodes, .. }) => {
            let why = "RECONCILIATION_CONTRACT_FAILED [rows]: 6 != 1 (only a warning)".to_string();
            Outcome::Done { rows, run_id, audit, nodes, message: Some(why.clone()), unmet: vec![why], usage: None }
        }
        (_, o) => o,
    });
    b.s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.until("done", |b| b.status("eod", "2026-12-22") == "done");
    assert_eq!(b.job("eod", "2026-12-22", "load").message.unwrap(), "RECONCILIATION_CONTRACT_FAILED [rows]: 6 != 1 (only a warning)");
    let told: Vec<(String, String)> = {
        let c = b.s.db();
        let mut q = c.prepare("SELECT subject, body FROM alerts").unwrap();
        let all = q.query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap().map(Result::unwrap).collect();
        all
    };
    assert_eq!(told.len(), 1, "{told:?}");
    assert!(told[0].0.contains("is done, but a check did not pass") && told[0].1.contains("6 != 1"), "{told:?}");
}

#[test]
fn a_condition_may_name_a_date_that_the_pipeline_has_no_use_for() {
    let t = project();
    let still = PIPE.replace("PIPE", "still").replace("biz_date = { type = \"date\", default = \"${sys.today_biz_date}\" }\n", "");
    let still = still.replace("_${param.biz_date}", "");
    fs::write(t.path().join("pipelines/still.pipe.md"), still).unwrap();
    let wait = "id = \"one\"\npipeline = \"still.pipe.md\"\nrequire = { all = [ { file = \"data/go_${param.biz_date}.txt\" }, { notify = \"core ${param.biz_date}\" } ] }";
    schedule(t.path(), "eod", "calendar = \"hkg\"", &[wait]);
    fs::write(t.path().join("data/go_20261222.txt"), "").unwrap();
    fs::write(t.path().join("data/go_20261222.txt.done"), "").unwrap();
    let b = bench(t.path(), "2026-12-22 23:00", ok);
    b.s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.until("the file is seen", |b| {
        let v = b.s.detail("eod", None, Some(d("2026-12-22")), None, None).unwrap();
        let c = v["batch"]["conditions"].as_array().unwrap().clone();
        !c[0]["met_at"].is_null() && c[1]["detail"] == "signal core 20261222"
    });
}
