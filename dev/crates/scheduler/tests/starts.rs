//! Several starts, branches with a condition, deadlines and scripts.

mod common;

use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
#[cfg(unix)]
use std::time::Duration;

use common::*;
use scheduler::project::Project;
use scheduler::runner::{Class, Outcome};
use scheduler::state;
use scheduler::Scheduler;

fn ok(_: &Seen) -> Outcome {
    Outcome::done()
}

/// A schedule whose head is given in full, with `when` sections.
fn write(root: &Path, id: &str, head: &str, whens: &[&str], jobs: &[&str]) {
    let mut s = format!("# {id}\n\n~~~~toml schedule\nid = \"{id}\"\ncalendar = \"hkg\"\n{head}\n~~~~\n\n");
    for (kind, all) in [("when", whens), ("job", jobs)] {
        for x in all {
            s.push_str(&format!("### {}\n\n~~~~toml {kind}\n{x}\n~~~~\n\n", x.split('"').nth(1).unwrap()));
        }
    }
    fs::write(root.join(format!("schedules/{id}.sched.md")), s).unwrap();
}

fn log(b: &Bench, id: &str, date: &str) -> String {
    let batch = b.get(id, date).unwrap();
    state::events(&b.s.db(), batch.id).unwrap().into_iter().rev().map(|e| e.text + "\n").collect()
}

fn alerts(b: &Bench) -> Vec<String> {
    let db = b.s.db();
    let mut q = db.prepare("SELECT subject FROM alerts ORDER BY id").unwrap();
    let rows = q.query_map([], |r| r.get(0)).unwrap();
    rows.collect::<Result<_, _>>().unwrap()
}

#[test]
fn several_runs_on_one_date_stay_apart() {
    let t = project();
    write(t.path(), "day", "start = [\"10:00\", \"14:00\"]\nprevious = \"independent\"", &[], &["id = \"load\"\npipeline = \"a.pipe.md\"\nparams = { region = \"r${schedule.run_time}\" }"]);
    let bad = Arc::new(AtomicBool::new(true));
    let first = Arc::clone(&bad);
    let b = bench(t.path(), "2026-12-22 09:00", move |s| {
        let fail = s.params["region"] == "r1000" && first.load(Ordering::SeqCst);
        if fail { Outcome::failed(Class::Data, "x") } else { Outcome::done() }
    });
    b.s.enable("day", true).unwrap();
    b.idle();
    assert_eq!(b.at_status("day", "2026-12-22", "1000"), "none");
    b.at("2026-12-22 10:00");
    b.until("first", |b| b.at_status("day", "2026-12-22", "1000") == "failed");
    // The first one failed; the second runs all the same.
    b.at("2026-12-22 14:01");
    b.until("second", |b| b.at_status("day", "2026-12-22", "1400") == "done");
    assert_eq!(b.at_status("day", "2026-12-22", "1000"), "failed");
    let e = b.s.start("day", d("2026-12-22"), None, &[], true, "me").unwrap_err().to_string();
    assert!(e.contains("1000, 1400"), "{e}");
    bad.store(false, Ordering::SeqCst);
    b.s.start("day", d("2026-12-22"), Some("10:00"), &[], true, "me").unwrap();
    b.until("redone", |b| b.at_status("day", "2026-12-22", "1000") == "done");
    let v = b.s.detail("day", None, Some(d("2026-12-22")), Some("1000"), None).unwrap();
    assert_eq!((v["batch"]["batch"]["run_no"].as_i64(), v["runs"].as_array().unwrap().len()), (Some(2), 2));
    assert_eq!((v["slots"].as_array().unwrap().len(), v["days"][21]["status"].as_str()), (2, Some("done")));
    assert_eq!(v["upcoming"][0]["date"], "2026-12-23");
    // A backfill takes both runs of every past date, and of today only what is due.
    b.at("2026-12-24 11:00");
    let runs = b.s.backfill("day", d("2026-12-23"), d("2026-12-24"), None, &[], false).unwrap();
    assert_eq!(runs.iter().map(|r| r.slot.key()).collect::<Vec<_>>(), ["1000", "1400", "1000"]);
}

#[test]
fn a_required_run_waits_for_the_one_before_it() {
    let t = project();
    write(t.path(), "day", "start = \"09:00-11:00/1h\"\nprevious = \"required\"", &[], &["id = \"load\"\npipeline = \"a.pipe.md\""]);
    let b = bench(t.path(), "2026-12-22 08:00", |s| if s.attempt == 1 { Outcome::failed(Class::Data, "x") } else { Outcome::done() });
    b.s.enable("day", true).unwrap();
    b.at("2026-12-22 11:30");
    b.until("failed", |b| b.at_status("day", "2026-12-22", "0900") == "failed");
    b.idle();
    assert_eq!((b.at_status("day", "2026-12-22", "1000"), b.at_status("day", "2026-12-22", "1100")), ("queued".into(), "queued".into()));
    let first = state::batches_on(&b.s.db(), "day", d("2026-12-22")).unwrap()[0].id;
    b.s.resume(first, None).unwrap();
    b.until("the next one", |b| b.at_status("day", "2026-12-22", "1000") == "failed");
}

const PRE: &str = "id = \"pre\"\ndays = \"month_end - 3\"\nstart = \"22:00\"\nparams = { report = \"pre\" }";
const MONTHLY: &str = "id = \"monthly\"\ndays = \"month_end - 1\"\nstart = \"22:00\"\nparams = { report = \"monthly\" }";

#[test]
fn month_end_starts_with_their_own_parameters() {
    let t = project();
    let jobs = [
        "id = \"load\"\npipeline = \"a.pipe.md\"\nparams = { region = \"${schedule.biz_date}\" }",
        "id = \"send\"\npipeline = \"b.pipe.md\"\nafter = [\"load\"]\nrun_if = \"when == 'monthly'\"",
        "id = \"file\"\npipeline = \"b.pipe.md\"\nafter = [\"send\"]",
        "id = \"note\"\npipeline = \"c.pipe.md\"\nafter = [\"load\"]\nrun_if = \"param.report = 'pre'\"",
        "id = \"close\"\npipeline = \"c.pipe.md\"\nafter = [\"file\", \"note\"]",
    ];
    write(t.path(), "eom", "", &[PRE, MONTHLY], &jobs);
    let b = bench(t.path(), "2026-12-01 09:00", ok);
    assert_eq!(b.s.enable("eom", true).unwrap(), Some(d("2026-12-28")));
    // The last business day is 31 December.
    b.at("2026-12-28 22:00");
    b.until("pre", |b| b.at_status("eom", "2026-12-28", "pre") == "done");
    assert_eq!(b.fake.order(), ["load", "note", "close"]);
    let file = b.job("eom", "2026-12-28", "file");
    assert_eq!(file.status, "skipped");
    assert_eq!(file.message.unwrap(), "Skipped along with “send”. The condition does not hold: when == 'monthly' (when=pre)");
    b.at("2026-12-29 23:00");
    b.idle();
    assert_eq!(b.status("eom", "2026-12-29"), "none");
    b.at("2026-12-30 22:00");
    b.until("monthly", |b| b.at_status("eom", "2026-12-30", "monthly") == "done");
    assert_eq!(b.fake.order()[3..], ["load", "send", "file", "close"]);
    // A backfill decides the same way.
    b.s.backfill("eom", d("2026-12-01"), d("2026-12-30"), Some("pre"), &[], true).unwrap();
    b.until("again", |b| b.get("eom", "2026-12-28").is_some_and(|x| x.run_no == 2 && x.status == "done"));
    assert_eq!(b.fake.order()[7..], ["load", "note", "close"]);
    let e = b.s.start("eom", d("2026-12-22"), None, &[], false, "me").unwrap_err().to_string();
    assert!(e.contains("has no planned start"), "{e}");
}

/// A start that is added today is not made up for all the months before.
#[test]
fn a_new_start_does_not_run_for_the_past() {
    let t = project();
    let job = ["id = \"load\"\npipeline = \"a.pipe.md\""];
    write(t.path(), "eom", "", &[MONTHLY], &job);
    let b = bench(t.path(), "2026-10-01 09:00", ok);
    b.s.enable("eom", true).unwrap();
    b.at("2026-12-22 09:00");
    b.until("both months", |b| b.status("eom", "2026-10-29") == "done" && b.status("eom", "2026-11-27") == "done");
    write(t.path(), "eom", "", &[MONTHLY, "id = \"mid\"\ndays = \"15, 23\"\nstart = \"10:00\""], &job);
    b.idle();
    assert_eq!((b.status("eom", "2026-12-15"), b.status("eom", "2026-10-15")), ("none".into(), "none".into()));
    b.at("2026-12-23 10:00");
    b.until("the new one", |b| b.status("eom", "2026-12-23") == "done");
}

#[test]
fn branches_are_skipped_up_to_where_they_meet() {
    let t = project();
    let head = "start = \"22:00\"\n[params]\nregion = [\"HK\", \"JP\"]";
    let jobs = [
        "id = \"extract\"\npipeline = \"a.pipe.md\"\nrun_if = \"param.region <> 'JP'\"",
        "id = \"load\"\npipeline = \"b.pipe.md\"\nafter = [\"extract\"]",
        "id = \"sum\"\npipeline = \"c.pipe.md\"\nafter = [\"load\"]\nparams = { region = \"all\" }",
        "id = \"big\"\npipeline = \"c.pipe.md\"\nafter = [\"load\"]\nrun_if = \"load.rows > 100\"\nparams = { region = \"all\" }",
        "id = \"after_big\"\npipeline = \"c.pipe.md\"\nafter = [\"big\"]\nparams = { region = \"all\" }",
    ];
    write(t.path(), "eod", head, &[], &jobs);
    let b = bench(t.path(), "2026-12-22 23:00", |s| Outcome::Done {
        rows: Some(if s.job == "load:HK" { 100 } else { 1 }),
        run_id: None,
        audit: None,
        message: None,
        nodes: Vec::new(),
        unmet: Vec::new(),
        usage: None,
    });
    b.s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.until("done", |b| b.status("eod", "2026-12-22") == "done");
    assert_eq!(b.fake.order(), ["extract:HK", "load:HK", "sum"]);
    let why = b.job("eod", "2026-12-22", "after_big").message.unwrap();
    assert_eq!(why, "Skipped along with “big”. The condition does not hold: load.rows > 100 (load.rows=100)");
}

/// A list splits the jobs in the same way whether or not a condition asks which start it is.
#[test]
fn branches_and_starts_go_together() {
    let t = project();
    let head = "[params]\nregion = [\"HK\", \"JP\"]";
    let three = MONTHLY.replace("report = \"monthly\"", "report = \"monthly\", region = [\"HK\", \"JP\", \"SG\"]");
    let one = "id = \"tiny\"\ndays = \"10\"\nstart = \"22:00\"\nparams = { region = \"UK\" }";
    let jobs = [
        "id = \"load\"\npipeline = \"a.pipe.md\"",
        "id = \"send\"\npipeline = \"b.pipe.md\"\nafter = [\"load\"]\nrun_if = \"when = 'monthly'\"",
        "id = \"sum\"\npipeline = \"c.pipe.md\"\nafter = [\"load\", \"send\"]\nparams = { region = \"all\" }",
    ];
    write(t.path(), "eom", head, &[PRE, &three, one], &jobs);
    let bad = Arc::new(AtomicBool::new(true));
    let first = Arc::clone(&bad);
    let b = bench(t.path(), "2026-12-28 09:00", move |s| {
        let fail = s.job == "send:JP" && first.load(Ordering::SeqCst);
        if fail { Outcome::failed(Class::Data, "x") } else { Outcome::done() }
    });
    let ran = |from: usize| {
        let mut all = b.fake.order()[from..].to_vec();
        all.sort();
        all
    };
    b.s.enable("eom", true).unwrap();
    b.at("2026-12-28 22:00");
    b.until("pre", |b| b.at_status("eom", "2026-12-28", "pre") == "done");
    assert_eq!(ran(0), ["load:HK", "load:JP", "sum"]);
    assert_eq!(b.job("eom", "2026-12-28", "send:HK").status, "skipped");
    // This start has a list of its own, and its run knows its name when it goes on after a failure.
    b.at("2026-12-30 22:00");
    b.until("monthly", |b| b.at_status("eom", "2026-12-30", "monthly") == "failed");
    assert_eq!(ran(3), ["load:HK", "load:JP", "load:SG", "send:HK", "send:JP", "send:SG"]);
    bad.store(false, Ordering::SeqCst);
    b.s.resume(b.get("eom", "2026-12-30").unwrap().id, None).unwrap();
    b.until("resumed", |b| b.at_status("eom", "2026-12-30", "monthly") == "done");
    assert_eq!(ran(9), ["send:JP", "sum"]);
    // One value in place of the list, and a run by hand.
    b.s.start("eom", d("2026-12-10"), None, &[], false, "me").unwrap();
    b.until("tiny", |b| b.at_status("eom", "2026-12-10", "tiny") == "done");
    assert_eq!(ran(11), ["load", "sum"]);
    assert_eq!(b.fake.seen.lock().unwrap()[11].params["region"], "UK");
    b.s.backfill("eom", d("2026-11-01"), d("2026-11-30"), Some("pre"), &[], false).unwrap();
    b.until("backfill", |b| b.at_status("eom", "2026-11-25", "pre") == "done");
    assert_eq!(ran(13), ["load:HK", "load:JP", "sum"]);
}

#[test]
fn a_failure_can_start_its_own_branch() {
    let t = project();
    let jobs = [
        "id = \"check\"\npipeline = \"a.pipe.md\"",
        "id = \"go\"\npipeline = \"b.pipe.md\"\nafter = [\"check\"]",
        "id = \"repair\"\npipeline = \"c.pipe.md\"\nafter = [\"check\"]\nrun_if = \"check.status = 'failed'\"",
        "id = \"tell\"\npipeline = \"c.pipe.md\"\nafter = [\"repair\"]",
    ];
    write(t.path(), "eod", "start = \"22:00\"", &[], &jobs);
    let b = bench(t.path(), "2026-12-22 23:00", |s| match (s.job.as_str(), s.attempt) {
        ("check", 1) => Outcome::failed(Class::Data, "x"),
        _ => Outcome::done(),
    });
    b.s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.until("stopped", |b| b.status("eod", "2026-12-22") == "failed");
    assert_eq!(b.fake.order(), ["check", "repair", "tell"]);
    // Going on decides the branch again: this time the check is good.
    b.s.resume(b.get("eod", "2026-12-22").unwrap().id, None).unwrap();
    b.until("done", |b| b.status("eod", "2026-12-22") == "done");
    assert_eq!(b.fake.order()[3..], ["check", "go"]);
    assert_eq!(b.job("eod", "2026-12-22", "tell").status, "skipped");
}

fn late_project(more: &str) -> tempfile::TempDir {
    let t = project();
    fs::write(t.path().join("pipelines/z.pipe.md"), PIPE.replace("PIPE", "z").replace("/out", "/backup_out")).unwrap();
    let jobs = [
        "id = \"load\"\npipeline = \"a.pipe.md\"",
        "id = \"report\"\npipeline = \"b.pipe.md\"\nafter = [\"load\"]",
        "id = \"tidy\"\npipeline = \"c.pipe.md\"\nafter = [\"load\"]\nlate_ok = true",
        "id = \"old\"\npipeline = \"z.pipe.md\"\nbackup = true",
    ];
    write(t.path(), "eod", &format!("start = \"22:00\"\ndeadline = \"06:30\"\nalert = [\"ops\"]\n{more}"), &[], &jobs);
    t
}

#[test]
fn the_backup_runs_at_the_deadline_and_the_rest_goes_on() {
    let t = late_project("");
    let b = bench(t.path(), "2026-12-22 21:00", ok);
    b.s.enable("eod", true).unwrap();
    b.fake.hold("report");
    b.at("2026-12-22 22:00");
    b.until("report", |b| b.fake.order().contains(&"report".to_string()));
    b.at("2026-12-23 06:29");
    b.idle();
    assert!(!b.fake.order().contains(&"old".to_string()));
    b.at("2026-12-23 06:30");
    b.until("backup", |b| b.job("eod", "2026-12-22", "old").status == "done");
    assert_eq!((b.status("eod", "2026-12-22"), b.job("eod", "2026-12-22", "report").status), ("running".into(), "run".into()));
    assert!(log(&b, "eod", "2026-12-22").contains("The deadline 06:30 has passed and these are not done: report. The backup jobs start now: old"));
    assert!(alerts(&b)[0].contains("the deadline has passed"), "{:?}", alerts(&b));
    b.fake.let_go("report");
    b.until("done", |b| b.status("eod", "2026-12-22") == "done");
    assert_eq!(alerts(&b).len(), 1);
}

#[test]
fn a_batch_that_has_stopped_or_not_started_still_gets_its_backup() {
    let t = late_project("previous = \"required\"");
    let b = bench(t.path(), "2026-12-22 21:00", |s| if s.job == "load" { Outcome::failed(Class::Data, "x") } else { Outcome::done() });
    b.s.enable("eod", true).unwrap();
    b.at("2026-12-22 22:00");
    b.until("failed", |b| b.status("eod", "2026-12-22") == "failed");
    b.at("2026-12-23 06:30");
    b.until("backup", |b| b.job("eod", "2026-12-22", "old").status == "done" && b.status("eod", "2026-12-22") == "failed");
    // The next date waits for this one, and its report is needed too.
    b.at("2026-12-23 22:00");
    b.until("queued", |b| b.status("eod", "2026-12-23") == "queued");
    b.at("2026-12-24 06:30");
    b.until("its backup", |b| b.job("eod", "2026-12-23", "old").status == "done");
    assert_eq!((b.status("eod", "2026-12-23"), b.job("eod", "2026-12-23", "load").status), ("queued".into(), "wait".into()));
}

#[test]
fn in_time_there_is_no_backup_and_what_may_be_late_does_not_count() {
    let t = late_project("");
    let b = bench(t.path(), "2026-12-22 21:00", ok);
    b.s.enable("eod", true).unwrap();
    b.at("2026-12-22 22:00");
    b.fake.hold("tidy");
    b.until("report", |b| b.job("eod", "2026-12-22", "report").status == "done");
    b.at("2026-12-23 07:00");
    b.idle();
    b.fake.let_go("tidy");
    b.until("done", |b| b.status("eod", "2026-12-22") == "done");
    assert_eq!((b.job("eod", "2026-12-22", "old").status.as_str(), alerts(&b).len()), ("skipped", 0));
    // What is made up for later has no deadline any more.
    b.at("2026-12-24 12:00");
    b.s.backfill("eod", d("2026-12-22"), d("2026-12-22"), None, &[], true).unwrap();
    b.until("again", |b| b.get("eod", "2026-12-22").is_some_and(|x| x.run_no == 2 && x.status == "done"));
    assert!(b.get("eod", "2026-12-22").unwrap().deadline_at.is_none());
}

#[test]
fn people_hear_early_when_it_will_be_late() {
    let t = late_project("");
    let b = bench(t.path(), "2026-12-21 21:00", ok);
    b.s.enable("eod", true).unwrap();
    // The report usually takes an hour.
    b.fake.hold("report");
    b.at("2026-12-21 22:00");
    b.until("report", |b| b.fake.order().contains(&"report".to_string()));
    b.later(3600);
    b.fake.let_go("report");
    b.until("done", |b| b.status("eod", "2026-12-21") == "done");
    b.fake.hold("load");
    b.at("2026-12-22 22:00");
    b.until("load", |b| b.job("eod", "2026-12-22", "load").status == "run");
    b.at("2026-12-23 05:00");
    b.idle();
    assert_eq!(alerts(&b).len(), 0);
    b.at("2026-12-23 05:45");
    b.idle();
    assert!(alerts(&b)[0].contains("May miss the deadline") && alerts(&b).len() == 1);
    assert!(log(&b, "eod", "2026-12-22").contains("finish at about 06:45"));
    b.fake.let_go("load");
    b.until("done", |b| b.status("eod", "2026-12-22") == "done");
}

#[test]
fn mistakes_are_found_before_the_start() {
    let t = project();
    let issues = |head: &str, whens: &[&str], jobs: &[&str]| -> String {
        write(t.path(), "x", head, whens, jobs);
        let s = Scheduler::open(t.path()).unwrap();
        let l = s.project().load("x").unwrap();
        match &l.parsed {
            Err(e) => e.clone(),
            Ok((x, _)) => {
                let all = s.project().issues(x).into_iter().chain(s.project().warnings(x));
                all.map(|i| i.text + "\n").collect()
            }
        }
    };
    let job = "id = \"j\"\npipeline = \"a.pipe.md\"\n";
    let one = |more: &str| issues("start = \"22:00\"", &[], &[&format!("{job}{more}")]);
    assert_eq!(one(""), "");
    assert!(one("run_if = \"param.nothing = 1\"").contains("which has no value"));
    assert!(one("run_if = \"other.rows = 1\"").contains("does not know “other.rows”"));
    assert!(one("run_if = \"when = 'x'\"").contains("no when blocks"));
    assert!(one("run_if = \"param.region =\"").contains("is wrong"));
    assert!(one("backup = true").contains("deadline"));
    assert!(issues("", &[PRE, MONTHLY], &[&format!("{job}run_if = \"when IN ('pre', 'montly')\"")]).contains("“montly”, which does not exist; it can be pre, monthly"));
    assert!(issues("start = \"22:00\"", &[PRE], &[job]).contains("there are when blocks"));
    assert!(issues("", &[PRE, PRE], &[job]).contains("two starts are called"));
    assert!(issues("", &[], &[job]).contains("start"));
    // Both runs of a date would write the same file.
    assert!(issues("start = [\"10:00\", \"14:00\"]", &[], &[job]).contains("only the last result stays"));
    // As would the backup and the job it stands in for.
    let same = "id = \"b\"\npipeline = \"a.pipe.md\"\nbackup = true";
    assert!(issues("start = \"22:00\"\ndeadline = \"2h\"", &[], &[job, same]).contains("replace each other"));
    assert!(issues("start = \"22:00\"", &[], &["id = \"c\"\ncommand = [\"none.sh\"]"]).contains("scripts/none.sh was not found"));
    assert!(issues("start = \"22:00\"", &[], &["id = \"c\"\ncommand = [\"../x.sh\"]"]).contains("in the scripts folder"));
}

#[cfg(unix)]
fn script(root: &Path, name: &str, text: &str) {
    fs::create_dir_all(root.join("scripts")).unwrap();
    let p = root.join("scripts").join(name);
    fs::write(&p, format!("#!/bin/sh\n{text}\n")).unwrap();
    fs::set_permissions(&p, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
}

#[cfg(unix)]
fn run_script(t: &Path, more: &str) -> (Arc<Scheduler>, i64) {
    write(t, "x", "start = \"22:00\"\n[params]\nregion = \"HK; touch /tmp/never\"", &[], &[&format!("id = \"c\"\nretry = 0\n{more}")]);
    let s = Scheduler::open(t).unwrap();
    assert!(s.take_over().unwrap());
    let id = s.start("x", d("2026-12-22"), None, &[], false, "me").unwrap();
    (s, id)
}

#[cfg(unix)]
fn finish(s: &Scheduler, id: i64) -> state::JobRow {
    for _ in 0..300 {
        s.round(false).unwrap();
        s.wait(Duration::from_millis(50));
        if !s.active(&[id]).unwrap() {
            return state::jobs(&s.db(), id).unwrap().remove(0);
        }
    }
    panic!("never ended");
}

#[cfg(unix)]
#[test]
fn scripts_run_with_parameters_and_hidden_secrets() {
    let t = project();
    std::env::set_var("STARTS_PW", "verysecret");
    script(t.path(), "send.sh", "echo \"$1 $PARAM_BIZ_DATE $CLEARPIPE_JOB $STARTS_PW\"");
    let (s, id) = run_script(t.path(), "command = [\"send.sh\", \"${param.region}\"]\nsecret = \"STARTS_PW\"");
    let j = finish(&s, id);
    assert_eq!(j.status, "done", "{:?}", j.message);
    let log = fs::read_to_string(j.message.unwrap().strip_prefix("The whole output is in ").unwrap()).unwrap();
    assert_eq!(log, "HK; touch /tmp/never 20261222 c ****\n");
}

/// `b` adds up what `a` wrote.
#[test]
fn a_running_total_has_to_wait_for_the_date_before() {
    let t = project();
    let source = |uri: &str| {
        let own = "${env.dir}/in_${param.biz_date}.csv";
        fs::write(t.path().join("pipelines/b.pipe.md"), PIPE.replace("PIPE", "b").replace(own, uri)).unwrap();
    };
    let issues = |previous: &str, jobs: &[&str]| -> Vec<String> {
        schedule(t.path(), "sum", &format!("calendar = \"hkg\"\n{previous}"), jobs);
        let p = Project::open(t.path()).unwrap();
        p.issues(&p.schedule("sum").unwrap().0).into_iter().map(|i| format!("{:?} {}", i.job, i.text)).collect()
    };
    let jobs = ["id = \"day\"\npipeline = \"a.pipe.md\"", "id = \"sum\"\npipeline = \"b.pipe.md\"\nafter = [\"day\"]"];
    let every = "${env.dir}/out/a_XX_*.csv";
    for uri in [
        every,
        "${env.dir}/out/a_XX_${param.biz_date:yyyyMM}*.csv",
        "${env.dir}/out/a_XX_${sys.prev_biz_date}.csv",
        "${env.dir}/out/a_XX_${sys.last_month_end_business}.csv",
        "${env.dir}/./out/\"\nformat = \"csv",
    ] {
        source(uri);
        let found = issues("", &jobs);
        assert!(found.len() == 1 && found[0].starts_with("Some(\"sum\")") && found[0].contains("“day”"), "{uri}: {found:?}");
        assert!(found[0].contains("previous = \"required\""));
        assert_eq!(issues("previous = \"required\"", &jobs), [""; 0], "{uri}");
    }
    // The start itself is refused as well, and so is a backfill.
    source(every);
    issues("", &jobs);
    let s = Scheduler::open(t.path()).unwrap();
    assert!(s.start("sum", d("2026-12-22"), None, &[], false, "me").unwrap_err().to_string().contains("earlier days"));

    // One list branch per region reads only what its own region wrote.
    let list = "[params]\nregion = [\"HK\", \"JP\"]";
    source("${env.dir}/out/a_${param.region}_*.csv");
    assert_eq!(issues(list, &jobs).len(), 1);
    for fine in ["${env.dir}/out/a_XX_${param.biz_date}.csv", "${env.dir}/out/b_XX_none_*.csv", "${env.dir}/in_*.csv"] {
        source(fine);
        assert_eq!(issues("", &jobs), [""; 0], "{fine}");
    }
}

/// The schedule's own calendar decides, a day that is given counts first, and the record names the day.
#[test]
fn dates_follow_the_calendar_of_the_schedule() {
    let t = project();
    fs::write(t.path().join("pipelines/m.pipe.md"), PIPE.replace("PIPE", "m").replace("[params]", "[params]\nmonth_end = { type = \"date\", default = \"last_month_end_business\" }\nlast_day = { type = \"date\", default = \"previous\" }")).unwrap();
    schedule(t.path(), "eod", "calendar = \"hkg\"", &[
        "id = \"usual\"\npipeline = \"m.pipe.md\"",
        "id = \"own\"\npipeline = \"m.pipe.md\"\nparams = { region = \"JP\", month_end = \"last_month_end_calendar - 1d\" }",
        "id = \"only\"\npipeline = \"m.pipe.md\"\nparams = { region = \"SG\" }\nrun_if = \"param.month_end == '2026-05-29'\"",
    ]);
    let b = bench(t.path(), "2026-06-22 23:00", ok);
    b.s.start("eod", d("2026-06-22"), None, &[], false, "me").unwrap();
    b.until("done", |b| b.status("eod", "2026-06-22") == "done");
    let get = |job: &str, p: &str| b.fake.seen.lock().unwrap().iter().find(|s| s.job == job).unwrap().params[p].clone();
    // 19 June is a holiday and 31 May a Sunday.
    assert_eq!([get("usual", "last_day"), get("usual", "month_end"), get("own", "month_end")], ["2026-06-18", "2026-05-29", "2026-05-30"]);
    assert_eq!(b.job("eod", "2026-06-22", "own").params.into_iter().find(|p| p.name == "month_end").unwrap().value, "2026-05-30");
    assert_eq!(b.job("eod", "2026-06-22", "only").status, "done");
}

#[cfg(unix)]
#[test]
fn a_script_that_fails_says_why() {
    let t = project();
    script(t.path(), "bad.sh", "echo start; echo 'disk is gone' >&2; exit 7");
    let (s, id) = run_script(t.path(), "command = [\"bad.sh\"]");
    let j = finish(&s, id);
    assert_eq!((j.status.as_str(), j.class.as_deref(), j.attempt), ("failed", Some("command"), 1));
    assert!(j.message.unwrap().starts_with("exit code 7. disk is gone. The whole output is in "));
}

#[cfg(unix)]
#[test]
fn a_script_is_stopped_by_a_person_or_the_clock() {
    let t = project();
    script(t.path(), "slow.sh", "sleep 60 & wait");
    let (s, id) = run_script(t.path(), "command = [\"slow.sh\"]\ntimeout = \"1s\"");
    let j = finish(&s, id);
    assert_eq!(j.class.as_deref(), Some("late"));
    s.resume(id, None).unwrap();
    s.round(false).unwrap();
    s.stop(id, Some("c")).unwrap();
    assert_eq!(finish(&s, id).class.as_deref(), Some("stopped"));
}

#[test]
fn the_month_shows_every_run_of_every_schedule() {
    let t = project();
    let job = "id = \"load\"\npipeline = \"a.pipe.md\"\nparams = { region = \"r${schedule.run_time}\" }";
    write(t.path(), "day", "start = [\"10:00\", \"14:00\"]\nprevious = \"independent\"", &[], &[job]);
    write(t.path(), "still", "start = \"09:00\"", &[], &[job]);
    fs::write(t.path().join("schedules/wrong.sched.md"), "nothing").unwrap();
    let b = bench(t.path(), "2026-12-22 09:30", |s| if s.params["region"] == "r1000" { Outcome::failed(Class::Data, "bad file") } else { Outcome::done() });
    b.s.enable("day", true).unwrap();
    b.at("2026-12-22 10:00");
    b.until("first", |b| b.at_status("day", "2026-12-22", "1000") == "failed");
    b.at("2026-12-22 14:00");
    b.until("second", |b| b.at_status("day", "2026-12-22", "1400") == "done");
    b.at("2026-12-23 12:00");

    let v = b.s.month(None).unwrap();
    assert_eq!((v["month"].as_str(), v["today"].as_str()), (Some("2026-12-01"), Some("2026-12-23")));
    let on = |id: &str, date: &str| -> Vec<(String, String)> {
        let text = |r: &serde_json::Value, k: &str| r[k].as_str().unwrap().to_string();
        let runs = v["runs"].as_array().unwrap().iter().filter(|r| r["schedule"] == id && r["date"] == date);
        runs.map(|r| (text(r, "slot"), text(r, "status"))).collect()
    };
    let is = |all: &[(&str, &str)]| -> Vec<(String, String)> { all.iter().map(|(a, b)| (a.to_string(), b.to_string())).collect() };
    assert_eq!(on("day", "2026-12-21"), is(&[("1000", "off"), ("1400", "off")]), "before it was switched on");
    assert_eq!(on("day", "2026-12-22"), is(&[("1000", "failed"), ("1400", "done")]));
    assert_eq!(on("day", "2026-12-23"), is(&[("1000", "missed"), ("1400", "next")]), "the master did not run at 10:00");
    assert_eq!(on("day", "2026-12-25"), is(&[]), "a holiday");
    assert_eq!(on("still", "2026-12-28"), is(&[("", "off")]), "nobody expects it to start");
    let failed = v["runs"].as_array().unwrap().iter().find(|r| r["status"] == "failed").unwrap();
    assert_eq!((failed["jobs"][0]["job"].as_str(), failed["jobs"][0]["message"].as_str()), (Some("load"), Some("bad file")));
    assert!(v["schedules"].as_array().unwrap().iter().any(|s| s["id"] == "wrong" && s["error"].is_string()));

    let v = b.s.month(Some(d("2027-01-15"))).unwrap();
    let dates: Vec<&str> = v["runs"].as_array().unwrap().iter().map(|r| r["date"].as_str().unwrap()).collect();
    assert!(!dates.is_empty() && dates.iter().all(|d| d.starts_with("2027-01")) && !dates.contains(&"2027-01-01"));
}

/// A run that has stopped is told whatever month is looked at, and a job tells what it wrote.
#[test]
fn a_stopped_run_and_the_files_of_a_job_are_found() {
    let t = project();
    fs::write(t.path().join("audit.json"), r#"{"payload":{"artifacts":[{"stage_id":"out","target_path":"data/out/a.csv","rows":9}]}}"#).unwrap();
    write(t.path(), "eod", "start = \"22:00\"", &[], &["id = \"load\"\npipeline = \"a.pipe.md\"", "id = \"next\"\npipeline = \"b.pipe.md\"\nafter = [\"load\"]"]);
    let b = bench(t.path(), "2026-10-22 23:00", |s| match (s.job.as_str(), Outcome::done()) {
        ("load", Outcome::Done { rows, run_id, nodes, message, unmet, usage, .. }) => Outcome::Done { rows, run_id, nodes, message, unmet, usage, audit: Some("audit.json".into()) },
        _ => Outcome::failed(Class::Data, "x"),
    });
    b.s.start("eod", d("2026-10-22"), None, &[], false, "me").unwrap();
    b.until("failed", |b| b.status("eod", "2026-10-22") == "failed");
    let v = b.s.month(Some(d("2026-12-01"))).unwrap();
    assert_eq!((v["open"].as_array().unwrap().len(), v["open"][0]["date"].as_str(), v["open"][0]["status"].as_str()), (1, Some("2026-10-22"), Some("failed")), "{v}");
    let id = b.get("eod", "2026-10-22").unwrap().id;
    let files = b.s.outputs(id, "load").unwrap();
    assert_eq!((files.len(), files[0]["path"].as_str(), files[0]["rows"].as_i64()), (1, Some("data/out/a.csv"), Some(9)));
    assert!(b.s.outputs(id, "next").unwrap().is_empty() && b.s.outputs(id, "nope").is_err());
    fs::remove_file(t.path().join("schedules/eod.sched.md")).unwrap();
    let v = b.s.month(None).unwrap();
    assert_eq!((v["today"].as_str(), v["open"].as_array().unwrap().len()), (Some("2026-10-22"), 0), "today is known without a schedule");
}

#[test]
fn the_first_job_that_is_done_starts_the_next() {
    let t = project();
    let jobs = [
        "id = \"slow\"\npipeline = \"a.pipe.md\"",
        "id = \"fast\"\npipeline = \"b.pipe.md\"",
        "id = \"tell\"\npipeline = \"c.pipe.md\"\nafter = { any = [\"slow\", \"fast\"] }",
    ];
    write(t.path(), "eod", "start = \"22:00\"", &[], &jobs);
    let b = bench(t.path(), "2026-12-22 23:00", |s| match (s.job.as_str(), s.attempt) {
        ("slow", 1) => Outcome::failed(Class::Data, "x"),
        _ => Outcome::done(),
    });
    b.fake.hold("slow");
    b.s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.until("tell", |b| b.job("eod", "2026-12-22", "tell").status == "done");
    assert_eq!(b.job("eod", "2026-12-22", "slow").status, "run");
    // The other one fails later: the run has a problem, and only that job is done again.
    b.fake.let_go("slow");
    b.until("failed", |b| b.status("eod", "2026-12-22") == "failed");
    b.s.resume(b.get("eod", "2026-12-22").unwrap().id, None).unwrap();
    b.until("done", |b| b.status("eod", "2026-12-22") == "done");
    let mut ran = b.fake.order();
    ran.sort();
    assert_eq!(ran, ["fast", "slow", "slow", "tell"]);
}

#[test]
fn when_none_is_done_the_next_one_does_not_start() {
    let t = project();
    let jobs = |second: &str| {
        [
            "id = \"one\"\npipeline = \"a.pipe.md\"\nrun_if = \"param.region = 'HK'\"".to_string(),
            format!("id = \"two\"\npipeline = \"b.pipe.md\"\n{second}"),
            "id = \"tell\"\npipeline = \"c.pipe.md\"\nafter = { any = [\"one\", \"two\"] }".to_string(),
        ]
    };
    for (id, second) in [("skips", "run_if = \"param.region = 'HK'\""), ("fails", "")] {
        let jobs = jobs(second);
        write(t.path(), id, "start = \"22:00\"", &[], &jobs.each_ref().map(|j| j.as_str()));
    }
    let b = bench(t.path(), "2026-12-22 23:00", |s| if s.job == "two" { Outcome::failed(Class::Data, "x") } else { Outcome::done() });
    b.s.start("skips", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.until("skipped", |b| b.status("skips", "2026-12-22") == "done");
    assert_eq!(b.job("skips", "2026-12-22", "tell").status, "skipped");
    b.s.start("fails", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.until("failed", |b| b.status("fails", "2026-12-22") == "failed");
    assert_eq!(b.job("fails", "2026-12-22", "tell").status, "wait");
}

#[test]
fn a_parameter_from_an_earlier_day_needs_the_days_in_order() {
    let t = project();
    let from = PIPE.replace("PIPE", "a").replace(
        "region = { type = \"string\", default = \"XX\" }",
        "region = { type = \"string\", default = \"XX\" }\nlast = { type = \"int\", from = \"state.a.n\", default = \"0\" }",
    ) + "\n~~~~toml node\nid = \"n\"\ntype = \"transform.aggregate\"\ninput = \"src\"\n[results]\nn = \"count(*)\"\n~~~~\n\n~~~~toml node\nid = \"keep\"\ntype = \"sink.file\"\ninput = \"n\"\ndataset = \"state.a\"\n~~~~\n";
    fs::write(t.path().join("pipelines/a.pipe.md"), from).unwrap();
    let issues = |previous: &str, more: &str| -> Vec<String> {
        schedule(t.path(), "s", &format!("calendar = \"hkg\"\n{previous}"), &[&format!("id = \"a\"\npipeline = \"a.pipe.md\"{more}")]);
        let p = Project::open(t.path()).unwrap();
        p.issues(&p.schedule("s").unwrap().0).into_iter().map(|i| i.text).collect()
    };
    let found = issues("", "");
    assert!(found.len() == 1 && found[0].contains("the parameter last takes what"), "{found:?}");
    assert_eq!(issues("previous = \"required\"", ""), [""; 0]);
    // With a value of its own it reads nothing.
    assert_eq!(issues("", "\n[params]\nlast = \"5\""), [""; 0]);
}

#[test]
fn a_schedule_without_a_time_starts_only_when_somebody_starts_it() {
    let t = project();
    let job = ["id = \"load\"\npipeline = \"a.pipe.md\""];
    write(t.path(), "ask", "start = \"manual\"\nprevious = \"required\"", &[], &job);
    // One kind of start by itself, and one by hand with values of its own.
    write(t.path(), "both", "", &["id = \"day\"\nstart = \"22:00\"\ndeadline = \"2h\"", "id = \"fix\"\nstart = \"manual\"\nparams = { region = \"FIX\" }"], &["id = \"load\"\npipeline = \"a.pipe.md\"\n"]);
    let bad = Arc::new(AtomicBool::new(true));
    let first = Arc::clone(&bad);
    let b = bench(t.path(), "2026-12-21 09:00", move |s| {
        if s.params["biz_date"] == "2026-12-22" && first.load(Ordering::SeqCst) { Outcome::failed(Class::Data, "x") } else { Outcome::done() }
    });
    let e = b.s.enable("ask", true).unwrap_err().to_string();
    assert!(e.contains("only a person or another system"), "{e}");
    b.s.enable("both", true).unwrap();
    b.at("2026-12-21 22:01");
    b.until("the timed one", |b| b.at_status("both", "2026-12-21", "day") == "done");
    b.at("2026-12-23 12:00");
    b.idle();
    assert_eq!((b.at_status("both", "2026-12-21", "fix"), b.at_status("ask", "2026-12-21", "")), ("none".into(), "none".into()));
    // Nothing is late or missed, and nothing is announced.
    let v = b.s.month(Some(d("2026-12-01"))).unwrap();
    let runs = v["runs"].as_array().unwrap();
    let not_run = |r: &&serde_json::Value| (r["schedule"] == "ask" || r["slot"] == "fix") && r["status"] != "off";
    assert_eq!(runs.iter().filter(not_run).count(), 0);
    assert!(b.s.detail("ask", None, None, None, None).unwrap()["upcoming"].as_array().unwrap().is_empty());
    assert!(b.s.detail("both", None, None, None, None).unwrap()["upcoming"].as_array().unwrap().iter().all(|r| r["slot"]["when"] == "day"));

    // The business date is the one that is asked for, and a holiday is none.
    b.s.start("both", d("2026-12-21"), Some("fix"), &[], false, "me").unwrap();
    b.until("by hand", |b| b.at_status("both", "2026-12-21", "fix") == "done");
    b.at("2026-12-28 12:00");
    assert!(b.s.start("ask", d("2026-12-25"), None, &[], false, "me").unwrap_err().to_string().contains("is a rest day"));
    // Days that nobody started do not hold it back; one that failed does.
    b.s.start("ask", d("2026-12-21"), None, &[], false, "me").unwrap();
    b.until("the first", |b| b.at_status("ask", "2026-12-21", "") == "done");
    b.s.start("ask", d("2026-12-24"), None, &[], false, "me").unwrap();
    b.until("days between are no matter", |b| b.at_status("ask", "2026-12-24", "") == "done");
    b.s.start("ask", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.until("one that fails", |b| b.at_status("ask", "2026-12-22", "") == "failed");
    let held = b.s.start("ask", d("2026-12-28"), None, &[], false, "me").err().map(|e| e.to_string());
    assert!(held.as_deref().is_some_and(|e| e.contains("2026-12-22")), "{held:?}");
    bad.store(false, Ordering::SeqCst);
    // A backfill takes the days in their order.
    b.s.backfill("ask", d("2026-12-22"), d("2026-12-28"), None, &[], false).unwrap();
    b.until("backfilled", |b| ["22", "23", "24", "28"].iter().all(|x| b.at_status("ask", &format!("2026-12-{x}"), "") == "done"));

    write(t.path(), "ask", "start = \"manual\"\ndeadline = \"23:00\"", &[], &job);
    assert!(Project::open(t.path()).unwrap().schedule("ask").err().is_some_and(|e| format!("{e:#}").contains("cannot have a deadline")));
}

#[test]
fn a_schedule_with_an_unfinished_pipeline_does_not_start() {
    let t = project();
    write(t.path(), "day", "start = \"10:00\"", &[], &["id = \"load\"\npipeline = \"a.pipe.md\""]);
    let file = t.path().join("pipelines/a.pipe.md");
    let text = fs::read_to_string(&file).unwrap();
    let b = bench(t.path(), "2026-12-22 09:00", ok);
    b.s.enable("day", true).unwrap();
    fs::write(&file, text.replacen("~~~~toml pipeline\n", "~~~~toml pipeline\nunfinished = \"the rate of the branch\"\n", 1)).unwrap();
    let e = format!("{:#}", b.s.start("day", d("2026-12-22"), None, &[], false, "me").unwrap_err());
    assert!(e.contains("a.pipe.md") && e.contains("the rate of the branch"), "{e}");
    b.at("2026-12-22 10:01");
    b.idle();
    assert_ne!(b.at_status("day", "2026-12-22", ""), "done");
}

/// Another schedule waits for the run of its own business date, which somebody starts.
#[test]
fn a_schedule_waits_for_one_that_somebody_starts() {
    let t = project();
    let job = ["id = \"load\"\npipeline = \"a.pipe.md\""];
    let after = |id: &str| [format!("id = \"use\"\npipeline = \"b.pipe.md\"\nrequire = {{ all = [ {{ schedule = \"{id}\" }} ] }}\nwait_limit = \"6h\"")];
    write(t.path(), "ask", "start = \"manual\"", &[], &job);
    write(t.path(), "eod", "start = \"22:00\"\nalert = [\"ops@bank.com\"]", &[], &after("ask").each_ref().map(|j| j.as_str()));
    write(t.path(), "hand", "start = \"manual\"", &[], &after("ask").each_ref().map(|j| j.as_str()));
    // One start by itself and one by hand; a day on which nobody starts the second is complete.
    write(t.path(), "both", "", &["id = \"day\"\nstart = \"21:00\"", "id = \"fix\"\nstart = \"manual\""], &job);
    write(t.path(), "late", "start = \"22:00\"", &[], &after("both").each_ref().map(|j| j.as_str()));
    let bad = Arc::new(AtomicBool::new(true));
    let first = Arc::clone(&bad);
    let b = bench(t.path(), "2026-12-21 09:00", move |s| {
        if s.job == "load" && s.params["biz_date"] == "2026-12-22" && first.load(Ordering::SeqCst) { Outcome::failed(Class::Data, "x") } else { Outcome::done() }
    });
    for id in ["eod", "both", "late"] {
        b.s.enable(id, true).unwrap();
    }
    b.at("2026-12-21 22:01");
    b.idle();
    assert_eq!(b.job("eod", "2026-12-21", "use").status, "wait");
    assert_eq!(b.at_status("ask", "2026-12-21", ""), "none");
    b.until("only the timed start", |b| b.status("late", "2026-12-21") == "done");
    // The run of another date is not the one.
    b.s.start("ask", d("2026-12-18"), None, &[], false, "me").unwrap();
    b.until("another date", |b| b.status("ask", "2026-12-18") == "done");
    b.idle();
    assert_eq!(b.job("eod", "2026-12-21", "use").status, "wait");
    b.s.start("ask", d("2026-12-21"), None, &[], false, "me").unwrap();
    b.until("its own date", |b| b.status("eod", "2026-12-21") == "done");
    b.s.start("hand", d("2026-12-21"), None, &[], false, "me").unwrap();
    b.until("done before", |b| b.status("hand", "2026-12-21") == "done");

    // One that failed is not done, until it goes on.
    b.at("2026-12-22 22:01");
    b.s.start("ask", d("2026-12-22"), None, &[], false, "me").unwrap();
    b.until("failed", |b| b.status("ask", "2026-12-22") == "failed");
    b.idle();
    assert_eq!(b.job("eod", "2026-12-22", "use").status, "wait");
    bad.store(false, Ordering::SeqCst);
    b.s.resume(b.get("ask", "2026-12-22").unwrap().id, None).unwrap();
    b.until("goes on", |b| b.status("eod", "2026-12-22") == "done");

    // Nobody starts it: the wait ends, and somebody hears of it.
    b.at("2026-12-23 22:01");
    b.idle();
    assert_eq!(b.job("eod", "2026-12-23", "use").status, "wait");
    b.at("2026-12-24 04:02");
    b.until("the limit", |b| b.status("eod", "2026-12-23") == "failed");
    assert!(alerts(&b).iter().any(|a| a.contains("eod")), "{:?}", alerts(&b));
}
