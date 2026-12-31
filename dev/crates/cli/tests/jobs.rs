//! Each pipeline of a schedule runs in a program of its own.
#![cfg(unix)]

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const PIPE: &str = r#"# big

~~~~toml pipeline
id = "big"
version = "1.0.0"

[params]
biz_date = { type = "date", default = "${sys.today_biz_date}" }
~~~~

~~~~toml node
id = "src"
type = "source.file"
uri = "data/big.csv"

[schema]
id = "string!"
amount = "decimal(18, 2)?"
~~~~

~~~~toml node
id = "snk"
type = "sink.file"
input = "src"
uri = "data/out/big_${param.biz_date}.csv"
~~~~
"#;

fn project(rows: usize) -> tempfile::TempDir {
    let t = tempfile::tempdir().unwrap();
    for d in ["pipelines", "schedules", "calendars", "data/out", "tmp"] {
        fs::create_dir_all(t.path().join(d)).unwrap();
    }
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../demo");
    fs::copy(repo.join("calendars/hkg.toml"), t.path().join("calendars/hkg.toml")).unwrap();
    fs::write(t.path().join("clearpipe.toml"), "[scheduler]\n").unwrap();
    fs::write(t.path().join("pipelines/big.pipe.md"), PIPE).unwrap();
    let schedule = "# S（`s`）\n\n~~~~toml schedule\nid = \"s\"\nstart = \"22:00\"\ncalendar = \"hkg\"\n~~~~\n\n\
                    ### load\n\n~~~~toml job\nid = \"load\"\npipeline = \"big.pipe.md\"\n~~~~\n";
    fs::write(t.path().join("schedules/s.sched.md"), schedule).unwrap();
    let csv: String = (0..rows).map(|i| format!("{i},{}.25\n", i % 977)).collect();
    fs::write(t.path().join("data/big.csv"), format!("id,amount\n{csv}")).unwrap();
    t
}

fn start(dir: &Path) -> Child {
    schedule(dir, "start")
}

fn schedule(dir: &Path, what: &str) -> Child {
    Command::new(env!("CARGO_BIN_EXE_clearpipe"))
        .args(["schedule", what, "s", "--date", "2026-12-22"])
        .current_dir(dir)
        .env("TMPDIR", dir.join("tmp"))
        .stdout(Stdio::piped())
        .spawn()
        .unwrap()
}

/// The program that `master` started for its job, once it is reading.
fn job_of(master: &Child, dir: &Path) -> i32 {
    let end = Instant::now() + Duration::from_secs(30);
    while Instant::now() < end {
        let working = fs::read_dir(dir.join("data/out/_runs")).is_ok_and(|d| d.count() > 0);
        let children = told_by("pgrep", &["-P", &master.id().to_string()]);
        if let (true, Some(pid)) = (working, children.lines().next()) {
            return pid.parse().unwrap();
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("no job was started: {:?}", left_over(dir));
}

fn told_by(program: &str, args: &[&str]) -> String {
    String::from_utf8(Command::new(program).args(args).output().unwrap().stdout).unwrap()
}

fn kill(pid: i32) {
    signal("KILL", pid);
}

fn signal(name: &str, pid: i32) {
    assert!(Command::new("kill").args(["-s", name, &pid.to_string()]).status().unwrap().success());
}

fn until(what: &str, done: impl Fn() -> bool) {
    let end = Instant::now() + Duration::from_secs(30);
    while !done() {
        assert!(Instant::now() < end, "not {what} in time");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn left_over(dir: &Path) -> Vec<String> {
    let names = |d: &str| fs::read_dir(dir.join(d)).into_iter().flatten().flatten().map(|e| e.file_name().to_string_lossy().to_string());
    names("tmp").chain(names("data/out/_runs")).collect()
}

/// As when the system ends a job because the memory is used up: the master lives on and tries again.
#[test]
fn a_job_that_is_killed_is_tried_again() {
    let t = project(3_000_000);
    let mut master = start(t.path());
    kill(job_of(&master, t.path()));
    let mut told = String::new();
    for line in BufReader::new(master.stdout.take().unwrap()).lines() {
        told += &line.unwrap();
        if told.contains("Tries again") {
            break;
        }
    }
    let alive = master.try_wait().unwrap().is_none();
    master.kill().unwrap();
    master.wait().unwrap();
    assert!(alive && told.contains("Not enough memory") && told.contains("Tries again"), "{told}");
    assert_eq!(left_over(t.path()), [String::new(); 0]);
}

#[test]
fn a_job_ends_with_its_master() {
    let t = project(3_000_000);
    let mut master = start(t.path());
    let job = job_of(&master, t.path());
    master.kill().unwrap();
    master.wait().unwrap();
    // One that has ended but that nobody has asked about is a Z.
    let alive = || !["", "Z"].contains(&told_by("ps", &["-o", "stat=", "-p", &job.to_string()]).trim().get(..1).unwrap_or(""));
    let end = Instant::now() + Duration::from_secs(5);
    while alive() && Instant::now() < end {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(!alive());
    assert!(!t.path().join("data/out/big_20261222.csv").exists());
    assert_eq!(left_over(t.path()), [String::new(); 0]);
}

/// As after a power cut: nobody could clean up.
#[test]
fn the_next_attempt_deletes_what_was_left() {
    let t = project(3_000_000);
    let mut master = start(t.path());
    let job = job_of(&master, t.path());
    // Not the job: the system itself ends a stopped job whose master is gone.
    signal("STOP", master.id() as i32);
    until("stopped", || told_by("ps", &["-o", "stat=", "-p", &master.id().to_string()]).starts_with('T'));
    kill(job);
    // The kill only counts from when the system comes to it. A master that is gone before that
    // makes the job clean up by itself. The stopped master does not ask about it, so it is a Z.
    until("killed", || told_by("ps", &["-o", "stat=", "-p", &job.to_string()]).starts_with('Z'));
    master.kill().unwrap();
    master.wait().unwrap();
    let left = || fs::read_dir(t.path().join("data/out/_runs")).unwrap().count();
    assert_eq!(left(), 1);
    fs::create_dir(t.path().join("data/out/_runs/of_another_run")).unwrap();
    let o = schedule(t.path(), "resume").wait_with_output().unwrap();
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stdout));
    assert!(t.path().join("data/out/big_20261222.csv").exists());
    assert!(t.path().join("data/out/_runs/of_another_run").exists());
    assert_eq!(left(), 1);
}

#[test]
fn a_command_that_follows_another_one_takes_over_when_it_is_gone() {
    let t = project(3_000_000);
    let s = fs::read_to_string(t.path().join("schedules/s.sched.md")).unwrap();
    fs::write(t.path().join("schedules/t.sched.md"), s.replace("`s`", "`t`").replace("id = \"s\"", "id = \"t\"")).unwrap();
    let mut master = start(t.path());
    job_of(&master, t.path());
    let mut second = Command::new(env!("CARGO_BIN_EXE_clearpipe"))
        .args(["schedule", "start", "t", "--date", "2026-12-23"])
        .current_dir(t.path())
        .env("TMPDIR", t.path().join("tmp"))
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(second.stdout.take().unwrap()).lines().map(|l| l.unwrap());
    lines.find(|l| l.starts_with("Handed to")).expect("it follows");
    kill(master.id() as i32);
    master.wait().unwrap();
    lines.find(|l| l.contains("goes on here")).expect("it takes over");
    lines.for_each(drop);
    assert!(second.wait().unwrap().success());
    assert!(t.path().join("data/out/big_20261223.csv").exists());
}

#[test]
fn a_run_on_the_command_line_cleans_up_when_it_is_stopped() {
    let t = project(3_000_000);
    for how in ["INT", "TERM"] {
        let run = Command::new(env!("CARGO_BIN_EXE_clearpipe"))
            .args(["run", "pipelines/big.pipe.md", "--param", "biz_date=2026-12-22"])
            .current_dir(t.path())
            .env("TMPDIR", t.path().join("tmp"))
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        until("running", || left_over(t.path()).iter().any(|n| n.starts_with("run_")));
        signal(how, run.id() as i32);
        let o = run.wait_with_output().unwrap();
        let err = String::from_utf8(o.stderr).unwrap();
        assert!(!o.status.success() && err.contains("nothing was published"), "{err}");
        assert!(!t.path().join("data/out/big_20261222.csv").exists());
        assert_eq!(left_over(t.path()), [String::new(); 0]);
    }
}

/// Does not outlive a test that fails.
struct Ends(Child);

impl Drop for Ends {
    fn drop(&mut self) {
        let _ = self.0.kill();
    }
}

/// A master, what it prints, and a run that was just asked for on its page. Keep all three: a master
/// whose output nobody reads any more ends by itself.
fn run_on_the_page(t: &tempfile::TempDir) -> (Ends, BufReader<std::process::ChildStdout>, std::net::TcpStream) {
    let master = Command::new(env!("CARGO_BIN_EXE_clearpipe"))
        .args(["ui", "--port", "0"])
        .current_dir(t.path())
        .env("TMPDIR", t.path().join("tmp"))
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut master = Ends(master);
    let mut printed = BufReader::new(master.0.stdout.take().unwrap());
    let address = printed.by_ref().lines().map(|l| l.unwrap()).find_map(|l| l.split_once("running at http://").map(|(_, a)| a.to_string())).unwrap();
    let body = r#"{"file":"pipelines/big.pipe.md","env":"dev","params":{"biz_date":"2026-12-22"}}"#;
    let mut page = std::net::TcpStream::connect(&address).unwrap();
    write!(page, "POST /api/pipeline/run HTTP/1.1\r\nHost: {address}\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
    (master, printed, page)
}

#[test]
fn a_run_on_the_page_cleans_up_when_the_master_is_stopped() {
    let t = project(3_000_000);
    let (mut master, _printed, _page) = run_on_the_page(&t);
    until("running", || left_over(t.path()).iter().any(|n| n.starts_with("run_")));
    signal("TERM", master.0.id() as i32);
    assert!(master.0.wait().unwrap().success());
    assert!(!t.path().join("data/out/big_20261222.csv").exists());
    assert_eq!(left_over(t.path()), [String::new(); 0]);
}

/// The run is only beginning, so it does not listen yet.
#[test]
fn a_run_on_the_page_publishes_nothing_when_the_master_is_stopped_at_once() {
    let t = project(3_000_000);
    for wait in (2..26).step_by(3) {
        let (mut master, _printed, _page) = run_on_the_page(&t);
        std::thread::sleep(Duration::from_millis(wait));
        signal("TERM", master.0.id() as i32);
        assert!(master.0.wait().unwrap().success());
        assert!(!t.path().join("data/out/big_20261222.csv").exists(), "stopped after {wait} ms");
    }
}

#[test]
fn a_job_can_be_stopped() {
    let t = project(3_000_000);
    let master = start(t.path());
    job_of(&master, t.path());
    let stop = Command::new(env!("CARGO_BIN_EXE_clearpipe"))
        .args(["schedule", "stop", "s", "--date", "2026-12-22"])
        .current_dir(t.path())
        .output()
        .unwrap();
    assert!(stop.status.success());
    let o = master.wait_with_output().unwrap();
    let out = String::from_utf8(o.stdout).unwrap();
    assert!(!o.status.success() && out.contains("Stopped by hand"), "{out}");
    assert!(!t.path().join("data/out/big_20261222.csv").exists());
    assert_eq!(left_over(t.path()), [String::new(); 0]);
}

/// Three days that each need the one before; the file of the second is not there.
fn stopped_halfway() -> tempfile::TempDir {
    let t = project(1);
    let root = t.path();
    fs::write(root.join("pipelines/big.pipe.md"), PIPE.replace("data/big.csv", "data/in_${param.biz_date}.csv")).unwrap();
    let f = root.join("schedules/s.sched.md");
    let text = fs::read_to_string(&f).unwrap();
    fs::write(&f, text.replace("calendar = \"hkg\"", "calendar = \"hkg\"\nprevious = \"required\"")).unwrap();
    arrives(root, "20261221");
    arrives(root, "20261223");
    let (good, said) = days(root, "backfill", "2026-12-21", "2026-12-23", &[]);
    assert!(!good && said.contains("2026-12-22 did not finish (failed)") && said.contains("2026-12-23 did not finish (waits for the day before)"), "{said}");
    t
}

fn arrives(root: &Path, day: &str) {
    fs::write(root.join(format!("data/in_{day}.csv")), "id,amount\n1,1.00\n").unwrap();
}

fn written(root: &Path, day: &str) -> bool {
    root.join(format!("data/out/big_{day}.csv")).is_file()
}

/// What the command says, and whether it ended well. It may not wait for ever.
fn days(root: &Path, what: &str, from: &str, to: &str, more: &[&str]) -> (bool, String) {
    let mut c = Command::new(env!("CARGO_BIN_EXE_clearpipe"));
    c.args(["schedule", what, "s"]);
    if what == "backfill" { c.args(["--from", from, "--to", to]) } else { c.args(["--date", from]) };
    let mut child = c.args(more).current_dir(root).env("TMPDIR", root.join("tmp")).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
    let end = Instant::now() + Duration::from_secs(30);
    while child.try_wait().unwrap().is_none() {
        if Instant::now() > end {
            child.kill().unwrap();
            panic!("{what} {from} {to} does not end");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let out = child.wait_with_output().unwrap();
    (out.status.success(), String::from_utf8_lossy(&out.stdout).to_string() + &String::from_utf8_lossy(&out.stderr))
}

#[test]
fn a_backfill_after_a_failure_does_the_days_that_waited() {
    for more in [&[][..], &["--redo"]] {
        let t = stopped_halfway();
        // Still broken: says so, and does not end well.
        let (good, said) = days(t.path(), "backfill", "2026-12-23", "2026-12-23", more);
        assert!(!good && said.contains("2026-12-22"), "{said}");
        arrives(t.path(), "20261222");
        let (good, said) = days(t.path(), "backfill", "2026-12-22", "2026-12-23", &["--redo"]);
        assert!(good && written(t.path(), "20261222") && written(t.path(), "20261223"), "{said}");
    }
}

#[test]
fn a_day_that_goes_on_takes_the_days_that_waited_for_it_with_it() {
    let t = stopped_halfway();
    let (good, said) = days(t.path(), "resume", "2026-12-23", "", &[]);
    assert!(!good && said.contains("waits for the day before"), "{said}");
    arrives(t.path(), "20261222");
    let (good, said) = days(t.path(), "resume", "2026-12-22", "", &[]);
    assert!(good && written(t.path(), "20261222") && written(t.path(), "20261223"), "{said}");
    // Nothing is left that looks as if it still ran.
    let (_, said) = days(t.path(), "status", "2026-12-23", "", &[]);
    assert!(said.starts_with("S") && said.lines().next().unwrap().ends_with("done"), "{said}");
}

#[test]
fn a_failure_does_not_keep_days_that_do_not_need_it_from_running() {
    let t = stopped_halfway();
    let f = t.path().join("schedules/s.sched.md");
    fs::write(&f, fs::read_to_string(&f).unwrap().replace("\nprevious = \"required\"", "")).unwrap();
    for d in ["20261207", "20261208", "20261209", "20261210", "20261211", "20261214", "20261215", "20261216", "20261217", "20261218"] {
        if d != "20261210" && d != "20261208" {
            arrives(t.path(), d);
        }
    }
    let (good, said) = days(t.path(), "backfill", "2026-12-07", "2026-12-18", &[]);
    assert!(!good && written(t.path(), "20261218") && !said.contains("waits for the day before"), "{said}");
}

/// Every kind of file goes the same way: missing with a star is missing, now, and not tried again.
/// `days` waits half a minute, and another try would come after a whole one.
#[test]
fn a_file_that_is_missing_fails_at_once_with_a_star_too() {
    let sources = [
        "uri = \"data/in_${param.biz_date}.csv\"",
        "uri = \"data/in_*${param.biz_date}.csv\"",
        "uri = \"data/in_*${param.biz_date}.parquet\"",
        "uri = \"data/in_*${param.biz_date}.xlsx\"",
        "uri = \"data/in_*${param.biz_date}.json\"\nrows = \"items\"",
    ];
    for source in sources {
        let t = project(1);
        fs::write(t.path().join("pipelines/big.pipe.md"), PIPE.replace("uri = \"data/big.csv\"", source).replace("[schema]", if source.contains(".xlsx") || source.contains(".json") { "[columns]" } else { "[schema]" })).unwrap();
        let (good, said) = days(t.path(), "start", "2026-12-22", "", &[]);
        assert!(!good && said.contains("Problem in the data") && !said.contains("Tries again"), "{source}: {said}");
        assert_eq!(said.contains("only waits for files with 'require'"), source.contains('*'), "{source}: {said}");
    }
}

#[test]
fn a_schedule_does_not_wait_for_a_star() {
    let t = project(1);
    let f = t.path().join("schedules/s.sched.md");
    let text = fs::read_to_string(&f).unwrap();
    let wait = |file: &str| {
        fs::write(&f, text.replacen("pipeline = \"big.pipe.md\"", &format!("pipeline = \"big.pipe.md\"\nrequire = {{ all = [ {{ file = \"{file}\" }} ] }}\nwait_limit = \"1m\""), 1)).unwrap();
        let o = Command::new(env!("CARGO_BIN_EXE_clearpipe")).args(["schedule", "check"]).current_dir(t.path()).output().unwrap();
        String::from_utf8_lossy(&o.stdout).to_string() + &String::from_utf8_lossy(&o.stderr)
    };
    let said = wait("data/in_*.csv");
    assert!(said.contains("must be the full name of one file, without *: data/in_*.csv"), "{said}");
    let said = wait("data/in_${param.biz_date}.csv");
    assert!(!said.contains("full name of one file"), "{said}");
}
