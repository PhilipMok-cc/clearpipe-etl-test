//! Backup, restore and cleaning with the program itself: what is restored goes on exactly like the
//! project that was never lost.

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant, SystemTime};

use chrono::{Days, FixedOffset, NaiveDate, Utc};

mod common;

const PIPE: &str = r#"# customers

~~~~toml pipeline
id = "cust"
version = "1.0.0"

[params]
biz_date = { type = "date", default = "${sys.today_biz_date}" }
~~~~

~~~~toml node
id = "src"
type = "source.file"
uri = "data/in/${param.biz_date}.csv"

[schema]
id = "string!"
tier = "string!"
~~~~

~~~~toml node
id = "sk"
type = "transform.surrogate_key"
input = "src"
keys = ["id"]
output = "cust_sk"
key_map = "cust"
~~~~

~~~~toml node
id = "dim"
type = "transform.scd2"
input = "sk"
target_uri = "DIM"
business_keys = ["id"]
tracked_cols = ["tier"]
eff_from_col = "eff_from"
eff_to_col = "eff_to"
is_current_col = "is_current"
surrogate_key_col = "dim_sk"
biz_date_param = "biz_date"
~~~~

~~~~toml node
id = "snk"
type = "sink.file"
input = "dim"
uri = "data/out/${param.biz_date}.csv"
~~~~
"#;

/// The timezone of a project that names none, whatever that of the machine is.
fn zone() -> FixedOffset {
    FixedOffset::east_opt(8 * 3600).unwrap()
}

/// The days end today, because the program works with the clock of the machine.
fn day(n: u64) -> NaiveDate {
    Utc::now().with_timezone(&zone()).date_naive() - Days::new(10 - n)
}

struct Lab {
    t: tempfile::TempDir,
}

impl Lab {
    /// The project `a`, its dimension in `dim`, and a home folder of its own.
    fn new(dim: &str, settings: &str) -> Self {
        let l = Self { t: tempfile::tempdir().unwrap() };
        let a = l.at("a");
        for d in ["pipelines", "schedules", "calendars", "data/in", "data/out"] {
            fs::create_dir_all(a.join(d)).unwrap();
        }
        let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../demo");
        fs::copy(repo.join("calendars/daily.toml"), a.join("calendars/daily.toml")).unwrap();
        fs::write(a.join("clearpipe.toml"), settings.replace("LAB", &slashes(l.t.path()))).unwrap();
        fs::write(a.join("pipelines/cust.pipe.md"), PIPE.replace("DIM", dim)).unwrap();
        let schedule = "# S（`s`）\n\n~~~~toml schedule\nid = \"s\"\nstart = \"00:01\"\nretry = 0\n~~~~\n\n### load\n\n~~~~toml job\nid = \"load\"\npipeline = \"cust.pipe.md\"\n~~~~\n";
        fs::write(a.join("schedules/s.sched.md"), schedule).unwrap();
        // Every day new customers whose names sort before the old ones, and some that change.
        for n in 1..=9u64 {
            let rows: String = (0..n * 3).map(|i| format!("c{},{}\n", 99 - i, ["gold", "silver", "basic"][((i + n / 2) % 3) as usize])).collect();
            fs::write(a.join(format!("data/in/{}.csv", short(n))), format!("id,tier\n{rows}")).unwrap();
        }
        l
    }

    fn at(&self, name: &str) -> PathBuf {
        ir::canonical(self.t.path()).unwrap().join(name)
    }

    fn command(&self, project: &str, args: &[&str]) -> Command {
        let mut c = Command::new(env!("CARGO_BIN_EXE_clearpipe"));
        let dir = self.at(project);
        c.args(args).current_dir(if dir.is_dir() { dir } else { self.at("") }).stdin(Stdio::null());
        c.env("CLEARPIPE_HOME", self.at("home")).env_remove("CLEARPIPE_ENV").env_remove("CLEARPIPE_LOGS");
        c
    }

    fn try_it(&self, project: &str, args: &[&str]) -> Result<String, String> {
        let Output { status, stdout, stderr } = self.command(project, args).output().unwrap();
        let (out, err) = (String::from_utf8(stdout).unwrap(), String::from_utf8(stderr).unwrap());
        if status.success() { Ok(out) } else { Err(format!("{out}{err}")) }
    }

    fn run(&self, project: &str, args: &[&str]) -> String {
        self.try_it(project, args).unwrap_or_else(|e| panic!("{args:?}: {e}"))
    }

    fn backfill(&self, project: &str, from: u64, to: u64) {
        let text = |n| day(n).format("%Y%m%d").to_string();
        self.run(project, &["schedule", "backfill", "s", "--from", &text(from), "--to", &text(to)]);
    }

    /// Source files are not in a backup; the other side still has them.
    fn sources(&self, project: &str) {
        let to = self.at(project).join("data/in");
        fs::create_dir_all(&to).unwrap();
        for e in fs::read_dir(self.at("a/data/in")).unwrap().flatten() {
            fs::copy(e.path(), to.join(e.file_name())).unwrap();
        }
    }
}

/// As in the names of files.
fn short(n: u64) -> String {
    day(n).format("%Y%m%d").to_string()
}

fn slashes(p: &Path) -> String {
    p.to_str().unwrap().replace('\\', "/")
}

/// Every file below a folder with its content.
fn files(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    let (mut out, mut open) = (BTreeMap::new(), vec![dir.to_path_buf()]);
    while let Some(d) = open.pop() {
        for e in fs::read_dir(d).into_iter().flatten().flatten() {
            if e.path().is_dir() { open.push(e.path()) } else { out.insert(slashes(e.path().strip_prefix(dir).unwrap()), fs::read(e.path()).unwrap()); }
        }
    }
    out
}

/// The rows of a Parquet file or several, as text.
fn rows(l: &Lab, project: &str, path: &str, by: &str) -> String {
    let out = l.run(project, &["query", &format!("SELECT * FROM t ORDER BY {by}"), "--table", &format!("t={path}"), "--limit", "1000"]);
    assert!(out.lines().count() > 3, "{out}");
    out
}

fn age(file: &Path, days: u64) {
    let f = fs::File::options().write(true).open(file).unwrap();
    f.set_modified(SystemTime::now() - Duration::from_secs(days * 24 * 3600)).unwrap();
}

/// Another text for the file in which a backup says what it is.
fn with_about(from: &Path, to: &Path, change: impl Fn(&mut serde_json::Value)) {
    let mut zip = zip::ZipArchive::new(fs::File::open(from).unwrap()).unwrap();
    let mut out = zip::ZipWriter::new(fs::File::create(to).unwrap());
    for i in 0..zip.len() {
        let mut f = zip.by_index(i).unwrap();
        let (name, mut b) = (f.name().unwrap().to_string(), Vec::new());
        f.read_to_end(&mut b).unwrap();
        if name == "backup.json" {
            let mut v = serde_json::from_slice(&b).unwrap();
            change(&mut v);
            b = serde_json::to_vec(&v).unwrap();
        }
        out.start_file(name, zip::write::SimpleFileOptions::default()).unwrap();
        out.write_all(&b).unwrap();
    }
    out.finish().unwrap();
}

#[test]
fn a_restored_project_goes_on_like_the_one_that_was_never_lost() {
    let l = Lab::new("data/dim", "");
    l.backfill("a", 1, 4);
    l.run("a", &["schedule", "enable", "s"]);
    fs::create_dir(l.at("safe")).unwrap();
    let file = slashes(&l.at("safe/one.zip"));
    let said = l.run("a", &["backup", &file]);
    assert!(said.contains("made and checked") && said.contains("not encrypted"), "{said}");
    #[cfg(unix)]
    assert_eq!(std::os::unix::fs::PermissionsExt::mode(&fs::metadata(&file).unwrap().permissions()) & 0o777, 0o600);
    l.backfill("a", 5, 7);

    // As if it had been made on the evening of the fourth day.
    let evening = day(4).and_hms_opt(20, 0, 0).unwrap().and_local_timezone(zone()).unwrap();
    let old = slashes(&l.at("safe/old.zip"));
    with_about(Path::new(&file), Path::new(&old), |a| a["made_at"] = serde_json::json!(evening));
    let said = l.run("", &["restore", &old, "--to", &slashes(&l.at("b"))]);
    let days = |n: u64| day(n).format("%Y%m%d").to_string();
    assert!(said.contains(&format!("clearpipe schedule backfill s --from {} --to {}", days(5), days(10))), "{said}");
    assert!(said.contains("Every schedule and service is OFF") && said.contains("clearpipe schedule enable s"), "{said}");
    assert!(l.run("b", &["schedule", "list"]).contains("automatic start: off"));
    assert!(l.run("", &["project", "list"]).contains("  b  "));

    l.sources("b");
    l.backfill("b", 5, 7);
    for n in 5..=7 {
        let out = format!("data/out/{}.csv", short(n));
        assert_eq!(fs::read_to_string(l.at("b").join(&out)).unwrap(), fs::read_to_string(l.at("a").join(&out)).unwrap(), "{out}");
    }
    assert_eq!(rows(&l, "b", "state/dev/keys/cust", "1"), rows(&l, "a", "state/dev/keys/cust", "1"));
    assert_eq!(rows(&l, "b", "data/dim/active.parquet", "dim_sk"), rows(&l, "a", "data/dim/active.parquet", "dim_sk"));
    let history = |p: &str| files(&l.at(p).join("data/dim")).into_keys().filter(|n| n.starts_with("history_")).collect::<Vec<_>>();
    assert_eq!(history("b"), history("a"));
    for h in history("a") {
        if !l.run("a", &["query", "SELECT count(*) AS n FROM t", "--table", &format!("t=data/dim/{h}")]).contains("| 0 ") {
            assert_eq!(l.run("b", &["query", "SELECT * FROM t ORDER BY dim_sk", "--table", &format!("t=data/dim/{h}")]), l.run("a", &["query", "SELECT * FROM t ORDER BY dim_sk", "--table", &format!("t=data/dim/{h}")]), "{h}");
        }
    }
    // The control: when the new days run in another order, the keys are not the same.
    l.run("", &["restore", &file, "--to", &slashes(&l.at("c"))]);
    l.sources("c");
    l.backfill("c", 7, 7);
    assert_ne!(rows(&l, "c", "state/dev/keys/cust", "1"), rows(&l, "a", "state/dev/keys/cust", "1"));
}

#[test]
fn nothing_is_restored_over_what_is_there_or_from_a_damaged_file() {
    let l = Lab::new("LAB/dims/cust", "");
    let pipe = l.at("a/pipelines/cust.pipe.md");
    fs::write(&pipe, fs::read_to_string(&pipe).unwrap().replace("LAB", &slashes(&l.at("")))).unwrap();
    l.backfill("a", 1, 2);
    fs::create_dir(l.at("safe")).unwrap();
    let file = slashes(&l.at("safe/one.zip"));
    let said = l.run("a", &["backup", &file]);
    assert!(said.contains("from outside the project"), "{said}");
    let restore = |f: &str, to: &str| l.try_it("", &["restore", f, "--to", &slashes(&l.at(to))]);

    // The dimension outside the project is still there, and so is the project.
    let before = (files(&l.at("a")), files(&l.at("dims")));
    assert!(restore(&file, "a").unwrap_err().contains("is not empty"));
    let e = restore(&file, "b").unwrap_err();
    assert!(e.contains("is not empty") && e.contains("outside the project"), "{e}");
    assert!(!l.at("b").exists());
    assert!((files(&l.at("a")), files(&l.at("dims"))) == before);

    fs::rename(l.at("dims"), l.at("dims_old")).unwrap();
    let whole = fs::read(&file).unwrap();
    let inside = whole.windows(4).position(|w| w == b"PAR1").unwrap() + 10;
    let mut changed = whole.clone();
    changed[inside] ^= 0x40;
    for (n, bad) in [changed, whole[..whole.len() / 2].to_vec()].into_iter().enumerate() {
        let f = slashes(&l.at(&format!("safe/bad{n}.zip")));
        fs::write(&f, bad).unwrap();
        assert!(restore(&f, "b").unwrap_err().contains("damaged"));
    }
    let f = slashes(&l.at("safe/newer.zip"));
    with_about(Path::new(&file), Path::new(&f), |a| a["version"] = "99.0.0".into());
    assert!(restore(&f, "b").unwrap_err().contains("newer"));
    with_about(Path::new(&file), Path::new(&f), |a| {
        let one = a["files"].as_object_mut().unwrap().remove("project/clearpipe.toml").unwrap();
        a["files"]["project/../../evil"] = one;
    });
    assert!(restore(&f, "b").unwrap_err().contains("changed"));
    assert!(!l.at("b").exists() && !l.at("dims").exists() && !l.at("evil").exists());

    restore(&file, "b").unwrap();
    assert_eq!(rows(&l, "b", &slashes(&l.at("dims/cust/active.parquet")), "dim_sk"), rows(&l, "a", &slashes(&l.at("dims_old/cust/active.parquet")), "dim_sk"));
}

#[test]
fn cleaning_shows_first_and_deletes_only_what_is_old_and_known() {
    let l = Lab::new("data/dim", "[housekeeping]\nscd2_inputs = \"3d\"\nrejects = \"30d\"\n");
    l.backfill("a", 1, 7);
    let a = l.at("a");
    let rejects = a.join(".clearpipe/rejects/cust");
    fs::create_dir_all(&rejects).unwrap();
    for (name, days) in [("src.r1.csv", 40), ("src.r2.csv", 20), ("mine.txt", 400)] {
        fs::write(rejects.join(name), "x").unwrap();
        age(&rejects.join(name), days);
    }
    fs::create_dir_all(a.join(".clearpipe/logs")).unwrap();
    // The first run is over; 999 is of no run, and the last is not a name of ours.
    for name in ["1-x-1.log", "999-x-1.log", "notes.log"] {
        fs::write(a.join(".clearpipe/logs").join(name), "x").unwrap();
        age(&a.join(".clearpipe/logs").join(name), 200);
    }
    fs::write(a.join("data/dim/_inputs/notes.parquet"), "x").unwrap();

    let before = files(&a.join("data"));
    let said = l.run("a", &["clean"]);
    assert!(said.contains("nothing is deleted now") && said.contains("Bad rows (kept for 30 days): 1 files"), "{said}");
    assert!(said.contains(&format!("the first day that can be run again after that will be {}", day(4))) || said.contains(&format!("will be {}", day(4))), "{said}");
    assert!(files(&a.join("data")) == before && rejects.join("src.r1.csv").exists());

    let shown = rows(&l, "a", "data/dim/active.parquet", "dim_sk");
    let said = l.run("a", &["clean", "--yes"]);
    assert!(said.contains("deleted:") && said.contains("automatic cleaning is off"), "{said}");
    assert_eq!(files(&rejects).into_keys().collect::<Vec<_>>(), ["mine.txt", "src.r2.csv"]);
    let logs = files(&a.join(".clearpipe/logs")).into_keys().collect::<Vec<_>>();
    assert_eq!(logs, ["notes.log"]);
    let left: Vec<String> = files(&a.join("data/dim/_inputs")).into_keys().filter(|n| n.starts_with("20")).collect();
    assert_eq!(left, (4..=7).map(|n| format!("{}.parquet", day(n))).collect::<Vec<_>>());
    assert_eq!(rows(&l, "a", "data/dim/active.parquet", "dim_sk"), shown);
    let said = l.run("a", &["clean"]);
    assert!(said.contains("Bad rows (kept for 30 days): nothing to delete"), "{said}");

    // A day that is kept can be run again with a correction; an older one stops and changes nothing.
    let again = |n: u64| l.try_it("a", &["run", "pipelines/cust.pipe.md", "-p", &format!("biz_date={}", day(n))]);
    fs::write(a.join(format!("data/in/{}.csv", short(4))), fs::read_to_string(a.join(format!("data/in/{}.csv", short(4)))).unwrap().replace("c99,", "c99,vip_")).unwrap();
    again(4).unwrap();
    let shown = rows(&l, "a", "data/dim/active.parquet", "dim_sk");
    assert!(again(3).unwrap_err().contains("SCD2_INPUT_NOT_SAVED"));
    assert_eq!(rows(&l, "a", "data/dim/active.parquet", "dim_sk"), shown);
}

/// The master with its pages, until it is dropped.
struct Master(std::process::Child);

impl Drop for Master {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn until(what: &str, mut done: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(60);
    while !done() {
        assert!(Instant::now() < end, "not in time: {what}");
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// A chat channel: the text of every message that arrives.
fn channel() -> (String, std::sync::mpsc::Receiver<String>) {
    let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}/hook", server.local_addr().unwrap());
    let (to, from) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for mut c in server.incoming().map_while(Result::ok) {
            let (mut got, mut block) = (Vec::new(), [0; 4096]);
            let text = loop {
                let n = c.read(&mut block).unwrap_or(0);
                got.extend(&block[..n]);
                let text = String::from_utf8_lossy(&got).into_owned();
                let whole = text.split_once("\r\n\r\n").is_some_and(|(_, body)| serde_json::from_str::<serde_json::Value>(body).is_ok());
                if n == 0 || whole {
                    break text;
                }
            };
            let _ = c.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
            if to.send(text).is_err() {
                break;
            }
        }
    });
    (address, from)
}

#[test]
fn people_are_told_once_and_again_when_it_works() {
    let settings = "[defaults]\nalert = [\"ops\"]\n\n[housekeeping]\nenabled = true\nbackup_dir = \"LAB/disk/safe\"\nscd2_inputs = \"3d\"\n";
    let l = Lab::new("data/dim", settings);
    l.backfill("a", 1, 7);
    let (address, told) = channel();
    let work = || assert!(l.command("a", &["housekeep"]).env("OPS", &address).status().unwrap().success());
    let all = || {
        let mut out = Vec::new();
        while let Ok(t) = told.recv_timeout(Duration::from_millis(500)) {
            out.push(t);
        }
        out
    };
    work();
    let got = all();
    assert_eq!(got.len(), 2, "{got:?}");
    assert!(got[0].contains("the first cleaning waits for you") && got[0].contains("clearpipe clean --yes"), "{}", got[0]);
    assert!(got[1].contains("failed") && got[1].contains("is its disk connected?") && got[1].contains("There is no backup yet"), "{}", got[1]);
    work();
    assert_eq!(all(), Vec::<String>::new(), "once a day is enough");
    fs::create_dir(l.at("disk")).unwrap();
    work();
    let got = all();
    assert!(got.len() == 1 && got[0].contains("works again"), "{got:?}");
    work();
    assert_eq!(all(), Vec::<String>::new());
}

#[test]
fn the_master_does_it_by_itself_only_where_it_is_turned_on() {
    let l = Lab::new("data/dim", "[housekeeping]\nenabled = true\nbackup_dir = \"LAB/safe\"\ncopies = 2\nscd2_inputs = \"3d\"\n");
    l.backfill("a", 1, 7);
    fs::create_dir(l.at("safe")).unwrap();
    fs::write(l.at("safe/other.zip"), "not ours").unwrap();
    let copies = || files(&l.at("safe")).into_keys().filter(|n| n != "other.zip").collect::<Vec<_>>();
    let status = || fs::read_to_string(l.at("a/.clearpipe/housekeeping.json")).unwrap_or_default();
    let inputs = || files(&l.at("a/data/dim/_inputs")).keys().filter(|n| n.ends_with(".parquet")).count();
    {
        let port = common::free_port().to_string();
        let _m = Master(l.command("a", &["ui", "--port", &port]).stdout(Stdio::null()).stderr(Stdio::null()).spawn().unwrap());
        until("the first backup", || status().contains("\"told_waiting\": true") && !copies().is_empty());
    }
    // Nobody has agreed to the cleaning yet.
    assert_eq!((copies().len(), inputs()), (1, 7));
    let said = l.run("a", &["clean"]);
    assert!(said.contains("automatic cleaning waits for you") && said.contains("last backup"), "{said}");
    // The program that the master starts, three more times.
    for _ in 0..3 {
        l.run("a", &["housekeep"]);
    }
    assert_eq!((copies().len(), inputs()), (2, 7));
    assert!(l.at("safe/other.zip").exists());
    // One that a person asked for is not counted and not deleted.
    l.run("a", &["backup"]);
    assert_eq!(copies().len(), 3);
    assert!(l.run("a", &["clean", "--yes"]).contains("from now on this is done every day"));
    assert_eq!(inputs(), 4);
    l.backfill("a", 8, 8);
    l.run("a", &["housekeep"]);
    assert_eq!((copies().len(), inputs()), (3, 4));

    // A disk that is away: the old copies stay, and it says so.
    fs::rename(l.at("safe"), l.at("away")).unwrap();
    let toml = fs::read_to_string(l.at("a/clearpipe.toml")).unwrap();
    fs::write(l.at("a/clearpipe.toml"), toml.replace("/safe", "/safe/disk")).unwrap();
    l.run("a", &["housekeep"]);
    assert!(status().contains("is its disk connected?") && !l.at("safe").exists(), "{}", status());
    fs::rename(l.at("away"), l.at("safe")).unwrap();
    fs::write(l.at("a/clearpipe.toml"), toml.replace("enabled = true", "enabled = false")).unwrap();
    let before = (files(&l.at("safe")), inputs());
    l.run("a", &["housekeep"]);
    assert!((files(&l.at("safe")), inputs()) == before, "it is off");
}

#[test]
fn a_backup_made_while_runs_are_at_work_is_as_good_as_any() {
    let l = Lab::new("data/dim", "");
    fs::create_dir(l.at("safe")).unwrap();
    // Many rows, so that the days take a while.
    for n in 1..=9u64 {
        let more: String = (0..60_000).map(|i| format!("m{i},{}\n", ["gold", "silver"][((i + n) % 2) as usize])).collect();
        let f = l.at("a").join(format!("data/in/{}.csv", short(n)));
        fs::write(&f, fs::read_to_string(&f).unwrap() + &more).unwrap();
    }
    let args = ["schedule", "backfill", "s", "--from", &short(1), "--to", &short(9)];
    let mut work = Master(l.command("a", &args).stdout(Stdio::null()).stderr(Stdio::null()).spawn().unwrap());
    until("the first day", || l.at("a").join(format!("data/out/{}.csv", short(1))).exists());
    let mut made = Vec::new();
    while work.0.try_wait().unwrap().is_none() {
        let file = slashes(&l.at(&format!("safe/{}.zip", made.len())));
        l.run("a", &["backup", &file]);
        made.push(file);
    }
    assert!(work.0.wait().unwrap().success());
    let dates = |p: &str, status: &str| -> Vec<String> {
        let db = rusqlite::Connection::open(l.at(p).join(".clearpipe/scheduler.db")).unwrap();
        let mut q = db.prepare("SELECT biz_date FROM batches WHERE status = ?1 ORDER BY biz_date").unwrap();
        let all = q.query_map([status], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
        all
    };
    let (mut cut, mut tried) = (0, 0);
    // Four of them, from the beginning to the end.
    for (n, file) in made.iter().enumerate().step_by(made.len().div_ceil(4)) {
        let p = format!("r{n}");
        l.run("", &["restore", file, "--to", &slashes(&l.at(&p))]);
        if !l.at(&p).join(".clearpipe/scheduler.db").exists() {
            continue;
        }
        assert!(dates(&p, "running").is_empty() && dates(&p, "queued").is_empty());
        let (done, failed) = (dates(&p, "done").len() as u64, dates(&p, "failed"));
        cut += failed.len();
        if done == 9 {
            continue;
        }
        tried += 1;
        l.sources(&p);
        for d in failed {
            l.run(&p, &["schedule", "resume", "s", "--date", &d.replace('-', "")]);
        }
        let left = dates(&p, "done").len() as u64;
        assert!(left >= done);
        if left < 9 {
            l.backfill(&p, left + 1, 9);
        }
        let out = format!("data/out/{}.csv", short(9));
        assert!(fs::read(l.at(&p).join(&out)).unwrap() == fs::read(l.at("a").join(&out)).unwrap(), "backup {n}, made after {done} days");
    }
    println!("{} backups, {cut} unfinished runs, {tried} gone on with", made.len());
    assert!(cut > 0 && tried > 0, "no backup was made during a run");
}

#[test]
fn a_backup_that_was_cut_off_is_taken_away_by_the_next_one() {
    let l = Lab::new("data/dim", "");
    l.backfill("a", 1, 1);
    fs::create_dir(l.at("safe")).unwrap();
    let part = l.at("safe/.a.zip.part");
    fs::write(&part, "half").unwrap();
    fs::write(l.at("safe/.other.zip.part"), "of somebody else").unwrap();
    fs::write(l.at("a/.clearpipe/housekeeping.json"), serde_json::json!({ "writing": part }).to_string()).unwrap();
    let inside = slashes(&l.at("a/data"));
    assert!(l.try_it("a", &["backup", &inside]).unwrap_err().contains("inside the project"));
    l.run("a", &["backup", &slashes(&l.at("safe/two.zip"))]);
    assert_eq!(files(&l.at("safe")).into_keys().collect::<Vec<_>>(), [".other.zip.part", "two.zip"]);
    assert!(l.try_it("a", &["backup", &slashes(&l.at("safe/two.zip"))]).unwrap_err().contains("is there already"));

    // A network disk went away meanwhile: the part could not be deleted and is not on record any more.
    let status: serde_json::Value = serde_json::from_slice(&fs::read(l.at("a/.clearpipe/housekeeping.json")).unwrap()).unwrap();
    fs::write(l.at(&format!("safe/.old.zip.{}.part", status["id"].as_str().unwrap())), "half").unwrap();
    l.run("a", &["backup", &slashes(&l.at("safe/three.zip"))]);
    assert_eq!(files(&l.at("safe")).into_keys().collect::<Vec<_>>(), [".other.zip.part", "three.zip", "two.zip"]);
}

#[test]
fn the_folder_of_a_disk_that_is_away_is_not_its_disk() {
    let l = Lab::new("data/dim", "[housekeeping]\nenabled = true\nbackup_dir = \"LAB/disk/safe\"\n");
    l.backfill("a", 1, 1);
    fs::create_dir(l.at("disk")).unwrap();
    // Here all is on one disk, so the last backup only says that it was on another.
    let own = format!("{}/disk/safe", slashes(l.t.path()));
    fs::write(l.at("a/.clearpipe/housekeeping.json"), serde_json::json!({ "own_disk": own }).to_string()).unwrap();
    assert!(l.try_it("a", &["backup"]).unwrap_err().contains("is its disk connected?"));
    assert_eq!(fs::read_dir(l.at("disk")).unwrap().count(), 0);
    // A place that a person names is no such folder.
    l.run("a", &["backup", &slashes(&l.at("disk/one.zip"))]);
}

#[test]
fn accounts_come_along_and_services_are_off_on_another_machine() {
    let l = Lab::new("data/dim", "");
    l.backfill("a", 1, 1);
    fs::create_dir_all(l.at("home")).unwrap();
    let password = "correct horse battery";
    let mut old = accounts::Accounts::open(&accounts::file_in(&l.at("home"))).unwrap();
    old.add_first("ann", password).unwrap();
    let key = old.sign_in("ann", password).unwrap().unwrap();
    let db = service::store::open(&l.at("a")).unwrap();
    service::store::enable(&db, "files", true).unwrap();
    for state in ["done", "running", "queued"] {
        db.execute("INSERT INTO loads (service, grp, label, params, files, kind, state, created_at) VALUES ('files', 'g', ?1, '{}', '[]', 'arrive', ?1, 1)", [state]).unwrap();
    }
    let file = slashes(&l.at("one.zip"));
    let said = l.run("a", &["backup", &file]);
    assert!(said.contains("the accounts"), "{said}");
    fs::write(l.at("home/passwords.json"), "{}").unwrap();

    let restore = |home: &str, to: &str| {
        let o = l.command("", &["restore", &file, "--to", &slashes(&l.at(to))]).env("CLEARPIPE_HOME", l.at(home)).output().unwrap();
        assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
        String::from_utf8(o.stdout).unwrap()
    };
    let said = restore("new_home", "b");
    assert!(said.contains("the accounts are restored") && said.contains("clearpipe service on files"), "{said}");
    let mut new = accounts::Accounts::find(&accounts::file_in(&l.at("new_home"))).unwrap().unwrap();
    assert!(new.who(&key).unwrap().is_none(), "nobody is signed in");
    assert!(new.sign_in("ann", password).unwrap().is_ok());
    let db = service::store::open(&l.at("b")).unwrap();
    assert!(service::store::enabled(&db).unwrap().is_empty());
    let states: Vec<String> = db.prepare("SELECT state || ' ' || class FROM loads ORDER BY id").unwrap().query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
    assert_eq!(states, ["done ", "failed unsure", "failed unsure"]);
    // A machine with accounts keeps its own.
    new.add("ben", password, &[accounts::Role::Viewer]).unwrap();
    assert!(restore("new_home", "c").contains("this machine has accounts already"));
    assert_eq!(new.list().unwrap().len(), 2);
}

#[test]
fn what_cannot_be_read_is_neither_left_out_nor_agreed_to() {
    let l = Lab::new("data/dim", "[housekeeping]\nenabled = true\nscd2_inputs = \"3d\"\n");
    l.backfill("a", 1, 5);
    let status = || fs::read_to_string(l.at("a/.clearpipe/housekeeping.json")).unwrap();
    let inputs = || files(&l.at("a/data/dim/_inputs")).keys().filter(|n| n.ends_with(".parquet")).count();
    // The dimension is damaged: nothing old is found, and that is no agreement.
    let active = l.at("a/data/dim/active.parquet");
    let good = fs::read(&active).unwrap();
    fs::write(&active, "damaged").unwrap();
    l.run("a", &["housekeep"]);
    assert!(status().contains("\"cleans_since\": null") && status().contains("cannot read"), "{}", status());
    fs::write(&active, good).unwrap();
    l.run("a", &["housekeep"]);
    assert_eq!(inputs(), 5);
    assert!(status().contains("\"told_waiting\": true") && status().contains("\"problem\": null"), "{}", status());
}
