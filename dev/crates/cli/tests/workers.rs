//! Jobs on other machines: here, workers beside the master.
#![cfg(unix)]

use std::fs;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const PIPE: &str = r#"# big

~~~~toml pipeline
id = "NAME"
version = "1.0.0"
param_sets = ["ps"]

[params]
biz_date = { type = "date", default = "${sys.today_biz_date}" }
~~~~

~~~~toml node
id = "src"
type = "source.file"
uri = "IN"

[schema]
id = "string!"
amount = "decimal(18, 2)?"
~~~~

~~~~toml node
id = "snk"
type = "sink.file"
input = "src"
uri = "OUT"
~~~~
"#;

/// Ended when the test is over.
struct Program(Child);

impl Drop for Program {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Bench {
    dir: tempfile::TempDir,
    _master: Program,
}

fn clearpipe(dir: &Path, args: &[&str]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_clearpipe"));
    c.args(args).current_dir(dir);
    c
}

impl Bench {
    /// A master whose jobs have to run on the worker `w`, unless `free`.
    fn new(rows: usize, free: bool) -> Self {
        Self::with(rows, free, "")
    }

    fn with(rows: usize, free: bool, settings: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        for d in ["pipelines", "schedules", "calendars", "params", "data/out", "work"] {
            fs::create_dir_all(dir.path().join(d)).unwrap();
        }
        let write = |name: &str, text: &str| fs::write(dir.path().join(name), text).unwrap();
        let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../demo");
        fs::copy(repo.join("calendars/hkg.toml"), dir.path().join("calendars/hkg.toml")).unwrap();
        write("clearpipe.toml", &format!("[scheduler]\nworkers = \"127.0.0.1:0\"\n{settings}"));
        write("params/ps.toml", "[dev]\nwork_dir = \"work\"\n");
        let pipe = |name: &str, from: &str, to: &str| PIPE.replace("NAME", name).replace("IN", from).replace("OUT", to);
        write("pipelines/one.pipe.md", &pipe("one", "data/big.csv", "${env.work_dir}/a_${param.biz_date}.csv"));
        write("pipelines/two.pipe.md", &pipe("two", "${env.work_dir}/a_${param.biz_date}.csv", "data/out/b_${param.biz_date}.csv"));
        let on = if free { "" } else { "worker = \"w\"\n" };
        write("schedules/s.sched.md", &format!(
            "# S（`s`）\n\n~~~~toml schedule\nid = \"s\"\nstart = \"22:00\"\ncalendar = \"hkg\"\n~~~~\n\n\
             ### one\n\n~~~~toml job\nid = \"one\"\npipeline = \"one.pipe.md\"\n{on}~~~~\n\n\
             ### two\n\n~~~~toml job\nid = \"two\"\npipeline = \"two.pipe.md\"\nafter = [\"one\"]\n~~~~\n"
        ));
        let csv: String = (0..rows).map(|i| format!("{i},{}.25\n", i % 977)).collect();
        write("data/big.csv", &format!("id,amount\n{csv}"));
        let master = clearpipe(dir.path(), &["ui", "--port", "0"]).stdout(Stdio::null()).spawn().unwrap();
        let me = Self { dir, _master: Program(master) };
        me.until("the master listens", || me.dir.path().join(".clearpipe/worker.json").exists());
        me
    }

    fn until(&self, what: &str, ok: impl Fn() -> bool) {
        let end = Instant::now() + Duration::from_secs(40);
        while !ok() {
            assert!(Instant::now() < end, "never happened: {what}\n{}", self.status());
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn worker(&self, name: &str) -> Program {
        Program(clearpipe(self.dir.path(), &["worker", "--name", name]).stdout(Stdio::null()).spawn().unwrap())
    }

    fn start(&self) -> Program {
        let args = ["schedule", "start", "s", "--date", "2026-12-22"];
        Program(clearpipe(self.dir.path(), &args).stdout(Stdio::null()).spawn().unwrap())
    }

    fn status(&self) -> String {
        let o = clearpipe(self.dir.path(), &["schedule", "status", "s", "--date", "2026-12-22"]).output().unwrap();
        String::from_utf8(o.stdout).unwrap()
    }

    fn out(&self) -> std::path::PathBuf {
        self.dir.path().join("data/out/b_20261222.csv")
    }
}

/// The second job reads what the first left on the worker's own disk, so it goes there too.
#[test]
fn a_named_worker_does_the_job_and_what_belongs_to_it() {
    let b = Bench::new(1000, false);
    let _start = b.start();
    b.until("it waits for the worker", || b.status().contains("Worker “w” to connect"));
    let _other = b.worker("other");
    let _w = b.worker("w");
    b.until("done", || b.status().contains("The run is done"));
    let log = b.status();
    assert!(log.contains("one: Started, on Worker “w”") && log.contains("two: Started, on Worker “w”"), "{log}");
    assert_eq!(fs::read_to_string(b.out()).unwrap().lines().count(), 1001);
}

/// A master that only schedules leaves every pipeline to the workers, and knows what they took.
/// Outside Kubernetes nothing opens a worker, so that part of the settings does not matter.
#[test]
fn a_master_can_leave_all_pipelines_to_the_workers() {
    let b = Bench::with(1000, true, "master_runs_pipelines = false\n[kubernetes]\nworker = \"x\"\n");
    let _start = b.start();
    b.until("the run starts", || b.status().contains("The run starts"));
    std::thread::sleep(Duration::from_secs(2));
    assert!(!b.status().contains("Started, on") && !b.status().contains("one: Started"), "{}", b.status());
    let _w = b.worker("w");
    b.until("done", || b.status().contains("The run is done"));
    let log = b.status();
    assert!(log.contains("one: Started, on Worker “w”") && log.contains("two: Started, on Worker “w”"), "{log}");
    let page = fs::read_to_string(b.dir.path().join(".clearpipe/page.json")).unwrap();
    let address = page.split('"').find(|t| t.starts_with("http://")).expect("the address of the page");
    let run = ureq::get(format!("{}/api/schedule?id=s&date=2026-12-22", address.trim_end_matches('/'))).call().unwrap().body_mut().read_to_string().unwrap();
    assert!(run.contains("\"peak_mb\":") && !run.contains("\"peak_mb\":0"), "{run}");
}

/// How far the threads of the job in this project have stepped back.
#[cfg(target_os = "linux")]
fn steps_back(root: &Path) -> Vec<i32> {
    let root = root.canonicalize().unwrap();
    let is_job = |p: &Path| {
        fs::read_link(p.join("cwd")).is_ok_and(|d| d == root) && fs::read_to_string(p.join("cmdline")).is_ok_and(|c| c.contains("run-job"))
    };
    let mut all: Vec<i32> = fs::read_dir("/proc").unwrap().flatten().map(|e| e.path()).filter(|p| is_job(p))
        .flat_map(|p| fs::read_dir(p.join("task")).unwrap().flatten())
        .filter_map(|t| fs::read_to_string(t.path().join("stat")).ok())
        .map(|s| s.rsplit_once(')').unwrap().1.split_whitespace().nth(16).unwrap().parse().unwrap())
        .collect();
    all.sort();
    all.dedup();
    all
}

#[test]
fn a_job_on_a_worker_can_be_stopped() {
    // Enough to be still computing when the word arrives: publishing is not interrupted.
    let b = Bench::new(15_000_000, false);
    fs::create_dir(b.dir.path().join("services")).unwrap();
    let service = "id = \"x\"\npipe = \"x.pipe.md\"\nfrom = \"api\"\ncallers = [\"K\"]\nworker = [\"w\"]\nreserve = \"00:00-24:00\"";
    fs::write(b.dir.path().join("services/x.svc.md"), format!("~~~~toml service\n{service}\n~~~~\n")).unwrap();
    let _w = b.worker("w");
    let _start = b.start();
    b.until("it runs", || b.dir.path().join("work/_runs").exists());
    #[cfg(target_os = "linux")]
    assert_eq!(steps_back(b.dir.path()), [10], "a service on this machine comes first");
    assert!(clearpipe(b.dir.path(), &["schedule", "stop", "s", "--date", "2026-12-22"]).output().unwrap().status.success());
    b.until("stopped", || b.status().contains("Stopped by hand"));
    assert!(!b.dir.path().join("work/a_20261222.csv").exists());
}

/// Two programs with one name would hide each other.
#[test]
fn a_second_worker_with_the_same_name_is_refused() {
    let b = Bench::new(10, true);
    let _w = b.worker("w");
    std::thread::sleep(Duration::from_secs(1));
    let o = clearpipe(b.dir.path(), &["worker", "--name", "w"]).output().unwrap();
    let err = String::from_utf8(o.stderr).unwrap();
    assert!(!o.status.success() && err.contains("--name"), "{err}");
}

/// The first file is on the disk of the machine that is gone, so both jobs are done again.
#[test]
#[ignore = "takes three minutes: a silent worker is waited for"]
fn when_a_worker_is_gone_another_machine_starts_from_its_first_file() {
    let b = Bench::new(3_000_000, true);
    let dir = b.dir.path();
    // The master is busy with something else, so the worker gets the pipelines.
    fs::write(dir.join("clearpipe.toml"), "[scheduler]\nworkers = \"127.0.0.1:0\"\n").unwrap();
    fs::create_dir_all(dir.join("scripts")).unwrap();
    fs::write(dir.join("scripts/hold.sh"), "#!/bin/sh\nexec sleep 600\n").unwrap();
    fs::set_permissions(dir.join("scripts/hold.sh"), std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    let jobs: String = (0..4).map(|i| format!("### h{i}\n\n~~~~toml job\nid = \"h{i}\"\ncommand = [\"hold.sh\"]\n~~~~\n\n")).collect();
    let head = "# H（`h`）\n\n~~~~toml schedule\nid = \"h\"\nstart = \"22:00\"\ncalendar = \"hkg\"\n~~~~\n\n";
    fs::write(dir.join("schedules/h.sched.md"), format!("{head}{jobs}")).unwrap();
    let _hold = Program(clearpipe(dir, &["schedule", "start", "h", "--date", "2026-12-22"]).stdout(Stdio::null()).spawn().unwrap());
    std::thread::sleep(Duration::from_secs(2));

    let mut first = b.worker("first");
    let _start = b.start();
    b.until("the second job runs", || b.status().contains("two: Started, on Worker “first”"));
    first.0.kill().unwrap();
    let _second = b.worker("second");
    let end = Instant::now() + Duration::from_secs(300);
    while !b.status().contains("The run is done") {
        assert!(Instant::now() < end, "{}", b.status());
        std::thread::sleep(Duration::from_millis(500));
    }
    let log = b.status();
    println!("{log}");
    assert!(log.contains("one: Attempt 2, on Worker “second”") && log.contains("two: Attempt 2, on Worker “second”"), "{log}");
    assert_eq!(fs::read_to_string(b.out()).unwrap().lines().count(), 3_000_001);
}
