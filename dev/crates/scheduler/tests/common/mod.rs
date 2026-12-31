#![allow(dead_code)]
use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use chrono::NaiveDate;
use scheduler::project::{Project, Settings};
use scheduler::runner::{computing_phase, Class, publish_phase, Outcome, Runner, Task, Work};
use scheduler::state::{self, Batch, JobRow};
use scheduler::Scheduler;

pub const PIPE: &str = r#"# p

~~~~toml pipeline
id = "PIPE"
version = "1.0.0"
param_sets = ["ps"]

[params]
biz_date = { type = "date", default = "${sys.today_biz_date}" }
region = { type = "string", default = "XX" }
~~~~

~~~~toml node
id = "src"
type = "source.file"
uri = "${env.dir}/in_${param.biz_date}.csv"

[schema]
id = "string!"
amount = "decimal(18, 2)?"
~~~~

~~~~toml node
id = "snk"
type = "sink.file"
input = "src"
uri = "${env.dir}/out/PIPE_${param.region}_${param.biz_date}.csv"
~~~~
"#;

pub fn d(s: &str) -> NaiveDate {
    s.parse().unwrap()
}

/// Hong Kong wall clock to milliseconds.
pub fn hk(t: &str) -> i64 {
    chrono::DateTime::parse_from_str(&format!("{t}:00 +0800"), "%Y-%m-%d %H:%M:%S %z").unwrap().timestamp_millis()
}

/// A project folder with one calendar table and pipelines `a`, `b` and `c`.
pub fn project() -> tempfile::TempDir {
    let t = tempfile::tempdir().unwrap();
    let root = t.path();
    for dir in ["calendars", "pipelines", "schedules", "params", "data/out"] {
        fs::create_dir_all(root.join(dir)).unwrap();
    }
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../demo");
    for c in ["hkg", "daily"] {
        fs::copy(repo.join(format!("calendars/{c}.toml")), root.join(format!("calendars/{c}.toml"))).unwrap();
    }
    let data = root.join("data");
    fs::write(root.join("params/ps.toml"), format!("[dev]\ndir = \"{}\"\n", data.display().to_string().replace('\\', "/"))).unwrap();
    fs::write(root.join("clearpipe.toml"), "[defaults]\ntimezone = \"Asia/Hong_Kong\"\n").unwrap();
    for p in ["a", "b", "c"] {
        fs::write(root.join(format!("pipelines/{p}.pipe.md")), PIPE.replace("PIPE", p)).unwrap();
    }
    t
}

pub fn schedule(root: &Path, id: &str, head: &str, jobs: &[&str]) {
    let mut s = format!(
        "# {id} (`{id}`)\n\n## 1. Schedule settings\n\n~~~~toml schedule\nid = \"{id}\"\nstart = \"22:00\"\n{head}\n~~~~\n\n"
    );
    for j in jobs {
        let name = j.split('"').nth(1).unwrap();
        s.push_str(&format!("### {name}\n\n~~~~toml job\n{j}\n~~~~\n\n"));
    }
    fs::write(root.join(format!("schedules/{id}.sched.md")), s).unwrap();
}

type Script = Box<dyn Fn(&Seen) -> Outcome + Send + Sync>;

#[derive(Debug, Clone)]
pub struct Seen {
    pub job: String,
    pub attempt: i64,
    pub params: HashMap<String, String>,
    pub prev_biz_date: String,
    pub mem_mb: usize,
    pub request_id: String,
}

/// Records what it was asked to do and answers from a script. Jobs named in `held` wait until let go.
pub struct Fake {
    pub seen: Mutex<Vec<Seen>>,
    script: Script,
    held: Mutex<Vec<String>>,
    computing: AtomicBool,
    go: Condvar,
}

impl Fake {
    pub fn hold(&self, job: &str) {
        self.held.lock().unwrap().push(job.into());
    }
    /// Never report that publishing began.
    pub fn stay_computing(&self) {
        self.computing.store(true, Ordering::SeqCst);
    }
    pub fn let_go(&self, job: &str) {
        self.held.lock().unwrap().retain(|j| j != job);
        self.go.notify_all();
    }
    pub fn order(&self) -> Vec<String> {
        self.seen.lock().unwrap().iter().map(|s| s.job.clone()).collect()
    }
}

impl Runner for Fake {
    fn run(&self, t: Task, phase: &dyn Fn(&str)) -> Outcome {
        let mut s = Seen {
            job: t.job_id.clone(),
            attempt: t.attempt,
            params: HashMap::new(),
            prev_biz_date: String::new(),
            mem_mb: 0,
            request_id: String::new(),
        };
        match &t.work {
            Work::Pipeline { ir, resolved, mem_mb } => {
                phase(computing_phase(ir, resolved));
                if !self.computing.load(Ordering::SeqCst) {
                    phase(publish_phase(ir));
                }
                s.params = resolved.params.iter().map(|(k, v)| (k.clone(), v.value.clone())).collect();
                s.prev_biz_date = resolved.sys["prev_biz_date"].clone();
                s.mem_mb = *mem_mb;
            }
            Work::Apart(_) | Work::Elsewhere { .. } => unreachable!("only with run_apart"),
            Work::Command { .. } => phase("command"),
            Work::Compare { .. } => phase("computing"),
            Work::Call(c) => {
                phase("calling");
                s.request_id = c.request_id.clone();
                s.params.insert("url".into(), c.url.clone());
                s.params.insert("body".into(), c.body.to_string());
            }
            Work::Poll { url, .. } => {
                s.params.insert("poll".into(), url.clone());
            }
        }
        self.seen.lock().unwrap().push(s.clone());
        let mut held = self.held.lock().unwrap();
        while held.contains(&t.job_id) {
            if t.live.stopped() {
                return Outcome::failed(Class::Stopped, "stopped");
            }
            held = self.go.wait_timeout(held, Duration::from_millis(5)).unwrap().0;
        }
        drop(held);
        (self.script)(&s)
    }
}

pub struct Bench {
    pub s: Arc<Scheduler>,
    pub fake: Arc<Fake>,
    pub clock: Arc<AtomicI64>,
}

pub fn settings(root: &Path) -> Settings {
    Settings { file_quiet_ms: 0, ..Settings::load(root).unwrap() }
}

pub fn bench(root: &Path, now: &str, script: impl Fn(&Seen) -> Outcome + Send + Sync + 'static) -> Bench {
    let fake = Arc::new(Fake { seen: Mutex::default(), script: Box::new(script), held: Mutex::default(), computing: AtomicBool::new(false), go: Condvar::new() });
    let clock = Arc::new(AtomicI64::new(hk(now)));
    let mut p = Project::open(root).unwrap();
    p.settings = settings(root);
    let c = Arc::clone(&clock);
    let runner: Arc<dyn Runner> = fake.clone();
    let s = Scheduler::with(p, runner, Box::new(move || c.load(Ordering::SeqCst))).unwrap();
    assert!(s.take_over().unwrap());
    Bench { s, fake, clock }
}

impl Bench {
    pub fn at(&self, t: &str) {
        self.clock.store(hk(t), Ordering::SeqCst);
    }

    pub fn later(&self, secs: i64) {
        self.clock.fetch_add(secs * 1000, Ordering::SeqCst);
    }

    /// Rounds until `ok`, or panic with the state after a time that is long even on a busy machine.
    pub fn until(&self, what: &str, ok: impl Fn(&Bench) -> bool) {
        let end = Instant::now() + Duration::from_secs(60);
        loop {
            self.s.round(true).unwrap();
            if ok(self) {
                return;
            }
            if Instant::now() > end {
                let db = self.s.db();
                let all: Vec<_> = ["queued", "running", "paused", "done", "failed"]
                    .iter()
                    .flat_map(|st| state::batches_with(&db, st).unwrap())
                    .map(|b| (b.schedule_id, b.biz_date, b.status, state::events(&db, b.id).unwrap()))
                    .collect();
                panic!("never happened: {what}\n{all:#?}");
            }
            self.s.wait(Duration::from_millis(10));
        }
    }

    /// Several rounds, enough for anything that was going to happen.
    pub fn idle(&self) {
        for _ in 0..8 {
            self.s.round(true).unwrap();
            self.s.wait(Duration::from_millis(10));
        }
    }

    pub fn get(&self, id: &str, date: &str) -> Option<Batch> {
        state::batches_on(&self.s.db(), id, d(date)).unwrap().pop()
    }

    /// The status of one of several runs of a date.
    pub fn at_status(&self, id: &str, date: &str, key: &str) -> String {
        let all = state::batches_on(&self.s.db(), id, d(date)).unwrap();
        all.into_iter().rev().find(|b| b.slot.key() == key).map_or("none".into(), |b| b.status)
    }

    pub fn status(&self, id: &str, date: &str) -> String {
        self.get(id, date).map_or("none".into(), |b| b.status)
    }

    pub fn job(&self, id: &str, date: &str, job: &str) -> JobRow {
        let b = self.get(id, date).unwrap();
        state::job_by_id(&self.s.db(), b.id, job).unwrap().unwrap()
    }
}
