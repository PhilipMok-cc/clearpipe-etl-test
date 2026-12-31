//! Services on other machines: here, workers beside the master.
#![cfg(unix)]

use std::fs;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use service::{store, view};

const PIPE: &str = r#"~~~~toml pipeline
id = "rules"
version = "1"
outputs = { out = "m" }

[input.txn]
id = "string!"
~~~~

~~~~toml node
id = "m"
type = "transform.sql"
sql = "SELECT id, 'VERSION' AS version FROM txn"

[inputs]
txn = "txn"
~~~~
"#;
const KEY: &str = "0123456789012345678901234567890123456789";

/// Ended when the test is over.
struct Program(Child);

impl Drop for Program {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn clearpipe(dir: &Path, args: &[&str]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_clearpipe"));
    c.args(args).current_dir(dir).env("CALLER_KEY", KEY).stdout(Stdio::null());
    c
}

struct Bench(tempfile::TempDir);

impl Bench {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        for d in ["pipelines", "services"] {
            fs::create_dir(dir.path().join(d)).unwrap();
        }
        let write = |name: &str, text: &str| fs::write(dir.path().join(name), text).unwrap();
        write("clearpipe.toml", "[scheduler]\nworkers = \"127.0.0.1:0\"\n\n[service]\naddress = \"127.0.0.1:0\"\nworkers = \"127.0.0.1:0\"\n");
        write("pipelines/rules.pipe.md", &PIPE.replace("VERSION", "one"));
        write("services/s.svc.md", "# S\n\n~~~~toml service\nid = \"s\"\npipe = \"pipelines/rules.pipe.md\"\nfrom = \"api\"\ncallers = [\"CALLER_KEY\"]\nworker = [\"a\", \"b\"]\n~~~~\n");
        view::switch(dir.path(), "s", true, true).unwrap();
        Self(dir)
    }

    fn run(&self, args: &[&str]) -> Program {
        Program(clearpipe(self.0.path(), args).spawn().unwrap())
    }

    fn row(&self) -> view::Row {
        view::list(self.0.path()).unwrap().remove(0)
    }

    fn until(&self, state: &str) {
        let end = Instant::now() + Duration::from_secs(40);
        while self.row().state != state {
            assert!(Instant::now() < end, "never {state}: {:?}", self.row());
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn call(&self) -> (u16, String) {
        let process = store::process(&store::open(self.0.path()).unwrap()).unwrap().expect("it serves");
        let agent: ureq::Agent = ureq::Agent::config_builder().http_status_as_error(false).proxy(None).build().into();
        let r = agent.post(format!("{}/service/s", process.address)).header("Authorization", format!("Bearer {KEY}"));
        let mut r = r.send("{\"txn\":[{\"id\":\"x\"}]}").unwrap();
        (r.status().as_u16(), r.body_mut().read_to_string().unwrap())
    }

    /// Call all the time while `during` runs; every call has to be answered.
    fn calling(&self, during: impl FnOnce()) -> usize {
        let done = AtomicBool::new(false);
        std::thread::scope(|s| {
            let callers: Vec<_> = (0..4).map(|_| s.spawn(|| {
                let mut n = 0;
                while !done.load(Ordering::Relaxed) {
                    let (status, body) = self.call();
                    assert_eq!(status, 200, "{body}");
                    n += 1;
                }
                n
            })).collect();
            during();
            done.store(true, Ordering::Relaxed);
            callers.into_iter().map(|c| c.join().unwrap()).sum()
        })
    }
}

#[test]
fn calls_go_on_while_machines_come_and_go() {
    let bench = Bench::new();
    let _master = bench.run(&["ui", "--port", "0"]);
    bench.until("lost");
    assert_eq!(bench.call().0, 503);
    let mut a = bench.run(&["worker", "--name", "a", "--reserved"]);
    bench.until("part");
    assert_eq!(bench.call(), (200, "{\"out\":[{\"id\":\"x\",\"version\":\"one\"}]}".to_string()));
    let b = bench.run(&["worker", "--name", "b"]);
    bench.until("ready");
    let n = bench.calling(|| {
        // Its power is cut.
        a.0.kill().unwrap();
        bench.until("part");
        assert_eq!(bench.row().message, "Worker “a” is not connected");
        a = bench.run(&["worker", "--name", "a"]);
        bench.until("ready");
        // It is asked to leave.
        Command::new("kill").arg(b.0.id().to_string()).status().unwrap();
        bench.until("part");
        // New rules, without a pause.
        fs::write(bench.0.path().join("pipelines/rules.pipe.md"), PIPE.replace("VERSION", "two")).unwrap();
        let end = Instant::now() + Duration::from_secs(20);
        while !bench.call().1.contains("two") {
            assert!(Instant::now() < end, "the new rules never came");
        }
    });
    // Every call is on record, although the machines that answered are partly gone.
    std::thread::sleep(Duration::from_secs(3));
    assert!(n > 100, "{n}");
    assert!(bench.row().calls >= n as u64 * 9 / 10, "{} of {n}", bench.row().calls);
    view::switch(bench.0.path(), "s", false, true).unwrap();
    bench.until("off");
    let end = Instant::now() + Duration::from_secs(20);
    while store::process(&store::open(bench.0.path()).unwrap()).unwrap().is_some() {
        assert!(Instant::now() < end, "the entrance ends with its last service");
        std::thread::sleep(Duration::from_millis(50));
    }
}
