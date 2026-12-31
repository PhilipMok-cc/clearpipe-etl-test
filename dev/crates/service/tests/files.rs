//! Files that arrive, from the folder to the result.

use std::fs;
use std::path::Path;
use std::time::{Duration, SystemTime};

use service::inbox::{self, Load};
use service::live::check;
use service::watch::{load_again, Busy, Timing, Watcher};
use service::{load, store, view};

const PIPE: &str = r#"# 載入

~~~~toml pipeline
id = "load_txn"
version = "1.0.0"
param_sets = ["env"]

[params]
biz_date = { type = "date", required = true }
~~~~

~~~~toml node
id = "src_txn"
type = "source.file"
uri = "${env.dir}/in/txn_${param.biz_date}.csv"

[schema]
id = "string!"
ccy = "string!"
~~~~

~~~~toml node
id = "src_rate"
type = "source.file"
uri = "${env.dir}/in/rate_${param.biz_date}.csv"

[schema]
ccy = "string!"
rate = "decimal(18, 4)!"
~~~~

~~~~toml node
id = "priced"
type = "transform.join"
left = "src_txn"
right = "src_rate"
keys = ["ccy"]
how = "left"
~~~~

~~~~toml node
id = "out"
type = "sink.file"
input = "priced"
uri = "${env.dir}/out/priced_${param.biz_date}.csv"
~~~~
"#;

const SERVICE: &str = "# 收交易\n\n~~~~toml service\nid = \"receive\"\npipe = \"pipelines/load_txn.pipe.md\"\nfrom = \"file\"\ninput = [\"src_txn\", \"src_rate\"]\nnotify = [\"ops\"]\nalert = [\"ops\"]\n~~~~\n";

const FAST: Timing = Timing { look_ms: 0, quiet_ms: 60_000, notice_ms: 0, notice_limit_ms: 0, gone_ms: 60_000 };

fn write(p: &Path, text: &str) {
    fs::create_dir_all(p.parent().unwrap()).unwrap();
    fs::write(p, text).unwrap();
}

/// A complete file: it has not changed for a while. `at` keeps two versions of it apart.
fn arrive(root: &Path, name: &str, text: &str, at: u64) {
    let p = root.join("in").join(name);
    write(&p, text);
    let t = SystemTime::now() - Duration::from_secs(3600 - at);
    fs::File::options().write(true).open(p).unwrap().set_modified(t).unwrap();
}

fn project(pipe: &str, service: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(&root.join("clearpipe.toml"), "");
    write(&root.join("params/env.toml"), &format!("[dev]\ndir = \"{}\"\n", root.display().to_string().replace('\\', "/")));
    write(&root.join("pipelines/load_txn.pipe.md"), pipe);
    write(&root.join("services/receive.svc.md"), service);
    fs::create_dir_all(root.join("in")).unwrap();
    dir
}

fn watcher(root: &Path) -> Watcher {
    let here = Box::new(|root: &Path, id: i64| load::run(root, id).map(|()| None));
    Watcher::new(root, "receive", FAST, here, Busy::default()).unwrap()
}

/// All loads, the oldest first.
fn loads(root: &Path) -> Vec<Load> {
    let mut all = inbox::recent(&store::open(root).unwrap(), "receive", 100).unwrap();
    all.reverse();
    all
}

fn short(all: &[Load]) -> Vec<(String, String, String, Option<i64>)> {
    all.iter().map(|l| (l.label.clone(), l.kind.clone(), l.state.clone(), l.rows)).collect()
}

fn is(label: &str, kind: &str, state: &str, rows: Option<i64>) -> (String, String, String, Option<i64>) {
    (label.into(), kind.into(), state.into(), rows)
}

#[test]
fn files_of_a_day_are_loaded_together_once() {
    let dir = project(PIPE, SERVICE);
    let root = dir.path();
    assert_eq!(check(root, "receive", "dev"), Vec::<String>::new());
    arrive(root, "txn_20261220.csv", "id,ccy\na,HKD\n", 0);
    arrive(root, "rate_20261220.csv", "ccy,rate\nHKD,1\n", 0);
    let mut w = watcher(root);
    w.round().unwrap();
    // What was there before is only remembered.
    assert_eq!(loads(root), []);

    arrive(root, "txn_20261222.csv", "id,ccy\na,HKD\nb,USD\n", 0);
    w.round().unwrap();
    assert_eq!(loads(root), []);
    let db = store::open(root).unwrap();
    assert_eq!(inbox::waiting(&db, "receive").unwrap(), [("2026-12-22".to_string(), "Not here yet: src_rate".to_string())]);

    // Still being sent, until its marker comes.
    write(&root.join("in/rate_20261222.csv"), "ccy,rate\nHKD,1\nUSD,7.8\n");
    w.round().unwrap();
    assert_eq!(loads(root), []);
    assert!(inbox::waiting(&db, "receive").unwrap()[0].1.contains("Waits until the file is complete"));
    write(&root.join("in/rate_20261222.csv.done"), "");
    w.round().unwrap();
    assert_eq!(short(&loads(root)), [is("2026-12-22", "new", "done", Some(2))], "{:?}", loads(root));
    let out = root.join("out/priced_20261222.csv");
    assert!(fs::read_to_string(&out).unwrap().contains("b,USD,7.8000"));
    assert!(inbox::waiting(&db, "receive").unwrap().is_empty());

    // The same contents again, then a correction.
    arrive(root, "txn_20261222.csv", "id,ccy\na,HKD\nb,USD\n", 10);
    w.round().unwrap();
    assert_eq!(loads(root).len(), 1);
    arrive(root, "txn_20261222.csv", "id,ccy\na,HKD\n", 20);
    w.round().unwrap();
    assert_eq!(short(&loads(root))[1..], [is("2026-12-22", "corrected", "done", Some(1))]);

    // Another program takes over and has nothing to do.
    let mut w = watcher(root);
    w.round().unwrap();
    w.round().unwrap();
    assert_eq!(loads(root).len(), 2);
    // A file that has been moved away is no correction.
    fs::remove_file(root.join("in/rate_20261222.csv")).unwrap();
    w.round().unwrap();
    assert_eq!(loads(root).len(), 2);

    assert_eq!(load_again(root, "receive", "2026-12-20").unwrap(), ["2026-12-20"]);
    w.round().unwrap();
    assert_eq!(short(&loads(root))[2..], [is("2026-12-20", "again", "done", Some(1))]);
    assert!(load_again(root, "receive", "2026-12-22").unwrap_err().to_string().contains("missing: src_rate"));
    assert!(load_again(root, "receive", "2026-12-25").unwrap_err().to_string().contains("was not found"));
}

#[test]
fn a_wrong_file_fails_alone_and_is_loaded_when_mended() {
    let dir = project(PIPE, SERVICE);
    let root = dir.path();
    let mut w = watcher(root);
    w.round().unwrap();
    for d in ["20261222", "20261223"] {
        arrive(root, &format!("rate_{d}.csv"), "ccy,rate\nHKD,1\n", 0);
    }
    arrive(root, "txn_20261223.csv", "id,ccy\na,HKD\n", 0);
    arrive(root, "txn_20261222.csv", "id\na\n", 0);
    w.round().unwrap();
    let all = loads(root);
    // The older day comes first.
    assert_eq!(short(&all), [is("2026-12-22", "new", "failed", None), is("2026-12-23", "new", "done", Some(1))], "{all:?}");
    assert!(all[0].reason.contains("ccy"), "{}", all[0].reason);
    w.round().unwrap();
    assert_eq!(loads(root).len(), 2);
    arrive(root, "txn_20261222.csv", "id,ccy\na,HKD\n", 10);
    w.round().unwrap();
    assert_eq!(short(&loads(root))[2..], [is("2026-12-22", "corrected", "done", Some(1))]);

    // A broken definition keeps the old one at work.
    let pipe = root.join("pipelines/load_txn.pipe.md");
    fs::write(&pipe, PIPE.replace("transform.join", "transform.jion")).unwrap();
    w.round().unwrap();
    w.round().unwrap();
    let state = |root: &Path| view::list(root).unwrap().remove(0);
    let status = store::statuses(&store::open(root).unwrap()).unwrap()["receive"].clone();
    assert_eq!(status.state, "ready");
    assert!(status.message.contains("transform.jion"), "{}", status.message);
    arrive(root, "rate_20261224.csv", "ccy,rate\nHKD,1\n", 0);
    arrive(root, "txn_20261224.csv", "id,ccy\na,HKD\n", 0);
    w.round().unwrap();
    // The run reads the file as it is now, and says what is wrong.
    assert_eq!(loads(root).last().unwrap().state, "failed");
    assert_eq!(state(root).id, "receive");
}

#[test]
fn what_can_be_checked_before() {
    let dir = project(PIPE, SERVICE);
    let root = dir.path();
    let wrong = |from: &str, to: &str| {
        let (pipe, service) = (PIPE.replace(from, to), SERVICE.replace(from, to));
        assert!(pipe != PIPE || service != SERVICE, "{from}");
        write(&root.join("pipelines/load_txn.pipe.md"), &pipe);
        write(&root.join("services/receive.svc.md"), &service);
        check(root, "receive", "dev").join("\n")
    };
    assert!(wrong("\"src_rate\"]", "\"rates\"]").contains("“rates” in input is not"));
    assert!(wrong("\"src_rate\"]", "\"priced\"]").contains("is not a source.file"));
    assert!(wrong("rate_${param.biz_date}.csv", "rate.csv").contains("the same parameters"));
    assert!(wrong("${env.dir}/in/txn", "s3://b/txn").contains("src_txn"));
    let e = wrong("alert = [\"ops\"]", "alert = [\"ops\"]\n\n[params]\nregion = \"HK\"");
    assert!(e.contains("“region” in [params] is not"), "{e}");
}

const SHARED: &str = r#"# 共用載入

~~~~toml pipeline
id = "load_txn"
version = "1.0.0"
param_sets = ["env"]

[params]
file = { type = "string" }
format = { type = "string" }
~~~~

~~~~toml node
id = "src"
type = "source.file"
uri = "${param.file}"
format_file = "formats/${param.format}.format.md"
~~~~

~~~~toml node
id = "out"
type = "sink.file"
input = "src"
uri = "${env.dir}/out/${param.format}.csv"
~~~~
"#;

fn format(name: &str, column: &str) -> String {
    format!("# x\n\n~~~~toml format\nname = \"{name}\"\n~~~~\n\n#### Columns\n\n| column | type | from |\n| --- | --- | --- |\n| {column} | int! | |\n| day | date! | file.biz_date |\n")
}

#[test]
fn every_format_finds_its_files() {
    let service = SERVICE.replace("input = [\"src_txn\", \"src_rate\"]", "folder = \"${env.dir}/in\"\nformats = \"formats\"");
    let dir = project(SHARED, &service);
    let root = dir.path();
    write(&root.join("formats/cust.format.md"), &format("cust_{biz_date}.csv", "a"));
    write(&root.join("formats/acct.format.md"), &format("acct_{biz_date}.csv", "b"));
    write(&root.join("formats/card.format.md"), &format("card_{biz_date}.csv", "c"));
    assert_eq!(check(root, "receive", "dev"), Vec::<String>::new());
    let mut w = watcher(root);
    w.round().unwrap();
    arrive(root, "cust_20261222.csv", "a\n1\n2\n", 0);
    arrive(root, "acct_20261222.csv", "b\nx\n", 0);
    arrive(root, "loan_20261222.csv", "d\n1\n", 0);
    w.round().unwrap();
    let all = loads(root);
    assert_eq!(
        short(&all),
        [is("acct_20261222.csv", "new", "failed", None), is("cust_20261222.csv", "new", "done", Some(2))],
        "{all:?}"
    );
    assert_eq!(all[1].params["biz_date"], "2026-12-22");
    assert!(fs::read_to_string(root.join("out/cust.csv")).unwrap().contains("1,2026-12-22"));
    let db = store::open(root).unwrap();
    let strange = inbox::strange(&db, "receive", false).unwrap();
    assert_eq!(strange.len(), 1);
    assert!(strange[0].0.ends_with("loan_20261222.csv") && strange[0].1.contains("no format file fits"));
    assert_eq!(inbox::formats_on(&db, "receive", "2026-12-22").unwrap().len(), 2);

    // The missing format file is added.
    write(&root.join("formats/loan.format.md"), &format("loan_{biz_date}.csv", "d"));
    w.round().unwrap();
    w.round().unwrap();
    w.round().unwrap();
    assert_eq!(short(&loads(root))[2..], [is("loan_20261222.csv", "new", "done", Some(1))]);
    assert!(inbox::strange(&db, "receive", false).unwrap().is_empty());

    // Two formats that take the same name.
    write(&root.join("formats/loan2.format.md"), &format("loan_{biz_date}.csv", "d"));
    assert!(check(root, "receive", "dev").join("\n").contains("fits several format files"));
}

#[test]
fn pieces_of_a_file_are_loaded_together() {
    let service = SERVICE.replace("input = [\"src_txn\", \"src_rate\"]", "folder = \"${env.dir}/in\"\nformats = \"formats\"");
    let dir = project(SHARED, &service);
    let root = dir.path();
    let name = "name = \"cust_{biz_date}_{part}.csv\"";
    let text = format("cust_{biz_date}_{part}.csv", "a");
    assert!(text.contains(name), "{text}");
    write(&root.join("formats/cust.format.md"), &text.replace(name, &format!("{name}\nparts = [\"HK\", \"KLN\"]")));
    assert_eq!(check(root, "receive", "dev"), Vec::<String>::new());
    let mut w = watcher(root);
    w.round().unwrap();
    arrive(root, "cust_20261222_HK.csv", "a\n1\n2\n", 0);
    w.round().unwrap();
    assert_eq!(loads(root), []);
    let db = store::open(root).unwrap();
    let waiting = inbox::waiting(&db, "receive").unwrap();
    assert!(waiting.len() == 1 && waiting[0].0 == "cust_20261222_*.csv" && waiting[0].1.contains("KLN"), "{waiting:?}");

    arrive(root, "cust_20261222_KLN.csv", "a\n3\n", 0);
    w.round().unwrap();
    // One piece is sent again: the whole is loaded again.
    arrive(root, "cust_20261222_HK.csv", "a\n1\n", 5);
    w.round().unwrap();
    let all = loads(root);
    let label = "cust_20261222_*.csv";
    assert_eq!(short(&all), [is(label, "new", "done", Some(3)), is(label, "corrected", "done", Some(2))], "{all:?}");
    assert_eq!(all[0].files.len(), 2);
    assert!(!all[0].params.contains_key("part"));

    // A piece that nobody expects does not become right by waiting.
    arrive(root, "cust_20261223_XX.csv", "a\n1\n", 0);
    w.round().unwrap();
    let strange = inbox::strange(&db, "receive", false).unwrap();
    assert!(strange.len() == 1 && strange[0].1.contains("XX"), "{strange:?}");
}

#[test]
fn a_load_that_was_cut_off_is_done_again() {
    let dir = project(PIPE, SERVICE);
    let root = dir.path();
    let gone = Box::new(|_: &Path, _: i64| Ok(None));
    let timing = Timing { gone_ms: 0, ..FAST };
    let mut w = Watcher::new(root, "receive", timing.clone(), gone, Busy::default()).unwrap();
    w.round().unwrap();
    arrive(root, "rate_20261222.csv", "ccy,rate\nHKD,1\n", 0);
    arrive(root, "txn_20261222.csv", "id,ccy\na,HKD\n", 0);
    w.round().unwrap();
    assert_eq!(loads(root)[0].state, "running");
    std::thread::sleep(Duration::from_millis(5));
    w.round().unwrap();
    let l = &loads(root)[0];
    // A second try, a little later.
    assert_eq!((l.state.as_str(), l.attempt), ("queued", 2), "{l:?}");
    assert!(l.next_at > store::now() && l.reason.contains("stopped unexpectedly"));
}

#[test]
fn what_writes_the_same_file_waits() {
    let service = SERVICE.replace("input = [\"src_txn\", \"src_rate\"]", "folder = \"${env.dir}/in\"\nformats = \"formats\"");
    let dir = project(SHARED, &service);
    let root = dir.path();
    write(&root.join("formats/cust.format.md"), &format("cust_{biz_date}.csv", "a"));
    write(&root.join("formats/acct.format.md"), &format("acct_{biz_date}.csv", "a"));
    let mut w = watcher(root);
    w.round().unwrap();
    for f in ["cust_20261222.csv", "cust_20261223.csv", "acct_20261223.csv"] {
        arrive(root, f, "a\n1\n", 0);
    }
    w.round().unwrap();
    let states = |root: &Path| loads(root).iter().map(|l| l.state.clone()).collect::<Vec<_>>();
    // Two of them are for one file, and the later day must win.
    assert_eq!(states(root), ["done", "done", "queued"]);
    w.round().unwrap();
    assert_eq!(states(root), ["done", "done", "done"]);
    assert!(fs::read_to_string(root.join("out/cust.csv")).unwrap().contains("2026-12-23"));
}
