//! The home folder: made on the first start, never changed when something is there already.
use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

mod common;
use common::free_port;

fn command(cwd: &Path, args: &[&str]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_clearpipe"));
    // Never the real home folder of whoever runs the tests.
    c.args(args).current_dir(cwd).env("HOME", cwd).env("CLEARPIPE_HOME", cwd.join("never"));
    c
}

fn text(o: &Output) -> String {
    format!("{}{}", String::from_utf8_lossy(&o.stdout), String::from_utf8_lossy(&o.stderr))
}

fn good(cwd: &Path, args: &[&str]) -> String {
    let o = command(cwd, args).output().unwrap();
    assert!(o.status.success(), "{args:?}: {}", text(&o));
    text(&o)
}

fn bad(cwd: &Path, args: &[&str]) -> String {
    let o = command(cwd, args).output().unwrap();
    assert!(!o.status.success(), "{args:?} worked: {}", text(&o));
    text(&o)
}

struct Started(Child);
impl Drop for Started {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn get(port: u16, path: &str) -> Option<String> {
    let mut s = TcpStream::connect(("127.0.0.1", port)).ok()?;
    write!(s, "GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n").ok()?;
    let mut out = String::new();
    s.read_to_string(&mut out).ok()?;
    Some(out)
}

/// Start `clearpipe ui` and wait until its page can be opened.
fn ui(cwd: &Path, args: &[&str], port: u16) -> Started {
    let child = Started(command(cwd, args).stdout(Stdio::null()).stderr(Stdio::null()).spawn().unwrap());
    let until = Instant::now() + Duration::from_secs(20);
    while !get(port, "/api/pipelines").is_some_and(|r| r.starts_with("HTTP/1.1 200")) {
        assert!(Instant::now() < until, "{args:?} does not answer");
        std::thread::sleep(Duration::from_millis(50));
    }
    child
}

const FLOW: &str = "~~~~toml pipeline\nid = \"p\"\nversion = \"1.0.0\"\n~~~~\n\n~~~~toml node\nid = \"src\"\ntype = \"source.file\"\nuri = \"data/in/a.csv\"\n\n[schema]\nn = \"int\"\n~~~~\n\n~~~~toml node\nid = \"out\"\ntype = \"sink.file\"\ninput = \"src\"\nuri = \"data/out/b.csv\"\n~~~~\n";

#[test]
fn the_first_start_makes_the_home_folder_and_the_next_ones_keep_it() {
    let dir = tempfile::tempdir().unwrap();
    let cwd = dir.path();
    let home = cwd.join("home");
    let port = free_port();
    let first = ui(cwd, &["ui", "--home", "home", "--port", &port.to_string()], port);
    // The pages can be opened a moment before the program says so.
    let said = || fs::read_dir(home.join("logs")).unwrap().flatten().any(|f| fs::read_to_string(f.path()).unwrap().contains("master running at"));
    let until = Instant::now() + Duration::from_secs(20);
    while !said() {
        assert!(Instant::now() < until, "the log does not say where it runs");
        std::thread::sleep(Duration::from_millis(50));
    }
    drop(first);
    for f in ["config.toml", "projects/default/clearpipe.toml", "projects/default/.gitignore", "projects/default/AGENTS.md", "projects/default/CLAUDE.md", "projects/default/calendars/hkg.toml"] {
        assert!(home.join(f).is_file(), "{f}");
    }
    let project = home.join("projects/default");
    assert!(project.join("pipelines").is_dir() && !cwd.join("never").exists());
    let logs: Vec<_> = fs::read_dir(home.join("logs")).unwrap().flatten().collect();
    assert_eq!(logs.len(), 1);

    // An assistant finds the program and its guide, also when there is no command `clearpipe`.
    #[cfg(unix)]
    {
        let read = |args: &[&str]| {
            let out = Command::new(project.join(".clearpipe/clearpipe")).args(args).current_dir(&project).output().unwrap();
            assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
            String::from_utf8(out.stdout).unwrap()
        };
        assert_eq!(read(&["guide"]), fs::read_to_string(project.join("AGENTS.md")).unwrap());
        // The whole example of the guide works in a new project, changed as AGENTS.md says.
        let example = read(&["guide", "flow"]).replace("param_sets = [\"ps_dwh_storage\"]\n\n[params]\nbiz_date   = { type = \"date\"", "\n[params]\nbiz_date   = { type = \"date\"");
        fs::write(project.join("pipelines/guide.pipe.md"), example.replace("${env.raw_dir}", "data/in").replace("${env.out_dir}", "data/out")).unwrap();
        for f in ["sample_txn.csv", "sample_cust.csv"] {
            fs::copy(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../demo/data").join(f), project.join("data/in").join(f)).unwrap();
        }
        for c in ["validate", "lint", "test", "run"] {
            read(&[c, "pipelines/guide.pipe.md"]);
        }
        fs::remove_file(project.join("pipelines/guide.pipe.md")).unwrap();
        for f in fs::read_dir(project.join("data")).unwrap().flatten().flat_map(|d| fs::read_dir(d.path()).unwrap().flatten()) {
            if f.path().is_dir() {
                fs::remove_dir_all(f.path()).unwrap();
            } else if f.file_name() != "example.csv" {
                fs::remove_file(f.path()).unwrap();
            }
        }
    }

    // The project works, by name and from inside.
    for c in ["validate", "lint", "run"] {
        let said = good(&project, &[c, "pipelines/example.pipe.md"]);
        assert!(!said.contains("[WARN]"), "{said}");
    }
    assert_eq!(fs::read_to_string(project.join("data/out/example_total.csv")).unwrap(), "cust_id,currency,orders,total\nC1,HKD,2,120.50\nC2,USD,1,7.25\n");
    fs::write(project.join("pipelines/p.pipe.md"), FLOW).unwrap();
    fs::write(project.join("data/in/a.csv"), "n\n1\n2\n").unwrap();
    good(cwd, &["--home", "home", "--project", "default", "run", "pipelines/p.pipe.md"]);
    assert!(project.join("data/out/b.csv").is_file());
    assert!(good(&project, &["dictionary"]).contains("2 tables and files"));

    // A changed setting is used, and nothing is written over.
    let config = fs::read_to_string(home.join("config.toml")).unwrap();
    let port = free_port();
    let changed = config.replace("port = 7421", &format!("port = {port}")) + "# mine\n";
    fs::write(home.join("config.toml"), &changed).unwrap();
    fs::write(project.join("clearpipe.toml"), "# my own\n").unwrap();
    drop(ui(cwd, &["ui", "--home", "home"], port));
    assert_eq!(fs::read_to_string(home.join("config.toml")).unwrap(), changed);
    assert_eq!(fs::read_to_string(project.join("clearpipe.toml")).unwrap(), "# my own\n");
}

#[test]
fn projects_are_added_and_chosen_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let cwd = dir.path();
    assert!(good(cwd, &["project", "new", "risk", "--home", "h"]).contains("made project 'risk'"));
    // A folder that is there already is only written down.
    fs::create_dir_all(cwd.join("old/pipelines")).unwrap();
    fs::write(cwd.join("old/pipelines/p.pipe.md"), FLOW).unwrap();
    assert!(good(cwd, &["project", "new", "finance", "--path", "old", "--home", "h"]).contains("added the existing folder"));
    assert_eq!(fs::read_dir(cwd.join("old")).unwrap().count(), 1);
    let list = good(cwd, &["project", "list", "--home", "h"]);
    for n in ["default", "risk", "finance"] {
        assert!(list.contains(&format!("  {n}  ")), "{list}");
    }
    assert!(good(cwd, &["dictionary", "--home", "h", "--project", "finance"]).contains("1 tables and files"));
    good(cwd, &["dictionary", "--home", "h"]);
    assert!(cwd.join("h/projects/default/data_dictionary.md").is_file(), "the default project");
    let config = fs::read_to_string(cwd.join("h/config.toml")).unwrap();
    assert!(config.contains("risk = \"projects/risk\""), "{config}");

    assert!(bad(cwd, &["project", "new", "risk", "--home", "h"]).contains("already"));
    assert!(bad(cwd, &["project", "new", "../x", "--home", "h"]).contains("cannot be the name"));
    assert!(bad(cwd, &["dictionary", "--home", "h", "--project", "nope"]).contains("default, risk, finance"));
    // The folder that is not there is the one that is named, not the project.
    for project in ["finance", "projects/finance"] {
        let e = bad(cwd, &["dictionary", "--home", "gone", "--project", project]);
        assert!(e.contains("there is no home folder") && e.contains("gone'") && !e.contains("project folder"), "{e}");
    }
    fs::write(cwd.join("h/config.toml"), config.replace("port", "prot")).unwrap();
    assert!(bad(cwd, &["project", "list", "--home", "h"]).contains("unknown setting 'prot'"));
}

#[test]
fn a_folder_with_other_things_is_left_alone_and_a_project_is_used_where_it_is() {
    let dir = tempfile::tempdir().unwrap();
    let cwd = dir.path();
    fs::create_dir_all(cwd.join("full")).unwrap();
    fs::write(cwd.join("full/letter.txt"), "x").unwrap();
    assert!(bad(cwd, &["ui", "--home", "full"]).contains("nothing was changed"));
    assert_eq!(fs::read_dir(cwd.join("full")).unwrap().count(), 1);
    assert!(bad(cwd, &["schedule", "list"]).contains("no home folder"), "only `ui` makes one");

    // As before: in a project, or with its folder, no home folder is looked at.
    for d in ["one/pipelines", "one/sub"] {
        fs::create_dir_all(cwd.join(d)).unwrap();
    }
    fs::write(cwd.join("one/clearpipe.toml"), "").unwrap();
    fs::write(cwd.join("one/pipelines/p.pipe.md"), FLOW).unwrap();
    assert!(good(&cwd.join("one/sub"), &["dictionary"]).contains("1 tables and files"));
    assert!(good(cwd, &["dictionary", "--project", "one"]).contains("1 tables and files"));
    assert!(cwd.join("one/data_dictionary.md").is_file() && !cwd.join("never").exists());
}

#[test]
fn the_machine_names_the_environment_and_the_project_has_its_settings() {
    let d = tempfile::tempdir().unwrap();
    let home = d.path().join("home");
    fs::create_dir_all(home.join("logs")).unwrap();
    let project = d.path().join("project");
    for f in ["pipelines", "schedules", "calendars", "params", "data"] {
        fs::create_dir_all(project.join(f)).unwrap();
    }
    let demo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../demo");
    fs::copy(demo.join("calendars/daily.toml"), project.join("calendars/daily.toml")).unwrap();
    fs::write(project.join("data/in.csv"), "a\n1\n").unwrap();
    fs::write(project.join("params/ps.toml"), "[dev]\nout = \"data/dev\"\n[prod]\nout = \"data/prod\"\n").unwrap();
    fs::write(
        project.join("pipelines/p.pipe.md"),
        "# p\n\n~~~~toml pipeline\nid = \"p\"\nversion = \"1.0.0\"\nparam_sets = [\"ps\"]\n~~~~\n\n~~~~toml node\nid = \"src\"\ntype = \"source.file\"\nuri = \"data/in.csv\"\n\n[schema]\na = \"int64!\"\n~~~~\n\n~~~~toml node\nid = \"snk\"\ntype = \"sink.file\"\ninput = \"src\"\nuri = \"${env.out}/out.csv\"\n~~~~\n",
    )
    .unwrap();
    fs::write(project.join("schedules/s.sched.md"), "# s\n\n~~~~toml schedule\nid = \"s\"\nstart = \"22:00\"\n~~~~\n\n### p\n\n~~~~toml job\nid = \"p\"\npipeline = \"p.pipe.md\"\n~~~~\n").unwrap();
    let write = |env: &str| fs::write(home.join("config.toml"), format!("{env}[projects]\n")).unwrap();
    let run = |args: &[&str]| {
        let o = command(&project, args).env("CLEARPIPE_HOME", &home).output().unwrap();
        (o.status.success(), text(&o))
    };
    let start = ["schedule", "start", "s", "--date", "2026-12-22"];
    // Nobody says it: never production.
    write("");
    let (ok, said) = run(&start);
    assert!(ok && project.join("data/dev/out.csv").exists() && !project.join("data/prod").exists(), "{said}");
    write("env = \"prod\"\n");
    let (ok, said) = run(&["schedule", "start", "s", "--date", "2026-12-21"]);
    assert!(ok && project.join("data/prod/out.csv").exists(), "{said}");
    // An environment that the project does not have.
    write("env = \"uat\"\n");
    let (ok, said) = run(&["schedule", "check"]);
    assert!(!ok && said.contains("uat"), "{said}");
    // A project that still says something else.
    fs::write(project.join("clearpipe.toml"), "[scheduler]\nenv = \"dev\"\n").unwrap();
    let (ok, said) = run(&["schedule", "check"]);
    assert!(!ok && said.contains("Delete that line"), "{said}");
}

/// Accounts are made with the program too, and other machines are let in only with them and encrypted.
#[test]
fn accounts_are_made_on_the_command_line_and_guard_the_pages() {
    const PASSWORD: &str = "a-long-password";
    let dir = tempfile::tempdir().unwrap();
    let cwd = dir.path();
    good(cwd, &["project", "list", "--home", "h"]);
    good(cwd, &["project", "new", "risk", "--home", "h"]);
    let user = |args: &[&str], password: &str| {
        let mut c = command(cwd, &[&["user"], args, &["--home", "h"]].concat());
        let mut c = c.stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
        writeln!(c.stdin.take().unwrap(), "{password}").ok();
        let o = c.wait_with_output().unwrap();
        (o.status.success(), text(&o))
    };
    let (ok, said) = user(&["add", "amy"], PASSWORD);
    assert!(ok && said.contains("has to sign in") && !said.contains(PASSWORD), "{said}");
    assert!(user(&["add", "vera", "--role", "viewer", "--role", "operator"], PASSWORD).0);
    for (args, why) in [
        (&["add", "x", "--role", "viewer"][..], "short"),
        (&["add", "x", "--role", "king"][..], PASSWORD),
        (&["add", "amy", "--role", "viewer"][..], PASSWORD),
        (&["change", "amy", "--active", "off"][..], ""),
        (&["change", "nobody", "--personal", "on"][..], ""),
    ] {
        assert!(!user(args, why).0, "{args:?}");
    }
    assert!(user(&["change", "vera", "--role", "viewer", "--personal", "on"], "").0);
    let list = user(&["list"], "").1;
    assert!(list.contains("vera\tviewer") && !list.contains("operator") && list.contains("personal"), "{list}");
    let config = cwd.join("h/config.toml");
    let was = fs::read_to_string(&config).unwrap();
    assert!(!was.contains(PASSWORD) && !String::from_utf8_lossy(&fs::read(cwd.join("h/accounts.db")).unwrap()).contains(PASSWORD));

    let port = free_port().to_string();
    let open = ["ui", "--home", "h", "--host", "0.0.0.0", "--port", &port];
    assert!(bad(cwd, &open).contains("must be encrypted"));
    for (more, why) in [("cert = \"c.pem\"\n", "belong together"), ("plain_http = \"yes\"\n", "true or false"), ("cert = \"c.pem\"\nkey = \"k.pem\"\n", "c.pem")] {
        fs::write(&config, format!("{more}{was}")).unwrap();
        assert!(bad(cwd, &open).contains(why), "{more}");
    }
    fs::write(&config, was).unwrap();

    let port = free_port();
    let _running = Started(command(cwd, &["ui", "--home", "h", "--port", &port.to_string()]).stdout(Stdio::null()).stderr(Stdio::null()).spawn().unwrap());
    let until = Instant::now() + Duration::from_secs(20);
    while get(port, "/login").is_none() {
        assert!(Instant::now() < until);
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(get(port, "/api/pipelines").unwrap().starts_with("HTTP/1.1 401"));
}

/// What the browser was asked to open; the test puts a script in its place.
#[cfg(unix)]
fn browser(dir: &Path) -> (std::path::PathBuf, impl Fn(usize) -> Vec<String>) {
    let (script, opened) = (dir.join("browser.sh"), dir.join("opened.txt"));
    fs::write(&script, format!("#!/bin/sh\necho \"$1\" >> '{}'\n", opened.display())).unwrap();
    fs::set_permissions(&script, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    (script, move |n| {
        let until = Instant::now() + Duration::from_secs(30);
        loop {
            let all: Vec<String> = fs::read_to_string(&opened).unwrap_or_default().lines().map(String::from).collect();
            if all.len() >= n {
                return all;
            }
            assert!(Instant::now() < until, "the browser was opened {} times, not {n}", all.len());
            std::thread::sleep(Duration::from_millis(50));
        }
    })
}

#[cfg(unix)]
fn port_of(url: &str) -> u16 {
    url.rsplit_once(':').unwrap().1.parse().unwrap()
}

#[cfg(unix)]
fn post(port: u16, path: &str) -> String {
    let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
    write!(s, "POST {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).unwrap();
    out
}

#[cfg(unix)]
#[test]
fn opening_it_again_only_shows_the_pages() {
    let t = tempfile::tempdir().unwrap();
    let (script, opened) = browser(t.path());
    let start = |args: &[&str]| {
        let mut c = command(t.path(), args);
        c.env("BROWSER", &script).stdout(Stdio::null()).stderr(Stdio::null());
        c
    };
    good(t.path(), &["project", "new", "default", "--home", "h"]);
    // Another program has the usual port.
    let other = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = other.local_addr().unwrap().port();
    let config = t.path().join("h/config.toml");
    fs::write(&config, fs::read_to_string(&config).unwrap().replace("port = 7421 ", &format!("port = {port} "))).unwrap();

    let mut first = Started(start(&["ui", "--open", "--home", "h"]).spawn().unwrap());
    let url = opened(1)[0].clone();
    assert!(port_of(&url) > port, "{url}");
    assert!(get(port_of(&url), "/api/pipelines").unwrap().contains("example"));
    assert!(get(port_of(&url), "/api/me").unwrap().contains(r#""quit":true"#));

    let again = start(&["ui", "--open", "--home", "h"]).status().unwrap();
    assert!(again.success());
    assert_eq!(opened(2), [url.clone(), url.clone()]);

    // Another version runs: its pages open, and it is said that they are not of this one.
    let note = t.path().join("h/projects/default/.clearpipe/page.json");
    let version = format!(r#","version":"{}""#, env!("CARGO_PKG_VERSION"));
    let was = fs::read_to_string(&note).unwrap();
    assert!(was.contains(&version), "{was}");
    for (now, name) in [(r#","version":"0.1.9""#, "0.1.9"), ("", "an older version")] {
        fs::write(&note, was.replace(&version, now)).unwrap();
        let o = start(&["ui", "--open", "--home", "h"]).stderr(Stdio::piped()).output().unwrap();
        let said = String::from_utf8(o.stderr).unwrap();
        assert!(!o.status.success() && said.contains(&format!("were opened: {name}. This one is {}", env!("CARGO_PKG_VERSION"))), "{said}");
    }
    assert_eq!(opened(4)[3], url);
    fs::write(&note, was).unwrap();

    assert!(post(port_of(&url), "/api/quit").starts_with("HTTP/1.1 200"));
    assert!(first.0.wait().unwrap().success());
    // What a crash leaves behind does not count as running.
    assert!(!note.exists());
    fs::write(&note, format!(r#"{{"url":"http://127.0.0.1:{port}","at":"127.0.0.1:{port}","id":"00"}}"#)).unwrap();
    drop(other);
    let _second = Started(start(&["ui", "--open", "--home", "h"]).spawn().unwrap());
    assert_eq!(port_of(&opened(5)[4]), port);
}

#[test]
fn a_page_cannot_stop_what_was_started_with_a_command() {
    let t = tempfile::tempdir().unwrap();
    let port = free_port();
    let _s = ui(t.path(), &["ui", "--home", "h", "--port", &port.to_string()], port);
    assert!(get(port, "/api/me").unwrap().contains(r#""quit":false"#));
    #[cfg(unix)]
    assert!(!post(port, "/api/quit").starts_with("HTTP/1.1 200"));
    assert!(get(port, "/api/me").is_some());
}

#[cfg(target_os = "macos")]
#[test]
fn a_double_click_on_the_app_makes_the_project_and_opens_it() {
    let t = tempfile::tempdir().unwrap();
    let (script, opened) = browser(t.path());
    let app = t.path().join("ClearPipe ETL.app/Contents/MacOS");
    fs::create_dir_all(&app).unwrap();
    fs::copy(env!("CARGO_BIN_EXE_clearpipe"), app.join("clearpipe")).unwrap();
    // Finder gives it no terminal and starts it in the root folder.
    let click = || {
        let mut c = Command::new(app.join("clearpipe"));
        c.current_dir("/").env("HOME", t.path()).env_remove("CLEARPIPE_HOME").env("BROWSER", &script);
        c.stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null()).status().unwrap()
    };
    assert!(click().success());
    let url = opened(1)[0].clone();
    assert!(t.path().join("clearpipe/projects/default/pipelines/example.pipe.md").is_file());
    // The one that was clicked has ended, so macOS starts it again the next time.
    assert!(click().success());
    assert_eq!(opened(2)[1], url);
    assert!(post(port_of(&url), "/api/quit").starts_with("HTTP/1.1 200"));
}

#[test]
fn without_arguments_it_still_prints_the_help() {
    let t = tempfile::tempdir().unwrap();
    let said = bad(t.path(), &[]);
    assert!(said.contains("Usage: clearpipe") && !t.path().join("never").exists(), "{said}");
}
