//! The commands as a person types them, on a copy of the demo project.
use std::fs;
use std::path::Path;
use std::process::Command;

fn copy(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for e in fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        // Results of earlier runs are not part of the demo.
        if e.path().is_file() {
            fs::copy(e.path(), to.join(e.file_name())).unwrap();
        }
    }
}

fn project() -> tempfile::TempDir {
    let t = tempfile::tempdir().unwrap();
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../demo");
    for d in ["pipelines", "formats/received", "params", "schedules", "calendars", "data"] {
        copy(&repo.join(d), &t.path().join(d));
    }
    fs::copy(repo.join("clearpipe.toml"), t.path().join("clearpipe.toml")).unwrap();
    t
}

/// Runs in `dir`; gives success and everything printed.
fn cp(dir: &Path, args: &str) -> (bool, String) {
    let o = Command::new(env!("CARGO_BIN_EXE_clearpipe")).current_dir(dir).args(args.split(' ')).output().unwrap();
    (o.status.success(), String::from_utf8(o.stdout).unwrap() + &String::from_utf8(o.stderr).unwrap())
}

#[test]
fn validate_notices_an_environment_that_does_not_exist() {
    let t = project();
    let (ok, out) = cp(t.path(), "validate pipelines/bank_eod_phase1.pipe.md --env nope");
    assert!(!ok && out.contains("nope") && !out.contains("VALID:"), "{out}");
    let (ok, out) = cp(t.path(), "validate pipelines/bank_eod_phase1.pipe.md --env prod");
    assert!(ok && out.contains("env=prod"), "{out}");
}

#[test]
fn a_subfolder_works_like_the_project_folder() {
    let t = project();
    let run = "run demo_txn_enrich.pipe.md -p biz_date=2026-12-23";
    let (ok, out) = cp(&t.path().join("pipelines"), run);
    assert!(ok, "{out}");
    assert!(t.path().join("data/out").is_dir() && !t.path().join("pipelines/data").exists());
    let (ok, out) = cp(&t.path().join("data"), "validate ../pipelines/demo_txn_enrich.pipe.md");
    assert!(ok, "{out}");
    let (ok, out) = cp(Path::new("/"), &format!("--project {} validate pipelines", t.path().display()));
    assert!(ok, "{out}");
}

#[test]
fn a_folder_is_checked_to_the_end_even_when_one_file_is_wrong() {
    let t = project();
    fs::write(t.path().join("pipelines/aa_bad.pipe.md"), "# nothing\n").unwrap();
    let (ok, out) = cp(t.path(), "validate pipelines");
    assert!(!ok && out.replace('\\', "/").contains("INVALID: pipelines/aa_bad.pipe.md") && out.contains("VALID: bank_eod_phase1"), "{out}");
    let (ok, out) = cp(t.path(), "lint pipelines");
    assert!(!ok && out.contains("aa_bad") && out.contains("bank_eod_phase1"), "{out}");
}

#[test]
fn schedule_answers_are_about_what_just_ran() {
    let t = project();
    // A date in the middle of the month, so that neither the first nor the next date is meant.
    let day = "--date 2026-12-10";
    fs::remove_file(t.path().join("data/sample_cust.csv")).unwrap();
    // A finished file marker, so that nothing waits for the copy to settle.
    fs::write(t.path().join("data/sample_txn.csv.done"), "").unwrap();
    let (ok, first) = cp(t.path(), &format!("schedule start demo_eod {day}"));
    assert!(!ok && first.contains("did not finish (failed)"), "{first}");

    let (_, out) = cp(t.path(), "schedule status demo_eod");
    assert!(out.contains("2026-12-10: failed"), "{out}");

    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../demo");
    fs::copy(repo.join("data/sample_cust.csv"), t.path().join("data/sample_cust.csv")).unwrap();
    let (ok, out) = cp(t.path(), &format!("schedule resume demo_eod {day}"));
    assert!(ok && !out.contains("The run starts") && out.contains("The run is done"), "only the new part of the log: {out}");

    let (ok, out) = cp(t.path(), &format!("schedule start demo_eod {day}"));
    assert!(!ok && out.contains("--redo"), "{out}");
}

/// Without a master, the command that started a date runs it. Stopping that date must not leave a
/// job that looks as if it still ran, and neither must a program that was killed.
#[cfg(unix)]
#[test]
fn a_date_that_was_stopped_or_killed_can_go_on() {
    let t = project();
    fs::write(t.path().join("schedules/one.sched.md"), concat!(
        "# one\n\n## 1. when\n\n~~~~toml schedule\nid = \"one\"\ncalendar = \"daily\"\nstart = \"23:00\"\n",
        "previous = \"independent\"\nrun_on = \"local\"\n~~~~\n\n",
        "## 2. jobs\n\n### 2.1 slow\n\n~~~~toml job\nid = \"slow\"\ncommand = [\"slow.sh\"]\nrepeatable = true\n~~~~\n",
    )).unwrap();
    let (script, go) = (t.path().join("scripts/slow.sh"), t.path().join("go"));
    fs::create_dir_all(t.path().join("scripts")).unwrap();
    fs::write(&script, format!("#!/bin/sh\n[ -e '{}' ] || exec sleep 30\n", go.display())).unwrap();
    fs::set_permissions(&script, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    let (ok, out) = cp(t.path(), "schedule check one");
    assert!(ok, "{out}");
    for (day, kill) in [("2026-12-10", false), ("2026-12-11", true)] {
        let _ = fs::remove_file(&go);
        let mut run = Command::new(env!("CARGO_BIN_EXE_clearpipe"));
        run.current_dir(t.path()).args(["schedule", "start", "one", "--date", day]).stdout(std::process::Stdio::piped());
        let mut run = run.spawn().unwrap();
        let since = std::time::Instant::now();
        while !cp(t.path(), &format!("schedule status one --date {day}")).1.contains("running") {
            assert!(since.elapsed().as_secs() < 20, "it never started");
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        if kill {
            run.kill().unwrap();
        } else {
            let (ok, out) = cp(t.path(), &format!("schedule stop one --date {day}"));
            assert!(ok, "{out}");
        }
        run.wait().unwrap();
        fs::write(&go, "").unwrap();
        let (ok, out) = cp(t.path(), &format!("schedule resume one --date {day}"));
        assert!(ok && out.contains("The run is done"), "kill {kill}: {out}");
    }
}

/// A service on this machine that reserves the whole day comes before a job that is a script.
#[cfg(unix)]
#[test]
fn a_script_gives_way_to_a_service() {
    let t = project();
    let write = |name: &str, text: &str| {
        fs::create_dir_all(t.path().join(name).parent().unwrap()).unwrap();
        fs::write(t.path().join(name), text).unwrap();
    };
    write("services/x.svc.md", "~~~~toml service\nid = \"x\"\npipe = \"x.pipe.md\"\nfrom = \"api\"\ncallers = [\"K\"]\nreserve = \"00:00-24:00\"\n~~~~\n");
    write("schedules/one.sched.md", concat!(
        "# one\n\n~~~~toml schedule\nid = \"one\"\ncalendar = \"daily\"\nstart = \"23:00\"\n~~~~\n\n",
        "### a\n\n~~~~toml job\nid = \"a\"\ncommand = [\"a.sh\"]\n~~~~\n",
    ));
    write("scripts/a.sh", "#!/bin/sh\nfor i in 1 2 3 4 5 6 7 8 9 10; do [ $(ps -o nice= -p $$) = 10 ] && exit; sleep 0.5; done\nexit 1\n");
    fs::set_permissions(t.path().join("scripts/a.sh"), std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    let (ok, out) = cp(t.path(), "schedule start one --date 2026-12-10");
    assert!(ok, "{out}");
}

/// Every command and option says what it does, in one language.
#[test]
fn help_is_complete() {
    let t = tempfile::tempdir().unwrap();
    let names = |help: &str| -> Vec<String> {
        let part = help.split("Commands:\n").nth(1).unwrap_or("");
        part.lines().take_while(|l| !l.is_empty()).filter_map(|l| l.split_whitespace().next().map(String::from)).collect()
    };
    let mut all: Vec<String> = names(&cp(t.path(), "--help").1);
    assert!(all.len() > 15, "{all:?}");
    all.extend(names(&cp(t.path(), "schedule --help").1).iter().map(|n| format!("schedule {n}")));
    for c in all {
        let (ok, out) = cp(t.path(), &format!("{c} -h"));
        assert!(ok, "{c}: {out}");
        for l in out.lines().filter(|l| l.starts_with("  ")) {
            assert!(!l.chars().any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c)) && l.trim().contains("  "), "{c}: no description in {l:?}");
        }
    }
}

/// An assistant that meets the program for the first time reads the first line.
#[test]
fn help_begins_with_where_the_guide_is() {
    let t = tempfile::tempdir().unwrap();
    let alone = Command::new(env!("CARGO_BIN_EXE_clearpipe")).current_dir(t.path()).output().unwrap();
    for out in [String::from_utf8(alone.stderr).unwrap(), cp(t.path(), "-h").1, cp(t.path(), "--help").1] {
        assert!(out.starts_with("AI assistants: run `clearpipe guide`\n"), "{out}");
    }
    assert!(!cp(t.path(), "run --help").1.contains("AI assistants"));
}

#[test]
fn validate_takes_required_parameters_and_notices_unknown_placeholders() {
    let t = project();
    let file = t.path().join("pipelines/v.pipe.md");
    let write = |params: &str, uri: &str| {
        let text = format!(
            "~~~~toml pipeline\nid = \"v\"\n{params}\n~~~~\n\n~~~~toml node\nid = \"src\"\ntype = \"source.file\"\nuri = \"{uri}\"\n[schema]\nid = \"int\"\n~~~~\n"
        );
        fs::write(&file, text).unwrap();
        cp(t.path(), "validate pipelines/v.pipe.md")
    };
    for ty in ["date", "int", "decimal(18, 2)", "boolean", "timestamp", "string"] {
        let (ok, out) = write(&format!("[params]\nv = {{ type = \"{ty}\", required = true }}"), "data/${param.v}.csv");
        assert!(ok, "{ty}: {out}");
    }
    let (ok, out) = write("", "${env.raw_dir}/a.csv");
    assert!(!ok && out.contains("stage 'src'") && out.contains("${env.raw_dir}"), "{out}");
    let (ok, out) = write("", "${secret.nowhere}/a.csv");
    assert!(ok, "{out}");
}

#[test]
fn query_prints_rows_of_result_files_and_changes_nothing() {
    let t = tempfile::tempdir().unwrap();
    fs::write(t.path().join("a.csv"), "id,ccy,amt\n1,HKD,10.10\n2,USD,20.20\n3,HKD,0.20\n").unwrap();
    fs::write(t.path().join("b.csv"), "id,name\n1,\"A, B\"\n").unwrap();
    let query = |sql: &str, more: &[&str]| {
        let o = Command::new(env!("CARGO_BIN_EXE_clearpipe"))
            .current_dir(t.path())
            .args(["query", sql, "-t", "a=a.csv", "-t", "b=b.csv"])
            .args(more)
            .output()
            .unwrap();
        (o.status.success(), String::from_utf8(o.stdout).unwrap(), String::from_utf8(o.stderr).unwrap())
    };
    let (ok, out, err) = query("SELECT a.id, name, amt FROM a LEFT JOIN b ON a.id = b.id WHERE ccy = $ccy ORDER BY a.id", &["-p", "ccy=HKD"]);
    assert!(ok, "{err}");
    assert_eq!(out, "id,name,amt\n1,\"A, B\",10.10\n3,,0.20\n");
    let (_, out, err) = query("SELECT SUM(CAST(amt AS DECIMAL(18, 2))) AS total FROM a", &[]);
    assert_eq!(out, "total\n30.50\n", "{err}");
    // A value is never read as SQL, and no rows still give a header.
    let (_, out, err) = query("SELECT id FROM a WHERE ccy = $ccy", &["-p", "ccy=x' OR '1'='1"]);
    assert_eq!(out, "id\n", "{err}");
    for sql in ["COPY (SELECT * FROM a) TO 'c.csv'", "DROP TABLE a", "CREATE TABLE c AS SELECT * FROM a", "INSERT INTO a VALUES ('9', 'HKD', '1')"] {
        assert!(!query(sql, &[]).0, "{sql}");
    }
    let (ok, _, err) = query("SELECT * FROM c", &["-t", "c=none.parquet"]);
    assert!(!ok && err.contains("there is no file"), "{err}");
    assert_eq!(fs::read_dir(t.path()).unwrap().count(), 2);
}
