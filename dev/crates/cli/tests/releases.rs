//! From a project where the design is made to one that only installs packages.

use std::fs;
use std::path::Path;
use std::process::Command;

const PIPE: &str = r#"# Pay

~~~~toml pipeline
id = "pay"
version = "1.0.0"
param_sets = ["place"]

[params]
biz_date = { type = "date", default = "${sys.today_biz_date}" }
~~~~

~~~~toml node
id = "src"
type = "source.file"
uri = "${env.dir}/in.csv"

[schema]
id = "string!"
amount = "decimal(18, 2)?"
~~~~

~~~~toml node
id = "twice"
type = "transform.sql"
sql = "SELECT id, amount * 2 AS amount FROM main"

[inputs]
main = "src"
~~~~

~~~~toml node
id = "snk"
type = "sink.file"
input = "twice"
uri = "data/out/pay.csv"
~~~~

~~~~toml test
id = "doubles"
target = "twice"
match_mode = "exact"
~~~~

#### Input: `doubles.main`

| id | amount decimal(18, 2) |
| :--- | ---: |
| a | 1.00 |

#### Expect: `doubles.out`

| id | amount |
| :--- | ---: |
| a | 2.00 |
"#;

/// The program in `dir`: whether it was content, and all it said.
fn run(dir: &Path, env: &str, args: &[&str]) -> (bool, String) {
    let o = Command::new(env!("CARGO_BIN_EXE_clearpipe")).args(args).current_dir(dir).env("CLEARPIPE_ENV", env.trim_end_matches("_locked")).env_remove("OPS_KEY").env("CLEARPIPE_DEPLOY_ONLY", if env == "prod_locked" { "true" } else { "" }).output().unwrap();
    (o.status.success(), format!("{}{}", String::from_utf8_lossy(&o.stdout), String::from_utf8_lossy(&o.stderr)))
}

fn project(data: &str) -> tempfile::TempDir {
    let t = tempfile::tempdir().unwrap();
    fs::create_dir_all(t.path().join("data/out")).unwrap();
    fs::create_dir_all(t.path().join(data)).unwrap();
    fs::write(t.path().join(data).join("in.csv"), "id,amount\nx,5.00\n").unwrap();
    fs::write(t.path().join("clearpipe.toml"), "").unwrap();
    t
}

#[test]
fn a_design_goes_from_dev_to_prod_and_back() {
    let (dev, prod) = (project("data/dev"), project("data/prod"));
    for d in ["pipelines", "params", "schedules", "calendars"] {
        fs::create_dir_all(dev.path().join(d)).unwrap();
    }
    let write = |f: &str, t: &str| fs::write(dev.path().join(f), t).unwrap();
    write("calendars/daily.toml", include_str!("../../../../demo/calendars/daily.toml"));
    write("params/place.toml", "[dev]\ndir = \"data/dev\"\n[prod]\ndir = \"data/prod\"\n");
    write("schedules/eod.sched.md", "# Eod\n\n~~~~toml schedule\nid = \"eod\"\nstart = \"22:00\"\nalert = [\"ops_key\"]\n~~~~\n\n### load\n\n~~~~toml job\nid = \"load\"\npipeline = \"pay.pipe.md\"\n~~~~\n");
    let ok = |dir: &Path, env: &str, args: &[&str]| {
        let (good, said) = run(dir, env, args);
        assert!(good, "{args:?}\n{said}");
        said
    };
    let no = |dir: &Path, env: &str, args: &[&str], why: &str| {
        let (good, said) = run(dir, env, args);
        assert!(!good && said.contains(why), "{args:?}\n{said}");
    };
    let (d, p) = (dev.path(), prod.path());

    // A test that fails is a reason not to make one.
    write("pipelines/pay.pipe.md", &PIPE.replace("| a | 2.00", "| a | 3.00"));
    no(d, "dev", &["baseline", "make", "v1"], "the test doubles fails");
    assert!(ok(d, "dev", &["baseline", "list"]).contains("no baselines yet"));
    write("pipelines/pay.pipe.md", PIPE);
    let said = ok(d, "dev", &["baseline", "make", "v1", "--note", "first"]);
    assert!(said.contains("1 pipelines, 1 schedules") && said.contains("1 passed") && said.contains("OPS_KEY"), "{said}");
    no(d, "dev", &["baseline", "make", "again"], "nothing has changed since the baseline v1");
    write("pipelines/pay.pipe.md", &PIPE.replace("* 2", "* 3").replace("| a | 2.00", "| a | 3.00"));
    no(d, "dev", &["baseline", "make", "V1"], "v1");
    ok(d, "dev", &["baseline", "make", "v2"]);
    // What came later is in no package.
    write("pipelines/pay.pipe.md", "# broken\n");
    for v in ["v1", "v2"] {
        ok(d, "dev", &["baseline", "package", v, "-o", p.join(format!("{v}.clearpipe")).to_str().unwrap()]);
    }
    no(d, "dev", &["package", "install", p.join("v1.clearpipe").to_str().unwrap()], "Add --replace");

    let bytes = fs::read(p.join("v1.clearpipe")).unwrap();
    fs::write(p.join("cut.clearpipe"), &bytes[..bytes.len() / 2]).unwrap();
    no(p, "prod", &["package", "install", "cut.clearpipe"], "not a package");
    no(p, "nowhere", &["package", "install", "v1.clearpipe"], "cannot run here in the environment nowhere");
    assert!(ok(p, "prod", &["package", "install", "v1.clearpipe", "--check"]).contains("nothing was changed"));
    assert!(!p.join("pipelines").exists());

    let pay = |day: &str| {
        let said = ok(p, "prod", &["schedule", "start", "eod", "--date", day]);
        fs::read_to_string(p.join("data/out/pay.csv")).unwrap_or(said)
    };
    let said = ok(p, "prod", &["package", "install", "v1.clearpipe"]);
    assert!(said.contains("INSTALLED: v1") && said.contains("not set here: OPS_KEY"), "{said}");
    assert!(pay("2026-11-22").contains("x,10.00"));
    ok(p, "prod", &["package", "install", "v2.clearpipe"]);
    assert!(pay("2026-11-23").contains("x,15.00"));
    ok(p, "prod", &["package", "use", "v1"]);
    assert!(pay("2026-11-24").contains("x,10.00"));
    // By hand it is the same design.
    ok(p, "prod", &["run", "pipelines/pay.pipe.md", "--env", "prod"]);
    let said = ok(p, "prod", &["package", "list"]);
    assert!(said.lines().any(|l| l.starts_with("v1") && l.contains("installed")) && said.contains("v2"), "{said}");
    no(p, "prod", &["package", "use", "v9"], "v9");

    // Production is not locked by its name: a repair on the spot works, and is seen.
    let file = p.join("pipelines/pay.pipe.md");
    fs::write(&file, PIPE.replace("* 2", "* 4").replace("| a | 2.00", "| a | 4.00")).unwrap();
    assert!(pay("2026-11-28").contains("x,20.00"));
    assert!(ok(p, "prod", &["package", "list"]).contains("changed since: pipelines/pay.pipe.md"));
    no(p, "prod", &["package", "use", "v2"], "Add --replace");
    assert!(ok(p, "prod", &["package", "use", "v2", "--check"]).contains("made here, and replaced: pipelines/pay.pipe.md"));
    ok(p, "prod", &["baseline", "make", "repair"]);
    ok(p, "prod", &["package", "use", "v2", "--replace"]);
    assert!(pay("2026-11-29").contains("x,15.00"));

    // Set to deploy only, it is.
    no(p, "prod_locked", &["baseline", "make", "v3"], "only takes packages");
    fs::write(&file, "# broken\n").unwrap();
    ok(p, "prod_locked", &["schedule", "start", "eod", "--date", "2026-11-30"]);
    ok(p, "prod_locked", &["package", "use", "v1", "--replace"]);
}
