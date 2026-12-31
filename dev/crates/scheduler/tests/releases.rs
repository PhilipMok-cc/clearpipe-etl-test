//! A package that is installed while something runs.

mod common;

use std::fs;
use std::path::Path;

use common::*;
use scheduler::runner::Outcome;
use scheduler::Scheduler;
use versions::{About, Package};

/// The design of the folder as a package, with another value of `region` in every pipeline.
fn package(root: &Path, name: &str, region: &str) -> Package {
    let mut files = versions::collect(root).unwrap().files;
    for f in files.iter_mut().filter(|(p, _)| p.ends_with(".pipe.md")).map(|(_, f)| f) {
        f.bytes = String::from_utf8_lossy(&f.bytes).replace("\"XX\"", &format!("\"{region}\"")).into_bytes();
    }
    Package::new("p", name, chrono::Local::now().fixed_offset(), About::default(), files)
}

/// What the page and the command do.
fn install(s: &Scheduler, root: &Path, p: &Package) {
    versions::keep(root, p).unwrap();
    let kept = versions::keep_before(root).unwrap();
    versions::switch(root, &p.info).unwrap();
    s.go_on_with(&kept).unwrap();
    for f in versions::collect(root).unwrap().files.keys().filter(|f| !p.files.contains_key(*f)) {
        fs::remove_file(root.join(f)).unwrap();
    }
    p.files.iter().for_each(|(f, x)| fs::write(root.join(f), &x.bytes).unwrap());
    versions::copied(root).unwrap();
    versions::forget_before(root, &s.designs_needed().unwrap()).unwrap();
    s.refresh().unwrap();
}

#[test]
fn a_run_ends_with_the_design_it_began_with() {
    let t = project();
    let root = t.path();
    schedule(root, "eod", "calendar = \"hkg\"", &["id = \"load\"\npipeline = \"a.pipe.md\"", "id = \"calc\"\npipeline = \"b.pipe.md\"\nafter = [\"load\"]"]);
    let (one, two) = (package(root, "v1", "ONE"), package(root, "v2", "TWO"));
    let b = bench(root, "2026-12-22 23:00", |_| Outcome::done());
    let regions = |b: &Bench| b.fake.seen.lock().unwrap().iter().map(|s| format!("{} {}", s.job, s.params["region"])).collect::<Vec<_>>();
    // Begun before there was any package, then with the first and with the second.
    for (day, next, want) in [("2026-12-22", Some(&one), "XX"), ("2026-12-23", Some(&two), "ONE"), ("2026-12-24", Some(&one), "TWO"), ("2026-12-28", None, "ONE")] {
        b.at(&format!("{day} 23:00"));
        b.fake.seen.lock().unwrap().clear();
        b.fake.hold("load");
        b.s.start("eod", d(day), None, &[], false, "me").unwrap();
        b.until("load runs", |b| !b.fake.order().is_empty());
        if let Some(p) = next {
            install(&b.s, root, p);
        }
        b.idle();
        b.fake.let_go("load");
        b.until("done", |b| b.status("eod", day) == "done");
        assert_eq!(regions(&b), [format!("load {want}"), format!("calc {want}")]);
    }
    assert_eq!(b.get("eod", "2026-12-23").unwrap().release, "v1");
}

/// Without a lock, a repair on the spot counts from the next run on, until the next package.
#[test]
fn a_change_after_the_installation_counts() {
    let t = project();
    let root = t.path();
    schedule(root, "eod", "calendar = \"hkg\"", &["id = \"load\"\npipeline = \"a.pipe.md\"", "id = \"calc\"\npipeline = \"b.pipe.md\"\nafter = [\"load\"]"]);
    let b = bench(root, "2026-12-22 23:00", |_| Outcome::done());
    let (one, two) = (package(root, "v1", "ONE"), package(root, "v2", "TWO"));
    install(&b.s, root, &one);
    let run = |day: &str, meanwhile: &dyn Fn(), want: &str| {
        b.at(&format!("{day} 23:00"));
        b.fake.seen.lock().unwrap().clear();
        b.fake.hold("load");
        b.s.start("eod", d(day), None, &[], false, "me").unwrap();
        b.until("load runs", |b| !b.fake.order().is_empty());
        meanwhile();
        b.idle();
        b.fake.let_go("load");
        b.until("done", |b| b.status("eod", day) == "done");
        let seen: Vec<_> = b.fake.seen.lock().unwrap().iter().map(|s| s.params["region"].clone()).collect();
        assert_eq!(seen, [want, want], "{day}");
    };
    let repair = || {
        for f in ["pipelines/a.pipe.md", "pipelines/b.pipe.md"] {
            fs::write(root.join(f), fs::read_to_string(root.join(f)).unwrap().replace("\"ONE\"", "\"REPAIRED\"")).unwrap();
        }
    };
    run("2026-12-22", &repair, "ONE");
    run("2026-12-23", &|| install(&b.s, root, &two), "REPAIRED");
    run("2026-12-24", &|| (), "TWO");
    let left = || fs::read_dir(root.join(".clearpipe/releases")).unwrap().flatten().filter(|e| e.file_name().to_string_lossy().starts_with('_')).count();
    assert_eq!(left(), 1, "the run needed it");
    install(&b.s, root, &one);
    assert_eq!(left(), 0);
}

#[test]
fn a_run_that_waits_keeps_its_design_too() {
    let t = project();
    let root = t.path();
    schedule(root, "eod", "calendar = \"hkg\"", &["id = \"load\"\npipeline = \"a.pipe.md\""]);
    let b = bench(root, "2026-12-22 23:00", |_| Outcome::done());
    install(&b.s, root, &package(root, "v1", "ONE"));
    let mut two = package(root, "v2", "TWO");
    two.files.retain(|p, _| !p.contains("a.pipe.md") && !p.contains("eod"));
    let two = Package::new("p", "v2", two.info.made_at, About::default(), two.files);
    b.s.start("eod", d("2026-12-22"), None, &[], false, "me").unwrap();
    install(&b.s, root, &two);
    b.until("done", |b| b.status("eod", "2026-12-22") == "done");
    assert_eq!(b.fake.seen.lock().unwrap()[0].params["region"], "ONE");
    assert!(b.s.start("eod", d("2026-12-23"), None, &[], false, "me").is_err(), "it is not in the new design");
}
