//! A machine that only takes packages. Its own program, because the whole machine is set to it.

mod common;

use std::fs;

use common::*;
use scheduler::runner::Outcome;
use versions::{About, Package};

#[test]
fn files_next_to_the_package_do_not_count() {
    std::env::set_var(ir::defaults::DEPLOY_ONLY, "true");
    let t = project();
    let root = t.path();
    schedule(root, "eod", "calendar = \"hkg\"", &["id = \"load\"\npipeline = \"a.pipe.md\""]);
    let p = Package::new("p", "v1", chrono::Local::now().fixed_offset(), About::default(), versions::collect(root).unwrap().files);
    versions::keep(root, &p).unwrap();
    versions::switch(root, &p.info).unwrap();
    versions::copied(root).unwrap();
    fs::remove_dir_all(root.join("pipelines")).unwrap();
    // Also after the program was stopped.
    for day in ["2026-12-22", "2026-12-23"] {
        let b = bench(root, &format!("{day} 23:00"), |_| Outcome::done());
        assert_eq!(b.s.project().root, root);
        b.s.start("eod", d(day), None, &[], false, "me").unwrap();
        b.until("done", |b| b.status("eod", day) == "done");
    }
}
