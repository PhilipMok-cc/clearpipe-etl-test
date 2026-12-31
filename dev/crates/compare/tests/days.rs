//! A comparison from its file to the result, with files, a dataset and explanations.

use std::fs;
use std::path::Path;
use std::sync::Arc;

use chrono::NaiveDate;
use compare::{rows, suggest, workbook, Asked, Def, Found, Place, Words};
use ir::ProjectDefaults;

fn day(n: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 12, n).unwrap()
}

fn put(root: &Path, file: &str, text: &str) {
    let at = root.join(file);
    fs::create_dir_all(at.parent().unwrap()).unwrap();
    fs::write(at, text).unwrap();
}

struct Try {
    dir: tempfile::TempDir,
    defaults: ProjectDefaults,
}

impl Try {
    fn new(settings: &str, def: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        put(dir.path(), "clearpipe.toml", settings);
        put(dir.path(), "compares/loans.compare.md", &format!("# Loans\n\n~~~~toml compare\nid = \"loans\"\n{def}\n~~~~\n"));
        let defaults = ProjectDefaults::load_from_dir(dir.path()).unwrap();
        Self { dir, defaults }
    }

    fn place(&self) -> Place<'_> {
        Place { design: self.dir.path(), defaults: &self.defaults, env: "dev" }
    }

    fn put(&self, file: &str, text: &str) {
        put(self.dir.path(), file, text);
    }

    async fn run(&self, n: u32) -> Found {
        compare::run(self.place(), "loans", day(n), Arc::default(), 0).await.unwrap()
    }
}

fn files() -> String {
    let at = |s: &str| format!("[{s}]\nuri = \"@/{s}_${{param.biz_date}}.csv\"\n");
    format!("key = [\"loan_id\"]\nskip = [\"load_time\"]\npersonal = [\"name\"]\n{}{}", at("old"), at("new"))
}

fn with_files(settings: &str) -> Try {
    let t = Try::new(settings, &files());
    let at = t.dir.path().join("compares/loans.compare.md");
    let text = fs::read_to_string(&at).unwrap().replace('@', &t.dir.path().to_str().unwrap().replace('\\', "/"));
    fs::write(at, text).unwrap();
    t
}

const HEAD: &str = "loan_id,name,branch,amount,load_time\n";

/// Leading zeros lost for one branch, one sign, one row missing.
fn fill(t: &Try, n: u32) {
    let (mut old, mut new) = (HEAD.to_string(), HEAD.to_string());
    for i in 0..300 {
        let branch = if i % 10 == 0 { "007" } else { "120" };
        old += &format!("{i:05},Chan {i},{branch},{i}.50,a\n");
        if i == 299 {
            continue;
        }
        let amount = if i == 5 { "-5.50".into() } else { format!("{i}.5") };
        new += &format!("{i:05},Chan {i},{},{amount},b\n", branch.trim_start_matches('0'));
    }
    t.put(&format!("old_{}.csv", day(n).format("%Y%m%d")), &old);
    t.put(&format!("new_{}.csv", day(n).format("%Y%m%d")), &new);
}

#[tokio::test]
async fn differences_are_found_explained_and_kept() {
    let t = with_files("[compare]\nkeep = \"5d\"\n");
    fill(&t, 1);
    let f = t.run(1).await;
    assert_eq!(f.error, None);
    let kinds: Vec<_> = f.differences.iter().map(|d| (d.column.as_deref().unwrap_or("-"), d.kind.as_str(), d.rows)).collect();
    assert_eq!(kinds, [("branch", "leading_zeros", 30), ("amount", "sign_reversed", 1), ("-", "only_old", 1)]);
    assert_eq!((f.old_rows, f.new_rows, f.same_rows, f.kept_rows), (300, 299, 268, 32));
    let kept = t.place().kept("loans").unwrap();
    let v = f.judge(&[]);
    assert_eq!((v.passed, v.unexplained_rows, v.explained_rows), (false, 32, 0));

    // One kind explained: its rows no longer count, on this day and later.
    kept.explain(&f, 0, false, "The branch is a number now", Some("amy".into())).unwrap();
    assert!(kept.explain(&f, 0, false, "again", None).unwrap_err().to_string().contains("already"));
    assert!(kept.explain(&f, 1, false, " ", None).is_err());
    let all = kept.explained().unwrap();
    let v = f.judge(&all);
    assert_eq!((v.passed, v.unexplained_rows, v.explained_rows, v.by), (false, 2, 30, vec![Some(0), None, None]));
    for i in 1..3 {
        kept.explain(&f, i, false, "known", None).unwrap();
    }
    fill(&t, 2);
    let f2 = t.run(2).await;
    let v = f2.judge(&kept.explained().unwrap());
    assert_eq!((v.passed, v.unexplained_rows, v.explained_rows), (true, 0, 32));
    // But not before.
    fill(&t, 1);
    let mut earlier = f.clone();
    earlier.day = NaiveDate::from_ymd_opt(2026, 11, 30).unwrap();
    assert!(!earlier.judge(&kept.explained().unwrap()).passed);
    kept.unexplain(&all[0].rule).unwrap();
    assert!(!f2.judge(&kept.explained().unwrap()).passed);

    // Row by row, personal data masked.
    let page = rows(&f, &kept.rows_file(f.day, &f.run).unwrap(), &Asked { kind: Some(0), find: "00010".into(), ..Asked::default() }).await.unwrap();
    assert_eq!((page.of, page.columns.len()), (1, 5));
    let r = &page.rows[0];
    assert_eq!((r.differ.clone(), r.kinds.clone()), (vec![2], vec![0]), "{r:?}");
    assert_eq!((r.old.as_ref().unwrap()[2].as_deref(), r.new.as_ref().unwrap()[2].as_deref()), (Some("007"), Some("7")));
    assert!(!format!("{page:?}").contains("Chan"), "{page:?}");
    let only = rows(&f, &kept.rows_file(f.day, &f.run).unwrap(), &Asked { kind: Some(2), ..Asked::default() }).await.unwrap();
    assert!(only.rows[0].new.is_none() && only.rows[0].old.is_some());
    let book = workbook(&f, &[], &kept.rows_file(f.day, &f.run).unwrap(), None, &Words::default()).await.unwrap();
    assert!(book.starts_with(b"PK"));

    // The rows of old days go, and their results stay. An earlier run of a day keeps its result too.
    let again = t.run(2).await;
    assert_eq!(kept.runs(day(2)), [f2.run.clone(), again.run.clone()]);
    assert!(!kept.rows_file(day(2), &f2.run).unwrap().exists() && kept.rows_file(day(2), &again.run).unwrap().exists());
    fill(&t, 9);
    t.run(9).await;
    assert!(!kept.rows_file(day(1), &f.run).unwrap().exists());
    assert_eq!(kept.history(9).unwrap().len(), 3);
    // Asking for rows that are gone says so.
    let e = rows(&f, &kept.rows_file(f.day, &f.run).unwrap(), &Asked::default()).await.unwrap_err();
    assert!(format!("{e:#}").contains("not kept any more"), "{e:#}");
}

#[tokio::test]
async fn an_explanation_can_hold_for_some_rows_only() {
    let t = with_files("");
    let rows = |from: usize, all: usize, lost: &dyn Fn(usize) -> bool| -> (String, String) {
        let (mut old, mut new) = (HEAD.to_string(), HEAD.to_string());
        for i in from..all {
            let name = if i % 5 == 0 { "HK" } else { "JP" };
            let branch = if i % 5 == 0 || lost(i) { "007" } else { "120" };
            old += &format!("L{i},{name}{},{branch},1,a\n", if i % 5 == 0 { "" } else { "x" });
            new += &format!("L{i},{name}{},{},1,a\n", if i % 5 == 0 { "" } else { "x" }, branch.trim_start_matches('0'));
        }
        (old, new)
    };
    let set = |n: u32, x: (String, String)| {
        t.put(&format!("old_{}.csv", day(n).format("%Y%m%d")), &x.0.replace("name", "src"));
        t.put(&format!("new_{}.csv", day(n).format("%Y%m%d")), &x.1.replace("name", "src"));
    };
    set(1, rows(0, 400, &|_| false));
    let f = t.run(1).await;
    let shared = f.differences[0].shared.clone().unwrap();
    let kept = t.place().kept("loans").unwrap();
    kept.explain(&f, 0, true, "HK has numbers now", None).unwrap();
    assert!(f.judge(&kept.explained().unwrap()).passed, "{shared:?}");
    // The same kind of difference elsewhere is not covered.
    set(2, rows(0, 400, &|i| i == 3));
    let f = t.run(2).await;
    let v = f.judge(&kept.explained().unwrap());
    assert_eq!((f.differences.len(), v.passed, v.unexplained_rows, v.explained_rows), (2, false, 1, 80), "{:?}", f.differences);
}

#[tokio::test]
async fn missing_data_is_a_result_that_does_not_pass() {
    let t = with_files("");
    let f = t.run(3).await;
    assert!(f.error.as_ref().unwrap().contains("the old side cannot be read"), "{f:?}");
    assert!(!f.judge(&[]).passed);
    assert!(t.place().kept("loans").unwrap().last(day(3)).unwrap().error.is_some());
}

#[tokio::test]
async fn columns_and_values_are_taken_as_they_are() {
    let t = with_files("");
    let at = t.dir.path().join("compares/loans.compare.md");
    fs::write(&at, fs::read_to_string(&at).unwrap().replace("skip = [\"load_time\"]\n", "")).unwrap();
    t.put("old_20261201.csv", "loan_id,name,branch\n1,a,007\n2,a,\n3,a,x\n");
    t.put("new_20261201.csv", "branch,loan_id,name\n007,1,a\n,2,a\nx ,3,a\n");
    let f = t.run(1).await;
    assert_eq!(f.error, None);
    assert_eq!((f.same_rows, f.differences.len()), (2, 1), "{f:?}");
    // A column on one side only does not pass, although every row that is compared is the same.
    t.put("new_20261201.csv", "branch,loan_id,name,fee\n007,1,a,1\n,2,a,1\nx,3,a,1\n");
    let f = t.run(1).await;
    assert_eq!((f.extra.as_slice(), f.judge(&[]).passed), (&["fee".to_string()][..], false));
    // The same key twice on one side.
    t.put("new_20261201.csv", "branch,loan_id,name\n007,1,a\n,2,a\nx,3,a\nx,3,a\n");
    let f = t.run(1).await;
    assert_eq!((f.duplicate_keys, f.judge(&[]).unexplained_rows), (1, 1));
}

#[tokio::test]
async fn whole_rows_are_compared_without_a_key() {
    let t = Try::new("", "[old]\nuri = \"@/a.csv\"\n[new]\nuri = \"@/b.csv\"");
    let at = t.dir.path().join("compares/loans.compare.md");
    fs::write(&at, fs::read_to_string(&at).unwrap().replace('@', &t.dir.path().to_str().unwrap().replace('\\', "/"))).unwrap();
    t.put("a.csv", "a,b\n1,2\n1,2\n3,4\n");
    t.put("b.csv", "B,A\n2,1\n4,3\n2,1\n");
    assert!(t.run(1).await.judge(&[]).passed);
    t.put("b.csv", "B,A\n2,1\n5,3\n4,3\n");
    let f = t.run(1).await;
    let kinds: Vec<_> = f.differences.iter().map(|d| (d.kind.as_str(), d.rows)).collect();
    assert_eq!((kinds, f.duplicate_keys), (vec![("only_old", 1), ("only_new", 1)], 0));
}

#[tokio::test]
async fn a_key_is_suggested() {
    let t = with_files("");
    let text = |n: usize| (0..n).map(|i| format!("{},{},{}.5,{},x\n", i / 4, i % 4, i, if i % 7 == 0 { "" } else { "y" })).collect::<String>();
    t.put("old_20261201.csv", &format!("loan,part,amount,note,load_time\n{}", text(400)));
    t.put("new_20261201.csv", &format!("part,loan,amount,note,extra\n{}", (0..400).map(|i| format!("{},{},{i}.5,y,x\n", i % 4, i / 4)).collect::<String>()));
    let def = Def::parse(&fs::read_to_string(t.dir.path().join("compares/loans.compare.md")).unwrap()).unwrap();
    let s = suggest(t.place(), &def, day(1)).await.unwrap();
    assert_eq!((s.key, s.matched, s.whole), (vec!["loan".to_string(), "part".into()], 400, true));
    assert_eq!((s.columns.len(), s.only_old.len(), s.only_new), (4, 0, vec!["extra".to_string()]));
}
