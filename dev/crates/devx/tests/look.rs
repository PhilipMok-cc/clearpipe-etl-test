//! All rows of a node, and one SELECT over them.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::Path;

use engine::look::{self, Ask, Folder, Status, What};
use engine::Personal;

mod common;
use common::Job;

struct Window {
    root: std::path::PathBuf,
    folder: Folder,
    ask: Ask,
    asked: usize,
}

type Row = Vec<Option<String>>;

impl Window {
    fn on(root: &Path, what: What, personal: Personal) -> Self {
        let folder = Folder::new().unwrap();
        let ask = Ask { what, env: "dev".into(), personal, key: "k".into(), sql: None, dir: folder.path().into(), to: String::new(), memory_mb: 256, most_bytes: 1 << 30 };
        Self { root: root.into(), folder, ask, asked: 0 }
    }

    fn step(j: &Job, target: &str, personal: Personal) -> Self {
        Self::on(j.path(), What::Step { file: j.save(), target: target.into(), params: HashMap::new() }, personal)
    }

    async fn ask(&mut self, sql: Option<&str>) -> Status {
        self.asked += 1;
        self.ask.to = format!("r{}", self.asked);
        self.ask.sql = sql.map(String::from);
        look::answer(&self.root, &ir::ProjectDefaults::load_from_dir(&self.root).unwrap(), &self.ask).await.unwrap();
        let s = look::status(self.folder.path(), &self.ask.to).unwrap().unwrap();
        assert!(s.done);
        s
    }

    fn rows(&self, s: &Status, from: u64, count: usize) -> Vec<Row> {
        look::page(self.folder.path(), s, from, count).unwrap().rows
    }

    /// `a|b c|d`
    async fn sql(&mut self, sql: &str) -> String {
        let s = self.ask(Some(sql)).await;
        assert_eq!(s.error, None, "{sql}");
        let rows = self.rows(&s, 0, 1000);
        rows.iter().map(|r| r.iter().map(|c| c.as_deref().unwrap_or("-")).collect::<Vec<_>>().join("|")).collect::<Vec<_>>().join(" ")
    }

    async fn error(&mut self, sql: Option<&str>) -> String {
        self.ask(sql).await.error.expect("an error")
    }
}

fn many(rows: usize) -> Job {
    let csv: String = (0..rows).map(|i| format!("{i},{},Name{},x\n", i % 7, i % 10)).collect();
    Job::new()
        .csv("s", "id = \"int64\"\ngrp = \"int64\"\nwho = \"string pii\"\nnote = \"string\"", &format!("id,grp,who,note\n{csv}"))
        .node("m", "transform.map", "input = \"s\"\nrouting = \"first_match\"\n\n[outputs.low]\nwhen = \"grp < 3\"\nunmapped = \"passthrough\"\nmapping = \"\"\"\n| target | type | expr | note |\n|---|---|---|---|\n| twice | int64 | id * 2 | |\n\"\"\"\n\n[outputs.high]\notherwise = true\nunmapped = \"passthrough\"\nmapping = \"\"\"\n| target | type | expr | note |\n|---|---|---|---|\n| twice | int64 | id * 2 | |\n\"\"\"")
}

#[tokio::test]
async fn all_rows_come_in_their_order_and_any_part_can_be_read() {
    let j = many(300_000);
    let mut w = Window::step(&j, "s", Personal::Plain);
    let s = w.ask(None).await;
    assert_eq!((s.error.clone(), s.rows(), s.shown.as_str()), (None, 300_000, "s"));
    for from in [0u64, 1, 8_191, 8_192, 123_456, 299_990] {
        let rows = w.rows(&s, from, 300);
        assert_eq!(rows.len(), 300.min(300_000 - from as usize));
        for (i, r) in rows.iter().enumerate() {
            assert_eq!(r[0].as_deref(), Some((from as usize + i).to_string().as_str()));
        }
    }
    assert!(w.rows(&s, 300_000, 10).is_empty() && w.rows(&s, 900_000, 10).is_empty());
    let file = |f: &Folder| fs::metadata(f.path().join("t-73/kept.json")).unwrap().modified().unwrap();
    let kept = file(&w.folder);
    // A SELECT that only leaves out rows keeps the order too, and nothing is computed again.
    let s = w.ask(Some("SELECT id FROM s WHERE grp = 2")).await;
    let ids: Vec<i64> = w.rows(&s, 0, 100_000).iter().map(|r| r[0].as_ref().unwrap().parse().unwrap()).collect();
    assert_eq!(ids.len(), (0..300_000).filter(|i| i % 7 == 2).count());
    assert!(ids.is_sorted());
    assert_eq!(w.sql("SELECT count(*), sum(id) FROM s").await, "300000|44999850000");
    assert_eq!(file(&w.folder), kept);
}

#[tokio::test]
async fn a_select_takes_nodes_outputs_and_joins_and_nothing_else() {
    let j = many(70);
    let mut w = Window::step(&j, "m", Personal::Plain);
    let s = w.ask(None).await;
    assert_eq!((s.shown.as_str(), s.outputs.as_slice(), s.rows()), ("m.high", &["m.low".to_string(), "m.high".to_string()][..], 40));
    assert_eq!(w.sql("SELECT count(*) FROM m.low l JOIN s ON s.id = l.id").await, "30");
    assert_eq!(w.sql("SELECT who, count(*) FROM s GROUP BY who ORDER BY who LIMIT 1").await, "Name0|7");
    assert_eq!(w.sql("WITH x AS (SELECT id FROM s) SELECT max(id) FROM x").await, "69");
    assert!(w.error(Some("SELECT * FROM m")).await.contains("choose one of: m.low, m.high"));
    assert!(w.error(Some("SELECT * FROM nothing")).await.contains("the nodes of this pipeline are: m, s"));
    for bad in ["DELETE FROM s", "CREATE TABLE x AS SELECT 1", "COPY s TO 'x.csv'", "SET x = 1", "INSERT INTO s SELECT * FROM s", "SELECT 1; SELECT 2", "SELECT * FROM '/etc/passwd'"] {
        w.error(Some(bad)).await;
    }
    // No rows still have columns.
    let s = w.ask(Some("SELECT id, who FROM s WHERE id < 0")).await;
    assert_eq!((s.rows(), look::page(w.folder.path(), &s, 0, 10).unwrap().columns.len()), (0, 2));
}

#[tokio::test]
async fn personal_data_is_covered_before_it_is_written_down() {
    let j = many(200);
    for how in [Personal::Hidden, Personal::Shape] {
        let mut w = Window::step(&j, "s", how);
        for sql in [None, Some("SELECT who AS other FROM s"), Some("SELECT who || 'x', upper(who) FROM m.low"), Some("SELECT max(who) FROM s")] {
            let s = w.ask(sql).await;
            assert_eq!(s.error, None);
            let text = format!("{:?}", w.rows(&s, 0, 300));
            assert!(!text.to_lowercase().contains("name"), "{how:?} {sql:?}: {text}");
            assert!(s.notes[0].contains("who"), "{:?}", s.notes);
        }
        assert_eq!(w.sql("SELECT count(DISTINCT who) FROM s").await, "10");
        assert_eq!(w.sql("SELECT count(*) FROM s WHERE who = 'Name1'").await, "0");
        assert_eq!(w.sql("SELECT count(*) FROM s a JOIN m.low b ON a.who = b.who AND a.id = b.id").await, w.sql("SELECT count(*) FROM m.low").await);
        // Nothing on disk either.
        fn look_in(dir: &Path) {
            for e in fs::read_dir(dir).unwrap().flatten() {
                match e.path().is_dir() {
                    true => look_in(&e.path()),
                    false => assert!(!fs::read(e.path()).unwrap().windows(5).any(|w| w == b"Name1"), "{:?}", e.path()),
                }
            }
        }
        look_in(w.folder.path());
    }
}

#[tokio::test]
async fn an_error_in_the_data_is_told_apart_from_one_in_the_select() {
    let j = Job::new().csv("s", "id = \"string\"\nwho = \"string pii\"", "id,who\n1,Secret\n").node("q", "transform.sql", "sql = \"SELECT CAST(who AS INT) AS n FROM s\"\n[inputs]\ns = \"s\"");
    let mut w = Window::step(&j, "q", Personal::Shape);
    let s = w.ask(None).await;
    assert!(s.error.is_some() && !s.covered);
    let s = w.ask(Some("SELECT * FROM q")).await;
    assert!(s.error.is_some() && !s.covered);
    let s = w.ask(Some("SELECT nothing FROM s")).await;
    assert!(s.error.unwrap().contains("nothing") && s.covered);
}

#[tokio::test]
async fn too_much_is_an_error_and_not_fewer_rows() {
    let j = many(100_000);
    let mut w = Window::step(&j, "s", Personal::Plain);
    w.ask.most_bytes = 20_000;
    assert!(w.error(None).await.contains("TOO_MANY_ROWS"));
    assert!(w.error(Some("SELECT id * id * 7919 % 1000003 FROM s")).await.contains("TOO_MANY_ROWS"));
}

#[tokio::test]
async fn a_node_that_changes_a_database_is_not_read_as_a_whole() {
    let j = Job::new().node("d", "source.db", "connection = \"db\"\ntable = \"t\"\npre_sql = [\"DELETE FROM x\"]").node("n", "transform.sql", "sql = \"SELECT * FROM d\"\n[inputs]\nd = \"d\"");
    fs::write(j.path().join("connections.toml"), "[dev.db]\ntype = \"mysql\"\nhost = \"127.0.0.1\"\nport = 1\ndatabase = \"x\"\nuser = \"x\"\n").unwrap();
    for target in ["d", "n"] {
        let mut w = Window::step(&j, target, Personal::Plain);
        assert!(w.error(None).await.contains("'d' first changes something in a database (pre_sql)"));
        assert!(w.error(Some("SELECT * FROM d")).await.contains("pre_sql"));
    }
}

#[tokio::test]
async fn an_output_file_is_a_table_too() {
    let j = many(1);
    let csv = j.path().join("out.csv");
    fs::write(&csv, "code,amount,who\n007,1.50,Secret\n008,2.25,Other\n").unwrap();
    let file = |hidden: &[&str]| What::Output { path: csv.clone(), name: "output".into(), hidden: hidden.iter().map(|s| s.to_string()).collect::<HashSet<_>>() };
    let mut w = Window::on(j.path(), file(&[]), Personal::Plain);
    let s = w.ask(None).await;
    assert_eq!(w.rows(&s, 0, 9)[0], ["007", "1.50", "Secret"].map(|s| Some(s.to_string())));
    assert_eq!(w.sql("SELECT sum(amount::decimal(18, 2)) FROM output").await, "3.75");
    let mut w = Window::on(j.path(), file(&["who"]), Personal::Shape);
    let rows = w.sql("SELECT who FROM output").await;
    assert!(rows.starts_with("S*****~") && !rows.contains("ecret"), "{rows}");
    assert!(Window::on(j.path(), file(&["gone"]), Personal::Shape).error(None).await.contains("no column 'gone'"));
}
