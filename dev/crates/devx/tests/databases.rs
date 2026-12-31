//! The same checks against any database server. They need one they may write to:
//! `CLEARPIPE_TEST_DB=mysql:host:port:database:user cargo test -p devx --test databases -- --ignored`
//! (password in `CLEARPIPE_TEST_DB_PASSWORD`).

use std::fs;

use connectors::db::{BoundSql, Database};
use engine::convert::format_cell;

mod common;
use common::Job;

struct Server {
    db: Database,
    kind: String,
    toml: String,
    /// Every test has tables of its own.
    table: String,
}

async fn server(name: &str) -> Server {
    let at = std::env::var("CLEARPIPE_TEST_DB").expect("set CLEARPIPE_TEST_DB=type:host:port:database:user");
    let p: Vec<&str> = at.split(':').collect();
    let toml = format!(
        "[dev.db]\ntype = \"{}\"\nhost = \"{}\"\nport = {}\ndatabase = \"{}\"\nuser = \"{}\"\npassword_env = \"CLEARPIPE_TEST_DB_PASSWORD\"\n",
        p[0], p[1], p[2], p[3], p[4]
    );
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("connections.toml"), &toml).unwrap();
    let c = &ir::load_connections(d.path(), "dev").unwrap()["db"];
    let db = Database::connect(c, "Asia/Hong_Kong").await.unwrap();
    let mut s = Server { db, kind: p[0].to_string(), toml, table: format!("cp_{name}") };
    for t in ["child", "u", "t", "src"] {
        // Tests that create tables at the same time can block each other in Db2's catalog.
        for _ in 0..5 {
            match s.db.execute(&format!("DROP TABLE {}_{t}", s.table)).await {
                Err(e) if format!("{e:#}").contains("SQL0911N") => continue,
                _ => break,
            }
        }
    }
    if s.commits() {
        s.db.execute("COMMIT").await.unwrap();
    }
    s
}

impl Server {
    /// `@t` stands for this test's table `t`.
    fn named(&self, sql: &str) -> String {
        sql.replace('@', &format!("{}_", self.table))
    }

    /// Drops the table `t` if it is there. Like `make`, it asks again when Db2's catalog is blocked.
    async fn drop_t(&mut self) {
        for _ in 0..5 {
            match self.db.execute(&self.named("DROP TABLE @t")).await {
                Err(e) if format!("{e:#}").contains("SQL0911N") => continue,
                _ => return,
            }
        }
    }

    async fn make(&mut self, sql: &str) {
        // Tests that create tables at the same time can block each other in Db2's catalog.
        for _ in 0..5 {
            match self.db.execute(sql).await {
                Err(e) if format!("{e:#}").contains("SQL0911N") => continue,
                done => return done.unwrap_or_else(|e| panic!("{sql}: {e:#}")),
            }
        }
        panic!("{sql}: always blocked");
    }

    async fn sql(&mut self, sql: &str) {
        let sql = self.named(sql);
        self.make(&sql).await;
        if self.commits() {
            self.db.execute("COMMIT").await.unwrap();
        }
    }

    /// Every statement belongs to a transaction, also outside a job.
    fn commits(&self) -> bool {
        ["oracle", "db2"].contains(&self.kind.as_str())
    }

    /// Rows as text, `a|b c|d`.
    async fn rows(&mut self, sql: &str) -> String {
        let mut out = Vec::new();
        let q = BoundSql { sql: self.named(sql), values: Vec::new() };
        self.db
            .read_query(&q, &[], false, |b| {
                for r in 0..b.num_rows() {
                    let row: Vec<String> = b.columns().iter().map(|c| format_cell(c, r)).collect();
                    out.push(row.join("|"));
                }
                Ok(())
            })
            .await
            .unwrap();
        let out = out.join(" ");
        match self.kind.as_str() {
            // A DATE has a time of day, and a COUNT(*) could have decimals.
            "oracle" => out.replace(" 00:00:00", "").replace(".0000000000", ""),
            _ => out,
        }
    }

    fn job(&self) -> Job {
        let j = Job::new();
        fs::write(j.path().join("connections.toml"), &self.toml).unwrap();
        j
    }

    fn csv(&self) -> Job {
        self.job().csv(
            "s",
            "id = \"int\"\namt = \"decimal(18, 2)?\"\nd = \"date?\"\nts = \"timestamp?\"\nnote = \"string?\"",
            "id,amt,d,ts,note\n1,10.50,2026-12-23,2026-12-23 01:02:03,\"tab\there \\ \"\"q\"\" 'x'\"\n2,,,,\n3,-0.01,2026-01-01,1969-12-31 23:59:59,中文\n",
        )
    }

    fn sink(&self, j: Job, id: &str, table: &str, settings: &str) -> Job {
        let table = self.named(table);
        j.node(id, "sink.db", &format!("input = \"s\"\nconnection = \"db\"\ntable = \"{table}\"\n{}", self.named(settings)))
    }

    /// Texts, where `-` is an empty one and `~` a blank, which a CSV would not keep.
    fn texts(&self, rows: &str) -> Job {
        let empty = "sql = \"SELECT REPLACE(REPLACE(id, '-', ''), '~', ' ') AS id, REPLACE(REPLACE(note, '-', ''), '~', ' ') AS note FROM main\"\n[inputs]\nmain = \"csv\"";
        self.job().csv("csv", "id = \"string\"\nnote = \"string\"", &format!("id,note\n{rows}\n")).node("s", "transform.sql", empty)
    }

    /// A table for [`Self::csv`].
    async fn create(&mut self, table: &str, more: &str) {
        let (int, dec, ts, text) = match self.kind.as_str() {
            "mysql" | "mariadb" => ("bigint", "decimal", "datetime", "varchar(40)"),
            "postgres" => ("bigint", "numeric", "timestamp", "varchar(40)"),
            "sqlserver" => ("bigint", "decimal", "datetime2(0)", "nvarchar(40)"),
            "oracle" => ("number(19)", "number", "timestamp", "varchar2(40)"),
            "db2" => ("bigint", "decimal", "timestamp", "varchar(40)"),
            _ => unimplemented!("add the types of {}", self.kind),
        };
        self.sql(&format!("CREATE TABLE {table} (id {int} NOT NULL, amt {dec}(18,2), d date, ts {ts}, note {text}{more})")).await;
    }
}

fn method(s: &engine::RunSummary) -> String {
    s.sinks.iter().find_map(|s| s.method.clone()).unwrap()
}

#[tokio::test]
#[ignore = "needs a database server"]
async fn writes_in_every_mode() {
    let mut s = server("modes").await;
    s.create("@t", ", PRIMARY KEY (id)").await;
    s.sql("INSERT INTO @t (id, amt, note) VALUES (1, 1, 'old'), (9, 9, 'keep')").await;

    let e = s.sink(s.csv(), "w", "@t", "").error().await;
    assert!(e.contains("nothing was changed"), "{e}");
    assert_eq!(s.rows("SELECT id FROM @t ORDER BY id").await, "1 9");

    let j = s.sink(s.csv(), "w", "@t", "mode = \"merge\"\nkeys = [\"id\"]");
    let m = method(&j.run().await.unwrap());
    assert!(m.ends_with("merge"), "{m}");
    println!("merge: {m}");
    let all = "SELECT id, amt, d, ts, note FROM @t ORDER BY id";
    let merged = s.rows(all).await;
    let note = "tab\there \\ \"q\" 'x'";
    assert_eq!(
        merged,
        format!("1|10.50|2026-12-23|2026-12-23 01:02:03|{note} 2|NULL|NULL|NULL|NULL 3|-0.01|2026-01-01|1969-12-31 23:59:59|中文 9|9.00|NULL|NULL|keep")
    );
    j.run().await.unwrap();
    assert_eq!(s.rows(all).await, merged, "a rerun changes nothing");

    let after = "mode = \"truncate\"\npost_sql = \"UPDATE @t SET d = $biz_date WHERE id = 2\"";
    let m = method(&s.sink(s.csv(), "w", "@t", after).run().await.unwrap());
    println!("truncate: {m}");
    assert_eq!(s.rows("SELECT id, d FROM @t ORDER BY id").await, "1|2026-12-23 2|2026-12-23 3|2026-01-01");
}

#[tokio::test]
#[ignore = "needs a database server"]
async fn replaces_the_part_of_the_table_that_the_input_is_about() {
    let mut s = server("parts").await;
    s.create("@t", ", PRIMARY KEY (id)").await;
    for (id, d, note) in [(1, "2026-12-22", "HK"), (2, "2026-12-23", "HK"), (3, "2026-12-23", "HK"), (4, "2026-12-23", "KLN")] {
        let date = if s.kind == "oracle" { format!("DATE '{d}'") } else { format!("'{d}'") };
        s.sql(&format!("INSERT INTO @t (id, d, note) VALUES ({id}, {date}, '{note}')")).await;
    }
    let input = |rows: &str| s.job().csv("s", "id = \"int\"\nd = \"date?\"\nnote = \"string?\"", &format!("id,d,note\n{rows}"));
    // The correction no longer has row 3.
    let j = s.sink(input("2,2026-12-23,HK\n5,2026-12-23,HK\n"), "w", "@t", "mode = \"replace\"\nkeys = [\"d\", \"note\"]");
    j.run().await.unwrap();
    let all = "SELECT id, d, note FROM @t ORDER BY id";
    let want = "1|2026-12-22|HK 2|2026-12-23|HK 4|2026-12-23|KLN 5|2026-12-23|HK";
    assert_eq!(s.rows(all).await, want);
    j.run().await.unwrap();
    assert_eq!(s.rows(all).await, want, "a rerun changes nothing");

    let keys = "mode = \"replace\"\nkeys = [\"d\"]";
    let input = |rows: &str| s.job().csv("s", "id = \"int\"\nd = \"date?\"\nnote = \"string?\"", &format!("id,d,note\n{rows}"));
    let (clash, nothing, unknown) = (input("1,2026-12-23,x\n"), input(""), input("7,,x\n"));
    // Row 1 is there with another day, so the insert fails and the deleted rows come back.
    let e = s.sink(clash, "w", "@t", keys).error().await;
    assert!(e.contains("nothing was changed"), "{e}");
    let w = s.sink(nothing, "w", "@t", keys).run().await.unwrap().warnings;
    assert!(w.iter().any(|w| w.contains("nothing in")), "{w:?}");
    assert!(s.sink(unknown, "w", "@t", keys).error().await.contains("NULL_KEYS"));
    assert_eq!(s.rows(all).await, want);
}

#[tokio::test]
#[ignore = "needs a database server"]
async fn an_update_changes_rows_and_adds_none() {
    let mut s = server("update").await;
    // The input lacks 'must', which only a new row would need.
    s.create("@t", ", must int NOT NULL, PRIMARY KEY (id)").await;
    s.sql("INSERT INTO @t (id, amt, note, must) VALUES (1, 1, 'old', 7)").await;
    s.sql("INSERT INTO @t (id, amt, note, must) VALUES (3, 3, 'old', 7)").await;
    s.sql("INSERT INTO @t (id, amt, note, must) VALUES (9, 9, 'keep', 7)").await;
    let all = "SELECT id, amt, note, must FROM @t ORDER BY id";
    let before = s.rows(all).await;
    let input = |rows: &str| s.job().csv("s", "id = \"int\"\namt = \"decimal(18,2)?\"\nnote = \"string?\"", &format!("id,amt,note\n{rows}"));
    let some = "1,10.50,new\n2,2.00,not there\n3,,\n4,4.00,not there\n";
    let (stops, leaves, again) = (input(some), input(some), input("1,11.00,new\n9,9.00,keep\n"));
    let (bare, by_note) = (s.job().csv("s", "id = \"int\"", "id\n1\n"), input("1,1.00,a\n"));

    let e = s.sink(stops, "w", "@t", "mode = \"update\"\nkeys = [\"id\"]").error().await;
    assert!(e.contains("ROWS_NOT_FOUND: 2 rows") && e.contains("'2'") && e.contains("nothing was changed"), "{e}");
    assert_eq!(s.rows(all).await, before);

    let j = s.sink(leaves, "w", "@t", "mode = \"update\"\non_miss = \"ignore\"");
    let want = "1|10.50|new|7 3|NULL|NULL|7 9|9.00|keep|7";
    for _ in 0..2 {
        let done = j.run().await.unwrap();
        println!("update: {}", method(&done));
        assert!(done.warnings.iter().any(|w| w.contains("2 rows are not in") && w.contains("left out")), "{:?}", done.warnings);
        assert_eq!(s.rows(all).await, want, "a rerun changes nothing");
    }
    // A row that is there and stays the same is not a missing one.
    let done = s.sink(again, "w", "@t", "mode = \"update\"").run().await.unwrap();
    assert!(!done.warnings.iter().any(|w| w.contains("rows are not in")), "{:?}", done.warnings);
    assert_eq!(s.rows(all).await, want.replace("10.50", "11.00"));

    let e = s.sink(bare, "w", "@t", "mode = \"update\"").error().await;
    assert!(e.contains("no column to change"), "{e}");
    let e = s.sink(by_note, "w", "@t", "mode = \"update\"\nkeys = [\"amt\"]").error().await;
    assert!(e.contains("update needs a primary key or unique index"), "{e}");
}

#[tokio::test]
#[ignore = "needs a database server"]
async fn merge_without_keys_goes_by_the_primary_key() {
    let mut s = server("primary").await;
    s.create("@t", ", PRIMARY KEY (id)").await;
    s.sql("CREATE UNIQUE INDEX @x ON @t (note)").await;
    s.sql("INSERT INTO @t (id, amt, note) VALUES (1, 1, 'old'), (9, 9, 'keep')").await;
    let j = s.sink(s.csv(), "w", "@t", "mode = \"merge\"");
    j.run().await.unwrap();
    assert_eq!(s.rows("SELECT id, amt FROM @t ORDER BY id").await, "1|10.50 2|NULL 3|-0.01 9|9.00");
    s.create("@u", "").await;
    let e = s.sink(s.csv(), "w", "@u", "mode = \"merge\"").error().await;
    assert!(e.contains("has none or the input lacks a column of it"), "{e}");
}

/// Keys of every type find the rows that were written with them, so a rerun changes nothing.
#[tokio::test]
#[ignore = "needs a database server"]
async fn replaces_and_merges_by_keys_of_every_type() {
    let mut s = server("keys").await;
    if !s.commits() {
        return;
    }
    let oracle = s.kind == "oracle";
    let types: [(&str, &str, [&str; 2]); 9] = [
        ("varchar(9)", "string", ["中文", "a'b"]),
        ("char(5)", "string", ["ab", "中"]),
        ("smallint", "int", ["-7", "8"]),
        ("decimal(9, 2)", "decimal(9, 2)", ["-0.50", "1234567.89"]),
        (if oracle { "number" } else { "decfloat(34)" }, "decimal(38, 10)", ["123456789012345678901234.0123456789", "0.1"]),
        (if oracle { "number(1)" } else { "smallint" }, "bool", ["true", "false"]),
        ("date", "date", ["0001-01-01", "2026-12-23"]),
        ("timestamp", "timestamp", ["2026-12-23 10:00:01.123456", "1969-12-31 23:59:59"]),
        (if oracle { "date" } else { "timestamp(0)" }, "timestamp", ["2026-12-23 10:00:01", "9999-12-31 23:59:59"]),
    ];
    for (column, schema, [a, b]) in types {
        // The primary key is in another order than the columns, and one name has small letters.
        s.drop_t().await;
        s.sql(&format!("CREATE TABLE @t (v {column} NOT NULL, n int, \"Part\" int NOT NULL, PRIMARY KEY (\"Part\", v))")).await;
        let input = |s: &Server, rows: String| s.job().csv("s", &format!("v = \"{schema}\"\nPart = \"int\"\nn = \"int\""), &format!("v,Part,n\n{rows}"));
        let two = format!("{a},1,1\n{b},1,2\n{a},2,3\n");
        s.sink(input(&s, two.clone()), "w", "@t", "").run().await.unwrap_or_else(|e| panic!("{column}: {e:#}"));
        let all = "SELECT n FROM @t ORDER BY n";

        for (mode, rows, want) in [
            ("mode = \"replace\"\nkeys = [\"v\"]", two.clone(), "1 2 3"),
            ("mode = \"replace\"\nkeys = [\"v\"]", format!("{a},1,4\n"), "2 4"),
            ("mode = \"replace\"\nkeys = [\"v\", \"Part\"]", format!("{b},1,5\n{b},2,6\n"), "4 5 6"),
            ("mode = \"merge\"", format!("{b},2,7\n{a},1,8\n{a},3,9\n"), "5 7 8 9"),
            ("mode = \"merge\"", format!("{b},2,7\n{a},1,8\n{a},3,9\n"), "5 7 8 9"),
        ] {
            s.sink(input(&s, rows), "w", "@t", mode).run().await.unwrap_or_else(|e| panic!("{column} {mode}: {e:#}"));
            assert_eq!(s.rows(all).await, want, "{column} {mode}");
        }
        // Without a column of the primary key it is not known which row is meant.
        let less = s.job().csv("s", "Part = \"int\"\nn = \"int\"", "Part,n\n1,1\n");
        assert!(s.sink(less, "w", "@t", "mode = \"merge\"").error().await.contains("'v' must have a value"), "{column}");
    }

    // An empty text is a value for Db2, and NULL in Oracle, where no DELETE would find it again.
    s.drop_t().await;
    s.sql("CREATE TABLE @t (id varchar(9), note varchar(9))").await;
    let empty = s.sink(s.texts("-,x"), "w", "@t", "mode = \"replace\"\nkeys = [\"id\"]");
    if oracle {
        assert!(empty.error().await.contains("NULL_KEYS"));
        assert_eq!(s.rows("SELECT note FROM @t").await, "");
    } else {
        empty.run().await.unwrap();
        empty.run().await.unwrap();
        assert_eq!(s.rows("SELECT note FROM @t").await, "x");
    }
}

#[tokio::test]
#[ignore = "needs a database server"]
async fn merge_changes_only_the_row_with_the_key() {
    let mut s = server("other").await;
    // A second unique column: the input's row 1 collides with row 9 there.
    s.create("@t", ", PRIMARY KEY (id)").await;
    s.sql("CREATE UNIQUE INDEX @x ON @t (note)").await;
    s.sql("INSERT INTO @t (id, amt, note) VALUES (9, 9, '中文')").await;
    let e = s.sink(s.csv(), "w", "@t", "mode = \"merge\"\nkeys = [\"id\"]").error().await;
    assert!(e.contains("nothing was changed"), "{e}");
    assert_eq!(s.rows("SELECT id, amt FROM @t").await, "9|9.00");
}

#[tokio::test]
#[ignore = "needs a database server"]
async fn problems_are_found_before_anything_is_written() {
    let mut s = server("checks").await;
    let e = s.sink(s.csv(), "w", "@t", "").error().await;
    assert!(e.contains("does not exist") && e.contains("(18, 2)"), "{e}");
    // The suggested table must work as it is.
    let ddl = e[e.find("CREATE TABLE").unwrap()..].trim().trim_end_matches(';').to_string();
    s.sql(&ddl).await;
    s.sink(s.csv(), "w", "@t", "").run().await.unwrap();
    assert_eq!(s.rows("SELECT id FROM @t ORDER BY id").await, "1 2 3");
    let e = s.sink(s.csv(), "w", "@t", "mode = \"merge\"\nkeys = [\"id\"]").error().await;
    assert!(e.contains("unique index on exactly (id)"), "{e}");
    s.sql("DROP TABLE @t").await;

    s.create("@t", ", must int NOT NULL").await;
    s.sql("ALTER TABLE @t DROP COLUMN note").await;
    if s.kind == "db2" {
        s.sql("CALL SYSPROC.ADMIN_CMD('REORG TABLE @t')").await;
    }
    let e = s.sink(s.csv(), "w", "@t", "").error().await;
    for part in ["no column 'note'", "'must' must have a value"] {
        assert!(e.contains(part), "{part} not in: {e}");
    }
    let long = s.job().csv("s", "id = \"int\"\nnote = \"string\"", &format!("id,note\n1,{}\n", "x".repeat(41)));
    s.create("@u", "").await;
    let e = s.sink(long, "w", "@u", "").error().await;
    assert!(e.contains("row 1: note: the text has 41 "), "text that is too long must not be cut: {e}");
    let fine = s.job().csv("s", "id = \"int\"\namt = \"decimal(18, 3)\"", "id,amt\n1,0.125\n");
    let e = s.sink(fine, "w", "@u", "").error().await;
    assert!(e.contains("'amt': an amount with 3 decimal places"), "{e}");
    assert_eq!(s.rows("SELECT id FROM @u").await, "");
}

#[tokio::test]
#[ignore = "needs a database server"]
async fn tables_and_files_change_together_or_not_at_all() {
    let mut s = server("atomic").await;
    s.create("@t", ", PRIMARY KEY (id)").await;
    s.create("@u", ", CHECK (id < 3)").await;
    let two = |s: &Server| s.sink(s.sink(s.csv().out("o", "s"), "w", "@t", ""), "x", "@u", "");
    let j = two(&s);
    let e = j.error().await;
    assert!(e.contains("nothing was changed"), "{e}");
    assert!(!j.path().join("o.csv").exists());
    assert_eq!(s.rows("SELECT id FROM @t").await, "", "the first table is rolled back too");
    s.sql("DROP TABLE @u").await;
    s.create("@u", "").await;
    two(&s).run().await.unwrap();
    assert_eq!(s.rows("SELECT t.id FROM @t t JOIN @u u ON t.id = u.id ORDER BY t.id").await, "1 2 3");
}

#[tokio::test]
#[ignore = "needs a database server"]
async fn reads_with_parameters_and_changes_nothing() {
    let mut s = server("source").await;
    s.create("@t", ", PRIMARY KEY (id)").await;
    let rows: String = (1..=20_000).map(|i| format!("{i},{}.{:02},2026-12-{:02},n{i}\n", i / 100, i % 100, 20 + i % 5)).collect();
    let fill = s.job().csv("s", "id = \"int\"\namt = \"decimal(18, 2)\"\nd = \"date\"\nnote = \"string\"", &format!("id,amt,d,note\n{rows}"));
    println!("insert: {}", method(&s.sink(fill, "w", "@t", "").run().await.unwrap()));
    let j = |s: &Server, sql: &str, rest: &str| {
        s.job().node("s", "source.db", &format!("connection = \"db\"\nsql = \"{}\"\n{rest}", s.named(sql))).out("o", "s")
    };
    let ok = j(&s, "SELECT id, amt FROM @t WHERE d = $biz_date AND $biz_date > '2026-01-01' ORDER BY id DESC -- newest first", "");
    ok.run().await.unwrap();
    let out = ok.read("o");
    assert_eq!((out.lines().count(), out.lines().nth(1)), (4_001, Some("19998,199.98")));
    assert!(j(&s, "DELETE FROM @t", "").run().await.is_err());
    assert!(j(&s, "SELECT id AS a, id AS a FROM @t", "").error().await.contains("two columns called 'a'"));
    assert!(j(&s, "SELECT id, note FROM @t", "[schema]\nnote = \"int\"").error().await.contains("declares 'note' as int64"));
    let text = j(&s, "SELECT id, amt, d FROM @t WHERE id = 7", "[schema]\nid = \"decimal(12, 1)\"\namt = \"string\"\nd = \"string\"");
    text.run().await.unwrap();
    assert_eq!(text.read("o"), "id,amt,d\n7.0,0.07,2026-12-22\n");
    let whole = s.job().node("s", "source.db", &format!("connection = \"db\"\ntable = \"{}\"", s.named("@t"))).out("o", "s");
    whole.run().await.unwrap();
    assert_eq!(whole.read("o").lines().count(), 20_001);
    assert_eq!(s.rows("SELECT max(id) AS n FROM @t WHERE id = (SELECT count(*) FROM @t)").await.split('.').next(), Some("20000"));
}

#[tokio::test]
#[ignore = "needs a database server"]
async fn names_in_sql_come_from_the_environment() {
    let mut s = server("named").await;
    s.create("@t", "").await;
    s.create("@u", "").await;
    s.sql("INSERT INTO @t (id, note) VALUES (1, 'a'), (2, 'b')").await;
    let job = |s: &Server, schema: &str| {
        let mut j = s.job();
        fs::create_dir_all(j.path().join("params")).unwrap();
        fs::write(j.path().join("params/db.toml"), format!("[dev]\nschema = \"{schema}\"\nprefix = \"{}\"\n", s.table)).unwrap();
        j.sets = "param_sets = [\"db\"]\n".into();
        j.node(
            "s",
            "source.db",
            "connection = \"db\"\nsql = \"SELECT id, note FROM ${env.schema}.${env.prefix}_t WHERE $biz_date > '2026-01-01' ORDER BY id\"\n\
             pre_sql = \"INSERT INTO ${env.schema}.${env.prefix}_u (id, d) VALUES (9, $biz_date)\"",
        )
        .out("o", "s")
    };
    // The schema of the connection, with which the server finds a name without one.
    let own = match s.kind.as_str() {
        "postgres" => "SELECT current_schema() AS n",
        "sqlserver" => "SELECT SCHEMA_NAME() AS n",
        "oracle" => "SELECT SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') AS n FROM dual",
        "db2" => "SELECT RTRIM(CURRENT SCHEMA) AS n FROM sysibm.sysdummy1",
        _ => "SELECT DATABASE() AS n",
    };
    let own = s.rows(own).await;
    let j = job(&s, &own);
    let (ir, _) = j.build().unwrap();
    engine::check_env(j.path(), &ir, "dev").unwrap();
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "id,note\n1,a\n2,b\n");
    assert_eq!(s.rows("SELECT id FROM @u").await, "9");
    let e = job(&s, &format!("{own}.x; DROP TABLE {own}")).error().await;
    assert!(e.contains("${env.schema}") && e.contains("is not a name"), "{e}");
    assert_eq!(s.rows("SELECT id FROM @t ORDER BY id").await, "1 2");
}

#[tokio::test]
#[ignore = "needs a database server"]
async fn rows_that_do_not_fit_are_kept_apart() {
    let mut s = server("reject").await;
    let (small, amount) = match s.kind.as_str() {
        "oracle" => ("NUMBER(4)", "NUMBER(5, 2)"),
        _ => ("smallint", "decimal(5, 2)"),
    };
    let text = match s.kind.as_str() {
        "sqlserver" => "nvarchar(5)",
        "oracle" => "varchar2(5 char)",
        "db2" => "varchar(5 codeunits32)",
        _ => "varchar(5)",
    };
    s.sql(&format!(
        "CREATE TABLE @t (id bigint NOT NULL PRIMARY KEY, n {small}, amt {amount}, code {text} DEFAULT 'none' NOT NULL, \
         a int, b int, note {text} DEFAULT 'new', CHECK (n <> 77))"
    ).replace("bigint", if s.kind == "oracle" { "number(18)" } else { "bigint" })).await;
    s.sql("CREATE UNIQUE INDEX @x ON @t (a, b)").await;
    let columns = "id = \"int?\"\nn = \"int?\"\namt = \"decimal(9, 2)?\"\ncode = \"string?\"\na = \"int?\"\nb = \"int?\"\nnote = \"string?\"";
    let input = |s: &Server, rows: &str| s.job().csv("s", columns, &format!("id,n,amt,code,a,b,note\n{rows}"));
    let rows = "1,1,999.99,中文字五個,1,1,\n2,99999,1000.00,123456,1,2,\n,1,1,x,1,3,\n4,1,1,,1,4,\n5,1,1,x,1,5,\n5,2,1,x,1,6,\n\
                2,3,1,y,1,7,\n8,1,1,x,2,2,\n9,1,1,x,2,2,\n10,1,-999.99,x,,3,\n11,-9999,1,x,3,,ok\n";

    // Without a reader, a bad row stops the run.
    let e = s.sink(input(&s, rows), "w", "@t", "").error().await;
    assert!(e.contains("BAD_TARGET_ROW: 3 rows") && e.contains("row 3: id: is empty"), "{e}");

    let j = s.sink(input(&s, rows), "w", "@t", "").out("bad", "w.reject");
    let run = j.run().await.unwrap();
    let left = "1|1|999.99|中文字五個|NULL 2|3|1.00|y|NULL 10|1|-999.99|x|NULL 11|-9999|1.00|x|ok";
    assert_eq!(s.rows("SELECT id, n, amt, code, note FROM @t ORDER BY id").await, left);
    let bad = j.read("bad");
    let mut lines = bad.lines();
    assert_eq!(lines.next(), Some("id,n,amt,code,a,b,note,_reject_reason"));
    for (at, want) in [
        ("2,99999,1000.00,123456,1,2,,", vec!["n: the number does not fit", "amt: the number does not fit", "code: the text has 6 characters"]),
        (",1,1.00,x,1,3,,", vec!["id: is empty"]),
        ("4,1,1.00,,1,4,,", vec!["code: is empty"]),
        ("5,1,", vec!["id: must be unique"]),
        ("5,2,", vec!["id: must be unique"]),
        ("8,1,", vec!["(a, b): must be unique"]),
        ("9,1,", vec!["(a, b): must be unique"]),
    ] {
        let line = lines.next().unwrap_or_default();
        assert!(line.starts_with(at) && want.iter().all(|w| line.contains(w)), "{line}");
    }
    assert_eq!(lines.next(), None);
    assert_eq!(run.sinks.iter().find(|x| x.stage_id == "w").unwrap().rows, 4);
    assert!(run.warnings.iter().any(|w| w.contains("7 rows")), "{:?}", run.warnings);

    // What only the database can find still undoes everything, also the file of bad rows.
    let again = |s: &Server, rows: &str, how: &str| s.sink(input(s, rows), "w", "@t", how).out("bad", "w.reject");
    for rows in ["20,1,1,x,9,9,\n21,77,1,x,9,8,\n", "20,1,1,x,9,9,\n1,1,1,x,9,8,\n"] {
        let j = again(&s, rows, "");
        let e = j.error().await;
        assert!(e.contains("nothing was changed"), "{e}");
        assert!(!j.path().join("bad.csv").exists());
    }
    assert_eq!(s.rows("SELECT id, n, amt, code, note FROM @t ORDER BY id").await, left);

    // No bad rows: the file is there, without rows. A merge tells rows apart by its key.
    let merge = "mode = \"merge\"\nkeys = [\"id\"]";
    let j = again(&s, "1,2,3,z,1,1,\n", merge);
    j.run().await.unwrap();
    assert_eq!(j.read("bad").lines().count(), 1);
    let j = again(&s, "1,5,3,z,1,1,\n1,6,3,z,1,1,\n,6,3,z,1,1,\n2,7,3,z,1,2,\n", merge);
    j.run().await.unwrap();
    assert_eq!(j.read("bad").lines().count(), 4);
    assert_eq!(s.rows("SELECT id, n FROM @t WHERE id < 3 ORDER BY id").await, "1|2 2|7");

    // Looking at the bad rows writes nothing.
    let j = again(&s, "50,1,1,123456,1,8,\n51,1,1,x,1,9,\n", "");
    let (ir, resolved) = j.build().unwrap();
    for target in ["w.reject", "bad"] {
        let seen = engine::peek_pipeline_stage(&ir, &resolved, &engine::EngineConfig::default(), target, 10).await.unwrap();
        assert_eq!((seen.rows.len(), seen.columns.last().map(String::as_str)), (1, Some("_reject_reason")), "{target}");
    }
    assert_eq!(s.rows("SELECT id FROM @t WHERE id > 49").await, "");

    // Contracts and limits count what was written.
    let counted = |s: &Server, more: &str| {
        let mut j = again(s, "60,1,1,x,1,8,\n61,1,1,123456,1,9,\n", merge);
        j.body += "~~~~toml test\ntype = \"contract\"\non_fail = \"fail_job\"\nid = \"c\"\nassert = \"s.COUNT() == w.COUNT() + w.reject.COUNT()\"\n~~~~\n\n";
        j.body += "~~~~toml test\ntype = \"contract\"\non_fail = \"fail_job\"\nid = \"d\"\nassert = \"w.COUNT() == w.reject.COUNT()\"\n~~~~\n\n";
        j.body = j.body.replace(merge, &format!("{merge}\n{more}"));
        j
    };
    counted(&s, "").run().await.unwrap();
    let e = counted(&s, "[circuit_breaker]\nmax_reject_rate = 0.4").error().await;
    assert!(e.contains("reject"), "{e}");
}

/// The first values just fit the column and the server takes them; the others go to the reject output.
#[tokio::test]
#[ignore = "needs a database server"]
async fn limits_are_those_of_the_server() {
    let mut s = server("limits").await;
    type Case = (&'static str, &'static str, &'static [&'static str], &'static [&'static str]);
    let common: &[Case] = &[
        ("smallint", "int", &["32767", "-32768"], &["32768", "-32769"]),
        ("int", "decimal(12, 0)", &["2147483647", "-2147483648"], &["2147483648", "-2147483649"]),
        ("bigint", "decimal(19, 0)", &["9223372036854775807", "-9223372036854775808"], &["9223372036854775808"]),
        ("decimal(4, 2)", "decimal(9, 1)", &["99.9", "-99.9"], &["100.0", "-100.0"]),
        ("decimal(4, 2)", "int", &["99", "-99"], &["100"]),
    ];
    let own: &[Case] = match s.kind.as_str() {
        "postgres" => &[
            ("varchar(3)", "string", &["中文字", "abc", "😀😀😀"], &["中文字x"]),
            ("char(3)", "string", &["中文字"], &["中文字x"]),
            ("timestamp(3)", "timestamp", &["2026-12-23 10:00:00.123"], &["2026-12-23 10:00:00.1234"]),
            ("timestamp", "timestamp", &["0001-01-01 00:00:00.123456"], &[]),
        ],
        "mysql" | "mariadb" => &[
            ("varchar(3)", "string", &["中文字", "abc", "😀😀😀"], &["中文字x"]),
            ("varchar(3) character set latin1", "string", &["é€x"], &["中", "abcd"]),
            ("varchar(3) character set utf8mb3", "string", &["中文字"], &["😀"]),
            ("tinytext", "string", &["中文"], &["中文字中文字中文字中文字中文字中文字中文字中文字中文字中文字中文字中文字中文字中文字中文字中文字中文字中文字中文字中文字中文字中文字中文字中文字中文字中文字中文字中文字中文字"]),
            ("tinyint", "int", &["127", "-128"], &["128"]),
            ("mediumint unsigned", "int", &["16777215", "0"], &["16777216", "-1"]),
            ("bigint unsigned", "decimal(20, 0)", &["18446744073709551615"], &["18446744073709551616", "-1"]),
            ("decimal(4, 2) unsigned", "decimal(5, 2)", &["99.99"], &["-0.01"]),
            ("datetime(3)", "timestamp", &["9999-12-31 23:59:59.999", "0001-01-01 00:00:00"], &["2026-12-23 10:00:00.1234"]),
            ("timestamp NULL", "timestamp", &["2026-12-23 10:00:00"], &["2026-12-23 10:00:00.5"]),
        ],
        "sqlserver" => &[
            ("nvarchar(3)", "string", &["中文字", "😀x"], &["中文字x", "😀😀"]),
            ("varchar(3) COLLATE Latin1_General_100_CI_AS", "string", &["é€x"], &["中", "abcd"]),
            ("varchar(4) COLLATE Chinese_Taiwan_Stroke_CI_AS", "string", &["中文", "a中b"], &["中文x", "é"]),
            ("varchar(6) COLLATE Latin1_General_100_CI_AS_SC_UTF8", "string", &["中文"], &["中文x"]),
            ("tinyint", "int", &["255", "0"], &["256", "-1"]),
            ("datetime", "timestamp", &["1753-01-01 00:00:00.003"], &["1752-12-31 00:00:00", "2026-12-23 10:00:00.001"]),
            ("smalldatetime", "timestamp", &["2079-06-06 23:59:00"], &["2079-06-07 00:00:00", "2026-12-23 10:00:01"]),
            ("datetime2(3)", "timestamp", &["0001-01-01 00:00:00.123"], &["2026-12-23 10:00:00.1234"]),
        ],
        "oracle" => &[
            ("number(4, 2)", "decimal(9, 1)", &["99.9", "-99.9"], &["100.0", "-100.0"]),
            ("number(4, 2)", "int", &["99", "-99"], &["100"]),
            ("number(2, 5)", "decimal(9, 5)", &["0.00099", "-0.00099"], &["0.00100"]),
            ("integer", "decimal(38, 0)", &["99999999999999999999999999999999999999"], &[]),
            ("varchar2(3)", "string", &["中", "abc"], &["中x", "abcd", "ab~~"]),
            ("varchar2(3 char)", "string", &["中文字", "😀😀😀"], &["中文字x"]),
            ("char(3)", "string", &["中"], &["中x", "ab~~"]),
            ("nvarchar2(3)", "string", &["中文字", "😀x"], &["中文字x", "😀😀"]),
            ("binary_float", "double", &["3.4e38", "NaN"], &["3.5e38"]),
            ("binary_double", "double", &["1.7e308", "NaN", "inf"], &[]),
            ("float", "double", &["9.8e125", "-9.8e125"], &["1e126", "NaN", "inf"]),
            ("date", "timestamp", &["0001-01-01 00:00:00", "9999-12-31 23:59:59"], &["2026-12-23 10:00:00.5"]),
            ("timestamp(3)", "timestamp", &["2026-12-23 10:00:00.123"], &["2026-12-23 10:00:00.1234"]),
            ("timestamp with time zone", "timestamp", &["2026-12-23 10:00:00.123456"], &[]),
        ],
        "db2" => &[
            ("varchar(3)", "string", &["中", "abc"], &["中x", "abcd", "ab~~"]),
            ("varchar(3 codeunits32)", "string", &["中文字", "😀😀😀"], &["中文字x"]),
            ("char(3)", "string", &["中"], &["中x"]),
            ("vargraphic(3)", "string", &["中文字", "😀x"], &["中文字x", "😀😀"]),
            ("clob(6)", "string", &["中文"], &["中文x"]),
            ("decfloat(16)", "decimal(22, 1)", &["1234567890123456.0", "12345678901234560000"], &["12345678901234567.0", "1234567890123456.5"]),
            ("decfloat(34)", "decimal(38, 0)", &["1234567890123456789012345678901234"], &["12345678901234567890123456789012345"]),
            ("real", "double", &["3.4e38"], &["3.5e38", "NaN"]),
            ("double", "double", &["1.7e308"], &["NaN", "inf"]),
            ("date", "date", &["0001-01-01", "9999-12-31"], &[]),
            ("timestamp(3)", "timestamp", &["0001-01-01 00:00:00.123", "9999-12-31 23:59:59.999"], &["2026-12-23 10:00:00.1234"]),
        ],
        _ => return,
    };
    // Oracle has no small integers.
    let common = if s.kind == "oracle" { &[] } else { common };
    for (column, schema, fit, refused) in common.iter().chain(own) {
        s.drop_t().await;
        s.sql(&format!("CREATE TABLE @t (n int, v {column})")).await;
        let rows: String = fit.iter().chain(*refused).enumerate().map(|(i, v)| format!("{i},{v}\n")).collect();
        // A CSV has no floating-point numbers, and would lose blanks at the end: `~`.
        let j = if ["double", "string"].contains(schema) {
            let cast = "sql = \"SELECT n, CAST(REPLACE(v, '~', ' ') AS @) AS v FROM main\"\n[inputs]\nmain = \"csv\"";
            s.job().csv("csv", "n = \"int\"\nv = \"string\"", &format!("n,v\n{rows}")).node("s", "transform.sql", &cast.replace('@', if *schema == "double" { "DOUBLE" } else { "VARCHAR" }))
        } else {
            s.job().csv("s", &format!("n = \"int\"\nv = \"{schema}\""), &format!("n,v\n{rows}"))
        };
        let j = s.sink(j, "w", "@t", "").out("bad", "w.reject");
        j.run().await.unwrap_or_else(|e| panic!("{column}: {e:#}"));
        let bad: Vec<String> = j.read("bad").lines().skip(1).map(|l| l.split(',').next().unwrap().to_string()).collect();
        let want: Vec<String> = (fit.len()..fit.len() + refused.len()).map(|i| i.to_string()).collect();
        assert_eq!(bad, want, "{column} {}", j.read("bad"));
        if *schema == "string" {
            assert_eq!(s.rows("SELECT v FROM @t ORDER BY n").await, fit.join(" "), "{column}");
        }
    }

    // Rows with an empty column in a unique key.
    s.drop_t().await;
    s.sql("CREATE TABLE @t (n int, v int)").await;
    s.sql("CREATE UNIQUE INDEX @x ON @t (n, v)").await;
    let j = s.job().csv("s", "n = \"int?\"\nv = \"int?\"", "n,v\n1,\n1,\n2,2\n");
    let j = s.sink(j, "w", "@t", "").out("bad", "w.reject");
    j.run().await.unwrap();
    let bad = if ["sqlserver", "oracle", "db2"].contains(&s.kind.as_str()) { 2 } else { 0 };
    assert_eq!(j.read("bad").lines().count(), 1 + bad);

    if s.kind == "db2" {
        // Rows without any key may then repeat; others may not.
        s.sql("DROP INDEX @x").await;
        s.sql("CREATE UNIQUE INDEX @x ON @t (n, v) EXCLUDE NULL KEYS").await;
        let j = s.job().csv("s", "n = \"int?\"\nv = \"int?\"", "n,v\n,\n,\n3,\n3,\n");
        let j = s.sink(j, "w", "@t", "").out("bad", "w.reject");
        j.run().await.unwrap();
        assert_eq!(j.read("bad").lines().skip(1).filter(|l| l.starts_with("3,")).count(), 2);
        assert_eq!(j.read("bad").lines().count(), 3);
    }
    if s.kind == "oracle" {
        // An empty text is NULL: in a key, and where a value is needed.
        s.drop_t().await;
        s.sql("CREATE TABLE @t (id varchar2(9) NOT NULL, note varchar2(9))").await;
        s.sql("CREATE UNIQUE INDEX @x ON @t (id, note)").await;
        let j = s.sink(s.texts("a,-\na,-\n-,x\nb,-\na,x"), "w", "@t", "").out("bad", "w.reject");
        j.run().await.unwrap();
        assert_eq!(j.read("bad").matches("(id, note): must be unique").count(), 2, "{}", j.read("bad"));
        assert_eq!(j.read("bad").matches("id: is empty").count(), 1, "{}", j.read("bad"));
        assert_eq!(s.rows("SELECT id, note FROM @t ORDER BY id").await, "a|x b|NULL");
    }

    // An empty value stays empty where the column has a default.
    s.drop_t().await;
    s.sql("CREATE TABLE @t (n int, v int DEFAULT 5)").await;
    s.sink(s.job().csv("s", "n = \"int?\"\nv = \"int?\"", "n,v\n1,\n"), "w", "@t", "").run().await.unwrap();
    assert_eq!(s.rows("SELECT * FROM @t").await, "1|NULL");
}

/// Copy a table and compare: `create` has the columns, `rows` the values of two rows.
async fn round_trip(s: &mut Server, create: &str, rows: [&str; 2], schema: &str) -> String {
    s.sql(&format!("CREATE TABLE @src ({create})")).await;
    s.sql(&format!("CREATE TABLE @t ({create})")).await;
    for r in rows {
        s.sql(&format!("INSERT INTO @src VALUES ({r})")).await;
    }
    let source = format!("connection = \"db\"\ntable = \"{}\"\n[schema]\n{schema}", s.named("@src"));
    let j = |s: &Server| s.job().node("s", "source.db", &source).out("o", "s");
    let first = s.sink(j(s), "w", "@t", "");
    first.run().await.unwrap();
    let all = s.rows("SELECT * FROM @src ORDER BY id").await;
    assert_eq!(s.rows("SELECT * FROM @t ORDER BY id").await, all);
    // Merged into rows that all differ, then into the same ones.
    s.sql("CREATE UNIQUE INDEX @i ON @t (id)").await;
    let merge = "mode = \"merge\"\nkeys = [\"id\"]";
    s.sql("UPDATE @t SET v = 'other', c = NULL").await;
    for _ in 0..2 {
        s.sink(j(s), "w", "@t", merge).run().await.unwrap();
        assert_eq!(s.rows("SELECT * FROM @t ORDER BY id").await, all);
    }
    first.read("o")
}

#[tokio::test]
#[ignore = "needs an Oracle server"]
async fn oracle_types_survive_a_round_trip() {
    let mut s = server("oracletypes").await;
    if s.kind != "oracle" {
        return;
    }
    let long = "TO_CLOB(RPAD('中', 6000, '文')) || TO_CLOB(RPAD('x', 32000, 'y'))";
    let columns = "id varchar2(9) NOT NULL, i number(9), big number(38), n number(30,4), open number, small number(2,5), \
                   whole integer, f binary_double, f4 binary_float, b number(1), d date, dt date, ts timestamp(6), tz timestamp with time zone, \
                   lz timestamp with local time zone, c char(5), nc nchar(3), v varchar2(40), nv nvarchar2(9), l clob";
    let full = format!(
        "'k1', -1, 99999999999999999999999999999999999999, -12345678.9012, 0.5, 0.00012, 7, 0.1, 0.5, 1, DATE '1969-12-31', \
         TO_DATE('2026-12-23 10:00:01', 'YYYY-MM-DD HH24:MI:SS'), TIMESTAMP '9999-12-31 23:59:59.123456', TIMESTAMP '2026-12-23 10:00:00 +00:00', \
         TIMESTAMP '2026-12-23 10:00:00 +00:00', 'ab', '中', 'x''\\', '文', {long}"
    );
    let none = format!("'k2'{}", ", NULL".repeat(19));
    let out = round_trip(&mut s, columns, [&full, &none], "b = \"bool?\"\nd = \"date?\"\nwhole = \"int?\"\nopen = \"decimal(9,1)?\"").await;
    let want = "k1,-1,99999999999999999999999999999999999999,-12345678.9012,0.5,0.00012,7,0.1,0.5,true,1969-12-31,2026-12-23T10:00:01,\
                9999-12-31T23:59:59.123456,2026-12-23T18:00:00,2026-12-23T18:00:00,ab,中,x'\\,文,中文文";
    assert!(out.contains(want), "{out}");

    assert_eq!(s.rows("SELECT CAST(12345 AS NUMBER(5, -2)) AS n FROM dual").await, "12300");

    // Oracle stores an empty text as NULL: reported, and refused as a key.
    s.sql("CREATE TABLE @u (id varchar2(9) PRIMARY KEY, ts date, note char(5))").await;
    let texts = |s: &Server, rows: &str| s.texts(rows);
    let m = method(&s.sink(texts(&s, "a,-\nb,x"), "w", "@u", "").run().await.unwrap());
    assert!(m.contains("1 empty texts became NULL"), "{m}");
    let e = s.sink(texts(&s, "-,x"), "w", "@u", "mode = \"merge\"\nkeys = [\"id\"]").error().await;
    assert!(e.contains("row 1: id: is empty"), "{e}");
    let time = s.job().csv("s", "id = \"string\"\nts = \"timestamp\"", "id,ts\nz,2026-12-23 10:00:00.5\n");
    let e = s.sink(time, "w", "@u", "").error().await;
    assert!(e.contains("would round"), "{e}");

    // Keys in CHAR columns, which are filled up with blanks.
    s.sql("CREATE UNIQUE INDEX @n ON @u (note)").await;
    let by_note = "mode = \"merge\"\nkeys = [\"note\"]";
    s.sink(texts(&s, "c,x\nd,y"), "w", "@u", by_note).run().await.unwrap();
    assert_eq!(s.rows("SELECT id, note FROM @u ORDER BY id").await, "a|NULL c|x d|y");
    let e = s.sink(texts(&s, "e,x~"), "w", "@u", by_note).error().await;
    assert!(e.contains("trim"), "{e}");

    s.sql("CREATE OR REPLACE SYNONYM @syn FOR @u").await;
    s.sink(texts(&s, "s,s"), "w", "@syn", "pre_sql = \"BEGIN DELETE FROM @u; END;\"").run().await.unwrap();
    assert_eq!(s.rows("SELECT id FROM @u").await, "s");
    s.sql("CREATE OR REPLACE VIEW @v AS SELECT * FROM @u").await;
    assert!(s.sink(texts(&s, "s,s"), "w", "@v", "").error().await.contains("is a view"));
}

#[tokio::test]
#[ignore = "needs a Db2 server"]
async fn db2_types_survive_a_round_trip() {
    let mut s = server("db2types").await;
    if s.kind != "db2" {
        return;
    }
    let columns = "id varchar(9) NOT NULL, i2 smallint, i4 integer, i8 bigint, n decimal(31,4), x decfloat, f double, f4 real, b boolean, sb smallint, \
                   d date, ts timestamp(6), t time, c char(5), g vargraphic(9), v varchar(40), l clob(1M)";
    let long = "CLOB(REPEAT('中', 6000)) || CLOB(REPEAT('x', 32000))";
    let full = format!(
        "'k1', -1, -2, -9223372036854775808, -123456789012345678901234567.8901, 0.5, 0.1, 0.5, true, 1, '1969-12-31', \
         '9999-12-31-23.59.59.123456', '10:00:01', 'ab', '中文', 'x''\\', {long}"
    );
    let none = format!("'k2'{}", ", NULL".repeat(16));
    let out = round_trip(&mut s, columns, [&full, &none], "sb = \"bool?\"\nx = \"decimal(9,1)?\"").await;
    let want = "k1,-1,-2,-9223372036854775808,-123456789012345678901234567.8901,0.5,0.1,0.5,true,true,1969-12-31,\
                9999-12-31T23:59:59.123456,10:00:01,ab,中文,x'\\,中中中";
    assert!(out.contains(want), "{out}");

    s.sql("CREATE TABLE @u (id varchar(9) NOT NULL PRIMARY KEY, ts timestamp(0), note varchar(20))").await;
    let texts = |s: &Server, rows: &str| s.texts(rows);
    let merge = "mode = \"merge\"\nkeys = [\"id\"]";
    s.sink(texts(&s, "a,-\nb,x"), "w", "@u", "").run().await.unwrap();
    s.sink(texts(&s, "b,x~\nc,-"), "w", "@u", merge).run().await.unwrap();
    assert_eq!(s.rows("SELECT id, LENGTH(note) AS n FROM @u ORDER BY id").await, "a|0 b|2 c|0", "'' is not NULL, and a blank counts");
    let e = s.sink(texts(&s, "a~,x"), "w", "@u", merge).error().await;
    assert!(e.contains("ends with a blank"), "{e}");
    let time = s.job().csv("s", "id = \"string\"\nts = \"timestamp\"", "id,ts\nz,2026-12-23 10:00:00.5\n");
    assert!(s.sink(time, "w", "@u", "").error().await.contains("would round"));

    s.sql("CREATE OR REPLACE ALIAS @syn FOR @u").await;
    s.sink(texts(&s, "s,s"), "w", "@syn", "mode = \"truncate\"").run().await.unwrap();
    assert_eq!(s.rows("SELECT id FROM @u").await, "s");
    s.sql("CREATE OR REPLACE VIEW @v AS SELECT * FROM @u").await;
    assert!(s.sink(texts(&s, "s,s"), "w", "@v", "").error().await.contains("is a view"));
}

#[tokio::test]
#[ignore = "needs a MySQL or MariaDB server"]
async fn mysql_types_survive_a_round_trip() {
    let mut s = server("types").await;
    if !["mysql", "mariadb"].contains(&s.kind.as_str()) {
        return;
    }
    s.sql("CREATE TABLE @src (i1 tinyint, i4 int unsigned, i8 bigint, u8 bigint unsigned, n decimal(30,4), f double, b tinyint(1), d date, ts datetime(6), tz timestamp NULL, c char(5), v varchar(9), j json, h time, y year, e enum('a','b'))").await;
    s.sql("INSERT INTO @src VALUES (-1, 4000000000, -3, 18446744073709551615, -12345678.9012, 0.5, 1, '1969-12-31', '2026-12-23 10:00:00.123456', '2026-12-23 10:00:00', 'ab', 'x''\\\\', '{\"a\": 1}', '10:00:01', 2026, 'b'), (null, null, null, null, 0.0001, null, null, null, null, null, null, null, null, null, null, null)").await;
    s.sql("CREATE TABLE @t LIKE @src").await;
    let j = s.job().node("s", "source.db", &format!("connection = \"db\"\ntable = \"{}\"\n[schema]\nb = \"bool?\"", s.named("@src"))).out("o", "s");
    let j = s.sink(j, "w", "@t", "");
    let (_, _) = j.build().unwrap();
    j.run().await.unwrap();
    let out = j.read("o");
    assert!(
        out.contains("-1,4000000000,-3,18446744073709551615,-12345678.9012,0.5,true,1969-12-31,2026-12-23T10:00:00.123456,2026-12-23T10:00:00,ab,x'\\,"),
        "{out}"
    );
    assert_eq!(s.rows("SELECT * FROM @t").await, s.rows("SELECT * FROM @src").await);

    s.sql("CREATE TABLE @u (ts datetime(3))").await;
    let e = s.sink(s.job().csv("s", "ts = \"timestamp\"", "ts\n2026-12-23 10:00:00.1234\n"), "w", "@u", "").error().await;
    assert!(e.contains("would round"), "{e}");
}

#[tokio::test]
#[ignore = "needs a SQL Server"]
async fn sql_server_types_survive_a_round_trip() {
    let mut s = server("mstypes").await;
    if s.kind != "sqlserver" {
        return;
    }
    s.sql("CREATE TABLE @src (i1 tinyint, i2 smallint, i4 int, i8 bigint, n decimal(38,4), m money, sm smallmoney, f float, r real, b bit, d date, dt datetime, sd smalldatetime, d2 datetime2(6), dz datetimeoffset(3), t time(3), c char(5), v varchar(9) COLLATE Latin1_General_100_CI_AS, nc nchar(3), nv nvarchar(max), tx text COLLATE Latin1_General_100_CI_AS, u uniqueidentifier, x xml)").await;
    s.sql("INSERT INTO @src VALUES (255, -2, 2147483647, -9223372036854775808, -1234567890123456789012345678901234.5678, -900000000000.1234, 214748.3647, 0.1, 0.5, 1, '0001-01-01', '1753-01-01 23:59:59.997', '2079-06-06 23:59', '1969-12-31 23:59:59.999999', '2026-12-23 10:00:00.123 +00:00', '23:59:59.120', 'ab', 'é''\\', N'中', N'中文 😀 ', 'x', '6F9619FF-8B86-D011-B42D-00C04FC964FF', N'<a>中</a>'), (0, null, 0, 0, 0, 0.0001, null, null, null, 0, null, '2026-01-01 00:00:00.003', null, null, null, null, null, '', null, '', null, null, null)").await;
    s.sql("SELECT * INTO @t FROM @src WHERE 1 = 0").await;
    s.sql("ALTER TABLE @t ALTER COLUMN i4 int NOT NULL").await;
    s.sql("ALTER TABLE @t ADD PRIMARY KEY (i4)").await;
    let j = s.job().node("s", "source.db", &format!("connection = \"db\"\ntable = \"{}\"", s.named("@src"))).out("o", "s");
    let j = s.sink(j, "w", "@t", "");
    let m = method(&j.run().await.unwrap());
    assert_eq!(m, "BULK INSERT + INSERT");
    let out = j.read("o");
    for part in [
        "255,-2,2147483647,-9223372036854775808,-1234567890123456789012345678901234.5678,-900000000000.1234,214748.3647,0.1,0.5,true,0001-01-01,1753-01-01T23:59:59.997,2079-06-06T23:59:00,1969-12-31T23:59:59.999999",
        // In the pipeline's time zone.
        "2026-12-23T18:00:00.123,23:59:59.12",
        "ab,é'\\,中,中文 😀 ,x,6f9619ff-8b86-d011-b42d-00c04fc964ff,<a>中</a>",
        "2026-01-01T00:00:00.003",
    ] {
        assert!(out.contains(part), "{part}\n{out}");
    }
    // Compared by the server itself, byte for byte.
    let same = "SELECT i1, i2, i4, i8, n, m, sm, f, r, b, d, dt, sd, d2, CAST(dz AS datetime2(7)) dz, t, CAST(c AS varbinary) c, CAST(v AS varbinary) v, CAST(nc AS varbinary) nc, CAST(nv AS varbinary(max)) nv, CAST(tx AS varchar(max)) tx, u, CAST(x AS nvarchar(max)) x";
    let left = s.rows(&format!("SELECT COUNT(*) n FROM ({same} FROM @src EXCEPT {same} FROM (SELECT * FROM @t) y) z").replace("CAST(dz AS datetime2(7))", "CAST(SWITCHOFFSET(dz, 0) AS datetime2(7))")).await;
    assert_eq!(left, "0");

    // A merge of the same data finds nothing to change.
    s.sql("CREATE TABLE @u (n int)").await;
    s.sql("CREATE TRIGGER @tr2 ON @t AFTER UPDATE AS INSERT INTO @u SELECT i4 FROM inserted").await;
    let j = s.job().node("s", "source.db", &format!("connection = \"db\"\ntable = \"{}\"", s.named("@src")));
    s.sink(j, "w", "@t", "mode = \"merge\"\nkeys = [\"i4\"]").run().await.unwrap();
    assert_eq!(s.rows("SELECT COUNT(*) n FROM @u").await, "0");
}

#[tokio::test]
#[ignore = "needs a SQL Server"]
async fn sql_server_refuses_what_it_would_change() {
    let mut s = server("msrefuse").await;
    if s.kind != "sqlserver" {
        return;
    }
    for (column, schema, value, says) in [
        ("datetime", "timestamp", "2026-12-23 10:00:00.124", "decimals of a second"),
        ("datetime2(3)", "timestamp", "2026-12-23 10:00:00.1234", "decimals of a second"),
        ("smalldatetime", "timestamp", "2026-12-23 10:00:01", "decimals of a second"),
        ("datetime", "timestamp", "1700-01-01 00:00:00", "outside the range"),
        ("tinyint", "int", "256", "does not fit tinyint"),
        ("decimal(4,2)", "decimal(9, 2)", "100.00", "does not fit decimal(4, 2)"),
        ("smallmoney", "decimal(9, 2)", "300000.00", "value"),
        ("nvarchar(2)", "string", "中文字", "3 characters, but nvarchar(2) holds 2"),
        ("varchar(2)", "string", "abc", "3 bytes, but varchar(2) holds 2"),
        ("varchar(9) COLLATE Latin1_General_100_CI_AS", "string", "中文", "character set"),
        ("uniqueidentifier", "string", "zz", "does not fit uniqueidentifier"),
        ("int CHECK (v < 5)", "int", "6", "CHECK constraint"),
        ("varbinary(9)", "string", "zz", "cannot be loaded"),
    ] {
        s.drop_t().await;
        s.sql(&format!("CREATE TABLE @t (v {column})")).await;
        let e = s.sink(s.job().csv("s", &format!("v = \"{schema}\""), &format!("v\n{value}\n")), "w", "@t", "").error().await;
        assert!(e.contains(says), "{column}: {e}");
        assert_eq!(s.rows("SELECT COUNT(*) n FROM @t").await, "0", "{column}");
    }
    s.sql("CREATE TABLE @src (m money)").await;
    s.sql("INSERT INTO @src VALUES (922337203685477.5807)").await;
    let q = BoundSql { sql: s.named("SELECT m FROM @src"), values: Vec::new() };
    let e = s.db.read_query(&q, &[], false, |_| Ok(())).await.unwrap_err();
    assert!(format!("{e:#}").contains("too large to read as money"), "{e:#}");
}

#[tokio::test]
#[ignore = "needs a SQL Server"]
async fn sql_server_merge_minds_case_identity_and_triggers() {
    let mut s = server("msmerge").await;
    if s.kind != "sqlserver" {
        return;
    }
    let settings = "mode = \"merge\"\nkeys = [\"k\"]";
    let input = |s: &Server, rows: &str| s.job().csv("s", "note = \"string?\"\nk = \"string\"", &format!("note,k\n{rows}\n"));
    // `twice` and `at` are filled in by the server, `n` counts by itself, and the input's columns come in another order.
    s.sql("CREATE TABLE @t (n int IDENTITY, k varchar(9) COLLATE Latin1_General_100_CI_AS NOT NULL UNIQUE, twice AS k + k, note nvarchar(9), at rowversion)").await;
    s.sql("CREATE TABLE @u (k varchar(9), note nvarchar(9))").await;
    s.sql("CREATE TRIGGER @tr ON @t AFTER INSERT, UPDATE AS INSERT INTO @u SELECT k, note FROM inserted").await;
    s.sql("INSERT INTO @t (k, note) VALUES ('a', 'x'), ('b', 'same'), ('c', null)").await;
    s.sql("DELETE FROM @u").await;
    let j = s.sink(input(&s, "X,a\nsame,b\n\"\",c\nnew,d"), "w", "@t", settings);
    j.run().await.unwrap();
    let all = "SELECT n, k, twice, note FROM @t ORDER BY n";
    let c = s.rows("SELECT CASE WHEN note IS NULL THEN 'null' ELSE 'empty' END v FROM @t WHERE k = 'c'").await;
    let changed = if c == "null" { "X new" } else { "X  new" };
    assert_eq!(s.rows("SELECT note FROM @u ORDER BY k").await, changed, "only rows that differ are touched");
    let once = s.rows(all).await;
    assert!(once.starts_with("1|a|aa|X 2|b|bb|same 3|c|cc|"), "{once}");
    j.run().await.unwrap();
    assert_eq!(s.rows(all).await, once);

    let e = s.sink(input(&s, "1,e\n2,E"), "w", "@t", settings).error().await;
    assert!(e.contains("DUPLICATE_KEYS"), "{e}");
    // Text in another character set is compared character by character.
    s.sql("CREATE TABLE @src (k varchar(9) PRIMARY KEY, note varchar(9) COLLATE Chinese_Taiwan_Stroke_CI_AS)").await;
    for (note, stored) in [("中", "1|中"), ("文", "1|文")] {
        s.sink(input(&s, &format!("{note},1")), "w", "@src", settings).run().await.unwrap();
        assert_eq!(s.rows("SELECT k, note FROM @src").await, stored);
    }
    // A plain insert fires the trigger too, and its rows are not counted as loaded.
    let r = s.sink(input(&s, "1,f\n2,g"), "w", "@t", "").run().await.unwrap();
    assert_eq!(r.sinks[0].rows, 2);

    s.sql("DROP TRIGGER @tr").await;
    // Given values for the identity column are kept.
    let ids = |s: &Server| s.job().csv("s", "n = \"int\"\nk = \"string\"", "n,k\n50,h\n");
    s.sink(ids(&s), "w", "@t", "").run().await.unwrap();
    assert_eq!(s.rows("SELECT n FROM @t WHERE k = 'h'").await, "50");
    s.sql("ALTER TABLE @t ADD PRIMARY KEY (n)").await;
    s.sink(ids(&s), "w", "@t", "mode = \"merge\"\nkeys = [\"n\"]").run().await.unwrap();
    // A table others refer to cannot be truncated, only emptied row by row.
    s.sql("CREATE TABLE @child (n int REFERENCES @t (n))").await;
    let m = method(&s.sink(ids(&s), "w", "@t", "mode = \"truncate\"").run().await.unwrap());
    // `k` has another collation than the database, so it takes a detour.
    assert_eq!(m, "DELETE + BULK INSERT + INSERT");
    assert_eq!(s.rows("SELECT n, k FROM @t").await, "50|h");
}

#[tokio::test]
#[ignore = "needs a database server"]
async fn sql_before_and_after_is_one_transaction_with_the_data() {
    let mut s = server("steps").await;
    s.create("@t", "").await;
    s.create("@src", "").await;
    let log = if s.kind == "sqlserver" { "nvarchar(40)" } else { "varchar(40)" };
    s.sql(&format!("CREATE TABLE @u (what {log}, n {})", if s.kind == "oracle" { "number(19)" } else { "bigint" })).await;
    s.sql("INSERT INTO @src (id, note) VALUES (1, 'a'), (2, 'b')").await;
    // An exec.db first, then a source that sees what it did, two tables, and one more exec.db.
    let pipeline = |s: &Server| {
        let exec = |j: Job, id: &str, rest: &str| j.node(id, "exec.db", &format!("connection = \"db\"\n{}", s.named(rest)));
        let j = exec(s.job(), "prep", "sql = [\"INSERT INTO @src (id, d) VALUES (3, $biz_date)\", \"INSERT INTO @u VALUES ('prep', 1)\"]");
        let source = "connection = \"db\"\nsql = \"SELECT id, d, note FROM @src ORDER BY id\"\nafter = [\"prep\"]\n\
                      pre_sql = \"INSERT INTO @src (id, note) VALUES (4, 'pre')\"\npost_sql = \"UPDATE @src SET note = 'done' WHERE d = $biz_date\"";
        let j = j.node("s", "source.db", &s.named(source)).out("o", "s");
        let j = s.sink(j, "w", "@t", "pre_sql = \"INSERT INTO @t (id) VALUES (8)\"\npost_sql = \"DELETE FROM @t WHERE id = 8\"");
        exec(j, "end", "sql = \"INSERT INTO @u SELECT 'end', COUNT(*) FROM @t\"\nafter = [\"w\"]")
    };

    // A preview runs what comes before the source, and undoes it.
    let j = pipeline(&s);
    let (ir, resolved) = j.build().unwrap();
    let seen = engine::peek_pipeline_stage(&ir, &resolved, &Default::default(), "s", 10).await.unwrap();
    assert_eq!(seen.total_rows, 4);
    assert_eq!(s.rows("SELECT COUNT(*) n FROM @src").await, "2");

    // A contract that does not hold, and a last step that fails.
    let mut j = pipeline(&s);
    j.body += "~~~~toml test\nid = \"c\"\ntype = \"contract\"\nassert = \"s.COUNT() == w.COUNT() + o.COUNT()\"\non_fail = \"fail_job\"\n~~~~\n";
    assert!(j.error().await.contains("RECONCILIATION_CONTRACT_FAILED"));
    let j = pipeline(&s).node("bad", "exec.db", &s.named("connection = \"db\"\nsql = \"DELETE FROM @missing\"\nafter = [\"end\"]"));
    let e = j.error().await;
    assert!(e.contains("stage 'bad' (nothing was changed)"), "{e}");
    assert!(!j.path().join("o.csv").exists());
    assert_eq!(s.rows("SELECT COUNT(*) n FROM @src").await, "2");
    assert_eq!(s.rows("SELECT COUNT(*) n FROM @t").await, "0");
    assert_eq!(s.rows("SELECT COUNT(*) n FROM @u").await, "0");

    let r = pipeline(&s).run().await.unwrap();
    assert!(r.warnings.is_empty(), "{:?}", r.warnings);
    assert_eq!(s.rows("SELECT id, note FROM @t ORDER BY id").await, "1|a 2|b 3|NULL 4|pre");
    assert_eq!(s.rows("SELECT what, n FROM @u ORDER BY n").await, "prep|1 end|4");
    assert_eq!(s.rows("SELECT id, note FROM @src ORDER BY id").await, "1|a 2|b 3|done 4|pre");

    let e = s.job().node("x", "exec.db", "connection = \"db\"\nsql = \"COMMIT\"").error().await;
    assert!(e.contains("leave COMMIT"), "{e}");
}

#[tokio::test]
#[ignore = "needs a database server"]
async fn temporary_tables_and_procedures() {
    let mut s = server("temp").await;
    s.create("@t", "").await;
    s.sql("INSERT INTO @t (id, amt, note) VALUES (1, 1.25, 'a'), (2, 2, 'b')").await;
    let (temp, make) = match s.kind.as_str() {
        "sqlserver" => ("#cp_x", "SELECT * INTO #cp_x FROM @t WHERE id > 1"),
        "oracle" => ("ora$ptt_x", "CREATE PRIVATE TEMPORARY TABLE ora$ptt_x ON COMMIT DROP DEFINITION AS SELECT * FROM @t WHERE id > 1"),
        "db2" => (
            "session.cp_x",
            "DECLARE GLOBAL TEMPORARY TABLE cp_x AS (SELECT * FROM @t) DEFINITION ONLY; INSERT INTO session.cp_x SELECT * FROM @t WHERE id > 1",
        ),
        _ => ("cp_x", "CREATE TEMPORARY TABLE cp_x AS SELECT * FROM @t WHERE id > 1"),
    };
    let source = format!("connection = \"db\"\npre_sql = \"{make}\"\nsql = \"SELECT id, amt, note FROM {temp} WHERE amt < 9 ORDER BY id\"");
    let j = s.job().node("s", "source.db", &s.named(&source)).out("o", "s");
    let r = j.run().await.unwrap();
    assert!(r.warnings.is_empty(), "{:?}", r.warnings);
    assert_eq!(j.read("o"), "id,amt,note\n2,2.00,b\n");

    let _ = s.db.execute("DROP PROCEDURE cp_add").await;
    let (make, call) = match s.kind.as_str() {
        "postgres" => ("CREATE OR REPLACE PROCEDURE cp_add(d date) LANGUAGE sql AS 'INSERT INTO @t (id, d) VALUES (7, d)'", "CALL cp_add($biz_date)"),
        "sqlserver" => ("CREATE PROCEDURE cp_add @d date AS BEGIN SELECT 1 a; PRINT 'x'; INSERT INTO @t (id, d) VALUES (7, @d) END", "DECLARE @d date = $biz_date; EXEC cp_add @d"),
        "oracle" => ("CREATE OR REPLACE PROCEDURE cp_add(d date) AS BEGIN INSERT INTO @t (id, d) VALUES (7, d); END;", "BEGIN cp_add($biz_date); END;"),
        "db2" => ("CREATE OR REPLACE PROCEDURE cp_add(IN d date) BEGIN INSERT INTO @t (id, d) VALUES (7, d); END", "CALL cp_add($biz_date)"),
        _ => ("CREATE PROCEDURE cp_add(d date) BEGIN SELECT 1 a; INSERT INTO @t (id, d) VALUES (7, d); END", "CALL cp_add($biz_date)"),
    };
    let make = s.named(make).replace("cp_temp_d", "@d"); // Its parameter is not a table.
    s.make(&make).await;
    if s.commits() {
        s.db.execute("COMMIT").await.unwrap();
    }
    let r = s.job().node("x", "exec.db", &format!("connection = \"db\"\nsql = \"{call}\"")).run().await.unwrap();
    assert!(r.warnings.is_empty(), "{:?}", r.warnings);
    assert_eq!(s.rows("SELECT d FROM @t WHERE id = 7").await, "2026-12-23");
    s.sql("DROP PROCEDURE cp_add").await;
}

#[tokio::test]
#[ignore = "needs a database server"]
async fn changes_that_cannot_be_undone_are_announced() {
    let mut s = server("ddl").await;
    s.create("@t", "").await;
    s.sql("INSERT INTO @t (id) VALUES (1)").await;
    let undoable = !["mysql", "mariadb", "oracle", "db2"].contains(&s.kind.as_str());
    let now = if s.kind == "db2" { " IMMEDIATE" } else { "" };
    let empty = |s: &Server| s.job().node("x", "exec.db", &s.named(&format!("connection = \"db\"\nsql = \"/* all */ TRUNCATE TABLE @t{now}\"")));
    let e = empty(&s).node("y", "exec.db", "connection = \"db\"\nsql = \"DELETE FROM cp_none\"\nafter = [\"x\"]").error().await;
    assert_eq!(e.contains("cannot be undone"), !undoable, "{e}");
    assert_eq!(s.rows("SELECT COUNT(*) n FROM @t").await, if undoable { "1" } else { "0" });
    assert_eq!(empty(&s).run().await.unwrap().warnings.iter().filter(|w| w.contains("permanent")).count(), !undoable as usize);
    assert_eq!(s.rows("SELECT COUNT(*) n FROM @t").await, "0");

    // What follows is a transaction again.
    let j = empty(&s).node("s", "source.db", &s.named("connection = \"db\"\ntable = \"@t\"\nafter = [\"x\"]"));
    let j = s.sink(j, "w", "@t", "pre_sql = \"INSERT INTO @t (id) VALUES (5)\"\npost_sql = \"DELETE FROM cp_none\"");
    j.error().await;
    assert_eq!(s.rows("SELECT COUNT(*) n FROM @t").await, "0");

    if !undoable {
        let j = s.job().node("s", "source.db", &s.named(&format!("connection = \"db\"\ntable = \"@t\"\npre_sql = \"TRUNCATE TABLE @t{now}\"")));
        let (ir, resolved) = j.build().unwrap();
        let e = engine::peek_pipeline_stage(&ir, &resolved, &Default::default(), "s", 10).await.unwrap_err();
        assert!(format!("{e:#}").contains("no preview"), "{e:#}");
    }
}

/// What a change capture says is deleted goes, and the rest is merged, in one transaction.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a database server"]
async fn cancelled_rows_are_deleted_while_the_others_are_merged() {
    let mut s = server("gone").await;
    let (int, text) = match s.kind.as_str() {
        "oracle" => ("number(19)", "varchar2(20)"),
        _ => ("bigint", "varchar(20)"),
    };
    s.sql(&format!("CREATE TABLE @t (branch {text} NOT NULL, id {int} NOT NULL, note {text} NOT NULL, other {int}, PRIMARY KEY (branch, id))")).await;
    for row in ["'A', 1, 'old', 7", "'A', 2, 'gone', 7", "'B', 2, 'stays', 7", "'B', 3, 'gone', 7"] {
        s.sql(&format!("INSERT INTO @t VALUES ({row})")).await;
    }
    let schema = "branch = \"string\"\nid = \"int\"\nnote = \"string?\"";
    let day = |s: &Server, today: &str| {
        s.job()
            .csv("old", schema, "branch,id,note\nA,1,old\nA,2,gone\nB,3,gone\nB,9,never there\n")
            .csv("new", schema, today)
            .node("s", "transform.change_capture", "before = \"old\"\nafter = \"new\"\nkeys = [\"branch\", \"id\"]")
    };
    let when = "mode = \"merge\"\ndelete_when = \"change_type = 'delete'\"";
    let all = "SELECT branch, id, note, other FROM @t ORDER BY branch, id";
    let before = s.rows(all).await;

    // A row that does not fit: nothing is deleted either.
    let bad = "branch,id,note\nA,1,new\nC,1,far too long for the column\n";
    let j = day(&s, bad);
    assert!(s.sink(j, "o", "@t", when).run().await.is_err());
    assert_eq!(s.rows(all).await, before);

    let good = "branch,id,note\nA,1,new\nC,1,first\n";
    for deleted in [2, 0] {
        let j = day(&s, good);
        let done = s.sink(j, "o", "@t", when).run().await.unwrap();
        assert!(method(&done).starts_with(&format!("{deleted} rows deleted, ")), "{}", method(&done));
        assert_eq!(done.sinks[0].rows, 5);
        assert_eq!(s.rows(all).await, "A|1|new|7 B|2|stays|7 C|1|first|NULL");
    }

    // With the rows that do not fit on their way out, contracts still count every row.
    let j = day(&s, bad);
    let mut j = s.sink(j, "o", "@t", when).out("bad", "o.reject");
    j.body += "~~~~toml test\ntype = \"contract\"\non_fail = \"fail_job\"\nid = \"c\"\nassert = \"s.COUNT() == o.COUNT() + o.reject.COUNT()\"\n~~~~\n\n";
    let done = j.run().await.unwrap();
    assert_eq!(done.sinks.iter().find(|s| s.stage_id == "bad").unwrap().rows, 1);

    // One row says delete and another one keep.
    let twice = s.job().csv("s", "branch = \"string\"\nid = \"int\"\nnote = \"string\"\nx = \"string\"", "branch,id,note,x\nA,1,a,D\nA,1,b,U\n");
    let e = s.sink(twice, "o", "@t", "mode = \"merge\"\ndelete_when = \"x = 'D'\"").run().await.unwrap_err();
    assert!(format!("{e:#}").contains("DUPLICATE_KEYS"), "{e:#}");
    // A parameter in the condition, and a column of the table in it, which is still written.
    let j = s.job().csv("s", "branch = \"string\"\nid = \"int\"\nnote = \"string\"\nend = \"date?\"", "branch,id,note,end\nC,1,kept,2026-12-24\nA,1,over,2026-12-22\nA,5,x,\n");
    s.sink(j, "o", "@t", "mode = \"merge\"\ndelete_when = \"end < $biz_date OR note = 'x'\"").run().await.unwrap();
    assert_eq!(s.rows(all).await, "B|2|stays|7 C|1|kept|NULL");
    // Without `delete_when` the column would be missing in the table, and that is an error.
    let j = day(&s, good);
    let e = s.sink(j, "o", "@t", "mode = \"merge\"").run().await.unwrap_err();
    assert!(format!("{e:#}").contains("change_type"), "{e:#}");
}

/// Keys of every type find exactly the row they name, however the server compares or stores them.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a database server"]
async fn delete_when_finds_keys_of_every_type() {
    let mut s = server("gonekeys").await;
    type Case = (&'static str, &'static str, [&'static str; 3]);
    let texts: Case = ("varchar(9)", "string", ["中文", "a'b", "a"]);
    let days: Case = ("date", "date", ["2026-12-23", "0001-01-01", "2026-12-24"]);
    let amounts: Case = ("decimal(9, 2)", "decimal(9, 2)", ["-0.50", "0.50", "1234567.89"]);
    let small: Case = ("smallint", "int", ["-7", "7", "0"]);
    let times = ["2026-12-23 10:00:01.123456", "2026-12-23 10:00:01.123457", "1999-12-31 23:59:59"];
    let seconds = ["2026-12-23 10:00:01", "2026-12-23 10:00:02", "2026-12-23 00:00:00"];
    let uuids = ["6F9619FF-8B86-D011-B42D-00CF4FC964FF", "6F9619FF-8B86-D011-B42D-00CF4FC964FE", "00000000-0000-0000-0000-000000000001"];
    let cases: Vec<Case> = match s.kind.as_str() {
        "postgres" => vec![
            texts, days, amounts, small,
            ("char(5)", "string", ["ab", "中", "a"]),
            ("text", "string", ["a", "A", "b"]),
            ("boolean", "bool", ["true", "false", ""]),
            ("timestamp", "timestamp", times),
            ("timestamptz", "timestamp", times),
        ],
        "mysql" | "mariadb" => vec![
            texts, amounts, small,
            ("date", "date", ["2026-12-23", "1000-01-01", "2026-12-24"]),
            ("char(5)", "string", ["ab", "中", "a"]),
            ("varchar(9) COLLATE utf8mb4_bin", "string", ["a", "A", "b"]),
            ("varchar(9) CHARACTER SET latin1", "string", ["é", "f", "g"]),
            ("boolean", "bool", ["true", "false", ""]),
            ("datetime(6)", "timestamp", times),
            ("timestamp(6)", "timestamp", times),
        ],
        "sqlserver" => vec![
            amounts, small, days,
            ("nvarchar(9)", "string", ["中文", "a'b", "a"]),
            ("nchar(5)", "string", ["ab", "中", "a"]),
            ("varchar(9)", "string", ["ab", "é", "a"]),
            ("varchar(9) COLLATE Chinese_Taiwan_Stroke_CI_AS", "string", ["中", "文", "a"]),
            ("varchar(9) COLLATE Latin1_General_100_BIN2_UTF8", "string", ["a", "A", "中"]),
            ("nvarchar(9) COLLATE Latin1_General_100_CS_AS", "string", ["a", "A", "中"]),
            ("bit", "bool", ["true", "false", ""]),
            ("uniqueidentifier", "string", uuids),
            ("datetime", "timestamp", ["2026-12-23 10:00:01.003", "2026-12-23 10:00:01.007", "2026-12-23 00:00:00"]),
            ("smalldatetime", "timestamp", ["2026-12-23 10:01:00", "2026-12-23 10:02:00", "2026-12-23 00:00:00"]),
            ("datetime2", "timestamp", times),
            ("datetimeoffset", "timestamp", times),
        ],
        "oracle" => vec![
            texts, amounts, small, days,
            ("char(5)", "string", ["ab", "中", "a"]),
            ("nvarchar2(9)", "string", ["中文", "a", "A"]),
            ("nchar(5)", "string", ["ab", "中", "a"]),
            ("number", "decimal(38, 10)", ["123456789012345678901234.0123456789", "0.1", "1"]),
            ("number(1)", "bool", ["true", "false", ""]),
            ("date", "timestamp", seconds),
            ("timestamp", "timestamp", times),
            ("timestamp", "date", ["2026-12-23", "0001-01-01", "2026-12-24"]),
            ("timestamp with local time zone", "timestamp", times),
        ],
        _ => vec![
            texts, amounts, small, days,
            ("char(5)", "string", ["ab", "中", "a"]),
            ("vargraphic(9)", "string", ["中文", "a", "A"]),
            ("varchar(9 codeunits32)", "string", ["中文", "a", "A"]),
            ("decfloat(34)", "decimal(38, 10)", ["123456789012345678901234.0123456789", "0.1", "1"]),
            ("smallint", "bool", ["true", "false", ""]),
            ("boolean", "bool", ["true", "false", ""]),
            ("timestamp", "timestamp", times),
            ("timestamp(0)", "timestamp", seconds),
            ("timestamp", "date", ["2026-12-23", "0001-01-01", "2026-12-24"]),
        ],
    };
    for (column, schema, [gone, kept, other]) in cases {
        s.drop_t().await;
        s.sql(&format!("CREATE TABLE @t (n int NOT NULL, v {column} NOT NULL, w int NOT NULL, PRIMARY KEY (v, n))")).await;
        let input = |s: &Server, rows: &str| {
            s.job().csv("s", &format!("v = \"{schema}\"\nn = \"int\"\nw = \"int\"\nx = \"string\""), &format!("v,n,w,x\n{rows}"))
        };
        let third = if other.is_empty() { String::new() } else { format!("{other},1,3,U\n") };
        let when = "mode = \"merge\"\ndelete_when = \"x = 'D'\"";
        let first = input(&s, &format!("{gone},1,1,U\n{kept},1,2,U\n{third}{gone},2,4,U\n"));
        s.sink(first, "o", "@t", when).run().await.unwrap_or_else(|e| panic!("{column} {schema}: {e:#}"));
        for deleted in [1, 0] {
            let j = input(&s, &format!("{gone},1,0,D\n{kept},1,20,U\n{kept},9,0,D\n"));
            let done = s.sink(j, "o", "@t", when).run().await.unwrap_or_else(|e| panic!("{column} {schema}: {e:#}"));
            assert!(method(&done).starts_with(&format!("{deleted} rows deleted, ")), "{column} {schema}: {}", method(&done));
            let want = if other.is_empty() { "4 20" } else { "3 4 20" };
            assert_eq!(s.rows("SELECT w FROM @t ORDER BY w").await, want, "{column} {schema}");
        }
    }
}

/// What only the server finds, after the rows were deleted.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a database server"]
async fn deleted_rows_come_back_when_the_run_fails() {
    let mut s = server("goneback").await;
    s.sql("CREATE TABLE @t (id int NOT NULL PRIMARY KEY, n int, CHECK (n <> 77))").await;
    s.sql("CREATE TABLE @u (id int NOT NULL PRIMARY KEY, t int, FOREIGN KEY (t) REFERENCES @t (id))").await;
    for id in 1..=4 {
        s.sql(&format!("INSERT INTO @t VALUES ({id}, {id})")).await;
    }
    s.sql("INSERT INTO @u VALUES (1, 4)").await;
    let input = |s: &Server, rows: &str| s.job().csv("s", "id = \"int\"\nn = \"int\"\nx = \"string\"", &format!("id,n,x\n{rows}"));
    let when = "mode = \"merge\"\ndelete_when = \"x = 'D'\"";
    let late = format!("{when}\npost_sql = \"INSERT INTO cp_missing VALUES (1)\"");
    // The merge, a row that another table needs, and what comes after the merge.
    for (rows, how) in [("1,0,D\n2,5,U\n3,77,U\n", when), ("1,0,D\n4,0,D\n2,5,U\n", when), ("1,0,D\n2,5,U\n", late.as_str())] {
        let e = s.sink(input(&s, rows), "o", "@t", how).error().await;
        assert!(e.contains("nothing was changed"), "{e}");
        assert_eq!(s.rows("SELECT id, n FROM @t ORDER BY id").await, "1|1 2|2 3|3 4|4", "{rows}");
    }
    // Only rows to delete, and more than one batch of them.
    s.sql("DELETE FROM @u").await;
    let many: String = (1..=20_000).map(|i| format!("{i},0,U\n")).collect();
    s.sink(input(&s, &many), "o", "@t", when).run().await.unwrap();
    let odd: String = (1..=20_000).filter(|i| i % 2 == 1).map(|i| format!("{i},0,D\n")).collect();
    let done = s.sink(input(&s, &odd), "o", "@t", when).run().await.unwrap();
    assert!(method(&done).starts_with("10000 rows deleted, "), "{}", method(&done));
    assert_eq!(s.rows("SELECT COUNT(*) n, MIN(id) a, MAX(id) b FROM @t").await, "10000|2|20000");
}

/// Set `CLEARPIPE_TEST_DB_LOW` to a user with the same password who may connect and nothing more.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a database server"]
async fn delete_when_needs_the_right_to_delete() {
    let Ok(low) = std::env::var("CLEARPIPE_TEST_DB_LOW") else { return };
    let mut s = server("gonelow").await;
    s.sql("CREATE TABLE @t (id int NOT NULL PRIMARY KEY, n int)").await;
    s.sql("INSERT INTO @t VALUES (1, 1)").await;
    let user = s.toml.split("user = \"").nth(1).unwrap().split('"').next().unwrap().to_string();
    let table = match s.kind.as_str() {
        "oracle" | "db2" => format!("{user}.@t"),
        _ => "@t".to_string(),
    };
    let grantee = match s.kind.as_str() {
        "db2" => format!("USER {low}"),
        _ => low.clone(),
    };
    if matches!(s.kind.as_str(), "mysql" | "mariadb") {
        // They keep the rights on a table that is dropped, here by the run before.
        let _ = s.db.execute(&s.named(&format!("REVOKE DELETE ON @t FROM {low}"))).await;
    }
    s.sql(&format!("GRANT SELECT, INSERT, UPDATE ON @t TO {grantee}")).await;
    s.toml = s.toml.replace(&format!("user = \"{user}\""), &format!("user = \"{low}\""));
    let input = |s: &Server| s.job().csv("s", "id = \"int\"\nn = \"int\"\nx = \"string\"", "id,n,x\n1,0,D\n2,2,U\n");
    let when = "mode = \"merge\"\ndelete_when = \"x = 'D'\"";
    let run = |s: &Server| s.sink(input(s), "o", &table, when);
    let e = run(&s).error().await;
    // Before anything is written, so no word about undoing.
    assert!(!e.contains("nothing was changed") && e.contains(&s.named("@t")), "{e}");
    println!("no DELETE: {e}");
    assert_eq!(s.rows("SELECT id FROM @t ORDER BY id").await, "1");
    s.sql(&format!("GRANT DELETE ON @t TO {grantee}")).await;
    run(&s).run().await.unwrap();
    assert_eq!(s.rows("SELECT id FROM @t ORDER BY id").await, "2");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a database server"]
async fn sql_server_counts_deleted_rows_despite_a_trigger() {
    let mut s = server("gonetrig").await;
    if s.kind != "sqlserver" {
        return;
    }
    s.sql("CREATE TABLE @t (id int NOT NULL PRIMARY KEY, n int)").await;
    s.sql("CREATE TABLE @u (id int)").await;
    s.sql("INSERT INTO @t VALUES (1, 1), (2, 2), (3, 3)").await;
    s.sql("CREATE TRIGGER @gone ON @t AFTER DELETE AS BEGIN INSERT INTO @u SELECT id FROM deleted; INSERT INTO @u SELECT id + 10 FROM deleted; SELECT 1 END").await;
    let j = s.job().csv("s", "id = \"int\"\nn = \"int\"\nx = \"string\"", "id,n,x\n1,0,D\n2,0,D\n3,9,U\n7,0,D\n");
    let done = s.sink(j, "o", "@t", "mode = \"merge\"\ndelete_when = \"x = 'D'\"").run().await.unwrap();
    assert!(method(&done).starts_with("2 rows deleted, "), "{}", method(&done));
    assert_eq!(s.rows("SELECT id, n FROM @t").await, "3|9");
    assert_eq!(s.rows("SELECT id FROM @u ORDER BY id").await, "1 2 11 12");
}

/// Choosing a table on the page: what is offered can be read as it is.
#[tokio::test]
#[ignore = "needs a database server"]
async fn tables_and_their_columns_can_be_chosen() {
    let mut s = server("choose").await;
    // Left behind when this test stops half way.
    let _ = s.db.execute("DROP VIEW cp_choose_u").await;
    if s.commits() {
        s.db.execute("COMMIT").await.unwrap();
    }
    s.create("@t", ", ratio float").await;
    s.sql("CREATE VIEW @u AS SELECT id, amt FROM @t").await;
    let (all, more) = s.db.tables(5000).await.unwrap();
    let find = |name: &str| all.iter().find(|t| t.name.rsplit('.').next() == Some(name)).unwrap_or_else(|| panic!("no {name} in {all:?}"));
    let (table, view) = (find("cp_choose_t").clone(), find("cp_choose_u").clone());
    assert!(!more && !table.is_view && view.is_view);
    let (few, more) = s.db.tables(1).await.unwrap();
    assert!(few.len() == 1 && more);

    let columns = engine::table_columns(&mut s.db, &table.name).await.unwrap();
    let text: Vec<String> = columns.iter().map(|(n, t)| format!("{n} {}", t.as_ref().map_or("-".to_string(), |t| t.to_string()))).collect();
    assert_eq!(text[1..4], ["amt decimal(18, 2)", if s.kind == "oracle" { "d timestamp" } else { "d date" }, "ts timestamp"], "{text:?}");
    assert!(text[4] == "note string" && text[5] == "ratio double", "{text:?}");
    assert_eq!(engine::table_columns(&mut s.db, &view.name).await.unwrap().len(), 2);

    // The types that were filled in are the ones that a run accepts.
    s.sql("INSERT INTO @t (id, amt) VALUES (1, 2.50)").await;
    let schema: Vec<String> = columns.iter().filter_map(|(n, t)| Some(format!("{n} = \"{}?\"", t.as_ref()?))).collect();
    let j = s.job().node("s", "source.db", &format!("connection = \"db\"\ntable = '{}'\n[schema]\n{}", table.name, schema.join("\n"))).out("o", "s");
    j.run().await.unwrap();
    assert!(j.read("o").contains("2.50"), "{}", j.read("o"));
    s.sql("DROP VIEW @u").await;
    // Last, because a query that fails leaves its transaction open.
    assert!(engine::table_columns(&mut s.db, "cp_choose_missing").await.is_err());
}

/// Set `CLEARPIPE_TEST_DB_LOW` to a user with the same password who may connect and nothing more.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a database server"]
async fn a_reader_can_choose_what_they_may_read() {
    let Ok(low) = std::env::var("CLEARPIPE_TEST_DB_LOW") else { return };
    let mut s = server("reader").await;
    let _ = s.db.execute("DROP VIEW cp_reader_v").await;
    if s.commits() {
        s.db.execute("COMMIT").await.unwrap();
    }
    s.create("@t", "").await;
    s.create("@u", "").await;
    s.sql("CREATE VIEW @v AS SELECT id, amt FROM @t").await;
    s.sql("INSERT INTO @t (id, amt) VALUES (1, 2.50)").await;
    let grantee = if s.kind == "db2" { format!("USER {low}") } else { low.clone() };
    s.sql(&format!("GRANT SELECT ON @t TO {grantee}")).await;
    s.sql(&format!("GRANT SELECT ON @v TO {grantee}")).await;
    let user = s.toml.split("user = \"").nth(1).unwrap().split('"').next().unwrap().to_string();
    s.toml = s.toml.replace(&format!("user = \"{user}\""), &format!("user = \"{low}\""));
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("connections.toml"), &s.toml).unwrap();
    let mut db = Database::connect(&ir::load_connections(d.path(), "dev").unwrap()["db"], "Asia/Hong_Kong").await.unwrap();
    let (all, _) = db.tables(5000).await.unwrap();
    println!("{all:?}");
    let find = |name: &str| all.iter().find(|t| t.name.rsplit('.').next() == Some(name));
    let (table, view) = (find("cp_reader_t").unwrap(), find("cp_reader_v").unwrap());
    assert!(!table.is_view && view.is_view);
    assert!(find("cp_reader_u").is_none(), "a table that they may not read");
    assert_eq!(engine::table_columns(&mut db, &table.name).await.unwrap().len(), 5);
    assert_eq!(engine::table_columns(&mut db, &view.name).await.unwrap().len(), 2);
    let j = s.job().node("s", "source.db", &format!("connection = \"db\"\ntable = '{}'", view.name)).out("o", "s");
    j.run().await.unwrap();
    assert!(j.read("o").contains("2.50"), "{}", j.read("o"));
    drop(db);
    s.sql("DROP VIEW @v").await;
}

/// The same SELECT twice: once with its conditions sent to the server, once over all rows read before.
#[tokio::test]
#[ignore = "needs a database server"]
async fn all_data_gives_the_same_with_conditions_sent_to_the_server() {
    use engine::look::{self, Ask, Folder, What};
    let mut s = server("look").await;
    let char = if s.kind == "postgres" { "character(6)" } else { "char(6)" };
    // Db2 has at most 31 digits.
    let digits = if s.kind == "db2" { 31 } else { 38 };
    s.create("@t", &format!(", code {char}, big {}({digits},2)", if s.kind == "oracle" { "number" } else { "decimal" })).await;
    let oracle = s.kind == "oracle";
    let day = |d: &str| if oracle { format!("DATE '{d}'") } else { format!("'{d}'") };
    let at = |d: &str| if oracle { format!("TIMESTAMP '{d}'") } else { format!("'{d}'") };
    for (id, amt, d, ts, note, code, big) in [
        ("1", "10.50", "2026-01-01", "2026-01-01 00:00:00", "'Abc'", "'A1'", "12345678901234567890123456789.11"),
        ("2", "-0.01", "2026-06-30", "2026-06-30 23:59:59", "'abc'", "'a1'", "12345678901234567890123456789.12"),
        ("3", "10.51", "2026-12-31", "2026-12-31 12:00:00", "'100%'", "'B2'", "0.00"),
        ("4", "0.00", "", "", "NULL", "NULL", "1.00"),
        ("5", "99.99", "2026-06-30", "2026-07-01 00:00:00", "'O''Neil'", "'B2'", "-5.00"),
    ] {
        let (d, ts) = if d.is_empty() { ("NULL".into(), "NULL".into()) } else { (day(d), at(ts)) };
        s.sql(&format!("INSERT INTO @t (id, amt, d, ts, note, code, big) VALUES ({id}, {amt}, {d}, {ts}, {note}, {code}, {big})")).await;
    }
    let table = s.named("@t");
    let j = s
        .job()
        .node("a", "source.db", &format!("connection = \"db\"\ntable = \"{table}\""))
        .node("b", "source.db", &format!("connection = \"db\"\nsql = \"SELECT id, amt, d, ts, note, code, big FROM {table} -- all\"\n[schema]\nid = \"int64\"\namt = \"decimal(18, 2)?\"\nnote = \"string? pii\""))
        // SQL Server takes nothing around a WITH or an ORDER BY.
        .node("c", "source.db", &format!("connection = \"db\"\nsql = \"WITH w AS (SELECT id, note FROM {table}) SELECT id, note FROM w ORDER BY id DESC\""));
    let (root, file) = (j.path().to_path_buf(), j.save());
    let mut ask = Ask { what: What::Step { file, target: "a".into(), params: Default::default() }, env: "dev".into(), personal: engine::Personal::Plain, key: "k".into(), sql: None, dir: Default::default(), to: String::new(), memory_mb: 256, most_bytes: 1 << 30 };
    let defaults = ir::ProjectDefaults::load_from_dir(&root).unwrap();
    let selects = [
        ("id = 3", 1),
        ("id IN (1, 3, 9)", 2),
        ("4 < id", 2),
        ("id > 1.5 AND id < 4", 5),
        ("amt = 10.50", 1),
        ("amt < 10.51", 5),
        ("amt >= 0 AND amt <= 10.5", 3),
        ("amt BETWEEN -0.01 AND 0", 2),
        ("big > '12345678901234567890123456789.11'::decimal(38,2)", 5),
        ("big = '12345678901234567890123456789.12'::decimal(38,2)", 5),
        ("d = DATE '2026-06-30'", 2),
        ("d > '2026-06-30'", 5),
        ("d BETWEEN '2026-01-01' AND '2026-06-30'", 3),
        ("ts >= '2026-06-30 23:59:59'", 3),
        ("ts < '2026-07-01'", 5),
        ("ts = '2026-07-01 00:00:00'", 5),
        ("note = 'abc'", 5),
        ("note = 'O''Neil'", 1),
        ("note IN ('100%', 'Abc')", 5),
        ("code = 'B2'", 2),
        ("code IN ('A1', 'B2')", 5),
        ("note IS NOT NULL", 4),
        ("note IS NULL", 5),
        ("note LIKE '%b%'", 5),
        ("note > 'B'", 5),
        ("note <> 'abc'", 5),
        ("id = 1 OR amt = 10.51", 2),
        ("(id = 1 AND amt > 5) OR (id = 3 AND d >= '2026-12-31') OR id = 9", 2),
        ("id = 1 OR note LIKE '1%'", 5),
        ("NOT (id = 1)", 5),
        ("upper(note) = 'ABC' AND id >= 2", 4),
        ("d IS NOT NULL AND date_part('year', d) = 2026 AND amt > 10", 5),
    ];
    let mut read_less = 0;
    for source in ["a", "b"] {
        let kept = Folder::new().unwrap();
        ask.dir = kept.path().into();
        let What::Step { target, .. } = &mut ask.what else { unreachable!() };
        *target = source.into();
        (ask.sql, ask.to) = (None, "all".into());
        look::answer(&root, &defaults, &ask).await.unwrap();
        let all = look::status(kept.path(), "all").unwrap().unwrap();
        assert_eq!((all.error.clone(), all.rows()), (None, 5));
        let mut queries: Vec<(String, u64)> = selects.iter().map(|(c, n)| (format!("SELECT * FROM {source} WHERE {c} ORDER BY id"), *n)).collect();
        queries.push((format!("SELECT count(*) FROM {source}"), 5));
        queries.push((format!("SELECT note, id FROM {source} WHERE code = 'B2' ORDER BY id"), 5));
        queries.push((format!("SELECT x.id, y.id FROM {source} x LEFT JOIN {source} y ON x.d = y.d AND y.id = 5 ORDER BY 1, 2"), 10));
        queries.push((format!("SELECT x.id FROM {source} x WHERE x.id NOT IN (SELECT id FROM {source} WHERE amt > 10) ORDER BY 1"), 10));
        for (sql, most) in queries {
            let fresh = Folder::new().unwrap();
            let mut got = Vec::new();
            for dir in [kept.path(), fresh.path()] {
                (ask.dir, ask.to, ask.sql) = (dir.into(), "r".into(), Some(sql.clone()));
                look::answer(&root, &defaults, &ask).await.unwrap();
                let st = look::status(dir, "r").unwrap().unwrap();
                assert_eq!(st.error, None, "{sql}");
                got.push((look::page(dir, &st, 0, 100).unwrap().rows, st));
            }
            assert_eq!(got[0].0, got[1].0, "{sql}");
            let st = &got[1].1;
            println!("{} of {}: {sql} {:?}", st.read, 5, st.notes);
            assert!(st.read <= most, "{sql}: read {}", st.read);
            read_less += (st.read < 5) as usize;
        }
    }
    assert!(read_less >= 20, "conditions reach the server: {read_less}");
    for (condition, ids) in [("", vec!["5", "4", "3", "2", "1"]), (" WHERE id < 3", vec!["2", "1"]), (" WHERE note = 'Abc'", vec!["1"])] {
        let fresh = Folder::new().unwrap();
        (ask.dir, ask.sql) = (fresh.path().into(), Some(format!("SELECT id FROM c{condition} ORDER BY id DESC")));
        look::answer(&root, &defaults, &ask).await.unwrap();
        let st = look::status(fresh.path(), "r").unwrap().unwrap();
        println!("{} of 5: WITH{condition} {:?}", st.read, st.notes);
        assert_eq!((st.error.clone(), st.rows()), (None, ids.len() as u64), "{condition}");
        let rows = look::page(fresh.path(), &st, 0, 10).unwrap().rows;
        assert_eq!(rows.iter().map(|r| r[0].as_deref().unwrap()).collect::<Vec<_>>(), ids);
    }
    // Whoever may not see personal data cannot ask the server about it either.
    let fresh = Folder::new().unwrap();
    (ask.dir, ask.personal, ask.sql) = (fresh.path().into(), engine::Personal::Shape, Some("SELECT note FROM b WHERE note = 'abc'".into()));
    look::answer(&root, &defaults, &ask).await.unwrap();
    let st = look::status(fresh.path(), "r").unwrap().unwrap();
    assert_eq!((st.error.clone(), st.rows()), (None, 0));
    assert!(st.notes.iter().any(|n| n.contains("personal data is covered in note")) && st.notes.iter().any(|n| n.contains("checked here")), "{:?}", st.notes);
}

/// Name of the column, its type, and a value for each of four rows.
type Column = (&'static str, &'static str, [&'static str; 4]);

fn columns_of_every_kind(server: &str) -> Vec<Column> {
    let days = ["'2026-06-30 23:59:59'", "'2026-07-01 00:00:00'", "'2026-01-01 00:00:00'", "NULL"];
    let guids = ["'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11'", "'00000000-0000-0000-0000-000000000000'", "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12'", "NULL"];
    let json = [r#"'{"a":  1}'"#, "'[1,2]'", r#"'"x"'"#, "'null'"];
    let (plain, float) = (["'x'", "'X'", "'a b'", "''"], ["0.1", "2.5", "-1", "3"]);
    let (texts, times, letters) = (["'x '", "'X'", "'\u{3000}'", "''"], ["'10:00:00'", "'23:59:59'", "'00:00:00'", "'10:00:01'"], ["'a'", "'b'", "'c'", "NULL"]);
    let odd = ["'x\t'", "' x'", "'50% \"q\" ''q'''", "'ß'"];
    match server {
        "postgres" => vec![
            ("v", "varchar(20)", texts),
            ("c", "character(6)", plain),
            ("t", "text", odd),
            ("n", "numeric", ["1.1", "1.10", "-0.05", "123456789.123"]),
            ("f", "double precision", ["0.1", "1e10", "-0.0", "3"]),
            ("r", "real", float),
            ("tz", "timestamptz", ["'2026-06-30 23:59:59.123456+00'", "'2026-07-01 00:00:00+09'", "'2026-01-01 00:00:00+08'", "'2026-01-01 08:00:00-05'"]),
            ("tm", "time", times),
            ("b", "boolean", ["true", "false", "true", "NULL"]),
            ("u", "uuid", guids),
            ("j", "jsonb", json),
            ("j", "json", json),
            ("si", "smallint", ["1", "-1", "0", "32767"]),
            ("\"Mixed Case\"", "varchar(5)", letters),
        ],
        "mysql" | "mariadb" => vec![
            ("v", "varchar(20)", ["'x '", "'X'", "'é'", "''"]),
            ("c", "char(6)", plain),
            ("vl", "varchar(20) character set latin1", ["'é'", "'E'", "'x '", "''"]),
            ("t", "text", odd),
            ("f", "double", ["0.1", "1e10", "-0.0", "3"]),
            ("r", "float", float),
            ("ts", "timestamp(6) null", ["'2026-06-30 23:59:59.123456'", "'2026-07-01 00:00:00'", "'2026-01-01 00:00:00'", "NULL"]),
            ("dt", "datetime", ["'2026-06-30 23:59:59'", "'2026-07-01 00:00:00'", "'1000-01-01 00:00:00'", "'9999-12-31 23:59:59'"]),
            ("tm", "time", times),
            ("b", "tinyint(1)", ["1", "0", "2", "NULL"]),
            ("e", "enum('b','a','1')", ["'a'", "'b'", "'1'", "NULL"]),
            ("j", "json", json),
            ("bu", "bigint unsigned", ["1", "0", "9223372036854775807", "NULL"]),
            ("y", "year", ["2026", "1999", "2026", "NULL"]),
            ("`Mixed Case`", "varchar(5)", letters),
        ],
        "sqlserver" => vec![
            ("v", "varchar(20)", ["'x '", "'X'", "'50% ''q'''", "''"]),
            ("nv", "nvarchar(20)", ["N'x '", "N'X'", "N'\u{3000}'", "N'ß'"]),
            ("c", "char(6)", plain),
            ("la", "varchar(20) collate SQL_Latin1_General_CP1_CI_AS", ["N'é'", "'E'", "N'€'", "''"]),
            ("f", "float", ["0.1", "1e10", "-0.0", "3"]),
            ("r", "real", float),
            ("m", "money", ["1.1234", "-0.01", "0", "12345678.9"]),
            ("dt", "datetime", ["'2026-06-30T23:59:59.997'", "'2026-07-01T00:00:00'", "'2026-01-01T00:00:00'", "NULL"]),
            ("sd", "smalldatetime", ["'2026-06-30 23:59'", "'2026-07-01'", "'2026-01-01'", "NULL"]),
            ("d2", "datetime2(7)", ["'2026-06-30 23:59:59.1234567'", "'2026-07-01'", "'2026-01-01'", "NULL"]),
            ("dz", "datetimeoffset", ["'2026-06-30 23:59:59 +00:00'", "'2026-07-01 00:00:00 +09:00'", "'2026-01-01 00:00:00 -12:00'", "NULL"]),
            ("tm", "time(0)", times),
            ("b", "bit", ["1", "0", "1", "NULL"]),
            ("u", "uniqueidentifier", guids),
            ("ti", "tinyint", ["1", "255", "0", "NULL"]),
            ("[Mixed Case]", "varchar(5)", letters),
        ],
        "oracle" => {
            let zones = ["TIMESTAMP '2026-06-30 23:59:59 +00:00'", "TIMESTAMP '2026-07-01 00:00:00 +09:00'", "TIMESTAMP '2026-01-01 00:00:00 -12:00'", "NULL"];
            vec![
                ("v", "varchar2(20)", texts),
                ("nv", "nvarchar2(20)", ["N'x '", "N'X'", "N'\u{3000}'", "N'ß'"]),
                ("c", "char(6)", plain),
                ("nc", "nchar(6)", ["N'x'", "N'X'", "N'中'", "''"]),
                ("cl", "clob", odd),
                ("n", "number", ["1.1", "1.10", "-0.05", "123456789.123"]),
                ("f", "binary_double", ["0.1", "1e10", "-1", "3"]),
                ("fl", "float", ["0.1", "1e10", "-1", "3"]),
                ("dt", "date", ["TIMESTAMP '2026-06-30 23:59:59'", "DATE '2026-07-01'", "DATE '2026-01-01'", "NULL"]),
                ("t9", "timestamp(9)", ["TIMESTAMP '2026-06-30 23:59:59.123456'", "TIMESTAMP '2026-07-01 00:00:00'", "TIMESTAMP '2026-01-01 00:00:00'", "NULL"]),
                ("tz", "timestamp with time zone", zones),
                ("tl", "timestamp with local time zone", zones),
                ("\"Mixed Case\"", "varchar2(5)", letters),
                ("\"small\"", "varchar2(5)", letters),
            ]
        }
        _ => vec![
            ("v", "varchar(20)", texts),
            ("c", "char(6)", plain),
            ("vg", "vargraphic(20)", ["'x '", "'X'", "'中\u{3000}'", "''"]),
            ("g", "graphic(6)", ["'x'", "'X'", "'中 國'", "''"]),
            ("cl", "clob(1000)", odd),
            ("f", "double", ["0.1", "1e10", "-1", "3"]),
            ("r", "real", float),
            ("df", "decfloat", ["0.1", "2.50", "-1", "3"]),
            ("t6", "timestamp(6)", ["'2026-06-30 23:59:59.123456'", days[1], days[2], days[3]]),
            ("tm", "time", ["'10:00:00'", "'23:59:59'", "'24:00:00'", "'10:00:01'"]),
            ("b", "boolean", ["true", "false", "true", "NULL"]),
            ("si", "smallint", ["1", "-1", "0", "32767"]),
            ("\"Mixed Case\"", "varchar(5)", letters),
            ("\"small\"", "varchar(5)", letters),
        ],
    }
}

/// Servers compare some kinds of columns in a way of their own: every value that was read is asked for again.
#[tokio::test]
#[ignore = "needs a database server"]
async fn all_data_finds_every_value_again_in_columns_of_every_kind() {
    use engine::look::{self, Ask, Folder, What};
    let mut s = server("kinds").await;
    let id = if s.kind == "oracle" { "number(19)" } else { "bigint" };
    let columns = columns_of_every_kind(&s.kind);
    let several = |f: &dyn Fn(usize) -> String| (0..columns.len()).map(f).collect::<Vec<_>>().join(", ");
    let mut bad = Vec::new();
    s.sql(&format!("CREATE TABLE @t (id {id}, {})", several(&|i| {
        let (name, kind, _) = columns[i];
        // Two columns may have the same short name here.
        if name.len() < 3 { format!("{name}{i} {kind}") } else { format!("{name} {kind}") }
    }))).await;
    for row in 0..4 {
        s.sql(&format!("INSERT INTO @t VALUES ({row}, {})", several(&|i| columns[i].2[row].to_string()))).await;
    }
    let j = s.job().node("a", "source.db", &format!("connection = \"db\"\ntable = \"{}\"", s.named("@t")));
    let (root, file) = (j.path().to_path_buf(), j.save());
    let mut ask = Ask { what: What::Step { file, target: "a".into(), params: Default::default() }, env: "dev".into(), personal: engine::Personal::Plain, key: "k".into(), sql: None, dir: Default::default(), to: "all".into(), memory_mb: 256, most_bytes: 1 << 30 };
    let defaults = ir::ProjectDefaults::load_from_dir(&root).unwrap();
    let kept = Folder::new().unwrap();
    ask.dir = kept.path().into();
    look::answer(&root, &defaults, &ask).await.unwrap();
    let all = look::status(kept.path(), "all").unwrap().unwrap();
    assert_eq!(all.error, None);
    let page = serde_json::to_value(look::page(kept.path(), &all, 0, 10).unwrap()).unwrap();
    println!("{page:#}");
    let mut read_less = 0;
    for (i, (name, kind, _)) in columns.iter().enumerate() {
        let column = format!("\"{}\"", page["columns"][i + 1][0].as_str().unwrap());
        let mut asked = vec![format!("{column} IS NOT NULL"), format!("{column} IS NULL")];
        for r in page["rows"].as_array().unwrap() {
            let Some(v) = r[i + 1].as_str() else { continue };
            let text = v.replace('\'', "''");
            asked.extend(["=", ">"].map(|op| format!("{column} {op} '{text}'")));
            asked.extend([format!("{column} IN ('{text}', '7')"), format!("{column} BETWEEN '{text}' AND '{text}'")]);
            if v.parse::<f64>().is_ok() {
                asked.extend(["=", "<"].map(|op| format!("{column} {op} {v}")));
            }
        }
        for c in asked {
            ask.sql = Some(format!("SELECT id, {column} FROM a WHERE {c} ORDER BY id"));
            ask.to = "r".into();
            let fresh = Folder::new().unwrap();
            let mut got = Vec::new();
            for dir in [kept.path(), fresh.path()] {
                ask.dir = dir.into();
                look::answer(&root, &defaults, &ask).await.unwrap();
                let st = look::status(dir, "r").unwrap().unwrap();
                got.push((st.error.is_none().then(|| serde_json::to_value(look::page(dir, &st, 0, 10).unwrap().rows).unwrap()), st));
            }
            read_less += (got[1].1.read < 4) as usize;
            if got[0].0 != got[1].0 {
                bad.push(format!("{name} {kind}: {c}: over all rows {:?} {:?}, from the server {:?} {:?} {:?}", got[0].0, got[0].1.error, got[1].0, got[1].1.error, got[1].1.notes));
            }
        }
    }
    println!("{read_less} read fewer rows");
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

/// Rules for a table, and for a query that names them. Oracle and Db2 give the names of columns in
/// capitals; the rules are written the same for all.
#[tokio::test]
#[ignore = "needs a database"]
async fn a_table_is_cleaned_checked_and_compared() {
    let mut s = server("rules").await;
    s.create("@t", "").await;
    s.sql("INSERT INTO @t (id, amt, note) VALUES (1, 10.50, 'a')").await;
    s.sql("INSERT INTO @t (id, amt, note) VALUES (2, 1.00, ' b ')").await;
    let table = s.named("@t");
    let job = |s: &Server, day: &str, rules: &str, from: &str| {
        let mut j = s.job();
        j.head = Some(day.to_string());
        fs::create_dir_all(j.path().join("formats")).unwrap();
        fs::write(j.path().join("formats/t.format.md"), rules).unwrap();
        j.node("s", "source.db", &format!("connection = \"db\"\n{from}")).out("o", "s")
    };
    let columns = "#### Columns\n\n| column | clean | check |\n|---|---|---|\n| note | upper(trim(note)) | note in ('A', 'B') |\n| amt | | amt > 0 |\n";
    let rules = format!("~~~~toml format\nconnection = \"db\"\ntable = \"{table}\"\ncheck = [\"count(*) >= 0.7 * last.count\", \"count(*) >= 2\"]\n~~~~\n\n{columns}");
    let mut j = job(&s, "2026-12-22", &rules, &format!("table = \"{table}\""));
    let w = j.run().await.unwrap().warnings;
    assert!(w.iter().any(|w| w.contains("no earlier load")), "{w:?}");
    let out = j.read("o");
    assert!(out.contains(",A\n") && out.contains(",B\n"), "{out}");

    s.sql("INSERT INTO @t (id, amt, note) VALUES (3, 1.00, 'a')").await;
    s.sql("INSERT INTO @t (id, amt, note) VALUES (4, 1.00, 'a')").await;
    j.head = Some("2026-12-23".to_string());
    j.run().await.unwrap();
    s.sql("DELETE FROM @t WHERE id > 2").await;
    j.head = Some("2026-12-24".to_string());
    let e = j.error().await;
    assert!(e.contains("here count(*) is 2, last.count is 4"), "{e}");
    s.sql("INSERT INTO @t (id, amt, note) VALUES (5, -1.00, 'a')").await;
    let e = j.error().await;
    assert!(e.contains("BAD_SOURCE_ROW: 1 bad rows of 3") && e.contains("CHECK:amt: amt > 0"), "{e}");

    let rules = format!("~~~~toml format\nformat = \"database\"\ncheck = [\"count(*) = 2\"]\n~~~~\n\n{columns}");
    let j = job(&s, "2026-12-22", &rules, &format!("sql = \"SELECT note, amt FROM {table} WHERE id < 3\"\nformat_file = \"formats/t.format.md\""));
    j.run().await.unwrap();
    assert!(j.read("o").contains("A,10.5"), "{}", j.read("o"));
}

/// A double keeps the 15 digits that go into it; more would lose cents without a word.
#[tokio::test]
#[ignore = "needs a database server"]
async fn exact_numbers_go_into_a_column_of_doubles() {
    let mut s = server("doubles").await;
    let (double, real) = match s.kind.as_str() {
        "postgres" => ("double precision", "real"),
        "mysql" | "mariadb" => ("double", "float"),
        "sqlserver" => ("float", "real"),
        "oracle" => ("binary_double", "binary_float"),
        "db2" => ("double", "real"),
        _ => return,
    };
    s.sql(&format!("CREATE TABLE @t (id int NOT NULL PRIMARY KEY, amt {double}, n {double}, pd {double})")).await;
    let rows = "id,amt,n,pd\n1,0.10,3,1.5e-10\n2,-9999999999999.99,999999999999999,0.1\n3,,,\n4,10000000000000.00,1,1\n5,1,1000000000000000,1\n";
    let schema = "id = \"int\"\namt = \"decimal(38, 2)?\"\nn = \"int?\"\npd = \"double?\"";
    for mode in ["", "mode = \"merge\"\nkeys = [\"id\"]"] {
        let j = s.sink(s.job().csv("s", schema, rows), "w", "@t", mode).out("bad", "w.reject");
        j.run().await.unwrap();
        let bad = j.read("bad");
        assert_eq!(bad.lines().skip(1).map(|l| &l[..1]).collect::<String>(), "45", "{bad}");
        assert!(bad.contains("the number does not fit the 15 digits of"), "{bad}");
        let read = s.job().node("r", "source.db", &format!("connection = \"db\"\nsql = \"SELECT id, amt, n, pd FROM {}_t WHERE pd >= $low OR id = 3 ORDER BY id\"\n[schema]\nid = \"int\"\namt = \"double?\"\nn = \"double?\"\npd = \"double?\"", s.table)).out("o", "r");
        let read = Job { sets: "[params.low]\ntype = \"double\"\ndefault = \"1.5e-10\"\n".to_string(), ..read };
        read.run().await.unwrap();
        assert_eq!(read.read("o"), "id,amt,n,pd\n1,0.1,3.0,1.5e-10\n2,-9999999999999.99,999999999999999.0,0.1\n3,,,\n");
    }
    s.sql(&format!("CREATE TABLE @u (id int, amt {real})")).await;
    let e = s.sink(s.job().csv("s", "id = \"int\"\namt = \"decimal(9, 2)\"", "id,amt\n1,0.10\n"), "w", "@u", "").error().await;
    assert!(e.contains("'amt': decimal(9, 2) cannot go into"), "{e}");
}
