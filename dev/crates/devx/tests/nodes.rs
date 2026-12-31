//! End-to-end tests of join, lookup, aggregate, union and the database nodes.
//!
//! Database tests need a PostgreSQL server they may write to, and are skipped by default:
//! `CLEARPIPE_TEST_PG=host:port:database:user cargo test -p devx --test nodes -- --ignored`
//! (password, if any, in `CLEARPIPE_TEST_PG_PASSWORD`).

use std::fs;

use engine::{peek_pipeline_stage, run_pipeline_tests, run_pipeline_with_config, EngineConfig, RunSummary, TestStatus};

mod common;
use common::Job;

/// `l` and `r` from CSV, joined with `settings`, written to `o`.
fn join(l: (&str, &str), r: (&str, &str), settings: &str) -> Job {
    Job::new()
        .csv("l", l.0, l.1)
        .csv("r", r.0, r.1)
        .node("j", "transform.join", &format!("left = \"l\"\nright = \"r\"\n{settings}"))
        .out("o", "j")
}

const ORDERS: (&str, &str) = ("id = \"int\"\ncust = \"string?\"", "id,cust\n1,A\n2,B\n3,\n4,A\n");
const CUST: (&str, &str) = ("cust = \"string\"\nid = \"int\"\nstatus = \"string\"", "cust,id,status\nA,10,Y\nC,30,N\n");

#[tokio::test]
async fn join_kinds_keep_the_left_order_and_rename_clashing_columns() {
    let j = join(ORDERS, CUST, "keys = [\"cust\"]\nhow = \"left\"");
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "id,cust,id_right,status\n1,A,10,Y\n2,B,,\n3,,,\n4,A,10,Y\n");

    let j = join(ORDERS, CUST, "keys = [\"cust\"]");
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "id,cust,id_right,status\n1,A,10,Y\n4,A,10,Y\n");

    let j = join(ORDERS, CUST, "keys = [\"cust\"]\nhow = \"full\"\nselect = [\"status\"]");
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "id,cust,status\n1,A,Y\n2,B,\n3,,\n4,A,Y\n,C,N\n", "key of a right-only row is kept");
}

#[tokio::test]
async fn join_filter_applies_before_the_join() {
    let j = join(ORDERS, CUST, "keys = [\"cust\"]\nhow = \"left\"\nselect = [\"status\"]\nright_filter = \"status = 'N' -- only N\"");
    j.run().await.unwrap();
    assert_eq!(j.read("o").lines().count(), 5, "no left row may disappear");
}

#[tokio::test]
async fn there_is_no_right_join() {
    let e = join(ORDERS, CUST, "keys = [\"cust\"]\nhow = \"right\"").error().await;
    assert!(e.contains("swap 'left' and 'right'"), "{e}");
}

#[tokio::test]
async fn duplicate_right_keys_stop_unless_allowed() {
    let dup = (CUST.0, "cust,id,status\nA,10,first\nA,11,second\n");
    let e = join(ORDERS, dup, "keys = [\"cust\"]\nhow = \"left\"").error().await;
    assert!(e.contains("DUPLICATE_KEYS: 1 keys") && e.contains("'A'"), "{e}");
    let j = join(ORDERS, dup, "keys = [\"cust\"]\non_duplicate = \"keep_all\"\nselect = [\"status\"]");
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "id,cust,status\n1,A,first\n1,A,second\n4,A,first\n4,A,second\n");
}

#[tokio::test]
async fn text_and_number_keys_need_a_decision() {
    let l = ("acct = \"string\"", "acct\n001\n1\nx\n");
    let r = ("no = \"int\"\nname = \"string\"", "no,name\n1,one\n");
    let e = join(l, r, "keys = [\"acct = no\"]").error().await;
    assert!(e.contains("KEY_TYPE_MISMATCH") && e.contains("acct = no as text"), "{e}");
    let j = join(l, r, "keys = [\"acct = no as text\"]\nselect = [\"name\"]\nhow = \"left\"");
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "acct,name\n001,\n1,one\nx,\n");
    let j = join(l, r, "keys = [\"acct = no as number\"]\nselect = [\"name\"]\nhow = \"left\"");
    let s = j.run().await.unwrap();
    assert_eq!(j.read("o"), "acct,name\n001,one\n1,one\nx,\n");
    assert!(s.warnings.iter().any(|w| w.contains("cannot be converted in 1 rows")), "{:?}", s.warnings);
}

#[tokio::test]
async fn date_and_timestamp_keys_need_a_decision() {
    let l = ("ts = \"timestamp\"", "ts\n2026-12-23T10:00:00\n");
    let r = ("d = \"date\"\nrate = \"decimal(9, 4)\"", "d,rate\n2026-12-23,7.8\n");
    assert!(join(l, r, "keys = [\"ts = d\"]").error().await.contains("as date"));
    let j = join(l, r, "keys = [\"ts = d as date\"]\nselect = [\"rate\"]");
    j.run().await.unwrap();
    assert!(j.read("o").contains("7.8000"));
}

#[tokio::test]
async fn spaces_around_keys_are_reported_or_trimmed() {
    let join = |extra: &str| {
        Job::new()
            .csv("l", ORDERS.0, ORDERS.1)
            .csv("r0", "cust = \"string\"\nx = \"int\"", "cust,x\nA,1\nB,2\n")
            .node("r", "transform.sql", "sql = \"SELECT cust || '  ' AS cust, x FROM main\"\n[inputs]\nmain = \"r0\"")
            .node("j", "transform.join", &format!("left = \"l\"\nright = \"r\"\nkeys = [\"cust\"]\nhow = \"left\"\n{extra}"))
            .out("o", "j")
    };
    let j = join("");
    let s = j.run().await.unwrap();
    assert!(s.warnings.iter().any(|w| w.contains("trim_keys")), "{:?}", s.warnings);
    assert!(s.warnings.iter().any(|w| w.contains("not a single key matched")), "{:?}", s.warnings);
    let j = join("trim_keys = true");
    let s = j.run().await.unwrap();
    assert!(s.warnings.is_empty(), "{:?}", s.warnings);
    assert_eq!(j.read("o"), "id,cust,x\n1,A,1\n2,B,2\n3,,\n4,A,1\n");
}

#[tokio::test]
async fn decimal_keys_match_whatever_their_scale() {
    let j = join(("k = \"decimal(10, 2)\"", "k\n1.50\n"), ("k = \"decimal(12, 4)\"\nv = \"int\"", "k,v\n1.5000,9\n"), "keys = [\"k\"]");
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "k,v\n1.50,9\n");
}

/// A classic DataStage complaint: two runs of one job must not differ.
#[tokio::test]
async fn repeated_runs_give_identical_files() {
    let (mut l, mut r) = ("id,k,amt\n".to_string(), "k,v\n".to_string());
    for i in 0..60_000u64 {
        l += &format!("{i},{},{}.25\n", i * 7919 % 9_000, i % 100);
    }
    for i in 0..20_000u64 {
        r += &format!("{},{i}\n", i * 31 % 10_000);
    }
    let j = Job::new()
        .csv("l", "id = \"int\"\nk = \"int\"\namt = \"decimal(18, 2)\"", &l)
        .csv("r", "k = \"int\"\nv = \"int\"", &r)
        .node("j", "transform.join", "left = \"l\"\nright = \"r\"\nkeys = [\"k\"]\nhow = \"left\"\non_duplicate = \"keep_all\"")
        // Keeps whichever row comes last, so it shows any change of order.
        .node("d", "transform.dedup", "input = \"j\"\nkeys = [\"id\"]")
        .node("a", "transform.aggregate", "input = \"j\"\ngroup_by = [\"k\"]\n[results]\ntotal = \"sum(amt)\"\nn = \"count(*)\"")
        .node("u", "transform.union", "inputs = [\"j\", \"j\"]\nmode = \"distinct\"")
        .node("m", "transform.map", "input = \"j\"\n[outputs.even]\nwhen = \"id % 2 = 0\"\nunmapped = \"passthrough\"\nmapping = \"\"\"\n| target | type | expr | note |\n|---|---|---|---|\n| twice | int64 | v * 2 | |\n\"\"\"")
        .out("om", "m.even")
        .out("oj", "j")
        .out("od", "d")
        .out("oa", "a")
        .out("ou", "u");
    let mut first: Option<Vec<String>> = None;
    for (threads, mem) in [(1, 1024), (8, 1024), (8, 64), (3, 128), (8, 1024)] {
        let cfg = EngineConfig { target_partitions: threads, memory_limit_mb: mem, ..Default::default() };
        j.run_with(&cfg).await.unwrap();
        let files: Vec<String> = ["oj", "od", "oa", "ou", "om"].iter().map(|f| j.read(f)).collect();
        // Dedup groups by key when it runs out of memory, so only its rows are fixed, not their order.
        let mut kept: Vec<&str> = files[1].lines().collect();
        kept.sort_unstable();
        let kept = kept.join("\n");
        let files: Vec<String> =
            files.iter().enumerate().map(|(i, f)| if i == 1 { kept.clone() } else { f.clone() }).collect();
        match &first {
            None => first = Some(files),
            Some(f) => {
                for (i, (a, b)) in f.iter().zip(&files).enumerate() {
                    let line = a.lines().zip(b.lines()).position(|(a, b)| a != b);
                    assert!(a == b, "output {i} differs at line {line:?} with {threads} threads and {mem} MB");
                }
            }
        }
    }
    assert!(first.unwrap()[0].lines().count() > 60_000);
}

fn lookup(settings: &str) -> Job {
    Job::new()
        .csv("m", "id = \"int\"\nccy = \"string\"\nd = \"date\"", "id,ccy,d\n1,USD,2026-01-15\n2,USD,2026-03-01\n3,EUR,2026-01-15\n")
        .csv(
            "fx",
            "code = \"string\"\neff_from = \"date\"\neff_to = \"date?\"\nrate = \"decimal(9, 2)\"",
            "code,eff_from,eff_to,rate\nUSD,2026-01-01,2026-02-01,7.80\nUSD,2026-02-01,,7.90\n",
        )
        .node("k", "transform.lookup", &format!("main = \"m\"\nref = \"fx\"\n{settings}"))
        .out("o", "k")
}

#[tokio::test]
async fn one_lookup_node_does_equality_and_ranges() {
    let range = "keys = [\"ccy = code\"]\nselect = [\"rate\"]\n@\n[range]\nvalue = \"d\"\nfrom = \"eff_from\"\n";
    let expected = "id,ccy,d,rate\n1,USD,2026-01-15,7.80\n2,USD,2026-03-01,7.90\n3,EUR,2026-01-15,\n";
    let j = lookup(&(range.replace('@', "") + "to = \"eff_to\""));
    j.run().await.unwrap();
    assert_eq!(j.read("o"), expected);
    let j = lookup(&range.replace('@', ""));
    j.run().await.unwrap();
    assert_eq!(j.read("o"), expected, "without 'to' the latest start applies");

    let j = lookup(&range.replace('@', "on_miss = \"reject\"")).out("rej", "k.reject");
    j.run().await.unwrap();
    assert_eq!(j.read("rej"), "id,ccy,d,_reject_reason\n3,EUR,2026-01-15,RANGE_LOOKUP_MISS\n");
    assert!(lookup(&range.replace('@', "on_miss = \"fail_job\"")).error().await.contains("LOOKUP_MISS: 1 rows"));

    let only_new = "keys = [\"ccy = code\"]\nselect = [\"rate\"]\nref_filter = \"rate > 7.85\"\non_miss = \"reject\"";
    let j = lookup(only_new).out("rej", "k.reject");
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "id,ccy,d,rate\n1,USD,2026-01-15,7.90\n2,USD,2026-03-01,7.90\n");
    assert_eq!(j.read("rej"), "id,ccy,d,_reject_reason\n3,EUR,2026-01-15,LOOKUP_MISS\n");
    let e = lookup("keys = [\"ccy = code\"]").error().await;
    assert!(e.contains("DUPLICATE_KEYS"), "{e}");
}

#[tokio::test]
async fn aggregate_keeps_amounts_exact() {
    let j = Job::new()
        .csv("s", "ccy = \"string\"\namt = \"decimal(18, 2)?\"\nn = \"int\"", "ccy,amt,n\nUSD,0.10,1\nHKD,5.00,2\nUSD,0.20,2\nUSD,,2\n")
        .node("a", "transform.aggregate", "input = \"s\"\ngroup_by = [\"ccy\"]\n[results]\ntotal = \"sum(amt)\"\nn_rows = \"count(*)\"\nn_amt = \"count(amt)\"\nkinds = \"count_distinct(n)\"\nmean = \"avg(n)\"\ntop = \"max(amt)\"")
        .out("o", "a");
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "ccy,total,n_rows,n_amt,kinds,mean,top\nHKD,5.00,1,1,1,2.0000,5.00\nUSD,0.30,3,2,2,1.6666,0.20\n");
    let bad = |r: &str| {
        Job::new().csv("s", "ccy = \"string\"", "ccy\nUSD\n").node("a", "transform.aggregate", &format!("input = \"s\"\n[results]\n{r}")).out("o", "a")
    };
    assert!(bad("t = \"sum(ccy)\"").error().await.contains("needs a number"));
    assert!(bad("t = \"sum(CCY)\"").error().await.contains("did you mean 'ccy'"));
    assert!(bad("t = \"median(ccy)\"").error().await.contains("cannot read result"));
}

#[tokio::test]
async fn union_all_and_distinct_align_by_name() {
    let two = |b_schema: &str, b: &str, extra: &str| {
        Job::new()
            .csv("a", "id = \"int\"\namt = \"decimal(18, 2)\"", "id,amt\n2,1.00\n1,2.50\n2,1.00\n")
            .csv("b", b_schema, b)
            .node("u", "transform.union", &format!("inputs = [\"a\", \"b\"]\n{extra}"))
            .out("o", "u")
    };
    let b = ("amt = \"decimal(9, 4)\"\nid = \"int\"", "amt,id\n1.0000,2\n");
    let j = two(b.0, b.1, "");
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "id,amt\n2,1.0000\n1,2.5000\n2,1.0000\n2,1.0000\n");
    let j = two(b.0, b.1, "mode = \"distinct\"");
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "id,amt\n1,2.5000\n2,1.0000\n");
    let e = two("amt = \"string\"\nid = \"int\"", "amt,id\n1.0000,2\n", "").error().await;
    assert!(e.contains("UNION_TYPE_MISMATCH") && e.contains("'amt'"), "{e}");
    let e = two("id = \"int\"", "id\n7\n", "").error().await;
    assert!(e.contains("'b' has no amt"), "{e}");
    let j = two("id = \"int\"", "id\n7\n", "missing_columns = \"null_fill\"");
    j.run().await.unwrap();
    assert!(j.read("o").ends_with("7,\n"));
}

#[tokio::test]
async fn unknown_settings_and_columns_are_named() {
    let e = join(ORDERS, CUST, "keys = [\"cust\"]\nalow_duplicates = true").error().await;
    assert!(e.contains("unknown setting 'alow_duplicates'"), "{e}");
    let e = join(ORDERS, CUST, "keys = [\"custt\"]").error().await;
    assert!(e.contains("no column 'custt'"), "{e}");
}

#[tokio::test]
async fn pii_is_followed_through_the_new_nodes() {
    let j = Job::new()
        .csv("l", "id = \"int\"\nname = \"string\"", "id,name\n1,desk\n")
        .csv("r", "id = \"int\"\nname = \"string pii\"\nhkid = \"string pii\"", "id,name,hkid\n1,Chan Tai Man,A1234567\n")
        .node("j", "transform.join", "left = \"l\"\nright = \"r\"\nkeys = [\"id\"]")
        .node("a", "transform.aggregate", "input = \"j\"\ngroup_by = [\"hkid\"]\n[results]\nany_name = \"max(name_right)\"")
        .node("u", "transform.union", "inputs = [\"a\", \"a\"]")
        .out("o", "u");
    let (ir, resolved) = j.build().unwrap();
    let p = peek_pipeline_stage(&ir, &resolved, &EngineConfig::default(), "j", 5).await.unwrap();
    assert!(p.rows[0].iter().all(|c| !c.contains("Chan") && !c.contains("A1234567")), "{:?}", p.rows);
    let p = peek_pipeline_stage(&ir, &resolved, &EngineConfig::default(), "u", 5).await.unwrap();
    assert!(p.rows[0].iter().all(|c| !c.contains("Chan") && !c.contains("A1234567")), "{:?}", p.rows);
}

#[tokio::test]
async fn pipeline_files_can_test_the_new_nodes() {
    let mut j = join(ORDERS, CUST, "keys = [\"cust\"]\nhow = \"left\"\nselect = [\"status\"]");
    j.body += "~~~~toml test\nid = \"t_join\"\ntarget = \"j\"\n[inputs]\nleft = \"\"\"\n| id | cust |\n|---|---|\n| 1 | A |\n| 2 | B |\n\"\"\"\nright = \"\"\"\n| cust | status |\n|---|---|\n| A | Y |\n\"\"\"\n[expect]\nout = \"\"\"\n| id | cust | status |\n|---|---|---|\n| 1 | A | Y |\n| 2 | B | NULL |\n\"\"\"\n~~~~\n";
    let (ir, _) = j.build().unwrap();
    let r = run_pipeline_tests(&ir).await.unwrap();
    assert_eq!(r[0].status, TestStatus::Passed);
}

#[tokio::test]
async fn three_input_join_equals_two_nodes_in_a_row() {
    let txn = ("id = \"int\"\nacct = \"string?\"", "id,acct\n1,A1\n2,A2\n3,\n4,A1\n");
    let acct = (
        "acct = \"string\"\ncust = \"string\"\ntag = \"string\"",
        "acct,cust,tag\nA1,C1,a1_first\nA1,C2,a1_second\nA2,C3,a2_only\n",
    );
    let cust = ("cust = \"string\"\ntier = \"string\"", "cust,tier\nC1,gold\nC1,vip\nC2,silver\n");
    let j = Job::new()
        .csv("txn", txn.0, txn.1)
        .csv("acct", acct.0, acct.1)
        .csv("cust", cust.0, cust.1)
        .node(
            "one",
            "transform.join",
            "left = \"txn\"\nright = \"acct\"\nkeys = [\"acct\"]\nhow = \"left\"\non_duplicate = \"keep_all\"\nselect = [\"cust\", \"tag\"]\n\
             [[more]]\nright = \"cust\"\nkeys = [\"cust\"]\nhow = \"left\"\non_duplicate = \"keep_all\"\nselect = [\"tier\"]",
        )
        .node(
            "j1",
            "transform.join",
            "left = \"txn\"\nright = \"acct\"\nkeys = [\"acct\"]\nhow = \"left\"\non_duplicate = \"keep_all\"\nselect = [\"cust\", \"tag\"]",
        )
        .node(
            "j2",
            "transform.join",
            "left = \"j1\"\nright = \"cust\"\nkeys = [\"cust\"]\nhow = \"left\"\non_duplicate = \"keep_all\"\nselect = [\"tier\"]",
        )
        .out("o_one", "one")
        .out("o_two", "j2");
    j.run().await.unwrap();
    let expected = "\
id,acct,cust,tag,tier
1,A1,C1,a1_first,gold
1,A1,C1,a1_first,vip
1,A1,C2,a1_second,silver
2,A2,C3,a2_only,
3,,,,
4,A1,C1,a1_first,gold
4,A1,C1,a1_first,vip
4,A1,C2,a1_second,silver
";
    assert_eq!(j.read("o_one"), expected);
    assert_eq!(j.read("o_one"), j.read("o_two"));

    // Also check full join order across 3 inputs vs 2 nodes in a row.
    let acct_csv = format!("{}A9,C9,a9_only\n", acct.1);
    let cust_csv = format!("{}C8,plat\n", cust.1);
    let acct_extra = (acct.0, acct_csv.as_str());
    let cust_extra = (cust.0, cust_csv.as_str());
    let jf = Job::new()
        .csv("txn", txn.0, txn.1)
        .csv("acct", acct_extra.0, acct_extra.1)
        .csv("cust", cust_extra.0, cust_extra.1)
        .node(
            "one",
            "transform.join",
            "left = \"txn\"\nright = \"acct\"\nkeys = [\"acct\"]\nhow = \"full\"\non_duplicate = \"keep_all\"\nselect = [\"cust\", \"tag\"]\n\
             [[more]]\nright = \"cust\"\nkeys = [\"cust\"]\nhow = \"full\"\non_duplicate = \"keep_all\"\nselect = [\"tier\"]",
        )
        .node(
            "j1",
            "transform.join",
            "left = \"txn\"\nright = \"acct\"\nkeys = [\"acct\"]\nhow = \"full\"\non_duplicate = \"keep_all\"\nselect = [\"cust\", \"tag\"]",
        )
        .node(
            "j2",
            "transform.join",
            "left = \"j1\"\nright = \"cust\"\nkeys = [\"cust\"]\nhow = \"full\"\non_duplicate = \"keep_all\"\nselect = [\"tier\"]",
        )
        .out("o_one", "one")
        .out("o_two", "j2");
    jf.run().await.unwrap();
    assert_eq!(jf.read("o_one"), jf.read("o_two"));
}

#[tokio::test]
async fn multi_input_join_inherits_keys_how_and_trim() {
    let j = Job::new()
        .csv("l", "k = \"string\"\na = \"int\"", "k,a\nA,1\nB,2\n")
        .csv("r1", "k = \"string\"\nb = \"int\"", "k,b\nA,10\n")
        .csv("r2_raw", "k = \"string\"\nc = \"int\"", "k,c\nA,100\n")
        .node("r2", "transform.sql", "sql = \"SELECT k || '  ' AS k, c FROM main\"\n[inputs]\nmain = \"r2_raw\"")
        .node(
            "j",
            "transform.join",
            "left = \"l\"\nright = \"r1\"\nkeys = [\"k\"]\nhow = \"left\"\ntrim_keys = true\non_duplicate = \"keep_all\"\n\
             [[more]]\nright = \"r2\"",
        )
        .out("o", "j");
    let s = j.run().await.unwrap();
    assert!(s.warnings.is_empty(), "{:?}", s.warnings);
    assert_eq!(j.read("o"), "k,a,b,c\nA,1,10,100\nB,2,,\n");

    // `on_duplicate` is NOT inherited: duplicates in [[more]] still fail by default.
    let e = Job::new()
        .csv("l", "k = \"string\"\na = \"int\"", "k,a\nA,1\n")
        .csv("r1", "k = \"string\"\nb = \"int\"", "k,b\nA,10\nA,11\n")
        .csv("r2", "k = \"string\"\nc = \"int\"", "k,c\nA,100\nA,101\n")
        .node(
            "j",
            "transform.join",
            "left = \"l\"\nright = \"r1\"\nkeys = [\"k\"]\nhow = \"left\"\non_duplicate = \"keep_all\"\n\
             [[more]]\nright = \"r2\"",
        )
        .out("o", "j")
        .error()
        .await;
    assert!(e.contains("DUPLICATE_KEYS"), "{e}");
}

#[tokio::test]
async fn multi_input_lookup_rejects_range_and_mixed_on_miss() {
    let m = (
        "id = \"int\"\nccy = \"string\"\nbr = \"string\"\nd = \"date\"",
        "id,ccy,br,d\n\
         1,USD,B1,2026-01-15\n\
         2,EUR,B1,2026-01-15\n\
         3,USD,B1,2025-12-01\n\
         4,JPY,B2,2026-01-15\n\
         5,USD,B9,2026-01-15\n\
         6,USD,B1,2026-03-01\n",
    );
    let fx = ("ccy = \"string\"\nrate = \"decimal(9, 2)\"", "ccy,rate\nUSD,7.80\n");
    let branch = (
        "br = \"string\"\nvalid_from = \"date\"\nvalid_to = \"date?\"\nregion = \"string\"",
        "br,valid_from,valid_to,region\nB1,2026-01-01,2026-02-01,HK\nB1,2026-02-01,,KL\n",
    );
    let base = |settings: &str| {
        Job::new()
            .csv("m", m.0, m.1)
            .csv("fx", fx.0, fx.1)
            .csv("branch", branch.0, branch.1)
            .node("k", "transform.lookup", &format!("main = \"m\"\nref = \"fx\"\n{settings}"))
            .out("o", "k")
            .out("rej", "k.reject")
    };

    // Reject at both steps (on_miss inherited by [[more]]), with [more.range].
    let j = base(
        "keys = [\"ccy\"]\nselect = [\"rate\"]\non_miss = \"reject\"\n\
         [[more]]\nref = \"branch\"\nkeys = [\"br\"]\nselect = [\"region\"]\n\
         [more.range]\nvalue = \"d\"\nfrom = \"valid_from\"\nto = \"valid_to\"",
    );
    let s = j.run().await.unwrap();
    assert!(!s.warnings.iter().any(|w| w.contains("no node reads")), "{:?}", s.warnings);
    assert_eq!(
        j.read("o"),
        "id,ccy,br,d,rate,region\n1,USD,B1,2026-01-15,7.80,HK\n6,USD,B1,2026-03-01,7.80,KL\n"
    );
    // Reject output has main's columns + _reject_reason: step 1 rejects first, then step 2, each in main order.
    assert_eq!(
        j.read("rej"),
        "id,ccy,br,d,_reject_reason\n\
         2,EUR,B1,2026-01-15,LOOKUP_MISS: fx\n\
         4,JPY,B2,2026-01-15,LOOKUP_MISS: fx\n\
         3,USD,B1,2025-12-01,LOOKUP_MISS: branch\n\
         5,USD,B9,2026-01-15,LOOKUP_MISS: branch\n"
    );

    // Mix of null_fill (step 1) and reject (step 2): step 1 misses still proceed to step 2.
    let j = base(
        "keys = [\"ccy\"]\nselect = [\"rate\"]\non_miss = \"null_fill\"\n\
         [[more]]\nref = \"branch\"\nkeys = [\"br\"]\nselect = [\"region\"]\non_miss = \"reject\"\n\
         [more.range]\nvalue = \"d\"\nfrom = \"valid_from\"\nto = \"valid_to\"",
    );
    j.run().await.unwrap();
    assert_eq!(
        j.read("o"),
        "id,ccy,br,d,rate,region\n\
         1,USD,B1,2026-01-15,7.80,HK\n\
         2,EUR,B1,2026-01-15,,HK\n\
         6,USD,B1,2026-03-01,7.80,KL\n"
    );
    assert_eq!(
        j.read("rej"),
        "id,ccy,br,d,_reject_reason\n\
         3,USD,B1,2025-12-01,LOOKUP_MISS: branch\n\
         4,JPY,B2,2026-01-15,LOOKUP_MISS: branch\n\
         5,USD,B9,2026-01-15,LOOKUP_MISS: branch\n"
    );

    // on_miss = "fail_job" on step 2 fails for rows reaching step 2 (rows rejected by step 1 do not reach it).
    let e = base(
        "keys = [\"ccy\"]\nselect = [\"rate\"]\non_miss = \"reject\"\n\
         [[more]]\nref = \"branch\"\nkeys = [\"br\"]\nselect = [\"region\"]\non_miss = \"fail_job\"\n\
         [more.range]\nvalue = \"d\"\nfrom = \"valid_from\"\nto = \"valid_to\"",
    )
    .error()
    .await;
    assert!(e.contains("LOOKUP_MISS: 2 rows of 'm' have no match in 'branch'"), "{e}");

    // Omitted keys in a [[more]] block that has its own [more.range] still inherits keys from the node.
    let j = Job::new()
        .csv("m", m.0, "id,ccy,br,d\n1,USD,B1,2026-01-15\n6,USD,B1,2026-03-01\n")
        .csv("fx", fx.0, fx.1)
        .csv(
            "spread",
            "ccy = \"string\"\nvalid_from = \"date\"\nspread = \"decimal(9, 2)\"",
            "ccy,valid_from,spread\nUSD,2026-01-01,0.05\nUSD,2026-02-01,0.10\n",
        )
        .node(
            "k",
            "transform.lookup",
            "main = \"m\"\nref = \"fx\"\nkeys = [\"ccy\"]\nselect = [\"rate\"]\n\
             [[more]]\nref = \"spread\"\nselect = [\"spread\"]\n\
             [more.range]\nvalue = \"d\"\nfrom = \"valid_from\"",
        )
        .out("o", "k")
        .out("rej", "k.reject");
    j.run().await.unwrap();
    assert_eq!(
        j.read("o"),
        "id,ccy,br,d,rate,spread\n1,USD,B1,2026-01-15,7.80,0.05\n6,USD,B1,2026-03-01,7.80,0.10\n"
    );
    // Empty reject table still exists with main's columns + _reject_reason.
    assert_eq!(j.read("rej"), "id,ccy,br,d,_reject_reason\n");
}

#[tokio::test]
async fn multi_input_errors_name_the_block_and_problem() {
    let three = |settings: &str| {
        Job::new()
            .csv("l", "k = \"string\"\nname = \"string\"", "k,name\nA,l_name\n")
            .csv("r1", "k = \"string\"\nname = \"string\"", "k,name\nA,r1_name\n")
            .csv("r2", "k = \"string\"\nname = \"string\"", "k,name\nA,r2_name\n")
            .node("j", "transform.join", &format!("left = \"l\"\nright = \"r1\"\n{settings}"))
            .out("o", "j")
    };

    let e = three("keys = [\"k\"]\n[[more]]\nright = \"r2\"\nunknown_opt = true").error().await;
    assert!(e.contains("[[more]] 1:") && e.contains("unknown setting 'unknown_opt'"), "{e}");

    let e = three("keys = [\"k\"]\nmore = \"r2\"").error().await;
    assert!(e.contains("list of tables"), "{e}");

    let e = three("keys = [\"k\"]\n[[more]]\nright = \"\"").error().await;
    assert!(e.contains("[[more]] 1:") && e.contains("not filled in"), "{e}");

    let e = three("keys = [\"k\"]\nselect = []\n[[more]]\nright = \"r2\"\nkeys = [\"missing_left = k\"]").error().await;
    assert!(e.contains("the result so far") && e.contains("no column 'missing_left'") && !e.contains("__step_"), "{e}");

    let e = three("keys = [\"k\"]\n[[more]]\nright = \"r2\"\nkeys = [\"k = missing_right\"]").error().await;
    assert!(e.contains("no column 'missing_right'") && e.contains("r2"), "{e}");

    // Three tables with column `name`: step 1 creates `name_right`, step 2 clashes on `name_right`.
    let e = three("keys = [\"k\"]\n[[more]]\nright = \"r2\"").error().await;
    assert!(e.contains("two output columns would be called 'name_right'"), "{e}");
}

#[tokio::test]
async fn multi_input_lookup_reject_connected_and_unconnected() {
    let build = |with_rej_sink: bool| {
        let j = Job::new()
            .csv("m", "id = \"int\"\na = \"string\"\nb = \"string\"", "id,a,b\n1,A1,B1\n2,A9,B1\n3,A1,B9\n")
            .csv("r1", "a = \"string\"\nv1 = \"int\"", "a,v1\nA1,10\n")
            .csv("r2", "b = \"string\"\nv2 = \"int\"", "b,v2\nB1,20\n")
            .node(
                "k",
                "transform.lookup",
                "main = \"m\"\nref = \"r1\"\nkeys = [\"a\"]\non_miss = \"reject\"\n[[more]]\nref = \"r2\"\nkeys = [\"b\"]",
            )
            .out("o", "k");
        if with_rej_sink { j.out("rej", "k.reject") } else { j }
    };

    let wired = build(true);
    let s = wired.run().await.unwrap();
    assert!(!s.warnings.iter().any(|w| w.contains("no node reads")), "{:?}", s.warnings);
    assert_eq!(wired.read("o"), "id,a,b,v1,v2\n1,A1,B1,10,20\n");
    assert_eq!(
        wired.read("rej"),
        "id,a,b,_reject_reason\n2,A9,B1,LOOKUP_MISS: r1\n3,A1,B9,LOOKUP_MISS: r2\n"
    );

    let unwired = build(false);
    let s = unwired.run().await.unwrap();
    assert_eq!(unwired.read("o"), "id,a,b,v1,v2\n1,A1,B1,10,20\n");
    assert!(s.warnings.iter().any(|w| w.contains("no node reads 'k.reject'")), "{:?}", s.warnings);
}

#[tokio::test]
async fn multi_input_memory_starved_equals_in_memory() {
    let pad1 = "x".repeat(1400);
    let pad2 = "y".repeat(1400);
    let mut l = String::from("id,k1,k2,pad\n");
    for i in 0..10_000u64 {
        let k1 = if i % 10 == 0 { String::new() } else { format!("{}", (i * 7919) % 25_000) };
        let k2 = if i % 7 == 0 { String::new() } else { format!("{}", (i * 31) % 25_000) };
        l += &format!("{i},{k1},{k2},p{i}\n");
    }
    let mut r1 = String::from("k1,v1,p1\n");
    let mut r2 = String::from("k2,v2,p2\n");
    for i in 0..24_000u64 {
        r1 += &format!("{i},{},{pad1}\n", i + 1);
        r2 += &format!("{i},{},{pad2}\n", i + 2);
    }
    let job = Job::new()
        .csv("l", "id = \"int\"\nk1 = \"int?\"\nk2 = \"int?\"\npad = \"string\"", &l)
        .csv("r1", "k1 = \"int\"\nv1 = \"int\"\np1 = \"string\"", &r1)
        .csv("r2", "k2 = \"int\"\nv2 = \"int\"\np2 = \"string\"", &r2)
        .node(
            "j",
            "transform.join",
            "left = \"l\"\nright = \"r1\"\nkeys = [\"k1\"]\nhow = \"left\"\n\
             [[more]]\nright = \"r2\"\nkeys = [\"k2\"]",
        )
        .node(
            "k",
            "transform.lookup",
            "main = \"l\"\nref = \"r1\"\nkeys = [\"k1\"]\non_miss = \"reject\"\n\
             [[more]]\nref = \"r2\"\nkeys = [\"k2\"]",
        )
        .out("oj", "j")
        .out("ok", "k")
        .out("om", "k.reject");
    let outs = ["oj", "ok", "om"];
    let mut expected: Option<Vec<String>> = None;
    for (threads, mem) in [(4, 512), (8, 64)] {
        let cfg = EngineConfig { target_partitions: threads, memory_limit_mb: mem, ..Default::default() };
        job.run_with(&cfg).await.unwrap();
        let files: Vec<String> = outs.iter().map(|o| job.read(o)).collect();
        let e = expected.get_or_insert_with(|| files.clone());
        for ((name, a), b) in outs.iter().zip(e.iter()).zip(&files) {
            let line = a.lines().zip(b.lines()).position(|(a, b)| a != b);
            assert!(a == b, "{name} differs at line {line:?} with {threads} threads and {mem} MB");
        }
    }
    let files = expected.unwrap();
    assert_eq!(files[0].lines().count() - 1, 10_000);
    assert_eq!((files[1].lines().count() - 1) + (files[2].lines().count() - 1), 10_000);
    let r1_last = files[2].lines().collect::<Vec<_>>().into_iter().rposition(|l| l.ends_with("LOOKUP_MISS: r1")).unwrap();
    let r2_first = files[2].lines().position(|l| l.ends_with("LOOKUP_MISS: r2")).unwrap();
    assert!(r1_last < r2_first, "step 1 misses must all come before step 2 misses");
}

#[tokio::test]
async fn pipeline_files_can_test_three_input_join_with_right2() {
    let mut j = Job::new()
        .csv("txn", "id = \"int\"\nacct = \"string\"", "id,acct\n1,A1\n")
        .csv("acct", "acct = \"string\"\ncust = \"string\"", "acct,cust\nA1,C1\n")
        .csv("cust", "cust = \"string\"\nname = \"string\"", "cust,name\nC1,Ann\n")
        .node(
            "j",
            "transform.join",
            "left = \"txn\"\nright = \"acct\"\nkeys = [\"acct\"]\nhow = \"left\"\nselect = [\"cust\"]\n\
             [[more]]\nright = \"cust\"\nkeys = [\"cust\"]\nselect = [\"name\"]",
        )
        .out("o", "j");
    j.body += r#"~~~~toml test
id = "t_j3"
target = "j"
~~~~

#### Input: `t_j3.left`

| id | acct |
|---:|---|
| 1 | A1 |
| 2 | A2 |

#### Input: `t_j3.right`

| acct | cust |
|---|---|
| A1 | C1 |

#### Input: `t_j3.right2`

| cust | name |
|---|---|
| C1 | Ann |

#### Expect: `t_j3.out`

| id | acct | cust | name |
|---:|---|---|---|
| 1 | A1 | C1 | Ann |
| 2 | A2 | NULL | NULL |
"#;
    let (ir, _) = j.build().unwrap();
    let r = run_pipeline_tests(&ir).await.unwrap();
    assert_eq!(r[0].status, TestStatus::Passed);
}

// --- PostgreSQL ---------------------------------------------------------------------------------

struct Pg {
    client: connectors::postgres::Client,
    schema: String,
    toml: String,
}

/// A schema of its own for each test.
async fn pg(name: &str) -> Pg {
    let at = std::env::var("CLEARPIPE_TEST_PG").expect("set CLEARPIPE_TEST_PG=host:port:database:user");
    let p: Vec<&str> = at.split(':').collect();
    let toml = format!(
        "[dev.db]\ntype = \"postgres\"\nhost = \"{}\"\nport = {}\ndatabase = \"{}\"\nuser = \"{}\"\npassword_env = \"CLEARPIPE_TEST_PG_PASSWORD\"\n",
        p[0], p[1], p[2], p[3]
    );
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("connections.toml"), &toml).unwrap();
    let c = &ir::load_connections(d.path(), "dev").unwrap()["db"];
    let client = connectors::postgres::connect(c, "Asia/Hong_Kong").await.unwrap();
    let schema = format!("cp_test_{name}");
    client.batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE; CREATE SCHEMA {schema}")).await.unwrap();
    Pg { client, schema, toml }
}

impl Pg {
    async fn sql(&self, sql: &str) {
        self.client.batch_execute(&sql.replace('@', &self.schema)).await.unwrap();
    }

    /// Rows as text, one line each.
    async fn rows(&self, sql: &str) -> String {
        let sql = format!("SELECT coalesce(string_agg(q::text, ' ' ORDER BY q::text), '') FROM ({}) q", sql.replace('@', &self.schema));
        self.client.query_one(&sql, &[]).await.unwrap().get(0)
    }

    fn job(&self) -> Job {
        let j = Job::new();
        fs::write(j.path().join("connections.toml"), &self.toml).unwrap();
        j
    }

    fn sink(&self, j: Job, settings: &str) -> Job {
        j.node("w", "sink.db", &format!("input = \"s\"\nconnection = \"db\"\ntable = \"{}.t\"\n{settings}", self.schema))
    }
}

const ROWS: (&str, &str) = ("id = \"int\"\namt = \"decimal(18, 2)?\"\nd = \"date?\"\nnote = \"string?\"", "id,amt,d,note\n1,10.50,2026-12-23,\"tab\there \\ \"\"q\"\"\"\n2,,,\n3,-0.01,2026-01-01,中文\n");
const TABLE: &str = "CREATE TABLE @.t (id bigint PRIMARY KEY, amt numeric(18,2), d date, note text)";

#[tokio::test]
#[ignore = "needs PostgreSQL"]
async fn pg_types_survive_a_round_trip() {
    let p = pg("types").await;
    p.sql("CREATE TABLE @.src (i2 smallint, i4 int, i8 bigint, n numeric(20,4), open numeric(12,10), b bool, d date, ts timestamp, tz timestamptz, c char(5), v varchar(9), u uuid, j jsonb);
           INSERT INTO @.src VALUES (1, 2, 3, 12345678.9012, 0.5, true, '1969-12-31', '2026-12-23 10:00:00.123456', '2026-12-23 02:00:00+00', 'ab', 'x', '00000000-0000-0000-0000-000000000001', '{\"a\": 1}'), (null, null, null, -0.0001, null, null, null, null, null, null, null, null, null);
           CREATE TABLE @.t (LIKE @.src)").await;
    let j = p.job().node("s", "source.db", &format!("connection = \"db\"\ntable = \"{}.src\"", p.schema)).out("o", "s");
    let j = p.sink(j, "");
    let s = j.run().await.unwrap();
    assert!(j.read("o").contains("1,2,3,12345678.9012,0.5000000000,true,1969-12-31,2026-12-23T10:00:00.123456,2026-12-23T10:00:00,ab,x,"), "{}", j.read("o"));
    assert_eq!(p.rows("SELECT * FROM @.t").await, p.rows("SELECT * FROM @.src").await);
    assert_eq!(s.sinks.iter().find(|s| s.stage_id == "w").unwrap().method.as_deref(), Some("COPY"));
}

#[tokio::test]
#[ignore = "needs PostgreSQL"]
async fn pg_write_modes() {
    let p = pg("modes").await;
    p.sql(TABLE).await;
    p.sql("INSERT INTO @.t VALUES (1, 1, null, 'old'), (9, 9, null, 'keep')").await;
    let csv = || p.job().csv("s", ROWS.0, ROWS.1);
    let method = |s: RunSummary| s.sinks[0].method.clone().unwrap();

    let e = p.sink(csv(), "").error().await;
    assert!(e.contains("23505") && e.contains("nothing was changed"), "{e}");
    assert_eq!(p.rows("SELECT id FROM @.t").await, "(1) (9)");

    let j = p.sink(csv(), "mode = \"merge\"\nkeys = [\"id\"]");
    assert_eq!(method(j.run().await.unwrap()), "COPY + merge");
    let merged = p.rows("SELECT id, amt FROM @.t").await;
    assert_eq!(merged, "(1,10.50) (2,) (3,-0.01) (9,9.00)");
    assert_eq!(p.rows("SELECT note FROM @.t WHERE id = 1").await, r#"("tab	here \\ ""q""")"#);
    j.run().await.unwrap();
    assert_eq!(p.rows("SELECT id, amt FROM @.t").await, merged, "a rerun changes nothing");

    let j = p.sink(csv(), "mode = \"truncate\"\npost_sql = \"UPDATE @S@.t SET note = CAST($biz_date AS text) WHERE id = 2\"".replace("@S@", &p.schema).as_str());
    assert_eq!(method(j.run().await.unwrap()), "TRUNCATE + COPY");
    assert_eq!(p.rows("SELECT id FROM @.t").await, "(1) (2) (3)");
    assert_eq!(p.rows("SELECT note FROM @.t WHERE id = 2").await, "(2026-12-23)");

    p.sql("CREATE TABLE @.child (id bigint REFERENCES @.t)").await;
    let j = p.sink(csv(), "mode = \"truncate\"");
    assert_eq!(method(j.run().await.unwrap()), "DELETE + COPY", "TRUNCATE is refused on a referenced table");
}

#[tokio::test]
#[ignore = "needs PostgreSQL"]
async fn pg_problems_are_found_before_anything_is_written() {
    let p = pg("checks").await;
    let csv = || p.job().csv("s", ROWS.0, ROWS.1);
    let e = p.sink(csv(), "").error().await;
    assert!(e.contains("does not exist") && e.contains("\"amt\" numeric(18, 2)"), "{e}");
    p.sql("CREATE TABLE @.t (id bigint, amt numeric(18,1), d date, must text NOT NULL)").await;
    let e = p.sink(csv(), "").error().await;
    for part in ["'amt': an amount with 2 decimal places", "no column 'note'", "'must' must have a value"] {
        assert!(e.contains(part), "{part} not in: {e}");
    }
    p.sql("DROP TABLE @.t; CREATE TABLE @.t (id bigint, amt numeric(18,2), d date, note text)").await;
    let e = p.sink(csv(), "mode = \"merge\"\nkeys = [\"id\"]").error().await;
    assert!(e.contains("CREATE UNIQUE INDEX"), "{e}");
    p.sql("CREATE UNIQUE INDEX ON @.t (id)").await;
    let twice = p.job().csv("s", "id = \"int\"", "id\n1\n1\n");
    assert!(p.sink(twice, "mode = \"merge\"\nkeys = [\"id\"]").error().await.contains("DUPLICATE_KEYS"));
}

#[tokio::test]
#[ignore = "needs PostgreSQL"]
async fn pg_and_files_change_together_or_not_at_all() {
    let p = pg("atomic").await;
    p.sql(TABLE).await;
    p.sql("CREATE TABLE @.u (id bigint CHECK (id < 3), amt numeric(18,2), d date, note text)").await;
    let two = |p: &Pg| {
        let j = p.job().csv("s", ROWS.0, ROWS.1).out("o", "s");
        p.sink(j, "").node("x", "sink.db", &format!("input = \"s\"\nconnection = \"db\"\ntable = \"{}.u\"", p.schema))
    };
    let j = two(&p);
    assert!(j.error().await.contains("23514"));
    assert!(!j.path().join("o.csv").exists());
    assert_eq!(p.rows("SELECT id FROM @.t").await, "", "the first table is rolled back too");

    let mut j = two(&p);
    p.sql("ALTER TABLE @.u DROP CONSTRAINT u_id_check").await;
    j.body += "~~~~toml test\nid = \"c\"\ntype = \"contract\"\nassert = \"s.COUNT() == w.COUNT() + x.COUNT()\"\non_fail = \"fail_job\"\n~~~~\n";
    assert!(j.error().await.contains("RECONCILIATION_CONTRACT_FAILED"));
    assert_eq!(p.rows("SELECT id FROM @.t").await, "");

    let s = two(&p).run().await.unwrap();
    assert_eq!(p.rows("SELECT id FROM @.u").await, "(1) (2) (3)");
    let audit = fs::read_to_string(s.audit_bundle_path.unwrap()).unwrap_or_default();
    assert!(audit.is_empty() || audit.contains("\"method\": \"COPY\""), "{audit}");
}

#[tokio::test]
#[ignore = "needs PostgreSQL"]
async fn pg_source_runs_sql_with_parameters_read_only() {
    let p = pg("source").await;
    p.sql(TABLE).await;
    p.sql("INSERT INTO @.t SELECT g, g / 100.0, date '2026-12-20' + (g % 5)::int, 'n' || g FROM generate_series(1, 50000) g").await;
    let j = |sql: &str, rest: &str| {
        p.job().node("s", "source.db", &format!("connection = \"db\"\nsql = \"{}\"\n{rest}", sql.replace('@', &p.schema))).out("o", "s")
    };
    let ok = j("SELECT id, amt FROM @.t WHERE d = $biz_date ORDER BY id DESC -- newest first", "");
    ok.run().await.unwrap();
    let out = ok.read("o");
    assert_eq!((out.lines().count(), out.lines().nth(1)), (10_001, Some("49998,499.98")));
    assert!(j("DELETE FROM @.t RETURNING id", "").run().await.is_err());
    assert!(j("SELECT 1 AS a, 2 AS a", "").error().await.contains("two columns called 'a'"));
    assert!(j("SELECT id, note FROM @.t", "[schema]\nnote = \"int\"").error().await.contains("declares 'note' as int64"));
    assert!(j("SELECT 1/3.0 AS x", "").error().await.contains("decimal places"), "never rounded");
    assert_eq!(p.rows("SELECT count(*) FROM @.t").await, "(50000)");
}

#[test]
fn connections_never_hold_passwords() {
    let d = tempfile::tempdir().unwrap();
    let write = |extra: &str| {
        fs::write(d.path().join("connections.toml"), format!("[dev.dwh]\ntype = \"postgres\"\nhost = \"db.bank\"\ndatabase = \"d\"\nuser = \"u\"\n{extra}")).unwrap();
        ir::load_connections(d.path(), "dev")
    };
    let c = &write("").unwrap()["dwh"];
    assert!(c.tls && c.port == 5432 && c.password_env == "DWH_PASSWORD");
    assert!(write("password = \"x\"").unwrap_err().to_string().contains("environment variable"));
    assert!(write("prot = 5").unwrap_err().to_string().contains("'prot'"));
}

#[tokio::test]
async fn keep_first_picks_the_same_row_whatever_the_input_order() {
    let rows = ["C1,2026-01-01,1,old", "C1,2026-03-01,1,b", "C1,2026-03-01,2,new", "C1,2026-03-01,2,older", "C2,,9,x", "C2,2026-01-01,1,y", ",2026-01-01,1,none"];
    let run = |rows: Vec<&str>, how: &str, order: &str| {
        let data = format!("cust,upd,seq,status\n{}\n", rows.join("\n"));
        Job::new()
            .csv("o", "id = \"int\"\ncust = \"string?\"", "id,cust\n1,C2\n2,C1\n3,C1\n4,\n")
            .csv("c", "cust = \"string?\"\nupd = \"date?\"\nseq = \"int\"\nstatus = \"string\"", &data)
            .node("j", "transform.join", &format!(
                "left = \"o\"\nright = \"c\"\nkeys = [\"cust\"]\nhow = \"{how}\"\nselect = [\"status\"]\non_duplicate = \"keep_first\"\norder_by = [{order}]"
            ))
            .out("out", "j")
    };
    let backwards: Vec<&str> = rows.iter().rev().copied().collect();
    let two = "\"upd desc\", \"seq asc\"";
    for order in [rows.to_vec(), backwards.clone()] {
        let j = run(order, "left", two);
        let summary = j.run().await.unwrap();
        // An empty date is never the latest.
        assert_eq!(j.read("out"), "id,cust,status\n1,C2,y\n2,C1,b\n3,C1,b\n4,,\n");
        let warnings = summary.warnings.join("\n");
        assert!(warnings.contains("2 keys appear more than once") && warnings.contains("upd desc, seq asc"), "{warnings}");
        assert!(!warnings.contains("several rows come first"), "{warnings}");
    }
    // Two rows tie on both columns: the next column decides, and a warning says so.
    for order in [rows.to_vec(), backwards] {
        let j = run(order, "full", "\"upd desc\", \"seq desc\"");
        let summary = j.run().await.unwrap();
        assert_eq!(j.read("out"), "id,cust,status\n1,C2,y\n2,C1,new\n3,C1,new\n4,,\n,,none\n");
        assert!(summary.warnings.iter().any(|w| w.contains("for 1 of these keys several rows come first")));
    }
    assert!(run(rows.to_vec(), "left", "\"upd dsc\"").error().await.contains("asc or desc"));
    assert!(run(rows.to_vec(), "left", "").error().await.contains("needs 'order_by'"));
    assert!(run(rows.to_vec(), "left", "\"updated desc\"").error().await.contains("updated"));
}

#[tokio::test]
async fn lookup_can_keep_one_row_per_key() {
    let settings = "keys = [\"ccy = code\"]\nselect = [\"rate\"]\non_duplicate = \"keep_first\"\norder_by = [\"eff_from desc\"]";
    let j = lookup(settings);
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "id,ccy,d,rate\n1,USD,2026-01-15,7.90\n2,USD,2026-03-01,7.90\n3,EUR,2026-01-15,\n");
    let ranged = format!("{settings}\n[range]\nvalue = \"d\"\nfrom = \"eff_from\"\nto = \"eff_to\"");
    assert!(lookup(&ranged).error().await.contains("range.on_overlap"));
}

#[tokio::test]
async fn floating_point_totals_do_not_depend_on_the_threads() {
    let mut data = "k,x\n".to_string();
    for i in 0..100_000u64 {
        data += &format!("{},{}\n", i % 3, (i * 7919 % 100_003) as f64 / 7.0 * if i % 5 == 0 { 1e9 } else { 1.0 });
    }
    // Declared schemas refuse floating-point numbers; without one, DataFusion picks the type.
    let j = Job::new();
    let file = j.path().join("s.csv");
    fs::write(&file, data).unwrap();
    let j = j
        .node("s", "source.file", &format!("format = \"csv\"\nuri = \"{}\"", file.display().to_string().replace('\\', "/")))
        .node("c", "transform.union", "inputs = [\"s\", \"s\"]")
        .node("b", "transform.aggregate", "input = \"c\"\ngroup_by = [\"k\"]\n[results]\ntotal = \"sum(x)\"")
        .out("p", "b")
        .node("a", "transform.aggregate", "input = \"s\"\ngroup_by = [\"k\"]\n[results]\ntotal = \"sum(x)\"\nmean = \"avg(x)\"")
        .out("o", "a");
    let mut seen = std::collections::HashSet::new();
    for threads in [1, 8, 8, 3] {
        j.run_with(&EngineConfig { target_partitions: threads, ..Default::default() }).await.unwrap();
        seen.insert(j.read("o") + &j.read("p"));
    }
    assert_eq!(seen.len(), 1, "{seen:?}");
}

/// Joins that do not fit in memory are done in parts. Every kind must give the same file as one
/// join in memory, with one key that is far more common than the others.
#[tokio::test]
async fn joins_in_parts_equal_joins_in_memory() {
    let pad = "x".repeat(240);
    let (mut l, mut r, mut once) = ("id,k,t\n".to_string(), "k,v,w\n".to_string(), "k,v,w\n".to_string());
    for i in 0..40_000u64 {
        let k = match i % 10 {
            0 => String::new(),
            1..=3 => "7.50".into(),
            _ => format!("{}.50", i * 7919 % 20_000),
        };
        l += &format!("{i},{k},{pad}\n");
    }
    for i in 0..24_000u64 {
        let row = format!("{}.5,{i},{pad}\n", i * 31 % 24_000);
        r += &row;
        once += &row;
        if i % 9 == 0 {
            r += &format!("{}.5,{},{pad}\n,{i},{pad}\n", i * 31 % 24_000, i + 1_000_000);
        }
    }
    let first = "on_duplicate = \"keep_first\"\norder_by = [\"v desc\"]";
    let job = Job::new()
        .csv("l", "id = \"int\"\nk = \"decimal(12, 2)?\"\nt = \"string\"", &l)
        .csv("r", "k = \"decimal(9, 1)?\"\nv = \"int\"\nw = \"string\"", &r)
        .csv("once", "k = \"decimal(9, 1)?\"\nv = \"int\"\nw = \"string\"", &once)
        .node("full", "transform.join", "left = \"l\"\nright = \"r\"\nkeys = [\"k\"]\nhow = \"full\"\non_duplicate = \"keep_all\"")
        .node("inner", "transform.join", "left = \"l\"\nright = \"once\"\nkeys = [\"k\"]")
        .node("first", "transform.join", &format!("left = \"l\"\nright = \"r\"\nkeys = [\"k\"]\nhow = \"left\"\n{first}"))
        .node("look", "transform.lookup", &format!("main = \"l\"\nref = \"r\"\nkeys = [\"k\"]\non_miss = \"reject\"\n{first}"))
        .out("o_full", "full")
        .out("o_inner", "inner")
        .out("o_first", "first")
        .out("o_look", "look")
        .out("o_miss", "look.reject");
    let outs = ["o_full", "o_inner", "o_first", "o_look", "o_miss"];
    let mut expected: Option<Vec<String>> = None;
    for (threads, mem) in [(4, 4096), (12, 64), (1, 128)] {
        let cfg = EngineConfig { target_partitions: threads, memory_limit_mb: mem, ..Default::default() };
        job.run_with(&cfg).await.unwrap();
        let files: Vec<String> = outs.iter().map(|o| job.read(o)).collect();
        let e = expected.get_or_insert_with(|| files.clone());
        for ((name, a), b) in outs.iter().zip(e.iter()).zip(&files) {
            let line = a.lines().zip(b.lines()).position(|(a, b)| a != b);
            assert!(a == b, "{name} differs at line {line:?} with {threads} threads and {mem} MB");
        }
    }
    let lines = |i: usize| expected.as_ref().unwrap()[i].lines().count() - 1;
    assert!(lines(0) > 40_000 && lines(2) == 40_000 && lines(3) + lines(4) == 40_000);
}

fn changes(before: &str, after: &str, settings: &str) -> Job {
    let schema = "id = \"int\"\nbranch = \"string?\"\namt = \"decimal(9, 2)?\"\nnote = \"string?\"";
    Job::new()
        .csv("y", schema, &format!("id,branch,amt,note\n{before}"))
        .csv("t", &schema.replace("9, 2", "9, 1"), &format!("id,branch,amt,note\n{after}"))
        .node("c", "transform.change_capture", &format!("before = \"y\"\nafter = \"t\"\n{settings}"))
        .out("o", "c")
}

#[tokio::test]
async fn change_capture_finds_inserts_updates_and_deletes() {
    let (before, after) = (
        "1,HK,1.50,a\n2,HK,2.00,b\n3,,3.00,c\n4,HK,,d\n5,KL,5.00,e\n",
        "9,HK,9.0,new\n4,HK,4.0,D\n3,,3.0,c\n2,HK,2.0,\n1,HK,1.5,a\n",
    );
    let keys = "keys = [\"id\", \"branch\"]";
    let j = changes(before, after, keys);
    j.run().await.unwrap();
    let head = "id,branch,amt,note,change_type,changed_columns\n";
    let changed = "9,HK,9.00,new,insert,\n4,HK,4.00,D,update,\"amt,note\"\n2,HK,2.00,,update,note\n5,KL,5.00,e,delete,\n";
    // 3.0 and 3.00 are the same amount, and an empty part of a key is a value like any other.
    assert_eq!(j.read("o"), format!("{head}{changed}"));

    let j = changes(before, after, &format!("{keys}\ncompare = [\"amt\"]\nkeep_unchanged = true"));
    j.run().await.unwrap();
    assert_eq!(
        j.read("o"),
        format!("{head}9,HK,9.00,new,insert,\n4,HK,4.00,D,update,amt\n3,,3.00,c,unchanged,\n2,HK,2.00,,unchanged,\n1,HK,1.50,a,unchanged,\n5,KL,5.00,e,delete,\n")
    );
    let j = changes(before, after, &format!("{keys}\nignore = [\"note\", \"amt\"]"));
    j.run().await.unwrap();
    assert_eq!(j.read("o").lines().count(), 3);
    let e = changes(before, after, &format!("{keys}\nignore = [\"nota\"]")).error().await;
    assert!(e.contains("did you mean") || e.contains("no column 'nota'"), "{e}");
}

#[tokio::test]
async fn change_capture_checks_keys_and_missing_files() {
    let j = changes("1,HK,1,a\n", "1,HK,1,a\n", "keys = [\"id\"]");
    let s = j.run().await.unwrap();
    assert_eq!((j.read("o").lines().count(), s.warnings.len()), (1, 0), "{:?}", s.warnings);

    let twice = "1,,1,a\n1,,2,b\n";
    for (b, a, side) in [(twice, "1,,1,a\n", "before input 'y'"), ("1,,1,a\n", twice, "after input 't'")] {
        let e = changes(b, a, "keys = [\"id\", \"branch\"]").error().await;
        assert!(e.contains("DUPLICATE_KEYS") && e.contains(side), "{e}");
    }
    let j = changes("1,,2,b\n", twice, "keys = [\"id\", \"branch\"]\non_duplicate = \"keep_first\"\norder_by = [\"amt desc\"]");
    j.run().await.unwrap();
    assert_eq!(j.read("o").lines().count(), 1, "{}", j.read("o"));

    let s = changes("1,,1,a\n2,,2,b\n", "", "keys = [\"id\"]").run().await.unwrap();
    assert!(s.warnings.iter().any(|w| w.contains("2 of 2 rows in 'y' are missing")), "{:?}", s.warnings);
}

#[tokio::test]
async fn change_capture_in_parts_equals_one_in_memory() {
    let pad = "x".repeat(300);
    let row = |i: u64, v: u64| format!("{i},{},{v}.5,{pad}\n", i % 7);
    let before: String = (0..30_000).map(|i| row(i * 7919 % 30_000, i % 50)).collect();
    let after: String = (0..30_000).filter(|i| i % 11 > 0).map(|i| row(i * 7919 % 30_000 + 100, (i % 50) * u64::from(i % 13 > 0))).collect();
    let j = changes(&before, &after, "keys = [\"id\", \"branch\"]");
    let mut seen = std::collections::HashSet::new();
    for (threads, mem) in [(4, 4096), (12, 64)] {
        let cfg = EngineConfig { target_partitions: threads, memory_limit_mb: mem, ..Default::default() };
        j.run_with(&cfg).await.unwrap();
        seen.insert(j.read("o"));
    }
    assert_eq!(seen.len(), 1);
    let out = seen.into_iter().next().unwrap();
    for t in ["insert", "update", "delete"] {
        assert!(out.contains(&format!(",{t},")), "{t}");
    }
}

const PEOPLE: &str = "no = \"string?\"\nregion = \"string\"\nname = \"string\"";

/// A project folder that is used for several runs.
fn keyed(dir: Job, rows: &str, settings: &str) -> Job {
    let mut j = dir;
    j.body.clear();
    j.csv("s", PEOPLE, &format!("no,region,name\n{rows}"))
        .node("k", "transform.surrogate_key", &format!("input = \"s\"\noutput = \"sk\"\n{settings}"))
        .out("o", "k")
}

fn last_column(j: &Job) -> Vec<String> {
    j.read("o").lines().skip(1).map(|l| l.rsplit(',').next().unwrap().to_string()).collect()
}

#[tokio::test]
async fn surrogate_keys_stay_the_same_from_run_to_run() {
    let s = "keys = [\"no\"]\nkey_map = \"customer\"";
    let j = keyed(Job::new(), "C3,HK,c\nC1,HK,a\nC3,HK,c2\n", s);
    let first = j.run().await.unwrap();
    assert_eq!(last_column(&j), ["2", "1", "2"], "numbered in key order, whatever the order of the rows");
    assert!(first.warnings.iter().any(|w| w.contains("'customer' is new")));

    let j = keyed(j, "C0,HK,new\n,HK,none\nC1,KL,moved\nC3,HK,c\n", s);
    assert!(j.run().await.unwrap().warnings.is_empty());
    assert_eq!(last_column(&j), ["3", "4", "1", "2"]);
    j.run().await.unwrap();
    assert_eq!(last_column(&j), ["3", "4", "1", "2"], "a rerun gives the same keys");
    let dir = j.path().join("state/dev");
    let maps = engine::list_key_maps(&dir).unwrap();
    assert_eq!((maps.len(), maps[0].name.as_str(), maps[0].rows, maps[0].highest), (1, "customer", 4, 4));
    assert_eq!(engine::find_key(&dir, "customer", "C1", 9).unwrap(), [[("no".to_string(), "C1".to_string()), ("surrogate_key".to_string(), "1".to_string())]]);
    assert_eq!(fs::read_dir(dir.join("keys/customer")).unwrap().filter(|e| e.as_ref().unwrap().file_name().to_string_lossy().ends_with("parquet")).count(), 2, "no new file without new rows");

    // Other keys or another format would change what was given out.
    let e = keyed(j, "C1,HK,a\n", "keys = [\"name\"]\nkey_map = \"customer\"");
    assert!(e.error().await.contains("KEY_MAP_CHANGED"));
    let e = keyed(e, "C1,HK,a\n", &format!("{s}\nformat = \"C{{seq}}\""));
    assert!(e.error().await.contains("KEY_MAP_CHANGED"));
    fs::rename(e.path().join("state/dev/keys/customer/part-000001.parquet"), e.path().join("lost")).unwrap();
    let e = keyed(e, "C1,HK,a\n", s);
    assert!(e.error().await.contains("KEY_MAP_INCOMPLETE"));
}

#[tokio::test]
async fn a_failed_run_gives_out_no_keys() {
    let s = "keys = [\"no\"]\nkey_map = \"customer\"";
    let mut j = keyed(Job::new(), "C5,HK,a\n", s);
    j.body += "~~~~toml test\nid = \"c\"\ntype = \"contract\"\nassert = \"s.COUNT() == o.COUNT() + o.COUNT()\"\non_fail = \"fail_job\"\n~~~~\n";
    assert!(j.error().await.contains("RECONCILIATION_CONTRACT_FAILED"));
    let j = keyed(j, "C9,HK,a\n", s);
    j.run().await.unwrap();
    assert_eq!(last_column(&j), ["1"]);
}

#[tokio::test]
async fn surrogate_keys_can_have_a_format() {
    let s = "keys = [\"no\"]\nkey_map = \"c\"\nformat = \"C{region}-{yyyy}-{seq:3}\"\nrestart = [\"region\", \"yyyy\"]";
    let j = keyed(Job::new(), "2,HK,a\n1,KL,b\n1,HK,c\n3,KL,d\n", s);
    j.run().await.unwrap();
    // Customer 1 has two regions; the first in alphabetical order counts.
    assert_eq!(last_column(&j), ["CHK-2026-002", "CHK-2026-001", "CHK-2026-001", "CKL-2026-001"]);
    let j = keyed(j, "2,KL,moved\n4,KL,e\n", s);
    j.run().await.unwrap();
    assert_eq!(last_column(&j), ["CHK-2026-002", "CKL-2026-002"], "a key never changes");

    let e = keyed(j, "7,HK,x\n", "keys = [\"no\"]\nkey_map = \"d\"\nformat = \"C{seq:3}\"\nrestart = [\"region\"]").error().await;
    assert!(e.contains("needs {region} in 'format'"), "{e}");
    let many: String = (0..11).map(|i| format!("{i},HK,x\n")).collect();
    let e = keyed(Job::new(), &many, "keys = [\"no\"]\nkey_map = \"d\"\nformat = \"C{seq:1}\"").error().await;
    assert!(e.contains("KEY_NUMBERS_USED_UP"), "{e}");
    let e = keyed(Job::new(), &many.replace("HK", "1").replace("\n0,1", "\n0,HK"), "keys = [\"no\"]\nkey_map = \"temp\"\nformat = \"{name}{no}{seq}\"");
    e.run().await.unwrap();
    let clash = "a,1,x\nb,11,x\n";
    let e = keyed(Job::new(), clash, "keys = [\"no\"]\nkey_map = \"temp\"\nformat = \"{region}{seq}\"\nrestart = [\"region\"]\nstart_at = 1").run().await;
    assert!(e.is_ok(), "11 and 111 differ");
    let clash: String = (0..11).map(|i| format!("{i:02},1,x\n")).chain(["99,11,x\n".to_string()]).collect();
    let e = keyed(Job::new(), &clash, "keys = [\"no\"]\nkey_map = \"temp\"\nformat = \"{region}{seq}\"\nrestart = [\"region\"]").error().await;
    assert!(e.contains("KEY_NOT_UNIQUE") && e.contains("'111'"), "{e}");
}

#[tokio::test]
async fn temporary_keys_and_all_columns() {
    let j = keyed(Job::new(), "2,HK,a\n1,HK,a\n2,HK,a\n2,HK,b\n", "keys = \"all\"\nkey_map = \"temp\"\nstart_at = 100");
    j.run().await.unwrap();
    assert_eq!(last_column(&j), ["101", "100", "101", "102"]);
    assert!(!j.path().join("state/dev/keys").exists(), "no key map is kept");
    assert!(keyed(j, "", "keys = [\"no\"]").error().await.contains("'key_map' is not filled in"));
}

#[tokio::test]
async fn two_nodes_and_two_runs_share_one_key_map() {
    let node = |j: Job, rows: &str| {
        keyed(j, rows, "keys = [\"no\"]\nkey_map = \"c\"")
            .csv("s2", PEOPLE, "no,region,name\nC7,HK,z\nC1,HK,z\n")
            .node("k2", "transform.surrogate_key", "input = \"s2\"\noutput = \"sk\"\nkeys = [\"no\"]\nkey_map = \"c\"")
            .out("o2", "k2")
    };
    let j = node(Job::new(), "C1,HK,a\nC2,HK,b\n");
    // Both runs start together; one of them has to wait.
    let (a, b) = tokio::join!(j.run(), async {
        let cfg = EngineConfig::default();
        let (ir, mut resolved) = j.build().unwrap();
        resolved.sys.insert("run_id".into(), "other".into());
        run_pipeline_with_config(&ir, &resolved, &cfg).await
    });
    (a.unwrap(), b.unwrap());
    let maps = engine::list_key_maps(&j.path().join("state/dev")).unwrap();
    assert_eq!((maps[0].rows, maps[0].highest), (3, 3));
    let all = j.read("o") + &j.read("o2");
    assert!(all.matches("C1,").count() == 2 && all.lines().filter(|l| l.starts_with("C1")).all(|l| l.ends_with(all.lines().find(|l| l.starts_with("C1")).unwrap().rsplit(',').next().unwrap())));
}

// --- Fixed-width files ----------------------------------------------------------------------------

/// `data` read as fixed-width records with `settings`, one output per name in `ports`.
fn fixed(data: &[u8], settings: &str, ports: &[&str]) -> Job {
    let mut j = Job::new();
    fs::write(j.path().join("f.dat"), data).unwrap();
    let uri = j.path().join("f.dat").display().to_string().replace('\\', "/");
    j = j.node("f", "source.file", &format!("format = \"fixed\"\nuri = \"{uri}\"\n{settings}"));
    for p in ports {
        let input = if p.is_empty() { "f".to_string() } else { format!("f.{p}") };
        j = j.out(&format!("o{p}"), &input);
    }
    j
}

const TXN: &str = "[columns]\nid = \"string(4)\"\namt = \"decimal(7, 2)\"\nd = \"date(yyyyMMdd)?\"\nnote = \"string(5)\"";

#[tokio::test]
async fn fixed_width_lines_with_any_line_end() {
    let expected = "id,amt,d,note,_source_file,_source_row\nA001,12345.67,2026-12-24,hello,f.dat,1\nA002,-0.05,,x,f.dat,2\n";
    for (end, last) in [("\n", "\n"), ("\r\n", "\r\n"), ("\n", ""), ("", "")] {
        let data = format!("A001123456720261224hello{end}A002000000N        x    {last}");
        let j = fixed(data.as_bytes(), TXN, &[""]);
        j.run().await.unwrap();
        assert_eq!(j.read("o"), expected, "line end {end:?}");
    }
    // Editors cut blanks off the end of a line; that must not shift or lose anything.
    let j = fixed(b"A001123456720261224hello\nA002000000N        x\n", TXN, &[""]);
    j.run().await.unwrap();
    assert_eq!(j.read("o"), expected);
}

#[tokio::test]
async fn fixed_width_rows_that_do_not_fit_are_rejected() {
    let data = "A001123456720261224hello\nA0021234\nA003123456720261324hello\nA004123.45720261224hello\nA005123456720261224hello!\n";
    let e = fixed(data.as_bytes(), TXN, &[""]).error().await;
    assert!(e.contains("RECORD_TOO_SHORT") && e.contains("'amt'"), "{e}");
    let j = fixed(data.as_bytes(), &format!("on_parse_error = {{ route_to = \"reject\" }}\n{TXN}"), &["", "reject"]);
    j.run().await.unwrap();
    assert_eq!(j.read("o").lines().count(), 2);
    let r = j.read("oreject");
    for reason in ["RECORD_TOO_SHORT", "is not a date written as yyyyMMdd", "the decimal point is written", "RECORD_TOO_LONG"] {
        assert!(r.contains(reason), "{reason}: {r}");
    }
}

#[tokio::test]
async fn fixed_width_text_encodings() {
    let cols = "[columns]\nid = \"string(2)\"\nname = \"string(6)\"\n";
    for (name, bytes, text) in [
        ("big5", b"\xb3\xaf\xa4\xa4  ".as_slice(), "陳中"),
        ("shift_jis", b"\x93\x8c\x8b\x9e  ".as_slice(), "東京"),
        ("utf-8", "陳中".as_bytes(), "陳中"),
    ] {
        let data = [b"01", bytes, b"\n02ab    \n"].concat();
        let j = fixed(&data, &format!("encoding = \"{name}\"\n{cols}"), &[""]);
        j.run().await.unwrap();
        assert!(j.read("o").contains(&format!("01,{text},")), "{name}: {}", j.read("o"));
        let e = fixed(&data, cols, &[""]).error().await;
        assert!(e.contains("not ASCII"), "{name}: {e}");
    }
}

const RECORDS: &str = r#"
record_type = "1:1"
[records.header]
when = "0"
columns = { kind = "string(1)", batch_date = "date(yyyyMMdd)" }
[records.detail]
when = ["1", "2"]
columns = { kind = "string(1)", acct = "string(4)", amt = "decimal(6, 2)" }
carry = ["header.batch_date"]
[records.trailer]
when = "9"
columns = { kind = "string(1)", count = "int(3)", total = "decimal(8, 2)" }
check = ["count = count(detail)", "total = sum(detail.amt)"]
"#;

#[tokio::test]
async fn fixed_width_record_types() {
    // Two groups in one file, each with its own header and trailer.
    let good = "020261224\n1A001000150\n2A00200005}\n900200000100\n020261225\n1A003000001\n900100000001\n";
    let j = fixed(good.as_bytes(), RECORDS, &["detail"]);
    j.run().await.unwrap();
    assert_eq!(
        j.read("odetail"),
        "kind,acct,amt,batch_date,_source_file,_source_row\n1,A001,1.50,2026-12-24,f.dat,2\n2,A002,-0.50,2026-12-24,f.dat,3\n1,A003,0.01,2026-12-25,f.dat,6\n"
    );
    for (from, to, expected) in [
        ("900200000100", "900300000100", "TRAILER_COUNT_MISMATCH: f.dat record 4: trailer.count says 3, but count(detail) is 2"),
        ("900200000100", "900200000101", "TRAILER_TOTAL_MISMATCH: f.dat record 4: trailer.total says 1.01, but sum(detail.amt) is 1.00"),
        ("900100000001\n", "", "TRAILER_MISSING"),
        ("020261225", "720261225", "UNKNOWN_RECORD_TYPE: '7'"),
        ("020261224\n", "", "NO_HEADER"),
    ] {
        let e = fixed(good.replace(from, to).as_bytes(), RECORDS, &["detail"]).error().await;
        assert!(e.contains(expected), "{expected}: {e}");
    }
    let e = fixed(good.as_bytes(), RECORDS, &[""]).error().await;
    assert!(e.contains("choose one of: f.header, f.detail, f.trailer"), "{e}");
}

/// Sums and carried headers must not depend on where the file is cut into pieces.
#[tokio::test]
async fn fixed_width_record_types_across_many_chunks() {
    let mut data = String::new();
    let mut expected = Vec::new();
    for g in 0..5 {
        data += &format!("0202612{:02}\n", g + 10);
        for i in 0..20_000 {
            data += &format!("1{:04}{:06}\n", i % 10_000, i % 1_000);
            expected.push(format!("{:04},2026-12-{:02}", i % 10_000, g + 10));
        }
        data += &format!("9{:05}{:010}\n", 20_000, 20 * 499_500);
    }
    let settings = RECORDS.replace("int(3)", "int(5)").replace("decimal(8, 2)", "decimal(10, 2)");
    let j = fixed(data.as_bytes(), &settings, &["detail"]);
    j.run().await.unwrap();
    let got: Vec<String> = j
        .read("odetail")
        .lines()
        .skip(1)
        .map(|l| {
            let c: Vec<&str> = l.split(',').collect();
            format!("{},{}", c[1], c[3])
        })
        .collect();
    assert_eq!(got.len(), expected.len());
    assert!(got == expected, "rows changed order or header");
}

/// EBCDIC with a copybook: zoned decimals with a sign, COMP, COMP-3, and lengths before records.
#[tokio::test]
async fn fixed_width_mainframe_records() {
    let e = |s: &str| connectors::encode_ebcdic_cp037(s, s.len());
    let record = |id: &str, z: &[u8], comp: i32, packed: i128| {
        [e(id), z.to_vec(), comp.to_be_bytes().to_vec(), connectors::encode_comp3(packed, 7)].concat()
    };
    let recs = [record("AB", &[0xF1, 0xF2, 0xF3, 0xC4], 77, 1234567), record("CD", &[0xF0, 0xF0, 0xF5, 0xD0], -77, -1)];
    let expected = "id,z,n,p\nAB,12.34,77,12345.67\nCD,-0.50,-77,-0.01\n";
    let run = |data: Vec<u8>, settings: &'static str| async move {
        let mut j = Job::new();
        fs::write(j.path().join("f.dat"), data).unwrap();
        j = j.format(
            "f",
            "       01 R.\n          05 ID PIC X(2).\n          05 Z PIC S99V99.\n          05 N PIC S9(8) COMP.\n          05 P PIC S9(5)V99 COMP-3.\n",
            &format!("encoding = \"cp037\"\n{settings}"),
        );
        let dir = j.path().display().to_string().replace('\\', "/");
        j = j.node("f", "source.file", &format!("uri = \"{dir}/f.dat\"\nformat_file = \"formats/f.format.md\"")).out("o", "f");
        j.run().await.map(|_| j.read("o"))
    };
    assert_eq!(run(recs.concat(), "").await.unwrap(), expected);
    let with_length = recs.iter().flat_map(|r| [&(r.len() as u16 + 4).to_be_bytes()[..], &[0, 0], r].concat()).collect();
    assert_eq!(run(with_length, "record_end = \"length\"").await.unwrap(), expected);
}

#[tokio::test]
async fn datastage_schema_files_describe_fixed_and_delimited_files() {
    let mut j = Job::new();
    let dir = j.path().display().to_string().replace('\\', "/");
    j = j.format(
        "a",
        "record {record_delim='\\n', delim=none}\n(\n  id: int32 {width=5};\n  name: nullable string[6] {null_field='N/A'};\n  \
         amt: decimal[7,2] {zoned};\n  d: nullable date {date_format='%dd%mm%yyyy', null_field='00000000'};\n)\n",
        "",
    );
    fs::write(j.path().join("a.dat"), "    7Chan  123456G24122026\n   -8N/A   000000100000000\n").unwrap();
    j = j.format(
        "b",
        "record {final_delim=end, delim='|', quote=double, null_field='NULL'}\n(\n  id: int32;\n  \
         name: nullable string[max=20];\n  rate: decimal[9,4] {decimal_separator=','};\n  t: nullable timestamp;\n)\n",
        "",
    );
    fs::write(j.path().join("b.csv"), "id|name|rate|t\n1|\"a|b\"|1,5|2026-12-24 01:02:03\n2||2|NULL\n3|NULL|-0,25|NULL\n").unwrap();
    j = j
        .node("a", "source.file", &format!("uri = \"{dir}/a.dat\"\nformat_file = \"formats/a.format.md\""))
        .node("b", "source.file", &format!("uri = \"{dir}/b.csv\"\nformat_file = \"formats/b.format.md\""))
        .out("oa", "a")
        .out("ob", "b");
    j.run().await.unwrap();
    assert_eq!(
        j.read("oa"),
        "id,name,amt,d\n7,Chan,12345.67,2026-12-24\n-8,,0.01,\n"
    );
    let b = j.read("ob");
    assert!(b.starts_with("id,name,rate,t\n1,a|b,1.5000,2026-12-24"), "{b}");
    assert!(b.contains("3,,-0.2500,"), "{b}");
}

#[tokio::test]
async fn csv_with_another_delimiter() {
    let mut j = Job::new();
    let dir = j.path().display().to_string().replace('\\', "/");
    fs::write(j.path().join("a.csv"), "id\tname\n1\ta,b\n").unwrap();
    j = j
        .node("a", "source.file", &format!("format = \"csv\"\nuri = \"{dir}/a.csv\"\ndelimiter = \"\\t\"\n[schema]\nid = \"int\"\nname = \"string\""))
        .node("b", "source.file", &format!("format = \"csv\"\nuri = \"{dir}/a.csv\"\ndelimiter = \"\\t\""))
        .out("oa", "a")
        .out("ob", "b");
    j.run().await.unwrap();
    assert_eq!(j.read("oa"), "id,name\n1,\"a,b\"\n");
    assert_eq!(j.read("ob"), j.read("oa"));
}

// --- transform.pivot and transform.unpivot -----------------------------------------------------

const BALANCES: (&str, &str) = (
    "acct = \"string?\"\nccy = \"string\"\namt = \"decimal(18, 2)?\"\nqty = \"int?\"",
    "acct,ccy,amt,qty\nB,USD,5.00,1\nA,HKD,1.50,2\nA,USD,2.00,3\n,HKD,9.00,4\nC,HKD,,\n",
);

fn pivot(data: &str, settings: &str) -> Job {
    Job::new()
        .csv("s", BALANCES.0, data)
        .node("p", "transform.pivot", &format!("input = \"s\"\nkeys = [\"acct\"]\nnames_from = \"ccy\"\n{settings}"))
        .out("o", "p")
}

#[tokio::test]
async fn pivot_turns_rows_into_columns() {
    let both = "values = [\"HKD\", \"USD = us\"]";
    let j = pivot(BALANCES.1, &format!("values_from = [\"amt\"]\n{both}"));
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "acct,HKD,us\nA,1.50,2.00\nB,,5.00\nC,,\n,9.00,\n");
    let j = pivot(BALANCES.1, &format!("values_from = [\"amt\", \"qty\"]\n{both}"));
    j.run().await.unwrap();
    assert!(j.read("o").starts_with("acct,HKD_amt,HKD_qty,us_amt,us_qty\nA,1.50,2,2.00,3\n"), "{}", j.read("o"));

    let twice = format!("{}A,HKD,0.25,1\n,HKD,1.00,1\n", BALANCES.1);
    let e = pivot(&twice, &format!("values_from = [\"amt\"]\n{both}")).error().await;
    assert!(e.contains("PIVOT_DUPLICATE_ROWS: 2 cells") && e.contains("'A / HKD'"), "{e}");
    let j = pivot(&twice, &format!("values_from = [\"amt\"]\n{both}\nfunction = \"sum\""));
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "acct,HKD,us\nA,1.75,2.00\nB,,5.00\nC,,\n,10.00,\n");

    let one = "values_from = [\"amt\"]\nvalues = [\"USD\"]";
    let e = pivot(BALANCES.1, one).error().await;
    assert!(e.contains("PIVOT_UNLISTED_VALUE: 3 rows") && e.contains("'HKD'"), "{e}");
    let j = pivot(BALANCES.1, &format!("{one}\nunlisted = \"ignore\""));
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "acct,USD\nA,2.00\nB,5.00\nC,\n,\n");
    let e = pivot(BALANCES.1, "values_from = [\"amt\"]\nvalues = [\"USD = acct\"]").error().await;
    assert!(e.contains("two columns named 'acct'"), "{e}");
}

#[tokio::test]
async fn unpivot_turns_columns_into_rows() {
    let j = |settings: &str| {
        Job::new()
            .csv(
                "s",
                "id = \"int\"\na1 = \"decimal(9, 2)?\"\na2 = \"decimal(9, 2)?\"\nq1 = \"int?\"\nq2 = \"int?\"\nz = \"string\"",
                "id,a1,a2,q1,q2,z\n2,1.00,,5,,x\n1,,4.00,7,8,y\n",
            )
            .node("u", "transform.unpivot", &format!("input = \"s\"\n{settings}"))
            .out("o", "u")
    };
    let one = j("columns = [\"a1\", \"a2\"]\nvalue_to = \"amt\"\nname_to = \"src\"\nskip_empty = true");
    one.run().await.unwrap();
    assert_eq!(one.read("o"), "id,q1,q2,z,src,amt\n2,5,,x,a1,1.00\n1,7,8,y,a2,4.00\n");
    let two = j("index_to = \"n\"\n[values]\namt = [\"a1\", \"a2\"]\nqty = [\"q1\", \"q2\"]");
    two.run().await.unwrap();
    assert_eq!(two.read("o"), "id,z,n,amt,qty\n2,x,1,1.00,5\n2,x,2,,\n1,y,1,,7\n1,y,2,4.00,8\n");
    assert!(j("columns = [\"a1\", \"q1\"]\nvalue_to = \"v\"").error().await.contains("would mix types"));
    assert!(j("columns = [\"a1\"]\nvalue_to = \"id\"").error().await.contains("two columns named 'id'"));
    assert!(j("[values]\na = [\"a1\", \"a2\"]\nb = [\"q1\"]").error().await.contains("same number of columns"));
}

// --- JSON and XML --------------------------------------------

fn tree(file: &str, data: &[u8], settings: &str) -> Job {
    let j = Job::new();
    let path = j.path().join(file);
    std::fs::write(&path, data).unwrap();
    j.node("s", "source.file", &format!("uri = \"{}\"\n{settings}", path.display().to_string().replace('\\', "/"))).out("o", "s")
}

const JSON_DOC: &str = r#"{"orders": [
  {"id": "A1", "customer": {"name": "陳\u5927\n文"}, "items": [{"sku": "x", "amt": 1.50, "at": "2026-01-02T20:00:00Z"}, {"sku": "y", "amt": 2e1, "ok": true}]},
  {"id": "A2", "items": []},
  {"items": [{"sku": "", "amt": null}], "id": "A3", "customer": null}
 ], "batch": {"date": "20261231"}}"#;

#[tokio::test]
async fn json_lists_become_rows() {
    let columns = "rows = \"orders/items\"\n[columns]\nsku = \"string!\"\namt = \"decimal(18, 2)?\"\nat = \"timestamp?\"\nok = \"boolean?\"\n\
                   ord = \"string! at ../id\"\nname = \"string? at ../customer/name\"\nd = \"date(yyyyMMdd)! at ../../batch/date\"";
    let j = tree("a.json", JSON_DOC.as_bytes(), columns);
    j.run().await.unwrap();
    assert_eq!(
        j.read("o"),
        "sku,amt,at,ok,ord,name,d\n\
         x,1.50,2026-01-03T04:00:00,,A1,\"陳大\n文\",2026-12-31\n\
         y,20.00,,true,A1,\"陳大\n文\",2026-12-31\n\
         ,,,,A3,,2026-12-31\n"
    );
    let j = tree("a.json", JSON_DOC.as_bytes(), "rows = \"orders\"\n[columns]\nid = \"string\"\nzip = \"string?\"");
    let done = j.run().await.unwrap();
    assert_eq!(j.read("o"), "id,zip\nA1,\nA2,\nA3,\n");
    assert!(done.warnings.iter().any(|w| w.contains("'zip' was not found")), "{:?}", done.warnings);

    let e = tree("a.json", JSON_DOC.as_bytes(), "rows = \"order\"\n[columns]\nid = \"string\"").error().await;
    assert!(e.contains("ROWS_NOT_FOUND"), "{e}");
    let e = tree("a.json", JSON_DOC.as_bytes(), "rows = \"orders\"\n[columns]\nid = \"string! at items/sku\"").error().await;
    assert!(e.contains("SEVERAL_VALUES:id"), "{e}");
    let e = tree("a.json", b"[{\"a\": 1}, {\"a\": 2}", "[columns]\na = \"int\"").error().await;
    assert!(e.contains("the file ends too early"), "{e}");
    let e = tree("a.json", b"[{\"a\": 1.005}]", "[columns]\na = \"decimal(9, 2)\"").error().await;
    assert!(e.contains("INVALID_DECIMAL:a"), "{e}");
    let e = tree("a.json", b"{\"a\": \"\xa4\xa4\"}", "[columns]\na = \"string\"").error().await;
    assert!(e.contains("not valid UTF-8"), "{e}");
    let j = tree("a.json", b"{\"a\": \"\xa4\xa4\"}", "encoding = \"big5\"\n[columns]\na = \"string\"");
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "a\n中\n");
    for empty in ["[]", "", "{\"r\": []}"] {
        let rows = if empty.starts_with('{') { "rows = \"r\"\n" } else { "" };
        let j = tree("a.json", empty.as_bytes(), &format!("{rows}[columns]\na = \"int\""));
        j.run().await.unwrap();
        assert_eq!(j.read("o"), "a\n", "{empty}");
    }
}

#[tokio::test]
async fn json_lines_keep_a_bad_line_apart() {
    let data = "{\"a\": 1, \"t\": [\"p\"]}\n\n{\"a\": \n{\"a\": \"x\"}\n{\"a\": 4, \"a\": 5}\n{\"a\": 6.0}\n";
    let settings = "on_parse_error = { route_to = \"reject\" }\n[columns]\na = \"int\"\nt = \"string?\"";
    let j = tree("a.json", data.as_bytes(), settings).out("bad", "s.reject");
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "a,t,_source_file,_source_row\n1,p,a.json,1\n6,,a.json,5\n");
    let bad = j.read("bad");
    assert!(bad.contains("a.json,2,") && bad.contains("JSON_PARSE_ERROR"), "{bad}");
    assert!(bad.contains("INVALID_INT:a") && bad.contains("SEVERAL_VALUES:a"), "{bad}");
}

const XML_DOC: &str = "<?xml version=\"1.0\"?>\n<!-- c --><n:orders xmlns:n=\"urn:x\" batch=\"20261231\">\n\
  <n:order id=\"A&amp;1\"><item sku=\"x\"><amt ccy=\"HKD\"> 1.50 </amt></item><skip><item/></skip>\
  <item sku=\"y\"><amt ccy=\"USD\">2</amt><note><![CDATA[<b>]]>&#20013;</note></item><who>Chan</who></n:order>\n\
  <n:order id=\"A2\"/>\n  <n:order id=\"A3\"><who/><item><amt xsi:nil=\"true\"/></item></n:order>\n<run>7</run></n:orders>";

#[tokio::test]
async fn xml_elements_become_rows() {
    let columns = "rows = \"orders/order/item\"\n[columns]\nsku = \"string? at @sku\"\namt = \"decimal(9, 2)?\"\nccy = \"string? at amt/@ccy\"\n\
                   note = \"string?\"\nord = \"string! at ../@id\"\nwho = \"string? at ../who\"\nrun = \"int! at ../../run\"\nd = \"date(yyyyMMdd)! at ../../@batch\"";
    let j = tree("a.xml", XML_DOC.as_bytes(), columns);
    j.run().await.unwrap();
    assert_eq!(
        j.read("o"),
        "sku,amt,ccy,note,ord,who,run,d\n\
         x,1.50,HKD,,A&1,Chan,7,2026-12-31\n\
         y,2.00,USD,<b>中,A&1,Chan,7,2026-12-31\n\
         ,,,,A3,,7,2026-12-31\n"
    );
    let plain = "rows = \"orders/order\"\n[columns]\nid = \"string at @id\"";
    let j = tree("a.xml", XML_DOC.as_bytes(), plain);
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "id\nA&1\nA2\nA3\n");

    let big5 = [&b"<?xml version=\"1.0\" encoding=\"Big5\"?><r><i>\xa4\xa4</i><i>b</i></r>"[..]].concat();
    let j = tree("a.xml", &big5, "rows = \"r/i\"\n[columns]\nv = \"string at .\"");
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "v\n中\nb\n");

    for (bad, why) in [
        ("<orders><order id='1'></orders>", "XML_PARSE_ERROR"),
        ("<orders><order id='1'/>", "ends too early"),
        ("<rows><order id='1'/></rows>", "ROWS_NOT_FOUND"),
        ("<orders><order id='&x;'/></orders>", "XML_PARSE_ERROR"),
        ("", "too early"),
    ] {
        let e = tree("a.xml", bad.as_bytes(), plain).error().await;
        assert!(e.contains(why), "{bad}: {e}");
    }
}

#[tokio::test]
async fn json_and_xml_files_can_be_read_back() {
    let schema = "id = \"int\"\nname = \"string?\"\namt = \"decimal(38, 2)?\"\nd = \"date?\"\nt = \"timestamp?\"\nok = \"boolean?\"";
    let data = "id,name,amt,d,t,ok\n1,\"a\"\"<&>\r\n中\",12345678901234567890123456789012345.67,2026-01-02,2026-01-02 03:04:05.123456,true\n2,,,,,\n";
    for (kind, settings, rows) in [
        ("json", "", ""),
        ("json", "layout = \"array\"", ""),
        ("xml", "", "rows = \"rows/row\"\n"),
        ("xml", "root = \"orders\"\nrow = \"order\"", "rows = \"orders/order\"\n"),
    ] {
        let j = Job::new().csv("s", schema, data).out("plain", "s");
        let file = j.path().join(format!("x.{kind}")).display().to_string().replace('\\', "/");
        let j = j.node("w", "sink.file", &format!("input = \"s\"\nuri = \"{file}\"\n{settings}"));
        j.run().await.unwrap();
        let back = Job::new()
            .node("r", "source.file", &format!("uri = \"{file}\"\n{rows}[columns]\n{schema}"))
            .out("o", "r");
        back.run().await.unwrap();
        assert_eq!(back.read("o"), j.read("plain"), "{kind} {settings}");
    }
    let e = Job::new()
        .csv("s", "\"a b\" = \"int\"", "a b\n1\n")
        .node("w", "sink.file", "input = \"s\"\nuri = \"/tmp/never.xml\"")
        .error()
        .await;
    assert!(e.contains("cannot be the name of an XML element"), "{e}");
}

// --- JSON and XML inside a column -----------------------------

const PAYLOADS: (&str, &str) = (
    "id = \"int\"\nkind = \"string\"\np = \"string? pii\"",
    "id,kind,p\n\
     1,j,\"{\"\"customer\"\": {\"\"name\"\": \"\"陳大文\"\"}, \"\"amt\"\": 12345678901234567.10, \"\"tags\"\": [\"\"a\"\"]}\"\n\
     2,j,\"{\"\"amt\"\": 1.5e1, \"\"customer\"\": null}\"\n\
     3,j,\n\
     4,x,\"<order id=\"\"A1\"\"><customer><name>Chan &amp; Co</name></customer><amt>7.00</amt></order>\"\n",
);

fn payload_sql(select: &str) -> Job {
    let sql = format!("sql = '''SELECT id, {select} AS a FROM src ORDER BY id'''\n[inputs]\nsrc = \"src\"");
    Job::new().csv("src", PAYLOADS.0, PAYLOADS.1).node("q", "transform.sql", &sql).out("o", "q")
}

#[tokio::test]
async fn a_value_is_taken_out_of_a_column_of_json_or_xml() {
    let json = |path: &str| format!("CASE WHEN kind = 'j' THEN json_get(p, '{path}') END");
    let xml = |path: &str| format!("CASE WHEN kind = 'x' THEN xml_get(p, '{path}') END");
    for (f, want) in [
        (json("customer/name"), "陳大文,,,"),
        (json("amt"), "12345678901234567.10,1.5e1,,"),
        (json("tags"), "a,,,"),
        (json("none"), ",,,"),
        (format!("cast({} as decimal(20, 2))", json("amt").replace("'j'", "'j' AND id = 1")), "12345678901234567.10,,,"),
        (xml("order/customer/name"), ",,,Chan & Co"),
        (xml("order/@id"), ",,,A1"),
        ("json_get('{\"a\": 1}', 'a')".to_string(), "1,1,1,1"),
        // A path from a column.
        ("json_get('{\"j\": 1, \"x\": 2}', kind)".to_string(), "1,1,1,2"),
    ] {
        let j = payload_sql(&f);
        j.run().await.unwrap_or_else(|e| panic!("{f}: {e:#}"));
        let got: Vec<_> = j.read("o").lines().skip(1).map(|l| l.split_once(',').unwrap().1.to_string()).collect();
        assert_eq!(got.join(","), want, "{f}");
    }

    // In a map: a variable, a condition and a column.
    let mut j = Job::new().csv("src", PAYLOADS.0, PAYLOADS.1).node(
        "m",
        "transform.map",
        "input = \"src\"\n[stage_vars]\nsv = \"CASE WHEN kind = 'j' THEN json_get(p, 'amt') ELSE xml_get(p, 'order/amt') END\"\n\
         [outputs.main]\nwhen = \"CASE WHEN kind = 'x' THEN xml_get(p, 'order/@id') END = 'A1' OR sv LIKE '%.10'\"\n[outputs.rest]\notherwise = true",
    );
    for (port, column) in [("main", "| `a` | `decimal(20, 2)` | `CAST(sv AS decimal(20, 2))` |\n"), ("rest", "")] {
        j.body += &format!("#### Mapping: `m.{port}`\n\n| target | type | expr |\n| :--- | :--- | :--- |\n| `id` | `int` | `id` |\n{column}\n");
    }
    let j = j.out("o", "m.main").out("rest", "m.rest");
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "id,a\n1,12345678901234567.10\n4,7.00\n");
    assert_eq!(j.read("rest"), "id\n2\n3\n");
}

/// A text that cannot be read is never an empty value; and its content is not shown.
#[tokio::test]
async fn a_column_that_is_not_json_or_xml_stops_the_run() {
    for (f, want) in [
        ("json_get(p, 'amt')", "JSON_PARSE_ERROR"),
        ("xml_get(p, 'order/amt')", "XML_PARSE_ERROR"),
        ("json_get(concat('{\"a\": [1, ', id, ']}'), 'a')", "SEVERAL_VALUES: json_get finds more than one value at 'a'"),
        ("json_get(concat('{\"a\": {\"b\": ', id, '}}'), 'a')", "NOT_A_SINGLE_VALUE: json_get finds a group of values at 'a'"),
    ] {
        let e = payload_sql(f).error().await;
        assert!(e.contains(want) && !e.contains("Chan") && !e.contains('陳'), "{f}: {e}");
    }
    let e = format!("{:#}", payload_sql("json_get(p, '$.amt')").build().unwrap_err());
    assert!(e.contains("the path of json_get: '$.amt'"), "{e}");
}

#[tokio::test]
async fn personal_data_stays_personal_in_a_value_taken_out() {
    let j = payload_sql("CASE WHEN kind = 'j' THEN json_get(p, 'customer/name') END");
    let (ir, resolved) = j.build().unwrap();
    let p = peek_pipeline_stage(&ir, &resolved, &EngineConfig::default(), "q", 5).await.unwrap();
    assert!(p.rows.iter().flatten().all(|c| !c.contains('大')), "{:?}", p.rows);
    assert!(ir::analyze_pii_lineage(&ir).columns_for("q").contains("a"));
}

// --- exec.db -------------------------------------------------------------------------------------

#[test]
fn sql_steps_run_where_their_order_can_be_kept() {
    let db = |j: Job, id: &str, ty: &str, rest: &str| j.node(id, ty, &format!("connection = \"db\"\n{rest}"));
    let exec = |after: &str| format!("sql = \"SELECT 1\"\nafter = {after}");
    let table = |after: &str| format!("table = \"t\"\nafter = {after}");
    let sink = "input = \"s\"\ntable = \"t\"";
    let error = |j: Job| format!("{:#}", j.build().map(|_| ()).expect_err("should be refused"));

    let j = db(Job::new(), "a", "exec.db", &exec("[]"));
    let j = db(j, "s", "source.db", &table("[\"a\"]"));
    let j = db(j, "w", "sink.db", sink);
    let ok = db(j, "z", "exec.db", &exec("[\"w\"]"));
    // `connections.toml` is missing, which is only found after compiling.
    let doc = pipemd::parse_pipe_md(&format!("~~~~toml pipeline\nid = \"t\"\nversion = \"1\"\n~~~~\n\n{}", ok.body)).unwrap();
    let ir = ir::compile_pipeline(&doc, &Default::default()).unwrap();
    assert_eq!(ir.topo_order, ["a", "s", "w", "z"]);
    assert!(!ir::runs_after_writing(&ir.stages, "a") && ir::runs_after_writing(&ir.stages, "z"));
    // Renaming and unhooking a node keep the order settings right.
    let renamed = pipemd::parse_pipe_md(&doc.rename_node("w", "w2").unwrap()).unwrap();
    assert!(renamed.find_node("z").unwrap().doc.to_string().contains("after = [\"w2\"]"));
    let cut = pipemd::parse_pipe_md(&doc.remove_node_input("s", "a").unwrap()).unwrap();
    assert!(cut.find_node("s").unwrap().doc.to_string().contains("after = []"));
    let again = cut.patch_node_input("s", "a", None).unwrap();
    assert!(again.contains("after = [\"a\"]"));

    let e = error(db(ok, "s2", "source.db", &table("[\"z\"]")));
    assert!(e.contains("read the table in a pipeline that runs afterwards"), "{e}");
    let j = db(Job::new(), "s", "source.db", &table("[]"));
    let e = error(db(j, "a", "exec.db", &exec("[\"s\"]")));
    assert!(e.contains("sink.db and exec.db nodes only"), "{e}");
    let j = db(Job::new(), "a", "exec.db", &exec("[]"));
    let e = error(j.node("b", "exec.db", "connection = \"other\"\nsql = \"SELECT 1\"\nafter = [\"a\"]"));
    assert!(e.contains("another connection"), "{e}");
}

/// Rows of `a` (many equal in `k` and `v`) and `b`, through one `transform.sql`. The padding is
/// there because small inputs are read on one thread.
fn ordered_sql(sql: &str) -> Job {
    let n = 60_000;
    let mut a = String::from("id,k,v,x,pad\n");
    for i in 0..n {
        a += &format!("{},{},{},{:.6},{:0500}\n", (i * 7919) % n, i % 5_000, i % 7, (i % 1000) as f64 / 7.0, i % 9);
    }
    let b: String = (0..6_000).map(|i| format!("{},name {}\n", i % 5_500, i / 2)).collect();
    Job::new()
        .csv("a", "id = \"int\"\nk = \"int\"\nv = \"int\"\nx = \"decimal(18, 6)\"\npad = \"string\"", &a)
        .csv("b", "k = \"int\"\nname = \"string\"", &format!("k,name\n{b}"))
        .node("s", "transform.sql", &format!("sql = '''{sql}'''\n[inputs]\na = \"a\"\nb = \"b\""))
        .out("o", "s")
}

#[tokio::test]
async fn sql_gives_the_same_rows_in_the_same_order_every_time() {
    for sql in [
        "SELECT a.id, b.name FROM a LEFT JOIN b ON a.k = b.k",
        "SELECT k, count(*) AS n, sum(x) AS t, avg(CAST(x AS DOUBLE)) AS m FROM a GROUP BY k",
        "SELECT id, k FROM (SELECT *, row_number() OVER (PARTITION BY k ORDER BY v DESC) AS rn FROM a) WHERE rn = 1",
        "SELECT id, v, lag(id) OVER (PARTITION BY k ORDER BY v) AS before, sum(x) OVER (PARTITION BY k ORDER BY v) AS t FROM a",
        "SELECT id, first_value(id) OVER (PARTITION BY k ORDER BY v) AS f, sum(x) OVER (PARTITION BY k ORDER BY v ROWS 2 PRECEDING) AS t FROM a",
        "SELECT id, v FROM a ORDER BY v",
        "SELECT id FROM a ORDER BY v LIMIT 100",
        "SELECT a.id FROM a JOIN b ON a.k = b.k LIMIT 50",
        "SELECT k FROM a UNION SELECT k FROM b",
        "SELECT k FROM a UNION ALL SELECT k FROM b",
        "SELECT id FROM a WHERE k IN (SELECT k FROM b WHERE name LIKE '%7')",
        "SELECT k, string_agg(CAST(id AS VARCHAR), ',') AS ids FROM a GROUP BY k",
        "SELECT v, first_value(id) AS f FROM a GROUP BY v",
        "SELECT DISTINCT ON (k) k, id FROM a ORDER BY k",
        "WITH t AS (SELECT * FROM a ORDER BY v LIMIT 1000) SELECT t.id, b.name FROM t JOIN b ON t.k = b.k",
    ] {
        let j = ordered_sql(sql);
        let mut seen: Option<String> = None;
        for (threads, mem) in [(8, 4096), (8, 4096), (3, 4096), (1, 4096), (4, 256)] {
            let cfg = EngineConfig { target_partitions: threads, memory_limit_mb: mem, ..Default::default() };
            j.run_with(&cfg).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            let out = j.read("o");
            match &seen {
                Some(s) => assert!(*s == out, "{sql}: other rows with {threads} threads and {mem} MB"),
                None => seen = Some(out),
            }
        }
    }
}

#[tokio::test]
async fn selecting_and_filtering_keeps_the_order_of_the_input() {
    let j = ordered_sql("SELECT id FROM a WHERE v < 6 UNION ALL SELECT k FROM b");
    j.run().await.unwrap();
    let n = 60_000i64;
    let first = (0..n).filter(|i| i % 7 < 6).map(|i| (i * 7919) % n);
    let want: Vec<String> = first.chain((0..6_000).map(|i| i % 5_500)).map(|i| i.to_string()).collect();
    assert_eq!(j.read("o").lines().skip(1).collect::<Vec<_>>(), want);
}

#[tokio::test]
async fn dedup_keeps_the_order_of_the_input_however_large_it_is() {
    for keep in ["first", "last"] {
        let n = 300_000i64;
        let row = |i: i64| ((i * 7919) % n / 3, i % 11, i);
        let data: String = (0..n).map(|i| { let (k, v, p) = row(i); format!("{k},{v},some more text {p}\n") }).collect();
        let j = Job::new()
            .csv("a", "k = \"int\"\nv = \"int\"\np = \"string\"", &format!("k,v,p\n{data}"))
            .node("d", "transform.dedup", &format!("input = \"a\"\nkeys = [\"k\"]\norder_by = [\"v\"]\nkeep = \"{keep}\""))
            .out("o", "d");
        let mut best = std::collections::HashMap::new();
        for i in 0..n {
            let (k, v, p) = row(i);
            let e = best.entry(k).or_insert((v, p));
            if if keep == "last" { v >= e.0 } else { v < e.0 } {
                *e = (v, p);
            }
        }
        let mut want: Vec<_> = best.into_iter().map(|(k, (v, p))| (p, format!("{k},{v},some more text {p}"))).collect();
        want.sort();
        let want: Vec<String> = want.into_iter().map(|(_, l)| l).collect();
        for mem in [4096, 64] {
            j.run_with(&EngineConfig { memory_limit_mb: mem, ..Default::default() }).await.unwrap();
            assert!(j.read("o").lines().skip(1).eq(want.iter().map(String::as_str)), "keep {keep}, {mem} MB");
        }
    }
}

/// Two large inputs, so neither the join nor the sort after it fits in the memory, let alone both.
#[tokio::test]
async fn a_large_join_and_its_sort_do_not_fight_for_the_memory() {
    let n = 200_000i64;
    let rows = |step: i64| -> String { (0..n).map(|i| format!("{},{},{:0150}\n", (i * step) % n, i % 7, i)).collect() };
    let schema = "k = \"int\"\nv = \"int\"\npad = \"string\"";
    let mut j = Job::new()
        .csv("a", schema, &format!("k,v,pad\n{}", rows(7919)))
        .csv("b", schema, &format!("k,v,pad\n{}", rows(104_729)));
    for (id, sql) in [
        ("s", "SELECT a.k, a.v, a.pad, b.pad AS other FROM a JOIN b ON a.k = b.k"),
        ("t", "SELECT a.k, a.v AS w, b.v FROM a JOIN b ON a.k = b.k ORDER BY b.v DESC, a.v + 1"),
    ] {
        j = j.node(id, "transform.sql", &format!("sql = '''{sql}'''\n[inputs]\na = \"a\"\nb = \"b\"")).out(&format!("o_{id}"), id);
    }
    let mut seen: Option<[String; 2]> = None;
    for mem in [4096, 128] {
        let cfg = EngineConfig { target_partitions: 8, memory_limit_mb: mem, ..Default::default() };
        j.run_with(&cfg).await.unwrap_or_else(|e| panic!("{mem} MB: {e:#}"));
        let out = [j.read("o_s"), j.read("o_t")];
        assert_eq!(out[0].lines().count() as i64, n + 1);
        match &seen {
            Some(s) => assert!(*s == out, "other rows with {mem} MB"),
            None => seen = Some(out),
        }
    }
}

const TEXTS: (&str, &str) = ("id = \"int\"\ns = \"string?\"", "id,s\n1,HK12\n2,kln3\n3,陳大文\n4,\n5,TW1\n");

fn branch(when: &str, var: &str, cell: &str) -> Job {
    let mut j = Job::new().csv("src", TEXTS.0, TEXTS.1).node(
        "m",
        "transform.map",
        &format!("input = \"src\"\n[stage_vars]\nsv = {var}\n[outputs.main]\nwhen = {when}\n[outputs.rest]\notherwise = true"),
    );
    let head = "| target | type | expr |\n| --- | --- | --- |\n| id | int | id |\n";
    j.body += &format!("#### Mapping: `m.main`\n\n{head}| a | string | {cell} |\n| b | string | sv |\n\n#### Mapping: `m.rest`\n\n{head}\n");
    j.out("o", "m.main").out("rest", "m.rest")
}

#[tokio::test]
async fn regular_expressions_work_wherever_sql_is_written() {
    // In '…' and '''…''' a \ is written once, in "…" twice, and in a table | becomes \|.
    let var = "\"regexp_replace(s, '\\\\d+', '#')\"";
    let j = branch("'''regexp_like(s, '^(hk|kln)\\d+$', 'i')'''", var, "regexp_replace(s, '^(HK\\|kln)(\\d+)$', '\\2-\\1')");
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "id,a,b\n1,12-HK,HK#\n2,3-kln,kln#\n");
    assert_eq!(j.read("rest"), "id\n3\n4\n5\n");
    // An empty value fits neither a pattern nor its opposite.
    let j = branch("'''NOT regexp_like(s, '\\p{Han}{2,}')'''", "\"s\"", "regexp_match(s, '([A-Za-z]+)')[1]");
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "id,a,b\n1,HK,HK12\n2,kln,kln3\n5,TW,TW1\n");
    assert_eq!(j.read("rest"), "id\n3\n4\n");

    let j = join(TEXTS, TEXTS, "keys = [\"id\"]\nright_filter = '''s ~ '^(HK|TW)\\d+$' '''");
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "id,s,s_right\n1,HK12,HK12\n5,TW1,TW1\n");
    let sql = |f: &str| Job::new().csv("src", TEXTS.0, TEXTS.1).node("q", "transform.sql", &format!("sql = '''SELECT id FROM src WHERE {f} ORDER BY id'''\n[inputs]\nsrc = \"src\"")).out("o", "q");
    let j = sql("regexp_like(s, '^\\p{Han}+$')");
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "id\n3\n");
}

#[test]
fn a_wrong_regular_expression_is_found_before_the_run() {
    let lookup = |f: &str| {
        Job::new().csv("a", TEXTS.0, TEXTS.1).csv("b", TEXTS.0, TEXTS.1).node("k", "transform.lookup", &format!("main = \"a\"\nref = \"b\"\nkeys = [\"id\"]\nref_filter = {f}"))
    };
    for (j, at) in [
        (branch("\"regexp_like(s, '[A-Z')\"", "\"s\"", "s"), "'when' of output 'main'"),
        (branch("\"true\"", "\"regexp_replace(s, '[A-Z', '')\"", "s"), "stage_vars 'sv'"),
        (branch("\"true\"", "\"s\"", "regexp_replace(s, '[A-Z', '')"), "column 'a' of output 'main'"),
        (join(TEXTS, TEXTS, "keys = [\"id\"]\nright_filter = \"s ~ '[A-Z'\""), "'right_filter'"),
        (lookup("\"regexp_like(s, '[A-Z')\""), "'ref_filter'"),
    ] {
        let e = format!("{:#}", j.build().expect_err(at));
        assert!(e.contains(at) && e.contains("the regular expression '[A-Z' cannot be used: unclosed character class"), "{at}: {e}");
    }
}

/// Back references and look-around, in every place and next to a pattern from a column.
#[tokio::test]
async fn patterns_may_refer_back_and_look_around() {
    const NO: (&str, &str) = ("id = \"int\"\ns = \"string?\"\np = \"string?\"", "id,s,p\n1,A5555,(5)\\1\n2,AB1234,^AB\n3,陳陳大文,(陳)\\1\n4,,(a)\\1\n5,xyXY,(xy)\\1\n6,A55,\n");
    let sql = |f: &str| {
        Job::new().csv("src", NO.0, NO.1).node("q", "transform.sql", &format!("sql = '''SELECT id, {f} AS a FROM src ORDER BY id'''\n[inputs]\nsrc = \"src\"")).out("o", "q")
    };
    for (f, want) in [
        (r"regexp_like(s, '(\d)\1{3}')", "true,false,false,,false,false"),
        (r"s ~ '(\d)\1{3}'", "true,false,false,,false,false"),
        (r"s !~ '(\d)\1'", "false,true,true,,true,false"),
        (r"s ~* '^(xy)\1$'", "false,false,false,,true,false"),
        (r"regexp_like(s, '(xy)\1', 'i')", "false,false,false,,true,false"),
        (r"regexp_like(s, '^A(?!B)')", "true,false,false,,false,true"),
        (r"regexp_like(s, '(?<=AB)\d+')", "false,true,false,,false,false"),
        (r"regexp_replace(s, '(.)\1', '<\1>')", "A<5>55,AB1234,<陳>大文,,xyXY,A<5>"),
        (r"regexp_replace(s, '(.)\1', '<\1>', 'g')", "A<5><5>,AB1234,<陳>大文,,xyXY,A<5>"),
        (r"regexp_replace(s, '(\d)(?=\d)', '\1-', 'g')", "A5-5-5-5,AB1-2-3-4,陳陳大文,,xyXY,A5-5"),
        (r"regexp_match(s, '(.)\1(.*)')[2]", "55,,大文,,,"),
        (r"regexp_match(s, '\d+(?=4)')[1]", ",123,,,,"),
        // Patterns from a column: advanced, plain and missing ones side by side.
        ("regexp_like(s, p)", "true,true,true,,false,"),
        ("regexp_replace(s, p, '')", "A55,1234,大文,,xyXY,"),
        // The new text has always been able to do this, and a backslash with a digit is no back reference.
        (r"regexp_replace(s, '([A-Z])(\d)', '\2-\1')", "5-A555,A1-B234,陳陳大文,,xyXY,5-A5"),
        (r"regexp_like(s, '\\1')", "false,false,false,,false,false"),
    ] {
        let j = sql(f);
        j.run().await.unwrap_or_else(|e| panic!("{f}: {e:#}"));
        let got: Vec<_> = j.read("o").lines().skip(1).map(|l| l.split_once(',').unwrap().1.to_string()).collect();
        assert_eq!(got.join(","), want, "{f}");
    }

    let j = branch(r"'''regexp_like(s, '^(?!TW)[A-Z]+\d')'''", "\"s\"", r"regexp_replace(s, '(\d)(?=\d)', '\1.')");
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "id,a,b\n1,HK1.2,HK12\n");
    let j = join(TEXTS, TEXTS, "keys = [\"id\"]\nright_filter = '''s ~ '^(?!TW)[A-Z]' '''");
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "id,s,s_right\n1,HK12,HK12\n");
}

/// Stopped, not taken as a value that does not fit; and the value itself is not shown.
#[tokio::test]
async fn a_pattern_that_takes_too_long_stops_the_run() {
    let data = format!("id,s\n1,{}b\n", "a".repeat(60));
    for f in [r"regexp_like(s, '^(a+)+\1$')", r"regexp_replace(s, '^(a+)+\1$', '') = ''", r"regexp_match(s, '^(a+)+\1$') IS NULL"] {
        let j = Job::new().csv("src", TEXTS.0, &data).node("q", "transform.sql", &format!("sql = '''SELECT id FROM src WHERE {f}'''\n[inputs]\nsrc = \"src\"")).out("o", "q");
        let e = j.error().await;
        assert!(e.contains("REGEXP_TOO_SLOW") && e.contains("a value of 61 characters") && !e.contains("aaa"), "{f}: {e}");
    }
}

#[tokio::test]
async fn empty_parquet_main_input_preserves_headers_in_lookup_and_join() {
    let prep = Job::new().csv("empty", "id = \"int\"\ncust = \"string\"\nd = \"date\"", "id,cust,d\n");
    let pq = prep.path().join("empty.parquet").display().to_string().replace('\\', "/");
    let prep = prep.node(
        "w",
        "sink.file",
        &format!("format = \"parquet\"\ninput = \"empty\"\nuri = \"{pq}\"\ncommit_protocol = \"two_phase_staging\""),
    );
    prep.run().await.unwrap();

    let mut j = Job::new()
        .node("pq", "source.file", &format!("format = \"parquet\"\nuri = \"{pq}\""))
        .csv("r1", "cust = \"string\"\nstatus = \"string\"", "cust,status\nA,Y\n")
        .csv("r2", "cust = \"string\"\ntier = \"string\"", "cust,tier\nA,gold\n")
        .csv("rates", "cust = \"string\"\neff_from = \"date\"\nrate = \"decimal(10, 4)\"", "cust,eff_from,rate\nA,2026-01-01,1.2500\n")
        .node(
            "lkp",
            "transform.lookup",
            "main = \"pq\"\nref = \"r1\"\nkeys = [\"cust\"]\non_miss = \"reject\"\n[[more]]\nref = \"r2\"\nkeys = [\"cust\"]",
        )
        .node(
            "rng",
            "transform.lookup",
            "main = \"pq\"\nref = \"rates\"\nkeys = [\"cust\"]\non_miss = \"reject\"\n[range]\nvalue = \"d\"\nfrom = \"eff_from\"",
        )
        .node("j_left", "transform.join", "left = \"pq\"\nright = \"r1\"\nkeys = [\"cust\"]\nhow = \"left\"")
        .node("j_inner", "transform.join", "left = \"pq\"\nright = \"r1\"\nkeys = [\"cust\"]\nhow = \"inner\"")
        .node("j_full", "transform.join", "left = \"pq\"\nright = \"r1\"\nkeys = [\"cust\"]\nhow = \"full\"\nselect = [\"status\"]")
        .node("m", "transform.map", "input = \"pq\"\n[outputs.main]\notherwise = true")
        .node("q", "transform.sql", "sql = \"SELECT id, cust FROM main\"\n[inputs]\nmain = \"pq\"")
        .node("dd", "transform.dedup", "input = \"pq\"\nkeys = [\"id\"]")
        .node("ag", "transform.aggregate", "input = \"pq\"\ngroup_by = [\"cust\"]\n[results]\nn = \"count(*)\"")
        .node("un", "transform.union", "inputs = [\"pq\", \"pq\"]");
    j.body += "#### Mapping: `m.main`\n\n| target | type | expr |\n| --- | --- | --- |\n| id | int | id |\n| cust | string | cust |\n\n";
    let j = j
        .out("o_lkp", "lkp")
        .out("o_lkp_rej", "lkp.reject")
        .out("o_rng", "rng")
        .out("o_rng_rej", "rng.reject")
        .out("o_left", "j_left")
        .out("o_inner", "j_inner")
        .out("o_full", "j_full")
        .out("o_map", "m.main")
        .out("o_sql", "q")
        .out("o_dd", "dd")
        .out("o_ag", "ag")
        .out("o_un", "un");
    j.run().await.unwrap();

    assert_eq!(j.read("o_lkp"), "id,cust,d,status,tier\n");
    assert_eq!(j.read("o_lkp_rej"), "id,cust,d,_reject_reason\n");
    assert_eq!(j.read("o_rng"), "id,cust,d,rate\n");
    assert_eq!(j.read("o_rng_rej"), "id,cust,d,_reject_reason\n");
    assert_eq!(j.read("o_left"), "id,cust,d,status\n");
    assert_eq!(j.read("o_inner"), "id,cust,d,status\n");
    assert_eq!(j.read("o_full"), "id,cust,d,status\n,A,,Y\n");
    assert_eq!(j.read("o_map"), "id,cust\n");
    assert_eq!(j.read("o_sql"), "id,cust\n");
    assert_eq!(j.read("o_dd"), "id,cust,d\n");
    assert_eq!(j.read("o_ag"), "cust,n\n");
    assert_eq!(j.read("o_un"), "id,cust,d\n");
}

#[tokio::test]
async fn map_subset_direct_column_projection_feeds_lookup() {
    let mut j = Job::new()
        .csv("src", "id = \"int\"\ncust = \"string\"\nextra = \"string\"", "id,cust,extra\n1,A,x\n2,B,y\n")
        .csv("ref_c", "cust = \"string\"\nname = \"string\"", "cust,name\nA,Alpha\nB,Beta\n")
        .node("m", "transform.map", "input = \"src\"\n[outputs.sub]\notherwise = true")
        .node("lkp", "transform.lookup", "main = \"m.sub\"\nref = \"ref_c\"\nkeys = [\"cust\"]\nselect = [\"name\"]");
    j.body += "#### Mapping: `m.sub`\n\n| target | type | expr |\n| --- | --- | --- |\n| cust | string | cust |\n\n";
    let j = j.out("o", "lkp");
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "cust,name\nA,Alpha\nB,Beta\n");
}

#[tokio::test]
async fn pipeline_norm_inv_and_norm_cdf_write_to_decimal_38_12() {
    let mut j = Job::new()
        .csv("src", "p = \"decimal(10, 4)\"", "p\n0.9990\n0.0005\n0.0100\n")
        .node("calc", "transform.map", "input = \"src\"\n[outputs.main]\notherwise = true");
    j.body += "#### Mapping: `calc.main`\n\n\
| target | type | expr |\n\
| --- | --- | --- |\n\
| p | decimal(10, 4) | p |\n\
| z | decimal(38, 12) | NORM_INV(p) |\n\
| back | decimal(38, 12) | NORM_CDF(NORM_INV(p)) |\n\n";
    let j = j.out("o", "calc.main");
    j.run().await.unwrap();
    let out = j.read("o");
    let lines: Vec<&str> = out.lines().collect();
    assert_eq!(lines[0], "p,z,back");
    assert_eq!(lines.len(), 4);
    let expected = [
        ("0.9990", 3.090232306167813_f64, 0.999_f64),
        ("0.0005", -3.2905267314919255_f64, 0.0005_f64),
        ("0.0100", -2.3263478740408408_f64, 0.01_f64),
    ];
    for (line, (exp_p, exp_z, exp_back)) in lines[1..].iter().zip(expected) {
        let cols: Vec<&str> = line.split(',').collect();
        assert_eq!(cols[0], exp_p);
        assert_eq!(cols[1].split_once('.').unwrap().1.len(), 12, "z={}", cols[1]);
        assert_eq!(cols[2].split_once('.').unwrap().1.len(), 12, "back={}", cols[2]);
        let z: f64 = cols[1].parse().unwrap();
        let back: f64 = cols[2].parse().unwrap();
        assert!((z - exp_z).abs() < 1e-11, "z={z}, exp={exp_z}");
        assert!((back - exp_back).abs() < 1e-11, "back={back}, exp={exp_back}");
    }
}

#[tokio::test]
async fn waterfall_high_scale_decimal_efficiency() {
    let j = Job::new()
        .csv("sup", "col_id = \"string\"\navail_amt = \"decimal(18, 2)\"", "col_id,avail_amt\nC1,100.00\n")
        .csv("dem", "exp_id = \"string\"\nexp_amt = \"decimal(18, 2)\"", "exp_id,exp_amt\nE1,100.00\n")
        .csv("lnk", "col_id = \"string\"\nexp_id = \"string\"\neff = \"decimal(12, 10)\"", "col_id,exp_id,eff\nC1,E1,0.3942857143\n")
        .node(
            "wf",
            "transform.waterfall",
            "supply = \"sup\"\ndemand = \"dem\"\nlinks = \"lnk\"\nlink_eff_col = \"eff\"\nscale = 2\n[[passes]]\nname = \"p1\"\nmode = \"priority\"",
        )
        .out("alloc", "wf.allocations")
        .out("sup_res", "wf.supply_residuals")
        .out("dem_res", "wf.demand_residuals");
    j.run().await.unwrap();

    assert_eq!(
        j.read("alloc"),
        "group_id,pass_name,exp_id,col_id,supply_used,demand_covered,efficiency,alloc_seq\n\
         GRP_E1,p1,E1,C1,100.00,39.42,0.3942857143,1\n"
    );
    assert_eq!(
        j.read("sup_res"),
        "group_id,col_id,orig_amt,used_amt,remaining_amt\nGRP_E1,C1,100.00,100.00,0.00\n"
    );
    assert_eq!(
        j.read("dem_res"),
        "group_id,exp_id,orig_amt,covered_amt,remaining_amt\nGRP_E1,E1,100.00,39.42,60.58\n"
    );
}

#[tokio::test]
async fn fsm_supports_booleans_quoted_literals_unquoted_in_and_reports_compile_errors() {
    let mut j_bool = Job::new()
        .csv(
            "s",
            "id = \"int\"\nflag = \"boolean?\"\nnum_flag = \"int?\"",
            "id,flag,num_flag\n1,true,1\n2,false,0\n3,true,0\n4,,\n5,false,1\n",
        )
        .node(
            "f",
            "transform.fsm",
            "input = \"s\"\ninitial_state = \"START\"\npools = [\"P_TT\", \"P_FF\", \"P_TF\", \"P_FT\", \"P_NULL\"]",
        );
    j_bool.body += r#"#### Transitions: `f`

| state | when | target | score_delta |
| :--- | :--- | :--- | ---: |
| `START` | `flag = TRUE AND num_flag = true` | `P_TT` | 10 |
| `START` | `flag = false AND num_flag <> true` | `P_FF` | 20 |
| `START` | `flag != FALSE AND num_flag = False` | `P_TF` | 30 |
| `START` | `flag <> true AND num_flag != false` | `P_FT` | 40 |
| `START` | `NOT (flag = true)` | `P_FF` | 0 |
| `START` | `TRUE` | `P_NULL` | 0 |

"#;
    let j_bool = j_bool.out("o", "f");
    j_bool.run().await.unwrap();
    assert_eq!(
        j_bool.read("o"),
        "id,flag,num_flag,pool,score,_decision_path\n\
         1,true,1,P_TT,10,START -> P_TT\n\
         2,false,0,P_FF,20,START -> P_FF\n\
         3,true,0,P_TF,30,START -> P_TF\n\
         4,,,P_NULL,0,START -> P_NULL\n\
         5,false,1,P_FT,40,START -> P_FT\n"
    );

    let mut j_str = Job::new()
        .csv(
            "s",
            "id = \"int\"\nt = \"string?\"\ncode = \"string?\"",
            "id,t,code\n\
             1,a<=b,A\n\
             2,O'K,B\n\
             3,\"x, y\",C\n\
             4,a AND b OR c,C\n\
             5,x IS NULL,C\n\
             6,\"x IN (1, 2)\",C\n\
             7,(hi),C\n\
             8,other,C\n\
             9,,C\n",
        )
        .node(
            "f",
            "transform.fsm",
            "input = \"s\"\ninitial_state = \"START\"\n\
             pools = [\"P_OP\", \"P_Q\", \"P_COMMA\", \"P_LOGIC\", \"P_NULL_TXT\", \"P_IN_TXT\", \"P_PAREN\", \"P_NOT_IN\", \"P_OTHER\"]",
        );
    j_str.body += r#"#### Transitions: `f`

| state | when | target | score_delta |
| :--- | :--- | :--- | ---: |
| `START` | `t = 'a<=b' AND code IN (A, B)` | `P_OP` | 0 |
| `START` | `t = 'O''K'` | `P_Q` | 0 |
| `START` | `t IN ('x, y', 'z')` | `P_COMMA` | 0 |
| `START` | `t = 'a AND b OR c'` | `P_LOGIC` | 0 |
| `START` | `t = 'x IS NULL'` | `P_NULL_TXT` | 0 |
| `START` | `t = 'x IN (1, 2)'` | `P_IN_TXT` | 0 |
| `START` | `(t = '(hi)')` | `P_PAREN` | 0 |
| `START` | `t NOT IN ('x, y', 'O''K')` | `P_NOT_IN` | 0 |
| `START` | `OTHERWISE` | `P_OTHER` | 0 |

"#;
    let j_str = j_str.out("o", "f");
    j_str.run().await.unwrap();
    assert_eq!(
        j_str.read("o"),
        "id,t,code,pool,score,_decision_path\n\
         1,a<=b,A,P_OP,0,START -> P_OP\n\
         2,O'K,B,P_Q,0,START -> P_Q\n\
         3,\"x, y\",C,P_COMMA,0,START -> P_COMMA\n\
         4,a AND b OR c,C,P_LOGIC,0,START -> P_LOGIC\n\
         5,x IS NULL,C,P_NULL_TXT,0,START -> P_NULL_TXT\n\
         6,\"x IN (1, 2)\",C,P_IN_TXT,0,START -> P_IN_TXT\n\
         7,(hi),C,P_PAREN,0,START -> P_PAREN\n\
         8,other,C,P_NOT_IN,0,START -> P_NOT_IN\n\
         9,,C,P_OTHER,0,START -> P_OTHER\n"
    );

    let bad_fsm = |when: &str| {
        let mut j = Job::new()
            .csv(
                "s",
                "over3 = \"int\"\nover6 = \"int\"\na = \"int\"\nb = \"int\"\nflag = \"boolean\"\nt = \"string\"",
                "over3,over6,a,b,flag,t\n1,1,1,1,true,x\n",
            )
            .node(
                "fsm_bad",
                "transform.fsm",
                "input = \"s\"\ninitial_state = \"START\"\npools = [\"P_OK\"]",
            );
        j.body += &format!(
            "#### Transitions: `fsm_bad`\n\n\
             | state | when | target | score_delta |\n\
             | :--- | :--- | :--- | ---: |\n\
             | `START` | `{when}` | `P_OK` | 0 |\n\
             | `START` | `OTHERWISE` | `P_OK` | 0 |\n\n"
        );
        format!("{:#}", j.build().expect_err(when))
    };

    for (when, detail) in [
        ("over3 = over6", "over6"),
        ("a + b > 1", "+ b > 1"),
        ("t LIKE 'A%'", "LIKE"),
        ("t < 'B'", "string comparison"),
        ("flag > false", "boolean comparison"),
        ("flag < true", "boolean comparison"),
    ] {
        let e = bad_fsm(when);
        assert!(
            e.contains("fsm_bad")
                && e.contains("START")
                && e.contains(when)
                && e.contains(detail)
                && e.contains("transform.map"),
            "{when}: {e}"
        );
    }

    let e_col = bad_fsm("no_such_col = 1");
    assert!(
        e_col.contains("fsm_bad")
            && e_col.contains("START")
            && e_col.contains("no_such_col = 1")
            && e_col.contains("no column 'no_such_col'"),
        "{e_col}"
    );
}

#[tokio::test]
async fn fsm_reasons_col_collects_matched_reasons_and_uses_none_when_absent() {
    let mut j = Job::new()
        .csv(
            "s",
            "id = \"int\"\nage = \"int\"\ndelinq = \"int\"\ndti = \"decimal(10, 2)\"",
            "id,age,delinq,dti\n\
             1,17,0,0.20\n\
             2,30,2,0.20\n\
             3,40,0,0.30\n\
             4,40,0,0.50\n\
             5,60,0,0.30\n\
             6,60,0,0.50\n",
        )
        .node(
            "f",
            "transform.fsm",
            "input = \"s\"\ninitial_state = \"START\"\nbase_score = 100\n\
             pools = [\"POOL_OK\", \"POOL_REVIEW\", \"POOL_DECLINE\"]\n\
             reasons_col = \"_reasons\"",
        );
    j.body += r#"#### Transitions: `f`

| state | when | target | score_delta | reason |
| :--- | :--- | :--- | ---: | :--- |
| `START` | `age < 18` | `POOL_DECLINE` | 0 | `UNDERAGE` |
| `START` | `delinq >= 2` | `POOL_DECLINE` | 0 | `HIGH_DELINQ` |
| `START` | `age < 55` | `PRIME` | 50 | `PRIME_AGE` |
| `START` | `OTHERWISE` | `SENIOR` | 30 | |
| `PRIME` | `dti < 0.40` | `POOL_OK` | 100 | `LOW_DTI` |
| `PRIME` | `OTHERWISE` | `POOL_REVIEW` | -10 | |
| `SENIOR` | `dti < 0.40` | `POOL_OK` | 80 | |
| `SENIOR` | `OTHERWISE` | `POOL_REVIEW` | -10 | `HIGH_DTI` |

"#;
    let j = j.out("o", "f");
    j.run().await.unwrap();
    assert_eq!(
        j.read("o"),
        "id,age,delinq,dti,pool,score,_decision_path,_reasons\n\
         1,17,0,0.20,POOL_DECLINE,100,START -> POOL_DECLINE,UNDERAGE\n\
         2,30,2,0.20,POOL_DECLINE,100,START -> POOL_DECLINE,HIGH_DELINQ\n\
         3,40,0,0.30,POOL_OK,250,START -> PRIME -> POOL_OK,PRIME_AGE; LOW_DTI\n\
         4,40,0,0.50,POOL_REVIEW,140,START -> PRIME -> POOL_REVIEW,PRIME_AGE\n\
         5,60,0,0.30,POOL_OK,210,START -> SENIOR -> POOL_OK,NONE\n\
         6,60,0,0.50,POOL_REVIEW,120,START -> SENIOR -> POOL_REVIEW,HIGH_DTI\n"
    );
}

/// As decimals these factors need more than 38 digits.
#[tokio::test]
async fn to_float_lets_a_formula_multiply_long_decimals() {
    let mut j = Job::new()
        .csv("src", "k = \"decimal(20, 16)?\"\nlgd = \"decimal(20, 14)\"\nead = \"decimal(18, 2)\"", "k,lgd,ead\n0.1234567890123456,0.40000000000000,1000000.00\n,0.4,1.00\n")
        .node("calc", "transform.map", "input = \"src\"\n[outputs.main]\notherwise = true");
    j.body += "#### Mapping: `calc.main`\n\n| target | type | expr |\n| --- | --- | --- |\n\
| rwa | decimal(18, 2) | TO_FLOAT(k) * lgd * 12.5 * ead |\n| one | decimal(5, 2) | 1 / TO_FLOAT(4) |\n\n";
    let j = j.out("o", "calc.main");
    j.run().await.unwrap();
    assert_eq!(j.read("o"), "rwa,one\n617283.95,0.25\n,0.25\n");
}

// --- Flow tests ----------------------------------------------------------------------------------

#[tokio::test]
async fn flow_test_runs_full_pipeline_contracts_and_leaves_project_dir_clean() {
    let dir = tempfile::tempdir().unwrap();
    let out_valid = dir.path().join("out_valid.csv").display().to_string().replace('\\', "/");
    let out_agg = dir.path().join("out_agg.csv").display().to_string().replace('\\', "/");
    let out_bad = dir.path().join("out_bad.csv").display().to_string().replace('\\', "/");
    let md = format!(
        r#"~~~~toml pipeline
id = "flow_demo"
version = "1"
[params]
biz_date = {{ type = "date", default = "2026-01-01" }}
~~~~

~~~~toml node
id = "src_txn"
type = "source.file"
format = "csv"
uri = "missing_txn.csv"
[schema]
id = "int!"
ccy = "string!"
amt = "decimal(18, 2)!"
note = "string?"
[on_parse_error]
route_to = "snk_bad"
~~~~

~~~~toml node
id = "src_fx"
type = "source.file"
format = "csv"
uri = "missing_fx.csv"
[schema]
ccy = "string!"
rate = "decimal(10, 4)!"
~~~~

~~~~toml node
id = "lkp"
type = "transform.lookup"
main = "src_txn"
ref = "src_fx"
keys = ["ccy"]
select = ["rate"]
on_miss = "null_fill"
~~~~

~~~~toml node
id = "tr_map"
type = "transform.map"
input = "lkp"
[outputs.valid]
when = "rate IS NOT NULL"
unmapped = "drop"
[outputs.other]
otherwise = true
unmapped = "drop"
~~~~

#### Mapping: `tr_map.valid`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `id` | `int` | `id` | |
| `ccy` | `string` | `ccy` | |
| `hkd` | `decimal(18, 2)` | `CAST(amt * rate AS DECIMAL(18, 2))` | |
| `note` | `string?` | `note` | |
| `biz_dt` | `date` | `$biz_date` | |

#### Mapping: `tr_map.other`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `id` | `int` | `id` | |

~~~~toml node
id = "agg"
type = "transform.aggregate"
input = "tr_map.valid"
group_by = ["ccy"]
[results]
total_hkd = "sum(hkd)"
cnt = "count(*)"
~~~~

~~~~toml node
id = "snk_valid"
type = "sink.file"
format = "csv"
input = "tr_map.valid"
uri = "{out_valid}"
circuit_breaker = {{ max_reject_rate = 0.01 }}
~~~~

~~~~toml node
id = "snk_agg"
type = "sink.file"
format = "csv"
input = "agg"
uri = "{out_agg}"
~~~~

~~~~toml node
id = "snk_bad"
type = "sink.file"
format = "csv"
input = "src_txn.reject"
uri = "{out_bad}"
~~~~

~~~~toml test
id = "c_rows"
type = "contract"
assert = "src_txn.RAW_COUNT() == snk_valid.COUNT() + tr_map.other.COUNT() + snk_bad.COUNT()"
~~~~

~~~~toml test
id = "c_warn"
type = "contract"
assert = "src_txn.COUNT() == snk_agg.COUNT()"
on_fail = "warn"
~~~~

~~~~toml test
id = "tc_ok"
type = "flow"
[params]
biz_date = "2025-12-31"
~~~~

#### Input: `tc_ok.src_txn`

| ccy | id | amt |
| :--- | ---: | ---: |
| USD | 1 | 10.00 |
| USD | 2 | 20.00 |
| HKD | 3 | 50.00 |
| EUR | 4 | 5.00 |

#### Input: `tc_ok.src_fx`

| ccy | rate |
| :--- | ---: |
| USD | 7.8000 |
| HKD | 1.0000 |

#### Expect: `tc_ok.snk_valid`

| id | ccy | hkd | note | biz_dt |
| ---: | :--- | ---: | :--- | :--- |
| 1 | USD | 78.00 | NULL | 2025-12-31 |
| 2 | USD | 156.00 | NULL | 2025-12-31 |
| 3 | HKD | 50.00 | NULL | 2025-12-31 |

#### Expect: `tc_ok.snk_agg`

| ccy | total_hkd | cnt |
| :--- | ---: | ---: |
| USD | 234.00 | 2 |
| HKD | 50.00 | 1 |

#### Expect: `tc_ok.snk_bad`

| _source_file | _source_row | _raw_line | _reject_reason |
| :--- | ---: | :--- | :--- |

~~~~toml test
id = "tc_with_rej"
type = "flow"
match_mode = "subset"
[params]
biz_date = "2025-12-31"
~~~~

#### Input: `tc_with_rej.src_txn`

| id | ccy | amt |
| ---: | :--- | ---: |
| 1 | HKD | 10.00 |

#### Input: `tc_with_rej.src_txn.reject`

| _raw_line | _reject_reason |
| :--- | :--- |
| bad_line | INVALID_DECIMAL |

#### Input: `tc_with_rej.src_fx`

| ccy | rate |
| :--- | ---: |
| HKD | 1.0000 |

#### Expect: `tc_with_rej.snk_bad`

| _raw_line | _reject_reason |
| :--- | :--- |
| bad_line | INVALID_DECIMAL |

~~~~toml test
id = "tc_bad_expect"
type = "flow"
[params]
biz_date = "2025-12-31"
~~~~

#### Input: `tc_bad_expect.src_txn`

| id | ccy | amt |
| ---: | :--- | ---: |
| 1 | USD | 10.00 |

#### Input: `tc_bad_expect.src_fx`

| ccy | rate |
| :--- | ---: |
| USD | 7.8000 |

#### Expect: `tc_bad_expect.snk_valid`

| id | ccy | hkd | note | biz_dt |
| ---: | :--- | ---: | :--- | :--- |
| 1 | USD | 79.00 | NULL | 2025-12-31 |
"#
    );

    let doc = pipemd::parse_pipe_md(&md).unwrap();
    let defaults = ir::ProjectDefaults { root: dir.path().to_path_buf(), ..Default::default() };
    let ir = ir::compile_pipeline(&doc, &defaults).unwrap();
    let outcomes = run_pipeline_tests(&ir).await.unwrap();

    let by_id = |id: &str| &outcomes.iter().find(|o| o.id == id).unwrap().status;
    assert_eq!(by_id("tc_ok"), &TestStatus::Passed);
    assert_eq!(by_id("tc_with_rej"), &TestStatus::Passed);
    assert!(matches!(by_id("tc_bad_expect"), TestStatus::Failed(m) if m.contains("snk_valid")), "{:?}", by_id("tc_bad_expect"));
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0, "flow test must not create files in project dir");
}

#[tokio::test]
async fn flow_test_reports_contract_failure_missing_input_wrong_names_and_unsupported_nodes() {
    async fn run_one(md: &str) -> Vec<engine::TestOutcome> {
        let doc = pipemd::parse_pipe_md(md).unwrap();
        let ir = ir::compile_pipeline(&doc, &ir::ProjectDefaults::default()).unwrap();
        run_pipeline_tests(&ir).await.unwrap()
    }

    // Contract mismatch fails flow test.
    let contract_fail = r#"~~~~toml pipeline
id = "p_contract"
~~~~
~~~~toml node
id = "s"
type = "source.file"
format = "csv"
uri = "s.csv"
[schema]
id = "int!"
~~~~
~~~~toml node
id = "q"
type = "transform.sql"
sql = "SELECT id FROM main WHERE id > 1"
[inputs]
main = "s"
~~~~
~~~~toml node
id = "w"
type = "sink.file"
format = "csv"
input = "q"
uri = "w.csv"
~~~~
~~~~toml test
id = "c_cnt"
type = "contract"
assert = "s.COUNT() == w.COUNT()"
~~~~
~~~~toml test
id = "tc"
type = "flow"
~~~~
#### Input: `tc.s`
| id |
| ---: |
| 1 |
| 2 |
#### Expect: `tc.w`
| id |
| ---: |
| 2 |
"#;
    let res = run_one(contract_fail).await;
    let tc = &res.iter().find(|o| o.id == "tc").unwrap().status;
    assert!(matches!(tc, TestStatus::Failed(m) if m.contains("RECONCILIATION_CONTRACT_FAILED")), "{tc:?}");

    // Missing Input, non-source Input, unknown Expect, extra column, and empty Expect.
    let bad_tables = r#"~~~~toml pipeline
id = "p_err"
~~~~
~~~~toml node
id = "a"
type = "source.file"
format = "csv"
uri = "a.csv"
[schema]
id = "int!"
~~~~
~~~~toml node
id = "b"
type = "source.file"
format = "csv"
uri = "b.csv"
[schema]
id = "int!"
v = "string!"
~~~~
~~~~toml node
id = "j"
type = "transform.join"
left = "a"
right = "b"
keys = ["id"]
~~~~
~~~~toml node
id = "w"
type = "sink.file"
format = "csv"
input = "j"
uri = "w.csv"
~~~~
~~~~toml test
id = "tc_missing"
type = "flow"
~~~~
#### Input: `tc_missing.a`
| id |
| ---: |
| 1 |
#### Expect: `tc_missing.w`
| id | v |
| ---: | :--- |
| 1 | x |
~~~~toml test
id = "tc_not_src"
type = "flow"
~~~~
#### Input: `tc_not_src.j`
| id |
| ---: |
| 1 |
#### Expect: `tc_not_src.w`
| id | v |
| ---: | :--- |
| 1 | x |
~~~~toml test
id = "tc_bad_exp"
type = "flow"
~~~~
#### Input: `tc_bad_exp.a`
| id |
| ---: |
| 1 |
#### Input: `tc_bad_exp.b`
| id | v |
| ---: | :--- |
| 1 | x |
#### Expect: `tc_bad_exp.no_such`
| id |
| ---: |
| 1 |
~~~~toml test
id = "tc_extra_col"
type = "flow"
~~~~
#### Input: `tc_extra_col.a`
| id | bogus |
| ---: | :--- |
| 1 | z |
#### Input: `tc_extra_col.b`
| id | v |
| ---: | :--- |
| 1 | x |
#### Expect: `tc_extra_col.w`
| id | v |
| ---: | :--- |
| 1 | x |
~~~~toml test
id = "tc_no_exp"
type = "flow"
~~~~
#### Input: `tc_no_exp.a`
| id |
| ---: |
| 1 |
"#;
    let res = run_one(bad_tables).await;
    let err_of = |id: &str| match &res.iter().find(|o| o.id == id).unwrap().status {
        TestStatus::Failed(m) => m.clone(),
        other => panic!("{id}: expected Failed, got {other:?}"),
    };
    assert!(err_of("tc_missing").contains("missing Input for source 'b'"));
    assert!(err_of("tc_not_src").contains("not a source node") && err_of("tc_not_src").contains("'j'"));
    assert!(err_of("tc_bad_exp").contains("unknown stage 'no_such'"));
    assert!(err_of("tc_extra_col").contains("unknown column 'bogus'"));
    assert!(err_of("tc_no_exp").contains("no expected result"));

    // Unsupported nodes: exec.db, transform.surrogate_key, transform.scd2.
    let exec_db_md = r#"~~~~toml pipeline
id = "p_exec"
~~~~
~~~~toml node
id = "step_db"
type = "exec.db"
connection = "db"
sql = "SELECT 1"
~~~~
~~~~toml node
id = "s"
type = "source.file"
format = "csv"
uri = "s.csv"
[schema]
id = "int!"
~~~~
~~~~toml node
id = "w"
type = "sink.file"
format = "csv"
input = "s"
uri = "w.csv"
~~~~
~~~~toml test
id = "tc"
type = "flow"
~~~~
#### Input: `tc.s`
| id |
| ---: |
| 1 |
#### Expect: `tc.w`
| id |
| ---: |
| 1 |
"#;
    let res = run_one(exec_db_md).await;
    assert!(matches!(&res[0].status, TestStatus::Failed(m) if m.contains("step_db") && m.contains("exec.db")), "{:?}", res[0].status);

    let sk_md = r#"~~~~toml pipeline
id = "p_sk"
~~~~
~~~~toml node
id = "s"
type = "source.file"
format = "csv"
uri = "s.csv"
[schema]
id = "int!"
~~~~
~~~~toml node
id = "sk"
type = "transform.surrogate_key"
input = "s"
keys = ["id"]
output = "k"
key_map = "cust_sk"
~~~~
~~~~toml node
id = "w"
type = "sink.file"
format = "csv"
input = "sk"
uri = "w.csv"
~~~~
~~~~toml test
id = "tc"
type = "flow"
~~~~
#### Input: `tc.s`
| id |
| ---: |
| 1 |
#### Expect: `tc.w`
| id | k |
| ---: | ---: |
| 1 | 1 |
"#;
    let res = run_one(sk_md).await;
    assert!(matches!(&res[0].status, TestStatus::Failed(m) if m.contains("sk") && m.contains("transform.surrogate_key")), "{:?}", res[0].status);

    let scd2_md = r#"~~~~toml pipeline
id = "p_scd2"
~~~~
~~~~toml node
id = "s"
type = "source.file"
format = "csv"
uri = "s.csv"
[schema]
id = "string!"
tier = "string!"
~~~~
~~~~toml node
id = "dim"
type = "transform.scd2"
input = "s"
target_uri = "dim_out"
business_keys = ["id"]
tracked_cols = ["tier"]
~~~~
~~~~toml test
id = "tc"
type = "flow"
~~~~
#### Input: `tc.s`
| id | tier |
| :--- | :--- |
| C1 | A |
#### Expect: `tc.dim`
| id | tier |
| :--- | :--- |
| C1 | A |
"#;
    let res = run_one(scd2_md).await;
    assert!(matches!(&res[0].status, TestStatus::Failed(m) if m.contains("dim") && m.contains("transform.scd2")), "{:?}", res[0].status);
}

#[tokio::test]
async fn flow_test_tolerances_parquet_header_types_and_subflow() {
    let md = r#"~~~~toml pipeline
id = "p_tol"
~~~~
~~~~toml node
id = "src"
type = "source.file"
format = "parquet"
uri = "missing.parquet"
~~~~
~~~~toml node
id = "tr"
type = "transform.sql"
sql = "SELECT grp, ead FROM main"
[inputs]
main = "src"
~~~~
~~~~toml node
id = "snk"
type = "sink.file"
format = "parquet"
input = "tr"
uri = "out.parquet"
~~~~
~~~~toml test
id = "tc_abs_ok"
type = "flow"
tolerance = "0.01"
~~~~
#### Input: `tc_abs_ok.src`
| grp string | ead decimal(18, 4) |
| :--- | ---: |
| A | 100.0050 |
| A | 200.0000 |
| B | 50.0000 |
#### Expect: `tc_abs_ok.snk`
| grp | ead |
| :--- | ---: |
| B | 50.0000 |
| A | 200.0050 |
| A | 100.0000 |
~~~~toml test
id = "tc_abs_fail"
type = "flow"
tolerance = "0.0049"
~~~~
#### Input: `tc_abs_fail.src`
| grp string | ead decimal(18, 4) |
| :--- | ---: |
| A | 100.0050 |
#### Expect: `tc_abs_fail.snk`
| grp | ead |
| :--- | ---: |
| A | 100.0000 |
~~~~toml test
id = "tc_rel_ok"
type = "flow"
relative_tolerance = "0.001"
~~~~
#### Input: `tc_rel_ok.src`
| grp string | ead decimal(18, 4) |
| :--- | ---: |
| A | 10000.0000 |
#### Expect: `tc_rel_ok.snk`
| grp | ead |
| :--- | ---: |
| A | 10009.0000 |
~~~~toml test
id = "tc_rel_fail"
type = "flow"
relative_tolerance = "0.0008"
~~~~
#### Input: `tc_rel_fail.src`
| grp string | ead decimal(18, 4) |
| :--- | ---: |
| A | 10000.0000 |
#### Expect: `tc_rel_fail.snk`
| grp | ead |
| :--- | ---: |
| A | 10009.0000 |
~~~~toml test
id = "tc_node_tol"
target = "tr"
tolerance = "0.01"
~~~~
#### Input: `tc_node_tol.main`
| grp | ead |
| :--- | ---: |
| A | 10.005 |
#### Expect: `tc_node_tol.out`
| grp | ead |
| :--- | ---: |
| A | 10.000 |
"#;
    let doc = pipemd::parse_pipe_md(md).unwrap();
    let ir = ir::compile_pipeline(&doc, &ir::ProjectDefaults::default()).unwrap();
    let outcomes = run_pipeline_tests(&ir).await.unwrap();
    let by_id = |id: &str| &outcomes.iter().find(|o| o.id == id).unwrap().status;
    assert_eq!(by_id("tc_abs_ok"), &TestStatus::Passed);
    assert!(matches!(by_id("tc_abs_fail"), TestStatus::Failed(_)));
    assert_eq!(by_id("tc_rel_ok"), &TestStatus::Passed);
    assert!(matches!(by_id("tc_rel_fail"), TestStatus::Failed(_)));
    assert_eq!(by_id("tc_node_tol"), &TestStatus::Passed);

    // Subflow expansion and input_checks in a flow test.
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir_all(dir.path().join("pipelines")).unwrap();
    fs::write(
        dir.path().join("pipelines/sub.pipe.md"),
        r#"~~~~toml pipeline
id = "sub"
[input.raw]
ead = "decimal(18, 2)"
[outputs]
out = "m.out"
~~~~
~~~~toml node
id = "m"
type = "transform.map"
input = "raw"
[outputs.out]
otherwise = true
unmapped = "drop"
~~~~
#### Mapping: `m.out`
| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `doubled` | `decimal(18, 2)` | `ead * 2` | |
"#,
    )
    .unwrap();
    let outer = r#"~~~~toml pipeline
id = "outer"
~~~~
~~~~toml node
id = "src"
type = "source.file"
format = "parquet"
uri = "missing.parquet"
~~~~
~~~~toml node
id = "sub"
type = "subflow"
pipe = "pipelines/sub.pipe.md"
[inputs]
raw = "src"
~~~~
~~~~toml node
id = "snk"
type = "sink.file"
format = "csv"
input = "sub.out"
uri = "out.csv"
~~~~
~~~~toml test
id = "tc_sub_ok"
type = "flow"
~~~~
#### Input: `tc_sub_ok.src`
| ead decimal(18, 2) |
| ---: |
| 10.00 |
#### Expect: `tc_sub_ok.snk`
| doubled |
| ---: |
| 20.00 |
~~~~toml test
id = "tc_sub_bad_type"
type = "flow"
~~~~
#### Input: `tc_sub_bad_type.src`
| ead string |
| :--- |
| 10.00 |
#### Expect: `tc_sub_bad_type.snk`
| doubled |
| ---: |
| 20.00 |
"#;
    let defaults = ir::ProjectDefaults { root: dir.path().to_path_buf(), ..Default::default() };
    let ir = ir::compile_pipeline(&pipemd::parse_pipe_md(outer).unwrap(), &defaults).unwrap();
    let outcomes = run_pipeline_tests(&ir).await.unwrap();
    assert_eq!(outcomes.iter().find(|o| o.id == "tc_sub_ok").unwrap().status, TestStatus::Passed);
    assert!(matches!(
        &outcomes.iter().find(|o| o.id == "tc_sub_bad_type").unwrap().status,
        TestStatus::Failed(m) if m.contains("subflow 'sub'")
    ));
}

#[test]
fn flow_test_validate_rejects_bad_type_target_and_negative_tolerance() {
    let compile = |test_block: &str| {
        let md = format!(
            "~~~~toml pipeline\nid = \"p_val\"\n~~~~\n\
             ~~~~toml fn\nname = \"f\"\nparams = [{{ name = \"x\", type = \"int\" }}]\nreturns = \"int\"\nbody = \"x\"\n~~~~\n\
             ~~~~toml node\nid = \"s\"\ntype = \"source.file\"\nformat = \"csv\"\nuri = \"s.csv\"\n[schema]\nid = \"int!\"\n~~~~\n\
             ~~~~toml test\n{test_block}\n~~~~\n"
        );
        let doc = pipemd::parse_pipe_md(&md).unwrap();
        ir::compile_pipeline(&doc, &ir::ProjectDefaults::default())
            .expect_err(test_block)
            .to_string()
    };

    assert!(compile("id = \"t\"\ntype = \"flw\"").contains("\"contract\" or \"flow\""));
    assert!(compile("id = \"t\"\ntype = \"flow\"\ntarget = \"s\"").contains("unknown setting 'target'"));
    assert!(compile("id = \"t\"\ntype = \"flow\"\ntolerance = \"-0.01\"").contains("must not be negative"));
    assert!(compile("id = \"t\"\ntype = \"flow\"\nrelative_tolerance = \"-1e-9\"").contains("must not be negative"));
    assert!(compile("id = \"t\"\ntype = \"flow\"\ntolerance = \"abc\"").contains("must be a number"));
    assert!(compile("id = \"t\"\ntarget = \"s\"\nrelative_tolerance = \"NaN\"").contains("finite"));
    assert!(compile("id = \"t\"\ntarget = \"fn:f\"\ntolerance = \"0.01\"").contains("unknown setting 'tolerance'"));
}

#[tokio::test]
async fn flow_test_can_read_a_parameter_file_of_the_project() {
    let dir = tempfile::tempdir().unwrap();
    let rates = dir.path().join("rates.csv");
    fs::write(&rates, "ccy,rate\nUSD,7.8000\n").unwrap();
    let flow = |setting: &str, expect: &str| {
        format!(
            "~~~~toml pipeline\nid = \"p\"\n~~~~\n\n~~~~toml node\nid = \"txn\"\ntype = \"source.file\"\nuri = \"none.csv\"\n[schema]\nccy = \"string!\"\namt = \"decimal(18, 2)!\"\n~~~~\n\n\
             ~~~~toml node\nid = \"rates\"\ntype = \"source.file\"\nuri = \"{}\"\n[schema]\nccy = \"string!\"\nrate = \"decimal(9, 4)!\"\n~~~~\n\n\
             ~~~~toml node\nid = \"q\"\ntype = \"transform.sql\"\nsql = \"SELECT t.ccy, CAST(t.amt * r.rate AS DECIMAL(18, 2)) AS hkd FROM t JOIN r ON t.ccy = r.ccy\"\n[inputs]\nt = \"txn\"\nr = \"rates\"\n~~~~\n\n\
             ~~~~toml node\nid = \"o\"\ntype = \"sink.file\"\nformat = \"csv\"\ninput = \"q\"\nuri = \"o.csv\"\n~~~~\n\n\
             ~~~~toml test\nid = \"t\"\ntype = \"flow\"\n{setting}\n~~~~\n\n#### Input: `t.txn`\n\n| ccy | amt |\n| --- | --- |\n| USD | 2.00 |\n\n#### Expect: `t.o`\n\n| ccy | hkd |\n| --- | --- |\n| USD | {expect} |\n",
            rates.display().to_string().replace('\\', "/")
        )
    };
    for (setting, expect, want) in [
        ("read_files = [\"rates\"]", "15.60", None),
        ("read_files = [\"rates\"]", "15.70", Some("mismatch")),
        ("", "15.60", Some("add it to read_files")),
        ("read_files = [\"rates\", \"q\"]", "15.60", Some("does not read a file")),
        ("read_files = [\"rates\", \"txn\"]", "15.60", Some("also has an Input")),
    ] {
        let ir = ir::compile_pipeline(&pipemd::parse_pipe_md(&flow(setting, expect)).unwrap(), &ir::ProjectDefaults::default()).unwrap();
        let got = run_pipeline_tests(&ir).await.unwrap().remove(0).status;
        match want {
            None => assert_eq!(got, TestStatus::Passed, "{setting}"),
            Some(w) => assert!(matches!(&got, TestStatus::Failed(m) if m.contains(w)), "{setting}: {got:?}"),
        }
    }
}

/// The amounts keep their three decimal places, and the hint names the side that is used.
#[tokio::test]
async fn waterfall_scale_follows_the_amounts_and_lint_names_the_side_of_order_by() {
    let flow = |scale: &str| {
        Job::new()
            .csv("s", "sid = \"string!\"\namt = \"decimal(18, 3)\"", "sid,amt\nA,10.005\n")
            .csv("dm", "did = \"string!\"\namt = \"decimal(18, 2)\"\nprio = \"int\"", "did,amt,prio\nX,6.00,1\nY,6.00,2\n")
            .csv("l", "sid = \"string!\"\ndid = \"string!\"\nprio = \"int\"", "sid,did,prio\nA,X,2\nA,Y,1\n")
            .node("w", "transform.waterfall", &format!("supply = \"s\"\ndemand = \"dm\"\nlinks = \"l\"\nsupply_key = \"sid\"\nsupply_amt = \"amt\"\ndemand_key = \"did\"\ndemand_amt = \"amt\"\n{scale}[[passes]]\nmode = \"priority\"\norder_by = [\"prio ASC\"]"))
            .node("q", "transform.sql", "sql = \"SELECT did, demand_covered FROM w ORDER BY alloc_seq\"\n[inputs]\nw = \"w\"")
            .out("o", "q")
    };
    for (scale, want) in [("", "Y,6.000\nX,4.005\n"), ("scale = 2\n", "Y,6.00\nX,4.01\n")] {
        let j = flow(scale);
        j.run().await.unwrap();
        assert_eq!(j.read("o"), format!("did,demand_covered\n{want}"));
    }
    let hints = ir::lint_pipeline(&flow("").build().unwrap().0);
    let hint = hints.iter().find(|d| d.code == "FS-LINT-008").expect("a hint for prio");
    assert!(hint.message.starts_with("order_by column 'prio' is in links and demand; the value of links is used"), "{}", hint.message);
}

/// With little memory the waterfall works on a part of the groups at a time, by way of the disk. The
/// rows, their order and the warning about unknown keys are the same.
#[tokio::test]
async fn waterfall_in_parts_gives_the_same_rows_in_the_same_order() {
    let mut n = 7u64;
    let mut next = |most: u64| {
        n = n.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (n >> 33) % most
    };
    let rows = 150_000;
    let (mut s, mut d, mut l) = (String::from("sid,amt,note\n"), String::from("did,amt,due\n"), String::from("sid,did,cap,eff,rank\n"));
    for i in 0..rows {
        s += &format!("K{i},{}.{:02},a long text that nobody needs\n", next(1000), next(100));
        d += &format!("K{i},{}.{:02},2026-{:02}-01\n", next(1000), next(100), 1 + next(12));
        // Some keys do not exist, many have no link, and K1 is in a large group.
        let to = if next(50) == 0 { 1 } else { next(rows + 20) };
        l += &format!("K{},K{to},{}.00,0.{},{}\n", next(rows + 20), next(900), 1 + next(9), 1 + next(2));
    }
    let mut j = Job::new()
        .csv("s", "sid = \"string!\"\namt = \"decimal(18, 2)\"\nnote = \"string\"", &s)
        .csv("dm", "did = \"string!\"\namt = \"decimal(18, 2)\"\ndue = \"date\"", &d)
        .csv("l", "sid = \"string!\"\ndid = \"string!\"\ncap = \"decimal(18, 2)\"\neff = \"decimal(9, 4)\"\nrank = \"string\"", &l)
        .node("w", "transform.waterfall", "supply = \"s\"\ndemand = \"dm\"\nlinks = \"l\"\nsupply_key = \"sid\"\nsupply_amt = \"amt\"\ndemand_key = \"did\"\ndemand_amt = \"amt\"\nlink_cap_col = \"cap\"\nlink_eff_col = \"eff\"\nlink_pass_col = \"rank\"\n[[passes]]\nmode = \"priority\"\nfilter_value = \"1\"\norder_by = [\"due ASC\"]\n[[passes]]\nmode = \"pro_rata\"\nfilter_value = \"2\"");
    for (o, from) in [("a", "w.allocations"), ("dr", "w.demand_residuals"), ("sr", "w.supply_residuals")] {
        j = j.out(o, from);
    }
    let mut results = Vec::new();
    for memory_limit_mb in [4000, 60] {
        let done = j.run_with(&EngineConfig { memory_limit_mb, ..Default::default() }).await.unwrap();
        let ignored: Vec<_> = done.warnings.iter().filter(|w| w.contains("were ignored")).cloned().collect();
        assert_eq!(ignored.len(), 1, "{:?}", done.warnings);
        results.push((ignored, ["a", "dr", "sr"].map(|o| j.read(o))));
    }
    assert!(results[0].1[0].lines().count() > 50_000);
    assert!(results[0] == results[1], "the parts give other rows");
}

#[test]
fn deleting_by_a_condition_belongs_to_merge() {
    let with = |rest: &str| {
        let j = Job::new().csv("s", "id = \"int\"", "id\n1\n");
        j.node("o", "sink.db", &format!("input = \"s\"\nconnection = \"db\"\ntable = \"t\"\n{rest}")).build().map(|_| ())
    };
    with("mode = \"merge\"\ndelete_when = \"id = 1\"").unwrap();
    for wrong in ["mode = \"insert\"\ndelete_when = \"id = 1\"", "delete_when = \"id = 1\"", "mode = \"merge\"\ndelete_when = \"\"", "mode = \"merge\"\ndelete_when = true"] {
        let e = format!("{:#}", with(wrong).unwrap_err());
        assert!(e.contains("delete_when"), "{wrong}: {e}");
    }
}

#[test]
fn sql_for_a_database_names_only_what_is_there() {
    let job = |ty: &str, rest: &str| {
        let mut j = Job::new().node("s", ty, &format!("connection = \"db\"\n{rest}"));
        if ty == "source.db" {
            j = j.out("o", "s");
        }
        fs::create_dir_all(j.path().join("params")).unwrap();
        fs::write(j.path().join("params/db.toml"), "[dev]\nschema = \"dwh\"\nwrong = \"a b\"\n").unwrap();
        j.sets = "param_sets = [\"db\"]\n".into();
        j
    };
    let check = |ty: &str, rest: &str| -> Result<(), String> {
        let j = job(ty, rest);
        let (ir, _) = j.build().map_err(|e| format!("{e:#}"))?;
        engine::check_env(j.path(), &ir, "dev").map_err(|e| format!("{e:#}"))
    };
    for ok in [
        "SELECT * FROM ${env.schema}.t WHERE d = $biz_date",
        "SELECT * FROM t_${param.biz_date:yyyyMM} -- ${env.nothing}",
        "SELECT * FROM v$session WHERE a = '${other}'",
        "SELECT * FROM \\\"${env.wrong}\\\".t",
    ] {
        check("source.db", &format!("sql = \"{ok}\"")).unwrap();
        check("exec.db", &format!("sql = \"{ok}\"")).unwrap();
    }
    for (rest, wants) in [
        ("sql = \"SELECT * FROM ${param.nope}.t\"", vec!["'sql' uses ${param.nope}", "biz_date"]),
        ("sql = \"SELECT * FROM t WHERE a = $nope\"", vec!["'sql' uses $nope"]),
        ("sql = \"SELECT 1\"\npost_sql = [\"SELECT 2\", \"DELETE FROM ${param.nope}\"]", vec!["'post_sql' uses ${param.nope}"]),
        ("sql = \"SELECT * FROM ${env.nope}.t\"", vec!["stage 's', sql", "${env.nope}"]),
        ("sql = \"SELECT * FROM ${env.wrong}.t\"", vec!["${env.wrong}", "'a b' is not a name", "$name"]),
        ("sql = \"SELECT * FROM ${schema}.t\"", vec!["${schema}"]),
        ("sql = \"SELECT '${secret.token}'\"", vec!["${secret.token}", "only"]),
    ] {
        let e = check("source.db", rest).unwrap_err();
        assert!(wants.iter().all(|w| e.contains(w)), "{rest}: {e}");
    }
}

#[test]
fn an_update_of_a_table_says_what_its_settings_can_be() {
    let check = |rest: &str| {
        let j = Job::new().csv("s", "id = \"int\"", "id\n1\n").node("w", "sink.db", &format!("input = \"s\"\nconnection = \"db\"\ntable = \"t\"\n{rest}"));
        j.build().map(|_| ()).map_err(|e| format!("{e:#}"))
    };
    check("mode = \"update\"").unwrap();
    check("mode = \"update\"\nkeys = [\"id\"]\non_miss = \"ignore\"").unwrap();
    for (rest, wants) in [
        ("mode = \"merge\"\non_miss = \"ignore\"", "'on_miss' goes with mode = \"update\""),
        ("mode = \"update\"\non_miss = \"reject\"", "fail_job"),
        ("mode = \"update\"\ndelete_when = \"id = 1\"", "'delete_when' goes with"),
        ("keys = [\"id\"]", "\"update\" or \"replace\""),
    ] {
        let e = check(rest).unwrap_err();
        assert!(e.contains(wants), "{rest}: {e}");
    }
}

/// `validate` prepares the SQL as a run does, so what a run would refuse is known before.
#[tokio::test]
async fn validate_knows_functions_and_their_types() {
    let schema = "id = \"int\"\nCustomerID = \"string\"\namt = \"decimal(9, 2)\"\nd = \"date\"";
    let data = "id,CustomerID,amt,d\n1,a,2.5,2020-01-01\n";
    async fn check(j: Job) -> Result<(), String> {
        let (ir, _) = j.build().unwrap();
        engine::check_expressions(j.path(), &ir, "dev").await.map_err(|e| format!("{e:#}"))
    }
    let sql = |value: &str| {
        Job::new().csv("s", schema, data).node("q", "transform.sql", &format!("sql = '''SELECT {value} AS v FROM x'''\n[inputs]\nx = \"s\""))
    };
    for (value, says) in [
        ("nosuch(id)", "stage 'q': there is no function 'nosuch'"),
        ("roundd(amt, 2)", "there is no function 'roundd'; did you mean 'round'?"),
        ("upper(id)", "upper(Int64) does not fit the types that the function takes: upper(String)"),
        ("round(d, 2)", "does not fit the types that the function takes: round(Decimal, Int32)"),
        ("round_half_up(d, 2)", "does not support input type Date32"),
        ("amt + d", "Cannot coerce arithmetic expression"),
        ("CustomerID", "the column is 'CustomerID'; write \"CustomerID\" in double quotes"),
    ] {
        let e = check(sql(value)).await.expect_err(value);
        assert!(e.contains(says), "{value}: {e}");
        assert!(sql(value).run().await.is_err(), "{value} runs");
    }
    // Values are not looked at: this cast may never be reached.
    for value in ["\"CustomerID\"", "CASE WHEN id = 9 THEN CAST('x' AS int) END", "date_trunc('month', d)", "count(*) OVER ()"] {
        check(sql(value)).await.unwrap();
    }
    // Without [schema] the types are not known, but the functions are.
    let without = |value: &str| {
        let j = sql(value);
        fs::write(j.path().join("s.csv"), data).unwrap();
        Job { body: j.body.replace(&format!("[schema]\n{schema}"), ""), ..j }
    };
    check(without("round(id)")).await.unwrap();
    assert!(check(without("nosuch(id)")).await.unwrap_err().contains("no function 'nosuch'"));

    let map = |var: &str, when: &str, value: &str| {
        Job::new().csv("s", schema, data).node("m", "transform.map", &format!(
            "input = \"s\"\n[stage_vars]\nsv = \"{var}\"\n[outputs.main]\nwhen = \"{when}\"\nmapping = '''\n| target | type | expr |\n|---|---|---|\n| v | string? | {value} |\n'''\n[outputs.rest]\notherwise = true\nmapping = '''\n| target | type | expr |\n|---|---|---|\n| id | int | id |\n'''"
        ))
    };
    check(map("amt * 2", "id > 0", "upper(CAST(sv AS string))")).await.unwrap();
    for (var, when, value, says) in [
        ("nosuch(id)", "id > 0", "'a'", "no function 'nosuch'"),
        ("id", "nosuch(id) > 0", "'a'", "no function 'nosuch'"),
        ("id", "id > 0", "nosuch(id)", "no function 'nosuch'"),
        ("id", "id > 0", "upper(sv)", "upper(Int64) does not fit"),
    ] {
        let e = check(map(var, when, value)).await.expect_err(says);
        assert!(e.contains("stage 'm'") && e.contains(says), "{e}");
    }
}

#[tokio::test]
async fn a_mapping_keeps_the_names_of_its_columns() {
    let j = |sql: &str| {
        Job::new()
            .csv("s", "id = \"int\"\nCust_No = \"string\"", "id,Cust_No\n1,a\n")
            .node("m", "transform.map", "input = \"s\"\n[outputs.main]\nunmapped = \"passthrough\"\nmapping = '''\n| target | type | expr |\n|---|---|---|\n| CustomerID | string | \"Cust_No\" |\n| \"OrderDate\" | date | DATE '2026-01-02' |\n| Cust_No | string | upper(\"Cust_No\") |\n| 年 | int | 2026 |\n'''")
            .out("o", "m.main")
            .node("q", "transform.sql", &format!("sql = '''SELECT {sql} FROM x'''\n[inputs]\nx = \"m.main\""))
            .out("p", "q")
    };
    let good = j("\"CustomerID\", \"OrderDate\" AS d");
    good.run().await.unwrap();
    assert_eq!(good.read("o"), "CustomerID,OrderDate,Cust_No,年,id\na,2026-01-02,A,2026,1\n");
    assert_eq!(good.read("p"), "CustomerID,d\na,2026-01-02\n");
    let bad = j("CustomerID");
    let e = engine::check_expressions(bad.path(), &bad.build().unwrap().0, "dev").await.unwrap_err();
    assert!(format!("{e:#}").contains("stage 'q': SQL reads 'customerid' without quotes as small letters, but the column is 'CustomerID'"), "{e:#}");
}

#[tokio::test]
async fn variables_may_use_each_other_in_any_number() {
    // Each second variable uses the one before it, and the last names one in capitals.
    let vars: String = (0..40).map(|i| if i % 2 == 0 { format!("v{i} = \"id + {i}\"\n") } else { format!("v{i} = \"v{} * 2\"\n", i - 1) }).collect();
    let j = Job::new().csv("s", "id = \"int\"", "id\n1\n").node("m", "transform.map", &format!(
        "input = \"s\"\n[stage_vars]\n{vars}last = \"V39 + v0 + V38\"\n[outputs.main]\nwhen = \"last > v1\"\nunmapped = \"passthrough\"\nmapping = '''\n| target | type | expr |\n|---|---|---|\n| total | int | last |\n'''"
    )).out("o", "m.main");
    j.run().await.unwrap();
    // The columns stand in the order in which the variables are written.
    let names: Vec<String> = (0..40).map(|i| format!("v{i}")).collect();
    let values: Vec<String> = (0..40).map(|i| if i % 2 == 0 { 1 + i } else { i * 2 }.to_string()).collect();
    assert_eq!(j.read("o"), format!("total,id,{},last\n118,1,{},118\n", names.join(","), values.join(",")));
    // One that uses a later one is refused, whichever layer they are in.
    let j = |a: &str, b: &str| Job::new().csv("s", "id = \"int\"", "id\n1\n").node("m", "transform.map", &format!(
        "input = \"s\"\n[stage_vars]\n{a}\n{b}\n[outputs.main]\nmapping = '''\n| target | type | expr |\n|---|---|---|\n| b | int | b |\n'''"
    ));
    j("a = \"id\"", "b = \"a\"").run().await.unwrap();
    assert!(j("b = \"a\"", "a = \"id\"").build().is_err());
}

#[tokio::test]
async fn a_double_is_read_calculated_and_written() {
    let schema = "id = \"int\"\nrate = \"double?\"";
    let mut j = Job::new()
        .csv("s", schema, "id,rate\n1,0.1\n2,1.5E-10\n3,\n4,-0\n5,0.0\n6,12345678.123456789\n")
        .node("m", "transform.map", "input = \"s\"\n[outputs.main]\nmapping = '''\n| target | type | expr |\n|---|---|---|\n| id | int | id |\n| twice | double? | rate * 2 |\n| low | boolean? | rate < $floor |\n| third | double | 1.0 / 3 |\n| back | decimal(18, 4)? | rate |\n'''")
        .out("o", "m.main")
        .node("z", "transform.sql", "sql = \"SELECT rate, count(*) AS n FROM x WHERE rate = 0 GROUP BY rate\"\n[inputs]\nx = \"s\"")
        .out("p", "z")
        .node("b", "transform.join", "left = \"s\"\nright = \"s2\"\nkeys = [\"rate\"]\nhow = \"inner\"")
        .csv("s2", "k = \"int\"\nrate = \"double?\"", "k,rate\n7,0\n8,\n9,1e-1\n")
        .out("q", "b");
    j.sets = "[params.floor]\ntype = \"double\"\ndefault = \"5e-2\"\n".to_string();
    j.run().await.unwrap();
    assert_eq!(
        j.read("o"),
        "id,twice,low,third,back\n1,0.2,false,0.3333333333333333,0.1000\n2,3e-10,true,0.3333333333333333,0.0000\n3,,,0.3333333333333333,\n\
         4,0.0,true,0.3333333333333333,0.0000\n5,0.0,true,0.3333333333333333,0.0000\n6,24691356.24691358,false,0.3333333333333333,12345678.1235\n"
    );
    // -0 is 0.
    assert_eq!(j.read("p"), "rate,n\n0.0,2\n");
    assert_eq!(j.read("q"), "id,rate,k\n1,0.1,9\n4,0.0,7\n5,0.0,7\n");
    for bad in ["NaN", "inf", "1,5", "abc", "1e999", "0x1"] {
        let e = Job::new().csv("s", schema, &format!("id,rate\n1,\"{bad}\"\n")).out("o", "s").error().await;
        assert!(e.contains("INVALID_DOUBLE:rate"), "{bad}: {e}");
    }
    let float = Job::new().csv("s", "id = \"int\"\nrate = \"float\"", "id,rate\n1,1\n").build();
    assert!(format!("{:#}", float.unwrap_err()).contains("double for rates"));
}

#[test]
fn an_amount_as_double_is_pointed_out() {
    let hints = |c: &str| {
        let column = &format!("\"{c}\"");
        let j = Job::new().csv("s", &format!("{column} = \"double\""), &format!("{c}\n1\n")).out("o", "s");
        ir::lint_pipeline(&j.build().unwrap().0).iter().filter(|d| d.code == "FS-LINT-010").count()
    };
    assert_eq!(["loan_amt", "Balance", "結餘"].map(hints), [1, 1, 1]);
    assert_eq!(["pd", "amt_ratio", "alphabet", "fee_rate"].map(hints), [0, 0, 0, 0]);
}

#[tokio::test]
async fn fail_stops_only_when_its_row_is_calculated() {
    let data = "id,ccy,rate,day\n1,HKD,1.0,2026-01-01\n2,USD,7.8,2026-01-02\n3,,,\n";
    let j = |sql: &str| {
        Job::new()
            .csv("s", "id = \"int\"\nccy = \"string?\"\nrate = \"decimal(9, 4)?\"\nday = \"date?\"", data)
            .node("q", "transform.sql", &format!("sql = \"\"\"{sql}\"\"\"\n[inputs]\nx = \"s\""))
            .out("o", "q")
    };
    // Not calculated, wherever it stands and whatever type it has to fit.
    for sql in [
        "SELECT id, CASE WHEN id < 9 THEN rate ELSE fail('a') END AS v FROM x",
        "SELECT id, CASE WHEN id > 9 THEN fail('a') ELSE day END AS v FROM x",
        "SELECT id, CASE id WHEN 9 THEN fail('a') WHEN 1 THEN true ELSE false END AS v FROM x",
        "SELECT id, COALESCE(rate, id, fail('a')) AS v FROM x",
        "SELECT id, NVL(id, fail('a')) AS v, ifnull(ccy || '', CASE WHEN id = 3 THEN 'x' ELSE fail('a') END) AS w FROM x",
        "SELECT id, COALESCE(ccy, fail('a')) AS v FROM x WHERE ccy IS NOT NULL",
        "SELECT count(*) AS n, CASE WHEN count(*) <> 3 THEN fail('a') END AS v FROM x",
        "SELECT sum(CASE WHEN id > 9 THEN fail('a') ELSE rate END) AS v FROM x",
        "SELECT id, CASE WHEN id > 9 THEN CAST(fail('a') AS DECIMAL(5, 2)) + 1 ELSE 2.5 END AS v FROM x ORDER BY v, id",
        "SELECT id FROM x WHERE CASE WHEN id < 9 THEN true ELSE fail('a') END",
        "SELECT fail('a') AS v FROM x WHERE id > 9",
        "SELECT a.id, CASE WHEN b.id IS NULL THEN fail('a') ELSE b.rate END AS v FROM x a LEFT JOIN x b ON a.id = b.id",
    ] {
        j(sql).run().await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
    }
    for sql in [
        "SELECT id, COALESCE(rate, fail('no rate for row ' || id)) AS v FROM x",
        "SELECT id, NVL(rate, fail('no rate for row ' || id)) AS v FROM x",
        "SELECT id, CASE WHEN rate > 0 THEN rate ELSE fail('no rate for row ' || id) END AS v FROM x",
        "SELECT max(CASE WHEN day IS NULL THEN fail('no rate for row 3') ELSE day END) AS v FROM x",
        "SELECT CASE WHEN count(*) = 3 THEN fail('no rate for row 3') END AS v FROM x",
        "SELECT fail('no rate for row 3')",
    ] {
        let e = j(sql).error().await;
        assert_eq!(e, "stage 'q': STOPPED_BY_RULE: no rate for row 3", "{sql}");
        assert!(engine::check_expressions(j(sql).path(), &j(sql).build().unwrap().0, "dev").await.is_ok(), "{sql}");
    }
    let e = j("SELECT CASE WHEN ccy IS NULL THEN fail(ccy) END AS v FROM x").error().await;
    assert!(e.contains("because the text is NULL"), "{e}");
    let wrong = j("SELECT CASE WHEN id = 9 THEN fail(1) END AS v FROM x");
    let e = engine::check_expressions(wrong.path(), &wrong.build().unwrap().0, "dev").await.unwrap_err();
    assert!(format!("{e:#}").contains("fail() takes one text"), "{e:#}");

    // In a mapping, for a variable, a value and a condition.
    let map = |var: &str, when: &str, value: &str| {
        Job::new()
            .csv("s", "id = \"int\"\nccy = \"string?\"", "id,ccy\n1,HKD\n2,\n")
            .node("m", "transform.map", &format!("input = \"s\"\n[stage_vars]\nv = \"{var}\"\n[outputs.main]\nwhen = \"{when}\"\nmapping = '''\n| target | type | expr |\n|---|---|---|\n| id | int | id |\n| v | string? | v |\n| w | decimal(9, 2) | {value} |\n'''\n[outputs.rest]\notherwise = true\nmapping = '''\n| target | type | expr |\n|---|---|---|\n| id | int | id |\n'''"))
            .out("o", "m.main")
            .out("p", "m.rest")
    };
    let fine = map("CASE WHEN id > 9 THEN fail('a') ELSE ccy END", "ccy IS NOT NULL", "COALESCE(1.5, fail('a'))");
    fine.run().await.unwrap();
    assert_eq!(fine.read("o"), "id,v,w\n1,HKD,1.50\n");
    // The other output does not calculate this value.
    map("ccy", "ccy IS NOT NULL", "CASE WHEN ccy IS NULL THEN fail('a') ELSE 1 END").run().await.unwrap();
    for j in [map("COALESCE(ccy, fail('no currency'))", "true", "1"), map("ccy", "true", "CASE WHEN ccy IS NULL THEN fail('no currency') ELSE 1 END")] {
        assert_eq!(j.error().await, "stage 'm': STOPPED_BY_RULE: no currency");
        assert!(!j.path().join("o.csv").exists());
    }
}
