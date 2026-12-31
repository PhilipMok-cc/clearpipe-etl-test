pub mod parser;
pub mod patcher;
pub mod table;

pub use patcher::{named_input, named_inputs, rewrite_refs, rewrite_table};
pub use parser::{parse_format_md, parse_pipe_md, AnchoredTable, BlockKind, PipeDocument, Span, TableAnchorKind, TomlBlock};
pub use table::{parse_markdown_table, render_gfm_table, MarkdownTable};

use thiserror::Error;

#[derive(Debug, Error)]
pub enum PipeMdError {
    #[error("unclosed TOML frontmatter starting at line {line}")]
    UnclosedFrontmatter { line: usize },

    #[error("unclosed ~~~~toml {kind} block starting at line {line}")]
    UnclosedBlock { line: usize, kind: String },

    #[error("unknown ~~~~toml block kind '{kind}' at line {line}; expected pipeline, node, test, fn, or sequence")]
    UnknownBlockKind { line: usize, kind: String },

    #[error("~~~~toml {kind} at line {line} does not belong in a format file, which has one ~~~~toml format block")]
    NotInFormatFile { line: usize, kind: String },

    #[error("forbidden '~~~~' found inside block content at line {line}; use '----' or '====' instead")]
    ForbiddenFenceInContent { line: usize },

    #[error("forbidden '~~~~' found in patched value for node '{node_id}' key '{key}'")]
    ForbiddenFenceInValue { node_id: String, key: String },

    #[error("failed to parse TOML in {block} block near line {line}: {source}")]
    TomlParse {
        line: usize,
        block: String,
        #[source]
        source: toml_edit::TomlError,
    },

    #[error("invalid markdown table at line {line}: {message}")]
    InvalidTable { line: usize, message: String },

    #[error("node '{node_id}' not found in document")]
    NodeNotFound { node_id: String },

    #[error("invalid node id '{node_id}'; must be non-empty ASCII alphanumeric or underscore")]
    InvalidNodeId { node_id: String },

    #[error("node '{node_id}' already exists in document")]
    DuplicateNode { node_id: String },

    #[error("anchored table '{kind}: {key}' not found in document")]
    TableNotFound { kind: String, key: String },
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE_DOC: &str = r#"+++
id = "demo_flow"
version = "0.1.0"
+++

# Demo Pipeline
This human-readable prose MUST survive patching untouched.

~~~~toml fn
name = "double_it"
params = [{ name = "x", type = "int64" }]
returns = "int64"
body = "x * 2"
~~~~

~~~~toml node
id = "src_orders"
type = "source.file"
format = "csv"
uri = "data/orders.csv" # keep this inline comment
~~~~

#### Mapping: `tr.valid`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `id` | `string` | `a \|\| b` | concat |

#### Cases: `tc_double`
| x | expect |
| ---: | ---: |
| 2 | 4 |
| 5 | 10 |
"#;

    #[test]
    fn parses_frontmatter_and_blocks() {
        let doc = parse_pipe_md(SAMPLE_DOC).expect("parse should succeed");
        assert!(doc.frontmatter.is_some());
        assert_eq!(doc.blocks.len(), 2);
        assert_eq!(doc.blocks[0].kind, BlockKind::Fn);
        assert_eq!(doc.blocks[0].name(), Some("double_it"));
        assert_eq!(doc.blocks[1].kind, BlockKind::Node);
        assert_eq!(doc.blocks[1].id(), Some("src_orders"));
        assert_eq!(doc.tables.len(), 2);
    }

    #[test]
    fn extracts_anchored_tables_with_backtick_and_pipe_unescape() {
        let doc = parse_pipe_md(SAMPLE_DOC).expect("parse should succeed");
        let mapping = doc
            .find_table(TableAnchorKind::Mapping, "tr.valid")
            .expect("mapping table found");
        assert_eq!(mapping.table.headers, vec!["target", "type", "expr", "note"]);
        assert_eq!(mapping.table.rows[0][0], Some("id".to_string()));
        assert_eq!(mapping.table.rows[0][1], Some("string".to_string()));
        assert_eq!(mapping.table.rows[0][2], Some("a || b".to_string()));

        let cases = doc
            .find_table(TableAnchorKind::Cases, "tc_double")
            .expect("cases table found");
        assert_eq!(cases.table.rows.len(), 2);
    }

    #[test]
    fn rejects_four_tildes_inside_comment() {
        let bad = r#"~~~~toml node
id = "s1"
# ~~~~ forbidden separator
type = "source.file"
format = "csv"
uri = "a.csv"
~~~~
"#;
        let err = parse_pipe_md(bad).expect_err("must reject ~~~~ inside block");
        assert!(matches!(err, PipeMdError::ForbiddenFenceInContent { line: 3 }));
    }

    #[test]
    fn parses_markdown_table_with_null_and_separator() {
        let tbl = parse_markdown_table(
            r#"
| id | amt    | note |
| -- | ------ | ---- |
| 1  | 100.00 | ok   |
| 2  | NULL   | miss |
"#,
        )
        .expect("table should parse");
        assert_eq!(tbl.headers, vec!["id", "amt", "note"]);
        assert_eq!(tbl.rows.len(), 2);
        assert_eq!(tbl.rows[0][1], Some("100.00".to_string()));
        assert_eq!(tbl.rows[1][1], None);
    }

    #[test]
    fn patch_preserves_prose_and_inline_comments() {
        let doc = parse_pipe_md(SAMPLE_DOC).expect("parse should succeed");
        let patched = doc
            .patch_node_str("src_orders", "uri", "data/orders_v2.csv")
            .expect("patch should succeed");
        assert!(patched.contains("This human-readable prose MUST survive patching untouched."));
        assert!(patched.contains("# keep this inline comment"));
        assert!(patched.contains(r#"uri = "data/orders_v2.csv""#));
        let reparsed = parse_pipe_md(&patched).expect("reparsed doc should be valid");
        assert_eq!(
            reparsed.find_node("src_orders").unwrap().doc["uri"].as_str(),
            Some("data/orders_v2.csv")
        );
    }

    #[test]
    fn patch_table_replaces_only_target_table() {
        let doc = parse_pipe_md(SAMPLE_DOC).expect("parse should succeed");
        let patched = doc
            .patch_table(
                TableAnchorKind::Cases,
                "tc_double",
                "| x | expect |\n| ---: | ---: |\n| 3 | 6 |\n",
            )
            .expect("patch_table should succeed");
        assert!(patched.contains("This human-readable prose MUST survive patching untouched."));
        assert!(patched.contains("#### Mapping: `tr.valid`"));
        let reparsed = parse_pipe_md(&patched).expect("reparsed doc valid");
        let cases = reparsed.find_table(TableAnchorKind::Cases, "tc_double").unwrap();
        assert_eq!(cases.table.rows.len(), 1);
        assert_eq!(cases.table.rows[0][0], Some("3".to_string()));
    }

    #[test]
    fn supports_pipeline_block_without_frontmatter() {
        let md = r#"# Clean Doc

~~~~toml pipeline
id = "clean_flow"
version = "1.0.0"
~~~~

~~~~toml node
id = "s1"
type = "source.file"
format = "csv"
uri = "a.csv"
~~~~
"#;
        let doc = parse_pipe_md(md).expect("parse should succeed");
        assert!(doc.frontmatter.is_none());
        let meta = doc.pipeline_meta().expect("pipeline_meta should find block");
        assert_eq!(meta.get("id").and_then(|v| v.as_str()), Some("clean_flow"));
        assert_eq!(meta.get("version").and_then(|v| v.as_str()), Some("1.0.0"));
    }

    #[test]
    fn renders_gfm_table_and_patches_sql_input_and_append() {
        let tbl_md = render_gfm_table(
            &[
                "target".to_string(),
                "type".to_string(),
                "expr".to_string(),
                "note".to_string(),
            ],
            &[vec![
                "k".to_string(),
                "string".to_string(),
                "a || b".to_string(),
                "concat".to_string(),
            ]],
        );
        assert!(tbl_md.contains(r"`a \|\| b`"));
        let reparsed_tbl = parse_markdown_table(&tbl_md).unwrap();
        assert_eq!(reparsed_tbl.rows[0][2], Some("a || b".to_string()));

        let base = r#"~~~~toml pipeline
id = "p_ui"
~~~~

# Intro prose kept intact.

~~~~toml node
id = "src"
type = "source.file"
format = "csv"
uri = "data/a.csv" # keep comment
~~~~

~~~~toml node
id = "tr"
type = "transform.sql"
sql = '''
SELECT * FROM main
'''

[inputs]
main = "src"
~~~~

## 4. Tests
"#;
        let doc = parse_pipe_md(base).unwrap();
        let patched_sql = doc
            .patch_node_sql("tr", "SELECT id, 1 AS flag\nFROM main")
            .unwrap();
        assert!(patched_sql.contains("# Intro prose kept intact."));
        assert!(patched_sql.contains("# keep comment"));
        let doc2 = parse_pipe_md(&patched_sql).unwrap();
        assert!(doc2
            .find_node("tr")
            .unwrap()
            .doc["sql"]
            .as_str()
            .unwrap()
            .contains("1 AS flag"));

        let patched_in = doc2.patch_node_input("tr", "other_src", Some("main")).unwrap();
        let doc3 = parse_pipe_md(&patched_in).unwrap();
        assert_eq!(
            doc3.find_node("tr").unwrap().doc["inputs"]["main"].as_str(),
            Some("other_src")
        );

        let appended = doc3
            .append_node_block(
                "### 3.x `snk_new`\n\n~~~~toml node\nid = \"snk_new\"\ntype = \"sink.file\"\nformat = \"parquet\"\ninput = \"tr\"\nuri = \"data/out/new.parquet\"\n~~~~",
            )
            .unwrap();
        assert!(appended.find("snk_new").unwrap() < appended.find("## 4. Tests").unwrap());
        assert!(!appended.contains("---\n\n---"));
        let doc4 = parse_pipe_md(&appended).unwrap();
        assert!(doc4.find_node("snk_new").is_some());

        let deleted = doc4.delete_node_block("snk_new").unwrap();
        let doc5 = parse_pipe_md(&deleted).unwrap();
        assert!(doc5.find_node("snk_new").is_none());
        assert!(doc5.find_node("tr").is_some());
        assert!(deleted.contains("## 4. Tests"));
    }

    #[test]
    fn transform_sql_fan_in_preserves_main_and_supports_disconnect() {
        let md = r#"~~~~toml pipeline
id = "fan_in"
~~~~

~~~~toml node
id = "tr"
type = "transform.sql"
sql = "SELECT * FROM main"

[inputs]
~~~~
"#;
        let doc = parse_pipe_md(md).unwrap();
        let p1 = doc.patch_node_input("tr", "src_a", None).unwrap();
        let doc1 = parse_pipe_md(&p1).unwrap();
        let p2 = doc1.patch_node_input("tr", "src_b", None).unwrap();
        let doc2 = parse_pipe_md(&p2).unwrap();
        let ins = doc2.find_node("tr").unwrap().doc["inputs"].as_table().unwrap();
        assert_eq!(ins.get("main").and_then(|v| v.as_str()), Some("src_a"));
        assert_eq!(ins.get("src_b").and_then(|v| v.as_str()), Some("src_b"));

        let p3 = doc2.remove_node_input("tr", "src_b").unwrap();
        let doc3 = parse_pipe_md(&p3).unwrap();
        let ins3 = doc3.find_node("tr").unwrap().doc["inputs"].as_table().unwrap();
        assert_eq!(ins3.get("main").and_then(|v| v.as_str()), Some("src_a"));
        assert!(ins3.get("src_b").is_none());
    }

    #[test]
    fn parses_and_patches_transitions_table() {
        let md = r#"~~~~toml pipeline
id = "fsm_p"
~~~~

~~~~toml node
id = "fsm_demo"
type = "transform.fsm"
input = "src"
pools = ["POOL_DECLINE", "POOL_OK"]
~~~~

#### Transitions: `fsm_demo`

| state | when | target | score_delta |
| :--- | :--- | :--- | ---: |
| `START` | `age < 18` | `POOL_DECLINE` | 0 |
| `START` | `OTHERWISE` | `POOL_OK` | 50 |
"#;
        let doc = parse_pipe_md(md).unwrap();
        let tr = doc
            .find_table(TableAnchorKind::Transitions, "fsm_demo")
            .expect("transitions table found");
        assert_eq!(tr.table.rows.len(), 2);

        let new_tbl = render_gfm_table(
            &[
                "state".into(),
                "when".into(),
                "target".into(),
                "score_delta".into(),
            ],
            &[vec![
                "START".into(),
                "OTHERWISE".into(),
                "POOL_VIP".into(),
                "100".into(),
            ]],
        );
        let patched = doc
            .patch_table(TableAnchorKind::Transitions, "fsm_demo", &new_tbl)
            .unwrap();
        let patched2 = parse_pipe_md(&patched)
            .unwrap()
            .patch_node_string_array("fsm_demo", "pools", &["POOL_VIP".into()])
            .unwrap();
        let reparsed = parse_pipe_md(&patched2).unwrap();
        let tr2 = reparsed
            .find_table(TableAnchorKind::Transitions, "fsm_demo")
            .unwrap();
        assert_eq!(tr2.table.rows.len(), 1);
        assert_eq!(tr2.table.rows[0][2], Some("POOL_VIP".to_string()));
        let pools = reparsed
            .find_node("fsm_demo")
            .unwrap()
            .doc
            .get("pools")
            .and_then(|i| i.as_array())
            .unwrap();
        assert_eq!(pools.len(), 1);
        assert_eq!(pools.get(0).and_then(|v| v.as_str()), Some("POOL_VIP"));
    }

    #[test]
    fn lines_to_further_sheets_are_told_from_the_first() {
        let md = "~~~~toml node\nid = \"a\"\ntype = \"source.file\"\nuri = \"a.csv\"\n~~~~\n\n~~~~toml node\nid = \"x\"\ntype = \"sink.file\"\ninput = \"a\"\nuri = \"x.xlsx\"\n\n[more_sheets]\n\"明細 1\" = \"a\"\nTwo = \"b\"\n~~~~\n";
        let doc = parse_pipe_md(md).unwrap();
        let get = |text: &str, sheet: &str| {
            let d = parse_pipe_md(text).unwrap();
            let x = d.find_node("x").unwrap();
            (x.doc["input"].as_str().unwrap().to_string(), x.doc.get("more_sheets").and_then(|t| t.get(sheet)?.as_str().map(String::from)))
        };
        assert_eq!(get(&doc.rename_node("a", "c").unwrap(), "明細 1"), ("c".into(), Some("c".into())));
        assert_eq!(get(&doc.patch_node_input("x", "c", Some("Two")).unwrap(), "Two"), ("a".into(), Some("c".into())));
        assert_eq!(get(&doc.patch_node_input("x", "c", None).unwrap(), "Two"), ("c".into(), Some("b".into())));
        let one = doc.remove_node_input("x", "Two").unwrap();
        assert_eq!(get(&one, "Two"), ("a".into(), None));
        let none = parse_pipe_md(&one).unwrap().remove_node_input("x", "明細 1").unwrap();
        assert!(!none.contains("more_sheets") && none.contains("input = \"a\""), "{none}");
        assert_eq!(get(&doc.remove_node_input("x", "input").unwrap(), "Two"), (String::new(), Some("b".into())));
    }

    #[test]
    fn rename_node_updates_id_refs_anchors_and_preserves_comments() {
        let md = r#"~~~~toml pipeline
id = "rename_demo"
~~~~

### 3.1 Map Stage (`tr_old`)

> **上游**：`src_in`

~~~~toml node
id = "tr_old" # keep id comment
type = "transform.map"
input = "src_in"
~~~~

#### Mapping: `tr_old.valid`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `id` | `string` | `id` | ok |

### 3.2 Downstream SQL (`tr_sql`)

> **上游**：`tr_old.valid`

~~~~toml node
id = "tr_sql"
type = "transform.sql"
sql = "SELECT * FROM main"

[inputs]
main = "tr_old.valid"
~~~~

### 3.3 Direct Downstream (`snk_out`)

~~~~toml node
id = "snk_out"
type = "sink.file"
format = "parquet"
input = "tr_old"
uri = "data/out/x.parquet"
~~~~

### 3.4 Reject Route (`src_err`)

~~~~toml node
id = "src_err"
type = "source.file"
format = "csv"
uri = "data/in.csv"
on_parse_error = { route_to = "tr_old" }
~~~~

~~~~toml test
id = "tc_1"
target = "tr_old.valid"
~~~~

~~~~toml test
id = "c_1"
type = "contract"
assert = "tr_old.valid.COUNT() + xtr_old.COUNT() == snk_out.GROUP_BY(a).SUM(b)"
~~~~
"#;
        let doc = parse_pipe_md(md).unwrap();

        // Reject invalid and duplicate IDs.
        assert!(matches!(
            doc.rename_node("tr_old", "bad-id!"),
            Err(PipeMdError::InvalidNodeId { .. })
        ));
        assert!(matches!(
            doc.rename_node("tr_old", ""),
            Err(PipeMdError::InvalidNodeId { .. })
        ));
        assert!(matches!(
            doc.rename_node("tr_old", "tr_sql"),
            Err(PipeMdError::DuplicateNode { .. })
        ));
        assert!(matches!(
            doc.rename_node("nonexistent", "tr_new"),
            Err(PipeMdError::NodeNotFound { .. })
        ));

        // Same name is a no-op.
        assert_eq!(doc.rename_node("tr_old", "tr_old").unwrap(), md);

        // Perform valid rename.
        let renamed = doc.rename_node("tr_old", "tr_new").unwrap();
        assert!(renamed.contains("# keep id comment"));
        assert!(renamed.contains("### 3.1 Map Stage (`tr_new`)"));
        assert!(renamed.contains("#### Mapping: `tr_new.valid`"));
        assert!(renamed.contains("> **上游**：`tr_new.valid`"));
        assert!(renamed.contains("\"tr_new.valid.COUNT() + xtr_old.COUNT() == "));
        assert!(!renamed.replace("xtr_old", "").contains("tr_old"));

        let reparsed = parse_pipe_md(&renamed).unwrap();
        assert!(reparsed.find_node("tr_old").is_none());
        assert!(reparsed.find_node("tr_new").is_some());
        assert!(reparsed
            .find_table(TableAnchorKind::Mapping, "tr_new.valid")
            .is_some());
        assert_eq!(
            reparsed.find_node("tr_sql").unwrap().doc["inputs"]["main"].as_str(),
            Some("tr_new.valid")
        );
        assert_eq!(
            reparsed.find_node("snk_out").unwrap().doc["input"].as_str(),
            Some("tr_new")
        );
        assert_eq!(
            reparsed.find_node("src_err").unwrap().doc["on_parse_error"]["route_to"].as_str(),
            Some("tr_new")
        );
        let test_blk = reparsed
            .blocks
            .iter()
            .find(|b| b.kind == BlockKind::Test)
            .unwrap();
        assert_eq!(test_blk.doc["target"].as_str(), Some("tr_new.valid"));
    }

    #[test]
    fn join_and_lookup_more_blocks_connect_disconnect_and_rename() {
        let md = r#"~~~~toml pipeline
id = "multi"
~~~~

~~~~toml node
id = "txn"
type = "source.file"
uri = "txn.csv"
~~~~

~~~~toml node
id = "acct"
type = "source.file"
uri = "acct.csv"
~~~~

~~~~toml node
id = "cust"
type = "source.file"
uri = "cust.csv"
~~~~

~~~~toml node
id = "prod"
type = "source.file"
uri = "prod.csv"
~~~~

~~~~toml node
id = "j"
type = "transform.join"
left = "txn"
right = "acct"
keys = ["acct_no"]
~~~~

~~~~toml node
id = "k"
type = "transform.lookup"
main = "txn"
ref = "acct"
keys = ["acct_no"]
~~~~
"#;
        let doc = parse_pipe_md(md).unwrap();
        let j_doc = &doc.find_node("j").unwrap().doc;
        assert_eq!(named_inputs("transform.join", j_doc), vec!["left", "right"]);
        assert_eq!(named_input(j_doc, "left"), Some("txn"));
        assert_eq!(named_input(j_doc, "right"), Some("acct"));
        assert_eq!(named_input(j_doc, "right2"), None);

        // No alias and no empty input appends a [[more]] block.
        let p1 = doc.patch_node_input("j", "cust", None).unwrap();
        let d1 = parse_pipe_md(&p1).unwrap();
        let j1 = &d1.find_node("j").unwrap().doc;
        assert_eq!(named_inputs("transform.join", j1), vec!["left", "right", "right2"]);
        assert_eq!(named_input(j1, "right2"), Some("cust"));

        // Alias one past the last ("right3") appends another [[more]] block.
        let p2 = d1.patch_node_input("j", "prod", Some("right3")).unwrap();
        let d2 = parse_pipe_md(&p2).unwrap();
        let j2 = &d2.find_node("j").unwrap().doc;
        assert_eq!(named_inputs("transform.join", j2), vec!["left", "right", "right2", "right3"]);
        assert_eq!(named_input(j2, "right3"), Some("prod"));

        // Alias "right2" updates that block in place.
        let p3 = d2.patch_node_input("j", "acct", Some("right2")).unwrap();
        let d3 = parse_pipe_md(&p3).unwrap();
        let j3 = &d3.find_node("j").unwrap().doc;
        assert_eq!(named_input(j3, "right2"), Some("acct"));
        assert_eq!(named_input(j3, "right3"), Some("prod"));

        // Renaming a node updates references inside [[more]] too.
        let p_ren = d2.rename_node("cust", "customer").unwrap();
        let d_ren = parse_pipe_md(&p_ren).unwrap();
        let j_ren = &d_ren.find_node("j").unwrap().doc;
        assert_eq!(named_input(j_ren, "right2"), Some("customer"));
        assert_eq!(named_input(j_ren, "right3"), Some("prod"));

        // Removing "right2" drops that [[more]] block; "prod" shifts into right2.
        let p4 = d2.remove_node_input("j", "right2").unwrap();
        let d4 = parse_pipe_md(&p4).unwrap();
        let j4 = &d4.find_node("j").unwrap().doc;
        assert_eq!(named_inputs("transform.join", j4), vec!["left", "right", "right2"]);
        assert_eq!(named_input(j4, "right2"), Some("prod"));

        // Removing the last [[more]] block removes `more` cleanly; "left"/"right" clear in place.
        let p5 = d4.remove_node_input("j", "right2").unwrap();
        let d5 = parse_pipe_md(&p5).unwrap();
        let j5 = &d5.find_node("j").unwrap().doc;
        assert_eq!(named_inputs("transform.join", j5), vec!["left", "right"]);
        assert!(j5.get("more").is_none());
        let p6 = d5.remove_node_input("j", "right").unwrap();
        let d6 = parse_pipe_md(&p6).unwrap();
        assert_eq!(named_input(&d6.find_node("j").unwrap().doc, "right"), Some(""));

        // Lookup works the same with ref / ref2 / ref3.
        let l1 = doc.patch_node_input("k", "cust", Some("ref2")).unwrap();
        let ld1 = parse_pipe_md(&l1).unwrap();
        let k1 = &ld1.find_node("k").unwrap().doc;
        assert_eq!(named_inputs("transform.lookup", k1), vec!["main", "ref", "ref2"]);
        assert_eq!(named_input(k1, "ref2"), Some("cust"));
        let l_ren = ld1.rename_node("cust", "cust_new").unwrap();
        let ld_ren = parse_pipe_md(&l_ren).unwrap();
        assert_eq!(named_input(&ld_ren.find_node("k").unwrap().doc, "ref2"), Some("cust_new"));
        let l2 = ld_ren.remove_node_input("k", "ref2").unwrap();
        let ld2 = parse_pipe_md(&l2).unwrap();
        assert_eq!(named_inputs("transform.lookup", &ld2.find_node("k").unwrap().doc), vec!["main", "ref"]);
        let l3 = ld2.remove_node_input("k", "main").unwrap();
        let ld3 = parse_pipe_md(&l3).unwrap();
        assert_eq!(named_input(&ld3.find_node("k").unwrap().doc, "main"), Some(""));
    }

    #[test]
    fn outputs_are_changed_in_place() {
        let doc = |outputs: &str| format!("# T\n\n~~~~toml pipeline\nid = \"s\"  # name\n{outputs}\n[input.a]\nx = \"string!\"\n~~~~\n");
        let set = |raw: &str, list: &[(&str, &str)]| {
            let list: Vec<_> = list.iter().map(|(a, b)| (a.to_string(), b.to_string())).collect();
            parse_pipe_md(raw).unwrap().patch_outputs(&list).unwrap()
        };
        let one = doc("outputs = { ok = \"m.ok\" }\n");
        let two = set(&one, &[("ok", "m.ok"), ("bad", "m.bad")]);
        assert_eq!(two, doc("outputs = { ok = \"m.ok\", bad = \"m.bad\" }\n"));
        assert_eq!(set(&two, &[("ok", "m.ok")]), one);
        assert_eq!(set(&one, &[]), doc(""));
        // Before the first table, whose key it would be otherwise.
        assert_eq!(set(&doc(""), &[("ok", "m.ok")]), one);
        // Remarks on what stays are kept.
        let table = "# T\n\n~~~~toml pipeline\nid = \"s\"\n\n[outputs]\nok = \"m.ok\" # good ones\nbad = \"m.bad\"\n~~~~\n";
        assert_eq!(set(table, &[("ok", "m.fine")]), table.replace("m.ok", "m.fine").replace("bad = \"m.bad\"\n", ""));
    }

    #[test]
    fn mapping_tables_follow_the_outputs_and_remarks_stay() {
        let table = |port: &str, rows: &str| format!("#### Mapping: `m.{port}`\n\n| target | type | expr | note |\n| :--- | :--- | :--- | :--- |\n{rows}");
        let node = |outputs: &str| format!("# T\n\n~~~~toml node\nid = \"m\"\ntype = \"transform.map\"\ninput = \"s\"\n{outputs}~~~~\n\n");
        let sync = |raw: &str| parse_pipe_md(raw).unwrap().sync_mappings("m").unwrap();
        let (a, b) = ("\n[outputs.a]\nwhen = \"x > 0\"\n", "\n[outputs.b]\notherwise = true\n");
        let row = "| `x` | `int` | `x` | kept |\n";
        let after = "\nSome words.\n";

        // A new output starts with the rows of the first one.
        let one = node(a) + &table("a", row) + after;
        assert_eq!(sync(&one), one);
        let two = sync(&(node(&format!("{a}{b}")) + &table("a", row) + after));
        assert!(two.contains(&table("b", row.trim_end())) && two.contains(&table("a", row)) && two.ends_with(after), "{two}");
        // The table of an output that is gone goes too.
        let back = sync(&two.replace(b, ""));
        assert!(!back.contains("m.b") && back.contains(&table("a", row)) && back.contains("Some words."), "{back}");
        assert!(sync(&node(a)).contains(&table("a", "").trim_end().to_string()), "without a made-up column");

        // Settings of the pipeline: what stays keeps its remarks.
        let raw = "# T\n\n~~~~toml pipeline\nid = \"p\" # name\n\n[params]\nd = { type = \"date\" } # day\n~~~~\n";
        let set = vec![("owner".to_string(), Some(toml_edit::value("risk")))];
        let new = parse_pipe_md(raw).unwrap().patch_pipeline_settings(set).unwrap();
        assert!(new.contains("id = \"p\" # name\nowner = \"risk\"\n") && new.contains("# day"), "{new}");
        let gone = parse_pipe_md(&new).unwrap().patch_pipeline_settings(vec![("owner".to_string(), None)]).unwrap();
        assert_eq!(gone, raw);
    }
}
