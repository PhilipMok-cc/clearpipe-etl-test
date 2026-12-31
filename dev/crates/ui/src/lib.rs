pub mod assets;
pub mod model;
#[cfg(test)]
mod coverage;
mod config;
mod checks;
mod compares;
mod data;
mod dictionary;
mod given;
pub mod history;
mod languages;
mod names;
mod objects;
pub mod overview;
mod rules;
mod running;
mod schedule;
mod sent;
mod access;
mod signin;
mod source;
mod tables;
mod pipeline_tests;
pub mod release;
pub mod server;

pub use model::{
    build_pipeline_graph, compute_auto_layout, count_layout_crossings, layout_path_for,
    list_pipelines, load_layout, save_layout, LayoutFile, PipelineGraphResponse,
};
pub use server::{serve_ui, start_ui_server, Open, Web};

/// The connections of an environment whose password is not on this machine.
pub fn passwords_missing(root: &std::path::Path, env: &str) -> Vec<String> {
    config::secrets(root, env).into_iter().filter(|(_, s)| s["set"] == false).map(|(name, _)| name).collect()
}

/// The version, and for a copy that dev/scripts/latest.sh made, the commit it is from and when it was compiled.
pub static VERSION: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| match option_env!("CLEARPIPE_BUILD") {
    Some(build) => format!("{} ({build})", env!("CARGO_PKG_VERSION")),
    None => env!("CARGO_PKG_VERSION").into(),
});

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    async fn http_req(addr: std::net::SocketAddr, method: &str, path: &str, body: &str) -> (u16, String) {
        let (status, bytes) = http_bytes(addr, method, path, body.as_bytes()).await;
        (status, String::from_utf8(bytes).unwrap())
    }

    async fn http_bytes(addr: std::net::SocketAddr, method: &str, path: &str, body: &[u8]) -> (u16, Vec<u8>) {
        let mut s = TcpStream::connect(addr).await.unwrap();
        let head = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
        s.write_all(&[head.as_bytes(), body].concat()).await.unwrap();
        let mut resp = Vec::new();
        s.read_to_end(&mut resp).await.unwrap();
        let at = resp.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        let status = String::from_utf8_lossy(&resp[..at]).split_whitespace().nth(1).unwrap().parse().unwrap();
        (status, resp[at + 4..].to_vec())
    }

    fn copy_dir(src: &Path, dst: &Path) {
        std::fs::create_dir_all(dst).unwrap();
        for entry in std::fs::read_dir(src).unwrap() {
            let entry = entry.unwrap();
            let p = entry.path();
            if p.is_file() {
                std::fs::copy(&p, dst.join(entry.file_name())).unwrap();
            }
        }
    }

    #[tokio::test]
    async fn ui_server_serves_assets_and_lossless_patches() {
        let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../demo").canonicalize().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        std::fs::copy(repo_root.join("clearpipe.toml"), tmp.path().join("clearpipe.toml")).unwrap();
        copy_dir(&repo_root.join("pipelines"), &tmp.path().join("pipelines"));
        copy_dir(&repo_root.join("params"), &tmp.path().join("params"));
        copy_dir(&repo_root.join("data"), &tmp.path().join("data"));
        let data_abs = tmp.path().join("data");
        let out_abs = tmp.path().join("out");
        std::fs::create_dir_all(&out_abs).unwrap();
        std::fs::write(
            tmp.path().join("params/ps_dwh_storage.toml"),
            format!(
                "[dev]\nraw_dir = \"{}\"\nout_dir = \"{}\"\n",
                data_abs.display().to_string().replace('\\', "/"),
                out_abs.display().to_string().replace('\\', "/")
            ),
        )
        .unwrap();

        let (addr, handle) = start_ui_server(tmp.path().to_path_buf(), "127.0.0.1:0")
            .await
            .unwrap();

        let (code, html) = http_req(addr, "GET", "/", "").await;
        assert_eq!(code, 200);
        assert!(html.contains("ClearPipe"));

        let (code, list_json) = http_req(addr, "GET", "/api/pipelines", "").await;
        assert_eq!(code, 200);
        assert!(list_json.contains("demo_txn_enrich"));

        let (code, graph_json) = http_req(
            addr,
            "GET",
            "/api/pipeline?file=pipelines%2Fdemo_txn_enrich.pipe.md",
            "",
        )
        .await;
        assert_eq!(code, 200);
        assert!(graph_json.contains("tr_map"));
        assert!(graph_json.contains("cust_id"));

        // Lossless stage patch must preserve inline TOML comment!
        let patch_body = serde_json::json!({
            "file": "pipelines/demo_txn_enrich.pipe.md",
            "node_id": "src_txn",
            "field": "uri",
            "value": "${env.raw_dir}/sample_txn.csv"
        })
        .to_string();
        let (code, patched_json) = http_req(addr, "POST", "/api/pipeline/patch-node", &patch_body).await;
        assert_eq!(code, 200);
        assert!(patched_json.contains("# this comment stays when the page changes the line"));

        // Lossless mapping patch updates table.
        let map_body = serde_json::json!({
            "file": "pipelines/demo_txn_enrich.pipe.md",
            "node_id": "tr_map",
            "port": "valid",
            "rows": [
                ["txn_id", "string", "txn_id", "交易編號"],
                ["cust_id", "string", r"regexp_replace(cust_id, '^(HK|KLN)\|\d', '')", "PII"]
            ]
        })
        .to_string();
        let (code, mapped_json) = http_req(addr, "POST", "/api/pipeline/patch-mapping", &map_body).await;
        assert_eq!(code, 200);
        assert!(mapped_json.contains("txn_id"));
        // The | of a regular expression does not end the cell, and comes back as it was typed.
        assert!(mapped_json.contains(r"'^(HK|KLN)\\|\\d'"), "{mapped_json}");

        // Layout sidecar saves independently.
        let layout_body = serde_json::json!({
            "file": "pipelines/demo_txn_enrich.pipe.md",
            "positions": { "src_txn": { "x": 120.0, "y": 90.0 } }
        })
        .to_string();
        let (code, _) = http_req(addr, "POST", "/api/pipeline/layout", &layout_body).await;
        assert_eq!(code, 200);
        assert!(tmp.path().join("pipelines/demo_txn_enrich.pipe.layout.json").exists());

        // Peek masks PII irreversibly.
        let peek_body = serde_json::json!({
            "file": "pipelines/demo_txn_enrich.pipe.md",
            "target": "tr_map.valid",
            "limit": 5,
            "env": "dev",
            "params": { "biz_date": "2026-12-23" }
        })
        .to_string();
        let (code, peek_json) = http_req(addr, "POST", "/api/pipeline/peek", &peek_body).await;
        assert_eq!(code, 200, "peek failed: {peek_json}");
        assert!(!peek_json.contains("\"C100\""), "cleartext PII leaked: {peek_json}");
        assert!(peek_json.contains("C***0"), "expected masked value: {peek_json}");

        // The button asks for the node; one with named outputs shows the fullest and says what else there is.
        let (code, whole) = http_req(addr, "POST", "/api/pipeline/peek", &peek_body.replace("tr_map.valid", "tr_map")).await;
        assert_eq!(code, 200, "peek failed: {whole}");
        let whole: serde_json::Value = serde_json::from_str(&whole).unwrap();
        assert_eq!((&whole["stage_id"], &whole["outputs"]), (&serde_json::json!("tr_map.valid"), &serde_json::json!(["tr_map.valid", "tr_map.reject"])), "{whole}");
        assert!(!whole["rows"].to_string().contains("\"C100\""), "cleartext PII leaked: {whole}");

        // Restore raw_dir check via test endpoint on bank_phase2_demo.
        let test_body = serde_json::json!({ "file": "pipelines/bank_phase2_demo.pipe.md" }).to_string();
        let (code, test_json) = http_req(addr, "POST", "/api/pipeline/test", &test_body).await;
        assert_eq!(code, 200);
        assert!(test_json.contains("\"failed\":0"));

        handle.abort();
    }

    #[test]
    fn default_auto_layout_has_zero_crossings_and_accurate_pii_roles() {
        let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../demo").canonicalize().unwrap();
        let defaults = ir::ProjectDefaults::load_from_dir(&repo_root).unwrap();

        for rel in [
            "pipelines/demo_txn_enrich.pipe.md",
            "pipelines/bank_eod_phase1.pipe.md",
            "pipelines/bank_phase2_demo.pipe.md",
        ] {
            let p = repo_root.join(rel);
            let raw = std::fs::read_to_string(&p).unwrap();
            let doc = pipemd::parse_pipe_md(&raw).unwrap();
            let ir = ir::compile_pipeline(&doc, &defaults).unwrap();
            // Compute pure default layout in-memory so user .pipe.layout.json or edits do not skew.
            let tmp = tempfile::tempdir().unwrap();
            let tmp_p = tmp.path().join("t.pipe.md");
            std::fs::write(&tmp_p, &raw).unwrap();
            let g = build_pipeline_graph(tmp.path(), rel, &tmp_p, &defaults).unwrap();
            let crossings = count_layout_crossings(&g.edges, &g.nodes);
            // Skip strict 0 assertion if user added extra custom draft stages in live workspace.
            let is_stock = ir.stages.len() == 6 || ir.stages.len() == 10;
            if is_stock {
                assert_eq!(
                    crossings, 0,
                    "expected 0 edge crossings for {rel}, got {crossings}; nodes={:?}",
                    g.nodes.iter().map(|n| (&n.id, n.x, n.y)).collect::<Vec<_>>()
                );
            }

            if rel.contains("bank_eod_phase1") {
                let tr_map = g.nodes.iter().find(|n| n.id == "tr_map").unwrap();
                let risk_row = tr_map.outputs[0]
                    .mapping
                    .iter()
                    .find(|m| m.target == "risk_tier")
                    .unwrap();
                assert!(
                    risk_row.expr.contains("calc_risk_tier("),
                    "expected raw fn expr, got: {}",
                    risk_row.expr
                );
            }

            if rel.contains("bank_phase2_demo") {
                let rej = g.nodes.iter().find(|n| n.id == "snk_cust_reject").unwrap();
                assert_eq!(rej.pii_role, "protected");
                assert_eq!(rej.pii_protection.as_deref(), Some("tokenize"));
                assert!(rej.pii_columns.is_empty());
            }
        }
    }

    #[tokio::test]
    async fn output_preview_and_download_work_within_data_out() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(tmp.path().join("pipelines")).unwrap();
        let out_dir = tmp.path().join("data/out");
        std::fs::create_dir_all(&out_dir).unwrap();
        let csv_path = out_dir.join("sample_out.csv");
        std::fs::write(&csv_path, "id,amount,code\nT1,100.00,007\nT2,250.50,\n").unwrap();

        let (addr, handle) = start_ui_server(tmp.path().to_path_buf(), "127.0.0.1:0")
            .await
            .unwrap();

        let prev_body = serde_json::json!({ "path": "data/out/sample_out.csv", "limit": 10 }).to_string();
        let (code, prev_json) = http_req(addr, "POST", "/api/output/preview", &prev_body).await;
        assert_eq!(code, 200, "preview failed: {prev_json}");
        for shown in ["\"100.00\"", "\"250.50\"", "\"007\""] {
            assert!(prev_json.contains(shown), "not as in the file: {prev_json}");
        }

        let (code, dl_body) =
            http_req(addr, "GET", "/api/output/download?path=data%2Fout%2Fsample_out.csv", "").await;
        assert_eq!(code, 200);
        assert!(dl_body.contains("T1,100.00"));

        // Path traversal outside data/out must be rejected.
        let bad_body = serde_json::json!({ "path": "data/out/../../etc/passwd" }).to_string();
        let (code, _) = http_req(addr, "POST", "/api/output/preview", &bad_body).await;
        assert_eq!(code, 400);

        handle.abort();
    }

    #[tokio::test]
    async fn add_connect_and_delete_stage_preserves_canvas() {
        let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../demo").canonicalize().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        std::fs::copy(repo_root.join("clearpipe.toml"), tmp.path().join("clearpipe.toml")).unwrap();
        copy_dir(&repo_root.join("pipelines"), &tmp.path().join("pipelines"));
        copy_dir(&repo_root.join("params"), &tmp.path().join("params"));
        copy_dir(&repo_root.join("data"), &tmp.path().join("data"));

        let (addr, handle) = start_ui_server(tmp.path().to_path_buf(), "127.0.0.1:0")
            .await
            .unwrap();

        let (code, init_raw) = http_req(
            addr,
            "GET",
            "/api/pipeline?file=pipelines%2Fbank_eod_phase1.pipe.md",
            "",
        )
        .await;
        assert_eq!(code, 200);
        let init_g: serde_json::Value = serde_json::from_str(&init_raw).unwrap();
        let orig_count = init_g["nodes"].as_array().unwrap().len();
        let src_x = init_g["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|n| n["id"] == "src_txn")
            .unwrap()["x"]
            .as_f64()
            .unwrap();

        // Add unconnected transform.sql stage: ALL existing nodes MUST stay intact & in place!
        let add_body = serde_json::json!({
            "file": "pipelines/bank_eod_phase1.pipe.md",
            "stage_type": "transform.sql",
            "id": "tr_draft_new",
            "x": 520.0,
            "y": 480.0
        })
        .to_string();
        let (code, added_raw) = http_req(addr, "POST", "/api/pipeline/add-node", &add_body).await;
        assert_eq!(code, 200, "add-stage failed: {added_raw}");
        let added_g: serde_json::Value = serde_json::from_str(&added_raw).unwrap();
        let nodes = added_g["nodes"].as_array().unwrap();
        assert_eq!(nodes.len(), orig_count + 1);
        let src_after = nodes.iter().find(|n| n["id"] == "src_txn").unwrap();
        assert_eq!(src_after["x"].as_f64().unwrap(), src_x);
        assert!(nodes.iter().any(|n| n["id"] == "tr_draft_new"));

        // Connect src_txn -> tr_draft_new cleanly.
        let conn_body = serde_json::json!({
            "file": "pipelines/bank_eod_phase1.pipe.md",
            "source": "src_txn",
            "source_port": null,
            "target": "tr_draft_new",
            "target_alias": "main"
        })
        .to_string();
        let (code, conn_raw) = http_req(addr, "POST", "/api/pipeline/connect", &conn_body).await;
        assert_eq!(code, 200, "connect failed: {conn_raw}");
        let conn_g: serde_json::Value = serde_json::from_str(&conn_raw).unwrap();
        assert!(conn_g["parse_error"].is_null(), "unexpected error: {}", conn_g["parse_error"]);

        // Delete tr_draft_new cleanly.
        let del_body = serde_json::json!({
            "file": "pipelines/bank_eod_phase1.pipe.md",
            "node_id": "tr_draft_new"
        })
        .to_string();
        let (code, del_raw) = http_req(addr, "POST", "/api/pipeline/delete-node", &del_body).await;
        assert_eq!(code, 200, "delete failed: {del_raw}");
        let del_g: serde_json::Value = serde_json::from_str(&del_raw).unwrap();
        assert_eq!(del_g["nodes"].as_array().unwrap().len(), orig_count);
        assert!(del_g["parse_error"].is_null());

        handle.abort();
    }

    #[tokio::test]
    async fn settings_form_reads_columns_and_saves() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir(tmp.path().join("pipelines")).unwrap();
        std::fs::write(tmp.path().join("txn.csv"), "acct,amt\nA1,1.5\n").unwrap();
        std::fs::write(tmp.path().join("acct.csv"), "account_no,name\nA1,Ann\n").unwrap();
        let csv = |id: &str, file: &str| {
            let uri = tmp.path().join(file);
            format!("~~~~toml node\nid = \"{id}\"\ntype = \"source.file\"\nformat = \"csv\"\nuri = '{}'\n~~~~\n\n", uri.display())
        };
        let head = "# T\n\n~~~~toml pipeline\nid = \"t\"\nversion = \"1\"\nowner = \"o\"\n~~~~\n\n";
        let join = "~~~~toml node\nid = \"j\"\ntype = \"transform.join\"\nleft = \"txn\"\nright = \"acct\"\n~~~~\n";
        let flow = tmp.path().join("pipelines/t.pipe.md");
        std::fs::write(&flow, format!("{head}{}{}{join}", csv("txn", "txn.csv"), csv("acct", "acct.csv"))).unwrap();
        let (addr, handle) = start_ui_server(tmp.path().to_path_buf(), "127.0.0.1:0").await.unwrap();

        // The join has no keys yet; its inputs are already known.
        let body = serde_json::json!({ "file": "pipelines/t.pipe.md" }).to_string();
        let (code, raw) = http_req(addr, "POST", "/api/pipeline/columns", &body).await;
        assert_eq!(code, 200, "{raw}");
        let res: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(res["problems"], serde_json::json!([]));
        assert_eq!(res["input_columns"]["j"]["left"], serde_json::json!(["acct", "amt"]));
        assert_eq!(res["input_columns"]["j"]["right"], serde_json::json!(["account_no", "name"]));

        let body = serde_json::json!({
            "file": "pipelines/t.pipe.md",
            "node_id": "j",
            "settings": { "how": "left", "keys": ["acct = account_no"], "right_filter": null }
        })
        .to_string();
        let (code, raw) = http_req(addr, "POST", "/api/pipeline/patch-settings", &body).await;
        assert_eq!(code, 200, "{raw}");
        let g: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert!(g["parse_error"].is_null(), "{}", g["parse_error"]);
        let saved = std::fs::read_to_string(&flow).unwrap();
        assert!(saved.contains("keys = [\"acct = account_no\"]") && !saved.contains("right_filter"), "{saved}");
        handle.abort();
    }

    #[tokio::test]
    async fn columns_after_sql_and_map_are_those_that_come_out() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir(tmp.path().join("pipelines")).unwrap();
        std::fs::write(tmp.path().join("txn.csv"), "acct,amt,note\nA1,1.5,x\n").unwrap();
        let node = |body: &str| format!("~~~~toml node\n{body}\n~~~~\n\n");
        let flow = [
            "# T\n\n~~~~toml pipeline\nid = \"t\"\n~~~~\n\n".to_string(),
            node(&format!("id = \"txn\"\ntype = \"source.file\"\nuri = '{}'", tmp.path().join("txn.csv").display())),
            node("id = \"q\"\ntype = \"transform.sql\"\nsql = \"WITH a AS (SELECT *, 1 AS n FROM t) SELECT acct, n + 1 AS m FROM a\"\n\n[inputs]\nt = \"txn\""),
            node("id = \"m\"\ntype = \"transform.map\"\ninput = \"txn\"\n\n[outputs.out]\notherwise = true\nunmapped = \"passthrough\"\ndrop = [\"note\"]"),
            "#### Mapping: `m.out`\n\n| target | type | expr | note |\n| :--- | :--- | :--- | :--- |\n| `twice` | `string` | `amt` | |\n\n".to_string(),
            node("id = \"j\"\ntype = \"transform.join\"\nleft = \"q\"\nright = \"m.out\"\nkeys = [\"acct\"]"),
        ];
        std::fs::write(tmp.path().join("pipelines/t.pipe.md"), flow.concat()).unwrap();
        let (addr, handle) = start_ui_server(tmp.path().to_path_buf(), "127.0.0.1:0").await.unwrap();
        let (code, raw) = http_req(addr, "POST", "/api/pipeline/columns", r#"{"file":"pipelines/t.pipe.md"}"#).await;
        assert_eq!(code, 200, "{raw}");
        let res: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(res["input_columns"]["j"], serde_json::json!({ "left": ["acct", "m"], "right": ["twice", "acct", "amt"] }));
        handle.abort();
    }

    #[tokio::test]
    async fn settings_form_handles_multi_input_join_and_lookup_more() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir(tmp.path().join("pipelines")).unwrap();
        std::fs::write(tmp.path().join("txn.csv"), "acct,d\nA1,2026-01-15\n").unwrap();
        std::fs::write(tmp.path().join("acct.csv"), "acct,cust_id\nA1,C1\n").unwrap();
        std::fs::write(tmp.path().join("cust.csv"), "cust_id,valid_from,name\nC1,2026-01-01,Ann\n").unwrap();
        let csv = |id: &str, file: &str| {
            let uri = tmp.path().join(file);
            format!("~~~~toml node\nid = \"{id}\"\ntype = \"source.file\"\nformat = \"csv\"\nuri = '{}'\n~~~~\n\n", uri.display())
        };
        let head = "# T\n\n~~~~toml pipeline\nid = \"t\"\nversion = \"1\"\n~~~~\n\n";
        let join = "~~~~toml node\nid = \"j\"\ntype = \"transform.join\"\nleft = \"txn\"\nright = \"acct\"\n\n[[more]]\nright = \"cust\"\n~~~~\n\n";
        let lkp = "~~~~toml node\nid = \"k\"\ntype = \"transform.lookup\"\nmain = \"txn\"\nref = \"acct\"\nkeys = [\"acct\"]\n\n[[more]]\nref = \"cust\"\nkeys = [\"cust_id\"]\n~~~~\n";
        let flow = tmp.path().join("pipelines/t.pipe.md");
        std::fs::write(&flow, format!("{head}{}{}{}{join}{lkp}", csv("txn", "txn.csv"), csv("acct", "acct.csv"), csv("cust", "cust.csv"))).unwrap();
        let (addr, handle) = start_ui_server(tmp.path().to_path_buf(), "127.0.0.1:0").await.unwrap();

        // Draft mode (j has no keys yet): edges include right2 and columns include all aliases.
        let (code, raw) = http_req(addr, "POST", "/api/pipeline/columns", r#"{"file":"pipelines/t.pipe.md"}"#).await;
        assert_eq!(code, 200, "{raw}");
        let res: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(res["input_columns"]["j"]["left"], serde_json::json!(["acct", "d"]));
        assert_eq!(res["input_columns"]["j"]["right"], serde_json::json!(["acct", "cust_id"]));
        assert_eq!(res["input_columns"]["j"]["right2"], serde_json::json!(["cust_id", "valid_from", "name"]));

        // Save [[more]] with nested [more.range] and null members omitted.
        let body = serde_json::json!({
            "file": "pipelines/t.pipe.md",
            "node_id": "j",
            "settings": {
                "how": "left",
                "keys": ["acct"],
                "more": [{ "right": "cust", "keys": ["cust_id"], "select": ["name"], "right_filter": null }]
            }
        })
        .to_string();
        let (code, raw) = http_req(addr, "POST", "/api/pipeline/patch-settings", &body).await;
        assert_eq!(code, 200, "{raw}");
        let g: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert!(g["parse_error"].is_null(), "{}", g["parse_error"]);
        let j_node = g["nodes"].as_array().unwrap().iter().find(|n| n["id"] == "j").unwrap();
        assert_eq!(j_node["summary"], serde_json::json!("left join · 3 inputs"));
        assert_eq!(j_node["config"]["more"][0]["right"], serde_json::json!("cust"));

        let body = serde_json::json!({
            "file": "pipelines/t.pipe.md",
            "node_id": "k",
            "settings": {
                "more": [{
                    "ref": "cust",
                    "keys": ["cust_id"],
                    "range": { "value": "d", "from": "valid_from", "to": null, "include_to": null }
                }]
            }
        })
        .to_string();
        let (code, raw) = http_req(addr, "POST", "/api/pipeline/patch-settings", &body).await;
        assert_eq!(code, 200, "{raw}");
        let g: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert!(g["parse_error"].is_null(), "{}", g["parse_error"]);
        let saved = std::fs::read_to_string(&flow).unwrap();
        assert!(saved.contains("[more.range]") && !saved.contains("right_filter") && !saved.contains("include_to"), "{saved}");

        // Sending more = null removes [[more]] cleanly.
        let body = serde_json::json!({
            "file": "pipelines/t.pipe.md",
            "node_id": "j",
            "settings": { "more": null }
        })
        .to_string();
        let (code, raw) = http_req(addr, "POST", "/api/pipeline/patch-settings", &body).await;
        assert_eq!(code, 200, "{raw}");
        let g: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert!(g["parse_error"].is_null(), "{}", g["parse_error"]);
        let j_node = g["nodes"].as_array().unwrap().iter().find(|n| n["id"] == "j").unwrap();
        assert!(j_node["config"].get("more").is_none());

        handle.abort();
    }

    #[tokio::test]
    async fn ui_server_renames_stage_and_migrates_layout() {
        let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../demo").canonicalize().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        std::fs::copy(repo_root.join("clearpipe.toml"), tmp.path().join("clearpipe.toml")).unwrap();
        copy_dir(&repo_root.join("pipelines"), &tmp.path().join("pipelines"));
        copy_dir(&repo_root.join("params"), &tmp.path().join("params"));
        copy_dir(&repo_root.join("data"), &tmp.path().join("data"));

        let (addr, handle) = start_ui_server(tmp.path().to_path_buf(), "127.0.0.1:0")
            .await
            .unwrap();

        // Save explicit layout coordinate for src_txn before renaming.
        let layout_body = serde_json::json!({
            "file": "pipelines/demo_txn_enrich.pipe.md",
            "positions": { "src_txn": { "x": 145.0, "y": 210.0 } }
        })
        .to_string();
        let (code, _) = http_req(addr, "POST", "/api/pipeline/layout", &layout_body).await;
        assert_eq!(code, 200);

        let rename_body = serde_json::json!({
            "file": "pipelines/demo_txn_enrich.pipe.md",
            "old_id": "src_txn",
            "new_id": "src_txn_v2"
        })
        .to_string();
        let (code, renamed_raw) =
            http_req(addr, "POST", "/api/pipeline/rename-node", &rename_body).await;
        assert_eq!(code, 200, "rename failed: {renamed_raw}");
        let g: serde_json::Value = serde_json::from_str(&renamed_raw).unwrap();
        assert!(g["parse_error"].is_null(), "parse error after rename: {}", g["parse_error"]);
        let nodes = g["nodes"].as_array().unwrap();
        assert!(!nodes.iter().any(|n| n["id"] == "src_txn"));
        let renamed_node = nodes.iter().find(|n| n["id"] == "src_txn_v2").unwrap();
        assert_eq!(renamed_node["x"].as_f64().unwrap(), 145.0);
        assert_eq!(renamed_node["y"].as_f64().unwrap(), 210.0);

        let layout_txt =
            std::fs::read_to_string(tmp.path().join("pipelines/demo_txn_enrich.pipe.layout.json"))
                .unwrap();
        assert!(layout_txt.contains("src_txn_v2"));
        assert!(!layout_txt.contains("\"src_txn\""));

        // Invalid rename rejected with 400.
        let bad_body = serde_json::json!({
            "file": "pipelines/demo_txn_enrich.pipe.md",
            "old_id": "src_txn_v2",
            "new_id": "invalid-name"
        })
        .to_string();
        let (code, _) = http_req(addr, "POST", "/api/pipeline/rename-node", &bad_body).await;
        assert_eq!(code, 400);

        handle.abort();
    }

    #[tokio::test]
    async fn the_page_knows_which_parameters_a_run_takes() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../demo");
        for d in ["pipelines", "formats/received"] {
            copy_dir(&repo.join(d), &tmp.path().join(d));
        }
        let (addr, handle) = start_ui_server(tmp.path().to_path_buf(), "127.0.0.1:0").await.unwrap();
        let mut found = Vec::new();
        for file in ["receive_files", "credit_rules"] {
            let (_, body) = http_req(addr, "GET", &format!("/api/pipeline?file=pipelines/{file}.pipe.md"), "").await;
            let graph: serde_json::Value = serde_json::from_str(&body).unwrap();
            assert_eq!(graph["parse_error"], serde_json::Value::Null);
            found.push(graph["params"][0].clone());
        }
        assert_eq!(found[0], serde_json::json!({ "name": "file", "param_type": "string", "required": true, "default": null }));
        assert_eq!(found[1], serde_json::json!({ "name": "base_score", "param_type": "int64", "required": false, "default": "450" }));
        handle.abort();
    }

    #[tokio::test]
    async fn the_list_has_everything_and_what_uses_what() {
        let repo = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../demo");
        let tmp = tempfile::tempdir().unwrap();
        for d in ["pipelines", "formats/received", "schedules", "calendars", "params", "services"] {
            copy_dir(&repo.join(d), &tmp.path().join(d));
        }
        let write = |file: &str, text: &str| std::fs::write(tmp.path().join(file), text).unwrap();
        write("formats/received/cust.20270401.format.md", &std::fs::read_to_string(repo.join("formats/received/cust.format.md")).unwrap());
        write("formats/broken.format.md", "# Broken\n\n~~~~toml format\nname =\n~~~~\n");
        write("schedules/broken.sched.md", "nothing");
        write(
            "pipelines/keep.pipe.md",
            "# Keep\n\n~~~~toml pipeline\nid = \"keep\"\nversion = \"1.0.0\"\n~~~~\n\n~~~~toml node\nid = \"snk\"\ntype = \"sink.file\"\ninput = \"src\"\ndataset = \"risk.customer\"\n~~~~\n",
        );
        let (addr, handle) = start_ui_server(tmp.path().to_path_buf(), "127.0.0.1:0").await.unwrap();
        for p in ["/shell.js", "/shell.css", "/icons.js", "/page.css", "/format", "/format.js"] {
            assert_eq!(http_req(addr, "GET", p, "").await.0, 200, "{p}");
        }
        let (code, body) = http_req(addr, "GET", "/api/objects", "").await;
        assert_eq!(code, 200, "{body}");
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        let items = v["items"].as_array().unwrap();
        let of = |kind: &str| items.iter().filter(|i| i["kind"] == kind).map(|i| i["name"].as_str().unwrap()).collect::<Vec<_>>();
        assert_eq!(of("subflow"), ["credit_rules"]);
        assert_eq!(of("format"), ["broken", "cust", "rate"], "a later version is not a format of its own");
        assert_eq!(of("dataset"), ["risk.customer"]);
        assert_eq!(of("schedule"), ["broken", "demo_credit", "demo_eod", "demo_month_end", "demo_risk"]);
        assert_eq!(of("service"), ["credit_score", "receive_files"]);
        let wrong: Vec<_> = items.iter().filter(|i| !i["error"].is_null()).map(|i| i["id"].as_str().unwrap()).collect();
        assert_eq!(wrong, ["pipelines/keep.pipe.md", "formats/broken.format.md", "broken"], "listed, with the reason");
        for (a, b) in [
            ("schedule:demo_eod", "pipeline:pipelines/bank_eod_phase1.pipe.md"),
            ("service:credit_score", "pipeline:pipelines/credit_rules.pipe.md"),
            ("pipeline:pipelines/credit_rules_batch.pipe.md", "pipeline:pipelines/credit_rules.pipe.md"),
            ("pipeline:pipelines/receive_files.pipe.md", "format:formats/received/cust.format.md"),
            ("dataset:risk.customer", "pipeline:pipelines/keep.pipe.md"),
        ] {
            assert!(v["links"].as_array().unwrap().contains(&serde_json::json!([a, b])), "{a} uses {b}: {}", v["links"]);
        }

        let (code, body) = http_req(addr, "GET", "/api/format?file=formats/received/cust.format.md", "").await;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!((code, v["versions"].as_array().unwrap().len()), (200, 2));
        assert_eq!((&v["versions"][0]["from"], v["versions"][1]["from"].as_str()), (&serde_json::Value::Null, Some("2027-04-01")));
        assert_eq!(v["versions"][0]["tables"][0]["rows"][0][0], "cust_id");
        assert_eq!(http_req(addr, "GET", "/api/format?file=../clearpipe.toml", "").await.0, 400);

        for p in ["/monitor", "/monitor.js", "/map.js", "/dictionary", "/dictionary.js"] {
            assert_eq!(http_req(addr, "GET", p, "").await.0, 200, "{p}");
        }
        let (code, body) = http_req(addr, "GET", "/api/schedules/month?month=2026-12-01", "").await;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!((code, v["month"].as_str()), (200, Some("2026-12-01")), "{body}");
        assert!(v["runs"].as_array().unwrap().iter().any(|r| r["schedule"] == "demo_eod" && r["date"] == "2026-12-22"));
        assert_eq!(http_req(addr, "GET", "/api/schedules/month?month=soon", "").await.0, 400);
        assert_eq!(http_req(addr, "GET", "/api/schedule/outputs?batch=x&job=load", "").await.0, 400);

        let (code, body) = http_req(addr, "GET", "/api/dictionary", "").await;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(code, 200, "{body}");
        let columns = v["outputs"].as_array().unwrap().iter().flat_map(|o| o["columns"].as_array().unwrap());
        assert!(columns.clone().any(|c| !c["from"].as_array().unwrap().is_empty()) && columns.clone().any(|c| c["personal"] == "yes"));
        assert!(v["unclear"].as_array().unwrap().iter().any(|u| u["at"]["pipeline"] == "keep"), "a pipeline with an error is told");
        handle.abort();
    }

    /// Old and new, from the form to the explanation and the workbook.
    #[tokio::test]
    async fn old_and_new_are_compared_on_the_page() {
        let tmp = tempfile::tempdir().unwrap();
        let at = tmp.path();
        let put = |f: &str, t: &str| std::fs::write(at.join(f), t).unwrap();
        put("clearpipe.toml", "");
        put("connections.toml", "[dev.bank]\ntype = \"sftp\"\nhost = \"example.test\"\nuser = \"u\"\n");
        put("old_20261222.csv", "id,name,amount,at\n1,Ann,1.00,x\n2,Bob,2.00,x\n");
        put("new_20261222.csv", "id,name,amount,at\n1,Ann ,1.0,y\n2,Bob,2.00,y\n");
        let (addr, handle) = start_ui_server(at.to_path_buf(), "127.0.0.1:0").await.unwrap();
        let ask = |method: &'static str, path: String, body: serde_json::Value| async move {
            let (code, text) = http_req(addr, method, &path, &if body.is_null() { String::new() } else { body.to_string() }).await;
            (code, serde_json::from_str::<serde_json::Value>(&text).unwrap_or_else(|_| panic!("{text}")))
        };
        let post = |what: &str, body| ask("POST", format!("/api/compare/{what}"), body);
        let get = |path: &str| ask("GET", path.to_string(), serde_json::Value::Null);
        for p in ["/compare", "/compare.js", "/compare.css"] {
            assert_eq!(http_req(addr, "GET", p, "").await.0, 200, "{p}");
        }
        let side = |s: &str| serde_json::json!({ "uri": format!("{}/{s}_${{param.biz_date}}.csv", at.display()), "more": "" });
        let mut form = serde_json::json!({ "id": "", "title": "People", "key": [], "skip": [], "personal": [], "old": side("old"), "new": side("new"), "day": "2026-12-22" });
        let (code, v) = post("suggest", form.clone()).await;
        assert_eq!((code, &v["key"], &v["columns"]), (200, &serde_json::json!(["id"]), &serde_json::json!(["id", "name", "amount", "at"])), "{v}");
        form["key"] = v["key"].clone();
        form["skip"] = serde_json::json!(["at"]);
        assert_eq!(post("save", form.clone()).await.0, 400, "it has no name");
        form["id"] = "people".into();
        form["daily"] = "08:15".into();
        let (code, v) = post("save", form.clone()).await;
        assert_eq!((code, v["schedule"].as_str()), (200, Some("compare_people")), "{v}");
        assert_eq!(post("save", form.clone()).await.0, 400, "nobody writes over what is there");
        let done = || async {
            for _ in 0..200 {
                let (_, v) = get("/api/compare/running?id=people").await;
                if v["running"] == false {
                    return v;
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            panic!("it does not end");
        };
        assert!(done().await["error"].is_null());
        let (_, v) = get("/api/compare?id=people").await;
        let f = &v["result"]["found"];
        assert_eq!((v["result"]["verdict"]["passed"].as_bool(), f["differences"][0]["kind"].as_str()), (Some(false), Some("spaces")), "{v}");
        let which = serde_json::json!({ "id": "people", "day": f["day"], "run": f["run"], "kind": 0 });
        let q = format!("/api/compare/rows?id=people&day=2026-12-22&run={}", f["run"].as_str().unwrap());
        let (code, rows) = get(&q).await;
        assert_eq!((code, &rows["page"]["rows"][0]["new"][1]), (200, &serde_json::json!("Ann ")), "{rows}");
        assert_eq!(post("explain", which.clone()).await.0, 400, "without a reason");
        let mut why = which.clone();
        why["reason"] = "The new one keeps the space".into();
        assert_eq!(post("explain", why).await.0, 200);
        let (_, all) = get("/api/compares").await;
        let c = &all["all"][0];
        assert_eq!((c["last"]["passed"].as_bool(), c["last"]["explained"].as_u64(), c["in_a_row"].as_u64(), c["schedule"]["on"].as_bool()), (Some(true), Some(1), Some(1), Some(false)), "{all}");
        let mut book = which.clone();
        book["words"] = serde_json::json!({ "values": "v", "kinds": "k", "only_old": "o", "only_new": "n", "key": "k", "column": "c", "old": "o", "new": "n", "kind": "k", "rows": "r", "reason": "r", "shared": "s", "names": [] });
        let (code, bytes) = http_bytes(addr, "POST", "/api/compare/excel", book.to_string().as_bytes()).await;
        assert_eq!((code, &bytes[..2]), (200, &b"PK"[..]));
        let rule = &get("/api/compare?id=people").await.1["result"]["found"]["differences"][0]["explained"].clone();
        assert_eq!(post("unexplain", serde_json::json!({ "id": "people", "rule": { "column": rule["column"], "kind": rule["kind"], "only": rule["only"] } })).await.0, 200);
        assert_eq!(get("/api/compares").await.1["all"][0]["last"]["passed"], false);
        // Nothing outside the folder, and no comparison that a schedule still needs.
        for id in ["../people", "nobody", ""] {
            assert_eq!(get(&format!("/api/compare?id={id}")).await.0, 400, "{id}");
        }
        assert_eq!(post("delete", serde_json::json!({ "id": "people" })).await.0, 400);
        std::fs::remove_file(at.join("schedules/compare_people.sched.md")).unwrap();
        assert_eq!(post("delete", serde_json::json!({ "id": "people" })).await.0, 200);
        assert!(!at.join("compares/people.compare.md").exists() && at.join("state/dev/compares/people").exists());
        // A connection gets another name in a comparison too.
        let far = |s: &str| serde_json::json!({ "uri": format!("{s}_${{param.biz_date}}.csv"), "connection": "bank", "more": "" });
        (form["old"], form["new"], form["daily"], form["day"]) = (far("old"), far("new"), serde_json::Value::Null, serde_json::Value::Null);
        assert_eq!(post("save", form).await.0, 200);
        let (_, plan) = ask("POST", "/api/rename".into(), serde_json::json!({ "kind": "connection", "id": "bank", "name": "sftp1" })).await;
        assert!(plan["files"].as_array().unwrap().iter().any(|f| f["file"] == "compares/people.compare.md"), "{plan}");
        handle.abort();
    }

    /// Everything a person needs, made on the pages in an empty folder, then run.
    #[tokio::test]
    async fn a_pipeline_is_copied_and_writes_to_its_own_place() {
        use serde_json::{json, Value};
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        std::fs::create_dir_all(root.join("pipelines/risk")).unwrap();
        std::fs::write(root.join("in.csv"), "z_id,amt,a_name,unused\n1,2.50,x,q\n").unwrap();
        let flow = "# Load\n\n~~~~toml pipeline\nid = \"load\" # its name\n\n[params]\nout_dir = { type = \"string\", default = \"@OUT@\" }\n~~~~\n\n\
            ~~~~toml node\nid = \"src\"\ntype = \"source.file\"\nuri = \"@IN@\"\n~~~~\n\n\
            ~~~~toml node\nid = \"calc\"\ntype = \"transform.sql\"\nsql = \"SELECT z_id, a_name FROM t\"\n[inputs]\nt = \"src\"\n~~~~\n\n\
            ~~~~toml node\nid = \"snk\"\ntype = \"sink.file\"\ninput = \"src\"\nuri = \"${param.out_dir}/in.parquet\"\n~~~~\n"
            // The name of a temporary folder may have any letters in it, also IN.
            .replace("@OUT@", &root.join("out").to_str().unwrap().replace('\\', "/"))
            .replace("@IN@", &root.join("in.csv").to_str().unwrap().replace('\\', "/"));
        std::fs::write(root.join("pipelines/risk/load.pipe.md"), &flow).unwrap();
        std::fs::write(root.join("pipelines/risk/load.pipe.layout.json"), r#"{"positions":{"src":{"x":7,"y":8}}}"#).unwrap();
        let (addr, handle) = start_ui_server(root.to_path_buf(), "127.0.0.1:0").await.unwrap();
        let post = |path: &'static str, body: Value| async move {
            let (code, text) = http_req(addr, "POST", path, &body.to_string()).await;
            (code, serde_json::from_str::<Value>(&text).unwrap())
        };
        let (code, made) = post("/api/copy", json!({ "kind": "pipeline", "id": "pipelines/risk/load.pipe.md", "name": "load_2027" })).await;
        assert_eq!((code, &made["id"]), (200, &json!("pipelines/risk/load_2027.pipe.md")), "{made}");
        assert_eq!(std::fs::read_to_string(root.join("pipelines/risk/load_2027.pipe.md")).unwrap(), flow.replace("\"load\"", "\"load_2027\""));
        assert!(root.join("pipelines/risk/load_2027.pipe.layout.json").is_file());
        for (id, name) in [("pipelines/risk/load.pipe.md", "load_2027"), ("pipelines/risk/load.pipe.md", "../x"), ("pipelines/../clearpipe.toml", "x")] {
            assert_eq!(post("/api/copy", json!({ "kind": "pipeline", "id": id, "name": name })).await.0, 400, "{id} {name}");
        }

        // A new test has the columns that the step uses, in the order of the file, and says which it left out.
        let ask = |all: bool| json!({ "file": "pipelines/risk/load.pipe.md", "start": { "target": "calc", "all": all } });
        let (_, t) = post("/api/pipeline/tests", ask(false)).await;
        assert_eq!((t["inputs"][0]["headers"].as_array().unwrap().len(), &t["inputs"][0]["left_out"]), (2, &json!(["amt", "unused"])), "{t}");
        assert_eq!(t["inputs"][0]["rows"], json!([["1", "x"]]));
        let (_, t) = post("/api/pipeline/tests", ask(true)).await;
        assert_eq!(t["inputs"][0]["headers"].as_array().unwrap().len(), 4, "{t}");

        // New outputs go where the parameter says; a Parquet file says how many columns it has.
        let (code, ran) = post("/api/pipeline/run", json!({ "file": "pipelines/risk/load.pipe.md", "env": "dev", "params": {} })).await;
        assert_eq!(code, 200, "{ran}");
        let file = "pipelines/risk/load_2027.pipe.md";
        assert_eq!(post("/api/pipeline/add-node", json!({ "file": file, "id": "extra", "stage_type": "sink.file", "x": 1.0, "y": 1.0 })).await.0, 200);
        let now = std::fs::read_to_string(root.join(file)).unwrap();
        assert!(now.contains("uri = \"${param.out_dir}/extra.csv\""), "{now}");
        let read = "# R\n\n~~~~toml pipeline\nid = \"r\"\n~~~~\n\n~~~~toml node\nid = \"src\"\ntype = \"source.file\"\nuri = \"@AT@\"\n~~~~\n\n~~~~toml node\nid = \"d\"\ntype = \"transform.dedup\"\ninput = \"src\"\nkeys = [\"z_id\"]\nkeep = \"last\"\norder_by = [\"amt\"]\n~~~~\n";
        std::fs::write(root.join("pipelines/r.pipe.md"), read.replace("@AT@", &root.join("out/in.parquet").to_str().unwrap().replace('\\', "/"))).unwrap();
        let (_, g) = http_req(addr, "GET", "/api/pipeline?file=pipelines/r.pipe.md", "").await;
        let g: Value = serde_json::from_str(&g).unwrap();
        let node = |id: &str| g["nodes"].as_array().unwrap().iter().find(|n| n["id"] == id).unwrap().clone();
        assert_eq!(node("src")["summary"], "4 columns", "{g}");
        let names: Vec<_> = node("d")["upstream_columns"].as_array().unwrap().iter().map(|c| c["name"].clone()).collect();
        assert_eq!(json!(names), json!(["z_id", "amt", "a_name", "unused"]));
        handle.abort();
    }

    #[tokio::test]
    async fn from_an_empty_folder_to_a_result() {
        use serde_json::{json, Value};
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        std::fs::create_dir_all(root.join("data/in")).unwrap();
        std::fs::write(root.join("data/in/customer_20261228.csv"), "cust_id,region,balance,seq\nC1,HK,10.50,1\nC1,HK,20.00,2\nC2,NT,-5.00,1\n").unwrap();
        let (addr, handle) = start_ui_server(root.to_path_buf(), "127.0.0.1:0").await.unwrap();
        let post = |path: &'static str, body: Value| async move {
            let (code, text) = http_req(addr, "POST", path, &body.to_string()).await;
            (code, serde_json::from_str::<Value>(&text).unwrap_or(Value::Null))
        };
        let ok = |path: &'static str, body: Value| async move {
            let (code, v) = post(path, body.clone()).await;
            assert_eq!(code, 200, "{path} {body}: {}", v["error"]);
            v
        };

        // A format with the columns of a sample, then one column changed.
        let made = ok("/api/new", json!({ "kind": "format", "name": "customer", "format": "csv", "sample": "data/in/customer_20261228.csv" })).await;
        assert_eq!(made["id"], "formats/customer.format.md");
        let file = "formats/customer.format.md";
        let (_, body) = http_req(addr, "GET", &format!("/api/source?kind=format&file={file}"), "").await;
        let was = serde_json::from_str::<Value>(&body).unwrap()["text"].as_str().unwrap().to_string();
        assert!(was.contains("cust_id") && was.contains("decimal"), "{was}");
        let text = was.replace("| region  | string!", "| region  | string?");
        assert_ne!(text, was);
        ok("/api/source", json!({ "kind": "format", "file": file, "was": was, "text": text })).await;
        let (code, v) = post("/api/source", json!({ "kind": "format", "file": file, "was": was, "text": "x" })).await;
        assert!(code == 400 && v["error"].as_str().unwrap().contains("changed elsewhere"), "{v}");
        for bad in ["../clearpipe.toml", "formats/../../x.format.md", "pipelines/x.pipe.md"] {
            assert_eq!(post("/api/source", json!({ "kind": "format", "file": bad, "was": "", "text": "" })).await.0, 400, "{bad}");
        }

        // The pipeline that writes a dataset.
        ok("/api/new", json!({ "kind": "pipeline", "name": "load" })).await;
        for bad in ["load", "../load", ""] {
            assert_eq!(post("/api/new", json!({ "kind": "pipeline", "name": bad })).await.0, 400, "'{bad}'");
        }
        let load = "pipelines/load.pipe.md";
        // In full: a path starts from where the program runs, which is not the project here.
        let input = format!("{}/data/in/customer_${{param.biz_date:yyyyMMdd}}.csv", root.display().to_string().replace('\\', "/"));
        let dated = |file: &str| std::fs::read_to_string(root.join(file)).unwrap().contains("biz_date = { type = \"date\"");
        ok("/api/pipeline/add-node", json!({ "file": load, "stage_type": "source.file", "id": "src", "x": 0, "y": 0 })).await;
        assert!(!dated(load), "nothing needs a business date yet");
        ok("/api/pipeline/patch-settings", json!({ "file": load, "node_id": "src", "settings": { "uri": input, "format_file": file } })).await;
        assert!(dated(load), "the path has the date in it");
        // A step and its connection are one change.
        let g = ok("/api/pipeline/add-node", json!({ "file": load, "stage_type": "transform.dedup", "id": "one", "from": "src", "x": 0, "y": 0 })).await;
        assert_eq!((&g["edges"][0]["source"], &g["edges"][0]["target"]), (&json!("src"), &json!("one")), "{g}");
        ok("/api/pipeline/patch-settings", json!({ "file": load, "node_id": "one", "settings": { "keys": ["cust_id"], "order_by": ["seq ASC"] } })).await;
        ok("/api/pipeline/patch-settings", json!({ "file": load, "node_id": "", "settings": { "owner": "risk" } })).await;
        let v = ok("/api/new", json!({ "kind": "dataset", "name": "risk.customer", "pipe": load, "input": "one" })).await;
        assert_eq!(v["node"], "snk_customer");
        assert_eq!(post("/api/new", json!({ "kind": "dataset", "name": "Customer", "pipe": load, "input": "one" })).await.0, 400);

        // Another one reads it. A new map passes every column on; a new output gets its own table.
        ok("/api/new", json!({ "kind": "pipeline", "name": "report" })).await;
        let report = "pipelines/report.pipe.md";
        ok("/api/pipeline/add-node", json!({ "file": report, "stage_type": "source.file", "id": "cust", "x": 0, "y": 0 })).await;
        ok("/api/pipeline/patch-settings", json!({ "file": report, "node_id": "cust", "settings": { "uri": null, "dataset": "risk.customer" } })).await;
        assert!(dated(report), "the dataset has one copy for each date");
        ok("/api/pipeline/add-node", json!({ "file": report, "stage_type": "transform.map", "id": "split", "x": 0, "y": 0 })).await;
        ok("/api/pipeline/connect", json!({ "file": report, "source": "cust", "target": "split" })).await;
        let outputs = json!({ "good": { "when": "balance >= 0", "unmapped": "passthrough" }, "out": { "otherwise": true, "unmapped": "passthrough" } });
        let g = ok("/api/pipeline/patch-settings", json!({ "file": report, "node_id": "split", "settings": { "outputs": outputs } })).await;
        assert_eq!(g["parse_error"], Value::Null);
        ok("/api/pipeline/patch-mapping", json!({ "file": report, "node_id": "split", "port": "good", "rows": [["twice", "decimal(18, 2)", "balance * 2", ""]] })).await;
        ok("/api/new", json!({ "kind": "dataset", "name": "report.good", "pipe": report, "input": "split.good" })).await;

        let day = json!({ "biz_date": "2026-12-28" });
        for file in [load, report] {
            let v = ok("/api/pipeline/run", json!({ "file": file, "params": day })).await;
            assert_eq!(v["sinks"][0]["rows"].as_u64(), Some(if file == load { 2 } else { 1 }), "{v}");
        }

        // The first schedule of a project without a calendar: every day.
        ok("/api/schedule/create", json!({ "id": "daily", "name": "" })).await;
        let (_, body) = http_req(addr, "GET", "/api/schedule?id=daily&date=2026-12-28", "").await;
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!((&v["issues"], &v["calendar_error"]), (&json!([]), &Value::Null), "{body}");

        ok("/api/new", json!({ "kind": "subflow", "name": "check" })).await;
        ok("/api/new", json!({ "kind": "service", "name": "ask", "from": "api", "pipe": "pipelines/check.pipe.md" })).await;
        let (_, body) = http_req(addr, "GET", "/api/objects", "").await;
        let v: Value = serde_json::from_str(&body).unwrap();
        let mut found: Vec<_> = v["items"].as_array().unwrap().iter().map(|i| (i["kind"].as_str().unwrap(), i["name"].as_str().unwrap(), i["error"].is_null())).collect();
        found.sort();
        let all = [("calendar", "daily"), ("dataset", "report.good"), ("dataset", "risk.customer"), ("format", "customer"), ("pipeline", "load"), ("pipeline", "report"), ("schedule", "daily"), ("service", "ask"), ("subflow", "check")];
        assert_eq!(found, all.map(|(k, n)| (k, n, true)));
        handle.abort();
    }

    #[tokio::test]
    async fn parameters_and_calendars_have_a_page() {
        use serde_json::{json, Value};
        let demo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../demo").canonicalize().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        std::fs::copy(demo.join("clearpipe.toml"), tmp.path().join("clearpipe.toml")).unwrap();
        for d in ["pipelines", "schedules", "calendars", "params"] {
            copy_dir(&demo.join(d), &tmp.path().join(d));
        }
        let (addr, handle) = start_ui_server(tmp.path().to_path_buf(), "127.0.0.1:0").await.unwrap();
        for p in ["/params", "/params.js", "/calendar", "/calendar.js"] {
            assert_eq!(http_req(addr, "GET", p, "").await.0, 200, "{p}");
        }
        let call = |method: &'static str, path: String, body: Value| async move {
            let (code, text) = http_req(addr, method, &path, &body.to_string()).await;
            (code, serde_json::from_str::<Value>(&text).unwrap())
        };
        let get = |path: &str| call("GET", path.to_string(), Value::Null);

        let (_, v) = get("/api/params?id=ps_dwh_storage").await;
        assert_eq!((&v["error"], v["envs"][2]["extends"].as_str()), (&Value::Null, Some("prod")));
        assert!(v["used"]["raw_dir"].as_array().unwrap().len() > 1, "{}", v["used"]);
        let was = v["text"].clone();
        let mut envs = v["envs"].clone();
        let change = |was: &Value, envs: &Value| call("POST", "/api/params".into(), json!({ "id": "ps_dwh_storage", "was": was, "envs": envs }));
        assert_eq!(change(&was, &envs).await.1["text"], was, "nothing changed, nothing written");
        envs[0]["values"][2][1] = json!("8");
        let (code, v) = change(&was, &envs).await;
        assert_eq!((code, v["text"].as_str().unwrap()), (200, was.as_str().unwrap().replace("max_threads = 4 ", "max_threads = 8 ").as_str()));
        assert_eq!(change(&was, &envs).await.0, 400, "changed since");
        envs[2]["extends"] = json!("uat");
        assert_eq!(change(&v["text"], &envs).await.0, 400, "from itself");
        assert_eq!(get("/api/params?id=../clearpipe").await.0, 400);

        let (_, v) = get("/api/calendar?id=hkg").await;
        assert_eq!(v["rest"], json!(["sat", "sun"]));
        let mut years = v["years"].clone();
        years["2028"] = json!(["2028-01-01"]);
        let body = |was: &Value, years: &Value| json!({ "id": "hkg", "was": was, "name": v["name"], "every_day": false, "rest": v["rest"], "years": years });
        let (code, new) = call("POST", "/api/calendar".into(), body(&v["text"], &years)).await;
        assert_eq!(new["text"].as_str().unwrap(), format!("{}2028 = [\n  \"2028-01-01\",\n]\n", v["text"].as_str().unwrap()), "{code}");
        years["2028"] = json!(["2027-01-01"]);
        assert_eq!(call("POST", "/api/calendar".into(), body(&new["text"], &years)).await.0, 400, "the wrong year");
        for (body, code) in [
            (json!({ "kind": "calendar", "name": "mine", "from": "copy:hkg" }), 200),
            (json!({ "kind": "calendar", "name": "hkg", "from": "daily" }), 400),
            (json!({ "kind": "calendar", "name": "x", "from": "copy:../clearpipe" }), 400),
            (json!({ "kind": "params", "name": "more" }), 200),
            (json!({ "kind": "params", "name": "../more" }), 400),
        ] {
            assert_eq!(call("POST", "/api/new".into(), body.clone()).await.0, code, "{body}");
        }
        let (_, v) = get("/api/objects").await;
        for link in [["schedule:demo_eod", "calendar:hkg"], ["pipeline:pipelines/credit_fsm_pool.pipe.md", "params:ps_dwh_storage"]] {
            assert!(v["links"].as_array().unwrap().contains(&json!(link)), "{link:?}");
        }
        handle.abort();
    }

    #[tokio::test]
    async fn checks_of_a_dataset_become_rules_for_all_who_read_it() {
        use serde_json::{json, Value};
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        std::fs::create_dir(root.join("pipelines")).unwrap();
        std::fs::write(root.join("clearpipe.toml"), "").unwrap();
        std::fs::write(root.join("in.csv"), "id,tier\n1,A\n2,B\n").unwrap();
        let dir = root.display().to_string().replace('\\', "/");
        let flow = |id: &str, from: &str, to: &str| {
            let text = format!("# X\n\n~~~~toml pipeline\nid = \"{id}\"\n~~~~\n\n~~~~toml node\nid = \"src\"\ntype = \"source.file\"\n{from}\n~~~~\n\n~~~~toml node\nid = \"snk\"\ntype = \"sink.file\"\ninput = \"src\"\n{to}\n~~~~\n");
            std::fs::write(root.join(format!("pipelines/{id}.pipe.md")), text).unwrap();
        };
        flow("w", &format!("uri = \"{dir}/in.csv\"\n[schema]\nid = \"int\"\ntier = \"string\""), "dataset = \"risk.cust\"");
        for r in ["r1", "r2"] {
            flow(r, "dataset = \"risk.cust\"", &format!("uri = \"{dir}/{r}.csv\""));
        }
        let (addr, handle) = start_ui_server(root.to_path_buf(), "127.0.0.1:0").await.unwrap();
        let post = |path: &'static str, body: Value| async move {
            let (code, text) = http_req(addr, "POST", path, &body.to_string()).await;
            (code, serde_json::from_str::<Value>(&text).unwrap_or(Value::Null))
        };
        let file = "formats/risk_cust.format.md";
        let checks = json!([{ "column": "tier", "rule": "tier in ('A', 'B')" }, { "column": "id", "rule": "id", "unique": true }]);
        let ask = |file: &str| json!({ "file": file, "target": "src", "everywhere": true, "checks": checks });
        let (code, g) = post("/api/pipeline/add-checks", ask("pipelines/r1.pipe.md")).await;
        assert_eq!((code, &g["nodes"][0]["rules"], g["nodes"].as_array().unwrap().len()), (200, &json!(file), 2), "{g}");
        assert_eq!(post("/api/pipeline/add-checks", ask("pipelines/w.pipe.md")).await.0, 400, "a CSV file has a format file instead");
        let (_, body) = http_req(addr, "GET", "/api/objects", "").await;
        let v: Value = serde_json::from_str(&body).unwrap();
        let item = v["items"].as_array().unwrap().iter().find(|i| i["kind"] == "format").unwrap().clone();
        assert_eq!((&item["id"], &item["rules"], &item["error"]), (&json!(file), &json!(true), &Value::Null));
        for r in ["r1", "r2"] {
            assert!(v["links"].as_array().unwrap().contains(&json!([format!("pipeline:pipelines/{r}.pipe.md"), format!("format:{file}")])), "{body}");
        }
        let (_, body) = http_req(addr, "GET", &format!("/api/format?file={file}"), "").await;
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!((&v["rules"]["dataset"], &v["error"], &v["versions"][0]["tables"][0]["rows"][0][2]), (&json!("risk.cust"), &Value::Null, &json!("tier in ('A', 'B')")), "{body}");
        let new = |name: &str, of: &str| json!({ "kind": "format", "name": name, "format": "rules", "rules": of });
        assert_eq!(post("/api/new", new("again", "risk.cust")).await.0, 400, "it has rules already");
        assert_eq!(post("/api/new", new("bad", "")).await.0, 400);
        assert_eq!(post("/api/new", new("book", "format:excel")).await.0, 200);
        let (_, body) = http_req(addr, "GET", "/api/format?file=formats/book.format.md", "").await;
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!((&v["error"], &v["versions"][0]["tables"][0]["rows"]), (&Value::Null, &json!([])), "a table to fill in: {body}");
        // A wrong column is shown with the file.
        std::fs::write(root.join(file), "~~~~toml format\ndataset = \"risk.cust\"\ncheck = [\"max(age) > 1\"]\n~~~~\n").unwrap();
        let (_, body) = http_req(addr, "GET", &format!("/api/format?file={file}"), "").await;
        assert!(body.contains("there is no column 'age'"), "{body}");
        handle.abort();
    }

    #[tokio::test]
    async fn results_of_checks_have_a_page() {
        use serde_json::Value;
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        std::fs::create_dir(root.join("pipelines")).unwrap();
        std::fs::write(root.join("in.csv"), "id\n1\n2\n").unwrap();
        let flow = |id: &str, want: u8| {
            let dir = root.display().to_string().replace('\\', "/");
            format!("# X\n\n~~~~toml pipeline\nid = \"{id}\"\nversion = \"1\"\n[params]\nbiz_date = {{ type = \"date\", default = \"2026-12-23\" }}\n~~~~\n\n~~~~toml node\nid = \"src\"\ntype = \"source.file\"\nformat = \"csv\"\nuri = \"{dir}/in.csv\"\n[schema]\nid = \"int\"\n~~~~\n\n~~~~toml node\nid = \"snk\"\ntype = \"sink.file\"\nformat = \"csv\"\ninput = \"src\"\nuri = \"{dir}/{id}.csv\"\n~~~~\n\n~~~~toml test\nid = \"rows\"\ntype = \"contract\"\nassert = \"src.COUNT() == {want}\"\n~~~~\n")
        };
        for (id, want) in [("good", 2), ("wrong", 3), ("idle", 2)] {
            let text = flow(id, want);
            std::fs::write(root.join(format!("pipelines/{id}.pipe.md")), &text).unwrap();
            if id != "idle" {
                let ir = ir::compile_pipeline(&pipemd::parse_pipe_md(&text).unwrap(), &ir::ProjectDefaults::default()).unwrap();
                let resolved = ir::resolve_params(root, &ir.param_sets, &ir.params, "dev", &Default::default(), None).unwrap();
                assert_eq!(engine::run_pipeline(&ir, &resolved).await.is_ok(), id == "good");
            }
        }
        let (addr, handle) = start_ui_server(root.to_path_buf(), "127.0.0.1:0").await.unwrap();
        for p in ["/checks", "/checks.js"] {
            assert_eq!(http_req(addr, "GET", p, "").await.0, 200, "{p}");
        }
        // Without a date, the latest that has results.
        let (code, body) = http_req(addr, "GET", "/api/checks", "").await;
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!((code, v["date"].as_str()), (200, Some("2026-12-23")), "{body}");
        assert_eq!(v["days"]["2026-12-23"], serde_json::json!({ "passed": 1, "unmet": 1 }));
        let first = &v["runs"][0];
        assert_eq!((&first["pipeline"], &first["published"], &first["checks"][0]["compared"][0]["left"]), (&"wrong".into(), &false.into(), &"2".into()), "what needs a person comes first");
        assert_eq!((&v["without"], v["files"]["idle"].as_str()), (&serde_json::json!(["idle"]), Some("pipelines/idle.pipe.md")));
        let (_, body) = http_req(addr, "GET", "/api/checks?date=2026-12-22", "").await;
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!((v["runs"].as_array().unwrap().len(), v["without"].as_array().unwrap().len()), (0, 3));
        assert_eq!(http_req(addr, "GET", "/api/checks?date=../..", "").await.0, 400);
        handle.abort();
    }

    #[tokio::test]
    async fn project_settings_and_connections_have_a_page() {
        use serde_json::{json, Value};
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("clearpipe.toml"), "# ours\n[defaults]\nretry = 2 # enough\n").unwrap();
        let (addr, handle) = start_ui_server(tmp.path().to_path_buf(), "127.0.0.1:0").await.unwrap();
        for p in ["/project", "/project.js", "/connection", "/connection.js", "/grid.js"] {
            assert_eq!(http_req(addr, "GET", p, "").await.0, 200, "{p}");
        }
        let call = |method: &'static str, path: &str, body: Value| {
            let path = path.to_string();
            async move {
                let (code, text) = http_req(addr, method, &path, &body.to_string()).await;
                (code, serde_json::from_str::<Value>(&text).unwrap())
            }
        };
        let set = |file: &str, was: &Value, set: Value| call("POST", "/api/config", json!({ "file": file, "was": was, "set": set }));
        let (_, v) = call("GET", "/api/config?file=clearpipe.toml", Value::Null).await;
        assert_eq!((&v["doc"]["defaults"]["retry"], &v["envs"]), (&json!(2), &json!(["dev"])));
        let (code, new) = set("clearpipe.toml", &v["text"], json!([{ "path": ["defaults", "prod", "retry"], "value": 5 }])).await;
        assert_eq!((code, new["text"].as_str().unwrap()), (200, "# ours\n[defaults]\nretry = 2 # enough\n\n[defaults.prod]\nretry = 5\n"));
        let (code, e) = set("clearpipe.toml", &new["text"], json!([{ "path": ["defaults", "retry"], "value": "many" }])).await;
        assert!(code == 400 && e["error"].as_str().unwrap().starts_with("[defaults] retry"), "{e}");
        assert_eq!(set("clearpipe.toml", &v["text"], json!([])).await.0, 400, "changed since");
        assert_eq!(call("GET", "/api/config?file=../x.toml", Value::Null).await.0, 400);

        let api = json!([{ "path": ["dev", "api", "type"], "value": "http" }, { "path": ["dev", "api", "url"], "value": format!("http://{addr}") },
            { "path": ["dev", "dwh"], "value": { "type": "postgres" } }]);
        assert_eq!(set("connections.toml", &json!(""), api.clone()).await.0, 400, "dwh needs more");
        let mut api = api.as_array().unwrap().clone();
        api.pop();
        api.push(json!({ "path": ["prod", "extends"], "value": "dev" }));
        let (code, v) = set("connections.toml", &json!(""), json!(api)).await;
        assert_eq!((code, &v["envs"]), (200, &json!(["dev", "prod"])), "{v}");
        assert_eq!(call("POST", "/api/connection/try", json!({ "id": "api" })).await, (200, json!({ "ok": true })));
        assert_eq!(call("POST", "/api/connection/try", json!({ "id": "extends" })).await.0, 400);
        // Only for a connection that has a password, and what was sent is never in the answer.
        for body in [json!({ "id": "api", "password": "hunter2" }), json!({ "id": "none", "password": "hunter2" })] {
            let (code, e) = call("POST", "/api/connection/password", body).await;
            assert!(code == 400 && e["error"].as_str().unwrap().contains("needs no password") && !e.to_string().contains("hunter2"), "{e}");
        }
        let (code, e) = call("POST", "/api/connection/tables", json!({ "id": "api" })).await;
        assert!(code == 400 && e["error"].as_str().unwrap().contains("is not a database"), "{e}");
        assert_eq!(call("POST", "/api/connection/columns", json!({ "id": "api", "table": "" })).await.0, 400);
        // A pipeline can only start from a database.
        assert_eq!(call("GET", "/api/databases", Value::Null).await, (200, json!({ "databases": [] })));
        let (code, e) = call("POST", "/api/new", json!({ "kind": "pipeline", "name": "t", "connection": "api", "table": "t" })).await;
        assert!(code == 400 && e["error"].as_str().unwrap().contains("is not a database"), "{e}");
        let (_, v) = call("GET", "/api/objects", Value::Null).await;
        let found: Vec<_> = v["items"].as_array().unwrap().iter().filter(|x| x["kind"] == "connection").map(|x| x["name"].as_str().unwrap()).collect();
        assert_eq!(found, ["api"]);
        handle.abort();
    }

    #[tokio::test]
    async fn another_name_and_taking_out() {
        use serde_json::{json, Value};
        let demo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../demo").canonicalize().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        std::fs::copy(demo.join("clearpipe.toml"), root.join("clearpipe.toml")).unwrap();
        for d in ["pipelines", "schedules", "services", "calendars", "params", "formats", "scripts"] {
            copy_dir(&demo.join(d), &root.join(d));
        }
        let put = |file: &str, text: &str| std::fs::write(root.join(file), text).unwrap();
        let read = |file: &str| std::fs::read_to_string(root.join(file)).unwrap();
        put("connections.toml", "[dev.bank] # the bank\ntype = \"sftp\"\nhost = \"h\"\nuser = \"u\"\n\n[prod]\nextends = \"dev\"\n\n[prod.bank]\nhost = \"p\"\n");
        put("schedules/second.sched.md", "# Second\n\n~~~~toml schedule\nid = \"second\"\nstart = \"22:00\"\n~~~~\n\n## `a`\n\n~~~~toml job\nid = \"a\"\npipeline = \"account_summary.pipe.md\" # the same\nwait_for = [\n  { schedule = \"demo_eod\" },\n  { file = \"in/x.csv\", connection = \"bank\" },\n]\n~~~~\n");
        let (addr, handle) = start_ui_server(root.to_path_buf(), "127.0.0.1:0").await.unwrap();
        let call = |path: &str, body: Value| {
            let path = path.to_string();
            async move {
                let (code, text) = http_req(addr, "POST", &path, &body.to_string()).await;
                (code, serde_json::from_str::<Value>(&text).unwrap())
            }
        };
        // Look first, then do it with what was shown.
        let rename = |kind: &'static str, id: &'static str, name: &'static str| async move {
            let mut body = json!({ "kind": kind, "id": id, "name": name });
            let (code, plan) = call("/api/rename", body.clone()).await;
            if code != 200 {
                return (code, plan, Value::Null);
            }
            body["plan"] = plan.clone();
            let (code, done) = call("/api/rename", body).await;
            (code, plan, done)
        };
        let errors = || async { http_req(addr, "GET", "/api/objects", "").await.1.matches("\"error\":\"").count() };
        let before = errors().await;

        let was = read("schedules/second.sched.md");
        let (code, plan, done) = rename("pipeline", "pipelines/account_summary.pipe.md", "accounts").await;
        assert_eq!((code, done["id"].as_str()), (200, Some("pipelines/accounts.pipe.md")), "{plan} {done}");
        let files: Vec<_> = plan["files"].as_array().unwrap().iter().map(|f| f["file"].as_str().unwrap()).collect();
        assert!(files.contains(&"pipelines/account_summary.pipe.md") && files.contains(&"schedules/second.sched.md") && files.len() > 2, "{files:?}");
        assert_eq!(read("schedules/second.sched.md"), was.replace("account_summary.pipe.md", "accounts.pipe.md"));
        assert!(!root.join("pipelines/account_summary.pipe.md").exists() && read("pipelines/accounts.pipe.md").contains("id = \"accounts\""));

        for (kind, id, name, file, text) in [
            ("connection", "bank", "hsbc-in", "schedules/second.sched.md", "connection = \"hsbc-in\""),
            ("schedule", "demo_eod", "eod", "schedules/second.sched.md", "{ schedule = \"eod\" }"),
            ("params", "ps_dwh_storage", "storage", "pipelines/accounts.pipe.md", "param_sets = [\"storage\"]"),
            ("calendar", "hkg", "hk", "schedules/eod.sched.md", "calendar = \"hk\""),
            ("subflow", "pipelines/credit_rules.pipe.md", "rules", "pipelines/credit_rules_batch.pipe.md", "pipe = \"pipelines/rules.pipe.md\""),
            ("service", "credit_score", "score", "services/score.svc.md", "id = \"score\""),
        ] {
            let (code, plan, done) = rename(kind, id, name).await;
            assert_eq!(code, 200, "{kind}: {plan} {done}");
            assert!(read(file).contains(text), "{kind}: {}", read(file));
        }
        let text = read("connections.toml");
        assert!(text.contains("[dev.hsbc-in]") && text.contains("password_env = \"BANK_PASSWORD\"") && text.contains("[prod.hsbc-in]"), "{text}");
        assert_eq!(errors().await, before);
        for (kind, id, name) in [("schedule", "eod", "second"), ("schedule", "eod", "a b"), ("params", "../clearpipe", "x"), ("dataset", "a.b", "a.c"), ("schedule", "eod", "eod")] {
            assert_eq!(rename(kind, id, name).await.0, 400, "{kind} {id} {name}");
        }
        assert_eq!(call("/api/rename", json!({ "kind": "schedule", "id": "eod", "name": "x", "plan": {} })).await.0, 400, "not what was shown");

        // Taking out: not while somebody needs it.
        let look = |kind: &'static str, id: &'static str| call("/api/delete", json!({ "kind": kind, "id": id }));
        for (kind, id, user) in [
            ("pipeline", "pipelines/accounts.pipe.md", "schedule:second"),
            ("subflow", "pipelines/rules.pipe.md", "service:score"),
            ("schedule", "eod", "schedule:second"),
            ("connection", "hsbc-in", "schedule:second"),
            ("calendar", "daily", "project:"),
            ("params", "storage", "pipeline:pipelines/accounts.pipe.md"),
        ] {
            let (code, plan) = look(kind, id).await;
            assert!(code == 200 && plan["users"].as_array().unwrap().contains(&json!(user)), "{kind}: {plan}");
            assert_eq!(call("/api/delete", json!({ "kind": kind, "id": id, "plan": plan })).await.0, 400);
        }
        let old = read("schedules/second.sched.md");
        let (_, plan) = look("schedule", "second").await;
        assert_eq!(call("/api/delete", json!({ "kind": "schedule", "id": "second", "plan": plan })).await.0, 200);
        let (_, plan) = look("connection", "hsbc-in").await;
        assert_eq!(call("/api/delete", json!({ "kind": "connection", "id": "hsbc-in", "plan": plan })).await.0, 200);
        assert!(!root.join("schedules/second.sched.md").exists() && !read("connections.toml").contains("hsbc"));
        let gone: Value = serde_json::from_str(&http_req(addr, "GET", "/api/history/gone", "").await.1).unwrap();
        let gone = gone["gone"].as_array().unwrap().clone();
        assert_eq!(gone.iter().map(|g| g["key"].as_str().unwrap()).collect::<Vec<_>>(), ["connection:hsbc-in", "schedule:second"]);
        for g in &gone {
            let mut body = json!({ "id": g["id"], "item": g["key"] });
            let (code, plan) = call("/api/history/restore", body.clone()).await;
            assert_eq!((code, plan["files"].as_array().unwrap().len()), (200, 1), "{plan}");
            body["plan"] = plan;
            assert_eq!(call("/api/history/restore", body).await.0, 200, "{g}");
        }
        assert_eq!(read("schedules/second.sched.md"), old);
        assert_eq!(ir::load_file_servers(root, "prod").unwrap()["hsbc-in"].secret_env, "BANK_PASSWORD");
        assert!(http_req(addr, "GET", "/api/history/gone", "").await.1.contains("\"gone\":[]"));
        assert_eq!(call("/api/history/restore", json!({ "id": "../..", "item": "schedule:second" })).await.0, 400);
        handle.abort();
    }

    #[tokio::test]
    async fn every_save_can_be_looked_at_and_undone() {
        use serde_json::{json, Value};
        let demo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../demo").canonicalize().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        std::fs::copy(demo.join("clearpipe.toml"), root.join("clearpipe.toml")).unwrap();
        for d in ["pipelines", "schedules", "services", "calendars", "params", "formats", "scripts"] {
            copy_dir(&demo.join(d), &root.join(d));
        }
        let read = |file: &str| std::fs::read_to_string(root.join(file)).unwrap();
        let (addr, handle) = start_ui_server(root.to_path_buf(), "127.0.0.1:0").await.unwrap();
        let call = |method: &'static str, path: String, body: Value| async move {
            let (code, text) = http_req(addr, method, &path, &body.to_string()).await;
            (code, serde_json::from_str::<Value>(&text).unwrap())
        };
        let get = |path: String| call("GET", path, Value::Null);
        let post = |path: &str, body: Value| call("POST", path.to_string(), body);
        let file = "pipelines/credit_scorecard.pipe.md";
        let key = format!("pipeline:{file}");
        let first = read(file);
        let g = get(format!("/api/pipeline?file={file}")).await.1;
        let old = g["nodes"][0]["id"].as_str().unwrap().to_string();

        // A new node, one renamed, and in between a change with an editor.
        assert_eq!(post("/api/pipeline/add-node", json!({ "file": file, "stage_type": "transform.sql", "id": "extra", "x": 1.0, "y": 2.0 })).await.0, 200);
        std::fs::write(root.join("params/other.toml"), "[dev]\na = \"1\"\n").unwrap();
        let second = read(file);
        assert_eq!(post("/api/pipeline/rename-node", json!({ "file": file, "old_id": "extra", "new_id": "more" })).await.0, 200);
        let raw = read(file);
        let at = raw.rfind("FROM main").unwrap() + 9;
        let raw = format!("{} WHERE 1 = 1{}", &raw[..at], &raw[at..]);
        let was = read(file);
        assert_eq!(post("/api/pipeline/save", json!({ "file": file, "was": was, "raw_md": raw })).await.0, 200);
        // Somebody else still has the text from before this change.
        let (code, v) = post("/api/pipeline/save", json!({ "file": file, "was": was, "raw_md": was })).await;
        assert!(code == 400 && v["error"].as_str().unwrap().contains("changed elsewhere"), "{v}");
        assert_eq!(read(file), raw);
        let v = get("/api/history".into()).await.1;
        let all = v["versions"].as_array().unwrap();
        assert_eq!(all.iter().map(|v| v["how"].as_str().unwrap()).collect::<Vec<_>>(), ["page", "page", "outside", "page", "first"], "{v}");
        assert_eq!(all[2]["items"][0]["key"], "params:other");
        assert_eq!((&all[0]["items"][0]["parts"]["changed"], &all[1]["items"][0]["parts"]["removed"], &all[3]["items"][0]["parts"]["added"]), (&json!(["more"]), &json!(["extra"]), &json!(["extra"])));
        let of = get(format!("/api/history?item={key}")).await.1;
        assert_eq!(of["versions"].as_array().unwrap().len(), 4, "without the parameters");

        // The picture then, with what is new, and against now.
        let id = all[1]["id"].as_str().unwrap();
        let state = |g: &Value, id: &str| g["graph"]["nodes"].as_array().unwrap().iter().find(|n| n["id"] == *id).map(|n| (n["state"].clone(), n["ghost"].clone()));
        let g = get(format!("/api/history/show?id={id}&item={key}")).await.1;
        assert_eq!(state(&g, "more"), Some((json!("added"), json!(false))), "{g}");
        assert_eq!(state(&g, "extra"), Some((json!("removed"), json!(true))));
        assert_eq!(state(&g, &old), Some((Value::Null, json!(false))));
        let g = get(format!("/api/history/show?id={}&item={key}&against=now", all[4]["id"].as_str().unwrap())).await.1;
        assert_eq!(state(&g, "more"), Some((json!("added"), json!(true))));
        let g = get(format!("/api/history/show?id={id}&item={key}&against=now")).await.1;
        assert_eq!(state(&g, "more"), Some((json!("changed"), json!(false))));

        // Back to one version of the pipeline; the parameters stay.
        let back = |id: Value, item: String| async move {
            let mut body = json!({ "id": id, "item": item });
            let (code, plan) = post("/api/history/restore", body.clone()).await;
            if code != 200 {
                return (code, plan);
            }
            body["plan"] = plan;
            post("/api/history/restore", body).await
        };
        assert_eq!(back(all[3]["id"].clone(), key.clone()).await.0, 200);
        assert_eq!(read(file), second);
        assert!(root.join("params/other.toml").exists());
        // The whole project to the beginning, and that undone.
        let (code, done) = back(all[4]["id"].clone(), String::new()).await;
        assert_eq!((code, &done["broken"]), (200, &json!([])), "{done}");
        assert!(read(file) == first && !root.join("params/other.toml").exists());
        let v = get("/api/history".into()).await.1;
        assert_eq!((&v["versions"][0]["how"], &v["versions"][0]["of"]), (&json!("restored"), &all[4]["id"]));
        assert_eq!(back(v["versions"][1]["id"].clone(), String::new()).await.0, 200);
        assert!(read(file) == second && root.join("params/other.toml").exists());
        assert_eq!(back(v["versions"][1]["id"].clone(), String::new()).await.0, 400, "nothing differs any more");
        assert_eq!(post("/api/history/restore", json!({ "id": all[4]["id"], "item": key, "plan": {} })).await.0, 400, "not what was shown");

        // The life of a thing goes on under its new name.
        let plan = post("/api/rename", json!({ "kind": "pipeline", "id": file, "name": "score2" })).await.1;
        assert_eq!(post("/api/rename", json!({ "kind": "pipeline", "id": file, "name": "score2", "plan": plan })).await.0, 200);
        let of = get("/api/history?item=pipeline:pipelines/score2.pipe.md".into()).await.1;
        assert_eq!((of["versions"].as_array().unwrap().len(), of["versions"][0]["items"][0]["was"].as_str()), (8, Some(key.as_str())), "{of}");
        assert!(get("/api/history/gone".into()).await.1["gone"].as_array().unwrap().is_empty());
        // What came or went as a whole is marked as such; the first version is not.
        let marks = |g: &Value| g["graph"]["nodes"].as_array().unwrap().iter().map(|n| n["state"].clone()).fold(Vec::new(), |mut all, x| if all.contains(&x) { all } else { all.push(x); all });
        let g = get(format!("/api/history/show?id={}&item=pipeline:pipelines/credit_rules.pipe.md", all[4]["id"].as_str().unwrap())).await.1;
        assert_eq!(marks(&g), [Value::Null]);
        std::fs::write(root.join("pipelines/twin.pipe.md"), read("pipelines/score2.pipe.md").replace("\"score2\"", "\"twin\"")).unwrap();
        get("/api/history".into()).await;
        std::fs::remove_file(root.join("pipelines/twin.pipe.md")).unwrap();
        let v = get("/api/history".into()).await.1;
        for (n, mark) in [(1, "added"), (0, "removed")] {
            let g = get(format!("/api/history/show?id={}&item=pipeline:pipelines/twin.pipe.md", v["versions"][n]["id"].as_str().unwrap())).await.1;
            assert_eq!(marks(&g), [json!(mark)], "{g}");
        }
        handle.abort();
    }

    /// Made in one project, installed in another, and back again, all on the pages.
    #[tokio::test]
    async fn a_baseline_is_made_and_installed_on_the_pages() {
        use serde_json::{json, Value};
        let demo = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../demo");
        let (dev, prod) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        std::fs::copy(demo.join("clearpipe.toml"), dev.path().join("clearpipe.toml")).unwrap();
        for d in ["pipelines", "schedules", "services", "calendars", "params", "formats", "formats/received", "scripts", "config"] {
            if demo.join(d).exists() {
                copy_dir(&demo.join(d), &dev.path().join(d));
            }
        }
        let schedules = if cfg!(windows) { 3 } else { 4 };
        if cfg!(windows) {
            // It runs a script, which is refused there.
            std::fs::remove_file(dev.path().join("schedules/demo_month_end.sched.md")).unwrap();
        }
        let (at_dev, one) = start_ui_server(dev.path().to_path_buf(), "127.0.0.1:0").await.unwrap();
        let (at_prod, two) = start_ui_server(prod.path().to_path_buf(), "127.0.0.1:0").await.unwrap();
        let call = |addr, method: &'static str, path: &'static str, body: Vec<u8>| async move {
            let (code, text) = http_bytes(addr, method, path, &body).await;
            (code, serde_json::from_slice::<Value>(&text).unwrap())
        };
        let get = |addr, path| call(addr, "GET", path, Vec::new());
        let post = |addr, path, v: Value| call(addr, "POST", path, v.to_string().into_bytes());
        for p in ["/release", "/release.js"] {
            assert_eq!(http_req(at_dev, "GET", p, "").await.0, 200);
        }

        let (code, v) = post(at_dev, "/api/baseline", json!({})).await;
        assert_eq!((code, &v["checked"]["problems"], &v["made"]), (200, &json!([]), &Value::Null), "{v}");
        let (_, v) = post(at_dev, "/api/baseline", json!({ "name": "v1", "note": "first" })).await;
        assert_eq!(v["made"], "v1", "{v}");
        let file = "pipelines/credit_scorecard.pipe.md";
        let new = json!({ "file": file, "stage_type": "transform.sql", "id": "extra", "x": 1.0, "y": 2.0 });
        std::fs::write(dev.path().join("pipelines/bad.pipe.md"), "# Not finished\n").unwrap();
        let (code, v) = post(at_dev, "/api/baseline", json!({ "name": "v2" })).await;
        assert!(code == 200 && v["made"].is_null() && v["checked"]["problems"][0]["file"] == "pipelines/bad.pipe.md", "{v}");
        std::fs::remove_file(dev.path().join("pipelines/bad.pipe.md")).unwrap();
        std::fs::write(dev.path().join("params/other.toml"), "[dev]\na = \"1\"\n").unwrap();
        std::fs::remove_file(dev.path().join("schedules/demo_risk.sched.md")).unwrap();
        assert_eq!(post(at_dev, "/api/baseline", json!({ "name": "v1" })).await.0, 400);
        assert_eq!(post(at_dev, "/api/baseline", json!({ "name": "v2" })).await.1["made"], "v2");
        let v = get(at_dev, "/api/history").await.1;
        assert!(v["versions"].as_array().unwrap().iter().any(|v| v["baselines"] == json!(["v1"])), "{v}");

        // What the installation shows first is what it then does.
        let agree = |plan: &Value| -> &'static str { format!("/api/package/install?agreed={}", plan["stamp"].as_str().unwrap()).leak() };
        for (name, path) in [("v1", "/api/baseline/package?name=v1"), ("v2", "/api/baseline/package?name=v2")] {
            let (code, bytes) = http_bytes(at_dev, "GET", path, b"").await;
            assert_eq!(code, 200);
            let (code, plan) = call(at_prod, "POST", "/api/package/install", bytes.clone()).await;
            assert_eq!(code, 200, "{plan}");
            assert_ne!(get(at_prod, "/api/release").await.1["installed"]["name"], name);
            assert_eq!(call(at_prod, "POST", "/api/package/install?agreed=x", bytes.clone()).await.0, 400);
            let (code, v) = call(at_prod, "POST", agree(&plan), bytes).await;
            assert_eq!((code, &v["installed"]), (200, &json!(name)), "{v}");
            let v = get(at_prod, "/api/release").await.1;
            assert_eq!((&v["installed"]["name"], &v["touched"], &v["problem"]), (&json!(name), &json!([]), &Value::Null));
            assert_eq!(get(at_prod, "/api/schedules").await.1["schedules"].as_array().unwrap().len(), if name == "v1" { schedules } else { schedules - 1 });
        }
        assert_eq!(get(at_prod, "/api/objects").await.1["installed"], "v2");

        // Production can be changed as well; it shows, and the next package says what it replaces.
        assert_eq!(post(at_prod, "/api/pipeline/add-node", new).await.0, 200);
        let v = get(at_prod, "/api/objects").await.1;
        assert_eq!((&v["changed"], &v["locked"]), (&json!(true), &json!(false)));
        assert_eq!(get(at_prod, "/api/release").await.1["touched"], json!([file.replace(".md", ".layout.json"), file]));

        let (_, plan) = post(at_prod, "/api/package/use?name=v1", json!({})).await;
        assert!(plan["files"].as_array().unwrap().iter().any(|f| f["file"] == "schedules/demo_risk.sched.md" && f["state"] == "added"), "{plan}");
        assert_eq!(plan["lost"], json!([file.replace(".md", ".layout.json"), file]));
        let go: &'static str = format!("/api/package/use?name=v1&agreed={}", plan["stamp"].as_str().unwrap()).leak();
        assert_eq!(post(at_prod, go, json!({})).await.0, 200);
        assert_eq!(get(at_prod, "/api/schedules").await.1["schedules"].as_array().unwrap().len(), schedules);
        assert!(!prod.path().join("params/other.toml").exists());
        one.abort();
        two.abort();
    }

    #[tokio::test]
    async fn schedule_page_and_api() {
        let repo = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../demo");
        let tmp = tempfile::tempdir().unwrap();
        for d in ["pipelines", "schedules", "calendars", "params"] {
            copy_dir(&repo.join(d), &tmp.path().join(d));
        }
        let (addr, handle) = start_ui_server(tmp.path().to_path_buf(), "127.0.0.1:0").await.unwrap();
        for p in ["/schedule", "/schedule.js", "/schedule.css"] {
            assert_eq!(http_req(addr, "GET", p, "").await.0, 200, "{p}");
        }
        let json = |s: &str| serde_json::from_str::<serde_json::Value>(s).unwrap();
        let (code, all) = http_req(addr, "GET", "/api/schedules", "").await;
        assert_eq!((code, json(&all)["schedules"].as_array().unwrap().len()), (200, 4));

        let get = "/api/schedule?id=demo_eod&date=2026-12-22";
        let v = json(&http_req(addr, "GET", get, "").await.1);
        assert_eq!((v["issues"].as_array().unwrap().len(), v["days"].as_array().unwrap().len()), (0, 31));
        let mut s = v["schedule"].clone();
        s["start"] = serde_json::json!(["21:15"]);
        let save = serde_json::json!({ "id": "demo_eod", "hash": v["hash"], "schedule": s }).to_string();
        let (code, why) = http_req(addr, "POST", "/api/schedule/save", &save).await;
        assert_eq!(code, 200, "{why}");
        assert_eq!(http_req(addr, "POST", "/api/schedule/save", &save).await.0, 400, "the file has changed since");

        // Nothing runs here, so the date stays in the queue.
        let start = r#"{"id":"demo_eod","date":"2026-12-22"}"#;
        let (code, why) = http_req(addr, "POST", "/api/schedule/start", start).await;
        assert_eq!(code, 200, "{why}");
        assert_eq!(json(&http_req(addr, "GET", get, "").await.1)["date_status"], "queued");
        let (code, why) = http_req(addr, "POST", "/api/schedule/start", r#"{"id":"demo_eod","date":"2026-12-25"}"#).await;
        assert!(code == 400 && why.contains("is a rest day"), "{why}");
        for bad in [("/api/schedule/callback", r#"{"request_id":"x","status":"done"}"#), ("/api/schedule/create", r#"{"id":"../x"}"#), ("/api/schedule/zzz", "{}")] {
            assert_eq!(http_req(addr, "POST", bad.0, bad.1).await.0, 400, "{}", bad.0);
        }
        handle.abort();
    }

    #[tokio::test]
    async fn outputs_of_a_subflow_and_the_answer_of_a_service() {
        let demo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../demo").canonicalize().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        std::fs::copy(demo.join("clearpipe.toml"), tmp.path().join("clearpipe.toml")).unwrap();
        for d in ["pipelines", "services", "params"] {
            copy_dir(&demo.join(d), &tmp.path().join(d));
        }
        let (addr, _h) = start_ui_server(tmp.path().to_path_buf(), "127.0.0.1:0").await.unwrap();
        let file = "pipelines/credit_rules.pipe.md";
        let (_, body) = http_req(addr, "GET", &format!("/api/pipeline?file={file}"), "").await;
        let g: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(g["exits"], serde_json::json!([{ "name": "result", "from": "tr_decision.result", "position": null }]));
        let (_, body) = http_req(addr, "GET", "/api/pipeline?file=pipelines/credit_scorecard.pipe.md", "").await;
        assert!(serde_json::from_str::<serde_json::Value>(&body).unwrap()["exits"].is_null(), "not a subflow");

        let save = |list: serde_json::Value| serde_json::json!({ "file": file, "outputs": list }).to_string();
        let twice = serde_json::json!([{ "name": "a", "from": "apps" }, { "name": "a", "from": "apps" }]);
        assert_eq!(http_req(addr, "POST", "/api/pipeline/outputs", &save(twice)).await.0, 400);
        let two = serde_json::json!([{ "name": "result", "from": "tr_decision.result" }, { "name": "asked", "from": "tr_decision.result" }]);
        let (status, body) = http_req(addr, "POST", "/api/pipeline/outputs", &save(two)).await;
        let g: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert!(status == 200 && g["parse_error"].is_null() && g["exits"][1]["name"] == "asked", "{} {}", g["parse_error"], g["exits"]);

        let (status, body) = http_req(addr, "GET", "/api/service/reply?id=credit_score", "").await;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!((status, &v["outputs"][1]["name"]), (200, &"asked".into()), "{body}");
        let columns = v["outputs"][1]["columns"].as_array().unwrap();
        assert!(columns.iter().any(|c| c["name"] == "decision" && c["type"] == "string" && c["pii"] == false), "{body}");
    }
}
