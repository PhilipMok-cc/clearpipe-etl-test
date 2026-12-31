pub mod fixture;
pub mod format_draft;
mod format_sample;
pub mod guide;
pub mod sheet_draft;
pub mod lsp;
pub mod mcp;

pub use fixture::capture_fixture_markdown;
pub use lsp::{handle_lsp_message, run_lsp_stdio};
pub use mcp::{handle_mcp_request, run_mcp_stdio};
pub use compare::{verify_parity, ParityReport};

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[tokio::test]
    async fn parity_and_fixture_capture_work() {
        let dir = tempfile::tempdir().unwrap();
        let p1 = dir.path().join("legacy.csv");
        let p2 = dir.path().join("cand.csv");
        std::fs::write(&p1, "txn_id,cust_id,amount\nT1,C10099,50.00\nT2,C20088,10.00\n").unwrap();
        std::fs::write(&p2, "txn_id,cust_id,amount\nT1,C10099,50.00\nT2,C20088,10.00\n").unwrap();

        let mut pii = HashSet::new();
        pii.insert("cust_id".to_string());

        let rep = verify_parity(&p1, &p2, &["txn_id".to_string()], "0.00", &pii)
            .await
            .unwrap();
        assert!(rep.passed);
        assert_eq!(rep.matched_keys, 2);

        let fixture = capture_fixture_markdown(&p1, "tc_cap", "tr_map", "main", 5, &pii)
            .await
            .unwrap();
        assert!(fixture.contains("#### Input: `tc_cap.main`"));
        assert!(!fixture.contains("C10099"));
        assert!(fixture.contains("C****9"));
    }

    #[tokio::test]
    async fn lsp_and_mcp_protocol_helpers() {
        let defaults = ir::ProjectDefaults::default();
        let out = handle_lsp_message(
            &serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {}
            }),
            &defaults,
        );
        assert_eq!(out[0]["result"]["serverInfo"]["name"], "clearpipe-lsp");

        let resp = handle_mcp_request(
            &serde_json::json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/list"
            }),
            &defaults,
        )
        .await
        .unwrap();
        assert_eq!(resp["result"]["tools"].as_array().unwrap().len(), 6);
        let ask = |arguments| serde_json::json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": { "name": "clearpipe_guide", "arguments": arguments } });
        let said = handle_mcp_request(&ask(serde_json::json!({ "page": "nodes", "section": "transform.join" })), &ir::ProjectDefaults::default()).await.unwrap();
        assert!(said["result"]["content"][0]["text"].as_str().unwrap().starts_with("## transform.join"), "{said}");
        let said = handle_mcp_request(&ask(serde_json::json!({})), &ir::ProjectDefaults::default()).await.unwrap();
        assert_eq!(said["result"]["content"][0]["text"], guide::PROJECT);
    }
}
