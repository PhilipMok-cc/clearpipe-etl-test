use std::fs;
use std::io::{self, BufRead, BufReader, Write};
use std::path::Path;

use anyhow::Result;
use engine::{run_pipeline_tests, TestStatus};
use pipemd::parse_pipe_md;
use ir::{analyze_pii_lineage, compile_pipeline, lint_pipeline, ProjectDefaults};
use serde_json::{json, Value};

/// Handle a single MCP JSON-RPC 2.0 request and return an optional JSON response.
pub async fn handle_mcp_request(msg: &Value, defaults: &ProjectDefaults) -> Option<Value> {
    let method = msg.get("method").and_then(|v| v.as_str()).unwrap_or("");
    let id = msg.get("id").cloned();

    match method {
        "initialize" => Some(json!({
            "jsonrpc": "2.0",
            "id": id.unwrap_or(Value::Null),
            "result": {
                "protocolVersion": "2024-11-05",
                "capabilities": {
                    "tools": {}
                },
                "serverInfo": {
                    "name": "clearpipe-mcp",
                    "version": env!("CARGO_PKG_VERSION")
                }
            }
        })),
        "notifications/initialized" => None,
        "tools/list" => Some(json!({
            "jsonrpc": "2.0",
            "id": id.unwrap_or(Value::Null),
            "result": {
                "tools": [
                    {
                        "name": "clearpipe_guide",
                        "description": "Read the guide of this version: how to write pipelines, schedules and services. Without a page: the rules and which page to read for which task.",
                        "inputSchema": { "type": "object", "properties": { "page": { "type": "string" }, "section": { "type": "string", "description": "Words of a heading, for only that section" } } }
                    },
                    {
                        "name": "clearpipe_validate",
                        "description": "Parse and compile a .pipe.md pipeline, reporting stages, fns, and tests.",
                        "inputSchema": { "type": "object", "properties": { "file": { "type": "string" } }, "required": ["file"] }
                    },
                    {
                        "name": "clearpipe_lint",
                        "description": "Run banking compliance lint checks (float casts, 3VL, wall-clock SQL, currency SUM).",
                        "inputSchema": { "type": "object", "properties": { "file": { "type": "string" } }, "required": ["file"] }
                    },
                    {
                        "name": "clearpipe_explain",
                        "description": "Return compiled topological plan, stage kinds, and PII lineage summary.",
                        "inputSchema": { "type": "object", "properties": { "file": { "type": "string" } }, "required": ["file"] }
                    },
                    {
                        "name": "clearpipe_test",
                        "description": "Execute offline unit tests declared inside a .pipe.md pipeline.",
                        "inputSchema": { "type": "object", "properties": { "file": { "type": "string" } }, "required": ["file"] }
                    },
                    {
                        "name": "clearpipe_lineage",
                        "description": "Return DAG edges and PII-tainted columns per stage/port as JSON.",
                        "inputSchema": { "type": "object", "properties": { "file": { "type": "string" } }, "required": ["file"] }
                    }
                ]
            }
        })),
        "tools/call" => {
            let tool = msg.pointer("/params/name").and_then(|v| v.as_str()).unwrap_or("");
            let file = msg
                .pointer("/params/arguments/file")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let word = |k: &str| msg.pointer(&format!("/params/arguments/{k}")).and_then(Value::as_str).filter(|s| !s.is_empty());
            let content = match tool {
                "clearpipe_guide" => crate::guide::read(word("page"), word("section")).map(Value::String),
                _ => dispatch_tool(tool, Path::new(file), defaults).await,
            };
            let (is_error, text) = match content {
                Ok(Value::String(s)) => (false, s),
                Ok(v) => (false, serde_json::to_string_pretty(&v).unwrap_or_default()),
                Err(e) => (true, e.to_string()),
            };
            Some(json!({
                "jsonrpc": "2.0",
                "id": id.unwrap_or(Value::Null),
                "result": {
                    "isError": is_error,
                    "content": [{ "type": "text", "text": text }]
                }
            }))
        }
        _ => id.map(|req_id| {
            json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "error": { "code": -32601, "message": format!("method not found: {method}") }
            })
        }),
    }
}

async fn dispatch_tool(tool: &str, file: &Path, defaults: &ProjectDefaults) -> Result<Value> {
    let raw = fs::read_to_string(file)?;
    let doc = parse_pipe_md(&raw)?;
    let ir = compile_pipeline(&doc, defaults)?;

    match tool {
        "clearpipe_validate" => {
            Box::pin(engine::check_expressions(&defaults.root, &ir, "dev")).await.map_err(|e| anyhow::anyhow!("{e:#}"))?;
            Ok(json!({
                "valid": true,
                "id": ir.id,
                "version": ir.version,
                "stages": ir.stages.len(),
                "functions": ir.functions.len(),
                "tests": ir.tests.len(),
                "deterministic": ir.deterministic
            }))
        }
        "clearpipe_lint" => {
            let diags: Vec<Value> = lint_pipeline(&ir)
                .into_iter()
                .map(|d| {
                    json!({
                        "code": d.code,
                        "severity": d.severity.to_string(),
                        "stage": d.stage,
                        "message": d.message,
                        "suggestion": d.suggestion
                    })
                })
                .collect();
            Ok(json!({ "id": ir.id, "diagnostics": diags }))
        }
        "clearpipe_explain" => {
            let pii = analyze_pii_lineage(&ir);
            let pii_map: serde_json::Map<String, Value> = pii
                .stage_pii
                .into_iter()
                .map(|(k, v)| {
                    let mut list: Vec<String> = v.into_iter().collect();
                    list.sort();
                    (k, json!(list))
                })
                .collect();
            Ok(json!({
                "id": ir.id,
                "topo_order": ir.topo_order,
                "pii_enabled": pii.enabled,
                "pii_lineage": pii_map
            }))
        }
        "clearpipe_test" => {
            let outcomes: Vec<Value> = run_pipeline_tests(&ir)
                .await?
                .into_iter()
                .map(|o| {
                    let (status, detail) = match o.status {
                        TestStatus::Passed => ("PASS", String::new()),
                        TestStatus::Skipped(s) => ("SKIP", s),
                        TestStatus::Failed(s) => ("FAIL", s),
                    };
                    json!({ "id": o.id, "target": o.target, "status": status, "detail": detail })
                })
                .collect();
            Ok(json!({ "id": ir.id, "results": outcomes }))
        }
        "clearpipe_lineage" => {
            let pii = analyze_pii_lineage(&ir);
            let edges: Vec<Value> = ir
                .topo_order
                .iter()
                .flat_map(|id| {
                    ir.stages[id]
                        .dependencies
                        .iter()
                        .map(move |dep| json!({ "from": dep, "to": id }))
                })
                .collect();
            let tainted: serde_json::Map<String, Value> = pii
                .stage_pii
                .into_iter()
                .map(|(k, v)| {
                    let mut list: Vec<String> = v.into_iter().collect();
                    list.sort();
                    (k, json!(list))
                })
                .collect();
            Ok(json!({
                "id": ir.id,
                "edges": edges,
                "pii_tainted": tainted
            }))
        }
        other => anyhow::bail!("unknown MCP tool '{other}'"),
    }
}

/// Run the MCP server over newline-delimited JSON-RPC on `stdin`/`stdout`.
pub async fn run_mcp_stdio(defaults: &ProjectDefaults) -> Result<()> {
    let stdin = io::stdin();
    let stdout = io::stdout();
    let reader = BufReader::new(stdin.lock());
    let mut writer = io::BufWriter::new(stdout.lock());

    for line_res in reader.lines() {
        let line = line_res?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let msg: Value = serde_json::from_str(trimmed)?;
        if let Some(resp) = handle_mcp_request(&msg, defaults).await {
            writeln!(writer, "{}", serde_json::to_string(&resp)?)?;
            writer.flush()?;
        }
    }
    Ok(())
}
