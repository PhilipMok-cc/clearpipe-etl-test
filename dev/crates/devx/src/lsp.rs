use std::io::{self, BufRead, BufReader, Read, Write};

use anyhow::Result;
use pipemd::parse_pipe_md;
use ir::{compile_pipeline, lint_pipeline, LintSeverity, ProjectDefaults};
use serde_json::{json, Value};

/// Handle a single LSP JSON-RPC request/notification and return optional outbound messages.
pub fn handle_lsp_message(msg: &Value, defaults: &ProjectDefaults) -> Vec<Value> {
    let method = msg.get("method").and_then(|v| v.as_str()).unwrap_or("");
    let id = msg.get("id").cloned();

    match method {
        "initialize" => vec![json!({
            "jsonrpc": "2.0",
            "id": id.unwrap_or(Value::Null),
            "result": {
                "capabilities": {
                    "textDocumentSync": 1
                },
                "serverInfo": {
                    "name": "clearpipe-lsp",
                    "version": env!("CARGO_PKG_VERSION")
                }
            }
        })],
        "initialized" | "exit" => Vec::new(),
        "shutdown" => vec![json!({
            "jsonrpc": "2.0",
            "id": id.unwrap_or(Value::Null),
            "result": Value::Null
        })],
        "textDocument/didOpen" => {
            if let (Some(uri), Some(text)) = (
                msg.pointer("/params/textDocument/uri").and_then(|v| v.as_str()),
                msg.pointer("/params/textDocument/text").and_then(|v| v.as_str()),
            ) {
                vec![build_diagnostics_notification(uri, text, defaults)]
            } else {
                Vec::new()
            }
        }
        "textDocument/didChange" => {
            if let (Some(uri), Some(text)) = (
                msg.pointer("/params/textDocument/uri").and_then(|v| v.as_str()),
                msg.pointer("/params/contentChanges/0/text").and_then(|v| v.as_str()),
            ) {
                vec![build_diagnostics_notification(uri, text, defaults)]
            } else {
                Vec::new()
            }
        }
        _ => {
            if let Some(req_id) = id {
                vec![json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": Value::Null
                })]
            } else {
                Vec::new()
            }
        }
    }
}

fn build_diagnostics_notification(uri: &str, text: &str, defaults: &ProjectDefaults) -> Value {
    let mut diags: Vec<Value> = Vec::new();
    match parse_pipe_md(text) {
        Err(e) => {
            diags.push(json!({
                "range": { "start": { "line": 0, "character": 0 }, "end": { "line": 0, "character": 1 } },
                "severity": 1,
                "source": "clearpipe",
                "code": "FS-PARSE",
                "message": e.to_string()
            }));
        }
        Ok(doc) => match compile_pipeline(&doc, defaults) {
            Err(e) => {
                diags.push(json!({
                    "range": { "start": { "line": 0, "character": 0 }, "end": { "line": 0, "character": 1 } },
                    "severity": 1,
                    "source": "clearpipe",
                    "code": "FS-COMPILE",
                    "message": e.to_string()
                }));
            }
            Ok(ir) => {
                for d in lint_pipeline(&ir) {
                    let sev = match d.severity {
                        LintSeverity::Error => 1,
                        LintSeverity::Warning => 2,
                    };
                    diags.push(json!({
                        "range": { "start": { "line": 0, "character": 0 }, "end": { "line": 0, "character": 1 } },
                        "severity": sev,
                        "source": "clearpipe-lint",
                        "code": d.code,
                        "message": format!("[{}] {} ({})", d.stage, d.message, d.suggestion)
                    }));
                }
            }
        },
    }

    json!({
        "jsonrpc": "2.0",
        "method": "textDocument/publishDiagnostics",
        "params": {
            "uri": uri,
            "diagnostics": diags
        }
    })
}

/// Run the LSP server over `stdin`/`stdout` using standard `Content-Length` framing.
pub fn run_lsp_stdio(defaults: &ProjectDefaults) -> Result<()> {
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut reader = BufReader::new(stdin.lock());
    let mut writer = io::BufWriter::new(stdout.lock());

    loop {
        let mut content_length: Option<usize> = None;
        let mut line = String::new();
        loop {
            line.clear();
            let n = reader.read_line(&mut line)?;
            if n == 0 {
                return Ok(());
            }
            let trimmed = line.trim();
            if trimmed.is_empty() {
                break;
            }
            if let Some(rest) = trimmed.strip_prefix("Content-Length:") {
                content_length = rest.trim().parse::<usize>().ok();
            }
        }
        let Some(len) = content_length else {
            continue;
        };
        let mut body = vec![0u8; len];
        reader.read_exact(&mut body)?;
        let msg: Value = serde_json::from_slice(&body)?;
        let is_exit = msg.get("method").and_then(|v| v.as_str()) == Some("exit");

        for out in handle_lsp_message(&msg, defaults) {
            let payload = serde_json::to_vec(&out)?;
            write!(writer, "Content-Length: {}\r\n\r\n", payload.len())?;
            writer.write_all(&payload)?;
            writer.flush()?;
        }

        if is_exit {
            return Ok(());
        }
    }
}
