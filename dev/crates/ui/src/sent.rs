//! Rows that `sink.file` with `body` sent to other systems and that need a person.

use std::collections::HashSet;

use accounts::Account;
use anyhow::Result;
use engine::{list_sent, sent_from, settle_sent, Personal, SentAs, SentRow};
use ir::{analyze_pii_lineage, compile_pipeline};
use scheduler::project::Project;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::access::Sight;

/// Rows of one kind to show for one service.
const ROWS: usize = 100;

#[derive(Deserialize)]
pub struct Settle {
    name: String,
    number: String,
}

/// The services with rows that may not have arrived, or that were refused.
pub fn list(project: &Project, sight: Sight) -> Result<Value> {
    let mut all = list_sent(&ir::state_dir(&project.root, &project.settings.env)?)?;
    all.retain(|s| !s.unknown.is_empty() || !s.refused.is_empty());
    if all.is_empty() {
        return Ok(json!({ "services": [] }));
    }
    let from = pipelines(project);
    let services: Vec<Value> = all
        .iter()
        .map(|s| {
            let of: Vec<&Sender> = from.iter().filter(|f| f.name == s.name).collect();
            // When no pipeline sends there any more, nothing says what the key is.
            let personal = sight.personal != Personal::Plain && (of.is_empty() || of.iter().any(|f| f.personal));
            let rows = |r: &[SentRow]| -> Vec<Value> {
                let one = |r: &SentRow| json!({ "number": r.number, "key": (!personal).then_some(&r.key), "at": r.at, "message": r.why });
                r.iter().take(ROWS).map(one).collect()
            };
            let pipelines: HashSet<&String> = of.iter().map(|f| &f.file).collect();
            json!({
                "name": s.name, "connection": s.service.connection, "uri": s.service.uri, "pipelines": pipelines, "busy": s.busy,
                "unknown": rows(&s.unknown), "unknown_count": s.unknown.len(), "refused": rows(&s.refused), "refused_count": s.refused.len(),
            })
        })
        .collect();
    Ok(json!({ "services": services, "timezone": project.defaults.timezone }))
}

/// The page names a row by its number, so that no value travels.
pub fn settle(project: &Project, r: Settle, arrived: bool, me: Option<&Account>) -> Result<Value> {
    let by = me.map_or("", |m| m.name.as_str());
    settle_sent(&ir::state_dir(&project.root, &project.settings.env)?, &r.name, SentAs::Number(&r.number), arrived, by)?;
    Ok(json!({ "ok": true }))
}

struct Sender {
    /// In the folder `pipelines`.
    file: String,
    name: String,
    /// The key has personal data.
    personal: bool,
}

fn pipelines(project: &Project) -> Vec<Sender> {
    ir::dataset::remember(|| senders(project))
}

fn senders(project: &Project) -> Vec<Sender> {
    let mut out = Vec::new();
    for e in std::fs::read_dir(project.design.join("pipelines")).into_iter().flatten().flatten() {
        let Some(file) = e.file_name().to_str().filter(|n| n.ends_with(".pipe.md")).map(String::from) else { continue };
        let Some(ir) = std::fs::read_to_string(e.path()).ok().and_then(|t| pipemd::parse_pipe_md(&t).ok()).and_then(|d| compile_pipeline(&d, &project.defaults).ok()) else { continue };
        let to = sent_from(&ir);
        if to.is_empty() {
            continue;
        }
        let pii = analyze_pii_lineage(&ir);
        for (name, node, input) in to {
            let covered = pii.columns_for(&input);
            let keys = match &ir.stages[node.as_str()].kind {
                ir::StageKind::SinkCall { keys, .. } => keys.as_slice(),
                _ => &[],
            };
            out.push(Sender { file: file.clone(), name, personal: keys.iter().any(|k| covered.contains(k)) });
        }
    }
    out
}
