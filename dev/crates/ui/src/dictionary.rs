//! The data dictionary for its page: every table, file and dataset, and where its columns come from.

use std::path::Path;

use anyhow::Result;
use ir::dictionary::{Asset, At, Entry, Origin, Personal};
use ir::ProjectDefaults;
use serde_json::{json, Value};

pub async fn find(root: &Path, env: &str, defaults: &ProjectDefaults) -> Result<Value> {
    let d = engine::dictionary::find(root, env, defaults).await?.dictionary;
    let outputs = d.outputs.iter().map(|o| {
        let columns: Vec<Value> = o.columns.iter().map(column).collect();
        json!({ "asset": asset(&o.asset), "writers": places(&o.writers), "readers": places(&o.readers), "columns": columns, "open": o.open })
    });
    let inputs = d.inputs.iter().map(|i| {
        let columns: Vec<Value> = i.columns.iter().map(column).collect();
        json!({ "asset": asset(&i.asset), "writers": [], "readers": places(&i.readers), "columns": columns, "open": [] })
    });
    let unclear = d.unclear.iter().map(|(at, why)| json!({ "at": place(at), "why": why }));
    Ok(json!({ "outputs": outputs.collect::<Vec<_>>(), "inputs": inputs.collect::<Vec<_>>(), "unclear": unclear.collect::<Vec<_>>() }))
}

fn asset(a: &Asset) -> Value {
    json!({ "kind": a.kind(), "connection": a.connection(), "name": a.name() })
}

fn place(a: &At) -> Value {
    json!({ "pipeline": a.pipeline, "node": a.node })
}

fn places(all: &[At]) -> Vec<Value> {
    all.iter().map(place).collect()
}

fn origin(o: &Origin) -> Value {
    json!({ "asset": asset(&o.asset), "column": o.column })
}

fn column(c: &Entry) -> Value {
    // Formulas in the order in which they are applied.
    let how: Vec<Value> = c.steps.iter().rev().map(|(at, s)| json!({ "at": place(at), "text": s })).collect();
    let personal = match c.personal {
        Personal::No => "",
        Personal::Masked => "masked",
        Personal::Yes => "yes",
    };
    json!({
        "name": c.name, "type": c.kind, "note": c.note, "from": c.origins.iter().map(origin).collect::<Vec<_>>(),
        "how": how, "personal": personal, "unclear": c.unclear,
    })
}
