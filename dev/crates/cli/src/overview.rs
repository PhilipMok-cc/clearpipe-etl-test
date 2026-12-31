//! `clearpipe overview`: what is in a file, or in a source of a pipeline, as the pages show it.

use std::path::Path;

use anyhow::{bail, Context, Result};
use engine::{EngineConfig, Overview};
use ir::{resolve_params, PipelineIR, ProjectDefaults};

/// Print the overview, for people or as JSON.
pub fn print(o: &Overview, of: &str, json: bool) -> Result<()> {
    if json {
        println!("{}", serde_json::to_string_pretty(o)?);
        return Ok(());
    }
    println!("=== {of} ===");
    match o.whole {
        true => println!("{} rows, {} columns", o.rows, o.columns.len()),
        false => println!("ONLY THE FIRST {} ROWS were looked at, {} columns; what follows says nothing about the rest", o.rows, o.columns.len()),
    }
    for n in &o.notes {
        println!("! {n}");
    }
    println!("\n| column | type | empty | different values | from | to |\n| --- | --- | --- | --- | --- | --- |");
    for c in &o.columns {
        let (from, to) = c.range.as_ref().map_or(("", ""), |(a, b)| (a, b));
        let empty = if o.rows == 0 { 0.0 } else { c.empty as f64 * 100.0 / o.rows as f64 };
        let covered = if c.covered { " (personal data, covered)" } else { "" };
        println!("| {} | {}{covered} | {} ({empty:.1}%) | {} | {from} | {to} |", c.name.replace('|', "\\|"), c.kind, c.empty, c.distinct);
    }
    for (title, some) in [("To look at", o.columns.iter().any(|c| !c.notes.is_empty())), ("Most frequent values", o.columns.iter().any(|c| c.kind == "text" && !c.values.is_empty()))] {
        if !some {
            continue;
        }
        println!("\n{title}:");
        for c in &o.columns {
            match title {
                "To look at" => c.notes.iter().for_each(|n| println!("- {}: {n}", c.name)),
                _ if c.kind == "text" && !c.values.is_empty() => {
                    let list: Vec<String> = c.values.iter().map(|(v, n)| format!("{v:?} ({n})")).collect();
                    println!("- {}: {}", c.name, list.join(", "));
                }
                _ => {}
            }
        }
    }
    let checks: Vec<_> = o.columns.iter().flat_map(|c| c.checks.iter().map(move |k| (c, k))).collect();
    if !checks.is_empty() {
        println!("\nChecks to consider; ask whoever knows the data, nothing was added:");
        for (c, k) in checks {
            let rule = if k.unique { format!("count(distinct {0}) = count({0})", k.rule) } else { k.rule.clone() };
            let now = match k.fails {
                0 => "every row that was read meets it".to_string(),
                n if k.unique => format!("now {n} rows too many"),
                n => format!("now {n} rows do not"),
            };
            println!("- {}: {rule}   ({now})", c.name);
        }
    }
    Ok(())
}

/// Of a data file, by its place from the project's folder.
pub async fn of_file(root: &Path, defaults: &ProjectDefaults, file: &Path, sheet: Option<&str>, most: u64) -> Result<(String, Overview)> {
    let (own, project) = (file.canonicalize().with_context(|| format!("cannot find '{}'", file.display()))?, root.canonicalize()?);
    // Without its folder a file elsewhere would have to be copied first; reading it changes nothing.
    let (root, uri) = match own.strip_prefix(&project) {
        Ok(p) => (project.as_path(), p),
        Err(_) => (own.parent().context("no folder")?, own.file_name().map(Path::new).context("no name")?),
    };
    let uri = uri.to_string_lossy().replace('\\', "/");
    let (named, o) = ui::overview::of_path(root, defaults, &uri, sheet, most).await?;
    Ok((named.map_or(uri.clone(), |s| format!("{uri}, sheet {s}")), o))
}

/// Of a source of a pipeline: the only one when none is named.
pub async fn of_node(root: &Path, p: &PipelineIR, node: Option<&str>, env: &str, params: &std::collections::HashMap<String, String>, most: u64) -> Result<(String, Overview)> {
    let all: Vec<&str> = p.topo_order.iter().filter(|id| p.stages[*id].kind.is_source()).map(String::as_str).collect();
    let id = match (node, &all[..]) {
        (Some(n), _) => n,
        (None, [one]) => one,
        (None, _) => bail!("say which source to look at: {}", all.join(", ")),
    };
    let resolved = engine::with_remembered(p, resolve_params(root, &p.param_sets, &p.params, env, params, None)?)?;
    let o = engine::source_overview(p, &resolved, &EngineConfig::default(), id, most).await?;
    Ok((format!("{} {id}", p.id), o))
}
