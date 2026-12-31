//! `clearpipe dictionary`: the data dictionary of the project, as Markdown and as an Excel workbook.

use std::collections::BTreeMap;
use std::fmt::Write;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use connectors::excel::{write_text_book, TextSheet};
use engine::RunRecord;
use ir::dictionary::{Asset, At, Dictionary, Entry, Input, Origin, Output, Personal};
use ir::ProjectDefaults;

pub async fn run(out: Option<PathBuf>, env: &str, root: &Path, defaults: &ProjectDefaults) -> Result<()> {
    let engine::dictionary::Found { dictionary: found, records, untyped } = engine::dictionary::find(root, env, defaults).await?;
    for (id, why) in untyped {
        eprintln!("{id}: some types are left out: {why}");
    }

    let dir = out.unwrap_or_else(|| root.to_path_buf());
    fs::create_dir_all(&dir).with_context(|| format!("cannot make the folder '{}'", dir.display()))?;
    let (md, xlsx) = (dir.join("data_dictionary.md"), dir.join("data_dictionary.xlsx"));
    fs::write(&md, markdown(&found)).with_context(|| format!("cannot write '{}'", md.display()))?;
    write_text_book(&xlsx, &sheets(&found, &records)).with_context(|| format!("cannot write '{}'; close it if it is open in Excel", xlsx.display()))?;

    let (ends, stops) = split(&found);
    let columns: usize = ends.iter().map(|o| o.columns.len()).sum();
    println!("{} tables and files with {columns} columns, {} datasets, {} sources", ends.len(), stops.len(), found.inputs.len());
    let open = ends.iter().map(|o| o.open.len() + o.columns.iter().filter(|c| !c.unclear.is_empty()).count()).sum::<usize>() + found.unclear.len();
    if open > 0 {
        println!("{open} things cannot be told from the pipelines; they are marked 'unclear' with the reason");
    }
    println!("{}\n{}", md.display(), xlsx.display());
    Ok(())
}

/// The tables and files that leave the project, and the datasets in between.
fn split(d: &Dictionary) -> (Vec<&Output>, Vec<&Output>) {
    d.outputs.iter().partition(|o| !matches!(o.asset, Asset::Dataset(_)))
}

fn label(a: &Asset) -> String {
    match a.connection() {
        Some(c) => format!("{} ({}, connection {c})", a.name(), a.kind()),
        None => format!("{} ({})", a.name(), a.kind()),
    }
}

fn nodes(all: &[At]) -> String {
    let all: Vec<String> = all.iter().map(|a| format!("{} ({})", a.pipeline, a.node)).collect();
    if all.is_empty() { "-".to_string() } else { all.join(", ") }
}

fn origin(o: &Origin) -> String {
    format!("{}: {}", o.asset.name(), o.column)
}

/// One line for each table or file, with its columns.
fn grouped<'a>(all: impl Iterator<Item = (&'a Asset, &'a str)>) -> Vec<String> {
    let mut places: BTreeMap<&Asset, Vec<&str>> = BTreeMap::new();
    for (asset, column) in all {
        places.entry(asset).or_default().push(column);
    }
    places.iter().map(|(a, columns)| format!("{}: {}", a.name(), columns.join(", "))).collect()
}

fn comes_from(c: &Entry) -> String {
    let mut all = grouped(c.origins.iter().map(|o| (&o.asset, o.column.as_str())));
    all.extend(c.unclear.iter().map(|u| format!("unclear: {u}")));
    if all.is_empty() { "made by the pipeline".to_string() } else { all.join("\n") }
}

/// In the order in which it happens.
fn how(c: &Entry) -> String {
    c.steps.iter().rev().map(|(_, s)| s.as_str()).collect::<Vec<_>>().join("\n")
}

fn personal(p: Personal) -> &'static str {
    match p {
        Personal::No => "",
        Personal::Masked => "masked",
        Personal::Yes => "yes",
    }
}

/// Text inside a cell of a Markdown table.
fn cell(s: &str) -> String {
    s.replace('\\', "\\\\").replace('|', "\\|").replace('<', "&lt;").replace('\r', "").replace('\n', "<br>")
}

fn table(out: &mut String, heads: &[&str], rows: impl Iterator<Item = Vec<String>>) {
    let _ = writeln!(out, "| {} |\n|{}", heads.join(" | "), " --- |".repeat(heads.len()));
    for r in rows {
        let _ = writeln!(out, "| {} |", r.iter().map(|c| cell(c)).collect::<Vec<_>>().join(" | "));
    }
    out.push('\n');
}

/// Which outputs each source column ends up in.
fn used_in(d: &Dictionary) -> BTreeMap<&Origin, Vec<(&Output, &Entry)>> {
    let mut out: BTreeMap<&Origin, Vec<(&Output, &Entry)>> = BTreeMap::new();
    for o in split(d).0 {
        for c in &o.columns {
            for from in &c.origins {
                out.entry(from).or_default().push((o, c));
            }
        }
    }
    out
}

fn markdown(d: &Dictionary) -> String {
    let mut out = "# Data dictionary\n\nMade by `clearpipe dictionary` from the pipelines of this project. Do not edit it: change the pipelines and run the command again.\n\n".to_string();
    let (ends, stops) = split(d);
    let describe = |out: &mut String, all: &[&Output]| {
        for o in all {
            let _ = writeln!(out, "### {}\n\nWritten by {}. Read by {}.\n", label(&o.asset), nodes(&o.writers), nodes(&o.readers));
            for u in &o.open {
                let _ = writeln!(out, "- unclear: {u}");
            }
            if !o.open.is_empty() {
                out.push('\n');
            }
            if !o.columns.is_empty() {
                let row = |c: &Entry| vec![c.name.clone(), c.kind.clone(), c.note.clone(), comes_from(c), how(c), personal(c.personal).to_string()];
                table(out, &["Column", "Type", "Description", "Comes from", "How", "PII"], o.columns.iter().map(row));
            }
        }
    };
    out.push_str("## Tables and files\n\n");
    describe(&mut out, &ends);
    out.push_str("## Sources\n\n");
    let uses = used_in(d);
    for Input { asset, readers, columns } in &d.inputs {
        let _ = writeln!(out, "### {}\n\nRead by {}.\n", label(asset), nodes(readers));
        if columns.is_empty() {
            continue;
        }
        let row = |c: &Entry| {
            let o = Origin { asset: asset.clone(), column: c.name.clone() };
            let used = uses.iter().filter(|(k, _)| k.asset == o.asset && k.column.eq_ignore_ascii_case(&o.column)).flat_map(|(_, v)| v);
            let used = grouped(used.map(|(o, c)| (&o.asset, c.name.as_str())));
            vec![c.name.clone(), c.kind.clone(), c.note.clone(), used.join("\n"), personal(c.personal).to_string()]
        };
        table(&mut out, &["Column", "Type", "Description", "Used in", "PII"], columns.iter().map(row));
    }
    if !stops.is_empty() {
        out.push_str("## Datasets between pipelines\n\n");
        describe(&mut out, &stops);
    }
    if !d.unclear.is_empty() {
        out.push_str("## What cannot be told\n\n");
        table(&mut out, &["Pipeline", "Node", "Why"], d.unclear.iter().map(|(a, why)| vec![a.pipeline.clone(), a.node.clone(), why.clone()]));
    }
    out.truncate(out.trim_end().len());
    out.push('\n');
    out
}

fn sheets(d: &Dictionary, records: &[RunRecord]) -> Vec<TextSheet> {
    let (ends, stops) = split(d);
    let place = |a: &Asset| vec![a.name().to_string(), a.kind().to_string(), a.connection().unwrap_or_default().to_string()];
    let columns = |all: &[&Output]| -> Vec<Vec<String>> {
        let mut rows = Vec::new();
        for o in all {
            for c in &o.columns {
                let via: Vec<String> = c.via.iter().rev().map(origin).collect();
                let more = [c.name.clone(), c.kind.clone(), c.note.clone(), comes_from(c), how(c), via.join("\n"), personal(c.personal).to_string(), nodes(&o.writers), nodes(&o.readers)];
                rows.push(place(&o.asset).into_iter().chain(more).collect());
            }
            for u in &o.open {
                let more = ["", "", "", &format!("unclear: {u}"), "", "", "", &nodes(&o.writers), &nodes(&o.readers)];
                rows.push(place(&o.asset).into_iter().chain(more.map(String::from)).collect());
            }
        }
        rows
    };
    let heads = || {
        vec![
            ("Name", 34.0), ("Kind", 9.0), ("Connection", 13.0), ("Column", 24.0), ("Type", 16.0), ("Description", 30.0), ("Comes from", 44.0),
            ("How", 50.0), ("Passes through", 40.0), ("PII", 9.0), ("Written by", 28.0), ("Read by", 28.0),
        ]
    };
    let mut sources = Vec::new();
    for i in &d.inputs {
        let row = |c: &Entry| [c.name.clone(), c.kind.clone(), c.note.clone(), personal(c.personal).to_string(), nodes(&i.readers)];
        let empty = Entry::default();
        let all: Vec<&Entry> = if i.columns.is_empty() { vec![&empty] } else { i.columns.iter().collect() };
        sources.extend(all.into_iter().map(|c| place(&i.asset).into_iter().chain(row(c)).collect::<Vec<_>>()));
    }
    let mut impact = Vec::new();
    for (from, to) in used_in(d) {
        for (o, c) in to {
            impact.push(vec![from.asset.name().to_string(), from.column.clone(), o.asset.name().to_string(), c.name.clone(), how(c), personal(c.personal).to_string()]);
        }
    }
    let mut runs = Vec::new();
    for r in records {
        for (what, all) in [("read", &r.read), ("written", &r.written)] {
            for u in all {
                let rows = u.rows.map(|n| n.to_string()).unwrap_or_default();
                let name = if u.files.is_empty() { u.name.clone() } else { format!("{}\n{}", u.name, u.files.join("\n")) };
                runs.push(vec![r.pipeline.clone(), r.run_id.clone(), r.finished_at.clone(), what.to_string(), u.node.clone(), u.kind.clone(), u.connection.clone().unwrap_or_default(), name, rows]);
            }
        }
    }
    let unclear = d.unclear.iter().map(|(a, why)| vec![a.pipeline.clone(), a.node.clone(), why.clone()]).collect();
    vec![
        TextSheet { name: "Tables and files", columns: heads(), rows: columns(&ends) },
        TextSheet {
            name: "Sources",
            columns: vec![("Name", 34.0), ("Kind", 9.0), ("Connection", 13.0), ("Column", 24.0), ("Type", 16.0), ("Description", 30.0), ("PII", 9.0), ("Read by", 34.0)],
            rows: sources,
        },
        TextSheet {
            name: "Where used",
            columns: vec![("Source", 34.0), ("Source column", 24.0), ("Goes to", 34.0), ("Column", 24.0), ("How", 50.0), ("PII", 9.0)],
            rows: impact,
        },
        TextSheet { name: "Datasets", columns: heads(), rows: columns(&stops) },
        TextSheet { name: "Unclear", columns: vec![("Pipeline", 28.0), ("Node", 24.0), ("Why", 90.0)], rows: unclear },
        TextSheet {
            name: "Last runs",
            columns: vec![("Pipeline", 28.0), ("Run", 28.0), ("Finished (UTC)", 22.0), ("", 9.0), ("Node", 20.0), ("Kind", 9.0), ("Connection", 13.0), ("File or table", 70.0), ("Rows", 12.0)],
            rows: runs,
        },
    ]
}
