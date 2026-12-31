//! Checks that a person takes from an overview, put into the rules of the dataset or the table, so
//! that every pipeline that reads it follows them.

use std::fs;
use std::path::Path;

use anyhow::{bail, Context, Result};
use ir::dictionary::Asset;
use ir::rules::{rules_for, Rules};
use ir::{compile_pipeline, ProjectDefaults};
use pipemd::{parse_format_md, BlockKind, PipeDocument, TableAnchorKind};

use crate::overview::Check;
use crate::source::{render, write, Table};

/// A table to fill in on the page of the file.
pub const NO_COLUMNS: &str = "\n#### Columns\n\n| column | clean | check | note |\n| --- | --- | --- | --- |\n";

/// The file is made when there is none.
pub fn add(root: &Path, defaults: &ProjectDefaults, doc: &PipeDocument, source: &str, checks: &[Check]) -> Result<()> {
    if checks.is_empty() {
        bail!("no check was chosen");
    }
    let ir = compile_pipeline(doc, defaults)?;
    let node = ir.stages.get(source).with_context(|| format!("there is no node '{source}'"))?;
    let asset = Asset::of(node).filter(|a| !matches!(a, Asset::File { .. })).context("only a dataset or a table has rules that every pipeline follows")?;
    let own = rules_for(&asset, defaults).map_err(anyhow::Error::msg)?;
    let (path, text) = match own {
        Some(r) => (r.path.clone(), fs::read_to_string(root.join(&r.path))?),
        None => new(root, &asset),
    };
    let text = with(&text, checks)?;
    // Nothing is written that could not be read afterwards.
    Rules::parse(&text, &path, defaults)?;
    fs::create_dir_all(root.join("formats"))?;
    write(&root.join(&path), &text)
}

fn new(root: &Path, asset: &Asset) -> (String, String) {
    let (title, of) = match asset {
        Asset::Table { connection, .. } => ([asset.name(), connection].join(", "), format!("connection = {}\ntable = {}\n", toml_edit::Value::from(connection.as_str()), toml_edit::Value::from(asset.name()))),
        _ => (asset.name().to_string(), format!("dataset = \"{}\"\n", asset.name())),
    };
    let stem: String = asset.name().chars().map(|c| if c.is_ascii_alphanumeric() { c } else { '_' }).collect();
    let path = (1..).map(|n| if n == 1 { format!("formats/{stem}.format.md") } else { format!("formats/{stem}_{n}.format.md") }).find(|p| !root.join(p).exists()).expect("a free name");
    (path, format!("# Rules for {title}\n\n~~~~toml format\n{of}~~~~\n{NO_COLUMNS}"))
}

/// Both must hold; an `or` in one of them must not reach the other.
fn both(a: &str, b: &str) -> String {
    let own = |t: &str| if t.to_ascii_lowercase().split(|c: char| !c.is_ascii_alphanumeric() && c != '_').any(|w| w == "or") { format!("({t})") } else { t.to_string() };
    [own(a), own(b)].join(" and ")
}

fn with(text: &str, checks: &[Check]) -> Result<String> {
    let doc = parse_format_md(text)?;
    let mut text = text.to_string();
    let whole: Vec<String> = checks.iter().filter(|c| c.unique).map(|c| format!("count(distinct {0}) = count({0})", c.rule)).collect();
    if !whole.is_empty() {
        let set = doc.blocks_of_kind(BlockKind::Format).next().context("the settings are missing")?;
        let mut all = match set.doc.get("check").and_then(|c| c.as_value()) {
            Some(toml_edit::Value::Array(a)) => a.clone(),
            // What stands after it on its line would end up inside the list.
            Some(one) => toml_edit::Array::from_iter([one.clone().decorated("", "")]),
            None => toml_edit::Array::new(),
        };
        for w in whole {
            if !all.iter().any(|x| x.as_str() == Some(w.as_str())) {
                all.push(w);
            }
        }
        text = doc.patch_block_settings(BlockKind::Format, vec![("check".to_string(), Some(toml_edit::value(all)))])?;
    }
    let mut rows = checks.iter().filter(|c| !c.unique).peekable();
    if rows.peek().is_none() {
        return Ok(text);
    }
    let was = doc.tables.first();
    let mut t = match was {
        Some(t) => Table { name: t.key.clone(), headers: t.table.headers.clone(), rows: t.table.rows.clone() },
        None => Table { name: String::new(), headers: ["column", "clean", "check", "note"].map(String::from).to_vec(), rows: Vec::new() },
    };
    let at = |t: &mut Table, head: &str| {
        t.headers.iter().position(|h| h == head).unwrap_or_else(|| {
            t.headers.push(head.to_string());
            t.rows.iter_mut().for_each(|r| r.push(Some(String::new())));
            t.headers.len() - 1
        })
    };
    let (name, check) = (at(&mut t, "column"), at(&mut t, "check"));
    for c in rows {
        let n = t.rows.iter().position(|r| r[name].as_deref().is_some_and(|x| x.trim().eq_ignore_ascii_case(&c.column))).unwrap_or_else(|| {
            let mut row = vec![Some(String::new()); t.headers.len()];
            row[name] = Some(c.column.clone());
            t.rows.push(row);
            t.rows.len() - 1
        });
        let own = t.rows[n][check].clone().unwrap_or_default();
        if !own.contains(&c.rule) {
            t.rows[n][check] = Some(if own.trim().is_empty() { c.rule.clone() } else { both(own.trim(), &c.rule) });
        }
    }
    match was {
        Some(_) => Ok(parse_format_md(&text)?.patch_table(TableAnchorKind::Columns, &t.name, &render(&t))?),
        None => Ok(format!("{}\n\n#### Columns\n\n{}", text.trim_end(), render(&t))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(column: &str, rule: &str, unique: bool) -> Check {
        serde_json::from_value(serde_json::json!({ "column": column, "rule": rule, "unique": unique })).unwrap()
    }

    #[test]
    fn checks_join_what_is_there() {
        let made = with("# R\n\n~~~~toml format\ndataset = \"a.b\"\n~~~~\n", &[check("id", "id", true), check("tier", "tier in ('A', 'B')", false)]).unwrap();
        assert!(made.contains("check = [\"count(distinct id) = count(id)\"]") && made.contains("| tier |  | tier in ('A', 'B') |  |"), "{made}");
        // The same again changes nothing.
        assert_eq!(with(&made, &[check("id", "id", true), check("TIER", "tier in ('A', 'B')", false)]).unwrap().trim(), made.trim());
        let more = with("~~~~toml format\ndataset = \"a.b\"\ncheck = \"count(*) > 1\" # why\n~~~~\n\n#### Columns\n\n| column | check |\n|---|---|\n| a | a > 0 or b = 1 |\n", &[check("a", "a < 9", false), check("c", "c", true)]).unwrap();
        assert!(more.contains("| a | (a > 0 or b = 1) and a < 9 |") && more.contains("\"count(*) > 1\", \"count(distinct c) = count(c)\"]"), "{more}");
    }
}
