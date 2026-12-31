//! The overview of what is in a file or in a source of a pipeline, and the checks that a person
//! takes from it. Nothing is added that was not chosen.

use std::collections::HashMap;
use std::fs;
use std::path::Path;

use anyhow::{bail, Context, Result};
use engine::{source_overview, EngineConfig, Overview, Personal, OVERVIEW_ROWS};
use ir::{compile_pipeline, resolve_params, ProjectDefaults};
use pipemd::parse_pipe_md;
use serde::Deserialize;

use crate::access::Sight;
use crate::source::{drafted, New};

#[derive(Debug, Clone, Deserialize)]
pub struct Check {
    /// The sheet of an Excel file that it is about.
    #[serde(default)]
    pub sheet: String,
    pub column: String,
    /// A condition for every row; for `unique`, the column as it is written in SQL.
    pub rule: String,
    #[serde(default)]
    pub unique: bool,
}

/// The file as a pipeline drafted from it would read it, one overview for each table.
pub async fn of_file(root: &Path, defaults: &ProjectDefaults, mut r: New, most: u64) -> Result<Vec<Overview>> {
    r.look = true;
    let d = drafted(root, "overview", "Overview", &r)?;
    // Only the program itself reads the format, so it does not go into the project.
    let temp = tempfile::tempdir()?;
    for (at, text) in &d.made {
        let own = temp.path().join(at);
        fs::create_dir_all(own.parent().context("no folder")?)?;
        fs::write(&own, text)?;
    }
    let defaults = ProjectDefaults { root: temp.path().to_path_buf(), ..defaults.clone() };
    let ir = compile_pipeline(&parse_pipe_md(&d.text)?, &defaults)?;
    let resolved = resolve_params(root, &ir.param_sets, &ir.params, "dev", &HashMap::new(), None)?;
    // It is the file of whoever asks, and nothing says yet what is personal in it.
    let cfg = EngineConfig { personal: Personal::Plain, ..EngineConfig::default() };
    let mut out = Vec::new();
    for id in &d.reads {
        out.push(Box::pin(source_overview(&ir, &resolved, &cfg, id, most)).await?);
    }
    Ok(out)
}

/// Rows of a database that are looked at before there is a pipeline: enough to see what its columns
/// hold, and no burden for a database that others use.
const FIRST_ROWS: u64 = 100;

/// What a pipeline drafted from this table or SELECT would read. Nobody has said yet what is personal
/// in it, so it is the same as a look at the data of a new step.
pub async fn of_table(project: &scheduler::Project, defaults: &ProjectDefaults, body: &[u8], sight: Sight) -> Result<Overview> {
    #[derive(Deserialize)]
    struct Ask {
        id: String,
        #[serde(default)]
        table: String,
        #[serde(default)]
        sql: String,
        #[serde(default)]
        condition: String,
        #[serde(default)]
        all: bool,
    }
    let Ask { id, table, sql, condition, all } = serde_json::from_slice(body).context("invalid JSON")?;
    let env = &project.settings.env;
    // One more, to know whether there are more.
    let asked = New::of_database(id, table, sql, condition, (!all).then_some(FIRST_ROWS + 1)).with_database(&project.root, env)?;
    let d = drafted(&project.root, "overview", "Overview", &asked)?;
    let ir = compile_pipeline(&parse_pipe_md(&d.text)?, defaults)?;
    let resolved = resolve_params(&project.root, &ir.param_sets, &ir.params, env, &HashMap::new(), None)?;
    let cfg = EngineConfig { personal: sight.personal, ..EngineConfig::default() };
    let most = if all { OVERVIEW_ROWS } else { FIRST_ROWS };
    sight.words(Box::pin(source_overview(&ir, &resolved, &cfg, &d.reads[0], most)).await)
}

/// The same for a file by its place in the project, for the command. Of an Excel file, one sheet;
/// the first with a table when none is named.
pub async fn of_path(root: &Path, defaults: &ProjectDefaults, uri: &str, sheet: Option<&str>, most: u64) -> Result<(Option<String>, Overview)> {
    let mut r = New::reading(uri);
    let mut named = None;
    if crate::given::is_book(uri) {
        let all = connectors::look_at_sheets(&crate::given::file_of(root, uri)?, &[])?;
        let tables = all.iter().filter_map(|s| {
            let (top, left, turned) = devx::sheet_draft::both(s);
            (top.is_some() || left.is_some()).then(|| (s.name.trim().to_string(), turned))
        });
        let tables: Vec<_> = tables.collect();
        let names = || tables.iter().map(|t| t.0.as_str()).collect::<Vec<_>>().join(", ");
        let (name, left) = match sheet {
            Some(n) => tables.iter().find(|t| t.0 == n.trim()).with_context(|| format!("there is no sheet '{n}' with a table; the file has: {}", names()))?,
            None => tables.first().with_context(|| format!("no sheet of '{uri}' has a table"))?,
        };
        r = r.with_sheet(name, *left);
        named = Some(name.clone());
    } else if sheet.is_some() {
        bail!("'{uri}' has no sheets");
    }
    Ok((named, of_file(root, defaults, r, most).await?.remove(0)))
}

/// The rows of a source that is in a pipeline already.
pub async fn of_source(root: &Path, defaults: &ProjectDefaults, file: &Path, target: &str, env: &str, params: HashMap<String, String>, sight: Sight) -> Result<Overview> {
    let ir = compile_pipeline(&parse_pipe_md(&fs::read_to_string(file)?)?, defaults)?;
    let params = crate::server::known_params(&ir, params);
    sight.may_peek(&ir, &params)?;
    let resolved = engine::with_remembered(&ir, resolve_params(root, &ir.param_sets, &ir.params, env, &params, None)?)?;
    let cfg = EngineConfig { personal: sight.personal, ..EngineConfig::default() };
    sight.words(Box::pin(source_overview(&ir, &resolved, &cfg, target, OVERVIEW_ROWS)).await)
}

/// A step that collects the rows which break a check, each with the reason, and a check of every
/// run that there are none.
pub fn step(id: &str, input: &str, checks: &[Check]) -> Result<String> {
    if checks.is_empty() {
        bail!("no check was chosen");
    }
    let mut cases = Vec::new();
    for c in checks {
        if c.rule.contains(['\n', '\r']) || c.rule.trim().is_empty() {
            bail!("the check of '{}' cannot be written: {}", c.column, c.rule);
        }
        let (when, why) = match c.unique {
            true => (format!("{0} IS NOT NULL AND count(*) OVER (PARTITION BY {0}) > 1", c.rule), format!("{} is there more than once", c.column)),
            false => (format!("NOT ({})", c.rule), c.rule.clone()),
        };
        cases.push(format!("      CASE WHEN {when} THEN '{}' END", why.replace('\'', "''")));
    }
    let sql = format!("SELECT *\nFROM (\n  SELECT *,\n    concat_ws('; ',\n{}\n    ) AS _problem\n  FROM r\n)\nWHERE _problem <> ''", cases.join(",\n"));
    // Quotes of SQL can stand three in a row, which would end a TOML text in '''.
    let sql = sql.replace('\\', "\\\\").replace("\"\"", "\"\\\"");
    Ok(format!(
        "### `{id}` · `transform.sql`\n\nRows that break a check, with the reason in `_problem`.\n\n~~~~toml node\nid = \"{id}\"\ntype = \"transform.sql\"\nsql = \"\"\"\n{sql}\n\"\"\"\n\n[inputs]\nr = \"{input}\"\n~~~~\n\n\
         ~~~~toml test\nid = \"none_{id}\"\ntype = \"contract\"\nassert = \"{id}.COUNT() == 0\"\n~~~~"
    ))
}
