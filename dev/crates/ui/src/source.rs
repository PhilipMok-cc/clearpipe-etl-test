//! New pipelines, subflows, formats, datasets and services, and changes to the files of formats
//! and services. Pipelines and schedules have their own editors.

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use ir::ProjectDefaults;
use pipemd::{parse_format_md, parse_pipe_md, BlockKind, TableAnchorKind};
use scheduler::def::is_id;
use scheduler::Project;
use connectors::db::{first_rows, select_all};
use ir::DbKind;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::model::toml_to_json;
use crate::overview::Check;

#[derive(Deserialize, Default)]
#[serde(default)]
pub struct New {
    kind: String,
    name: String,
    #[serde(default)]
    title: String,
    /// The pipeline that writes a dataset, or that a service runs.
    #[serde(default)]
    pipe: String,
    /// Whose rows a dataset holds: `node` or `node.port`.
    #[serde(default)]
    input: String,
    /// What sets a service off: `api`, `file` or `kafka`. What a calendar starts as: `days`,
    /// `daily` or `copy:<another>`.
    #[serde(default)]
    from: String,
    /// `csv`, `fixed`, or `rules` for data whose columns are known.
    #[serde(default)]
    format: String,
    /// What rules are for: a dataset, or a kind of data such as `format:excel`.
    #[serde(default)]
    rules: String,
    /// A file of the project to take the columns of a format from.
    #[serde(default)]
    sample: String,
    /// The sheets of an Excel file that a pipeline reads.
    #[serde(default)]
    sheets: Vec<Sheet>,
    /// Read those sheets as one table.
    #[serde(default)]
    together: bool,
    /// The database that a pipeline reads, with either a table or one SELECT.
    connection: String,
    table: String,
    sql: String,
    /// Only the rows of the table that meet this, in the SQL of the database.
    condition: String,
    /// The columns of the table with their types, as the database told them.
    columns: Vec<(String, String)>,
    /// What a person took from the overview of the file.
    #[serde(default)]
    checks: Vec<Check>,
    /// The pipeline is only for a look at the file, which is found wherever it is.
    #[serde(skip)]
    pub look: bool,
    /// Which database it is, and how many rows of a table to ask it for when it is only a look.
    #[serde(skip)]
    database: Option<DbKind>,
    #[serde(skip)]
    first: Option<u64>,
}

impl New {
    /// Only to look at a file.
    pub fn reading(uri: &str) -> Self {
        Self { sample: uri.to_string(), ..Self::default() }
    }

    /// Only to look at rows of a database.
    pub fn of_database(connection: String, table: String, sql: String, condition: String, first: Option<u64>) -> Self {
        Self { connection, table, sql, condition, first, ..Self::default() }
    }

    /// Say which database the connection is.
    pub fn with_database(mut self, root: &Path, env: &str) -> Result<Self> {
        let name = self.connection.trim();
        let all = ir::load_connections(root, env)?;
        self.database = Some(all.get(name).with_context(|| format!("'{name}' is not a database that is set up for the environment '{env}'"))?.kind);
        Ok(self)
    }

    pub fn with_sheet(mut self, name: &str, left: bool) -> Self {
        self.sheets.push(Sheet { name: name.to_string(), left });
        self
    }
}

/// A pipeline that is not written yet.
pub struct Drafted {
    pub text: String,
    /// The other files that it needs: place and text.
    pub made: Vec<(String, String)>,
    /// The steps that read.
    pub reads: Vec<String>,
    remarks: Vec<String>,
}

#[derive(Deserialize)]
struct Sheet {
    name: String,
    /// The names of the columns are at the left.
    #[serde(default)]
    left: bool,
}

/// Make it and say where it is: its kind and id for the address of its page.
pub fn create(project: &Project, defaults: &ProjectDefaults, r: New) -> Result<Value> {
    let root = &project.root;
    let reads_database = r.kind == "pipeline" && r.sample.trim().is_empty() && !r.connection.trim().is_empty();
    let r = if reads_database { r.with_database(root, &project.settings.env)? } else { r };
    let name = r.name.trim();
    let title = if r.title.trim().is_empty() { name } else { r.title.trim() }.replace(['\r', '\n'], " ");
    if r.kind == "dataset" {
        return dataset(root, defaults, &r, name);
    }
    if r.kind == "params" || r.kind == "calendar" {
        return crate::tables::create(root, &r.kind, name, &r.from, &project.settings.env);
    }
    let format_name = !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b));
    if !(is_id(name) || (r.kind == "format" && format_name)) {
        bail!("\"{name}\" cannot be a name: use letters, digits and _, starting with a letter");
    }
    if r.kind == "pipeline" && !r.sample.trim().is_empty() {
        return from_data(root, name, &title, &r);
    }
    if reads_database {
        return from_data(root, name, &title, &r);
    }
    let mut remarks = Vec::new();
    let (id, text) = match r.kind.as_str() {
        "pipeline" => (format!("pipelines/{name}.pipe.md"), pipeline(root, name, &title)),
        "subflow" => (format!("pipelines/{name}.pipe.md"), subflow(name, &title)),
        "format" => (format!("formats/{name}.format.md"), format(root, defaults, name, &title, &r, &mut remarks)?),
        "service" => (format!("services/{name}.svc.md"), service(root, defaults, name, &title, &r)?),
        other => bail!("cannot make a '{other}' here"),
    };
    let path = root.join(&id);
    // Two names that differ only in capitals are one file on some disks.
    if path.exists() {
        bail!("there is already a {} called \"{name}\"", if r.kind == "subflow" { "pipeline or subflow" } else { &r.kind });
    }
    fs::create_dir_all(path.parent().context("no folder")?)?;
    write(&path, &text)?;
    Ok(json!({ "kind": r.kind, "id": if r.kind == "service" { name.to_string() } else { id }, "remarks": remarks }))
}

fn pipeline(root: &Path, name: &str, title: &str) -> String {
    // With one file of parameters there is no doubt which one is meant.
    let sets = crate::tables::names(root, "params");
    let sets = if let [one] = &sets[..] { format!("param_sets = [\"{one}\"]\n") } else { String::new() };
    format!("# {title}\n\n~~~~toml pipeline\nid = \"{name}\"\n{sets}~~~~\n")
}

/// A pipeline that reads this file or database and writes what it read as CSV: it can be run at
/// once, and then steps are put in between.
fn from_data(root: &Path, name: &str, title: &str, r: &New) -> Result<Value> {
    let id = format!("pipelines/{name}.pipe.md");
    if root.join(&id).exists() {
        bail!("there is already a pipeline called \"{name}\"");
    }
    let d = drafted(root, name, title, r)?;
    if d.made.iter().any(|(at, _)| root.join(at).exists()) {
        bail!("there is already a format called \"{name}\"; give the pipeline another name");
    }
    for (at, text) in d.made.iter().chain([&(id.clone(), d.text)]) {
        let path = root.join(at);
        fs::create_dir_all(path.parent().context("no folder")?)?;
        write(&path, text)?;
    }
    Ok(json!({ "kind": "pipeline", "id": id, "node": d.reads[0], "remarks": d.remarks }))
}

/// The same, without writing anything.
pub fn drafted(root: &Path, name: &str, title: &str, r: &New) -> Result<Drafted> {
    if !r.connection.trim().is_empty() {
        return from_database(name, title, r);
    }
    let uri = r.sample.trim();
    let file = crate::given::file_of(root, uri)?;
    let mut remarks = Vec::new();
    let mut made = Vec::new();
    // The date in the name of the file is the business date of the run.
    let dated = devx::format_draft::date_in(uri);
    let from = if r.look {
        ir::canonical(&file)?.to_string_lossy().replace('\\', "/")
    } else {
        dated.as_ref().map_or_else(|| uri.to_string(), |d| format!("{}${{param.biz_date{}}}{}", &uri[..d.at.start], if d.dashes { ":yyyy-MM-dd" } else { "" }, &uri[d.at.end..]))
    };
    let ending = if dated.is_some() { "_${param.biz_date}" } else { "" };
    // What each step reads: its id, the name of what it writes, its settings.
    let mut reads: Vec<(String, String, toml_edit::DocumentMut)> = Vec::new();
    let start = || {
        let mut doc = toml_edit::DocumentMut::new();
        doc["uri"] = toml_edit::value(&from);
        doc
    };
    if crate::given::is_text(uri) {
        let mut draft = devx::format_draft::from_csv(&file, title)?;
        let format = format!("formats/{name}.format.md");
        in_format(&mut draft, &r.checks)?;
        if r.look {
            // A file with only its headings has an overview too.
            draft.settings.push("allow_empty = true".to_string());
        }
        remarks.append(&mut draft.remarks);
        made.push((format.clone(), draft.render()));
        let mut doc = start();
        doc["format_file"] = toml_edit::value(format);
        reads.push((format!("src_{name}"), name.to_string(), doc));
    } else if crate::given::is_book(uri) {
        if r.sheets.is_empty() {
            bail!("choose at least one sheet");
        }
        let names: Vec<String> = r.sheets.iter().map(|s| s.name.clone()).collect();
        let cells = connectors::look_at_sheets(&file, &names)?;
        let mut add = |id: String, part: String, sheet: toml_edit::Value, d: devx::sheet_draft::SheetDraft| -> Result<()> {
            let mut doc = start();
            doc["sheet"] = toml_edit::value(sheet);
            for (k, v) in d.settings.iter().filter(|(k, _)| *k != "columns") {
                doc[k.as_str()] = crate::server::json_to_toml(v)?.context("a setting without a value")?;
            }
            let mut columns = toml_edit::Table::new();
            for (k, v) in d.settings["columns"].as_object().context("no columns")? {
                columns[k.as_str()] = toml_edit::value(v.as_str().unwrap_or_default());
            }
            doc["columns"] = toml_edit::Item::Table(columns);
            reads.push((id, part, doc));
            // The same remark for each sheet is said once.
            d.remarks.into_iter().for_each(|m| if !remarks.contains(&m) { remarks.push(m) });
            Ok(())
        };
        if r.together && cells.len() > 1 {
            let d = devx::sheet_draft::draft(&cells, r.sheets[0].left)?;
            add(format!("src_{name}"), name.to_string(), toml_edit::Value::Array(names.iter().map(String::as_str).collect()), d)?;
        } else {
            let mut taken = std::collections::BTreeSet::new();
            for ((c, s), n) in cells.iter().zip(&r.sheets).zip(1..) {
                let plain: String = s.name.trim().to_ascii_lowercase().chars().map(|c| if c.is_ascii_alphanumeric() { c } else { '_' }).collect();
                let plain = plain.split('_').filter(|p| !p.is_empty()).collect::<Vec<_>>().join("_");
                let mut part = if plain.is_empty() { format!("sheet_{n}") } else { plain };
                if !taken.insert(part.clone()) {
                    part = format!("{part}_{n}");
                    taken.insert(part.clone());
                }
                let d = devx::sheet_draft::draft(std::slice::from_ref(c), s.left)?;
                let out = if cells.len() == 1 { name.to_string() } else { format!("{name}_{part}") };
                add(format!("src_{part}"), out, s.name.trim().into(), d)?;
            }
        }
    } else {
        crate::given::look(root, uri)?;
        reads.push((format!("src_{name}"), name.to_string(), start()));
    }
    let mut meta = toml_edit::DocumentMut::new();
    meta["id"] = toml_edit::value(name);
    if let Some(d) = &dated {
        let mut date = toml_edit::InlineTable::new();
        date.insert("type", "date".into());
        date.insert("default", d.date.to_string().into());
        let mut params = toml_edit::Table::new();
        params["biz_date"] = toml_edit::value(date);
        meta["params"] = toml_edit::Item::Table(params);
    }
    let sheets: Vec<&str> = r.sheets.iter().map(|s| s.name.as_str()).collect();
    // A format file checks the rows itself.
    let own = |n: usize| r.checks.iter().filter(|c| made.is_empty() && (reads.len() == 1 || sheets.get(n).is_some_and(|s| *s == c.sheet))).cloned().collect();
    let checks: Vec<Vec<Check>> = (0..reads.len()).map(own).collect();
    let text = written(title, &meta, "source.file", &reads, ending, &checks)?;
    Ok(Drafted { text, made, reads: reads.into_iter().map(|r| r.0).collect(), remarks })
}

/// Each source with a file for its rows, a check that none is lost, and the checks that were taken.
fn written(title: &str, meta: &toml_edit::DocumentMut, kind: &str, reads: &[(String, String, toml_edit::DocumentMut)], ending: &str, checks: &[Vec<Check>]) -> Result<String> {
    let mut text = format!("# {title}\n\n~~~~toml pipeline\n{meta}~~~~\n");
    for ((src, out, doc), own) in reads.iter().zip(checks) {
        let snk = src.replacen("src_", "snk_", 1);
        text += &format!("\n### `{src}` · `{kind}`\n\n~~~~toml node\nid = \"{src}\"\ntype = \"{kind}\"\n{doc}~~~~\n");
        text += &format!("\n### `{snk}` · `sink.file`\n\n~~~~toml node\nid = \"{snk}\"\ntype = \"sink.file\"\ninput = \"{src}\"\nuri = \"data/out/{out}{ending}.csv\"\n~~~~\n");
        let part = src.trim_start_matches("src_");
        text += &format!("\n~~~~toml test\nid = \"rows_{part}\"\ntype = \"contract\"\nassert = \"{src}.COUNT() == {snk}.COUNT()\"\n~~~~\n");
        if !own.is_empty() {
            text += &format!("\n{}\n", crate::overview::step(&format!("chk_{part}"), src, own)?);
        }
    }
    parse_pipe_md(&text)?;
    Ok(text)
}

fn from_database(name: &str, title: &str, r: &New) -> Result<Drafted> {
    let (table, sql) = (r.table.trim(), r.sql.trim().trim_end_matches(';').trim_end());
    let condition = r.condition.trim().trim_end_matches(';').trim_end();
    let condition = condition.get(..5).filter(|w| w.eq_ignore_ascii_case("where") && condition[5..].starts_with(char::is_whitespace)).map_or(condition, |_| condition[5..].trim_start());
    let mut doc = toml_edit::DocumentMut::new();
    doc["connection"] = toml_edit::value(r.connection.trim());
    match (table.is_empty(), sql.is_empty()) {
        (false, true) => {
            if condition.is_empty() && r.first.is_none() {
                doc["table"] = toml_edit::value(table);
            } else {
                let kind = r.database.expect("`with_database` comes first");
                let mut sql = select_all(kind, table);
                if !condition.is_empty() {
                    sql += &format!("\nWHERE {}", condition.replace("\r\n", "\n"));
                    only_reads(&sql)?;
                }
                doc["sql"] = toml_edit::value(r.first.map_or(sql.clone(), |n| first_rows(kind, &sql, n)));
            }
            if !r.columns.is_empty() {
                let mut schema = toml_edit::Table::new();
                r.columns.iter().for_each(|(c, t)| schema[c.as_str()] = toml_edit::value(t));
                doc["schema"] = toml_edit::Item::Table(schema);
            }
        }
        (true, false) => {
            only_reads(sql)?;
            doc["sql"] = toml_edit::value(sql.replace("\r\n", "\n"));
        }
        _ => bail!("choose a table, or write one SELECT"),
    }
    let mut meta = toml_edit::DocumentMut::new();
    meta["id"] = toml_edit::value(name);
    let id = format!("src_{name}");
    let text = written(title, &meta, "source.db", &[(id.clone(), name.to_string(), doc)], "", std::slice::from_ref(&r.checks))?;
    Ok(Drafted { text, made: Vec::new(), reads: vec![id], remarks: Vec::new() })
}

/// Refuse what is more than one SELECT. Not every database can be told that a query may only read, and
/// a query that somebody types to have a look must not change anything.
fn only_reads(sql: &str) -> Result<()> {
    // The words outside of texts, quoted names and comments.
    let (mut words, mut word, mut rest) = (Vec::new(), String::new(), sql.chars().peekable());
    let mut several = false;
    while let Some(c) = rest.next() {
        if c.is_alphanumeric() || "_$#@".contains(c) {
            word.extend(c.to_uppercase());
            continue;
        }
        if !word.is_empty() {
            words.push(std::mem::take(&mut word));
        }
        match c {
            '\'' | '"' | '`' | '[' => {
                let end = if c == '[' { ']' } else { c };
                rest.by_ref().find(|x| *x == end);
            }
            '-' if rest.peek() == Some(&'-') => {
                rest.by_ref().find(|x| *x == '\n');
            }
            '/' if rest.peek() == Some(&'*') => {
                rest.next();
                let mut before = ' ';
                while let Some(x) = rest.next() {
                    if before == '*' && x == '/' {
                        break;
                    }
                    before = x;
                }
            }
            ';' => several = true,
            _ => {}
        }
    }
    words.push(word);
    const CHANGES: [&str; 18] = [
        "INSERT", "UPDATE", "DELETE", "MERGE", "TRUNCATE", "CREATE", "ALTER", "DROP", "GRANT", "REVOKE", "CALL", "EXEC", "EXECUTE", "COMMIT", "ROLLBACK", "INTO", "LOCK", "SET",
    ];
    let found = words.iter().find(|w| CHANGES.contains(&w.as_str()));
    if let Some(w) = found {
        bail!("a query here may only read, so it cannot have {w}; for that, make an empty pipeline and add a database step");
    }
    if several || !["SELECT", "WITH"].contains(&words[0].as_str()) {
        bail!("write one SELECT; for anything else, make an empty pipeline and add a database step");
    }
    Ok(())
}

/// Put checks where a format file has them: in the row of the column, or above for the whole file.
fn in_format(draft: &mut devx::format_draft::Draft, checks: &[Check]) -> Result<()> {
    let mut whole = toml_edit::Array::new();
    for c in checks {
        if c.unique {
            whole.push(format!("count(distinct {0}) = count({0})", c.rule));
            continue;
        }
        let column = draft.records.iter_mut().flat_map(|r| &mut r.columns).find(|d| d.column == c.column);
        let own = &mut column.with_context(|| format!("there is no column '{}'", c.column))?.check;
        *own = if own.is_empty() { c.rule.clone() } else { [own, c.rule.as_str()].join(" and ") };
    }
    if !whole.is_empty() {
        draft.settings.push(format!("check = {whole}"));
    }
    Ok(())
}

/// The text of a pipeline, with the parameter `biz_date` once one of its nodes needs a business
/// date. A new pipeline has none, because most first ones do not.
pub fn with_date(root: &Path, defaults: &ProjectDefaults, text: String) -> Result<String> {
    let doc = parse_pipe_md(&text)?;
    let Some(meta) = doc.pipeline_meta() else { return Ok(text) };
    let mut params = match meta.get("params") {
        None => toml_edit::Table::new(),
        Some(p) => match p.clone().into_table() {
            Ok(t) => t,
            Err(_) => return Ok(text),
        },
    };
    // The one who calls a subflow gives it its values.
    if params.contains_key("biz_date") || meta.contains_key("input") || meta.contains_key("outputs") {
        return Ok(text);
    }
    let datasets = ir::dataset::dataset_nodes(defaults);
    // The expressions of a map stand in a table outside its block.
    let named = ["param.biz_date", "$biz_date"].iter().any(|w| text.contains(w));
    let needs = named || doc.blocks_of_kind(BlockKind::Node).any(|b| {
        let word = |k: &str| b.doc.get(k).and_then(|v| v.as_str());
        let kind = word("type").unwrap_or_default();
        kind == "transform.scd2" && b.doc.get("biz_date_param").is_none()
            || word("format_file").is_some_and(|f| fs::read_to_string(root.join(f)).is_ok_and(|t| t.contains("{biz_date}")))
            || kind == "source.file" && word("date").is_none() && word("dataset").and_then(|d| datasets.get(d)).is_some_and(|d| d.writers.iter().any(|w| w.dated))
    });
    if !needs {
        return Ok(text);
    }
    let mut date = toml_edit::InlineTable::new();
    date.insert("type", "date".into());
    date.insert("default", chrono::Local::now().date_naive().to_string().into());
    params.insert("biz_date", toml_edit::value(date));
    Ok(doc.patch_pipeline_settings(vec![("params".to_string(), Some(toml_edit::Item::Table(params)))])?)
}

fn subflow(name: &str, title: &str) -> String {
    format!(
        "# {title}\n\n~~~~toml pipeline\nid = \"{name}\"\n\n[input.rows]\nid = \"string!\"\n\n[outputs]\nresult = \"step_1\"\n~~~~\n\n\
         ### `step_1` · `transform.sql`\n\n~~~~toml node\nid = \"step_1\"\ntype = \"transform.sql\"\nsql = '''\nSELECT *\nFROM r\n'''\n\n[inputs]\nr = \"rows\"\n~~~~\n"
    )
}

const FORMAT: &str = ".format.md";

fn format(root: &Path, defaults: &ProjectDefaults, name: &str, title: &str, r: &New, remarks: &mut Vec<String>) -> Result<String> {
    use devx::format_draft::{from_csv, from_layout_text};
    let sample = r.sample.trim();
    if r.format == "rules" {
        let of = match r.rules.split_once(':') {
            Some(("format", kind)) => format!("format = \"{kind}\""),
            _ if r.rules.is_empty() => bail!("choose what the rules are for"),
            _ => format!("dataset = \"{}\"", r.rules),
        };
        let text = format!("# {title}\n\n~~~~toml format\n{of}\ncheck = [\"count(*) >= 1\"]\n~~~~\n{}", crate::rules::NO_COLUMNS);
        let path = format!("formats/{name}{FORMAT}");
        let made = ir::rules::Rules::parse(&text, &path, defaults)?.context("choose what the rules are for")?;
        if let ir::rules::About::Named(asset) = &made.about {
            if let Some(own) = ir::rules::rules_for(asset, defaults).map_err(anyhow::Error::msg)? {
                bail!("{} has its rules in {} already", made.about, own.path);
            }
        }
        return Ok(text);
    }
    if !sample.is_empty() {
        let path = inside(root, sample)?;
        let file = path.file_name().unwrap_or_default().to_string_lossy().into_owned();
        let plain = file.strip_suffix(".gz").unwrap_or(&file).to_ascii_lowercase();
        let mut draft = match plain.rsplit_once('.').map_or("", |(_, e)| e) {
            "xlsx" | "xls" | "json" | "xml" | "parquet" => bail!("formats are for CSV and fixed-width files; '{file}' is read by a File node with its own columns"),
            "csv" | "tsv" | "txt" | "dat" => from_csv(&path, title)?,
            _ => from_layout_text(&String::from_utf8_lossy(&fs::read(&path)?), &file, title)?,
        };
        remarks.append(&mut draft.remarks);
        return Ok(draft.render());
    }
    Ok(match r.format.as_str() {
        "fixed" => format!("# {title}\n\n~~~~toml format\nname = \"{name}_{{biz_date}}.dat\"\nformat = \"fixed\"\n~~~~\n\n#### Columns\n\n| column | layout | type | from | clean | check | note |\n| --- | --- | --- | --- | --- | --- | --- |\n| id | string(10) | | | | | |\n"),
        _ => format!("# {title}\n\n~~~~toml format\nname = \"{name}_{{biz_date}}.csv\"\n~~~~\n\n#### Columns\n\n| column | type | from | clean | check | note |\n| --- | --- | --- | --- | --- | --- |\n| id | string! | | | | |\n"),
    })
}

fn service(root: &Path, defaults: &ProjectDefaults, name: &str, title: &str, r: &New) -> Result<String> {
    let all = crate::model::list_pipelines(root, defaults)?;
    let pipe = all.iter().find(|p| p.file == r.pipe).context("choose the pipeline that the service runs")?;
    let own = match r.from.as_str() {
        "file" => {
            let doc = parse_pipe_md(&fs::read_to_string(root.join(&pipe.file))?)?;
            let files: Vec<String> = doc
                .blocks_of_kind(BlockKind::Node)
                .filter(|b| b.doc.get("type").and_then(|t| t.as_str()) == Some("source.file"))
                .filter_map(|b| b.doc.get("id")?.as_str().map(|i| format!("\"{i}\"")))
                .collect();
            if files.is_empty() {
                bail!("\"{}\" has no File node that reads, so there is no file to wait for", pipe.id);
            }
            format!("input = [{}]\n", files.join(", "))
        }
        "kafka" => format!("read = \"{name}.in\"\n"),
        "api" => format!("callers = [\"{}_KEY\"]\n", name.to_ascii_uppercase()),
        _ => bail!("choose what sets the service off"),
    };
    if (r.from == "file") == pipe.subflow {
        bail!(if pipe.subflow { "a service that waits for files runs a pipeline, not a subflow" } else { "a service that answers calls or reads messages runs a subflow, which has inputs" });
    }
    let text = format!("# {title}\n\n~~~~toml service\nid = \"{name}\"\npipe = \"{}\"\nfrom = \"{}\"\n{own}~~~~\n", pipe.file, r.from);
    service::def::parse(&text)?;
    Ok(text)
}

/// A dataset is there once a pipeline writes it, so this adds the node that does.
fn dataset(root: &Path, defaults: &ProjectDefaults, r: &New, name: &str) -> Result<Value> {
    let part = |p: &str| !p.is_empty() && p.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
    if !ir::dataset::is_name(name) {
        bail!("\"{name}\" cannot be a name: use letters, digits and _, with dots between groups, such as risk.customer");
    }
    if let Some(w) = ir::dataset::dataset_nodes(defaults).get(name).and_then(|n| n.writers.first()) {
        bail!("\"{name}\" is already written by {} ({})", w.file, w.node);
    }
    let file = crate::model::list_pipelines(root, defaults)?.into_iter().find(|p| p.file == r.pipe).context("choose the pipeline that writes the dataset")?.file;
    let path = root.join(&file);
    let doc = parse_pipe_md(&fs::read_to_string(&path)?)?;
    let stem = format!("snk_{}", name.rsplit('.').next().unwrap_or(name));
    let id = (1..).map(|n| if n == 1 { stem.clone() } else { format!("{stem}_{n}") }).find(|i| doc.find_node(i).is_none()).expect("a free name");
    let input = r.input.trim();
    if !input.split('.').all(part) && !input.is_empty() {
        bail!("\"{input}\" is not a node");
    }
    let text = doc.append_node_block(&format!("### `{id}` · `sink.file`\n\n~~~~toml node\nid = \"{id}\"\ntype = \"sink.file\"\ninput = \"{input}\"\ndataset = \"{name}\"\n~~~~"))?;
    write(&path, &text)?;
    Ok(json!({ "kind": "pipeline", "id": file, "node": id, "remarks": [] }))
}

/// A path below the project, and not through a link that leads out of it.
fn inside(root: &Path, rel: &str) -> Result<PathBuf> {
    let path = ir::canonical(&root.join(rel)).with_context(|| format!("cannot find '{rel}' in the project"))?;
    if !path.starts_with(ir::canonical(root)?) || !path.is_file() {
        bail!("'{rel}' is not a file of the project");
    }
    Ok(path)
}

pub(crate) fn write(path: &Path, text: &str) -> Result<()> {
    let tmp = path.with_extension("md.tmp");
    fs::write(&tmp, text)?;
    fs::rename(&tmp, path)?;
    Ok(())
}

// ---- changing the file of a format or a service ----

#[derive(Deserialize)]
pub struct Change {
    kind: String,
    file: String,
    /// The text that the change was made to.
    was: String,
    /// One of these three.
    text: Option<String>,
    /// `null` removes a setting.
    settings: Option<serde_json::Map<String, Value>>,
    table: Option<Table>,
}

#[derive(Deserialize)]
pub(crate) struct Table {
    pub name: String,
    pub headers: Vec<String>,
    /// `null` is the word NULL.
    pub rows: Vec<Vec<Option<String>>>,
}

fn path_of(root: &Path, kind: &str, file: &str) -> Result<PathBuf> {
    let (folder, ending) = match kind {
        "format" => ("formats/", ".format.md"),
        "service" => ("services/", ".svc.md"),
        _ => bail!("only formats and services are changed here"),
    };
    if !file.starts_with(folder) || !file.ends_with(ending) || file.split(['/', '\\']).any(|s| s == "..") {
        bail!("'{file}' is not a {kind} of this project");
    }
    inside(root, file)
}

pub fn read(root: &Path, kind: &str, file: &str) -> Result<Value> {
    let text = fs::read_to_string(path_of(root, kind, file)?)?;
    let config = lines_of(&text, kind).and_then(|(a, b)| Some(toml_to_json(text[a..b].parse::<toml_edit::DocumentMut>().ok()?.as_item())));
    Ok(json!({ "file": file, "text": text, "config": config }))
}

/// Where the settings are, between `~~~~toml <kind>` and `~~~~`.
fn lines_of(text: &str, kind: &str) -> Option<(usize, usize)> {
    let (mut at, mut start) = (0, None);
    for line in text.split_inclusive('\n') {
        match start {
            None if line.strip_prefix("~~~~toml").is_some_and(|k| k.trim() == kind) => start = Some(at + line.len()),
            Some(s) if line.starts_with("~~~~") => return Some((s, at)),
            _ => {}
        }
        at += line.len();
    }
    None
}

pub fn change(root: &Path, r: Change) -> Result<Value> {
    let path = path_of(root, &r.kind, &r.file)?;
    let raw = fs::read_to_string(&path)?;
    if raw != r.was {
        bail!("the file was changed elsewhere since you opened it; load the page again");
    }
    let text = if let Some(text) = r.text {
        text
    } else if let Some(settings) = r.settings {
        let (a, b) = lines_of(&raw, &r.kind).context("the settings are missing; edit the file itself")?;
        // The same rules as for the settings of a node: remarks stay.
        let doc = parse_format_md(&format!("~~~~toml format\n{}~~~~\n", &raw[a..b]))?;
        let settings = settings.iter().map(|(k, v)| Ok((k.clone(), crate::server::json_to_toml(v)?))).collect::<Result<Vec<_>>>()?;
        let new = doc.patch_block_settings(BlockKind::Format, settings)?;
        let (c, d) = lines_of(&new, "format").context("the settings are missing")?;
        format!("{}{}{}", &raw[..a], &new[c..d], &raw[b..])
    } else if let Some(t) = r.table {
        parse_format_md(&raw)?.patch_table(TableAnchorKind::Columns, &t.name, &render(&t))?
    } else {
        bail!("nothing to change");
    };
    // What cannot be read any more is not saved. Other mistakes are shown on the page.
    if r.kind == "service" {
        let id = r.file.trim_start_matches("services/").trim_end_matches(".svc.md");
        if service::def::parse(&text)?.id != id {
            bail!("the id must stay \"{id}\", as in the name of the file");
        }
    } else {
        parse_format_md(&text)?;
    }
    write(&path, &text)?;
    read(root, &r.kind, &r.file)
}

pub(crate) fn render(t: &Table) -> String {
    let line = |cells: Vec<String>| format!("| {} |\n", cells.join(" | "));
    let cell = |c: Option<&Option<String>>| match c {
        Some(None) => "NULL".to_string(),
        Some(Some(c)) => c.trim().replace(['\r', '\n'], " ").replace('|', "\\|"),
        None => String::new(),
    };
    let mut out = line(t.headers.clone()) + &line(t.headers.iter().map(|_| "---".to_string()).collect());
    for r in &t.rows {
        out += &line((0..t.headers.len()).map(|i| cell(r.get(i))).collect());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::only_reads;

    #[test]
    fn a_query_that_somebody_types_only_reads() {
        for sql in [
            "SELECT * FROM t",
            "with a as (select 1 as x) select * from a",
            "-- all; of it\nSELECT 'DROP; it''s', \"set\", [into] FROM t /* delete; */ WHERE last_update > '2026-01-01'",
            "/* note */ SELECT created FROM t -- commit",
        ] {
            only_reads(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        for sql in [
            "DELETE FROM t", "SELECT 1; DELETE FROM t", "SELECT 1; SELECT 2", "SELECT 1 COMMIT DROP TABLE t", "WITH a AS (DELETE FROM t RETURNING *) SELECT * FROM a", "SELECT * INTO u FROM t", "EXEC p", "", "-- SELECT 1",
            "SELECT * FROM t FOR UPDATE",
        ] {
            assert!(only_reads(sql).is_err(), "{sql}");
        }
    }
}
