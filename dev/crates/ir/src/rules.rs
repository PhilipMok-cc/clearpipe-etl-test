//! Rules for data whose columns are known already: datasets, tables, and Excel, JSON, XML and
//! Parquet files. They are written like a format file and lie in `formats/` too, but only clean and
//! check: `clean`, `check`, `warn` and `last` mean the same there.
//!
//! Rules for a dataset or a table name it, and then every source that reads it follows them. Those
//! for other files, or for a query, are named by the source in `format_file`.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::SystemTime;

use pipemd::{parse_format_md, BlockKind};
use regex::Regex;
use toml_edit::{DocumentMut, Item};

use crate::compiler::{invalid, one_of, opt_str, str_list, PipelineIR, StageKind, StageNode};
use crate::defaults::ProjectDefaults;
use crate::dictionary::Asset;
use crate::fn_inline::{inline_functions, FnDef};
use crate::format::{common_functions, dotted_names, format_file, replace_last, ENDING};
use crate::patterns::check_sql;
use crate::schema::FieldType;
use crate::sql_columns::{value_columns, Relation};
use crate::IrError;

/// Kinds of data that a file of rules can be for, besides a dataset or a table that it names.
const KINDS: &[&str] = &["excel", "json", "xml", "parquet", "database"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rules {
    pub path: String,
    pub about: About,
    pub columns: Vec<RuleColumn>,
    pub check: Vec<Rule>,
    /// Conditions that only give a notice.
    pub warn: Vec<Rule>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum About {
    /// Wherever this dataset or table is read.
    Named(Asset),
    /// Sources of this kind that name the file in `format_file`.
    Kind(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuleColumn {
    pub name: String,
    pub clean: Option<String>,
    pub check: Option<Rule>,
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rule {
    /// As written, for messages.
    pub text: String,
    /// With the functions of `formats/common.md` written out.
    pub sql: String,
}

impl fmt::Display for About {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Named(a @ Asset::Table { connection, .. }) => write!(f, "the table '{}' of '{connection}'", a.name()),
            Self::Named(a) => write!(f, "the dataset '{}'", a.name()),
            Self::Kind(k) => f.write_str(match k.as_str() {
                "excel" => "Excel files",
                "json" => "JSON files",
                "xml" => "XML files",
                "parquet" => "Parquet files",
                _ => "what is read from a database",
            }),
        }
    }
}

/// Does this `toml format` block hold rules, instead of describing a file?
pub fn holds_rules(set: &DocumentMut) -> bool {
    set.contains_key("dataset")
        || (set.contains_key("table") && set.contains_key("connection"))
        || set.get("format").and_then(Item::as_str).is_some_and(|f| KINDS.contains(&f.trim()))
}

impl Rules {
    /// `None` when the file describes a CSV or fixed-width file.
    pub fn parse(text: &str, path: &str, defaults: &ProjectDefaults) -> Result<Option<Self>, IrError> {
        let fail = |m: String| invalid(path, &m);
        let doc = parse_format_md(text).map_err(|e| fail(e.to_string()))?;
        let mut blocks = doc.blocks_of_kind(BlockKind::Format);
        let Some(set) = blocks.next().map(|b| &b.doc).filter(|s| holds_rules(s)) else { return Ok(None) };
        if blocks.next().is_some() {
            return Err(fail("a file of rules has one ~~~~toml format block".to_string()));
        }
        if path.strip_suffix(ENDING).and_then(|p| p.rsplit_once('.')).is_some_and(|(_, d)| !d.is_empty() && d.bytes().all(|b| b.is_ascii_digit())) {
            return Err(fail("rules have no versions by date; leave the date out of the name of the file".to_string()));
        }
        const SETTINGS: &[&str] = &["dataset", "connection", "table", "format", "check", "warn"];
        if let Some((k, _)) = set.iter().find(|(k, _)| !SETTINGS.contains(k)) {
            return Err(fail(format!("unknown setting '{k}'; rules for data whose columns are known have: {}", SETTINGS.join(", "))));
        }
        let text_of = |key: &str| match (set.contains_key(key), opt_str(set.get(key))) {
            (true, None) => Err(fail(format!("'{key}' is not filled in"))),
            (_, t) => Ok(t),
        };
        let kind = one_of(set.get("format"), "format", KINDS, path)?;
        let about = match (text_of("dataset")?, text_of("connection")?, text_of("table")?, kind) {
            (Some(d), None, None, None) if crate::dataset::is_name(&d) => About::Named(Asset::Dataset(d)),
            (Some(d), None, None, None) => return Err(fail(format!("dataset = \"{d}\" must be a prefix and a name, such as \"risk.customer\""))),
            (None, Some(c), Some(t), None) => About::Named(Asset::table(&c, &t)),
            (None, None, None, Some(k)) => About::Kind(k),
            _ => return Err(fail("say once what the rules are for: 'dataset', or 'connection' and 'table', or 'format'".to_string())),
        };

        let functions = common_functions(defaults)?;
        let rule = |text: String, at: &str| -> Result<Rule, IrError> {
            let sql = write_out(&text, &functions).map_err(|m| fail(format!("{at}: {m}")))?;
            Ok(Rule { text, sql })
        };
        let mut out = Self { path: path.to_string(), about, columns: Vec::new(), check: Vec::new(), warn: Vec::new() };
        for key in ["check", "warn"] {
            for text in str_list(set.get(key), key, path)? {
                let at = format!("{key} \"{text}\"");
                let r = rule(text, &at)?;
                replace_last(&r.sql, str::to_string).map_err(|m| fail(format!("{at}: {m}")))?;
                if key == "warn" { &mut out.warn } else { &mut out.check }.push(r);
            }
        }
        let table = match doc.tables.as_slice() {
            [] => None,
            [t] if t.key.is_empty() => Some(&t.table),
            _ => return Err(fail("rules have one table, under the heading #### Columns".to_string())),
        };
        if let Some(t) = table {
            const HEADERS: &[&str] = &["column", "clean", "check", "note"];
            for (i, h) in t.headers.iter().enumerate() {
                if ["type", "from", "layout"].contains(&h.as_str()) {
                    return Err(fail(format!("'{h}' is not for rules: the columns and their types are those of the source; there are {}", HEADERS.join(", "))));
                }
                if !HEADERS.contains(&h.as_str()) || t.headers[..i].contains(h) {
                    return Err(fail(format!("unknown or repeated heading '{h}' in the table; there are {}", HEADERS.join(", "))));
                }
            }
            for row in &t.rows {
                let cell = |head: &str| -> Option<String> {
                    // `NULL` is a value of SQL here, not an empty cell.
                    Some(row.get(t.col_index(head)?)?.as_deref().unwrap_or("NULL").trim().to_string()).filter(|c| !c.is_empty())
                };
                let name = cell("column").ok_or_else(|| fail("a row has no name in 'column'".to_string()))?;
                if out.columns.iter().any(|c| c.name.eq_ignore_ascii_case(&name)) {
                    return Err(fail(format!("column '{name}': the name appears twice")));
                }
                let (clean, check) = (cell("clean"), cell("check"));
                if clean.is_none() && check.is_none() {
                    return Err(fail(format!("column '{name}' has neither 'clean' nor 'check'; only columns with rules are listed")));
                }
                for sql in clean.iter().chain(&check) {
                    if dotted_names(sql).iter().any(|(p, _)| p == "last") || replace_last(sql, |_| String::new()).as_ref() != Ok(sql) {
                        return Err(fail(format!("column '{name}': the previous load can only be used in the 'check' and 'warn' settings")));
                    }
                }
                let clean = clean.map(|c| rule(c, &format!("column '{name}', clean"))).transpose()?.map(|r| r.sql);
                let check = check.map(|c| rule(c, &format!("column '{name}', check"))).transpose()?;
                out.columns.push(RuleColumn { name, clean, check, note: cell("note").unwrap_or_default() });
            }
        }
        if out.columns.is_empty() && out.check.is_empty() && out.warn.is_empty() {
            return Err(fail("there is no rule yet; write 'check' or 'warn', or a table #### Columns".to_string()));
        }
        Ok(Some(out))
    }

    /// The rules in the file that `format_file` names; `None` when it describes a file.
    pub fn load(path: &str, defaults: &ProjectDefaults) -> Result<Option<Self>, IrError> {
        match fs::read_to_string(defaults.root.join(path)) {
            Ok(text) => Self::parse(&text, path, defaults),
            // Whoever reads the format says what is wrong.
            Err(_) => Ok(None),
        }
    }

    /// Conditions about all rows together, or that are only counted.
    pub fn conditions(&self) -> impl Iterator<Item = (&Rule, bool)> {
        self.check.iter().map(|r| (r, false)).chain(self.warn.iter().map(|r| (r, true)))
    }

    /// Whether a condition compares with an earlier load.
    pub fn use_last(&self) -> bool {
        self.conditions().any(|(r, _)| replace_last(&r.sql, |_| String::new()).as_ref() != Ok(&r.sql))
    }

    /// Every expression with the column or the setting that it belongs to.
    pub fn expressions(&self) -> impl Iterator<Item = (&str, &str)> {
        let columns = self.columns.iter().flat_map(|c| c.clean.iter().chain(c.check.iter().map(|r| &r.sql)).map(|s| (c.name.as_str(), s.as_str())));
        columns.chain(self.conditions().map(|(r, warn)| (if warn { "warn" } else { "check" }, r.sql.as_str())))
    }

    /// Every column that the rules name.
    pub fn names(&self) -> Vec<String> {
        let mut out: Vec<String> = self.columns.iter().map(|c| c.name.clone()).collect();
        for name in self.expressions().flat_map(|(_, sql)| columns_in(sql)) {
            if !out.iter().any(|o| o.eq_ignore_ascii_case(&name)) {
                out.push(name);
            }
        }
        out
    }
}

/// The columns that an expression looks at.
pub fn columns_in(sql: &str) -> Vec<String> {
    let sql = replace_last(sql, str::to_string).unwrap_or_else(|_| sql.to_string());
    let any = Relation { rest: vec!["r".to_string()], ..Relation::default() };
    let mut out: Vec<String> = value_columns(&sql, any).from.into_keys().map(|(_, name)| name).collect();
    out.dedup();
    out
}

fn write_out(text: &str, functions: &HashMap<String, FnDef>) -> Result<String, String> {
    // `$` in a text may be the end of a pattern.
    if text.split('\'').step_by(2).any(|t| t.contains('$')) {
        return Err("rules have no parameters".to_string());
    }
    let sql = inline_functions(text, functions).map_err(|e| e.to_string())?;
    check_sql(&sql)?;
    if let Some((p, n)) = dotted_names(&sql).into_iter().find(|(p, _)| p != "last") {
        return Err(format!("'{p}.{n}' is not known; write the name of a column by itself"));
    }
    Ok(sql)
}

/// What the rules of a file are about, to find those of a dataset or table without reading every
/// file each time.
#[derive(Debug, Clone)]
enum Head {
    Other,
    For(Asset),
    /// It cannot be read; its text in small letters, to see whom it concerns.
    Broken(String, String),
}

type KnownHead = (Option<SystemTime>, u64, Head);

static HEADS: Mutex<BTreeMap<PathBuf, KnownHead>> = Mutex::new(BTreeMap::new());

/// Every `*.format.md` below `folder`, as paths from the project's directory.
pub fn format_paths(root: &Path, folder: &str) -> Vec<String> {
    let mut out = Vec::new();
    for e in fs::read_dir(root.join(folder)).into_iter().flatten().flatten() {
        let name = e.file_name().to_string_lossy().into_owned();
        let path = format!("{folder}/{name}");
        match e.file_type() {
            Ok(t) if t.is_dir() && !name.starts_with('.') => out.extend(format_paths(root, &path)),
            Ok(_) if name.ends_with(ENDING) => out.push(path),
            _ => {}
        }
    }
    out.sort();
    out
}

fn head(path: &Path) -> Head {
    let Ok(meta) = fs::metadata(path) else { return Head::Other };
    let now = (meta.modified().ok(), meta.len());
    if let Some(k) = HEADS.lock().unwrap_or_else(|e| e.into_inner()).get(path).filter(|k| (k.0, k.1) == now) {
        return k.2.clone();
    }
    let text = fs::read_to_string(path).unwrap_or_default();
    let found = match parse_format_md(&text) {
        Err(e) => Head::Broken(text.to_lowercase(), e.to_string()),
        Ok(doc) => {
            let set = doc.blocks_of_kind(BlockKind::Format).next().map(|b| &b.doc);
            let get = |k: &str| set.and_then(|s| opt_str(s.get(k)));
            match (get("dataset"), get("connection"), get("table")) {
                (Some(d), ..) => Head::For(Asset::Dataset(d)),
                (None, Some(c), Some(t)) => Head::For(Asset::table(&c, &t)),
                _ => Head::Other,
            }
        }
    };
    HEADS.lock().unwrap_or_else(|e| e.into_inner()).insert(path.to_path_buf(), (now.0, now.1, found.clone()));
    found
}

/// The rules of a dataset or a table. Two files for one are refused, because their order would matter.
pub fn rules_for(asset: &Asset, defaults: &ProjectDefaults) -> Result<Option<Rules>, String> {
    if defaults.root.as_os_str().is_empty() {
        return Ok(None);
    }
    let mut found = Vec::new();
    for path in format_paths(&defaults.root, "formats") {
        match head(&defaults.root.join(&path)) {
            Head::For(a) if a == *asset => found.push(path),
            // Leaving out a check in silence would be worse than to stop.
            Head::Broken(text, why) if text.contains(&format!("\"{}\"", asset.name().to_lowercase())) => {
                return Err(format!("'{path}' may hold the rules of '{}', but it cannot be read: {why}", asset.name()));
            }
            _ => {}
        }
    }
    match found.as_slice() {
        [] => Ok(None),
        [one] => Rules::load(one, defaults).map_err(|e| e.to_string()),
        all => Err(format!("'{}' has rules in several files; put them into one: {}", asset.name(), all.join(", "))),
    }
}

/// Take `format_file` out of a source when it names rules.
pub(crate) fn take_rules(stage_type: &str, doc: &mut DocumentMut, id: &str, defaults: &ProjectDefaults) -> Result<Option<Rules>, IrError> {
    if !["source.file", "source.db"].contains(&stage_type) {
        return Ok(None);
    }
    let Some(path) = format_file(doc.get("format_file"), id)? else { return Ok(None) };
    let rules = if path.contains("${") { None } else { Rules::load(&path, defaults)? };
    match rules {
        Some(r) => {
            doc.remove("format_file");
            Ok(Some(r))
        }
        None if stage_type == "source.db" => Err(invalid(
            id,
            &format!("'{path}' does not hold rules for a database; 'format_file' of a source.db names a file in formats/ with format = \"database\""),
        )),
        None => Ok(None),
    }
}

/// The rules that a source follows: those it names, or those of its dataset or table.
pub(crate) fn rules_of(node: &StageNode, named: Option<Rules>, defaults: &ProjectDefaults) -> Result<Option<Rules>, String> {
    if !node.kind.is_source() {
        return Ok(None);
    }
    let asset = Asset::of(node).filter(|a| !matches!(a, Asset::File { .. }));
    let own = asset.as_ref().map(|a| rules_for(a, defaults)).transpose()?.flatten();
    let Some(named) = named else { return Ok(own) };
    if let Some(own) = own.filter(|o| o.path != named.path) {
        return Err(format!("{} has its rules in '{}' already; leave out 'format_file'", own.about, own.path));
    }
    let kind = node.kind.file_format().unwrap_or("database");
    let fits = match &named.about {
        About::Kind(k) => k == kind,
        // For a query about the table.
        About::Named(Asset::Table { connection: c, .. }) => matches!(&node.kind, StageKind::SourceDb { connection, .. } if connection == c),
        About::Named(_) => false,
    };
    match fits {
        true => Ok(Some(named)),
        false => Err(format!("'{}' holds rules for {}, which this node does not read", named.path, named.about)),
    }
}

/// `${param.…}` of a text filled in, as far as the values are known.
pub fn with_params(text: &str, params: &HashMap<String, String>) -> String {
    static PARAM: OnceLock<Regex> = OnceLock::new();
    let param = PARAM.get_or_init(|| Regex::new(r"\$\{param\.([A-Za-z0-9_-]+)\}").expect("valid regex"));
    param.replace_all(text, |c: &regex::Captures| params.get(&c[1]).cloned().unwrap_or_else(|| c[0].to_string())).into_owned()
}

/// What can be said about the rules of a pipeline before it runs: columns that do not exist, and
/// comparisons with an earlier load without a date.
pub fn check_rules(ir: &PipelineIR) -> Result<(), IrError> {
    let mut ids: Vec<&String> = ir.stages.keys().collect();
    ids.sort();
    for id in ids {
        let node = &ir.stages[id];
        let Some(rules) = &node.rules else { continue };
        let fail = |m: String| Err(invalid(id, &format!("{}: {m}", rules.path)));
        if let Some(known) = known_columns(node) {
            if let Some(n) = rules.names().iter().find(|n| !known.iter().any(|(k, _)| k.eq_ignore_ascii_case(n))) {
                let all: Vec<_> = known.iter().map(|(k, _)| k.as_str()).collect();
                return fail(format!("there is no column '{n}' (columns: {})", all.join(", ")));
            }
        }
        let dated = ir.params.iter().any(|p| p.name == "biz_date" && p.param_type == FieldType::Date) || node.dataset.as_ref().is_some_and(|d| d.date.is_some());
        if rules.use_last() && !dated {
            return fail("'last' is the load of an earlier day, so the pipeline needs the parameter biz_date, such as biz_date = { type = \"date\", required = true }".to_string());
        }
    }
    Ok(())
}

/// All columns of a source with their types, or `None` when it may have more.
pub fn known_columns(node: &StageNode) -> Option<Vec<(String, Option<FieldType>)>> {
    let declared = |schema: &[crate::ColumnSpec]| schema.iter().map(|c| (c.name.clone(), Some(c.field_type.clone()))).collect::<Vec<_>>();
    let known = match (&node.dataset, &node.kind) {
        (Some(d), _) => d.columns.clone(),
        (None, StageKind::SourceExcel { schema, .. } | StageKind::SourceTree { schema, .. }) => declared(schema),
        _ => Vec::new(),
    };
    (!known.is_empty()).then_some(known)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(settings: &str, rows: &str) -> Result<Option<Rules>, String> {
        let table = if rows.is_empty() { String::new() } else { format!("#### Columns\n\n| column | clean | check | note |\n|---|---|---|---|\n{rows}\n") };
        Rules::parse(&format!("# T\n\n~~~~toml format\n{settings}\n~~~~\n\n{table}"), "formats/x.format.md", &ProjectDefaults::default()).map_err(|e| e.to_string())
    }

    #[test]
    fn rules_name_what_they_are_for() {
        let r = parse("dataset = \"risk.customer\"\ncheck = [\"count(*) >= 0.7 * last.count\"]", "| tier | upper(tier) | tier in ('A', other) | |").unwrap().unwrap();
        assert_eq!(r.about, About::Named(Asset::Dataset("risk.customer".into())));
        assert!(r.use_last());
        assert_eq!(r.names(), ["tier", "other"]);
        let r = parse("connection = \"dwh\"\ntable = \"Public.Cust\"\nwarn = [\"sum(case when a = 1 then b end) > 0\"]", "").unwrap().unwrap();
        assert_eq!(r.about, About::Named(Asset::table("dwh", "public.cust")));
        assert!(!r.use_last());
        assert_eq!(r.names(), ["a", "b"]);
        assert_eq!(parse("format = \"excel\"\ncheck = [\"count(*) > 0\"]", "").unwrap().unwrap().about, About::Kind("excel".into()));
        assert_eq!(parse("name = \"a.csv\"", "").unwrap(), None);
    }

    #[test]
    fn mistakes_are_named() {
        for (settings, rows, why) in [
            ("dataset = \"customer\"\ncheck = [\"count(*) > 0\"]", "", "a prefix and a name"),
            ("dataset = \"a.b\"\nformat = \"excel\"\ncheck = [\"count(*) > 0\"]", "", "say once"),
            ("dataset = \"a.b\"", "", "no rule yet"),
            ("dataset = \"a.b\"\nencoding = \"big5\"", "", "unknown setting 'encoding'"),
            ("dataset = \"a.b\"\ncheck = [\"file.name = 'x'\"]", "", "'file.name' is not known"),
            ("dataset = \"a.b\"\ncheck = [\"count(*) > last.a\"]", "", "write last.count"),
            ("dataset = \"a.b\"\ncheck = [\"d = $biz_date\"]", "", "no parameters"),
            ("dataset = \"a.b\"", "| a | | | why |", "neither 'clean' nor 'check'"),
            ("dataset = \"a.b\"", "| a | | a > last.count | |", "previous load can only be used"),
            ("dataset = \"a.b\"", "| a | | a > 0 | |\n| A | | a > 0 | |", "appears twice"),
        ] {
            let e = parse(settings, rows).unwrap_err();
            assert!(e.contains(why), "{why}: {e}");
        }
        let e = Rules::parse("~~~~toml format\ndataset = \"a.b\"\n~~~~\n#### Columns\n\n| column | type |\n|---|---|\n| a | int |\n", "x", &ProjectDefaults::default());
        assert!(e.unwrap_err().to_string().contains("those of the source"));
    }
}
