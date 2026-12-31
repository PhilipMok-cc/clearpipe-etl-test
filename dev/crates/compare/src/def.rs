//! `compares/<id>.compare.md`: two sources, and which row of the one belongs to which of the other.
//!
//! ```toml
//! id = "loan_balance"
//! key = ["loan_id"]
//! skip = ["load_time"]
//!
//! [old]
//! uri = "/legacy/out/loan_balance_${param.biz_date}.csv"
//!
//! [new]
//! dataset = "risk.loan_balance"
//! ```
//!
//! A side has the settings of `source.file` or `source.db`, so whatever a pipeline reads can be
//! compared.

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use ir::{compile_pipeline, PipelineIR, ProjectDefaults};
use pipemd::parse_pipe_md;
use toml_edit::{DocumentMut, Item, Table};

pub const FOLDER: &str = "compares";
pub const ENDING: &str = ".compare.md";
/// The names of the two sources in the pipeline that a comparison becomes, and in messages.
pub const SIDES: [&str; 2] = ["old_side", "new_side"];
const KNOWN: [&str; 6] = ["id", "key", "skip", "personal", "old", "new"];

#[derive(Debug, Clone)]
pub struct Def {
    pub id: String,
    /// The heading of the file.
    pub title: String,
    /// Empty: whole rows are compared.
    pub key: Vec<String>,
    pub skip: Vec<String>,
    /// Columns with personal data that neither side says itself.
    pub personal: Vec<String>,
    pub old: Table,
    pub new: Table,
}

fn is_id(s: &str) -> bool {
    s.starts_with(|c: char| c.is_ascii_alphabetic()) && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

pub fn path(design: &Path, id: &str) -> Result<PathBuf> {
    if !is_id(id) {
        bail!("the id of a comparison has only letters, digits and _, and begins with a letter: \"{id}\"");
    }
    Ok(design.join(FOLDER).join(format!("{id}{ENDING}")))
}

pub fn load(design: &Path, id: &str) -> Result<Def> {
    let path = path(design, id)?;
    let text = match fs::read_to_string(&path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => bail!("there is no comparison \"{id}\""),
        r => r.with_context(|| format!("cannot read '{}'", path.display()))?,
    };
    let def = Def::parse(&text)?;
    if def.id != id {
        bail!("the file is {id}{ENDING} but the id in it is \"{}\"", def.id);
    }
    Ok(def)
}

/// Every comparison of the project by id; one that cannot be read has its error.
pub fn load_all(design: &Path) -> Vec<(String, Result<Def>)> {
    let files = fs::read_dir(design.join(FOLDER)).into_iter().flatten().flatten();
    let mut ids: Vec<String> = files.filter_map(|e| e.file_name().to_string_lossy().strip_suffix(ENDING).map(String::from)).collect();
    ids.sort();
    ids.into_iter().map(|id| (id.clone(), load(design, &id))).collect()
}

impl Def {
    pub fn parse(text: &str) -> Result<Self> {
        let mut inside = text.lines().skip_while(|l| l.strip_prefix("~~~~toml").is_none_or(|k| k.trim() != "compare")).skip(1).peekable();
        if inside.peek().is_none() {
            bail!("the file has no block that begins with ~~~~toml compare");
        }
        let block: Vec<&str> = inside.take_while(|l| !l.starts_with("~~~~")).collect();
        let doc: DocumentMut = block.join("\n").parse().context("the settings of the comparison")?;
        if let Some((k, _)) = doc.iter().find(|(k, _)| !KNOWN.contains(k)) {
            bail!("a comparison has no setting '{k}'; it has: {}", KNOWN.join(", "));
        }
        let list = |k: &str| -> Result<Vec<String>> {
            let Some(v) = doc.get(k) else { return Ok(Vec::new()) };
            let all = v.as_array().and_then(|a| a.iter().map(|x| x.as_str().map(|s| s.trim().to_string())).collect::<Option<Vec<_>>>());
            all.filter(|a| a.iter().all(|s| !s.is_empty())).with_context(|| format!("write {k} as a list of columns, such as {k} = [\"loan_id\"]"))
        };
        let side = |k: &str| -> Result<Table> {
            let t = doc.get(k).and_then(|v| v.clone().into_table().ok());
            t.with_context(|| format!("[{k}] is missing: where the data of the {k} side is"))
        };
        let def = Self {
            id: doc.get("id").and_then(Item::as_str).context("id is missing")?.to_string(),
            title: text.lines().find_map(|l| l.strip_prefix("# ")).unwrap_or_default().trim().to_string(),
            key: list("key")?,
            skip: list("skip")?,
            personal: list("personal")?,
            old: side("old")?,
            new: side("new")?,
        };
        def.check()?;
        Ok(def)
    }

    fn check(&self) -> Result<()> {
        if !is_id(&self.id) {
            bail!("the id of a comparison has only letters, digits and _, and begins with a letter: \"{}\"", self.id);
        }
        for (name, side) in [("old", &self.old), ("new", &self.new)] {
            if side.is_empty() {
                bail!("[{name}] is empty: it says where the data of the {name} side is");
            }
            // A comparison only looks.
            if let Some(k) = ["id", "input", "inputs", "pre_sql", "post_sql", "after"].iter().find(|k| side.contains_key(k)) {
                bail!("[{name}] cannot have {k}");
            }
            let kind = kind_of(side);
            if !["source.file", "source.db"].contains(&kind.as_str()) {
                bail!("[{name}] type must be source.file or source.db, not {kind}");
            }
        }
        Ok(())
    }

    /// The text of the file. `was`: what stands around the settings there now stays.
    pub fn render(&self, was: Option<&str>) -> Result<String> {
        self.check()?;
        let mut doc = DocumentMut::new();
        doc["id"] = toml_edit::value(&self.id);
        for (k, v) in [("key", &self.key), ("skip", &self.skip), ("personal", &self.personal)] {
            if !v.is_empty() {
                doc[k] = toml_edit::value(v.iter().map(String::as_str).collect::<toml_edit::Array>());
            }
        }
        for (k, side) in [("old", &self.old), ("new", &self.new)] {
            let mut side = side.clone();
            side.set_position(None);
            side.decor_mut().set_prefix("\n");
            doc[k] = Item::Table(side);
        }
        let title = if self.title.is_empty() { &self.id } else { &self.title }.replace(['\r', '\n'], " ");
        let block = format!("~~~~toml compare\n{}~~~~\n", doc.to_string().trim_start());
        let text = match was {
            None => format!("# {title}\n\n{block}"),
            Some(was) => {
                let (mut out, mut inside, mut named) = (String::new(), false, false);
                for l in was.lines() {
                    if !inside && l.strip_prefix("~~~~toml").is_some_and(|k| k.trim() == "compare") {
                        inside = true;
                        out += &block;
                    } else if inside {
                        inside = !l.starts_with("~~~~");
                    } else if !named && l.starts_with("# ") {
                        named = true;
                        out += &format!("# {title}\n");
                    } else {
                        out += &format!("{l}\n");
                    }
                }
                out
            }
        };
        Self::parse(&text)?;
        Ok(text)
    }

    /// Both sides as the sources of a pipeline, which has the business date as its only parameter.
    pub fn compile(&self, defaults: &ProjectDefaults) -> Result<PipelineIR> {
        let mut text = format!("~~~~toml pipeline\nid = \"compare_{}\"\n\n[params]\nbiz_date = {{ type = \"date\" }}\n~~~~\n", self.id);
        for (id, side) in SIDES.iter().zip([&self.old, &self.new]) {
            let mut doc = DocumentMut::new();
            doc["id"] = toml_edit::value(*id);
            doc["type"] = toml_edit::value(kind_of(side));
            for (k, v) in side.iter().filter(|(k, _)| *k != "type") {
                doc[k] = v.clone();
            }
            text += &format!("\n### `{id}`\n\n~~~~toml node\n{doc}~~~~\n");
        }
        let mut ir = compile_pipeline(&parse_pipe_md(&text)?, defaults)?;
        // A comparison shows the data as it is; what a pipeline would clean is a difference too.
        ir.stages.values_mut().for_each(|s| s.rules = None);
        Ok(ir)
    }
}

fn kind_of(side: &Table) -> String {
    let text = |k: &str| side.get(k).and_then(Item::as_str);
    match text("type") {
        Some(t) => t.to_string(),
        None if side.contains_key("table") || side.contains_key("sql") => "source.db".into(),
        None => "source.file".into(),
    }
}

/// Where a side comes from, in a few words.
pub fn place_of(side: &Table) -> String {
    let text = |k: &str| side.get(k).and_then(Item::as_str).map(|t| t.split_whitespace().collect::<Vec<_>>().join(" "));
    let what = ["dataset", "uri", "table", "sql"].iter().find_map(|k| text(k)).unwrap_or_default();
    match text("connection") {
        Some(c) => format!("{c}: {what}"),
        None => what,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEXT: &str = "# Loans\n\nWhy we do this.\n\n~~~~toml compare\nid = \"loans\"\nkey = [\"loan_id\"]\n\n[old]\nuri = \"in/a_${param.biz_date}.csv\"\n\n[new]\nconnection = \"dwh\"\nsql = \"SELECT * FROM loan WHERE d = $biz_date\"\n~~~~\n\nMore words.\n";

    #[test]
    fn a_file_is_read_and_written_back() {
        let mut d = Def::parse(TEXT).unwrap();
        assert_eq!((d.title.as_str(), &d.key[..], place_of(&d.new).as_str()), ("Loans", &["loan_id".to_string()][..], "dwh: SELECT * FROM loan WHERE d = $biz_date"));
        d.skip = vec!["load_time".into()];
        d.title = "Loans 2".into();
        let text = d.render(Some(TEXT)).unwrap();
        assert!(text.starts_with("# Loans 2\n\nWhy we do this.\n\n~~~~toml compare\n") && text.ends_with("~~~~\n\nMore words.\n"), "{text}");
        assert_eq!(Def::parse(&text).unwrap().skip, d.skip);
        d.compile(&ProjectDefaults::default()).unwrap();
    }

    #[test]
    fn mistakes_are_said() {
        let e = |a: &str, b: &str| format!("{:#}", Def::parse(&TEXT.replace(a, b)).unwrap_err());
        assert!(e("key =", "keys =").contains("no setting 'keys'"));
        assert!(e("[\"loan_id\"]", "\"loan_id\"").contains("as a list"));
        assert!(e("sql =", "pre_sql =").contains("cannot have pre_sql"));
        assert!(e("[new]", "[neu]").contains("no setting 'neu'"));
        assert!(e("~~~~toml compare", "~~~~toml node").contains("no block"));
        assert!(path(Path::new("."), "../x").is_err());
    }
}
