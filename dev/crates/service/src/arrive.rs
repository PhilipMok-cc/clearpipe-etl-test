//! Which files a service waits for, and what their names say.
//!
//! With `input`, the path that a `source.file` node reads is the pattern: `${param.biz_date}` in it
//! is read from the name of the file, and files that agree on all such parts belong together. With
//! `formats`, every file of a folder is loaded by itself, and the format file whose `name` fits
//! gives the parts.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use chrono::NaiveDate;
use ir::format::{Fit, FormatFile, FormatFolder, PartValue};
use ir::calendar::DayWord;
use ir::dates::DatePattern;
use ir::{expand_uri_template, FieldType, ParamDef, PipelineIR, ProjectDefaults, ResolvedParams, StageKind, StageNode};
use regex::Regex;

use crate::def::Service;
use crate::live::{compile, resolve_with};

/// A file that is there now.
#[derive(Debug, Clone, PartialEq)]
pub struct Found {
    /// The node that reads it; empty with `formats`.
    pub input: String,
    /// As the pipeline writes it: from the project's directory, unless it is absolute.
    pub path: String,
    pub size: u64,
    pub modified: i64,
}

/// Files that are loaded together.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Group {
    /// The same for the same parts of the names, such as `biz_date=2026-12-22`.
    pub key: String,
    /// For people.
    pub label: String,
    pub params: BTreeMap<String, String>,
    pub files: Vec<Found>,
    /// Nodes that still have no file, or pieces that have not arrived.
    pub missing: Vec<String>,
}

impl Group {
    pub fn day(&self) -> Option<NaiveDate> {
        self.params.get("biz_date")?.parse().ok()
    }
}

#[derive(Debug, Default)]
pub struct Arrivals {
    /// The oldest business date first.
    pub groups: Vec<Group>,
    /// Files whose name fits no format, or that cannot be told apart, with the reason.
    pub strange: Vec<(Found, String)>,
}

/// One folder or file name of a path.
#[derive(Debug, Clone)]
enum Part {
    Plain(String),
    /// With the parameters it holds, one for each group, and how a date is written.
    Pattern(Regex, Vec<(String, Option<DatePattern>)>),
}

#[derive(Debug, Clone)]
struct Pattern {
    absolute: bool,
    parts: Vec<Part>,
}

#[derive(Debug)]
enum Look {
    Inputs(Vec<(String, Pattern)>),
    Formats { folder: String, formats: FormatFolder },
}

/// What a service does with files, ready to use.
#[derive(Debug)]
pub struct Plan {
    pub service: Service,
    pub ir: PipelineIR,
    pub defaults: ProjectDefaults,
    look: Look,
}

/// Marks a parameter while the others are filled in; neither is possible in a path.
const OPEN: char = '\u{1}';
const CLOSE: char = '\u{2}';

fn sample(p: &ParamDef) -> String {
    match p.param_type {
        FieldType::Date => "2000-01-01",
        FieldType::Timestamp => "2000-01-01T00:00:00",
        FieldType::Int64 | FieldType::Decimal { .. } | FieldType::Double => "0",
        FieldType::Boolean => "true",
        FieldType::String => "x",
    }
    .to_string()
}

fn source_uri(s: &StageNode) -> Option<&str> {
    s.path_templates().first().copied().filter(|_| s.kind.type_name() == "source.file")
}

/// The parameters with a stand-in for those that only a file will give.
fn resolve_for_now(root: &Path, s: &Service, ir: &PipelineIR, env: &str) -> Result<ResolvedParams> {
    let open = ir.params.iter().filter(|p| p.default.is_none() && !s.params.iter().any(|(n, _)| *n == p.name));
    let given = open.map(|p| (p.name.clone(), sample(p))).collect();
    // The calendar need not have the year of a date that only stands in.
    let mut s = s.clone();
    s.calendar = Some(String::new());
    resolve_with(root, &s, ir, env, &given, None)
}

impl Pattern {
    /// `read` says which parameters come from the name of the file.
    fn new(uri: &str, resolved: &ResolvedParams, read: impl Fn(&str) -> Option<FieldType>) -> Result<Self> {
        let param = Regex::new(r"\$\{param\.([A-Za-z0-9_]+)(:[^{}]*)?\}").expect("valid regex");
        let marks = RefCell::new(Vec::new());
        let marked = param.replace_all(uri, |c: &regex::Captures| match read(&c[1]) {
            Some(_) => {
                // The notation may have a '/' in it, so the path only gets its place in the list.
                marks.borrow_mut().push((c[1].to_string(), c.get(2).map(|p| p.as_str()[1..].to_string())));
                format!("{OPEN}{}{CLOSE}", marks.borrow().len() - 1)
            }
            None => c[0].to_string(),
        });
        let filled = expand_uri_template(&marked, resolved)?;
        if filled.contains("://") {
            bail!("“{uri}” is not a file of this machine; for now a service can only wait for files on this machine or a network disk");
        }
        let mut parts = Vec::new();
        for text in filled.split('/').filter(|t| !t.is_empty() && *t != ".") {
            if !text.contains([OPEN, '*', '?']) {
                parts.push(Part::Plain(text.to_string()));
                continue;
            }
            let (mut regex, mut names, mut rest) = (String::from("^"), Vec::new(), text);
            while let Some(i) = rest.find([OPEN, '*', '?']) {
                regex += &regex::escape(&rest[..i]);
                let mark = rest[i..].chars().next().expect("just found");
                rest = &rest[i + mark.len_utf8()..];
                match mark {
                    '*' => regex += ".*",
                    '?' => regex += ".",
                    _ => {
                        let end = rest.find(CLOSE).expect("both marks are written together");
                        let (name, form): (String, Option<String>) = marks.borrow()[rest[..end].parse::<usize>()?].clone();
                        let kind = read(&name);
                        let date = match (&kind, form) {
                            (Some(FieldType::Date), form) => {
                                let form = form.as_deref().unwrap_or("yyyyMMdd");
                                Some(whole_day(form).map_err(|e| anyhow::anyhow!("{name} in “{uri}”: {e}"))?)
                            }
                            (_, Some(form)) => bail!("{name} in “{uri}” is not a date, so “:{form}” cannot be added"),
                            _ => None,
                        };
                        regex += &match (&date, &kind) {
                            (Some(d), _) => d.width().map_or("(.+?)".to_string(), |n| format!("(.{{{n}}})")),
                            (_, Some(FieldType::Int64)) => r"(\d+)".to_string(),
                            _ => "(.+?)".to_string(),
                        };
                        names.push((name, date));
                        rest = &rest[end + CLOSE.len_utf8()..];
                    }
                }
            }
            regex += &regex::escape(rest);
            parts.push(Part::Pattern(Regex::new(&(regex + "$"))?, names));
        }
        if parts.is_empty() {
            bail!("“{uri}” is not the path of a file");
        }
        Ok(Self { absolute: filled.starts_with('/'), parts })
    }

    fn params(&self) -> impl Iterator<Item = &str> {
        self.parts.iter().flat_map(|p| match p {
            Part::Pattern(_, names) => names.as_slice(),
            Part::Plain(_) => &[],
        }).map(|(name, _)| name.as_str())
    }

    fn files(&self, root: &Path) -> Vec<(String, BTreeMap<String, String>)> {
        let start = if self.absolute { "/" } else { "" };
        let mut at = vec![(start.to_string(), BTreeMap::new())];
        for (n, part) in self.parts.iter().enumerate() {
            let last = n + 1 == self.parts.len();
            let join = |dir: &str, name: &str| if dir.is_empty() || dir.ends_with('/') { format!("{dir}{name}") } else { format!("{dir}/{name}") };
            at = match part {
                Part::Plain(name) => at.into_iter().map(|(dir, known)| (join(&dir, name), known)).collect(),
                Part::Pattern(regex, names) => {
                    let mut next = Vec::new();
                    for (dir, known) in at {
                        for name in names_in(&root.join(&dir)) {
                            if last && !is_data(&name) {
                                continue;
                            }
                            if let Some(all) = regex.captures(&name).and_then(|c| agree(&known, names, &c)) {
                                next.push((join(&dir, &name), all));
                            }
                        }
                    }
                    next
                }
            };
        }
        at.retain(|(p, _)| root.join(p).is_file());
        at
    }
}

/// The parts read so far with those of one more name; `None` when the same part differs.
fn agree(known: &BTreeMap<String, String>, names: &[(String, Option<DatePattern>)], c: &regex::Captures) -> Option<BTreeMap<String, String>> {
    let mut all = known.clone();
    for (i, (name, date)) in names.iter().enumerate() {
        let value = match date {
            Some(d) => d.parse(&c[i + 1])?.date().to_string(),
            None => c[i + 1].to_string(),
        };
        if name == "biz_date" && value.parse::<NaiveDate>().is_err() {
            return None;
        }
        if all.insert(name.clone(), value.clone()).is_some_and(|old| old != value) {
            return None;
        }
    }
    Some(all)
}

/// How a date is written in a file name that is to give the date.
fn whole_day(form: &str) -> Result<DatePattern, String> {
    let has_time = DatePattern::for_writing(form)?.has_time();
    match DatePattern::from_letters(form) {
        Ok(d) if !has_time => Ok(d),
        _ => Err(format!("a date in a file name needs year, month and day and no time; “{form}” does not do")),
    }
}

fn names_in(dir: &Path) -> Vec<String> {
    let Ok(all) = fs::read_dir(dir) else { return Vec::new() };
    let mut names: Vec<String> = all.flatten().filter_map(|e| e.file_name().into_string().ok()).collect();
    names.sort();
    names
}

/// Hidden files are often half of a transfer; `.done` only marks another file.
fn is_data(name: &str) -> bool {
    !name.starts_with('.') && !name.ends_with(".done")
}

fn found(root: &Path, input: &str, path: String) -> Option<Found> {
    let m = fs::metadata(root.join(&path)).ok().filter(|m| m.is_file())?;
    let modified = m.modified().ok()?.duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64);
    Some(Found { input: input.to_string(), path, size: m.len(), modified })
}

impl Plan {
    pub fn load(root: &Path, service: Service, env: &str) -> Result<Self> {
        let defaults = ProjectDefaults::load_from_dir(root)?;
        let ir = compile(root, &service, &defaults)?;
        let resolved = resolve_for_now(root, &service, &ir, env)?;
        let look = match (&service.folder, &service.formats) {
            (Some(folder), Some(formats)) => {
                let folder = expand_uri_template(folder, &resolved)?;
                if folder.contains("://") {
                    bail!("folder “{folder}” is not a folder of this machine; for now a service can only wait for files on this machine or a network disk");
                }
                let formats = FormatFolder::load(formats, &defaults).context("formats")?;
                Look::Formats { folder: folder.trim_end_matches('/').to_string(), formats }
            }
            _ => {
                // What the service or the pipeline has a value for is not read from the name.
                let read = |name: &str| {
                    let p = ir.params.iter().find(|p| p.name == name)?;
                    let fixed = service.params.iter().any(|(n, _)| n == name) || (p.default.is_some() && name != "biz_date");
                    (!fixed).then(|| p.param_type.clone())
                };
                let mut all = Vec::new();
                for id in &service.input {
                    let Some(stage) = ir.stages.get(id) else { bail!("“{id}” in input is not a node of {}", service.pipe) };
                    if stage.remote.is_some() || stage.command.is_some() {
                        bail!("“{id}” in input does not read a file of this machine directly; for now a service can only wait for files on this machine or a network disk");
                    }
                    let Some(uri) = source_uri(stage) else { bail!("“{id}” in input is not a source.file") };
                    let worked_out = |p: &&ParamDef| p.param_type == FieldType::Date && p.default.as_deref().is_some_and(|d| DayWord::parse(d).is_some());
                    let by_param = ir.params.iter().filter(worked_out).any(|p| [":", "}"].iter().any(|end| uri.contains(&format!("${{param.{}{end}", p.name))) && read(&p.name).is_none());
                    let by_sys = uri.split("${sys.").skip(1).filter_map(|t| t.split(['}', ':']).next()).any(|k| k == "prev_biz_date" || DayWord::parse(k).is_some());
                    if by_param || by_sys {
                        bail!("the file name of “{id}” in input has a date worked out from biz_date, so a service cannot wait for it; wait for the file of the day itself");
                    }
                    all.push((id.clone(), Pattern::new(uri, &resolved, read).with_context(|| format!("“{id}” in input"))?));
                }
                Look::Inputs(all)
            }
        };
        Ok(Self { service, ir, defaults, look })
    }

    /// Every file that can start this service.
    pub fn scan(&self, root: &Path) -> Arrivals {
        let mut out = Arrivals::default();
        match &self.look {
            Look::Inputs(inputs) => {
                let mut groups: BTreeMap<String, Group> = BTreeMap::new();
                for (input, pattern) in inputs {
                    for (path, params) in pattern.files(root) {
                        let Some(f) = found(root, input, path) else { continue };
                        let key = params.iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join(";");
                        let g = groups.entry(key.clone()).or_insert_with(|| Group {
                            key,
                            label: label(&params, &self.service.name),
                            params,
                            ..Group::default()
                        });
                        g.files.push(f);
                    }
                }
                for mut g in groups.into_values() {
                    let has = |i: &str| g.files.iter().any(|f| f.input == i);
                    g.missing = inputs.iter().map(|(i, _)| i.clone()).filter(|i| !has(i)).collect();
                    out.groups.push(g);
                }
            }
            Look::Formats { folder, formats } => {
                let mut pieces: BTreeMap<String, (&FormatFile, Group)> = BTreeMap::new();
                for name in names_in(&root.join(folder)).into_iter().filter(|n| is_data(n)) {
                    let Some(f) = found(root, "", format!("{folder}/{name}")) else { continue };
                    match self.by_format(formats, &name) {
                        Ok((format, mut params)) => {
                            params.insert("file".to_string(), f.path.clone());
                            match format.piece(&name) {
                                None => out.groups.push(Group { key: f.path.clone(), label: name, params, files: vec![f], missing: Vec::new() }),
                                Some(p) => {
                                    params.remove("part");
                                    let key = format!("{folder}/{}", p.group);
                                    // The pipeline gets the first piece, and finds the others by itself.
                                    let new = || (format, Group { key: key.clone(), label: p.group, params, ..Group::default() });
                                    pieces.entry(key.clone()).or_insert_with(new).1.files.push(f);
                                }
                            }
                        }
                        Err(why) => out.strange.push((f, why)),
                    }
                }
                for (format, mut g) in pieces.into_values() {
                    let names: Vec<&str> = g.files.iter().map(|f| f.path.rsplit('/').next().unwrap_or_default()).collect();
                    match format.missing_pieces(&names, |marker| root.join(folder).join(marker).is_file()) {
                        Ok(missing) => {
                            g.missing = missing;
                            out.groups.push(g);
                        }
                        // More files would not make it whole.
                        Err(why) => out.strange.extend(g.files.into_iter().map(|f| (f, why.clone()))),
                    }
                }
            }
        }
        // Older days first, so that a newer row is not replaced by an older one.
        out.groups.sort_by(|a, b| (a.day(), &a.key).cmp(&(b.day(), &b.key)));
        out
    }

    fn by_format<'f>(&self, formats: &'f FormatFolder, name: &str) -> Result<(&'f FormatFile, BTreeMap<String, String>), String> {
        let format = match formats.find(name) {
            Fit::One(f) => f,
            Fit::None => return Err("no format file fits this file name".to_string()),
            Fit::Several(all) => return Err(format!("several format files fit this file name: {}", all.join(", "))),
        };
        let (file, parts) = formats.formats[format].choose(name, None)?;
        let text = |v: &PartValue| match v {
            PartValue::Text(t) => t.clone(),
            PartValue::Date(d) => d.to_string(),
        };
        let mut params: BTreeMap<String, String> = parts.iter().map(|(n, v)| (n.clone(), text(v))).collect();
        params.insert("format".to_string(), format.to_string());
        Ok((file, params))
    }

    /// Formats that send a file every day, by name. Without a date in the name nobody can tell.
    pub fn daily_formats(&self) -> Vec<&str> {
        let Look::Formats { formats, .. } = &self.look else { return Vec::new() };
        let daily = |f: &&ir::format::FormatFiles| {
            f.newest().name.as_ref().is_some_and(|n| n.sample().iter().any(|(p, v)| p == "biz_date" && matches!(v, PartValue::Date(_))))
        };
        formats.formats.iter().filter(|(_, f)| daily(f)).map(|(n, _)| n.as_str()).collect()
    }

    /// The parameters of one load.
    pub fn resolve(&self, root: &Path, env: &str, params: &BTreeMap<String, String>) -> Result<ResolvedParams> {
        let known = |n: &str| self.ir.params.iter().any(|p| p.name == n);
        let given = params.iter().filter(|(n, _)| known(n)).map(|(n, v)| (n.clone(), v.clone())).collect();
        let day = match params.get("biz_date") {
            Some(d) => d.parse().ok(),
            None => crate::live::biz_date(root, &self.service, &self.defaults)?,
        };
        resolve_with(root, &self.service, &self.ir, env, &given, day)
    }

    /// What a load writes. Two loads that write the same thing run one after the other.
    pub fn targets(&self, resolved: &ResolvedParams) -> Result<Vec<String>> {
        let mut out = Vec::new();
        for s in self.ir.stages.values() {
            let own = || format!("the SQL or log of {} itself", self.service.pipe);
            match &s.kind {
                StageKind::SinkDb { connection, table, pre_sql, post_sql, .. } => {
                    out.push(format!("{connection}: {}", expand_uri_template(table, resolved)?.to_lowercase()));
                    if !(pre_sql.is_empty() && post_sql.is_empty()) {
                        out.push(own());
                    }
                }
                StageKind::ExecDb { .. } | StageKind::TransformSurrogateKey { .. } => out.push(own()),
                StageKind::TransformScd2 { target_uri, .. } => out.push(expand_uri_template(target_uri, resolved)?),
                k if k.is_sink() => {
                    if let Some(uri) = s.path_templates().first() {
                        out.push(expand_uri_template(uri, resolved)?);
                    }
                }
                _ => {}
            }
        }
        out.sort();
        out.dedup();
        Ok(out)
    }

    pub fn format_folder(&self) -> Option<&str> {
        self.service.formats.as_deref()
    }

    /// The place where files are expected, for people.
    pub fn places(&self) -> Vec<String> {
        match &self.look {
            Look::Formats { folder, .. } => vec![format!("{folder}/")],
            Look::Inputs(all) => all
                .iter()
                .filter_map(|(id, _)| source_uri(self.ir.stages.get(id)?))
                .map(String::from)
                .collect(),
        }
    }
}

fn label(params: &BTreeMap<String, String>, otherwise: &str) -> String {
    let mut parts: Vec<&str> = params.get("biz_date").map(String::as_str).into_iter().collect();
    parts.extend(params.iter().filter(|(k, _)| *k != "biz_date").map(|(_, v)| v.as_str()));
    if parts.is_empty() { otherwise.to_string() } else { parts.join(" ") }
}

/// What keeps a service from taking files.
pub fn check(root: &Path, s: &Service, defaults: &ProjectDefaults, env: &str) -> Result<Vec<String>> {
    let mut out = Vec::new();
    let ir = compile(root, s, defaults)?;
    if ir.stages.values().any(|x| matches!(x.kind, StageKind::FlowInput { .. })) {
        out.push(format!("{} is a subflow. A service that waits for files needs an ordinary pipeline that reads the file with source.file", s.pipe));
        return Ok(out);
    }
    for id in &ir.topo_order {
        if matches!(&ir.stages[id].kind, StageKind::SinkDb { mode, .. } if mode == "insert") {
            out.push(format!(
                "“{id}”: a corrected file may come again, and mode = \"insert\" would double the rows. Use \"merge\" for master data and \"replace\" for daily details"
            ));
        }
    }
    let known = |n: &str| ir.params.iter().any(|p| p.name == n);
    for (name, _) in s.params.iter().filter(|(n, _)| !known(n)) {
        out.push(format!("“{name}” in [params] is not a parameter of {}", s.pipe));
    }
    if !out.is_empty() {
        return Ok(out);
    }
    let plan = Plan::load(root, s.clone(), env)?;
    // The parts that every file gives.
    let mut given: Vec<Vec<String>> = Vec::new();
    match &plan.look {
        Look::Inputs(inputs) => {
            let names = |p: &Pattern| {
                let mut n: Vec<String> = p.params().map(String::from).collect();
                n.sort();
                n.dedup();
                n
            };
            let all: Vec<Vec<String>> = inputs.iter().map(|(_, p)| names(p)).collect();
            if let Some(i) = all.iter().position(|n| *n != all[0]) {
                out.push(format!(
                    "the file names of “{}” and “{}” must have the same parameters, so that the service knows which files belong together; they have [{}] and [{}]",
                    s.input[0], s.input[i], all[0].join(", "), all[i].join(", ")
                ));
            }
            given.extend(all.into_iter().next());
        }
        Look::Formats { folder, formats } => {
            // A package is checked before the machine has all its folders.
            if ir::project_of(root) == root && !root.join(folder).is_dir() {
                out.push(format!("the folder where files arrive, {folder}, was not found"));
            }
            for need in ["file", "format"].iter().filter(|n| !known(n)) {
                out.push(format!("{} needs the parameter {need}, e.g. uri = \"${{param.file}}\" and format_file = \"{}/${{param.format}}.format.md\"", s.pipe, plan.format_folder().unwrap_or("formats")));
            }
            if formats.formats.is_empty() && formats.broken.is_empty() {
                out.push(format!("there are no format files (*.format.md) in {}", plan.format_folder().unwrap_or_default()));
            }
            for (name, e) in &formats.broken {
                out.push(format!("format file {name}: {e}"));
            }
            for (file, names) in formats.clashes() {
                out.push(format!("the file name {file} fits several format files: {}", names.join(", ")));
            }
            for (name, f) in &formats.formats {
                let Some(n) = &f.newest().name else {
                    out.push(format!("the format file {name} has no name, so the service cannot find it by file name"));
                    continue;
                };
                let mut parts: Vec<String> = n.sample().into_iter().map(|(p, _)| p).collect();
                parts.extend(["file", "format"].map(String::from));
                given.push(parts);
            }
        }
    }
    for p in ir.params.iter().filter(|p| p.from.is_some() && !s.params.iter().any(|(n, _)| *n == p.name)) {
        out.push(format!("the parameter “{}” takes its value from an earlier day, which is only for batch runs; give it a value in [params]", p.name));
    }
    let fixed = |p: &ParamDef| !p.is_open() || s.params.iter().any(|(n, _)| *n == p.name) || (p.name == "biz_date" && s.calendar.is_some());
    for p in ir.params.iter().filter(|p| !fixed(p)) {
        if given.iter().any(|g| !g.contains(&p.name)) {
            out.push(match p.name.as_str() {
                "biz_date" => "the file name has no date (biz_date); set a calendar such as calendar = \"hkg\", and the service uses the business day on which the file arrives".to_string(),
                n => format!("the pipeline needs the parameter “{n}”, which is not in the file name; put it in [params]"),
            });
        }
    }
    if out.is_empty() {
        engine::check_env(root, &ir, env)?;
        engine::check_formats(&ir)?;
    }
    Ok(out)
}

/// Files that decide how files are taken, apart from those that every service has. Code tables are
/// not among them: every load reads them again.
pub fn more_files(root: &Path, s: &Service) -> Vec<PathBuf> {
    let Some(f) = &s.formats else { return Vec::new() };
    let dir = root.join(f);
    let formats = names_in(&dir).into_iter().filter(|n| n.ends_with(".format.md")).map(|n| dir.join(n));
    // Its functions are part of every format.
    formats.chain([root.join(ir::format::COMMON)]).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_path_is_a_pattern() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        for f in ["in/HK/txn_2026-12-22.csv", "in/HK/txn_2026-12-22.csv.done", "in/JP/txn_2026-12-23.csv", "in/JP/txn_2026-13-01.csv", "in/JP/other.csv", "in/JP/.txn_2026-12-24.csv"] {
            fs::create_dir_all(root.join(f).parent().unwrap()).unwrap();
            fs::write(root.join(f), "x").unwrap();
        }
        let read = |n: &str| match n {
            "biz_date" => Some(FieldType::Date),
            "region" => Some(FieldType::String),
            _ => None,
        };
        let p = Pattern::new("in/${param.region}/txn_${param.biz_date:yyyy-MM-dd}.csv", &ResolvedParams::default(), read).unwrap();
        let all = p.files(root);
        let short: Vec<_> = all.iter().map(|(f, p)| (f.as_str(), p["region"].as_str(), p["biz_date"].as_str())).collect();
        assert_eq!(short, [("in/HK/txn_2026-12-22.csv", "HK", "2026-12-22"), ("in/JP/txn_2026-12-23.csv", "JP", "2026-12-23")]);
        // Without a pattern, a date in a name is 20261222; both ways give the same value.
        fs::write(root.join("in/JP/pay_20261224.csv"), "x").unwrap();
        for (uri, file) in [("in/JP/pay_${param.biz_date}.csv", "20261224"), ("in/JP/txn_${param.biz_date:yyyy-MM-dd}.csv", "2026-12-23")] {
            let found = Pattern::new(uri, &ResolvedParams::default(), read).unwrap().files(root);
            assert!(found.len() == 1 && found[0].0.contains(file) && found[0].1["biz_date"].starts_with("2026-12-2"), "{found:?}");
        }
        for (bad, why) in [("in/${param.biz_date:yyyyMM}.csv", "year, month and day"), ("in/${param.region:yyyy}.csv", "is not a date")] {
            assert!(format!("{:#}", Pattern::new(bad, &ResolvedParams::default(), read).unwrap_err()).contains(why));
        }
        assert_eq!(Pattern::new("in/JP/other.csv", &ResolvedParams::default(), read).unwrap().files(root).len(), 1);
        assert_eq!(Pattern::new("in/JP/t*.csv", &ResolvedParams::default(), read).unwrap().files(root).len(), 2);
        assert!(Pattern::new("s3://b/x.csv", &ResolvedParams::default(), read).is_err());
    }
}
