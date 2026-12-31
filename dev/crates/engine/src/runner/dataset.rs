//! The files of datasets: which days there are, which file a node takes, and what is deleted.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;

use datafusion::common::config::TableParquetOptions;
use ir::dataset::{dataset_nodes, is_part, LATEST};
use ir::{DatasetUse, ProjectDefaults};

use super::parquet::Footer;
use super::*;

/// In the Parquet file of a dataset: the columns with personal data, as a JSON list.
const PII_KEY: &str = "clearpipe.pii";

/// What a dataset has for one business date.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatasetDay {
    /// `20261222`, or `latest` for a dataset without dates.
    pub day: String,
    /// The parts with their files. A day that is one file has no name for it.
    pub files: Vec<(Option<String>, PathBuf)>,
}

fn is_day(name: &str) -> bool {
    name == LATEST || name.len() == 8 && name.bytes().all(|b| b.is_ascii_digit()) && ir::dates::parse_day(name).is_some()
}

/// The days in the folder of a dataset, the oldest first. Other files there are left alone.
pub fn dataset_days(folder: &Path) -> Result<Vec<DatasetDay>> {
    let mut days: std::collections::BTreeMap<String, DatasetDay> = Default::default();
    for name in names_in(folder)? {
        let path = folder.join(&name);
        let stem = name.strip_suffix(".parquet");
        let day = stem.unwrap_or(&name);
        if !is_day(day) {
            continue;
        }
        let mut files = Vec::new();
        if stem.is_some() {
            files.push((None, path));
        } else if path.is_dir() {
            for f in names_in(&path)? {
                if let Some(p) = f.strip_suffix(".parquet").filter(|p| is_part(p)) {
                    files.push((Some(p.to_string()), path.join(&f)));
                }
            }
        }
        if !files.is_empty() {
            let entry = days.entry(day.to_string()).or_insert_with(|| DatasetDay { day: day.to_string(), files: Vec::new() });
            entry.files.extend(files);
            entry.files.sort();
        }
    }
    Ok(days.into_values().collect())
}

fn names_in(folder: &Path) -> Result<Vec<String>> {
    match fs::read_dir(folder) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(e).with_context(|| format!("cannot list '{}'", folder.display())),
        Ok(all) => Ok(all.filter_map(|e| Some(e.ok()?.file_name().to_string_lossy().into_owned())).collect()),
    }
}

/// Where the datasets of an environment are. Each prefix can have a folder of its own.
pub struct DatasetPlaces<'a> {
    settings: &'a ir::DatasetSettings,
    /// By what is written in `clearpipe.toml`. One that needs a parameter which this pipeline does not
    /// have only matters to those who use it.
    roots: BTreeMap<String, Result<PathBuf, String>>,
    /// Where datasets were written before, or are when nobody says it.
    others: BTreeSet<PathBuf>,
}

/// The folders in which datasets were written so far, in the state of the environment. Without it,
/// nobody would notice days that stay behind when `dir` is changed.
const WRITTEN: &str = "dataset_folders.json";

fn written_before(state: &Path) -> BTreeSet<PathBuf> {
    fs::read_to_string(state.join(WRITTEN)).ok().and_then(|t| serde_json::from_str(&t).ok()).unwrap_or_default()
}

impl<'a> DatasetPlaces<'a> {
    pub fn new(defaults: &'a ProjectDefaults, resolved: &ResolvedParams) -> Self {
        let project = ir::project_of(&defaults.root);
        let env = resolved.sys.get("env").map_or("dev", String::as_str);
        let root = |dir: &str| {
            let base = expand_uri_template(dir, resolved).map_err(|e| e.to_string())?;
            Ok(if dir.starts_with("${") { PathBuf::from(base) } else { project.join(base) }.join(env))
        };
        let roots: BTreeMap<_, _> = defaults.dataset.dirs().map(|d| (d.to_string(), root(d))).collect();
        let mut others: BTreeSet<PathBuf> = roots.values().filter_map(|r| r.as_ref().ok().cloned()).collect();
        others.insert(project.join(ir::dataset::DIR).join(env));
        if !resolved.state_dir.as_os_str().is_empty() {
            others.extend(written_before(&resolved.state_dir));
        }
        Self { settings: &defaults.dataset, roots, others }
    }

    /// The folder for all datasets with the prefix of `name`.
    pub fn root(&self, name: &str) -> Result<&Path> {
        let dir = self.settings.dir_of(name);
        match self.roots.get(dir) {
            Some(Ok(p)) => Ok(p),
            Some(Err(e)) => bail!("[dataset] dir = \"{dir}\": {e}"),
            None => bail!("[dataset] dir = \"{dir}\" is not known"),
        }
    }

    pub fn folder(&self, name: &str) -> Result<PathBuf> {
        Ok(self.root(name)?.join(name.replace('.', "/")))
    }

    /// Every dataset with files where they belong, by name.
    pub fn names(&self) -> Result<Vec<String>> {
        let mut out = BTreeSet::new();
        for (dir, root) in &self.roots {
            let root = root.as_ref().map_err(|e| anyhow::anyhow!("[dataset] dir = \"{dir}\": {e}"))?;
            for prefix in names_in(root)?.into_iter().filter(|p| self.root(p).is_ok_and(|r| r == root)) {
                for name in names_in(&root.join(&prefix)).unwrap_or_default() {
                    let full = format!("{prefix}.{name}");
                    if ir::dataset::is_name(&full) && !dataset_days(&root.join(&prefix).join(&name)).unwrap_or_default().is_empty() {
                        out.insert(full);
                    }
                }
            }
        }
        Ok(out.into_iter().collect())
    }

    /// Days of a dataset that lie in another folder and not where it is read, as after a change of `dir`.
    pub fn left_behind(&self, name: &str) -> Vec<(PathBuf, Vec<String>)> {
        let Ok(folder) = self.folder(name) else { return Vec::new() };
        let here: BTreeSet<String> = dataset_days(&folder).unwrap_or_default().into_iter().map(|d| d.day).collect();
        let place = |root: &PathBuf| {
            let other = root.join(name.replace('.', "/"));
            // The same folder can be written in two ways.
            if other == folder || ir::canonical(&other).ok().is_some_and(|o| ir::canonical(&folder).is_ok_and(|f| f == o)) {
                return None;
            }
            let days: Vec<String> = dataset_days(&other).ok()?.into_iter().map(|d| d.day).filter(|d| !here.contains(d)).collect();
            (!days.is_empty()).then_some((other, days))
        };
        self.others.iter().filter_map(place).collect()
    }

    /// The same for people. `None`: nothing was left behind.
    pub fn left_behind_note(&self, name: &str) -> Option<String> {
        let all = self.left_behind(name);
        let (from, days) = all.first()?;
        let to = self.folder(name).ok()?;
        Some(format!(
            "dataset '{name}': {} days are still in '{}' and are not read; move them to '{}'",
            days.len(),
            from.display(),
            to.display()
        ))
    }
}

/// Remember where the datasets of this run went.
pub(super) fn remember_folders(ir: &PipelineIR, resolved: &ResolvedParams) -> Result<()> {
    let places = DatasetPlaces::new(&ir.defaults, resolved);
    let known = written_before(&resolved.state_dir);
    let mut all = known.clone();
    for d in ir.stages.values().filter(|s| s.kind.is_sink()).filter_map(|s| s.dataset.as_ref()) {
        all.insert(places.root(&d.name)?.to_path_buf());
    }
    if all.len() == known.len() || resolved.state_dir.as_os_str().is_empty() {
        return Ok(());
    }
    fs::create_dir_all(&resolved.state_dir)?;
    // Another run may write it too; what one of them loses is added by its next run.
    let mut file = tempfile::NamedTempFile::new_in(&resolved.state_dir)?;
    file.write_all(serde_json::to_string_pretty(&all)?.as_bytes())?;
    file.persist(resolved.state_dir.join(WRITTEN))?;
    Ok(())
}

/// A path that a dataset node stands for, taken apart.
struct Place<'a> {
    folder: &'a Path,
    day: &'a str,
    part: Option<&'a str>,
}

impl<'a> Place<'a> {
    fn of(d: &DatasetUse, path: &'a str) -> Result<Self> {
        let p = Path::new(path);
        let text = |p: &'a Path| p.file_name().and_then(|n| n.to_str()).unwrap_or_default();
        let (part, at) = match &d.part {
            Some(_) => (Some(text(p).trim_end_matches(".parquet")), p.parent().unwrap_or(p)),
            None => (None, p),
        };
        let day = text(at).trim_end_matches(".parquet");
        if let (Some(p), Some(raw)) = (part, &d.part) {
            // A `/` in the value would have made one more folder.
            if !is_part(p) || !is_day(day) {
                bail!("part = \"{raw}\" gives '{p}', which cannot be the name of a file; use letters, digits, - and _");
            }
        }
        if !is_day(day) {
            bail!("date = \"{}\" gives '{day}', which is not a date", d.date.as_deref().unwrap_or("${param.biz_date}"));
        }
        Ok(Self { folder: at.parent().unwrap_or(Path::new("")), day, part })
    }
}

/// The files that a source reads.
pub(super) fn files_of(d: &DatasetUse, path: &str) -> Result<Vec<PathBuf>> {
    let place = Place::of(d, path)?;
    let days = dataset_days(place.folder)?;
    let undated = |x: &&DatasetDay| x.day == LATEST && days.len() == 1;
    let Some(found) = days.iter().find(|x| x.day == place.day).or_else(|| days.first().filter(undated)) else {
        let known = match days.len() {
            0 => format!("it has no data yet in '{}'", place.folder.display()),
            n => {
                let newest: Vec<&str> = days.iter().rev().take(10).map(|x| x.day.as_str()).collect();
                format!("it has {n} days, the newest are: {}", newest.join(", "))
            }
        };
        bail!("DATASET_DAY_MISSING: dataset '{}' has nothing for {}; {known}", d.name, place.day);
    };
    if found.files.iter().any(|(p, _)| p.is_none()) && found.files.len() > 1 {
        bail!("{}", both_kinds(&d.name, place.folder, &found.day));
    }
    let files: Vec<PathBuf> = match place.part {
        None => found.files.iter().map(|(_, f)| f.clone()).collect(),
        Some(part) => found.files.iter().filter(|(p, _)| p.as_deref() == Some(part)).map(|(_, f)| f.clone()).collect(),
    };
    if files.is_empty() {
        let parts: Vec<&str> = found.files.iter().filter_map(|(p, _)| p.as_deref()).collect();
        let has = if parts.is_empty() { "it was written without 'part'".to_string() } else { format!("it has: {}", parts.join(", ")) };
        bail!("DATASET_PART_MISSING: dataset '{}' has no part '{}' for {}; {has}", d.name, place.part.unwrap_or_default(), found.day);
    }
    Ok(files)
}

fn both_kinds(name: &str, folder: &Path, day: &str) -> String {
    let at = folder.join(day);
    format!(
        "dataset '{name}' has '{0}.parquet' (written without 'part') and the folder '{0}/' (written with 'part') for the same day, so \
         rows could count twice; delete the one that is no longer right",
        at.display()
    )
}

/// A day must not be there twice, once as a whole and once in parts.
pub(super) fn check_target(d: &DatasetUse, path: &str) -> Result<()> {
    let place = Place::of(d, path)?;
    let days = dataset_days(place.folder)?;
    let other = |f: &(Option<String>, PathBuf)| f.0.is_some() != place.part.is_some();
    if days.iter().any(|x| x.day == place.day && x.files.iter().any(other)) {
        bail!("{}", both_kinds(&d.name, place.folder, place.day));
    }
    Ok(())
}

/// Delete the days that are more than `keep` days older than the newest one. The day just written
/// stays, however old it is.
///
/// A day after today does not count as the newest: one run with a mistyped year would otherwise
/// delete the whole history. Tomorrow still counts, for a machine in another time zone.
pub(super) fn delete_old_days(d: &DatasetUse, path: &str, keep: u32) -> Result<()> {
    delete_days_before(d, path, keep, chrono::Local::now().date_naive() + chrono::Days::new(1))
}

fn delete_days_before(d: &DatasetUse, path: &str, keep: u32, latest: chrono::NaiveDate) -> Result<()> {
    let place = Place::of(d, path)?;
    let days = dataset_days(place.folder)?;
    let date = |x: &DatasetDay| ir::dates::parse_day(&x.day);
    let Some(newest) = days.iter().filter_map(date).filter(|d| *d <= latest).max() else { return Ok(()) };
    for old in days.iter().filter(|x| x.day != place.day && date(x).is_some_and(|d| (newest - d).num_days() > i64::from(keep))) {
        for (_, f) in &old.files {
            fs::remove_file(f).with_context(|| format!("cannot delete '{}'", f.display()))?;
        }
        // It stays when something else is in it.
        let folder = place.folder.join(&old.day);
        if folder.is_dir() && names_in(&folder)?.iter().all(|n| n == "_manifest.json") {
            let _ = fs::remove_file(folder.join("_manifest.json"));
            let _ = fs::remove_dir(&folder);
        }
    }
    Ok(())
}

/// Options for a file that carries the names of its columns with personal data.
pub(super) fn marked(pii: &[String]) -> Option<(String, TableParquetOptions)> {
    if pii.is_empty() {
        return None;
    }
    let list = serde_json::to_string(pii).ok()?;
    let mut options = TableParquetOptions::default();
    options.key_value_metadata.insert(PII_KEY.to_string(), Some(list.clone()));
    Some((list, options))
}

pub(super) fn key_value(list: String) -> KeyValue {
    KeyValue::new(PII_KEY.to_string(), list)
}

/// The columns with personal data that the file itself names.
pub(crate) fn marks_in(f: &Footer) -> Vec<String> {
    let all = f.meta.file_metadata().key_value_metadata();
    let own = all.into_iter().flatten().find(|k| k.key == PII_KEY).and_then(|k| k.value.as_deref());
    own.and_then(|v| serde_json::from_str(v).ok()).unwrap_or_default()
}

/// Personal data as the pipeline and the files of its datasets tell. A file may be older than the
/// pipeline that writes it now.
pub(super) fn lineage(ir: &PipelineIR, resolved: &ResolvedParams) -> PiiLineageReport {
    let mut more: Vec<(&str, Vec<String>)> = Vec::new();
    for s in ir.stages.values() {
        let (Some(d), StageKind::SourceParquet { uri, .. }) = (&s.dataset, &s.kind) else { continue };
        let Ok(path) = expand_uri_template(uri, resolved) else { continue };
        let files = files_of(d, &path).unwrap_or_default();
        let marks: BTreeSet<String> = files.iter().filter_map(|f| Footer::read(f).ok()).flat_map(|f| marks_in(&f)).collect();
        if marks.iter().any(|m| !d.pii.contains(m)) {
            more.push((&s.id, marks.into_iter().collect()));
        }
    }
    if more.is_empty() {
        return analyze_pii_lineage(ir);
    }
    let mut marked = ir.clone();
    for (id, marks) in more {
        if let Some(d) = marked.stages.get_mut(id).and_then(|s| s.dataset.as_mut()) {
            d.pii.extend(marks);
        }
    }
    analyze_pii_lineage(&marked)
}

/// The newest file of a dataset in any environment, to tell its columns before a run.
fn newest_file(name: &str, defaults: &ProjectDefaults) -> Option<Footer> {
    let dir = defaults.dataset.dir_of(name);
    if dir.contains("${") {
        return None;
    }
    let base = ir::project_of(&defaults.root).join(dir);
    let of_env = |env: String| dataset_days(&base.join(env).join(name.replace('.', "/"))).ok()?.pop();
    let newest = names_in(&base).ok()?.into_iter().filter_map(of_env).max_by(|a, b| a.day.cmp(&b.day))?;
    Footer::read(&newest.files.first()?.1).ok()
}

/// The columns of a dataset with types as far as they are known: from the pipeline that writes it,
/// otherwise from its newest file.
pub(crate) fn expected_columns(d: &DatasetUse, defaults: &ProjectDefaults) -> Vec<(String, Option<FieldType>)> {
    if !d.columns.is_empty() && d.columns.iter().all(|c| c.1.is_some()) {
        return d.columns.clone();
    }
    let Some(f) = newest_file(&d.name, defaults) else { return d.columns.clone() };
    let in_file = |n: &str| f.schema.field_with_name(n).ok().and_then(|c| field_type_of(c.data_type()));
    match d.columns.is_empty() {
        true => f.schema.fields().iter().map(|c| (c.name().clone(), field_type_of(c.data_type()))).collect(),
        false => d.columns.iter().map(|(n, t)| (n.clone(), t.clone().or_else(|| in_file(n)))).collect(),
    }
}

/// Stop for a dataset that nobody writes and that has no files, and for columns it does not have.
pub(super) fn check_datasets(p: &PipelineIR, resolved: &ResolvedParams) -> Result<()> {
    let mut known = None;
    let mut filled = None;
    for (id, s) in &p.stages {
        let Some(d) = s.dataset.as_ref().filter(|_| s.kind.is_source()) else { continue };
        let known = known.get_or_insert_with(|| dataset_nodes(&p.defaults));
        if known.get(&d.name).is_none_or(|n| n.writers.is_empty()) {
            let days = DatasetPlaces::new(&p.defaults, resolved).folder(&d.name).and_then(|f| dataset_days(&f));
            if days.is_ok_and(|x| x.is_empty()) {
                let names: Vec<&str> = known.iter().filter(|(_, n)| !n.writers.is_empty()).map(|(n, _)| n.as_str()).collect();
                let names = if names.is_empty() { "none".to_string() } else { names.join(", ") };
                bail!("stage '{id}': no pipeline in pipelines/ writes dataset '{}'; those that are written: {names}", d.name);
            }
        }
        if d.columns.is_empty() {
            let columns = expected_columns(d, &p.defaults);
            if let Some(d) = filled.get_or_insert_with(|| p.clone()).stages.get_mut(id).and_then(|s| s.dataset.as_mut()) {
                d.columns = columns;
            }
        }
    }
    if let Some(p) = filled {
        p.check_columns()?;
    }
    Ok(())
}
