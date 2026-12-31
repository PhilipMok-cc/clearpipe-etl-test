//! From the design of one project to the runs of another: a baseline is checked and named here, a
//! package carries it, and a machine that is set to deploy only takes its design from nowhere else.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::{bail, Context, Result};
use engine::TestStatus;
use ir::{compile_pipeline, lint_pipeline, LintSeverity, PipelineIR, ProjectDefaults};
use pipemd::parse_pipe_md;
use scheduler::project::secret_env;
use scheduler::{Project, Scheduler};
use serde::Serialize;
use serde_json::{json, Value};
use versions::{About, File, How, Need, Package, State};

use crate::history::{change, key_of, main_file};

/// What the checks of a whole project found.
#[derive(Debug, Default, Serialize)]
pub struct Checked {
    /// Each keeps it from becoming a baseline, or from being installed.
    pub problems: Vec<Problem>,
    /// What a person should know: what will not work in another environment.
    pub notes: Vec<Problem>,
    pub pipelines: usize,
    pub schedules: usize,
    pub services: usize,
    pub tests: usize,
    pub skipped: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Problem {
    pub file: String,
    pub text: String,
}

/// The name of a project is that of its folder.
pub fn project_name(root: &Path) -> String {
    let full = root.canonicalize().unwrap_or_else(|_| root.to_path_buf());
    full.file_name().map_or("project".to_string(), |n| n.to_string_lossy().into_owned())
}

fn text(files: &BTreeMap<String, File>, path: &str) -> String {
    files.get(path).map(|f| String::from_utf8_lossy(&f.bytes).into_owned()).unwrap_or_default()
}

/// Every environment that the design has settings for.
fn environments(files: &BTreeMap<String, File>) -> BTreeSet<String> {
    let mut all = BTreeSet::new();
    for path in files.keys().filter(|p| p.starts_with("params/") || *p == "connections.toml") {
        let doc: toml_edit::DocumentMut = text(files, path).parse().unwrap_or_default();
        all.extend(doc.iter().filter(|(_, v)| v.is_table_like()).map(|(k, _)| k.to_string()));
    }
    all
}

/// Check all design files in `folder` for the environment `env`, and run the tests when asked to.
pub async fn check(folder: &Path, files: &BTreeMap<String, File>, env: &str, tests: bool) -> Checked {
    let mut c = Checked::default();
    let problem = |file: &str, e: &anyhow::Error| Problem { file: file.to_string(), text: format!("{e:#}") };
    let defaults = match scheduler::project::defaults(folder) {
        Ok(d) => d,
        Err(e) => {
            c.problems.push(problem("clearpipe.toml", &e));
            return c;
        }
    };
    let with = |ends: &'static str| files.keys().filter(move |p| p.ends_with(ends));

    let folders: BTreeSet<&str> = with(".format.md").filter_map(|p| Some(p.rsplit_once('/')?.0)).collect();
    for f in folders {
        match engine::check_format_folder(f, &defaults) {
            Ok((_, wrong)) => c.problems.extend(wrong.iter().map(|(n, e)| problem(&format!("{f}/{n}"), e))),
            Err(e) => c.problems.push(problem(f, &e)),
        }
        let rules = engine::check_rules_folder(f, &defaults);
        c.problems.extend(rules.iter().filter_map(|(n, r)| Some(problem(&format!("{f}/{n}"), r.as_ref().err()?))));
    }
    let envs = environments(files);
    for path in files.keys().filter(|p| p.starts_with("params/")) {
        let name = path.trim_start_matches("params/").trim_end_matches(".toml");
        let raw = text(files, path);
        let own: toml_edit::DocumentMut = raw.parse().unwrap_or_default();
        let wrong = envs.iter().filter(|e| own.contains_key(e)).find_map(|e| ir::params::param_set_values(&raw, name, e).err());
        c.problems.extend(wrong.or_else(|| raw.parse::<toml_edit::DocumentMut>().err().and_then(|_| ir::params::param_set_values(&raw, name, env).err())).map(|e| problem(path, &e.into())));
    }
    for (id, cal) in scheduler::calendar::load_calendars(folder) {
        c.problems.extend(cal.err().map(|text| Problem { file: format!("calendars/{id}.toml"), text }));
    }

    for path in with(".pipe.md") {
        c.pipelines += 1;
        let compile = || -> Result<PipelineIR> {
            let p = compile_pipeline(&parse_pipe_md(&text(files, path))?, &defaults)?;
            engine::check_env(folder, &p, env)?;
            engine::check_formats(&p)?;
            Ok(p)
        };
        let compiled = match compile() {
            Ok(p) => Box::pin(engine::check_expressions(folder, &p, env)).await.map(|()| p),
            e => e,
        };
        let p = match compiled {
            Ok(p) => p,
            Err(e) => {
                c.problems.push(problem(path, &e));
                continue;
            }
        };
        c.problems.extend(lint_pipeline(&p).into_iter().filter(|d| d.severity == LintSeverity::Error).map(|d| Problem { file: path.clone(), text: format!("{} ({}): {}", d.code, d.stage, d.message) }));
        if !tests {
            continue;
        }
        for other in envs.iter().filter(|e| *e != env) {
            if let Err(e) = engine::check_env(folder, &p, other) {
                c.notes.push(Problem { file: path.clone(), text: format!("cannot run in the environment {other}: {e:#}") });
            }
        }
        match engine::run_pipeline_tests(&p).await {
            Err(e) => c.problems.push(problem(path, &e)),
            Ok(all) => {
                for o in all {
                    match o.status {
                        TestStatus::Passed => c.tests += 1,
                        TestStatus::Skipped(_) => c.skipped += 1,
                        TestStatus::Failed(why) => c.problems.push(Problem { file: path.clone(), text: format!("the test {} fails: {why}", o.id) }),
                    }
                }
            }
        }
    }

    match Project::of_design(folder) {
        Err(e) => c.problems.push(problem("clearpipe.toml", &e)),
        Ok(mut project) => {
            project.settings.env = env.to_string();
            for l in project.load_all() {
                c.schedules += 1;
                let file = format!("schedules/{}.sched.md", l.id);
                match &l.parsed {
                    Err(e) => c.problems.push(Problem { file, text: e.clone() }),
                    Ok((s, _)) => c.problems.extend(project.issues(s).into_iter().filter(|i| !i.here).map(|i| Problem { file: file.clone(), text: i.job.map_or(i.text.clone(), |j| format!("{j}: {}", i.text)) })),
                }
            }
        }
    }
    let defaults = ProjectDefaults::load_from_dir(folder).unwrap_or_default();
    for (id, d) in compare::def::load_all(folder) {
        if let Err(e) = d.and_then(|d| d.compile(&defaults)) {
            c.problems.push(problem(&format!("compares/{id}.compare.md"), &e));
        }
    }
    for s in service::def::load_all(folder) {
        c.services += 1;
        c.problems.extend(service::live::check(folder, &s.id, env).into_iter().map(|text| Problem { file: format!("services/{}.svc.md", s.id), text }));
    }
    c
}

/// The environment variables that the design asks for.
fn needs(folder: &Path, files: &BTreeMap<String, File>) -> Vec<Need> {
    let mut all: BTreeSet<Need> = BTreeSet::new();
    let mut need = |name: String, env: &str, what: &str| _ = all.insert(Need { name, env: env.to_string(), what: what.to_string() });
    let envs = environments(files);
    for env in &envs {
        for (connection, v) in crate::config::secrets(folder, env) {
            need(v["name"].as_str().unwrap_or_default().to_string(), env, &connection);
        }
    }
    let secret = regex::Regex::new(r"\$\{secret\.([^}:\s]+)").expect("a pattern");
    for path in files.keys().filter(|p| !p.starts_with("scripts/")) {
        for m in secret.captures_iter(&text(files, path)) {
            need(secret_env(&m[1]), "", path);
        }
    }
    let channel = |to: &String| (!to.contains('@')).then(|| secret_env(to));
    let defaults = ProjectDefaults::load_from_dir(folder).unwrap_or_default();
    for t in defaults.targets().filter_map(channel) {
        need(t, "", "clearpipe.toml");
    }
    for path in files.keys().filter(|p| p.ends_with(".pipe.md")) {
        let Some(p) = parse_pipe_md(&text(files, path)).ok().and_then(|d| compile_pipeline(&d, &defaults).ok()) else { continue };
        for s in p.stages.values().filter_map(|s| s.command.as_ref()).flat_map(|c| &c.secret) {
            need(secret_env(s), "", path);
        }
        if !ir::analyze_pii_lineage(&p).stage_pii.is_empty() {
            need("CLEARPIPE_PII_KEY".into(), "", path);
        }
    }
    if let Ok(project) = Project::of_design(folder) {
        for (s, _) in project.load_all().into_iter().filter_map(|l| l.parsed.ok()) {
            let file = format!("schedules/{}.sched.md", s.id);
            s.jobs.iter().flat_map(|j| &j.secret).for_each(|n| need(secret_env(n), "", &file));
            s.alert.iter().flatten().filter_map(channel).for_each(|n| need(n, "", &file));
        }
        if project.settings.mail.is_some_and(|m| m.user.is_some()) {
            need(scheduler::alert::MAIL_PASSWORD.to_string(), "", "clearpipe.toml");
        }
    }
    for s in service::def::load_all(folder) {
        let Ok(s) = service::def::load(folder, &s.id) else { continue };
        let file = format!("services/{}.svc.md", s.id);
        s.callers.iter().for_each(|n| need(n.clone(), "", &file));
        s.alert.iter().chain(&s.notify).filter_map(channel).for_each(|n| need(n, "", &file));
    }
    // One place is enough to see what it is for.
    let mut out: Vec<Need> = Vec::new();
    for n in all {
        if !out.iter().any(|o| o.name == n.name && (o.env.is_empty() || o.env == n.env)) {
            out.push(n);
        }
    }
    out
}

// ---- making a baseline ----

fn designed_here(root: &Path) -> Result<()> {
    if !ir::defaults::deploy_only() {
        return Ok(());
    }
    match versions::installed(root)? {
        Some(i) => bail!("this machine only takes packages (deploy_only), and works with {}. Change the design in the project where it is made, and install a new package", i.name),
        None => bail!("this machine only takes packages (deploy_only). Install one to begin"),
    }
}

/// Check the design as it is now. With a name, and when nothing is wrong, it becomes a baseline.
pub async fn baseline(root: &Path, env: &str, named: Option<(&str, &str)>) -> Result<Value> {
    designed_here(root)?;
    let (id, files, left_out) = {
        let s = crate::history::store(root)?;
        if let Some((name, _)) = named {
            s.is_free(name)?;
        }
        let left_out = s.record(&How::Outside)?;
        let id = s.latest()?.context("there are no versions yet")?;
        if let (Some(_), Some(b)) = (named, s.baselines()?.iter().find(|b| b.id == id)) {
            bail!("nothing has changed since the baseline {}", b.name);
        }
        let files = s.files(&id)?;
        (id, files, left_out)
    };
    // Checked apart, so that nobody can change it meanwhile, and what is checked is what gets the name.
    let p = Package::new("", "check", chrono::Local::now().fixed_offset(), About::default(), files);
    let folder = versions::on_trial(root, &p)?;
    let mut c = check(folder.path(), &p.files, env, true).await;
    c.problems.extend(left_out.into_iter().map(|l| Problem { file: l.file, text: format!("no version can be made of it: {}", l.why) }));
    let needs = needs(folder.path(), &p.files);
    let made = match named {
        Some((name, note)) if c.problems.is_empty() => {
            let about = About { note: note.trim().to_string(), program: env!("CARGO_PKG_VERSION").to_string(), pipelines: c.pipelines, tests: c.tests, needs: needs.clone() };
            crate::history::store(root)?.name_version(&id, name, &about)?;
            Some(name)
        }
        _ => None,
    };
    Ok(json!({ "checked": c, "needs": needs, "made": made }))
}

/// The package of a baseline.
pub fn package(root: &Path, name: &str) -> Result<Package> {
    let s = crate::history::store(root)?;
    let b = s.baseline(name)?;
    Ok(Package::new(&project_name(root), name, b.at, b.about, s.files(&b.id)?))
}

/// What there is: the baselines made here, or the packages installed here.
pub fn overview(root: &Path, env: &str) -> Result<Value> {
    let installed = versions::installed(root)?;
    let s = crate::history::store(root)?;
    let latest = s.latest()?;
    let baselines: Vec<Value> = s.baselines()?.into_iter().map(|b| {
        let mut v = json!(b);
        v["now"] = json!(Some(&b.id) == latest.as_ref());
        v
    }).collect();
    let kept: Vec<Value> = versions::kept(root)?.into_iter().map(|i| {
        json!({ "name": i.name, "at": i.made_at, "note": i.about.note, "project": i.project, "fingerprint": i.fingerprint, "needs": set(root, &i.about.needs, env), "now": installed.as_ref().is_some_and(|n| n.name == i.name) })
    }).collect();
    let (touched, problem) = match installed.as_ref().map(|i| versions::changed(root, &i.name)) {
        Some(Ok(t)) => (t, None),
        Some(Err(e)) => (Vec::new(), Some(format!("{e:#}"))),
        None => (Vec::new(), None),
    };
    Ok(json!({ "project": project_name(root), "env": env, "locked": ir::defaults::deploy_only(), "installed": installed, "touched": touched, "problem": problem, "baselines": baselines, "packages": kept }))
}

/// The variables that this environment needs, and whether this program has them. Never what they hold.
fn set(root: &Path, needs: &[Need], env: &str) -> Vec<Value> {
    let here = needs.iter().filter(|n| n.env.is_empty() || n.env == env);
    here.map(|n| json!({ "name": n.name, "what": n.what, "set": connectors::secrets::place(root, &n.name).is_some() })).collect()
}

// ---- installing ----

/// Install a package, or choose one again. Without `agreed` this only says what it would do; with
/// the `stamp` of that answer it does it.
pub async fn install(scheduler: &Scheduler, env: &str, p: &Package, agreed: Option<&str>) -> Result<Value> {
    let root = scheduler.project().root.clone();
    let root = root.as_path();
    let before = versions::installed(root)?;
    let own = |f: &String| (f.starts_with("pipelines/") && !f.starts_with("pipelines/example.pipe.")) || ["schedules/", "services/", "formats/"].iter().any(|d| f.starts_with(d));
    let checked = {
        let folder = versions::on_trial(root, p)?;
        check(folder.path(), &p.files, env, false).await
    };
    if let Some(first) = checked.problems.first() {
        let more = checked.problems.len() - 1;
        let more = if more > 0 { format!(" (and {more} more)") } else { String::new() };
        bail!("{} cannot run here in the environment {env}. {}: {}{more}", p.info.name, first.file, first.text);
    }

    let s = crate::history::store(root)?;
    let left_out = s.record(&How::Outside)?;
    let latest = s.latest()?;
    let now = match &latest {
        Some(id) => s.files(id)?,
        None => BTreeMap::new(),
    };
    let differs: BTreeMap<String, Option<File>> = p.files.keys().chain(now.keys()).filter(|f| p.files.get(*f) != now.get(*f)).map(|f| (f.clone(), p.files.get(f).cloned())).collect();
    if let Some(l) = left_out.iter().find(|l| differs.contains_key(&l.file) || p.files.contains_key(&l.file)) {
        bail!("{} would be lost, because no version can be made of it: {}", l.file, l.why);
    }
    // What somebody made here since the last package, and what this one does not have. It is a
    // version already, so it can be found again.
    let made_here = match &before {
        Some(b) => versions::changed(root, &b.name).unwrap_or_else(|_| now.keys().cloned().collect()),
        None => now.keys().filter(|f| own(f)).cloned().collect(),
    };
    let lost: Vec<&String> = made_here.iter().filter(|f| differs.contains_key(*f)).collect();
    let (mut files, mut notes, mut new) = (Vec::new(), Vec::new(), Vec::new());
    for (path, f) in &differs {
        let (state, said) = change(path, now.get(path), f.as_ref())?;
        files.push(said);
        let key = key_of(path);
        let Some((kind, id)) = key.split_once(':').filter(|(k, _)| ["schedule", "service"].contains(k) && *path == main_file(&key)) else { continue };
        let resting = crate::names::at_rest(scheduler, kind, id);
        match (state, kind) {
            (State::Removed, "service") => resting?,
            (State::Removed, _) if resting.is_err() => notes.push(format!("\"{id}\" is switched on, but it is not in this package. A run that has begun is finished, and no new one starts.")),
            (State::Added, _) if resting.is_err() => notes.push(format!("\"{id}\" is still switched on, so it works again as soon as it is back.")),
            (State::Added, _) => new.push(id.to_string()),
            _ => {}
        }
    }
    if !new.is_empty() {
        notes.push(format!("New here and switched off: {}. Switch on in Monitor what should work.", new.join(", ")));
    }
    if let Some(other) = before.as_ref().and_then(|b| versions::kept_package(root, &b.name).ok()).filter(|o| o.info.project != p.info.project) {
        notes.push(format!("This package comes from the project {}, the one before came from {}.", p.info.project, other.info.project));
    }
    let mut said = json!({
        "name": p.info.name, "project": p.info.project, "at": p.info.made_at, "note": p.info.about.note, "fingerprint": p.info.fingerprint,
        "env": env, "from": before.as_ref().map(|b| &b.name), "files": files, "lost": lost, "notes": notes, "needs": set(root, &p.info.about.needs, env),
    });
    let stamp = versions::stamp_of(&[&serde_json::to_string(&said)?, latest.as_deref().unwrap_or_default()]);
    let Some(agreed) = agreed else {
        said["stamp"] = json!(stamp);
        return Ok(said);
    };
    if agreed != stamp {
        bail!("something was changed in the meantime; look again");
    }
    versions::keep(root, p)?;
    let kept = versions::keep_before(root)?;
    // First what new runs work with, then the files that the pages and the services read.
    versions::switch(root, &p.info)?;
    scheduler.refresh()?;
    scheduler.go_on_with(&kept)?;
    if let Err(e) = s.put(&differs, &How::Installed(p.info.name.clone())) {
        versions::switch_back(root, before.as_ref())?;
        scheduler.refresh()?;
        return Err(e);
    }
    // Also those that another program began meanwhile.
    scheduler.go_on_with(&kept)?;
    versions::copied(root)?;
    versions::forget_before(root, &scheduler.designs_needed()?)?;
    scheduler.refresh()?;
    Ok(json!({ "installed": p.info.name, "files": differs.len() }))
}

/// The answer to an edit, when the design is not made here.
pub fn refuse_edit(root: &Path) -> Option<String> {
    designed_here(root).err().map(|e| format!("{e:#}"))
}
