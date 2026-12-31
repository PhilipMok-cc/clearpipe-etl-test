//! `clearpipe baseline` and `clearpipe package`: from the project where the design is made to the
//! one that runs it.

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use clap::Subcommand;
use scheduler::Scheduler;
use serde_json::Value;
use ui::release;
use versions::{Package, Store};

#[derive(Subcommand)]
pub enum BaselineCommand {
    /// Check the whole project and run all tests, without making anything; exit code 1 when something is wrong
    Check,
    /// Name the design as it is now, when all checks and tests pass
    Make {
        /// Such as v1.2; a baseline never changes, so a name is used once
        #[arg(value_name = "NAME")]
        name: String,
        /// What is new in it
        #[arg(long, default_value = "", value_name = "TEXT")]
        note: String,
    },
    /// List the baselines, the newest first
    List,
    /// Write the package of a baseline: one file to install in another project
    Package {
        /// Name of the baseline
        #[arg(value_name = "NAME")]
        name: String,
        /// File or folder to write to; when left out, PROJECT-NAME.clearpipe in this folder
        #[arg(short, long, value_name = "FILE")]
        out: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
pub enum PackageCommand {
    /// Show what is in a package, and check that it is as it was made
    Show {
        /// Package file (.clearpipe)
        #[arg(value_name = "FILE")]
        file: PathBuf,
    },
    /// Install a package in place of the design that is here; History keeps that design
    Install {
        /// Package file (.clearpipe)
        #[arg(value_name = "FILE")]
        file: PathBuf,
        /// Only say what it would do
        #[arg(long)]
        check: bool,
        /// Install it although something was changed here that the package does not have
        #[arg(long)]
        replace: bool,
    },
    /// List the packages that were installed here, and which one is in use
    List,
    /// Go back to a package that was installed here before, or forward again
    Use {
        /// Name of the package
        #[arg(value_name = "NAME")]
        name: String,
        /// Only say what it would do
        #[arg(long)]
        check: bool,
        /// Use it although something was changed here that the package does not have
        #[arg(long)]
        replace: bool,
    },
}

fn environment(root: &Path) -> Result<String> {
    ir::defaults::environment(root).map_err(|e| anyhow::anyhow!(e))
}

fn say<'a>(v: &'a Value, key: &str) -> &'a str {
    v[key].as_str().unwrap_or_default()
}

fn each<'a>(v: &'a Value, key: &str) -> impl Iterator<Item = &'a Value> {
    v[key].as_array().into_iter().flatten()
}

/// `false`: something is wrong, and it was said.
pub async fn baseline(command: BaselineCommand, cwd: &Path, root: &Path) -> Result<bool> {
    let named = match &command {
        BaselineCommand::Check => None,
        BaselineCommand::Make { name, note } => Some((name.as_str(), note.as_str())),
        BaselineCommand::List => {
            let all = Store::open(root)?.baselines()?;
            if all.is_empty() {
                println!("no baselines yet; make one with clearpipe baseline make NAME");
            }
            for b in all {
                println!("{:<16} {}  {} pipelines, {} tests  {}", b.name, b.at.format("%Y-%m-%d %H:%M"), b.about.pipelines, b.about.tests, b.about.note);
            }
            return Ok(true);
        }
        BaselineCommand::Package { name, out } => {
            let p = release::package(root, name)?;
            let to = out.as_ref().map_or_else(|| cwd.to_path_buf(), |o| cwd.join(o));
            let to = if to.is_dir() { to.join(p.file_name()) } else { to };
            fs::write(&to, p.write()?).with_context(|| format!("cannot write '{}'", to.display()))?;
            println!("PACKAGE: {} ({} files, fingerprint {})", to.display(), p.files.len(), p.info.fingerprint);
            return Ok(true);
        }
    };
    let v = release::baseline(root, &environment(root)?, named).await?;
    let c = &v["checked"];
    println!("checked: {} pipelines, {} schedules, {} services; tests: {} passed, {} skipped", c["pipelines"], c["schedules"], c["services"], c["tests"], c["skipped"]);
    each(c, "notes").for_each(|p| println!("  note: {}: {}", say(p, "file"), say(p, "text")));
    each(c, "problems").for_each(|p| println!("  ERROR: {}: {}", say(p, "file"), say(p, "text")));
    let problems = each(c, "problems").count();
    if problems > 0 {
        println!("{problems} to repair before this can become a baseline");
        return Ok(false);
    }
    for n in each(&v, "needs") {
        let env = Some(say(n, "env")).filter(|e| !e.is_empty()).map(|e| format!(" [{e}]")).unwrap_or_default();
        println!("  needs the environment variable {}{env} ({})", say(n, "name"), say(n, "what"));
    }
    match named {
        Some((name, _)) => println!("BASELINE: {name}"),
        None => println!("OK: this can become a baseline"),
    }
    Ok(true)
}

pub async fn package(command: PackageCommand, cwd: &Path, root: &Path) -> Result<()> {
    let read = |f: &Path| -> Result<Package> {
        let f = cwd.join(f);
        Package::read(&fs::read(&f).with_context(|| format!("cannot read '{}'", f.display()))?)
    };
    let (p, check, replace) = match command {
        PackageCommand::Show { file } => {
            let p = read(&file)?;
            println!("{} of the project {}, made {}", p.info.name, p.info.project, p.info.made_at.format("%Y-%m-%d %H:%M"));
            if !p.info.about.note.is_empty() {
                println!("  {}", p.info.about.note);
            }
            println!("  {} pipelines, {} tests passed, ClearPipe {}", p.info.about.pipelines, p.info.about.tests, p.info.about.program);
            println!("  fingerprint {}", p.info.fingerprint);
            p.files.keys().for_each(|f| println!("  {f}"));
            for n in &p.info.about.needs {
                let env = if n.env.is_empty() { String::new() } else { format!(" [{}]", n.env) };
                println!("  needs the environment variable {}{env} ({})", n.name, n.what);
            }
            return Ok(());
        }
        PackageCommand::List => {
            let now = versions::installed(root)?;
            let all = versions::kept(root)?;
            if all.is_empty() {
                println!("no package was installed here yet");
            }
            let changed = match &now {
                Some(n) => versions::changed(root, &n.name)?,
                None => Vec::new(),
            };
            for i in all {
                let used = now.as_ref().filter(|n| n.name == i.name).map_or(String::new(), |n| format!("  installed {}{}", n.at.format("%Y-%m-%d %H:%M"), if changed.is_empty() { "" } else { ", changed since" }));
                println!("{:<16} made {}  {}{used}  {}", i.name, i.made_at.format("%Y-%m-%d %H:%M"), &i.fingerprint[..12.min(i.fingerprint.len())], i.about.note);
            }
            changed.iter().for_each(|f| println!("  changed since: {f}"));
            return Ok(());
        }
        PackageCommand::Install { file, check, replace } => (read(&file)?, check, replace),
        PackageCommand::Use { name, check, replace } => {
            if versions::installed(root)?.is_none() {
                bail!("no package was installed in this project yet");
            }
            (versions::kept_package(root, &name)?, check, replace)
        }
    };
    let env = environment(root)?;
    let s = Scheduler::open(root)?;
    let plan = release::install(&s, &env, &p, None).await?;
    println!("{} -> {} in the environment {env}", plan["from"].as_str().unwrap_or("(no package)"), p.info.name);
    each(&plan, "files").for_each(|f| println!("  {:<8} {}", say(f, "state"), say(f, "file")));
    each(&plan, "notes").for_each(|n| println!("  note: {}", n.as_str().unwrap_or_default()));
    each(&plan, "needs").filter(|n| n["set"] == false).for_each(|n| println!("  not set here: {} ({})", say(n, "name"), say(n, "what")));
    each(&plan, "lost").for_each(|f| println!("  made here, and replaced: {}", f.as_str().unwrap_or_default()));
    if check {
        println!("nothing was changed");
        return Ok(());
    }
    if !replace && each(&plan, "lost").next().is_some() {
        bail!("nothing was installed, because what was made here would be replaced. Add --replace to go on; History keeps it");
    }
    release::install(&s, &env, &p, Some(say(&plan, "stamp"))).await?;
    println!("INSTALLED: {}", p.info.name);
    Ok(())
}
