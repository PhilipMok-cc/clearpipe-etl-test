//! `clearpipe backup`, `clearpipe clean` and `clearpipe restore`.

use std::path::{Path, PathBuf};

use anyhow::Result;
use housekeeping::restore::Accounts;
use housekeeping::{backup, clean, size_text, Place, Status};

use crate::home::Home;

pub fn place(root: &Path, home: Option<&Home>) -> Result<Place> {
    let dir = home.map_or_else(|| Home::place(None), |h| Ok(h.dir.clone()))?;
    let others = home.map(Home::folders).transpose()?.unwrap_or_default();
    Place::open(root, &Home::name_of(home, root)?, &dir, others)
}

pub fn backup(root: &Path, home: Option<&Home>, to: Option<&Path>, all: bool) -> Result<()> {
    let p = place(root, home)?;
    // The state file can only be read on the machine of the master.
    p.project.check_alone()?;
    let m = backup::make(&p, to, all)?;
    let a = &m.about;
    println!("made and checked: {} ({})", m.file.display(), size_text(m.bytes));
    let has = |start: &str| a.files.keys().any(|n| n.starts_with(start));
    println!("in it: the design and its history, key maps, SCD2 dimensions, what was sent, the record of schedules and services{}", if has("home/accounts.db") { ", the accounts" } else { "" });
    for o in &a.outside {
        println!("  from outside the project: {}", o.path.display());
    }
    let without = if all { "" } else { "datasets, the older daily inputs of SCD2 dimensions (--all takes both), " };
    println!("not in it: {without}source and output files, databases, logs, passwords");
    a.left_out.iter().for_each(|l| println!("  left out: {l}"));
    println!("it holds business data and is not encrypted: keep it where only the right people can read it");
    if m.same_disk {
        println!("NOTE: it is on the same disk as the project. When that disk breaks, both are lost; copy it to another disk or machine");
    }
    Ok(())
}

pub fn clean(root: &Path, home: Option<&Home>, yes: bool) -> Result<()> {
    let p = place(root, home)?;
    p.project.check_alone()?;
    let on = p.settings().enabled;
    let before = Status::read(root)?.cleans_since;
    let r = if yes { clean::clean(&p)? } else { clean::look(&p)? };
    println!("{}", if yes { "deleted:" } else { "nothing is deleted now; this is what is older than you keep it:" });
    r.lines(yes).iter().for_each(|l| println!("  {l}"));
    match (on, yes, before) {
        (false, true, _) => println!("automatic cleaning is off in this project ([housekeeping] in clearpipe.toml)"),
        (false, false, _) => println!("to delete it: clearpipe clean --yes. Automatic cleaning is off in this project ([housekeeping] in clearpipe.toml)"),
        (true, false, None) if r.is_empty() => println!("automatic cleaning is on"),
        (true, false, None) => println!("automatic cleaning waits for you: clearpipe clean --yes deletes this, and from then on it is done every day"),
        (true, true, None) => println!("from now on this is done every day"),
        (true, _, Some(t)) => println!("this is done every day since {}", t.format("%Y-%m-%d")),
    }
    let s = Status::read(root)?;
    if let Some(t) = s.backup_at {
        println!("last backup: {} {}", t.format("%Y-%m-%d %H:%M"), s.backup.unwrap_or_default().display());
    }
    if let Some(w) = s.problem {
        println!("the last time by itself: {w}");
    }
    Ok(())
}

pub fn restore(file: &Path, to: &Path, name: Option<String>, asked: Option<&Path>) -> Result<()> {
    let dir = Home::place(asked)?;
    let home = Home::open(&dir)?;
    let to: PathBuf = std::env::current_dir()?.join(to).components().collect();
    let name = name.map_or_else(|| Home::name_of(home.as_ref(), &to), Ok)?;
    Home::takes(home.as_ref(), &name, &to)?;
    if let Some(h) = &home {
        h.apply()?;
    }
    std::env::set_var(crate::home::VARIABLE, &dir);
    let r = housekeeping::restore::restore(file, &to, &dir)?;
    println!("restored '{}' as it was at {}", to.display(), r.made_at.format("%Y-%m-%d %H:%M"));
    r.outside.iter().for_each(|o| println!("  also, outside the project: {}", o.display()));
    r.left_out.iter().for_each(|l| println!("  not in the backup: {l}"));
    match Home::register(&dir, &name, &to) {
        Ok(()) => println!("open it with: clearpipe ui --project {name}"),
        Err(e) => println!("NOTE: the project is restored, but could not be written in the list of this machine: {e:#}"),
    }
    match r.accounts {
        Accounts::None => {}
        Accounts::Restored => println!("the accounts are restored; everybody has to sign in again"),
        Accounts::Kept => println!("this machine has accounts already, so those of the backup were not used"),
    }
    let env = ir::defaults::environment(&to).unwrap_or_default();
    if env != r.env {
        println!("NOTE: the backup was made in the environment '{}', and this machine is '{env}'", r.env);
    }
    let missing = ui::passwords_missing(&to, &env);
    if !missing.is_empty() {
        println!("passwords to type again, on the page of each connection: {}", missing.join(", "));
    }

    println!("\nEvery schedule and service is OFF. Before you turn them on:");
    println!("1. Make sure that the old copy of this project does not run any more, or everything is done twice.");
    if !r.unfinished.is_empty() {
        println!("2. These runs were not finished when the backup was made. Check what they wrote, then resume or skip them:");
        r.unfinished.iter().for_each(|(s, d)| println!("     {s} {d}"));
    } else {
        println!("2. No run was unfinished when the backup was made.");
    }
    println!("3. Run the days since then again, in the order of their dates and before any new day, so that new keys get the same numbers:");
    for (s, days) in &r.due {
        match days {
            Err(e) => println!("     {s}: the days are not known: {e}"),
            Ok(d) => match (d.first(), d.last()) {
                (Some(a), Some(b)) => println!("     clearpipe schedule backfill {s} --from {} --to {}   ({} days)", a.format("%Y%m%d"), b.format("%Y%m%d"), d.len()),
                _ => println!("     {s}: no day came due since then"),
            },
        }
    }
    if r.due.is_empty() {
        println!("     no schedule was on");
    }
    println!("   Look first at what they do: rows that are added to a table (insert) are added again, and rows sent to another system are sent again, with the same numbers as before.");
    if !r.services_on.is_empty() {
        println!("   Services that load files do not know the files that came since then: {}. Move those that are loaded already out of the folder first.", r.services_on.join(", "));
    }
    let on: Vec<String> = r.schedules_on.iter().map(|s| format!("clearpipe schedule enable {s}")).chain(r.services_on.iter().map(|s| format!("clearpipe service on {s}"))).collect();
    if !on.is_empty() {
        println!("4. Turn on what was on, one after the other; it goes on with the next start and never runs earlier days by itself:");
        on.iter().for_each(|c| println!("     {c}"));
    }
    Ok(())
}
