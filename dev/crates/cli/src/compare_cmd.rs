//! `clearpipe compare`: old against new, day by day.

use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};
use chrono::NaiveDate;
use clap::Subcommand;
use compare::keep::in_a_row;
use compare::{def, Found, Place, Verdict};
use ir::ProjectDefaults;

#[derive(Subcommand)]
pub enum Command {
    /// List the comparisons and how the last days came out
    List {
        /// Which environment to use: [dev], [prod] and so on in params/*.toml
        #[arg(long, default_value = "dev", value_name = "ENV")]
        env: String,
    },
    /// Compare one business date and keep the result; exit code 1 when there is a difference that nobody has explained
    Run {
        /// Id of the comparison, the name of its file in compares/
        #[arg(value_name = "ID")]
        id: String,
        /// Business date
        #[arg(long, value_name = "DATE")]
        date: NaiveDate,
        /// Which environment to use: [dev], [prod] and so on in params/*.toml
        #[arg(long, default_value = "dev", value_name = "ENV")]
        env: String,
        /// Memory limit in MB
        #[arg(long, value_name = "MB")]
        mem_mb: Option<u32>,
    },
    /// Show the last result of a business date again, with the explanations of now
    Show {
        /// Id of the comparison
        #[arg(value_name = "ID")]
        id: String,
        /// Business date; the newest when left out
        #[arg(long, value_name = "DATE")]
        date: Option<NaiveDate>,
        /// Which environment to use: [dev], [prod] and so on in params/*.toml
        #[arg(long, default_value = "dev", value_name = "ENV")]
        env: String,
    },
}

pub async fn run(cmd: Command, design: &Path, defaults: &ProjectDefaults) -> Result<()> {
    let place = |env| Place { design, defaults, env };
    match cmd {
        Command::List { env } => {
            let all = def::load_all(design);
            if all.is_empty() {
                println!("no comparisons; make one on the page Old and new, or write compares/<id>.compare.md");
            }
            for (id, d) in all {
                let d = match d {
                    Ok(d) => d,
                    Err(e) => {
                        println!("{id}\n  problem: {e:#}");
                        continue;
                    }
                };
                println!("{id}  {}", d.title);
                println!("  old: {}\n  new: {}", def::place_of(&d.old), def::place_of(&d.new));
                let days = place(&env).kept(&id)?.history(usize::MAX)?;
                let passed = days.iter().map(|(d, (_, v))| (*d, v.passed)).collect();
                match days.values().next_back() {
                    None => println!("  not compared yet"),
                    Some((f, v)) => println!("  {}: {}; passed {} days in a row", f.day, in_short(f, v), in_a_row(&passed, &[])),
                }
            }
        }
        Command::Run { id, date, env, mem_mb } => {
            let p = place(&env);
            let f = compare::run(p, &id, date, Arc::default(), mem_mb.unwrap_or(0) as usize).await?;
            let v = f.judge(&p.kept(&id)?.explained()?);
            print(&p, &f, &v)?;
            if !v.passed {
                std::process::exit(1);
            }
        }
        Command::Show { id, date, env } => {
            let p = place(&env);
            def::load(design, &id)?;
            let kept = p.kept(&id)?;
            let day = date.or(kept.days().last().copied()).context("nothing was compared yet")?;
            let f = kept.last(day).with_context(|| format!("there is no result for {day}"))?;
            print(&p, &f, &f.judge(&kept.explained()?))?;
        }
    }
    Ok(())
}

pub fn rows(n: usize) -> String {
    format!("{n} row{}", if n == 1 { "" } else { "s" })
}

pub fn have(n: usize) -> String {
    format!("{} {}", rows(n), if n == 1 { "has" } else { "have" })
}

fn differ(n: usize) -> String {
    format!("{} differ{}", rows(n), if n == 1 { "s" } else { "" })
}

fn in_short(f: &Found, v: &Verdict) -> String {
    match (&f.error, v.passed, v.explained_rows) {
        (Some(e), ..) => format!("NOT COMPARED: {e}"),
        (_, false, _) => format!("FAIL, {} without an explanation", differ(v.unexplained_rows)),
        (_, true, 0) => "PASS, no difference".into(),
        (_, true, 1) => "PASS, 1 row differs and is explained".into(),
        (_, true, n) => format!("PASS, {} and are explained", differ(n)),
    }
}

fn print(p: &Place, f: &Found, v: &Verdict) -> Result<()> {
    println!("COMPARE {} {}: {}", f.id, f.day, in_short(f, v));
    if f.error.is_some() {
        return Ok(());
    }
    println!("  rows: old {}, new {}; {} are the same", f.old_rows, f.new_rows, f.same_rows);
    println!("  columns compared: {}, with differences: {}", f.compared, f.differing_columns);
    for (what, columns) in [("old", &f.missing), ("new", &f.extra)] {
        if !columns.is_empty() {
            println!("  only on the {what} side: {}", columns.join(", "));
        }
    }
    if f.duplicate_keys > 0 {
        println!("  keys that are not unique: {}", f.duplicate_keys);
    }
    for t in &f.totals {
        println!("  total {}: old {} new {} difference {}", t.column, t.old, t.new, t.difference);
    }
    let explained = p.kept(&f.id)?.explained()?;
    for (d, by) in f.differences.iter().zip(&v.by) {
        let column = d.column.as_ref().map(|c| format!("{c}: ")).unwrap_or_default();
        println!("  {}  {column}{}", rows(d.rows), d.text);
        if let Some((c, value)) = &d.only {
            println!("      only rows with {c} = '{value}'");
        } else if let Some(s) = &d.shared {
            println!("      all have {} = '{}' ({} it)", s.column, s.value, have(s.of));
        }
        if let Some(e) = by.map(|i| &explained[i]) {
            println!("      explained: {}", e.reason);
            continue;
        }
        let show = |v: &Option<String>| v.as_ref().map_or("empty".to_string(), |v| format!("'{v}'"));
        for (key, old, new) in &d.examples {
            match d.column {
                Some(_) => println!("      {key}: old {} new {}", show(old), show(new)),
                None => println!("      {key}"),
            }
        }
    }
    f.warnings.iter().for_each(|w| println!("  warning: {w}"));
    Ok(())
}
