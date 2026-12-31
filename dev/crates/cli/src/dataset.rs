//! `clearpipe dataset`: the datasets of the project, who writes and reads them, and their days.

use std::path::Path;

use anyhow::Result;
use clap::Subcommand;
use engine::query::{list_datasets, Datasets};
use ir::ProjectDefaults;

#[derive(Subcommand)]
pub enum DatasetCommand {
    /// List every dataset: the pipeline that writes it, those that read it, and the days it has
    List {
        /// Which environment to use: [dev], [prod] and so on in params/*.toml
        #[arg(long, default_value = "dev", value_name = "ENV")]
        env: String,
    },
}

pub fn run(cmd: DatasetCommand, root: &Path, defaults: &ProjectDefaults) -> Result<()> {
    let DatasetCommand::List { env } = cmd;
    let all = list_datasets(&Datasets { root, defaults, env: &env, personal: Default::default() })?;
    if all.is_empty() {
        println!("no datasets; write one with dataset = \"prefix.name\" in a sink.file");
    }
    let nodes = |all: &[(String, String)]| match all.is_empty() {
        true => "-".to_string(),
        false => all.iter().map(|(p, n)| format!("{p} ({n})")).collect::<Vec<_>>().join(", "),
    };
    for d in all {
        println!("{}", d.name);
        println!("  written by: {}", nodes(&d.writers));
        println!("  read by:    {}", nodes(&d.readers));
        println!("  folder:     {}", d.folder);
        for (from, n) in &d.left_behind {
            println!("  not read:   {n} more days in {from}; move them to the folder above");
        }
        match d.days.len() {
            0 => println!("  days:       none yet"),
            n => println!("  days:       {n}, newest {}", d.days.iter().take(5).cloned().collect::<Vec<_>>().join(", ")),
        }
        if !d.parts.is_empty() {
            println!("  parts:      {}", d.parts.join(", "));
        }
        for c in &d.columns {
            println!("  {} {}{}", c.name, c.kind, if c.pii { ", personal data" } else { "" });
        }
        if let Some(p) = d.problem {
            println!("  problem:    {p}");
        }
    }
    Ok(())
}
