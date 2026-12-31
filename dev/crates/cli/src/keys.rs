//! `clearpipe keys`: look into the maps of `transform.surrogate_key`.

use std::fs;
use std::path::Path;

use anyhow::Result;
use clap::Subcommand;
use engine::{find_key, list_key_maps};
use ir::{compile_pipeline, state_dir, ProjectDefaults, StageKind};
use pipemd::parse_pipe_md;

#[derive(Subcommand)]
pub enum KeysCommand {
    /// List the key tables, their rows and the pipelines that use them
    List {
        /// Which environment to use: [dev], [prod] and so on in params/*.toml
        #[arg(long, default_value = "dev", value_name = "ENV")]
        env: String,
    },
    /// Find rows of a key table by a natural or surrogate key
    Find {
        /// Name of the key table, the value of key_map
        #[arg(value_name = "KEY TABLE")]
        map: String,
        /// The value to find
        #[arg(value_name = "VALUE")]
        value: String,
        /// Which environment to use: [dev], [prod] and so on in params/*.toml
        #[arg(long, default_value = "dev", value_name = "ENV")]
        env: String,
        /// Show at most this many rows
        #[arg(long, default_value_t = 20, value_name = "ROWS")]
        limit: usize,
    },
}

pub fn run(cmd: KeysCommand, root: &Path, defaults: &ProjectDefaults) -> Result<()> {
    match cmd {
        KeysCommand::List { env } => {
            let dir = state_dir(root, &env)?;
            let maps = list_key_maps(&dir)?;
            if maps.is_empty() {
                println!("no key maps in {}", dir.display());
            }
            let users = users(root, defaults);
            for m in maps {
                println!("{}", m.name);
                println!("  keys:     {}", m.keys.join(", "));
                println!("  rows:     {}", m.rows);
                println!("  highest:  {}", m.highest);
                println!("  format:   {}", if m.format.is_empty() { "number" } else { &m.format });
                let by: Vec<&str> = users.iter().filter(|(map, _)| *map == m.name).map(|(_, file)| file.as_str()).collect();
                println!("  used by:  {}", if by.is_empty() { "-".to_string() } else { by.join(", ") });
            }
        }
        KeysCommand::Find { map, value, env, limit } => {
            let found = find_key(&state_dir(root, &env)?, &map, &value, limit)?;
            if found.is_empty() {
                println!("'{value}' is not in key map '{map}'");
            }
            for row in found {
                println!("{}", row.iter().map(|(c, v)| format!("{c}={v}")).collect::<Vec<_>>().join("  "));
            }
        }
    }
    Ok(())
}

/// `(key map, pipeline file)` for every pipeline of the project that can be read.
fn users(root: &Path, defaults: &ProjectDefaults) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let mut files: Vec<_> = fs::read_dir(root.join("pipelines")).into_iter().flatten().flatten().map(|e| e.path()).collect();
    files.sort();
    for path in files.iter().filter(|p| p.to_string_lossy().ends_with(".pipe.md")) {
        let Some(ir) = fs::read_to_string(path)
            .ok()
            .and_then(|raw| parse_pipe_md(&raw).ok())
            .and_then(|doc| compile_pipeline(&doc, defaults).ok())
        else {
            continue;
        };
        for s in ir.stages.values() {
            if let StageKind::TransformSurrogateKey { key_map: Some(m), .. } = &s.kind {
                let entry = (m.clone(), path.file_name().unwrap_or_default().to_string_lossy().to_string());
                if !out.contains(&entry) {
                    out.push(entry);
                }
            }
        }
    }
    out
}
