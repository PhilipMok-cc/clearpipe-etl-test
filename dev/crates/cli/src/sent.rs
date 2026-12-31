//! `clearpipe sent`: what `sink.file` with `body` has sent to other systems.

use std::path::Path;

use anyhow::Result;
use clap::Subcommand;
use engine::{list_sent, settle_sent, SentAs, SentRow};
use ir::state_dir;

#[derive(Subcommand)]
pub enum SentCommand {
    /// Show how many rows were sent to each service, and those that are unknown or were refused
    List {
        /// Which environment to use: [dev], [prod] and so on in params/*.toml
        #[arg(long, default_value = "dev", value_name = "ENV")]
        env: String,
    },
    /// Say that a row has arrived, after asking the other side; it is not sent again
    Arrived {
        /// The name that 'sent list' shows
        #[arg(value_name = "NAME")]
        name: String,
        /// The key of the row; several columns are joined with commas, such as T1,2
        #[arg(value_name = "KEY")]
        key: String,
        /// Which environment to use: [dev], [prod] and so on in params/*.toml
        #[arg(long, default_value = "dev", value_name = "ENV")]
        env: String,
    },
    /// Let the next run send a row again
    Again {
        /// The name that 'sent list' shows
        #[arg(value_name = "NAME")]
        name: String,
        /// The key of the row; several columns are joined with commas, such as T1,2
        #[arg(value_name = "KEY")]
        key: String,
        /// Which environment to use: [dev], [prod] and so on in params/*.toml
        #[arg(long, default_value = "dev", value_name = "ENV")]
        env: String,
    },
}

pub fn run(cmd: SentCommand, root: &Path) -> Result<()> {
    match cmd {
        SentCommand::List { env } => {
            let dir = state_dir(root, &env)?;
            let all = list_sent(&dir)?;
            if all.is_empty() {
                println!("nothing was sent to another system from {}", dir.display());
            }
            for s in all {
                println!("{}", s.name);
                println!("  to:       {} {} {}", s.service.connection, s.service.uri, s.service.soap);
                println!("  sent:     {}", s.sent);
                show("unknown", &s.unknown);
                show("refused", &s.refused);
            }
        }
        SentCommand::Arrived { name, key, env } => {
            settle_sent(&state_dir(root, &env)?, &name, SentAs::Key(&key), true, "")?;
            println!("'{key}' has arrived and is not sent again");
        }
        SentCommand::Again { name, key, env } => {
            settle_sent(&state_dir(root, &env)?, &name, SentAs::Key(&key), false, "")?;
            println!("'{key}' is sent again in the next run, if it is among its rows");
        }
    }
    Ok(())
}

fn show(what: &str, rows: &[SentRow]) {
    println!("  {what}:  {}", rows.len());
    for r in rows {
        println!("    {}  {}  {}", r.key, r.at, r.why);
    }
}
