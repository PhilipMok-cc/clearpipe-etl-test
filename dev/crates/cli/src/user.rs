//! `clearpipe user`: who may sign in to the pages of this machine.

use std::io::{BufRead, IsTerminal};
use std::path::Path;

use accounts::{Accounts, Record, Role};
use anyhow::{bail, Context, Result};
use clap::{Subcommand, ValueEnum};

use crate::home::Home;

#[derive(Clone, Copy, PartialEq, ValueEnum)]
pub enum Switch {
    On,
    Off,
}

#[derive(Subcommand)]
pub enum Command {
    /// List the accounts
    List,
    /// Make an account; the password is asked for. The first account must be an admin, and from then on everybody has to sign in
    Add {
        #[arg(value_name = "NAME")]
        name: String,
        /// viewer (sees, changes nothing), operator (runs, sees no data), builder or admin; viewer,operator for both. The first account is an admin when left out
        #[arg(long, value_delimiter = ',', value_name = "ROLE")]
        role: Vec<Role>,
        /// A viewer sees personal data as it is, not covered
        #[arg(long)]
        personal: bool,
    },
    /// Set a new password, also for somebody who has forgotten theirs
    Password {
        #[arg(value_name = "NAME")]
        name: String,
    },
    /// Change what an account may do, or turn it off
    Change {
        #[arg(value_name = "NAME")]
        name: String,
        #[arg(long, value_delimiter = ',', value_name = "ROLE")]
        role: Vec<Role>,
        /// Whether a viewer sees personal data as it is
        #[arg(long, value_name = "on|off")]
        personal: Option<Switch>,
        /// off: nobody can sign in with it
        #[arg(long, value_name = "on|off")]
        active: Option<Switch>,
    },
}

/// Asked for twice on a terminal; otherwise the first line of the input, for scripts.
fn password() -> Result<String> {
    if !std::io::stdin().is_terminal() {
        let mut line = String::new();
        std::io::stdin().lock().read_line(&mut line)?;
        return Ok(line.trim_end_matches(['\r', '\n']).to_string());
    }
    let first = rpassword::prompt_password("New password: ")?;
    if rpassword::prompt_password("Again: ")? != first {
        bail!("the two passwords are not the same; nothing was changed");
    }
    Ok(first)
}

pub fn run(command: Command, home: Option<&Path>) -> Result<()> {
    let dir = Home::place(home)?;
    let file = accounts::file_in(&dir);
    if matches!(command, Command::List) {
        let all = Accounts::find(&file)?.map(|a| a.list()).transpose()?.unwrap_or_default();
        if all.is_empty() {
            println!("There are no accounts in '{}', so nobody has to sign in.", dir.display());
        }
        for a in all {
            let roles = a.roles.iter().map(|r| r.name()).collect::<Vec<_>>().join(",");
            println!("{}\t{roles}{}{}", a.name, if a.personal { "\tsees personal data" } else { "" }, if a.active { "" } else { "\toff" });
        }
        return Ok(());
    }
    std::fs::create_dir_all(&dir).with_context(|| format!("cannot make '{}'", dir.display()))?;
    let first = Accounts::find(&file)?.is_none();
    if first && !matches!(command, Command::Add { .. }) {
        bail!("there are no accounts in '{}' yet", dir.display());
    }
    let mut a = Accounts::open(&file)?;
    let roles = |r: &[Role]| r.iter().map(|r| r.name()).collect::<Vec<_>>().join(",");
    let (name, note) = match command {
        Command::List => unreachable!("done above"),
        Command::Add { name, role, personal } => {
            let role = if first && role.is_empty() { vec![Role::Admin] } else { role };
            if role.is_empty() {
                bail!("say what the account may do, such as --role viewer");
            }
            let made = a.add(&name, &password()?, &role)?;
            if personal {
                a.set_personal(&made.name, true)?;
            }
            if first {
                println!("From now on everybody has to sign in to the pages of this machine.");
            }
            (made.name, format!("add={}{}", roles(&role), if personal { ",personal" } else { "" }))
        }
        Command::Password { name } => {
            a.set_password(&name, &password()?)?;
            (name, "password".to_string())
        }
        Command::Change { name, role, personal, active } => {
            let mut done = Vec::new();
            if !role.is_empty() {
                a.set_roles(&name, &role)?;
                done.push(format!("roles={}", roles(&role)));
            }
            if let Some(p) = personal {
                a.set_personal(&name, p == Switch::On)?;
                done.push(format!("personal={}", if p == Switch::On { "on" } else { "off" }));
            }
            if let Some(s) = active {
                a.set_active(&name, s == Switch::On)?;
                done.push(if s == Switch::On { "on" } else { "off" }.to_string());
            }
            if done.is_empty() {
                bail!("say what to change: --role, --personal or --active");
            }
            (name, done.join(", "))
        }
    };
    let who = ["USER", "USERNAME"].iter().find_map(|v| std::env::var(v).ok()).unwrap_or_default();
    println!("{name}: {note}");
    a.note(&Record { who, place: "command".into(), what: "/api/accounts".into(), item: name, ok: true, note, ..Record::default() })
}
