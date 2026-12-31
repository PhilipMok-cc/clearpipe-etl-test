//! `clearpipe service …`

use std::io::Read;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use clap::Subcommand;
use service::live::{check, missing_keys, request_id, try_body, Answer, Live};
use service::settings::Settings;
use service::arrive::Plan;
use service::def::From;
use service::{def, inbox, load, store, view, watch};

#[derive(Subcommand)]
pub enum Command {
    /// List all services and how they are
    List,
    /// Check the service files; exit code 1 when one cannot start
    Check {
        /// Id of the service; checks all when left out
        #[arg(value_name = "SERVICE")]
        id: Option<String>,
    },
    /// Turn on a service: it takes calls, waits for files or reads messages
    On {
        /// Id of the service
        #[arg(value_name = "SERVICE")]
        id: String,
    },
    /// Turn off a service; calls and messages in hand are finished
    Off {
        /// Id of the service
        #[arg(value_name = "SERVICE")]
        id: String,
    },
    /// Have a service that is on use the design as it is now. Outside dev it keeps the one it has until this is given
    Use {
        /// Id of the service
        #[arg(value_name = "SERVICE")]
        id: String,
    },
    /// Try it once on this machine; it need not be on, and no key is needed. A service with sink.db really writes
    Call {
        /// Id of the service
        #[arg(value_name = "SERVICE")]
        id: String,
        /// JSON file with the content; - reads it from standard input
        #[arg(value_name = "FILE")]
        body: PathBuf,
        /// Only show the rows that the content becomes; no calculation and nothing written to a database
        #[arg(long)]
        rows: bool,
    },
    /// Load files that are in the folder already, or load again what was loaded (only for from = "file")
    Load {
        /// Id of the service
        #[arg(value_name = "SERVICE")]
        id: String,
        /// Business day (e.g. 2026-12-22) or file name
        #[arg(value_name = "DATE OR FILE")]
        what: String,
    },
    /// Do one load; used by the service program
    #[command(hide = true)]
    RunLoad { number: i64 },
    /// Runs services on a Worker; started by clearpipe worker
    #[command(hide = true)]
    Work {
        #[arg(long)]
        name: String,
        #[arg(long)]
        host: Option<String>,
    },
    /// The program that gives the services. The Master starts it by itself; there is no need to run it
    Serve,
}

fn state(r: &view::Row) -> &'static str {
    match r.state.as_str() {
        "ready" if r.changed => "running an earlier design; to use the new one: clearpipe service use",
        "ready" if r.message.is_empty() => "running",
        "ready" => "running, but cannot update",
        "loading" => "loading",
        "failed" => "cannot start",
        "part" => "running on some machines",
        "lost" => "no Worker is connected",
        "stuck" => "paused, trying again",
        "waiting" => "on, waits for the Master to start",
        _ => "off",
    }
}

/// Returns whether everything is in order.
pub async fn run(root: &Path, command: Command) -> Result<bool> {
    match command {
        Command::List => {
            let rows = view::list(root)?;
            if rows.is_empty() {
                println!("There are no service files (*.svc.md) in services/");
            }
            for r in rows {
                println!("{}  {}  [{}]", r.id, r.name, state(&r));
                if r.from == "kafka" {
                    let behind = r.behind.map_or(String::new(), |n| format!(", {n} waiting"));
                    println!("  Last 60 minutes: {} messages{behind}", r.calls);
                } else if r.calls > 0 {
                    let ms = |v: Option<u64>| v.map_or("-".to_string(), |v| v.to_string());
                    println!(
                        "  Last 60 minutes: {} calls, {} failed; half within {} ms, 95% within {} ms",
                        r.calls, r.failed, ms(r.ms_middle), ms(r.ms_95)
                    );
                }
                if r.from == "file" {
                    println!("  Last 24 hours: {} loads, {} failed, {} not finished", r.loaded, r.not_loaded, r.to_load);
                    for (label, why) in inbox::waiting(&store::open(root)?, &r.id)? {
                        println!("  {label}: {why}");
                    }
                }
                for line in r.message.lines() {
                    println!("  {line}");
                }
            }
            Ok(true)
        }
        Command::Check { id } => {
            let settings = Settings::load(root)?;
            let ids = match id {
                Some(id) => vec![id],
                None => def::load_all(root).into_iter().map(|s| s.id).collect(),
            };
            let mut good = true;
            for id in ids {
                let wrong = check(root, &id, &settings.env);
                println!("{} {id}", if wrong.is_empty() { "✓" } else { "✗" });
                for w in &wrong {
                    println!("  {w}");
                }
                good &= wrong.is_empty();
                if let Some(s) = def::load(root, &id).ok().filter(|s| wrong.is_empty() && s.from == From::File) {
                    println!("  Waits for files in: {}", Plan::load(root, s, &settings.env)?.places().join(", "));
                }
                // Keys may only be set where the master runs.
                if let Some(k) = def::load(root, &id).ok().filter(|_| wrong.is_empty()).as_ref().and_then(missing_keys) {
                    println!("  Note: in this terminal, {k}");
                }
            }
            Ok(good)
        }
        Command::On { id } => {
            view::switch(root, &id, true, false)?;
            let alive = store::process(&store::open(root)?)?.is_some_and(|p| p.alive());
            let s = def::load(root, &id)?;
            let what = match s.from {
                From::File => "wait for files",
                From::Kafka => "read messages",
                From::Api => "take calls",
            };
            println!("Turned on {id}. {}", if alive { format!("It starts to {what} in a few seconds") } else { format!("It starts to {what} when the Master (clearpipe ui) runs") });
            if s.from == From::File && !inbox::has_looked(&store::open(root)?, &id)? {
                let here = Plan::load(root, s, &Settings::load(root)?.env)?.scan(root);
                let n = here.groups.iter().map(|g| g.files.len()).sum::<usize>() + here.strange.len();
                if n > 0 {
                    println!("The folder already has {n} files. They are not loaded by themselves; to load them, use clearpipe service load {id} <DATE OR FILE>");
                }
            }
            if let Some(k) = missing_keys(&def::load(root, &id)?).filter(|_| !alive) {
                println!("Note: in this terminal, {k}. The environment that runs the Master needs it too");
            }
            Ok(true)
        }
        Command::Use { id } => {
            view::use_new(root, &id)?;
            println!("{id} takes the design as it is now. Calls in hand are finished with the earlier one");
            Ok(true)
        }
        Command::Off { id } => {
            view::switch(root, &id, false, false)?;
            println!("Turned off {id}");
            Ok(true)
        }
        Command::Call { id, body, rows } => {
            let settings = Settings::load(root)?;
            let bytes = if body.as_os_str() == "-" {
                let mut b = Vec::new();
                std::io::stdin().read_to_end(&mut b)?;
                b
            } else {
                std::fs::read(&body).with_context(|| format!("Cannot read {}", body.display()))?
            };
            let mapped = def::load(root, &id).is_ok_and(|s| !s.map.is_empty());
            if rows || mapped {
                match try_body(root, &id, None, &bytes)? {
                    Ok(t) => {
                        if rows {
                            println!("{}", String::from_utf8_lossy(&t.rows));
                        }
                        for (what, all) in [("In the content but not used", &t.leftover.unused), ("Not in the content, so these columns are empty", &t.leftover.absent)] {
                            if !all.is_empty() {
                                eprintln!("Note: {what}: {}", all.join(", "));
                            }
                        }
                        if rows {
                            return Ok(true);
                        }
                    }
                    Err(r) if rows => {
                        println!("{}", String::from_utf8_lossy(&Answer::from(r).body));
                        return Ok(false);
                    }
                    // The call says it too.
                    Err(_) => {}
                }
            }
            let live = Live::load_without_keys(root, &id, &settings.env, settings.memory_mb).await?;
            let started = std::time::Instant::now();
            let a = live.call(&bytes, None, &request_id()).await;
            println!("{}", String::from_utf8_lossy(&a.form.write(&a).body));
            eprintln!("{}, {} ms", a.status, started.elapsed().as_millis());
            if let Some(d) = a.detail {
                eprintln!("{d}");
            }
            Ok(a.status == 200)
        }
        Command::Load { id, what } => {
            for label in watch::load_again(root, &id, &what)? {
                println!("{label} is in the queue to load");
            }
            if !store::process(&store::open(root)?)?.is_some_and(|p| p.alive()) {
                println!("It loads when the Master (clearpipe ui) runs");
            }
            Ok(true)
        }
        Command::RunLoad { number } => {
            let root = root.to_path_buf();
            tokio::task::spawn_blocking(move || load::run(&root, number)).await??;
            Ok(true)
        }
        Command::Work { name, host } => {
            service::work::work(root.to_path_buf(), name, host).await?;
            Ok(true)
        }
        Command::Serve => {
            service::serve::serve(root.to_path_buf()).await?;
            Ok(true)
        }
    }
}
