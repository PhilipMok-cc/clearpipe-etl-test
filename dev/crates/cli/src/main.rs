mod release;
mod schedule;
mod sent;
mod service;

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use clap::{CommandFactory, FromArgMatches, Parser, Subcommand};
use compare::{verify_files, Ask};
use devx::{
    capture_fixture_markdown, run_lsp_stdio, run_mcp_stdio,
};
use engine::{
    peek_pipeline_stage, run_fsm_vs_longtable_benchmark, run_pipeline_tests,
    run_pipeline_until, run_synthetic_benchmark, run_waterfall_benchmark, EngineConfig,
    TestStatus,
};
use pipemd::parse_pipe_md;
use ir::{
    analyze_pii_lineage, compile_pipeline, lint_pipeline, resolve_params, LintSeverity,
    PipelineIR, ProjectDefaults, StageKind,
};
use operators::{compact_parquet_dir, vacuum_staging_runs};

mod compare_cmd;
mod dataset;
mod desktop;
mod dictionary;
mod format;
mod home;
mod housekeep;
mod keys;
mod overview;
mod user;

#[derive(Parser)]
#[command(name = "clearpipe", version = ui::VERSION.as_str(), about = "ClearPipe: an ETL engine defined in Markdown", before_help = "AI assistants: run `clearpipe guide`")]
struct Cli {
    /// Project folder, as if you went there first, or the name of a project in home; when left out, clearpipe.toml is looked for from here upwards
    #[arg(long, global = true, value_name = "FOLDER OR NAME")]
    project: Option<PathBuf>,
    /// Home folder, for the settings of this machine and its projects; when left out, the environment variable CLEARPIPE_HOME, then the usual place of the system
    #[arg(long, global = true, value_name = "FOLDER")]
    home: Option<PathBuf>,
    #[command(subcommand)]
    command: Commands,
}

/// Options shared by the commands that work on one environment and set of values.
#[derive(clap::Args)]
struct Values {
    /// Which environment to use: [dev], [prod] and so on in params/*.toml
    #[arg(long, default_value = "dev", value_name = "ENV")]
    env: String,
    /// Set a parameter of the pipeline; can be repeated, e.g. -p biz_date=2026-12-23
    #[arg(short = 'p', long = "param", value_name = "NAME=VALUE")]
    params: Vec<String>,
}

#[derive(Subcommand)]
enum Commands {
    /// Check the text, columns, functions and order of a pipeline, and that its environment settings exist; exit code 1 when there are errors
    Validate {
        /// Pipeline file (.pipe.md) or folder
        #[arg(value_name = "PIPELINE OR FOLDER")]
        path: PathBuf,
        /// Which environment to use: [dev], [prod] and so on in params/*.toml
        #[arg(long, default_value = "dev", value_name = "ENV")]
        env: String,
    },
    /// Draft, check and try format files (formats/*.format.md)
    Format {
        #[command(subcommand)]
        command: format::FormatCommand,
    },
    /// Check compliance, and list the nodes that personal data reaches; exit code 1 when there are errors
    Lint {
        /// Pipeline file (.pipe.md) or folder
        #[arg(value_name = "PIPELINE OR FOLDER")]
        path: PathBuf,
    },
    /// Show the values of parameters and where they come from, the flow of personal data, compliance and the order of work, without running
    Explain {
        /// Pipeline file (.pipe.md)
        #[arg(value_name = "PIPELINE")]
        file: PathBuf,
        #[command(flatten)]
        values: Values,
    },
    /// Run a pipeline
    Run {
        /// Pipeline file (.pipe.md)
        #[arg(value_name = "PIPELINE")]
        file: PathBuf,
        #[command(flatten)]
        values: Values,
        /// Memory limit for the data (MB); uses the disk beyond it. When left out, the free memory of this machine, with some kept for the system
        #[arg(long, value_name = "MB", value_parser = clap::value_parser!(u32).range(1..))]
        mem_mb: Option<u32>,
        /// Copy source Parquet to this folder before reading; useful when the source is on a network disk and this machine has a fast one
        #[arg(long, value_name = "FOLDER")]
        cache_dir: Option<PathBuf>,
    },
    /// Run the tests in a pipeline file (~~~~toml test) without real data; exit code 1 when a test fails
    Test {
        /// Pipeline file (.pipe.md) or folder
        #[arg(value_name = "PIPELINE OR FOLDER")]
        path: PathBuf,
    },
    /// Print the pipeline as a Mermaid diagram
    Diagram {
        /// Pipeline file (.pipe.md)
        #[arg(value_name = "PIPELINE")]
        file: PathBuf,
    },
    /// Look at the data of a node in the middle of a pipeline; personal data is masked
    Debug {
        /// Pipeline file (.pipe.md)
        #[arg(value_name = "PIPELINE")]
        file: PathBuf,
        /// The node to look at, or one of its outputs, e.g. tr_map.reject
        #[arg(long, value_name = "NODE")]
        peek: String,
        /// Show at most this many rows
        #[arg(long, default_value_t = 20, value_name = "ROWS")]
        limit: usize,
        #[command(flatten)]
        values: Values,
    },
    /// See what is in a file (CSV, Excel, Parquet) or in a source of a pipeline: empty and different values, ranges, what looks wrong, and checks to consider. Changes nothing
    Overview {
        /// A data file, or a pipeline file (.pipe.md)
        #[arg(value_name = "FILE")]
        file: PathBuf,
        /// The source to look at, when the pipeline has several
        #[arg(value_name = "NODE")]
        node: Option<String>,
        /// The sheet of an Excel file; the first with a table when left out
        #[arg(long, value_name = "SHEET")]
        sheet: Option<String>,
        /// Read this many rows at most; more take more memory
        #[arg(long, value_name = "N", default_value_t = engine::OVERVIEW_ROWS)]
        rows: u64,
        /// Print JSON, for programs
        #[arg(long)]
        json: bool,
        #[command(flatten)]
        values: Values,
    },
    /// Query a dataset or a result file with one SELECT and print CSV; changes no files. Personal data of a dataset becomes codes; files given with -t are not masked
    Query {
        /// One SELECT, e.g. "SELECT * FROM risk.customer WHERE _biz_date = '2026-12-22'"; $name comes from -p; - reads it from standard input
        #[arg(value_name = "SQL")]
        sql: String,
        /// A table name and its file (.parquet, .csv, or a folder of .parquet); can be repeated, e.g. -t portion=data/out/out_portion.parquet
        #[arg(short, long = "table", value_name = "TABLE=FILE")]
        tables: Vec<String>,
        /// Value (text) of $name in the SQL; can be repeated, e.g. -p band=AAA
        #[arg(short, long = "param", value_name = "NAME=VALUE")]
        params: Vec<String>,
        /// The environment whose datasets are queried
        #[arg(long, default_value = "dev", value_name = "ENV")]
        env: String,
        /// At most this many rows; 0 for all
        #[arg(long, default_value_t = 0, value_name = "ROWS")]
        limit: usize,
        /// Memory limit; 0 for none
        #[arg(long, default_value_t = 0, value_name = "MB")]
        mem_mb: usize,
        /// Print one JSON, for the pages
        #[arg(long, hide = true)]
        json: bool,
        /// How columns with personal data are shown: hidden (as tokens), shape (length and first character) or plain
        #[arg(long, default_value = "hidden", value_name = "HOW")]
        personal: engine::Personal,
    },
    /// All rows of a node, a dataset or a file, for the pages
    #[command(hide = true)]
    Look,
    /// Compare the output of DataStage and ClearPipe column by column; exit code 1 when they differ
    VerifyParity {
        /// Output file of DataStage (CSV or Parquet)
        #[arg(long, value_name = "FILE")]
        legacy: PathBuf,
        /// Output file of ClearPipe (CSV or Parquet)
        #[arg(long, value_name = "FILE")]
        candidate: PathBuf,
        /// Key columns that match the two sides, separated by commas
        #[arg(long, value_delimiter = ',', value_name = "Column")]
        keys: Vec<String>,
        /// Columns not to compare, such as the time of loading; separated by commas
        #[arg(long, value_delimiter = ',', value_name = "Column")]
        skip: Vec<String>,
        /// Difference allowed in numbers
        #[arg(long, default_value = "0.00", value_name = "NUMBER")]
        tolerance: String,
        /// Columns with personal data, masked when differences are shown; separated by commas
        #[arg(long, value_delimiter = ',', value_name = "Column")]
        pii_cols: Vec<String>,
    },
    /// Take a few rows of a data file and print them as test data for a pipeline file
    FixtureCapture {
        /// Data file (CSV or Parquet)
        #[arg(value_name = "DATA FILE")]
        data: PathBuf,
        /// Id of the test
        #[arg(long, value_name = "ID")]
        test_id: String,
        /// The node to test
        #[arg(long, value_name = "NODE")]
        target: String,
        /// Name of the input that these rows are for
        #[arg(long, default_value = "main", value_name = "NAME")]
        alias: String,
        /// How many rows to take
        #[arg(long, default_value_t = 5, value_name = "ROWS")]
        limit: usize,
        /// Columns with personal data to mask, separated by commas; other columns are printed as they are
        #[arg(long, value_delimiter = ',', value_name = "Column")]
        pii_cols: Vec<String>,
    },
    /// Merge the Parquet files of a folder into one
    Compact {
        /// Folder with Parquet files
        #[arg(value_name = "FOLDER")]
        dir: PathBuf,
        /// The merged file
        #[arg(short = 'o', long, value_name = "FILE")]
        output: PathBuf,
    },
    /// Delete old temporary data in <folder>/_runs/
    Vacuum {
        /// Output folder of the pipeline
        #[arg(value_name = "FOLDER")]
        dir: PathBuf,
        /// Keep the latest runs
        #[arg(long, default_value_t = 3, value_name = "RUNS")]
        keep_latest: usize,
    },
    /// LSP service for editors (standard input and output)
    Lsp,
    /// Read the guide for AI assistants, which is inside the program. Without a page: the rules, and which page to read for which task
    Guide {
        /// Page, such as flow, nodes or errors; a link in a page works as it is written
        #[arg(value_name = "PAGE")]
        page: Option<String>,
        /// Only the section with these words in its heading, such as transform.join
        #[arg(value_name = "SECTION")]
        section: Option<String>,
    },
    /// MCP service for AI assistants (standard input and output)
    Mcp,
    /// List the datasets of the project: who writes them, who reads them and which days they have
    Dataset {
        #[command(subcommand)]
        command: dataset::DatasetCommand,
    },
    /// Compare the data of an old and a new system row by row (compares/*.compare.md), such as day by day while both run
    Compare {
        #[command(subcommand)]
        command: compare_cmd::Command,
    },
    /// Make the data dictionary: the columns of every output table and file, the source columns they come from, and whether they are personal data
    Dictionary {
        /// Folder to write to; the project folder when left out
        #[arg(long, value_name = "FOLDER")]
        out: Option<PathBuf>,
        /// The environment whose run records are used: [dev], [prod] and so on in params/*.toml
        #[arg(long, default_value = "dev", value_name = "ENV")]
        env: String,
    },
    /// Look at the key tables kept by transform.surrogate_key
    Keys {
        #[command(subcommand)]
        command: keys::KeysCommand,
    },
    /// See which rows were sent to other systems, and settle those that may not have arrived
    Sent {
        #[command(subcommand)]
        command: sent::SentCommand,
    },
    /// List and make the projects of this machine
    Project {
        #[command(subcommand)]
        command: home::ProjectCommand,
    },
    /// Start the Master: pages, API and scheduler at one address. Outside a project it uses the project default in home, and makes it the first time
    #[command(visible_alias = "master")]
    Ui {
        /// Address to listen on. Before you open it to other machines, make an account (clearpipe user add) and set cert and key in config.toml
        #[arg(long, default_value = "127.0.0.1", value_name = "ADDRESS")]
        host: String,
        /// Port; from config.toml in home when left out, or else 7421
        #[arg(long, value_name = "PORT")]
        port: Option<u16>,
        /// Open the pages in the browser, as a double click on the program does. When they are running already, only open them
        #[arg(long)]
        open: bool,
    },
    /// Manage who may sign in to the pages of this machine; without accounts nobody has to
    User {
        #[command(subcommand)]
        command: user::Command,
    },
    /// Run and manage schedules (schedules/*.sched.md)
    Schedule {
        #[command(subcommand)]
        command: schedule::Command,
    },
    /// Name the design of the whole project, when all checks and tests pass, and write its package
    Baseline {
        #[command(subcommand)]
        command: release::BaselineCommand,
    },
    /// Install packages in the project that runs them, such as production, and go back to an earlier one
    Package {
        #[command(subcommand)]
        command: release::PackageCommand,
    },
    /// Back up what cannot be made again: key maps, SCD2 dimensions, the record of schedules and services, the design and the accounts
    Backup {
        /// A folder, or the name of the new file ending with .zip; backup_dir of [housekeeping] when left out
        #[arg(value_name = "TO")]
        to: Option<PathBuf>,
        /// Also all daily inputs of SCD2 dimensions, not only the newest three, and all datasets
        #[arg(long)]
        all: bool,
    },
    /// Show the old records that are kept longer than [housekeeping] says; deletes nothing without --yes
    Clean {
        /// Delete them, and agree that it is done every day where automatic cleaning is on
        #[arg(long)]
        yes: bool,
    },
    /// Make a project again from its backup, in an empty place; every schedule and service is off afterwards
    Restore {
        /// The backup
        #[arg(value_name = "FILE")]
        file: PathBuf,
        /// The folder of the project: one that is empty or not there yet
        #[arg(long, value_name = "FOLDER")]
        to: PathBuf,
        /// Name of the project on this machine; the name of the folder when left out
        #[arg(long, value_name = "NAME")]
        name: Option<String>,
    },
    /// The daily backup and cleaning; used by the master
    #[command(hide = true)]
    Housekeep,
    /// Run jobs for the Master on another machine; start it in the same shared project folder. Ctrl+C finishes the jobs in hand before it leaves
    Worker {
        /// Name of this machine, used by worker in schedules; the host name when left out
        #[arg(long, value_name = "NAME")]
        name: Option<String>,
        /// Take only jobs that name this machine
        #[arg(long)]
        reserved: bool,
        /// Address and port of the Master; when left out, the address that the Master left in the project folder
        #[arg(long, value_name = "HOST:PORT")]
        master: Option<String>,
    },
    /// Run and manage online services (services/*.svc.md)
    Service {
        #[command(subcommand)]
        command: service::Command,
    },
    /// Speed test: scoring rules (transform.fsm)
    BenchFsm {
        /// Rows of test data
        #[arg(long, default_value_t = 2_000_000, value_name = "ROWS")]
        rows: usize,
        /// Memory limit for the data (MB)
        #[arg(long, default_value_t = 512, value_name = "MB")]
        mem_mb: usize,
    },
    /// Speed test: collateral allocation (transform.waterfall)
    BenchWaterfall {
        /// Groups of test data
        #[arg(long, default_value_t = 200_000, value_name = "GROUPS")]
        groups: usize,
    },
    /// Speed test: read, join, range lookup, split and write
    Bench {
        /// Rows of test data
        #[arg(long, default_value_t = 1_000_000, value_name = "ROWS")]
        rows: usize,
        /// Memory limit for the data (MB)
        #[arg(long, default_value_t = 512, value_name = "MB")]
        mem_mb: usize,
        /// Where to put the test data
        #[arg(long, default_value = "data/bench", value_name = "FOLDER")]
        dir: PathBuf,
    },
}

/// Clap's own headings and help lines are English; make them match the descriptions.
fn in_chinese(cmd: clap::Command) -> clap::Command {
    let mut cmd = cmd
        .disable_help_subcommand(true)
        .subcommand_help_heading("Commands")
        .help_template("{before-help}{about-with-newline}\nUsage: {usage}\n\n{all-args}{after-help}")
        .mut_args(|a| {
            let heading = if a.is_positional() { "Arguments" } else { "Options" };
            a.help_heading(heading)
        })
        .disable_help_flag(true)
        .arg(
            clap::Arg::new("help")
                .short('h')
                .long("help")
                .action(clap::ArgAction::Help)
                .help("Show help")
                .help_heading("Options"),
        );
    if cmd.get_version().is_some() {
        cmd = cmd.disable_version_flag(true).arg(
            clap::Arg::new("version")
                .short('V')
                .long("version")
                .action(clap::ArgAction::Version)
                .help("Show the version")
                .help_heading("Options"),
        );
    }
    if cmd.has_subcommands() {
        cmd = cmd.after_help("Add --help after any command to see its options.");
    }
    cmd.mut_subcommands(in_chinese)
}

fn main() -> Result<()> {
    // A step that runs with everything around it can need more than the usual 2 MB of a thread, and
    // running out of it ends the whole program. Only what is used takes memory.
    let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().thread_stack_size(16 << 20).build()?;
    let result = runtime.block_on(start());
    #[cfg(windows)]
    if let (Err(e), Some(_)) = (&result, desktop::double_click()) {
        // The window closes together with the program, and the reason would be gone.
        eprintln!("Error: {e:#}\nPress Enter to close this window.");
        let _ = std::io::stdin().read_line(&mut String::new());
        std::process::exit(1);
    }
    result
}

/// Windows says it in its own language, so there only the number tells.
fn closed_early(message: &str) -> bool {
    let Some(why) = message.strip_prefix("failed printing to stdout: ") else { return false };
    match cfg!(windows) {
        true => ["109", "232", "233"].iter().any(|n| why.ends_with(&format!("(os error {n})"))),
        false => why.starts_with("Broken pipe"),
    }
}

async fn start() -> Result<()> {
    // `clearpipe … | head` closes the output early; that is not a crash.
    let report = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |p| {
        if p.payload().downcast_ref::<String>().is_some_and(|m| closed_early(m)) {
            std::process::exit(0);
        }
        report(p);
    }));
    let cli = match desktop::double_click() {
        None => Cli::from_arg_matches(&in_chinese(Cli::command()).get_matches())?,
        Some(how) => {
            let home = home::Home::place(None)?;
            if how == desktop::Start::App {
                return desktop::launch(&home);
            }
            Cli::parse_from([std::ffi::OsStr::new("clearpipe"), "ui".as_ref(), "--open".as_ref(), "--home".as_ref(), home.as_os_str()])
        }
    };
    if let Commands::Project { command } = cli.command {
        return home::run(command, cli.home.as_deref());
    }
    if let Commands::User { command } = cli.command {
        return user::run(command, cli.home.as_deref());
    }
    if let Commands::Restore { file, to, name } = cli.command {
        return housekeep::restore(&file, &to, name, cli.home.as_deref());
    }
    if let Commands::Guide { page, section } = cli.command {
        println!("{}", devx::guide::read(page.as_deref(), section.as_deref())?.trim_end());
        return Ok(());
    }
    // The others work with a file that is named on the command line, wherever it is.
    let use_home = matches!(
        cli.command,
        Commands::Ui { .. } | Commands::Schedule { .. } | Commands::Service { .. } | Commands::Worker { .. } | Commands::Dataset { .. } | Commands::Compare { .. } | Commands::Dictionary { .. } | Commands::Keys { .. } | Commands::Sent { .. } | Commands::Baseline { .. } | Commands::Package { .. }
            | Commands::Backup { .. } | Commands::Clean { .. } | Commands::Housekeep
    );
    let start = std::env::current_dir()?;
    let (place, home) = home::choose(cli.project.as_deref(), cli.home.as_deref(), &start, use_home, matches!(cli.command, Commands::Ui { .. }))?;
    if let Some(h) = &home {
        h.keep_logs()?;
    }
    let move_there = cli.project.is_some() || home.is_some();
    // Also for the programs that this one starts: the passwords that were typed on a page are there.
    if let Some(dir) = home.as_ref().map(|h| h.dir.clone()).or_else(|| home::Home::place(cli.home.as_deref()).ok()) {
        std::env::set_var(home::VARIABLE, dir);
    }
    let home = home.map_or_else(home::Home::of_machine, |h| Ok(Some(h)))?;
    if let Some(h) = &home {
        h.apply()?;
    }
    if move_there {
        std::env::set_current_dir(&place).with_context(|| format!("cannot open the project folder '{}'", place.display()))?;
    }
    let cwd = std::env::current_dir()?;
    let project_root = find_project_root(&cwd);
    std::env::set_var(home::PROJECT_NOW, &project_root);
    // Paths typed here start from where the person is; paths inside pipelines from the project folder.
    std::env::set_current_dir(&project_root)?;
    let at = |p: PathBuf| from_root(&cwd, &project_root, p);
    let defaults = ProjectDefaults::load_from_dir(&project_root)?;

    match cli.command {
        Commands::Compare { command } => compare_cmd::run(command, &project_root, &defaults).await?,
        Commands::Dataset { command } => dataset::run(command, &project_root, &defaults)?,
        Commands::Dictionary { out, env } => dictionary::run(out.map(at), &env, &project_root, &defaults).await?,
        Commands::Keys { command } => keys::run(command, &project_root, &defaults)?,
        Commands::Sent { command } => sent::run(command, &project_root)?,
        Commands::Format { command } => format::run(command, &cwd, &project_root, &defaults).await?,
        Commands::Validate { path, env } => {
            let path = at(path);
            let mut bad = 0;
            let has_formats = |p: &Path| fs::read_dir(p).into_iter().flatten().flatten().any(|e| e.file_name().to_string_lossy().ends_with(".format.md"));
            if has_formats(&path) || path.to_string_lossy().ends_with(".format.md") {
                let folder = if path.is_dir() { path.as_path() } else { path.parent().unwrap_or(Path::new("")) };
                let folder = folder.strip_prefix(&project_root).unwrap_or(folder).to_string_lossy().into_owned();
                let (good, wrong) = engine::check_format_folder(&folder, &defaults)?;
                // The folder is always read as a whole, because formats can get in each other's way.
                let file = path.file_name().unwrap_or_default().to_string_lossy().into_owned();
                let rules = engine::check_rules_folder(&folder, &defaults);
                let asked = |n: &str| path.is_dir() || n.split(", ").any(|n| file.starts_with(&format!("{n}.")));
                for n in good.iter().filter(|n| asked(n)) {
                    println!("VALID: {n}");
                }
                for (n, e) in wrong.iter().filter(|(n, _)| asked(n)) {
                    bad += 1;
                    println!("INVALID: {n}: {e:#}");
                }
                let mut right = good.len();
                for (n, about) in rules.iter().filter(|(n, _)| asked(n)) {
                    match about {
                        Ok(a) => {
                            right += 1;
                            println!("VALID: {n} ({a})");
                        }
                        Err(e) => {
                            bad += 1;
                            println!("INVALID: {n}: {e:#}");
                        }
                    }
                }
                if path.is_dir() {
                    println!("\nSummary: {right} valid, {bad} invalid");
                }
                if bad > 0 {
                    std::process::exit(1);
                }
                return Ok(());
            }
            let comparison = path.file_name().and_then(|n| n.to_str()).and_then(|n| n.strip_suffix(".compare.md"));
            if let Some(id) = comparison.filter(|_| path.is_file()) {
                let d = compare::def::Def::parse(&fs::read_to_string(&path)?)?;
                if d.id != id {
                    bail!("the file is {id}.compare.md but the id in it is \"{}\"", d.id);
                }
                engine::check_env(&project_root, &d.compile(&defaults)?, &env)?;
                println!("VALID: {id} (old: {}, new: {}, env={env})", compare::def::place_of(&d.old), compare::def::place_of(&d.new));
                return Ok(());
            }
            let files = collect_pipe_files(&path)?;
            for file in &files {
                let checked = load_and_compile(file, &defaults)
                    .and_then(|p| engine::check_env(&project_root, &p, &env).and_then(|()| engine::check_formats(&p)).map(|()| p));
                let checked = match checked {
                    Ok(p) => Box::pin(engine::check_expressions(&project_root, &p, &env)).await.map(|()| p),
                    e => e,
                };
                match checked {
                    Ok(p) => println!(
                        "VALID: {} v{} ({} stages, {} fns, {} tests, deterministic={}, env={env})",
                        p.id,
                        p.version,
                        p.stages.len(),
                        p.functions.len(),
                        p.tests.len(),
                        p.deterministic,
                    ),
                    Err(e) if path.is_file() => return Err(e),
                    Err(e) => {
                        bad += 1;
                        println!("INVALID: {}: {e:#}", file.display());
                    }
                }
            }
            if path.is_dir() {
                println!("\nSummary: {} valid, {bad} invalid", files.len() - bad);
            }
            if bad > 0 {
                std::process::exit(1);
            }
        }
        Commands::Lint { path } => {
            let path = at(path);
            let mut has_error = false;
            for file in collect_pipe_files(&path)? {
                match load_and_compile(&file, &defaults) {
                    Ok(p) => has_error |= print_lint(&p),
                    Err(e) if path.is_file() => return Err(e),
                    Err(e) => {
                        has_error = true;
                        println!("=== ClearPipe Lint: {} ===\n  [ERROR] {e:#}", file.display());
                    }
                }
                if path.is_dir() {
                    println!();
                }
            }

            if has_error {
                std::process::exit(1);
            }
        }
        Commands::Explain { file, values: Values { env, params } } => {
            let pipeline = load_and_compile(&at(file), &defaults)?;
            let rt = parse_kv_args(&params)?;
            let resolved = resolve_params(
                &project_root,
                &pipeline.param_sets,
                &pipeline.params,
                &env,
                &rt,
                None,
            )?;
            let resolved = engine::with_remembered(&pipeline, resolved)?;

            let pipeline = pipeline.with_formats(&engine::param_texts(&resolved))?.into_owned();

            println!("=== ClearPipe Explain: {} v{} ===", pipeline.id, pipeline.version);
            println!(
                "Defaults: nullable={}, tz={}, unmapped={}, pii_propagation={}, deterministic={}",
                defaults.nullable,
                defaults.timezone,
                defaults.unmapped,
                defaults.pii_propagation,
                pipeline.deterministic
            );

            println!("\n[Resolved Env]");
            let mut env_keys: Vec<_> = resolved.env.keys().collect();
            env_keys.sort();
            for k in env_keys {
                let src = resolved
                    .env_sources
                    .get(k)
                    .map(|s| s.to_string())
                    .unwrap_or_default();
                println!("  env.{k} = {}  (source: {src})", resolved.env[k]);
            }

            println!("\n[Resolved Params]");
            let mut p_keys: Vec<_> = resolved.params.keys().collect();
            p_keys.sort();
            for k in p_keys {
                let pv = &resolved.params[k];
                println!(
                    "  param.{k} = {}  (type: {:?}, source: {})",
                    pv.value, pv.param_type, pv.source
                );
            }

            let pii = analyze_pii_lineage(&pipeline);
            println!("\n[PII Lineage (enabled={})]", pii.enabled);
            let mut pii_keys: Vec<_> = pii.stage_pii.keys().collect();
            pii_keys.sort();
            for k in pii_keys {
                let mut cols: Vec<_> = pii.stage_pii[k].iter().cloned().collect();
                cols.sort();
                println!("  {k}: {}", cols.join(", "));
            }

            let diags = lint_pipeline(&pipeline);
            println!("\n[Compliance Lint ({} diagnostics)]", diags.len());
            for d in diags {
                println!("  [{}] {} ({}): {}", d.severity, d.code, d.stage, d.message);
            }

            println!("\n[Topological Order & Compiled Plan]");
            for (i, stage_id) in pipeline.topo_order.iter().enumerate() {
                let node = &pipeline.stages[stage_id];
                println!("  {}. {}", i + 1, stage_id);
                match &node.kind {
                    StageKind::SourceCsv {
                        uri,
                        on_parse_error_route,
                        preflight,
                        ..
                    } => {
                        println!(
                            "     type=source.file format=csv uri={uri} on_parse_error={on_parse_error_route:?} preflight={}",
                            preflight.is_some()
                        );
                    }
                    StageKind::SourceParquet { uri, preflight, .. } => {
                        println!(
                            "     type=source.file format=parquet uri={uri} preflight={}",
                            preflight.is_some()
                        );
                    }
                    StageKind::SourceFixed { uri, encoding, records, .. } => {
                        let kinds: Vec<_> = records.iter().map(|r| r.name.as_str()).collect();
                        println!(
                            "     type=source.file format=fixed uri={uri} layout=[columns] encoding={} records=[{}]",
                            encoding.as_deref().unwrap_or("auto"),
                            kinds.join(", ")
                        );
                    }
                    StageKind::SourceFormat { uri, format, .. } => {
                        println!("     type=source.file format_file={} uri={uri}", format.path);
                        for v in &format.versions {
                            println!("     {} from {}", v.path, v.from.map_or("the start".to_string(), |d| d.to_string()));
                        }
                    }
                    StageKind::TransformSql {
                        join_contracts,
                        compiled_sql,
                        ..
                    } => {
                        println!("     type=transform.sql join_contracts={}", join_contracts.len());
                        for jc in join_contracts {
                            println!(
                                "     contract.{}: cardinality={} on_violation={} keys={:?}",
                                jc.alias, jc.cardinality, jc.on_violation, jc.keys
                            );
                        }
                        println!("     sql: {}", compiled_sql.replace('\n', "\n          "));
                    }
                    StageKind::TransformMap {
                        outputs,
                        classify_sql,
                        ..
                    } => {
                        println!("     type=transform.map (single-scan, {} outputs)", outputs.len());
                        println!("     classify: {classify_sql}");
                    }
                    StageKind::TransformDedup {
                        input,
                        keys,
                        order_by,
                        keep,
                    } => {
                        println!(
                            "     type=transform.dedup input={input} keys={keys:?} order_by={order_by:?} keep={keep}"
                        );
                    }
                    StageKind::TransformScd2 {
                        input,
                        business_keys,
                        tracked_cols,
                        target_uri,
                        ..
                    } => {
                        println!(
                            "     type=transform.scd2 input={input} keys={business_keys:?} tracked={tracked_cols:?} target_uri={target_uri}"
                        );
                    }
                    StageKind::TransformFsm {
                        input,
                        initial_state,
                        base_score,
                        transitions,
                        ..
                    } => {
                        println!(
                            "     type=transform.fsm input={input} initial_state={initial_state} base_score={base_score} rules={}",
                            transitions.len()
                        );
                    }
                    StageKind::TransformWaterfall {
                        supply,
                        demand,
                        links,
                        scale,
                        passes,
                        ..
                    } => {
                        let scale = scale.map_or("auto".to_string(), |s| s.to_string());
                        println!(
                            "     type=transform.waterfall supply={supply} demand={demand} links={links} scale={scale} passes={}",
                            passes.len()
                        );
                    }
                    StageKind::SinkCsv {
                        input,
                        uri,
                        commit_protocol,
                        circuit_breaker,
                        ..
                    } => println!(
                        "     type=sink.file format=csv input={input} uri={uri} commit={commit_protocol:?} cb={}",
                        circuit_breaker.is_some()
                    ),
                    StageKind::SinkParquet {
                        input,
                        uri,
                        commit_protocol,
                        circuit_breaker,
                    } => println!(
                        "     type=sink.file format=parquet input={input} uri={uri} commit={commit_protocol:?} cb={}",
                        circuit_breaker.is_some()
                    ),
                    kind => println!("     type={} {kind:?}", kind.type_name()),
                }
            }
        }
        Commands::Run {
            file,
            values: Values { env, params },
            mem_mb,
            cache_dir,
        } => {
            let pipeline = load_and_compile(&at(file), &defaults)?;
            let rt = parse_kv_args(&params)?;
            let resolved = resolve_params(
                &project_root,
                &pipeline.param_sets,
                &pipeline.params,
                &env,
                &rt,
                None,
            )?;
            let resolved = engine::with_remembered(&pipeline, resolved)?;

            // Which day a word such as last_month_end_business stands for, before anything is read.
            for p in pipeline.params.iter().filter(|p| p.param_type == ir::FieldType::Date) {
                let written = rt.get(&p.name).or(p.default.as_ref());
                if let (Some(word), Some(v)) = (written.filter(|w| ir::calendar::DayWord::parse(w).is_some()), resolved.params.get(&p.name)) {
                    println!("{} = {} ({word})", p.name, v.value);
                }
            }
            // What an earlier day left, and which day that was.
            for p in pipeline.params.iter().filter(|p| p.from.is_some()) {
                if let Some(v) = resolved.params.get(&p.name) {
                    println!("{} = {} ({})", p.name, v.value, v.source);
                }
            }
            let cfg = EngineConfig {
                memory_limit_mb: mem_mb.unwrap_or(0) as usize,
                cache_dir: cache_dir.map(at),
                ..Default::default()
            };
            let summary = {
                let stop = std::sync::Arc::new(tokio::sync::Notify::new());
                let asked = stop.clone();
                let first = ::service::serve::asked_by_system();
                tokio::spawn(async move {
                    first.await;
                    eprintln!("Stopping and deleting temporary files. Publishing that has begun is finished first. Press Ctrl+C again to stop at once");
                    asked.notify_one();
                    ::service::serve::asked_by_system().await;
                    std::process::exit(1);
                });
                run_pipeline_until(&pipeline, &resolved, &cfg, stop.notified()).await?
            };
            println!("RUN SUCCEEDED: {} (run_id={})", summary.pipeline_id, summary.run_id);
            for s in summary.sinks {
                let method = s.method.map(|m| format!(" ({m})")).unwrap_or_default();
                println!("  sink {}: {} rows -> {}{method}", s.stage_id, s.rows, s.uri);
            }
            print_times(&summary.nodes);
            for c in summary.contracts {
                let tag = if c.passed { "PASS" } else { "WARN" };
                println!("  contract [{tag}] {}: {}", c.id, c.message);
            }
            for w in summary.warnings {
                println!("  warning: {w}");
            }
            if let Some(bundle) = summary.audit_bundle_path {
                println!("  audit bundle: {bundle}");
            }
        }
        Commands::Test { path } => {
            let files = collect_pipe_files(&at(path))?;
            let mut passed = 0usize;
            let mut failed = 0usize;
            let mut skipped = 0usize;

            for file in files {
                let pipeline = load_and_compile(&file, &defaults)?;
                let outcomes = run_pipeline_tests(&pipeline).await?;
                println!("\n[{}] ({})", pipeline.id, file.display());
                for o in outcomes {
                    match o.status {
                        TestStatus::Passed => {
                            passed += 1;
                            println!("  PASS    {} (target: {})", o.id, o.target);
                        }
                        TestStatus::Skipped(reason) => {
                            skipped += 1;
                            println!("  SKIP    {} ({reason})", o.id);
                        }
                        TestStatus::Failed(msg) => {
                            failed += 1;
                            println!("  FAIL    {} (target: {}): {msg}", o.id, o.target);
                        }
                    }
                }
            }

            println!("\nSummary: {passed} passed, {failed} failed, {skipped} skipped");
            if failed > 0 {
                std::process::exit(1);
            }
        }
        Commands::Diagram { file } => {
            let pipeline = load_and_compile(&at(file), &defaults)?;
            println!("```mermaid");
            println!("flowchart LR");
            for stage_id in &pipeline.topo_order {
                let node = &pipeline.stages[stage_id];
                let kind_label = node.kind.type_name();
                println!("    {stage_id}[\"{stage_id}<br/>({kind_label})\"]");
            }
            for stage_id in &pipeline.topo_order {
                let node = &pipeline.stages[stage_id];
                for (_, src_ref) in node.kind.inputs() {
                    print_edge(src_ref, stage_id);
                }
                for first in node.kind.waits_for() {
                    print_edge(first, stage_id);
                }
            }
            println!("```");
        }
        Commands::Debug {
            file,
            peek,
            limit,
            values: Values { env, params },
        } => {
            let pipeline = load_and_compile(&at(file), &defaults)?;
            let rt = parse_kv_args(&params)?;
            let resolved = resolve_params(
                &project_root,
                &pipeline.param_sets,
                &pipeline.params,
                &env,
                &rt,
                None,
            )?;
            let resolved = engine::with_remembered(&pipeline, resolved)?;
            let res = peek_pipeline_stage(&pipeline, &resolved, &EngineConfig::default(), &peek, limit).await?;
            println!(
                "=== Peek `{}` (showing {} / {} rows, masked PII: {:?}) ===",
                res.stage_id,
                res.rows.len(),
                res.total_rows,
                res.masked_columns
            );
            if !res.outputs.is_empty() {
                println!("Outputs of this node: {}", res.outputs.join(", "));
            }
            println!("| {} |", res.columns.join(" | "));
            println!(
                "| {} |",
                res.columns.iter().map(|_| ":---").collect::<Vec<_>>().join(" | ")
            );
            for row in res.rows {
                println!("| {} |", row.join(" | "));
            }
        }
        Commands::Overview { file, node, sheet, rows, json, values: Values { env, params } } => {
            let file = at(file);
            let (of, found) = match file.to_string_lossy().ends_with(".pipe.md") {
                true => overview::of_node(&project_root, &load_and_compile(&file, &defaults)?, node.as_deref(), &env, &parse_kv_args(&params)?, rows).await?,
                false if node.is_some() => bail!("a node can only be named for a pipeline file"),
                false => overview::of_file(&project_root, &defaults, &file, sheet.as_deref(), rows).await?,
            };
            overview::print(&found, &of, json)?;
        }
        Commands::Look => {
            let mut line = String::new();
            std::io::stdin().read_line(&mut line)?;
            let ask: engine::look::Ask = serde_json::from_str(&line)?;
            // The master keeps the input open as long as it lives.
            std::thread::spawn(|| {
                let _ = std::io::copy(&mut std::io::stdin(), &mut std::io::sink());
                std::process::exit(1);
            });
            engine::look::answer(&project_root, &defaults, &ask).await?;
        }
        Commands::Query { sql, tables, params, env, limit, mem_mb, json, personal } => {
            let sql = if sql == "-" { std::io::read_to_string(std::io::stdin())? } else { sql };
            let datasets = engine::query::Datasets { root: &project_root, defaults: &defaults, env: &env, personal };
            let limits = engine::query::Limits { rows: limit, memory_mb: mem_mb };
            if json {
                println!("{}", serde_json::to_string(&engine::query::query_rows(&datasets, &sql, limits).await?)?);
                return Ok(());
            }
            let tables = tables
                .iter()
                .map(|t| {
                    let (name, path) = t.split_once('=').with_context(|| format!("invalid -t argument '{t}' (expected NAME=FILE)"))?;
                    Ok((name.trim().to_string(), at(path.into())))
                })
                .collect::<Result<Vec<_>>>()?;
            let out = std::io::BufWriter::new(std::io::stdout().lock());
            match engine::query_files(&tables, Some(&datasets), &sql, &parse_kv_args(&params)?, limits, out).await {
                // `| head` closes the pipe once it has enough.
                Err(e) if e.chain().any(|c| c.to_string().contains("Broken pipe")) => {}
                done => done?.iter().for_each(|n| eprintln!("{n}")),
            }
        }
        Commands::VerifyParity {
            legacy,
            candidate,
            keys,
            skip,
            tolerance,
            pii_cols,
        } => {
            let pii: HashSet<String> = pii_cols.into_iter().filter(|s| !s.is_empty()).collect();
            let rep = verify_files(&at(legacy), &at(candidate), &Ask { keys: &keys, skip: &skip, tolerance: &tolerance, personal: pii, ..Ask::default() }).await?;
            println!(
                "PARITY {}: legacy_rows={} candidate_rows={} matched={} only_legacy={} only_candidate={} col_mismatches={}",
                if rep.passed { "PASS" } else { "FAIL" },
                rep.legacy_rows,
                rep.candidate_rows,
                rep.matched_keys,
                rep.only_in_legacy,
                rep.only_in_candidate,
                rep.column_mismatches.len()
            );
            if !rep.missing_columns.is_empty() {
                println!("  missing in candidate: {}", rep.missing_columns.join(", "));
            }
            if !rep.extra_columns.is_empty() {
                println!("  only in candidate (not compared): {}", rep.extra_columns.join(", "));
            }
            println!("  columns compared: {}, with differences: {}", rep.compared_columns, rep.column_mismatches.len());
            let mut by_column: Vec<_> = rep.column_mismatches.iter().collect();
            by_column.sort();
            for (col, n) in by_column {
                println!("  column {col}: {n} different");
            }
            if rep.duplicate_keys > 0 {
                println!("  keys that are not unique: {}", rep.duplicate_keys);
            }
            for t in &rep.totals {
                println!("  total {}: old {} new {} difference {}", t.column, t.old, t.new, t.difference);
            }
            if !rep.differences.is_empty() {
                println!("\nKinds of difference (rows: {} the same, {} different):", rep.matched_keys - rep.different_rows, rep.different_rows);
            }
            for d in &rep.differences {
                let column = d.column.as_ref().map(|c| format!("{c}: ")).unwrap_or_default();
                println!("  {}  {column}{}", compare_cmd::rows(d.rows), d.kind);
                if let Some(s) = &d.shared {
                    let all = if s.of == d.rows { "and no other row has it".to_string() } else { format!("{} it", compare_cmd::have(s.of)) };
                    println!("      all have {} = '{}' ({all})", s.column, s.value);
                }
                for (c, by) in &d.amounts {
                    println!("      changes the total of {c} by {by}");
                }
                for (key, old, new) in &d.examples {
                    let show = |v: &Option<String>| v.as_ref().map_or("empty".to_string(), |v| format!("'{v}'"));
                    match d.column {
                        Some(_) => println!("      {key}: old {} new {}", show(old), show(new)),
                        None => println!("      {key}"),
                    }
                }
            }
            if !rep.passed {
                std::process::exit(1);
            }
        }
        Commands::FixtureCapture {
            data,
            test_id,
            target,
            alias,
            limit,
            pii_cols,
        } => {
            let pii: HashSet<String> = pii_cols.into_iter().filter(|s| !s.is_empty()).collect();
            let md = capture_fixture_markdown(&at(data), &test_id, &target, &alias, limit, &pii).await?;
            print!("{md}");
        }
        Commands::Compact { dir, output } => {
            let rep = compact_parquet_dir(&at(dir), &at(output)).await?;
            println!(
                "COMPACTED: {} files -> {} ({} rows)",
                rep.input_files, rep.output_path, rep.output_rows
            );
        }
        Commands::Vacuum { dir, keep_latest } => {
            let rep = vacuum_staging_runs(&at(dir), keep_latest)?;
            println!(
                "VACUUM: removed {} stale staging dirs, kept {}",
                rep.removed_dirs, rep.kept_dirs
            );
        }
        Commands::Lsp => {
            run_lsp_stdio(&defaults)?;
        }
        Commands::Mcp => {
            run_mcp_stdio(&defaults).await?;
        }
        Commands::Project { .. } | Commands::User { .. } | Commands::Guide { .. } | Commands::Restore { .. } => unreachable!("done above"),
        Commands::Ui { host, port, open } => {
            let open = open.then_some(ui::Open { browser: desktop::open, other_port: port.is_none() });
            let port = port.or(home.as_ref().map(home::Home::port).transpose()?.flatten()).unwrap_or(home::PORT);
            engine::tell!("Project: {}", project_root.display());
            engine::tell!("Environment: {}", ir::defaults::environment(&project_root).map_err(|e| anyhow::anyhow!(e))?);
            home::leave_launcher(&project_root);
            ::service::reserve::follow(project_root.clone(), String::new(), false);
            // The accounts belong to the machine, also when the project is not one of its home.
            let accounts = home.as_ref().map(|h| h.dir.clone()).or_else(|| home::Home::place(None).ok());
            let web = home.as_ref().map(home::Home::web).transpose()?.unwrap_or_default();
            ui::serve_ui(project_root, &host, port, accounts.map(|d| ::accounts::file_in(&d)), web, open).await?;
        }
        Commands::Schedule { command } => {
            if !tokio::task::spawn_blocking(move || schedule::run(&project_root, command)).await?? {
                std::process::exit(1);
            }
        }
        Commands::Backup { to, all } => housekeep::backup(&project_root, home.as_ref(), to.map(at).as_deref(), all)?,
        Commands::Clean { yes } => housekeep::clean(&project_root, home.as_ref(), yes)?,
        Commands::Housekeep => housekeeping::auto::run(&housekeep::place(&project_root, home.as_ref())?)?,
        Commands::Baseline { command } => {
            if !release::baseline(command, &cwd, &project_root).await? {
                std::process::exit(1);
            }
        }
        Commands::Package { command } => release::package(command, &cwd, &project_root).await?,
        Commands::Worker { name, reserved, master } => {
            let leave = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let asked = leave.clone();
            tokio::spawn(async move {
                ::service::serve::asked_by_system().await;
                println!("Leaves when the jobs in hand are done. Press Ctrl+C again to stop at once; another machine then does them again");
                asked.store(true, std::sync::atomic::Ordering::Relaxed);
                ::service::serve::asked_by_system().await;
                std::process::exit(1);
            });
            let pod = std::env::var(scheduler::cluster::POD).ok().filter(|p| !p.is_empty());
            let o = scheduler::worker::Options {
                // The Master knows a Pod that it has opened by this name.
                name: pod.clone().or(name).unwrap_or_else(scheduler::fleet::host_name),
                reserved,
                master,
                program: scheduler::program::this_program()?,
                alone: pod.is_some().then_some(std::time::Duration::from_secs(600)),
            };
            ::service::reserve::follow(project_root.clone(), o.name.clone(), false);
            // Services run in a program of their own, so that neither can take the other along.
            let services = std::thread::spawn({
                let (root, program, name, master, leave) = (project_root.clone(), o.program.clone(), o.name.clone(), o.master.clone(), leave.clone());
                move || match pod {
                    // It is gone again when its jobs are done.
                    Some(_) => {}
                    None => ::service::work::keep(&root, &program, &name, master.as_deref(), &leave),
                }
            });
            tokio::task::spawn_blocking(move || scheduler::worker::run(&project_root, o, &leave)).await??;
            let _ = tokio::task::spawn_blocking(move || services.join()).await;
        }
        Commands::Service { command } => {
            let body_from = |p: PathBuf| if p.as_os_str() == "-" { p } else { at(p) };
            let command = match command {
                service::Command::Call { id, body, rows } => service::Command::Call { id, body: body_from(body), rows },
                c => c,
            };
            if !service::run(&project_root, command).await? {
                std::process::exit(1);
            }
        }
        Commands::BenchFsm { rows, mem_mb } => {
            println!("=== ClearPipe Decision FSM vs Long-Table Benchmark (rows={rows}, mem_limit={mem_mb} MB) ===");
            let rep = run_fsm_vs_longtable_benchmark(rows, mem_mb).await?;
            println!(
                "  Native DecisionFsmExec : {} ms  ({:.0} rows/sec)",
                rep.fsm_elapsed_ms, rep.fsm_rows_per_sec
            );
            println!(
                "  Long-Table Unpivot+Lkp : {} ms  ({:.0} rows/sec)",
                rep.longtable_elapsed_ms, rep.longtable_rows_per_sec
            );
            println!("  Speedup                : {:.2}x faster", rep.speedup);
            let mut pools: Vec<_> = rep.fsm_pools.iter().collect();
            pools.sort_by_key(|(k, _)| *k);
            println!("  FSM Pools              : {pools:?}");
        }
        Commands::BenchWaterfall { groups } => {
            println!("=== ClearPipe Multi-Pass Collateral Waterfall Benchmark (groups={groups}) ===");
            let rep = run_waterfall_benchmark(groups)?;
            println!(
                "  Dataset                : {} groups ({} supplies x {} demands x {} pledge links)",
                rep.groups, rep.supplies, rep.demands, rep.links
            );
            println!("  Allocations emitted    : {} rows", rep.alloc_rows);
            println!("  Elapsed                : {} ms", rep.elapsed_ms);
            println!(
                "  Throughput             : {:.0} links/sec  ({:.0} groups/sec)",
                rep.links_per_sec, rep.groups_per_sec
            );
            println!("  Exact Cent Conserved   : {}", rep.conserved);
        }
        Commands::Bench { rows, mem_mb, dir } => {
            println!("=== ClearPipe Phase 1 Benchmark (rows={rows}, mem_limit={mem_mb} MB) ===");
            let report = run_synthetic_benchmark(&at(dir), rows, mem_mb).await?;
            println!("  Input Parquet size : {:.2} MB", report.input_mb);
            println!("  Elapsed            : {} ms", report.elapsed_ms);
            println!(
                "  Throughput         : {:.0} rows/sec  ({:.2} MB/sec)",
                report.rows_per_sec, report.mb_per_sec
            );
            println!("  AQE Join Strategy  : {:?}", report.join_strategy);
            println!("  Valid / Reject     : {} / {}", report.valid_rows, report.reject_rows);
            println!("  Reconciled         : {}", report.reconciled);
        }
    }

    Ok(())
}

/// `true` when something of error level was found.
fn print_lint(pipeline: &PipelineIR) -> bool {
    let diags = lint_pipeline(pipeline);
    let pii = analyze_pii_lineage(pipeline);

    let mut has_error = false;
    println!("=== ClearPipe Lint: {} ===", pipeline.id);
    if diags.is_empty() {
        println!("  OK: 0 compliance diagnostics");
    } else {
        for d in &diags {
            if d.severity == LintSeverity::Error {
                has_error = true;
            }
            println!(
                "  [{}] {} ({}): {} -> {}",
                d.severity, d.code, d.stage, d.message, d.suggestion
            );
        }
    }

    println!("\n[PII Lineage (enabled={})]", pii.enabled);
    let mut keys: Vec<_> = pii.stage_pii.keys().collect();
    keys.sort();
    if keys.is_empty() {
        println!("  (none)");
    } else {
        for k in keys {
            let mut cols: Vec<_> = pii.stage_pii[k].iter().cloned().collect();
            cols.sort();
            println!("  {k}: {}", cols.join(", "));
        }
    }
    has_error
}

fn print_edge(src_ref: &str, target_stage: &str) {
    if let Some((src_stage, port)) = src_ref.split_once('.') {
        println!("    {src_stage} -->|{port}| {target_stage}");
    } else {
        println!("    {src_ref} --> {target_stage}");
    }
}

fn load_and_compile(path: &Path, defaults: &ProjectDefaults) -> Result<PipelineIR> {
    let raw = fs::read_to_string(path)
        .with_context(|| format!("failed to read '{}'", path.display()))?;
    let doc = parse_pipe_md(&raw)
        .with_context(|| format!("failed to parse '{}'", path.display()))?;
    compile_pipeline(&doc, defaults)
        .with_context(|| format!("failed to compile '{}'", path.display()))
}

fn parse_kv_args(raw: &[String]) -> Result<HashMap<String, String>> {
    let mut map = HashMap::new();
    for entry in raw {
        let (k, v) = entry
            .split_once('=')
            .with_context(|| format!("invalid -p argument '{entry}' (expected KEY=VALUE)"))?;
        map.insert(k.trim().to_string(), v.to_string());
    }
    Ok(map)
}

/// The nearest folder upwards with a clearpipe.toml, or `cwd` itself.
fn find_project_root(cwd: &Path) -> PathBuf {
    cwd.ancestors().find(|d| d.join("clearpipe.toml").exists()).unwrap_or(cwd).to_path_buf()
}

/// A path typed in `cwd`, as seen from the project folder.
fn from_root(cwd: &Path, root: &Path, typed: PathBuf) -> PathBuf {
    let full = cwd.join(typed);
    match full.strip_prefix(root) {
        Ok(p) if p.as_os_str().is_empty() => PathBuf::from("."),
        Ok(p) => p.to_path_buf(),
        Err(_) => full,
    }
}

/// The file itself, or every pipeline directly in the folder.
fn collect_pipe_files(path: &Path) -> Result<Vec<PathBuf>> {
    if path.is_file() {
        return Ok(vec![path.to_path_buf()]);
    }
    let mut files = Vec::new();
    for entry in fs::read_dir(path)
        .with_context(|| format!("failed to read directory '{}'", path.display()))?
    {
        let entry = entry?;
        let p = entry.path();
        if p.is_file()
            && p.file_name()
                .and_then(|n| n.to_str())
                .map(|n| n.ends_with(".pipe.md"))
                .unwrap_or(false)
        {
            files.push(p);
        }
    }
    if files.is_empty() {
        bail!("no .pipe.md files found under '{}'", path.display());
    }
    files.sort();
    Ok(files)
}

/// Where the time of a run went: the slowest nodes first.
fn print_times(nodes: &[engine::NodeTime]) {
    const MOST: usize = 10;
    if nodes.iter().map(|n| n.ms).sum::<u64>() < 1000 {
        return;
    }
    let mut own: Vec<_> = nodes.iter().filter(|n| n.within.is_none() || n.ms >= 100).collect();
    own.sort_by_key(|n| std::cmp::Reverse(n.ms));
    println!("  time by node, slowest first:");
    for n in own.iter().take(MOST) {
        let mut text = match n.rows {
            Some(r) => format!("{r} rows"),
            None => "rows not counted".to_string(),
        };
        if n.rejected > 0 {
            text += &format!(", {} rejected", n.rejected);
        }
        let with: Vec<&str> = nodes.iter().filter(|w| w.within.as_deref() == Some(&n.node)).map(|w| w.node.as_str()).collect();
        if !with.is_empty() {
            text += &format!(" (with {})", with.join(", "));
        }
        println!("    {:>9.2}s  {}: {text}", n.ms as f64 / 1000.0, n.node);
    }
    if own.len() > MOST {
        println!("    and {} more nodes", own.len() - MOST);
    }
}
