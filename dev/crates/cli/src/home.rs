//! The home folder: one place for the settings of this machine and for its projects. `clearpipe ui`
//! makes it when it is started for the first time.

use std::ffi::OsString;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use anyhow::{bail, Context, Result};
use clap::Subcommand;
use ir::defaults::{DEPLOY_ONLY, ENVIRONMENT};
use toml_edit::{value, DocumentMut, Item, Table};

/// Environment variable with the home folder.
pub const VARIABLE: &str = "CLEARPIPE_HOME";
/// The project that a program works in, for the programs that it starts there. They must not look for
/// another one.
pub const PROJECT_NOW: &str = "CLEARPIPE_PROJECT_NOW";
const CONFIG: &str = "config.toml";
const DEFAULT: &str = "default";
/// The home folder of a Linux server, for everybody who uses it.
const MACHINE: &str = "/var/lib/clearpipe";
pub const PORT: u16 = 7421;

#[derive(Subcommand)]
pub enum ProjectCommand {
    /// List the projects of this machine and where they are
    List,
    /// Make a project; a folder that has files is only registered, not changed
    New {
        /// Name of the project: small letters, digits, _ and -
        #[arg(value_name = "NAME")]
        name: String,
        /// Put it somewhere else, such as a shared disk; under projects/ in home when left out
        #[arg(long, value_name = "FOLDER")]
        path: Option<PathBuf>,
    },
}

#[derive(Debug)]
pub struct Home {
    pub dir: PathBuf,
    doc: DocumentMut,
}

const FIRST: &str = r#"# Settings of ClearPipe on this machine. Paths start from this folder, so the whole folder can be
# moved. Never write a password here.

# env = "prod"        # the environment of this machine; without it: dev
port = 7421           # address of the pages: http://127.0.0.1:7421
# cert = "pages.crt"  # certificate and key, for pages that other machines can reach (ui --host)
# key = "pages.key"
# memory_mb = 16384   # the most memory for all work together; without it, what the machine has to spare

# Name and folder of each project. Add one with: clearpipe project new <name>
[projects]
"#;

const PROJECT: &str = r#"# Settings of this project. All of them can be left out; docs/ of ClearPipe lists them.

[defaults]
timezone = "Asia/Hong_Kong"
"#;

const IGNORE: &str = "\
# Data and what ClearPipe keeps about its runs. Back up state/: it has the key maps.
/data/
/datasets/
/state/
/.clearpipe/
*.local
.DS_Store
";

const FOLDERS: [&str; 9] = ["pipelines", "schedules", "services", "compares", "formats", "params", "calendars", "data/in", "data/out"];

impl Home {
    /// Where the home folder is or would be: as asked, from the environment, or the usual place.
    pub fn place(asked: Option<&Path>) -> Result<PathBuf> {
        if let Some(d) = asked {
            return Ok(std::env::current_dir()?.join(d));
        }
        if let Some(d) = std::env::var_os(VARIABLE).filter(|d| !d.is_empty()) {
            let d = PathBuf::from(d);
            if d.is_relative() {
                bail!("{VARIABLE} must be a whole path, not '{}'", d.display());
            }
            return Ok(d);
        }
        Self::usual(std::env::consts::OS, |name| std::env::var_os(name), may_serve)
    }

    /// On a desktop it is the person's own folder, which the other accounts of the machine cannot read.
    /// A server has one for the whole machine, when `serves` says so of its folder.
    fn usual(system: &str, variable: impl Fn(&str) -> Option<OsString>, serves: impl Fn(&Path) -> bool) -> Result<PathBuf> {
        let name = if system == "windows" { "USERPROFILE" } else { "HOME" };
        let own = variable(name).filter(|d| !d.is_empty()).map(|d| PathBuf::from(d).join("clearpipe"));
        if !matches!(system, "windows" | "macos") {
            let machine = PathBuf::from(MACHINE);
            return Ok(if serves(&machine) { machine } else { own.unwrap_or(machine) });
        }
        own.with_context(|| format!("there is no {name}; use --home"))
    }

    /// `None` when there is none yet.
    pub fn open(dir: &Path) -> Result<Option<Self>> {
        let file = dir.join(CONFIG);
        let raw = match fs::read_to_string(&file) {
            Ok(r) => r,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e).with_context(|| format!("cannot read '{}'", file.display())),
        };
        let doc: DocumentMut = raw.parse().with_context(|| format!("'{}' has a mistake", file.display()))?;
        let home = Self { dir: dir.to_path_buf(), doc };
        home.check().with_context(|| file.display().to_string())?;
        Ok(Some(home))
    }

    fn check(&self) -> Result<()> {
        for (k, _) in self.doc.iter() {
            if !["env", "deploy_only", "port", "memory_mb", "cert", "key", "plain_http", "projects"].contains(&k) {
                bail!("unknown setting '{k}'; use env, deploy_only, port, memory_mb, cert, key, plain_http and [projects]");
            }
        }
        self.env()?;
        self.deploy_only()?;
        self.port()?;
        self.web()?;
        self.memory_mb()?;
        for (name, folder) in self.projects()? {
            check_name(&name)?;
            if folder.as_os_str().is_empty() {
                bail!("project '{name}' has no folder");
            }
        }
        Ok(())
    }

    /// Make a home folder with its first project. A folder with something else in it is left alone.
    pub fn create(dir: &Path) -> Result<Self> {
        let mut home = Self::without_projects(dir)?;
        // The settings come last: without them, the next start can tell that this one did not finish.
        home.add(DEFAULT, None)?;
        Ok(home)
    }

    /// The same, for a project that is there already. It is only written with its first project.
    fn without_projects(dir: &Path) -> Result<Self> {
        // A first start that was cut off leaves some of these; accounts and passwords can be made before it.
        let own = [".DS_Store", "lost+found", "logs", "projects", ".config.toml.part", accounts::FILE, connectors::secrets::FILES[0], connectors::secrets::FILES[1]];
        let used = fs::read_dir(dir).into_iter().flatten().flatten().any(|e| !own.iter().any(|n| e.file_name() == *n) && !e.file_name().to_string_lossy().starts_with("accounts.db-"));
        if used {
            bail!("'{}' has no {CONFIG} but is not empty, so nothing was changed; choose an empty folder with --home", dir.display());
        }
        let make = |d: &Path| fs::create_dir_all(d).with_context(|| format!("cannot make '{}'; choose another folder with --home or {VARIABLE}", d.display()));
        make(dir)?;
        make(&dir.join("logs"))?;
        Ok(Self { dir: dir.to_path_buf(), doc: FIRST.parse().expect("written above") })
    }

    /// The name that a project folder has here, or could have.
    pub fn name_of(home: Option<&Self>, root: &Path) -> Result<String> {
        let same = |f: &Path| f == root || ir::canonical(f).is_ok_and(|a| ir::canonical(root).is_ok_and(|b| a == b));
        for (name, folder) in home.map(|h| Ok::<_, anyhow::Error>((h, h.projects()?))).transpose()?.into_iter().flat_map(|(h, all)| all.into_iter().map(|(n, f)| (n, h.dir.join(f)))) {
            if same(&folder) {
                return Ok(name);
            }
        }
        let own = root.file_name().map(|n| n.to_string_lossy().to_ascii_lowercase()).unwrap_or_default();
        let name: String = own.chars().map(|c| if c.is_ascii_alphanumeric() || c == '_' || c == '-' { c } else { '_' }).collect();
        Ok(if check_name(&name).is_ok() { name } else { format!("p{name}") })
    }

    /// The folder of every project.
    pub fn folders(&self) -> Result<Vec<PathBuf>> {
        Ok(self.projects()?.into_iter().map(|(_, f)| self.dir.join(f)).collect())
    }

    /// Whether a restored project can be written down under this name. Nothing is changed.
    pub fn takes(home: Option<&Self>, name: &str, folder: &Path) -> Result<()> {
        check_name(name)?;
        let there = home.map(|h| h.projects()).transpose()?.into_iter().flatten().find(|(n, _)| n == name);
        if let (Some((_, f)), Some(h)) = (there, home) {
            if h.dir.join(&f) != folder {
                bail!("there is a project '{name}' already: '{}'; give this one another name with --name", h.dir.join(f).display());
            }
        }
        Ok(())
    }

    /// Write down a project that is in its folder now.
    pub fn register(dir: &Path, name: &str, folder: &Path) -> Result<()> {
        let mut home = match Self::open(dir)? {
            Some(h) => h,
            None => Self::without_projects(dir)?,
        };
        if !home.projects()?.iter().any(|(n, _)| n == name) {
            home.add(name, Some(folder))?;
        }
        Ok(())
    }

    pub fn env(&self) -> Result<Option<String>> {
        let Some(v) = self.doc.get("env") else { return Ok(None) };
        let env = v.as_str().map(str::trim).filter(|e| !e.is_empty());
        env.map(|e| Some(e.to_string())).context("'env' must be the name of an environment in quotation marks")
    }

    pub fn deploy_only(&self) -> Result<Option<bool>> {
        let Some(v) = self.doc.get("deploy_only") else { return Ok(None) };
        v.as_bool().map(Some).context("'deploy_only' must be true or false")
    }

    pub fn port(&self) -> Result<Option<u16>> {
        let Some(v) = self.doc.get("port") else { return Ok(None) };
        let port = v.as_integer().and_then(|n| u16::try_from(n).ok()).filter(|n| *n > 0);
        port.map(Some).context("'port' must be a number from 1 to 65535")
    }

    /// Who can reach the pages from other machines, and how.
    pub fn web(&self) -> Result<ui::Web> {
        let file = |k: &str| -> Result<Option<PathBuf>> {
            let Some(v) = self.doc.get(k) else { return Ok(None) };
            v.as_str().map(|f| Some(self.dir.join(f))).with_context(|| format!("'{k}' must be the name of a file in quotation marks"))
        };
        let tls = match (file("cert")?, file("key")?) {
            (Some(c), Some(k)) => Some((c, k)),
            (None, None) => None,
            _ => bail!("'cert' and 'key' belong together; one of them is missing"),
        };
        let plain_http = self.doc.get("plain_http").map_or(Some(false), |v| v.as_bool()).context("'plain_http' must be true or false")?;
        Ok(ui::Web { tls, plain_http })
    }

    pub fn memory_mb(&self) -> Result<Option<u64>> {
        let Some(v) = self.doc.get("memory_mb") else { return Ok(None) };
        let mb = v.as_integer().and_then(|n| u64::try_from(n).ok()).filter(|n| *n >= 512);
        mb.map(Some).context("'memory_mb' must be a number of at least 512")
    }

    /// Name and folder as written.
    fn projects(&self) -> Result<Vec<(String, PathBuf)>> {
        let Some(t) = self.doc.get("projects") else { return Ok(Vec::new()) };
        let t = t.as_table_like().context("[projects] must have lines like  name = \"folder\"")?;
        t.iter()
            .map(|(k, v)| Ok((k.to_string(), Path::new(v.as_str().with_context(|| format!("the folder of project '{k}' must be text"))?).components().collect())))
            .collect()
    }

    /// The folder of a project.
    pub fn project(&self, name: &str) -> Result<PathBuf> {
        let all = self.projects()?;
        let Some((_, folder)) = all.iter().find(|(n, _)| n == name) else {
            let names: Vec<&str> = all.iter().map(|(n, _)| n.as_str()).collect();
            let names = if names.is_empty() { "none yet".to_string() } else { names.join(", ") };
            bail!("there is no project '{name}' in '{}' (projects: {names}); make it with: clearpipe project new {name}", self.dir.join(CONFIG).display());
        };
        let folder = self.dir.join(folder);
        if !folder.is_dir() {
            bail!("the folder of project '{name}' is not there: '{}'", folder.display());
        }
        Ok(folder)
    }

    /// The home folder of this machine for a project that is somewhere else. Its settings hold for
    /// all work on this machine.
    pub fn of_machine() -> Result<Option<Self>> {
        Self::place(None).map_or(Ok(None), |d| Self::open(&d))
    }

    /// Give the programs of this machine their settings, and those that they start.
    pub fn apply(&self) -> Result<()> {
        if let Some(mb) = self.memory_mb()? {
            if std::env::var_os(engine::MOST_MEMORY).is_none() {
                std::env::set_var(engine::MOST_MEMORY, mb.to_string());
            }
        }
        if let Some(env) = self.env()? {
            if std::env::var_os(ENVIRONMENT).is_none_or(|e| e.is_empty()) {
                std::env::set_var(ENVIRONMENT, env);
            }
        }
        if let Some(only) = self.deploy_only()? {
            if std::env::var_os(DEPLOY_ONLY).is_none_or(|e| e.is_empty()) {
                std::env::set_var(DEPLOY_ONLY, only.to_string());
            }
        }
        Ok(())
    }

    /// Keep the logs of the programs here.
    pub fn keep_logs(&self) -> Result<()> {
        if std::env::var_os(engine::log::FOLDER).is_none() {
            let logs = self.dir.join("logs");
            fs::create_dir_all(&logs).with_context(|| format!("cannot make '{}'", logs.display()))?;
            std::env::set_var(engine::log::FOLDER, logs);
        }
        Ok(())
    }

    /// Make a project and write it down. Returns its folder and whether it was there already.
    fn add(&mut self, name: &str, path: Option<&Path>) -> Result<(PathBuf, bool)> {
        check_name(name)?;
        if self.projects()?.iter().any(|(n, _)| n == name) {
            bail!("there is a project '{name}' already: '{}'", self.project(name)?.display());
        }
        let written = path.map_or_else(|| Path::new("projects").join(name), Path::to_path_buf);
        let folder = self.dir.join(&written);
        let there = fs::read_dir(&folder).is_ok_and(|mut d| d.next().is_some());
        if !there {
            make_project(&folder)?;
        }
        let list = self.doc.entry("projects").or_insert(Item::Table(Table::new()));
        // Forward slashes work everywhere.
        list[name] = value(written.to_string_lossy().replace('\\', "/"));
        self.save()?;
        Ok((folder, there))
    }

    fn save(&self) -> Result<()> {
        let file = self.dir.join(CONFIG);
        let unfinished = self.dir.join(format!(".{CONFIG}.part"));
        let write = || -> std::io::Result<()> {
            let mut f = fs::File::create(&unfinished)?;
            f.write_all(self.doc.to_string().as_bytes())?;
            f.sync_all()?;
            fs::rename(&unfinished, &file)
        };
        write().with_context(|| format!("cannot write '{}'", file.display()))
    }
}

/// Whether the folder of the machine is the one for this person: root makes it, and others may have
/// been given it.
#[cfg(target_os = "linux")]
fn may_serve(dir: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;
    // SAFETY: neither changes anything, and the path ends with a zero.
    let root = unsafe { libc::geteuid() } == 0;
    let writable = std::ffi::CString::new(dir.as_os_str().as_bytes()).is_ok_and(|p| unsafe { libc::access(p.as_ptr(), libc::W_OK | libc::X_OK) } == 0);
    root || writable || is_set_up(dir)
}

#[cfg(not(target_os = "linux"))]
fn may_serve(_: &Path) -> bool {
    true
}

/// Its settings hold for everybody on the machine, also for those who may not change or even read them.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn is_set_up(dir: &Path) -> bool {
    [CONFIG, accounts::FILE].iter().any(|f| dir.join(f).try_exists().unwrap_or(true))
}

fn check_name(name: &str) -> Result<()> {
    let good = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-';
    if name.is_empty() || !name.chars().all(good) || !name.starts_with(|c: char| c.is_ascii_alphanumeric()) {
        bail!("'{name}' cannot be the name of a project; use small letters, digits, _ and -, and start with a letter or digit");
    }
    Ok(())
}

fn make_project(folder: &Path) -> Result<()> {
    for d in FOLDERS {
        let d = folder.join(d);
        fs::create_dir_all(&d).with_context(|| format!("cannot make '{}'", d.display()))?;
    }
    let files = [
        ("calendars/daily.toml", include_str!("../../../../demo/calendars/daily.toml")),
        ("calendars/hkg.toml", include_str!("../../../../demo/calendars/hkg.toml")),
        // The page can only open pipelines that are there, so there is one to start from.
        ("pipelines/example.pipe.md", include_str!("new_project/example.pipe.md")),
        ("data/in/example.csv", include_str!("new_project/example.csv")),
        // So that an assistant can write pipelines here without looking anything up elsewhere.
        ("AGENTS.md", devx::guide::PROJECT),
        // Claude Code looks for this name.
        ("CLAUDE.md", "@AGENTS.md\n"),
        (".gitignore", IGNORE),
        ("clearpipe.toml", PROJECT),
    ];
    for (name, text) in files {
        let to = folder.join(name);
        fs::write(&to, text).with_context(|| format!("cannot write '{}'", to.display()))?;
    }
    // Without git, or inside another repository, the project works just as well.
    let git = |args: &[&str]| {
        let Some(mut git) = engine::git::command() else { return false };
        git.arg("-C").arg(folder).args(args).stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null()).status().is_ok_and(|s| s.success())
    };
    if !git(&["rev-parse", "--is-inside-work-tree"]) {
        git(&["init", "-q"]);
    }
    Ok(())
}

/// A short script in the project that starts this program. Who only opens it with a double click has
/// no command `clearpipe`, and the assistants that work in the project would not find it.
pub fn leave_launcher(root: &Path) {
    let write = || -> Result<()> {
        let program = std::env::current_exe()?;
        let (name, text) = launcher(cfg!(windows), program.to_str().context("its path is not text")?);
        let file = root.join(".clearpipe").join(name);
        if fs::read_to_string(&file).is_ok_and(|t| t == text) {
            return Ok(());
        }
        fs::create_dir_all(root.join(".clearpipe"))?;
        fs::write(&file, text)?;
        #[cfg(unix)]
        fs::set_permissions(&file, std::os::unix::fs::PermissionsExt::from_mode(0o755))?;
        Ok(())
    };
    // The pages work without it.
    if let Err(e) = write() {
        engine::log!("cannot write .clearpipe/clearpipe: {e:#}");
    }
}

fn launcher(windows: bool, program: &str) -> (&'static str, String) {
    if windows {
        // A batch file is read in the code page of the machine, unless it says otherwise.
        let page = if program.is_ascii() { "" } else { "@chcp 65001 >nul\r\n" };
        return ("clearpipe.cmd", format!("{page}@\"{}\" %*\r\n", program.replace('%', "%%")));
    }
    ("clearpipe", format!("#!/bin/sh\n# Written by ClearPipe each time its pages are opened.\nexec '{}' \"$@\"\n", program.replace('\'', r"'\''")))
}

pub fn run(cmd: ProjectCommand, asked: Option<&Path>) -> Result<()> {
    let dir = Home::place(asked)?;
    let home = Home::open(&dir)?;
    match cmd {
        ProjectCommand::List => {
            let Some(home) = home else {
                println!("there is no home folder at '{}' yet; `clearpipe ui` makes it", dir.display());
                return Ok(());
            };
            println!("home: {}", dir.display());
            for (name, folder) in home.projects()? {
                let folder = dir.join(folder);
                println!("  {name}  {}{}", folder.display(), if folder.is_dir() { "" } else { "  (not there)" });
            }
        }
        ProjectCommand::New { name, path } => {
            check_name(&name)?;
            let made = home.is_none();
            let mut home = match home {
                Some(h) => h,
                None => Home::create(&dir)?,
            };
            if made {
                println!("made the home folder '{}'", dir.display());
            }
            if made && name == DEFAULT && path.is_none() {
                return Ok(());
            }
            let path = path.map(|p| std::env::current_dir().map(|c| c.join(p))).transpose()?;
            let (folder, there) = home.add(&name, path.as_deref())?;
            println!("{} project '{name}': {}", if there { "added the existing folder as" } else { "made" }, folder.display());
            println!("open it with: clearpipe ui --project {name}");
        }
    }
    Ok(())
}

/// The project folder to work in, and the home folder that it came from.
///
/// 1. `--project`: a folder, or the name of a project of the home folder.
/// 2. The folder where the person is, if that is in a project and no `--home` was given.
/// 3. The project `default` of the home folder, for commands without a path in them.
pub fn choose(project: Option<&Path>, asked: Option<&Path>, cwd: &Path, use_home: bool, create: bool) -> Result<(PathBuf, Option<Home>)> {
    if let Some(p) = project {
        let name = p.to_str().filter(|n| check_name(n).is_ok());
        if asked.is_none() && cwd.join(p).is_dir() {
            return Ok((cwd.join(p), None));
        }
        // Without its folder, no project of it can be found, so that is what has to be put right.
        if let Some(dir) = asked.map(|_| Home::place(asked)).transpose()?.filter(|d| !d.is_dir()) {
            bail!("there is no home folder '{}'; check --home", dir.display());
        }
        let Some(name) = name else {
            bail!("cannot open the project folder '{}'", p.display());
        };
        let dir = Home::place(asked)?;
        let Some(home) = Home::open(&dir)? else {
            bail!("there is no folder '{name}' here, and no home folder with projects at '{}'", dir.display());
        };
        return Ok((home.project(name)?, Some(home)));
    }
    let here = crate::find_project_root(cwd);
    let is_project = here.join("clearpipe.toml").is_file()
        || ["pipelines", "schedules", "services"].iter().any(|d| here.join(d).is_dir())
        || std::env::var_os(PROJECT_NOW).is_some_and(|p| here == Path::new(&p));
    if asked.is_none() && (is_project || !use_home) {
        return Ok((here, None));
    }
    let dir = Home::place(asked)?;
    let home = match Home::open(&dir)? {
        Some(h) => h,
        None if create => {
            let h = Home::create(&dir)?;
            println!("First start: made '{}' with a project named '{DEFAULT}'.", dir.display());
            h
        }
        None => bail!("there is no project here and no home folder at '{}'; go to a project, name one with --project, or start `clearpipe ui` once", dir.display()),
    };
    Ok((home.project(DEFAULT)?, Some(home)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_script_that_starts_the_program_takes_any_folder() {
        assert_eq!(launcher(false, "/a b/it's/clearpipe").1.lines().last().unwrap(), r#"exec '/a b/it'\''s/clearpipe' "$@""#);
        assert_eq!(launcher(true, r"C:\100% me\clearpipe.exe"), ("clearpipe.cmd", "@\"C:\\100%% me\\clearpipe.exe\" %*\r\n".into()));
        assert!(launcher(true, r"C:\下載\clearpipe.exe").1.starts_with("@chcp 65001 >nul\r\n@\"C:\\下載"));
    }

    #[test]
    fn the_usual_place_is_the_persons_own_folder_on_a_desktop() {
        let of = |system: &str, has: &'static str| Home::usual(system, move |n| (n == has).then(|| "/people/me".into()), |_| panic!("a desktop has none for the machine"));
        let own = PathBuf::from("/people/me").join("clearpipe");
        assert_eq!(of("windows", "USERPROFILE").unwrap(), own);
        assert_eq!(of("macos", "HOME").unwrap(), own);
        // Never a folder that others can read instead.
        assert_eq!(of("windows", "ProgramData").unwrap_err().to_string(), "there is no USERPROFILE; use --home");
    }

    #[test]
    fn on_linux_it_is_the_folder_of_the_machine_or_else_the_persons_own() {
        let of = |home: Option<&'static str>, serves: bool| Home::usual("linux", move |n| home.filter(|_| n == "HOME").map(Into::into), move |d| d == Path::new(MACHINE) && serves).unwrap();
        assert_eq!(of(Some("/people/me"), true), PathBuf::from("/var/lib/clearpipe"));
        assert_eq!(of(Some("/people/me"), false), PathBuf::from("/people/me").join("clearpipe"));
        // A service may have no home; then the error names the folder of the machine.
        assert_eq!(of(None, false), PathBuf::from("/var/lib/clearpipe"));
        assert_eq!(of(Some(""), false), PathBuf::from("/var/lib/clearpipe"));
    }

    #[test]
    fn a_machine_that_is_set_up_stays_so_for_everybody() {
        let dir = tempfile::tempdir().unwrap();
        assert!(!is_set_up(dir.path()) && !is_set_up(&dir.path().join("none")));
        fs::write(dir.path().join(CONFIG), "").unwrap();
        assert!(is_set_up(dir.path()));
        fs::rename(dir.path().join(CONFIG), dir.path().join(accounts::FILE)).unwrap();
        assert!(is_set_up(dir.path()), "accounts can be made before the first start");
    }
}
