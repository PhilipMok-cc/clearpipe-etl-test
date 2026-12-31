//! Running a person's own script, the same way wherever it is used.
//!
//! The script is a file in the project's `scripts/` folder. It is started directly, never through a
//! shell, so a parameter cannot become a command. It sees only a small environment, its parameters
//! as `PARAM_<NAME>`, and the secrets it was given by name. Everything it starts is one process
//! group, so stopping it also stops its children.

use std::collections::VecDeque;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};

pub const FOLDER: &str = "scripts";
/// Exit code for "try again later", as in `sysexits.h`.
pub const TRY_AGAIN: i32 = 75;

/// What a script gets from the machine besides its parameters and secrets.
const KEEP: [&str; 8] = ["PATH", "HOME", "USER", "LANG", "LC_ALL", "LC_CTYPE", "TZ", "TMPDIR"];
/// How long a script has to tidy up after it was asked to stop.
const GRACE: Duration = Duration::from_secs(10);
/// More output than this is not kept.
const MAX_LOG: u64 = 20 * 1024 * 1024;

/// Of 20 steps; whoever does not step back then gets about nine tenths of a core that both want.
#[cfg(unix)]
const STEPS_BACK: i32 = 10;

/// The scripts of this program that run now.
struct Scripts {
    step_back: bool,
    groups: Vec<u32>,
}

static SCRIPTS: Mutex<Scripts> = Mutex::new(Scripts { step_back: false, groups: Vec::new() });

fn scripts() -> MutexGuard<'static, Scripts> {
    SCRIPTS.lock().unwrap_or_else(PoisonError::into_inner)
}

/// From now on, let other programs have the processor before the scripts that run or start here.
/// `false` is for those that start later: only an administrator may step forward again.
pub fn scripts_step_back(yes: bool) {
    let mut all = scripts();
    all.step_back = yes;
    if yes {
        all.groups.iter().for_each(|g| step_back(*g));
    }
}

/// Let other programs have the processor before this process group; 0 is the caller's own.
pub fn step_back(group: u32) {
    #[cfg(unix)]
    // SAFETY: changes nothing but the priority of this group.
    unsafe {
        libc::setpriority(libc::PRIO_PGRP, group as _, STEPS_BACK);
    }
    #[cfg(not(unix))]
    let _ = group;
}

/// The environment variable that holds the secret `name`.
pub fn secret_env(name: &str) -> String {
    name.replace(['/', '.', '-'], "_").to_ascii_uppercase()
}

/// The script `file`, which must be inside `scripts/` even after links are followed.
pub fn locate(root: &Path, file: &str) -> Result<PathBuf> {
    let plain = Path::new(file).components().all(|c| matches!(c, std::path::Component::Normal(_)));
    if file.is_empty() || !plain || file.contains('\\') {
        bail!("The first item of command must be a file in the {FOLDER} folder; it is “{file}”");
    }
    let folder = root.join(FOLDER);
    let path = folder.join(file);
    let real = path.canonicalize().ok().filter(|p| p.is_file()).with_context(|| format!("{FOLDER}/{file} was not found"))?;
    if !folder.canonicalize().is_ok_and(|f| real.starts_with(f)) {
        bail!("{FOLDER}/{file} leads outside the folder and cannot be run");
    }
    // Its first line says what runs it, and nothing on Windows looks at that. Nor could it be stopped.
    if cfg!(windows) {
        bail!("{FOLDER}/{file} cannot be run: scripts work on macOS and Linux only, not on Windows");
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if real.metadata()?.permissions().mode() & 0o111 == 0 {
            bail!("{FOLDER}/{file} may not be run; do chmod +x first");
        }
    }
    Ok(real)
}

/// A script with everything it needs. Holds secrets, so it cannot be printed.
pub struct Script {
    root: PathBuf,
    path: PathBuf,
    args: Vec<String>,
    env: Vec<(String, String)>,
    hidden: Vec<String>,
}

impl Script {
    /// `root` has the folder with the script; it starts in the project. `command` is the file and its arguments, `secrets` are names only.
    pub fn new(root: &Path, command: &[String], secrets: &[String]) -> Result<Self> {
        let (file, args) = command.split_first().context("command is empty")?;
        let mut me = Self {
            root: ir::project_of(root).canonicalize()?,
            path: locate(root, file)?,
            args: args.to_vec(),
            env: Vec::new(),
            hidden: Vec::new(),
        };
        for name in secrets {
            let name = secret_env(name);
            let value = std::env::var(&name).ok().with_context(|| format!("The secret is not set; set the environment variable {name}"))?;
            // Masking a very short text would only make the log unreadable.
            if value.len() >= 4 {
                me.hidden.push(value.clone());
            }
            me.env.push((name, value));
        }
        me.hidden.sort_by_key(|v| std::cmp::Reverse(v.len()));
        Ok(me)
    }

    pub fn env(mut self, name: &str, value: &str) -> Self {
        self.env.push((name.to_string(), value.to_string()));
        self
    }

    /// `region` arrives as `PARAM_REGION`.
    pub fn param(self, name: &str, value: &str) -> Self {
        self.env(&format!("PARAM_{}", secret_env(name)), value)
    }

    /// The text without the values of the secrets.
    pub fn mask(&self, text: &str) -> String {
        self.hidden.iter().fold(text.to_string(), |t, secret| t.replace(secret, "****"))
    }

    pub fn start(&self, stdin: Stdio, stdout: Stdio, stderr: Stdio) -> Result<Running> {
        let mut c = Command::new(&self.path);
        c.args(&self.args).current_dir(&self.root).env_clear();
        c.envs(KEEP.iter().filter_map(|k| Some((k, std::env::var_os(k)?))));
        c.envs(self.env.iter().map(|(k, v)| (k, v)));
        c.stdin(stdin).stdout(stdout).stderr(stderr);
        #[cfg(unix)]
        std::os::unix::process::CommandExt::process_group(&mut c, 0);
        let name = self.path.file_name().unwrap_or_default().to_string_lossy().to_string();
        let mut all = scripts();
        let child = c.spawn().with_context(|| format!("Cannot start {FOLDER}/{name}"))?;
        all.groups.push(child.id());
        if all.step_back {
            step_back(child.id());
        }
        Ok(Running { child, over: false })
    }

    /// Copy what a script writes into `log` line by line, without secrets. Gives back the last lines.
    pub fn record(&self, from: impl Read + Send + 'static, mut log: impl Write + Send + 'static) -> JoinHandle<String> {
        let masked = Self {
            root: PathBuf::new(),
            path: PathBuf::new(),
            args: Vec::new(),
            env: Vec::new(),
            hidden: self.hidden.clone(),
        };
        std::thread::spawn(move || {
            let mut from = BufReader::new(from);
            let mut last: VecDeque<String> = VecDeque::new();
            let (mut line, mut written) = (Vec::new(), 0);
            loop {
                line.clear();
                // A line is cut somewhere, or a script could use up all memory.
                match from.by_ref().take(64 * 1024).read_until(b'\n', &mut line) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
                let text = masked.mask(&String::from_utf8_lossy(&line));
                if written < MAX_LOG {
                    written += text.len() as u64;
                    let _ = log.write_all(text.as_bytes());
                }
                let text = text.trim_end();
                if !text.is_empty() {
                    last.push_back(text.chars().take(300).collect());
                    if last.len() > 5 {
                        last.pop_front();
                    }
                }
            }
            let _ = log.flush();
            Vec::from(last).join("\n")
        })
    }
}

/// A started script. Dropping it stops the script and everything it started.
pub struct Running {
    pub child: Child,
    over: bool,
}

impl Running {
    /// `None` while it still runs.
    pub fn ended(&mut self) -> std::io::Result<Option<ExitStatus>> {
        let status = self.child.try_wait()?;
        self.over |= status.is_some();
        Ok(status)
    }

    /// Ask the whole group to stop, wait for a moment, then end it.
    pub fn stop(&mut self) {
        if self.over {
            return;
        }
        self.signal(false);
        let end = Instant::now() + GRACE;
        while Instant::now() < end && self.child.try_wait().is_ok_and(|s| s.is_none()) {
            std::thread::sleep(Duration::from_millis(50));
        }
        self.signal(true);
        let _ = self.child.kill();
        let _ = self.child.wait();
        self.over = true;
    }

    #[cfg(unix)]
    fn signal(&self, now: bool) {
        // SAFETY: only sends a signal, to the group this script was started in.
        unsafe { libc::kill(-(self.child.id() as i32), if now { libc::SIGKILL } else { libc::SIGTERM }) };
    }

    #[cfg(not(unix))]
    fn signal(&self, _now: bool) {}
}

impl Drop for Running {
    fn drop(&mut self) {
        // First, because the number may belong to another program once this one is over.
        scripts().groups.retain(|g| *g != self.child.id());
        self.stop();
    }
}

/// Why a script did not succeed, or `None` when it did.
pub fn problem(status: ExitStatus) -> Option<String> {
    if status.success() {
        return None;
    }
    #[cfg(unix)]
    if let Some(s) = std::os::unix::process::ExitStatusExt::signal(&status) {
        return Some(format!("stopped by the system (signal {s})"));
    }
    Some(format!("exit code {}", status.code().unwrap_or(-1)))
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::{symlink, PermissionsExt};

    fn project(files: &[(&str, &str)]) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join(FOLDER)).unwrap();
        for (name, text) in files {
            let p = dir.path().join(FOLDER).join(name);
            std::fs::write(&p, text).unwrap();
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        dir
    }

    fn list(items: &[&str]) -> Vec<String> {
        items.iter().map(|x| x.to_string()).collect()
    }

    #[test]
    fn only_files_inside_the_folder_run() {
        let dir = project(&[("a.sh", "#!/bin/sh\n")]);
        std::fs::write(dir.path().join("outside.sh"), "").unwrap();
        std::fs::write(dir.path().join("scripts/plain.sh"), "").unwrap();
        symlink(dir.path().join("outside.sh"), dir.path().join("scripts/link.sh")).unwrap();
        assert!(locate(dir.path(), "a.sh").is_ok());
        for bad in ["../outside.sh", "/bin/sh", "link.sh", "none.sh", "", ".", "plain.sh"] {
            assert!(locate(dir.path(), bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn arguments_stay_text_and_secrets_stay_hidden() {
        let dir = project(&[("a.sh", "#!/bin/sh\necho \"$1|$PARAM_REGION|$SCRIPT_TEST_PW|$SCRIPT_TEST_OTHER\"\nexit 3\n")]);
        std::env::set_var("SCRIPT_TEST_PW", "topsecret");
        std::env::set_var("SCRIPT_TEST_OTHER", "leak");
        let s = Script::new(dir.path(), &list(&["a.sh", "x; echo $HOME"]), &list(&["script_test.pw"])).unwrap().param("region", "HK");
        let mut r = s.start(Stdio::null(), Stdio::piped(), Stdio::null()).unwrap();
        let last = s.record(r.child.stdout.take().unwrap(), std::io::sink()).join().unwrap();
        assert_eq!(last, "x; echo $HOME|HK|****|");
        assert_eq!(problem(r.child.wait().unwrap()).unwrap(), "exit code 3");
        assert!(Script::new(dir.path(), &list(&["a.sh"]), &list(&["SCRIPT_TEST_NONE"])).is_err());
    }

    #[test]
    fn scripts_step_back_when_asked() {
        let dir = project(&[("a.sh", "#!/bin/sh\nfor i in 1 2 3 4 5 6 7 8 9 10; do [ $(ps -o nice= -p $$) = 10 ] && exit; sleep 0.5; done\nexit 1\n")]);
        let s = Script::new(dir.path(), &list(&["a.sh"]), &[]).unwrap();
        let start = || s.start(Stdio::null(), Stdio::null(), Stdio::null()).unwrap();
        let mut before = start();
        scripts_step_back(true);
        let mut after = start();
        scripts_step_back(false);
        assert!(before.child.wait().unwrap().success() && after.child.wait().unwrap().success());
    }

    #[test]
    fn stopping_reaches_the_children() {
        let dir = project(&[("a.sh", "#!/bin/sh\nsleep 60 &\necho $!\nwait\n")]);
        let s = Script::new(dir.path(), &list(&["a.sh"]), &[]).unwrap();
        let mut r = s.start(Stdio::null(), Stdio::piped(), Stdio::null()).unwrap();
        let mut line = String::new();
        BufReader::new(r.child.stdout.take().unwrap()).read_line(&mut line).unwrap();
        let sleeper: i32 = line.trim().parse().unwrap();
        // SAFETY: signal 0 only asks whether the process exists.
        assert_eq!(unsafe { libc::kill(sleeper, 0) }, 0);
        drop(r);
        // Whoever inherits the ended process may take a moment to clear it away.
        let zombie = || std::fs::read_to_string(format!("/proc/{sleeper}/stat")).is_ok_and(|t| t.contains(") Z "));
        let gone = (0..50).any(|_| {
            std::thread::sleep(Duration::from_millis(50));
            unsafe { libc::kill(sleeper, 0) != 0 || zombie() }
        });
        assert!(gone);
    }
}
