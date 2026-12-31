//! Started by a double click: the same as `clearpipe ui --open` with the project of the home folder.
//! Without arguments in a terminal, the program still prints its help.

use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Start {
    /// A window with text belongs to it, which shows what happens.
    Window,
    /// From an app of macOS: nothing can be seen but what it opens.
    App,
}

/// How the program was started, when it was by a double click.
pub fn double_click() -> Option<Start> {
    if std::env::args_os().len() != 1 {
        return None;
    }
    #[cfg(windows)]
    return own_console().then_some(Start::Window);
    #[cfg(not(windows))]
    {
        use std::io::IsTerminal;
        let (first, cwd) = (std::env::args_os().next()?, std::env::current_dir().ok()?);
        let home = std::env::var_os("HOME")?;
        let program = std::env::current_exe().ok()?;
        on_mac(cfg!(target_os = "macos"), Path::new(&first), &program, &cwd, Path::new(&home), std::io::stdin().is_terminal() && std::io::stdout().is_terminal())
    }
}

/// Finder starts an app without a terminal. For a bare program it opens Terminal, which runs the
/// whole path from the home folder; that is all there is to tell it from a person who types.
#[cfg_attr(windows, allow(dead_code))]
fn on_mac(mac: bool, first: &Path, program: &Path, cwd: &Path, home: &Path, terminal: bool) -> Option<Start> {
    if !mac {
        return None;
    }
    if !terminal {
        return program.to_string_lossy().contains(".app/Contents/MacOS/").then_some(Start::App);
    }
    (first.is_absolute() && cwd == home).then_some(Start::Window)
}

/// Explorer gives the program a console of its own; in a terminal, the shell is in it as well.
#[cfg(windows)]
fn own_console() -> bool {
    #[link(name = "kernel32")]
    extern "system" {
        fn GetConsoleProcessList(list: *mut u32, count: u32) -> u32;
    }
    let mut list = [0u32; 2];
    // SAFETY: the list has room for as many as are said.
    unsafe { GetConsoleProcessList(list.as_mut_ptr(), 2) == 1 }
}

/// Open the address in the browser of this person. `BROWSER` names another program for it.
pub fn open(url: &str) -> Result<()> {
    let mut c = match std::env::var_os("BROWSER").filter(|b| !b.is_empty()) {
        Some(b) => Command::new(b),
        None if cfg!(windows) => {
            let mut c = Command::new("rundll32");
            c.arg("url.dll,FileProtocolHandler");
            c
        }
        None => Command::new(if cfg!(target_os = "macos") { "open" } else { "xdg-open" }),
    };
    c.arg(url).stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null()).spawn().context("cannot open the browser")?;
    Ok(())
}

/// Start the pages in a program of their own and leave. macOS does not start an app a second time
/// while the first one runs, so a second double click would do nothing.
pub fn launch(home: &Path) -> Result<()> {
    let started = start_apart(home);
    if let Err(e) = &started {
        let say = "on run argv\ndisplay alert \"ClearPipe ETL could not start\" message (item 1 of argv) as critical\nend run";
        let _ = Command::new("osascript").args(["-e", say, &format!("{e:#}")]).stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null()).status();
    }
    started
}

fn start_apart(home: &Path) -> Result<()> {
    let said = tempfile::NamedTempFile::new()?;
    let mut c = Command::new(std::env::current_exe()?);
    c.args(["ui", "--open", "--home"]).arg(home).stdin(Stdio::null()).stdout(said.reopen()?).stderr(said.reopen()?);
    #[cfg(unix)]
    std::os::unix::process::CommandExt::process_group(&mut c, 0);
    let mut child = c.spawn().context("cannot start")?;
    let since = Instant::now();
    // It tells the address when the pages can be opened; one that only opened the browser ends.
    while since.elapsed() < Duration::from_secs(60) {
        let text = std::fs::read_to_string(said.path()).unwrap_or_default();
        match child.try_wait()? {
            Some(s) if s.success() => return Ok(()),
            Some(_) => {
                // Before the error is what it said in the meantime, such as the folder of the project.
                let text = text.trim();
                bail!("{}", text.split_once("Error: ").map_or(text, |(_, why)| why))
            }
            None if text.contains("ClearPipe master running at ") => return Ok(()),
            None => std::thread::sleep(Duration::from_millis(100)),
        }
    }
    Ok(())
}

// The rule of macOS, with its paths.
#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn only_a_double_click_starts_without_arguments() {
        let (p, home) = (Path::new("/Users/a/Downloads/clearpipe"), Path::new("/Users/a"));
        let app = Path::new("/Applications/ClearPipe ETL.app/Contents/MacOS/clearpipe");
        assert_eq!(on_mac(true, p, p, home, home, true), Some(Start::Window));
        assert_eq!(on_mac(true, app, app, Path::new("/"), home, false), Some(Start::App));
        // Typed: a name that is on the PATH, a short path, or in another folder.
        assert_eq!(on_mac(true, Path::new("clearpipe"), p, home, home, true), None);
        assert_eq!(on_mac(true, Path::new("./clearpipe"), p, home, home, true), None);
        assert_eq!(on_mac(true, p, p, Path::new("/tmp"), home, true), None);
        // The program in the app, used as a command; and any program that runs it with its output caught.
        assert_eq!(on_mac(true, Path::new("clearpipe"), app, home, home, true), None);
        assert_eq!(on_mac(true, p, p, home, home, false), None);
        assert_eq!(on_mac(false, p, p, home, home, true), None);
    }
}
