//! Git of the machine. Nothing needs it: a new project becomes a repository, and a run notes its commit.

use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;

/// Every Mac has this file, but without Apple's developer tools it only opens a window that offers to install them.
const APPLE: &str = "/usr/bin/git";

/// The command `git`, or None where there is none to start.
pub fn command() -> Option<Command> {
    static GIT: OnceLock<Option<PathBuf>> = OnceLock::new();
    GIT.get_or_init(|| {
        if cfg!(target_os = "macos") { on_a_mac(&std::env::var_os("PATH")?, developer_tools) } else { Some("git".into()) }
    })
    .as_ref()
    .map(Command::new)
}

fn on_a_mac(path: &OsStr, tools: impl FnOnce() -> Option<PathBuf>) -> Option<PathBuf> {
    let first = std::env::split_paths(path).map(|d| d.join("git")).find(|f| f.is_file())?;
    if first != Path::new(APPLE) {
        return Some(first);
    }
    Some(tools()?.join("usr/bin/git")).filter(|f| f.is_file())
}

/// Where Apple's tools are. This question opens no window.
fn developer_tools() -> Option<PathBuf> {
    let o = Command::new("/usr/bin/xcode-select").arg("-p").output().ok().filter(|o| o.status.success())?;
    Some(String::from_utf8(o.stdout).ok()?.trim_end().into())
}

#[cfg(all(test, target_os = "macos"))]
mod tests {
    use super::*;

    #[test]
    fn the_git_of_apple_is_only_used_with_the_developer_tools() {
        let dir = tempfile::tempdir().unwrap();
        let (own, tools) = (dir.path().join("own"), dir.path().join("tools"));
        for d in [own.clone(), tools.join("usr/bin")] {
            std::fs::create_dir_all(&d).unwrap();
            std::fs::write(d.join("git"), "").unwrap();
        }
        let apple = OsStr::new("/nowhere:/usr/bin:/bin");
        assert_eq!(on_a_mac(apple, || None), None);
        assert_eq!(on_a_mac(apple, || Some(dir.path().join("removed"))), None);
        assert_eq!(on_a_mac(apple, || Some(tools.clone())), Some(tools.join("usr/bin/git")));
        // One of the person's own comes first and needs no tools of Apple.
        let both = std::env::join_paths([own.as_path(), Path::new("/usr/bin")]).unwrap();
        assert_eq!(on_a_mac(&both, || panic!("not asked")), Some(own.join("git")));
        assert_eq!(on_a_mac(OsStr::new("/nowhere"), || panic!("not asked")), None);
    }
}
