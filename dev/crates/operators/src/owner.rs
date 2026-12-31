//! Marks a folder as belonging to a live process on this machine.
//!
//! Ownership is a `.owner` file holding this machine's identity while an exclusive `File::try_lock`
//! stays open on it. The operating system drops the lock however the process ends (including
//! `SIGKILL` and power loss), so another run on the same machine can tell a leftover folder apart
//! from one that is still in use here or on another machine sharing the disk.

use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::Path;
use std::sync::OnceLock;

pub const FILE: &str = ".owner";

/// A stable identity for this machine that survives a restart and differs from other machines.
pub fn machine() -> Option<String> {
    static ID: OnceLock<Option<String>> = OnceLock::new();
    ID.get_or_init(detect_machine).clone()
}

#[cfg(target_os = "macos")]
fn detect_machine() -> Option<String> {
    let mut uuid = [0u8; 16];
    let wait = libc::timespec { tv_sec: 1, tv_nsec: 0 };
    // SAFETY: `uuid` is 16 bytes as required by `gethostuuid(2)` and `wait` is valid.
    let rc = unsafe { libc::gethostuuid(uuid.as_mut_ptr(), &wait) };
    if rc != 0 || uuid == [0u8; 16] {
        return None;
    }
    Some(hex::encode(uuid))
}

#[cfg(target_os = "linux")]
fn detect_machine() -> Option<String> {
    let id = fs::read_to_string("/etc/machine-id").ok()?;
    let id = id.trim();
    if id.is_empty() {
        return None;
    }
    let mut buf = [0 as libc::c_char; 256];
    // SAFETY: `buf` is writable for `buf.len()` bytes.
    if unsafe { libc::gethostname(buf.as_mut_ptr(), buf.len()) } != 0 {
        return None;
    }
    buf[buf.len() - 1] = 0;
    // SAFETY: `buf` is nul-terminated.
    let host = unsafe { std::ffi::CStr::from_ptr(buf.as_ptr()) }.to_str().ok()?.trim();
    if host.is_empty() {
        return None;
    }
    Some(format!("{id}:{host}"))
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn detect_machine() -> Option<String> {
    None
}

/// Mark `folder` as owned by this process for as long as the returned `File` is kept alive.
///
/// Any failure, or an unknown machine identity, removes `.owner` and returns `None` so the folder
/// is never cleaned automatically.
pub fn own(folder: &Path) -> Option<File> {
    let id = machine()?;
    let path = folder.join(FILE);
    let mut file = File::options().write(true).create_new(true).open(&path).ok()?;
    if file.try_lock().is_err() || file.write_all(id.as_bytes()).is_err() {
        drop(file);
        let _ = fs::remove_file(&path);
        return None;
    }
    Some(file)
}

/// `true` only when `.owner` exists, holds exactly this machine's identity, and an exclusive lock
/// on a newly opened handle succeeds.
pub fn abandoned(folder: &Path) -> bool {
    let Some(me) = machine() else { return false };
    let Ok(mut file) = File::options().read(true).write(true).open(folder.join(FILE)) else {
        return false;
    };
    let mut who = String::new();
    if file.read_to_string(&mut who).is_err() || who != me {
        return false;
    }
    file.try_lock().is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn own_and_abandoned_states() {
        let dir = tempfile::tempdir().unwrap();
        let make = |name: &str| {
            let p = dir.path().join(name);
            fs::create_dir_all(&p).unwrap();
            p
        };

        // No `.owner` file.
        assert!(!abandoned(&make("none")));

        // Empty `.owner` file (someone is just creating it).
        let empty = make("empty");
        fs::write(empty.join(FILE), "").unwrap();
        assert!(!abandoned(&empty));

        // Another machine's identity.
        let other = make("other");
        let other_id = machine().map_or_else(|| "other-machine".to_string(), |m| format!("{m}-other"));
        fs::write(other.join(FILE), other_id).unwrap();
        assert!(!abandoned(&other));

        // Own -> not abandoned while held; abandoned once dropped.
        let live = make("live");
        let held = own(&live);
        #[cfg(target_os = "macos")]
        assert!(machine().is_some());
        if machine().is_some() {
            assert!(held.is_some());
            assert!(!abandoned(&live));
            drop(held);
            assert!(abandoned(&live));
        } else {
            assert!(held.is_none());
            assert!(!live.join(FILE).exists());
            assert!(!abandoned(&live));
        }
    }
}
