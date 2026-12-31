//! How much room there is, and whether two folders are on the same disk.

use std::path::Path;

/// Bytes that this user can still write there; `None` when the system does not say.
#[cfg(unix)]
pub fn free(dir: &Path) -> Option<u64> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(dir.as_os_str().as_bytes()).ok()?;
    let mut s = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: the path ends with a zero, and `s` is only read after the call filled it in.
    let s = unsafe { (libc::statvfs(path.as_ptr(), s.as_mut_ptr()) == 0).then(|| s.assume_init())? };
    #[allow(clippy::unnecessary_cast)]
    Some(s.f_bavail as u64 * s.f_frsize as u64)
}

/// Asked for the folder and not for a drive: it can also be a share of another machine.
#[cfg(windows)]
pub fn free(dir: &Path) -> Option<u64> {
    use std::os::windows::ffi::OsStrExt;
    #[link(name = "kernel32")]
    extern "system" {
        fn GetDiskFreeSpaceExW(dir: *const u16, mine: *mut u64, total: *mut u64, free: *mut u64) -> i32;
    }
    // A share is only found with a backslash at its end.
    let path: Vec<u16> = dir.join("").as_os_str().encode_wide().chain([0]).collect();
    let mut mine = 0;
    // SAFETY: the path ends with a zero, and the system may leave out what is null.
    let ok = unsafe { GetDiskFreeSpaceExW(path.as_ptr(), &mut mine, std::ptr::null_mut(), std::ptr::null_mut()) };
    (ok != 0).then_some(mine)
}

/// `false` also when nobody can tell.
#[cfg(unix)]
pub fn same(a: &Path, b: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    matches!((a.metadata(), b.metadata()), (Ok(a), Ok(b)) if a.dev() == b.dev())
}

#[cfg(windows)]
pub fn same(a: &Path, b: &Path) -> bool {
    let first = |p: &Path| ir::canonical(p).ok().and_then(|p| p.components().next().map(|c| c.as_os_str().to_ascii_lowercase()));
    first(a).is_some_and(|x| first(b) == Some(x))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_folder_has_room_and_is_on_its_own_disk() {
        let t = tempfile::tempdir().unwrap();
        assert!(free(t.path()).is_some_and(|n| n > 0));
        assert!(same(t.path(), t.path()));
        let gone = t.path().join("not there");
        assert!(!same(t.path(), &gone));
    }
}
