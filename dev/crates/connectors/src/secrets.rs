//! Where the password of a connection comes from: the environment variable that the connection
//! names, or else what a person typed on a page. That one is kept encrypted in the home folder of
//! this machine, for one project folder. It is never written to a file of the project, and nothing
//! here or on the pages shows it again.
//!
//! The key is in a file of its own beside the passwords, and only the user that runs ClearPipe can
//! read the two. So a copy of the passwords alone is of no use; who can sign in as that user can
//! read them.

use std::collections::BTreeMap;
use std::fs;
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

use anyhow::{anyhow, bail, Context, Result};
use base64::{prelude::BASE64_STANDARD as BASE64, Engine};
use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey, AES_256_GCM, NONCE_LEN};
use ring::rand::{SecureRandom, SystemRandom};

/// The project that the program works in and its home folder; set when it starts, also for the
/// programs it starts.
const PROJECT_NOW: &str = "CLEARPIPE_PROJECT_NOW";
const HOME: &str = "CLEARPIPE_HOME";

/// Names of the two files in the home folder.
pub const FILES: [&str; 2] = ["passwords.json", "passwords.key"];

/// Project folder, name of the variable, and the password: a random start and the encrypted text.
type Kept = BTreeMap<String, BTreeMap<String, String>>;

fn home() -> Result<PathBuf> {
    std::env::var_os(HOME).filter(|h| !h.is_empty()).map(PathBuf::from).context("there is no home folder to keep the password in")
}

fn in_environment(name: &str) -> bool {
    std::env::var_os(name).is_some_and(|v| !v.is_empty())
}

/// The password, or `None` when it is nowhere. It is empty only when somebody set it to nothing.
pub(crate) fn find(name: &str) -> Result<Option<String>> {
    let given = std::env::var(name).ok();
    if given.as_ref().is_some_and(|p| !p.is_empty()) {
        return Ok(given);
    }
    let kept = match (std::env::var_os(PROJECT_NOW), home()) {
        (Some(root), Ok(home)) => Safe(home).find(Path::new(&root), name).with_context(|| format!("cannot read the password for {name} that is kept on this machine"))?,
        _ => None,
    };
    Ok(kept.or(given))
}

/// The password, and what to add to an error message when there is none.
pub(crate) fn password(name: &str) -> (Option<String>, String) {
    match find(name) {
        Ok(Some(p)) => (Some(p), String::new()),
        Ok(None) => (None, format!("; environment variable {name} is not set")),
        Err(e) => (None, format!("; {e:#}")),
    }
}

/// Where the password is: `env`, `kept` or nowhere. One that can no longer be read counts as nowhere.
pub fn place(root: &Path, name: &str) -> Option<&'static str> {
    if in_environment(name) {
        return Some("env");
    }
    matches!(Safe(home().ok()?).find(root, name), Ok(Some(_))).then_some("kept")
}

/// Keep a password on this machine, in place of an earlier one.
pub fn keep(root: &Path, name: &str, password: &str) -> Result<()> {
    if password.is_empty() {
        bail!("type the password first");
    }
    Safe(home()?).keep(root, name, password)
}

pub fn forget(root: &Path, name: &str) -> Result<()> {
    Safe(home()?).forget(root, name)
}

/// The home folder, for the two files in it.
struct Safe(PathBuf);

/// Two pages may change a password at the same time.
static CHANGING: Mutex<()> = Mutex::new(());

impl Safe {
    fn project(root: &Path) -> String {
        ir::canonical(root).unwrap_or_else(|_| root.to_path_buf()).display().to_string()
    }

    fn read(&self, file: &str) -> Result<Option<Vec<u8>>> {
        let file = self.0.join(file);
        match fs::read(&file) {
            Ok(b) => Ok(Some(b)),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e).with_context(|| format!("cannot read '{}'", file.display())),
        }
    }

    /// All of it or nothing, and only for this user: `tempfile` makes files that nobody else can open.
    fn write(&self, file: &str, bytes: &[u8]) -> Result<()> {
        let to = self.0.join(file);
        let write = || -> Result<()> {
            fs::create_dir_all(&self.0)?;
            let mut f = tempfile::NamedTempFile::new_in(&self.0)?;
            f.write_all(bytes)?;
            f.as_file().sync_all()?;
            f.persist(&to)?;
            Ok(())
        };
        write().with_context(|| format!("cannot write '{}'", to.display()))
    }

    fn kept(&self) -> Result<Kept> {
        let Some(b) = self.read(FILES[0])? else { return Ok(Kept::new()) };
        serde_json::from_slice(&b).with_context(|| format!("'{}' has a mistake", self.0.join(FILES[0]).display()))
    }

    fn key(&self) -> Result<Option<LessSafeKey>> {
        let Some(b) = self.read(FILES[1])? else { return Ok(None) };
        let b = BASE64.decode(b.trim_ascii()).ok();
        let key = b.and_then(|b| UnboundKey::new(&AES_256_GCM, &b).ok());
        key.map(|k| Some(LessSafeKey::new(k))).with_context(|| format!("'{}' has a mistake", self.0.join(FILES[1]).display()))
    }

    /// What a password belongs to is sealed with it, so it cannot be moved to another connection.
    fn belongs(project: &str, name: &str) -> Aad<Vec<u8>> {
        Aad::from(format!("{project}\n{name}").into_bytes())
    }

    fn find(&self, root: &Path, name: &str) -> Result<Option<String>> {
        let project = Self::project(root);
        let kept = self.kept()?;
        let Some(sealed) = kept.get(&project).and_then(|p| p.get(name)) else { return Ok(None) };
        let open = |key: LessSafeKey| {
            let mut all = BASE64.decode(sealed).ok()?;
            let (nonce, text) = all.split_at_mut_checked(NONCE_LEN)?;
            let text = key.open_in_place(Nonce::try_assume_unique_for_key(nonce).ok()?, Self::belongs(&project, name), text).ok()?;
            String::from_utf8(text.to_vec()).ok()
        };
        self.key()?.and_then(open).map(Some).context("it does not fit the key on this machine; type the password again on the page of the connection")
    }

    fn keep(&self, root: &Path, name: &str, password: &str) -> Result<()> {
        let _one = CHANGING.lock().unwrap_or_else(PoisonError::into_inner);
        let (project, mut kept, random) = (Self::project(root), self.kept()?, SystemRandom::new());
        let failed = |_| anyhow!("cannot encrypt the password");
        let key = match self.key()? {
            Some(k) => k,
            None => {
                let mut new = [0; 32];
                random.fill(&mut new).map_err(failed)?;
                self.write(FILES[1], BASE64.encode(new).as_bytes())?;
                LessSafeKey::new(UnboundKey::new(&AES_256_GCM, &new).map_err(failed)?)
            }
        };
        let mut nonce = [0; NONCE_LEN];
        random.fill(&mut nonce).map_err(failed)?;
        let mut text = password.as_bytes().to_vec();
        key.seal_in_place_append_tag(Nonce::assume_unique_for_key(nonce), Self::belongs(&project, name), &mut text).map_err(failed)?;
        kept.entry(project).or_default().insert(name.to_string(), BASE64.encode([&nonce[..], &text].concat()));
        self.write(FILES[0], &serde_json::to_vec_pretty(&kept)?)
    }

    fn forget(&self, root: &Path, name: &str) -> Result<()> {
        let _one = CHANGING.lock().unwrap_or_else(PoisonError::into_inner);
        let (project, mut kept) = (Self::project(root), self.kept()?);
        if kept.get_mut(&project).and_then(|p| p.remove(name)).is_none() {
            return Ok(());
        }
        kept.retain(|_, p| !p.is_empty());
        self.write(FILES[0], &serde_json::to_vec_pretty(&kept)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_password_is_kept_encrypted_for_one_project() {
        let t = tempfile::tempdir().unwrap();
        let (safe, a, b) = (Safe(t.path().join("home")), t.path().join("a"), t.path().join("b"));
        assert_eq!(safe.find(&a, "X").unwrap(), None);
        safe.forget(&a, "X").unwrap();
        assert!(!safe.0.exists(), "looking makes nothing");
        safe.keep(&a, "X", "first").unwrap();
        safe.keep(&a, "X", "密碼 'x\" 1").unwrap();
        safe.keep(&a, "Y", "密碼 'x\" 1").unwrap();
        assert_eq!(safe.find(&a, "X").unwrap().as_deref(), Some("密碼 'x\" 1"));
        assert_eq!((safe.find(&b, "X").unwrap(), safe.find(&a, "Z").unwrap()), (None, None));

        let kept = safe.kept().unwrap();
        let of = &kept[&Safe::project(&a)];
        assert_ne!(of["X"], of["Y"], "the same password does not look the same twice");
        for f in FILES {
            assert!(!fs::read_to_string(safe.0.join(f)).unwrap().contains("密碼"));
            #[cfg(unix)]
            assert_eq!(std::os::unix::fs::PermissionsExt::mode(&fs::metadata(safe.0.join(f)).unwrap().permissions()) & 0o777, 0o600);
        }
        safe.forget(&a, "X").unwrap();
        safe.forget(&a, "X").unwrap();
        assert_eq!((safe.find(&a, "X").unwrap(), safe.find(&a, "Y").unwrap().is_some()), (None, true));
    }

    #[test]
    fn what_was_changed_or_has_lost_its_key_is_not_used() {
        let t = tempfile::tempdir().unwrap();
        let (safe, a) = (Safe(t.path().into()), t.path().join("a"));
        safe.keep(&a, "X", "one").unwrap();
        safe.keep(&a, "Y", "two").unwrap();
        let mut kept = safe.kept().unwrap();
        let of = kept.get_mut(&Safe::project(&a)).unwrap();
        let y = of["Y"].clone();
        of.insert("X".into(), y);
        safe.write(FILES[0], &serde_json::to_vec(&kept).unwrap()).unwrap();
        let e = safe.find(&a, "X").unwrap_err().to_string();
        assert!(e.contains("type the password again"), "{e}");
        fs::remove_file(t.path().join(FILES[1])).unwrap();
        assert!(safe.find(&a, "Y").is_err());
        // Typing it again makes it right.
        safe.keep(&a, "Y", "three").unwrap();
        assert_eq!(safe.find(&a, "Y").unwrap().as_deref(), Some("three"));
    }

    #[test]
    fn the_environment_comes_first() {
        const NAME: &str = "CLEARPIPE_TEST_ENV_PASSWORD";
        assert_eq!(password(NAME), (None, format!("; environment variable {NAME} is not set")));
        std::env::set_var(NAME, "");
        assert_eq!(password(NAME), (Some(String::new()), String::new()));
        std::env::set_var(NAME, "x");
        assert_eq!(password(NAME), (Some("x".to_string()), String::new()));
        assert_eq!(place(Path::new("."), NAME), Some("env"));
        std::env::remove_var(NAME);
    }
}
