//! Who may sign in to the pages: accounts, their passwords, and who is signed in now. They are kept
//! in one SQLite file of the machine, outside every project, so that they never get into git, the
//! versions of a design or a package. Of a password only its Argon2id hash is kept, and of a
//! sign-in only the hash of its key.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use argon2::password_hash::phc::PasswordHash;
use argon2::{Argon2, PasswordHasher, PasswordVerifier};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// The file in the home folder.
pub const FILE: &str = "accounts.db";
/// A sign-in ends after this long without use, and at the latest after `LONGEST`. In seconds.
const UNUSED: i64 = 12 * 3600;
pub const LONGEST: i64 = 7 * 24 * 3600;
/// From this many wrong passwords in a row on, each try has to wait.
const TRIES: i64 = 5;
const WAIT: i64 = 60;
/// Wrong passwords are forgotten after this long.
const FORGET: i64 = 3600;
const SHORTEST_PASSWORD: usize = 12;
const LONGEST_PASSWORD: usize = 1024;

const TABLES: &str = "
CREATE TABLE IF NOT EXISTS accounts (
  id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE, password TEXT NOT NULL,
  roles TEXT NOT NULL, personal INTEGER NOT NULL DEFAULT 0, active INTEGER NOT NULL DEFAULT 1, made INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS records (
  id INTEGER PRIMARY KEY, at INTEGER NOT NULL, who TEXT NOT NULL, place TEXT NOT NULL, project TEXT NOT NULL,
  what TEXT NOT NULL, item TEXT NOT NULL, ok INTEGER NOT NULL, note TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS sessions (
  key BLOB PRIMARY KEY, account INTEGER NOT NULL REFERENCES accounts (id) ON DELETE CASCADE,
  made INTEGER NOT NULL, used INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS tries (
  name TEXT PRIMARY KEY, wrong INTEGER NOT NULL, last INTEGER NOT NULL) WITHOUT ROWID;
";

/// What an account is for. It can have several, of which only the first two do not include another.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    /// Sees the design and the data, and changes nothing.
    Viewer,
    /// Starts and stops the work, and does not see the data.
    Operator,
    /// Changes the design; also everything of the two above.
    Builder,
    /// Everything.
    Admin,
}

impl Role {
    pub const ALL: [Self; 4] = [Self::Viewer, Self::Operator, Self::Builder, Self::Admin];

    pub fn name(self) -> &'static str {
        ["viewer", "operator", "builder", "admin"][self as usize]
    }
}

impl std::str::FromStr for Role {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        Self::ALL.into_iter().find(|r| r.name() == s.trim()).with_context(|| format!("there is no role '{s}'; use viewer, operator, builder or admin"))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Account {
    pub name: String,
    pub roles: Vec<Role>,
    /// Given by an admin: personal data is shown as it is.
    pub personal: bool,
    pub active: bool,
}

impl Account {
    /// Whether one of its roles is this one or includes it.
    pub fn may(&self, role: Role) -> bool {
        self.roles.iter().any(|r| *r == role || *r > role && *r >= Role::Builder)
    }

    /// A pipeline can write personal data anywhere, so hiding it from who writes them would be no use.
    pub fn sees_personal(&self) -> bool {
        self.may(Role::Builder) || self.personal && self.may(Role::Viewer)
    }
}

/// Something that somebody did.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Record {
    /// Seconds since 1970.
    pub at: i64,
    pub who: String,
    /// The address of the machine, or `command`.
    pub place: String,
    pub project: String,
    pub what: String,
    pub item: String,
    pub ok: bool,
    pub note: String,
}

/// Why somebody was not let in. It never says whether there is such an account.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refused {
    Wrong,
    /// Seconds until the next try.
    Wait(i64),
}

pub struct Accounts {
    db: Connection,
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

/// Hashing takes 19 MB each time, so it is done for one person at a time.
static ONE: Mutex<()> = Mutex::new(());

fn hash(password: &str) -> Result<String> {
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    let hash: PasswordHash = Argon2::default().hash_password(password.as_bytes()).map_err(|e| anyhow::anyhow!("the password could not be hashed: {e}"))?;
    Ok(hash.to_string())
}

fn is_right(password: &str, hash: &str) -> Result<bool> {
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    let hash = PasswordHash::new(hash).map_err(|e| anyhow::anyhow!("the password of this account cannot be read: {e}"))?;
    Ok(Argon2::default().verify_password(password.as_bytes(), &hash).is_ok())
}

/// The name as it is kept: people type capitals and spaces by accident.
fn name_of(typed: &str) -> Result<String> {
    let name = typed.trim().to_ascii_lowercase();
    let good = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || "._-".contains(c);
    if name.is_empty() || name.len() > 64 || !name.chars().all(good) || !name.starts_with(|c: char| c.is_ascii_alphanumeric()) {
        bail!("this cannot be the name of an account; use letters, digits, '.', '_' and '-', and start with a letter or digit");
    }
    Ok(name)
}

fn check_password(name: &str, password: &str) -> Result<()> {
    if password.chars().count() < SHORTEST_PASSWORD {
        bail!("a password needs at least {SHORTEST_PASSWORD} characters");
    }
    if password.len() > LONGEST_PASSWORD {
        bail!("this password is too long");
    }
    if password.trim().eq_ignore_ascii_case(name) {
        bail!("the password must not be the name of the account");
    }
    Ok(())
}

fn roles_text(roles: &[Role]) -> Result<String> {
    let mut all = roles.to_vec();
    all.sort();
    all.dedup();
    // The last one includes all others when it is one of these.
    if let Some(last) = all.last().copied().filter(|r| *r >= Role::Builder) {
        all = vec![last];
    }
    if all.is_empty() {
        bail!("an account needs a role: viewer, operator, builder or admin");
    }
    Ok(all.iter().map(|r| r.name()).collect::<Vec<_>>().join(","))
}

fn account(name: String, roles: &str, personal: bool, active: bool) -> Result<Account> {
    Ok(Account { name, roles: roles.split(',').map(str::parse).collect::<Result<_>>()?, personal, active })
}

fn key_hash(key: &str) -> Vec<u8> {
    Sha256::digest(key.as_bytes()).to_vec()
}

impl Accounts {
    /// `None` when nobody has made an account on this machine yet: then nobody has to sign in.
    pub fn find(file: &Path) -> Result<Option<Self>> {
        if !file.try_exists().with_context(|| format!("cannot look for '{}'", file.display()))? {
            return Ok(None);
        }
        let all = Self::open(file)?;
        let any: bool = all.db.query_row("SELECT EXISTS (SELECT 1 FROM accounts)", [], |r| r.get(0))?;
        Ok(any.then_some(all))
    }

    /// Makes the file when it is not there.
    pub fn open(file: &Path) -> Result<Self> {
        let at = || format!("cannot open the accounts in '{}'", file.display());
        only_for_us(file).with_context(at)?;
        let db = Connection::open(file).with_context(at)?;
        db.busy_timeout(Duration::from_secs(10))?;
        db.pragma_update(None, "foreign_keys", true)?;
        db.execute_batch(TABLES).with_context(at)?;
        Ok(Self { db })
    }

    pub fn list(&self) -> Result<Vec<Account>> {
        let mut q = self.db.prepare("SELECT name, roles, personal, active FROM accounts ORDER BY name")?;
        let all = q.query_map([], |r| Ok((r.get(0)?, r.get::<_, String>(1)?, r.get(2)?, r.get(3)?)))?.collect::<Result<Vec<_>, _>>()?;
        all.into_iter().map(|(name, roles, personal, active)| account(name, &roles, personal, active)).collect()
    }

    pub fn add(&self, name: &str, password: &str, roles: &[Role]) -> Result<Account> {
        self.insert(name, password, roles, "1")
    }

    /// The first account of this machine, for whoever turns the sign-in on. Refused when there is one.
    pub fn add_first(&self, name: &str, password: &str) -> Result<Account> {
        self.insert(name, password, &[Role::Admin], "NOT EXISTS (SELECT 1 FROM accounts)")
    }

    fn insert(&self, name: &str, password: &str, roles: &[Role], only_when: &str) -> Result<Account> {
        let name = name_of(name)?;
        check_password(&name, password)?;
        let roles = roles_text(roles)?;
        // With nobody who may manage the accounts, nobody could be let in on the pages.
        let any: bool = self.db.query_row("SELECT EXISTS (SELECT 1 FROM accounts)", [], |r| r.get(0))?;
        if !any && roles != Role::Admin.name() {
            bail!("the first account must be an admin");
        }
        let sql = format!("INSERT OR IGNORE INTO accounts (name, password, roles, made) SELECT ?1, ?2, ?3, ?4 WHERE {only_when}");
        if self.db.execute(&sql, params![name, hash(password)?, roles, now()])? == 0 {
            bail!("there is already an account '{}'", if any { &name } else { "of somebody else" });
        }
        account(name, &roles, false, true)
    }

    pub fn set_personal(&mut self, name: &str, shown: bool) -> Result<()> {
        self.change(&name_of(name)?, "UPDATE accounts SET personal = ?2 WHERE name = ?1", &shown, false)
    }

    /// They hold from the next click on.
    pub fn set_roles(&mut self, name: &str, roles: &[Role]) -> Result<()> {
        self.change(&name_of(name)?, "UPDATE accounts SET roles = ?2 WHERE name = ?1", &roles_text(roles)?, false)
    }

    /// Whoever is signed in with this account has to sign in again.
    pub fn set_password(&mut self, name: &str, password: &str) -> Result<()> {
        let name = name_of(name)?;
        check_password(&name, password)?;
        self.change(&name, "UPDATE accounts SET password = ?2 WHERE name = ?1", &hash(password)?, true)
    }

    /// An account that is turned off is kept, so that its name in the records stays clear.
    pub fn set_active(&mut self, name: &str, active: bool) -> Result<()> {
        self.change(&name_of(name)?, "UPDATE accounts SET active = ?2 WHERE name = ?1", &active, true)
    }

    fn change(&mut self, name: &str, sql: &str, value: &dyn rusqlite::ToSql, sign_out: bool) -> Result<()> {
        let t = self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if t.execute(sql, params![name, value])? == 0 {
            bail!("there is no account '{name}'");
        }
        if !t.query_row("SELECT EXISTS (SELECT 1 FROM accounts WHERE active AND roles = 'admin')", [], |r| r.get::<_, bool>(0))? {
            bail!("'{name}' is the only admin; make somebody else one first");
        }
        if sign_out {
            t.execute("DELETE FROM sessions WHERE account = (SELECT id FROM accounts WHERE name = ?1)", [name])?;
            t.execute("DELETE FROM tries WHERE name = ?1", [name])?;
        }
        t.commit()?;
        Ok(())
    }

    /// The key of the new sign-in. Only the browser keeps it.
    pub fn sign_in(&mut self, name: &str, password: &str) -> Result<Result<String, Refused>> {
        self.sign_in_at(name, password, now())
    }

    fn sign_in_at(&mut self, name: &str, password: &str, now: i64) -> Result<Result<String, Refused>> {
        let Ok(name) = name_of(name) else { return Ok(Err(Refused::Wrong)) };
        if password.len() > LONGEST_PASSWORD {
            return Ok(Err(Refused::Wrong));
        }
        // Counted before looking, so that many tries at the same time count too.
        let t = self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        t.execute("DELETE FROM tries WHERE last <= ?1", [now - FORGET])?;
        let before: Option<(i64, i64)> = t.query_row("SELECT wrong, last FROM tries WHERE name = ?1", [&name], |r| Ok((r.get(0)?, r.get(1)?))).optional()?;
        if let Some((_, last)) = before.filter(|(wrong, last)| *wrong >= TRIES && last + WAIT > now) {
            return Ok(Err(Refused::Wait(last + WAIT - now)));
        }
        t.execute("INSERT INTO tries VALUES (?1, 1, ?2) ON CONFLICT (name) DO UPDATE SET wrong = wrong + 1, last = ?2", params![name, now])?;
        let found: Option<(i64, String)> = t.query_row("SELECT id, password FROM accounts WHERE name = ?1 AND active", [&name], |r| Ok((r.get(0)?, r.get(1)?))).optional()?;
        t.commit()?;

        let Some((id, kept)) = found else {
            // As slow as a wrong password, so that the time does not tell which names there are.
            hash(password)?;
            return Ok(Err(Refused::Wrong));
        };
        if !is_right(password, &kept)? {
            return Ok(Err(Refused::Wrong));
        }
        let mut random = [0u8; 32];
        getrandom::fill(&mut random).map_err(|e| anyhow::anyhow!("the system gives no random numbers: {e}"))?;
        let key = hex::encode(random);
        let t = self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        t.execute("DELETE FROM tries WHERE name = ?1", [&name])?;
        t.execute("DELETE FROM sessions WHERE made <= ?1 OR used <= ?2", [now - LONGEST, now - UNUSED])?;
        // The account may have been changed while its password was looked at.
        let made = t.execute(
            "INSERT INTO sessions SELECT ?1, id, ?2, ?2 FROM accounts WHERE id = ?3 AND active AND password = ?4",
            params![key_hash(&key), now, id, kept],
        )?;
        t.commit()?;
        Ok(if made == 1 { Ok(key) } else { Err(Refused::Wrong) })
    }

    /// Whose key this is, when it still holds.
    pub fn who(&self, key: &str) -> Result<Option<Account>> {
        self.who_at(key, now())
    }

    fn who_at(&self, key: &str, now: i64) -> Result<Option<Account>> {
        let key = key_hash(key);
        let found = self.db.query_row(
            "SELECT a.name, a.roles, a.personal, s.used FROM sessions s JOIN accounts a ON a.id = s.account WHERE s.key = ?1 AND a.active AND s.made > ?2 AND s.used > ?3",
            params![key, now - LONGEST, now - UNUSED],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, bool>(2)?, r.get::<_, i64>(3)?)),
        );
        let Some((name, roles, personal, used)) = found.optional()? else { return Ok(None) };
        // The pages ask every few seconds; not each of them has to write.
        if used + 60 <= now {
            self.db.execute("UPDATE sessions SET used = ?2 WHERE key = ?1", params![key, now])?;
        }
        account(name, &roles, personal, true).map(Some)
    }

    /// Write down what somebody did. Never a password, a key or data.
    pub fn note(&self, r: &Record) -> Result<()> {
        self.db.execute(
            "INSERT INTO records (at, who, place, project, what, item, ok, note) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![now(), r.who, r.place, r.project, r.what, r.item, r.ok, r.note],
        )?;
        Ok(())
    }

    /// The newest first, before the record with this number, with their numbers. `who` can be empty.
    pub fn records(&self, before: Option<i64>, who: &str, limit: usize) -> Result<Vec<(i64, Record)>> {
        let mut q = self.db.prepare(
            "SELECT id, at, who, place, project, what, item, ok, note FROM records WHERE id < ?1 AND (?2 = '' OR who = ?2) ORDER BY id DESC LIMIT ?3",
        )?;
        let all = q.query_map(params![before.unwrap_or(i64::MAX), who, limit as i64], |r| {
            let record = Record { at: r.get(1)?, who: r.get(2)?, place: r.get(3)?, project: r.get(4)?, what: r.get(5)?, item: r.get(6)?, ok: r.get(7)?, note: r.get(8)? };
            Ok((r.get(0)?, record))
        })?;
        Ok(all.collect::<Result<_, _>>()?)
    }

    pub fn sign_out(&self, key: &str) -> Result<()> {
        self.db.execute("DELETE FROM sessions WHERE key = ?1", [key_hash(key)])?;
        Ok(())
    }
}

/// Compare two secrets without telling, by the time it takes, how much of them is the same.
pub fn same_secret(a: &str, b: &str) -> bool {
    key_hash(a) == key_hash(b)
}

/// Where the accounts of a home folder are.
pub fn file_in(home: &Path) -> PathBuf {
    home.join(FILE)
}

/// Make the file before SQLite does, so that no other user of the machine can ever read it. The
/// files that SQLite puts next to it get the same rights.
fn only_for_us(file: &Path) -> Result<()> {
    let mut how = fs::OpenOptions::new();
    how.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut how, 0o600);
    match how.open(file) {
        Ok(_) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(e) => Err(e.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GOOD: &str = "correct horse battery";
    const ADMIN: &[Role] = &[Role::Admin];

    fn new() -> (tempfile::TempDir, Accounts) {
        let d = tempfile::tempdir().unwrap();
        let a = Accounts::open(&file_in(d.path())).unwrap();
        (d, a)
    }

    #[test]
    fn nobody_signs_in_before_there_is_an_account() {
        let d = tempfile::tempdir().unwrap();
        let file = file_in(d.path());
        assert!(Accounts::find(&file).unwrap().is_none() && !file.exists(), "looking makes no file");
        let a = Accounts::open(&file).unwrap();
        assert!(Accounts::find(&file).unwrap().is_none());
        a.add("amy", GOOD, ADMIN).unwrap();
        assert!(Accounts::find(&file).unwrap().is_some());
        // A file that cannot be read must not open the pages to everybody.
        fs::write(&file, "this is no database, and long enough to be looked at as one".repeat(20)).unwrap();
        assert!(Accounts::find(&file).is_err());
    }

    #[test]
    fn a_key_holds_until_it_is_given_back_or_too_old() {
        let (_d, mut a) = new();
        a.add("Amy ", GOOD, ADMIN).unwrap();
        let t = 1_000_000;
        let key = a.sign_in_at("AMY", GOOD, t).unwrap().unwrap();
        assert_eq!(a.who_at(&key, t + 1).unwrap().unwrap().name, "amy");
        assert_eq!(a.who_at("something else", t + 1).unwrap(), None);
        assert_eq!(a.who_at(&key, t + UNUSED).unwrap(), None, "not used for too long");
        let mut at = t;
        while at < t + LONGEST - 3600 {
            at += 3600;
            assert!(a.who_at(&key, at).unwrap().is_some(), "used every hour");
        }
        assert_eq!(a.who_at(&key, t + LONGEST).unwrap(), None);

        let (one, two) = (a.sign_in(GOOD, GOOD).unwrap(), a.sign_in("amy", GOOD).unwrap().unwrap());
        assert_eq!(one, Err(Refused::Wrong));
        let three = a.sign_in("amy", GOOD).unwrap().unwrap();
        a.sign_out(&two).unwrap();
        assert!(a.who(&two).unwrap().is_none() && a.who(&three).unwrap().is_some());
    }

    #[test]
    fn a_new_password_or_turning_off_ends_every_sign_in() {
        let (_d, mut a) = new();
        a.add("amy", GOOD, ADMIN).unwrap();
        a.add("ben", GOOD, ADMIN).unwrap();
        a.add("root", GOOD, ADMIN).unwrap();
        let (amy, ben) = (a.sign_in("amy", GOOD).unwrap().unwrap(), a.sign_in("ben", GOOD).unwrap().unwrap());
        a.set_password("amy", "another long password").unwrap();
        assert!(a.who(&amy).unwrap().is_none() && a.who(&ben).unwrap().is_some());
        assert_eq!(a.sign_in("amy", GOOD).unwrap(), Err(Refused::Wrong));
        assert!(a.sign_in("amy", "another long password").unwrap().is_ok());
        a.set_active("ben", false).unwrap();
        assert!(a.who(&ben).unwrap().is_none());
        assert_eq!(a.sign_in("ben", GOOD).unwrap(), Err(Refused::Wrong));
        a.set_active("ben", true).unwrap();
        assert!(a.who(&ben).unwrap().is_none(), "the old key stays without use");
        assert!(a.set_active("carl", false).is_err());
    }

    #[test]
    fn guessing_has_to_wait_and_tells_nothing() {
        let (_d, mut a) = new();
        a.add("amy", GOOD, ADMIN).unwrap();
        let t = 1_000_000;
        // The same answers for a name that is not there.
        for name in ["amy", "nobody"] {
            for _ in 0..TRIES {
                assert_eq!(a.sign_in_at(name, "wrong", t).unwrap(), Err(Refused::Wrong));
            }
            assert_eq!(a.sign_in_at(name, GOOD, t + 10).unwrap(), Err(Refused::Wait(50)));
        }
        assert_eq!(a.sign_in_at("amy", "wrong", t + WAIT).unwrap(), Err(Refused::Wrong), "one more try");
        assert_eq!(a.sign_in_at("amy", GOOD, t + WAIT + 1).unwrap(), Err(Refused::Wait(59)));
        assert!(a.sign_in_at("amy", GOOD, t + 2 * WAIT).unwrap().is_ok());
        assert_eq!(a.sign_in_at("amy", "wrong", t + 2 * WAIT).unwrap(), Err(Refused::Wrong), "counts from the start again");
    }

    #[test]
    fn names_and_passwords_are_checked() {
        let (_d, a) = new();
        for bad in ["", "a b", "../x", "-x", "陳", &"x".repeat(65)] {
            assert!(a.add(bad, GOOD, ADMIN).is_err(), "{bad}");
        }
        assert!(a.add("amy", "short", ADMIN).unwrap_err().to_string().contains("at least 12"));
        assert!(a.add("amy.longer.name", "Amy.Longer.Name", ADMIN).is_err());
        assert!(a.add("amy", "一二三四五六七八九十甲乙", ADMIN).is_ok(), "characters are counted, not bytes");
        assert!(a.add("AMY", GOOD, ADMIN).unwrap_err().to_string().contains("already"));
        assert_eq!(a.list().unwrap(), [Account { name: "amy".into(), roles: vec![Role::Admin], personal: false, active: true }]);
    }

    #[test]
    fn roles_say_what_an_account_may_do() {
        let (_d, mut a) = new();
        assert!(a.add("amy", GOOD, &[Role::Viewer]).unwrap_err().to_string().contains("first account must be an admin"));
        a.add_first("amy", GOOD).unwrap();
        assert!(a.add_first("ben", GOOD).is_err());
        assert!(a.add("ben", GOOD, &[]).is_err());
        a.add("ben", GOOD, &[Role::Operator, Role::Viewer]).unwrap();
        a.add("carl", GOOD, &[Role::Viewer, Role::Builder]).unwrap();
        a.add("dora", GOOD, &[Role::Operator]).unwrap();
        let may = |a: &Accounts, n: &str| Role::ALL.map(|r| a.list().unwrap().iter().find(|x| x.name == n).unwrap().may(r));
        assert_eq!(may(&a, "amy"), [true; 4]);
        assert_eq!(may(&a, "ben"), [true, true, false, false]);
        assert_eq!(may(&a, "carl"), [true, true, true, false]);
        assert_eq!(may(&a, "dora"), [false, true, false, false], "an operator does not see the data");

        let key = a.sign_in("dora", GOOD).unwrap().unwrap();
        a.set_roles("dora", &[Role::Viewer]).unwrap();
        assert_eq!(a.who(&key).unwrap().unwrap().roles, [Role::Viewer], "at once, without signing in again");
        let shown = |a: &Accounts, n: &str| a.list().unwrap().iter().find(|x| x.name == n).unwrap().sees_personal();
        assert!(shown(&a, "amy") && shown(&a, "carl") && !shown(&a, "ben") && !shown(&a, "dora"));
        a.set_personal("dora", true).unwrap();
        assert!(shown(&a, "dora"));
        a.set_roles("dora", &[Role::Operator]).unwrap();
        assert!(!shown(&a, "dora"), "an operator sees no data at all");
        // Somebody must be left who can manage the accounts.
        assert!(a.set_roles("amy", &[Role::Builder]).is_err() && a.set_active("amy", false).is_err());
        assert_eq!(may(&a, "amy"), [true; 4], "nothing was changed");
        a.set_roles("carl", ADMIN).unwrap();
        a.set_active("amy", false).unwrap();
    }

    #[test]
    fn records_come_newest_first() {
        let (_d, a) = new();
        for n in 0..5 {
            a.note(&Record { who: if n == 3 { "ben" } else { "amy" }.into(), what: format!("w{n}"), ok: true, ..Record::default() }).unwrap();
        }
        let two = a.records(None, "", 2).unwrap();
        assert_eq!(two.iter().map(|r| r.1.what.as_str()).collect::<Vec<_>>(), ["w4", "w3"]);
        assert_eq!(a.records(Some(two[1].0), "", 9).unwrap().len(), 3);
        assert_eq!(a.records(None, "ben", 9).unwrap().len(), 1);
    }

    #[test]
    fn neither_password_nor_key_is_in_the_file() {
        let (d, mut a) = new();
        a.add("amy", GOOD, ADMIN).unwrap();
        let key = a.sign_in("amy", GOOD).unwrap().unwrap();
        drop(a);
        let file = file_in(d.path());
        let bytes = fs::read(&file).unwrap();
        let has = |t: &[u8]| bytes.windows(t.len()).any(|w| w == t);
        assert!(has(b"$argon2id$") && !has(GOOD.as_bytes()) && !has(key.as_bytes()) && !has(&hex::decode(&key).unwrap()));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(fs::metadata(&file).unwrap().permissions().mode() & 0o777, 0o600);
        }
    }
}
