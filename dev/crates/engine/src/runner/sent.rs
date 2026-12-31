//! What was sent to other systems: `state/<env>/sent/<name>/log.jsonl`, to which a line is added
//! before and after each request. The last line about a row counts.

use std::fs::File;
use std::io::{Read, Seek, Write};

use ir::RemoteFile;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::*;

/// Where rows go. It does not depend on the names of the pipeline and the node, so these can change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Service {
    pub connection: String,
    /// As written in the node.
    pub uri: String,
    pub soap: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum State {
    /// Written before the request, and it stays when no clear answer comes.
    Unknown,
    Sent,
    /// The other side did not take it, so it is sent again.
    Refused,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Line {
    number: String,
    key: String,
    values: String,
    state: State,
    at: String,
    run: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    why: String,
    /// The account that settled it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    by: String,
}

/// For `clearpipe sent list` and the pages.
#[derive(Debug, Clone)]
pub struct SentRow {
    /// Says which row it is without a value from it.
    pub number: String,
    pub key: String,
    pub at: String,
    pub run: String,
    pub why: String,
}

#[derive(Debug, Clone)]
pub struct SentTo {
    pub name: String,
    pub service: Service,
    pub sent: usize,
    pub unknown: Vec<SentRow>,
    pub refused: Vec<SentRow>,
    /// A run may be sending now. Then a row that is unknown may only be waiting for its answer.
    pub busy: bool,
}

/// How a person names a row.
#[derive(Debug, Clone, Copy)]
pub enum SentAs<'a> {
    Key(&'a str),
    Number(&'a str),
}

/// Where the nodes of a pipeline send their rows: the name of the list, the node and its input.
pub fn sent_from(ir: &PipelineIR) -> Vec<(String, String, String)> {
    let calls = ir.stages.iter().filter_map(|(id, s)| match (&s.kind, &s.remote) {
        (StageKind::SinkCall { input, .. }, Some(to)) => Some((calls::service(s, to).name(), id.to_string(), input.clone())),
        _ => None,
    });
    calls.collect()
}

/// A hash in which neither the borders of the texts nor NULL can be mistaken.
pub(super) fn hash<'t>(texts: impl IntoIterator<Item = Option<&'t str>>) -> String {
    let mut h = Sha256::new();
    for t in texts {
        match t {
            Some(t) => {
                h.update((t.len() as u64 + 1).to_le_bytes());
                h.update(t);
            }
            None => h.update(0u64.to_le_bytes()),
        }
    }
    hex::encode(&h.finalize()[..16])
}

impl Service {
    fn hash(&self) -> String {
        hash([Some(self.connection.as_str()), Some(&self.uri), Some(&self.soap)])
    }

    /// The name of its folder.
    pub fn name(&self) -> String {
        let plain: String = self.connection.chars().map(|c| if c.is_ascii_alphanumeric() || c == '_' || c == '-' { c } else { '_' }).collect();
        format!("{plain}-{}", &self.hash()[..8])
    }

    /// The number of a row, the same in every run.
    pub(super) fn number(&self, names: &[String], key: &[Option<String>]) -> String {
        let own = self.hash();
        let key = names.iter().zip(key).flat_map(|(n, v)| [Some(n.as_str()), v.as_deref()]);
        hash(std::iter::once(Some(own.as_str())).chain(key))
    }
}

fn root(state_dir: &Path) -> PathBuf {
    state_dir.join("sent")
}

/// The folders that a pipeline adds to, to be reserved before it starts.
pub(super) fn folders<'a>(ir: &'a PipelineIR, resolved: &'a ResolvedParams) -> impl Iterator<Item = PathBuf> + 'a {
    let calls = ir.stages.values().filter(|s| matches!(s.kind, StageKind::SinkCall { .. }) && !resolved.state_dir.as_os_str().is_empty());
    let to = calls.filter_map(|s| s.remote.as_ref().map(|r: &RemoteFile| calls::service(s, r)));
    to.map(|s| root(&resolved.state_dir).join(s.name()))
}

#[derive(Debug)]
pub(super) struct Ledger {
    name: String,
    log: File,
    rows: HashMap<String, (State, String)>,
}

fn lines(text: &str) -> impl Iterator<Item = Result<Line>> + '_ {
    text.lines().enumerate().map(|(i, l)| serde_json::from_str(l).with_context(|| format!("line {} cannot be read", i + 1)))
}

impl Ledger {
    pub fn open(state_dir: &Path, service: &Service) -> Result<Self> {
        let name = service.name();
        let dir = root(state_dir).join(&name);
        fs::create_dir_all(&dir)?;
        let about = dir.join("about.json");
        if !about.exists() {
            fs::write(&about, serde_json::to_string_pretty(service)?)?;
        }
        Self::read(name, &dir.join("log.jsonl"))
    }

    fn read(name: String, path: &Path) -> Result<Self> {
        let at = || format!("cannot read what was sent, '{}'", path.display());
        let mut log = File::options().create(true).read(true).append(true).open(path).with_context(at)?;
        let mut text = String::new();
        log.read_to_string(&mut text).with_context(at)?;
        // A line without its end was cut off before its request was made, or repeats one that says
        // less, so nothing is lost without it.
        let whole = text.rfind('\n').map_or(0, |i| i + 1);
        if whole < text.len() {
            // Windows does not let a file that is open for appending be made shorter.
            File::options().write(true).open(path)?.set_len(whole as u64)?;
            log.seek(std::io::SeekFrom::End(0))?;
            text.truncate(whole);
        }
        let mut rows = HashMap::new();
        for l in lines(&text) {
            let l = l.with_context(at)?;
            rows.insert(l.number, (l.state, l.values));
        }
        Ok(Self { name, log, rows })
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn get(&self, number: &str) -> Option<(State, &str)> {
        self.rows.get(number).map(|(s, v)| (*s, v.as_str()))
    }

    pub fn unknown(&self) -> Vec<&str> {
        self.rows.iter().filter(|(_, (s, _))| *s == State::Unknown).map(|(n, _)| n.as_str()).collect()
    }

    pub fn note(&mut self, number: &str, key: &str, values: &str, state: State, run: &str, why: &str) -> Result<()> {
        self.write(Line {
            number: number.to_string(),
            key: key.to_string(),
            values: values.to_string(),
            state,
            at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            run: run.to_string(),
            why: why.to_string(),
            by: String::new(),
        })
    }

    fn write(&mut self, line: Line) -> Result<()> {
        let state = line.state;
        let mut text = serde_json::to_string(&line)?;
        text.push('\n');
        self.log.write_all(text.as_bytes()).context("cannot write down what is sent")?;
        // If the end of a request is lost, the row counts as unknown, which is safe.
        if state == State::Unknown {
            self.log.sync_data().context("cannot write down what is sent")?;
        }
        self.rows.insert(line.number, (state, line.values));
        Ok(())
    }
}

fn last_lines(dir: &Path) -> Result<Vec<Line>> {
    let path = dir.join("log.jsonl");
    let text = match fs::read_to_string(&path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e).with_context(|| format!("cannot read '{}'", path.display())),
    };
    let mut place: HashMap<String, usize> = HashMap::new();
    let mut all: Vec<Line> = Vec::new();
    for l in lines(&text[..text.rfind('\n').map_or(0, |i| i + 1)]) {
        let l = l.with_context(|| format!("'{}'", path.display()))?;
        match place.get(&l.number) {
            Some(i) => all[*i] = l,
            None => {
                place.insert(l.number.clone(), all.len());
                all.push(l);
            }
        }
    }
    Ok(all)
}

/// Whether a run holds the lock. One that has just ended can seem to hold it for a few milliseconds
/// more: a program that this one was starting at that moment has a copy of all open files until it
/// really begins.
fn is_held(lock: impl Fn() -> Result<(), fs::TryLockError>) -> bool {
    for _ in 0..20 {
        match lock() {
            Err(fs::TryLockError::WouldBlock) => std::thread::sleep(std::time::Duration::from_millis(10)),
            other => return other.is_err(),
        }
    }
    true
}

/// What was sent from this environment, for each service.
pub fn list_sent(state_dir: &Path) -> Result<Vec<SentTo>> {
    let mut out = Vec::new();
    for entry in fs::read_dir(root(state_dir)).into_iter().flatten() {
        let dir = entry?.path();
        let Ok(about) = fs::read_to_string(dir.join("about.json")) else { continue };
        let all = last_lines(&dir)?;
        let of = |s: State| {
            let row = |l: &Line| SentRow { number: l.number.clone(), key: l.key.clone(), at: l.at.clone(), run: l.run.clone(), why: l.why.clone() };
            all.iter().filter(|l| l.state == s).map(row).collect::<Vec<_>>()
        };
        let unknown = of(State::Unknown);
        // Asked only when it matters. A run that starts at this moment tries again.
        let busy = !unknown.is_empty() && File::open(dir.join(".lock")).is_ok_and(|f| is_held(|| f.try_lock_shared()));
        out.push(SentTo {
            busy,
            name: dir.file_name().unwrap_or_default().to_string_lossy().to_string(),
            service: serde_json::from_str(&about)?,
            sent: all.iter().filter(|l| l.state == State::Sent).count(),
            unknown,
            refused: of(State::Refused),
        });
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(out)
}

/// A person says what became of a row: it has arrived, or it is to be sent (again). `by` is the
/// account, or empty.
pub fn settle_sent(state_dir: &Path, name: &str, row: SentAs, arrived: bool, by: &str) -> Result<()> {
    let dir = root(state_dir).join(name);
    if name.contains(['/', '\\']) || !dir.join("about.json").is_file() {
        let known: Vec<String> = list_sent(state_dir)?.into_iter().map(|s| s.name).collect();
        bail!("nothing was sent to '{name}' from this environment; there is: [{}]", known.join(", "));
    }
    // Not append: Windows only locks a file that is open for writing anywhere in it.
    let lock = File::options().create(true).truncate(false).write(true).open(dir.join(".lock"))?;
    if is_held(|| lock.try_lock()) {
        bail!("SEND_BUSY: a run is sending to '{name}' now; wait until it has ended");
    }
    let mut rows: Vec<Line> = last_lines(&dir)?.into_iter().filter(|l| match row {
        SentAs::Key(k) => l.key == k,
        SentAs::Number(n) => l.number == n,
    }).collect();
    rows.sort_by_key(|l| l.state != State::Unknown);
    let (SentAs::Key(key) | SentAs::Number(key)) = row;
    let Some(l) = rows.into_iter().next() else {
        bail!("no row with the key '{key}' was sent to '{name}'; a key of several columns is written with commas, such as T1,2");
    };
    let state = if arrived { State::Sent } else { State::Refused };
    if arrived && l.state == State::Refused {
        bail!("'{key}' was refused by the service and will be sent again; only a row that is unknown can be said to have arrived");
    }
    let why = if arrived { "a person says that it has arrived" } else { "a person says that it is to be sent again" };
    let mut ledger = Ledger::read(name.to_string(), &dir.join("log.jsonl"))?;
    let at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    ledger.write(Line { state, at, run: String::new(), why: why.to_string(), by: by.to_string(), ..l })?;
    ledger.log.sync_data()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_line_that_was_cut_off_is_left_out() {
        let dir = tempfile::tempdir().unwrap();
        let to = Service { connection: "core/x".into(), uri: "/pay".into(), soap: String::new() };
        let mut l = Ledger::open(dir.path(), &to).unwrap();
        l.note("n1", "T1", "v", State::Unknown, "r1", "").unwrap();
        l.note("n1", "T1", "v", State::Sent, "r1", "").unwrap();
        l.log.write_all(b"{\"number\":\"n2\",\"ke").unwrap();
        drop(l);
        let mut l = Ledger::open(dir.path(), &to).unwrap();
        assert_eq!((l.get("n1"), l.get("n2")), (Some((State::Sent, "v")), None));
        l.note("n2", "T2", "v", State::Unknown, "r2", "timed out").unwrap();
        drop(l);
        let all = list_sent(dir.path()).unwrap();
        assert_eq!((all[0].sent, all[0].unknown[0].key.as_str()), (1, "T2"));
        let lock = File::create(dir.path().join("sent").join(to.name()).join(".lock")).unwrap();
        assert!(!all[0].busy);
        lock.lock().unwrap();
        assert!(list_sent(dir.path()).unwrap()[0].busy);
        assert!(settle_sent(dir.path(), &to.name(), SentAs::Number("n2"), true, "amy").is_err());
        drop(lock);
        settle_sent(dir.path(), &to.name(), SentAs::Number("n2"), true, "amy").unwrap();
        assert!(settle_sent(dir.path(), &to.name(), SentAs::Key("T9"), true, "").is_err());
        assert_eq!(list_sent(dir.path()).unwrap()[0].sent, 2);
    }

    #[test]
    fn a_lock_that_is_let_go_in_a_moment_is_waited_for() {
        let dir = tempfile::tempdir().unwrap();
        let to = Service { connection: "core/x".into(), uri: "/pay".into(), soap: String::new() };
        let mut l = Ledger::open(dir.path(), &to).unwrap();
        l.note("n1", "T1", "v", State::Unknown, "r1", "").unwrap();
        drop(l);
        let lock = File::create(dir.path().join("sent").join(to.name()).join(".lock")).unwrap();
        lock.lock().unwrap();
        let held = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(40));
            drop(lock);
        });
        settle_sent(dir.path(), &to.name(), SentAs::Key("T1"), true, "").unwrap();
        held.join().unwrap();
    }

    #[test]
    fn numbers_do_not_run_into_each_other() {
        assert_ne!(hash([Some("ab"), Some("c")]), hash([Some("a"), Some("bc")]));
        assert_ne!(hash([Some("")]), hash([None]));
    }
}
