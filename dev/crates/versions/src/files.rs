//! Which files belong to the design, and which of them cannot be kept.

use std::collections::BTreeMap;
use std::fs;
use std::io::ErrorKind;
use std::path::Path;
use std::sync::LazyLock;

use anyhow::{Context, Result};
use regex::Regex;
use serde::Serialize;

/// Larger than any file that people write by hand.
pub(crate) const LARGEST: u64 = 1024 * 1024;
/// Folder, whether its folders count too, and the endings that belong to the design.
const FOLDERS: [(&str, bool, &[&str]); 8] = [
    ("pipelines", true, &[".pipe.md", ".pipe.layout.json"]),
    ("formats", true, &[".md"]),
    ("schedules", false, &[".sched.md", ".sched.layout.json"]),
    ("compares", false, &[".compare.md"]),
    ("services", false, &[".svc.md"]),
    ("params", false, &[".toml"]),
    ("calendars", false, &[".toml"]),
    ("scripts", true, &[""]),
];
const TOP: [&str; 2] = ["clearpipe.toml", "connections.toml"];
/// Not scripts, although they may lie next to one.
const DATA: [&str; 16] = [
    ".csv", ".tsv", ".parquet", ".xlsx", ".xls", ".dat", ".avro", ".gz", ".zip", ".db", ".sqlite", ".log", ".pyc", ".jks", ".p12", ".pfx",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct File {
    pub bytes: Vec<u8>,
    /// May be started as a program.
    pub program: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LeftOut {
    pub file: String,
    pub why: String,
}

#[derive(Debug, Default)]
pub struct Found {
    /// By path below the project, with `/` everywhere.
    pub files: BTreeMap<String, File>,
    pub left_out: Vec<LeftOut>,
}

/// Is this path one that a version may hold?
pub fn is_design(path: &str) -> bool {
    if path.split('/').any(|p| p.is_empty() || p.starts_with('.') || p == "__pycache__") || path.contains('\\') {
        return false;
    }
    if TOP.contains(&path) {
        return true;
    }
    let Some((folder, rest)) = path.split_once('/') else { return false };
    let known = FOLDERS.iter().any(|(f, deep, ends)| *f == folder && (*deep || !rest.contains('/')) && ends.iter().any(|e| rest.ends_with(e)));
    let small = path.to_ascii_lowercase();
    known && !small.ends_with(".local") && !(folder == "scripts" && DATA.iter().any(|d| small.ends_with(d)))
}

/// The design files as they are now.
pub fn collect(root: &Path) -> Result<Found> {
    // A disk that is away for a moment must not look like a project whose files were deleted.
    fs::read_dir(root).with_context(|| format!("cannot read the project '{}'", root.display()))?;
    let mut found = Found::default();
    for file in TOP {
        if fs::symlink_metadata(root.join(file)).is_ok() {
            add(root, file.to_string(), &mut found);
        }
    }
    for (folder, deep, _) in FOLDERS {
        walk(root, folder, deep, &mut |path| add(root, path, &mut found))?;
    }
    Ok(found)
}

/// Changes whenever a design file does, and is much quicker than reading them.
pub fn stamp(root: &Path) -> Result<u64> {
    use std::hash::{Hash, Hasher};
    let mut h = std::hash::DefaultHasher::new();
    let mut look = |path: String| {
        if let Ok(m) = fs::symlink_metadata(root.join(&path)) {
            (path, m.len(), m.modified().ok()).hash(&mut h);
        }
    };
    TOP.iter().for_each(|f| look(f.to_string()));
    for (folder, deep, _) in FOLDERS {
        let mut all = Vec::new();
        walk(root, folder, deep, &mut |path| all.push(path))?;
        all.sort();
        all.into_iter().for_each(&mut look);
    }
    Ok(h.finish())
}

fn walk(root: &Path, folder: &str, deep: bool, each: &mut dyn FnMut(String)) -> Result<()> {
    let list = match fs::read_dir(root.join(folder)) {
        Ok(l) => l,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e).with_context(|| format!("cannot read the folder {folder}")),
    };
    for e in list {
        let e = e.with_context(|| format!("cannot read the folder {folder}"))?;
        let Ok(name) = e.file_name().into_string() else { continue };
        let path = format!("{folder}/{name}");
        let kind = e.file_type()?;
        if kind.is_dir() {
            if deep && !name.starts_with('.') && name != "__pycache__" {
                walk(root, &path, deep, each)?;
            }
        } else if is_design(&path) {
            each(path);
        }
    }
    Ok(())
}

fn add(root: &Path, file: String, found: &mut Found) {
    match read(&root.join(&file)).and_then(|f| match f {
        Some(f) => secret(&file, &f.bytes).map_or(Ok(Some(f)), |line| Err(format!("line {line} holds a password or a key; put it in an environment variable"))),
        None => Ok(None),
    }) {
        Ok(Some(f)) => {
            found.files.insert(file, f);
        }
        // Taken away since the folder was listed.
        Ok(None) => {}
        Err(why) => found.left_out.push(LeftOut { file, why }),
    }
}

fn read(path: &Path) -> std::result::Result<Option<File>, String> {
    let meta = match fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.to_string()),
    };
    if meta.file_type().is_symlink() {
        return Err("it is a link to another file".to_string());
    }
    if meta.len() > LARGEST {
        return Err("it is larger than 1 MB".to_string());
    }
    let bytes = match fs::read(path) {
        Ok(b) => b,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.to_string()),
    };
    if bytes.contains(&0) {
        return Err("it is not a text file".to_string());
    }
    #[cfg(unix)]
    let program = std::os::unix::fs::PermissionsExt::mode(&meta.permissions()) & 0o111 != 0;
    #[cfg(not(unix))]
    let program = false;
    Ok(Some(File { bytes, program }))
}

/// The line on which a password or a key is written out, if there is one.
pub fn secret(file: &str, bytes: &[u8]) -> Option<usize> {
    static ANYWHERE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"-----BEGIN [A-Z ]*PRIVATE KEY|[A-Za-z][A-Za-z0-9+.-]*://[^\s/:@'\x22{}$]+:[^\s/@'\x22{}$<]+@").expect("a pattern")
    });
    // `password = "…"`, `export DB_PASSWORD=…`, `token: "…"`; not `password_env = "NAME"`.
    static SETTING: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r#"(?i)(?:^|[\s,{(#;])["']?(?:[a-z0-9_.-]*[_.-])?(?:password|passwd|pwd|secret|secret_key|secret_access_key|access_token|token|api_?key|passphrase|private_key)["']?\s*[:=]\s*(.*)$"#).expect("a pattern")
    });
    let text = String::from_utf8_lossy(bytes);
    let script = file.starts_with("scripts/");
    // In Markdown only the settings count: a query may well compare a column called token.
    let settings = file.ends_with(".toml") || script;
    let doc = if settings { None } else { pipemd::parse_format_md(&text).or_else(|_| pipemd::parse_pipe_md(&text)).ok() };
    if let Some(d) = &doc {
        let at = d.blocks.iter().find(|b| b.doc.iter().any(|(k, v)| in_settings(k, v)));
        if let Some(b) = at {
            return Some(b.span.start_line);
        }
    }
    for (n, line) in text.lines().enumerate() {
        if ANYWHERE.is_match(line) {
            return Some(n + 1);
        }
        if settings && SETTING.captures(line).is_some_and(|c| written_out(&c[1], script)) {
            return Some(n + 1);
        }
    }
    None
}

fn is_secret_name(key: &str) -> bool {
    let k = key.to_ascii_lowercase().replace('-', "_");
    ["password", "passwd", "pwd", "secret", "secret_key", "secret_access_key", "token", "api_key", "apikey", "passphrase", "private_key"]
        .iter()
        .any(|s| k == *s || k.ends_with(&format!("_{s}")))
}

fn in_settings(key: &str, item: &toml_edit::Item) -> bool {
    if let Some(t) = item.as_table_like() {
        let own = is_secret_name(key) && t.get("default").and_then(|v| v.as_str()).is_some_and(is_value);
        return own || t.iter().any(|(k, v)| in_settings(k, v));
    }
    if let Some(list) = item.as_array_of_tables() {
        return list.iter().flat_map(|t| t.iter()).any(|(k, v)| in_settings(k, v));
    }
    is_secret_name(key) && item.as_str().is_some_and(is_value)
}

/// A value itself, and not where to find it.
fn is_value(v: &str) -> bool {
    !v.trim().is_empty() && !v.contains("${") && !v.starts_with('$')
}

/// What stands behind `password =`: a text of its own, or a variable, a call, a column type.
fn written_out(rest: &str, script: bool) -> bool {
    let rest = rest.trim();
    let quote = rest.chars().next().filter(|c| "\"'".contains(*c));
    match quote {
        Some(q) => rest[1..].split(q).next().is_some_and(|v| is_value(v) && !v.starts_with("$(")),
        // Only a shell takes a word without quotes.
        None => script && rest.split([' ', ';', '#']).next().is_some_and(|w| w.len() > 3 && w.chars().all(|c| c.is_ascii_alphanumeric() || "!@%^*+-_./=~".contains(c)) && w.chars().any(|c| c.is_ascii_digit())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn passwords_are_found_and_nothing_else() {
        for (file, text, line) in [
            ("connections.toml", "[dev.a]\npassword = \"x1\"\n", Some(2)),
            ("connections.toml", "[dev.a]\n# password = \"x1\"\n", Some(2)),
            ("connections.toml", "[dev.a]\npassword_env = \"A_PASSWORD\"\n", None),
            ("connections.toml", "[dev.a]\nurl = \"https://u:pw@h/x\"\n", Some(2)),
            ("connections.toml", "[dev]\na = { type = \"http\", token = 'abc' }\n", Some(2)),
            ("params/p.toml", "[dev]\ndb_password = \"\"\nout_dir = \"s3://bucket/a\"\n", None),
            ("params/p.toml", "[dev]\napi_token = \"abc\"\n", Some(2)),
            ("pipelines/a.pipe.md", "# A\n\n~~~~toml node\nid = \"q\"\ntype = \"transform.sql\"\nsql = '''\nSELECT * FROM t WHERE token = 'abc'\n'''\n~~~~\n", None),
            ("pipelines/a.pipe.md", "# A\n\n~~~~toml pipeline\nid = \"q\"\n[params]\npassword = { type = \"string\", default = \"abc\" }\n~~~~\n", Some(3)),
            ("scripts/a.sh", "#!/bin/sh\nexport DB_PASSWORD=hunter22\n", Some(2)),
            ("scripts/a.sh", "#!/bin/sh\nPASSWORD=\"$DB_PASSWORD\"\nTOKEN=$(get)\nTOKEN=$1\n", None),
            ("scripts/a.py", "token = os.environ['T']\ntoken = read_token()\n", None),
            ("scripts/a.py", "client(password='abc')\n", Some(1)),
            ("scripts/key", "-----BEGIN OPENSSH PRIVATE KEY-----\n", Some(1)),
        ] {
            assert_eq!(secret(file, text.as_bytes()), line, "{file}: {text}");
        }
    }

    #[test]
    fn only_the_design_counts() {
        for yes in ["clearpipe.toml", "pipelines/a.pipe.md", "pipelines/risk/a.pipe.layout.json", "formats/in/common.md", "schedules/a.sched.layout.json", "scripts/x/run.py", "calendars/hkg.toml"] {
            assert!(is_design(yes), "{yes}");
        }
        for no in ["data/in/a.csv", "state/keys.db", ".clearpipe/x", "scripts/a.csv", "scripts/.env", "scripts/__pycache__/a.py", "params/../a.toml", "a.toml", "params/x/a.toml", "/etc/passwd", "pipelines/a.pipe.md.tmp", "connections.toml.example", "scripts/a.local", "pipelines\\..\\a.pipe.md"] {
            assert!(!is_design(no), "{no}");
        }
    }
}
