//! Files on S3, SFTP and REST servers.
//!
//! Reading copies the files to this machine first, so that every format works from every place.
//! Writing happens in two steps, like publishing local files: [`Remote::upload`] sends everything
//! but shows nothing, and [`Remote::publish`] replaces the target at once.

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use ir::{FileServer, FileServerKind, Pages};
use regex::Regex;

mod http;
mod s3;
mod sftp;
mod token;

/// What a source wants from a server.
#[derive(Debug, Clone, Copy)]
pub struct Fetch<'a> {
    /// A file, a folder, or `*` in the file name; for a REST API the rest of the address.
    pub path: &'a str,
    /// Which files of a folder.
    pub extension: &'a str,
    pub query: &'a [(String, String)],
    pub pages: Option<&'a Pages>,
    /// Makes the request a POST, with its values filled in.
    pub sent: Option<&'a ir::Sent>,
    /// Where the rows of a JSON answer are.
    pub rows: Option<&'a [String]>,
    /// Require `<path>.done`, or `_SUCCESS` next to it.
    pub done_file: bool,
    /// One of many questions to a REST or SOAP service, asked side by side. A question may be asked
    /// again after any passing problem, and "not found" is an answer.
    pub each: bool,
}

/// Questions that are asked at the same time.
pub const AT_ONCE: usize = 8;

/// What became of a row that was given to a service.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Sending {
    Arrived,
    /// The service does not want this row. Others may be fine.
    Refused(String),
    /// The service takes nothing at all like this, such as with a wrong address or password.
    NotAccepted(String),
    /// The service was not reached, or was too busy.
    NotSent(String),
    /// The service may have taken it.
    Unknown(String),
}

#[derive(Debug, Default)]
pub struct Fetched {
    /// In the order they are to be read; each has the name it had on the server.
    pub files: Vec<PathBuf>,
    /// Remarks for the person who runs the job.
    pub notes: Vec<String>,
    /// The service knows nothing about what `each` asked.
    pub missing: bool,
}

pub enum Remote {
    S3(s3::Bucket),
    Sftp(sftp::Session),
    Http(http::Api),
}

/// Whether a file that somebody else sends has come.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Arrival {
    Missing,
    Complete,
    /// It is there, but nothing says that it is complete. The text changes while it grows.
    Unmarked(String),
}

/// Sent, but not visible under its name yet.
pub struct Upload {
    path: String,
    sent: Sent,
}

enum Sent {
    S3(Box<dyn object_store::MultipartUpload>),
    /// Name of the file until it is published.
    Sftp(String),
}

impl Remote {
    pub async fn connect(server: &FileServer) -> Result<Self> {
        crate::choose_tls();
        let opened = match &server.kind {
            FileServerKind::S3 { .. } => s3::Bucket::open(server).map(Self::S3),
            FileServerKind::Sftp { .. } => sftp::Session::connect(server).await.map(Self::Sftp),
            FileServerKind::Http { .. } => http::Api::open(server).map(Self::Http),
        };
        opened.with_context(|| format!("connection '{}'", server.name))
    }

    /// Ask for something that is not there: an answer shows that the address and the secret work.
    pub async fn reach(&self) -> Result<()> {
        const NOTHING: &str = "clearpipe-connection-test";
        match self {
            Self::S3(b) => b.is_file(NOTHING).await.map(|_| ()),
            Self::Sftp(s) => s.list("").await.map(|_| ()),
            Self::Http(api) => api.reach().await,
        }
    }

    /// The whole address of a file, for messages and the run record.
    pub fn address(server: &FileServer, path: &str) -> String {
        let below = path.trim_start_matches('/');
        match &server.kind {
            FileServerKind::S3 { bucket, .. } => format!("s3://{bucket}/{below}"),
            // As in the addresses other programs use, a path without a slash starts at home.
            FileServerKind::Sftp { host, .. } if path.starts_with('/') => format!("sftp://{host}/{below}"),
            FileServerKind::Sftp { host, .. } => format!("sftp://{host}/~/{below}"),
            FileServerKind::Http { url, .. } => format!("{url}/{below}"),
        }
    }

    pub async fn send(&self, path: &str, sent: &ir::Sent, number: &str) -> Result<Sending> {
        match self {
            Self::Http(api) => api.send(path, sent, number).await,
            _ => bail!("'body' is only for connections of type \"http\""),
        }
    }

    /// Copy what `what` asks for into `dir`, which must be empty.
    pub async fn fetch(&self, what: &Fetch<'_>, dir: &Path) -> Result<Fetched> {
        if let Self::Http(api) = self {
            return api.fetch(what, dir).await;
        }
        if !what.query.is_empty() || what.pages.is_some() {
            bail!("'query' and 'pages' are only for connections of type \"http\"");
        }
        let paths = self.find(what).await?;
        if what.done_file {
            let folder = what.path.trim_end_matches('/').rsplit_once('/').map_or("", |(f, _)| f);
            let done = format!("{}.done", what.path);
            let success = below(folder, "_SUCCESS");
            if !what.path.contains('*') && self.is_file(&done).await? || self.is_file(&success).await? {
            } else {
                bail!("PREFLIGHT_FAILED: missing trigger marker '{done}' (or '{success}')");
            }
        }
        let mut out = Fetched::default();
        for (i, path) in paths.iter().enumerate() {
            // One folder each, because this machine may not tell A.csv from a.csv.
            let folder = dir.join(i.to_string());
            fs::create_dir_all(&folder)?;
            let to = folder.join(path.rsplit('/').next().unwrap_or(path));
            match self {
                Self::S3(b) => b.download(path, &to).await,
                Self::Sftp(s) => s.download(path, &to).await,
                Self::Http(_) => unreachable!("handled above"),
            }
            .with_context(|| format!("cannot read '{path}'"))?;
            out.files.push(to);
        }
        Ok(out)
    }

    /// The files that `path` stands for, by name.
    async fn find(&self, what: &Fetch<'_>) -> Result<Vec<String>> {
        let path = what.path.trim_end_matches('/');
        let (folder, name) = path.rsplit_once('/').map_or(("", path), |(f, n)| (if f.is_empty() { "/" } else { f }, n));
        if folder.contains('*') {
            bail!("'{path}': * is only possible in the name of the file, not of a folder");
        }
        let (folder, pattern) = if name.contains('*') {
            (folder, name.to_string())
        } else if !what.path.ends_with('/') && self.is_file(path).await? {
            return Ok(vec![path.to_string()]);
        } else {
            (path, format!("*.{}", what.extension))
        };
        let names = match self {
            Self::S3(b) => b.list(folder).await,
            Self::Sftp(s) => s.list(folder).await,
            Self::Http(_) => unreachable!("handled by the caller"),
        }
        .with_context(|| format!("cannot list '{folder}'"))?;
        let Some(names) = names else { bail!("'{path}' does not exist") };
        let wanted = name_filter(&pattern)?;
        let mut names: Vec<String> = names.into_iter().filter(|n| wanted(n)).collect();
        names.sort();
        if names.is_empty() {
            bail!("no files match '{}'; a schedule only waits for files with 'require', which takes the whole name of a file", below(folder, &pattern));
        }
        // They become names of local files.
        if let Some(n) = names.iter().find(|n| n.contains(['/', '\\', '\0']) || *n == "..") {
            bail!("the server lists a file with the impossible name '{n}'");
        }
        Ok(names.iter().map(|n| below(folder, n)).collect())
    }

    async fn is_file(&self, path: &str) -> Result<bool> {
        match self {
            Self::S3(b) => b.is_file(path).await,
            Self::Sftp(s) => s.is_file(path).await,
            Self::Http(_) => Ok(false),
        }
        .with_context(|| format!("cannot look up '{path}'"))
    }

    /// Look for one file, and for `<path>.done` next to it.
    pub async fn arrival(&self, path: &str) -> Result<Arrival> {
        let found = match self {
            // S3 shows a file only once all of it is there.
            Self::S3(b) => b.is_file(path).await.map(|there| if there { Arrival::Complete } else { Arrival::Missing }),
            Self::Sftp(s) => s.arrival(path).await,
            Self::Http(_) => bail!("a REST API has no files to wait for"),
        };
        found.with_context(|| format!("cannot look up '{path}'"))
    }

    pub async fn upload(&self, from: &Path, path: &str, run_id: &str) -> Result<Upload> {
        let sent = match self {
            Self::S3(b) => b.upload(from, path).await.map(Sent::S3),
            Self::Sftp(s) => s.upload(from, path, run_id).await.map(Sent::Sftp),
            Self::Http(_) => bail!("a REST API can only be read; write a file and send it in a step of the schedule"),
        };
        Ok(Upload { path: path.to_string(), sent: sent.with_context(|| format!("cannot write '{path}'"))? })
    }

    pub async fn publish(&self, upload: &mut Upload) -> Result<()> {
        match (self, &mut upload.sent) {
            (_, Sent::S3(u)) => u.complete().await.map(|_| ()).map_err(Into::into),
            (Self::Sftp(s), Sent::Sftp(temporary)) => s.replace(temporary, &upload.path).await,
            _ => bail!("this upload belongs to another connection"),
        }
        .with_context(|| format!("cannot publish '{}'", upload.path))
    }

    /// Remove a `.done` file. True if there was one.
    pub async fn unmark(&self, path: &str) -> Result<bool> {
        if !self.is_file(path).await? {
            return Ok(false);
        }
        match self {
            Self::S3(b) => b.delete(path).await,
            Self::Sftp(s) => s.delete(path).await,
            Self::Http(_) => bail!("a REST API can only be read"),
        }
        .with_context(|| format!("cannot remove '{path}'"))?;
        Ok(true)
    }

    /// Write an empty `.done` file.
    pub async fn mark(&self, path: &str) -> Result<()> {
        match self {
            Self::S3(b) => b.put_empty(path).await,
            Self::Sftp(s) => s.put_empty(path).await,
            Self::Http(_) => bail!("a REST API can only be read"),
        }
        .with_context(|| format!("cannot write '{path}'"))
    }

    /// Remove what was sent. Best effort: the run has failed already.
    pub async fn discard(&self, mut upload: Upload) {
        match (self, &mut upload.sent) {
            (_, Sent::S3(u)) => {
                let _ = u.abort().await;
            }
            (Self::Sftp(s), Sent::Sftp(temporary)) => s.remove(temporary).await,
            _ => {}
        }
    }
}

fn below(folder: &str, name: &str) -> String {
    match folder {
        "" => name.to_string(),
        f => format!("{}/{name}", f.trim_end_matches('/')),
    }
}

/// Which names a pattern with `*` means. Hidden files, and the lock files of Excel, are never meant.
pub fn name_filter(pattern: &str) -> Result<impl Fn(&str) -> bool> {
    let parts: Vec<String> = pattern.split('*').map(regex::escape).collect();
    let pattern = Regex::new(&format!("^{}$", parts.join(".*")))?;
    Ok(move |name: &str| !name.starts_with(['.', '_']) && !name.starts_with("~$") && pattern.is_match(name))
}

/// The secret of a connection.
fn secret(server: &FileServer) -> Result<String> {
    crate::secrets::find(&server.secret_env)?
        .filter(|s| !s.is_empty())
        .with_context(|| format!("the environment variable {} is not set", server.secret_env))
}

/// Refuse to send a secret where others can read it, unless `tls = false` says so.
fn check_encrypted(server: &FileServer, url: &str) -> Result<()> {
    let Some(rest) = url.strip_prefix("http://") else {
        if !url.starts_with("https://") {
            bail!("'{url}' must start with https:// or http://");
        }
        return Ok(());
    };
    let host = rest.split(['/', '?']).next().unwrap_or_default();
    let local = ["localhost", "127.0.0.1", "[::1]"].iter().any(|h| host == *h || host.starts_with(&format!("{h}:")));
    if !local && server.tls != Some(false) {
        bail!("'{url}' is not encrypted; use https://, or set tls = false if that is all right");
    }
    Ok(())
}

const BAD_CERTIFICATE: &str = "BAD_CERTIFICATE: the server's certificate is not trusted. If it comes from a private \
    authority, name the certificate of that authority in 'ca_file'; a server certificate that signed itself does not do";

fn is_bad_certificate(e: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(e), |e| e.source()).any(|e| e.to_string().contains("invalid peer certificate"))
}

fn read_ca(server: &FileServer) -> Result<Option<Vec<u8>>> {
    let Some(f) = &server.ca_file else { return Ok(None) };
    fs::read(f).map(Some).with_context(|| format!("cannot read ca_file '{f}'"))
}
