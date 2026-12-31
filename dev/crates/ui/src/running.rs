//! Where the pages of a project can be opened now, written in the project folder, so that starting
//! ClearPipe again by a double click opens the pages that are there instead of a second master.

use std::fs;
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

const FILE: &str = "page.json";
/// Everybody may ask this; the answer says nothing but the number that is in the note.
pub(crate) const ALIVE: &str = "/api/alive";
/// How many ports to try when others are using them.
const PORTS: u16 = 20;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Note {
    pub(crate) url: String,
    at: SocketAddr,
    /// Only the program that wrote this note answers with it. What a crash left is told from it.
    pub(crate) id: String,
    /// Empty from before 0.2.0, which did not write it.
    #[serde(default)]
    pub(crate) version: String,
}

/// Taken away again when the pages stop.
pub(crate) struct Written(PathBuf, String);

impl Drop for Written {
    fn drop(&mut self) {
        if read(&self.0).is_some_and(|n| n.id == self.1) {
            let _ = fs::remove_file(&self.0);
        }
    }
}

fn read(file: &Path) -> Option<Note> {
    serde_json::from_slice(&fs::read(file).ok()?).ok()
}

impl Note {
    pub(crate) fn new(scheme: &str, bound: SocketAddr) -> Result<Self> {
        let mut at = bound;
        if at.ip().is_unspecified() {
            at.set_ip(std::net::Ipv4Addr::LOCALHOST.into());
        }
        let mut id = [0u8; 16];
        getrandom::fill(&mut id).map_err(|e| anyhow::anyhow!("no random numbers: {e}"))?;
        Ok(Self { url: format!("{scheme}://{at}"), at, id: id.iter().map(|b| format!("{b:02x}")).collect(), version: crate::VERSION.clone() })
    }

    pub(crate) fn write(&self, root: &Path) -> Result<Written> {
        let dir = root.join(".clearpipe");
        let (file, part) = (dir.join(FILE), dir.join(format!("{FILE}.{}.part", std::process::id())));
        let write = || {
            fs::create_dir_all(&dir)?;
            fs::write(&part, serde_json::to_vec(self)?)?;
            fs::rename(&part, &file)
        };
        write().with_context(|| format!("Cannot write {}", file.display()))?;
        Ok(Written(file, self.id.clone()))
    }

    fn answers(&self) -> bool {
        let ask = || -> std::io::Result<bool> {
            let mut s = TcpStream::connect_timeout(&self.at, Duration::from_secs(1))?;
            if self.url.starts_with("https:") {
                // The certificate may be one that only the browser of this person trusts.
                return Ok(true);
            }
            s.set_read_timeout(Some(Duration::from_secs(2)))?;
            write!(s, "GET {ALIVE} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n", self.at)?;
            let mut answer = String::new();
            s.take(4096).read_to_string(&mut answer)?;
            Ok(answer.starts_with("HTTP/1.1 200") && answer.contains(&self.id))
        };
        ask().unwrap_or(false)
    }
}

/// Where the pages of this project are, when they can be opened on this machine now.
pub(crate) fn there(root: &Path) -> Option<Note> {
    read(&root.join(".clearpipe").join(FILE)).filter(Note::answers)
}

/// A place to serve the pages, or where another one, started at the same moment, does.
pub(crate) enum Place {
    Free(tokio::net::TcpListener),
    Served(Note),
}

/// The first port from `port` on that nobody uses.
pub(crate) async fn place(root: &Path, host: &str, port: u16) -> Result<Place> {
    for p in port..=port.saturating_add(PORTS) {
        let addr = format!("{host}:{p}");
        match tokio::net::TcpListener::bind(&addr).await {
            Ok(l) => return Ok(Place::Free(l)),
            Err(e) if e.kind() == ErrorKind::AddrInUse => {}
            Err(e) => return Err(e).with_context(|| format!("failed to bind UI server on '{addr}'")),
        }
        if p == port {
            // It may be this project, started just before and not ready to answer yet.
            let since = Instant::now();
            while since.elapsed() < Duration::from_secs(2) {
                let root = root.to_path_buf();
                if let Some(note) = tokio::task::spawn_blocking(move || there(&root)).await? {
                    return Ok(Place::Served(note));
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
    let last = port.saturating_add(PORTS);
    anyhow::bail!("the ports {port} to {last} are all in use; choose another one with --port, or `port` in config.toml of the home folder")
}
