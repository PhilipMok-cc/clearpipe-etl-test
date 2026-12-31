//! File nodes with a `connection`: their files are copied here before they are read, and the files
//! they write are sent off when the run publishes.

use std::fmt;

use connectors::remote::{Fetch, Remote, Upload};
use ir::{FileServer, RemoteFile};

use super::*;

/// A file that has been written here and goes to a server at the end.
#[derive(Debug, Clone)]
pub(super) struct Outgoing {
    pub connection: String,
    pub path: String,
    /// `target_uri` is the address there.
    pub artifact: StagingArtifact,
}

/// Files that were sent but are not visible yet, and the connections they were sent over.
#[derive(Default)]
pub(super) struct Uploads {
    pub servers: HashMap<String, Remote>,
    waiting: Vec<(String, Upload)>,
    published: Vec<String>,
}

impl fmt::Debug for Uploads {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.servers.keys()).finish()
    }
}

impl Uploads {
    /// Send everything, without changing anything a reader can see.
    pub async fn send(&mut self, resolved: &ResolvedParams, files: &[Outgoing], run_id: &str, times: &mut times::Times) -> Result<()> {
        for f in files {
            let since = Instant::now();
            let at = || format!("sink '{}': sending '{}'", f.artifact.stage_id, f.artifact.target_uri);
            if !self.servers.contains_key(&f.connection) {
                let server = Remote::connect(file_server(resolved, &f.connection)?).await.with_context(at)?;
                self.servers.insert(f.connection.clone(), server);
            }
            let sent = self.servers[&f.connection].upload(&f.artifact.staging_path, &f.path, run_id).await.with_context(at)?;
            self.waiting.push((f.connection.clone(), sent));
            times.later(&f.artifact.stage_id, since);
        }
        Ok(())
    }

    /// Give the files their names, one after the other. What has been replaced cannot be put back.
    pub async fn publish(&mut self, files: &[Outgoing]) -> Result<()> {
        for f in files {
            let (server, upload) = &mut self.waiting[0];
            if let Err(e) = self.servers[server.as_str()].publish(upload).await {
                return Err(e.context(self.outcome()));
            }
            self.waiting.remove(0);
            self.published.push(f.artifact.target_uri.clone());
        }
        Ok(())
    }

    pub fn outcome(&self) -> String {
        match self.published.is_empty() {
            true => "nothing was changed".to_string(),
            false => format!("PARTIAL_PUBLISH: these files were already replaced: [{}]", self.published.join(", ")),
        }
    }

    pub fn published(&self) -> usize {
        self.published.len()
    }

    pub async fn discard(&mut self) {
        for (server, upload) in self.waiting.drain(..) {
            self.servers[&server].discard(upload).await;
        }
    }
}

pub(super) fn file_server<'a>(resolved: &'a ResolvedParams, name: &str) -> Result<&'a FileServer> {
    if resolved.connections.contains_key(name) {
        bail!("connection '{name}' is a database; use source.db or sink.db for it");
    }
    resolved.file_servers.get(name).with_context(|| {
        let mut known: Vec<&str> = resolved.file_servers.keys().map(String::as_str).collect();
        known.sort();
        format!("connections.toml has no connection '{name}' of type s3, sftp or http for this environment; it has: [{}]", known.join(", "))
    })
}

/// The values are written so that they cannot change the JSON or XML around them.
fn fill_body(body: &str, resolved: &ResolvedParams) -> Result<String> {
    let filled = fill_text(body, body.starts_with('<'), resolved)?;
    check_body(&filled)?;
    Ok(filled)
}

pub(super) fn fill_text(text: &str, xml: bool, resolved: &ResolvedParams) -> Result<String> {
    let mut wrong = Ok(());
    let wrong_at = std::cell::RefCell::new(&mut wrong);
    let filled = ir::expand_text(text, resolved, |v| match xml {
        true => connectors::soap::escape(&v).unwrap_or_else(|e| {
            **wrong_at.borrow_mut() = Err(e);
            String::new()
        }),
        false => {
            let quoted = serde_json::Value::from(v).to_string();
            quoted[1..quoted.len() - 1].to_string()
        }
    })?;
    wrong.map_err(|e| anyhow::anyhow!("'body': {e}"))?;
    Ok(filled)
}

pub(super) fn check_body(body: &str) -> Result<()> {
    let read = match body.starts_with('<') {
        true => connectors::tree::xml_to_json(body).map(drop),
        false => serde_json::from_str::<serde::de::IgnoredAny>(body).map(drop).map_err(|e| format!("JSON_PARSE_ERROR: {e}")),
    };
    read.map_err(|e| anyhow::anyhow!("'body' cannot be sent: {e}"))
}

impl Executor<'_> {
    /// Copy the files of a source here; `source_files` then finds them.
    pub(super) async fn fetch_files(&mut self, stage: &StageNode, from: &RemoteFile) -> Result<()> {
        let (uri, extension, rows, preflight) = match &stage.kind {
            StageKind::SourceCsv { uri, preflight, .. } => (uri, "csv", None, preflight),
            StageKind::SourceParquet { uri, preflight, .. } => (uri, "parquet", None, preflight),
            StageKind::SourceFixed { uri, preflight, .. } => (uri, "dat", None, preflight),
            StageKind::SourceFormat { uri, preflight, .. } => {
                (uri, if stage.kind.file_format() == Some("fixed") { "dat" } else { "csv" }, None, preflight)
            }
            StageKind::SourceExcel { uri, preflight, .. } => (uri, "xlsx", None, preflight),
            StageKind::SourceTree { uri, preflight, xml: true, .. } => (uri, "xml", None, preflight),
            StageKind::SourceTree { uri, preflight, rows, .. } => (uri, "json", Some(rows.as_slice()), preflight),
            _ => return Ok(()),
        };
        let server = file_server(self.resolved, &from.connection)?;
        let path = expand_uri_template(uri, self.resolved)?;
        let mut query = Vec::new();
        for (k, v) in &from.query {
            query.push((k.clone(), expand_uri_template(v, self.resolved)?));
        }
        let sent = match &from.sent {
            None => None,
            Some(s) => Some(ir::Sent { body: fill_body(&s.body, self.resolved)?, soap: s.soap.clone() }),
        };
        let what = Fetch {
            path: &path,
            extension,
            query: &query,
            pages: from.pages.as_ref(),
            sent: sent.as_ref(),
            rows,
            done_file: preflight.as_ref().is_some_and(|p| p.require_done_file),
            each: false,
        };
        let dir = Temporary::new("clearpipe-in-").context("cannot make a temporary folder")?;
        self.cfg.progress.uses(dir.path());
        let got = Remote::connect(server).await?.fetch(&what, dir.path()).await;
        let got = got.with_context(|| format!("reading {}", Remote::address(server, &path)))?;
        self.out.warnings.extend(got.notes.into_iter().map(|n| format!("source '{}': {n}", stage.id)));
        self.fetched.insert(stage.id.clone(), (dir, got.files));
        Ok(())
    }

    /// Where a sink writes a file that goes to a server later.
    pub(super) fn outgoing(&mut self, id: &str, to: &RemoteFile, path: &str) -> Result<(PathBuf, String)> {
        let server = file_server(self.resolved, &to.connection)?;
        if server.type_name() == "http" {
            bail!("a REST API takes no files; to send it each row, write the request in 'body' and name 'keys'");
        }
        let address = Remote::address(server, path);
        if self.out.outgoing.iter().any(|o| o.artifact.target_uri == address) {
            bail!("two outputs publish to the same path '{address}'");
        }
        if self.out.outbox.is_none() {
            let dir = Temporary::new("clearpipe-out-").context("cannot make a temporary folder")?;
            self.cfg.progress.uses(dir.path());
            self.out.outbox = Some(dir);
        }
        let folder = self.out.outbox.as_ref().expect("just made").path().join(self.out.outgoing.len().to_string());
        fs::create_dir_all(&folder)?;
        let name = path.rsplit('/').next().filter(|n| !n.is_empty() && *n != "..").context("'uri' must end with the name of a file")?;
        let staging_path = folder.join(name);
        self.out.outgoing.push(Outgoing {
            connection: to.connection.clone(),
            path: path.to_string(),
            artifact: StagingArtifact {
                stage_id: id.to_string(),
                target_uri: address.clone(),
                staging_path: staging_path.clone(),
                rows: 0,
            },
        });
        Ok((staging_path, address))
    }
}
