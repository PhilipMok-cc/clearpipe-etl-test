//! SFTP, with a client that is part of this program.

use std::fs::File;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use futures::{stream, StreamExt, TryStreamExt};
use ir::{FileServer, FileServerKind};
use super::Arrival;
use russh::client::{self, AuthResult, KeyboardInteractiveAuthResponse};
use russh::keys::{known_hosts::known_host_keys, load_secret_key, HashAlg, PrivateKeyWithHashAlg, PublicKey, PublicKeyOrCertificate};
use russh_sftp::client::error::Error;
use russh_sftp::client::RawSftpSession;
use russh_sftp::protocol::{FileAttributes, OpenFlags, SftpHandle, StatusCode};

/// Bytes on their way at the same time, so that a distant server is not slow.
const IN_FLIGHT: u64 = 4 << 20;
/// What every server accepts in one request.
const SMALL_BLOCK: u64 = 32 << 10;

pub struct Session {
    sftp: RawSftpSession,
    read_block: u64,
    write_block: u64,
    /// Ends the connection when dropped.
    _ssh: client::Handle<Host>,
}

/// Decides whether the server is the right one.
struct Host {
    name: String,
    port: u16,
    fingerprint: Option<String>,
    known: Vec<PublicKey>,
}

impl client::Handler for Host {
    type Error = anyhow::Error;

    async fn check_server_key(&mut self, key: &PublicKeyOrCertificate) -> Result<bool> {
        let PublicKeyOrCertificate::PublicKey { key, .. } = key else { bail!("the server only shows a certificate") };
        let shown = key.fingerprint(HashAlg::Sha256).to_string();
        let at = format!("{}:{}", self.name, self.port);
        match &self.fingerprint {
            Some(f) if *f == shown => Ok(true),
            Some(f) => bail!(
                "WRONG_SERVER: {at} shows the key {shown}, but host_key is {f}. If the server really has a new key, \
                 change host_key; otherwise somebody may be in between"
            ),
            None if self.known.iter().any(|k| k.key_data() == key.key_data()) => Ok(true),
            None if !self.known.is_empty() => {
                bail!("WRONG_SERVER: {at} shows the key {shown}, which is not the one in ~/.ssh/known_hosts")
            }
            None => bail!(
                "UNKNOWN_SERVER: {at} shows the key {shown}. Ask its owner whether that is right, then add \
                 host_key = \"{shown}\" to the connection"
            ),
        }
    }
}

impl Session {
    pub async fn connect(server: &FileServer) -> Result<Self> {
        let FileServerKind::Sftp { host, port, host_key, key_file } = &server.kind else { bail!("not an SFTP connection") };
        let user = server.user.clone().context("needs 'user'")?;
        let known = match host_key {
            Some(_) => Vec::new(),
            None => known_host_keys(host, *port).unwrap_or_default().into_iter().map(|(_, k)| k).collect(),
        };
        let mut config = client::Config::default();
        config.keepalive_interval = Some(Duration::from_secs(30));
        config.nodelay = true;
        config.window_size = 2 * IN_FLIGHT as u32;
        // A server may have several keys; ask for the kind that is known.
        let of_known = |a: &russh::keys::Algorithm| {
            known.iter().any(|k: &PublicKey| k.algorithm() == *a || (k.algorithm().is_rsa() && a.clone().is_rsa()))
        };
        let (mut first, rest): (Vec<_>, Vec<_>) = config.preferred.key.iter().cloned().partition(of_known);
        first.extend(rest);
        config.preferred.key = first.into();

        let handler = Host { name: host.clone(), port: *port, fingerprint: host_key.clone(), known };
        let connecting = client::connect(Arc::new(config), (host.as_str(), *port), handler);
        let mut ssh = tokio::time::timeout(Duration::from_secs(30), connecting)
            .await
            .map_err(|_| anyhow!("{host}:{port} does not answer"))?
            .with_context(|| format!("cannot connect to {host}:{port}"))?;

        let accepted = match key_file {
            Some(f) => {
                let passphrase = super::secret(server).ok();
                let key = load_secret_key(home(f), passphrase.as_deref())
                    .with_context(|| format!("cannot use key_file '{f}' (its passphrase, if any, goes in {})", server.secret_env))?;
                let hash = ssh.best_supported_rsa_hash().await?.flatten();
                ssh.authenticate_publickey(&user, PrivateKeyWithHashAlg::new(Arc::new(key), hash)).await?.success()
            }
            None => log_in(&mut ssh, &user, &super::secret(server)?).await?,
        };
        if !accepted {
            bail!("LOGIN_REFUSED: {host} does not accept user '{user}' with this {}", if key_file.is_some() { "key" } else { "password" });
        }

        let channel = ssh.channel_open_session().await?;
        channel.request_subsystem(true, "sftp").await?;
        let sftp = RawSftpSession::new(channel.into_stream());
        sftp.set_timeout(60);
        let version = sftp.init().await.context("the server does not offer SFTP")?;
        let (mut read_block, mut write_block) = (SMALL_BLOCK, SMALL_BLOCK);
        if version.extensions.contains_key("limits@openssh.com") {
            let limits = sftp.limits().await?;
            // Zero means that the server does not say.
            let block = |limit: u64| if limit == 0 { SMALL_BLOCK } else { limit.min(256 << 10) };
            (read_block, write_block) = (block(limits.max_read_len), block(limits.max_write_len));
        }
        Ok(Self { sftp, read_block, write_block, _ssh: ssh })
    }

    pub async fn delete(&self, path: &str) -> Result<()> {
        self.sftp.remove(path).await?;
        Ok(())
    }

    pub async fn put_empty(&self, path: &str) -> Result<()> {
        let flags = OpenFlags::CREATE | OpenFlags::TRUNCATE | OpenFlags::WRITE;
        let handle = self.sftp.open(path, flags, FileAttributes::empty()).await?.handle;
        self.sftp.close(handle).await?;
        Ok(())
    }

    pub async fn is_file(&self, path: &str) -> Result<bool> {
        Ok(self.stat(path).await?.is_some_and(|a| !a.is_dir()))
    }

    pub async fn arrival(&self, path: &str) -> Result<Arrival> {
        let marked = self.stat(&format!("{path}.done")).await?.is_some();
        Ok(match self.stat(path).await? {
            None => Arrival::Missing,
            Some(_) if marked => Arrival::Complete,
            Some(a) => Arrival::Unmarked(format!("{:?} {:?}", a.size, a.mtime)),
        })
    }

    async fn stat(&self, path: &str) -> Result<Option<FileAttributes>> {
        match self.sftp.stat(path).await {
            Ok(a) => Ok(Some(a.attrs)),
            Err(e) if status(&e) == Some(StatusCode::NoSuchFile) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// The names of the files in a folder; `None` when there is no such folder.
    pub async fn list(&self, folder: &str) -> Result<Option<Vec<String>>> {
        let folder = if folder.is_empty() { "." } else { folder };
        let handle = match self.sftp.opendir(folder).await {
            Ok(h) => h.handle,
            Err(e) if status(&e) == Some(StatusCode::NoSuchFile) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let mut names = Vec::new();
        loop {
            match self.sftp.readdir(handle.clone()).await {
                Ok(part) => names.extend(part.files.into_iter().filter(|f| !f.attrs.is_dir()).map(|f| f.filename)),
                Err(e) if status(&e) == Some(StatusCode::Eof) => break,
                Err(e) => return Err(e.into()),
            }
        }
        self.sftp.close(handle).await?;
        Ok(Some(names))
    }

    pub async fn download(&self, path: &str, to: &Path) -> Result<()> {
        let handle = self.sftp.open(path, OpenFlags::READ, FileAttributes::empty()).await?.handle;
        let before = self.sftp.fstat(handle.clone()).await?.attrs;
        let size = before.size.context("the server does not tell the size of the file")?;
        let mut file = File::create(to)?;
        let mut blocks = stream::iter((0..size).step_by(self.read_block as usize))
            .map(|from| self.read_block(&handle, from, self.read_block.min(size - from)))
            .buffered((IN_FLIGHT / self.read_block) as usize);
        while let Some(block) = blocks.try_next().await? {
            file.write_all(&block)?;
        }
        drop(blocks);
        // Somebody may still be sending the file to the server.
        let after = self.sftp.fstat(handle.clone()).await?.attrs;
        self.sftp.close(handle).await?;
        if after.size != before.size || after.mtime != before.mtime {
            bail!("the file changed while it was read; it may not be complete yet");
        }
        Ok(())
    }

    async fn read_block(&self, handle: &SftpHandle, from: u64, len: u64) -> Result<Vec<u8>> {
        let mut out = Vec::with_capacity(len as usize);
        while (out.len() as u64) < len {
            let (at, rest) = (from + out.len() as u64, len - out.len() as u64);
            match self.sftp.read(handle.clone(), at, rest as u32).await {
                Ok(d) if !d.data.is_empty() => out.extend_from_slice(&d.data),
                Ok(_) => bail!("the server sent nothing at byte {at}"),
                Err(e) if status(&e) == Some(StatusCode::Eof) => bail!("the file became shorter while it was read"),
                Err(e) => return Err(e.into()),
            }
        }
        Ok(out)
    }

    /// Send the file under a name of its own, next to the target.
    pub async fn upload(&self, from: &Path, path: &str, run_id: &str) -> Result<String> {
        let (folder, name) = path.rsplit_once('/').map_or(("", path), |(f, n)| (f, n));
        self.make_folder(folder).await?;
        let temporary = super::below(if path.starts_with('/') && folder.is_empty() { "/" } else { folder }, &format!(".{name}.{run_id}.part"));
        match self.send(from, &temporary).await {
            Ok(()) => Ok(temporary),
            Err(e) => {
                self.remove(&temporary).await;
                Err(e)
            }
        }
    }

    async fn send(&self, from: &Path, to: &str) -> Result<()> {
        let mut file = File::open(from)?;
        let size = file.metadata()?.len();
        let flags = OpenFlags::CREATE | OpenFlags::TRUNCATE | OpenFlags::WRITE;
        let handle = self.sftp.open(to, flags, FileAttributes::empty()).await?.handle;
        let blocks = (0..size).step_by(self.write_block as usize).map(|at| {
            let mut block = vec![0; self.write_block.min(size - at) as usize];
            file.read_exact(&mut block).map(|()| (at, block))
        });
        let handle_ref = &handle;
        stream::iter(blocks)
            .map(|b| async move {
                let (at, block) = b?;
                self.sftp.write(handle_ref.clone(), at, block).await?;
                anyhow::Ok(())
            })
            .buffered((IN_FLIGHT / self.write_block) as usize)
            .try_collect::<()>()
            .await?;
        self.sftp.close(handle).await?;
        match self.stat(to).await?.and_then(|a| a.size) {
            Some(s) if s != size => bail!("the server kept {s} bytes of {size}"),
            _ => Ok(()),
        }
    }

    async fn make_folder(&self, folder: &str) -> Result<()> {
        let mut missing = Vec::new();
        let mut at = folder;
        while !at.is_empty() && self.stat(at).await?.is_none() {
            missing.push(at);
            at = at.rsplit_once('/').map_or("", |(above, _)| above);
        }
        for f in missing.into_iter().rev() {
            self.sftp.mkdir(f, FileAttributes::empty()).await.with_context(|| format!("cannot make the folder '{f}'"))?;
        }
        Ok(())
    }

    /// Give a file its final name, in place of what has that name now.
    pub async fn replace(&self, temporary: &str, path: &str) -> Result<()> {
        match self.sftp.posix_rename(temporary, path).await {
            Ok(_) => return Ok(()),
            Err(e) if status(&e) == Some(StatusCode::OpUnsupported) => {}
            Err(e) => return Err(e.into()),
        }
        // The plain rename refuses to replace a file, so the old one steps aside for a moment.
        if self.stat(path).await?.is_none() {
            self.sftp.rename(temporary, path).await?;
            return Ok(());
        }
        let old = format!("{temporary}.old");
        self.sftp.rename(path, old.as_str()).await?;
        if let Err(e) = self.sftp.rename(temporary, path).await {
            self.sftp.rename(old.as_str(), path).await.with_context(|| format!("the previous file is now '{old}'"))?;
            return Err(e.into());
        }
        self.remove(&old).await;
        Ok(())
    }

    pub async fn remove(&self, path: &str) {
        let _ = self.sftp.remove(path).await;
    }
}

/// Some servers take a password only as the answer to a question.
async fn log_in(ssh: &mut client::Handle<Host>, user: &str, password: &str) -> Result<bool> {
    if let AuthResult::Success = ssh.authenticate_password(user, password).await? {
        return Ok(true);
    }
    let mut reply = ssh.authenticate_keyboard_interactive_start(user, None).await?;
    for _ in 0..3 {
        match reply {
            KeyboardInteractiveAuthResponse::Success => return Ok(true),
            KeyboardInteractiveAuthResponse::Failure { .. } => return Ok(false),
            KeyboardInteractiveAuthResponse::InfoRequest { prompts, .. } => {
                let answers = prompts.iter().map(|_| password.to_string()).collect();
                reply = ssh.authenticate_keyboard_interactive_respond(answers).await?;
            }
        }
    }
    Ok(false)
}

fn status(e: &Error) -> Option<StatusCode> {
    match e {
        Error::Status(s) => Some(s.status_code),
        _ => None,
    }
}

fn home(path: &str) -> PathBuf {
    match (path.strip_prefix("~/"), std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"))) {
        (Some(rest), Some(h)) => Path::new(&h).join(rest),
        _ => PathBuf::from(path),
    }
}
