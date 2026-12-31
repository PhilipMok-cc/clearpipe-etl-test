//! `[service]` in `clearpipe.toml`.

use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use scheduler::alert::Mail;

pub const ADDRESS: &str = "127.0.0.1:7422";

#[derive(Debug, Clone)]
pub struct Settings {
    pub address: SocketAddr,
    /// Certificate chain and key, as PEM files.
    pub tls: Option<(PathBuf, PathBuf)>,
    /// Where workers connect that run services; `None` when all services run here.
    pub workers: Option<SocketAddr>,
    pub memory_mb: usize,
    /// The environment of parameter sets and connections, the same one that schedules use.
    pub env: String,
    pub mail: Option<Mail>,
}

impl Settings {
    pub fn load(root: &Path) -> Result<Self> {
        let raw = fs::read_to_string(root.join("clearpipe.toml")).unwrap_or_default();
        let doc: toml_edit::DocumentMut = raw.parse().context("clearpipe.toml")?;
        let at = "clearpipe.toml [service]";
        let t = match doc.get("service") {
            None => None,
            Some(v) => Some(v.as_table_like().context("clearpipe.toml: service must be a [service] section")?),
        };
        let known = ["address", "cert", "key", "plain_http", "memory_mb", "workers"];
        if let Some((k, _)) = t.and_then(|t| t.iter().find(|(k, _)| !known.contains(k))) {
            bail!("{at}: unknown setting “{k}”; it can be {}", known.join(", "));
        }
        let text = |k: &str| -> Result<Option<String>> {
            match t.and_then(|t| t.get(k)) {
                None => Ok(None),
                Some(v) => Ok(Some(v.as_str().with_context(|| format!("{at}: {k} must be text in quotes"))?.trim().to_string())),
            }
        };
        let address = text("address")?.unwrap_or_else(|| ADDRESS.to_string());
        let address: SocketAddr =
            address.parse().ok().with_context(|| format!("{at}: write address “{address}” as \"0.0.0.0:7422\""))?;
        let tls = match (text("cert")?, text("key")?) {
            (Some(c), Some(k)) => Some((root.join(c), root.join(k))),
            (None, None) => None,
            _ => bail!("{at}: cert and key go together"),
        };
        let plain = match t.and_then(|t| t.get("plain_http")) {
            None => false,
            Some(v) => v.as_bool().with_context(|| format!("{at}: plain_http must be true or false"))?,
        };
        if !address.ip().is_loopback() && tls.is_none() && !plain {
            bail!(
                "{at}: address is open to other machines, so keys and data must be encrypted. Add cert and key; only when a load balancer in front already does HTTPS, set plain_http = true"
            );
        }
        let workers = match text("workers")? {
            None => None,
            Some(w) => Some(w.parse().ok().with_context(|| format!("{at}: write workers “{w}” as \"0.0.0.0:7424\""))?),
        };
        let memory_mb = match t.and_then(|t| t.get("memory_mb")) {
            None => 1024,
            Some(v) => {
                let n = v.as_integer().and_then(|n| usize::try_from(n).ok()).filter(|n| *n >= 64);
                n.with_context(|| format!("{at}: memory_mb must be a number of at least 64"))?
            }
        };
        let env = ir::defaults::environment(root).map_err(|e| anyhow::anyhow!(e))?;
        Ok(Self { address, tls, workers, memory_mb, env, mail: Mail::read(&doc)? })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn other_machines_need_encryption() {
        let dir = tempfile::tempdir().unwrap();
        let load = |text: &str| {
            fs::write(dir.path().join("clearpipe.toml"), text).unwrap();
            Settings::load(dir.path())
        };
        assert_eq!(load("").unwrap().address.to_string(), ADDRESS);
        assert!(load("[service]\naddress = \"0.0.0.0:80\"").unwrap_err().to_string().contains("must be encrypted"));
        assert!(load("[service]\naddress = \"0.0.0.0:80\"\nplain_http = true").unwrap().tls.is_none());
        assert!(load("[service]\naddress = \"0.0.0.0:80\"\ncert = \"a\"\nkey = \"b\"").unwrap().tls.is_some());
        assert!(load("[service]\ncert = \"a\"").unwrap_err().to_string().contains("go together"));
        assert!(load("[service]\nport = 1").unwrap_err().to_string().contains("unknown setting"));
    }
}
