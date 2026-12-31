//! Kafka in `connections.toml`.

use std::collections::HashMap;
use std::path::Path;

use toml_edit::{Item, TableLike};

use crate::params::connection_tables;
use crate::IrError;

/// One `[<env>.<name>]` entry of type `kafka`. It never holds a password, only the name of the
/// environment variable that does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaServer {
    pub name: String,
    /// `host:port`, one or more; the others of the cluster are found through them.
    pub brokers: Vec<String>,
    /// `None`: no sign-in, or by certificate.
    pub user: Option<String>,
    pub auth: KafkaAuth,
    pub password_env: String,
    /// Encrypted unless switched off; the default is on for every host but this machine.
    pub tls: bool,
    /// Extra certificate authority (PEM file) to trust.
    pub ca_file: Option<String>,
    /// This side's certificate and key (PEM files).
    pub certificate: Option<(String, String)>,
    pub registry: Option<SchemaRegistry>,
}

/// Where the schemas of Avro messages are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaRegistry {
    /// Several of the same registry: the next one is asked when one does not answer.
    pub urls: Vec<String>,
    pub user: Option<String>,
    pub password_env: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KafkaAuth {
    Plain,
    Scram256,
    Scram512,
}

impl KafkaAuth {
    const NAMES: [(&'static str, Self); 3] =
        [("scram-sha-512", Self::Scram512), ("scram-sha-256", Self::Scram256), ("plain", Self::Plain)];

    /// As Kafka calls it.
    pub fn mechanism(self) -> &'static str {
        match self {
            Self::Plain => "PLAIN",
            Self::Scram256 => "SCRAM-SHA-256",
            Self::Scram512 => "SCRAM-SHA-512",
        }
    }
}

impl KafkaServer {
    pub const TYPE: &'static str = "kafka";
}

/// Read the Kafka connections of one environment. No file means none.
pub fn load_kafka_servers(project_root: &Path, env_name: &str) -> Result<HashMap<String, KafkaServer>, IrError> {
    let fail = |message: String| IrError::ConfigParse { path: project_root.join("connections.toml").display().to_string(), message };
    let mut out = HashMap::new();
    for (name, t) in connection_tables(project_root, env_name)? {
        if t.get("type").and_then(Item::as_str) == Some(KafkaServer::TYPE) {
            out.insert(name.to_string(), server(&name, &t).map_err(|m| fail(format!("[{env_name}.{name}] {m}")))?);
        }
    }
    Ok(out)
}

fn server(name: &str, t: &dyn TableLike) -> Result<KafkaServer, String> {
    let known = ["type", "brokers", "user", "auth", "password_env", "tls", "ca_file", "cert_file", "key_file", "registry", "registry_user", "registry_password_env"];
    for (k, v) in t.iter() {
        if ["password", "secret", "token"].contains(&k) {
            return Err("holds a secret; put it in an environment variable and name that in password_env".to_string());
        }
        if !known.contains(&k) {
            return Err(format!("has an unknown setting '{k}'; known: {}", known.join(", ")));
        }
        let right = match k {
            "tls" => v.is_bool(),
            _ => v.as_str().is_some_and(|s| !s.trim().is_empty()),
        };
        if !right {
            return Err(format!("'{k}' has a value of the wrong kind, or is empty"));
        }
    }
    let text = |k: &str| t.get(k).and_then(Item::as_str).map(|s| s.trim().to_string());
    let brokers: Vec<String> = text("brokers").ok_or("needs 'brokers'")?.split(',').map(|b| b.trim().to_string()).collect();
    let port = |b: &str| b.rsplit_once(':').is_some_and(|(h, p)| !h.is_empty() && p.parse::<u16>().is_ok());
    if let Some(b) = brokers.iter().find(|b| !port(b)) {
        return Err(format!("brokers has '{b}'; write host:port, and commas between several"));
    }
    let (user, auth) = (text("user"), text("auth"));
    if user.is_none() && (auth.is_some() || t.contains_key("password_env")) {
        return Err("'auth' and 'password_env' go with 'user'".to_string());
    }
    let auth = match &auth {
        None => KafkaAuth::Scram512,
        Some(a) => {
            let found = KafkaAuth::NAMES.iter().find(|(n, _)| n == a).map(|(_, k)| *k);
            found.ok_or_else(|| format!("auth = \"{a}\" is not known; use scram-sha-512, scram-sha-256 or plain"))?
        }
    };
    let local = |b: &String| ["localhost:", "127.0.0.1:", "[::1]:"].iter().any(|h| b.starts_with(h));
    let tls = t.get("tls").and_then(Item::as_bool).unwrap_or(!brokers.iter().all(local));
    let certificate = match (text("cert_file"), text("key_file")) {
        (Some(c), Some(k)) => Some((c, k)),
        (None, None) => None,
        _ => return Err("'cert_file' and 'key_file' go together".to_string()),
    };
    let password = |k: &str, end: &str| {
        text(k).unwrap_or_else(|| format!("{}_{end}", name.replace('-', "_").to_ascii_uppercase()))
    };
    let registry = match text("registry") {
        None if t.contains_key("registry_user") => return Err("'registry_user' goes with 'registry'".to_string()),
        None => None,
        Some(all) => {
            let urls: Vec<String> = all.split(',').map(|u| u.trim().trim_end_matches('/').to_string()).collect();
            let user = text("registry_user");
            for u in &urls {
                let Some((kind @ ("http" | "https"), rest)) = u.split_once("://") else {
                    return Err(format!("registry has '{u}'; write http://… or https://…, and commas between several"));
                };
                if rest.contains('@') {
                    return Err("registry holds a user; write registry_user and put the password in an environment variable".to_string());
                }
                let here = ["localhost", "127.0.0.1", "[::1]"].iter().any(|h| rest.starts_with(h));
                if kind == "http" && user.is_some() && !here && t.get("tls").and_then(Item::as_bool) != Some(false) {
                    return Err("registry is http, so its password would be sent unencrypted; use https".to_string());
                }
            }
            Some(SchemaRegistry { urls, user, password_env: password("registry_password_env", "REGISTRY_PASSWORD") })
        }
    };
    let https = registry.iter().flat_map(|r| &r.urls).any(|u| u.starts_with("https:"));
    if !tls && !https && (certificate.is_some() || t.contains_key("ca_file")) {
        return Err("has certificates, but tls = false or only brokers on this machine; write tls = true".to_string());
    }
    Ok(KafkaServer {
        name: name.to_string(),
        brokers,
        user,
        auth,
        password_env: password("password_env", "PASSWORD"),
        tls,
        ca_file: text("ca_file"),
        certificate,
        registry,
    })
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    fn one(body: &str) -> Result<KafkaServer, String> {
        let d = tempfile::tempdir().unwrap();
        fs::write(d.path().join("connections.toml"), format!("[dev.bank]\ntype = \"kafka\"\n{body}")).unwrap();
        // Databases of the same file are read by others, who must let this one pass.
        crate::load_connections(d.path(), "dev").unwrap();
        load_kafka_servers(d.path(), "dev").map(|mut m| m.remove("bank").unwrap()).map_err(|e| e.to_string())
    }

    #[test]
    fn an_environment_can_start_from_another_one() {
        let d = tempfile::tempdir().unwrap();
        let write = |t: &str| std::fs::write(d.path().join("connections.toml"), t).unwrap();
        let dev = "[dev.dwh]\ntype = \"postgres\"\nhost = \"localhost\"\ndatabase = \"dwh\"\nuser = \"etl\"\n[dev.bus]\ntype = \"kafka\"\nbrokers = \"localhost:9092\"\n";
        write(&format!("{dev}[prod]\nextends = \"dev\"\n[prod.dwh]\nhost = \"db1\"\npassword_env = \"PROD_DWH\"\n"));
        let c = &crate::load_connections(d.path(), "prod").unwrap()["dwh"];
        assert_eq!((c.host.as_str(), c.database.as_str(), c.password_env.as_str(), c.tls), ("db1", "dwh", "PROD_DWH", true));
        assert_eq!(crate::load_connections(d.path(), "dev").unwrap()["dwh"].host, "localhost");
        assert!(load_kafka_servers(d.path(), "prod").unwrap().contains_key("bus"));
        write(&format!("{dev}[prod]\nextends = \"test\"\n"));
        assert!(crate::load_connections(d.path(), "prod").unwrap_err().to_string().contains("no [test"));
        write("[a]\nextends = \"b\"\n[b]\nextends = \"a\"\n");
        assert!(crate::load_connections(d.path(), "a").unwrap_err().to_string().contains("extends itself"));
    }

    #[test]
    fn reads_a_server() {
        let k = one("brokers = \"k1.bank:9093, k2.bank:9093\"\nuser = \"cp\"").unwrap();
        assert_eq!((k.brokers.len(), k.tls, k.auth, k.password_env.as_str()), (2, true, KafkaAuth::Scram512, "BANK_PASSWORD"));
        assert!(!one("brokers = \"localhost:9092\"").unwrap().tls);
        let r = one("brokers = \"k1:9093\"\nregistry = \"https://r1:8081/, https://r2:8081\"\nregistry_user = \"a\"").unwrap().registry.unwrap();
        assert_eq!((r.urls[0].as_str(), r.urls.len(), r.password_env.as_str()), ("https://r1:8081", 2, "BANK_REGISTRY_PASSWORD"));
        for (body, says) in [
            ("", "needs 'brokers'"),
            ("brokers = \"k1\"", "host:port"),
            ("brokers = \"k1:1\"\npassword = \"x\"", "password_env"),
            ("brokers = \"k1:1\"\nauth = \"plain\"", "go with 'user'"),
            ("brokers = \"k1:1\"\nuser = \"a\"\nauth = \"kerberos\"", "not known"),
            ("brokers = \"k1:1\"\ncert_file = \"a\"", "go together"),
            ("brokers = \"k1:1\"\nregistry = \"r1:8081\"", "http://"),
            ("brokers = \"k1:1\"\nregistry = \"http://r1:8081\"\nregistry_user = \"a\"", "https"),
            ("brokers = \"k1:1\"\nregistry = \"https://a:b@r1\"", "environment variable"),
            ("brokers = \"k1:1\"\ntopic = \"a\"", "unknown setting"),
        ] {
            let e = one(body).unwrap_err();
            assert!(e.contains(says), "{e}");
        }
    }
}
