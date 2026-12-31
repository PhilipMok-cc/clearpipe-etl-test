//! Files that are not on this machine: servers in `connections.toml`, and what `source.file` and
//! `sink.file` say about them.

use std::collections::HashMap;
use std::path::Path;

use toml_edit::{DocumentMut, Item, TableLike};

use crate::params::connection_tables;
use crate::tree::parse_tree_names;
use crate::IrError;

/// One `[<env>.<name>]` entry of `connections.toml` that holds files. It never holds a password or
/// key, only the name of the environment variable that does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileServer {
    pub name: String,
    pub kind: FileServerKind,
    /// The access key id for S3, the client id for OAuth2.
    pub user: Option<String>,
    /// Holds the password, secret key, token or, with `key_file`, the passphrase of the key.
    pub secret_env: String,
    /// Extra certificate authority (PEM file) to trust.
    pub ca_file: Option<String>,
    /// `Some(false)`: the user agreed to send the secret unencrypted.
    pub tls: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileServerKind {
    S3 {
        bucket: String,
        /// `None`: the AWS environment variables decide.
        region: Option<String>,
        /// For servers other than Amazon's.
        endpoint: Option<String>,
    },
    Sftp {
        host: String,
        port: u16,
        /// `SHA256:…`; without it the server must be in `~/.ssh/known_hosts`.
        host_key: Option<String>,
        key_file: Option<String>,
    },
    Http {
        url: String,
        auth: HttpAuth,
        headers: Vec<(String, String)>,
    },
}

/// How a request to a REST API carries the secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HttpAuth {
    None,
    Basic,
    Bearer,
    /// In a header of this name.
    Header(String),
    /// The secret buys a token there, and the token goes with the requests.
    OAuth2 { token_url: String, scope: Option<String> },
}

impl FileServer {
    pub const TYPES: [&'static str; 3] = ["s3", "sftp", "http"];

    pub fn type_name(&self) -> &'static str {
        match self.kind {
            FileServerKind::S3 { .. } => "s3",
            FileServerKind::Sftp { .. } => "sftp",
            FileServerKind::Http { .. } => "http",
        }
    }
}

/// Read the file servers of one environment. No file means none.
pub fn load_file_servers(project_root: &Path, env_name: &str) -> Result<HashMap<String, FileServer>, IrError> {
    let fail = |message: String| IrError::ConfigParse { path: project_root.join("connections.toml").display().to_string(), message };
    let mut out = HashMap::new();
    for (name, t) in connection_tables(project_root, env_name)? {
        let Some(kind) = t.get("type").and_then(Item::as_str).filter(|k| FileServer::TYPES.contains(k)) else { continue };
        let server = file_server(&name, kind, &t).map_err(|m| fail(format!("[{env_name}.{name}] {m}")))?;
        out.insert(name.to_string(), server);
    }
    Ok(out)
}

fn file_server(name: &str, kind: &str, t: &dyn TableLike) -> Result<FileServer, String> {
    let own: &[&str] = match kind {
        "s3" => &["bucket", "region", "endpoint", "tls", "ca_file"],
        "sftp" => &["host", "port", "host_key", "key_file"],
        _ => &["url", "auth", "auth_header", "token_url", "scope", "headers", "tls", "ca_file"],
    };
    for (k, v) in t.iter() {
        if ["password", "secret", "client_secret", "token", "access_token", "secret_access_key", "secret_key", "api_key", "passphrase"].contains(&k) {
            return Err("holds a secret; put it in an environment variable and name that in password_env".to_string());
        }
        if k == "client_id" && kind == "http" {
            return Err("has 'client_id'; write it as 'user'".to_string());
        }
        if !["type", "user", "password_env"].contains(&k) && !own.contains(&k) {
            return Err(format!("has an unknown setting '{k}'; {kind} has: user, password_env, {}", own.join(", ")));
        }
        let right = match k {
            "port" => v.is_integer(),
            "tls" => v.is_bool(),
            "headers" => v.as_table_like().is_some_and(|t| t.iter().all(|(_, v)| v.is_str())),
            _ => v.as_str().is_some_and(|s| !s.trim().is_empty()),
        };
        if !right {
            return Err(format!("'{k}' has a value of the wrong kind, or is empty"));
        }
    }
    let text = |k: &str| t.get(k).and_then(Item::as_str).map(|s| s.trim().to_string());
    let need = |k: &str| text(k).ok_or_else(|| format!("needs '{k}'"));
    let user = text("user");
    let kind = match kind {
        "s3" => FileServerKind::S3 { bucket: need("bucket")?, region: text("region"), endpoint: text("endpoint") },
        "sftp" => {
            if user.is_none() {
                return Err("needs 'user'".to_string());
            }
            let host_key = text("host_key");
            if host_key.as_deref().is_some_and(|k| !k.starts_with("SHA256:")) {
                return Err("host_key must be the fingerprint of the server, SHA256:…".to_string());
            }
            FileServerKind::Sftp {
                host: need("host")?,
                port: match t.get("port").and_then(Item::as_integer) {
                    None => 22,
                    Some(p) => u16::try_from(p).map_err(|_| "port must be a number up to 65535")?,
                },
                host_key,
                key_file: text("key_file"),
            }
        }
        _ => {
            let auth = text("auth").unwrap_or_else(|| "none".to_string());
            let auth_header = text("auth_header");
            if auth_header.is_some() != (auth == "header") {
                return Err("'auth_header' names the header for auth = \"header\", such as \"X-API-Key\"".to_string());
            }
            if user.is_some() != ["basic", "oauth2"].contains(&auth.as_str()) {
                return Err("'user' goes with auth = \"basic\" and \"oauth2\", which need it; for oauth2 it is the client ID".to_string());
            }
            let (token_url, scope) = (text("token_url"), text("scope"));
            if token_url.is_some() != (auth == "oauth2") || (scope.is_some() && auth != "oauth2") {
                return Err("'token_url' and 'scope' go with auth = \"oauth2\", which needs 'token_url': the address that gives the token".to_string());
            }
            let auth = match auth.as_str() {
                "none" if t.contains_key("password_env") => {
                    return Err("password_env is not used without 'auth'; set it to basic, bearer, header or oauth2".to_string())
                }
                "none" => HttpAuth::None,
                "basic" => HttpAuth::Basic,
                "bearer" => HttpAuth::Bearer,
                "header" => HttpAuth::Header(auth_header.unwrap_or_default()),
                "oauth2" => HttpAuth::OAuth2 { token_url: token_url.unwrap_or_default(), scope },
                other => return Err(format!("auth = \"{other}\" is not known; use none, basic, bearer, header or oauth2")),
            };
            let headers = t.get("headers").and_then(Item::as_table_like);
            let headers: Vec<(String, String)> = headers
                .into_iter()
                .flat_map(|h| h.iter())
                .map(|(k, v)| (k.to_string(), v.as_str().unwrap_or_default().to_string()))
                .collect();
            let secret = |k: &str| {
                let k = k.to_ascii_lowercase();
                ["authorization", "cookie", "api-key", "apikey", "token", "secret"].iter().any(|s| k.contains(s))
            };
            if let Some((k, _)) = headers.iter().find(|(k, _)| secret(k)) {
                return Err(format!("the header '{k}' looks like a secret; use auth = \"header\" and an environment variable"));
            }
            FileServerKind::Http { url: need("url")?.trim_end_matches('/').to_string(), auth, headers }
        }
    };
    Ok(FileServer {
        name: name.to_string(),
        kind,
        user,
        secret_env: text("password_env")
            .unwrap_or_else(|| format!("{}_PASSWORD", name.replace('-', "_").to_ascii_uppercase())),
        ca_file: text("ca_file"),
        tls: t.get("tls").and_then(Item::as_bool),
    })
}

/// The namespaces that mark an envelope.
pub const SOAP_11: &str = "http://schemas.xmlsoap.org/soap/envelope/";
pub const SOAP_12: &str = "http://www.w3.org/2003/05/soap-envelope";

/// What a request to a REST API or a SOAP service carries. Without it the request is a GET.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sent {
    /// JSON or XML; may contain `${param.…}`.
    pub body: String,
    /// It goes in a SOAP envelope, and this is the SOAPAction, which may be empty.
    pub soap: Option<String>,
}

/// Where a file node reads or writes when that is not a local folder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteFile {
    /// Name in `connections.toml`; `uri` is a path there.
    pub connection: String,
    /// `?name=value` of a REST request; values may contain `${param.…}`.
    pub query: Vec<(String, String)>,
    pub pages: Option<Pages>,
    pub sent: Option<Sent>,
}

/// How a REST API gives a long list in parts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Pages {
    /// The answer has the address of the next page at this place, or, with `param`, the value for
    /// that query parameter.
    Next { at: Vec<String>, param: Option<String> },
    /// A query parameter counts pages or rows, until a page has no rows.
    Count { param: String, start: u64, step: u64 },
}

/// Take the settings about the place out of a file node; what is left is about the format.
pub(crate) fn take_remote(stage_type: &str, doc: &mut DocumentMut) -> Result<Option<RemoteFile>, String> {
    let reads = stage_type.starts_with("source.");
    let formats = ["file", "csv", "fixed", "json", "xml", "parquet"];
    if !stage_type.split_once('.').is_some_and(|(way, f)| ["source", "sink"].contains(&way) && formats.contains(&f)) {
        return Ok(None);
    }
    let connection = match doc.remove("connection") {
        None => None,
        Some(c) => match c.as_str().map(str::trim) {
            Some("") => None,
            Some(c) => Some(c.to_string()),
            None => return Err("'connection' must be text in quotes".to_string()),
        },
    };
    let (query, pages) = if reads { (doc.remove("query"), doc.remove("pages")) } else { (None, None) };
    let sent = if reads || stage_type == "sink.file" { take_sent(doc, pages.is_some())? } else { None };
    let Some(connection) = connection else {
        if sent.is_some() {
            return Err("'body' is for REST APIs and SOAP services; name one in 'connection'".to_string());
        }
        return match query.is_some() || pages.is_some() {
            true => Err("'query' and 'pages' are for REST APIs; name one in 'connection'".to_string()),
            false => Ok(None),
        };
    };
    if doc.get("commit_protocol").and_then(Item::as_str) == Some("direct") {
        return Err("commit_protocol = \"direct\" is not possible with a connection".to_string());
    }
    let mut pairs = Vec::new();
    if let Some(q) = &query {
        let q = q.as_table_like().ok_or("'query' must be a table, such as [query] date = \"${param.biz_date}\"")?;
        for (k, v) in q.iter() {
            pairs.push((k.to_string(), scalar(v).ok_or_else(|| format!("'query.{k}' must be a text, number, true or false"))?));
        }
    }
    let pages = pages.as_ref().map(parse_pages).transpose()?;
    if let Some(Pages::Count { param, .. } | Pages::Next { param: Some(param), .. }) = &pages {
        if pairs.iter().any(|(k, _)| k == param) {
            return Err(format!("'{param}' is in both [query] and [pages]; [pages] fills it in"));
        }
    }
    Ok(Some(RemoteFile { connection, query: pairs, pages, sent }))
}

/// Take `body` and `soap` out of a source.
fn take_sent(doc: &mut DocumentMut, pages: bool) -> Result<Option<Sent>, String> {
    let mut text = |key: &str| match doc.remove(key) {
        None => Ok(None),
        Some(v) => v.as_str().map(|s| Some(s.trim().to_string())).ok_or_else(|| format!("'{key}' must be text in quotes")),
    };
    let (body, mut soap) = (text("body")?, text("soap")?);
    let Some(body) = body.filter(|b| !b.is_empty()) else {
        return match soap {
            Some(_) => Err("'soap' goes with 'body', which holds the XML that is sent".to_string()),
            None => Ok(None),
        };
    };
    if !body.starts_with(['<', '{', '[']) {
        return Err("'body' must be JSON or XML".to_string());
    }
    if pages {
        return Err("'pages' is not possible with 'body'; only one answer is read".to_string());
    }
    if soap.is_none() && body.starts_with('<') && [SOAP_11, SOAP_12].iter().any(|n| body.contains(n)) {
        soap = Some(String::new());
    }
    if let Some(action) = &soap {
        if !body.starts_with('<') {
            return Err("with 'soap', 'body' must be XML".to_string());
        }
        if action.contains(['"', '\n', '\r']) || action.contains("${") {
            return Err("'soap' must be the SOAPAction as the description of the service (WSDL) has it, without quotes or parameters".to_string());
        }
        if doc.contains_key("encoding") {
            return Err("a SOAP answer says itself how it is encoded; leave out 'encoding'".to_string());
        }
    }
    Ok(Some(Sent { body, soap }))
}

/// A script of the project that the bytes of a file go through, after `.gz` is unpacked or before
/// it is packed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileCommand {
    /// The file in `scripts/` and its arguments.
    pub command: Vec<String>,
    /// Names of the environment variables it may see.
    pub secret: Vec<String>,
}

/// Take `command` and `secret` out of a file node.
pub(crate) fn take_command(stage_type: &str, doc: &mut DocumentMut) -> Result<Option<FileCommand>, String> {
    if !["source.file", "sink.file"].contains(&stage_type) {
        return Ok(None);
    }
    // A command may have a single item, but never several words in one text.
    let mut list = |key: &str| match doc.remove(key) {
        None => Ok(Vec::new()),
        Some(v) => v
            .as_array()
            .and_then(|a| a.iter().map(|x| x.as_str().map(String::from)).collect::<Option<Vec<_>>>())
            .ok_or_else(|| format!("'{key}' must be a list of texts, such as {key} = [{}]", if key == "secret" { "\"KEY_PASSWORD\"" } else { "\"decrypt.sh\", \"-v\"" })),
    };
    let (command, secret) = (list("command")?, list("secret")?);
    let Some(file) = command.first() else {
        return if secret.is_empty() { Ok(None) } else { Err("'secret' goes with 'command'".to_string()) };
    };
    if file.contains("${") || file.trim().is_empty() {
        return Err("the first item of 'command' must be the name of a file in scripts/, without parameters".to_string());
    }
    Ok(Some(FileCommand { command, secret }))
}

/// The settings [`take_remote`] and [`take_command`] know, for messages about misspelt ones.
pub(crate) fn remote_settings(stage_type: &str) -> &'static str {
    match stage_type.split_once('.') {
        Some(("source", "file")) => ", connection, query, pages, body, soap, command, secret, dataset, part, date",
        Some(("sink", "file")) => ", connection, body, soap, keys, command, secret, dataset, part, header, trailer, done",
        _ => "",
    }
}

fn scalar(v: &Item) -> Option<String> {
    v.as_str()
        .map(String::from)
        .or_else(|| v.as_integer().map(|n| n.to_string()))
        .or_else(|| v.as_bool().map(|b| b.to_string()))
}

fn parse_pages(item: &Item) -> Result<Pages, String> {
    const KNOWN: [&str; 4] = ["next", "param", "start", "step"];
    let t = item.as_table_like().ok_or("'pages' must be a table, such as [pages] next = \"links/next\"")?;
    if let Some((k, _)) = t.iter().find(|(k, _)| !KNOWN.contains(k)) {
        return Err(format!("unknown setting 'pages.{k}'; expected one of: {}", KNOWN.join(", ")));
    }
    let text = |k: &str| match t.get(k) {
        None => Ok(None),
        Some(v) => match v.as_str().map(str::trim) {
            Some(s) if !s.is_empty() => Ok(Some(s.to_string())),
            _ => Err(format!("'pages.{k}' must be text in quotes")),
        },
    };
    let number = |k: &str, default: u64| match t.get(k) {
        None => Ok(default),
        Some(v) => scalar(v).and_then(|s| s.parse().ok()).ok_or_else(|| format!("'pages.{k}' must be a whole number")),
    };
    match (text("next")?, text("param")?) {
        (Some(_), _) if t.contains_key("start") || t.contains_key("step") => {
            Err("'pages.start' and 'pages.step' are for counting pages; leave them out with 'next'".to_string())
        }
        (Some(next), param) => {
            let at = parse_tree_names(&next).map_err(|m| format!("pages.next: {m}"))?;
            if at.is_empty() {
                return Err("'pages.next' must name a value in the answer, such as \"links/next\"".to_string());
            }
            Ok(Pages::Next { at, param })
        }
        (None, Some(param)) => {
            let step = number("step", 1)?;
            if step == 0 {
                return Err("'pages.step' must be more than 0".to_string());
            }
            Ok(Pages::Count { param, start: number("start", 1)?, step })
        }
        (None, None) => Err("'pages' needs 'next' or 'param'".to_string()),
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    fn servers(toml: &str) -> Result<HashMap<String, FileServer>, String> {
        let d = std::env::temp_dir().join(format!("cp_remote_{}_{:?}", std::process::id(), std::thread::current().id()));
        fs::create_dir_all(&d).unwrap();
        fs::write(d.join("connections.toml"), toml).unwrap();
        load_file_servers(&d, "dev").map_err(|e| e.to_string())
    }

    #[test]
    fn servers_are_checked_and_never_hold_a_secret() {
        let s = servers("[dev.a]\ntype = \"s3\"\nbucket = \"b\"\n[dev.my-api]\ntype = \"http\"\nurl = \"https://x/v1/\"\nauth = \"bearer\"\n[dev.db]\ntype = \"postgres\"\n").unwrap();
        assert_eq!(s.len(), 2);
        assert_eq!(s["my-api"].secret_env, "MY_API_PASSWORD");
        assert!(matches!(&s["my-api"].kind, FileServerKind::Http { url, .. } if url == "https://x/v1"));
        for (toml, why) in [
            ("type = \"s3\"", "needs 'bucket'"),
            ("type = \"s3\"\nbucket = \"b\"\nsecret_access_key = \"x\"", "holds a secret"),
            ("type = \"s3\"\nbucket = \"b\"\nhost = \"x\"", "unknown setting 'host'"),
            ("type = \"sftp\"\nhost = \"h\"", "needs 'user'"),
            ("type = \"sftp\"\nhost = \"h\"\nuser = \"u\"\nhost_key = \"aa:bb\"", "SHA256:"),
            ("type = \"sftp\"\nhost = \"h\"\nuser = \"u\"\nport = \"22\"", "'port' has a value of the wrong kind"),
            ("type = \"http\"\nurl = \"https://x\"\nauth = \"barer\"", "is not known"),
            ("type = \"http\"\nurl = \"https://x\"\nauth = \"header\"", "auth_header"),
            ("type = \"http\"\nurl = \"https://x\"\nauth = \"oauth2\"\nuser = \"id\"", "needs 'token_url'"),
            ("type = \"http\"\nurl = \"https://x\"\nauth = \"oauth2\"\ntoken_url = \"https://x/t\"", "the client ID"),
            ("type = \"http\"\nurl = \"https://x\"\nauth = \"bearer\"\nscope = \"a\"", "go with auth = \"oauth2\""),
            ("type = \"http\"\nurl = \"https://x\"\nauth = \"oauth2\"\nclient_id = \"id\"", "write it as 'user'"),
            ("type = \"http\"\nurl = \"https://x\"\nauth = \"oauth2\"\nclient_secret = \"s\"", "holds a secret"),
            ("type = \"http\"\nurl = \"https://x\"\npassword_env = \"P\"", "not used without 'auth'"),
            ("type = \"http\"\nurl = \"https://x\"\nheaders = { X-Api-Key = \"k\" }", "looks like a secret"),
        ] {
            let e = servers(&format!("[dev.a]\n{toml}\n")).unwrap_err();
            assert!(e.contains(why), "{toml}: {e}");
        }
    }

    #[test]
    fn a_body_is_checked() {
        let take = |kind: &str, toml: &str| {
            let mut doc: DocumentMut = format!("connection = \"a\"\n{toml}").parse().unwrap();
            take_remote(kind, &mut doc).map(|r| r.unwrap().sent)
        };
        let soap = |toml: &str| take("source.xml", toml).unwrap().unwrap().soap;
        assert_eq!(take("source.json", "query = { a = 1 }"), Ok(None));
        assert_eq!(take("source.json", "body = ' {} '"), Ok(Some(Sent { body: "{}".into(), soap: None })));
        assert_eq!(soap("body = '<a/>'"), None);
        assert_eq!(soap("body = '<a/>'\nsoap = 'urn:a'"), Some("urn:a".into()));
        assert_eq!(soap(&format!("body = '<x:Envelope xmlns:x=\"{SOAP_12}\"/>'")), Some(String::new()));
        for (kind, bad, why) in [
            ("source.xml", "soap = 'a'", "goes with 'body'"),
            ("source.xml", "body = 'a=1'", "JSON or XML"),
            ("source.xml", "body = '{}'\nsoap = 'a'", "must be XML"),
            ("source.xml", "body = '<a/>'\nsoap = 'a'\nencoding = 'big5'", "leave out 'encoding'"),
            ("source.xml", "body = '<a/>'\nsoap = '${param.a}'", "SOAPAction"),
            ("source.json", "body = '{}'\npages = { param = 'p' }", "not possible with 'body'"),
            ("source.json", "body = 1", "in quotes"),
        ] {
            let e = take(kind, bad).unwrap_err();
            assert!(e.contains(why), "{bad}: {e}");
        }
    }

    #[test]
    fn pages_are_either_followed_or_counted() {
        let pages = |s: &str| parse_pages(s.parse::<DocumentMut>().unwrap().get("pages").unwrap());
        assert_eq!(pages("pages = { next = \"a/b\" }"), Ok(Pages::Next { at: vec!["a".into(), "b".into()], param: None }));
        assert_eq!(pages("pages = { param = \"page\" }"), Ok(Pages::Count { param: "page".into(), start: 1, step: 1 }));
        assert_eq!(pages("pages = { param = \"o\", start = 0, step = \"50\" }"), Ok(Pages::Count { param: "o".into(), start: 0, step: 50 }));
        for bad in ["{ }", "{ next = \"a\", start = 1 }", "{ param = \"p\", step = 0 }", "{ size = 3 }", "{ next = 3 }"] {
            assert!(pages(&format!("pages = {bad}")).is_err(), "{bad}");
        }
    }
}
