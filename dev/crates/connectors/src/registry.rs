//! Schema Registry: which schema a message was written with, and which one a topic wants.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use ir::KafkaServer;
use reqwest::{redirect, Certificate, Client, Identity, StatusCode};
use serde_json::Value;

use crate::avro::Codec;

/// How often it asks whether a topic has a newer schema.
const ASK_AGAIN: Duration = Duration::from_secs(300);
const LIMIT: Duration = Duration::from_secs(10);

/// What a schema describes.
#[derive(Debug)]
pub enum Content {
    Avro(Codec),
    /// JSON with a schema; only the number in front makes it different.
    Json,
    /// Why messages with this schema can be neither read nor written.
    Unusable(String),
}

/// A message that names its schema: a zero, the number in four bytes, and the content. JSON never
/// starts like that.
pub fn numbered(message: &[u8]) -> Option<(i32, &[u8])> {
    let (n, content) = message.strip_prefix(&[0])?.split_first_chunk()?;
    Some((i32::from_be_bytes(*n), content))
}

/// Put the number in front.
pub fn with_number(n: i32, content: &[u8]) -> Vec<u8> {
    [&[0], n.to_be_bytes().as_slice(), content].concat()
}

/// The number of a schema and what it says.
pub type Numbered = (i32, Arc<Content>);

pub struct Registry {
    name: String,
    urls: Vec<String>,
    user: Option<(String, String)>,
    client: Client,
    zone: String,
    by_number: HashMap<i32, Arc<Content>>,
    by_topic: HashMap<String, (Instant, Option<Numbered>)>,
}

impl Registry {
    /// `zone` is the time zone of times without one.
    pub fn new(s: &KafkaServer, zone: &str) -> Result<Option<Self>> {
        let Some(r) = &s.registry else { return Ok(None) };
        let user = match &r.user {
            None => None,
            Some(u) => {
                let password = std::env::var(&r.password_env).ok().filter(|p| !p.is_empty());
                let password = password.with_context(|| {
                    format!("connection '{}' needs the password of its registry in the environment variable {}", s.name, r.password_env)
                })?;
                Some((u.clone(), password))
            }
        };
        let read = |f: &String| std::fs::read(f).with_context(|| format!("connection '{}': cannot read '{f}'", s.name));
        // An answer from elsewhere would be somebody else's schema.
        let mut client = Client::builder().timeout(LIMIT).redirect(redirect::Policy::none());
        if let Some(f) = &s.ca_file {
            for c in Certificate::from_pem_bundle(&read(f)?)? {
                client = client.add_root_certificate(c);
            }
        }
        if let Some((cert, key)) = &s.certificate {
            let mut pem = read(key)?;
            pem.push(b'\n');
            pem.extend(read(cert)?);
            client = client.identity(Identity::from_pem(&pem).with_context(|| format!("connection '{}': cert_file and key_file", s.name))?);
        }
        Ok(Some(Self {
            name: s.name.clone(),
            urls: r.urls.clone(),
            user,
            client: client.build()?,
            zone: zone.to_string(),
            by_number: HashMap::new(),
            by_topic: HashMap::new(),
        }))
    }

    /// The schema with this number; `None` when there is none.
    pub async fn number(&mut self, n: i32) -> Result<Option<Arc<Content>>> {
        if let Some(c) = self.by_number.get(&n) {
            return Ok(Some(c.clone()));
        }
        let Some(v) = self.get(&format!("schemas/ids/{n}")).await? else { return Ok(None) };
        let c = Arc::new(self.content(&v).await.with_context(|| format!("schema {n}"))?);
        self.by_number.insert(n, c.clone());
        Ok(Some(c))
    }

    /// Whether this number, asked for before, is an Avro schema.
    pub fn is_avro(&self, n: i32) -> bool {
        self.by_number.get(&n).is_some_and(|c| matches!(**c, Content::Avro(_)))
    }

    /// The newest schema of a subject, such as `txn.checked-value`; `None` when it has none.
    pub async fn newest(&mut self, subject: &str) -> Result<Option<Numbered>> {
        let known = self.by_topic.get(subject);
        if let Some((_, one)) = known.filter(|(at, _)| at.elapsed() < ASK_AGAIN) {
            return Ok(one.clone());
        }
        let known = known.map(|(_, one)| one.clone());
        let one = match self.ask_newest(subject).await {
            Ok(one) => one,
            // What was right five minutes ago does until the registry answers again.
            Err(e) => known.ok_or(e)?,
        };
        self.by_topic.insert(subject.to_string(), (Instant::now(), one.clone()));
        Ok(one)
    }

    async fn ask_newest(&mut self, subject: &str) -> Result<Option<Numbered>> {
        let Some(v) = self.get(&format!("subjects/{subject}/versions/latest")).await? else { return Ok(None) };
        let n = v["id"].as_i64().and_then(|n| i32::try_from(n).ok());
        let n = n.with_context(|| format!("connection '{}': the registry's answer has no id", self.name))?;
        if let Some(c) = self.by_number.get(&n) {
            return Ok(Some((n, c.clone())));
        }
        let c = Arc::new(self.content(&v).await.with_context(|| format!("schema of '{subject}'"))?);
        self.by_number.insert(n, c.clone());
        Ok(Some((n, c)))
    }

    async fn content(&self, v: &Value) -> Result<Content> {
        match v["schemaType"].as_str().unwrap_or("AVRO") {
            "AVRO" => {}
            "JSON" => return Ok(Content::Json),
            other => return Ok(Content::Unusable(format!("messages of type {other} are not supported; use Avro or JSON"))),
        }
        let mut others = Vec::new();
        let mut seen = HashSet::new();
        let mut todo = references(v);
        while let Some((subject, version)) = todo.pop() {
            if !seen.insert((subject.clone(), version)) {
                continue;
            }
            let v = self.get(&format!("subjects/{subject}/versions/{version}")).await?;
            let v = v.with_context(|| format!("the registry has no version {version} of '{subject}'"))?;
            todo.extend(references(&v));
            others.push(text(&v)?);
        }
        Ok(Codec::new(&text(v)?, &others, &self.zone).map_or_else(|e| Content::Unusable(format!("{e:#}")), Content::Avro))
    }

    /// `None` for what does not exist.
    async fn get(&self, path: &str) -> Result<Option<Value>> {
        let mut last = None;
        for url in &self.urls {
            let mut r = self.client.get(format!("{url}/{path}"));
            if let Some((user, password)) = &self.user {
                r = r.basic_auth(user, Some(password));
            }
            let answer = match r.send().await {
                Ok(a) => a,
                Err(e) => {
                    last = Some(anyhow::Error::from(e));
                    continue;
                }
            };
            let status = answer.status();
            let body = answer.bytes().await.unwrap_or_default();
            let value: Option<Value> = serde_json::from_slice(&body).ok();
            match status {
                StatusCode::OK => return value.map(Some).with_context(|| format!("connection '{}': {url} is not a schema registry", self.name)),
                // The registry has numbers of its own for these; another server that is asked by
                // mistake has not.
                StatusCode::NOT_FOUND if value.as_ref().is_some_and(|v| v["error_code"].as_i64().is_some_and(|n| n > 40400)) => return Ok(None),
                StatusCode::NOT_FOUND => bail!("connection '{}': {url} is not a schema registry", self.name),
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
                    bail!("connection '{}': the registry refuses {path} ({status}); check registry_user and its password", self.name)
                }
                _ => last = Some(anyhow::anyhow!("{status}")),
            }
        }
        let last = last.unwrap_or_else(|| anyhow::anyhow!("no address"));
        Err(last.context(format!("connection '{}': the registry does not answer", self.name)))
    }
}

fn text(v: &Value) -> Result<String> {
    Ok(v["schema"].as_str().context("the registry's answer has no schema")?.to_string())
}

fn references(v: &Value) -> Vec<(String, i64)> {
    let all = v["references"].as_array().into_iter().flatten();
    all.filter_map(|r| Some((r["subject"].as_str()?.to_string(), r["version"].as_i64()?))).collect()
}
