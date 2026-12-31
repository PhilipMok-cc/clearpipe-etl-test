//! REST APIs: each answer is saved as a file, which `source.file` then reads like any other.

use std::collections::HashSet;
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use ir::{FileServer, FileServerKind, HttpAuth, Pages, Sent};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, AUTHORIZATION, CONTENT_TYPE, LINK, RETRY_AFTER};
use reqwest::{redirect, Client, Response, StatusCode, Url};
use serde_json::Value;
use tokio::sync::Semaphore;
use tokio::time::Instant;

use super::token::Tokens;
use super::{Fetch, Fetched, Sending, AT_ONCE};
use crate::soap::{self, Version};

pub(super) const TRIES: u32 = 5;

/// A request with a body, ready to be sent.
struct Post {
    body: String,
    headers: HeaderMap,
    soap: bool,
}

/// A server that asks for a longer pause is better called again later.
pub(super) const LONGEST_PAUSE: u64 = 120;

pub struct Api {
    client: Client,
    base: String,
    /// Sent only to the server in `base`.
    headers: HeaderMap,
    /// For OAuth2: the secret goes there, and only the token to `base`.
    tokens: Option<Tokens>,
    calm: Calm,
}

/// Keeps many questions from being too much for a server: when it asks for a pause, all of them
/// wait, and from then on fewer are asked at once.
struct Calm {
    places: Semaphore,
    left: AtomicUsize,
    until: Mutex<Instant>,
}

impl Calm {
    fn new() -> Self {
        Self { places: Semaphore::new(AT_ONCE), left: AtomicUsize::new(AT_ONCE), until: Mutex::new(Instant::now()) }
    }

    fn until(&self) -> std::sync::MutexGuard<'_, Instant> {
        self.until.lock().unwrap_or_else(|e| e.into_inner())
    }

    async fn place(&self) -> Result<tokio::sync::SemaphorePermit<'_>> {
        let place = self.places.acquire().await?;
        loop {
            let until = *self.until();
            if until <= Instant::now() {
                return Ok(place);
            }
            tokio::time::sleep_until(until).await;
        }
    }

    fn too_many(&self, place: tokio::sync::SemaphorePermit<'_>, wait: u64) {
        let mut until = self.until();
        *until = (*until).max(Instant::now() + Duration::from_secs(wait));
        if self.left.try_update(Ordering::Relaxed, Ordering::Relaxed, |n| (n > 1).then(|| n - 1)).is_ok() {
            place.forget();
        }
    }
}

/// An answer that is not what was asked for.
struct Refused {
    status: Option<StatusCode>,
    problem: String,
    /// Seconds that the server asks to wait.
    wait: Option<u64>,
}

impl Refused {
    /// Asking again would not help.
    fn last(status: Option<StatusCode>, problem: String) -> Self {
        Self { status, problem, wait: Some(u64::MAX) }
    }
}

/// The server knows nothing at this address.
#[derive(Debug)]
struct NotThere(String);

impl std::fmt::Display for NotThere {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for NotThere {}

struct Page {
    body: Vec<u8>,
    /// The `rel="next"` address of the `Link` header.
    next: Option<Url>,
}

impl Api {
    pub fn open(server: &FileServer) -> Result<Self> {
        let FileServerKind::Http { url, auth, headers } = &server.kind else { bail!("not an HTTP connection") };
        let base = Url::parse(url).with_context(|| format!("'{url}' is not an address"))?;
        if !base.username().is_empty() || base.password().is_some() {
            bail!("the address holds a user name or password; use auth = \"basic\", 'user' and an environment variable");
        }
        if base.query().is_some() || base.fragment().is_some() {
            bail!("'url' must end before '?'; use [query] in the node");
        }
        let mut all = HeaderMap::new();
        for (k, v) in headers {
            let name: HeaderName = k.parse().with_context(|| format!("'{k}' cannot be the name of a header"))?;
            all.insert(name, v.parse().with_context(|| format!("header '{k}' has a value that cannot be sent"))?);
        }
        let mut tokens = None;
        if *auth == HttpAuth::None {
            if !["http", "https"].contains(&base.scheme()) {
                bail!("'{url}' must start with https:// or http://");
            }
        } else {
            super::check_encrypted(server, url)?;
            let secret = super::secret(server)?;
            if let HttpAuth::OAuth2 { token_url, scope } = auth {
                tokens = Some(Tokens::new(server, token_url, scope.as_deref(), secret)?);
            } else {
                let (name, value) = match auth {
                    HttpAuth::Header(h) => {
                        (h.parse().with_context(|| format!("'{h}' cannot be the name of a header"))?, secret)
                    }
                    HttpAuth::Basic => {
                        use base64::{prelude::BASE64_STANDARD, Engine};
                        let pair = format!("{}:{secret}", server.user.as_deref().unwrap_or_default());
                        (AUTHORIZATION, format!("Basic {}", BASE64_STANDARD.encode(pair)))
                    }
                    _ => (AUTHORIZATION, format!("Bearer {secret}")),
                };
                let mut value: HeaderValue =
                    value.parse().with_context(|| format!("{} has characters that cannot be sent", server.secret_env))?;
                value.set_sensitive(true);
                all.insert(name, value);
            }
        }
        let mut client = Client::builder()
            .user_agent(concat!("ClearPipe/", env!("CARGO_PKG_VERSION")))
            .connect_timeout(Duration::from_secs(15))
            .read_timeout(Duration::from_secs(120))
            // The secret must not follow to another server.
            .redirect(redirect::Policy::custom(|a| {
                let from = a.previous().last();
                match from.is_some_and(|f| same_server(f, a.url())) && a.previous().len() < 10 {
                    true => a.follow(),
                    false => {
                        let to = a.url().host_str().unwrap_or_default().to_string();
                        a.error(format!("the server sends the request on to '{to}'; use that address in the connection if it is right"))
                    }
                }
            }));
        if let Some(pem) = super::read_ca(server)? {
            for c in reqwest::Certificate::from_pem_bundle(&pem)? {
                client = client.add_root_certificate(c);
            }
        }
        Ok(Self { client: client.build()?, base: url.clone(), headers: all, tokens, calm: Calm::new() })
    }

    /// Any answer will do, except that the secret is not accepted.
    pub async fn reach(&self) -> Result<()> {
        let mut headers = self.headers.clone();
        if let Some(t) = &self.tokens {
            headers.insert(AUTHORIZATION, t.fresh(&self.client).await?);
        }
        let status = self.client.get(&self.base).headers(headers).send().await?.status();
        if [401, 403].contains(&status.as_u16()) || status.is_server_error() {
            bail!("the server answers {status}");
        }
        Ok(())
    }

    /// The headers of every request, with a token if one is needed. `refused` are the ones that the
    /// server did not take.
    async fn signed(&self, refused: Option<&HeaderMap>) -> Result<HeaderMap> {
        let mut headers = self.headers.clone();
        if let Some(t) = &self.tokens {
            headers.insert(AUTHORIZATION, t.get(&self.client, refused.and_then(|h| h.get(AUTHORIZATION))).await?);
        }
        Ok(headers)
    }

    /// What to say when the server does not let us in.
    fn check(&self) -> &'static str {
        match self.tokens {
            Some(_) => "the token is not accepted; check 'scope' and what this client may do",
            None => "check 'auth' and the secret of the connection",
        }
    }

    fn address(&self, path: &str) -> Result<Url> {
        if path.contains("://") {
            bail!("'{path}' must be the part of the address after '{}'", self.base);
        }
        let rest = path.trim_start_matches('/');
        Ok(Url::parse(&if rest.is_empty() { self.base.clone() } else { format!("{}/{rest}", self.base) })?)
    }

    /// Give one row to a service that does something with it. `number` is the same whenever the same
    /// row is sent, for services that look at `Idempotency-Key`. It is only sent again by itself when
    /// the service cannot have seen it, or says that it was too busy to take it.
    pub async fn send(&self, path: &str, sent: &Sent, number: &str) -> Result<Sending> {
        let url = self.address(path)?;
        let mut post = Post::of(sent)?;
        post.headers.insert("idempotency-key", number.parse()?);
        let at = |m: String| format!("{}: {m}", shown(&url));
        let mut pause = 1;
        for left in (0..TRIES).rev() {
            let request = |signed: &HeaderMap| self.client.post(url.clone()).headers(post.headers.clone()).body(post.body.clone()).headers(signed.clone());
            let mut signed = self.signed(None).await?;
            let mut answer = request(&signed).send().await;
            // The token may have been taken back. Who is not let in has given nothing, so the row can go again.
            if self.tokens.is_some() && answer.as_ref().is_ok_and(|a| a.status() == StatusCode::UNAUTHORIZED && a.url() == &url) {
                signed = self.signed(Some(&signed)).await?;
                answer = request(&signed).send().await;
            }
            let (problem, wait) = match answer {
                Err(e) if super::is_bad_certificate(&e) => return Ok(Sending::NotAccepted(at(super::BAD_CERTIFICATE.to_string()))),
                Err(e) if e.is_builder() => return Err(e.without_url().into()),
                Err(e) if e.is_connect() => (format!("{:#}", anyhow::Error::from(e.without_url())), None),
                Err(e) => return Ok(Sending::Unknown(at(format!("{:#}", anyhow::Error::from(e.without_url()))))),
                Ok(answer) => {
                    let (status, moved) = (answer.status(), answer.url() != &url);
                    let wait = answer.headers().get(RETRY_AFTER).and_then(|v| v.to_str().ok()).and_then(|v| v.trim().parse().ok());
                    let kind = answer.headers().get(CONTENT_TYPE).and_then(|v| v.to_str().ok()).map(String::from);
                    let body = answer.bytes().await;
                    if moved {
                        return Ok(Sending::Unknown(at("the service sends the request on to another address; use that address if it is right".to_string())));
                    }
                    // The status has come, so what is missing of the text changes nothing, except in
                    // SOAP, where the text can say that it went wrong.
                    if status.is_success() && !post.soap {
                        return Ok(Sending::Arrived);
                    }
                    let body = match body {
                        Ok(b) => without_secrets(&b, &signed),
                        Err(e) if status.is_success() => return Ok(Sending::Unknown(at(format!("{:#}", anyhow::Error::from(e.without_url()))))),
                        Err(_) => Default::default(),
                    };
                    if post.soap && !(status.is_success() && body.is_empty()) {
                        match take_out(&body, kind.as_deref()) {
                            Err(m) if m.starts_with("SOAP_FAULT") => return Ok(if our_fault(&m) { Sending::Refused(at(m)) } else { Sending::Unknown(at(m)) }),
                            // An envelope without content is how some services say yes.
                            Err(m) if status.is_success() && m != EMPTY_ENVELOPE => return Ok(Sending::Unknown(at(m))),
                            _ => {}
                        }
                    }
                    if status.is_success() {
                        return Ok(Sending::Arrived);
                    }
                    let problem = at(format!("the server answers {status}: {}", start_of(&body)));
                    match status.as_u16() {
                        429 => (problem, wait),
                        // Without a time to wait it may come from something in between, which has
                        // passed the row on already.
                        503 if wait.is_some() => (problem, wait),
                        400 | 413 | 422 => return Ok(Sending::Refused(problem)),
                        401 | 403 => return Ok(Sending::NotAccepted(format!("{problem} ({})", self.check()))),
                        404 | 405 | 406 | 410 | 415 => return Ok(Sending::NotAccepted(problem)),
                        _ => return Ok(Sending::Unknown(problem)),
                    }
                }
            };
            let wait = wait.unwrap_or(pause);
            if left == 0 || wait > LONGEST_PAUSE {
                return Ok(Sending::NotSent(problem));
            }
            tokio::time::sleep(Duration::from_secs(wait)).await;
            pause *= 2;
        }
        unreachable!("the last try returns")
    }

    pub async fn fetch(&self, what: &Fetch<'_>, dir: &Path) -> Result<Fetched> {
        if what.done_file {
            bail!("preflight.require_done_file is not possible with a REST API");
        }
        let rest = what.path.trim_start_matches('/');
        let mut start = self.address(what.path)?;
        if !what.query.is_empty() {
            start.query_pairs_mut().extend_pairs(what.query);
        }
        if what.pages.is_some() && what.rows.is_none() {
            bail!("'pages' needs format = \"json\"");
        }
        let mut out = Fetched::default();
        let save = |body: &[u8], n: usize| -> Result<_> {
            let packed = if rest.ends_with(".gz") { ".gz" } else { "" };
            let to = dir.join(format!("page-{n:06}.{}{packed}", what.extension));
            fs::write(&to, body)?;
            Ok(to)
        };

        if let Some(sent) = what.sent {
            let page = self.ask(&start, Some(&Post::of(sent)?), what.each).await?;
            if page.next.is_some() {
                bail!("the answer has more pages, and with 'body' only one can be read");
            }
            out.files.push(save(&page.body, 1)?);
            return Ok(out);
        }
        let mut seen = HashSet::new();
        let mut before = Vec::new();
        let mut count = match what.pages {
            Some(Pages::Count { param, start: first, .. }) => {
                set_param(&mut start, param, &first.to_string());
                *first
            }
            _ => 0,
        };
        let mut at = start.clone();
        for n in 1.. {
            if !seen.insert(at.clone()) {
                bail!("ENDLESS_PAGES: page {n} has the address of an earlier page, {}", shown(&at));
            }
            let page = match self.ask(&at, None, what.each).await {
                Err(e) if what.each && n == 1 && e.is::<NotThere>() => {
                    out.missing = true;
                    return Ok(out);
                }
                page => page?,
            };
            let Some(pages) = what.pages else {
                out.files.push(save(&page.body, n)?);
                match page.next {
                    Some(next) => at = self.same(next)?,
                    None => break,
                }
                continue;
            };
            let answer: Value = serde_json::from_slice(&page.body)
                .with_context(|| format!("page {n} is not JSON: {}", start_of(&page.body)))?;
            let rows = count_rows(&answer, what.rows.unwrap_or_default());
            // The first page is always read, so that a wrong 'rows' is noticed.
            if rows > 0 || n == 1 {
                out.files.push(save(&page.body, n)?);
            }
            match pages {
                Pages::Count { param, step, .. } => {
                    if rows == 0 {
                        break;
                    }
                    if page.body == before {
                        bail!(
                            "SAME_PAGE_AGAIN: with {param}={count} the server gives the same answer as before; it may \
                             not know '{param}'"
                        );
                    }
                    count += step;
                    set_param(&mut at, param, &count.to_string());
                }
                Pages::Next { at: place, param } => {
                    let Some(next) = value_at(&answer, place) else {
                        if n == 1 {
                            let place = place.join("/");
                            out.notes.push(format!("the answer has nothing at '{place}', so only one page was read; check pages.next"));
                        }
                        break;
                    };
                    let next = match next {
                        Value::String(s) if !s.is_empty() => s.clone(),
                        Value::Number(x) => x.to_string(),
                        Value::Null | Value::Bool(false) | Value::String(_) => break,
                        other => bail!("pages.next leads to {other}, which is not an address or a value"),
                    };
                    match param {
                        Some(p) => set_param(&mut at, p, &next),
                        None => at = self.same(at.join(&next).with_context(|| format!("'{next}' is not an address"))?)?,
                    }
                }
            }
            before = page.body;
        }
        Ok(out)
    }

    /// An address from an answer, if it is on the server that may know the secret.
    fn same(&self, next: Url) -> Result<Url> {
        match same_server(&Url::parse(&self.base)?, &next) {
            true => Ok(next),
            false => bail!("the next page is on another server, '{}'", next.origin().ascii_serialization()),
        }
    }

    /// A GET is tried again after every passing problem. A POST is only sent again when the server
    /// cannot have worked on it yet, because it may do more than answer; but not when it is one of
    /// many questions (`each`), which are for asking only.
    async fn ask(&self, url: &Url, post: Option<&Post>, each: bool) -> Result<Page> {
        let again = post.is_none() || each;
        let mut pause = 1;
        for left in (0..TRIES).rev() {
            let place = if each { Some(self.calm.place().await?) } else { None };
            let mut signed = self.signed(None).await?;
            let mut answer = self.try_ask(url, post, again, &signed).await;
            if self.tokens.is_some() && matches!(&answer, Ok(Err(r)) if r.status == Some(StatusCode::UNAUTHORIZED)) {
                signed = self.signed(Some(&signed)).await?;
                answer = self.try_ask(url, post, again, &signed).await;
            }
            let (problem, wait) = match answer {
                Ok(Ok(page)) => return Ok(page),
                Ok(Err(r)) if r.status == Some(StatusCode::NOT_FOUND) && post.is_none() => {
                    return Err(NotThere(format!("{}: {}", shown(url), r.problem)).into());
                }
                Ok(Err(r)) => {
                    if let (Some(p), Some(429 | 503)) = (place, r.status.map(|s| s.as_u16())) {
                        self.calm.too_many(p, r.wait.unwrap_or(pause).min(LONGEST_PAUSE));
                    }
                    (r.problem, r.wait)
                }
                // Neither a wrong certificate nor a redirect gets better by asking again.
                Err(e) if super::is_bad_certificate(&e) => {
                    return Err(e.without_url()).context(super::BAD_CERTIFICATE).context(shown(url));
                }
                Err(e) if e.is_redirect() || e.is_builder() || left == 0 || (!again && !e.is_connect()) => return Err(e.without_url()).context(shown(url)),
                Err(e) => (format!("{:#}", anyhow::Error::from(e.without_url())), None),
            };
            let wait = wait.unwrap_or(pause);
            if left == 0 || wait > LONGEST_PAUSE {
                bail!("{}: {problem}", shown(url));
            }
            tokio::time::sleep(Duration::from_secs(wait)).await;
            pause *= 2;
        }
        unreachable!("the last try returns")
    }

    async fn try_ask(&self, url: &Url, post: Option<&Post>, again: bool, signed: &HeaderMap) -> reqwest::Result<Result<Page, Refused>> {
        let request = match post {
            None => self.client.get(url.clone()),
            Some(p) => self.client.post(url.clone()).headers(p.headers.clone()).body(p.body.clone()),
        };
        let answer = request.headers(signed.clone()).send().await?;
        let status = answer.status();
        if post.is_some() && answer.url() != url {
            // The body may have been left behind on the way.
            let to = shown(answer.url());
            return Ok(Err(Refused::last(None, format!("the server sends the request on to {to}; use that address if it is right"))));
        }
        let kind = answer.headers().get(CONTENT_TYPE).and_then(|v| v.to_str().ok()).map(String::from);
        let of_soap = post.is_some_and(|p| p.soap);
        if status.is_success() {
            let next = next_link(&answer);
            let body = answer.bytes().await?.to_vec();
            return Ok(match of_soap {
                false => Ok(Page { body, next }),
                true => take_out(&body, kind.as_deref()).map_err(|_| take_out(&without_secrets(&body, signed), kind.as_deref()).err().unwrap_or_default()).map(|body| Page { body, next }).map_err(|m| Refused::last(None, m)),
            });
        }
        let wait = answer.headers().get(RETRY_AFTER).and_then(|v| v.to_str().ok()).and_then(|v| v.trim().parse().ok());
        let passing = match again {
            true => matches!(status.as_u16(), 429 | 500 | 502 | 503 | 504),
            false => matches!(status.as_u16(), 429 | 503),
        };
        let body = without_secrets(&answer.bytes().await.unwrap_or_default(), signed);
        if of_soap {
            if let Some(m) = take_out(&body, kind.as_deref()).err().filter(|m| m.starts_with("SOAP_FAULT")) {
                return Ok(Err(Refused::last(Some(status), m)));
            }
        }
        let hint = match status {
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => format!(" ({})", self.check()),
            _ => String::new(),
        };
        let problem = format!("the server answers {status}{hint}: {}", start_of(&body));
        Ok(Err(if passing { Refused { status: Some(status), problem, wait } } else { Refused::last(Some(status), problem) }))
    }
}

impl Post {
    fn of(sent: &Sent) -> Result<Self> {
        let mut headers = HeaderMap::new();
        let Some(action) = &sent.soap else {
            let kind = if sent.body.starts_with('<') { "application/xml;charset=utf-8" } else { "application/json" };
            headers.insert(CONTENT_TYPE, HeaderValue::from_static(kind));
            return Ok(Self { body: sent.body.clone(), headers, soap: false });
        };
        // A whole envelope is sent as it is.
        let given = soap::open(&sent.body).map_err(|m| anyhow::anyhow!("'body' cannot be sent: {m}"))?.soap;
        let version = given.unwrap_or(Version::V11);
        let kind = match version {
            Version::V12 if !action.is_empty() => format!("{};action=\"{action}\"", version.content_type()),
            _ => version.content_type().to_string(),
        };
        headers.insert(CONTENT_TYPE, kind.parse().context("'soap' has characters that cannot be sent")?);
        if version == Version::V11 {
            headers.insert("soapaction", format!("\"{action}\"").parse().context("'soap' has characters that cannot be sent")?);
        }
        let body = match given {
            Some(_) => sent.body.clone(),
            None => soap::wrap(version, soap::without_declaration(&sent.body)),
        };
        Ok(Self { body, headers, soap: true })
    }
}

const EMPTY_ENVELOPE: &str = "NOT_SOAP: the envelope of the answer is empty";

/// Whether a fault says that the message is wrong, so that the service did nothing with it. Any other
/// fault may have come after some of the work was done.
fn our_fault(fault: &str) -> bool {
    let code = fault.splitn(4, ": ").nth(2).unwrap_or_default();
    let code = code.rsplit(':').next().unwrap_or_default();
    ["Client", "Sender"].iter().any(|c| code == *c || code.strip_prefix(c).is_some_and(|r| r.starts_with('.')))
}

/// What a SOAP answer holds, as a document of its own.
fn take_out(body: &[u8], content_type: Option<&str>) -> Result<Vec<u8>, String> {
    let not = |m: &str| format!("NOT_SOAP: the answer cannot be read as SOAP ({m}): {}", start_of(body));
    let text = soap::decode(body, content_type).map_err(|m| not(&m))?;
    let document = soap::open(&text).map_err(|m| not(&m))?;
    if document.soap.is_none() {
        return Err(not("there is no envelope"));
    }
    let Some((content, _)) = document.content else { return Err(EMPTY_ENVELOPE.to_string()) };
    match soap::fault(content).map_err(|m| not(&m))? {
        Some(said) => Err(format!("SOAP_FAULT: the service refuses the request: {said}")),
        None => Ok(content.as_bytes().to_vec()),
    }
}

fn same_server(a: &Url, b: &Url) -> bool {
    a.origin() == b.origin()
}

/// An answer without what the request was signed with; some servers repeat the request in their
/// error messages.
fn without_secrets(body: &[u8], signed: &HeaderMap) -> Vec<u8> {
    let secrets = signed.values().filter(|v| v.is_sensitive()).filter_map(|v| v.to_str().ok());
    hide(body, secrets.map(|s| s.split_once(' ').map_or(s, |(_, s)| s)))
}

pub(super) fn hide<'s>(text: &[u8], secrets: impl IntoIterator<Item = &'s str>) -> Vec<u8> {
    let mut out = text.to_vec();
    // A shorter one could be part of any word.
    for s in secrets.into_iter().filter(|s| s.len() >= 6) {
        let mut from = 0;
        while let Some(at) = out[from..].windows(s.len()).position(|w| w == s.as_bytes()) {
            out.splice(from + at..from + at + s.len(), *b"***");
            from += at + 3;
        }
    }
    out
}

/// Without the query, which may hold personal data.
pub(super) fn shown(url: &Url) -> String {
    let mut u = url.clone();
    if u.query().is_some() {
        u.set_query(Some("…"));
    }
    u.to_string().replace("%E2%80%A6", "…")
}

fn start_of(body: &[u8]) -> String {
    let text = String::from_utf8_lossy(&body[..body.len().min(1200)]);
    text.split_whitespace().collect::<Vec<_>>().join(" ").chars().take(300).collect()
}

fn set_param(url: &mut Url, name: &str, value: &str) {
    let others: Vec<(String, String)> =
        url.query_pairs().filter(|(k, _)| k != name).map(|(k, v)| (k.into_owned(), v.into_owned())).collect();
    url.query_pairs_mut().clear().extend_pairs(others).append_pair(name, value);
}

fn next_link(answer: &Response) -> Option<Url> {
    for v in answer.headers().get_all(LINK) {
        for link in v.to_str().ok()?.split(",") {
            let (address, about) = link.split_once('>')?;
            let next = about.split(';').any(|p| {
                let p = p.trim().to_ascii_lowercase();
                p.strip_prefix("rel=").is_some_and(|r| r.trim_matches('"').split(' ').any(|r| r == "next"))
            });
            if next {
                return answer.url().join(address.trim().trim_start_matches('<')).ok();
            }
        }
    }
    None
}

fn value_at<'v>(v: &'v Value, names: &[String]) -> Option<&'v Value> {
    names.iter().try_fold(v, |v, n| v.get(n))
}

/// Lists are followed by themselves, as in the reader of JSON files.
fn count_rows(v: &Value, names: &[String]) -> usize {
    match (v, names) {
        (Value::Array(list), _) => list.iter().map(|x| count_rows(x, names)).sum(),
        (Value::Null, _) => 0,
        (_, []) => 1,
        (Value::Object(o), [n, rest @ ..]) => o.get(n).map_or(0, |x| count_rows(x, rest)),
        _ => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_are_counted_through_lists() {
        let v: Value = serde_json::from_str(r#"{"d":[{"i":[1,2]},{"i":[]},{"i":[3]}],"n":null}"#).unwrap();
        let count = |p: &str| count_rows(&v, &p.split('/').map(String::from).collect::<Vec<_>>());
        assert_eq!((count("d/i"), count("d"), count("n"), count("x")), (3, 3, 0, 0));
    }

    #[test]
    fn whose_fault_it_is() {
        let fault = |s: &str| our_fault(&format!("SOAP_FAULT: the service refuses the request: {s}"));
        assert!(fault("soap:Client: no such account") && fault("Sender: x") && fault("s:Client.Authentication: x"));
        assert!(!fault("soap:Server: Client: down") && !fault("the fault says nothing about its cause"));
    }

    #[test]
    fn a_parameter_is_replaced_not_repeated() {
        let mut u = Url::parse("https://x/a?page=1&q=a%26b").unwrap();
        set_param(&mut u, "page", "2");
        assert_eq!(u.as_str(), "https://x/a?q=a%26b&page=2");
        assert_eq!(shown(&u), "https://x/a?…");
    }
}
