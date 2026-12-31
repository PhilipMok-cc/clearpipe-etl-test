//! OAuth2 for programs (client credentials): the client ID and the secret of a connection buy a
//! token, which goes with every request until it runs out.
//!
//! Tokens are only in memory. Everything in this program that uses the same connection shares one,
//! because a service opens its connection again for every call.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use base64::{prelude::BASE64_STANDARD, Engine};
use ir::FileServer;
use reqwest::header::{HeaderValue, ACCEPT, AUTHORIZATION, CONTENT_TYPE, RETRY_AFTER};
use reqwest::{Client, Url};
use serde_json::Value;
use tokio::time::Instant;

use super::http::{hide, shown, LONGEST_PAUSE, TRIES};

/// A token is not used in the last moments of its life, because the request takes time as well.
const MARGIN: Duration = Duration::from_secs(60);

/// Whose token it is. With another secret or scope it is another token.
#[derive(Clone, PartialEq, Eq, Hash)]
struct Who {
    url: String,
    id: String,
    secret: String,
    scope: Option<String>,
}

#[derive(Default)]
struct Slot {
    /// `Authorization`, and until when it is good if the server says so.
    token: Option<(HeaderValue, Option<Instant>)>,
    /// How the server takes the ID and the secret, once that is known.
    way: Option<Way>,
}

/// The two ways of the standard. Servers have to know the first, but some only know the second.
#[derive(Clone, Copy, PartialEq)]
enum Way {
    Header,
    Body,
}

static SLOTS: LazyLock<Mutex<HashMap<Who, Arc<tokio::sync::Mutex<Slot>>>>> = LazyLock::new(Default::default);

pub(super) struct Tokens {
    who: Who,
    url: Url,
    slot: Arc<tokio::sync::Mutex<Slot>>,
}

/// Why there is no token.
struct No {
    problem: String,
    /// Asking again may help, after so many seconds if the server says so.
    passing: Option<Option<u64>>,
    /// The other way to send the secret may work.
    other_way: bool,
    /// The server knows the way, but not this ID and secret.
    wrong_client: bool,
}

fn form(pairs: &[(&str, &str)]) -> String {
    let coded = Url::parse_with_params("form:", pairs).expect("the address is fixed");
    coded.query().unwrap_or_default().to_string()
}

impl Tokens {
    pub fn new(server: &FileServer, url: &str, scope: Option<&str>, secret: String) -> Result<Self> {
        super::check_encrypted(server, url)?;
        let at = Url::parse(url).with_context(|| format!("'{url}' is not an address"))?;
        if !at.username().is_empty() || at.password().is_some() {
            bail!("'token_url' holds a user name or password; use 'user' and an environment variable");
        }
        let who = Who { url: url.to_string(), id: server.user.clone().unwrap_or_default(), secret, scope: scope.map(String::from) };
        let slot = SLOTS.lock().unwrap_or_else(PoisonError::into_inner).entry(who.clone()).or_default().clone();
        Ok(Self { who, url: at, slot })
    }

    /// The token to use now. `refused` is one that the server no longer takes. Requests that need a
    /// new one at the same time wait for each other and ask for it once.
    pub async fn get(&self, client: &Client, refused: Option<&HeaderValue>) -> Result<HeaderValue> {
        let mut slot = self.slot.lock().await;
        if let Some((token, until)) = &slot.token {
            if Some(token) != refused && until.is_none_or(|u| Instant::now() < u) {
                return Ok(token.clone());
            }
        }
        self.renew(client, &mut slot).await
    }

    /// A new token even when there is a good one, to see whether the secret still works.
    pub async fn fresh(&self, client: &Client) -> Result<HeaderValue> {
        self.renew(client, &mut *self.slot.lock().await).await
    }

    async fn renew(&self, client: &Client, slot: &mut Slot) -> Result<HeaderValue> {
        slot.token = None;
        let asked = Instant::now();
        let mut pause = 1;
        for left in (0..TRIES).rev() {
            let no = match self.ask(client, slot).await {
                Ok((token, life)) => {
                    let until = life.and_then(|l| asked.checked_add(l - MARGIN.min(l / 2)));
                    slot.token = Some((token.clone(), until));
                    return Ok(token);
                }
                Err(no) => no,
            };
            let wait = no.passing.map(|w| w.unwrap_or(pause));
            match wait.filter(|w| left > 0 && *w <= LONGEST_PAUSE) {
                Some(w) => tokio::time::sleep(Duration::from_secs(w)).await,
                // It may work later by itself, or only after somebody has changed something.
                None if no.passing.is_some() => bail!("NO_TOKEN: {} gives no token now: {}", shown(&self.url), no.problem),
                None => bail!("TOKEN_REFUSED: {} gives no token: {}", shown(&self.url), no.problem),
            }
            pause *= 2;
        }
        unreachable!("the last try returns")
    }

    async fn ask(&self, client: &Client, slot: &mut Slot) -> Result<(HeaderValue, Option<Duration>), No> {
        if let Some(way) = slot.way {
            return self.ask_in(client, way).await;
        }
        let (way, got) = match self.ask_in(client, Way::Header).await {
            Err(first) if first.other_way => match self.ask_in(client, Way::Body).await {
                // Of two refusals, the one about the secret is about what the person can change.
                Err(second) if first.wrong_client && !second.wrong_client && second.passing.is_none() => return Err(first),
                second => (Way::Body, second),
            },
            first => (Way::Header, first),
        };
        if got.is_ok() {
            slot.way = Some(way);
        }
        got
    }

    async fn ask_in(&self, client: &Client, way: Way) -> Result<(HeaderValue, Option<Duration>), No> {
        let last = |problem: String| No { problem, passing: None, other_way: false, wrong_client: false };
        let Who { id, secret, scope, .. } = &self.who;
        let mut sent = vec![("grant_type", "client_credentials")];
        sent.extend(scope.as_deref().map(|s| ("scope", s)));
        let mut request = client.post(self.url.clone()).header(ACCEPT, "application/json").header(CONTENT_TYPE, "application/x-www-form-urlencoded");
        match way {
            Way::Header => {
                // The standard wants both coded as in a form.
                let coded = |s: &str| form(&[("", s)]).split_off(1);
                let pair = BASE64_STANDARD.encode(format!("{}:{}", coded(id), coded(secret)));
                let mut value = HeaderValue::from_str(&format!("Basic {pair}")).map_err(|e| last(e.to_string()))?;
                value.set_sensitive(true);
                request = request.header(AUTHORIZATION, value);
            }
            Way::Body => {
                sent.extend([("client_id", id.as_str()), ("client_secret", secret)]);
            }
        }
        let answer = match request.body(form(&sent)).send().await {
            Ok(a) => a,
            Err(e) if super::is_bad_certificate(&e) => return Err(last(super::BAD_CERTIFICATE.to_string())),
            Err(e) => {
                let passing = (!e.is_redirect() && !e.is_builder()).then_some(None);
                return Err(No { passing, ..last(format!("{:#}", anyhow::Error::from(e.without_url()))) });
            }
        };
        if answer.url() != &self.url {
            return Err(last(format!("the server sends the request on to {}; use that address if it is right", shown(answer.url()))));
        }
        let status = answer.status();
        let wait = answer.headers().get(RETRY_AFTER).and_then(|v| v.to_str().ok()).and_then(|v| v.trim().parse().ok());
        let body = match answer.bytes().await {
            Ok(b) => b,
            Err(e) => return Err(No { passing: Some(None), ..last(format!("{:#}", anyhow::Error::from(e.without_url()))) }),
        };
        let said: Option<Value> = serde_json::from_slice(&body).ok();
        let word = |k: &str| said.as_ref().and_then(|v| v.get(k)).and_then(Value::as_str).filter(|s| !s.is_empty());
        if status.is_success() {
            // What it says instead may hold a secret, so it is not repeated.
            let Some(token) = word("access_token") else {
                return Err(last("the answer has no 'access_token'; check 'token_url'".to_string()));
            };
            let mut token = HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| last("the token has characters that cannot be sent".to_string()))?;
            token.set_sensitive(true);
            // Some servers write the number as text.
            let life = said.as_ref().and_then(|v| v.get("expires_in")).and_then(|v| v.as_u64().or_else(|| v.as_str()?.trim().parse().ok()));
            return Ok((token, life.map(Duration::from_secs)));
        }
        let error = word("error").unwrap_or_default();
        let why = [error, word("error_description").unwrap_or_default()].iter().filter(|s| !s.is_empty()).copied().collect::<Vec<_>>().join(": ");
        let why = String::from_utf8_lossy(&hide(why.as_bytes(), [secret.as_str()])).split_whitespace().collect::<Vec<_>>().join(" ");
        let why = if why.is_empty() { "it does not say why".to_string() } else { why.chars().take(300).collect() };
        let refused = matches!(status.as_u16(), 400 | 401 | 403);
        let hint = if refused { " (check 'user', the secret and 'scope' of the connection)" } else { "" };
        Err(No {
            problem: format!("the server answers {status}{hint}: {why}"),
            passing: matches!(status.as_u16(), 429 | 500 | 502 | 503 | 504).then_some(wait),
            other_way: refused && error != "invalid_scope",
            wrong_client: error == "invalid_client",
        })
    }
}
