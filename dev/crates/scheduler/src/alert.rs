//! Telling people that a schedule needs them, by mail or in a chat channel.

use std::time::Duration;

use anyhow::{bail, Context, Result};
use lettre::message::{header::ContentType, Mailbox};
use lettre::transport::smtp::authentication::Credentials;
use lettre::transport::smtp::client::{Tls, TlsParameters};
use lettre::{Message, SmtpTransport, Transport};
use serde_json::{json, Value};

use crate::project::secret_env;
use crate::runner;

/// The environment variable with the password of `user`.
pub const MAIL_PASSWORD: &str = "MAIL_PASSWORD";

/// `[mail]` in `clearpipe.toml`.
#[derive(Debug, Clone)]
pub struct Mail {
    pub host: String,
    pub port: u16,
    pub user: Option<String>,
    pub from: String,
}

impl Mail {
    pub fn read(doc: &toml_edit::DocumentMut) -> Result<Option<Self>> {
        let Some(item) = doc.get("mail") else { return Ok(None) };
        let t = item.as_table_like().context("clearpipe.toml: mail must be a [mail] section")?;
        let known = ["server", "from", "user"];
        if let Some((k, _)) = t.iter().find(|(k, _)| !known.contains(k)) {
            bail!("clearpipe.toml [mail]: unknown setting “{k}”; it can be {}. The password goes in the environment variable {MAIL_PASSWORD}", known.join(", "));
        }
        let text = |k: &str| t.get(k).and_then(|v| v.as_str()).map(str::trim).filter(|v| !v.is_empty());
        let server = text("server").context("clearpipe.toml [mail]: server is missing, e.g. \"smtp.example.com:587\"")?;
        let (host, port) = server.rsplit_once(':').unwrap_or((server, "587"));
        let from = text("from").context("clearpipe.toml [mail]: from is missing, e.g. \"clearpipe@example.com\"")?;
        from.parse::<Mailbox>().ok().with_context(|| format!("clearpipe.toml [mail]: from “{from}” is not a mail address"))?;
        Ok(Some(Self {
            host: host.to_string(),
            port: port.parse().ok().with_context(|| format!("clearpipe.toml [mail]: the port of server “{server}” is wrong"))?,
            user: text("user").map(String::from),
            from: from.to_string(),
        }))
    }
}

/// Can `target` be used as an address at all? With an `@` it is a mail address, otherwise the name
/// of a channel whose web address is kept in an environment variable.
pub fn is_target(target: &str) -> bool {
    if target.contains('@') { target.parse::<lettre::Address>().is_ok() } else { crate::def::is_id(target) }
}

/// What still has to be set up before a message can reach `target`.
pub fn problem(mail: Option<&Mail>, target: &str) -> Option<String> {
    if !target.contains('@') {
        let name = secret_env(target);
        return match std::env::var(&name) {
            Err(_) => Some(format!("The channel “{target}” has no address; set the environment variable {name}")),
            Ok(u) if !u.starts_with("https://") && !u.starts_with("http://") => {
                Some(format!("The channel “{target}”: the environment variable {name} is not an address"))
            }
            Ok(_) => None,
        };
    }
    match mail {
        None => Some(format!("Mail cannot be sent to {target}; add [mail] to clearpipe.toml")),
        Some(m) if m.user.is_some() && std::env::var(MAIL_PASSWORD).is_err() => {
            Some(format!("There is no mail password; set the environment variable {MAIL_PASSWORD}"))
        }
        Some(_) => None,
    }
}

pub fn send(mail: Option<&Mail>, target: &str, subject: &str, body: &str, id: &str) -> Result<()> {
    if let Some(p) = problem(mail, target) {
        bail!(p);
    }
    match mail {
        Some(m) if target.contains('@') => send_mail(m, target, subject, body),
        _ => post(&std::env::var(secret_env(target))?, subject, body, id),
    }
}

fn send_mail(m: &Mail, to: &str, subject: &str, body: &str) -> Result<()> {
    let message = Message::builder()
        .from(m.from.parse()?)
        .to(to.parse()?)
        .subject(subject)
        .header(ContentType::TEXT_PLAIN)
        .body(body.to_string())?;
    let tls = TlsParameters::new(m.host.clone())?;
    let mut t = SmtpTransport::builder_dangerous(&m.host).port(m.port).timeout(Some(Duration::from_secs(20))).tls(
        match (m.port, &m.user) {
            (465, _) => Tls::Wrapper(tls),
            // A password never travels unprotected.
            (_, Some(_)) => Tls::Required(tls),
            // Mail servers inside a company often take mail without signing in or encryption.
            _ => Tls::Opportunistic(tls),
        },
    );
    if let Some(u) = &m.user {
        t = t.credentials(Credentials::new(u.clone(), std::env::var(MAIL_PASSWORD)?));
    }
    t.build().send(&message)?;
    Ok(())
}

/// Teams takes a card; Slack, Mattermost and Google Chat take `text`.
fn payload(url: &str, subject: &str, body: &str) -> Value {
    let host = url.split('/').nth(2).unwrap_or_default().to_ascii_lowercase();
    let teams = ["logic.azure.com", "powerplatform.com", "webhook.office.com"].iter().any(|h| host.contains(h));
    if !teams {
        return json!({ "text": format!("{subject}\n{body}") });
    }
    let block = |text: &str, weight: &str| json!({ "type": "TextBlock", "text": text, "wrap": true, "weight": weight });
    let mut blocks = vec![block(subject, "Bolder")];
    blocks.extend(body.lines().filter(|l| !l.is_empty()).map(|l| block(l, "Default")));
    json!({ "type": "message", "attachments": [{
        "contentType": "application/vnd.microsoft.card.adaptive", "contentUrl": null,
        "content": { "$schema": "http://adaptivecards.io/schemas/adaptive-card.json", "type": "AdaptiveCard",
                     "version": "1.2", "body": blocks } }] })
}

fn post(url: &str, subject: &str, body: &str, id: &str) -> Result<()> {
    // The address is a secret in itself, so it must not end up in a message.
    let r = runner::send("POST", url, None, id, &payload(url, subject, body).to_string()).map_err(|e| match e {
        ureq::Error::BadUri(_) | ureq::Error::Http(_) => anyhow::anyhow!("the address is written wrongly"),
        e => anyhow::anyhow!("cannot connect: {e}"),
    })?;
    if !(200..300).contains(&r.status) {
        bail!("the other side refused ({})", r.brief());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mail_settings_are_checked() {
        let read = |t: &str| Mail::read(&t.parse().unwrap());
        assert!(read("").unwrap().is_none());
        let m = read("[mail]\nserver = \"mail.local\"\nfrom = \"ETL <etl@example.com>\"").unwrap().unwrap();
        assert_eq!((m.host.as_str(), m.port), ("mail.local", 587));
        let e = |t: &str| read(t).unwrap_err().to_string();
        assert!(e("[mail]\nserver = \"a:b\"\nfrom = \"a@b.co\"").contains("the port of server"));
        assert!(e("[mail]\nserver = \"a\"\nfrom = \"nobody\"").contains("is not a mail address"));
        assert!(e("[mail]\npassword = \"x\"").contains(MAIL_PASSWORD));
        assert!(is_target("a@b.co") && is_target("ops_team") && !is_target("a@") && !is_target("https://x"));
    }

    #[test]
    fn teams_gets_a_card() {
        let v = payload("https://x.logic.azure.com/w/1", "S", "a\n\nb");
        assert_eq!(v["attachments"][0]["content"]["body"].as_array().unwrap().len(), 3);
        assert_eq!(payload("https://hooks.slack.com/x", "S", "a")["text"], "S\na");
    }
}
