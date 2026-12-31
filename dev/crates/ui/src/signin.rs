//! Signing in to the pages. Nobody has to while there are no accounts on this machine; from the
//! first account on, everybody has to, on this machine too.

use std::future::Future;
use std::path::PathBuf;

use accounts::{Account, Accounts, Record, Refused, Role};
use anyhow::{Context, Result};
use serde::Deserialize;
use serde_json::json;

const COOKIE: &str = "clearpipe_session";

/// The file with the accounts; `None` where there is no place for one.
#[derive(Clone, Default)]
pub struct Gate(pub Option<PathBuf>);

tokio::task_local! {
    static ME: Option<Account>;
}

/// The name of whoever made the call that is worked on now, for the versions of the design.
pub fn me() -> Option<String> {
    ME.try_with(|me| me.as_ref().map(|a| a.name.clone())).ok().flatten()
}

pub async fn as_person<T>(me: Option<Account>, work: impl Future<Output = T>) -> T {
    ME.scope(me, work).await
}

/// Environment variable with the key of the systems that may report that their data is ready.
const NOTIFY_KEY: &str = "CLEARPIPE_NOTIFY_KEY";

pub fn is_notify_key(given: &str) -> bool {
    std::env::var(NOTIFY_KEY).is_ok_and(|key| key.len() >= 16 && accounts::same_secret(given, &key))
}

/// Whether the caller has this role; everybody has it as long as there are no accounts.
pub fn may(role: Role) -> bool {
    ME.try_with(|me| me.as_ref().is_none_or(|a| a.may(role))).unwrap_or(true)
}

/// Where a call comes from.
#[derive(Clone, Copy)]
pub struct From {
    pub peer: std::net::IpAddr,
    /// The address that was called is one that only this machine can reach.
    pub local: bool,
    pub tls: bool,
}

impl From {
    /// The browser sends the cookie back only over an encrypted connection.
    fn cookie(self, value: &str, seconds: i64) -> String {
        let secure = if self.tls { "; Secure" } else { "" };
        format!("Set-Cookie: {COOKIE}={value}; Path=/; HttpOnly; SameSite=Lax; Max-Age={seconds}{secure}\r\n")
    }
}

/// What a request may do.
pub enum Entry {
    /// There are no accounts.
    Open,
    In(Account),
    Out,
}

/// An answer with the headers that it needs besides the usual ones.
pub struct Answer {
    pub status: &'static str,
    pub headers: String,
    pub body: Vec<u8>,
}

#[derive(Deserialize)]
struct SignIn {
    name: String,
    password: String,
}

/// What is needed to sign in, and the reports of outside systems: each of these has the
/// `request_id` of its call, which only that system was told.
pub fn is_public(method: &str, path: &str) -> bool {
    match method {
        "GET" => matches!(path, "/login" | crate::running::ALIVE | "/login.js" | "/login.css" | "/favicon.ico" | "/lang.js" | "/lang/zh.js" | "/lang/ja.js"),
        "POST" => matches!(path, "/api/login" | "/api/logout" | "/api/schedule/callback"),
        _ => false,
    }
}

fn key_in(cookies: &str) -> Option<&str> {
    cookies.split(';').find_map(|c| c.trim().strip_prefix(COOKIE)?.strip_prefix('=')).filter(|k| !k.is_empty())
}

fn answer(status: &'static str, headers: String, body: serde_json::Value) -> Answer {
    Answer { status, headers, body: body.to_string().into_bytes() }
}

impl Gate {
    /// Looking into the file and hashing block, so they are kept away from the other requests.
    async fn with<T: Send + 'static>(&self, work: impl FnOnce(Option<Accounts>) -> Result<T> + Send + 'static) -> Result<T> {
        let file = self.0.clone();
        tokio::task::spawn_blocking(move || work(file.map(|f| Accounts::find(&f)).transpose()?.flatten())).await?
    }

    /// An error means that nobody may enter: the accounts are there but cannot be read.
    pub async fn entry(&self, cookies: &str) -> Result<Entry> {
        let key = key_in(cookies).map(str::to_string);
        self.with(move |all| {
            let Some(all) = all else { return Ok(Entry::Open) };
            let who = key.map(|k| all.who(&k)).transpose()?.flatten();
            Ok(who.map_or(Entry::Out, Entry::In))
        })
        .await
    }

    /// Write down what was done. When that fails the work is done all the same, and the log says so.
    pub async fn note(&self, r: Record) {
        if let Err(e) = self.with(move |all| all.map_or(Ok(()), |a| a.note(&r))).await {
            engine::log!("sign-in: a record could not be written: {e:#}");
        }
    }

    pub async fn sign_in(&self, from: From, body: &[u8]) -> Result<Answer> {
        // What is wrong with the text is not said: the password would be in it.
        let Ok(r) = serde_json::from_slice::<SignIn>(body) else {
            return Ok(wrong("a name and a password are needed"));
        };
        let done = self
            .with(move |all| {
                let Some(mut a) = all else { return Ok(None) };
                let done = a.sign_in(&r.name, &r.password)?;
                // Some people type their password into the wrong field, so an unknown name is not kept.
                let known = a.list()?.into_iter().map(|x| x.name).find(|n| n.eq_ignore_ascii_case(r.name.trim()));
                a.note(&Record { who: known.unwrap_or_default(), place: from.peer.to_string(), what: "/api/login".into(), ok: done.is_ok(), ..Record::default() })?;
                Ok(Some(done))
            })
            .await?;
        Ok(done.map_or_else(|| wrong("there are no accounts on this machine yet, so nobody has to sign in"), |d| let_in(from, d)))
    }

    pub async fn sign_out(&self, from: From, cookies: &str) -> Result<Answer> {
        if let Some(key) = key_in(cookies).map(str::to_string) {
            self.with(move |all| all.map_or(Ok(()), |a| a.sign_out(&key))).await?;
        }
        Ok(answer("200 OK", from.cookie("", 0), json!({ "ok": true })))
    }

    /// Everybody can change their own password. It ends all other sign-ins of the account.
    pub async fn new_password(&self, from: From, me: Option<&Account>, body: &[u8]) -> Result<Answer> {
        let (Some(me), Ok(r)) = (me.cloned(), serde_json::from_slice::<NewPassword>(body)) else {
            return Ok(wrong("the old and the new password are needed"));
        };
        let project = String::new();
        self.with(move |all| {
            let mut a = all.context("the accounts are gone")?;
            if let Err(no) = a.sign_in(&me.name, &r.old)? {
                return Ok(let_in(from, Err(no)));
            }
            let done = a.set_password(&me.name, &r.new);
            a.note(&Record { who: me.name.clone(), place: from.peer.to_string(), project, what: "/api/password".into(), item: me.name.clone(), ok: done.is_ok(), ..Record::default() })?;
            match done {
                Ok(()) => Ok(let_in(from, a.sign_in(&me.name, &r.new)?)),
                Err(e) => Ok(wrong(&format!("{e:#}"))),
            }
        })
        .await
    }

    /// The page "Users". `me` is `None` as long as there are no accounts: then only somebody at this
    /// machine can make the first one, and is signed in with it.
    pub async fn accounts(&self, from: From, me: Option<&Account>, change: Option<&[u8]>) -> Result<Answer> {
        let here = from.local && from.peer.is_loopback();
        let Some(body) = change else {
            let all = self.with(|all| all.map_or(Ok(Vec::new()), |a| a.list())).await?;
            return Ok(answer("200 OK", String::new(), json!({ "accounts": all, "here": here, "possible": self.0.is_some() })));
        };
        let Ok(c) = serde_json::from_slice::<Change>(body) else { return Ok(wrong("the change cannot be read")) };
        let (Some(file), me) = (self.0.clone(), me.cloned()) else {
            return Ok(wrong("this machine has no home folder for the accounts"));
        };
        tokio::task::spawn_blocking(move || {
            let mut record = Record { who: me.as_ref().map(|m| m.name.clone()).unwrap_or_default(), place: from.peer.to_string(), what: "/api/accounts".into(), ok: true, ..Record::default() };
            let Some(me) = me else {
                let (true, Change::Add { name, password, .. }) = (here, c) else {
                    return Ok(wrong("the first account can only be made in a browser on this machine, or with: clearpipe user add"));
                };
                let mut a = Accounts::open(&file)?;
                return match a.add_first(&name, &password) {
                    Ok(made) => {
                        (record.who, record.item, record.note) = (made.name.clone(), made.name.clone(), "add=admin".into());
                        a.note(&record)?;
                        Ok(let_in(from, a.sign_in(&made.name, &password)?))
                    }
                    Err(e) => Ok(wrong(&format!("{e:#}"))),
                };
            };
            let mut a = Accounts::open(&file)?;
            let roles_of = |r: &[Role]| r.iter().map(|r| r.name()).collect::<Vec<_>>().join(",");
            let (name, note, done) = match c {
                Change::Add { name, password, roles, personal } => {
                    let done = a.add(&name, &password, &roles).and_then(|made| if personal { a.set_personal(&made.name, true) } else { Ok(()) });
                    (name, format!("add={}{}", roles_of(&roles), if personal { ",personal" } else { "" }), done)
                }
                Change::Password { name, password } => {
                    let done = a.set_password(&name, &password);
                    (name, "password".into(), done)
                }
                Change::Roles { name, roles } => {
                    let done = a.set_roles(&name, &roles);
                    (name, format!("roles={}", roles_of(&roles)), done)
                }
                Change::Personal { name, on } => {
                    let done = a.set_personal(&name, on);
                    (name, format!("personal={}", if on { "on" } else { "off" }), done)
                }
                Change::Active { name, .. } if name == me.name => (name, "off".into(), Err(anyhow::anyhow!("you cannot turn off your own account"))),
                Change::Active { name, on } => {
                    let done = a.set_active(&name, on);
                    (name, if on { "on" } else { "off" }.into(), done)
                }
            };
            (record.item, record.note, record.ok) = (name, note, done.is_ok());
            a.note(&record)?;
            Ok(match done {
                Ok(()) => answer("200 OK", String::new(), json!({ "accounts": a.list()?, "here": here, "possible": true })),
                Err(e) => wrong(&format!("{e:#}")),
            })
        })
        .await?
    }

    pub async fn records(&self, before: Option<i64>, who: String) -> Result<Answer> {
        const PAGE: usize = 200;
        let all = self.with(move |all| all.map_or(Ok(Vec::new()), |a| a.records(before, &who, PAGE))).await?;
        let rows: Vec<_> = all.into_iter().map(|(id, r)| json!({ "id": id, "record": r })).collect();
        Ok(answer("200 OK", String::new(), json!({ "more": rows.len() == PAGE, "records": rows })))
    }
}

#[derive(Deserialize)]
struct NewPassword {
    old: String,
    new: String,
}

#[derive(Deserialize)]
#[serde(tag = "do", rename_all = "lowercase")]
enum Change {
    Add {
        name: String,
        password: String,
        #[serde(default)]
        roles: Vec<Role>,
        #[serde(default)]
        personal: bool,
    },
    Password { name: String, password: String },
    Roles { name: String, roles: Vec<Role> },
    Personal { name: String, on: bool },
    Active { name: String, on: bool },
}

fn wrong(why: &str) -> Answer {
    answer("400 Bad Request", String::new(), json!({ "error": why }))
}

/// The answer to a name and a password.
fn let_in(from: From, done: Result<String, Refused>) -> Answer {
    match done {
        Ok(key) => answer("200 OK", from.cookie(&key, accounts::LONGEST), json!({ "ok": true })),
        Err(Refused::Wrong) => answer("401 Unauthorized", String::new(), json!({ "error": "the name or the password is wrong" })),
        Err(Refused::Wait(s)) => answer("429 Too Many Requests", format!("Retry-After: {s}\r\n"), json!({ "error": format!("too many wrong passwords; try again in {s} seconds") })),
    }
}

/// For somebody who is not signed in: a page leads to the sign-in and back, a call is refused.
pub fn turn_away(method: &str, target: &str) -> Answer {
    let path = target.split('?').next().unwrap_or_default();
    if method != "GET" || path.starts_with("/api/") {
        return answer("401 Unauthorized", String::new(), json!({ "error": "you are not signed in, or your sign-in has ended; load the page again to sign in" }));
    }
    let next: String = target.bytes().map(|b| if b.is_ascii_alphanumeric() || b"/._-".contains(&b) { (b as char).to_string() } else { format!("%{b:02X}") }).collect();
    Answer { status: "303 See Other", headers: format!("Location: /login?next={next}\r\n"), body: Vec::new() }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const PASSWORD: &str = "correct horse battery";

    /// Status, headers in small letters, and body.
    async fn call(addr: std::net::SocketAddr, method: &str, path: &str, cookie: &str, body: &str) -> (u16, String, String) {
        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
        let text = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nCookie: other=1; {cookie}\r\nContent-Length: {}\r\n\r\n{body}", body.len());
        s.write_all(text.as_bytes()).await.unwrap();
        let mut all = Vec::new();
        s.read_to_end(&mut all).await.unwrap();
        // The icon is not text.
        let all = String::from_utf8_lossy(&all);
        let (head, body) = all.split_once("\r\n\r\n").unwrap();
        (head[9..12].parse().unwrap(), head.to_string(), body.to_string())
    }

    async fn server() -> (tempfile::TempDir, std::net::SocketAddr, PathBuf) {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(d.path().join("project/pipelines")).unwrap();
        let file = accounts::file_in(d.path());
        let s = scheduler::Scheduler::open(&d.path().join("project")).unwrap();
        let (addr, _) = crate::server::start_server(s, Gate(Some(file.clone())), "127.0.0.1:0").await.unwrap();
        (d, addr, file)
    }

    #[tokio::test]
    async fn the_first_account_closes_every_page() {
        let (_d, addr, file) = server().await;
        assert_eq!(call(addr, "GET", "/api/pipelines", "", "").await.0, 200, "no accounts, no sign-in");
        assert!(!file.exists());
        Accounts::open(&file).unwrap().add("amy", PASSWORD, &[Role::Admin]).unwrap();

        let (code, head, _) = call(addr, "GET", "/favicon.ico", "", "").await;
        assert!(code == 200 && head.contains("Content-Type: image/x-icon"), "the tab has its icon before anybody signs in: {head}");

        let source = include_str!("server.rs");
        // Every address in the server, also those that are added later.
        let known = source.lines().filter_map(|l| l.trim().strip_prefix("(\"")?.split_once("\", \"/")).filter_map(|(m, rest)| Some((m, format!("/{}", rest.split_once('"')?.0))));
        let mut n = 0;
        for (method, path) in known.chain([("GET", "/api/schedules".to_string()), ("POST", "/api/schedule/start".into()), ("GET", "/nothing".into()), ("PUT", "/login".into())]) {
            let (code, head, body) = call(addr, method, &path, "clearpipe_session=0000", "{}").await;
            if is_public(method, &path) {
                assert_ne!(code, 303, "{method} {path}");
                continue;
            }
            n += 1;
            let page = method == "GET" && !path.starts_with("/api/");
            assert_eq!(code, if page { 303 } else { 401 }, "{method} {path}");
            assert!(page == head.contains("Location: /login?next=/") && (page || body.contains("not signed in")), "{method} {path}: {head}");
        }
        assert!(n > 80, "only {n} addresses were found in server.rs");
        // A report from outside comes in, and is refused for what it says.
        let (code, _, body) = call(addr, "POST", "/api/schedule/callback", "", r#"{"request_id":"x","status":"done"}"#).await;
        assert!(code == 400 && body.contains("unknown request_id"), "{body}");
    }

    #[tokio::test]
    async fn sign_in_look_and_sign_out() {
        let (_d, addr, file) = server().await;
        Accounts::open(&file).unwrap().add("amy", PASSWORD, &[Role::Admin]).unwrap();
        let (code, head, body) = call(addr, "POST", "/api/login", "", r#"{"name":"amy","password":"wrong"}"#).await;
        assert!(code == 401 && !head.contains("Set-Cookie") && body.contains("the name or the password is wrong"));
        let (code, _, body) = call(addr, "POST", "/api/login", "", r#"{"name":"amy","password":["my secret"]}"#).await;
        assert!(code == 400 && !body.contains("secret"), "{body}");

        let (code, head, body) = call(addr, "POST", "/api/login", "", &json!({ "name": "amy", "password": PASSWORD }).to_string()).await;
        assert_eq!(code, 200);
        let set = head.lines().find_map(|l| l.strip_prefix("Set-Cookie: ")).unwrap();
        assert!(set.contains("; HttpOnly; SameSite=Lax"), "{set}");
        let cookie = set.split(';').next().unwrap();
        assert!(!body.contains(&cookie[COOKIE.len() + 1..]), "only the browser gets the key, not the page");

        let (code, _, me) = call(addr, "GET", "/api/me", cookie, "").await;
        assert!(code == 200 && me.contains(r#""name":"amy""#) && me.contains(r#""admin":true"#), "{me}");
        assert_eq!(call(addr, "GET", "/", cookie, "").await.0, 200);
        assert_eq!(call(addr, "POST", "/api/logout", cookie, "").await.0, 200);
        assert_eq!(call(addr, "GET", "/api/me", cookie, "").await.0, 401);

        // Accounts that cannot be read let nobody in.
        std::fs::write(&file, "no database".repeat(100)).unwrap();
        assert_eq!(call(addr, "GET", "/api/pipelines", cookie, "").await.0, 500);
    }

    /// The key of a fresh sign-in, as the browser sends it.
    async fn cookie(addr: std::net::SocketAddr, name: &str) -> String {
        let (code, head, body) = call(addr, "POST", "/api/login", "", &json!({ "name": name, "password": PASSWORD }).to_string()).await;
        assert_eq!(code, 200, "{body}");
        head.lines().find_map(|l| l.strip_prefix("Set-Cookie: ")).unwrap().split(';').next().unwrap().to_string()
    }

    #[tokio::test]
    async fn the_server_decides_what_a_role_may_do() {
        let (_d, addr, file) = server().await;
        let a = Accounts::open(&file).unwrap();
        a.add("amy", PASSWORD, &[Role::Admin]).unwrap();
        let mut who = Vec::new();
        for (name, roles) in [("vera", &[Role::Viewer][..]), ("otto", &[Role::Operator]), ("bo", &[Role::Builder]), ("both", &[Role::Viewer, Role::Operator])] {
            a.add(name, PASSWORD, roles).unwrap();
            who.push(cookie(addr, name).await);
        }
        who.push(cookie(addr, "amy").await);
        // What gets through: viewer, operator, builder, viewer and operator, admin.
        for (method, path, body, may) in [
            ("GET", "/", "", "11111"),
            ("GET", "/api/schedules", "", "11111"),
            ("GET", "/api/pipelines", "", "10111"),
            ("GET", "/api/history", "", "10111"),
            ("POST", "/api/output/preview", r#"{"path":"x"}"#, "10111"),
            ("GET", "/api/output/download?path=x", "", "10111"),
            ("POST", "/api/pipeline/peek", "{}", "10111"),
            ("POST", "/api/pipeline/overview", "{}", "10111"),
            ("POST", "/api/file/overview", "{}", "00101"),
            ("POST", "/api/connection/overview", "{}", "00101"),
            ("GET", "/api/databases", "", "00101"),
            ("POST", "/api/pipeline/add-checks", "{}", "00101"),
            ("GET", "/api/data/download?id=x", "", "10111"),
            ("POST", "/api/data/ask", "{}", "10111"),
            ("POST", "/api/data/rows", "{}", "10111"),
            ("POST", "/api/schedule/start", "{}", "01111"),
            ("POST", "/api/service/switch", "{}", "01111"),
            ("GET", "/api/sent", "", "11111"),
            ("POST", "/api/sent/again", "{}", "01111"),
            ("POST", "/api/pipeline/run", "{}", "00101"),
            ("POST", "/api/pipeline/save", "{}", "00101"),
            ("POST", "/api/schedule/save", "{}", "00101"),
            ("POST", "/api/delete", r#"{"kind":"connection","id":"x"}"#, "00001"),
            ("POST", "/api/config", "{}", "00001"),
            ("GET", "/api/accounts", "", "00001"),
            ("GET", "/api/records", "", "00001"),
            ("POST", "/api/schedule/unheard_of", "{}", "00000"),
        ] {
            let mut got = String::new();
            for c in &who {
                got.push(if call(addr, method, path, c, body).await.0 == 403 { '0' } else { '1' });
            }
            assert_eq!(got, may, "{method} {path}");
        }
        // Every address and every command of a schedule has its place in the list.
        let server = include_str!("server.rs");
        let known = server.lines().filter_map(|l| l.trim().strip_prefix("(\"")?.split_once("\", \"/")).filter_map(|(m, r)| Some((m, format!("/{}", r.split_once('"')?.0))));
        let commands = include_str!("schedule.rs").lines().filter_map(|l| l.trim().strip_prefix('"')?.split_once("\" =>")).filter(|(c, _)| !c.contains('/')).map(|(c, _)| ("POST", format!("/api/schedule/{c}")));
        let mut n = 0;
        for (m, p) in known.chain(commands) {
            n += 1;
            assert!(is_public(m, &p) || crate::access::needs(m, &p, b"{}").is_some(), "{m} {p} is not in access.rs");
        }
        assert!(n > 95, "{n}");

        let (_, _, v) = call(addr, "GET", "/api/records?who=vera", &who[4], "").await;
        let v: serde_json::Value = serde_json::from_str(&v).unwrap();
        let said = |what: &str| v["records"].as_array().unwrap().iter().filter(|r| r["record"]["what"] == what).map(|r| r["record"]["ok"].as_bool().unwrap()).collect::<Vec<_>>();
        assert_eq!((said("/api/login"), said("/api/schedule/start"), said("/api/pipelines")), (vec![true], vec![false], vec![]));
    }

    #[tokio::test]
    async fn an_operator_settles_a_row_and_sees_no_value() {
        let (d, addr, file) = server().await;
        let root = d.path().join("project");
        for (name, pii) in [("open", ""), ("private", " pii")] {
            let text = format!("~~~~toml pipeline\nid = \"{name}\"\n~~~~\n\n~~~~toml node\nid = \"src\"\ntype = \"source.file\"\nuri = \"in.csv\"\n[schema]\nref = \"string!{pii}\"\n~~~~\n\n~~~~toml node\nid = \"out\"\ntype = \"sink.file\"\ninput = \"src\"\nconnection = \"core\"\nuri = \"/{name}\"\nkeys = [\"ref\"]\nbody = '{{\"ref\": \"${{row.ref}}\"}}'\n~~~~\n");
            std::fs::create_dir_all(root.join("pipelines")).unwrap();
            std::fs::write(root.join(format!("pipelines/{name}.pipe.md")), &text).unwrap();
            let ir = ir::compile_pipeline(&pipemd::parse_pipe_md(&text).unwrap(), &Default::default()).unwrap();
            let to = root.join("state/dev/sent").join(&engine::sent_from(&ir)[0].0);
            std::fs::create_dir_all(&to).unwrap();
            std::fs::write(to.join("about.json"), format!(r#"{{"connection":"core","uri":"/{name}","soap":""}}"#)).unwrap();
            std::fs::write(to.join("log.jsonl"), format!("{{\"number\":\"n-{name}\",\"key\":\"KEY-{name}\",\"values\":\"v\",\"state\":\"unknown\",\"at\":\"2026-12-28T01:00:00Z\",\"run\":\"r\",\"why\":\"SECRETNAME was not found\"}}\n")).unwrap();
        }
        let a = Accounts::open(&file).unwrap();
        a.add("amy", PASSWORD, &[Role::Admin]).unwrap();
        a.add("otto", PASSWORD, &[Role::Operator]).unwrap();
        let (amy, otto) = (cookie(addr, "amy").await, cookie(addr, "otto").await);

        let (_, _, seen) = call(addr, "GET", "/api/sent", &otto, "").await;
        assert!(seen.contains("KEY-open") && seen.contains("n-private"), "{seen}");
        assert!(!seen.contains("KEY-private") && !seen.contains("SECRETNAME"), "{seen}");
        let (_, _, seen) = call(addr, "GET", "/api/sent", &amy, "").await;
        assert!(seen.contains("KEY-private") && seen.contains("SECRETNAME"), "{seen}");

        let v: serde_json::Value = serde_json::from_str(&seen).unwrap();
        let of = |n: &str| v["services"].as_array().unwrap().iter().find(|s| s["uri"] == format!("/{n}")).unwrap()["name"].as_str().unwrap().to_string();
        let (code, _, body) = call(addr, "POST", "/api/sent/again", &otto, &json!({ "name": of("private"), "number": "n-private" }).to_string()).await;
        assert_eq!(code, 200, "{body}");
        assert_eq!(call(addr, "POST", "/api/sent/arrived", &otto, &json!({ "name": of("open"), "number": "n-open" }).to_string()).await.0, 200);
        assert_ne!(call(addr, "POST", "/api/sent/arrived", &otto, r#"{"name":"../../x","number":"n-open"}"#).await.0, 200);
        let log = std::fs::read_to_string(root.join("state/dev/sent").join(of("open")).join("log.jsonl")).unwrap();
        assert!(log.lines().last().unwrap().contains(r#""state":"sent""#) && log.contains(r#""by":"otto""#), "{log}");
        let (_, _, left) = call(addr, "GET", "/api/sent", &amy, "").await;
        assert!(!left.contains("n-open") && left.contains(r#""unknown_count":0"#), "{left}");
        let (_, _, records) = call(addr, "GET", "/api/records?who=otto", &amy, "").await;
        assert!(records.contains("/api/sent/again") && records.contains("n-private") && !records.contains("KEY-"), "{records}");
    }

    #[tokio::test]
    async fn accounts_are_managed_on_the_page() {
        let (_d, addr, file) = server().await;
        let new = |name: &str| json!({ "do": "add", "name": name, "password": PASSWORD, "roles": ["viewer"] }).to_string();
        assert!(call(addr, "GET", "/api/accounts", "", "").await.2.contains(r#""accounts":[]"#));
        let (code, head, _) = call(addr, "POST", "/api/accounts", "", &new("amy")).await;
        assert!(code == 200 && head.contains("Set-Cookie: "), "the first one is an admin and is signed in: {head}");
        let amy = head.lines().find_map(|l| l.strip_prefix("Set-Cookie: ")).unwrap().split(';').next().unwrap().to_string();
        assert_eq!(call(addr, "POST", "/api/accounts", "", &new("eve")).await.0, 401);
        assert_eq!(call(addr, "POST", "/api/accounts", &amy, &new("vera")).await.0, 200);
        let vera = cookie(addr, "vera").await;
        assert!(call(addr, "GET", "/api/me", &vera, "").await.2.contains(r#""personal":false"#));
        for change in [r#"{"do":"personal","name":"vera","on":true}"#, r#"{"do":"roles","name":"vera","roles":["viewer","operator"]}"#] {
            assert_eq!(call(addr, "POST", "/api/accounts", &amy, change).await.0, 200);
        }
        let me = call(addr, "GET", "/api/me", &vera, "").await.2;
        assert!(me.contains(r#""personal":true"#) && me.contains(r#""operate":true"#), "at once: {me}");
        assert_eq!(call(addr, "POST", "/api/accounts", &amy, r#"{"do":"active","name":"amy","on":false}"#).await.0, 400);

        let change = |old: &str| json!({ "old": old, "new": "another long password" }).to_string();
        assert_eq!(call(addr, "POST", "/api/password", &vera, &change("wrong")).await.0, 401);
        assert_eq!(call(addr, "POST", "/api/password", &vera, &change(PASSWORD)).await.0, 200);
        assert_eq!(call(addr, "GET", "/api/me", &vera, "").await.0, 401, "the old sign-in has ended");
        assert_eq!(call(addr, "POST", "/api/accounts", &amy, r#"{"do":"active","name":"vera","on":false}"#).await.0, 200);
        // Neither passwords nor keys are written down.
        let all = Accounts::open(&file).unwrap().records(None, "", 99).unwrap();
        let text = format!("{all:?}");
        assert!(all.len() >= 8 && !text.contains(PASSWORD) && !text.contains("another long") && text.contains("personal=on"), "{text}");
    }

    #[tokio::test]
    async fn personal_data_is_covered_unless_an_admin_allows_it() {
        let (d, addr, file) = server().await;
        let p = d.path().join("project");
        let put = |f: &str, t: &str| {
            std::fs::create_dir_all(p.join(f).parent().unwrap()).unwrap();
            std::fs::write(p.join(f), t).unwrap();
        };
        put("data/in.csv", "name,amount\nSECRETNAME,1\nSecret Two,x\n");
        // A path is meant from the folder that the program works in.
        let from = p.join("data/in.csv").display().to_string().replace('\\', "/");
        let flow = |id: &str, extra: &str, out: &str| format!("# x\n\n~~~~toml pipeline\nid = \"{id}\"\nversion = \"1.0.0\"\n~~~~\n\n~~~~toml node\nid = \"src\"\ntype = \"source.file\"\nformat = \"csv\"\nuri = \"{from}\"\n\n[schema]\nname = \"string pii\"\namount = \"string\"\n~~~~\n\n~~~~toml node\nid = \"q\"\ntype = \"transform.sql\"\nsql = \"SELECT name AS other, {extra} AS n FROM src\"\n\n[inputs]\nsrc = \"src\"\n~~~~\n\n~~~~toml node\nid = \"out\"\ntype = \"sink.file\"\nformat = \"csv\"\ninput = \"q\"\nuri = \"{out}\"\n~~~~\n");
        put("pipelines/a.pipe.md", &flow("a", "amount", "data/out/a_${param.day}.csv"));
        put("pipelines/b.pipe.md", &flow("b", "CAST(name AS INT)", "data/out/b.csv"));
        put("data/out/a_1.csv", "other,n\nSECRETNAME,1\n");
        put("data/out/stray.csv", "other,n\nSECRETNAME,1\n");
        let mut a = Accounts::open(&file).unwrap();
        let all = [("amy", Role::Admin), ("vera", Role::Viewer), ("bo", Role::Builder)];
        for (n, r) in all {
            a.add(n, PASSWORD, &[r]).unwrap();
        }
        let (vera, bo) = (cookie(addr, "vera").await, cookie(addr, "bo").await);
        let peek = |f: &str| format!(r#"{{"file":"pipelines/{f}.pipe.md","target":"q","env":"dev","params":{{}}}}"#);
        let looks = [
            ("POST", "/api/pipeline/peek", peek("a")),
            ("POST", "/api/output/preview", r#"{"path":"data/out/a_1.csv"}"#.into()),
            ("POST", "/api/pipeline/peek", peek("b")),
            ("GET", "/api/output/download?path=data/out/a_1.csv", String::new()),
            ("POST", "/api/output/preview", r#"{"path":"data/out/stray.csv"}"#.into()),
        ];
        let mut codes = Vec::new();
        for (m, p, body) in &looks {
            let (code, _, text) = call(addr, m, p, &vera, body).await;
            assert!(!text.to_uppercase().contains("SECRETN"), "{p}: {text}");
            codes.push(code);
            if p.contains("peek") && code == 200 {
                assert!(text.contains("S*********") && text.contains("S***** ***"), "{text}");
            }
            let (_, _, text) = call(addr, m, p, &bo, body).await;
            assert!(text.contains("SECRETNAME"), "a builder sees it, {p}: {text}");
        }
        assert_eq!(codes, [200, 200, 400, 400, 400]);
        a.set_personal("vera", true).unwrap();
        for (m, p, body) in &looks {
            assert!(call(addr, m, p, &vera, body).await.2.contains("SECRETNAME"), "{p}");
        }
        // Somebody who only looks reads no file of another folder, nor the datasets of one.
        let away = d.path().join("away");
        std::fs::create_dir_all(&away).unwrap();
        std::fs::write(away.join("in.csv"), "hidden_one,hidden_two\n1,2\n").unwrap();
        let loose = "~~~~toml pipeline\nid = \"c\"\n\n[params]\ndir = { type = \"string\", default = \"data\" }\n~~~~\n\n~~~~toml node\nid = \"src\"\ntype = \"source.file\"\nformat = \"csv\"\nuri = \"${param.dir}/in.csv\"\n~~~~\n\n~~~~toml node\nid = \"out\"\ntype = \"sink.file\"\nformat = \"csv\"\ninput = \"src\"\nuri = \"data/out/c.csv\"\n~~~~\n";
        put("pipelines/c.pipe.md", loose);
        let columns = serde_json::json!({ "file": "pipelines/c.pipe.md", "env": "dev", "params": { "dir": away.display().to_string() } }).to_string();
        let (code, _, text) = call(addr, "POST", "/api/pipeline/columns", &vera, &columns).await;
        assert!(code == 400 && text.contains("may not lead to another folder"), "{text}");
        assert!(!call(addr, "GET", "/api/pipeline?file=pipelines/c.pipe.md", &vera, "").await.2.contains("hidden_one"));
        assert!(call(addr, "POST", "/api/pipeline/columns", &bo, &columns).await.2.contains("hidden_one"));
        let (code, _, text) = call(addr, "GET", "/api/datasets?env=../../away", &vera, "").await;
        assert!(code == 400 && text.contains("cannot be the name of an environment"), "{text}");

        // The versions say who saved.
        let text = serde_json::json!({ "file": "pipelines/a.pipe.md", "was": flow("a", "amount", "data/out/a_${param.day}.csv"), "raw_md": flow("a", "amount", "data/out/new.csv") }).to_string();
        assert_eq!(call(addr, "POST", "/api/pipeline/save", &bo, &text).await.0, 200);
        assert!(call(addr, "GET", "/api/history", &vera, "").await.2.contains(r#""by":"bo""#));
    }

    #[test]
    fn the_way_back_stays_on_this_site() {
        let to = |t: &str| turn_away("GET", t).headers;
        assert_eq!(to("/?file=pipelines/a.pipe.md"), "Location: /login?next=/%3Ffile%3Dpipelines/a.pipe.md\r\n");
        assert!(!to("/a\r\nSet-Cookie: x").contains("\r\nSet"));
        assert_eq!(key_in("a=1; clearpipe_session=k; b=2"), Some("k"));
        assert_eq!(key_in("clearpipe_session_other=k; xclearpipe_session=1"), None);
    }
}
