//! Services on a machine that is not the master's: `clearpipe worker` starts this program beside
//! the jobs, so that neither can take the other along.

use std::collections::HashMap;
use std::convert::Infallible;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use bytes::Bytes;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use rusqlite::Connection;
use tokio::io::BufReader;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};
use tokio_rustls::TlsConnector;

use crate::away::{receive, send, Doing, Hello, News, Note, Orders, Welcome, HELLO_LIMIT, JOIN_FILE, PING_EVERY, PING_LIMIT, PROTOCOL};
use crate::http::{answer, read_body, Record, Registry, Site};
use crate::serve::{asked_by_system, Manager, Teller, LOOK_EVERY};
use crate::settings::Settings;
use crate::store;

const TRY_AGAIN: Duration = Duration::from_secs(2);
/// Records that wait for the master. Only counts are lost when it stays away for longer.
const MOST_RECORDS: usize = 100_000;

/// What the master has to hear once.
#[derive(Default)]
pub struct Outbox {
    records: Vec<Record>,
    notes: Vec<Note>,
    /// On its way until the master says that it has this number.
    number: u64,
    sent: (Vec<Record>, Vec<Note>),
}

impl Outbox {
    pub fn note(&mut self, n: Note) {
        self.notes.push(n);
    }

    fn record(&mut self, r: Record) {
        if self.records.len() < MOST_RECORDS {
            self.records.push(r);
        }
    }

    fn news(&mut self, got: u64) -> News {
        if got == self.number {
            self.sent = (std::mem::take(&mut self.records), std::mem::take(&mut self.notes));
            if !(self.sent.0.is_empty() && self.sent.1.is_empty()) {
                self.number += 1;
            }
        }
        News { number: self.number, records: self.sent.0.clone(), notes: self.sent.1.clone(), services: HashMap::new() }
    }
}

#[derive(Clone)]
struct Desk {
    site: Site,
    db: Arc<Mutex<Connection>>,
    outbox: Arc<Mutex<Outbox>>,
}

impl Desk {
    async fn answer(self, r: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
        if r.uri().path() != "/orders" {
            return answer(self.site, r).await;
        }
        let news = match read_body(r.into_body()).await {
            Ok(body) => self.follow(&body),
            Err(a) => Err(anyhow::anyhow!("{}", a.code)),
        };
        Ok(match news.and_then(|n| Ok(serde_json::to_vec(&n)?)) {
            Ok(body) => Response::new(Full::new(body.into())),
            Err(e) => {
                engine::log!("{e:#}");
                let mut r = Response::new(Full::default());
                *r.status_mut() = hyper::StatusCode::INTERNAL_SERVER_ERROR;
                r
            }
        })
    }

    fn follow(&self, body: &[u8]) -> Result<News> {
        let orders: Orders = serde_json::from_slice(body)?;
        let db = self.db.lock().unwrap_or_else(PoisonError::into_inner);
        store::enable_as(&db, &orders.on)?;
        store::renew_as(&db, &orders.renew)?;
        let mut news = self.outbox.lock().unwrap_or_else(PoisonError::into_inner).news(orders.got);
        for (id, status) in store::statuses(&db)? {
            let reading = store::reading(&db, &id)?;
            news.services.insert(id, Doing { status, reading });
        }
        Ok(news)
    }
}

/// Run the services that the master asks for, until interrupted or until the program that started
/// this one ends. `host` replaces the master's host in the project folder.
pub async fn work(root: PathBuf, name: String, host: Option<String>) -> Result<()> {
    let settings = Settings::load(&root)?;
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("services.db");
    let outbox = Arc::new(Mutex::new(Outbox::default()));
    let (records, mut received) = mpsc::unbounded_channel();
    tokio::spawn({
        let outbox = outbox.clone();
        async move {
            while let Some(r) = received.recv().await {
                outbox.lock().unwrap_or_else(PoisonError::into_inner).record(r);
            }
        }
    });
    let registry = Registry::default();
    let site = Site { registry: registry.clone(), records: records.clone(), gate: None };
    let desk = Desk { site, db: Arc::new(Mutex::new(store::open_file(&file)?)), outbox: outbox.clone() };
    let (stop, stopped) = watch::channel(false);
    let connection = tokio::spawn(stay_connected(root.clone(), name, host, desk, stopped));

    let (loaded, mut results) = mpsc::unbounded_channel();
    let mut m = Manager::new(root, file, settings, registry, loaded, records, Teller::Master(outbox), None)?;
    let mut tick = tokio::time::interval(LOOK_EVERY);
    let mut interrupted = std::pin::pin!(asked_by_system());
    let mut left = left_alone();
    loop {
        tokio::select! {
            _ = &mut interrupted => break,
            _ = left.recv() => break,
            Some((id, r)) = results.recv() => m.finish(&id, r)?,
            _ = tick.tick() => if let Err(e) = m.look() {
                engine::log!("{e:#}");
            },
        }
    }
    // No new calls; those that run are answered first.
    let _ = stop.send(true);
    m.close().await;
    let _ = tokio::time::timeout(Duration::from_secs(60), connection).await;
    Ok(())
}

/// Hears of it when the program that started this one ends in any way: standard input closes.
fn left_alone() -> mpsc::Receiver<()> {
    let (say, hear) = mpsc::channel(1);
    std::thread::spawn(move || {
        let mut rest = [0; 64];
        while matches!(std::io::stdin().read(&mut rest), Ok(n) if n > 0) {}
        let _ = say.blocking_send(());
    });
    hear
}

async fn stay_connected(root: PathBuf, name: String, host: Option<String>, desk: Desk, mut stop: watch::Receiver<bool>) {
    let id = scheduler::fleet::random();
    let mut said = String::new();
    while !*stop.borrow() {
        let why = match connect(&root, (&name, &id), host.as_deref(), &desk, &mut stop).await {
            Ok(()) => "Service: the connection to the Master has closed; connecting again".to_string(),
            Err(e) => format!("Service: cannot reach the Master; trying again: {e:#}"),
        };
        if *stop.borrow() {
            return;
        }
        if why != said {
            engine::tell!("{why}");
            said = why;
        }
        tokio::select! {
            _ = tokio::time::sleep(TRY_AGAIN) => {}
            _ = stop.wait_for(|s| *s) => return,
        }
    }
}

/// One connection, until it breaks or this program has to stop.
async fn connect(root: &Path, (name, id): (&str, &str), host: Option<&str>, desk: &Desk, stop: &mut watch::Receiver<bool>) -> Result<()> {
    let to = scheduler::fleet::invited(root, JOIN_FILE).context(".clearpipe/service-worker.json was not found; the Master may not have started the services")?;
    if ir::defaults::environment(root).is_ok_and(|e| e != to.env) {
        // Started again, it gets the new one.
        engine::log!("The environment of the Master is now “{}”; starting again", to.env);
        std::process::exit(1);
    }
    let address = match (host, to.address.rsplit_once(':')) {
        (Some(h), Some((_, port))) => format!("{h}:{port}"),
        _ => to.address.clone(),
    };
    let hello = async {
        let stream = TcpStream::connect(&address).await.with_context(|| address.clone())?;
        stream.set_nodelay(true)?;
        let mut s = BufReader::new(TlsConnector::from(to.config).connect(to.server, stream).await?);
        let version = env!("CARGO_PKG_VERSION").to_string();
        send(&mut s, &Hello { key: to.key, protocol: PROTOCOL, version, name: name.to_string(), id: id.to_string() }).await?;
        let w: Welcome = receive(&mut s).await?;
        if let Some(why) = w.refused {
            bail!("The Master does not accept it: {why}");
        }
        Ok(s)
    };
    let s = tokio::select! {
        s = tokio::time::timeout(HELLO_LIMIT, hello) => s.with_context(|| format!("{address} does not answer"))??,
        _ = stop.wait_for(|s| *s) => return Ok(()),
    };
    engine::tell!("Service: connected to the Master {address}");
    let service = service_fn(|r| desk.clone().answer(r));
    let connection = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
        .timer(TokioTimer::new())
        .keep_alive_interval(PING_EVERY)
        .keep_alive_timeout(PING_LIMIT)
        .serve_connection(TokioIo::new(s), service);
    let mut connection = std::pin::pin!(connection);
    tokio::select! {
        r = connection.as_mut() => return Ok(r?),
        _ = stop.wait_for(|s| *s) => connection.as_mut().graceful_shutdown(),
    }
    Ok(connection.await?)
}

/// For `clearpipe worker`: keep the program that runs services going until `leave` is set, and then
/// until its calls are done.
pub fn keep(root: &Path, program: &Path, name: &str, master: Option<&str>, leave: &AtomicBool) {
    let mut child: Option<Child> = None;
    let mut start_at = Instant::now();
    while !leave.load(Ordering::Relaxed) {
        if let Some(Ok(Some(status))) = child.as_mut().map(Child::try_wait) {
            engine::log!("The program that runs services has stopped ({status}); it starts again soon");
            child = None;
        }
        if child.is_none() && Instant::now() >= start_at {
            start_at = Instant::now() + Duration::from_secs(5);
            // Only where services may run on workers at all.
            // It works in the environment of the master, which this machine may not have as its own.
            let env = scheduler::fleet::invited(root, JOIN_FILE).map(|i| i.env);
            if let (true, Ok(env)) = (Settings::load(root).is_ok_and(|s| s.workers.is_some()), env) {
                let mut c = Command::new(program);
                c.args(["service", "work", "--name", name]).env(ir::defaults::ENVIRONMENT, env).current_dir(root).stdin(Stdio::piped());
                if let Some((host, _)) = master.and_then(|m| m.rsplit_once(':')) {
                    c.args(["--host", host]);
                }
                match c.spawn() {
                    Ok(c) => child = Some(c),
                    Err(e) => engine::log!("Cannot start the program that runs services: {e}"),
                }
            }
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    if let Some(mut c) = child {
        drop(c.stdin.take());
        let _ = c.wait();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_arrive_once_even_when_an_answer_is_lost() {
        let mut o = Outbox::default();
        let r = |n: u16| Record { service: "s".into(), caller: String::new(), request: String::new(), status: n, code: String::new(), detail: None, ms: 0 };
        let seen = |n: &News| (n.number, n.records.iter().map(|r| r.status).collect::<Vec<_>>());
        assert_eq!(seen(&o.news(0)), (0, vec![]));
        o.record(r(1));
        assert_eq!(seen(&o.news(0)), (1, vec![1]));
        o.record(r(2));
        assert_eq!(seen(&o.news(0)), (1, vec![1]), "the answer did not arrive");
        assert_eq!(seen(&o.news(1)), (2, vec![2]));
        assert_eq!(seen(&o.news(2)), (2, vec![]));
        o.record(r(3));
        assert_eq!(seen(&o.news(0)), (2, vec![]), "the master is new");
        assert_eq!(seen(&o.news(2)), (3, vec![3]));
    }
}
