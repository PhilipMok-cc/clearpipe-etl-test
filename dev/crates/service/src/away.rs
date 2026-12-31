//! Services on other machines, seen from the master's machine.
//!
//! A worker connects to the master, says who it is, and from then on answers HTTP/2 requests on that
//! same connection: calls that the entrance passes on, and once a second what it should run
//! ([`Orders`]), to which it replies how that goes ([`News`]). So nobody has to know its address.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::client::conn::http2::SendRequest;
use hyper::header::{HeaderValue, AUTHORIZATION, CONTENT_TYPE};
use hyper::http::request::Parts;
use hyper::{Request, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_rustls::TlsAcceptor;

use crate::def::Service;
use crate::http::Record;
use crate::live::Answer;
use crate::store::{Place, Reading, Status};

/// In `.clearpipe` of the project: how a worker gets here, and proves that it may.
pub const JOIN_FILE: &str = "service-worker.json";
/// Goes up when master and worker of different versions would misunderstand each other.
pub const PROTOCOL: u32 = 1;
const EVERY: Duration = Duration::from_secs(1);
/// A machine that does not answer a ping for this long is gone.
pub const PING_EVERY: Duration = Duration::from_secs(1);
pub const PING_LIMIT: Duration = Duration::from_secs(4);
/// For saying hello, and for orders.
pub const HELLO_LIMIT: Duration = Duration::from_secs(10);
/// On top of the time a service allows itself, which includes waiting for its turn.
const SPARE_TIME: Duration = Duration::from_secs(5);
const MAX_LINE: u64 = 64 << 10;
const MAX_NEWS: usize = 64 << 20;

/// The answer of a worker: status, body and type of the body.
pub type Forwarded = (u16, Bytes, HeaderValue);

#[derive(Debug, Serialize, Deserialize)]
pub struct Hello {
    pub key: String,
    pub protocol: u32,
    pub version: String,
    pub name: String,
    /// New for each start of the program.
    pub id: String,
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Welcome {
    pub refused: Option<String>,
}

/// All that a worker should run.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Orders {
    /// Services, and when each was switched on.
    pub on: Vec<(String, i64)>,
    /// Of those, the ones for which somebody chose the new design, and when.
    #[serde(default)]
    pub renew: Vec<(String, i64)>,
    /// The last [`News::number`] that arrived.
    pub got: u64,
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct News {
    /// Of the records and notes, which are told again until they have arrived.
    pub number: u64,
    pub records: Vec<Record>,
    pub notes: Vec<Note>,
    pub services: HashMap<String, Doing>,
}

/// How a service is doing on a worker.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Doing {
    pub status: Status,
    pub reading: Option<Reading>,
}

/// Something that people should hear about.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Note {
    pub targets: Vec<String>,
    pub subject: String,
    pub body: String,
}

struct Machine {
    /// New for each connection.
    number: usize,
    to: SendRequest<Full<Bytes>>,
    doing: HashMap<String, Doing>,
    calls: Arc<AtomicUsize>,
}


#[derive(Default)]
struct State {
    /// With the time at which each was switched on.
    wanted: HashMap<String, (Service, i64)>,
    renew: Vec<(String, i64)>,
    machines: BTreeMap<String, Machine>,
    connections: usize,
    /// The last news of each program, which may connect again.
    got: HashMap<String, u64>,
}

pub struct Gate {
    key: String,
    state: Mutex<State>,
    records: mpsc::UnboundedSender<Record>,
    notes: mpsc::UnboundedSender<Note>,
}

/// A call that is under way counts until it is dropped.
struct Counted(Arc<AtomicUsize>);

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Gate {
    /// Accept workers at `address`.
    pub fn open(root: &Path, address: &str, records: mpsc::UnboundedSender<Record>, notes: mpsc::UnboundedSender<Note>) -> Result<Arc<Self>> {
        let gate = Arc::new(Self { key: scheduler::fleet::random(), state: Mutex::default(), records, notes });
        let (listener, config) = scheduler::fleet::invite(root, JOIN_FILE, address, &gate.key)?;
        listener.set_nonblocking(true)?;
        let (listener, tls) = (TcpListener::from_std(listener)?, TlsAcceptor::from(config));
        let me = Arc::downgrade(&gate);
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                };
                let Some(me) = me.upgrade() else { return };
                let tls = tls.clone();
                tokio::spawn(async move {
                    if let Err(e) = me.welcome(stream, tls).await {
                        engine::log!("Worker: {e:#}");
                    }
                });
            }
        });
        Ok(gate)
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The services that run on workers, with the time at which each was switched on.
    pub fn want(&self, services: &[(Service, i64)]) {
        self.state().wanted = services.iter().map(|w| (w.0.id.clone(), w.clone())).collect();
    }

    pub fn renew(&self, chosen: Vec<(String, i64)>) {
        self.state().renew = chosen;
    }

    pub fn wanted(&self, id: &str) -> Option<(Service, i64)> {
        self.state().wanted.get(id).cloned()
    }

    pub fn has(&self, id: &str) -> bool {
        self.state().wanted.contains_key(id)
    }

    /// One worker, until its connection breaks.
    async fn welcome(&self, stream: TcpStream, tls: TlsAcceptor) -> Result<()> {
        stream.set_nodelay(true)?;
        let mut s = BufReader::new(tokio::time::timeout(HELLO_LIMIT, tls.accept(stream)).await??);
        let hello: Hello = tokio::time::timeout(HELLO_LIMIT, receive(&mut s)).await??;
        let refused = self.refuse(&hello);
        send(&mut s, &Welcome { refused: refused.clone() }).await?;
        if refused.is_some() {
            return Ok(());
        }
        let (mut to, connection) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
            .timer(TokioTimer::new())
            .keep_alive_interval(PING_EVERY)
            .keep_alive_timeout(PING_LIMIT)
            .keep_alive_while_idle(true)
            .handshake::<_, Full<Bytes>>(TokioIo::new(s))
            .await?;
        let connection = tokio::spawn(connection);
        let number = {
            let mut state = self.state();
            state.connections += 1;
            let m = Machine { number: state.connections, to: to.clone(), doing: HashMap::new(), calls: Arc::default() };
            let number = m.number;
            state.machines.insert(hello.name.clone(), m);
            number
        };
        engine::tell!("Worker “{}” is connected and can run services", hello.name);
        self.direct(&hello, number, &mut to).await;
        {
            let mut state = self.state();
            if state.machines.get(&hello.name).is_some_and(|m| m.number == number) {
                state.machines.remove(&hello.name);
            }
        }
        // Calls that it still answers may finish; without a sender the connection then closes.
        drop(to);
        engine::tell!("Worker “{}” has left", hello.name);
        let _ = connection.await;
        Ok(())
    }

    fn refuse(&self, h: &Hello) -> Option<String> {
        if h.key != self.key {
            return Some("The key is wrong; the project folder may not be the same one".into());
        }
        if h.protocol != PROTOCOL || h.version != env!("CARGO_PKG_VERSION") {
            return Some(format!("The versions differ: the Master is {}, the Worker is {}. Use the same clearpipe", env!("CARGO_PKG_VERSION"), h.version));
        }
        let taken = self.state().machines.get(&h.name).is_some_and(|m| !m.to.is_closed());
        taken.then(|| format!("There is already a Worker called “{}”. Choose another name with --name", h.name))
    }

    /// Tell a worker what to run and hear how it goes, until it is gone.
    async fn direct(&self, Hello { name, id: program, .. }: &Hello, number: usize, to: &mut SendRequest<Full<Bytes>>) {
        let mut got = self.state().got.get(program).copied().unwrap_or(0);
        loop {
            let on = self.state().wanted.iter().filter(|(_, (s, _))| s.worker.contains(name)).map(|(id, (_, since))| (id.clone(), *since)).collect();
            let renew = self.state().renew.clone();
            let Ok(Ok(news)) = tokio::time::timeout(HELLO_LIMIT, order(to, &Orders { on, renew, got })).await else { return };
            if news.number != got {
                got = news.number;
                self.state().got.insert(program.clone(), got);
                news.records.into_iter().for_each(|r| drop(self.records.send(r)));
                news.notes.into_iter().for_each(|n| drop(self.notes.send(Note { subject: format!("{} ({name})", n.subject), ..n })));
            }
            if let Some(m) = self.state().machines.get_mut(name).filter(|m| m.number == number) {
                m.doing = news.services;
            }
            tokio::time::sleep(EVERY).await;
        }
    }

    /// The machine with the fewest calls among those that are ready.
    fn choose(&self, id: &str, tried: &[String]) -> Option<(String, SendRequest<Full<Bytes>>, Counted)> {
        let s = self.state();
        let workers = &s.wanted.get(id)?.0.worker;
        let ready = |(n, m): &(&String, &Machine)| {
            workers.contains(n) && !tried.contains(n) && !m.to.is_closed() && m.doing.get(id).is_some_and(|d| d.status.state == "ready")
        };
        let (name, m) = s.machines.iter().filter(ready).min_by_key(|(_, m)| m.calls.load(Ordering::Relaxed))?;
        m.calls.fetch_add(1, Ordering::Relaxed);
        Some((name.clone(), m.to.clone(), Counted(m.calls.clone())))
    }

    /// Have a worker answer a call. When it is busy or goes away, another one gets the call: a
    /// service may always get the same call twice.
    pub async fn call(&self, id: &str, head: &Parts, body: Bytes) -> Result<(Forwarded, String), Answer> {
        let limit = self.state().wanted.get(id).map_or(SPARE_TIME, |(s, _)| s.timeout.saturating_add(SPARE_TIME));
        let (mut tried, mut busy) = (Vec::new(), None);
        while let Some((name, mut to, _counted)) = self.choose(id, &tried) {
            tried.push(name);
            let mut r = Request::builder().method(head.method.clone()).uri(format!("http://worker/service/{id}"));
            for k in [AUTHORIZATION.as_str(), "x-api-key", CONTENT_TYPE.as_str(), "soapaction"] {
                if let Some(v) = head.headers.get(k) {
                    r = r.header(k, v);
                }
            }
            let r = r.body(Full::new(body.clone())).expect("parts of a request");
            let work = async {
                to.ready().await?;
                let (head, body) = to.send_request(r).await?.into_parts();
                let id = head.headers.get("x-request-id").and_then(|v| v.to_str().ok()).unwrap_or_default().to_string();
                let kind = head.headers.get(CONTENT_TYPE).cloned().unwrap_or(HeaderValue::from_static("application/json"));
                Ok::<_, hyper::Error>(((head.status.as_u16(), body.collect().await?.to_bytes(), kind), id))
            };
            match tokio::time::timeout(limit, work).await {
                Ok(Ok((answer, id))) if answer.0 == 429 => busy = Some((answer, id)),
                Ok(Ok(answered)) => return Ok(answered),
                // It is gone.
                Ok(Err(_)) => {}
                Err(_) => return Err(Answer::error(504, "timeout", "the machine that runs the service does not answer; it is safe to send the same call again")),
            }
        }
        busy.ok_or_else(|| {
            let mut a = Answer::error(503, "no_worker", "no machine can run this service at the moment; try again later");
            a.detail = Some(if tried.is_empty() { "no Worker can run it".to_string() } else { format!("the Worker left during the calculation: {}", tried.join(", ")) });
            a
        })
    }

    /// How a service is doing on each of its workers, and all in all.
    pub fn look(&self, id: &str) -> (Vec<Place>, Doing) {
        let s = self.state();
        let Some((w, _)) = s.wanted.get(id) else { return Default::default() };
        let found: Vec<_> = w.worker.iter().map(|n| (n, s.machines.get(n).map(|m| m.doing.get(id).cloned().unwrap_or_default()))).collect();
        let place = |(name, doing): &(&String, Option<Doing>)| {
            let (state, message) = match doing {
                None => ("lost", String::new()),
                Some(Doing { reading: Some(r), .. }) if !r.problem.is_empty() => ("stuck", r.problem.clone()),
                Some(d) if d.status.state.is_empty() => ("loading", String::new()),
                Some(d) => (d.status.state.as_str(), d.status.message.clone()),
            };
            Place { worker: name.to_string(), state: state.to_string(), message }
        };
        let places: Vec<Place> = found.iter().map(place).collect();
        let doing: Vec<Doing> = found.into_iter().filter_map(|(_, d)| d).collect();
        (places.clone(), summary(id, &places, &doing))
    }
}

/// What several workers make together.
fn summary(id: &str, places: &[Place], doing: &[Doing]) -> Doing {
    let all = |state: &str| places.iter().all(|p| p.state == state);
    let state = match places.iter().find(|p| p.state != "lost") {
        None => "lost",
        _ if all("ready") => "ready",
        _ if places.iter().any(|p| p.state == "ready") => "part",
        Some(p) => &p.state,
    };
    let say = |p: &Place| match (p.state.as_str(), p.message.is_empty()) {
        ("lost", _) => Some(format!("Worker “{}” is not connected", p.worker)),
        (_, true) => None,
        _ => Some(format!("Worker “{}”: {}", p.worker, p.message)),
    };
    let message = places.iter().filter_map(say).collect::<Vec<_>>().join("\n");
    let ready = doing.iter().map(|d| &d.status).find(|s| s.state == "ready").cloned().unwrap_or_default();
    let status = Status { id: id.to_string(), state: state.to_string(), message, at: 0, ..ready };
    let readings: Vec<&Reading> = doing.iter().filter_map(|d| d.reading.as_ref()).collect();
    // Each counts the partitions that it reads.
    let waiting: Vec<u64> = readings.iter().filter_map(|r| r.behind).collect();
    let reading = (!readings.is_empty()).then(|| Reading {
        behind: (!waiting.is_empty()).then(|| waiting.iter().sum()),
        problem: String::new(),
        avro: readings.iter().flat_map(|r| r.avro.iter().cloned()).collect(),
    });
    Doing { status, reading }
}

async fn order(to: &mut SendRequest<Full<Bytes>>, orders: &Orders) -> Result<News> {
    to.ready().await?;
    let r = Request::post("http://worker/orders").body(Full::new(serde_json::to_vec(orders)?.into()))?;
    let r = to.send_request(r).await?;
    if r.status() != StatusCode::OK {
        bail!("the Worker answered {}", r.status());
    }
    let body = Limited::new(r.into_body(), MAX_NEWS).collect().await.map_err(|e| anyhow::anyhow!("{e}"))?;
    Ok(serde_json::from_slice(&body.to_bytes())?)
}

pub async fn send(to: &mut (impl AsyncWrite + Unpin), what: &impl Serialize) -> Result<()> {
    let mut line = serde_json::to_vec(what)?;
    line.push(b'\n');
    to.write_all(&line).await?;
    Ok(to.flush().await?)
}

pub async fn receive<T: for<'a> Deserialize<'a>>(from: &mut (impl AsyncBufRead + Unpin)) -> Result<T> {
    let mut line = Vec::new();
    from.take(MAX_LINE).read_until(b'\n', &mut line).await?;
    serde_json::from_slice(&line).context("the other side is not ClearPipe, or left")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn several_machines_are_summed_up() {
        let place = |w: &str, state: &str, message: &str| Place { worker: w.into(), state: state.into(), message: message.into() };
        let status = Status { state: "ready".into(), version: "3".into(), ..Default::default() };
        let one = |behind| Doing { status: status.clone(), reading: Some(Reading { behind, ..Default::default() }) };
        let d = summary("s", &[place("a", "ready", ""), place("b", "ready", "")], &[one(Some(2)), one(Some(3))]);
        assert_eq!((d.status.state.as_str(), d.status.version.as_str(), d.reading.unwrap().behind), ("ready", "3", Some(5)));
        // More machines than partitions: one has nothing to read.
        assert_eq!(summary("s", &[place("a", "ready", "")], &[one(None), one(Some(3))]).reading.unwrap().behind, Some(3));
        let d = summary("s", &[place("a", "ready", ""), place("b", "lost", "")], &[one(None)]);
        assert_eq!((d.status.state.as_str(), d.status.message.as_str()), ("part", "Worker “b” is not connected"));
        let d = summary("s", &[place("a", "lost", ""), place("b", "failed", "no key")], &[]);
        assert_eq!((d.status.state.as_str(), d.status.message.as_str()), ("failed", "Worker “a” is not connected\nWorker “b”: no key"));
        assert_eq!(summary("s", &[place("a", "lost", "")], &[]).status.state, "lost");
    }
}
