//! A service that reads a Kafka topic: takes messages in batches, computes the rules once for each
//! batch, writes the results and only then tells Kafka that the messages are dealt with.
//!
//! Messages that cannot be used go to a topic of their own. When something else is wrong, such as a
//! database that does not answer, it stops and tries the same messages again.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use connectors::avro::{Codec, Unfit};
use connectors::kafka::{Message, Outgoing, Reader, Sender};
use connectors::registry::{numbered, with_number, Content, Numbered, Registry as Schemas};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::concat_batches;
use ir::{KafkaServer, ProjectDefaults};
use rusqlite::Connection;
use serde_json::Value;
use scheduler::runner::{classify, Class};
use tokio::runtime::Handle;
use tokio::sync::mpsc;

use crate::def::{From, Send, Topics};
use crate::http::{Record, Registry};
use crate::json::{inputs_of, read_message, row_of, write_each, Refused};
use crate::mapping::Placed;
use crate::live::{kafka_server, request_id, Live, TooSlow};
use crate::serve::Teller;
use crate::store::{self, Reading};

/// How often it counts the messages that wait.
const COUNT_EVERY: Duration = Duration::from_secs(5);
const LONGEST_REST: Duration = Duration::from_secs(60);
/// Trouble that passes by itself is not worth a message to people.
const TELL_AFTER: Duration = Duration::from_secs(60);
/// Messages that were put aside are told in groups.
const TELL_BAD_EVERY: Duration = Duration::from_secs(600);
/// So many messages that fail for the same reason, and none that works, say that the messages are
/// not to blame.
const ENOUGH_FAILED: usize = 8;

type Rows = Vec<(String, RecordBatch)>;

pub struct Listener {
    pub root: PathBuf,
    pub id: String,
    pub env: String,
    pub teller: Teller,
    /// Holds how far it is: see [`crate::store`].
    pub db: PathBuf,
    /// Holds the rules as they are now; a change takes effect with the next batch.
    pub registry: Registry,
    pub records: mpsc::UnboundedSender<Record>,
    pub runtime: Handle,
    pub stop: Arc<AtomicBool>,
}

/// A message that cannot be used, and why.
struct Bad {
    n: usize,
    status: u16,
    code: &'static str,
    /// For the message that is put aside.
    reason: String,
    /// For the records, without values of the data.
    detail: String,
}

/// What came of a batch.
#[derive(Default)]
struct Done {
    send: Vec<Outgoing>,
    bad: Vec<Bad>,
}

/// Why a message cannot be read.
enum Unread {
    Bad(Refused),
    /// The message or our settings may be to blame.
    Unclear(anyhow::Error),
}

/// How the messages for one topic are written: by the schema of the topic, or else as plain JSON.
struct Wanted<'a> {
    to: &'a Send,
    key: Option<Numbered>,
    value: Option<Numbered>,
}

struct Trouble {
    since: Instant,
    tries: u32,
    told: bool,
}

struct Listening {
    l: Listener,
    db: Connection,
    reading: Reading,
    counted_at: Option<Instant>,
    trouble: Option<Trouble>,
    bad: usize,
    last_bad: String,
    bad_told_at: Option<Instant>,
}

/// Read until asked to stop, or until the service no longer reads messages.
pub fn listen(l: Listener) -> Result<()> {
    let db = store::open_file(&l.db)?;
    let mut me = Listening { l, db, reading: Reading::default(), counted_at: None, trouble: None, bad: 0, last_bad: String::new(), bad_told_at: None };
    while !me.stopped() {
        let Some(live) = me.live() else {
            std::thread::sleep(Duration::from_millis(200));
            continue;
        };
        let Some(topics) = live.service.topics.clone() else { break };
        if let Err(e) = me.session(&topics) {
            let time = me.troubled(&live, &e);
            me.sleep(time);
        }
    }
    Ok(())
}

impl Listening {
    fn stopped(&self) -> bool {
        self.l.stop.load(Ordering::Relaxed)
    }

    fn live(&self) -> Option<Arc<Live>> {
        self.l.registry.read().expect("no panic while held").get(&self.l.id).cloned().flatten()
    }

    fn sleep(&self, time: Duration) {
        let end = Instant::now() + time;
        while Instant::now() < end && !self.stopped() {
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    fn server(&self, t: &Topics) -> Result<KafkaServer> {
        let mut s = kafka_server(&self.l.root, t, &self.l.env)?;
        let here = |f: &String| self.l.root.join(f).to_string_lossy().into_owned();
        s.ca_file = s.ca_file.as_ref().map(here);
        s.certificate = s.certificate.as_ref().map(|(c, k)| (here(c), here(k)));
        Ok(s)
    }

    /// Read with one connection until it fails, or until other topics or another server are asked
    /// for.
    fn session(&mut self, topics: &Topics) -> Result<()> {
        let server = self.server(topics)?;
        let bad = topics.bad();
        let mut targets: Vec<&str> = topics.send.iter().map(|s| s.topic.as_str()).collect();
        targets.push(&bad);
        let sender = Sender::open(&server, &targets)?;
        let mut schemas = Schemas::new(&server, &ProjectDefaults::load_from_dir(&self.l.root)?.timezone)?;
        self.reading.avro.clear();
        // A service that is new starts with what arrived since it was switched on, even when it could
        // not begin at once.
        let since = if topics.from_beginning { None } else { Some(store::switched_at(&self.db, &self.l.id)?) };
        let mut reader = Reader::open(&server, &topics.group, &topics.read, since)?;
        // Until there is a record of it, the service counts as still loading.
        self.show();
        let mut batch: Vec<Message> = Vec::new();
        let mut started = Instant::now();
        let mut version = None;
        while !self.stopped() {
            let Some(live) = self.live() else { return Ok(()) };
            if version != Some(live.loaded_at) {
                let same = live.service.from == From::Kafka
                    && live.service.topics.as_ref() == Some(topics)
                    && self.server(topics)? == server;
                if !same {
                    return Ok(());
                }
                version = Some(live.loaded_at);
            }
            // After a failure, newer messages show whether these ones are to blame.
            if batch.is_empty() {
                batch = reader.read(topics.batch, topics.wait)?;
                started = Instant::now();
            } else if batch.len() < topics.batch {
                batch.extend(reader.read(topics.batch - batch.len(), topics.wait)?);
            }
            if batch.is_empty() {
                self.tell_bad(&live);
                if self.counted_at.is_none_or(|t| t.elapsed() >= COUNT_EVERY) {
                    self.count(&reader)?;
                    self.well(&live);
                }
                continue;
            }
            match self.work(&live, topics, schemas.as_mut(), &batch) {
                Ok(done) => {
                    sender.send(&done.send)?;
                    reader.done(&batch)?;
                    self.record(&live, &batch, &done.bad, started);
                    self.well(&live);
                    self.tell_bad(&live);
                    batch.clear();
                    if self.counted_at.is_none_or(|t| t.elapsed() >= COUNT_EVERY) {
                        self.count(&reader)?;
                    }
                }
                Err(e) => {
                    let time = self.troubled(&live, &e);
                    reader.rest(time, &self.l.stop)?;
                }
            }
        }
        Ok(())
    }

    /// Compute a batch. Fails when the messages are not to blame; nothing has been sent then, and
    /// what is written to databases may be written again.
    fn work(&mut self, live: &Live, topics: &Topics, mut schemas: Option<&mut Schemas>, batch: &[Message]) -> Result<Done> {
        let mut done = Done::default();
        let mut wanted = Vec::with_capacity(topics.send.len());
        for to in &topics.send {
            let mut newest = |what: &str| match &mut schemas {
                Some(s) => self.l.runtime.block_on(s.newest(&format!("{}-{what}", to.topic))),
                None => Ok(None),
            };
            let w = Wanted { to, value: newest("value")?, key: if to.key.is_some() { newest("key")? } else { None } };
            if w.value.as_ref().is_some_and(|(_, c)| matches!(**c, Content::Avro(_))) {
                self.reading.avro.insert(to.topic.clone());
            } else {
                self.reading.avro.remove(&to.topic);
            }
            wanted.push(w);
        }
        let mut odd = Vec::new();
        let mut good: Vec<(usize, Rows)> = Vec::with_capacity(batch.len());
        for (n, m) in batch.iter().enumerate() {
            let body = m.payload.as_deref().unwrap_or_default();
            let value = match self.value(body, schemas.as_deref_mut())? {
                Ok(v) => Ok(v),
                Err(Unread::Bad(r)) => Err(r),
                Err(Unread::Unclear(e)) => {
                    odd.push((Bad { n, status: 400, code: "invalid_avro", reason: e.to_string(), detail: e.to_string() }, e));
                    continue;
                }
            };
            match value.and_then(|v| rows_of(&v, &live.inputs)) {
                Ok(rows) => good.push((n, rows)),
                Err(r) => done.bad.push(Bad { n, status: 400, code: r.code, reason: r.message.clone(), detail: r.message }),
            }
        }
        let last = batch.iter().rev().filter_map(|m| m.payload.as_deref()).next().and_then(numbered);
        if last.is_some_and(|(n, _)| schemas.as_ref().is_some_and(|s| s.is_avro(n))) {
            self.reading.avro.insert(topics.read.clone());
        } else {
            self.reading.avro.remove(&topics.read);
        }
        // With several inputs, a message is a whole of its own: rows of different ones must not meet.
        let step = if live.inputs.len() == 1 { good.len().max(1) } else { 1 };
        let mut todo: Vec<&[(usize, Rows)]> = good.chunks(step).rev().collect();
        let mut worked = 0;
        while let Some(part) = todo.pop() {
            let rows = together(part)?;
            let run = self.l.runtime.block_on(Box::pin(live.run(rows, &request_id())));
            let e = match run {
                Ok(reply) => match messages(&wanted, &reply.outputs)? {
                    Ok(all) => {
                        worked += part.len();
                        done.send.extend(all);
                        continue;
                    }
                    Err(m) if part.len() == 1 => {
                        done.bad.push(Bad { n: part[0].0, status: 422, code: "does_not_fit", reason: m.clone(), detail: m });
                        continue;
                    }
                    // Halves show which message it is.
                    Err(_) => {
                        halves(part, &mut todo);
                        continue;
                    }
                },
                Err(e) => e,
            };
            let class = classify(&e);
            if e.is::<TooSlow>() || matches!(class, Class::Machine) || (class == Class::Resource && part.len() == 1) {
                return Err(e);
            }
            if part.len() > 1 {
                halves(part, &mut todo);
                continue;
            }
            let n = part[0].0;
            let bad = Bad { n, status: 422, code: "refused_by_rules", reason: format!("{e:#}"), detail: e.to_string() };
            if class == Class::Data {
                done.bad.push(bad);
            } else {
                odd.push((bad, e));
                if worked == 0 && odd.len() >= ENOUGH_FAILED {
                    break;
                }
            }
        }
        if worked == 0 {
            if let Some((_, e)) = odd.into_iter().next() {
                return Err(e);
            }
        } else {
            done.bad.extend(odd.into_iter().map(|(b, _)| b));
        }
        done.bad.sort_by_key(|b| b.n);
        for b in &done.bad {
            done.send.push(aside(&live.service.id, topics, &batch[b.n], b));
        }
        Ok(done)
    }

    /// What a message holds. Fails when the registry is not set or does not answer.
    fn value(&self, body: &[u8], schemas: Option<&mut Schemas>) -> Result<Result<Value, Unread>> {
        let Some((n, content)) = numbered(body) else { return Ok(read_message(body).map_err(Unread::Bad)) };
        let unclear = |m: String| Ok(Err(Unread::Unclear(anyhow::anyhow!(m))));
        let Some(schemas) = schemas else {
            bail!("a message has schema {n} of a schema registry; add registry = \"https://…\" to the connection");
        };
        let Some(schema) = self.l.runtime.block_on(schemas.number(n))? else {
            return unclear(format!("the registry has no schema {n}, which the message was written with"));
        };
        Ok(match &*schema {
            Content::Avro(c) => c.read(content).map_err(|m| {
                Unread::Bad(Refused { code: "invalid_avro", message: format!("the message does not follow its schema {n}: {m}") })
            }),
            Content::Json => read_message(content).map_err(Unread::Bad),
            Content::Unusable(m) => return unclear(format!("schema {n}: {m}")),
        })
    }

    fn record(&mut self, live: &Live, batch: &[Message], bad: &[Bad], started: Instant) {
        let ms = started.elapsed().as_millis() as u64;
        let mut bad = bad.iter().peekable();
        for (n, m) in batch.iter().enumerate() {
            let b = bad.next_if(|b| b.n == n);
            let request = format!("{}/{}", m.partition, m.offset);
            if let Some(b) = b {
                self.bad += 1;
                self.last_bad = format!("partition {}, offset {}: {}", m.partition, m.offset, b.detail);
            }
            let _ = self.l.records.send(Record {
                service: live.service.id.clone(),
                caller: m.topic.clone(),
                request,
                status: b.map_or(200, |b| b.status),
                code: b.map_or("ok", |b| b.code).to_string(),
                detail: b.map(|b| b.detail.clone()),
                ms,
            });
        }
    }

    fn tell_bad(&mut self, live: &Live) {
        if self.bad == 0 || self.bad_told_at.is_some_and(|t| t.elapsed() < TELL_BAD_EVERY) {
            return;
        }
        let topic = live.service.topics.as_ref().map(Topics::bad).unwrap_or_default();
        let body = format!(
            "{} messages could not be handled and are in {topic}; the others go on as usual.\nThe latest: {}\nThe reason is in the header clearpipe-error of each message.\nNo more mails of this kind for ten minutes.",
            std::mem::take(&mut self.bad), self.last_bad
        );
        self.bad_told_at = Some(Instant::now());
        self.tell(live, &format!("Service “{}” has messages it could not handle", live.service.name), body);
    }

    fn tell(&self, live: &Live, subject: &str, body: String) {
        self.l.teller.tell(live.service.alert.clone(), subject.to_string(), body);
    }

    fn count(&mut self, reader: &Reader) -> Result<()> {
        self.counted_at = Some(Instant::now());
        self.reading.behind = reader.behind()?;
        self.show();
        Ok(())
    }

    fn show(&self) {
        if let Err(e) = store::set_reading(&self.db, &self.l.id, &self.reading) {
            engine::log!("service {}: {e:#}", self.l.id);
        }
    }

    /// Something other than the messages is wrong. Returns how long to rest.
    fn troubled(&mut self, live: &Live, e: &anyhow::Error) -> Duration {
        let text = format!("{e:#}");
        let t = self.trouble.get_or_insert_with(|| Trouble { since: Instant::now(), tries: 0, told: false });
        t.tries += 1;
        let rest = Duration::from_secs(1 << t.tries.min(6)).min(LONGEST_REST);
        let first_told = !t.told && t.since.elapsed() + rest >= TELL_AFTER;
        t.told |= first_told;
        if self.reading.problem != text {
            engine::log!("service {}: {text}", self.l.id);
            self.reading.problem = text.clone();
            self.show();
        }
        if first_told {
            let body = format!("Reason: {text}\nThe messages stay in Kafka and are not lost. The service tries again every minute and goes on from where it stopped.");
            self.tell(live, &format!("Service “{}” has paused reading messages", live.service.name), body);
        }
        rest
    }

    fn well(&mut self, live: &Live) {
        let Some(t) = self.trouble.take() else { return };
        self.reading.problem.clear();
        self.show();
        if t.told {
            self.tell(live, &format!("Service “{}” is back to normal", live.service.name), "It reads messages again from where it stopped.".to_string());
        }
    }
}

fn rows_of(v: &Value, inputs: &[Placed]) -> Result<Rows, Refused> {
    match inputs {
        [one] => Ok(vec![(one.input.name.clone(), row_of(v, one)?)]),
        several => inputs_of(v, several),
    }
}

/// The first half comes first, so that messages keep their order.
fn halves<'a, T>(part: &'a [T], todo: &mut Vec<&'a [T]>) {
    let (a, b) = part.split_at(part.len() / 2);
    todo.push(b);
    todo.push(a);
}

/// The results as messages, or which value does not fit the schema of its topic. Fails when no
/// result would fit.
fn messages(wanted: &[Wanted<'_>], outputs: &[(String, Vec<RecordBatch>)]) -> Result<Result<Vec<Outgoing>, String>> {
    let mut all = Vec::new();
    for w in wanted {
        let topic = &w.to.topic;
        for b in outputs.iter().filter(|(n, _)| *n == w.to.output).flat_map(|(_, b)| b) {
            for (key, body) in write_each(b, w.to.key.as_deref())? {
                let value = encode(w.value.as_ref(), &body, |c| match serde_json::from_slice(&body) {
                    Ok(Value::Object(row)) => c.write(&row),
                    _ => unreachable!("a row is an object"),
                });
                let key = key.map(|k| {
                    let text = k.clone().into_bytes();
                    // As JSON a key is text in quotes.
                    let json = Value::from(k.clone()).to_string();
                    match &w.key {
                        None => Ok(text),
                        some => encode(some.as_ref(), json.as_bytes(), |c| c.write_value(&k.into())),
                    }
                });
                match (key.transpose(), value) {
                    (Ok(key), Ok(value)) => {
                        all.push(Outgoing { topic: topic.clone(), key, payload: Some(value), headers: Vec::new() });
                    }
                    (Err(Unfit::Value(m)), _) => return Ok(Err(format!("topic '{topic}', key: {m}"))),
                    (_, Err(Unfit::Value(m))) => return Ok(Err(format!("topic '{topic}': {m}"))),
                    (Err(Unfit::Schema(m)), _) | (_, Err(Unfit::Schema(m))) => {
                        bail!("output '{}' does not go with the schema of topic '{topic}': {m}", w.to.output)
                    }
                }
            }
        }
    }
    Ok(Ok(all))
}

fn encode(schema: Option<&Numbered>, json: &[u8], avro: impl FnOnce(&Codec) -> Result<Vec<u8>, Unfit>) -> Result<Vec<u8>, Unfit> {
    let Some((n, schema)) = schema else { return Ok(json.to_vec()) };
    match &**schema {
        Content::Avro(c) => Ok(with_number(*n, &avro(c)?)),
        Content::Json => Ok(with_number(*n, json)),
        Content::Unusable(m) => Err(Unfit::Schema(m.clone())),
    }
}

/// The rows of several messages as one table for each input.
fn together(part: &[(usize, Rows)]) -> Result<Rows> {
    if let [(_, one)] = part {
        return Ok(one.clone());
    }
    let Some((_, first)) = part.first() else { bail!("no messages") };
    let one = |(i, (name, b)): (usize, &(String, RecordBatch))| {
        let all = part.iter().map(|(_, rows)| &rows[i].1);
        Ok((name.clone(), concat_batches(&b.schema(), all).context("messages of one batch")?))
    };
    first.iter().enumerate().map(one).collect()
}

/// The message as it came, with the reason in its headers.
fn aside(id: &str, topics: &Topics, m: &Message, b: &Bad) -> Outgoing {
    let mut headers = m.headers.clone();
    let reason = format!("{}: {}", b.code, b.reason);
    let place = [("partition", m.partition.to_string()), ("offset", m.offset.to_string())];
    let ours = [("service", id.to_string()), ("error", reason), ("topic", m.topic.clone())].into_iter().chain(place);
    headers.extend(ours.map(|(k, v)| (format!("clearpipe-{k}"), Some(v.into_bytes()))));
    Outgoing { topic: topics.bad(), key: m.key.clone(), payload: m.payload.clone(), headers }
}
