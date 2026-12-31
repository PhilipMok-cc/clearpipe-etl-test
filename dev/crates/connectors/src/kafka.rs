//! Reading and writing Kafka topics.
//!
//! A [`Reader`] belongs to a group, whose position in the topic Kafka remembers. The position only
//! moves when [`Reader::done`] says that messages are dealt with, so nothing is lost when this
//! program ends half way; the same messages then arrive again.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use base64::Engine;
use ir::KafkaServer;
use rdkafka::client::ClientContext;
use rdkafka::config::{ClientConfig, RDKafkaLogLevel};
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext};
use rdkafka::error::{KafkaError, KafkaResult, RDKafkaErrorCode};
use rdkafka::message::{BorrowedMessage, DeliveryResult, Header, Headers, Message as _, OwnedHeaders};
use rdkafka::producer::{BaseProducer, BaseRecord, Producer, ProducerContext};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};

/// For questions to the cluster.
const ASK: Duration = Duration::from_secs(10);
/// How long a message may take to be stored by the cluster, its own retries included.
const SEND_LIMIT: Duration = Duration::from_secs(30);
/// The most bytes of messages that are held at a time, whatever their number.
const HOLD_BYTES: usize = 32 << 20;

#[derive(Debug, Clone, PartialEq)]
pub struct Message {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub key: Option<Vec<u8>>,
    /// Messages may be empty.
    pub payload: Option<Vec<u8>>,
    pub headers: Vec<(String, Option<Vec<u8>>)>,
}

/// A message to write.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Outgoing {
    pub topic: String,
    pub key: Option<Vec<u8>>,
    pub payload: Option<Vec<u8>>,
    pub headers: Vec<(String, Option<Vec<u8>>)>,
}

/// Keeps what the library says by the way, such as why the server refuses the password.
#[derive(Clone, Default)]
struct Ears {
    trouble: Arc<Mutex<Option<String>>>,
    unsent: Arc<Mutex<Option<String>>>,
}

impl ClientContext for Ears {
    fn log(&self, _: RDKafkaLogLevel, _: &str, _: &str) {}

    fn error(&self, _: KafkaError, reason: &str) {
        let mut t = self.trouble.lock().unwrap();
        // That no server can be reached says less than why.
        if t.is_none() || !reason.contains("brokers are down") {
            *t = Some(reason.to_string());
        }
    }
}

impl ConsumerContext for Ears {}

impl ProducerContext for Ears {
    type DeliveryOpaque = ();

    fn delivery(&self, r: &DeliveryResult<'_>, (): ()) {
        if let Err((e, m)) = r {
            self.unsent.lock().unwrap().get_or_insert_with(|| format!("topic '{}': {e}", m.topic()));
        }
    }
}

fn settings(s: &KafkaServer) -> Result<ClientConfig> {
    let mut c = ClientConfig::new();
    c.set("bootstrap.servers", s.brokers.join(","));
    c.set("client.id", "clearpipe");
    c.set("security.protocol", match (s.tls, s.user.is_some()) {
        (true, true) => "SASL_SSL",
        (true, false) => "SSL",
        (false, true) => "SASL_PLAINTEXT",
        (false, false) => "PLAINTEXT",
    });
    if let Some(user) = &s.user {
        let password = std::env::var(&s.password_env)
            .ok()
            .filter(|p| !p.is_empty())
            .with_context(|| format!("connection '{}' needs its password in the environment variable {}", s.name, s.password_env))?;
        c.set("sasl.mechanism", s.auth.mechanism()).set("sasl.username", user).set("sasl.password", password);
    }
    if s.tls {
        c.set("ssl.ca.pem", trusted(s)?);
    }
    if let Some((cert, key)) = s.certificate.as_ref().filter(|_| s.tls) {
        for f in [cert, key] {
            std::fs::metadata(f).with_context(|| format!("connection '{}': cannot read '{f}'", s.name))?;
        }
        c.set("ssl.certificate.location", cert).set("ssl.key.location", key);
    }
    Ok(c)
}

/// The authorities that this machine trusts, and the one of the connection.
fn trusted(s: &KafkaServer) -> Result<String> {
    let mut all = String::new();
    for c in rustls_native_certs::load_native_certs().certs {
        let text = base64::engine::general_purpose::STANDARD.encode(&c);
        all += "-----BEGIN CERTIFICATE-----\n";
        for line in text.as_bytes().chunks(64) {
            all += std::str::from_utf8(line).expect("base64 is ASCII");
            all += "\n";
        }
        all += "-----END CERTIFICATE-----\n";
    }
    if let Some(f) = &s.ca_file {
        all += &std::fs::read_to_string(f).with_context(|| format!("connection '{}': cannot read ca_file '{f}'", s.name))?;
    }
    Ok(all)
}

fn failed(name: &str, ears: &Ears, e: &KafkaError) -> anyhow::Error {
    match ears.trouble.lock().unwrap().take() {
        Some(t) => anyhow::anyhow!("connection '{name}': {e} ({t})"),
        None => anyhow::anyhow!("connection '{name}': {e}"),
    }
}

/// The partitions of a topic that must exist. `hear` lets the library say what it knows.
fn partitions(client: &rdkafka::client::Client<Ears>, name: &str, ears: &Ears, topic: &str, hear: impl Fn()) -> Result<Vec<i32>> {
    let found = client.fetch_metadata(Some(topic), ASK).map_err(|e| {
        hear();
        failed(name, ears, &e)
    })?;
    let t = found.topics().first().filter(|t| t.name() == topic);
    match t.and_then(|t| t.error()) {
        Some(e) if RDKafkaErrorCode::from(e) == RDKafkaErrorCode::TopicAuthorizationFailed => {
            bail!("connection '{name}': no permission for the topic '{topic}'")
        }
        Some(e) if RDKafkaErrorCode::from(e) != RDKafkaErrorCode::UnknownTopicOrPartition => {
            bail!("connection '{name}': topic '{topic}': {}", RDKafkaErrorCode::from(e))
        }
        _ => {}
    }
    let all: Vec<i32> = t.map(|t| t.partitions().iter().map(|p| p.id()).collect()).unwrap_or_default();
    if all.is_empty() {
        bail!("connection '{name}': there is no topic '{topic}'; create it first");
    }
    Ok(all)
}

/// Sign in and ask who is there.
pub fn reach(s: &KafkaServer) -> Result<()> {
    let ears = Ears::default();
    let producer: BaseProducer<Ears> = settings(s)?.create_with_context(ears.clone()).with_context(|| format!("connection '{}'", s.name))?;
    let found = producer.client().fetch_metadata(None, ASK);
    found.map(|_| ()).map_err(|e| {
        producer.poll(Duration::from_millis(100));
        failed(&s.name, &ears, &e)
    })
}

pub struct Reader {
    name: String,
    topic: String,
    consumer: BaseConsumer<Ears>,
    ears: Ears,
    /// Messages that arrived while none were wanted.
    held: Vec<Message>,
}

impl Reader {
    /// Join `group`. A group that is new to the topic starts with the messages that arrived `since`
    /// that time, in milliseconds, or with the oldest ones when it is `None`.
    pub fn open(s: &KafkaServer, group: &str, topic: &str, since: Option<i64>) -> Result<Self> {
        let ears = Ears::default();
        let consumer: BaseConsumer<Ears> = settings(s)?
            .set("group.id", group)
            .set("enable.auto.commit", "false")
            // For partitions that are added later, and for messages that were deleted before they
            // were read. A new group gets its position below.
            .set("auto.offset.reset", "earliest")
            // How long the partitions of a program that ended without a word stay with it.
            .set("session.timeout.ms", "15000")
            // The time to deal with one batch, retries included, is limited elsewhere.
            .set("max.poll.interval.ms", "3600000")
            .create_with_context(ears.clone())
            .with_context(|| format!("connection '{}'", s.name))?;
        let r = Self { name: s.name.clone(), topic: topic.to_string(), consumer, ears, held: Vec::new() };
        let all = partitions(r.consumer.client(), &r.name, &r.ears, topic, || drop(r.consumer.poll(Duration::from_millis(100))))?;
        if let Some(time) = since {
            r.start_at(&all, time).map_err(|e| failed(&r.name, &r.ears, &e))?;
        }
        r.consumer.subscribe(&[topic]).map_err(|e| failed(&r.name, &r.ears, &e))?;
        Ok(r)
    }

    /// Written down at once: messages that arrive before the first batch is done would otherwise be
    /// skipped if the program ended in between.
    fn start_at(&self, partitions: &[i32], time: i64) -> KafkaResult<()> {
        let mut at = TopicPartitionList::new();
        for p in partitions {
            at.add_partition(&self.topic, *p);
        }
        let known = self.consumer.committed_offsets(at, ASK)?;
        if known.elements().iter().any(|e| matches!(e.offset(), Offset::Offset(_))) {
            return Ok(());
        }
        let mut times = TopicPartitionList::new();
        for p in partitions {
            times.add_partition_offset(&self.topic, *p, Offset::Offset(time))?;
        }
        let found = self.consumer.offsets_for_times(times, ASK)?;
        let mut start = TopicPartitionList::new();
        for e in found.elements() {
            let p = e.partition();
            let offset = match e.offset() {
                Offset::Offset(o) => o,
                // Nothing has arrived since.
                _ => self.consumer.fetch_watermarks(&self.topic, p, ASK)?.1,
            };
            start.add_partition_offset(&self.topic, p, Offset::Offset(offset))?;
        }
        self.consumer.commit(&start, CommitMode::Sync)
    }

    /// Up to `max` messages; the wait ends `wait` after the first. None when nothing arrives for a
    /// moment.
    pub fn read(&mut self, max: usize, wait: Duration) -> Result<Vec<Message>> {
        let rest = self.held.split_off(self.held.len().min(max));
        let mut out = std::mem::replace(&mut self.held, rest);
        let mut bytes: usize = out.iter().map(size).sum();
        let mut end = Instant::now() + if out.is_empty() { Duration::from_millis(250) } else { wait };
        while out.len() < max && bytes < HOLD_BYTES {
            let left = end.saturating_duration_since(Instant::now());
            match self.consumer.poll(left) {
                None if left.is_zero() => break,
                None => {}
                Some(Err(e)) => return Err(failed(&self.name, &self.ears, &e)),
                Some(Ok(m)) => {
                    if out.is_empty() {
                        end = Instant::now() + wait;
                    }
                    let m = owned(&m);
                    bytes += size(&m);
                    out.push(m);
                }
            }
        }
        Ok(out)
    }

    /// Let time pass without reading on, but keep the place in the group.
    pub fn rest(&mut self, time: Duration, stop: &AtomicBool) -> Result<()> {
        let end = Instant::now() + time;
        let trouble = |r: &Self, e: KafkaError| failed(&r.name, &r.ears, &e);
        let pause = |r: &Self| r.consumer.assignment().and_then(|a| r.consumer.pause(&a));
        pause(self).map_err(|e| trouble(self, e))?;
        while Instant::now() < end && !stop.load(Ordering::Relaxed) {
            match self.consumer.poll(Duration::from_millis(100)) {
                None => {}
                Some(Err(e)) => return Err(trouble(self, e)),
                Some(Ok(m)) => {
                    // From a partition that another member of the group left to this one.
                    self.held.push(owned(&m));
                    pause(self).map_err(|e| trouble(self, e))?;
                }
            }
        }
        self.consumer.assignment().and_then(|a| self.consumer.resume(&a)).map_err(|e| trouble(self, e))
    }

    /// These messages are dealt with and need not arrive again.
    pub fn done(&self, messages: &[Message]) -> Result<()> {
        let work = || -> KafkaResult<()> {
            let mut next: BTreeMap<i32, i64> = BTreeMap::new();
            for m in messages {
                let n = next.entry(m.partition).or_default();
                *n = (*n).max(m.offset + 1);
            }
            // Others may be ahead already with partitions that have moved to them.
            let mine = self.consumer.assignment()?;
            let mut at = TopicPartitionList::new();
            for (p, n) in next.into_iter().filter(|(p, _)| mine.find_partition(&self.topic, *p).is_some()) {
                at.add_partition_offset(&self.topic, p, Offset::Offset(n))?;
            }
            if at.count() == 0 {
                return Ok(());
            }
            self.consumer.commit(&at, CommitMode::Sync)
        };
        work().map_err(|e| failed(&self.name, &self.ears, &e))
    }

    /// How many messages of this member's partitions are not dealt with yet; `None` while it has no
    /// partitions.
    pub fn behind(&self) -> Result<Option<u64>> {
        let work = || -> KafkaResult<Option<u64>> {
            let mine = self.consumer.assignment()?;
            if mine.count() == 0 {
                // Still say whether the cluster can be reached.
                return self.consumer.fetch_metadata(Some(&self.topic), ASK).map(|_| None);
            }
            let mut n = 0;
            for e in self.consumer.committed_offsets(mine, ASK)?.elements() {
                let (first, end) = self.consumer.fetch_watermarks(&self.topic, e.partition(), ASK)?;
                let at = match e.offset() {
                    Offset::Offset(o) => o.max(first),
                    _ => first,
                };
                n += u64::try_from(end - at).unwrap_or(0);
            }
            Ok(Some(n))
        };
        work().map_err(|e| failed(&self.name, &self.ears, &e))
    }
}

fn size(m: &Message) -> usize {
    m.payload.as_ref().map_or(0, Vec::len) + m.key.as_ref().map_or(0, Vec::len)
}

fn owned(m: &BorrowedMessage<'_>) -> Message {
    let headers = m.headers().map(|h| h.iter().map(|h| (h.key.to_string(), h.value.map(<[u8]>::to_vec))).collect());
    Message {
        topic: m.topic().to_string(),
        partition: m.partition(),
        offset: m.offset(),
        key: m.key().map(<[u8]>::to_vec),
        payload: m.payload().map(<[u8]>::to_vec),
        headers: headers.unwrap_or_default(),
    }
}

pub struct Sender {
    name: String,
    producer: BaseProducer<Ears>,
    ears: Ears,
}

impl Sender {
    /// `topics` must exist.
    pub fn open(s: &KafkaServer, topics: &[&str]) -> Result<Self> {
        let ears = Ears::default();
        let producer: BaseProducer<Ears> = settings(s)?
            .set("enable.idempotence", "true")
            .set("message.timeout.ms", SEND_LIMIT.as_millis().to_string())
            // The topic has its own limit.
            .set("message.max.bytes", "100000000")
            .create_with_context(ears.clone())
            .with_context(|| format!("connection '{}'", s.name))?;
        for t in topics {
            partitions(producer.client(), &s.name, &ears, t, || {
                producer.poll(Duration::from_millis(100));
            })?;
        }
        Ok(Self { name: s.name.clone(), producer, ears })
    }

    /// Returns when the cluster has stored all of them.
    pub fn send(&self, messages: &[Outgoing]) -> Result<()> {
        for m in messages {
            let mut headers = OwnedHeaders::new_with_capacity(m.headers.len());
            for (key, value) in &m.headers {
                headers = headers.insert(Header { key, value: value.as_ref() });
            }
            let mut r = BaseRecord::<Vec<u8>, Vec<u8>>::to(&m.topic).headers(headers);
            r.key = m.key.as_ref();
            r.payload = m.payload.as_ref();
            while let Err((e, again)) = self.producer.send(r) {
                if e.rdkafka_error_code() != Some(RDKafkaErrorCode::QueueFull) {
                    return Err(failed(&self.name, &self.ears, &e)).with_context(|| format!("topic '{}'", m.topic));
                }
                self.producer.poll(Duration::from_millis(100));
                r = again;
            }
        }
        self.producer.flush(SEND_LIMIT + ASK).map_err(|e| failed(&self.name, &self.ears, &e))?;
        match self.ears.unsent.lock().unwrap().take() {
            Some(e) => bail!("connection '{}': {e}", self.name),
            None => Ok(()),
        }
    }
}
