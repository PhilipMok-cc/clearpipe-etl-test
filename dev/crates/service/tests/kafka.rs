//! Messages from a topic to the results. Needs a broker that allows to create topics:
//! `CLEARPIPE_TEST_KAFKA=localhost:9092 cargo test -p service --test kafka -- --ignored`
//!
//! The test of Avro also needs a schema registry: `CLEARPIPE_TEST_REGISTRY=http://localhost:8081`

use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use connectors::avro::Codec;
use connectors::kafka::{Message, Outgoing, Reader, Sender};
use connectors::registry::{numbered, with_number};
use ir::KafkaServer;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::ClientConfig;
use service::http::Record;
use service::listen::{listen, Listener};
use service::live::{check, Live};
use service::serve::Teller;
use service::store;
use serde_json::{json, Value};
use tokio::sync::mpsc;

const RULES: &str = r#"~~~~toml pipeline
id = "rules"
version = "1"
outputs = { high = "split.high", low = "split.low" }

[params]
limit = { type = "int", default = "100" }

[input.txn]
id = "string!"
amt = "decimal(18, 2)!"
ccy = "string!"
~~~~

~~~~toml node
id = "fx"
type = "source.file"
uri = "fx.csv"

[schema]
ccy = "string!"
rate = "int64!"
~~~~

~~~~toml node
id = "rated"
type = "transform.lookup"
main = "txn"
ref = "fx"
keys = ["ccy"]
on_miss = "fail_job"
~~~~

~~~~toml node
id = "split"
type = "transform.map"
input = "rated"

[outputs.high]
when = "amt >= $limit"

[outputs.low]
otherwise = true
~~~~

#### Mapping: `split.high`

| target | type | expr |
| --- | --- | --- |
| id | string | id |
| amt | decimal(18, 2) | amt |

#### Mapping: `split.low`

| target | type | expr |
| --- | --- | --- |
| id | string | id |
"#;

struct Bank {
    dir: tempfile::TempDir,
    server: KafkaServer,
    /// Keeps the topics of different runs apart.
    mark: String,
}

impl Bank {
    async fn new(rules: &str, more: &str) -> Self {
        let brokers = std::env::var("CLEARPIPE_TEST_KAFKA").expect("set CLEARPIPE_TEST_KAFKA=host:port");
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let mark = format!("t{}-{}", store::now(), NEXT.fetch_add(1, Ordering::Relaxed));
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        fs::create_dir_all(root.join("services")).unwrap();
        fs::write(root.join("connections.toml"), format!("[dev.bank]\ntype = \"kafka\"\nbrokers = \"{brokers}\"\n")).unwrap();
        let fx = root.join("fx.csv").display().to_string().replace('\\', "/");
        fs::write(root.join("rules.pipe.md"), rules.replace("fx.csv", &fx)).unwrap();
        fs::write(root.join("fx.csv"), "ccy,rate\nHKD,1\n").unwrap();
        fs::write(
            root.join("services/txn.svc.md"),
            format!(
                "# 交易\n\n~~~~toml service\nid = \"txn\"\npipe = \"rules.pipe.md\"\nfrom = \"kafka\"\nread = \"{mark}.in\"\ngroup = \"{mark}\"\n{more}\n\
                 [send]\nhigh = {{ topic = \"{mark}.high\", key = \"id\" }}\nlow = \"{mark}.low\"\n~~~~\n"
            ),
        )
        .unwrap();
        let admin: AdminClient<DefaultClientContext> = ClientConfig::new().set("bootstrap.servers", &brokers).create().unwrap();
        let names: Vec<String> = ["in", "in.bad", "high", "low"].iter().map(|t| format!("{mark}.{t}")).collect();
        let topics: Vec<NewTopic<'_>> = names.iter().map(|n| NewTopic::new(n, 1, TopicReplication::Fixed(1))).collect();
        for r in admin.create_topics(&topics, &AdminOptions::new()).await.unwrap() {
            r.unwrap();
        }
        let server = ir::load_kafka_servers(root, "dev").unwrap().remove("bank").unwrap();
        store::enable(&store::open(root).unwrap(), "txn", true).unwrap();
        Self { dir, server, mark }
    }

    fn root(&self) -> &Path {
        self.dir.path()
    }

    fn topic(&self, t: &str) -> String {
        format!("{}.{t}", self.mark)
    }

    fn send(&self, bodies: &[impl AsRef<[u8]>]) {
        let topic = self.topic("in");
        let all: Vec<_> = bodies
            .iter()
            .map(|b| Outgoing { topic: topic.clone(), payload: Some(b.as_ref().to_vec()), ..Outgoing::default() })
            .collect();
        Sender::open(&self.server, &[&topic]).unwrap().send(&all).unwrap();
    }

    /// Everything in a topic, once there are `n` messages.
    fn read(&self, t: &str, n: usize) -> Vec<Message> {
        let mut r = Reader::open(&self.server, &format!("{}-{t}-{}", self.mark, store::now()), &self.topic(t), None).unwrap();
        let end = Instant::now() + Duration::from_secs(30);
        let mut all = Vec::new();
        while all.len() < n && Instant::now() < end {
            all.extend(r.read(1000, Duration::from_millis(100)).unwrap());
        }
        all
    }

    /// Serve until `n` messages are dealt with.
    async fn serve(&self, n: usize) -> Vec<Record> {
        let all = self.serve_for(n, Duration::from_secs(40)).await;
        assert!(all.len() >= n, "only {} of {n} messages were dealt with", all.len());
        all
    }

    /// Serve until `n` messages are dealt with, or none for so long.
    async fn serve_for(&self, n: usize, longest: Duration) -> Vec<Record> {
        let live = Live::load(self.root(), "txn", "dev", 256).await.unwrap();
        let (records, mut received) = mpsc::unbounded_channel();
        let stop = Arc::new(AtomicBool::new(false));
        let l = Listener {
            root: self.root().to_path_buf(),
            id: "txn".to_string(),
            env: "dev".to_string(),
            teller: Teller::Here(None),
            db: self.root().join(store::FILE),
            registry: Arc::new(RwLock::new(HashMap::from([("txn".to_string(), Some(Arc::new(live)))]))),
            records,
            runtime: tokio::runtime::Handle::current(),
            stop: stop.clone(),
        };
        let thread = tokio::task::spawn_blocking(move || listen(l));
        let mut all = Vec::new();
        while all.len() < n {
            let Ok(next) = tokio::time::timeout(longest, received.recv()).await else { break };
            all.push(next.unwrap());
        }
        stop.store(true, Ordering::Relaxed);
        thread.await.unwrap().unwrap();
        all
    }
}

fn text(m: &Message) -> String {
    String::from_utf8(m.payload.clone().unwrap()).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka"]
async fn every_message_has_a_result() {
    let bank = Bank::new(RULES, "").await;
    assert_eq!(check(bank.root(), "txn", "dev"), Vec::<String>::new());
    // Sent after the service was switched on, but before it reads.
    let mut all: Vec<String> = (0..2000).map(|n| format!("{{\"id\":\"t{n}\",\"amt\":\"{n}.00\",\"ccy\":\"HKD\",\"more\":1}}")).collect();
    all[1500] = "{\"id\":\"t1500\",\"ccy\":\"HKD\"}".to_string();
    all[1600] = "no json".to_string();
    all[1700] = all[1700].replace("HKD", "EUR");
    bank.send(&all);
    let records = bank.serve(2000).await;
    let bad: Vec<_> = records.iter().filter(|r| r.status != 200).map(|r| (r.request.as_str(), r.code.as_str())).collect();
    assert_eq!(bad, [("0/1500", "missing_column"), ("0/1600", "invalid_json"), ("0/1700", "refused_by_rules")]);

    let high = bank.read("high", 1897);
    assert_eq!(high.len(), 1897);
    assert_eq!((text(&high[0]).as_str(), high[0].key.as_deref()), ("{\"id\":\"t100\",\"amt\":\"100.00\"}", Some(b"t100".as_slice())));
    let ids: Vec<u32> = high.iter().map(|m| String::from_utf8_lossy(&m.key.clone().unwrap())[1..].parse().unwrap()).collect();
    assert!(ids.is_sorted(), "messages keep their order");
    assert_eq!(bank.read("low", 100).len(), 100);
    let aside = bank.read("in.bad", 3);
    assert_eq!(text(&aside[1]), "no json");
    let header = |k: &str| aside[1].headers.iter().find(|(n, _)| n == k).map(|(_, v)| String::from_utf8(v.clone().unwrap()).unwrap());
    assert_eq!(header("clearpipe-offset").as_deref(), Some("1600"));
    assert!(header("clearpipe-error").unwrap().starts_with("invalid_json: "));

    // It goes on where it stopped.
    bank.send(&["{\"id\":\"x\",\"amt\":\"1.00\",\"ccy\":\"HKD\"}".to_string()]);
    let records = bank.serve(1).await;
    assert_eq!((records.len(), records[0].request.as_str()), (1, "0/2000"));
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka"]
async fn rows_of_several_inputs_do_not_meet() {
    let rules = RULES.replacen("[input.txn]", "[input.day]\nnote = \"string\"\n\n[input.txn]", 1);
    let bank = Bank::new(&rules, "start = \"beginning\"").await;
    let one = |id: &str| format!("{{\"txn\":[{{\"id\":\"{id}\",\"amt\":\"500.00\",\"ccy\":\"HKD\"}}],\"day\":[]}}");
    bank.send(&[one("a"), one("a"), "{\"txn\":[]}".to_string()]);
    let records = bank.serve(3).await;
    assert_eq!(records.iter().map(|r| r.status).collect::<Vec<_>>(), [200, 200, 400]);
    assert_eq!(bank.read("high", 2).len(), 2);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka and a schema registry"]
async fn avro_goes_in_and_out_by_the_registry() {
    let bank = Bank::new(RULES, "").await;
    let url = std::env::var("CLEARPIPE_TEST_REGISTRY").expect("set CLEARPIPE_TEST_REGISTRY=http://host:port");
    let register = |subject: &str, fields: Value| {
        let schema = json!({ "type": "record", "name": "Txn", "fields": fields }).to_string();
        let r = ureq::post(format!("{url}/subjects/{}/versions", bank.topic(subject))).header("Content-Type", "application/json");
        let answer = r.send(json!({ "schema": schema }).to_string()).unwrap().body_mut().read_to_string().unwrap();
        let answer: Value = serde_json::from_str(&answer).unwrap();
        (answer["id"].as_i64().unwrap() as i32, Codec::new(&schema, &[], "Asia/Hong_Kong").unwrap())
    };
    let amount = |p: u32| json!({ "type": "bytes", "logicalType": "decimal", "precision": p, "scale": 2 });
    let (n, incoming) = register("in-value", json!([
        { "name": "id", "type": "string" }, { "name": "amt", "type": ["null", amount(18)] }, { "name": "ccy", "type": "string" }, { "name": "more", "type": "long" },
    ]));
    let (high_n, high) = register("high-value", json!([
        { "name": "amt", "type": amount(5) }, { "name": "id", "type": "string" }, { "name": "note", "type": ["null", "string"], "default": null },
    ]));
    let avro = |id: &str, amt: Value| {
        let row = json!({ "id": id, "amt": amt, "ccy": "HKD", "more": 1 });
        with_number(n, &incoming.write(row.as_object().unwrap()).unwrap())
    };
    let one = avro("a", "150.25".into());

    // Without the registry the messages are not to blame, so none is put aside.
    let connection = fs::read_to_string(bank.root().join("connections.toml")).unwrap();
    let send = [
        one.clone(), b"{\"id\":\"b\",\"amt\":\"200.00\",\"ccy\":\"HKD\"}".to_vec(), one[..8].to_vec(), with_number(i32::MAX, &one[5..]),
        avro("c", "1.00".into()), avro("d", "1000.00".into()), avro("e", Value::Null), avro("f", "999.99".into()),
    ];
    bank.send(&send);
    assert!(bank.serve_for(1, Duration::from_secs(4)).await.is_empty());
    let why = store::reading(&store::open(bank.root()).unwrap(), "txn").unwrap().unwrap().problem;
    assert!(why.contains("add registry"), "{why}");

    fs::write(bank.root().join("connections.toml"), format!("{connection}registry = \"http://127.0.0.1:1, {url}/\"\n")).unwrap();
    let records = bank.serve(8).await;
    let codes: Vec<_> = records.iter().map(|r| r.code.as_str()).collect();
    assert_eq!(codes, ["ok", "ok", "invalid_avro", "invalid_avro", "ok", "does_not_fit", "missing_value", "ok"], "{records:?}");

    let out = bank.read("high", 3);
    let rows: Vec<Value> = out.iter().map(|m| {
        let (n, content) = numbered(m.payload.as_deref().unwrap()).unwrap();
        assert_eq!(n, high_n);
        high.read(content).unwrap()
    }).collect();
    let row = |id: &str, amt: &str| json!({ "id": id, "amt": amt, "note": null });
    assert_eq!(rows, [row("a", "150.25"), row("b", "200.00"), row("f", "999.99")]);
    assert_eq!(out[0].key.as_deref(), Some(b"a".as_slice()), "a key without a schema stays text");
    assert_eq!(text(&bank.read("low", 1)[0]), "{\"id\":\"c\"}", "a topic without a schema gets JSON");
    assert_eq!(bank.read("in.bad", 4)[1].payload.as_ref(), Some(&send[3]), "put aside as it came");
}
