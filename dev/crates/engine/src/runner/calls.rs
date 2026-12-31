//! `sink.file` with `body`: each row is given to a REST or SOAP service, once.
//!
//! Everything about the rows is checked before the run publishes. They are sent after the tables are
//! written but before these are made permanent, so a run that stops while sending changes nothing
//! else and can be made again. What was sent is kept in [`super::sent`]; the next run leaves it out.

use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Write};

use connectors::remote::{Remote, Sending};
use ir::{RemoteFile, Sent};
use serde::{Deserialize, Serialize};

use super::each::{columns_at, told, Requests};
use super::sent::{Ledger, Service, State};
use super::*;

/// Rows a service refused before it is thought to refuse everything.
const MOST_REFUSED: usize = 100;
/// Rows named in a message.
const SHOWN: usize = 10;

/// Rows of one node that are ready to be sent.
#[derive(Debug)]
pub(super) struct Calls {
    stage_id: String,
    connection: String,
    soap: Option<String>,
    ledger: Ledger,
    /// One [`Call`] on each line.
    file: PathBuf,
    _dir: Temporary,
    before: usize,
}

#[derive(Debug, Serialize, Deserialize)]
struct Call {
    number: String,
    /// The key, for the ledger and for messages.
    key: String,
    told: String,
    values: String,
    path: String,
    body: String,
}

pub(super) fn service(stage: &StageNode, to: &RemoteFile) -> Service {
    let uri = stage.path_templates().first().copied().unwrap_or_default().to_string();
    Service { connection: to.connection.clone(), uri, soap: to.sent.as_ref().and_then(|s| s.soap.clone()).unwrap_or_default() }
}

fn what_to_do(resolved: &ResolvedParams, name: &str) -> String {
    let env = resolved.sys.get("env").map_or("dev", String::as_str);
    format!(
        "Ask the other side about each such row, then settle it in Monitor; or list them with 'clearpipe sent list --env {env}' and run \
         'clearpipe sent arrived {name} KEY --env {env}' or 'clearpipe sent again {name} KEY --env {env}' for each"
    )
}

fn some(list: &[String], all: usize) -> String {
    let more = if all > list.len() { format!("; and {} more", all - list.len()) } else { String::new() };
    format!("[{}]{more}", list.join("; "))
}

impl Executor<'_> {
    /// Write the requests for all rows that are not sent yet.
    pub(super) async fn prepare_calls(&mut self, stage: &StageNode) -> Result<u64> {
        let StageKind::SinkCall { input, keys, .. } = &stage.kind else { unreachable!("called for these sinks only") };
        let to = stage.remote.as_ref().context("'connection' is missing")?;
        let server = remote::file_server(self.resolved, &to.connection)?;
        if server.type_name() != "http" {
            bail!("'body' sends rows to a REST or SOAP service, and connection '{}' is of type {}", to.connection, server.type_name());
        }
        if self.resolved.state_dir.as_os_str().is_empty() {
            bail!("rows can only be sent in a run of a project, which remembers what was sent");
        }
        let service = service(stage, to);
        let ledger = Ledger::open(&self.resolved.state_dir, &service)?;
        let unknown = ledger.unknown();
        if !unknown.is_empty() {
            bail!(
                "SEND_UNKNOWN: it is not known whether {} rows of an earlier run have arrived, so nothing is sent. {}",
                unknown.len(),
                what_to_do(self.resolved, &service.name())
            );
        }

        let mut read = self.open(input).await?;
        let schema = read.schema();
        let asks = Requests::new(stage, to, &schema, self.resolved)?;
        let places = columns_at(&schema, keys)?;
        let hidden = self.pii.columns_for(input);
        let dir = Temporary::new("clearpipe-out-").context("cannot make a temporary folder")?;
        self.cfg.progress.uses(dir.path());
        let file = dir.path().join("calls.jsonl");
        let mut out = BufWriter::new(File::create(&file)?);
        let (mut rows, mut before) = (0, 0);
        let mut seen = HashSet::new();
        let mut changed = (Vec::new(), 0);
        while let Some(b) = read.next().await? {
            for r in 0..b.num_rows() {
                rows += 1;
                let key: Vec<Option<String>> = places.iter().map(|i| (!b.column(*i).is_null(r)).then(|| format_cell(b.column(*i), r))).collect();
                let told = told(keys, &key, &hidden);
                if key.iter().any(|v| v.as_ref().is_none_or(|v| v.trim().is_empty())) {
                    bail!("NULL_KEYS: row {rows} has an empty key ({told}), so it could not be told whether it was sent before");
                }
                let number = service.number(keys, &key);
                if !seen.insert(number.clone()) {
                    bail!("DUPLICATE_KEYS: more than one row has the key {told}; 'keys' must tell each row from all others");
                }
                let values = asks.values(&b, r);
                let same = sent::hash(values.iter().map(|v| v.as_deref()));
                match ledger.get(&number) {
                    Some((State::Sent, was)) => {
                        before += 1;
                        if was != same {
                            changed.1 += 1;
                            if changed.0.len() < SHOWN {
                                changed.0.push(told);
                            }
                        }
                        continue;
                    }
                    // Refused or never tried.
                    _ => {}
                }
                let request = asks.fill(&values).with_context(|| told.clone())?;
                let key = key.iter().map(|v| v.as_deref().unwrap_or_default()).collect::<Vec<_>>().join(",");
                let body = request.sent.context("'body' is missing")?.body;
                serde_json::to_writer(&mut out, &Call { number, key, told, values: same, path: request.path, body })?;
                out.write_all(b"\n")?;
            }
        }
        if changed.1 > 0 {
            bail!(
                "KEY_SENT_WITH_OTHER_CONTENT: {} rows were sent before with other values: {}. Nothing was sent now. If the other \
                 side should get the new values, add a column to 'keys' that changes with them, such as a version, or say \
                 clearpipe sent again {} KEY",
                changed.1,
                some(&changed.0, changed.1),
                service.name()
            );
        }
        out.flush()?;
        self.out.sinks.push(SinkOutputSummary {
            stage_id: stage.id.clone(),
            uri: Remote::address(server, &service.uri),
            rows: rows as usize,
            method: None,
        });
        let soap = to.sent.as_ref().and_then(|s| s.soap.clone());
        self.out.calls.push(Calls { stage_id: stage.id.clone(), connection: to.connection.clone(), soap, ledger, file, _dir: dir, before });
        Ok(rows)
    }
}

/// Send the rows of all nodes, one after the other. `sent` counts those that arrived.
pub(super) async fn send_all(resolved: &ResolvedParams, run_id: &str, calls: &mut [Calls], sinks: &mut [SinkOutputSummary], sent: &mut usize) -> Result<()> {
    for c in calls {
        let at = format!("sink '{}'", c.stage_id);
        let before = *sent;
        send(resolved, run_id, c, sent).await.context(at)?;
        if let Some(s) = sinks.iter_mut().find(|s| s.stage_id == c.stage_id) {
            s.method = Some(match c.before {
                0 => format!("{} rows sent", *sent - before),
                n => format!("{} rows sent, {n} were sent before", *sent - before),
            });
        }
    }
    Ok(())
}

async fn send(resolved: &ResolvedParams, run_id: &str, c: &mut Calls, sent: &mut usize) -> Result<()> {
    let lines = BufReader::new(File::open(&c.file)?).lines();
    let mut server = None;
    let mut refused: Vec<String> = Vec::new();
    let mut tried = 0;
    for line in lines {
        let line = line?;
        let call: Call = serde_json::from_str(&line)?;
        let server = match &server {
            Some(s) => s,
            None => server.insert(Remote::connect(remote::file_server(resolved, &c.connection)?).await?),
        };
        tried += 1;
        let body = Sent { body: call.body, soap: c.soap.clone() };
        let mut note = |state: State, why: &str| c.ledger.note(&call.number, &call.key, &call.values, state, run_id, why);
        // On disk before the request, so that a run which is cut off leaves a trace.
        note(State::Unknown, "")?;
        let done = match server.send(&call.path, &body, &call.number).await {
            Ok(done) => done,
            Err(e) => {
                note(State::Refused, "could not be sent")?;
                return Err(e.context(call.told));
            }
        };
        match done {
            Sending::Arrived => {
                *sent += 1;
                note(State::Sent, "")?;
            }
            Sending::Refused(why) => {
                note(State::Refused, &why)?;
                refused.push(format!("{}: {why}", call.told));
                if refused.len() >= MOST_REFUSED {
                    break;
                }
            }
            Sending::NotAccepted(why) => {
                note(State::Refused, &why)?;
                bail!("SEND_NOT_ACCEPTED: {why}");
            }
            Sending::NotSent(why) => {
                note(State::Refused, &why)?;
                bail!("connection '{}': {}: {why}", c.connection, call.told);
            }
            Sending::Unknown(why) => {
                note(State::Unknown, &why)?;
                bail!(
                    "SEND_UNKNOWN: it is not known whether {} has arrived: {why}. It is not sent again by itself. {}",
                    call.told,
                    what_to_do(resolved, c.ledger.name())
                );
            }
        }
    }
    if !refused.is_empty() {
        let n = refused.len();
        refused.truncate(SHOWN);
        bail!("SEND_REFUSED: the service refused {n} of {tried} rows: {}. They are sent again in the next run", some(&refused, n));
    }
    Ok(())
}
