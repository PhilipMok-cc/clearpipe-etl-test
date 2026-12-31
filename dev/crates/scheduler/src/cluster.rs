//! Workers that Kubernetes opens when jobs wait, and closes when they have nothing to do.
//!
//! The Pod of a worker is written by a person as a `PodTemplate`, next to the rest of the
//! installation, so nothing about images, disks and accounts has to be repeated in the project. The
//! master adds the name and the size. One Pod does one job at a time: then its memory is that of
//! the job, and a Pod that Kubernetes ends for lack of memory takes no other job along.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use serde_json::{json, Value};
use ureq::tls::{parse_pem, PemItem, RootCerts, TlsConfig};

use crate::fleet::Fleet;
use crate::runner::Usage;

/// Environment variable with the name of the Pod; also tells a worker that it was opened for a master.
pub const POD: &str = "CLEARPIPE_POD";

/// `[kubernetes]` in `clearpipe.toml`.
#[derive(Debug, Clone, PartialEq)]
pub struct Settings {
    /// The name of the `PodTemplate`.
    pub worker: String,
    pub max_workers: usize,
    /// More Workers, only for what people look at on the pages.
    pub max_query_workers: usize,
    pub idle: Duration,
    /// The largest Worker that is opened by itself.
    pub max_memory_mb: u64,
    pub max_cores: usize,
}

impl Settings {
    pub fn read(doc: &toml_edit::DocumentMut) -> Result<Option<Self>> {
        let Some(t) = doc.get("kubernetes") else { return Ok(None) };
        let t = t.as_table_like().context("clearpipe.toml: write [kubernetes] as a table")?;
        let known = ["worker", "max_workers", "max_query_workers", "idle_minutes", "max_memory_mb", "max_cores"];
        if let Some((k, _)) = t.iter().find(|(k, _)| !known.contains(k)) {
            bail!("clearpipe.toml [kubernetes]: unknown setting “{k}”; it can be {}", known.join(", "));
        }
        let number = |k: &str, usual: u64| match t.get(k) {
            None => Ok(usual),
            Some(v) => v.as_integer().and_then(|n| u64::try_from(n).ok()).filter(|n| *n > 0).with_context(|| format!("clearpipe.toml [kubernetes]: {k} must be a number above 0")),
        };
        let worker = t.get("worker").and_then(|v| v.as_str()).filter(|n| !n.is_empty());
        let worker = worker.context("clearpipe.toml [kubernetes]: worker is missing, the name of the PodTemplate of a Worker")?;
        Ok(Some(Self {
            worker: worker.into(),
            max_workers: number("max_workers", 10)? as usize,
            max_query_workers: number("max_query_workers", 2)? as usize,
            idle: Duration::from_secs(number("idle_minutes", 5)? * 60),
            max_memory_mb: number("max_memory_mb", 16 * 1024)?.max(SIZES[0]),
            max_cores: number("max_cores", 4)? as usize,
        }))
    }
}

// ---- how large ----

/// Few sizes, so that a Worker fits the next job too.
const SIZES: [u64; 15] = {
    const GB: u64 = 1024;
    [GB, 2 * GB, 3 * GB, 4 * GB, 6 * GB, 8 * GB, 12 * GB, 16 * GB, 24 * GB, 32 * GB, 48 * GB, 64 * GB, 96 * GB, 128 * GB, 256 * GB]
};
/// For a job of which nothing is known.
const UNKNOWN_MB: u64 = 4 * 1024;

/// What a job asks of its Worker.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Need {
    pub mem_mb: u64,
    pub cores: usize,
    /// For queries of the pages, never for a job, so that no job waits for one.
    pub queries: bool,
}

/// What each query gets, with [`QUERY_MB`] for itself.
pub fn query_need(s: &Settings) -> Need {
    Need { mem_mb: (2 * QUERY_MB).min(s.max_memory_mb), cores: 2.min(s.max_cores), queries: true }
}

/// The memory limit of a query, on any machine.
pub const QUERY_MB: u64 = 1024;

fn size_for(mb: u64, most: u64) -> u64 {
    SIZES.into_iter().find(|s| *s >= mb).unwrap_or(u64::MAX).min(most)
}

/// The limit for the job itself in a Worker of this size. The rest is for the programs and for what
/// is not counted; when a Pod takes more than its size, Kubernetes ends it at once.
pub fn limit_in(pod_mb: u64) -> u64 {
    pod_mb - (pod_mb / 5).max(384).min(pod_mb / 2)
}

/// As much as the last times, with some to spare. Before the first time a guess: too little makes
/// the job slower, because it uses the disk, and the next time it gets more.
pub fn need(before: &[Usage], w: &engine::Weight, s: &Settings) -> Need {
    let now_mb = w.sources >> 20;
    let guess = match (w.unknown, w.keeps) {
        (_, true) => 1024 + now_mb * 7 / 2,
        // Only what is looked up is kept.
        (_, false) => 1024 + ((w.sources - w.largest) >> 20) * 2,
    };
    let guess = if w.unknown { guess.max(UNKNOWN_MB) } else { guess };
    let one = |u: &Usage| {
        // A month end reads more than a day.
        let more = if u.source_mb > 0 && now_mb > u.source_mb { now_mb as f64 / u.source_mb as f64 } else { 1.0 };
        let kept = u.peak_mb as f64 * more;
        let took = kept * 1.25 + 128.0;
        // Some steps use the disk although most of the memory is free. More would not help them.
        if u.disk_mb == 0 || u.peak_mb * 3 < u.limit_mb {
            return took as u64;
        }
        // It would have used more: at least the next size.
        let next = SIZES.into_iter().find(|s| limit_in(*s) > u.limit_mb).unwrap_or(0);
        next.max((took + u.disk_mb as f64 * 1.25 * more) as u64)
    };
    let mem = before.iter().map(one).max().unwrap_or(guess);
    let cores = |u: &Usage| match u.cores >= u.had_cores as f32 * 0.7 {
        true => u.had_cores * 2,
        false => (u.cores * 1.25).ceil() as usize,
    };
    let first = match now_mb {
        _ if w.unknown => 2,
        0..200 => 1,
        200..1000 => 2,
        _ => s.max_cores,
    };
    let cores = before.iter().map(cores).max().unwrap_or(first);
    Need { mem_mb: size_for(mem, s.max_memory_mb), cores: cores.clamp(1, s.max_cores), queries: false }
}

/// The size after one that was too small.
pub fn larger(pod_mb: u64, s: &Settings) -> u64 {
    size_for(pod_mb * 2, s.max_memory_mb.max(pod_mb))
}

// ---- which to open and to close ----

/// A Pod as the master knows it.
#[derive(Debug, Clone)]
pub struct Pod {
    pub name: String,
    pub size: Need,
    /// When it was opened or last had a job.
    pub used: Instant,
    /// It has reached this master.
    pub connected: bool,
    /// This master did not open it: it is from before a restart.
    pub inherited: bool,
    /// It takes no more jobs: this master closes it, or someone else does.
    pub closing: bool,
    pub ended: Option<End>,
    /// Why it has not started yet, in the words of Kubernetes.
    pub problem: Option<String>,
    /// No node has room for it.
    pub unplaced: bool,
}

impl Pod {
    pub fn new(name: String, size: Need) -> Self {
        Self { name, size, used: Instant::now(), connected: false, inherited: false, closing: false, ended: None, problem: None, unplaced: false }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct End {
    pub out_of_memory: bool,
    pub why: String,
}

/// A Pod with what it is needed for.
#[derive(Clone, Copy)]
pub struct Standing<'a> {
    pub pod: &'a Pod,
    pub busy: bool,
    /// The files on its own disk are still needed.
    pub kept: bool,
}

/// Give every waiting job the smallest free Pod that is large enough, and say what is missing and
/// what is left over.
pub fn plan(wants: &[Need], pods: &[Standing], s: &Settings) -> (Vec<Need>, Vec<String>) {
    let of = |queries: bool| -> (Vec<Need>, Vec<Standing>) {
        (wants.iter().filter(|w| w.queries == queries).copied().collect(), pods.iter().filter(|p| p.pod.size.queries == queries).copied().collect())
    };
    let ((jobs, theirs), (queries, others)) = (of(false), of(true));
    // Jobs come first where the nodes are full.
    let crowded = theirs.iter().filter(|p| p.pod.unplaced && !p.pod.closing && p.pod.ended.is_none()).count();
    let (mut open, mut close) = plan_for(&jobs, &theirs, s.max_workers, s.idle, 0);
    let (more, idle) = plan_for(&queries, &others, if crowded > 0 { 0 } else { s.max_query_workers }, s.idle, crowded);
    open.extend(more);
    close.extend(idle);
    (open, close)
}

/// `missing`: how many others wait for room on the nodes.
fn plan_for(wants: &[Need], pods: &[Standing], most: usize, idle_for: Duration, mut missing: usize) -> (Vec<Need>, Vec<String>) {
    let mut count = pods.iter().filter(|p| p.pod.ended.is_none()).count();
    let mut free: Vec<&Standing> = pods.iter().filter(|p| !p.busy && !p.pod.closing && p.pod.ended.is_none()).collect();
    free.sort_by_key(|p| (p.pod.size.mem_mb, p.pod.size.cores));
    let mut wants = wants.to_vec();
    wants.sort_by_key(|w| std::cmp::Reverse((w.mem_mb, w.cores)));
    let mut open = Vec::new();
    for w in wants {
        match free.iter().position(|p| p.pod.size.mem_mb >= w.mem_mb && p.pod.size.cores >= w.cores) {
            Some(i) => _ = free.remove(i),
            None if count < most => {
                count += 1;
                open.push(w);
            }
            None => missing += 1,
        }
    }
    // Idle Workers can also be what fills the nodes. Those that are leaving make room already.
    let there = |p: &&Standing| p.pod.ended.is_none();
    missing += pods.iter().filter(there).filter(|p| p.pod.unplaced && !p.pod.closing).count();
    missing = missing.saturating_sub(pods.iter().filter(there).filter(|p| p.pod.closing && !p.busy).count());
    let mut close = Vec::new();
    for p in free.iter().filter(|p| !p.kept) {
        let idle = p.pod.used.elapsed();
        // One that is too small for what waits makes room for a larger one.
        let in_the_way = missing > 0 && idle > Duration::from_secs(5);
        if in_the_way {
            missing -= 1;
        }
        if in_the_way || idle >= idle_for {
            close.push(p.pod.name.clone());
        }
    }
    (open, close)
}

// ---- Kubernetes ----

/// What Kubernetes says about a Pod of ours.
#[derive(Debug, Clone, PartialEq)]
pub struct Seen {
    pub name: String,
    pub size: Need,
    pub leaving: bool,
    pub ended: Option<End>,
    pub problem: Option<String>,
    pub unplaced: bool,
}

const OWNER: &str = "clearpipe/worker-of";
const MEMORY: &str = "clearpipe/memory-mb";
const CORES: &str = "clearpipe/cores";
const QUERIES: &str = "clearpipe/queries";
const NEW_LOOK: Duration = Duration::from_secs(1);

/// The API server, with the account of the master's own Pod.
pub struct Api {
    agent: ureq::Agent,
    base: String,
    /// Holds `token`, which Kubernetes renews now and then.
    account: PathBuf,
}

impl Api {
    /// `None` outside Kubernetes.
    pub fn of_this_pod() -> Option<Result<Self>> {
        let host = std::env::var("KUBERNETES_SERVICE_HOST").ok().filter(|h| !h.is_empty())?;
        let port = std::env::var("KUBERNETES_SERVICE_PORT").unwrap_or_else(|_| "443".into());
        let host = if host.contains(':') { format!("[{host}]") } else { host };
        Some(Self::open(&format!("https://{host}:{port}"), "/var/run/secrets/kubernetes.io/serviceaccount".into()))
    }

    pub fn open(server: &str, account: PathBuf) -> Result<Self> {
        let read = |f: &str| std::fs::read_to_string(account.join(f)).with_context(|| format!("{} was not found; the Pod of the Master needs a service account", account.join(f).display()));
        let mut config = ureq::Agent::config_builder().timeout_global(Some(Duration::from_secs(15))).http_status_as_error(false).max_redirects(0).proxy(None);
        if server.starts_with("https:") {
            let pem = read("ca.crt")?;
            let certs: Vec<_> = parse_pem(pem.as_bytes()).filter_map(|i| match i {
                Ok(PemItem::Certificate(c)) => Some(c),
                _ => None,
            }).collect();
            config = config.tls_config(TlsConfig::builder().root_certs(RootCerts::new_with_certs(&certs)).build());
        }
        let base = format!("{server}/api/v1/namespaces/{}", read("namespace")?.trim());
        Ok(Self { agent: config.build().into(), base, account })
    }

    fn ask(&self, method: &str, path: &str, body: Option<&Value>) -> Result<Value> {
        let token = std::fs::read_to_string(self.account.join("token")).context("the token of the service account")?;
        let request = ureq::http::Request::builder()
            .method(method)
            .uri(format!("{}/{path}", self.base))
            .header("Authorization", format!("Bearer {}", token.trim()))
            .header("Content-Type", "application/json")
            .body(body.map(Value::to_string).unwrap_or_default())?;
        let mut r = self.agent.run(request).context("Kubernetes does not answer")?;
        let text = r.body_mut().with_config().limit(64 << 20).read_to_string()?;
        let v: Value = serde_json::from_str(&text).unwrap_or_default();
        match r.status().as_u16() {
            200..300 => Ok(v),
            // Gone already.
            404 if method == "DELETE" => Ok(v),
            n => bail!("Kubernetes says {n}: {}", v["message"].as_str().unwrap_or(&text).chars().take(300).collect::<String>()),
        }
    }

    pub fn pods(&self, template: &str) -> Result<Vec<Seen>> {
        let v = self.ask("GET", &format!("pods?labelSelector={}%3D{template}", OWNER.replace('/', "%2F")), None)?;
        Ok(v["items"].as_array().into_iter().flatten().map(seen).collect())
    }

    pub fn open_pod(&self, template: &str, name: &str, size: Need) -> Result<()> {
        let t = self.ask("GET", &format!("podtemplates/{template}"), None)?;
        self.ask("POST", "pods", Some(&pod_of(&t, name, size)?)).map(|_| ())
    }

    pub fn close_pod(&self, name: &str) -> Result<()> {
        self.ask("DELETE", &format!("pods/{name}"), None).map(|_| ())
    }
}

/// The container that runs the worker: the one of that name, or the first.
fn worker_in(list: &Value, name: impl Fn(&Value) -> bool) -> usize {
    list.as_array().and_then(|l| l.iter().position(name)).unwrap_or(0)
}

fn pod_of(template: &Value, name: &str, size: Need) -> Result<Value> {
    let (own, inside) = (&template["metadata"], &template["template"]);
    let mut spec = inside["spec"].clone();
    let i = worker_in(&spec["containers"], |c| c["name"] == "worker");
    let c = spec["containers"].get_mut(i).context("the PodTemplate has no container")?;
    let all = json!({ "memory": format!("{}Mi", size.mem_mb), "cpu": size.cores.to_string() });
    for part in ["requests", "limits"] {
        for k in ["memory", "cpu"] {
            c["resources"][part][k] = all[k].clone();
        }
    }
    let mut env = c["env"].as_array().cloned().unwrap_or_default();
    env.push(json!({ "name": POD, "value": name }));
    c["env"] = env.into();
    // Started again it would be a worker of the same name with other jobs.
    spec["restartPolicy"] = "Never".into();
    let mut labels = inside["metadata"]["labels"].as_object().cloned().unwrap_or_default();
    labels.insert(OWNER.into(), own["name"].clone());
    let mut notes = inside["metadata"]["annotations"].as_object().cloned().unwrap_or_default();
    notes.insert(MEMORY.into(), size.mem_mb.to_string().into());
    notes.insert(CORES.into(), size.cores.to_string().into());
    if size.queries {
        notes.insert(QUERIES.into(), "true".into());
    }
    Ok(json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": name, "labels": labels, "annotations": notes,
            // When the installation is taken away, so are its Workers.
            "ownerReferences": [{ "apiVersion": "v1", "kind": "PodTemplate", "name": own["name"], "uid": own["uid"] }],
        },
        "spec": spec,
    }))
}

fn seen(p: &Value) -> Seen {
    let (meta, status) = (&p["metadata"], &p["status"]);
    let number = |k: &str| meta["annotations"][k].as_str().and_then(|t| t.parse::<u64>().ok()).unwrap_or(0);
    let name = &p["spec"]["containers"][worker_in(&p["spec"]["containers"], |c| c["name"] == "worker")]["name"];
    let state = &status["containerStatuses"][worker_in(&status["containerStatuses"], |c| c["name"] == *name)]["state"];
    let words = |v: &Value| {
        let all: Vec<&str> = ["reason", "message"].iter().filter_map(|k| v[*k].as_str()).filter(|t| !t.is_empty()).collect();
        (!all.is_empty()).then(|| all.join(": "))
    };
    let done = &state["terminated"];
    let ended = if done.is_object() {
        let code = done["exitCode"].as_i64().unwrap_or(-1);
        // Its own reason, such as an eviction, says more than that of the container.
        let why = words(status).or_else(|| words(done)).unwrap_or_default();
        Some(End { out_of_memory: done["reason"] == "OOMKilled", why: format!("{why} (exit code {code})") })
    } else if status["phase"] == "Failed" && status["containerStatuses"].as_array().is_none_or(|c| c.is_empty()) {
        // It never got as far as a container.
        Some(End { out_of_memory: false, why: words(status).unwrap_or_else(|| "failed".into()) })
    } else {
        None
    };
    let unplaced = status["conditions"].as_array().into_iter().flatten().find(|c| c["type"] == "PodScheduled" && c["status"] == "False");
    let waiting = Some(&state["waiting"]).filter(|w| !matches!(w["reason"].as_str(), None | Some("ContainerCreating" | "PodInitializing")));
    Seen {
        name: meta["name"].as_str().unwrap_or_default().into(),
        size: Need { mem_mb: number(MEMORY), cores: number(CORES) as usize, queries: meta["annotations"][QUERIES] == "true" },
        leaving: !meta["deletionTimestamp"].is_null(),
        ended,
        unplaced: unplaced.is_some(),
        // What follows the first sentence is about its own search.
        problem: unplaced.or(waiting).and_then(words).map(|w| w.split(". ").next().unwrap_or_default().to_string()),
    }
}

/// Keep as many Workers as the waiting jobs need, for as long as this program runs.
pub fn keep(api: Api, fleet: Arc<Fleet>, s: Settings) {
    std::thread::spawn(move || {
        // After Workers that fail at once: when to try again, and how often it failed.
        let (mut hold, mut failed) = (Instant::now(), 0u32);
        let mut said = String::new();
        loop {
            let problem = round(&api, &fleet, &s, &mut hold, &mut failed).err().map(|e| format!("{e:#}"));
            if let Some(p) = problem.as_ref().filter(|p| **p != said) {
                engine::log!("Workers in Kubernetes: {p}");
            }
            said = problem.clone().unwrap_or_default();
            fleet.trouble(problem);
            std::thread::sleep(NEW_LOOK);
        }
    });
}

fn round(api: &Api, fleet: &Fleet, s: &Settings, hold: &mut Instant, failed: &mut u32) -> Result<()> {
    let news = fleet.observe(api.pods(&s.worker)?);
    for (name, end) in &news.failed {
        *failed += 1;
        let wait = Duration::from_secs(10 << (*failed).min(5));
        *hold = Instant::now() + wait;
        engine::log!("Worker “{name}” ended before it reached the Master: {}. Tries another one in {} seconds", end.why, wait.as_secs());
    }
    if news.reached {
        *failed = 0;
    }
    let (open, close) = fleet.arrange(s);
    let mut problem = Ok(());
    for name in &close {
        problem = problem.and(api.close_pod(name));
    }
    if Instant::now() < *hold {
        return problem;
    }
    for size in open {
        let name = pod_name(&s.worker);
        api.open_pod(&s.worker, &name, size).with_context(|| format!("cannot open a Worker with the PodTemplate “{}”", s.worker))?;
        engine::log!("Opens Worker “{name}” ({} MB, {} cores{})", size.mem_mb, size.cores, if size.queries { ", for queries" } else { "" });
        fleet.opened(Pod::new(name, size));
    }
    problem
}

/// A name that can also be a host name.
fn pod_name(template: &str) -> String {
    let base: String = template.replace('.', "-").chars().take(50).collect();
    format!("{}-{}", base.trim_end_matches('-'), &crate::fleet::random()[..6])
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};

    fn settings() -> Settings {
        let doc = "[kubernetes]\nworker = \"w\"\nmax_workers = 3".parse().unwrap();
        Settings::read(&doc).unwrap().unwrap()
    }

    fn weight(mb: u64, keeps: bool) -> engine::Weight {
        engine::Weight { sources: mb << 20, largest: mb << 20, unknown: false, keeps }
    }

    #[test]
    fn a_job_gets_what_it_took_before_and_a_guess_the_first_time() {
        let s = settings();
        let first = |w| need(&[], &w, &s);
        assert_eq!(first(weight(10, false)), Need { mem_mb: 1024, cores: 1, queries: false });
        // The same file: only passing through, and kept for a sort.
        assert_eq!(first(weight(2500, false)), Need { mem_mb: 1024, cores: 4, queries: false });
        assert_eq!(first(weight(2500, true)).mem_mb, 12 * 1024);
        assert_eq!(first(engine::Weight { unknown: true, ..Default::default() }).mem_mb, 4096);
        assert_eq!(first(weight(100_000, true)).mem_mb, s.max_memory_mb);

        let took = Usage { peak_mb: 2000, disk_mb: 0, limit_mb: 3000, cores: 1.2, had_cores: 4, source_mb: 100 };
        let next = |before: &[Usage], mb| need(before, &weight(mb, true), &s);
        assert_eq!(next(&[took.clone()], 100), Need { mem_mb: 3072, cores: 2, queries: false });
        // Three times the data.
        assert_eq!(next(&[took.clone()], 300).mem_mb, 8192);
        // It used the disk and all cores, so it gets more; and the largest of the last times counts.
        let short = Usage { disk_mb: 1500, cores: 1.9, had_cores: 2, ..took.clone() };
        assert_eq!(next(&[took, short], 100), Need { mem_mb: 6144, cores: 4, queries: false });
        let free = Usage { peak_mb: 300, disk_mb: 82, limit_mb: 3277, cores: 1.0, had_cores: 2, source_mb: 100 };
        assert_eq!(next(&[free], 100).mem_mb, 1024);
        assert_eq!((larger(4096, &s), larger(6000, &s), larger(16384, &s), larger(32768, &s)), (8192, 12288, 16384, 32768));
        assert!(SIZES.iter().all(|m| limit_in(*m) < *m));
    }

    #[test]
    fn workers_are_opened_for_what_waits_and_closed_when_idle() {
        let s = settings();
        let of = |gb: u64| Need { mem_mb: gb * 1024, cores: 1, queries: false };
        let long_ago = Instant::now().checked_sub(Duration::from_secs(3600)).unwrap();
        let pod = |name: &str, gb: u64, used: Instant| Pod { used, ..Pod::new(name.into(), of(gb)) };
        let (small, large, new) = (pod("small", 1, long_ago), pod("large", 8, long_ago), pod("new", 2, Instant::now()));
        fn at(pod: &Pod) -> Standing<'_> {
            Standing { pod, busy: false, kept: false }
        }
        assert_eq!(plan(&[of(1), of(4)], &[], &s), (vec![of(4), of(1)], vec![]));
        assert_eq!(plan(&[of(1); 9], &[], &s).0.len(), 3);
        // One that is starting is counted on, and one that is used again is not closed.
        assert_eq!(plan(&[of(2)], &[at(&new)], &s), (vec![], vec![]));
        assert_eq!(plan(&[of(1), of(4)], &[at(&small), at(&large)], &s), (vec![], vec![]));
        assert_eq!(plan(&[], &[at(&small), at(&new)], &s), (vec![], vec!["small".to_string()]));
        // Never one with a job, or with files that are still to be read.
        assert_eq!(plan(&[], &[Standing { busy: true, ..at(&small) }, Standing { kept: true, ..at(&large) }], &s), (vec![], vec![]));
        // No more are allowed: a small one makes room, but not one that has only just been opened.
        let (a, b) = (pod("a", 1, Instant::now()), pod("b", 1, Instant::now().checked_sub(Duration::from_secs(9)).unwrap()));
        assert_eq!(plan(&[of(4)], &[at(&a), at(&b), Standing { busy: true, ..at(&large) }], &s), (vec![], vec!["b".to_string()]));
        // No node has room for a new one because idle ones fill them; one at a time leaves.
        let stuck = Pod { unplaced: true, ..pod("stuck", 8, Instant::now()) };
        assert_eq!(plan(&[of(8)], &[at(&stuck), at(&a), at(&b)], &s), (vec![], vec!["b".to_string()]));
        let leaving = Pod { closing: true, ..a.clone() };
        assert_eq!(plan(&[of(8)], &[at(&stuck), at(&leaving), at(&b)], &s), (vec![], vec![]));
        // Queries have a limit of their own, and give way to jobs when the nodes are full.
        let s = Settings { max_workers: 1, max_query_workers: 1, ..s };
        let query = query_need(&s);
        let q = Pod { used: Instant::now().checked_sub(Duration::from_secs(10)).unwrap(), ..Pod::new("q".into(), query) };
        assert_eq!(plan(&[of(1), query, query], &[], &s).0, [of(1), query]);
        assert_eq!(plan(&[of(1)], &[at(&q)], &s), (vec![of(1)], vec![]), "a job does not take its place");
        assert_eq!(plan(&[of(8)], &[at(&stuck), at(&q)], &s), (vec![], vec!["q".to_string()]));
        assert_eq!(plan(&[of(8), query], &[at(&stuck)], &s).0, []);
    }

    #[test]
    fn a_pod_is_the_template_with_a_name_and_a_size() {
        let t = json!({
            "metadata": { "name": "w", "uid": "u1" },
            "template": { "metadata": { "labels": { "app": "x" } }, "spec": { "volumes": [{ "name": "project" }], "containers": [
                { "name": "side", "image": "s" },
                { "name": "worker", "image": "i", "env": [{ "name": "A", "value": "1" }], "resources": { "requests": { "memory": "1Gi", "gpu": "1" } } },
            ] } },
        });
        let p = pod_of(&t, "w-1", Need { mem_mb: 2048, cores: 2, queries: false }).unwrap();
        let c = &p["spec"]["containers"][1];
        assert_eq!(c["resources"], json!({ "requests": { "memory": "2048Mi", "cpu": "2", "gpu": "1" }, "limits": { "memory": "2048Mi", "cpu": "2" } }));
        assert_eq!(c["env"][1], json!({ "name": POD, "value": "w-1" }));
        assert!(p["spec"]["containers"][0]["resources"].is_null());
        assert_eq!((&p["spec"]["restartPolicy"], &p["spec"]["volumes"][0]["name"], &p["metadata"]["labels"]["app"]), (&json!("Never"), &json!("project"), &json!("x")));
        assert_eq!(p["metadata"]["ownerReferences"][0]["uid"], "u1");
        assert_eq!(seen(&p), Seen { name: "w-1".into(), size: Need { mem_mb: 2048, cores: 2, queries: false }, leaving: false, ended: None, problem: None, unplaced: false });

        let with = |status: Value| {
            let mut p = p.clone();
            p["status"] = status;
            seen(&p)
        };
        let all = |state: Value| json!({ "containerStatuses": [{ "name": "worker", "state": state }, { "name": "side", "state": { "running": {} } }] });
        let end = with(all(json!({ "terminated": { "reason": "OOMKilled", "exitCode": 137 } }))).ended.unwrap();
        assert!(end.out_of_memory && end.why.contains("137"));
        assert!(!with(all(json!({ "terminated": { "reason": "Completed", "exitCode": 0 } }))).ended.unwrap().out_of_memory);
        assert_eq!(with(all(json!({ "waiting": { "reason": "ContainerCreating" } }))).problem, None);
        assert_eq!(with(all(json!({ "waiting": { "reason": "ErrImagePull", "message": "no such image" } }))).problem.unwrap(), "ErrImagePull: no such image");
        let full = json!({ "phase": "Pending", "conditions": [{ "type": "PodScheduled", "status": "False", "reason": "Unschedulable", "message": "Insufficient memory. no new claims" }] });
        let full = with(full);
        assert!(full.unplaced && full.problem.unwrap() == "Unschedulable: Insufficient memory");
        assert_eq!(with(json!({ "phase": "Failed", "reason": "Evicted" })).ended.unwrap().why, "Evicted");
    }

    /// A small server that knows one template and what is made from it.
    #[test]
    fn workers_come_and_go_through_the_api() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let server = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            let mut pods: Vec<Value> = Vec::new();
            for mut c in listener.incoming().flatten() {
                let mut r = BufReader::new(c.try_clone().unwrap());
                let (mut first, mut length, mut allowed) = (String::new(), 0, false);
                r.read_line(&mut first).unwrap();
                loop {
                    let mut line = String::new();
                    r.read_line(&mut line).unwrap();
                    let line = line.trim().to_ascii_lowercase();
                    allowed |= line == "authorization: bearer secret";
                    length = line.strip_prefix("content-length:").map_or(length, |n| n.trim().parse().unwrap());
                    if line.is_empty() {
                        break;
                    }
                }
                let mut body = vec![0; length];
                r.read_exact(&mut body).unwrap();
                let at = "/api/v1/namespaces/etl/";
                let (code, answer) = match first.split(' ').take(2).collect::<Vec<_>>()[..] {
                    _ if !allowed => (403, json!({ "message": "no" })),
                    ["GET", p] if p == format!("{at}pods?labelSelector=clearpipe%2Fworker-of%3Dw") => (200, json!({ "items": pods })),
                    ["GET", p] if p == format!("{at}podtemplates/w") => (200, json!({ "metadata": { "name": "w", "uid": "1" }, "template": { "spec": { "containers": [{ "name": "c" }] } } })),
                    ["POST", p] if p == format!("{at}pods") => {
                        pods.push(serde_json::from_slice(&body).unwrap());
                        (201, json!({}))
                    }
                    ["DELETE", p] => {
                        pods.retain(|x| !p.ends_with(x["metadata"]["name"].as_str().unwrap()));
                        (200, json!({}))
                    }
                    _ => (404, json!({ "message": "podtemplates \"x\" not found" })),
                };
                let answer = answer.to_string();
                write!(c, "HTTP/1.1 {code} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{answer}", answer.len()).unwrap();
            }
        });
        let account = tempfile::tempdir().unwrap();
        let write = |f: &str, t: &str| std::fs::write(account.path().join(f), t).unwrap();
        write("namespace", "etl\n");
        write("token", "secret\n");
        let api = Api::open(&server, account.path().into()).unwrap();
        let (fleet, s) = (Fleet::new(false), settings());
        let (mut hold, mut failed) = (Instant::now(), 0);
        let mut look = |s: &Settings| {
            round(&api, &fleet, s, &mut hold, &mut failed)?;
            api.pods("w")
        };
        assert!(look(&s).unwrap().is_empty());
        let need = Need { mem_mb: 2048, cores: 2, queries: false };
        fleet.want(vec![need, need], Default::default());
        let all = look(&s).unwrap();
        assert!(all.len() == 2 && all.iter().all(|p| p.size == need && p.name.starts_with("w-")));
        // They are on their way: no more are opened.
        assert_eq!(look(&s).unwrap().len(), 2);
        fleet.want(vec![], Default::default());
        assert_eq!(look(&Settings { idle: Duration::ZERO, ..s.clone() }).unwrap().len(), 0);
        fleet.want(vec![need], Default::default());
        let e = format!("{:#}", look(&Settings { worker: "x".into(), ..s }).unwrap_err());
        assert!(e.contains("404") && e.contains("not found"), "{e}");
        // Kubernetes gives a new token from time to time.
        write("token", "old");
        assert!(format!("{:#}", api.pods("w").unwrap_err()).contains("403"));
    }
}
