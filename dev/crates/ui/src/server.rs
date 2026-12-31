use std::collections::{HashMap, HashSet};
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use datafusion::prelude::{CsvReadOptions, ParquetReadOptions, SessionContext};
use engine::convert::format_cell;
use engine::{peek_pipeline_stage, run_pipeline_tests, run_pipeline_until, source_columns, EngineConfig, TestStatus};
use pipemd::{parse_pipe_md, render_gfm_table, TableAnchorKind};
use scheduler::{Project, Scheduler};
use ir::{compile_outline, compile_pipeline, compile_ready_nodes, resolve_params, ProjectDefaults};
use serde::Deserialize;
use serde_json::json;
use versions::How;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;

use crate::history;
use crate::running;
use crate::access::{self, Sight};
use crate::signin::{is_public, turn_away, Answer, Entry, From, Gate};
use crate::assets::{
    ICON,
    LOGIN_CSS, LOGIN_HTML, LOGIN_JS, USERS_HTML, USERS_JS,
    APP_JS, INDEX_HTML, SCHEDULE_CSS, SCHEDULE_HTML, SCHEDULE_JS, SERVICE_HTML, SERVICE_JS, SETTINGS_JS, STYLES_CSS, TEXT_JS, LANG_JS, LANG_ZH, LANG_JA, DATASET_HTML,
    DATASET_JS, FORMAT_HTML, FORMAT_JS, HISTORY_CSS, HISTORY_HTML, HISTORY_JS, RELEASE_HTML, RELEASE_JS, GRID_JS, PROJECT_HTML, PROJECT_JS, CONNECTION_HTML, CONNECTION_JS, PARAMS_HTML, PARAMS_JS, CALENDAR_HTML, CALENDAR_JS, CHECKS_HTML, CHECKS_JS, COMPARE_HTML, COMPARE_JS, COMPARE_CSS, DICTIONARY_HTML, DICTIONARY_JS, ICONS_JS, MAP_JS, MONITOR_HTML, MONITOR_JS, SENT_JS, PAGE_CSS, SOURCE_JS, FORM_CSS, OVERVIEW_JS, SHELL_CSS, SHELL_JS, TESTS_JS,
};
use crate::model::{
    build_pipeline_graph, compute_auto_layout, parquet_without_columns, list_pipelines, load_layout, remember_source_columns,
    save_layout, sources_without_columns, LayoutFile, NodePosition,
};

const MAX_BODY_BYTES: usize = 4 * 1024 * 1024;
/// Connections at the same time. Each takes a file handle, of which a program started from the
/// desktop has 256; the pages open one for each call and close it again.
const MAX_OPEN: usize = 128;
/// Whoever connects and sends nothing, or stops in the middle, must not hold a place for ever.
const REQUEST_WAIT: std::time::Duration = std::time::Duration::from_secs(if cfg!(test) { 1 } else { 30 });
/// A package holds the design of a whole project.
const MAX_PACKAGE_BYTES: usize = 64 * 1024 * 1024;

#[derive(Deserialize)]
struct SaveReq {
    file: String,
    /// The text that the change was made to.
    was: String,
    raw_md: String,
}

#[derive(Deserialize)]
struct LayoutReq {
    file: String,
    positions: HashMap<String, NodePosition>,
}

#[derive(Deserialize)]
struct PatchNodeReq {
    file: String,
    #[serde(alias = "stage_id")]
    node_id: String,
    field: String,
    value: String,
}

#[derive(Deserialize)]
struct PatchSettingsReq {
    file: String,
    node_id: String,
    /// `null` removes a setting.
    settings: serde_json::Map<String, serde_json::Value>,
}

#[derive(Deserialize)]
struct PatchMappingReq {
    file: String,
    #[serde(alias = "stage_id")]
    node_id: String,
    port: String,
    rows: Vec<Vec<String>>,
}

#[derive(Deserialize)]
struct PatchFsmReq {
    file: String,
    #[serde(alias = "stage_id")]
    node_id: String,
    rows: Vec<Vec<String>>,
    #[serde(default)]
    pools: Option<Vec<String>>,
}

#[derive(Deserialize)]
struct ConnectReq {
    file: String,
    source: String,
    source_port: Option<String>,
    target: String,
    target_alias: Option<String>,
}

#[derive(Deserialize)]
struct AddNodeReq {
    file: String,
    stage_type: String,
    id: String,
    x: f64,
    y: f64,
    /// Whose rows it reads: `node` or `node.port`.
    #[serde(default)]
    from: String,
}

#[derive(Deserialize)]
struct DeleteNodeReq {
    file: String,
    #[serde(alias = "stage_id")]
    node_id: String,
}

#[derive(Deserialize)]
struct RenameNodeReq {
    file: String,
    old_id: String,
    new_id: String,
}

#[derive(Deserialize)]
struct DisconnectReq {
    file: String,
    #[serde(alias = "stage_id")]
    node_id: String,
    alias: String,
}

#[derive(Deserialize)]
struct OutputPreviewReq {
    path: String,
    #[serde(default = "default_preview_limit")]
    limit: usize,
}

/// The page asks for 50; a caller may not ask for the whole file.
const MOST_PREVIEW_ROWS: usize = 1000;

fn default_preview_limit() -> usize {
    50
}

#[derive(Deserialize)]
struct LoadReq {
    id: String,
    what: String,
}

#[derive(Deserialize)]
struct OutputsReq {
    file: String,
    outputs: Vec<OutputReq>,
}

#[derive(Deserialize)]
struct OutputReq {
    name: String,
    from: String,
}

#[derive(Deserialize)]
struct MapReq {
    id: String,
    map: service::mapping::Maps,
}

#[derive(Deserialize)]
struct TryReq {
    id: String,
    /// Instead of the map in the file.
    map: Option<service::mapping::Maps>,
    /// The JSON as text, exactly as it would be sent.
    body: String,
}

#[derive(Deserialize)]
struct UseReq {
    id: String,
}

#[derive(Deserialize)]
struct SwitchReq {
    id: String,
    on: bool,
}

#[derive(Deserialize)]
struct FileReq {
    file: String,
}

#[derive(Deserialize)]
struct RunReq {
    file: String,
    #[serde(default = "default_env")]
    env: String,
    #[serde(default)]
    params: HashMap<String, String>,
}

#[derive(Deserialize)]
struct PeekReq {
    file: String,
    target: String,
    #[serde(default = "default_limit")]
    limit: usize,
    #[serde(default = "default_env")]
    env: String,
    #[serde(default)]
    params: HashMap<String, String>,
}

#[derive(Debug, Deserialize)]
struct AddChecksReq {
    file: String,
    /// The source, or one of its outputs.
    target: String,
    checks: Vec<crate::overview::Check>,
    /// Into the rules of the dataset or table, for every pipeline that reads it.
    #[serde(default)]
    everywhere: bool,
}

#[derive(Debug, Deserialize)]
struct ColumnsReq {
    file: String,
    #[serde(default = "default_env")]
    env: String,
    #[serde(default)]
    params: HashMap<String, String>,
}

fn default_env() -> String {
    "dev".to_string()
}

fn default_limit() -> usize {
    20
}

/// Start the embedded ClearPipe Designer HTTP server in the background and return its bound address.
/// Schedules can be viewed and edited, but nothing runs them: see [`serve_ui`].
pub async fn start_ui_server(
    project_root: PathBuf,
    addr: &str,
) -> Result<(SocketAddr, tokio::task::JoinHandle<()>)> {
    start_server(Scheduler::open(&project_root)?, Gate::default(), addr).await
}

/// The same, on a scheduler that the caller runs.
pub async fn start_server(
    scheduler: Arc<Scheduler>,
    gate: Gate,
    addr: &str,
) -> Result<(SocketAddr, tokio::task::JoinHandle<()>)> {
    start_with(scheduler, gate, None, addr).await
}

async fn start_with(
    scheduler: Arc<Scheduler>,
    gate: Gate,
    tls: Option<tokio_rustls::TlsAcceptor>,
    addr: &str,
) -> Result<(SocketAddr, tokio::task::JoinHandle<()>)> {
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("failed to bind UI server on '{addr}'"))?;
    serve_on(listener, scheduler, gate, tls)
}

fn serve_on(listener: TcpListener, scheduler: Arc<Scheduler>, gate: Gate, tls: Option<tokio_rustls::TlsAcceptor>) -> Result<(SocketAddr, tokio::task::JoinHandle<()>)> {
    let local_addr = listener.local_addr()?;

    let places = Arc::new(tokio::sync::Semaphore::new(MAX_OPEN));
    let handle = tokio::spawn(async move {
        loop {
            let Ok(place) = Arc::clone(&places).acquire_owned().await else { break };
            match listener.accept().await {
                Ok((stream, peer)) => {
                    let (s, gate, tls) = (Arc::clone(&scheduler), gate.clone(), tls.clone());
                    tokio::spawn(async move {
                        let _place = place;
                        let from = From { peer: peer.ip().to_canonical(), local: stream.local_addr()?.ip().is_loopback(), tls: tls.is_some() };
                        match tls {
                            None => handle_connection(stream, s, gate, from).await,
                            Some(t) => {
                                // Whoever says nothing must not hold a place for ever.
                                let stream = tokio::time::timeout(std::time::Duration::from_secs(10), t.accept(stream)).await??;
                                handle_connection(stream, s, gate, from).await
                            }
                        }
                    });
                }
                // Out of file handles, for example. The master must not end for that; the next one may work.
                Err(_) => tokio::time::sleep(std::time::Duration::from_millis(100)).await,
            }
        }
    });

    Ok((local_addr, handle))
}

/// Open the pages for the person who started this, as from the desktop.
pub struct Open {
    /// Shows an address in the browser.
    pub browser: fn(&str) -> Result<()>,
    /// Take the next port when another program is using the usual one.
    pub other_port: bool,
}

/// The number that this program answers with, and whether a page may stop it.
static RUNNING: std::sync::OnceLock<(String, bool)> = std::sync::OnceLock::new();
static QUIT: tokio::sync::Notify = tokio::sync::Notify::const_new();

fn may_quit() -> bool {
    RUNNING.get().is_some_and(|r| r.1)
}

fn show(open: &Open, url: &str) {
    if let Err(e) = (open.browser)(url) {
        engine::tell!("{e:#}; open this address yourself: {url}");
    }
}

/// How the pages are given to other machines.
#[derive(Default)]
pub struct Web {
    /// Certificate and its key.
    pub tls: Option<(PathBuf, PathBuf)>,
    /// Something in front does the encryption.
    pub plain_http: bool,
}

/// Run the master: both pages, the API and the scheduler, until interrupted. `accounts` is the file
/// with the accounts, which need not be there.
pub async fn serve_ui(project_root: PathBuf, host: &str, port: u16, accounts: Option<PathBuf>, web: Web, open: Option<Open>) -> Result<()> {
    let mut addr = format!("{host}:{port}");
    let tls = web.tls.as_ref().map(|(c, k)| service::http::tls_acceptor(c, k)).transpose()?;
    let own = host == "localhost" || host.trim_matches(['[', ']']).parse::<std::net::IpAddr>().is_ok_and(|a| a.is_loopback());
    if !own {
        let any = accounts.as_deref().map(accounts::Accounts::find).transpose()?.flatten().is_some();
        if any && tls.is_none() && !web.plain_http {
            bail!("the pages would be open to other machines, so passwords and data must be encrypted: add cert and key to config.toml in the home folder; only when a server in front already does HTTPS, set plain_http = true there");
        }
        if !any {
            engine::tell!("WARNING: everybody who can reach {addr} can do everything here. Make an account for yourself to close it: clearpipe user add <name>");
        }
    }
    let scheme = if tls.is_some() { "https" } else { "http" };
    let mut free = None;
    if let Some(o) = &open {
        let root = project_root.clone();
        let there = tokio::task::spawn_blocking(move || running::there(&root)).await?;
        let place = match there {
            Some(note) => running::Place::Served(note),
            None if o.other_port => running::place(&project_root, host, port).await?,
            None => running::Place::Free(TcpListener::bind(&addr).await.with_context(|| format!("failed to bind UI server on '{addr}'"))?),
        };
        match place {
            running::Place::Served(there) => {
                engine::tell!("ClearPipe is running already: {}", there.url);
                show(o, &there.url);
                // Otherwise somebody looks for what is new in the pages of the old one.
                if there.version != *crate::VERSION {
                    let old = if there.version.is_empty() { "an older version" } else { &there.version };
                    bail!("another version of ClearPipe is still running, and its pages were opened: {old}. This one is {}. To use this one, press \"Quit ClearPipe\" at the bottom left of those pages, then open it again", *crate::VERSION);
                }
                return Ok(());
            }
            running::Place::Free(l) => {
                addr = format!("{host}:{}", l.local_addr()?.port());
                free = Some(l);
            }
        }
    }
    let mut project = Project::open(&project_root)?;
    if project.settings.public_url.is_empty() {
        project.settings.public_url = format!("{scheme}://{addr}");
    }
    let scheduler = Scheduler::for_project(project)?;
    scheduler.run_apart(scheduler::program::this_program()?);
    tokio::task::spawn_blocking(engine::look::sweep);
    // Before anything is served: orders given here would not reach a master with another state file.
    let s = Arc::clone(&scheduler);
    tokio::task::spawn_blocking(move || s.check_alone()).await??;
    let (bound, mut handle) = match free {
        Some(l) => serve_on(l, Arc::clone(&scheduler), Gate(accounts), tls)?,
        None => start_with(Arc::clone(&scheduler), Gate(accounts), tls, &addr).await?,
    };
    let note = running::Note::new(scheme, bound)?;
    let _ = RUNNING.set((note.id.clone(), open.is_some()));
    // Only a second start needs it, so a folder that cannot be written does not stop this one.
    let written = note.write(&project_root).map_err(|e| engine::log!("{e:#}")).ok();
    // Before any job can start.
    let asked = service::serve::asked_by_system();
    scheduler.spawn();
    let (stop, stopped) = std::sync::mpsc::channel::<()>();
    let mut keeper = service::serve::Keeper::new(&project_root)?;
    let watcher = std::thread::spawn(move || {
        while let Err(std::sync::mpsc::RecvTimeoutError::Timeout) = stopped.recv_timeout(std::time::Duration::from_secs(1)) {
            if let Err(e) = keeper.round() {
                engine::log!("services: {e:#}");
            }
        }
        keeper.stop();
    });
    let (rest, rested) = std::sync::mpsc::channel::<()>();
    let (s, root, program) = (Arc::clone(&scheduler), project_root.clone(), scheduler::program::this_program()?);
    let housekeeper = std::thread::spawn(move || housekeeping::auto::watch(&root, &program, &|| s.in_charge(), &rested));
    let (halt, halted) = std::sync::mpsc::channel::<()>();
    let versions = std::thread::spawn(move || history::watch(&project_root, &halted));
    engine::tell!("ClearPipe master running at {scheme}://{bound}");
    engine::tell!("Schedules: {scheme}://{bound}/schedule");
    engine::tell!("Services: {scheme}://{bound}/service");
    engine::tell!("Press Ctrl+C to stop.");
    if let Some(o) = &open {
        show(o, &note.url);
    }
    tokio::select! {
        _ = asked => {
            handle.abort();
        }
        _ = QUIT.notified() => {
            handle.abort();
        }
        _ = &mut handle => {}
    }
    STOPPING.send_replace(true);
    drop((stop, halt, rest, written));
    crate::data::end().await;
    let _ = tokio::time::timeout(std::time::Duration::from_secs(30), PAGE_RUNS.write()).await;
    let _ = tokio::task::spawn_blocking(move || (watcher.join(), versions.join(), housekeeper.join())).await;
    Ok(())
}

/// What a page may load and run: only what this program serves. Text from the data that got into a
/// page as a script would so not run, and no other site can show the pages inside its own.
const CONTENT_RULES: &str = "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; object-src 'none'; base-uri 'none'; form-action 'self'; frame-ancestors 'self'";

/// Send an answer and close. `headers` are those that it needs besides the usual ones. A browser
/// keeps nothing of it.
async fn send(stream: &mut (impl AsyncWrite + Unpin), status: &str, content_type: &str, headers: &str, body: &[u8]) -> Result<()> {
    send_as(stream, status, content_type, headers, "no-store", body).await
}

/// A name for the content of a script or a style sheet. They are part of the program and hold no
/// data, so a browser may keep them; it asks each time whether its copy is still the one, and gets
/// the file again only after the program was replaced by one where it differs.
fn content_name(body: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let d = Sha256::digest(body);
    format!("\"{}\"", d[..12].iter().map(|b| format!("{b:02x}")).collect::<String>())
}

/// Is this answer a file of the program that a browser may keep?
fn may_be_kept(method: &str, status: &str, content_type: &str) -> bool {
    method == "GET" && status == "200 OK" && ["application/javascript", "text/css"].iter().any(|t| content_type.starts_with(t))
}

/// Send a script or a style sheet, or only the word that the browser's copy is still right.
async fn send_kept(stream: &mut (impl AsyncWrite + Unpin), content_type: &str, has: &str, body: &[u8]) -> Result<()> {
    let name = content_name(body);
    let headers = format!("ETag: {name}\r\n");
    // A browser may send several names, or mark one as weak.
    if has.split(',').any(|h| h.trim().trim_start_matches("W/") == name) {
        return send_as(stream, "304 Not Modified", content_type, &headers, "no-cache", &[]).await;
    }
    send_as(stream, "200 OK", content_type, &headers, "no-cache", body).await
}

async fn send_as(stream: &mut (impl AsyncWrite + Unpin), status: &str, content_type: &str, headers: &str, cache: &str, body: &[u8]) -> Result<()> {
    let head = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n{headers}Content-Security-Policy: {CONTENT_RULES}\r\nX-Content-Type-Options: nosniff\r\nReferrer-Policy: same-origin\r\nCache-Control: {cache}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(body).await?;
    stream.flush().await?;
    Ok(())
}

/// What is sent piece by piece instead of a body.
enum Download {
    File(fs::File),
    /// Made while it is sent, so nobody knows its size before.
    Pieces(tokio::sync::mpsc::Receiver<std::io::Result<Vec<u8>>>),
}

/// When making it fails, the end is missing, so that the browser does not take it for complete.
async fn send_pieces(stream: &mut (impl AsyncWrite + Unpin), content_type: &str, headers: &str, mut pieces: tokio::sync::mpsc::Receiver<std::io::Result<Vec<u8>>>) -> Result<()> {
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nTransfer-Encoding: chunked\r\n{headers}Content-Security-Policy: {CONTENT_RULES}\r\nX-Content-Type-Options: nosniff\r\nReferrer-Policy: same-origin\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).await?;
    while let Some(piece) = pieces.recv().await {
        let piece = piece.context("the download could not be made")?;
        if piece.is_empty() {
            continue;
        }
        let whole = [format!("{:x}\r\n", piece.len()).as_bytes(), &piece, b"\r\n"].concat();
        tokio::time::timeout(REQUEST_WAIT, stream.write_all(&whole)).await.context("the download was not taken")??;
    }
    stream.write_all(b"0\r\n\r\n").await?;
    stream.flush().await?;
    Ok(())
}

/// Send a file as it is, a piece at a time. Whoever stops taking it does not hold a place for ever.
async fn send_file(stream: &mut (impl AsyncWrite + Unpin), content_type: &str, headers: &str, file: fs::File) -> Result<()> {
    let size = file.metadata()?.len();
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {size}\r\n{headers}Content-Security-Policy: {CONTENT_RULES}\r\nX-Content-Type-Options: nosniff\r\nReferrer-Policy: same-origin\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).await?;
    // Not more than was promised, also when the file grows meanwhile.
    let mut file = tokio::fs::File::from_std(file).take(size);
    let mut piece = vec![0u8; 256 * 1024];
    loop {
        let n = file.read(&mut piece).await?;
        if n == 0 {
            break;
        }
        tokio::time::timeout(REQUEST_WAIT, stream.write_all(&piece[..n])).await.context("the download was not taken")??;
    }
    stream.flush().await?;
    Ok(())
}

async fn handle_connection<S: AsyncRead + AsyncWrite + Unpin>(mut stream: S, scheduler: Arc<Scheduler>, gate: Gate, from: From) -> Result<()> {
    let Some(req) = read_http_request(&mut stream).await? else {
        return Ok(());
    };
    let own_page = is_own_page(&req, from.local);
    let HttpRequest { method, target, cookies, bearer, body, has, .. } = req;
    let (path, query) = split_query(&target);
    // Before anything else is looked at. What is refused here never reaches the list below.
    let mut me = None;
    if own_page {
        let entry = match (method.as_str(), path) {
            (m, p) if is_public(m, p) => Ok(Entry::Open),
            // A system outside says that its data is ready.
            ("POST", "/api/schedule/notify") if crate::signin::is_notify_key(&bearer) => Ok(Entry::Open),
            _ => gate.entry(&cookies).await,
        };
        let special = match (method.as_str(), path, entry) {
            (_, _, Err(e)) => Some(Err(e)),
            ("POST", "/api/login", _) => Some(gate.sign_in(from, &body).await),
            ("POST", "/api/logout", _) => Some(gate.sign_out(from, &cookies).await),
            (_, _, Ok(Entry::Out)) => Some(Ok(turn_away(&method, &target))),
            (m, p, Ok(entry)) => {
                if let Entry::In(a) = entry {
                    me = Some(a);
                }
                // As long as there are no accounts, everybody may do everything.
                let refused = me.as_ref().and_then(|me| access::refusal(me, m, p, &body));
                match (m, p) {
                    _ if refused.is_some() => {
                        if access::is_recorded(m, p) {
                            gate.note(record(me.as_ref(), from, &scheduler, p, access::item(p, &query, &body), false)).await;
                        }
                        refused.map(Ok)
                    }
                    ("GET", "/api/accounts") => Some(gate.accounts(from, me.as_ref(), None).await),
                    ("POST", "/api/accounts") => Some(gate.accounts(from, me.as_ref(), Some(&body)).await),
                    ("POST", "/api/password") => Some(gate.new_password(from, me.as_ref(), &body).await),
                    ("GET", "/api/records") => Some(gate.records(query.get("before").and_then(|b| b.parse().ok()), query.get("who").cloned().unwrap_or_default()).await),
                    _ => None,
                }
            }
        };
        if let Some(answer) = special {
            let Answer { status, headers, body } = answer.unwrap_or_else(|e| {
                engine::log!("sign-in: {e:#}");
                let (status, _, body) = err_json(500, "the accounts of this machine cannot be read; the log says why".to_string());
                Answer { status, headers: String::new(), body }
            });
            return send(&mut stream, status, "application/json; charset=utf-8", &headers, &body).await;
        }
    }
    let sight = Sight::of(me.as_ref());
    // Without accounts, only whoever sits at this machine may change the passwords it keeps.
    if path == "/api/connection/password" && me.is_none() && !(from.local && from.peer.is_loopback()) {
        let why = serde_json::json!({ "error": "a password can only be typed on the machine itself while ClearPipe has no accounts" });
        return send(&mut stream, "403 Forbidden", "application/json", "", why.to_string().as_bytes()).await;
    }
    // It is large, so it is kept off the stack.
    let mut file = None;
    let work = Box::pin(answer_call(&scheduler, own_page, sight, me.as_ref(), &method, path, &query, &body, &mut file));
    let (status, content_type, headers, answer) = crate::signin::as_person(me.clone(), work).await;
    if me.is_some() && access::is_recorded(&method, path) {
        let item = match path {
            "/api/data/download" => query.get("id").map(|id| crate::data::about(id)).unwrap_or_default(),
            _ => access::item(path, &query, &body),
        };
        gate.note(record(me.as_ref(), from, &scheduler, path, item, status == "200 OK")).await;
    }
    match file {
        Some(Download::Pieces(pieces)) => send_pieces(&mut stream, content_type, &headers, pieces).await,
        Some(Download::File(file)) => send_file(&mut stream, content_type, &headers, file).await,
        None if may_be_kept(&method, status, content_type) && headers.is_empty() => send_kept(&mut stream, content_type, &has, &answer).await,
        None => send(&mut stream, status, content_type, &headers, &answer).await,
    }
}

fn record(me: Option<&accounts::Account>, from: From, scheduler: &Scheduler, path: &str, item: String, ok: bool) -> accounts::Record {
    let project = scheduler.project().root.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    accounts::Record { who: me.map(|m| m.name.clone()).unwrap_or_default(), place: from.peer.to_string(), project, what: path.to_string(), item, ok, ..Default::default() }
}

#[allow(clippy::too_many_arguments)]
async fn answer_call(
    scheduler: &Arc<Scheduler>,
    own_page: bool,
    sight: Sight,
    me: Option<&accounts::Account>,
    method: &str,
    path: &str,
    query: &HashMap<String, String>,
    body: &[u8],
    // A file to send instead of the body, which is then empty.
    file: &mut Option<Download>,
) -> (&'static str, &'static str, String, Vec<u8>) {
    let mut headers = String::new();
    let project = scheduler.project();
    let root = &project.root;
    let defaults = ProjectDefaults::load_from_dir(root).unwrap_or_default();

    // Every save is a version, apart from what was changed with something else before it.
    let editing = own_page && method == "POST" && history::is_edit(path, body);
    let refused = if editing || path == "/api/history/restore" { crate::release::refuse_edit(root) } else { None };
    let editing = editing && refused.is_none();
    // Another program may have installed a package.
    if let Err(e) = scheduler.refresh() {
        engine::log!("Scheduler: {e:#}");
    }
    let turn = if editing { Some(history::turn().await) } else { None };
    if editing {
        history::keep(root, &How::Outside);
    }

    let (status, content_type, resp_body) = match (method, path) {
        _ if !own_page => err_json(400, "request from another web site refused".to_string()),
        _ if refused.is_some() => err_json(400, refused.unwrap_or_default()),
        ("GET", "/") | ("GET", "/index.html") => {
            ("200 OK", "text/html; charset=utf-8", INDEX_HTML.as_bytes().to_vec())
        }
        ("GET", "/login") => ("200 OK", "text/html; charset=utf-8", LOGIN_HTML.as_bytes().to_vec()),
        ("GET", "/login.js") => ("200 OK", "application/javascript; charset=utf-8", LOGIN_JS.as_bytes().to_vec()),
        ("GET", "/login.css") => ("200 OK", "text/css; charset=utf-8", LOGIN_CSS.as_bytes().to_vec()),
        ("GET", running::ALIVE) => json_result(Ok(json!({ "id": RUNNING.get().map(|r| &r.0) }))),
        ("POST", "/api/quit") if may_quit() => {
            tokio::spawn(async {
                // The page gets its answer first.
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                QUIT.notify_one();
            });
            json_result(Ok(json!({ "ok": true })))
        }
        ("GET", "/api/me") => json_result(Ok(access::rights(me, may_quit()))),
        ("GET", "/favicon.ico") => ("200 OK", "image/x-icon", ICON.to_vec()),
        ("GET", "/styles.css") => {
            ("200 OK", "text/css; charset=utf-8", STYLES_CSS.as_bytes().to_vec())
        }
        ("GET", "/app.js") => (
            "200 OK",
            "application/javascript; charset=utf-8",
            APP_JS.as_bytes().to_vec(),
        ),
        ("GET", "/settings.js") => (
            "200 OK",
            "application/javascript; charset=utf-8",
            SETTINGS_JS.as_bytes().to_vec(),
        ),
        ("GET", "/lang.js") => ("200 OK", "application/javascript; charset=utf-8", LANG_JS.as_bytes().to_vec()),
        ("GET", "/lang/zh.js") => ("200 OK", "application/javascript; charset=utf-8", crate::languages::script(LANG_ZH)),
        ("GET", "/lang/ja.js") => ("200 OK", "application/javascript; charset=utf-8", crate::languages::script(LANG_JA)),
        ("GET", "/text.js") => ("200 OK", "application/javascript; charset=utf-8", TEXT_JS.as_bytes().to_vec()),
        ("GET", "/schedule") => ("200 OK", "text/html; charset=utf-8", SCHEDULE_HTML.as_bytes().to_vec()),
        ("GET", "/schedule.css") => ("200 OK", "text/css; charset=utf-8", SCHEDULE_CSS.as_bytes().to_vec()),
        ("GET", "/schedule.js") => {
            ("200 OK", "application/javascript; charset=utf-8", SCHEDULE_JS.as_bytes().to_vec())
        }
        ("GET", "/service") => ("200 OK", "text/html; charset=utf-8", SERVICE_HTML.as_bytes().to_vec()),
        ("GET", "/page.css") => ("200 OK", "text/css; charset=utf-8", PAGE_CSS.as_bytes().to_vec()),
        ("GET", "/shell.css") => ("200 OK", "text/css; charset=utf-8", SHELL_CSS.as_bytes().to_vec()),
        ("GET", "/shell.js") => ("200 OK", "application/javascript; charset=utf-8", SHELL_JS.as_bytes().to_vec()),
        ("GET", "/alldata.js") => ("200 OK", "application/javascript; charset=utf-8", crate::assets::ALLDATA_JS.as_bytes().to_vec()),
        ("GET", "/overview.js") => ("200 OK", "application/javascript; charset=utf-8", OVERVIEW_JS.as_bytes().to_vec()),
        ("GET", "/icons.js") => ("200 OK", "application/javascript; charset=utf-8", ICONS_JS.as_bytes().to_vec()),
        ("GET", "/monitor") => ("200 OK", "text/html; charset=utf-8", MONITOR_HTML.as_bytes().to_vec()),
        ("GET", "/monitor.js") => ("200 OK", "application/javascript; charset=utf-8", MONITOR_JS.as_bytes().to_vec()),
        ("GET", "/map.js") => ("200 OK", "application/javascript; charset=utf-8", MAP_JS.as_bytes().to_vec()),
        ("GET", "/checks") => ("200 OK", "text/html; charset=utf-8", CHECKS_HTML.as_bytes().to_vec()),
        ("GET", "/checks.js") => ("200 OK", "application/javascript; charset=utf-8", CHECKS_JS.as_bytes().to_vec()),
        ("GET", "/compare") => ("200 OK", "text/html; charset=utf-8", COMPARE_HTML.as_bytes().to_vec()),
        ("GET", "/compare.js") => ("200 OK", "application/javascript; charset=utf-8", COMPARE_JS.as_bytes().to_vec()),
        ("GET", "/compare.css") => ("200 OK", "text/css; charset=utf-8", COMPARE_CSS.as_bytes().to_vec()),
        ("GET", "/dictionary") => ("200 OK", "text/html; charset=utf-8", DICTIONARY_HTML.as_bytes().to_vec()),
        ("GET", "/dictionary.js") => ("200 OK", "application/javascript; charset=utf-8", DICTIONARY_JS.as_bytes().to_vec()),
        ("GET", "/format") => ("200 OK", "text/html; charset=utf-8", FORMAT_HTML.as_bytes().to_vec()),
        ("GET", "/format.js") => ("200 OK", "application/javascript; charset=utf-8", FORMAT_JS.as_bytes().to_vec()),
        ("GET", "/service.js") => {
            ("200 OK", "application/javascript; charset=utf-8", SERVICE_JS.as_bytes().to_vec())
        }
        ("GET", "/dataset") => ("200 OK", "text/html; charset=utf-8", DATASET_HTML.as_bytes().to_vec()),
        ("GET", "/dataset.js") => ("200 OK", "application/javascript; charset=utf-8", DATASET_JS.as_bytes().to_vec()),
        ("GET", "/api/objects") => json_result(crate::objects::list(&scheduler.project(), &defaults)),
        ("GET", "/source.js") => ("200 OK", "application/javascript; charset=utf-8", SOURCE_JS.as_bytes().to_vec()),
        ("GET", "/history") => ("200 OK", "text/html; charset=utf-8", HISTORY_HTML.as_bytes().to_vec()),
        ("GET", "/history.js") => ("200 OK", "application/javascript; charset=utf-8", HISTORY_JS.as_bytes().to_vec()),
        ("GET", "/history.css") => ("200 OK", "text/css; charset=utf-8", HISTORY_CSS.as_bytes().to_vec()),
        ("GET", "/grid.js") => ("200 OK", "application/javascript; charset=utf-8", GRID_JS.as_bytes().to_vec()),
        ("GET", "/project") => ("200 OK", "text/html; charset=utf-8", PROJECT_HTML.as_bytes().to_vec()),
        ("GET", "/project.js") => ("200 OK", "application/javascript; charset=utf-8", PROJECT_JS.as_bytes().to_vec()),
        ("GET", "/connection") => ("200 OK", "text/html; charset=utf-8", CONNECTION_HTML.as_bytes().to_vec()),
        ("GET", "/connection.js") => ("200 OK", "application/javascript; charset=utf-8", CONNECTION_JS.as_bytes().to_vec()),
        ("GET", "/params") => ("200 OK", "text/html; charset=utf-8", PARAMS_HTML.as_bytes().to_vec()),
        ("GET", "/tests.js") => ("200 OK", "application/javascript; charset=utf-8", TESTS_JS.as_bytes().to_vec()),
        ("GET", "/params.js") => ("200 OK", "application/javascript; charset=utf-8", PARAMS_JS.as_bytes().to_vec()),
        ("GET", "/calendar") => ("200 OK", "text/html; charset=utf-8", CALENDAR_HTML.as_bytes().to_vec()),
        ("GET", "/calendar.js") => ("200 OK", "application/javascript; charset=utf-8", CALENDAR_JS.as_bytes().to_vec()),
        ("GET", "/form.css") => ("200 OK", "text/css; charset=utf-8", FORM_CSS.as_bytes().to_vec()),
        ("POST", "/api/new") => match serde_json::from_slice(body) {
            Ok(r) => json_result(crate::source::create(&scheduler.project(), &defaults, r)),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("GET", "/api/source") => {
            let get = |k: &str| query.get(k).map(String::as_str).unwrap_or_default();
            json_result(crate::source::read(root, get("kind"), get("file")).map(|mut v| {
                v["connections"] = json!(crate::model::connection_names(root));
                v["calendars"] = json!(scheduler.project().calendars().keys().collect::<Vec<_>>());
                v
            }))
        }
        ("POST", "/api/source") => match serde_json::from_slice(body) {
            Ok(r) => json_result(crate::source::change(root, r)),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("POST", "/api/rename") => match serde_json::from_slice(body) {
            Ok(r) => json_result(crate::names::rename(scheduler, &defaults, r)),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("POST", "/api/copy") => match serde_json::from_slice(body) {
            Ok(r) => json_result(crate::names::copy(root, r)),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("POST", "/api/delete") => match serde_json::from_slice(body) {
            Ok(r) => json_result(crate::names::delete(scheduler, &defaults, r)),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("GET", "/users") => ("200 OK", "text/html; charset=utf-8", USERS_HTML.as_bytes().to_vec()),
        ("GET", "/users.js") => ("200 OK", "application/javascript; charset=utf-8", USERS_JS.as_bytes().to_vec()),
        ("GET", "/release") => ("200 OK", "text/html; charset=utf-8", RELEASE_HTML.as_bytes().to_vec()),
        ("GET", "/release.js") => ("200 OK", "application/javascript; charset=utf-8", RELEASE_JS.as_bytes().to_vec()),
        ("GET", "/api/release") => json_result(crate::release::overview(root, &project.settings.env)),
        ("POST", "/api/baseline") => match serde_json::from_slice::<serde_json::Value>(body) {
            Ok(r) => {
                let named = r["name"].as_str().map(|n| (n.trim(), r["note"].as_str().unwrap_or_default()));
                json_result(Box::pin(crate::release::baseline(root, &project.settings.env, named)).await)
            }
            Err(e) => err_json(400, format!("invalid request: {e}")),
        },
        ("GET", "/api/baseline/package") => match crate::release::package(root, query.get("name").map(String::as_str).unwrap_or_default()).and_then(|p| p.write()) {
            Ok(bytes) => ("200 OK", "application/zip", bytes),
            Err(e) => err_json(400, format!("{e:#}")),
        },
        ("POST", "/api/file") => {
            let is = |k: &str| query.get(k).map(String::as_str).unwrap_or_default();
            json_result(crate::given::keep(root, is("name"), body, is("replace") == "1"))
        }
        ("POST", "/api/file/look") => match serde_json::from_slice::<serde_json::Value>(body) {
            Ok(r) => json_result(crate::given::look(root, r["uri"].as_str().unwrap_or_default())),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("POST", "/api/file/overview") => match serde_json::from_slice(body) {
            Ok(r) => json_result(Box::pin(crate::overview::of_file(root, &defaults, r, engine::OVERVIEW_ROWS)).await),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("POST", "/api/file/columns") => match serde_json::from_slice::<serde_json::Value>(body) {
            Ok(r) => json_result(crate::given::columns(root, r["uri"].as_str().unwrap_or_default())),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        // The file comes twice: to see what it would do, and to do it.
        ("POST", "/api/package/install") | ("POST", "/api/package/use") => {
            let _turn = history::turn().await;
            let p = match path {
                "/api/package/use" => versions::kept_package(root, query.get("name").map(String::as_str).unwrap_or_default()),
                _ => versions::Package::read(body),
            };
            match p {
                Ok(p) => json_result(Box::pin(crate::release::install(scheduler, &project.settings.env, &p, query.get("agreed").map(String::as_str))).await),
                Err(e) => err_json(400, format!("{e:#}")),
            }
        }
        ("GET", "/api/history") => {
            let _turn = history::turn().await;
            json_result(history::list(root, query))
        }
        ("GET", "/api/history/gone") => {
            let _turn = history::turn().await;
            json_result(history::gone(root))
        }
        ("GET", "/api/history/at") => json_result(history::at(root, query)),
        ("GET", "/api/history/show") => json_result(history::show(root, query)),
        ("POST", "/api/history/restore") => match serde_json::from_slice(body) {
            Ok(r) => {
                let _turn = history::turn().await;
                json_result(history::restore(scheduler, r))
            }
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("GET", "/api/config") => json_result(crate::config::get(&scheduler.project(), query.get("file").map(String::as_str).unwrap_or_default())),
        ("POST", "/api/config") => match serde_json::from_slice(body) {
            Ok(r) => json_result(crate::config::change(&scheduler.project(), r)),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("POST", "/api/connection/try") => match serde_json::from_slice::<serde_json::Value>(body) {
            Ok(r) => json_result(Box::pin(crate::config::try_connection(&scheduler.project(), r["id"].as_str().unwrap_or_default())).await),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("POST", "/api/connection/password") => match serde_json::from_slice::<serde_json::Value>(body) {
            Ok(r) => json_result(crate::config::change_password(&scheduler.project(), r["id"].as_str().unwrap_or_default(), r["password"].as_str().map(String::from)).await),
            // The answer must not repeat what was sent.
            Err(_) => err_json(400, "invalid JSON".to_string()),
        },
        ("POST", p @ ("/api/connection/tables" | "/api/connection/columns")) => match serde_json::from_slice::<serde_json::Value>(body) {
            Ok(r) => {
                let (project, id) = (scheduler.project(), r["id"].as_str().unwrap_or_default());
                json_result(if p.ends_with("tables") {
                    crate::config::tables(&project, id).await
                } else {
                    crate::config::table_columns(&project, id, r["table"].as_str().unwrap_or_default()).await
                })
            }
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("GET", "/api/databases") => json_result(crate::config::databases(&scheduler.project())),
        ("POST", "/api/connection/overview") => json_result(Box::pin(crate::overview::of_table(&scheduler.project(), &defaults, body, sight)).await),
        ("GET", "/api/params") => json_result(crate::tables::params(root, &defaults, query.get("id").map(String::as_str).unwrap_or_default())),
        ("POST", "/api/params") => match serde_json::from_slice(body) {
            Ok(r) => json_result(crate::tables::change_params(root, &defaults, r)),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("GET", "/api/calendar") => json_result(crate::tables::calendar(root, query.get("id").map(String::as_str).unwrap_or_default())),
        ("POST", "/api/calendar") => match serde_json::from_slice(body) {
            Ok(r) => json_result(crate::tables::change_calendar(root, r)),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("GET", "/api/dictionary") => json_result(crate::dictionary::find(root, &scheduler.project().settings.env, &defaults).await),
        ("GET", "/api/checks") => json_result(crate::checks::day(root, &scheduler.project().settings.env, &defaults, query.get("date").map(String::as_str))),
        ("GET", "/api/compares") => json_result(crate::compares::list(scheduler, sight)),
        (_, p) if p == "/api/compare" || p.starts_with("/api/compare/") => {
            match Box::pin(crate::compares::answer(scheduler, method, p, query, body, sight, me)).await {
                Ok((kind, bytes)) => ("200 OK", kind, bytes),
                Err(e) => err_json(400, format!("{e:#}")),
            }
        }
        ("GET", "/api/sent") => json_result(crate::sent::list(&project, sight)),
        ("POST", "/api/sent/arrived" | "/api/sent/again") => match serde_json::from_slice(body) {
            Ok(r) => json_result(crate::sent::settle(&project, r, path.ends_with("/arrived"), me)),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("GET", "/sent.js") => ("200 OK", "application/javascript; charset=utf-8", SENT_JS.as_bytes().to_vec()),
        ("GET", "/api/format") => {
            json_result(crate::objects::format(root, &defaults, query.get("file").map(String::as_str).unwrap_or_default()))
        }
        ("GET", "/api/datasets") => {
            let env = query.get("env").map_or("dev", String::as_str);
            json_result(engine::query::list_datasets(&engine::query::Datasets { root, defaults: &defaults, env, personal: Default::default() }))
        }
        ("POST", "/api/data/ask" | "/api/data/rows" | "/api/data/stop" | "/api/data/close") => {
            let what = path.rsplit('/').next().unwrap_or_default();
            json_result(Box::pin(crate::data::answer(what, scheduler, root, &defaults, body, sight, me.map(|a| a.name.as_str()))).await)
        }
        ("GET", "/api/services") => json_result(service::view::overview(root)),
        ("GET", "/api/service") => {
            json_result(service::view::detail(root, query.get("id").map(String::as_str).unwrap_or_default()))
        }
        ("POST", "/api/service/switch") => match serde_json::from_slice::<SwitchReq>(body) {
            Ok(r) => json_result(service::view::switch(root, &r.id, r.on, true).map(|()| json!({ "ok": true }))),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("POST", "/api/service/use") => match serde_json::from_slice::<UseReq>(body) {
            Ok(r) => json_result(service::view::use_new(root, &r.id).map(|()| json!({ "ok": true }))),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("POST", "/api/service/map") => match serde_json::from_slice::<MapReq>(body) {
            Ok(r) => json_result(service::mapping::save(root, &r.id, &r.map).map(|()| json!({ "ok": true }))),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("POST", "/api/service/try") => match serde_json::from_slice::<TryReq>(body) {
            Ok(r) => json_result(try_map(root, r)),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("POST", "/api/service/try-reply") => match serde_json::from_slice::<TryReq>(body) {
            Ok(r) => json_result(try_reply(root, r).await),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("GET", "/api/service/reply") => {
            let id = query.get("id").map_or("", String::as_str);
            let env = service::settings::Settings::load(root).map(|s| s.env);
            match env {
                Ok(env) => json_result(service::live::reply_columns(root, id, &env).await),
                Err(e) => err_json(400, format!("{e:#}")),
            }
        }
        ("POST", "/api/service/load") => match serde_json::from_slice::<LoadReq>(body) {
            Ok(r) => json_result(service::watch::load_again(root, &r.id, &r.what).map(|all| json!({ "queued": all }))),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("GET", "/api/pipelines") => json_result(list_pipelines(root, &defaults)),
        ("GET", "/api/pipeline") => {
            let file = query.get("file").map(|s| s.as_str()).unwrap_or("");
            match resolve_pipeline_file(root, file) {
                Ok(p) => {
                    read_parquet_columns(root, &p, &scheduler.project().settings.env, &defaults).await;
                    json_result(build_pipeline_graph(root, file, &p, &defaults))
                }
                Err(e) => err_json(400, e.to_string()),
            }
        }
        ("POST", "/api/pipeline/save") => match serde_json::from_slice::<SaveReq>(body) {
            Ok(req) => json_result(handle_save(root, req, &defaults)),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("POST", "/api/pipeline/layout") => match serde_json::from_slice::<LayoutReq>(body) {
            Ok(req) => json_result(handle_layout(root, req)),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("POST", "/api/pipeline/auto-layout") => match serde_json::from_slice::<FileReq>(body) {
            Ok(req) => json_result(handle_auto_layout(root, req, &defaults)),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("POST", "/api/pipeline/patch-node") => {
            match serde_json::from_slice::<PatchNodeReq>(body) {
                Ok(req) => json_result(handle_patch_node(root, req, &defaults)),
                Err(e) => err_json(400, format!("invalid JSON: {e}")),
            }
        }
        ("POST", "/api/pipeline/patch-settings") => {
            match serde_json::from_slice::<PatchSettingsReq>(body) {
                Ok(req) => json_result(handle_patch_settings(root, req, &defaults)),
                Err(e) => err_json(400, format!("invalid JSON: {e}")),
            }
        }
        ("POST", "/api/pipeline/outputs") => match serde_json::from_slice::<OutputsReq>(body) {
            Ok(req) => json_result(handle_outputs(root, req, &defaults)),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("POST", "/api/pipeline/patch-mapping") => {
            match serde_json::from_slice::<PatchMappingReq>(body) {
                Ok(req) => json_result(handle_patch_mapping(root, req, &defaults)),
                Err(e) => err_json(400, format!("invalid JSON: {e}")),
            }
        }
        ("POST", "/api/pipeline/patch-fsm") => {
            match serde_json::from_slice::<PatchFsmReq>(body) {
                Ok(req) => json_result(handle_patch_fsm(root, req, &defaults)),
                Err(e) => err_json(400, format!("invalid JSON: {e}")),
            }
        }
        ("POST", "/api/pipeline/connect") => match serde_json::from_slice::<ConnectReq>(body) {
            Ok(req) => json_result(handle_connect(root, req, &defaults)),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("POST", "/api/pipeline/add-node") => match serde_json::from_slice::<AddNodeReq>(body) {
            Ok(req) => json_result(handle_add_node(root, req, &defaults)),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("POST", "/api/pipeline/delete-node") => {
            match serde_json::from_slice::<DeleteNodeReq>(body) {
                Ok(req) => json_result(handle_delete_node(root, req, &defaults)),
                Err(e) => err_json(400, format!("invalid JSON: {e}")),
            }
        }
        ("POST", "/api/pipeline/rename-node") => {
            match serde_json::from_slice::<RenameNodeReq>(body) {
                Ok(req) => json_result(handle_rename_node(root, req, &defaults)),
                Err(e) => err_json(400, format!("invalid JSON: {e}")),
            }
        }
        ("POST", "/api/pipeline/disconnect") => {
            match serde_json::from_slice::<DisconnectReq>(body) {
                Ok(req) => json_result(handle_disconnect(root, req, &defaults)),
                Err(e) => err_json(400, format!("invalid JSON: {e}")),
            }
        }
        ("POST", "/api/output/preview") => {
            match serde_json::from_slice::<OutputPreviewReq>(body) {
                Ok(req) => json_result(Box::pin(handle_output_preview(root, req, &defaults, sight)).await),
                Err(e) => err_json(400, format!("invalid JSON: {e}")),
            }
        }
        ("GET", "/api/output/download") => {
            let req_path = query.get("path").map(|s| s.as_str()).unwrap_or("");
            match sight.may_download(root, &defaults, req_path).and_then(|()| handle_output_download(root, req_path)) {
                Ok((filename, ctype, open)) => {
                    headers = named(&filename);
                    *file = Some(Download::File(open));
                    ("200 OK", ctype, Vec::new())
                }
                Err(e) => err_json(400, e.to_string()),
            }
        }
        ("GET", "/api/data/download") => match crate::data::download(root, query, sight, me.map(|a| a.name.as_str())).await {
            Ok((filename, ctype, pieces)) => {
                headers = named(&filename);
                *file = Some(Download::Pieces(pieces));
                ("200 OK", ctype, Vec::new())
            }
            Err(e) => err_json(400, e.to_string()),
        },
        ("POST", "/api/pipeline/tests") => match serde_json::from_slice::<TestsReq>(body) {
            Ok(req) => json_result(Box::pin(handle_tests(root, req, &defaults)).await),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("POST", "/api/pipeline/test") => match serde_json::from_slice::<FileReq>(body) {
            Ok(req) => json_result(Box::pin(handle_test(root, req, &defaults)).await),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("POST", "/api/pipeline/run") => match serde_json::from_slice::<RunReq>(body) {
            Ok(req) => json_result(Box::pin(handle_run(root, req, &defaults)).await),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("POST", "/api/pipeline/peek") => match serde_json::from_slice::<PeekReq>(body) {
            Ok(req) => json_result(Box::pin(handle_peek(root, req, &defaults, sight)).await),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("POST", "/api/pipeline/overview") => match serde_json::from_slice::<PeekReq>(body) {
            Ok(r) => json_result(match resolve_pipeline_file(root, &r.file) {
                Ok(p) => Box::pin(crate::overview::of_source(root, &defaults, &p, &r.target, &r.env, r.params, sight)).await,
                Err(e) => Err(e),
            }),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("POST", "/api/pipeline/add-checks") => match serde_json::from_slice::<AddChecksReq>(body) {
            Ok(req) => json_result(handle_add_checks(root, req, &defaults)),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("POST", "/api/pipeline/columns") => match serde_json::from_slice::<ColumnsReq>(body) {
            Ok(req) => json_result(Box::pin(handle_columns(root, req, &defaults, sight)).await),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        ("POST", "/api/pipeline/dates") => match serde_json::from_slice::<ColumnsReq>(body) {
            Ok(req) => json_result(handle_dates(root, req, &defaults)),
            Err(e) => err_json(400, format!("invalid JSON: {e}")),
        },
        (_, p) if p.starts_with("/api/schedule") => {
            let answer = match method {
                "GET" => crate::schedule::get(scheduler, p, query),
                "POST" => crate::schedule::post(scheduler, p, body),
                _ => None,
            };
            answer.map_or_else(|| err_json(404, format!("not found: {method} {path}")), json_result)
        }
        _ => err_json(404, format!("not found: {method} {path}")),
    };
    if editing {
        history::keep(root, &How::Page);
    }
    drop(turn);

    // The answers about the work are the same for all, apart from what may hold data.
    if !sight.sees_messages() && access::is_about_work(path) {
        if let Ok(mut v) = serde_json::from_slice::<serde_json::Value>(&resp_body) {
            access::conceal(&mut v);
            return (status, content_type, headers, v.to_string().into_bytes());
        }
    }
    (status, content_type, headers, resp_body)
}

fn handle_save(
    root: &Path,
    req: SaveReq,
    defaults: &ProjectDefaults,
) -> Result<crate::model::PipelineGraphResponse> {
    let p = resolve_pipeline_file(root, &req.file)?;
    if fs::read_to_string(&p)? != req.was {
        bail!("the file was changed elsewhere since you opened it; load the page again");
    }
    // Reject forbidden `~~~~` inside TOML blocks before writing to disk.
    if let Err(pipemd::PipeMdError::ForbiddenFenceInContent { line }) = parse_pipe_md(&req.raw_md) {
        bail!("forbidden '~~~~' found inside block content at line {line}; use '----' or '===='");
    }
    atomic_write(&p, req.raw_md.as_bytes())?;
    build_pipeline_graph(root, &req.file, &p, defaults)
}

fn handle_layout(root: &Path, req: LayoutReq) -> Result<serde_json::Value> {
    let p = resolve_pipeline_file(root, &req.file)?;
    save_layout(&p, &LayoutFile { positions: req.positions })?;
    Ok(json!({ "ok": true }))
}

fn handle_auto_layout(
    root: &Path,
    req: FileReq,
    defaults: &ProjectDefaults,
) -> Result<crate::model::PipelineGraphResponse> {
    let p = resolve_pipeline_file(root, &req.file)?;
    let raw = fs::read_to_string(&p)?;
    let doc = parse_pipe_md(&raw)?;
    let ir = compile_outline(&doc, defaults)?;
    let positions = compute_auto_layout(&ir);
    save_layout(&p, &LayoutFile { positions })?;
    build_pipeline_graph(root, &req.file, &p, defaults)
}

fn handle_patch_node(
    root: &Path,
    req: PatchNodeReq,
    defaults: &ProjectDefaults,
) -> Result<crate::model::PipelineGraphResponse> {
    let p = resolve_pipeline_file(root, &req.file)?;
    let raw = fs::read_to_string(&p)?;
    let doc = parse_pipe_md(&raw)?;
    let patched = if req.field == "sql" {
        doc.patch_node_sql(&req.node_id, &req.value)?
    } else {
        doc.patch_node_str(&req.node_id, &req.field, &req.value)?
    };
    atomic_write(&p, crate::source::with_date(root, defaults, patched)?.as_bytes())?;
    build_pipeline_graph(root, &req.file, &p, defaults)
}

/// Save what the file gives back when it is used as a subflow.
fn handle_outputs(root: &Path, req: OutputsReq, defaults: &ProjectDefaults) -> Result<crate::model::PipelineGraphResponse> {
    let p = resolve_pipeline_file(root, &req.file)?;
    let doc = parse_pipe_md(&fs::read_to_string(&p)?)?;
    let mut outputs: Vec<(String, String)> = Vec::new();
    for o in req.outputs {
        let (name, from) = (o.name.trim(), o.from.trim());
        if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            bail!("output name '{name}': use letters, digits and _ only");
        }
        if from.is_empty() {
            bail!("output '{name}' needs a node");
        }
        if outputs.iter().any(|(n, _)| n == name) {
            bail!("there are two outputs called '{name}'");
        }
        outputs.push((name.to_string(), from.to_string()));
    }
    atomic_write(&p, doc.patch_outputs(&outputs)?.as_bytes())?;
    build_pipeline_graph(root, &req.file, &p, defaults)
}

fn handle_patch_settings(
    root: &Path,
    req: PatchSettingsReq,
    defaults: &ProjectDefaults,
) -> Result<crate::model::PipelineGraphResponse> {
    let p = resolve_pipeline_file(root, &req.file)?;
    let doc = parse_pipe_md(&fs::read_to_string(&p)?)?;
    let settings = req
        .settings
        .iter()
        .map(|(k, v)| {
            if k == "id" || k == "type" {
                bail!("'{k}' is not a setting");
            }
            Ok((k.clone(), json_to_toml(v)?))
        })
        .collect::<Result<Vec<_>>>()?;
    let patched = if req.node_id.is_empty() {
        doc.patch_pipeline_settings(settings)?
    } else {
        let outputs = settings.iter().any(|(k, _)| k == "outputs");
        let node = doc.find_node(&req.node_id).and_then(|b| b.doc.get("type")?.as_str());
        let patched = doc.patch_node_settings(&req.node_id, settings)?;
        if outputs && node == Some("transform.map") { parse_pipe_md(&patched)?.sync_mappings(&req.node_id)? } else { patched }
    };
    let patched = crate::source::with_date(root, defaults, patched)?;
    atomic_write(&p, patched.as_bytes())?;
    build_pipeline_graph(root, &req.file, &p, defaults)
}

pub(crate) fn json_to_toml(v: &serde_json::Value) -> Result<Option<toml_edit::Item>> {
    use serde_json::Value as Json;
    Ok(Some(match v {
        Json::Null => return Ok(None),
        Json::Bool(b) => toml_edit::value(*b),
        Json::Number(n) => match n.as_i64() {
            Some(i) => toml_edit::value(i),
            None => toml_edit::value(n.as_f64().context("a number is too large")?),
        },
        // Keep SQL readable in the file.
        Json::String(s) if s.contains('\n') && !s.contains("'''") && !s.contains('\r') => {
            format!("v = '''\n{}\n'''", s.trim_end()).parse::<toml_edit::DocumentMut>()?["v"].clone()
        }
        Json::String(s) => toml_edit::value(s.as_str()),
        Json::Array(a) if a.first().is_some_and(Json::is_object) => {
            let mut list = toml_edit::ArrayOfTables::new();
            for item in a {
                let o = item.as_object().context("lists hold either text or tables")?;
                list.push(json_object_to_table(o)?);
            }
            toml_edit::Item::ArrayOfTables(list)
        }
        Json::Array(a) => {
            let items = a.iter().map(|v| v.as_str().context("lists hold text only"));
            toml_edit::value(items.collect::<Result<toml_edit::Array>>()?)
        }
        Json::Object(o) => toml_edit::Item::Table(json_object_to_table(o)?),
    }))
}

fn json_object_to_table(o: &serde_json::Map<String, serde_json::Value>) -> Result<toml_edit::Table> {
    let mut t = toml_edit::Table::new();
    for (k, v) in o {
        if let Some(item) = json_to_toml(v)? {
            t.insert(k, item);
        }
    }
    Ok(t)
}

fn handle_patch_mapping(
    root: &Path,
    req: PatchMappingReq,
    defaults: &ProjectDefaults,
) -> Result<crate::model::PipelineGraphResponse> {
    let p = resolve_pipeline_file(root, &req.file)?;
    let raw = fs::read_to_string(&p)?;
    let doc = parse_pipe_md(&raw)?;
    let headers = vec![
        "target".to_string(),
        "type".to_string(),
        "expr".to_string(),
        "note".to_string(),
    ];
    let table_md = render_gfm_table(&headers, &req.rows);
    let key = format!("{}.{}", req.node_id, req.port);
    let patched = crate::source::with_date(root, defaults, doc.patch_table(TableAnchorKind::Mapping, &key, &table_md)?)?;
    atomic_write(&p, patched.as_bytes())?;
    build_pipeline_graph(root, &req.file, &p, defaults)
}

fn handle_patch_fsm(
    root: &Path,
    req: PatchFsmReq,
    defaults: &ProjectDefaults,
) -> Result<crate::model::PipelineGraphResponse> {
    let p = resolve_pipeline_file(root, &req.file)?;
    let raw = fs::read_to_string(&p)?;
    let doc = parse_pipe_md(&raw)?;
    let headers = vec![
        "state".to_string(),
        "when".to_string(),
        "target".to_string(),
        "score_delta".to_string(),
    ];
    let table_md = render_gfm_table(&headers, &req.rows);
    let mut patched = doc.patch_table(TableAnchorKind::Transitions, &req.node_id, &table_md)?;
    if let Some(pools) = &req.pools {
        let cleaned: Vec<String> = pools
            .iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        if !cleaned.is_empty() {
            let doc2 = parse_pipe_md(&patched)?;
            patched = doc2.patch_node_string_array(&req.node_id, "pools", &cleaned)?;
        }
    }
    atomic_write(&p, patched.as_bytes())?;
    build_pipeline_graph(root, &req.file, &p, defaults)
}

fn handle_connect(
    root: &Path,
    req: ConnectReq,
    defaults: &ProjectDefaults,
) -> Result<crate::model::PipelineGraphResponse> {
    let p = resolve_pipeline_file(root, &req.file)?;
    let raw = fs::read_to_string(&p)?;
    let doc = parse_pipe_md(&raw)?;
    let input_ref = match req.source_port.as_deref() {
        Some(port) if !port.is_empty() => format!("{}.{port}", req.source),
        _ => req.source,
    };
    let patched = doc.patch_node_input(&req.target, &input_ref, req.target_alias.as_deref())?;
    atomic_write(&p, patched.as_bytes())?;
    build_pipeline_graph(root, &req.file, &p, defaults)
}

/// A step below the source that collects the rows which break a check, and the check that there are
/// none; or rules that every pipeline follows.
fn handle_add_checks(root: &Path, req: AddChecksReq, defaults: &ProjectDefaults) -> Result<crate::model::PipelineGraphResponse> {
    let p = resolve_pipeline_file(root, &req.file)?;
    let doc = parse_pipe_md(&fs::read_to_string(&p)?)?;
    let source = req.target.split('.').next().unwrap_or_default();
    if doc.find_node(source).is_none() || !req.target.chars().all(|c| c.is_ascii_alphanumeric() || "_.".contains(c)) {
        bail!("there is no node '{}'", req.target);
    }
    if req.everywhere {
        crate::rules::add(root, defaults, &doc, source, &req.checks)?;
        return build_pipeline_graph(root, &req.file, &p, defaults);
    }
    let stem = format!("chk_{}", req.target.replace('.', "_").trim_start_matches("src_"));
    let id = (1..).map(|n| if n == 1 { stem.clone() } else { format!("{stem}_{n}") }).find(|i| doc.find_node(i).is_none()).expect("a free name");
    let text = doc.append_node_block(&crate::overview::step(&id, &req.target, &req.checks)?)?;

    let (mut layout, _) = load_layout(&p);
    if let Ok(ir) = compile_outline(&doc, defaults) {
        for (n, at) in compute_auto_layout(&ir) {
            layout.positions.entry(n).or_insert(at);
        }
    }
    let (x, mut y) = layout.positions.get(source).map_or((80.0, 80.0), |s| (s.x + 60.0, s.y + 150.0));
    while layout.positions.values().any(|o| (o.x - x).abs() < 240.0 && (o.y - y).abs() < 130.0) {
        y += 40.0;
    }
    atomic_write(&p, text.as_bytes())?;
    layout.positions.insert(id, NodePosition { x, y });
    save_layout(&p, &layout)?;
    build_pipeline_graph(root, &req.file, &p, defaults)
}

fn handle_add_node(
    root: &Path,
    req: AddNodeReq,
    defaults: &ProjectDefaults,
) -> Result<crate::model::PipelineGraphResponse> {
    let p = resolve_pipeline_file(root, &req.file)?;
    let safe_id = req.id.trim();
    if safe_id.is_empty()
        || !safe_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        bail!("node id must be alphanumeric/underscore");
    }

    let raw = fs::read_to_string(&p)?;
    let doc = parse_pipe_md(&raw)?;

    // Snapshot existing nodes' layout coordinates BEFORE appending the new draft stage
    // so adding a node never scrambles or repositions existing cards.
    let (mut layout, _) = load_layout(&p);
    if let Ok(existing_ir) = compile_outline(&doc, defaults) {
        for (eid, epos) in compute_auto_layout(&existing_ir) {
            layout.positions.entry(eid).or_insert(epos);
        }
    }

    let mut section = render_new_node_section(safe_id, &req.stage_type);
    // `${env.raw_dir}` comes from a file of parameters, which a small project does not have.
    if doc.pipeline_meta().and_then(|m| m.get("param_sets")).is_none() {
        section = section.replace("${env.raw_dir}", "data").replace("${env.out_dir}", "data/out");
    }
    // A pipeline that has its own parameter for the place writes there.
    if doc.pipeline_meta().and_then(|m| m.get("params")?.as_table_like()?.get("out_dir")).is_some() {
        section = section.replace("${env.out_dir}", "${param.out_dir}").replace("\"data/out/", "\"${param.out_dir}/");
    }
    let mut patched = doc.append_node_block(&section)?;
    if !req.from.is_empty() {
        patched = parse_pipe_md(&patched)?.patch_node_input(safe_id, &req.from, None)?;
    }
    atomic_write(&p, crate::source::with_date(root, defaults, patched)?.as_bytes())?;

    layout
        .positions
        .insert(safe_id.to_string(), NodePosition { x: req.x, y: req.y });
    save_layout(&p, &layout)?;

    build_pipeline_graph(root, &req.file, &p, defaults)
}

fn handle_delete_node(
    root: &Path,
    req: DeleteNodeReq,
    defaults: &ProjectDefaults,
) -> Result<crate::model::PipelineGraphResponse> {
    let p = resolve_pipeline_file(root, &req.file)?;
    let raw = fs::read_to_string(&p)?;
    let doc = parse_pipe_md(&raw)?;
    let patched = doc.delete_node_block(&req.node_id)?;
    atomic_write(&p, patched.as_bytes())?;

    let (mut layout, exists) = load_layout(&p);
    if exists {
        layout.positions.remove(&req.node_id);
        save_layout(&p, &layout)?;
    }

    build_pipeline_graph(root, &req.file, &p, defaults)
}

fn handle_rename_node(
    root: &Path,
    req: RenameNodeReq,
    defaults: &ProjectDefaults,
) -> Result<crate::model::PipelineGraphResponse> {
    let p = resolve_pipeline_file(root, &req.file)?;
    let new_id = req.new_id.trim();
    let raw = fs::read_to_string(&p)?;
    let doc = parse_pipe_md(&raw)?;
    let patched = doc.rename_node(&req.old_id, new_id)?;
    atomic_write(&p, patched.as_bytes())?;

    let (mut layout, exists) = load_layout(&p);
    if exists {
        if let Some(pos) = layout.positions.remove(&req.old_id) {
            layout.positions.insert(new_id.to_string(), pos);
            save_layout(&p, &layout)?;
        }
    }

    build_pipeline_graph(root, &req.file, &p, defaults)
}

fn handle_disconnect(
    root: &Path,
    req: DisconnectReq,
    defaults: &ProjectDefaults,
) -> Result<crate::model::PipelineGraphResponse> {
    let p = resolve_pipeline_file(root, &req.file)?;
    let raw = fs::read_to_string(&p)?;
    let doc = parse_pipe_md(&raw)?;
    let patched = doc.remove_node_input(&req.node_id, &req.alias)?;
    atomic_write(&p, patched.as_bytes())?;
    build_pipeline_graph(root, &req.file, &p, defaults)
}

async fn handle_output_preview(
    root: &Path,
    req: OutputPreviewReq,
    defaults: &ProjectDefaults,
    sight: Sight,
) -> Result<serde_json::Value> {
    let abs = resolve_output_file(root, &req.path)?;
    let hidden = sight.hidden_in(root, defaults, &abs)?;
    sight.words(preview_rows(&req, &abs, &hidden).await)
}

async fn preview_rows(req: &OutputPreviewReq, abs: &Path, hidden: &HashSet<String>) -> Result<serde_json::Value> {
    // One reader, so that the first rows of the file come first, every time.
    let ctx = SessionContext::new_with_config(datafusion::prelude::SessionConfig::new().with_target_partitions(1));
    let p_str = abs.to_str().context("non-UTF8 output path")?;
    let name = p_str.to_ascii_lowercase();
    // Every column is text, so that 1.50 and 007 are shown as they are in the file.
    let as_text = CsvReadOptions::new().has_header(true).schema_infer_max_records(0);
    let df = if name.ends_with(".csv") {
        ctx.read_csv(p_str, as_text)
            .await?
    } else if name.ends_with(".csv.gz") {
        let packed = as_text.file_extension(".gz").file_compression_type(FileCompressionType::GZIP);
        ctx.read_csv(p_str, packed).await?
    } else {
        ctx.read_parquet(p_str, ParquetReadOptions::default())
            .await?
    };
    let schema = df.schema().as_arrow().clone();
    let columns: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
    if let Some(missing) = hidden.iter().find(|h| !columns.contains(h)) {
        // The file has other names than the pipeline, so nothing says which column it is.
        bail!("the file has no column '{missing}', which holds personal data; look at the node instead");
    }
    // Only the rows that are shown are read into memory: the file can be larger than the memory.
    let total_rows = df.clone().count().await?;
    let limit = req.limit.min(MOST_PREVIEW_ROWS);
    let batches = operators::apply_pii_to_batches(&df.limit(0, Some(limit))?.collect().await?, hidden, operators::PiiTransformMode::Shape, "")?;
    let mut rows = Vec::new();
    for b in &batches {
        for r in 0..b.num_rows() {
            if rows.len() >= limit {
                break;
            }
            rows.push(
                (0..b.num_columns())
                    .map(|c| format_cell(b.column(c), r))
                    .collect::<Vec<_>>(),
            );
        }
    }
    Ok(json!({
        "path": req.path,
        "abs_path": abs.to_string_lossy(),
        "columns": columns,
        "rows": rows,
        "total_rows": total_rows,
    }))
}

/// The header that makes a file of the answer.
fn named(filename: &str) -> String {
    // A name on the disk can hold anything, also the end of a line.
    let filename: String = filename.chars().map(|c| if c.is_control() || c == '"' { '_' } else { c }).collect();
    format!("Content-Disposition: attachment; filename=\"{filename}\"\r\n")
}

/// The file is opened here, after it was checked, and sent piece by piece: it can be larger than
/// the memory.
fn handle_output_download(root: &Path, req_path: &str) -> Result<(String, &'static str, fs::File)> {
    let abs = resolve_output_file(root, req_path)?;
    let filename = abs
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("output.bin")
        .replace('"', "_");
    let ext = abs
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    let ctype = if ext == "csv" {
        "text/csv; charset=utf-8"
    } else {
        "application/octet-stream"
    };
    if !abs.is_file() {
        bail!("'{req_path}' is not a file");
    }
    Ok((filename, ctype, fs::File::open(&abs)?))
}

pub(crate) fn resolve_output_file(root: &Path, req_path: &str) -> Result<PathBuf> {
    if req_path.is_empty() {
        bail!("missing output file path");
    }
    if req_path.split(['/', '\\']).any(|seg| seg == "..") {
        bail!("path traversal rejected: '{req_path}'");
    }
    let candidate = {
        let p = Path::new(req_path);
        if p.is_absolute() {
            p.to_path_buf()
        } else {
            root.join(p)
        }
    };
    let out_root = ir::canonical(&root.join("data").join("out"))
        .with_context(|| "output directory data/out does not exist yet")?;
    let canon = ir::canonical(&candidate)
        .with_context(|| format!("output file not found: '{req_path}'"))?;
    if !canon.starts_with(&out_root) {
        bail!("access outside data/out rejected: '{req_path}'");
    }
    Ok(canon)
}

/// The tests of a pipeline; `start`, `result` or `change` for one of them.
#[derive(Deserialize)]
struct TestsReq {
    file: String,
    start: Option<crate::pipeline_tests::Start>,
    result: Option<crate::pipeline_tests::Test>,
    was: Option<String>,
    change: Option<crate::pipeline_tests::Change>,
}

async fn handle_tests(root: &Path, req: TestsReq, defaults: &ProjectDefaults) -> Result<serde_json::Value> {
    use crate::pipeline_tests as tests;
    let p = resolve_pipeline_file(root, &req.file)?;
    let raw = fs::read_to_string(&p)?;
    if let Some(r) = req.start {
        return tests::start(root, &compile_pipeline(&parse_pipe_md(&raw)?, defaults)?, r).await;
    }
    if let Some(t) = req.result {
        return tests::result(&raw, defaults, req.was, t).await;
    }
    if let Some(c) = req.change {
        let new = tests::changed(&raw, defaults, &c)?;
        atomic_write(&p, new.as_bytes())?;
        return tests::list(&new, defaults);
    }
    tests::list(&raw, defaults)
}

async fn handle_test(
    root: &Path,
    req: FileReq,
    defaults: &ProjectDefaults,
) -> Result<serde_json::Value> {
    let p = resolve_pipeline_file(root, &req.file)?;
    let raw = fs::read_to_string(&p)?;
    let doc = parse_pipe_md(&raw)?;
    let ir = compile_pipeline(&doc, defaults)?;
    let outcomes = run_pipeline_tests(&ir).await?;
    let mut passed = 0usize;
    let mut failed = 0usize;
    let mut skipped = 0usize;
    let items: Vec<_> = outcomes
        .into_iter()
        .map(|o| {
            let (status, detail) = match o.status {
                TestStatus::Passed => {
                    passed += 1;
                    ("PASS", String::new())
                }
                TestStatus::Skipped(s) => {
                    skipped += 1;
                    ("SKIP", s)
                }
                TestStatus::Failed(s) => {
                    failed += 1;
                    ("FAIL", s)
                }
            };
            json!({ "id": o.id, "target": o.target, "status": status, "detail": detail })
        })
        .collect();
    Ok(json!({ "passed": passed, "failed": failed, "skipped": skipped, "outcomes": items }))
}

/// The page always sends its business date; pipelines without that parameter ignore it.
pub(crate) fn known_params(ir: &ir::PipelineIR, mut params: HashMap<String, String>) -> HashMap<String, String> {
    if !ir.params.iter().any(|p| p.name == "biz_date") {
        params.remove("biz_date");
    }
    params
}

/// Held by every run that was started on a page. The master waits for them when it ends, so that they
/// can delete their temporary files.
static PAGE_RUNS: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

/// Becomes true when the master ends, and stays so. A run that would wait for the signal of the
/// system itself misses one that came just before it began to wait, and then publishes after all.
static STOPPING: std::sync::LazyLock<tokio::sync::watch::Sender<bool>> = std::sync::LazyLock::new(|| tokio::sync::watch::Sender::new(false));

async fn handle_run(
    root: &Path,
    req: RunReq,
    defaults: &ProjectDefaults,
) -> Result<serde_json::Value> {
    let p = resolve_pipeline_file(root, &req.file)?;
    let raw = fs::read_to_string(&p)?;
    let doc = parse_pipe_md(&raw)?;
    let ir = compile_pipeline(&doc, defaults)?;
    let resolved = engine::with_remembered(&ir, resolve_params(root, &ir.param_sets, &ir.params, &req.env, &known_params(&ir, req.params), None)?)?;
    let _running = PAGE_RUNS.read().await;
    let mut stopping = STOPPING.subscribe();
    let stop = async {
        let _ = stopping.wait_for(|s| *s).await;
    };
    let summary = run_pipeline_until(&ir, &resolved, &EngineConfig::default(), stop).await?;
    Ok(json!({
        "pipeline_id": summary.pipeline_id,
        "run_id": summary.run_id,
        "audit_bundle_path": summary.audit_bundle_path,
        "sinks": summary.sinks.into_iter().map(|s| {
            if s.method.is_some() {
                return json!({ "stage_id": s.stage_id, "uri": s.uri, "rows": s.rows, "method": s.method });
            }
            let abs = {
                let p = Path::new(&s.uri);
                let full = if p.is_absolute() { p.to_path_buf() } else { root.join(p) };
                ir::canonical(&full).unwrap_or(full)
            };
            json!({
                "stage_id": s.stage_id,
                "uri": s.uri,
                "abs_path": abs.to_string_lossy(),
                "rows": s.rows
            })
        }).collect::<Vec<_>>(),
        "warnings": summary.warnings,
        "contracts": summary.contracts.into_iter().map(|c| json!({
            "id": c.id,
            "passed": c.passed,
            "message": c.message
        })).collect::<Vec<_>>(),
    }))
}

async fn handle_peek(
    root: &Path,
    req: PeekReq,
    defaults: &ProjectDefaults,
    sight: Sight,
) -> Result<serde_json::Value> {
    let p = resolve_pipeline_file(root, &req.file)?;
    let raw = fs::read_to_string(&p)?;
    let doc = parse_pipe_md(&raw)?;
    let ir = compile_pipeline(&doc, defaults)?;
    let params = known_params(&ir, req.params);
    sight.may_peek(&ir, &params)?;
    let resolved = engine::with_remembered(&ir, resolve_params(root, &ir.param_sets, &ir.params, &req.env, &params, None)?)?;
    let cfg = EngineConfig { personal: sight.personal, ..EngineConfig::default() };
    let res = sight.words(peek_pipeline_stage(&ir, &resolved, &cfg, &req.target, req.limit).await)?;
    Ok(json!({
        "stage_id": ir.aliases.iter().rfind(|(_, actual)| **actual == res.stage_id).map_or(&res.stage_id, |(name, _)| name),
        "outputs": res.outputs,
        "masked_columns": res.masked_columns,
        "columns": res.columns,
        "rows": res.rows,
        "total_rows": res.total_rows,
    }))
}

/// The columns of Parquet files, for the picture. A file that is not there yet is no mistake.
async fn read_parquet_columns(root: &Path, p: &Path, env: &str, defaults: &ProjectDefaults) {
    let Ok(doc) = fs::read_to_string(p).map_err(anyhow::Error::from).and_then(|raw| Ok(parse_pipe_md(&raw)?)) else { return };
    let Some(ir) = compile_ready_nodes(&doc, defaults) else { return };
    let missing = parquet_without_columns(p, &ir);
    if missing.is_empty() {
        return;
    }
    let Ok(resolved) = resolve_params(root, &ir.param_sets, &ir.params, env, &HashMap::new(), None) else { return };
    // An address such as s3://… may only be known with the parameters filled in.
    let away = resolved.env.values().chain(resolved.params.values().map(|v| &v.value)).any(|v| v.contains("://"));
    for id in missing.into_iter().filter(|_| !away) {
        if let Ok(cols) = source_columns(&ir, &resolved, &EngineConfig::default(), &id).await {
            remember_source_columns(p, &ir.stages[&id], cols);
        }
    }
}

/// The days that `previous`, `last_month_end_business` and so on stand for, before a run.
fn handle_dates(root: &Path, req: ColumnsReq, defaults: &ProjectDefaults) -> Result<serde_json::Value> {
    let ir = compile_pipeline(&parse_pipe_md(&fs::read_to_string(resolve_pipeline_file(root, &req.file)?)?)?, defaults)?;
    // The others may still be missing.
    let biz: Vec<ir::ParamDef> = ir.params.iter().filter(|p| p.name == "biz_date").map(|p| ir::ParamDef { required: false, ..p.clone() }).collect();
    let given = req.params.iter().filter(|(k, v)| !biz.is_empty() && *k == "biz_date" && !v.trim().is_empty()).map(|(k, v)| (k.clone(), v.clone())).collect();
    let resolved = resolve_params(root, &[], &biz, &req.env, &given, None)?;
    let mut dates = serde_json::Map::new();
    for p in ir.params.iter().filter(|p| p.param_type == ir::FieldType::Date) {
        let value = req.params.get(&p.name).filter(|v| !v.trim().is_empty()).or(p.default.as_ref());
        if let (Some(word), Some(days)) = (value.and_then(|v| ir::calendar::DayWord::parse(v)), &resolved.workdays) {
            let day = match (p.name.as_str(), resolved.params.get("biz_date")) {
                ("biz_date", Some(d)) => json!({ "day": d.value }),
                _ => days.day(word).map_or_else(|e| json!({ "problem": e }), |d| json!({ "day": d })),
            };
            dates.insert(p.name.clone(), day);
        }
    }
    Ok(json!({ "dates": dates }))
}

/// Look up the columns of sources that do not declare them, for the settings forms.
async fn handle_columns(root: &Path, req: ColumnsReq, defaults: &ProjectDefaults, sight: Sight) -> Result<serde_json::Value> {
    let p = resolve_pipeline_file(root, &req.file)?;
    let doc = parse_pipe_md(&fs::read_to_string(&p)?)?;
    let mut problems = Vec::new();
    if let Some(ir) = compile_ready_nodes(&doc, defaults) {
        let params = known_params(&ir, req.params);
        sight.may_set(&params)?;
        let resolved = resolve_params(root, &ir.param_sets, &ir.params, &req.env, &params, None)?;
        for id in sources_without_columns(&p, &ir) {
            match source_columns(&ir, &resolved, &EngineConfig::default(), &id).await {
                Ok(cols) => remember_source_columns(&p, &ir.stages[&id], cols),
                Err(e) => problems.push(format!("{id}: {e:#}")),
            }
        }
    }
    let graph = build_pipeline_graph(root, &req.file, &p, defaults)?;
    let columns: HashMap<_, _> = graph.nodes.into_iter().map(|n| (n.id, n.input_columns)).collect();
    Ok(json!({ "input_columns": columns, "problems": problems }))
}

fn render_new_node_section(id: &str, stage_type: &str) -> String {
    match stage_type {
        "source.file" => format!(
            "### `{id}` · `source.file`\n\n~~~~toml node\nid = \"{id}\"\ntype = \"source.file\"\nuri = \"${{env.raw_dir}}/{id}.csv\"\n~~~~"
        ),
        "subflow" => format!(
            "### `{id}` · `subflow`\n\n~~~~toml node\nid = \"{id}\"\ntype = \"subflow\"\npipe = \"\"\n\n[inputs]\n~~~~"
        ),
        "transform.sql" => format!(
            "### `{id}` · `transform.sql`\n\n~~~~toml node\nid = \"{id}\"\ntype = \"transform.sql\"\nsql = '''\n  SELECT *\n  FROM main\n'''\n\n[inputs]\n~~~~"
        ),
        "transform.map" => format!(
            "### `{id}` · `transform.map`\n\n~~~~toml node\nid = \"{id}\"\ntype = \"transform.map\"\ninput = \"\"\nrouting = \"first_match\"\n\n[outputs.out]\notherwise = true\nunmapped = \"passthrough\"\n~~~~\n\n#### Mapping: `{id}.out`\n\n| target | type | expr | note |\n| :--- | :--- | :--- | :--- |\n"
        ),
        "source.db" => format!(
            "### `{id}` · `source.db`\n\n~~~~toml node\nid = \"{id}\"\ntype = \"source.db\"\nconnection = \"\"\ntable = \"\"\n~~~~"
        ),
        "transform.join" => format!(
            "### `{id}` · `transform.join`\n\n~~~~toml node\nid = \"{id}\"\ntype = \"transform.join\"\nleft = \"\"\nright = \"\"\nhow = \"left\"\nkeys = []\n~~~~"
        ),
        "transform.lookup" => format!(
            "### `{id}` · `transform.lookup`\n\n~~~~toml node\nid = \"{id}\"\ntype = \"transform.lookup\"\nmain = \"\"\nref = \"\"\nkeys = []\non_miss = \"null_fill\"\n~~~~"
        ),
        "transform.aggregate" => format!(
            "### `{id}` · `transform.aggregate`\n\n~~~~toml node\nid = \"{id}\"\ntype = \"transform.aggregate\"\ninput = \"\"\ngroup_by = []\n\n[results]\nrow_count = \"count(*)\"\n~~~~"
        ),
        "transform.pivot" => format!(
            "### `{id}` · `transform.pivot`\n\n~~~~toml node\nid = \"{id}\"\ntype = \"transform.pivot\"\ninput = \"\"\nkeys = []\nnames_from = \"\"\nvalues_from = []\nvalues = []\n~~~~"
        ),
        "transform.unpivot" => format!(
            "### `{id}` · `transform.unpivot`\n\n~~~~toml node\nid = \"{id}\"\ntype = \"transform.unpivot\"\ninput = \"\"\ncolumns = []\nname_to = \"name\"\nvalue_to = \"value\"\n~~~~"
        ),
        "transform.change_capture" => format!(
            "### `{id}` · `transform.change_capture`\n\n~~~~toml node\nid = \"{id}\"\ntype = \"transform.change_capture\"\nbefore = \"\"\nafter = \"\"\nkeys = []\n~~~~"
        ),
        "transform.surrogate_key" => format!(
            "### `{id}` · `transform.surrogate_key`\n\n~~~~toml node\nid = \"{id}\"\ntype = \"transform.surrogate_key\"\ninput = \"\"\nkeys = []\noutput = \"sk\"\nkey_map = \"\"\n~~~~"
        ),
        "transform.union" => format!(
            "### `{id}` · `transform.union`\n\n~~~~toml node\nid = \"{id}\"\ntype = \"transform.union\"\ninputs = []\nmode = \"all\"\n~~~~"
        ),
        "sink.db" => format!(
            "### `{id}` · `sink.db`\n\n~~~~toml node\nid = \"{id}\"\ntype = \"sink.db\"\ninput = \"\"\nconnection = \"\"\ntable = \"\"\nmode = \"insert\"\n~~~~"
        ),
        "exec.db" => format!(
            "### `{id}` · `exec.db`\n\n~~~~toml node\nid = \"{id}\"\ntype = \"exec.db\"\nconnection = \"\"\nsql = \"\"\nafter = []\n~~~~"
        ),
        "transform.dedup" => format!(
            "### `{id}` · `transform.dedup`\n\n~~~~toml node\nid = \"{id}\"\ntype = \"transform.dedup\"\ninput = \"\"\nkeys = []\nkeep = \"last\"\n~~~~"
        ),
        "transform.scd2" => format!(
            "### `{id}` · `transform.scd2`\n\n~~~~toml node\nid = \"{id}\"\ntype = \"transform.scd2\"\ninput = \"\"\ntarget_uri = \"${{env.out_dir}}/{id}\"\nbusiness_keys = []\ntracked_cols = []\n~~~~"
        ),
        "transform.fsm" => format!(
            "### `{id}` · `transform.fsm`\n\n~~~~toml node\nid = \"{id}\"\ntype = \"transform.fsm\"\ninput = \"\"\ninitial_state = \"START\"\npools = [\"POOL_DECLINE\", \"POOL_STANDARD\"]\nbase_score = 450\n~~~~\n\n#### Transitions: `{id}`\n\n| state | when | target | score_delta |\n| :--- | :--- | :--- | ---: |\n| `START` | `age < 18` | `POOL_DECLINE` | 0 |\n| `START` | `OTHERWISE` | `POOL_STANDARD` | 50 |\n"
        ),
        "transform.waterfall" => format!(
            "### `{id}` · `transform.waterfall`\n\nAllocates amounts in order or by share until they are used up. `supply` is how much there is, `demand` is how much each needs, and `links` says which supply can go to which demand (one row for each pair).\n\n~~~~toml node\nid = \"{id}\"\ntype = \"transform.waterfall\"\nsupply = \"\"\ndemand = \"\"\nlinks = \"\"\nsupply_key = \"col_id\"\nsupply_amt = \"avail_amt\"\ndemand_key = \"exp_id\"\ndemand_amt = \"exp_amt\"\n~~~~"
        ),
        _ => format!(
            "### `{id}` · `sink.file`\n\n~~~~toml node\nid = \"{id}\"\ntype = \"sink.file\"\ninput = \"\"\nuri = \"${{env.out_dir}}/{id}.csv\"\ncommit_protocol = \"two_phase_staging\"\n~~~~"
        ),
    }
}

pub(crate) fn resolve_pipeline_file(root: &Path, rel: &str) -> Result<PathBuf> {
    if rel.is_empty() || !rel.ends_with(".pipe.md") {
        bail!("invalid pipeline path '{rel}'");
    }
    if rel.split(['/', '\\']).any(|seg| seg == "..") || Path::new(rel).is_absolute() {
        bail!("path traversal rejected: '{rel}'");
    }
    let full = root.join(rel);
    let pipelines_dir = root.join("pipelines").canonicalize()?;
    let canon = full
        .canonicalize()
        .with_context(|| format!("pipeline not found: '{rel}'"))?;
    if !canon.starts_with(&pipelines_dir) {
        bail!("pipeline path outside pipelines/ rejected: '{rel}'");
    }
    Ok(canon)
}

/// What the inputs of a service get from a body, without computing or writing anything.
fn try_map(root: &Path, r: TryReq) -> Result<serde_json::Value> {
    Ok(match service::live::try_body(root, &r.id, r.map, r.body.as_bytes())? {
        Ok(t) => json!({
            "rows": serde_json::from_slice::<serde_json::Value>(&t.rows)?,
            "unused": t.leftover.unused, "absent": t.leftover.absent,
        }),
        Err(e) => json!({ "refused": { "code": e.code, "message": e.message } }),
    })
}

async fn try_reply(root: &Path, r: TryReq) -> Result<serde_json::Value> {
    let s = service::settings::Settings::load(root)?;
    Ok(match service::live::try_reply(root, &r.id, r.map, r.body.as_bytes(), &s.env, s.memory_mb).await? {
        Ok(t) => json!({ "body": String::from_utf8(t.body)?, "writes": t.writes, "unknown": t.unknown }),
        Err(e) => json!({ "refused": { "code": e.code, "message": e.message } }),
    })
}

pub(crate) fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    let tmp = path.with_extension("md.tmp");
    fs::write(&tmp, bytes)?;
    fs::rename(&tmp, path)?;
    Ok(())
}

fn json_result<T: serde::Serialize>(res: Result<T>) -> (&'static str, &'static str, Vec<u8>) {
    match res {
        Ok(val) => {
            let body = serde_json::to_vec(&val).unwrap_or_else(|_| b"{}".to_vec());
            ("200 OK", "application/json; charset=utf-8", body)
        }
        Err(e) => err_json(400, format!("{e:#}")),
    }
}

fn err_json(code: u16, msg: String) -> (&'static str, &'static str, Vec<u8>) {
    let status = match code {
        404 => "404 Not Found",
        500 => "500 Internal Server Error",
        _ => "400 Bad Request",
    };
    let body = serde_json::to_vec(&json!({ "error": msg })).unwrap_or_default();
    (status, "application/json; charset=utf-8", body)
}

struct HttpRequest {
    method: String,
    target: String,
    host: String,
    origin: Option<String>,
    cookies: String,
    bearer: String,
    /// The names of the copies the browser has of what it asks for (`If-None-Match`).
    has: String,
    body: Vec<u8>,
}

/// The cookie of a sign-in is sent by the browser on its own, so another web site must not be able to drive it through the user's
/// browser: refuse foreign origins, and on a loopback address also foreign host names (DNS
/// rebinding).
fn is_own_page(req: &HttpRequest, loopback: bool) -> bool {
    let name = match req.host.rsplit_once(':') {
        Some((n, port)) if port.bytes().all(|b| b.is_ascii_digit()) => n,
        _ => req.host.as_str(),
    };
    let host_ok = !loopback || matches!(name, "localhost" | "127.0.0.1" | "[::1]");
    let origin_ok = match &req.origin {
        Some(o) => o.strip_prefix("http://").or_else(|| o.strip_prefix("https://")) == Some(req.host.as_str()),
        None => true,
    };
    host_ok && origin_ok
}

async fn read_http_request(stream: &mut (impl AsyncRead + Unpin)) -> Result<Option<HttpRequest>> {
    let mut buf = Vec::with_capacity(4096);
    let mut chunk = [0u8; 4096];
    let headers_by = tokio::time::Instant::now() + REQUEST_WAIT;
    let header_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        let Ok(n) = tokio::time::timeout_at(headers_by, stream.read(&mut chunk)).await else { return Ok(None) };
        let n = n?;
        if n == 0 {
            return Ok(None);
        }
        buf.extend_from_slice(&chunk[..n]);
        if buf.len() > 64 * 1024 {
            bail!("HTTP headers too large");
        }
    };

    let header_str = String::from_utf8_lossy(&buf[..header_end]);
    let mut lines = header_str.lines();
    let Some(req_line) = lines.next() else {
        return Ok(None);
    };
    let mut parts = req_line.split_whitespace();
    let method = parts.next().unwrap_or("GET").to_string();
    let target = parts.next().unwrap_or("/").to_string();

    let mut content_length = 0usize;
    let mut host = String::new();
    let mut origin = None;
    let mut cookies = String::new();
    let mut bearer = String::new();
    let mut has = String::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case("content-length") {
                content_length = v.trim().parse::<usize>().unwrap_or(0);
            } else if k.trim().eq_ignore_ascii_case("host") {
                host = v.trim().to_ascii_lowercase();
            } else if k.trim().eq_ignore_ascii_case("origin") {
                origin = Some(v.trim().to_ascii_lowercase());
            } else if k.trim().eq_ignore_ascii_case("cookie") {
                cookies = v.trim().to_string();
            } else if k.trim().eq_ignore_ascii_case("if-none-match") {
                has = v.trim().to_string();
            } else if k.trim().eq_ignore_ascii_case("authorization") {
                bearer = v.trim().strip_prefix("Bearer ").unwrap_or_default().trim().to_string();
            }
        }
    }
    let most = if target.starts_with("/api/package/install") || target.starts_with("/api/file?") { MAX_PACKAGE_BYTES } else { MAX_BODY_BYTES };
    if content_length > most {
        bail!("HTTP body too large");
    }

    let body_start = header_end + 4;
    let mut body = buf[body_start..].to_vec();
    while body.len() < content_length {
        // A large file may take long, as long as it keeps coming.
        let Ok(n) = tokio::time::timeout(REQUEST_WAIT, stream.read(&mut chunk)).await else { return Ok(None) };
        let n = n?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..n]);
    }
    body.truncate(content_length);

    Ok(Some(HttpRequest { method, target, host, origin, cookies, bearer, has, body }))
}

fn split_query(target: &str) -> (&str, HashMap<String, String>) {
    let Some((path, qs)) = target.split_once('?') else {
        return (target, HashMap::new());
    };
    let mut map = HashMap::new();
    for pair in qs.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        map.insert(percent_decode(k), percent_decode(v));
    }
    (path, map)
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex_str) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(val) = u8::from_str_radix(hex_str, 16) {
                    out.push(val);
                    i += 3;
                    continue;
                }
            }
        } else if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn silent_connections_do_not_keep_the_pages_from_others() {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(d.path().join("pipelines")).unwrap();
        let (addr, _) = start_ui_server(d.path().to_path_buf(), "127.0.0.1:0").await.unwrap();
        let mut silent = Vec::new();
        for n in 0..MAX_OPEN + 40 {
            let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
            if n % 2 == 0 {
                s.write_all(b"POST /api/pipeline/run HTTP/1.1\r\nHost: localhost\r\nContent-Length: 10\r\n\r\n{").await.unwrap();
            }
            silent.push(s);
        }
        let ask = async {
            let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
            s.write_all(b"GET /api/alive HTTP/1.1\r\nHost: localhost\r\n\r\n").await.unwrap();
            let mut all = String::new();
            s.read_to_string(&mut all).await.unwrap();
            all
        };
        let answer = tokio::time::timeout(REQUEST_WAIT * 5, ask).await.expect("the silent ones are given up");
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    }

    #[tokio::test]
    async fn a_download_arrives_whole_and_in_pieces() {
        let d = tempfile::tempdir().unwrap();
        fs::create_dir_all(d.path().join("pipelines")).unwrap();
        fs::create_dir_all(d.path().join("data/out/folder")).unwrap();
        // More than one piece, and not a whole number of them.
        let bytes: Vec<u8> = (0..700_001u32).map(|n| (n % 251) as u8).collect();
        fs::write(d.path().join("data/out/big.bin"), &bytes).unwrap();
        fs::write(d.path().join("data/out/empty.csv"), "").unwrap();
        let (addr, _) = start_ui_server(d.path().to_path_buf(), "127.0.0.1:0").await.unwrap();
        let get = |path: &'static str| async move {
            let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
            s.write_all(format!("GET /api/output/download?path={path} HTTP/1.1\r\nHost: localhost\r\n\r\n").as_bytes()).await.unwrap();
            let mut all = Vec::new();
            s.read_to_end(&mut all).await.unwrap();
            let at = all.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
            (String::from_utf8_lossy(&all[..at]).into_owned(), all[at + 4..].to_vec())
        };
        let (head, body) = get("data/out/big.bin").await;
        assert!(head.starts_with("HTTP/1.1 200") && head.contains("Content-Length: 700001\r\n") && head.contains("filename=\"big.bin\""), "{head}");
        assert!(body == bytes, "{} bytes came", body.len());
        let (head, body) = get("data/out/empty.csv").await;
        assert!(head.starts_with("HTTP/1.1 200") && head.contains("text/csv") && body.is_empty(), "{head}");
        for path in ["data/out/folder", "data/out/none.csv", "pipelines"] {
            assert!(get(path).await.0.starts_with("HTTP/1.1 400"), "{path}");
        }
    }

    #[tokio::test]
    async fn a_preview_reads_the_first_rows_in_their_order() {
        let d = tempfile::tempdir().unwrap();
        let file = d.path().join("big.csv");
        let text: String = std::iter::once("n,name\n".to_string()).chain((0..20_000).map(|n| format!("{n},row {n}\n"))).collect();
        fs::write(&file, text).unwrap();
        for _ in 0..3 {
            let v = preview_rows(&OutputPreviewReq { path: "big.csv".into(), limit: 3 }, &file, &HashSet::new()).await.unwrap();
            assert_eq!(v["rows"], json!([["0", "row 0"], ["1", "row 1"], ["2", "row 2"]]));
            assert_eq!(v["total_rows"], 20_000);
        }
        let v = preview_rows(&OutputPreviewReq { path: "big.csv".into(), limit: usize::MAX }, &file, &HashSet::new()).await.unwrap();
        assert_eq!(v["rows"].as_array().unwrap().len(), MOST_PREVIEW_ROWS);
    }

    /// A script is sent once; after that the browser is only told that its copy is still right.
    /// Whatever holds data is never kept.
    #[tokio::test]
    async fn a_browser_keeps_scripts_and_never_data() {
        async fn sent(content_type: &str, has: &str, body: &[u8]) -> String {
            let mut out = Vec::new();
            send_kept(&mut out, content_type, has, body).await.unwrap();
            String::from_utf8(out).unwrap()
        }
        let js = "application/javascript; charset=utf-8";
        let first = sent(js, "", b"let a = 1;").await;
        assert!(first.starts_with("HTTP/1.1 200 OK") && first.ends_with("\r\n\r\nlet a = 1;"), "{first}");
        assert!(first.contains("Cache-Control: no-cache\r\n") && !first.contains("no-store"), "{first}");
        let name = first.lines().find_map(|l| l.strip_prefix("ETag: ")).unwrap().to_string();

        for has in [name.clone(), format!("W/{name}"), format!("\"other\", {name}")] {
            let again = sent(js, &has, b"let a = 1;").await;
            assert!(again.starts_with("HTTP/1.1 304 Not Modified") && again.contains("Content-Length: 0\r\n"), "{again}");
            assert!(again.ends_with("\r\n\r\n") && again.contains(&format!("ETag: {name}\r\n")), "{again}");
        }
        // After the program was replaced, the content has another name and is sent whole.
        let new = sent(js, &name, b"let a = 2;").await;
        assert!(new.starts_with("HTTP/1.1 200 OK") && new.ends_with("let a = 2;") && !new.contains(&name), "{new}");

        assert!(may_be_kept("GET", "200 OK", js) && may_be_kept("GET", "200 OK", "text/css; charset=utf-8"));
        for (method, status, content_type) in [("GET", "200 OK", "application/json; charset=utf-8"), ("GET", "200 OK", "text/html; charset=utf-8"), ("POST", "200 OK", js), ("GET", "404 Not Found", js), ("GET", "200 OK", "text/csv")] {
            assert!(!may_be_kept(method, status, content_type), "{method} {status} {content_type}");
        }
        let mut data = Vec::new();
        send(&mut data, "200 OK", "application/json", "", b"{}").await.unwrap();
        assert!(String::from_utf8(data).unwrap().contains("Cache-Control: no-store\r\n"));
    }

    #[test]
    fn only_the_designers_own_page_may_call_the_api() {
        let ok = |host: &str, origin: Option<&str>, loopback: bool| {
            let req = HttpRequest {
                method: "POST".into(),
                target: "/api/pipeline/run".into(),
                host: host.into(),
                origin: origin.map(String::from),
                cookies: String::new(), bearer: String::new(), has: String::new(),
                body: Vec::new(),
            };
            is_own_page(&req, loopback)
        };
        assert!(ok("127.0.0.1:7421", Some("http://127.0.0.1:7421"), true));
        assert!(ok("localhost", None, true));
        assert!(!ok("127.0.0.1:7421", Some("https://evil.example"), true));
        assert!(!ok("evil.example:7421", Some("http://evil.example:7421"), true));
        assert!(!ok("127.0.0.1:7421", Some("null"), true));
        assert!(ok("designer.lan:7421", Some("http://designer.lan:7421"), false));
    }
}
