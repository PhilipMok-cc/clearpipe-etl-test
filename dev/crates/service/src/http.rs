//! The address that other systems call.

use std::collections::HashMap;
use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::{Body, Incoming};
use hyper::header::{HeaderValue, AUTHORIZATION, CONTENT_TYPE, RETRY_AFTER, WWW_AUTHENTICATE};
use hyper::service::service_fn;
use hyper::{HeaderMap, Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use serde::{Deserialize, Serialize};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch, Semaphore};
use tokio::task::JoinSet;
use tokio_rustls::TlsAcceptor;

use crate::away::{Forwarded, Gate};
use crate::def::From;
use crate::form::{Form, Written};
use crate::live::{request_id, Answer, Live};

const MAX_BODY_BYTES: usize = 10 << 20;
const MAX_CONNECTIONS: usize = 2000;
/// A caller that opens a connection and sends nothing must not keep it for ever.
const HEADER_WAIT: Duration = Duration::from_secs(30);
const BODY_WAIT: Duration = Duration::from_secs(30);
/// For what a call that is refused at once still sends.
const REST_WAIT: Duration = Duration::from_secs(1);
const MAX_REST_BYTES: usize = 256 << 10;

/// One call, for the counts.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Record {
    pub service: String,
    pub caller: String,
    pub request: String,
    pub status: u16,
    pub code: String,
    pub detail: Option<String>,
    pub ms: u64,
}

/// The services that are on. A service without anything to call is loading or broken.
pub type Registry = Arc<RwLock<HashMap<String, Option<Arc<Live>>>>>;

#[derive(Clone)]
pub struct Site {
    pub registry: Registry,
    pub records: mpsc::UnboundedSender<Record>,
    /// Passes on calls for services on other machines.
    pub gate: Option<Arc<Gate>>,
}

/// `cert` holds the whole chain; both are PEM files.
pub fn tls_acceptor(cert: &PathBuf, key: &PathBuf) -> Result<TlsAcceptor> {
    let chain = CertificateDer::pem_file_iter(cert)
        .and_then(|i| i.collect::<Result<Vec<_>, _>>())
        .with_context(|| format!("Cannot read the certificate {}", cert.display()))?;
    let secret = PrivateKeyDer::from_pem_file(key).with_context(|| format!("Cannot read the key of the certificate {}", key.display()))?;
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(chain, secret)
        .context("the certificate and its key do not go together")?;
    Ok(TlsAcceptor::from(Arc::new(config)))
}

/// Take calls until `stop` becomes true, then finish the ones that are running.
pub async fn serve(listener: TcpListener, tls: Option<watch::Receiver<TlsAcceptor>>, site: Site, mut stop: watch::Receiver<bool>) {
    let places = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let mut open = JoinSet::new();
    loop {
        let place = tokio::select! {
            _ = stop.wait_for(|s| *s) => break,
            p = places.clone().acquire_owned() => p.expect("never closed"),
        };
        let stream = tokio::select! {
            _ = stop.wait_for(|s| *s) => break,
            s = listener.accept() => match s {
                Ok((s, _)) => Some(s),
                Err(_) => None,
            },
        };
        let Some(stream) = stream else {
            // Out of file handles, for example; the next one may work.
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        stream.set_nodelay(true).ok();
        let (site, tls, stop) = (site.clone(), tls.clone(), stop.clone());
        open.spawn(async move {
            let _place = place;
            match tls {
                None => talk(stream, site, stop).await,
                Some(tls) => {
                    let acceptor = tls.borrow().clone();
                    if let Ok(Ok(s)) = tokio::time::timeout(HEADER_WAIT, acceptor.accept(stream)).await {
                        talk(s, site, stop).await;
                    }
                }
            }
        });
        while open.try_join_next().is_some() {}
    }
    drop(listener);
    while open.join_next().await.is_some() {}
}

async fn talk(stream: impl AsyncRead + AsyncWrite + Unpin + 'static, site: Site, mut stop: watch::Receiver<bool>) {
    let service = service_fn(|r| answer(site.clone(), r));
    let connection = hyper::server::conn::http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(HEADER_WAIT)
        .serve_connection(TokioIo::new(stream), service);
    let mut connection = std::pin::pin!(connection);
    tokio::select! {
        _ = connection.as_mut() => return,
        _ = stop.wait_for(|s| *s) => connection.as_mut().graceful_shutdown(),
    }
    let _ = connection.await;
}

pub(crate) async fn answer(site: Site, request: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
    let started = Instant::now();
    let id = request_id();
    let path = request.uri().path().to_string();
    if let (Some(gate), Some(service)) = (&site.gate, path.strip_prefix("/service/")) {
        if gate.has(service) {
            return Ok(pass_on(gate, &site, service, request, id, started).await);
        }
    }
    let (head, body) = request.into_parts();
    let (request, mut body) = (Request::from_parts(head, ()), Some(body));
    let (service, caller, a) = match path.strip_prefix("/service/") {
        Some(service) => {
            let (caller, a) = to_service(&site, service, request, &mut body, &id).await;
            (Some(service.to_string()), caller, a)
        }
        None if path == "/health" => (None, String::new(), Answer { status: 200, code: String::new(), body: b"{\"ok\":true}".to_vec(), form: Form::Json, detail: None }),
        None => (None, String::new(), Answer::error(404, "not_found", "calls go to POST /service/<id>")),
    };
    if let Some(rest) = body {
        // When a connection closes with a part of the call unread, Windows throws the answer away as well.
        let _ = tokio::time::timeout(REST_WAIT, Limited::new(rest, MAX_REST_BYTES).collect()).await;
    }
    let w = a.form.write(&a);
    // Names that no service has would fill the records.
    if let Some(service) = service.filter(|_| a.status != 404) {
        let ms = started.elapsed().as_millis() as u64;
        let r = Record { service, caller, request: id.clone(), status: a.status, code: a.code, detail: a.detail, ms };
        let _ = site.records.send(r);
    }
    Ok(response(w, &id))
}

/// A call for a service on other machines. The machine that answers it also records it.
async fn pass_on(gate: &Gate, site: &Site, service: &str, request: Request<Incoming>, id: String, started: Instant) -> Response<Full<Bytes>> {
    let (head, body) = request.into_parts();
    let a = match read_body(body).await {
        Err(a) => Answer { form: Form::guess(&head.headers), ..a },
        Ok(body) => match gate.call(service, &head, body.clone()).await {
            Ok((answer, id)) => return answered(answer, &id),
            Err(a) => Answer { form: Form::read(&body, content_type(&head.headers)).0, ..a },
        },
    };
    let w = a.form.write(&a);
    let ms = started.elapsed().as_millis() as u64;
    let r = Record { service: service.to_string(), caller: String::new(), request: id.clone(), status: a.status, code: a.code, detail: a.detail, ms };
    let _ = site.records.send(r);
    response(w, &id)
}

fn content_type(headers: &HeaderMap) -> Option<&str> {
    headers.get(CONTENT_TYPE).and_then(|v| v.to_str().ok())
}

fn response(w: Written, id: &str) -> Response<Full<Bytes>> {
    answered((w.status, w.body.into(), HeaderValue::from_static(w.content_type)), id)
}

fn answered((status, body, kind): Forwarded, id: &str) -> Response<Full<Bytes>> {
    let mut r = Response::new(Full::new(body));
    *r.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let h = r.headers_mut();
    h.insert(CONTENT_TYPE, kind);
    h.insert("x-request-id", id.parse().expect("plain text"));
    match status {
        401 => drop(h.insert(WWW_AUTHENTICATE, "Bearer".parse().expect("plain text"))),
        429 | 503 => drop(h.insert(RETRY_AFTER, "1".parse().expect("plain text"))),
        _ => {}
    }
    r
}

async fn to_service(site: &Site, id: &str, request: Request<()>, body: &mut Option<Incoming>, call: &str) -> (String, Answer) {
    // Without the body, only the headers tell which form the caller reads.
    let form = Form::guess(request.headers());
    let unread = |a: Answer| Answer { form: form.clone(), ..a };
    let nobody = |a| (String::new(), unread(a));
    let live = match site.registry.read().expect("no panic while held").get(id) {
        None => return nobody(Answer::error(404, "not_found", &format!("there is no service '{id}', or it is off"))),
        Some(None) => return nobody(Answer::error(503, "starting", "the service is not ready yet; try again later")),
        Some(Some(l)) if l.service.from != From::Api => return nobody(Answer::error(404, "not_found", &format!("'{id}' reads messages and cannot be called"))),
        Some(Some(l)) => l.clone(),
    };
    let headers = request.headers();
    let text = |h: Option<&hyper::header::HeaderValue>| h.and_then(|v| v.to_str().ok()).map(String::from);
    let bearer = text(headers.get(AUTHORIZATION)).and_then(|v| {
        let (kind, key) = v.split_once(' ')?;
        kind.eq_ignore_ascii_case("bearer").then(|| key.to_string())
    });
    let Some(key) = bearer.or_else(|| text(headers.get("x-api-key"))) else {
        return nobody(Answer::error(401, "no_key", "send the key as 'Authorization: Bearer <key>'"));
    };
    let Some(caller) = live.caller(&key).map(String::from) else {
        return nobody(Answer::error(401, "wrong_key", "this key is not known to this service"));
    };
    let answer = match *request.method() {
        Method::GET => Answer {
            status: 200,
            code: "ok".to_string(),
            body: live.describe().to_string().into_bytes(),
            form: Form::Json,
            detail: None,
        },
        Method::POST => {
            let kind = content_type(request.headers()).map(String::from);
            match read_body(body.take().expect("not read before")).await {
                Err(a) => unread(a),
                Ok(body) => live.call(&body, kind.as_deref(), call).await,
            }
        }
        _ => Answer::error(405, "wrong_method", "use POST to call the service, or GET to see what it needs"),
    };
    (caller, answer)
}

pub(crate) async fn read_body(body: Incoming) -> Result<Bytes, Answer> {
    let too_large = || Answer::error(413, "too_large", &format!("the body may have up to {} MB", MAX_BODY_BYTES >> 20));
    if body.size_hint().lower() > MAX_BODY_BYTES as u64 {
        return Err(too_large());
    }
    match tokio::time::timeout(BODY_WAIT, Limited::new(body, MAX_BODY_BYTES).collect()).await {
        Ok(Ok(b)) => Ok(b.to_bytes()),
        Ok(Err(e)) if e.is::<http_body_util::LengthLimitError>() => Err(too_large()),
        Ok(Err(_)) => Err(Answer::error(400, "broken_body", "the body did not arrive whole")),
        Err(_) => Err(Answer::error(408, "slow_body", "the body did not arrive in time")),
    }
}
