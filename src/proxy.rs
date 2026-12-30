use std::collections::HashMap;
use std::error::Error;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, ready};
use std::time::{Duration, Instant};

use axum::body::{Body, Bytes, HttpBody};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri, Version, header};
use axum::response::{IntoResponse, Response};
use futures_util::{Stream, StreamExt};
use http_body::{Frame, SizeHint};
use http_body_util::{BodyExt, LengthLimitError, Limited};
use reqwest::Url;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::time::{Sleep, sleep, timeout};
use tracing::{info, warn};

use crate::config::Config;
use crate::limit::Bucket;
use crate::metrics::{self, Limit, Sample, Stats};
use crate::{config, key};

const REQUEST_ID: HeaderName = HeaderName::from_static("x-keygate-request-id");
const API_KEY: HeaderName = HeaderName::from_static("x-api-key");
const HOP_BY_HOP: [&str; 9] = [
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "proxy-connection",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];
const NOT_FORWARDED: [&str; 7] = [
    "authorization",
    "x-api-key",
    "api-key",
    "cookie",
    "host",
    "content-length",
    "expect",
];

type BoxError = Box<dyn Error + Send + Sync>;

pub struct Gateway {
    http: reqwest::Client,
    upstream: config::Upstream,
    base: String,
    base_path: String,
    max_body_bytes: usize,
    clients: Vec<Arc<Client>>,
    keys: HashMap<[u8; 32], Arc<Client>>,
    unauthorized: AtomicU64,
}

struct Client {
    name: String,
    max_concurrent: usize,
    slots: Arc<Semaphore>,
    bucket: Mutex<Bucket>,
    stats: Stats,
}

impl Gateway {
    pub fn new(config: Config) -> Result<Self, reqwest::Error> {
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .referer(false)
            .connect_timeout(config.upstream.connect_timeout)
            .build()?;
        let mut clients = Vec::new();
        let mut keys = HashMap::new();
        for entry in config.clients {
            let max_concurrent = entry.max_concurrent as usize;
            let client = Arc::new(Client {
                name: entry.name,
                max_concurrent,
                slots: Arc::new(Semaphore::new(max_concurrent)),
                bucket: Mutex::new(Bucket::new(
                    entry.requests_per_minute,
                    entry.burst,
                    Instant::now(),
                )),
                stats: Stats::default(),
            });
            keys.insert(entry.key_digest, client.clone());
            clients.push(client);
        }
        Ok(Self {
            http,
            base: config.upstream.url.as_str().trim_end_matches('/').into(),
            base_path: format!("{}/", config.upstream.url.path().trim_end_matches('/')),
            upstream: config.upstream,
            max_body_bytes: config.max_body_bytes,
            clients,
            keys,
            unauthorized: AtomicU64::new(0),
        })
    }

    pub fn metrics(&self) -> String {
        let samples: Vec<Sample> = self
            .clients
            .iter()
            .map(|client| Sample {
                client: &client.name,
                in_flight: client.max_concurrent - client.slots.available_permits(),
                stats: &client.stats,
            })
            .collect();
        metrics::render(&samples, self.unauthorized.load(Relaxed))
    }

    fn authenticate(&self, headers: &HeaderMap) -> Option<&Arc<Client>> {
        let bearer = headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split_once(' '))
            .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
            .map(|(_, token)| token.trim());
        let presented = bearer.or_else(|| headers.get(API_KEY)?.to_str().ok())?;
        self.keys.get(&key::digest(presented))
    }

    fn target(&self, uri: &Uri) -> Option<Url> {
        let path = uri.path_and_query()?.as_str();
        if !path.starts_with('/') {
            return None;
        }
        let url = Url::parse(&format!("{}{path}", self.base)).ok()?;
        let decoded = url
            .path()
            .to_ascii_lowercase()
            .replace("%2e", ".")
            .replace("%2f", "/")
            .replace("%5c", "/");
        let climbs = decoded.split('/').any(|segment| segment == "..");
        (url.path().starts_with(&self.base_path) && !climbs).then_some(url)
    }

    async fn forward(
        &self,
        request: Request,
        request_id: HeaderValue,
    ) -> Result<reqwest::Response, StatusCode> {
        let (parts, body) = request.into_parts();
        let url = self.target(&parts.uri).ok_or(StatusCode::BAD_REQUEST)?;
        if body.size_hint().lower() > self.max_body_bytes as u64 {
            return Err(StatusCode::PAYLOAD_TOO_LARGE);
        }

        let mut headers = parts.headers;
        let declared_length = headers.contains_key(header::CONTENT_LENGTH);
        strip_hop_by_hop(&mut headers);
        for name in NOT_FORWARDED {
            headers.remove(name);
        }
        headers.insert(
            self.upstream.credential_header.clone(),
            self.upstream.credential.clone(),
        );
        headers.insert(REQUEST_ID, request_id.clone());
        let request_id = request_id.to_str().unwrap_or_default();

        let (progress, watched) = watch::channel(Side::Upstream);
        let mut outgoing = self.http.request(parts.method, url);
        if body.is_end_stream() {
            if declared_length {
                headers.insert(header::CONTENT_LENGTH, 0.into());
            }
        } else {
            if let Some(length) = body.size_hint().exact() {
                headers.insert(header::CONTENT_LENGTH, length.into());
            }
            let chunks = upload(body, self.max_body_bytes, progress);
            outgoing = outgoing.body(reqwest::Body::wrap_stream(chunks));
        }

        tokio::select! {
            biased;
            result = outgoing.headers(headers).send() => result.map_err(|error| {
                let status = failure_status(&error);
                warn!(
                    event = "upstream_failed",
                    request_id,
                    status = status.as_u16(),
                    error = %error_chain(&error.without_url()),
                );
                status
            }),
            status = stalled(watched, self.upstream.idle_timeout) => {
                warn!(
                    event = "upstream_failed",
                    request_id,
                    status = status.as_u16(),
                    error = "idle timeout"
                );
                Err(status)
            }
        }
    }
}

pub async fn handle(State(gateway): State<Arc<Gateway>>, request: Request) -> Response {
    let Some(client) = gateway.authenticate(request.headers()) else {
        gateway.unauthorized.fetch_add(1, Relaxed);
        warn!(event = "unauthorized", method = %request.method(), path = request.uri().path());
        return (
            [(header::WWW_AUTHENTICATE, "Bearer")],
            failure(StatusCode::UNAUTHORIZED),
        )
            .into_response();
    };

    let Ok(permit) = client.slots.clone().try_acquire_owned() else {
        return rejected(client, Limit::Concurrency, Duration::from_secs(1));
    };
    let taken = client
        .bucket
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take(Instant::now());
    if let Err(wait) = taken {
        return rejected(client, Limit::Rate, wait);
    }

    let mut exchange = Exchange::new(client.clone(), permit, request.method(), request.uri());
    let request_id = exchange.request_id.clone();
    match gateway.forward(request, request_id.clone()).await {
        Ok(upstream) => {
            exchange.client.stats.latency(exchange.started.elapsed());
            exchange.respond(upstream.status());
            let (mut parts, body) = axum::http::Response::from(upstream).into_parts();
            parts.version = Version::HTTP_11;
            strip_hop_by_hop(&mut parts.headers);
            parts.headers.remove(header::SET_COOKIE);
            parts.headers.insert(REQUEST_ID, request_id);
            let body = Body::new(Relay {
                body,
                idle: gateway.upstream.idle_timeout,
                deadline: Box::pin(sleep(gateway.upstream.idle_timeout)),
                waiting: false,
                exchange,
            });
            Response::from_parts(parts, body)
        }
        Err(status) => {
            exchange.respond(status);
            exchange.outcome = "gateway_error";
            ([(REQUEST_ID, request_id)], failure(status)).into_response()
        }
    }
}

fn failure(status: StatusCode) -> Response {
    let reason = status.canonical_reason().unwrap_or("error");
    (
        status,
        [(header::CONTENT_TYPE, "application/json")],
        format!("{{\"error\":\"{reason}\"}}\n"),
    )
        .into_response()
}

fn rejected(client: &Client, limit: Limit, wait: Duration) -> Response {
    client.stats.rejected(limit);
    warn!(
        event = "rejected",
        client = client.name,
        reason = limit.name()
    );
    let seconds = wait.as_secs_f64().ceil().max(1.0) as u64;
    (
        [(header::RETRY_AFTER, seconds)],
        failure(StatusCode::TOO_MANY_REQUESTS),
    )
        .into_response()
}

fn strip_hop_by_hop(headers: &mut HeaderMap) {
    let listed: Vec<String> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .map(|name| name.trim().to_ascii_lowercase())
        .collect();
    for name in listed.iter().map(String::as_str).chain(HOP_BY_HOP) {
        headers.remove(name);
    }
}

#[derive(Clone, Copy)]
enum Side {
    Client,
    Upstream,
}

fn upload(
    body: Body,
    limit: usize,
    progress: watch::Sender<Side>,
) -> impl Stream<Item = Result<Bytes, BoxError>> + Send {
    let chunks = Limited::new(body, limit).into_data_stream();
    futures_util::stream::unfold((chunks, progress), |(mut chunks, progress)| async move {
        progress.send_replace(Side::Client);
        let next = chunks.next().await;
        progress.send_replace(Side::Upstream);
        Some((next?, (chunks, progress)))
    })
}

async fn stalled(mut progress: watch::Receiver<Side>, idle: Duration) -> StatusCode {
    loop {
        match timeout(idle, progress.changed()).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => break,
            Err(_) => {
                return match *progress.borrow() {
                    Side::Client => StatusCode::REQUEST_TIMEOUT,
                    Side::Upstream => StatusCode::GATEWAY_TIMEOUT,
                };
            }
        }
    }
    sleep(idle).await;
    StatusCode::GATEWAY_TIMEOUT
}

fn failure_status(error: &reqwest::Error) -> StatusCode {
    let mut source: Option<&(dyn Error + 'static)> = Some(error);
    while let Some(cause) = source {
        if cause.is::<LengthLimitError>() {
            return StatusCode::PAYLOAD_TOO_LARGE;
        }
        source = cause.source();
    }
    if error.is_timeout() {
        StatusCode::GATEWAY_TIMEOUT
    } else {
        StatusCode::BAD_GATEWAY
    }
}

fn error_chain(error: &(dyn Error + 'static)) -> String {
    std::iter::successors(Some(error), |cause| (*cause).source())
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(": ")
}

struct Exchange {
    client: Arc<Client>,
    _permit: OwnedSemaphorePermit,
    request_id: HeaderValue,
    method: Method,
    path: String,
    started: Instant,
    status: Option<StatusCode>,
    outcome: &'static str,
}

impl Exchange {
    fn new(client: Arc<Client>, permit: OwnedSemaphorePermit, method: &Method, uri: &Uri) -> Self {
        static SEQUENCE: AtomicU64 = AtomicU64::new(1);
        Self {
            client,
            _permit: permit,
            request_id: SEQUENCE.fetch_add(1, Relaxed).into(),
            method: method.clone(),
            path: uri.path().into(),
            started: Instant::now(),
            status: None,
            outcome: "client_closed",
        }
    }

    fn respond(&mut self, status: StatusCode) {
        self.client.stats.status(status.as_u16());
        self.status = Some(status);
    }
}

impl Drop for Exchange {
    fn drop(&mut self) {
        if self.status.is_none() {
            self.client.stats.cancelled();
        }
        info!(
            event = "request",
            request_id = self.request_id.to_str().unwrap_or_default(),
            client = self.client.name,
            method = %self.method,
            path = self.path,
            status = self.status.map(|status| status.as_u16()),
            outcome = self.outcome,
            duration_ms = self.started.elapsed().as_millis() as u64,
        );
    }
}

struct Relay {
    body: reqwest::Body,
    idle: Duration,
    deadline: Pin<Box<Sleep>>,
    waiting: bool,
    exchange: Exchange,
}

impl HttpBody for Relay {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        let this = &mut *self;
        let Poll::Ready(frame) = Pin::new(&mut this.body).poll_frame(cx) else {
            if !this.waiting {
                this.deadline
                    .as_mut()
                    .reset(tokio::time::Instant::now() + this.idle);
                this.waiting = true;
            }
            ready!(this.deadline.as_mut().poll(cx));
            this.exchange.outcome = "upstream_stalled";
            return Poll::Ready(Some(Err(io::Error::from(io::ErrorKind::TimedOut).into())));
        };
        this.waiting = false;
        match &frame {
            None => this.exchange.outcome = "complete",
            Some(Err(_)) => this.exchange.outcome = "upstream_error",
            Some(Ok(_)) => {}
        }
        Poll::Ready(frame.map(|result| result.map_err(Into::into)))
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        if self.body.is_end_stream() {
            self.exchange.outcome = "complete";
        }
    }
}
