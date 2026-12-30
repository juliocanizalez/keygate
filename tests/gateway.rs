use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use futures_util::{Stream, StreamExt};
use keygate::{Config, key};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;

const ALICE: &str = "kg_alice_test_key_00000000000000000000";
const BOB: &str = "kg_bob_test_key_0000000000000000000000";
const SECRET: &str = "upstream-test-secret";
const PATIENCE: Duration = Duration::from_secs(10);

struct Gateway {
    url: String,
    metrics: String,
    address: SocketAddr,
    stop: oneshot::Sender<()>,
    task: JoinHandle<io::Result<()>>,
}

impl Gateway {
    async fn scrape(&self) -> String {
        reqwest::get(&self.metrics)
            .await
            .unwrap()
            .text()
            .await
            .unwrap()
    }

    async fn wait_for_metric(&self, line: &str) {
        within(async {
            while !self.scrape().await.lines().any(|l| l == line) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
    }

    async fn get(&self, path: &str, key: &str) -> reqwest::Response {
        within(
            reqwest::Client::new()
                .get(format!("{}{path}", self.url))
                .bearer_auth(key)
                .send(),
        )
        .await
        .unwrap()
    }
}

struct Settings {
    top: &'static str,
    upstream: &'static str,
    rpm: u32,
    burst: u32,
    concurrency: u32,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            top: "",
            upstream: "",
            rpm: 6000,
            burst: 100,
            concurrency: 10,
        }
    }
}

async fn within<T>(future: impl Future<Output = T>) -> T {
    timeout(PATIENCE, future).await.expect("timed out waiting")
}

async fn bind() -> (TcpListener, SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    (listener, address)
}

async fn upstream(app: Router) -> String {
    let (listener, address) = bind().await;
    tokio::spawn(async move { axum::serve(listener, app).await });
    format!("http://{address}")
}

async fn gateway(upstream_url: &str, settings: Settings) -> Gateway {
    let Settings {
        top,
        upstream,
        rpm,
        burst,
        concurrency,
    } = settings;
    let mut document = format!(
        "{top}\n[upstream]\nurl = \"{upstream_url}\"\ncredential_env = \"T\"\n{upstream}\n"
    );
    for (name, secret) in [("alice", ALICE), ("bob", BOB)] {
        document.push_str(&format!(
            "[[client]]\nname = \"{name}\"\nkey_sha256 = \"{}\"\nrequests_per_minute = {rpm}\nburst = {burst}\nmax_concurrent = {concurrency}\n",
            key::hex(&key::digest(secret))
        ));
    }
    let config = Config::parse(&document, |_| Some(SECRET.into())).unwrap();
    let (public, address) = bind().await;
    let (admin, admin_address) = bind().await;
    let (stop, stopped) = oneshot::channel();
    let task = tokio::spawn(keygate::serve(config, public, admin, async {
        let _ = stopped.await;
    }));
    Gateway {
        url: format!("http://{address}"),
        metrics: format!("http://{admin_address}/metrics"),
        address,
        stop,
        task,
    }
}

async fn echo(request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let mut headers = serde_json::Map::new();
    for name in parts.headers.keys() {
        let values: Vec<_> = parts
            .headers
            .get_all(name)
            .iter()
            .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned())
            .collect();
        headers.insert(name.to_string(), values.join(",").into());
    }
    let body = axum::body::to_bytes(body, usize::MAX)
        .await
        .unwrap_or_default();
    (
        [
            (header::SET_COOKIE, "session=upstream"),
            (header::CONNECTION, "x-upstream-private"),
            (header::HeaderName::from_static("x-upstream-private"), "1"),
            (header::HeaderName::from_static("x-upstream-public"), "1"),
        ],
        serde_json::json!({
            "method": parts.method.as_str(),
            "uri": parts.uri.to_string(),
            "headers": headers,
            "body": String::from_utf8_lossy(&body),
        })
        .to_string(),
    )
        .into_response()
}

fn counting(calls: Arc<AtomicUsize>) -> Router {
    Router::new().fallback(move |request: Request| {
        calls.fetch_add(1, SeqCst);
        echo(request)
    })
}

async fn echoing() -> String {
    upstream(Router::new().fallback(echo)).await
}

async fn json(response: reqwest::Response) -> serde_json::Value {
    serde_json::from_str(&response.text().await.unwrap()).unwrap()
}

fn chunks<T: Send + 'static>(
    receiver: mpsc::Receiver<T>,
) -> impl Stream<Item = Result<T, Infallible>> + Send {
    futures_util::stream::unfold(receiver, |mut receiver| async move {
        receiver.recv().await.map(|item| (Ok(item), receiver))
    })
}

async fn exchange(address: SocketAddr, line: &str, rest: &str) -> String {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let request = format!(
        "{line} HTTP/1.1\r\nhost: gateway\r\nauthorization: Bearer {ALICE}\r\nconnection: close\r\n{rest}\r\n"
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    within(stream.read_to_string(&mut response)).await.unwrap();
    response
}

async fn controlled() -> (String, mpsc::Receiver<mpsc::Sender<String>>) {
    let (report, requests) = mpsc::channel(16);
    let app = Router::new().fallback(move || {
        let report = report.clone();
        async move {
            let (sender, receiver) = mpsc::channel::<String>(16);
            report.send(sender).await.unwrap();
            (
                [(header::CONTENT_TYPE, "text/event-stream")],
                Body::from_stream(chunks(receiver)),
            )
        }
    });
    (upstream(app).await, requests)
}

async fn silent() -> (String, mpsc::Receiver<mpsc::Sender<()>>) {
    let (report, requests) = mpsc::channel(16);
    let app = Router::new().fallback(move || {
        let report = report.clone();
        async move {
            let (sender, mut receiver) = mpsc::channel::<()>(1);
            report.send(sender).await.unwrap();
            receiver.recv().await;
            "done"
        }
    });
    (upstream(app).await, requests)
}

#[tokio::test]
async fn rejects_missing_and_unknown_keys_without_calling_the_upstream() {
    let calls = Arc::new(AtomicUsize::new(0));
    let gateway = gateway(
        &upstream(counting(calls.clone())).await,
        Settings::default(),
    )
    .await;
    let client = reqwest::Client::new();
    let basic = format!("Basic {ALICE}");
    for authorization in [None, Some("Bearer nope"), Some("Bearer "), Some(&basic[..])] {
        let mut request = client.get(&gateway.url);
        if let Some(value) = authorization {
            request = request.header("authorization", value);
        }
        let response = request.send().await.unwrap();
        assert_eq!(response.status(), 401, "{authorization:?}");
        assert_eq!(response.headers()["www-authenticate"], "Bearer");
    }
    assert_eq!(calls.load(SeqCst), 0);
    assert!(
        gateway
            .scrape()
            .await
            .contains("keygate_unauthorized_total 4")
    );
}

#[tokio::test]
async fn replaces_client_credentials_with_the_upstream_credential() {
    let gateway = gateway(&echoing().await, Settings::default()).await;
    for (header, value) in [
        ("authorization", format!("bearer {ALICE}")),
        ("x-api-key", ALICE.to_owned()),
    ] {
        let response = reqwest::Client::new()
            .get(&gateway.url)
            .header(header, value)
            .header("cookie", "private=1")
            .header("api-key", "another")
            .header("proxy-authorization", "Basic abc")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        let seen = json(response).await;
        assert_eq!(seen["headers"]["authorization"], format!("Bearer {SECRET}"));
        for stripped in ["x-api-key", "cookie", "api-key", "proxy-authorization"] {
            assert!(seen["headers"].get(stripped).is_none(), "{stripped}");
        }
        assert!(!seen.to_string().contains(ALICE));
    }
}

#[tokio::test]
async fn injects_the_credential_into_a_custom_header() {
    let settings = Settings {
        upstream: "credential_header = \"x-api-key\"\ncredential_prefix = \"\"",
        ..Settings::default()
    };
    let gateway = gateway(&echoing().await, settings).await;
    let seen = json(gateway.get("/", ALICE).await).await;
    assert_eq!(seen["headers"]["x-api-key"], SECRET);
    assert!(seen["headers"].get("authorization").is_none());
}

#[tokio::test]
async fn strips_hop_by_hop_headers_in_both_directions() {
    let gateway = gateway(&echoing().await, Settings::default()).await;
    let response = reqwest::Client::new()
        .get(&gateway.url)
        .bearer_auth(ALICE)
        .header("connection", "x-private, keep-alive")
        .header("x-private", "1")
        .header("keep-alive", "timeout=5")
        .header("te", "trailers")
        .header("x-public", "1")
        .send()
        .await
        .unwrap();
    assert_eq!(response.headers()["x-upstream-public"], "1");
    assert!(response.headers().get("x-upstream-private").is_none());
    assert!(response.headers().get("set-cookie").is_none());
    assert!(response.headers().contains_key("x-keygate-request-id"));
    let seen = json(response).await;
    assert_eq!(seen["headers"]["x-public"], "1");
    for stripped in ["x-private", "keep-alive", "te"] {
        assert!(seen["headers"].get(stripped).is_none(), "{stripped}");
    }
}

#[tokio::test]
async fn forwards_method_path_query_and_body_under_the_base_path() {
    let base = format!("{}/v1/", echoing().await);
    let gateway = gateway(&base, Settings::default()).await;
    let response = reqwest::Client::new()
        .post(format!("{}/chat?stream=true&n=1", gateway.url))
        .bearer_auth(ALICE)
        .body("hello")
        .send()
        .await
        .unwrap();
    let seen = json(response).await;
    assert_eq!(seen["method"], "POST");
    assert_eq!(seen["uri"], "/v1/chat?stream=true&n=1");
    assert_eq!(seen["body"], "hello");
    assert_eq!(seen["headers"]["content-length"], "5");
}

#[tokio::test]
async fn forwards_an_encoded_slash_that_stays_inside_the_base_path() {
    let base = format!("{}/v1", echoing().await);
    let gateway = gateway(&base, Settings::default()).await;
    let seen = json(gateway.get("/files/a%2Fb..c", ALICE).await).await;
    assert_eq!(seen["uri"], "/v1/files/a%2Fb..c");
}

#[tokio::test]
async fn keeps_the_declared_length_of_an_empty_body() {
    let gateway = gateway(&echoing().await, Settings::default()).await;
    let posted = exchange(gateway.address, "POST /", "content-length: 0\r\n").await;
    assert!(posted.contains("\"content-length\":\"0\""), "{posted}");
    let fetched = exchange(gateway.address, "GET /", "").await;
    assert!(!fetched.contains("\"content-length\""), "{fetched}");
}

#[tokio::test]
async fn answers_in_http_1_1_when_the_upstream_speaks_http_1_0() {
    let (listener, address) = bind().await;
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = [0; 1024];
        assert!(stream.read(&mut request).await.unwrap() > 0);
        stream
            .write_all(b"HTTP/1.0 200 OK\r\n\r\nhello")
            .await
            .unwrap();
    });
    let gateway = gateway(&format!("http://{address}"), Settings::default()).await;
    let response = exchange(gateway.address, "GET /", "").await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(
        response.contains("transfer-encoding: chunked"),
        "{response}"
    );
}

#[tokio::test]
async fn rejects_paths_that_escape_the_upstream_base_path() {
    let calls = Arc::new(AtomicUsize::new(0));
    let base = format!("{}/v1", upstream(counting(calls.clone())).await);
    let gateway = gateway(&base, Settings::default()).await;
    for path in [
        "/../admin",
        "/%2e%2e/admin",
        "/a/../../admin",
        "/..%2fadmin",
        "/%2E%2E%2F%2E%2E%2Fadmin",
        "/a%5c..%5c..%5cadmin",
    ] {
        let response = exchange(gateway.address, &format!("GET {path}"), "").await;
        assert!(response.starts_with("HTTP/1.1 400"), "{path}: {response}");
    }
    assert_eq!(calls.load(SeqCst), 0);
}

#[tokio::test]
async fn limits_each_client_separately_with_429_and_retry_after() {
    let calls = Arc::new(AtomicUsize::new(0));
    let settings = Settings {
        rpm: 1,
        burst: 2,
        ..Settings::default()
    };
    let gateway = gateway(&upstream(counting(calls.clone())).await, settings).await;
    assert_eq!(gateway.get("/", ALICE).await.status(), 200);
    assert_eq!(gateway.get("/", ALICE).await.status(), 200);
    let limited = gateway.get("/", ALICE).await;
    assert_eq!(limited.status(), 429);
    assert_eq!(limited.headers()["retry-after"], "60");
    assert_eq!(gateway.get("/", BOB).await.status(), 200);
    assert_eq!(calls.load(SeqCst), 3);
}

#[tokio::test]
async fn holds_the_concurrency_slot_until_the_response_body_finishes() {
    let (url, mut requests) = controlled().await;
    let settings = Settings {
        concurrency: 1,
        ..Settings::default()
    };
    let gateway = gateway(&url, settings).await;
    let mut first = gateway.get("/", ALICE).await;
    let events = within(requests.recv()).await.unwrap();
    events.send("one".into()).await.unwrap();
    assert_eq!(within(first.chunk()).await.unwrap().unwrap(), "one");

    let busy = gateway.get("/", ALICE).await;
    assert_eq!(busy.status(), 429);
    assert_eq!(busy.headers()["retry-after"], "1");
    let scraped = gateway.scrape().await;
    assert!(scraped.contains("keygate_in_flight{client=\"alice\"} 1"));
    assert!(scraped.contains("keygate_rejected_total{client=\"alice\",reason=\"concurrency\"} 1"));

    drop(events);
    assert_eq!(within(first.chunk()).await.unwrap(), None);
    gateway
        .wait_for_metric("keygate_in_flight{client=\"alice\"} 0")
        .await;
    assert_eq!(gateway.get("/", ALICE).await.status(), 200);
}

#[tokio::test]
async fn delivers_server_sent_events_while_the_upstream_is_still_streaming() {
    let (url, mut requests) = controlled().await;
    let gateway = gateway(&url, Settings::default()).await;
    let mut response = gateway.get("/", ALICE).await;
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    let events = within(requests.recv()).await.unwrap();
    for event in ["data: 1\n\n", "data: 2\n\n", "data: 3\n\n"] {
        events.send(event.into()).await.unwrap();
        assert_eq!(within(response.chunk()).await.unwrap().unwrap(), event);
    }
}

#[tokio::test]
async fn streams_the_request_body_before_the_client_has_finished_sending_it() {
    let (report, mut received) = mpsc::channel::<Bytes>(16);
    let app = Router::new().fallback(move |request: Request| {
        let report = report.clone();
        async move {
            let mut body = request.into_body().into_data_stream();
            while let Some(Ok(chunk)) = body.next().await {
                report.send(chunk).await.unwrap();
            }
            "ok"
        }
    });
    let gateway = gateway(&upstream(app).await, Settings::default()).await;
    let (sender, receiver) = mpsc::channel::<&'static str>(1);
    let response = tokio::spawn(
        reqwest::Client::new()
            .post(&gateway.url)
            .bearer_auth(ALICE)
            .body(reqwest::Body::wrap_stream(chunks(receiver)))
            .send(),
    );
    for part in ["first", "second"] {
        sender.send(part).await.unwrap();
        assert_eq!(within(received.recv()).await.unwrap(), part);
    }
    drop(sender);
    assert_eq!(within(response).await.unwrap().unwrap().status(), 200);
}

#[tokio::test]
async fn cancels_the_upstream_stream_when_the_client_disconnects() {
    let (url, mut requests) = controlled().await;
    let settings = Settings {
        concurrency: 1,
        ..Settings::default()
    };
    let gateway = gateway(&url, settings).await;
    let mut response = gateway.get("/", ALICE).await;
    let events = within(requests.recv()).await.unwrap();
    events.send("one".into()).await.unwrap();
    within(response.chunk()).await.unwrap();

    drop(response);
    within(events.closed()).await;
    gateway
        .wait_for_metric("keygate_in_flight{client=\"alice\"} 0")
        .await;
}

#[tokio::test]
async fn cancels_the_upstream_request_when_the_client_leaves_before_the_response() {
    let (url, mut requests) = silent().await;
    let gateway = gateway(&url, Settings::default()).await;
    let pending = tokio::spawn(
        reqwest::Client::new()
            .get(&gateway.url)
            .bearer_auth(ALICE)
            .send(),
    );
    let upstream_request = within(requests.recv()).await.unwrap();
    pending.abort();
    within(upstream_request.closed()).await;
    gateway
        .wait_for_metric("keygate_requests_total{client=\"alice\",status=\"cancelled\"} 1")
        .await;
}

#[tokio::test]
async fn rejects_oversized_bodies_with_413() {
    let calls = Arc::new(AtomicUsize::new(0));
    let settings = Settings {
        top: "max_body_bytes = 16",
        ..Settings::default()
    };
    let gateway = gateway(&upstream(counting(calls.clone())).await, settings).await;
    let client = reqwest::Client::new();
    let post = |body: reqwest::Body| client.post(&gateway.url).bearer_auth(ALICE).body(body);

    let declared = post("x".repeat(17).into()).send().await.unwrap();
    assert_eq!(declared.status(), 413);
    assert_eq!(calls.load(SeqCst), 0);

    let exact = post("x".repeat(16).into()).send().await.unwrap();
    assert_eq!(exact.status(), 200);

    let parts = futures_util::stream::iter(["12345678", "12345678", "9"]).map(Ok::<_, Infallible>);
    let chunked = post(reqwest::Body::wrap_stream(parts))
        .send()
        .await
        .unwrap();
    assert_eq!(chunked.status(), 413);
}

#[tokio::test]
async fn answers_408_when_the_client_stops_sending_the_body() {
    let settings = Settings {
        upstream: "idle_timeout_secs = 1",
        ..Settings::default()
    };
    let gateway = gateway(&echoing().await, settings).await;
    let (sender, receiver) = mpsc::channel::<&'static str>(1);
    sender.send("partial").await.unwrap();
    let response = within(
        reqwest::Client::new()
            .post(&gateway.url)
            .bearer_auth(ALICE)
            .body(reqwest::Body::wrap_stream(chunks(receiver)))
            .send(),
    )
    .await
    .unwrap();
    assert_eq!(response.status(), 408);
}

#[tokio::test]
async fn keeps_a_slow_but_active_upload_alive_past_the_idle_timeout() {
    let settings = Settings {
        upstream: "idle_timeout_secs = 1",
        ..Settings::default()
    };
    let gateway = gateway(&echoing().await, settings).await;
    let parts = futures_util::stream::iter(["a", "b", "c", "d"]).then(|part| async move {
        tokio::time::sleep(Duration::from_millis(400)).await;
        Ok::<_, Infallible>(part)
    });
    let response = within(
        reqwest::Client::new()
            .post(&gateway.url)
            .bearer_auth(ALICE)
            .body(reqwest::Body::wrap_stream(parts))
            .send(),
    )
    .await
    .unwrap();
    assert_eq!(json(response).await["body"], "abcd");
}

#[tokio::test]
async fn answers_502_when_the_upstream_is_unreachable() {
    let (listener, address) = bind().await;
    drop(listener);
    let gateway = gateway(&format!("http://{address}"), Settings::default()).await;
    let response = gateway.get("/", ALICE).await;
    assert_eq!(response.status(), 502);
    assert_eq!(
        response.text().await.unwrap(),
        "{\"error\":\"Bad Gateway\"}\n"
    );
}

#[tokio::test]
async fn answers_504_when_the_upstream_never_responds() {
    let (url, mut requests) = silent().await;
    let settings = Settings {
        upstream: "idle_timeout_secs = 1",
        ..Settings::default()
    };
    let gateway = gateway(&url, settings).await;
    assert_eq!(gateway.get("/", ALICE).await.status(), 504);
    let upstream_request = within(requests.recv()).await.unwrap();
    within(upstream_request.closed()).await;
}

#[tokio::test]
async fn aborts_the_response_when_the_upstream_stalls_mid_stream() {
    let (url, mut requests) = controlled().await;
    let settings = Settings {
        upstream: "idle_timeout_secs = 1",
        ..Settings::default()
    };
    let gateway = gateway(&url, settings).await;
    let mut response = gateway.get("/", ALICE).await;
    let events = within(requests.recv()).await.unwrap();
    events.send("one".into()).await.unwrap();
    within(response.chunk()).await.unwrap();
    assert!(within(response.chunk()).await.is_err());
    within(events.closed()).await;
}

#[tokio::test]
async fn passes_upstream_redirects_through_instead_of_following_them() {
    let app = Router::new().fallback(|| async {
        (
            StatusCode::TEMPORARY_REDIRECT,
            [(header::LOCATION, "http://elsewhere.invalid/")],
        )
    });
    let gateway = gateway(&upstream(app).await, Settings::default()).await;
    let response = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap()
        .get(&gateway.url)
        .bearer_auth(ALICE)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 307);
    assert_eq!(response.headers()["location"], "http://elsewhere.invalid/");
}

#[tokio::test]
async fn reports_metrics_per_client_without_keys_or_secrets() {
    let gateway = gateway(&echoing().await, Settings::default()).await;
    gateway.get("/", ALICE).await;
    gateway.get("/", "unknown").await;
    let scraped = gateway.scrape().await;
    for line in [
        "keygate_requests_total{client=\"alice\",status=\"2xx\"} 1",
        "keygate_requests_total{client=\"bob\",status=\"2xx\"} 0",
        "keygate_upstream_response_seconds_count{client=\"alice\"} 1",
        "keygate_unauthorized_total 1",
    ] {
        assert!(scraped.lines().any(|l| l == line), "missing {line}");
    }
    for secret in [ALICE, BOB, SECRET, &key::hex(&key::digest(ALICE))] {
        assert!(!scraped.contains(secret));
    }
}

#[tokio::test]
async fn serves_health_publicly_and_metrics_only_on_the_admin_port() {
    let gateway = gateway(&echoing().await, Settings::default()).await;
    let health = reqwest::get(format!("{}/healthz", gateway.url))
        .await
        .unwrap();
    assert_eq!(health.status(), 200);
    let anonymous = reqwest::get(format!("{}/metrics", gateway.url))
        .await
        .unwrap();
    assert_eq!(anonymous.status(), 401);
    let proxied = json(gateway.get("/metrics", ALICE).await).await;
    assert_eq!(proxied["uri"], "/metrics");
}

#[tokio::test]
async fn finishes_in_flight_streams_before_shutting_down() {
    let (url, mut requests) = controlled().await;
    let gateway = gateway(&url, Settings::default()).await;
    let mut response = gateway.get("/", ALICE).await;
    let events = within(requests.recv()).await.unwrap();
    events.send("one".into()).await.unwrap();
    within(response.chunk()).await.unwrap();

    gateway.stop.send(()).unwrap();
    within(async {
        while TcpStream::connect(gateway.address).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(!gateway.task.is_finished());

    events.send("two".into()).await.unwrap();
    assert_eq!(within(response.chunk()).await.unwrap().unwrap(), "two");
    drop(events);
    assert_eq!(within(response.chunk()).await.unwrap(), None);
    within(gateway.task).await.unwrap().unwrap();
}

#[tokio::test]
async fn stops_waiting_for_streams_that_outlive_the_shutdown_grace() {
    let (url, mut requests) = controlled().await;
    let settings = Settings {
        top: "shutdown_grace_secs = 1",
        ..Settings::default()
    };
    let gateway = gateway(&url, settings).await;
    let mut response = gateway.get("/", ALICE).await;
    let events = within(requests.recv()).await.unwrap();
    events.send("one".into()).await.unwrap();
    within(response.chunk()).await.unwrap();

    gateway.stop.send(()).unwrap();
    within(gateway.task).await.unwrap().unwrap();
}
