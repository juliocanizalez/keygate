use std::convert::Infallible;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, header};
use axum::response::IntoResponse;
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:9000").await?;
    axum::serve(listener, Router::new().fallback(stream)).await
}

async fn stream(headers: HeaderMap) -> impl IntoResponse {
    let injected = headers
        .get(header::AUTHORIZATION)
        .is_some_and(|value| value == "Bearer demo-upstream-secret");
    let leaked = headers
        .values()
        .any(|value| value.as_bytes().windows(3).any(|w| w == b"kg_"));
    let events = [
        format!("data: upstream credential injected: {injected}\n\n"),
        format!("data: client key visible upstream: {leaked}\n\n"),
        "data: done\n\n".to_owned(),
    ];
    let body = futures_util::stream::unfold(events.into_iter(), |mut events| async move {
        let event = events.next()?;
        tokio::time::sleep(Duration::from_millis(500)).await;
        Some((Ok::<_, Infallible>(event), events))
    });
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        Body::from_stream(body),
    )
}
