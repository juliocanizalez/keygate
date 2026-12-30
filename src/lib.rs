mod config;
pub mod key;
mod limit;
mod metrics;
mod proxy;

use std::future::{Future, IntoFuture};
use std::io;
use std::sync::Arc;

use axum::Router;
use axum::extract::State;
use axum::http::header;
use axum::routing::get;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tracing::warn;

pub use config::Config;
use proxy::Gateway;

pub async fn serve(
    config: Config,
    public: TcpListener,
    admin: TcpListener,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()> {
    let grace = config.shutdown_grace;
    let gateway = Arc::new(Gateway::new(config).map_err(io::Error::other)?);

    let app = Router::new()
        .route("/healthz", get(|| async { "ok\n" }))
        .fallback(proxy::handle)
        .with_state(gateway.clone());
    let admin_app = Router::new()
        .route("/metrics", get(metrics))
        .with_state(gateway);
    let admin_task = tokio::spawn(axum::serve(admin, admin_app).into_future());

    let (started, draining) = oneshot::channel();
    let server = axum::serve(public, app).with_graceful_shutdown(async move {
        shutdown.await;
        let _ = started.send(());
    });
    let deadline = async {
        if draining.await.is_err() {
            std::future::pending::<()>().await;
        }
        tokio::time::sleep(grace).await;
    };
    let result = tokio::select! {
        result = server.into_future() => result,
        () = deadline => {
            warn!(event = "shutdown_grace_exceeded");
            Ok(())
        }
    };
    admin_task.abort();
    result
}

async fn metrics(
    State(gateway): State<Arc<Gateway>>,
) -> ([(header::HeaderName, &'static str); 1], String) {
    (
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4")],
        gateway.metrics(),
    )
}
