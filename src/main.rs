use std::io::{self, BufRead};
use std::process::ExitCode;

use keygate::{Config, key};
use tokio::net::TcpListener;
use tracing::info;

const USAGE: &str = "usage:
  keygate serve --config <path>   run the gateway
  keygate keygen                  create a client key and its hash
  keygate hash-key                hash a key read from stdin
  keygate --version";

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let result = match args.as_slice() {
        ["serve", "--config", path] => serve(path).await,
        ["keygen"] => keygen(),
        ["hash-key"] => hash_key(),
        ["--version" | "-V"] => {
            println!("keygate {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        ["--help" | "-h"] => {
            println!("{USAGE}");
            Ok(())
        }
        _ => {
            eprintln!("{USAGE}");
            return ExitCode::from(2);
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("error: {message}");
            ExitCode::FAILURE
        }
    }
}

fn keygen() -> Result<(), String> {
    let generated = key::generate().map_err(|error| error.to_string())?;
    println!("key: {generated}");
    println!("key_sha256 = \"{}\"", key::hex(&key::digest(&generated)));
    Ok(())
}

fn hash_key() -> Result<(), String> {
    let mut line = String::new();
    io::stdin()
        .lock()
        .read_line(&mut line)
        .map_err(|error| error.to_string())?;
    let presented = line.trim();
    if presented.len() < key::MIN_KEY_LENGTH {
        return Err(format!(
            "keys must be at least {} characters; use `keygate keygen`",
            key::MIN_KEY_LENGTH
        ));
    }
    println!("{}", key::hex(&key::digest(presented)));
    Ok(())
}

async fn serve(path: &str) -> Result<(), String> {
    let text =
        std::fs::read_to_string(path).map_err(|error| format!("cannot read {path}: {error}"))?;
    let config = Config::parse(&text, |name| std::env::var(name).ok())?;
    tracing_subscriber::fmt()
        .json()
        .flatten_event(true)
        .with_target(false)
        .init();

    let public = bind(config.listen).await?;
    let admin = bind(config.metrics_listen).await?;
    let shutdown = shutdown_signal().map_err(|error| error.to_string())?;
    let address = public.local_addr().map_err(|error| error.to_string())?;
    let metrics = admin.local_addr().map_err(|error| error.to_string())?;
    info!(event = "listening", %address, %metrics);
    keygate::serve(config, public, admin, shutdown)
        .await
        .map_err(|error| error.to_string())?;
    info!(event = "stopped");
    Ok(())
}

async fn bind(address: std::net::SocketAddr) -> Result<TcpListener, String> {
    TcpListener::bind(address)
        .await
        .map_err(|error| format!("cannot listen on {address}: {error}"))
}

#[cfg(unix)]
fn shutdown_signal() -> io::Result<impl Future<Output = ()>> {
    use tokio::signal::unix::{SignalKind, signal};

    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
        }
    })
}

#[cfg(not(unix))]
fn shutdown_signal() -> io::Result<impl Future<Output = ()>> {
    Ok(async {
        let _ = tokio::signal::ctrl_c().await;
    })
}
