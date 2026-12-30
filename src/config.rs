use std::collections::HashSet;
use std::net::SocketAddr;
use std::time::Duration;

use axum::http::{HeaderName, HeaderValue, header};
use reqwest::Url;
use serde::Deserialize;

use crate::key;

pub struct Config {
    pub listen: SocketAddr,
    pub metrics_listen: SocketAddr,
    pub max_body_bytes: usize,
    pub shutdown_grace: Duration,
    pub upstream: Upstream,
    pub clients: Vec<Client>,
}

pub struct Upstream {
    pub url: Url,
    pub credential_header: HeaderName,
    pub credential: HeaderValue,
    pub connect_timeout: Duration,
    pub idle_timeout: Duration,
}

pub struct Client {
    pub name: String,
    pub key_digest: [u8; 32],
    pub requests_per_minute: u32,
    pub burst: u32,
    pub max_concurrent: u32,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    #[serde(default = "default_listen")]
    listen: SocketAddr,
    #[serde(default = "default_metrics_listen")]
    metrics_listen: SocketAddr,
    #[serde(default = "default_max_body_bytes")]
    max_body_bytes: usize,
    #[serde(default = "default_shutdown_grace_secs")]
    shutdown_grace_secs: u64,
    upstream: RawUpstream,
    #[serde(default, rename = "client")]
    clients: Vec<RawClient>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawUpstream {
    url: String,
    credential_env: String,
    #[serde(default = "default_credential_header")]
    credential_header: String,
    #[serde(default = "default_credential_prefix")]
    credential_prefix: String,
    #[serde(default = "default_connect_timeout_secs")]
    connect_timeout_secs: u64,
    #[serde(default = "default_idle_timeout_secs")]
    idle_timeout_secs: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawClient {
    name: String,
    key_sha256: String,
    requests_per_minute: u32,
    burst: u32,
    max_concurrent: u32,
}

fn default_listen() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 8080))
}

fn default_metrics_listen() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 9090))
}

fn default_max_body_bytes() -> usize {
    10 * 1024 * 1024
}

fn default_shutdown_grace_secs() -> u64 {
    30
}

fn default_credential_header() -> String {
    "authorization".into()
}

fn default_credential_prefix() -> String {
    "Bearer ".into()
}

fn default_connect_timeout_secs() -> u64 {
    5
}

fn default_idle_timeout_secs() -> u64 {
    120
}

impl Config {
    pub fn parse(text: &str, env: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let raw: RawConfig = toml::from_str(text).map_err(|error| error.to_string())?;
        if raw.max_body_bytes == 0 {
            return Err("max_body_bytes must be at least 1".into());
        }
        Ok(Self {
            listen: raw.listen,
            metrics_listen: raw.metrics_listen,
            max_body_bytes: raw.max_body_bytes,
            shutdown_grace: Duration::from_secs(raw.shutdown_grace_secs),
            upstream: upstream(raw.upstream, env)?,
            clients: clients(raw.clients)?,
        })
    }
}

fn upstream(raw: RawUpstream, env: impl Fn(&str) -> Option<String>) -> Result<Upstream, String> {
    let url = Url::parse(&raw.url).map_err(|error| format!("upstream.url is invalid: {error}"))?;
    if !matches!(url.scheme(), "http" | "https") || !url.has_host() {
        return Err("upstream.url must be an http or https URL".into());
    }
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err("upstream.url must not contain userinfo, a query or a fragment".into());
    }

    let credential_header = HeaderName::try_from(raw.credential_header)
        .map_err(|_| "upstream.credential_header is not a valid header name")?;
    if [
        header::HOST,
        header::CONTENT_LENGTH,
        header::TRANSFER_ENCODING,
        header::CONNECTION,
    ]
    .contains(&credential_header)
    {
        return Err(format!(
            "upstream.credential_header cannot be {credential_header}"
        ));
    }

    let variable = raw.credential_env;
    let secret = env(&variable)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| format!("environment variable {variable} is unset or empty"))?;
    let mut credential =
        HeaderValue::try_from(format!("{}{}", raw.credential_prefix, secret.trim()))
            .map_err(|_| format!("environment variable {variable} is not a valid header value"))?;
    credential.set_sensitive(true);

    if raw.connect_timeout_secs == 0 || raw.idle_timeout_secs == 0 {
        return Err("upstream timeouts must be at least 1 second".into());
    }

    Ok(Upstream {
        url,
        credential_header,
        credential,
        connect_timeout: Duration::from_secs(raw.connect_timeout_secs),
        idle_timeout: Duration::from_secs(raw.idle_timeout_secs),
    })
}

fn clients(raw: Vec<RawClient>) -> Result<Vec<Client>, String> {
    if raw.is_empty() {
        return Err("at least one [[client]] is required".into());
    }
    let mut names = HashSet::new();
    let mut digests = HashSet::new();
    raw.into_iter()
        .map(|client| {
            let name = client.name;
            let valid = !name.is_empty()
                && name.len() <= 64
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
            if !valid {
                return Err(format!(
                    "client name {name:?} must be 1-64 characters of a-z, A-Z, 0-9, - or _"
                ));
            }
            if !names.insert(name.clone()) {
                return Err(format!("client name {name} is used twice"));
            }
            let key_digest = key::parse_digest(&client.key_sha256)
                .ok_or_else(|| format!("client {name}: key_sha256 must be 64 hex characters"))?;
            if key_digest == key::digest("") {
                return Err(format!("client {name}: key_sha256 is the hash of nothing"));
            }
            if !digests.insert(key_digest) {
                return Err(format!("client {name}: key_sha256 is already in use"));
            }
            if client.requests_per_minute == 0 || client.burst == 0 || client.max_concurrent == 0 {
                return Err(format!(
                    "client {name}: requests_per_minute, burst and max_concurrent must be at least 1"
                ));
            }
            Ok(Client {
                name,
                key_digest,
                requests_per_minute: client.requests_per_minute,
                burst: client.burst,
                max_concurrent: client.max_concurrent,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn client(name: &str, key: &str) -> String {
        format!(
            "[[client]]\nname = \"{name}\"\nkey_sha256 = \"{}\"\nrequests_per_minute = 60\nburst = 5\nmax_concurrent = 2\n",
            key::hex(&key::digest(key))
        )
    }

    fn document(url: &str, rest: &str) -> String {
        format!("[upstream]\nurl = \"{url}\"\ncredential_env = \"SECRET\"\n{rest}")
    }

    fn parse(text: &str) -> Result<Config, String> {
        Config::parse(text, |name| (name == "SECRET").then(|| "s3cret\n".into()))
    }

    fn error(text: &str) -> String {
        parse(text).err().expect("config should be rejected")
    }

    fn valid() -> String {
        document("https://api.example.com/v1", &client("alice", "a"))
    }

    #[test]
    fn applies_defaults_and_builds_a_sensitive_credential() {
        let config = parse(&valid()).unwrap();
        assert_eq!(config.listen, default_listen());
        assert_eq!(config.metrics_listen, default_metrics_listen());
        assert_eq!(config.upstream.credential, "Bearer s3cret");
        assert!(config.upstream.credential.is_sensitive());
    }

    #[test]
    fn rejects_a_missing_or_empty_credential_variable() {
        for value in [None, Some(String::from("  "))] {
            let result = Config::parse(&valid(), |_| value.clone());
            assert!(result.err().unwrap().contains("SECRET is unset or empty"));
        }
    }

    #[test]
    fn rejects_a_credential_that_cannot_be_a_header_without_echoing_it() {
        let result = Config::parse(&valid(), |_| Some("bad\nvalue".into()));
        let message = result.err().unwrap();
        assert!(message.contains("not a valid header value"));
        assert!(!message.contains("bad"));
    }

    #[test]
    fn rejects_unusable_upstream_urls() {
        for url in [
            "",
            "api.example.com",
            "ftp://example.com",
            "https://user:pw@example.com",
            "https://example.com?key=1",
            "https://example.com#x",
        ] {
            assert!(error(&document(url, &client("alice", "a"))).contains("upstream.url"));
        }
    }

    #[test]
    fn rejects_a_framing_header_as_credential_header() {
        let text = document(
            "https://example.com",
            &format!("credential_header = \"Host\"\n{}", client("alice", "a")),
        );
        assert!(error(&text).contains("cannot be host"));
    }

    #[test]
    fn rejects_a_config_without_clients() {
        assert!(error(&document("https://example.com", "")).contains("at least one"));
    }

    #[test]
    fn rejects_duplicate_names_and_duplicate_keys() {
        let same_name = client("alice", "a") + &client("alice", "b");
        assert!(error(&document("https://example.com", &same_name)).contains("used twice"));
        let same_key = client("alice", "a") + &client("bob", "a");
        assert!(error(&document("https://example.com", &same_key)).contains("already in use"));
    }

    #[test]
    fn rejects_names_that_are_unsafe_as_metric_labels() {
        for name in ["", "a b", "a\\\\b", &"n".repeat(65)] {
            let text = document("https://example.com", &client(name, "a"));
            assert!(error(&text).contains("client name"), "{name}");
        }
    }

    #[test]
    fn rejects_bad_key_hashes() {
        for hash in ["plaintext-key", &key::hex(&key::digest(""))] {
            let text = valid().replace(&key::hex(&key::digest("a")), hash);
            assert!(error(&text).contains("key_sha256"));
        }
    }

    #[test]
    fn rejects_zero_limits_and_timeouts() {
        for field in [
            "requests_per_minute = 60",
            "burst = 5",
            "max_concurrent = 2",
        ] {
            let zero = format!("{} = 0", field.split(' ').next().unwrap());
            assert!(error(&valid().replace(field, &zero)).contains("at least 1"));
        }
        let timeout = valid().replace("[[client]]", "idle_timeout_secs = 0\n[[client]]");
        assert!(error(&timeout).contains("timeouts"));
        assert!(error(&format!("max_body_bytes = 0\n{}", valid())).contains("max_body_bytes"));
    }

    #[test]
    fn rejects_unknown_fields() {
        assert!(error(&format!("lisen = \"x\"\n{}", valid())).contains("unknown field"));
    }
}
