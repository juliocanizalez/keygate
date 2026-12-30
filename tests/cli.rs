use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use keygate::key;

struct Reaped(Child);

impl Drop for Reaped {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn keygate() -> Command {
    Command::new(env!("CARGO_BIN_EXE_keygate"))
}

fn hash_key(input: &str) -> Output {
    let mut child = keygate()
        .arg("hash-key")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    child.wait_with_output().unwrap()
}

fn config_file(name: &str, extra: &str) -> PathBuf {
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name);
    let hash = key::hex(&key::digest("kg_cli_test_key_000000000000000000"));
    std::fs::write(
        &path,
        format!(
            "listen = \"127.0.0.1:0\"\nmetrics_listen = \"127.0.0.1:0\"\n{extra}\n[upstream]\nurl = \"http://127.0.0.1:1\"\ncredential_env = \"KEYGATE_TEST_SECRET\"\n[[client]]\nname = \"cli\"\nkey_sha256 = \"{hash}\"\nrequests_per_minute = 1\nburst = 1\nmax_concurrent = 1\n"
        ),
    )
    .unwrap();
    path
}

#[test]
fn prints_a_new_key_with_the_hash_that_matches_it() {
    let output = keygate().arg("keygen").output().unwrap();
    let text = String::from_utf8(output.stdout).unwrap();
    let mut lines = text.lines();
    let generated = lines.next().unwrap().strip_prefix("key: ").unwrap();
    let expected = format!("key_sha256 = \"{}\"", key::hex(&key::digest(generated)));
    assert_eq!(lines.next().unwrap(), expected);

    let hashed = hash_key(&format!("{generated}\n"));
    assert_eq!(
        String::from_utf8(hashed.stdout).unwrap().trim(),
        key::hex(&key::digest(generated))
    );
}

#[test]
fn refuses_to_hash_an_empty_or_short_key() {
    for input in ["", "\n", "password123\n"] {
        let output = hash_key(input);
        assert_eq!(output.status.code(), Some(1), "{input:?}");
        assert!(output.stdout.is_empty());
    }
}

#[test]
fn exits_with_usage_on_an_unknown_command() {
    let output = keygate().arg("frobnicate").output().unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("usage:"));
}

#[test]
fn fails_at_startup_on_an_invalid_config_without_printing_the_secret() {
    let path = config_file("invalid.toml", "max_body_bytes = 0");
    let output = keygate()
        .args(["serve", "--config"])
        .arg(path)
        .env("KEYGATE_TEST_SECRET", "do-not-print")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    let printed = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(printed.contains("max_body_bytes"));
    assert!(!printed.contains("do-not-print"));
}

#[cfg(unix)]
#[test]
fn stops_cleanly_on_sigterm() {
    let path = config_file("valid.toml", "");
    let mut gateway = Reaped(
        keygate()
            .args(["serve", "--config"])
            .arg(path)
            .env("KEYGATE_TEST_SECRET", "do-not-print")
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut logs = BufReader::new(gateway.0.stdout.take().unwrap()).lines();
    let first = logs.next().unwrap().unwrap();
    assert!(first.contains("\"event\":\"listening\""), "{first}");
    assert!(!first.contains("do-not-print"));

    let signalled = Command::new("sh")
        .args(["-c", &format!("kill -TERM {}", gateway.0.id())])
        .status()
        .unwrap();
    assert!(signalled.success());
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = gateway.0.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < deadline, "gateway ignored SIGTERM");
        std::thread::sleep(Duration::from_millis(20));
    };
    assert!(status.success());
    let rest: Vec<String> = logs.map(Result::unwrap).collect();
    assert!(
        rest.iter()
            .any(|line| line.contains("\"event\":\"stopped\""))
    );
}
