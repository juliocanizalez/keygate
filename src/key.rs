use std::fmt::Write;

use sha2::{Digest, Sha256};

pub const MIN_KEY_LENGTH: usize = 32;

pub fn digest(key: &str) -> [u8; 32] {
    Sha256::digest(key.as_bytes()).into()
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut out, byte| {
        let _ = write!(out, "{byte:02x}");
        out
    })
}

pub fn parse_digest(text: &str) -> Option<[u8; 32]> {
    if text.len() != 64 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut digest = [0; 32];
    for (index, byte) in digest.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[index * 2..index * 2 + 2], 16).ok()?;
    }
    Some(digest)
}

pub fn generate() -> Result<String, getrandom::Error> {
    let mut secret = [0; 32];
    getrandom::fill(&mut secret)?;
    Ok(format!("kg_{}", hex(&secret)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hashes_a_key_with_sha256() {
        assert_eq!(
            hex(&digest("abc")),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn generates_distinct_keys_of_usable_length() {
        let first = generate().unwrap();
        assert_ne!(first, generate().unwrap());
        assert!(first.starts_with("kg_") && first.len() >= MIN_KEY_LENGTH);
    }

    #[test]
    fn parses_only_64_hex_characters() {
        assert_eq!(parse_digest(&hex(&digest("abc"))), Some(digest("abc")));
        assert_eq!(parse_digest(""), None);
        assert_eq!(parse_digest("ab"), None);
        assert_eq!(parse_digest(&"g".repeat(64)), None);
        assert_eq!(parse_digest(&"+1".repeat(32)), None);
        assert_eq!(parse_digest(&"é".repeat(32)), None);
    }
}
