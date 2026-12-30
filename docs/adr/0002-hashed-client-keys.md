# 2. Store SHA-256 hashes of client keys in the config file

## Status

Accepted

## Context

The config file lists who may call the gateway. Config files get committed, copied into tickets and baked
into images, so they should not contain anything that grants access on its own. The upstream credential is
worth money and must not be in the file at all.

## Decision

The file holds `key_sha256` for each client. `keygate keygen` creates a key from 32 bytes of operating
system randomness and prints it once next to its hash. On each request the presented key is hashed and
looked up in a map keyed by the hash. The upstream credential is read from an environment variable named in
the config.

The hash is unsalted SHA-256 on purpose. Password hashing functions such as Argon2 exist to slow down
guessing of low entropy secrets; a 256 bit random key cannot be guessed, and a slow hash on every request
would be a way to exhaust the gateway. `keygate hash-key` refuses keys shorter than 32 characters.

No constant time comparison is used. The lookup compares digests, and an attacker cannot choose the digest
of a guess, so response timing does not help them approach a valid one.

## Alternatives

- Plaintext keys in the file: simplest, and leaking the file leaks access.
- Argon2 or bcrypt per key: protects weak keys, costs CPU on every request and prevents a direct lookup.
- Signed tokens: no key list, but revocation and per-client limits need state anyway.

## Consequences

- A leaked config file does not let anyone call the gateway.
- A lost key cannot be recovered, only replaced.
- A config author can still paste the hash of a weak key produced elsewhere. The gateway cannot detect it.
- Adding or revoking a client requires a restart.
