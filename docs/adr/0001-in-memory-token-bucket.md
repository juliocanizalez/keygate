# 1. Keep rate limit state in memory, not in Redis

## Status

Accepted

## Context

Each client has a requests-per-minute budget with a burst and a cap on concurrent requests. The state has
to be checked on every request. The gateway is meant to run as a single process in front of one upstream.

## Decision

Each client owns a token bucket behind a mutex and a Tokio semaphore. The bucket is measured in time: a
token is `60s / requests_per_minute`, so refill is plain integer arithmetic on `Duration` with no floating
point, and the wait reported in `Retry-After` falls out of the same numbers. The current time is passed in,
which lets the tests move the clock without sleeping.

A request takes a concurrency slot first and a token second. A request refused for concurrency therefore
does not spend budget, and a request refused for rate releases its slot immediately.

## Alternatives

- Redis with a Lua script: limits would hold across replicas and survive restarts, at the price of a network
  round trip per request, another service to run, and a policy for what to do when it is down.
- A sliding window log: exact, but memory grows with the request rate and it has no natural burst setting.
- A rate limiting crate such as `governor`: well tested, but the logic needed here is about twenty lines.

## Consequences

- No external dependency and no added latency from a round trip.
- Running N replicas allows roughly N times each limit. Running replicas is the point to move to a shared
  store.
- A restart refills every bucket.
