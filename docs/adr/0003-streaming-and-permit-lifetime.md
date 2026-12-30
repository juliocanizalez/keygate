# 3. Stream both directions and tie the concurrency slot to the response body

## Status

Accepted

## Context

Responses from an LLM style upstream are often server sent events that last for a long time. Buffering them
breaks the client experience. The expensive part of a request is the whole stream, not the moment the
response headers arrive, and a client that gives up should stop costing money.

## Decision

Neither body is buffered. The request body is turned into a stream that enforces the size limit as chunks
pass. The response body is wrapped in a type that owns the concurrency permit, so the slot is released when
the server drops the body: after the last byte, on an upstream error, or when the client disconnects.
Dropping the body also drops the upstream response, which closes or resets the upstream stream. If the
client leaves before the headers arrive, the handler future is dropped with the same effect.

There is no total request timeout, because a healthy stream can be long. There are two idle timeouts built
from one setting:

- before response headers, a watchdog restarts on every request chunk. Silence from the client gives 408,
  silence from the upstream gives 504.
- after response headers, the gap between two response chunks is bounded. The connection is aborted, so the
  client can tell the response was cut short.

The HTTP client's built in read timeout is not used: in reqwest it starts when the request is sent and does
not restart while the body uploads, so a slow but healthy upload would be killed.

## Alternatives

- Releasing the slot when headers arrive: simpler, and the concurrency limit would not limit streams.
- A total timeout: would cut long completions that are working.
- Buffering the request to check its size first: easy 413, at the cost of memory and latency.

## Consequences

- A chunked upload that exceeds the limit is only rejected after part of it reached the upstream. The
  upstream sees an incomplete request. A declared `Content-Length` over the limit is rejected before any
  upstream connection.
- A client that stops reading keeps its own slot until its connection closes.
- Shutdown waits for open streams only up to `shutdown_grace_secs`.
