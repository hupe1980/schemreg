+++
title = "Schema registry retries and error handling"
description = "Handle timeouts, throttling and credential failures in Rust with RetryPolicy and is_retryable() for Confluent, Apicurio and AWS Glue."
weight = 9
+++

Confluent and Apicurio clients retry transient HTTP failures. Check
`is_retryable()` before adding another attempt at the application level.

## Which registry errors are retried?

Transport failures, HTTP 429 and 5xx, and transient token failures are retried with jittered back-off. A refused TLS handshake and every other error return at once.

| Scenario | Behaviour |
|---|---|
| HTTP 429 | Retried; `Retry-After` honoured |
| HTTP 5xx | Retried; `Retry-After` honoured, else exponential back-off |
| Registry `5xxxx` error codes | Classified as retryable by `is_retryable()` |
| Transport errors | Retried (connection reset, timeout, DNS) |
| Refused TLS handshake | **Never** retried — an untrusted certificate stays untrusted |
| Token deadline or transient exchange failure | Retried within the request budget if no valid lease remains |
| Other 4xx, rejected credentials, invalid or incompatible schema, a response over the size cap | **Never** retried |

```rust,ignore
use std::time::Duration;
use schemreg::{ConfluentSchemaRegistry, RetryPolicy};

let registry = ConfluentSchemaRegistry::builder()
    .url("https://registry.example.com")
    .retry_policy(RetryPolicy::new().max_retries(5).base_backoff(Duration::from_millis(50)))
    .max_concurrent_requests(32)
    .connect_timeout(Duration::from_secs(3))
    .request_timeout(Duration::from_secs(30))
    .build()?;
```

Defaults: 3 retries, 100 ms base, doubling, capped at 60 s. Use
`RetryPolicy::none()` when the calling layer already retries, so the two do not
multiply.

## Can the client fail over to another registry node?

Yes. Give either REST builder every address of the same registry:

```rust,ignore
let registry = ConfluentSchemaRegistry::builder()
    .urls(["https://registry-a.example.com", "https://registry-b.example.com"])
    .build()?;
```

`from_env()` accepts the same as a comma-separated list, as in the Confluent
clients.

- A transport failure or a 5xx moves the request to the next endpoint at once.
  The back-off starts only when all of them have failed, so each attempt of the
  retry budget tries every endpoint.
- HTTP 429 and other 4xx answers come from a working registry and never cause a
  switch.
- The endpoint that last answered is used first from then on. Requests are not
  spread across the list.
- With more than one endpoint, connecting is limited to 5 seconds unless you
  set `connect_timeout`.
- Every endpoint must pass the same HTTPS and credential checks, because each
  can receive your credentials.

List only nodes that share one schema store. Two independent registries assign
the same ID to different schemas.

## Jitter

Back-off uses **equal jitter** — `delay/2 + random(0, delay/2)`.

Jitter spreads retries across clients recovering from the same outage.

## `Retry-After`

Both forms of RFC 9110 §10.2.3 are understood: delta-seconds
(`Retry-After: 120`) and the IMF-fixdate HTTP-date form.

The client honours the server delay up to `max_backoff`, without jitter.
Unsupported date formats fall back to the retry policy.

## How do I classify registry errors?

Check `is_retryable()` before `is_auth_error()`. A transient token
exchange failure satisfies both predicates. A rejected credential is permanent.

```rust,ignore
match registry.get_schema_by_id(id).await {
    Ok(schema) => { /* … */ }
    Err(e) if e.is_not_found()  => { /* permanent: the schema does not exist */ }
    Err(e) if e.is_retryable()  => { /* transient: back off and try again */ }
    Err(e) if e.is_auth_error() => { /* permanent: rotate credentials */ }
    Err(e) => return Err(e),
}
```

| Predicate | True for |
|---|---|
| `is_not_found` | Error codes 40401/40402/40403, **and** a bare HTTP 404 from a proxy or a registry without the route |
| `is_incompatible` | 40901, or Apicurio's `RuleViolationException` for a compatibility rule — well-formed, but the subject's policy forbids the change |
| `is_invalid_schema` | 42201, 42209 — malformed, or over the registry's size limit |
| `is_auth_error` | HTTP 401 or 403, token provider failure or refresh timeout |
| `is_tls_error` | The TLS handshake was refused: unknown CA, no shared version, rejected client certificate |
| `is_retryable` | Token deadlines, transient exchange failures, transport (excluding TLS refusals), HTTP 429 and 5xx whatever the JSON body says, and the registry's `5xxxx` range |
| `is_not_cached` | A synchronous `try_` method found its subject or schema cold — call `prepare` first |
| `is_not_supported` | The backend does not implement that operation |

## Redirects and bounds

REST clients follow up to three redirects. Renewable token providers
disable redirects. A 401 or 403 ends the request without replay.

Request bodies are capped at 4 MiB and responses at 16 MiB, the latter enforced
from `Content-Length` *before* reading and again while streaming. See
[Security](@/docs/security.md) for the full list of bounds.

## How do I check registry health?

Every client exposes a lightweight probe for readiness endpoints and startup
preflight:

```rust,ignore
registry.health_check().await?;
```

It uses the cheapest call that exercises connectivity, credentials, and
authorisation on each backend: `GET /subjects?limit=1` on Confluent,
`GET /search/artifacts?limit=1` on Apicurio, and `GetRegistry` on AWS Glue.
