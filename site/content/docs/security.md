+++
title = "Schema registry authentication and TLS"
description = "Configure bearer token refresh, private CAs and mutual TLS for Confluent and Apicurio in Rust. Check credential handling and input limits."
weight = 10
+++

Use HTTPS and grant the producer only the permissions it needs.
Treat Kafka bytes, registry responses and subject names as untrusted input.

## Credentials

| Control | Behaviour |
|---|---|
| In memory | `zeroize::Zeroizing` for username, password, and bearer token — wiped on drop |
| Derived material | The intermediate `user:pass` string *and* its base64 encoding are also `Zeroizing` |
| `Debug` output | Renders `basic(***)` / `bearer(***)`; never the value |
| `tracing` events | No credential is ever a field. Events carry URL, status, attempt, delay, error text |
| In URLs | `user:pass@host` is rejected at construction, authority-scoped so `?q=a@b` still works |
| In headers | Only `Authorization` carries them; the `User-Agent` is a fixed `schemreg/{version}` string with nothing caller-derived in it |
| Over cleartext | A hard `Config` error off-loopback. See below |

### The loopback exemption

Basic/Bearer credentials over `http://` are a **hard error** for any
non-loopback host, and a warning for `localhost`, `127.0.0.0/8`, and `::1`.

Private network addresses are not exempt. Renewable providers require
HTTPS even on loopback.

`Zeroizing` wipes buffers on drop. It cannot prevent the OS from paging them to disk.

## Path traversal

Subjects must contain 1–512 bytes. The client rejects `.` and `..` path
segments before and after percent decoding, treating both slash directions
as separators. Dots within names such as `com.example.Order-value` are valid.
Apicurio also checks each group and artifact independently.

## TLS

| | |
|---|---|
| Stack | rustls with aws-lc-rs |
| Key exchange | TLS 1.3 offers X25519MLKEM768 first |
| Trust | Operating system trust store via the platform verifier |
| Private CA | `add_root_certificate` trusts it *in addition to* the OS store; `trust_only_root_certificates` trusts *only* the given roots. Setting both is a `Config` error |
| Client certificates | `identity(Identity::from_pem(..))` for mutual TLS |
| Protocol floor | TLS 1.2 (the oldest rustls implements); `require_tls13()` refuses anything older |
| Refused handshake | `SchemaRegError::Tls` is permanent. Check the certificate and trust roots. |

The default client follows up to three redirects. Token providers disable redirects.

```rust,ignore
use schemreg::{ConfluentSchemaRegistry, tls::{Certificate, Identity}};

let registry = ConfluentSchemaRegistry::builder()
    .url("https://registry.internal:8081")
    .add_root_certificate(Certificate::from_pem(&std::fs::read("ca.pem")?)?)
    .identity(Identity::from_pem(&std::fs::read("client.pem")?)?)  // cert chain + key
    .require_tls13()
    .build()?;
```

`schemreg::tls` re-exports reqwest's `Certificate` and `Identity`, so none of
this needs a direct `reqwest` dependency.

## Denial of service

| Vector | Control |
|---|---|
| Oversized response | 16 MiB, enforced from `Content-Length` **before** reading and again while streaming |
| Oversized request | 4 MiB cap on schema text, checked before the socket is touched |
| Decompression bomb | Glue ZLIB output capped at 128 MiB **during** decompression |
| Protobuf index explosion | Count capped at 512 before any `Vec::with_capacity` sized from input |
| Varint overflow | Shift-width guard; out-of-domain and negative values rejected |
| Schema-reference chain | Avro, JSON Schema **and** Protobuf dependency closures capped at 32 levels deep and 256 schemas; a visited set makes a reference **cycle** terminate instead of recursing |
| Hostile `.proto` source | `DynamicProtobufDecoder` compiles in memory with a message-nesting limit; an import is never read from disk or the network |
| Hostile CEL rule | 64 KiB of expressions per rule set, 24 nesting levels, 1 MiB per compiled regular expression (linear-time matching), 100 000 loop steps per record; compiled on its own thread |
| Unbounded cache growth | Every cache is bounded (default 1 000 entries) with FIFO eviction |
| Oversized subject | 512 bytes |
| Retry amplification | Bounded attempts, capped delay, `Retry-After` honoured, **jittered** back-off |
| Connection exhaustion | `max_concurrent_requests` on both REST builders |
| JSON Schema remote `$ref` | Only registry-supplied dependencies are available during validation |

### How are schema references resolved?

The registry client follows declared subjects and versions. A visited set
prevents repeated fetches in cycles and diamonds. JSON Schema validation
uses only supplied documents and declared dependencies. Supply the exact
URI or relative path. A matching filename in another directory is insufficient.

## Short-lived bearer tokens

Use `build_with_token_provider` on either REST builder when your identity system issues
expiring tokens. Your callback acquires the token. Pass its remaining lifetime
at the moment you construct the lease.

```rust
use schemreg::{AccessToken, ConfluentSchemaRegistry, TokenProvider};

let provider = TokenProvider::new(|| async {
    let (secret, remaining) = issue_registry_token().await?;
    AccessToken::new(secret, remaining)
});
let registry = ConfluentSchemaRegistry::builder()
    .url("https://registry.example.com")
    .build_with_token_provider(provider)?;
```

`issue_registry_token` returns `Result<(String, Duration), schemreg::TokenError>`.
For Confluent Cloud, set `logical_cluster` and optionally `identity_pool`.

### What happens if token refresh fails?

The client reuses a valid token until its original expiry. It waits up to
one second before another request can retry renewal. A slow exchange can
consume the remaining lifetime.

Concurrent requests share one refresh. The first request in the final
30 seconds or half of the lease, whichever is shorter, starts renewal.
Set `refresh_timeout` to change the ten-second deadline.

### Which token errors are retryable?

| Exchange outcome | Return |
|---|---|
| Credentials rejected, invalid token or TLS refusal | `TokenError::permanent()` |
| Connection failure, throttling or service outage | `TokenError::transient()` |
| Application deadline elapsed | `TokenError::timeout()` |

Without a usable token, timeouts and transient failures use the request
retry budget. Check `is_retryable()` before `is_auth_error()`.

Match `SchemaRegError::Token(detail)` and use `detail.is_timeout()` for
either deadline. Attach an underlying error with `.with_cause(err)`.
Only `detail.cause()` exposes it. It may contain secrets, so avoid logging it.

Provider mode requires HTTPS even on loopback, refuses static credentials
and disables redirects. A 401 or 403 is returned without replay. Prepared
codec calls do no I/O and cannot trigger refresh.

## Reporting

Report suspected vulnerabilities privately through a
[GitHub security advisory](https://github.com/hupe1980/schemreg/security/advisories/new).
The [security policy](https://github.com/hupe1980/schemreg/blob/main/SECURITY.md)
states the supported versions and the scope.
