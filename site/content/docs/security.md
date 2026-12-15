+++
title = "Security"
description = "Configure HTTPS, bearer token refresh, private certificate authorities and mutual TLS for Rust schema registry clients. Check request and decoder limits."
weight = 9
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

### What zeroization does not do

`Zeroizing` guarantees the buffer is wiped on drop. It cannot prevent the OS
paging it out beforehand. Mitigating that needs `mlock`, which is
platform-specific and requires privileges — out of scope for a client library.

---

## Path traversal

The percent-encoder deliberately does **not** encode `.`, because
`com.example.Order-value` is the most common real subject shape. That means a
`..` segment would survive encoding, and `DELETE /subjects/..` could be
collapsed by a proxy into `DELETE /subjects` — mass deletion instead of one
subject.

Every operation that interpolates a subject into a URL therefore validates it
first. A subject reaches a URL only after:

- non-empty
- ≤ 512 bytes
- no `.` or `..` segment under either `/` or `\`
- no `.` or `..` segment in its **percent-decoded** form

That last check is defence in depth. This crate encodes `..%2fadmin` correctly,
to the single literal segment `..%252fadmin` — but a gateway that decodes the
path twice recovers `../admin`. Screening the decoded form removes the crate
from that chain entirely.

Apicurio validates both the joined subject *and* each address component
independently, because it splits on `/` before encoding — so `../secrets` would
otherwise become `/groups/../artifacts/secrets` and escape the group boundary
that is Apicurio's whole multi-tenancy mechanism.

Every Apicurio operation routes through one `artifact_id` constructor that
performs those checks, so a route added later cannot skip them by calling
`ArtifactId::from_subject` directly.

---

## TLS

| | |
|---|---|
| Stack | rustls on **aws-lc-rs** — the provider the AWS SDK already links, so a build with every backend has exactly one. `ring`, `openssl`, `openssl-sys` and `native-tls` are banned in `deny.toml` |
| Key exchange | the hybrid post-quantum group **X25519MLKEM768** is offered first; `tests/tls.rs` asserts it is what a TLS 1.3 server negotiates |
| Trust | the **operating system's** trust store via the platform verifier, including enterprise-installed roots and the OS's revocation checks |
| Private CA | `add_root_certificate` trusts it *in addition to* the OS store; `trust_only_root_certificates` trusts *only* the given roots. Setting both is a `Config` error |
| Client certificates | `identity(Identity::from_pem(..))` for mutual TLS |
| Protocol floor | TLS 1.2 (the oldest rustls implements); `require_tls13()` refuses anything older |
| Refused handshake | `SchemaRegError::Tls` — `is_tls_error()` is true, `is_retryable()` is **false**: an untrusted certificate does not become trusted on the next attempt |
| Bypass | none. `grep -rn "danger_accept_invalid" src/` returns nothing — not even feature-gated |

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
| Schema-reference chain | Avro **and** JSON Schema dependency closures capped at 32 levels deep and 256 schemas; a visited set makes a reference **cycle** terminate instead of recursing |
| Unbounded cache growth | Every cache is bounded (default 1 000 entries) with FIFO eviction |
| Oversized subject | 512 bytes |
| Retry amplification | Bounded attempts, capped delay, `Retry-After` honoured, **jittered** back-off |
| Connection exhaustion | `max_concurrent_requests` on both REST builders |
| JSON Schema remote `$ref` | `jsonschema` is built without `resolve-http`, **and** the retriever this crate installs answers only from schemas already fetched via the registry's own `references` list — compilation cannot make outbound requests (no SSRF) |

### How are schema references resolved?

The registry client follows declared subjects and versions. A visited set
prevents repeated fetches in cycles and diamonds. JSON Schema validation
uses only supplied documents and declared dependencies. Supply the exact
URI or relative path. A matching filename in another directory is insufficient.

## Reporting

Open a private security advisory on the GitHub repository. Please do not file a
public issue for anything that looks exploitable.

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

Here `issue_registry_token` is application code returning the raw token and a
`std::time::Duration`. For Confluent Cloud, set `logical_cluster` and optionally
`identity_pool` on the provider. The client sends only those typed routing fields.

Refresh starts on the first request within 30 seconds of expiry, or halfway
through a shorter lease. Concurrent callers share the refresh. The default
deadline is ten seconds. Configure it with `refresh_timeout`. Failures are
redacted, have no HTTP status and satisfy `is_auth_error()`. A cancelled
leader wakes waiters. A later request can start a fresh attempt.

Provider mode requires HTTPS even on loopback, refuses static credentials
and disables redirects. A 401 or 403 is returned without replay. Prepared
codec calls do no I/O and cannot trigger refresh.
