+++
title = "Migrating to 0.11"
description = "Upgrade path from schemreg 0.10 to 0.11: token callbacks return a typed TokenError, and Glue dynamic clients gain lookup_schema."
in_search_index = false
weight = 16
[extra]
legacy = true
+++

For the complete list see the
[CHANGELOG](https://github.com/hupe1980/schemreg/blob/main/CHANGELOG.md).

## 1. Token callbacks return `Result<AccessToken, TokenError>`

`AccessToken::new` and every token callback now return a typed error. Classify
failures when you return them:

```rust,ignore
// 0.10
Err(SchemaRegError::TokenUnavailable(msg))
// 0.11
Err(TokenError::transient().with_cause(err))   // or permanent(), timeout()
```

Replace matches on `SchemaRegError::TokenUnavailable` and `TokenTimeout` with
`SchemaRegError::Token(error)`, and use `error.is_timeout()` for either deadline.
Check `is_retryable()` before `is_auth_error()`.

The client now keeps a valid token through a failed renewal, so remove your
own fallback caches and timeout margins. Set `RetryPolicy::none()` if your
application owns retries.

## 2. `DynGlueSchemaRegistryClient` gains `lookup_schema`

Direct implementors of the dynamic Glue trait must add `lookup_schema`.
Implementing `GlueSchemaRegistryClient` instead supplies the adapter
automatically.
