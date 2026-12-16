+++
title = "Migrating to 0.10"
description = "Upgrade path from schemreg 0.9 to 0.10: a cache miss names the schema key or subject to prepare."
in_search_index = false
weight = 17
[extra]
legacy = true
+++

For the complete list see the
[CHANGELOG](https://github.com/hupe1980/schemreg/blob/main/CHANGELOG.md).

## `NotCached` carries a `CacheMiss`

`SchemaRegError::NotCached` now carries a `CacheMiss` instead of a `String`.
Ask the error what to prepare instead of parsing the message:

```rust,ignore
// 0.9
Err(SchemaRegError::NotCached(msg)) => { /* parse msg */ }
// 0.10
Err(err) if err.is_not_cached() => {
    if let Some(key) = err.missing_schema_key() {
        decoder.prepare(key).await?;            // a decoder's ID or GUID
    } else if let Some(subject) = err.missing_subject() {
        tracing::warn!(subject, "prepare the encoder at startup");
    }
}
```

`is_not_cached()` and the displayed message are unchanged.
