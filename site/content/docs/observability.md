+++
title = "Schema registry cache metrics and tracing"
description = "Read schemreg's cache hits, misses and evictions with stats(), export them to any metrics library, and trace cache fills and registry requests."
weight = 11
+++

schemreg depends on no metrics library. Every bounded cache counts what it
does, and you poll those counters into whatever you already use. The slow
paths emit `tracing` spans. The warm path, a cache hit, emits nothing and costs
one relaxed atomic increment.

## Which caches can I measure?

| Owner | Call | Counts |
|---|---|---|
| `CachedSchemaRegistry` | `stats()`, `guid_stats()` | Writer schemas by ID and by GUID |
| `CachedGlueSchemaRegistry` | `stats()` | Glue schema versions |
| Every encoder | `stats()` | Resolved subjects |
| `AvroSchemaDecoder` | `stats()` | Parsed writer schemas |
| `JsonSchemaDecoder` | `stats()` | Checked writer schemas and their validators |
| `ProtobufSchemaDecoder` | `stats()` | Checked writer schemas |
| `DynamicProtobufDecoder` | `stats()` | Compiled writer schemas |

Each call returns a [`CacheStats`] snapshot:

| Field | Meaning |
|---|---|
| `hits` | Lookups answered from the cache |
| `misses` | Lookups that started a fill, one backend round trip each |
| `coalesced` | Lookups that joined another caller's fill |
| `evictions` | Entries dropped because the cache was full |
| `invalidations` | Entries removed by `invalidate`, `invalidate_subject` or `clear` |
| `sync_misses` | `try_*` calls that found nothing cached and returned `NotCached` |
| `fill_errors` | Fills that failed or were cancelled; errors are never cached |
| `entries`, `capacity` | Current size and configured bound |

The counters are monotonic. Take two snapshots and subtract for a rate.
`hit_ratio()` returns hits over all answered lookups.

[`CacheStats`]: https://docs.rs/schemreg/latest/schemreg/stats/struct.CacheStats.html

## Export the counters

```rust,ignore
use std::time::Duration;

tokio::spawn(async move {
    let mut tick = tokio::time::interval(Duration::from_secs(15));
    loop {
        tick.tick().await;
        let s = registry.stats();
        metrics::gauge!("schemreg_cache_entries", "cache" => "registry.id").set(s.entries as f64);
        metrics::counter!("schemreg_cache_misses_total", "cache" => "registry.id").absolute(s.misses);
        metrics::counter!("schemreg_cache_evictions_total", "cache" => "registry.id").absolute(s.evictions);
    }
});
```

## What do the numbers tell me?

| Symptom | Likely cause | Action |
|---|---|---|
| `evictions` keeps growing | Capacity below the working set | Raise `cache_capacity` |
| `misses` grows after warm-up | Invalidation, eviction, or many new IDs | Check `invalidations` and `evictions` |
| `sync_misses` above zero | A synchronous hook ran before `prepare` | Prepare the subject or key at startup |
| `fill_errors` grows | Registry unavailable or refusing | Check the `schemreg.registry.request` spans |
| `coalesced` high during a deploy | Many tasks hit the same cold key | Expected: they shared one fetch |

## Tracing spans

All spans are at `DEBUG`, so they cost nothing unless a subscriber enables them.

| Span or event | Fields | When |
|---|---|---|
| `schemreg.prepare` | `schemreg.codec`, `schemreg.target` | An encoder resolves a subject, or a decoder prepares a key |
| `schemreg.cache.fill` | `schemreg.cache`, `schemreg.outcome` | A cache miss fetches from the backend |
| `schemreg.registry.request` | `http.request.method`, `schemreg.attempt`, `http.response.status_code`, `schemreg.outcome` | One logical registry call, retries included |
| `schemreg.retry` (`WARN` event) | `status` or `error`, `attempt`, `delay_ms` | Before each retry |
| `schemreg.failover` (`WARN` event) | `endpoint` | A request moves to the next endpoint |

`schemreg.outcome` is `ok`, `retryable_error` or `permanent_error`. The
`schemreg.cache` field names the cache: `registry.id`, `registry.guid`,
`token`, `glue.schema`, `avro.encoder.subject`, `avro.decoder.schema`,
`json.encoder.subject`, `json.decoder.validator`, `protobuf.encoder.subject`,
`protobuf.decoder.schema`, `protobuf.dynamic.schema` or
`confluent.encoder.subject`.

Spans and events carry no schema text, payloads or credentials. Subjects
appear in the `DEBUG` cache-miss event, as the cache key, and URLs in retry
warnings. Both are escaped, so a hostile subject cannot forge log lines.

To see fills and requests in development:

```sh
RUST_LOG=schemreg=debug cargo run
```

With `tracing-opentelemetry`, the spans become child spans of your producer's
or consumer's trace, so a slow first record shows where its time went.
