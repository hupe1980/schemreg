+++
title = "Schema registry caching and invalidation"
description = "Which Kafka schema lookups are cached? Learn when schemreg fetches a writer, how to prepare a decoder by ID or GUID, and how to invalidate stale entries."
weight = 7
+++

## Which schema lookups are cached?

`CachedSchemaRegistry` caches IDs and GUIDs without a TTL. Entries stay
until eviction or invalidation. Subject lookups always reach the registry
and populate the indexes for the identifiers in the response.

| Operation | Lookup |
|---|---|
| `get_schema_by_id` | ID cache |
| `get_schema_by_guid` | GUID cache |
| `get_latest_schema` | Registry |
| `get_schema_by_version` | Registry |

```rust,ignore
use schemreg::CachedSchemaRegistry;

let cached = CachedSchemaRegistry::with_capacity(registry, 512);
```

## Does an ID lookup also cache the GUID?

Yes, if the registry returns both identifiers. The two indexes share one
`Arc<Schema>`. A Confluent GUID lookup can return a schema without a numeric
ID, so a later ID lookup may still need a request.

## How do I recover from a cold decoder?

Every decoder keeps its own cache of writer schemas. When
`err.missing_schema_key()` returns a key, call `decoder.prepare(key).await`
on the same decoder before retrying. Warming the registry alone does not
prepare a codec. See [deferred lookups](@/docs/kafka-integration.md#how-do-i-defer-a-schema-lookup).

## Guarantees

| Property | Guarantee |
|---|---|
| Bound | Default 1 000 entries per cache (`DEFAULT_CACHE_CAPACITY`; every codec builder takes `cache_capacity(n)`); the oldest **inserted** entry is evicted on overflow (FIFO) |
| Coalescing | N concurrent cold misses for one key ⇒ exactly one backend request |
| Cancellation | If the leading task is aborted, every waiter is woken with an error — never a hang |
| Errors | Propagated to every waiter, never cached, so a transient failure does not become sticky |
| Invalidation race | A fetch completing after an `invalidate()` for **that key** is discarded, not resurrected — and invalidating one key never discards another key's in-flight result |
| Deletion | `delete_subject` / `delete_version` drop what was cached under that subject, but only on success |

Reads do not change eviction order.

## How do I pre-warm the cache?

```rust,ignore
// 16 concurrent fetches, no per-batch barrier: a new fetch starts as soon as
// any earlier one finishes, so one slow schema does not stall the rest.
if let Err(e) = cached.warm_cache([1u32, 2, 3]).await {
    for (id, err) in &e.failures {
        eprintln!("warm failed for {id}: {err}");
    }
}
```

Warming attempts every ID. Inspect the failures and retry only transient errors.

## Do cached answers expire?

Schemas by ID or GUID never do, because the registry never changes them. The
one answer that changes is the latest version an encoder follows under
`UseLatestVersion` or `UseLatestWithMetadata`. It is
[looked up again](@/docs/producers.md#resolution-is-cached-per-subject) after
`latest_ttl`, one minute by default.

## How do I invalidate cached schemas?

```rust,ignore
cached.invalidate(2u32);                     // one ID
cached.invalidate_guid(guid);                // one GUID
cached.invalidate_subject("orders-value");   // everything carrying that subject
cached.clear_cache();                        // everything
```

`invalidate_subject` scans for entries carrying that subject. For entries
fetched by bare ID or GUID without a subject, invalidate the identifier directly.

## How much memory do the caches use?

At most `capacity` schemas per cache, each shared as one `Arc<Schema>`, so
memory is the entry limit times your schema size. A hit clones the `Arc` in
constant time. See [sizing the caches](@/docs/performance.md).

## How do I monitor the caches?

```rust,ignore
let stats = cached.stats();          // the ID cache
let guids = cached.guid_stats();     // the GUID cache
println!("{} of {} entries, hit ratio {:.2}", stats.entries, stats.capacity, stats.hit_ratio());
```

Every cache owner, including each codec, exposes `stats()`. See
[Observability](@/docs/observability.md) for the counters and tracing spans.
