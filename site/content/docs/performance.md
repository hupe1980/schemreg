+++
title = "Kafka codec performance and cache sizing"
description = "Avoid registry calls during Kafka serialization, size schema caches and measure Rust codec performance with reproducible benchmarks."
weight = 12
+++

## How do I avoid registry calls on the hot path?

Call `prepare` at startup. Use a synchronous `try_` method in the Kafka
callback. If `err.missing_schema_key()` returns `Some(key)`, send that ID
or GUID to a bounded worker queue. Call `decoder.prepare(key).await` on
the same decoder and retry the original record once after success.
For an encoder, `err.missing_subject()` identifies the resolved subject.
Prepare with the original topic and target.

A warm cache removes network I/O. Serialization, validation and allocation
still cost CPU.

For framing alone, `decode_wire_format` borrows the payload. Reading a
Confluent prefix takes constant time in the size of the payload.
Protobuf indexes, Glue decompression and typed decoding add separate work.

## Size the caches

- `CachedSchemaRegistry` defaults to 1,000 entries per ID or GUID cache.
  Both indexes can share one `Arc<Schema>`.
- Every codec builder takes `cache_capacity(n)`; each encoder and decoder
  bounds its own cache. Size an encoder for the number of active subjects.
- Check `stats()` under production load: a low `hit_ratio()` or growing
  `evictions` means a cache is too small. See [Observability](@/docs/observability.md).
- `warm_cache` fetches up to 16 IDs concurrently. Successful entries survive
  a partial failure.
- Use `max_concurrent_requests` to limit requests for distinct keys.
  Concurrent misses on the same key share one fetch.

## How do I benchmark schemreg?

From a checkout, on an idle host:

```sh
cargo bench --locked --all-features --bench codecs
just contention
```

`codecs` measures warm encode and decode for 64 B, 1 KiB and 64 KiB records, with
prefix and header framing, with and without JSON validation, and with CEL rules.
A read counter checks that the warm loops never contact the registry.
`contention` reports p50, p95 and p99 for 1, 4 and 16 workers sharing one encoder.

The results exclude the broker, registry latency and process startup. Compare them
only between runs on the same host and toolchain.
