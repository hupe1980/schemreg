+++
title = "Kafka codec performance and cache sizing"
description = "Avoid registry calls during Kafka serialization, size schema caches and measure Rust codec performance with reproducible benchmarks."
weight = 10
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

## Measure the complete record

```sh
cargo bench --locked --features avro,json,protobuf --bench codecs
```

This suite uses an offline lookup-only registry, prebuilt inputs and a warm
subject. Compare prefix and header production, asynchronous encode, and
prepared decode for a 64 B, 1 KiB or 64 KiB string field. JSON runs with
validation enabled and disabled. A read counter checks that the measured
warm loops never contact the registry. Throughput is in records per second.
Compare the same workload, compiler and host. These timings exclude the broker,
registry latency and process startup. The separate 1 KiB preparation cells
invalidate the subject on every iteration and include one offline lookup. Criterion estimates are not per-record p99s.

## Contention and allocations

Run `just contention` on an idle host. Each of 1, 4 and 16 workers samples
4,096 prepared JSON encodes of one shared 1 KiB string after a start barrier.
The CSV reports per-call p50, p95 and p99 including timing overhead, validation,
allocation and buffer drop. Compare the same CPU allocation across revisions.
The test also checks that the shared encoder performed exactly one lookup.

For allocations, build with `cargo bench --locked --features avro,json,protobuf
--bench contention --no-run` and pass the reported executable to Heaptrack
on Linux or Instruments Allocations on macOS. Filter stacks to the encoder
to separate runtime setup from record allocations. Compare allocation counts
and bytes independently of timings. Profiled wall time includes instrumentation.

## Compare benchmark results

Alternate the two checkouts on the same idle host. Keep the toolchain,
features, benchmark code and CPU settings fixed. Save the raw Criterion
directories under one target directory. For example, run the following for
the first control and repeat with candidate1, control2, candidate2, control3
and candidate3 as baseline names.

```sh
cargo bench --locked --features avro,json,protobuf --bench codecs -- \
  'codec/1024/json/prepared' --save-baseline control1
python3 conformance/compare_benchmarks.py target/criterion/codec_1024/json_prepared control candidate
```

Record the two revisions, lockfile digests, compiler and host with the raw
captures. The script flags a review when all three candidate medians are at
least 20% slower. Missing data fails the comparison. This local review
threshold is independent of CI smoke checks.
