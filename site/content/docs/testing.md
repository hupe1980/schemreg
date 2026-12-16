+++
title = "Test Kafka schema compatibility"
description = "Verify Kafka wire bytes with Confluent Python and AWS Glue Java fixtures, then check registry operations against disposable Docker services."
weight = 11
+++

This page covers how schemreg itself is verified. To test **your own**
producers and consumers offline, use the
[in-memory registry](@/docs/test-registry.md).

## Which check should I run?

Run these commands from a checkout with [just](https://just.systems/) installed.

| Question | Command | What it checks |
|---|---|---|
| Can Rust read the reference records? | `cargo test --locked --all-features --test conformance_fixtures --test glue_fixtures` | Committed fixtures, no registry needed |
| Can another language read the output? | `just conformance` | Regenerates fixtures with Docker and verifies both directions |
| Does the registry support my operation? | `just registry-matrix` | Avro registration, lookup, reads and missing subjects on [six configurations](@/docs/backends.md) |
| Does the client reject unsafe traffic? | `cargo test --locked --all-features --test tls --test security` | Local TLS handshakes, redirects, input bounds and path validation |
| Can Glue lookup trigger a write? | `cargo test --locked --features glue --test glue_lookup` | SDK requests against a local server, including access denial and throttling |
| Can malformed frames panic? | `just fuzz-smoke` | Bounded decoder fuzzing with nightly-2026-11-14 and cargo-fuzz 0.13.2 |

## What do the fixtures prove?

**Confluent.** Rust decodes and reconstructs the Python reference bytes
for schema IDs, GUIDs and Kafka headers. Tests include Protobuf message
indexes. The GUID prefix uses the reference library’s byte conversion
helper. Its default serializer writes an ID prefix.

**AWS Glue.** Java and Rust exchange empty, binary and compressible records
with and without ZLIB. The 18-byte header must match. Compressed streams
can differ, so both readers also check the original payload.

See the [conformance harness](https://github.com/hupe1980/schemreg/tree/main/conformance)
for reference versions and fixture generation. For timing and allocations,
use the [performance guide](@/docs/performance.md).
