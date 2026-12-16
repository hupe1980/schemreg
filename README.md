# 🗂️ schemreg

[![Crates.io](https://img.shields.io/crates/v/schemreg.svg)](https://crates.io/crates/schemreg)
[![docs.rs](https://docs.rs/schemreg/badge.svg)](https://docs.rs/schemreg)
[![CI](https://github.com/hupe1980/schemreg/actions/workflows/ci.yml/badge.svg)](https://github.com/hupe1980/schemreg/actions/workflows/ci.yml)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#-license)
[![MSRV: 1.94.1](https://img.shields.io/badge/MSRV-1.94.1-blue.svg)](https://releases.rs/docs/1.94.1/)

**schemreg is an async Rust schema registry client for Kafka.** Encode and
decode Avro, JSON Schema and Protobuf records with Confluent or Apicurio.
Look up AWS Glue schema versions and frame Kafka records by UUID.

[Quick start](https://hupe1980.github.io/schemreg/docs/quickstart/) ·
[API reference](https://docs.rs/schemreg) · [Changelog](CHANGELOG.md)

## ✨ Features

Everything is opt-in; the default feature set pulls in no transport stack at all.

| Feature | Enables |
|---|---|
| *(none)* | 🔧 Core types, both wire codecs, traits, caching |
| `confluent` | 🌐 Confluent HTTP client + framing encoder, TLS via rustls on aws-lc-rs |
| `apicurio` | 🗂️ Native Apicurio Registry v3 client (`/apis/registry/v3/`) |
| `glue` | ☁️ AWS Glue lookup, registration and ZLIB compression |
| `avro` | 🪶 Avro encode / decode, with transitive schema-reference resolution and reader-schema evolution |
| `json` | 📋 JSON Schema validate / serialise, with cross-subject `$ref` resolution |
| `protobuf` | 🧬 Protobuf encode / decode, with descriptor-derived message-index paths |
| `testing` | 🧪 `testing::InMemoryRegistry` for your own tests: Confluent semantics, failure injection, call counters |

The codecs are independent of the transport features — pair the Avro codec with
an Apicurio client, or use the Glue framing with no AWS SDK at all.

## Your first record

From a checkout, run this offline example. It uses a pre-registered Avro order in memory.

```sh
cargo run --locked --features avro --example first_record
```

The example uses schema ID 42 for both prefix and header framing. It recovers
from cold encoder and decoder caches without registering a schema. No broker
or credentials needed.

**Choose permissions first.** The default producer can register schemas.
For read-only access, use `SchemaResolution::LookupOnly` with Confluent or
Apicurio and [`lookup_schema`](#read-only-aws-glue-producers) with AWS Glue.
Call `prepare` during startup to catch a missing registration before sending.

## 🚀 Quick start

```sh
cargo add schemreg --features confluent,avro
```

The wire codecs need nothing but the core crate:

```rust
use schemreg::{SchemaId, decode_wire_format, encode_wire_format};

// Producer: frame a payload you have already serialised.
let framed = encode_wire_format(42u32, b"serialised-avro-bytes");
assert_eq!(&framed[..5], &[0x00, 0, 0, 0, 42]);

// Consumer: recover the identifier and the payload, with no copy.
let (key, payload) = decode_wire_format(&framed)?;
assert_eq!(key.as_id(), Some(SchemaId::new(42)));
assert_eq!(payload, b"serialised-avro-bytes");
# Ok::<(), schemreg::SchemaRegError>(())
```

Register the Avro schema `"string"` under `orders-value` first. Set
`SCHEMA_REGISTRY_URL` to your registry endpoint. This producer only reads
the registration. Add Tokio for the async entry point.

```sh
cargo add tokio --features macros,rt-multi-thread
```

```rust,no_run
use schemreg::{
    AvroSchemaEncoder, ConfluentSchemaRegistryBuilder,
    EncodeTarget, SchemaResolution,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let registry = ConfluentSchemaRegistryBuilder::from_env()?.build()?;
    let encoder = AvroSchemaEncoder::builder()
        .registry(registry)
        .schema(r#""string""#)
        .resolution(SchemaResolution::LookupOnly)
        .build()?;

    let side = EncodeTarget::Value;
    encoder.prepare("orders", side).await?;
    // `()`: a record without headers. Pass the record's header list
    // instead, and the encoder keeps its schema-id header consistent.
    let bytes = encoder.try_encode(&"ready", "orders", side, ())?;
    println!("Encoded {} bytes", bytes.len());
    Ok(())
}
```

## 🔬 What goes on the wire

A Kafka record names its schema in whichever way its **producer** chose. A
consumer cannot know in advance, so `decode_wire_format` returns a `SchemaKey`
rather than committing to either — hand it to `get_schema_by_key` and the right
lookup happens.

| Framing | Bytes | Introduced |
|---|---|---|
| Confluent **v0** | `0x00` + 4-byte schema ID | every Confluent Platform release |
| Confluent **v1** | `0x01` + 16-byte schema GUID | Confluent Platform 8 |
| Kafka header | the same prefix in `__value_schema_id` / `__key_schema_id`; payload unframed — read header-first | Confluent Platform 8 |
| Protobuf | any of the above + a ZigZag varint message-index array | — |
| AWS Glue | `0x03` + compression byte + 16-byte version UUID | — |

```rust
use schemreg::{SchemaGuid, decode_wire_format, encode_wire_format};

let guid: SchemaGuid = "550e8400-e29b-41d4-a716-446655440000".parse()?;
let framed = encode_wire_format(guid, b"payload");
assert_eq!(framed[0], 0x01);

let (key, _) = decode_wire_format(&framed)?;
assert_eq!(key.as_guid(), Some(guid));
assert_eq!(key.as_id(), None);   // a GUID frame names no numeric ID
# Ok::<(), schemreg::SchemaRegError>(())
```

→ [Wire formats, byte by byte](https://hupe1980.github.io/schemreg/docs/wire-formats/)

## 🎛️ Producer configuration

Three builder settings decide what a producer does before it writes a byte, on
every encoder.

| `SchemaResolution` | Registry permission | Use it when |
|---|---|---|
| `AutoRegister` *(default)* | `Subject:Write` | the application owns its schemas |
| `LookupOnly` | `Subject:Read` | **CI owns the schemas** |
| `UseLatestVersion` | `Subject:Read` | schemas evolve centrally and producers follow |
| `UseLatestWithMetadata` | `Subject:Read` | producers stay on one major version (`.latest_metadata("major", "2")`) |

| `Framing` | Prefix | Requires |
|---|---|---|
| `SchemaId` *(default)* | `0x00` + 4 bytes | anything Confluent-compatible |
| `SchemaGuid` | `0x01` + 16 bytes | Confluent Platform 8+ |

With `UseLatestVersion`, Avro resolves into the selected writer schema.
Validated JSON must satisfy both contracts. Protobuf requires identical
source text and no registry references. For independently managed Protobuf
schemas, prefer exact lookup. Opaque bytes stay the caller's responsibility.

| `SchemaIdPlacement` | Identifier travels in | Requires |
|---|---|---|
| `Prefix` *(default)* | the payload prefix | any consumer |
| `Header` | `__value_schema_id` / `__key_schema_id`; payload unframed | Confluent Platform 8+ consumers |

Every encoder takes the record's headers as its last argument and owns the
schema-id header of its side: header placement replaces it, prefix placement
removes it. A pipeline that forwards an inbound record's headers can never
ship a stale `__value_schema_id` — which a header-first consumer would
otherwise use to decode the new bytes under the old schema.

→ [Producer configuration](https://hupe1980.github.io/schemreg/docs/producers/)

## Renewable bearer tokens

Use `build_with_token_provider` over HTTPS with Confluent or Apicurio.
Concurrent calls share one refresh. If renewal fails, the client reuses
the current token until its original expiry.

Return `TokenError::permanent()` for rejected credentials, `transient()`
for a temporary outage or `timeout()` for a deadline. Check `is_retryable()`
before `is_auth_error()`. See the [callback example](https://hupe1980.github.io/schemreg/docs/security/#short-lived-bearer-tokens).

## 🧭 Registry support

| Registry | Wire format | Status |
|---|---|---|
| Confluent Schema Registry | `0x00`, `0x01`, or a Kafka header | ✅ Native client |
| Karapace | Confluent-compatible REST, v0 framing | ✅ Via `ConfluentSchemaRegistry` ¹ |
| Redpanda Schema Registry | Confluent-compatible REST, v0 framing | ✅ Via `ConfluentSchemaRegistry` ¹ |
| Apicurio Registry v3 | Confluent framing; group + artifact addressing | ✅ Native v3 client |
| Apicurio (compat mode) | Confluent framing and REST API | ✅ Via `ConfluentSchemaRegistry` |
| AWS Glue Schema Registry | `0x03` + compression + 16-byte UUID | ✅ Native SDK client |

¹ See [tested registry versions and operations](https://hupe1980.github.io/schemreg/docs/backends/).

### Read-only AWS Glue producers

Use `lookup_schema` when another process owns registration. A confirmed
miss returns `None`. Permission errors and unusable versions return `Err`.

```rust,no_run
use schemreg::{GlueDataFormat, GlueSchemaRegistryClient, GlueSchemaVersionId};

async fn order_id(registry: &impl GlueSchemaRegistryClient)
    -> schemreg::Result<Option<GlueSchemaVersionId>>
{
    registry.lookup_schema("orders", r#""long""#, GlueDataFormat::Avro).await
}
```

Calling `register_schema` can add a version even with `auto_register(false)`.
That flag controls creation of a missing schema.

→ [Choosing a backend](https://hupe1980.github.io/schemreg/docs/backends/)

## 🔗 Using it with a Kafka client

Your Kafka client sends and receives bytes and headers. Hand the encoder the
outgoing record's header list; to decode, pass the matching key or value and
its headers to `WireRecord::from_headers`. Handle a null value as a tombstone
before decoding.

Inside a synchronous serializer hook, resolve the subject once at startup and
frame with the cache-only `try_` methods — no registry round-trip per record:

```rust,ignore
encoder.prepare("orders", EncodeTarget::Value).await?;                        // startup
let bytes = encoder.try_encode(&order, "orders", EncodeTarget::Value, headers)?; // in the hook

let record = WireRecord::from_headers(EncodeTarget::Value, value, &headers);   // consumer
let order: Order = decoder.try_decode(record)?;
```

On a cold decode, get the ID or GUID with `err.missing_schema_key()`. Call
`decoder.prepare(key).await` outside the hook. Retry the original record
after success. For a cold encoder, `err.missing_subject()` names the subject.

→ [Kafka integration — producing, consuming, header framing, error mapping](https://hupe1980.github.io/schemreg/docs/kafka-integration/)

## 🛡️ Data contracts

schemreg reads Confluent data-contract metadata and rules but does not execute
rules. A producer or consumer whose schema carries rules that would apply
fails with `is_rule_refused()` instead of skipping an encryption or validation
step every other client performs. Migration rules and disabled rules never
refuse. Opt out per codec with `.rule_policy(RulePolicy::Ignore)`.

→ [Data contracts](https://hupe1980.github.io/schemreg/docs/data-contracts/)

## 🧪 Testing and observability

Enable `testing` in your dev-dependencies to run producers and consumers
offline against the same encoders and decoders, and to prove a producer never
writes:

```rust,ignore
let registry = InMemoryRegistry::builder()
    .schema("orders-value", ORDER_SCHEMA, SchemaType::Avro)
    .read_only(true)
    .build();
registry.fail_next(FailureClass::Throttled, None);   // rehearse a 429
// … run the code under test …
assert_eq!(registry.counters().writes(), 0);
```

Every cache reports `stats()` (hits, misses, coalesced fills, evictions) for
your metrics library. Cache fills and registry requests emit `tracing` spans;
cache hits emit nothing.

→ [Test registry](https://hupe1980.github.io/schemreg/docs/test-registry/) ·
[Observability](https://hupe1980.github.io/schemreg/docs/observability/)

## 📖 Examples

Every example runs against an in-memory stub — no live registry needed — and all
of them are executed in CI.

| Example | Description |
|---|---|
| [`schema_resolution`](examples/schema_resolution.rs) | 🎛️ Auto-register vs lookup-only vs latest-version, v0 vs v1 framing, header placement |
| [`schema_guid_and_headers`](examples/schema_guid_and_headers.rs) | 🆔 The three Confluent framings, byte by byte |
| [`confluent_encode_decode`](examples/confluent_encode_decode.rs) | 🌐 Encode→decode round-trip against a stub registry |
| [`protobuf_wire_format`](examples/protobuf_wire_format.rs) | 🧬 Message-index framing, with hex dumps |
| [`protobuf_roundtrip`](examples/protobuf_roundtrip.rs) | 🧬 Descriptor-derived paths and wrong-type rejection |
| [`avro_roundtrip`](examples/avro_roundtrip.rs) | 🪶 Avro encode → framing → decode, plus serde |
| [`first_record`](examples/first_record.rs) | Offline Avro, prefix and header output, cache recovery |
| [`krafka`](examples/krafka/src/main.rs) | 🔌 A krafka `Serializer` over `prepare` + `try_encode`, writing into krafka's own headers |
| [`avro_references`](examples/avro_references.rs) | 🔗 Cross-subject references on the writer *and* reader side |
| [`json_roundtrip`](examples/json_roundtrip.rs) | 📋 JSON Schema validation on encode and decode |
| [`glue_roundtrip`](examples/glue_roundtrip.rs) | ☁️ Glue framing, with and without ZLIB |
| [`apicurio_roundtrip`](examples/apicurio_roundtrip.rs) | 🗂️ Apicurio v3 group-scoped round-trip |
| [`custom_backend`](examples/custom_backend.rs) | 🔌 Implementing `SchemaRegistryClient` from scratch |

```sh
cargo run --example schema_resolution --features confluent
```

## 🤝 Contributing

```sh
just ci           # local build, test and docs matrix (needs just, zola, nightly for docs)
just ci-full      # plus cargo-deny, cargo-audit, the MSRV build and the Docker conformance harness
just registry-matrix  # six disposable registry modes (Docker)
just fuzz-smoke       # bounded decoder run (nightly and cargo-fuzz 0.13.2)
just contention       # prepared JSON encode latency by worker count
just site-serve   # the documentation site, at http://127.0.0.1:1111
```

`.github/workflows/ci.yml` calls the same recipes. See the [API contract
review](https://github.com/hupe1980/schemreg/blob/main/conformance/downstream/README.md) for the downstream compatibility checks.

Issues and pull requests are welcome. The
[testing strategy](https://hupe1980.github.io/schemreg/docs/testing/) explains
what each layer is for, and where a new test belongs.

## 📄 License

Licensed under either of:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or <http://www.apache.org/licenses/LICENSE-2.0>)
- MIT License ([LICENSE-MIT](LICENSE-MIT) or <http://opensource.org/licenses/MIT>)

at your option.
