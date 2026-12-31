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

## 🚦 Status

schemreg is pre-1.0: minor releases can break the API. The [changelog](CHANGELOG.md)
lists each break and links its migration guide.

| | Evidence |
|---|---|
| **Proven** | |
| Confluent framing: ID, GUID and header, with Protobuf indexes | Byte-identical with the official Python serializers, checked in CI |
| AWS Glue framing | Records exchanged with the Java serializer, with and without ZLIB |
| Registry operations | Avro register, lookup and read against Confluent, Karapace, Redpanda and Apicurio in Docker |
| Malformed input | Fuzzed decoders and property tests |
| **Not proven** | |
| Confluent Cloud | Authentication headers are tested against a local server only |
| AWS Glue service | The client is tested against a local server, not a live account |
| References, contracts and failover on live registries | Tested against local servers only |
| Speed compared with other crates | Not measured |

## ⚖️ When to choose schemreg

| You need | schemreg | [schema_registry_converter] 6.1 | [schema-registry-client] 0.4 |
|---|---|---|---|
| Native Apicurio v3 or AWS Glue | ✅ | — | — |
| Confluent-compatible registry | ✅ | ✅ | ✅ |
| Schema ID in a Kafka header | ✅ replaces stale headers | ✅ returns the header | ✅ |
| Protobuf without generated types | ✅ | ✅ | ✅ |
| Encode and decode inside a synchronous callback | ✅ after an async `prepare` | ✅ blocking HTTP | — |
| Bearer tokens that refresh themselves | ✅ | — | — |
| Bounded caches and response sizes | ✅ | — | — |
| Cache statistics and tracing spans | ✅ | — | — |
| Data contracts: CEL conditions | ✅ without times and decimals | Rules are not checked | ✅ |
| Data contracts: transforms, JSONata, encryption | Refused, never skipped | Rules are not checked | ✅ |

If you need field encryption or other transforms, choose schema-registry-client.
schemreg has no blocking HTTP client: inside a synchronous Kafka callback, the
`try_` methods read a prepared cache and never wait for the network.

Compared on 2026-12-31. Coming from schema_registry_converter? There is a
[migration guide](https://hupe1980.github.io/schemreg/docs/migrating-from-schema-registry-converter/).

[schema_registry_converter]: https://crates.io/crates/schema_registry_converter
[schema-registry-client]: https://crates.io/crates/schema-registry-client

## ✨ Features

Everything is opt-in. The default feature set has no HTTP client.

| Feature | Enables |
|---|---|
| *(none)* | 🔧 Core types, both wire codecs, traits, caching |
| `confluent` | 🌐 Confluent HTTP client + framing encoder, TLS via rustls on aws-lc-rs |
| `apicurio` | 🗂️ Native Apicurio Registry v3 client (`/apis/registry/v3/`) |
| `glue` | ☁️ AWS Glue lookup, registration and ZLIB compression |
| `avro` | 🪶 Avro encode / decode, with transitive schema-reference resolution and reader-schema evolution |
| `json` | 📋 JSON Schema validate / serialise, with cross-subject `$ref` resolution |
| `protobuf` | 🧬 Protobuf encode / decode, with descriptor-derived message-index paths |
| `protobuf-dynamic` | 🔎 Protobuf decode without generated types: compiles the registered `.proto` and its imports, and gives you the descriptor to encode |
| `cel` | 📜 Runs CEL conditions from data contracts in the Avro, JSON and Protobuf codecs |
| `testing` | 🧪 `testing::InMemoryRegistry` for your own tests: Confluent semantics, failure injection, call counters |

Codecs and clients combine freely: Avro with Apicurio, or Glue framing without
the AWS SDK.

## 🚀 Quick start

From a checkout, run a round trip offline, with no broker or credentials:

```sh
cargo run --locked --features avro,testing --example first_record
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

This producer only reads the registry; the default,
`SchemaResolution::AutoRegister`, writes to it. Register the Avro schema
`"string"` under `orders-value` and set `SCHEMA_REGISTRY_URL` first.

```sh
cargo add schemreg --features confluent,avro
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
    // `()`: this record has no headers.
    let bytes = encoder.try_encode(&"ready", "orders", side, ())?;
    println!("Encoded {} bytes", bytes.len());
    Ok(())
}
```

## 🔬 What goes on the wire

The **producer** chooses how a record names its schema, so `decode_wire_format`
returns a `SchemaKey`: an ID or a GUID.

| Framing | Bytes | Introduced |
|---|---|---|
| Confluent **v0** | `0x00` + 4-byte schema ID | every Confluent Platform release |
| Confluent **v1** | `0x01` + 16-byte schema GUID | Confluent Platform 8 |
| Kafka header | the same prefix in `__value_schema_id` / `__key_schema_id`; payload unframed | Confluent Platform 8 |
| Protobuf | any of the above + a ZigZag varint message-index array | — |
| AWS Glue | `0x03` + compression byte + 16-byte version UUID | — |

→ [Wire formats, byte by byte](https://hupe1980.github.io/schemreg/docs/wire-formats/)

## 🎛️ Producer configuration

| `SchemaResolution` | Registry permission | Use it when |
|---|---|---|
| `AutoRegister` *(default)* | `Subject:Write` | the application owns its schemas |
| `LookupOnly` | `Subject:Read` | **CI owns the schemas** |
| `UseLatestVersion` | `Subject:Read` | schemas evolve centrally and producers follow within a minute |
| `UseLatestWithMetadata` | `Subject:Read` | producers stay on one major version |

`Framing` selects ID or GUID, `SchemaIdPlacement` selects payload prefix or Kafka
header. Every encoder takes the record's headers and replaces or removes a stale
schema-ID header, so a forwarded record never decodes under the wrong schema.

→ [Producer configuration](https://hupe1980.github.io/schemreg/docs/producers/)

## 🧭 Registry support

| Registry | Wire format | Status |
|---|---|---|
| Confluent Schema Registry | `0x00`, `0x01`, or a Kafka header | ✅ Native client |
| Karapace | Confluent-compatible REST, v0 framing | ✅ Via `ConfluentSchemaRegistry` ¹ |
| Redpanda Schema Registry | Confluent-compatible REST, v0 framing | ✅ Via `ConfluentSchemaRegistry` ¹ |
| Apicurio Registry v3 | Confluent framing; group + artifact addressing | ✅ Native v3 client |
| Apicurio (compat mode) | Confluent framing and REST API | ✅ Via `ConfluentSchemaRegistry` |
| AWS Glue Schema Registry | `0x03` + compression + 16-byte UUID | ✅ Native SDK client |

REST clients [fail over](https://hupe1980.github.io/schemreg/docs/resilience/)
between the nodes given to `.urls([...])` and
[refresh expiring bearer tokens](https://hupe1980.github.io/schemreg/docs/security/#short-lived-bearer-tokens).

¹ See [tested registry versions and operations](https://hupe1980.github.io/schemreg/docs/backends/).

For AWS Glue, `lookup_schema` finds a version without writing. `register_schema`
can add a version even with `auto_register(false)`, which only controls the
creation of a missing schema.

→ [Choosing a backend](https://hupe1980.github.io/schemreg/docs/backends/)

## 🔗 Using it with a Kafka client

schemreg turns values into bytes and headers; your Kafka client moves them.
Resolve the subject at startup, then use the cache-only `try_` methods in a
synchronous serializer hook:

```rust,ignore
encoder.prepare("orders", EncodeTarget::Value).await?;                        // startup
let bytes = encoder.try_encode(&order, "orders", EncodeTarget::Value, headers)?; // in the hook

let record = WireRecord::from_headers(EncodeTarget::Value, value, &headers);   // consumer
let order: Order = decoder.try_decode(record)?;
```

On a cold cache, `err.missing_schema_key()` or `err.missing_subject()` says what to
`prepare` before retrying the record.

→ [Kafka integration — producing, consuming, header framing, error mapping](https://hupe1980.github.io/schemreg/docs/kafka-integration/)

## 🛡️ Data contracts

With the `cel` feature, the codecs run the CEL conditions of a Confluent data
contract. A record that breaks one fails with `is_rule_violated()`. A schema with
a rule schemreg cannot run, such as field encryption, is refused with
`is_rule_refused()` rather than written without it.

→ [Data contracts](https://hupe1980.github.io/schemreg/docs/data-contracts/)

## 🧪 Testing and observability

The `testing` feature runs your producers and consumers offline and proves that a
producer never writes:

```rust,ignore
let registry = InMemoryRegistry::builder()
    .schema("orders-value", ORDER_SCHEMA, SchemaType::Avro)
    .read_only(true)
    .build();
registry.fail_next(FailureClass::Throttled, None);   // rehearse a 429
// … run the code under test …
assert_eq!(registry.counters().writes(), 0);
```

Every cache reports `stats()` for your metrics library. Cache fills and registry
requests emit `tracing` spans.

→ [Test registry](https://hupe1980.github.io/schemreg/docs/test-registry/) ·
[Observability](https://hupe1980.github.io/schemreg/docs/observability/)

## 📖 Examples

Every example runs without a live registry, and all of them are executed in CI.

| Example | Description |
|---|---|
| [`schema_resolution`](examples/schema_resolution.rs) | 🎛️ Auto-register vs lookup-only vs latest-version, v0 vs v1 framing, header placement |
| [`schema_guid_and_headers`](examples/schema_guid_and_headers.rs) | 🆔 The three Confluent framings, byte by byte |
| [`confluent_encode_decode`](examples/confluent_encode_decode.rs) | 🌐 Encode→decode round-trip through the shared cache |
| [`protobuf_wire_format`](examples/protobuf_wire_format.rs) | 🧬 Message-index framing, with hex dumps |
| [`protobuf_roundtrip`](examples/protobuf_roundtrip.rs) | 🧬 Descriptor-derived paths and wrong-type rejection |
| [`avro_roundtrip`](examples/avro_roundtrip.rs) | 🪶 Avro encode → framing → decode, plus serde |
| [`first_record`](examples/first_record.rs) | 🚀 Offline Avro, prefix and header output, cache recovery |
| [`krafka`](examples/krafka/src/main.rs) | 🔌 A krafka `Serializer` over `prepare` + `try_encode`, writing into krafka's own headers |
| [`rdkafka`](examples/rdkafka/src/main.rs) | 🔌 rdkafka messages and headers in both directions, including forwarded headers |
| [`avro_references`](examples/avro_references.rs) | 🔗 Cross-subject references on the writer *and* reader side |
| [`json_roundtrip`](examples/json_roundtrip.rs) | 📋 JSON Schema validation on encode and decode |
| [`data_contract_rules`](examples/data_contract_rules.rs) | 📜 A CEL condition accepting, rejecting and refusing |
| [`glue_roundtrip`](examples/glue_roundtrip.rs) | ☁️ Glue framing, with and without ZLIB |
| [`apicurio_roundtrip`](examples/apicurio_roundtrip.rs) | 🗂️ Apicurio v3 group-scoped round-trip |
| [`custom_backend`](examples/custom_backend.rs) | 🔌 Implementing `SchemaRegistryClient` from scratch |

```sh
cargo run --example schema_resolution --features confluent,testing
```

## 🤝 Contributing

```sh
just ci           # local build, test and docs matrix (needs just, zola, nightly for docs)
just ci-full      # plus cargo-deny, cargo-audit, the MSRV build and the Docker conformance harness
just --list       # everything else
```

Issues and pull requests are welcome. Report vulnerabilities [privately](SECURITY.md).

## 📄 License

Licensed under either of:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or <http://www.apache.org/licenses/LICENSE-2.0>)
- MIT License ([LICENSE-MIT](LICENSE-MIT) or <http://opensource.org/licenses/MIT>)

at your option.
