+++
title = "Encode your first Kafka record in Rust"
description = "Install schemreg, frame a Kafka record with its schema ID, and decode it again — with a Confluent Schema Registry, AWS Glue, or no registry at all."
weight = 1
+++

## Your first record

From a checkout, run this offline example. It uses a pre-registered Avro order in memory.

```sh
cargo run --locked --features avro,testing --example first_record
```

It frames one record with a payload prefix and one with a Kafka header, and
recovers from cold caches. It needs no broker or credentials.

**Choose permissions first.** The default producer can register schemas.
Use `SchemaResolution::LookupOnly` when another team owns registration.
Call `prepare` during startup to catch a missing registration before sending.

## Install

Everything is opt-in. Pick the registry client and the codec you need.

```sh
cargo add schemreg --features confluent,avro
```

| Feature | Adds |
|---|---|
| *(none)* | Core types, both wire codecs, traits, caching |
| `confluent` | Confluent Schema Registry HTTP client + framing encoder (TLS: rustls on aws-lc-rs) |
| `apicurio` | Native Apicurio Registry v3 client (`/apis/registry/v3/`) |
| `glue` | AWS Glue SDK client, plus ZLIB compression |
| `avro` | Avro encode/decode with transitive schema-reference resolution |
| `json` | JSON Schema validate/serialise, with cross-subject `$ref` resolution |
| `protobuf` | Protobuf encode/decode with descriptor-derived message-index paths |
| `cel` | [Data-contract](@/docs/data-contracts.md) CEL conditions in the Avro, JSON and Protobuf codecs |
| `protobuf-dynamic` | Protobuf decode without generated types, compiled from the registered `.proto` and its imports |
| `testing` | [In-memory registry](@/docs/test-registry.md) for your own tests |

Codecs and clients combine freely: Avro with Apicurio, or Glue framing without
the AWS SDK.

Use Rust 1.94.1 or later. Building the REST clients requires a C toolchain.

## Frame and unframe, with no registry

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
```

Decoding returns a [`SchemaKey`] rather than a bare ID because the *producer*
chooses the wire format version — see [Wire formats](@/docs/wire-formats.md).

[`SchemaKey`]: https://docs.rs/schemreg/latest/schemreg/types/enum.SchemaKey.html

## With a Confluent-compatible registry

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
    let bytes = encoder.try_encode(&"ready", "orders", side, ())?;
    println!("Encoded {} bytes", bytes.len());
    Ok(())
}
```

Pass the bytes to a [Kafka client](@/docs/kafka-integration.md).
See [Codecs](@/docs/codecs.md) for record schemas and decoding.

## With AWS Glue

The Glue codec is available without the `glue` feature; only the AWS SDK client
and ZLIB compression need it.

```rust
use schemreg::{GlueCompression, GlueSchemaVersionId, decode_glue_wire_format, encode_glue_wire_format};

let version_id: GlueSchemaVersionId = "550e8400-e29b-41d4-a716-446655440000".parse()?;

let framed = encode_glue_wire_format(version_id, b"avro bytes", GlueCompression::None)?;
let (id, payload) = decode_glue_wire_format(&framed)?;

assert_eq!(id, version_id);
assert_eq!(payload, b"avro bytes");
```

For SDK access, enable `glue` and add `aws-config` to your application.

```rust,ignore
use aws_config::BehaviorVersion;
use schemreg::{AwsGlueSchemaRegistry, CachedGlueSchemaRegistry, GlueSchemaRegistryClient};

let config = aws_config::load_defaults(BehaviorVersion::latest()).await;
let registry = CachedGlueSchemaRegistry::new(AwsGlueSchemaRegistry::from_config(&config));

registry.health_check().await?; // Requires glue:GetRegistry
```

For read-only producers, [look up the Glue version UUID](@/docs/backends.md#aws-glue-read-only-lookup) by name and definition.

## Configuration from the environment

```rust,ignore
// SCHEMA_REGISTRY_URL, SCHEMA_REGISTRY_USERNAME / _PASSWORD, or _BEARER_TOKEN
let registry = ConfluentSchemaRegistryBuilder::from_env()?.build()?;

// APICURIO_REGISTRY_URL, APICURIO_REGISTRY_USERNAME / _PASSWORD, or _BEARER_TOKEN
let registry = ApicurioSchemaRegistryBuilder::from_env()?.build()?;
```

The URL variable accepts a comma-separated list of endpoints for
[failover](@/docs/resilience.md#can-the-client-fail-over-to-another-registry-node).

## Runnable examples

Every example in the repository runs without a live registry, and all of them
are executed in CI:

```sh
cargo run --example first_record            --features avro,testing
cargo run --example schema_resolution       --features confluent,testing
cargo run --example confluent_encode_decode --features confluent,testing
cargo run --example schema_guid_and_headers
cargo run --example protobuf_wire_format
cargo run --example avro_roundtrip          --features avro,testing
cargo run --example avro_references         --features avro,testing
cargo run --example json_roundtrip          --features json,testing
cargo run --example protobuf_roundtrip      --features protobuf,testing
cargo run --example data_contract_rules     --features avro,cel,testing
cargo run --example glue_roundtrip          --features glue
cargo run --example apicurio_roundtrip      --features apicurio,testing
cargo run --example custom_backend
cargo run --manifest-path examples/krafka/Cargo.toml
cargo run --manifest-path examples/rdkafka/Cargo.toml
```

## When a record fails

| Signal | Next step |
|---|---|
| Kafka value is null | Handle the tombstone before decoding. Empty bytes are a distinct, present value. |
| Schema header present | Pass the matching key or value target and all headers to `WireRecord::from_headers`. A malformed matching header fails. |
| `missing_schema_key()` returns a key | Call `decoder.prepare(key).await` outside the callback and retry the same record once. |
| `missing_subject()` returns a subject | Prepare the encoder with the original topic and target. |
| `is_not_found()` | Check the registry, subject and registered version. Avoid silently creating a new version. |
| `is_not_supported()` | Check the requested identity, layout and backend capabilities. |
| `is_wire_format_error()` | Inspect the framing choice and writer schema. Quarantine invalid input. |
| `is_retryable()` | Budget attempts across the application and client. |
| `is_auth_error()` or `is_tls_error()` | After ruling out retryable failures, check credentials, endpoint and trust configuration. |
