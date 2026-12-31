+++
title = "Migrating from schema_registry_converter"
description = "Move a Rust Kafka application from schema_registry_converter 6 to schemreg: settings, subject strategies, Avro, JSON Schema and Protobuf calls side by side."
weight = 15
+++

Both crates read and write the Confluent wire format, so records stay
compatible and you can move producers and consumers one at a time. The
comparison uses schema_registry_converter 6.1.

**Stay with schema_registry_converter if** you need its blocking HTTP client, native
TLS, a proxy set in code or HTTP middleware. schemreg has none of them.

## What changes in the design

| | schema_registry_converter | schemreg |
|---|---|---|
| Schema of a producer | Chosen per call by the `SubjectNameStrategy` | Set once on the encoder |
| Registering schemas | A `…WithSchema` strategy registers, the others use the latest version | `SchemaResolution`, explicit and per encoder |
| Avro result | `Value`, then `from_value` | Your type; `decode_value` for a `Value` |
| Null payload | Decodes to a null value | Handled before decoding |
| Cached failures | Permanent errors stay until `remove_errors_from_cache` | Errors are never cached |

## Settings

```rust,ignore
// schema_registry_converter
let settings = SrSettings::new_builder("https://registry-a.example.com".into())
    .add_url("https://registry-b.example.com".into())
    .set_basic_authorization("user", Some("password"))
    .build()?;

// schemreg
let registry = CachedSchemaRegistry::new(
    ConfluentSchemaRegistry::builder()
        .urls(["https://registry-a.example.com", "https://registry-b.example.com"])
        .basic_auth("user", "password")
        .build()?,
);
```

schemreg refuses to send credentials over plain HTTP. For local development see
[Security](@/docs/security.md).

## Pick the resolution

| Your strategy | `resolution(…)` | `strategy(…)` |
|---|---|---|
| `TopicNameStrategy(topic, is_key)` | `UseLatestVersion` | default |
| `TopicNameStrategyWithSchema(…)` | `AutoRegister` (the default) | default |
| `RecordNameStrategy…` | as above | `SubjectNameStrategy::RecordName` |
| `TopicRecordNameStrategy…` | as above | `SubjectNameStrategy::TopicRecordName` |

If your deployment pipeline registers the schemas, choose `LookupOnly` instead
of either. It never writes, and it always uses exactly the schema you compiled
against. `is_key` becomes `EncodeTarget::Key` or `EncodeTarget::Value`.

## Avro

```rust,ignore
// schema_registry_converter
let encoder = AvroEncoder::new(settings.clone());
let strategy = SubjectNameStrategy::TopicNameStrategy("orders".into(), false);
let payload = encoder.encode_struct(&order, &strategy).await?;

let decoder = AvroDecoder::new(settings);
let order: Order = from_value(&decoder.decode(message.payload()).await?.value)?;

// schemreg
let encoder = AvroSchemaEncoder::builder()
    .registry(registry.clone())
    .schema(ORDER_SCHEMA)
    .resolution(SchemaResolution::UseLatestVersion)
    .build()?;
let payload = encoder.encode(&order, "orders", EncodeTarget::Value, ()).await?;

let decoder = AvroSchemaDecoder::new(registry);
let order: Order = decoder.decode(record).await?;
```

schemreg needs `ORDER_SCHEMA`, the schema your type matches, in every mode. With
`UseLatestVersion` the value is resolved from it into the latest version.

## JSON Schema and Protobuf

| schema_registry_converter | schemreg |
|---|---|
| `JsonEncoder::encode(&value, strategy)` | `JsonSchemaEncoder::encode`, any `Serialize` type |
| `JsonDecoder::decode`, then `validate` | `JsonSchemaDecoder` built with `.validate(true)` |
| `ProtoRawEncoder::encode(&bytes, "shop.Order", strategy)` | `ProtobufSchemaEncoder::encode`, a `prost` message |
| `ProtoRawDecoder::decode` | `ProtobufSchemaDecoder::decode`, or `unframe` for the bytes |
| `ProtoDecoder::decode` | `DynamicProtobufDecoder::decode` (feature `protobuf-dynamic`) |

In place of `ProtoEncoder`, get the message type from
`DynamicProtobufDecoder::message_descriptor`, fill a `DynamicMessage` of that
type and pass it to `ProtobufSchemaEncoder`. For JSON input, enable the `serde`
feature of `prost-reflect`. See
[Codecs](@/docs/codecs.md#how-do-i-decode-without-generated-types).

## Schema ID in a header

`encode_…_with_header_id` returned a header for you to attach. In schemreg,
build the encoder with `.placement(SchemaIdPlacement::Header)` and pass the
record's headers. The encoder writes the header itself and replaces a stale one.
`SchemaIdHeader` always carried a GUID; add `.framing(Framing::SchemaGuid)` for
the same bytes.

`decode_with_header_id(header, payload)` becomes a `WireRecord` built from all
the record's headers. The
[rdkafka example](https://github.com/hupe1980/schemreg/blob/main/examples/rdkafka/src/main.rs)
shows both directions with rdkafka's types.

## Errors

| `SRCError` | `SchemaRegError` |
|---|---|
| `retriable` | `is_retryable()`; schemreg has already retried with back-off |
| `cached` | No counterpart |
| Text of `error` | `is_not_found()`, `is_auth_error()`, `is_wire_format_error()` and [others](@/docs/kafka-integration.md#error-handling-at-the-boundary) |

One new failure can appear: a schema with data-contract rules is no longer
processed without them. CEL conditions run with the `cel` feature; other rules
are [refused](@/docs/data-contracts.md).
