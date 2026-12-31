+++
title = "schemreg"
description = "Rust schema registry client for Kafka. Encode Avro, JSON Schema and Protobuf with Confluent or Apicurio. Look up AWS Glue schemas and frame records."
template = "index.html"
[extra]
msrv = "1.94.1"

facts = [
  { value = "3 / 3", label = "Confluent placements checked against reference bytes" },
  { value = "0", label = "unsafe blocks — the crate forbids them" },
  { value = "0", label = "registry transports enabled by default" },
]

stats = [
  { label = "Crypto providers", value = "1" },
  { label = "Registries tested in Docker", value = "4" },
  { label = "Glue header", value = "18 B" },
  { label = "Warm codec I/O", value = "0" },
]

hero_code = '''
```rust
use schemreg::{
    AvroSchemaEncoder, ConfluentSchemaRegistry,
    EncodeTarget, SchemaResolution,
};

let registry = ConfluentSchemaRegistry::new(
    "https://registry.example.com",
)?;

let encoder = AvroSchemaEncoder::builder()
    .registry(registry)
    .schema(r#""string""#)
    .resolution(SchemaResolution::LookupOnly)
    .build()?;

let side = EncodeTarget::Value;
encoder.prepare("orders", side).await?;
let bytes = encoder.try_encode(&"ready", "orders", side, ())?;
```
'''

formats = [
  { name = "Confluent v0", meta = "4-byte schema ID", bytes = """
┌──────┬────────────────┬─────────┐
│ 0x00 │ schema ID (4B) │ payload │
└──────┴────────────────┴─────────┘""", body = "A registry-assigned integer. IDs can differ between staging and production. Check the destination mapping before replicating records." },

  { name = "Confluent v1", meta = "Confluent Platform 8+", bytes = """
┌──────┬─────────────────┬─────────┐
│ 0x01 │ schema GUID 16B │ payload │
└──────┴─────────────────┴─────────┘""", body = "A schema fingerprint. The destination registry must contain the same schema and support GUID lookup." },

  { name = "Kafka header", meta = "Confluent Platform 8+", bytes = """
__value_schema_id: 01 8f 14 e4 …
┌─────────────────────────────────┐
│ payload — no prefix at all      │
└─────────────────────────────────┘""", body = "The key or value header carries the schema identifier. The payload contains only the encoded data." },

  { name = "AWS Glue", meta = "18-byte header", bytes = """
┌──────┬──────┬───────────────┬─────────┐
│ 0x03 │ comp │ version UUID  │ payload │
└──────┴──────┴───────────────┴─────────┘""", body = "A header version byte, a compression indicator (0x00 none, 0x05 ZLIB), and a 16-byte schema-version UUID in network order." },
]

features = [
  { title = "Borrowed payloads", body = "Inspect a Confluent prefix without copying the record body." },
  { title = "Cache-only callbacks", body = "Encode and decode without network I/O. A cold cache tells you which subject, schema ID or GUID to prepare." },
  { title = "Header hygiene", body = "Encoders take the outbound headers: header placement replaces a stale schema-ID header, prefix placement strips it. Forwarded records cannot decode under the wrong schema." },
  { title = "Renewable credentials", body = "Concurrent requests share one token refresh. If renewal fails, the client can reuse a valid token until it expires." },
  { title = "Observable caches", body = "Concurrent misses share one fetch. Cache statistics report hits, misses and evictions; tracing spans cover every fill and registry request." },
  { title = "Protobuf message indexes", body = "Derive the message path from a compiled descriptor and check it on decode." },
  { title = "Data contracts", body = "With the cel feature, CEL conditions attached to a schema run on every record. Rules that cannot run are refused, never silently skipped." },
  { title = "In-memory registry", body = "The testing feature ships a Confluent-semantics registry with failure injection and call counters for your own tests." },
]

producer_points = [
  "`AutoRegister` is the default and can create schema versions.",
  "Call `prepare` at startup to catch missing registrations before sending.",
  "`UseLatestVersion` follows new versions within a minute, without a restart.",
]

producer_code = '''
```rust
let encoder = AvroSchemaEncoder::builder()
    .registry(registry)
    .schema(ORDER_SCHEMA)
    .resolution(SchemaResolution::LookupOnly)
    .framing(Framing::SchemaGuid)
    .placement(SchemaIdPlacement::Header)
    .build()?;

// Replaces any inbound __value_schema_id; the payload stays unframed.
let payload = encoder
    .encode(&order, "orders", EncodeTarget::Value, &mut headers)
    .await?;
```
'''

backends = [
  { name = "Confluent Schema Registry", framing = "0x00 · 0x01 · header", status = "Native client", state = "yes" },
  { name = "Karapace", framing = "0x00", status = "Confluent client", state = "via" },
  { name = "Redpanda Schema Registry", framing = "0x00", status = "Confluent client", state = "via" },
  { name = "Apicurio Registry v3", framing = "0x00", status = "Native v3 client", state = "yes" },
  { name = "Apicurio (ccompat)", framing = "0x00", status = "Confluent client", state = "via" },
  { name = "AWS Glue Schema Registry", framing = "0x03", status = "SDK lookup and registration", state = "yes" },
]
+++
