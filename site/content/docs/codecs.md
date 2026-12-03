+++
title = "Codecs"
description = "Avro, JSON Schema, and Protobuf codecs for schemreg: serialisation and framing in one step, reader-schema evolution, cross-subject references, and message-type verification."
weight = 4
+++

Two layers sit on top of the wire format.

| Layer | Types | Takes |
|---|---|---|
| **Framing only** | `ConfluentSchemaEncoder`, `WireFormatDecoder` | bytes you already serialised |
| **Serialise + frame** | `AvroSchemaEncoder`, `JsonSchemaEncoder`, `ProtobufSchemaEncoder` and their decoders | a typed value |

The framing layer implements the object-safe `PayloadEncoder` / `PayloadDecoder`
traits, which is what makes it droppable into a Kafka client's serializer hook.

Every decoder takes a [`WireRecord`](https://docs.rs/schemreg/latest/schemreg/struct.WireRecord.html):
plain `Bytes` convert into one for prefix-framed records, and
`WireRecord::from_headers(target, value, headers)` adds the record's schema-id
header, which is then read first — Confluent's own order. The Protobuf
message-index path is taken from the header in that case too.
The typed codecs take a value rather than bytes, so they cannot implement those
traits — call them directly.

All of them share the [producer configuration](@/docs/producers.md) settings and
the same bounded, coalescing caches.

## Avro

```rust,ignore
use apache_avro::types::Value;
use schemreg::{AvroSchemaDecoder, AvroSchemaEncoder, EncodeTarget};

let encoder = AvroSchemaEncoder::builder()
    .registry(cached.clone())
    .schema(ORDER_SCHEMA)
    .build()?;

let value = Value::Record(vec![("id".to_string(), Value::String("o-1".into()))]);
let framed = encoder.encode(value, "orders", EncodeTarget::Value).await?;

let decoder = AvroSchemaDecoder::new(cached);
let decoded: Value = decoder.decode(framed).await?;
```

`encode_ser` and `decode_de` take and return any `serde` type instead of an
`apache_avro::types::Value`.

The schema is parsed once at `build()`, so a syntax error surfaces at
construction rather than at the first encode. The record name for the
`RecordName` strategies is extracted from the schema's `name` and `namespace`.

### Schema evolution with a reader schema

By default a payload is decoded with the **writer** schema the wire header
names, so fields the consumer does not know about appear in the value and fields
it expects but the writer dropped are simply absent.

Supply a **reader** schema to get Avro's documented resolution rules — defaulted
fields, dropped fields, promoted numeric types — matching the Confluent Java
`SpecificAvroDeserializer`:

```rust,ignore
let decoder = AvroSchemaDecoder::builder()
    .registry(cached)
    .reader_schema(r#"{
        "type": "record", "name": "Order", "namespace": "com.example",
        "fields": [
            {"name": "id",  "type": "int"},
            {"name": "qty", "type": "int", "default": 7}
        ]
    }"#)
    .build()?;

// A payload written before `qty` existed decodes with qty = 7.
```

`AvroSchemaDecoder::new(registry)` is the shorthand for a decoder with no reader
schema and the default cache bound.

If the reader schema is already an `apache_avro::Schema` — what
`#[derive(AvroSchema)]` gives you — pass it with `reader_schema_parsed` instead
and skip the round-trip through JSON.

### Schema references

A schema that names a type defined in another subject is stored by the registry
exactly as written, so it is **not** parseable on its own — the definition of
`com.example.Address` lives elsewhere.

Three schemas can be in that position, and they take their definitions from
three different places:

| Schema | Definitions come from |
|---|---|
| The encoder's schema | `dependencies`, supplied locally |
| The writer schema a decoder fetched | the registry, walked automatically from `references` |
| A decoder's reader schema | `reader_dependencies`, supplied locally |

The decoder walks the transitive closure of the writer schema itself: a diamond
is fetched once per subject, and a cycle terminates instead of recursing. The
two local cases are the ones you write out:

```rust,ignore
let encoder = AvroSchemaEncoder::builder()
    .registry(cached.clone())
    .schema(ORDER)                        // references com.example.Address
    .dependencies([ADDRESS])
    .references(vec![SchemaReference::new(
        "com.example.Address", "address-value", 1i32,
    )])
    .build()?;

let decoder = AvroSchemaDecoder::builder()
    .registry(cached)
    .reader_schema(ORDER_READER)          // also references com.example.Address
    .reader_dependencies([ADDRESS])
    .build()?;
```

`references` is what the registry stores; `dependencies` and
`reader_dependencies` are what the local Avro parser needs. A reader schema is
never registered, so it needs a list of its own.

Order does not matter in either list, and a definition supplied twice is fine as
long as the copies agree. Everything that can go wrong is a `build()` error
naming the type and the list that should hold it:

- a type nothing defines;
- two schemas that reference *each other* (Avro can encode a schema that refers
  to itself, but not two that refer to each other);
- two different definitions of one name — the shape a reference closure takes
  when it spans two versions of the same subject;
- a reference to a type that exists only *nested inside* another schema rather
  than as a schema of its own. Give it its own subject, or inline it.

## JSON Schema

Validation uses the [`jsonschema`] crate, which implements drafts 4, 6, 7,
2019-09, and 2020-12; the draft is taken from the document's `$schema` keyword,
falling back to 2020-12.

[`jsonschema`]: https://docs.rs/jsonschema

```rust,ignore
use schemreg::{EncodeTarget, JsonSchemaDecoder, JsonSchemaEncoder};

let encoder = JsonSchemaEncoder::builder()
    .registry(cached.clone())
    .schema(ORDER_SCHEMA)
    .validate_on_encode(true)       // the default
    .build()?;

let framed = encoder
    .encode(&serde_json::json!({ "id": 1, "name": "Widget" }), "orders", EncodeTarget::Value)
    .await?;
```

Validation is **on** for the encoder and **off** for the decoder. Producers are
assumed to have validated on encode, and revalidating every consumed record
doubles the cost for a check that has already run — turn it on with
`JsonSchemaDecoder::with_validation` in test environments or strict pipelines.
With validation off, no validator is ever compiled.

### `$ref` across subjects

The same problem as Avro references, the same shape of answer. A document whose
`$ref` points at another subject is stored verbatim and is not compilable alone;
the decoder fetches the transitive closure and compiles the set together.

The encoder is given the same documents locally as `(name, schema)` pairs, where
`name` is the `$ref` string — the same value that goes in
`SchemaReference::name`. Order does not matter, and the same document supplied
twice is fine; two *different* documents under one `$ref` are a `build()`
error:

```rust,ignore
let encoder = JsonSchemaEncoder::builder()
    .registry(cached.clone())
    .schema(ORDER)
    .dependencies([("https://example.com/address.json", ADDRESS)])
    .references(vec![SchemaReference::new(
        "https://example.com/address.json", "address-value", 1i32,
    )])
    .build()?;
```

Order is irrelevant here, unlike Avro: JSON Schema resolves by URI. A recursive
`$ref` is legal and is compiled rather than rejected, while the fetch walk still
terminates because each `(subject, version)` is visited once.

Compilation **never reaches the network**. `jsonschema` is built without
`resolve-http`, and the retriever only answers from what you supplied, so a
`$ref` to a URL nobody provided is a compile error rather than an outbound
request.

## Protobuf

Protobuf needs one thing Avro and JSON Schema do not: the **message-index
path**, identifying which message type inside the registered `.proto` was
serialised.

Getting it wrong is not a clean failure — the consumer slices the payload at the
wrong offset and hands the runtime bytes that are *almost* a valid message. And
the correct value changes whenever someone reorders messages in the `.proto`. So
it is derived from the compiled descriptor rather than written by hand:

```rust,ignore
use schemreg::{EncodeTarget, ProtobufSchemaDecoder, ProtobufSchemaEncoder};

let encoder = ProtobufSchemaEncoder::builder()
    .registry(cached.clone())
    .schema(PROTO_SOURCE)                        // the .proto text, registered as-is
    .descriptor(Order::default().descriptor())   // ← path derived from here
    .build()?;

let framed = encoder.encode(&order, "orders", EncodeTarget::Value).await?;
```

`schema` is the file content the registry stores, so consumers in other
languages resolve it by ID. `descriptor` is the compiled type — obtain one from
`prost-reflect`, typically via `prost-build` with `file_descriptor_set_path`.

### Verifying the message type

A Protobuf payload does not identify its own type. Decoding `Invoice` bytes as
an `Order` usually *succeeds*, silently, producing a struct full of defaults and
unknown fields:

```rust,ignore
let decoder = ProtobufSchemaDecoder::new(cached)
    .with_expected_descriptor(&Order::default().descriptor())?;

let order: Order = decoder.decode(framed)?;   // synchronous; wrong path ⇒ WireFormat error
```

The check compares message-index paths, which locate a message *within* its
`.proto` file: it tells `Order` from `Invoice` in one file, but the first message
of any file is `[0]`. When several files share a topic, compare
`schema_for(record)` against the schema you expect as well.

For routing, `unframe` strips the header and reports the message-index path
without decoding, so a dispatcher can pick the concrete type first.

## Cache sizing

Each decoder keeps a bounded, coalescing cache of parsed schemas or compiled
validators, keyed by the wire identifier; each encoder keeps one of resolved
subjects. Defaults are 1 000 entries.

```rust,ignore
AvroSchemaDecoder::builder().registry(registry).max_cache_entries(4096).build()?;
JsonSchemaDecoder::new(registry).with_max_cache_entries(4096);
AvroSchemaEncoder::builder().max_subject_cache_entries(64) /* … */.build()?;
```

Thirty-two consumers hitting a cold schema ID compile it once, not thirty-two
times. See [Caching](@/docs/caching.md) for the guarantees these share with the
registry cache.
