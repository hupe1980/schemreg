+++
title = "Avro, JSON Schema and Protobuf codecs for Kafka"
description = "Encode and decode Kafka records in Rust. Resolve Avro references, validate JSON Schema and check Protobuf message types."
weight = 4
+++

Two layers sit on top of the wire format.

| Layer | Types | Takes |
|---|---|---|
| **Framing only** | `ConfluentSchemaEncoder`, `WireFormatDecoder` | bytes you already serialised |
| **Serialise + frame** | `AvroSchemaEncoder`, `JsonSchemaEncoder`, `ProtobufSchemaEncoder` and their decoders | a typed value |

Every encoder has the same shape: `encode(value, topic, target, headers)` and its
cache-only twin `try_encode`. The headers are the record's outbound headers, or
`()` for none; see [placement](@/docs/producers.md#3-prefix-or-header).

Every decoder takes a [`WireRecord`](https://docs.rs/schemreg/latest/schemreg/struct.WireRecord.html):
plain `Bytes` convert into one for prefix-framed records, and
`WireRecord::from_headers(target, value, headers)` adds the record's schema-id
header, which is then read first — Confluent's own order. The Protobuf
message-index path is taken from the header in that case too. Every async
`decode` has a cache-only `try_decode` twin.

All of them share the [producer configuration](@/docs/producers.md) settings and
the same bounded, coalescing caches.

## Avro

```rust,ignore
use schemreg::{AvroSchemaDecoder, AvroSchemaEncoder, EncodeTarget};

let encoder = AvroSchemaEncoder::builder()
    .registry(cached.clone())
    .schema(ORDER_SCHEMA)
    .build()?;

let framed = encoder.encode(&order, "orders", EncodeTarget::Value, ()).await?;

let decoder = AvroSchemaDecoder::new(cached);
let decoded: Order = decoder.decode(framed).await?;
```

`encode` and `decode` take and return any `serde` type. To work with
`apache_avro::types::Value` directly, use `encode_value` and `decode_value`.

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

A schema that names a type from another subject cannot be parsed on its own. Its
definitions come from:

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
    .validate(true)                 // the default
    .build()?;

let framed = encoder.encode(&order, "orders", EncodeTarget::Value, ()).await?;

let decoder = JsonSchemaDecoder::builder().registry(cached).validate(true).build()?;
let order: Order = decoder.decode(framed).await?;
```

Encoders validate by default. With `UseLatestVersion`, the value must pass
both the local and selected writer schemas. Disabling validation skips
per-record checks. The encoder still compiles the local schema at build time.

Decoders parse JSON without schema validation by default and deserialize
straight into your type. `validate(true)` on the decoder builder checks each
record against its writer schema first. Either way the decoder reads each new
writer schema once, for its [data-contract rules](@/docs/data-contracts.md).

### `$ref` across subjects

A validating decoder fetches declared references transitively and compiles
the documents together.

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

Match each reference by URI or relative path. Supply the resolved URI
when the schema sets an explicit base. A matching filename from another
directory is insufficient. Compilation never fetches a missing URL.

## Protobuf

Protobuf needs one thing Avro and JSON Schema do not: the **message-index
path**, identifying which message type inside the registered `.proto` was
serialised.

A wrong path makes consumers decode the wrong type or offset, and the right one
changes when someone reorders the `.proto`. The encoder therefore derives it from
the compiled descriptor:

```rust,ignore
use schemreg::{EncodeTarget, ProtobufSchemaDecoder, ProtobufSchemaEncoder};

let encoder = ProtobufSchemaEncoder::builder()
    .registry(cached.clone())
    .schema(PROTO_SOURCE)                        // the .proto text, registered as-is
    .descriptor(Order::default().descriptor())   // ← path derived from here
    .build()?;

let framed = encoder.encode(&order, "orders", EncodeTarget::Value, ()).await?;
```

`schema` is the file content the registry stores, so consumers in other
languages resolve it by ID. `descriptor` is the compiled type — obtain one from
`prost-reflect`, typically via `prost-build` with `file_descriptor_set_path`.

### How do I verify the Protobuf message type?

A Protobuf payload does not identify its own type. Decoding `Invoice` bytes as
an `Order` usually *succeeds*, silently, producing a struct full of defaults and
unknown fields:

```rust,ignore
let decoder = ProtobufSchemaDecoder::builder()
    .registry(cached)
    .expected_descriptor(Order::default().descriptor())
    .build()?;

let order: Order = decoder.decode(framed).await?;   // wrong path ⇒ WireFormat error
```

The check compares message-index paths, which locate a message *within* its
`.proto` file: it tells `Order` from `Invoice` in one file, but the first message
of any file is `[0]`. When several files share a topic, compare
`schema_for(record)` against the schema you expect as well.

For routing, `unframe` strips the header and reports the message-index path
without decoding, so a dispatcher can pick the concrete type first.

### How do I decode without generated types?

Enable `protobuf-dynamic`. `DynamicProtobufDecoder` compiles the registered
`.proto` and returns the message the record names as a `prost-reflect`
`DynamicMessage`. It suits topic browsers, sinks and debugging tools:

```rust,ignore
use schemreg::DynamicProtobufDecoder;
use schemreg::protobuf::prost_reflect::ReflectMessage;

let decoder = DynamicProtobufDecoder::new(cached);
let message = decoder.decode(record).await?;
println!("{}: {message}", message.descriptor().full_name());
```

Imports resolve in this order, transitively:

1. the schema's registry references, by `name`;
2. files you supply with `.dependencies([("shop/money.proto", SOURCE)])`;
3. the bundled `google/protobuf/*.proto`.

A missing import is an error that names the file. Nothing is read from disk or
downloaded. Each schema is compiled once and cached. Where the types are known
at build time, `ProtobufSchemaDecoder` is faster and typed.

To produce such a message, ask the decoder for its type with
`message_descriptor(key, "shop.Order")`. Fill a `DynamicMessage` of that type
and pass the same descriptor to `ProtobufSchemaEncoder`. The
[API reference](https://docs.rs/schemreg/latest/schemreg/protobuf/struct.DynamicProtobufDecoder.html#method.message_descriptor)
has the complete code.

## How large are the codec caches?

Each decoder keeps a bounded, coalescing cache of parsed schemas or compiled
validators, keyed by the wire identifier; each encoder keeps one of resolved
subjects. Every builder takes `cache_capacity(n)`; the default is
`DEFAULT_CACHE_CAPACITY` (1 000).

```rust,ignore
AvroSchemaDecoder::builder().registry(registry).cache_capacity(4096).build()?;
JsonSchemaDecoder::builder().registry(registry).cache_capacity(4096).build()?;
AvroSchemaEncoder::builder().cache_capacity(64) /* … */.build()?;
```

Concurrent consumers of a cold schema ID compile it once. See [Caching](@/docs/caching.md) for the guarantees these share with the
registry cache.
