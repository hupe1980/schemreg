+++
title = "Kafka producer schema resolution"
description = "Choose read-only lookup, registration or the latest schema. Send a schema ID or GUID in the Kafka payload or headers."
weight = 3
+++

Three builder settings, the same on every encoder, decide what a producer
writes: which identifier a subject resolves to, which wire format carries it,
and where it travels. The defaults match Confluent's Java serializers, so
the default resolution **registers schemas**.

## 1. Which identifier does this subject resolve to?

| [`SchemaResolution`] | Call on a cold subject | Registry permission | Use it when |
|---|---|---|---|
| `AutoRegister` *(default)* | `POST /subjects/{s}/versions` | `Subject:Write` | the application owns its schemas |
| `LookupOnly` | `POST /subjects/{s}` | `Subject:Read` | **CI owns the schemas** |
| `UseLatestVersion` | `GET /subjects/{s}/versions/latest` | `Subject:Read` | schemas evolve centrally and producers follow |
| `UseLatestWithMetadata` | `GET /subjects/{s}/metadata?key=…&value=…` | `Subject:Read` | producers stay on one major version while minor versions roll out |

[`SchemaResolution`]: https://docs.rs/schemreg/latest/schemreg/resolver/enum.SchemaResolution.html

These mirror the Confluent Java serdes' `auto.register.schemas`,
`use.latest.version` and `use.latest.with.metadata`, including their defaults.
Select the metadata with `.latest_metadata("major", "2")` on the builder; see
[Data contracts](@/docs/data-contracts.md).

### The default writes to your registry

Registering identical content returns the existing ID. With different content,
such as a field added on a local branch, `AutoRegister` creates a new version in
production.

`LookupOnly` turns that into a startup failure:

```rust,ignore
use schemreg::SchemaResolution;

let encoder = AvroSchemaEncoder::builder()
    .registry(cached.clone())
    .schema(ORDER_SCHEMA)
    .resolution(SchemaResolution::LookupOnly)
    .build()?;
```

An unregistered schema fails at the first encode with an error for which
`is_not_found()` is `true` and `is_retryable()` is `false`. Pair it with
read-only registry credentials.

### `UseLatestVersion` writes with the head's schema

The frame carries the subject head's ID, so the bytes must match the head's
schema. The Avro encoder resolves its value into the head's schema — added
fields take their defaults, `int` widens to `long` — exactly as Confluent's Java
serializer does. A value the head cannot represent is an encode error, and
nothing is framed.

| Input | What happens when the head changes |
|---|---|
| JSON | With validation enabled, both the local contract and selected writer must accept the value. The writer's references resolve on cache fill. |
| Protobuf | A changed source, including formatting, or a nonempty reference list yields `NotSupported`. Message indexes depend on declaration order. Use `LookupOnly` to pin the registration. |
| Already serialized bytes | The registry format must match the declared type. The caller must ensure the bytes conform. |

Disabling JSON validation skips value checks. The format check still runs.

### Resolution is cached per subject

The first encode for a subject resolves it; the rest are served from a bounded,
coalescing in-memory map, so concurrent calls share one resolution. A reference
closure or GUID lookup can require additional requests.

A registered ID never changes, so `AutoRegister` and `LookupOnly` keep it. The
latest version does change. `UseLatestVersion` and `UseLatestWithMetadata`
look it up again once the cached answer is older than `latest_ttl`, one minute
by default, as Confluent's `latest.cache.ttl.sec` does:

```rust,ignore
let encoder = AvroSchemaEncoder::builder()
    .registry(cached.clone())
    .schema(ORDER_SCHEMA)
    .resolution(SchemaResolution::UseLatestVersion)
    .latest_ttl(Duration::from_secs(300))
    .build()?;

encoder.invalidate_subject("orders-value");   // or: look it up on the next encode
```

| When the entry is due | Result |
|---|---|
| The registry answers | The new answer is used |
| A retryable failure (outage, throttling) | The version already in use stays for another period, with a warning |
| A permanent failure (deleted subject, refused rules) | The entry is dropped and the call fails |

Only `encode` and `prepare` look anything up. `try_encode` uses the cached
version however old it is, so a producer built on a synchronous serializer hook
follows new versions by calling `prepare` periodically.

`prepare(topic, target)` resolves a subject ahead of time. Call it at startup to
surface a missing or unreadable subject before the first record, and before
using the synchronous `try_encode` methods, which only read this cache.

## 2. Which framing carries it?

| [`Framing`] | Prefix | Requires |
|---|---|---|
| `SchemaId` *(default)* | `0x00` + 4 bytes | anything Confluent-compatible |
| `SchemaGuid` | `0x01` + 16 bytes | Confluent Platform 8+ — on the *consumer* side too |

[`Framing`]: https://docs.rs/schemreg/latest/schemreg/resolver/enum.Framing.html

```rust,ignore
use schemreg::Framing;

let encoder = AvroSchemaEncoder::builder()
    .registry(cached.clone())
    .schema(ORDER_SCHEMA)
    .framing(Framing::SchemaGuid)
    .build()?;
```

A GUID is a fingerprint of the schema rather than a per-registry counter, so
records framed this way stay readable after a cluster migration or a
cross-region replication that would otherwise need every prefix rewritten.

Confluent's serializers put a GUID in the header, not the prefix. Current
Confluent deserializers read both; consumers older than Confluent Platform 8 read
neither.

Against a registry that reports no GUID this is a `NotSupported` error, never a
frame built from an invented identifier. Combined with `AutoRegister` it costs
one extra round-trip the first time a subject is seen, because registration
reports only the numeric ID; the other two modes get both identifiers in the
response they already make.

## 3. Prefix or header?

A builder setting, like the other two. [`SchemaIdPlacement::Prefix`] *(default)*
puts the identifier in front of the payload. `SchemaIdPlacement::Header` writes
it to `__key_schema_id` or `__value_schema_id` and leaves the payload **unframed**:

```rust,ignore
use schemreg::SchemaIdPlacement;

let encoder = AvroSchemaEncoder::builder()
    .registry(cached.clone())
    .schema(ORDER_SCHEMA)
    .framing(Framing::SchemaGuid)
    .placement(SchemaIdPlacement::Header)
    .build()?;

let mut headers = Vec::<(String, Bytes)>::new();
let payload = encoder.encode(&order, "orders", EncodeTarget::Value, &mut headers).await?;
// headers now holds exactly one ("__value_schema_id", <GUID header>)
```

Every encode takes the record's headers, whatever the placement. Prefix
placement removes a stale schema-ID header for that side; header placement
replaces it. Pass `()` for a record without headers; under header placement
that is a configuration error, because the identifier would be lost.

[`SchemaIdPlacement::Prefix`]: https://docs.rs/schemreg/latest/schemreg/wire/enum.SchemaIdPlacement.html

Send the payload **and** the headers. A consumer that never sees the header
has nothing to look the schema up by. See [Using it with a Kafka client](@/docs/kafka-integration.md)
for the producer and consumer sides wired to a broker.

Confluent's own header serializer only ever emits a GUID, so
`Framing::SchemaGuid` is the interoperable choice here; an ID is accepted so
that header placement also works against a registry that has none.

## How are subject names derived?

From the topic by default (`{topic}-value`); the strategy is a builder setting.

| Strategy | Produces |
|---|---|
| `TopicName` *(default)* | `{topic}-key` / `{topic}-value` |
| `RecordName` | `{record_name}` |
| `TopicRecordName` | `{topic}-{record_name}` |
| `ApicurioGroupRecordName { group_id }` | `{group_id}/{record_name}` |
| `Custom(Arc<dyn Fn…>)` | anything you want |

The Avro and Protobuf encoders extract the record name from the schema or
descriptor automatically. The JSON encoder needs it supplied via
`record_name` on the builder, because a JSON Schema has no mandatory name field.

A `Custom` strategy that derives subjects from message *content* can produce
many subjects; `cache_capacity` on the builder bounds the per-subject cache.

## How do I see what a producer resolved?

Read the encoder's cache; none of these calls registers anything:

```rust,ignore
encoder.cached_schema_key("orders-value");   // Option<SchemaKey>
encoder.cached_schema_id("orders-value");    // Option<SchemaId>, None under GUID framing
encoder.cached_subject_count();
encoder.stats();                             // CacheStats for the subject cache
```

## Read-only lookups without an encoder

`SchemaResolution::LookupOnly` routes through
`SchemaRegistryClient::lookup_schema`, which is also callable directly:

```rust,ignore
match registry.lookup_schema("orders-value", MY_SCHEMA, SchemaType::Avro, &[]).await? {
    Some(schema) => { /* registered; frame with schema.key() */ }
    None         => panic!("orders-value has no version matching this schema"),
}
```

`Ok(None)` means "not registered" — both for a missing subject and for content
the subject has never seen. Errors are reserved for transport, auth, and
malformed-schema failures.
