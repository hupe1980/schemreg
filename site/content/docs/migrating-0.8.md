+++
title = "Migrating to 0.8"
description = "Upgrade path from schemreg 0.7.x to 0.8.0: Apicurio wire IDs become content IDs, Protobuf decoding is synchronous, and registry errors carry their HTTP status."
in_search_index = false
weight = 12
[extra]
legacy = true
+++

Most call sites compile unchanged. For the complete list see the
[CHANGELOG](https://github.com/hupe1980/schemreg/blob/main/CHANGELOG.md).

## 1. Apicurio: content IDs on the wire

`ApicurioSchemaRegistry` now reads and writes **content IDs**, as Apicurio 3's
own serdes do. If your topics were written with global IDs (Apicurio 2 serdes,
or schemreg ≤ 0.7 on the native client), keep them:

```rust,ignore
ApicurioSchemaRegistry::builder()
    .url(url)
    .id_kind(ApicurioIdKind::GlobalId)
    .build()?;
```

Producers and consumers must agree, so switch them together.

## 2. Protobuf decoding is synchronous

It never needed the registry. Drop the `.await`:

| 0.7 | 0.8 |
|---|---|
| `protobuf_decoder.decode(record).await?` | `protobuf_decoder.decode(record)?` |

## 3. Errors

| 0.7 | 0.8 |
|---|---|
| `SchemaRegError::Api { error_code, message }` in a pattern | add `..` — there is a `status` field |
| exhaustive `match` on `SchemaRegError` | handle `NotCached` (only the `try_` methods return it) |
| `apicurio.get_latest_schema_impl(..)` and other `*_impl` | the `SchemaRegistryClient` method of the same name |

## 4. Behaviour you may notice

- **`UseLatestVersion` + Avro** writes with the latest schema instead of
  framing local bytes with its ID. A value the latest schema cannot represent
  now fails at encode time rather than at the consumer.
- **Avro and JSON decoders refuse a writer schema of another type** with a
  wire-format error.
- **URLs** with a scheme other than `http`/`https` are refused at build time;
  `HTTP://` counts as cleartext.
- **`apache-avro` 0.23** if you name its types directly; or use the re-export
  `schemreg::avro::apache_avro`.

## New: synchronous hooks

Kafka clients with synchronous serializers can now use schemreg directly: see
[Kafka integration](@/docs/kafka-integration.md#inside-the-client-s-serializer-hooks).
