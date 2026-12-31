+++
title = "Migrating to 0.12"
description = "Upgrade schemreg 0.11 to 0.12: one encode/decode shape for every codec, schema-ID headers kept in sync, unified cache sizing, data-contract refusal."
in_search_index = false
weight = 17

[extra]
legacy = true
+++

0.12 is a deliberate hard cut. Every codec now has the same shape, and the
encoders take the record's headers so a forwarded schema-ID header can no
longer point at the wrong schema. Most call sites change by a rename and one
extra argument. For the full list see the
[CHANGELOG](https://github.com/hupe1980/schemreg/blob/main/CHANGELOG.md).

## 1. Encoders take the record's headers

Every `encode` and `try_encode` gains a fourth argument, the outbound headers.
Pass `()` when the record has none:

```rust,ignore
// 0.11
let bytes = encoder.encode(value, "orders", EncodeTarget::Value).await?;
// 0.12
let bytes = encoder.encode(&value, "orders", EncodeTarget::Value, ()).await?;
let bytes = encoder.encode(&value, "orders", EncodeTarget::Value, &mut headers).await?;
```

With the default prefix placement the encoder removes a stale schema-ID header
for that side from `headers`. That is the fix: a pipeline forwarding inbound
headers used to send a record whose header named the upstream schema, and
header-first consumers decoded the new payload under it.

## 2. Header placement is a builder setting

`encode_with_header`, `try_encode_with_header`, their `_ser` variants and the
`HeaderFramed` type are gone. Configure the encoder instead:

```rust,ignore
// 0.11
let framed = encoder.encode_with_header(value, "orders", EncodeTarget::Value).await?;
record.payload = framed.payload;
record.headers.push((framed.header_name.into(), framed.header_value));

// 0.12
let encoder = AvroSchemaEncoder::builder()
    /* … */
    .placement(SchemaIdPlacement::Header)
    .build()?;
let payload = encoder.encode(&value, "orders", EncodeTarget::Value, &mut headers).await?;
```

Header placement with `()` as the headers is a configuration error.

## 3. Method renames

The serde form is now the plain name; the `apache_avro::types::Value` form
moved to `*_value`.

| Codec | 0.11 | 0.12 |
|---|---|---|
| Avro encoder | `encode_ser` / `try_encode_ser` | `encode` / `try_encode` |
| Avro encoder | `encode(Value)` / `try_encode(Value)` | `encode_value` / `try_encode_value` |
| Avro decoder | `decode_de` / `try_decode_de` | `decode` / `try_decode` |
| Avro decoder | `decode` / `try_decode` (returning `Value`) | `decode_value` / `try_decode_value` |
| JSON encoder | `encode_ser` / `try_encode_ser` | `encode` / `try_encode`, taking any `Serialize` |
| JSON encoder | `validate_on_encode(bool)` | `validate(bool)` |
| JSON decoder | `decode_de` / `try_decode_de` | `decode` / `try_decode`; write `decode::<Value>` for a `serde_json::Value` |
| JSON decoder | `with_validation(registry)` | `JsonSchemaDecoder::builder().registry(r).validate(true).build()?` |
| Protobuf decoder | `new(r).with_expected_descriptor(&d)?` | `builder().registry(r).expected_descriptor(d).build()?` |
| Confluent opaque encoder | `encode(payload, topic, record_name, target)` | `encode(payload, topic, target, headers)`; set `record_name` on the builder |

## 4. One name for cache sizing

| 0.11 | 0.12 |
|---|---|
| `CachedSchemaRegistry::with_max_entries` | `CachedSchemaRegistry::with_capacity` |
| `CachedGlueSchemaRegistry::with_max_entries` | `CachedGlueSchemaRegistry::with_capacity` |
| `max_cache_entries`, `max_subject_cache_entries`, `with_max_cache_entries` | `cache_capacity` |
| `DEFAULT_MAX_CACHE_ENTRIES`, `DEFAULT_MAX_SUBJECT_CACHE_ENTRIES`, `DEFAULT_MAX_AVRO_SCHEMA_CACHE_ENTRIES`, `DEFAULT_MAX_JSON_VALIDATOR_CACHE_ENTRIES`, `DEFAULT_MAX_GLUE_CACHE_ENTRIES` | `DEFAULT_CACHE_CAPACITY` |

The default stays 1 000 entries.

## 5. Reading headers on the consumer

`WireRecord::from_headers` takes a reference to a header list instead of an
iterator. It accepts `Vec<(String, Bytes)>`, krafka's
`Vec<(String, Option<Bytes>)>` and `Vec<(String, Vec<u8>)>`:

```rust,ignore
// 0.11
let headers = record.headers.iter().filter_map(|(k, v)| Some((k, v.as_ref()?)));
let wire = WireRecord::from_headers(EncodeTarget::Value, value, headers);
// 0.12
let wire = WireRecord::from_headers(EncodeTarget::Value, value, &record.headers);
```

For headers borrowed from the record, as rdkafka's are, use
`from_header_iter` with `(name, Option<value>)` pairs:

```rust,ignore
let pairs = msg.headers().into_iter().flat_map(|h| h.iter()).map(|h| (h.key, h.value));
let wire = WireRecord::from_header_iter(EncodeTarget::Value, payload, pairs);
```

## 6. `PayloadEncoder` and `PayloadDecoder` are gone

The object-safe framing traits had one implementor each and could not cover the
typed codecs. Hold the concrete encoder or decoder, or wrap it in your own
trait where you need dynamic dispatch.

## 7. Data-contract rules are refused by default

A schema whose data-contract rules would apply is now refused with
`SchemaRegError::RuleRefused` (`is_rule_refused()`), rather than silently
written or read without the rules. Add the variant to any exhaustive `match`
on `SchemaRegError`. If a Confluent client elsewhere enforces the rules, opt out
per codec with `.rule_policy(RulePolicy::Ignore)`.

Under `AutoRegister`, the encoder fetches the registered version once per
subject to read its rules. `Ignore` skips that request. See
[Data contracts](@/docs/data-contracts.md).

## 8. Smaller changes

- `Schema` has two new public fields, `metadata` and `rule_set`. Struct
  literals need them; prefer `Schema::new(…)`.
- `SchemaRegistryClient` has a new method, `get_latest_with_metadata`. Its
  default returns `NotSupported`, so custom backends compile unchanged.
- `EncodeTarget::from_is_key(bool)` replaces the `if is_key { Key } else { Value }`
  boilerplate in client hooks.
