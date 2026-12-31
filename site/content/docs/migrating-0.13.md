+++
title = "Migrating to 0.13"
description = "Upgrade schemreg 0.12 to 0.13: CEL conditions run, every decoder checks read rules, Protobuf decode is async, and producers follow the latest version within a minute."
in_search_index = false
weight = 16

[extra]
legacy = true
+++

Most applications change one line per Protobuf consumer. The other changes are
new defaults, each with a setting that restores the old behaviour. For the full
list see the
[CHANGELOG](https://github.com/hupe1980/schemreg/blob/main/CHANGELOG.md).

## 1. `ProtobufSchemaDecoder::decode` is async

The decoder now reads the writer schema, once per identifier, to check its type
and its data-contract rules.

```rust,ignore
// 0.12
let order: Order = decoder.decode(record)?;
// 0.13
let order: Order = decoder.decode(record).await?;
```

In synchronous code, use `try_decode`. It fails with `is_not_cached()` for a
schema it has not seen, so call `decoder.prepare(key).await` first, as with the
other decoders. To decode with no registry access at all, as in 0.12:

```rust,ignore
let decoder = ProtobufSchemaDecoder::builder()
    .registry(registry)
    .rule_policy(RulePolicy::Ignore)
    .build()?;
let order: Order = decoder.try_decode(record)?;   // never cold
```

## 2. Every decoder checks read rules

In 0.12 only the Avro decoder and the validating JSON decoder refused a schema
with `READ` or `WRITEREAD` rules. The Protobuf decoder, the JSON decoder without
validation and `WireFormatDecoder` passed such records through unprocessed. In
0.13 they fail with `is_rule_refused()`.

| Decoder | What else changes | Restore 0.12 with |
|---|---|---|
| `JsonSchemaDecoder` without validation | One registry read per new schema; `try_decode` can be cold | `.rule_policy(RulePolicy::Ignore)` |
| `ProtobufSchemaDecoder` | As above, and `decode` is async | `.rule_policy(RulePolicy::Ignore)` |
| `WireFormatDecoder` | Nothing | `.rule_policy(RulePolicy::Ignore)` |

Code that executes the rules itself wants `WireFormatDecoder` with
`RulePolicy::Ignore`. The returned schema carries the rules.

The default policy is now called `RulePolicy::Enforce`; it was `Refuse`. Enable
the `cel` feature and the typed codecs run CEL conditions instead of refusing
them. A record that breaks one fails with `is_rule_violated()`. See
[Data contracts](@/docs/data-contracts.md).

Two more parts of a rule set now count. **Encoding rules** (`encodingRules`),
such as payload encryption, were dropped when the schema was read, so 0.12 wrote
such records unencrypted; they are refused now. A rule set whose `enableAt` is
`GATEWAY` or `NONE` was refused and is now skipped, as in Confluent's clients.

## 3. Latest-version producers refresh

Under `UseLatestVersion` and `UseLatestWithMetadata`, an encoder looks the
version up again after one minute. It used to keep the first answer until
`invalidate_subject`. Change the period with `.latest_ttl(duration)`. To pin the
version for the life of the process, pass a very long one:

```rust,ignore
.latest_ttl(Duration::MAX)
```

`AutoRegister` and `LookupOnly` are unaffected.

## 4. Apicurio reports schema references

`ApicurioSchemaRegistry` returned every schema with empty `references`. It now
fills them, so Avro, JSON Schema and Protobuf schemas that reference others
decode without further settings. Each schema fetch costs one more request, sent
together with the content request. `dereference_references(true)` still works
and skips it.

`lookup_schema` with references used to report such a schema as not registered.
It now compares text and references against the newest 20 versions. If none
matches and older versions exist, it fails with `is_not_supported()`.

## 5. `CacheMiss` is non-exhaustive

A `match` on it needs a wildcard arm. `missing_schema_key()` and
`missing_subject()` are usually shorter.
