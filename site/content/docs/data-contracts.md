+++
title = "Kafka data contracts and schema rules in Rust"
description = "How does schemreg handle Confluent data-contract rules? It refuses schemas whose rules would apply, lets you opt out, and pins producers by metadata."
weight = 5
+++

A Confluent data contract attaches two things to a schema version:

- **Metadata**: tags and properties such as `major`. Clients select on it but
  never enforce it.
- **Rules**: executable steps, such as a CEL condition every record must meet,
  a field-encryption transform, or a JSONata migration between major versions.

schemreg reads both but does not execute rules. Instead, it **refuses** to
write or read through a schema whose rules would apply. A producer that skipped
an encryption rule would write plaintext where every other client writes
ciphertext, so failing closed is the only safe default.

## What gets refused?

| Rule mode | Producer | Consumer |
|---|---|---|
| `WRITE` | Refused | Allowed |
| `READ` | Allowed | Refused |
| `WRITEREAD` | Refused | Refused |
| `UPGRADE`, `DOWNGRADE`, `UPDOWN` (migration) | Allowed | Allowed |
| An unknown mode | Refused | Refused |
| Any mode with `disabled: true` | Allowed | Allowed |

Migration rules only run when a consumer reads across major versions, which no
codec here does. A refusal names the subject and every applicable rule:

```text
data-contract rules refused for subject 'orders-value': encryptPii (ENCRYPT TRANSFORM WRITE)
```

Check it with `err.is_rule_refused()`. It is never retryable. A refused
resolution is not cached: every later `encode` for that subject resolves again,
so a version registered without the rule is picked up without a restart.

### Which schema is checked?

The producer checks the schema it frames with, its **writer schema**:

| Resolution | Writer schema |
|---|---|
| `LookupOnly` | The registered version that matches the local schema |
| `UseLatestVersion`, `UseLatestWithMetadata` | The selected version |
| `AutoRegister` | The version just registered, which inherits rules from the previous version |

Under `AutoRegister`, checking the registered version costs one extra
by-ID request per subject, the first time only. `RulePolicy::Ignore` skips it.

The consumer checks the writer schema it fetches by ID or GUID. The Avro
decoder and the validating JSON decoder fetch it for every new ID. The
Protobuf decoder and the non-validating JSON decoder never fetch a writer
schema, so they cannot see read rules. Use the Avro or validating JSON decoder
where read rules matter.

## Opt out, explicitly

Where the rules are enforced elsewhere, for example by a Confluent client in
the same pipeline, opt out per codec:

```rust,ignore
use schemreg::RulePolicy;

let encoder = AvroSchemaEncoder::builder()
    .registry(registry)
    .schema(ORDER_SCHEMA)
    .rule_policy(RulePolicy::Ignore)
    .build()?;
```

`Ignore` logs a warning naming the skipped rules each time it resolves a
subject or fetches a schema, so the decision stays visible.

## Pin a producer to a major version

`SchemaResolution::UseLatestWithMetadata` selects the newest version whose
metadata matches every property you give, the same as Confluent's
`use.latest.with.metadata`. Producers stay on major version 2 while version 3
rolls out:

```rust,ignore
let encoder = AvroSchemaEncoder::builder()
    .registry(registry)
    .schema(ORDER_V2)
    .resolution(SchemaResolution::UseLatestWithMetadata)
    .latest_metadata("major", "2")
    .build()?;
```

`build()` fails if you select this mode without at least one property. The
selected version is cached per subject. Call `invalidate_subject` to pick up a
newer minor version.

## Register a schema with a contract

`ConfluentSchemaRegistry::register_schema_with_contract` sends metadata and a
rule set with the schema. Plain `register_schema` sends neither, and the
registry then carries over the previous version's contract.

```rust,ignore
use schemreg::{ContractMetadata, Rule, RuleKind, RuleMode, RuleSet};

let metadata = ContractMetadata::with_properties([("major", "2")]);
let rules = RuleSet::domain([
    Rule::new("checkQty", RuleKind::Condition, RuleMode::Write, "CEL").expr("message.qty > 0"),
]);
registry
    .register_schema_with_contract("orders-value", ORDER_V2, SchemaType::Avro, &[], Some(&metadata), Some(&rules))
    .await?;
```

Every fetched `Schema` exposes `metadata` and `rule_set`, so you can inspect a
contract before deciding on a policy.
