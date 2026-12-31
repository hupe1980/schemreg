+++
title = "Kafka data contracts and CEL rules in Rust"
description = "Run Confluent data-contract CEL conditions on Avro, JSON and Protobuf records in Rust, and refuse schemas whose rules, such as encryption, cannot run."
weight = 6
+++

A Confluent data contract attaches two things to a schema version:

- **Metadata**: tags and properties such as `major`. Clients select on it but
  never enforce it.
- **Rules**: executable steps, such as a CEL condition every record must meet,
  a field-encryption transform, or a JSONata migration between major versions.

With the `cel` feature, the Avro, JSON and Protobuf codecs run **CEL
conditions**. A codec **refuses** a schema with any other rule that would apply.
A producer that skipped an encryption rule would write plaintext where every
other client writes ciphertext, so failing closed is the only safe default.

```toml
schemreg = { version = "0.13", features = ["avro", "confluent", "cel"] }
```

There is nothing else to set up. A record that breaks a condition fails:

```rust,ignore
// The registered schema carries: message.qty > 0
match encoder.encode(&order, "orders", EncodeTarget::Value, ()).await {
    Ok(payload) => producer.send(payload).await?,
    Err(e) if e.is_rule_violated() => set_aside(order, e),   // a bad record
    Err(e) => return Err(e.into()),                          // a bad setup
}
```

```text
data-contract rule 'checkQty' violated for subject 'orders-value': the condition is false
```

The message names the rule, never its expression or a value from the record.

## What runs and what is refused?

| Rule | With `cel` | Without |
|---|---|---|
| `CEL` condition, typed codec | Runs | Refused |
| `CEL` condition, `ConfluentSchemaEncoder` or `WireFormatDecoder` | Refused: they do not read the record | Refused |
| `CEL_FIELD`, `ENCRYPT`, `JSONATA`, any transform | Refused | Refused |
| Encoding rules (`encodingRules`), such as payload encryption | Refused | Refused |
| Unknown kind or mode | Refused | Refused |
| Migration rules (`UPGRADE`, `DOWNGRADE`, `UPDOWN`) | Skipped | Skipped |
| `disabled: true`, or a rule set with `enableAt` of `GATEWAY` or `NONE` | Skipped | Skipped |

`WRITE` rules concern producers, `READ` rules consumers, `WRITEREAD` rules both.
Migration rules only matter when a consumer reads across major versions, which
no codec here does.

A refusal names every rule that cannot run and why:

```text
data-contract rules refused for subject 'orders-value': encryptPii (ENCRYPT TRANSFORM WRITE): this crate runs only CEL conditions
```

Check it with `err.is_rule_refused()`. It is never retryable. A refused
resolution is not cached: every later `encode` for that subject resolves again,
so a version registered without the rule is picked up without a restart.

`ProtobufSchemaDecoder` needs `expected_descriptor` on its builder to run
conditions, because the framing does not say what the fields are.
`DynamicProtobufDecoder` needs nothing.

## How conditions behave

`message` is the record, as it is on the wire.

| Written as | Means |
|---|---|
| `message.qty > 0` | Must be true for every record |
| `message.type == 'refund'; message.amount < 0` | Guard and condition: checked only for refunds |
| `has(message.email)` | JSON: the key exists. Protobuf: the field is set |
| `message.note == null` | An Avro null union branch, a JSON null or an unset Protobuf wrapper |
| `message.id.matches('^o-[0-9]+$')` | A regular expression, without look-around or back-references |

- **Failures.** A condition that cannot be evaluated has failed: a missing key,
  a wrong type, a division by zero. A guard that reads a missing key skips the
  record, as in Confluent's clients.
- **Actions.** `onFailure` can be `ERROR` (the default), `DLQ` or `NONE`. Both
  `ERROR` and `DLQ` fail the call. schemreg has no producer, so sending the
  record to a dead-letter topic is yours to do; the error's `action` field says
  what the rule asked for. `NONE` lets the record through.
- **Null records** are not checked.
- **Reader schemas.** A decoder checks the record with the fields its writer
  used, before Avro schema resolution.

Rules that could never run are refused at `prepare`, before the first record:
an unknown variable or function, an invalid regular expression, nesting beyond
24 levels. A misspelled **field** is not among them, because records may lack a
field for good reason. In a condition it fails every record. In a guard it skips
every record, so the rule never applies: test each guard with a record it should
select.

Three differences from Confluent's Java client:

- **Times and decimals are not supported.** A condition that uses `now`,
  `timestamp()` or `duration()`, or reads a field of such a type or a decimal,
  is refused. The CEL library's only time backend is
  [unmaintained](https://rustsec.org/advisories/RUSTSEC-2026-0543).
- **Confluent's own functions** such as `isEmail()` are not available.
- **A guard with a mistake fails.** Java skips the condition when its guard
  fails for any reason. Here only a missing key does that.

### What does it cost?

Nothing for a schema without rules. Conditions are compiled once per schema, on
a short-lived thread. Each record is then converted for CEL; Avro and Protobuf
records are decoded once more, so that the rule sees exactly what is written.
A record may take 100,000 loop steps.

### Which schema is checked?

The producer checks the schema it frames with, its **writer schema**:

| Resolution | Writer schema |
|---|---|
| `LookupOnly` | The registered version that matches the local schema |
| `UseLatestVersion`, `UseLatestWithMetadata` | The selected version |
| `AutoRegister` | The version just registered, which inherits rules from the previous version |

Under `AutoRegister`, checking the registered version costs one extra
by-ID request per subject, the first time only. `RulePolicy::Ignore` skips it.

Every decoder reads the rules of the writer schema it fetches by ID or GUID,
once per identifier. That includes the Protobuf decoder and the JSON decoder without
validation, which need the schema only for this check. With
`RulePolicy::Ignore` those two never call the registry.

`WireFormatDecoder` applies the same default to the schema it returns. Since
it hands you the metadata and rules, `RulePolicy::Ignore` is the setting for
code that executes the rules itself.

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

A codec that ignores rules logs a warning naming them each time it resolves a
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
selected version is cached per subject and looked up again after `latest_ttl`,
one minute by default, so a new minor version is
[picked up without a restart](@/docs/producers.md#resolution-is-cached-per-subject).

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
