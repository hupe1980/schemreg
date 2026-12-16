+++
title = "Test Kafka producers with an in-memory registry"
description = "Test Rust Kafka producers and consumers offline with an in-memory schema registry: prove a producer never writes and rehearse registry failures."
weight = 13
+++

The `testing` feature adds [`InMemoryRegistry`], a schema registry that lives
in your test process. It implements every `SchemaRegistryClient` method with
Confluent semantics, so your encoders and decoders run unchanged in a plain
`#[tokio::test]`, without Docker or a network.

```toml
[dev-dependencies]
schemreg = { version = "0.12", features = ["avro", "testing"] }
```

[`InMemoryRegistry`]: https://docs.rs/schemreg/latest/schemreg/testing/struct.InMemoryRegistry.html

## Round-trip a record

```rust,ignore
use schemreg::testing::InMemoryRegistry;
use schemreg::{AvroSchemaDecoder, AvroSchemaEncoder, EncodeTarget};

#[tokio::test]
async fn orders_round_trip() -> schemreg::Result<()> {
    let registry = InMemoryRegistry::new();
    let encoder = AvroSchemaEncoder::builder()
        .registry(registry.clone())
        .schema(ORDER_SCHEMA)
        .build()?;
    let bytes = encoder.encode(&order, "orders", EncodeTarget::Value, ()).await?;

    let decoder = AvroSchemaDecoder::new(registry);
    let decoded: Order = decoder.decode(bytes).await?;
    assert_eq!(decoded, order);
    Ok(())
}
```

Clones share state, so a producer and a consumer built from clones of one
registry see the same subjects.

## Prove a producer never writes

Preload the schemas that CI would register, switch the registry to read-only,
and count the calls:

```rust,ignore
use schemreg::testing::{InMemoryRegistry, Operation};
use schemreg::{SchemaResolution, SchemaType};

let registry = InMemoryRegistry::builder()
    .schema("orders-value", ORDER_SCHEMA, SchemaType::Avro)
    .read_only(true)
    .build();

let encoder = AvroSchemaEncoder::builder()
    .registry(registry.clone())
    .schema(ORDER_SCHEMA)
    .resolution(SchemaResolution::LookupOnly)
    .build()?;
encoder.prepare("orders", EncodeTarget::Value).await?;

let counters = registry.counters();
assert_eq!(counters.writes(), 0);
assert_eq!(counters.attempts(Operation::LookupSchema), 1);
```

In read-only mode every mutating call fails with a permanent authorization
error, as a registry with read-only credentials would. A producer accidentally
left on `AutoRegister` fails the test instead of passing quietly.

## Rehearse registry failures

`fail_next` queues the error a real registry would send. Each queued failure is
consumed by the first matching call, optionally scoped to one operation:

```rust,ignore
use schemreg::testing::{FailureClass, Operation};

registry.fail_next(FailureClass::Unavailable, Some(Operation::GetSchemaById));
let err = decoder.decode(bytes.clone()).await.unwrap_err();
assert!(err.is_retryable());

// The failure is not cached: the next call succeeds.
let order: Order = decoder.decode(bytes).await?;
```

| `FailureClass` | Registry answer | Predicate |
|---|---|---|
| `Throttled` | HTTP 429, code 42901 | `is_retryable()` |
| `Unavailable` | HTTP 503, code 50003 | `is_retryable()` |
| `ServerError` | HTTP 500, code 50001 | `is_retryable()` |
| `Network` | Connection failure | `is_retryable()`, `is_network_error()` |
| `NotFound` | HTTP 404, code 40401 | `is_not_found()` |
| `Unauthorized` | HTTP 401 | `is_auth_error()` |
| `Incompatible` | HTTP 409, code 40901 | `is_incompatible()` |

Each class produces the same status, error code and predicates as the
Confluent client returns for that answer. The in-memory registry has no retry
loop, so each queued failure reaches your code directly. Use `fail_next_with`
for an error of your own.

## Other controls

| Method | Use it to |
|---|---|
| `set_compatibility_verdict(subject, bool)` | Make `check_compatibility` answer as your CI gate expects |
| `builder().schema_with_references(…)` | Preload a schema that references others |
| `builder().schema_with_contract(…)` | Preload a schema with [data-contract](@/docs/data-contracts.md) metadata and rules |
| `builder().guids(false)` | Behave like a registry without schema GUIDs |
| `register_schema_with_contract(…)` | Register a new version with a contract during a test |

The registry is for tests only. Its state lives in the process and is never
persisted.
