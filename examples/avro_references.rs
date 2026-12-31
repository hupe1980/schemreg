//! Avro schema references, on both sides of the wire.
//!
//! A schema that names a type defined in another subject —
//! `"type": "com.example.Address"` rather than the record spelled out inline —
//! is stored by the registry exactly as written, so it is not parseable on its
//! own. The definitions have to come from somewhere, and where depends on which
//! schema needs them:
//!
//! | Schema | Definitions come from |
//! |---|---|
//! | The encoder's schema | `dependencies`, supplied here |
//! | The writer schema a decoder fetched | the registry, walked automatically |
//! | The decoder's reader schema | `reader_dependencies`, supplied here |
//!
//! Run with:
//!
//! ```text
//! cargo run --example avro_references --features avro,testing
//! ```

use schemreg::EncodeTarget;
use schemreg::avro::{AvroSchemaDecoder, AvroSchemaEncoder};
use schemreg::testing::InMemoryRegistry;
use schemreg::types::{SchemaReference, SchemaType};
use serde::{Deserialize, Serialize};

// ── The schemas ───────────────────────────────────────────────────────────

const ADDRESS: &str = r#"{
    "type": "record", "name": "Address", "namespace": "com.example",
    "fields": [{"name": "city", "type": "string"}]
}"#;

const CUSTOMER: &str = r#"{
    "type": "record", "name": "Customer", "namespace": "com.example",
    "fields": [
        {"name": "name", "type": "string"},
        {"name": "home", "type": "com.example.Address"}
    ]
}"#;

/// What the producer writes: `Customer`, which itself references `Address`.
const ORDER: &str = r#"{
    "type": "record", "name": "Order", "namespace": "com.example",
    "fields": [
        {"name": "id", "type": "int"},
        {"name": "buyer", "type": "com.example.Customer"},
        {"name": "shipTo", "type": "com.example.Address"}
    ]
}"#;

/// What a later consumer expects: `shipTo` is gone and `note` is new with a
/// default. Still a referencing schema — a reader schema is allowed to look
/// exactly like the writer's.
const ORDER_READER: &str = r#"{
    "type": "record", "name": "Order", "namespace": "com.example",
    "fields": [
        {"name": "id", "type": "int"},
        {"name": "buyer", "type": "com.example.Customer"},
        {"name": "note", "type": "string", "default": "none"}
    ]
}"#;

// ── The Rust types ────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Address {
    city: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Customer {
    name: String,
    home: Address,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Order {
    id: i32,
    buyer: Customer,
    ship_to: Address,
}

/// The shape `ORDER_READER` resolves to.
#[derive(Debug, PartialEq, Deserialize)]
struct OrderView {
    id: i32,
    buyer: Customer,
    note: String,
}

// ── Main ──────────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // The shared types live under their own subjects, as a migration would
    // leave them.
    let registry = InMemoryRegistry::builder()
        .schema("address-value", ADDRESS, SchemaType::Avro)
        .schema_with_references(
            "customer-value",
            CUSTOMER,
            SchemaType::Avro,
            vec![SchemaReference::new(
                "com.example.Address",
                "address-value",
                1i32,
            )],
        )
        .build();

    // ── Producer ──────────────────────────────────────────────────────────
    //
    // `references` is what the registry stores so other consumers can resolve
    // the schema; `dependencies` is what the local Avro parser needs to
    // serialise a value. Order does not matter — [CUSTOMER, ADDRESS] would do
    // just as well.
    let encoder = AvroSchemaEncoder::builder()
        .registry(registry.clone())
        .schema(ORDER)
        .dependencies([ADDRESS, CUSTOMER])
        .references(vec![
            SchemaReference::new("com.example.Customer", "customer-value", 1i32),
            SchemaReference::new("com.example.Address", "address-value", 1i32),
        ])
        .build()?;

    let order = Order {
        id: 7,
        buyer: Customer {
            name: "Ada".into(),
            home: Address {
                city: "London".into(),
            },
        },
        ship_to: Address {
            city: "Cambridge".into(),
        },
    };

    let bytes = encoder
        .encode(&order, "orders", EncodeTarget::Value, ())
        .await?;
    println!("Encoded {} bytes with a referencing schema ✓", bytes.len());

    // ── Consumer A: the writer schema ─────────────────────────────────────
    //
    // Nothing to configure. The wire header names the schema, the registry
    // reports its `references`, and the decoder walks the closure —
    // Order → Customer → Address, each subject fetched once.
    let plain = AvroSchemaDecoder::new(registry.clone());
    let decoded: Order = plain.decode(bytes.clone()).await?;
    println!("Writer-schema decode: {decoded:?}");
    assert_eq!(decoded, order);

    // ── Consumer B: a reader schema, which also has references ────────────
    //
    // The reader schema is local — the registry has never seen it and cannot
    // say where its references live, so its definitions are supplied here.
    // Order-free, and the set has to be complete: Customer needs Address.
    let resolving = AvroSchemaDecoder::builder()
        .registry(registry.clone())
        .reader_schema(ORDER_READER)
        .reader_dependencies([CUSTOMER, ADDRESS])
        .build()?;

    let decoded: OrderView = resolving.decode(bytes).await?;
    println!("Reader-schema decode: {decoded:?}");
    assert_eq!(
        decoded,
        OrderView {
            id: 7,
            buyer: order.buyer,
            note: "none".into(),
        }
    );
    println!("  `shipTo` dropped, `note` defaulted, `buyer` still resolved ✓");

    // ── What a mistake looks like ─────────────────────────────────────────
    //
    // An incomplete set fails at build(), naming the type and the list that
    // should hold it — not on the first message.
    let err = AvroSchemaDecoder::builder()
        .registry(registry)
        .reader_schema(ORDER_READER)
        .reader_dependencies([CUSTOMER]) // Customer needs Address
        .build()
        .expect_err("an incomplete dependency set must not build");
    println!("\nIncomplete reader dependencies:\n  {err}");

    Ok(())
}
