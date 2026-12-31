//! End-to-end Avro encode → Confluent wire format → decode round-trip.
//!
//! Runs offline against `InMemoryRegistry`. Swap it for
//! `ConfluentSchemaRegistry::builder()…` to use a real registry.
//!
//! Run with:
//!
//! ```text
//! cargo run --example avro_roundtrip --features avro,testing
//! ```

use apache_avro::types::Value;
use schemreg::EncodeTarget;
use schemreg::avro::{AvroSchemaDecoder, AvroSchemaEncoder};
use schemreg::testing::InMemoryRegistry;
use serde::{Deserialize, Serialize};

// ── Main ──────────────────────────────────────────────────────────────────

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Order {
    id: i32,
    item: String,
    amount: f64,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let schema_json = r#"{
        "type": "record",
        "name": "Order",
        "namespace": "com.example",
        "fields": [
            {"name": "id",     "type": "int"},
            {"name": "item",   "type": "string"},
            {"name": "amount", "type": "double"}
        ]
    }"#;

    let registry = InMemoryRegistry::new();
    let encoder = AvroSchemaEncoder::builder()
        .registry(registry.clone())
        .schema(schema_json)
        .build()?;
    let decoder = AvroSchemaDecoder::new(registry);

    // ── Typed: any T: Serialize in, any T: DeserializeOwned out ───────────
    let order = Order {
        id: 1001,
        item: "Widget".into(),
        amount: 19.99,
    };
    println!("Encoding: {order:?}");
    // `()`: this record carries no headers; the schema id goes in the prefix.
    let bytes = encoder
        .encode(&order, "orders", EncodeTarget::Value, ())
        .await?;
    println!(
        "Framed bytes ({} total): magic={:#04x} schema_id={}",
        bytes.len(),
        bytes[0],
        u32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]])
    );
    let decoded: Order = decoder.decode(bytes).await?;
    println!("Decoded:  {decoded:?}");
    assert_eq!(order, decoded, "round-trip mismatch");
    println!("Typed round-trip OK ✓");

    // ── Generic: apache_avro's Value when no Rust type fits ───────────────
    let value = Value::Record(vec![
        ("id".into(), Value::Int(2002)),
        ("item".into(), Value::String("Gadget".into())),
        ("amount".into(), Value::Double(49.95)),
    ]);
    let bytes = encoder
        .encode_value(value.clone(), "orders", EncodeTarget::Value, ())
        .await?;
    let decoded = decoder.decode_value(bytes).await?;
    println!("Value round-trip: {decoded:?}");
    assert_eq!(value, decoded);
    println!("Value round-trip OK ✓");

    Ok(())
}
