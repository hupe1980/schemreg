//! End-to-end JSON Schema encode/decode example using an in-memory registry.
//!
//! Run with:
//! ```bash
//! cargo run --example json_roundtrip --features json,testing
//! ```

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use schemreg::EncodeTarget;
use schemreg::json::{JsonSchemaDecoder, JsonSchemaEncoder};
use schemreg::testing::InMemoryRegistry;

// ── Domain types ──────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Order {
    id: i64,
    item: String,
    price: f64,
}

// ── JSON Schema ───────────────────────────────────────────────────────────

const ORDER_SCHEMA: &str = r#"{
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "title": "Order",
    "type": "object",
    "properties": {
        "id":    { "type": "integer", "minimum": 1 },
        "item":  { "type": "string",  "minLength": 1 },
        "price": { "type": "number",  "minimum": 0 }
    },
    "required": ["id", "item", "price"],
    "additionalProperties": false
}"#;

// ── Main ──────────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    println!("=== schemreg JSON Schema round-trip example ===\n");

    let registry = InMemoryRegistry::new();

    // ── 1. Build encoder ─────────────────────────────────────────────────

    let encoder = JsonSchemaEncoder::builder()
        .registry(registry.clone())
        .schema(ORDER_SCHEMA)
        .build()?;

    println!("Encoder built (schema compiled + ready for registration).\n");

    // ── 2. Encode a valid order ───────────────────────────────────────────

    let order = Order {
        id: 1001,
        item: "Sprocket".to_string(),
        price: 4.99,
    };

    println!("Encoding: {order:?}");
    let framed = encoder
        .encode(&order, "orders", EncodeTarget::Value, ())
        .await?;

    let schema_id = u32::from_be_bytes([framed[1], framed[2], framed[3], framed[4]]);
    println!(
        "Framed:   {} bytes  magic=0x{:02X}  schema_id={schema_id}",
        framed.len(),
        framed[0]
    );

    // ── 3. Attempt to encode an invalid order (validation error) ──────────

    println!("\nAttempting to encode an invalid value (price is negative)…");
    let bad_value = json!({"id": 1, "item": "Bad", "price": -1.0});
    match encoder
        .encode(&bad_value, "orders", EncodeTarget::Value, ())
        .await
    {
        Err(e) => println!("  ✓ Correctly rejected: {e}"),
        Ok(_) => panic!("should have been rejected"),
    }

    // ── 4. Decode ─────────────────────────────────────────────────────────

    let decoder = JsonSchemaDecoder::new(registry.clone());
    let decoded: Order = decoder.decode(framed.clone()).await?;
    println!("\nDecoded:  {decoded:?}");
    assert_eq!(order, decoded, "round-trip must be lossless");
    println!("✓ Round-trip verified.");

    // ── 5. Decode to raw serde_json::Value ────────────────────────────────

    let raw_value: Value = decoder.decode(framed.clone()).await?;
    println!("\nDecoded as Value: {raw_value}");

    // ── 6. Decode with validation enabled ────────────────────────────────

    let strict_decoder = JsonSchemaDecoder::builder()
        .registry(registry.clone())
        .validate(true)
        .build()?;
    let validated: Order = strict_decoder.decode(framed).await?;
    assert_eq!(order, validated);
    println!("✓ Strict (validate-on-decode) round-trip verified.");

    // ── 7. Key subject ────────────────────────────────────────────────────

    let key_framed = encoder
        .encode(&order, "orders", EncodeTarget::Key, ())
        .await?;
    let key_schema_id =
        u32::from_be_bytes([key_framed[1], key_framed[2], key_framed[3], key_framed[4]]);
    println!("\nKey encode:  schema_id={key_schema_id} (same schema, so the same id as the value)");
    assert_eq!(
        schema_id, key_schema_id,
        "a registry assigns one id per schema, not per subject"
    );

    println!("\nAll assertions passed. Done.");
    Ok(())
}
