//! End-to-end Avro encode → Confluent wire format → decode round-trip.
//!
//! This example uses an in-memory mock registry so no external Schema Registry
//! is needed. Swap `MockRegistry` for `ConfluentSchemaRegistry::builder()…`
//! to run against a real registry.
//!
//! Run with:
//!
//! ```text
//! cargo run --example avro_roundtrip --features avro
//! ```

use apache_avro::types::Value;
use schemreg::avro::{AvroSchemaDecoder, AvroSchemaEncoder};
use schemreg::traits::SchemaRegistryClient;
use schemreg::types::{Schema, SchemaId, SchemaReference, SchemaType, SchemaVersion};
use schemreg::{EncodeTarget, Result, SchemaRegError};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

// ── In-memory mock registry ───────────────────────────────────────────────

#[derive(Clone, Default)]
struct MockRegistry {
    inner: Arc<Mutex<MockInner>>,
}

#[derive(Default)]
struct MockInner {
    next_id: u32,
    /// subject → schema_id
    subjects: HashMap<String, SchemaId>,
    /// schema_id → schema text
    schemas: HashMap<SchemaId, String>,
}

impl SchemaRegistryClient for MockRegistry {
    async fn get_schema_by_id(&self, id: SchemaId) -> Result<Arc<Schema>> {
        let inner = self.inner.lock().unwrap();
        inner
            .schemas
            .get(&id)
            .map(|def| Arc::new(Schema::new(id, SchemaType::Avro, def.clone())))
            .ok_or_else(|| SchemaRegError::invalid_state(format!("schema {id} not found")))
    }

    async fn get_latest_schema(&self, _subject: &str) -> Result<Arc<Schema>> {
        Err(SchemaRegError::not_supported("not implemented in mock"))
    }

    async fn get_schema_by_version(
        &self,
        _subject: &str,
        _version: SchemaVersion,
    ) -> Result<Arc<Schema>> {
        Err(SchemaRegError::not_supported("not implemented in mock"))
    }

    async fn register_schema(
        &self,
        subject: &str,
        schema: &str,
        schema_type: SchemaType,
        _references: &[SchemaReference],
    ) -> Result<SchemaId> {
        let _ = schema_type;
        let mut inner = self.inner.lock().unwrap();
        if let Some(&id) = inner.subjects.get(subject) {
            return Ok(id);
        }
        inner.next_id += 1;
        let id = SchemaId::from(inner.next_id);
        inner.subjects.insert(subject.to_string(), id);
        inner.schemas.insert(id, schema.to_string());
        Ok(id)
    }
}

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

    let registry = MockRegistry::default();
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
