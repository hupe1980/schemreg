//! Run with cargo run --locked --features avro,testing --example first_record

use bytes::Bytes;
use schemreg::testing::InMemoryRegistry;
use schemreg::{
    AvroSchemaDecoder, AvroSchemaEncoder, EncodeTarget, Result, SchemaIdPlacement,
    SchemaResolution, SchemaType, WireRecord,
};
use serde::{Deserialize, Serialize};

const SCHEMA: &str = r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"long"}]}"#;

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Order {
    id: i64,
}

#[tokio::main]
async fn main() -> Result<()> {
    // Replace this with your registry client. Pre-register orders-value.
    let registry = InMemoryRegistry::builder()
        .schema("orders-value", SCHEMA, SchemaType::Avro)
        .read_only(true)
        .build();
    let encoder = AvroSchemaEncoder::builder()
        .registry(registry.clone())
        .schema(SCHEMA)
        .resolution(SchemaResolution::LookupOnly)
        .build()?;
    let decoder = AvroSchemaDecoder::new(registry.clone());
    let order = Order { id: 7 };
    let side = EncodeTarget::Value;
    let key = encoder.prepare("orders", side).await?;
    decoder.prepare(key).await?;

    // No network access from here through the two round trips.
    let bytes = encoder.try_encode(&order, "orders", side, ())?;
    assert_eq!(decoder.try_decode::<Order>(bytes)?, order);

    // Header placement: the identifier goes into the record's header list.
    let header_encoder = AvroSchemaEncoder::builder()
        .registry(registry.clone())
        .schema(SCHEMA)
        .resolution(SchemaResolution::LookupOnly)
        .placement(SchemaIdPlacement::Header)
        .build()?;
    header_encoder.prepare("orders", side).await?;
    let mut headers: Vec<(String, Bytes)> = Vec::new();
    let payload = header_encoder.try_encode(&order, "orders", side, &mut headers)?;
    let record = WireRecord::from_headers(side, payload, &headers);
    assert_eq!(decoder.try_decode::<Order>(record.clone())?, order);
    assert_eq!(registry.counters().total_attempts(), 3);

    // Recover outside the synchronous hook. A missing registration propagates.
    decoder.clear_cache();
    if let Err(miss) = decoder.try_decode::<Order>(record.clone()) {
        let Some(writer) = miss.missing_schema_key() else {
            return Err(miss);
        };
        decoder.prepare(writer).await?;
        assert_eq!(decoder.try_decode::<Order>(record)?, order);
    }

    encoder.invalidate_subject("orders-value");
    let miss = encoder.try_encode(&order, "orders", side, ()).unwrap_err();
    assert_eq!(miss.missing_subject(), Some("orders-value"));
    encoder.prepare("orders", side).await?;
    encoder.try_encode(&order, "orders", side, ())?;
    assert_eq!(registry.counters().total_attempts(), 5);
    println!(
        "orders-value · schema {key} · prefix and header round trips passed · zero registrations"
    );
    Ok(())
}
