//! Run with cargo run --locked --features avro --example first_record
mod support;

use schemreg::{
    AvroSchemaDecoder, AvroSchemaEncoder, EncodeTarget, Result, SchemaResolution, SchemaType,
    WireRecord,
};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, atomic::Ordering};

const SCHEMA: &str = r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"long"}]}"#;

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Order {
    id: i64,
}

#[tokio::main]
async fn main() -> Result<()> {
    // Replace this stub with your registry client. Pre-register orders-value.
    let registry = Arc::new(support::Registry::new(SchemaType::Avro, SCHEMA));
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
    let bytes = encoder.try_encode_ser(&order, "orders", side)?;
    assert_eq!(decoder.try_decode_de::<Order>(bytes)?, order);
    let framed = encoder.try_encode_ser_with_header(&order, "orders", side)?;
    let record = WireRecord::from_headers(
        side,
        framed.payload,
        [(framed.header_name, framed.header_value)],
    );
    assert_eq!(decoder.try_decode_de::<Order>(record.clone())?, order);
    assert_eq!(registry.reads.load(Ordering::Relaxed), 2);

    // Recover outside the synchronous hook. A missing registration propagates.
    decoder.clear_cache();
    if let Err(miss) = decoder.try_decode_de::<Order>(record.clone()) {
        let Some(writer) = miss.missing_schema_key() else {
            return Err(miss);
        };
        decoder.prepare(writer).await?;
        assert_eq!(decoder.try_decode_de::<Order>(record)?, order);
    }

    encoder.invalidate_subject("orders-value");
    let miss = encoder.try_encode_ser(&order, "orders", side).unwrap_err();
    assert_eq!(miss.missing_subject(), Some("orders-value"));
    encoder.prepare("orders", side).await?;
    encoder.try_encode_ser(&order, "orders", side)?;
    assert_eq!(registry.reads.load(Ordering::Relaxed), 4);
    println!(
        "orders-value · schema {key} · prefix and header round trips passed · zero registrations"
    );
    Ok(())
}
