//! Example: Confluent Schema Registry encode → decode round-trip.
//!
//! This example demonstrates:
//!
//! 1. Building a [`ConfluentSchemaRegistry`] client
//! 2. Wrapping it with a [`CachedSchemaRegistry`] for in-flight coalescing
//! 3. Building a [`ConfluentSchemaEncoder`] to frame producer payloads
//! 4. Building a [`WireFormatDecoder`] to strip the frame on the consumer side
//! 5. Performing a full encode → decode round-trip **without a live registry**
//!    using `InMemoryRegistry`
//!
//! # Running
//!
//! ```text
//! cargo run --example confluent_encode_decode --features confluent,testing
//! ```
//!
//! To point at a real Confluent-compatible registry:
//!
//! ```text
//! SCHEMA_REGISTRY_URL=http://localhost:8081 \
//! cargo run --example confluent_encode_decode --features confluent,testing
//! ```

#[cfg(not(all(feature = "confluent", feature = "testing")))]
fn main() {
    eprintln!(
        "This example requires the `confluent` and `testing` Cargo features.\n\
         Run with:  cargo run --example confluent_encode_decode --features confluent,testing"
    );
}

#[cfg(all(feature = "confluent", feature = "testing"))]
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    use std::sync::Arc;

    use bytes::Bytes;
    use schemreg::{
        CachedSchemaRegistry, EncodeTarget, SchemaType, SubjectNameStrategy,
        confluent::ConfluentSchemaEncoder, decoder::WireFormatDecoder, testing::InMemoryRegistry,
    };

    init_tracing();

    // ── 1. Registry, wrapped with a shared cache ──────────────────────────
    //
    // Replace `InMemoryRegistry` with:
    //   ConfluentSchemaRegistry::new(url)?
    //   ConfluentSchemaRegistry::builder().url(url).basic_auth(u, p).build()?

    let cached = Arc::new(CachedSchemaRegistry::new(InMemoryRegistry::new()));

    // ── 2. Build encoder and decoder ───────────────────

    const AVRO_ORDER_SCHEMA: &str = r#"{
        "type": "record",
        "name": "Order",
        "namespace": "com.example",
        "fields": [
            {"name": "order_id",   "type": "string"},
            {"name": "amount_usd", "type": "double"},
            {"name": "currency",   "type": "string"}
        ]
    }"#;

    let encoder = ConfluentSchemaEncoder::builder()
        .registry(&*cached)
        .schema(AVRO_ORDER_SCHEMA, SchemaType::Avro)
        .strategy(SubjectNameStrategy::TopicName)
        .build()?;

    // WireFormatDecoder fetches schema metadata from the same cache so it can
    // correctly strip Protobuf message-index arrays and populate schema_metadata.
    let decoder = WireFormatDecoder::confluent(Arc::clone(&cached));

    let topic = "orders";
    // Tiny synthetic Avro binary: UTF-8 string "order-1"
    let raw_payload = Bytes::from_static(b"\x0eorder-1");

    println!("\n=== Confluent encode -> decode round-trip ===\n");
    println!(
        "Raw payload:   {} bytes  {:02X?}",
        raw_payload.len(),
        &raw_payload[..]
    );

    let framed = encoder
        .encode(raw_payload.clone(), topic, EncodeTarget::Value, ())
        .await?;
    let schema_id = u32::from_be_bytes([framed[1], framed[2], framed[3], framed[4]]);
    println!(
        "Framed:        {} bytes  magic=0x{:02X} schema_id={}",
        framed.len(),
        framed[0],
        schema_id,
    );

    // ── 3. Decode via WireFormatDecoder ───────────────────────────────────

    let msg = decoder.decode(framed.clone()).await?;
    println!(
        "Decoded:       {} bytes  format={:?}",
        msg.payload.len(),
        msg.schema_format
    );
    assert_eq!(
        msg.payload, raw_payload,
        "decoded bytes must match original payload"
    );
    println!("Round-trip verified.");

    // ── 4. Second encode reuses cached schema ID ──────────────────────────

    let framed2 = encoder
        .encode(raw_payload.clone(), topic, EncodeTarget::Value, ())
        .await?;
    assert_eq!(framed, framed2, "same schema ID must be reused");
    println!("Schema ID cached - no extra registry call.");

    // ── 5. Non-Confluent payload passes through the decoder unchanged ─────

    let plain = Bytes::from_static(b"plain text, no framing");
    let pass = decoder.decode(plain.clone()).await?;
    assert_eq!(pass.payload, plain);
    println!("Non-Confluent payload passed through unchanged.");

    println!("\nCache stats: {} schemas cached.", cached.cache_len());
    println!("\n=== All assertions passed ===\n");
    Ok(())
}

#[cfg(all(feature = "confluent", feature = "testing"))]
fn init_tracing() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "schemreg=debug".parse().unwrap()),
        )
        .try_init();
}
