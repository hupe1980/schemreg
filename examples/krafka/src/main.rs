//! A krafka `Serializer` over a schemreg encoder.
//!
//! krafka's serializer hook is synchronous; schemreg's encoders resolve a
//! subject asynchronously once (`prepare`) and frame every record after that
//! with `try_encode`, which never touches the registry. This example runs the
//! adapter against an in-memory registry, so it needs no broker:
//!
//! ```sh
//! cargo run --manifest-path examples/krafka/Cargo.toml
//! ```
//!
//! With a live cluster, hand the serializer to krafka's `TypedProducer`:
//!
//! ```rust,ignore
//! let producer: TypedProducer<str, Order> =
//!     TypedProducer::new(kafka.producer().build().await?, StringSerializer, serializer);
//! producer.send("orders", Some("order-1"), Some(&order)).await?;
//! ```

use std::sync::Arc;

use bytes::Bytes;
use krafka::Headers;
use krafka::serdes::Serializer;
use schemreg::{
    AvroSchemaDecoder, AvroSchemaEncoder, EncodeTarget, Result, Schema, SchemaId, SchemaReference,
    SchemaRegError, SchemaRegistryClient, SchemaType, SchemaVersion, WireRecord,
};

const ORDER_SCHEMA: &str = r#"{"type":"record","name":"Order","namespace":"shop",
    "fields":[{"name":"id","type":"string"},{"name":"quantity","type":"int"}]}"#;

#[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
struct Order {
    id: String,
    quantity: i32,
}

// ── The adapter: this is all the glue a krafka producer needs ─────────────

/// Frames values with a schemreg encoder inside krafka's synchronous hook.
struct AvroSerializer<C> {
    encoder: AvroSchemaEncoder<C>,
    /// Put the schema ID in a Kafka header instead of a payload prefix.
    header: bool,
}

impl<T, C> Serializer<T> for AvroSerializer<C>
where
    T: serde::Serialize,
    C: SchemaRegistryClient,
{
    fn serialize(&self, topic: &str, headers: &mut Headers, value: &T) -> krafka::Result<Bytes> {
        let failed = |e: SchemaRegError| krafka::KrafkaError::serialization(e.to_string());
        if self.header {
            let framed = self
                .encoder
                .try_encode_ser_with_header(value, topic, EncodeTarget::Value)
                .map_err(failed)?;
            headers.push((framed.header_name.into(), Some(framed.header_value)));
            Ok(framed.payload)
        } else {
            self.encoder
                .try_encode_ser(value, topic, EncodeTarget::Value)
                .map_err(failed)
        }
    }
}

// ── An in-memory registry, standing in for Confluent Schema Registry ──────

struct InMemory(Arc<Schema>);

impl SchemaRegistryClient for InMemory {
    async fn get_schema_by_id(&self, _: SchemaId) -> Result<Arc<Schema>> {
        Ok(Arc::clone(&self.0))
    }
    async fn get_latest_schema(&self, _: &str) -> Result<Arc<Schema>> {
        Ok(Arc::clone(&self.0))
    }
    async fn get_schema_by_version(&self, _: &str, _: SchemaVersion) -> Result<Arc<Schema>> {
        Ok(Arc::clone(&self.0))
    }
    async fn register_schema(
        &self,
        _: &str,
        _: &str,
        _: SchemaType,
        _: &[SchemaReference],
    ) -> Result<SchemaId> {
        Ok(SchemaId::new(1))
    }
}

#[tokio::main]
async fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let registry = Arc::new(InMemory(Arc::new(Schema::new(
        1u32,
        SchemaType::Avro,
        ORDER_SCHEMA,
    ))));
    let order = Order {
        id: "order-1".into(),
        quantity: 3,
    };

    for header in [false, true] {
        let encoder = AvroSchemaEncoder::builder()
            .registry(Arc::clone(&registry))
            .schema(ORDER_SCHEMA)
            .build()?;

        // Startup: resolve the subject once, asynchronously.
        encoder.prepare("orders", EncodeTarget::Value).await?;
        let serializer = AvroSerializer { encoder, header };

        // Per record, inside krafka: synchronous, no registry round-trip.
        let mut headers = Headers::new();
        let payload = serializer.serialize("orders", &mut headers, &order)?;
        println!("header placement: {header:5}  payload: {payload:02x?}");

        // A consumer decodes it back, header-first.
        let record = WireRecord::from_headers(
            EncodeTarget::Value,
            payload,
            headers
                .iter()
                .filter_map(|(k, v)| Some((k.as_str(), v.as_ref()?.as_ref()))),
        );
        let decoded: Order = AvroSchemaDecoder::new(Arc::clone(&registry))
            .decode_de(record)
            .await?;
        assert_eq!(decoded, order);
    }
    println!("✓ krafka Serializer round-trip");
    Ok(())
}
