//! A krafka `Serializer` and `TypedDeserializer` over schemreg.
//!
//! krafka's serializer hook is synchronous and hands over the record's header
//! list; schemreg's encoders resolve a subject asynchronously once (`prepare`)
//! and frame every record after that with `try_encode`, which never touches
//! the registry and takes that same header list. Passing it through is what
//! keeps a record's headers honest: an encoder writing a prefix removes a
//! stale schema-id header the application copied from an upstream record, and
//! one writing a header replaces it. This example runs against an in-memory
//! registry, so it needs no broker:
//!
//! ```sh
//! cargo run --manifest-path examples/krafka/Cargo.toml
//! ```
//!
//! With a live cluster, hand the serializer to krafka's `TypedProducer`, and
//! the deserializer to the consumer's `typed`:
//!
//! ```rust,ignore
//! let producer: TypedProducer<str, Order> =
//!     TypedProducer::new(kafka.producer().build().await?, StringSerializer, serializer);
//! producer.send("orders", Some("order-1"), Some(&order)).await?;
//!
//! let orders = consumer.typed(Ok, deserializer);
//! while let Some(record) = orders.recv().await? { /* record.value: Option<Order> */ }
//! ```

use std::marker::PhantomData;
use std::sync::Arc;

use bytes::Bytes;
use krafka::Headers;
use krafka::serdes::{Serializer, TypedDeserializer};
use schemreg::{
    AvroSchemaDecoder, AvroSchemaEncoder, EncodeTarget, RecordHeaders, Result, Schema, SchemaId,
    SchemaIdPlacement, SchemaReference, SchemaRegError, SchemaRegistryClient, SchemaType,
    SchemaVersion, WireRecord,
};
use serde::{Serialize, de::DeserializeOwned};

const ORDER_SCHEMA: &str = r#"{"type":"record","name":"Order","namespace":"shop",
    "fields":[{"name":"id","type":"string"},{"name":"quantity","type":"int"}]}"#;

#[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
struct Order {
    id: String,
    quantity: i32,
}

// ── The adapters: this is all the glue krafka needs ───────────────────────

fn failed(e: SchemaRegError) -> krafka::KrafkaError {
    krafka::KrafkaError::serialization(e.to_string())
}

/// Encodes record values inside krafka's synchronous hook. Where the schema
/// identifier goes — prefix or header — is the encoder's configuration.
struct AvroSerializer<C>(AvroSchemaEncoder<C>);

impl<T: Serialize, C: SchemaRegistryClient> Serializer<T> for AvroSerializer<C> {
    fn serialize(&self, topic: &str, headers: &mut Headers, value: &T) -> krafka::Result<Bytes> {
        self.0
            .try_encode(value, topic, EncodeTarget::Value, headers)
            .map_err(failed)
    }
}

/// Decodes record keys or values, header-first, exactly as Confluent's
/// deserializers do; fetches an unseen writer schema once.
struct AvroDeserializer<C, T>(AvroSchemaDecoder<C>, PhantomData<fn() -> T>);

impl<C, T> TypedDeserializer for AvroDeserializer<C, T>
where
    C: SchemaRegistryClient,
    T: DeserializeOwned + Send,
{
    type Output = T;

    async fn deserialize(
        &self,
        _topic: &str,
        headers: &Headers,
        payload: Bytes,
        is_key: bool,
    ) -> krafka::Result<T> {
        let target = EncodeTarget::from_is_key(is_key);
        let record = WireRecord::from_headers(target, payload, headers);
        self.0.decode(record).await.map_err(failed)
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
    let deserializer: AvroDeserializer<_, Order> =
        AvroDeserializer(AvroSchemaDecoder::new(Arc::clone(&registry)), PhantomData);

    for placement in [SchemaIdPlacement::Prefix, SchemaIdPlacement::Header] {
        let encoder = AvroSchemaEncoder::builder()
            .registry(Arc::clone(&registry))
            .schema(ORDER_SCHEMA)
            .placement(placement)
            .build()?;

        // Startup: resolve the subject once, asynchronously.
        encoder.prepare("orders", EncodeTarget::Value).await?;
        let serializer = AvroSerializer(encoder);

        // Headers copied from an upstream record — its schema-id header (id 99) too.
        let mut headers: Headers = vec![
            ("trace-id".into(), Some(Bytes::from_static(b"abc"))),
            (
                "__value_schema_id".into(),
                Some(Bytes::from_static(&[0, 0, 0, 0, 99])),
            ),
        ];

        // Per record, inside krafka: synchronous, no registry round-trip.
        let payload = serializer.serialize("orders", &mut headers, &order)?;
        let schema_header = headers.header("__value_schema_id");
        println!("{placement:?}: payload {payload:02x?}, schema-id header {schema_header:02x?}");
        match placement {
            // The prefix names the schema; the stale header is gone.
            SchemaIdPlacement::Prefix => assert_eq!(schema_header, None),
            // The header names this record's schema, not the upstream one.
            SchemaIdPlacement::Header => assert_eq!(schema_header, Some(&[0, 0, 0, 0, 1][..])),
        }
        // `trace-id` survives, and there is never a second schema-id header.
        assert_eq!(headers.len(), 1 + usize::from(schema_header.is_some()));

        // A consumer decodes it back, whichever placement the producer chose.
        let decoded = deserializer
            .deserialize("orders", &headers, payload, false)
            .await?;
        assert_eq!(decoded, order);
    }
    println!("✓ krafka Serializer / TypedDeserializer round-trips");
    Ok(())
}
