//! Avro records through rdkafka: encode, build a `FutureRecord`, and decode
//! what a consumer receives.
//!
//! Runs against an in-memory registry and never opens a connection, so it
//! needs no broker:
//!
//! ```sh
//! cargo run --manifest-path examples/rdkafka/Cargo.toml
//! ```
//!
//! With a live cluster, pass the record to `FutureProducer::send`, and call
//! [`decode`] on each message a `StreamConsumer` yields:
//!
//! ```rust,ignore
//! producer.send(record, Duration::from_secs(5)).await?;
//!
//! while let Ok(message) = consumer.recv().await {
//!     let order: Option<Order> = decode(&decoder, &message).await?;
//! }
//! ```

use bytes::Bytes;
use rdkafka::message::{Header, Headers, Message, OwnedHeaders, OwnedMessage, Timestamp};
use rdkafka::producer::FutureRecord;
use schemreg::testing::InMemoryRegistry;
use schemreg::{
    AvroSchemaDecoder, AvroSchemaEncoder, EncodeTarget, SchemaIdPlacement, SchemaRegistryClient,
    SchemaResolution, SchemaType, WireRecord,
};
use serde::de::DeserializeOwned;

const TOPIC: &str = "orders";
const ORDER_SCHEMA: &str = r#"{"type":"record","name":"Order","namespace":"shop",
    "fields":[{"name":"id","type":"string"},{"name":"quantity","type":"int"}]}"#;

#[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
struct Order {
    id: String,
    quantity: i32,
}

/// The headers to forward from a consumed message, in the form schemreg's
/// encoders update. `OwnedHeaders` can only append, so the encoder works on a
/// list, and [`to_rdkafka`] converts the result.
fn forwarded(message: &impl Message) -> Vec<(String, Option<Bytes>)> {
    message
        .headers()
        .into_iter()
        .flat_map(|h| h.iter())
        .map(|h| (h.key.to_owned(), h.value.map(Bytes::copy_from_slice)))
        .collect()
}

fn to_rdkafka(headers: &[(String, Option<Bytes>)]) -> OwnedHeaders {
    headers.iter().fold(
        OwnedHeaders::new_with_capacity(headers.len()),
        |all, (key, value)| {
            all.insert(Header {
                key,
                value: value.as_deref(),
            })
        },
    )
}

/// Decode a message's value, header-first; `None` is a tombstone.
async fn decode<T: DeserializeOwned, C: SchemaRegistryClient>(
    decoder: &AvroSchemaDecoder<C>,
    message: &impl Message,
) -> schemreg::Result<Option<T>> {
    let Some(payload) = message.payload() else {
        return Ok(None);
    };
    let headers = message
        .headers()
        .into_iter()
        .flat_map(|h| h.iter())
        .map(|h| (h.key, h.value));
    let record = WireRecord::from_header_iter(
        EncodeTarget::Value,
        Bytes::copy_from_slice(payload),
        headers,
    );
    decoder.decode(record).await.map(Some)
}

/// What the broker would hand to a consumer for `payload` and `headers`.
fn delivered(payload: Option<Vec<u8>>, headers: OwnedHeaders) -> OwnedMessage {
    OwnedMessage::new(
        payload,
        Some(b"order-1".to_vec()),
        TOPIC.to_owned(),
        Timestamp::NotAvailable,
        0,
        0,
        Some(headers),
    )
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let registry = InMemoryRegistry::builder()
        .schema("orders-value", ORDER_SCHEMA, SchemaType::Avro)
        .read_only(true)
        .build();
    let decoder = AvroSchemaDecoder::new(registry.clone());
    let order = Order {
        id: "order-1".into(),
        quantity: 3,
    };

    // A message consumed upstream, whose schema-id header (id 99) names a
    // schema of that topic.
    let upstream = delivered(
        None,
        OwnedHeaders::new()
            .insert(Header {
                key: "trace-id",
                value: Some("abc"),
            })
            .insert(Header {
                key: "__value_schema_id",
                value: Some(&[0u8, 0, 0, 0, 99][..]),
            }),
    );
    assert_eq!(decode::<Order, _>(&decoder, &upstream).await?, None);

    for placement in [SchemaIdPlacement::Prefix, SchemaIdPlacement::Header] {
        let encoder = AvroSchemaEncoder::builder()
            .registry(registry.clone())
            .schema(ORDER_SCHEMA)
            .resolution(SchemaResolution::LookupOnly)
            .placement(placement)
            .build()?;

        // Encode with the forwarded headers: the stale id 99 is dropped or
        // replaced, `trace-id` stays.
        let mut headers = forwarded(&upstream);
        let payload = encoder
            .encode(&order, TOPIC, EncodeTarget::Value, &mut headers)
            .await?;
        let record = FutureRecord::to(TOPIC)
            .key("order-1")
            .payload(&payload[..])
            .headers(to_rdkafka(&headers));

        // `producer.send(record, timeout)` goes here; the consumer receives:
        let message = delivered(
            record.payload.map(<[u8]>::to_vec),
            record.headers.unwrap_or_else(OwnedHeaders::new),
        );
        assert_eq!(
            decode::<Order, _>(&decoder, &message).await?.as_ref(),
            Some(&order)
        );
        println!("{placement:?}: payload {payload:02x?}, headers {headers:02x?}");
    }
    println!("✓ rdkafka round-trips");
    Ok(())
}
