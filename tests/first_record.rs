//! Offline onboarding must stay read-only, including on the failure path.
#![cfg(feature = "avro")]

#[path = "../examples/support/mod.rs"]
mod support;

use bytes::Bytes;
use schemreg::{
    AvroSchemaDecoder, AvroSchemaEncoder, EncodeTarget, Result, SchemaIdPlacement,
    SchemaResolution, SchemaType, WireRecord,
};
use std::sync::{Arc, atomic::Ordering};

#[tokio::test]
async fn permanent_miss_stops_after_one_prepare() -> Result<()> {
    let registry = Arc::new(support::Registry::new(SchemaType::Avro, r#""long""#));
    let enc = AvroSchemaEncoder::builder()
        .registry(registry.clone())
        .schema(r#""string""#)
        .resolution(SchemaResolution::LookupOnly)
        .build()?;
    let marker = "sensitive-order-123";
    let cold = enc
        .try_encode(&marker, "orders", EncodeTarget::Value, ())
        .unwrap_err();
    assert!(cold.is_not_cached());
    assert_eq!(registry.reads.load(Ordering::Relaxed), 0);
    let absent = enc
        .prepare("orders", EncodeTarget::Value)
        .await
        .unwrap_err();
    assert!(absent.is_not_found() && !absent.is_retryable());
    assert_eq!(registry.reads.load(Ordering::Relaxed), 1);
    assert!(!format!("{cold:?} {absent:?}").contains(marker));
    Ok(())
}

#[tokio::test]
async fn key_and_value_keep_distinct_headers_and_tombstones_skip_decoding() -> Result<()> {
    let registry = Arc::new(support::Registry::new(SchemaType::Avro, r#""null""#));
    let enc = AvroSchemaEncoder::builder()
        .registry(registry.clone())
        .schema(r#""null""#)
        .resolution(SchemaResolution::LookupOnly)
        .placement(SchemaIdPlacement::Header)
        .build()?;
    let decoder = AvroSchemaDecoder::new(registry.clone());
    for (side, name) in [
        (EncodeTarget::Key, "__key_schema_id"),
        (EncodeTarget::Value, "__value_schema_id"),
    ] {
        let id = enc.prepare("orders", side).await?;
        decoder.prepare(id).await?;
        let mut headers: Vec<(String, Bytes)> = Vec::new();
        let payload = enc.try_encode(&(), "orders", side, &mut headers)?;
        assert_eq!(headers.len(), 1);
        assert_eq!(headers[0].0, name);
        assert!(payload.is_empty());
        assert!(
            decoder
                .try_decode::<()>(payload.clone())
                .unwrap_err()
                .is_wire_format_error()
        );
        let decode = |payload: Option<Bytes>| {
            payload
                .map(|body| {
                    decoder.try_decode::<()>(WireRecord::from_headers(side, body, &headers))
                })
                .transpose()
        };
        assert_eq!(decode(None)?, None);
        assert_eq!(decode(Some(payload))?, Some(()));
    }
    assert_eq!(registry.reads.load(Ordering::Relaxed), 3);
    Ok(())
}
