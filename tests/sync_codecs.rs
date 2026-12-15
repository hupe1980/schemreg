//! Synchronous, cache-only `try_` methods: served from the caches the async
//! path fills, never touching the registry, and failing with a typed,
//! permanent `NotCached` on a cold entry.
#![cfg(all(
    feature = "confluent",
    feature = "avro",
    feature = "json",
    feature = "protobuf"
))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use apache_avro::types::Value as AvroValue;
use bytes::Bytes;
use prost_reflect::DescriptorPool;
use prost_reflect::prost_types::Timestamp;
use schemreg::{
    AvroSchemaDecoder, AvroSchemaEncoder, ConfluentSchemaEncoder, EncodeTarget, HeaderFramed,
    JsonSchemaDecoder, JsonSchemaEncoder, ProtobufSchemaDecoder, ProtobufSchemaEncoder, Result,
    Schema, SchemaGuid, SchemaId, SchemaKey, SchemaReference, SchemaRegError, SchemaRegistryClient,
    SchemaType, SchemaVersion, SubjectNameStrategy, WireRecord, encode_wire_format,
};
use serde_json::json;

const ID: u32 = 7;
const AVRO_ORDER: &str = r#"{"type":"record","name":"Order","namespace":"shop",
    "fields":[{"name":"id","type":"string"},{"name":"quantity","type":"int"}]}"#;
const JSON_ORDER: &str = r#"{"type":"object","properties":{"id":{"type":"string"}},
    "required":["id"]}"#;
const PROTO: &str = "syntax = \"proto3\";";

/// Serves one schema as ID 7 and counts every call it receives.
struct Counting {
    schema: Arc<Schema>,
    calls: AtomicUsize,
}

impl Counting {
    fn new(schema_type: SchemaType, text: &str) -> Arc<Self> {
        Arc::new(Self {
            schema: Arc::new(Schema::new(SchemaId::new(ID), schema_type, text)),
            calls: AtomicUsize::new(0),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn hit(&self) {
        self.calls.fetch_add(1, Ordering::SeqCst);
    }
}

impl SchemaRegistryClient for Counting {
    async fn get_schema_by_id(&self, id: SchemaId) -> Result<Arc<Schema>> {
        self.hit();
        if id == SchemaId::new(ID) {
            Ok(Arc::clone(&self.schema))
        } else {
            Err(SchemaRegError::api(40403, format!("schema {id} not found")))
        }
    }
    async fn get_schema_by_guid(&self, guid: SchemaGuid) -> Result<Arc<Schema>> {
        self.hit();
        let mut schema = (*self.schema).clone();
        schema.guid = Some(guid);
        schema.id = None;
        Ok(Arc::new(schema))
    }
    async fn get_latest_schema(&self, _: &str) -> Result<Arc<Schema>> {
        self.hit();
        Ok(Arc::clone(&self.schema))
    }
    async fn get_schema_by_version(&self, _: &str, _: SchemaVersion) -> Result<Arc<Schema>> {
        self.hit();
        Ok(Arc::clone(&self.schema))
    }
    async fn register_schema(
        &self,
        _: &str,
        _: &str,
        _: SchemaType,
        _: &[SchemaReference],
    ) -> Result<SchemaId> {
        self.hit();
        Ok(SchemaId::new(ID))
    }
}

fn order() -> AvroValue {
    AvroValue::Record(vec![
        ("id".into(), AvroValue::String("o-1".into())),
        ("quantity".into(), AvroValue::Int(3)),
    ])
}

fn assert_not_cached(err: &SchemaRegError, names: &str) {
    assert!(err.is_not_cached(), "{err}");
    assert!(!err.is_retryable(), "{err}");
    assert!(err.to_string().contains(names), "{err}");
    assert!(err.to_string().contains("prepare"), "{err}");
}

fn assert_cold_subject(err: &SchemaRegError, subject: &str) {
    assert_not_cached(err, subject);
    assert_eq!(err.missing_subject(), Some(subject));
    assert_eq!(err.missing_schema_key(), None);
}

// ── Encoders ──────────────────────────────────────────────────────────────

#[tokio::test]
async fn encoder_avro_cold_then_prepared_then_invalidated() {
    let registry = Counting::new(SchemaType::Avro, AVRO_ORDER);
    let encoder = AvroSchemaEncoder::builder()
        .registry(Arc::clone(&registry))
        .schema(AVRO_ORDER)
        .build()
        .unwrap();
    let target = EncodeTarget::Value;

    // Cold: typed, permanent, and no registry call.
    let err = encoder.try_encode(order(), "orders", target).unwrap_err();
    assert_cold_subject(&err, "orders-value");
    assert_eq!(
        registry.calls(),
        0,
        "a try_ call must never reach the registry"
    );

    // Prepared: identical bytes to the async path, still no extra calls.
    assert_eq!(
        encoder.prepare("orders", target).await.unwrap(),
        SchemaKey::Id(SchemaId::new(ID))
    );
    let calls = registry.calls();
    let sync = encoder.try_encode(order(), "orders", target).unwrap();
    assert_eq!(registry.calls(), calls);
    assert_eq!(
        sync,
        encoder.encode(order(), "orders", target).await.unwrap()
    );
    let header = encoder
        .try_encode_with_header(order(), "orders", target)
        .unwrap();
    assert_eq!(
        header,
        encoder
            .encode_with_header(order(), "orders", target)
            .await
            .unwrap()
    );

    #[derive(serde::Serialize)]
    struct Order {
        id: String,
        quantity: i32,
    }
    let typed = Order {
        id: "o-1".into(),
        quantity: 3,
    };
    assert_eq!(
        encoder.try_encode_ser(&typed, "orders", target).unwrap(),
        sync
    );

    // Invalidated: cold again.
    encoder.invalidate_subject("orders-value");
    assert!(
        encoder
            .try_encode(order(), "orders", target)
            .unwrap_err()
            .is_not_cached()
    );
}

/// A strategy that cannot name the subject is a configuration problem, not a
/// cold cache — the caller has to fix code, not warm anything.
#[test]
fn encoder_strategy_errors_are_not_reported_as_not_cached() {
    let encoder = JsonSchemaEncoder::builder()
        .registry(Counting::new(SchemaType::Json, JSON_ORDER))
        .schema(JSON_ORDER)
        .strategy(SubjectNameStrategy::RecordName)
        .build()
        .unwrap();
    let err = encoder
        .try_encode(&json!({"id": "o-1"}), "orders", EncodeTarget::Value)
        .unwrap_err();
    assert!(err.is_config_error(), "{err}");
    assert_eq!(err.missing_subject(), None);
    assert_eq!(err.missing_schema_key(), None);
}

#[tokio::test]
async fn encoder_json_cold_then_prepared() {
    let registry = Counting::new(SchemaType::Json, JSON_ORDER);
    let encoder = JsonSchemaEncoder::builder()
        .registry(Arc::clone(&registry))
        .schema(JSON_ORDER)
        .build()
        .unwrap();
    let value = json!({"id": "o-1"});
    let target = EncodeTarget::Key;

    assert_cold_subject(
        &encoder.try_encode(&value, "orders", target).unwrap_err(),
        "orders-key",
    );
    assert_eq!(registry.calls(), 0);

    encoder.prepare("orders", target).await.unwrap();
    let sync = encoder.try_encode(&value, "orders", target).unwrap();
    assert_eq!(
        sync,
        encoder.encode(&value, "orders", target).await.unwrap()
    );
    assert_eq!(
        encoder.try_encode_ser(&value, "orders", target).unwrap(),
        sync
    );
    assert_eq!(
        encoder
            .try_encode_with_header(&value, "orders", target)
            .unwrap(),
        encoder
            .encode_with_header(&value, "orders", target)
            .await
            .unwrap()
    );
    // Validation still runs on the synchronous path.
    assert!(
        encoder
            .try_encode(&json!({"id": 1}), "orders", target)
            .unwrap_err()
            .is_wire_format_error()
    );
}

#[tokio::test]
async fn encoder_protobuf_cold_then_prepared() {
    let registry = Counting::new(SchemaType::Protobuf, PROTO);
    let encoder = ProtobufSchemaEncoder::builder()
        .registry(Arc::clone(&registry))
        .schema(PROTO)
        .descriptor(
            DescriptorPool::global()
                .get_message_by_name("google.protobuf.Timestamp")
                .unwrap(),
        )
        .build()
        .unwrap();
    let ts = Timestamp {
        seconds: 5,
        nanos: 0,
    };
    let target = EncodeTarget::Value;

    assert_cold_subject(
        &encoder.try_encode(&ts, "ts", target).unwrap_err(),
        "ts-value",
    );
    assert_eq!(registry.calls(), 0);

    encoder.prepare("ts", target).await.unwrap();
    assert_eq!(
        encoder.try_encode(&ts, "ts", target).unwrap(),
        encoder.encode(&ts, "ts", target).await.unwrap()
    );
    assert_eq!(
        encoder.try_encode_with_header(&ts, "ts", target).unwrap(),
        encoder.encode_with_header(&ts, "ts", target).await.unwrap()
    );
}

#[tokio::test]
async fn encoder_confluent_cold_then_prepared() {
    let registry = Counting::new(SchemaType::Avro, AVRO_ORDER);
    let encoder = ConfluentSchemaEncoder::builder()
        .registry(Arc::clone(&registry))
        .schema(AVRO_ORDER, SchemaType::Avro)
        .build()
        .unwrap();
    let payload = Bytes::from_static(b"already-serialised");
    let target = EncodeTarget::Value;

    assert_cold_subject(
        &encoder
            .try_encode(&payload, "orders", None, target)
            .unwrap_err(),
        "orders-value",
    );
    assert_eq!(registry.calls(), 0);

    encoder.prepare("orders", None, target).await.unwrap();
    let sync = encoder
        .try_encode(&payload, "orders", None, target)
        .unwrap();
    assert_eq!(sync, encode_wire_format(SchemaId::new(ID), &payload));
    assert_eq!(
        sync,
        encoder
            .encode(payload.clone(), "orders", None, target)
            .await
            .unwrap()
    );
    assert_eq!(
        encoder
            .try_encode_with_header(payload.clone(), "orders", None, target)
            .unwrap(),
        encoder
            .encode_with_header(payload, "orders", None, target)
            .await
            .unwrap()
    );
}

// ── Decoders ──────────────────────────────────────────────────────────────

#[tokio::test]
async fn cold_header_supplies_the_writer_key_for_one_background_fetch() {
    let guid: SchemaGuid = "8f14e45f-ceea-467a-9575-0b7d1c9b1d8f".parse().unwrap();
    for key in [SchemaKey::from(ID), SchemaKey::Guid(guid)] {
        let registry = Counting::new(SchemaType::Avro, r#""string""#);
        let decoder = AvroSchemaDecoder::new(Arc::clone(&registry));
        let record = WireRecord::from(HeaderFramed::new(
            EncodeTarget::Value,
            key,
            None,
            Bytes::from_static(b"\x04ok"),
        ));

        let err = decoder.try_decode_de::<String>(record.clone()).unwrap_err();
        assert_not_cached(&err, &key.to_string());
        assert_eq!(err.missing_subject(), None);
        let missing = err.missing_schema_key().unwrap();
        assert_eq!(missing, key);
        assert_eq!(registry.calls(), 0);

        decoder.prepare(missing).await.unwrap();
        assert_eq!(registry.calls(), 1);
        assert_eq!(decoder.try_decode_de::<String>(record).unwrap(), "ok");
        assert_eq!(registry.calls(), 1);
    }
}

#[tokio::test]
async fn decoder_avro_cold_then_warm_then_cleared() {
    let registry = Counting::new(SchemaType::Avro, AVRO_ORDER);
    let framed = AvroSchemaEncoder::builder()
        .registry(Arc::clone(&registry))
        .schema(AVRO_ORDER)
        .build()
        .unwrap()
        .encode(order(), "orders", EncodeTarget::Value)
        .await
        .unwrap();

    let decoder = AvroSchemaDecoder::new(Arc::clone(&registry));
    let before = registry.calls();
    let err = decoder.try_decode(framed.clone()).unwrap_err();
    assert_not_cached(&err, "7");
    assert_eq!(
        registry.calls(),
        before,
        "a try_ call must never reach the registry"
    );

    // One async decode warms the cache; the sync path then answers alone.
    let value = decoder.decode(framed.clone()).await.unwrap();
    let calls = registry.calls();
    assert_eq!(decoder.try_decode(framed.clone()).unwrap(), value);
    assert_eq!(registry.calls(), calls);

    #[derive(serde::Deserialize, PartialEq, Debug)]
    struct Order {
        id: String,
        quantity: i32,
    }
    let typed: Order = decoder.try_decode_de(framed.clone()).unwrap();
    assert_eq!(
        typed,
        Order {
            id: "o-1".into(),
            quantity: 3
        }
    );

    decoder.clear_cache();
    assert!(
        decoder
            .try_decode(framed.clone())
            .unwrap_err()
            .is_not_cached()
    );
    decoder.prepare(SchemaId::new(ID)).await.unwrap();
    assert_eq!(decoder.try_decode(framed).unwrap(), value);
}

/// The error a cold decode reports names the identifier, never record content.
#[test]
fn decoder_not_cached_message_carries_no_payload() {
    const MARKER: &str = "s3cr3t-payload-marker";
    let framed = encode_wire_format(SchemaId::new(ID), format!("\"{MARKER}\"").as_bytes());
    let avro = AvroSchemaDecoder::new(Counting::new(SchemaType::Avro, AVRO_ORDER));
    let json = JsonSchemaDecoder::with_validation(Counting::new(SchemaType::Json, JSON_ORDER));
    for err in [
        avro.try_decode(framed.clone()).unwrap_err(),
        json.try_decode(framed.clone()).unwrap_err(),
    ] {
        assert!(err.is_not_cached(), "{err}");
        assert_eq!(err.missing_schema_key(), Some(SchemaKey::from(ID)));
        assert!(!format!("{err} {err:?}").contains(MARKER));
    }
}

#[test]
fn malformed_header_never_suggests_preparing_the_payload_prefix() {
    let registry = Counting::new(SchemaType::Avro, AVRO_ORDER);
    let decoder = AvroSchemaDecoder::new(Arc::clone(&registry));
    let record = WireRecord::new(encode_wire_format(ID, b"")).with_schema_id_header(Bytes::new());
    let err = decoder.try_decode(record).unwrap_err();
    assert!(err.is_wire_format_error());
    assert!(!err.is_not_cached());
    assert_eq!(err.missing_schema_key(), None);
    assert_eq!(err.missing_subject(), None);
    assert_eq!(registry.calls(), 0);
}

#[tokio::test]
async fn decoder_prepare_with_an_unknown_key_reports_the_registry_error() {
    let registry = Counting::new(SchemaType::Avro, AVRO_ORDER);
    let decoder = AvroSchemaDecoder::new(Arc::clone(&registry));
    let framed = encode_wire_format(999u32, b"");
    let cold = decoder.try_decode(framed.clone()).unwrap_err();
    let key = cold.missing_schema_key().unwrap();
    let err = decoder.prepare(key).await.unwrap_err();
    assert!(err.is_not_found(), "{err}");
    assert_eq!(err.missing_schema_key(), None);
    assert_eq!(
        decoder.try_decode(framed).unwrap_err().missing_schema_key(),
        Some(key)
    );
    assert_eq!(registry.calls(), 1);
}

#[tokio::test]
async fn decoder_json_validating_and_not() {
    let registry = Counting::new(SchemaType::Json, JSON_ORDER);
    let framed = encode_wire_format(SchemaId::new(ID), br#"{"id":"o-1"}"#);

    // Without validation no schema is ever needed: never cold.
    let plain = JsonSchemaDecoder::new(Arc::clone(&registry));
    assert_eq!(
        plain.try_decode(framed.clone()).unwrap(),
        json!({"id": "o-1"})
    );
    assert_eq!(registry.calls(), 0);

    let validating = JsonSchemaDecoder::with_validation(Arc::clone(&registry));
    assert!(
        validating
            .try_decode(framed.clone())
            .unwrap_err()
            .is_not_cached()
    );
    assert_eq!(registry.calls(), 0);
    validating.prepare(SchemaId::new(ID)).await.unwrap();
    assert_eq!(
        validating.try_decode(framed.clone()).unwrap(),
        validating.decode(framed).await.unwrap()
    );
    let invalid = encode_wire_format(SchemaId::new(ID), br#"{"id":1}"#);
    assert!(
        validating
            .try_decode(invalid)
            .unwrap_err()
            .is_wire_format_error()
    );
}

/// Protobuf decoding needs no registry at all, so it is plain synchronous code.
#[test]
fn decoder_protobuf_is_synchronous() {
    let registry = Counting::new(SchemaType::Protobuf, PROTO);
    let framed = schemreg::encode_protobuf_wire_format(
        SchemaId::new(ID),
        &[0],
        &prost_reflect::prost::Message::encode_to_vec(&Timestamp {
            seconds: 5,
            nanos: 0,
        }),
    );
    let ts: Timestamp = ProtobufSchemaDecoder::new(Arc::clone(&registry))
        .decode(framed)
        .unwrap();
    assert_eq!(ts.seconds, 5);
    assert_eq!(registry.calls(), 0);
}

// ── A decoder only accepts its own schema type ────────────────────────────

/// `{"type":"string"}` is a valid JSON Schema *and* a valid Avro schema; an
/// Avro decoder handed an ID registered as JSON must not decode garbage.
#[tokio::test]
async fn decoders_refuse_a_writer_schema_of_another_type() {
    let framed = encode_wire_format(SchemaId::new(ID), b"\"hello\"");

    let avro = AvroSchemaDecoder::new(Counting::new(SchemaType::Json, r#"{"type":"string"}"#));
    let err = avro.decode(framed.clone()).await.unwrap_err();
    assert!(err.is_wire_format_error(), "{err}");
    assert!(err.to_string().contains("JSON"), "{err}");

    let json = JsonSchemaDecoder::with_validation(Counting::new(SchemaType::Avro, r#""string""#));
    let err = json.decode(framed).await.unwrap_err();
    assert!(err.is_wire_format_error(), "{err}");
    assert!(err.to_string().contains("AVRO"), "{err}");
}
