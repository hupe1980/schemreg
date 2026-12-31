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
    AvroSchemaDecoder, AvroSchemaEncoder, ConfluentSchemaEncoder, EncodeTarget, JsonSchemaDecoder,
    JsonSchemaEncoder, ProtobufSchemaDecoder, ProtobufSchemaEncoder, Result, Schema, SchemaGuid,
    SchemaId, SchemaIdPlacement, SchemaKey, SchemaReference, SchemaRegError, SchemaRegistryClient,
    SchemaType, SchemaVersion, SubjectNameStrategy, WireRecord, encode_schema_id_header,
    encode_wire_format,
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

type Headers = Vec<(String, Bytes)>;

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
    let err = encoder
        .try_encode_value(order(), "orders", target, ())
        .unwrap_err();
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
    let sync = encoder
        .try_encode_value(order(), "orders", target, ())
        .unwrap();
    assert_eq!(registry.calls(), calls);
    assert_eq!(
        sync,
        encoder
            .encode_value(order(), "orders", target, ())
            .await
            .unwrap()
    );

    // Header placement: the sync path writes the same header and payload.
    let header_encoder = AvroSchemaEncoder::builder()
        .registry(Arc::clone(&registry))
        .schema(AVRO_ORDER)
        .placement(SchemaIdPlacement::Header)
        .build()
        .unwrap();
    header_encoder.prepare("orders", target).await.unwrap();
    let mut sync_headers = Headers::new();
    let sync_payload = header_encoder
        .try_encode_value(order(), "orders", target, &mut sync_headers)
        .unwrap();
    let mut async_headers = Headers::new();
    let async_payload = header_encoder
        .encode_value(order(), "orders", target, &mut async_headers)
        .await
        .unwrap();
    assert_eq!(sync_payload, async_payload);
    assert_eq!(sync_headers, async_headers);
    assert_eq!(sync_headers.len(), 1);
    assert_eq!(sync_headers[0].0, "__value_schema_id");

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
        encoder.try_encode(&typed, "orders", target, ()).unwrap(),
        sync
    );

    // Invalidated: cold again.
    encoder.invalidate_subject("orders-value");
    assert!(
        encoder
            .try_encode_value(order(), "orders", target, ())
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
        .try_encode(&json!({"id": "o-1"}), "orders", EncodeTarget::Value, ())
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
        &encoder
            .try_encode(&value, "orders", target, ())
            .unwrap_err(),
        "orders-key",
    );
    assert_eq!(registry.calls(), 0);

    encoder.prepare("orders", target).await.unwrap();
    let sync = encoder.try_encode(&value, "orders", target, ()).unwrap();
    assert_eq!(
        sync,
        encoder.encode(&value, "orders", target, ()).await.unwrap()
    );

    let header_encoder = JsonSchemaEncoder::builder()
        .registry(Arc::clone(&registry))
        .schema(JSON_ORDER)
        .placement(SchemaIdPlacement::Header)
        .build()
        .unwrap();
    header_encoder.prepare("orders", target).await.unwrap();
    let mut sync_headers = Headers::new();
    let sync_payload = header_encoder
        .try_encode(&value, "orders", target, &mut sync_headers)
        .unwrap();
    let mut async_headers = Headers::new();
    let async_payload = header_encoder
        .encode(&value, "orders", target, &mut async_headers)
        .await
        .unwrap();
    assert_eq!(sync_payload, async_payload);
    assert_eq!(sync_headers, async_headers);
    assert_eq!(sync_headers[0].0, "__key_schema_id");
    // Validation still runs on the synchronous path.
    assert!(
        encoder
            .try_encode(&json!({"id": 1}), "orders", target, ())
            .unwrap_err()
            .is_wire_format_error()
    );
}

#[tokio::test]
async fn encoder_protobuf_cold_then_prepared() {
    let registry = Counting::new(SchemaType::Protobuf, PROTO);
    let build = |placement| {
        ProtobufSchemaEncoder::builder()
            .registry(Arc::clone(&registry))
            .schema(PROTO)
            .descriptor(
                DescriptorPool::global()
                    .get_message_by_name("google.protobuf.Timestamp")
                    .unwrap(),
            )
            .placement(placement)
            .build()
            .unwrap()
    };
    let encoder = build(SchemaIdPlacement::Prefix);
    let ts = Timestamp {
        seconds: 5,
        nanos: 0,
    };
    let target = EncodeTarget::Value;

    assert_cold_subject(
        &encoder.try_encode(&ts, "ts", target, ()).unwrap_err(),
        "ts-value",
    );
    assert_eq!(registry.calls(), 0);

    encoder.prepare("ts", target).await.unwrap();
    assert_eq!(
        encoder.try_encode(&ts, "ts", target, ()).unwrap(),
        encoder.encode(&ts, "ts", target, ()).await.unwrap()
    );

    let header_encoder = build(SchemaIdPlacement::Header);
    header_encoder.prepare("ts", target).await.unwrap();
    let mut sync_headers = Headers::new();
    let sync_payload = header_encoder
        .try_encode(&ts, "ts", target, &mut sync_headers)
        .unwrap();
    let mut async_headers = Headers::new();
    let async_payload = header_encoder
        .encode(&ts, "ts", target, &mut async_headers)
        .await
        .unwrap();
    assert_eq!(sync_payload, async_payload);
    assert_eq!(sync_headers, async_headers);
    assert_eq!(sync_headers[0].0, "__value_schema_id");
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
            .try_encode(payload.clone(), "orders", target, ())
            .unwrap_err(),
        "orders-value",
    );
    assert_eq!(registry.calls(), 0);

    encoder.prepare("orders", target).await.unwrap();
    let sync = encoder
        .try_encode(payload.clone(), "orders", target, ())
        .unwrap();
    assert_eq!(sync, encode_wire_format(SchemaId::new(ID), &payload));
    assert_eq!(
        sync,
        encoder
            .encode(payload.clone(), "orders", target, ())
            .await
            .unwrap()
    );

    let header_encoder = ConfluentSchemaEncoder::builder()
        .registry(Arc::clone(&registry))
        .schema(AVRO_ORDER, SchemaType::Avro)
        .placement(SchemaIdPlacement::Header)
        .build()
        .unwrap();
    header_encoder.prepare("orders", target).await.unwrap();
    let mut sync_headers = Headers::new();
    let sync_payload = header_encoder
        .try_encode(payload.clone(), "orders", target, &mut sync_headers)
        .unwrap();
    let mut async_headers = Headers::new();
    let async_payload = header_encoder
        .encode(payload.clone(), "orders", target, &mut async_headers)
        .await
        .unwrap();
    assert_eq!(sync_payload, payload);
    assert_eq!(sync_payload, async_payload);
    assert_eq!(sync_headers, async_headers);
    assert_eq!(
        sync_headers,
        vec![(
            "__value_schema_id".to_owned(),
            encode_schema_id_header(SchemaId::new(ID), None)
        )]
    );
}

// ── Decoders ──────────────────────────────────────────────────────────────

#[tokio::test]
async fn cold_header_supplies_the_writer_key_for_one_background_fetch() {
    let guid: SchemaGuid = "8f14e45f-ceea-467a-9575-0b7d1c9b1d8f".parse().unwrap();
    for key in [SchemaKey::from(ID), SchemaKey::Guid(guid)] {
        let registry = Counting::new(SchemaType::Avro, r#""string""#);
        let decoder = AvroSchemaDecoder::new(Arc::clone(&registry));
        let record = WireRecord::new(Bytes::from_static(b"\x04ok"))
            .with_schema_id_header(encode_schema_id_header(key, None));

        let err = decoder.try_decode::<String>(record.clone()).unwrap_err();
        assert_not_cached(&err, &key.to_string());
        assert_eq!(err.missing_subject(), None);
        let missing = err.missing_schema_key().unwrap();
        assert_eq!(missing, key);
        assert_eq!(registry.calls(), 0);

        decoder.prepare(missing).await.unwrap();
        assert_eq!(registry.calls(), 1);
        assert_eq!(decoder.try_decode::<String>(record).unwrap(), "ok");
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
        .encode_value(order(), "orders", EncodeTarget::Value, ())
        .await
        .unwrap();

    let decoder = AvroSchemaDecoder::new(Arc::clone(&registry));
    let before = registry.calls();
    let err = decoder.try_decode_value(framed.clone()).unwrap_err();
    assert_not_cached(&err, "7");
    assert_eq!(
        registry.calls(),
        before,
        "a try_ call must never reach the registry"
    );

    // One async decode warms the cache; the sync path then answers alone.
    let value = decoder.decode_value(framed.clone()).await.unwrap();
    let calls = registry.calls();
    assert_eq!(decoder.try_decode_value(framed.clone()).unwrap(), value);
    assert_eq!(registry.calls(), calls);

    #[derive(serde::Deserialize, PartialEq, Debug)]
    struct Order {
        id: String,
        quantity: i32,
    }
    let typed: Order = decoder.try_decode(framed.clone()).unwrap();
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
            .try_decode_value(framed.clone())
            .unwrap_err()
            .is_not_cached()
    );
    decoder.prepare(SchemaId::new(ID)).await.unwrap();
    assert_eq!(decoder.try_decode_value(framed).unwrap(), value);
}

/// The error a cold decode reports names the identifier, never record content.
#[test]
fn decoder_not_cached_message_carries_no_payload() {
    const MARKER: &str = "s3cr3t-payload-marker";
    let framed = encode_wire_format(SchemaId::new(ID), format!("\"{MARKER}\"").as_bytes());
    let avro = AvroSchemaDecoder::new(Counting::new(SchemaType::Avro, AVRO_ORDER));
    let json = JsonSchemaDecoder::builder()
        .registry(Counting::new(SchemaType::Json, JSON_ORDER))
        .validate(true)
        .build()
        .unwrap();
    for err in [
        avro.try_decode_value(framed.clone()).unwrap_err(),
        json.try_decode::<serde_json::Value>(framed.clone())
            .unwrap_err(),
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
    let err = decoder.try_decode_value(record).unwrap_err();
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
    let cold = decoder.try_decode_value(framed.clone()).unwrap_err();
    let key = cold.missing_schema_key().unwrap();
    let err = decoder.prepare(key).await.unwrap_err();
    assert!(err.is_not_found(), "{err}");
    assert_eq!(err.missing_schema_key(), None);
    assert_eq!(
        decoder
            .try_decode_value(framed)
            .unwrap_err()
            .missing_schema_key(),
        Some(key)
    );
    assert_eq!(registry.calls(), 1);
}

#[tokio::test]
async fn decoder_json_validating_and_not() {
    let registry = Counting::new(SchemaType::Json, JSON_ORDER);
    let framed = encode_wire_format(SchemaId::new(ID), br#"{"id":"o-1"}"#);

    // Without validation and rules no schema is ever needed: never cold.
    let plain = JsonSchemaDecoder::builder()
        .registry(Arc::clone(&registry))
        .rule_policy(schemreg::RulePolicy::Ignore)
        .build()
        .unwrap();
    assert_eq!(
        plain
            .try_decode::<serde_json::Value>(framed.clone())
            .unwrap(),
        json!({"id": "o-1"})
    );
    assert_eq!(registry.calls(), 0);

    let validating = JsonSchemaDecoder::builder()
        .registry(Arc::clone(&registry))
        .validate(true)
        .build()
        .unwrap();
    assert!(
        validating
            .try_decode::<serde_json::Value>(framed.clone())
            .unwrap_err()
            .is_not_cached()
    );
    assert_eq!(registry.calls(), 0);
    validating.prepare(SchemaId::new(ID)).await.unwrap();
    assert_eq!(
        validating
            .try_decode::<serde_json::Value>(framed.clone())
            .unwrap(),
        validating
            .decode::<serde_json::Value>(framed)
            .await
            .unwrap()
    );
    let invalid = encode_wire_format(SchemaId::new(ID), br#"{"id":1}"#);
    assert!(
        validating
            .try_decode::<serde_json::Value>(invalid)
            .unwrap_err()
            .is_wire_format_error()
    );
}

/// Like the other decoders: one fetch, then synchronous from the cache.
#[tokio::test]
async fn decoder_protobuf_prepares_then_decodes_synchronously() {
    let registry = Counting::new(SchemaType::Protobuf, PROTO);
    let framed = schemreg::encode_protobuf_wire_format(
        SchemaId::new(ID),
        &[0],
        &prost_reflect::prost::Message::encode_to_vec(&Timestamp {
            seconds: 5,
            nanos: 0,
        }),
    );
    let decoder = ProtobufSchemaDecoder::new(Arc::clone(&registry));
    let cold = decoder.try_decode::<Timestamp>(framed.clone()).unwrap_err();
    decoder
        .prepare(cold.missing_schema_key().expect("a cold schema"))
        .await
        .unwrap();
    let ts: Timestamp = decoder.try_decode(framed).unwrap();
    assert_eq!(ts.seconds, 5);
    assert_eq!(registry.calls(), 1);
}

// ── A decoder only accepts its own schema type ────────────────────────────

/// `{"type":"string"}` is a valid JSON Schema *and* a valid Avro schema; an
/// Avro decoder handed an ID registered as JSON must not decode garbage.
#[tokio::test]
async fn decoders_refuse_a_writer_schema_of_another_type() {
    let framed = encode_wire_format(SchemaId::new(ID), b"\"hello\"");

    let avro = AvroSchemaDecoder::new(Counting::new(SchemaType::Json, r#"{"type":"string"}"#));
    let err = avro.decode_value(framed.clone()).await.unwrap_err();
    assert!(err.is_wire_format_error(), "{err}");
    assert!(err.to_string().contains("JSON"), "{err}");

    let json = JsonSchemaDecoder::builder()
        .registry(Counting::new(SchemaType::Avro, r#""string""#))
        .validate(true)
        .build()
        .unwrap();
    let err = json.decode::<serde_json::Value>(framed).await.unwrap_err();
    assert!(err.is_wire_format_error(), "{err}");
    assert!(err.to_string().contains("AVRO"), "{err}");
}

/// A registry whose registrations wait for a signal, so a test can act while
/// a fill is in flight.
#[cfg(feature = "testing")]
struct Gated {
    inner: schemreg::testing::InMemoryRegistry,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[cfg(feature = "testing")]
impl SchemaRegistryClient for Gated {
    async fn get_schema_by_id(&self, id: SchemaId) -> Result<Arc<Schema>> {
        self.inner.get_schema_by_id(id).await
    }
    async fn get_latest_schema(&self, s: &str) -> Result<Arc<Schema>> {
        self.inner.get_latest_schema(s).await
    }
    async fn get_schema_by_version(&self, s: &str, v: SchemaVersion) -> Result<Arc<Schema>> {
        self.inner.get_schema_by_version(s, v).await
    }
    async fn register_schema(
        &self,
        s: &str,
        schema: &str,
        t: SchemaType,
        r: &[SchemaReference],
    ) -> Result<SchemaId> {
        self.entered.notify_one();
        self.release.notified().await;
        self.inner.register_schema(s, schema, t, r).await
    }
}

/// FR-002: an invalidation that lands while a subject is being resolved wins —
/// the late fill is handed to its caller but never cached — and a warm entry
/// serves synchronous encodes with zero registry requests.
#[cfg(feature = "testing")]
#[tokio::test]
async fn a_fill_overtaken_by_invalidation_is_not_cached() {
    let registry = Arc::new(Gated {
        inner: schemreg::testing::InMemoryRegistry::new(),
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    let encoder = Arc::new(
        AvroSchemaEncoder::builder()
            .registry(Arc::clone(&registry))
            .schema(AVRO_ORDER)
            .build()
            .unwrap(),
    );
    let side = EncodeTarget::Value;

    let fill = tokio::spawn({
        let encoder = Arc::clone(&encoder);
        async move { encoder.prepare("orders", side).await }
    });
    registry.entered.notified().await;
    encoder.invalidate_subject("orders-value");
    registry.release.notify_one();
    assert!(
        fill.await.unwrap().is_ok(),
        "the caller still gets its answer"
    );
    assert_eq!(
        encoder.cached_schema_key("orders-value"),
        None,
        "but it is not cached"
    );
    assert!(
        encoder
            .try_encode_value(order(), "orders", side, ())
            .unwrap_err()
            .is_not_cached()
    );

    // Warm the entry for real, then count requests across 1 000 encodes.
    let warm = tokio::spawn({
        let encoder = Arc::clone(&encoder);
        async move { encoder.prepare("orders", side).await }
    });
    registry.entered.notified().await;
    registry.release.notify_one();
    warm.await.unwrap().unwrap();
    let before = registry.inner.counters().total_attempts();
    for _ in 0..1_000 {
        encoder
            .try_encode_value(order(), "orders", side, ())
            .unwrap();
    }
    assert_eq!(registry.inner.counters().total_attempts(), before);
}
