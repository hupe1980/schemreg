//! Producer-side resolution and framing, exercised through the real encoders.
//!
//! Two settings decide what a producer does before it can write a byte:
//!
//! - [`SchemaResolution`] — register the schema, look it up, or follow the
//!   subject's latest version;
//! - [`Framing`] — put a 4-byte ID or a 16-byte GUID in the prefix.
//!
//! The unit tests in `src/resolver.rs` pin the resolution logic itself. This
//! file pins that each encoder *wires it up*: that the setting reaches the
//! registry call, that the resulting identifier reaches the wire, and that the
//! per-subject cache collapses repeats.

#![cfg(any(feature = "confluent", feature = "avro", feature = "json"))]

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use schemreg::{
    EncodeTarget, Framing, Result, Schema, SchemaGuid, SchemaId, SchemaReference,
    SchemaRegistryClient, SchemaResolution, SchemaType, SchemaVersion,
};

const AVRO: &str = r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"string"}]}"#;
const GUID: SchemaGuid = SchemaGuid::from_bytes([0xAB; 16]);

/// A registry that counts every call and can be told whether the schema is
/// already registered and whether it reports GUIDs.
#[derive(Default)]
struct Counting {
    registers: AtomicU32,
    lookups: AtomicU32,
    latests: AtomicU32,
    by_id: AtomicU32,
    registered: bool,
    reports_guid: bool,
}

impl Counting {
    fn registered() -> Self {
        Self {
            registered: true,
            ..Self::default()
        }
    }

    /// A Confluent Platform 8 registry: every response carries a GUID.
    fn with_guids() -> Self {
        Self {
            registered: true,
            reports_guid: true,
            ..Self::default()
        }
    }
    fn schema(&self, id: u32) -> Arc<Schema> {
        let mut s = Schema::new(id, SchemaType::Avro, AVRO);
        if self.reports_guid {
            s.guid = Some(GUID);
        }
        Arc::new(s)
    }
}

impl SchemaRegistryClient for Counting {
    async fn get_schema_by_id(&self, id: SchemaId) -> Result<Arc<Schema>> {
        self.by_id.fetch_add(1, Ordering::SeqCst);
        Ok(self.schema(id.as_u32()))
    }
    async fn get_latest_schema(&self, _: &str) -> Result<Arc<Schema>> {
        self.latests.fetch_add(1, Ordering::SeqCst);
        Ok(self.schema(77))
    }
    async fn get_schema_by_version(&self, _: &str, _: SchemaVersion) -> Result<Arc<Schema>> {
        Ok(self.schema(1))
    }
    async fn register_schema(
        &self,
        _: &str,
        _: &str,
        _: SchemaType,
        _: &[SchemaReference],
    ) -> Result<SchemaId> {
        self.registers.fetch_add(1, Ordering::SeqCst);
        Ok(SchemaId::new(11))
    }
    async fn lookup_schema(
        &self,
        _: &str,
        _: &str,
        _: SchemaType,
        _: &[SchemaReference],
    ) -> Result<Option<Arc<Schema>>> {
        self.lookups.fetch_add(1, Ordering::SeqCst);
        Ok(self.registered.then(|| self.schema(22)))
    }
}

// ── ConfluentSchemaEncoder ────────────────────────────────────────────────

#[cfg(feature = "confluent")]
mod confluent_encoder {
    use super::*;
    use bytes::Bytes;
    use schemreg::{
        ConfluentSchemaEncoder, SchemaIdPlacement, SchemaKey, decode_schema_id_header,
        decode_wire_format,
    };

    fn encoder(
        registry: Arc<Counting>,
        resolution: SchemaResolution,
        framing: Framing,
    ) -> ConfluentSchemaEncoder<Arc<Counting>> {
        placed_encoder(registry, resolution, framing, SchemaIdPlacement::Prefix)
    }

    fn placed_encoder(
        registry: Arc<Counting>,
        resolution: SchemaResolution,
        framing: Framing,
        placement: SchemaIdPlacement,
    ) -> ConfluentSchemaEncoder<Arc<Counting>> {
        ConfluentSchemaEncoder::builder()
            .registry(registry)
            .schema(AVRO, SchemaType::Avro)
            .resolution(resolution)
            .framing(framing)
            .placement(placement)
            .build()
            .expect("encoder builds")
    }

    /// The default must be the least surprising one, and it must be the one
    /// Confluent's own serdes default to.
    #[tokio::test]
    async fn the_default_registers_and_frames_with_a_numeric_id() {
        let registry = Arc::new(Counting::default());
        let enc = encoder(
            Arc::clone(&registry),
            SchemaResolution::default(),
            Framing::default(),
        );

        let framed = enc
            .encode(
                Bytes::from_static(b"body"),
                "orders",
                EncodeTarget::Value,
                (),
            )
            .await
            .expect("encode succeeds");

        assert_eq!(framed[0], 0x00, "the default framing is wire format v0");
        let (key, payload) = decode_wire_format(&framed).expect("decodes");
        assert_eq!(key, SchemaId::new(11));
        assert_eq!(payload, b"body");
        assert_eq!(registry.registers.load(Ordering::SeqCst), 1);
    }

    /// The whole point of `LookupOnly`: a read-only producer must not create a
    /// version, no matter how many messages it sends.
    #[tokio::test]
    async fn lookup_only_never_calls_register() {
        let registry = Arc::new(Counting::registered());
        let enc = encoder(
            Arc::clone(&registry),
            SchemaResolution::LookupOnly,
            Framing::SchemaId,
        );

        for _ in 0..5 {
            enc.encode(Bytes::from_static(b"x"), "orders", EncodeTarget::Value, ())
                .await
                .expect("encode succeeds");
        }

        assert_eq!(registry.registers.load(Ordering::SeqCst), 0);
        assert_eq!(
            registry.lookups.load(Ordering::SeqCst),
            1,
            "the per-subject cache must collapse repeats"
        );
        assert_eq!(
            enc.cached_schema_id("orders-value"),
            Some(SchemaId::new(22))
        );
    }

    /// A drifted producer must stop, with an error a retry loop will not spin on.
    #[tokio::test]
    async fn lookup_only_fails_loudly_when_the_schema_is_not_registered() {
        let registry = Arc::new(Counting::default());
        let enc = encoder(
            Arc::clone(&registry),
            SchemaResolution::LookupOnly,
            Framing::SchemaId,
        );

        let err = enc
            .encode(Bytes::from_static(b"x"), "orders", EncodeTarget::Value, ())
            .await
            .expect_err("an unregistered schema must fail");
        assert!(err.is_not_found(), "{err}");
        assert!(!err.is_retryable(), "{err}");
        assert_eq!(registry.registers.load(Ordering::SeqCst), 0);
        // A failed resolution must not be cached as a success.
        assert_eq!(enc.cached_subject_count(), 0);
    }

    #[tokio::test]
    async fn use_latest_version_frames_with_the_subject_head() {
        let registry = Arc::new(Counting::default());
        let enc = encoder(
            Arc::clone(&registry),
            SchemaResolution::UseLatestVersion,
            Framing::SchemaId,
        );

        let framed = enc
            .encode(Bytes::from_static(b"x"), "orders", EncodeTarget::Value, ())
            .await
            .expect("encode succeeds");
        assert_eq!(
            decode_wire_format(&framed).expect("decodes").0,
            SchemaId::new(77)
        );
        assert_eq!(registry.latests.load(Ordering::SeqCst), 1);

        // Invalidation is how a long-lived producer picks up a newer version.
        enc.invalidate_subject("orders-value");
        enc.encode(Bytes::from_static(b"x"), "orders", EncodeTarget::Value, ())
            .await
            .expect("encode succeeds");
        assert_eq!(registry.latests.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn guid_framing_emits_wire_format_v1() {
        let registry = Arc::new(Counting::with_guids());
        let enc = encoder(
            Arc::clone(&registry),
            SchemaResolution::LookupOnly,
            Framing::SchemaGuid,
        );

        let framed = enc
            .encode(
                Bytes::from_static(b"body"),
                "orders",
                EncodeTarget::Value,
                (),
            )
            .await
            .expect("encode succeeds");

        assert_eq!(framed[0], 0x01);
        let (key, payload) = decode_wire_format(&framed).expect("decodes");
        assert_eq!(key, SchemaKey::Guid(GUID));
        assert_eq!(payload, b"body");
        // No numeric ID is on the wire, so none is reported as cached.
        assert_eq!(enc.cached_schema_id("orders-value"), None);
        assert_eq!(
            enc.cached_schema_key("orders-value"),
            Some(SchemaKey::Guid(GUID))
        );
    }

    /// A registry that reports no GUID cannot support v1. That must be a clear
    /// `NotSupported`, not a frame built from something invented.
    #[tokio::test]
    async fn guid_framing_against_a_pre_platform_8_registry_is_not_supported() {
        let registry = Arc::new(Counting::registered());
        let enc = encoder(registry, SchemaResolution::LookupOnly, Framing::SchemaGuid);

        let err = enc
            .encode(Bytes::from_static(b"x"), "orders", EncodeTarget::Value, ())
            .await
            .expect_err("v1 framing needs GUIDs");
        assert!(err.is_not_supported(), "{err}");
    }

    /// Header placement: the payload carries no prefix, and the header carries
    /// exactly the prefix it would have had.
    #[tokio::test]
    async fn header_placement_moves_the_prefix_out_of_the_payload() {
        let registry = Arc::new(Counting::with_guids());
        let enc = placed_encoder(
            registry,
            SchemaResolution::LookupOnly,
            Framing::SchemaGuid,
            SchemaIdPlacement::Header,
        );

        let mut headers: Vec<(String, Bytes)> = Vec::new();
        let payload = enc
            .encode(
                Bytes::from_static(b"body"),
                "orders",
                EncodeTarget::Value,
                &mut headers,
            )
            .await
            .expect("encode succeeds");

        assert_eq!(headers.len(), 1, "exactly one schema-id header");
        assert_eq!(headers[0].0, "__value_schema_id");
        assert_eq!(&payload[..], b"body", "the payload stays unframed");
        let (key, indexes) = decode_schema_id_header(&headers[0].1).expect("decodes");
        assert_eq!(key, SchemaKey::Guid(GUID));
        assert_eq!(indexes, None, "Avro carries no message-index array");
    }

    #[tokio::test]
    async fn a_key_payload_uses_the_key_header_and_the_key_subject() {
        let registry = Arc::new(Counting::registered());
        let enc = placed_encoder(
            Arc::clone(&registry),
            SchemaResolution::LookupOnly,
            Framing::SchemaId,
            SchemaIdPlacement::Header,
        );

        let mut headers: Vec<(String, Bytes)> = Vec::new();
        enc.encode(
            Bytes::from_static(b"k"),
            "orders",
            EncodeTarget::Key,
            &mut headers,
        )
        .await
        .expect("encode succeeds");
        assert_eq!(headers.len(), 1);
        assert_eq!(headers[0].0, "__key_schema_id");
        assert_eq!(enc.cached_schema_id("orders-key"), Some(SchemaId::new(22)));
    }
}

// ── AvroSchemaEncoder ─────────────────────────────────────────────────────

#[cfg(feature = "avro")]
mod avro_encoder {
    use super::*;
    use apache_avro::types::Value;
    use schemreg::{
        AvroSchemaEncoder, SchemaIdPlacement, SchemaKey, decode_schema_id_header,
        decode_wire_format,
    };

    fn order() -> Value {
        Value::Record(vec![("id".to_string(), Value::String("o-1".into()))])
    }

    #[tokio::test]
    async fn the_setting_reaches_the_registry_call() {
        let registry = Arc::new(Counting::registered());
        let enc = AvroSchemaEncoder::builder()
            .registry(Arc::clone(&registry))
            .schema(AVRO)
            .resolution(SchemaResolution::LookupOnly)
            .build()
            .expect("encoder builds");

        enc.encode_value(order(), "orders", EncodeTarget::Value, ())
            .await
            .expect("encode succeeds");
        assert_eq!(registry.registers.load(Ordering::SeqCst), 0);
        assert_eq!(registry.lookups.load(Ordering::SeqCst), 1);
    }

    /// Framing and serialisation are independent: switching to v1 must change
    /// the prefix and nothing else.
    #[tokio::test]
    async fn guid_framing_changes_the_prefix_and_not_the_body() {
        let registry = Arc::new(Counting::with_guids());
        let build = |framing| {
            AvroSchemaEncoder::builder()
                .registry(Arc::clone(&registry))
                .schema(AVRO)
                .resolution(SchemaResolution::LookupOnly)
                .framing(framing)
                .build()
                .expect("encoder builds")
        };

        let v0 = build(Framing::SchemaId)
            .encode_value(order(), "orders", EncodeTarget::Value, ())
            .await
            .expect("encode succeeds");
        let v1 = build(Framing::SchemaGuid)
            .encode_value(order(), "orders", EncodeTarget::Value, ())
            .await
            .expect("encode succeeds");

        let (v0_key, v0_body) = decode_wire_format(&v0).expect("decodes");
        let (v1_key, v1_body) = decode_wire_format(&v1).expect("decodes");
        assert_eq!(v0_key, SchemaId::new(22));
        assert_eq!(v1_key, SchemaKey::Guid(GUID));
        assert_eq!(v0_body, v1_body, "the Avro bytes must be identical");
    }

    #[tokio::test]
    async fn header_placement_round_trips_through_the_header_codec() {
        let registry = Arc::new(Counting::with_guids());
        let enc = AvroSchemaEncoder::builder()
            .registry(registry)
            .schema(AVRO)
            .resolution(SchemaResolution::LookupOnly)
            .framing(Framing::SchemaGuid)
            .placement(SchemaIdPlacement::Header)
            .build()
            .expect("encoder builds");

        let mut headers: Vec<(String, bytes::Bytes)> = Vec::new();
        let payload = enc
            .encode_value(order(), "orders", EncodeTarget::Value, &mut headers)
            .await
            .expect("encode succeeds");

        assert_eq!(headers.len(), 1);
        assert_eq!(headers[0].0, "__value_schema_id");
        let (key, _) = decode_schema_id_header(&headers[0].1).expect("decodes");
        assert_eq!(key, SchemaKey::Guid(GUID));
        // The payload must be decodable as bare Avro — i.e. carry no prefix.
        assert_ne!(payload[0], 0x00);
    }
}

// ── JsonSchemaEncoder ─────────────────────────────────────────────────────

#[cfg(feature = "json")]
mod json_encoder {
    use super::*;
    use schemreg::{JsonSchemaEncoder, SchemaKey, decode_wire_format};

    const JSON_SCHEMA: &str = r#"{"type":"object","properties":{"id":{"type":"integer"}}}"#;

    #[tokio::test]
    async fn the_setting_reaches_the_registry_call() {
        let registry = Arc::new(Counting::registered());
        let enc = JsonSchemaEncoder::builder()
            .registry(Arc::clone(&registry))
            .schema(JSON_SCHEMA)
            .resolution(SchemaResolution::LookupOnly)
            .build()
            .expect("encoder builds");

        enc.encode(
            &serde_json::json!({ "id": 1 }),
            "orders",
            EncodeTarget::Value,
            (),
        )
        .await
        .expect("encode succeeds");
        assert_eq!(registry.registers.load(Ordering::SeqCst), 0);
        assert_eq!(registry.lookups.load(Ordering::SeqCst), 1);
    }

    /// Framing is orthogonal to validation and serialisation: v1 must change the
    /// prefix and leave the JSON body byte-identical.
    #[tokio::test]
    async fn guid_framing_changes_the_prefix_and_not_the_body() {
        let registry = Arc::new(Counting::with_guids());
        let build = |framing| {
            JsonSchemaEncoder::builder()
                .registry(Arc::clone(&registry))
                .schema(JSON_SCHEMA)
                .resolution(SchemaResolution::LookupOnly)
                .framing(framing)
                .build()
                .expect("encoder builds")
        };
        let value = serde_json::json!({ "id": 1 });

        let v0 = build(Framing::SchemaId)
            .encode(&value, "orders", EncodeTarget::Value, ())
            .await
            .expect("encodes");
        let v1 = build(Framing::SchemaGuid)
            .encode(&value, "orders", EncodeTarget::Value, ())
            .await
            .expect("encodes");

        let (v0_key, v0_body) = decode_wire_format(&v0).expect("decodes");
        let (v1_key, v1_body) = decode_wire_format(&v1).expect("decodes");
        assert_eq!(v0_key, SchemaId::new(22));
        assert_eq!(v1_key, SchemaKey::Guid(GUID));
        assert_eq!(v0_body, v1_body);
    }

    /// Validation must still run on the header path — it is the same encode,
    /// only the identifier moves.
    #[tokio::test]
    async fn header_placement_still_validates() {
        let registry = Arc::new(Counting::registered());
        let enc = JsonSchemaEncoder::builder()
            .registry(registry)
            .schema(r#"{"type":"object","required":["id"]}"#)
            .resolution(SchemaResolution::LookupOnly)
            .placement(schemreg::SchemaIdPlacement::Header)
            .build()
            .expect("encoder builds");

        let mut headers: Vec<(String, bytes::Bytes)> = Vec::new();
        let err = enc
            .encode(
                &serde_json::json!({}),
                "orders",
                EncodeTarget::Value,
                &mut headers,
            )
            .await
            .expect_err("a value missing a required field must be rejected");
        assert!(err.is_wire_format_error(), "{err}");
        assert!(headers.is_empty(), "a rejected value writes no header");
    }
}

// ── ProtobufSchemaEncoder ─────────────────────────────────────────────────

#[cfg(feature = "protobuf")]
mod protobuf_encoder {
    use super::*;
    use prost_reflect::DescriptorPool;
    use prost_reflect::prost_types::{DescriptorProto, FileDescriptorProto, FileDescriptorSet};
    use schemreg::{ProtobufSchemaEncoder, decode_schema_id_header};

    fn descriptor() -> prost_reflect::MessageDescriptor {
        let file = FileDescriptorProto {
            name: Some("test.proto".into()),
            package: Some("test".into()),
            syntax: Some("proto3".into()),
            message_type: vec![
                DescriptorProto {
                    name: Some("Other".into()),
                    ..Default::default()
                },
                DescriptorProto {
                    name: Some("Order".into()),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let pool = DescriptorPool::from_file_descriptor_set(FileDescriptorSet { file: vec![file] })
            .expect("the synthetic descriptor set is well-formed");
        pool.get_message_by_name("test.Order")
            .expect("test.Order exists")
    }

    /// The header form carries the message-index array too — without it a
    /// consumer knows the schema but not which message type it is.
    #[tokio::test]
    async fn header_placement_carries_the_message_index() {
        let registry = Arc::new(Counting::registered());
        let enc = ProtobufSchemaEncoder::builder()
            .registry(registry)
            .schema("syntax = \"proto3\";")
            .descriptor(descriptor())
            .resolution(SchemaResolution::LookupOnly)
            .placement(schemreg::SchemaIdPlacement::Header)
            .build()
            .expect("encoder builds");

        // `test.Order` is the second top-level message, so its path is [1].
        assert_eq!(enc.message_indexes(), &[1]);

        let mut headers: Vec<(String, bytes::Bytes)> = Vec::new();
        enc.encode(&(), "orders", EncodeTarget::Value, &mut headers)
            .await
            .expect("encode succeeds");

        assert_eq!(headers.len(), 1);
        let (key, indexes) = decode_schema_id_header(&headers[0].1).expect("decodes");
        assert_eq!(key, SchemaId::new(22));
        assert_eq!(indexes, Some(vec![1]));
    }
}

// ── Header placement ──────────────────────────────────────────────────────

/// Header placement without a header list (`()`) must be refused as a
/// configuration error — and specifically not something a retry loop would
/// spin on, nor a silent fallback to an unframed payload.
#[cfg(feature = "confluent")]
#[tokio::test]
async fn header_placement_without_a_header_list_says_so() {
    use bytes::Bytes;
    use schemreg::{ConfluentSchemaEncoder, SchemaIdPlacement};

    let encoder = ConfluentSchemaEncoder::builder()
        .registry(Arc::new(Counting::with_guids()))
        .schema(AVRO, SchemaType::Avro)
        .resolution(SchemaResolution::LookupOnly)
        .placement(SchemaIdPlacement::Header)
        .build()
        .expect("encoder builds");

    let err = encoder
        .encode(Bytes::new(), "orders", EncodeTarget::Value, ())
        .await
        .expect_err("the header must not be silently dropped");
    assert!(err.is_config_error(), "{err}");
    assert!(!err.is_retryable(), "{err}");
}

// ── UseLatestVersion serialises with the schema it frames ─────────────────

#[cfg(feature = "avro")]
mod latest_avro {
    use std::sync::Arc;

    use apache_avro::types::Value;
    use schemreg::{
        AvroSchemaDecoder, AvroSchemaEncoder, EncodeTarget, Result, Schema, SchemaId,
        SchemaReference, SchemaRegError, SchemaRegistryClient, SchemaResolution, SchemaType,
        SchemaVersion,
    };

    const LOCAL: &str = r#"{"type":"record","name":"Order","fields":[
        {"name":"id","type":"int"},{"name":"qty","type":"int"}]}"#;
    /// Backward-compatible evolution: a field with a default, added first so
    /// that framing the local bytes with this ID could never decode.
    const LATEST: &str = r#"{"type":"record","name":"Order","fields":[
        {"name":"note","type":"string","default":""},
        {"name":"id","type":"int"},{"name":"qty","type":"long"}]}"#;
    /// A latest version the local value cannot be written as.
    const UNREACHABLE: &str = r#"{"type":"record","name":"Order","fields":[
        {"name":"id","type":"int"},{"name":"qty","type":"int"},
        {"name":"sku","type":"string"}]}"#;

    /// Holds one latest version, as ID 2.
    struct Latest(Arc<Schema>);

    impl Latest {
        fn new(text: &str) -> Arc<Self> {
            Arc::new(Self(Arc::new(Schema::new(2u32, SchemaType::Avro, text))))
        }
    }

    impl SchemaRegistryClient for Latest {
        async fn get_schema_by_id(&self, id: SchemaId) -> Result<Arc<Schema>> {
            assert_eq!(id, SchemaId::new(2));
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
            Err(SchemaRegError::not_supported(
                "UseLatestVersion never registers",
            ))
        }
    }

    fn encoder(registry: &Arc<Latest>) -> AvroSchemaEncoder<Arc<Latest>> {
        AvroSchemaEncoder::builder()
            .registry(Arc::clone(registry))
            .schema(LOCAL)
            .resolution(SchemaResolution::UseLatestVersion)
            .build()
            .unwrap()
    }

    fn local_value() -> Value {
        Value::Record(vec![
            ("id".into(), Value::Int(1)),
            ("qty".into(), Value::Int(3)),
        ])
    }

    /// The frame names version 2, so the bytes must be version 2's: a consumer
    /// decodes the default for the added field and the promoted `long`.
    #[tokio::test]
    async fn the_payload_is_written_with_the_latest_schema() {
        let registry = Latest::new(LATEST);
        let framed = encoder(&registry)
            .encode_value(local_value(), "orders", EncodeTarget::Value, ())
            .await
            .unwrap();
        assert_eq!(&framed[..5], &[0, 0, 0, 0, 2]);

        let decoded = AvroSchemaDecoder::new(registry)
            .decode_value(framed)
            .await
            .unwrap();
        assert_eq!(
            decoded,
            Value::Record(vec![
                ("note".into(), Value::String(String::new())),
                ("id".into(), Value::Int(1)),
                ("qty".into(), Value::Long(3)),
            ])
        );
    }

    /// A required field the local schema does not have cannot be filled in:
    /// the encode fails rather than framing bytes nobody can read.
    #[tokio::test]
    async fn a_value_the_latest_schema_cannot_hold_is_an_encode_error() {
        let registry = Latest::new(UNREACHABLE);
        let err = encoder(&registry)
            .encode_value(local_value(), "orders", EncodeTarget::Value, ())
            .await
            .unwrap_err();
        assert!(err.is_wire_format_error(), "{err}");
        assert!(err.to_string().contains("latest version"), "{err}");
    }

    /// The common case — the latest version *is* the local schema — writes
    /// exactly what the encoder's own schema writes.
    #[tokio::test]
    async fn an_identical_latest_schema_changes_nothing() {
        let registry = Latest::new(LOCAL);
        let framed = encoder(&registry)
            .encode_value(local_value(), "orders", EncodeTarget::Value, ())
            .await
            .unwrap();
        assert_eq!(&framed[5..], &[2, 6]);
    }
}

#[cfg(feature = "json")]
mod latest_json {
    use super::*;
    use bytes::Bytes;
    use schemreg::{
        JsonSchemaDecoder, JsonSchemaEncoder, SchemaIdPlacement, SchemaRegError, WireRecord,
    };
    use serde_json::json;

    const LOCAL: &str = r#"{"type":"object","required":["id"]}"#;
    const WRITER: &str = r#"{"type":"object","required":["sku"]}"#;
    const TARGET: EncodeTarget = EncodeTarget::Value;

    struct Latest(Schema, AtomicU32);
    impl SchemaRegistryClient for Latest {
        async fn get_latest_schema(&self, _: &str) -> Result<Arc<Schema>> {
            self.1.fetch_add(1, Ordering::SeqCst);
            Ok(Arc::new(self.0.clone()))
        }
        async fn get_schema_by_id(&self, id: SchemaId) -> Result<Arc<Schema>> {
            assert_eq!(Some(id), self.0.id);
            Ok(Arc::new(self.0.clone()))
        }
        async fn get_schema_by_guid(&self, guid: SchemaGuid) -> Result<Arc<Schema>> {
            assert_eq!(Some(guid), self.0.guid);
            Ok(Arc::new(self.0.clone()))
        }
        async fn get_schema_by_version(&self, _: &str, _: SchemaVersion) -> Result<Arc<Schema>> {
            panic!("unexpected reference")
        }
        async fn register_schema(
            &self,
            _: &str,
            _: &str,
            _: SchemaType,
            _: &[SchemaReference],
        ) -> Result<SchemaId> {
            panic!("latest must never register")
        }
    }

    fn encoder(r: Arc<Latest>, framing: Framing, validate: bool) -> JsonSchemaEncoder<Arc<Latest>> {
        placed_encoder(r, framing, validate, SchemaIdPlacement::Prefix)
    }

    fn placed_encoder(
        r: Arc<Latest>,
        framing: Framing,
        validate: bool,
        placement: SchemaIdPlacement,
    ) -> JsonSchemaEncoder<Arc<Latest>> {
        JsonSchemaEncoder::builder()
            .registry(r)
            .schema(LOCAL)
            .resolution(SchemaResolution::UseLatestVersion)
            .framing(framing)
            .placement(placement)
            .validate(validate)
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn validation_matches_both_contracts() -> Result<()> {
        for framing in [Framing::SchemaId, Framing::SchemaGuid] {
            let r = Arc::new(Latest(
                Schema::new(2u32, SchemaType::Json, WRITER).with_guid(GUID),
                AtomicU32::new(0),
            ));
            let enc = encoder(r.clone(), framing, true);
            enc.prepare("orders", TARGET).await?;
            let hdr = placed_encoder(r.clone(), framing, true, SchemaIdPlacement::Header);
            hdr.prepare("orders", TARGET).await?;
            for invalid in [
                json!({"id":"private-marker"}),
                json!({"sku":"private-marker"}),
            ] {
                let mut headers: Vec<(String, Bytes)> = Vec::new();
                for err in [
                    enc.encode(&invalid, "orders", TARGET, ())
                        .await
                        .unwrap_err(),
                    hdr.encode(&invalid, "orders", TARGET, &mut headers)
                        .await
                        .unwrap_err(),
                    enc.try_encode(&invalid, "orders", TARGET, ()).unwrap_err(),
                    hdr.try_encode(&invalid, "orders", TARGET, &mut headers)
                        .unwrap_err(),
                ] {
                    assert!(err.is_wire_format_error() && !err.is_retryable());
                    assert!(!err.to_string().contains("private-marker"));
                }
                assert!(headers.is_empty(), "a rejected value writes no header");
            }
            let valid = json!({"id":1,"sku":"A"});
            let dec = JsonSchemaDecoder::builder()
                .registry(r.clone())
                .validate(true)
                .build()?;
            assert_eq!(
                dec.decode::<serde_json::Value>(enc.try_encode(&valid, "orders", TARGET, ())?)
                    .await?,
                valid
            );
            let mut headers: Vec<(String, Bytes)> = Vec::new();
            let payload = hdr.try_encode(&valid, "orders", TARGET, &mut headers)?;
            assert_eq!(
                dec.decode::<serde_json::Value>(WireRecord::from_headers(
                    TARGET, payload, &headers
                ))
                .await?,
                valid
            );
            // One latest-version lookup per encoder: the prefix and the
            // header encoder each resolve the subject once.
            assert_eq!(r.1.load(Ordering::SeqCst), 2);
            enc.invalidate_subject("orders-value");
            assert!(
                enc.try_encode(&valid, "orders", TARGET, ())
                    .unwrap_err()
                    .is_not_cached()
            );
            encoder(r, framing, false)
                .encode(&json!({}), "orders", TARGET, ())
                .await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn reject_wrong_type_even_when_validation_disabled() {
        let r = Arc::new(Latest(
            Schema::new(2u32, SchemaType::Avro, LOCAL),
            AtomicU32::new(0),
        ));
        let enc = encoder(r, Framing::SchemaId, false);
        let err: SchemaRegError = enc.prepare("orders", TARGET).await.unwrap_err();
        assert!(!err.is_retryable());
        assert_eq!(enc.cached_subject_count(), 0);
    }
}
