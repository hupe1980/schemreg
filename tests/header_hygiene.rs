//! Header hygiene: an encoder given a record's forwarded headers leaves exactly
//! the schema-ID header its own placement implies — none for a prefix, one
//! fresh one for header placement — and touches nothing else.
//!
//! Before 0.12 a pipeline that re-produced a header-framed record with prefix
//! framing and forwarded the inbound headers shipped a stale
//! `__value_schema_id`; header-first consumers then decoded the new payload
//! under the upstream schema, sometimes without an error.
#![cfg(all(
    feature = "confluent",
    feature = "avro",
    feature = "json",
    feature = "protobuf",
    feature = "testing"
))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use bytes::Bytes;
use prost_reflect::DescriptorPool;
use prost_reflect::prost_types::Timestamp;
use schemreg::testing::{FailureClass, InMemoryRegistry};
use schemreg::{
    AvroSchemaDecoder, AvroSchemaEncoder, ConfluentSchemaEncoder, EncodeTarget, JsonSchemaDecoder,
    JsonSchemaEncoder, ProtobufSchemaDecoder, ProtobufSchemaEncoder, RecordHeaders, Result,
    SchemaId, SchemaIdPlacement, SchemaType, WireRecord, encode_schema_id_header,
    schema_id_header_name,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

const AVRO_ORDER: &str = r#"{"type":"record","name":"Order","namespace":"shop",
    "fields":[{"name":"id","type":"string"},{"name":"quantity","type":"int"}]}"#;
const JSON_ORDER: &str = r#"{"type":"object","properties":{"id":{"type":"string"}},
    "required":["id"],"additionalProperties":false}"#;
const PROTO: &str = "syntax = \"proto3\";";

type Headers = Vec<(String, Bytes)>;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Order {
    id: String,
    quantity: i32,
}

fn order() -> Order {
    Order {
        id: "o-1".into(),
        quantity: 3,
    }
}

#[derive(Debug, Clone, Copy)]
enum Codec {
    Confluent,
    Avro,
    Json,
    Protobuf,
}

const CODECS: [Codec; 4] = [Codec::Confluent, Codec::Avro, Codec::Json, Codec::Protobuf];
const PLACEMENTS: [SchemaIdPlacement; 2] = [SchemaIdPlacement::Prefix, SchemaIdPlacement::Header];
const TARGETS: [EncodeTarget; 2] = [EncodeTarget::Key, EncodeTarget::Value];

fn other(target: EncodeTarget) -> EncodeTarget {
    match target {
        EncodeTarget::Key => EncodeTarget::Value,
        EncodeTarget::Value => EncodeTarget::Key,
    }
}

/// What an upstream record forwards: a stale schema-ID header for `target`'s
/// side, twice, around an unrelated header and the other side's header.
fn forwarded(target: EncodeTarget, marker: &'static [u8]) -> Headers {
    let side = schema_id_header_name(target);
    let stale = encode_schema_id_header(SchemaId::new(999), None);
    vec![
        (side.into(), stale.clone()),
        ("traceparent".into(), Bytes::from_static(marker)),
        (
            schema_id_header_name(other(target)).into(),
            Bytes::from_static(b"other-side"),
        ),
        (side.into(), stale),
    ]
}

/// `forwarded` with the side's headers gone: what must survive, in order.
fn untouched(target: EncodeTarget, marker: &'static [u8]) -> Headers {
    let side = schema_id_header_name(target);
    forwarded(target, marker)
        .into_iter()
        .filter(|(name, _)| name != side)
        .collect()
}

fn schema_for(codec: Codec) -> (&'static str, SchemaType) {
    match codec {
        Codec::Confluent | Codec::Json => (JSON_ORDER, SchemaType::Json),
        Codec::Avro => (AVRO_ORDER, SchemaType::Avro),
        Codec::Protobuf => (PROTO, SchemaType::Protobuf),
    }
}

fn timestamp() -> Timestamp {
    Timestamp {
        seconds: 9,
        nanos: 0,
    }
}

/// Encode one record with `codec`, through `prepare` + `try_encode` when
/// `prepared`, otherwise through the async `encode`.
async fn encode(
    registry: &InMemoryRegistry,
    codec: Codec,
    placement: SchemaIdPlacement,
    target: EncodeTarget,
    prepared: bool,
    headers: &mut Headers,
) -> Result<Bytes> {
    let (schema, schema_type) = schema_for(codec);
    match codec {
        Codec::Confluent => {
            let enc = ConfluentSchemaEncoder::builder()
                .registry(registry.clone())
                .schema(schema, schema_type)
                .placement(placement)
                .build()?;
            let payload = Bytes::from_static(br#"{"id":"o-1"}"#);
            if prepared {
                enc.prepare("orders", target).await?;
                enc.try_encode(payload, "orders", target, headers)
            } else {
                enc.encode(payload, "orders", target, headers).await
            }
        }
        Codec::Avro => {
            let enc = AvroSchemaEncoder::builder()
                .registry(registry.clone())
                .schema(schema)
                .placement(placement)
                .build()?;
            if prepared {
                enc.prepare("orders", target).await?;
                enc.try_encode(&order(), "orders", target, headers)
            } else {
                enc.encode(&order(), "orders", target, headers).await
            }
        }
        Codec::Json => {
            let enc = JsonSchemaEncoder::builder()
                .registry(registry.clone())
                .schema(schema)
                .placement(placement)
                .build()?;
            let value = json!({"id": "o-1"});
            if prepared {
                enc.prepare("orders", target).await?;
                enc.try_encode(&value, "orders", target, headers)
            } else {
                enc.encode(&value, "orders", target, headers).await
            }
        }
        Codec::Protobuf => {
            let descriptor = DescriptorPool::global()
                .get_message_by_name("google.protobuf.Timestamp")
                .unwrap();
            let enc = ProtobufSchemaEncoder::builder()
                .registry(registry.clone())
                .schema(schema)
                .descriptor(descriptor)
                .placement(placement)
                .build()?;
            if prepared {
                enc.prepare("orders", target).await?;
                enc.try_encode(&timestamp(), "orders", target, headers)
            } else {
                enc.encode(&timestamp(), "orders", target, headers).await
            }
        }
    }
}

/// Decode header-first, as a Confluent consumer would, and check the value.
async fn assert_decodes(
    registry: &InMemoryRegistry,
    codec: Codec,
    target: EncodeTarget,
    payload: Bytes,
    headers: &Headers,
) {
    let record = WireRecord::from_headers(target, payload, headers);
    match codec {
        Codec::Confluent | Codec::Json => {
            let value: serde_json::Value = JsonSchemaDecoder::new(registry.clone())
                .decode(record)
                .await
                .unwrap();
            assert_eq!(value, json!({"id": "o-1"}));
        }
        Codec::Avro => {
            let value: Order = AvroSchemaDecoder::new(registry.clone())
                .decode(record)
                .await
                .unwrap();
            assert_eq!(value, order());
        }
        Codec::Protobuf => {
            let value: Timestamp = ProtobufSchemaDecoder::new(registry.clone())
                .decode(record)
                .unwrap();
            assert_eq!(value, timestamp());
        }
    }
}

#[tokio::test]
async fn every_encoder_leaves_exactly_its_own_schema_id_header() {
    let mut cases = 0;
    for codec in CODECS {
        for placement in PLACEMENTS {
            for target in TARGETS {
                for prepared in [false, true] {
                    let case = format!("{codec:?} {placement:?} {target} prepared={prepared}");
                    let registry = InMemoryRegistry::new();
                    let mut headers = forwarded(target, b"00-trace");
                    let payload =
                        encode(&registry, codec, placement, target, prepared, &mut headers)
                            .await
                            .unwrap_or_else(|e| panic!("{case}: {e}"));

                    let side = schema_id_header_name(target);
                    let (own, rest): (Headers, Headers) =
                        headers.iter().cloned().partition(|(name, _)| name == side);
                    assert_eq!(
                        rest,
                        untouched(target, b"00-trace"),
                        "{case}: other headers"
                    );
                    match placement {
                        SchemaIdPlacement::Prefix => assert!(own.is_empty(), "{case}: {own:?}"),
                        SchemaIdPlacement::Header => {
                            assert_eq!(own.len(), 1, "{case}: {own:?}");
                            assert_eq!(headers.last().unwrap().0, side, "{case}: appended last");
                        }
                    }
                    assert_decodes(&registry, codec, target, payload, &headers).await;
                    cases += 1;
                }
            }
        }
    }
    assert_eq!(cases, 32);
}

#[tokio::test]
async fn a_failed_encode_leaves_the_headers_as_they_were() {
    for codec in CODECS {
        for placement in PLACEMENTS {
            let target = EncodeTarget::Value;

            // A registry failure while resolving the subject.
            let registry = InMemoryRegistry::new();
            registry.fail_next(FailureClass::Unavailable, None);
            let mut headers = forwarded(target, b"00-trace");
            let err = encode(&registry, codec, placement, target, false, &mut headers)
                .await
                .unwrap_err();
            assert!(err.is_retryable(), "{codec:?}: {err}");
            assert_eq!(
                headers,
                forwarded(target, b"00-trace"),
                "{codec:?} {placement:?}"
            );
        }
    }

    // A cold prepared encoder answers NotCached without touching anything.
    let registry = InMemoryRegistry::new();
    let enc = AvroSchemaEncoder::builder()
        .registry(registry)
        .schema(AVRO_ORDER)
        .placement(SchemaIdPlacement::Header)
        .build()
        .unwrap();
    let mut headers = forwarded(EncodeTarget::Value, b"00-trace");
    let err = enc
        .try_encode(&order(), "orders", EncodeTarget::Value, &mut headers)
        .unwrap_err();
    assert_eq!(err.missing_subject(), Some("orders-value"));
    assert_eq!(headers, forwarded(EncodeTarget::Value, b"00-trace"));

    // A value the schema rejects.
    let enc = JsonSchemaEncoder::builder()
        .registry(InMemoryRegistry::new())
        .schema(JSON_ORDER)
        .placement(SchemaIdPlacement::Header)
        .build()
        .unwrap();
    let mut headers = forwarded(EncodeTarget::Value, b"00-trace");
    enc.encode(
        &json!({"id": 1}),
        "orders",
        EncodeTarget::Value,
        &mut headers,
    )
    .await
    .unwrap_err();
    assert_eq!(headers, forwarded(EncodeTarget::Value, b"00-trace"));
}

#[tokio::test]
async fn header_placement_without_a_header_list_is_a_configuration_error() {
    let enc = AvroSchemaEncoder::builder()
        .registry(InMemoryRegistry::new())
        .schema(AVRO_ORDER)
        .placement(SchemaIdPlacement::Header)
        .build()
        .unwrap();
    let err = enc
        .encode(&order(), "orders", EncodeTarget::Value, ())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("header placement"), "{err}");
}

#[tokio::test]
async fn errors_never_echo_forwarded_header_values() {
    const MARKER: &[u8] = b"secret-token-4711";
    let registry = InMemoryRegistry::new();
    registry.fail_next(FailureClass::Unauthorized, None);
    let mut headers = forwarded(EncodeTarget::Value, MARKER);
    let err = encode(
        &registry,
        Codec::Avro,
        SchemaIdPlacement::Header,
        EncodeTarget::Value,
        false,
        &mut headers,
    )
    .await
    .unwrap_err();
    let text = format!("{err} {err:?}");
    assert!(!text.contains("secret-token-4711"), "{text}");
}

/// A header type from some other Kafka client: implementing the trait takes
/// three methods and no Kafka dependency.
#[derive(Default)]
struct ClientHeaders(Vec<(String, Vec<u8>)>);

impl RecordHeaders for ClientHeaders {
    fn remove_header(&mut self, name: &str) {
        self.0.retain(|(n, _)| n != name);
    }
    fn push_header(&mut self, name: &'static str, value: Bytes) {
        self.0.push((name.to_owned(), value.to_vec()));
    }
    fn header(&self, name: &str) -> Option<&[u8]> {
        self.0
            .iter()
            .rev()
            .find(|(n, _)| n == name)
            .map(|(_, v)| &v[..])
    }
}

#[tokio::test]
async fn a_user_defined_header_type_works_with_every_placement() {
    let registry = InMemoryRegistry::new();
    for placement in PLACEMENTS {
        let enc = AvroSchemaEncoder::builder()
            .registry(registry.clone())
            .schema(AVRO_ORDER)
            .placement(placement)
            .build()
            .unwrap();
        let mut headers = ClientHeaders(vec![(
            "__value_schema_id".into(),
            encode_schema_id_header(SchemaId::new(999), None).to_vec(),
        )]);
        let payload = enc
            .encode(&order(), "orders", EncodeTarget::Value, &mut headers)
            .await
            .unwrap();
        let record = WireRecord::from_headers(EncodeTarget::Value, payload, &headers);
        assert_eq!(record.placement(), placement);
        let value: Order = AvroSchemaDecoder::new(registry.clone())
            .decode(record)
            .await
            .unwrap();
        assert_eq!(value, order());
    }
}
