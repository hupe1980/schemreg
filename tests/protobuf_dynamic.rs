//! Decoding Protobuf from registered sources alone.
#![cfg(all(feature = "protobuf-dynamic", feature = "testing"))]

use prost_reflect::prost::Message;
use prost_reflect::{DynamicMessage, ReflectMessage, Value};
use schemreg::testing::InMemoryRegistry;
use schemreg::{
    DynamicProtobufDecoder, EncodeTarget, ProtobufSchemaEncoder, SchemaId, SchemaReference,
    SchemaRegistryClient, SchemaResolution, SchemaType, encode_protobuf_wire_format,
};

const MONEY: &str = "syntax = \"proto3\"; package shop; message Money { int64 cents = 1; }";
const LINE: &str = "syntax = \"proto3\"; package shop; import \"money.proto\"; \
     message Line { string sku = 1; Money price = 2; }";
// The map comes before the nested type: its synthetic entry message shares the
// nested-type numbering, and `Note` must still be found at the compiled index.
const ORDER: &str = "syntax = \"proto3\"; package shop; import \"line.proto\"; \
     import \"google/protobuf/timestamp.proto\"; \
     message Header { string id = 1; } \
     message Order { map<string, string> tags = 1; repeated Line lines = 2; \
       google.protobuf.Timestamp at = 3; message Note { string text = 1; } }";

async fn register(
    r: &InMemoryRegistry,
    subject: &str,
    text: &str,
    refs: &[(&str, &str)],
) -> SchemaId {
    let refs: Vec<_> = refs
        .iter()
        .map(|(name, subject)| SchemaReference::new(*name, *subject, 1))
        .collect();
    r.register_schema(subject, text, SchemaType::Protobuf, &refs)
        .await
        .unwrap()
}

async fn shop() -> (InMemoryRegistry, SchemaId) {
    let r = InMemoryRegistry::builder().build();
    register(&r, "money", MONEY, &[]).await;
    register(&r, "line", LINE, &[("money.proto", "money")]).await;
    let id = register(&r, "orders-value", ORDER, &[("line.proto", "line")]).await;
    (r, id)
}

#[tokio::test]
async fn transitive_imports_decode_without_generated_code() {
    let (registry, id) = shop().await;
    let decoder = DynamicProtobufDecoder::new(registry.clone());

    // Header at index 0, Order at index 1.
    // lines[0] = { sku: "A", price: { cents: 5 } }
    let payload = [0x12, 0x07, 0x0a, 0x01, b'A', 0x12, 0x02, 0x08, 0x05];
    let framed = encode_protobuf_wire_format(id, &[1], &payload);

    assert!(decoder.try_decode(&framed).unwrap_err().is_not_cached());
    let order = decoder.decode(&framed).await.unwrap();
    assert_eq!(order.descriptor().full_name(), "shop.Order");
    let lines = order.get_field_by_name("lines").unwrap();
    let line = lines.as_list().unwrap()[0].as_message().unwrap().clone();
    let price = line.get_field_by_name("price").unwrap();
    assert_eq!(
        *price
            .as_message()
            .unwrap()
            .get_field_by_name("cents")
            .unwrap(),
        Value::I64(5)
    );

    let before = registry.counters().total_attempts();
    assert_eq!(decoder.try_decode(&framed).unwrap(), order);
    assert_eq!(registry.counters().total_attempts(), before);
}

/// The path the encoder derives and the one the decoder follows must agree,
/// for every message including those numbered after a map entry.
#[tokio::test]
async fn every_message_is_found_at_the_path_the_encoder_derives() {
    let (registry, id) = shop().await;
    let decoder = DynamicProtobufDecoder::new(registry);
    let order = decoder
        .decode(encode_protobuf_wire_format(id, &[1], b""))
        .await
        .unwrap()
        .descriptor();
    for nested in order.child_messages() {
        let path = schemreg::message_index_path(&nested).unwrap();
        let framed = encode_protobuf_wire_format(
            id,
            &path,
            &DynamicMessage::new(nested.clone()).encode_to_vec(),
        );
        assert_eq!(decoder.try_decode(framed).unwrap().descriptor(), nested);
    }
}

#[tokio::test]
async fn a_path_outside_the_schema_and_a_foreign_schema_are_wire_errors() {
    let (registry, id) = shop().await;
    let avro = registry
        .register_schema("a", "\"string\"", SchemaType::Avro, &[])
        .await
        .unwrap();
    let decoder = DynamicProtobufDecoder::new(registry);
    for framed in [
        encode_protobuf_wire_format(id, &[9], b""),
        encode_protobuf_wire_format(id, &[1, 9], b""),
        encode_protobuf_wire_format(avro, &[0], b""),
    ] {
        let err = decoder.decode(framed).await.unwrap_err();
        assert!(err.is_wire_format_error(), "{err}");
    }
}

/// An import nobody supplied is an error naming it, never a disk or network read.
#[tokio::test]
async fn missing_imports_are_named_and_dependencies_fill_them() {
    let registry = InMemoryRegistry::builder().build();
    let id = register(&registry, "line", LINE, &[]).await;
    let framed = encode_protobuf_wire_format(id, &[0], b"");

    let err = DynamicProtobufDecoder::new(registry.clone())
        .decode(&framed)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("money.proto"), "{err}");

    let decoder = DynamicProtobufDecoder::builder()
        .registry(registry)
        .dependencies([("money.proto", MONEY)])
        .build()
        .unwrap();
    decoder.decode(&framed).await.unwrap();
}

/// A schema is untrusted input: nesting must not overflow the stack of an
/// ordinary worker thread.
#[test]
fn deeply_nested_sources_do_not_overflow_the_stack() {
    for depth in [100, 5_000] {
        let source = format!(
            "syntax = \"proto3\"; {}{}",
            "message M { ".repeat(depth),
            "}".repeat(depth)
        );
        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap()
                    .block_on(async {
                        let registry = InMemoryRegistry::builder().build();
                        let id = register(&registry, "deep", &source, &[]).await;
                        // Accepting or refusing are both fine; crashing is not.
                        let _ = DynamicProtobufDecoder::new(registry)
                            .decode(encode_protobuf_wire_format(id, &[0], b""))
                            .await;
                    });
            })
            .unwrap()
            .join()
            .unwrap();
    }
}

/// Framed Protobuf out, with the message type known only by name.
#[tokio::test]
async fn a_message_can_be_encoded_from_the_registered_schema_alone() {
    let (registry, id) = shop().await;
    let decoder = DynamicProtobufDecoder::new(registry.clone());
    let order = decoder.message_descriptor(id, "shop.Order").await.unwrap();
    let line = order.get_field_by_name("lines").unwrap();
    let mut item = DynamicMessage::new(line.kind().as_message().unwrap().clone());
    item.set_field_by_name("sku", Value::String("A".into()));
    let mut message = DynamicMessage::new(order.clone());
    message.set_field(&line, Value::List(vec![Value::Message(item)]));

    let schema = registry.get_schema_by_id(id).await.unwrap();
    let encoder = ProtobufSchemaEncoder::builder()
        .registry(registry)
        .schema(&*schema.schema)
        .references(schema.references.clone())
        .descriptor(order)
        .resolution(SchemaResolution::LookupOnly)
        .build()
        .unwrap();
    let framed = encoder
        .encode(&message, "orders", EncodeTarget::Value, ())
        .await
        .unwrap();
    assert_eq!(decoder.decode(framed).await.unwrap(), message);

    // An imported message cannot be named by this schema's records.
    for name in ["shop.Line", "shop.Nope"] {
        let err = decoder.message_descriptor(id, name).await.unwrap_err();
        assert!(err.to_string().contains(name), "{err}");
    }
}
