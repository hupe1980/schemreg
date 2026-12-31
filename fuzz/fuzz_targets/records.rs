#![cfg_attr(not(test), no_main)]

use libfuzzer_sys::Corpus;
use schemreg::*;

#[cfg(feature = "codecs")]
#[path = "../../tests/support/mod.rs"]
mod support;

#[cfg(feature = "codecs")]
fn codecs(bytes: &[u8]) {
    use std::sync::LazyLock;
    use support::Registry;
    static AVRO: LazyLock<AvroSchemaDecoder<Registry>> = LazyLock::new(|| {
        let d = AvroSchemaDecoder::new(Registry::new(SchemaType::Avro, r#""boolean""#));
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(d.prepare(SchemaId::new(42)))
            .unwrap();
        d
    });
    static JSON: LazyLock<JsonSchemaDecoder<Registry>> = LazyLock::new(|| {
        let d = JsonSchemaDecoder::builder()
            .registry(Registry::new(SchemaType::Json, "{}"))
            .validate(true)
            .build()
            .unwrap();
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(d.prepare(SchemaId::new(42)))
            .unwrap();
        d
    });
    static PROTO: LazyLock<ProtobufSchemaDecoder<Registry>> =
        LazyLock::new(|| {
            let d = ProtobufSchemaDecoder::new(Registry::new(SchemaType::Protobuf, ""));
            tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap()
                .block_on(d.prepare(SchemaId::new(42)))
                .unwrap();
            d
        });
    let payload = encode_wire_format(42u32, bytes);
    let _ = AVRO.try_decode_value(payload.clone());
    let _ = JSON.try_decode::<serde_json::Value>(payload.clone());
    let _ = PROTO.try_decode::<String>(payload);
    let header = encode_schema_id_header(42u32, None);
    // The fuzzed header comes last, so it is the one decoders honour.
    let headers: Vec<(String, Vec<u8>)> = vec![
        ("__value_schema_id".into(), header.to_vec()),
        ("__value_schema_id".into(), bytes.to_vec()),
    ];
    let record = WireRecord::from_headers(EncodeTarget::Value, bytes.to_vec(), &headers);
    let _ = AVRO.try_decode_value(record.clone());
    let _ = JSON.try_decode::<serde_json::Value>(record.clone());
    let _ = PROTO.try_decode::<String>(record);
}

#[cfg(not(test))]
libfuzzer_sys::fuzz_target!(|bytes: &[u8]| -> Corpus { exercise(bytes) });

fn exercise(bytes: &[u8]) -> Corpus {
    if bytes.len() > 65536 {
        return Corpus::Reject;
    }
    let _ = detect_wire_format(bytes);
    let _ = decode_wire_prefix(bytes);
    let _ = decode_schema_id_header(bytes);
    let _ = decode_protobuf_message_indexes(bytes);
    let _ = decode_glue_wire_format_borrowed(bytes);
    if let Ok((key, body)) = decode_wire_format(bytes) {
        assert_eq!(encode_wire_format(key, body).as_ref(), bytes);
        let _ = decode_protobuf_message_indexes(body);
    }
    #[cfg(feature = "codecs")]
    codecs(bytes);
    Corpus::Keep
}

#[test]
fn over_limit_input_does_not_prevent_the_next_record() {
    assert!(matches!(exercise(&vec![0; 65537]), Corpus::Reject));
    assert!(matches!(
        exercise(include_bytes!("../seeds/id")),
        Corpus::Keep
    ));
}
