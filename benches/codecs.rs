//! CPU costs only. Each warm group asserts that registry traffic stayed flat.
#[path = "../examples/support/mod.rs"]
mod support;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use prost_reflect::prost_types::{
    DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
    field_descriptor_proto::Type,
};
use schemreg::{
    AvroSchemaDecoder, AvroSchemaEncoder, EncodeTarget, JsonSchemaDecoder, JsonSchemaEncoder,
    ProtobufSchemaDecoder, ProtobufSchemaEncoder, SchemaResolution, SchemaType,
};
use std::hint::black_box;
use std::sync::{Arc, atomic::Ordering};
use support::Registry;

const VALUE: EncodeTarget = EncodeTarget::Value;
const TOPIC: &str = "orders";

fn bench(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let json = r#"{"type":"string"}"#;
    let avro = r#""string""#;
    let proto = r#"syntax = "proto3"; message Text { string value = 1; }"#;
    let pool = prost_reflect::DescriptorPool::from_file_descriptor_set(FileDescriptorSet {
        file: vec![FileDescriptorProto {
            name: Some("text.proto".into()),
            syntax: Some("proto3".into()),
            message_type: vec![DescriptorProto {
                name: Some("Text".into()),
                field: vec![FieldDescriptorProto {
                    name: Some("value".into()),
                    number: Some(1),
                    r#type: Some(Type::String as i32),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    })
    .unwrap();
    for size in [64, 1024, 65536] {
        let text = "a".repeat(size);
        let mut group = c.benchmark_group(format!("codec/{size}"));
        group.throughput(Throughput::Elements(1));
        for validate in [true, false] {
            let r = Arc::new(Registry::new(SchemaType::Json, json));
            let enc = JsonSchemaEncoder::builder()
                .registry(r.clone())
                .schema(json)
                .resolution(SchemaResolution::LookupOnly)
                .validate_on_encode(validate)
                .build()
                .unwrap();
            let dec = if validate {
                JsonSchemaDecoder::with_validation(r.clone())
            } else {
                JsonSchemaDecoder::new(r.clone())
            };
            let value = serde_json::json!(text);
            let frame = rt.block_on(enc.encode(&value, TOPIC, VALUE)).unwrap();
            assert_eq!(rt.block_on(dec.decode(frame.clone())).unwrap(), value);
            let calls = r.reads.load(Ordering::Relaxed);
            let label = if validate { "json" } else { "json_unchecked" };
            group.bench_function(format!("{label}/prepared"), |b| {
                b.iter(|| enc.try_encode(black_box(&value), TOPIC, VALUE).unwrap())
            });
            group.bench_function(format!("{label}/header"), |b| {
                b.iter(|| {
                    enc.try_encode_with_header(black_box(&value), TOPIC, VALUE)
                        .unwrap()
                })
            });
            group.bench_function(format!("{label}/async"), |b| {
                b.to_async(&rt)
                    .iter(|| async { enc.encode(black_box(&value), TOPIC, VALUE).await.unwrap() })
            });
            group.bench_function(format!("{label}/decode"), |b| {
                b.iter(|| dec.try_decode(frame.clone()).unwrap())
            });
            assert_eq!(r.reads.load(Ordering::Relaxed), calls);
            if size == 1024 {
                group.bench_function(format!("{}/prepare_after_invalidation", label), |b| {
                    b.to_async(&rt).iter(|| async {
                        enc.invalidate_subject("orders-value");
                        enc.prepare(TOPIC, VALUE).await.unwrap()
                    })
                });
            }
        }
        let r = Arc::new(Registry::new(SchemaType::Avro, avro));
        let enc = AvroSchemaEncoder::builder()
            .registry(r.clone())
            .schema(avro)
            .resolution(SchemaResolution::LookupOnly)
            .build()
            .unwrap();
        let dec = AvroSchemaDecoder::new(r.clone());
        let frame = rt.block_on(enc.encode_ser(&text, TOPIC, VALUE)).unwrap();
        assert_eq!(
            rt.block_on(dec.decode_de::<String>(frame.clone())).unwrap(),
            text
        );
        let calls = r.reads.load(Ordering::Relaxed);
        group.bench_function("avro/prepared", |b| {
            b.iter(|| enc.try_encode_ser(black_box(&text), TOPIC, VALUE).unwrap())
        });
        group.bench_function("avro/header", |b| {
            b.iter(|| {
                enc.try_encode_ser_with_header(black_box(&text), TOPIC, VALUE)
                    .unwrap()
            })
        });
        group.bench_function("avro/async", |b| {
            b.to_async(&rt).iter(|| async {
                enc.encode_ser(black_box(&text), TOPIC, VALUE)
                    .await
                    .unwrap()
            })
        });
        group.bench_function("avro/decode", |b| {
            b.iter(|| dec.try_decode_de::<String>(frame.clone()).unwrap())
        });
        assert_eq!(r.reads.load(Ordering::Relaxed), calls);
        if size == 1024 {
            group.bench_function(format!("{}/prepare_after_invalidation", "avro"), |b| {
                b.to_async(&rt).iter(|| async {
                    enc.invalidate_subject("orders-value");
                    enc.prepare(TOPIC, VALUE).await.unwrap()
                })
            });
        }

        let r = Arc::new(Registry::new(SchemaType::Protobuf, proto));
        let enc = ProtobufSchemaEncoder::builder()
            .registry(r.clone())
            .schema(proto)
            .descriptor(pool.get_message_by_name("Text").unwrap())
            .resolution(SchemaResolution::LookupOnly)
            .build()
            .unwrap();
        let dec = ProtobufSchemaDecoder::new(r.clone());
        let frame = rt.block_on(enc.encode(&text, TOPIC, VALUE)).unwrap();
        assert_eq!(dec.decode::<String>(frame.clone()).unwrap(), text);
        let calls = r.reads.load(Ordering::Relaxed);
        group.bench_function("protobuf/prepared", |b| {
            b.iter(|| enc.try_encode(black_box(&text), TOPIC, VALUE).unwrap())
        });
        group.bench_function("protobuf/header", |b| {
            b.iter(|| {
                enc.try_encode_with_header(black_box(&text), TOPIC, VALUE)
                    .unwrap()
            })
        });
        group.bench_function("protobuf/async", |b| {
            b.to_async(&rt)
                .iter(|| async { enc.encode(black_box(&text), TOPIC, VALUE).await.unwrap() })
        });
        group.bench_function("protobuf/decode", |b| {
            b.iter(|| dec.decode::<String>(frame.clone()).unwrap())
        });
        assert_eq!(r.reads.load(Ordering::Relaxed), calls);
        if size == 1024 {
            group.bench_function(format!("{}/prepare_after_invalidation", "protobuf"), |b| {
                b.to_async(&rt).iter(|| async {
                    enc.invalidate_subject("orders-value");
                    enc.prepare(TOPIC, VALUE).await.unwrap()
                })
            });
        }
    }
}
criterion_group!(benches, bench);
criterion_main!(benches);
