//! CPU costs only. Each warm group asserts that registry traffic stayed flat.
#[path = "../tests/support/mod.rs"]
mod support;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use prost_reflect::prost_types::{
    DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
    field_descriptor_proto::Type,
};
use schemreg::{
    AvroSchemaDecoder, AvroSchemaEncoder, EncodeTarget, JsonSchemaDecoder, JsonSchemaEncoder,
    ProtobufSchemaDecoder, ProtobufSchemaEncoder,
    SchemaIdPlacement::{Header, Prefix},
    SchemaResolution, SchemaType,
};
use std::hint::black_box;
use std::sync::{Arc, atomic::Ordering};
use support::Registry;

const VALUE: EncodeTarget = EncodeTarget::Value;
const TOPIC: &str = "orders";
/// A record's header list. The header benches reuse one: each encode replaces
/// the schema-id header, so the list never grows.
type Headers = Vec<(String, bytes::Bytes)>;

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
            let build = |placement| {
                JsonSchemaEncoder::builder()
                    .registry(r.clone())
                    .schema(json)
                    .resolution(SchemaResolution::LookupOnly)
                    .validate(validate)
                    .placement(placement)
                    .build()
                    .unwrap()
            };
            let (enc, header_enc) = (build(Prefix), build(Header));
            let dec = JsonSchemaDecoder::builder()
                .registry(r.clone())
                .validate(validate)
                .build()
                .unwrap();
            let value = serde_json::json!(text);
            let frame = rt.block_on(enc.encode(&value, TOPIC, VALUE, ())).unwrap();
            let decoded: serde_json::Value = rt.block_on(dec.decode(frame.clone())).unwrap();
            assert_eq!(decoded, value);
            rt.block_on(header_enc.prepare(TOPIC, VALUE)).unwrap();
            let mut headers = Headers::new();
            let calls = r.reads.load(Ordering::Relaxed);
            let label = if validate { "json" } else { "json_unchecked" };
            group.bench_function(format!("{label}/prepared"), |b| {
                b.iter(|| enc.try_encode(black_box(&value), TOPIC, VALUE, ()).unwrap())
            });
            group.bench_function(format!("{label}/header"), |b| {
                b.iter(|| {
                    header_enc
                        .try_encode(black_box(&value), TOPIC, VALUE, &mut headers)
                        .unwrap()
                })
            });
            group.bench_function(format!("{label}/async"), |b| {
                b.to_async(&rt).iter(|| async {
                    enc.encode(black_box(&value), TOPIC, VALUE, ())
                        .await
                        .unwrap()
                })
            });
            group.bench_function(format!("{label}/decode"), |b| {
                b.iter(|| dec.try_decode::<serde_json::Value>(frame.clone()).unwrap())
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
        let build = |placement| {
            AvroSchemaEncoder::builder()
                .registry(r.clone())
                .schema(avro)
                .resolution(SchemaResolution::LookupOnly)
                .placement(placement)
                .build()
                .unwrap()
        };
        let (enc, header_enc) = (build(Prefix), build(Header));
        let dec = AvroSchemaDecoder::new(r.clone());
        let frame = rt.block_on(enc.encode(&text, TOPIC, VALUE, ())).unwrap();
        assert_eq!(
            rt.block_on(dec.decode::<String>(frame.clone())).unwrap(),
            text
        );
        rt.block_on(header_enc.prepare(TOPIC, VALUE)).unwrap();
        let mut headers = Headers::new();
        let calls = r.reads.load(Ordering::Relaxed);
        group.bench_function("avro/prepared", |b| {
            b.iter(|| enc.try_encode(black_box(&text), TOPIC, VALUE, ()).unwrap())
        });
        group.bench_function("avro/header", |b| {
            b.iter(|| {
                header_enc
                    .try_encode(black_box(&text), TOPIC, VALUE, &mut headers)
                    .unwrap()
            })
        });
        group.bench_function("avro/async", |b| {
            b.to_async(&rt).iter(|| async {
                enc.encode(black_box(&text), TOPIC, VALUE, ())
                    .await
                    .unwrap()
            })
        });
        group.bench_function("avro/decode", |b| {
            b.iter(|| dec.try_decode::<String>(frame.clone()).unwrap())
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
        let build = |placement| {
            ProtobufSchemaEncoder::builder()
                .registry(r.clone())
                .schema(proto)
                .descriptor(pool.get_message_by_name("Text").unwrap())
                .resolution(SchemaResolution::LookupOnly)
                .placement(placement)
                .build()
                .unwrap()
        };
        let (enc, header_enc) = (build(Prefix), build(Header));
        let dec = ProtobufSchemaDecoder::new(r.clone());
        let frame = rt.block_on(enc.encode(&text, TOPIC, VALUE, ())).unwrap();
        rt.block_on(header_enc.prepare(TOPIC, VALUE)).unwrap();
        let mut headers = Headers::new();
        assert_eq!(
            rt.block_on(dec.decode::<String>(frame.clone())).unwrap(),
            text
        );
        let calls = r.reads.load(Ordering::Relaxed);
        group.bench_function("protobuf/prepared", |b| {
            b.iter(|| enc.try_encode(black_box(&text), TOPIC, VALUE, ()).unwrap())
        });
        group.bench_function("protobuf/header", |b| {
            b.iter(|| {
                header_enc
                    .try_encode(black_box(&text), TOPIC, VALUE, &mut headers)
                    .unwrap()
            })
        });
        group.bench_function("protobuf/async", |b| {
            b.to_async(&rt).iter(|| async {
                enc.encode(black_box(&text), TOPIC, VALUE, ())
                    .await
                    .unwrap()
            })
        });
        group.bench_function("protobuf/decode", |b| {
            b.iter(|| dec.try_decode::<String>(frame.clone()).unwrap())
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
/// What a CEL condition adds to a small JSON and Avro record.
#[cfg(all(feature = "cel", feature = "testing"))]
fn bench_rules(c: &mut Criterion) {
    use schemreg::testing::InMemoryRegistry;
    use schemreg::{Rule, RuleKind, RuleMode, RuleSet};

    #[derive(serde::Serialize)]
    struct Order {
        id: String,
        amount: i64,
        tags: Vec<String>,
    }
    let order = Order {
        id: "order-1".into(),
        amount: 5,
        tags: vec!["a".into(), "b".into(), "c".into()],
    };
    let json = r#"{"type":"object"}"#;
    let avro = r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"string"},
        {"name":"amount","type":"long"},{"name":"tags","type":{"type":"array","items":"string"}}]}"#;
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let mut group = c.benchmark_group("rules");
    for (label, expr) in [
        ("none", None),
        ("compare", Some("message.amount > 0")),
        (
            "regex_and_loop",
            Some("message.id.matches('^order-[0-9]+$') && message.tags.all(t, size(t) < 9)"),
        ),
    ] {
        let rules = expr.map(|e| {
            RuleSet::domain([
                Rule::new("check", RuleKind::Condition, RuleMode::Write, "CEL").expr(e),
            ])
        });
        let registry = |kind, schema: &str| {
            InMemoryRegistry::builder()
                .schema_with_contract("orders-value", schema, kind, None, rules.clone())
                .build()
        };
        let enc = JsonSchemaEncoder::builder()
            .registry(registry(SchemaType::Json, json))
            .schema(json)
            .build()
            .unwrap();
        rt.block_on(enc.prepare(TOPIC, VALUE)).unwrap();
        group.bench_function(format!("json/{label}"), |b| {
            b.iter(|| enc.try_encode(black_box(&order), TOPIC, VALUE, ()).unwrap())
        });
        let enc = AvroSchemaEncoder::builder()
            .registry(registry(SchemaType::Avro, avro))
            .schema(avro)
            .build()
            .unwrap();
        rt.block_on(enc.prepare(TOPIC, VALUE)).unwrap();
        group.bench_function(format!("avro/{label}"), |b| {
            b.iter(|| enc.try_encode(black_box(&order), TOPIC, VALUE, ()).unwrap())
        });
    }
    group.finish();
}

#[cfg(not(all(feature = "cel", feature = "testing")))]
fn bench_rules(_: &mut Criterion) {}

criterion_group!(benches, bench, bench_rules);
criterion_main!(benches);
