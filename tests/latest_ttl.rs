//! Producers that follow the latest version notice a new one.
#![cfg(all(feature = "avro", feature = "testing"))]

use std::time::Duration;

use schemreg::testing::{FailureClass, InMemoryRegistry};
use schemreg::{AvroSchemaEncoder, EncodeTarget, SchemaResolution, SchemaType};
use schemreg::{SchemaKey, SchemaRegistryClient};

const V1: &str = r#"{"type":"record","name":"O","fields":[{"name":"id","type":"int"}]}"#;
const V2: &str = r#"{"type":"record","name":"O","fields":[{"name":"id","type":"int"},{"name":"n","type":"int","default":0}]}"#;
const SIDE: EncodeTarget = EncodeTarget::Value;

#[derive(serde::Serialize)]
struct O {
    id: i32,
}

fn registry() -> InMemoryRegistry {
    InMemoryRegistry::builder()
        .schema("orders-value", V1, SchemaType::Avro)
        .build()
}

fn encoder(
    registry: &InMemoryRegistry,
    resolution: SchemaResolution,
) -> AvroSchemaEncoder<InMemoryRegistry> {
    AvroSchemaEncoder::builder()
        .registry(registry.clone())
        .schema(V1)
        .resolution(resolution)
        .build()
        .unwrap()
}

async fn publish_v2(registry: &InMemoryRegistry) -> SchemaKey {
    let id = registry
        .register_schema("orders-value", V2, SchemaType::Avro, &[])
        .await
        .unwrap();
    SchemaKey::Id(id)
}

#[tokio::test(start_paused = true)]
async fn a_new_version_is_picked_up_after_the_ttl_and_not_before() {
    let registry = registry();
    let encoder = encoder(&registry, SchemaResolution::UseLatestVersion);
    let v1 = encoder.prepare("orders", SIDE).await.unwrap();
    let v2 = publish_v2(&registry).await;
    assert_ne!(v1, v2);

    tokio::time::advance(schemreg::DEFAULT_LATEST_TTL - Duration::from_millis(1)).await;
    assert_eq!(encoder.prepare("orders", SIDE).await.unwrap(), v1);

    tokio::time::advance(Duration::from_millis(1)).await;
    // The synchronous path never fetches and never loses its entry.
    let old = encoder
        .try_encode(&O { id: 1 }, "orders", SIDE, ())
        .unwrap();
    assert_eq!(schemreg::decode_wire_format(&old).unwrap().0, v1);

    let new = encoder
        .encode(&O { id: 1 }, "orders", SIDE, ())
        .await
        .unwrap();
    let (key, payload) = schemreg::decode_wire_format(&new).unwrap();
    assert_eq!(
        (key, payload),
        (v2, &[2u8, 0][..]),
        "written with version 2"
    );
}

#[tokio::test(start_paused = true)]
async fn an_outage_keeps_the_version_in_use_for_another_period() {
    let registry = registry();
    let encoder = encoder(&registry, SchemaResolution::UseLatestVersion);
    let v1 = encoder.prepare("orders", SIDE).await.unwrap();
    let v2 = publish_v2(&registry).await;

    tokio::time::advance(schemreg::DEFAULT_LATEST_TTL).await;
    registry.fail_next(FailureClass::Throttled, None);
    assert_eq!(encoder.prepare("orders", SIDE).await.unwrap(), v1);
    // The failure is not retried on every record.
    assert_eq!(encoder.prepare("orders", SIDE).await.unwrap(), v1);

    tokio::time::advance(schemreg::DEFAULT_LATEST_TTL).await;
    assert_eq!(encoder.prepare("orders", SIDE).await.unwrap(), v2);
}

#[tokio::test(start_paused = true)]
async fn an_exact_schema_is_never_looked_up_twice() {
    let registry = registry();
    let encoder = encoder(&registry, SchemaResolution::LookupOnly);
    encoder.prepare("orders", SIDE).await.unwrap();
    let before = registry.counters().total_attempts();
    tokio::time::advance(Duration::from_secs(86_400)).await;
    encoder.prepare("orders", SIDE).await.unwrap();
    assert_eq!(registry.counters().total_attempts(), before);
}

#[tokio::test(start_paused = true)]
async fn the_ttl_can_be_changed_or_switched_off() {
    let registry = registry();
    let build = |ttl| {
        AvroSchemaEncoder::builder()
            .registry(registry.clone())
            .schema(V1)
            .resolution(SchemaResolution::UseLatestVersion)
            .latest_ttl(ttl)
            .build()
            .unwrap()
    };
    let (never, always) = (build(Duration::MAX), build(Duration::ZERO));
    let v1 = never.prepare("orders", SIDE).await.unwrap();
    always.prepare("orders", SIDE).await.unwrap();
    let v2 = publish_v2(&registry).await;
    tokio::time::advance(Duration::from_secs(86_400)).await;
    assert_eq!(never.prepare("orders", SIDE).await.unwrap(), v1);
    assert_eq!(always.prepare("orders", SIDE).await.unwrap(), v2);
}
