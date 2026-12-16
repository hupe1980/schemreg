//! Per-operation latency, separate from Criterion's batched estimates.
#[path = "support/latency.rs"]
mod latency;
#[path = "../examples/support/mod.rs"]
mod support;

use schemreg::{EncodeTarget, JsonSchemaEncoder, SchemaResolution, SchemaType};
use std::sync::{Arc, atomic::Ordering};

fn main() {
    let schema = r#"{"type":"string","maxLength":1024}"#;
    let registry = Arc::new(support::Registry::new(SchemaType::Json, schema));
    let enc = JsonSchemaEncoder::builder()
        .registry(registry.clone())
        .schema(schema)
        .resolution(SchemaResolution::LookupOnly)
        .build()
        .unwrap();
    let value = serde_json::Value::String("x".repeat(1024));
    let side = EncodeTarget::Value;
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let expected = rt.block_on(enc.encode(&value, "orders", side, ())).unwrap();
    assert!(expected == enc.try_encode(&value, "orders", side, ()).unwrap());
    println!("workers,p50_ns,p95_ns,p99_ns");
    for workers in [1, 4, 16] {
        let [p50, p95, p99] = latency::measure(workers, || {
            std::hint::black_box(enc.try_encode(&value, "orders", side, ()).unwrap());
        })
        .unwrap();
        println!("{workers},{p50},{p95},{p99}");
    }
    assert_eq!(registry.reads.load(Ordering::Relaxed), 1);
}
