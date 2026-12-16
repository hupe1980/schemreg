//! Cache statistics and tracing spans: what an operator can see.
#![cfg(all(feature = "avro", feature = "testing"))]
#![allow(clippy::unwrap_used)]

use std::sync::{Arc, Mutex};

use schemreg::testing::{FailureClass, InMemoryRegistry, Operation};
use schemreg::{
    AvroSchemaDecoder, AvroSchemaEncoder, CachedSchemaRegistry, EncodeTarget, SchemaId,
    SchemaRegistryClient, SchemaType,
};
use tracing::span::{Attributes, Id};
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

/// Records the name of every span and event it sees.
#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<String>>>);

impl<S: Subscriber> Layer<S> for Capture {
    fn on_new_span(&self, attrs: &Attributes<'_>, _: &Id, _: Context<'_, S>) {
        self.0
            .lock()
            .unwrap()
            .push(attrs.metadata().name().to_owned());
    }
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        self.0
            .lock()
            .unwrap()
            .push(event.metadata().name().to_owned());
    }
}

/// Install a process-wide subscriber that is interested in every callsite,
/// before any test in this binary can hit one.
///
/// tracing caches each callsite's interest the first time it is hit. If a test
/// running on another thread, with no subscriber of its own, hits a callsite
/// while a capturing test is installing its thread-local subscriber, the
/// callsite can be cached as uninteresting and the capture misses its span.
/// A global registry keeps every callsite at least "sometimes" interesting;
/// each test's thread-local capture still sees only its own thread.
fn traced() {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        tracing::subscriber::set_global_default(tracing_subscriber::registry()).unwrap();
    });
}

fn registry_with(n: u32) -> InMemoryRegistry {
    let mut builder = InMemoryRegistry::builder();
    for i in 0..n {
        builder = builder.schema(
            format!("s{i}"),
            format!("{{\"type\":\"fixed\",\"name\":\"F{i}\",\"size\":1}}"),
            SchemaType::Avro,
        );
    }
    builder.build()
}

#[tokio::test]
async fn eviction_hits_and_misses_are_counted() {
    traced();
    let cached = CachedSchemaRegistry::with_capacity(registry_with(3), 2);
    for id in [1, 2, 1, 3] {
        cached.get_schema_by_id(SchemaId::new(id)).await.unwrap();
    }
    let stats = cached.stats();
    assert_eq!(
        (stats.misses, stats.hits, stats.evictions),
        (3, 1, 1),
        "{stats:?}"
    );
    assert_eq!((stats.entries, stats.capacity), (2, 2));
    assert_eq!(stats.hit_ratio(), Some(0.25));
}

#[tokio::test]
async fn failed_fills_are_counted_and_never_cached() {
    traced();
    let backend = registry_with(1);
    let cached = CachedSchemaRegistry::new(backend.clone());
    backend.fail_next(FailureClass::Unavailable, Some(Operation::GetSchemaById));
    assert!(
        cached
            .get_schema_by_id(SchemaId::new(1))
            .await
            .unwrap_err()
            .is_retryable()
    );
    cached.get_schema_by_id(SchemaId::new(1)).await.unwrap();
    let stats = cached.stats();
    assert_eq!(
        (stats.fill_errors, stats.misses, stats.entries),
        (1, 2, 1),
        "{stats:?}"
    );
}

/// Holds every `get_schema_by_id` until the test opens the gate, so the
/// waiters provably join the leader's fill instead of finding a cached entry.
struct Gated {
    inner: InMemoryRegistry,
    open: tokio::sync::Notify,
}

impl SchemaRegistryClient for Gated {
    async fn get_schema_by_id(&self, id: SchemaId) -> schemreg::Result<Arc<schemreg::Schema>> {
        self.open.notified().await;
        self.inner.get_schema_by_id(id).await
    }
    async fn get_latest_schema(&self, subject: &str) -> schemreg::Result<Arc<schemreg::Schema>> {
        self.inner.get_latest_schema(subject).await
    }
    async fn get_schema_by_version(
        &self,
        subject: &str,
        version: schemreg::SchemaVersion,
    ) -> schemreg::Result<Arc<schemreg::Schema>> {
        self.inner.get_schema_by_version(subject, version).await
    }
    async fn register_schema(
        &self,
        subject: &str,
        schema: &str,
        schema_type: SchemaType,
        references: &[schemreg::SchemaReference],
    ) -> schemreg::Result<SchemaId> {
        self.inner
            .register_schema(subject, schema, schema_type, references)
            .await
    }
}

#[tokio::test]
async fn concurrent_cold_lookups_issue_one_fetch() {
    traced();
    let backend = registry_with(1);
    let cached = Arc::new(CachedSchemaRegistry::new(Gated {
        inner: backend.clone(),
        open: tokio::sync::Notify::new(),
    }));
    let tasks: Vec<_> = (0..8)
        .map(|_| {
            let cached = Arc::clone(&cached);
            tokio::spawn(async move { cached.get_schema_by_id(SchemaId::new(1)).await })
        })
        .collect();
    // Barrier: open the gate only once the leader is fetching and all seven
    // others are waiting on its fill.
    // Bounded, so a broken counter fails the test instead of hanging it.
    for _ in 0..10_000 {
        if cached.stats().coalesced >= 7 {
            break;
        }
        tokio::task::yield_now().await;
    }
    cached.inner().open.notify_one();
    for task in tasks {
        task.await.unwrap().unwrap();
    }
    let stats = cached.stats();
    assert_eq!(
        (stats.misses, stats.coalesced, stats.hits),
        (1, 7, 0),
        "{stats:?}"
    );
    assert_eq!(backend.counters().attempts(Operation::GetSchemaById), 1);
}

#[tokio::test]
async fn invalidation_and_sync_misses_are_counted() {
    traced();
    let encoder = AvroSchemaEncoder::builder()
        .registry(InMemoryRegistry::new())
        .schema(r#""string""#)
        .build()
        .unwrap();
    let side = EncodeTarget::Value;
    assert!(
        encoder
            .try_encode("x", "orders", side, ())
            .unwrap_err()
            .is_not_cached()
    );
    encoder.prepare("orders", side).await.unwrap();
    encoder.try_encode("x", "orders", side, ()).unwrap();
    encoder.invalidate_subject("orders-value");
    let stats = encoder.stats();
    assert_eq!(
        (
            stats.sync_misses,
            stats.misses,
            stats.hits,
            stats.invalidations,
            stats.entries
        ),
        (1, 1, 1, 1, 0),
        "{stats:?}"
    );
}

#[tokio::test]
async fn cold_paths_trace_and_the_warm_path_is_silent() {
    traced();
    let registry = InMemoryRegistry::new();
    let encoder = AvroSchemaEncoder::builder()
        .registry(registry.clone())
        .schema(r#""string""#)
        .build()
        .unwrap();
    let decoder = AvroSchemaDecoder::new(registry);
    let side = EncodeTarget::Value;

    let capture = Capture::default();
    let subscriber = tracing_subscriber::registry().with(capture.clone());
    let _guard = tracing::subscriber::set_default(subscriber);

    let key = encoder.prepare("orders", side).await.unwrap();
    decoder.prepare(key).await.unwrap();
    let cold = std::mem::take(&mut *capture.0.lock().unwrap());
    assert!(cold.iter().any(|n| n == "schemreg.prepare"), "{cold:?}");
    assert!(cold.iter().any(|n| n == "schemreg.cache.fill"), "{cold:?}");

    for _ in 0..100 {
        let bytes = encoder.try_encode("hello", "orders", side, ()).unwrap();
        let _: String = decoder.try_decode(bytes).unwrap();
    }
    let warm = capture.0.lock().unwrap().clone();
    assert!(warm.is_empty(), "the warm path must emit nothing: {warm:?}");
}

/// Telemetry never carries payloads, header values, schema text or
/// credentials, and a hostile subject cannot forge a log line.
#[cfg(feature = "confluent")]
mod leaks {
    use std::io;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use bytes::Bytes;
    use schemreg::{
        AvroSchemaDecoder, AvroSchemaEncoder, ConfluentSchemaRegistry, EncodeTarget, RetryPolicy,
        SchemaId, SchemaResolution, WireRecord, encode_schema_id_header,
    };
    use serde::{Deserialize, Serialize};
    use tracing::Level;
    use tracing_subscriber::filter::Targets;
    use tracing_subscriber::fmt::MakeWriter;
    use tracing_subscriber::fmt::format::FmtSpan;
    use tracing_subscriber::layer::SubscriberExt;
    use wiremock::matchers::{method, path, path_regex};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    const SCHEMA: &str = r#"{"type":"record","name":"R","doc":"secret-schema-marker","fields":[{"name":"s","type":"string"}]}"#;
    const CONTENT_TYPE: &str = "application/vnd.schemaregistry.v1+json";

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct R {
        s: String,
    }

    #[derive(Clone, Default)]
    struct Buf(Arc<Mutex<Vec<u8>>>);

    impl io::Write for Buf {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for Buf {
        type Writer = Buf;
        fn make_writer(&'a self) -> Buf {
            self.clone()
        }
    }

    fn ok(body: serde_json::Value) -> ResponseTemplate {
        ResponseTemplate::new(200)
            .insert_header("content-type", CONTENT_TYPE)
            .set_body_json(body)
    }

    #[tokio::test]
    async fn telemetry_carries_no_secrets_and_escapes_subjects() {
        super::traced();
        let server = MockServer::start().await;
        // The lookup is throttled once, so the retry path is traced too.
        Mock::given(method("POST"))
            .and(path_regex("^/subjects/[^/]+$"))
            .respond_with(ResponseTemplate::new(429))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path_regex("^/subjects/[^/]+$"))
            .respond_with(ok(serde_json::json!({
                "subject": "x", "id": 1, "version": 1, "schema": SCHEMA
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/schemas/ids/1"))
            .respond_with(ok(serde_json::json!({"schema": SCHEMA})))
            .mount(&server)
            .await;
        let registry = Arc::new(
            ConfluentSchemaRegistry::builder()
                .url(server.uri())
                .bearer_token("secret-bearer-marker")
                .retry_policy(
                    RetryPolicy::new()
                        .max_retries(2)
                        .base_backoff(Duration::from_millis(1)),
                )
                .build()
                .unwrap(),
        );

        let out = Buf::default();
        let subscriber = tracing_subscriber::registry()
            .with(Targets::new().with_target("schemreg", Level::TRACE))
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(out.clone())
                    .with_ansi(false)
                    .with_span_events(FmtSpan::NEW | FmtSpan::CLOSE),
            );
        let _guard = tracing::subscriber::set_default(subscriber);

        let encoder = AvroSchemaEncoder::builder()
            .registry(Arc::clone(&registry))
            .schema(SCHEMA)
            .resolution(SchemaResolution::LookupOnly)
            .build()
            .unwrap();
        // A topic carrying a newline and an ANSI escape.
        let topic = "or\nders\u{1b}[31m";
        let mut headers: Vec<(String, Bytes)> = vec![
            (
                "traceparent".into(),
                Bytes::from_static(b"secret-header-marker"),
            ),
            (
                "__value_schema_id".into(),
                encode_schema_id_header(SchemaId::new(999), None),
            ),
        ];
        let value = R {
            s: "secret-payload-marker".into(),
        };
        let bytes = encoder
            .encode(&value, topic, EncodeTarget::Value, &mut headers)
            .await
            .unwrap();
        let record = WireRecord::from_headers(EncodeTarget::Value, bytes, &headers);
        let decoded: R = AvroSchemaDecoder::new(Arc::clone(&registry))
            .decode(record)
            .await
            .unwrap();
        assert_eq!(decoded, value);

        let text = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
        assert!(
            text.contains("retrying"),
            "the retry must be traced: {text}"
        );
        assert!(text.contains("schemreg.registry.request"), "{text}");
        for marker in [
            "secret-schema",
            "secret-payload",
            "secret-header",
            "secret-bearer",
        ] {
            assert!(!text.contains(marker), "{marker} leaked: {text}");
        }
        assert!(!text.contains('\u{1b}'), "raw escape in telemetry: {text}");
        assert!(
            !text.lines().any(|line| line.starts_with("ders")),
            "a subject forged a line: {text}"
        );
    }
}
