//! The public in-memory registry: Confluent semantics, read-only proof, and
//! failure classes that classify exactly like the Confluent client's errors.
#![cfg(feature = "testing")]
#![allow(clippy::unwrap_used)]

use std::sync::Arc;

use schemreg::testing::{FailureClass, InMemoryRegistry, Operation};
use schemreg::{
    CompatibilityLevel, SchemaId, SchemaReference, SchemaRegistryClient, SchemaType, SchemaVersion,
};

const S1: &str = r#""string""#;
const S2: &str = r#""long""#;

#[tokio::test]
async fn versions_ids_and_lookups_follow_confluent() {
    let r = InMemoryRegistry::new();
    let id1 = r
        .register_schema("a", S1, SchemaType::Avro, &[])
        .await
        .unwrap();
    let id2 = r
        .register_schema("a", S2, SchemaType::Avro, &[])
        .await
        .unwrap();
    let shared = r
        .register_schema("b", S1, SchemaType::Avro, &[])
        .await
        .unwrap();
    assert_eq!(
        (id1, id2, shared),
        (SchemaId::new(1), SchemaId::new(2), SchemaId::new(1))
    );

    let latest = r.get_latest_schema("a").await.unwrap();
    assert_eq!(
        (latest.id, latest.version),
        (Some(id2), Some(SchemaVersion::new(2)))
    );
    let v1 = r
        .get_schema_by_version("a", SchemaVersion::new(1))
        .await
        .unwrap();
    assert_eq!(v1.schema.as_ref(), S1);

    let found = r
        .lookup_schema("a", S2, SchemaType::Avro, &[])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found.version, Some(SchemaVersion::new(2)));
    assert!(
        r.lookup_schema("b", S2, SchemaType::Avro, &[])
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        r.lookup_schema("nope", S2, SchemaType::Avro, &[])
            .await
            .unwrap()
            .is_none()
    );

    assert_eq!(r.get_subjects().await.unwrap(), vec!["a", "b"]);
    assert!(
        r.get_latest_schema("nope")
            .await
            .unwrap_err()
            .is_not_found()
    );
    assert!(
        r.get_schema_by_id(SchemaId::new(99))
            .await
            .unwrap_err()
            .is_not_found()
    );
}

#[tokio::test]
async fn guids_identify_content_and_can_be_switched_off() {
    let r = InMemoryRegistry::new();
    r.register_schema("a", S1, SchemaType::Avro, &[])
        .await
        .unwrap();
    let guid = r
        .get_schema_by_id(SchemaId::new(1))
        .await
        .unwrap()
        .guid
        .unwrap();
    let by_guid = r.get_schema_by_guid(guid).await.unwrap();
    assert_eq!((by_guid.id, by_guid.schema.as_ref()), (None, S1));

    let old = InMemoryRegistry::builder()
        .schema("a", S1, SchemaType::Avro)
        .guids(false)
        .build();
    assert_eq!(
        old.get_schema_by_id(SchemaId::new(1)).await.unwrap().guid,
        None
    );
    assert!(
        old.get_schema_by_guid(guid)
            .await
            .unwrap_err()
            .is_not_supported()
    );
}

#[tokio::test]
async fn references_must_exist() {
    let r = InMemoryRegistry::builder()
        .schema("address", S1, SchemaType::Avro)
        .build();
    let good = [SchemaReference::new(
        "com.example.Address",
        "address",
        SchemaVersion::new(1),
    )];
    let bad = [SchemaReference::new(
        "com.example.Address",
        "address",
        SchemaVersion::new(7),
    )];
    assert!(
        r.register_schema("customer", S2, SchemaType::Avro, &good)
            .await
            .is_ok()
    );
    let err = r
        .register_schema("customer", "\"int\"", SchemaType::Avro, &bad)
        .await
        .unwrap_err();
    assert_eq!(err.error_code(), Some(42201), "{err}");
}

#[tokio::test]
async fn soft_then_hard_delete() {
    let r = InMemoryRegistry::new();
    r.register_schema("a", S1, SchemaType::Avro, &[])
        .await
        .unwrap();
    r.register_schema("a", S2, SchemaType::Avro, &[])
        .await
        .unwrap();

    // Permanent deletion needs a soft delete first: Confluent's 40405.
    let err = r.delete_subject("a", true).await.unwrap_err();
    assert_eq!(err.error_code(), Some(40405), "{err}");
    let soft = r.delete_subject("a", false).await.unwrap();
    assert_eq!(soft, vec![SchemaVersion::new(1), SchemaVersion::new(2)]);
    assert!(r.get_latest_schema("a").await.unwrap_err().is_not_found());
    // IDs stay resolvable after a soft delete.
    assert!(r.get_schema_by_id(SchemaId::new(1)).await.is_ok());

    // Re-registering after a soft delete never reuses a version number.
    r.register_schema("a", S1, SchemaType::Avro, &[])
        .await
        .unwrap();
    assert_eq!(
        r.get_versions("a").await.unwrap(),
        vec![SchemaVersion::new(3)]
    );

    r.delete_version("a", SchemaVersion::new(3), false)
        .await
        .unwrap();
    r.delete_subject("a", true).await.unwrap();
    assert!(r.get_subjects().await.unwrap().is_empty());
}

#[tokio::test]
async fn invalid_subjects_fail_as_they_would_on_the_wire() {
    let r = InMemoryRegistry::new();
    for bad in ["", "..", "a/../b", "..%2fadmin"] {
        let err = r
            .register_schema(bad, S1, SchemaType::Avro, &[])
            .await
            .unwrap_err();
        assert!(err.is_config_error(), "{bad:?}: {err}");
    }
}

#[tokio::test]
async fn concurrent_identical_registrations_yield_one_id() {
    let r = Arc::new(InMemoryRegistry::new());
    let barrier = Arc::new(tokio::sync::Barrier::new(16));
    let tasks: Vec<_> = (0..16)
        .map(|_| {
            let (r, barrier) = (Arc::clone(&r), Arc::clone(&barrier));
            tokio::spawn(async move {
                barrier.wait().await;
                r.register_schema("a", S1, SchemaType::Avro, &[])
                    .await
                    .unwrap()
            })
        })
        .collect();
    for task in tasks {
        assert_eq!(task.await.unwrap(), SchemaId::new(1));
    }
    assert_eq!(r.get_versions("a").await.unwrap().len(), 1);
}

#[tokio::test]
async fn read_only_refuses_every_write_and_changes_nothing() {
    let r = InMemoryRegistry::builder()
        .schema("a", S1, SchemaType::Avro)
        .read_only(true)
        .build();
    let errors = [
        r.register_schema("a", S2, SchemaType::Avro, &[])
            .await
            .unwrap_err(),
        r.delete_subject("a", false).await.unwrap_err(),
        r.delete_version("a", SchemaVersion::new(1), false)
            .await
            .unwrap_err(),
        r.set_compatibility("a", CompatibilityLevel::None)
            .await
            .unwrap_err(),
    ];
    for err in errors {
        assert!(err.is_auth_error() && !err.is_retryable(), "{err}");
    }
    assert_eq!(
        r.get_versions("a").await.unwrap(),
        vec![SchemaVersion::new(1)]
    );
    assert_eq!(
        r.get_compatibility("a").await.unwrap(),
        CompatibilityLevel::Backward
    );
    let counters = r.counters();
    assert_eq!(counters.writes(), 0);
    assert_eq!(counters.attempts(Operation::RegisterSchema), 1);
    assert_eq!(counters.successes(Operation::GetVersions), 1);
    assert_eq!(counters.total_attempts(), 6);

    r.set_read_only(false);
    r.register_schema("a", S2, SchemaType::Avro, &[])
        .await
        .unwrap();
    assert_eq!(r.counters().writes(), 1);
}

#[cfg(feature = "avro")]
#[tokio::test]
async fn a_lookup_only_producer_provably_never_writes() {
    use schemreg::{AvroSchemaEncoder, EncodeTarget, SchemaResolution};

    let r = InMemoryRegistry::builder().read_only(true).build();
    let auto = AvroSchemaEncoder::builder()
        .registry(r.clone())
        .schema(S1)
        .build()
        .unwrap();
    assert!(
        auto.prepare("orders", EncodeTarget::Value)
            .await
            .unwrap_err()
            .is_auth_error()
    );
    assert_eq!(r.counters().attempts(Operation::RegisterSchema), 1);

    let lookup = AvroSchemaEncoder::builder()
        .registry(r.clone())
        .schema(S1)
        .resolution(SchemaResolution::LookupOnly)
        .build()
        .unwrap();
    assert!(lookup.prepare("orders", EncodeTarget::Value).await.is_err());
    assert_eq!(r.counters().writes(), 0);
    assert_eq!(r.counters().attempts(Operation::RegisterSchema), 1);
}

#[tokio::test]
async fn queued_failures_are_scoped_and_consumed_once() {
    let r = InMemoryRegistry::builder()
        .schema("a", S1, SchemaType::Avro)
        .build();
    r.fail_next(FailureClass::NotFound, Some(Operation::GetLatestSchema));
    r.fail_next(FailureClass::Throttled, None);

    // The unscoped failure is behind the scoped one but matches first here.
    assert!(
        r.get_schema_by_id(SchemaId::new(1))
            .await
            .unwrap_err()
            .is_retryable()
    );
    assert!(r.get_latest_schema("a").await.unwrap_err().is_not_found());
    assert!(r.get_latest_schema("a").await.is_ok());

    // An application retry loop recovers from one throttled answer.
    r.fail_next(FailureClass::Throttled, Some(Operation::GetSchemaById));
    let mut tries = 0;
    let schema = loop {
        tries += 1;
        match r.get_schema_by_id(SchemaId::new(1)).await {
            Err(e) if e.is_retryable() => continue,
            other => break other.unwrap(),
        }
    };
    assert_eq!((tries, schema.schema.as_ref()), (2, S1));
}

#[tokio::test]
async fn compatibility_verdicts_are_scriptable() {
    let r = InMemoryRegistry::new();
    assert!(
        r.check_compatibility("a", S1, SchemaType::Avro, &[])
            .await
            .unwrap()
    );
    r.set_compatibility_verdict("a", false);
    assert!(
        !r.check_compatibility("a", S1, SchemaType::Avro, &[])
            .await
            .unwrap()
    );
}

/// Each failure class must classify exactly like the Confluent client's error
/// for the same response.
#[cfg(feature = "confluent")]
#[tokio::test]
async fn failure_classes_match_the_confluent_client() {
    use schemreg::{ConfluentSchemaRegistry, RetryPolicy, SchemaRegError};
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn predicates(e: &SchemaRegError) -> [bool; 6] {
        [
            e.is_retryable(),
            e.is_not_found(),
            e.is_auth_error(),
            e.is_incompatible(),
            e.is_network_error(),
            e.is_api_error(),
        ]
    }

    let cases = [
        (FailureClass::Throttled, 429, Some(42901)),
        (FailureClass::Unavailable, 503, Some(50003)),
        (FailureClass::ServerError, 500, Some(50001)),
        (FailureClass::NotFound, 404, Some(40401)),
        (FailureClass::Unauthorized, 401, None),
        (FailureClass::Incompatible, 409, Some(40901)),
    ];
    let mut mismatches = Vec::new();
    for (class, status, code) in cases {
        let server = MockServer::start().await;
        let body = match code {
            Some(code) => serde_json::json!({"error_code": code, "message": "m"}),
            None => serde_json::json!({"message": "m"}),
        };
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(status).set_body_json(body))
            .mount(&server)
            .await;
        let client = ConfluentSchemaRegistry::builder()
            .url(server.uri())
            .retry_policy(RetryPolicy::none())
            .build()
            .unwrap();
        let wire = client.get_schema_by_id(SchemaId::new(1)).await.unwrap_err();
        let simulated = class.to_error();
        if predicates(&wire) != predicates(&simulated)
            || wire.status() != simulated.status()
            || wire.error_code() != simulated.error_code()
        {
            mismatches.push(format!(
                "{class:?}: wire {wire:?} vs simulated {simulated:?}"
            ));
        }
    }

    // A refused connection is the network class.
    let client = ConfluentSchemaRegistry::builder()
        .url("http://127.0.0.1:9")
        .retry_policy(RetryPolicy::none())
        .build()
        .unwrap();
    let wire = client.get_schema_by_id(SchemaId::new(1)).await.unwrap_err();
    if predicates(&wire) != predicates(&FailureClass::Network.to_error()) {
        mismatches.push(format!("Network: wire {wire:?}"));
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
}
