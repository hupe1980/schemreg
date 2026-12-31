//! Several endpoints of one registry cluster.
#![cfg(any(feature = "confluent", feature = "apicurio"))]

use std::time::Duration;

use schemreg::{RetryPolicy, SchemaRegistryClient};
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

/// A port nothing listens on: bound, then released.
fn dead_url() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    format!("http://{}", listener.local_addr().unwrap())
}

async fn server(status: u16) -> MockServer {
    let server = MockServer::start().await;
    let response = if status == 200 {
        ResponseTemplate::new(200).set_body_json(serde_json::json!(["orders-value"]))
    } else {
        ResponseTemplate::new(status)
    };
    Mock::given(method("GET"))
        .respond_with(response)
        .mount(&server)
        .await;
    server
}

async fn hits(server: &MockServer) -> usize {
    server.received_requests().await.unwrap().len()
}

#[cfg(feature = "confluent")]
fn client(urls: &[String], retry: RetryPolicy) -> schemreg::ConfluentSchemaRegistry {
    schemreg::ConfluentSchemaRegistry::builder()
        .urls(urls)
        .retry_policy(retry)
        .build()
        .unwrap()
}

#[cfg(feature = "confluent")]
#[tokio::test]
async fn an_unreachable_endpoint_is_skipped_and_the_working_one_is_remembered() {
    let failing = server(503).await;
    let healthy = server(200).await;
    // No retries: the switch happens within a single attempt.
    let registry = client(
        &[dead_url(), failing.uri(), healthy.uri()],
        RetryPolicy::none(),
    );

    for _ in 0..3 {
        assert_eq!(registry.get_subjects().await.unwrap(), ["orders-value"]);
    }
    assert_eq!(hits(&healthy).await, 3);
    assert_eq!(
        hits(&failing).await,
        1,
        "later requests start at the healthy one"
    );
}

#[cfg(feature = "confluent")]
#[tokio::test]
async fn answers_that_are_not_outages_do_not_switch() {
    for status in [404, 401, 429] {
        let first = server(status).await;
        let second = server(200).await;
        let registry = client(&[first.uri(), second.uri()], RetryPolicy::none());
        assert!(registry.get_subjects().await.is_err(), "{status}");
        assert_eq!(hits(&second).await, 0, "{status} must not fail over");
    }
}

#[cfg(feature = "confluent")]
#[tokio::test]
async fn a_whole_cluster_outage_retries_every_endpoint_then_reports_it() {
    let (a, b) = (server(503).await, server(503).await);
    let retry = RetryPolicy::new()
        .max_retries(1)
        .base_backoff(Duration::from_millis(1));
    let err = client(&[a.uri(), b.uri()], retry)
        .get_subjects()
        .await
        .unwrap_err();
    assert!(err.is_retryable(), "{err}");
    assert_eq!((hits(&a).await, hits(&b).await), (2, 2));
}

/// Any endpoint may receive the credentials, so each one is checked.
#[cfg(feature = "confluent")]
#[test]
fn every_endpoint_must_be_safe_for_credentials() {
    let build = |second: &str| {
        schemreg::ConfluentSchemaRegistry::builder()
            .urls(["https://a.example", second])
            .bearer_token("t")
            .build()
    };
    assert!(build("https://b.example").is_ok());
    assert!(build("http://b.example").is_err());
    assert!(build("https://user:pw@b.example").is_err());
    let none: [&str; 0] = [];
    assert!(
        schemreg::ConfluentSchemaRegistry::builder()
            .urls(none)
            .build()
            .is_err()
    );
}

#[cfg(feature = "apicurio")]
#[tokio::test]
async fn apicurio_fails_over_too() {
    let healthy = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({ "count": 0, "artifacts": [] })),
        )
        .mount(&healthy)
        .await;
    let registry = schemreg::ApicurioSchemaRegistry::builder()
        .urls([dead_url(), healthy.uri()])
        .retry_policy(RetryPolicy::none())
        .build()
        .unwrap();
    SchemaRegistryClient::get_subjects(&registry).await.unwrap();
}
