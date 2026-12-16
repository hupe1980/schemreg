//! Exercise real SDK request routing and error decoding on loopback.
#![cfg(feature = "glue")]

use aws_sdk_glue::config::{Credentials, Region, retry::RetryConfig};
use schemreg::{AwsGlueSchemaRegistry, GlueDataFormat::Avro, GlueSchemaRegistryClient};
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::header_regex};

fn client(server: &MockServer) -> AwsGlueSchemaRegistry {
    let config = aws_sdk_glue::Config::builder()
        .behavior_version_latest()
        .region(Region::new("us-east-1"))
        .credentials_provider(Credentials::new("test", "test", None, None, "test"))
        .retry_config(RetryConfig::disabled())
        .endpoint_url(server.uri())
        .build();
    AwsGlueSchemaRegistry::builder(aws_sdk_glue::Client::from_conf(config))
        .auto_register(true)
        .build()
}

async fn respond(server: &MockServer, action: &str, status: u16, body: Value) {
    Mock::given(header_regex(
        "x-amz-target",
        &format!(r"^(AWS)?Glue\.{action}$"),
    ))
    .respond_with(ResponseTemplate::new(status).set_body_json(body))
    .up_to_n_times(1)
    .expect(1)
    .mount(server)
    .await;
}

#[tokio::test]
async fn failed_lookup_never_writes() {
    for (status, code) in [
        (400, "AccessDeniedException"),
        (400, "ThrottlingException"),
        (404, "UnknownError"),
    ] {
        let server = MockServer::start().await;
        respond(
            &server,
            "GetSchemaByDefinition",
            status,
            json!({"__type":code,"Message":"lookup failed"}),
        )
        .await;
        let err = client(&server)
            .register_schema("events", "string", Avro)
            .await
            .unwrap_err();
        assert_eq!(server.received_requests().await.unwrap().len(), 1, "{code}");
        assert_eq!(err.is_auth_error(), code == "AccessDeniedException");
        assert_eq!(err.is_retryable(), code == "ThrottlingException");
        assert!(err.to_string().contains(code), "{err}");
    }
}

const ID: &str = "9149013a-cd2b-45d0-ac32-3e45dfcef14b";

async fn missing(server: &MockServer, action: &str) {
    respond(
        server,
        action,
        400,
        json!({"__type":"EntityNotFoundException"}),
    )
    .await;
}

#[tokio::test]
async fn read_only_lookup_through_wrappers() {
    for status in ["AVAILABLE", "PENDING", "missing"] {
        let server = MockServer::start().await;
        let expected = if status == "missing" {
            missing(&server, "GetSchemaByDefinition").await;
            None
        } else {
            respond(
                &server,
                "GetSchemaByDefinition",
                200,
                json!({"SchemaVersionId":ID,"Status":status,"DataFormat":"AVRO"}),
            )
            .await;
            if status == "PENDING" {
                respond(
                    &server,
                    "GetSchemaVersion",
                    200,
                    json!({"SchemaVersionId":ID,"Status":"AVAILABLE"}),
                )
                .await;
            }
            Some(ID.parse().unwrap())
        };
        let aws = client(&server);
        let cached = schemreg::CachedGlueSchemaRegistry::new(std::sync::Arc::new(&aws));
        let registry: &dyn schemreg::DynGlueSchemaRegistryClient = &cached;
        assert_eq!(
            registry
                .lookup_schema("events", "string", Avro)
                .await
                .unwrap(),
            expected
        );
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1 + usize::from(status == "PENDING"));
        assert_eq!(
            requests[0].body_json::<Value>().unwrap(),
            json!({"SchemaId":{"SchemaName":"events","RegistryName":"default-registry"},"SchemaDefinition":"string"})
        );
    }
}

#[tokio::test]
async fn unusable_hit_never_writes() {
    for body in [
        json!({"DataFormat":"AVRO","Status":"FAILURE","SchemaVersionId":ID}),
        json!({"DataFormat":"JSON","Status":"AVAILABLE","SchemaVersionId":ID}),
        json!({"DataFormat":"AVRO","Status":"AVAILABLE"}),
        json!({"DataFormat":"AVRO","Status":"PENDING","SchemaVersionId":"invalid"}),
    ] {
        let server = MockServer::start().await;
        respond(&server, "GetSchemaByDefinition", 200, body).await;
        assert!(
            client(&server)
                .register_schema("events", "string", Avro)
                .await
                .unwrap_err()
                .is_invalid_state()
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }
}

#[tokio::test]
async fn only_confirmed_misses_advance_registration() {
    for denied in ["RegisterSchemaVersion", "CreateSchema"] {
        let server = MockServer::start().await;
        missing(&server, "GetSchemaByDefinition").await;
        if denied == "CreateSchema" {
            missing(&server, "RegisterSchemaVersion").await;
        }
        respond(
            &server,
            denied,
            400,
            json!({"__type":"AccessDeniedException"}),
        )
        .await;
        assert!(
            client(&server)
                .register_schema("events", "string", Avro)
                .await
                .unwrap_err()
                .is_auth_error()
        );
        assert_eq!(
            server.received_requests().await.unwrap().len(),
            2 + usize::from(denied == "CreateSchema")
        );
    }
}

#[tokio::test]
async fn concurrent_creator_allows_one_more_registration_attempt() {
    let server = MockServer::start().await;
    missing(&server, "GetSchemaByDefinition").await;
    missing(&server, "RegisterSchemaVersion").await;
    respond(
        &server,
        "CreateSchema",
        400,
        json!({"__type":"AlreadyExistsException"}),
    )
    .await;
    respond(
        &server,
        "RegisterSchemaVersion",
        200,
        json!({"SchemaVersionId":ID}),
    )
    .await;
    respond(
        &server,
        "GetSchemaVersion",
        200,
        json!({"SchemaVersionId":ID,"Status":"AVAILABLE"}),
    )
    .await;
    let id = client(&server)
        .register_schema("events", "string", Avro)
        .await
        .unwrap();
    assert_eq!(id.to_string(), ID);
    assert_eq!(server.received_requests().await.unwrap().len(), 5);
}
