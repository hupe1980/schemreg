//! Explicit opt-in. The launcher supplies only loopback ports of disposable services.
#![cfg(all(feature = "apicurio", feature = "confluent"))]
use schemreg::{
    ApicurioIdKind, ApicurioSchemaRegistry, ConfluentSchemaRegistry, Result, SchemaRegistryClient,
    SchemaType,
};

fn url(name: &str) -> String {
    let port = std::env::var(format!("SCHEMREG_TEST_{name}"))
        .unwrap()
        .parse::<u16>()
        .unwrap();
    format!("http://127.0.0.1:{port}")
}

fn compare_schema(actual: &str, expected: &str) -> std::result::Result<(), &'static str> {
    let parse = |text: &str| {
        serde_json::from_str::<serde_json::Value>(text).map_err(|_| "invalid schema JSON")
    };
    if parse(actual)? == parse(expected)? {
        Ok(())
    } else {
        Err("unexpected schema")
    }
}

#[test]
fn schema_mismatch_does_not_render_service_response() {
    for actual in [r#"{"private-marker":42}"#, "private-marker"] {
        let diagnostic = compare_schema(actual, "{}").unwrap_err();
        assert!(!diagnostic.contains("private-marker"));
    }
}

async fn probe(client: impl SchemaRegistryClient, subject: &str) -> Result<()> {
    let kind = SchemaType::Avro;
    let first = r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"long"}]}"#;
    let second = r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"long"},{"name":"note","type":"string","default":""}]}"#;
    let Err(missing) = client.get_latest_schema("missing-value").await else {
        panic!("missing subject unexpectedly returned a schema")
    };
    assert!(missing.is_not_found() && !missing.is_retryable());
    let id = client.register_schema(subject, first, kind, &[]).await?;
    let newer = client.register_schema(subject, second, kind, &[]).await?;
    assert_ne!(id, newer);
    let latest = client.get_latest_schema(subject).await?;
    assert_eq!(latest.id, Some(newer));
    let old = client.get_schema_by_version(subject, 1.into()).await?;
    assert_eq!(old.id, Some(id));
    for (schema, text) in [
        (client.get_schema_by_id(id).await?, first),
        (old, first),
        (latest.clone(), second),
    ] {
        assert_eq!(schema.schema_type, kind);
        compare_schema(&schema.schema, text).unwrap();
    }
    assert_eq!(
        client
            .lookup_schema(subject, first, kind, &[])
            .await?
            .and_then(|s| s.id),
        Some(id)
    );
    if let Some(guid) = latest.guid {
        let fetched = client.get_schema_by_guid(guid).await?;
        assert!(fetched.schema == latest.schema);
    }
    println!(
        "{subject}: register, ID, version, latest, lookup and missing subject passed. GUID returned: {}",
        latest.guid.is_some()
    );
    Ok(())
}

#[tokio::test]
#[ignore = "run with just registry-matrix"]
async fn compatible_registries() {
    let mut failures = Vec::new();
    for (name, path) in [
        ("CONFLUENT", ""),
        ("REDPANDA", ""),
        ("KARAPACE", ""),
        ("APICURIO", "/apis/ccompat/v7"),
    ] {
        let client = ConfluentSchemaRegistry::new(format!("{}{path}", url(name))).unwrap();
        if probe(client, &format!("{}-value", name.to_lowercase()))
            .await
            .is_err()
        {
            failures.push(name);
        }
    }
    assert!(failures.is_empty(), "{failures:?}");
}

#[tokio::test]
#[ignore = "run with just registry-matrix"]
async fn apicurio_native() {
    assert!(probe_native().await.is_ok(), "Apicurio native probe failed");
}

async fn probe_native() -> Result<()> {
    for (kind, name) in [
        (ApicurioIdKind::ContentId, "content-value"),
        (ApicurioIdKind::GlobalId, "global-value"),
    ] {
        let client = ApicurioSchemaRegistry::builder()
            .url(url("APICURIO"))
            .id_kind(kind)
            .build()?;
        probe(&client, name).await?;
        let original = client.get_schema_by_version(name, 1.into()).await?;
        let duplicate = client
            .register_schema(
                &format!("{name}-copy"),
                &original.schema,
                SchemaType::Avro,
                &[],
            )
            .await?;
        assert_eq!(
            original.id == Some(duplicate),
            matches!(kind, ApicurioIdKind::ContentId)
        );
    }
    Ok(())
}
