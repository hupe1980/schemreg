//! Data contracts: rules are refused rather than silently skipped, metadata
//! pins the producer's major version.
#![cfg(all(feature = "avro", feature = "testing"))]
#![allow(clippy::unwrap_used)]

use schemreg::testing::{InMemoryRegistry, Operation};
use schemreg::{
    AvroSchemaDecoder, AvroSchemaEncoder, ContractMetadata, EncodeTarget, Rule, RuleKind, RuleMode,
    RulePolicy, RuleSet, SchemaResolution, SchemaType,
};

const V1: &str = r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"int"}]}"#;
const V2: &str = r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"int"},{"name":"note","type":"string","default":""}]}"#;

#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq)]
struct Order {
    id: i32,
}

fn encrypting(mode: RuleMode) -> RuleSet {
    RuleSet::domain([Rule::new(
        "encryptPii",
        RuleKind::Transform,
        mode,
        "ENCRYPT",
    )])
}

#[tokio::test]
async fn a_write_rule_refuses_every_resolution_mode() {
    let registry = InMemoryRegistry::builder()
        .schema_with_contract(
            "orders-value",
            V1,
            SchemaType::Avro,
            None,
            Some(encrypting(RuleMode::Write)),
        )
        .build();
    for resolution in [
        SchemaResolution::AutoRegister,
        SchemaResolution::LookupOnly,
        SchemaResolution::UseLatestVersion,
    ] {
        let encoder = AvroSchemaEncoder::builder()
            .registry(registry.clone())
            .schema(V1)
            .resolution(resolution)
            .build()
            .unwrap();
        let err = encoder
            .encode(&Order { id: 1 }, "orders", EncodeTarget::Value, ())
            .await
            .unwrap_err();
        assert!(
            err.is_rule_refused() && !err.is_retryable(),
            "{resolution:?}: {err}"
        );
        assert!(
            err.to_string()
                .contains("encryptPii (ENCRYPT TRANSFORM WRITE)"),
            "{err}"
        );
        assert!(err.to_string().contains("orders-value"), "{err}");
    }
    // Auto-registration inherited the rules instead of shedding them.
    assert_eq!(registry.counters().attempts(Operation::RegisterSchema), 1);
}

#[tokio::test]
async fn ignore_is_explicit_and_read_only_rules_do_not_block_writers() {
    let registry = InMemoryRegistry::builder()
        .schema_with_contract(
            "orders-value",
            V1,
            SchemaType::Avro,
            None,
            Some(encrypting(RuleMode::Write)),
        )
        .schema_with_contract(
            "audit-value",
            V1,
            SchemaType::Avro,
            None,
            Some(encrypting(RuleMode::Read)),
        )
        .build();
    let ignoring = AvroSchemaEncoder::builder()
        .registry(registry.clone())
        .schema(V1)
        .rule_policy(RulePolicy::Ignore)
        .build()
        .unwrap();
    let bytes = ignoring
        .encode(&Order { id: 7 }, "orders", EncodeTarget::Value, ())
        .await
        .unwrap();

    let writer = AvroSchemaEncoder::builder()
        .registry(registry.clone())
        .schema(V1)
        .build()
        .unwrap();
    let audit = writer
        .encode(&Order { id: 8 }, "audit", EncodeTarget::Value, ())
        .await
        .unwrap();

    // The write-only rule does not stop a reader; the read rule does.
    let decoder = AvroSchemaDecoder::new(registry.clone());
    assert_eq!(
        decoder.decode::<Order>(bytes).await.unwrap(),
        Order { id: 7 }
    );
    let err = decoder.decode::<Order>(audit.clone()).await.unwrap_err();
    assert!(err.is_rule_refused(), "{err}");

    let lenient = AvroSchemaDecoder::builder()
        .registry(registry)
        .rule_policy(RulePolicy::Ignore)
        .build()
        .unwrap();
    assert_eq!(
        lenient.decode::<Order>(audit).await.unwrap(),
        Order { id: 8 }
    );
}

#[tokio::test]
async fn disabled_and_migration_rules_never_refuse() {
    let mut off = Rule::new("off", RuleKind::Condition, RuleMode::WriteRead, "CEL");
    off.disabled = true;
    let mut rules = RuleSet::domain([off]);
    rules.migration_rules.push(Rule::new(
        "up",
        RuleKind::Transform,
        RuleMode::Upgrade,
        "JSONATA",
    ));
    let registry = InMemoryRegistry::builder()
        .schema_with_contract("orders-value", V1, SchemaType::Avro, None, Some(rules))
        .build();
    let encoder = AvroSchemaEncoder::builder()
        .registry(registry.clone())
        .schema(V1)
        .build()
        .unwrap();
    let bytes = encoder
        .encode(&Order { id: 1 }, "orders", EncodeTarget::Value, ())
        .await
        .unwrap();
    let decoded: Order = AvroSchemaDecoder::new(registry)
        .decode(bytes)
        .await
        .unwrap();
    assert_eq!(decoded, Order { id: 1 });
}

#[tokio::test]
async fn latest_with_metadata_pins_the_major_version() {
    let major = |v: &str| {
        Some(ContractMetadata::with_properties([(
            "application.major.version",
            v,
        )]))
    };
    let registry = InMemoryRegistry::builder()
        .schema_with_contract("orders-value", V1, SchemaType::Avro, major("1"), None)
        .schema_with_contract("orders-value", V2, SchemaType::Avro, major("2"), None)
        .build();

    let pinned = AvroSchemaEncoder::builder()
        .registry(registry.clone())
        .schema(V1)
        .resolution(SchemaResolution::UseLatestWithMetadata)
        .latest_metadata("application.major.version", "1")
        .build()
        .unwrap();
    let key = pinned.prepare("orders", EncodeTarget::Value).await.unwrap();
    assert_eq!(key.as_id().map(|id| id.as_u32()), Some(1));
    assert_eq!(
        registry
            .counters()
            .attempts(Operation::GetLatestWithMetadata),
        1
    );

    // Without a property the setting is a build error, not a silent "latest".
    let err = AvroSchemaEncoder::builder()
        .registry(registry)
        .schema(V1)
        .resolution(SchemaResolution::UseLatestWithMetadata)
        .build()
        .unwrap_err();
    assert!(err.is_config_error(), "{err}");
}

#[cfg(feature = "confluent")]
#[tokio::test]
async fn the_confluent_client_speaks_the_contract_wire_format() {
    use schemreg::{ConfluentSchemaRegistry, SchemaId, SchemaRegistryClient};
    use wiremock::matchers::{body_partial_json, method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/schemas/ids/1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "schema": V1,
            "metadata": {"properties": {"owner": "team-a"}},
            "ruleSet": {"domainRules": [{
                "name": "checkId", "kind": "CONDITION", "mode": "WRITE", "type": "CEL",
                "expr": "message.id > 0", "onFailure": "DLQ", "futureField": [1, 2]
            }], "encodingRules": [{
                "name": "encryptAll", "kind": "TRANSFORM", "mode": "WRITEREAD",
                "type": "ENCRYPT_PAYLOAD"
            }], "enableAt": "CLIENT"}
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/subjects/orders-value/metadata"))
        .and(query_param("key", "application.major.version"))
        .and(query_param("value", "2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "id": 5, "subject": "orders-value", "version": 3, "schema": V2
        })))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/subjects/orders-value/versions"))
        .and(body_partial_json(serde_json::json!({
            "metadata": {"properties": {"application.major.version": "2"}},
            "ruleSet": {"domainRules": [{"name": "checkId", "kind": "CONDITION", "mode": "WRITE", "type": "CEL"}],
                "encodingRules": [{"name": "encryptAll", "type": "ENCRYPT_PAYLOAD"}], "enableAt": "CLIENT"}
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"id": 5})))
        .mount(&server)
        .await;

    let client = ConfluentSchemaRegistry::builder()
        .url(server.uri())
        .build()
        .unwrap();
    let schema = client.get_schema_by_id(SchemaId::new(1)).await.unwrap();
    let rules = schema.rule_set.as_ref().unwrap();
    assert_eq!(rules.encoding_rules[0].name, "encryptAll");
    assert_eq!(rules.enable_at.as_deref(), Some("CLIENT"));
    let rule = &rules.domain_rules[0];
    assert_eq!(
        (
            rule.kind.clone(),
            rule.mode.clone(),
            rule.rule_type.as_str()
        ),
        (RuleKind::Condition, RuleMode::Write, "CEL")
    );
    assert_eq!(rule.on_failure.as_deref(), Some("DLQ"));
    assert_eq!(rule.extra.as_deref(), Some(r#"{"futureField":[1,2]}"#));
    assert_eq!(
        schema.metadata.as_ref().unwrap().properties["owner"],
        "team-a"
    );

    let pinned = client
        .get_latest_with_metadata(
            "orders-value",
            &[("application.major.version".into(), "2".into())],
        )
        .await
        .unwrap();
    assert_eq!(pinned.version.map(|v| v.as_i32()), Some(3));

    let metadata = ContractMetadata::with_properties([("application.major.version", "2")]);
    let mut rules = RuleSet::domain([Rule::new(
        "checkId",
        RuleKind::Condition,
        RuleMode::Write,
        "CEL",
    )]);
    rules.encoding_rules.push(Rule::new(
        "encryptAll",
        RuleKind::Transform,
        RuleMode::WriteRead,
        "ENCRYPT_PAYLOAD",
    ));
    rules.enable_at = Some("CLIENT".into());
    let id = client
        .register_schema_with_contract(
            "orders-value",
            V2,
            SchemaType::Avro,
            &[],
            Some(&metadata),
            Some(&rules),
        )
        .await
        .unwrap();
    assert_eq!(id.as_u32(), 5);
}

#[cfg(feature = "confluent")]
#[tokio::test]
async fn oversized_rule_sets_are_rejected_and_never_cached() {
    use schemreg::{CachedSchemaRegistry, ConfluentSchemaRegistry, SchemaId};
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let rule = |i: usize| serde_json::json!({"name": format!("r{i}"), "kind": "CONDITION", "mode": "WRITE", "type": "CEL"});
    let too_many: Vec<_> = (0..257).map(rule).collect();
    let mut huge_param = rule(0);
    huge_param["params"] = serde_json::json!({"key": "x".repeat(64 * 1024 + 1)});

    let server = MockServer::start().await;
    for (id, rules) in [(1, too_many), (2, vec![huge_param])] {
        Mock::given(method("GET"))
            .and(path(format!("/schemas/ids/{id}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "schema": V1, "ruleSet": {"domainRules": rules}
            })))
            .expect(2)
            .mount(&server)
            .await;
    }
    let cached = CachedSchemaRegistry::new(
        ConfluentSchemaRegistry::builder()
            .url(server.uri())
            .build()
            .unwrap(),
    );
    for id in [1, 2] {
        // Twice: a rejected response is never cached, so both reach the server.
        for _ in 0..2 {
            let err = cached
                .get_schema_by_id(SchemaId::new(id))
                .await
                .unwrap_err();
            assert!(err.is_wire_format_error() && !err.is_retryable(), "{err}");
        }
    }
    assert_eq!(cached.stats().entries, 0);
}

#[cfg(all(feature = "confluent", feature = "json", feature = "protobuf"))]
#[tokio::test]
async fn every_encoder_refuses_write_rules_and_every_decoder_read_rules() {
    use prost_reflect::DescriptorPool;
    use prost_reflect::prost_types::Timestamp;
    use schemreg::{
        ConfluentSchemaEncoder, JsonSchemaDecoder, JsonSchemaEncoder, ProtobufSchemaDecoder,
        ProtobufSchemaEncoder, SchemaMetadata, WireFormatDecoder,
    };

    const JSON: &str = r#"{"type":"object"}"#;
    const PROTO: &str = "syntax = \"proto3\";";
    let registry = InMemoryRegistry::builder()
        .schema_with_contract(
            "j-value",
            JSON,
            SchemaType::Json,
            None,
            Some(encrypting(RuleMode::Write)),
        )
        .schema_with_contract(
            "p-value",
            PROTO,
            SchemaType::Protobuf,
            None,
            Some(encrypting(RuleMode::Write)),
        )
        .build();
    let side = EncodeTarget::Value;

    let confluent = ConfluentSchemaEncoder::builder()
        .registry(registry.clone())
        .schema(JSON, SchemaType::Json)
        .build()
        .unwrap();
    let err = confluent
        .encode(&b"{}"[..], "j", side, ())
        .await
        .unwrap_err();
    assert!(err.is_rule_refused(), "confluent: {err}");

    let json = JsonSchemaEncoder::builder()
        .registry(registry.clone())
        .schema(JSON)
        .build()
        .unwrap();
    assert!(
        json.encode(&serde_json::json!({}), "j", side, ())
            .await
            .unwrap_err()
            .is_rule_refused()
    );

    let timestamp = DescriptorPool::global()
        .get_message_by_name("google.protobuf.Timestamp")
        .unwrap();
    let proto = ProtobufSchemaEncoder::builder()
        .registry(registry.clone())
        .schema(PROTO)
        .descriptor(timestamp)
        .build()
        .unwrap();
    assert!(
        proto
            .encode(&Timestamp::default(), "p", side, ())
            .await
            .unwrap_err()
            .is_rule_refused()
    );

    // A refusal is not cached: a prepared call finds nothing, makes no
    // request, and the next async call resolves (and refuses) again.
    let before = registry.counters().total_attempts();
    assert!(
        json.try_encode(&serde_json::json!({}), "j", side, ())
            .unwrap_err()
            .is_not_cached()
    );
    assert_eq!(registry.counters().total_attempts(), before);

    // Readers: write-mode rules never refuse; read-mode rules refuse in the
    // validating JSON decoder, which fetches the writer schema.
    let readable = InMemoryRegistry::builder()
        .schema_with_contract(
            "j-value",
            JSON,
            SchemaType::Json,
            None,
            Some(encrypting(RuleMode::Read)),
        )
        .schema_with_contract(
            "p-value",
            PROTO,
            SchemaType::Protobuf,
            None,
            Some(encrypting(RuleMode::Read)),
        )
        .build();
    let ignoring_json = JsonSchemaEncoder::builder()
        .registry(readable.clone())
        .schema(JSON)
        .build()
        .unwrap();
    let bytes = ignoring_json
        .encode(&serde_json::json!({}), "j", side, ())
        .await
        .unwrap();
    let validating = JsonSchemaDecoder::builder()
        .registry(readable.clone())
        .validate(true)
        .build()
        .unwrap();
    let err = validating
        .decode::<serde_json::Value>(bytes.clone())
        .await
        .unwrap_err();
    assert!(err.is_rule_refused(), "{err}");

    // Validation is not what makes a decoder look: the default one refuses too.
    let plain = JsonSchemaDecoder::new(readable.clone());
    let err = plain
        .decode::<serde_json::Value>(bytes.clone())
        .await
        .unwrap_err();
    assert!(err.is_rule_refused(), "{err}");
    let raw = WireFormatDecoder::confluent(readable.clone());
    assert!(raw.decode(&bytes).await.unwrap_err().is_rule_refused());
    // Opting out hands the rules over with the payload.
    let message = raw
        .rule_policy(RulePolicy::Ignore)
        .decode(&bytes)
        .await
        .unwrap();
    let Some(SchemaMetadata::Confluent(schema)) = message.schema_metadata else {
        panic!("schema expected");
    };
    assert!(schema.rule_set.is_some());

    let proto_writer = ProtobufSchemaEncoder::builder()
        .registry(readable.clone())
        .schema(PROTO)
        .descriptor(
            DescriptorPool::global()
                .get_message_by_name("google.protobuf.Timestamp")
                .unwrap(),
        )
        .build()
        .unwrap();
    let proto_bytes = proto_writer
        .encode(&Timestamp::default(), "p", side, ())
        .await
        .unwrap();
    let strict = ProtobufSchemaDecoder::new(readable.clone());
    let err = strict.decode::<Timestamp>(&proto_bytes).await.unwrap_err();
    assert!(err.is_rule_refused(), "{err}");
    assert!(
        strict
            .try_decode::<Timestamp>(&proto_bytes)
            .unwrap_err()
            .is_not_cached(),
        "a refusal is not cached as permission"
    );

    // `Ignore` needs no schema, so it makes no request, warm or cold.
    let before = readable.counters().total_attempts();
    let json = JsonSchemaDecoder::builder()
        .registry(readable.clone())
        .rule_policy(RulePolicy::Ignore)
        .build()
        .unwrap();
    json.decode::<serde_json::Value>(bytes.clone())
        .await
        .unwrap();
    json.try_decode::<serde_json::Value>(bytes).unwrap();
    let proto = ProtobufSchemaDecoder::builder()
        .registry(readable.clone())
        .rule_policy(RulePolicy::Ignore)
        .build()
        .unwrap();
    proto.decode::<Timestamp>(&proto_bytes).await.unwrap();
    proto.try_decode::<Timestamp>(&proto_bytes).unwrap();
    assert_eq!(readable.counters().total_attempts(), before);
}
