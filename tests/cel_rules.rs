//! CEL conditions run in every typed codec, both ways, and fail closed.
#![cfg(all(
    feature = "cel",
    feature = "avro",
    feature = "json",
    feature = "protobuf-dynamic",
    feature = "testing"
))]
#![allow(clippy::unwrap_used)]

use prost_reflect::{DynamicMessage, MessageDescriptor, Value as Proto};
use schemreg::testing::InMemoryRegistry;
use schemreg::{
    AvroSchemaDecoder, AvroSchemaEncoder, DynamicProtobufDecoder, EncodeTarget, JsonSchemaDecoder,
    JsonSchemaEncoder, ProtobufSchemaDecoder, ProtobufSchemaEncoder, Result, Rule, RuleKind,
    RuleMode, RulePolicy, RuleSet, SchemaId, SchemaRegError, SchemaRegistryClient, SchemaType,
};
use serde_json::{Value, json};

const VALUE: EncodeTarget = EncodeTarget::Value;
const JSON: &str = r#"{"type":["object","array","null"]}"#;

fn condition(mode: RuleMode, expr: &str) -> Rule {
    Rule::new("check", RuleKind::Condition, mode, "CEL").expr(expr)
}

fn registry(
    kind: SchemaType,
    schema: &str,
    rules: impl IntoIterator<Item = Rule>,
) -> InMemoryRegistry {
    InMemoryRegistry::builder()
        .schema_with_contract("t-value", schema, kind, None, Some(RuleSet::domain(rules)))
        .build()
}

fn json_encoder(rules: impl IntoIterator<Item = Rule>) -> JsonSchemaEncoder<InMemoryRegistry> {
    JsonSchemaEncoder::builder()
        .registry(registry(SchemaType::Json, JSON, rules))
        .schema(JSON)
        .build()
        .unwrap()
}

/// Encode `record` under one write condition.
async fn write(expr: &str, record: Value) -> Result<bytes::Bytes> {
    json_encoder([condition(RuleMode::Write, expr)])
        .encode(&record, "t", VALUE, ())
        .await
}

fn violated(error: &SchemaRegError) -> (&str, &str) {
    match error {
        SchemaRegError::RuleViolated { action, reason, .. } => (action, reason),
        other => panic!("not a violation: {other}"),
    }
}

fn refused(error: &SchemaRegError) -> String {
    assert!(error.is_rule_refused(), "{error}");
    error.to_string()
}

#[tokio::test]
async fn json_conditions_pass_and_fail_on_both_sides() {
    let registry = registry(
        SchemaType::Json,
        JSON,
        [condition(
            RuleMode::WriteRead,
            "message.amount > 0 && message.tags.all(t, size(t) < 4)",
        )],
    );
    let encoder = JsonSchemaEncoder::builder()
        .registry(registry.clone())
        .schema(JSON)
        .build()
        .unwrap();
    let good = json!({"amount": 5, "tags": ["a", "b"]});
    let bad = json!({"amount": 5, "tags": ["a", "toolong"]});
    let framed = encoder.encode(&good, "t", VALUE, ()).await.unwrap();
    for err in [
        encoder.encode(&bad, "t", VALUE, ()).await.unwrap_err(),
        encoder.try_encode(&bad, "t", VALUE, ()).unwrap_err(),
    ] {
        assert!(err.is_rule_violated() && !err.is_rule_refused() && !err.is_retryable());
        assert_eq!(violated(&err), ("ERROR", "the condition is false"));
        assert!(
            err.to_string().contains("'check'") && err.to_string().contains("t-value"),
            "{err}"
        );
    }

    // A producer that skipped the rule is caught by the reader.
    let careless = JsonSchemaEncoder::builder()
        .registry(registry.clone())
        .schema(JSON)
        .rule_policy(RulePolicy::Ignore)
        .build()
        .unwrap();
    let smuggled = careless.encode(&bad, "t", VALUE, ()).await.unwrap();
    let decoder = JsonSchemaDecoder::new(registry);
    assert_eq!(decoder.decode::<Value>(framed).await.unwrap(), good);
    assert!(
        decoder
            .decode::<Value>(smuggled.clone())
            .await
            .unwrap_err()
            .is_rule_violated()
    );
    assert!(
        decoder
            .try_decode::<Value>(smuggled)
            .unwrap_err()
            .is_rule_violated()
    );
}

const ORDER: &str = r#"{"type":"record","name":"Order","fields":[
    {"name":"id","type":"string"},
    {"name":"note","type":["null","string"],"default":null},
    {"name":"state","type":{"type":"enum","name":"State","symbols":["NEW","PAID"]}},
    {"name":"at","type":{"type":"long","logicalType":"timestamp-millis"}},
    {"name":"price","type":{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}},
    {"name":"lines","type":{"type":"array","items":
        {"type":"record","name":"Line","fields":[{"name":"qty","type":"int"}]}}}]}"#;

fn order(id: &str, note: Option<&str>, qty: i32) -> apache_avro_value::Value {
    use apache_avro_value::Value as A;
    A::Record(vec![
        ("id".into(), A::String(id.into())),
        (
            "note".into(),
            match note {
                Some(n) => A::Union(1, Box::new(A::String(n.into()))),
                None => A::Union(0, Box::new(A::Null)),
            },
        ),
        ("state".into(), A::Enum(1, "PAID".into())),
        ("at".into(), A::TimestampMillis(1_767_225_600_000)),
        (
            "price".into(),
            A::Decimal(schemreg::avro::apache_avro::Decimal::new([1u8, 0]).unwrap()),
        ),
        (
            "lines".into(),
            A::Array(vec![A::Record(vec![("qty".into(), A::Int(qty))])]),
        ),
    ])
}

use schemreg::avro::apache_avro::types as apache_avro_value;

fn avro(
    rules: impl IntoIterator<Item = Rule>,
) -> (InMemoryRegistry, AvroSchemaEncoder<InMemoryRegistry>) {
    let registry = registry(SchemaType::Avro, ORDER, rules);
    let encoder = AvroSchemaEncoder::builder()
        .registry(registry.clone())
        .schema(ORDER)
        .build()
        .unwrap();
    (registry, encoder)
}

#[tokio::test]
async fn avro_conditions_see_wire_types() {
    for (expr, holds) in [
        ("message.state == 'PAID'", true),
        ("message.note == null", true),
        ("message.note != null", false),
        ("message.lines.exists(l, l.qty == 3)", true),
        ("message.lines[0].qty > 3", false),
        ("message.id.matches('^o-[0-9]+$')", true),
        ("matches(message.id, '^x')", false),
        ("type(message.id) == string", true),
        // Names a guard selects on.
        ("message.state == 'NEW'; message.id == 'never'", true),
        ("message.state == 'PAID'; message.id == 'never'", false),
        (" ; message.id == 'o-1'", true),
    ] {
        let (_, encoder) = avro([condition(RuleMode::Write, expr)]);
        let got = encoder
            .encode_value(order("o-1", None, 3), "t", VALUE, ())
            .await;
        match got {
            Ok(_) => assert!(holds, "{expr}"),
            Err(e) => assert!(!holds && e.is_rule_violated(), "{expr}: {e}"),
        }
    }
}

#[tokio::test]
async fn avro_reader_schema_does_not_hide_the_writers_fields() {
    let (registry, encoder) = avro([condition(RuleMode::Read, "message.lines.all(l, l.qty > 0)")]);
    let good = encoder
        .encode_value(order("o-1", None, 1), "t", VALUE, ())
        .await
        .unwrap();
    let bad = encoder
        .encode_value(order("o-1", None, 0), "t", VALUE, ())
        .await
        .unwrap();
    // The reader drops `lines`; the rule still guards the record.
    let decoder = AvroSchemaDecoder::builder()
        .registry(registry)
        .reader_schema(
            r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"string"}]}"#,
        )
        .build()
        .unwrap();
    let read = decoder.decode_value(good).await.unwrap();
    assert!(matches!(read, apache_avro_value::Value::Record(f) if f.len() == 1));
    assert!(
        decoder
            .decode_value(bad.clone())
            .await
            .unwrap_err()
            .is_rule_violated()
    );
    assert!(
        decoder
            .try_decode_value(bad)
            .unwrap_err()
            .is_rule_violated()
    );
}

#[tokio::test]
async fn rules_on_decimals_and_times_are_refused_and_others_run() {
    for expr in [
        "message.price > 5",
        "message['price'] != null",
        "message.at > 5",
    ] {
        let (_, encoder) = avro([condition(RuleMode::Write, expr)]);
        let err = encoder.prepare("t", VALUE).await.unwrap_err();
        assert!(refused(&err).contains("decimal"), "{expr}: {err}");
    }
    let root = r#"{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}"#;
    let encoder = AvroSchemaEncoder::builder()
        .registry(registry(
            SchemaType::Avro,
            root,
            [condition(RuleMode::Write, "message > 5")],
        ))
        .schema(root)
        .build()
        .unwrap();
    refused(&encoder.prepare("t", VALUE).await.unwrap_err());

    // Protobuf, in all three codecs. A field of a nested message counts.
    for expr in [
        "message.at != null",
        "message.ttl == 1",
        "message.log.on == 1",
    ] {
        let (registry, d) = proto(vec![condition(RuleMode::WriteRead, expr)]).await;
        let id = SchemaId::new(1);
        for err in [
            proto_encoder(registry.clone(), &d, RulePolicy::Enforce)
                .prepare("t", VALUE)
                .await
                .map(drop),
            DynamicProtobufDecoder::new(registry.clone())
                .prepare(id)
                .await,
            ProtobufSchemaDecoder::builder()
                .registry(registry)
                .expected_descriptor(d)
                .build()
                .unwrap()
                .prepare(id)
                .await,
        ] {
            assert!(refused(&err.unwrap_err()).contains("timestamp"), "{expr}");
        }
    }

    // Named once, used by reference.
    let schema = r#"{"type":"record","name":"R","fields":[
        {"name":"a","type":{"type":"fixed","name":"Money","size":4,"logicalType":"decimal","precision":4,"scale":2}},
        {"name":"b","type":["null","Money"]},{"name":"c","type":"int"}]}"#;
    for (expr, ok) in [("message.b != null", false), ("message.c > 0", true)] {
        let encoder = AvroSchemaEncoder::builder()
            .registry(registry(
                SchemaType::Avro,
                schema,
                [condition(RuleMode::Write, expr)],
            ))
            .schema(schema)
            .build()
            .unwrap();
        assert_eq!(encoder.prepare("t", VALUE).await.is_ok(), ok, "{expr}");
    }
}

const PROTO: &str = r#"syntax = "proto3"; package shop;
import "google/protobuf/timestamp.proto"; import "google/protobuf/wrappers.proto";
import "google/protobuf/struct.proto"; import "google/protobuf/duration.proto";
message Order {
  string id = 1; optional string note = 2; Line line = 3; repeated Line lines = 4;
  map<string, int32> stock = 5; google.protobuf.Timestamp at = 6;
  google.protobuf.Int32Value limit = 7; uint64 big = 8; State state = 9;
  google.protobuf.Struct extra = 10; google.protobuf.Duration ttl = 11;
  map<string, Log> log = 12;
}
message Log { google.protobuf.Timestamp on = 1; }
message Line { int32 qty = 1; }
enum State { NEW = 0; PAID = 1; }"#;

async fn proto(rules: Vec<Rule>) -> (InMemoryRegistry, MessageDescriptor) {
    let registry = registry(SchemaType::Protobuf, PROTO, rules);
    let descriptor = DynamicProtobufDecoder::builder()
        .registry(registry.clone())
        .rule_policy(RulePolicy::Ignore)
        .build()
        .unwrap()
        .message_descriptor(SchemaId::new(1), "shop.Order")
        .await
        .unwrap();
    (registry, descriptor)
}

fn proto_encoder(
    registry: InMemoryRegistry,
    d: &MessageDescriptor,
    policy: RulePolicy,
) -> ProtobufSchemaEncoder<InMemoryRegistry> {
    ProtobufSchemaEncoder::builder()
        .registry(registry)
        .schema(PROTO)
        .descriptor(d.clone())
        .rule_policy(policy)
        .build()
        .unwrap()
}

#[tokio::test]
async fn protobuf_conditions_know_presence_and_well_known_types() {
    let (_, d) = proto(vec![]).await;
    let mut order = DynamicMessage::new(d.clone());
    order.set_field_by_name("id", Proto::String("o-1".into()));
    order.set_field_by_name("note", Proto::String(String::new()));
    order.set_field_by_name("big", Proto::U64(u64::MAX));
    order.set_field_by_name("state", Proto::EnumNumber(1));
    order.set_field_by_name(
        "stock",
        Proto::Map([(prost_reflect::MapKey::String("a".into()), Proto::I32(2))].into()),
    );
    for (name, seconds) in [("at", 1_767_225_600), ("ttl", 90)] {
        let kind = d.get_field_by_name(name).unwrap().kind();
        let mut m = DynamicMessage::new(kind.as_message().unwrap().clone());
        m.set_field_by_name("seconds", Proto::I64(seconds));
        order.set_field_by_name(name, Proto::Message(m));
    }
    for (expr, holds) in [
        ("has(message.id)", true),
        ("has(message.note) && message.note == ''", true),
        ("has(message.line)", false),
        ("message.line.qty == 0", true),
        ("has(message.line.qty)", false),
        ("has(message.lines)", false),
        ("has(message.stock.a) && !has(message.stock.b)", true),
        ("message.stock['a'] == 2", true),
        ("message.limit == null", true),
        ("has(message.at) && has(message.ttl)", true),
        ("message.big > 5", true),
        ("message.state == 1", true),
        ("message.extra == {}", true),
        ("message.lines.all(l, l.qty > 0)", true),
        ("has(message.line); message.line.qty > 0", true),
        // A field the type does not have is a mistake, not an absence.
        ("message.nope == 1; true", false),
        ("has(message.nope)", false),
    ] {
        let (registry, d) = proto(vec![condition(RuleMode::WriteRead, expr)]).await;
        let check = |r: Result<()>| match r {
            Ok(()) => assert!(holds, "{expr}"),
            Err(e) => assert!(!holds && e.is_rule_violated(), "{expr}: {e}"),
        };
        let encoder = proto_encoder(registry.clone(), &d, RulePolicy::Enforce);
        check(encoder.encode(&order, "t", VALUE, ()).await.map(drop));
        check(encoder.try_encode(&order, "t", VALUE, ()).map(drop));

        let framed = proto_encoder(registry.clone(), &d, RulePolicy::Ignore)
            .encode(&order, "t", VALUE, ())
            .await
            .unwrap();
        let dynamic = DynamicProtobufDecoder::new(registry.clone());
        check(dynamic.decode(framed.clone()).await.map(drop));
        check(dynamic.try_decode(framed.clone()).map(drop));
        let typed = ProtobufSchemaDecoder::builder()
            .registry(registry.clone())
            .expected_descriptor(d.clone())
            .build()
            .unwrap();
        check(typed.decode::<Empty>(framed.clone()).await.map(drop));
        check(typed.try_decode::<Empty>(framed.clone()).map(drop));

        // Not told the type, the decoder cannot look inside.
        let err = ProtobufSchemaDecoder::new(registry)
            .decode::<Empty>(framed)
            .await
            .unwrap_err();
        assert!(refused(&err).contains("expected_descriptor"), "{err}");
    }
}

/// Skips every field: only the rules look at them.
type Empty = ();

#[tokio::test]
async fn actions_follow_the_direction() {
    let mut rule = condition(RuleMode::WriteRead, "message.ok");
    rule.on_failure = Some("NONE,DLQ".into());
    let registry = registry(SchemaType::Json, JSON, [rule]);
    let encoder = JsonSchemaEncoder::builder()
        .registry(registry.clone())
        .schema(JSON)
        .build()
        .unwrap();
    let framed = encoder
        .encode(&json!({"ok": false}), "t", VALUE, ())
        .await
        .unwrap();
    let err = JsonSchemaDecoder::new(registry)
        .decode::<Value>(framed)
        .await
        .unwrap_err();
    assert_eq!(violated(&err).0, "DLQ");

    for (success, failure) in [
        (Some("DLQ"), None),
        (None, Some("EMAIL")),
        (None, Some("ERROR,NONE")),
    ] {
        let mut rule = condition(RuleMode::Write, "true");
        rule.on_success = success.map(str::to_owned);
        rule.on_failure = failure.map(str::to_owned);
        let err = json_encoder([rule]).prepare("t", VALUE).await.unwrap_err();
        assert!(refused(&err).contains("action"), "{err}");
    }
}

#[tokio::test]
async fn what_cannot_be_evaluated_fails() {
    for (expr, reason) in [
        ("message.absent == 1", "does not have"),
        ("message.s > 1", "wrong type"),
        ("message.s", "not a boolean"),
        ("message.s; true", "guard is not a boolean"),
        ("message.s > 1; true", "wrong type"),
        ("message.l[7] == 1", "end of a list"),
        ("message.n / 0 == 1", "divides by zero"),
        ("message.n + 9223372036854775807 > 0", "overflows"),
    ] {
        let err = write(expr, json!({"s": "x", "l": [], "n": 1}))
            .await
            .unwrap_err();
        assert!(violated(&err).1.contains(reason), "{expr}: {err}");
    }
    // An absent field in a guard leaves the record alone, as in Java.
    write("message.absent == 1; false", json!({}))
        .await
        .unwrap();
    // A tombstone-like null is not a record; an array is.
    write("message.id > 0", Value::Null).await.unwrap();
    write("size(message) > 0", json!([])).await.unwrap_err();
}

#[tokio::test]
async fn rules_that_can_never_run_are_refused_before_the_first_record() {
    for (expr, reason) in [
        ("", "no expression"),
        ("message.id;", "no expression"),
        ("message.id ==", "not valid CEL"),
        ("mesage.id == 1; true", "unknown variable 'mesage'"),
        ("message.mail.isEmail()", "unknown function 'isEmail'"),
        ("message.t < now", "'now', and times"),
        ("message.t < timestamp('2026-01-01T00:00:00Z')", "times"),
        ("message.id.matches('(?=x)')", "regular expression"),
        ("message.id.matches('(a{500}){500}')", "regular expression"),
        ("shop.Order{id: 'x'} == message", "message"),
        ("message.s == 'a;b'", "cel.ignore.guard.separator"),
    ] {
        let encoder = json_encoder([condition(RuleMode::Write, expr)]);
        let err = encoder.prepare("t", VALUE).await.unwrap_err();
        assert!(refused(&err).contains(reason), "{expr}: {err}");
    }
    let mut whole = condition(RuleMode::Write, "message.s == 'a;b'");
    whole
        .params
        .insert("cel.ignore.guard.separator".into(), "true".into());
    json_encoder([whole])
        .encode(&json!({"s": "a;b"}), "t", VALUE, ())
        .await
        .unwrap();

    // One rule that cannot run refuses the schema, naming only itself.
    let encrypt = Rule::new(
        "encryptPii",
        RuleKind::Transform,
        RuleMode::Write,
        "ENCRYPT",
    );
    let err = json_encoder([condition(RuleMode::Write, "true"), encrypt])
        .prepare("t", VALUE)
        .await
        .unwrap_err();
    let text = refused(&err);
    assert!(
        text.contains("encryptPii") && !text.contains("check ("),
        "{text}"
    );
}

#[tokio::test]
async fn errors_carry_neither_expressions_nor_values() {
    let err = write("message.s > 41424344", json!({"s": "secret-value"}))
        .await
        .unwrap_err();
    let text = format!("{err} {err:?}");
    assert!(
        !text.contains("secret-value") && !text.contains("41424344"),
        "{text}"
    );
    // A pattern taken from the record: the library's error quotes it.
    let err = write("'x'.matches(message.s)", json!({"s": "secret-value("}))
        .await
        .unwrap_err();
    assert_eq!(violated(&err).1, "it cannot be evaluated");
    assert!(!format!("{err} {err:?}").contains("secret-value"), "{err}");
    let encoder = json_encoder([condition(
        RuleMode::Write,
        "message.s == 'secret-literal' +",
    )]);
    let err = encoder.prepare("t", VALUE).await.unwrap_err();
    assert!(!format!("{err} {err:?}").contains("secret-literal"));
}

/// The registry writes the expression, so a hostile one must cost an error,
/// not the process. Run on the 2 MiB stack of an async worker.
#[tokio::test(flavor = "multi_thread")]
async fn hostile_expressions_do_not_take_the_process_down() {
    let nest = |open: &str, close: &str, n| format!("{}true{}", open.repeat(n), close.repeat(n));
    let mut tasks = Vec::new();
    for n in [5, 11, 22, 23, 24, 25, 100, 3000] {
        for expr in [
            nest("(", ")", n),
            nest("!(", ")", n),
            nest("(true ? ", " : true)", n),
            nest("[1].exists(x, ", ")", n),
            nest("(true && [1].all(x, x > 0 ? ", " : true))", n),
            format!("size({}{}) == 1", "[".repeat(n), "]".repeat(n)),
            format!("{}1 > 0", "1+".repeat(n)),
            format!("{}1 < 9", "-".repeat(n)),
            format!("message{} == 1", ".a".repeat(n)),
            "(".repeat(n),
        ] {
            tasks.push(tokio::spawn(async move {
                match write(&expr, json!({})).await {
                    Ok(_) => true,
                    Err(e) => {
                        assert!(e.is_rule_refused() || e.is_rule_violated(), "{e}");
                        false
                    }
                }
            }));
        }
    }
    let mut passed = 0;
    for task in tasks {
        passed += usize::from(task.await.unwrap());
    }
    assert!(passed >= 20, "ordinary nesting must work: {passed}");

    let err = write(&format!("'{}' != ''", "a".repeat(70_000)), json!({}))
        .await
        .unwrap_err();
    assert!(refused(&err).contains("exceed"), "{err}");

    // Three nested loops over 100 elements would take 10^6 steps; an honest
    // loop over a long list stays within the budget.
    let bomb = "message.l.all(a, message.l.all(b, message.l.all(c, c >= 0)))";
    let list = |n: i64| json!({ "l": (0..n).collect::<Vec<_>>() });
    write("message.l.all(a, a >= 0)", list(50_000))
        .await
        .unwrap();
    let err = write(bomb, list(100)).await.unwrap_err();
    assert!(violated(&err).1.contains("too many steps"), "{err}");
}

#[tokio::test]
async fn a_schema_without_rules_costs_no_extra_registry_call() {
    let registry = InMemoryRegistry::builder()
        .schema("t-value", JSON, SchemaType::Json)
        .build();
    let id = registry
        .get_latest_schema("t-value")
        .await
        .unwrap()
        .id
        .unwrap();
    let before = registry.counters().total_attempts();
    let decoder = JsonSchemaDecoder::new(registry.clone());
    for _ in 0..3 {
        decoder
            .decode::<Value>(schemreg::encode_wire_format(id, b"{}"))
            .await
            .unwrap();
    }
    assert_eq!(registry.counters().total_attempts(), before + 1);
}
