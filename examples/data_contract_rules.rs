//! Run a data contract's CEL condition on every record.
//!
//! ```bash
//! cargo run --example data_contract_rules --features avro,cel,testing
//! ```

use schemreg::testing::InMemoryRegistry;
use schemreg::{
    AvroSchemaDecoder, AvroSchemaEncoder, EncodeTarget, Rule, RuleKind, RuleMode, RuleSet,
    SchemaResolution, SchemaType,
};
use serde::{Deserialize, Serialize};

const SCHEMA: &str = r#"{"type":"record","name":"Order","fields":[
    {"name":"id","type":"string"},
    {"name":"quantity","type":"int"}
]}"#;

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Order {
    id: String,
    quantity: i32,
}

fn condition(name: &str, expr: &str) -> Rule {
    Rule::new(name, RuleKind::Condition, RuleMode::WriteRead, "CEL").expr(expr)
}

fn registry(rule: Rule) -> InMemoryRegistry {
    let rules = RuleSet::domain([rule]);
    InMemoryRegistry::builder()
        .schema_with_contract("orders-value", SCHEMA, SchemaType::Avro, None, Some(rules))
        .build()
}

fn encoder(registry: InMemoryRegistry) -> schemreg::Result<AvroSchemaEncoder<InMemoryRegistry>> {
    AvroSchemaEncoder::builder()
        .registry(registry)
        .schema(SCHEMA)
        .resolution(SchemaResolution::LookupOnly)
        .build()
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let side = EncodeTarget::Value;
    let registry = registry(condition("positiveQuantity", "message.quantity > 0"));
    let producer = encoder(registry.clone())?;
    let consumer = AvroSchemaDecoder::new(registry);

    // A record that satisfies the condition passes on both sides.
    let order = Order {
        id: "o-1".into(),
        quantity: 3,
    };
    let bytes = producer.encode(&order, "orders", side, ()).await?;
    assert_eq!(consumer.decode::<Order>(bytes).await?, order);
    println!("accepted: {order:?}");

    // One that breaks it is never framed. The error names the rule, not the data.
    let bad = Order {
        id: "o-2".into(),
        quantity: 0,
    };
    let error = producer.encode(&bad, "orders", side, ()).await.unwrap_err();
    assert!(error.is_rule_violated() && !error.is_retryable());
    println!("rejected: {error}");

    // A rule this crate cannot run fails at start-up, before the first record.
    let encrypt = Rule::new("encryptId", RuleKind::Transform, RuleMode::Write, "ENCRYPT");
    let producer = encoder(self::registry(encrypt))?;
    let error = producer.prepare("orders", side).await.unwrap_err();
    assert!(error.is_rule_refused());
    println!("refused:  {error}");
    Ok(())
}
