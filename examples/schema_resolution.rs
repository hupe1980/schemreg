//! The two producer-side decisions every encoder makes, side by side.
//!
//! ```bash
//! cargo run --example schema_resolution --features confluent,testing
//! ```
//!
//! Before it can write a byte, a producer has to answer:
//!
//! 1. **Which identifier does this subject resolve to?** — `SchemaResolution`
//!    - `AutoRegister` *(default)* — register the schema; needs `Subject:Write`
//!    - `LookupOnly` — find it or fail; needs only `Subject:Read`
//!    - `UseLatestVersion` — follow whatever the subject's head currently is
//! 2. **Which framing carries it?** — `Framing`
//!    - `SchemaId` *(default)* — `0x00` + 4 bytes, understood everywhere
//!    - `SchemaGuid` — `0x01` + 16 bytes, Confluent Platform 8 and newer
//!
//! …plus a placement, set on the builder: `SchemaIdPlacement::Prefix` *(default)*
//! puts the identifier in front of the payload, `Header` in a Kafka record header.
//!
//! The default is the one that writes to your registry. That is the same
//! default the Confluent Java serdes use, and the same one that quietly creates
//! a production schema version the first time a developer's local schema drifts
//! — which is why `LookupOnly` exists and why this example leads with it.

#[cfg(not(all(feature = "confluent", feature = "testing")))]
fn main() {
    eprintln!(
        "This example requires the `confluent` and `testing` Cargo features.\n\
         Run with:  cargo run --example schema_resolution --features confluent,testing"
    );
}

#[cfg(all(feature = "confluent", feature = "testing"))]
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    use bytes::Bytes;
    use schemreg::testing::{InMemoryRegistry, Operation};
    use schemreg::{
        ConfluentSchemaEncoder, EncodeTarget, Framing, Result, SchemaIdPlacement, SchemaResolution,
        SchemaType, decode_schema_id_header, decode_wire_format,
    };

    const SCHEMA: &str =
        r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"string"}]}"#;
    /// A newer, compatible version another team registered.
    const SCHEMA_V2: &str = r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"string"},{"name":"note","type":"string","default":""}]}"#;

    fn hex(bytes: &[u8]) -> String {
        bytes
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<Vec<_>>()
            .join(" ")
    }

    // `InMemoryRegistry` counts every call, and `writes()` is the number this
    // example is really about. Replace it with
    // `ConfluentSchemaRegistry::builder()…build()?`.
    fn registered() -> InMemoryRegistry {
        InMemoryRegistry::builder()
            .schema("orders-value", SCHEMA, SchemaType::Avro)
            .build()
    }

    fn encoder(
        registry: InMemoryRegistry,
        resolution: SchemaResolution,
        framing: Framing,
    ) -> Result<ConfluentSchemaEncoder<InMemoryRegistry>> {
        ConfluentSchemaEncoder::builder()
            .registry(registry)
            .schema(SCHEMA, SchemaType::Avro)
            .resolution(resolution)
            .framing(framing)
            .build()
    }

    let body = Bytes::from_static(b"serialised-avro-bytes");

    // ── 1. AutoRegister (default) — writes to the registry ────────────────
    println!("=== SchemaResolution::AutoRegister (default) ===");
    let registry = InMemoryRegistry::new();
    let enc = encoder(
        registry.clone(),
        SchemaResolution::AutoRegister,
        Framing::SchemaId,
    )?;
    let framed = enc
        .encode(body.clone(), "orders", EncodeTarget::Value, ())
        .await?;
    let (key, _) = decode_wire_format(&framed)?;
    println!("  prefix:        {}", hex(&framed[..5]));
    println!("  identifier:    {key}");
    println!(
        "  registry writes: {}  ← a producer created a schema version",
        registry.counters().writes()
    );

    // ── 2. LookupOnly — read-only, and loud when it drifts ────────────────
    println!("\n=== SchemaResolution::LookupOnly (schema already registered) ===");
    let registry = registered();
    let enc = encoder(
        registry.clone(),
        SchemaResolution::LookupOnly,
        Framing::SchemaId,
    )?;
    for _ in 0..3 {
        enc.encode(body.clone(), "orders", EncodeTarget::Value, ())
            .await?;
    }
    println!(
        "  registry writes: {}  ← never, whatever the traffic",
        registry.counters().writes()
    );
    println!(
        "  registry reads:  {}  ← the per-subject cache collapsed 3 encodes into 1",
        registry.counters().attempts(Operation::LookupSchema)
    );

    println!("\n=== SchemaResolution::LookupOnly (schema NOT registered) ===");
    let enc = encoder(
        InMemoryRegistry::new(),
        SchemaResolution::LookupOnly,
        Framing::SchemaId,
    )?;
    match enc
        .encode(body.clone(), "orders", EncodeTarget::Value, ())
        .await
    {
        Ok(_) => println!("  unexpectedly succeeded"),
        Err(e) => {
            println!("  error:       {e}");
            println!("  is_not_found: {}", e.is_not_found());
            println!(
                "  is_retryable: {}  ← a retry loop stops instead of spinning",
                e.is_retryable()
            );
        }
    }

    // ── 3. UseLatestVersion — follow the subject's head ───────────────────
    println!("\n=== SchemaResolution::UseLatestVersion ===");
    let registry = InMemoryRegistry::builder()
        .schema("orders-value", SCHEMA, SchemaType::Avro)
        .schema("orders-value", SCHEMA_V2, SchemaType::Avro)
        .build();
    let enc = encoder(
        registry.clone(),
        SchemaResolution::UseLatestVersion,
        Framing::SchemaId,
    )?;
    let framed = enc
        .encode(body.clone(), "orders", EncodeTarget::Value, ())
        .await?;
    println!(
        "  identifier:  {}  ← the subject head, not this encoder's own schema",
        decode_wire_format(&framed)?.0
    );
    match enc.cached_schema_key("orders-value") {
        Some(k) => println!("  cached:      {k}"),
        None => println!("  cached:      <nothing>"),
    }
    enc.invalidate_subject("orders-value");
    println!("  after invalidate_subject(): the next encode re-reads the head");

    // ── 4. Framing::SchemaGuid — wire format v1 ───────────────────────────
    println!("\n=== Framing::SchemaGuid (Confluent Platform 8+) ===");
    let enc = encoder(
        registered(),
        SchemaResolution::LookupOnly,
        Framing::SchemaGuid,
    )?;
    let framed = enc
        .encode(body.clone(), "orders", EncodeTarget::Value, ())
        .await?;
    let (key, payload) = decode_wire_format(&framed)?;
    println!("  prefix:      {}", hex(&framed[..17]));
    println!("  identifier:  {key}");
    println!(
        "  payload:     {} bytes, byte-identical to the v0 case",
        payload.len()
    );

    // ── 5. Header placement — the payload carries no prefix ───────────────
    println!("\n=== SchemaIdPlacement::Header — identifier in a Kafka record header ===");
    let enc = ConfluentSchemaEncoder::builder()
        .registry(registered())
        .schema(SCHEMA, SchemaType::Avro)
        .resolution(SchemaResolution::LookupOnly)
        .framing(Framing::SchemaGuid)
        .placement(SchemaIdPlacement::Header)
        .build()?;
    // The record's own header list; the encoder writes the identifier into it.
    let mut headers: Vec<(String, Bytes)> = vec![("trace-id".into(), Bytes::from_static(b"abc"))];
    let payload = enc
        .encode(body.clone(), "orders", EncodeTarget::Value, &mut headers)
        .await?;
    let (name, value) = &headers[1];
    println!("  header name:  {name}");
    println!("  header value: {}", hex(value));
    println!(
        "  payload:      {} bytes, unframed — write both, or the schema is lost",
        payload.len()
    );
    let (key, indexes) = decode_schema_id_header(value)?;
    println!("  decoded:      {key}, message-index {indexes:?}");
    assert_eq!(payload, body);

    println!(
        "\nPick LookupOnly wherever schemas are owned by CI, and SchemaGuid \
         wherever records outlive the registry that assigned their IDs."
    );
    Ok(())
}
