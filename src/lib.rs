//! Async Rust schema registry client for Kafka.
//!
//! `schemreg` speaks the binary framings that identify which schema a Kafka
//! record was written with, and pairs them with pluggable, cached, async
//! registry clients:
//!
//! - **Confluent wire format v0** — `0x00` + a 4-byte schema ID. Used by
//!   Confluent Schema Registry, Karapace, Redpanda, and Apicurio's
//!   compatibility API.
//! - **Confluent wire format v1** — `0x01` + a 16-byte schema GUID, added in
//!   Confluent Platform 8. The destination registry must support GUID lookup
//!   and contain the matching schema.
//! - **Schema ID in a Kafka header** — the same prefix carried in
//!   `__key_schema_id` / `__value_schema_id` instead of in the payload.
//! - **AWS Glue** — `0x03` + a compression byte + a 16-byte version UUID.
//!
//! # What is in the box
//!
//! | Layer | Types |
//! |---|---|
//! | Wire format | [`encode_wire_format`], [`decode_wire_format`], [`encode_protobuf_wire_format`], [`decode_protobuf_message_indexes`], [`encode_schema_id_header`], [`decode_schema_id_header`], [`encode_glue_wire_format`], [`decode_glue_wire_format`], [`detect_wire_format`] |
//! | Schema identity | [`SchemaId`], [`SchemaGuid`], [`SchemaKey`] |
//! | Registry clients | [`ConfluentSchemaRegistry`], [`ApicurioSchemaRegistry`], [`AwsGlueSchemaRegistry`] |
//! | Abstraction | [`SchemaRegistryClient`], [`DynSchemaRegistryClient`], [`GlueSchemaRegistryClient`] |
//! | Caching | [`CachedSchemaRegistry`], [`CachedGlueSchemaRegistry`], [`AnySchemaCache`] |
//! | Codecs | [`ConfluentSchemaEncoder`] (bytes you serialized), [`AvroSchemaEncoder`], [`AvroSchemaDecoder`], [`JsonSchemaEncoder`], [`JsonSchemaDecoder`], [`ProtobufSchemaEncoder`], [`ProtobufSchemaDecoder`], [`DynamicProtobufDecoder`] |
//! | Producer policy | [`SchemaResolution`] — register, look up, follow the subject head, or select it by metadata; [`Framing`] — v0 or v1 |
//! | Record headers | [`RecordHeaders`] — what every encoder writes the schema-id header into, and [`WireRecord`] reads it from, header-first |
//! | Framing-only decode | [`WireFormatDecoder`] |
//! | Data contracts | [`RulePolicy`] — run CEL conditions (feature `cel`) and refuse every other rule (default), or ignore them; [`ContractMetadata`], [`RuleSet`] |
//! | Observability | [`CacheStats`] from every cache's `stats()`; `tracing` spans on cache fills and registry requests |
//! | Resilience | [`RetryPolicy`] — retry budget, jittered back-off, `Retry-After`; several endpoints with failover via the builders' `urls` (with `confluent` or `apicurio`) |
//!
//! # Cargo features
//!
//! Everything is opt-in; the default feature set is empty and pulls in no
//! transport stack at all.
//!
//! | Feature | Adds |
//! |---|---|
//! | *(none)* | Core types, both wire codecs, traits, caching |
//! | `confluent` | [`ConfluentSchemaRegistry`] HTTP client + [`ConfluentSchemaEncoder`] |
//! | `apicurio` | [`ApicurioSchemaRegistry`] — native Apicurio Registry v3 REST API |
//! | `glue` | [`AwsGlueSchemaRegistry`] via the AWS SDK, plus ZLIB |
//! | `avro` | Avro serialise/deserialise via `apache-avro`, with schema-reference resolution |
//! | `json` | JSON Schema validate/serialise via `jsonschema` |
//! | `protobuf` | Protobuf serialise/deserialise via `prost`, with the message-index path derived from the descriptor |
//! | `cel` | Data-contract CEL conditions in the Avro, JSON and Protobuf codecs; see [`contract`] |
//! | `protobuf-dynamic` | [`DynamicProtobufDecoder`] — decode without generated types, compiling the registered `.proto` and its imports via `protox` |
//! | `testing` | [`testing::InMemoryRegistry`] — a Confluent-semantics registry for your tests, with read-only mode, call counters and failure rehearsal |
//!
//! # Quick start
//!
//! ```rust
//! use schemreg::{SchemaId, decode_wire_format, encode_wire_format};
//!
//! // Producer: frame a serialised payload with its schema ID.
//! let framed = encode_wire_format(42u32, b"serialised-avro-bytes");
//!
//! // Consumer: recover the identifier and the payload, with no copy.
//! let (key, payload) = decode_wire_format(&framed)?;
//! assert_eq!(key.as_id(), Some(SchemaId::new(42)));
//! assert_eq!(payload, b"serialised-avro-bytes");
//! # Ok::<(), schemreg::SchemaRegError>(())
//! ```
//!
//! Decoding returns a [`SchemaKey`] rather than a bare ID because the
//! *producer* chooses the wire format version. Hand it to
//! [`SchemaRegistryClient::get_schema_by_key`] and the right lookup happens
//! either way.
//!
//! # One shape for every codec
//!
//! Every encoder is built once and then called with the value, the topic, the
//! side, and the record's headers; every decoder takes the record and returns
//! the type you name:
//!
//! ```rust,ignore
//! let encoder = AvroSchemaEncoder::builder()
//!     .registry(cached.clone())
//!     .schema(ORDER_SCHEMA)
//!     .resolution(SchemaResolution::LookupOnly)   // never writes to the registry
//!     .framing(Framing::SchemaGuid)               // wire format v1
//!     .placement(SchemaIdPlacement::Header)       // identifier in a Kafka header
//!     .build()?;
//!
//! let mut headers = Vec::<(String, Bytes)>::new();
//! let payload = encoder.encode(&order, "orders", EncodeTarget::Value, &mut headers).await?;
//!
//! let record = WireRecord::from_headers(EncodeTarget::Value, payload, &headers);
//! let order: Order = decoder.decode(record).await?;
//! ```
//!
//! Three settings decide what happens before a byte is written; the defaults
//! match Confluent's Java serializers. [`SchemaResolution`] answers
//! *which identifier does this subject resolve to*:
//! [`AutoRegister`](SchemaResolution::AutoRegister) (the default, and the one
//! that writes), [`LookupOnly`](SchemaResolution::LookupOnly),
//! [`UseLatestVersion`](SchemaResolution::UseLatestVersion), or
//! [`UseLatestWithMetadata`](SchemaResolution::UseLatestWithMetadata). [`Framing`] answers
//! *which wire-format version carries it*, and [`SchemaIdPlacement`] *where*:
//! a payload prefix (the default) or a Kafka header.
//!
//! The encoder owns the schema-id header of its side: with header placement it
//! replaces it, with prefix placement it removes it. A pipeline that forwards
//! an inbound record's headers can therefore never ship a stale
//! `__value_schema_id` that would make a header-first consumer decode the new
//! bytes under the old schema. Pass `()` for a record without headers.
//!
//! # Guarantees and non-guarantees
//!
//! - **Identifier immutability.** [`CachedSchemaRegistry`] caches
//!   `get_schema_by_id` and `get_schema_by_guid` without a TTL. Entries can be
//!   evicted or invalidated. `get_latest_schema` always queries the backend.
//! - **Bounded memory.** Every cache in the crate is bounded and evicts the
//!   oldest entry on overflow. There is no unbounded map anywhere on a
//!   message-driven path.
//! - **Thundering-herd safety.** Concurrent cold misses for the same key issue
//!   exactly one backend request; the rest wait on a channel and are woken with
//!   the shared result — including when the leader task is aborted.
//! - **No blocking.** There are no sync shims, no `block_on`, and no owned
//!   runtime. Every I/O entry point is `async fn` and `Send`; the synchronous
//!   `try_` methods only read caches and fail with
//!   [`NotCached`](SchemaRegError::NotCached) when cold.
//! - **Nothing is invented.** A field the registry did not report is `None`,
//!   never a plausible-looking default: [`Schema::id`] is `None` for a
//!   GUID-addressed lookup, because `GET /schemas/guids/{guid}` returns no
//!   numeric ID and none can be derived. The same rule decides what
//!   [`Framing::SchemaGuid`] does against a registry with no GUIDs — a
//!   `NotSupported` error, not a fabricated identifier.
//! - **No outbound requests from schema compilation.** `jsonschema` is built
//!   without `resolve-http`, and JSON Schema `$ref`s are resolved from the
//!   registry's own reference list, so a schema cannot make this crate fetch a
//!   URL it chose.
//! - **Not a Kafka client.** `schemreg` produces and consumes [`bytes::Bytes`];
//!   wiring them to a broker is the caller's job.
//! - **Wire-format conformance is verified, not asserted.** Every Confluent
//!   placement — the v0 prefix, the v1 prefix and header mode, with every
//!   Protobuf message-index shape — is tested against bytes produced by the
//!   official `confluent-kafka` serializers on Confluent Platform 8, decoded
//!   *and* re-encoded byte-identically. Glue frames are exchanged with the AWS
//!   Java serializer in both directions.
//! - **Header-first decoding.** Every decoder takes a [`WireRecord`]; when it
//!   carries a `__key_schema_id` / `__value_schema_id` header (the last one, if
//!   repeated) the identifier comes from there, otherwise from the prefix — the
//!   order Confluent's deserializers use.
//! - **One crypto provider.** The REST clients use rustls on aws-lc-rs — the
//!   provider the AWS SDK already links — with the operating system's trust
//!   store and post-quantum key exchange (X25519MLKEM768) preferred. A refused
//!   handshake is [`SchemaRegError::Tls`]: permanent, never retried.
//!
//! # Error handling
//!
//! Every fallible registry operation returns [`Result<T>`](Result) with a
//! [`SchemaRegError`]. Classify with the predicates rather than by matching on
//! variants or message text:
//!
//! ```rust,no_run
//! # use schemreg::{Result, Schema, SchemaId, SchemaRegistryClient};
//! # use std::sync::Arc;
//! # async fn run<C: SchemaRegistryClient>(registry: C, id: SchemaId) -> Result<()> {
//! match registry.get_schema_by_id(id).await {
//!     Ok(schema)                       => { let _ = schema; }
//!     Err(e) if e.is_not_found()       => { /* permanent: no such schema */ }
//!     Err(e) if e.is_retryable()       => { /* transient: back off and retry */ }
//!     Err(e) if e.is_auth_error()      => { /* permanent: rotate credentials */ }
//!     Err(e)                           => return Err(e),
//! }
//! # Ok(())
//! # }
//! ```
//!
//! [`is_retryable`](SchemaRegError::is_retryable) covers transport failures,
//! HTTP 429 and 5xx, registry `5xxxx` codes, token exchange timeouts and
//! transient provider errors. Test it before authentication because token
//! errors satisfy both predicates when transient. TLS refusals, rejected
//! credentials and invalid or incompatible schemas are permanent.

#![forbid(unsafe_code)]
#![warn(missing_docs, missing_debug_implementations)]
#![deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

/// Compile the README examples with their documented features.
#[cfg(all(doctest, feature = "confluent", feature = "avro"))]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;

pub mod cache;
pub(crate) mod cache_inner;
pub mod contract;
pub mod decoder;
pub mod error;
pub mod glue;
#[cfg(any(
    feature = "confluent",
    feature = "avro",
    feature = "json",
    feature = "protobuf"
))]
pub mod resolver;
#[cfg(any(feature = "confluent", feature = "apicurio"))]
pub mod retry;
/// TLS types accepted by the REST client builders.
///
/// Re-exported from `reqwest`, so configuring a private CA or a client
/// certificate needs no direct `reqwest` dependency — and can never pull a
/// second, mismatched `reqwest` into the build.
#[cfg(any(feature = "confluent", feature = "apicurio"))]
pub mod tls {
    pub use reqwest::{Certificate, Identity};
}
mod rules;
pub mod stats;
pub mod subject;
#[cfg(feature = "testing")]
pub mod testing;
pub mod traits;
pub mod types;
pub mod wire;

#[cfg(any(feature = "confluent", feature = "apicurio"))]
pub(crate) mod http;
#[cfg(any(feature = "confluent", feature = "apicurio"))]
mod token;
#[cfg(any(feature = "confluent", feature = "apicurio"))]
pub use token::{AccessToken, TokenProvider};

#[cfg(feature = "avro")]
pub mod avro;

#[cfg(feature = "confluent")]
pub mod confluent;

#[cfg(feature = "json")]
pub mod json;

#[cfg(feature = "protobuf")]
pub mod protobuf;

#[cfg(feature = "apicurio")]
pub mod apicurio;

// ── Re-exports ────────────────────────────────────────────────────────────
//
// Every public type reachable from a module is re-exported at the crate root so
// that `use schemreg::X` works uniformly, regardless of which feature provides
// `X`. Module paths remain available for callers who prefer them.

pub use cache::{
    CachedSchemaRegistry, DEFAULT_CACHE_CAPACITY, WARM_CACHE_CONCURRENCY, WarmCacheError,
};
pub use contract::{ContractMetadata, Direction, Rule, RuleKind, RuleMode, RulePolicy, RuleSet};
pub use decoder::{DecodedMessage, SchemaFormat, SchemaMetadata, WireFormatDecoder};
pub use error::{CacheMiss, Result, SchemaRegError, TokenError};
pub use glue::{
    CachedGlueSchemaRegistry, DynGlueSchemaRegistryClient, GlueCompression, GlueDataFormat,
    GlueSchema, GlueSchemaRegistryClient, GlueSchemaVersionId, WarmGlueCacheError,
    decode_glue_wire_format, decode_glue_wire_format_borrowed, decode_glue_wire_format_bytes,
    encode_glue_wire_format,
};
#[cfg(any(
    feature = "confluent",
    feature = "avro",
    feature = "json",
    feature = "protobuf"
))]
pub use resolver::{DEFAULT_LATEST_TTL, Framing, SchemaResolution};
#[cfg(any(feature = "confluent", feature = "apicurio"))]
pub use retry::{DEFAULT_BASE_BACKOFF, DEFAULT_MAX_BACKOFF, DEFAULT_MAX_RETRIES, RetryPolicy};
pub use stats::CacheStats;
pub use subject::{CustomSubjectFn, SubjectNameStrategy};
pub use traits::{AnySchemaCache, DynSchemaRegistryClient, SchemaRegistryClient};
pub use types::{
    ArtifactId, CompatibilityLevel, EncodeTarget, Schema, SchemaGuid, SchemaId, SchemaKey,
    SchemaReference, SchemaType, SchemaVersion,
};
pub use wire::{
    DetectedWireFormat, KEY_SCHEMA_ID_HEADER, MAGIC_BYTE_V0, MAGIC_BYTE_V1, PREFIX_LEN_V0,
    PREFIX_LEN_V1, RecordHeaders, SchemaIdPlacement, VALUE_SCHEMA_ID_HEADER, WireRecord,
    decode_protobuf_message_indexes, decode_schema_id_header, decode_wire_format,
    decode_wire_format_bytes, decode_wire_prefix, detect_wire_format, encode_protobuf_wire_format,
    encode_schema_id_header, encode_wire_format, schema_id_header_name,
};

#[cfg(feature = "glue")]
pub use glue::{AwsGlueSchemaRegistry, AwsGlueSchemaRegistryBuilder};

#[cfg(feature = "confluent")]
pub use confluent::{
    ConfluentSchemaEncoder, ConfluentSchemaEncoderBuilder, ConfluentSchemaRegistry,
    ConfluentSchemaRegistryBuilder,
};

#[cfg(feature = "apicurio")]
pub use apicurio::{ApicurioIdKind, ApicurioSchemaRegistry, ApicurioSchemaRegistryBuilder};

#[cfg(feature = "avro")]
pub use avro::{
    AvroSchemaDecoder, AvroSchemaDecoderBuilder, AvroSchemaEncoder, AvroSchemaEncoderBuilder,
};

#[cfg(feature = "protobuf")]
pub use protobuf::{
    ProtobufSchemaDecoder, ProtobufSchemaDecoderBuilder, ProtobufSchemaEncoder,
    ProtobufSchemaEncoderBuilder, UnframedProtobuf, message_index_path,
};

#[cfg(feature = "protobuf-dynamic")]
pub use protobuf::{DynamicProtobufDecoder, DynamicProtobufDecoderBuilder};

#[cfg(feature = "json")]
pub use json::{
    JsonSchemaDecoder, JsonSchemaDecoderBuilder, JsonSchemaEncoder, JsonSchemaEncoderBuilder,
};
